"""
SQLCore Analyzers - COMPLETE IMPLEMENTATION.

Maps business rules to SQLGlot Abstract Syntax Trees (AST).
Achieves parity with Pandas engine features (Dates, Patterns, Multi-field).
"""

import datetime
import re
from typing import Optional, cast

import sqlglot
import sqlglot.expressions as exp

from sumeh.core import clock
from sumeh.core.logic.dates import (
    DAYS_BEFORE_TODAY,
    ISO_DATE_REGEX,
    WEEKDAY_NUMBERS,
    parse_rule_dates,
)
from sumeh.core.logic.date_format import DateFormat, is_iso_format, parse_format
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.dialects import USER_SQL_META, _int_part, calendar_check

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================


#: Plain names are rendered unquoted, so the warehouse folds their case.
#: Unicode-aware, unlike sqlglot's own ASCII-only check, because quoting
#: ``área`` would make it case-sensitive on Snowflake.
_PLAIN_NAME = re.compile(r"[^\W\d][\w$]*")


def _to_col(field: str) -> exp.Column:
    """
    Converts a field name to a Column expression.

    The field is one opaque column name, never a SQL expression: names with
    ``.``, ``;``, quotes, spaces or parentheses are quoted as a single
    identifier instead of being parsed (``exp.to_column`` would split ``a.b``
    into table and column, or splice ``(SELECT 1)`` into the query). Plain names
    stay unquoted, so they keep the case folding of the warehouse.
    """
    quoted = _PLAIN_NAME.fullmatch(field) is None
    return exp.Column(this=exp.to_identifier(field, quoted=quoted))


def _pass_rate(condition: exp.Expression) -> exp.Expression:
    """
    Generates: AVG(CASE WHEN <condition> THEN 1.0 ELSE 0.0 END)
    This calculates the Pass Rate logic used in row-level checks.
    """
    case_expr = exp.Case(
        ifs=[exp.If(this=condition, true=exp.Literal.number(1.0))],
        default=exp.Literal.number(0.0),
    )
    return exp.Avg(this=case_expr)


class RowAnalyzer:
    """
    Base for row-level analyzers.

    Subclasses define ``row_condition(rule)``: the boolean PASS condition of a
    single row. The aggregate metric (``analyze``) and the row-level failure
    predicate used for bifurcation (:func:`row_fail_condition`) are both built
    from it, so they cannot disagree. A NULL condition counts as failing.
    """

    #: True when ``row_condition`` takes a ``dialect`` argument (conditions
    #: written by the user in the target engine's SQL, e.g. ``satisfies``).
    dialect_aware = False

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        raise NotImplementedError

    @classmethod
    def condition_for(
        cls, rule: RuleDefinition, dialect: Optional[str] = None
    ) -> exp.Expression:
        """``row_condition`` with the target dialect when the analyzer uses it."""
        if cls.dialect_aware:
            return cls.row_condition(rule, dialect)  # type: ignore[call-arg]
        return cls.row_condition(rule)

    @classmethod
    def analyze(
        cls, rule: RuleDefinition, dialect: Optional[str] = None
    ) -> exp.Expression:
        return _pass_rate(cls.condition_for(rule, dialect))


def _window_duplicate_condition(fields: list) -> exp.Expression:
    """COUNT(*) OVER (PARTITION BY fields) > 1: the row shares its key."""
    window = exp.Window(this=_count_all(), partition_by=[_to_col(f) for f in fields])
    return exp.GT(this=window, expression=exp.Literal.number(1))


def _is_null(col: exp.Expression) -> exp.Expression:
    return exp.Is(this=col.copy(), expression=exp.Null())


def _ignore_null(cond: exp.Expression, *cols: exp.Expression) -> exp.Expression:
    """
    Null-ignoring wrapper shared by every value rule: a row whose ``cols`` hold
    a missing value passes (``col IS NULL OR cond``). Completeness is the job
    of ``is_complete``.
    """
    guard: exp.Expression = _is_null(cols[0])
    for col in cols[1:]:
        guard = exp.Or(this=guard, expression=_is_null(col))
    return exp.Or(this=guard, expression=exp.paren(cond))


def _first_field(rule: RuleDefinition) -> str:
    field = rule.field
    return field[0] if isinstance(field, list) else field


def _fields(rule: RuleDefinition) -> list:
    return list(rule.field) if isinstance(rule.field, list) else [rule.field]


def _or_all(items: list) -> exp.Expression:
    out = items[0]
    for item in items[1:]:
        out = exp.Or(this=out, expression=item)
    return out


def _and_all(items: list) -> exp.Expression:
    out = items[0]
    for item in items[1:]:
        out = exp.And(this=out, expression=item)
    return out


_KEY_CHECKS = ("is_primary_key", "is_composite_key")


def _count_all() -> exp.Expression:
    """Generates: COUNT(*)"""
    return exp.Count(this=exp.Star())


# ============================================================================
# COMPLETENESS ANALYZERS
# ============================================================================


class CompletenessAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        return exp.Not(this=exp.Is(this=_to_col(field), expression=exp.Null()))


class MultiFieldCompletenessAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        fields = rule.field if isinstance(rule.field, list) else [rule.field]
        # FIX: expression=exp.Null() — not kind=
        conditions = [
            exp.Not(this=exp.Is(this=_to_col(f), expression=exp.Null())) for f in fields
        ]
        final_condition: exp.Expression = conditions[0]
        for c in conditions[1:]:
            final_condition = exp.And(this=final_condition, expression=c)
        return final_condition


# ============================================================================
# UNIQUENESS ANALYZERS
# ============================================================================


def _uniqueness_fail_condition(rule: RuleDefinition) -> exp.Expression:
    """
    TRUE for every row that fails a uniqueness rule (all occurrences of a
    repeated key fail).

    ``is_unique`` / ``are_unique`` ignore rows with a NULL key (SQL UNIQUE
    semantics); ``is_primary_key`` / ``is_composite_key`` fail them.
    """
    fields = _fields(rule)
    null_any = _or_all([_is_null(_to_col(f)) for f in fields])
    duplicated = _window_duplicate_condition(fields)
    if rule.check_type in _KEY_CHECKS:
        return exp.Or(this=exp.paren(null_any), expression=duplicated)
    return exp.And(this=exp.Not(this=exp.paren(null_any)), expression=duplicated)


DUP_FLAG_COLUMN = "_dq_dup"


class _UniquenessBase:
    """
    Uniqueness needs a window over the whole table, which cannot live inside
    an aggregate. The compiler therefore materializes ``row_fail_condition``
    as a flag column in a sub-select and ``analyze`` averages that flag.
    """

    @staticmethod
    def row_fail_condition(rule: RuleDefinition) -> exp.Expression:
        return _uniqueness_fail_condition(rule)

    @staticmethod
    def analyze(
        rule: RuleDefinition, flag: exp.Expression | None = None
    ) -> exp.Expression:
        flag_col = flag if flag is not None else exp.column(DUP_FLAG_COLUMN)
        case_expr = exp.Case(
            ifs=[exp.If(this=flag_col, true=exp.Literal.number(0.0))],
            default=exp.Literal.number(1.0),
        )
        return exp.Avg(this=case_expr)


class UniquenessAnalyzer(_UniquenessBase):
    pass


class MultiFieldUniquenessAnalyzer(_UniquenessBase):
    pass


# ============================================================================
# COMPARISON ANALYZERS
# ============================================================================


class ComparisonAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        val = exp.convert(rule.value)
        check_type = rule.check_type

        cond: exp.Expression

        if check_type == "is_equal":
            cond = exp.EQ(this=col, expression=val)
        elif check_type == "is_greater_than":
            cond = exp.GT(this=col, expression=val)
        elif check_type == "is_less_than":
            cond = exp.LT(this=col, expression=val)
        elif check_type == "is_greater_or_equal_than":
            cond = exp.GTE(this=col, expression=val)
        elif check_type == "is_less_or_equal_than":
            cond = exp.LTE(this=col, expression=val)
        elif check_type == "is_positive":
            cond = exp.GT(this=col, expression=exp.Literal.number(0))
        elif check_type == "is_negative":
            cond = exp.LT(this=col, expression=exp.Literal.number(0))
        elif check_type == "is_in_millions":
            cond = exp.GTE(this=col, expression=exp.Literal.number(1_000_000))
        elif check_type == "is_in_billions":
            cond = exp.GTE(this=col, expression=exp.Literal.number(1_000_000_000))
        else:
            raise NotImplementedError(
                f"ComparisonAnalyzer: check_type '{check_type}' not implemented"
            )

        return _ignore_null(cond, col)


class BetweenAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        min_val = exp.convert(rule.value[0])
        max_val = exp.convert(rule.value[1])
        cond: exp.Expression = exp.Between(this=col, low=min_val, high=max_val)
        return _ignore_null(cond, col)


class ColumnComparisonAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col1 = _to_col(field)
        col2 = _to_col(str(rule.value))
        cond: exp.Expression = exp.EQ(this=col1, expression=col2)
        return _ignore_null(cond, col1, col2)


# ============================================================================
# MEMBERSHIP ANALYZERS
# ============================================================================


class MembershipAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        if not isinstance(rule.value, list):
            raise ValueError("Membership check requires list of values")
        # NULL never belongs in an IN list: ``x NOT IN (..., NULL)`` is never
        # true. Missing values are already ignored by the null guard.
        values = [exp.convert(v) for v in rule.value if v is not None]

        positive = rule.check_type in ("is_contained_in", "is_in")
        cond: exp.Expression
        if not values:
            # ``IN ()`` is invalid on several dialects: nothing is a member.
            cond = exp.false() if positive else exp.true()
        elif positive:
            cond = exp.In(this=col, expressions=values)
        else:
            cond = exp.Not(this=exp.In(this=col, expressions=values))

        return _ignore_null(cond, col)


# ============================================================================
# PATTERN ANALYZERS
# ============================================================================


class PatternAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        pattern = exp.Literal.string(str(rule.value))
        # Search semantics (re.search); non-strings match their text form.
        text = exp.Cast(this=col.copy(), to=exp.DataType.build("varchar"))
        cond = exp.RegexpLike(this=text, expression=pattern)
        return _ignore_null(cond, col)


class LegitAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        is_not_null = exp.Not(this=exp.Is(this=col, expression=exp.Null()))
        # Any non-whitespace character (search semantics) makes the value legit.
        text = exp.Cast(this=col.copy(), to=exp.DataType.build("varchar"))
        has_content = exp.RegexpLike(this=text, expression=exp.Literal.string("\\S"))
        cond: exp.Expression = exp.And(this=is_not_null, expression=has_content)
        return cond


# ============================================================================
# CUSTOM SQL ANALYZER
# ============================================================================


class SatisfiesAnalyzer(RowAnalyzer):
    dialect_aware = True

    @staticmethod
    def row_condition(
        rule: RuleDefinition, dialect: Optional[str] = None
    ) -> exp.Expression:
        """
        Parses rule.value as a raw SQL condition via SQLGlot, read in the
        target engine's ``dialect`` (the condition is that engine's SQL and
        passes through with that meaning). Input sanitization is the caller's
        responsibility.
        """
        cond = cast(exp.Expression, sqlglot.condition(str(rule.value), dialect=dialect))
        # Mark user-written regex matches: dialect adaptation must not rewrite
        # them (their semantics are the engine's own).
        for node in cond.find_all(exp.RegexpLike):
            node.meta[USER_SQL_META] = True
        return cond


# ============================================================================
# DATE ANALYZERS
# ============================================================================


def _date_literal(day: datetime.date) -> exp.Expression:
    """``CAST('YYYY-MM-DD' AS DATE)``: a portable DATE literal."""
    return exp.Cast(
        this=exp.Literal.string(day.isoformat()), to=exp.DataType.build("date")
    )


def _calendar_day(col: exp.Expression) -> exp.Expression:
    """
    The calendar date of ``col`` or NULL when it is not a date.

    The value is rendered as text and its leading ``YYYY-MM-DD`` is parsed, so
    DATE, TIMESTAMP and ISO-string columns share one path (for timestamps the
    date is the one printed by the engine, in its session time zone). Text that
    is not ISO-formatted, or is an impossible date such as ``2024-02-30``,
    yields NULL on every dialect (see ``dialects.adapt_for_dialect``).
    """
    text = exp.Trim(this=exp.Cast(this=col.copy(), to=exp.DataType.build("varchar")))
    looks_iso = exp.RegexpLike(
        this=text.copy(), expression=exp.Literal.string(ISO_DATE_REGEX)
    )
    parsed = exp.TryCast(
        this=exp.Anonymous(
            this="SUBSTRING",
            expressions=[
                text.copy(),
                exp.Literal.number(1),
                exp.Literal.number(10),
            ],
        ),
        to=exp.DataType.build("date"),
    )
    return exp.Case(ifs=[exp.If(this=looks_iso, true=parsed)])


def _weekday(day: exp.Expression) -> exp.Expression:
    """Monday=0 .. Sunday=6, from the day count since Monday 0001-01-01."""
    since_monday = exp.DateDiff(
        this=day.copy(),
        expression=_date_literal(datetime.date(1, 1, 1)),
        unit=exp.var("DAY"),
    )
    return exp.Mod(this=exp.paren(since_monday), expression=exp.Literal.number(7))


def _number(value: int) -> exp.Expression:
    return exp.Literal.number(value)


def date_row_condition(rule: RuleDefinition) -> exp.Expression:
    """
    PASS condition of every date rule: a NULL value passes, a value that is not
    a date fails, otherwise the comparison on its calendar date decides. Today
    is a DATE literal from :mod:`sumeh.core.clock`, never ``CURRENT_DATE``.
    """
    col = _to_col(_first_field(rule))
    check = rule.check_type
    bound = parse_rule_dates(check, rule.value)  # ValueError on a bad rule value
    day = _calendar_day(col)
    now = clock.today()

    cmp: exp.Expression
    if check in DAYS_BEFORE_TODAY:
        target = now - datetime.timedelta(days=DAYS_BEFORE_TODAY[check])
        cmp = exp.EQ(this=day.copy(), expression=_date_literal(target))
    elif check == "is_past_date":
        cmp = exp.LT(this=day.copy(), expression=_date_literal(now))
    elif check == "is_future_date":
        cmp = exp.GT(this=day.copy(), expression=_date_literal(now))
    elif check == "is_date_after":
        cmp = exp.GT(this=day.copy(), expression=_date_literal(bound))
    elif check == "is_date_before":
        cmp = exp.LT(this=day.copy(), expression=_date_literal(bound))
    elif check == "is_date_between":
        cmp = exp.Between(
            this=day.copy(),
            low=_date_literal(bound[0]),
            high=_date_literal(bound[1]),
        )
    elif check == "is_on_weekday":
        cmp = exp.LT(this=_weekday(day), expression=_number(5))
    elif check == "is_on_weekend":
        cmp = exp.GTE(this=_weekday(day), expression=_number(5))
    elif check in WEEKDAY_NUMBERS:
        cmp = exp.EQ(this=_weekday(day), expression=_number(WEEKDAY_NUMBERS[check]))
    else:
        raise NotImplementedError(
            f"Date analyzer: check_type '{check}' not implemented"
        )

    is_date = exp.Not(this=exp.Is(this=day.copy(), expression=exp.Null()))
    return _ignore_null(exp.And(this=is_date, expression=exp.paren(cmp)), col)


class DateAnalyzer(RowAnalyzer):
    """All date rules (spec G1-G6); ``today`` is injected as a DATE literal."""

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        return date_row_condition(rule)


class WeekdayAnalyzer(DateAnalyzer):
    """``is_on_monday`` ... ``is_on_sunday`` (portable ISO weekday, Monday=0)."""

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        if rule.check_type not in WEEKDAY_NUMBERS:
            raise NotImplementedError(
                f"WeekdayAnalyzer: unknown check_type '{rule.check_type}'"
            )
        return date_row_condition(rule)


def format_pass_condition(col: exp.Expression, fmt: DateFormat) -> exp.Expression:
    """
    Boolean that is TRUE when the text of ``col`` matches ``fmt`` entirely and
    spells an existing date, NULL (never raising) otherwise.

    ``CASE WHEN <anchored regex> THEN <calendar and clock checks> END``: the
    checks cast fixed-position substrings to integers, and only run for text
    the regex accepted, so no dialect ever sees a bad cast.
    """
    text = exp.Cast(this=col.copy(), to=exp.DataType.build("varchar"))

    def part(name: str, default: int) -> exp.Expression:
        if name not in fmt.parts:
            return exp.Literal.number(default)
        start, width = fmt.parts[name]
        return _int_part(text, start + 1, width)

    checks = [calendar_check(part("year", 2000), part("month", 1), part("day", 1))]
    for name, high in (("hour", 23), ("minute", 59), ("second", 59)):
        if name in fmt.parts:
            checks.append(
                exp.Between(
                    this=part(name, 0),
                    low=exp.Literal.number(0),
                    high=exp.Literal.number(high),
                )
            )
    valid = checks[0]
    for check in checks[1:]:
        valid = exp.And(this=valid, expression=check)
    matches = exp.RegexpLike(this=text.copy(), expression=exp.Literal.string(fmt.regex))
    return exp.Case(ifs=[exp.If(this=matches, true=valid)])


class ValidateDateFormatAnalyzer(RowAnalyzer):
    """
    Checks that a column holds dates written in the format of ``rule.value``
    (a ``strftime`` pattern, see :mod:`sumeh.core.logic.date_format`).

    ISO (``%Y-%m-%d``, also the default when no format is given): the same
    guarded calendar path as every other date rule (``_calendar_day``): the ISO
    regex (year 0001 to 9999, optional time and offset) and a safe parse of the
    10-character date prefix, so ``2024-1-1``, ``2026/01/15``, ``2024-02-30``
    and year ``0000`` fail on every dialect and nothing raises.

    Any other format: the whole text must match the pattern and spell an
    existing date (anchored regex + calendar guard, see
    :func:`format_pass_condition`), identical on every dialect. An unsupported
    pattern raises ``ValueError``. ``NULL`` passes (value rules ignore missing values).
    """

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        if not is_iso_format(rule.value):
            return _ignore_null(
                format_pass_condition(col, parse_format(rule.value)), col
            )
        is_null = exp.Is(this=_calendar_day(col), expression=exp.Null())
        return _ignore_null(exp.Not(this=is_null), col)


class DateBetweenAnalyzer(DateAnalyzer):
    pass


class DateComparisonAnalyzer(DateAnalyzer):
    pass


# ============================================================================
# TABLE-LEVEL ANALYZERS
# ============================================================================


class AggregationAnalyzer:
    @staticmethod
    def analyze(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        check_type = rule.check_type

        if check_type == "has_min":
            return exp.Min(this=col)
        elif check_type == "has_max":
            return exp.Max(this=col)
        elif check_type == "has_sum":
            # SUM of no rows (empty or all-NULL input) is NULL in SQL; the
            # spec and the DataFrame engines give 0.
            return exp.Coalesce(
                this=exp.Sum(this=col), expressions=[exp.Literal.number(0)]
            )
        elif check_type == "has_mean":
            return exp.Avg(this=col)
        elif check_type == "has_std":
            return exp.StddevSamp(this=col)
        elif check_type == "has_cardinality":
            return exp.Count(this=exp.Distinct(expressions=[col]))
        else:
            raise NotImplementedError(
                f"AggregationAnalyzer: check_type '{check_type}' not implemented"
            )
