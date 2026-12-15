"""
SQLCore Analyzers - COMPLETE IMPLEMENTATION.

Maps business rules to SQLGlot Abstract Syntax Trees (AST).
Achieves parity with Pandas engine features (Dates, Patterns, Multi-field).
"""

import sqlglot
import sqlglot.expressions as exp

from sumeh.core.rules.rule_definition import RuleDefinition

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================


def _to_col(field: str) -> exp.Column:
    """Safely converts string field to Column expression."""
    return exp.to_column(field)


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

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        raise NotImplementedError

    @classmethod
    def analyze(cls, rule: RuleDefinition) -> exp.Expression:
        return _pass_rate(cls.row_condition(rule))


def _window_duplicate_condition(fields: list) -> exp.Expression:
    """COUNT(*) OVER (PARTITION BY fields) > 1: the row shares its key."""
    window = exp.Window(this=_count_all(), partition_by=[_to_col(f) for f in fields])
    return exp.GT(this=window, expression=exp.Literal.number(1))


def _is_null(col: exp.Expression) -> exp.Expression:
    return exp.Is(this=col.copy(), expression=exp.Null())


def _ignore_null(
    cond: exp.Expression, *cols: exp.Expression
) -> exp.Expression:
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


class CompletenessAnalyzer:
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        return exp.Not(this=exp.Is(this=_to_col(field), expression=exp.Null()))

    @staticmethod
    def analyze(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        count_val = exp.Count(this=col)
        count_all = _count_all()
        return exp.Cast(this=count_val, to=exp.DataType.build("double")) / count_all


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
        values = [exp.convert(v) for v in rule.value]

        if rule.check_type in ("is_contained_in", "is_in"):
            cond: exp.Expression = exp.In(this=col, expressions=values)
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
        # FIX: expression=exp.Null() — not kind=
        is_not_null = exp.Not(this=exp.Is(this=col, expression=exp.Null()))
        text = exp.Cast(this=col.copy(), to=exp.DataType.build("varchar"))
        is_not_empty = exp.NEQ(
            this=exp.Trim(this=text), expression=exp.Literal.string("")
        )
        cond: exp.Expression = exp.And(this=is_not_null, expression=is_not_empty)
        return cond


# ============================================================================
# CUSTOM SQL ANALYZER
# ============================================================================


class SatisfiesAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        """
        Parses rule.value as a raw SQL condition via SQLGlot.
        Input sanitization is the caller's responsibility.
        """
        cond = sqlglot.condition(str(rule.value))
        return cond


# ============================================================================
# DATE ANALYZERS
# ============================================================================


class DateAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        check_type = rule.check_type
        now = exp.CurrentDate()

        cond: exp.Expression

        if check_type == "is_today":
            cond = exp.EQ(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=now
            )

        elif check_type in ("is_t_minus_1", "is_yesterday"):
            target = exp.DateSub(this=now, expression=exp.Literal.number(1))
            cond = exp.EQ(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=target
            )

        elif check_type == "is_t_minus_2":
            target = exp.DateSub(this=now, expression=exp.Literal.number(2))
            cond = exp.EQ(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=target
            )

        elif check_type == "is_t_minus_3":
            target = exp.DateSub(this=now, expression=exp.Literal.number(3))
            cond = exp.EQ(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=target
            )

        elif check_type == "is_past_date":
            cond = exp.LT(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=now
            )

        elif check_type == "is_future_date":
            cond = exp.GT(
                this=exp.DateTrunc(unit=exp.var("DAY"), this=col), expression=now
            )

        elif check_type == "is_on_weekend":
            dow = exp.DayOfWeek(this=col)
            cond = exp.In(
                this=dow, expressions=[exp.Literal.number(1), exp.Literal.number(7)]
            )

        elif check_type == "is_on_weekday":
            dow = exp.DayOfWeek(this=col)
            cond = exp.Not(
                this=exp.In(
                    this=dow,
                    expressions=[exp.Literal.number(1), exp.Literal.number(7)],
                )
            )

        else:
            raise NotImplementedError(
                f"DateAnalyzer: check_type '{check_type}' not implemented"
            )

        return cond


class WeekdayAnalyzer(RowAnalyzer):
    """
    Handles is_on_monday … is_on_sunday.

    DOW convention: Sunday=1, Monday=2 … Saturday=7
    (BigQuery / Spark / Trino native convention).

    DuckDB and Snowflake use Sunday=0 — on those engines the result will be
    off-by-one. Use `satisfies` with engine-specific SQL for exact checks on
    those dialects.
    """

    _DOW = {
        "is_on_sunday": 1,
        "is_on_monday": 2,
        "is_on_tuesday": 3,
        "is_on_wednesday": 4,
        "is_on_thursday": 5,
        "is_on_friday": 6,
        "is_on_saturday": 7,
    }

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        day_num = WeekdayAnalyzer._DOW.get(rule.check_type)
        if day_num is None:
            raise NotImplementedError(
                f"WeekdayAnalyzer: unknown check_type '{rule.check_type}'"
            )
        dow = exp.DayOfWeek(this=col)
        cond: exp.Expression = exp.EQ(this=dow, expression=exp.Literal.number(day_num))
        return cond


class ValidateDateFormatAnalyzer(RowAnalyzer):
    """
    Checks that a column can be safely parsed as DATE.
    Transpiles to:
        BigQuery  → NOT SAFE_CAST(col AS DATE) IS NULL
        DuckDB    → NOT TRY_CAST(col AS DATE) IS NULL
        Snowflake → NOT CAST(col AS DATE) IS NULL   (raises on bad input)
        Trino     → NOT TRY_CAST(col AS DATE) IS NULL
    """

    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        try_cast = exp.TryCast(this=col, to=exp.DataType.build("date"))
        is_null = exp.Is(this=try_cast, expression=exp.Null())
        return exp.Not(this=is_null)


class DateBetweenAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        start = exp.Cast(
            this=exp.Literal.string(str(rule.value[0])), to=exp.DataType.build("date")
        )
        end = exp.Cast(
            this=exp.Literal.string(str(rule.value[1])), to=exp.DataType.build("date")
        )
        cond: exp.Expression = exp.Between(this=col, low=start, high=end)
        return cond


class DateComparisonAnalyzer(RowAnalyzer):
    @staticmethod
    def row_condition(rule: RuleDefinition) -> exp.Expression:
        field = rule.field
        if isinstance(field, list):
            field = field[0]
        col = _to_col(field)
        target = exp.Cast(
            this=exp.Literal.string(str(rule.value)), to=exp.DataType.build("date")
        )
        if rule.check_type == "is_date_after":
            cond: exp.Expression = exp.GT(this=col, expression=target)
        else:
            cond = exp.LT(this=col, expression=target)
        return cond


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
            return exp.Sum(this=col)
        elif check_type == "has_mean":
            return exp.Avg(this=col)
        elif check_type == "has_std":
            return exp.Stddev(this=col)
        elif check_type == "has_cardinality":
            return exp.Count(this=exp.Distinct(expressions=[col]))
        else:
            raise NotImplementedError(
                f"AggregationAnalyzer: check_type '{check_type}' not implemented"
            )
