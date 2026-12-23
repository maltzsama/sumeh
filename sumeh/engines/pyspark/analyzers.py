"""
PySpark analyzers using Column API (zero UDFs) - COMPLETE.

Pure JVM operations for maximum performance.
All 48+ validation rules implemented.

Every analyzer exposes its metric as Spark aggregate expressions
(:meth:`RowAnalyzer.aggregates`, :meth:`AggregationAnalyzer.aggregates`) plus a
function that builds the :class:`MetricResult` from the resulting row
(``metric_from``). The engine puts the expressions of all rules into ONE
``df.agg(...)``, so the input is scanned once however many rules there are.
There are two exceptions. Uniqueness needs a ``groupBy`` on the key, so
:class:`UniquenessAnalyzer` computes its metric with one extra job per
distinct key set (shared by every rule on the same key). Cardinality
(:class:`CardinalityAnalyzer`) runs in its own aggregation, shared by every
``has_cardinality`` rule.
"""

import datetime
import math
from functools import reduce
from typing import Any, Dict, List, Sequence, Union

import sqlglot.expressions as sqlglot_exp
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, TimestampNTZType, TimestampType

from sumeh.core import clock
from sumeh.core.logic import satisfies as satisfies_logic
from sumeh.core.logic.date_format import is_iso_format, parse_format
from sumeh.core.logic.table_checks import entropy_metric, schema_metric
from sumeh.core.logic.dates import (
    DAYS_BEFORE_TODAY,
    ISO_DATE_REGEX,
    WEEKDAY_NUMBERS,
    parse_rule_dates,
)
from sumeh.core.models.metrics import MetricResult
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pyspark.dataframe import column


def _require_columns(df: DataFrame, *fields: str) -> None:
    for field in fields:
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")


def _fields_of(rule: RuleDefinition) -> list:
    return list(rule.field) if isinstance(rule.field, list) else [rule.field]


def _missing(df: DataFrame, field: str) -> Column:
    """Missing-value predicate: NULL, plus NaN for float/double columns."""
    col = column(field)
    if df.schema[field].simpleString() in ("double", "float"):
        return col.isNull() | F.isnan(col)
    return col.isNull()


def _fail_where_present(df: DataFrame, fail_condition: Column, *fields: str) -> Column:
    """
    Null-ignoring rule semantics: a row fails only if it violates the rule AND
    none of ``fields`` is missing. Missing values pass; completeness is the
    job of ``is_complete``.
    """
    cond = F.coalesce(fail_condition, F.lit(False))
    for field in fields:
        cond = cond & ~_missing(df, field)
    return cond


class RowAnalyzer:
    """
    Base for row-level analyzers.

    Subclasses define :meth:`fail_condition`, a Column that is TRUE for rows
    violating the rule. The metric (:meth:`analyze`) and the per-row error
    flagging used for bifurcation both use :meth:`row_fail`, so they cannot
    disagree. A NULL condition never counts as failing (``coalesce(.., false)``),
    exactly as the metric always treated it.
    """

    metric_type = "row"
    count_key = "fail_count"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        raise NotImplementedError

    @classmethod
    def extra_metadata(cls, rule: RuleDefinition) -> dict:
        return {}

    @classmethod
    def metric_field(cls, rule: RuleDefinition) -> Union[str, List[str]]:
        return rule.field

    @classmethod
    def row_fail(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        """Never-NULL boolean Column: TRUE for each row failing ``rule``."""
        return F.coalesce(cls.fail_condition(df, rule), F.lit(False))

    @classmethod
    def aggregates(cls, df: DataFrame, rule: RuleDefinition) -> Dict[str, Column]:
        """Aggregate expressions (name -> Column) whose row feeds ``metric_from``."""
        fail = cls.row_fail(df, rule)
        return {"fails": F.sum(F.when(fail, 1).otherwise(0))}

    @classmethod
    def metric_from(
        cls, rule: RuleDefinition, values: Dict[str, Any], total: int
    ) -> MetricResult:
        fail_count = values["fails"] or 0
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        metadata = {cls.count_key: fail_count, "total_count": total}
        metadata.update(cls.extra_metadata(rule))
        return MetricResult(
            metric_type=cls.metric_type,
            field=cls.metric_field(rule),
            value=pass_rate,
            total_rows=total,
            affected_row_ids=[],
            metadata=metadata,
        )

    @classmethod
    def analyze(cls, df: DataFrame, rule: RuleDefinition) -> MetricResult:
        """Standalone evaluation (one job); the engine batches rules instead."""
        return analyze_one(df, rule, cls)


def analyze_one(df: DataFrame, rule: RuleDefinition, analyzer) -> MetricResult:
    """Evaluate a single rule with its own ``df.agg`` (total count included)."""
    exprs = analyzer.aggregates(df, rule)
    names = list(exprs)
    row = df.agg(
        F.count(F.lit(1)).alias("__total"),
        *[exprs[n].alias(f"__v{i}") for i, n in enumerate(names)],
    ).collect()[0]
    values = {n: row[f"__v{i}"] for i, n in enumerate(names)}
    return analyzer.metric_from(rule, values, row["__total"])


# COMPLETENESS ANALYZERS
class CompletenessAnalyzer(RowAnalyzer):
    metric_type = "completeness"
    count_key = "null_count"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        _require_columns(df, field)
        return _missing(df, field)


class MultiFieldCompletenessAnalyzer(RowAnalyzer):
    metric_type = "multi_field_completeness"
    count_key = "incomplete_count"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        fields = _fields_of(rule)
        _require_columns(df, *fields)
        # Row is incomplete if ANY field is null
        return reduce(lambda a, b: a | b, [_missing(df, f) for f in fields])

    @classmethod
    def metric_field(cls, rule):
        return ",".join(_fields_of(rule))

    @classmethod
    def extra_metadata(cls, rule):
        return {"fields": _fields_of(rule)}


# UNIQUENESS ANALYZERS
class UniquenessAnalyzer(RowAnalyzer):
    """
    Uniqueness is not an aggregate over single rows: the metric needs a
    ``groupBy`` on the key. The engine therefore does not put it in the combined
    ``df.agg``; it runs :meth:`group_counts` once per distinct key set, and
    every rule on that key set (e.g. ``is_unique`` and ``is_primary_key`` on the
    same column) shares that one job. ``fail_condition`` (a window count) is
    still what flags rows for bifurcation.
    """

    metric_type = "uniqueness"
    count_key = "duplicate_count"
    needs_group = True

    @classmethod
    def key_fields(cls, df: DataFrame, rule: RuleDefinition) -> tuple:
        fields = _fields_of(rule)
        _require_columns(df, *fields)
        return tuple(fields)

    @classmethod
    def aggregates(cls, df: DataFrame, rule: RuleDefinition) -> Dict[str, Column]:
        raise NotImplementedError("uniqueness is computed with a groupBy job")

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        fields = _fields_of(rule)
        _require_columns(df, *fields)
        # Not row-local: a row fails when its key is shared with another row.
        # is_unique / are_unique ignore NULL keys (SQL UNIQUE semantics);
        # is_primary_key / is_composite_key fail them.
        null_key = reduce(lambda a, b: a | b, [_missing(df, f) for f in fields])
        window = Window.partitionBy(*[column(f) for f in fields])
        duplicated = F.count(F.lit(1)).over(window) > 1
        if rule.check_type in ("is_primary_key", "is_composite_key"):
            return null_key | duplicated
        return ~null_key & duplicated

    @classmethod
    def group_counts(cls, df: DataFrame, fields: Sequence[str]) -> Dict[str, int]:
        """One groupBy job: rows with a missing key, and rows sharing a key."""
        null_key = reduce(lambda a, b: a | b, [_missing(df, f) for f in fields])
        cnt = F.col("__sumeh_cnt")
        row = (
            df.groupBy(*[column(f) for f in fields])
            .agg(F.count(F.lit(1)).alias("__sumeh_cnt"))
            .agg(
                F.sum(F.when(null_key, cnt).otherwise(0)).alias("null_rows"),
                F.sum(F.when(~null_key & (cnt > 1), cnt).otherwise(0)).alias(
                    "dup_rows"
                ),
            )
            .collect()[0]
        )
        return {"null_rows": row["null_rows"] or 0, "dup_rows": row["dup_rows"] or 0}

    @classmethod
    def metric_from_group(
        cls, rule: RuleDefinition, counts: Dict[str, int], total: int
    ) -> MetricResult:
        # Primary / composite keys also fail rows with a missing key part.
        is_key = rule.check_type in ("is_primary_key", "is_composite_key")
        fails = counts["dup_rows"] + (counts["null_rows"] if is_key else 0)
        return cls.metric_from(rule, {"fails": fails}, total)

    @classmethod
    def analyze(cls, df: DataFrame, rule: RuleDefinition) -> MetricResult:
        fields = cls.key_fields(df, rule)
        counts = cls.group_counts(df, fields)
        return cls.metric_from_group(rule, counts, df.count())


class MultiFieldUniquenessAnalyzer(UniquenessAnalyzer):
    metric_type = "multi_field_uniqueness"

    @classmethod
    def metric_field(cls, rule):
        return ",".join(_fields_of(rule))

    @classmethod
    def extra_metadata(cls, rule):
        return {"fields": _fields_of(rule)}


# COMPARISON ANALYZERS
class ComparisonAnalyzer(RowAnalyzer):
    metric_type = "comparison"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        check_type = rule.check_type
        threshold = rule.value
        _require_columns(df, field)

        col_fail = ComparisonAnalyzer._raw_fail(field, check_type, threshold)
        return _fail_where_present(df, col_fail, field)

    @staticmethod
    def _raw_fail(field, check_type, threshold) -> Column:
        if check_type == "is_equal":
            return column(field) != threshold
        if check_type == "is_greater_than":
            return column(field) <= threshold
        if check_type == "is_less_than":
            return column(field) >= threshold
        if check_type == "is_greater_or_equal_than":
            return column(field) < threshold
        if check_type == "is_less_or_equal_than":
            return column(field) > threshold
        if check_type == "is_positive":
            return column(field) <= 0
        if check_type == "is_negative":
            return column(field) >= 0
        if check_type == "is_in_millions":
            return column(field) < 1_000_000
        if check_type == "is_in_billions":
            return column(field) < 1_000_000_000
        raise ValueError(f"Unknown comparison: {check_type}")

    @classmethod
    def extra_metadata(cls, rule):
        return {"threshold": rule.value}


class BetweenAnalyzer(RowAnalyzer):
    metric_type = "between"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        bounds = rule.value
        _require_columns(df, field)
        if not isinstance(bounds, list) or len(bounds) != 2:
            raise ValueError("is_between requires value=[min, max]")
        min_val, max_val = bounds
        return _fail_where_present(
            df, (column(field) < min_val) | (column(field) > max_val), field
        )

    @classmethod
    def extra_metadata(cls, rule):
        bounds = rule.value
        if isinstance(bounds, list) and len(bounds) == 2:
            return {"min": bounds[0], "max": bounds[1]}
        return {}


class ColumnComparisonAnalyzer(RowAnalyzer):
    metric_type = "column_comparison"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        other_field = rule.value
        if field not in df.columns or other_field not in df.columns:
            raise KeyError("Fields not found")
        return _fail_where_present(
            df, column(field) != column(other_field), field, other_field
        )

    @classmethod
    def extra_metadata(cls, rule):
        return {"compared_to": rule.value}


# MEMBERSHIP ANALYZERS
class MembershipAnalyzer(RowAnalyzer):
    metric_type = "membership"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        allowed_values = rule.value
        _require_columns(df, field)
        if not isinstance(allowed_values, list):
            raise ValueError("Membership requires list of values")
        # NULL in an IN list turns every non-match into NULL (neither pass nor fail).
        allowed_values = [v for v in allowed_values if v is not None]

        if rule.check_type in ["is_contained_in", "is_in"]:
            fail = ~column(field).isin(allowed_values)
        else:  # not_contained_in, not_in
            fail = column(field).isin(allowed_values)
        return _fail_where_present(df, fail, field)

    @classmethod
    def extra_metadata(cls, rule):
        return {"allowed_values": rule.value}


# PATTERN ANALYZERS
class PatternAnalyzer(RowAnalyzer):
    metric_type = "pattern"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        pattern = rule.value
        _require_columns(df, field)
        if not pattern:
            raise ValueError("Pattern required")
        # rlike is a search (unanchored); non-strings match their text form
        text = column(field).cast("string")
        return _fail_where_present(df, ~text.rlike(pattern), field)

    @classmethod
    def extra_metadata(cls, rule):
        return {"pattern": rule.value}


class LegitAnalyzer(RowAnalyzer):
    metric_type = "legit"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        _require_columns(df, field)
        return _missing(df, field) | ~column(field).cast("string").rlike(r"\S")


# DATE ANALYZERS
def _calendar_day(df: DataFrame, field: str):
    """
    Return ``(day, invalid)`` columns: the calendar date of ``field`` and the
    mask of non-null values that are not dates.

    DATE columns are used as is. TIMESTAMP columns are reduced to the date in
    the Spark session time zone (Spark stores an instant, not a zone). Other
    columns are read as text: ISO strings are parsed, anything else is invalid.
    """
    dtype = df.schema[field].dataType
    col = column(field)
    if isinstance(dtype, DateType):
        return col, F.lit(False)
    if isinstance(dtype, (TimestampType, TimestampNTZType)):
        return F.to_date(col), F.lit(False)
    escaped = field.replace("`", "``")
    text = F.trim(col.cast("string"))
    # try_cast never raises, even with ANSI mode on (the Spark 4 default).
    parsed = F.expr(
        f"try_cast(substring(trim(cast(`{escaped}` as string)), 1, 10) as date)"
    )
    day = F.when(text.rlike(ISO_DATE_REGEX), parsed)
    return day, col.isNotNull() & day.isNull()


def _date_fail(df: DataFrame, rule: RuleDefinition) -> Column:
    field = str(rule.field)
    check = rule.check_type
    _require_columns(df, field)
    bound = parse_rule_dates(check, rule.value)  # ValueError on a bad rule value
    day, invalid = _calendar_day(df, field)
    now = clock.today()  # injected as a DATE literal, never current_date()
    weekday = (F.dayofweek(day) + 5) % 7  # Monday=0 (Spark: Sunday=1)

    if check in DAYS_BEFORE_TODAY:
        ok = day == F.lit(now - datetime.timedelta(days=DAYS_BEFORE_TODAY[check]))
    elif check == "is_past_date":
        ok = day < F.lit(now)
    elif check == "is_future_date":
        ok = day > F.lit(now)
    elif check == "is_date_after":
        ok = day > F.lit(bound)
    elif check == "is_date_before":
        ok = day < F.lit(bound)
    elif check == "is_date_between":
        ok = (day >= F.lit(bound[0])) & (day <= F.lit(bound[1]))
    elif check == "is_on_weekday":
        ok = weekday < 5
    elif check == "is_on_weekend":
        ok = weekday >= 5
    elif check in WEEKDAY_NUMBERS:
        ok = weekday == WEEKDAY_NUMBERS[check]
    else:
        raise ValueError(f"Unknown date check: {check}")
    return invalid | F.coalesce(day.isNotNull() & ~ok, F.lit(False))


class DateAnalyzer(RowAnalyzer):
    metric_type = "date"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        return _date_fail(df, rule)


class DateBetweenAnalyzer(RowAnalyzer):
    metric_type = "date_between"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        return _date_fail(df, rule)

    @classmethod
    def extra_metadata(cls, rule):
        try:
            start, end = parse_rule_dates("is_date_between", rule.value)
        except ValueError:
            return {}
        return {"start": str(start), "end": str(end)}


class DateComparisonAnalyzer(RowAnalyzer):
    metric_type = "date_comparison"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        return _date_fail(df, rule)

    @classmethod
    def extra_metadata(cls, rule):
        return {"target": str(rule.value)}


# DATE FORMAT & CUSTOM SQL
class ValidateDateFormatAnalyzer(RowAnalyzer):
    """Dates written in the format of ``rule.value``; a missing value passes."""

    metric_type = "date_format"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        field = str(rule.field)
        _require_columns(df, field)
        if is_iso_format(rule.value):
            day, invalid = _calendar_day(df, field)
            return invalid  # missing values pass
        # Same anchored regex + calendar guard the SQL engines generate
        from sumeh.engines.sql_core.analyzers import format_pass_condition

        passing = format_pass_condition(
            sqlglot_exp.column(field, quoted=True), parse_format(rule.value)
        )
        return ~_missing(df, field) & ~F.coalesce(
            F.expr(passing.sql(dialect="spark")), F.lit(False)
        )

    @classmethod
    def extra_metadata(cls, rule):
        return {"format": rule.value}


class SatisfiesAnalyzer(RowAnalyzer):
    """``rule.value`` is a SQL condition; only rows where it is TRUE pass."""

    metric_type = "satisfies"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        condition = satisfies_logic.parse_condition(rule)
        return ~F.coalesce(F.expr(condition.sql(dialect="spark")), F.lit(False))

    @classmethod
    def extra_metadata(cls, rule):
        return {"condition": rule.value}


# TABLE-LEVEL ANALYZERS: ENTROPY & SCHEMA
class EntropyAnalyzer:
    """
    Shannon entropy (bits) of the non-missing values of a column. Needs the
    value counts, so, like uniqueness, it runs one ``groupBy`` job (the engine
    does not fold it into the combined ``df.agg``).
    """

    needs_group = True
    _TAG = "__sumeh_entropy__"

    @classmethod
    def key_fields(cls, df: DataFrame, rule: RuleDefinition) -> tuple:
        field = str(rule.field)
        _require_columns(df, field)
        return (cls._TAG, field)

    @classmethod
    def group_counts(cls, df: DataFrame, fields: Sequence[str]) -> Dict[str, float]:
        field = fields[1]
        counts = (
            df.where(~_missing(df, field))
            .groupBy(column(field))
            .agg(F.count(F.lit(1)).alias("__sumeh_cnt"))
        )
        c = F.col("__sumeh_cnt").cast("double")
        row = counts.agg(
            F.sum(c).alias("n"), F.sum(c * F.log2(c)).alias("clogc")
        ).collect()[0]
        n, clogc = row["n"], row["clogc"]
        if not n:
            return {"entropy": 0.0}
        # H = -sum(p log2 p) = log2(N) - sum(c log2 c) / N
        return {"entropy": max(math.log2(n) - clogc / n, 0.0)}

    @classmethod
    def metric_from_group(
        cls, rule: RuleDefinition, counts: Dict[str, float], total: int
    ) -> MetricResult:
        return entropy_metric(rule, counts["entropy"], total)

    @classmethod
    def analyze(cls, df: DataFrame, rule: RuleDefinition) -> MetricResult:
        counts = cls.group_counts(df, cls.key_fields(df, rule))
        return cls.metric_from_group(rule, counts, df.count())


class SchemaAnalyzer:
    """
    Compares the schema of the DataFrame with the one in ``rule.value``. The
    schema is metadata: no Spark job runs, the engine evaluates it directly
    (``eager``).
    """

    eager = True

    @staticmethod
    def analyze(df: DataFrame, rule: RuleDefinition) -> MetricResult:
        return schema_metric(df.drop("_dq_errors"), rule)


# TABLE-LEVEL AGGREGATION ANALYZERS
class AggregationAnalyzer:
    @staticmethod
    def aggregates(df: DataFrame, rule: RuleDefinition) -> Dict[str, Column]:
        """Table-level aggregation as a Column, evaluated in the shared agg."""
        field = str(rule.field)
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        if check_type == "has_min":
            return {"value": F.min(column(field))}
        if check_type == "has_max":
            return {"value": F.max(column(field))}
        if check_type == "has_sum":
            return {"value": F.sum(column(field))}
        if check_type == "has_mean":
            return {"value": F.mean(column(field))}
        if check_type == "has_std":
            return {"value": F.stddev(column(field))}
        raise ValueError(f"Unknown aggregation: {check_type}")

    @staticmethod
    def metric_from(
        rule: RuleDefinition, values: Dict[str, Any], total: int
    ) -> MetricResult:
        actual = values["value"]
        return MetricResult(
            metric_type="aggregation",
            field=str(rule.field),
            value=float(actual) if actual is not None else 0.0,
            total_rows=total,
            affected_row_ids=[],
            metadata={
                "metric": rule.check_type,
                "value": float(actual) if actual is not None else 0.0,
            },
        )

    @classmethod
    def analyze(cls, df: DataFrame, rule: RuleDefinition) -> MetricResult:
        return analyze_one(df, rule, cls)


class CardinalityAnalyzer(AggregationAnalyzer):
    """
    Distinct count, kept out of the combined ``df.agg`` (``is_distinct``).

    Spark plans an aggregation that contains a distinct count in several
    stages, and every other aggregate of the same ``df.agg`` goes through them:
    one cardinality rule slows down all the value rules. The engine runs all
    distinct counts in a second aggregation that reads only their columns.
    """

    is_distinct = True

    @staticmethod
    def aggregates(df: DataFrame, rule: RuleDefinition) -> Dict[str, Column]:
        field = str(rule.field)
        _require_columns(df, field)
        return {"value": F.countDistinct(column(field))}
