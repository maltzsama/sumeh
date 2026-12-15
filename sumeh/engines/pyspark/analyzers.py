"""
PySpark analyzers using Column API (zero UDFs) - COMPLETE.

Pure JVM operations for maximum performance.
All 48+ validation rules implemented.
"""

import datetime
from functools import reduce
from typing import List, Union

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, TimestampNTZType, TimestampType

from sumeh.core import clock
from sumeh.core.logic.dates import (
    DAYS_BEFORE_TODAY,
    ISO_DATE_REGEX,
    WEEKDAY_NUMBERS,
    parse_rule_dates,
)
from sumeh.core.models.metrics import MetricResult
from sumeh.core.rules.rule_definition import RuleDefinition


def _require_columns(df: DataFrame, *fields: str) -> None:
    for field in fields:
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")


def _fields_of(rule: RuleDefinition) -> list:
    return list(rule.field) if isinstance(rule.field, list) else [rule.field]


def _missing(df: DataFrame, field: str) -> Column:
    """Missing-value predicate: NULL, plus NaN for float/double columns."""
    col = F.col(field)
    if df.schema[field].simpleString() in ("double", "float"):
        return col.isNull() | F.isnan(col)
    return col.isNull()


def _fail_where_present(
    df: DataFrame, fail_condition: Column, *fields: str
) -> Column:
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
    def analyze(cls, df: DataFrame, rule: RuleDefinition) -> MetricResult:
        fail = cls.row_fail(df, rule).alias("__sumeh_fail")
        result = (
            df.select(fail)
            .agg(
                F.count(F.lit(1)).alias("total"),
                F.sum(F.when(F.col("__sumeh_fail"), 1).otherwise(0)).alias("fails"),
            )
            .collect()[0]
        )
        total = result["total"]
        fail_count = result["fails"] or 0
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
    metric_type = "uniqueness"
    count_key = "duplicate_count"

    @classmethod
    def fail_condition(cls, df: DataFrame, rule: RuleDefinition) -> Column:
        fields = _fields_of(rule)
        _require_columns(df, *fields)
        # Not row-local: a row fails when its key is shared with another row.
        # is_unique / are_unique ignore NULL keys (SQL UNIQUE semantics);
        # is_primary_key / is_composite_key fail them.
        null_key = reduce(lambda a, b: a | b, [_missing(df, f) for f in fields])
        duplicated = F.count(F.lit(1)).over(Window.partitionBy(*fields)) > 1
        if rule.check_type in ("is_primary_key", "is_composite_key"):
            return null_key | duplicated
        return ~null_key & duplicated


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
            return F.col(field) != threshold
        if check_type == "is_greater_than":
            return F.col(field) <= threshold
        if check_type == "is_less_than":
            return F.col(field) >= threshold
        if check_type == "is_greater_or_equal_than":
            return F.col(field) < threshold
        if check_type == "is_less_or_equal_than":
            return F.col(field) > threshold
        if check_type == "is_positive":
            return F.col(field) <= 0
        if check_type == "is_negative":
            return F.col(field) >= 0
        if check_type == "is_in_millions":
            return F.col(field) < 1_000_000
        if check_type == "is_in_billions":
            return F.col(field) < 1_000_000_000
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
            df, (F.col(field) < min_val) | (F.col(field) > max_val), field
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
            df, F.col(field) != F.col(other_field), field, other_field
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

        if rule.check_type in ["is_contained_in", "is_in"]:
            fail = ~F.col(field).isin(allowed_values)
        else:  # not_contained_in, not_in
            fail = F.col(field).isin(allowed_values)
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
        text = F.col(field).cast("string")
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
        return _missing(df, field) | ~F.col(field).cast("string").rlike(r"\S")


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
    col = F.col(field)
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


# TABLE-LEVEL AGGREGATION ANALYZERS
class AggregationAnalyzer:
    @staticmethod
    def analyze(df: DataFrame, rule: RuleDefinition) -> MetricResult:
        """Table-level aggregations."""
        field = str(rule.field)
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        if check_type == "has_min":
            actual = df.agg(F.min(field).alias("value")).collect()[0]["value"]
        elif check_type == "has_max":
            actual = df.agg(F.max(field).alias("value")).collect()[0]["value"]
        elif check_type == "has_sum":
            actual = df.agg(F.sum(field).alias("value")).collect()[0]["value"]
        elif check_type == "has_mean":
            actual = df.agg(F.mean(field).alias("value")).collect()[0]["value"]
        elif check_type == "has_std":
            actual = df.agg(F.stddev(field).alias("value")).collect()[0]["value"]
        elif check_type == "has_cardinality":
            actual = df.agg(F.countDistinct(field).alias("value")).collect()[0]["value"]
        else:
            raise ValueError(f"Unknown aggregation: {check_type}")

        return MetricResult(
            metric_type="aggregation",
            field=field,
            value=float(actual) if actual is not None else 0.0,
            total_rows=df.count(),
            affected_row_ids=[],
            metadata={
                "metric": check_type,
                "value": float(actual) if actual is not None else 0.0,
            },
        )
