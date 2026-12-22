"""
Polars-specific analyzers - COMPLETE IMPLEMENTATION.

All row-level + table-level analyzers for Polars engine.
"""

from datetime import timedelta

import polars as pl
import polars.selectors as cs

from sumeh.core import clock
from sumeh.core.logic import satisfies as satisfies_logic
from sumeh.core.logic.date_format import is_iso_format, parse_format
from sumeh.core.logic.table_checks import (
    entropy_metric,
    schema_metric,
    shannon_entropy,
)
from sumeh.core.logic.dates import (
    DAYS_BEFORE_TODAY,
    ISO_DATE_REGEX,
    WEEKDAY_NUMBERS,
    parse_rule_dates,
)
from sumeh.core.models.metrics import MetricResult
from sumeh.core.rules.rule_definition import RuleDefinition

def _missing(df: pl.DataFrame, field: str) -> pl.Expr:
    """Missing-value predicate: null, plus NaN for float columns."""
    col = pl.col(field)
    if df.schema[field].is_float():
        return col.is_null() | col.is_nan()
    return col.is_null()


def _fail_where_present(
    df: pl.DataFrame, fail_condition: pl.Expr, *fields: str
) -> pl.Expr:
    """
    Null-ignoring rule semantics: a row fails only if it violates the rule AND
    none of ``fields`` is missing. Missing values pass; completeness is the
    job of ``is_complete``.
    """
    cond = fail_condition.fill_null(False)
    for field in fields:
        cond = cond & ~_missing(df, field)
    return cond


# ============================================================================
# COMPLETENESS ANALYZERS
# ============================================================================


class CompletenessAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        null_count = df.select(_missing(df, field).sum()).item()
        null_row_ids = (
            df.with_row_index()
            .filter(_missing(df, field))
            .select("index")
            .to_series()
            .to_list()
        )

        completeness_rate = (total - null_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="completeness",
            field=field,
            value=completeness_rate,
            total_rows=total,
            affected_row_ids=null_row_ids,
            metadata={"null_count": null_count, "total_count": total},
        )


class MultiFieldCompletenessAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        fields = rule.field if isinstance(rule.field, list) else [rule.field]

        for field in fields:
            if field not in df.columns:
                raise KeyError(f"Field '{field}' not found")

        total = len(df)

        # Row has incomplete data if ANY field is null
        any_null = pl.any_horizontal([_missing(df, f) for f in fields])
        incomplete_count = df.select(any_null.sum()).item()
        incomplete_row_ids = (
            df.with_row_index().filter(any_null).select("index").to_series().to_list()
        )

        completeness_rate = (total - incomplete_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="multi_field_completeness",
            field=",".join(fields),
            value=completeness_rate,
            total_rows=total,
            affected_row_ids=incomplete_row_ids,
            metadata={
                "incomplete_count": incomplete_count,
                "total_count": total,
                "fields": fields,
            },
        )


# ============================================================================
# UNIQUENESS ANALYZERS
# ============================================================================


def _uniqueness_fail_mask(
    df: pl.DataFrame, fields: list, check_type: str
) -> pl.Series:
    """
    Rows failing a uniqueness rule: every occurrence of a repeated key.

    is_unique / are_unique ignore rows with a NULL key (SQL UNIQUE semantics);
    is_primary_key / is_composite_key fail them.
    """
    duplicated = pl.struct(fields).is_duplicated()
    null_key = pl.any_horizontal([_missing(df, f) for f in fields])
    if check_type in ("is_primary_key", "is_composite_key"):
        expr = null_key | duplicated
    else:
        expr = ~null_key & duplicated
    return df.select(expr).to_series()


class UniquenessAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)

        # Find duplicates
        duplicate_mask = _uniqueness_fail_mask(df, [field], rule.check_type)
        duplicate_count = duplicate_mask.sum()
        duplicate_row_ids = (
            df.with_row_index()
            .filter(duplicate_mask)
            .select("index")
            .to_series()
            .to_list()
        )

        uniqueness_rate = (total - duplicate_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="uniqueness",
            field=field,
            value=uniqueness_rate,
            total_rows=total,
            affected_row_ids=duplicate_row_ids,
            metadata={"duplicate_count": duplicate_count, "total_count": total},
        )


class MultiFieldUniquenessAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        fields = rule.field if isinstance(rule.field, list) else [rule.field]

        for field in fields:
            if field not in df.columns:
                raise KeyError(f"Field '{field}' not found")

        total = len(df)

        # Check duplicates on combination
        duplicate_mask = _uniqueness_fail_mask(df, fields, rule.check_type)
        duplicate_count = duplicate_mask.sum()
        duplicate_row_ids = (
            df.with_row_index()
            .filter(duplicate_mask)
            .select("index")
            .to_series()
            .to_list()
        )

        uniqueness_rate = (total - duplicate_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="multi_field_uniqueness",
            field=",".join(fields),
            value=uniqueness_rate,
            total_rows=total,
            affected_row_ids=duplicate_row_ids,
            metadata={
                "duplicate_count": duplicate_count,
                "total_count": total,
                "fields": fields,
            },
        )


# ============================================================================
# COMPARISON ANALYZERS
# ============================================================================


class ComparisonAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        check_type = rule.check_type
        threshold = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)

        # Build condition based on check_type
        if check_type == "is_equal":
            fail_condition = pl.col(field) != threshold
        elif check_type == "is_greater_than":
            fail_condition = pl.col(field) <= threshold
        elif check_type == "is_less_than":
            fail_condition = pl.col(field) >= threshold
        elif check_type == "is_greater_or_equal_than":
            fail_condition = pl.col(field) < threshold
        elif check_type == "is_less_or_equal_than":
            fail_condition = pl.col(field) > threshold
        elif check_type == "is_positive":
            fail_condition = pl.col(field) <= 0
        elif check_type == "is_negative":
            fail_condition = pl.col(field) >= 0
        elif check_type == "is_in_millions":
            fail_condition = pl.col(field) < 1_000_000
        elif check_type == "is_in_billions":
            fail_condition = pl.col(field) < 1_000_000_000
        else:
            raise ValueError(f"Unknown comparison: {check_type}")

        fail_condition = _fail_where_present(df, fail_condition, field)
        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="comparison",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={
                "fail_count": fail_count,
                "total_count": total,
                "threshold": threshold,
            },
        )


class BetweenAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        bounds = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not isinstance(bounds, list) or len(bounds) != 2:
            raise ValueError("is_between requires value=[min, max]")

        min_val, max_val = bounds
        total = len(df)

        fail_condition = _fail_where_present(
            df, (pl.col(field) < min_val) | (pl.col(field) > max_val), field
        )
        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="between",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={
                "fail_count": fail_count,
                "total_count": total,
                "min": min_val,
                "max": max_val,
            },
        )


class ColumnComparisonAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        other_field = rule.value

        if field not in df.columns or other_field not in df.columns:
            raise KeyError("Fields not found")

        total = len(df)
        fail_condition = _fail_where_present(
            df, pl.col(field) != pl.col(other_field), field, other_field
        )
        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="column_comparison",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={
                "fail_count": fail_count,
                "total_count": total,
                "compared_to": other_field,
            },
        )


# ============================================================================
# MEMBERSHIP ANALYZERS
# ============================================================================


class MembershipAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        allowed_values = rule.value
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not isinstance(allowed_values, list):
            raise ValueError("Membership check requires list of values")

        total = len(df)

        dtype = df.schema[field]
        if dtype.is_float():
            allowed_values = [
                float(value)
                for value in allowed_values
                if isinstance(value, (int, float))
            ]
        elif dtype == pl.Boolean:
            allowed_values = [
                value for value in (False, True) if value in allowed_values
            ]
        member = pl.col(field).is_in(allowed_values)
        fail_condition = (
            ~member if check_type in {"is_contained_in", "is_in"} else member
        )
        fail_condition = _fail_where_present(df, fail_condition, field)

        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="membership",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={
                "fail_count": fail_count,
                "total_count": total,
                "allowed_values": rule.value,
            },
        )


# ============================================================================
# PATTERN ANALYZERS
# ============================================================================


class PatternAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        pattern = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not pattern:
            raise ValueError("Pattern required")

        total = len(df)

        # Polars regex matching
        # Search semantics; non-strings match their text form, missing pass
        text = pl.col(field).cast(pl.Utf8)
        fail_condition = _fail_where_present(df, ~text.str.contains(pattern), field)
        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="pattern",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={
                "fail_count": fail_count,
                "total_count": total,
                "pattern": pattern,
            },
        )


class LegitAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        fail_condition = _missing(df, field) | (
            pl.col(field).cast(pl.Utf8).str.strip_chars() == ""
        )
        fail_count = df.select(fail_condition.sum()).item()
        fail_row_ids = (
            df.with_row_index()
            .filter(fail_condition)
            .select("index")
            .to_series()
            .to_list()
        )
        pass_rate = (total - fail_count) / total if total > 0 else 1.0

        return MetricResult(
            metric_type="legit",
            field=field,
            value=pass_rate,
            total_rows=total,
            affected_row_ids=fail_row_ids,
            metadata={"fail_count": fail_count, "total_count": total},
        )


# ============================================================================
# DATE ANALYZERS
# ============================================================================


def _calendar_day(df: pl.DataFrame, field: str):
    """
    Return ``(day, invalid)`` expressions: the calendar date of the column
    (wall-clock date for tz-aware values; ISO strings are parsed) and the mask
    of non-null values that are not dates.
    """
    dtype = df.schema[field]
    col = pl.col(field)
    if dtype == pl.Date:
        return col, pl.lit(False)
    if isinstance(dtype, pl.Datetime):
        return col.dt.date(), pl.lit(False)
    if dtype == pl.Null:
        return col.cast(pl.Date), pl.lit(False)
    if dtype in (pl.Utf8, pl.Categorical, pl.Enum):
        text = col.cast(pl.Utf8).str.strip_chars()
        parsed = text.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
        day = pl.when(text.str.contains(ISO_DATE_REGEX)).then(parsed)
        return day, text.is_not_null() & day.is_null()
    return pl.lit(None, dtype=pl.Date), col.is_not_null()  # not a date type


def _date_fail_condition(df: pl.DataFrame, rule: RuleDefinition):
    check = rule.check_type
    bound = parse_rule_dates(check, rule.value)  # ValueError on a bad rule value
    day, invalid = _calendar_day(df, str(rule.field))
    now = clock.today()

    if check in DAYS_BEFORE_TODAY:
        ok = day == now - timedelta(days=DAYS_BEFORE_TODAY[check])
    elif check == "is_past_date":
        ok = day < now
    elif check == "is_future_date":
        ok = day > now
    elif check == "is_date_after":
        ok = day > bound
    elif check == "is_date_before":
        ok = day < bound
    elif check == "is_date_between":
        ok = (day >= bound[0]) & (day <= bound[1])
    elif check == "is_on_weekday":
        ok = day.dt.weekday() <= 5  # Monday is 1
    elif check == "is_on_weekend":
        ok = day.dt.weekday() >= 6
    elif check in WEEKDAY_NUMBERS:
        ok = day.dt.weekday() == WEEKDAY_NUMBERS[check] + 1
    else:
        raise ValueError(f"Unknown date check: {check}")
    return invalid | (day.is_not_null() & ~ok.fill_null(True))


def _date_result(df: pl.DataFrame, rule: RuleDefinition, metric_type: str, extra=None):
    field = rule.field
    if field not in df.columns:
        raise KeyError(f"Field '{field}' not found")

    total = len(df)
    fail_condition = _date_fail_condition(df, rule)
    fail_count = df.select(fail_condition.sum()).item()
    fail_row_ids = (
        df.with_row_index().filter(fail_condition).select("index").to_series().to_list()
    )
    pass_rate = (total - fail_count) / total if total > 0 else 1.0
    return MetricResult(
        metric_type=metric_type,
        field=field,
        value=pass_rate,
        total_rows=total,
        affected_row_ids=fail_row_ids,
        metadata={"fail_count": fail_count, "total_count": total, **(extra or {})},
    )


class DateAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        return _date_result(df, rule, "date", {"check_type": rule.check_type})


class DateBetweenAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        start, end = parse_rule_dates("is_date_between", rule.value)
        return _date_result(
            df, rule, "date_between", {"start": str(start), "end": str(end)}
        )


class DateComparisonAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        target = parse_rule_dates(rule.check_type, rule.value)
        return _date_result(df, rule, "date_comparison", {"target": str(target)})


def _condition_metric(df, rule, fail_condition, metric_type, extra=None):
    """Row metric from a polars boolean expression that is TRUE for failing rows."""
    total = len(df)
    fail_count = df.select(fail_condition.sum()).item()
    fail_row_ids = (
        df.with_row_index().filter(fail_condition).select("index").to_series().to_list()
    )
    pass_rate = (total - fail_count) / total if total > 0 else 1.0
    return MetricResult(
        metric_type=metric_type,
        field=rule.field,
        value=pass_rate,
        total_rows=total,
        affected_row_ids=fail_row_ids,
        metadata={"fail_count": fail_count, "total_count": total, **(extra or {})},
    )


class ValidateDateFormatAnalyzer:
    """Dates written in the format of ``rule.value``; a missing value passes."""

    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = str(rule.field)
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if is_iso_format(rule.value):
            _, invalid = _calendar_day(df, field)
            fail_condition = invalid  # missing values pass
        else:
            parsed = parse_format(rule.value)  # ValueError on an unsupported pattern
            col = pl.col(field)
            text = (
                col.dt.strftime("%Y-%m-%d %H:%M:%S")
                if df.schema[field].base_type() == pl.Datetime
                else col.cast(pl.Utf8)
            )
            ok = text.map_elements(parsed.is_valid, return_dtype=pl.Boolean)
            fail_condition = ~ok.fill_null(True)  # missing values pass
        return _condition_metric(
            df, rule, fail_condition, "date_format", {"format": rule.value}
        )


# ============================================================================
# CUSTOM SQL
# ============================================================================


class SatisfiesAnalyzer:
    """``rule.value`` is a SQL condition; only rows where it is TRUE pass."""

    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        condition = satisfies_logic.parse_condition(rule)
        passing = pl.sql_expr(condition.sql(dialect="postgres"))
        df = df.with_columns(cs.float().fill_nan(None))
        # A literal SQL predicate must also produce one result per input row.
        fail_condition = pl.int_range(pl.len()).is_not_null() & ~passing.fill_null(
            False
        )
        return _condition_metric(
            df, rule, fail_condition, "satisfies", {"condition": rule.value}
        )


# ============================================================================
# TABLE-LEVEL ANALYZERS
# ============================================================================


class EntropyAnalyzer:
    """Shannon entropy in bits of the non-missing values of a column."""

    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = str(rule.field)
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        col = df.get_column(field)
        counts = col.drop_nulls()
        if counts.dtype.is_float():
            counts = counts.filter(~counts.is_nan())
        freq = counts.value_counts().get_column("count").to_list()
        return entropy_metric(rule, shannon_entropy(freq), len(df))


class SchemaAnalyzer:
    """Compares the schema of the frame with the one in ``rule.value``."""

    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        internal = [c for c in df.columns if c == "_dq_errors" or c.startswith("__sumeh_row_idx__")]
        return schema_metric(df.drop(internal), rule)


class AggregationAnalyzer:
    @staticmethod
    def analyze(df: pl.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        if check_type == "has_min":
            actual = df.select(pl.col(field).min()).item()
        elif check_type == "has_max":
            actual = df.select(pl.col(field).max()).item()
        elif check_type == "has_sum":
            actual = df.select(pl.col(field).sum()).item()
        elif check_type == "has_mean":
            actual = df.select(pl.col(field).mean()).item()
        elif check_type == "has_std":
            actual = df.select(pl.col(field).std()).item()
        elif check_type == "has_cardinality":
            present = df.filter(~_missing(df, field))
            actual = present.select(pl.col(field).n_unique()).item()
        else:
            raise ValueError(f"Unknown aggregation: {check_type}")

        return MetricResult(
            metric_type="aggregation",
            field=field,
            value=float(actual) if actual is not None else None,
            total_rows=len(df),
            affected_row_ids=[],
            metadata={
                "metric": check_type,
                "value": float(actual) if actual is not None else None,
            },
        )
