"""
Pandas-specific analyzers - COMPLETE IMPLEMENTATION.

All row-level + table-level analyzers for pandas engine.
"""

import pandas as pd

from sumeh.core import clock
from sumeh.core.logic.dates import parse_rule_dates
from sumeh.core.models.metrics import MetricResult
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.logic import satisfies as satisfies_logic
from sumeh.core.logic.table_checks import (
    entropy_metric,
    schema_metric,
    shannon_entropy,
)
from sumeh.engines.pandas.dates import date_fail_mask, date_format_fail_mask


def _plain(series: pd.Series) -> pd.Series:
    """
    Categorical columns compare by their values, like plain columns (and like
    the other engines). Unordered categoricals otherwise reject ``<``/``>``.
    """
    if isinstance(series.dtype, pd.CategoricalDtype):
        return series.astype(object)
    return series


def _fail_where_present(fail_mask: pd.Series, *columns: pd.Series) -> pd.Series:
    """
    Null-ignoring rule semantics: a row fails only if it violates the rule AND
    none of ``columns`` is missing (None / NaN / pd.NA / NaT). Missing values
    pass; completeness is the job of ``is_complete``.
    """
    mask = fail_mask.fillna(False).astype(bool)
    for column in columns:
        mask = mask & column.notna()
    return mask


# ============================================================================
# COMPLETENESS ANALYZERS
# ============================================================================


class CompletenessAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        null_mask = df[field].isna()
        null_count = int(null_mask.sum())
        null_row_ids = df.index[null_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        fields = rule.field if isinstance(rule.field, list) else [rule.field]
        for field in fields:
            if field not in df.columns:
                raise KeyError(f"Field '{field}' not found")

        total = len(df)
        any_null_mask = df[fields].isna().any(axis=1)
        incomplete_count = int(any_null_mask.sum())
        incomplete_row_ids = df.index[any_null_mask].tolist()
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
    df: pd.DataFrame, fields: list, check_type: str
) -> pd.Series:
    """
    Rows failing a uniqueness rule: every occurrence of a repeated key.

    is_unique / are_unique ignore rows with a NULL key (SQL UNIQUE semantics);
    is_primary_key / is_composite_key fail them.
    """
    duplicated = df[fields].duplicated(keep=False)
    null_key = df[fields].isna().any(axis=1)
    if check_type in ("is_primary_key", "is_composite_key"):
        return null_key | duplicated
    return ~null_key & duplicated


class UniquenessAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        duplicate_mask = _uniqueness_fail_mask(df, [field], rule.check_type)
        duplicate_count = int(duplicate_mask.sum())
        duplicate_row_ids = df.index[duplicate_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        fields = rule.field if isinstance(rule.field, list) else [rule.field]
        for field in fields:
            if field not in df.columns:
                raise KeyError(f"Field '{field}' not found")

        total = len(df)
        duplicate_mask = _uniqueness_fail_mask(df, fields, rule.check_type)
        duplicate_count = int(duplicate_mask.sum())
        duplicate_row_ids = df.index[duplicate_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        check_type = rule.check_type
        threshold = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        col = _plain(df[field])

        # Determine comparison
        if check_type == "is_equal":
            fail_mask = col != threshold
        elif check_type == "is_greater_than":
            fail_mask = col <= threshold
        elif check_type == "is_less_than":
            fail_mask = col >= threshold
        elif check_type == "is_greater_or_equal_than":
            fail_mask = col < threshold
        elif check_type == "is_less_or_equal_than":
            fail_mask = col > threshold
        elif check_type == "is_positive":
            fail_mask = col <= 0
        elif check_type == "is_negative":
            fail_mask = col >= 0
        elif check_type == "is_in_millions":
            fail_mask = col < 1_000_000
        elif check_type == "is_in_billions":
            fail_mask = col < 1_000_000_000
        else:
            raise ValueError(f"Unknown comparison: {check_type}")

        fail_mask = _fail_where_present(fail_mask, df[field])
        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        bounds = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not isinstance(bounds, list) or len(bounds) != 2:
            raise ValueError("is_between requires value=[min, max]")

        min_val, max_val = bounds
        total = len(df)
        col = _plain(df[field])
        fail_mask = _fail_where_present(~col.between(min_val, max_val), df[field])
        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        other_field = rule.value

        if field not in df.columns or other_field not in df.columns:
            raise KeyError("Fields not found")

        total = len(df)
        fail_mask = _fail_where_present(
            _plain(df[field]) != _plain(df[other_field]), df[field], df[other_field]
        )
        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        allowed_values = rule.value
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not isinstance(allowed_values, list):
            raise ValueError("Membership check requires list of values")

        total = len(df)

        if check_type in ["is_contained_in", "is_in"]:
            fail_mask = ~df[field].isin(allowed_values)
        else:  # not_contained_in, not_in
            fail_mask = df[field].isin(allowed_values)
        fail_mask = _fail_where_present(fail_mask, df[field])

        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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
                "allowed_values": allowed_values,
            },
        )


# ============================================================================
# PATTERN ANALYZERS
# ============================================================================


class PatternAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        pattern = rule.value

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        if not pattern:
            raise ValueError("Pattern required")

        total = len(df)
        # Stringify only non-missing values so NaN/None never become "nan"/"None"
        series = df[field]
        # (object round trip: masked Int64/Float64 cannot hold strings, and
        # nullable ints must render as "10", not "10.0").
        text = _plain(series).astype(object).where(series.notna(), None)
        text = text.map(lambda v: v if v is None else str(v))
        # Search semantics (re.search), unanchored; missing values pass
        fail_mask = _fail_where_present(
            ~text.str.contains(pattern, regex=True, na=False), series
        )
        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        total = len(df)
        fail_mask = df[field].isna() | (df[field].astype(str).str.strip() == "")
        fail_count = int(fail_mask.sum())
        fail_row_ids = df.index[fail_mask].tolist()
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


def _date_result(df, rule, metric_type, extra=None):
    field = rule.field
    if field not in df.columns:
        raise KeyError(f"Field '{field}' not found")
    fail_mask = date_fail_mask(df[field], rule.check_type, rule.value, clock.today())
    total = len(df)
    fail_count = int(fail_mask.sum())
    pass_rate = (total - fail_count) / total if total > 0 else 1.0
    return MetricResult(
        metric_type=metric_type,
        field=field,
        value=pass_rate,
        total_rows=total,
        affected_row_ids=df.index[fail_mask].tolist(),
        metadata={"fail_count": fail_count, "total_count": total, **(extra or {})},
    )


class DateAnalyzer:
    """Relative and weekday date rules; see ``sumeh.engines.pandas.dates``."""

    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        return _date_result(df, rule, "date")


class DateBetweenAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        start, end = parse_rule_dates("is_date_between", rule.value)
        return _date_result(
            df, rule, "date_between", {"start": str(start), "end": str(end)}
        )


class DateComparisonAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        target = parse_rule_dates(rule.check_type, rule.value)
        return _date_result(df, rule, "date_comparison", {"target": str(target)})


def _mask_metric(df, rule, fail_mask, metric_type, extra=None):
    total = len(df)
    fail_count = int(fail_mask.sum())
    pass_rate = (total - fail_count) / total if total > 0 else 1.0
    return MetricResult(
        metric_type=metric_type,
        field=rule.field,
        value=pass_rate,
        total_rows=total,
        affected_row_ids=df.index[fail_mask].tolist(),
        metadata={"fail_count": fail_count, "total_count": total, **(extra or {})},
    )


class ValidateDateFormatAnalyzer:
    """Dates written in the format of ``rule.value``; a missing value passes."""

    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        fail_mask = date_format_fail_mask(df[field], rule.value)
        return _mask_metric(df, rule, fail_mask, "date_format", {"format": rule.value})


# ============================================================================
# CUSTOM SQL
# ============================================================================


class SatisfiesAnalyzer:
    """``rule.value`` is a SQL condition; only rows where it is TRUE pass."""

    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        fail_mask = satisfies_logic.fail_mask(df, rule)
        return _mask_metric(
            df, rule, fail_mask, "satisfies", {"condition": rule.value}
        )


# ============================================================================
# TABLE-LEVEL ANALYZERS
# ============================================================================


class EntropyAnalyzer:
    """Shannon entropy in bits of the non-missing values of a column."""

    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")
        counts = df[field].value_counts(dropna=True)
        return entropy_metric(rule, shannon_entropy(counts.tolist()), len(df))


class SchemaAnalyzer:
    """Compares the schema of the frame with the one in ``rule.value``."""

    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        return schema_metric(df.drop(columns="_dq_errors", errors="ignore"), rule)


class AggregationAnalyzer:
    @staticmethod
    def analyze(df: pd.DataFrame, rule: RuleDefinition) -> MetricResult:
        field = rule.field
        check_type = rule.check_type

        if field not in df.columns:
            raise KeyError(f"Field '{field}' not found")

        if check_type == "has_min":
            actual = df[field].min()
        elif check_type == "has_max":
            actual = df[field].max()
        elif check_type == "has_sum":
            actual = df[field].sum()
        elif check_type == "has_mean":
            actual = df[field].mean()
        elif check_type == "has_std":
            actual = df[field].std()
        elif check_type == "has_cardinality":
            actual = df[field].nunique()
        else:
            raise ValueError(f"Unknown aggregation: {check_type}")

        return MetricResult(
            metric_type="aggregation",
            field=field,
            value=float(actual),
            total_rows=len(df),
            affected_row_ids=[],
            metadata={"metric": check_type, "value": float(actual)},
        )
