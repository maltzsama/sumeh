"""
Ray Data Analyzers - ROW-LEVEL ONLY.

Ray Data has limited aggregation support (no groupBy).
We only support row-level validations (completeness, comparison, pattern).

Strategy:
    Uses .map_batches() to process Pandas DataFrames efficiently.
    Returns fail counts (not lazy - Ray Data computes immediately).
"""

import pandas as pd

from sumeh.core import clock
from sumeh.core.logic.dates import parse_rule_dates
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas.dates import date_fail_mask

def _fail_where_present(fail_mask: pd.Series, *columns: pd.Series) -> pd.Series:
    """
    Null-ignoring rule semantics: a row fails only if it violates the rule AND
    none of ``columns`` is missing. Missing values pass; completeness is the
    job of ``is_complete``.
    """
    mask = fail_mask.fillna(False).astype(bool)
    for column in columns:
        mask = mask & column.notna()
    return mask


# ============================================================================
# COMPLETENESS
# ============================================================================


class CompletenessAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count null values across dataset."""
        field = rule.field

        def count_nulls(batch: pd.DataFrame) -> pd.DataFrame:
            null_count = batch[field].isnull().sum()
            return pd.DataFrame({"null_count": [null_count]})

        # Aggregate null counts
        result = ds.map_batches(count_nulls, batch_format="pandas")
        total_nulls = result.sum("null_count")

        return total_nulls


# ============================================================================
# COMPARISON
# ============================================================================


class ComparisonAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count comparison failures."""
        field = rule.field
        check_type = rule.check_type
        threshold = rule.value

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            col = batch[field]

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
                fail_mask = pd.Series([False] * len(batch))

            fail_mask = _fail_where_present(fail_mask, col)
            fail_count = fail_mask.sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


class BetweenAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count values outside bounds."""
        field = rule.field
        min_val, max_val = rule.value

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            col = batch[field]
            fail_mask = _fail_where_present((col < min_val) | (col > max_val), col)
            fail_count = fail_mask.sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


# ============================================================================
# MEMBERSHIP
# ============================================================================


class MembershipAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count membership failures."""
        field = rule.field
        allowed = rule.value
        check_type = rule.check_type
        if not isinstance(allowed, list):
            raise ValueError("Membership check requires list of values")

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            col = batch[field]

            if check_type in ["is_in", "is_contained_in"]:
                fail_mask = ~col.isin(allowed)
            else:  # not_in
                fail_mask = col.isin(allowed)
            fail_mask = _fail_where_present(fail_mask, col)

            fail_count = fail_mask.sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


# ============================================================================
# PATTERN
# ============================================================================


class PatternAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count pattern match failures."""
        field = rule.field
        pattern = rule.value

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            raw = batch[field]
            # Search semantics (re.search); missing values pass
            match_mask = raw.astype(str).str.contains(pattern, regex=True, na=False)
            fail_count = _fail_where_present(~match_mask, raw).sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


class LegitAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count null or empty string failures."""
        field = rule.field

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            col = batch[field]
            is_null = col.isnull()
            is_empty = col.astype(str).str.strip() == ""
            fail_mask = is_null | is_empty
            fail_count = fail_mask.sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


# ============================================================================
# DATE (calendar-date semantics, shared with the pandas engine)
# ============================================================================


def _date_fail_count(ds, rule: RuleDefinition):
    """Count date-rule failures (``today`` is read once, here)."""
    field, check, value, today = rule.field, rule.check_type, rule.value, clock.today()
    parse_rule_dates(check, value)  # fail fast on an invalid rule value

    def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
        mask = date_fail_mask(batch[field], check, value, today)
        return pd.DataFrame({"fail_count": [int(mask.sum())]})

    result = ds.map_batches(count_failures, batch_format="pandas")
    return result.sum("fail_count")


class DateAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        return _date_fail_count(ds, rule)


class DateBetweenAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        return _date_fail_count(ds, rule)


class DateComparisonAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        return _date_fail_count(ds, rule)


# ============================================================================
# MULTI-FIELD
# ============================================================================


class MultiFieldCompletenessAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Count rows where ANY field is null."""
        fields = rule.field if isinstance(rule.field, list) else [rule.field]

        def count_failures(batch: pd.DataFrame) -> pd.DataFrame:
            # Row fails if ANY field is null
            fail_mask = batch[fields].isnull().any(axis=1)
            fail_count = fail_mask.sum()
            return pd.DataFrame({"fail_count": [fail_count]})

        result = ds.map_batches(count_failures, batch_format="pandas")
        total_fails = result.sum("fail_count")

        return total_fails


# ============================================================================
# TABLE-LEVEL AGGREGATIONS
# ============================================================================


class AggregationAnalyzer:
    @staticmethod
    def analyze(ds, rule: RuleDefinition):
        """Compute table-level aggregations."""
        field = rule.field
        check_type = rule.check_type

        if check_type == "has_min":
            return ds.min(field)
        elif check_type == "has_max":
            return ds.max(field)
        elif check_type == "has_sum":
            return ds.sum(field)
        elif check_type == "has_mean":
            return ds.mean(field)
        elif check_type == "has_std":
            return ds.std(field)
        elif check_type == "has_cardinality":
            # Cardinality = distinct count (expensive!)
            def count_unique(batch: pd.DataFrame) -> pd.DataFrame:
                unique_vals = batch[field].nunique()
                return pd.DataFrame({"unique_count": [unique_vals]})

            result = ds.map_batches(count_unique, batch_format="pandas")
            # Note: This is approximate (counts per batch, not global)
            # For exact, would need groupby (not supported)
            return result.sum("unique_count")

        return 0
