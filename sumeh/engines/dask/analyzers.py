"""
Dask Analyzers - COMPLETE IMPLEMENTATION.
Lazy evaluation builders for distributed datasets.

Strategy:
    Returns Dask Scalars/Series that construct the computation graph.
    Actual execution happens in the Engine via dask.compute().
"""

from decimal import Decimal

import dask.dataframe as dd
import numpy as np
import pandas as pd

from sumeh.core import clock
from sumeh.core.logic.dates import parse_rule_dates
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.logic import satisfies as satisfies_logic
from sumeh.core.logic.date_format import is_iso_format, parse_format
from sumeh.core.logic.table_checks import schema_metric
from sumeh.engines.pandas.dates import date_fail_mask, date_format_fail_mask


def _plain(col):
    """Compare categorical columns by value, like the other engines."""
    if isinstance(col.dtype, pd.CategoricalDtype):
        return col.astype(object)
    return col


def _is_string_dtype(dtype) -> bool:
    if isinstance(dtype, pd.StringDtype):
        return True
    arrow_type = getattr(dtype, "pyarrow_dtype", None)
    if arrow_type is None:
        return False
    import pyarrow as pa

    return bool(pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type))


def _is_number(value, allow_bool: bool = False) -> bool:
    if isinstance(value, bool):
        return allow_bool
    return isinstance(value, (int, float, np.number, Decimal))


def _reject_string_column(col, *values, allow_bool: bool = False) -> None:
    """
    Fail loudly when a numeric rule meets a string-typed column.

    dask turns object columns holding bool or Decimal values into strings in
    ``dd.from_pandas`` (``dataframe.convert-string``), before sumeh sees the
    frame. Comparing those strings with a number would be silently wrong
    (``"True" != 1``) or fail with an unrelated message.
    """
    if not _is_string_dtype(col.dtype):
        return
    if values and not any(_is_number(v, allow_bool) for v in values):
        return
    raise ValueError(
        f"column '{col.name}' is a string column, but the rule needs numbers. "
        "If it holds bool, Decimal or mixed values, dask converted it to "
        "strings when the frame was built; create the frame inside "
        "`dask.config.set({'dataframe.convert-string': False})`."
    )


def _fail_count(fail_mask, *columns):
    """
    Lazy count of failing rows under null-ignoring semantics: a row fails only
    if it violates the rule AND none of ``columns`` is missing.
    """
    mask = fail_mask.fillna(False).astype(bool)
    for column in columns:
        mask = mask & column.notnull()
    return mask.sum()


# ============================================================================
# COMPLETENESS
# ============================================================================


class CompletenessAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Returns count of null values."""
        return df[rule.field].isnull().sum()


class MultiFieldCompletenessAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Returns count of rows where ANY field is null."""
        fields = rule.field if isinstance(rule.field, list) else [rule.field]
        # Axis=1 in Dask can be slow, but it's necessary here.
        return df[fields].isnull().any(axis=1).sum()


# ============================================================================
# UNIQUENESS
# ============================================================================


def _uniqueness_fail_count(df: dd.DataFrame, fields: list, check_type: str):
    """
    Lazy count of rows failing a uniqueness rule: every occurrence of a
    repeated key. is_unique / are_unique ignore NULL keys (SQL UNIQUE
    semantics); is_primary_key / is_composite_key fail them.
    Note: exact uniqueness in Dask triggers a shuffle.
    """
    keys = df[fields].dropna()
    sizes = keys.groupby(fields).size()
    duplicated_rows = sizes[sizes > 1].sum()
    if check_type in ("is_primary_key", "is_composite_key"):
        return df[fields].isnull().any(axis=1).sum() + duplicated_rows
    return duplicated_rows


class UniquenessAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Returns the count of failing (duplicated) rows."""
        return _uniqueness_fail_count(df, [rule.field], rule.check_type)


class MultiFieldUniquenessAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        fields = rule.field if isinstance(rule.field, list) else [rule.field]
        return _uniqueness_fail_count(df, fields, rule.check_type)


# ============================================================================
# COMPARISON (The Heavy Lifters)
# ============================================================================


_VALUE_COMPARISONS = {
    "is_greater_than",
    "is_less_than",
    "is_greater_or_equal_than",
    "is_less_or_equal_than",
}


class ComparisonAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        col = _plain(df[rule.field])
        val = rule.value
        check = rule.check_type
        if check == "is_equal":
            _reject_string_column(col, val, allow_bool=True)
        elif check in _VALUE_COMPARISONS:
            _reject_string_column(col, val)
        else:
            _reject_string_column(col)

        # Dispatch table for Dask Series operations
        if check == "is_equal":
            fail_mask = col != val
        elif check == "is_greater_than":
            fail_mask = col <= val
        elif check == "is_less_than":
            fail_mask = col >= val
        elif check == "is_greater_or_equal_than":
            fail_mask = col < val
        elif check == "is_less_or_equal_than":
            fail_mask = col > val
        elif check == "is_positive":
            fail_mask = col <= 0
        elif check == "is_negative":
            fail_mask = col >= 0
        elif check == "is_in_millions":
            fail_mask = col < 1_000_000
        elif check == "is_in_billions":
            fail_mask = col < 1_000_000_000
        else:
            # Fallback for unsupported checks to avoid crash during graph build
            return 0

        return _fail_count(fail_mask, col)


class BetweenAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        col = _plain(df[rule.field])
        min_val, max_val = rule.value[0], rule.value[1]
        _reject_string_column(col, min_val, max_val)

        # Logic: Fail if (Value < Min) OR (Value > Max)
        fail_mask = (col < min_val) | (col > max_val)
        return _fail_count(fail_mask, col)


class ColumnComparisonAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        col1 = _plain(df[rule.field])
        col2 = _plain(df[rule.value])  # rule.value holds the other column name

        fail_mask = col1 != col2
        return _fail_count(fail_mask, col1, col2)


# ============================================================================
# MEMBERSHIP
# ============================================================================


class MembershipAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        col = df[rule.field]
        values = rule.value
        check = rule.check_type

        if not isinstance(values, list):
            raise ValueError("Membership check requires list of values")

        # isin is supported natively in Dask
        if check in ["is_contained_in", "is_in"]:
            fail_mask = ~col.isin(values)
        else:  # not_in
            fail_mask = col.isin(values)

        return _fail_count(fail_mask, col)


# ============================================================================
# PATTERN & TEXT
# ============================================================================


class PatternAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        raw = df[rule.field]
        # Search semantics (re.search); non-strings match their text form and
        # missing values pass (is_complete owns completeness).
        match_mask = raw.astype(str).str.contains(rule.value, regex=True, na=False)
        return _fail_count(~match_mask, raw)


class LegitAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Checks for Nulls OR Empty Strings (whitespace trimmed)."""
        col = df[rule.field]

        # Check Nulls
        is_null = col.isnull()

        # Check Empty Strings (only computed on non-nulls technically, but vector works)
        # We cast to str first to be safe
        is_empty = col.astype(str).str.strip() == ""

        fail_mask = is_null | is_empty
        return fail_mask.sum()


# ============================================================================
# DATE & TIME (calendar-date semantics, shared with the pandas engine)
# ============================================================================


def _date_fail_count(df: dd.DataFrame, rule: RuleDefinition):
    """Lazy count of rows failing a date rule (``today`` is read once, here)."""
    check, value, today = rule.check_type, rule.value, clock.today()
    parse_rule_dates(check, value)  # fail fast on an invalid rule value

    def fail_mask(part: pd.Series) -> pd.Series:
        return date_fail_mask(part, check, value, today)

    return df[rule.field].map_partitions(fail_mask, meta=(rule.field, "bool")).sum()


class DateAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        return _date_fail_count(df, rule)


class DateBetweenAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        return _date_fail_count(df, rule)


class DateComparisonAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        return _date_fail_count(df, rule)


# ============================================================================
# TABLE LEVEL AGGREGATIONS
# ============================================================================


class AggregationAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        col = df[rule.field]
        check = rule.check_type
        if check in ("has_min", "has_max"):
            _reject_string_column(col, rule.value)
        elif check != "has_cardinality":
            _reject_string_column(col)
        if check != "has_cardinality" and col.dtype == object:
            # dask cannot reduce object columns (bool, Decimal): use floats
            col = col.astype("float64")

        if check == "has_mean":
            return col.mean()
        if check == "has_sum":
            return col.sum()
        if check == "has_max":
            return col.max()
        if check == "has_min":
            return col.min()
        if check == "has_std":
            return col.std()
        if check == "has_cardinality":
            return col.nunique()

        return 0


# ============================================================================
# DATE FORMAT & CUSTOM SQL
# ============================================================================


class ValidateDateFormatAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Count of rows whose text is not a date in ``rule.value``'s format."""
        fmt = rule.value
        if not is_iso_format(fmt):
            parse_format(fmt)  # fail fast on an unsupported pattern

        def fail_mask(part: pd.Series) -> pd.Series:
            return date_format_fail_mask(part, fmt)

        return df[rule.field].map_partitions(fail_mask, meta=(rule.field, "bool")).sum()


class SatisfiesAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """
        Count of rows where the SQL condition in ``rule.value`` is not TRUE
        (FALSE or NULL). Evaluated per partition by DuckDB, never as Python.
        """
        satisfies_logic.parse_condition(rule)  # fail fast on a bad condition

        def fail_mask(part: pd.DataFrame) -> pd.Series:
            return satisfies_logic.fail_mask(part, rule)

        return df.map_partitions(fail_mask, meta=("fail", "bool")).sum()


# ============================================================================
# TABLE-LEVEL: ENTROPY & SCHEMA
# ============================================================================


class EntropyAnalyzer:
    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        """Lazy Shannon entropy (bits) of the non-missing values of a column."""
        counts = df[rule.field].dropna().value_counts()
        p = counts / counts.sum()
        return 0.0 - (p * np.log2(p)).sum()


class SchemaAnalyzer:
    """Compares the schema with ``rule.value``. Needs no data: computed eagerly."""

    eager = True

    @staticmethod
    def analyze(df: dd.DataFrame, rule: RuleDefinition):
        return schema_metric(df.drop(columns="_dq_errors", errors="ignore"), rule)
