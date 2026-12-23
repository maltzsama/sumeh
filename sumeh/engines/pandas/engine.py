"""
Pandas validation engine - Bifurcation Pattern (Optimized).

Returns ValidationReport with ValidatedPandasDataFrame wrapper.
Optimized to avoid row-by-row iteration using bulk aggregation.
"""

import time
from typing import List, Dict, Any, Optional

import numpy as np
import pandas as pd

from sumeh.core.baseline import (
    BaselineProvider,
    apply_baseline,
    check_baseline_provider,
    mark_baseline,
)
from sumeh.core import clock
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationLevel,
    ValidationStatus,
)
from sumeh.core.engine_support import (
    field_label,
    merge_results,
    partition_by_level,
    split_skipped,
)
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas.dataframe import ValidatedPandasDataFrame
from sumeh.engines.pandas.registry import get_analyzer, get_constraint


def validate(
    df: pd.DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validate pandas DataFrame using Bifurcation Pattern (Optimized).

    Returns ValidationReport with ValidatedPandasDataFrame wrapper.
    Use report.split() to get (good_df, bad_df).

    A pre-existing ``_dq_errors`` column (e.g. when re-validating the output
    of a previous run) is dropped from the result: errors are always
    recomputed from the given rules.

    Args:
        df: DataFrame to validate.
        rules: Validation rules.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    # Ensure strict integer index for performance and alignment
    source_index = df.index
    df = df.copy().reset_index(drop=True)
    if "_dq_errors" in df.columns:
        df = df.drop(columns="_dq_errors")

    runnable, skipped = split_skipped(rules)
    row_rules, table_rules, order = partition_by_level(runnable)

    results = []

    # 1. Row-Level Validations
    if row_rules:
        row_results = _validate_row_level(df, row_rules)
        results.extend(row_results)

        df["_dq_errors"] = _build_error_column(row_results, len(df))

    else:
        # No row rules
        df["_dq_errors"] = [[] for _ in range(len(df))]

    # 2. Table-Level Validations
    if table_rules:
        results.extend(_validate_table_level(df, table_rules, baseline_provider))

    results = merge_results(len(rules), results, skipped, order)

    execution_time_ms = (time.time() - start_time) * 1000

    # Restore labels only after positional error grouping, including duplicate labels.
    df.index = source_index
    validated_wrapper = ValidatedPandasDataFrame(df)

    return ValidationReport(
        results=results,
        total_rows=len(df),
        execution_time_ms=execution_time_ms,
        engine="pandas",
        df_validated=validated_wrapper,  # Wrapper, not raw DataFrame
    )


def _build_error_column(
    row_results: List[ValidationResult], n_rows: int
) -> List[List[Dict[str, Any]]]:
    """
    Build the per-row ``_dq_errors`` lists without creating a dict per violation.

    One payload dict is built per failing rule (shared by every row that
    violates it); violations are laid out as numpy (row position, rule order)
    arrays, stably sorted by row so each row lists its errors in rule order,
    and sliced into per-row lists. Rows without violations get an empty list.
    """
    payloads: List[Dict[str, Any]] = []
    id_chunks: List[np.ndarray] = []
    pos_chunks: List[np.ndarray] = []

    for result in row_results:
        if result.status == ValidationStatus.FAIL and result.violating_row_ids:
            ids = np.asarray(result.violating_row_ids, dtype=np.int64)
            ids = ids[(ids >= 0) & (ids < n_rows)]
            id_chunks.append(ids)
            pos_chunks.append(np.full(len(ids), len(payloads), dtype=np.int64))
            payloads.append(
                {
                    "rule_id": str(getattr(result, "rule_id", "")),
                    "check_type": str(result.check_type),
                    "field": field_label(result.field),
                    "category": str(result.category),
                    "expected": str(result.expected_value),
                    "actual": str(result.actual_value),
                    "message": str(result.message),
                    "timestamp": clock.utcnow().isoformat(),
                }
            )

    column: List[List[Dict[str, Any]]] = [[] for _ in range(n_rows)]
    if not payloads:
        return column

    row_ids = np.concatenate(id_chunks)
    rule_pos = np.concatenate(pos_chunks)
    if len(row_ids) == 0:
        return column

    order = np.argsort(row_ids, kind="stable")
    row_ids = row_ids[order]
    payload_arr = np.empty(len(payloads), dtype=object)
    payload_arr[:] = payloads
    flat = payload_arr[rule_pos[order]].tolist()

    starts = np.flatnonzero(np.r_[True, row_ids[1:] != row_ids[:-1]])
    ends = np.r_[starts[1:], len(row_ids)]
    for row, lo, hi in zip(
        row_ids[starts].tolist(), starts.tolist(), ends.tolist(), strict=True
    ):
        column[row] = flat[lo:hi]
    return column


def _validate_row_level(
    df: pd.DataFrame, rules: List[RuleDefinition]
) -> List[ValidationResult]:
    """Execute row-level validations."""
    results = []

    for rule in rules:
        skip_reason = rule.get_skip_reason("ROW", "pandas")
        if skip_reason:
            results.append(_create_skipped_result(rule, "ROW", skip_reason))
            continue

        try:
            analyzer_class = get_analyzer(rule.check_type)
            metric = analyzer_class.analyze(df, rule)

            constraint_class = get_constraint(rule.check_type)
            result = constraint_class.check(metric, rule)

            results.append(result)

        except KeyError as e:
            results.append(
                _create_error_result(rule, "ROW", f"Not implemented: {str(e)}")
            )
        except Exception as e:
            results.append(_create_error_result(rule, "ROW", f"Error: {str(e)}"))

    return results


def _validate_table_level(
    df: pd.DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider],
) -> List[ValidationResult]:
    """Execute table-level validations."""
    results = []
    rules, references = apply_baseline(rules, baseline_provider)

    for rule in rules:
        skip_reason = rule.get_skip_reason("TABLE", "pandas")
        if skip_reason:
            results.append(_create_skipped_result(rule, "TABLE", skip_reason))
            continue

        try:
            analyzer_class = get_analyzer(rule.check_type)
            metric = analyzer_class.analyze(df, rule)

            constraint_class = get_constraint(rule.check_type)
            result = constraint_class.check(metric, rule)

            results.append(result)

        except KeyError as e:
            results.append(
                _create_error_result(rule, "TABLE", f"Not implemented: {str(e)}")
            )
        except Exception as e:
            results.append(_create_error_result(rule, "TABLE", f"Error: {str(e)}"))

    mark_baseline(results, references)
    return results


# --- Helper Methods to keep main logic clean ---
def _create_skipped_result(
    rule: RuleDefinition, level: str, reason: str
) -> ValidationResult:
    return ValidationResult(
        rule_id=rule.id or "",
        level=ValidationLevel[level],
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=field_label(rule.field),
        status=ValidationStatus.ERROR,
        message=f"Not implemented: {reason}",
    )


def _create_error_result(
    rule: RuleDefinition, level: str, message: str
) -> ValidationResult:
    return ValidationResult(
        rule_id=rule.id or "",
        level=ValidationLevel[level],
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=field_label(rule.field),
        status=ValidationStatus.ERROR,
        message=message,
    )
