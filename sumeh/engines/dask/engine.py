"""
Dask Engine.
Orchestrates lazy validation and efficient distributed computation.
"""

import logging
import time
from typing import Any, Dict, List, Optional, Tuple

import dask
import dask.dataframe as dd

from sumeh.core.baseline import (
    BaselineProvider,
    apply_baseline,
    check_baseline_provider,
    mark_baseline,
)
from sumeh.core.models.metrics import MetricResult
from sumeh.core.engine_support import (
    build_error_result,
    field_label,
    merge_results,
    split_skipped,
)
from sumeh.core.models.validation import ValidationReport, ValidationResult
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.dask.registry import get_analyzer, get_constraint

# Configure logger
logger = logging.getLogger("sumeh.dask")

# Metadata key each constraint reads the failing row count from, when it is not
# "fail_count"
_COUNT_KEYS = {
    "is_complete": "null_count",
    "are_complete": "incomplete_count",
    "is_unique": "duplicate_count",
    "are_unique": "duplicate_count",
    "is_primary_key": "duplicate_count",
    "is_composite_key": "duplicate_count",
}


def _error(rule: RuleDefinition, message: str) -> ValidationResult:
    return build_error_result(rule, message)


def _evaluate(rule: RuleDefinition, raw_val, total_rows: int) -> ValidationResult:
    """Turn a computed metric into a ValidationResult."""
    # Numpy safety: Dask often returns numpy scalars
    if hasattr(raw_val, "item"):
        raw_val = raw_val.item()

    if rule.is_applicable_for_level("TABLE"):
        metric_value = float(raw_val)
        metadata = {"metric": rule.check_type, "value": metric_value}
    else:
        fail_count = int(raw_val)
        metric_value = (total_rows - fail_count) / total_rows if total_rows > 0 else 1.0
        metadata = {"fail_count": fail_count, "total_count": total_rows}
        count_key = _COUNT_KEYS.get(rule.check_type)
        if count_key:
            metadata[count_key] = fail_count

    metric_obj = MetricResult(
        metric_type=rule.check_type,
        field=field_label(rule.field),
        value=metric_value,
        total_rows=total_rows,
        affected_row_ids=[],
        metadata=metadata,
    )
    constraint = get_constraint(rule.check_type)
    return constraint.check(metric_obj, rule)


def _safe_evaluate(rule: RuleDefinition, raw_val, total_rows: int) -> ValidationResult:
    try:
        return _evaluate(rule, raw_val, total_rows)
    except Exception as e:
        return _error(rule, f"Error: {e}")


def _run_eager(analyzer, df: dd.DataFrame, rule: RuleDefinition) -> ValidationResult:
    """Evaluate a rule whose metric needs no data (schema), with no Dask compute."""
    try:
        metric = analyzer.analyze(df, rule)
        return get_constraint(rule.check_type).check(metric, rule)
    except Exception as e:
        return _error(rule, f"Error: {e}")


def _prepare_rule(
    df: dd.DataFrame, rule: RuleDefinition
) -> Tuple[Optional[ValidationResult], Any]:
    """
    Return ``(result, None)`` for a rule already decided, else ``(None, metric)``
    with the lazy metric still to be computed.
    """
    r_id = rule.id
    analyzer = get_analyzer(rule.check_type)

    if not analyzer:
        logger.warning(f"Analyzer not found for rule: {r_id}")
        message = f"Not implemented: no analyzer for '{rule.check_type}'"
        return _error(rule, message), None

    if getattr(analyzer, "eager", False):
        return _run_eager(analyzer, df, rule), None

    try:
        # Analyzer returns a Dask Scalar (Promise)
        return None, analyzer.analyze(df, rule)
    except Exception as e:
        logger.error(f"Error preparing rule {r_id}: {e}")
        return _error(rule, f"Error preparing rule: {e}"), None


def _count_rows(lazy_total_rows) -> Optional[int]:
    """Total row count, or None if it cannot be computed."""
    try:
        return int(dask.compute(lazy_total_rows)[0])
    except Exception:
        return None


def _compute_isolated(
    rules: List[RuleDefinition],
    slots: List[Optional[ValidationResult]],
    pending: Dict[int, Any],
    total_rows: int,
) -> None:
    """Compute each metric on its own, so only the failing rule becomes ERROR."""
    for slot, promise in pending.items():
        rule = rules[slot]
        try:
            raw_val = dask.compute(promise)[0]
        except Exception as rule_error:
            slots[slot] = _error(rule, f"Error: {rule_error}")
            continue
        slots[slot] = _safe_evaluate(rule, raw_val, total_rows)


def _compute_slots(
    lazy_total_rows,
    rules: List[RuleDefinition],
    slots: List[Optional[ValidationResult]],
    pending: Dict[int, Any],
) -> int:
    """
    Fill the pending slots and return the total row count.

    Computes the count and all metrics in one pass, with per-metric isolation on
    failure. Raises the error of that pass if the rows cannot be counted.
    """
    try:
        # Trigger DAG execution: computes count + all metrics in one go
        results_tuple = dask.compute(lazy_total_rows, *pending.values())
        total_rows = int(results_tuple[0])
        for slot, raw_val in zip(pending, results_tuple[1:], strict=True):
            slots[slot] = _safe_evaluate(rules[slot], raw_val, total_rows)
    except Exception:
        # With no metrics there is nothing to isolate, so no retry either
        if not pending:
            raise
        count = _count_rows(lazy_total_rows)
        if count is None:
            raise
        total_rows = count
        _compute_isolated(rules, slots, pending, total_rows)
    return total_rows


def validate(
    df: dd.DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validate a Dask DataFrame.

    Args:
        df: DataFrame to validate.
        rules: Validation rules.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    runnable, skipped = split_skipped(rules)
    runnable, references = apply_baseline(runnable, baseline_provider)

    lazy_total_rows = df.map_partitions(len).sum()

    # One slot per runnable rule: either a prebuilt result or a lazy metric
    slots: List[Optional[ValidationResult]] = [None] * len(runnable)
    pending: Dict[int, Any] = {}  # slot -> lazy metric

    for i, rule in enumerate(runnable):
        slots[i], promise = _prepare_rule(df, rule)
        if slots[i] is None:
            pending[i] = promise

    try:
        total_rows = _compute_slots(lazy_total_rows, runnable, slots, pending)
    except Exception as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            engine="dask",
            execution_time_ms=(time.time() - start_time) * 1000,
            error_message=f"Dask Compute Error: {str(e)}",
        )

    executed = [s for s in slots if s is not None]
    mark_baseline(executed, references)
    return ValidationReport(
        results=merge_results(len(rules), executed, skipped),
        total_rows=total_rows,
        execution_time_ms=(time.time() - start_time) * 1000,
        engine="dask",
    )
