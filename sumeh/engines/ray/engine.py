"""
Ray Data Engine.
Orchestrates validation using Ray's distributed processing.
"""

import time
import warnings
from typing import Any, Dict, List, Optional

from sumeh.core.baseline import BaselineProvider, check_baseline_provider
from sumeh.engines.ray.registry import get_analyzer, get_constraint

from sumeh.core.models.metrics import MetricResult
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationLevel,
    ValidationStatus,
)
from sumeh.core.engine_support import merge_results, split_skipped, field_label
from sumeh.core.rules.rule_definition import RuleDefinition


_AGGREGATIONS = (
    "has_min",
    "has_max",
    "has_sum",
    "has_mean",
    "has_std",
    "has_cardinality",
)


def _error_result(
    rule: RuleDefinition, level: ValidationLevel, message: str
) -> ValidationResult:
    return ValidationResult(
        rule_id=rule.id or "",
        level=level,
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=field_label(rule.field),
        status=ValidationStatus.ERROR,
        message=message,
    )


def _pass_rate(failed: int, total_rows: int) -> float:
    return (total_rows - failed) / total_rows if total_rows > 0 else 1.0


def _build_metric(rule: RuleDefinition, raw_val, total_rows: int) -> MetricResult:
    """Wrap the value returned by an analyzer in the MetricResult of its rule."""
    metric_type = rule.check_type
    metadata: Dict[str, Any]
    if rule.check_type == "is_complete":
        null_count = int(raw_val)
        metric_type = "completeness"
        value = _pass_rate(null_count, total_rows)
        metadata = {"null_count": null_count, "total_count": total_rows}
    elif rule.check_type in _AGGREGATIONS:
        # Aggregation - raw_val is the metric value
        value = float(raw_val)
        metadata = {"metric": rule.check_type, "value": value}
    else:
        fail_count = int(raw_val)
        value = _pass_rate(fail_count, total_rows)
        metadata = {"fail_count": fail_count, "total_count": total_rows}
        if rule.check_type == "are_complete":
            # the key its constraint reads
            metadata["incomplete_count"] = fail_count

    return MetricResult(
        metric_type=metric_type,
        field=field_label(rule.field),
        value=value,
        total_rows=total_rows,
        affected_row_ids=[],
        metadata=metadata,
    )


def _run_rule(ds, rule: RuleDefinition, total_rows: int) -> ValidationResult:
    """Evaluate one runnable rule; failures become its ERROR result."""
    # Only row-level rules supported
    if not rule.is_applicable_for_level("ROW"):
        return _error_result(
            rule, ValidationLevel.TABLE, "Table-level not supported in Ray Data"
        )

    analyzer = get_analyzer(rule.check_type)
    if not analyzer:
        message = f"Check type '{rule.check_type}' not implemented"
        return _error_result(rule, ValidationLevel.ROW, message)

    try:
        # Analyze (computes immediately in Ray Data)
        raw_val = analyzer.analyze(ds, rule)
        metric_obj = _build_metric(rule, raw_val, total_rows)

        # Check constraint
        constraint = get_constraint(rule.check_type)
        return constraint.check(metric_obj, rule)
    except Exception as e:
        return _error_result(rule, ValidationLevel.ROW, f"Error: {str(e)}")


def validate(
    ds,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validate Ray Dataset with row-level validation rules.

    Args:
        ds: Ray Dataset
        rules: Validation rules
        baseline_provider: Has no effect, because Ray Data runs no table-level
            rules; passing one emits a ``UserWarning``. Invalid types raise
            ``TypeError``, as on the other engines.

    Returns:
        ValidationReport with validation results

    Example:
        >>> import ray
        >>> ds = ray.data.read_parquet("data.parquet")
        >>> report = validate(ds, rules)
        >>> print(f"Pass rate: {report.pass_rate:.2%}")
    """
    check_baseline_provider(baseline_provider)
    if baseline_provider is not None:
        warnings.warn(
            "baseline_provider has no effect: Ray Data runs no table-level rules",
            UserWarning,
            stacklevel=2,
        )
    start_time = time.time()

    # Get total rows
    total_rows = ds.count()

    runnable, skipped = split_skipped(rules)
    validation_results = [_run_rule(ds, rule, total_rows) for rule in runnable]

    return ValidationReport(
        results=merge_results(len(rules), validation_results, skipped),
        total_rows=total_rows,
        execution_time_ms=(time.time() - start_time) * 1000,
        engine="ray",
    )
