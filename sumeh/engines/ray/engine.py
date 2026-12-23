"""
Ray Data Engine.
Orchestrates validation using Ray's distributed processing.
"""

import time
import warnings
from typing import List, Optional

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

    # Process rules
    validation_results = []

    runnable, skipped = split_skipped(rules)

    for rule in runnable:
        # Only row-level rules supported
        if not rule.is_applicable_for_level("ROW"):
            validation_results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.TABLE,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message="Table-level not supported in Ray Data",
                )
            )
            continue

        # Get analyzer
        analyzer = get_analyzer(rule.check_type)
        if not analyzer:
            validation_results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.ROW,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Check type '{rule.check_type}' not implemented",
                )
            )
            continue

        try:
            # Analyze (computes immediately in Ray Data)
            raw_val = analyzer.analyze(ds, rule)

            # Build MetricResult
            if rule.check_type == "is_complete":
                null_count = int(raw_val)
                completeness_rate = (
                    (total_rows - null_count) / total_rows if total_rows > 0 else 1.0
                )
                metric_obj = MetricResult(
                    metric_type="completeness",
                    field=field_label(rule.field),
                    value=completeness_rate,
                    total_rows=total_rows,
                    affected_row_ids=[],
                    metadata={"null_count": null_count, "total_count": total_rows},
                )
            elif rule.check_type in _AGGREGATIONS:
                # Aggregation - raw_val is the metric value
                metric_value = float(raw_val)
                metric_obj = MetricResult(
                    metric_type=rule.check_type,
                    field=field_label(rule.field),
                    value=metric_value,
                    total_rows=total_rows,
                    affected_row_ids=[],
                    metadata={"metric": rule.check_type, "value": metric_value},
                )
            else:
                fail_count = int(raw_val)
                pass_rate = (
                    (total_rows - fail_count) / total_rows if total_rows > 0 else 1.0
                )
                metric_obj = MetricResult(
                    metric_type=rule.check_type,
                    field=field_label(rule.field),
                    value=pass_rate,
                    total_rows=total_rows,
                    affected_row_ids=[],
                    metadata={"fail_count": fail_count, "total_count": total_rows},
                )
                if rule.check_type == "are_complete":
                    # the key its constraint reads
                    metric_obj.metadata["incomplete_count"] = fail_count

            # Check constraint
            constraint = get_constraint(rule.check_type)
            res = constraint.check(metric_obj, rule)
            validation_results.append(res)

        except Exception as e:
            validation_results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.ROW,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Error: {str(e)}",
                )
            )

    return ValidationReport(
        results=merge_results(len(rules), validation_results, skipped),
        total_rows=total_rows,
        execution_time_ms=(time.time() - start_time) * 1000,
        engine="ray",
    )
