"""
SQLCore Validator.
Decouples the validation logic from the execution engine.
Converts SQL result rows (tuples) into Sumeh ValidationResults.
"""

from typing import List, Tuple, Any, Dict, Optional

import pandas as pd

from sumeh.core.models.metrics import MetricResult
from sumeh.core.models.validation import (
    ValidationLevel,
    ValidationResult,
    ValidationStatus,
)
from sumeh.core.engine_support import field_label
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.registry import get_analyzer, get_constraint


def _resolve_value(
    raw_val: Any, is_row_level: bool, total_rows: int
) -> Optional[float]:
    """Convert a raw SQL value to float, applying NULL semantics."""
    # NaN (e.g. DuckDB's AVG over zero rows through pandas) is a missing value
    if raw_val is not None and not pd.isna(raw_val):
        return float(raw_val)
    if is_row_level:
        # NULL pass rate: an empty table passes (matches pandas)
        return 1.0 if total_rows == 0 else 0.0
    # Keep NULL aggregates distinguishable; the constraint fails them
    return None


def validate_results(
    metrics_row: Tuple[Any, ...],
    rule_ids: List[str],
    rules: List[RuleDefinition],
    total_rows: int = 0,
) -> List[ValidationResult]:
    """
    Maps the raw metrics row from SQL execution back to Rule Constraints.
    Wraps raw SQL values into MetricResult objects to satisfy Constraint interface.
    """
    results = []

    # The compiler emits one metric per rule that has an analyzer, in order.
    # Pair rule ids with rules positionally instead of by (check_type, field),
    # which collides when two rules share both.
    if len(rules) == len(rule_ids):
        compiled_rules = list(rules)
    else:
        compiled_rules = [r for r in rules if get_analyzer(r.check_type)]

    # Rules with a per-rule ``filter`` get an extra trailing column holding the
    # filtered row count (see compiler); it is the denominator for fail counts.
    extra = iter(metrics_row[len(rule_ids) :])
    filtered_totals = {
        i: next(extra, None)
        for i, rule in enumerate(compiled_rules[: len(rule_ids)])
        if getattr(rule, "filter", None)
    }

    for i, (r_id, rule) in enumerate(zip(rule_ids, compiled_rules, strict=False)):
        # Raw value from SQL (usually float pass_rate or aggregation result)
        raw_val = metrics_row[i]

        # ---------------------------------------------------------------------
        # ADAPTER: Wrap scalar into MetricResult
        # ---------------------------------------------------------------------
        # Constraints expect an object with .value and .metadata

        # Estimate failure count based on pass rate (if it's a rate check)
        # Note: SQLCore analyzers usually return Pass Rate (0.0 to 1.0)
        metadata: Dict[str, Any] = {}

        try:
            is_row_level = rule.is_applicable_for_level("ROW")
            rule_total = total_rows
            if filtered_totals.get(i) is not None:
                rule_total = int(filtered_totals[i])  # type: ignore[arg-type]
            val_float = _resolve_value(raw_val, is_row_level, rule_total)

            if is_row_level and val_float is not None:
                fail_count = int(round(rule_total * (1.0 - val_float)))
                metadata = {
                    "fail_count": fail_count,
                    "null_count": fail_count,  # For completeness
                    "duplicate_count": fail_count,  # For uniqueness
                    "incomplete_count": fail_count,  # For multi-field completeness
                    "total_count": rule_total,
                }
            else:
                # Table level (aggregations)
                metadata = {"metric": rule.check_type, "value": val_float}

            metric_obj = MetricResult(
                metric_type=rule.check_type,
                field=field_label(rule.field),
                value=val_float,  # type: ignore[arg-type]
                total_rows=total_rows,
                affected_row_ids=[],  # SQL aggregation doesn't return IDs
                metadata=metadata,
            )

            # -----------------------------------------------------------------
            # JUDGMENT
            # -----------------------------------------------------------------
            constraint_cls = get_constraint(rule.check_type)
            result = constraint_cls.check(metric=metric_obj, rule=rule)
            results.append(result)

        except Exception as e:
            # Em debug, é bom printar isso pra não ficar cego
            # print(f"DEBUG: Error validating rule {r_id}: {e}")

            # Create an error result instead of silently skipping
            results.append(
                ValidationResult(
                    rule_id=r_id,
                    level=ValidationLevel.ROW,  # Default assumption
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Validation error: {str(e)}",
                )
            )

    return results
