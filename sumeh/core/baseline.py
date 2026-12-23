"""
Expected values taken from a baseline.

A table-level rule without a ``value`` compares its metric with the number that
``baseline_provider`` supplies: the ``actual_value`` of a previous run, or the
return value of a function. See "Baseline" in the rules documentation.

Engines use it in three steps: :func:`check_baseline_provider` on entry,
:func:`apply_baseline` before the rules run and :func:`mark_baseline` on their
results.
"""

import copy
import math
import numbers
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from sumeh.core.logic.comparators import missing_expected_message
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationStatus,
)
from sumeh.core.rules.rule_definition import RuleDefinition

BaselineProvider = Union[ValidationReport, Callable[[RuleDefinition], Optional[float]]]

#: Table-level rules that compare a number, so a baseline can supply it.
BASELINE_CHECK_TYPES = frozenset(
    {
        "has_min",
        "has_max",
        "has_sum",
        "has_mean",
        "has_std",
        "has_cardinality",
        "has_entropy",
    }
)


@dataclass
class Reference:
    """What the provider gave for one rule: a number, or why there is none."""

    value: int | float | None
    reason: str = ""


def check_baseline_provider(provider: Any) -> None:
    """Raise ``TypeError`` unless ``provider`` is a valid baseline provider."""
    if provider is None or isinstance(provider, ValidationReport) or callable(provider):
        return
    raise TypeError(
        "baseline_provider must be a ValidationReport, a function that receives "
        f"a RuleDefinition, or None; got {type(provider).__name__}"
    )


def _number(raw: Any) -> int | float | None:
    """``raw`` as a finite int or float, or None if it is not one."""
    if isinstance(raw, bool) or not isinstance(raw, (numbers.Real, Decimal)):
        return None
    try:
        value = int(raw) if isinstance(raw, numbers.Integral) else float(raw)
        return value if math.isfinite(value) else None
    except (ValueError, OverflowError):
        return None


def _is_unset(value: Any) -> bool:
    # NaN is an empty cell of a rules table read through pandas
    return value is None or (isinstance(value, float) and math.isnan(value))


def _from_report(rule: RuleDefinition, report: ValidationReport) -> Reference:
    # SKIPPED results were never measured, so they cannot conflict
    values = {
        _number(r.actual_value)
        for r in report.results
        if r.rule_id == rule.id and r.status != ValidationStatus.SKIPPED
    }
    if not values:
        return Reference(None, f"the report has no result for rule id {rule.id!r}")
    if len(values) > 1:
        return Reference(
            None,
            f"the report has several results with rule id {rule.id!r} and "
            "different values",
        )
    value = values.pop()
    if value is None:
        return Reference(
            None, f"the result for rule id {rule.id!r} has no finite number"
        )
    return Reference(value)


def _from_function(
    rule: RuleDefinition, function: Callable[[RuleDefinition], Any]
) -> Reference:
    try:
        raw = function(rule)
    except Exception as e:
        return Reference(None, f"the provider raised {type(e).__name__}: {e}")
    value = _number(raw)
    if value is None:
        return Reference(None, f"the provider returned {raw!r}, not a finite number")
    return Reference(value)


def apply_baseline(
    rules: Sequence[RuleDefinition], provider: Optional[BaselineProvider]
) -> Tuple[List[RuleDefinition], Dict[int, Reference]]:
    """
    Fill in the expected value of the rules that take it from the baseline.

    Call it once per run, with rules the engine is going to execute. The
    caller's rules are not modified: a rule that consults the provider is
    replaced by a copy with the same ``id``.

    Returns:
        ``(rules, references)``; ``references`` maps the position of each rule
        that consulted the provider to what it got.
    """
    resolved = list(rules)
    references: Dict[int, Reference] = {}
    if provider is None:
        return resolved, references

    for i, rule in enumerate(resolved):
        if rule.check_type not in BASELINE_CHECK_TYPES or not _is_unset(rule.value):
            continue
        if isinstance(provider, ValidationReport):
            reference = _from_report(rule, provider)
        else:
            reference = _from_function(rule, provider)
        references[i] = reference
        resolved[i] = copy.copy(rule)
        resolved[i].value = reference.value
    return resolved, references


def mark_baseline(
    results: Sequence[ValidationResult], references: Dict[int, Reference]
) -> None:
    """
    Say in the results where the expected value came from, or why it is missing.

    ``results`` must be in the order of the rules given to :func:`apply_baseline`.
    """
    for i, reference in references.items():
        result = results[i]
        if reference.value is None:
            # Any other error (missing column, bad tolerance) keeps its message
            if result.message == missing_expected_message(result.check_type, None):
                result.message = (
                    f"No baseline value for {result.check_type}: {reference.reason}"
                )
        elif result.expected_value is not None:
            result.metadata["expected_source"] = "baseline"
            if result.status == ValidationStatus.FAIL:
                result.message = f"{result.message} (expected value from baseline)"
