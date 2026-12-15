"""
Shared helpers that make every engine treat rules identically.

Engines call :func:`split_skipped` before executing anything, so a rule with
``execute=False`` is never run and always yields a SKIPPED result, regardless
of the engine. :func:`merge_results` puts the pre-built results back in the
position of the original rule list.
"""

from typing import List, Optional, Sequence, Tuple

from sumeh.core.models.validation import (
    ValidationLevel,
    ValidationResult,
    ValidationStatus,
)
from sumeh.core.rules.rule_definition import RuleDefinition

SKIPPED_MESSAGE = "Skipped: execute=False"


def _level_of(rule: RuleDefinition) -> ValidationLevel:
    level = str(getattr(rule, "level", "ROW") or "ROW").upper().replace("_LEVEL", "")
    return ValidationLevel.TABLE if level == "TABLE" else ValidationLevel.ROW


def build_result(
    rule: RuleDefinition,
    status: ValidationStatus,
    message: str,
    level: Optional[ValidationLevel] = None,
) -> ValidationResult:
    """Build a result without metrics (SKIPPED / ERROR) for ``rule``."""
    return ValidationResult(
        rule_id=getattr(rule, "id", "") or "",
        level=level or _level_of(rule),
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=str(rule.field),
        status=status,
        message=message,
    )


def build_skipped_result(rule: RuleDefinition) -> ValidationResult:
    """SKIPPED result for a rule with ``execute=False``."""
    return build_result(rule, ValidationStatus.SKIPPED, SKIPPED_MESSAGE)


def build_error_result(
    rule: RuleDefinition, message: str, level: Optional[ValidationLevel] = None
) -> ValidationResult:
    """ERROR result: the rule should have run but could not."""
    return build_result(rule, ValidationStatus.ERROR, message, level)


def split_skipped(
    rules: Sequence[RuleDefinition],
) -> Tuple[List[RuleDefinition], List[Tuple[int, ValidationResult]]]:
    """
    Split rules into runnable rules and pre-built SKIPPED results.

    Returns:
        (runnable_rules, [(original_index, skipped_result), ...])
    """
    runnable: List[RuleDefinition] = []
    prebuilt: List[Tuple[int, ValidationResult]] = []
    for idx, rule in enumerate(rules):
        if getattr(rule, "execute", True):
            runnable.append(rule)
        else:
            prebuilt.append((idx, build_skipped_result(rule)))
    return runnable, prebuilt


def merge_results(
    total_rules: int,
    executed: Sequence[ValidationResult],
    prebuilt: Sequence[Tuple[int, ValidationResult]],
) -> List[ValidationResult]:
    """
    Interleave pre-built results with executed ones in input-rule order.

    ``executed`` must hold one result per runnable rule, in runnable order.
    If it does not (an engine dropped or added results), the pre-built
    results are appended at the end instead.
    """
    if not prebuilt:
        return list(executed)
    if len(executed) + len(prebuilt) != total_rules:
        return [*executed, *(r for _, r in prebuilt)]

    skipped_at = dict(prebuilt)
    it = iter(executed)
    return [
        skipped_at[i] if i in skipped_at else next(it) for i in range(total_rules)
    ]
