"""
Shared helpers that make every engine treat rules identically.

Engines call :func:`split_skipped` before executing anything, so a rule with
``execute=False`` is never run and always yields a SKIPPED result, regardless
of the engine. :func:`merge_results` puts the pre-built results back in the
position of the original rule list.
"""

from typing import List, Optional, Sequence, Tuple, Union

from sumeh.core.models.validation import (
    ValidationLevel,
    ValidationResult,
    ValidationStatus,
)
from sumeh.core.rules.rule_definition import RuleDefinition

SKIPPED_MESSAGE = "Skipped: execute=False"
FILTER_UNSUPPORTED_MESSAGE = "per-rule filter is only supported by SQL engines"


def field_label(field: Union[str, Sequence[str], None]) -> str:
    """Canonical text for a rule's ``field``.

    Multi-column rules carry a list; every engine reports it as the
    comma-joined column names (``"k,s"``), never as the Python repr.
    """
    if isinstance(field, (list, tuple)):
        return ",".join(str(f) for f in field)
    return str(field)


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
        rule_id=rule.id or "",
        level=level or _level_of(rule),
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=field_label(rule.field),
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
    supports_filter: bool = False,
) -> Tuple[List[RuleDefinition], List[Tuple[int, ValidationResult]]]:
    """
    Split rules into runnable rules and pre-built results.

    Rules with ``execute=False`` become SKIPPED. Unless the engine
    ``supports_filter`` (SQL engines), a rule carrying a per-rule ``filter``
    becomes an ERROR instead of silently ignoring the filter.

    Returns:
        (runnable_rules, [(original_index, prebuilt_result), ...])
    """
    runnable: List[RuleDefinition] = []
    prebuilt: List[Tuple[int, ValidationResult]] = []
    for idx, rule in enumerate(rules):
        if not getattr(rule, "execute", True):
            prebuilt.append((idx, build_skipped_result(rule)))
        elif not supports_filter and getattr(rule, "filter", None):
            prebuilt.append((idx, build_error_result(rule, FILTER_UNSUPPORTED_MESSAGE)))
        else:
            runnable.append(rule)
    return runnable, prebuilt


def partition_by_level(
    runnable: Sequence[RuleDefinition],
) -> Tuple[List[RuleDefinition], List[RuleDefinition], List[int]]:
    """
    Split runnable rules into (row_rules, table_rules, order).

    ``order`` maps each position of the row-then-table result sequence back to
    the index in ``runnable``; pass it to :func:`merge_results`.
    """
    row_idx = [i for i, r in enumerate(runnable) if r.is_applicable_for_level("ROW")]
    table_idx = [
        i for i, r in enumerate(runnable) if r.is_applicable_for_level("TABLE")
    ]
    return (
        [runnable[i] for i in row_idx],
        [runnable[i] for i in table_idx],
        row_idx + table_idx,
    )


def merge_results(
    total_rules: int,
    executed: Sequence[ValidationResult],
    prebuilt: Sequence[Tuple[int, ValidationResult]],
    order: Optional[Sequence[int]] = None,
) -> List[ValidationResult]:
    """
    Interleave pre-built results with executed ones in input-rule order.

    ``executed`` must hold one result per runnable rule, in runnable order
    (or in the order described by ``order``, see :func:`partition_by_level`).
    If it does not (an engine dropped or added results), the pre-built
    results are appended at the end instead.
    """
    if len(executed) + len(prebuilt) != total_rules:
        return [*executed, *(r for _, r in prebuilt)]

    if order is not None and len(order) == len(executed):
        reordered: List[Optional[ValidationResult]] = [None] * len(executed)
        for pos, runnable_idx in enumerate(order):
            reordered[runnable_idx] = executed[pos]
        executed = [r for r in reordered if r is not None]
        if len(executed) != len(order):
            return [*executed, *(r for _, r in prebuilt)]

    skipped_at = dict(prebuilt)
    it = iter(executed)
    return [skipped_at[i] if i in skipped_at else next(it) for i in range(total_rules)]
