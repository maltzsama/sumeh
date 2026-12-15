"""Tests for sumeh/core/engine_support.py"""

from sumeh.core.engine_support import (
    SKIPPED_MESSAGE,
    merge_results,
    split_skipped,
)
from sumeh.core.models.validation import ValidationResult, ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition


def _rule(check="is_positive", field="x", execute=True):
    return RuleDefinition(field=field, check_type=check, execute=execute)


def test_split_skipped_separates_rules():
    rules = [_rule(), _rule(field="y", execute=False), _rule(field="z")]
    runnable, prebuilt = split_skipped(rules)
    assert [r.field for r in runnable] == ["x", "z"]
    assert len(prebuilt) == 1
    idx, res = prebuilt[0]
    assert idx == 1
    assert res.status == ValidationStatus.SKIPPED
    assert res.message == SKIPPED_MESSAGE
    assert res.field == "y"


def test_merge_results_preserves_input_order():
    rules = [_rule(), _rule(field="y", execute=False), _rule(field="z")]
    runnable, prebuilt = split_skipped(rules)
    executed = [
        ValidationResult(field=r.field, status=ValidationStatus.PASS) for r in runnable
    ]
    merged = merge_results(len(rules), executed, prebuilt)
    assert [r.field for r in merged] == ["x", "y", "z"]
    assert [r.status for r in merged][1] == ValidationStatus.SKIPPED


def test_merge_results_mismatch_appends_prebuilt():
    prebuilt = [(0, ValidationResult(status=ValidationStatus.SKIPPED))]
    merged = merge_results(5, [ValidationResult()], prebuilt)
    assert merged[-1].status == ValidationStatus.SKIPPED
