"""Unit tests of sumeh.core.baseline: provider types, lookup and marking."""

from decimal import Decimal
from fractions import Fraction

import numpy as np
import pytest

from sumeh.core.baseline import (
    BASELINE_CHECK_TYPES,
    apply_baseline,
    check_baseline_provider,
)
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationStatus,
)
from sumeh.core.rules.registry import RuleRegistry
from sumeh.core.rules.rule_definition import RuleDefinition


def mean_rule(**kwargs):
    return RuleDefinition(field="price", check_type="has_mean", **kwargs)


def report(*results):
    return ValidationReport(
        results=list(results), total_rows=1, execution_time_ms=0, engine="pandas"
    )


def result(rule, actual, status=ValidationStatus.PASS):
    return ValidationResult(rule_id=rule.id, actual_value=actual, status=status)


def test_check_types_are_the_table_rules_that_compare_a_number():
    table = {
        name
        for name in RuleRegistry.list_rules()
        if RuleRegistry.get_rule(name)["level"] == "TABLE"
    }
    # validate_schema compares a schema and has_infogain is not implemented
    assert BASELINE_CHECK_TYPES == table - {"validate_schema", "has_infogain"}


@pytest.mark.parametrize("provider", [None, report(), lambda rule: 1, len])
def test_accepted_provider_types(provider):
    check_baseline_provider(provider)


@pytest.mark.parametrize("provider", [1.0, "report", {"a": 1}, [report()], object()])
def test_other_provider_types_raise(provider):
    with pytest.raises(TypeError, match="baseline_provider must be"):
        check_baseline_provider(provider)


def test_rule_ids_are_stable_and_change_with_the_definition():
    first, second = mean_rule(tolerance=0.1), mean_rule(tolerance=0.1)
    assert first.id == second.id
    assert first.id != mean_rule(tolerance=0.2).id
    assert mean_rule(id="m", tolerance=0.1).id == mean_rule(id="m").id


@pytest.mark.parametrize(
    "raw, expected",
    [
        (3, 3),
        (0, 0),
        (2.5, 2.5),
        (np.int64(3), 3),
        (np.float32(2.5), 2.5),
        (np.float64(2.5), 2.5),
        (Decimal("2.5"), 2.5),
        (Fraction(5, 2), 2.5),
    ],
)
def test_numbers_are_converted(raw, expected):
    rules, references = apply_baseline([mean_rule()], lambda rule: raw)
    assert rules[0].value == expected
    assert type(rules[0].value) is type(expected)
    assert references[0].value == expected


@pytest.mark.parametrize(
    "raw",
    [
        None,
        float("nan"),
        float("inf"),
        -float("inf"),
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        10**400,
        True,
        np.bool_(True),
        "3",
        [3],
    ],
)
def test_values_that_are_not_a_reference(raw):
    rule = mean_rule()
    for provider in (lambda r: raw, report(result(rule, raw))):
        rules, references = apply_baseline([rule], provider)
        assert rules[0].value is None
        assert rules[0].id == rule.id
        assert references[0].value is None
        assert references[0].reason


def test_callers_rules_are_not_modified():
    rule = mean_rule(tolerance=0.1, metadata={"owner": "me"})
    rules = [rule]
    resolved, _ = apply_baseline(rules, lambda r: 7)
    assert rules[0] is rule
    assert rule.value is None
    assert resolved[0] is not rule
    assert resolved[0].id == rule.id
    assert resolved[0].value == 7


def test_only_table_rules_without_a_value_consult_the_provider():
    asked = []
    rules = [
        mean_rule(value=1.0),
        RuleDefinition(field="price", check_type="is_complete"),
        RuleDefinition(field="*", check_type="satisfies"),
        RuleDefinition(field="*", check_type="validate_schema"),
        mean_rule(id="asked"),
    ]
    apply_baseline(rules, lambda rule: asked.append(rule) or 1)
    assert asked == [rules[-1]]


def test_report_is_matched_by_rule_id_only():
    other = mean_rule(tolerance=0.5)  # same check and field, different id
    _, references = apply_baseline([mean_rule()], report(result(other, 3.0)))
    assert references[0].value is None
    assert "no result for rule id" in references[0].reason


@pytest.mark.parametrize("status", list(ValidationStatus)[:3])
def test_actual_value_is_used_whatever_the_status(status):
    rule = mean_rule()
    _, references = apply_baseline([rule], report(result(rule, 3.0, status)))
    assert references[0].value == 3.0


def test_duplicate_ids_with_the_same_value_are_fine():
    rule = mean_rule()
    previous = report(result(rule, 3.0), result(rule, 3))
    _, references = apply_baseline([rule], previous)
    assert references[0].value == 3


@pytest.mark.parametrize("second", [4.0, None])
def test_duplicate_ids_with_different_values_are_ambiguous(second):
    rule = mean_rule()
    previous = report(result(rule, 3.0), result(rule, second))
    _, references = apply_baseline([rule], previous)
    assert references[0].value is None
    assert "different values" in references[0].reason


def test_skipped_duplicate_is_not_a_conflict():
    rule = mean_rule()
    previous = report(result(rule, None, ValidationStatus.SKIPPED), result(rule, 3.0))
    _, references = apply_baseline([rule], previous)
    assert references[0].value == 3.0
