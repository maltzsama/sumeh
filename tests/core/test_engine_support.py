"""Tests for sumeh/core/engine_support.py"""

import importlib

import pytest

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


@pytest.mark.parametrize("engine_name", ["pandas", "polars", "dask", "duckdb"])
@pytest.mark.parametrize("skip_last", [False, True])
def test_engine_reports_mixed_rules_in_input_order(engine_name, skip_last):
    import pandas as pd

    pytest.importorskip(engine_name)
    engine = importlib.import_module(f"sumeh.engines.{engine_name}")
    frame = pd.DataFrame({"a": [1.0, 2.0, 3.0], "b": [1.0, 2.0, 3.0]})
    if engine_name == "polars":
        import polars as pl

        frame = pl.from_pandas(frame)
    elif engine_name == "dask":
        import dask.dataframe as dd

        frame = dd.from_pandas(frame, npartitions=2)

    rules = [
        RuleDefinition(field="a", check_type="has_mean", value=2.0),
        _rule("is_complete", "a"),
        RuleDefinition(field="b", check_type="has_max", value=3.0),
        _rule(field="b", execute=not skip_last),
    ]
    results = engine.validate(frame, rules).results
    assert [result.rule_id for result in results] == [rule.id for rule in rules]
    if skip_last:
        assert results[-1].status == ValidationStatus.SKIPPED
