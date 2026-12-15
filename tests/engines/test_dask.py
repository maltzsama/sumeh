"""Tests for sumeh/engines/dask/"""

import pandas as pd
import pytest

dd = pytest.importorskip("dask.dataframe")

from sumeh.core.models.validation import ValidationStatus  # noqa: E402
from sumeh.core.rules.rule_definition import RuleDefinition  # noqa: E402
from sumeh.engines.dask import validate  # noqa: E402


def test_has_pattern_is_row_level_rule():
    s = pd.Series(["abc", "nan", None, "ABC", "  "])
    df = dd.from_pandas(pd.DataFrame({"a": s}), npartitions=2)
    rules = [RuleDefinition(field="a", check_type="has_pattern", value="b")]
    report = validate(df, rules)
    res = report.results[0]
    assert res.status == ValidationStatus.FAIL
    assert 0.0 <= res.pass_rate <= 1.0


def _ddf(**cols):
    return dd.from_pandas(pd.DataFrame(cols), npartitions=2)


def test_compute_failure_is_isolated_per_rule():
    ddf = _ddf(s=["a", "b", "c"], x=[1, -1, 3])
    rules = [
        RuleDefinition(field="s", check_type="is_positive"),
        RuleDefinition(field="x", check_type="is_positive"),
    ]
    report = validate(ddf, rules)
    assert report.error_message is None
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.FAIL,
    ]
    assert report.total_rows == 3
    assert not report.ok


def test_rule_without_analyzer_is_error_not_dropped(monkeypatch):
    from sumeh.engines.dask import engine as dask_engine

    real = dask_engine.get_analyzer
    monkeypatch.setattr(
        dask_engine,
        "get_analyzer",
        lambda check_type: None if check_type == "is_positive" else real(check_type),
    )
    ddf = _ddf(x=[1, 2])
    rules = [
        RuleDefinition(field="x", check_type="is_positive"),
        RuleDefinition(field="x", check_type="is_complete"),
    ]
    report = validate(ddf, rules)
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.PASS,
    ]
    assert "no analyzer" in report.results[0].message


def test_error_while_preparing_rule_is_error_not_dropped(monkeypatch):
    from sumeh.engines.dask import engine as dask_engine

    class Boom:
        @staticmethod
        def analyze(df, rule):
            raise RuntimeError("cannot prepare")

    real = dask_engine.get_analyzer
    monkeypatch.setattr(
        dask_engine,
        "get_analyzer",
        lambda check_type: Boom if check_type == "is_positive" else real(check_type),
    )
    report = validate(
        _ddf(x=[1, 2]),
        [
            RuleDefinition(field="x", check_type="is_positive"),
            RuleDefinition(field="x", check_type="is_complete"),
        ],
    )
    assert report.results[0].status == ValidationStatus.ERROR
    assert "cannot prepare" in report.results[0].message
    assert report.results[1].status == ValidationStatus.PASS


def test_total_rows_failure_is_crashed_run(monkeypatch):
    ddf = _ddf(x=[1, 2])
    import dask

    def boom(*args, **kwargs):
        raise RuntimeError("cluster down")

    monkeypatch.setattr(dask, "compute", boom)
    report = validate(ddf, [RuleDefinition(field="x", check_type="is_complete")])
    assert report.results == []
    assert "cluster down" in report.error_message
    assert report.pass_rate == 0.0
    assert not report.ok
