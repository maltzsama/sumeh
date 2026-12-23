"""Failure paths of the dask, duckdb and ray ``validate`` entry points."""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

FRAME = pd.DataFrame({"x": [1.0, 2.0, 3.0]})


def _rule(check_type, value=None):
    return RuleDefinition(field="x", check_type=check_type, value=value)


def test_dask_isolates_the_metric_that_fails_to_compute(monkeypatch):
    dask = pytest.importorskip("dask")
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import engine

    def fail():
        raise RuntimeError("boom")

    class FailingAnalyzer:
        def analyze(self, df, rule):
            return dask.delayed(fail)()

    real = engine.get_analyzer
    monkeypatch.setattr(
        engine,
        "get_analyzer",
        lambda name: FailingAnalyzer() if name == "is_negative" else real(name),
    )
    report = engine.validate(
        dd.from_pandas(FRAME, npartitions=1),
        [_rule("is_positive"), _rule("is_negative")],
    )
    good, bad = report.results
    assert report.total_rows == 3
    assert good.status == ValidationStatus.PASS
    assert bad.status == ValidationStatus.ERROR
    assert bad.message == "Error: boom"


@pytest.mark.parametrize("rules", [[], [_rule("is_positive")]])
def test_dask_reports_an_error_when_rows_cannot_be_counted(rules):
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import engine

    def fail(partition):
        if len(partition):
            raise RuntimeError("boom")
        return partition

    df = dd.from_pandas(FRAME, npartitions=1).map_partitions(fail, meta=FRAME.head(0))
    report = engine.validate(df, rules)
    assert report.results == []
    assert report.error_message == "Dask Compute Error: boom"


def test_dask_turns_unknown_and_failing_eager_analyzers_into_errors(monkeypatch):
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import engine

    class FailingEagerAnalyzer:
        eager = True

        def analyze(self, df, rule):
            raise RuntimeError("boom")

    monkeypatch.setattr(
        engine,
        "get_analyzer",
        lambda name: FailingEagerAnalyzer() if name == "is_positive" else None,
    )
    report = engine.validate(
        dd.from_pandas(FRAME, npartitions=1),
        [_rule("is_positive"), _rule("is_negative")],
    )
    assert [r.message for r in report.results] == [
        "Error: boom",
        "Not implemented: no analyzer for 'is_negative'",
    ]


def test_duckdb_validates_a_relation():
    duckdb = pytest.importorskip("duckdb")
    from sumeh.engines.duckdb import engine

    with duckdb.connect() as con:
        relation = con.sql("SELECT * FROM (VALUES (1), (-1)) t(x)")
        report = engine.validate(relation, [_rule("is_positive")], connection=con)
    assert report.total_rows == 2
    assert report.results[0].status == ValidationStatus.FAIL


def test_duckdb_ignores_a_failure_to_close_its_connection(monkeypatch):
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb import engine

    real = engine._new_connection

    class Unclosable:
        def __init__(self):
            self.con = real()

        def __getattr__(self, name):
            return getattr(self.con, name)

        def close(self):
            self.con.close()
            raise RuntimeError("boom")

    monkeypatch.setattr(engine, "_new_connection", Unclosable)
    report = engine.validate(FRAME, [_rule("is_positive")])
    assert report.error_message is None
    assert report.results[0].status == ValidationStatus.PASS


class CountOnlyDataset:
    def count(self):
        return len(FRAME)


def test_ray_reports_a_row_rule_without_analyzer(monkeypatch):
    pytest.importorskip("ray")
    from sumeh.engines.ray import engine

    monkeypatch.setattr(engine, "get_analyzer", lambda name: None)
    report = engine.validate(CountOnlyDataset(), [_rule("is_positive")])
    assert report.results[0].message == "Check type 'is_positive' not implemented"


def test_ray_uses_an_aggregation_as_the_metric_value(monkeypatch):
    pytest.importorskip("ray")
    from sumeh.engines.ray import engine

    class MinAnalyzer:
        def analyze(self, ds, rule):
            return 1

    # Table-level rules are rejected before this point; force one through
    rule = _rule("has_min", 1)
    rule.is_applicable_for_level = lambda level: True
    monkeypatch.setattr(engine, "get_analyzer", lambda name: MinAnalyzer())
    report = engine.validate(CountOnlyDataset(), [rule])
    assert report.results[0].status == ValidationStatus.PASS
    assert report.results[0].actual_value == 1.0
