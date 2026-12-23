"""
Failure isolation for SQL engines (#29) and crashed-run reporting (#12).

DuckDB is exercised for real; warehouse engines run against fake clients.
"""

from types import SimpleNamespace

import duckdb
import pandas as pd
import pytest

from sql_fakes import ENGINES, FakeBQClient, FakeDB, run_engine
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.duckdb.engine import validate as duckdb_validate
from sumeh.engines.sql_core.runner import run_with_isolation

# DuckDB (real)


def _bad_and_good_rules():
    return [
        RuleDefinition(field="missing_col", check_type="is_complete"),
        RuleDefinition(field="x", check_type="is_positive"),
    ]


def test_duckdb_bad_rule_does_not_sink_the_batch():
    df = pd.DataFrame({"d": ["x", "y"], "x": [1, -1]})
    report = duckdb_validate(df, _bad_and_good_rules())

    assert report.error_message is None
    by_type = {r.check_type: r for r in report.results}
    assert by_type["is_complete"].status == ValidationStatus.ERROR
    assert "Binder Error" in by_type["is_complete"].message
    assert by_type["is_positive"].status == ValidationStatus.FAIL
    assert [r.check_type for r in report.results] == ["is_complete", "is_positive"]
    assert not report.ok
    assert report.pass_rate == 0.0


def test_duckdb_isolation_keeps_passing_rules():
    df = pd.DataFrame({"d": ["x"], "x": [1]})
    report = duckdb_validate(df, _bad_and_good_rules())
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.PASS,
    ]
    assert report.pass_rate == 0.5


def test_duckdb_missing_table_is_a_crashed_run():
    con = duckdb.connect(":memory:")
    report = duckdb_validate(
        "nope", [RuleDefinition(field="x", check_type="is_positive")], connection=con
    )
    assert report.error_message
    assert report.pass_rate == 0.0
    assert not report.ok


def test_duckdb_are_complete_reports_fail_count():
    df = pd.DataFrame({"a": [1, None, 3, None], "b": [1, 2, None, 4]})
    rules = [RuleDefinition(field=["a", "b"], check_type="are_complete")]
    report = duckdb_validate(df, rules)
    res = report.results[0]
    assert res.status == ValidationStatus.FAIL
    assert res.pass_rate == pytest.approx(0.25)
    assert "3 row(s) incomplete" in res.message


# run_with_isolation (unit)


def test_run_with_isolation_single_query_when_all_ok():
    calls = []

    def execute_row(sql):
        calls.append(sql)
        return (1.0, 1.0)

    rules = [
        RuleDefinition(field="x", check_type="is_complete"),
        RuleDefinition(field="y", check_type="is_complete"),
    ]
    results, sql = run_with_isolation(rules, "t", "duckdb", execute_row, 5)
    assert len(calls) == 1
    assert sql == calls[0]
    assert [r.status for r in results] == [ValidationStatus.PASS] * 2


def test_run_with_isolation_falls_back_per_rule():
    def execute_row(sql):
        if "bad" in sql:
            raise RuntimeError("syntax error near bad")
        return tuple(1.0 for _ in range(sql.count(" AS rule_")))

    rules = [
        RuleDefinition(field="good", check_type="is_complete"),
        RuleDefinition(field="bad", check_type="is_complete"),
    ]
    results, _ = run_with_isolation(rules, "t", "duckdb", execute_row, 5)
    assert results[0].status == ValidationStatus.PASS
    assert results[1].status == ValidationStatus.ERROR
    assert "syntax error near bad" in results[1].message


def test_run_with_isolation_rule_without_analyzer_is_error():
    rules = [
        RuleDefinition(field="x", check_type="has_entropy"),
        RuleDefinition(field="y", check_type="is_complete"),
    ]
    results, _ = run_with_isolation(rules, "t", "duckdb", lambda sql: (1.0,), 5)
    assert results[0].status == ValidationStatus.ERROR
    assert results[1].status == ValidationStatus.PASS


# Warehouse engines (fake clients)


def _two_rules():
    return [
        RuleDefinition(field="bad", check_type="is_complete"),
        RuleDefinition(field="good", check_type="is_complete"),
    ]


@pytest.mark.parametrize("module", ENGINES)
def test_warehouse_isolates_failing_rule(module):
    db = FakeDB(fail_on=lambda sql: "bad" in sql)
    _, report = run_engine(module, _two_rules(), db)

    assert report.error_message is None
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.PASS,
    ]
    assert "boom" in report.results[0].message
    # 1 count + 1 combined + 2 per-rule queries
    assert len([q for q in db.queries if "rule_0" in q]) == 3
    assert not report.ok


@pytest.mark.parametrize("module", ENGINES)
def test_warehouse_single_query_when_healthy(module):
    db = FakeDB()
    _, report = run_engine(module, _two_rules(), db)
    assert report.error_message is None
    assert report.ok
    assert len([q for q in db.queries if "rule_0" in q]) == 1
    assert report.generated_sql


@pytest.mark.parametrize("module", ENGINES)
def test_warehouse_table_access_failure_is_crashed_run(module):
    db = FakeDB(fail_count=True)
    _, report = run_engine(module, _two_rules(), db)
    assert report.results == []
    assert report.error_message
    assert report.pass_rate == 0.0
    assert not report.ok


@pytest.mark.parametrize("check", ["has_min", "has_max", "has_sum"])
def test_athena_null_aggregate_is_not_zero(check):
    rule = RuleDefinition(field="x", check_type=check, value=0)
    _, report = run_engine("athena", [rule], FakeDB(rows=3, pass_value=None))
    result = report.results[0]
    assert result.actual_value is None
    assert result.status == ValidationStatus.FAIL


def test_athena_null_pass_rate_on_empty_table():
    rule = RuleDefinition(field="x", check_type="is_complete")
    _, report = run_engine("athena", [rule], FakeDB(rows=0, pass_value=None))
    assert report.results[0].status == ValidationStatus.PASS


def test_bigquery_counts_view_when_metadata_has_no_row_count(monkeypatch):
    monkeypatch.setattr(
        FakeBQClient, "get_table", lambda self, table_id: SimpleNamespace(num_rows=None)
    )
    rule = RuleDefinition(field="x", check_type="is_complete")
    _, report = run_engine("bigquery", [rule], FakeDB(rows=8, pass_value=0.75))
    assert report.total_rows == 8
    assert report.results[0].status == ValidationStatus.FAIL
