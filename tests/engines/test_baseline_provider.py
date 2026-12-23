"""``validate(..., baseline_provider=...)`` on every engine that has the parameter."""

import importlib
import json
import math
import warnings
from functools import partial
from unittest.mock import patch

import pandas as pd
import pytest

from sql_fakes import ENGINES as WAREHOUSES
from sql_fakes import FakeBQClient, FakeDB, run_engine
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.exporters.openmetadata import OpenMetadataExport

PASS, FAIL, ERROR = (
    ValidationStatus.PASS,
    ValidationStatus.FAIL,
    ValidationStatus.ERROR,
)
SKIPPED = ValidationStatus.SKIPPED

DATAFRAME_ENGINES = ["pandas", "polars", "dask", "duckdb"]

# check_type -> metric of YESTERDAY
CHECKS = {
    "has_min": 1.0,
    "has_max": 4.0,
    "has_sum": 10.0,
    "has_mean": 2.5,
    "has_std": math.sqrt(5 / 3),
    "has_cardinality": 4.0,
    "has_entropy": 2.0,
}
YESTERDAY = pd.DataFrame({"price": [1.0, 2.0, 3.0, 4.0]})
TODAY = pd.DataFrame({"price": [10.0, 20.0, 30.0, 40.0]})


def validator(engine):
    """``validate`` of a DataFrame engine, taking a pandas frame."""
    if engine != "pandas":
        pytest.importorskip(engine)
    validate = importlib.import_module(f"sumeh.engines.{engine}").validate
    if engine == "polars":
        import polars as pl

        return lambda df, rules, **kw: validate(pl.from_pandas(df), rules, **kw)
    if engine == "dask":
        import dask.dataframe as dd

        return lambda df, rules, **kw: validate(
            dd.from_pandas(df, npartitions=2), rules, **kw
        )
    return validate


def rules_for(engine, checks=CHECKS, **kwargs):
    return [
        RuleDefinition(field="price", check_type=check, **kwargs)
        for check in checks
        if RuleDefinition(field="price", check_type=check).is_supported_by_engine(
            engine
        )
    ]


def mean_rule(**kwargs):
    return RuleDefinition(field="price", check_type="has_mean", **kwargs)


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_first_run_is_the_reference_of_the_next(engine):
    validate = validator(engine)
    rules = rules_for(engine)

    first = validate(YESTERDAY, rules, baseline_provider=lambda rule: None)
    for result in first.results:
        assert result.status == ERROR
        assert result.message == (
            f"No baseline value for {result.check_type}: "
            "the provider returned None, not a finite number"
        )
        assert result.actual_value == pytest.approx(CHECKS[result.check_type])
        assert result.expected_value is None
        assert "expected_source" not in result.metadata

    same = validate(YESTERDAY, rules, baseline_provider=first)
    for result in same.results:
        assert result.status == PASS, result.message
        assert result.expected_value == pytest.approx(CHECKS[result.check_type])
        assert result.metadata["expected_source"] == "baseline"
        assert result.message is None

    today = validate(TODAY, rules, baseline_provider=same)
    by_check = {r.check_type: r for r in today.results}
    mean = by_check["has_mean"]
    assert mean.status == FAIL
    assert mean.expected_value == pytest.approx(2.5)
    assert mean.actual_value == pytest.approx(25.0)
    assert mean.message.endswith("(expected value from baseline)")
    assert by_check["has_cardinality"].status == PASS
    assert [r.rule_id for r in today.results] == [r.id for r in rules]
    assert all(rule.value is None for rule in rules)
    json.dumps(today.summary())

    # a failed run is a reference too
    after = validate(TODAY, rules, baseline_provider=today)
    assert after.ok, [r.message for r in after.results]


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_rule_value_wins_and_the_provider_is_not_asked(engine):
    asked = []
    report = validator(engine)(
        TODAY,
        [mean_rule(value=25.0)],
        baseline_provider=lambda rule: asked.append(rule) or 1.0,
    )
    assert report.ok
    assert asked == []
    assert report.results[0].expected_value == 25.0
    assert "expected_source" not in report.results[0].metadata


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_provider_is_asked_once_per_runnable_table_rule(engine):
    asked = []
    rules = [
        RuleDefinition(field="price", check_type="is_complete"),
        mean_rule(id="a"),
        mean_rule(id="off", execute=False),
        RuleDefinition(field="price", check_type="has_max", id="b"),
    ]
    if engine != "duckdb":
        rules.append(mean_rule(id="filtered", filter="price > 0"))
    report = validator(engine)(
        TODAY, rules, baseline_provider=lambda rule: asked.append(rule) or 25.0
    )
    assert asked == [rules[1], rules[3]]
    assert asked[0] is rules[1]
    assert [r.status for r in report.results][:4] == [PASS, PASS, SKIPPED, FAIL]
    assert all(rule.value is None for rule in rules)


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_failing_provider_only_affects_its_rule(engine):
    def provider(rule):
        if rule.id == "bad":
            raise KeyError("no history")
        return 25.0

    report = validator(engine)(
        TODAY, [mean_rule(id="bad"), mean_rule(id="good")], baseline_provider=provider
    )
    bad, good = report.results
    assert bad.status == ERROR
    assert bad.message == (
        "No baseline value for has_mean: the provider raised KeyError: 'no history'"
    )
    assert bad.actual_value == pytest.approx(25.0)
    assert good.status == PASS


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_baseline_zero_uses_absolute_tolerance(engine):
    df = pd.DataFrame({"price": [-1.0, 1.5]})  # mean 0.25
    validate = validator(engine)
    for tolerance, status in ((0.3, PASS), (0.2, FAIL), (None, FAIL)):
        report = validate(
            df, [mean_rule(tolerance=tolerance)], baseline_provider=lambda r: 0
        )
        assert report.results[0].status == status
        assert report.results[0].expected_value == 0


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_no_tolerance_means_exact_match(engine):
    validate = validator(engine)
    for reference, status in ((25.0, PASS), (25.001, FAIL)):
        report = validate(
            TODAY, [mean_rule()], baseline_provider=lambda r, v=reference: v
        )
        assert report.results[0].status == status


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_without_a_provider_nothing_changes(engine):
    result = validator(engine)(TODAY, [mean_rule()]).results[0]
    assert result.status == ERROR
    assert result.message == (
        "Expected value must be a finite number for has_mean, got None"
    )
    assert "expected_source" not in result.metadata


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_other_errors_keep_their_message(engine):
    rule = RuleDefinition(field="missing", check_type="has_mean")
    report = validator(engine)(TODAY, [rule], baseline_provider=lambda r: None)
    assert report.results[0].status == ERROR
    assert "No baseline" not in report.results[0].message


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_wrong_provider_type_raises(engine):
    validate = validator(engine)
    rules = [mean_rule()]
    with pytest.raises(TypeError, match="baseline_provider must be"):
        validate(TODAY, rules, baseline_provider={"has_mean": 1.0})
    # even when no rule would use it
    with pytest.raises(TypeError, match="baseline_provider must be"):
        validate(TODAY, [], baseline_provider=1.0)


def test_duckdb_filtered_rule():
    pytest.importorskip("duckdb")
    validate = validator("duckdb")
    df = pd.DataFrame({"price": [1.0, 3.0, 100.0], "region": ["a", "a", "b"]})
    rules = [mean_rule(filter="region = 'a'"), mean_rule()]

    first = validate(df, rules, baseline_provider=lambda rule: None)
    assert [r.actual_value for r in first.results] == [
        pytest.approx(2.0),
        pytest.approx(104 / 3),
    ]
    again = validate(df, rules, baseline_provider=first, bifurcate=True)
    assert again.ok
    assert len(again.split()[0]) == 3


def test_duckdb_isolation_asks_the_provider_once():
    pytest.importorskip("duckdb")
    asked = []
    rules = [mean_rule(), RuleDefinition(field="missing", check_type="has_mean")]
    report = validator("duckdb")(
        TODAY, rules, baseline_provider=lambda rule: asked.append(rule) or 25.0
    )
    assert asked == rules
    assert [r.status for r in report.results] == [PASS, ERROR]


def test_baseline_results_can_be_exported_to_openmetadata():
    rules = [mean_rule()]
    report = validator("pandas")(TODAY, rules, baseline_provider=lambda r: 25.0)
    payload = OpenMetadataExport("db.schema.table").validation(report, rules=rules)
    json.dumps(payload)
    # the rule itself has no value to put in an OpenMetadata test case
    assert [u["rule_id"] for u in payload["unsupported"]] == [rules[0].id]


# --- SQL warehouses ----------------------------------------------------------


def run_warehouse(module, rules, db, provider):
    """``run_engine`` with ``baseline_provider``."""
    eng = importlib.import_module(f"sumeh.engines.{module}.engine")
    with patch.object(
        eng, "validate", partial(eng.validate, baseline_provider=provider)
    ):
        return run_engine(module, rules, db)[1]


@pytest.mark.parametrize("module", WAREHOUSES)
def test_warehouse_report_as_baseline(module):
    rules = [mean_rule(tolerance=0.1)]
    first = run_warehouse(module, rules, FakeDB(pass_value=10.0), lambda r: None)
    assert first.results[0].status == ERROR
    assert first.results[0].actual_value == 10.0

    today = run_warehouse(module, rules, FakeDB(pass_value=10.5), first)
    assert today.results[0].status == PASS, today.results[0].message
    assert today.results[0].expected_value == 10.0
    assert today.results[0].metadata["expected_source"] == "baseline"

    moved = run_warehouse(module, rules, FakeDB(pass_value=20.0), today)
    assert moved.results[0].status == FAIL
    assert moved.results[0].expected_value == 10.5
    assert rules[0].value is None


@pytest.mark.parametrize("module", WAREHOUSES)
def test_warehouse_fallback_asks_the_provider_once(module):
    asked = []
    rules = [
        mean_rule(id="a"),
        RuleDefinition(field="bad", check_type="has_mean", id="b"),
        mean_rule(id="off", execute=False),
        RuleDefinition(field="price", check_type="has_entropy", id="no_sql"),
    ]
    db = FakeDB(pass_value=10.0, fail_on=lambda sql: "bad" in sql)
    report = run_warehouse(
        module, rules, db, lambda rule: asked.append(rule.id) or 10.0
    )
    assert asked == ["a", "b"]
    assert [r.status for r in report.results] == [PASS, ERROR, SKIPPED, ERROR]
    assert "boom" in report.results[1].message
    assert "no SQL analyzer" in report.results[3].message


@pytest.mark.parametrize("module", WAREHOUSES)
def test_warehouse_wrong_provider_type_raises(module):
    # raised before the query, not turned into a crashed-run report
    rules, db = [mean_rule()], FakeDB()
    with pytest.raises(TypeError, match="baseline_provider must be"):
        run_warehouse(module, rules, db, 1.0)


def test_bigquery_provider_is_the_last_parameter(monkeypatch):
    from sumeh.engines.bigquery import engine as eng

    monkeypatch.setattr(eng, "bigquery", object())
    db = FakeDB(pass_value=10.0)
    report = eng.validate(
        "proj.ds.t", [mean_rule()], FakeBQClient(db), None, None, lambda r: 10.0
    )
    assert report.ok


# --- Ray ---------------------------------------------------------------------


class _EmptyDataset:
    def count(self):
        return 0


def test_ray_warns_that_the_provider_has_no_effect():
    from sumeh.engines.ray.engine import validate

    data = _EmptyDataset()
    with pytest.warns(UserWarning, match="no effect"):
        validate(data, [], baseline_provider=lambda rule: 1)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        validate(data, [])
    with pytest.raises(TypeError, match="baseline_provider must be"):
        validate(data, [], baseline_provider=1.0)


# --- rules without a value in other forms ------------------------------------


@pytest.mark.parametrize("engine", DATAFRAME_ENGINES)
def test_run_without_a_provider_can_be_the_reference(engine):
    validate = validator(engine)
    rule = mean_rule(value=math.nan)  # an empty cell read through pandas
    first = validate(TODAY, [rule])
    assert first.results[0].status == ERROR

    again = validate(TODAY, [rule], baseline_provider=first)
    assert again.ok
    assert again.results[0].expected_value == pytest.approx(25.0)

    missing = validate(TODAY, [rule], baseline_provider=lambda r: None)
    assert missing.results[0].message.startswith("No baseline value for has_mean")
