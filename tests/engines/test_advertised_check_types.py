"""
Every (check type, engine) pair the manifest advertises must run: a rule on
an engine listed in ``manifest.json`` never comes back as ERROR because the
engine does not implement it. The PySpark pairs run in ``test_pyspark.py``,
the CI job that has Java.
"""

import pandas as pd
import pytest

from advertised_cases import (
    CASES,
    DATA,
    FRAME,
    SPEC,
    TABLE_ONLY_DATAFRAME,
    advertised,
    check_case,
    manifest_rules,
    minimal_rule,
    rule_for,
)
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

DATAFRAME_ENGINES = ["pandas", "polars", "dask", "duckdb"]


def run_pair(check_type, engine):
    """Run the minimal rule of ``check_type`` on ``engine``; returns the result."""
    rule = minimal_rule(check_type)
    pdf = pd.DataFrame(FRAME)
    if engine == "pandas":
        from sumeh.engines.pandas import validate

        report = validate(pdf, [rule])
    elif engine == "polars":
        pl = pytest.importorskip("polars")
        from sumeh.engines.polars import validate

        report = validate(pl.DataFrame(FRAME), [rule])
    elif engine == "dask":
        dd = pytest.importorskip("dask.dataframe")
        from sumeh.engines.dask import validate

        report = validate(dd.from_pandas(pdf, npartitions=2), [rule])
    elif engine == "duckdb":
        pytest.importorskip("duckdb")
        from sumeh.engines.duckdb.engine import validate

        report = validate(pdf, [rule])
    else:  # pragma: no cover
        raise AssertionError(engine)
    assert report.error_message is None
    (result,) = report.results
    return result


def test_every_manifest_check_type_has_a_spec():
    assert {r["check_type"] for r in manifest_rules()} == set(SPEC)


@pytest.mark.parametrize("check_type,engine", advertised(DATAFRAME_ENGINES))
def test_advertised_pair_does_not_error(check_type, engine):
    result = run_pair(check_type, engine)
    assert result.status != ValidationStatus.ERROR, result.message


@pytest.mark.parametrize("check_type,engine", advertised(["bigquery"]))
def test_advertised_sql_pair_has_an_analyzer(check_type, engine):
    from sumeh.engines.sql_core.registry import get_analyzer

    assert get_analyzer(check_type) is not None


def test_unadvertised_check_types_say_so():
    for rule in manifest_rules():
        if rule["engines"]:
            continue
        result = run_pair_unchecked(rule["check_type"])
        assert result.status == ValidationStatus.ERROR
        assert "not implemented" in result.message


def run_pair_unchecked(check_type):
    from sumeh.engines.pandas import validate

    rule = RuleDefinition(field="x", check_type=check_type)
    return validate(pd.DataFrame(FRAME), [rule]).results[0]


# ---------------------------------------------------------------------------
# One data set, one specification, the same answer on every engine
# ---------------------------------------------------------------------------


def _pandas_frame():
    return pd.DataFrame(DATA)


def _cases(duckdb_too):
    return [
        name
        for name in CASES
        if duckdb_too or CASES[name][0] not in TABLE_ONLY_DATAFRAME
    ]


@pytest.mark.parametrize("name", list(CASES))
def test_pandas(name):
    from sumeh.engines.pandas import validate

    report = validate(_pandas_frame(), [rule_for(name)])
    check_case(report, report.split()[1], name)


@pytest.mark.parametrize("name", list(CASES))
def test_polars(name):
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate

    report = validate(pl.DataFrame(DATA), [rule_for(name)])
    check_case(report, report.split()[1], name)


@pytest.mark.parametrize("name", list(CASES))
def test_dask(name):
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import validate

    ddf = dd.from_pandas(_pandas_frame(), npartitions=3)
    report = validate(ddf, [rule_for(name)])
    check_case(report, None, name)


@pytest.mark.parametrize("name", _cases(duckdb_too=False))
def test_duckdb(name):
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb.engine import validate

    report = validate(_pandas_frame(), [rule_for(name)], bifurcate=True)
    check_case(report, report.split()[1], name)


# ---------------------------------------------------------------------------
# Details of each check type
# ---------------------------------------------------------------------------


def _pandas_result(rule, **frame):
    from sumeh.engines.pandas import validate

    return validate(pd.DataFrame(frame), [rule]).results[0]


def test_unsupported_date_directive_is_an_error_on_every_engine():
    rule = RuleDefinition(field="d", check_type="validate_date_format", value="%b %d")
    assert "Unsupported directive %b" in _pandas_result(rule, d=["Jan 01"]).message
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate as polars_validate

    result = polars_validate(pl.DataFrame({"d": ["Jan 01"]}), [rule]).results[0]
    assert result.status == ValidationStatus.ERROR
    assert "Unsupported directive %b" in result.message
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb.engine import validate as duckdb_validate

    report = duckdb_validate(pd.DataFrame({"d": ["Jan 01"]}), [rule])
    assert report.results[0].status == ValidationStatus.ERROR
    assert "Unsupported directive %b" in report.results[0].message


def test_date_format_year_less_pattern_accepts_leap_day():
    rule = RuleDefinition(field="d", check_type="validate_date_format", value="%d/%m")
    result = _pandas_result(rule, d=["29/02", "30/02", "31/04", "31/12"])
    assert result.pass_rate == pytest.approx(0.5)


def test_date_format_clock_ranges():
    rule = RuleDefinition(
        field="d", check_type="validate_date_format", value="%H:%M:%S"
    )
    result = _pandas_result(rule, d=["23:59:59", "24:00:00", "12:60:00", "12:00:60"])
    assert result.pass_rate == pytest.approx(0.25)


def test_date_format_native_dates_use_their_iso_text():
    import datetime

    rule = RuleDefinition(
        field="d", check_type="validate_date_format", value="%d/%m/%Y"
    )
    result = _pandas_result(rule, d=[datetime.date(2024, 2, 29)])
    assert result.pass_rate == 0.0
    rule = RuleDefinition(
        field="d", check_type="validate_date_format", value="%Y-%m-%d"
    )
    result = _pandas_result(rule, d=pd.to_datetime(["2024-02-29 10:00:00"]))
    assert result.pass_rate == 1.0


def test_satisfies_is_not_python_eval():
    rule = RuleDefinition(
        field="x", check_type="satisfies", value="__import__('os').getpid() > 0"
    )
    assert _pandas_result(rule, x=[1]).status == ValidationStatus.ERROR


def test_satisfies_unknown_column_and_bad_value_are_errors():
    rule = RuleDefinition(field="x", check_type="satisfies", value="nope > 0")
    assert _pandas_result(rule, x=[1]).status == ValidationStatus.ERROR
    rule = RuleDefinition(field="x", check_type="satisfies", value=None)
    result = _pandas_result(rule, x=[1])
    assert result.status == ValidationStatus.ERROR
    assert "SQL boolean condition" in result.message


def test_entropy_ignores_missing_values_and_empty_columns():
    rule = RuleDefinition(field="s", check_type="has_entropy", value=1.0)
    result = _pandas_result(rule, s=["a", "b", None, float("nan")])
    assert result.actual_value == pytest.approx(1.0)
    assert result.status == ValidationStatus.PASS
    result = _pandas_result(rule, s=pd.Series([None, None], dtype="object"))
    assert result.actual_value == 0.0


def test_schema_strict_columns_with_schemadef():
    from sumeh.core.services.schema import SchemaDef

    strict = SchemaDef.from_dict({"id": "integer"}, strict=True)
    rule = RuleDefinition(field="*", check_type="validate_schema", value=strict)
    result = _pandas_result(rule, id=[1], other=["a"])
    assert result.status == ValidationStatus.FAIL
    assert "unexpected columns: ['other']" in result.message


def test_schema_ignores_the_internal_error_column():
    from sumeh.core.services.schema import SchemaDef

    strict = SchemaDef.from_dict({"id": "integer", "x": "float"}, strict=True)
    rules = [
        RuleDefinition(field="x", check_type="is_complete"),
        RuleDefinition(field="*", check_type="validate_schema", value=strict),
    ]
    from sumeh.engines.pandas import validate

    report = validate(pd.DataFrame({"id": [1], "x": [1.0]}), rules)
    assert report.results[1].status == ValidationStatus.PASS


def test_schema_without_expected_schema_is_an_error():
    rule = RuleDefinition(field="*", check_type="validate_schema")
    result = _pandas_result(rule, id=[1])
    assert result.status == ValidationStatus.ERROR
    assert "expected schema" in result.message
