"""
execute=False must be honored identically by every engine: the rule is never
executed and yields a SKIPPED result that does not affect the pass rate.
"""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition


def _rules():
    return [
        RuleDefinition(field="x", check_type="is_positive", execute=False),
        RuleDefinition(field="x", check_type="is_complete"),
        RuleDefinition(field="x", check_type="has_max", value=10, execute=False),
    ]


def _assert_skipped(report):
    assert report.error_message is None
    assert len(report.results) == 3
    statuses = [r.status for r in report.results]
    assert statuses == [
        ValidationStatus.SKIPPED,
        ValidationStatus.PASS,
        ValidationStatus.SKIPPED,
    ]
    assert [r.check_type for r in report.results] == [
        "is_positive",
        "is_complete",
        "has_max",
    ]
    assert report.results[0].message == "Skipped: execute=False"
    assert len(report.skipped) == 2
    assert report.pass_rate == 1.0
    assert report.ok


DATA = {"x": [1, -1, 3]}


def test_pandas_execute_false():
    from sumeh.engines.pandas import validate

    _assert_skipped(validate(pd.DataFrame(DATA), _rules()))


def test_polars_execute_false():
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate

    _assert_skipped(validate(pl.DataFrame(DATA), _rules()))


def test_dask_execute_false():
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import validate

    ddf = dd.from_pandas(pd.DataFrame(DATA), npartitions=2)
    _assert_skipped(validate(ddf, _rules()))


def test_duckdb_execute_false():
    from sumeh.engines.duckdb.engine import validate

    _assert_skipped(validate(pd.DataFrame(DATA), _rules()))


def test_duckdb_only_skipped_rules():
    from sumeh.engines.duckdb.engine import validate

    rules = [RuleDefinition(field="x", check_type="is_positive", execute=False)]
    report = validate(pd.DataFrame(DATA), rules)
    assert report.error_message is None
    assert [r.status for r in report.results] == [ValidationStatus.SKIPPED]
    assert report.total_rows == 3
    assert report.pass_rate == 1.0


def test_pyspark_execute_false():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from sumeh.engines.pyspark import validate

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("sumeh-skipped")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    sdf = spark.createDataFrame(pd.DataFrame(DATA))
    _assert_skipped(validate(sdf, _rules()))


@pytest.mark.parametrize(
    "module",
    ["bigquery", "snowflake", "redshift", "athena", "trino", "doris"],
)
def test_sql_engines_do_not_query_skipped_rules(module):
    """SQL warehouse engines never compile a rule with execute=False."""
    from sql_fakes import run_engine

    db, report = run_engine(module, _rules())
    assert report.error_message is None
    assert [r.status for r in report.results] == [
        ValidationStatus.SKIPPED,
        ValidationStatus.PASS,
        ValidationStatus.SKIPPED,
    ]
    assert not any("MAX(" in q.upper() or "> 0" in q for q in db.queries)
