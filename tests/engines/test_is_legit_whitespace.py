"""is_legit fails NULL, empty and whitespace-only values on every engine."""

import pandas as pd
import pytest

from sumeh.core.rules.rule_definition import RuleDefinition

VALUES = ["ok", "\t", "\n ", "a b", None, ""]
FAILING = {"\t", "\n ", None, ""}
RULE = RuleDefinition(id="legit", field="s", check_type="is_legit", threshold=1.0)


def _frame():
    return pd.DataFrame({"id": range(len(VALUES)), "s": VALUES})


def _failing_values(bad):
    if hasattr(bad, "toPandas"):
        bad = bad.toPandas()
    elif hasattr(bad, "to_pandas"):
        bad = bad.to_pandas()
    return {VALUES[int(i)] for i in bad["id"]}


def _check(report, bad):
    (result,) = report.results
    assert result.pass_rate == pytest.approx(2 / 6)
    if bad is not None:
        assert _failing_values(bad) == FAILING


def test_pandas():
    from sumeh.engines.pandas import validate

    report = validate(_frame(), [RULE])
    _check(report, report.split()[1])


def test_polars():
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate

    report = validate(pl.DataFrame({"id": list(range(6)), "s": VALUES}), [RULE])
    _check(report, report.split()[1])


def test_duckdb():
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb.engine import validate

    report = validate(_frame(), [RULE], bifurcate=True)
    _check(report, report.split()[1])


def test_dask():
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import validate

    report = validate(dd.from_pandas(_frame(), npartitions=2), [RULE])
    _check(report, None)


def test_pyspark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    from sumeh.engines.pyspark import validate

    spark = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("sumeh-legit")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        sdf = spark.createDataFrame(list(enumerate(VALUES)), schema="id long, s string")
        report = validate(sdf, [RULE])
        _check(report, report.split()[1])
    finally:
        spark.stop()


class _MockDataset:
    def __init__(self, df):
        self._df = df

    def map_batches(self, fn, batch_format="pandas"):
        return _MockDataset(fn(self._df))

    def sum(self, col):
        return float(self._df[col].sum())

    def count(self):
        return len(self._df)


def test_ray():
    from sumeh.engines.ray import validate

    _check(validate(_MockDataset(_frame()), [RULE]), None)


# Literal as it must appear in the SQL text so the engine sees the regex \S.
SQL_EXPECTED = {
    "duckdb": "REGEXP_MATCHES(CAST(s AS TEXT), '\\S')",
    "snowflake": "REGEXP_INSTR(CAST(s AS VARCHAR), '\\\\S') > 0",
    "bigquery": "REGEXP_CONTAINS(CAST(s AS STRING), '\\\\S')",
    "postgres": "CAST(s AS VARCHAR) ~ '\\S'",
    "spark": "CAST(s AS STRING) RLIKE '\\\\S'",
    "mysql": "REGEXP_LIKE(CAST(s AS CHAR), '\\\\S')",
}


@pytest.mark.parametrize("dialect", list(SQL_EXPECTED))
def test_sql_generation_keeps_backslash(dialect):
    from sumeh.engines.sql_core.compiler import compile_rules_to_sql

    sql, _ = compile_rules_to_sql([RULE], "t", dialect=dialect)
    assert SQL_EXPECTED[dialect] in sql
