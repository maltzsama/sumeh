"""Table-level aggregation rules must give identical statuses on every engine."""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

DATA = {"x": [1, 5, None, 10, -3]}  # mean 3.25, sum 13

CASES = [
    ("has_mean", {"value": 1000.0}, ValidationStatus.FAIL),
    ("has_sum", {"value": -13.0}, ValidationStatus.FAIL),
    ("has_sum", {"value": 13.0}, ValidationStatus.PASS),
    ("has_mean", {"value": 3.0, "tolerance": 0.1}, ValidationStatus.PASS),
    ("has_mean", {"value": 3.0}, ValidationStatus.FAIL),
    ("has_mean", {"value": 0, "tolerance": 0.1}, ValidationStatus.FAIL),
]


def _rules():
    return [RuleDefinition(field="x", check_type=c, **kw) for c, kw, _ in CASES]


def _statuses(report):
    return [r.status for r in report.results]


EXPECTED = [s for _, _, s in CASES]


def test_pandas():
    from sumeh.engines.pandas import validate

    assert _statuses(validate(pd.DataFrame(DATA), _rules())) == EXPECTED


def test_polars():
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate

    assert _statuses(validate(pl.DataFrame(DATA), _rules())) == EXPECTED


def test_dask():
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import validate

    ddf = dd.from_pandas(pd.DataFrame(DATA), npartitions=2)
    assert _statuses(validate(ddf, _rules())) == EXPECTED


def test_duckdb():
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb.engine import validate

    report = validate(pd.DataFrame(DATA), _rules())
    assert report.error_message is None
    assert _statuses(report) == EXPECTED


def test_pyspark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from sumeh.engines.pyspark import validate

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("sumeh-agg-cross-engine")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        df = spark.createDataFrame([(None if v is None else float(v),) for v in DATA["x"]], "x double")
        assert _statuses(validate(df, _rules())) == EXPECTED
    finally:
        spark.stop()
