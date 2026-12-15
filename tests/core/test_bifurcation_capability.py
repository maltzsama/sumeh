"""Regression: the ``bifurcation`` capability must match ``report.split()``."""

import importlib

import pytest

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.utils import _ENGINE_MODULES, get_capabilities

# Documented table. Engines that need a live warehouse (or return no
# ``df_validated``) cannot produce a report whose ``split()`` works.
# DuckDB only does so with ``validate(..., bifurcate=True)``.
EXPECTED = {
    "pandas": True,
    "polars": True,
    "pyspark": True,
    "duckdb": True,
    "dask": False,
    "ray": False,
    "bigquery": False,
    "snowflake": False,
    "redshift": False,
    "athena": False,
    "trino": False,
    "doris": False,
    "pyflink": False,
}


def _rules():
    return [RuleDefinition(field="a", check_type="is_complete")]


def _local_split_works(engine):
    """Run a tiny validation; True iff report.split() works."""
    if engine == "pandas":
        pd = pytest.importorskip("pandas")
        from sumeh.engines import pandas as eng

        report = eng.validate(pd.DataFrame({"a": [1, None]}), _rules())
    elif engine == "polars":
        pl = pytest.importorskip("polars")
        from sumeh.engines import polars as eng

        report = eng.validate(pl.DataFrame({"a": [1, None]}), _rules())
    elif engine == "duckdb":
        duckdb = pytest.importorskip("duckdb")
        from sumeh.engines import duckdb as eng

        con = duckdb.connect()
        con.execute("create table dataset as select * from (values (1),(null)) t(a)")
        report = eng.validate(
            "dataset", _rules(), connection=con, bifurcate=True
        )
    else:
        pytest.skip(f"{engine} not exercised locally")
    try:
        report.split()
    except Exception:
        return False
    return True


def test_table_covers_all_engines():
    assert set(EXPECTED) | {"sql_core"} == set(_ENGINE_MODULES)


@pytest.mark.parametrize("engine", sorted(EXPECTED))
def test_flag_matches_documented_table(engine):
    try:
        importlib.import_module(_ENGINE_MODULES[engine])
    except ImportError:
        pytest.skip(f"{engine} not importable")
    caps = get_capabilities(engine)
    assert caps["bifurcation"] is EXPECTED[engine]


@pytest.mark.parametrize("engine", ["pandas", "polars", "duckdb"])
def test_flag_matches_real_split(engine):
    try:
        importlib.import_module(_ENGINE_MODULES[engine])
    except ImportError:
        pytest.skip(f"{engine} not importable")
    assert get_capabilities(engine)["bifurcation"] is _local_split_works(engine)
