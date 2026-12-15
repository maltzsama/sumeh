"""Tests for sumeh/core/io.py"""

import pandas as pd
import pytest

from sumeh.core.io import load_data, save_data

PANDAS_SUFFIXES = [".csv", ".parquet", ".json", ".jsonl", ".ndjson"]
POLARS_SUFFIXES = [".csv", ".parquet", ".json", ".jsonl", ".ndjson"]


def _frame():
    return pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})


@pytest.mark.parametrize("suffix", PANDAS_SUFFIXES)
def test_pandas_round_trip(tmp_path, suffix):
    path = tmp_path / f"data{suffix}"
    save_data(_frame(), path, engine="pandas")
    out = load_data(path, engine="pandas")
    pd.testing.assert_frame_equal(out, _frame())


@pytest.mark.parametrize("suffix", POLARS_SUFFIXES)
def test_polars_round_trip(tmp_path, suffix):
    pl = pytest.importorskip("polars")
    path = tmp_path / f"data{suffix}"
    df = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    save_data(df, path, engine="polars")
    out = load_data(path, engine="polars")
    assert out.to_dict(as_series=False) == df.to_dict(as_series=False)


@pytest.mark.parametrize("suffix", [".csv", ".parquet"])
def test_dask_round_trip(tmp_path, suffix):
    dd = pytest.importorskip("dask.dataframe")
    path = tmp_path / f"data{suffix}"
    save_data(dd.from_pandas(_frame(), npartitions=1), path, engine="dask")
    out = load_data(path, engine="dask").compute().reset_index(drop=True)
    assert out.to_dict("list") == _frame().to_dict("list")


def test_pandas_json_is_array_and_jsonl_is_lines(tmp_path):
    save_data(_frame(), tmp_path / "a.json", engine="pandas")
    save_data(_frame(), tmp_path / "a.jsonl", engine="pandas")
    assert (tmp_path / "a.json").read_text().lstrip().startswith("[")
    assert len((tmp_path / "a.jsonl").read_text().strip().splitlines()) == 3


@pytest.mark.parametrize("engine", ["pandas", "polars", "dask"])
def test_save_unsupported_suffix_raises(tmp_path, engine):
    df = _frame()
    path = tmp_path / "data.unknown"
    with pytest.raises(ValueError):
        save_data(df, path, engine=engine)


def test_save_unknown_engine_raises(tmp_path):
    df = _frame()
    path = tmp_path / "data.csv"
    with pytest.raises(ValueError):
        save_data(df, path, engine="nope")
