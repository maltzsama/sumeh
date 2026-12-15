"""Tests for sumeh/core/utils.py"""

import pytest

from sumeh.core.utils import parse_literal_collection


class TestParseLiteralCollection:
    def test_parses_list_literal(self):
        assert parse_literal_collection("['a', 'b']") == ("a", "b")

    def test_parses_json_array(self):
        assert parse_literal_collection('["x", 1, null]') == ("x", 1, None)

    def test_parses_tuple_and_set(self):
        assert parse_literal_collection("(1, 2)") == (1, 2)
        assert sorted(parse_literal_collection("{1, 2}")) == [1, 2]

    def test_result_is_cached(self):
        parse_literal_collection.cache_clear()
        parse_literal_collection("[1, 2]")
        parse_literal_collection("[1, 2]")
        assert parse_literal_collection.cache_info().hits == 1

    def test_code_is_not_executed(self, tmp_path):
        marker = tmp_path / "pwned"
        payload = f"__import__('os').system('touch {marker}')"
        with pytest.raises(ValueError):
            parse_literal_collection(payload)
        assert not marker.exists()

    def test_rejects_non_collection(self):
        with pytest.raises(ValueError, match="list/tuple/set"):
            parse_literal_collection("'abc'")
        with pytest.raises(ValueError):
            parse_literal_collection("42")


def _fake(module: str, name: str = "Thing"):
    cls = type(name, (), {"__module__": module})
    return cls()


class TestDetectEngine:
    @pytest.mark.parametrize(
        "module,expected",
        [
            ("ray.data.dataset", "ray"),
            ("ray", "ray"),
            ("pandas.core.frame", "pandas"),
            ("polars.dataframe.frame", "polars"),
            ("dask.dataframe.core", "dask"),
        ],
    )
    def test_detects_known_modules(self, module, expected):
        from sumeh.core.utils import detect_engine

        assert detect_engine(_fake(module)) == expected

    def test_xarray_is_not_ray(self):
        from sumeh.core.utils import detect_engine

        obj = _fake("xarray.core.dataset", "Dataset")
        with pytest.raises(TypeError):
            detect_engine(obj)

    def test_class_named_dataset_is_not_ray(self):
        from sumeh.core.utils import detect_engine

        obj = _fake("mylib.data", "Dataset")
        with pytest.raises(TypeError):
            detect_engine(obj)

    def test_real_frames(self):
        import pandas as pd

        from sumeh.core.utils import detect_engine

        assert detect_engine(pd.DataFrame()) == "pandas"
        pl = pytest.importorskip("polars")
        assert detect_engine(pl.DataFrame()) == "polars"


class TestCapabilities:
    def test_dask_has_no_bifurcation(self):
        from sumeh.core.utils import has_capability

        assert has_capability("dask", "bifurcation") is False

    def test_pandas_has_bifurcation(self):
        from sumeh.core.utils import has_capability

        assert has_capability("pandas", "bifurcation") is True

    def test_unknown_engine(self):
        from sumeh.core.utils import get_capabilities, has_capability

        assert get_capabilities("nope") == {}
        assert has_capability("nope", "profiling") is False

    @pytest.mark.parametrize(
        "engine", ["snowflake", "redshift", "athena", "trino", "doris", "sql_core"]
    )
    def test_sql_engines_resolve_without_error(self, engine):
        from sumeh.core.utils import get_capabilities

        assert isinstance(get_capabilities(engine), dict)

    def test_missing_module_returns_empty(self, monkeypatch):
        import importlib

        from sumeh.core import utils

        def boom(name):
            raise ImportError(name)

        monkeypatch.setattr(importlib, "import_module", boom)
        assert utils.get_capabilities("pandas") == {}

    def test_list_engines_excludes_dask_for_bifurcation(self):
        from sumeh.core.utils import list_engines_with_capability

        engines = list_engines_with_capability("bifurcation")
        assert "pandas" in engines
        assert "dask" not in engines
