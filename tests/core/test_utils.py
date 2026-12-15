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
