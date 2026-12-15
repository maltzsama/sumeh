"""Regression: CSV loader parses values like RuleDefinition.from_dict."""

import pytest

from sumeh.config.csv import load_rules_csv
from sumeh.core.rules.rule_definition import RuleDefinition


def _write(tmp_path, rows):
    p = tmp_path / "rules.csv"
    p.write_text("field,check_type,value\n" + "\n".join(rows) + "\n")
    return p


def test_python_and_json_lists_parse_identically(tmp_path):
    p = _write(
        tmp_path,
        [
            's,is_contained_in,"[\'a\',\'b\']"',
            's,is_contained_in,"[""a"",""b""]"',
        ],
    )
    rules = load_rules_csv(p)
    assert rules[0].value == ["a", "b"]
    assert rules[1].value == ["a", "b"]


@pytest.mark.parametrize("raw", ["[0,120]", "5", "2024-01-31", "abc", "1.5"])
def test_value_matches_from_dict(tmp_path, raw):
    p = _write(tmp_path, [f'x,is_between,"{raw}"'])
    loaded = load_rules_csv(p)[0].value
    expected = RuleDefinition.from_dict(
        {"field": "x", "check_type": "is_between", "value": raw}
    ).value
    assert loaded == expected


def test_empty_value_is_none(tmp_path):
    p = _write(tmp_path, ["x,is_complete,"])
    assert load_rules_csv(p)[0].value is None
