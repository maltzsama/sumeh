"""Malformed CSV files are reported with their path and line."""

import pytest

from sumeh.config.csv import load_rules_csv


@pytest.mark.parametrize(
    "text, message",
    [
        ("field,field,check_type\n", "r.csv:1: duplicate CSV column"),
        ("field,check_type\nc,is_complete,x\n", "r.csv:2: too many CSV fields"),
        ('field,check_type\n"c"x,is_complete\n', "r.csv:1: ',' expected after"),
    ],
)
def test_malformed_csv_is_rejected(tmp_path, text, message):
    path = tmp_path / "r.csv"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_rules_csv(path)
