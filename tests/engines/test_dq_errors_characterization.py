"""
Characterization tests pinning the exact ``_dq_errors`` content produced by
the pandas and polars engines (keys, value types, per-row rule order, empty
lists for clean rows).
"""

from datetime import datetime

import pandas as pd
import polars as pl
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas import validate as validate_pandas
from sumeh.engines.polars import validate as validate_polars

ERROR_KEYS = [
    "rule_id",
    "check_type",
    "field",
    "category",
    "expected",
    "actual",
    "message",
    "timestamp",
]

DATA = {
    "id": [1, 2, 2, 4, 5, 6],
    "email": ["a", None, "c", "d", None, "f"],
    "age": [25, 17, 30, 15, 60, 20],
    "status": ["on", "off", "on", "ban", "on", "on"],
}


def _rules():
    return [
        RuleDefinition(field="email", check_type="is_complete"),
        RuleDefinition(field="id", check_type="is_unique"),
        RuleDefinition(field="age", check_type="is_greater_than", value=18),
        RuleDefinition(
            field="status", check_type="is_contained_in", value=["on", "off"]
        ),
        # Unknown column -> ERROR status, must not produce row errors
        RuleDefinition(field="nope", check_type="is_complete"),
        # Passing rule -> must not produce row errors
        RuleDefinition(field="age", check_type="is_greater_than", value=0),
    ]


# Expected failing rule indexes (into _rules()) per row, in rule order.
EXPECTED_ROWS = [[], [0, 1, 2], [1], [2, 3], [0], []]


def _errors_column(report):
    wrapper = report.df_validated
    df = wrapper.df if hasattr(wrapper, "df") else wrapper
    return df["_dq_errors"].to_list()


def _check(report, rules):
    rows = _errors_column(report)
    assert len(rows) == len(EXPECTED_ROWS)
    by_rule = {r.rule_id: r for r in report.results}
    rule_ids = [r.id for r in rules]
    for row, expected_idx in zip(rows, EXPECTED_ROWS, strict=True):
        assert isinstance(row, list)
        assert len(row) == len(expected_idx)
        for err, ridx in zip(row, expected_idx, strict=True):
            assert list(err.keys()) == ERROR_KEYS
            res = by_rule[rule_ids[ridx]]
            assert res.status == ValidationStatus.FAIL
            assert err["rule_id"] == res.rule_id
            assert err["check_type"] == res.check_type
            assert err["field"] == str(res.field)
            assert err["category"] == str(res.category)
            assert err["expected"] == str(res.expected_value)
            assert err["actual"] == str(res.actual_value)
            assert err["message"] == str(res.message)
            for k in ERROR_KEYS:
                assert type(err[k]) is str
            # Naive ISO-8601 timestamp
            assert datetime.fromisoformat(err["timestamp"]).tzinfo is None
    return rows


def test_pandas_dq_errors_pinned():
    rules = _rules()
    report = validate_pandas(pd.DataFrame(DATA), rules)
    rows = _check(report, rules)
    assert rows[1][0]["message"] == "2 null value(s) found"
    assert rows[2][0]["message"] == "2 duplicate value(s) found"
    assert rows[3][1]["message"] == "1 row(s) failed validation"


def test_polars_dq_errors_pinned():
    rules = _rules()
    report = validate_polars(pl.DataFrame(DATA), rules)
    rows = _check(report, rules)
    assert rows[1][0]["message"] == "2 null value(s) found"
    assert rows[2][0]["message"] == "2 duplicate value(s) found"
    assert rows[3][1]["message"] == "1 row(s) failed validation"


def test_engines_agree_on_dq_errors():
    rules = _rules()
    p = _errors_column(validate_pandas(pd.DataFrame(DATA), rules))
    q = _errors_column(validate_polars(pl.DataFrame(DATA), rules))
    strip = lambda rows: [  # noqa: E731
        [{k: v for k, v in e.items() if k != "timestamp"} for e in r] for r in rows
    ]
    assert strip(p) == strip(q)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_clean_data_has_empty_lists(engine):
    rules = [RuleDefinition(field="age", check_type="is_greater_than", value=0)]
    if engine == "pandas":
        report = validate_pandas(pd.DataFrame(DATA), rules)
    else:
        report = validate_polars(pl.DataFrame(DATA), rules)
    assert _errors_column(report) == [[]] * 6


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_all_rows_failing_and_split(engine):
    rules = [RuleDefinition(field="age", check_type="is_greater_than", value=1000)]
    if engine == "pandas":
        report = validate_pandas(pd.DataFrame(DATA), rules)
    else:
        report = validate_polars(pl.DataFrame(DATA), rules)
    rows = _errors_column(report)
    assert all(len(r) == 1 for r in rows)
    good, bad = report.split()
    assert len(good) == 0
    assert len(bad) == 6
    assert list(bad.columns if engine == "pandas" else bad.columns)[-1] == "_dq_errors"


def test_pandas_preserves_column_and_row_order():
    rules = _rules()
    report = validate_pandas(pd.DataFrame(DATA), rules)
    df = report.df_validated
    assert list(df.columns) == [*DATA.keys(), "_dq_errors"]
    assert df["id"].tolist() == DATA["id"]


def test_polars_preserves_column_and_row_order():
    rules = _rules()
    report = validate_polars(pl.DataFrame(DATA), rules)
    df = report.df_validated
    assert df.columns == [*DATA.keys(), "_dq_errors"]
    assert df["id"].to_list() == DATA["id"]
    assert df.schema["_dq_errors"] == pl.List(
        pl.Struct({k: pl.Utf8 for k in ERROR_KEYS})
    )
