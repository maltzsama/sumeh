"""Tests for sumeh/engines/dask/"""

from decimal import Decimal

import pandas as pd
import pytest

dd = pytest.importorskip("dask.dataframe")

from sumeh.core.models.validation import ValidationStatus  # noqa: E402
from sumeh.core.rules.rule_definition import RuleDefinition  # noqa: E402
from sumeh.engines.dask import validate  # noqa: E402


def test_has_pattern_is_row_level_rule():
    s = pd.Series(["abc", "nan", None, "ABC", "  "])
    df = dd.from_pandas(pd.DataFrame({"a": s}), npartitions=2)
    rules = [RuleDefinition(field="a", check_type="has_pattern", value="b")]
    report = validate(df, rules)
    res = report.results[0]
    assert res.status == ValidationStatus.FAIL
    assert 0.0 <= res.pass_rate <= 1.0


def _ddf(**cols):
    return dd.from_pandas(pd.DataFrame(cols), npartitions=2)


def test_compute_failure_is_isolated_per_rule():
    ddf = _ddf(s=["a", "b", "c"], x=[1, -1, 3])
    rules = [
        RuleDefinition(field="s", check_type="is_positive"),
        RuleDefinition(field="x", check_type="is_positive"),
    ]
    report = validate(ddf, rules)
    assert report.error_message is None
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.FAIL,
    ]
    assert report.total_rows == 3
    assert not report.ok


def test_rule_without_analyzer_is_error_not_dropped(monkeypatch):
    from sumeh.engines.dask import engine as dask_engine

    real = dask_engine.get_analyzer
    monkeypatch.setattr(
        dask_engine,
        "get_analyzer",
        lambda check_type: None if check_type == "is_positive" else real(check_type),
    )
    ddf = _ddf(x=[1, 2])
    rules = [
        RuleDefinition(field="x", check_type="is_positive"),
        RuleDefinition(field="x", check_type="is_complete"),
    ]
    report = validate(ddf, rules)
    assert [r.status for r in report.results] == [
        ValidationStatus.ERROR,
        ValidationStatus.PASS,
    ]
    assert "no analyzer" in report.results[0].message


def test_error_while_preparing_rule_is_error_not_dropped(monkeypatch):
    from sumeh.engines.dask import engine as dask_engine

    class Boom:
        @staticmethod
        def analyze(df, rule):
            raise RuntimeError("cannot prepare")

    real = dask_engine.get_analyzer
    monkeypatch.setattr(
        dask_engine,
        "get_analyzer",
        lambda check_type: Boom if check_type == "is_positive" else real(check_type),
    )
    report = validate(
        _ddf(x=[1, 2]),
        [
            RuleDefinition(field="x", check_type="is_positive"),
            RuleDefinition(field="x", check_type="is_complete"),
        ],
    )
    assert report.results[0].status == ValidationStatus.ERROR
    assert "cannot prepare" in report.results[0].message
    assert report.results[1].status == ValidationStatus.PASS


def test_total_rows_failure_is_crashed_run(monkeypatch):
    ddf = _ddf(x=[1, 2])
    import dask

    def boom(*args, **kwargs):
        raise RuntimeError("cluster down")

    monkeypatch.setattr(dask, "compute", boom)
    report = validate(ddf, [RuleDefinition(field="x", check_type="is_complete")])
    assert report.results == []
    assert "cluster down" in report.error_message
    assert report.pass_rate == 0.0
    assert not report.ok


# ---------------------------------------------------------------------------
# Object columns turned into strings by dask (dataframe.convert-string)
# ---------------------------------------------------------------------------


def _converted(**cols):
    """A frame built the default way: object columns become strings."""
    return dd.from_pandas(pd.DataFrame(cols), npartitions=2)


def _kept_object(**cols):
    """A frame built with the documented option: object columns stay object."""
    import dask

    with dask.config.set({"dataframe.convert-string": False}):
        return dd.from_pandas(pd.DataFrame(cols), npartitions=2)


def _only(report):
    assert len(report.results) == 1
    return report.results[0]


NUMERIC_RULES = [
    ("is_equal", 1),
    ("is_greater_than", 1),
    ("is_less_than", 1),
    ("is_greater_or_equal_than", 1),
    ("is_less_or_equal_than", 1),
    ("is_between", [0, 5]),
    ("is_positive", None),
    ("is_negative", None),
    ("is_in_millions", None),
    ("is_in_billions", None),
    ("has_sum", 3),
    ("has_mean", 1.5),
    ("has_min", 1),
    ("has_max", 2),
    ("has_std", 1.0),
]


@pytest.mark.parametrize("check_type,value", NUMERIC_RULES)
def test_numeric_rule_on_string_column_is_a_clear_error(check_type, value):
    ddf = _converted(s=["1", "2", "3"])
    res = _only(validate(ddf, [RuleDefinition("s", check_type, value)]))
    assert res.status == ValidationStatus.ERROR
    assert "string column" in res.message
    assert "dataframe.convert-string" in res.message


def test_is_equal_bool_on_converted_bool_column_is_an_error_not_a_wrong_rate():
    ddf = _converted(b=[True, False, True, None])
    res = _only(validate(ddf, [RuleDefinition("b", "is_equal", 1)]))
    assert res.status == ValidationStatus.ERROR
    assert "dataframe.convert-string" in res.message


@pytest.mark.parametrize(
    "check_type,value",
    [
        ("is_equal", "a"),
        ("is_greater_than", "a"),
        ("is_between", ["a", "c"]),
        ("is_contained_in", ["a", "b"]),
        ("has_pattern", "a"),
    ],
)
def test_string_rules_on_string_column_still_run(check_type, value):
    ddf = _converted(s=["a", "b", "c"])
    res = _only(validate(ddf, [RuleDefinition("s", check_type, value)]))
    assert res.status != ValidationStatus.ERROR


def test_bool_value_is_numeric_only_for_is_equal():
    ddf = _converted(s=["a", "b"])
    res = _only(validate(ddf, [RuleDefinition("s", "is_greater_than", "a")]))
    assert res.status != ValidationStatus.ERROR


@pytest.mark.parametrize(
    "data,check_type,value",
    [
        ([True, False, True, None], "is_equal", 1),
        ([Decimal("1.1"), Decimal("2.5")], "has_sum", 3.6),
        ([Decimal("1.1"), Decimal("2.5")], "has_max", 2.5),
        ([Decimal("1.1"), Decimal("-2.5")], "is_positive", None),
    ],
)
def test_frame_built_with_convert_string_off_matches_pandas(data, check_type, value):
    from sumeh.engines import pandas as pandas_engine

    rule = RuleDefinition("x", check_type, value)
    expected = _only(pandas_engine.validate(pd.DataFrame({"x": data}), [rule]))
    got = _only(validate(_kept_object(x=data), [rule]))
    assert got.status == expected.status
    assert got.pass_rate == expected.pass_rate
