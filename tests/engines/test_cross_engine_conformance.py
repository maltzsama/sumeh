"""
Cross-engine conformance: one data matrix, one rule set, the same results.

The expected numbers are fixed by the maintainer's specification (see
docs/sumeh/core/rules.md) and are NOT derived from any engine.
"""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

DATA = {
    "id": [1, 2, 3, 4, 5, 6],
    "x": [1.0, -5.0, None, 10.0, 0.0, 5.0],
    "s": ["abc", "xbz", None, "ABC", "  ", "b"],
    "k": [1, 1, 2, None, None, 3],
    "k2": [1, 1, 1, 2, 3, 4],
}

# name -> (check_type, field, value, pass_rate, failing ids)
CASES = {
    "is_complete_x": ("is_complete", "x", None, 5 / 6, {3}),
    "are_complete_x_s": ("are_complete", ["x", "s"], None, 5 / 6, {3}),
    "is_greater_than_x_0": ("is_greater_than", "x", 0, 4 / 6, {2, 5}),
    "is_positive_x": ("is_positive", "x", None, 4 / 6, {2, 5}),
    "is_equal_x_5": ("is_equal", "x", 5.0, 2 / 6, {1, 2, 4, 5}),
    "is_between_x_0_10": ("is_between", "x", [0, 10], 5 / 6, {2}),
    "has_pattern_s_b": ("has_pattern", "s", "b", 4 / 6, {4, 5}),
    "has_pattern_s_caret_a": ("has_pattern", "s", "^a", 2 / 6, {2, 4, 5, 6}),
    "is_in_s": ("is_in", "s", ["abc", "ABC"], 3 / 6, {2, 5, 6}),
    "not_in_s": ("not_in", "s", ["abc"], 5 / 6, {1}),
    "is_in_s_with_none": ("is_in", "s", ["abc", None], 2 / 6, {2, 4, 5, 6}),
    "not_in_s_with_none": ("not_in", "s", ["abc", None], 5 / 6, {1}),
    "not_in_s_only_none": ("not_in", "s", [None], 1.0, set()),
    "is_in_s_only_none": ("is_in", "s", [None], 1 / 6, {1, 2, 4, 5, 6}),
    "is_in_s_empty": ("is_in", "s", [], 1 / 6, {1, 2, 4, 5, 6}),
    "not_in_s_empty": ("not_in", "s", [], 1.0, set()),
    "is_legit_s": ("is_legit", "s", None, 4 / 6, {3, 5}),
    "is_unique_k2": ("is_unique", "k2", None, 3 / 6, {1, 2, 3}),
    "is_unique_k": ("is_unique", "k", None, 4 / 6, {1, 2}),
    "is_primary_key_k": ("is_primary_key", "k", None, 2 / 6, {1, 2, 4, 5}),
    "is_composite_key_k2_s": ("is_composite_key", ["k2", "s"], None, 5 / 6, {3}),
    "are_unique_k2_s": ("are_unique", ["k2", "s"], None, 6 / 6, set()),
}


def _rule(name):
    check, field, value, _, _ = CASES[name]
    return RuleDefinition(
        id=name, field=field, check_type=check, value=value, threshold=1.0
    )


def _pandas_frame():
    df = pd.DataFrame(DATA)
    df["k"] = df["k"].astype("Int64")
    return df


def _failing_ids(bad, rule_id):
    """Ids in the bad frame whose _dq_errors mention ``rule_id``."""
    if hasattr(bad, "toPandas"):  # pyspark
        bad = bad.toPandas()
    elif hasattr(bad, "to_pandas"):  # polars
        bad = bad.to_pandas()
    return {
        int(row["id"])
        for _, row in bad.iterrows()
        if any(e["rule_id"] == rule_id for e in row["_dq_errors"])
    }


def _run_pandas(rule):
    from sumeh.engines.pandas import validate

    report = validate(_pandas_frame(), [rule])
    return report, report.split()[1]


def _run_polars(rule):
    pl = pytest.importorskip("polars")
    from sumeh.engines.polars import validate

    df = pl.DataFrame(DATA, schema_overrides={"k": pl.Int64})
    report = validate(df, [rule])
    return report, report.split()[1]


def _run_duckdb(rule):
    pytest.importorskip("duckdb")
    from sumeh.engines.duckdb.engine import validate

    report = validate(_pandas_frame(), [rule], bifurcate=True)
    return report, report.split()[1]


def _run_dask(rule):
    dd = pytest.importorskip("dask.dataframe")
    from sumeh.engines.dask import validate

    report = validate(dd.from_pandas(_pandas_frame(), npartitions=2), [rule])
    return report, None


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("sumeh-conformance")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def _run_pyspark(rule, spark):
    from sumeh.engines.pyspark import validate

    rows = list(
        zip(
            DATA["id"],
            DATA["x"],
            DATA["s"],
            DATA["k"],
            DATA["k2"],
            strict=True,
        )
    )
    sdf = spark.createDataFrame(
        rows, schema="id long, x double, s string, k long, k2 long"
    )
    report = validate(sdf, [rule])
    return report, report.split()[1]


def _error_fields(bad, rule_id):
    """Distinct ``field`` values in the bad frame's _dq_errors for ``rule_id``."""
    if hasattr(bad, "toPandas"):  # pyspark
        bad = bad.toPandas()
    elif hasattr(bad, "to_pandas"):  # polars
        bad = bad.to_pandas()
    return {
        e["field"]
        for errors in bad["_dq_errors"]
        for e in errors
        if e["rule_id"] == rule_id
    }


def _check(report, bad, name):
    _, field, _, rate, failing = CASES[name]
    (result,) = report.results
    assert result.status != ValidationStatus.ERROR, result.message
    # A multi-column field is reported comma-joined, never as a Python list repr
    label = ",".join(field) if isinstance(field, list) else field
    assert result.field == label
    if bad is not None and failing:
        assert _error_fields(bad, name) == {label}
    assert result.pass_rate == pytest.approx(rate)
    expected_status = ValidationStatus.PASS if rate >= 1.0 else ValidationStatus.FAIL
    assert result.status == expected_status
    if bad is not None and failing:
        assert _failing_ids(bad, name) == failing
    elif bad is not None:
        assert (bad.count() if hasattr(bad, "toPandas") else len(bad)) == 0


@pytest.mark.parametrize("engine", ["pandas", "polars", "duckdb", "dask"])
@pytest.mark.parametrize(
    "check", ["is_in", "is_contained_in", "not_in", "not_contained_in"]
)
def test_scalar_membership_value_is_an_error(engine, check):
    runner = {
        "pandas": _run_pandas,
        "polars": _run_polars,
        "duckdb": _run_duckdb,
        "dask": _run_dask,
    }[engine]
    rule = RuleDefinition(
        id="m", field="s", check_type=check, value="abc,xbz", threshold=1.0
    )
    report, _ = runner(rule)
    (result,) = report.results
    assert result.status == ValidationStatus.ERROR
    assert "list of values" in str(result.message)


@pytest.mark.parametrize("engine", ["pandas", "polars", "duckdb", "dask"])
@pytest.mark.parametrize("name", list(CASES))
def test_conformance(engine, name):
    runner = {
        "pandas": _run_pandas,
        "polars": _run_polars,
        "duckdb": _run_duckdb,
        "dask": _run_dask,
    }[engine]
    report, bad = runner(_rule(name))
    _check(report, bad, name)


@pytest.mark.parametrize("name", list(CASES))
def test_conformance_pyspark(name, spark):
    report, bad = _run_pyspark(_rule(name), spark)
    _check(report, bad, name)


# ---------------------------------------------------------------------------
# Ray (Dataset mocked; Ray has no uniqueness rules, so those are not run)
# ---------------------------------------------------------------------------


class _MockDataset:
    def __init__(self, df):
        self._df = df

    def map_batches(self, fn, batch_format="pandas"):
        return _MockDataset(fn(self._df))

    def sum(self, col):
        return float(self._df[col].sum())

    def count(self):
        return len(self._df)


RAY_CASES = [n for n, c in CASES.items() if "unique" not in c[0] and "key" not in c[0]]


@pytest.mark.parametrize("name", RAY_CASES)
def test_conformance_ray(name):
    from sumeh.engines.ray import validate

    report = validate(_MockDataset(_pandas_frame()), [_rule(name)])
    _check(report, None, name)


@pytest.mark.parametrize(
    ("series", "check_type", "value", "expected"),
    [
        (pd.Series([1.0, 2.5, None]), "is_in", [1, 2], 2 / 3),
        (pd.Series([1.0, 2.5, None]), "not_in", [1, 2], 2 / 3),
        (
            pd.Series([True, False, None], dtype="boolean"),
            "is_contained_in",
            [1, 2],
            2 / 3,
        ),
        (
            pd.Series([True, False, None], dtype="boolean"),
            "not_contained_in",
            [1, 2],
            2 / 3,
        ),
        (pd.Series([], dtype="float64"), "is_in", [1, 2], 1.0),
        (pd.Series(["a", "b", None, "a"]), "has_cardinality", 2, 1.0),
        (pd.Series([None, None], dtype="Float64"), "has_cardinality", 0, 1.0),
        (pd.Series([1.0, float("nan"), 1.0]), "has_cardinality", 1, 1.0),
        (
            pd.Series(pd.to_datetime(["2026-01-15 10:20:30", "2024-02-01 00:00:00"])),
            "validate_date_format",
            "%Y-%m-%d %H:%M:%S",
            1.0,
        ),
        (pd.Series([1, 2, 3, 4, 5]), "satisfies", "1 = 0", 0.0),
        (pd.Series([1.0, float("nan"), 2.0]), "satisfies", '"x" > 0', 2 / 3),
    ],
)
def test_polars_matches_pandas_and_duckdb_for_edge_values(
    series, check_type, value, expected
):
    pl = pytest.importorskip("polars")
    pytest.importorskip("duckdb")
    from sumeh.engines import duckdb, pandas, polars

    frame = pd.DataFrame({"x": series})
    rule = RuleDefinition(field="x", check_type=check_type, value=value)
    reports = (
        pandas.validate(frame, [rule]),
        duckdb.validate(frame, [rule]),
        polars.validate(pl.from_pandas(frame, nan_to_null=False), [rule]),
    )
    for report in reports:
        result = report.results[0]
        assert result.status is not ValidationStatus.ERROR, result.message
        assert result.pass_rate == pytest.approx(expected)


def _pass_rate_all_engines(frame, rule):
    """Pass rate of ``rule`` on pandas, dask, polars and DuckDB (not ERROR)."""
    pl = pytest.importorskip("polars")
    dd = pytest.importorskip("dask.dataframe")
    pytest.importorskip("duckdb")
    from sumeh.engines import dask as dask_engine
    from sumeh.engines import duckdb, pandas, polars

    reports = {
        "pandas": pandas.validate(frame, [rule]),
        "dask": dask_engine.validate(dd.from_pandas(frame, npartitions=2), [rule]),
        "duckdb": duckdb.validate(frame, [rule]),
        "polars": polars.validate(pl.from_pandas(frame, nan_to_null=False), [rule]),
    }
    rates = {}
    for engine, report in reports.items():
        result = report.results[0]
        assert result.status is not ValidationStatus.ERROR, (engine, result.message)
        rates[engine] = result.pass_rate
    return rates


@pytest.mark.parametrize("ordered", [False, True])
@pytest.mark.parametrize(
    ("check_type", "value", "expected"),
    [
        ("is_greater_than", "a", 3 / 4),
        ("is_less_than", "c", 3 / 4),
        ("is_greater_or_equal_than", "b", 3 / 4),
        ("is_less_or_equal_than", "b", 3 / 4),
        ("is_between", ["b", "c"], 3 / 4),
        ("is_equal", "a", 2 / 4),
    ],
)
def test_categorical_columns_compare_by_value(ordered, check_type, value, expected):
    # NULL rows pass (spec section A); categories compare like plain values.
    dtype = pd.CategoricalDtype(["a", "b", "c"], ordered=ordered)
    frame = pd.DataFrame({"c": pd.Series(["a", "c", "b", None], dtype=dtype)})
    rule = RuleDefinition(field="c", check_type=check_type, value=value)
    rates = _pass_rate_all_engines(frame, rule)
    assert rates == {e: pytest.approx(expected) for e in rates}


@pytest.mark.parametrize(
    ("series", "pattern", "expected"),
    [
        (pd.Series([10, None, 25, 7], dtype="Int64"), r"^\d{2}$", 3 / 4),
        (pd.Series([1.5, None, 25.0], dtype="Float64"), r"^\d+\.\d$", 1.0),
        (pd.Series([None, None], dtype="Float64"), r"^\d+$", 1.0),
    ],
)
def test_has_pattern_on_nullable_numeric_columns(series, pattern, expected):
    # Non-string columns match their text form (spec section E); NULL passes.
    frame = pd.DataFrame({"n": series})
    rule = RuleDefinition(field="n", check_type="has_pattern", value=pattern)
    rates = _pass_rate_all_engines(frame, rule)
    assert rates == {e: pytest.approx(expected) for e in rates}


# --- empty and all-NULL input (spec F: an empty table passes) -----------------

_EMPTY_FRAMES = {
    "empty": {"x": []},
    "all_null": {"x": [None, None]},
}
# (check_type, value) -> status on an empty frame / on an all-NULL frame
_EMPTY_RULES = [
    ("is_complete", None, ValidationStatus.PASS, ValidationStatus.FAIL),
    ("are_complete", None, ValidationStatus.PASS, ValidationStatus.FAIL),
    ("is_positive", None, ValidationStatus.PASS, ValidationStatus.PASS),
    # SUM over no values is 0 on every engine, not NULL
    ("has_sum", 0, ValidationStatus.PASS, ValidationStatus.PASS),
]


def _empty_rule(check_type, value):
    return RuleDefinition(field="x", check_type=check_type, value=value)


@pytest.mark.parametrize(
    ("check_type", "value", "on_empty", "on_all_null"), _EMPTY_RULES
)
@pytest.mark.parametrize("engine", ["pandas", "polars", "dask", "duckdb"])
def test_empty_and_all_null_input(engine, check_type, value, on_empty, on_all_null):
    pl = pytest.importorskip("polars")
    dd = pytest.importorskip("dask.dataframe")
    pytest.importorskip("duckdb")
    from sumeh.engines import dask as dask_engine
    from sumeh.engines import duckdb, pandas, polars

    for label, expected in (("empty", on_empty), ("all_null", on_all_null)):
        frame = pd.DataFrame(_EMPTY_FRAMES[label]).astype({"x": "float64"})
        rule = _empty_rule(check_type, value)
        if engine == "pandas":
            report = pandas.validate(frame, [rule])
        elif engine == "polars":
            report = polars.validate(pl.from_pandas(frame, nan_to_null=True), [rule])
        elif engine == "dask":
            report = dask_engine.validate(dd.from_pandas(frame, npartitions=1), [rule])
        else:
            report = duckdb.validate(frame, [rule])
        assert report.results[0].status is expected, (label, report.results[0])


@pytest.mark.parametrize(
    ("check_type", "value", "on_empty", "on_all_null"), _EMPTY_RULES
)
def test_empty_and_all_null_input_pyspark(
    spark, check_type, value, on_empty, on_all_null
):
    from sumeh.engines.pyspark import validate

    for rows, expected in (([], on_empty), ([(None,), (None,)], on_all_null)):
        sdf = spark.createDataFrame(rows, schema="x double")
        report = validate(sdf, [_empty_rule(check_type, value)])
        assert report.results[0].status is expected, report.results[0]
