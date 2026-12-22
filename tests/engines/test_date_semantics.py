"""
Cross-engine conformance for the date rules (spec G1-G6, docs/sumeh/core/rules.md).

"Today" is frozen to 2024-06-15 (a Saturday) and the expected numbers are fixed
by the maintainer's specification; they are NOT derived from any engine.
"""

import datetime as dt

import pandas as pd
import pytest

from sumeh.core.clock import frozen_today, set_today, today
from sumeh.core.logic.dates import parse_iso_date
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

TODAY = dt.date(2024, 6, 15)
N = 7
IDS = [1, 2, 3, 4, 5, 6, 7]
STRINGS = [
    "2024-01-01",
    "2024-06-15",
    None,
    "garbage",
    "2099-01-01",
    "2024-06-14",
    "2024-06-15T23:30:00",
]
# Same instants as real values; the garbage row is a second NULL (typed
# columns cannot hold garbage).
TYPED = [
    dt.datetime(2024, 1, 1),
    dt.datetime(2024, 6, 15),
    None,
    None,
    dt.datetime(2099, 1, 1),
    dt.datetime(2024, 6, 14),
    dt.datetime(2024, 6, 15, 23, 30),
]

# name -> (check_type, value, failing ids for the string column)
CASES = {
    "is_today": ("is_today", None, {1, 4, 5, 6}),
    "is_yesterday": ("is_yesterday", None, {1, 2, 4, 5, 7}),
    "is_t_minus_1": ("is_t_minus_1", None, {1, 2, 4, 5, 7}),
    "is_past_date": ("is_past_date", None, {2, 4, 5, 7}),
    "is_future_date": ("is_future_date", None, {1, 2, 4, 6, 7}),
    "is_date_after": ("is_date_after", "2024-03-01", {1, 4}),
    "is_date_before": ("is_date_before", "2024-06-15", {2, 4, 5, 7}),
    "is_date_between": ("is_date_between", ["2024-01-01", "2024-06-14"], {2, 4, 5, 7}),
    "is_on_weekday": ("is_on_weekday", None, {2, 4, 7}),
    "is_on_weekend": ("is_on_weekend", None, {1, 4, 5, 6}),
    "is_on_saturday": ("is_on_saturday", None, {1, 4, 5, 6}),
    "is_on_monday": ("is_on_monday", None, {2, 4, 5, 6, 7}),
}
ENGINES = ["pandas", "polars", "dask", "duckdb", "ray"]
KINDS = ["string", "naive", "utc", "date"]


@pytest.fixture(autouse=True)
def _frozen_today():
    with frozen_today(TODAY):
        yield


def _rule(name):
    check, value, _ = CASES[name]
    return RuleDefinition(
        id=name, field="d", check_type=check, value=value, threshold=1.0
    )


def _expected_failing(name, kind):
    failing = set(CASES[name][2])
    # Typed columns have no garbage row: id 4 is NULL and passes.
    return failing - {4} if kind != "string" else failing


def _pandas_frame(kind):
    if kind == "string":
        col = pd.Series(STRINGS, dtype="object")
    elif kind == "naive":
        col = pd.Series(pd.to_datetime(TYPED))
    elif kind == "utc":
        col = pd.Series(pd.to_datetime(TYPED, utc=True))
    else:
        col = pd.Series([v.date() if v else None for v in TYPED], dtype="object")
    return pd.DataFrame({"id": IDS, "d": col})


def _failing_ids(bad, rule_id):
    if hasattr(bad, "toPandas"):
        # Only the id and error columns: pyspark 3.5 cannot convert timestamp
        # columns to pandas 2.3.
        bad = bad.select("id", "_dq_errors").toPandas()
    elif hasattr(bad, "to_pandas"):
        bad = bad.to_pandas()
    return {
        int(row["id"])
        for _, row in bad.iterrows()
        if any(e["rule_id"] == rule_id for e in row["_dq_errors"])
    }


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("sumeh-dates")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


class _MockDataset:
    def __init__(self, df):
        self._df = df

    def map_batches(self, fn, batch_format="pandas"):
        return _MockDataset(fn(self._df))

    def sum(self, col):
        return float(self._df[col].sum())

    def count(self):
        return len(self._df)


def _run(engine, kind, rule, spark):
    """Return (report, bad frame or None)."""
    pdf = _pandas_frame(kind)
    if engine == "pandas":
        from sumeh.engines.pandas import validate

        report = validate(pdf, [rule])
        return report, report.split()[1]
    if engine == "polars":
        pl = pytest.importorskip("polars")
        from sumeh.engines.polars import validate

        if kind == "string":
            col = pl.Series("d", STRINGS, dtype=pl.Utf8)
        elif kind == "date":
            col = pl.Series(
                "d", [v.date() if v else None for v in TYPED], dtype=pl.Date
            )
        else:
            tz = "UTC" if kind == "utc" else None
            col = pl.Series("d", TYPED, dtype=pl.Datetime("us")).dt.replace_time_zone(
                tz
            )
        df = pl.DataFrame({"id": IDS}).with_columns(col)
        report = validate(df, [rule])
        return report, report.split()[1]
    if engine == "duckdb":
        pytest.importorskip("duckdb")
        from sumeh.engines.duckdb.engine import validate

        report = validate(pdf, [rule], bifurcate=True)
        return report, report.split()[1]
    if engine == "dask":
        dd = pytest.importorskip("dask.dataframe")
        from sumeh.engines.dask import validate

        return validate(dd.from_pandas(pdf, npartitions=2), [rule]), None
    if engine == "ray":
        from sumeh.engines.ray import validate

        return validate(_MockDataset(pdf), [rule]), None
    from sumeh.engines.pyspark import validate

    if kind == "string":
        rows = list(zip(IDS, STRINGS, strict=True))
        schema = "id long, d string"
    elif kind == "date":
        rows = [(i, v.date() if v else None) for i, v in zip(IDS, TYPED, strict=True)]
        schema = "id long, d date"
    else:
        tz = dt.timezone.utc if kind == "utc" else None
        rows = [
            (i, v.replace(tzinfo=tz) if v else None)
            for i, v in zip(IDS, TYPED, strict=True)
        ]
        schema = "id long, d timestamp" if kind == "utc" else "id long, d timestamp_ntz"
    sdf = spark.createDataFrame(rows, schema=schema)
    report = validate(sdf, [rule])
    return report, report.split()[1]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("name", list(CASES))
def test_date_conformance(engine, kind, name):
    _check_conformance(engine, kind, name, None)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("name", list(CASES))
def test_date_conformance_pyspark(kind, name, spark):
    _check_conformance("pyspark", kind, name, spark)


def _check_conformance(engine, kind, name, spark):
    report, bad = _run(engine, kind, _rule(name), spark)
    failing = _expected_failing(name, kind)
    (result,) = report.results
    assert result.status != ValidationStatus.ERROR, result.message
    rate = (N - len(failing)) / N
    assert result.pass_rate == pytest.approx(rate)
    expected = ValidationStatus.PASS if rate >= 1.0 else ValidationStatus.FAIL
    assert result.status == expected
    if bad is not None and failing:
        assert _failing_ids(bad, name) == failing


def test_is_today_passes_late_utc_value_by_wall_clock_date():
    """G3: 23:30 UTC is still the 15th; no conversion to local time."""
    from sumeh.engines.pandas import validate

    df = pd.DataFrame({"d": pd.to_datetime(["2024-06-15 23:30:00+00:00"], utc=True)})
    rule = RuleDefinition(id="t", field="d", check_type="is_today", threshold=1.0)
    assert validate(df, [rule]).results[0].pass_rate == 1.0


def test_wall_clock_date_of_offset_values_is_kept():
    """G3: the date in the value's own timezone, not in UTC."""
    from sumeh.engines.pandas import validate

    df = pd.DataFrame({"d": ["2024-06-15T23:30:00-03:00", "2024-06-15T00:30:00+05:00"]})
    rule = RuleDefinition(id="t", field="d", check_type="is_today", threshold=1.0)
    assert validate(df, [rule]).results[0].pass_rate == 1.0


BAD_RULE_VALUES = [
    ("is_date_after", "not a date"),
    ("is_date_before", "2024-13-45"),
    ("is_date_between", ["2024-01-01"]),
    ("is_date_between", ["2024-01-01", "nope"]),
]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("check,value", BAD_RULE_VALUES)
def test_invalid_rule_value_is_an_error(engine, check, value):
    _check_invalid_rule_value(engine, check, value, None)


@pytest.mark.parametrize("check,value", BAD_RULE_VALUES)
def test_invalid_rule_value_is_an_error_pyspark(check, value, spark):
    _check_invalid_rule_value("pyspark", check, value, spark)


def _check_invalid_rule_value(engine, check, value, spark):
    rule = RuleDefinition(
        id="r", field="d", check_type=check, value=value, threshold=1.0
    )
    report, _ = _run(engine, "string", rule, spark)
    (result,) = report.results
    assert result.status == ValidationStatus.ERROR
    assert "date" in result.message.lower() or "between" in result.message.lower()


# ---------------------------------------------------------------------------
# Clock and parser
# ---------------------------------------------------------------------------


def test_clock_default_and_freezing():
    set_today(None)
    assert today() == dt.date.today()
    with frozen_today("2020-02-29"):
        assert today() == dt.date(2020, 2, 29)
        with frozen_today(dt.date(2021, 1, 1)):
            assert today() == dt.date(2021, 1, 1)
        assert today() == dt.date(2020, 2, 29)
    assert today() == dt.date.today()


@pytest.mark.parametrize(
    "value,expected",
    [
        ("2024-06-15", dt.date(2024, 6, 15)),
        ("2024-06-15T23:30:00", dt.date(2024, 6, 15)),
        ("2024-06-15 23:30:00.123456", dt.date(2024, 6, 15)),
        ("2024-06-15T23:30:00Z", dt.date(2024, 6, 15)),
        ("2024-06-15T23:30:00-03:00", dt.date(2024, 6, 15)),
        ("2024-06-15T23:30:00+0530", dt.date(2024, 6, 15)),
        (dt.date(2024, 6, 15), dt.date(2024, 6, 15)),
        (
            dt.datetime(
                2024, 6, 15, 23, 30, tzinfo=dt.timezone(dt.timedelta(hours=-3))
            ),
            dt.date(2024, 6, 15),
        ),
    ],
)
def test_parse_iso_date_accepts(value, expected):
    assert parse_iso_date(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "garbage",
        "2024-13-01",
        "2024-02-30",
        "15/06/2024",
        "2024-6-5",
        "",
        20240615,
        None,
    ],
)
def test_parse_iso_date_rejects(value):
    with pytest.raises(ValueError, match="Invalid date"):
        parse_iso_date(value)


# --- dates outside the datetime64[ns] range, date32 columns (#70) ---------------

WIDE_STRINGS = ["9999-12-31", "0001-01-01", "1600-01-01", "2024-06-14", None]
WIDE_DATES = [dt.date.fromisoformat(v) if v else None for v in WIDE_STRINGS]
WIDE_KINDS = ["string", "date_object", "datetime_object", "date32"]
WIDE_CASES = {
    "is_past_date": ("is_past_date", None),
    "is_future_date": ("is_future_date", None),
    "is_date_after": ("is_date_after", "1600-06-01"),
    "is_date_before": ("is_date_before", "1600-06-01"),
    "is_date_between": ("is_date_between", ["0500-01-01", "2000-01-01"]),
    "is_on_weekday": ("is_on_weekday", None),
    "is_on_saturday": ("is_on_saturday", None),
    "validate_date_format": ("validate_date_format", "%Y-%m-%d"),
}


def _wide_column(kind):
    if kind == "string":
        return pd.Series(WIDE_STRINGS, dtype="object")
    if kind == "date_object":
        return pd.Series(WIDE_DATES, dtype="object")
    if kind == "datetime_object":
        return pd.Series(
            [
                dt.datetime(v.year, v.month, v.day, 13) if v else None
                for v in WIDE_DATES
            ],
            dtype="object",
        )
    pytest.importorskip("pyarrow")
    return pd.Series(WIDE_DATES, dtype="date32[pyarrow]")


def _wide_pass_rate(engine, pdf, rule):
    if engine == "pandas":
        from sumeh.engines.pandas import validate

        report = validate(pdf, [rule])
    elif engine == "dask":
        dd = pytest.importorskip("dask.dataframe")
        from sumeh.engines.dask import validate

        report = validate(dd.from_pandas(pdf, npartitions=2), [rule])
    elif engine == "ray":
        from sumeh.engines.ray import validate

        report = validate(_MockDataset(pdf), [rule])
    elif engine == "polars":
        pl = pytest.importorskip("polars")
        from sumeh.engines.polars import validate

        report = validate(pl.from_pandas(pdf), [rule])
    else:
        pytest.importorskip("duckdb")
        from sumeh.engines.duckdb.engine import validate

        report = validate(pdf, [rule], bifurcate=True)
    result = report.results[0]
    assert result.status != ValidationStatus.ERROR, result.message
    return result.pass_rate


@pytest.mark.parametrize("kind", WIDE_KINDS)
@pytest.mark.parametrize("name", list(WIDE_CASES))
def test_dates_outside_nanosecond_range_match_polars_and_duckdb(name, kind):
    check, value = WIDE_CASES[name]
    rule = RuleDefinition(
        id=name, field="d", check_type=check, value=value, threshold=1.0
    )
    pdf = pd.DataFrame({"d": _wide_column(kind)})
    reference = _wide_pass_rate("polars", pdf, rule)
    assert reference == _wide_pass_rate("duckdb", pdf, rule)
    engines = (
        ("pandas", "dask")
        if check == "validate_date_format"
        else ("pandas", "dask", "ray")
    )
    for engine in engines:  # ray does not advertise validate_date_format
        assert _wide_pass_rate(engine, pdf, rule) == reference, engine


@pytest.mark.parametrize("engine", ["pandas", "dask", "ray"])
def test_dates_outside_nanosecond_range_expected_rates(engine):
    pdf = pd.DataFrame({"d": _wide_column("string")})
    future = RuleDefinition(
        id="f", field="d", check_type="is_future_date", threshold=1.0
    )
    past = RuleDefinition(id="p", field="d", check_type="is_past_date", threshold=1.0)
    # 5 rows, one NULL (passes): only 9999-12-31 is in the future.
    assert _wide_pass_rate(engine, pdf, future) == 0.4
    assert _wide_pass_rate(engine, pdf, past) == 0.8


@pytest.mark.parametrize("engine", ["pandas", "dask", "ray"])
def test_date32_and_arrow_timestamp_columns_do_not_error(engine):
    pa = pytest.importorskip("pyarrow")
    stamp = pd.Series(
        [dt.datetime(2024, 1, 1, 22), None, dt.datetime(2099, 1, 1)],
        dtype=pd.ArrowDtype(pa.timestamp("us", "UTC")),
    )
    rule = RuleDefinition(id="p", field="d", check_type="is_past_date", threshold=1.0)
    assert _wide_pass_rate(engine, pd.DataFrame({"d": stamp}), rule) == pytest.approx(
        2 / 3
    )


# --- year 0000 and the ISO format of validate_date_format (#69, #70) ------------


def _text_pass_rate(engine, values, rule, spark):
    pdf = pd.DataFrame({"d": pd.Series(values, dtype="object")})
    if engine != "pyspark":
        return _wide_pass_rate(engine, pdf, rule)
    from sumeh.engines.pyspark import validate

    sdf = spark.createDataFrame([(v,) for v in values], schema="d string")
    result = validate(sdf, [rule]).results[0]
    assert result.status != ValidationStatus.ERROR, result.message
    return result.pass_rate


YEAR_ZERO = [
    "0000-01-01",
    "0000-12-31 10:00:00",
    "0001-01-01",
    "2024-06-14",
    None,
]
YEAR_ZERO_CASES = {
    "validate_date_format": ("validate_date_format", "%Y-%m-%d"),
    "validate_date_format_default": ("validate_date_format", None),
    "is_past_date": ("is_past_date", None),
    "is_date_after": ("is_date_after", "1000-01-01"),
    "is_date_before": ("is_date_before", "2999-01-01"),
    "is_date_between": ("is_date_between", ["1000-01-01", "2999-01-01"]),
    "is_on_weekday": ("is_on_weekday", None),
}


@pytest.mark.parametrize("name", list(YEAR_ZERO_CASES))
@pytest.mark.parametrize("engine", ENGINES + ["pyspark"])
def test_year_zero_is_not_a_valid_date(engine, name, spark):
    check, value = YEAR_ZERO_CASES[name]
    if engine == "ray" and check == "validate_date_format":
        pytest.skip("ray does not advertise validate_date_format")
    rule = RuleDefinition(
        id=name, field="d", check_type=check, value=value, threshold=1.0
    )
    rate = _text_pass_rate(engine, YEAR_ZERO, rule, spark)
    # 2 of the 5 rows have year 0000 and fail; the NULL passes. The bound of
    # is_date_after / is_date_between (1000-01-01) also fails 0001-01-01.
    # (pyspark cannot build a literal for a year below 1000, so the bounds
    # stay above it.) is_on_weekday: 0001-01-01 is a Monday, 2024-06-14 a Friday.
    expected = {"is_date_after": 0.4, "is_date_between": 0.4}.get(name, 0.6)
    assert rate == pytest.approx(expected)


# value -> does the row pass the ISO format? One row per run: a mix of values
# could hide two opposite mistakes behind the same pass rate.
ISO_FORMAT_VALUES = {
    "2024-01-01": True,
    "2024-1-1": False,  # single-digit month and day
    "2026/01/15": False,  # slashes
    "2024-01-01T25:00:00": True,  # time parts are not checked
    "2024-01-01 23:59:60": True,  # time parts are not checked
    "2024-02-30": False,  # impossible date
    "2023-02-29": False,  # not a leap year
    "2024-02-29T10:00:00Z": True,  # time and offset after the date
    "  2024-03-04  ": True,  # surrounding blanks are trimmed
    "12/17/1980": False,
    "0000-02-29": False,  # year 0000 does not exist
}


@pytest.mark.parametrize("value", ["%Y-%m-%d", None])
@pytest.mark.parametrize("text", list(ISO_FORMAT_VALUES))
@pytest.mark.parametrize("engine", ["pandas", "dask", "polars", "duckdb", "pyspark"])
def test_validate_date_format_iso_is_the_same_on_every_engine(
    engine, text, value, spark
):
    rule = RuleDefinition(
        id="v", field="d", check_type="validate_date_format", value=value, threshold=1.0
    )
    rate = _text_pass_rate(engine, [text, None], rule, spark)
    assert rate == (1.0 if ISO_FORMAT_VALUES[text] else 0.5)
