"""
PySpark engine tests.

Requires Java + PySpark installed. Skipped automatically if not available.
Run with: pytest tests/engines/test_pyspark.py -v
"""

import pytest
from datetime import date, timedelta

pyspark = pytest.importorskip("pyspark", reason="pyspark not installed")

from pyspark.sql import SparkSession  # noqa: E402

from sumeh.core.clock import frozen_today  # noqa: E402
from sumeh.core.io import save_data  # noqa: E402
from sumeh.core.rules.rule_definition import RuleDefinition  # noqa: E402
from sumeh.core.services.profiler.profiler import DataProfiler  # noqa: E402
from sumeh.engines import pyspark as sumeh_pyspark  # noqa: E402
from sumeh.core.models.validation import ValidationStatus  # noqa: E402
from sumeh.engines.pyspark import validate  # noqa: E402

# ---------------------------------------------------------------------------
# Session fixture — one SparkSession for the whole module
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("sumeh-test-pyspark")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# DataFrame fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def df_basic(spark):
    return spark.createDataFrame(
        [
            (1, "alice", 30, "active", 1_500_000.0),
            (2, "bob", 25, "inactive", 500.0),
            (3, None, 40, "active", 2_000_000.0),
            (4, "diana", 17, "pending", 3_000_000_000.0),
            (5, "eve", 35, "active", 800_000.0),
        ],
        ["id", "name", "age", "status", "revenue"],
    )


@pytest.fixture
def df_unique(spark):
    return spark.createDataFrame(
        [(1, "a"), (2, "b"), (3, "a"), (4, "c")],
        ["id", "category"],
    )


@pytest.fixture
def df_dates(spark):
    today = date.today()
    yesterday = today - timedelta(days=1)
    past = date(2020, 1, 1)
    future = date(2099, 12, 31)
    monday = date(2025, 6, 2)  # Monday
    saturday = date(2025, 6, 7)  # Saturday

    rows = [
        (str(today),),
        (str(yesterday),),
        (str(past),),
        (str(future),),
        (str(monday),),
        (str(saturday),),
    ]
    return spark.createDataFrame(rows, ["dt"])


# ---------------------------------------------------------------------------
# Completeness
# ---------------------------------------------------------------------------


class TestCompleteness:
    def test_complete_column_passes(self, df_basic):
        rules = [RuleDefinition(field="id", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_incomplete_column_fails(self, df_basic):
        rules = [RuleDefinition(field="name", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.FAIL

    def test_multi_field_completeness(self, df_basic):
        rules = [
            RuleDefinition(
                field=["id", "name"], check_type="are_complete", threshold=1.0
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.FAIL

    def test_pass_rate_below_threshold_fails(self, df_basic):
        # name has 1/5 nulls = 0.8 completeness, threshold=1.0
        rules = [RuleDefinition(field="name", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        result = report.results[0]
        assert result.status == ValidationStatus.FAIL
        assert result.actual_value < 1.0


# ---------------------------------------------------------------------------
# Uniqueness
# ---------------------------------------------------------------------------


class TestUniqueness:
    def test_unique_column_passes(self, df_basic):
        rules = [RuleDefinition(field="id", check_type="is_unique", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_non_unique_column_fails(self, df_unique):
        rules = [
            RuleDefinition(field="category", check_type="is_unique", threshold=1.0)
        ]
        report = validate(df_unique, rules)
        assert report.results[0].status == ValidationStatus.FAIL

    def test_primary_key_alias(self, df_basic):
        rules = [RuleDefinition(field="id", check_type="is_primary_key", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_composite_key(self, df_unique):
        rules = [
            RuleDefinition(
                field=["id", "category"], check_type="are_unique", threshold=1.0
            )
        ]
        report = validate(df_unique, rules)
        assert report.results[0].status == ValidationStatus.PASS


# ---------------------------------------------------------------------------
# Comparison
# ---------------------------------------------------------------------------


class TestComparison:
    def test_is_positive_passes(self, df_basic):
        rules = [RuleDefinition(field="age", check_type="is_positive", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_is_greater_than_passes(self, df_basic):
        rules = [
            RuleDefinition(
                field="age", check_type="is_greater_than", value=0, threshold=1.0
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_is_greater_than_fails(self, df_basic):
        rules = [
            RuleDefinition(
                field="age", check_type="is_greater_than", value=18, threshold=1.0
            )
        ]
        report = validate(df_basic, rules)
        # age=17 fails
        assert report.results[0].status == ValidationStatus.FAIL

    def test_is_between_passes(self, df_basic):
        rules = [
            RuleDefinition(
                field="age", check_type="is_between", value=[0, 150], threshold=1.0
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_is_in_millions_partial(self, df_basic):
        rules = [
            RuleDefinition(field="revenue", check_type="is_in_millions", threshold=1.0)
        ]
        report = validate(df_basic, rules)
        # 500.0 and 800_000.0 fail
        assert report.results[0].status == ValidationStatus.FAIL

    def test_is_in_billions_passes(self, df_basic):
        rules = [
            RuleDefinition(field="revenue", check_type="is_in_billions", threshold=0.1)
        ]
        report = validate(df_basic, rules)
        # at least 1 row passes (3_000_000_000)
        assert report.results[0].actual_value > 0


# ---------------------------------------------------------------------------
# Membership
# ---------------------------------------------------------------------------


class TestMembership:
    def test_is_contained_in_passes(self, df_basic):
        rules = [
            RuleDefinition(
                field="status",
                check_type="is_contained_in",
                value=["active", "inactive", "pending"],
                threshold=1.0,
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_is_contained_in_fails(self, df_basic):
        rules = [
            RuleDefinition(
                field="status",
                check_type="is_contained_in",
                value=["active"],
                threshold=1.0,
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.FAIL

    def test_not_contained_in(self, df_basic):
        rules = [
            RuleDefinition(
                field="status",
                check_type="not_contained_in",
                value=["banned", "deleted"],
                threshold=1.0,
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS


# ---------------------------------------------------------------------------
# Pattern
# ---------------------------------------------------------------------------


class TestPattern:
    def test_has_pattern_passes(self, df_basic):
        rules = [
            RuleDefinition(
                field="name",
                check_type="has_pattern",
                value=r"^[a-z]+$",
                threshold=0.7,  # name has 1 null
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_is_legit_fails_on_nulls(self, df_basic):
        rules = [RuleDefinition(field="name", check_type="is_legit", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.FAIL


# ---------------------------------------------------------------------------
# Date
# ---------------------------------------------------------------------------


class TestDate:
    def test_is_past_date(self, df_dates):
        rules = [RuleDefinition(field="dt", check_type="is_past_date", threshold=0.4)]
        report = validate(df_dates, rules)
        # past (2020) and yesterday are in the past
        assert report.results[0].actual_value > 0

    def test_is_future_date(self, df_dates):
        rules = [RuleDefinition(field="dt", check_type="is_future_date", threshold=0.1)]
        report = validate(df_dates, rules)
        assert report.results[0].actual_value > 0

    def test_is_on_weekend(self, df_dates):
        rules = [RuleDefinition(field="dt", check_type="is_on_weekend", threshold=0.1)]
        report = validate(df_dates, rules)
        # saturday is in the dataset
        assert report.results[0].actual_value > 0

    def test_is_on_monday(self, df_dates):
        rules = [RuleDefinition(field="dt", check_type="is_on_monday", threshold=0.1)]
        report = validate(df_dates, rules)
        assert report.results[0].actual_value > 0


# ---------------------------------------------------------------------------
# Aggregations (table-level)
# ---------------------------------------------------------------------------


class TestAggregation:
    def test_has_mean_passes(self, df_basic):
        rules = [
            RuleDefinition(
                field="age",
                check_type="has_mean",
                value=29.4,
                tolerance=0.1,
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_has_min(self, df_basic):
        rules = [
            RuleDefinition(field="age", check_type="has_min", value=17, tolerance=0.0)
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_has_max(self, df_basic):
        rules = [
            RuleDefinition(field="age", check_type="has_max", value=40, tolerance=0.0)
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS

    def test_has_cardinality(self, df_basic):
        rules = [
            RuleDefinition(
                field="status", check_type="has_cardinality", value=3, tolerance=0.0
            )
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.PASS


# ---------------------------------------------------------------------------
# ValidationReport
# ---------------------------------------------------------------------------


class TestValidationReport:
    def test_returns_report(self, df_basic):
        rules = [RuleDefinition(field="id", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report is not None
        assert len(report.results) == 1
        assert report.engine == "pyspark"

    def test_pass_rate(self, df_basic):
        rules = [
            RuleDefinition(field="id", check_type="is_complete", threshold=1.0),
            RuleDefinition(field="name", check_type="is_complete", threshold=1.0),
        ]
        report = validate(df_basic, rules)
        assert 0.0 <= report.pass_rate <= 1.0

    def test_split_returns_two_dataframes(self, df_basic):
        rules = [RuleDefinition(field="name", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        good, bad = report.split()
        assert good is not None
        assert bad is not None

    def test_execution_time_set(self, df_basic):
        rules = [RuleDefinition(field="id", check_type="is_complete", threshold=1.0)]
        report = validate(df_basic, rules)
        assert report.execution_time_ms > 0

    def test_multiple_rules(self, df_basic):
        rules = [
            RuleDefinition(field="id", check_type="is_complete", threshold=1.0),
            RuleDefinition(field="id", check_type="is_unique", threshold=1.0),
            RuleDefinition(field="age", check_type="is_positive", threshold=1.0),
            RuleDefinition(
                field="status",
                check_type="is_contained_in",
                value=["active", "inactive", "pending"],
                threshold=1.0,
            ),
        ]
        report = validate(df_basic, rules)
        assert len(report.results) == 4

    def test_unknown_field_produces_error_result(self, df_basic):
        rules = [
            RuleDefinition(field="nonexistent", check_type="is_complete", threshold=1.0)
        ]
        report = validate(df_basic, rules)
        assert report.results[0].status == ValidationStatus.ERROR

    def test_table_level_not_in_split(self, df_basic):
        """Table-level rules don't affect row bifurcation."""
        rules = [
            RuleDefinition(
                field="age", check_type="has_mean", value=29.4, tolerance=0.1
            ),
        ]
        report = validate(df_basic, rules)
        assert len(report.results) == 1


# ---------------------------------------------------------------------------
# ANSI mode (the default on Spark 4, opt-in on Spark 3.5)
# ---------------------------------------------------------------------------


class TestAnsiMode:
    def test_unparseable_dates_fail_instead_of_raising(self, spark):
        df = spark.createDataFrame(
            [("2024-01-15",), ("2024-13-45",), ("not a date",), (None,)], ["d"]
        )
        previous = spark.conf.get("spark.sql.ansi.enabled")
        spark.conf.set("spark.sql.ansi.enabled", "true")
        try:
            rules = [
                RuleDefinition(field="d", check_type="is_past_date", threshold=1.0)
            ]
            report = validate(df, rules)
        finally:
            spark.conf.set("spark.sql.ansi.enabled", previous)
        assert report.results[0].status == ValidationStatus.FAIL


# ---------------------------------------------------------------------------
# Check types advertised in manifest.json
# ---------------------------------------------------------------------------

from advertised_cases import (  # noqa: E402
    CASES,
    DATA,
    FRAME,
    SPARK_SCHEMA,
    advertised,
    check_case,
    minimal_rule,
    rule_for,
)


@pytest.mark.parametrize("check_type,engine", advertised(["pyspark"]))
def test_advertised_pair_does_not_error(spark, check_type, engine):
    import pandas as pd

    sdf = spark.createDataFrame(pd.DataFrame(FRAME))
    report = validate(sdf, [minimal_rule(check_type)])
    (result,) = report.results
    assert result.status != ValidationStatus.ERROR, result.message


@pytest.mark.parametrize("name", list(CASES))
def test_advertised_cases_match_the_specification(spark, name):
    rows = list(zip(*DATA.values(), strict=True))
    sdf = spark.createDataFrame(rows, schema=SPARK_SCHEMA)
    report = validate(sdf, [rule_for(name)])
    check_case(report, report.split()[1], name)


def test_satisfies_and_entropy_in_one_pass_with_other_rules(spark):
    rows = list(zip(*DATA.values(), strict=True))
    sdf = spark.createDataFrame(rows, schema=SPARK_SCHEMA)
    rules = [
        RuleDefinition(field="x", check_type="is_complete"),
        RuleDefinition(field="x", check_type="satisfies", value="x > 0"),
        RuleDefinition(field="s", check_type="is_unique"),
        RuleDefinition(field="s", check_type="has_entropy", value=1.0),
        RuleDefinition(field="*", check_type="validate_schema", value={"id": "integer"}),
    ]
    statuses = [r.status for r in validate(sdf, rules).results]
    assert statuses == [
        ValidationStatus.FAIL,
        ValidationStatus.FAIL,
        ValidationStatus.FAIL,
        ValidationStatus.FAIL,
        ValidationStatus.PASS,
    ]


def test_schema_type_strings_roundtrip(spark):
    from sumeh.core.services.schema import SchemaDef, extract_schema, validate

    df = spark.createDataFrame(
        [],
        "dec decimal(10,2), arr array<int>, st struct<a:int>, mp map<string,int>, "
        "ts timestamp_ntz, items array<struct<a:int,b:decimal(10,2)>>",
    )
    extracted = extract_schema(df)

    assert {name: meta["type"] for name, meta in extracted.items()} == {
        "dec": "float",
        "arr": "array",
        "st": "complex",
        "mp": "complex",
        "ts": "datetime",
        "items": "array",
    }
    report = validate(df, SchemaDef.from_dict(extracted, strict=True))
    assert report.passed, report.to_dict()
# ---------------------------------------------------------------------------
# Column names are exact: dots, commas, spaces and backticks
# ---------------------------------------------------------------------------

_NAMED_SCHEMA = "n int, m int, s string, d string, f string, t date"
_NAMED_ROWS = [
    (1, 1, "a", "2025-06-02", "02/06/2025", date(2025, 6, 2)),
    (1, 2, "a", "2025-06-07", "07/06/2025", date(2025, 6, 7)),
    (-5, -5, " ", "nope", "nope", None),
    (None, 3, None, None, None, date(2020, 1, 1)),
]
_NAMED_COLUMNS = ["n", "m", "s", "d", "f", "t"]
_DATE_CHECKS = (
    ["is_today", "is_yesterday", "is_past_date", "is_future_date"]
    + [f"is_t_minus_{i}" for i in (1, 2, 3)]
    + ["is_on_weekday", "is_on_weekend"]
    + [
        f"is_on_{day}day"
        for day in ("mon", "tues", "wednes", "thurs", "fri", "satur", "sun")
    ]
)


def _rules_on_every_check_type(name):
    """One or more rules per check type; ``name`` maps a plain column name."""

    def rule(check_type, column, value=None):
        field = [name(c) for c in column] if isinstance(column, list) else name(column)
        return RuleDefinition(field=field, check_type=check_type, value=value)

    rules = [
        rule("is_complete", "n"),
        rule("are_complete", ["n", "s"]),
        rule("is_unique", "n"),
        rule("are_unique", ["n", "s"]),
        rule("is_primary_key", "n"),
        rule("is_composite_key", ["n", "s"]),
        rule("is_equal", "n", 1),
        rule("is_equal_than", "n", name("m")),
        rule("is_between", "n", [0, 10]),
        rule("is_greater_than", "n", 0),
        rule("is_less_than", "n", 1),
        rule("is_greater_or_equal_than", "n", 1),
        rule("is_less_or_equal_than", "n", 0),
        rule("is_positive", "n"),
        rule("is_negative", "n"),
        rule("is_in_millions", "n"),
        rule("is_in_billions", "n"),
        rule("is_contained_in", "s", ["a"]),
        rule("not_contained_in", "s", ["a"]),
        rule("is_in", "s", ["a"]),
        rule("not_in", "s", ["a"]),
        rule("has_pattern", "s", "^a$"),
        rule("is_legit", "s"),
        rule("validate_date_format", "d", "%Y-%m-%d"),
        rule("validate_date_format", "f", "%d/%m/%Y"),
        rule("is_date_between", "d", ["2025-01-01", "2025-06-03"]),
        rule("is_date_after", "d", "2025-06-03"),
        rule("is_date_before", "t", "2025-06-03"),
        *[rule(check, c) for check in _DATE_CHECKS for c in ("d", "t")],
        *[
            rule(f"has_{metric}", "n", 1)
            for metric in ("min", "max", "sum", "mean", "std", "cardinality", "entropy")
        ],
        RuleDefinition(
            field="*",
            check_type="validate_schema",
            value={name("n"): "integer", name("s"): "string"},
        ),
    ]
    return rules


def _outcomes(report):
    return [
        (r.check_type, r.status, r.actual_value, r.pass_rate) for r in report.results
    ]


def test_column_name_cases_cover_every_check_type():
    from sumeh.engines.pyspark.registry import list_implemented

    used = {r.check_type for r in _rules_on_every_check_type(str)}
    # satisfies takes SQL, not a column name
    assert used == set(list_implemented()) - {"satisfies"}


@pytest.mark.parametrize(
    "pattern",
    ["{}.v", "a.{}", "{},v", "{} id", "{} ", "{}`v", "`{}`", "{}.`v", "``{}."],
)
def test_every_check_type_on_odd_column_names(spark, pattern):
    plain = spark.createDataFrame(_NAMED_ROWS, _NAMED_SCHEMA)
    odd = plain.toDF(*[pattern.format(c) for c in _NAMED_COLUMNS])

    with frozen_today(date(2025, 6, 7)):
        expected = validate(plain, _rules_on_every_check_type(str))
        actual = validate(odd, _rules_on_every_check_type(pattern.format))
        assert not expected.errors
        assert [r.message for r in actual.errors] == []
        assert _outcomes(actual) == _outcomes(expected)

        # per-row errors and bifurcation flag the same rows
        good, bad = actual.split()
        expected_good, expected_bad = expected.split()
        assert good.columns == odd.columns
        assert sorted(map(tuple, good.collect()), key=repr) == sorted(
            map(tuple, expected_good.collect()), key=repr
        )
        errors = [[e.check_type for e in row["_dq_errors"]] for row in bad.collect()]
        expected_errors = [
            [e.check_type for e in row["_dq_errors"]] for row in expected_bad.collect()
        ]
        assert sorted(errors) == sorted(expected_errors)


def test_split_by_an_error_column_with_a_dot(spark):
    from sumeh.engines.pyspark.dataframe import ValidatedSparkDataFrame

    sdf = spark.createDataFrame([(1, ["x"]), (2, [])], ["id", "my.errors"])
    good, bad = ValidatedSparkDataFrame(sdf).split_by_errors("my.errors")
    assert [r["id"] for r in good.collect()] == [2]
    assert [r["id"] for r in bad.collect()] == [1]


def test_profiler_on_column_names_with_dots(spark):
    sdf = spark.createDataFrame([(1, "x"), (3, None)], "`a.b` int, `c``d` string")
    profiles = DataProfiler.profile(sdf, sumeh_pyspark)["column_profiles"]
    assert profiles["a.b"]["mean"] == 2.0
    assert profiles["a.b"]["distinct_count"] == 2
    assert profiles["c`d"]["null_count"] == 1


def test_save_csv_with_an_array_column_named_with_a_dot(spark, tmp_path):
    sdf = spark.createDataFrame([(["x"],)], "`a.b` array<string>")
    save_data(sdf, tmp_path / "out.csv", engine="pyspark")
    saved = spark.read.option("header", True).csv(str(tmp_path / "out.csv"))
    assert saved.columns == ["a.b"]
    assert saved.collect()[0][0] == '["x"]'


@pytest.mark.parametrize(
    "check_type,field,expected",
    [
        ("is_complete", "n", "1 null value(s) found"),
        ("are_complete", ["n", "s"], "1 row(s) incomplete"),
        ("is_unique", "n", "2 duplicate value(s) found"),
        ("is_primary_key", "n", "3 duplicate value(s) found"),
        ("is_positive", "n", "1 row(s) failed validation"),
    ],
)
def test_failure_message_reports_the_count(spark, check_type, field, expected):
    sdf = spark.createDataFrame(_NAMED_ROWS, _NAMED_SCHEMA)
    report = validate(sdf, [RuleDefinition(field=field, check_type=check_type)])
    assert report.results[0].message == expected


def test_baseline_provider(spark):
    yesterday = spark.createDataFrame([(1.0,), (2.0,), (3.0,), (4.0,)], ["price"])
    today = spark.createDataFrame([(10.0,), (20.0,), (30.0,), (40.0,)], ["price"])
    rules = [
        RuleDefinition(field="price", check_type=check)
        for check in (
            "has_min",
            "has_max",
            "has_sum",
            "has_mean",
            "has_std",
            "has_cardinality",
            "has_entropy",
        )
    ]

    first = validate(yesterday, rules, baseline_provider=lambda rule: None)
    assert {r.status for r in first.results} == {ValidationStatus.ERROR}
    assert all(r.message.startswith("No baseline value") for r in first.results)
    assert first.results[3].actual_value == pytest.approx(2.5)

    same = validate(yesterday, rules, baseline_provider=first)
    assert same.ok, [r.message for r in same.results]
    assert {r.metadata["expected_source"] for r in same.results} == {"baseline"}

    mean = validate(today, rules, baseline_provider=same).results[3]
    assert mean.status == ValidationStatus.FAIL
    assert mean.expected_value == pytest.approx(2.5)
    assert mean.message.endswith("(expected value from baseline)")
    assert all(rule.value is None for rule in rules)

    with pytest.raises(TypeError, match="baseline_provider must be"):
        validate(today, rules, baseline_provider=1.0)
