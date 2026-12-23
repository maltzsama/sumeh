"""
Bifurcation (report.split() / report.df with _dq_errors) for DuckDB and
PySpark, plus a cross-engine comparison with pandas and polars.

Invariants checked per engine:
  * for every FAIL row-level rule, the number of rows whose _dq_errors holds
    that rule's id equals the rule's fail count in the report;
  * good + bad == total rows (NULL rows included).
"""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.duckdb.engine import validate as duckdb_validate
from sumeh.engines.pandas import validate as pandas_validate

ROWS = [
    {"id": 1, "x": 1, "name": "alpha", "cat": "a"},
    {"id": 2, "x": -5, "name": "beta", "cat": "b"},
    {"id": 3, "x": None, "name": None, "cat": "b"},
    {"id": 4, "x": 10, "name": "apple", "cat": "c"},
    {"id": 5, "x": 3, "name": "", "cat": "d"},
    {"id": 6, "x": None, "name": "zed", "cat": "e"},
]

# NULL-free data: NULL semantics differ across engines until they are aligned
CLEAN_ROWS = [
    {"id": 1, "x": 1, "name": "alpha", "cat": "a"},
    {"id": 2, "x": -5, "name": "beta", "cat": "b"},
    {"id": 3, "x": 7, "name": "bravo", "cat": "b"},
    {"id": 4, "x": 10, "name": "apple", "cat": "c"},
    {"id": 5, "x": 3, "name": "avocado", "cat": "d"},
]


@pytest.mark.parametrize("engine", ["pandas", "duckdb"])
def test_split_empty_batch(engine):
    frame = pd.DataFrame({"x": pd.Series([], dtype=float)})
    rules = [RuleDefinition(field="x", check_type="is_complete")]
    if engine == "duckdb":
        report = duckdb_validate(frame, rules, bifurcate=True)
    else:
        report = pandas_validate(frame, rules)

    good, bad = report.split()

    assert good.empty
    assert bad.empty
    assert list(good.columns) == ["x"]
    assert list(bad.columns) == ["x", "_dq_errors"]


def _rules():
    return [
        RuleDefinition(field="x", check_type="is_positive"),
        RuleDefinition(field="x", check_type="is_between", value=[0, 5]),
        RuleDefinition(field="x", check_type="is_greater_than", value=0),
        RuleDefinition(field="name", check_type="is_in", value=["alpha", "beta"]),
        RuleDefinition(field="name", check_type="has_pattern", value="^a"),
        RuleDefinition(field="name", check_type="is_legit"),
        RuleDefinition(field="x", check_type="is_complete"),
        RuleDefinition(field="cat", check_type="is_unique"),
        RuleDefinition(field="x", check_type="has_max", value=1000.0),
    ]


def _error_counts(df) -> dict:
    counts: dict = {}
    for errors in df["_dq_errors"]:
        for err in errors:
            counts[err["rule_id"]] = counts.get(err["rule_id"], 0) + 1
    return counts


def _fail_count(result, total) -> int:
    return round(total * (1.0 - result.pass_rate))


def _assert_invariants(report, good, bad, validated, total, *, skip_ids=()):
    assert len(good) + len(bad) == total
    assert "_dq_errors" not in good.columns
    assert "_dq_errors" in bad.columns
    assert len(validated) == total

    counts = _error_counts(validated)
    assert counts, "expected at least one flagged rule"
    failing = [
        r
        for r in report.results
        if r.status == ValidationStatus.FAIL and r.level.value == "ROW"
    ]
    assert failing
    for result in failing:
        if result.rule_id in skip_ids:
            continue
        assert counts.get(result.rule_id, 0) == _fail_count(result, total), result
    # rows with at least one error are exactly the bad rows
    flagged_rows = sum(1 for errs in validated["_dq_errors"] if len(errs) > 0)
    assert flagged_rows == len(bad)


# ---------------------------------------------------------------------------
# DuckDB
# ---------------------------------------------------------------------------


class TestDuckDBBifurcation:
    def test_issue_reproduction(self):
        df = pd.DataFrame({"x": [1, -5, None, 10]})
        rules = [RuleDefinition(field="x", check_type="is_positive")]
        report = duckdb_validate(df, rules, bifurcate=True)
        good, bad = report.split()
        assert report.results[0].status == ValidationStatus.FAIL
        assert list(good["x"].dropna()) == [1, 10]  # NULL passes (ignored)
        assert list(bad["x"]) == [-5]
        assert len(good) + len(bad) == 4

    def test_invariants_with_nulls(self):
        df = pd.DataFrame(ROWS)
        rules = _rules()
        report = duckdb_validate(df, rules, bifurcate=True)
        good, bad = report.split()
        unique_id = next(
            r.rule_id for r in report.results if r.check_type == "is_unique"
        )
        _assert_invariants(report, good, bad, report.df, len(df), skip_ids=(unique_id,))

    def test_uniqueness_flags_every_duplicate_row(self):
        df = pd.DataFrame(ROWS)
        rule = RuleDefinition(field="cat", check_type="is_unique")
        report = duckdb_validate(df, [rule], bifurcate=True)
        assert report.results[0].status == ValidationStatus.FAIL
        _, bad = report.split()
        assert sorted(bad["id"]) == [2, 3]  # both rows sharing cat == "b"

    def test_composite_key(self):
        df = pd.DataFrame({"id": [1, 2, 3], "a": [1, 1, 2], "b": ["x", "x", "x"]})
        rule = RuleDefinition(field=["a", "b"], check_type="is_composite_key")
        report = duckdb_validate(df, [rule], bifurcate=True)
        good, bad = report.split()
        assert sorted(bad["id"]) == [1, 2]
        assert list(good["id"]) == [3]

    def test_error_struct_fields(self):
        df = pd.DataFrame({"x": [-1, 1]})
        rule = RuleDefinition(field="x", check_type="is_positive")
        report = duckdb_validate(df, [rule], bifurcate=True)
        _, bad = report.split()
        (err,) = bad["_dq_errors"].iloc[0]
        assert set(err) == {
            "rule_id",
            "check_type",
            "field",
            "category",
            "expected",
            "actual",
            "message",
            "timestamp",
        }
        assert err["rule_id"] == rule.id
        assert err["check_type"] == "is_positive"

    def test_no_failures_means_empty_bad(self):
        df = pd.DataFrame({"x": [1, 2, 3]})
        report = duckdb_validate(
            df, [RuleDefinition(field="x", check_type="is_positive")], bifurcate=True
        )
        good, bad = report.split()
        assert len(good) == 3
        assert len(bad) == 0
        assert list(report.df["_dq_errors"]) == [[], [], []]

    def test_passing_rule_does_not_flag_rows(self):
        df = pd.DataFrame({"x": [1, -2, 3]})
        rules = [
            RuleDefinition(field="x", check_type="is_positive"),
            RuleDefinition(field="x", check_type="is_less_than", value=100),
        ]
        report = duckdb_validate(df, rules, bifurcate=True)
        assert {e["check_type"] for errs in report.df["_dq_errors"] for e in errs} == {
            "is_positive"
        }

    def test_df_and_wrapper_consistent(self):
        df = pd.DataFrame(ROWS)
        report = duckdb_validate(df, _rules(), bifurcate=True)
        native = report.df
        assert isinstance(native, pd.DataFrame)
        assert len(native) == len(df)
        assert len(report.df_validated) == len(df)
        assert report.df_validated.shape[0] == len(df)

    def test_quote_in_rule_value_does_not_break_error_struct(self):
        df = pd.DataFrame({"name": ["it's", "x"]})
        rule = RuleDefinition(field="name", check_type="is_in", value=["it's"])
        report = duckdb_validate(df, [rule], bifurcate=True)
        good, bad = report.split()
        assert list(bad["name"]) == ["x"]

    def test_bifurcate_off_has_no_validated_df(self):
        df = pd.DataFrame({"x": [1]})
        report = duckdb_validate(
            df, [RuleDefinition(field="x", check_type="is_positive")]
        )
        assert report.df is None


class TestDuckDBFilter:
    def test_filter_changes_the_outcome(self):
        df = pd.DataFrame({"kind": ["a", "a", "b"], "x": [1, 2, -1]})
        no_filter = RuleDefinition(field="x", check_type="is_positive")
        with_filter = RuleDefinition(
            field="x", check_type="is_positive", filter="kind = 'a'"
        )
        failing = duckdb_validate(df, [no_filter])
        passing = duckdb_validate(df, [with_filter])
        assert failing.results[0].status == ValidationStatus.FAIL
        assert passing.results[0].status == ValidationStatus.PASS
        assert no_filter.id != with_filter.id

    def test_filter_applies_to_ratio_metrics(self):
        df = pd.DataFrame({"kind": ["a", "a", "b"], "x": [1, 2, None]})
        rule = RuleDefinition(field="x", check_type="is_complete", filter="kind = 'a'")
        assert duckdb_validate(df, [rule]).results[0].status == ValidationStatus.PASS

    def test_filter_applies_to_bifurcation(self):
        df = pd.DataFrame({"id": [1, 2, 3], "kind": ["a", "b", "a"], "x": [-1, -1, 1]})
        rule = RuleDefinition(
            field="x", check_type="is_positive", filter="kind = 'a'", threshold=1.0
        )
        report = duckdb_validate(df, [rule], bifurcate=True)
        assert report.results[0].status == ValidationStatus.FAIL
        _, bad = report.split()
        assert list(bad["id"]) == [1]

    def test_invalid_filter_becomes_error_result(self):
        df = pd.DataFrame({"x": [1]})
        rule = RuleDefinition(field="x", check_type="is_positive", filter="x >")
        report = duckdb_validate(df, [rule])
        assert report.results[0].status == ValidationStatus.ERROR


# ---------------------------------------------------------------------------
# PySpark
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark", reason="pyspark not installed")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("sumeh-test-bifurcation")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _spark_df(spark, rows):
    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("id", LongType()),
            StructField("x", LongType()),
            StructField("name", StringType()),
            StructField("cat", StringType()),
        ]
    )
    return spark.createDataFrame(
        [(r["id"], r["x"], r["name"], r["cat"]) for r in rows], schema
    )


def _collect(sdf) -> pd.DataFrame:
    rows = sdf.collect()
    return pd.DataFrame(
        [{c: r[c] for c in sdf.columns} for r in rows], columns=sdf.columns
    )


class TestPySparkBifurcation:
    def test_split_returns_bad_rows(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        rule = RuleDefinition(field="x", check_type="is_positive")
        report = validate(sdf, [rule])
        good, bad = report.split()
        assert bad.count() == 1  # only x == -5; NULL does not fail on pyspark
        assert good.count() == len(ROWS) - 1
        assert "_dq_errors" not in good.columns
        assert [r["id"] for r in bad.collect()] == [2]

    def test_invariants_with_nulls(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        report = validate(sdf, _rules())
        good, bad = report.split()
        _assert_invariants(
            report,
            _collect(good),
            _collect(bad),
            _collect(report.df),
            len(ROWS),
        )

    def test_uniqueness_and_composite_key(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        report = validate(sdf, [RuleDefinition(field="cat", check_type="is_unique")])
        _, bad = report.split()
        assert sorted(r["id"] for r in bad.collect()) == [2, 3]

        report = validate(
            sdf, [RuleDefinition(field=["cat", "id"], check_type="is_composite_key")]
        )
        assert report.results[0].status == ValidationStatus.PASS
        assert report.split()[1].count() == 0

    def test_error_struct_fields(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        rule = RuleDefinition(field="x", check_type="is_positive")
        report = validate(sdf, [rule])
        _, bad = report.split()
        err = bad.collect()[0]["_dq_errors"][0]
        assert set(err.asDict()) == {
            "rule_id",
            "check_type",
            "field",
            "category",
            "expected",
            "actual",
            "message",
            "timestamp",
        }
        assert err["rule_id"] == rule.id

    def test_deterministic_across_actions(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        report = validate(sdf, [RuleDefinition(field="x", check_type="is_positive")])
        good, bad = report.split()
        first = sorted(r["id"] for r in bad.collect())
        assert first == sorted(r["id"] for r in bad.collect())
        assert good.count() + bad.count() == len(ROWS)

    def test_no_failures_means_empty_bad(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, CLEAN_ROWS)
        report = validate(sdf, [RuleDefinition(field="id", check_type="is_positive")])
        good, bad = report.split()
        assert bad.count() == 0
        assert good.count() == len(CLEAN_ROWS)

    def test_filter_is_rejected_with_error(self, spark):
        from sumeh.engines.pyspark import validate

        sdf = _spark_df(spark, ROWS)
        rule = RuleDefinition(field="x", check_type="is_positive", filter="id > 1")
        report = validate(sdf, [rule])
        assert report.results[0].status == ValidationStatus.ERROR
        assert "only supported by SQL engines" in report.results[0].message


# ---------------------------------------------------------------------------
# Cross-engine: same bad rows on NULL-free data
# ---------------------------------------------------------------------------

CROSS_RULES = {
    "is_positive": RuleDefinition(field="x", check_type="is_positive"),
    "is_between": RuleDefinition(field="x", check_type="is_between", value=[0, 5]),
    "is_in": RuleDefinition(field="cat", check_type="is_in", value=["a", "b"]),
    "is_unique": RuleDefinition(field="cat", check_type="is_unique"),
    "is_complete": RuleDefinition(field="x", check_type="is_complete"),
    "has_pattern": RuleDefinition(field="name", check_type="has_pattern", value="^a"),
}


def _bad_ids(bad) -> set:
    return set(int(i) for i in bad["id"])


def _engine_runners(spark):
    import polars as pl

    from sumeh.engines.polars import validate as polars_validate
    from sumeh.engines.pyspark import validate as spark_validate

    pdf = pd.DataFrame(CLEAN_ROWS)
    return {
        "pandas": lambda rule: pandas_validate(pdf, [rule]).split()[1],
        "polars": lambda rule: (
            polars_validate(pl.DataFrame(CLEAN_ROWS), [rule]).split()[1].to_pandas()
        ),
        "duckdb": lambda rule: duckdb_validate(pdf, [rule], bifurcate=True).split()[1],
        "pyspark": lambda rule: _collect(
            spark_validate(_spark_df(spark, CLEAN_ROWS), [rule]).split()[1]
        ),
    }


@pytest.mark.parametrize("name", list(CROSS_RULES))
def test_same_bad_rows_across_engines(name, spark):
    rule = CROSS_RULES[name]
    found = {
        engine: _bad_ids(run(rule)) for engine, run in _engine_runners(spark).items()
    }
    expected = {
        "is_positive": {2},
        "is_between": {2, 3, 4},
        "is_in": {4, 5},
        "is_unique": {2, 3},
        "is_complete": set(),
        "has_pattern": {2, 3},
    }[name]
    assert found == {engine: expected for engine in found}, found


# ---------------------------------------------------------------------------
# Columns, row order and index (DuckDB vs pandas)
# ---------------------------------------------------------------------------


def _ordered_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {"k": [3, 2, 2, 5, 1, 9], "x": [-1, 4, 7, -3, 8, 2], "s": list("abcdef")},
        index=[10, 11, 12, 13, 14, 15],
    )


def _ordered_rules(unique: bool) -> list:
    rules = [RuleDefinition(field="x", check_type="is_greater_than", value=0)]
    if unique:
        rules.append(RuleDefinition(field="k", check_type="is_unique"))
    return rules


@pytest.mark.parametrize("unique", [False, True])
class TestDuckDBColumnsOrderIndex:
    def test_matches_pandas(self, unique):
        frame = _ordered_frame()
        rules = _ordered_rules(unique)
        good, bad = duckdb_validate(frame, rules, bifurcate=True).split()
        p_good, p_bad = pandas_validate(frame, rules).split()

        assert list(good.columns) == ["k", "x", "s"]
        assert list(bad.columns) == ["k", "x", "s", "_dq_errors"]
        assert list(good.index) == list(p_good.index)
        assert list(bad.index) == list(p_bad.index)
        assert good["k"].tolist() == p_good["k"].tolist()
        assert bad["k"].tolist() == p_bad["k"].tolist()
        assert bad["s"].tolist() == p_bad["s"].tolist()

    def test_report_df_has_no_internal_columns(self, unique):
        report = duckdb_validate(
            _ordered_frame(), _ordered_rules(unique), bifurcate=True
        )
        assert list(report.df.columns) == ["k", "x", "s", "_dq_errors"]
        assert list(report.df.index) == [10, 11, 12, 13, 14, 15]

    def test_existing_dq_errors_column_is_replaced(self, unique):
        frame = _ordered_frame()
        frame["_dq_errors"] = [["stale"]] * len(frame)
        good, bad = duckdb_validate(
            frame, _ordered_rules(unique), bifurcate=True
        ).split()
        assert list(good.columns) == ["k", "x", "s"]
        assert list(bad.columns) == ["k", "x", "s", "_dq_errors"]
        assert all(isinstance(e, dict) for errs in bad["_dq_errors"] for e in errs)


class TestDuckDBBrokenRuleIsolation:
    """A rule that cannot be evaluated is an ERROR on its own (#65 item 3)."""

    @staticmethod
    def _frame() -> pd.DataFrame:
        return pd.DataFrame({"a": [1.0, 2.0, None]})

    @staticmethod
    def _rules() -> list:
        return [
            RuleDefinition(field="a", check_type="is_complete"),
            RuleDefinition(field="a", check_type="satisfies", value="a"),
        ]

    @pytest.mark.parametrize("bifurcate", [False, True])
    def test_non_boolean_satisfies_is_error_only_for_that_rule(self, bifurcate):
        report = duckdb_validate(self._frame(), self._rules(), bifurcate=bifurcate)
        assert report.error_message is None
        assert [r.status for r in report.results] == [
            ValidationStatus.FAIL,
            ValidationStatus.ERROR,
        ]
        assert report.results[1].message.startswith("Error:")

    def test_same_status_as_pandas(self):
        p = pandas_validate(self._frame(), self._rules())
        d = duckdb_validate(self._frame(), self._rules(), bifurcate=True)
        assert [r.status for r in d.results] == [r.status for r in p.results]

    def test_broken_rule_is_left_out_of_the_split(self):
        good, bad = duckdb_validate(
            self._frame(), self._rules(), bifurcate=True
        ).split()
        assert good["a"].tolist() == [1.0, 2.0]
        assert bad["a"].isna().tolist() == [True]
        errors = [e for errs in bad["_dq_errors"] for e in errs]
        assert [e["check_type"] for e in errors] == ["is_complete"]

    def test_valid_satisfies_still_runs(self):
        rules = [RuleDefinition(field="a", check_type="satisfies", value="a > 1")]
        report = duckdb_validate(self._frame(), rules, bifurcate=True)
        assert report.results[0].status == ValidationStatus.FAIL
        good, bad = report.split()
        assert good["a"].tolist() == [2.0]
        assert len(bad) == 2
