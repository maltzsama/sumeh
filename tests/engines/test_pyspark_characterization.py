"""
Characterization tests for the PySpark engine.

They pin the results (status, metric values, messages, metadata) produced for
a broad mix of rules, so that restructuring how the metrics are computed
cannot change what ``validate`` reports.
"""

import itertools
import json
import os

import pytest

pyspark = pytest.importorskip("pyspark", reason="pyspark not installed")

from pyspark.sql import SparkSession  # noqa: E402

from sumeh.core import clock  # noqa: E402
from sumeh.core.rules.rule_definition import RuleDefinition  # noqa: E402
from sumeh.engines.pyspark import validate  # noqa: E402

FROZEN_TODAY = "2025-06-04"  # a Wednesday

_EXPECTED_PATH = os.path.join(
    os.path.dirname(__file__), "data", "pyspark_characterization.json"
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("sumeh-test-pyspark-characterization")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_df(spark):
    nan = float("nan")
    rows = [
        (1, "alice", 30, 1.5, "a@x.com", "2025-06-04", 1, "k1", "A"),
        (2, "bob", 25, 2.5, "b@x.com", "2025-06-03", 2, "k1", "A"),
        (3, None, 40, None, "not-an-email", "2025-06-07", 2, "k2", "B"),
        (4, "diana", 17, nan, "d@x.com", "2020-01-01", 4, "k2", "B"),
        (5, "eve", 35, 5.0, "e@x.com", "2099-12-31", None, "k3", "C"),
        (6, "  ", 50, 6.5, "f@x.com", "garbage", None, "k3", "Z"),
        (7, "grace", None, 7.0, "g@x.com", None, 7, None, "A"),
    ]
    return spark.createDataFrame(
        rows,
        ["id", "name", "age", "score", "email", "dt", "key", "grp", "tag"],
    )


def build_rules():
    R = RuleDefinition
    return [
        R(field="id", check_type="is_complete"),
        R(field="name", check_type="is_complete", threshold=0.5),
        R(field="score", check_type="is_complete"),
        R(field=["id", "name"], check_type="are_complete", threshold=0.9),
        R(field="id", check_type="is_unique"),
        R(field="key", check_type="is_unique"),
        R(field="key", check_type="is_primary_key", threshold=0.5),
        R(field=["key", "grp"], check_type="are_unique"),
        R(field=["key", "grp"], check_type="is_composite_key", threshold=0.5),
        R(field="age", check_type="is_equal", value=30, threshold=0.1),
        R(field="age", check_type="is_greater_than", value=18, threshold=0.8),
        R(field="age", check_type="is_less_or_equal_than", value=50),
        R(field="age", check_type="is_positive"),
        R(field="score", check_type="is_negative", threshold=0.0),
        R(field="age", check_type="is_between", value=[18, 60], threshold=0.7),
        R(field="id", check_type="is_equal_than", value="key", threshold=0.3),
        R(field="tag", check_type="is_contained_in", value=["A", "B", "C"]),
        R(field="tag", check_type="not_in", value=["Z"], threshold=0.8),
        R(field="email", check_type="has_pattern", value=r"^[^@]+@x\.com$"),
        R(field="name", check_type="is_legit", threshold=0.8),
        R(field="dt", check_type="is_today", threshold=0.0),
        R(field="dt", check_type="is_yesterday", threshold=0.0),
        R(field="dt", check_type="is_past_date", threshold=0.3),
        R(field="dt", check_type="is_future_date", threshold=0.3),
        R(field="dt", check_type="is_date_between", value=["2025-06-01", "2025-06-30"]),
        R(field="dt", check_type="is_date_after", value="2025-01-01", threshold=0.5),
        R(field="dt", check_type="is_on_weekday", threshold=0.5),
        R(field="dt", check_type="is_on_saturday", threshold=0.1),
        R(
            field="age",
            check_type="has_min",
            value=17,
            level="TABLE",
        ),
        R(field="age", check_type="has_max", value=51, tolerance=0.05, level="TABLE"),
        R(field="age", check_type="has_sum", value=100, level="TABLE"),
        R(field="age", check_type="has_mean", value=32, tolerance=0.1, level="TABLE"),
        R(field="age", check_type="has_std", value=10.0, tolerance=0.5, level="TABLE"),
        R(field="tag", check_type="has_cardinality", value=4, level="TABLE"),
        R(field="score", check_type="has_sum", value=22.5, level="TABLE"),
        # skipped / unsupported
        R(field="id", check_type="is_complete", execute=False),
        R(field="id", check_type="is_complete", filter="id > 1"),
        # broken rules: each must become an ERROR without affecting the others
        R(field="missing_col", check_type="is_complete"),
        R(field="missing_col", check_type="has_max", value=1, level="TABLE"),
        R(field="age", check_type="is_between", value=5),
        R(field="age", check_type="has_pattern", value=""),
        R(field="dt", check_type="is_date_after", value="not-a-date"),
        R(field="age", check_type="is_contained_in", value="A"),
        R(field="age", check_type="has_mean", value="x", level="TABLE"),
    ]


def snapshot(report):
    def norm(v):
        return json.loads(json.dumps(v, default=str))

    results = []
    for r in report.results:
        results.append(
            norm(
                {
                    "rule_id": r.rule_id,
                    "check_type": r.check_type,
                    "field": r.field,
                    "level": str(r.level),
                    "status": str(r.status),
                    "pass_rate": r.pass_rate,
                    "expected": r.expected_value,
                    "actual": r.actual_value,
                    "message": r.message,
                    "metadata": r.metadata,
                }
            )
        )
    good, bad = report.split()
    return {
        "total_rows": report.total_rows,
        "results": results,
        "good_ids": sorted(row["id"] for row in good.select("id").collect()),
        "bad_ids": sorted(row["id"] for row in bad.select("id").collect()),
        "bad_errors": {
            str(row["id"]): sorted(e["rule_id"] for e in row["_dq_errors"])
            for row in bad.select("id", "_dq_errors").collect()
        },
    }


def test_results_match_pinned_snapshot(spark):
    df = make_df(spark)
    with clock.frozen_today(FROZEN_TODAY):
        report = validate(df, build_rules())
    actual = snapshot(report)

    if os.environ.get("SUMEH_UPDATE_SNAPSHOT"):
        os.makedirs(os.path.dirname(_EXPECTED_PATH), exist_ok=True)
        with open(_EXPECTED_PATH, "w") as fh:
            json.dump(actual, fh, indent=1, sort_keys=True)
            fh.write("\n")

    with open(_EXPECTED_PATH) as fh:
        expected = json.load(fh)
    assert actual == json.loads(json.dumps(expected))


# ---------------------------------------------------------------------------
# Spark job counts
# ---------------------------------------------------------------------------


_GROUP_IDS = itertools.count()


def _count_jobs(spark, fn):
    """Number of Spark jobs triggered by ``fn`` (tracked through a job group)."""
    sc = spark.sparkContext
    group = f"sumeh-jobs-{next(_GROUP_IDS)}"
    sc.setJobGroup(group, "count jobs")
    try:
        fn()
        return len(sc.statusTracker().getJobIdsForGroup(group))
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)


def _value_rules(n):
    R = RuleDefinition
    templates = [
        lambda i: R(field="age", check_type="is_greater_than", value=i % 10),
        lambda i: R(field="name", check_type="is_complete", threshold=0.5),
        lambda i: R(field="email", check_type="has_pattern", value=f"x{i}|@x"),
        lambda i: R(field="age", check_type="is_between", value=[0, 100 + i]),
    ]
    return [templates[i % len(templates)](i) for i in range(n)]


def test_job_count_does_not_grow_with_number_of_value_rules(spark):
    df = make_df(spark)
    counts = {}
    for n in (1, 5, 20):
        rules = _value_rules(n)
        counts[n] = _count_jobs(spark, lambda r=rules: validate(df, r))
    assert counts[1] <= 2
    assert counts[20] == counts[1], counts


def test_job_count_with_aggregations_and_completeness_is_constant(spark):
    df = make_df(spark)
    R = RuleDefinition
    rules = [
        R(field="age", check_type="has_max", value=50, level="TABLE"),
        R(field="age", check_type="has_mean", value=32, tolerance=0.2, level="TABLE"),
        *_value_rules(10),
    ]
    assert _count_jobs(spark, lambda: validate(df, rules)) <= 2


def test_distinct_counts_stay_out_of_the_combined_aggregation(spark, monkeypatch):
    from sumeh.engines.pyspark import engine

    batches = []
    real = engine._aggregate_row

    def recording(df, entries):
        batches.append([e.rule.check_type for e in entries])
        return real(df, entries)

    monkeypatch.setattr(engine, "_aggregate_row", recording)
    R = RuleDefinition
    report = validate(
        make_df(spark),
        [
            R(field="tag", check_type="has_cardinality", value=4, level="TABLE"),
            R(field="id", check_type="is_complete"),
            R(field="age", check_type="has_max", value=50, level="TABLE"),
            R(field="grp", check_type="has_cardinality", value=3, level="TABLE"),
        ],
    )
    assert batches == [["is_complete", "has_max"], ["has_cardinality"] * 2]
    assert [r.actual_value for r in report.results] == [4.0, 1.0, 50.0, 3.0]
    assert report.total_rows == 7


def test_only_cardinality_rules_still_report_total_rows(spark):
    rule = RuleDefinition(
        field="tag", check_type="has_cardinality", value=4, level="TABLE"
    )
    df = make_df(spark)
    report = validate(df, [rule])
    assert report.total_rows == 7
    assert str(report.results[0].status) == "ValidationStatus.PASS"
    assert _count_jobs(spark, lambda: validate(df, [rule])) == _count_jobs(
        spark, lambda: validate(df, [rule, rule])
    )


def test_uniqueness_rules_share_one_job_per_key_set(spark):
    df = make_df(spark)
    R = RuleDefinition
    rules = [
        R(field="key", check_type="is_unique"),
        R(field="key", check_type="is_primary_key"),
        R(field=["key", "grp"], check_type="are_unique"),
        R(field=["key", "grp"], check_type="is_composite_key"),
    ]
    # Each aggregation is a shuffle (2 jobs under adaptive execution): one for
    # the total, one per distinct key set. Four rules on two key sets cost the
    # same as two rules on two key sets.
    two = _count_jobs(spark, lambda: validate(df, [rules[0], rules[2]]))
    four = _count_jobs(spark, lambda: validate(df, rules))
    assert four == two <= 6


# ---------------------------------------------------------------------------
# Error isolation
# ---------------------------------------------------------------------------


def test_rule_failing_at_execution_does_not_break_the_others(spark, monkeypatch):
    from sumeh.engines.pyspark import analyzers

    real = analyzers.CompletenessAnalyzer.aggregates.__func__

    def exploding(cls, df, rule):
        out = real(cls, df, rule)
        if rule.field == "name":
            from pyspark.sql import functions as F

            # builds fine, fails when Spark runs it
            out["fails"] = F.sum(F.assert_true(F.lit(False)).cast("int"))
        return out

    monkeypatch.setattr(
        analyzers.CompletenessAnalyzer, "aggregates", classmethod(exploding)
    )
    R = RuleDefinition
    report = validate(
        make_df(spark),
        [
            R(field="id", check_type="is_complete"),
            R(field="name", check_type="is_complete"),
            R(field="score", check_type="is_complete"),
            R(field="age", check_type="has_max", value=50, level="TABLE"),
        ],
    )
    statuses = [str(r.status) for r in report.results]
    assert statuses == [
        "ValidationStatus.PASS",
        "ValidationStatus.ERROR",
        "ValidationStatus.FAIL",
        "ValidationStatus.PASS",
    ]
    assert report.results[1].message.startswith("Error:")
    assert report.total_rows == 7


def test_no_runnable_rules_still_reports_total_rows(spark):
    R = RuleDefinition
    report = validate(
        make_df(spark), [R(field="id", check_type="is_complete", execute=False)]
    )
    assert report.total_rows == 7
    assert str(report.results[0].status) == "ValidationStatus.SKIPPED"


# ---------------------------------------------------------------------------
# Split
# ---------------------------------------------------------------------------


def _plan_text(df):
    return df._jdf.queryExecution().optimizedPlan().toString()


def test_split_matches_the_error_column(spark):
    R = RuleDefinition
    df = make_df(spark)
    report = validate(
        df,
        [
            R(field="name", check_type="is_complete"),
            R(field="age", check_type="is_between", value=[18, 45]),
            R(field="key", check_type="is_unique"),
            R(field="grp", check_type="is_primary_key"),
            R(field="id", check_type="is_complete"),  # passes: flags nothing
            R(field="tag", check_type="has_cardinality", value=1, level="TABLE"),
        ],
    )
    good, bad = report.split()
    rows = report.df_validated.to_native().collect()

    assert good.columns == df.columns
    assert bad.columns == [*df.columns, "_dq_errors"]
    assert {r["id"] for r in good.collect()} == {
        r["id"] for r in rows if not r["_dq_errors"]
    }
    assert {r["id"]: r["_dq_errors"] for r in bad.collect()} == {
        r["id"]: r["_dq_errors"] for r in rows if r["_dq_errors"]
    }


def test_split_of_mixed_rows_without_window_rules(spark):
    rule = RuleDefinition(field="age", check_type="is_greater_than", value=26)
    good, bad = validate(make_df(spark), [rule]).split()
    assert sorted(r["id"] for r in good.collect()) == [1, 3, 5, 6, 7]
    assert sorted(r["id"] for r in bad.collect()) == [2, 4]


def test_good_split_does_not_build_the_error_array(spark):
    rule = RuleDefinition(field="age", check_type="is_greater_than", value=26)
    good, bad = validate(make_df(spark), [rule]).split()
    assert "filter(array(" not in _plan_text(good)
    assert "filter(array(" in _plan_text(bad)


def test_split_without_failing_rules_keeps_every_row(spark):
    rule = RuleDefinition(field="id", check_type="is_complete")
    good, bad = validate(make_df(spark), [rule]).split()
    assert good.count() == 7
    assert bad.count() == 0
    assert "_dq_errors" in bad.columns
