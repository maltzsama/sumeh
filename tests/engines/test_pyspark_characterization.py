"""
Characterization tests for the PySpark engine.

They pin the results (status, metric values, messages, metadata) produced for
a broad mix of rules, so that restructuring how the metrics are computed
cannot change what ``validate`` reports.
"""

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
