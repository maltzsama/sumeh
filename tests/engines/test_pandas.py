"""
Tests for sumeh/engines/pandas/

Covers:
- analyzers: all analyzer classes
- engine: validate() integration, bifurcation, row/table rules, error handling
"""

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas import validate
from sumeh.engines.pandas.analyzers import (
    CompletenessAnalyzer,
    MultiFieldCompletenessAnalyzer,
    UniquenessAnalyzer,
    MultiFieldUniquenessAnalyzer,
    ComparisonAnalyzer,
    BetweenAnalyzer,
    MembershipAnalyzer,
    PatternAnalyzer,
    LegitAnalyzer,
    DateAnalyzer,
    DateBetweenAnalyzer,
    DateComparisonAnalyzer,
    AggregationAnalyzer,
)

# Fixtures


@pytest.fixture
def df_base():
    today = pd.Timestamp.now().normalize()
    yesterday = today - pd.Timedelta(days=1)
    return pd.DataFrame(
        {
            "user_id": [1, 2, 3, 4, 5],
            "email": ["a@a.com", "b@b.com", None, "d@d.com", "e@e.com"],
            "age": [25, 30, 17, 45, 60],
            "score": [80, 90, 70, 85, 95],
            "revenue": [1000.0, 2000.0, -500.0, 4000.0, 5000.0],
            "status": ["active", "inactive", "active", "banned", "active"],
            "notes": ["ok", "  ", None, "valid", "also ok"],
            "big_value": [1_000_000, 2_000_000, 500, 1_500_000, 2_500_000],
            "created_at": [today, today, today, today, today],
            "updated_at": [yesterday, yesterday, yesterday, yesterday, yesterday],
            "category": ["A", "B", "A", "C", "B"],
            "col_a": [1, 2, 3, 4, 5],
            "col_b": [1, 2, 3, 4, 5],
        }
    )


# CompletenessAnalyzer


class TestCompletenessAnalyzer:

    def test_full_completeness(self, df_base):
        rule = RuleDefinition(field="user_id", check_type="is_complete")
        metric = CompletenessAnalyzer.analyze(df_base, rule)
        assert metric.value == pytest.approx(1.0)
        assert metric.metadata["null_count"] == 0

    def test_partial_completeness(self, df_base):
        rule = RuleDefinition(field="email", check_type="is_complete")
        metric = CompletenessAnalyzer.analyze(df_base, rule)
        assert metric.value == pytest.approx(0.8)
        assert metric.metadata["null_count"] == 1

    def test_affected_row_ids_correct(self, df_base):
        rule = RuleDefinition(field="email", check_type="is_complete")
        metric = CompletenessAnalyzer.analyze(df_base, rule)
        assert 2 in metric.affected_row_ids

    def test_missing_field_raises(self, df_base):
        rule = RuleDefinition(field="nonexistent", check_type="is_complete")
        with pytest.raises(KeyError):
            CompletenessAnalyzer.analyze(df_base, rule)


class TestMultiFieldCompletenessAnalyzer:

    def test_all_complete(self, df_base):
        rule = RuleDefinition(field=["user_id", "col_a"], check_type="are_complete")
        metric = MultiFieldCompletenessAnalyzer.analyze(df_base, rule)
        assert metric.value == pytest.approx(1.0)

    def test_partial_completeness(self, df_base):
        rule = RuleDefinition(field=["email", "notes"], check_type="are_complete")
        metric = MultiFieldCompletenessAnalyzer.analyze(df_base, rule)
        assert metric.value < 1.0

    def test_missing_field_raises(self, df_base):
        rule = RuleDefinition(field=["email", "nonexistent"], check_type="are_complete")
        with pytest.raises(KeyError):
            MultiFieldCompletenessAnalyzer.analyze(df_base, rule)


# UniquenessAnalyzer


class TestUniquenessAnalyzer:

    def test_all_unique(self, df_base):
        rule = RuleDefinition(field="user_id", check_type="is_unique")
        metric = UniquenessAnalyzer.analyze(df_base, rule)
        assert metric.value == pytest.approx(1.0)
        assert metric.metadata["duplicate_count"] == 0

    def test_duplicates_detected(self):
        df = pd.DataFrame({"id": [1, 2, 2, 3, 3]})
        rule = RuleDefinition(field="id", check_type="is_unique")
        metric = UniquenessAnalyzer.analyze(df, rule)
        assert metric.value < 1.0
        assert metric.metadata["duplicate_count"] == 4

    def test_missing_field_raises(self, df_base):
        rule = RuleDefinition(field="nonexistent", check_type="is_unique")
        with pytest.raises(KeyError):
            UniquenessAnalyzer.analyze(df_base, rule)


class TestMultiFieldUniquenessAnalyzer:

    def test_all_unique(self, df_base):
        rule = RuleDefinition(field=["user_id", "email"], check_type="are_unique")
        metric = MultiFieldUniquenessAnalyzer.analyze(df_base, rule)
        assert metric.value == pytest.approx(1.0)

    def test_duplicates_detected(self):
        df = pd.DataFrame({"a": [1, 1, 2], "b": ["x", "x", "y"]})
        rule = RuleDefinition(field=["a", "b"], check_type="are_unique")
        metric = MultiFieldUniquenessAnalyzer.analyze(df, rule)
        assert metric.value < 1.0


# ComparisonAnalyzer


class TestComparisonAnalyzer:

    def test_is_positive_pass(self):
        df = pd.DataFrame({"revenue": [1.0, 2.0, 3.0]})
        rule = RuleDefinition(field="revenue", check_type="is_positive")
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_positive_fail(self):
        df = pd.DataFrame({"revenue": [1.0, -1.0, 3.0]})
        rule = RuleDefinition(field="revenue", check_type="is_positive")
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)

    def test_is_negative_pass(self):
        df = pd.DataFrame({"val": [-1.0, -2.0, -3.0]})
        rule = RuleDefinition(field="val", check_type="is_negative")
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_greater_than(self):
        df = pd.DataFrame({"score": [80, 90, 40, 70]})
        rule = RuleDefinition(field="score", check_type="is_greater_than", value=50)
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_less_than(self):
        df = pd.DataFrame({"age": [20, 30, 150, 45]})
        rule = RuleDefinition(field="age", check_type="is_less_than", value=100)
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_greater_or_equal_than(self):
        df = pd.DataFrame({"score": [70, 80, 60, 90]})
        rule = RuleDefinition(
            field="score", check_type="is_greater_or_equal_than", value=70
        )
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_less_or_equal_than(self):
        df = pd.DataFrame({"age": [18, 25, 121, 30]})
        rule = RuleDefinition(
            field="age", check_type="is_less_or_equal_than", value=120
        )
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_equal(self):
        df = pd.DataFrame({"score": [100, 100, 90, 100]})
        rule = RuleDefinition(field="score", check_type="is_equal", value=100)
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_in_millions(self):
        df = pd.DataFrame({"val": [1_000_000, 2_000_000, 500, 1_500_000]})
        rule = RuleDefinition(field="val", check_type="is_in_millions")
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.75)

    def test_is_in_billions(self):
        df = pd.DataFrame({"val": [1_000_000_000, 500_000, 2_000_000_000]})
        rule = RuleDefinition(field="val", check_type="is_in_billions")
        metric = ComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)

    def test_missing_field_raises(self, df_base):
        rule = RuleDefinition(field="nonexistent", check_type="is_positive")
        with pytest.raises(KeyError):
            ComparisonAnalyzer.analyze(df_base, rule)


class TestBetweenAnalyzer:

    def test_all_within_range(self):
        df = pd.DataFrame({"age": [20, 30, 40, 50]})
        rule = RuleDefinition(field="age", check_type="is_between", value=[18, 120])
        metric = BetweenAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_some_out_of_range(self):
        df = pd.DataFrame({"age": [20, 30, 5, 200]})
        rule = RuleDefinition(field="age", check_type="is_between", value=[18, 120])
        metric = BetweenAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.5)

    def test_invalid_bounds_raises(self):
        df = pd.DataFrame({"age": [20, 30]})
        rule = RuleDefinition(field="age", check_type="is_between", value=50)
        with pytest.raises(ValueError):
            BetweenAnalyzer.analyze(df, rule)


# MembershipAnalyzer


class TestMembershipAnalyzer:

    def test_is_contained_in_pass(self):
        df = pd.DataFrame({"status": ["active", "inactive", "pending"]})
        rule = RuleDefinition(
            field="status",
            check_type="is_contained_in",
            value=["active", "inactive", "pending"],
        )
        metric = MembershipAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_contained_in_fail(self):
        df = pd.DataFrame({"status": ["active", "banned", "pending"]})
        rule = RuleDefinition(
            field="status",
            check_type="is_contained_in",
            value=["active", "inactive", "pending"],
        )
        metric = MembershipAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)

    def test_not_contained_in_pass(self):
        df = pd.DataFrame({"status": ["active", "inactive", "pending"]})
        rule = RuleDefinition(
            field="status", check_type="not_contained_in", value=["banned", "deleted"]
        )
        metric = MembershipAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_not_contained_in_fail(self):
        df = pd.DataFrame({"status": ["active", "banned", "deleted"]})
        rule = RuleDefinition(
            field="status", check_type="not_contained_in", value=["banned", "deleted"]
        )
        metric = MembershipAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1 / 3)

    def test_non_list_value_raises(self):
        df = pd.DataFrame({"status": ["active"]})
        rule = RuleDefinition(
            field="status", check_type="is_contained_in", value="active"
        )
        with pytest.raises(ValueError):
            MembershipAnalyzer.analyze(df, rule)


# PatternAnalyzer / LegitAnalyzer


class TestPatternAnalyzer:

    def test_all_match(self):
        df = pd.DataFrame({"email": ["a@a.com", "b@b.com", "c@c.com"]})
        rule = RuleDefinition(
            field="email",
            check_type="has_pattern",
            value=r"^[\w.-]+@[\w.-]+\.[a-zA-Z]{2,}$",
        )
        metric = PatternAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_some_fail(self):
        df = pd.DataFrame({"email": ["a@a.com", "not-an-email", "c@c.com"]})
        rule = RuleDefinition(
            field="email",
            check_type="has_pattern",
            value=r"^[\w.-]+@[\w.-]+\.[a-zA-Z]{2,}$",
        )
        metric = PatternAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)

    def test_missing_pattern_raises(self):
        df = pd.DataFrame({"email": ["a@a.com"]})
        rule = RuleDefinition(field="email", check_type="has_pattern", value=None)
        with pytest.raises(ValueError):
            PatternAnalyzer.analyze(df, rule)


class TestLegitAnalyzer:

    def test_all_legit(self):
        df = pd.DataFrame({"notes": ["ok", "valid", "also ok"]})
        rule = RuleDefinition(field="notes", check_type="is_legit")
        metric = LegitAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_whitespace_fails(self):
        df = pd.DataFrame({"notes": ["ok", "  ", "valid"]})
        rule = RuleDefinition(field="notes", check_type="is_legit")
        metric = LegitAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)

    def test_none_fails(self):
        df = pd.DataFrame({"notes": ["ok", None, "valid"]})
        rule = RuleDefinition(field="notes", check_type="is_legit")
        metric = LegitAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(2 / 3)


# DateAnalyzer


class TestDateAnalyzer:

    def test_is_today_pass(self):
        today = pd.Timestamp.now().normalize()
        df = pd.DataFrame({"dt": [today, today, today]})
        rule = RuleDefinition(field="dt", check_type="is_today")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_today_fail(self):
        yesterday = pd.Timestamp.now().normalize() - pd.Timedelta(days=1)
        df = pd.DataFrame({"dt": [yesterday, yesterday]})
        rule = RuleDefinition(field="dt", check_type="is_today")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.0)

    def test_is_yesterday_pass(self):
        yesterday = pd.Timestamp.now().normalize() - pd.Timedelta(days=1)
        df = pd.DataFrame({"dt": [yesterday, yesterday]})
        rule = RuleDefinition(field="dt", check_type="is_yesterday")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_past_date_pass(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2020-01-01"), pd.Timestamp("2019-06-15")]}
        )
        rule = RuleDefinition(field="dt", check_type="is_past_date")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_future_date_pass(self):
        future = pd.Timestamp.now().normalize() + pd.Timedelta(days=10)
        df = pd.DataFrame({"dt": [future, future]})
        rule = RuleDefinition(field="dt", check_type="is_future_date")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_on_weekday(self):
        # Monday = weekday 0
        monday = pd.Timestamp("2024-01-01")  # known Monday
        saturday = pd.Timestamp("2024-01-06")  # known Saturday
        df = pd.DataFrame({"dt": [monday, saturday]})
        rule = RuleDefinition(field="dt", check_type="is_on_weekday")
        metric = DateAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.5)


class TestDateBetweenAnalyzer:

    def test_all_within_range(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2022-01-01"), pd.Timestamp("2023-06-15")]}
        )
        rule = RuleDefinition(
            field="dt", check_type="is_date_between", value=["2020-01-01", "2024-12-31"]
        )
        metric = DateBetweenAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_some_outside_range(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2018-01-01"), pd.Timestamp("2023-06-15")]}
        )
        rule = RuleDefinition(
            field="dt", check_type="is_date_between", value=["2020-01-01", "2024-12-31"]
        )
        metric = DateBetweenAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.5)

    def test_invalid_bounds_raises(self):
        df = pd.DataFrame({"dt": [pd.Timestamp("2022-01-01")]})
        rule = RuleDefinition(
            field="dt", check_type="is_date_between", value="2020-01-01"
        )
        with pytest.raises(ValueError):
            DateBetweenAnalyzer.analyze(df, rule)


class TestDateComparisonAnalyzer:

    def test_is_date_after_pass(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2022-01-01"), pd.Timestamp("2023-06-15")]}
        )
        rule = RuleDefinition(
            field="dt", check_type="is_date_after", value="2020-01-01"
        )
        metric = DateComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_date_before_pass(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2022-01-01"), pd.Timestamp("2023-06-15")]}
        )
        rule = RuleDefinition(
            field="dt", check_type="is_date_before", value="2025-01-01"
        )
        metric = DateComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(1.0)

    def test_is_date_after_fail(self):
        df = pd.DataFrame(
            {"dt": [pd.Timestamp("2018-01-01"), pd.Timestamp("2023-06-15")]}
        )
        rule = RuleDefinition(
            field="dt", check_type="is_date_after", value="2020-01-01"
        )
        metric = DateComparisonAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(0.5)


# AggregationAnalyzer


class TestAggregationAnalyzer:

    def test_has_mean(self):
        df = pd.DataFrame({"age": [20, 30, 40, 50, 60]})
        rule = RuleDefinition(field="age", check_type="has_mean", value=40.0)
        metric = AggregationAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(40.0)

    def test_has_min(self):
        df = pd.DataFrame({"age": [20, 30, 40]})
        rule = RuleDefinition(field="age", check_type="has_min", value=20.0)
        metric = AggregationAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(20.0)

    def test_has_max(self):
        df = pd.DataFrame({"age": [20, 30, 40]})
        rule = RuleDefinition(field="age", check_type="has_max", value=40.0)
        metric = AggregationAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(40.0)

    def test_has_sum(self):
        df = pd.DataFrame({"age": [20, 30, 40, 50, 60]})
        rule = RuleDefinition(field="age", check_type="has_sum", value=200.0)
        metric = AggregationAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(200.0)

    def test_has_cardinality(self):
        df = pd.DataFrame({"cat": ["A", "B", "A", "C", "B"]})
        rule = RuleDefinition(field="cat", check_type="has_cardinality", value=3)
        metric = AggregationAnalyzer.analyze(df, rule)
        assert metric.value == pytest.approx(3.0)

    def test_missing_field_raises(self):
        df = pd.DataFrame({"age": [20, 30]})
        rule = RuleDefinition(field="nonexistent", check_type="has_mean", value=25.0)
        with pytest.raises(KeyError):
            AggregationAnalyzer.analyze(df, rule)


# validate() — integration


class TestPandasValidate:

    def test_returns_validation_report(self, df_base):
        rules = [RuleDefinition(field="user_id", check_type="is_unique")]
        report = validate(df_base, rules)
        from sumeh.core.models.validation import ValidationReport

        assert isinstance(report, ValidationReport)

    def test_engine_is_pandas(self, df_base):
        rules = [RuleDefinition(field="user_id", check_type="is_unique")]
        report = validate(df_base, rules)
        assert report.engine == "pandas"

    def test_total_rows_correct(self, df_base):
        rules = [RuleDefinition(field="user_id", check_type="is_unique")]
        report = validate(df_base, rules)
        assert report.total_rows == len(df_base)

    def test_all_rules_pass(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3],
                "email": ["a@a.com", "b@b.com", "c@c.com"],
            }
        )
        rules = [
            RuleDefinition(field="user_id", check_type="is_unique"),
            RuleDefinition(field="email", check_type="is_complete"),
        ]
        report = validate(df, rules)
        assert report.pass_rate == pytest.approx(1.0)
        assert len(report.failed) == 0

    def test_rule_fails_correctly(self):
        df = pd.DataFrame({"email": ["a@a.com", None, "c@c.com"]})
        rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
        report = validate(df, rules)
        assert len(report.failed) == 1

    def test_dq_errors_column_added(self, df_base):
        rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
        report = validate(df_base, rules)
        validated_df = report.df
        assert "_dq_errors" in validated_df.columns

    def test_split_returns_good_and_bad(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3],
                "email": ["a@a.com", None, "c@c.com"],
            }
        )
        rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
        report = validate(df, rules)
        good, bad = report.split()
        assert len(good) == 2
        assert len(bad) == 1

    def test_good_df_has_no_dq_errors_column(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3],
                "email": ["a@a.com", None, "c@c.com"],
            }
        )
        rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
        report = validate(df, rules)
        good, _ = report.split()
        assert "_dq_errors" not in good.columns

    def test_bad_df_has_dq_errors_column(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3],
                "email": ["a@a.com", None, "c@c.com"],
            }
        )
        rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
        report = validate(df, rules)
        _, bad = report.split()
        assert "_dq_errors" in bad.columns

    def test_table_level_rules_in_report(self):
        df = pd.DataFrame({"age": [20, 30, 40, 50, 60]})
        rules = [
            RuleDefinition(
                field="age", check_type="has_mean", value=40.0, tolerance=0.0
            )
        ]
        report = validate(df, rules)
        assert len(report.results) == 1
        assert report.results[0].status == ValidationStatus.PASS

    def test_empty_rules_returns_empty_report(self, df_base):
        report = validate(df_base, [])
        assert len(report.results) == 0
        assert report.pass_rate == pytest.approx(1.0)

    def test_execute_false_skips_rule(self, df_base):
        rules = [RuleDefinition(field="email", check_type="is_complete", execute=False)]
        report = validate(df_base, rules)
        assert report.results[0].status == ValidationStatus.SKIPPED
        assert "Skipped" in report.results[0].message

    def test_mixed_row_and_table_rules(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3, 4, 5],
                "age": [20, 30, 40, 50, 60],
            }
        )
        rules = [
            RuleDefinition(field="user_id", check_type="is_unique"),
            RuleDefinition(
                field="age", check_type="has_mean", value=40.0, tolerance=0.0
            ),
        ]
        report = validate(df, rules)
        assert len(report.results) == 2
        assert all(r.status == ValidationStatus.PASS for r in report.results)


class TestPatternMissingValues:
    def test_nan_is_ignored_not_matched_as_string(self):
        import numpy as np

        df = pd.DataFrame({"a": [np.nan, "abc"]})
        rule = RuleDefinition(field="a", check_type="has_pattern", value="^[a-z]+$")
        metric = PatternAnalyzer.analyze(df, rule)
        assert metric.value == 1.0  # missing value passes
        assert metric.affected_row_ids == []

    def test_none_is_ignored_not_matched_as_string(self):
        df = pd.DataFrame({"a": [None, "nan"]})
        rule = RuleDefinition(field="a", check_type="has_pattern", value="^nan$")
        metric = PatternAnalyzer.analyze(df, rule)
        assert metric.value == 1.0
        assert metric.affected_row_ids == []


class TestRevalidation:
    def test_validating_a_validated_dataframe_does_not_crash(self):
        df = pd.DataFrame({"x": [1, -1, 2]})
        rules = [RuleDefinition(field="x", check_type="is_positive")]
        first = validate(df, rules)
        second = validate(first.df, rules)
        assert [len(e) for e in second.df["_dq_errors"]] == [0, 1, 0]


def test_split_preserves_duplicate_source_labels():
    from sumeh.engines.pandas import validate

    index = pd.Index([10, 10, 50], name="source")
    df = pd.DataFrame({"a": [1, None, None]}, index=index)
    report = validate(df, [RuleDefinition(field="a", check_type="is_complete")])
    good, bad = report.split()
    pd.testing.assert_index_equal(good.index, index[:1])
    pd.testing.assert_index_equal(bad.index, index[1:])
    assert "_dq_errors" not in df
