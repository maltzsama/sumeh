"""
Tests for sumeh/engines/sql_core/ — focused on what test_duckdb.py does NOT cover.

Scope:
- WeekdayAnalyzer (is_on_monday … is_on_sunday)
- SatisfiesAnalyzer
- ValidateDateFormatAnalyzer
- DateAnalyzer: is_t_minus_2, is_t_minus_3
- ColumnComparisonAnalyzer (is_equal_than)
- IS NULL fix: LegitAnalyzer and MultiFieldCompletenessAnalyzer
- NotImplementedError on unknown check_type
- Registry completeness (all declared keys resolve)
- Cross-dialect SQL output (bigquery vs duckdb)
- Manifest × registry coverage (declared SQL engines have analyzer)
"""

import json
import pytest

from pathlib import Path

import sqlglot.expressions as exp

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.analyzers import (
    WeekdayAnalyzer,
    SatisfiesAnalyzer,
    ValidateDateFormatAnalyzer,
    DateAnalyzer,
    ColumnComparisonAnalyzer,
    LegitAnalyzer,
    MultiFieldCompletenessAnalyzer,
    ComparisonAnalyzer,
    AggregationAnalyzer,
)
from sumeh.engines.sql_core.registry import (
    VALIDATION_REGISTRY,
    get_analyzer,
    get_constraint,
    list_implemented,
)
from sumeh.engines.sql_core.compiler import compile_rules_to_sql

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def is_expression(obj) -> bool:
    return isinstance(obj, exp.Expression)


def sql_bq(expr) -> str:
    return expr.sql(dialect="bigquery")


def sql_dk(expr) -> str:
    return expr.sql(dialect="duckdb")


# ---------------------------------------------------------------------------
# WeekdayAnalyzer
# ---------------------------------------------------------------------------


class TestWeekdayAnalyzer:
    """
    Weekdays are computed from the day count since Monday 0001-01-01, a form
    that means the same on every dialect (unlike DAYOFWEEK, which is 0- or
    1-based and Sunday-first depending on the engine).
    """

    DAYS = [
        "is_on_monday",
        "is_on_tuesday",
        "is_on_wednesday",
        "is_on_thursday",
        "is_on_friday",
        "is_on_saturday",
        "is_on_sunday",
    ]

    @pytest.mark.parametrize("check_type", DAYS)
    def test_returns_expression(self, check_type):
        rule = RuleDefinition(field="dt", check_type=check_type)
        assert is_expression(WeekdayAnalyzer.analyze(rule))

    @pytest.mark.parametrize("number,check_type", list(enumerate(DAYS)))
    def test_sql_compares_with_monday_zero_weekday(self, number, check_type):
        rule = RuleDefinition(field="dt", check_type=check_type)
        sql = sql_dk(WeekdayAnalyzer.analyze(rule))
        assert f"% 7) = {number}" in sql.replace("% 7 )", "% 7)") or f"% 7 = {number}" in sql

    @pytest.mark.parametrize("number,check_type", list(enumerate(DAYS)))
    def test_duckdb_weekday_matches_python(self, number, check_type):
        import datetime

        duckdb = pytest.importorskip("duckdb")
        rule = RuleDefinition(field="dt", check_type=check_type)
        sql = sql_dk(WeekdayAnalyzer.row_condition(rule))
        start = datetime.date(2024, 6, 10)  # a Monday
        for offset in range(14):
            day = start + datetime.timedelta(days=offset)
            got = duckdb.execute(
                f"SELECT {sql} FROM (SELECT DATE '{day}' AS dt)"
            ).fetchone()[0]
            assert got == (day.weekday() == number), (day, check_type)

    def test_bigquery_uses_date_diff(self):
        rule = RuleDefinition(field="dt", check_type="is_on_monday")
        sql = sql_bq(WeekdayAnalyzer.analyze(rule))
        assert "DATE_DIFF" in sql.upper()

    def test_sql_contains_field_name(self):
        rule = RuleDefinition(field="created_at", check_type="is_on_friday")
        sql = sql_bq(WeekdayAnalyzer.analyze(rule))
        assert "created_at" in sql

    def test_wrapped_in_avg_case(self):
        rule = RuleDefinition(field="dt", check_type="is_on_monday")
        sql = sql_bq(WeekdayAnalyzer.analyze(rule))
        assert "AVG" in sql.upper()
        assert "CASE" in sql.upper()

    def test_unknown_check_type_raises(self):
        class _F:
            check_type = "is_on_funday"
            field = "dt"
            value = None

        rule = _F()
        with pytest.raises(NotImplementedError):
            WeekdayAnalyzer.analyze(rule)

    def test_field_as_list_uses_first(self):
        rule = RuleDefinition(field=["dt", "other"], check_type="is_on_monday")
        sql = sql_bq(WeekdayAnalyzer.analyze(rule))
        assert "dt" in sql


# ---------------------------------------------------------------------------
# SatisfiesAnalyzer
# ---------------------------------------------------------------------------


class TestSatisfiesAnalyzer:

    def test_returns_expression(self):
        rule = RuleDefinition(field="age", check_type="satisfies", value="age > 0")
        assert is_expression(SatisfiesAnalyzer.analyze(rule))

    def test_sql_contains_condition(self):
        rule = RuleDefinition(field="age", check_type="satisfies", value="age > 0")
        sql = sql_bq(SatisfiesAnalyzer.analyze(rule))
        assert "age" in sql
        assert "0" in sql

    def test_compound_condition(self):
        rule = RuleDefinition(
            field="x",
            check_type="satisfies",
            value="age > 18 AND status = 'active'",
        )
        sql = sql_bq(SatisfiesAnalyzer.analyze(rule))
        assert "age" in sql
        assert "18" in sql
        assert "active" in sql
        assert "AND" in sql.upper()

    def test_wrapped_in_avg_case(self):
        rule = RuleDefinition(field="x", check_type="satisfies", value="x IS NOT NULL")
        sql = sql_bq(SatisfiesAnalyzer.analyze(rule))
        assert "AVG" in sql.upper()

    def test_consistent_across_dialects(self):
        rule = RuleDefinition(field="x", check_type="satisfies", value="revenue > 0")
        expr = SatisfiesAnalyzer.analyze(rule)
        assert "revenue" in sql_bq(expr)
        assert "revenue" in sql_dk(expr)


# ---------------------------------------------------------------------------
# ValidateDateFormatAnalyzer
# ---------------------------------------------------------------------------


class TestValidateDateFormatAnalyzer:

    def test_returns_expression(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        assert is_expression(ValidateDateFormatAnalyzer.analyze(rule))

    def test_bigquery_uses_safe_cast(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        sql = sql_bq(ValidateDateFormatAnalyzer.analyze(rule))
        assert "SAFE_CAST" in sql.upper()

    def test_duckdb_uses_try_cast(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        sql = sql_dk(ValidateDateFormatAnalyzer.analyze(rule))
        assert "TRY_CAST" in sql.upper()

    def test_sql_contains_is_null(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        sql = sql_bq(ValidateDateFormatAnalyzer.analyze(rule))
        assert "IS NULL" in sql.upper()
        assert "NOT" in sql.upper()

    def test_cast_target_is_date(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        sql = sql_bq(ValidateDateFormatAnalyzer.analyze(rule))
        assert "DATE" in sql.upper()

    def test_field_name_present(self):
        rule = RuleDefinition(field="birth_date", check_type="validate_date_format")
        sql = sql_bq(ValidateDateFormatAnalyzer.analyze(rule))
        assert "birth_date" in sql

    def test_wrapped_in_avg_case(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        sql = sql_bq(ValidateDateFormatAnalyzer.analyze(rule))
        assert "AVG" in sql.upper()


# ---------------------------------------------------------------------------
# DateAnalyzer — t_minus_2 / t_minus_3
# ---------------------------------------------------------------------------


class TestDateAnalyzerTMinus:

    @pytest.mark.parametrize(
        "check_type,days", [("is_t_minus_2", 2), ("is_t_minus_3", 3)]
    )
    def test_returns_expression(self, check_type, days):
        rule = RuleDefinition(field="dt", check_type=check_type)
        assert is_expression(DateAnalyzer.analyze(rule))

    @pytest.mark.parametrize(
        "check_type,days", [("is_t_minus_2", 2), ("is_t_minus_3", 3)]
    )
    def test_today_is_a_date_literal_not_current_date(self, check_type, days):
        import datetime

        from sumeh.core.clock import frozen_today

        rule = RuleDefinition(field="dt", check_type=check_type)
        with frozen_today("2024-06-15"):
            sql = sql_bq(DateAnalyzer.analyze(rule))
        target = datetime.date(2024, 6, 15) - datetime.timedelta(days=days)
        assert f"CAST('{target}' AS DATE)" in sql
        assert "CURRENT_DATE" not in sql.upper()

    def test_unknown_check_type_raises(self):
        class _F:
            check_type = "is_t_minus_99"
            field = "dt"
            value = None

        rule = _F()
        with pytest.raises(NotImplementedError):
            DateAnalyzer.analyze(rule)


# ---------------------------------------------------------------------------
# ColumnComparisonAnalyzer (is_equal_than)
# ---------------------------------------------------------------------------


class TestColumnComparisonAnalyzer:

    def test_returns_expression(self):
        rule = RuleDefinition(field="col_a", check_type="is_equal_than", value="col_b")
        assert is_expression(ColumnComparisonAnalyzer.analyze(rule))

    def test_sql_contains_both_columns(self):
        rule = RuleDefinition(field="col_a", check_type="is_equal_than", value="col_b")
        sql = sql_bq(ColumnComparisonAnalyzer.analyze(rule))
        assert "col_a" in sql
        assert "col_b" in sql

    def test_sql_uses_equality(self):
        rule = RuleDefinition(field="col_a", check_type="is_equal_than", value="col_b")
        sql = sql_bq(ColumnComparisonAnalyzer.analyze(rule))
        assert "=" in sql

    def test_field_as_list_uses_first(self):
        rule = RuleDefinition(
            field=["col_a", "col_b"], check_type="is_equal_than", value="col_c"
        )
        sql = sql_bq(ColumnComparisonAnalyzer.analyze(rule))
        assert "col_a" in sql


# ---------------------------------------------------------------------------
# IS NULL fix — expression=Null() (was kind=Null(), generated broken SQL)
# ---------------------------------------------------------------------------


class TestIsNullFix:

    def test_legit_sql_contains_is_null(self):
        rule = RuleDefinition(field="name", check_type="is_legit")
        sql = sql_bq(LegitAnalyzer.analyze(rule))
        assert "IS NULL" in sql.upper()

    def test_legit_sql_contains_not(self):
        rule = RuleDefinition(field="name", check_type="is_legit")
        sql = sql_bq(LegitAnalyzer.analyze(rule))
        assert "NOT" in sql.upper()

    def test_multi_completeness_sql_contains_is_null(self):
        rule = RuleDefinition(field=["a", "b"], check_type="are_complete")
        sql = sql_bq(MultiFieldCompletenessAnalyzer.analyze(rule))
        assert "IS NULL" in sql.upper()

    def test_multi_completeness_sql_well_formed(self):
        """Regression: kind= produced 'x IS' without NULL — verify full clause."""
        rule = RuleDefinition(field=["a", "b"], check_type="are_complete")
        sql = sql_bq(MultiFieldCompletenessAnalyzer.analyze(rule))
        # must not end IS without NULL (the old bug: "x IS")
        assert "IS NULL" in sql.upper() or "IS NOT NULL" in sql.upper()


# ---------------------------------------------------------------------------
# NotImplementedError — unknown check_types no longer return 0.0
# ---------------------------------------------------------------------------


class TestNotImplementedRaises:
    """
    RuleDefinition validates check_type against manifest in __post_init__.
    To test analyzer-level NotImplementedError, bypass RuleDefinition and use
    a simple namespace object so the analyzer receives an unknown check_type.
    """

    class _FakeRule:
        def __init__(self, check_type, field="x", value=None):
            self.check_type = check_type
            self.field = field
            self.value = value

    def test_comparison_unknown_raises(self):
        rule = self._FakeRule(check_type="is_purple", value=1)
        with pytest.raises(NotImplementedError):
            ComparisonAnalyzer.analyze(rule)

    def test_aggregation_unknown_raises(self):
        rule = self._FakeRule(check_type="has_vibes", value=1)
        with pytest.raises(NotImplementedError):
            AggregationAnalyzer.analyze(rule)

    def test_weekday_unknown_raises(self):
        rule = self._FakeRule(check_type="is_on_moonday", field="dt")
        with pytest.raises(NotImplementedError):
            WeekdayAnalyzer.analyze(rule)


# ---------------------------------------------------------------------------
# Registry completeness
# ---------------------------------------------------------------------------


class TestRegistry:

    def test_is_composite_key_registered(self):
        assert "is_composite_key" in VALIDATION_REGISTRY

    def test_is_equal_than_registered(self):
        assert "is_equal_than" in VALIDATION_REGISTRY

    def test_satisfies_registered(self):
        assert "satisfies" in VALIDATION_REGISTRY

    def test_validate_date_format_registered(self):
        assert "validate_date_format" in VALIDATION_REGISTRY

    @pytest.mark.parametrize(
        "check_type",
        [
            "is_on_monday",
            "is_on_tuesday",
            "is_on_wednesday",
            "is_on_thursday",
            "is_on_friday",
            "is_on_saturday",
            "is_on_sunday",
        ],
    )
    def test_weekdays_registered(self, check_type):
        assert check_type in VALIDATION_REGISTRY

    def test_get_analyzer_returns_none_for_unknown(self):
        assert get_analyzer("does_not_exist") is None

    def test_get_constraint_raises_for_unknown(self):
        with pytest.raises(KeyError):
            get_constraint("does_not_exist")

    def test_list_implemented_returns_list(self):
        result = list_implemented()
        assert isinstance(result, list)
        assert len(result) > 0

    @pytest.mark.parametrize("check_type", list(VALIDATION_REGISTRY.keys()))
    def test_all_registered_entries_have_valid_analyzer_and_constraint(
        self, check_type
    ):
        analyzer, constraint = VALIDATION_REGISTRY[check_type]
        assert hasattr(
            analyzer, "analyze"
        ), f"{check_type}: analyzer missing .analyze()"
        assert hasattr(
            constraint, "check"
        ), f"{check_type}: constraint missing .check()"


# ---------------------------------------------------------------------------
# Cross-dialect SQL output
# ---------------------------------------------------------------------------


class TestCrossDialect:
    """Same AST, different dialect output."""

    def test_satisfies_valid_in_both_dialects(self):
        rule = RuleDefinition(field="x", check_type="satisfies", value="revenue > 0")
        expr = SatisfiesAnalyzer.analyze(rule)
        assert "revenue" in sql_bq(expr)
        assert "revenue" in sql_dk(expr)

    def test_weekday_bigquery_vs_duckdb_different_function_name(self):
        rule = RuleDefinition(field="dt", check_type="is_on_monday")
        expr = WeekdayAnalyzer.analyze(rule)
        # BQ → DAY_OF_WEEK, DuckDB → DAYOFWEEK
        assert sql_bq(expr) != sql_dk(expr)

    def test_validate_date_format_bigquery_vs_duckdb_different_cast(self):
        rule = RuleDefinition(field="dt", check_type="validate_date_format")
        expr = ValidateDateFormatAnalyzer.analyze(rule)
        assert "SAFE_CAST" in sql_bq(expr).upper()
        assert "TRY_CAST" in sql_dk(expr).upper()

    def test_t_minus_2_valid_sql_in_both_dialects(self):
        rule = RuleDefinition(field="dt", check_type="is_t_minus_2")
        expr = DateAnalyzer.analyze(rule)
        # Both should be non-empty valid SQL
        assert len(sql_bq(expr)) > 0
        assert len(sql_dk(expr)) > 0

    def test_compile_rules_bigquery_dialect(self):
        rules = [
            RuleDefinition(field="dt", check_type="is_on_monday"),
            RuleDefinition(field="dt", check_type="validate_date_format"),
            RuleDefinition(field="x", check_type="satisfies", value="x > 0"),
        ]
        sql, rule_ids = compile_rules_to_sql(rules, "my_table", dialect="bigquery")
        assert "my_table" in sql
        assert len(rule_ids) == 3
        assert "DATE_DIFF" in sql.upper()
        assert "SAFE_CAST" in sql.upper()


# ---------------------------------------------------------------------------
# Manifest × registry coverage
# ---------------------------------------------------------------------------


SQL_ENGINES = {"duckdb", "bigquery"}
_manifest_path = (
    Path(__file__).parent.parent.parent / "sumeh" / "core" / "rules" / "manifest.json"
)
_manifest_rules = json.loads(_manifest_path.read_text())["rules"]


@pytest.mark.parametrize("rule", _manifest_rules, ids=lambda r: r["check_type"])
def test_manifest_sql_engines_have_analyzer(rule):
    """
    Any rule that declares duckdb or bigquery in its engines list
    must have a corresponding entry in VALIDATION_REGISTRY.

    If this test is red: either add the analyzer, or remove the SQL engine
    from that rule's engines list in manifest.json.
    """
    if SQL_ENGINES & set(rule.get("engines", [])):
        assert rule["check_type"] in VALIDATION_REGISTRY, (
            f"'{rule['check_type']}' declares SQL engine support in manifest.json "
            f"but has no entry in sql_core/registry.py"
        )


class TestValidateResultsRuleMapping:
    def test_same_check_type_and_field_judged_independently(self):
        import pandas as pd

        from sumeh.engines.duckdb.engine import validate as duck_validate

        df = pd.DataFrame({"x": [2.0, 3.0, 3.5, 4.5]})  # mean 3.25
        rules = [
            RuleDefinition(field="x", check_type="has_mean", value=3.25, tolerance=0.0),
            RuleDefinition(field="x", check_type="has_mean", value=1000, tolerance=0.0),
        ]
        report = duck_validate(df, rules)
        assert [r.status.value for r in report.results] == ["PASS", "FAIL"]

    def test_uncompiled_rules_do_not_shift_positions(self, monkeypatch):
        import sumeh.engines.sql_core.compiler as compiler
        import sumeh.engines.sql_core.validator as validator
        from sumeh.engines.sql_core.compiler import compile_rules_to_sql
        from sumeh.engines.sql_core.validator import validate_results

        real = compiler.get_analyzer
        # Pretend the first rule has no analyzer.
        monkeypatch.setattr(
            compiler,
            "get_analyzer",
            lambda ct: None if ct == "has_max" else real(ct),
        )
        monkeypatch.setattr(
            validator,
            "get_analyzer",
            lambda ct: None if ct == "has_max" else real(ct),
        )
        rules = [
            RuleDefinition(field="x", check_type="has_max", value=1),
            RuleDefinition(field="x", check_type="has_mean", value=3.0, tolerance=0.0),
            RuleDefinition(field="x", check_type="has_mean", value=9.0, tolerance=0.0),
        ]
        sql, ids = compile_rules_to_sql(rules, "t", dialect="duckdb")
        assert len(ids) == 2
        res = validate_results((3.0, 3.0), ids, rules, total_rows=3)
        assert [r.status.value for r in res] == ["PASS", "FAIL"]


class TestValidateResultsRounding:
    def test_fail_count_is_rounded_not_truncated(self):
        from sumeh.engines.sql_core.validator import validate_results

        rules = [RuleDefinition(field="x", check_type="is_positive")]
        # 0.9 -> 10 * (1 - 0.9) = 0.99999... must round to 1, not truncate to 0
        res = validate_results((0.9,), ["r"], rules, total_rows=10)
        assert res[0].metadata["fail_count"] == 1

    def test_null_row_rate_on_empty_table_passes(self):
        from sumeh.engines.sql_core.validator import validate_results

        rules = [RuleDefinition(field="x", check_type="is_positive")]
        res = validate_results((None,), ["r"], rules, total_rows=0)
        assert res[0].status.value == "PASS"
        assert res[0].pass_rate == 1.0

    def test_null_aggregate_fails_with_message(self):
        from sumeh.engines.sql_core.validator import validate_results

        rules = [
            RuleDefinition(field="x", check_type="has_sum", value=0, tolerance=0.0)
        ]
        res = validate_results((None,), ["r"], rules, total_rows=0)
        assert res[0].status.value == "FAIL"
        assert "NULL" in res[0].message


# ---------------------------------------------------------------------------
# Cross-engine semantics: generated SQL per dialect
# ---------------------------------------------------------------------------


class TestSemanticsSQL:
    @staticmethod
    def _sql(check_type, dialect, field="s", value=None):
        from sumeh.engines.sql_core.compiler import compile_rules_to_sql

        rule = RuleDefinition(field=field, check_type=check_type, value=value)
        return compile_rules_to_sql([rule], "t", dialect=dialect)[0]

    @pytest.mark.parametrize(
        "dialect,expected",
        [
            ("duckdb", "REGEXP_MATCHES("),
            ("spark", " RLIKE "),
            ("bigquery", "REGEXP_CONTAINS("),
            ("trino", "REGEXP_LIKE("),
            ("athena", "REGEXP_LIKE("),
            ("redshift", " ~ "),
            ("doris", "REGEXP("),
            ("snowflake", "REGEXP_INSTR("),
        ],
    )
    def test_has_pattern_uses_search_semantics(self, dialect, expected):
        sql = self._sql("has_pattern", dialect, value="b")
        assert expected in sql
        if dialect == "snowflake":
            assert "> 0" in sql
            assert "REGEXP_LIKE" not in sql
            assert "RLIKE" not in sql

    def test_has_pattern_casts_to_text_and_ignores_null(self):
        sql = " ".join(self._sql("has_pattern", "duckdb", value="b").split())
        assert "s IS NULL OR" in sql
        assert "CAST(s AS TEXT)" in sql

    @pytest.mark.parametrize(
        "check_type,value",
        [
            ("is_equal", 5),
            ("is_greater_than", 0),
            ("is_positive", None),
            ("is_between", [0, 10]),
            ("is_in", ["a"]),
            ("not_in", ["a"]),
        ],
    )
    def test_value_rules_ignore_null(self, check_type, value):
        sql = " ".join(self._sql(check_type, "duckdb", field="x", value=value).split())
        assert "x IS NULL OR" in sql

    def test_column_comparison_ignores_null_on_either_side(self):
        sql = " ".join(
            self._sql("is_equal_than", "duckdb", field="a", value="b").split()
        )
        assert "a IS NULL OR b IS NULL OR" in sql

    def test_is_legit_fails_null_empty_and_whitespace(self):
        sql = " ".join(self._sql("is_legit", "duckdb").split())
        assert "NOT s IS NULL" in sql
        assert "REGEXP_MATCHES(CAST(s AS TEXT), '\\S')" in sql

    def test_is_unique_ignores_null_keys_and_fails_all_duplicates(self):
        sql = " ".join(self._sql("is_unique", "duckdb", field="k").split())
        assert "NOT ( k IS NULL ) AND COUNT(*) OVER (PARTITION BY k) > 1" in sql

    def test_primary_key_fails_null_keys(self):
        sql = " ".join(self._sql("is_primary_key", "duckdb", field="k").split())
        assert "( k IS NULL ) OR COUNT(*) OVER (PARTITION BY k) > 1" in sql

    def test_are_unique_ignores_any_null_column(self):
        sql = " ".join(self._sql("are_unique", "duckdb", field=["a", "b"]).split())
        assert "NOT ( a IS NULL OR b IS NULL ) AND" in sql

    def test_composite_key_fails_any_null_column(self):
        sql = " ".join(
            self._sql("is_composite_key", "duckdb", field=["a", "b"]).split()
        )
        assert "( a IS NULL OR b IS NULL ) OR" in sql


class TestRuleFilterDenominator:
    def test_filtered_rule_emits_filtered_row_count(self):
        rule = RuleDefinition(
            field="x", check_type="is_positive", filter="kind = 'a'"
        )
        sql, _ = compile_rules_to_sql([rule], "t", dialect="duckdb")
        assert "rule_0_total" in sql

    @pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "trino"])
    def test_filtered_count_has_valid_sql_on_every_dialect(self, dialect):
        rule = RuleDefinition(
            field="x", check_type="is_positive", filter="kind = 'a'"
        )
        sql, _ = compile_rules_to_sql([rule], "t", dialect=dialect)
        assert "*," not in sql.replace(" ", "")  # no COUNT(IFF(cond, *, NULL))

    def test_fail_count_uses_filtered_rows(self):
        import duckdb

        from sumeh.engines.sql_core.runner import run_with_isolation

        con = duckdb.connect()
        con.execute(
            "CREATE TABLE t AS SELECT * FROM (VALUES ('a', 1), ('a', -1),"
            " ('b', -1), ('b', -2), ('b', -3), ('b', -4)) v(kind, x)"
        )
        rule = RuleDefinition(
            field="x", check_type="is_positive", filter="kind = 'a'", threshold=1.0
        )
        results, _ = run_with_isolation(
            [rule], "t", "duckdb", lambda q: con.execute(q).fetchone(), total_rows=6
        )
        (res,) = results
        assert res.pass_rate == pytest.approx(0.5)
        assert res.metadata["fail_count"] == 1
        assert res.metadata["total_count"] == 2
