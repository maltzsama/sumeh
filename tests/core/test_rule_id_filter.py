"""Rule ids (explicit or derived) and the per-rule SQL filter."""

import pandas as pd
import polars as pl
import pytest

from sumeh.config.csv import load_rules_csv, save_rules_csv
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas import validate as pandas_validate
from sumeh.engines.polars import validate as polars_validate
from sumeh.generators.ddl import SQLGenerator


class TestRuleId:
    def test_derived_id_is_set_and_stable(self):
        a = RuleDefinition(field="age", check_type="is_positive")
        b = RuleDefinition(field="age", check_type="is_positive")
        assert a.id
        assert a.id == b.id
        assert a.id.startswith("is_positive:age:")

    def test_distinct_rules_get_distinct_ids(self):
        ids = {
            RuleDefinition(field="age", check_type="is_positive").id,
            RuleDefinition(field="age", check_type="is_negative").id,
            RuleDefinition(field="size", check_type="is_positive").id,
            RuleDefinition(field="age", check_type="is_greater_than", value=1).id,
            RuleDefinition(field="age", check_type="is_greater_than", value=2).id,
            RuleDefinition(field="age", check_type="is_positive", threshold=0.5).id,
            RuleDefinition(field="age", check_type="is_positive", filter="a = 1").id,
        }
        assert len(ids) == 7

    def test_explicit_id_wins(self):
        rule = RuleDefinition(field="age", check_type="is_positive", id="my-rule")
        assert rule.id == "my-rule"

    @pytest.mark.parametrize("key", ["id", "rule_id"])
    def test_from_dict_reads_id_columns(self, key):
        rule = RuleDefinition.from_dict(
            {"field": "age", "check_type": "is_positive", key: "r-1"}
        )
        assert rule.id == "r-1"
        assert key not in rule.metadata

    def test_from_dict_empty_id_is_derived(self):
        rule = RuleDefinition.from_dict(
            {"field": "age", "check_type": "is_positive", "id": float("nan")}
        )
        assert rule.id.startswith("is_positive:age:")

    def test_to_dict_round_trip(self):
        rule = RuleDefinition(field="age", check_type="is_positive", filter="x > 1")
        again = RuleDefinition.from_dict(rule.to_dict())
        assert again.id == rule.id
        assert again.filter == "x > 1"

    def test_result_rule_id_is_never_empty(self):
        df = pd.DataFrame({"x": [1, -1]})
        rules = [
            RuleDefinition(field="x", check_type="is_positive"),
            RuleDefinition(field="x", check_type="is_complete", execute=False),
            RuleDefinition(field="missing", check_type="is_positive"),
        ]
        report = pandas_validate(df, rules)
        assert [r.rule_id for r in report.results] == [r.id for r in rules]

    def test_csv_round_trip(self, tmp_path):
        rules = [
            RuleDefinition(field="x", check_type="is_positive", id="custom"),
            RuleDefinition(field="x", check_type="is_complete", filter="y = 1"),
        ]
        path = tmp_path / "rules.csv"
        save_rules_csv(rules, path)
        loaded = load_rules_csv(path)
        assert [r.id for r in loaded] == [r.id for r in rules]
        assert loaded[1].filter == "y = 1"
        assert loaded[0].filter is None

    def test_csv_without_new_columns_still_loads(self, tmp_path):
        path = tmp_path / "rules.csv"
        path.write_text("field,check_type,value\nx,is_positive,\n")
        (rule,) = load_rules_csv(path)
        assert rule.id
        assert rule.filter is None

    def test_ddl_has_rule_id_and_filter_columns(self):
        ddl = SQLGenerator.generate("rules", "postgres")
        assert "rule_id" in ddl
        assert "filter" in ddl


class TestFilter:
    def test_from_dict_parses_filter_out_of_metadata(self):
        rule = RuleDefinition.from_dict(
            {"field": "x", "check_type": "is_positive", "filter": " kind = 'a' "}
        )
        assert rule.filter == "kind = 'a'"
        assert "filter" not in rule.metadata

    @pytest.mark.parametrize("empty", ["", None, float("nan")])
    def test_empty_filter_is_none(self, empty):
        rule = RuleDefinition.from_dict(
            {"field": "x", "check_type": "is_positive", "filter": empty}
        )
        assert rule.filter is None

    def test_dataframe_engines_reject_filter_with_error(self):
        rule = RuleDefinition(field="x", check_type="is_positive", filter="x > 0")
        ok = RuleDefinition(field="x", check_type="is_complete")
        for report in (
            pandas_validate(pd.DataFrame({"x": [1, -1]}), [rule, ok]),
            polars_validate(pl.DataFrame({"x": [1, -1]}), [rule, ok]),
        ):
            res = report.results
            assert res[0].status == ValidationStatus.ERROR
            assert res[0].message == "per-rule filter is only supported by SQL engines"
            assert res[0].rule_id == rule.id
            assert res[1].status == ValidationStatus.PASS

    def test_dask_rejects_filter(self):
        dd = pytest.importorskip("dask.dataframe")
        from sumeh.engines.dask import validate

        rule = RuleDefinition(field="x", check_type="is_positive", filter="x > 0")
        df = dd.from_pandas(pd.DataFrame({"x": [1, -1]}), npartitions=1)
        report = validate(df, [rule])
        assert report.results[0].status == ValidationStatus.ERROR
        assert "only supported by SQL engines" in report.results[0].message
