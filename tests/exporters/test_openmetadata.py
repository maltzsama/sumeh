"""
Tests for sumeh/exporters/openmetadata.py

Covers:
- OpenMetadataExport.__init__
- profile()
- validation() — definitions + results
- test_definitions()
- test_results()
- naming, entity links, mapping, unsupported checks and strict mode
"""

import json
import re
from pathlib import Path

import pytest

from sumeh.core.rules.rule_definition import RuleDefinition

from sumeh.core.models.validation import (
    ValidationResult,
    ValidationReport,
    ValidationStatus,
    ValidationLevel,
)
from sumeh.exporters.openmetadata import OpenMetadataExport

# Helpers

TABLE_FQN = "iceberg.bronze.stg_transactions"


def make_result(
    check_type="is_complete",
    field="email",
    status=ValidationStatus.PASS,
    pass_rate=1.0,
    level=ValidationLevel.ROW,
    message=None,
    rule_id="",
) -> ValidationResult:
    return ValidationResult(
        rule_id=rule_id,
        check_type=check_type,
        field=field,
        status=status,
        pass_rate=pass_rate,
        level=level,
        message=message,
    )


def make_report(results=None) -> ValidationReport:
    return ValidationReport(
        results=results or [],
        total_rows=100,
        execution_time_ms=10.0,
        engine="pandas",
    )


def make_profile_data(rows=1000, columns=5):
    return {
        "table_stats": {
            "total_rows": rows,
            "columns_count": columns,
        },
        "column_profiles": {
            "email": {
                "null_count": 10,
                "distinct_count": 990,
                "min": None,
                "max": None,
                "mean": None,
                "sum": None,
            },
            "age": {
                "null_count": 0,
                "distinct_count": 50,
                "min": 18,
                "max": 90,
                "mean": 35.5,
                "sum": 35500,
            },
        },
    }


# __init__


class TestOpenMetadataExportInit:
    def test_table_fqn_stored(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        assert exporter.table_fqn == TABLE_FQN

    def test_implements_iexporter(self):
        from sumeh.core.base.protocols import IExporter

        exporter = OpenMetadataExport(TABLE_FQN)
        assert isinstance(exporter, IExporter)


# profile()


class TestOpenMetadataProfile:
    def test_returns_dict(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        assert isinstance(result, dict)

    def test_required_keys_present(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        assert "timestamp" in result
        assert "rowCount" in result
        assert "columnCount" in result
        assert "columnProfile" in result

    def test_row_count_correct(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data(rows=500))
        assert result["rowCount"] == 500

    def test_column_count_correct(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data(columns=12))
        assert result["columnCount"] == 12

    def test_column_profile_is_list(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        assert isinstance(result["columnProfile"], list)

    def test_column_profile_length(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        assert len(result["columnProfile"]) == 2

    def test_column_profile_has_required_keys(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        for col in result["columnProfile"]:
            for key in ["name", "timestamp", "nullCount", "distinctCount"]:
                assert key in col, f"Missing key: {key}"

    def test_column_profile_name_correct(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        names = {c["name"] for c in result["columnProfile"]}
        assert "email" in names
        assert "age" in names

    def test_numeric_column_has_mean(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        age_col = next(c for c in result["columnProfile"] if c["name"] == "age")
        assert age_col["mean"] == pytest.approx(35.5)

    def test_none_min_stays_none(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        email_col = next(c for c in result["columnProfile"] if c["name"] == "email")
        assert email_col["min"] is None

    def test_numeric_min_converted_to_string(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        age_col = next(c for c in result["columnProfile"] if c["name"] == "age")
        assert age_col["min"] == "18"

    def test_timestamp_is_int(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile(make_profile_data())
        assert isinstance(result["timestamp"], int)

    def test_empty_profile_data(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        result = exporter.profile({"table_stats": {}, "column_profiles": {}})
        assert result["rowCount"] is None
        assert result["columnProfile"] == []


# validation()


class TestOpenMetadataValidation:
    def test_returns_dict_with_definitions_and_results(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        result = exporter.validation(report)
        assert "definitions" in result
        assert "results" in result

    def test_definitions_is_list(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        result = exporter.validation(report)
        assert isinstance(result["definitions"], list)

    def test_results_is_list(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        result = exporter.validation(report)
        assert isinstance(result["results"], list)

    def test_counts_match_report_results(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        results = [make_result(), make_result(check_type="is_unique", field="user_id")]
        report = make_report(results)
        payload = exporter.validation(report)
        assert len(payload["definitions"]) == 2
        assert len(payload["results"]) == 2

    def test_empty_report(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([])
        payload = exporter.validation(report)
        assert payload["definitions"] == []
        assert payload["results"] == []


# test_definitions()


class TestOpenMetadataTestDefinitions:
    def test_definition_has_required_keys(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        defs = exporter.test_definitions(report)
        for key in ["name", "description", "testDefinition", "entityLink", "testSuite"]:
            assert key in defs[0], f"Missing key: {key}"

    def test_test_suite_contains_table_fqn(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        defs = exporter.test_definitions(report)
        assert TABLE_FQN in defs[0]["testSuite"]

    def test_description_contains_check_type(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(check_type="is_complete")])
        defs = exporter.test_definitions(report)
        assert "is_complete" in defs[0]["description"]

    def test_name_contains_check_type_and_field(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(check_type="is_complete", field="email")])
        defs = exporter.test_definitions(report)
        assert "is_complete" in defs[0]["name"]
        assert "email" in defs[0]["name"]


# test_results()


class TestOpenMetadataTestResults:
    def test_result_has_required_keys(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        results = exporter.test_results(report)
        assert "test_case_fqn" in results[0]
        assert "payload" in results[0]

    def test_payload_has_required_keys(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        results = exporter.test_results(report)
        payload = results[0]["payload"]
        for key in ["timestamp", "testCaseStatus", "result"]:
            assert key in payload, f"Missing key: {key}"

    def test_pass_maps_to_success(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(status=ValidationStatus.PASS)])
        results = exporter.test_results(report)
        assert results[0]["payload"]["testCaseStatus"] == "Success"

    def test_fail_maps_to_failed(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(status=ValidationStatus.FAIL)])
        results = exporter.test_results(report)
        assert results[0]["payload"]["testCaseStatus"] == "Failed"

    def test_error_maps_to_failed(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(status=ValidationStatus.ERROR)])
        results = exporter.test_results(report)
        assert results[0]["payload"]["testCaseStatus"] == "Failed"

    def test_skipped_maps_to_aborted(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report(
            [
                make_result(
                    status=ValidationStatus.SKIPPED,
                    pass_rate=None,
                    message="Skipped: execute=False",
                )
            ]
        )
        payload = exporter.test_results(report)[0]["payload"]
        assert payload["testCaseStatus"] == "Aborted"
        assert payload["result"] == "Skipped: execute=False"

    def test_error_without_pass_rate_does_not_crash(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report(
            [make_result(status=ValidationStatus.ERROR, pass_rate=None)]
        )
        payload = exporter.test_results(report)[0]["payload"]
        assert payload["testCaseStatus"] == "Failed"

    def test_fqn_contains_table_and_test_name(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result(check_type="is_complete", field="email")])
        results = exporter.test_results(report)
        assert TABLE_FQN in results[0]["test_case_fqn"]
        assert "is_complete" in results[0]["test_case_fqn"]

    def test_timestamp_is_int(self):
        exporter = OpenMetadataExport(TABLE_FQN)
        report = make_report([make_result()])
        results = exporter.test_results(report)
        assert isinstance(results[0]["payload"]["timestamp"], int)


# Naming, links and mapping

NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
MANIFEST = (
    Path(__file__).resolve().parents[2] / "sumeh" / "core" / "rules" / "manifest.json"
)


def rule_and_result(check_type, field="age", value=None, status=None, **kw):
    """A RuleDefinition and the ValidationResult the engines report for it."""
    rule = RuleDefinition(field=field, check_type=check_type, value=value, **kw)
    result = make_result(
        check_type=check_type,
        field=field,
        status=status or ValidationStatus.PASS,
        rule_id=rule.id,
    )
    return rule, result


def export(pairs, **kw):
    rules = [p[0] for p in pairs]
    report = make_report([p[1] for p in pairs])
    return OpenMetadataExport(TABLE_FQN).validation(report, rules=rules, **kw)


def params(definition):
    return {p["name"]: p["value"] for p in definition.get("parameterValues", [])}


class TestNaming:
    def test_rules_differing_only_in_value_get_unique_names(self):
        payload = export(
            [
                rule_and_result("is_between", value=[0, 10]),
                rule_and_result("is_between", value=[0, 100]),
            ]
        )
        names = [d["name"] for d in payload["definitions"]]
        assert len(names) == 2
        assert len(set(names)) == 2

    def test_name_is_sanitised_rule_id_with_prefix(self):
        rule, result = rule_and_result("is_between", value=[0, 10])
        name = OpenMetadataExport(TABLE_FQN)._test_name(result)
        assert name == "sumeh_" + rule.id.replace(":", "_")
        assert NAME_RE.match(name)

    def test_rule_id_with_odd_characters_gives_valid_name(self):
        res = make_result(rule_id="are_unique:a, b:[x]/1")
        assert NAME_RE.match(OpenMetadataExport(TABLE_FQN)._test_name(res))

    def test_missing_rule_id_falls_back_to_check_field_and_index(self):
        res = make_result(check_type="is_complete", field="email")
        name = OpenMetadataExport(TABLE_FQN)._test_name(res, 3)
        assert name == "sumeh_is_complete_email_3"

    def test_duplicate_rule_ids_stay_unique(self):
        report = make_report([make_result(rule_id="r1"), make_result(rule_id="r1")])
        defs = OpenMetadataExport(TABLE_FQN).test_definitions(report)
        assert len({d["name"] for d in defs}) == 2

    def test_results_match_definitions(self):
        payload = export(
            [
                rule_and_result("is_between", value=[0, 10]),
                rule_and_result("is_complete"),
            ]
        )
        for d, r in zip(payload["definitions"], payload["results"], strict=True):
            assert r["test_case_fqn"].endswith("." + d["name"])

    def test_column_test_fqn_includes_the_column(self):
        payload = export([rule_and_result("is_complete", field="email")])
        fqn = payload["results"][0]["test_case_fqn"]
        assert fqn.startswith(f"{TABLE_FQN}.email.sumeh_")

    def test_column_with_dot_is_quoted_in_fqn(self):
        payload = export([rule_and_result("is_complete", field="a.b")])
        assert f'{TABLE_FQN}."a.b".sumeh_' in payload["results"][0]["test_case_fqn"]


class TestEntityLinks:
    def test_single_column_link(self):
        link = OpenMetadataExport(TABLE_FQN)._entity_link("email")
        assert link == f"<#E::table::{TABLE_FQN}::columns::email>"

    def test_multi_column_link_is_table_level(self):
        link = OpenMetadataExport(TABLE_FQN)._entity_link(["a", "b"])
        assert link == f"<#E::table::{TABLE_FQN}>"

    def test_multi_column_name_is_valid(self):
        rule = RuleDefinition(field=["a", "b"], check_type="are_unique")
        res = make_result("are_unique", ["a", "b"], rule_id=rule.id)
        name = OpenMetadataExport(TABLE_FQN)._test_name(res)
        assert NAME_RE.match(name)
        assert "[" not in name
        assert "'" not in name

    def test_multi_column_rule_is_not_exported_with_a_list_repr(self):
        rule, res = rule_and_result("is_complete", field=["a", "b"])
        payload = export([(rule, res)])
        assert payload["definitions"] == []
        assert payload["results"] == []
        assert payload["unsupported"][0]["field"] == ["a", "b"]


MAPPED = [
    # check_type, value, rule kwargs, definition, expected parameterValues
    ("is_complete", None, {}, "columnValuesToBeNotNull", {}),
    ("is_unique", None, {}, "columnValuesToBeUnique", {}),
    (
        "is_between",
        [1, 9],
        {},
        "columnValuesToBeBetween",
        {"minValue": "1", "maxValue": "9"},
    ),
    (
        "is_greater_or_equal_than",
        5,
        {},
        "columnValuesToBeBetween",
        {"minValue": "5"},
    ),
    ("is_less_or_equal_than", 5, {}, "columnValuesToBeBetween", {"maxValue": "5"}),
    (
        "is_equal",
        3,
        {},
        "columnValuesToBeBetween",
        {"minValue": "3", "maxValue": "3"},
    ),
    ("is_in_millions", None, {}, "columnValuesToBeBetween", {"minValue": "1000000"}),
    (
        "is_in_billions",
        None,
        {},
        "columnValuesToBeBetween",
        {"minValue": "1000000000"},
    ),
    (
        "is_contained_in",
        ["a", "b"],
        {},
        "columnValuesToBeInSet",
        {"allowedValues": '["a", "b"]', "matchEnum": "true"},
    ),
    (
        "is_in",
        [1, 2],
        {},
        "columnValuesToBeInSet",
        {"allowedValues": "[1, 2]", "matchEnum": "true"},
    ),
    (
        "not_contained_in",
        ["x"],
        {},
        "columnValuesToBeNotInSet",
        {"forbiddenValues": '["x"]'},
    ),
    (
        "not_in",
        ["x"],
        {},
        "columnValuesToBeNotInSet",
        {"forbiddenValues": '["x"]'},
    ),
    (
        "has_min",
        10,
        {},
        "columnValueMinToBeBetween",
        {"minValueForMinInCol": "10", "maxValueForMinInCol": "10"},
    ),
    (
        "has_max",
        10,
        {"tolerance": 0.5},
        "columnValueMaxToBeBetween",
        {"minValueForMaxInCol": "5.0", "maxValueForMaxInCol": "15.0"},
    ),
    (
        "has_mean",
        2,
        {"tolerance": 0.1},
        "columnValueMeanToBeBetween",
        {"minValueForMeanInCol": "1.8", "maxValueForMeanInCol": "2.2"},
    ),
    (
        "has_std",
        0,
        {"tolerance": 0.25},
        "columnValueStdDevToBeBetween",
        {"minValueForStdDevInCol": "-0.25", "maxValueForStdDevInCol": "0.25"},
    ),
    (
        "has_sum",
        100,
        {},
        "columnValuesSumToBeBetween",
        {"minValueForColSum": "100", "maxValueForColSum": "100"},
    ),
]


class TestMapping:
    @pytest.mark.parametrize("check_type,value,kw,definition,expected", MAPPED)
    def test_definition_and_parameter_values(
        self, check_type, value, kw, definition, expected
    ):
        payload = export([rule_and_result(check_type, value=value, **kw)])
        assert payload["unsupported"] == []
        (d,) = payload["definitions"]
        assert d["testDefinition"] == definition
        assert params(d) == expected
        assert d["entityLink"] == f"<#E::table::{TABLE_FQN}::columns::age>"

    def test_parameter_values_are_string_name_value_pairs(self):
        (d,) = export([rule_and_result("is_between", value=[1, 9])])["definitions"]
        assert d["parameterValues"] == [
            {"name": "minValue", "value": "1"},
            {"name": "maxValue", "value": "9"},
        ]

    def test_row_threshold_becomes_percentage_failure_tolerance(self):
        (d,) = export([rule_and_result("is_between", value=[1, 9], threshold=0.9)])[
            "definitions"
        ]
        assert params(d)["threshold"] == "10.0"
        assert params(d)["thresholdUnit"] == "PERCENTAGE"

    def test_full_threshold_adds_no_tolerance(self):
        (d,) = export([rule_and_result("is_between", value=[1, 9])])["definitions"]
        assert "threshold" not in params(d)

    def test_parameterless_check_needs_no_rules(self):
        report = make_report([make_result("is_complete", "email", rule_id="x")])
        payload = OpenMetadataExport(TABLE_FQN).validation(report)
        assert payload["definitions"][0]["testDefinition"] == "columnValuesToBeNotNull"
        assert "parameterValues" not in payload["definitions"][0]
        assert payload["unsupported"] == []

    def test_rules_argument_is_optional_on_every_method(self):
        report = make_report([make_result()])
        exporter = OpenMetadataExport(TABLE_FQN)
        assert len(exporter.test_definitions(report)) == 1
        assert len(exporter.test_results(report)) == 1
        assert len(exporter.validation(report)["definitions"]) == 1

    def test_methods_accept_rules(self):
        rule, res = rule_and_result("is_between", value=[1, 9])
        report = make_report([res])
        exporter = OpenMetadataExport(TABLE_FQN)
        assert len(exporter.test_definitions(report, rules=[rule])) == 1
        assert len(exporter.test_results(report, rules=[rule])) == 1


class TestUnsupported:
    def test_unmapped_check_is_listed_and_skipped(self):
        rule, res = rule_and_result("is_greater_than", value=1)
        payload = export([(rule, res), rule_and_result("is_complete")])
        assert [d["testDefinition"] for d in payload["definitions"]] == [
            "columnValuesToBeNotNull"
        ]
        assert len(payload["results"]) == 1
        (u,) = payload["unsupported"]
        assert u["rule_id"] == rule.id
        assert u["check_type"] == "is_greater_than"
        assert u["field"] == "age"
        assert u["reason"]

    def test_nothing_falls_back_to_not_null(self):
        pairs = [
            rule_and_result("is_greater_than", value=1),
            rule_and_result("has_pattern", value="x"),
            rule_and_result("is_past_date"),
            rule_and_result("satisfies", value="age > 1"),
        ]
        payload = export(pairs)
        assert payload["definitions"] == []
        assert payload["results"] == []
        assert len(payload["unsupported"]) == 4

    def test_parametrised_check_without_rules_is_unsupported(self):
        _, res = rule_and_result("is_between", value=[1, 9])
        payload = OpenMetadataExport(TABLE_FQN).validation(make_report([res]))
        assert payload["definitions"] == []
        assert payload["results"] == []
        assert "rules=" in payload["unsupported"][0]["reason"]

    def test_non_numeric_bounds_are_unsupported(self):
        payload = export([rule_and_result("is_between", value=["a", "z"])])
        assert payload["definitions"] == []
        assert len(payload["unsupported"]) == 1

    def test_strict_raises_listing_the_rules(self):
        rule, res = rule_and_result("is_greater_than", value=1)
        with pytest.raises(ValueError, match=re.escape(rule.id)):
            export([(rule, res)], strict=True)

    def test_strict_passes_when_everything_is_mapped(self):
        payload = export([rule_and_result("is_complete")], strict=True)
        assert payload["unsupported"] == []

    def test_every_manifest_check_type_is_mapped_or_explicitly_unsupported(self):
        from sumeh.exporters.openmetadata import _MAPPINGS, UNSUPPORTED_REASONS

        types = {r["check_type"] for r in json.loads(MANIFEST.read_text())["rules"]}
        assert not types - set(_MAPPINGS) - set(UNSUPPORTED_REASONS)
        assert not set(_MAPPINGS) & set(UNSUPPORTED_REASONS)
        assert not (set(_MAPPINGS) | set(UNSUPPORTED_REASONS)) - types
