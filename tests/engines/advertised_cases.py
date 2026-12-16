"""
Shared data for the tests of the check types that the manifest advertises for
the DataFrame engines: ``validate_date_format``, ``satisfies``, ``has_entropy``
and ``validate_schema``.

The expected numbers are fixed by the specification in
``docs/sumeh/core/rules.md`` and are NOT derived from any engine.
"""

import json
from pathlib import Path

import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

DATA = {
    "id": [1, 2, 3, 4, 5, 6],
    "d": [
        "2024-02-29",
        "2024-02-30",
        "garbage",
        None,
        "2024-01-01T10:00:00",
        "31/12/2024",
    ],
    "x": [1.0, -2.0, None, 5.0, 0.0, 10.0],
    "s": ["a", "b", "a", None, "c", "c"],
    "k": [7, 7, 7, 7, 7, 7],
}

# 2 x 0.4 log2(1/0.4) + 0.2 log2(1/0.2): the entropy of s (a, b, a, c, c)
ENTROPY_S = 1.5219280948873621
ENTROPY_ID = 2.584962500721156  # log2(6)

# name -> (check_type, field, value, extra, pass_rate, failing ids)
# Row-level: pass_rate is the pass rate, failing the ids in _dq_errors.
# Table-level: pass_rate is 1.0 (PASS) or 0.0 (FAIL), failing is None.
CASES = {
    # NULL passes; an ISO date may carry a time; impossible dates fail
    "date_iso": ("validate_date_format", "d", "%Y-%m-%d", {}, 3 / 6, {2, 3, 6}),
    "date_default": ("validate_date_format", "d", None, {}, 3 / 6, {2, 3, 6}),
    "date_dmy": ("validate_date_format", "d", "%d/%m/%Y", {}, 2 / 6, {1, 2, 3, 5}),
    "date_datetime": (
        "validate_date_format",
        "d",
        "%Y-%m-%d %H:%M:%S",
        {},
        1 / 6,
        {1, 2, 3, 5, 6},
    ),
    "date_t_datetime": (
        "validate_date_format",
        "d",
        "%Y-%m-%dT%H:%M:%S",
        {},
        2 / 6,
        {1, 2, 3, 6},
    ),
    # only TRUE passes: FALSE and NULL fail
    "sat_gt": ("satisfies", "x", "x > 0", {}, 3 / 6, {2, 3, 5}),
    "sat_null_ok": ("satisfies", "x", "x IS NULL OR x > 0", {}, 4 / 6, {2, 5}),
    "sat_and_null": ("satisfies", "x", "x > 0 AND s <> 'zz'", {}, 2 / 6, {2, 3, 4, 5}),
    "sat_function": ("satisfies", "s", "UPPER(s) = 'A'", {}, 2 / 6, {2, 4, 5, 6}),
    "sat_between_in": (
        "satisfies",
        "x",
        "x BETWEEN 0 AND 5 AND s IN ('a', 'c')",
        {},
        2 / 6,
        {2, 3, 4, 6},
    ),
    # Shannon entropy in bits of the non-null values
    "entropy_pass": ("has_entropy", "s", ENTROPY_S, {"tolerance": 1e-6}, 1.0, None),
    "entropy_fail": ("has_entropy", "s", 2.0, {}, 0.0, None),
    "entropy_tolerance": ("has_entropy", "s", 1.5, {"tolerance": 0.02}, 1.0, None),
    "entropy_unique": ("has_entropy", "id", ENTROPY_ID, {"tolerance": 1e-6}, 1.0, None),
    "entropy_constant": ("has_entropy", "k", 0.0, {}, 1.0, None),
    "entropy_not_zero": ("has_entropy", "id", 0.0, {}, 0.0, None),
    # the schema of the data
    "schema_match": (
        "validate_schema",
        "*",
        {"id": "integer", "x": "float", "s": "string", "d": "string"},
        {},
        1.0,
        None,
    ),
    "schema_type": ("validate_schema", "*", {"id": "string"}, {}, 0.0, None),
    "schema_missing": ("validate_schema", "*", {"nope": "string"}, {}, 0.0, None),
    "schema_optional": (
        "validate_schema",
        "*",
        {"nope": {"type": "string", "is_optional": True}},
        {},
        1.0,
        None,
    ),
    "schema_json": (
        "validate_schema",
        "*",
        json.dumps({"id": "integer"}),
        {},
        1.0,
        None,
    ),
}

# Check types that the SQL engines (duckdb) do not advertise
TABLE_ONLY_DATAFRAME = {"has_entropy", "validate_schema"}

SPARK_SCHEMA = "id long, d string, x double, s string, k long"


def rule_for(name):
    check, field, value, extra, _, _ = CASES[name]
    return RuleDefinition(
        id=name, field=field, check_type=check, value=value, threshold=1.0, **extra
    )


def failing_ids(bad, rule_id):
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


def check_case(report, bad, name):
    """Assert the one result of ``report`` is the one the specification fixes."""
    _, _, _, _, rate, failing = CASES[name]
    (result,) = report.results
    assert result.status != ValidationStatus.ERROR, result.message
    assert result.pass_rate == pytest.approx(rate)
    expected = ValidationStatus.PASS if rate >= 1.0 else ValidationStatus.FAIL
    assert result.status == expected, result.message
    if bad is not None and failing is not None:
        if failing:
            assert failing_ids(bad, name) == failing
        else:
            assert (bad.count() if hasattr(bad, "toPandas") else len(bad)) == 0


def manifest_rules():
    path = (
        Path(__file__).resolve().parents[2]
        / "sumeh"
        / "core"
        / "rules"
        / "manifest.json"
    )
    return json.loads(path.read_text())["rules"]


# Minimal rule per check type: (field, value). Every check type of the
# manifest needs one, so a new entry cannot be advertised without a test.
SPEC = {
    "is_complete": ("x", None),
    "are_complete": (["x", "y"], None),
    "is_unique": ("id", None),
    "are_unique": (["id", "y"], None),
    "is_primary_key": ("id", None),
    "is_composite_key": (["id", "y"], None),
    "is_equal": ("x", 1.0),
    "is_equal_than": ("x", "y"),
    "is_between": ("x", [0, 10]),
    "is_greater_than": ("x", 0),
    "is_less_than": ("x", 100),
    "is_greater_or_equal_than": ("x", 0),
    "is_less_or_equal_than": ("x", 100),
    "is_positive": ("x", None),
    "is_negative": ("x", None),
    "is_in_millions": ("x", None),
    "is_in_billions": ("x", None),
    "is_contained_in": ("s", ["a", "b"]),
    "not_contained_in": ("s", ["z"]),
    "is_in": ("s", ["a", "b"]),
    "not_in": ("s", ["z"]),
    "has_pattern": ("s", "a"),
    "is_legit": ("s", None),
    "is_today": ("iso", None),
    "is_t_minus_1": ("iso", None),
    "is_t_minus_2": ("iso", None),
    "is_t_minus_3": ("iso", None),
    "is_yesterday": ("iso", None),
    "is_past_date": ("iso", None),
    "is_future_date": ("iso", None),
    "is_date_between": ("iso", ["2020-01-01", "2030-01-01"]),
    "is_date_after": ("iso", "2020-01-01"),
    "is_date_before": ("iso", "2030-01-01"),
    "is_on_weekday": ("iso", None),
    "is_on_weekend": ("iso", None),
    "is_on_monday": ("iso", None),
    "is_on_tuesday": ("iso", None),
    "is_on_wednesday": ("iso", None),
    "is_on_thursday": ("iso", None),
    "is_on_friday": ("iso", None),
    "is_on_saturday": ("iso", None),
    "is_on_sunday": ("iso", None),
    "validate_date_format": ("iso", "%Y-%m-%d"),
    "satisfies": ("x", "x > 0"),
    "has_min": ("x", 1),
    "has_max": ("x", 1),
    "has_sum": ("x", 1),
    "has_mean": ("x", 1),
    "has_std": ("x", 1),
    "has_cardinality": ("x", 1),
    "has_entropy": ("s", 1.0),
    "validate_schema": ("*", {"id": "integer"}),
    # advertised nowhere: only checked to say so
    "all_date_checks": ("iso", None),
    "has_infogain": ("s", 1.0),
}

FRAME = {
    "id": [1, 2, 3, 4],
    "x": [1.0, 2.0, None, 4.0],
    "y": [1.0, 2.0, 3.0, 4.0],
    "s": ["a", "b", "a", None],
    "iso": ["2024-01-02", "2024-01-03", None, "2024-02-29"],
}


def advertised(engines):
    """Every (check_type, engine) pair of the manifest for ``engines``."""
    return [
        pytest.param(rule["check_type"], engine, id=f"{rule['check_type']}-{engine}")
        for rule in manifest_rules()
        for engine in engines
        if engine in rule["engines"]
    ]


def _rule(check_type):
    field, value = SPEC[check_type]
    return RuleDefinition(field=field, check_type=check_type, value=value)


def minimal_rule(check_type):
    field, value = SPEC[check_type]
    return RuleDefinition(field=field, check_type=check_type, value=value)
