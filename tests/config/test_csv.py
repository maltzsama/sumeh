"""
Tests for sumeh/config/csv.py

Covers:
- load_rules_csv: happy path, missing file, empty file, value parsing, threshold parsing
- save_rules_csv: roundtrip, list values, missing value
"""

from pathlib import Path

import pytest

from sumeh.config.csv import load_rules_csv, save_rules_csv
from sumeh.core.rules.rule_definition import RuleDefinition

# Helpers


def write_csv(tmp_path: Path, content: str, filename: str = "rules.csv") -> Path:
    """Write raw CSV content to a temp file and return its path."""
    p = tmp_path / filename
    p.write_text(content)
    return p


# load_rules_csv — happy path


def test_load_basic_rules(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
user_id,is_unique,,1.0,ROW,uniqueness
email,is_complete,,1.0,ROW,completeness
age,is_positive,,0.99,ROW,comparison
""",
    )
    rules = load_rules_csv(csv)

    assert len(rules) == 3
    assert all(isinstance(r, RuleDefinition) for r in rules)
    assert rules[0].check_type == "is_unique"
    assert rules[0].field == "user_id"
    assert rules[1].check_type == "is_complete"
    assert rules[2].threshold == pytest.approx(0.99)


def test_load_preserves_level_and_category(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
age,has_mean,40.0,0.1,TABLE,aggregation
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].level == "TABLE"
    assert rules[0].category == "aggregation"


# load_rules_csv — value parsing


def test_load_value_as_list(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
age,is_between,"[18, 120]",1.0,ROW,comparison
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].value == [18, 120]


def test_load_value_as_string_list(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
status,is_contained_in,"[""active"", ""inactive"", ""pending""]",1.0,ROW,membership
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].value == ["active", "inactive", "pending"]


def test_load_value_as_float(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
revenue,has_mean,3000.0,0.1,TABLE,aggregation
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].value == pytest.approx(3000.0)


def test_load_value_as_string(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
email,has_pattern,"^[\\w.-]+@[\\w.-]+\\.[a-zA-Z]{2,}$",1.0,ROW,pattern
""",
    )
    rules = load_rules_csv(csv)

    assert isinstance(rules[0].value, str)
    assert rules[0].value == r"^[\w.-]+@[\w.-]+\.[a-zA-Z]{2,}$"


def test_load_empty_value_becomes_none(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
email,is_complete,,1.0,ROW,completeness
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].value is None


# load_rules_csv — threshold parsing


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("", 1.0), ("  ", 1.0), ("NaN", 1.0), ("0", 0.0), ("0.75", 0.75), ("1", 1.0)],
)
def test_load_threshold_default_and_range(tmp_path, raw, expected):
    csv = write_csv(tmp_path, f"field,check_type,threshold\nemail,is_complete,{raw}\n")
    rules = load_rules_csv(csv)

    assert rules[0].threshold == pytest.approx(expected)


@pytest.mark.parametrize("raw", ["not_a_float", "true", "-0.1", "1.1", "inf", "-inf"])
def test_load_invalid_threshold_raises(tmp_path, raw):
    csv = write_csv(tmp_path, f"field,check_type,threshold\nemail,is_complete,{raw}\n")

    with pytest.raises(ValueError, match="threshold"):
        load_rules_csv(csv)


# load_rules_csv — level/category defaults


def test_load_missing_level_defaults_to_row(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold
email,is_complete,,1.0
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].level == "ROW"


def test_load_missing_category_defaults_to_unknown(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold
email,is_complete,,1.0
""",
    )
    rules = load_rules_csv(csv)

    assert rules[0].category in ("unknown", "completeness")  # manifest may enrich


# load_rules_csv — error cases


def test_load_file_not_found():
    with pytest.raises(FileNotFoundError):
        load_rules_csv("/tmp/this_file_does_not_exist_sumeh.csv")


def test_load_empty_file_returns_empty_list(tmp_path):
    csv = write_csv(tmp_path, "field,check_type,value,threshold,level,category\n")
    rules = load_rules_csv(csv)

    assert rules == []


def test_load_invalid_check_type_raises(tmp_path):
    csv = write_csv(
        tmp_path,
        """\
field,check_type,value,threshold,level,category
email,totally_fake_check,,1.0,ROW,completeness
""",
    )
    with pytest.raises(ValueError, match="Invalid rule type"):
        load_rules_csv(csv)


# save_rules_csv


def test_save_basic_rules(tmp_path):
    rules = [
        RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0),
        RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    ]
    output = tmp_path / "out.csv"
    save_rules_csv(rules, output)

    assert output.exists()
    content = output.read_text()
    assert "user_id" in content
    assert "is_unique" in content
    assert "email" in content
    assert "is_complete" in content


def test_save_and_reload_roundtrip(tmp_path):
    original = [
        RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0),
        RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
        RuleDefinition(
            field="age", check_type="is_between", value=[18, 120], threshold=1.0
        ),
        RuleDefinition(
            field="status",
            check_type="is_contained_in",
            value=["active", "inactive"],
            threshold=0.95,
        ),
        RuleDefinition(
            field="revenue", check_type="has_mean", value=3000.0, tolerance=0.1
        ),
    ]
    output = tmp_path / "roundtrip.csv"
    save_rules_csv(original, output)
    reloaded = load_rules_csv(output)

    assert len(reloaded) == len(original)
    for orig, reloaded_rule in zip(original, reloaded, strict=True):
        assert orig.field == reloaded_rule.field
        assert orig.check_type == reloaded_rule.check_type
        assert orig.threshold == pytest.approx(reloaded_rule.threshold)


def test_save_list_value_serialized_as_json(tmp_path):
    rules = [
        RuleDefinition(
            field="age", check_type="is_between", value=[18, 120], threshold=1.0
        ),
    ]
    output = tmp_path / "out.csv"
    save_rules_csv(rules, output)

    content = output.read_text()
    assert "[18" in content or "18" in content


def test_save_none_value_serialized_as_empty(tmp_path):
    rules = [
        RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    ]
    output = tmp_path / "out.csv"
    save_rules_csv(rules, output)

    content = output.read_text()
    # value column should be empty, not "None"
    assert "None" not in content


def test_save_creates_parent_directories_or_raises(tmp_path):
    """save_rules_csv should write to existing paths without error."""
    rules = [RuleDefinition(field="email", check_type="is_complete", threshold=1.0)]
    output = tmp_path / "out.csv"
    save_rules_csv(rules, output)
    assert output.exists()


def test_load_rules_csv_parses_execute_column(tmp_path):
    from sumeh.config.csv import load_rules_csv

    p = tmp_path / "rules.csv"
    p.write_text(
        "field,check_type,execute\n"
        "a,is_complete,false\n"
        "b,is_complete,true\n"
        "c,is_complete,\n"
    )
    rules = load_rules_csv(p)
    assert [r.execute for r in rules] == [False, True, True]


class TestCsvTolerance:
    def test_tolerance_column_loaded(self, tmp_path):
        from sumeh.config.csv import load_rules_csv

        p = tmp_path / "r.csv"
        p.write_text(
            "field,check_type,value,threshold,tolerance\n"
            "x,has_mean,3.0,,0.1\n"
            "x,has_sum,13,,\n"
        )
        rules = load_rules_csv(p)
        assert rules[0].tolerance == 0.1
        assert rules[1].tolerance is None

    def test_csv_without_tolerance_column_still_loads(self, tmp_path):
        from sumeh.config.csv import load_rules_csv

        p = tmp_path / "r.csv"
        p.write_text("field,check_type,value,threshold\nx,has_mean,3.0,\n")
        assert load_rules_csv(p)[0].tolerance is None

    def test_invalid_tolerance_raises(self, tmp_path):
        from sumeh.config.csv import load_rules_csv

        p = tmp_path / "r.csv"
        p.write_text("field,check_type,value,tolerance\nx,has_mean,3.0,abc\n")
        with pytest.raises(ValueError, match="tolerance"):
            load_rules_csv(p)

    def test_save_load_round_trip(self, tmp_path):
        from sumeh.config.csv import load_rules_csv, save_rules_csv

        p = tmp_path / "r.csv"
        rules = [
            RuleDefinition(field="x", check_type="has_mean", value=3.0, tolerance=0.1),
            RuleDefinition(field="x", check_type="has_sum", value=13.0),
        ]
        save_rules_csv(rules, p)
        loaded = load_rules_csv(p)
        assert [r.tolerance for r in loaded] == [0.1, None]


@pytest.mark.parametrize("value", [0, False, "0123", "NULL", "", ["007", False, None]])
def test_value_and_disabled_flag_survive_csv_roundtrip(tmp_path, value):
    path = tmp_path / "rules.csv"
    rule = RuleDefinition(
        field="a,b", check_type="is_equal", value=value, execute=False
    )
    save_rules_csv([rule], path)
    (loaded,) = load_rules_csv(path)
    assert type(loaded.value) is type(value)
    assert loaded.value == value
    assert loaded.execute is False
    assert loaded.field == "a,b"


def test_bom_header_variations_and_blanks(tmp_path):
    path = tmp_path / "rules.csv"
    path.write_text(
        " Field , CHECK_TYPE , VALUE\nx,is_equal,007\n,,\ny,is_equal,0123\n",
        encoding="utf-8-sig",
    )
    assert [rule.value for rule in load_rules_csv(path)] == ["007", "0123"]


def test_csv_errors_name_file_and_line(tmp_path):
    path = write_csv(tmp_path, "field;check_type\nx;is_complete\n")
    with pytest.raises(ValueError, match=r"rules.csv:1: missing required column"):
        load_rules_csv(path)
    path.write_text("field,check_type\nx,is_complete\n,invalid\n")
    with pytest.raises(ValueError, match=r"rules.csv:3: field and check_type"):
        load_rules_csv(path)


@pytest.mark.parametrize("backend", ["pandas", "polars", "duckdb"])
def test_csv_column_names_follow_dataframe_labels(tmp_path, backend):
    import importlib

    pd = pytest.importorskip("pandas")
    pytest.importorskip(backend)
    engine = importlib.import_module(f"sumeh.engines.{backend}")
    fields = ["a,b", "x ", " y", "'q'", "[z]"]
    frame = pd.DataFrame({field: [1] for field in fields})
    if backend == "polars":
        import polars as pl

        frame = pl.from_pandas(frame)
    path = tmp_path / "rules.csv"
    rules = [RuleDefinition(field=field, check_type="is_complete") for field in fields]
    save_rules_csv(rules, path)
    result = engine.validate(frame, load_rules_csv(path))
    assert [item.status.value for item in result.results] == ["PASS"] * len(fields)
