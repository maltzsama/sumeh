"""
PyFlink engine: query generation and split(), with and without a Flink runtime.

PyFlink is not installed in CI, so most tests run against stand-in modules and
the generated SQL. The tests at the end run a real local job and are skipped
when pyflink is missing.
"""

import importlib
import sys
import warnings
from datetime import date, datetime
from decimal import Decimal
from types import ModuleType

import pandas as pd
import pytest

import sumeh.engines
from sumeh.core.logic.decimals import align_numbers, is_member
from sumeh.core.rules.rule_definition import RuleDefinition as Rule

ODD_NAMES = ["order id", "a,b", "a.b", "order", "we`ird", "x`) FROM t --"]

NO_ERRORS = "ARRAY_REMOVE(ARRAY[CAST(NULL AS STRING)], CAST(NULL AS STRING))"


def _import(name):
    """Import a pyflink engine module; ``import sumeh`` caches the SQL ones."""
    return importlib.import_module(f"sumeh.engines.pyflink.{name}")


def _sql(rule):
    """The UDF call generated for one rule."""
    sql = _import("sql_generator").generate_validation_sql([rule], "src")
    return sql.split("ARRAY[\n")[1].split("\n    ] as _dq_errors")[0].strip()


# --- quoting and literals -------------------------------------------------


@pytest.mark.parametrize("name", ODD_NAMES)
def test_column_names_are_quoted(name):
    quoted = "`" + name.replace("`", "``") + "`"
    assert _sql(Rule(field=name, check_type="is_complete")) == (
        f"sumeh_check_complete({quoted})"
    )
    assert _sql(Rule(field="x", check_type="is_equal_than", value=name)) == (
        f"sumeh_check_equal_column(`x`, {quoted})"
    )


@pytest.mark.parametrize(
    "check_type,value,expected",
    [
        ("is_equal", "o'k", "sumeh_check_equal(`x`, 'o''k')"),
        ("is_equal", "a\\b", "sumeh_check_equal(`x`, 'a\\b')"),
        ("is_equal", 5, "sumeh_check_equal(`x`, 5)"),
        ("is_equal", date(2024, 1, 2), "sumeh_check_equal(`x`, DATE '2024-01-02')"),
        (
            "is_equal",
            datetime(2024, 1, 2, 3, 4, 5),
            "sumeh_check_equal(`x`, TIMESTAMP '2024-01-02 03:04:05')",
        ),
        (
            "is_greater_than",
            date(2024, 1, 2),
            "sumeh_check_greater(`x`, DATE '2024-01-02')",
        ),
        ("is_greater_than", "1.5", "sumeh_check_greater(`x`, 1.5)"),
        ("is_between", [-1, 2.5], "sumeh_check_between(`x`, -1, 2.5)"),
        ("has_pattern", "^o'k$", "sumeh_check_pattern(`x`, '^o''k$')"),
        (
            "is_contained_in",
            ["a", "b"],
            "sumeh_check_in_list(`x`, '[''a'', ''b'']')",
        ),
        ("not_contained_in", [1, 2], "sumeh_check_not_in_list(`x`, '[1, 2]')"),
        ("is_contained_in", "[1,2]", "sumeh_check_in_list(`x`, '[1,2]')"),
        (
            "is_date_after",
            date(2024, 1, 2),
            "sumeh_check_date_after(`x`, '2024-01-02')",
        ),
        (
            "is_date_before",
            datetime(2024, 1, 2, 3, 4),
            "sumeh_check_date_before(`x`, '2024-01-02')",
        ),
        (
            "is_date_between",
            [date(2024, 1, 1), "2024-'12"],
            "sumeh_check_date_between(`x`, '2024-01-01', '2024-''12')",
        ),
    ],
)
def test_values_are_written_as_literals(check_type, value, expected):
    assert _sql(Rule(field="x", check_type=check_type, value=value)) == expected


@pytest.mark.parametrize(
    "value",
    [["o'k", 'q"q'], ["a\\b", "é\n"], [1, 2.5, None, True], ("a",), {"a"}],
)
def test_membership_list_reaches_the_udf_unchanged(value):
    from sumeh.core.utils import parse_literal_collection

    call = _sql(Rule(field="x", check_type="is_contained_in", value=value))
    literal = call[len("sumeh_check_in_list(`x`, '") : -len("')")]
    assert parse_literal_collection(literal.replace("''", "'")) == tuple(value)


# --- rules left out --------------------------------------------------------

LEFT_OUT = [
    (Rule(field="x", check_type="has_mean", value=1), "table-level"),
    (Rule(field="x", check_type="is_unique"), "not supported"),
    (Rule(field=["x", "y"], check_type="are_complete"), "not supported"),
    (Rule(field=["x", "y"], check_type="is_complete"), "multi-column"),
    (Rule(field="x", check_type="is_positive", filter="x > 0"), "filter"),
    (Rule(field="x", check_type="is_between", value=[1]), "expected [min, max]"),
    (Rule(field="x", check_type="is_between", value=["a", "b"]), "a number"),
    (Rule(field="x", check_type="is_date_between", value="x"), "expected [min, max]"),
    (Rule(field="x", check_type="is_greater_than"), "a number"),
    (Rule(field="x", check_type="is_less_than", value="1); DROP"), "a number"),
    (Rule(field="x", check_type="is_equal"), "invalid value"),
    (Rule(field="x", check_type="is_equal", value=float("nan")), "invalid value"),
    (Rule(field="x", check_type="is_equal", value=pd.NA), "invalid value"),
    (Rule(field="x", check_type="is_equal_than"), "invalid column name"),
    (Rule(field="x", check_type="has_pattern", value="("), "regular expression"),
    (Rule(field="x", check_type="is_contained_in", value="abc"), "literal list"),
    (Rule(field="x", check_type="not_contained_in", value=[date.min]), "a list of"),
]


@pytest.mark.parametrize("rule,reason", LEFT_OUT)
def test_rule_left_out_is_warned_about(rule, reason):
    generate = _import("sql_generator").generate_validation_sql

    with pytest.warns(UserWarning) as caught:
        sql = generate([rule], "src")

    assert len(caught) == 1
    message = str(caught[0].message)
    assert rule.check_type in message
    assert reason in message
    assert sql == f"SELECT *, {NO_ERRORS} as _dq_errors FROM src"


def test_one_warning_names_every_rule_left_out():
    generate = _import("sql_generator").generate_validation_sql
    rules = [rule for rule, _ in LEFT_OUT] + [
        Rule(field="ok", check_type="is_complete")
    ]

    with pytest.warns(UserWarning) as caught:
        sql = generate(rules, "src")

    assert len(caught) == 1
    assert f"left out {len(LEFT_OUT)} rule(s)" in str(caught[0].message)
    assert sql.count("sumeh_check_") == 1


def test_execute_false_is_not_reported():
    generate = _import("sql_generator").generate_validation_sql
    rules = [
        Rule(field="x", check_type="is_unique", execute=False),
        Rule(field="x", check_type="is_positive", execute=False),
    ]

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        sql = generate(rules, "src")

    assert sql == f"SELECT *, {NO_ERRORS} as _dq_errors FROM src"


# --- engine and split() on stand-in pyflink modules -------------------------


class FakeTable:
    def __init__(self, columns, calls=()):
        self.columns = columns
        self.calls = list(calls)

    def get_schema(self):
        return self

    def get_field_names(self):
        return self.columns

    def filter(self, condition):
        assert isinstance(condition, tuple), "PyFlink needs an Expression"
        return FakeTable(self.columns, [*self.calls, ("filter", condition[1])])

    def select(self, *fields):
        assert all(isinstance(f, tuple) for f in fields), "PyFlink needs Expressions"
        names = [f[1] for f in fields]
        return FakeTable(names, [*self.calls, ("select", names)])


class FakeTableEnvironment:
    def __init__(self):
        self.functions = set()

    def drop_temporary_function(self, name):
        self.functions.discard(name)

    def create_temporary_function(self, name, function):
        assert name not in self.functions, f"{name} does already exist"
        self.functions.add(name)

    def sql_query(self, sql):
        self.sql = sql
        return FakeTable(["id", "order id", "_dq_errors"])


@pytest.fixture
def engine(monkeypatch):
    """The engine module, imported against stand-ins for pyflink and its UDFs."""

    def stub(name, **attributes):
        module = ModuleType(name)
        module.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, module)

    expressions = {
        "call_sql": lambda sql: ("sql", sql),
        "col": lambda name: ("col", name),
    }
    stub("pyflink")
    stub("pyflink.table")
    stub("pyflink.table.expressions", **expressions)
    stub("sumeh.engines.pyflink.udfs", get_all_udfs=lambda: {"sumeh_check_x": None})
    for name in ("sumeh.engines.pyflink", "sumeh.engines.pyflink.engine"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.setattr(sumeh.engines, "pyflink", None, raising=False)
    yield importlib.import_module("sumeh.engines.pyflink.engine")
    # monkeypatch only restores what it replaced: drop what was imported here
    for name in ("sumeh.engines.pyflink", "sumeh.engines.pyflink.engine"):
        sys.modules.pop(name, None)


def test_validate_exposes_the_rules_left_out(engine):
    unique = Rule(field="id", check_type="is_unique")
    rules = [unique, Rule(field="id", check_type="is_positive")]

    table_env = FakeTableEnvironment()

    with pytest.warns(UserWarning, match="is_unique on 'id'") as caught:
        result = engine.validate(table_env, rules, "src")

    assert len(caught) == 1
    assert caught[0].filename == __file__
    assert result.unsupported_rules == [(unique, "check type is not supported")]
    assert result.filter(("sql", "x")).unsupported_rules == result.unsupported_rules


def test_validate_twice_on_the_same_environment(engine):
    table_env = FakeTableEnvironment()
    rules = [Rule(field="id", check_type="is_positive")]

    engine.validate(table_env, rules, "src")
    assert engine.validate(table_env, rules, "src").unsupported_rules == []


def test_split_counts_failures_and_drops_the_error_column(engine):
    result = engine.validate(FakeTableEnvironment(), [], "src")

    good, bad = result.split()

    failures = "CARDINALITY(ARRAY_REMOVE(`_dq_errors`, CAST(NULL AS STRING)))"
    assert good.calls == [
        ("filter", f"{failures} = 0"),
        ("select", ["id", "order id"]),
    ]
    assert good.columns == ["id", "order id"]
    assert bad.calls == [("filter", f"{failures} > 0")]
    assert bad.columns == ["id", "order id", "_dq_errors"]


# --- real Flink -------------------------------------------------------------


@pytest.fixture(scope="module", params=["batch", "streaming"])
def flink(request):
    pytest.importorskip("pyflink")
    from pyflink.common import Row
    from pyflink.table import DataTypes as T
    from pyflink.table import EnvironmentSettings, TableEnvironment

    settings = (
        EnvironmentSettings.in_batch_mode()
        if request.param == "batch"
        else EnvironmentSettings.in_streaming_mode()
    )
    env = TableEnvironment.create(settings)
    env.get_config().set("parallelism.default", "1")
    env.get_config().set("python.executable", sys.executable)

    texts = [T.FIELD(name, T.STRING()) for name in ODD_NAMES]
    schema = T.ROW(
        [T.FIELD("id", T.BIGINT()), T.FIELD("d", T.DATE()), *texts]
        + [T.FIELD("s", T.ROW([T.FIELD("x", T.STRING())]))]
    )
    good = ["o'k é\\n"] * len(ODD_NAMES)
    bad = ["other"] * len(ODD_NAMES)
    rows = [
        (1, date(2024, 1, 2), *good, Row("n")),
        (-1, date(2030, 1, 1), *bad, Row("n")),
    ]
    env.create_temporary_view("src", env.from_elements(rows, schema))
    return env


def _rows(table):
    with table.execute().collect() as rows:
        return sorted((list(row) for row in rows), key=lambda row: row[0])


def _validate(env, rules):
    from sumeh.engines import pyflink

    return pyflink.validate(env, rules, "src")


def test_flink_runs_odd_names_and_values(flink):
    value = "o'k é\\n"
    rules = [Rule(field=name, check_type="is_equal", value=value) for name in ODD_NAMES]
    rules += [
        Rule(field="order", check_type="is_equal_than", value="we`ird"),
        Rule(field="a.b", check_type="is_contained_in", value=[value, 'q"']),
        Rule(field="a,b", check_type="not_contained_in", value=["é"]),
        Rule(field="order id", check_type="has_pattern", value="^o'k"),
        Rule(field="d", check_type="is_equal", value=date(2024, 1, 2)),
        Rule(
            field="d", check_type="is_date_between", value=["2024-01-01", "2025-01-01"]
        ),
        Rule(field="id", check_type="is_between", value=[0, 10]),
    ]

    good, bad = _validate(flink, rules).split()

    assert [row[0] for row in _rows(good)] == [1]
    assert [row[0] for row in _rows(bad)] == [-1]
    assert good.get_schema().get_field_names() == ["id", "d", *ODD_NAMES, "s"]
    errors = _rows(bad)[0][-1]
    assert len(errors) == len(rules)
    assert f"not_equal:{value}" in errors


def test_flink_splits_every_row_into_one_side(flink):
    # one passing and one failing rule: the array mixes NULL and text
    rules = [
        Rule(field="id", check_type="is_complete"),
        Rule(field="id", check_type="is_positive"),
    ]

    result = _validate(flink, rules)
    good, bad = result.split()

    assert [row[0] for row in _rows(good)] == [1]
    assert [row[-1] for row in _rows(bad)] == [[None, "not_positive"]]


def test_flink_without_runnable_rules(flink):
    rules = [Rule(field="id", check_type="is_unique")]
    with pytest.warns(UserWarning, match="is_unique"):
        result = _validate(flink, rules)
    good, bad = result.split()

    assert [row[0] for row in _rows(good)] == [-1, 1]
    assert _rows(bad) == []
    assert [row[-1] for row in _rows(result)] == [[], []]


@pytest.mark.parametrize(
    "left,right,equal",
    [
        (0.1, Decimal("0.1"), True),
        (Decimal("0.1"), 0.1, True),
        (0.1, Decimal("0.2"), False),
        (Decimal("0.10"), Decimal("0.1"), True),
        (1, Decimal("1"), True),
        ("a", "a", True),
    ],
)
def test_doubles_and_decimals_compare_by_value(left, right, equal):
    a, b = align_numbers(left, right)
    assert (a == b) is equal


def test_decimal_is_found_among_floats():
    assert is_member(Decimal("0.1"), [0.1, 5])
    assert not is_member(Decimal("0.3"), [0.1, 5])


def test_flink_compares_fractions_and_searches_patterns(flink):
    flink.execute_sql(
        "CREATE TEMPORARY VIEW nums AS SELECT 1 AS id, CAST(0.3 AS DOUBLE) AS f, "
        "CAST(0.3 AS DECIMAL(5, 2)) AS m, 'xxabc' AS s"
    )
    rules = [Rule(field="f", check_type="is_equal_than", value="m")]
    for field in ("f", "m"):
        rules += [
            Rule(field=field, check_type="is_equal", value=0.3),
            Rule(field=field, check_type="is_greater_or_equal_than", value=0.3),
            Rule(field=field, check_type="is_less_or_equal_than", value=0.3),
            Rule(field=field, check_type="is_between", value=[0.3, 0.3]),
            Rule(field=field, check_type="is_in", value=[0.3]),
        ]
    rules.append(Rule(field="s", check_type="has_pattern", value="abc"))
    result = importlib.import_module("sumeh.engines.pyflink").validate(
        flink, rules, "nums"
    )
    assert _rows(result)[0][-1] == [None] * len(rules)
    flipped = [
        Rule(field="f", check_type="is_greater_than", value=0.3),
        Rule(field="f", check_type="not_in", value=[0.3]),
        Rule(field="s", check_type="has_pattern", value="^abc"),
    ]
    result = importlib.import_module("sumeh.engines.pyflink").validate(
        flink, flipped, "nums"
    )
    assert None not in _rows(result)[0][-1]
