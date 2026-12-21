"""
Golden SQL tests.

The SQL generated for a broad rule mix, on every dialect the SQL engines
target, is pinned in ``data/sql_golden.json`` (recorded with sqlglot 27). The
suite must pass on every supported sqlglot major, so a rendering difference is
accepted only when both strings parse to the same AST in the target dialect
(quoting, casing and parenthesization changes). Anything else is a semantic
difference and fails.

Regenerate the fixture with ``python tests/engines/test_sql_golden.py``.
"""

import json
from pathlib import Path

import pytest
import sqlglot

from sumeh.core import clock
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.identifiers import count_query, table_sql
from sumeh.engines.sql_core.registry import row_fail_condition
from sumeh.generators.ddl import SQLGenerator
from sumeh.generators.transpiler import transpile

GOLDEN = Path(__file__).parent / "data" / "sql_golden.json"
# The committed SQL includes this date in the relative-date predicates.
GOLDEN_TODAY = "2026-12-16"

DIALECTS = [
    "duckdb",
    "bigquery",
    "snowflake",
    "athena",
    "trino",
    "doris",
    "redshift",
    "databricks",
]

TABLES = [
    "orders",
    "sales.orders",
    "cat.sales.orders",
    '"Sales"."Orders"',
    "`my-proj.sales.orders`",
    "bad name; DROP",
]

RULE_SPECS = [
    ("id", "is_complete", None),
    (["id", "name"], "are_complete", None),
    ("id", "is_unique", None),
    (["id", "name"], "are_unique", None),
    ("amount", "is_positive", None),
    ("amount", "is_negative", None),
    ("amount", "is_greater_than", 10),
    ("amount", "is_less_than", 1000.5),
    ("amount", "is_greater_or_equal_than", 0),
    ("amount", "is_less_or_equal_than", 99),
    ("amount", "is_equal", 5),
    ("amount", "is_in_millions", None),
    ("amount", "is_in_billions", None),
    ("amount", "is_between", [1, 100]),
    ("a", "is_equal_than", "b"),
    ("status", "is_contained_in", ["a", "b", "c"]),
    ("status", "not_contained_in", ["x", "y"]),
    ("email", "has_pattern", r"^[a-z]+@[a-z]+\.com$"),
    ("email", "is_legit", None),
    ("amount", "satisfies", "amount > 0 AND status <> 'x'"),
    ("dt", "is_today", None),
    ("dt", "is_yesterday", None),
    ("dt", "is_t_minus_2", None),
    ("dt", "is_t_minus_3", None),
    ("dt", "is_past_date", None),
    ("dt", "is_future_date", None),
    ("dt", "is_on_weekday", None),
    ("dt", "is_on_weekend", None),
    ("dt", "is_on_monday", None),
    ("dt", "is_on_sunday", None),
    ("dt", "is_date_between", ["2024-01-01", "2024-12-31"]),
    ("dt", "is_date_after", "2024-01-01"),
    ("dt", "is_date_before", "2025-01-01"),
    ("dt", "validate_date_format", "%Y-%m-%d"),
    ("amount", "has_min", 1),
    ("amount", "has_max", 100),
    ("amount", "has_sum", 5000),
    ("amount", "has_mean", 50),
    ("amount", "has_std", 3),
    ("status", "has_cardinality", 4),
]

FILTER = "region = 'EU' AND amount IS NOT NULL"


def _rules(with_filter: bool = False):
    out = []
    for field, check, value in RULE_SPECS:
        out.append(
            RuleDefinition(
                field=field,
                check_type=check,
                value=value,
                filter=FILTER if with_filter else None,
            )
        )
    return out


def _try(fn, *args):
    try:
        return fn(*args)
    except Exception as exc:  # recorded so error behaviour is pinned too
        return f"ERROR:{type(exc).__name__}"


def build_cases() -> dict:
    with clock.frozen_today(GOLDEN_TODAY):
        return _build_cases()


def _build_cases() -> dict:
    cases: dict = {}
    rules = _rules()
    filtered = _rules(with_filter=True)
    for d in DIALECTS:
        for i, rule in enumerate(rules):
            sql, _ = compile_rules_to_sql([rule], "orders", dialect=d)
            cases[f"compile|{d}|{rule.check_type}|{i}"] = sql
        cases[f"compile_all|{d}"] = compile_rules_to_sql(rules, "sales.orders", d)[0]
        cases[f"compile_filtered|{d}"] = compile_rules_to_sql(
            filtered, "sales.orders", d, global_filter="dt >= '2024-01-01'"
        )[0]
        for t in TABLES:
            cases[f"table_sql|{d}|{t}"] = _try(table_sql, t, d)
            cases[f"count_query|{d}|{t}"] = _try(count_query, t, d)
            cases[f"compile_table|{d}|{t}"] = _try(
                lambda *a: compile_rules_to_sql(*a)[0], rules[:3], t, d
            )
        for i, rule in enumerate(rules):
            cond = row_fail_condition(rule, d)
            if cond is not None:
                cases[f"fail_cond|{d}|{rule.check_type}|{i}"] = cond.sql(dialect=d)
    ddl_options = {
        "bigquery": [
            {},
            {"partition_by": "DATE(created_at)", "cluster_by": ["a", "b"]},
        ],
        "snowflake": [{}, {"cluster_by": ["a", "b"]}],
        "redshift": [{}, {"distkey": "id", "sortkey": ["a", "b"]}],
        "athena": [{}, {"location": "s3://bucket/it's", "format": "PARQUET"}],
        "databricks": [
            {},
            {"partition_by": ["a"], "location": "s3://b/p"},
            {"cluster_by": ["b"]},
        ],
        "mysql": [{}, {"engine": "InnoDB"}],
    }
    for d in SQLGenerator.SUPPORTED_DIALECTS:
        for tbl in SQLGenerator.list_tables():
            for j, kw in enumerate(ddl_options.get(d, [{}])):
                cases[f"ddl|{d}|{tbl}|{j}"] = SQLGenerator.generate(
                    tbl, d, schema="my_schema", **kw
                )
    for src, dst, sql in [
        ("mysql", "postgres", "SELECT * FROM users LIMIT 10"),
        ("postgres", "bigquery", "SELECT a::int, COALESCE(b, 0) FROM t"),
        ("snowflake", "duckdb", "SELECT IFF(a > 1, 'x', 'y') FROM t"),
    ]:
        cases[f"transpile|{src}|{dst}|{sql}"] = transpile(sql, src, dst)
    return cases


def _dialect_of(key: str):
    parts = key.split("|")
    return parts[2] if parts[0] == "transpile" else parts[1]


def _split_ddl(text: str):
    """CREATE TABLE statement, then the option lines appended by sumeh."""
    head, sep, tail = text.rpartition("\n)")
    return (head + sep, tail) if sep else (text, "")


def _parse(kind: str, text: str, dialect: str):
    if kind == "table_sql":
        return sqlglot.parse_one(text, into=sqlglot.exp.Table, dialect=dialect)
    if kind == "ddl":
        # DDL is parsed in the dialect it was rendered for
        return sqlglot.parse(text, dialect=dialect)
    return sqlglot.parse(text, dialect=dialect)


def _unquoted(text: str, dialect: str):
    statements = sqlglot.parse(text, dialect=dialect)
    for statement in statements:
        for ident in statement.find_all(sqlglot.exp.Identifier):
            ident.set("quoted", False)
    return statements


def _same_ast(key: str, got: str, want: str) -> bool:
    kind = key.split("|")[0]
    dialect = _dialect_of(key)
    if got.startswith("ERROR:") or want.startswith("ERROR:"):
        return False
    try:
        if kind == "ddl":
            (hg, tg), (hw, tw) = _split_ddl(got), _split_ddl(want)
            if tg.replace('"', "").replace("`", "") != tw.replace('"', "").replace(
                "`", ""
            ):
                return False
            got, want = hg, hw
            # Whether a column name needs quoting (e.g. ``execute``) is
            # a per-version, per-dialect keyword decision, not a semantic one.
            return _unquoted(got, dialect) == _unquoted(want, dialect)
        if kind == "fail_cond":
            return sqlglot.parse_one(got, dialect=dialect) == sqlglot.parse_one(
                want, dialect=dialect
            )
        return _parse(kind, got, dialect) == _parse(kind, want, dialect)
    except Exception:
        return False


_SAMPLE = f"""
    CREATE SCHEMA IF NOT EXISTS sales;
    CREATE TABLE orders AS
    SELECT * FROM (VALUES
        (1, 'ann', 10.0, 5, 5, 'a', 'x@y.com', 'EU', '{GOLDEN_TODAY}'),
        (2, 'bob', -3.5, 1, 2, 'b', 'bad', 'EU', '2024-03-04'),
        (3, NULL, 250.0, 7, 7, 'z', NULL, 'US', '2025-01-01'),
        (3, 'cy', 1000000.0, 2, 3, 'c', 'q@w.com', NULL, 'not a date'),
        (NULL, 'dee', 0.0, 4, 4, NULL, 'a@b.com', 'EU', NULL),
        (6, 'eve', 99.0, 9, 8, 'x', 'e@e.com', 'EU', '2024-12-31 10:00:00')
    ) AS t(id, name, amount, a, b, status, email, region, dt);
    CREATE TABLE sales.orders AS SELECT * FROM orders;
"""


def _run_in_duckdb(sql: str, dialect: str, kind: str):
    """Execute ``sql`` (written for ``dialect``) in DuckDB and return the rows."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute(_SAMPLE)
    if kind == "fail_cond":
        sql = f"SELECT {sql} FROM orders"
    rows = []
    for statement in sqlglot.transpile(sql, read=dialect, write="duckdb"):
        rows = con.execute(statement).fetchall()
    return [
        tuple(round(v, 9) if isinstance(v, float) else v for v in row) for row in rows
    ]


def _same_result(key: str, got: str, want: str) -> bool:
    """
    Results-based equivalence for compiled SQL that renders differently.

    ``got`` must return the same rows as the pinned SQL, or the same rows as
    the DuckDB rendering of the identical case (the dialect-independent
    oracle, used where a newer sqlglot fixed a rendering the old one got
    wrong). Both are run in DuckDB after transpiling from the target dialect.
    """
    kind = key.split("|")[0]
    if kind not in ("compile", "compile_all", "compile_filtered", "fail_cond"):
        return False
    dialect = _dialect_of(key)
    oracle_key = key.replace(f"|{dialect}", "|duckdb", 1)
    try:
        actual = _run_in_duckdb(got, dialect, kind)
    except Exception:
        return False
    for sql, sql_dialect in (
        (want, dialect),
        (CURRENT.get(oracle_key), "duckdb"),
    ):
        try:
            if sql and actual == _run_in_duckdb(sql, sql_dialect, kind):
                return True
        except Exception:
            continue
    return False


GOLDEN_CASES = json.loads(GOLDEN.read_text()) if GOLDEN.exists() else {}
CURRENT = build_cases() if GOLDEN_CASES else {}


@pytest.mark.parametrize("key", sorted(GOLDEN_CASES))
def test_golden_sql(key):
    got, want = CURRENT[key], GOLDEN_CASES[key]
    if got == want:
        return
    assert _same_ast(key, got, want) or _same_result(key, got, want), (
        f"semantic SQL difference for {key}:\n{got}\n!=\n{want}"
    )


# Generated SQL for rules must not depend on the installed sqlglot at all.
_BYTE_IDENTICAL = ("compile", "compile_all", "compile_filtered", "fail_cond")


@pytest.mark.parametrize(
    "key", sorted(k for k in GOLDEN_CASES if k.split("|")[0] in _BYTE_IDENTICAL)
)
def test_rule_sql_is_byte_identical_across_sqlglot_versions(key):
    assert CURRENT[key] == GOLDEN_CASES[key]


def test_golden_covers_all_cases():
    assert set(GOLDEN_CASES) == set(CURRENT)
    assert len(GOLDEN_CASES) > 500


if __name__ == "__main__":
    GOLDEN.write_text(json.dumps(build_cases(), indent=1, sort_keys=True) + "\n")
    print("wrote", GOLDEN)
