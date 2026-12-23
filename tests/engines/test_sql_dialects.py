"""
Dialect-specific constructs of the compiled SQL: filtered aggregates, safe
date parsing and the sample standard deviation (issue: generated SQL must be
valid per dialect and independent of the sqlglot version).
"""

import re

import pytest
import sqlglot

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.registry import row_fail_condition

ALL = [
    "duckdb",
    "bigquery",
    "snowflake",
    "athena",
    "trino",
    "doris",
    "redshift",
    "databricks",
]
FILTER_CLAUSE = {"duckdb", "athena", "trino", "databricks"}
NO_FILTER_CLAUSE = set(ALL) - FILTER_CLAUSE


def _rule(field, check, value=None, filter=None):
    return RuleDefinition(field=field, check_type=check, value=value, filter=filter)


def _sql(rule, dialect, **kw):
    return compile_rules_to_sql([rule], "orders", dialect, **kw)[0]


@pytest.mark.parametrize("dialect", ALL)
def test_filter_clause_only_where_supported(dialect):
    rules = [
        _rule("id", "is_complete", filter="region = 'EU'"),
        _rule("id", "is_unique", filter="region = 'EU'"),
        _rule("x", "has_std", 1, filter="region = 'EU'"),
        _rule("s", "has_cardinality", 1, filter="region = 'EU'"),
    ]
    sql = compile_rules_to_sql(rules, "orders", dialect)[0]
    assert ("FILTER(" in sql.upper().replace(" (", "(")) == (dialect in FILTER_CLAUSE)
    assert sqlglot.parse_one(sql, read=dialect)


@pytest.mark.parametrize(
    "dialect,marker",
    [
        ("bigquery", "IF(region = 'EU'"),
        ("snowflake", "IFF(region = 'EU'"),
        ("redshift", "CASE"),
        ("doris", "CASE"),
    ],
)
def test_conditional_aggregate_form(dialect, marker):
    sql = _sql(_rule("x", "has_sum", 1, filter="region = 'EU'"), dialect)
    assert "FILTER" not in sql.upper()
    assert marker in re.sub(r"\s+", " ", sql)


@pytest.mark.parametrize("dialect", ALL)
def test_count_star_total_has_no_star_inside_conditional(dialect):
    sql = _sql(_rule("id", "is_complete", filter="region = 'EU'"), dialect)
    assert "IFF(region = 'EU', *" not in sql
    assert "IF(region = 'EU', *" not in sql


SAFE_DATE = {
    "bigquery": "SAFE_CAST(dt AS DATE)",
    "duckdb": "TRY_CAST(dt AS DATE)",
    "athena": "TRY_CAST(dt AS DATE)",
    "trino": "TRY_CAST(dt AS DATE)",
    "databricks": "TRY_CAST(dt AS DATE)",
}


@pytest.mark.parametrize("dialect", sorted(SAFE_DATE))
def test_validate_date_format_iso_never_casts_the_raw_column(dialect):
    # ISO is the guarded path of the other date rules (regex + calendar check);
    # only the 10-character prefix inside the guarded branch is cast.
    sql = _sql(_rule("dt", "validate_date_format", "%Y-%m-%d"), dialect)
    assert SAFE_DATE[dialect] not in sql
    assert "[1-9][0-9]{3})-[0-9]{2}-[0-9]{2}" in sql  # ISO regex, year 0001-9999
    assert "SUBSTRING(TRIM(CAST(dt AS" in " ".join(sql.split())  # the prefix


ISO_ROWS = [
    (1, "2024-01-01"),  # valid
    (2, "2024-1-1"),  # single-digit month and day
    (3, "2026/01/15"),  # slashes
    (4, "2024-01-01T25:00:00"),  # time parts are not checked
    (5, "2024-01-01 23:59:60"),  # time parts are not checked
    (6, "2024-02-30"),  # impossible date
    (7, "2024-02-29T10:00:00Z"),  # valid with a time and an offset
    (8, "0000-01-01"),  # year 0000 is not a date
    (9, "0000-02-29"),
    (10, "0001-01-01"),  # first valid date
    (11, "9999-12-31"),  # last valid date
    (12, None),  # missing values pass
]


@pytest.mark.parametrize("value", ["%Y-%m-%d", None, ""])
@pytest.mark.parametrize("dialect", ["duckdb", "redshift"])
def test_validate_date_format_iso_matches_the_date_rules(dialect, value):
    con = duckdb.connect()
    con.execute("CREATE TABLE orders(id INT, dt VARCHAR)")
    con.executemany("INSERT INTO orders VALUES (?, ?)", ISO_ROWS)
    cond = row_fail_condition(_rule("dt", "validate_date_format", value), dialect)
    sql = f"SELECT id FROM orders WHERE {cond.sql(dialect=dialect)} ORDER BY id"
    stmts = sqlglot.transpile(sql, read=dialect, write="duckdb")
    assert [r[0] for r in con.execute(stmts[0]).fetchall()] == [2, 3, 6, 8, 9]


@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize("check", ["is_past_date", "is_date_after", "is_on_monday"])
def test_date_rules_never_use_a_raising_cast(dialect, check):
    cond = row_fail_condition(_rule("dt", check, "2024-01-01"), dialect)
    for cast in cond.find_all(sqlglot.exp.Cast):
        if isinstance(cast, sqlglot.exp.TryCast) or not cast.to.is_type("date"):
            continue
        if isinstance(cast.this, sqlglot.exp.Literal):
            continue  # constant DATE literal
        # a cast of a column value is only allowed inside the ISO guard
        assert dialect in ("redshift", "doris"), (dialect, cond.sql(dialect=dialect))
        assert cast.find_ancestor(sqlglot.exp.Case) is not None
    if dialect in ("redshift", "doris", "snowflake"):
        assert "TRY_CAST" not in cond.sql(dialect=dialect)


@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize(
    "check", ["is_in", "is_contained_in", "not_in", "not_contained_in"]
)
def test_membership_lists_never_contain_null(dialect, check):
    sql = _sql(_rule("s", check, ["a", None, "b"]), dialect)
    assert "NULL IN" not in sql
    assert not re.search(r"IN \([^)]*NULL", sql)
    assert "'a'" in sql
    assert "'b'" in sql


@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize("value", [[], [None]])
def test_empty_membership_list_never_emits_empty_in(dialect, value):
    for check in ("is_in", "not_in"):
        sql = _sql(_rule("s", check, value), dialect)
        assert not re.search(r"IN\s*\(\s*\)", sql)
        sqlglot.parse_one(sql, read=dialect)


@pytest.mark.parametrize("dialect", ALL)
def test_scalar_membership_value_is_rejected(dialect):
    rule = _rule("s", "is_in", "a,b")
    with pytest.raises(ValueError, match="list of values"):
        _sql(rule, dialect)


@pytest.mark.parametrize("dialect", ALL)
def test_has_std_is_sample_estimator(dialect):
    sql = _sql(_rule("x", "has_std", 1), dialect)
    assert "STDDEV_SAMP(x)" in sql
    assert "STDDEV(" not in sql.replace("STDDEV_SAMP(", "")
    assert "STDDEV_POP" not in sql


def test_snowflake_row_fail_condition_is_adapted():
    cond = row_fail_condition(
        _rule("dt", "validate_date_format", "%Y-%m-%d"), "snowflake"
    )
    assert "TRY_TO_DATE" in cond.sql(dialect="snowflake")


# ---------------------------------------------------------------------------
# Execution in DuckDB
# ---------------------------------------------------------------------------

duckdb = pytest.importorskip("duckdb")

ROWS = [
    (1, "2024-03-04", 1.0, "EU"),
    (2, "2024-02-30", 2.0, "EU"),
    (3, "not a date", 4.0, "US"),
    (4, "2024-02-29", 8.0, "EU"),
    (5, "2023-02-29", 16.0, "EU"),
    (6, "2024-13-01", 32.0, "US"),
    (7, None, 64.0, "EU"),
    (8, "2024-04-31", 128.0, "EU"),
    (9, "2100-02-29", 256.0, "EU"),
    (10, "2000-02-29 10:00:00", 512.0, "EU"),
]


def _con():
    con = duckdb.connect()
    con.execute("CREATE TABLE orders(id INT, dt VARCHAR, x DOUBLE, region VARCHAR)")
    con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", ROWS)
    return con


def _run(sql, dialect):
    con = _con()
    out = None
    for stmt in sqlglot.transpile(sql, read=dialect, write="duckdb"):
        out = con.execute(stmt).fetchall()
    return out


GOOD_DATES = {1, 4, 7, 10}  # 7 is NULL: missing values pass


@pytest.mark.parametrize("dialect", ["duckdb", "redshift"])
def test_unparseable_and_impossible_dates_fail_without_raising(dialect):
    rule = _rule("dt", "validate_date_format", "%Y-%m-%d")
    cond = row_fail_condition(rule, dialect).sql(dialect=dialect)
    for stmt in sqlglot.transpile(
        f"SELECT id FROM orders WHERE {cond} ORDER BY id", read=dialect, write="duckdb"
    ):
        failed = {r[0] for r in _con().execute(stmt).fetchall()}
    assert failed == {r[0] for r in ROWS} - GOOD_DATES


def test_redshift_guarded_parse_matches_duckdb_try_cast():
    rule = _rule("dt", "is_date_after", "2000-01-01")
    results = {}
    for dialect in ("duckdb", "redshift"):
        cond = row_fail_condition(rule, dialect).sql(dialect=dialect)
        stmts = sqlglot.transpile(
            f"SELECT id FROM orders WHERE {cond} ORDER BY id",
            read=dialect,
            write="duckdb",
        )
        results[dialect] = _con().execute(stmts[0]).fetchall()
    assert results["redshift"] == results["duckdb"]


def test_filtered_aggregate_and_std_execute_in_duckdb():
    rules = [
        _rule("x", "has_std", 1, filter="region = 'EU'"),
        _rule("id", "is_complete", filter="region = 'EU'"),
    ]
    sql, _ = compile_rules_to_sql(rules, "orders", "duckdb")
    row = _run(sql, "duckdb")[0]
    eu = [r[2] for r in ROWS if r[3] == "EU"]
    mean = sum(eu) / len(eu)
    expected = (sum((v - mean) ** 2 for v in eu) / (len(eu) - 1)) ** 0.5
    assert row[0] == pytest.approx(expected)
    assert row[1] == 1.0
    assert row[3] == len(eu)


@pytest.mark.parametrize("dialect", ["bigquery", "snowflake", "redshift", "doris"])
def test_conditional_aggregate_matches_filter_semantics(dialect):
    """The IF/IFF/CASE form must count exactly what FILTER (WHERE) counts."""
    rules = [
        _rule("x", "has_sum", 1, filter="region = 'EU'"),
        _rule("id", "is_complete", filter="region = 'EU'"),
        _rule("region", "has_cardinality", 1, filter="x > 3"),
    ]
    got = _run(compile_rules_to_sql(rules, "orders", dialect)[0], dialect)
    want = _run(compile_rules_to_sql(rules, "orders", "duckdb")[0], "duckdb")
    assert got == want


GUARDED = ["redshift", "doris", "snowflake"]


@pytest.mark.parametrize("dialect", GUARDED)
def test_guarded_dialects_have_no_try_cast(dialect):
    for check, value in [("validate_date_format", "%Y-%m-%d"), ("is_past_date", None)]:
        sql = _sql(_rule("dt", check, value), dialect)
        assert "TRY_CAST" not in sql.upper()
        assert "SAFE_CAST" not in sql.upper()
        # ISO regex guard, calendar check and the CAST only in the guarded branch
        assert "[1-9][0-9]{3})-[0-9]{2}-[0-9]{2}" in sql
        assert "% 400" in sql
    snow = " ".join(
        _sql(_rule("dt", "validate_date_format", "%Y-%m-%d"), "snowflake").split()
    )
    assert "TRY_TO_DATE( SUBSTRING(TRIM(CAST(SUBSTRING(TRIM(CAST(dt AS" in snow
    assert "'YYYY-MM-DD' )" in snow


# Snowflake's guard uses REGEXP_INSTR, which does not transpile to DuckDB on
# every supported sqlglot version: its SQL is checked above, not executed here.
@pytest.mark.parametrize("dialect", ["redshift", "doris"])
def test_non_iso_text_fails_and_iso_passes(dialect):
    rows = [
        (1, "17-DEC-1980"),
        (2, "12/17/1980"),
        (3, "2024-02-30"),
        (4, "2023-02-29"),
        (5, "2024-02-29"),
        (6, "2000-02-29 10:00:00"),
        (7, "  2024-03-04"),
    ]
    con = duckdb.connect()
    con.execute("CREATE TABLE orders(id INT, dt VARCHAR)")
    con.executemany("INSERT INTO orders VALUES (?, ?)", rows)
    cond = row_fail_condition(_rule("dt", "validate_date_format", "%Y-%m-%d"), dialect)
    sql = f"SELECT id FROM orders WHERE {cond.sql(dialect=dialect)} ORDER BY id"
    stmts = sqlglot.transpile(sql, read=dialect, write="duckdb")
    assert [r[0] for r in con.execute(stmts[0]).fetchall()] == [1, 2, 3, 4]


# validate_date_format honors the format: anchored regex + calendar guard,
# no dialect-specific date parsing

FORMAT_ROWS = [
    (1, "31/12/2024"),
    (2, "29/02/2024"),
    (3, "29/02/2023"),
    (4, "2024-12-31"),
    (5, "31/12/2024 "),
    (6, "00/01/2024"),
    (7, "15/13/2024"),
    (8, "15/06/0000"),
    (9, None),
    (10, "1/2/2024"),
]


# Snowflake's REGEXP_INSTR does not transpile to DuckDB on every supported
# sqlglot version, so only the dialects that run here are executed.
@pytest.mark.parametrize("dialect", ["duckdb", "redshift", "doris"])
def test_custom_date_format_is_honored(dialect):
    con = duckdb.connect()
    con.execute("CREATE TABLE orders(id INT, dt VARCHAR)")
    con.executemany("INSERT INTO orders VALUES (?, ?)", FORMAT_ROWS)
    cond = row_fail_condition(_rule("dt", "validate_date_format", "%d/%m/%Y"), dialect)
    sql = f"SELECT id FROM orders WHERE {cond.sql(dialect=dialect)} ORDER BY id"
    stmts = sqlglot.transpile(sql, read=dialect, write="duckdb")
    assert [r[0] for r in con.execute(stmts[0]).fetchall()] == [3, 4, 5, 6, 7, 8, 10]


@pytest.mark.parametrize("dialect", ALL)
def test_custom_date_format_has_no_cast_outside_the_regex_guard(dialect):
    cond = row_fail_condition(_rule("dt", "validate_date_format", "%Y/%m/%d"), dialect)
    assert not list(cond.find_all(sqlglot.exp.TryCast))
    for cast in cond.find_all(sqlglot.exp.Cast):
        if cast.to.is_type("int"):
            assert cast.find_ancestor(sqlglot.exp.Case) is not None


def test_unsupported_date_format_is_a_configuration_error():
    rule = _rule("dt", "validate_date_format", "%d %b %Y")
    with pytest.raises(ValueError, match="Unsupported directive %b"):
        row_fail_condition(rule, "duckdb")


@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize("filter_", [None, "region = 'EU'"])
@pytest.mark.parametrize(
    ("check", "field"), [("is_complete", "id"), ("are_complete", ["id", "x"])]
)
def test_completeness_has_no_division(dialect, filter_, check, field):
    # A bare COUNT(x) / COUNT(*) raises division by zero on warehouses when
    # the table (or the filter) matches no rows.
    sql = _sql(_rule(field, check, filter=filter_), dialect)
    tree = sqlglot.parse_one(sql, read=dialect)
    assert not list(tree.find_all(sqlglot.exp.Div))
    assert list(tree.find_all(sqlglot.exp.Avg))


@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize("filter_", [None, "region = 'EU'"])
def test_has_sum_is_coalesced_to_zero(dialect, filter_):
    sql = _sql(_rule("x", "has_sum", 1, filter=filter_), dialect)
    tree = sqlglot.parse_one(sql, read=dialect)
    sums = list(tree.find_all(sqlglot.exp.Sum))
    assert sums
    assert all(s.find_ancestor(sqlglot.exp.Coalesce) is not None for s in sums), sql
    # the other aggregates keep NULL for no values
    assert not list(
        sqlglot.parse_one(
            _sql(_rule("x", "has_mean", 1), dialect), read=dialect
        ).find_all(sqlglot.exp.Coalesce)
    )


def test_completeness_and_sum_on_no_matching_rows_in_duckdb():
    rules = [
        _rule("id", "is_complete", filter="region = 'NOWHERE'"),
        _rule("id", "are_complete", filter="region = 'NOWHERE'"),
        _rule("x", "has_sum", 0, filter="region = 'NOWHERE'"),
    ]
    sql, _ = compile_rules_to_sql(rules, "orders", "duckdb")
    row = _run(sql, "duckdb")[0]
    assert row[0] is None  # no rows: resolved as "empty passes"
    assert row[1] is None
    assert row[2] == 0


# ---- satisfies: the condition is SQL in the target engine's dialect ----


def _sat(value):
    return _rule("x", "satisfies", value)


@pytest.mark.parametrize("dialect", ["bigquery", "doris"])
def test_satisfies_backtick_identifiers(dialect):
    sql = _sql(_sat("`my col` > 1"), dialect)
    assert "`my col` > 1" in sql
    assert sqlglot.parse_one(sql, read=dialect)
    assert "`my col` > 1" in row_fail_condition(_sat("`my col` > 1"), dialect).sql(
        dialect=dialect
    )


def test_satisfies_bigquery_regexp_contains_raw_string():
    sql = _sql(_sat("REGEXP_CONTAINS(s, r'a\\d')"), "bigquery")
    assert "REGEXP_CONTAINS" in sql
    assert sqlglot.parse_one(sql, read="bigquery")


def test_satisfies_bigquery_double_quoted_string_is_a_literal():
    cond = row_fail_condition(_sat('s = "it\'s"'), "bigquery")
    literals = [n.this for n in cond.find_all(sqlglot.exp.Literal)]
    assert "it's" in literals
    assert not list(cond.find_all(sqlglot.exp.Identifier)) or all(
        i.name != "it's" for i in cond.find_all(sqlglot.exp.Identifier)
    )


def test_satisfies_duckdb_tilde_regex():
    sql = _sql(_sat("s ~ 'a+'"), "duckdb")
    assert sqlglot.parse_one(sql, read="duckdb")
    assert row_fail_condition(_sat("s ~ 'a+'"), "duckdb") is not None


@pytest.mark.parametrize("dialect", ALL)
def test_satisfies_default_condition_compiles_everywhere(dialect):
    sql = _sql(_sat("amount > 0 AND status <> 'x'"), dialect)
    assert sqlglot.parse_one(sql, read=dialect)


@pytest.mark.parametrize("fn", ["RLIKE(s, 'a')", "REGEXP_LIKE(s, 'a')"])
def test_snowflake_satisfies_regex_keeps_native_anchored_match(fn):
    sql = _sql(_sat(fn), "snowflake")
    assert "REGEXP_INSTR" not in sql.upper()
    assert "RLIKE" in sql.upper() or "REGEXP_LIKE" in sql.upper()
    fail = row_fail_condition(_sat(fn), "snowflake").sql(dialect="snowflake")
    assert "REGEXP_INSTR" not in fail.upper()


def test_snowflake_has_pattern_still_searches():
    sql = _sql(_rule("s", "has_pattern", "a"), "snowflake")
    assert "REGEXP_INSTR" in sql.upper()


# The compiler has no column types: a string value is compiled as a string
# literal and the warehouse decides (implicit cast or error). A number is
# compiled as a number. The rule loaders turn numeric text into numbers.
@pytest.mark.parametrize("dialect", ALL)
@pytest.mark.parametrize(
    "check, literal",
    [("is_greater_than", ">"), ("is_equal", "=")],
)
def test_string_and_numeric_values_compile_to_different_literals(
    dialect, check, literal
):
    as_text = _sql(_rule("amount", check, "10"), dialect)
    as_number = _sql(_rule("amount", check, 10), dialect)
    assert f"amount {literal} '10'" in " ".join(as_text.split())
    assert f"amount {literal} 10" in " ".join(as_number.split())
    assert "'10'" not in as_number


def test_numeric_text_from_a_loader_is_a_number():
    loaded = RuleDefinition.from_dict(
        {"field": "amount", "check_type": "is_greater_than", "value": "10"}
    )
    assert loaded.value == 10
    sql = " ".join(_sql(loaded, "bigquery").split())
    assert "amount > 10" in sql
    assert (
        RuleDefinition(field="amount", check_type="is_equal", value="10").value == "10"
    )
