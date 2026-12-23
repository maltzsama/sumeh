"""
Table references are built with sqlglot, never interpolated (#25).
"""

import re

import duckdb
import pandas as pd
import pytest

from sql_fakes import (
    FakeAthenaClient,
    FakeBQClient,
    FakeConnection,
    FakeDB,
    run_engine,
)
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.duckdb.engine import validate as duckdb_validate
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.identifiers import count_query, table_expr, table_sql

RULES = [RuleDefinition(field="x", check_type="is_positive")]

BAD_NAMES = [
    "orders; DROP TABLE x",
    "orders --x",
    "orders /* c */",
    "(SELECT 1)",
    "",
    "   ",
    "orders WHERE 1=1",
    "orders x",
    "t1, t2",
    "f(x)",
]

# --- helper ---------------------------------------------------------------


@pytest.mark.parametrize(
    "name,dialect,expected",
    [
        ("orders", None, "orders"),
        ("Orders", "snowflake", "Orders"),
        ("sales.orders", "duckdb", "sales.orders"),
        ("cat.sales.orders", "trino", "cat.sales.orders"),
        ('"my table"', "duckdb", '"my table"'),
        ('s."my table"', "duckdb", 's."my table"'),
        ("`proj.ds.tbl`", "bigquery", "`proj.ds.tbl`"),
        ("proj.ds.tbl", "bigquery", "`proj`.`ds`.`tbl`"),
        ("`my table`", "mysql", "`my table`"),
    ],
)
def test_table_sql_accepts_plain_references(name, dialect, expected):
    assert table_sql(name, dialect) == expected


def test_unquoted_names_are_not_force_quoted():
    assert '"' not in table_sql("MixedCase.Orders", "snowflake")


@pytest.mark.parametrize("name", BAD_NAMES)
def test_table_expr_rejects_non_table_references(name):
    with pytest.raises(ValueError, match="table name"):
        table_expr(name, "duckdb")


def test_table_expr_rejects_non_string():
    with pytest.raises(ValueError):
        table_expr(None)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "dialect,expected",
    [
        ("duckdb", 'SELECT COUNT(*) FROM s."my table"'),
        ("snowflake", 'SELECT COUNT(*) FROM s."my table"'),
        ("redshift", 'SELECT COUNT(*) FROM s."my table"'),
        ("trino", 'SELECT COUNT(*) FROM s."my table"'),
        ("athena", 'SELECT COUNT(*) FROM s."my table"'),
        ("bigquery", "SELECT COUNT(*) FROM `s`.`my table`"),
        ("doris", "SELECT COUNT(*) FROM s.`my table`"),
        ("mysql", "SELECT COUNT(*) FROM s.`my table`"),
    ],
)
def test_count_query_per_dialect(dialect, expected):
    name = (
        "s.`my table`" if dialect in ("bigquery", "doris", "mysql") else 's."my table"'
    )
    assert count_query(name, dialect) == expected


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery", "snowflake", "trino"])
def test_compiler_keeps_quoted_names(dialect):
    name = "`my table`" if dialect == "bigquery" else '"my table"'
    sql, _ = compile_rules_to_sql(RULES, name, dialect=dialect)
    assert "my table" in sql


def test_compiler_rejects_injection():
    with pytest.raises(ValueError):
        compile_rules_to_sql(RULES, "t; DROP TABLE x", dialect="duckdb")


# --- real DuckDB ------------------------------------------------------------


def _con():
    con = duckdb.connect(":memory:")
    con.execute("CREATE SCHEMA s")
    con.execute('CREATE TABLE s."my table" AS SELECT 1 AS x UNION ALL SELECT -1')
    return con


@pytest.mark.parametrize("bifurcate", [False, True])
def test_duckdb_quoted_qualified_table(bifurcate):
    report = duckdb_validate(
        's."my table"', RULES, connection=_con(), bifurcate=bifurcate
    )
    assert report.error_message is None
    assert report.total_rows == 2
    assert 's."my table"' in report.generated_sql
    if bifurcate:
        assert report.df_validated is not None


def test_duckdb_injection_in_table_name_is_not_executed():
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE victim AS SELECT 1 AS x")
    con.execute("CREATE TABLE t AS SELECT 1 AS x")
    report = duckdb_validate("t; DROP TABLE victim", RULES, connection=con)
    assert report.error_message
    assert "Invalid table name" in report.error_message
    assert con.execute("SELECT COUNT(*) FROM victim").fetchone()[0] == 1


def test_duckdb_invalid_registered_name_reports_error():
    import pandas as pd

    report = duckdb_validate(
        pd.DataFrame({"x": [1]}), RULES, table_name="t; DROP TABLE x"
    )
    assert "Invalid table name" in report.error_message


# --- warehouses (fake clients) ----------------------------------------------


@pytest.mark.parametrize(
    "module", ["snowflake", "redshift", "trino", "doris", "athena", "bigquery"]
)
def test_warehouse_count_and_rule_queries_use_ast_rendering(module):
    db, report = run_engine(module, RULES)
    assert report.error_message is None
    if module != "bigquery":  # BigQuery reads the row count from table metadata
        assert db.queries[0].startswith("SELECT COUNT(*) FROM ")
    assert all(("; " not in q) for q in db.queries)


def _call(module, table, db):
    if module == "bigquery":
        from unittest.mock import patch

        from sumeh.engines.bigquery import engine as eng

        with patch.object(eng, "bigquery", object()):
            return eng.validate(table, RULES, client=FakeBQClient(db))
    if module == "athena":
        from sumeh.engines.athena import engine as eng

        return eng.validate(
            table,
            RULES,
            client=FakeAthenaClient(db),
            s3_output_location="s3://x/",
            poll_interval=0,
        )
    import importlib

    eng = importlib.import_module(f"sumeh.engines.{module}.engine")
    return eng.validate(table, RULES, FakeConnection(db))


@pytest.mark.parametrize(
    "module", ["snowflake", "redshift", "trino", "doris", "athena", "bigquery"]
)
def test_warehouse_invalid_name_is_error_report_and_sends_nothing(module):
    db = FakeDB()
    report = _call(module, "t; DROP TABLE x", db)
    assert report.error_message
    assert "Invalid table name" in report.error_message
    assert db.queries == []


def test_snowflake_qualified_name_rendering():
    db = FakeDB()
    _call("snowflake", "analytics.public.Users", db)
    assert db.queries[0] == "SELECT COUNT(*) FROM analytics.public.Users"


@pytest.mark.parametrize(
    "name,expected",
    [
        ("my-project-123.analytics.orders", "`my-project-123`.`analytics`.`orders`"),
        ("`my-project-123.analytics.orders`", "`my-project-123.analytics.orders`"),
        ("proj.ds.tbl", "`proj`.`ds`.`tbl`"),
    ],
)
def test_bigquery_always_backtick_quotes(name, expected):
    assert table_sql(name, "bigquery") == expected
    assert count_query(name, "bigquery") == f"SELECT COUNT(*) FROM {expected}"
    sql, _ = compile_rules_to_sql(RULES, name, dialect="bigquery")
    assert f"FROM {expected}" in sql


def test_bigquery_still_rejects_bad_names():
    with pytest.raises(ValueError, match="table name"):
        table_expr("proj.ds.tbl; DROP TABLE x", "bigquery")


@pytest.mark.parametrize("dialect", ["snowflake", "duckdb"])
def test_other_dialects_stay_unquoted(dialect):
    assert table_sql("my_proj.ds.tbl", dialect) == "my_proj.ds.tbl"


def test_bigquery_backticked_name_rendering():
    db = FakeDB()
    _call("bigquery", "`proj.ds.tbl`", db)
    assert db.queries[0].endswith("FROM `proj.ds.tbl`")


# --- pyflink / ddl ----------------------------------------------------------


def test_pyflink_sql_generator():
    from sumeh.engines.pyflink.sql_generator import generate_validation_sql

    assert generate_validation_sql([], "src.`my table`").endswith("FROM src.`my table`")
    with pytest.raises(ValueError):
        generate_validation_sql([], "t; DROP TABLE x")


def test_ddl_schema_is_validated_and_rendered():
    from sumeh.generators.ddl import SQLGenerator

    ddl = SQLGenerator.generate("rules", "postgres", schema="dq")
    assert "CREATE TABLE dq.rules" in ddl
    with pytest.raises(ValueError):
        SQLGenerator.generate("rules", "postgres", schema="dq; DROP TABLE x")


ODD_FIELDS = [
    "a.b",
    'q"q',
    "o'o",
    "a;b",
    "(SELECT 1)",
    "has space",
    "a,b",
    "x ",
    " y",
    "'q'",
    "[z]",
]


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery", "snowflake", "trino"])
@pytest.mark.parametrize("field", ODD_FIELDS)
def test_field_is_one_quoted_identifier_not_parsed_as_sql(field, dialect):
    sql = compile_rules_to_sql(
        [RuleDefinition(field=field, check_type="is_complete")], "t", dialect=dialect
    )[0]
    quote = "`" if dialect == "bigquery" else '"'
    escaped = field.replace(quote, quote * 2) if quote in field else field
    assert f"NOT {quote}{escaped}{quote} IS NULL" in sql


@pytest.mark.parametrize("field", ODD_FIELDS)
def test_duckdb_runs_rules_on_columns_with_odd_names(field):
    con = duckdb.connect()
    quoted = '"' + field.replace('"', '""') + '"'
    con.execute(f"CREATE TABLE t ({quoted} INTEGER)")
    con.execute("INSERT INTO t VALUES (1), (2), (NULL)")
    sql = compile_rules_to_sql(
        [RuleDefinition(field=field, check_type="is_complete")], "t", dialect="duckdb"
    )[0]
    assert con.execute(sql).fetchone()[0] == pytest.approx(2 / 3)


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery", "snowflake", "trino"])
@pytest.mark.parametrize("field", ["email", "Email", "_x1", "área", "ünï", "a$b"])
def test_plain_names_stay_unquoted(field, dialect):
    """Quoting would make them case-sensitive on Snowflake."""
    sql = compile_rules_to_sql(
        [RuleDefinition(field=field, check_type="is_complete")], "t", dialect=dialect
    )[0]
    assert f"NOT {field} IS NULL" in sql


@pytest.mark.parametrize("bifurcate", [False, True])
@pytest.mark.parametrize("field", [*ODD_FIELDS, "área", "a$b"])
def test_duckdb_validates_dataframe_columns_with_odd_names(field, bifurcate):
    df = pd.DataFrame({field: [1, 1, None], "k,1": [1, 2, 3]})
    rules = [
        RuleDefinition(field=field, check_type="is_complete"),
        RuleDefinition(field=field, check_type="is_unique"),
        RuleDefinition(field=field, check_type="is_positive"),
        RuleDefinition(field=[field, "k,1"], check_type="are_unique"),
        RuleDefinition(field="k,1", check_type="is_equal_than", value=field),
        RuleDefinition(field=field, check_type="has_max", value=1),
    ]
    report = duckdb_validate(df, rules, bifurcate=bifurcate)
    assert [r.status.value for r in report.results] == [
        "FAIL",
        "FAIL",
        "PASS",
        "PASS",
        "FAIL",
        "PASS",
    ]
    assert report.results[0].field == field


@pytest.mark.parametrize(
    "dialect",
    ["duckdb", "bigquery", "snowflake", "redshift", "athena", "trino", "doris"],
)
@pytest.mark.parametrize("field", ["order", "ORDER", "select", "group"])
def test_reserved_words_are_quoted(field, dialect):
    rules = [
        RuleDefinition(field=field, check_type="is_complete"),
        RuleDefinition(field=field, check_type="is_unique"),
        RuleDefinition(field=field, check_type="has_pattern", value="a"),
        RuleDefinition(field=field, check_type="is_past_date"),
        RuleDefinition(field="x", check_type="is_equal_than", value=field),
        RuleDefinition(field=field, check_type="has_sum", value=1),
    ]
    for rule in rules:
        sql = compile_rules_to_sql([rule], "t", dialect=dialect)[0]
        mentions = re.findall(rf"(.?)\b{field}\b(?! BY)(.?)", sql)
        assert mentions
        assert {pair for pair in mentions if pair[0] not in ('"', "`")} == set(), sql


@pytest.mark.parametrize("field", ["database", "schema", "view", "left", "date"])
def test_snowflake_keywords_valid_as_columns_stay_unquoted(field):
    """They can be created unquoted, so quoting would miss the upper-case name."""
    rule = RuleDefinition(field=field, check_type="is_complete")
    sql = compile_rules_to_sql([rule], "t", dialect="snowflake")[0]
    assert f"NOT {field} IS NULL" in sql
