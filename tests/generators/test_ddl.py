"""
Tests for sumeh/generators/ddl.py

Covers:
- SQLGenerator.generate()
- SQLGenerator._generate_table_ddl()
- SQLGenerator._apply_dialect_customizations()
- SQLGenerator.list_dialects()
- SQLGenerator.list_tables()
"""

import sqlite3
from contextlib import closing

import pytest

from sumeh.generators.ddl import SQLGenerator

# list_dialects / list_tables


class TestListMethods:
    def test_list_dialects_returns_list(self):
        result = SQLGenerator.list_dialects()
        assert isinstance(result, list)

    def test_list_dialects_sorted(self):
        result = SQLGenerator.list_dialects()
        assert result == sorted(result)

    def test_list_dialects_contains_common(self):
        dialects = SQLGenerator.list_dialects()
        for d in ["postgres", "bigquery", "snowflake", "duckdb", "mysql"]:
            assert d in dialects

    def test_list_tables_returns_list(self):
        result = SQLGenerator.list_tables()
        assert isinstance(result, list)

    def test_list_tables_contains_rules(self):
        assert "rules" in SQLGenerator.list_tables()

    def test_list_tables_contains_schema_registry(self):
        assert "schema_registry" in SQLGenerator.list_tables()

    def test_list_tables_sorted(self):
        result = SQLGenerator.list_tables()
        assert result == sorted(result)


# generate() — basic


class TestGenerate:
    def test_returns_string(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert isinstance(result, str)

    def test_result_not_empty(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert len(result) > 0

    def test_contains_create_table(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert "CREATE TABLE" in result.upper()

    def test_contains_table_name(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert "rules" in result.lower()

    def test_schema_registry_table(self):
        result = SQLGenerator.generate("schema_registry", "postgres")
        assert "schema_registry" in result.lower()

    def test_all_generates_both_tables(self):
        result = SQLGenerator.generate("all", "postgres")
        assert "rules" in result.lower()
        assert "schema_registry" in result.lower()

    def test_all_separates_with_blank_line(self):
        result = SQLGenerator.generate("all", "postgres")
        assert "\n\n" in result

    def test_with_schema_prefix(self):
        result = SQLGenerator.generate("rules", "postgres", schema="dq")
        assert "dq" in result

    def test_unknown_table_raises(self):
        with pytest.raises(ValueError, match="Unknown table"):
            SQLGenerator.generate("nonexistent_table", "postgres")

    def test_unknown_dialect_raises(self):
        with pytest.raises(ValueError, match="Unknown dialect"):
            SQLGenerator.generate("rules", "nonexistent_dialect_xyz")

    def test_error_message_includes_available_dialects(self):
        with pytest.raises(ValueError) as exc_info:
            SQLGenerator.generate("rules", "nonexistent_dialect_xyz")
        assert "postgres" in str(exc_info.value)

    def test_error_message_includes_available_tables(self):
        with pytest.raises(ValueError) as exc_info:
            SQLGenerator.generate("nonexistent_table", "postgres")
        assert "rules" in str(exc_info.value)


# generate() — dialects


class TestGenerateDialects:
    @pytest.mark.parametrize(
        "dialect",
        [
            "postgres",
            "mysql",
            "duckdb",
            "sqlite",
            "snowflake",
            "bigquery",
            "redshift",
            "athena",
            "trino",
            "spark",
        ],
    )
    def test_dialect_produces_output(self, dialect):
        result = SQLGenerator.generate("rules", dialect)
        assert isinstance(result, str)
        assert len(result) > 0

    def test_postgresql_alias_works(self):
        result = SQLGenerator.generate("rules", "postgresql")
        assert isinstance(result, str)
        assert len(result) > 0

    def test_mssql_alias_works(self):
        result = SQLGenerator.generate("rules", "mssql")
        assert isinstance(result, str)

    def test_sqlserver_alias_works(self):
        result = SQLGenerator.generate("rules", "sqlserver")
        assert isinstance(result, str)

    def test_dialects_produce_different_output(self):
        pg = SQLGenerator.generate("rules", "postgres")
        bq = SQLGenerator.generate("rules", "bigquery")
        # Different dialects should produce at least somewhat different SQL
        assert pg != bq


# generate() — columns present


class TestGenerateColumns:
    def test_rules_table_has_check_type_column(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert "check_type" in result

    def test_rules_table_has_field_column(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert "field" in result

    def test_rules_table_has_threshold_column(self):
        result = SQLGenerator.generate("rules", "postgres")
        assert "threshold" in result

    def test_schema_registry_has_data_type_column(self):
        result = SQLGenerator.generate("schema_registry", "postgres")
        assert "data_type" in result

    def test_schema_registry_has_nullable_column(self):
        result = SQLGenerator.generate("schema_registry", "postgres")
        assert "nullable" in result


# _apply_dialect_customizations


class TestDialectCustomizations:
    def test_bigquery_partition_by(self):
        result = SQLGenerator.generate("rules", "bigquery", partition_by="created_at")
        assert "PARTITION BY" in result
        assert "created_at" in result

    def test_bigquery_cluster_by(self):
        result = SQLGenerator.generate(
            "rules", "bigquery", cluster_by=["environment", "table_name"]
        )
        assert "CLUSTER BY" in result
        assert "environment" in result

    def test_snowflake_cluster_by(self):
        result = SQLGenerator.generate("rules", "snowflake", cluster_by=["environment"])
        assert "CLUSTER BY" in result

    def test_redshift_distkey(self):
        result = SQLGenerator.generate("rules", "redshift", distkey="id")
        assert "DISTKEY" in result
        assert "id" in result

    def test_redshift_sortkey(self):
        result = SQLGenerator.generate("rules", "redshift", sortkey=["created_at"])
        assert "SORTKEY" in result

    def test_athena_location(self):
        result = SQLGenerator.generate(
            "rules", "athena", location="s3://my-bucket/sumeh/"
        )
        assert "LOCATION" in result
        assert "s3://" in result

    def test_athena_format(self):
        result = SQLGenerator.generate("rules", "athena", format="PARQUET")
        assert "PARQUET" in result

    def test_mysql_engine(self):
        result = SQLGenerator.generate("rules", "mysql", engine="InnoDB")
        assert "InnoDB" in result

    def test_no_options_no_extra_lines(self):
        result = SQLGenerator.generate("rules", "postgres")
        # Should not have dangling option lines
        assert "PARTITION BY" not in result
        assert "DISTKEY" not in result


def test_rules_table_has_tolerance_column():
    result = SQLGenerator.generate("rules", "postgres")
    assert "tolerance" in result


# Databricks options and unsupported-option handling


class TestDatabricksOptions:
    def test_partition_by_and_location(self):
        result = SQLGenerator.generate(
            "rules",
            "databricks",
            schema="dq",
            partition_by="created_at",
            location="s3://b/p",
        )
        assert "USING DELTA" in result
        assert "PARTITIONED BY (created_at)" in result
        assert "LOCATION 's3://b/p'" in result

    def test_cluster_by(self):
        result = SQLGenerator.generate(
            "rules", "databricks", schema="dq", cluster_by=["check_type", "field"]
        )
        assert "USING DELTA" in result
        assert "CLUSTER BY (check_type, field)" in result
        assert "PARTITIONED BY" not in result

    def test_partition_and_cluster_conflict(self):
        with pytest.raises(ValueError, match="PARTITIONED BY and CLUSTER BY"):
            SQLGenerator.generate(
                "rules", "databricks", partition_by="created_at", cluster_by=["x"]
            )

    def test_location_is_escaped(self):
        result = SQLGenerator.generate("rules", "databricks", location="s3://b/it's")
        assert "LOCATION 's3://b/it\\'s'" in result

    def test_all_tables(self):
        result = SQLGenerator.generate("all", "databricks", partition_by="created_at")
        assert result.count("PARTITIONED BY (created_at)") == 2


class TestUnsupportedOptions:
    @pytest.mark.parametrize(
        "dialect,option,value",
        [
            ("postgres", "partition_by", "created_at"),
            ("postgres", "location", "s3://b/p"),
            ("snowflake", "partition_by", "created_at"),
            ("snowflake", "location", "s3://b/p"),
            ("bigquery", "distkey", "id"),
            ("redshift", "cluster_by", ["id"]),
            ("athena", "cluster_by", ["id"]),
            ("mysql", "format", "PARQUET"),
            ("databricks", "distkey", "id"),
            ("duckdb", "engine", "InnoDB"),
        ],
    )
    def test_raises(self, dialect, option, value):
        with pytest.raises(ValueError, match=option):
            SQLGenerator.generate("rules", dialect, **{option: value})

    def test_unknown_option_raises(self):
        with pytest.raises(ValueError, match="bogus"):
            SQLGenerator.generate("rules", "bigquery", bogus=1)

    def test_empty_values_are_ignored(self):
        SQLGenerator.generate("rules", "postgres", partition_by=None, cluster_by=[])

    def test_aliases_use_canonical_dialect(self):
        with pytest.raises(ValueError, match="partition_by"):
            SQLGenerator.generate("rules", "postgresql", partition_by="x")


# id column, column types and reserved names per dialect

ID_COLUMNS = {
    "athena": "id INT",
    "bigquery": "id INT64 PRIMARY KEY NOT ENFORCED",
    "clickhouse": "id Int32 PRIMARY KEY",
    "databricks": "id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY",
    "duckdb": "id INT PRIMARY KEY",
    "hive": "id INT PRIMARY KEY DISABLE NOVALIDATE",
    "mysql": "id INT PRIMARY KEY AUTO_INCREMENT",
    "oracle": "id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY",
    "postgres": "id INT GENERATED BY DEFAULT AS IDENTITY NOT NULL PRIMARY KEY",
    "presto": "id INTEGER NOT NULL",
    "redshift": "id INTEGER IDENTITY(1, 1) NOT NULL PRIMARY KEY",
    "snowflake": "id INT PRIMARY KEY AUTOINCREMENT",
    "spark": "id INT NOT NULL",
    "sqlite": "id INTEGER PRIMARY KEY AUTOINCREMENT",
    "teradata": "id INTEGER NOT NULL GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY",
    "trino": "id INTEGER NOT NULL",
    "tsql": "id INTEGER PRIMARY KEY IDENTITY",
}


def _lines(table, dialect):
    ddl = SQLGenerator.generate(table, dialect)
    return [line.strip().rstrip(",") for line in ddl.splitlines()]


@pytest.mark.parametrize("table", SQLGenerator.list_tables())
@pytest.mark.parametrize("dialect", SQLGenerator.list_dialects())
def test_id_column_per_dialect(dialect, table):
    assert ID_COLUMNS[dialect] in _lines(table, dialect)


@pytest.mark.parametrize(
    "dialect,table,line",
    [
        ("athena", "rules", "environment VARCHAR(50)"),
        ("athena", "rules", "threshold DOUBLE"),
        ("presto", "rules", "threshold DOUBLE"),
        ("bigquery", "rules", "created_at DATETIME DEFAULT CURRENT_DATETIME()"),
        ("clickhouse", "rules", "environment String"),
        ("clickhouse", "rules", "value Nullable(String)"),
        ("oracle", "rules", '"LEVEL" VARCHAR2(100) NOT NULL'),
        ("oracle", "schema_registry", '"COMMENT" CLOB'),
        ("teradata", "rules", '"value" CLOB'),
        ("teradata", "rules", '"execute" BYTEINT DEFAULT 1'),
        ("teradata", "schema_registry", '"comment" CLOB'),
        ("tsql", "rules", "[execute] BIT DEFAULT 1"),
    ],
)
def test_column_is_valid_for_the_dialect(dialect, table, line):
    assert line in _lines(table, dialect)


def test_databricks_enables_column_defaults():
    ddl = SQLGenerator.generate("rules", "databricks")
    assert "'delta.feature.allowColumnDefaults' = 'supported'" in ddl


@pytest.mark.parametrize("table", SQLGenerator.list_tables())
def test_duckdb_ddl_runs(table):
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.execute(SQLGenerator.generate(table, "duckdb"))


@pytest.mark.parametrize("table", SQLGenerator.list_tables())
def test_sqlite_ddl_generates_ids(table):
    columns = SQLGenerator.TABLE_SCHEMAS[table]
    required = [c for c, d in columns.items() if "NOT NULL" in d]
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(SQLGenerator.generate(table, "sqlite"))
        marks = ", ".join("?" * len(required))
        db.execute(
            f"INSERT INTO {table} ({', '.join(required)}) VALUES ({marks})",
            ["x"] * len(required),
        )
        assert db.execute(f"SELECT id FROM {table}").fetchone() == (1,)


def test_generation_failure_is_not_hidden():
    # Used to return untranspiled DDL, without the option, instead of raising.
    with pytest.raises((TypeError, ValueError, AttributeError)):
        SQLGenerator.generate("rules", "redshift", distkey=5)
