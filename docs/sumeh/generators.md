# DDL Generator & Transpiler

Sumeh provides cross-dialect DDL generation for creating `rules` and `schema_registry` tables across 17 database systems, as well as a standalone SQL transpiler, all powered by SQLGlot.

## Overview

The `SQLGenerator` class automatically generates `CREATE TABLE` statements optimized for each database dialect, handling differences in:

- **Data types** (VARCHAR vs STRING vs TEXT)
- **Auto-increment** (SERIAL vs AUTO_INCREMENT vs IDENTITY)
- **Constraints** and indexing
- **Dialect-specific optimizations** (partitioning, clustering, distribution keys)

## Supported Dialects

`SQLGenerator.list_dialects()` returns the 17 supported dialects: athena, bigquery, clickhouse, databricks, duckdb, hive, mysql, oracle, postgres, presto, redshift, snowflake, spark, sqlite, teradata, trino and tsql (the aliases `postgresql`, `mssql` and `sqlserver` are accepted).

Types and defaults are translated to each dialect. The auto-increment clause is not: several outputs (BigQuery and Athena among them) keep `AUTO_INCREMENT`, so review the DDL before running it. These dialects also accept extra keyword arguments:

| Dialect | Options |
|---------|---------|
| **BigQuery** | `partition_by`, `cluster_by` |
| **Snowflake** | `cluster_by` |
| **Redshift** | `distkey`, `sortkey` |
| **Athena** | `location`, `format` |
| **MySQL** | `engine` |
| **Databricks** | `partition_by`, `cluster_by`, `location` (emits `USING DELTA`; `partition_by` and `cluster_by` cannot be combined) |

Passing an option the chosen dialect does not support raises `ValueError` instead of being silently dropped.

## Table Schemas

### Rules Table
Stores data quality validation rules with metadata. The generator will adapt the `PRIMARY KEY` and data types based on the requested dialect.

```sql
CREATE TABLE rules (
    id            INTEGER PRIMARY KEY,
    environment   VARCHAR(50)  NOT NULL,
    source_type   VARCHAR(50)  NOT NULL,
    database_name VARCHAR(255) NOT NULL,
    catalog_name  VARCHAR(255),
    schema_name   VARCHAR(255),
    table_name    VARCHAR(255) NOT NULL,
    field         VARCHAR(255) NOT NULL,
    level         VARCHAR(100) NOT NULL,
    category      VARCHAR(100) NOT NULL,
    check_type    VARCHAR(100) NOT NULL,
    value         TEXT,
    threshold     FLOAT        DEFAULT 1.0,
    tolerance     FLOAT,
    rule_id       VARCHAR(255),
    filter        TEXT,
    execute       BOOLEAN      DEFAULT TRUE,
    created_at    TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    updated_at    TIMESTAMP
);

```

### Schema Registry Table

Stores expected schema definitions for validation:

```sql
CREATE TABLE schema_registry (
    id            INTEGER PRIMARY KEY,
    environment   VARCHAR(50)  NOT NULL,
    source_type   VARCHAR(50)  NOT NULL,
    database_name VARCHAR(255) NOT NULL,
    catalog_name  VARCHAR(255),
    schema_name   VARCHAR(255),
    table_name    VARCHAR(255) NOT NULL,
    field         VARCHAR(255) NOT NULL,
    data_type     VARCHAR(100) NOT NULL,
    nullable      BOOLEAN      DEFAULT TRUE,
    max_length    INTEGER,
    comment       TEXT,
    created_at    TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    updated_at    TIMESTAMP
);

```

## DDL Generation Examples

### Basic Generation

```python
from sumeh.generators import SQLGenerator

# Generate rules table for PostgreSQL
ddl = SQLGenerator.generate(table="rules", dialect="postgres")
print(ddl)

# Generate both tables for MySQL
ddl = SQLGenerator.generate(table="all", dialect="mysql", schema="dq")
print(ddl)

```

### Advanced Features

#### BigQuery with Optimization

```python
# Partitioned and clustered table
ddl = SQLGenerator.generate(
    table="rules",
    dialect="bigquery",
    schema="prod_dq",
    partition_by="DATE(created_at)",
    cluster_by=["table_name", "environment"]
)

```

#### Athena external storage

```python
ddl = SQLGenerator.generate(
    table="schema_registry",
    dialect="athena",
    schema="dq",
    location="s3://data-lake/schema-registry/",
    format="PARQUET",
)

```

---

## SQL Transpiler

Sumeh exposes its internal AST-based SQL transpiler as a standalone utility. You can use it to translate any SQL query between dialects safely.

```python
from sumeh.generators import transpile

sql = "SELECT * FROM users WHERE created_at >= CURRENT_DATE - 7"

# Transpile from PostgreSQL to BigQuery
bq_sql = transpile(sql, from_dialect="postgres", to_dialect="bigquery")
print(bq_sql)

```

---

## CLI Integration

Generate DDL directly from the command line:

```bash
# Generate PostgreSQL DDL
sumeh ddl rules --dialect postgres

# Generate schema registry for BigQuery
sumeh ddl schema_registry --dialect bigquery

# Both tables, written to a file
sumeh ddl all --dialect mysql --output schema.sql

```

---

## API Reference

::: sumeh.generators.ddl

::: sumeh.generators.transpiler
