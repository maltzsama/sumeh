# DDL Generator & Transpiler

Sumeh provides cross-dialect DDL generation for creating `rules` and `schema_registry` tables across 17+ database systems, as well as a standalone SQL transpiler, all powered by SQLGlot.

## Overview

The `SQLGenerator` class automatically generates `CREATE TABLE` statements optimized for each database dialect, handling differences in:

- **Data types** (VARCHAR vs STRING vs TEXT)
- **Auto-increment** (SERIAL vs AUTO_INCREMENT vs IDENTITY)
- **Constraints** and indexing
- **Dialect-specific optimizations** (partitioning, clustering, distribution keys)

## Supported Dialects

| Dialect | Status | Auto-increment | Schema Support | Advanced Features |
|---------|--------|----------------|----------------|-----------------|
| **PostgreSQL** | ✅ Full | SERIAL | ✅ | Indexes, constraints |
| **MySQL** | ✅ Full | AUTO_INCREMENT | ✅ | Engine selection, charset |
| **BigQuery** | ✅ Full | ❌ | ✅ | Partitioning, clustering |
| **Snowflake** | ✅ Full | AUTOINCREMENT | ✅ | Clustering keys |
| **Databricks** | ✅ Full | ❌ | ✅ | Delta Lake, Z-ordering |
| **Redshift** | ✅ Full | IDENTITY | ✅ | DISTKEY, SORTKEY |
| **DuckDB** | ✅ Full | INTEGER | ✅ | Fast analytics |
| **SQLite** | ✅ Full | AUTOINCREMENT | ❌ | Embedded use |
| **Athena** | ✅ Full | ❌ | ✅ | External tables, S3 |
| **Oracle** | ✅ Full | SEQUENCE | ✅ | Enterprise features |
| **Teradata** | ✅ Full | IDENTITY | ✅ | MPP architecture |
| **Trino/Presto** | ✅ Full | ❌ | ✅ | Federated queries |
| **ClickHouse** | ✅ Full | ❌ | ✅ | Columnar OLAP |
| **Hive** | ✅ Full | ❌ | ✅ | Hadoop ecosystem |
| **Spark SQL** | ✅ Full | ❌ | ✅ | Distributed processing |
| **TSQL** | ✅ Full | IDENTITY | ✅ | SQL Server/Azure SQL |
| **Apache Drill** | ✅ Basic | ❌ | ✅ | Schema-free queries |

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

#### Databricks Delta Lake

```python
# Unity Catalog with Delta optimizations
ddl = SQLGenerator.generate(
    table="schema_registry",
    dialect="databricks",
    schema="main.dq",
    partition_by="environment",
    cluster_by=["table_name", "field"],
    location="s3://data-lake/schema-registry/"
)

```

---

## SQL Transpiler

Sumeh v2.0 exposes its internal AST-based SQL transpiler as a standalone utility. You can use it to translate any SQL query between dialects safely.

```python
from sumeh.generators import transpile

sql = "SELECT * FROM users WHERE created_at >= CURRENT_DATE - 7"

# Transpile from PostgreSQL to BigQuery
bq_sql = transpile(sql, from_dialect="postgres", to_dialect="bigquery")
print(bq_sql)

```

---

## Dialect-Specific Features Supported

### Cloud Data Warehouses

* **BigQuery**: Partitioning, clustering, nested/repeated fields
* **Snowflake**: Clustering keys, time travel, zero-copy cloning
* **Redshift**: Distribution keys, sort keys, columnar compression
* **Databricks**: Delta Lake, Z-ordering, Unity Catalog integration

### Traditional Databases

* **PostgreSQL**: Advanced indexing, constraints, extensions
* **MySQL**: Storage engines (InnoDB, MyISAM), charset selection

### Analytics Engines

* **DuckDB**: Columnar storage, vectorized execution
* **Athena**: External tables, Parquet/ORC optimization
* **Presto/Trino**: Federated queries, connector-specific optimizations

---

## CLI Integration

Generate DDL directly from the command line:

```bash
# Generate PostgreSQL DDL
sumeh ddl generate --table rules --dialect postgres

# Generate schema registry for BigQuery
sumeh ddl generate --table schema_registry --dialect bigquery

# Save to file
sumeh ddl generate --table rules --dialect mysql > schema.sql

```

---

## API Reference

::: sumeh.generators.ddl

::: sumeh.generators.transpiler
