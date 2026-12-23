[![Python Version](https://img.shields.io/badge/python-3.11%2B-blue.svg?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Build Status](https://github.com/maltzsama/sumeh/actions/workflows/ci.yml/badge.svg)](https://github.com/maltzsama/sumeh/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg?logo=open-source-initiative&logoColor=white)](https://opensource.org/licenses/Apache-2.0)
[![Coverage](https://codecov.io/gh/maltzsama/sumeh/branch/main/graph/badge.svg)](https://codecov.io/gh/maltzsama/sumeh)
[![Downloads](https://img.shields.io/pypi/dm/sumeh?logo=pypi&logoColor=white)](https://pypi.org/project/sumeh/)
[![PyPI Version](https://img.shields.io/pypi/v/sumeh?color=blue&logo=pypi&logoColor=white)](https://pypi.org/project/sumeh/)
[![Version](https://img.shields.io/github/v/release/maltzsama/sumeh?color=blue&label=version&logo=github)](https://github.com/maltzsama/sumeh/releases)

# <h1 style="display: flex; align-items: center; gap: 0.5rem;"><img src="https://raw.githubusercontent.com/maltzsama/sumeh/refs/heads/main/docs/img/sumeh.svg" alt="Logo" style="height: 40px; width: auto; vertical-align: middle;" /> <span>Sumeh DQ</span> </h1>

**Unified Data Quality Validation Framework**



*One API. Fifty-plus rules. Thirteen engines. Zero compromise.*

[Documentation](https://maltzsama.github.io/sumeh/) · [PyPI](https://pypi.org/project/sumeh/) · [Changelog](https://github.com/maltzsama/sumeh/blob/main/CHANGELOG.md)

---
## Why Sumeh?

Every data quality framework eventually forces you to make a choice:

- Great Expectations gives you a rich ecosystem, but with suites, checkpoints, and a data context to manage — it's a platform, not a library.
- Soda pushes you toward SodaCL and SodaCloud; the open-source layer is progressively thinner.
- pandera is excellent for schema and type validation, but stops there — no aggregation rules, no SQL engines, no row tagging.
- cuallee introduced the clean API that inspired Sumeh, but covers fewer engines and has no SQL generation, no profiler, and no OpenMetadata integration.

Sumeh's position is different: it is a **library**, not a platform. It does one thing — run validation rules against data — and it does it across every major engine with the same API and the same return type.

| | **Sumeh** | Great Expectations | Soda Core | pandera | cuallee |
| --- | :---: | :---: | :---: | :---: | :---: |
| Unified API across engines | ✅ | ❌ | ❌ | ❌ | ✅ |
| Engines | 13 | ~8 | ~6 | 2 | ~7 |
| SQL AST generation (no string concat) | ✅ | ❌ | ❌ | N/A | ❌ |
| Row-level bifurcation | ✅ | ❌ | ❌ | ❌ | ❌ |
| Open SQL mode (generate without executing) | ✅ | ❌ | ❌ | N/A | ❌ |
| Data profiler built-in | ✅ | ✅ | ✅ | ❌ | ❌ |
| OpenMetadata export (no SDK) | ✅ | ❌ | ❌ | ❌ | ❌ |
| PySpark row-level bifurcation without `.collect()` | ✅ | ❌ | ❌ | N/A | ❌ |
| Zero mandatory config files | ✅ | ❌ | ✅ | ✅ | ✅ |
| `pip install sumeh` and go | ✅ | ❌ | ✅ | ✅ | ✅ |

> Comparison reflects public documentation as of mid-2025. Corrections welcome.

---

## What is Sumeh?

Data quality validation is a solved problem — until you have to run the same checks on Pandas today, migrate to PySpark next quarter, and push results to BigQuery in production. Every engine has its own API, its own quirks, and its own way of breaking.

Sumeh provides a single, consistent interface that compiles to whatever engine is underneath. You define rules once. You run them everywhere.

```python
import duckdb as duckdb_lib
import pandas as pd
import polars as pl

from sumeh import duckdb, pandas, polars
from sumeh.core.rules.rule_definition import RuleDefinition

df = pd.DataFrame({
    "user_id": [1, 2, 3, 4],
    "email": ["a@x.com", "b@x.com", None, "not-an-email"],
    "age": [25, 40, 17, 130],
    "status": ["active", "inactive", "pending", "banned"],
    "revenue": [48_000.0, 52_000.0, 50_000.0, 49_000.0],
})

rules = [
    RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0),
    RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    RuleDefinition(field="email", check_type="has_pattern", value=r"^[\w.-]+@[\w.-]+\.[a-zA-Z]{2,}$"),
    RuleDefinition(field="age", check_type="is_between", value=[18, 120]),
    RuleDefinition(field="status", check_type="is_contained_in", value=["active", "inactive", "pending"]),
    RuleDefinition(field="revenue", check_type="has_mean", value=50_000.0, tolerance=0.1),
]

# Same rules, same report type, different engine underneath
report = pandas.validate(df, rules)
report = polars.validate(pl.from_pandas(df), rules)

con = duckdb_lib.connect()
con.register("orders", df)
report = duckdb.validate("orders", rules, connection=con)

print(f"Pass rate: {report.pass_rate:.2%}")  # 33.33%: 2 of 6 rules pass on this sample
print(f"Failed:    {len(report.failed)} / {len(report.results)} rules")

good_df, bad_df = pandas.validate(df, rules).split()  # clean rows and quarantined rows
```

Warehouse engines take a table reference and a client or connection instead of a DataFrame:

<!-- skip-test: needs BigQuery credentials -->
```python
from google.cloud import bigquery as bq
from sumeh import bigquery

client = bq.Client(project="my-project")
report = bigquery.validate("my-project.my_dataset.orders", rules, client=client)
```

Field semantics are in [Defining Rules](#defining-rules); the report (`pass_rate`, `ok`, `skipped`, `error_message`) is described in [The ValidationReport](#the-validationreport).

---

## Table of Contents

- [Why Sumeh?](#why-sumeh)
- [What is Sumeh?](#what-is-sumeh)
- [Table of Contents](#table-of-contents)
- [Installation](#installation)
- [Quickstart](#quickstart)
- [Engines](#engines)
  - [Batch DataFrame Engines](#batch-dataframe-engines)
  - [SQL Engines](#sql-engines)
  - [Streaming \& ML Engines](#streaming--ml-engines)
- [Validation Rules](#validation-rules)
  - [Completeness](#completeness)
  - [Uniqueness](#uniqueness)
  - [Numeric \& Comparison](#numeric--comparison)
  - [Membership](#membership)
  - [Pattern](#pattern)
  - [Date](#date)
  - [Custom SQL](#custom-sql)
  - [Aggregations *(Table-level)*](#aggregations-table-level)
  - [Schema](#schema)
- [Defining Rules](#defining-rules)
  - [Baseline](#baseline-compare-with-a-previous-run)
  - [Column names](#column-names)
  - [Loading from CSV](#loading-from-csv)
- [The ValidationReport](#the-validationreport)
- [Bifurcation](#bifurcation)
- [Open SQL Mode](#open-sql-mode)
- [Schema Validation](#schema-validation)
  - [Schema Registry DDL](#schema-registry-ddl)
  - [Extract and Validate](#extract-and-validate)
  - [As a rule](#as-a-rule)
- [Data Profiling](#data-profiling)
- [OpenMetadata Integration](#openmetadata-integration)
- [SQL DDL Generator](#sql-ddl-generator)
- [CLI](#cli)
- [Architecture](#architecture)
  - [Design Decisions](#design-decisions)
- [Upgrading to 3.5](#upgrading-to-35)
  - [Column names in 3.5](#column-names-in-35)
  - [Other behavior changes](#other-behavior-changes)
  - [Requirements](#requirements)
- [Migrating from v1.x](#migrating-from-v1x)
  - [Import pattern](#import-pattern)
  - [Rule class](#rule-class)
  - [Working with results](#working-with-results)
  - [cuallee](#cuallee)
- [Loading Rules from Databases](#loading-rules-from-databases)
  - [PostgreSQL / MySQL (via Pandas \& SQLAlchemy)](#postgresql--mysql-via-pandas--sqlalchemy)
  - [BigQuery (via Google Cloud Client)](#bigquery-via-google-cloud-client)
  - [DuckDB (Native)](#duckdb-native)
  - [Passing Rules to the Engine](#passing-rules-to-the-engine)
  - [Rules table DDL](#rules-table-ddl)
- [Contributing](#contributing)
  - [Releasing](#releasing)
- [License](#license)

---

## Installation

```bash
# Core (Pandas is included by default)
pip install sumeh

# Batch DataFrame Engines
pip install "sumeh[polars]"     # Polars
pip install "sumeh[pyspark]"    # Apache Spark
pip install "sumeh[dask]"       # Dask

# SQL Engines
pip install "sumeh[duckdb]"     # DuckDB
pip install "sumeh[bigquery]"   # Google BigQuery
pip install "sumeh[snowflake]"  # Snowflake
pip install "sumeh[redshift]"   # Amazon Redshift
pip install "sumeh[athena]"     # Amazon Athena
pip install "sumeh[trino]"      # Trino
pip install "sumeh[doris]"      # Apache Doris

# Streaming & ML Engines
pip install "sumeh[pyflink]"    # Apache Flink
pip install "sumeh[ray]"        # Ray Data

# Example: Installing multiple engines at once
pip install "sumeh[polars,duckdb,bigquery]"

```

**Requirements:** Python 3.11+ (3.11, 3.12, 3.13, 3.14 and 3.15 are supported; 3.10 reached end of life and is no longer supported).

**Engine availability on the newest Python versions.** Last verified by dependency resolution against wheels only:

| Python | Engines |
|--------|---------|
| 3.11 - 3.14 | all extras install from wheels (`pyspark` and `pyflink` are source distributions) |
| 3.15 | all extras install except `ray`, which has no cp315 wheels yet (the Ray engine tests are skipped when Ray is not installed). `lz4`, pulled in by the `dask` and `trino` extras, has no cp315 wheel and is built from source. |

---

## Quickstart

```python
import pandas as pd

from sumeh import pandas as sumeh_pandas
from sumeh.core.rules.rule_definition import RuleDefinition

df = pd.read_csv("customers.csv")

rules = [
    RuleDefinition(field="customer_id", check_type="is_unique", threshold=1.0),
    RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    RuleDefinition(field="age", check_type="is_positive", threshold=0.99),
    RuleDefinition(field="country", check_type="is_contained_in", value=["BR", "US", "DE", "FR"]),
    RuleDefinition(field="revenue", check_type="has_mean", value=3_500.0, tolerance=0.15),
]

report = sumeh_pandas.validate(df, rules)

# Summary
print(f"Pass rate: {report.pass_rate:.2%}")
for r in report.failed:
    print(f"  x [{r.check_type}] {r.field}: {r.message}")

# Annotated DataFrame (_dq_errors column added per row)
annotated = report.df

# Split into clean and quarantine
good_df, bad_df = report.split()
bad_df.to_csv("quarantine_customers.csv", index=False)
```

---

## Engines

Sumeh ships **thirteen engines** across three tiers, plus `sql_core`, the compiler the SQL engines share. Every engine exposes a `validate()` function; what differs is the arguments (a DataFrame, a table name plus a connection, ...), listed in the tables below. All of them return a `ValidationReport` except PyFlink (see [Streaming & ML Engines](#streaming--ml-engines)).

### Batch DataFrame Engines

| Engine | Import | Bifurcation | Notes |
|--------|--------|:-----------:|-------|
| **Pandas** | `from sumeh import pandas` | ✅ | Boolean mask bifurcation |
| **Polars** | `from sumeh import polars` | ✅ | Rust-powered; `list.len()` bifurcation |
| **PySpark** | `from sumeh import pyspark` | ✅ | `fail_condition` Column expressions; row flagging never collects ids |
| **Dask** | `from sumeh import dask` | — | Out-of-core parallel computing; validation only, no `.split()` |

### SQL Engines

All SQL engines share the `sql_core` compiler. Queries are built as SQLGlot AST and compiled to the target dialect at call time.

| Engine | Import | Bifurcation | Notes |
|--------|--------|:-----------:|-------|
| **DuckDB** | `from sumeh import duckdb` | ✅ | Embedded; in-process SQL bifurcation with `bifurcate=True` |
| **BigQuery** | `from sumeh import bigquery` | — | Pushes compiled SQL to BQ |
| **Snowflake** | `from sumeh import snowflake` | — | Aggregation mode |
| **Redshift** | `from sumeh import redshift` | — | Aggregation mode |
| **Athena** | `from sumeh import athena` | — | Serverless S3 queries |
| **Trino** | `from sumeh import trino` | — | Distributed SQL federation |
| **Apache Doris** | `from sumeh import doris` | — | Real-time OLAP |
| **Generic SQL** | `from sumeh import sql_core` | — | Shared compiler; query generation without execution (not counted as an engine) |

### Streaming & ML Engines

| Engine | Import | Notes |
|--------|--------|-------|
| **PyFlink** | `from sumeh import pyflink` | Unbounded streams; row-level rules only |
| **Ray Data** | `from sumeh import ray` | ML/AI pipelines; row-level rules only |

Neither engine runs table-level rules (`has_mean`, `has_cardinality`, etc.), which need the full dataset, and neither supports rule `filter`s. Both also lack uniqueness rules, `validate_date_format` and `satisfies`; Ray Data lacks `is_equal_than` and PyFlink lacks `are_complete`.

- **Ray Data** returns a `ValidationReport` with `ERROR` for the rules it cannot run. It has no annotated DataFrame, so `report.df` is `None`.
- **PyFlink** returns a `ValidatedFlinkTable` (the input table plus a `_dq_errors` column), not a `ValidationReport`. Rules it cannot run (including rules with a `filter` or an invalid `value`) are left out of the query: a single `UserWarning` names them, and `result.unsupported_rules` lists them as `(rule, reason)`. `result.split()` returns the rows that passed (without `_dq_errors`) and the rows that failed.

Each engine has its own `validate()` signature, because the data lives in different places:

| Engine | Call |
|--------|------|
| Pandas, Polars, PySpark, Dask | `validate(df, rules)` |
| Ray Data | `validate(ds, rules)` with a `ray.data.Dataset` |
| PyFlink | `validate(table_env, rules, table_name)` with a `StreamTableEnvironment`; returns a `ValidatedFlinkTable`, and you handle execution and sinks |
| DuckDB | `validate(df, rules, connection=None, table_name="dataset", bifurcate=False)`; `df` is a DataFrame, a DuckDB relation, or a string read as a table name (`connection` required). A file works as `"data.csv"` or, with a directory, quoted: `"'data/orders.parquet'"` |
| BigQuery | `validate(table_id, rules, client=None, project_id=None, location=None)` |
| Snowflake, Redshift, Trino, Doris | `validate(table_name, rules, connection)` with a DB-API connection |
| Athena | `validate(table_name, rules, client, s3_output_location, database="default", poll_interval=1, max_wait=300)` with a boto3 Athena client |

<!-- skip-test: needs warehouse credentials and clusters -->
```python
from sumeh import athena, bigquery, doris, pyflink, ray, redshift, snowflake, trino

bigquery.validate("project.dataset.orders", rules, client=bq_client)
snowflake.validate("analytics.public.orders", rules, connection=sf_conn)
redshift.validate("public.orders", rules, connection=rs_conn)
trino.validate("hive.default.orders", rules, connection=trino_conn)
doris.validate("db.orders", rules, connection=doris_conn)
athena.validate("orders", rules, client=athena_client, s3_output_location="s3://bucket/athena/", database="analytics")
ray.validate(ray_dataset, rules)
pyflink.validate(table_env, rules, table_name="events")
```

#### Dask: object columns holding bool, Decimal or mixed values

Dask converts object columns to strings when it builds the frame (`dataframe.convert-string`, on by default), so a column of `bool` or `Decimal` values reaches Sumeh as text and numeric rules cannot see the real values. Sumeh cannot undo this. Build the frame with the option off:

```python
import dask
import dask.dataframe as dd
import pandas as pd
from decimal import Decimal
from sumeh import dask as sumeh_dask
from sumeh.core.rules.rule_definition import RuleDefinition

pdf = pd.DataFrame({"amount": [Decimal("1.1"), Decimal("2.5")]})

with dask.config.set({"dataframe.convert-string": False}):
    ddf = dd.from_pandas(pdf, npartitions=2)

report = sumeh_dask.validate(
    ddf, [RuleDefinition(field="amount", check_type="has_sum", value=3.6)]
)
```

Numeric rules (`is_equal` with a number, comparisons, `is_between`, `is_positive`, `is_negative`, `is_in_millions`, `is_in_billions`, `has_sum`, `has_mean`, `has_min`, `has_max`, `has_std`) on a string-typed Dask column return an `ERROR` that names this option, instead of a silently wrong result.

---

## Validation Rules

Sumeh ships **54 rules** across 9 categories. The single source of truth is
`sumeh/core/rules/manifest.json`; the tables below mirror it.

**Engine coverage:**

| Group | Engines | Row rules | Table rules |
| --- | --- | :---: | :---: |
| **Core** | Pandas · PySpark · Polars · DuckDB · Dask · BigQuery | ✅ | ✅ |
| **SQL** | Snowflake · Redshift · Athena · Trino · Doris | ✅ | ✅ |
| **Streaming** | PyFlink · Ray Data | ✅ most row-level rules | ❌ |

In the tables below, **core** is the first group, **SQL** the second and **stream** the third. A `⚠️` note names the only engines of a group that run the rule.

### Completeness

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `is_complete` | Checks that field has no null values | ROW | core ✅ · SQL ✅ · stream ✅ |
| `are_complete` | Checks that multiple fields have no null values | ROW | core ✅ · SQL ✅ · stream ⚠️ Ray only |

### Uniqueness

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `is_unique` | Checks that field values are unique | ROW | core ✅ · SQL ✅ · stream — |
| `are_unique` | Checks that combination of fields is unique | ROW | core ✅ · SQL ✅ · stream — |
| `is_primary_key` | Alias for is_unique *(alias: `is_unique`)* | ROW | core ✅ · SQL ✅ · stream — |
| `is_composite_key` | Alias for are_unique *(alias: `are_unique`)* | ROW | core ✅ · SQL ✅ · stream — |

### Numeric & Comparison

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `is_equal` | Checks if value equals specified threshold | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_equal_than` | Checks if value equals another column | ROW | core ✅ · SQL ✅ · stream ⚠️ PyFlink only |
| `is_between` | Checks if value is within range | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_greater_than` | Checks if value > threshold | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_less_than` | Checks if value < threshold | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_greater_or_equal_than` | Checks if value >= threshold | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_less_or_equal_than` | Checks if value <= threshold | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_positive` | Checks if value > 0 | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_negative` | Checks if value < 0 | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_in_millions` | Checks if value >= 1,000,000 | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_in_billions` | Checks if value >= 1,000,000,000 | ROW | core ✅ · SQL ✅ · stream ✅ |

### Membership

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `is_contained_in` | Checks if value in allowed list | ROW | core ✅ · SQL ✅ · stream ✅ |
| `not_contained_in` | Checks if value not in disallowed list | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_in` | Alias for is_contained_in *(alias: `is_contained_in`)* | ROW | core ✅ · SQL ✅ · stream ✅ |
| `not_in` | Alias for not_contained_in *(alias: `not_contained_in`)* | ROW | core ✅ · SQL ✅ · stream ✅ |

### Pattern

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `has_pattern` | Checks if value matches regex pattern | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_legit` | Checks if value is non-null and non-whitespace | ROW | core ✅ · SQL ✅ · stream ✅ |

### Date

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `is_today` | Checks if date equals today | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_t_minus_1` | Checks if date equals yesterday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_t_minus_2` | Checks if date equals 2 days ago | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_t_minus_3` | Checks if date equals 3 days ago | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_yesterday` | Alias for is_t_minus_1 *(alias: `is_t_minus_1`)* | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_past_date` | Checks if date is before today | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_future_date` | Checks if date is after today | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_date_between` | Checks if date is within range | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_date_after` | Checks if date is after specified date | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_date_before` | Checks if date is before specified date | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_weekday` | Checks if date falls on Monday-Friday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_weekend` | Checks if date falls on Saturday-Sunday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_monday` | Checks if date is Monday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_tuesday` | Checks if date is Tuesday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_wednesday` | Checks if date is Wednesday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_thursday` | Checks if date is Thursday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_friday` | Checks if date is Friday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_saturday` | Checks if date is Saturday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `is_on_sunday` | Checks if date is Sunday | ROW | core ✅ · SQL ✅ · stream ✅ |
| `validate_date_format` | Checks that the value is a date written in the `strftime` format given as `value` (`%Y %m %d %H %M %S`; default and `%Y-%m-%d`: ISO date) | ROW | core ✅ · SQL ✅ · stream — |
| `all_date_checks` | Runs comprehensive date validation suite. **Not implemented on any engine**: it has no definition; use the individual date rules | ROW | core — · SQL — · stream — |

### Custom SQL

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `satisfies` | Validates custom SQL condition (rows where it is not `TRUE` fail, `NULL` included). pandas and dask evaluate it with DuckDB (`sumeh[duckdb]`) | ROW | core ✅ · SQL ✅ · stream — |

### Aggregations *(Table-level)*

> These check a single metric across the full column. A rule passes when the measured value equals `value` exactly, or is within `tolerance` of it when `tolerance` is set (relative, so `0.1` means ±10%; absolute when `value` is `0`). `threshold` on a table-level rule is deprecated and only kept as a fallback for `tolerance`. PyFlink and Ray Data do not run these rules.

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `has_min` | Validates column minimum value | TABLE | core ✅ · SQL ✅ · stream — |
| `has_max` | Validates column maximum value | TABLE | core ✅ · SQL ✅ · stream — |
| `has_sum` | Validates column sum | TABLE | core ✅ · SQL ✅ · stream — |
| `has_mean` | Validates column average/mean | TABLE | core ✅ · SQL ✅ · stream — |
| `has_std` | Validates column standard deviation | TABLE | core ✅ · SQL ✅ · stream — |
| `has_cardinality` | Validates number of distinct values | TABLE | core ✅ · SQL ✅ · stream — |
| `has_entropy` | Validates the Shannon entropy (bits) of the non-null values of a column | TABLE | core ⚠️ pandas, Polars, PySpark, Dask only · SQL — · stream — |
| `has_infogain` | Validates information gain metric. **Not implemented on any engine**: information gain needs a target column, which a rule cannot express | TABLE | core — · SQL — · stream — |

### Schema

| Rule | Description | Level | Engine coverage |
| --- | --- | --- | --- |
| `validate_schema` | Validates the DataFrame schema against the one in `value` (see [Schema](#schema)) | TABLE | core ⚠️ pandas, Polars, PySpark, Dask only · SQL — · stream — |

---

## Defining Rules

Rules are `RuleDefinition` dataclasses (`from sumeh.core.rules.rule_definition import RuleDefinition`).

| Field | Type | Description |
|-------|------|-------------|
| `field` | `str \| list[str]` | Exact name of the column to validate, not a SQL expression (see [Column names](#column-names)). Use a list for multi-column rules. |
| `check_type` | `str` | Rule identifier from the manifest |
| `value` | `Any` | The rule parameter: expected value for aggregations, regex for `has_pattern`, `[min, max]` for `is_between` and `is_date_between`, the list of values for `is_contained_in` / `not_contained_in`, a SQL condition for `satisfies`, a `strftime` format for `validate_date_format`, the expected schema (`{column: type}` dict, JSON or `SchemaDef`) for `validate_schema` |
| `threshold` | `float` | Row-level rules only: minimum pass rate (0.0–1.0). Default `1.0`. |
| `tolerance` | `float \| None` | Table-level rules only: allowed deviation from `value`, relative (`0.1` = ±10%) or absolute when the expected value is `0`. `None` (default) means an exact match. Using `threshold` for this is deprecated. |
| `execute` | `bool` | `False` skips the rule without removing it; it is reported with status `SKIPPED` |
| `id` | `str` | Stable rule identifier shown as `rule_id` in results and `_dq_errors`. Derived from the rule content when omitted, so it is never empty. CSV/dict sources may use an `id` or `rule_id` column. |
| `filter` | `str` | SQL boolean expression restricting the rows a rule applies to (e.g. `"country = 'BR'"`). SQL engines only (DuckDB, BigQuery, Snowflake, ...); DataFrame engines (pandas, polars, dask, pyspark, ray) return an `ERROR` result for such a rule instead of ignoring the filter; PyFlink leaves the rule out with a warning. |

```python
from sumeh.core.rules.rule_definition import RuleDefinition

# Row-level: threshold = minimum pass rate across all rows
RuleDefinition(field="email", check_type="is_complete", threshold=1.0)
RuleDefinition(field=["name", "dob"], check_type="are_complete", threshold=0.95)
RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0)
RuleDefinition(field=["id", "date"], check_type="are_unique", threshold=1.0)
RuleDefinition(field="age", check_type="is_positive", threshold=0.99)
RuleDefinition(field="score", check_type="is_between", value=[0, 100])
RuleDefinition(field="status", check_type="is_contained_in", value=["A", "B", "C"])
RuleDefinition(field="email", check_type="has_pattern", value=r"^[\w.-]+@[\w.-]+\.[a-zA-Z]{2,}$")
RuleDefinition(field="created_at", check_type="is_past_date", threshold=1.0)
RuleDefinition(field="*", check_type="satisfies", value="age >= 18 AND status != 'banned'")

# Table-level: exact unless tolerance is set
RuleDefinition(field="age", check_type="has_mean", value=35.0, tolerance=0.10)  # within ±10% of 35
RuleDefinition(field="salary", check_type="has_min", value=1_000.0, tolerance=0.05)
RuleDefinition(field="category", check_type="has_cardinality", value=5)  # exactly 5 distinct values

# Optional: a stable id, and a filter (SQL engines only)
RuleDefinition(field="email", check_type="is_complete", id="br_email_complete", filter="country = 'BR'")
```

The behaviour every engine shares (NULL handling in value rules, regex search semantics, uniqueness, date rules and the "today" clock) is specified in [Rules & Definitions: Semantics](https://maltzsama.github.io/sumeh/sumeh/core/rules/#semantics).

### Baseline: compare with a previous run

Leave `value` out of a table-level rule to compare the metric with a reference instead of a fixed number, and pass the reference as `baseline_provider`. This finds problems that no single row shows: half of a load missing, a unit change, rows duplicated by a join.

The provider can be the `ValidationReport` of a previous run. Its results are matched by rule id, and `actual_value` is the reference:

```python
import pandas as pd
from sumeh import pandas
from sumeh.core.rules.rule_definition import RuleDefinition

rule = RuleDefinition(field="price", check_type="has_mean", tolerance=0.1)  # no value

df_yesterday = pd.DataFrame({"price": [10.0, 11.0, 12.0]})
df_today = pd.DataFrame({"price": [1000.0, 1100.0, 1200.0]})  # now in cents

# First run: there is nothing to compare with, so the rule is an ERROR,
# but the report already holds the measured mean
yesterday = pandas.validate(df_yesterday, [rule])

today = pandas.validate(df_today, [rule], baseline_provider=yesterday)
print(today.results[0].message)
# Expected 11.0, got 1100.0 (tolerance 0.1) (expected value from baseline)
```

It can also be a function that receives the rule and returns a number, or `None` when there is none. Use it when the references are stored somewhere else:

```python
import pandas as pd
from sumeh import pandas
from sumeh.core.rules.rule_definition import RuleDefinition

history = {"price_mean": 11.0}  # for example, read from a table of metrics

rule = RuleDefinition(field="price", check_type="has_mean", tolerance=0.1, id="price_mean")
df = pd.DataFrame({"price": [10.5, 11.0, 12.0]})

report = pandas.validate(df, [rule], baseline_provider=lambda rule: history.get(rule.id))
print(report.ok)  # True

# Store the measured values for the next run
history.update({r.rule_id: r.actual_value for r in report.results})
```

- The reference is taken from a previous result whatever its status, a failed run included: the next run compares with the data of the last one, not with the last good one. Keep the report or the values of the last accepted run if that is not what you want.
- A rule's own `value` always wins. An empty cell in a rules table (`None` or `NaN`) counts as no `value`.
- Set an `id` on the rule to keep the match across rule changes. The derived id changes with `value`, `tolerance`, `threshold` and `filter`.

See [Baseline](https://maltzsama.github.io/sumeh/sumeh/core/rules/#semantics) for all the semantics.

### Column names

`field` is the exact name of one column, not a SQL expression, so names such as `a.b`, `a,b`, `order id` or `'q'` work as they are. Do not add quotes: the SQL engines quote the name when it needs it. For several columns, use a list.

To check something that is not a plain column, such as a field inside a struct, write the condition in SQL with `satisfies`:

```python
import duckdb
from sumeh import duckdb as sumeh_duckdb
from sumeh.core.rules.rule_definition import RuleDefinition

conn = duckdb.connect()
conn.execute("""
    CREATE TABLE customers AS
    SELECT {'city': 'Recife'} AS address, 10 AS "order.total"
""")

rules = [
    # A column whose name contains a dot
    RuleDefinition(field="order.total", check_type="is_positive"),
    # The field `city` of the struct column `address`
    RuleDefinition(field="address", check_type="satisfies", value="address.city IS NOT NULL"),
]
report = sumeh_duckdb.validate("customers", rules, connection=conn)
assert report.ok
```

`satisfies` fails the rows where the condition is `NULL`. For the other checks (uniqueness, aggregations), create a view that exposes the value as a column.

`RuleDefinition.from_dict` parses text more leniently: see the [full specification](https://maltzsama.github.io/sumeh/sumeh/core/rules/#semantics).

### Loading from CSV

```csv
field,check_type,value,threshold,tolerance,execute,id,filter
customer_id,is_unique,,1.0,,true,,
email,is_complete,,1.0,,true,,
email,has_pattern,"^[\w\.-]+@[\w\.-]+\.[a-zA-Z]{2,}$",1.0,,true,,
age,is_between,"[18, 120]",1.0,,true,,
status,is_contained_in,"[""active"", ""inactive"", ""pending""]",1.0,,true,,
"[first_name,last_name]",are_complete,,0.95,,true,,
salary,has_mean,50000,,0.1,true,mean_salary,
country,is_complete,,1.0,,false,,
```

```python
from sumeh.config.csv import load_rules_csv

rules = load_rules_csv("rules.csv")
```

Rules CSV files use UTF-8, accept a BOM, and match headers without case or surrounding spaces. The `field` and `check_type` columns are required.
Values are parsed to a Python type (number, boolean, list, date). `true` and `false` become booleans. Use JSON-quoted text (`"""5"""` in the file) for strings that would otherwise be converted; integer codes with leading zeros (`007`) stay text without quotes. The optional `execute` column preserves disabled rules across saves. Lists must be valid JSON, so strings inside them use double quotes (escaped as `""` in CSV). Multi-column fields use the `"[col1,col2]"` notation. `tolerance`, `id` (or `rule_id`) and `filter` are optional columns.

---

## The ValidationReport

`validate()` returns a `ValidationReport` on every engine except PyFlink.

```python
import pandas as pd

from sumeh import pandas
from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition

df = pd.DataFrame({"email": ["a@x.com", None, "c@x.com"], "age": [30, -1, 41]})
rules = [
    RuleDefinition(field="email", check_type="is_complete", threshold=0.99),
    RuleDefinition(field="age", check_type="is_positive", threshold=0.99),
    RuleDefinition(field="age", check_type="has_min", value=0, execute=False),  # skipped
]

report = pandas.validate(df, rules)

# Aggregate metrics
report.ok                  # bool: True when nothing failed or errored and the run did not crash
report.pass_rate           # float: fraction of executed rules that passed (skipped rules excluded)
report.error_message       # str | None: set when the whole run failed (e.g. the query could not run)
report.passed              # list[ValidationResult]
report.failed              # list[ValidationResult]
report.errors              # list[ValidationResult]: rules that could not be evaluated
report.skipped             # list[ValidationResult]: rules with execute=False
len(report.results)        # number of rules, including skipped ones

# Per-rule results
for result in report.results:
    result.rule_id         # "is_complete:email:1a2b3c4d" (or your own `id`)
    result.check_type      # "is_complete"
    result.field           # "email"
    result.status          # ValidationStatus.PASS | FAIL | ERROR | SKIPPED
    result.pass_rate       # 0.667: share of rows that passed (row-level rules)
    result.actual_value    # measured metric
    result.expected_value  # expected metric
    result.message         # "1 null value(s) found"

assert [r.status for r in report.skipped] == [ValidationStatus.SKIPPED]

# Annotated DataFrame: adds _dq_errors column to each row
annotated_df = report.df

# JSON-friendly summary
summary = report.summary()
```

A rule that cannot be evaluated is reported as `ERROR` and never as `SKIPPED`; `SKIPPED` only means `execute=False`. On the SQL engines (DuckDB, BigQuery, Snowflake, Redshift, Athena, Trino, Doris) a failing rule is isolated: all rules run in one query, and if that query fails each rule is retried on its own, so only the rules that actually break become `ERROR`.

---

## Bifurcation

Bifurcation splits the validated dataset into **clean rows** and **quarantine rows** in a single pass. No double scanning, no extra joins. It is available on Pandas, Polars, PySpark and DuckDB (`bifurcate=True`).

```python
import pandas as pd

from sumeh import pandas
from sumeh.core.rules.rule_definition import RuleDefinition

df = pd.DataFrame({"user_id": [1, 2, 2], "age": [30, 25, -1]})
rules = [
    RuleDefinition(field="user_id", check_type="is_unique"),
    RuleDefinition(field="age", check_type="is_positive"),
]

report = pandas.validate(df, rules)
good_df, bad_df = report.split()

# good_df: original columns, _dq_errors removed
# bad_df:  original columns + _dq_errors (one entry per failed rule, with
#          rule_id, check_type, field, category, expected, actual, message, timestamp)

bad_df.to_csv("quarantine.csv", index=False)
```

The same pattern works on the other bifurcation-capable engines:

```python
import duckdb as duckdb_lib
import pandas as pd
import polars as pl

from sumeh import duckdb, polars
from sumeh.core.rules.rule_definition import RuleDefinition

df = pd.DataFrame({"user_id": [1, 2, 2], "age": [30, 25, -1]})
rules = [
    RuleDefinition(field="user_id", check_type="is_unique"),
    RuleDefinition(field="age", check_type="is_positive"),
]

# Polars
good_df, bad_df = polars.validate(pl.from_pandas(df), rules).split()
# -> pl.DataFrame, pl.DataFrame

# DuckDB: bifurcation at the SQL layer
con = duckdb_lib.connect()
con.register("stg_orders", df)
report = duckdb.validate("stg_orders", rules, connection=con, bifurcate=True)
good_df, bad_df = report.split()
# -> pandas.DataFrame, pandas.DataFrame (report.df has every row plus _dq_errors)
```

<!-- skip-test: needs a Spark session with Java; covered by tests/engines/test_pyspark.py -->
```python
from sumeh import pyspark

# df is a Spark DataFrame
report = pyspark.validate(df, rules)
good_df, bad_df = report.split()
good_df.write.parquet("s3://bucket/clean/")
bad_df.write.parquet("s3://bucket/quarantine/")
```

Every row lands in exactly one of `good_df` / `bad_df`. A row is flagged by each failing row-level rule it violates, with the same NULL handling as the rule's pass rate (see [Semantics](https://maltzsama.github.io/sumeh/sumeh/core/rules/#semantics)); uniqueness rules flag every row that shares its key with another row. On PySpark the flagging uses the same Column condition as the metric (`fail_condition`), with no row ids collected. All metrics that are aggregates over the input (completeness, value predicates, patterns, dates, min/max/sum/mean/std) and the total row count are computed in a single `df.agg(...)` job, so the number of Spark jobs does not grow with the number of rules. Uniqueness rules (`is_unique`, `are_unique`, `is_primary_key`, `is_composite_key`) need a `groupBy` and cost one extra job per distinct key set, and all `has_cardinality` rules together share one more.

> Aggregation rules (`has_mean`, `has_cardinality`, etc.) are table-level checks: they are evaluated and reported, but they have no row-level counterpart and do not affect which rows end up in `bad_df`.

> Dask validates and reports, but does not produce a validated DataFrame, so `report.split()` and `report.df` are not available there.

---

## Open SQL Mode

Generate the full validation SQL for any dialect without executing it. Useful for auditing, CI dry-runs, or submitting to an external scheduler.

```python
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines import sql_core

rules = [
    RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0),
    RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    RuleDefinition(field="age", check_type="has_mean", value=35.0, tolerance=0.1),
]

sql, rule_ids = sql_core.compile_rules_to_sql(
    rules,
    table_name="bronze.stg_transactions",
    dialect="bigquery",  # "snowflake", "duckdb", "trino", "spark", "postgres", ...
)

print(sql)  # one SELECT: one aliased column per rule (rule_0, rule_1, ...)
print(rule_ids)  # the rule ids, in the same order as the columns
```

Each SQL engine also exposes `get_validation_sql(rules, table_name, global_filter=None)` for its own dialect, for example `from sumeh import bigquery; bigquery.get_validation_sql(rules, "bronze.stg_transactions")`.

`compile_rules_to_sql` does not filter the list: rules with `execute=False` are included, and rules that have no SQL implementation are left out.

All SQL is built through SQLGlot's AST: no string concatenation and full dialect normalization. Table names are validated and rendered through SQLGlot. The `satisfies` rule and rule `filter`s accept SQL written by the caller; sanitizing it stays the caller's responsibility.

---

## Schema Validation

Validate the structure of a DataFrame against a schema stored in any supported backend.

### Schema Registry DDL

```sql
CREATE TABLE schema_registry (
    id            INTEGER PRIMARY KEY,
    environment   VARCHAR(50)  NOT NULL,  -- 'prod', 'staging', 'dev'
    source_type   VARCHAR(50)  NOT NULL,  -- 'bigquery', 'mysql', etc.
    database_name VARCHAR(255) NOT NULL,
    catalog_name  VARCHAR(255),           -- Databricks Unity Catalog
    schema_name   VARCHAR(255),           -- PostgreSQL schema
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

### Extract and Validate

```python
import pandas as pd

from sumeh.core.services.schema import SchemaDef, extract_schema, validate

df = pd.DataFrame({"user_id": [1, 2], "email": ["a@x.com", "b@x.com"], "age": [30, 41]})

# Extract what the DataFrame actually has
actual_schema = extract_schema(df)  # {"user_id": {"type": "integer"}, ...}

# Define what it should have (column name -> type, or a dict of options)
expected = SchemaDef.from_dict(
    {
        "user_id": "integer",
        "email": "string",
        "age": {"type": "integer", "is_optional": False},
    },
    strict=False,  # True also reports columns that are not in the schema
)

# Compare
schema_report = validate(df, expected)

if not schema_report.passed:
    print(schema_report.missing_cols, schema_report.type_errors, schema_report.extra_cols)
```

`extract_schema` and `validate` work on Pandas, Polars, PySpark and Dask DataFrames. The `schema_registry` table above is a storage convention: load its rows with your own tools and build the `SchemaDef` from them.

### As a rule

The same check runs inside `validate(df, rules)` as the table-level rule `validate_schema` (pandas, polars, dask and pyspark). `value` is the expected schema: a `SchemaDef` (use `strict=True` to also fail on extra columns), a `{column: type}` dict, or the JSON of one. It passes when every expected column is present with the expected type, nullability and comment; sumeh's own `_dq_errors` column is ignored. `"nullable": False` checks the declared schema flag on PySpark and the absence of nulls/NaN in the data on pandas, Polars and Dask (see [`nullable`](https://maltzsama.github.io/sumeh/sumeh/core/schema/#nullable)).

```python
from sumeh.core.rules.rule_definition import RuleDefinition

RuleDefinition(
    field="*",
    check_type="validate_schema",
    value={"user_id": "integer", "email": "string", "age": {"type": "integer", "is_optional": True}},
)
```

---

## Data Profiling

Generate column-level statistics, without writing any validation rules.

```python
import pandas as pd

from sumeh import pandas
from sumeh.core.services.profiler.profiler import DataProfiler

df = pd.DataFrame({"user_id": [1, 2, 3], "email": ["a@x.com", None, "c@x.com"], "age": [30, 41, 25]})

stats = DataProfiler.profile(df, pandas)  # the engine module that matches the DataFrame

print(stats["table_stats"])
# {"total_rows": 3, "execution_time_ms": ..., "columns_count": 3, "sampled": False}

for col, col_stats in stats["column_profiles"].items():
    print(f"{col}: nulls={col_stats['null_count']}, distinct={col_stats['distinct_count']}, mean={col_stats.get('mean')}")
```

`DataProfiler.profile(df, engine_module, sample_size=None)` runs on Pandas, Polars, PySpark and Dask; pass `sample_size=0.1` to profile a 10% sample. The output is directly consumable by the OpenMetadata exporter, see below.

---

## OpenMetadata Integration

Export validation results and profiling statistics to OpenMetadata **without the `openmetadata-ingestion` SDK**.

```python
import pandas as pd

from sumeh import pandas
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.services.profiler.profiler import DataProfiler
from sumeh.exporters.openmetadata import OpenMetadataExport

df = pd.DataFrame({"user_id": [1, 2, 3], "email": ["a@x.com", None, "c@x.com"]})
report = pandas.validate(df, [RuleDefinition(field="email", check_type="is_complete")])

exporter = OpenMetadataExport(table_fqn="iceberg.bronze.stg_transactions")

# Validation payloads. Pass the rules too: the report does not carry rule
# values, so checks with parameters (is_between, is_contained_in, has_mean...)
# take theirs from the RuleDefinition matched by rule_id.
rules = [RuleDefinition(field="email", check_type="is_complete")]
payload = exporter.validation(report, rules=rules)
payload["definitions"]  # list of CreateTestCaseRequest dicts (with parameterValues)
payload["results"]      # list of TestCaseResult dicts
payload["unsupported"]  # rules with no equivalent OpenMetadata test (not exported)

# Profiling payload
profile_payload = exporter.profile(DataProfiler.profile(df, pandas))
```

Test case names are `sumeh_` plus the sanitised rule id, so rules that differ only in
value or threshold never collide. Each check is mapped to the OpenMetadata built-in test
with the same semantics (for example `is_between` to `columnValuesToBeBetween` with
`minValue`/`maxValue`, `has_mean` to `columnValueMeanToBeBetween`). A check with no
faithful equivalent (strict comparisons, patterns, date checks, multi-column checks...) or
whose parameters are unknown (no matching rule in `rules=`) is never exported as a wrong
test: it is skipped from definitions and results and listed in `payload["unsupported"]`
as `{rule_id, check_type, field, reason}`. Pass `strict=True` to raise a `ValueError`
instead.

> **Upgrading:** test case names changed from `sumeh_<check>_<field>` to the rule-id based
> name, so test cases created by an older version stay in OpenMetadata as orphans; delete
> them there.

Sending the payloads is up to you:

<!-- skip-test: needs a running OpenMetadata server -->
```python
import requests

for definition in payload["definitions"]:
    requests.post(f"{om_url}/api/v1/dataQuality/testCases", json=definition, headers=auth_headers)

for result in payload["results"]:
    fqn = result["test_case_fqn"]
    requests.post(
        f"{om_url}/api/v1/dataQuality/testCases/{fqn}/testCaseResult",
        json=result["payload"], headers=auth_headers,
    )

requests.put(f"{om_url}/api/v1/tables/{table_id}/tableProfile", json=profile_payload, headers=auth_headers)
```

The exporter is pure Python with zero I/O. It generates dicts. You own the HTTP calls, the auth, and the retry logic. Nothing is ever sent without your explicit call.

---

## SQL DDL Generator

Generate `rules` and `schema_registry` table DDL for 17 SQL dialects.

```python
from sumeh.generators import SQLGenerator, transpile

# PostgreSQL
print(SQLGenerator.generate(table="rules", dialect="postgres", schema="public"))

# BigQuery with partitioning and clustering
print(SQLGenerator.generate(
    table="schema_registry",
    dialect="bigquery",
    schema="my_dataset",
    partition_by="DATE(created_at)",
    cluster_by=["table_name", "environment"],
))

# Snowflake with clustering key
print(SQLGenerator.generate(
    table="rules",
    dialect="snowflake",
    cluster_by=["environment", "table_name"],
))

# Redshift with distribution and sort keys
print(SQLGenerator.generate(
    table="rules",
    dialect="redshift",
    distkey="table_name",
    sortkey=["created_at", "environment"],
))

# Both tables at once
print(SQLGenerator.generate(table="all", dialect="duckdb"))

# Transpile SQL between dialects
bigquery_sql = transpile(
    "SELECT * FROM users WHERE created_at >= CURRENT_DATE - 7",
    from_dialect="postgres",
    to_dialect="bigquery",
)

# Introspect
print(SQLGenerator.list_dialects())  # ['athena', 'bigquery', 'clickhouse', ...]
print(SQLGenerator.list_tables())    # ['rules', 'schema_registry']
```

---

## CLI

The CLI has three commands: `validate`, `sql` and `ddl` (see `sumeh --help`). Data files can be CSV, Parquet or JSON; the rules file is a CSV (see [Loading from CSV](#loading-from-csv)).

```bash
# Validate a file (Pandas engine by default)
sumeh validate data.csv rules.csv

# Choose the engine (pandas, polars, dask, pyspark, duckdb) and the report format (json, table, summary)
sumeh validate data.csv rules.csv --engine polars
sumeh validate data.csv rules.csv --engine duckdb --format json

# Save clean and quarantine splits (not with --engine dask)
sumeh validate data.csv rules.csv \
  --output     clean_data.csv \
  --quarantine quarantine_data.csv

# CI/CD gate: exits with code 1 if any rule fails
sumeh validate data.csv rules.csv --fail-on-error

# Generate validation SQL without executing it
sumeh sql rules.csv --table bronze.orders --dialect bigquery
sumeh sql rules.csv --table bronze.orders --dialect snowflake --output validation.sql

# DDL generation (rules, schema_registry or all); no schema qualifier unless --schema is given
sumeh ddl rules --dialect postgres
sumeh ddl schema_registry --dialect bigquery
sumeh ddl all --dialect postgres --schema dq_framework --output tables.sql
```

`validate --format json` writes the report to stdout and progress to stderr, so you can redirect the report to a file. For Pandas, Polars and DuckDB, each `_dq_errors` cell in a quarantine CSV contains a JSON array. Parquet keeps the nested values. Dask supports validation only and rejects `--output` and `--quarantine`.

When you redirect `sumeh sql` or `sumeh ddl`, stdout contains only SQL; progress goes to stderr. `ddl` ends each statement with `;`.

---

## Architecture

```
sumeh/
│
├── core/
│   ├── base/
│   │   └── protocols.py        # IDataFrameValidator, IExporter — engine contracts
│   ├── models/
│   │   ├── validation.py       # ValidationReport, ValidationResult, ValidationStatus
│   │   └── metrics.py          # MetricResult
│   ├── rules/
│   │   ├── manifest.json       # 54 rule definitions — single source of truth
│   │   └── rule_definition.py  # RuleDefinition dataclass
│   ├── logic/
│   │   └── comparators.py      # Constraint classes per category
│   ├── services/
│   │   ├── profiler/           # Column-level statistics
│   │   └── schema/             # Schema extraction and validation
│   ├── clock.py                # "today" used by the date rules
│   └── io.py                   # load_data / save_data helpers
│
├── engines/
│   ├── sql_core/               # Shared SQL compilation layer
│   │   ├── analyzers.py        # check_type → SQLGlot AST expression
│   │   ├── compiler.py         # Assembles SELECT from a rule list
│   │   ├── validator.py        # Maps SQL result row → ValidationResult
│   │   └── registry.py         # check_type → (Analyzer, Constraint)
│   │
│   ├── pandas/                 # Boolean mask bifurcation
│   ├── polars/                 # list.len() bifurcation
│   ├── pyspark/                # fail_condition Column expressions for bifurcation
│   ├── dask/                   # Out-of-core parallel
│   ├── duckdb/                 # sql_core + in-process SQL bifurcation
│   ├── bigquery/               # sql_core + BigQuery client
│   ├── snowflake/              # sql_core + Snowflake connector
│   ├── redshift/               # sql_core + Redshift
│   ├── athena/                 # sql_core + Athena
│   ├── trino/                  # sql_core + Trino
│   ├── doris/                  # sql_core + Apache Doris
│   ├── pyflink/                # PyFlink streaming UDF engine
│   └── ray/                    # Ray Data ML engine
│
├── config/                     # CSV rule loading
├── exporters/
│   └── openmetadata.py         # Zero-SDK OpenMetadata payload generator
├── generators/
│   ├── ddl.py                  # SQL DDL for 17 dialects
│   └── transpiler.py           # SQLGlot-based dialect transpiler
└── cli/
    └── commands/               # validate, sql, ddl
```

### Design Decisions

**Namespace-first API.** `from sumeh import pandas; pandas.validate(df, rules)` — not `validate(df, rules, engine="pandas")`. The engine is resolved at import time. Errors are immediate and specific. IDEs understand the full call signature. There is no internal string dispatcher routing at runtime.

**Analyzer / Constraint separation.** An `Analyzer` knows how to measure a metric (compute the null rate as a SQLGlot expression, or as a vectorized Pandas operation). A `Constraint` knows how to decide whether that metric satisfies the rule. Both are small, independently testable, and replaceable. Adding a new check type means writing one of each.

**SQLGlot AST for all SQL.** No SQL string concatenation in the compiler or engine layers.
Every expression is a typed SQLGlot AST node compiled to the target dialect at call time.
This eliminates escape sequence bugs and the silent drift that comes from dialect-specific
string templates. Note: the `satisfies` rule accepts arbitrary SQL from the caller — input
sanitization is the caller's responsibility, as with any parameterized query layer.

**Fail-condition pattern for PySpark.** Analyzers return `Column` expressions, and the good/bad split is built from those same expressions as lazy Spark columns: failing row ids are never collected to the driver, so bifurcation does not risk a driver OOM. The per-rule metrics are computed together in one `df.agg(...)` over the same expressions (plus one `groupBy` job per distinct key set for uniqueness rules).

**One annotation per row.** Row-level rules populate a per-row `_dq_errors` column, and the good/bad split is derived from it, so the split needs no extra joins or second pass over the rules.

---

## Upgrading to 3.5

### Column names in 3.5

**`field` is now the exact name of the column.** Up to 3.4, Sumeh split it at commas and removed quotes and spaces around it, and the SQL engines then parsed it as SQL. Rules that use plain column names, lists or the `"[col1,col2]"` notation do not change. Check your rules for the cases below.

On every engine, for rules built with `RuleDefinition(...)` or loaded with `load_rules_csv` (`RuleDefinition.from_dict` still parses these as before):

| `field` in your rule | Up to 3.4 | From 3.5 | Write instead |
|---|---|---|---|
| `"a,b"` | The columns `a` and `b` | One column named `a,b` | `["a", "b"]` in Python, `"[a,b]"` in CSV |
| `'"my col"'` (quotes inside the text) | The column `my col` | A column whose name includes the quotes | `my col` |
| `"email "` (space at either end) | The column `email` | A column whose name includes the space | `email` |

On the SQL engines (DuckDB, BigQuery, Snowflake, Redshift, Athena, Trino and Doris), however the rule was loaded:

| `field` in your rule | Up to 3.4 | From 3.5 | Write instead |
|---|---|---|---|
| `address.city` (struct field) | The field `city` of `address` | One column named `address.city` | `satisfies` with `address.city IS NOT NULL`, or a view |
| `orders.amount` (qualified column) | The column `amount` | One column named `orders.amount` | `amount` |

The SQL cases also apply to the column named in the `value` of `is_equal_than`. `filter` and `satisfies` are still SQL. An affected rule normally comes back as `ERROR` because the column does not exist, so run your rules once after upgrading and look at `report.errors`. See [Column names](#column-names).

### Other behavior changes

| What | Up to 3.4 | From 3.5 | What to do |
|---|---|---|---|
| `value` `007`, `+5` or `1_000` in CSV or `from_dict` | The number `7`, `5` or `1000` | Text, so it does not match numbers (`ERROR` on Polars) | Write `7`, `5`, `1000` |
| `true` / `false` (also in lists) in a CSV `value` | The text `"true"` | A boolean | For text, write `"""true"""` or `"[""true"", ""false""]"` |
| `threshold` outside 0–1 (e.g. `95`) in CSV or `from_dict` | Accepted | `ValueError` when loading | Write `0.95` |
| `is_in`, `not_in` and the `contained_in` rules on SQL engines | A string `value` was matched character by character; `None` in a `not_in` list failed every row | A scalar `value` is an `ERROR`; `None` in the list is ignored | Pass a list |
| `validate_date_format` on SQL engines | `value` was ignored (ISO-like dates only) and `NULL` failed | The format is applied and `NULL` passes | Add `is_complete` to reject `NULL` |
| Year `0000` in date rules (Polars, DuckDB) | Passed | Fails | |
| `satisfies` on BigQuery or Doris | `"x"` was a column name | `"x"` is a string, as in that dialect | Quote names with backticks |
| `satisfies` with `REGEXP` / `REGEXP_LIKE` on Snowflake | Matched anywhere in the text | Must match the whole text | Wrap the pattern in `.*` |
| `has_sum` of no values on DuckDB (empty or all `NULL`) | `FAIL` when `0` was expected | The sum is `0` | |
| Numeric rules on Dask string columns | Some returned a result | `ERROR` | See [Dask](#dask-object-columns-holding-bool-decimal-or-mixed-values) |
| `field` of a multi-column result | `"['k', 's']"` | `"k,s"` | Update code that reads it |
| `"nullable": False` in a schema contract on pandas, Polars and Dask | Always failed | Fails only when the column has nulls or `NaN` | See [`nullable`](https://maltzsama.github.io/sumeh/sumeh/core/schema/#nullable) |
| Contract types such as `decimal(10,2)`, `varchar(10)`, `array<int>`, `datetime64[us]`, `category` or `enum` | Not checked: any column passed | Checked | Fix contracts that now fail |
| `fields` in a contract on a column without a nested schema that Sumeh reads (e.g. a Spark `map` or pandas `object` column) | Ignored | The column fails | Remove `fields` |
| `extract_schema` and profiling of categorical, decimal, list, struct, map, `[pyarrow]` and most datetime columns (all but pandas `ns`, naive) | Type `unknown` | The real type; decimal and `[pyarrow]` numbers are profiled as numbers | |
| `sumeh ddl` without `--schema` | Tables were qualified with `public` | No schema qualifier | Pass `--schema public` |
| Redirected output of `sumeh sql`, `ddl` and `validate` | Progress text was mixed into stdout; `ddl` had no `;` | Only the SQL or report is on stdout; `ddl` ends statements with `;` | Read progress from stderr |
| `SQLGenerator` / `sumeh ddl` output | `AUTO_INCREMENT` and other clauses the engine rejects; a generation error returned untranspiled DDL | DDL adapted per dialect (see [DDL Generator](https://github.com/maltzsama/sumeh/blob/main/docs/sumeh/generators.md)); errors are raised | Review DDL you had edited by hand |
| PySpark, column name with a dot (`a.b`) | `ERROR` | The rule runs on the column with that name | |
| `message` of a failed rule on Dask (completeness, uniqueness) and Ray (`are_complete`) | Always a count of `0` | The real count | |
| `DataProfiler.profile` on Ray Data | `TypeError`, although `ray` declared `profiling` | `NotImplementedError`, and `profiling` is `False` | Profile `ds.to_pandas()` with the pandas engine |
| OpenMetadata export | Checks without an equivalent were exported as not-null tests | They are listed in `unsupported`, and test case names use the rule id | See [OpenMetadata Integration](#openmetadata-integration) |
| Field names on PyFlink (also the column in `is_equal_than`) | Inserted as SQL, so `a.b` reached a nested field and you could add backticks yourself | One exact column name | Remove your backticks; for a nested field, validate a view that exposes it |
| Comparison `value` on PyFlink naming a column or holding an expression | Evaluated as SQL | The rule is left out with a `UserWarning` | Use a number (`is_equal_than` compares two columns) |
| `has_pattern` on PyFlink | Matched only at the start of the text | Matches anywhere, as on the other engines | Start the pattern with `^` |

### Requirements

Python 3.10 is no longer supported. Minimum versions went up for `pandas` (2.2.2), `sqlglot` (27.14.0), `dask` (2026.1.0), `ray` (2.57.0), `snowflake-connector-python` (4.8.1), `redshift-connector` (2.1.14) and `trino` (0.341.0).

---

## Migrating from v1.x

v2.0 was a complete rewrite, with a different architecture and API.

| | v1.x | v2.0 |
|---|---|---|
| **API style** | `validate.pandas(df, rules)` | `from sumeh import pandas; pandas.validate(df, rules)` |
| **Return type** | `(df_errors, violations, table_summary)` tuple | `ValidationReport` object |
| **Rule class** | `RuleDef` | `RuleDefinition` |
| **Engines** | 6 | 13 |
| **SQL generation** | String concatenation | SQLGlot AST, no string concatenation |
| **PySpark bifurcation** | `.collect()` on driver | `fail_condition` Column expressions — row flagging never collects ids |
| **cuallee dependency** | Required | Removed |
| **Open SQL mode** | ❌ | ✅ Generate SQL without executing |
| **Profiler** | ❌ | ✅ Column-level statistics |
| **OpenMetadata exporter** | ❌ | ✅ Zero-SDK payload generation |

### Import pattern

<!-- skip-test: v1.x API shown for comparison -->
```python
# v1.x
from sumeh import validate, summarize
df_errors, violations, table_summary = validate.pandas(df, rules)

# v2.0
from sumeh import pandas
report = pandas.validate(df, rules)
```

### Rule class

<!-- skip-test: v1.x API shown for comparison -->
```python
# v1.x
from sumeh.core.rules import RuleDef

rule = RuleDef(field="email", check_type="is_complete", threshold=0.99)

# v2.0
from sumeh.core.rules.rule_definition import RuleDefinition

rule = RuleDefinition(field="email", check_type="is_complete", threshold=0.99)
```

`sumeh.core.rules.rule_model` still imports, but it is a deprecated alias of `rule_definition`.

### Working with results

<!-- skip-test: v1.x API shown for comparison -->
```python
# v1.x: unpack a 3-tuple
df_errors, violations, table_summary = validate.pandas(df, rules)
summary = summarize.pandas((df_errors, violations, table_summary), rules, len(df))

# v2.0: everything lives on the report
report = pandas.validate(df, rules)
summary = report.summary()           # dict
good_df, bad_df = report.split()     # bifurcation
annotated = report.df                # DataFrame with _dq_errors column
```

### cuallee

The `cuallee` backend has been removed. v2.0 has its own validation engine built from scratch.

---

## Loading Rules from Databases

Since v2.0, the built-in database connectors (`get_rules_config`) have been removed to keep the core library lightweight and give you full control over connection management.

You now load rule configurations using standard Python data libraries (like Pandas, SQLAlchemy, or DuckDB) and map each row with `RuleDefinition.from_dict`. Unlike `RuleDefinition(**row)`, `from_dict` accepts the extra columns of the rules table (`environment`, `table_name`, `created_at`, ...; they are kept in `rule.metadata`), reads `rule_id` or `id`, and parses string values such as `"[18, 120]"`.

### PostgreSQL / MySQL (via Pandas & SQLAlchemy)

<!-- skip-test: needs a running PostgreSQL server -->
```python
import pandas as pd
from sqlalchemy import create_engine
from sumeh.core.rules.rule_definition import RuleDefinition

# 1. Connect and query your rules table
engine = create_engine("postgresql://user:secret@localhost:5432/mydb")
df_rules = pd.read_sql("SELECT * FROM public.dq_rules WHERE execute = true", engine)

# 2. Map DataFrame rows to RuleDefinition objects
rules = [RuleDefinition.from_dict(row) for row in df_rules.to_dict(orient="records")]
```

### BigQuery (via Google Cloud Client)

<!-- skip-test: needs BigQuery credentials -->
```python
from google.cloud import bigquery
from sumeh.core.rules.rule_definition import RuleDefinition

client = bigquery.Client(project="my-project")
query = "SELECT * FROM `my-project.my_dataset.dq_rules` WHERE execute = TRUE"

rules = [RuleDefinition.from_dict(dict(row)) for row in client.query(query).result()]
```

### DuckDB (Native)

```python
import duckdb
from sumeh.core.rules.rule_definition import RuleDefinition

conn = duckdb.connect()  # or duckdb.connect("warehouse.db")
conn.execute("""
    CREATE TABLE dq_rules AS
    SELECT * FROM (VALUES
        ('email', 'is_complete', NULL, 1.0, TRUE),
        ('age', 'is_between', '[18, 120]', 1.0, TRUE)
    ) AS t(field, check_type, value, threshold, execute)
""")

# Fetch directly as a Pandas DataFrame
df_rules = conn.execute("SELECT * FROM dq_rules WHERE execute = true").df()

# Map to dataclass
rules = [RuleDefinition.from_dict(row) for row in df_rules.to_dict(orient="records")]
```

### Passing Rules to the Engine

Once your `rules` list is populated, you pass it to any engine exactly the same way:

<!-- skip-test: needs a Spark session with Java; covered by tests/engines/test_pyspark.py -->
```python
from sumeh import pyspark

# df is a Spark DataFrame
report = pyspark.validate(df, rules)
```

### Rules table DDL

```sql
CREATE TABLE dq_rules (
    id            INTEGER PRIMARY KEY,
    environment   VARCHAR(50)  NOT NULL,
    source_type   VARCHAR(50)  NOT NULL,
    database_name VARCHAR(255) NOT NULL,
    catalog_name  VARCHAR(255),
    schema_name   VARCHAR(255),
    table_name    VARCHAR(255) NOT NULL,
    field         VARCHAR(255) NOT NULL,
    level         VARCHAR(100) NOT NULL,   -- 'ROW' or 'TABLE'
    category      VARCHAR(100) NOT NULL,   -- 'completeness', 'uniqueness', ...
    check_type    VARCHAR(100) NOT NULL,
    value         TEXT,
    threshold     FLOAT        DEFAULT 1.0,
    tolerance     FLOAT,                   -- table-level rules only
    rule_id       VARCHAR(255),            -- stable rule id (optional)
    filter        TEXT,                    -- SQL row filter (SQL engines only)
    execute       BOOLEAN      DEFAULT TRUE,
    created_at    TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    updated_at    TIMESTAMP
);
```

Generate this DDL for any dialect with `sumeh ddl rules --dialect <dialect>`.

---

## Contributing

Contributions are welcome. Read the [contributing guide](https://github.com/maltzsama/sumeh/blob/main/CONTRIBUTING.md) for setup, quality gates, the commit convention, the pull request workflow, how to add a check type, and how releases work. AI coding agents should also read [AGENTS.md](https://github.com/maltzsama/sumeh/blob/main/AGENTS.md).

Quick start:

```bash
git clone https://github.com/maltzsama/sumeh.git
cd sumeh
uv venv -p 3.12 && source .venv/bin/activate
uv pip install -e ".[dev,polars,duckdb,dask]"
ruff check . && mypy sumeh/ --ignore-missing-imports && pytest tests/
```

### Releasing

Releases are managed by [release-please](https://github.com/googleapis/release-please) and only happen when a maintainer decides to ship:

1. Merges to `main` do not release anything. They only create or update a pull request titled `chore(main): release X.Y.Z`, which bumps `pyproject.toml` and `sumeh/__init__.py` and updates `CHANGELOG.md`.
2. Merging that release PR creates the `vX.Y.Z` tag and GitHub release, and the `Release` workflow then uploads the build to PyPI via Trusted Publishing.
3. Commit messages must follow [Conventional Commits](https://www.conventionalcommits.org/): `fix:` gives a patch bump, `feat:` a minor bump, and `feat!:` or a `BREAKING CHANGE:` footer a major bump. `docs:`, `chore:`, `ci:`, `build:`, `refactor:`, `style:` and `test:` do not trigger a release on their own.
4. To force a specific version, add a `Release-As: x.y.z` footer to a commit on `main`.

One-time repository setup: enable "Allow GitHub Actions to create and approve pull requests" under Settings > Actions > General, or add a `RELEASE_PLEASE_TOKEN` secret (a PAT or GitHub App token). The token is preferred because pull requests opened with the default `GITHUB_TOKEN` do not trigger CI workflows, so checks would not run on the release PR.

---

## License

Licensed under the [Apache License 2.0](https://github.com/maltzsama/sumeh/blob/main/LICENSE).

---

Built by [@maltzsama](https://github.com/maltzsama)
