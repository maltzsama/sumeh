# Engines Overview

Sumeh supports **13 execution engines** across three tiers (plus `sql_core`, the shared SQL compiler that also generates SQL without executing it), enabling data quality validation at any scale—from local CSVs to unbounded streams and distributed Big Data workloads.

---

## What are Engines?

Engines are adapters that allow Sumeh to work with different DataFrame and SQL implementations. Each engine exposes a `validate()` function, and is optimized for different use cases and scales. All of them return a `ValidationReport` except PyFlink, which returns a `ValidatedFlinkTable`. The arguments differ with where the data lives: see [Engine signatures](#engine-signatures).

Sumeh uses a **namespace-first API**. You explicitly import the engine you want to use. This provides perfect IDE autocomplete and avoids hidden runtime routing.

```python
from sumeh import pandas
from sumeh.core.rules.rule_definition import RuleDefinition
import pandas as pd

# Load rules (from CSV, DB, etc.)
rules = [RuleDefinition(field="age", check_type="is_positive")]

# Validate explicitly with the engine of your choice
df = pd.read_csv("data.csv")
report = pandas.validate(df, rules)

```

---

## Supported Engines

| Engine | Tier | Best For | Scale | Speed | Memory |
| --- | --- | --- | --- | --- | --- |
| **Pandas** | Batch | General purpose, prototyping | Small-Medium | Moderate | High |
| **Polars** | Batch | Fast analytics, large datasets | Medium-Large | Very Fast | Low |
| **Dask** | Batch | Distributed computing, clusters | Large-Huge | Parallel | Scalable |
| **PySpark** | Batch | Big data, Spark clusters | Huge | Parallel | Distributed |
| **DuckDB** | SQL | Analytical queries, OLAP | Medium-Large | Very Fast | Low |
| **BigQuery** | SQL | Cloud data warehouse | Huge | Serverless | Cloud |
| *(+7 Others)* | Various | Snowflake, Redshift, Athena, Trino, Doris, Flink, Ray | Varies | Varies | Varies |

### Engine signatures

| Engine | Call |
| --- | --- |
| Pandas, Polars, PySpark, Dask | `validate(df, rules)` |
| Ray Data | `validate(ds, rules)` |
| PyFlink | `validate(table_env, rules, table_name)`, returns a `ValidatedFlinkTable` |
| DuckDB | `validate(df, rules, connection=None, table_name="dataset", bifurcate=False)` |
| BigQuery | `validate(table_id, rules, client=None, project_id=None, location=None)` |
| Snowflake, Redshift, Trino, Doris | `validate(table_name, rules, connection)` |
| Athena | `validate(table_name, rules, client, s3_output_location, database="default", poll_interval=1, max_wait=300)` |

`report.split()` is available on Pandas, Polars, PySpark and DuckDB (`bifurcate=True`). Dask returns the metrics but no validated DataFrame. PyFlink and Ray Data run a subset of the row-level rules; see [Streaming & ML Engines](https://github.com/maltzsama/sumeh/blob/main/README.md#streaming--ml-engines). The semantics shared by every engine are in [Rules & Definitions](../core/rules.md#semantics).

---

## Engine Selection Guide

### 🐼 Pandas

**Use when:**

* Dataset < 10GB
* Local development
* Quick prototyping
* Standard data science workflow

```python
import pandas as pd
from sumeh import pandas as sumeh_pandas

df = pd.read_csv("data.csv")
report = sumeh_pandas.validate(df, rules)

```

**Pros:** Simple, widely-used, great ecosystem

**Cons:** Single-threaded, memory-intensive

---

### 🐻‍❄️ Polars

**Use when:**

* Dataset 1GB - 100GB
* Need better performance than Pandas
* Memory efficiency is important
* Modern Python syntax

```python
import polars as pl
from sumeh import polars as sumeh_polars

df = pl.read_csv("data.csv")
report = sumeh_polars.validate(df, rules)

```

**Pros:** 10-100x faster than Pandas, lazy evaluation, low memory

**Cons:** Newer ecosystem, fewer integrations

---

### ⚡ Dask

**Use when:**

* Dataset > 100GB
* Multi-core processing needed
* Out-of-memory computation
* Scaling to multiple machines

```python
import dask.dataframe as dd
from sumeh import dask as sumeh_dask

df = dd.read_csv("data/*.csv")
report = sumeh_dask.validate(df, rules)

```

**Pros:** Scales to clusters, familiar Pandas API, parallel

**Cons:** Overhead for small data, complex debugging

---

### 🔥 PySpark

**Use when:**

* Dataset > 1TB
* Already using Spark infrastructure
* Complex distributed processing
* Databricks, EMR, or Dataproc

<!-- skip-test: needs a Spark session with Java; covered by tests/engines/test_pyspark.py -->
```python
from pyspark.sql import SparkSession
from sumeh import pyspark as sumeh_pyspark

spark = SparkSession.builder.getOrCreate()
df = spark.read.csv("data.csv", header=True)

# The good/bad split is built from lazy fail_condition columns
report = sumeh_pyspark.validate(df, rules)
good_df, bad_df = report.split()

```

**Pros:** Industry standard for big data, fault-tolerant, mature

**Cons:** JVM overhead, complex setup, verbose API

---

### 🦆 DuckDB

**Use when:**

* Analytical queries on large CSVs/Parquet
* Need SQL-like performance
* In-process OLAP
* Embedded analytics

```python
import duckdb
from sumeh import duckdb as sumeh_duckdb

conn = duckdb.connect()
report = sumeh_duckdb.validate("data.csv", rules, connection=conn)

```

`df` can be a DataFrame, a DuckDB relation or a string. A string is read as a table name and needs `connection`; DuckDB also reads a file named that way (Parquet, CSV, JSON): `"data.csv"`, or quoted when it has a directory, `"'data/orders.parquet'"`. Pass `bifurcate=True` to enable `report.split()`.

**Pros:** Extremely fast for analytics, SQL support, columnar

**Cons:** Less mature than Pandas, limited ML ecosystem

---

### ☁️ BigQuery

**Use when:**

* Data already in BigQuery
* Serverless compute needed
* Petabyte-scale datasets
* Google Cloud Platform

<!-- skip-test: needs BigQuery credentials -->
```python
from google.cloud import bigquery
from sumeh import bigquery as sumeh_bq

client = bigquery.Client()
# Pushes the AST-compiled validation SQL directly to BigQuery
report = sumeh_bq.validate("project.dataset.table", rules, client=client)

```

**Pros:** Serverless, auto-scaling, SQL interface

**Cons:** Network latency, costs per query

---

## CLI Engine Selection

When using the CLI, Sumeh automatically handles the file loading and engine dispatching. Use the `--engine` flag to specify which engine to use:

```bash
# Use Pandas (default)
sumeh validate data.csv rules.csv

# Use Polars for better performance and memory management
sumeh validate data.csv rules.csv --engine polars

# Use Dask for out-of-core large files
sumeh validate data.csv rules.csv --engine dask

# Use DuckDB for SQL-speed processing
sumeh validate data.csv rules.csv --engine duckdb

```

---

## Best Practices

### 1. Match Engine to Data Size

```python
# < 1GB → Pandas
# 1-100GB → Polars or DuckDB
# > 100GB → Dask or PySpark
# Petabyte → BigQuery / Snowflake

```

### 2. Use Lazy Evaluation & Bifurcation

Pandas, Polars, PySpark and DuckDB support bifurcation (`report.split()`). Take advantage of lazy execution where available:

```python
# Polars: build the query lazily, then collect (validate() takes a DataFrame)
df = pl.scan_csv("data/*.csv").filter(pl.col("age") > 18).collect()
report = sumeh_polars.validate(df, rules)
good_df, bad_df = report.split()

# Dask (Lazy): validation only, no report.split()
df = dd.read_csv("data/*.csv")  
df = df[df.age > 18]  
report = sumeh_dask.validate(df, rules)  # Triggers execution

```

### 3. Optimize for Your Environment

* **Local laptop** → Pandas / Polars
* **Corporate server** → DuckDB / Dask
* **Cloud** → BigQuery / Snowflake / PySpark
* **Edge/IoT** → Polars (smallest footprint)

### 4. Consider Data Format

| Format | Best Engine |
| --- | --- |
| CSV | DuckDB, Polars |
| Parquet | DuckDB, Polars, PySpark |
| JSON | Pandas, Polars |
| Cloud Storage | BigQuery, PySpark, Athena |

---

## Troubleshooting

### Import Errors

**Problem:** `ModuleNotFoundError: No module named 'polars'`

**Solution:** Sumeh uses optional dependencies to keep the core lightweight. Install the specific engine you need:

```bash
pip install "sumeh[polars]"
pip install "sumeh[pyspark]"

```

### Memory Errors

**Problem:** Pandas runs out of memory (OOM)

**Solutions:**

1. Switch to **Polars** (much lower memory footprint).
2. Use **Dask** (out-of-core processing via disk spilling).
3. Sample the data first.
4. Use a columnar format like Parquet instead of CSV.

```python
# Option 1: Polars
import polars as pl
from sumeh import polars as sumeh_pl
df = pl.read_csv("large.csv")
report = sumeh_pl.validate(df, rules)

# Option 2: Dask
import dask.dataframe as dd
from sumeh import dask as sumeh_dd
df = dd.read_csv("large.csv")
report = sumeh_dd.validate(df, rules)

```

### Slow Performance

**Problem:** Validation takes too long

**Solutions:**

1. Use a faster engine like **Polars** or **DuckDB**.
2. Parallelize with **Dask** or **Spark**.
3. Reduce data size (filter first).

---

## Switching Engines

The rules and the `ValidationReport` stay the same between engines; only the loading code and the `validate()` arguments change (see [Engine signatures](#engine-signatures)). PyFlink is the exception.

### Pandas → Polars

```python
# Before (Pandas)
import pandas as pd
from sumeh import pandas as sumeh_pd

df = pd.read_csv("data.csv")
report = sumeh_pd.validate(df, rules)

# After (Polars)
import polars as pl
from sumeh import polars as sumeh_pl

df = pl.read_csv("data.csv")
report = sumeh_pl.validate(df, rules)

```

### Pandas → DuckDB

```python
# Before (Pandas)
import pandas as pd
from sumeh import pandas as sumeh_pd
df = pd.read_csv("data.csv")
report = sumeh_pd.validate(df, rules)

# After (DuckDB) - No need to load the DataFrame into Python memory!
import duckdb
from sumeh import duckdb as sumeh_duckdb

conn = duckdb.connect()
report = sumeh_duckdb.validate("data.csv", rules, connection=conn)

```
