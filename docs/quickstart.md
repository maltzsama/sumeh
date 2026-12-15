# Quickstart 🚀

A concise guide to getting started with Sumeh's unified data quality framework.

## 1. Installation 💻

Install Sumeh via pip. The core package includes the Pandas engine. You can add extra engines as needed:

```bash
# Core only (Pandas)
pip install sumeh

# With specific engines
pip install sumeh[polars,duckdb]
pip install sumeh[pyspark]

```

## 2. Defining Rules ⚙️

Rules in v2.0 are simply lists of `RuleDefinition` dataclasses. You can define them directly in code, or load them from any source (CSV, databases) using your standard tools like Pandas or DuckDB.

```python
from sumeh.core.rules.rule_definition import RuleDefinition
import pandas as pd

# Define directly
rules = [
    RuleDefinition(field="user_id", check_type="is_unique", threshold=1.0),
    RuleDefinition(field="email", check_type="is_complete", threshold=1.0),
    RuleDefinition(field="age", check_type="has_mean", value=35.0, tolerance=0.1)
]

# Row-level rules take `value` where they need a parameter, e.g.
#   RuleDefinition(field="age", check_type="is_between", value=[18, 120])
#   RuleDefinition(field="status", check_type="is_contained_in", value=["active", "inactive"])
# Table-level rules (has_mean, has_sum, ...) are exact unless `tolerance` is set.
# `tolerance` is relative (0.1 = 10%), or absolute when the expected value is 0.
# `threshold` is the minimum pass rate and only applies to row-level rules.
# `id` is optional (derived from the rule content when omitted) and shows up as `rule_id`.
# `filter` is a SQL condition that limits the rows a rule applies to; SQL engines only.
# `execute=False` keeps the rule but reports it as SKIPPED.

# OR load them from a CSV (columns: field, check_type, value, threshold, tolerance, execute, id, filter)
from sumeh.config.csv import load_rules_csv

rules_from_csv = load_rules_csv("rules.csv")

# OR from any DataFrame of rule rows (extra columns are kept in rule.metadata)
df_rules = pd.read_csv("rules.csv")
rules_from_df = [RuleDefinition.from_dict(row) for row in df_rules.to_dict(orient="records")]

```

## 3. Data Validation 🔍

Sumeh v2.0 uses a **namespace-first API**. You explicitly import the engine you want to use. This provides perfect IDE autocomplete and avoids hidden runtime routing.

```python
from sumeh import pandas as sumeh_pandas
import pandas as pd

df = pd.read_csv("customers.csv")

# Validate returns a comprehensive ValidationReport
report = sumeh_pandas.validate(df, rules)

```

Other engines follow the same pattern, with the arguments that fit where the data lives:

```python
import duckdb
from sumeh import duckdb as sumeh_duckdb

con = duckdb.connect()
con.register("customers", df)

# DuckDB takes a DataFrame, a file path or a table name registered on the connection
duckdb_report = sumeh_duckdb.validate("customers", rules, connection=con)

```

Warehouse engines take a table and a client or connection (see the [engine overview](sumeh/engines/engines.md)):

<!-- skip-test: needs BigQuery credentials -->
```python
from google.cloud import bigquery
from sumeh import bigquery as sumeh_bigquery

client = bigquery.Client(project="my-project")
bq_report = sumeh_bigquery.validate("my-project.my_dataset.customers", rules, client=client)

```

## 4. Working with the Report 📊

The `ValidationReport` object contains all your metrics and statuses, and allows for single-pass data bifurcation.

```python
# 1. High-level metrics
print(f"Pass rate: {report.pass_rate:.2%}")  # skipped rules are excluded
print(f"Passed: {len(report.passed)} | Failed: {len(report.failed)}")
print(f"Errors: {len(report.errors)} | Skipped: {len(report.skipped)}")

# `ok` is True when nothing failed or errored and the run itself did not crash;
# `error_message` is set when the whole run failed.
if not report.ok:
    print(report.error_message or "some rules failed")

# 2. Detailed results (status is PASS, FAIL, ERROR or SKIPPED)
for result in report.failed:
    print(f"x [{result.check_type}] on {result.field}: {result.message}")

# 3. Summary Dictionary (great for APIs)
summary_dict = report.summary()

# 4. Bifurcation (split clean and bad data)
good_df, bad_df = report.split()
bad_df.to_csv("quarantine.csv", index=False)

```

`report.split()` is available on Pandas, Polars, PySpark and DuckDB (`bifurcate=True`). On the SQL engines each rule is isolated: if the combined query fails, every rule is retried on its own and only the rules that really break come back as `ERROR`.

The exact behaviour of each rule (NULL handling, regex search semantics, uniqueness, date rules and the "today" clock) is documented in [Rules & Definitions: Semantics](sumeh/core/rules.md#semantics).
