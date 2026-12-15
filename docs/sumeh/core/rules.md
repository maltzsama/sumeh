# Rules & Definitions

In Sumeh v2.0, the validation engine is completely decoupled from the storage layer. Rules are defined using a strictly typed dataclass. 

You extract your rule configurations using your standard data tools (Pandas, DuckDB, etc.) and map them directly into `RuleDefinition` objects.

## Semantics

Every engine (pandas, polars, dask, pyspark, ray, duckdb and the SQL warehouses
BigQuery, Snowflake, Redshift, Athena, Trino and Doris) implements the same
semantics, so the same rules on the same data give the same pass rate. They are
checked by a cross-engine conformance test.

**A. Missing values in value rules are ignored.** `NULL`, `None`, `NaN`,
`pd.NA` and `NaT` make the row pass for: `is_equal`, `is_greater_than`,
`is_less_than`, `is_greater_or_equal_than`, `is_less_or_equal_than`,
`is_positive`, `is_negative`, `is_in_millions`, `is_in_billions`, `is_between`,
`is_equal_than` (a missing value on either side passes), `is_contained_in`,
`is_in`, `not_contained_in`, `not_in` and `has_pattern`. Completeness is the job
of `is_complete`.

**B. Completeness.** `is_complete` fails `NULL` rows; `are_complete` fails rows
where any listed field is `NULL`.

**C. `is_legit`** fails rows that are `NULL`, empty or whitespace-only.

**D. Uniqueness.** A row fails when its key occurs more than once; all
occurrences fail (like pandas `duplicated(keep=False)`).

- `is_unique` / `are_unique`: rows whose key is `NULL` (any key column for
  `are_unique`) are ignored and never count as duplicates of each other (SQL
  `UNIQUE` semantics).
- `is_primary_key` / `is_composite_key`: a `NULL` key (any column) fails, and so
  do duplicates.

**E. Regular expressions.** `has_pattern` uses search semantics (Python
`re.search`): the pattern is not anchored, use `^` and `$` to anchor it.
Non-string columns are matched against their string representation. The
generated SQL uses the search operator of each dialect: DuckDB
`REGEXP_MATCHES`, Spark `RLIKE`, BigQuery `REGEXP_CONTAINS`, Trino/Athena
`REGEXP_LIKE`, Redshift `~`, Doris `REGEXP`, and Snowflake
`REGEXP_INSTR(col, pattern) > 0` (Snowflake's `REGEXP_LIKE` is implicitly
anchored).

**F. Pass rate.** Row-level `pass_rate` is passing rows divided by total rows;
ignored `NULL` rows count as passing. On SQL engines, a rule `filter`
restricts both `pass_rate` and the fail count to the filtered rows. Uniqueness
is evaluated over the table (or the global filter), and then restricted by the
rule filter.

Notes: `is_legit` trims spaces on SQL engines. Ray Data does not implement the
uniqueness rules.

::: sumeh.core.rules.rule_definition