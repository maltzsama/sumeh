# Rules & Definitions

The validation engine is completely decoupled from the storage layer. Rules are defined using a strictly typed dataclass. 

You extract your rule configurations using your standard data tools (Pandas, DuckDB, etc.) and map them directly into `RuleDefinition` objects.

## Semantics

pandas, polars, dask, pyspark, duckdb and the SQL warehouses (BigQuery,
Snowflake, Redshift, Athena, Trino and Doris) implement the same semantics, so
the same rules on the same data give the same pass rate; a cross-engine
conformance test checks this. Ray Data runs a subset of the row-level rules (see
the notes at the end). PyFlink also runs a subset, with its own UDFs, and these
semantics are not guaranteed there.

**Reported `field`.** For a multi-column rule (`field` is a list, e.g.
`are_unique` on `["k", "s"]`) every engine reports the comma-joined column
names, `"k,s"`, in both `ValidationResult.field` and `_dq_errors[].field`.

**Column names.** `field` is the exact name of one column, never a SQL
expression: `a.b`, `a,b`, `x ` (trailing space), `'q'` and `[z]` are valid names.
The same holds for the column named in the `value` of `is_equal_than`.

- The SQL engines quote such names as one identifier. Do not quote the name
  yourself: the quotes would become part of it.
- Plain names (letters, digits, `_` and `$`, not starting with a digit or `$`)
  stay unquoted and follow the case folding of the warehouse. On Snowflake
  `email` therefore means `EMAIL`; reach a column created as `"email"` through
  `satisfies` or a view.
- Reserved words are quoted, so on Snowflake they are case-sensitive: write
  `order` for a column created as `"order"` and `ORDER` for `"ORDER"`.
- `a.b` does not reach a struct field or a qualified column. Use `satisfies`
  (`a.b IS NOT NULL`) or a view.
- A string written as a bracketed list with a comma, `"[a, b]"`, is a list of
  columns.

Up to 3.4 `field` was parsed instead; see
[Upgrading to 3.5](https://github.com/maltzsama/sumeh/blob/main/README.md#upgrading-to-35).

`RuleDefinition.from_dict` parses text more leniently, for compatibility: it
splits `"a,b"` into two columns and strips outer quotes, brackets and spaces.
Pass a one-item list to name such a column there: `{"field": ["a,b"]}`, or the
text `["a,b"]` in a rules table.

**A. Missing values in value rules are ignored.** `NULL`, `None`, `NaN`,
`pd.NA` and `NaT` make the row pass for: `is_equal`, `is_greater_than`,
`is_less_than`, `is_greater_or_equal_than`, `is_less_or_equal_than`,
`is_positive`, `is_negative`, `is_in_millions`, `is_in_billions`, `is_between`,
`is_equal_than` (a missing value on either side passes), `is_contained_in`,
`is_in`, `not_contained_in`, `not_in` and `has_pattern`. Completeness is the job
of `is_complete`.

A `str` value is compared as text. The compiler of the SQL engines knows no
column types, so `is_greater_than` with `"10"` on a numeric column is
`col > '10'` and follows the warehouse (an implicit cast on DuckDB, an error on
BigQuery or Trino); pandas compares a number with text as not equal. Pass a
number for a numeric column. The rule loaders (`from_dict` and
`load_rules_csv`) already turn numeric text such as `"10"` into `10` (but keep
`007`, `+5` and `1_000` as text); a `RuleDefinition` built in Python keeps the
string.

The `value` of the membership rules must be a list; a scalar (for example the
string `"a,b"`) is an `ERROR` on every engine. `None` entries in the list are
ignored (they match nothing, because `NULL` rows already pass), so
`not_in ["a", None]` fails only `"a"`. An empty list contains nothing:
`is_in []` fails every non-`NULL` row and `not_in []` passes every row.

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
An empty table, or a filter that matches no rows, passes every row-level rule
(`is_complete` and `are_complete` included): there is no row to fail, and no
engine divides by a zero row count. `has_sum` of no values (empty or all-`NULL`
input) is `0`, on every engine; `has_min`, `has_max` and `has_mean` of no
values stay missing and fail their constraint.

**F2. Dialect constructs.** The SQL compiler builds three constructs
explicitly per dialect, so the output is valid on the target engine and does
not depend on the installed sqlglot version:

- *Filtered aggregates.* `agg(...) FILTER (WHERE ...)` on DuckDB, Trino,
  Athena and Databricks; `IF(cond, x, NULL)` on BigQuery, `IFF(cond, x, NULL)`
  on Snowflake and `CASE WHEN cond THEN x END` on Redshift and Doris.
- *Safe date parsing.* An unparseable, non-ISO or impossible date
  (`2024-02-30`, `12/17/1980`) fails the row and never raises: `SAFE_CAST`
  (BigQuery) and `TRY_CAST` (DuckDB, Trino, Athena, Databricks). Redshift
  (no safe cast), Doris (`TRY_CAST` only from 4.0) and Snowflake (`TRY_TO_DATE`
  without a format follows `DATE_INPUT_FORMAT`) share one guard: the ISO regex
  plus an explicit month/day/leap-year check, then a deterministic conversion
  of the 10-character prefix inside the guarded branch.
- *Standard deviation.* `has_std` is the sample estimator (`STDDEV_SAMP`,
  `n - 1`) everywhere, like the pandas, polars, pyspark, dask and ray engines.

**G. Dates.** Applies to `is_today`, `is_yesterday`, `is_t_minus_1`,
`is_t_minus_2`, `is_t_minus_3`, `is_past_date`, `is_future_date`,
`is_date_after`, `is_date_before`, `is_date_between`, `is_on_weekday`,
`is_on_weekend`, `is_on_monday` ... `is_on_sunday`; `validate_date_format` (H)
follows the same `NULL` rule.

- *Accepted values.* A `date`, a `datetime` (naive or tz-aware) or an ISO string:
  `YYYY-MM-DD`, optionally followed by `T` or a space and a time, optionally
  followed by an offset. `NULL`/`NaT` is ignored (the row passes), as for the
  other value rules. A non-null value that cannot be parsed as a date **fails**;
  it is never turned into `NULL` and passed.
- *Range.* Every date from `0001-01-01` to `9999-12-31` is valid and is compared
  by calendar date, in every engine. Year `0000` is not a valid date: such a
  value fails the row on every engine (it is never an `ERROR`), for
  `validate_date_format` and for all the date rules. Values outside the nanosecond range of
  pandas (before 1677 or after 2262) are not errors.
- *Calendar date.* Comparisons use the calendar date of the value. For tz-aware
  values this is the date in the value's own timezone (the wall-clock date),
  with no conversion to UTC or to local time: `2024-06-15 23:30:00+00:00` is
  the 15th.
- *Today.* "Today" comes from one place, `sumeh.core.clock.today()` (default
  `datetime.date.today()`), used by every engine. Freeze it with
  `with sumeh.core.clock.frozen_today("2024-06-15"): ...` (or `set_today`). The
  SQL engines and pyspark inject it as a `DATE` literal instead of
  `CURRENT_DATE` / `current_date()`.
- *Rules.* `is_today`: date == today; `is_yesterday` and `is_t_minus_1`: date ==
  today - 1 (`is_t_minus_2`, `is_t_minus_3` accordingly); `is_past_date`: date <
  today; `is_future_date`: date > today; `is_date_after` (value): date > value;
  `is_date_before` (value): date < value; `is_date_between` (`[a, b]`):
  `a <= date <= b`, inclusive; `is_on_weekday`: Monday to Friday;
  `is_on_weekend`: Saturday or Sunday; `is_on_<day>`: that calendar weekday.
- *Rule values* are parsed the same way (ISO). An invalid rule value produces an
  `ERROR` result with a message naming the bad value.

Caveats. On SQL engines the column is read through its text form (its first ten
characters), so timestamps use the date the engine prints: DuckDB connections
created by sumeh are pinned to UTC, a connection you pass in keeps its own
`TimeZone`; BigQuery prints `TIMESTAMP` in UTC. Spark stores a `TIMESTAMP` as an
instant and has no per-value zone, so its calendar date is taken in the session
time zone (`spark.sql.session.timeZone`); set it to the zone you mean (UTC in
the conformance tests). Strings keep the date as written on every engine.
Redshift and Doris have no `TRY_CAST`, so an impossible date such as
`2024-02-30` raises there instead of failing the row.

**H. `validate_date_format`.** `value` is a `strftime` format. Supported
directives: `%Y` (four digits), `%m`, `%d`, `%H`, `%M`, `%S` (two digits each) and
`%%`; every other character is a literal. Any other directive (`%b`, `%y`, `%f`,
`%z`...) is an `ERROR` result that names it. The value passes when its whole text
matches the format and spells an existing date and time (`2024-02-30`,
`2023-02-29` and `24:00:00` do not). A format with a day and no year accepts
February 29th. `NULL`/`NaN`/`NaT` are ignored (the row passes), as for the other
value rules in A and G; a non-null value that does not match the format fails.
The SQL engines used to fail `NULL` rows for this rule. The ISO format
(`%Y-%m-%d`, also used when `value` is empty) is the one of the other date rules
in G: it also accepts a time and an offset after the date
(`2024-02-29T10:00:00Z`; the time itself is not range-checked), and rejects
`2024-1-1`, `2026/01/15`, `2024-02-30` and year `0000`, on every engine. Native date and datetime values are checked as their
text, `YYYY-MM-DD` and `YYYY-MM-DD HH:MM:SS`; for any format but ISO, check text
columns. The SQL engines build an anchored regular expression and a calendar
guard from the format (no dialect-specific parsing), so every engine agrees.

**I. `satisfies`.** `value` is a SQL boolean condition written by the caller. A
row passes only when it is `TRUE`: `FALSE` and `NULL` (an unknown comparison,
such as `age > 0` with a missing `age`) fail it, on every engine. Write
`age IS NULL OR age > 0` to let missing values through. The condition is SQL
written in the target engine's dialect (BigQuery backtick identifiers and
`REGEXP_CONTAINS(s, r'a\d')`, DuckDB `s ~ 'a'`, ...). It is parsed with
SQLGlot in that dialect and passed through unchanged, so its semantics are the
engine's own: for example `RLIKE` / `REGEXP_LIKE` match the whole string on
Snowflake and search on most other engines, and sumeh does not rewrite them. It
is evaluated as SQL, never as Python: by the engine on the SQL engines, `pl.sql_expr` on polars, `F.expr` on pyspark and DuckDB on pandas and
dask (`pip install 'sumeh[duckdb]'`). A condition that is not boolean (for
example `value: "a"` on a numeric column) is an `ERROR` for that rule only, and
every other rule is still reported. Sanitizing the condition is the caller's
responsibility.

**J. `has_entropy`** (DataFrame engines). The Shannon entropy in bits
(`-sum(p * log2(p))`) of the non-null values of the column, compared with `value`
like the other aggregations (exact, or within `tolerance`). One distinct value
gives `0`, `n` equally frequent values give `log2(n)`; `NULL`/`NaN` are not a
category; a column without values has entropy `0`.

**K. `validate_schema`** (DataFrame engines). `value` is the expected schema (a
`SchemaDef`, a `{column: type}` dict or its JSON). The result is `PASS` when
`sumeh.core.services.schema.validate` passes, `FAIL` otherwise (pass rate 1 or 0)
with the missing columns, type, nullability and comment errors in the message.
sumeh's own `_dq_errors` column is ignored. `"nullable": False` checks the
declared schema flag on pyspark, and the absence of `NULL`/`NaN` in the data on
pandas, polars and dask (see [Schema](schema.md#nullable)).

**L. Not implemented.** `all_date_checks` ("comprehensive date suite") and
`has_infogain` (information gain needs a target column) have no definition, so
no engine runs them: the manifest lists no engine for them and a rule that uses
one is an `ERROR` that says so. `has_entropy` and `validate_schema` are not
implemented on the SQL engines either, and the manifest does not list them.

**M. Baseline.** A table-level rule that compares a number (`has_min`,
`has_max`, `has_sum`, `has_mean`, `has_std`, `has_cardinality`, `has_entropy`)
and has no `value` (`None` or `NaN`) takes its expected value from the `baseline_provider`
argument of `validate()`. A rule with a `value` never consults it, and neither
do row-level rules, `satisfies` and `validate_schema`. The provider is one of:

- a `ValidationReport`: the reference is the `actual_value` of the result with
  the same rule id, whatever its status. Nothing else is compared, not even
  `check_type` and `field`. Results with the same id and different values are
  ambiguous. `SKIPPED` results are ignored;
- a function `rule -> number | None`, called once per rule and run.

Any other type raises `TypeError`. The reference must be a finite number (`int`,
`float`, `Decimal` or a NumPy number, not `bool`). Without one (unknown id,
`None`, `NaN`, infinite, another type, or an exception raised by the function)
that rule is an `ERROR` whose message starts with `No baseline value`, and
`actual_value` still holds the measured metric, so the report of a first run can
be the baseline of the next one. The other rules are not affected.

`tolerance` works as with `value`: relative to the reference, absolute when the
reference is `0`, exact when unset. When the reference is used, it is the
`expected_value` of the result, `metadata["expected_source"]` is `"baseline"`
and a `FAIL` message ends with `(expected value from baseline)`. The rules passed
to `validate()` are not modified and `rule_id` does not change.

The derived rule id is stable between runs of the same definition and changes
with `check_type`, `field`, `value`, `threshold`, `tolerance` and `filter`. Set
an `id` to keep the match when the definition changes.

Every engine that runs table-level rules supports this, within the rules it
runs. On Ray Data, which runs none, passing a provider emits a `UserWarning`;
PyFlink has no such parameter. The OpenMetadata exporter lists a rule without
`value` as unsupported.

Notes: Ray Data does not implement the uniqueness rules, `is_equal_than`,
`validate_date_format`, `satisfies` or any table-level rule.

::: sumeh.core.rules.rule_definition