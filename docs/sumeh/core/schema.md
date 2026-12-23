# Schema Extraction & Validation

## `nullable`

A contract that sets `"nullable": False` means something different per engine:

- **PySpark**: it checks the declared `nullable` flag of the DataFrame schema.
  The data is not read, so a column declared nullable fails even without nulls.
- **pandas, Polars and Dask**: these have no declared flag, so it checks that
  no missing value (`NULL`/`NaN`/`NaT`) is observed. An empty DataFrame passes,
  and a contract that passes today starts failing when a null shows up.

Only the columns (and Polars struct fields) that set `"nullable": False` are
read; on Dask they are all computed in one pass. A struct field is missing when
its struct is null.

## Types and nested fields

Types are compared by family (`decimal(10,2)` matches any decimal or float
column, `datetime64[us]` any date or time column). A categorical column is a
`string`, whatever the type of its categories.

Nested `fields` are checked on Polars and Spark structs and lists of structs.
On any other column, a contract with `fields` fails.

::: sumeh.core.services.schema
