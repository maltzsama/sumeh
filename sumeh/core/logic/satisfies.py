"""
``satisfies`` on the DataFrame engines.

``rule.value`` is a SQL boolean condition written by the caller, for example
``"age >= 18 AND status != 'banned'"``. It is parsed with SQLGlot, exactly as
the SQL engines do, then evaluated by the engine itself where there is a SQL
expression evaluator (``pl.sql_expr`` on polars, ``F.expr`` on pyspark) or by
DuckDB over the frame on pandas and dask. Nothing is evaluated as Python.

A row passes only when the condition is TRUE. FALSE and NULL (an unknown
comparison, e.g. ``age > 0`` with ``age`` missing) fail the row, like the SQL
engines: ``NOT COALESCE(condition, FALSE)``. Write ``age IS NULL OR age > 0`` to
let missing values through.

The condition is caller-provided SQL: sanitizing it is the caller's
responsibility.
"""

from typing import Any, List, cast

import numpy as np
import pandas as pd
import sqlglot
import sqlglot.expressions as exp

from sumeh.core.rules.rule_definition import RuleDefinition

_POSITION = "__sumeh_pos__"
_TABLE = "__sumeh_frame__"


def parse_condition(rule: RuleDefinition) -> exp.Expression:
    """The rule's SQL condition as a SQLGlot expression (``ValueError`` if bad)."""
    value = rule.value
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            "satisfies needs a SQL boolean condition as value, "
            f"for example 'age >= 18 AND status != \"banned\"', got {value!r}"
        )
    try:
        return cast(exp.Expression, sqlglot.condition(value))
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"satisfies: cannot parse condition {value!r}: {e}") from e


def pass_mask(frame: pd.DataFrame, rule: RuleDefinition) -> pd.Series:
    """
    Boolean Series, aligned with ``frame``: True where the condition is TRUE.

    Evaluated by DuckDB over the columns the condition references.
    """
    try:
        import duckdb
    except ImportError as e:
        raise ImportError(
            "the 'satisfies' rule on pandas and dask needs DuckDB to evaluate "
            "the SQL condition: pip install 'sumeh[duckdb]'"
        ) from e

    parsed = parse_condition(rule)
    condition = parsed.sql(dialect="duckdb")
    lookup = {str(c).lower(): c for c in frame.columns}
    wanted: List[Any] = []
    for column in parsed.find_all(exp.Column):
        actual = lookup.get(column.name.lower())
        if actual is not None and actual not in wanted:
            wanted.append(actual)
    # The frame can hold sumeh's own list-of-dict ``_dq_errors`` column: only
    # the referenced columns are handed to DuckDB.
    subset = frame[wanted].copy()
    subset.columns = [str(c) for c in subset.columns]
    subset[_POSITION] = np.arange(len(subset))

    con = duckdb.connect()
    try:
        con.register(_TABLE, subset)
        out = con.execute(
            f"SELECT COALESCE(({condition}), FALSE) AS ok FROM {_TABLE} "
            f"ORDER BY {_POSITION}"
        ).fetchnumpy()["ok"]
    finally:
        con.close()
    return pd.Series(np.asarray(out, dtype=bool), index=frame.index)


def fail_mask(frame: pd.DataFrame, rule: RuleDefinition) -> pd.Series:
    """True where the row fails the condition."""
    return ~pass_mask(frame, rule)
