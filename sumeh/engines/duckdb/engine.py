"""
DuckDB Engine - Strict Mode.
No file reading magic. User must provide loaded object or table name.
"""

import time
from datetime import datetime, timezone
from typing import List, Any, Optional, Tuple, cast

import duckdb
import pandas as pd
import sqlglot
import sqlglot.expressions as exp

from sumeh.core.baseline import BaselineProvider, check_baseline_provider
from sumeh.core.engine_support import (
    build_error_result,
    merge_results,
    split_skipped,
)
from sumeh.core.models.validation import (
    ValidationLevel,
    ValidationReport,
    ValidationStatus,
)
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.duckdb.validator import ValidatedDuckDBDataFrame
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.identifiers import count_query, table_expr
from sumeh.engines.sql_core.registry import row_fail_condition
from sumeh.engines.sql_core.runner import run_with_isolation


def _fetch_scalar(con, sql: str):
    row = con.execute(sql).fetchone()

    if row is None:
        raise ValueError(f"Query returned no rows: {sql}")

    return row[0]


def _new_connection() -> duckdb.DuckDBPyConnection:
    """
    In-memory connection pinned to UTC, so the calendar date of a TIMESTAMPTZ
    does not depend on the machine's time zone. A caller-supplied connection
    keeps its own ``TimeZone`` setting.
    """
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _object_name(table_name: str) -> str:
    """
    Name under which an in-memory object is registered. Must be a single,
    valid identifier part; returned unquoted so register()/create_view() and
    the generated SQL refer to the same object.
    """
    table = table_expr(table_name, "duckdb")
    if table.args.get("db") or table.args.get("catalog"):
        raise ValueError(
            f"Invalid table name {table_name!r}: a registered object cannot be qualified."
        )
    return table.name


def _require_connection(
    connection: Optional[duckdb.DuckDBPyConnection],
) -> duckdb.DuckDBPyConnection:
    if not connection:
        raise ValueError(
            "If 'df' is a table name (str), you MUST provide the 'connection'."
        )
    return connection


def _count_named_table(
    con: duckdb.DuckDBPyConnection, table_name: str
) -> Optional[int]:
    """Row count of an existing table; None if it cannot be queried."""
    count_sql = count_query(table_name, "duckdb")  # rejects invalid names
    try:
        return _fetch_scalar(con=con, sql=count_sql)
    except Exception:
        return None


def _register_object(con: duckdb.DuckDBPyConnection, table_name: str, df: Any) -> int:
    """Expose a relation or in-memory DataFrame as ``table_name``; count its rows."""
    if isinstance(df, duckdb.DuckDBPyRelation):
        df.create_view(table_name, replace=True)
    else:  # In-memory DataFrame (pandas, polars, arrow)
        con.register(table_name, df)
        if hasattr(df, "__len__"):
            return len(df)
    return _fetch_scalar(con=con, sql=count_query(table_name, "duckdb"))


def _run_rules(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    rules: List[RuleDefinition],
    total_rows: int,
    baseline_provider: Optional[BaselineProvider],
) -> Tuple[list, str]:
    """
    SQL aggregated validation (single query, per-rule isolation on failure).

    Returns ``(results, generated_sql)``.
    """
    runnable, skipped = split_skipped(rules, supports_filter=True)
    executed: list = []
    generated_sql = ""
    if runnable:
        executed, generated_sql = run_with_isolation(
            runnable,
            table_name,
            "duckdb",
            lambda sql: con.execute(sql).fetchone(),
            total_rows=total_rows,
            baseline_provider=baseline_provider,
        )
    results = merge_results(len(rules), executed, skipped)
    _flag_unevaluable_satisfies(con, table_name, rules, results)
    return results, generated_sql


def _error_report(message: str, start_time: float) -> ValidationReport:
    return ValidationReport(
        results=[],
        total_rows=0,
        execution_time_ms=(time.time() - start_time) * 1000,
        engine="duckdb",
        error_message=message,
    )


def _close_quietly(con: duckdb.DuckDBPyConnection) -> None:
    try:
        con.close()
    except Exception:
        pass


def validate(
    df: Any | str | duckdb.DuckDBPyRelation,
    rules: List[RuleDefinition],
    connection: Optional[duckdb.DuckDBPyConnection] = None,
    baseline_provider: Optional[BaselineProvider] = None,
    table_name: str = "dataset",
    bifurcate: bool = False,
) -> ValidationReport:
    """
    Validates data using DuckDB.

    Args:
        df: Data source. Must be:
            - duckdb.DuckDBPyRelation (Native object)
            - Pandas/Polars/Arrow DataFrame (In-memory)
            - String: table name in 'connection', or a file DuckDB can read
              ("data.csv", or "'dir/data.parquet'" with quotes).
        rules: Validation rules
        connection: Optional existing connection. Required if df is a string.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.
        table_name: Name under which a DataFrame or relation is registered.
        bifurcate: Also build the annotated DataFrame for report.df and
            report.split().
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()
    con = None
    should_close = False

    try:
        if isinstance(df, str):
            con = _require_connection(connection)
            table_name = df
            total_rows = _count_named_table(con, table_name)
            if total_rows is None:
                return _error_report(
                    f"Table '{table_name}' not found in provided connection.",
                    start_time,
                )
        else:  # Relation or in-memory DataFrame
            table_name = _object_name(table_name)
            con = connection or _new_connection()
            should_close = connection is None
            total_rows = _register_object(con, table_name, df)

        results, generated_sql = _run_rules(
            con, table_name, rules, total_rows, baseline_provider
        )

        # --- Bifurcation (optional) ---
        df_validated = None
        if bifurcate:
            df_validated = _bifurcate(
                con,
                table_name,
                rules,
                results,
                index=df.index if isinstance(df, pd.DataFrame) else None,
            )

        return ValidationReport(
            results=results,
            total_rows=total_rows,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="duckdb",
            df_validated=df_validated,
            generated_sql=generated_sql or None,
        )

    except Exception as e:
        return _error_report(f"DuckDB Engine Error: {str(e)}", start_time)
    finally:
        if should_close and con:
            _close_quietly(con)


_ERROR_FIELDS = (
    "rule_id",
    "check_type",
    "field",
    "category",
    "expected",
    "actual",
    "message",
    "timestamp",
)
_ERROR_STRUCT_TYPE = "STRUCT({})".format(
    ", ".join(f"{name} VARCHAR" for name in _ERROR_FIELDS)
)


_ROW_ID = "__sumeh_row_id"


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _pair_results_with_rules(rules: List[RuleDefinition], results: list):
    """Pair each result with its rule: positionally, else by (unique) rule id."""
    if len(rules) == len(results):
        return list(zip(rules, results, strict=True))
    by_id = {r.id: r for r in rules}
    return [(by_id[res.rule_id], res) for res in results if res.rule_id in by_id]


def _flag_unevaluable_satisfies(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    rules: List[RuleDefinition],
    results: list,
) -> None:
    """
    Turn a ``satisfies`` whose condition cannot be evaluated as a boolean into
    an ERROR result for that rule only (as on pandas, polars and dask).

    The pass-rate metric tolerates a non-boolean condition (``satisfies`` with
    ``"a"`` on a DOUBLE column) and reports FAIL, while the strict per-row
    predicate used for bifurcation does not bind. Binding that predicate on an
    empty result (``LIMIT 0``) is cheap and only runs for ``satisfies`` rules.
    """
    for i, rule in enumerate(rules):
        if rule.check_type != "satisfies" or i >= len(results):
            continue
        if results[i].status in (ValidationStatus.SKIPPED, ValidationStatus.ERROR):
            continue
        condition = row_fail_condition(rule, "duckdb")
        if condition is None:
            continue
        probe = (
            exp.select(exp.alias_(condition, "ok"))
            .from_(table_expr(table_name, "duckdb"))
            .limit(0)
            .sql(dialect="duckdb")
        )
        try:
            con.execute(probe)
        except Exception as e:
            results[i] = build_error_result(rule, f"Error: {e}")


def _bifurcate(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    rules: List[RuleDefinition],
    results: list,
    index: Optional[pd.Index] = None,
) -> ValidatedDuckDBDataFrame:
    """
    Build the validated frame: every input row plus a ``_dq_errors`` list of
    structs, one per FAIL row-level rule the row violates.

    The per-row predicate comes from the same analyzer condition as the metric
    (NULL counts as failing), so flagged rows per rule match the rule's fail
    count; every row lands in exactly one of good/bad.
    """
    source = table_expr(table_name, "duckdb")
    fail_selects: List[exp.Expression] = []
    structs: List[exp.Expression] = []
    timestamp = datetime.now(timezone.utc).isoformat()

    for rule, result in _pair_results_with_rules(rules, results):
        if (
            result.status != ValidationStatus.FAIL
            or result.level != ValidationLevel.ROW
        ):
            continue
        fail_cond = row_fail_condition(rule, "duckdb")
        if fail_cond is None:
            continue
        if rule.filter:
            row_filter = exp.Coalesce(
                this=sqlglot.parse_one(rule.filter, read="duckdb"),
                expressions=[exp.false()],
            )
            fail_cond = exp.And(
                this=exp.paren(row_filter), expression=exp.paren(fail_cond)
            )

        flag = f"__sumeh_fail_{len(fail_selects)}"
        fail_selects.append(cast(exp.Expression, exp.alias_(fail_cond, flag)))
        values = (
            result.rule_id,
            result.check_type,
            result.field,
            result.category,
            result.expected_value,
            result.actual_value,
            result.message,
            timestamp,
        )
        struct = ", ".join(
            f"{name}: {_sql_str(value)}"
            for name, value in zip(_ERROR_FIELDS, values, strict=True)
        )
        structs.append(
            cast(
                exp.Expression,
                sqlglot.parse_one(
                    f"CASE WHEN {exp.column(flag).sql(dialect='duckdb')} THEN {{{struct}}} END",
                    read="duckdb",
                ),
            )
        )

    describe = exp.Describe(this=source.copy()).sql(dialect="duckdb")
    # Explicit column lists (no ``SELECT * EXCLUDE``): the sqlglot arg name for
    # EXCLUDE differs across versions. A pre-existing ``_dq_errors`` column is
    # replaced, as the pandas engine does.
    columns = [
        row[0] for row in con.execute(describe).fetchall() if row[0] != "_dq_errors"
    ]
    cols = [exp.column(c, quoted=True) for c in columns]
    row_id = exp.column(_ROW_ID)

    # Number the input rows before any rule window runs, so the output can be
    # returned in input order.
    numbered = exp.select(*cols).from_(source)
    numbered.set(
        "expressions",
        [
            *cols,
            sqlglot.parse_one(f"row_number() OVER () - 1 AS {_ROW_ID}", read="duckdb"),
        ],
    )

    if structs:
        errors = exp.func(
            "list_filter",
            exp.Array(expressions=structs),
            exp.Lambda(
                this=exp.not_(exp.Is(this=exp.column("x"), expression=exp.null())),
                expressions=[exp.to_identifier("x")],
                # ``LAMBDA x : ...`` (DuckDB >= 1.3). The ``x -> ...`` arrow
                # form is rejected by DuckDB 2.
                colon=True,
            ),
        )
        inner = exp.select(*cols, row_id, *fail_selects).from_(numbered.subquery())
        query = exp.select(*cols, row_id, exp.alias_(errors, "_dq_errors")).from_(
            inner.subquery()
        )
    else:
        empty = sqlglot.parse_one(f"CAST([] AS {_ERROR_STRUCT_TYPE}[])", read="duckdb")
        query = exp.select(*cols, row_id, exp.alias_(empty, "_dq_errors")).from_(
            numbered.subquery()
        )
    sql = query.order_by(row_id).sql(dialect="duckdb")

    validated = con.execute(sql).df().drop(columns=_ROW_ID)
    if index is not None and len(index) == len(validated):
        validated.index = index
    validated["_dq_errors"] = [
        [dict(e) for e in errs] if errs is not None else []
        for errs in validated["_dq_errors"]
    ]
    return ValidatedDuckDBDataFrame(validated)


def get_validation_sql(rules, table_name, global_filter=None):
    """Generate DuckDB SQL."""
    return compile_rules_to_sql(
        rules, table_name, dialect="duckdb", global_filter=global_filter
    )[0]
