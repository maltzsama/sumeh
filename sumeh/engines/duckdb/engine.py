"""
DuckDB Engine - Strict Mode.
No file reading magic. User must provide loaded object or table name.
"""

import time
from datetime import datetime, timezone
from typing import List, Union, Any, Optional

import duckdb
import sqlglot
import sqlglot.expressions as exp

from sumeh.core.engine_support import merge_results, split_skipped
from sumeh.core.models.validation import (
    ValidationLevel,
    ValidationReport,
    ValidationStatus,
)
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.duckdb.validator import ValidatedDuckDBDataFrame
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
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


def validate(
    df: Union[Any, str, duckdb.DuckDBPyRelation],
    rules: List[RuleDefinition],
    connection: Optional[duckdb.DuckDBPyConnection] = None,
    baseline_provider=None,
    table_name: str = "dataset",
    bifurcate: bool = False,
) -> ValidationReport:
    """
    Validates data using DuckDB.

    Args:
        df: Data source. Must be:
            - duckdb.DuckDBPyRelation (Native object)
            - Pandas/Polars/Arrow DataFrame (In-memory)
            - String: NAME of an existing table in 'connection'.
        rules: Validation rules
        connection: Optional existing connection. Required if df is a table name string.
    """
    start_time = time.time()
    con = None
    should_close = False

    generated_sql = ""

    try:
        if isinstance(df, duckdb.DuckDBPyRelation):
            con = connection or _new_connection()
            should_close = connection is None
            df.create_view(table_name, replace=True)

            total_rows = _fetch_scalar(
                con=con, sql=f"SELECT COUNT(*) FROM {table_name}"
            )

        elif isinstance(df, str):
            if not connection:
                raise ValueError(
                    "If 'df' is a table name (str), you MUST provide the 'connection'."
                )
            con = connection
            table_name = df
            try:
                total_rows = _fetch_scalar(
                    con=con, sql=f"SELECT COUNT(*) FROM {table_name}"
                )
            except Exception:
                return ValidationReport(
                    results=[],
                    total_rows=0,
                    engine="duckdb",
                    execution_time_ms=(time.time() - start_time) * 1000,
                    error_message=f"Table '{table_name}' not found in provided connection.",
                )

        else:  # In-memory DataFrame (pandas, polars, arrow)
            con = connection or _new_connection()
            should_close = connection is None
            con.register(table_name, df)
            total_rows = (
                len(df)
                if hasattr(df, "__len__")
                else _fetch_scalar(con, f"SELECT COUNT(*) FROM {table_name}")
            )

        # --- SQL aggregated validation (single query, per-rule isolation on failure) ---
        runnable, skipped = split_skipped(rules, supports_filter=True)
        executed: list = []
        if runnable:
            executed, generated_sql = run_with_isolation(
                runnable,
                table_name,
                "duckdb",
                lambda sql: con.execute(sql).fetchone(),
                total_rows=total_rows,
            )
        results = merge_results(len(rules), executed, skipped)

        # --- Bifurcation (optional) ---
        df_validated = None
        if bifurcate:
            df_validated = _bifurcate(con, table_name, rules, results)

        return ValidationReport(
            results=results,
            total_rows=total_rows,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="duckdb",
            df_validated=df_validated,
            generated_sql=generated_sql or None,
        )

    except Exception as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="duckdb",
            error_message=f"DuckDB Engine Error: {str(e)}",
        )
    finally:
        if should_close and con:
            try:
                con.close()
            except Exception:
                pass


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


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _pair_results_with_rules(rules: List[RuleDefinition], results: list):
    """Pair each result with its rule: positionally, else by (unique) rule id."""
    if len(rules) == len(results):
        return list(zip(rules, results, strict=True))
    by_id = {r.id: r for r in rules}
    return [(by_id[res.rule_id], res) for res in results if res.rule_id in by_id]


def _bifurcate(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    rules: List[RuleDefinition],
    results: list,
) -> ValidatedDuckDBDataFrame:
    """
    Build the validated frame: every input row plus a ``_dq_errors`` list of
    structs, one per FAIL row-level rule the row violates.

    The per-row predicate comes from the same analyzer condition as the metric
    (NULL counts as failing), so flagged rows per rule match the rule's fail
    count; every row lands in exactly one of good/bad.
    """
    fail_selects: List[str] = []
    structs: List[str] = []
    timestamp = datetime.now(timezone.utc).isoformat()

    for rule, result in _pair_results_with_rules(rules, results):
        if (
            result.status != ValidationStatus.FAIL
            or result.level != ValidationLevel.ROW
        ):
            continue
        fail_cond = row_fail_condition(rule)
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
        fail_selects.append(f"{fail_cond.sql(dialect='duckdb')} AS {flag}")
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
        structs.append(f"CASE WHEN {flag} THEN {{{struct}}} END")

    columns = [row[0] for row in con.execute(f"DESCRIBE {table_name}").fetchall()]
    exclude = " EXCLUDE (_dq_errors)" if "_dq_errors" in columns else ""

    if structs:
        errors = f"list_filter([{', '.join(structs)}], x -> x IS NOT NULL)"
        sql = (
            f"SELECT * EXCLUDE ({', '.join(f'__sumeh_fail_{i}' for i in range(len(structs)))}),"
            f" {errors} AS _dq_errors FROM ("
            f"SELECT *{exclude}, {', '.join(fail_selects)} FROM {table_name})"
        )
    else:
        sql = (
            f"SELECT *{exclude}, CAST([] AS {_ERROR_STRUCT_TYPE}[]) AS _dq_errors "
            f"FROM {table_name}"
        )

    validated = con.execute(sql).df()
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
