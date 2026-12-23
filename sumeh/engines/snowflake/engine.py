"""
Snowflake Engine - SQL-based validation with Snowflake.

Snowflake is a cloud-native data warehouse with separation of storage and compute.
Uses pure SQL validation (no Snowpark Client dependency).

Two modes:
1. validate() - Execute validation and return ValidationReport
2. get_validation_sql() - Generate SQL without executing (Open SQL)
"""

import time
from typing import List, Optional, Any

from sumeh.core.baseline import BaselineProvider, check_baseline_provider
from sumeh.core.engine_support import merge_results, split_skipped
from sumeh.core.models.validation import ValidationReport
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.identifiers import count_query
from sumeh.engines.sql_core.runner import run_with_isolation


def get_validation_sql(
    rules: List[RuleDefinition], table_name: str, global_filter: Optional[str] = None
) -> str:
    """
    Generate Snowflake validation SQL without executing (Open SQL mode).

    Returns the SQL query as a string for manual execution or inspection.

    Args:
        rules: Validation rules
        table_name: Target table name (database.schema.table)
        global_filter: Optional WHERE clause (e.g., "date = '2024-01-01'")

    Returns:
        SQL query string (Snowflake dialect)

    Example:
        >>> from sumeh import snowflake as sumeh_snowflake
        >>>
        >>> sql = sumeh_snowflake.get_validation_sql(
        ...     rules=rules,
        ...     table_name="analytics.public.users",
        ...     global_filter="created_at >= '2024-01-01'"
        ... )
        >>> print(sql)
        >>> # Copy-paste into Snowflake Worksheet or execute via snowflake-connector-python
    """
    sql_query, _ = compile_rules_to_sql(
        rules=rules,
        table_name=table_name,
        dialect="snowflake",
        global_filter=global_filter,
    )
    return sql_query


def validate(
    table_name: str,
    rules: List[RuleDefinition],
    connection: Any,
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validates data using Snowflake (pure SQL, no Snowpark dependency).

    Args:
        table_name: Fully qualified table name (database.schema.table)
        rules: Validation rules
        connection: snowflake.connector.connection or cursor
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.

    Returns:
        ValidationReport with .generated_sql for inspection

    Example:
        >>> import snowflake.connector
        >>> from sumeh import snowflake as sumeh_snowflake
        >>>
        >>> conn = snowflake.connector.connect(
        ...     user='admin',
        ...     password='password',
        ...     account='xy12345.us-east-1',
        ...     warehouse='COMPUTE_WH',
        ...     database='analytics',
        ...     schema='public'
        ... )
        >>>
        >>> report = sumeh_snowflake.validate("analytics.public.users", rules, conn)
        >>> print(report.generated_sql)
        >>>
        >>> # Works with Snowpark Connect for Spark too!
        >>> # Just use PySpark engine with snowpark_connect session
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    try:
        # Get total rows
        try:
            cursor = (
                connection.cursor() if hasattr(connection, "cursor") else connection
            )
            cursor.execute(count_query(table_name, "snowflake"))
            total_rows = cursor.fetchone()[0]
        except Exception as e:
            return ValidationReport(
                results=[],
                total_rows=0,
                execution_time_ms=(time.time() - start_time) * 1000,
                engine="snowflake",
                error_message=f"Table access error: {e}",
            )

        # Rules with execute=False are never compiled or executed
        runnable, skipped = split_skipped(rules, supports_filter=True)

        def execute_row(sql: str):
            cursor.execute(sql)
            return cursor.fetchone()

        executed: list = []
        generated_sql = ""
        if runnable:
            # Single query first; per-rule fallback if it fails
            executed, generated_sql = run_with_isolation(
                runnable,
                table_name,
                "snowflake",
                execute_row,
                total_rows,
                baseline_provider=baseline_provider,
            )

        return ValidationReport(
            results=merge_results(len(rules), executed, skipped),
            total_rows=total_rows,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="snowflake",
            generated_sql=generated_sql,
        )

    except Exception as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="snowflake",
            error_message=f"Snowflake Engine Error: {e}",
        )
