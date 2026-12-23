"""
Redshift Engine - SQL-based validation with AWS Redshift.

AWS Redshift is a fully managed, petabyte-scale data warehouse.
Postgres-based with MPP architecture.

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
    Generate Redshift validation SQL without executing (Open SQL mode).

    Returns the SQL query as a string for manual execution or inspection.

    Args:
        rules: Validation rules
        table_name: Target table name (schema.table)
        global_filter: Optional WHERE clause (e.g., "date = '2024-01-01'")

    Returns:
        SQL query string (Redshift dialect)

    Example:
        >>> from sumeh import redshift as sumeh_redshift
        >>>
        >>> sql = sumeh_redshift.get_validation_sql(
        ...     rules=rules,
        ...     table_name="public.users",
        ...     global_filter="created_at >= '2024-01-01'"
        ... )
        >>> print(sql)
        >>> # Copy-paste into Redshift Query Editor or execute via psycopg2
    """
    sql_query, _ = compile_rules_to_sql(
        rules=rules,
        table_name=table_name,
        dialect="redshift",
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
    Validates data using AWS Redshift.

    Args:
        table_name: Fully qualified table name (schema.table)
        rules: Validation rules
        connection: psycopg2 or redshift_connector connection
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.

    Returns:
        ValidationReport with .generated_sql for inspection

    Example:
        >>> import psycopg2
        >>> from sumeh import redshift as sumeh_redshift
        >>>
        >>> conn = psycopg2.connect(
        ...     host='my-cluster.region.redshift.amazonaws.com',
        ...     port=5439,
        ...     user='admin',
        ...     password='password',
        ...     database='analytics'
        ... )
        >>>
        >>> report = sumeh_redshift.validate("public.users", rules, conn)
        >>> print(report.generated_sql)
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    try:
        # Get total rows
        try:
            cursor = connection.cursor()
            cursor.execute(count_query(table_name, "redshift"))
            total_rows = cursor.fetchone()[0]
        except Exception as e:
            return ValidationReport(
                results=[],
                total_rows=0,
                execution_time_ms=(time.time() - start_time) * 1000,
                engine="redshift",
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
                "redshift",
                execute_row,
                total_rows,
                baseline_provider=baseline_provider,
            )

        return ValidationReport(
            results=merge_results(len(rules), executed, skipped),
            total_rows=total_rows,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="redshift",
            generated_sql=generated_sql,
        )

    except Exception as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="redshift",
            error_message=f"Redshift Engine Error: {e}",
        )
