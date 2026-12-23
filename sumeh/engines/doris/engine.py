"""
Doris Engine - SQL-based validation with Apache Doris.

Apache Doris is a high-performance, real-time analytical database
based on MPP architecture (formerly Palo).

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
    Generate Doris validation SQL without executing (Open SQL mode).

    Returns the SQL query as a string for manual execution or inspection.

    Args:
        rules: Validation rules
        table_name: Target table name (database.table)
        global_filter: Optional WHERE clause (e.g., "date = '2024-01-01'")

    Returns:
        SQL query string (Doris dialect)

    Example:
        >>> from sumeh import doris as sumeh_doris
        >>>
        >>> sql = sumeh_doris.get_validation_sql(
        ...     rules=rules,
        ...     table_name="analytics.users",
        ...     global_filter="created_at >= '2024-01-01'"
        ... )
        >>> print(sql)
        >>> # Copy-paste into Doris MySQL client
    """
    sql_query, _ = compile_rules_to_sql(
        rules=rules, table_name=table_name, dialect="doris", global_filter=global_filter
    )
    return sql_query


def validate(
    table_name: str,
    rules: List[RuleDefinition],
    connection: Any,
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validates data using Apache Doris.

    Args:
        table_name: Fully qualified table name (database.table)
        rules: Validation rules
        connection: MySQL-compatible connection (pymysql or mysql.connector)
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.

    Returns:
        ValidationReport with .generated_sql for inspection

    Example:
        >>> import pymysql
        >>> from sumeh import doris as sumeh_doris
        >>>
        >>> conn = pymysql.connect(
        ...     host='doris-fe.example.com',
        ...     port=9030,
        ...     user='root',
        ...     password='',
        ...     database='analytics'
        ... )
        >>>
        >>> report = sumeh_doris.validate("analytics.users", rules, conn)
        >>> print(report.generated_sql)
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    try:
        # Get total rows
        try:
            cursor = connection.cursor()
            cursor.execute(count_query(table_name, "doris"))
            total_rows = cursor.fetchone()[0]
        except Exception as e:
            return ValidationReport(
                results=[],
                total_rows=0,
                execution_time_ms=(time.time() - start_time) * 1000,
                engine="doris",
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
                "doris",
                execute_row,
                total_rows,
                baseline_provider=baseline_provider,
            )

        return ValidationReport(
            results=merge_results(len(rules), executed, skipped),
            total_rows=total_rows,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="doris",
            generated_sql=generated_sql,
        )

    except Exception as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="doris",
            error_message=f"Doris Engine Error: {e}",
        )
