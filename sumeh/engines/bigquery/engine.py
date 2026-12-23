"""
BigQuery Engine.
Connects to Google Cloud BigQuery and executes optimized validation queries.
"""

import time
from typing import List, Optional, Any

try:
    from google.cloud import bigquery
except ImportError:
    bigquery = None  # type: ignore[assignment]  # optional dependency

from sumeh.core.baseline import BaselineProvider, check_baseline_provider
from sumeh.core.engine_support import merge_results, split_skipped
from sumeh.core.models.validation import ValidationReport
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.identifiers import count_query
from sumeh.engines.sql_core.runner import run_with_isolation


def validate(
    table_id: str,
    rules: List[RuleDefinition],
    client: Optional[Any] = None,
    project_id: Optional[str] = None,
    location: Optional[str] = None,
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validates a BigQuery table.

    Args:
        table_id: Fully qualified table ID (e.g., "project.dataset.table")
        rules: List of validation rules
        client: Optional bigquery.Client instance (uses default creds if None)
        project_id: Optional project ID (if not providing client)
        location: Optional job location (e.g., "US", "EU")
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.

    Returns:
        ValidationReport
    """
    check_baseline_provider(baseline_provider)

    if bigquery is None:
        raise ImportError(
            "google-cloud-bigquery not installed. Run: pip install google-cloud-bigquery"
        )

    start_time = time.time()

    # 1. SETUP CLIENT
    if client is None:
        client = bigquery.Client(project=project_id, location=location)

    # 2. Rules with execute=False are never compiled or executed
    runnable, skipped = split_skipped(rules, supports_filter=True)

    # 3. GET TOTAL ROWS (fast metadata check)
    try:
        count_sql = count_query(table_id, "bigquery")
    except ValueError as e:
        return ValidationReport(
            results=[],
            total_rows=0,
            execution_time_ms=(time.time() - start_time) * 1000,
            engine="bigquery",
            error_message=f"Table access error: {e}",
        )
    try:
        table_ref = client.get_table(table_id)
        total_rows = table_ref.num_rows
    except Exception:
        total_rows = None

    # Views can return a table object without a row count.
    if total_rows is None:
        try:
            total_rows_job = client.query(count_sql)
            first_row = next(iter(total_rows_job.result()), None)
            if first_row is None:
                raise ValueError("the row count query returned no rows")
            total_rows = first_row[0]
        except Exception as e:
            return ValidationReport(
                results=[],
                total_rows=0,
                execution_time_ms=(time.time() - start_time) * 1000,
                engine="bigquery",
                error_message=f"Table access error: {e}",
            )

    # 4. EXECUTE VALIDATION (single pass, per-rule fallback if it fails)
    def execute_row(sql: str):
        rows = list(client.query(sql).result())
        if not rows:
            return None
        return tuple(rows[0].values())

    executed: list = []
    generated_sql = ""
    if runnable:
        try:
            executed, generated_sql = run_with_isolation(
                runnable,
                table_id,
                "bigquery",
                execute_row,
                total_rows,
                baseline_provider=baseline_provider,
            )
        except Exception as e:
            return ValidationReport(
                results=[],
                total_rows=total_rows,
                execution_time_ms=(time.time() - start_time) * 1000,
                engine="bigquery",
                error_message=f"Execution Error: {str(e)}",
            )

    return ValidationReport(
        results=merge_results(len(rules), executed, skipped),
        total_rows=total_rows,
        execution_time_ms=(time.time() - start_time) * 1000,
        engine="bigquery",
        generated_sql=generated_sql,
    )


def get_validation_sql(rules, table_name, global_filter=None):
    """
    Generate a validation SQL query for BigQuery based on the provided rules.
    Args:
        rules: A list or collection of validation rules to be compiled into SQL.
        table_name: The name of the table to validate.
        global_filter (str, optional): A global filter condition to apply to the validation query. Defaults to None.
    Returns:
        str: A SQL query string compiled from the rules in BigQuery dialect.
    Raises:
        ValueError: If rules is empty or table_name is invalid.
    Example:
        >>> rules = [{"column": "age", "check": "NOT NULL"}]
        >>> sql = get_validation_sql(rules, "my_dataset.my_table")
        >>> print(sql)
    """
    return compile_rules_to_sql(
        rules, table_name, dialect="bigquery", global_filter=global_filter
    )[0]
