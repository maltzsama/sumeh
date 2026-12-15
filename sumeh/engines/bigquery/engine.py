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

from sumeh.core.engine_support import merge_results, split_skipped
from sumeh.core.models.validation import ValidationReport
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.runner import run_with_isolation


def _format_table_id(table_id: str) -> str:
    """
    Ensure table_id is properly formatted with backticks for BigQuery.

    Examples:
        "project.dataset.table" -> "`project.dataset.table`"
        "`project.dataset.table`" -> "`project.dataset.table`" (unchanged)
    """
    table_id = table_id.strip()
    if not table_id.startswith("`"):
        return f"`{table_id}`"
    return table_id


def validate(
    table_id: str,
    rules: List[RuleDefinition],
    client: Optional[Any] = None,
    project_id: Optional[str] = None,
    location: Optional[str] = None,
) -> ValidationReport:
    """
    Validates a BigQuery table.

    Args:
        table_id: Fully qualified table ID (e.g., "project.dataset.table")
        rules: List of validation rules
        client: Optional bigquery.Client instance (uses default creds if None)
        project_id: Optional project ID (if not providing client)
        location: Optional job location (e.g., "US", "EU")

    Returns:
        ValidationReport
    """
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
        table_ref = client.get_table(table_id)
        total_rows = table_ref.num_rows
    except Exception:
        # Fallback for views or when metadata is unavailable
        try:
            total_rows_job = client.query(f"SELECT COUNT(*) FROM `{table_id}`")
            total_rows = list(total_rows_job.result())[0][0]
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
                f"`{table_id}`",  # Enforce backticks for BQ safety
                "bigquery",
                execute_row,
                total_rows,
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
    formatted_table = _format_table_id(table_name)
    return compile_rules_to_sql(
        rules, formatted_table, dialect="bigquery", global_filter=global_filter
    )[0]
