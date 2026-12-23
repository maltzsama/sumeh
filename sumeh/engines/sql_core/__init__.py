"""
SQL Core Engine - SQL-based validation for databases.

Translates validation rules into optimized SQL queries using SQLGlot.
Supports multiple dialects: duckdb, postgres, spark, bigquery, etc.

Example:
    >>> from sumeh import sql_core
    >>> from sumeh.core.rules.rule_definition import RuleDefinition
    >>>
    >>> rules = [
    ...     RuleDefinition(field="email", check_type="is_complete"),
    ...     RuleDefinition(field="salary", check_type="has_mean", value=50000),
    ... ]
    >>>
    >>> sql, rule_ids = sql_core.compile_rules_to_sql(
    ...     rules=rules,
    ...     table_name="users",
    ...     dialect="duckdb",
    ...     global_filter="date = '2024-01-15'"
    ... )
    >>> print(sql)
    >>>
    >>> # Execute with your own DB client
    >>> result = conn.execute(sql).fetchone()
    >>> report = sql_core.validate_results(result, rule_ids, rules)
"""

from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.runner import run_with_isolation
from sumeh.engines.sql_core.validator import validate_results

__all__ = [
    "compile_rules_to_sql",
    "validate_results",
    "run_with_isolation",
]
