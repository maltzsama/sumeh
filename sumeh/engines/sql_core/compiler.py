"""
SQLCore Compiler.
Compiles rules into a single SELECT statement using SQLGlot AST.
Supports Global Filters and Per-Rule Filters (SQL FILTER / CASE WHEN).
"""

from typing import List, Tuple, Optional

import sqlglot
import sqlglot.expressions as exp

from sumeh.engines.sql_core.registry import get_analyzer


def _apply_filter(
    expression: exp.Expression, condition: exp.Expression
) -> exp.Expression:
    """
    Restrict every aggregate in ``expression`` to rows matching ``condition``
    (``AGG(...) FILTER (WHERE condition)``). Ratios such as
    ``COUNT(x) / COUNT(*)`` get the filter on each aggregate; sqlglot rewrites
    FILTER to CASE WHEN for dialects without native support.
    """

    def wrap(node: exp.Expression) -> exp.Expression:
        return exp.Filter(this=node, expression=exp.Where(this=condition.copy()))

    if isinstance(expression, exp.AggFunc):
        return wrap(expression)
    for node in list(expression.find_all(exp.AggFunc)):
        node.replace(wrap(node.copy()))
    return expression


def compile_rules_to_sql(
    rules: List,
    table_name: str,
    dialect: Optional[str] = None,
    global_filter: Optional[str] = None,
) -> Tuple[str, List[str]]:
    """
    Compiles rules into a single optimized SQL query.

    Args:
        rules: List of RuleDef objects
        table_name: Target table name
        dialect: Target SQL dialect (duckdb, spark, postgres, bigquery)
        global_filter: Optional SQL WHERE clause (e.g., "date = '2024-01-01'")

    Returns:
        (sql_string, list_of_rule_ids_in_order)
    """
    projections = []
    rule_ids = []

    for rule in rules:
        analyzer = get_analyzer(rule.check_type)
        if not analyzer:
            # Log warning in production
            continue

        expression_ast = analyzer.analyze(rule)

        if rule.filter:
            filter_condition = sqlglot.parse_one(rule.filter, read=dialect)
            expression_ast = _apply_filter(expression_ast, filter_condition)

        r_id = rule.id or f"{rule.check_type}:{rule.field}"
        rule_ids.append(r_id)

        safe_alias = f"rule_{len(rule_ids) - 1}"
        projections.append(expression_ast.as_(safe_alias))

    if not projections:
        return "", []

    clean_table = table_name.strip("`'\"")
    query_ast = exp.select(*projections).from_(clean_table)

    if global_filter:
        where_ast = sqlglot.parse_one(global_filter, read=dialect)
        query_ast = query_ast.where(where_ast)

    sql = query_ast.sql(dialect=dialect, pretty=True)

    return sql, rule_ids
