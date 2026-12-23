"""
SQLCore Compiler.
Compiles rules into a single SELECT statement using SQLGlot AST.
Supports Global Filters and Per-Rule Filters (SQL FILTER / CASE WHEN).
"""

from typing import List, Tuple, Optional, cast

import sqlglot
import sqlglot.expressions as exp

from sumeh.engines.sql_core.dialects import adapt_for_dialect, apply_filter
from sumeh.engines.sql_core.identifiers import table_expr
from sumeh.engines.sql_core.registry import get_analyzer


def _rule_expression(analyzer, rule, index, dialect: str | None, flag_projections):
    """
    Aggregate expression of one rule, adapted to the dialect.

    A window-based rule (uniqueness) also appends to ``flag_projections`` the
    flag column that its aggregate reads.
    """
    if hasattr(analyzer, "row_fail_condition") and not hasattr(
        analyzer, "row_condition"
    ):
        # Window-based rule (uniqueness): flag column computed in a sub-select
        flag_alias = f"_dq_dup_{index}"
        flag_projections.append(
            adapt_for_dialect(analyzer.row_fail_condition(rule), dialect).as_(
                flag_alias
            )
        )
        return analyzer.analyze(rule, exp.column(flag_alias))

    if getattr(analyzer, "dialect_aware", False):
        expression_ast = analyzer.analyze(rule, dialect=dialect)
    else:
        expression_ast = analyzer.analyze(rule)
    return adapt_for_dialect(expression_ast, dialect)


def _build_query(
    table_name: str,
    dialect: str | None,
    global_filter: str | None,
    projections,
    count_projections,
    flag_projections,
):
    """SELECT of the projections over the table, or over the flag sub-select."""
    source = table_expr(table_name, dialect)
    where_ast = (
        sqlglot.parse_one(global_filter, read=dialect) if global_filter else None
    )
    if flag_projections:
        inner = exp.select("*", *flag_projections).from_(source.copy())
        if where_ast is not None:
            inner = inner.where(where_ast)
        return exp.select(*projections, *count_projections).from_(
            inner.subquery("_dq_src")
        )

    query_ast = exp.select(*projections, *count_projections).from_(source.copy())
    if where_ast is not None:
        query_ast = query_ast.where(where_ast)
    return query_ast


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
    count_projections = []
    flag_projections: list = []
    rule_ids: List[str] = []

    for rule in rules:
        analyzer = get_analyzer(rule.check_type)
        if not analyzer:
            # Log warning in production
            continue

        index = len(rule_ids)
        expression_ast = _rule_expression(
            analyzer, rule, index, dialect, flag_projections
        )

        if rule.filter:
            filter_condition = cast(
                exp.Expression, sqlglot.parse_one(rule.filter, read=dialect)
            )
            expression_ast = apply_filter(expression_ast, filter_condition, dialect)
            # Row count of the filtered population, used for fail counts
            count_projections.append(
                apply_filter(exp.Count(this=exp.Star()), filter_condition, dialect).as_(
                    f"rule_{index}_total"
                )
            )

        r_id = rule.id or f"{rule.check_type}:{rule.field}"
        rule_ids.append(r_id)

        safe_alias = f"rule_{index}"
        projections.append(expression_ast.as_(safe_alias))

    if not projections:
        return "", []

    query_ast = _build_query(
        table_name,
        dialect,
        global_filter,
        projections,
        count_projections,
        flag_projections,
    )
    sql = query_ast.sql(dialect=dialect, pretty=True)

    return sql, rule_ids
