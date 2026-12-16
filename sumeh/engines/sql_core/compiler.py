"""
SQLCore Compiler.
Compiles rules into a single SELECT statement using SQLGlot AST.
Supports Global Filters and Per-Rule Filters (SQL FILTER / CASE WHEN).
"""

from typing import List, Tuple, Optional, cast

import sqlglot
import sqlglot.expressions as exp

from sumeh.engines.sql_core.identifiers import table_expr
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
        if isinstance(node, exp.Count) and isinstance(node.this, exp.Star):
            # COUNT(*) FILTER becomes COUNT(IFF(cond, *, NULL)) on some
            # dialects, which is invalid; COUNT(1) is equivalent.
            node = exp.Count(this=exp.Literal.number(1))
        return exp.Filter(this=node, expression=exp.Where(this=condition.copy()))

    if isinstance(expression, exp.AggFunc):
        return wrap(cast(exp.Expression, expression))
    for node in list(expression.find_all(exp.AggFunc)):
        node.replace(wrap(cast(exp.Expression, node.copy())))
    return expression


def adapt_for_dialect(
    expression: exp.Expression, dialect: Optional[str]
) -> exp.Expression:
    """
    Make the generated SQL keep the same semantics on every dialect.

    ``has_pattern`` means *search* (``re.search``). ``REGEXP_LIKE``/``RLIKE``
    are implicitly anchored on Snowflake, so there it becomes
    ``REGEXP_INSTR(col, pattern) > 0``.
    """
    if dialect != "snowflake":
        return expression

    def rewrite(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.RegexpLike):
            instr = exp.RegexpInstr(
                this=node.this.copy(), expression=node.expression.copy()
            )
            return exp.GT(this=instr, expression=exp.Literal.number(0))
        return node

    return expression.transform(rewrite)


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
    flag_projections = []
    rule_ids: List[str] = []

    for rule in rules:
        analyzer = get_analyzer(rule.check_type)
        if not analyzer:
            # Log warning in production
            continue

        index = len(rule_ids)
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
            expression_ast = analyzer.analyze(rule, exp.column(flag_alias))
        else:
            expression_ast = adapt_for_dialect(analyzer.analyze(rule), dialect)

        if rule.filter:
            filter_condition = cast(
                exp.Expression, sqlglot.parse_one(rule.filter, read=dialect)
            )
            expression_ast = _apply_filter(expression_ast, filter_condition)
            # Row count of the filtered population, used for fail counts
            count_projections.append(
                _apply_filter(exp.Count(this=exp.Star()), filter_condition).as_(
                    f"rule_{index}_total"
                )
            )

        r_id = rule.id or f"{rule.check_type}:{rule.field}"
        rule_ids.append(r_id)

        safe_alias = f"rule_{index}"
        projections.append(expression_ast.as_(safe_alias))

    if not projections:
        return "", []

    source = table_expr(table_name, dialect)
    where_ast = (
        sqlglot.parse_one(global_filter, read=dialect) if global_filter else None
    )
    if flag_projections:
        inner = exp.select("*", *flag_projections).from_(source.copy())
        if where_ast is not None:
            inner = inner.where(where_ast)
        query_ast = exp.select(*projections, *count_projections).from_(
            inner.subquery("_dq_src")
        )
    else:
        query_ast = exp.select(*projections, *count_projections).from_(source.copy())
        if where_ast is not None:
            query_ast = query_ast.where(where_ast)

    sql = query_ast.sql(dialect=dialect, pretty=True)

    return sql, rule_ids
