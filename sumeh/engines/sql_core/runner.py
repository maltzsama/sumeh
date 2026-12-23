"""
SQLCore Runner.

Executes compiled rules with failure isolation: the fast path is a single
SELECT for every rule; if that query fails, each rule is retried as its own
query so that only the rules that actually break become ERROR results.
"""

from typing import Any, Callable, List, Optional, Sequence, Tuple, cast

from sumeh.core.baseline import BaselineProvider, apply_baseline, mark_baseline
from sumeh.core.engine_support import build_error_result
from sumeh.core.models.validation import ValidationResult
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.sql_core.compiler import compile_rules_to_sql
from sumeh.engines.sql_core.registry import get_analyzer
from sumeh.engines.sql_core.validator import validate_results

ExecuteRow = Callable[[str], Optional[Sequence[Any]]]


def _run_batch(
    rules: List[RuleDefinition],
    table: str,
    dialect: str,
    execute_row: ExecuteRow,
    total_rows: int,
    global_filter: Optional[str],
) -> Tuple[List[ValidationResult], str]:
    sql, rule_ids = compile_rules_to_sql(
        rules, table, dialect=dialect, global_filter=global_filter
    )
    row = execute_row(sql)
    if row is None:
        raise ValueError("Validation query returned no results.")
    return validate_results(tuple(row), rule_ids, rules, total_rows=total_rows), sql


def _run_each(
    rules: List[RuleDefinition],
    table: str,
    dialect: str,
    execute_row: ExecuteRow,
    total_rows: int,
    global_filter: str | None,
) -> List[ValidationResult]:
    """One query per rule; a rule whose query fails becomes an ERROR result."""
    results: List[ValidationResult] = []
    for rule in rules:
        try:
            single, _ = _run_batch(
                [rule], table, dialect, execute_row, total_rows, global_filter
            )
            results.append(single[0])
        except Exception as e:
            results.append(build_error_result(rule, f"Error: {e}"))
    return results


def _run_isolated(
    rules: List[RuleDefinition],
    table: str,
    dialect: str,
    execute_row: ExecuteRow,
    total_rows: int,
    global_filter: str | None,
) -> Tuple[List[ValidationResult], str]:
    """
    One query for all the rules, or one per rule if that query fails.

    The SQL returned is the combined query, or "" if it failed.
    """
    try:
        return _run_batch(rules, table, dialect, execute_row, total_rows, global_filter)
    except Exception:
        # Fallback: one query per rule so a single bad rule cannot sink the run
        results = _run_each(
            rules, table, dialect, execute_row, total_rows, global_filter
        )
        return results, ""


def run_with_isolation(
    rules: List[RuleDefinition],
    table: str,
    dialect: str,
    execute_row: ExecuteRow,
    total_rows: int = 0,
    global_filter: Optional[str] = None,
    baseline_provider: Optional[BaselineProvider] = None,
) -> Tuple[List[ValidationResult], str]:
    """
    Run ``rules`` against ``table`` and return one result per rule, in order.

    Args:
        rules: Rules to execute (callers filter ``execute=False`` beforehand).
        table: Table reference, already quoted for the dialect if needed.
        dialect: SQLGlot dialect name.
        execute_row: Runs a SQL string and returns its single result row.
            It must raise on failure.
        total_rows: Row count of the table (used to derive failure counts).
        global_filter: Optional WHERE clause applied to every rule.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``; consulted once per rule that has a SQL analyzer.

    Returns:
        ``(results, generated_sql)``. ``generated_sql`` is the single combined
        query. Rules whose own query fails (or that have no SQL analyzer)
        become ERROR results carrying the error message.
    """
    results: List[Optional[ValidationResult]] = [None] * len(rules)
    compilable: List[Tuple[int, RuleDefinition]] = []
    for i, rule in enumerate(rules):
        if get_analyzer(rule.check_type):
            compilable.append((i, rule))
        else:
            results[i] = build_error_result(
                rule, f"Not implemented: no SQL analyzer for '{rule.check_type}'"
            )

    generated_sql = ""
    if compilable:
        batch_rules, references = apply_baseline(
            [r for _, r in compilable], baseline_provider
        )
        batch_results, generated_sql = _run_isolated(
            batch_rules, table, dialect, execute_row, total_rows, global_filter
        )
        for (i, _), res in zip(compilable, batch_results, strict=True):
            results[i] = res
        mark_baseline(
            [cast(ValidationResult, results[i]) for i, _ in compilable], references
        )

    return [r for r in results if r is not None], generated_sql
