"""
Polars validation engine - Bifurcation Pattern (Optimized).

Uses Bulk Error Aggregation to avoid loop overhead and schema mismatches.
"""

import time
from typing import Dict, List, Optional

import numpy as np
import polars as pl

from sumeh.core.baseline import (
    BaselineProvider,
    apply_baseline,
    check_baseline_provider,
    mark_baseline,
)
from sumeh.core import clock
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationLevel,
    ValidationStatus,
)
from sumeh.core.engine_support import (
    field_label,
    merge_results,
    partition_by_level,
    split_skipped,
)
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.polars.dataframe import ValidatedPolarsDataFrame
from sumeh.engines.polars.registry import get_analyzer, get_constraint

# Centralized Schema Definition to avoid drift
ERROR_SCHEMA: dict[str, type[pl.DataType]] = {
    "rule_id": pl.Utf8,
    "check_type": pl.Utf8,
    "field": pl.Utf8,
    "category": pl.Utf8,
    "expected": pl.Utf8,
    "actual": pl.Utf8,
    "message": pl.Utf8,
    "timestamp": pl.Utf8,
}


def validate(
    df: pl.DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validate a Polars DataFrame.

    Args:
        df: DataFrame to validate.
        rules: Validation rules.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()
    timestamp = clock.utcnow().isoformat()

    # 1. Add a private temporary row index for the join (never a user column)
    row_idx = "__sumeh_row_idx__"
    while row_idx in df.columns:
        row_idx += "_"
    df = df.with_row_index(row_idx)

    runnable, skipped = split_skipped(rules)
    row_rules, table_rules, order = partition_by_level(runnable)

    results = []

    # 2. Execute Validations
    row_results = []
    if row_rules:
        row_results = _validate_row_level(df, row_rules)
        results.extend(row_results)

    # 3. Vectorized error collection. One template row per failing rule and
    # one (row id, rule position) pair per violation, all built with numpy;
    # the template is expanded by a single gather, so no Python dict is
    # created per violating row.
    fields = [pl.Field(k, v) for k, v in ERROR_SCHEMA.items()]
    error_list_dtype = pl.List(pl.Struct(fields))

    templates: List[Dict[str, str]] = []
    id_chunks: List[np.ndarray] = []
    pos_chunks: List[np.ndarray] = []
    for result in row_results:
        if result.status == ValidationStatus.FAIL and result.violating_row_ids:
            ids = np.asarray(result.violating_row_ids, dtype=np.int64)
            ids = ids[ids >= 0].astype(np.uint32)
            id_chunks.append(ids)
            pos_chunks.append(np.full(len(ids), len(templates), dtype=np.uint32))
            templates.append(
                {
                    "rule_id": str(result.rule_id),
                    "check_type": str(result.check_type),
                    "field": field_label(result.field),
                    "category": str(result.category),
                    "expected": str(result.expected_value),
                    "actual": str(result.actual_value),
                    "message": str(result.message),
                    "timestamp": timestamp,
                }
            )

    # 4. Join Errors back to DataFrame
    if templates:
        template_col = pl.DataFrame(templates, schema=ERROR_SCHEMA).to_struct(
            "_dq_errors"
        )
        errors_df = pl.DataFrame(
            {
                row_idx: np.concatenate(id_chunks),
                "__pos__": np.concatenate(pos_chunks),
            }
        )
        errors_df = errors_df.with_columns(
            template_col.gather(errors_df["__pos__"]).alias("_dq_errors")
        )

        # Order within a row follows rule order: violations were appended
        # rule by rule and group_by(maintain_order=True) keeps that order.
        errors_agg = errors_df.group_by(row_idx, maintain_order=True).agg(
            pl.col("_dq_errors")
        )

        df = df.join(errors_agg, on=row_idx, how="left")

        # Rows without violations get an empty list
        df = df.with_columns(
            pl.col("_dq_errors").fill_null(pl.lit([], dtype=error_list_dtype))
        )
    else:
        # No errors found at all, create empty column with correct type
        df = df.with_columns(pl.lit([], dtype=error_list_dtype).alias("_dq_errors"))

    # Table validations
    if table_rules:
        results.extend(_validate_table_level(df, table_rules, baseline_provider))

    results = merge_results(len(rules), results, skipped, order)

    # Clean up
    df = df.drop(row_idx)

    execution_time_ms = (time.time() - start_time) * 1000

    return ValidationReport(
        results=results,
        total_rows=len(df) if hasattr(df, "__len__") else 0,
        execution_time_ms=execution_time_ms,
        engine="polars",
        df_validated=ValidatedPolarsDataFrame(df),
    )


def _validate_row_level(
    df: pl.DataFrame, rules: List[RuleDefinition]
) -> List[ValidationResult]:
    results = []
    for rule in rules:
        try:
            analyzer_class = get_analyzer(rule.check_type)
            metric = analyzer_class.analyze(df, rule)
            constraint_class = get_constraint(rule.check_type)
            result = constraint_class.check(metric, rule)
            results.append(result)
        except Exception as e:
            # Error handling simples
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.ROW,
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=str(e),
                )
            )
    return results


def _validate_table_level(
    df: pl.DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider],
) -> List[ValidationResult]:
    """Execute table-level validations."""
    results = []
    rules, references = apply_baseline(rules, baseline_provider)

    for rule in rules:
        skip_reason = rule.get_skip_reason("TABLE", "polars")
        if skip_reason:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.TABLE,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Not implemented: {skip_reason}",
                )
            )
            continue

        try:
            analyzer_class = get_analyzer(rule.check_type)
            metric = analyzer_class.analyze(df, rule)

            constraint_class = get_constraint(rule.check_type)
            result = constraint_class.check(metric, rule)

            results.append(result)

        except KeyError as e:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.TABLE,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Not implemented: {str(e)}",
                )
            )

        except Exception as e:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.TABLE,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=field_label(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Error: {str(e)}",
                )
            )

    mark_baseline(results, references)
    return results
