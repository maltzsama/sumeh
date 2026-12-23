"""
PySpark validation engine - Bifurcation Pattern.

Zero UDFs. Pure Column API. Scales to Petabytes.
"""

import time
from datetime import datetime, timezone
from functools import reduce
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, StringType

from sumeh.core.baseline import (
    BaselineProvider,
    apply_baseline,
    check_baseline_provider,
    mark_baseline,
)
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
from sumeh.engines.pyspark.dataframe import ValidatedSparkDataFrame
from sumeh.engines.pyspark.registry import (
    get_analyzer,
    get_constraint,
    row_fail_condition,
)


def validate(
    df: DataFrame,
    rules: List[RuleDefinition],
    baseline_provider: Optional[BaselineProvider] = None,
) -> ValidationReport:
    """
    Validate PySpark DataFrame using Bifurcation Pattern.

    Every rule metric that is an aggregate over the input, plus the total row
    count, is computed in ONE ``df.agg(...)`` job. The distinct counts of
    ``has_cardinality`` rules share one extra job, and uniqueness rules need a
    ``groupBy`` and run one extra job per distinct key set. See
    :func:`_evaluate`.

    Returns ValidationReport with ValidatedSparkDataFrame wrapper.

    Args:
        df: DataFrame to validate.
        rules: Validation rules.
        baseline_provider: Expected value of the table-level rules that have no
            ``value``: a previous ``ValidationReport`` (matched by rule id) or a
            function ``rule -> number | None``. Other types raise ``TypeError``.

    Example:
        >>> report = pyspark.validate(spark_df, rules)
        >>> good_df, bad_df = report.split()
        >>> good_df.write.parquet("clean/")
        >>> bad_df.write.parquet("quarantine/")
    """
    check_baseline_provider(baseline_provider)
    start_time = time.time()

    # Errors are always recomputed from the given rules
    if "_dq_errors" in df.columns:
        df = df.drop("_dq_errors")

    runnable, skipped = split_skipped(rules)
    row_rules, table_rules, order = partition_by_level(runnable)

    # Metrics never depend on ``_dq_errors``, so they are all computed on the
    # input DataFrame.
    table_rules, references = apply_baseline(table_rules, baseline_provider)
    row_results, table_results, total_rows = _evaluate(df, row_rules, table_rules)
    mark_baseline(table_results, references)

    results = [*row_results, *table_results]

    errors, failed = _build_errors_column(df, row_rules, row_results)
    df = df.withColumn("_dq_errors", errors)

    results = merge_results(len(rules), results, skipped, order)

    execution_time_ms = (time.time() - start_time) * 1000

    # Wrap in ValidatedSparkDataFrame
    validated_wrapper = ValidatedSparkDataFrame(df, failed)

    return ValidationReport(
        results=results,
        total_rows=total_rows,
        execution_time_ms=execution_time_ms,
        engine="pyspark",
        df_validated=validated_wrapper,
    )


class _Entry:
    """One runnable rule on its way to a ValidationResult."""

    __slots__ = ("rule", "level", "analyzer", "exprs", "key", "result")

    def __init__(self, rule: RuleDefinition, level: ValidationLevel):
        self.rule = rule
        self.level = level
        self.analyzer: Any = None
        self.exprs: Dict[str, Column] = {}
        self.key: Optional[tuple] = None  # uniqueness: key fields (groupBy job)
        self.result: Optional[ValidationResult] = None


def _error_result(
    rule: RuleDefinition, level: ValidationLevel, exc: Exception
) -> ValidationResult:
    prefix = "Not implemented" if isinstance(exc, KeyError) else "Error"
    return _status_result(rule, level, f"{prefix}: {str(exc)}")


def _status_result(
    rule: RuleDefinition, level: ValidationLevel, message: str
) -> ValidationResult:
    return ValidationResult(
        rule_id=rule.id or "",
        level=level,
        category=rule.category or "unknown",
        check_type=rule.check_type,
        field=field_label(rule.field),
        status=ValidationStatus.ERROR,
        message=message,
    )


def _plan(df: DataFrame, rule: RuleDefinition, target: str) -> _Entry:
    level = ValidationLevel.ROW if target == "ROW" else ValidationLevel.TABLE
    entry = _Entry(rule, level)

    skip_reason = rule.get_skip_reason(target, "pyspark")
    if skip_reason:
        entry.result = _status_result(rule, level, f"Not implemented: {skip_reason}")
        return entry

    # Building the expression is per-rule: a rule that cannot be built becomes
    # an ERROR result and does not affect the others.
    try:
        entry.analyzer = get_analyzer(rule.check_type)
        if getattr(entry.analyzer, "eager", False):
            # Metadata only (schema): no Spark job, evaluated right here
            _finish(entry, lambda: entry.analyzer.analyze(df, rule))
        elif getattr(entry.analyzer, "needs_group", False):
            entry.key = entry.analyzer.key_fields(df, rule)
        else:
            entry.exprs = entry.analyzer.aggregates(df, rule)
    except Exception as e:
        entry.result = _error_result(rule, level, e)
    return entry


def _finish(entry: _Entry, build_metric) -> None:
    """Turn a metric into the rule's ValidationResult (errors isolated)."""
    try:
        metric = build_metric()
        entry.result = get_constraint(entry.rule.check_type).check(metric, entry.rule)
    except Exception as e:
        entry.result = _error_result(entry.rule, entry.level, e)


def _aggregate_row(df: DataFrame, entries: List[_Entry]):
    """Run ONE df.agg for ``entries`` (+ total count); returns the single row."""
    columns = [F.count(F.lit(1)).alias("__sumeh_total")]
    for i, entry in enumerate(entries):
        for name, expr in entry.exprs.items():
            columns.append(expr.alias(f"__sumeh_{i}_{name}"))
    return df.agg(*columns).collect()[0]


def _run_batch(df: DataFrame, entries: List[_Entry]) -> Optional[int]:
    """
    Evaluate ``entries`` in one aggregation; returns the total row count.

    If it fails when it runs, each rule is evaluated on its own to find the
    culprit; only that rule becomes an ERROR. None if every rule failed.
    """
    total: Optional[int] = None
    try:
        row = _aggregate_row(df, entries)
        total = row["__sumeh_total"]
        for i, entry in enumerate(entries):
            values = {n: row[f"__sumeh_{i}_{n}"] for n in entry.exprs}
            _finish(
                entry,
                lambda e=entry, v=values: e.analyzer.metric_from(e.rule, v, total),
            )
    except Exception:
        # Isolate the failing rule(s): one job per rule, same expressions.
        for entry in entries:
            try:
                row = _aggregate_row(df, [entry])
            except Exception as e:
                entry.result = _error_result(entry.rule, entry.level, e)
                continue
            total = row["__sumeh_total"]
            values = {n: row[f"__sumeh_0_{n}"] for n in entry.exprs}
            _finish(
                entry,
                lambda e=entry, v=values, t=total: e.analyzer.metric_from(e.rule, v, t),
            )
    return total


def _run_aggregations(df: DataFrame, entries: List[_Entry]) -> int:
    """
    Run the aggregation jobs (one for the shared metrics, one for the distinct
    counts) and return the total row count.
    """
    agg_entries = [e for e in entries if e.result is None and e.key is None]

    shared = [e for e in agg_entries if not getattr(e.analyzer, "is_distinct", False)]
    distinct = [e for e in agg_entries if getattr(e.analyzer, "is_distinct", False)]

    total: Optional[int] = None
    for batch in (shared, distinct):
        if batch:
            batch_total = _run_batch(df, batch)
            total = batch_total if total is None else total

    if total is None:
        total = df.count()
    return total


def _run_group(df: DataFrame, fields: tuple, members: List[_Entry], total: int) -> None:
    """One groupBy job for the uniqueness rules that share the key ``fields``."""
    try:
        counts = members[0].analyzer.group_counts(df, fields)
    except Exception as e:
        for entry in members:
            entry.result = _error_result(entry.rule, entry.level, e)
        return
    for entry in members:
        _finish(
            entry,
            lambda e=entry, c=counts: e.analyzer.metric_from_group(e.rule, c, total),
        )


def _run_groups(df: DataFrame, entries: List[_Entry], total: int) -> None:
    """Evaluate the uniqueness rules, one job per distinct key set."""
    groups: Dict[tuple, List[_Entry]] = {}
    for entry in entries:
        if entry.result is None and entry.key is not None:
            groups.setdefault(entry.key, []).append(entry)
    for fields, members in groups.items():
        _run_group(df, fields, members, total)


def _evaluate(
    df: DataFrame,
    row_rules: List[RuleDefinition],
    table_rules: List[RuleDefinition],
):
    """
    Compute every rule's result with as few Spark jobs as possible.

    * One job: ``df.agg(...)`` with the total row count and the aggregate
      expression of every rule whose metric is an aggregate over the input
      (completeness, value predicates through ``fail_condition``, pattern, date,
      membership, comparison and min/max/sum/mean/std).
    * One extra job with the distinct counts of all ``has_cardinality`` rules:
      in the combined aggregation they would slow down every other rule.
    * One extra job per distinct key set for uniqueness rules
      (``is_unique``, ``are_unique``, ``is_primary_key``, ``is_composite_key``):
      they need a ``groupBy``, which cannot be part of the combined aggregation.
      Rules on the same key set share the job.

    A rule that fails when it runs becomes an ERROR without affecting the
    others (see :func:`_run_batch`).

    Returns ``(row_results, table_results, total_rows)``, results in rule order.
    """
    entries = [_plan(df, r, "ROW") for r in row_rules] + [
        _plan(df, r, "TABLE") for r in table_rules
    ]
    total = _run_aggregations(df, entries)
    _run_groups(df, entries, total)

    row_results = [e.result for e in entries[: len(row_rules)]]
    table_results = [e.result for e in entries[len(row_rules) :]]
    return row_results, table_results, total


_ERROR_FIELDS = (
    "rule_id",
    "check_type",
    "field",
    "category",
    "expected",
    "actual",
    "message",
    "timestamp",
)


def _error_schema() -> StructType:
    return StructType([StructField(name, StringType(), True) for name in _ERROR_FIELDS])


def _build_errors_column(
    df: DataFrame,
    rules: List[RuleDefinition],
    results: List[ValidationResult],
) -> Tuple[Column, Optional[Column]]:
    """
    Returns ``(errors, failed)``.

    ``errors`` is ``_dq_errors`` as an array of structs, one per FAIL rule the row
    violates.

    Each entry is ``when(fail_condition, struct)`` where ``fail_condition`` is
    the same Column that produced the rule's metric; NULL entries are removed
    with ``filter``. No row ids are collected or shipped to the plan.

    ``failed`` is the OR of the same conditions: TRUE exactly for the rows with
    a non-empty ``errors``, without building the array. None if no rule flags
    rows.
    """
    timestamp = datetime.now(timezone.utc).isoformat()
    entries = []
    conditions = []
    for rule, result in zip(rules, results, strict=True):
        if result.status != ValidationStatus.FAIL:
            continue
        fail = row_fail_condition(df, rule)
        if fail is None:
            continue
        values = (
            result.rule_id,
            result.check_type,
            field_label(result.field),
            result.category,
            result.expected_value,
            result.actual_value,
            result.message,
            timestamp,
        )
        error = F.struct(
            *[
                F.lit(None if v is None else str(v)).cast("string").alias(name)
                for name, v in zip(_ERROR_FIELDS, values, strict=True)
            ]
        )
        entries.append(F.when(fail, error))
        conditions.append(fail)

    if not entries:
        return F.array().cast(ArrayType(_error_schema())), None
    errors = F.filter(F.array(*entries), lambda e: e.isNotNull())
    return errors, reduce(lambda a, b: a | b, conditions)
