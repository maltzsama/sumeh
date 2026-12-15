"""
PySpark validation engine - Bifurcation Pattern.

Zero UDFs. Pure Column API. Scales to Petabytes.
"""

import time
from datetime import datetime, timezone
from typing import List

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, StringType

from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationLevel,
    ValidationStatus,
)
from sumeh.core.engine_support import merge_results, partition_by_level, split_skipped
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pyspark.dataframe import ValidatedSparkDataFrame
from sumeh.engines.pyspark.registry import (
    get_analyzer,
    get_constraint,
    row_fail_condition,
)


def validate(
    df: DataFrame, rules: List[RuleDefinition], baseline_provider=None
) -> ValidationReport:
    """
    Validate PySpark DataFrame using Bifurcation Pattern.

    Returns ValidationReport with ValidatedSparkDataFrame wrapper.

    Example:
        >>> report = pyspark.validate(spark_df, rules)
        >>> good_df, bad_df = report.split()
        >>> good_df.write.parquet("clean/")
        >>> bad_df.write.parquet("quarantine/")
    """
    start_time = time.time()

    # Errors are always recomputed from the given rules
    if "_dq_errors" in df.columns:
        df = df.drop("_dq_errors")

    runnable, skipped = split_skipped(rules)
    row_rules, table_rules, order = partition_by_level(runnable)

    results = []

    # Row-level validations
    if row_rules:
        row_results = _validate_row_level(df, row_rules)
        results.extend(row_results)
        df = df.withColumn(
            "_dq_errors", _build_errors_column(df, row_rules, row_results)
        )
    else:
        df = df.withColumn("_dq_errors", F.array().cast(ArrayType(_error_schema())))

    # Table-level validations
    if table_rules:
        results.extend(_validate_table_level(df, table_rules, baseline_provider))

    results = merge_results(len(rules), results, skipped, order)

    execution_time_ms = (time.time() - start_time) * 1000

    # Wrap in ValidatedSparkDataFrame
    validated_wrapper = ValidatedSparkDataFrame(df)

    return ValidationReport(
        results=results,
        total_rows=df.count(),  # Triggers action
        execution_time_ms=execution_time_ms,
        engine="pyspark",
        df_validated=validated_wrapper,
    )


def _validate_row_level(
    df: DataFrame, rules: List[RuleDefinition]
) -> List[ValidationResult]:
    """Execute row-level validations using Column API."""
    results = []

    for rule in rules:
        skip_reason = rule.get_skip_reason("ROW", "pyspark")
        if skip_reason:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.ROW,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=str(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Skipped: {skip_reason}",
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
                    level=ValidationLevel.ROW,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=str(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Not implemented: {str(e)}",
                )
            )

        except Exception as e:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.ROW,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=str(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Error: {str(e)}",
                )
            )

    return results


def _validate_table_level(
    df: DataFrame, rules: List[RuleDefinition], baseline_provider
) -> List[ValidationResult]:
    """Execute table-level validations."""
    results = []

    for rule in rules:
        skip_reason = rule.get_skip_reason("TABLE", "pyspark")
        if skip_reason:
            results.append(
                ValidationResult(
                    rule_id=rule.id or "",
                    level=ValidationLevel.TABLE,
                    category=rule.category or "unknown",
                    check_type=rule.check_type,
                    field=str(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Skipped: {skip_reason}",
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
                    field=str(rule.field),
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
                    field=str(rule.field),
                    status=ValidationStatus.ERROR,
                    message=f"Error: {str(e)}",
                )
            )

    return results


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
) -> Column:
    """
    ``_dq_errors`` as an array of structs, one per FAIL rule the row violates.

    Each entry is ``when(fail_condition, struct)`` where ``fail_condition`` is
    the same Column that produced the rule's metric; NULL entries are removed
    with ``filter``. No row ids are collected or shipped to the plan.
    """
    timestamp = datetime.now(timezone.utc).isoformat()
    entries = []
    for rule, result in zip(rules, results, strict=True):
        if result.status != ValidationStatus.FAIL:
            continue
        fail = row_fail_condition(df, rule)
        if fail is None:
            continue
        values = (
            result.rule_id,
            result.check_type,
            result.field,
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

    if not entries:
        return F.array().cast(ArrayType(_error_schema()))
    return F.filter(F.array(*entries), lambda e: e.isNotNull())
