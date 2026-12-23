import uuid
from dataclasses import dataclass, field as dataclass_field
from datetime import datetime
from enum import Enum
from typing import Optional, Any, List, Union

from sumeh.core import clock


class ValidationLevel(Enum):
    """Validation level: ROW or TABLE."""

    ROW = "ROW"
    TABLE = "TABLE"


class ValidationStatus(Enum):
    """Validation status: PASS, FAIL, ERROR, or SKIPPED.

    SKIPPED means the rule was deliberately not executed (``execute=False``).
    It is excluded from pass-rate computation. A rule that could not run
    (unsupported check type, engine failure) is ERROR, never SKIPPED.
    """

    PASS = "PASS"
    FAIL = "FAIL"
    ERROR = "ERROR"
    SKIPPED = "SKIPPED"


@dataclass
class ValidationResult:
    """
    Output of a Constraint - compares metric to rule expectation.

    A Constraint takes a MetricResult + RuleDefinition and decides PASS/FAIL:
      - is_complete: checks if completeness_rate >= threshold
      - has_mean: checks if mean >= expected_value

    This is the atomic unit of validation output.
    One ValidationResult per rule executed.

    Example:
        >>> constraint = CompletenessConstraint()
        >>> result = constraint.check(metric, rule)
        >>> print(result.status)  # ValidationStatus.FAIL
        >>> print(result.message)  # "50 null values found"
    """

    id: str = dataclass_field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime = dataclass_field(default_factory=clock.utcnow)

    # Rule identification
    rule_id: str = ""
    level: ValidationLevel = ValidationLevel.ROW
    category: str = "unknown"
    check_type: str = ""
    field: Union[str, List[str]] = ""

    # Validation result
    status: ValidationStatus = ValidationStatus.ERROR
    pass_rate: Optional[float] = None  # For row-level: % of rows that passed

    # Expected vs Actual
    expected_value: Any = None  # What the rule expected (threshold, value, etc)
    actual_value: Any = None  # What was actually measured

    # Details
    violating_row_ids: List[int] = dataclass_field(
        default_factory=list
    )  # Row indices that failed
    message: Optional[str] = None  # Human-readable explanation
    metadata: dict = dataclass_field(default_factory=dict)  # Extra context

    def __repr__(self):
        return (
            f"ValidationResult({self.check_type} on {self.field}: {self.status.value})"
        )


@dataclass
class ValidationReport:
    """
    Collection of ValidationResults for a single validation run.

    This is what engines return from validate().
    Replaces the old (df_errors, violations, table_summary) tuple nightmare.

    **Bifurcation Pattern:**
    - df_validated: IValidatedDataFrame wrapper (engine-specific)
    - results: Aggregated statistics per rule
    - Use .split() to separate good vs bad data (delegates to wrapper)
    - Use .summary() to get a lightweight JSON-friendly dict

    Example:
        >>> from sumeh import pandas
        >>> from sumeh.config.csv import load_rules_csv
        >>> rules = load_rules_csv("rules.csv")
        >>> report = pandas.validate(df, rules)
        >>>
        >>> # Split for storage (delegates to engine wrapper)
        >>> good_df, bad_df = report.split()
        >>> good_df.to_parquet("clean/users.parquet")
        >>> bad_df.to_parquet("quarantine/users.parquet")
        >>>
        >>> # Lightweight metadata, without the data itself
        >>> payload = report.summary()
    """

    results: List[ValidationResult]
    total_rows: int
    execution_time_ms: float
    engine: str
    error_message: Optional[str] = None

    timestamp: datetime = dataclass_field(default_factory=clock.utcnow)
    df_validated: Any = None

    generated_sql: Optional[str] = None

    @property
    def passed(self) -> List[ValidationResult]:
        """Get all passed validations."""
        return [r for r in self.results if r.status == ValidationStatus.PASS]

    @property
    def failed(self) -> List[ValidationResult]:
        """Get all failed validations."""
        return [r for r in self.results if r.status == ValidationStatus.FAIL]

    @property
    def errors(self) -> List[ValidationResult]:
        """Get all errored validations (execution failures)."""
        return [r for r in self.results if r.status == ValidationStatus.ERROR]

    @property
    def skipped(self) -> List[ValidationResult]:
        """Get all skipped validations (rules with ``execute=False``)."""
        return [r for r in self.results if r.status == ValidationStatus.SKIPPED]

    @property
    def pass_rate(self) -> float:
        """
        Overall pass rate across executed validations.

        SKIPPED results are excluded from numerator and denominator. When no
        rule was executed the rate is 1.0, unless the whole run crashed
        (``error_message`` is set), in which case it is 0.0.
        """
        executed = [r for r in self.results if r.status != ValidationStatus.SKIPPED]
        if not executed:
            return 0.0 if self.error_message else 1.0
        return len(self.passed) / len(executed)

    @property
    def ok(self) -> bool:
        """True iff the run did not crash and has no FAIL or ERROR results."""
        return self.error_message is None and not self.failed and not self.errors

    @property
    def df(self):
        """
        Get validated DataFrame with _dq_errors column.

        Shortcut for get_validated_df().
        Returns the DataFrame with all original columns plus _dq_errors.

        Returns:
            DataFrame with _dq_errors column (engine-specific type)
                None if there is no DataFrame output (e.g. Dask, Ray,
                warehouse engines, or DuckDB without bifurcate=True)

        Example:
            >>> report = validate(df, rules)
            >>> validated_df = report.df
            >>>
            >>> # DataFrame has _dq_errors column:
            >>> # | id | name  | age | _dq_errors                    |
            >>> # |----|-------|-----|-------------------------------|
            >>> # | 1  | John  | 25  | []                            |
            >>> # | 2  | Jane  | -5  | [{"rule": "is_positive"...}]  |
            >>>
            >>> # Filter to see only errors (PySpark)
            >>> errors = validated_df.filter("size(_dq_errors) > 0")
        """
        return self.get_validated_df()

    def get_validated_df(self):
        """
        Get the validated DataFrame with _dq_errors column.

        Returns DataFrame with all original columns plus _dq_errors column.
        Use .split() if you want to separate good/bad rows instead.

        Returns:
            DataFrame with _dq_errors column (engine-specific type)
                None if there is no DataFrame output (e.g. Dask, Ray,
                warehouse engines, or DuckDB without bifurcate=True)

        Example:
            >>> # Option 1: Get DataFrame with errors (no split)
            >>> report = validate(df, rules)
            >>> validated_df = report.get_validated_df()
            >>> validated_df.write.parquet("output_with_errors/")
            >>>
            >>> # Option 2: Split good/bad
            >>> good_df, bad_df = report.split()
            >>> good_df.write.parquet("clean/")
            >>> bad_df.write.parquet("quarantine/")
        """
        if self.df_validated is None:
            return None

        # Delegate to engine-specific wrapper's to_native()
        if hasattr(self.df_validated, "to_native"):
            return self.df_validated.to_native()

        # Fallback: return wrapper directly
        return self.df_validated

    def split(self):
        """
        Split validated DataFrame into good and bad data.

        Delegates to the engine-specific wrapper's split_by_errors() method.
        Each engine (pandas, pyspark, polars) implements this differently.

        Returns:
            (good_df, bad_df) tuple where types depend on the engine

        Raises:
            ValueError: If df_validated is None
            AttributeError: If wrapper doesn't implement split_by_errors()
        """
        if self.df_validated is None:
            raise ValueError("No validated DataFrame available")

        # Delegate to engine-specific wrapper
        if not hasattr(self.df_validated, "split_by_errors"):
            raise AttributeError(
                f"DataFrame wrapper doesn't implement split_by_errors(). "
                f"Got type: {type(self.df_validated)}"
            )

        return self.df_validated.split_by_errors()

    def summary(self, max_sample_ids: int = 100) -> dict:
        """
        Get a lightweight summary (no row data).

        Returns JSON with aggregated statistics + sample IDs.
        Typically ~10KB, suitable for HTTP POST.

        Args:
            max_sample_ids: Maximum IDs to include per rule (default: 100)

        Returns:
            dict: Lightweight summary
        """
        return {
            "timestamp": self.timestamp.isoformat(),
            "engine": self.engine,
            "total_rows": self.total_rows,
            "execution_time_ms": self.execution_time_ms,
            "total_validations": len(self.results),
            "passed": len(self.passed),
            "failed": len(self.failed),
            "errors": len(self.errors),
            "skipped": len(self.skipped),
            "pass_rate": self.pass_rate,
            "ok": self.ok,
            "error_message": self.error_message,
            "validations": [
                {
                    "rule_id": r.rule_id,
                    "check_type": r.check_type,
                    "field": r.field,
                    "category": r.category,
                    "level": r.level.value,
                    "status": r.status.value,
                    "pass_rate": r.pass_rate,
                    "expected": r.expected_value,
                    "actual": r.actual_value,
                    "message": r.message,
                    "fail_count": len(r.violating_row_ids),
                    "sample_violating_ids": r.violating_row_ids[:max_sample_ids],
                }
                for r in self.results
            ],
        }

    def get_good_df(self):
        """Shortcut for split()[0]"""
        return self.split()[0]

    def get_bad_df(self):
        """Shortcut for split()[1]"""
        return self.split()[1]

    def __repr__(self):
        error = f", error={self.error_message!r}" if self.error_message else ""
        return (
            f"ValidationReport("
            f"{len(self.results)} rules, "
            f"{len(self.failed)} failed, "
            f"{len(self.errors)} errors, "
            f"{len(self.skipped)} skipped, "
            f"pass_rate={self.pass_rate:.2%}{error})"
        )

    def __len__(self):
        """Number of validation results."""
        return len(self.results)

    def __iter__(self):
        """Iterate over validation results."""
        return iter(self.results)

    def __getitem__(self, index):
        """Get validation result by index."""
        return self.results[index]
