"""
Sumeh - Unified Data Quality Framework

What it offers:
  - Namespace-first API
  - Analyzer/Constraint architecture
  - ValidationReport with .df property
  - Bifurcation Pattern (good/bad row split)
  - 13 engines: Batch + Streaming + SQL, plus the generic sql_core compiler

Quick Start:
    from sumeh import pandas
    from sumeh.core.rules.rule_definition import RuleDefinition

    rules = [RuleDefinition(field="email", check_type="is_complete")]
    report = pandas.validate(df, rules)

    # View report
    print(f"Pass rate: {report.pass_rate:.2%}")

    # Get validated DataFrame (with _dq_errors column)
    validated_df = report.df

    # Or split good/bad
    good_df, bad_df = report.split()

Engines:
    Batch DataFrames:
        - pandas: Fast local processing
        - polars: Rust-powered performance
        - pyspark: Distributed Spark processing
        - dask: Out-of-core parallel computing

    Streaming & ML:
        - ray: ML/AI pipelines with GPU support
        - pyflink: Stream processing with Apache Flink

    SQL Engines:
        - duckdb: Embedded analytics
        - bigquery: Google Cloud
        - snowflake: Cloud data warehouse
        - redshift: AWS data warehouse
        - athena: AWS serverless query
        - trino: Distributed SQL
        - doris: Apache Doris
        - sql_core: Generic SQL generation (the shared compiler, not an engine)

Coverage:
    - 54 validation rules
    - 13 engines
    - GPU acceleration (Ray Data)
    - Cross-dialect SQL generation
"""

__author__ = "Demetrius Albuquerque"
__email__ = "demetrius.albuquerque@yahoo.com.br"
__version__ = "3.4.0"

from sumeh.core.models.metrics import MetricResult

# ============================================================================
# Core Models
# ============================================================================
from sumeh.core.models.validation import (
    ValidationResult,
    ValidationReport,
    ValidationStatus,
    ValidationLevel,
)
from sumeh.generators import SQLGenerator

# ============================================================================
# Engines (explicit imports with fallback)
# ============================================================================
# Batch DataFrames
try:
    from sumeh.engines import pandas
except ImportError:
    pandas = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import polars
except ImportError:
    polars = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import pyspark
except ImportError:
    pyspark = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import dask
except ImportError:
    dask = None  # type: ignore[assignment]  # optional engine

# Streaming & ML
try:
    from sumeh.engines import ray
except ImportError:
    ray = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import pyflink
except ImportError:
    pyflink = None  # type: ignore[assignment]  # optional engine

# SQL Engines
try:
    from sumeh.engines import duckdb
except ImportError:
    duckdb = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import bigquery
except ImportError:
    bigquery = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import snowflake
except ImportError:
    snowflake = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import redshift
except ImportError:
    redshift = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import athena
except ImportError:
    athena = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import trino
except ImportError:
    trino = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import doris
except ImportError:
    doris = None  # type: ignore[assignment]  # optional engine

try:
    from sumeh.engines import sql_core
except ImportError:
    sql_core = None  # type: ignore[assignment]  # optional engine

# List of available engines (for warning)
_available_engines = [
    name
    for name, engine in locals().items()
    if engine is not None
    and name
    in [
        "pandas",
        "polars",
        "pyspark",
        "dask",
        "ray",
        "pyflink",
        "duckdb",
        "bigquery",
        "snowflake",
        "redshift",
        "athena",
        "trino",
        "doris",
        "sql_core",
    ]
]

# Warn if no engines available
if not _available_engines:
    import warnings

    warnings.warn(
        "No validation engines available! "
        "Install at least one engine:\n"
        "  pip install sumeh[pandas]   # For pandas\n"
        "  pip install sumeh[pyspark]  # For PySpark\n"
        "  pip install sumeh[all]      # For all engines",
        stacklevel=2,
    )

# ============================================================================
# Public API
# ============================================================================
__all__ = [
    # Meta
    "__version__",
    "__author__",
    "__email__",
    # Core Models
    "ValidationResult",
    "ValidationReport",
    "MetricResult",
    "ValidationStatus",
    "ValidationLevel",
    # Utilities
    "SQLGenerator",
    # Engines (explicit list for auto-complete)
    "pandas",
    "polars",
    "pyspark",
    "dask",
    "ray",
    "pyflink",
    "duckdb",
    "bigquery",
    "snowflake",
    "redshift",
    "athena",
    "trino",
    "doris",
    "sql_core",
]
