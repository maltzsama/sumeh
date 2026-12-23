"""
PyFlink Engine - Orchestration layer.

Coordinates UDF registration, SQL generation, and validation execution.
"""

from typing import List

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pyflink.dataframe import ValidatedFlinkTable
from sumeh.engines.pyflink.sql_generator import (
    build_validation_query,
    warn_unsupported,
)
from sumeh.engines.pyflink.udfs import get_all_udfs


def register_udfs(table_env):
    """
    Register Sumeh validation UDFs in PyFlink TableEnvironment.

    validate() calls it; call it yourself only to run generated SQL.

    Args:
        table_env: PyFlink StreamTableEnvironment

    Example:
        >>> from pyflink.table import StreamTableEnvironment
        >>> t_env = StreamTableEnvironment.create(...)
        >>> sumeh_pyflink.register_udfs(t_env)
    """
    try:
        import pyflink.table  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "PyFlink not installed. Run: pip install apache-flink"
        ) from err

    # Get all UDFs from udfs.py
    udfs = get_all_udfs()

    # Register each UDF, replacing the one left by a previous call
    for udf_name, udf_func in udfs.items():
        table_env.drop_temporary_function(udf_name)
        table_env.create_temporary_function(udf_name, udf_func)


def validate(table_env, rules: List[RuleDefinition], table_name: str):
    """
    Validate PyFlink Table with automatic UDF registration.

    Returns ValidatedFlinkTable wrapper with .split() method.
    User handles execution and sinks.

    Args:
        table_env: PyFlink StreamTableEnvironment
        rules: Validation rules
        table_name: Source table name

    Returns:
        ValidatedFlinkTable with .split() method. Rules that PyFlink cannot run
        are listed in its ``unsupported_rules`` as (rule, reason) and named in
        a ``UserWarning``.

    Example - Bifurcation:
        >>> result = sumeh_pyflink.validate(t_env, rules, "users")
        >>> good, bad = result.split()
        >>> good.execute_insert("clean_topic")
        >>> bad.execute_insert("dlq_topic")

    Example - Single sink:
        >>> result = sumeh_pyflink.validate(t_env, rules, "users")
        >>> result.execute_insert("output_with_errors")
    """
    # Register UDFs
    register_udfs(table_env)

    # Generate SQL
    sql, unsupported = build_validation_query(rules, table_name)
    warn_unsupported(unsupported)

    # Execute query and wrap
    table = table_env.sql_query(sql)
    return ValidatedFlinkTable(table, unsupported)
