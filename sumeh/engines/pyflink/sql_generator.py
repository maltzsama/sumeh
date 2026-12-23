"""
SQL generator for PyFlink validations.

Generates Flink SQL with UDF calls based on validation rules.
"""

import math
import re
import warnings
from datetime import date, datetime
from decimal import Decimal
from typing import Any, List, Tuple

import pandas as pd

from sumeh.core.engine_support import field_label
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.utils import parse_literal_collection
from sumeh.engines.pyflink.registry import is_supported
from sumeh.engines.sql_core.identifiers import table_sql

UnsupportedRules = List[Tuple[RuleDefinition, str]]

# ARRAY[] has no element type, which Flink rejects
_NO_ERRORS = "ARRAY_REMOVE(ARRAY[CAST(NULL AS STRING)], CAST(NULL AS STRING))"

_NUMBER = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?")


def quote_identifier(name: str) -> str:
    """Quote ``name`` as one Flink identifier."""
    return "`" + name.replace("`", "``") + "`"


def _is_missing(value: Any) -> bool:
    """Whether ``value`` is None, NaN, NaT or NA; a collection never is."""
    return pd.api.types.is_scalar(value) and bool(pd.isna(value))


def _string(text: str) -> str:
    # Flink string literals have no backslash escapes: only the quote is doubled
    return "'" + text.replace("'", "''") + "'"


def _number(value: Any) -> str:
    """Numeric (or date) literal for a comparison bound."""
    if isinstance(value, str):
        if _NUMBER.fullmatch(value.strip()):
            return value.strip()
    elif isinstance(value, date):
        return _literal(value)
    elif value is not None and not isinstance(value, (list, tuple, set, dict)):
        text = str(value)
        if text in ("True", "False") or _NUMBER.fullmatch(text):
            return text
    raise ValueError(f"invalid value {value!r}: expected a number")


def _literal(value: Any) -> str:
    """SQL literal for the expected value of ``is_equal``."""
    if isinstance(value, str):
        return _string(value)
    if not _is_missing(value):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
        elif isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
        elif isinstance(value, Decimal):
            if value.is_finite():
                return str(value)
        elif not isinstance(value, (list, tuple, set, dict)):
            return _number(value)
    raise ValueError(f"invalid value {value!r}")


def _date_string(value: Any) -> str:
    """Bound of a date rule, as the ``YYYY-MM-DD`` text the UDFs parse."""
    if isinstance(value, datetime) and not _is_missing(value):
        value = value.date()
    return _string(str(value))


def _pair(value: Any) -> Tuple[Any, Any]:
    if isinstance(value, (list, tuple)) and len(value) == 2:
        return value[0], value[1]
    raise ValueError(f"invalid value {value!r}: expected [min, max]")


def _collection(value: Any) -> str:
    """Literal holding the text of a membership list, parsed again by the UDF."""
    if isinstance(value, str):
        parse_literal_collection(value)
        return _string(value)
    if isinstance(value, (list, tuple, set, frozenset)):
        # numpy scalars have a repr that cannot be parsed back
        items = [
            v.item() if type(v).__module__ == "numpy" and hasattr(v, "item") else v
            for v in value
        ]
        if all(
            v is None
            or isinstance(v, (str, int))
            or (isinstance(v, float) and math.isfinite(v))
            for v in items
        ):
            return _string(str(type(value)(items)))
    raise ValueError(
        f"invalid value {value!r}: expected a list of strings, numbers or booleans"
    )


def _column(name: Any) -> str:
    if isinstance(name, str) and name:
        return quote_identifier(name)
    if isinstance(name, (list, tuple)):
        raise ValueError("multi-column rules are not supported")
    raise ValueError(f"invalid column name {name!r}")


def _unsupported_reason(rule: RuleDefinition) -> str:
    if not rule.is_applicable_for_level("ROW"):
        return "table-level rules are not supported"
    if not is_supported(rule.check_type):
        return "check type is not supported"
    if rule.filter:
        return "per-rule filter is not supported"
    return ""


def build_validation_query(
    rules: List[RuleDefinition], table_name: str
) -> Tuple[str, UnsupportedRules]:
    """
    Build the query and list the rules it leaves out, without warning.

    Rules with ``execute=False`` are neither run nor listed.
    """
    # Validates the name before any SQL is built (raises ValueError)
    source = table_sql(table_name, "spark")  # Flink quotes with backticks like Spark

    checks: List[str] = []
    unsupported: UnsupportedRules = []
    for rule in rules:
        if not rule.execute:
            continue
        reason = _unsupported_reason(rule)
        if not reason:
            try:
                checks.append(_build_check_sql(rule))
                continue
            except (TypeError, ValueError) as exc:
                reason = str(exc)
        unsupported.append((rule, reason))

    if not checks:
        return f"SELECT *, {_NO_ERRORS} as _dq_errors FROM {source}", unsupported

    # Generate SQL
    checks_sql = ",\n        ".join(checks)

    sql = f"""SELECT 
    *,
    ARRAY[
        {checks_sql}
    ] as _dq_errors
FROM {source}"""

    return sql, unsupported


def warn_unsupported(unsupported: UnsupportedRules) -> None:
    """Emit one ``UserWarning`` naming every rule left out of the query."""
    if not unsupported:
        return
    details = "; ".join(
        f"{rule.check_type} on {field_label(rule.field)!r} ({reason})"
        for rule, reason in unsupported
    )
    warnings.warn(
        f"PyFlink left out {len(unsupported)} rule(s), so the data is NOT "
        f"validated against them: {details}",
        UserWarning,
        stacklevel=3,
    )


def generate_validation_sql(rules: List[RuleDefinition], table_name: str) -> str:
    """
    Generate Flink SQL with validation UDFs.

    Adds _dq_errors column (ARRAY of error messages). Rules that cannot run are
    left out of the query and named in a ``UserWarning``.

    Args:
        rules: Validation rules (ROW-LEVEL ONLY)
        table_name: Source table name

    Returns:
        Flink SQL query string
    """
    sql, unsupported = build_validation_query(rules, table_name)
    warn_unsupported(unsupported)
    return sql


def _build_check_sql(rule: RuleDefinition) -> str:
    """
    Build SQL fragment for a single rule.

    Raises:
        ValueError: If the rule's field or value cannot be written as SQL.
    """
    field = _column(rule.field)
    check_type = rule.check_type

    # Completeness
    if check_type == "is_complete":
        return f"sumeh_check_complete({field})"

    # Pattern
    elif check_type == "has_pattern":
        try:
            re.compile(rule.value)
        except (re.error, TypeError) as exc:
            raise ValueError(f"invalid regular expression {rule.value!r}") from exc
        return f"sumeh_check_pattern({field}, {_string(str(rule.value))})"

    elif check_type == "is_legit":
        return f"sumeh_check_legit({field})"

    # Comparison
    elif check_type == "is_equal":
        return f"sumeh_check_equal({field}, {_literal(rule.value)})"

    elif check_type == "is_equal_than":
        # Column-to-column comparison
        other_column = _column(rule.value)
        return f"sumeh_check_equal_column({field}, {other_column})"

    elif check_type == "is_greater_than":
        return f"sumeh_check_greater({field}, {_number(rule.value)})"

    elif check_type == "is_less_than":
        return f"sumeh_check_less({field}, {_number(rule.value)})"

    elif check_type == "is_greater_or_equal_than":
        return f"sumeh_check_greater_or_equal({field}, {_number(rule.value)})"

    elif check_type == "is_less_or_equal_than":
        return f"sumeh_check_less_or_equal({field}, {_number(rule.value)})"

    elif check_type == "is_positive":
        return f"sumeh_check_positive({field})"

    elif check_type == "is_negative":
        return f"sumeh_check_negative({field})"

    elif check_type == "is_in_millions":
        return f"sumeh_check_in_millions({field})"

    elif check_type == "is_in_billions":
        return f"sumeh_check_in_billions({field})"

    elif check_type == "is_between":
        min_val, max_val = _pair(rule.value)
        return f"sumeh_check_between({field}, {_number(min_val)}, {_number(max_val)})"

    # Membership
    elif check_type in ["is_in", "is_contained_in"]:
        return f"sumeh_check_in_list({field}, {_collection(rule.value)})"

    elif check_type in ["not_in", "not_contained_in"]:
        return f"sumeh_check_not_in_list({field}, {_collection(rule.value)})"

    # Date
    elif check_type == "is_today":
        return f"sumeh_check_date_today({field})"

    elif check_type in ["is_yesterday", "is_t_minus_1"]:
        return f"sumeh_check_date_yesterday({field})"

    elif check_type == "is_t_minus_2":
        return f"sumeh_check_date_t_minus_2({field})"

    elif check_type == "is_t_minus_3":
        return f"sumeh_check_date_t_minus_3({field})"

    elif check_type == "is_past_date":
        return f"sumeh_check_date_past({field})"

    elif check_type == "is_future_date":
        return f"sumeh_check_date_future({field})"

    elif check_type == "is_on_weekday":
        return f"sumeh_check_date_weekday({field})"

    elif check_type == "is_on_weekend":
        return f"sumeh_check_date_weekend({field})"

    elif check_type == "is_on_monday":
        return f"sumeh_check_date_monday({field})"

    elif check_type == "is_on_tuesday":
        return f"sumeh_check_date_tuesday({field})"

    elif check_type == "is_on_wednesday":
        return f"sumeh_check_date_wednesday({field})"

    elif check_type == "is_on_thursday":
        return f"sumeh_check_date_thursday({field})"

    elif check_type == "is_on_friday":
        return f"sumeh_check_date_friday({field})"

    elif check_type == "is_on_saturday":
        return f"sumeh_check_date_saturday({field})"

    elif check_type == "is_on_sunday":
        return f"sumeh_check_date_sunday({field})"

    elif check_type == "is_date_between":
        start, end = _pair(rule.value)
        return (
            f"sumeh_check_date_between({field}, "
            f"{_date_string(start)}, {_date_string(end)})"
        )

    elif check_type == "is_date_after":
        return f"sumeh_check_date_after({field}, {_date_string(rule.value)})"

    elif check_type == "is_date_before":
        return f"sumeh_check_date_before({field}, {_date_string(rule.value)})"

    else:
        raise ValueError("check type is not supported")
