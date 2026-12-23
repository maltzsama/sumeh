"""Comparisons between floats and decimals, used by the PyFlink UDFs."""

from decimal import Decimal
from typing import Any, Collection, Tuple


def align_numbers(left: Any, right: Any) -> Tuple[Any, Any]:
    """
    Compare a DOUBLE with a DECIMAL as floats.

    Flink passes a literal such as ``0.1`` as ``Decimal("0.1")``, which is not
    equal to the float ``0.1`` of a DOUBLE column.
    """
    if isinstance(left, float) and isinstance(right, Decimal):
        return left, float(right)
    if isinstance(left, Decimal) and isinstance(right, float):
        return float(left), right
    return left, right


def is_member(value: Any, items: Collection[Any]) -> bool:
    """``value in items``, matching a DECIMAL value with the floats of a list."""
    return value in items or (isinstance(value, Decimal) and float(value) in items)
