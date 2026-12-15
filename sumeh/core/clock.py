"""
Single source of "today" for every engine.

Date rules (``is_today``, ``is_past_date``, ...) must agree across engines, so
none of them reads its own clock (Python local time, SQL ``CURRENT_DATE``,
Spark ``current_date()``). They all call :func:`today`, which tests and callers
can freeze with :func:`frozen_today`.
"""

import datetime
from contextlib import contextmanager
from typing import Iterator, Optional, Union

_frozen: Optional[datetime.date] = None


def _as_date(value: Union[datetime.date, datetime.datetime, str]) -> datetime.date:
    # Imported lazily: dates.py is the ISO parser and does not need the clock.
    from sumeh.core.logic.dates import parse_iso_date

    return parse_iso_date(value)


def today() -> datetime.date:
    """Return the current calendar date, or the frozen date if one is set."""
    if _frozen is not None:
        return _frozen
    return datetime.date.today()


def set_today(value: Union[datetime.date, datetime.datetime, str, None]) -> None:
    """Freeze ``today()`` to ``value`` (ISO string, date or datetime); ``None`` unfreezes."""
    global _frozen
    _frozen = None if value is None else _as_date(value)


@contextmanager
def frozen_today(
    value: Union[datetime.date, datetime.datetime, str],
) -> Iterator[datetime.date]:
    """Context manager that freezes ``today()`` for the duration of the block."""
    global _frozen
    previous = _frozen
    _frozen = _as_date(value)
    try:
        yield _frozen
    finally:
        _frozen = previous
