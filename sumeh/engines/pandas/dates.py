"""
Date-rule evaluation on pandas Series, shared by the pandas, dask and ray
engines.

A value is reduced to its calendar date (the wall-clock date for tz-aware
values). Missing values (NaN/NaT/None/pd.NA) are ignored (they pass); a value
that is not a date or an ISO date string fails.
"""

import datetime
import math
from typing import Any, Tuple

import pandas as pd

from sumeh.core.logic.date_format import is_iso_format, parse_format, text_of
from sumeh.core.logic.dates import (
    DAYS_BEFORE_TODAY,
    WEEKDAY_NUMBERS,
    parse_iso_date,
    parse_rule_dates,
)


def _scalar_day(value: Any) -> Tuple[Any, bool]:
    """Return ``(Timestamp | NaT, invalid)`` for one non-vectorized value."""
    if value is None or value is pd.NA or value is pd.NaT:
        return pd.NaT, False
    if isinstance(value, float) and math.isnan(value):
        return pd.NaT, False
    try:
        return pd.Timestamp(parse_iso_date(value)), False
    except ValueError:  # includes out-of-bounds timestamps
        return pd.NaT, True


def calendar_days(series: pd.Series) -> Tuple[pd.Series, pd.Series]:
    """
    Return ``(days, invalid)``: midnight-normalized naive timestamps (NaT where
    the value is missing or invalid) and the mask of non-null invalid values.
    """
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        days = series
        if getattr(series.dt, "tz", None) is not None:
            days = series.dt.tz_localize(None)  # keep the wall-clock reading
        return days.dt.normalize(), pd.Series(False, index=series.index)
    parsed = [_scalar_day(v) for v in series.tolist()]
    days = pd.Series(
        [p[0] for p in parsed], index=series.index, dtype="datetime64[ns]"
    )
    invalid = pd.Series([p[1] for p in parsed], index=series.index, dtype=bool)
    return days, invalid


def date_fail_mask(
    series: pd.Series, check_type: str, value: Any, today: datetime.date
) -> pd.Series:
    """Boolean mask of the rows that fail the date rule ``check_type``."""
    bound = parse_rule_dates(check_type, value)  # raises ValueError on bad value
    days, invalid = calendar_days(series)
    now = pd.Timestamp(today)

    if check_type in DAYS_BEFORE_TODAY:
        ok = days == now - pd.Timedelta(days=DAYS_BEFORE_TODAY[check_type])
    elif check_type == "is_past_date":
        ok = days < now
    elif check_type == "is_future_date":
        ok = days > now
    elif check_type == "is_date_after":
        ok = days > pd.Timestamp(bound)
    elif check_type == "is_date_before":
        ok = days < pd.Timestamp(bound)
    elif check_type == "is_date_between":
        ok = (days >= pd.Timestamp(bound[0])) & (days <= pd.Timestamp(bound[1]))
    elif check_type == "is_on_weekday":
        ok = days.dt.day_of_week < 5
    elif check_type == "is_on_weekend":
        ok = days.dt.day_of_week >= 5
    elif check_type in WEEKDAY_NUMBERS:
        ok = days.dt.day_of_week == WEEKDAY_NUMBERS[check_type]
    else:
        raise ValueError(f"Unknown date check: {check_type}")
    return invalid | (days.notna() & ~ok)


def date_format_fail_mask(series: pd.Series, fmt: Any) -> pd.Series:
    """
    Boolean mask of the rows failing ``validate_date_format``.

    ISO (default / ``%Y-%m-%d``): the value is a date, a datetime or an ISO
    string. Any other format: the whole text matches it and spells an existing
    date (see :mod:`sumeh.core.logic.date_format`). A missing value fails.
    """
    if is_iso_format(fmt):
        days, invalid = calendar_days(series)
        return invalid  # missing values pass, like the other value rules
    parsed = parse_format(fmt)  # ValueError on an unsupported pattern

    def bad(value: Any) -> bool:
        text = text_of(value)
        return text is not None and not parsed.is_valid(text)

    return pd.Series([bad(v) for v in series.tolist()], index=series.index, dtype=bool)
