"""
Date parsing and the date-rule vocabulary shared by every engine.

Accepted values are ``datetime.date``, ``datetime.datetime`` (naive or
tz-aware) and ISO strings: ``YYYY-MM-DD``, optionally followed by ``T`` or a
space and a time, optionally followed by an offset. Comparisons use the
calendar date of the value as written (the wall-clock date for tz-aware
values); there is no conversion to UTC or to local time.
"""

import datetime
import re
from typing import Any, Optional

# ``YYYY-MM-DD`` then optionally ``T``/space, time and offset.
ISO_DATE_REGEX = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}"
    r"([T ][0-9]{2}:[0-9]{2}(:[0-9]{2}([.,][0-9]+)?)?"
    r"( ?(Z|[+-][0-9]{2}(:?[0-9]{2})?))?)?$"
)
_ISO_RE = re.compile(ISO_DATE_REGEX)

# Rule name -> number of days before today (``is_today`` is 0).
DAYS_BEFORE_TODAY = {
    "is_today": 0,
    "is_yesterday": 1,
    "is_t_minus_1": 1,
    "is_t_minus_2": 2,
    "is_t_minus_3": 3,
}

# Rule name -> ISO weekday set as Python ``date.weekday()`` (Monday is 0).
WEEKDAY_NUMBERS = {
    "is_on_monday": 0,
    "is_on_tuesday": 1,
    "is_on_wednesday": 2,
    "is_on_thursday": 3,
    "is_on_friday": 4,
    "is_on_saturday": 5,
    "is_on_sunday": 6,
}

DATE_CHECKS = (
    *DAYS_BEFORE_TODAY,
    "is_past_date",
    "is_future_date",
    "is_date_after",
    "is_date_before",
    "is_date_between",
    "is_on_weekday",
    "is_on_weekend",
    *WEEKDAY_NUMBERS,
)


def parse_iso_date(value: Any) -> datetime.date:
    """
    Return the calendar date of ``value``.

    Raises ``ValueError`` with a clear message when ``value`` is not a date, a
    datetime or an ISO date string.
    """
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str) and _ISO_RE.match(value.strip()):
        try:
            return datetime.date.fromisoformat(value.strip()[:10])
        except ValueError:
            pass
    raise ValueError(
        f"Invalid date {value!r}: expected a date, a datetime or an ISO string "
        "(YYYY-MM-DD, optionally followed by 'T' or a space and a time)"
    )


def parse_rule_dates(check_type: str, value: Any) -> Optional[Any]:
    """
    Parse the ``value`` of a date rule: one date for ``is_date_after`` /
    ``is_date_before``, a ``(start, end)`` pair for ``is_date_between``, and
    ``None`` for the rules that take no value.
    """
    if check_type == "is_date_between":
        if not isinstance(value, (list, tuple)) or len(value) != 2:
            raise ValueError(
                "is_date_between requires a [start, end] pair of ISO dates, "
                f"got {value!r}"
            )
        return parse_iso_date(value[0]), parse_iso_date(value[1])
    if check_type in ("is_date_after", "is_date_before"):
        return parse_iso_date(value)
    return None


def passes(check_type: str, day: datetime.date, today: datetime.date, bound: Any):
    """Reference (scalar) implementation of every date rule for one date."""
    if check_type in DAYS_BEFORE_TODAY:
        return day == today - datetime.timedelta(days=DAYS_BEFORE_TODAY[check_type])
    if check_type == "is_past_date":
        return day < today
    if check_type == "is_future_date":
        return day > today
    if check_type == "is_date_after":
        return day > bound
    if check_type == "is_date_before":
        return day < bound
    if check_type == "is_date_between":
        return bound[0] <= day <= bound[1]
    if check_type == "is_on_weekday":
        return day.weekday() < 5
    if check_type == "is_on_weekend":
        return day.weekday() >= 5
    if check_type in WEEKDAY_NUMBERS:
        return day.weekday() == WEEKDAY_NUMBERS[check_type]
    raise ValueError(f"Unknown date check: {check_type}")
