"""
Date formats for ``validate_date_format``, shared by every engine.

The ``value`` of the rule is a ``strftime`` pattern. Only fixed-width numeric
directives are supported, so a value can be checked with an anchored regular
expression plus a calendar check, on any engine and without parsing functions
that differ per dialect:

======  ==========================  =====
``%Y``  four-digit year (0001-9999)  4
``%m``  month (01-12)               2
``%d``  day of the month (01-31)    2
``%H``  hour (00-23)                2
``%M``  minute (00-59)              2
``%S``  second (00-59)              2
``%%``  a literal percent sign      1
======  ==========================  =====

Any other character is a literal. Any other directive (``%b``, ``%y``, ``%f``,
``%z``...) raises ``ValueError``: the rule is reported as an ERROR instead of
being checked against a different format than the one requested.

A value matches when the *whole* text matches the pattern and the date it
spells exists (``2024-02-30`` and ``2023-02-29`` do not). If the pattern has a
day but no year, February 29th is accepted (a leap year is assumed).

``%Y-%m-%d`` (also the default when no format is given) is the ISO format and is
special: like every other date rule it also accepts a time and an offset after
the date (``2024-02-29T10:00:00Z``); see :mod:`sumeh.core.logic.dates`.
"""

import datetime
import math
import re
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

from pandas import NA, NaT

ISO_FORMAT = "%Y-%m-%d"

# directive -> (part name, width)
_DIRECTIVES = {
    "Y": ("year", 4),
    "m": ("month", 2),
    "d": ("day", 2),
    "H": ("hour", 2),
    "M": ("minute", 2),
    "S": ("second", 2),
}

_THIRTY_DAYS = (4, 6, 9, 11)


def is_iso_format(fmt: Optional[str]) -> bool:
    """True for the default (no format) and for ``%Y-%m-%d``."""
    return fmt is None or str(fmt).strip() in ("", ISO_FORMAT)


@dataclass(frozen=True)
class DateFormat:
    """A parsed pattern: anchored regex and the fixed offset of each part."""

    pattern: str
    regex: str
    parts: Dict[str, Tuple[int, int]]  # name -> (zero-based start, width)

    def is_valid(self, text: str) -> bool:
        """True when ``text`` matches the pattern and spells an existing date."""
        if not re.fullmatch(self.regex, text, flags=re.ASCII):
            return False

        def part(name: str, default: int) -> int:
            if name not in self.parts:
                return default
            start, width = self.parts[name]
            return int(text[start : start + width])

        year = part("year", 2000)  # leap year when absent
        month = part("month", 1)
        day = part("day", 1)
        if year < 1 or not 1 <= month <= 12:
            return False
        if day < 1 or day > last_day_of_month(year, month):
            return False
        return (
            part("hour", 0) <= 23
            and part("minute", 0) <= 59
            and part("second", 0) <= 59
        )


def last_day_of_month(year: int, month: int) -> int:
    if month == 2:
        leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
        return 29 if leap else 28
    return 30 if month in _THIRTY_DAYS else 31


def _literal(ch: str, fmt: str) -> str:
    """
    Regex for one literal character. Punctuation goes in a one-character class
    (``[-]``), never behind a backslash, so the same pattern means the same in
    every SQL dialect's string literal and regex flavor.
    """
    if ch.isalnum() and ch.isascii():
        return ch
    if ch in "\\[]^" or not ch.isprintable():
        raise ValueError(
            f"Unsupported character {ch!r} in date format {fmt!r}: use letters, "
            "digits, spaces and punctuation other than \\ [ ] ^"
        )
    return f"[{ch}]"


def parse_format(fmt: str) -> DateFormat:
    """Parse a strftime pattern; ``ValueError`` for anything unsupported."""
    if not isinstance(fmt, str) or not fmt:
        raise ValueError(f"validate_date_format needs a format string, got {fmt!r}")
    regex = ["^"]
    parts: Dict[str, Tuple[int, int]] = {}
    pos = 0
    i = 0
    while i < len(fmt):
        ch = fmt[i]
        if ch != "%":
            regex.append(_literal(ch, fmt))
            pos += 1
            i += 1
            continue
        if i + 1 >= len(fmt):
            raise ValueError(f"Invalid date format {fmt!r}: trailing '%'")
        directive = fmt[i + 1]
        i += 2
        if directive == "%":
            regex.append("[%]")
            pos += 1
        elif directive in _DIRECTIVES:
            name, width = _DIRECTIVES[directive]
            if name in parts:
                raise ValueError(f"Invalid date format {fmt!r}: %{directive} repeated")
            parts[name] = (pos, width)
            regex.append(f"[0-9]{{{width}}}")
            pos += width
        else:
            raise ValueError(
                f"Unsupported directive %{directive} in date format {fmt!r}; "
                "supported: %Y %m %d %H %M %S %%"
            )
    regex.append("$")
    return DateFormat(pattern=fmt, regex="".join(regex), parts=parts)


def text_of(value: Any) -> Optional[str]:
    """
    The text a value is checked as: strings as they are, dates as
    ``YYYY-MM-DD``, datetimes as ``YYYY-MM-DD HH:MM:SS`` (no fraction, no
    zone), anything else through ``str``. ``None`` for a missing value.
    """
    if value is None or value is NaT or value is NA:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, datetime.datetime):
        return value.isoformat(sep=" ", timespec="seconds")[:19]
    if isinstance(value, datetime.date):
        return value.isoformat()
    return str(value)
