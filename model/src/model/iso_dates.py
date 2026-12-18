"""Dates and datetimes written as text, which must be ISO 8601: ``YYYY-MM-DD`` and ``YYYY-MM-DD HH:MM:SS`` (``T`` may stand for the space, and a
fraction of a second of up to 6 digits may follow). Nothing else is read: not ``15/01/2024``, not ``2024-1-5``, not ``20240115``, and no time zone."""
import datetime
import re

_DATE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})")
_DATETIME = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})[ T]([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{1,6}))?")
_ZONE = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?)\s*(Z|[+-][0-9]{2}(:?[0-9]{2})?)")


def parse_date(text: str) -> datetime.date:
    """A date from ``YYYY-MM-DD``."""
    if not _DATE.fullmatch(text):
        if _DATETIME.fullmatch(text):
            raise ValueError(f"A date has no time: give a date as YYYY-MM-DD, but '{text}' has one")
        raise ValueError(f"A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '{text}' is not")
    try:
        return datetime.date(*(int(g) for g in _DATE.fullmatch(text).groups()))  # pyright: ignore[reportOptionalMemberAccess]
    except ValueError:
        raise ValueError(f"A date written as text must be a day that exists, but '{text}' is not") from None


def parse_datetime(text: str) -> datetime.datetime:
    """A datetime from ``YYYY-MM-DD HH:MM:SS`` (with a fraction of a second if there is one), or the date at midnight from ``YYYY-MM-DD``."""
    if _DATE.fullmatch(text):
        day = parse_date(text)
        return datetime.datetime(day.year, day.month, day.day)
    match = _DATETIME.fullmatch(text)
    if not match:
        if _ZONE.fullmatch(text):
            raise ValueError(f"A datetime written as text has no time zone, but '{text}' has one")
        raise ValueError(f"A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but '{text}' is not")
    year, month, day, hour, minute, second = (int(g) for g in match.groups()[:6])
    micro = int((match.group(7) or "0").ljust(6, "0"))
    try:
        return datetime.datetime(year, month, day, hour, minute, second, micro)
    except ValueError:
        raise ValueError(f"A datetime written as text must be a day and a time that exist, but '{text}' is not") from None
