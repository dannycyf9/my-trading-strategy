"""NYSE trading calendar with US market holidays (Python stdlib only)."""

from __future__ import annotations

from datetime import date, timedelta


def _observed(d: date) -> date:
    if d.weekday() == 5:  # Saturday -> Friday
        return d - timedelta(days=1)
    if d.weekday() == 6:  # Sunday -> Monday
        return d + timedelta(days=1)
    return d


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    if month == 12:
        last = date(year, 12, 31)
    else:
        last = date(year, month + 1, 1) - timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - timedelta(days=offset)


def _easter_sunday(year: int) -> date:
    # Anonymous Gregorian algorithm
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def nyse_holidays(year: int) -> set[date]:
    holidays = {
        _observed(date(year, 1, 1)),          # New Year's Day
        _nth_weekday(year, 1, 0, 3),          # Martin Luther King Jr. Day (3rd Mon in Jan)
        _nth_weekday(year, 2, 0, 3),          # Washington's Birthday (3rd Mon in Feb)
        _easter_sunday(year) - timedelta(days=2),  # Good Friday
        _last_weekday(year, 5, 0),            # Memorial Day (last Mon in May)
        _observed(date(year, 7, 4)),          # Independence Day
        _nth_weekday(year, 9, 0, 1),          # Labor Day (1st Mon in Sep)
        _nth_weekday(year, 11, 3, 4),         # Thanksgiving Day (4th Thu in Nov)
        _observed(date(year, 12, 25)),        # Christmas Day
    }
    if year >= 2022:
        holidays.add(_observed(date(year, 6, 19)))  # Juneteenth
    # If next year's Jan 1 falls on Saturday, NYSE observes it on Dec 31 of `year`.
    if date(year + 1, 1, 1).weekday() == 5:
        holidays.add(date(year, 12, 31))
    return holidays


def is_nyse_trading_day(d: date) -> bool:
    if d.weekday() >= 5:
        return False
    return d not in nyse_holidays(d.year)


def nyse_early_closes(year: int) -> set[date]:
    """Return NYSE 13:00 ET early-close session dates for `year`."""
    holidays = nyse_holidays(year)
    closes: set[date] = set()
    day_after_thanksgiving = _nth_weekday(year, 11, 3, 4) + timedelta(days=1)
    if day_after_thanksgiving not in holidays:
        closes.add(day_after_thanksgiving)
    christmas_eve = date(year, 12, 24)
    if christmas_eve.weekday() < 4 and christmas_eve not in holidays:
        closes.add(christmas_eve)
    july_third = date(year, 7, 3)
    if july_third.weekday() < 4 and july_third not in holidays:
        closes.add(july_third)
    return closes


def is_nyse_early_close(d: date) -> bool:
    return is_nyse_trading_day(d) and d in nyse_early_closes(d.year)


def nyse_close_hm(d: date) -> tuple[int, int]:
    return (13, 0) if is_nyse_early_close(d) else (16, 0)


def nyse_flat_by_hm(
    d: date,
    default_hm: tuple[int, int] = (15, 50),
    lead_minutes: int = 10,
) -> tuple[int, int]:
    """Return intraday flatten (hour, minute) clamped to `lead_minutes` before NYSE close."""
    close_h, close_m = nyse_close_hm(d)
    total_min = close_h * 60 + close_m - max(0, lead_minutes)
    clamp_hm = (total_min // 60, total_min % 60)
    return min(default_hm, clamp_hm)


def spx_vertical_flat_by_hm(d: date) -> tuple[int, int]:
    """Return SPX 0DTE vertical flatten time (13:00 ET regular, 12:40 ET on half-days)."""
    return nyse_flat_by_hm(d, default_hm=(13, 0), lead_minutes=20)


def spx_vertical_entry_cutoff_hm(d: date) -> tuple[int, int]:
    """Return SPX 0DTE vertical last entry bar time (12:30 ET regular, 12:10 ET on half-days)."""
    flat_h, flat_m = spx_vertical_flat_by_hm(d)
    cutoff_min = flat_h * 60 + flat_m - 30
    return (cutoff_min // 60, cutoff_min % 60)


def nyse_session_boundaries(
    d: date,
    *,
    entry_end_default: tuple[int, int] = (15, 20),
    entry_lead_minutes: int = 40,
    flat_default: tuple[int, int] = (15, 40),
    flat_lead_minutes: int = 20,
    loop_end_default: tuple[int, int] = (15, 50),
    loop_lead_minutes: int = 10,
) -> dict[str, tuple[int, int]]:
    """Return consistent (entry_end < flat_by <= loop_end < close) HM bounds for date `d`."""
    close_hm = nyse_close_hm(d)
    flat_by = nyse_flat_by_hm(d, default_hm=flat_default, lead_minutes=flat_lead_minutes)
    entry_end = nyse_flat_by_hm(d, default_hm=entry_end_default, lead_minutes=entry_lead_minutes)
    if entry_end >= flat_by:
        flat_mins = flat_by[0] * 60 + flat_by[1] - 1
        entry_end = (flat_mins // 60, flat_mins % 60)
    loop_end = nyse_flat_by_hm(d, default_hm=loop_end_default, lead_minutes=loop_lead_minutes)
    if loop_end < flat_by:
        loop_end = flat_by
    return {
        "close_hm": close_hm,
        "entry_end_hm": entry_end,
        "flat_by_hm": flat_by,
        "loop_end_hm": loop_end,
    }
