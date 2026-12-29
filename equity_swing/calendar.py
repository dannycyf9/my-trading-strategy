"""Frozen, verified NYSE trading calendar (2019-2027) for TD-031 equity research.

Explicitly fixes historical errors observed in the legacy option calendar:
- 2021-12-31 is a regular 09:30-16:00 ET trading day (NYSE Rule 7.2 does not
  observe a Saturday New Year's Day on the preceding Friday year-end).
- 2025-01-09 is a full market closure (National Day of Mourning for Jimmy Carter).
- Juneteenth starts in 2022 (2021-06-18 is a regular trading day).

All dates are explicit and hashed so downstream runs can prove calendar identity.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from hashlib import sha256
import json

from .data import ET, Session
from .snapshot import Unverified

CALENDAR_VERSION = "nyse-equity-2019-2027-v1"
CALENDAR_SOURCE = "NYSE official holiday & early-close schedules (2019-2027)"

# Explicit full-day NYSE closures (Monday-Friday), 2019-2027.
_FULL_HOLIDAYS: frozenset[date] = frozenset(date.fromisoformat(s) for s in (
    # 2019
    "2019-01-01", "2019-01-21", "2019-02-18", "2019-04-19", "2019-05-27",
    "2019-07-04", "2019-09-02", "2019-11-28", "2019-12-25",
    # 2020
    "2020-01-01", "2020-01-20", "2020-02-17", "2020-04-10", "2020-05-25",
    "2020-07-03", "2020-09-07", "2020-11-26", "2020-12-25",
    # 2021 (note: 2021-06-18 and 2021-12-31 are REGULAR trading days)
    "2021-01-01", "2021-01-18", "2021-02-15", "2021-04-02", "2021-05-31",
    "2021-07-05", "2021-09-06", "2021-11-25", "2021-12-24",
    # 2022 (Juneteenth observed begins 2022-06-20)
    "2022-01-17", "2022-02-21", "2022-04-15", "2022-05-30", "2022-06-20",
    "2022-07-04", "2022-09-05", "2022-11-24", "2022-12-26",
    # 2023
    "2023-01-02", "2023-01-16", "2023-02-20", "2023-04-07", "2023-05-29",
    "2023-06-19", "2023-07-04", "2023-09-04", "2023-11-23", "2023-12-25",
    # 2024
    "2024-01-01", "2024-01-15", "2024-02-19", "2024-03-29", "2024-05-27",
    "2024-06-19", "2024-07-04", "2024-09-02", "2024-11-28", "2024-12-25",
    # 2025 (includes 2025-01-09 National Day of Mourning for Jimmy Carter)
    "2025-01-01", "2025-01-09", "2025-01-20", "2025-02-17", "2025-04-18",
    "2025-05-26", "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27",
    "2025-12-25",
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027 (note: 2027-12-31 is a regular trading day; 2028-01-01 is Saturday)
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
))

# Explicit 13:00 ET early-close sessions (2019-2027).
_HALF_DAYS: frozenset[date] = frozenset(date.fromisoformat(s) for s in (
    # 2019
    "2019-07-03", "2019-11-29", "2019-12-24",
    # 2020
    "2020-11-27", "2020-12-24",
    # 2021
    "2021-11-26",
    # 2022
    "2022-11-25",
    # 2023
    "2023-07-03", "2023-11-24",
    # 2024
    "2024-07-03", "2024-11-29", "2024-12-24",
    # 2025
    "2025-07-03", "2025-11-28", "2025-12-24",
    # 2026
    "2026-11-27", "2026-12-24",
    # 2027
    "2027-11-26",
))

MIN_YEAR = 2019
MAX_YEAR = 2027

CALENDAR_SHA256: str = sha256(
    json.dumps(
        {
            "version": CALENDAR_VERSION,
            "full_holidays": sorted(d.isoformat() for d in _FULL_HOLIDAYS),
            "half_days": sorted(d.isoformat() for d in _HALF_DAYS),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
).hexdigest()


def _check_supported(d: date) -> None:
    if not isinstance(d, date) or isinstance(d, datetime):
        raise Unverified("INVALID_DATE")
    if not (MIN_YEAR <= d.year <= MAX_YEAR):
        raise Unverified("CALENDAR_OUT_OF_RANGE")


def is_trading_day(d: date) -> bool:
    _check_supported(d)
    if d.weekday() >= 5:
        return False
    return d not in _FULL_HOLIDAYS


def is_half_day(d: date) -> bool:
    _check_supported(d)
    return is_trading_day(d) and d in _HALF_DAYS


def session_for(d: date) -> Session:
    if not is_trading_day(d):
        raise Unverified("NON_TRADING_DAY")
    return Session(datetime(d.year, d.month, d.day, 9, 30, tzinfo=ET), half=d in _HALF_DAYS)


def trading_days_between(start: date, end: date) -> tuple[Session, ...]:
    _check_supported(start)
    _check_supported(end)
    if end < start:
        raise Unverified("BAD_DATE_RANGE")
    out: list[Session] = []
    cur = start
    while cur <= end:
        if is_trading_day(cur):
            out.append(session_for(cur))
        cur += timedelta(days=1)
    return tuple(out)


def verify_benchmark_calendar(
    sessions: tuple[Session, ...],
    benchmark_days: set[date],
) -> None:
    """Cross-check completed sessions against observed benchmark trading dates."""
    if not sessions:
        return
    expected_days = {s.start.date() for s in sessions}
    missing = expected_days - benchmark_days
    if missing:
        raise Unverified(f"CALENDAR_CONFLICT: missing benchmark day {min(missing).isoformat()}")
    lo = min(expected_days)
    hi = max(expected_days)
    for d in sorted(benchmark_days):
        if lo <= d <= hi and not is_trading_day(d):
            raise Unverified(f"CALENDAR_CONFLICT: unexpected benchmark bar on closed day {d.isoformat()}")
