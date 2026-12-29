"""BO selection for qualified synthetic series in one common price/share basis."""
from dataclasses import dataclass
from datetime import datetime
from fractions import Fraction as F
from statistics import mean

from .data import LAG, STEP, Sample


def ema(values, n):
    if len(values) < n:
        raise ValueError("EMA seed unavailable")
    current = F(sum(values[:n]), n)
    for x in values[n:]:
        current += F(2, n + 1) * (x - current)
    return current


def regime(qqq):
    if len(qqq) < 159 or any(x is None or x <= 0 for x in qqq):
        return "UNKNOWN"
    slow = ema(qqq, 20)
    return "RISK_ON" if min(qqq[-1], ema(qqq, 10)) > slow else "RISK_OFF"


def qualified(days, *, regular=None, qualification_price=None):
    if len(days) < 150 or any(d is None for d in days):
        return None
    raw_close = days[-1].c if qualification_price is None else qualification_price
    window = days[-20:] if regular is None else regular
    if raw_close < 5 or len(window) != 20 or any(d is None for d in window):
        return None
    adr = sum(F(d.h, d.l) - 1 for d in window) / 20
    if adr < F(4, 100) or sum(d.v * d.c for d in window) < 20 * 20_000_000:
        return None
    return adr


def leaders(universe):
    # Rank all eligible names before filtering on consolidation or today's volume.
    pool = {key: days for key, days in universe.items() if qualified(days) is not None}
    return rank_pool(pool)


def rank_pool(pool):
    """Only call after fixing the as-of population, before applying any setup."""
    ranks = {key: [] for key in pool}
    for n in (21, 63, 126):
        def order(key):
            days = pool[key]
            return -F(days[-1].c, days[-1-n].c), key
        for rank, key in enumerate(sorted(pool, key=order), 1):
            ranks[key].append(rank)
    return {key: tuple(v) for key, v in ranks.items() if min(v) <= (len(pool) + 19) // 20}


def lengths(days, adr, *, regular=None):
    window = days[-20:] if regular is None else regular
    close = days[-1].c
    sma10 = F(sum(b.c for b in days[-10:]), 10)
    sma20 = F(sum(b.c for b in days[-20:]), 20)
    if (sma10 < sma20 or abs(close / sma10 - 1) > F(3, 2) * adr
            or mean(F(b.h, b.l) - 1 for b in window[-5:]) > F(3, 4) * adr
            or 4 * sum(b.v for b in window[-5:]) >= sum(b.v for b in window)):
        return ()
    # Earliest j whose high follows a sufficiently low i. Exclude same-day lows.
    low = days[-63].l
    first = None
    for j in range(-62, -5):
        if days[j].h * 10 >= low * 13:
            first = j
            break
        low = min(low, days[j].l)
    if first is None:
        return ()
    result = []
    for n in range(5, min(45, -first - 1) + 1):
        segment = days[-n:]
        if close * 4 < 3 * max(b.h for b in segment):
            continue
        a, b, c = (min(row.l for row in segment[m*n//3:(m+1)*n//3]) for m in range(3))
        if a < b < c:
            result.append(n)
    return tuple(result)


def pace(profiles, bars):
    if len(profiles) != 20 or not bars or len(bars) > 78:
        return None
    volume = 0
    for row in profiles:
        if len(row) != 78 or any(type(x) is not int or x < 0 for x in row):
            return None
        volume += sum(row[:len(bars)])
    return F(20 * sum(b.v for b in bars), volume) if volume else None


@dataclass(frozen=True)
class Intent:
    decision: datetime
    slot: datetime
    ref: F
    stop: F
    adr: F
    pivot: F
    pace: F
    lengths: tuple[int, ...]


def signal(sample: Sample):
    if regime(sample.qqq) == "UNKNOWN":
        return None
    days = sample.history
    if "TEST" not in leaders({"TEST": days}):
        return None
    adr = qualified(days)
    candidates = lengths(days, adr)
    for end_index in range(2, len(sample.bars) + 1):
        intent = confirmation(sample.session, days, sample.volume_profiles,
                              sample.bars[:end_index], adr, candidates)
        if intent is not None:
            return intent
    return None


def confirmation(session, days, profiles, visible, adr, candidates):
    """Evaluate exactly the last visible crossing. Never re-fire a revised old signal."""
    if not candidates or len(visible) < 2:
        return None
    pivot = max(b.h for b in days[-candidates[-1]:])
    trigger = max(pivot, visible[0].h)
    current = visible[-1]
    if not visible[-2].c <= trigger < current.c:
        return None
    ratio = pace(profiles, visible)
    if ratio is None or ratio < F(3, 2):
        return None
    end = session.start + len(visible) * STEP
    slot = session.slot_after(end, end + LAG)
    if slot is None:
        return None
    return Intent(end + LAG, slot, current.c, min(b.l for b in visible),
                  adr, pivot, ratio, candidates)
