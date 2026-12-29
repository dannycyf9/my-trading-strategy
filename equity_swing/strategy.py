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
    setup: str = "BREAKOUT"
    risk_pct: F = F(3, 400)
    stop_dist_max_adr: F = F(1)
    exit_sma_len: int = 10
    gap_pct: F = F(0)
    open_vol_ratio: F = F(0)
    tags: tuple[str, ...] = ("BREAKOUT",)
    news_status: str = "NA"
    news_headlines: tuple[str, ...] = ()


def signal(sample: Sample):
    if regime(sample.qqq) != "RISK_ON":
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


def ep_confirmation(
    session,
    days,
    regular,
    visible,
    adr,
    regime_name: str,
    *,
    normal_open_verified: bool = False,
    news_headlines: tuple[str, ...] = (),
):
    """V2.1 Setup 2 (EP) deterministic Gap-Volume Proxy confirmation.

    Evaluates strictly:
    - regime in {"RISK_ON", "RISK_OFF"} and normal_open_verified=True
    - Neglect gate on T-1: R_63 < 0.40 and R_20 < 0.20 (strict <)
    - Gap gate: >= 0.10 (RISK_ON) or >= 0.15 (RISK_OFF)
    - Fixed 3-bar opening volume [09:30, 09:45): sum(v[:3]) / ADV_20 >= 0.75
    - Post-window ORH crossing on visible[-1] (len(visible) >= 4 -> earliest slot 09:55 ET)
    - Slot cutoff <= 11:00 ET inclusive (both regular and half-days)
    """
    if regime_name not in {"RISK_ON", "RISK_OFF"} or normal_open_verified is not True:
        return None
    if adr is None or type(adr) not in (F, int) or adr <= 0:
        return None
    if len(days) < 64 or any(d is None for d in days[-64:]):
        return None
    if len(regular) != 20 or any(d is None for d in regular):
        return None
    if len(visible) < 4 or any(b is None for b in visible):
        return None

    r63 = F(days[-1].c, days[-64].c) - 1
    r20 = F(days[-1].c, days[-21].c) - 1
    if not (r63 < F(40, 100) and r20 < F(20, 100)):
        return None

    gap = F(visible[0].o, days[-1].c) - 1
    min_gap = F(10, 100) if regime_name == "RISK_ON" else F(15, 100)
    if gap < min_gap:
        return None

    adv20 = F(sum(d.v for d in regular), 20)
    if adv20 <= 0:
        return None
    # Strictly fixed 3-bar opening window [09:30, 09:45); never extend to 10:00.
    open_vol_ratio = F(sum(b.v for b in visible[:3]), adv20)
    if open_vol_ratio < F(3, 4):
        return None

    orh = visible[0].h
    current = visible[-1]
    if not visible[-2].c <= orh < current.c:
        return None

    end = session.start + len(visible) * STEP
    decision = end + LAG
    slot = session.slot_after(end, decision)
    if slot is None:
        return None
    cutoff = session.start.replace(hour=11, minute=0)
    if slot > cutoff:
        return None

    risk_pct = F(3, 400) if regime_name == "RISK_ON" else F(1, 400)
    headlines = tuple(news_headlines)
    news_status = "ATTACHED" if headlines else "MISSING"
    return Intent(
        decision=decision,
        slot=slot,
        ref=current.c,
        stop=min(b.l for b in visible),
        adr=F(adr),
        pivot=orh,
        pace=open_vol_ratio,
        lengths=(),
        setup="EP",
        risk_pct=risk_pct,
        stop_dist_max_adr=F(3, 2),
        exit_sma_len=20,
        gap_pct=gap,
        open_vol_ratio=open_vol_ratio,
        tags=("EP",),
        news_status=news_status,
        news_headlines=headlines,
    )


def merge_long_signals(bo_signals: dict, ep_signals: dict) -> dict:
    """Resolve same-symbol BO/EP collisions: keep EP with merged tags=('EP', 'BREAKOUT')."""
    merged = dict(bo_signals)
    for key, ep in ep_signals.items():
        if key in merged:
            if (merged[key].decision, merged[key].slot) != (ep.decision, ep.slot):
                raise ValueError("different signal auctions")
            merged[key] = Intent(
                decision=ep.decision,
                slot=ep.slot,
                ref=ep.ref,
                stop=ep.stop,
                adr=ep.adr,
                pivot=ep.pivot,
                pace=ep.pace,
                lengths=ep.lengths,
                setup=ep.setup,
                risk_pct=ep.risk_pct,
                stop_dist_max_adr=ep.stop_dist_max_adr,
                exit_sma_len=ep.exit_sma_len,
                gap_pct=ep.gap_pct,
                open_vol_ratio=ep.open_vol_ratio,
                tags=("EP", "BREAKOUT"),
                news_status=ep.news_status,
                news_headlines=ep.news_headlines,
            )
        else:
            merged[key] = ep
    return merged
