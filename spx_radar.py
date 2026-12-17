"""ADR-023 SPX Radar. Pure clock, surface, frozen band and event calculations."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from statistics import median
from zoneinfo import ZoneInfo

from flow_strategy import parse_occ_symbol
from market_calendar import is_nyse_early_close, is_nyse_trading_day
from spx_microstructure import (
    _bsm_forward,
    effective_variance_tau_years,
    solve_forward_bs_iv,
)
from tail_engine import finite_float, parse_ts_utc

UTC = timezone.utc  # noqa: UP017 - keep the repository Python 3.10 convention
ET = ZoneInfo("America/New_York")
VERSION = "radar_v1"
CLOCK = "RADAR_252_V1"
PULSE = "PULSE_U_365_V1"
FIXED = (575, 720)
ROLLING = (575, *range(600, 960, 30))


@dataclass(frozen=True)
class Policy:
    max_age: float = 60
    max_skew: float = 15
    continuous: float = 0.78
    auction: float = 0.045

    def __post_init__(self):
        if any(finite_float(x, positive=True) is None for x in asdict(self).values()):
            raise ValueError("invalid clock policy")


DEFAULT = Policy()


def et_minute(day, minute):
    return (
        datetime.combine(date.fromisoformat(day), datetime.min.time(), ET) + timedelta(minutes=minute)
    ).astimezone(UTC)


def normal(day):
    d = date.fromisoformat(day)
    return is_nyse_trading_day(d) and not is_nyse_early_close(d)


def utc(value):
    result = parse_ts_utc(value)
    if result is None:
        raise ValueError("missing timezone or invalid timestamp")
    return result


def positive(value):
    n = finite_float(value, positive=True)
    if n is None:
        raise ValueError("invalid positive number")
    return n


def normalize_iv(raw, unit, basis, minutes, policy=DEFAULT):
    m = positive(minutes)
    if m > 390 or unit not in ("decimal", "percent"):
        raise ValueError("invalid expiry or IV unit")
    iv = positive(raw) / (100 if unit == "percent" else 1)
    target = (policy.continuous * m / 390 + policy.auction) / 252
    if basis == CLOCK:
        source = target
    elif basis == "ACT/365F":
        source = m / (365 * 1440)
    elif basis == PULSE:
        source = effective_variance_tau_years(m * 60, (390 - m) * 60)[0]
    else:
        raise ValueError("unknown variance clock")
    sigma = positive(iv * math.sqrt(source / target))
    return sigma, source, target


def band(spot, sigma):
    a = positive(spot)
    b = positive(a * positive(sigma) * math.sqrt(2 / math.pi) / math.sqrt(252))
    return {"anchor_spot": a, "halfwidth": b, "lower": a - b, "upper": a + b, "width_pct": 100 * b / a}


def position(anchor, spot):
    spot = positive(spot)
    offset = (spot - anchor["anchor_spot"]) / anchor["halfwidth"]
    return {
        "spot": spot,
        "used_pct": abs(offset) * 100,
        "position_pct": 50 * (1 + offset),
        "to_upper": anchor["upper"] - spot,
        "to_lower": spot - anchor["lower"],
        "side": "UPPER" if spot >= anchor["upper"] else "LOWER" if spot <= anchor["lower"] else "INSIDE",
    }


def evidence(ev, cutoff, policy=DEFAULT):
    """Validate the raw WS tap before using the quote or the native index."""
    ts, rx, seen = map(utc, (ev["raw_ts"], ev["received_at"], ev["seen_at"]))
    ds = cutoff.astimezone(ET).date().isoformat()
    if not (
        et_minute(ds, 570) <= ts <= rx <= seen <= cutoff
        and ts < et_minute(ds, 960)
        and (cutoff - ts).total_seconds() <= policy.max_age
    ):
        raise ValueError("stale or non-causal input")
    if ev.get("session_date_et") != ds or ev.get("active_ticker") != "SPX" or ev.get("epoch") is None:
        raise ValueError("wrong session or ticker")
    modes = [
        str(ev[k]).lower()
        for k in ("inner_mode", "outer_mode", "inner_quote_mode", "outer_quote_mode")
        if ev.get(k) is not None
    ]
    if any(x != "live" for x in modes) or (ev["domain"] == "option_quote" and not modes):
        raise ValueError("non-live or missing quote mode")
    result = {
        "ts": ts.isoformat(),
        "received_at": rx.isoformat(),
        "seen_at": seen.isoformat(),
        "epoch": ev["epoch"],
        "modes": modes,
    }
    if ev.get("withdrawn"):
        raise ValueError("withdrawn input")
    for k in ("supplier_visible_at", "revision_at"):
        if ev.get(k) is not None:
            if utc(ev[k]) > rx:
                raise ValueError("not available")
            result[k] = utc(ev[k]).isoformat()
    if ev["domain"] == "index":
        if ev.get("ticker") != "SPX" or ev.get("channel") != "index-price":
            raise ValueError("native SPX required")
        return dict(result, price=positive(ev["raw_price"]))
    root, expiry, right, strike = parse_occ_symbol(ev["symbol"])
    if ev["domain"] != "option_quote" or root != "SPXW" or expiry != ds or ev.get("confirmed") is not True:
        raise ValueError("unverified contract")
    for size in ("bid_size", "ask_size"):
        if ev.get(size) is not None:
            positive(ev[size])
    bid, ask = positive(ev["bid"]), positive(ev["ask"])
    if ask < bid or ask - bid > max(0.30, 0.2 * bid):
        raise ValueError("invalid market")
    return dict(
        result, symbol=ev["symbol"], right=right, strike=strike, bid=bid, ask=ask, mid=(bid + ask) / 2
    )


def surface(index, quotes, cutoff, policy=DEFAULT):
    """Nearest visible strike, never substitute a more distant pair after rejection."""
    cutoff = utc(cutoff)
    ds = cutoff.astimezone(ET).date().isoformat()
    if not normal(ds) or not et_minute(ds, 570) <= cutoff < et_minute(ds, 960):
        raise ValueError("outside regular session")
    ref = evidence(index, cutoff, policy)
    spot = ref["price"]
    strikes = {}
    for q in quotes.values():
        try:
            root, exp, right, strike = parse_occ_symbol(q.get("symbol"))
        except ValueError:
            continue
        if root == "SPXW" and exp == ds:
            strikes.setdefault(strike, {})[right] = q
    if not strikes:
        raise ValueError("no SPXW")
    k = min(strikes, key=lambda x: (abs(x - spot), x))
    if abs(k - spot) > 5 or len(strikes[k]) != 2:
        raise ValueError("incomplete ATM")
    c, p = [evidence(strikes[k][r], cutoff, policy) for r in "CP"]
    times = [utc(c["ts"]), utc(p["ts"]), utc(ref["ts"])]
    if (
        len({x["epoch"] for x in (c, p, ref)}) != 1
        or abs((times[0] - times[1]).total_seconds()) > 2
        or (max(times) - min(times)).total_seconds() > policy.max_skew
    ):
        raise ValueError("unsynchronized")
    iv_time = max(times[:2])
    forward = k + c["mid"] - p["mid"]
    if abs(forward - spot) > 25:
        raise ValueError("parity mismatch")
    m = (et_minute(ds, 960) - iv_time).total_seconds() / 60
    _, tau, _ = normalize_iv(1, "decimal", PULSE, m, policy)
    ivs = []
    for leg in (c, p):
        solved = solve_forward_bs_iv(forward, k, tau, leg["mid"], leg["right"], max_iter=32)
        if not solved or abs(_bsm_forward(forward, k, tau, solved[0], leg["right"])[0] - leg["mid"]) > 1e-4:
            raise ValueError("repricing error")
        ivs.append(solved[0])
    raw = median(ivs)
    sigma, source, target = normalize_iv(raw, "decimal", PULSE, m, policy)
    return dict(
        symbol="SPX",
        session_date=ds,
        expiry=ds,
        settlement="SPXW_PM",
        spot_ts=ref["ts"],
        iv_ts=iv_time.isoformat(),
        iv_unit="decimal",
        iv_raw=raw,
        iv_basis=PULSE,
        iv_source="WS_SPXW_PARITY_BLACK76",
        iv_clock=sigma,
        tau_raw=source,
        tau_clock=target,
        minutes_remaining=m,
        iv_clock_basis=CLOCK,
        policy=asdict(policy),
        evidence=[ref, c, p],
        straddle_mid=c["mid"] + p["mid"],
        strike=k,
        **band(spot, sigma),
    )


def version(mode, scheduled, available, frame, reason=None):
    ds = scheduled.astimezone(ET).date().isoformat()
    if (
        mode not in ("fixed", "rolling", "manual")
        or available < scheduled
        or not normal(ds)
        or not et_minute(ds, 570) <= scheduled < et_minute(ds, 960)
    ):
        raise ValueError("bad version")
    if frame and (
        ds != frame["session_date"] or any(utc(e["seen_at"]) > scheduled for e in frame["evidence"])
    ):
        raise ValueError("late frame")
    return dict(
        frame or {},
        symbol="SPX",
        session_date=ds,
        mode=mode,
        scheduled_at=scheduled.isoformat(),
        available_at=available.isoformat(),
        version_id=f"{VERSION}:{mode}:{scheduled.isoformat()}",
        quality="OK" if frame else "MISSING",
        reason=None if frame else reason or "NO_FRAME",
    )


def events(anchor, ticks, bars):
    """Ticks=(available,source,price), bars=(available,start,high,low,close,epoch).
    Times in epoch seconds. Only evidence after publication may trigger an event.
    """
    start = utc(anchor["available_at"]).timestamp()
    upper, lower = anchor["upper"], anchor["lower"]
    out = []
    for side, sign, edge in (("UPPER", 1, upper), ("LOWER", -1, lower)):
        touched_at = None
        for av, ts, px in ticks:
            if ts >= start and sign * (px - edge) >= 0:
                out.append((av, "TOUCH", side))
                touched_at = av
                break
        prev = None
        outside = False
        for av, t, h, l, c, epoch in bars:
            if t < start:
                continue
            beyond = sign * (c - edge) > 0
            if beyond and prev == (t - 60, epoch):
                if not outside:
                    out.append((av, "BREAK", side))
                outside = True
            else:
                outside = False
            if lower < c < upper and touched_at is not None and touched_at < t + 60:
                out.append((av, "RETURN", side))
                touched_at = None
            prev = (t, epoch) if beyond else None
    return [
        {"available_at": datetime.fromtimestamp(a, UTC).isoformat(), "kind": k, "side": s}
        for a, k, s in sorted(out)
    ]
