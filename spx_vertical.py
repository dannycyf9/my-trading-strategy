"""SPX 0DTE vertical research engine (v2.3). No broker orders are sent by this module.

Input is a JSON object containing completed five-minute bars, two Nightwatch
Heatmap snapshots, and optionally a two-leg executable quote. All timestamps
must be ISO-8601 with timezone offsets. This is deliberately fail-closed.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, time
from statistics import median
from math import isfinite
from zoneinfo import ZoneInfo

from market_calendar import spx_vertical_entry_cutoff_hm
from spread_exit import checked_close_debit

ET = ZoneInfo("America/New_York")
STRATEGY_VERSION = "spx-vertical-2.4"
OPEN_SLIPPAGE_POINTS = 0.10
CLOSE_SLIPPAGE_POINTS = 0.10
ROUND_TRIP_FEE_USD = 4.0


def compute_vertical_economics(
    short_bid: float,
    long_ask: float,
    width: float,
    *,
    open_slippage: float = OPEN_SLIPPAGE_POINTS,
    close_slippage: float = CLOSE_SLIPPAGE_POINTS,
    round_trip_fee_usd: float = ROUND_TRIP_FEE_USD,
) -> dict[str, float]:
    """Compute consistent gross credit, slippage-adjusted net credit, and stressed max loss."""
    gross_credit = round(float(short_bid) - float(long_ask), 4)
    net_credit = round(gross_credit - float(open_slippage), 4)
    theoretical_max_loss = round((float(width) - net_credit) * 100.0, 2)
    stressed_max_loss = round((float(width) - net_credit + float(close_slippage)) * 100.0 + float(round_trip_fee_usd), 2)
    return {
        "gross_credit": gross_credit,
        "net_credit": net_credit,
        "theoretical_max_loss_usd": theoretical_max_loss,
        "stressed_max_loss_usd": stressed_max_loss,
    }


class InvalidData(ValueError):
    pass


def ts(value: str) -> datetime:
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise InvalidData("timezone required")
    return result


def f(value: object) -> float:
    if isinstance(value, bool) or value is None:
        raise InvalidData("missing numeric field")
    result = float(value)
    if not 0 < result < float("inf"):
        raise InvalidData("invalid positive number")
    return result


@dataclass(frozen=True)
class Verdict:
    status: str
    structures: tuple[str, ...]
    reasons: tuple[str, ...]
    atr_points: float | None = None
    upper_positive_change_pp: float | None = None
    lower_positive_change_pp: float | None = None
    upper_negative_change_pp: float | None = None
    near_net_change_pp: float | None = None
    max_contracts: int = 0
    max_loss_usd: float | None = None
    side: str | None = None


def _snapshot(obj: dict, now: datetime, max_age_minutes: int = 11) -> tuple[datetime, dict[float, float], float, str]:
    data = obj.get("data", obj)
    if data.get("ticker") not in ("SPX", "SPXW"):
        raise InvalidData("SPX Heatmap snapshot required; SPY proxy is not accepted")
    stamp = ts(data["generated_at"])
    session = now.astimezone(ET).date().isoformat()
    if data.get("session_date_et") != session:
        raise InvalidData("snapshot is from another session")
    # Nightwatch labels a completed 5m bucket with its beginning, not availability.
    if now < stamp + timedelta(minutes=5) or now - stamp > timedelta(minutes=max_age_minutes):
        raise InvalidData("snapshot is unavailable or stale")
    expiry = session
    if expiry not in data.get("expirations", []):
        raise InvalidData("no confirmed 0DTE Heatmap expiration")
    cells: dict[float, float] = {}
    for cell in data.get("cells", []):
        if cell.get("expiration") == expiry:
            strike = f(cell["strike_usd"])
            gex = float(cell["net_dealer_gex_usd"])
            if strike in cells or gex == 0 or not isfinite(gex):
                raise InvalidData("duplicate or invalid Heatmap cell")
            cells[strike] = gex
    if len(cells) < 4:
        raise InvalidData("insufficient visible 0DTE nodes")
    return stamp, cells, f(data["spot_usd"]), expiry


def _bars(raw: list[dict], now: datetime) -> tuple[list[dict], float]:
    if len(raw) < 6:
        raise InvalidData("need at least 6 completed five-minute bars")
    bars = list(raw)
    stamps = [ts(b["end_at"]) for b in bars]
    for i in range(1, len(stamps)):
        if stamps[i] - stamps[i - 1] != timedelta(minutes=5):
            raise InvalidData("bars must be consecutive completed 5m candles")
    if stamps[-1] > now or now - stamps[-1] > timedelta(minutes=7):
        raise InvalidData("price bar is not current")
    for b in bars:
        high, low, close, opening = f(b["high"]), f(b["low"]), f(b["close"]), f(b["open"])
        if not low <= close <= high or not low <= opening <= high:
            raise InvalidData("bad OHLC")
    # User's source defines ATR as median 5m candle range, not Wilder ATR.
    atr = median(f(b["high"]) - f(b["low"]) for b in bars[-min(14, len(bars)):])
    if atr <= 0:
        raise InvalidData("zero 5m range")
    return bars, atr


def _shares(cells: dict[float, float], spot: float, atr: float) -> dict[str, float]:
    total = sum(abs(v) for v in cells.values())
    if total <= 0:
        raise InvalidData("zero observable GEX")
    return {
        "up_pos": 100 * sum(v for k, v in cells.items() if k > spot and v > 0) / total,
        "down_pos": 100 * sum(v for k, v in cells.items() if k < spot and v > 0) / total,
        "up_neg": 100 * sum(-v for k, v in cells.items() if k > spot and v < 0) / total,
        "down_neg": 100 * sum(-v for k, v in cells.items() if k < spot and v < 0) / total,
        "near_net": 100 * sum(v for k, v in cells.items() if abs(k - spot) <= 3 * atr) / total,
    }


def validate_vertical_open_quote(
    q: dict,
    side: str,
    now: datetime,
    *,
    require_meta: bool = True,
) -> dict[str, float]:
    """Validate two-leg opening SPXW quote; require finite non-inverted bids/asks on both legs."""
    if not isinstance(q, dict):
        raise InvalidData("missing spread quote")
    if require_meta and q.get("root") != "SPXW":
        raise InvalidData("only SPXW credit spreads are eligible")
    if side == "PUT_CREDIT":
        if require_meta and q.get("right") != "P":
            raise InvalidData("PUT_CREDIT requires right='P'")
        width = f(q.get("short_strike")) - f(q.get("long_strike"))
    elif side == "CALL_CREDIT":
        if require_meta and q.get("right") != "C":
            raise InvalidData("CALL_CREDIT requires right='C'")
        width = f(q.get("long_strike")) - f(q.get("short_strike"))
    else:
        raise InvalidData("unsupported spread side")
    if width not in (5.0, 10.0):
        raise InvalidData("spread width must be 5 or 10")

    short_bid = f(q.get("short_bid"))
    short_ask = f(q.get("short_ask"))
    long_ask = f(q.get("long_ask"))
    long_bid_raw = q.get("long_bid")
    if isinstance(long_bid_raw, bool) or long_bid_raw is None:
        raise InvalidData("missing long_bid")
    long_bid = float(long_bid_raw)
    if not isfinite(long_bid) or long_bid < 0:
        raise InvalidData("invalid long bid")
    if short_bid > short_ask:
        raise InvalidData("inverted short leg quote (short_bid > short_ask)")
    if long_bid > long_ask:
        raise InvalidData("inverted long leg quote (long_bid > long_ask)")

    credit = round(short_bid - long_ask, 4)
    econ = compute_vertical_economics(short_bid, long_ask, width)
    net_credit = econ["net_credit"]
    if net_credit < 0.50 or credit >= width or net_credit <= 0:
        raise InvalidData("no valid executable credit >= $0.50")
    friction = (short_ask - short_bid) + (long_ask - long_bid)
    if friction > max(0.60, 0.50 * credit):
        raise InvalidData("spread bid-ask friction too wide")

    try:
        checked_close_debit(width, short_ask, long_bid, short_bid, long_ask)
    except ValueError as exc:
        raise InvalidData(str(exc)) from exc
    q_at = ts(str(q["quoted_at"]))
    if "short_quoted_at" in q or "long_quoted_at" in q:
        if not all(q.get(k) for k in ("short_quoted_at", "long_quoted_at")):
            raise InvalidData("incomplete opening leg timestamps")
        legs = [ts(str(q[k])) for k in ("short_quoted_at", "long_quoted_at")]
        if min(legs) != q_at or max(legs) - min(legs) > timedelta(seconds=2):
            raise InvalidData("opening leg timestamps inconsistent or skew exceeds 2 seconds")
        if max(legs) > now + timedelta(seconds=2):
            raise InvalidData("opening leg timestamp is in the future")
    if q_at < now - timedelta(seconds=15):
        raise InvalidData("spread quote older than 15 seconds")
    if q_at > now + timedelta(seconds=2):
        raise InvalidData("spread quote timestamp is in the future")
    return {
        "width": width,
        "short_bid": short_bid,
        "short_ask": short_ask,
        "long_bid": long_bid,
        "long_ask": long_ask,
        "credit": credit,
        "net_credit": net_credit,
        "theoretical_max_loss_usd": econ["theoretical_max_loss_usd"],
        "stressed_max_loss_usd": econ["stressed_max_loss_usd"],
        "friction": friction,
    }


def _quote_plan(q: dict, equity: float, day_pnl: float, now: datetime, side: str = "PUT_CREDIT") -> tuple[int, float]:
    vq = validate_vertical_open_quote(q, side, now, require_meta=True)
    if day_pnl <= -250:
        raise InvalidData("daily loss gate reached")
    max_loss = vq["theoretical_max_loss_usd"]
    stressed_loss = vq["stressed_max_loss_usd"]
    # Initial rollout: one position and one contract; leave $1,000 untouched.
    sleeve = min(5000.0, equity)
    count = min(1, int(min(500.0, sleeve - 1000.0) // stressed_loss))
    if count < 1:
        raise InvalidData("insufficient risk sleeve")
    return count, max_loss * count


def evaluate(payload: dict, now: datetime | None = None) -> Verdict:
    now = now or datetime.now(tz=ET)
    try:
        bars, atr = _bars(payload["bars"], now)
        old_at, old, _, _ = _snapshot(payload["heatmap_30m_ago"], now, 41)
        new_at, new, spot, _ = _snapshot(payload["heatmap_now"], now)
        if new_at - old_at != timedelta(minutes=30):
            raise InvalidData("snapshots must be exactly 30 minutes apart")
        if ts(bars[-1]["end_at"]) != new_at + timedelta(minutes=5):
            raise InvalidData("price bar and Heatmap bucket are not aligned")
        if abs(f(bars[-1]["close"]) - spot) > atr:
            raise InvalidData("Heatmap spot and price bar disagree")
        # The old point can be 30m stale by design; verify its causal availability.
    except (KeyError, TypeError, ValueError) as exc:
        return Verdict("NO_TRADE", (), (str(exc),))
    try:
        return _evaluate_valid(payload, now, bars, atr, old, new, spot)
    except (KeyError, TypeError, ValueError) as exc:
        return Verdict("NO_TRADE", (), (str(exc),))


def _evaluate_valid(payload: dict, now: datetime, bars: list[dict], atr: float,
                    old: dict[float, float], new: dict[float, float], spot: float) -> Verdict:
    reasons: list[str] = []
    # A share shift is evaluated only on common nodes. Missing Top-10 rows are unknown.
    common = old.keys() & new.keys()
    old_cov = sum(abs(old[k]) for k in common) / sum(abs(v) for v in old.values())
    new_cov = sum(abs(new[k]) for k in common) / sum(abs(v) for v in new.values())
    coverage_ok = len(common) >= 4 and min(old_cov, new_cov) >= 0.8
    if coverage_ok:
        o, n = _shares({k: old[k] for k in common}, spot, atr), _shares({k: new[k] for k in common}, spot, atr)
        up_pos: float | None = n["up_pos"] - o["up_pos"]
        down_pos: float | None = n["down_pos"] - o["down_pos"]
        up_neg: float | None = n["up_neg"] - o["up_neg"]
        down_neg: float | None = n["down_neg"] - o["down_neg"]
        near_net: float | None = n["near_net"] - o["near_net"]
    else:
        up_pos = down_pos = up_neg = down_neg = near_net = None

    session_open = f(bars[0]["open"])
    session_vwap_proxy = sum((f(b["high"]) + f(b["low"]) + f(b["close"])) / 3.0 for b in bars) / len(bars)

    high = f(payload["session_high_usd"])
    if high < max(f(b["high"]) for b in bars):
        return Verdict("NO_TRADE", (), ("session high below observed bar high",), atr)
    raw_low = payload.get("session_low_usd")
    session_low = f(raw_low) if raw_low is not None else min(f(b["low"]) for b in bars)
    if session_low > min(f(b["low"]) for b in bars):
        return Verdict("NO_TRADE", (), ("session low above observed bar low",), atr)

    total_new = sum(abs(x) for x in new.values())
    king = max(new, key=lambda k: abs(new[k]))
    clock = now.astimezone(ET).time()
    positive = [(k, v) for k, v in new.items() if v > 0]
    old_positive = [(k, v) for k, v in old.items() if v > 0]
    centroid = sum(k * v for k, v in positive) / sum(v for _, v in positive) if positive else None
    old_centroid = sum(k * v for k, v in old_positive) / sum(v for _, v in old_positive) if old_positive else None

    ref_30m = f(bars[-7]["close"]) if len(bars) >= 7 else session_open
    b3, b2, b1 = bars[-3], bars[-2], bars[-1]
    b1_mid = f(b1["low"]) + 0.5 * (f(b1["high"]) - f(b1["low"]))

    pos_walls = [(k, v) for k, v in new.items() if v > 0 and 100 * v / total_new >= 15]
    reclaim_bull = any(
        0 < spot - k <= 2.0 * atr
        and min(f(b["low"]) for b in (b3, b2, b1)) <= k
        and f(b1["close"]) > k
        and f(b1["close"]) > f(b1["open"])
        for k, _ in pos_walls
    )
    reclaim_bear = any(
        0 < k - spot <= 2.0 * atr
        and max(f(b["high"]) for b in (b3, b2, b1)) >= k
        and f(b1["close"]) < k
        and f(b1["close"]) < f(b1["open"])
        for k, _ in pos_walls
    )

    near_high = 0 <= high - spot <= 1.2 * atr
    strong_target = any(2 * atr <= k - spot <= 10 * atr and v > 0 and
                        100 * v / total_new >= 20
                        for k, v in new.items())
    neg_accel = any(0 < k - spot <= 4 * atr and v < 0 and
                    100 * v / total_new <= -10
                    for k, v in new.items())
    bull_structures: list[str] = []
    if coverage_ok and near_high and up_pos is not None and down_pos is not None and up_pos > 5 and down_pos < -5:
        bull_structures.append("A_gamma_forward_breakout")
    if near_high and strong_target and neg_accel:
        bull_structures.append("B_target_and_negative_acceleration")
    if coverage_ok and near_high and new[king] > 0 and king - spot > atr and up_neg is not None and up_neg > 5:
        bull_structures.append("C_positive_king_negative_expansion")
    if coverage_ok and spot - ref_30m > 1.5 * atr and new[king] < 0 and king - spot > atr and near_net is not None and near_net < -10:
        bull_structures.append("D_negative_gamma_momentum")
    if (coverage_ok and centroid is not None and old_centroid is not None
            and time(9, 35) <= clock <= time(10, 30)
            and centroid - spot > 2 * atr and centroid - old_centroid > 0.5 * atr):
        bull_structures.append("E_opening_centroid_forward")
    if reclaim_bull:
        bull_structures.append("F_positive_node_reclaim")

    near_low = 0 <= spot - session_low <= 1.2 * atr
    strong_down_target = any(2 * atr <= spot - k <= 10 * atr and v > 0 and
                             100 * v / total_new >= 20
                             for k, v in new.items())
    neg_down_accel = any(0 < spot - k <= 4 * atr and v < 0 and
                         100 * v / total_new <= -10
                         for k, v in new.items())
    bear_structures: list[str] = []
    if coverage_ok and near_low and down_pos is not None and up_pos is not None and down_pos > 5 and up_pos < -5:
        bear_structures.append("A_bear_gamma_downward_breakout")
    if near_low and strong_down_target and neg_down_accel:
        bear_structures.append("B_bear_target_and_negative_acceleration")
    if coverage_ok and near_low and new[king] > 0 and spot - king > atr and down_neg is not None and down_neg > 5:
        bear_structures.append("C_bear_positive_king_negative_expansion")
    if coverage_ok and ref_30m - spot > 1.5 * atr and new[king] < 0 and spot - king > atr and near_net is not None and near_net < -10:
        bear_structures.append("D_bear_negative_gamma_momentum")
    if (coverage_ok and centroid is not None and old_centroid is not None
            and time(9, 35) <= clock <= time(10, 30)
            and spot - centroid > 2 * atr and old_centroid - centroid > 0.5 * atr):
        bear_structures.append("E_bear_opening_centroid_downward")
    if reclaim_bear:
        bear_structures.append("F_bear_positive_node_reclaim")

    net_gex_ratio = sum(new.values()) / total_new
    last4 = bars[-4:]
    calm_4bar = (max(f(b["high"]) for b in last4) - min(f(b["low"]) for b in last4)) <= 2.5 * atr

    def _is_persistent_wall(strike: float, val: float) -> bool:
        if strike in old and old[strike] > 0:
            return val >= 0.65 * old[strike]
        return (100.0 * val / total_new >= 25.0) and (net_gex_ratio >= 0.25)

    major_pos_walls = [(k, v) for k, v in new.items() if v > 0 and 100 * v / total_new >= 20]
    sup_walls = [k for k, v in major_pos_walls if 0 <= spot - k <= 2.0 * atr and _is_persistent_wall(k, v)]
    res_walls = [k for k, v in major_pos_walls if 0 <= k - spot <= 2.0 * atr and _is_persistent_wall(k, v)]
    decayed_sup = [k for k, v in major_pos_walls if 0 <= spot - k <= 2.0 * atr and not _is_persistent_wall(k, v)]
    decayed_res = [k for k, v in major_pos_walls if 0 <= k - spot <= 2.0 * atr and not _is_persistent_wall(k, v)]
    bull_pin = (
        not bear_structures
        and net_gex_ratio >= 0.20
        and calm_4bar
        and bool(sup_walls)
        and min(f(b["close"]) for b in last4) >= max(sup_walls)
        and (not res_walls or spot - max(sup_walls) <= min(res_walls) - spot)
    )
    bear_pin = (
        not bull_structures
        and net_gex_ratio >= 0.20
        and calm_4bar
        and bool(res_walls)
        and max(f(b["close"]) for b in last4) <= min(res_walls)
        and (not sup_walls or min(res_walls) - spot <= spot - max(sup_walls))
    )
    if bull_pin:
        bull_structures.append("G_positive_gamma_support_defense")
    if bear_pin:
        bear_structures.append("G_bear_positive_gamma_resistance_defense")

    structures = bull_structures + bear_structures
    side = payload.get("side")

    if side == "PUT_CREDIT":
        if not bull_structures:
            if not coverage_ok:
                reasons.append("Top-node coverage below 80%; 30m structures A/C/D/E skipped and none of B/F/G passed")
            else:
                reasons.append("none of SPX structures A-G passed")
            if decayed_sup and net_gex_ratio >= 0.20 and calm_4bar:
                reasons.append("support positive GEX wall decayed (>35% vs 30m ago); skipped G wall defense")
        if bear_structures:
            reasons.append("conflicting bearish structures present")
        has_wall_defense_bull = (
            "G_positive_gamma_support_defense" in bull_structures
            or ("F_positive_node_reclaim" in bull_structures and net_gex_ratio >= 0.0)
        )
        if not has_wall_defense_bull and (spot < session_open or spot < session_vwap_proxy):
            reasons.append("spot below session open or VWAP proxy")
        down_neg_now = 100 * sum(-v for k, v in new.items() if k < spot and v < 0) / total_new
        if down_neg_now >= 30 and f(bars[-1]["close"]) < f(bars[-4]["close"]) - atr:
            reasons.append("negative gamma downside momentum risk")
        strong_pullback = f(b2["close"]) > f(b2["open"]) and f(b1["low"]) <= f(b2["high"]) and f(b1["close"]) >= f(b2["close"])
        support_hold = (
            f(b1["close"]) > f(b1["open"])
            and f(b1["close"]) >= b1_mid
            and f(b1["low"]) >= min(f(b3["low"]), f(b2["low"]))
            and f(b1["low"]) <= f(b2["high"])
        )
        pullback = strong_pullback or support_hold or reclaim_bull
        if not pullback:
            reasons.append("no completed pullback confirmation")
        box_bars = bars[-min(6, len(bars)):]
        box_hi = max(f(b["high"]) for b in box_bars)
        box_lo = min(f(b["low"]) for b in box_bars)
        box_rng = box_hi - box_lo
        if box_rng > 0 and len(bars) >= 3:
            box_ce = box_lo + 0.5 * box_rng
            if all(f(b["close"]) <= box_lo + 0.35 * box_rng for b in bars[-3:]) and f(b1["close"]) < box_ce:
                reasons.append("outer-35% downside absorption active (75.8% breakdown risk); wait for 50% C.E reclaim")
    elif side == "CALL_CREDIT":
        if bull_structures:
            reasons.append("bullish A-G permits only evaluated put credit candidates")
        elif not bear_structures:
            if not coverage_ok:
                reasons.append("Top-node coverage below 80%; 30m structures A/C/D/E skipped and none of bearish B/F/G passed")
            else:
                reasons.append("none of bearish SPX structures A-G passed")
            if decayed_res and net_gex_ratio >= 0.20 and calm_4bar:
                reasons.append("resistance positive GEX wall decayed (>35% vs 30m ago); skipped G wall defense")
        has_wall_defense_bear = (
            "G_bear_positive_gamma_resistance_defense" in bear_structures
            or ("F_bear_positive_node_reclaim" in bear_structures and net_gex_ratio >= 0.0)
        )
        if not has_wall_defense_bear and (spot > session_open or spot > session_vwap_proxy):
            reasons.append("spot above session open or VWAP proxy")
        up_neg_now = 100 * sum(-v for k, v in new.items() if k > spot and v < 0) / total_new
        if up_neg_now >= 30 and f(bars[-1]["close"]) > f(bars[-4]["close"]) + atr:
            reasons.append("negative gamma upside squeeze risk")
        strong_rejection = f(b2["close"]) < f(b2["open"]) and f(b1["high"]) >= f(b2["low"]) and f(b1["close"]) <= f(b2["close"])
        resistance_hold = (
            f(b1["close"]) < f(b1["open"])
            and f(b1["close"]) <= b1_mid
            and f(b1["high"]) <= max(f(b3["high"]), f(b2["high"]))
            and f(b1["high"]) >= f(b2["low"])
        )
        rejection = strong_rejection or resistance_hold or reclaim_bear
        if not rejection:
            reasons.append("no completed bearish retest confirmation")
        box_bars = bars[-min(6, len(bars)):]
        box_hi = max(f(b["high"]) for b in box_bars)
        box_lo = min(f(b["low"]) for b in box_bars)
        box_rng = box_hi - box_lo
        if box_rng > 0 and len(bars) >= 3:
            box_ce = box_lo + 0.5 * box_rng
            if all(f(b["close"]) >= box_lo + 0.65 * box_rng for b in bars[-3:]) and f(b1["close"]) > box_ce:
                reasons.append("outer-35% upside absorption active (75.8% breakout risk); wait for 50% C.E break")
    else:
        reasons.append("side must be PUT_CREDIT or CALL_CREDIT")

    raw_vix1d = payload.get("vix1d")
    vix1d_val = f(raw_vix1d) if raw_vix1d is not None else None
    atr_pct = atr / spot if spot > 0 else 0.0
    if (vix1d_val is not None and vix1d_val >= 25.0) or atr_pct >= 0.0028:
        reasons.append("high volatility expansion regime: credit spread paused")

    bar_dt_et = ts(bars[-1]["end_at"]).astimezone(ET)
    bar_clock = bar_dt_et.time()
    cut_h, cut_m = spx_vertical_entry_cutoff_hm(bar_dt_et.date())
    if bar_clock < time(10, 0) or bar_clock > time(cut_h, cut_m):
        reasons.append(f"entry window is 10:00-{cut_h:02d}:{cut_m:02d} ET")

    plan = None
    if not reasons:
        try:
            q = payload["quote"]
            if side == "PUT_CREDIT":
                if f(q["short_strike"]) >= min(f(b1["low"]), spot - atr):
                    raise InvalidData("short put is not below pullback low and one ATR")
            else:
                if f(q["short_strike"]) <= max(f(b1["high"]), spot + atr):
                    raise InvalidData("short call is not above rejection high and one ATR")
            plan = _quote_plan(q, f(payload["sleeve_equity_usd"]), float(payload.get("day_pnl_usd", 0)), now, side=side)
        except (KeyError, TypeError, ValueError) as exc:
            reasons.append(str(exc))

    if plan and not reasons:
        status = "CANDIDATE_PUT_CREDIT" if side == "PUT_CREDIT" else "CANDIDATE_CALL_CREDIT"
        chosen_side = side
    else:
        status = "NO_TRADE"
        chosen_side = None
    return Verdict(status, tuple(structures), tuple(reasons), atr, up_pos, down_pos, up_neg,
                   near_net, plan[0] if plan else 0, plan[1] if plan else None, chosen_side)


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail-closed SPX vertical signal evaluator")
    parser.add_argument("input_json", help="fixture of completed bars, snapshots, quote, sleeve")
    parser.add_argument("--as-of", help="ISO-8601 evaluation time for offline replay only")
    args = parser.parse_args()
    with open(args.input_json, encoding="utf-8") as handle:
        payload = json.load(handle)
    print(json.dumps(asdict(evaluate(payload, ts(args.as_of) if args.as_of else None)), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
