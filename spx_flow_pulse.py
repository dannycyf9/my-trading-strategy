"""Intraday causal 4-gate Ignition / Reversal Pulse Engine (Flow Pulse).

Pure-function causal scorer `calculate_flow_pulse(generations, analytics)` and
5-minute-bucket deduplicated `FlowEventTracker`, with optional Liq/Flex
microstructure resonance tiering (`★ REV_MICRO_CONFIRMED` / `⚠ CAUTION_CONFLICT`).

基于 SPX 0DTE 标定，换标的/换券商须重新观察。
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import nyse_close_hm
from spx_microstructure import (
    SAFETY_CODE as OBSERVATION_SAFETY,
    SAFETY_TEXT,
    evaluate_microstructure_resonance,
)

ET = ZoneInfo("America/New_York")

# ==============================================================================
# Top-level calibrated constants — 基于 SPX 0DTE 标定，换标的/换券商须重新观察
# ==============================================================================
WARMUP_MIN_SECONDS = 60.0
WARMUP_MIN_FRAMES = 2
FIRST_FRAME_JUMP_STRIP_PTS = 25.0

FAST_WINDOW_SECONDS = 60.0
FAST_WINDOW_TOLERANCE_SECONDS = 35.0
FAST_RESCALE_OVER_SECONDS = 90.0
FAST_BAND_PCT = 0.006  # spot ± 0.6%
ATM_5M_BAND_PCT = 0.004  # spot ± 0.4%
BAND_10M_PCT = 0.010  # spot ± 1.0%
SWEEP_LOOKBACK_SECONDS = 240.0
BID_TELEMETRY_LOOKBACK_SECONDS = 180.0
MIN_BAND_10M_CONTRACTS = 20

TAIL_SESSION_MINUTES = 60.0
NEAR_NODE_PCT = 0.0020  # <= 0.20%
NEAR_NODE_PTS = 5.0

BID_ASK_ASYM_RATIO = 1.2
BID_ASK_DIFF_MIN_USD = 120_000.0
BOUNCE_MIN_PTS = 1.5
COUNTER_TREND_MOVE_PTS = 4.0
TREND_ALIGNED_MOVE_PTS = 2.5

PULSE_BUCKET_MS = 300_000  # 5 minutes
MAX_EVENT_LOGS = 50
MAX_CHART_MARKERS = 400

OTM_MID_MIN_PCT = 0.0045
OTM_MID_MAX_PCT = 0.0110
OTM_NEW_CONTRACT_SKIP_USD = 25_000.0
OTM_MID_SURGE_USD = 35_000.0
OTM_SURGE_MULT = 2.0

FULL_TAPE_PARAMS = {
    "g1_ratio_full": 0.30,
    "g2_ratio_full": 0.17,
    "g2_d3m_full": 0.17,
    "inflect_min": 0.07,
    "g3_band_full": 0.22,
    "g4_near_node_ratio": 0.10,
}

SAMPLED_PARAMS = {
    "g1_ratio_full": 0.45,
    "g2_ratio_full": 0.25,
    "g2_d3m_full": 0.25,
    "inflect_min": 0.10,
    "g3_band_full": 0.35,
    "g4_near_node_ratio": 0.15,
}


def _parse_ts(ts: datetime | str | int | float) -> datetime:
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    if isinstance(ts, (int, float)):
        v = float(ts)
        if v > 1e12:
            v /= 1000.0
        return datetime.fromtimestamp(v, tz=timezone.utc)
    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _gen_ts(gen: dict[str, Any]) -> float:
    raw = gen.get("ts_sec")
    if raw is not None:
        return float(raw)
    raw = gen.get("ts_ms")
    if raw is not None:
        return float(raw) / 1000.0
    raw = gen.get("ts_utc") or gen.get("ts") or gen.get("timestamp")
    return _parse_ts(raw).timestamp()


def _gen_spot(gen: dict[str, Any]) -> float | None:
    raw = gen.get("spot") if gen.get("spot") is not None else gen.get("spot_usd")
    try:
        v = float(raw)
        return v if math.isfinite(v) and v > 0 else None
    except (TypeError, ValueError):
        return None


def _strip_contaminated_first_frame(gens: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop stale previous-close spot contamination in opening first frame."""
    if len(gens) < 2:
        return gens
    first = gens[0]
    if first.get("is_prev_close"):
        return gens[1:]
    s0 = _gen_spot(first)
    s1 = _gen_spot(gens[1])
    if s0 is None or s1 is None:
        return gens[1:] if s0 is None else gens
    t1_et = datetime.fromtimestamp(_gen_ts(gens[1]), tz=timezone.utc).astimezone(ET)
    # Near market open (09:30-09:40 ET), strip jump > 25pt or > 0.5% vs frame 1
    if (t1_et.hour == 9 and t1_et.minute <= 40) and abs(s0 - s1) > max(FIRST_FRAME_JUMP_STRIP_PTS, 0.005 * s1):
        return gens[1:]
    return gens


def _normalize_side(side: Any) -> str:
    s = str(side or "").strip().upper()
    if s in ("A", "AA", "ASK", "AT_ASK", "ABOVE_ASK", "BUY"):
        return "ASK"
    if s in ("B", "BB", "BID", "AT_BID", "BELOW_BID", "SELL"):
        return "BID"
    return "MID"


def _aggregate_band_metrics(
    gens: list[dict[str, Any]],
    t_end: float,
    spot_now: float,
) -> dict[str, Any]:
    """Aggregate causal trade windows from generation frames up to `t_end`."""
    # Gate 1: fast 60s window inside spot ± 0.6%, 35s tolerance, linear rescale if >90s
    fast_trades: list[tuple[float, dict[str, Any]]] = []
    trades_5m_fast_band: list[tuple[float, dict[str, Any]]] = []
    atm_5m_trades_now: list[dict[str, Any]] = []
    atm_5m_trades_3m_ago: list[dict[str, Any]] = []
    band_10m_trades: list[dict[str, Any]] = []
    sweep_trades: list[dict[str, Any]] = []
    bid_3m_trades: list[dict[str, Any]] = []
    wing_cur_5m: list[dict[str, Any]] = []
    wing_prev_5m: list[dict[str, Any]] = []
    wing_first_seen_in_5m: dict[str, float] = {}

    t_3m_ago = t_end - 180.0
    for g in gens:
        gt = _gen_ts(g)
        if gt > t_end + 1e-6:
            continue
        for tr in g.get("trades") or []:
            tr_ts = _parse_ts(tr["ts_utc"]).timestamp() if tr.get("ts_utc") else gt
            if tr_ts > t_end + 1e-6:
                continue
            try:
                strike = float(tr["strike"])
                prem = float(tr.get("premium_usd") or 0.0)
                cts = float(tr.get("contracts") or 0.0)
            except (KeyError, TypeError, ValueError):
                continue
            right = str(tr.get("right") or "").strip().upper()
            if right not in ("C", "P") or strike <= 0 or spot_now <= 0:
                continue
            dist_pct = abs(strike - spot_now) / spot_now
            item = {
                "ts": tr_ts,
                "right": right,
                "strike": strike,
                "side": _normalize_side(tr.get("side")),
                "prem": prem,
                "cts": cts,
                "has_sweep": bool(tr.get("has_sweep")),
                "symbol": str(tr.get("contract_symbol") or f"{right}_{strike}"),
                "near_wall": bool(tr.get("near_wall")),
            }

            if (t_end - (FAST_WINDOW_SECONDS + FAST_WINDOW_TOLERANCE_SECONDS)) <= tr_ts <= t_end and dist_pct <= FAST_BAND_PCT:
                fast_trades.append((tr_ts, item))
            if (t_end - 300.0) <= tr_ts <= t_end and dist_pct <= FAST_BAND_PCT:
                trades_5m_fast_band.append((tr_ts, item))

            if (t_end - 300.0) <= tr_ts <= t_end and dist_pct <= ATM_5M_BAND_PCT:
                atm_5m_trades_now.append(item)
            if (t_3m_ago - 300.0) <= tr_ts <= t_3m_ago and dist_pct <= ATM_5M_BAND_PCT:
                atm_5m_trades_3m_ago.append(item)

            if (t_end - 600.0) <= tr_ts <= t_end and dist_pct <= BAND_10M_PCT:
                band_10m_trades.append(item)

            if (t_end - SWEEP_LOOKBACK_SECONDS) <= tr_ts <= t_end:
                sweep_trades.append(item)
            if (t_end - BID_TELEMETRY_LOOKBACK_SECONDS) <= tr_ts <= t_end:
                bid_3m_trades.append(item)

            # OTM wing telemetry
            if dist_pct >= OTM_MID_MIN_PCT:
                if (t_end - 300.0) <= tr_ts <= t_end:
                    wing_cur_5m.append({**item, "dist_pct": dist_pct})
                    if item["symbol"] not in wing_first_seen_in_5m:
                        wing_first_seen_in_5m[item["symbol"]] = prem
                elif (t_end - 600.0) <= tr_ts < (t_end - 300.0):
                    wing_prev_5m.append({**item, "dist_pct": dist_pct})

    # Compute fast 60s strictly inside 60s first, or expand with tolerance (<= 95s)
    strict_60 = [x for ts, x in fast_trades if ts >= (t_end - FAST_WINDOW_SECONDS)]
    if strict_60:
        fast_used = strict_60
        span_sec = FAST_WINDOW_SECONDS
    elif fast_trades:
        fast_used = [x for _, x in fast_trades]
        min_ts = min(ts for ts, _ in fast_trades)
        span_sec = max(FAST_WINDOW_SECONDS, t_end - min_ts)
    else:
        fast_used = []
        span_sec = FAST_WINDOW_SECONDS

    rescale = (FAST_WINDOW_SECONDS / span_sec) if span_sec > FAST_RESCALE_OVER_SECONDS else 1.0

    def _dir_prem(it: dict[str, Any]) -> tuple[float, float]:
        """Return (signed_bull_prem, classified_abs_prem)."""
        if it["side"] == "ASK":
            return (it["prem"] if it["right"] == "C" else -it["prem"]), it["prem"]
        if it["side"] == "BID":
            return (-it["prem"] if it["right"] == "C" else it["prem"]), it["prem"]
        return 0.0, 0.0

    fast_net = sum(_dir_prem(x)[0] for x in fast_used) * rescale
    fast_class = sum(_dir_prem(x)[1] for x in fast_used) * rescale
    fast_ratio = (fast_net / fast_class) if fast_class > 0 else 0.0
    fast_cts = sum(x["cts"] for x in fast_used) * rescale

    cts_5m = sum(x["cts"] for _, x in trades_5m_fast_band)
    avg_60s_rate = cts_5m / 5.0
    vol_accel = (fast_cts / avg_60s_rate) if avg_60s_rate > 0 else (1.0 if fast_cts > 0 else 0.0)

    def _ratio_5m(items: list[dict[str, Any]]) -> float:
        net = sum(_dir_prem(x)[0] for x in items)
        cls = sum(_dir_prem(x)[1] for x in items)
        return (net / cls) if cls > 0 else 0.0

    ratio_5m_now = _ratio_5m(atm_5m_trades_now)
    ratio_5m_3m_ago = _ratio_5m(atm_5m_trades_3m_ago)
    signed_ratio_delta_3m = ratio_5m_now - ratio_5m_3m_ago

    bull_10m_cts = 0.0
    bear_10m_cts = 0.0
    for x in band_10m_trades:
        if x["side"] == "ASK":
            if x["right"] == "C":
                bull_10m_cts += x["cts"]
            else:
                bear_10m_cts += x["cts"]
        elif x["side"] == "BID":
            if x["right"] == "P":
                bull_10m_cts += x["cts"]
            else:
                bear_10m_cts += x["cts"]
    tot_10m = bull_10m_cts + bear_10m_cts
    band_imb = ((bull_10m_cts - bear_10m_cts) / tot_10m) if tot_10m >= MIN_BAND_10M_CONTRACTS else 0.0

    c_sweep_strikes = {x["strike"] for x in sweep_trades if x["has_sweep"] and x["side"] == "ASK" and x["right"] == "C"}
    p_sweep_strikes = {x["strike"] for x in sweep_trades if x["has_sweep"] and x["side"] == "ASK" and x["right"] == "P"}
    c_bid_sweeps = {x["strike"] for x in bid_3m_trades if x["has_sweep"] and x["side"] == "BID" and x["right"] == "C"}
    p_bid_sweeps = {x["strike"] for x in bid_3m_trades if x["has_sweep"] and x["side"] == "BID" and x["right"] == "P"}
    c_near_wall_bid = sum(1 for x in bid_3m_trades if x["side"] == "BID" and x["right"] == "C" and x["near_wall"])
    p_near_wall_bid = sum(1 for x in bid_3m_trades if x["side"] == "BID" and x["right"] == "P" and x["near_wall"])

    d3_call_buy = sum(x["prem"] for x in bid_3m_trades if x["right"] == "C" and x["side"] == "ASK")
    d3_call_sell = sum(x["prem"] for x in bid_3m_trades if x["right"] == "C" and x["side"] == "BID")
    d3_put_buy = sum(x["prem"] for x in bid_3m_trades if x["right"] == "P" and x["side"] == "ASK")
    d3_put_sell = sum(x["prem"] for x in bid_3m_trades if x["right"] == "P" and x["side"] == "BID")

    return {
        "fast_net_60s": fast_net,
        "fast_classified_60s": fast_class,
        "fast_ratio": fast_ratio,
        "vol_accel": vol_accel,
        "ratio_5m": ratio_5m_now,
        "ratio_5m_3m_ago": ratio_5m_3m_ago,
        "signed_ratio_delta_3m": signed_ratio_delta_3m,
        "bull_10m_cts": bull_10m_cts,
        "bear_10m_cts": bear_10m_cts,
        "band_imb": band_imb,
        "c_sweeps": len(c_sweep_strikes),
        "p_sweeps": len(p_sweep_strikes),
        "bid_sweep_c": len(c_bid_sweeps),
        "bid_sweep_p": len(p_bid_sweeps),
        "near_wall_bid_c": c_near_wall_bid,
        "near_wall_bid_p": p_near_wall_bid,
        "d3_call_buy": d3_call_buy,
        "d3_call_sell": d3_call_sell,
        "d3_put_buy": d3_put_buy,
        "d3_put_sell": d3_put_sell,
        "wing_cur_5m": wing_cur_5m,
        "wing_prev_5m": wing_prev_5m,
        "wing_first_seen_in_5m": wing_first_seen_in_5m,
    }


def _compute_otm_wing_telemetry(
    agg: dict[str, Any],
    short_gamma: bool,
) -> dict[str, Any]:
    """Compute read-only OTM wing telemetry without affecting main 4-gate score."""
    cur = agg.get("wing_cur_5m") or []
    prev = agg.get("wing_prev_5m") or []
    seen = agg.get("wing_first_seen_in_5m") or {}
    if not cur and not prev:
        return {"tags": [], "put_panic_warning": False}

    def _sum_side(items: list[dict[str, Any]], right: str, far: bool, *, skip_first_large: bool) -> tuple[float, float]:
        buy = 0.0
        sell = 0.0
        for x in items:
            if x["right"] != right:
                continue
            d = x["dist_pct"]
            in_band = (d > OTM_MID_MAX_PCT) if far else (OTM_MID_MIN_PCT <= d <= OTM_MID_MAX_PCT)
            if not in_band:
                continue
            if skip_first_large and seen.get(x["symbol"], 0.0) >= OTM_NEW_CONTRACT_SKIP_USD and x["prem"] == seen.get(x["symbol"]):
                continue
            if x["side"] == "ASK":
                buy += x["prem"]
            elif x["side"] == "BID":
                sell += x["prem"]
        return buy, buy - sell

    c_mid_cur, c_mid_net = _sum_side(cur, "C", False, skip_first_large=True)
    c_mid_prev, _ = _sum_side(prev, "C", False, skip_first_large=False)
    p_mid_cur, p_mid_net = _sum_side(cur, "P", False, skip_first_large=True)
    p_mid_prev, _ = _sum_side(prev, "P", False, skip_first_large=False)
    p_far_cur, _ = _sum_side(cur, "P", True, skip_first_large=True)
    p_far_prev, _ = _sum_side(prev, "P", True, skip_first_large=False)

    c_mult = c_mid_cur / max(c_mid_prev, 1_000.0)
    p_mult = p_mid_cur / max(p_mid_prev, 1_000.0)
    p_far_mult = p_far_cur / max(p_far_prev, 1_000.0)

    tags: list[str] = []
    if c_mult >= OTM_SURGE_MULT and c_mid_cur >= OTM_MID_SURGE_USD and c_mid_net > 0:
        tags.append("rally_otm_confirm")
    if p_mult >= OTM_SURGE_MULT and p_mid_cur >= OTM_MID_SURGE_USD and p_mid_net > 0:
        if short_gamma:
            tags.append("selloff_neg_gex")
        else:
            tags.append("bottom_mid_otm_accum")
    put_panic = bool(p_far_mult >= OTM_SURGE_MULT and p_far_cur >= OTM_MID_SURGE_USD)
    if put_panic:
        tags.append("put_panic_warning")
    return {"tags": tags, "put_panic_warning": put_panic}


def calculate_flow_pulse(
    generations: list[dict[str, Any]],
    analytics: dict[str, Any] | None = None,
    *,
    micro_state: Any = None,
) -> dict[str, Any]:
    """Evaluate causal 4-gate Flow Pulse signal from chronological generations."""
    an = analytics or {}
    if not generations:
        return {"state": "WARMING", "reason": "empty_generations", "safety": SAFETY_TEXT, "safety_code": OBSERVATION_SAFETY}

    cleaned = sorted(_strip_contaminated_first_frame(list(generations)), key=_gen_ts)
    if len(cleaned) < WARMUP_MIN_FRAMES:
        return {"state": "WARMING", "reason": "insufficient_frames", "safety": SAFETY_TEXT, "safety_code": OBSERVATION_SAFETY}

    t0 = _gen_ts(cleaned[0])
    t_now = _gen_ts(cleaned[-1])
    if (t_now - t0) < WARMUP_MIN_SECONDS:
        return {"state": "WARMING", "reason": "warmup_under_60s", "safety": SAFETY_TEXT, "safety_code": OBSERVATION_SAFETY}

    spot = _gen_spot(cleaned[-1])
    if spot is None:
        return {"state": "WARMING", "reason": "missing_spot", "safety": SAFETY_TEXT, "safety_code": OBSERVATION_SAFETY}

    ts_utc = datetime.fromtimestamp(t_now, tz=timezone.utc)
    et_dt = ts_utc.astimezone(ET)
    ch, cm = nyse_close_hm(et_dt.date())
    close_dt = et_dt.replace(hour=ch, minute=cm, second=0, microsecond=0)
    mins_to_close = (close_dt - et_dt).total_seconds() / 60.0
    tail_session = mins_to_close <= TAIL_SESSION_MINUTES

    full_tape_active = bool(an.get("full_tape_active", cleaned[-1].get("full_tape_active", True)))
    params = FULL_TAPE_PARAMS if full_tape_active else SAMPLED_PARAMS

    # Allow structured pre-aggregated snapshot fields on latest frame OR aggregate raw trades
    agg = _aggregate_band_metrics(cleaned, t_now, spot)
    latest_pre = cleaned[-1].get("metrics") or {}
    for k, v in latest_pre.items():
        if v is not None:
            agg[k] = v

    fast_net_60s = float(agg["fast_net_60s"])
    fast_ratio = float(agg["fast_ratio"])
    vol_accel = float(agg["vol_accel"])
    ratio_5m = float(agg["ratio_5m"])
    signed_ratio_delta_3m = float(agg["signed_ratio_delta_3m"])
    band_imb = float(agg["band_imb"])
    c_sweeps = int(agg["c_sweeps"])
    p_sweeps = int(agg["p_sweeps"])

    # Window displacement & 5m extreme bounce
    spots_all = [s for s in (_gen_spot(g) for g in cleaned) if s is not None]
    anchor_spot = float(an["anchor_spot"]) if an.get("anchor_spot") is not None else spots_all[0]
    spot_move_window = float(an["spot_move_window"]) if an.get("spot_move_window") is not None else (spot - anchor_spot)

    spots_5m = [s for g in cleaned if _gen_ts(g) >= (t_now - 300.0) for s in (_gen_spot(g),) if s is not None] or [spot]
    bounce_up = max(0.0, spot - min(spots_5m))
    bounce_down = max(0.0, max(spots_5m) - spot)
    if an.get("bounce_up") is not None:
        bounce_up = float(an["bounce_up"])
    if an.get("bounce_down") is not None:
        bounce_down = float(an["bounce_down"])

    net_gex = float(an.get("net_gex") or 0.0)
    short_gamma = bool(an.get("short_gamma")) if an.get("short_gamma") is not None else (net_gex < 0.0)

    ticker_name = str(an.get("ticker") or "SPX").strip().upper()
    if an.get("point_scale") is not None:
        ps = max(0.005, min(1.0, float(an["point_scale"])))
    elif ticker_name == "SPX":
        ps = 1.0
    else:
        ps = max(0.005, min(1.0, spot / 7400.0))

    top3_nodes = [float(x) for x in (an.get("top3_nodes") or []) if x is not None]
    min_node_dist = min((abs(spot - n) for n in top3_nodes), default=None)
    near_top3_node = bool(min_node_dist is not None and (min_node_dist / spot) <= NEAR_NODE_PCT)
    near_node_5pt = bool(min_node_dist is not None and min_node_dist <= (NEAR_NODE_PTS * ps))

    # ---- Gate 1: fast_30s (max 30) ----
    def _g1_score(side: str) -> int:
        aligned_net = fast_net_60s if side == "C" else -fast_net_60s
        aligned_ratio = fast_ratio if side == "C" else -fast_ratio
        if aligned_net <= 0 or aligned_ratio <= 0:
            return 0
        ratio_pts = min(16, round(min(aligned_ratio, params["g1_ratio_full"]) / params["g1_ratio_full"] * 16))
        if aligned_net >= 150_000.0:
            amt_pts = 8
        elif aligned_net >= 60_000.0:
            amt_pts = 5
        elif aligned_net >= 20_000.0:
            amt_pts = 3
        else:
            amt_pts = 1
        if vol_accel >= 1.50:
            acc_pts = 6
        elif vol_accel >= 1.15:
            acc_pts = 4
        elif vol_accel >= 0.90:
            acc_pts = 2
        else:
            acc_pts = 0
        return min(30, ratio_pts + amt_pts + acc_pts)

    g1_c = _g1_score("C")
    g1_p = _g1_score("P")

    # ---- Gate 2: atm_5m + 3m inflection (max 25) ----
    static_cap = 5 if tail_session else 11

    def _g2_score(side: str) -> int:
        ar5 = ratio_5m if side == "C" else -ratio_5m
        ad3 = signed_ratio_delta_3m if side == "C" else -signed_ratio_delta_3m
        static_pts = min(static_cap, round(min(max(0.0, ar5), params["g2_ratio_full"]) / params["g2_ratio_full"] * static_cap)) if ar5 > 0 else 0
        delta_pts = min(14, round(min(max(0.0, ad3), params["g2_d3m_full"]) / params["g2_d3m_full"] * 14)) if ad3 > 0 else 0
        return min(25, static_pts + delta_pts)

    g2_c = _g2_score("C")
    g2_p = _g2_score("P")

    # ---- Gate 3: band_10m (max 25) ----
    def _g3_score(side: str) -> int:
        ab = band_imb if side == "C" else -band_imb
        if ab <= 0:
            return 0
        return min(25, round(min(ab, params["g3_band_full"]) / params["g3_band_full"] * 25))

    g3_c = _g3_score("C")
    g3_p = _g3_score("P")

    # ---- Gate 4: structure_sweep / bid confirm / gamma / key node (max 20) ----
    d3_call_sell = float(agg["d3_call_sell"])
    d3_call_buy = float(agg["d3_call_buy"])
    d3_put_sell = float(agg["d3_put_sell"])
    d3_put_buy = float(agg["d3_put_buy"])
    bid_sweep_c = int(agg.get("bid_sweep_c", 0))
    bid_sweep_p = int(agg.get("bid_sweep_p", 0))
    near_wall_bid_c = int(agg.get("near_wall_bid_c", 0))
    near_wall_bid_p = int(agg.get("near_wall_bid_p", 0))

    bear_bid_cond = (d3_call_sell > BID_ASK_ASYM_RATIO * d3_call_buy) and (
        (d3_call_sell - d3_call_buy) >= BID_ASK_DIFF_MIN_USD or bid_sweep_c >= 2 or near_wall_bid_c >= 1
    )
    bear_bid_ask_confirm = bool(bear_bid_cond and (d3_put_buy > 0 or fast_net_60s < 0))

    bull_bid_cond = (d3_put_sell > BID_ASK_ASYM_RATIO * d3_put_buy) and (
        (d3_put_sell - d3_put_buy) >= BID_ASK_DIFF_MIN_USD or bid_sweep_p >= 2 or near_wall_bid_p >= 1
    )
    bull_bid_safe = bool(
        bull_bid_cond
        and d3_call_buy > 0
        and fast_net_60s > 0
        and ((not short_gamma) or bounce_up >= (BOUNCE_MIN_PTS * ps))
    )

    def _sweep_base(cnt: int) -> int:
        if cnt >= 3:
            return 10
        if cnt == 2:
            return 7
        if cnt == 1:
            return 3
        return 0

    g4_c = _sweep_base(c_sweeps)
    if fast_net_60s > 0:
        if bull_bid_safe:
            g4_c += 6
        if short_gamma:
            g4_c += 5
        if near_top3_node and abs(fast_ratio) >= params["g4_near_node_ratio"]:
            g4_c += 5
    g4_c = min(20, g4_c)

    g4_p = _sweep_base(p_sweeps)
    if fast_net_60s < 0:
        if bear_bid_ask_confirm:
            g4_p += 7
        if short_gamma:
            g4_p += 5
        if near_top3_node and abs(fast_ratio) >= params["g4_near_node_ratio"]:
            g4_p += 5
    g4_p = min(20, g4_p)

    score_call = g1_c + g2_c + g3_c + g4_c
    score_put = g1_p + g2_p + g3_p + g4_p

    if score_call >= score_put:
        lead_side = "C"
        lead_score = score_call
        opp_score = score_put
        g_lead = (g1_c, g2_c, g3_c, g4_c)
        g_opp = (g1_p, g2_p, g3_p, g4_p)
        lead_sweeps = c_sweeps
        bounce_pts = bounce_up
        lead_delta_3m = signed_ratio_delta_3m
        fast_agrees = fast_net_60s > 0
    else:
        lead_side = "P"
        lead_score = score_put
        opp_score = score_call
        g_lead = (g1_p, g2_p, g3_p, g4_p)
        g_opp = (g1_c, g2_c, g3_c, g4_c)
        lead_sweeps = p_sweeps
        bounce_pts = bounce_down
        lead_delta_3m = -signed_ratio_delta_3m
        fast_agrees = fast_net_60s < 0

    margin = abs(score_call - score_put)
    aligned_gates = sum(
        1 for gl, go, gm in zip(g_lead, g_opp, (30, 25, 25, 20))
        if gl >= 0.40 * gm and gl > go
    )

    counter_trend = (
        (lead_side == "C" and spot_move_window <= -(COUNTER_TREND_MOVE_PTS * ps))
        or (lead_side == "P" and spot_move_window >= (COUNTER_TREND_MOVE_PTS * ps))
    )
    trend_aligned = (
        (lead_side == "C" and spot_move_window >= (TREND_ALIGNED_MOVE_PTS * ps))
        or (lead_side == "P" and spot_move_window <= -(TREND_ALIGNED_MOVE_PTS * ps))
    )
    inflecting = lead_delta_3m >= params["inflect_min"]

    g1_lead, g2_lead, g3_lead, g4_lead = g_lead
    g1_opp, g2_opp, g3_opp, g4_opp = g_opp

    state = "NEUTRAL"
    reason_tag: str | None = None
    fast_pivot_used = False

    if counter_trend:
        fresh_reversal = (g3_opp > g3_lead) or (g3_lead <= 8) or (abs(signed_ratio_delta_3m) >= 0.40)
        fast_rev_confirmed = False
        fast_rev_watch = False
        if g3_opp > g3_lead:
            bid_rev_bonus = 8 if (lead_side == "P" and bear_bid_ask_confirm) else (6 if (lead_side == "C" and bull_bid_safe) else 0)
            fast_rev_lead = g1_lead + g2_lead + g4_lead + bid_rev_bonus
            fast_rev_opp = g1_opp + g2_opp + g4_opp
            fast_rev_margin = fast_rev_lead - fast_rev_opp
            has_anchor = (bid_rev_bonus > 0) or (lead_sweeps >= 1) or near_node_5pt
            if fast_rev_lead >= 46 and fast_rev_margin >= 16 and g1_lead >= 18 and has_anchor:
                fast_rev_confirmed = True
            elif fast_rev_lead >= 36 and fast_rev_margin >= 10:
                fast_rev_watch = True

        if fast_agrees and inflecting and bounce_pts >= (BOUNCE_MIN_PTS * ps):
            if fresh_reversal and ((lead_score >= 60 and margin >= 18) or fast_rev_confirmed):
                state = "REVERSAL_CONFIRMED"
                fast_pivot_used = fast_rev_confirmed and not (lead_score >= 60 and margin >= 18)
            elif not fresh_reversal and ((lead_score >= 60 and margin >= 18) or fast_rev_confirmed):
                state = "REVERSAL_WATCH"
                reason_tag = "late_reversal_10m_saturated"
            elif (lead_score >= 46 and margin >= 12) or fast_rev_watch:
                state = "REVERSAL_WATCH"
        elif fast_agrees and ((lead_score >= 46 and margin >= 12) or fast_rev_watch):
            state = "REVERSAL_WATCH"
    else:
        overextended_call_chase = (lead_side == "C") and (
            spot_move_window >= (10.0 * ps) or (spot_move_window >= (9.0 * ps) and (not short_gamma or tail_session))
        )
        put_breakdown_ok = (lead_side != "P") or short_gamma or (spot_move_window <= (-6.0 * ps))
        if (
            lead_score >= 65
            and margin >= 20
            and aligned_gates >= 3
            and not overextended_call_chase
            and put_breakdown_ok
            and (trend_aligned or (short_gamma and vol_accel >= 1.15 and lead_sweeps >= 2))
        ):
            state = "TREND_IGNITION"
        elif overextended_call_chase and lead_score >= 50:
            state = "TREND_WATCH"
            reason_tag = "overextended_call_chase_suppressed"
        elif not put_breakdown_ok and lead_score >= 50:
            state = "TREND_WATCH"
            reason_tag = "positive_gamma_shallow_put_blocked"
        elif lead_score >= 50 and margin >= 14 and aligned_gates >= 2:
            state = "TREND_WATCH"

    # Branch C: Microstructure resonance tiering
    resonance_tier = "STANDARD"
    resonance_detail: dict[str, Any] = {"alignment": "neutral", "flex_crowded": False, "iv_crush_tailwind": False, "matched_signals": []}
    if state in ("TREND_IGNITION", "REVERSAL_CONFIRMED"):
        resonance_detail = evaluate_microstructure_resonance(micro_state, ts_utc, lead_side)
        before_1030_et = (et_dt.hour, et_dt.minute) < (10, 30)
        is_conflict = (
            resonance_detail["alignment"] == "opposed"
            or (state == "REVERSAL_CONFIRMED" and before_1030_et)
            or (state == "TREND_IGNITION" and tail_session and resonance_detail["flex_crowded"])
            or (state == "TREND_IGNITION" and lead_side == "C" and spot_move_window >= (7.0 * ps))
        )
        if is_conflict:
            resonance_tier = "CAUTION_CONFLICT"
        elif state == "REVERSAL_CONFIRMED" and resonance_detail["alignment"] == "aligned":
            resonance_tier = "REV_MICRO_CONFIRMED"
        else:
            resonance_tier = "STANDARD"

    otm_telemetry = _compute_otm_wing_telemetry(agg, short_gamma)
    direction = "BULL" if lead_side == "C" else "BEAR"

    return {
        "state": state,
        "direction": direction,
        "lead_side": lead_side,
        "lead_score": lead_score,
        "opp_score": opp_score,
        "margin": margin,
        "aligned_gates": aligned_gates,
        "score_call": score_call,
        "score_put": score_put,
        "gates": {
            "g1_call": g1_c, "g1_put": g1_p,
            "g2_call": g2_c, "g2_put": g2_p,
            "g3_call": g3_c, "g3_put": g3_p,
            "g4_call": g4_c, "g4_put": g4_p,
            "lead": {"g1": g1_lead, "g2": g2_lead, "g3": g3_lead, "g4": g4_lead},
        },
        "resonance_tier": resonance_tier,
        "resonance_detail": resonance_detail,
        "reason_tag": reason_tag,
        "fast_pivot_used": fast_pivot_used,
        "counter_trend": counter_trend,
        "trend_aligned": trend_aligned,
        "inflecting": inflecting,
        "bounce_pts": round(bounce_pts, 2),
        "spot": round(spot, 2),
        "spot_move_window": round(spot_move_window, 2),
        "short_gamma": short_gamma,
        "tail_session": tail_session,
        "full_tape_active": full_tape_active,
        "fast_net_60s": round(fast_net_60s, 2),
        "fast_ratio": round(fast_ratio, 4),
        "vol_accel": round(vol_accel, 3),
        "ratio_5m": round(ratio_5m, 4),
        "signed_ratio_delta_3m": round(signed_ratio_delta_3m, 4),
        "band_imb": round(band_imb, 4),
        "c_sweeps": c_sweeps,
        "p_sweeps": p_sweeps,
        "bear_bid_ask_confirm": bear_bid_ask_confirm,
        "bull_bid_safe": bull_bid_safe,
        "otm_telemetry": otm_telemetry,
        "ts_utc": ts_utc.isoformat(),
        "ts_ms": int(t_now * 1000),
        "et_time": et_dt.strftime("%H:%M:%S"),
        "safety": SAFETY_TEXT,
        "safety_code": OBSERVATION_SAFETY,
    }


@dataclass
class FlowEventTracker:
    """5-minute bucket deduplicator for Flow Pulse ignition & reversal markers."""

    session_date_et: str | None = field(default=None, init=False)
    logs: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=MAX_EVENT_LOGS), init=False)
    markers: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=MAX_CHART_MARKERS), init=False)
    _seen_buckets: set[tuple[int, str, str]] = field(default_factory=set, init=False)

    def reset(self, session_date_et: str | None = None) -> None:
        self.session_date_et = session_date_et
        self.logs.clear()
        self.markers.clear()
        self._seen_buckets.clear()

    def record(self, pulse: dict[str, Any]) -> dict[str, Any] | None:
        """Record pulse if it is a new (5m bucket, state, direction) confirmed event."""
        state = pulse.get("state")
        if state not in ("TREND_IGNITION", "REVERSAL_CONFIRMED"):
            return None
        ts_ms = int(pulse.get("ts_ms") or 0)
        if ts_ms <= 0:
            return None
        et_dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(ET)
        sess = et_dt.date().isoformat()
        if self.session_date_et is not None and self.session_date_et != sess:
            self.reset(sess)
        else:
            self.session_date_et = sess

        bucket_id = ts_ms // PULSE_BUCKET_MS
        direction = str(pulse.get("direction") or "BULL")
        key = (bucket_id, str(state), direction)
        if key in self._seen_buckets:
            return None
        self._seen_buckets.add(key)

        tier = str(pulse.get("resonance_tier") or "STANDARD")
        tier_icon = "★" if tier == "REV_MICRO_CONFIRMED" else ("⚠" if tier == "CAUTION_CONFLICT" else "")
        if state == "TREND_IGNITION":
            prefix = "⚡ 多头点火" if direction == "BULL" else "⚡ 空头点火"
        else:
            prefix = "↺ 多头反转" if direction == "BULL" else "↺ 空头反转"
        label = f"{prefix}{' ' + tier_icon if tier_icon else ''}".strip()

        sound = "double" if tier == "REV_MICRO_CONFIRMED" else ("none" if tier == "CAUTION_CONFLICT" else "single")
        entry = {
            "event_id": f"pulse-{bucket_id}-{state}-{direction}",
            "ts_ms": ts_ms,
            "ts_utc": pulse.get("ts_utc"),
            "et_time": et_dt.strftime("%H:%M:%S"),
            "session_date_et": sess,
            "bucket_id": bucket_id,
            "state": state,
            "direction": direction,
            "lead_side": pulse.get("lead_side"),
            "lead_score": pulse.get("lead_score"),
            "margin": pulse.get("margin"),
            "gates": pulse.get("gates"),
            "spot": pulse.get("spot"),
            "resonance_tier": tier,
            "label": label,
            "sound": sound,
            "safety": SAFETY_TEXT,
            "safety_code": OBSERVATION_SAFETY,
        }
        self.logs.append(entry)
        self.markers.append(entry)
        return entry
