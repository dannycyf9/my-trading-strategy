"""Causal chart overlays & structure diagnostics for Multi-Ticker Nightwatch Desk.

Pure Python 3.14 stdlib module computing:
  1) Intraday VWAP & ±1σ bands (volume-weighted for equities/ETFs, Flow-VWAP/TWAP for SPX)
  2) Causal ICT structures (IBH/IBL, Gap Mid, FVG + mitigation tracking, BSL/SSL sweeps, Killzones)
  3) GEX Magnet & 3D dealer structure diagnostics
  4) Cumulative Net Call-Put premium curve & session flow totals
  5) GEX/VEX 2D Heatmap slicing around spot
  6) Multi-timeframe candle aggregation (5m / 15m)

Safety: OBSERVATION_ONLY — strictly causal (no future bars used).
"""

from __future__ import annotations

import math
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_early_close

ET = ZoneInfo("America/New_York")


def aggregate_candles(bars_1m: list[dict[str, Any]], step_sec: int) -> list[dict[str, Any]]:
    """Aggregate ascending 1m OHLC(V) bars into `step_sec` buckets (e.g. 300s / 900s)."""
    if step_sec <= 60:
        return [dict(b) for b in bars_1m]
    buckets: dict[int, dict[str, Any]] = {}
    for b in sorted(bars_1m, key=lambda x: int(x["time"])):
        t = int(b["time"])
        bt = t - (t % step_sec)
        vol = float(b.get("volume") or 0.0)
        cur = buckets.get(bt)
        if cur is None:
            buckets[bt] = {
                "time": bt,
                "open": float(b["open"]),
                "high": float(b["high"]),
                "low": float(b["low"]),
                "close": float(b["close"]),
                "volume": vol,
            }
        else:
            cur["high"] = max(cur["high"], float(b["high"]))
            cur["low"] = min(cur["low"], float(b["low"]))
            cur["close"] = float(b["close"])
            cur["volume"] += vol
    return [buckets[k] for k in sorted(buckets)]


def compute_vwap_bands(
    bars_1m: list[dict[str, Any]],
    flow_bars_1m: list[dict[str, Any]] | None = None,
    *,
    is_index: bool = False,
) -> dict[str, Any]:
    """Compute strictly causal intraday VWAP & ±1σ bands.

    - Equities/ETFs with volume: exact volume-weighted VWAP (`VOLUME_VWAP`).
    - Cash index (SPX without volume): weights by option premium flow (`FLOW_VWAP`)
      if matching flow bars exist, otherwise equal-weight (`TWAP`).
    """
    if not bars_1m:
        return {"basis": "NONE", "label": "无K线", "series": []}

    ordered = sorted(bars_1m, key=lambda x: int(x["time"]))
    has_vol = (not is_index) and any((b.get("volume") or 0.0) > 0 for b in ordered)
    flow_by_t = {
        int(fb["time"]): max(0.0, float(fb.get("call_premium_usd") or 0.0) + float(fb.get("put_premium_usd") or 0.0))
        for fb in (flow_bars_1m or [])
        if fb.get("time") is not None
    }
    has_flow_weights = (not has_vol) and any(flow_by_t.get(int(b["time"]), 0.0) > 0 for b in ordered)

    if has_vol:
        basis = "VOLUME_VWAP"
        label = "VWAP (成交量加权)"
    elif has_flow_weights:
        basis = "FLOW_VWAP"
        label = "Flow-VWAP (期权流加权)"
    else:
        basis = "TWAP"
        label = "TWAP (等权均价)"

    cum_w = 0.0
    cum_wp = 0.0
    cum_wp2 = 0.0
    series: list[dict[str, Any]] = []

    for b in ordered:
        t = int(b["time"])
        tp = (float(b["high"]) + float(b["low"]) + float(b["close"])) / 3.0
        if has_vol:
            w = max(0.0, float(b.get("volume") or 0.0))
        elif has_flow_weights:
            w = max(1.0, flow_by_t.get(t, 0.0))
        else:
            w = 1.0

        if w <= 0:
            w = 1e-6 if cum_w == 0 else 0.0

        cum_w += w
        cum_wp += w * tp
        cum_wp2 += w * tp * tp
        if cum_w <= 0:
            continue
        vwap = cum_wp / cum_w
        var = max(0.0, (cum_wp2 / cum_w) - (vwap * vwap))
        sd = math.sqrt(var)
        series.append({
            "time": t,
            "vwap": round(vwap, 4),
            "upper1": round(vwap + sd, 4),
            "lower1": round(vwap - sd, 4),
            "upper2": round(vwap + 2.0 * sd, 4),
            "lower2": round(vwap - 2.0 * sd, 4),
        })

    return {"basis": basis, "label": label, "series": series}


def compute_ict_overlays(
    bars_1m: list[dict[str, Any]],
    *,
    prev_close: float | None = None,
    session_date_et: str | None = None,
) -> dict[str, Any]:
    """Compute strictly causal ICT levels: IBH/IBL, Gap Mid, FVG + mitigation, BSL/SSL sweeps, Killzones."""
    if not bars_1m:
        return {
            "session_open": None,
            "prev_close": prev_close,
            "gap_mid": None,
            "ibh": None,
            "ibl": None,
            "fvgs": [],
            "sweeps": [],
            "sessions": [],
        }

    ordered = sorted(bars_1m, key=lambda x: int(x["time"]))
    session_open = float(ordered[0]["open"])
    sess = session_date_et
    if not sess:
        sess = datetime.fromtimestamp(int(ordered[0]["time"]), tz=timezone.utc).astimezone(ET).date().isoformat()

    gap_mid: float | None = None
    if prev_close is not None and prev_close > 0 and abs(session_open - prev_close) >= 0.001 * prev_close:
        gap_mid = round(0.5 * (session_open + prev_close), 4)

    # Initial Balance High / Low: 09:30 - 10:30 ET
    open_dt = datetime.fromisoformat(f"{sess}T09:30:00").replace(tzinfo=ET).astimezone(timezone.utc)
    ib_end_dt = datetime.fromisoformat(f"{sess}T10:30:00").replace(tzinfo=ET).astimezone(timezone.utc)
    ib_bars = [b for b in ordered if int(open_dt.timestamp()) <= int(b["time"]) < int(ib_end_dt.timestamp())]
    ibh = round(max(float(b["high"]) for b in ib_bars), 4) if ib_bars else None
    ibl = round(min(float(b["low"]) for b in ib_bars), 4) if ib_bars else None

    # Causal FVGs + 9:30 1st P.FVG + causal mitigation & IFVG inversion tracking
    fvgs: list[dict[str, Any]] = []
    last_time = int(ordered[-1]["time"])
    first_p_start = int(datetime.fromisoformat(f"{sess}T09:30:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
    first_p_end = int(datetime.fromisoformat(f"{sess}T09:45:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
    found_first_p = False
    for i in range(2, len(ordered)):
        b0, b2 = ordered[i - 2], ordered[i]
        spot_ref = max(1e-6, float(b2["close"]))
        min_gap = 0.0004 * spot_ref
        t0 = int(b0["time"])

        if float(b2["low"]) > float(b0["high"]) and (float(b2["low"]) - float(b0["high"])) >= min_gap:
            top_px = round(float(b2["low"]), 4)
            bot_px = round(float(b0["high"]), 4)
            is_first_p = (not found_first_p) and (first_p_start <= t0 <= first_p_end)
            if is_first_p:
                found_first_p = True
            fvgs.append({
                "kind": "BULL_FVG",
                "start_time": t0,
                "end_time": last_time,
                "top": top_px,
                "bottom": bot_px,
                "ce_level": round(0.5 * (top_px + bot_px), 4),
                "is_first_p_fvg": is_first_p,
                "mitigated": False,
                "mitigated_time": None,
                "inverted": False,
                "inverted_time": None,
                "inverted_kind": None,
                "_created_idx": i,
            })
        elif float(b2["high"]) < float(b0["low"]) and (float(b0["low"]) - float(b2["high"])) >= min_gap:
            top_px = round(float(b0["low"]), 4)
            bot_px = round(float(b2["high"]), 4)
            is_first_p = (not found_first_p) and (first_p_start <= t0 <= first_p_end)
            if is_first_p:
                found_first_p = True
            fvgs.append({
                "kind": "BEAR_FVG",
                "start_time": t0,
                "end_time": last_time,
                "top": top_px,
                "bottom": bot_px,
                "ce_level": round(0.5 * (top_px + bot_px), 4),
                "is_first_p_fvg": is_first_p,
                "mitigated": False,
                "mitigated_time": None,
                "inverted": False,
                "inverted_time": None,
                "inverted_kind": None,
                "_created_idx": i,
            })

    # Causal mitigation & IFVG inversion pass strictly after FVG creation bar
    for fvg in fvgs:
        c_idx = fvg.pop("_created_idx")
        mid_lvl = 0.5 * (fvg["top"] + fvg["bottom"])
        for j in range(c_idx + 1, len(ordered)):
            bj = ordered[j]
            bt = int(bj["time"])
            b_close = float(bj["close"])
            if fvg["kind"] == "BULL_FVG":
                if not fvg["mitigated"] and float(bj["low"]) <= mid_lvl:
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = bt
                    fvg["end_time"] = bt
                if b_close < fvg["bottom"]:
                    fvg["inverted"] = True
                    fvg["inverted_time"] = bt
                    fvg["inverted_kind"] = "BEAR_IFVG"
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = fvg["mitigated_time"] or bt
                    fvg["end_time"] = bt
                    break
            else:
                if not fvg["mitigated"] and float(bj["high"]) >= mid_lvl:
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = bt
                    fvg["end_time"] = bt
                if b_close > fvg["top"]:
                    fvg["inverted"] = True
                    fvg["inverted_time"] = bt
                    fvg["inverted_kind"] = "BULL_IFVG"
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = fvg["mitigated_time"] or bt
                    fvg["end_time"] = bt
                    break

    first_p_fvg = next((f for f in fvgs if f.get("is_first_p_fvg")), None)
    recent_fvgs = fvgs[-12:]
    if first_p_fvg is not None and first_p_fvg not in recent_fvgs:
        recent_fvgs = [first_p_fvg, *recent_fvgs[-11:]]

    # Helper: causal CISD (Change in State of Delivery) series
    bull_cisd_at, bear_cisd_at = _compute_causal_cisd_flags(ordered)

    # Causal BSL/SSL liquidity sweeps using prior 15-bar confirmed swing pivots + CISD / 50% C.E / 15:30-MOC tags
    sweeps: list[dict[str, Any]] = []
    lookback = 15
    for i in range(lookback + 2, len(ordered)):
        win = ordered[i - lookback:i]
        prior_hi = max(float(x["high"]) for x in win)
        prior_lo = min(float(x["low"]) for x in win)
        box_ce = 0.5 * (prior_hi + prior_lo)
        bi = ordered[i]
        hi, lo, cl, op = float(bi["high"]), float(bi["low"]), float(bi["close"]), float(bi["open"])
        t_i = int(bi["time"])
        et_clock = datetime.fromtimestamp(t_i, tz=timezone.utc).astimezone(ET).time()
        macro_tag = None
        if time(15, 28) <= et_clock <= time(15, 47):
            macro_tag = "CM-1 15:30预谋"
        elif time(15, 48) <= et_clock <= time(15, 56):
            macro_tag = "CM-3 MOC海龟汤"

        if hi > prior_hi and cl < prior_hi and cl < op:
            if not sweeps or (t_i - sweeps[-1]["time"]) >= 300:
                cisd_ok = bear_cisd_at[i] or (i + 1 < len(ordered) and bear_cisd_at[i + 1])
                ce_broken = cl < box_ce
                srp_score = (30 if cl < prior_hi else 0) + (30 if cisd_ok else 0) + (15 if ce_broken else 0)
                sweeps.append({
                    "time": t_i, "price": round(hi, 4), "kind": "BSL_SWEEP", "label": "BSL扫高",
                    "cisd_confirmed": cisd_ok, "ce_broken": ce_broken, "srp_score": srp_score, "macro_tag": macro_tag,
                })
        elif lo < prior_lo and cl > prior_lo and cl > op:
            if not sweeps or (t_i - sweeps[-1]["time"]) >= 300:
                cisd_ok = bull_cisd_at[i] or (i + 1 < len(ordered) and bull_cisd_at[i + 1])
                ce_broken = cl > box_ce
                srp_score = (30 if cl > prior_lo else 0) + (30 if cisd_ok else 0) + (15 if ce_broken else 0)
                sweeps.append({
                    "time": t_i, "price": round(lo, 4), "kind": "SSL_SWEEP", "label": "SSL扫低",
                    "cisd_confirmed": cisd_ok, "ce_broken": ce_broken, "srp_score": srp_score, "macro_tag": macro_tag,
                })

    # Latest bar CBP / SRP causal precursor scores (01_ES_NQ Report formulas)
    precursors = _compute_latest_precursors(ordered, sweeps)

    # Full RTH ET Macro / Killzone windows
    def _et_epoch(hm: str) -> int:
        return int(datetime.fromisoformat(f"{sess}T{hm}:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())

    sessions = [
        {"name": "Open Impulse", "start": _et_epoch("09:30"), "end": _et_epoch("09:49"), "color": "rgba(245, 158, 11, 0.06)"},
        {"name": "Macro 1", "start": _et_epoch("09:50"), "end": _et_epoch("10:10"), "color": "rgba(59, 130, 246, 0.08)"},
        {"name": "Silver Bullet", "start": _et_epoch("10:00"), "end": _et_epoch("11:00"), "color": "rgba(99, 102, 241, 0.06)"},
        {"name": "Macro 2", "start": _et_epoch("10:50"), "end": _et_epoch("11:10"), "color": "rgba(59, 130, 246, 0.08)"},
        {"name": "Lunch Macro", "start": _et_epoch("11:50"), "end": _et_epoch("12:10"), "color": "rgba(148, 163, 184, 0.06)"},
        {"name": "PM Macro 1", "start": _et_epoch("13:10"), "end": _et_epoch("13:40"), "color": "rgba(59, 130, 246, 0.07)"},
        {"name": "PM SB", "start": _et_epoch("14:00"), "end": _et_epoch("15:00"), "color": "rgba(16, 185, 129, 0.06)"},
        {"name": "PM Macro 2", "start": _et_epoch("14:50"), "end": _et_epoch("15:10"), "color": "rgba(59, 130, 246, 0.07)"},
        {"name": "15:30 Premed", "start": _et_epoch("15:15"), "end": _et_epoch("15:45"), "color": "rgba(168, 85, 247, 0.07)"},
        {"name": "MOC Macro", "start": _et_epoch("15:50"), "end": _et_epoch("16:00"), "color": "rgba(239, 68, 68, 0.07)"},
    ]

    return {
        "session_open": round(session_open, 4),
        "prev_close": round(prev_close, 4) if prev_close is not None else None,
        "gap_mid": gap_mid,
        "ibh": ibh,
        "ibl": ibl,
        "fvgs": recent_fvgs,
        "first_p_fvg": first_p_fvg,
        "sweeps": sweeps[-10:],
        "precursors": precursors,
        "sessions": sessions,
    }


def _compute_causal_cisd_flags(ordered: list[dict[str, Any]]) -> tuple[list[bool], list[bool]]:
    """Detect Change in State of Delivery (CISD) strictly causally at bar close."""
    n = len(ordered)
    bull_flags = [False] * n
    bear_flags = [False] * n
    last_down_open: float | None = None
    last_up_open: float | None = None
    for i, b in enumerate(ordered):
        op, cl = float(b["open"]), float(b["close"])
        if cl > op and last_down_open is not None and cl > last_down_open:
            bull_flags[i] = True
            last_down_open = None
        if cl < op and last_up_open is not None and cl < last_up_open:
            bear_flags[i] = True
            last_up_open = None
        if cl < op:
            # Anchor start of consecutive bearish delivery run (prev bar wasn't bearish, else keep series open)
            if i == 0 or float(ordered[i - 1]["close"]) >= float(ordered[i - 1]["open"]):
                last_down_open = op
        elif cl > op:
            if i == 0 or float(ordered[i - 1]["close"]) <= float(ordered[i - 1]["open"]):
                last_up_open = op
    return bull_flags, bear_flags


def _compute_latest_precursors(
    ordered: list[dict[str, Any]],
    sweeps: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compute causal CBP (Consolidation Breakout) & SRP (Sweep Reversal) scores on latest bar."""
    if len(ordered) < 6:
        return {"cbp_bull": 0, "cbp_bear": 0, "srp_latest": 0}
    box = ordered[-min(10, len(ordered)):]
    box_hi = max(float(b["high"]) for b in box)
    box_lo = min(float(b["low"]) for b in box)
    rng = max(1e-6, box_hi - box_lo)
    recent3 = ordered[-3:]
    outer_bull = all(float(b["close"]) >= box_lo + 0.65 * rng for b in recent3)
    outer_bear = all(float(b["close"]) <= box_lo + 0.35 * rng for b in recent3)
    wicks_lo = sum(min(float(b["open"]), float(b["close"])) - float(b["low"]) for b in recent3)
    wicks_hi = sum(float(b["high"]) - max(float(b["open"]), float(b["close"])) for b in recent3)
    cbp_bull = (35 if outer_bull else 0) + (25 if wicks_lo > wicks_hi else 0) + (15 if (float(box[-1]["high"]) - float(box[-1]["low"])) >= 0.8 * (rng / len(box)) else 0)
    cbp_bear = (35 if outer_bear else 0) + (25 if wicks_hi > wicks_lo else 0) + (15 if (float(box[-1]["high"]) - float(box[-1]["low"])) >= 0.8 * (rng / len(box)) else 0)
    srp_latest = int(sweeps[-1]["srp_score"]) if sweeps else 0
    return {"cbp_bull": cbp_bull, "cbp_bear": cbp_bear, "srp_latest": srp_latest}


def compute_dual_index_opening_sweep(
    primary_bars_1m: list[dict[str, Any]],
    sibling_bars_1m: list[dict[str, Any]],
    *,
    eval_end_hm: tuple[int, int] = (11, 30),
    obs_bars: int = 8,
) -> dict[str, Any]:
    """Causal Dual-Index opening pool Dual-Sweep vs Single-Sweep Reversal detector."""
    if not primary_bars_1m or not sibling_bars_1m:
        return {"pools": {}, "events": [], "by_time": {}, "latest": None}

    p_map = {int(b["time"]): b for b in primary_bars_1m}
    s_map = {int(b["time"]): b for b in sibling_bars_1m}
    common_t = sorted(p_map.keys() & s_map.keys())
    if len(common_t) < 5:
        return {"pools": {}, "events": [], "by_time": {}, "latest": None}

    p_ord = [p_map[t] for t in common_t]
    s_ord = [s_map[t] for t in common_t]
    p_bull_cisd, p_bear_cisd = _compute_causal_cisd_flags(p_ord)

    # Causal ATR14 on primary 1m
    atr14: list[float] = []
    for i, b in enumerate(p_ord):
        h, lo = float(b["high"]), float(b["low"])
        prev_c = float(p_ord[i - 1]["close"]) if i > 0 else float(b["close"])
        tr = (h - lo) if i == 0 else max(h - lo, abs(h - prev_c), abs(lo - prev_c))
        atr14.append(tr if i == 0 else (atr14[-1] * 13.0 + tr) / 14.0)

    def _new_pools() -> dict[str, dict[str, Any]]:
        def _side() -> dict[str, Any]:
            return {"first_idx": None, "p_hit": False, "s_hit": False, "p_ext": None, "done": False}
        return {
            "PRE_MARKET": {"p_hi": None, "p_lo": None, "s_hi": None, "s_lo": None, "ready": False, "HIGH": _side(), "LOW": _side()},
            "OPEN_IB": {"p_hi": None, "p_lo": None, "s_hi": None, "s_lo": None, "ready": False, "HIGH": _side(), "LOW": _side()},
        }

    pools = _new_pools()
    cur_sess: str | None = None
    eval_end_clock = time(eval_end_hm[0], eval_end_hm[1])
    events: list[dict[str, Any]] = []
    by_time: dict[int, list[dict[str, Any]]] = {}

    for i, t in enumerate(common_t):
        dt = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(ET)
        sess = dt.date().isoformat()
        if sess != cur_sess:
            cur_sess = sess
            pools = _new_pools()

        clk = dt.time()
        pb, sb = p_ord[i], s_ord[i]
        p_o, p_h, p_l, p_c = float(pb["open"]), float(pb["high"]), float(pb["low"]), float(pb["close"])
        s_o, s_h, s_l, s_c = float(sb["open"]), float(sb["high"]), float(sb["low"]), float(sb["close"])
        atr = max(1e-4, atr14[i])

        # Accumulate PRE_MARKET (08:00-09:29 ET) and OPEN_IB (09:30-09:44 ET)
        pre = pools["PRE_MARKET"]
        if time(8, 0) <= clk < time(9, 30):
            pre["p_hi"] = p_h if pre["p_hi"] is None else max(pre["p_hi"], p_h)
            pre["p_lo"] = p_l if pre["p_lo"] is None else min(pre["p_lo"], p_l)
            pre["s_hi"] = s_h if pre["s_hi"] is None else max(pre["s_hi"], s_h)
            pre["s_lo"] = s_l if pre["s_lo"] is None else min(pre["s_lo"], s_l)
        elif clk >= time(9, 30) and pre["p_hi"] is not None and pre["s_hi"] is not None:
            pre["ready"] = True

        ib = pools["OPEN_IB"]
        if time(9, 30) <= clk < time(9, 45):
            ib["p_hi"] = p_h if ib["p_hi"] is None else max(ib["p_hi"], p_h)
            ib["p_lo"] = p_l if ib["p_lo"] is None else min(ib["p_lo"], p_l)
            ib["s_hi"] = s_h if ib["s_hi"] is None else max(ib["s_hi"], s_h)
            ib["s_lo"] = s_l if ib["s_lo"] is None else min(ib["s_lo"], s_l)
        elif clk >= time(9, 45) and ib["p_hi"] is not None and ib["s_hi"] is not None:
            ib["ready"] = True

        if not (time(9, 30) <= clk <= eval_end_clock):
            continue

        for p_name, pool in pools.items():
            if not pool["ready"]:
                continue
            for side_key, c_dir in (("HIGH", 1), ("LOW", -1)):
                st = pool[side_key]
                if st["done"]:
                    continue
                p_ref = float(pool["p_hi"] if c_dir == 1 else pool["p_lo"])
                s_ref = float(pool["s_hi"] if c_dir == 1 else pool["s_lo"])
                p_hit = (p_h > p_ref) if c_dir == 1 else (p_l < p_ref)
                s_hit = (s_h > s_ref) if c_dir == 1 else (s_l < s_ref)
                cur_ext = p_h if c_dir == 1 else p_l

                if st["first_idx"] is None:
                    if p_hit or s_hit:
                        st["first_idx"] = i
                        st["p_hit"] = p_hit
                        st["s_hit"] = s_hit
                        st["p_ext"] = cur_ext
                    else:
                        continue
                else:
                    st["p_hit"] = st["p_hit"] or p_hit
                    st["s_hit"] = st["s_hit"] or s_hit
                    if st["p_ext"] is None or (cur_ext >= st["p_ext"] if c_dir == 1 else cur_ext <= st["p_ext"]):
                        st["p_ext"] = cur_ext

                age = i - int(st["first_idx"])
                both_sw = bool(st["p_hit"] and st["s_hit"])
                one_sw = bool(st["p_hit"] != st["s_hit"])
                dm = (p_c - p_ref) * c_dir
                dp_c = (s_c - s_ref) * c_dir
                mb = (p_c - p_o) * c_dir
                pb_b = (s_c - s_o) * c_dir

                co_out = dm > 0.10 * atr and dp_c > 0.0 and mb > 0.0 and pb_b >= 0.0
                rej_in = dm < 0.0 and dp_c < 0.0 and mb < 0.0 and pb_b < 0.0
                deep_rej = dm < -0.15 * atr
                rev_cisd = p_bear_cisd[i] if c_dir == 1 else p_bull_cisd[i]
                p_ext = float(st["p_ext"])

                kind: str | None = None
                direction: str | None = None
                solo_sweeper: str | None = None
                if both_sw and co_out:
                    kind = "DUAL_SWEEP_CONT"
                    direction = "BULL" if c_dir == 1 else "BEAR"
                elif both_sw and age >= 1 and rej_in and deep_rej:
                    kind = "DUAL_SWEEP_RECLAIM"
                    direction = "BEAR" if c_dir == 1 else "BULL"
                elif one_sw and age >= 1 and rej_in and (rev_cisd or abs(p_ext - p_c) >= 0.35 * atr):
                    kind = "SINGLE_SWEEP_REVERSAL"
                    direction = "BEAR" if c_dir == 1 else "BULL"
                    solo_sweeper = "PRIMARY" if st["p_hit"] else "SIBLING"

                if kind is not None and direction is not None:
                    st["done"] = True
                    ev = {
                        "time": t,
                        "pool": p_name,
                        "side": side_key,
                        "kind": kind,
                        "direction": direction,
                        "solo_sweeper": solo_sweeper,
                        "p_ref": round(p_ref, 4),
                        "s_ref": round(s_ref, 4),
                    }
                    events.append(ev)
                    by_time.setdefault(t, []).append(ev)
                elif age > obs_bars + 4:
                    st["done"] = True

    pool_summary = {
        nm: {
            "ready": pl["ready"],
            "p_hi": pl["p_hi"],
            "p_lo": pl["p_lo"],
            "s_hi": pl["s_hi"],
            "s_lo": pl["s_lo"],
        }
        for nm, pl in pools.items()
    }
    return {
        "pools": pool_summary,
        "events": events[-20:],
        "by_time": by_time,
        "latest": events[-1] if events else None,
    }


def compute_qt_and_climax_state(bars_1m: list[dict[str, Any]]) -> dict[str, Any]:
    """Strictly causal Daye QT Sequence (Daily/90m/Micro/3-6-9), T90mO, NY Lunch Chop, and Q4 Climax Lock."""
    if not bars_1m:
        return {"by_time": {}, "latest": None}

    ordered = sorted(bars_1m, key=lambda b: int(b["time"]))
    by_time: dict[int, dict[str, Any]] = {}
    latest: dict[str, Any] | None = None

    atr1_list: list[float] = []
    completed_15m_trs: list[float] = []
    prev_15m_close: float | None = None
    cur_bucket_15: int | None = None
    cur_15m_open = 0.0
    cur_15m_high = 0.0
    cur_15m_low = 0.0
    cur_15m_close = 0.0

    cur_hour_key: tuple[Any, int] | None = None
    hour_open: float | None = None
    q4_lock_dir: str | None = None
    q4_lock_at: int | None = None

    cur_m90_key: tuple[Any, int, int] | None = None
    t90_open: float | None = None

    for i, b in enumerate(ordered):
        t = int(b["time"])
        op, hi, lo, cl = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])
        prev_c = float(ordered[i - 1]["close"]) if i > 0 else cl
        tr1 = (hi - lo) if i == 0 else max(hi - lo, abs(hi - prev_c), abs(lo - prev_c))
        atr1 = tr1 if i == 0 else (atr1_list[-1] * 13.0 + tr1) / 14.0
        atr1_list.append(atr1)

        dt = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(ET)
        cme_sec = (dt.hour * 3600 + dt.minute * 60 + dt.second + 21600) % 86400
        daily_q = cme_sec // 21600 + 1
        m90_q = (cme_sec % 21600) // 5400 + 1
        micro_q = (cme_sec % 5400) // 1350 + 1
        qt_seq = f"{daily_q}-{m90_q}-{micro_q}"
        is_369 = ((daily_q + m90_q + micro_q) % 3) == 0

        # T90mO tracking within current 90m cycle
        cme_day = (dt + timedelta(hours=6)).date()
        m90_key = (cme_day, daily_q, m90_q)
        if m90_key != cur_m90_key:
            cur_m90_key = m90_key
            t90_open = None
        if micro_q == 2 and t90_open is None:
            t90_open = round(op, 4)

        ny_lunch_chop = (not is_nyse_early_close(dt.date())) and (time(11, 45) <= dt.time() < time(13, 15))

        # Hourly open & Q4 anti-chase lock reset
        h_key = (dt.date(), dt.hour)
        if h_key != cur_hour_key:
            cur_hour_key = h_key
            hour_open = op
            q4_lock_dir = None
            q4_lock_at = None
        elif q4_lock_at is not None and (t - q4_lock_at) > 960:
            q4_lock_dir = None
            q4_lock_at = None

        # Causal 15m bar tracking
        b15 = t // 900
        if b15 != cur_bucket_15:
            if cur_bucket_15 is not None:
                tr15 = (
                    cur_15m_high - cur_15m_low
                    if prev_15m_close is None
                    else max(
                        cur_15m_high - cur_15m_low,
                        abs(cur_15m_high - prev_15m_close),
                        abs(cur_15m_low - prev_15m_close),
                    )
                )
                completed_15m_trs.append(tr15)
                if len(completed_15m_trs) > 14:
                    completed_15m_trs.pop(0)
                prev_15m_close = cur_15m_close
            cur_bucket_15 = b15
            cur_15m_open = op
            cur_15m_high = hi
            cur_15m_low = lo
            cur_15m_close = cl
        else:
            cur_15m_high = max(cur_15m_high, hi)
            cur_15m_low = min(cur_15m_low, lo)
            cur_15m_close = cl

        cur_15m_rng = max(0.0, cur_15m_high - cur_15m_low)
        if len(completed_15m_trs) >= 2:
            atr_15m = sum(completed_15m_trs) / len(completed_15m_trs)
        else:
            atr_15m = max(cur_15m_rng * 0.5, 3.8 * atr1)

        if dt.minute >= 45 and q4_lock_dir is None and hour_open is not None and atr_15m > 0:
            if cur_15m_rng >= 1.85 * atr_15m:
                hr_move = cur_15m_open - hour_open
                if hr_move >= 1.60 * atr_15m and cl > cur_15m_open:
                    q4_lock_dir = "BULL"
                    q4_lock_at = t
                elif hr_move <= -1.60 * atr_15m and cl < cur_15m_open:
                    q4_lock_dir = "BEAR"
                    q4_lock_at = t

        rec = {
            "time": t,
            "daily_q": daily_q,
            "m90_q": m90_q,
            "micro_q": micro_q,
            "qt_seq": qt_seq,
            "is_369": is_369,
            "t90_open": t90_open,
            "ny_lunch_chop": ny_lunch_chop,
            "q4_climax_lock_dir": q4_lock_dir,
        }
        by_time[t] = rec
        latest = rec

    return {"by_time": by_time, "latest": latest}


def compute_cross_index_smt(
    primary_bars_1m: list[dict[str, Any]],
    sibling_bars_1m: list[dict[str, Any]],
    *,
    lookback: int = 15,
    cisd_window_sec: int = 240,
) -> dict[str, Any]:
    """Strictly causal dual-index SMT divergence & 4-minute Dual-CISD closure evaluator."""
    dual_sweep = compute_dual_index_opening_sweep(primary_bars_1m, sibling_bars_1m)
    if not primary_bars_1m or not sibling_bars_1m:
        return {"events": [], "by_time": {}, "latest": None, "dual_sweep": dual_sweep}

    p_map = {int(b["time"]): b for b in primary_bars_1m}
    s_map = {int(b["time"]): b for b in sibling_bars_1m}
    common_t = sorted(p_map.keys() & s_map.keys())
    if len(common_t) < lookback + 2:
        return {"events": [], "by_time": {}, "latest": None, "dual_sweep": dual_sweep}

    p_ord = [p_map[t] for t in common_t]
    s_ord = [s_map[t] for t in common_t]
    p_bull_cisd, p_bear_cisd = _compute_causal_cisd_flags(p_ord)
    s_bull_cisd, s_bear_cisd = _compute_causal_cisd_flags(s_ord)

    last_p_bull: int | None = None
    last_s_bull: int | None = None
    last_p_bear: int | None = None
    last_s_bear: int | None = None

    events: list[dict[str, Any]] = []
    by_time: dict[int, dict[str, Any]] = {}

    for i, t in enumerate(common_t):
        if p_bull_cisd[i]:
            last_p_bull = t
        if s_bull_cisd[i]:
            last_s_bull = t
        if p_bear_cisd[i]:
            last_p_bear = t
        if s_bear_cisd[i]:
            last_s_bear = t

        smt_bull = False
        smt_bear = False
        primary_swept = False
        if i >= lookback:
            p_win = p_ord[i - lookback:i]
            s_win = s_ord[i - lookback:i]
            p_hi = max(float(x["high"]) for x in p_win)
            p_lo = min(float(x["low"]) for x in p_win)
            s_hi = max(float(x["high"]) for x in s_win)
            s_lo = min(float(x["low"]) for x in s_win)

            pb = p_ord[i]
            sb = s_ord[i]
            p_swept_low = float(pb["low"]) < p_lo and float(pb["close"]) > float(pb["open"])
            s_swept_low = float(sb["low"]) < s_lo and float(sb["close"]) > float(sb["open"])
            p_held_low = float(pb["low"]) >= p_lo
            s_held_low = float(sb["low"]) >= s_lo

            p_swept_high = float(pb["high"]) > p_hi and float(pb["close"]) < float(pb["open"])
            s_swept_high = float(sb["high"]) > s_hi and float(sb["close"]) < float(sb["open"])
            p_held_high = float(pb["high"]) <= p_hi
            s_held_high = float(sb["high"]) <= s_hi

            if (p_swept_low and s_held_low) or (s_swept_low and p_held_low):
                smt_bull = True
                primary_swept = p_swept_low
                events.append({"time": t, "kind": "BULL_SMT", "primary_swept": primary_swept})
            if (p_swept_high and s_held_high) or (s_swept_high and p_held_high):
                smt_bear = True
                primary_swept = p_swept_high
                events.append({"time": t, "kind": "BEAR_SMT", "primary_swept": primary_swept})

        def _cisd_status(lp: int | None, ls: int | None) -> str:
            if lp is None:
                return "NONE"
            age_p = t - lp
            if ls is not None and abs(lp - ls) <= cisd_window_sec and (t - min(lp, ls)) <= cisd_window_sec:
                return "CONFIRMED"
            if age_p <= cisd_window_sec:
                return "PENDING"
            if ls is None or ls < lp - cisd_window_sec:
                return "SINGLE_ONLY_TRAP"
            return "NONE"

        rec = {
            "time": t,
            "smt_bull": smt_bull,
            "smt_bear": smt_bear,
            "primary_swept": primary_swept,
            "bull_cisd_status": _cisd_status(last_p_bull, last_s_bull),
            "bear_cisd_status": _cisd_status(last_p_bear, last_s_bear),
        }
        by_time[t] = rec

    latest = by_time[common_t[-1]] if common_t else None
    return {"events": events[-20:], "by_time": by_time, "latest": latest, "dual_sweep": dual_sweep}


def compute_gex_diagnostics(gex_live: dict[str, Any] | None, spot: float | None) -> dict[str, Any]:
    """Compute Nightwatch-style 3D GEX Magnet & structure diagnostics."""
    gex = gex_live or {}
    summary = gex.get("summary") or {}
    strikes = gex.get("strikes") or []
    ref_spot = spot if (spot and spot > 0) else gex.get("spot_usd")
    if not isinstance(ref_spot, (int, float)) or ref_spot <= 0:
        return {"available": False}

    total_gex = float(summary.get("total_gex_usd") or 0.0)
    king = summary.get("king_strike_usd")
    flip = summary.get("gamma_flip_usd")
    cw = summary.get("call_wall_strike_usd")
    pw = summary.get("put_wall_strike_usd")

    regime = "NEGATIVE_GAMMA" if total_gex < 0 else "POSITIVE_GAMMA"
    spot_vs_flip_pct = ((ref_spot - float(flip)) / float(flip) * 100.0) if isinstance(flip, (int, float)) and flip > 0 else None
    spot_vs_king_pct = ((ref_spot - float(king)) / float(king) * 100.0) if isinstance(king, (int, float)) and king > 0 else None

    # Judge 3D wall structure (springboard vs cliff vs balanced magnet)
    above_pos = sum(abs(float(s.get("net_gex_usd") or 0)) for s in strikes if float(s.get("strike_usd") or 0) >= ref_spot and float(s.get("net_gex_usd") or 0) > 0)
    below_neg = sum(abs(float(s.get("net_gex_usd") or 0)) for s in strikes if float(s.get("strike_usd") or 0) <= ref_spot and float(s.get("net_gex_usd") or 0) < 0)
    above_neg = sum(abs(float(s.get("net_gex_usd") or 0)) for s in strikes if float(s.get("strike_usd") or 0) >= ref_spot and float(s.get("net_gex_usd") or 0) < 0)

    if king is not None and spot_vs_king_pct is not None and abs(spot_vs_king_pct) <= 0.15:
        structure_label = "磁吸主导 (贴近King)"
    elif regime == "NEGATIVE_GAMMA" and above_neg > above_pos:
        structure_label = "悬崖结构 (上方负G加速)"
    elif above_pos > 0 and below_neg > 0:
        structure_label = "跳板结构 (下负上正)"
    else:
        structure_label = "正Gamma均衡" if regime == "POSITIVE_GAMMA" else "负Gamma扩张"

    max_node = max((abs(float(s.get("net_gex_usd") or 0)) for s in strikes), default=0.0)
    near_nodes = [s for s in strikes if abs(float(s.get("strike_usd") or 0) - ref_spot) <= ref_spot * 0.005]
    path_thickness = "路径薄 · 易快速穿越" if (not near_nodes or max_node == 0) else (
        "路径厚 · 墙体阻尼" if len(near_nodes) >= 2 else "中等路径 · 单节点主导"
    )

    lead_dir = "上" if (isinstance(king, (int, float)) and king > ref_spot) else ("下" if (isinstance(king, (int, float)) and king < ref_spot) else "中")
    summary_cn = f"{structure_label} · 主导墙:{lead_dir}({king if king is not None else '--'}) · {path_thickness}"

    top_rows = []
    for s in strikes[:5]:
        k = float(s.get("strike_usd") or 0.0)
        dist_pct = (k - ref_spot) / ref_spot * 100.0
        top_rows.append({
            "rank": s.get("rank"),
            "strike_usd": k,
            "net_gex_usd": float(s.get("net_gex_usd") or 0.0),
            "node_type": s.get("node_type"),
            "relative_strength": float(s.get("relative_strength") or 0.0),
            "dist_pct": round(dist_pct, 3),
        })

    return {
        "available": True,
        "regime": regime,
        "spot_vs_flip_pct": round(spot_vs_flip_pct, 3) if spot_vs_flip_pct is not None else None,
        "spot_vs_king_pct": round(spot_vs_king_pct, 3) if spot_vs_king_pct is not None else None,
        "structure_label": structure_label,
        "path_thickness": path_thickness,
        "summary_cn": summary_cn,
        "call_wall": cw,
        "put_wall": pw,
        "king": king,
        "flip": flip,
        "top_strikes": top_rows,
    }


def compute_cumulative_flow(flow_bars_1m: list[dict[str, Any]], step_sec: int = 60) -> dict[str, Any]:
    """Aggregate Call/Put flow bars and compute running Cumulative Net C-P curve."""
    if not flow_bars_1m:
        return {
            "bars": [],
            "summary": {"total_call_usd": 0.0, "total_put_usd": 0.0, "total_net_usd": 0.0, "pc_ratio": None},
        }
    buckets: dict[int, dict[str, float]] = {}
    for b in sorted(flow_bars_1m, key=lambda x: int(x["time"])):
        t = int(b["time"])
        bt = t - (t % max(60, step_sec))
        cur = buckets.setdefault(bt, {"call": 0.0, "put": 0.0})
        cur["call"] += float(b.get("call_premium_usd") or 0.0)
        cur["put"] += float(b.get("put_premium_usd") or 0.0)

    cum = 0.0
    tot_c = 0.0
    tot_p = 0.0
    out: list[dict[str, Any]] = []
    for bt in sorted(buckets):
        c = buckets[bt]["call"]
        p = buckets[bt]["put"]
        net = c - p
        cum += net
        tot_c += c
        tot_p += p
        out.append({
            "time": bt,
            "call_premium_usd": round(c, 2),
            "put_premium_usd": round(p, 2),
            "net_cp": round(net, 2),
            "cum_net_cp": round(cum, 2),
        })

    return {
        "bars": out,
        "summary": {
            "total_call_usd": round(tot_c, 2),
            "total_put_usd": round(tot_p, 2),
            "total_net_usd": round(tot_c - tot_p, 2),
            "pc_ratio": round(tot_p / tot_c, 3) if tot_c > 0 else None,
        },
    }


def format_heatmap_grid(
    heatmap_data: dict[str, Any] | None,
    spot: float | None,
    *,
    max_expirations: int = 6,
    strikes_each_side: int = 10,
) -> dict[str, Any]:
    """Slice Nightwatch ragged heatmap matrix into a centered 2D display grid around `spot`."""
    hm = heatmap_data or {}
    exps = list(hm.get("expirations") or [])[:max_expirations]
    strikes_lists = list(hm.get("strikes_usd") or [])[:max_expirations]
    net_lists = list(hm.get("net_usd") or [])[:max_expirations]
    ref_spot = float(spot or hm.get("spot_usd") or 0.0)

    if not exps or not strikes_lists or not net_lists:
        return {"available": False, "ticker": hm.get("ticker"), "metric": hm.get("metric"), "expirations": [], "strikes": [], "cells": []}

    # Collect union of strikes across selected expirations and center around ref_spot
    strike_vals_map: dict[tuple[int, float], float] = {}
    all_strikes: set[float] = set()
    max_abs = 0.0
    king_cell: tuple[int, float] | None = None
    king_abs = -1.0

    for ei in range(min(len(exps), len(strikes_lists), len(net_lists))):
        ks = strikes_lists[ei] or []
        ns = net_lists[ei] or []
        for k_raw, n_raw in zip(ks, ns):
            try:
                k = float(k_raw)
                n = float(n_raw)
            except (TypeError, ValueError):
                continue
            strike_vals_map[(ei, k)] = n
            all_strikes.add(k)
            an = abs(n)
            if an > max_abs:
                max_abs = an

    if not all_strikes:
        return {"available": False, "ticker": hm.get("ticker"), "metric": hm.get("metric"), "expirations": [], "strikes": [], "cells": []}

    sorted_k = sorted(all_strikes)
    if ref_spot > 0:
        center_idx = min(range(len(sorted_k)), key=lambda i: abs(sorted_k[i] - ref_spot))
        lo = max(0, center_idx - strikes_each_side)
        hi = min(len(sorted_k), center_idx + strikes_each_side + 1)
        window_k = sorted_k[lo:hi]
    else:
        window_k = sorted_k[: 2 * strikes_each_side + 1]

    # Display highest strike on top
    window_k = list(reversed(window_k))

    window_max_abs = 0.0
    for ei in range(len(exps)):
        for k in window_k:
            v = strike_vals_map.get((ei, k))
            if v is not None and abs(v) > window_max_abs:
                window_max_abs = abs(v)
                if abs(v) > king_abs:
                    king_abs = abs(v)
                    king_cell = (ei, k)

    norm_denom = max(window_max_abs, 1.0)
    rows = []
    for k in window_k:
        row_cells = []
        for ei in range(len(exps)):
            v = strike_vals_map.get((ei, k))
            row_cells.append({
                "exp": exps[ei],
                "strike": k,
                "net_usd": round(v, 2) if v is not None else None,
                "intensity": round(min(1.0, abs(v) / norm_denom), 3) if v is not None else 0.0,
                "is_king": king_cell == (ei, k),
            })
        rows.append({"strike": k, "cells": row_cells})

    return {
        "available": True,
        "ticker": hm.get("ticker"),
        "metric": hm.get("metric", "gex"),
        "session_date_et": hm.get("session_date_et"),
        "spot_usd": ref_spot,
        "expirations": exps,
        "strikes": window_k,
        "rows": rows,
        "max_abs_usd": round(window_max_abs, 2),
        "generated_at": hm.get("generated_at"),
    }


def _parse_epoch_sec(raw: Any) -> int | None:
    if isinstance(raw, (int, float)):
        v = float(raw)
        return int(v / 1000.0) if v > 1e11 else int(v)
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except ValueError:
        return None


def compute_resonance_signals(
    bars_1m: list[dict[str, Any]],
    *,
    flow_orders: list[dict[str, Any]] | None = None,
    flow_bars_1m: list[dict[str, Any]] | None = None,
    pulse_markers: list[dict[str, Any]] | None = None,
    vwap_series: list[dict[str, Any]] | None = None,
    gex_live: dict[str, Any] | None = None,
    micro_signals: list[dict[str, Any]] | None = None,
    sibling_bars_1m: list[dict[str, Any]] | None = None,
    minute_ignition: dict | None = None,
) -> list[dict[str, Any]]:
    """Compute strictly causal multi-indicator resonance signal clusters (tier >= 2).

    Combines 4 independent intraday pillars (+ optional L1/Flex microstructure confirmation):
      1. 买卖翻多 / 买卖翻空 (net flow flip + bar close confirmation)
      2. 承接吸收 / 派发压制 (support/resistance absorption or distribution + wick/body)
      3. ★Put空竭 / ★Call多竭 (one-sided buyer exhaustion + opposing bar close)
      4. ⚡点火 / ⚡中继点火 (Flow Pulse ignition/reversal with VWAP ±1.25σ anti-chase guard)
      5. ◆微结构 (verified liquidity/flex confirmation when available)
    """
    if not bars_1m or len(bars_1m) < 7:
        return []

    ordered = sorted(bars_1m, key=lambda x: int(x["time"]))

    # 1) Build separate scale-isolated directional flow buckets: `orders_by_t` and `bars_by_t`
    orders_by_t: dict[int, dict[str, float]] = {}
    bars_by_t: dict[int, dict[str, float]] = {}

    if flow_orders:
        for o in flow_orders:
            ts_sec = _parse_epoch_sec(
                o.get("occurred_at") or o.get("bucket_start_at") or o.get("ts_utc") or o.get("ts_ms") or o.get("timestamp")
            )
            if ts_sec is None:
                continue
            bt = ts_sec - (ts_sec % 60)
            try:
                prem = float(o.get("premium_usd") or 0.0)
            except (TypeError, ValueError):
                continue
            if prem <= 0:
                continue
            right = str(o.get("right") or "").strip().upper()
            side = str(o.get("side") or "").strip().upper()
            is_buy = side in ("AA", "A", "ASK", "AT_ASK", "ABOVE_ASK")
            is_sell = side in ("BB", "B", "BID", "AT_BID", "BELOW_BID")
            d = orders_by_t.setdefault(bt, {"cb": 0.0, "cs": 0.0, "pb": 0.0, "ps": 0.0})
            if right.startswith("C"):
                if is_buy:
                    d["cb"] += prem
                elif is_sell:
                    d["cs"] += prem
            elif right.startswith("P"):
                if is_buy:
                    d["pb"] += prem
                elif is_sell:
                    d["ps"] += prem

    if flow_bars_1m:
        for fb in flow_bars_1m:
            ts_sec = _parse_epoch_sec(fb.get("time"))
            if ts_sec is None:
                continue
            bt = ts_sec - (ts_sec % 60)
            c_val = max(0.0, float(fb.get("call_premium_usd") or 0.0))
            p_val = max(0.0, float(fb.get("put_premium_usd") or 0.0))
            d = bars_by_t.setdefault(bt, {"cb": 0.0, "cs": 0.0, "pb": 0.0, "ps": 0.0})
            d["cb"] += c_val
            d["pb"] += p_val

    if not orders_by_t and not bars_by_t:
        return []

    pulse_by_t: dict[int, list[dict[str, Any]]] = {}
    for m in (pulse_markers or []):
        ts_sec = _parse_epoch_sec(m.get("ts_ms") or m.get("time"))
        if ts_sec is not None:
            bt = ts_sec - (ts_sec % 60)
            pulse_by_t.setdefault(bt, []).append(m)

    micro_by_t: dict[int, list[dict[str, Any]]] = {}
    for s in (micro_signals or []):
        if not s.get("verified", True):
            continue
        ts_sec = _parse_epoch_sec(s.get("ts_ms") or s.get("time"))
        if ts_sec is not None:
            bt = ts_sec - (ts_sec % 60)
            micro_by_t.setdefault(bt, []).append(s)

    vwap_map: dict[int, dict[str, Any]] = {
        int(v["time"]): v for v in (vwap_series or []) if v.get("time") is not None
    }

    # Causal rolling technical context (EMA9, EMA21, ATR14)
    ema9: list[float] = []
    ema21: list[float] = []
    atr14: list[float] = []
    for i, b in enumerate(ordered):
        c = float(b["close"])
        h = float(b["high"])
        lo = float(b["low"])
        ema9.append(c if i == 0 else 0.2 * c + 0.8 * ema9[-1])
        ema21.append(c if i == 0 else (2.0 / 22.0) * c + (20.0 / 22.0) * ema21[-1])
        tr = (h - lo) if i == 0 else max(h - lo, abs(h - float(ordered[i - 1]["close"])), abs(lo - float(ordered[i - 1]["close"])))
        atr14.append(tr if i == 0 else (atr14[-1] * 13.0 + tr) / 14.0)

    hist_ord: dict[str, list[float]] = {"net": [], "abs_net": [], "cb": [], "pb": []}
    hist_bar: dict[str, list[float]] = {"net": [], "abs_net": [], "cb": [], "pb": []}
    last_dir_ts: dict[str, int] = {"BULL": -1, "BEAR": -1}
    clusters: list[dict[str, Any]] = []
    zero_f = {"cb": 0.0, "cs": 0.0, "pb": 0.0, "ps": 0.0}
    cross_smt = compute_cross_index_smt(ordered, sibling_bars_1m) if sibling_bars_1m else None
    cross_by_t = cross_smt["by_time"] if cross_smt else {}
    dual_by_t = (cross_smt.get("dual_sweep") or {}).get("by_time") or {} if cross_smt else {}
    qt_state = compute_qt_and_climax_state(ordered)
    qt_by_t = qt_state["by_time"]

    for i, b in enumerate(ordered):
        t = int(b["time"])
        o, h, lo, c = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])
        rng = max(1e-4, h - lo)
        atr = max(1e-4, atr14[i])

        if orders_by_t and (t in orders_by_t or hist_ord["net"]):
            fo = orders_by_t.get(t, zero_f)
            on = (fo["cb"] + fo["ps"]) - (fo["pb"] + fo["cs"])
            hist_ord["net"].append(on)
            hist_ord["abs_net"].append(abs(on))
            hist_ord["cb"].append(fo["cb"])
            hist_ord["pb"].append(fo["pb"])

        if bars_by_t:
            fb = bars_by_t.get(t, zero_f)
            bn = (fb["cb"] + fb["ps"]) - (fb["pb"] + fb["cs"])
            hist_bar["net"].append(bn)
            hist_bar["abs_net"].append(abs(bn))
            hist_bar["cb"].append(fb["cb"])
            hist_bar["pb"].append(fb["pb"])

        if i < 6:
            continue

        if len(hist_ord["net"]) >= 6:
            active_src = "ORDERS"
            hh = hist_ord
            f = orders_by_t.get(t, zero_f)
            floor_unit = 120_000.0
            default_unit = 180_000.0
        elif len(hist_bar["net"]) >= 6:
            active_src = "FLOW_BARS"
            hh = hist_bar
            f = bars_by_t.get(t, zero_f)
            floor_unit = 20_000.0
            default_unit = 50_000.0
        else:
            continue

        n_h = len(hh["net"])
        net_1m = hh["net"][-1]
        prev_net_1m = hh["net"][-2]

        # Adaptive causal flow scale strictly within the active source's own history
        recent_abs = sorted(x for x in hh["abs_net"][max(0, n_h - 31) : n_h - 1] if x > 0)
        flow_unit = recent_abs[len(recent_abs) // 2] if len(recent_abs) >= 5 else default_unit
        flow_unit = max(floor_unit, flow_unit)

        net_2m = sum(hh["net"][-2:])
        prev_net_3m = sum(hh["net"][-5:-2])
        cb_2m = sum(hh["cb"][-2:])
        pb_2m = sum(hh["pb"][-2:])
        peak_cb_6m = max(sum(hh["cb"][max(0, j - 1) : j + 1]) for j in range(max(1, n_h - 7), n_h - 1))
        peak_pb_6m = max(sum(hh["pb"][max(0, j - 1) : j + 1]) for j in range(max(1, n_h - 7), n_h - 1))

        vp = vwap_map.get(t, {})
        vw = float(vp.get("vwap") or c)
        sd = max(0.5 * atr, float(vp.get("upper1") or c) - vw)
        z_vwap = (c - vw) / max(1e-4, sd)
        move_8m = c - float(ordered[max(0, i - 8)]["close"])

        win10 = ordered[max(0, i - 10):i]
        lo10 = min(float(x["low"]) for x in win10)
        hi10 = max(float(x["high"]) for x in win10)
        win15 = ordered[max(0, i - 15):i]
        hi15 = max(float(x["high"]) for x in win15)

        prev_b = ordered[i - 1]
        prev_c, prev_h, prev_lo = float(prev_b["close"]), float(prev_b["high"]), float(prev_b["low"])

        bull_tags: list[str] = []
        bear_tags: list[str] = []

        # Pillar 1: 买卖翻多 / 买卖翻空 (net flow flip + bar close confirm)
        bull_flip = (
            (net_1m >= 0.85 * flow_unit and prev_net_1m <= 0.15 * flow_unit)
            or (net_2m >= 1.0 * flow_unit and prev_net_3m <= 0.2 * flow_unit)
        ) and c > o and c >= prev_c
        bear_flip = (
            (net_1m <= -0.85 * flow_unit and prev_net_1m >= -0.15 * flow_unit)
            or (net_2m <= -1.0 * flow_unit and prev_net_3m >= -0.2 * flow_unit)
        ) and c < o and c <= prev_c
        if bull_flip:
            bull_tags.append("▲买卖翻多")
        if bear_flip:
            bear_tags.append("▼买卖翻空")

        # Pillar 2: 承接吸收 / 派发压制
        low_wick = (min(o, c) - lo) / rng
        up_wick = (h - max(o, c)) / rng
        at_support = (
            (lo <= lo10 + 0.35 * atr)
            or (prev_lo <= lo10 + 0.25 * atr and c > prev_h)
            or (abs(lo - vw) <= 0.4 * atr and c > vw)
        )
        if at_support and (f["ps"] > f["pb"] or net_1m >= 0.5 * flow_unit) and c > o and (low_wick >= 0.25 or (c - o) >= 0.4 * atr):
            bull_tags.append("▲承接吸收")

        at_resist = (
            (h >= hi10 - 0.35 * atr)
            or (prev_h >= hi10 - 0.25 * atr and c < prev_lo)
            or (z_vwap >= 1.15)
        )
        bear_dist_flow = (
            (f["cs"] >= 0.8 * max(1.0, f["cb"]) and f["cs"] >= flow_unit)
            or (net_1m <= -0.7 * flow_unit)
        )
        if at_resist and bear_dist_flow and c < o and (up_wick >= 0.25 or (o - c) >= 0.5 * atr):
            bear_tags.append("▼派发压制")

        # Pillar 3: ★Put空竭 / ★Call多竭
        if peak_pb_6m >= 1.2 * flow_unit and pb_2m <= 0.35 * peak_pb_6m and c > o and c > prev_c and net_2m > 0:
            bull_tags.append("★Put空竭")

        stretched_hi = (h >= hi15 - 0.3 * atr) or (prev_h >= hi15 - 0.3 * atr) or (z_vwap >= 1.15)
        call_exhaust_flow = (
            (peak_cb_6m >= 1.8 * flow_unit and cb_2m <= 0.60 * peak_cb_6m)
            or (f["cs"] >= 1.1 * flow_unit and f["cs"] >= 0.75 * max(1.0, f["cb"]))
            or (f["pb"] >= 0.8 * flow_unit and f["cb"] < peak_cb_6m * 0.5)
        )
        if stretched_hi and c < o and call_exhaust_flow:
            bear_tags.append("★Call多竭")

        # Pillar 4: ⚡点火 / ⚡中继点火 / ⚡空头反转 (with Anti-Chase Guard)
        pm_win = [m for off in (0, -60) for m in pulse_by_t.get(t + off, [])]
        overbought = (z_vwap >= 1.25 and move_8m >= 2.8 * atr) or (z_vwap >= 1.85)
        oversold = (z_vwap <= -1.25 and move_8m <= -2.8 * atr) or (z_vwap <= -1.85)

        bull_flow = net_1m >= 1.1 * flow_unit and (c - o) >= 0.45 * atr
        bear_flow = net_1m <= -1.1 * flow_unit and (o - c) >= 0.45 * atr
        has_bull_ig = (
            any(m.get("direction") == "BULL" for m in pm_win)
            or bull_flow
        ) and c > o
        has_bear_ig = (
            any(m.get("direction") == "BEAR" for m in pm_win)
            or bear_flow
        ) and c < o

        if has_bull_ig and not bear_tags and not overbought:
            bull_tags.append("⚡中继点火" if ema9[i] >= ema21[i] else "⚡多头点火")
            if minute_ignition is not None and bull_flow and active_src == "ORDERS":
                minute_ignition[t] = "BULL"
        if has_bear_ig and not bull_tags and not oversold:
            bear_tags.append("⚡空头点火" if ema9[i] <= ema21[i] else "⚡空头反转")
            if minute_ignition is not None and bear_flow and active_src == "ORDERS":
                minute_ignition[t] = "BEAR"

        # Anti-chase suppression on stretched extensions
        if overbought and len(bull_tags) < 3:
            bull_tags = []
        if oversold and len(bear_tags) < 3:
            bear_tags = []

        # Pillar 5 (bonus confirmation): verified L1/Flex microstructure signal
        mc_win = [s for off in (0, -60, -120) for s in micro_by_t.get(t + off, [])]
        if bull_tags and any(s.get("direction") == "BULL" for s in mc_win):
            bull_tags.append("◆微结构")
        if bear_tags and any(s.get("direction") == "BEAR" for s in mc_win):
            bear_tags.append("◆微结构")

        side: str | None = None
        tags: list[str] = []
        if len(bull_tags) >= 2 and len(bull_tags) > len(bear_tags):
            side, tags = "BULL", bull_tags
        elif len(bear_tags) >= 2 and len(bear_tags) > len(bull_tags):
            side, tags = "BEAR", bear_tags

        single_cisd_trap = False
        opposing_dual_sweep = False
        dual_sweep_kind: str | None = None
        if side and cross_by_t:
            # Causal 4-minute cross-index SMT & Dual-CISD check
            win_smt = [cross_by_t[t - off] for off in (0, 60, 120, 180, 240) if (t - off) in cross_by_t]
            if side == "BULL":
                has_smt = any(w["smt_bull"] for w in win_smt)
                cisd_st = cross_by_t[t]["bull_cisd_status"] if t in cross_by_t else "NONE"
            else:
                has_smt = any(w["smt_bear"] for w in win_smt)
                cisd_st = cross_by_t[t]["bear_cisd_status"] if t in cross_by_t else "NONE"
            if cisd_st == "CONFIRMED" or has_smt:
                tags.append("◆双指SMT/CISD")
            elif cisd_st == "SINGLE_ONLY_TRAP":
                single_cisd_trap = True
                tags.append("⚠单指CISD陷阱")

        if side and dual_by_t:
            win_dual = [ev for off in (0, 60, 120, 180, 240, 300) for ev in dual_by_t.get(t - off, [])]
            match_cont = any(ev["kind"] == "DUAL_SWEEP_CONT" and ev["direction"] == side for ev in win_dual)
            match_single = any(ev["kind"] == "SINGLE_SWEEP_REVERSAL" and ev["direction"] == side for ev in win_dual)
            match_reclaim = any(ev["kind"] == "DUAL_SWEEP_RECLAIM" and ev["direction"] == side for ev in win_dual)
            opp_cont = any(ev["kind"] == "DUAL_SWEEP_CONT" and ev["direction"] != side for ev in win_dual)
            if match_cont:
                dual_sweep_kind = "DUAL_SWEEP_CONT"
                tags.append("⚡双扫顺势")
            elif match_single:
                dual_sweep_kind = "SINGLE_SWEEP_REVERSAL"
                tags.append("★单扫反转")
            elif match_reclaim:
                dual_sweep_kind = "DUAL_SWEEP_RECLAIM"
                tags.append("⚠双扫假破")
            if opp_cont:
                opposing_dual_sweep = True
                tags.append("⚠逆双扫顺势")

        qt_rec = qt_by_t.get(t) or {}
        q4_climax_locked = bool(side and qt_rec.get("q4_climax_lock_dir") == side)
        if q4_climax_locked:
            tags.append("⚠Q4禁追锁")

        if side:
            eff_tier = min(len(tags), 2) if (single_cisd_trap or opposing_dual_sweep or q4_climax_locked) else len(tags)
            cooldown = 120 if eff_tier >= 3 else 300
            if (t - last_dir_ts[side]) >= cooldown:
                last_dir_ts[side] = t
                et_hm = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(ET).strftime("%H:%M")
                clusters.append({
                    "time": t,
                    "ts_ms": t * 1000,
                    "et_time": et_hm,
                    "direction": side,
                    "tier": eff_tier,
                    "tags": tags,
                    "single_cisd_trap": single_cisd_trap,
                    "dual_sweep_kind": dual_sweep_kind,
                    "qt_seq": qt_rec.get("qt_seq"),
                    "qt_is_369": bool(qt_rec.get("is_369")),
                    "t90_open": qt_rec.get("t90_open"),
                    "ny_lunch_chop": bool(qt_rec.get("ny_lunch_chop")),
                    "q4_climax_locked": q4_climax_locked,
                    "price": round(c, 4),
                    "high": round(h, 4),
                    "low": round(lo, 4),
                    "z_vwap": round(z_vwap, 2),
                    "label": " · ".join(tags),
                    "source": active_src,
                })

    return clusters
