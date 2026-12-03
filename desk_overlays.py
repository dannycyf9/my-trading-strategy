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
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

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

    # Causal FVGs + causal mitigation tracking
    fvgs: list[dict[str, Any]] = []
    last_time = int(ordered[-1]["time"])
    for i in range(2, len(ordered)):
        b0, b2 = ordered[i - 2], ordered[i]
        spot_ref = max(1e-6, float(b2["close"]))
        min_gap = 0.0004 * spot_ref

        if float(b2["low"]) > float(b0["high"]) and (float(b2["low"]) - float(b0["high"])) >= min_gap:
            fvgs.append({
                "kind": "BULL_FVG",
                "start_time": int(b0["time"]),
                "end_time": last_time,
                "top": round(float(b2["low"]), 4),
                "bottom": round(float(b0["high"]), 4),
                "mitigated": False,
                "mitigated_time": None,
                "_created_idx": i,
            })
        elif float(b2["high"]) < float(b0["low"]) and (float(b0["low"]) - float(b2["high"])) >= min_gap:
            fvgs.append({
                "kind": "BEAR_FVG",
                "start_time": int(b0["time"]),
                "end_time": last_time,
                "top": round(float(b0["low"]), 4),
                "bottom": round(float(b2["high"]), 4),
                "mitigated": False,
                "mitigated_time": None,
                "_created_idx": i,
            })

    # Causal mitigation pass strictly after FVG creation bar
    for fvg in fvgs:
        c_idx = fvg.pop("_created_idx")
        mid_lvl = 0.5 * (fvg["top"] + fvg["bottom"])
        for j in range(c_idx + 1, len(ordered)):
            bj = ordered[j]
            if fvg["kind"] == "BULL_FVG" and float(bj["low"]) <= mid_lvl:
                fvg["mitigated"] = True
                fvg["mitigated_time"] = int(bj["time"])
                fvg["end_time"] = int(bj["time"])
                break
            if fvg["kind"] == "BEAR_FVG" and float(bj["high"]) >= mid_lvl:
                fvg["mitigated"] = True
                fvg["mitigated_time"] = int(bj["time"])
                fvg["end_time"] = int(bj["time"])
                break

    # Prioritize unmitigated + most recent FVGs (up to 12)
    recent_fvgs = fvgs[-12:]

    # Causal BSL/SSL liquidity sweeps using prior 15-bar confirmed swing pivots
    sweeps: list[dict[str, Any]] = []
    lookback = 15
    for i in range(lookback + 2, len(ordered)):
        win = ordered[i - lookback:i]
        prior_hi = max(float(x["high"]) for x in win)
        prior_lo = min(float(x["low"]) for x in win)
        bi = ordered[i]
        hi, lo, cl, op = float(bi["high"]), float(bi["low"]), float(bi["close"]), float(bi["open"])
        if hi > prior_hi and cl < prior_hi and cl < op:
            if not sweeps or (int(bi["time"]) - sweeps[-1]["time"]) >= 300:
                sweeps.append({"time": int(bi["time"]), "price": round(hi, 4), "kind": "BSL_SWEEP", "label": "BSL扫高"})
        elif lo < prior_lo and cl > prior_lo and cl > op:
            if not sweeps or (int(bi["time"]) - sweeps[-1]["time"]) >= 300:
                sweeps.append({"time": int(bi["time"]), "price": round(lo, 4), "kind": "SSL_SWEEP", "label": "SSL扫低"})

    # ET Macro / Killzone windows
    def _et_epoch(hm: str) -> int:
        return int(datetime.fromisoformat(f"{sess}T{hm}:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())

    sessions = [
        {"name": "Macro 1", "start": _et_epoch("09:50"), "end": _et_epoch("10:10"), "color": "rgba(59, 130, 246, 0.08)"},
        {"name": "Silver Bullet", "start": _et_epoch("10:00"), "end": _et_epoch("11:00"), "color": "rgba(99, 102, 241, 0.06)"},
        {"name": "Macro 2", "start": _et_epoch("10:50"), "end": _et_epoch("11:10"), "color": "rgba(59, 130, 246, 0.08)"},
        {"name": "PM SB", "start": _et_epoch("14:00"), "end": _et_epoch("15:00"), "color": "rgba(16, 185, 129, 0.06)"},
    ]

    return {
        "session_open": round(session_open, 4),
        "prev_close": round(prev_close, 4) if prev_close is not None else None,
        "gap_mid": gap_mid,
        "ibh": ibh,
        "ibl": ibl,
        "fvgs": recent_fvgs,
        "sweeps": sweeps[-10:],
        "sessions": sessions,
    }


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
