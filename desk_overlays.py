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
import re
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_early_close

ET = ZoneInfo("America/New_York")
_OCC_RE = re.compile(r"^([A-Z]+?)(\d{6})([CP])(\d{8})$")
_FLOW_BUY_SIDES = frozenset({"A", "AA", "ASK", "AT_ASK", "ABOVE_ASK"})
_FLOW_SELL_SIDES = frozenset({"B", "BB", "BID", "AT_BID", "BELOW_BID"})
_FLOW_WINDOWS: dict[str, int | None] = {
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "all": None,
}


def _parse_ts_utc(raw: Any) -> datetime | None:
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        if not math.isfinite(v) or v <= 0:
            return None
        sec = v / 1000.0 if v > 1e11 else v
        try:
            return datetime.fromtimestamp(sec, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    s = str(raw).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_occ_symbol_safe(sym: Any) -> tuple[str, str, str, float] | None:
    s = str(sym or "").strip().upper().split(":")[-1]
    if not s:
        return None
    m = _OCC_RE.match(s)
    if not m:
        return None
    raw_tk, yymmdd, right, strike_raw = m.groups()
    yy, mm, dd = int(yymmdd[:2]), int(yymmdd[2:4]), int(yymmdd[4:6])
    exp = f"20{yy:02d}-{mm:02d}-{dd:02d}"
    strike = int(strike_raw) / 1000.0
    if not math.isfinite(strike) or strike <= 0:
        return None
    tk = "SPX" if raw_tk in ("SPX", "SPXW") else raw_tk
    return tk, exp, right, strike


def _classify_flow_side(side_raw: Any) -> str:
    s = str(side_raw or "").strip().upper()
    if s in _FLOW_BUY_SIDES:
        return "BUY"
    if s in _FLOW_SELL_SIDES:
        return "SELL"
    return "MID"


def compute_intraday_refs(
    bars_1m: list[dict[str, Any]],
    *,
    session_date_et: str | None = None,
) -> dict[str, Any]:
    """Compute strictly causal OR30 (09:30–10:00 ET) high/low/mid and running session H/L midpoint."""
    empty = {
        "available": False,
        "or30_high": None,
        "or30_low": None,
        "or30_mid": None,
        "or30_complete": False,
        "or30_bars": 0,
        "session_high": None,
        "session_low": None,
        "session_mid": None,
        "session_mid_series": [],
    }
    if not bars_1m:
        return empty

    dedup: dict[int, dict[str, Any]] = {}
    for b in bars_1m:
        try:
            t = int(b["time"])
            hi = float(b["high"])
            lo = float(b["low"])
        except (KeyError, TypeError, ValueError):
            continue
        if not (math.isfinite(hi) and math.isfinite(lo) and hi > 0 and lo > 0):
            continue
        dedup[t] = {"time": t, "high": max(hi, lo), "low": min(hi, lo)}
    if not dedup:
        return empty

    ordered = [dedup[t] for t in sorted(dedup)]
    sess = session_date_et or datetime.fromtimestamp(ordered[0]["time"], tz=timezone.utc).astimezone(ET).date().isoformat()
    try:
        rth_start = int(datetime.fromisoformat(f"{sess}T09:30:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
        or30_end = int(datetime.fromisoformat(f"{sess}T10:00:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
    except ValueError:
        return empty

    or30_bars = [b for b in ordered if rth_start <= b["time"] < or30_end]
    if or30_bars:
        or30_high: float | None = round(max(b["high"] for b in or30_bars), 4)
        or30_low: float | None = round(min(b["low"] for b in or30_bars), 4)
        or30_mid: float | None = round(0.5 * (or30_high + or30_low), 4)
        or30_complete = any(b["time"] >= or30_end for b in ordered)
    else:
        or30_high = or30_low = or30_mid = None
        or30_complete = False

    rth_bars = [b for b in ordered if b["time"] >= rth_start]
    walk = rth_bars if rth_bars else ordered
    run_hi = walk[0]["high"]
    run_lo = walk[0]["low"]
    mid_series: list[dict[str, Any]] = []
    for b in walk:
        if b["high"] > run_hi:
            run_hi = b["high"]
        if b["low"] < run_lo:
            run_lo = b["low"]
        mid_series.append({"time": b["time"], "value": round(0.5 * (run_hi + run_lo), 4)})

    return {
        "available": True,
        "or30_high": or30_high,
        "or30_low": or30_low,
        "or30_mid": or30_mid,
        "or30_complete": or30_complete,
        "or30_bars": len(or30_bars),
        "session_high": round(run_hi, 4),
        "session_low": round(run_lo, 4),
        "session_mid": round(0.5 * (run_hi + run_lo), 4),
        "session_mid_series": mid_series,
    }


def normalize_flow_order(
    row: dict[str, Any],
    *,
    default_ticker: str = "SPX",
    session_date_et: str | None = None,
) -> dict[str, Any] | None:
    """Normalize a live or historical flow order row for the right-sidebar overview."""
    if not isinstance(row, dict):
        return None
    if row.get("kind") not in (None, "order"):
        return None

    raw_sym = str(row.get("contract_symbol") or row.get("option_symbol") or "").strip().upper().split(":")[-1]
    parsed = _parse_occ_symbol_safe(raw_sym)
    want_tk = str(default_ticker or "").strip().upper()
    if want_tk in ("SPX", "SPXW"):
        want_tk = "SPX"

    if parsed is not None:
        tk, occ_exp, occ_right, occ_strike = parsed
    else:
        raw_tk = str(row.get("ticker") or want_tk or "").strip().upper()
        tk = "SPX" if raw_tk in ("SPX", "SPXW") else raw_tk
        occ_exp = str(row.get("expiration") or "").strip()
        occ_right = str(row.get("right") or "").strip().upper()
        try:
            occ_strike = float(row.get("strike")) if row.get("strike") is not None else 0.0
        except (TypeError, ValueError):
            return None

    if want_tk and tk and tk != want_tk:
        return None

    right = str(row.get("right") or occ_right).strip().upper()
    if right not in ("C", "P"):
        return None
    try:
        strike = float(row.get("strike") if row.get("strike") is not None else occ_strike)
        prem = float(row.get("premium_usd") or 0.0)
        cts = float(row.get("contracts") if row.get("contracts") is not None else (row.get("size") or 0.0))
    except (TypeError, ValueError, OverflowError):
        return None
    if not (math.isfinite(strike) and strike > 0 and math.isfinite(prem) and prem > 0 and math.isfinite(cts) and cts > 0):
        return None

    dt = _parse_ts_utc(
        row.get("ts_utc")
        or row.get("occurred_at")
        or row.get("occurredAt")
        or row.get("timestamp")
    )
    if dt is None:
        return None

    exp = str(row.get("expiration") or occ_exp).strip() or None
    side_raw = str(row.get("side") or "").strip().upper()
    side_cls = _classify_flow_side(side_raw)
    if isinstance(row.get("is_0dte"), bool):
        is_0dte = row["is_0dte"]
    elif exp and session_date_et:
        is_0dte = (exp == session_date_et)
    else:
        is_0dte = False

    et_dt = dt.astimezone(ET)
    return {
        "ts_sec": dt.timestamp(),
        "ts_utc": dt.isoformat(),
        "et_time": et_dt.strftime("%H:%M:%S"),
        "ticker": tk or want_tk,
        "contract_symbol": raw_sym,
        "expiration": exp,
        "right": right,
        "strike": round(strike, 4),
        "side": side_raw,
        "side_cls": side_cls,
        "premium_usd": prem,
        "contracts": cts,
        "has_sweep": bool(row.get("has_sweep")),
        "is_0dte": is_0dte,
    }


def _fmt_strike_label(strike: float, right: str) -> str:
    s = str(int(round(strike))) if abs(strike - round(strike)) < 1e-6 else f"{strike:g}"
    return f"{s}{right}"


def compute_flow_overview(
    orders: list[dict[str, Any]],
    *,
    spot: float | None = None,
    ticker: str = "SPX",
    session_date_et: str | None = None,
    gex_live: dict[str, Any] | None = None,
    window: str = "5m",
    min_prem: float = 10000.0,
    right_filter: str = "ALL",
    direction: str = "ALL",
    only_0dte: bool = False,
    only_sweep: bool = False,
    atm_band_pts: float | None = None,
    now_utc: datetime | None = None,
    anchor_mode: str = "AUTO",
) -> dict[str, Any]:
    """Aggregate in-memory option flow orders into ratio bar, ATM chip tape, streak banner, and strike ladder."""
    tk = str(ticker or "SPX").strip().upper()
    if tk in ("SPX", "SPXW"):
        tk = "SPX"
    win_key = str(window or "5m").strip().lower()
    if win_key not in _FLOW_WINDOWS:
        win_key = "5m"
    win_sec = _FLOW_WINDOWS[win_key]

    try:
        min_prem_f = float(min_prem)
    except (TypeError, ValueError):
        min_prem_f = 10000.0
    if not math.isfinite(min_prem_f) or min_prem_f < 0:
        min_prem_f = 10000.0

    rf = str(right_filter or "ALL").strip().upper()
    if rf not in ("ALL", "C", "P"):
        rf = "ALL"
    dir_f = str(direction or "ALL").strip().upper()
    if dir_f not in ("ALL", "BUY", "SELL"):
        dir_f = "ALL"

    norm: list[dict[str, Any]] = []
    for row in (orders or []):
        item = normalize_flow_order(row, default_ticker=tk, session_date_et=session_date_et)
        if item is not None:
            norm.append(item)
    norm.sort(key=lambda o: o["ts_sec"])

    max_ts = norm[-1]["ts_sec"] if norm else None
    if win_sec is None:
        win_orders = norm
        resolved_anchor_mode = "FULL_SESSION"
        anchor_ts = max_ts
    elif max_ts is None:
        win_orders = []
        resolved_anchor_mode = "EMPTY"
        anchor_ts = now_utc.timestamp() if now_utc is not None else None
    else:
        if anchor_mode == "LIVE_CLOCK" and now_utc is not None:
            anchor_ts = now_utc.timestamp()
            resolved_anchor_mode = "LIVE_CLOCK"
        elif anchor_mode == "AUTO" and now_utc is not None and 0 <= (now_utc.timestamp() - max_ts) <= 900:
            anchor_ts = now_utc.timestamp()
            resolved_anchor_mode = "LIVE_CLOCK"
        else:
            anchor_ts = max_ts
            resolved_anchor_mode = "LAST_ORDER"
        cutoff = anchor_ts - win_sec
        win_orders = [o for o in norm if cutoff <= o["ts_sec"] <= anchor_ts]

    # Compute side coverage BEFORE direction filter so ASK_ONLY sources are explicitly disclosed.
    if not win_orders:
        side_coverage = "EMPTY"
    else:
        n_buy = sum(1 for o in win_orders if o["side_cls"] == "BUY")
        n_sell = sum(1 for o in win_orders if o["side_cls"] == "SELL")
        n_mid = len(win_orders) - n_buy - n_sell
        if n_buy > 0 and n_sell > 0:
            side_coverage = "TWO_SIDED"
        elif n_buy > 0 and n_sell == 0 and n_mid == 0:
            side_coverage = "ASK_ONLY"
        else:
            side_coverage = "PARTIAL"

    filtered: list[dict[str, Any]] = []
    for o in win_orders:
        if o["premium_usd"] < min_prem_f:
            continue
        if rf != "ALL" and o["right"] != rf:
            continue
        if dir_f != "ALL" and o["side_cls"] != dir_f:
            continue
        if only_0dte and not o["is_0dte"]:
            continue
        if only_sweep and not o["has_sweep"]:
            continue
        filtered.append(o)

    call_usd = call_cts = put_usd = put_cts = 0.0
    call_cnt = put_cnt = 0
    for o in filtered:
        if o["right"] == "C":
            call_usd += o["premium_usd"]
            call_cts += o["contracts"]
            call_cnt += 1
        else:
            put_usd += o["premium_usd"]
            put_cts += o["contracts"]
            put_cnt += 1
    total_usd = call_usd + put_usd
    call_pct = round(call_usd / total_usd * 100.0, 1) if total_usd > 0 else None
    put_pct = round(100.0 - call_pct, 1) if call_pct is not None else None

    ref_spot = float(spot) if (isinstance(spot, (int, float)) and not isinstance(spot, bool) and math.isfinite(spot) and spot > 0) else None
    if atm_band_pts is not None and math.isfinite(atm_band_pts) and atm_band_pts > 0:
        band = float(atm_band_pts)
    elif ref_spot is not None:
        band = max(20.0, round(ref_spot * 0.003, 1)) if tk == "SPX" else max(1.0, round(ref_spot * 0.005, 2))
    else:
        band = None

    atm_candidates = (
        [o for o in filtered if abs(o["strike"] - ref_spot) <= band]
        if (ref_spot is not None and band is not None)
        else filtered
    )
    atm_tape = [
        {
            "et_time": o["et_time"],
            "ts_sec": o["ts_sec"],
            "strike": o["strike"],
            "right": o["right"],
            "side": o["side"],
            "side_cls": o["side_cls"],
            "premium_usd": round(o["premium_usd"], 2),
            "contracts": round(o["contracts"], 2),
            "has_sweep": o["has_sweep"],
            "is_0dte": o["is_0dte"],
        }
        for o in reversed(atm_candidates[-36:])
    ]

    streak: dict[str, Any] = {"active": False}
    if atm_tape and atm_tape[0]["side_cls"] == "BUY":
        lead_right = atm_tape[0]["right"]
        run: list[dict[str, Any]] = []
        for item in atm_tape:
            if item["side_cls"] == "BUY" and item["right"] == lead_right:
                run.append(item)
            else:
                break
        if len(run) >= 3:
            seen_lbls: list[str] = []
            for item in sorted(run, key=lambda x: x["strike"]):
                lbl = _fmt_strike_label(item["strike"], item["right"])
                if lbl not in seen_lbls:
                    seen_lbls.append(lbl)
            streak = {
                "active": True,
                "right": lead_right,
                "count": len(run),
                "strikes": seen_lbls,
                "total_usd": round(sum(x["premium_usd"] for x in run), 2),
                "latest_et": run[0]["et_time"],
                "latest_ts_sec": run[0]["ts_sec"],
            }

    # GEX wall tag lookup
    gex_summary = (gex_live or {}).get("summary") or {}
    wall_defs = (
        ("KING", gex_summary.get("king_strike_usd")),
        ("CW", gex_summary.get("call_wall_strike_usd")),
        ("PW", gex_summary.get("put_wall_strike_usd")),
    )
    valid_walls: list[tuple[str, float]] = []
    for tag, val in wall_defs:
        if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
            valid_walls.append((tag, float(val)))

    by_strike: dict[float, dict[str, Any]] = {}
    for o in filtered:
        k = o["strike"]
        row = by_strike.get(k)
        if row is None:
            tags = [tag for tag, wpx in valid_walls if abs(k - wpx) < 1e-6]
            row = {
                "strike": k,
                "call_usd": 0.0,
                "call_contracts": 0.0,
                "call_count": 0,
                "call_buy_usd": 0.0,
                "put_usd": 0.0,
                "put_contracts": 0.0,
                "put_count": 0,
                "put_buy_usd": 0.0,
                "total_usd": 0.0,
                "is_max_call": False,
                "is_max_put": False,
                "gex_tags": tags,
            }
            by_strike[k] = row
        if o["right"] == "C":
            row["call_usd"] += o["premium_usd"]
            row["call_contracts"] += o["contracts"]
            row["call_count"] += 1
            if o["side_cls"] == "BUY":
                row["call_buy_usd"] += o["premium_usd"]
        else:
            row["put_usd"] += o["premium_usd"]
            row["put_contracts"] += o["contracts"]
            row["put_count"] += 1
            if o["side_cls"] == "BUY":
                row["put_buy_usd"] += o["premium_usd"]
        row["total_usd"] += o["premium_usd"]

    max_call_usd = 0.0
    max_call_strike: float | None = None
    max_put_usd = 0.0
    max_put_strike: float | None = None
    for row in by_strike.values():
        if row["call_usd"] > max_call_usd:
            max_call_usd = row["call_usd"]
            max_call_strike = row["strike"]
        if row["put_usd"] > max_put_usd:
            max_put_usd = row["put_usd"]
            max_put_strike = row["strike"]
    if max_call_strike is not None and max_call_usd > 0:
        by_strike[max_call_strike]["is_max_call"] = True
    if max_put_strike is not None and max_put_usd > 0:
        by_strike[max_put_strike]["is_max_put"] = True

    total_strikes = len(by_strike)
    rows = list(by_strike.values())
    if len(rows) > 45:
        keep_keys: set[float] = set()
        if max_call_strike is not None:
            keep_keys.add(max_call_strike)
        if max_put_strike is not None:
            keep_keys.add(max_put_strike)
        if ref_spot is not None:
            ranked = sorted(rows, key=lambda r: abs(r["strike"] - ref_spot))
        else:
            ranked = sorted(rows, key=lambda r: r["total_usd"], reverse=True)
        for r in ranked:
            if len(keep_keys) >= 45:
                break
            keep_keys.add(r["strike"])
        rows = [r for r in rows if r["strike"] in keep_keys]
    rows.sort(key=lambda r: r["strike"], reverse=True)

    for r in rows:
        for fld in ("call_usd", "call_contracts", "call_buy_usd", "put_usd", "put_contracts", "put_buy_usd", "total_usd"):
            r[fld] = round(r[fld], 2)

    anchor_et = (
        datetime.fromtimestamp(anchor_ts, tz=timezone.utc).astimezone(ET).strftime("%H:%M:%S ET")
        if anchor_ts is not None
        else None
    )

    return {
        "window_anchor_et": anchor_et,
        "window_anchor_mode": resolved_anchor_mode,
        "side_coverage": side_coverage,
        "atm_band_pts": band,
        "summary": {
            "call_usd": round(call_usd, 2),
            "call_count": call_cnt,
            "call_contracts": round(call_cts, 2),
            "put_usd": round(put_usd, 2),
            "put_count": put_cnt,
            "put_contracts": round(put_cts, 2),
            "total_usd": round(total_usd, 2),
            "total_count": call_cnt + put_cnt,
            "call_pct": call_pct,
            "put_pct": put_pct,
        },
        "atm_tape": atm_tape,
        "streak": streak,
        "strikes": rows,
        "total_strikes": total_strikes,
        "max_call_usd": round(max_call_usd, 2),
        "max_put_usd": round(max_put_usd, 2),
        "max_call_strike": max_call_strike,
        "max_put_strike": max_put_strike,
        "spot": ref_spot,
        "filtered_count": len(filtered),
        "raw_count": len(norm),
        "filters": {
            "window": win_key,
            "min_prem": min_prem_f,
            "right": rf,
            "direction": dir_f,
            "only_0dte": bool(only_0dte),
            "only_sweep": bool(only_sweep),
        },
    }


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
    session_date_et: str | None = None,
    rth_only: bool = True,
) -> dict[str, Any]:
    """Compute strictly causal intraday VWAP & ±1σ/±2σ bands.

    - Equities/ETFs with volume: exact volume-weighted VWAP (`VOLUME_VWAP`).
    - Cash index (SPX without volume): weights by option premium flow (`FLOW_VWAP`)
      if matching flow bars exist, otherwise equal-weight (`TWAP`).
    - When `rth_only=True`, resets accumulation at `09:30:00 ET` of the session date
      (falling back to all input bars only if no bar is >= 09:30 ET).
    """
    if not bars_1m:
        return {"basis": "NONE", "label": "无K线", "anchor": "NONE", "series": []}

    ordered = sorted(bars_1m, key=lambda x: int(x["time"]))
    anchor = "ALL_BARS"
    calc_bars = ordered
    if rth_only:
        sess = session_date_et or datetime.fromtimestamp(int(ordered[-1]["time"]), tz=timezone.utc).astimezone(ET).date().isoformat()
        try:
            rth_start = int(datetime.fromisoformat(f"{sess}T09:30:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
            rth_bars = [b for b in ordered if int(b["time"]) >= rth_start]
            if rth_bars:
                calc_bars = rth_bars
                anchor = "RTH_0930"
            else:
                anchor = "PREMARKET_ONLY"
        except ValueError:
            anchor = "ALL_BARS"

    has_vol = (not is_index) and any((b.get("volume") or 0.0) > 0 for b in calc_bars)
    flow_by_t = {
        int(fb["time"]): max(0.0, float(fb.get("call_premium_usd") or 0.0) + float(fb.get("put_premium_usd") or 0.0))
        for fb in (flow_bars_1m or [])
        if fb.get("time") is not None
    }
    has_flow_weights = (not has_vol) and any(flow_by_t.get(int(b["time"]), 0.0) > 0 for b in calc_bars)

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

    for b in calc_bars:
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

    return {"basis": basis, "label": label, "anchor": anchor, "series": series}


def _compute_amt_value_boxes(bars_5m: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Strictly causal AMT compact horizontal value-area boxes ([VAL..VAH], POC, Judas wicks, break/reclaim)."""
    n = len(bars_5m)
    if n < 7:
        return []

    atr5: list[float] = []
    for i, b in enumerate(bars_5m):
        h, lo = float(b["high"]), float(b["low"])
        prev_c = float(bars_5m[i - 1]["close"]) if i > 0 else float(b["close"])
        tr = (h - lo) if i == 0 else max(h - lo, abs(h - prev_c), abs(lo - prev_c))
        atr5.append(tr if i == 0 else (atr5[-1] * 13.0 + tr) / 14.0)

    boxes: list[dict[str, Any]] = []
    active_box: dict[str, Any] | None = None
    last_done_idx = -2

    for i, b in enumerate(bars_5m):
        o, h, lo, c = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])
        t = int(b["time"])
        a5 = max(1e-4, atr5[i])
        prev_c = float(bars_5m[i - 1]["close"]) if i > 0 else o

        # Check recent broken boxes for 4-bar failed-breakout reclaim
        for bx in boxes:
            if bx["status"] in ("BREAK_BULL", "BREAK_BEAR") and not bx.get("reclaimed"):
                b_idx = bx["_break_idx"]
                if i > b_idx and i - b_idx <= 4:
                    box_h = max(1e-4, bx["vah"] - bx["val"])
                    if bx["status"] == "BREAK_BULL":
                        if h > bx["_ext_p"]:
                            bx["_ext_p"] = h
                            bx["_ext_t"] = t
                        if (bx["_ext_p"] - bx["vah"]) < box_h * 2.2 and (bx["vah"] - c) > max(a5 * 0.08, box_h * 0.10):
                            bx["judas_hi"] = {"time": bx["_ext_t"], "price": round(bx["_ext_p"], 4)}
                            bx["reclaimed"] = True
                            bx["reclaim_time"] = t
                            bx["status"] = "ACTIVE"
                            bx["end_time"] = t
                            active_box = bx
                            break
                    else:
                        if lo < bx["_ext_p"]:
                            bx["_ext_p"] = lo
                            bx["_ext_t"] = t
                        if (bx["val"] - bx["_ext_p"]) < box_h * 2.2 and (c - bx["val"]) > max(a5 * 0.08, box_h * 0.10):
                            bx["judas_lo"] = {"time": bx["_ext_t"], "price": round(bx["_ext_p"], 4)}
                            bx["reclaimed"] = True
                            bx["reclaim_time"] = t
                            bx["status"] = "ACTIVE"
                            bx["end_time"] = t
                            active_box = bx
                            break

        if active_box is not None and i > active_box["_last_idx"]:
            vah, val = active_box["vah"], active_box["val"]
            box_h = max(1e-4, vah - val)
            if (c - vah > a5 * 0.15 and prev_c - vah > 0.0) or (c - vah > max(a5 * 0.40, box_h * 0.28) and (c - o) >= a5 * 0.35):
                active_box["status"] = "BREAK_BULL"
                active_box["break_time"] = t
                active_box["break_price"] = round(h, 4)
                active_box["end_time"] = t
                active_box["_break_idx"] = i
                active_box["_ext_p"] = h
                active_box["_ext_t"] = t
                last_done_idx = i
                active_box = None
            elif (val - c > a5 * 0.15 and val - prev_c > 0.0) or (val - c > max(a5 * 0.40, box_h * 0.28) and (o - c) >= a5 * 0.35):
                active_box["status"] = "BREAK_BEAR"
                active_box["break_time"] = t
                active_box["break_price"] = round(lo, 4)
                active_box["end_time"] = t
                active_box["_break_idx"] = i
                active_box["_ext_p"] = lo
                active_box["_ext_t"] = t
                last_done_idx = i
                active_box = None
            else:
                pk_min = max(a5 * 0.16, box_h * 0.12)
                if h > vah + pk_min and (active_box["judas_hi"] is None or h >= active_box["judas_hi"]["price"]):
                    active_box["judas_hi"] = {"time": t, "price": round(h, 4)}
                if lo < val - pk_min and (active_box["judas_lo"] is None or lo <= active_box["judas_lo"]["price"]):
                    active_box["judas_lo"] = {"time": t, "price": round(lo, 4)}
                active_box["end_time"] = t
                active_box["_last_idx"] = i

        if active_box is None and i >= 6:
            for win_n in (18, 14, 10, 7):
                s_idx = i - win_n + 1
                if s_idx < last_done_idx + 2 or s_idx < 0:
                    continue
                seg = bars_5m[s_idx : i + 1]
                body_his = [max(float(x["open"]), float(x["close"])) for x in seg]
                body_los = [min(float(x["open"]), float(x["close"])) for x in seg]
                hi_vals = sorted((float(x["high"]) for x in seg), reverse=True)
                lo_vals = sorted(float(x["low"]) for x in seg)
                b_t = max(body_his)
                b_b = min(body_los)
                sp = max(b_t - b_b, 1e-4)
                sec_hi = hi_vals[1] if len(hi_vals) >= 2 else hi_vals[0]
                sec_lo = lo_vals[1] if len(lo_vals) >= 2 else lo_vals[0]
                vah = max(b_t, min(sec_hi, b_t + 0.25 * sp))
                val = min(b_b, max(sec_lo, b_b - 0.25 * sp))
                bx_h = vah - val
                if bx_h < a5 * 0.75 or bx_h > a5 * 2.4:
                    continue
                half_n = win_n / 2.0
                s_md = 0.0
                for k, x in enumerate(seg):
                    mid_k = 0.5 * (max(float(x["open"]), float(x["close"])) + min(float(x["open"]), float(x["close"])))
                    s_md += (-0.5 if k < half_n else 0.5) * mid_k
                if abs(s_md) > 0.32 * bx_h * half_n:
                    continue
                if abs(float(seg[-1]["close"]) - float(seg[0]["open"])) > 0.62 * bx_h:
                    continue
                # Rotation & midpoint visits
                u_z = vah - 0.26 * bx_h
                l_z = val + 0.26 * bx_h
                z_s = 0
                alt = 0
                mid_hits = 0
                for x in seg:
                    xh, xl, xo, xc = float(x["high"]), float(x["low"]), float(x["open"]), float(x["close"])
                    if xh >= u_z and xl > l_z:
                        ns = 1
                    elif xl <= l_z and xh < u_z:
                        ns = -1
                    elif xh >= u_z and xl <= l_z and (xh - xl) <= 0.78 * bx_h:
                        ns = 1 if xc >= xo else -1
                    else:
                        ns = z_s
                    if ns != z_s:
                        alt += 1
                        z_s = ns
                    if xh >= val + 0.25 * bx_h and xl <= vah - 0.25 * bx_h:
                        mid_hits += 1
                if alt < 3 or mid_hits * 2 < win_n:
                    continue
                # Record isolated outlier wick as Judas sweep
                max_hi_x = max(seg, key=lambda x: float(x["high"]))
                min_lo_x = min(seg, key=lambda x: float(x["low"]))
                j_hi = (
                    {"time": int(max_hi_x["time"]), "price": round(float(max_hi_x["high"]), 4)}
                    if float(max_hi_x["high"]) > vah + a5 * 0.16
                    else None
                )
                j_lo = (
                    {"time": int(min_lo_x["time"]), "price": round(float(min_lo_x["low"]), 4)}
                    if float(min_lo_x["low"]) < val - a5 * 0.16
                    else None
                )
                active_box = {
                    "start_time": int(seg[0]["time"]),
                    "end_time": t,
                    "vah": round(vah, 4),
                    "val": round(val, 4),
                    "poc": round(0.5 * (vah + val), 4),
                    "status": "ACTIVE",
                    "break_time": None,
                    "break_price": None,
                    "reclaimed": False,
                    "reclaim_time": None,
                    "judas_hi": j_hi,
                    "judas_lo": j_lo,
                    "tf": "M5",
                    "_last_idx": i,
                    "_break_idx": -1,
                    "_ext_p": 0.0,
                    "_ext_t": t,
                }
                boxes.append(active_box)
                break

    cleaned: list[dict[str, Any]] = []
    for bx in boxes[-6:]:
        cleaned.append({k: v for k, v in bx.items() if not k.startswith("_")})
    return cleaned


def _compute_mtf_cisds(bars_1m: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Strictly causal progressive M5 / M15 CISD segments with invalidation cleanup."""
    if len(bars_1m) < 10:
        return []
    last_bar_end = int(bars_1m[-1]["time"]) + 60
    results: list[dict[str, Any]] = []

    for tf_label, step in (("M5", 300), ("M15", 900)):
        agg = aggregate_candles(bars_1m, step)
        # Strictly exclude any incomplete forming higher-TF bar
        done_bars = [b for b in agg if int(b["time"]) + step <= last_bar_end]
        if len(done_bars) < 3:
            continue

        bull_run_open: float | None = None
        bull_run_time: int | None = None
        bull_run_ext: float | None = None
        bear_run_open: float | None = None
        bear_run_time: int | None = None
        bear_run_ext: float | None = None
        tf_cisds: list[dict[str, Any]] = []

        for i, b in enumerate(done_bars):
            bt = int(b["time"])
            op, hi, lo, cl = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])

            # Invalidate prior CISDs strictly if subsequent bar pierces extreme_price
            for rec in tf_cisds:
                if rec["invalidated"]:
                    continue
                if bt > rec["break_time"]:
                    if rec["direction"] == "BULL" and lo < rec["extreme_price"]:
                        rec["invalidated"] = True
                    elif rec["direction"] == "BEAR" and hi > rec["extreme_price"]:
                        rec["invalidated"] = True
                    else:
                        rec["end_time"] = min(bt, rec["break_time"] + 3 * step)

            # Check bullish CISD (close breaks above start open of prior bearish run)
            if cl > op and bear_run_open is not None and bear_run_time is not None and cl > bear_run_open:
                tf_cisds.append({
                    "tf": tf_label,
                    "direction": "BULL",
                    "orig_time": bear_run_time,
                    "break_time": bt,
                    "end_time": min(int(bars_1m[-1]["time"]), bt + 3 * step),
                    "price": round(bear_run_open, 4),
                    "extreme_price": round(min(lo, bear_run_ext if bear_run_ext is not None else lo), 4),
                    "invalidated": False,
                })
                bear_run_open = None
                bear_run_time = None
                bear_run_ext = None

            # Check bearish CISD (close breaks below start open of prior bullish run)
            if cl < op and bull_run_open is not None and bull_run_time is not None and cl < bull_run_open:
                tf_cisds.append({
                    "tf": tf_label,
                    "direction": "BEAR",
                    "orig_time": bull_run_time,
                    "break_time": bt,
                    "end_time": min(int(bars_1m[-1]["time"]), bt + 3 * step),
                    "price": round(bull_run_open, 4),
                    "extreme_price": round(max(hi, bull_run_ext if bull_run_ext is not None else hi), 4),
                    "invalidated": False,
                })
                bull_run_open = None
                bull_run_time = None
                bull_run_ext = None

            # Update opposite delivery run anchors
            if cl < op:
                if i == 0 or float(done_bars[i - 1]["close"]) >= float(done_bars[i - 1]["open"]):
                    bear_run_open = op
                    bear_run_time = bt
                    bear_run_ext = lo
                else:
                    bear_run_ext = lo if bear_run_ext is None else min(bear_run_ext, lo)
            elif cl > op:
                if i == 0 or float(done_bars[i - 1]["close"]) <= float(done_bars[i - 1]["open"]):
                    bull_run_open = op
                    bull_run_time = bt
                    bull_run_ext = hi
                else:
                    bull_run_ext = hi if bull_run_ext is None else max(bull_run_ext, hi)

        results.extend([r for r in tf_cisds if not r["invalidated"]])

    results.sort(key=lambda r: (r["break_time"], 1 if r["tf"] == "M15" else 0))
    return results[-8:]


def compute_ict_overlays(
    bars_1m: list[dict[str, Any]],
    *,
    prev_close: float | None = None,
    session_date_et: str | None = None,
) -> dict[str, Any]:
    """Compute strictly causal ICT levels: IBH/IBL, Gap Mid, FVG + fill_pct/mitigation, BSL/SSL sweeps, AMT boxes, MTF CISDs, Killzones."""
    if not bars_1m:
        return {
            "session_open": None,
            "prev_close": prev_close,
            "gap_mid": None,
            "ibh": None,
            "ibl": None,
            "fvgs": [],
            "first_p_fvg": None,
            "sweeps": [],
            "amt_boxes": [],
            "cisds": [],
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
                "fill_pct": 0.0,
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
                "fill_pct": 0.0,
                "_created_idx": i,
            })

    # Causal mitigation, fill_pct & IFVG inversion pass strictly after FVG creation bar
    for fvg in fvgs:
        c_idx = fvg.pop("_created_idx")
        f_top, f_bot = float(fvg["top"]), float(fvg["bottom"])
        f_span = max(1e-6, f_top - f_bot)
        mid_lvl = 0.5 * (f_top + f_bot)
        max_fill = 0.0
        for j in range(c_idx + 1, len(ordered)):
            bj = ordered[j]
            bt = int(bj["time"])
            b_open = float(bj["open"])
            b_close = float(bj["close"])
            body_lo = min(b_open, b_close)
            body_hi = max(b_open, b_close)
            if fvg["kind"] == "BULL_FVG":
                if body_lo < f_top:
                    max_fill = max(max_fill, min(1.0, (f_top - body_lo) / f_span))
                if not fvg["mitigated"] and float(bj["low"]) <= mid_lvl:
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = bt
                    fvg["end_time"] = bt
                if b_close < f_bot:
                    fvg["inverted"] = True
                    fvg["inverted_time"] = bt
                    fvg["inverted_kind"] = "BEAR_IFVG"
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = fvg["mitigated_time"] or bt
                    fvg["end_time"] = bt
                    max_fill = 1.0
                    break
            else:
                if body_hi > f_bot:
                    max_fill = max(max_fill, min(1.0, (body_hi - f_bot) / f_span))
                if not fvg["mitigated"] and float(bj["high"]) >= mid_lvl:
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = bt
                    fvg["end_time"] = bt
                if b_close > f_top:
                    fvg["inverted"] = True
                    fvg["inverted_time"] = bt
                    fvg["inverted_kind"] = "BULL_IFVG"
                    fvg["mitigated"] = True
                    fvg["mitigated_time"] = fvg["mitigated_time"] or bt
                    fvg["end_time"] = bt
                    max_fill = 1.0
                    break
        fvg["fill_pct"] = round(max_fill, 3)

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

    bars_5m_done = [b for b in aggregate_candles(ordered, 300) if int(b["time"]) + 300 <= last_time + 60]
    amt_boxes = _compute_amt_value_boxes(bars_5m_done)
    cisds = _compute_mtf_cisds(ordered)

    return {
        "session_open": round(session_open, 4),
        "prev_close": round(prev_close, 4) if prev_close is not None else None,
        "gap_mid": gap_mid,
        "ibh": ibh,
        "ibl": ibl,
        "fvgs": recent_fvgs,
        "first_p_fvg": first_p_fvg,
        "sweeps": sweeps[-10:],
        "amt_boxes": amt_boxes,
        "cisds": cisds,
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
    rth_regime_by_time: dict[int, dict[str, Any]] | None = None,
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
                    sibling_solo_high_trap = bool(
                        kind == "SINGLE_SWEEP_REVERSAL" and side_key == "HIGH" and solo_sweeper == "SIBLING"
                    )
                    reg = (rth_regime_by_time or {}).get(t)
                    orh_shield_suppressed = bool(
                        side_key == "HIGH"
                        and reg
                        and reg.get("orh_shield_active")
                        and kind in ("DUAL_SWEEP_RECLAIM", "SINGLE_SWEEP_REVERSAL")
                    )
                    if kind == "DUAL_SWEEP_CONT":
                        ev_label = "⚡双扫顺势▲" if direction == "BULL" else "⚡双扫顺势▼"
                    elif kind == "DUAL_SWEEP_RECLAIM":
                        ev_label = "⚠双扫收回▼" if direction == "BEAR" else "⚠双扫收回▲"
                    elif sibling_solo_high_trap:
                        ev_label = "⚠QQQ独扫慎空"
                    else:
                        ev_label = "★单扫反转▲" if direction == "BULL" else "★单扫反转▼"
                    ev = {
                        "time": t,
                        "pool": p_name,
                        "side": side_key,
                        "kind": kind,
                        "direction": direction,
                        "solo_sweeper": solo_sweeper,
                        "sibling_solo_high_trap": sibling_solo_high_trap,
                        "orh_shield_suppressed": orh_shield_suppressed,
                        "label": ev_label,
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


def compute_rth_regime_state(
    bars_1m: list[dict[str, Any]],
    *,
    vwap_series: list[dict[str, Any]] | None = None,
    bars_1d: list[dict[str, Any]] | None = None,
    gex_live: dict[str, Any] | None = None,
    session_date_et: str | None = None,
    is_index: bool = False,
    is_nq_like: bool = False,
) -> dict[str, Any]:
    """Strictly causal v23.11 RTH regime engine: OR15, 09:45 dual-anchor, 10:30 ORH shield, imUse, Range Cliff (incl. GEX walls) & tempo-inverted 2nd break."""
    if not bars_1m:
        return {"by_time": {}, "latest": None, "sh2_events": []}

    dedup: dict[int, dict[str, Any]] = {}
    for b in bars_1m:
        try:
            t = int(b["time"])
            op, hi, lo, cl = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])
        except (KeyError, TypeError, ValueError):
            continue
        if not all(math.isfinite(x) and x > 0 for x in (op, hi, lo, cl)):
            continue
        dedup[t] = {"time": t, "open": op, "high": max(hi, lo), "low": min(hi, lo), "close": cl}
    if not dedup:
        return {"by_time": {}, "latest": None, "sh2_events": []}

    ordered = [dedup[t] for t in sorted(dedup)]
    sess = session_date_et or datetime.fromtimestamp(ordered[-1]["time"], tz=timezone.utc).astimezone(ET).date().isoformat()
    try:
        sess_date = datetime.fromisoformat(f"{sess}T00:00:00").date()
        early_close = is_nyse_early_close(sess_date)
    except ValueError:
        early_close = False

    # Completed prior trading days only (strictly < sess)
    pdh: float | None = None
    pdl: float | None = None
    hist_daily_range_ema: float | None = None
    if bars_1d:
        prior_days = sorted(
            (b for b in bars_1d if isinstance(b.get("time"), str) and b["time"] < sess),
            key=lambda b: b["time"],
        )
        if prior_days:
            last_d = prior_days[-1]
            try:
                pdh = float(last_d["high"])
                pdl = float(last_d["low"])
                if not (math.isfinite(pdh) and math.isfinite(pdl) and pdh > 0 and pdl > 0):
                    pdh = pdl = None
            except (KeyError, TypeError, ValueError):
                pdh = pdl = None
            ema_r: float | None = None
            for d_row in prior_days[-20:]:
                try:
                    dh, dl = float(d_row["high"]), float(d_row["low"])
                except (KeyError, TypeError, ValueError):
                    continue
                if math.isfinite(dh) and math.isfinite(dl) and dh >= dl > 0:
                    rng_d = dh - dl
                    ema_r = rng_d if ema_r is None else (0.8 * ema_r + 0.2 * rng_d)
            hist_daily_range_ema = ema_r

    vwap_map: dict[int, float] = {}
    for pt in (vwap_series or []):
        try:
            vt = int(pt["time"])
            vv = float(pt["vwap"])
            if math.isfinite(vv) and vv > 0:
                vwap_map[vt] = vv
        except (KeyError, TypeError, ValueError):
            continue

    gex_summary = (gex_live or {}).get("summary") or {}
    gex_cw: float | None = None
    gex_pw: float | None = None
    try:
        raw_cw = gex_summary.get("call_wall_strike_usd")
        if raw_cw is not None and math.isfinite(float(raw_cw)) and float(raw_cw) > 0:
            gex_cw = float(raw_cw)
        raw_pw = gex_summary.get("put_wall_strike_usd")
        if raw_pw is not None and math.isfinite(float(raw_pw)) and float(raw_pw) > 0:
            gex_pw = float(raw_pw)
    except (TypeError, ValueError):
        pass

    by_time: dict[int, dict[str, Any]] = {}
    sh2_events: list[dict[str, Any]] = []
    atr14 = 0.0
    prev_close: float | None = None
    prev_vwap: float | None = None

    pre_ny_high: float | None = None
    pre_ny_low: float | None = None
    open_930: float | None = None
    or15_high: float | None = None
    or15_low: float | None = None
    or15_complete = False
    anc945: int | None = None
    orh_broken_before_1030 = False

    # Tempo-inverted 2nd break state trackers
    w_res: dict[str, Any] = {"wall": None, "t1": None, "rt": 0.0, "ex": None, "done": False}
    w_sup: dict[str, Any] = {"wall": None, "t1": None, "rt": 0.0, "ex": None, "done": False}
    min_bull_dt = 55 if (is_index and not is_nq_like) else 40 if is_nq_like else 25

    last_rec: dict[str, Any] | None = None
    for i, b in enumerate(ordered):
        t = b["time"]
        op, hi, lo, cl = b["open"], b["high"], b["low"], b["close"]
        rng = max(hi - lo, 1e-4)
        tr = (hi - lo) if i == 0 else max(hi - lo, abs(hi - prev_close), abs(lo - prev_close))  # type: ignore[operator]
        atr14 = tr if i == 0 else (atr14 * 13.0 + tr) / 14.0
        cur_atr = max(atr14, 1e-4)
        cur_vwap = vwap_map.get(t)

        dt_et = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(ET)
        clk = dt_et.time()

        if time(8, 0) <= clk < time(9, 30):
            pre_ny_high = hi if pre_ny_high is None else max(pre_ny_high, hi)
            pre_ny_low = lo if pre_ny_low is None else min(pre_ny_low, lo)
        if time(9, 30) <= clk < time(9, 45):
            if open_930 is None:
                open_930 = op
            or15_high = hi if or15_high is None else max(or15_high, hi)
            or15_low = lo if or15_low is None else min(or15_low, lo)
        elif clk >= time(9, 45) and not or15_complete and or15_high is not None and or15_low is not None:
            or15_complete = True
            if open_930 is None:
                open_930 = op
            if prev_close is not None and prev_vwap is not None:
                anc945 = (1 if prev_close > open_930 else -1) + (1 if prev_close > prev_vwap else -1)
            else:
                anc945 = 0

        # Compute expected intraday range (im_use)
        if or15_complete and or15_high is not None and or15_low is not None:
            or15_rng = max(or15_high - or15_low, 2.0 * cur_atr)
            if hist_daily_range_ema is not None:
                im_use: float | None = 0.65 * hist_daily_range_ema + 0.92 * or15_rng
                im_source = "HIST_AND_OR15"
            else:
                im_use = 1.8 * or15_rng
                im_source = "OR15_FALLBACK"
        elif hist_daily_range_ema is not None:
            im_use = hist_daily_range_ema
            im_source = "HIST_DAILY_EMA"
        else:
            im_use = None
            im_source = "MISSING"

        # Latch walls for Tempo-Inverted 2nd break right when OR15 completes
        if or15_complete and im_use is not None and open_930 is not None and w_res["wall"] is None and or15_high is not None and or15_low is not None:
            mx_w = 0.85 * im_use
            r_cand = or15_high
            for p_alt in (pdh, pre_ny_high):
                if p_alt is not None and p_alt >= or15_high and (p_alt - open_930) <= mx_w:
                    r_cand = max(r_cand, p_alt)
            w_res["wall"] = r_cand
            s_cand = or15_low
            for p_alt in (pdl, pre_ny_low):
                if p_alt is not None and p_alt <= or15_low and (open_930 - p_alt) <= mx_w:
                    s_cand = min(s_cand, p_alt)
            w_sup["wall"] = s_cand

        # ORH breakout latch (09:45-10:30 ET) & active shield (09:55-10:55 ET)
        if or15_complete and or15_high is not None and time(9, 45) <= clk <= time(10, 30):
            if cl > or15_high + 0.15 * cur_atr:
                orh_broken_before_1030 = True
        orh_broken_back = bool(
            (im_use is not None and open_930 is not None and cl < open_930 - 0.12 * im_use)
            or (or15_low is not None and lo <= or15_low)
        )
        orh_shield_active = bool(orh_broken_before_1030 and time(9, 55) <= clk <= time(10, 55) and not orh_broken_back)

        # Tempo-inverted 2nd break step (09:45..14:25 ET)
        sh2_sig = 0
        if or15_complete and im_use is not None and cur_vwap is not None and time(9, 45) <= clk <= time(14, 25):
            for is_up, wt in ((True, w_res), (False, w_sup)):
                wall_p = wt["wall"]
                if wall_p is None or wt["done"]:
                    continue
                sgn = 1.0 if is_up else -1.0
                d_w = (cl - wall_p) * sgn
                d_v = (cl - cur_vwap) * sgn
                pb = (wall_p - (lo if is_up else hi)) * sgn
                cur_ext = hi if is_up else lo
                if wt["t1"] is None:
                    if (cur_ext - wall_p) * sgn >= -0.05 * cur_atr:
                        if d_v >= 0:
                            wt["t1"] = t
                            wt["rt"] = max(1e-4, pb) if d_w < -0.12 * cur_atr else 0.0
                            wt["ex"] = lo if is_up else hi
                        else:
                            wt["done"] = True
                else:
                    if d_v < -0.03 * im_use:
                        wt["done"] = True
                    else:
                        if wt["rt"] > 0.0 or d_w < -0.15 * cur_atr:
                            wt["rt"] = max(wt["rt"], pb)
                        wt["ex"] = min(wt["ex"], lo) if is_up else max(wt["ex"], hi)
                        dt_m = (t - wt["t1"]) / 60.0
                        in_rt = (0.045 * im_use <= wt["rt"] <= 0.32 * im_use)
                        body_ok = (cl - op) * sgn >= 0.45 * rng
                        if is_up:
                            hit = (
                                in_rt
                                and min_bull_dt <= dt_m <= 165.0
                                and d_w > 0.08 * cur_atr
                                and prev_close is not None
                                and prev_close <= wall_p + 0.08 * cur_atr
                                and body_ok
                            )
                        else:
                            hit = (
                                in_rt
                                and 5.0 <= dt_m <= 25.0
                                and d_w > 0.10 * cur_atr
                                and (open_930 is None or cl < open_930)
                                and body_ok
                            )
                        if hit:
                            sh2_sig = 1 if is_up else -1
                            wt["done"] = True
                            sh2_events.append({
                                "time": t,
                                "direction": "BULL" if is_up else "BEAR",
                                "kind": "SH2_BULL" if is_up else "SH2_BEAR",
                                "wall": round(wall_p, 4),
                                "price": round(cl, 4),
                                "dt_min": round(dt_m, 1),
                                "label": "二破▲" if is_up else "二破▼",
                            })
                            break

        # Range Cliff: nearest overhead & support walls (incl. GEX Call/Put Wall)
        up_cands: list[tuple[float, str, float]] = []
        dn_cands: list[tuple[float, str, float]] = []
        for nm, wp in (("PDH", pdh), ("Pre-NY H", pre_ny_high), ("Call Wall", gex_cw)):
            if wp is not None and wp - cl > 0.2 * cur_atr:
                up_cands.append((wp - cl, nm, wp))
        for nm, wp in (("PDL", pdl), ("Pre-NY L", pre_ny_low), ("Put Wall", gex_pw)):
            if wp is not None and cl - wp > 0.2 * cur_atr:
                dn_cands.append((cl - wp, nm, wp))

        def _cliff_zone(dist: float | None) -> tuple[float | None, str]:
            if dist is None or im_use is None or im_use <= 0:
                return None, "UNKNOWN"
            ratio = dist / im_use
            if ratio < 0.16:
                return round(ratio, 3), "BLOCK"
            if ratio < 0.26:
                return round(ratio, 3), "SCALP_15M"
            return round(ratio, 3), "SWING_60M"

        up_best = min(up_cands, key=lambda x: x[0]) if up_cands else None
        dn_best = min(dn_cands, key=lambda x: x[0]) if dn_cands else None
        up_ratio, cliff_up = _cliff_zone(up_best[0] if up_best else None)
        dn_ratio, cliff_dn = _cliff_zone(dn_best[0] if dn_best else None)

        is_op15_lock = time(9, 30) <= clk < time(9, 45)
        is_late_lock_1430 = clk >= time(14, 30)
        ny_lunch_chop = (not early_close) and (time(11, 45) <= clk < time(13, 15))
        if is_op15_lock:
            regime_badge = "🔒09:30禁追"
        elif orh_shield_active:
            regime_badge = "🛡️ORH护盾"
        elif ny_lunch_chop:
            regime_badge = "○午休"
        elif is_late_lock_1430:
            regime_badge = "⏸14:30锁"
        else:
            regime_badge = "★常规窗口"

        rec = {
            "time": t,
            "open_930": round(open_930, 4) if open_930 is not None else None,
            "or15_high": round(or15_high, 4) if or15_high is not None else None,
            "or15_low": round(or15_low, 4) if or15_low is not None else None,
            "or15_complete": or15_complete,
            "anc945": anc945,
            "vwap_now": round(cur_vwap, 4) if cur_vwap is not None else None,
            "above_vwap": (cl >= cur_vwap) if cur_vwap is not None else None,
            "orh_broken_before_1030": orh_broken_before_1030,
            "orh_shield_active": orh_shield_active,
            "im_use": round(im_use, 4) if im_use is not None else None,
            "im_source": im_source,
            "pdh": round(pdh, 4) if pdh is not None else None,
            "pdl": round(pdl, 4) if pdl is not None else None,
            "pre_ny_high": round(pre_ny_high, 4) if pre_ny_high is not None else None,
            "pre_ny_low": round(pre_ny_low, 4) if pre_ny_low is not None else None,
            "up_wall_name": up_best[1] if up_best else None,
            "up_wall_price": round(up_best[2], 4) if up_best else None,
            "up_wall_dist": round(up_best[0], 4) if up_best else None,
            "up_wall_ratio": up_ratio,
            "cliff_zone_up": cliff_up,
            "dn_wall_name": dn_best[1] if dn_best else None,
            "dn_wall_price": round(dn_best[2], 4) if dn_best else None,
            "dn_wall_dist": round(dn_best[0], 4) if dn_best else None,
            "dn_wall_ratio": dn_ratio,
            "cliff_zone_dn": cliff_dn,
            "sh2_sig": sh2_sig,
            "is_op15_lock": is_op15_lock,
            "is_late_lock_1430": is_late_lock_1430,
            "ny_lunch_chop": ny_lunch_chop,
            "regime_badge": regime_badge,
        }
        by_time[t] = rec
        last_rec = rec
        prev_close = cl
        prev_vwap = cur_vwap

    return {"by_time": by_time, "latest": last_rec, "sh2_events": sh2_events[-12:]}


def compute_qt_and_climax_state(bars_1m: list[dict[str, Any]]) -> dict[str, Any]:
    """Strictly causal Daye QT Sequence (Daily/90m/Micro/Nano N1-N4/3-6-9), R13 verdict, T90mO, NY Lunch Chop, and Q4 Climax Lock."""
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
        nano_q = min(4, max(1, int((cme_sec % 1350) // 337.5) + 1))
        qt_seq = f"{daily_q}-{m90_q}-{micro_q}"
        qt_full_code = f"{qt_seq}·N{nano_q}"
        is_369 = ((daily_q + m90_q + micro_q) % 3) == 0
        is_na369 = ((m90_q + micro_q + nano_q) % 3) == 0
        qt_any_369 = is_369 or is_na369
        qt_sc = daily_q * 100 + m90_q * 10 + micro_q

        if (
            qt_sc in (324, 332)
            or (qt_sc // 10 == 41 and micro_q != 2)
            or (micro_q == 4 and nano_q <= 2)
            or (qt_any_369 and nano_q == 2)
        ):
            r13_verdict = "TRAP_WASH"
            if qt_sc == 324:
                r13_label = "🚫3-2-4数据乱流"
            elif qt_sc == 332:
                r13_label = "⚠️3-3-2开盘诱盘"
            elif qt_sc // 10 == 41 and micro_q != 2:
                r13_label = "🚫4-1午休绞肉"
            elif micro_q == 4 and nano_q <= 2:
                r13_label = "🚫M4前段洗盘"
            else:
                r13_label = "⚠️369·N2禁接刀"
        elif (
            (micro_q in (2, 4) and nano_q == 3)
            or (not qt_any_369 and nano_q == 3)
            or (qt_sc in (333, 341, 342, 421, 423) and nano_q != 2)
        ):
            r13_verdict = "GOLD_S"
            if qt_sc == 433:
                r13_label = "⚡S级·MOC窗"
            elif micro_q in (2, 4) and nano_q == 3:
                r13_label = "★S级·N3反包✓"
            elif not qt_any_369 and nano_q == 3:
                r13_label = "🎯S级·净N3主推"
            else:
                r13_label = "🔥S级·黄金窗"
        elif nano_q == 4:
            r13_verdict = "LATE_N4_CAUTION"
            r13_label = "⚠️N4尾钝化慎追"
        else:
            r13_verdict = "NEUTRAL_A"
            r13_label = "✅A级·节拍对齐"

        is_n3_wait = micro_q in (2, 4) and nano_q <= 2
        if is_n3_wait:
            sec_left = 675 - (cme_sec % 1350)
            nx_suffix = "进N3反包★"
        elif micro_q == 4:
            sec_left = 5400 - (cme_sec % 5400)
            nx_suffix = f"换90m·Q{(m90_q % 4) + 1}"
        else:
            sec_left = 1350 - (cme_sec % 1350)
            nx369 = "⚡" if ((daily_q + m90_q + (micro_q % 4) + 1) % 3 == 0) else ""
            nx_name = "切M3主推" if micro_q == 2 else "切M2猎杀" if micro_q == 1 else "切M4变盘"
            nx_suffix = f"{nx_name}{nx369}"
        next_inflection_min = max(1, int((sec_left + 59) // 60))
        next_inflection_label = f"约{next_inflection_min}m{nx_suffix}"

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
            "nano_q": nano_q,
            "qt_seq": qt_seq,
            "qt_full_code": qt_full_code,
            "is_369": is_369,
            "is_na369": is_na369,
            "r13_verdict": r13_verdict,
            "r13_label": r13_label,
            "next_inflection_min": next_inflection_min,
            "next_inflection_label": next_inflection_label,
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
    rth_regime_by_time: dict[int, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Strictly causal dual-index SMT divergence & 4-minute Dual-CISD closure evaluator."""
    dual_sweep = compute_dual_index_opening_sweep(
        primary_bars_1m,
        sibling_bars_1m,
        rth_regime_by_time=rth_regime_by_time,
    )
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

    snap_raw = (
        gex.get("generated_at")
        or gex.get("as_of")
        or gex.get("timestamp")
        or gex.get("bucket_at")
    )
    snap_dt = _parse_ts_utc(snap_raw)
    snapshot_ts_utc = snap_dt.isoformat() if snap_dt is not None else None
    snapshot_et = snap_dt.astimezone(ET).strftime("%H:%M ET") if snap_dt is not None else None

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
        "snapshot_ts_utc": snapshot_ts_utc,
        "snapshot_et": snapshot_et,
        "strike_count": len(strikes),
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
