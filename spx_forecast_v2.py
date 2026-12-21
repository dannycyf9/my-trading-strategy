"""SPX rolling intraday scenario forecast (V2). No broker, network, strategy state, or training loop."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import mean, median
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_trading_day, nyse_close_hm
from research_archive import DEFAULT_RESEARCH_DIR, ResearchArchive
import spx_forecast as fc_v1
from spx_vertical import ts

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
VERSION = "spx_forecast_v2"
UI = Path(__file__).with_name("spx_forecast_ui.html")
DEFAULT_PULSE_DB = Path(__file__).with_name("state") / "spx_pulse_desk.sqlite3"
STEP = timedelta(minutes=5)
GRACE = timedelta(minutes=3)
OPEN_HM = (9, 30)
MORNING_ARCHIVE_END_HM = (13, 0)
ANCHOR_START_HM = (10, 5)
ANCHOR_END_HM = (15, 55)
BASE_HORIZON_STEPS = (1, 2, 3, 6, 9, 12)
SCORE_HORIZONS = (3, 6, 12)
COMMON_GEX_COVERAGE_MIN = 0.80
COMPLIANCE_NOTE = "路径 MAE、通道命中率与 v1 对照仅用于观察研究，不构成交易收益期望，也不用于晋级实盘策略"
ROW_ERRORS = (KeyError, TypeError, ValueError, AttributeError, OverflowError)
DIR_LABELS = {"up": "向上扩展", "range": "中枢震荡", "down": "向下扩展"}


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def number(val: object) -> float:
    if isinstance(val, bool) or not math.isfinite(float(val)):
        raise ValueError("invalid number")
    return float(val)


def session_open_dt(ds: str) -> datetime:
    return datetime.combine(date.fromisoformat(ds), time(*OPEN_HM), ET)


def session_close_dt(ds: str) -> datetime:
    d = date.fromisoformat(ds)
    return datetime.combine(d, time(*nyse_close_hm(d)), ET)


def morning_archive_end_dt(ds: str) -> datetime:
    d = date.fromisoformat(ds)
    return min(session_close_dt(ds), datetime.combine(d, time(*MORNING_ARCHIVE_END_HM), ET))


def build_horizon_steps(anchor_et: datetime, horizon_end_et: datetime) -> list[int]:
    rem = (horizon_end_et.astimezone(ET) - anchor_et.astimezone(ET)) // STEP
    if rem < 1:
        raise ValueError("anchor not strictly before horizon_end_et")
    steps = {s for s in BASE_HORIZON_STEPS if s <= rem}
    for s in range(18, rem, 6):
        steps.add(s)
    steps.add(rem)
    return sorted(steps)


def anchor_schedule(
    ds: str,
    *,
    start_hm: tuple[int, int] = ANCHOR_START_HM,
    end_hm: tuple[int, int] = ANCHOR_END_HM,
    horizon_end_et: datetime | None = None,
) -> list[datetime]:
    d = date.fromisoformat(ds)
    if not is_nyse_trading_day(d):
        return []
    close_dt = horizon_end_et.astimezone(ET) if horizon_end_et is not None else session_close_dt(ds)
    cur = datetime.combine(d, time(*start_hm), ET)
    end_dt = min(datetime.combine(d, time(*end_hm), ET), close_dt - STEP)
    out: list[datetime] = []
    while cur <= end_dt and cur < close_dt:
        out.append(cur)
        cur += STEP
    return out


def candle(bar: dict, expected: datetime) -> list[float]:
    if ts(bar["end_at"]) != expected or bar.get("ticker", "SPX") != "SPX":
        raise ValueError("misaligned SPX bars")
    o, h, low, c = (number(bar[k]) for k in ("open", "high", "low", "close"))
    if not 0 < low <= min(o, c) <= max(o, c) <= h:
        raise ValueError("invalid OHLC")
    return [o, h, low, c]


def nodes(snapshot: dict, ds: str, bucket: datetime) -> dict[float, float]:
    data = snapshot["data"]
    if (
        snapshot.get("_meta", {}).get("stale")
        or data["ticker"] != "SPX"
        or data["session_date_et"] != ds
        or ts(data["generated_at"]) != bucket
        or number(data["spot_usd"]) <= 0
    ):
        raise ValueError("wrong SPX snapshot")
    out: dict[float, float] = {}
    for row in data["cells"]:
        if row["expiration"] != ds:
            continue
        k = number(row["strike_usd"])
        if k <= 0 or k in out:
            raise ValueError("bad strike")
        out[k] = number(row["net_dealer_gex_usd"])
    if len(out) < 2 or not sum(abs(v) for v in out.values()):
        raise ValueError("insufficient 0DTE nodes")
    return out


def nodes_from_pulse_gex(
    snapshot: dict,
    ds: str,
    anchor_et: datetime,
    *,
    max_age_sec: int = 360,
) -> tuple[dict[float, float], datetime]:
    """Extract causal Top visible 0DTE GEX nodes from passive `pulse_gex_live`."""
    data = snapshot.get("data") if isinstance(snapshot.get("data"), dict) else snapshot
    if (
        not isinstance(data, dict)
        or data.get("ticker") != "SPX"
        or data.get("session_date_et") != ds
        or number(data.get("spot_usd")) <= 0
    ):
        raise ValueError("invalid pulse_gex_live payload")
    raw_ts = data.get("snapshot_at") or data.get("generated_at") or data.get("as_of")
    if not raw_ts:
        raise ValueError("pulse_gex_live missing timestamp")
    snap_dt = ts(str(raw_ts)).astimezone(ET)
    at = anchor_et.astimezone(ET)
    age = (at - snap_dt).total_seconds()
    if snap_dt > at + GRACE or age > max_age_sec:
        raise ValueError("pulse_gex_live stale or from future")
    strikes = data.get("strikes")
    if not isinstance(strikes, list):
        raise ValueError("pulse_gex_live missing strikes")
    out: dict[float, float] = {}
    for row in strikes:
        if not isinstance(row, dict):
            continue
        k = number(row["strike_usd"])
        if k <= 0 or k in out:
            continue
        out[k] = number(row["net_gex_usd"])
    if len(out) < 2 or not sum(abs(v) for v in out.values()):
        raise ValueError("insufficient pulse_gex_live nodes")
    return out, snap_dt


def dominance(gex: dict[float, float]) -> float:
    """Signed balance of visible nodes only. Never impute a missing strike."""
    return sum(gex.values()) / sum(abs(v) for v in gex.values())


def gex_30m_change(
    old_gex: dict[float, float] | None,
    cur_gex: dict[float, float],
) -> tuple[float, bool]:
    """Compute common-strike balance change with ADR-016/V2.3 80% coverage gate."""
    if not old_gex:
        return 0.0, True
    common = set(old_gex) & set(cur_gex)
    if not common:
        return 0.0, True
    old_abs = sum(abs(v) for v in old_gex.values())
    cur_abs = sum(abs(v) for v in cur_gex.values())
    if old_abs <= 0 or cur_abs <= 0:
        return 0.0, True
    cov_old = sum(abs(old_gex[k]) for k in common) / old_abs
    cov_cur = sum(abs(cur_gex[k]) for k in common) / cur_abs
    if min(cov_old, cov_cur) < COMMON_GEX_COVERAGE_MIN:
        return 0.0, True
    old_common_abs = sum(abs(old_gex[k]) for k in common)
    cur_common_abs = sum(abs(cur_gex[k]) for k in common)
    if old_common_abs <= 0 or cur_common_abs <= 0:
        return 0.0, True
    bal_old = sum(old_gex[k] for k in common) / old_common_abs
    bal_cur = sum(cur_gex[k] for k in common) / cur_common_abs
    return bal_cur - bal_old, False


def _strongest_wall(gex: dict[float, float], price: float, side: int) -> list[float] | None:
    cand = [(k, v) for k, v in gex.items() if (k - price) * side > 0]
    if not cand:
        return None
    k, v = max(cand, key=lambda item: (abs(item[1]), -item[0]))
    return [round(k, 2), round(v, 2)]


def _switch_reason(
    dominant_id: str,
    prev_id: str | None,
    price: float,
    intraday_mean: float,
    balance: float,
    change: float,
    gex_30m_degraded: bool,
) -> str | None:
    if prev_id is None or prev_id == dominant_id:
        return None
    parts: list[str] = []
    if price > intraday_mean:
        parts.append("站上均价基准")
    elif price < intraday_mean:
        parts.append("跌破均价基准")
    else:
        parts.append("贴近均价基准")
    if balance > 0.08:
        parts.append("可见正GEX占优")
    elif balance < -0.08:
        parts.append("可见负GEX占优")
    else:
        parts.append("可见GEX中性")
    if not gex_30m_degraded and abs(change) >= 0.03:
        parts.append("30m倾向转正" if change > 0 else "30m倾向转负")
    return f"{DIR_LABELS[prev_id]}→{DIR_LABELS[dominant_id]}：{'且'.join(parts)}"


def skipped_frame(
    ds: str,
    anchor_et: datetime,
    reason: str,
    *,
    horizon_end_et: datetime | None = None,
) -> dict:
    h_end = (horizon_end_et or session_close_dt(ds)).astimezone(ET)
    return {
        "version": VERSION,
        "date": ds,
        "ticker": "SPX",
        "anchor_et": anchor_et.isoformat(),
        "anchor_hm": anchor_et.strftime("%H:%M"),
        "horizon_end_et": h_end.isoformat(),
        "horizon_end_hm": h_end.strftime("%H:%M"),
        "horizon_steps": build_horizon_steps(anchor_et, h_end),
        "gex_source": "none",
        "issued": None,
        "status": "SKIPPED",
        "unavailable_reason": str(reason),
        "price": None,
        "unit": None,
        "intraday_mean": None,
        "balance": None,
        "change": None,
        "gex_30m_degraded": None,
        "pivot": None,
        "wall_above": None,
        "wall_below": None,
        "dominant_id": None,
        "flipped_from": None,
        "switch_reason": None,
        "reference_box": None,
        "nodes": [],
        "bar": None,
        "paths": [],
    }


def _resolve_gex_inputs(
    ds: str,
    at: datetime,
    opening: dict | None,
    current: dict,
    gex_source: str,
) -> tuple[dict[float, float] | None, dict[float, float]]:
    if gex_source == "pulse_gex_live":
        cur_gex, _ = nodes_from_pulse_gex(current, ds, at)
        if opening is None:
            return None, cur_gex
        try:
            old_gex, _ = nodes_from_pulse_gex(opening, ds, at - timedelta(minutes=30))
        except ROW_ERRORS:
            try:
                old_gex = nodes(opening, ds, at - 7 * STEP)
            except ROW_ERRORS:
                old_gex = None
        return old_gex, cur_gex
    if opening is None:
        raise ValueError("opening heatmap missing")
    return nodes(opening, ds, at - 7 * STEP), nodes(current, ds, at - STEP)


def issue_frame(
    ds: str,
    bars: list[dict],
    opening: dict | None,
    current: dict,
    *,
    anchor_et: datetime,
    received: datetime,
    issued: datetime,
    prev_frame: dict | None = None,
    horizon_end_et: datetime | None = None,
    gex_source: str = "spx_heatmap_5m",
) -> dict:
    """Frozen ADR-019 R2 causal rolling forecast frame projecting dynamically to `horizon_end_et`."""
    d = date.fromisoformat(ds)
    if not is_nyse_trading_day(d):
        raise ValueError("not a trading day")
    open_dt = session_open_dt(ds)
    close_dt = session_close_dt(ds)
    h_end = (horizon_end_et or close_dt).astimezone(ET)
    if h_end > close_dt:
        h_end = close_dt
    at = anchor_et.astimezone(ET)
    diff = at - open_dt
    total_bars, rem = divmod(diff, STEP)
    if rem or not (open_dt + 7 * STEP <= at < h_end):
        raise ValueError("anchor outside rolling session bounds")
    if not at <= received <= issued < at + GRACE:
        raise ValueError("outside grace window or invalid receipt order")
    if len(bars) != total_bars:
        raise ValueError(f"expected {total_bars} completed 5m bars through {at.strftime('%H:%M')}, got {len(bars)}")

    candles = [candle(b, open_dt + (i + 1) * STEP) for i, b in enumerate(bars)]
    old_gex, cur_gex = _resolve_gex_inputs(ds, at, opening, current, gex_source)

    price = candles[-1][3]
    intraday_mean = mean(c[3] for c in candles)
    unit = median(c[1] - c[2] for c in candles[-min(14, len(candles)):])
    if unit <= 0:
        raise ValueError("degenerate volatility unit")

    balance = dominance(cur_gex)
    change, degraded = gex_30m_change(old_gex, cur_gex)
    drift_mean = (price - intraday_mean) / unit
    open_drift = (price - candles[0][0]) / (4.0 * unit)
    recent_3 = (price - candles[-4][3]) / (2.0 * unit)
    bias = _clamp(0.55 * drift_mean + 0.25 * open_drift + 0.35 * recent_3, -1.0, 1.0)
    rotation = balance + (0.0 if degraded else 0.25 * change)

    raw_scores = {
        "up": max(0.05, 1.0 + 0.55 * bias - 0.20 * rotation),
        "range": max(0.05, 1.40 - 0.55 * abs(bias) + 0.35 * rotation),
        "down": max(0.05, 1.0 - 0.55 * bias - 0.20 * rotation),
    }
    score_sum = sum(raw_scores.values())

    near = [k for k in cur_gex if abs(k - price) <= 1.5 * unit]
    pivot = max(near, key=lambda k: (abs(cur_gex[k]), -k)) if near else intraday_mean
    pull = _clamp((pivot - price) / unit, -0.8, 0.8)
    vol_scale = _clamp(1.0 - 0.20 * balance, 0.75, 1.25)

    h_steps = build_horizon_steps(at, h_end)
    rem_steps = h_steps[-1]

    paths = []
    for name in sorted(raw_scores, key=lambda k: (-raw_scores[k], k)):
        targets: list[float] = []
        band_low: list[float] = []
        band_high: list[float] = []
        for s in h_steps:
            frac = s / rem_steps
            tau_h = s / 12.0
            amp = 1.90 * math.sqrt(tau_h) * vol_scale
            wave = (0.10 * math.sin(2.0 * math.pi * frac) * (1.0 - 0.35 * frac)) if rem_steps >= 6 else 0.0
            if name == "up":
                off = amp * (1.0 - wave)
            elif name == "down":
                off = -amp * (1.0 - wave)
            else:
                r_wave = (0.18 * math.sin(2.5 * math.pi * frac) * (1.0 - 0.50 * frac)) if rem_steps >= 4 else 0.0
                off = pull * (1.0 - math.exp(-s / 4.0)) + r_wave
            tgt = price + unit * off
            hw = unit * 0.42 * math.sqrt(s / 3.0) * vol_scale
            targets.append(round(tgt, 2))
            band_low.append(round(tgt - hw, 2))
            band_high.append(round(tgt + hw, 2))
        paths.append(
            {
                "id": name,
                "weight": round(raw_scores[name] / score_sum, 5),
                "targets": targets,
                "band_low": band_low,
                "band_high": band_high,
            }
        )

    dominant_id = paths[0]["id"]
    prev_id = prev_frame.get("dominant_id") if isinstance(prev_frame, dict) and prev_frame.get("status") == "OK" else None
    flipped_from = prev_id if prev_id and prev_id != dominant_id else None
    reason = _switch_reason(dominant_id, prev_id, price, intraday_mean, balance, change, degraded)

    last_tgt = paths[0]["targets"][-1]
    if dominant_id == "up":
        box_lo, box_hi = min(price - 0.65 * unit, last_tgt), max(price - 0.65 * unit, last_tgt)
    elif dominant_id == "down":
        box_lo, box_hi = min(last_tgt, price + 0.65 * unit), max(last_tgt, price + 0.65 * unit)
    else:
        box_lo = min(price, pivot) - 0.75 * unit
        box_hi = max(price, pivot) + 0.75 * unit

    frame = {
        "version": VERSION,
        "date": ds,
        "ticker": "SPX",
        "anchor_et": at.isoformat(),
        "anchor_hm": at.strftime("%H:%M"),
        "horizon_end_et": h_end.isoformat(),
        "horizon_end_hm": h_end.strftime("%H:%M"),
        "horizon_steps": h_steps,
        "gex_source": gex_source,
        "issued": issued.astimezone(UTC).isoformat(),
        "status": "OK",
        "unavailable_reason": None,
        "price": round(price, 2),
        "unit": round(unit, 6),
        "intraday_mean": round(intraday_mean, 4),
        "balance": round(balance, 6),
        "change": round(change, 6),
        "gex_30m_degraded": degraded,
        "pivot": round(pivot, 2),
        "wall_above": _strongest_wall(cur_gex, price, 1),
        "wall_below": _strongest_wall(cur_gex, price, -1),
        "dominant_id": dominant_id,
        "flipped_from": flipped_from,
        "switch_reason": reason,
        "reference_box": {
            "kind": "OBSERVATION_ONLY",
            "bias": dominant_id,
            "lower": round(box_lo, 2),
            "upper": round(box_hi, 2),
        },
        "nodes": sorted([round(k, 2), round(v, 2)] for k, v in cur_gex.items()),
        "bar": [round(x, 2) for x in candles[-1]],
        "paths": paths,
    }
    if at.time() == time(*ANCHOR_START_HM):
        frame["opening"] = [[round(x, 2) for x in c] for c in candles[:7]]
    return frame


def capture_frame(
    tap,
    ds: str,
    bars: list[dict],
    opening: dict | None,
    current: dict,
    *,
    anchor_et: datetime,
    snapshot_received: datetime,
    bars_received: datetime,
    clock,
    horizon_end_et: datetime | None = None,
    gex_source: str = "spx_heatmap_5m",
) -> dict:
    """Best-effort passive rolling V2 tap projecting through session close. Read side keeps version == 1."""
    at = anchor_et.astimezone(ET)
    if not at <= snapshot_received <= bars_received:
        raise ValueError("invalid receipt order")
    result = issue_frame(
        ds,
        bars,
        opening,
        current,
        anchor_et=at,
        received=bars_received,
        issued=clock(),
        horizon_end_et=horizon_end_et or session_close_dt(ds),
        gex_source=gex_source,
    )
    accepted = tap.tap_record(
        dataset=VERSION,
        record_key=f"{VERSION}:{ds}:{at.strftime('%H%M')}",
        ticker="SPX",
        session_date_et=ds,
        event_at_utc=at.astimezone(UTC).isoformat(),
        received_at_utc=result["issued"],
        payload=result,
        metadata={
            "source": "live.run_once" if gex_source == "spx_heatmap_5m" else "pulse.live_gex",
            "received_at_known": True,
            "snapshot_received": snapshot_received.isoformat(),
            "bars_received": bars_received.isoformat(),
        },
    )
    if accepted is False:
        raise RuntimeError("forecast v2 queue unavailable")
    return result


def originals(archive: ResearchArchive, dataset: str, ds: str | None = None) -> list[dict]:
    return [
        r
        for r in archive.read_latest_records(dataset=dataset, ticker="SPX", session_date_et=ds, latest_only=False)
        if isinstance(r, dict) and r.get("version") == 1
    ]


def _valid_vector(values: object, size: int, *, allow_none: bool = False) -> bool:
    if not isinstance(values, list) or len(values) != size:
        return False
    for v in values:
        if v is None:
            if not allow_none:
                return False
            continue
        if type(v) not in (int, float) or not math.isfinite(v):
            return False
    return True


def _valid_frame(pred: object) -> bool:
    if not isinstance(pred, dict) or pred.get("status") != "OK":
        return False
    if pred.get("version") != VERSION or pred.get("ticker") != "SPX":
        return False
    h_steps = pred.get("horizon_steps")
    if (
        not isinstance(h_steps, list)
        or not h_steps
        or not all(type(s) is int and s >= 1 for s in h_steps)
        or h_steps != sorted(set(h_steps))
    ):
        return False
    n_h = len(h_steps)
    req = [pred.get(k) for k in ("price", "unit", "intraday_mean", "balance", "change", "pivot")]
    if not _valid_vector(req, 6) or pred["unit"] <= 0 or pred["price"] <= 0:
        return False
    if not _valid_vector(pred.get("bar"), 4):
        return False
    nodes_val = pred.get("nodes")
    if not isinstance(nodes_val, list) or len(nodes_val) < 2 or not all(_valid_vector(n, 2) for n in nodes_val):
        return False
    paths = pred.get("paths")
    if not isinstance(paths, list) or len(paths) != 3:
        return False
    if {p.get("id") for p in paths if isinstance(p, dict)} != {"up", "range", "down"}:
        return False
    for p in paths:
        if (
            not isinstance(p, dict)
            or not _valid_vector([p.get("weight")], 1)
            or not 0.0 <= p["weight"] <= 1.0
            or not _valid_vector(p.get("targets"), n_h, allow_none=True)
            or not _valid_vector(p.get("band_low"), n_h, allow_none=True)
            or not _valid_vector(p.get("band_high"), n_h, allow_none=True)
        ):
            return False
    box = pred.get("reference_box")
    if not isinstance(box, dict) or not _valid_vector([box.get("lower"), box.get("upper")], 2):
        return False
    return True


def _v1_target_at(v1_forecast: dict | None, target_end_et: datetime, ds: str) -> float | None:
    if not isinstance(v1_forecast, dict) or not v1_forecast.get("paths"):
        return None
    v1_at = fc_v1.anchor(ds)
    step_idx, rem = divmod(target_end_et.astimezone(ET) - v1_at, STEP)
    if rem or not 1 <= step_idx <= fc_v1.LAST:
        return None
    top_targets = v1_forecast["paths"][0].get("targets") or []
    if len(top_targets) != len(fc_v1.CHECKS):
        return None
    j = next((idx for idx, ck in enumerate(fc_v1.CHECKS) if ck >= step_idx), None)
    if j is None:
        return None
    prev_step = fc_v1.CHECKS[j - 1] if j > 0 else 0
    prev_val = top_targets[j - 1] if j > 0 else float(v1_forecast["price"])
    return prev_val + (top_targets[j] - prev_val) * (step_idx - prev_step) / (fc_v1.CHECKS[j] - prev_step)


def _link_causal_flips(frames: list[dict]) -> list[dict]:
    out: list[dict] = []
    prev_ok: dict | None = None
    for raw in sorted(frames, key=lambda item: item["anchor_et"]):
        f = dict(raw)
        if f.get("status") == "OK":
            prev_id = prev_ok.get("dominant_id") if prev_ok else None
            dom = f.get("dominant_id")
            if prev_id and prev_id != dom:
                f["flipped_from"] = prev_id
                f["switch_reason"] = _switch_reason(
                    dom,
                    prev_id,
                    float(f["price"]),
                    float(f["intraday_mean"]),
                    float(f["balance"]),
                    float(f["change"]),
                    bool(f.get("gex_30m_degraded")),
                )
            else:
                f["flipped_from"] = None
                f["switch_reason"] = None
            prev_ok = f
        out.append(f)
    return out


def _empty_horizon_stats() -> dict:
    return {
        "n": 0,
        "top_mae": None,
        "any_mae": None,
        "band_hit_rate": None,
        "dir_hit_rate": None,
        "flat_mae": None,
        "mean_mae": None,
        "v1_overlap_n": 0,
        "v2_on_v1_mae": None,
        "v1_fixed_mae": None,
    }


def _aggregate_horizon_samples(samples: list[dict]) -> dict:
    if not samples:
        return _empty_horizon_stats()
    v1_pairs = [s for s in samples if s["v1_err"] is not None]
    return {
        "n": len(samples),
        "top_mae": round(mean(s["top_err"] for s in samples), 4),
        "any_mae": round(mean(s["any_err"] for s in samples), 4),
        "band_hit_rate": round(mean(float(s["band_hit"]) for s in samples), 5),
        "dir_hit_rate": round(mean(float(s["dir_hit"]) for s in samples), 5),
        "flat_mae": round(mean(s["flat_err"] for s in samples), 4),
        "mean_mae": round(mean(s["mean_err"] for s in samples), 4),
        "v1_overlap_n": len(v1_pairs),
        "v2_on_v1_mae": round(mean(s["top_err"] for s in v1_pairs), 4) if v1_pairs else None,
        "v1_fixed_mae": round(mean(s["v1_err"] for s in v1_pairs), 4) if v1_pairs else None,
    }


def _flip_metrics(frames: list[dict]) -> dict:
    valid_doms = [f["dominant_id"] for f in frames if f.get("status") == "OK"]
    total = len(frames)
    valid_n = len(valid_doms)
    flips = 0
    whipsaws = 0
    last_flip_idx: int | None = None
    last_prev_dom: str | None = None
    for idx in range(1, valid_n):
        if valid_doms[idx] != valid_doms[idx - 1]:
            flips += 1
            if last_flip_idx is not None and (idx - last_flip_idx) <= 2 and valid_doms[idx] == last_prev_dom:
                whipsaws += 1
            last_flip_idx = idx
            last_prev_dom = valid_doms[idx - 1]
    return {
        "total_slots": total,
        "valid_frames": valid_n,
        "skipped_frames": total - valid_n,
        "flip_count": flips,
        "flip_rate": round(flips / max(1, valid_n - 1), 5) if valid_n > 1 else 0.0,
        "whipsaw_count": whipsaws,
    }


def _score_pair(f: dict, h_idx: int, target_end_et: datetime, bars_by_end: dict[datetime, list[float]], v1_forecast: dict | None, ds: str) -> dict | None:
    top_p = f["paths"][0]
    tgt = top_p["targets"][h_idx]
    actual_ohlc = bars_by_end.get(target_end_et)
    if tgt is None or actual_ohlc is None:
        return None
    price = float(f["price"])
    imean = float(f["intraday_mean"])
    dom = f["dominant_id"]
    y = float(actual_ohlc[3])
    all_errs = [abs(y - float(p["targets"][h_idx])) for p in f["paths"]]
    top_err = abs(y - float(tgt))
    lo_b = float(top_p["band_low"][h_idx])
    hi_b = float(top_p["band_high"][h_idx])
    band_hit = lo_b <= y <= hi_b
    half_band = max(0.5 * float(f["unit"]), abs(float(tgt) - price) * 0.25)
    if dom == "up":
        dir_hit = y > price
    elif dom == "down":
        dir_hit = y < price
    else:
        dir_hit = abs(y - float(f["pivot"])) <= half_band or abs(y - price) <= 0.75 * float(f["unit"])
    v1_t = _v1_target_at(v1_forecast, target_end_et, ds)
    v1_err = abs(y - v1_t) if v1_t is not None else None
    return {
        "target": tgt,
        "actual": round(y, 2),
        "top_err": round(top_err, 4),
        "any_err": round(min(all_errs), 4),
        "band_hit": band_hit,
        "dir_hit": dir_hit,
        "flat_err": round(abs(y - price), 4),
        "mean_err": round(abs(y - imean), 4),
        "v1_err": round(v1_err, 4) if v1_err is not None else None,
    }


def evaluate_day_v2(
    ds: str,
    frames: list[dict],
    bars_by_end: dict[datetime, list[float]],
    mode: str,
    v1_forecast: dict | None = None,
    *,
    horizon_end_et: datetime | None = None,
    session_scope: str | None = None,
) -> dict:
    """Evaluate rolling V2 frames strictly on completed realized targets (fixed horizons + to-close)."""
    linked = _link_causal_flips(frames)
    open_dt = session_open_dt(ds)
    close_dt = session_close_dt(ds)
    inferred_end = None
    for f in linked:
        if f.get("horizon_end_et"):
            inferred_end = ts(f["horizon_end_et"]).astimezone(ET)
            break
    h_end = (horizon_end_et or inferred_end or close_dt).astimezone(ET)
    if h_end > close_dt:
        h_end = close_dt

    scope = session_scope
    if not scope:
        if close_dt.hour == 13 and close_dt.minute == 0:
            scope = "HALF_DAY_1300"
        elif h_end >= close_dt:
            scope = "FULL_DAY_1600"
        else:
            scope = "MORNING_ARCHIVE_1300"

    bars_series: list[dict] = []
    cur_t = open_dt + STEP
    while cur_t <= h_end:
        ohlc = bars_by_end.get(cur_t)
        bars_series.append(
            {
                "end_et": cur_t.isoformat(),
                "end_hm": cur_t.strftime("%H:%M"),
                "ohlc": [round(x, 2) for x in ohlc] if ohlc else None,
            }
        )
        cur_t += STEP

    samples_by_key: dict[str, list[dict]] = {str(h): [] for h in SCORE_HORIZONS}
    samples_by_key["close"] = []

    for f in linked:
        if f.get("status") != "OK":
            continue
        anchor_et = ts(f["anchor_et"]).astimezone(ET)
        h_steps = f["horizon_steps"]
        frame_scores: dict[str, dict] = {}
        for h in SCORE_HORIZONS:
            if h not in h_steps:
                continue
            h_idx = h_steps.index(h)
            rec = _score_pair(f, h_idx, anchor_et + h * STEP, bars_by_end, v1_forecast, ds)
            if rec is None:
                continue
            samples_by_key[str(h)].append(rec)
            frame_scores[str(h)] = rec

        close_idx = len(h_steps) - 1
        close_rec = _score_pair(f, close_idx, anchor_et + h_steps[close_idx] * STEP, bars_by_end, v1_forecast, ds)
        if close_rec is not None:
            samples_by_key["close"].append(close_rec)
            frame_scores["close"] = close_rec
        f["horizon_scores"] = frame_scores

    flips = _flip_metrics(linked)
    by_horizon = {str(h * 5): _aggregate_horizon_samples(samples_by_key[str(h)]) for h in SCORE_HORIZONS}
    by_horizon["close"] = _aggregate_horizon_samples(samples_by_key["close"])
    return {
        "date": ds,
        "mode": mode,
        "version": VERSION,
        "close_hm": f"{nyse_close_hm(date.fromisoformat(ds))[0]:02d}:{nyse_close_hm(date.fromisoformat(ds))[1]:02d}",
        "horizon_end_hm": h_end.strftime("%H:%M"),
        "session_scope": scope,
        "bars": bars_series,
        "frames": linked,
        "telemetry": flips,
        "score": {
            **flips,
            "by_horizon": by_horizon,
        },
        "_samples": samples_by_key,
    }


def strip_internal(day: dict) -> dict:
    return {k: v for k, v in day.items() if k != "_samples"}


def summarize_v2(days: list[dict]) -> dict:
    total_slots = sum(d["telemetry"]["total_slots"] for d in days)
    valid_frames = sum(d["telemetry"]["valid_frames"] for d in days)
    skipped_frames = sum(d["telemetry"]["skipped_frames"] for d in days)
    flip_count = sum(d["telemetry"]["flip_count"] for d in days)
    whipsaw_count = sum(d["telemetry"]["whipsaw_count"] for d in days)
    denom = sum(max(0, d["telemetry"]["valid_frames"] - 1) for d in days)
    by_h: dict[str, dict] = {}
    keys = [(str(h), str(h * 5)) for h in SCORE_HORIZONS] + [("close", "close")]
    for raw_k, out_k in keys:
        all_s: list[dict] = []
        for d in days:
            samples = d.get("_samples", {}).get(raw_k)
            if samples is None:
                samples = [
                    {
                        "top_err": s["top_err"],
                        "any_err": s["any_err"],
                        "band_hit": s["band_hit"],
                        "dir_hit": s["dir_hit"],
                        "flat_err": s["flat_err"],
                        "mean_err": s["mean_err"],
                        "v1_err": s.get("v1_err"),
                    }
                    for f in d.get("frames", [])
                    if f.get("status") == "OK"
                    for s in [f.get("horizon_scores", {}).get(raw_k)]
                    if isinstance(s, dict)
                ]
            all_s.extend(samples)
        by_h[out_k] = _aggregate_horizon_samples(all_s)
    return {
        "days_total": len(days),
        "days_with_frames": sum(1 for d in days if d["telemetry"]["valid_frames"] > 0),
        "total_slots": total_slots,
        "valid_frames": valid_frames,
        "skipped_frames": skipped_frames,
        "flip_count": flip_count,
        "flip_rate": round(flip_count / denom, 5) if denom > 0 else 0.0,
        "whipsaw_count": whipsaw_count,
        "by_horizon": by_h,
    }


def validated_forward_frame(row, now_utc):
    """Shared time and origin checks for archived originals."""
    try:
        ds = row["session_date_et"]
        pred = row["payload"]
        meta = row["metadata"]
        d = date.fromisoformat(ds)
        if not is_nyse_trading_day(d) or not isinstance(pred, dict) or not _valid_frame(pred):
            return None
        anchor_et = ts(pred["anchor_et"]).astimezone(ET)
        hm_key = anchor_et.strftime("%H%M")
        hm_str = anchor_et.strftime("%H:%M")
        stamp = ts(pred["issued"])
        row_recv = ts(row["received_at_utc"])
        snap_recv = ts(meta["snapshot_received"])
        bars_recv = ts(meta["bars_received"])
        allowed_sources = ("live.run_once", "pulse.live_gex")
        if (
            anchor_et.date().isoformat() != ds
            or pred.get("date") != ds
            or pred.get("anchor_hm") != hm_str
            or row["record_key"] != f"{VERSION}:{ds}:{hm_key}"
            or meta.get("source") not in allowed_sources
            or meta.get("received_at_known") is not True
            or not anchor_et <= stamp < anchor_et + GRACE
            or not stamp <= row_recv <= now_utc
            or not anchor_et <= snap_recv <= bars_recv <= stamp
            or anchor_et >= session_close_dt(ds)
        ):
            return None
    except ROW_ERRORS:
        return None

    return ds, pred, anchor_et, hm_str


def forward_days(
    archive: ResearchArchive,
    now: datetime,
    *,
    v1_by_date: dict[str, dict] | None = None,
    end_hm: tuple[int, int] = ANCHOR_END_HM,
    pulse_db_path: Path | None = None,
) -> list[dict]:
    """Read-only strict forward V2 sessions (earliest valid version=1 frame per slot)."""
    now_utc = now.astimezone(UTC)
    by_date_frames: dict[str, dict[str, dict]] = {}
    by_date_bars: dict[str, dict[datetime, list[float]]] = {}
    first_bar_recv: dict[tuple[str, datetime], datetime] = {}

    for row in originals(archive, VERSION):
        checked = validated_forward_frame(row, now_utc)
        if not checked:
            continue
        ds, pred, anchor_et, hm_str = checked
        day_slots = by_date_frames.setdefault(ds, {})
        if hm_str not in day_slots:
            day_slots[hm_str] = pred
        day_bars = by_date_bars.setdefault(ds, {})
        if anchor_et <= now_utc:
            day_bars.setdefault(anchor_et, [float(x) for x in pred["bar"]])
        if hm_str == "10:05" and isinstance(pred.get("opening"), list) and len(pred["opening"]) == 7:
            open_dt = session_open_dt(ds)
            for idx, b in enumerate(pred["opening"]):
                b_end = open_dt + (idx + 1) * STEP
                if b_end <= now_utc and _valid_vector(b, 4):
                    day_bars.setdefault(b_end, [float(x) for x in b])

    for ds, day_bars in by_date_bars.items():
        for row in originals(archive, "spx_bars_5m_live", ds):
            try:
                if row["metadata"].get("received_at_known") is not True:
                    continue
                end = ts(row["event_at_utc"]).astimezone(ET)
                recv = ts(row["received_at_utc"]).astimezone(UTC)
                if not end <= recv <= now_utc or end.astimezone(ET).date().isoformat() != ds:
                    continue
                ohlc = candle(row["payload"], end)
                key = (ds, end)
                if key not in first_bar_recv or recv < first_bar_recv[key]:
                    first_bar_recv[key] = recv
                    day_bars[end] = ohlc
            except ROW_ERRORS:
                continue
        if pulse_db_path is not None:
            open_dt = session_open_dt(ds)
            close_dt = session_close_dt(ds)
            for end_dt, bar_dict in _load_pulse_1m_buckets(pulse_db_path, ds, open_dt, close_dt).items():
                if end_dt <= now_utc and end_dt not in day_bars:
                    try:
                        day_bars[end_dt] = candle(bar_dict, end_dt)
                    except ROW_ERRORS:
                        continue

    days: list[dict] = []
    for ds in sorted(by_date_frames):
        slots = by_date_frames[ds]
        close_dt = session_close_dt(ds)
        sched = anchor_schedule(ds, end_hm=end_hm, horizon_end_et=close_dt)
        frames: list[dict] = []
        for at in sched:
            hm = at.strftime("%H:%M")
            if hm in slots:
                frames.append(slots[hm])
            elif at + GRACE <= now_utc:
                frames.append(skipped_frame(ds, at, "missing or late live V2 frame", horizon_end_et=close_dt))
        if not frames:
            continue
        v1_f = v1_by_date.get(ds) if v1_by_date else None
        days.append(
            evaluate_day_v2(
                ds,
                frames,
                by_date_bars.get(ds, {}),
                "forward",
                v1_forecast=v1_f,
                horizon_end_et=close_dt,
            )
        )
    return days


def _load_pulse_1m_buckets(pulse_db_path: Path | None, ds: str, open_dt: datetime, close_dt: datetime) -> dict[datetime, dict]:
    """Read-only causal aggregation of SPX 1m bars into complete 5m bars from `bars_1m_v2`."""
    if pulse_db_path is None or not pulse_db_path.exists():
        return {}
    open_sec = int(open_dt.timestamp())
    close_sec = int(close_dt.timestamp())
    try:
        conn = sqlite3.connect(f"file:{pulse_db_path}?mode=ro", uri=True)
        try:
            rows = conn.execute(
                """
                SELECT time_sec, open, high, low, close
                FROM bars_1m_v2
                WHERE ticker='SPX' AND session_date_et=? AND time_sec >= ? AND time_sec < ?
                ORDER BY time_sec ASC
                """,
                (ds, open_sec, close_sec),
            ).fetchall()
        finally:
            conn.close()
    except sqlite3.Error:
        return {}

    grouped: dict[datetime, list[tuple[int, float, float, float, float]]] = {}
    for t_sec, o, h, low, c in rows:
        b_start_sec = int(t_sec) - (int(t_sec) % 300)
        b_end_dt = datetime.fromtimestamp(b_start_sec + 300, tz=UTC).astimezone(ET)
        if open_dt < b_end_dt <= close_dt:
            grouped.setdefault(b_end_dt, []).append((int(t_sec), float(o), float(h), float(low), float(c)))

    out: dict[datetime, dict] = {}
    for end_dt, items in grouped.items():
        if len(items) != 5:
            continue
        end_sec = int(end_dt.timestamp())
        expected = [end_sec - 300 + 60 * m for m in range(5)]
        if [x[0] for x in items] != expected:
            continue
        out[end_dt] = {
            "ticker": "SPX",
            "end_at": end_dt.isoformat(),
            "open": items[0][1],
            "high": max(x[2] for x in items),
            "low": min(x[3] for x in items),
            "close": items[-1][4],
        }
    return out


def _index_pulse_gex_live(archive: ResearchArchive, ds: str, open_dt: datetime, close_dt: datetime) -> list[tuple[datetime, datetime, dict]]:
    out: list[tuple[datetime, datetime, dict]] = []
    for row in originals(archive, "pulse_gex_live", ds):
        try:
            payload = row["payload"]
            data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
            raw_ts = data.get("snapshot_at") or data.get("generated_at") or data.get("as_of")
            if not raw_ts or data.get("ticker") != "SPX" or data.get("session_date_et") != ds:
                continue
            snap_dt = ts(str(raw_ts)).astimezone(ET)
            if not (open_dt <= snap_dt <= close_dt):
                continue
            recv_dt = ts(row["received_at_utc"]).astimezone(UTC) if row.get("received_at_utc") else snap_dt.astimezone(UTC)
            vis_dt = max(snap_dt.astimezone(UTC), recv_dt)
            out.append((snap_dt, vis_dt, payload))
        except ROW_ERRORS:
            continue
    out.sort(key=lambda item: (item[0], item[1]))
    return out


def _find_causal_pulse_gex(
    pulse_snaps: list[tuple[datetime, datetime, dict]],
    target_dt: datetime,
    *,
    max_age_sec: int = 360,
) -> tuple[dict, datetime, datetime] | None:
    best = None
    t_et = target_dt.astimezone(ET)
    for snap_dt, vis_dt, payload in pulse_snaps:
        age = (t_et - snap_dt).total_seconds()
        if 0 <= age <= max_age_sec and vis_dt < t_et + GRACE:
            best = (payload, snap_dt, vis_dt)
        elif snap_dt > t_et:
            break
    return best


def replay_day(
    archive: ResearchArchive,
    ds: str,
    *,
    end_hm: tuple[int, int] | None = None,
    v1_forecast: dict | None = None,
    pulse_db_path: Path | None = None,
) -> dict:
    """Strictly causal historical replay across morning/full-day anchors extending to session close."""
    from spx_backtest import BacktestSafetyError, _session_snapshots, build_causal_5m_bars, snapshot_visible_at

    d = date.fromisoformat(ds)
    if not is_nyse_trading_day(d):
        raise ValueError("not a trading day")
    open_dt = session_open_dt(ds)
    close_dt = session_close_dt(ds)
    morning_end = morning_archive_end_dt(ds)

    snaps_all, _ = _session_snapshots(
        originals(archive, "spx_heatmap_5m", ds),
        originals(archive, "spx_heatmap_5m_history", ds),
        ds,
    )
    heat_by_bucket: dict[datetime, tuple[dict, datetime]] = {}
    for snap in snaps_all:
        try:
            _, bucket, vis = snapshot_visible_at(snap)
        except (BacktestSafetyError, *ROW_ERRORS):
            continue
        b_et = bucket.astimezone(ET)
        if b_et.date().isoformat() != ds or not (open_dt <= b_et < close_dt):
            continue
        prev = heat_by_bucket.get(b_et)
        if prev is None or vis < prev[1]:
            heat_by_bucket[b_et] = (snap, vis)

    pulse_gex_list = _index_pulse_gex_live(archive, ds, open_dt, close_dt)
    pulse_1m_5m = _load_pulse_1m_buckets(pulse_db_path, ds, open_dt, close_dt)

    minutes = originals(archive, "spx_bars_1m_history", ds)
    bars_5m_cache = [] if minutes else originals(archive, "spx_bars_5m_local_cache", ds)
    bars_5m_live = [] if (minutes or bars_5m_cache) else originals(archive, "spx_bars_5m_live", ds)

    buckets_raw: dict[datetime, list[dict]] = {}
    bucket_receipts: dict[datetime, datetime] = {}

    if minutes:
        for row in minutes:
            try:
                b = row["payload"]
                start = ts(b["bar_at"]).astimezone(ET)
                end = open_dt + ((start - open_dt) // STEP + 1) * STEP
                if open_dt < end <= close_dt:
                    buckets_raw.setdefault(end, []).append(b)
                    if row.get("metadata", {}).get("received_at_known") is True:
                        r = ts(row["received_at_utc"]).astimezone(UTC)
                        if end not in bucket_receipts or r > bucket_receipts[end]:
                            bucket_receipts[end] = r
                    if b.get("received_at_utc"):
                        r = ts(b["received_at_utc"]).astimezone(UTC)
                        if end not in bucket_receipts or r > bucket_receipts[end]:
                            bucket_receipts[end] = r
            except ROW_ERRORS:
                continue
    else:
        src_rows = bars_5m_cache or bars_5m_live
        for row in src_rows:
            try:
                b = row["payload"]
                end = ts(b["end_at"]).astimezone(ET)
                if open_dt < end <= close_dt and _valid_vector([b["open"], b["high"], b["low"], b["close"]], 4):
                    buckets_raw.setdefault(end, []).append(b)
                    if row.get("metadata", {}).get("received_at_known") is True:
                        r = ts(row["received_at_utc"]).astimezone(UTC)
                        if end not in bucket_receipts or r < bucket_receipts[end]:
                            bucket_receipts[end] = r
                    elif b.get("received_at_utc"):
                        r = ts(b["received_at_utc"]).astimezone(UTC)
                        if end not in bucket_receipts or r < bucket_receipts[end]:
                            bucket_receipts[end] = r
            except ROW_ERRORS:
                continue

    v1_open_receipt: datetime | None = None
    v1_opening_map: dict[datetime, dict] = {}
    if not minutes and not bars_5m_cache and isinstance(v1_forecast, dict) and isinstance(v1_forecast.get("opening"), list):
        try:
            v1_issued = ts(v1_forecast["issued"]).astimezone(UTC)
            if len(v1_forecast["opening"]) == 7:
                for idx, ohlc in enumerate(v1_forecast["opening"]):
                    end_et = open_dt + (idx + 1) * STEP
                    if end_et not in buckets_raw and _valid_vector(ohlc, 4):
                        v1_opening_map[end_et] = {
                            "ticker": "SPX",
                            "end_at": end_et.isoformat(),
                            "open": ohlc[0],
                            "high": ohlc[1],
                            "low": ohlc[2],
                            "close": ohlc[3],
                        }
                        v1_open_receipt = v1_issued
        except ROW_ERRORS:
            v1_opening_map = {}

    causal_bar_dicts: dict[datetime, dict] = {}
    causal_ohlc: dict[datetime, list[float]] = {}
    bar_errors: dict[datetime, str] = {}

    cur_t = open_dt + STEP
    while cur_t <= close_dt:
        if cur_t in buckets_raw:
            group = buckets_raw[cur_t]
            if minutes:
                if len(group) != 5:
                    bar_errors[cur_t] = f"missing or duplicate 1m bars at {cur_t.strftime('%H:%M')}"
                    cur_t += STEP
                    continue
                cutoff = max(cur_t, bucket_receipts.get(cur_t, cur_t))
                try:
                    built, _ = build_causal_5m_bars(
                        as_of=cutoff,
                        session_date_et=ds,
                        bars_1m=group,
                    )
                    if len(built) != 1:
                        raise ValueError("incomplete 5m aggregation")
                    bar_dict = built[0]
                    causal_ohlc[cur_t] = candle(bar_dict, cur_t)
                    causal_bar_dicts[cur_t] = bar_dict
                except (BacktestSafetyError, *ROW_ERRORS):
                    bar_errors[cur_t] = f"invalid 1m aggregation at {cur_t.strftime('%H:%M')}"
            else:
                bar_dict = group[0]
                try:
                    causal_ohlc[cur_t] = candle(bar_dict, cur_t)
                    causal_bar_dicts[cur_t] = bar_dict
                except ROW_ERRORS:
                    bar_errors[cur_t] = f"invalid 5m bar at {cur_t.strftime('%H:%M')}"
        elif cur_t in pulse_1m_5m:
            bar_dict = pulse_1m_5m[cur_t]
            try:
                causal_ohlc[cur_t] = candle(bar_dict, cur_t)
                causal_bar_dicts[cur_t] = bar_dict
            except ROW_ERRORS:
                bar_errors[cur_t] = f"invalid pulse 5m aggregation at {cur_t.strftime('%H:%M')}"
        elif cur_t in v1_opening_map:
            bar_dict = v1_opening_map[cur_t]
            causal_ohlc[cur_t] = candle(bar_dict, cur_t)
            causal_bar_dicts[cur_t] = bar_dict
            if v1_open_receipt is not None:
                bucket_receipts[cur_t] = v1_open_receipt
        else:
            bar_errors[cur_t] = f"missing 5m bar at {cur_t.strftime('%H:%M')}"
        cur_t += STEP

    has_afternoon_bars = any(t > morning_end for t in causal_bar_dicts)
    has_afternoon_pulse_gex = any(s_dt > morning_end for s_dt, _, _ in pulse_gex_list)
    is_half_day = close_dt <= morning_end

    if is_half_day:
        horizon_end_et = close_dt
        session_scope = "HALF_DAY_1300"
    elif has_afternoon_bars and has_afternoon_pulse_gex:
        horizon_end_et = close_dt
        session_scope = "FULL_DAY_1600"
    else:
        horizon_end_et = morning_end
        session_scope = "MORNING_ARCHIVE_1300"

    effective_end_hm = end_hm or (horizon_end_et - STEP).timetuple()[3:5]
    sched = anchor_schedule(ds, end_hm=effective_end_hm, horizon_end_et=horizon_end_et)
    if not sched:
        raise ValueError("empty anchor schedule")

    frames: list[dict] = []
    prev_ok: dict | None = None
    for at in sched:
        need_times = [open_dt + (i + 1) * STEP for i in range((at - open_dt) // STEP)]
        missing_bar_time = next((t for t in need_times if t not in causal_bar_dicts), None)
        if missing_bar_time is not None:
            frames.append(skipped_frame(ds, at, bar_errors.get(missing_bar_time, "missing 5m bars"), horizon_end_et=horizon_end_et))
            continue

        old_pair = heat_by_bucket.get(at - 7 * STEP)
        cur_pair = heat_by_bucket.get(at - STEP)
        gex_source = "spx_heatmap_5m"
        old_snap = old_pair[0] if old_pair else None
        cur_snap = cur_pair[0] if cur_pair else None
        issued_candidates = [at]

        if old_pair is not None and cur_pair is not None:
            issued_candidates.extend([old_pair[1].astimezone(UTC), cur_pair[1].astimezone(UTC)])
        elif pulse_gex_list:
            # Afternoon or missing morning heatmap: passively reuse causal `pulse_gex_live`.
            cur_pulse = _find_causal_pulse_gex(pulse_gex_list, at)
            if cur_pulse is None:
                frames.append(skipped_frame(ds, at, "missing 0DTE heatmap or live GEX snapshot", horizon_end_et=horizon_end_et))
                continue
            gex_source = "pulse_gex_live"
            cur_snap, _, cur_vis = cur_pulse
            issued_candidates.append(cur_vis.astimezone(UTC))
            old_hm_fallback = heat_by_bucket.get(at - 7 * STEP)
            if old_hm_fallback is not None:
                old_snap = old_hm_fallback[0]
            else:
                old_pulse = _find_causal_pulse_gex(pulse_gex_list, at - timedelta(minutes=30))
                old_snap = old_pulse[0] if old_pulse is not None else None
        else:
            frames.append(skipped_frame(ds, at, "missing 0DTE heatmap bucket", horizon_end_et=horizon_end_et))
            continue

        issued = max(issued_candidates)
        for t in need_times:
            r = bucket_receipts.get(t)
            if r is not None and r > issued:
                issued = r
        if issued >= at + GRACE:
            frames.append(skipped_frame(ds, at, "inputs arrived past +3m grace window", horizon_end_et=horizon_end_et))
            continue

        bars_slice = [causal_bar_dicts[t] for t in need_times]
        try:
            frame = issue_frame(
                ds,
                bars_slice,
                old_snap,
                cur_snap,
                anchor_et=at,
                received=issued,
                issued=issued,
                prev_frame=prev_ok,
                horizon_end_et=horizon_end_et,
                gex_source=gex_source,
            )
            frames.append(frame)
            prev_ok = frame
        except ROW_ERRORS as exc:
            frames.append(skipped_frame(ds, at, str(exc), horizon_end_et=horizon_end_et))

    if not any(f.get("status") == "OK" for f in frames):
        raise ValueError("no valid V2 frames for session")
    return evaluate_day_v2(
        ds,
        frames,
        causal_ohlc,
        "replay",
        v1_forecast=v1_forecast,
        horizon_end_et=horizon_end_et,
        session_scope=session_scope,
    )


def _load_v1_map(root: Path, archive: ResearchArchive | None, now: datetime) -> dict[str, dict]:
    v1_map: dict[str, dict] = {}
    v1_cache = root / (fc_v1.VERSION + ".json")
    if v1_cache.exists():
        try:
            v1_data = json.loads(v1_cache.read_text(encoding="utf-8"))
            for d in v1_data.get("days", []):
                if isinstance(d, dict) and isinstance(d.get("forecast"), dict):
                    v1_map[d["forecast"]["date"]] = d
        except (OSError, ValueError, TypeError, KeyError):
            pass
    if archive is not None:
        try:
            for d in fc_v1.forward_days(archive, now):
                if isinstance(d, dict) and isinstance(d.get("forecast"), dict):
                    v1_map[d["forecast"]["date"]] = d
        except (OSError, ValueError, TypeError, KeyError):
            pass
    return v1_map


def replay(
    archive: ResearchArchive,
    today: str,
    *,
    root: Path | None = None,
    end_hm: tuple[int, int] | None = None,
    pulse_db_path: Path | None = None,
) -> dict:
    from spx_backtest import BacktestSafetyError

    v1_by_date: dict[str, dict] = {}
    if root is not None:
        v1_by_date = _load_v1_map(root, archive, datetime.now(UTC))
    if pulse_db_path is None and root is not None and root.resolve() == DEFAULT_RESEARCH_DIR.resolve():
        pulse_db_path = DEFAULT_PULSE_DB

    rows = archive.conn.execute(
        """
        SELECT DISTINCT session_date_et FROM records WHERE ticker='SPX'
        AND dataset IN (
            'spx_bars_1m_history',
            'spx_bars_5m_local_cache',
            'spx_bars_5m_live',
            'spx_heatmap_5m_history',
            'spx_heatmap_5m',
            'pulse_gex_live'
        )
        AND session_date_et < ? ORDER BY session_date_et
        """,
        (today,),
    )
    days: list[dict] = []
    skipped: list[str] = []
    for (ds,) in rows.fetchall():
        v1_day = v1_by_date.get(ds)
        if v1_day is None:
            try:
                v1_day = fc_v1.replay_day(archive, ds)
            except (BacktestSafetyError, *ROW_ERRORS):
                v1_day = None
        v1_pred = v1_day.get("forecast") if isinstance(v1_day, dict) else None
        try:
            days.append(
                strip_internal(
                    replay_day(
                        archive,
                        ds,
                        end_hm=end_hm,
                        v1_forecast=v1_pred,
                        pulse_db_path=pulse_db_path,
                    )
                )
            )
        except (BacktestSafetyError, *ROW_ERRORS):
            skipped.append(ds)
    return {
        "version": VERSION,
        "score_horizons": list(SCORE_HORIZONS),
        "days": days,
        "skipped": skipped,
        "note": COMPLIANCE_NOTE,
    }


def payload(
    root: Path | str,
    now: datetime | None = None,
    *,
    mode: str | None = None,
    date_filter: str | None = None,
    full: bool = False,
    live_ticker: dict | None = None,
    pulse_db_path: Path | None = None,
) -> dict:
    root = Path(root)
    now = now or datetime.now(UTC)
    cache = root / f"{VERSION}.json"
    data = (
        json.loads(cache.read_text(encoding="utf-8"))
        if cache.exists()
        else {
            "version": VERSION,
            "score_horizons": list(SCORE_HORIZONS),
            "days": [],
            "skipped": [],
            "note": COMPLIANCE_NOTE,
        }
    )
    if data.get("version") != VERSION:
        raise ValueError("incompatible V2 replay cache")

    v1_map: dict[str, dict] = {}
    forward: list[dict] = []
    effective_pulse_db = (
        pulse_db_path
        if pulse_db_path is not None
        else (root.parent / "spx_pulse_desk.sqlite3" if root.name == "research" else None)
    )
    if (root / "index.sqlite3").exists():
        with closing(ResearchArchive(root, read_only=True)) as archive:
            v1_map = _load_v1_map(root, archive, now)
            v1_forecasts = {ds: d["forecast"] for ds, d in v1_map.items() if isinstance(d.get("forecast"), dict)}
            forward = [
                strip_internal(d)
                for d in forward_days(archive, now, v1_by_date=v1_forecasts, pulse_db_path=effective_pulse_db)
            ]
    else:
        v1_map = _load_v1_map(root, None, now)

    replay_list = data.get("days", [])
    stats = {
        "replay": summarize_v2(replay_list),
        "forward": summarize_v2(forward),
    }
    base = {
        "version": VERSION,
        "score_horizons": list(SCORE_HORIZONS),
        "asof": now.astimezone(UTC).isoformat(),
        "note": COMPLIANCE_NOTE,
        "skipped": data.get("skipped", []),
        "replay_dates": [d["date"] for d in replay_list],
        "forward_dates": [d["date"] for d in forward],
        "stats": stats,
        "live_ticker": live_ticker,
    }
    if full:
        base["days"] = replay_list
        base["forward"] = forward
        base["v1_by_date"] = v1_map
        return base

    sel_mode = mode if mode in ("replay", "forward") else ("forward" if forward else "replay")
    pool = forward if sel_mode == "forward" else replay_list
    if not pool and (forward or replay_list):
        sel_mode = "replay" if replay_list else "forward"
        pool = replay_list if sel_mode == "replay" else forward

    sel_day = None
    if pool:
        if date_filter:
            sel_day = next((d for d in pool if d["date"] == date_filter), None)
        if sel_day is None:
            sel_day = pool[-1]
    sel_date = sel_day["date"] if sel_day else None
    base["selected_mode"] = sel_mode
    base["selected_date"] = sel_date
    base["day"] = sel_day
    base["v1_day"] = v1_map.get(sel_date) if sel_date else None
    return base


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--research-dir", type=Path, default=DEFAULT_RESEARCH_DIR)
    p.add_argument("--pulse-db", type=Path, default=None, help="Optional Pulse sqlite for full-day afternoon replay")
    p.add_argument("--today", default=None, help="Override ET session cutoff (YYYY-MM-DD < today)")
    args = p.parse_args()
    root = args.research_dir
    marker = "/*OFFLINE*/null"
    try:
        template = UI.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        p.error("forecast UI template unavailable; previous V2 exports preserved")
    if template.count(marker) != 1:
        p.error("expected exactly one offline marker in spx_forecast_ui.html; previous V2 exports preserved")
    cutoff = args.today or datetime.now(ET).date().isoformat()
    with closing(ResearchArchive(root, read_only=True)) as archive:
        result = replay(archive, cutoff, root=root, pulse_db_path=args.pulse_db)
    if not result["days"]:
        p.error("no complete V2 replay sessions; previous V2 exports preserved")
    fc_v1.atomic_write(
        root / f"{VERSION}.json",
        json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(",", ":")),
    )
    data = payload(root, full=True)
    embedded = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    html = template.replace(marker, embedded, 1)
    fc_v1.atomic_write(root / f"{VERSION}.html", html)
    print(
        json.dumps(
            {
                "version": VERSION,
                "stats": data["stats"],
                "skipped": data["skipped"],
                "json": str(root / f"{VERSION}.json"),
                "html": str(root / f"{VERSION}.html"),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
