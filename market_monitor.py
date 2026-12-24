"""Timed, read-only SPX research monitor. It never submits an order.

One cycle reads a completed Nightwatch SPX Heatmap bucket and SPX 5m bars.
Snapshots are stored locally so a 30-minute comparison cannot use future data.
The option quote is fetched only after an A-E structure appears. All outputs
remain research observations because Nightwatch has no public paper-order API.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import closing
import fcntl
import inspect
import json
import math
import sqlite3
import sys
import time as wall_time
from datetime import datetime, timedelta, time, timezone
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

from discord_notifier import DeliveryError, deliver
from quote_health import QuoteHealth, pulse_pair
from local_paper import ShadowBook, ShadowError
from market_calendar import is_nyse_trading_day, spx_vertical_flat_by_hm
from nightwatch_client import NightwatchClient, NightwatchError
import research_archive as ra
import shared_heatmap_cache as shc
from spx_vertical import evaluate, ts

ET = ZoneInfo("America/New_York")
STATE = Path("state/market_monitor.sqlite3")
KING_OBS_LOG = Path("logs/spx_king_observations.jsonl")
QUOTA_WARN_THRESHOLD = 15000
QUOTA_PAUSE_ENTRIES_THRESHOLD = 3000


class DataUnavailable(ValueError):
    pass


def assert_discover(response: dict) -> int:
    data = response.get("data", {})
    remaining = data.get("quota", {}).get("monthly_remaining")
    if isinstance(remaining, bool) or not isinstance(remaining, int) or remaining < 10:
        raise DataUnavailable("Nightwatch quota unavailable or below 10 units")
    scope = data.get("user", {}).get("access_scope")
    if not isinstance(scope, list) or "data-api:read" not in scope:
        raise DataUnavailable("Nightwatch data-api:read permission missing")
    return remaining


def _market_data(response: dict) -> object:
    if not isinstance(response, dict) or response.get("_meta", {}).get("stale"):
        raise DataUnavailable("Nightwatch returned stale or invalid data")
    if "data" not in response or response["data"] is None:
        raise DataUnavailable("Nightwatch returned no data")
    return response["data"]


def _parse_ohlc_row(item: dict) -> dict[str, float]:
    usd_keys = ("open_usd", "high_usd", "low_usd", "close_usd")
    plain_keys = ("open", "high", "low", "close")
    keys = usd_keys if all(k in item for k in usd_keys) else plain_keys
    try:
        bar = {
            "open": float(item[keys[0]]),
            "high": float(item[keys[1]]),
            "low": float(item[keys[2]]),
            "close": float(item[keys[3]]),
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise DataUnavailable("bad OHLC values") from exc
    if not all(math.isfinite(v) and v > 0 for v in bar.values()):
        raise DataUnavailable("nonpositive OHLC values")
    if not bar["low"] <= min(bar["open"], bar["close"]) <= max(bar["open"], bar["close"]) <= bar["high"]:
        raise DataUnavailable("inconsistent OHLC row")
    return bar


def _aggregate_1m_to_5m(raw: list[dict], session_date, now: datetime) -> list[dict]:
    buckets: dict[datetime, dict[datetime, dict[str, float]]] = {}
    seen_minutes: set[datetime] = set()
    for item in raw:
        if not isinstance(item, dict):
            raise DataUnavailable("bad OHLC row")
        if "bar_at" not in item:
            raise DataUnavailable("1m OHLC bar lacks explicit bar_at")
        start_at = ts(item["bar_at"])
        start_et = start_at.astimezone(ET)
        if start_et.date() != session_date or not time(9, 30) <= start_et.time() < time(16, 0):
            continue
        if start_at + timedelta(minutes=1) > now:
            continue
        if start_et in seen_minutes:
            raise DataUnavailable("duplicate SPX 1m bar")
        seen_minutes.add(start_et)
        ohlc = _parse_ohlc_row(item)
        bucket_start = start_et.replace(minute=start_et.minute - (start_et.minute % 5), second=0, microsecond=0)
        buckets.setdefault(bucket_start, {})[start_et] = ohlc

    bars: list[dict] = []
    for bucket_start in sorted(buckets):
        bucket_end = bucket_start + timedelta(minutes=5)
        if bucket_end > now:
            continue
        minute_map = buckets[bucket_start]
        expected = [bucket_start + timedelta(minutes=offset) for offset in range(5)]
        if any(m not in minute_map for m in expected):
            raise DataUnavailable("incomplete SPX 5m bucket from 1m bars")
        ordered = [minute_map[m] for m in expected]
        bars.append({
            "open": ordered[0]["open"],
            "high": max(b["high"] for b in ordered),
            "low": min(b["low"] for b in ordered),
            "close": ordered[-1]["close"],
            "end_at": bucket_end.isoformat(),
        })
    return bars


def _validate_spx_5m_bars(bars: list[dict]) -> list[dict]:
    bars.sort(key=lambda b: b["end_at"])
    if len(bars) < 6 or len({b["end_at"] for b in bars}) != len(bars):
        raise DataUnavailable("missing or duplicate SPX 5m bars")
    if ts(bars[0]["end_at"]).astimezone(ET).time() != time(9, 35):
        raise DataUnavailable("SPX bars do not cover session open")
    for a, b in zip(bars, bars[1:]):
        if ts(b["end_at"]) - ts(a["end_at"]) != timedelta(minutes=5):
            raise DataUnavailable("gap in SPX 5m bars")
    return bars


def _aggregate_ticks_to_5m_bar(
    ticks: list[dict],
    bucket_start_et: datetime,
    bucket_end_et: datetime,
) -> dict:
    """Aggregate raw 1s SPX index ticks into a causal 5-minute OHLC bar."""
    valid: list[tuple[datetime, float]] = []
    for item in ticks:
        if not isinstance(item, dict) or "observed_at" not in item:
            continue
        raw_pts = item.get("index_points")
        if isinstance(raw_pts, bool) or raw_pts is None:
            continue
        try:
            obs_et = ts(str(item["observed_at"])).astimezone(ET)
            pts = float(raw_pts)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(pts) or pts <= 0:
            continue
        if bucket_start_et <= obs_et < bucket_end_et:
            valid.append((obs_et, pts))
    if len(valid) < 10:
        raise DataUnavailable("insufficient SPX index ticks for 5m bucket")
    valid.sort(key=lambda row: row[0])
    prices = [p for _, p in valid]
    return {
        "open": prices[0],
        "high": max(prices),
        "low": min(prices),
        "close": prices[-1],
        "end_at": bucket_end_et.isoformat(),
    }


def normalize_bars(response: dict, now: datetime) -> list[dict]:
    """Normalize SPX 5m bars from explicit 5m candles or Nightwatch 1m SPX bars."""
    data = _market_data(response)
    raw = data if isinstance(data, list) else next(
        (data[k] for k in ("bars", "candles") if isinstance(data, dict) and isinstance(data.get(k), list)), None)
    if not isinstance(raw, list):
        raise DataUnavailable("SPX OHLC bar shape is unverified")
    session = now.astimezone(ET).date()
    is_one_minute = (
        (isinstance(data, dict) and data.get("interval") == "1m")
        or (len(raw) > 0 and isinstance(raw[0], dict) and "bar_at" in raw[0] and "open_usd" in raw[0])
    )
    if is_one_minute:
        bars = _aggregate_1m_to_5m(raw, session, now)
    else:
        bars = []
        for item in raw:
            if not isinstance(item, dict):
                raise DataUnavailable("bad OHLC row")
            if "end_at" in item:
                end_at = ts(item["end_at"])
            elif "start_at" in item:
                end_at = ts(item["start_at"]) + timedelta(minutes=5)
            else:
                raise DataUnavailable("OHLC bar lacks explicit start_at/end_at")
            et_end = end_at.astimezone(ET)
            if (et_end.date() != session or end_at > now or
                    not time(9, 35) <= et_end.time() <= time(16, 0)):
                continue
            bar = _parse_ohlc_row(item)
            bar["end_at"] = end_at.isoformat()
            bars.append(bar)
    return _validate_spx_5m_bars(bars)


def snapshot_bucket(response: dict, now: datetime) -> str:
    data = _market_data(response)
    if not isinstance(data, dict) or data.get("ticker") != "SPX":
        raise DataUnavailable("snapshot is not SPX")
    bucket = ts(data["generated_at"])
    if data.get("session_date_et") != now.astimezone(ET).date().isoformat():
        raise DataUnavailable("snapshot session date mismatch")
    if now < bucket + timedelta(minutes=5) or now - bucket > timedelta(minutes=11):
        raise DataUnavailable("snapshot bucket unavailable or stale")
    return bucket.isoformat()


class Store:
    def __init__(self, path: Path = STATE):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.ws_path = self.path.parent / "spx_pulse_desk.sqlite3"
        self.bar_source = "nightwatch_rest"
        self.db = sqlite3.connect(self.path)
        self.db.execute("CREATE TABLE IF NOT EXISTS snapshots "
                        "(bucket_at TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, payload TEXT NOT NULL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS observations "
                        "(bucket_at TEXT PRIMARY KEY, status TEXT NOT NULL, payload TEXT NOT NULL)")
        self.db.execute("""CREATE TABLE IF NOT EXISTS bars_5m (
            session_date_et TEXT NOT NULL,
            end_at TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            source TEXT NOT NULL,
            PRIMARY KEY (session_date_et, end_at)
        )""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS runtime_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )""")
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def save_snapshot(self, response: dict, now: datetime) -> str:
        bucket = snapshot_bucket(response, now)
        prior = self.snapshot(bucket)
        if prior and prior.get("data") != response.get("data"):
            raise DataUnavailable("completed Heatmap bucket changed after storage")
        self.db.execute("INSERT OR IGNORE INTO snapshots VALUES (?, ?, ?)",
                        (bucket, now.astimezone(ET).date().isoformat(), json.dumps(response)))
        self.db.commit()
        return bucket

    def snapshot(self, bucket_at: str) -> dict | None:
        row = self.db.execute("SELECT payload FROM snapshots WHERE bucket_at = ?", (bucket_at,)).fetchone()
        return json.loads(row[0]) if row else None

    def record(self, bucket_at: str, output: dict) -> bool:
        cursor = self.db.execute("INSERT OR IGNORE INTO observations VALUES (?, ?, ?)",
                                 (bucket_at, output["status"], json.dumps(output)))
        self.db.commit()
        return cursor.rowcount == 1

    def save_bars_5m(self, session_date_et: str, bars: list[dict], source: str) -> None:
        for b in bars:
            self.db.execute(
                "INSERT OR IGNORE INTO bars_5m VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    session_date_et,
                    str(b["end_at"]),
                    float(b["open"]),
                    float(b["high"]),
                    float(b["low"]),
                    float(b["close"]),
                    source,
                ),
            )
        self.db.commit()

    def load_bars_5m(self, session_date_et: str, max_end_at: datetime | None = None) -> list[dict]:
        rows = self.db.execute(
            "SELECT end_at, open, high, low, close FROM bars_5m WHERE session_date_et = ?",
            (session_date_et,),
        ).fetchall()
        bars: list[dict] = []
        for end_at, o, h, lo, c in rows:
            end_dt = ts(str(end_at))
            if max_end_at is not None and end_dt > max_end_at:
                continue
            bars.append({
                "open": float(o),
                "high": float(h),
                "low": float(lo),
                "close": float(c),
                "end_at": str(end_at),
            })
        bars.sort(key=lambda b: ts(b["end_at"]))
        return bars

    def get_meta(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM runtime_meta WHERE key = ?", (key,)).fetchone()
        return str(row[0]) if row else None

    def set_meta(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO runtime_meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        self.db.commit()

    def delete_meta(self, key: str) -> None:
        self.db.execute("DELETE FROM runtime_meta WHERE key = ?", (key,))
        self.db.commit()

    def list_meta_prefix(self, prefix: str) -> list[tuple[str, str]]:
        rows = self.db.execute(
            "SELECT key, value FROM runtime_meta WHERE key LIKE ? ORDER BY key ASC",
            (f"{prefix}%",),
        ).fetchall()
        return [(str(k), str(v)) for k, v in rows]

    def latest_snapshot(self, session_date_et: str) -> dict | None:
        row = self.db.execute(
            "SELECT payload FROM snapshots WHERE session_date_et = ? ORDER BY bucket_at DESC LIMIT 1",
            (session_date_et,),
        ).fetchone()
        return json.loads(row[0]) if row else None


def osi_option(expiration: str, right: str, strike: float) -> str:
    if right not in ("P", "C"):
        raise DataUnavailable("option right must be P or C")
    if strike <= 0 or strike * 1000 != round(strike * 1000):
        raise DataUnavailable("invalid option strike")
    return f"SPXW{expiration[2:4]}{expiration[5:7]}{expiration[8:10]}{right}{round(strike * 1000):08d}"


def osi_put(expiration: str, strike: float) -> str:
    return osi_option(expiration, "P", strike)


def _zero_dte_cells(heatmap_now: dict | None, session: str) -> dict[float, float]:
    if not isinstance(heatmap_now, dict):
        return {}
    data = heatmap_now.get("data", heatmap_now)
    if not isinstance(data, dict) or not isinstance(data.get("cells"), list):
        return {}
    cells: dict[float, float] = {}
    for cell in data["cells"]:
        if not isinstance(cell, dict) or cell.get("expiration") != session:
            continue
        try:
            strike = float(cell["strike_usd"])
            gex = float(cell["net_dealer_gex_usd"])
        except (KeyError, TypeError, ValueError):
            continue
        if math.isfinite(strike) and strike > 0 and math.isfinite(gex):
            cells[strike] = gex
    return cells


def extract_spx_gex_king(heatmap_now: dict | None, session: str) -> dict | None:
    """Return dominant positive 0DTE GEX node ('King') from an already-fetched SPX Heatmap."""
    cells = _zero_dte_cells(heatmap_now, session)
    if not cells:
        return None
    total_abs = sum(abs(v) for v in cells.values())
    pos_nodes = [(k, v) for k, v in cells.items() if v > 0]
    if total_abs <= 0 or not pos_nodes:
        return None
    king_strike, king_gex_usd = max(pos_nodes, key=lambda kv: kv[1])
    data = heatmap_now.get("data", heatmap_now) if isinstance(heatmap_now, dict) else {}
    spot_raw = data.get("spot_usd") if isinstance(data, dict) else None
    try:
        spot_val = round(float(spot_raw), 2) if spot_raw is not None else None
    except (TypeError, ValueError):
        spot_val = None
    return {
        "king_strike": float(king_strike),
        "king_gex_usd": round(float(king_gex_usd), 2),
        "king_share_pct": round(100.0 * float(king_gex_usd) / total_abs, 2),
        "spot_usd": spot_val,
        "bucket_at": data.get("generated_at") if isinstance(data, dict) else None,
    }


def append_king_observation(record: dict, path: Path = KING_OBS_LOG) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def _king_is_favorable(side: str, short_strike: float, king: dict | None) -> bool | None:
    if not king:
        return None
    ks = float(king["king_strike"])
    return ks >= short_strike if side == "PUT_CREDIT" else ks <= short_strike


def record_king_open(
    store: Store,
    shadow_result: dict,
    now: datetime,
    *,
    log_path: Path = KING_OBS_LOG,
) -> dict:
    """Log 0DTE GEX King state at SPX shadow entry (zero API cost)."""
    et = now.astimezone(ET)
    session = str(shadow_result.get("expiration") or et.date().isoformat())
    sim_id = str(shadow_result.get("simulation_id") or "")
    side = str(shadow_result.get("side") or "PUT_CREDIT")
    short_strike = float(shadow_result["short_strike"])
    open_king = extract_spx_gex_king(store.latest_snapshot(session), session)
    fav = _king_is_favorable(side, short_strike, open_king)
    payload = {
        "event": "OPEN",
        "logged_at": et.isoformat(),
        "session_date_et": session,
        "simulation_id": sim_id,
        "side": side,
        "short_strike": short_strike,
        "long_strike": float(shadow_result["long_strike"]),
        "invalidation_spot": float(shadow_result["invalidation_spot"]),
        "open_king": open_king,
        "king_favorable": fav,
    }
    if sim_id:
        store.set_meta(f"king_open:{sim_id}", json.dumps({
            "open_king": open_king,
            "side": side,
            "short_strike": short_strike,
            "invalidation_spot": float(shadow_result["invalidation_spot"]),
        }))
    append_king_observation(payload, log_path)
    return payload


def record_king_close(
    store: Store,
    shadow_result: dict,
    spot_at_close: float | None,
    now: datetime,
    *,
    log_path: Path = KING_OBS_LOG,
) -> dict:
    """Log GEX King comparison at close and queue 30m post-stop followup if stopped out."""
    et = now.astimezone(ET)
    sim_id = str(shadow_result.get("simulation_id") or "")
    session = str(shadow_result.get("expiration") or et.date().isoformat())
    side = str(shadow_result.get("side") or "PUT_CREDIT")
    short_strike = float(shadow_result["short_strike"])
    reason = str(shadow_result.get("reason") or "")

    open_raw = store.get_meta(f"king_open:{sim_id}") if sim_id else None
    if sim_id and open_raw is not None:
        store.delete_meta(f"king_open:{sim_id}")
    open_info = json.loads(open_raw) if open_raw else {}
    open_king = open_info.get("open_king")
    inv_spot = open_info.get("invalidation_spot")

    close_king = extract_spx_gex_king(store.latest_snapshot(session), session)
    unchanged = (
        isinstance(open_king, dict)
        and isinstance(close_king, dict)
        and float(open_king["king_strike"]) == float(close_king["king_strike"])
    )
    share_delta = (
        round(float(close_king["king_share_pct"]) - float(open_king["king_share_pct"]), 2)
        if isinstance(open_king, dict) and isinstance(close_king, dict)
        else None
    )
    still_fav = _king_is_favorable(side, short_strike, close_king)
    resolved_spot = spot_at_close if spot_at_close is not None else (close_king.get("spot_usd") if close_king else None)

    record = {
        "event": "CLOSE",
        "logged_at": et.isoformat(),
        "session_date_et": session,
        "simulation_id": sim_id,
        "side": side,
        "short_strike": short_strike,
        "invalidation_spot": inv_spot,
        "close_reason": reason,
        "realized_pnl_usd": shadow_result.get("realized_pnl_usd"),
        "close_spot_usd": resolved_spot,
        "open_king": open_king,
        "close_king": close_king,
        "king_unchanged": unchanged,
        "king_share_delta_pct": share_delta,
        "king_still_favorable": still_fav,
    }
    append_king_observation(record, log_path)

    if sim_id and reason in ("SPOT_INVALIDATION", "LOSS_LIMIT_125_PER_CONTRACT", "LOSS_LIMIT_1X_CLEAN_MID"):
        store.set_meta(
            f"king_followup:{sim_id}",
            json.dumps({
                "simulation_id": sim_id,
                "session_date_et": session,
                "side": side,
                "short_strike": short_strike,
                "invalidation_spot": inv_spot,
                "close_reason": reason,
                "close_spot_usd": resolved_spot,
                "open_king": open_king,
                "close_king": close_king,
                "check_after_iso": (now + timedelta(minutes=30)).isoformat(),
            }),
        )
    return record


def flush_king_followups(
    store: Store,
    current_spot: float | None,
    now: datetime,
    *,
    force_session_end: bool = False,
    log_path: Path = KING_OBS_LOG,
) -> list[dict]:
    """Emit 30m post-stop observations to test whether price magnetized back toward King."""
    et = now.astimezone(ET)
    emitted: list[dict] = []
    for key, raw in store.list_meta_prefix("king_followup:"):
        try:
            item = json.loads(raw)
            due = ts(item["check_after_iso"])
        except (ValueError, KeyError, TypeError):
            store.delete_meta(key)
            continue
        session = str(item.get("session_date_et") or et.date().isoformat())
        same_session = et.date().isoformat() == session
        if not force_session_end and same_session and now < due:
            continue

        snap = store.latest_snapshot(session)
        king_30m = extract_spx_gex_king(snap, session)
        spot_30m = current_spot if (current_spot is not None and same_session) else (
            king_30m.get("spot_usd") if king_30m else None
        )
        short_strike = float(item["short_strike"])
        side = str(item.get("side") or "PUT_CREDIT")

        would_stay_otm: bool | None = None
        if spot_30m is not None:
            would_stay_otm = (
                float(spot_30m) > short_strike if side == "PUT_CREDIT" else float(spot_30m) < short_strike
            )

        open_king = item.get("open_king")
        close_spot = item.get("close_spot_usd")
        magnetized: bool | None = None
        if isinstance(open_king, dict) and close_spot is not None and spot_30m is not None:
            k_strike = float(open_king["king_strike"])
            magnetized = abs(float(spot_30m) - k_strike) < abs(float(close_spot) - k_strike)

        rec = {
            "event": "POST_STOP_30M",
            "logged_at": et.isoformat(),
            "session_date_et": session,
            "simulation_id": item.get("simulation_id"),
            "side": side,
            "short_strike": short_strike,
            "close_reason": item.get("close_reason"),
            "close_spot_usd": close_spot,
            "spot_30m_usd": spot_30m,
            "open_king": open_king,
            "close_king": item.get("close_king"),
            "king_30m": king_30m,
            "would_have_stayed_otm": would_stay_otm,
            "magnetized_back_to_king": magnetized,
        }
        append_king_observation(rec, log_path)
        store.delete_meta(key)
        emitted.append(rec)
    return emitted


def select_strikes(
    bars: list[dict],
    spot: float,
    atr: float,
    side: str,
    heatmap_now: dict | None = None,
    session: str | None = None,
) -> tuple[float, float, float | None]:
    if side == "PUT_CREDIT":
        safe_upper = min(bars[-1]["low"], spot - 1.25 * atr)
        short = float(math.floor((safe_upper - 0.001) / 5) * 5)
        step = -5.0
    elif side == "CALL_CREDIT":
        safe_lower = max(bars[-1]["high"], spot + 1.25 * atr)
        short = float(math.ceil((safe_lower + 0.001) / 5) * 5)
        step = 5.0
    else:
        raise DataUnavailable("unsupported spread side")

    long = short + step
    defense_wall: float | None = None
    day = session
    if day is None and isinstance(heatmap_now, dict):
        data = heatmap_now.get("data", heatmap_now)
        if isinstance(data, dict) and isinstance(data.get("session_date_et"), str):
            day = data["session_date_et"]
    cells = _zero_dte_cells(heatmap_now, day) if day else {}
    total = sum(abs(v) for v in cells.values())
    if total > 0:
        short_gex = cells.get(short, 0.0)
        if short_gex < 0 and (100.0 * abs(short_gex) / total) >= 15.0:
            short = short + step
            long = short + step
        if side == "PUT_CREDIT":
            walls = [k for k, v in cells.items() if v > 0 and (100.0 * v / total) >= 15.0 and short <= k < spot]
            if walls:
                defense_wall = max(walls)
        else:
            walls = [k for k, v in cells.items() if v > 0 and (100.0 * v / total) >= 15.0 and spot < k <= short]
            if walls:
                defense_wall = min(walls)
    return short, long, defense_wall


def compute_invalidation_spot(
    bars: list[dict],
    short_strike: float,
    atr: float,
    side: str,
) -> float:
    """Compute a structural invalidation spot buffered by 2 bars + 0.50 ATR inside short strike."""
    recent = bars[-2:] if len(bars) >= 2 else bars[-1:]
    if side == "PUT_CREDIT":
        raw_inv = min(float(b["low"]) for b in recent) - 0.50 * float(atr)
        return round(min(float(bars[-1]["low"]), max(raw_inv, float(short_strike) + 2.0)), 2)
    if side == "CALL_CREDIT":
        raw_inv = max(float(b["high"]) for b in recent) + 0.50 * float(atr)
        return round(max(float(bars[-1]["high"]), min(raw_inv, float(short_strike) - 2.0)), 2)
    raise DataUnavailable("unsupported spread side")


def indicative_quote(client: NightwatchClient, bars: list[dict], spot: float,
                     atr: float, session: str, now: datetime, *,
                     side: str = "PUT_CREDIT", heatmap_now: dict | None = None) -> dict:
    """Read two exact contracts; never interpret a quote as a fill or order."""
    short, long, defense_wall = select_strikes(bars, spot, atr, side, heatmap_now=heatmap_now, session=session)
    right = "P" if side == "PUT_CREDIT" else "C"
    symbols = [osi_option(session, right, short), osi_option(session, right, long)]
    data = _market_data(client.option_quotes(symbols))
    if not isinstance(data, dict) or not isinstance(data.get("quotes"), list):
        raise DataUnavailable("option quote response shape unverified")
    quotes = {q.get("contract_symbol"): q for q in data["quotes"] if isinstance(q, dict)}
    if set(symbols) != set(quotes) or data.get("unavailable"):
        raise DataUnavailable("required SPXW leg quote unavailable")
    qshort, qlong = quotes[symbols[0]], quotes[symbols[1]]
    if abs(ts(qshort["quoted_at"]) - ts(qlong["quoted_at"])) > timedelta(seconds=2):
        raise DataUnavailable("SPXW opening leg timestamp skew exceeds 2 seconds")
    for q in (qshort, qlong):
        stamp = ts(q["quoted_at"])
        if not now - timedelta(seconds=15) <= stamp <= now + timedelta(seconds=2):
            raise DataUnavailable("SPXW quote older than 15 seconds")
    try:
        short_bid = float(qshort["bid_usd"])
        short_ask = float(qshort["ask_usd"])
        long_bid = float(qlong["bid_usd"])
        long_ask = float(qlong["ask_usd"])
    except (TypeError, KeyError, ValueError) as exc:
        raise DataUnavailable("invalid or incomplete SPXW two-sided bid/ask") from exc
    if not all(math.isfinite(v) for v in (short_bid, short_ask, long_bid, long_ask)):
        raise DataUnavailable("non-finite SPXW bid/ask")
    if short_bid <= 0 or short_ask <= 0 or long_bid < 0 or long_ask <= 0:
        raise DataUnavailable("invalid SPXW bid/ask range")
    if short_bid > short_ask or long_bid > long_ask:
        raise DataUnavailable("inverted SPXW leg quote (bid > ask)")
    credit = short_bid - long_ask
    if not 0 < credit < 5:
        raise DataUnavailable("no positive executable spread credit")
    out = {"root": "SPXW", "right": right, "short_strike": short,
           "long_strike": long, "short_bid": short_bid, "short_ask": short_ask,
           "long_bid": long_bid, "long_ask": long_ask,
           "short_quoted_at": qshort["quoted_at"], "long_quoted_at": qlong["quoted_at"],
           "quoted_at": min(ts(qshort["quoted_at"]), ts(qlong["quoted_at"])).isoformat(),
           "indicative_credit_usd": round(credit * 100, 2),
           "indicative_max_loss_usd": round((5 - credit) * 100, 2)}
    if defense_wall is not None:
        out["defense_wall"] = defense_wall
    return out


def _native_ws_bars(path: Path, session: str, end: datetime, now: datetime) -> list[dict]:
    """Reuse only complete native SPX seconds observed before this live decision."""
    start = end.astimezone(ET).replace(hour=9, minute=30, second=0, microsecond=0)
    if (not path.is_file() or start.date().isoformat() != session
            or not 0 <= (now - end).total_seconds() <= 60 or end <= start):
        return []
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.02)) as db:
            rows = db.execute("""
                SELECT start_sec,open,high,low,close FROM spx_ws_minutes
                WHERE start_sec>=? AND start_sec<? AND seconds_seen=60
                  AND max_delay_ms BETWEEN 0 AND 2000
                  AND recorded_at BETWEEN start_sec+60 AND ?
                ORDER BY start_sec""", (int(start.timestamp()), int(end.timestamp()), now.timestamp())).fetchall()
        if [r[0] for r in rows] != list(range(int(start.timestamp()), int(end.timestamp()), 60)):
            return []
        minutes = [dict(bar_at=datetime.fromtimestamp(t, timezone.utc).isoformat(),
                        open=o, high=h, low=l, close=c) for t, o, h, l, c in rows]
        bars = _validate_spx_5m_bars(_aggregate_1m_to_5m(minutes, start.date(), end))
        return bars if ts(bars[-1]["end_at"]) == end else []
    except (OSError, sqlite3.Error, TypeError, ValueError, OverflowError):
        return []


def fetch_spx_5m_bars(
    client: NightwatchClient,
    store: Store,
    session: str,
    bucket_end_et: datetime,
    now: datetime,
) -> list[dict]:
    """Fetch SPX 5m bars from 1m bars or fall back to cached native SPX 1s ticks."""
    bars = _native_ws_bars(store.ws_path, session, bucket_end_et, now)
    if bars:
        store.bar_source = "pulse_spx_ws_1s"
        store.save_bars_5m(session, bars, store.bar_source)
        return bars
    store.bar_source = "nightwatch_rest"
    cooldown_raw = store.get_meta("bars_503_cooldown_until")
    in_cooldown = False
    if cooldown_raw:
        try:
            in_cooldown = now < ts(cooldown_raw)
        except ValueError:
            in_cooldown = False

    if not in_cooldown:
        try:
            try:
                raw_bars = client.spx_five_minute_bars(session)
            except TypeError:
                raw_bars = client.spx_five_minute_bars()
            bars = normalize_bars(raw_bars, now)
            store.save_bars_5m(session, bars, "stocks_bars_1m")
            return bars
        except NightwatchError as exc:
            retry_after = getattr(exc, "retry_after_seconds", None)
            if retry_after is not None and float(retry_after) > 60.0:
                until = now + timedelta(seconds=min(float(retry_after), 3600.0))
                store.set_meta("bars_503_cooldown_until", until.isoformat())
            if not hasattr(client, "spx_index_ticks_window"):
                raise

    if not hasattr(client, "spx_index_ticks_window"):
        raise DataUnavailable("SPX bars endpoint in 503 cooldown and tick fallback unavailable")

    max_end = min(bucket_end_et.astimezone(ET), now.astimezone(ET))
    cached = store.load_bars_5m(session, max_end)
    cached_ends = {ts(b["end_at"]).astimezone(ET) for b in cached}

    session_start_et = max_end.replace(hour=9, minute=30, second=0, microsecond=0)
    b_start = session_start_et
    while b_start + timedelta(minutes=5) <= max_end:
        b_end = b_start + timedelta(minutes=5)
        if b_end not in cached_ends:
            ticks = client.spx_index_ticks_window(
                session,
                b_start.strftime("%H:%M:%S"),
                b_end.strftime("%H:%M:%S"),
                limit=500,
            )
            bar = _aggregate_ticks_to_5m_bar(ticks, b_start, b_end)
            store.save_bars_5m(session, [bar], "index_price_ticks")
        b_start = b_end

    bars = store.load_bars_5m(session, max_end)
    return _validate_spx_5m_bars(bars)


def run_once(client: NightwatchClient, store: Store, now: datetime,
             *, allow_candidate_quotes: bool = True,
             now_fn: Callable[[], datetime] | None = None,
             archive_tap: object | None = None) -> dict:
    session = now.astimezone(ET).date().isoformat()
    shared_db = store.path.parent / "shared_heatmap_cache.sqlite3"
    expected_bucket = shc.latest_completed_5m_bucket(now)
    raw = shc.read_completed_snapshot_for_bucket(
        "SPX",
        expected_bucket,
        now,
        db_path=shared_db,
        exclude_source="spx_monitor",
    )
    if raw is not None:
        try:
            snapshot_bucket(raw, now)
        except DataUnavailable:
            raw = None
    if raw is None:
        raw = client.heatmap_snapshot("SPX")
    bucket = store.save_snapshot(raw, now)
    shc.put_completed_snapshot("SPX", raw, now, source="spx_monitor", db_path=shared_db)
    if archive_tap is not None:
        snap_recv_dt = (now_fn() if now_fn is not None else now).astimezone(timezone.utc)
        archive_tap.tap_record(
            record_key=f"spx_heatmap_5m:{bucket}",
            dataset="spx_heatmap_5m",
            session_date_et=session,
            ticker="SPX",
            event_at_utc=bucket,
            received_at_utc=snap_recv_dt.isoformat(),
            payload=raw,
            metadata={
                "source": "live.run_once",
                "received_at_known": now_fn is not None,
                "request_at_utc": now.astimezone(timezone.utc).isoformat(),
            },
        )
    old = store.snapshot((ts(bucket) - timedelta(minutes=30)).isoformat())
    if old is None:
        waiting = {"status": "WAITING", "bucket_at": bucket,
                   "spot_usd": float(raw["data"]["spot_usd"]),
                   "reason": "need an observed snapshot from 30 minutes earlier"}
        if archive_tap is not None:
            archive_tap.tap_decision(
                audit_id=f"spx:{bucket}",
                engine="spx_vertical",
                session_date_et=session,
                ticker="SPX",
                decided_at_utc=now.astimezone(timezone.utc).isoformat(),
                status="WAITING",
                payload=waiting,
            )
        return waiting
    bucket_end_et = ts(bucket).astimezone(ET) + timedelta(minutes=5)
    bars = fetch_spx_5m_bars(client, store, session, bucket_end_et, now)
    if archive_tap is not None:
        bars_recv_dt = (now_fn() if now_fn is not None else now).astimezone(timezone.utc)
        bars_recv_iso = bars_recv_dt.isoformat()
        bars_to_tap = bars if bucket_end_et.time() == time(10, 5) else bars[-2:]
        for bar in bars_to_tap:
            archive_tap.tap_record(
                record_key=f"spx_bars_5m_live:{session}:{bar['end_at']}",
                dataset="spx_bars_5m_live",
                session_date_et=session,
                ticker="SPX",
                event_at_utc=str(bar["end_at"]),
                received_at_utc=bars_recv_iso,
                payload=bar,
                metadata={"source": "live.run_once", "bar_source": store.bar_source, "received_at_known": now_fn is not None},
            )
    spot = float(raw["data"]["spot_usd"])
    if ts(bars[-1]["end_at"]) != bucket_end_et:
        raise DataUnavailable("SPX bars and Heatmap bucket are not aligned")
    if archive_tap is not None and now_fn is not None and bucket_end_et.time() == time(10, 5):
        try:
            from spx_forecast import capture
            capture(archive_tap, session, bars, old, raw, snap_recv_dt, bars_recv_dt, now_fn)
        except Exception as exc:
            # A research failure must never interrupt the monitor or exit handling.
            print(f"SPX forecast skipped ({type(exc).__name__})", file=sys.stderr)
    if archive_tap is not None and now_fn is not None:
        try:
            from spx_forecast_v2 import ANCHOR_END_HM, ANCHOR_START_HM, capture_frame, session_close_dt
            hm = (bucket_end_et.hour, bucket_end_et.minute)
            if ANCHOR_START_HM <= hm <= ANCHOR_END_HM and bucket_end_et < session_close_dt(session):
                capture_frame(
                    archive_tap,
                    session,
                    bars,
                    old,
                    raw,
                    anchor_et=bucket_end_et,
                    snapshot_received=snap_recv_dt,
                    bars_received=bars_recv_dt,
                    clock=now_fn,
                )
        except Exception as exc:
            # A research failure must never interrupt the monitor or exit handling.
            print(f"SPX forecast v2 skipped ({type(exc).__name__})", file=sys.stderr)
    atr = median(b["high"] - b["low"] for b in bars[-min(14, len(bars)):])
    base_payload = {"bars": bars, "heatmap_30m_ago": old, "heatmap_now": raw,
                    "session_high_usd": max(b["high"] for b in bars),
                    "session_low_usd": min(b["low"] for b in bars),
                    "sleeve_equity_usd": 5000, "day_pnl_usd": 0}
    first_put = evaluate({**base_payload, "side": "PUT_CREDIT"}, now)
    first_call = evaluate({**base_payload, "side": "CALL_CREDIT"}, now)

    merged_structures = list(dict.fromkeys(first_put.structures + first_call.structures))
    chosen_side: str | None = None
    if first_put.structures and first_put.reasons == ("'quote'",):
        chosen_side = "PUT_CREDIT"
    elif first_call.structures and first_call.reasons == ("'quote'",):
        chosen_side = "CALL_CREDIT"

    output = {"status": "NO_TRADE", "bucket_at": bucket,
              "spot_usd": spot,
              "structures": merged_structures,
              "reasons": list(first_put.reasons if chosen_side != "CALL_CREDIT" else first_call.reasons),
              "execution": "DISABLED_ACCOUNT_AND_ORDER_STATE_UNVERIFIED"}
    # The first pass lacks a quote by design. Spend quote units only when that
    # is the sole remaining gate after structure, timing and pullback checks.
    if allow_candidate_quotes and chosen_side is not None:
        quote_now = now_fn() if now_fn is not None else now
        q = indicative_quote(client, bars, spot, atr, session, quote_now, side=chosen_side, heatmap_now=raw)
        eval_payload = {**base_payload, "side": chosen_side,
                        "quote": {k: v for k, v in q.items() if not k.startswith("indicative_")}}
        eval_now = now_fn() if now_fn is not None else now
        result = evaluate(eval_payload, eval_now)
        output["status"] = (
            "RESEARCH_CANDIDATE"
            if result.status in ("CANDIDATE_PUT_CREDIT", "CANDIDATE_CALL_CREDIT")
            else "NO_TRADE"
        )
        output["side"] = chosen_side
        output["reasons"] = list(result.reasons)
        output["quote"] = {"short_strike": q["short_strike"], "long_strike": q["long_strike"],
                           "short_bid": q["short_bid"], "short_ask": q["short_ask"],
                           "long_bid": q["long_bid"], "long_ask": q["long_ask"],
                           "quoted_at": q["quoted_at"],
                           **{k: q[k] for k in ("short_quoted_at", "long_quoted_at") if k in q},
                           "indicative_credit_usd": q["indicative_credit_usd"],
                           "indicative_max_loss_usd": q["indicative_max_loss_usd"]}
        if q.get("defense_wall") is not None:
            output["quote"]["defense_wall"] = q["defense_wall"]
        output["invalidation_spot"] = compute_invalidation_spot(bars, float(q["short_strike"]), atr, chosen_side)
        if archive_tap is not None:
            quote_recv_utc = eval_now.astimezone(timezone.utc)
            archive_tap.tap_record(
                record_key=f"spx_candidate_quote:{bucket}:{chosen_side}",
                dataset="spx_candidate_quote",
                session_date_et=session,
                ticker="SPX",
                event_at_utc=str(q.get("quoted_at") or quote_recv_utc.isoformat()),
                received_at_utc=quote_recv_utc.isoformat(),
                payload=q,
                metadata={"bucket_at": bucket, "side": chosen_side, "received_at_known": now_fn is not None},
            )
    output["new_observation"] = store.record(bucket, output)
    if archive_tap is not None:
        dec_dt = (now_fn() if now_fn is not None else now).astimezone(timezone.utc)
        archive_tap.tap_decision(
            audit_id=f"spx:{bucket}",
            engine="spx_vertical",
            session_date_et=session,
            ticker="SPX",
            decided_at_utc=dec_dt.isoformat(),
            status=str(output.get("status") or "UNKNOWN"),
            payload=output,
        )
    return output


def publish_observation(output: dict, now: datetime) -> str | None:
    if output.get("status") != "RESEARCH_CANDIDATE" or not output.get("new_observation"):
        return None
    q = output["quote"]
    side = output.get("side", "PUT_CREDIT")
    leg_type = "Put" if side == "PUT_CREDIT" else "Call"
    side_cn = "Put 贷方价差" if side == "PUT_CREDIT" else "Call 贷方价差"
    short_k = f"{float(q['short_strike']):g}"
    long_k = f"{float(q['long_strike']):g}"
    session = now.astimezone(ET).date().isoformat()
    inv = output.get("invalidation_spot")
    event = {
        "event_type": "signal",
        "signal_id": output["bucket_at"],
        "session_date_et": session,
        "data_at": output["bucket_at"],
        "direction": f"{side}_RESEARCH_ONLY",
        "expiration": session,
        "short_leg": f"SPXW {q['short_strike']} {leg_type}",
        "long_leg": f"SPXW {q['long_strike']} {leg_type}",
        "quantity": 1,
        "credit_usd": q["indicative_credit_usd"],
        "max_loss_usd": q["indicative_max_loss_usd"],
        "reason": "研究候选；模拟账户持仓和日盈亏未核对；未下单",
        "embed_title": f"📣 研究候选 SPXW｜{side_cn} {short_k}/{long_k}{leg_type}",
        "embed_fields": [
            {"name": "策略方向", "value": side_cn, "inline": True},
            {"name": "短腿卖出", "value": f"`SPXW {short_k} {leg_type}`", "inline": True},
            {"name": "长腿保护", "value": f"`SPXW {long_k} {leg_type}`", "inline": True},
            {"name": "净权利金", "value": f"${float(q['indicative_credit_usd']):.2f} / 组", "inline": True},
            {"name": "最大理论亏损", "value": f"${float(q['indicative_max_loss_usd']):.2f} / 组", "inline": True},
            {"name": "现货失效价", "value": f"{float(inv):.2f}" if inv is not None else "N/A", "inline": True},
            {"name": "说明", "value": "研究候选；模拟账户持仓和日盈亏未核对；未下单", "inline": False},
        ],
    }
    return deliver(event)


def _format_summary(summary: dict) -> str:
    win_rate = f"{summary['win_rate_pct']}%" if summary.get("win_rate_pct") is not None else "N/A"
    has_open = "有" if summary.get("open_position") else "无"
    return (
        f"已平仓 {summary['closed_trades']} 笔｜胜率 {win_rate}｜"
        f"净盈亏 ${summary['total_realized_pnl_usd']}（含费 ${summary.get('total_fees_usd', 0.0)}）｜"
        f"最大回撤 ${summary['max_drawdown_usd']}｜持仓 {has_open}"
    )


def publish_daily_report(book: ShadowBook, session_date: str, quota_remaining: int | None, *, deliver_fn=deliver, health=None) -> str:
    event = {
        "event_type": "report",
        "signal_id": "daily-close-13et",
        "session_date_et": session_date,
        "session_summary": _format_summary(book.summary(session=session_date)) + (health.summary() if health else ""),
        "cumulative_summary": _format_summary(book.summary()),
        "quota_remaining": quota_remaining,
        "reason": "SPX 0DTE 垂直价差 13:00 ET 收盘自动复盘（本地影子账本）",
    }
    return deliver_fn(event)


def _safe_deliver(event: dict) -> None:
    try:
        status = deliver(event)
        print(json.dumps({"discord": status}, ensure_ascii=False), flush=True)
    except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
        print(json.dumps({"discord": "FAILED", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)


def filter_shadow_discord_event(
    shadow_result: dict | None,
    miss_streaks: dict[str, int],
    *,
    min_fault_streak: int = 2,
) -> dict | None:
    """Suppress transient single-minute SHADOW_URGENT_REVIEW Discord alerts until persistent."""
    if not isinstance(shadow_result, dict):
        return None
    st = shadow_result.get("status")
    if st == "SHADOW_URGENT_REVIEW":
        if "URGENT_MANUAL_REVIEW_BAD_QUOTE" in str(shadow_result.get("reason")):
            return shadow_result  # Both attempts have already failed the pair check.
        key = str(shadow_result.get("simulation_id") or "spx-open-position")
        miss_streaks[key] = miss_streaks.get(key, 0) + 1
        return shadow_result if miss_streaks[key] >= max(1, min_fault_streak) else None
    if st in ("SHADOW_HOLD", "SHADOW_OPEN", "SHADOW_CLOSE", "NO_SHADOW_POSITION"):
        miss_streaks.clear()
        return shadow_result if st in ("SHADOW_OPEN", "SHADOW_CLOSE") else None
    return None


def handle_session_end_open_position(
    client: NightwatchClient,
    book: ShadowBook,
    now: datetime,
    *,
    max_retries: int = 3,
    max_total_seconds: float = 20.0,
    sleep_fn=wall_time.sleep,
    deliver_fn=None,
    now_fn=None,
    mono_fn=wall_time.monotonic,
) -> dict:
    """Prioritize closing an open SPXW spread at/past session cutoff without fabricating prices."""
    open_pos = book.open_position()
    if open_pos is None:
        return {"status": "NO_SHADOW_POSITION"}

    deadline_mono = mono_fn() + max(0.5, float(max_total_seconds))
    last_err = "exit quotes unavailable at session end"
    for attempt in range(max(1, int(max_retries))):
        if mono_fn() >= deadline_mono:
            last_err = "session-end wall-clock budget reached"
            break
        eval_now = now_fn() if now_fn is not None else now
        try:
            # Query dual-leg closing option quotes first without blocking on spot.
            res = book.evaluate_open(
                client,
                None,
                eval_now,
                spot_at=None,
                now_fn=now_fn,
                deadline_mono=deadline_mono,
                mono_fn=mono_fn,
            )
            if res.get("status") == "SHADOW_CLOSE" or book.open_position() is None:
                return res
            if res.get("status") == "SHADOW_HOLD" and mono_fn() < deadline_mono:
                spot_now: float | None = None
                spot_ts: datetime | None = None
                try:
                    rem_spot = deadline_mono - mono_fn()
                    if rem_spot > 0.0:
                        client_clock = getattr(client, "_time", wall_time.time)
                        spot_deadline = float(client_clock()) + rem_spot
                        spot_now, spot_ts = fetch_spx_spot_record_now(
                            client,
                            eval_now,
                            deadline_ts=spot_deadline,
                            max_attempts=1,
                        )
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError):
                    spot_now = None
                    spot_ts = None
                if spot_now is not None and mono_fn() < deadline_mono:
                    res = book.evaluate_open(
                        client,
                        spot_now,
                        eval_now,
                        spot_at=spot_ts,
                        now_fn=now_fn,
                        deadline_mono=deadline_mono,
                        mono_fn=mono_fn,
                    )
                    if res.get("status") == "SHADOW_CLOSE" or book.open_position() is None:
                        return res
            last_err = str(res.get("reason") or res.get("status") or last_err)
        except (NightwatchError, DataUnavailable, ShadowError, sqlite3.OperationalError, KeyError, TypeError, ValueError) as exc:
            last_err = str(exc)
        if attempt + 1 < max(1, int(max_retries)):
            rem = deadline_mono - mono_fn()
            if rem <= 0.0:
                break
            if sleep_fn is not None:
                sleep_fn(min(1.0, rem))

    unresolved = {
        "status": "UNRESOLVED_OPEN_POSITION",
        "simulation_id": open_pos["id"],
        "short_strike": open_pos.get("short_strike"),
        "long_strike": open_pos.get("long_strike"),
        "reason": f"session-end exit failed after retries ({last_err}); local position remains OPEN",
    }
    if deliver_fn is not None:
        session_et = now.astimezone(ET).date().isoformat()
        try:
            deliver_fn({
                "event_type": "fault",
                "signal_id": f"session-end-unresolved-{open_pos['id']}",
                "session_date_et": session_et,
                "reason": unresolved["reason"],
            })
        except Exception:
            pass
    return unresolved


def _finalize_session_end_exit(
    store: Store,
    res_end: dict,
    *,
    last_spot_usd: float | None,
    now: datetime,
    discord_enabled: bool,
    session_et: str,
    deliver_fn=deliver,
    health=None, held=None,
) -> int:
    """Persist King follow-up, deliver shadow_close Discord alert, and return process exit_code increment."""
    print(json.dumps(res_end, ensure_ascii=False), flush=True)
    if res_end.get("status") == "SHADOW_CLOSE":
        if health and held:
            event = health.observe(f"{held['short_symbol']} / {held['long_symbol']}", datetime.now(ET))
            if event and discord_enabled:
                _safe_deliver(event)
        try:
            record_king_close(store, res_end, last_spot_usd, now)
        except (OSError, sqlite3.Error, KeyError, TypeError, ValueError):
            pass
        if discord_enabled:
            try:
                deliver_fn({
                    "event_type": "shadow_close",
                    "signal_id": res_end.get("simulation_id") or "session-end-close",
                    "session_date_et": session_et,
                    "reason": res_end.get("reason", "TIME_EXIT_13_ET"),
                    "realized_pnl_usd": res_end.get("realized_pnl_usd"),
                })
            except (DeliveryError, ValueError):
                pass
        return 0
    if res_end.get("status") == "UNRESOLVED_OPEN_POSITION":
        return 2
    return 0


def next_tick(now: datetime) -> datetime:
    et = now.astimezone(ET)
    start = et.replace(hour=9, minute=35, second=25, microsecond=0)
    if et < start:
        return start
    elapsed = (et - start).total_seconds()
    return start + timedelta(minutes=5 * (math.floor(elapsed / 300) + 1))


def next_mark_tick(now: datetime) -> datetime:
    et = now.astimezone(ET)
    start = et.replace(hour=9, minute=35, second=25, microsecond=0)
    if et < start:
        return start
    elapsed = (et - start).total_seconds()
    return start + timedelta(seconds=30 * (math.floor(elapsed / 30) + 1))


def fetch_spx_spot_record_now(
    client: NightwatchClient,
    now: datetime,
    *,
    deadline_ts: float | None = None,
    max_attempts: int = 4,
) -> tuple[float, datetime]:
    ip_fn = client.index_price_now
    try:
        ip_params = inspect.signature(ip_fn).parameters
    except (TypeError, ValueError):
        ip_params = {}
    kwargs: dict = {}
    if deadline_ts is not None and "deadline_ts" in ip_params:
        kwargs["deadline_ts"] = deadline_ts
    if max_attempts != 4 and "max_attempts" in ip_params:
        kwargs["max_attempts"] = max_attempts
    data = _market_data(ip_fn("SPX", **kwargs))
    if not isinstance(data, dict) or data.get("ticker") != "SPX":
        raise DataUnavailable("SPX spot response is not SPX")
    if "as_of" not in data or "index_points" not in data:
        raise DataUnavailable("SPX spot response missing as_of or index_points")
    stamp = ts(str(data["as_of"]))
    if not now - timedelta(seconds=120) <= stamp <= now + timedelta(seconds=15):
        raise DataUnavailable("SPX spot price unavailable or stale")
    raw_spot = data["index_points"]
    if isinstance(raw_spot, bool) or raw_spot is None:
        raise DataUnavailable("invalid SPX index_points")
    try:
        spot = float(raw_spot)
    except (TypeError, ValueError) as exc:
        raise DataUnavailable("invalid SPX index_points") from exc
    if not math.isfinite(spot) or spot <= 0:
        raise DataUnavailable("invalid SPX index_points")
    return spot, stamp


def fetch_spx_spot_now(client: NightwatchClient, now: datetime) -> float:
    spot, _ = fetch_spx_spot_record_now(client, now)
    return spot


def mark_open_position_1m(
    client: NightwatchClient,
    book: ShadowBook,
    now: datetime,
    *,
    now_fn: Callable[[], datetime] | None = None,
    archive_tap: object | None = None,
) -> tuple[dict, dict]:
    spot_error: str | None = None
    spot_ts: datetime | None = None
    try:
        spot, spot_ts = fetch_spx_spot_record_now(client, now)
    except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
        spot = None
        spot_error = str(exc)
    eval_now = now_fn() if now_fn is not None else now
    shadow_result = book.evaluate_open(client, spot, eval_now, spot_at=spot_ts, now_fn=now_fn)
    mark_output: dict = {
        "status": "MARK_1M" if spot is not None else "MARK_1M_SPOT_DEGRADED",
        "checked_at": now.isoformat(),
        "spot_usd": spot,
    }
    if spot_error is not None:
        mark_output["spot_error"] = spot_error
    if archive_tap is not None:
        session = now.astimezone(ET).date().isoformat()
        recv_iso = eval_now.astimezone(timezone.utc).isoformat()
        if spot is not None and spot_ts is not None:
            spot_ev_iso = spot_ts.astimezone(timezone.utc).isoformat()
            archive_tap.tap_record(
                record_key=f"spx_spot_1m_live:SPX:{spot_ev_iso}",
                dataset="spx_spot_1m_live",
                session_date_et=session,
                ticker="SPX",
                event_at_utc=spot_ev_iso,
                received_at_utc=recv_iso,
                payload={"spot_usd": spot, "spot_at": spot_ev_iso},
                metadata={"source": "market_monitor.mark_open_position_1m"},
            )
        archive_tap.tap_decision(
            audit_id=f"spx_vertical_mark:{recv_iso}",
            engine="spx_vertical",
            session_date_et=session,
            ticker="SPX",
            decided_at_utc=recv_iso,
            status=str(mark_output["status"]),
            payload={"mark": mark_output, "shadow": shadow_result},
        )
    return mark_output, shadow_result


def _five_min_bucket_iso(now: datetime) -> str:
    et = now.astimezone(ET)
    floored = et.replace(minute=et.minute - (et.minute % 5), second=0, microsecond=0)
    return floored.isoformat()


def main() -> int:
    parser = argparse.ArgumentParser(description="SPX research monitor with optional local shadow ledger; never submits orders")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--once", action="store_true", help="read one completed bucket")
    group.add_argument("--watch", action="store_true", help="poll every completed 5m bucket until 13:00 ET")
    parser.add_argument("--discord", action="store_true", help="send research candidates to Discord")
    parser.add_argument("--shadow", action="store_true", help="record hypothetical local spread opens and closes")
    parser.add_argument("--no-research-archive", action="store_true", help="disable automatic passive research archive tap")
    parser.add_argument("--research-archive-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="research archive root directory")
    args = parser.parse_args()
    lock = Path("state/market_monitor.lock")
    lock.parent.mkdir(parents=True, exist_ok=True)
    with lock.open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another market monitor is already running", file=sys.stderr)
            return 1
        if args.watch and not is_nyse_trading_day(datetime.now(ET).date()):
            print(json.dumps({"status": "MARKET_CLOSED", "reason": "weekend or NYSE holiday"}), flush=True)
            if args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "signal_id": "market-closed",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "reason": "周末或 NYSE 法定假日，今日休市跳过监控",
                })
            return 0
        try:
            client = NightwatchClient()
            remaining = assert_discover(client.discover())
            print(json.dumps({"status": "READY_LOCAL_SHADOW" if args.shadow else "READY_READ_ONLY",
                              "quota_monthly_remaining": remaining}), flush=True)
            if args.watch and args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "signal_id": "startup",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "quota_remaining": remaining,
                    "reason": "Mac mini 自动监控已就绪（SPX 垂直价差 2.3｜节点收回+正Gamma防守｜最小权利金$0.50｜+50%锁利→+75%止盈｜含$4手续费）",
                })
            store = Store()
            book = ShadowBook() if args.shadow else None
            health = QuoteHealth("SPX")
            if book is not None and args.watch:
                book.ws_reader = pulse_pair
            research_arch, research_tap = ra.create_engine_archive_tap(
                "market_monitor",
                root_dir=args.research_archive_dir,
                enabled=not args.no_research_archive,
            )
            client.archive_tap = research_tap
            quota_warned = False
            quota_paused = False

            def _check_quota(rem: int | None) -> None:
                nonlocal quota_warned, quota_paused
                if rem is None:
                    return
                session_et = datetime.now(ET).date().isoformat()
                if rem < QUOTA_PAUSE_ENTRIES_THRESHOLD and not quota_paused:
                    quota_paused = True
                    quota_warned = True
                    if args.watch and args.discord:
                        _safe_deliver({
                            "event_type": "ops",
                            "signal_id": "quota-pause-entries",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": (
                                f"Nightwatch 月剩余额度仅 {rem} (< {QUOTA_PAUSE_ENTRIES_THRESHOLD})，"
                                "已暂停开新仓，仅保留持仓止损监控"
                            ),
                        })
                elif rem < QUOTA_WARN_THRESHOLD and not quota_warned:
                    quota_warned = True
                    if args.watch and args.discord:
                        _safe_deliver({
                            "event_type": "ops",
                            "signal_id": "quota-warning",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": f"Nightwatch 月剩余额度低于预警线：{rem} (< {QUOTA_WARN_THRESHOLD})",
                        })

            _check_quota(remaining)
            last_spot_usd: float | None = None
            miss_streaks: dict[str, int] = {}
            exit_code = 0
            tap_close_ok = True
            with ra.install_graceful_shutdown_handlers() as shutdown_state:
              try:
                while True:
                    now = datetime.now(timezone.utc)
                    et = now.astimezone(ET)
                    had_open = bool(book and book.open_position())
                    flat_h, flat_m = spx_vertical_flat_by_hm(et.date())
                    cutoff_t = time(flat_h, flat_m, 25)
                    flat_t = time(flat_h, flat_m)
                    held = book.open_position() if had_open and book else None
                    if args.watch and et.time() >= cutoff_t:
                        if had_open and book is not None:
                            res_end = handle_session_end_open_position(
                                client,
                                book,
                                now,
                                deliver_fn=(deliver if args.discord else None),
                                now_fn=lambda: datetime.now(timezone.utc),
                            )
                            rc = _finalize_session_end_exit(
                                store,
                                res_end,
                                last_spot_usd=last_spot_usd,
                                now=now,
                                discord_enabled=args.discord, health=health, held=held,
                                session_et=et.date().isoformat(),
                            )
                            if rc:
                                exit_code = rc
                        break
                    due = None
                    if args.watch:
                        due = next_mark_tick(now) if had_open else next_tick(now)
                        if due.time() > cutoff_t:
                            if had_open and book is not None:
                                sleep_sec = max(
                                    0.0,
                                    (et.replace(hour=flat_h, minute=flat_m, second=25, microsecond=0) - et).total_seconds(),
                                )
                                wall_time.sleep(sleep_sec)
                                end_now = datetime.now(timezone.utc)
                                res_end = handle_session_end_open_position(
                                    client,
                                    book,
                                    end_now,
                                    deliver_fn=(deliver if args.discord else None),
                                    now_fn=lambda: datetime.now(timezone.utc),
                                )
                                rc = _finalize_session_end_exit(
                                    store,
                                    res_end,
                                    last_spot_usd=last_spot_usd,
                                    now=end_now,
                                    discord_enabled=args.discord, health=health, held=held,
                                    session_et=end_now.astimezone(ET).date().isoformat(),
                                )
                                if rc:
                                    exit_code = rc
                            break
                        wall_time.sleep(max(0, (due - et).total_seconds()))
                        now = datetime.now(timezone.utc)
                        et = now.astimezone(ET)
                        had_open = bool(book and book.open_position())
                        if had_open and book is not None and et.time() >= flat_t:
                            res_end = handle_session_end_open_position(
                                client,
                                book,
                                now,
                                deliver_fn=(deliver if args.discord else None),
                                now_fn=lambda: datetime.now(timezone.utc),
                            )
                            rc = _finalize_session_end_exit(
                                store,
                                res_end,
                                last_spot_usd=last_spot_usd,
                                now=now,
                                discord_enabled=args.discord, health=health, held=held,
                                session_et=et.date().isoformat(),
                            )
                            if rc:
                                exit_code = rc
                            if et.time() >= cutoff_t or res_end.get("status") == "SHADOW_CLOSE":
                                break
                            continue
                    _check_quota(client.monthly_remaining)
                    allow_new_entries = (
                        client.monthly_remaining is None
                        or client.monthly_remaining >= QUOTA_PAUSE_ENTRIES_THRESHOLD
                    )
                    is_1m_mark_only = args.watch and had_open and due is not None and (due.minute % 5 != 0 or due.second != 25)
                    shadow_result = None
                    spot_for_obs: float | None = None
                    if is_1m_mark_only and book is not None:
                        try:
                            result, shadow_result = mark_open_position_1m(
                                client,
                                book,
                                now,
                                now_fn=lambda: datetime.now(timezone.utc),
                                archive_tap=research_tap,
                            )
                            if result.get("spot_usd") is not None:
                                spot_for_obs = float(result["spot_usd"])
                                last_spot_usd = spot_for_obs
                        except (NightwatchError, DataUnavailable, ShadowError, sqlite3.OperationalError, KeyError, TypeError, ValueError) as exc:
                            result = {"status": "DATA_FAILURE", "reason": str(exc),
                                      "action": "NO_NEW_TRADE; URGENT_REVIEW_ANY_OPEN_SHADOW_POSITION"}
                            shadow_result = {"status": "SHADOW_URGENT_REVIEW", "reason": str(exc)}
                        print(json.dumps(result, ensure_ascii=False), flush=True)
                        if shadow_result:
                            print(json.dumps(shadow_result, ensure_ascii=False), flush=True)
                    else:
                        try:
                            result = run_once(
                                client,
                                store,
                                now,
                                allow_candidate_quotes=(not had_open and allow_new_entries),
                                now_fn=lambda: datetime.now(timezone.utc),
                                archive_tap=research_tap,
                            )
                            if result.get("spot_usd") is not None:
                                spot_for_obs = float(result["spot_usd"])
                                last_spot_usd = spot_for_obs
                        except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                            result = {"status": "DATA_FAILURE", "reason": str(exc),
                                      "action": "NO_NEW_TRADE; URGENT_REVIEW_ANY_OPEN_SHADOW_POSITION"}
                        print(json.dumps(result, ensure_ascii=False), flush=True)
                        if book:
                            try:
                                if result["status"] == "DATA_FAILURE":
                                    if book.open_position():
                                        try:
                                            try:
                                                spot_now, spot_ts = fetch_spx_spot_record_now(client, now)
                                                spot_for_obs = spot_now
                                                last_spot_usd = spot_now
                                            except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError):
                                                spot_now = None
                                                spot_ts = None
                                            shadow_result = book.evaluate_open(
                                                client,
                                                spot_now,
                                                datetime.now(timezone.utc),
                                                spot_at=spot_ts,
                                                now_fn=lambda: datetime.now(timezone.utc),
                                            )
                                        except (NightwatchError, DataUnavailable, ShadowError, KeyError, TypeError, ValueError) as exc2:
                                            shadow_result = {
                                                "status": "SHADOW_URGENT_REVIEW",
                                                "reason": f"market data unavailable ({exc2}); local position remains open",
                                            }
                                elif had_open:
                                    b_ts = ts(str(result["bucket_at"])) if result.get("bucket_at") else None
                                    shadow_result = book.evaluate_open(
                                        client,
                                        float(result["spot_usd"]),
                                        datetime.now(timezone.utc),
                                        spot_at=b_ts,
                                        spot_max_age_sec=11 * 60,  # same bucket-start limit as snapshot_bucket
                                        now_fn=lambda: datetime.now(timezone.utc),
                                    )
                                elif result["status"] == "RESEARCH_CANDIDATE" and allow_new_entries:
                                    shadow_result = book.open_from_candidate(result, datetime.now(timezone.utc))
                            except (NightwatchError, ShadowError, KeyError, TypeError, ValueError) as exc:
                                shadow_result = {"status": "SHADOW_URGENT_REVIEW" if book.open_position() else "SHADOW_REJECTED",
                                                 "reason": str(exc)}
                            if shadow_result:
                                print(json.dumps(shadow_result, ensure_ascii=False), flush=True)
                    try:
                        if shadow_result and shadow_result.get("status") == "SHADOW_OPEN":
                            record_king_open(store, shadow_result, now)
                        elif shadow_result and shadow_result.get("status") == "SHADOW_CLOSE":
                            record_king_close(store, shadow_result, spot_for_obs, now)
                        if not is_1m_mark_only:
                            flush_king_followups(store, spot_for_obs, now)
                    except (OSError, sqlite3.Error, KeyError, TypeError, ValueError) as obs_exc:
                        print(json.dumps({"king_obs": "ERROR", "reason": str(obs_exc)}), file=sys.stderr)
                    _check_quota(client.monthly_remaining)
                    if held and shadow_result:
                        failed = shadow_result["status"] == "SHADOW_URGENT_REVIEW" or shadow_result.get("stops_on_hold")
                        reason = str(shadow_result.get("reason", ""))
                        if "stale" in reason:
                            detail = f"报价延迟 {book.quote_age:.1f} 秒或时钟异常" if book.quote_age else "报价时间异常"
                        elif "conflicting" in reason:
                            detail = "REST 与 WS 同时刻价格冲突"
                        elif shadow_result.get("stops_on_hold"):
                            detail = "报价重复、倒序或点差过宽，期权止损暂停"
                        else:
                            detail = "双腿报价或退出检查失败"
                        label = f"{held['short_symbol']} / {held['long_symbol']}"
                        event = health.observe(label, datetime.now(ET),
                            detail if failed else None,
                            age=book.quote_age, backup=not failed and book.quote_source == "WS",
                            immediate=not args.watch or "URGENT_MANUAL" in reason)
                        if event and args.discord:
                            _safe_deliver(event)
                    if args.discord:
                        try:
                            delivery = publish_observation(result, now)
                            if delivery:
                                print(json.dumps({"discord": delivery}), flush=True)
                            discord_shadow = filter_shadow_discord_event(
                                shadow_result,
                                miss_streaks,
                                min_fault_streak=2 if args.watch else 1,
                            )
                            if discord_shadow and not (held and discord_shadow["status"] == "SHADOW_URGENT_REVIEW"):
                                st = discord_shadow["status"]
                                shadow_side = discord_shadow.get("side", "PUT_CREDIT")
                                leg_type = "Put" if shadow_side == "PUT_CREDIT" else "Call"
                                side_cn = "Put 贷方价差" if shadow_side == "PUT_CREDIT" else "Call 贷方价差"
                                default_fault_id = f"shadow-data-failure-{_five_min_bucket_iso(now)}"
                                sig_id = discord_shadow.get("simulation_id") or default_fault_id
                                ev_reason = discord_shadow.get("reason", discord_shadow.get("note", "local hypothetical fill"))
                                event = {
                                    "event_type": "shadow_open" if st == "SHADOW_OPEN" else
                                    "shadow_close" if st == "SHADOW_CLOSE" else "fault",
                                    "signal_id": sig_id,
                                    "session_date_et": now.astimezone(ET).date().isoformat(),
                                    "direction": f"{shadow_side}_SHADOW_ONLY",
                                    "expiration": discord_shadow.get("expiration"),
                                    "short_leg": f"SPXW {discord_shadow['short_strike']} {leg_type}" if "short_strike" in discord_shadow else None,
                                    "long_leg": f"SPXW {discord_shadow['long_strike']} {leg_type}" if "long_strike" in discord_shadow else None,
                                    "invalidation_spot": discord_shadow.get("invalidation_spot"),
                                    "reason": ev_reason,
                                    "credit_usd": discord_shadow.get("credit_points"),
                                    "debit_usd": discord_shadow.get("debit_points"),
                                    "max_loss_usd": discord_shadow.get("max_loss_usd"),
                                    "realized_pnl_usd": discord_shadow.get("realized_pnl_usd"),
                                }
                                if st in ("SHADOW_OPEN", "SHADOW_CLOSE") and "short_strike" in discord_shadow and "long_strike" in discord_shadow:
                                    sk = f"{float(discord_shadow['short_strike']):g}"
                                    lk = f"{float(discord_shadow['long_strike']):g}"
                                    cr = discord_shadow.get("credit_points")
                                    cr_txt = f"${float(cr):.2f}" if cr is not None else "N/A"
                                    ml = discord_shadow.get("max_loss_usd")
                                    ml_txt = f"${float(ml):.2f}" if ml is not None else "N/A"
                                    if st == "SHADOW_OPEN":
                                        inv = discord_shadow.get("invalidation_spot")
                                        event["embed_title"] = f"🟢 开仓 SPXW｜{side_cn} {sk}/{lk}{leg_type}"
                                        event["embed_fields"] = [
                                            {"name": "策略方向", "value": side_cn, "inline": True},
                                            {"name": "短腿卖出", "value": f"`SPXW {sk} {leg_type}`", "inline": True},
                                            {"name": "长腿保护", "value": f"`SPXW {lk} {leg_type}`", "inline": True},
                                            {"name": "净权利金", "value": cr_txt, "inline": True},
                                            {"name": "最大理论亏损", "value": ml_txt, "inline": True},
                                            {"name": "现货失效价", "value": f"{float(inv):.2f}" if inv is not None else "N/A", "inline": True},
                                            {"name": "到期日", "value": str(discord_shadow.get("expiration") or "N/A"), "inline": True},
                                            {"name": "张数", "value": "1 组", "inline": True},
                                            {"name": "开仓说明", "value": str(ev_reason), "inline": False},
                                        ]
                                        event["embed_footer"] = f"{sig_id} · 本地模拟盘（假设成交，非券商订单）"
                                    else:
                                        pnl = float(discord_shadow.get("realized_pnl_usd") or 0.0)
                                        pnl_s = f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}"
                                        icon = "✅" if pnl >= 0 else "❌"
                                        db = discord_shadow.get("debit_points")
                                        db_txt = f"${float(db):.2f}" if db is not None else "N/A"
                                        event["embed_title"] = f"{icon} 平仓 SPXW {side_cn} {sk}/{lk}{leg_type}｜{pnl_s}"
                                        event["embed_fields"] = [
                                            {"name": "策略方向", "value": side_cn, "inline": True},
                                            {"name": "短腿卖出", "value": f"`SPXW {sk} {leg_type}`", "inline": True},
                                            {"name": "长腿保护", "value": f"`SPXW {lk} {leg_type}`", "inline": True},
                                            {"name": "净盈亏", "value": pnl_s, "inline": True},
                                            {"name": "入场净权利金", "value": cr_txt, "inline": True},
                                            {"name": "平仓回购价", "value": db_txt, "inline": True},
                                            {"name": "平仓原因", "value": str(ev_reason), "inline": False},
                                        ]
                                        event["embed_footer"] = f"{sig_id} · 本地模拟盘（假设成交，非券商订单）"
                                print(json.dumps({"discord": deliver(event)}), flush=True)
                        except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
                            print(json.dumps({"discord": "FAILED", "reason": str(exc)}), file=sys.stderr)
                    if args.once:
                        return 0 if result["status"] != "DATA_FAILURE" else 2
                try:
                    flush_king_followups(store, last_spot_usd, datetime.now(timezone.utc), force_session_end=True)
                except (OSError, sqlite3.Error, KeyError, TypeError, ValueError) as obs_exc:
                    print(json.dumps({"king_obs": "ERROR", "reason": str(obs_exc)}), file=sys.stderr)
                if args.watch and args.discord and book is not None:
                    try:
                        status = publish_daily_report(
                            book, datetime.now(ET).date().isoformat(), client.monthly_remaining, health=health
                        )
                        print(json.dumps({"discord": status}, ensure_ascii=False), flush=True)
                    except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
                        print(json.dumps({"discord": "FAILED", "reason": str(exc)}), file=sys.stderr)
              except ra.GracefulShutdown:
                print(json.dumps({"status": "GRACEFUL_SHUTDOWN", "signal": shutdown_state.requested_signal}), flush=True)
              finally:
                shutdown_state.begin_cleanup()
                if research_tap is not None:
                    tap_close_ok = research_tap.close(timeout=20.0)
                if research_arch is not None:
                    research_arch.close()
                store.close()
                if book:
                    book.close()
            if not tap_close_ok and exit_code == 0:
                exit_code = 3
            return exit_code
        except (NightwatchError, DataUnavailable) as exc:
            print(json.dumps({"status": "STARTUP_FAILURE", "reason": str(exc)}), file=sys.stderr)
            if args.discord:
                _safe_deliver({
                    "event_type": "fault",
                    "signal_id": "startup-failure",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "reason": str(exc),
                })
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
