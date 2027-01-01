"""SPX 0DTE Pulse & Microstructure Desk — backend engine, WS bridge, & SSE server.

Read-only Nightwatch Pro+ observation desk running on `127.0.0.1:8765`.
Combines causal 4-gate Flow Pulse (`spx_flow_pulse.py`) with 0DTE Liq/Flex
Microstructure (`spx_microstructure.py`), ETag-conditional live Dealer GEX,
and TradingView `lightweight-charts` UI (`spx_pulse_ui.html`).

Safety: OBSERVATION_ONLY — never connects to broker/execution APIs.
"""

from __future__ import annotations

import argparse
import json
import math
import mimetypes
import queue
import re
import signal
import sqlite3
import statistics
import sys
import threading
import time
from collections import deque
from collections.abc import Callable
from datetime import date, datetime, time as dt_time, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlparse
from zoneinfo import ZoneInfo

import radar_store
import pulse_ignition
from pulse_drawings_store import PulseDrawingsStore
from pulse_view_hub import PulseViewHub, capabilities
from desk_overlays import (
    aggregate_candles,
    compute_cross_index_smt,
    compute_cumulative_flow,
    compute_flow_overview,
    compute_gex_diagnostics,
    compute_ict_overlays,
    compute_intraday_refs,
    compute_qt_and_climax_state,
    compute_resonance_signals,
    compute_rth_regime_state,
    compute_vwap_bands,
    format_heatmap_grid,
)
from discord_notifier import deliver as deliver_event, deliver_strict
from quote_health import WideSpreadHoldTracker
import bar_history as bh
import research_archive as ra
import shared_heatmap_cache as shc
import spx_forecast
import spx_forecast_v2
from flow_revisions import aggregate_key, revision_rank
from flow_strategy import parse_occ_symbol
from market_calendar import is_nyse_trading_day, nyse_close_hm, nyse_session_boundaries
from nightwatch_client import NightwatchClient, NightwatchError
from nightwatch_stream import (
    NightwatchStreamManager,
    dealer_gex_live,
    flow_ticker_bars,
    nearest_option_expiration,
    volatility_bundle,
)
from pulse_t3_paper import (
    DEFAULT_DB_PATH as DEFAULT_T3_DB_PATH,
    ENTRY_END_ET as T3_ENTRY_END_ET,
    ENTRY_START_ET as T3_ENTRY_START_ET,
    PulseT3Book,
    PulseT3BookError,
    format_summary_text as format_t3_summary_text,
    select_atm_spxw_contract,
)
from spx_flow_pulse import FlowEventTracker, calculate_flow_pulse
from spx_microstructure import (
    SAFETY_CODE as OBSERVATION_SAFETY,
    SAFETY_TEXT,
    MicrostructureEngine,
)

ET = ZoneInfo("America/New_York")
ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_DB_PATH = ROOT_DIR / "state" / "spx_pulse_desk.sqlite3"
UI_HTML_PATH = ROOT_DIR / "spx_pulse_ui.html"
VENDOR_DIR = ROOT_DIR / "static" / "vendor"
APP_DIST_DIR = ROOT_DIR / "pulse-desktop" / "dist"
WATCHLIST = (
    "SPX", "SPY", "QQQ", "IWM", "NVDA", "TSLA", "AAPL",
    "MSFT", "META", "AMD", "GOOGL", "AMZN", "MU", "SNDK",
)


def _has_vol_payload(payload: Any) -> bool:
    return isinstance(payload, dict) and (
        payload.get("iv_rank") is not None
        or payload.get("stats") is not None
        or bool(payload.get("term_structure"))
    )


def _latest_trading_date_et(now_utc: datetime | None = None) -> str:
    now_et = (now_utc or datetime.now(timezone.utc)).astimezone(ET)
    d = now_et.date()
    if (now_et.hour, now_et.minute) < (9, 0):
        d = d - timedelta(days=1)
    while not is_nyse_trading_day(d):
        d = d - timedelta(days=1)
    return d.isoformat()


def _epoch_to_utc(v: float) -> datetime | None:
    if not math.isfinite(v) or v <= 0:
        return None
    if v > 1e17:
        v /= 1e9
    elif v > 1e14:
        v /= 1e6
    elif v > 1e11:
        v /= 1e3
    try:
        return datetime.fromtimestamp(v, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _parse_ts(raw: Any) -> datetime | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo is not None else None
    if isinstance(raw, (int, float)):
        return _epoch_to_utc(float(raw))
    s = str(raw).strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return _epoch_to_utc(float(s))
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc) if dt.tzinfo is not None else None
    except ValueError:
        return None


def aggregate_5m_candles(bars_1m: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate ascending 1m bars into 5m OHLC candles."""
    buckets: dict[int, dict[str, Any]] = {}
    for b in sorted(bars_1m, key=lambda x: x["time"]):
        t5 = int(b["time"]) - (int(b["time"]) % 300)
        cur = buckets.get(t5)
        if cur is None:
            buckets[t5] = {
                "time": t5,
                "open": float(b["open"]),
                "high": float(b["high"]),
                "low": float(b["low"]),
                "close": float(b["close"]),
            }
        else:
            cur["high"] = max(cur["high"], float(b["high"]))
            cur["low"] = min(cur["low"], float(b["low"]))
            cur["close"] = float(b["close"])
    return [buckets[k] for k in sorted(buckets)]


class DeskStore:
    """SQLite persistence for session bars and confirmed pulse/micro events."""

    def __init__(self, path: Path = DEFAULT_DB_PATH) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(str(path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS bars_1m ("
            "session_date_et TEXT NOT NULL, time_sec INTEGER NOT NULL, "
            "open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, "
            "PRIMARY KEY (session_date_et, time_sec))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS events ("
            "event_id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, "
            "kind TEXT NOT NULL, ts_ms INTEGER NOT NULL, payload TEXT NOT NULL)"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS hist_gex_1m ("
            "session_date_et TEXT NOT NULL, minute_at TEXT NOT NULL, "
            "payload TEXT NOT NULL, PRIMARY KEY (session_date_et, minute_at))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS hist_flow_orders ("
            "session_date_et TEXT NOT NULL, aggregate_id TEXT NOT NULL, "
            "occurred_at TEXT NOT NULL, payload TEXT NOT NULL, "
            "PRIMARY KEY (session_date_et, aggregate_id))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS bars_1m_v2 ("
            "ticker TEXT NOT NULL, session_date_et TEXT NOT NULL, time_sec INTEGER NOT NULL, "
            "open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL DEFAULT 0, "
            "PRIMARY KEY (ticker, session_date_et, time_sec))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS bars_1d_v2 ("
            "ticker TEXT NOT NULL, bar_date TEXT NOT NULL, "
            "open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL DEFAULT 0, "
            "PRIMARY KEY (ticker, bar_date))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS hist_gex_1m_v2 ("
            "ticker TEXT NOT NULL, session_date_et TEXT NOT NULL, minute_at TEXT NOT NULL, "
            "payload TEXT NOT NULL, PRIMARY KEY (ticker, session_date_et, minute_at))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS hist_flow_orders_v2 ("
            "ticker TEXT NOT NULL, session_date_et TEXT NOT NULL, aggregate_id TEXT NOT NULL, "
            "occurred_at TEXT NOT NULL, payload TEXT NOT NULL, "
            "PRIMARY KEY (ticker, session_date_et, aggregate_id))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS vol_cache ("
            "ticker TEXT NOT NULL, session_date_et TEXT NOT NULL, payload TEXT NOT NULL, "
            "PRIMARY KEY (ticker, session_date_et))"
        )
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS skew_history ("
            "ticker TEXT NOT NULL, session_date_et TEXT NOT NULL, et_minute TEXT NOT NULL, "
            "spot REAL, atm_iv REAL, iv25c REAL, iv25p REAL, rr25 REAL, bfly25 REAL, "
            "bs_cp_ema REAL, otm_call_liq REAL, otm_put_liq REAL, "
            "PRIMARY KEY (ticker, session_date_et, et_minute))"
        )
        self.conn.execute("""CREATE TABLE IF NOT EXISTS spx_ws_minutes (
            start_sec INTEGER PRIMARY KEY, open REAL, high REAL, low REAL, close REAL,
            seconds_seen INTEGER, max_delay_ms REAL, recorded_at REAL)""")
        self.conn.commit()

    def save_ws_minutes(self, rows):
        with self._lock, self.conn:
            self.conn.executemany("INSERT OR IGNORE INTO spx_ws_minutes VALUES (?,?,?,?,?,?,?,?)", rows)

    def save_bars_1m(self, session_date_et: str, bars: list[dict[str, Any]], *, ticker: str = "SPX", overwrite: bool = True) -> None:
        if not bars:
            return
        tk = str(ticker or "SPX").upper()
        conflict = "REPLACE" if overwrite else "IGNORE"
        with self._lock:
            self.conn.executemany(
                f"INSERT OR {conflict} INTO bars_1m_v2(ticker, session_date_et, time_sec, open, high, low, close, volume) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (tk, session_date_et, int(b["time"]), float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]), float(b.get("volume") or 0.0))
                    for b in bars
                ],
            )
            if tk == "SPX":
                self.conn.executemany(
                    f"INSERT OR {conflict} INTO bars_1m(session_date_et, time_sec, open, high, low, close) VALUES (?, ?, ?, ?, ?, ?)",
                    [(session_date_et, int(b["time"]), float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"])) for b in bars],
                )
            self.conn.commit()

    def load_bars_1m(self, session_date_et: str, *, ticker: str = "SPX") -> list[dict[str, Any]]:
        tk = str(ticker or "SPX").upper()
        with self._lock:
            rows = self.conn.execute(
                "SELECT time_sec, open, high, low, close, volume FROM bars_1m_v2 WHERE ticker = ? AND session_date_et = ? ORDER BY time_sec ASC",
                (tk, session_date_et),
            ).fetchall()
            if not rows and tk == "SPX":
                rows = self.conn.execute(
                    "SELECT time_sec, open, high, low, close, 0 AS volume FROM bars_1m WHERE session_date_et = ? ORDER BY time_sec ASC",
                    (session_date_et,),
                ).fetchall()
        return [
            {"time": int(r["time_sec"]), "open": float(r["open"]), "high": float(r["high"]), "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"] or 0.0)}
            for r in rows
        ]

    def save_bars_1d(self, ticker: str, bars: list[dict[str, Any]]) -> None:
        if not bars:
            return
        tk = str(ticker or "SPX").upper()
        with self._lock:
            self.conn.executemany(
                "INSERT OR REPLACE INTO bars_1d_v2(ticker, bar_date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
                [(tk, str(b["time"]), float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]), float(b.get("volume") or 0.0)) for b in bars],
            )
            self.conn.commit()

    def load_bars_1d(self, ticker: str) -> list[dict[str, Any]]:
        tk = str(ticker or "SPX").upper()
        with self._lock:
            rows = self.conn.execute(
                "SELECT bar_date, open, high, low, close, volume FROM bars_1d_v2 WHERE ticker = ? ORDER BY bar_date ASC",
                (tk,),
            ).fetchall()
        return [
            {"time": str(r["bar_date"]), "open": float(r["open"]), "high": float(r["high"]), "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"] or 0.0)}
            for r in rows
        ]

    def save_skew_minute(
        self,
        *,
        ticker: str,
        session_date_et: str,
        et_minute: str,
        point: dict[str, Any],
    ) -> None:
        """Persist 1-minute 0DTE Skew & Liq baseline row (0 API cost)."""
        tk = str(ticker or "SPX").upper()
        if not et_minute or not session_date_et:
            return
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO skew_history ("
                "ticker, session_date_et, et_minute, spot, atm_iv, iv25c, iv25p, rr25, bfly25, "
                "bs_cp_ema, otm_call_liq, otm_put_liq) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    tk,
                    session_date_et,
                    et_minute,
                    point.get("spot"),
                    point.get("atm_iv"),
                    point.get("iv25c"),
                    point.get("iv25p"),
                    point.get("rr25"),
                    point.get("bfly25"),
                    point.get("bs_cp_ema"),
                    point.get("otm_call_liq"),
                    point.get("otm_put_liq"),
                ),
            )
            self.conn.commit()

    def get_skew_nday_baseline(
        self,
        ticker: str,
        et_minute: str,
        *,
        exclude_session: str | None = None,
        max_days: int = 30,
    ) -> dict[str, Any]:
        """Compute historical same-minute N-day Skew baseline (requires >=5 prior sessions for z)."""
        tk = str(ticker or "SPX").upper()
        with self._lock:
            if exclude_session:
                rows = self.conn.execute(
                    "SELECT rr25, atm_iv, bs_cp_ema FROM skew_history "
                    "WHERE ticker = ? AND et_minute = ? AND session_date_et < ? "
                    "ORDER BY session_date_et DESC LIMIT ?",
                    (tk, et_minute, exclude_session, int(max_days)),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT rr25, atm_iv, bs_cp_ema FROM skew_history "
                    "WHERE ticker = ? AND et_minute = ? ORDER BY session_date_et DESC LIMIT ?",
                    (tk, et_minute, int(max_days)),
                ).fetchall()
        rr_vals = [float(r["rr25"]) for r in rows if r["rr25"] is not None]
        iv_vals = [float(r["atm_iv"]) for r in rows if r["atm_iv"] is not None]
        bs_vals = [float(r["bs_cp_ema"]) for r in rows if r["bs_cp_ema"] is not None]
        n = len(rr_vals)
        if n < 5:
            return {"nday_samples": n, "rr25_mean": None, "rr25_sd": None, "atm_iv_mean": None, "bs_cp_mean": None}
        return {
            "nday_samples": n,
            "rr25_mean": round(statistics.mean(rr_vals), 6),
            "rr25_sd": round(max(statistics.pstdev(rr_vals), 0.005), 6),
            "atm_iv_mean": round(statistics.mean(iv_vals), 6) if iv_vals else None,
            "bs_cp_mean": round(statistics.mean(bs_vals), 6) if bs_vals else None,
        }

    def save_hist_gex_1m(self, session_date_et: str, rows: list[dict[str, Any]], *, ticker: str = "SPX") -> None:
        if not rows:
            return
        tk = str(ticker or "SPX").upper()
        with self._lock:
            self.conn.executemany(
                "INSERT OR REPLACE INTO hist_gex_1m_v2(ticker, session_date_et, minute_at, payload) VALUES (?, ?, ?, ?)",
                [(tk, session_date_et, str(r["minute_at"]), json.dumps(r, ensure_ascii=False)) for r in rows if r.get("minute_at")],
            )
            if tk == "SPX":
                self.conn.executemany(
                    "INSERT OR REPLACE INTO hist_gex_1m(session_date_et, minute_at, payload) VALUES (?, ?, ?)",
                    [(session_date_et, str(r["minute_at"]), json.dumps(r, ensure_ascii=False)) for r in rows if r.get("minute_at")],
                )
            self.conn.commit()

    def load_hist_gex_1m(self, session_date_et: str, *, ticker: str = "SPX") -> list[dict[str, Any]]:
        tk = str(ticker or "SPX").upper()
        with self._lock:
            rows = self.conn.execute(
                "SELECT payload FROM hist_gex_1m_v2 WHERE ticker = ? AND session_date_et = ? ORDER BY minute_at ASC",
                (tk, session_date_et),
            ).fetchall()
            if not rows and tk == "SPX":
                rows = self.conn.execute(
                    "SELECT payload FROM hist_gex_1m WHERE session_date_et = ? ORDER BY minute_at ASC",
                    (session_date_et,),
                ).fetchall()
        return [json.loads(r["payload"]) for r in rows]

    def save_hist_flow_orders(self, session_date_et: str, rows: list[dict[str, Any]], *, ticker: str = "SPX") -> None:
        if not rows:
            return
        tk = str(ticker or "SPX").upper()
        with self._lock:
            self.conn.executemany(
                "INSERT OR REPLACE INTO hist_flow_orders_v2(ticker, session_date_et, aggregate_id, occurred_at, payload) VALUES (?, ?, ?, ?, ?)",
                [
                    (
                        tk,
                        session_date_et,
                        str(r.get("aggregate_id") or f"{r.get('occurred_at')}|{r.get('contract_symbol')}|{r.get('premium_usd')}"),
                        str(r.get("occurred_at") or ""),
                        json.dumps(r, ensure_ascii=False),
                    )
                    for r in rows
                ],
            )
            if tk == "SPX":
                self.conn.executemany(
                    "INSERT OR REPLACE INTO hist_flow_orders(session_date_et, aggregate_id, occurred_at, payload) VALUES (?, ?, ?, ?)",
                    [
                        (
                            session_date_et,
                            str(r.get("aggregate_id") or f"{r.get('occurred_at')}|{r.get('contract_symbol')}|{r.get('premium_usd')}"),
                            str(r.get("occurred_at") or ""),
                            json.dumps(r, ensure_ascii=False),
                        )
                        for r in rows
                    ],
                )
            self.conn.commit()

    def load_hist_flow_orders(self, session_date_et: str, *, ticker: str = "SPX") -> list[dict[str, Any]]:
        tk = str(ticker or "SPX").upper()
        with self._lock:
            rows = self.conn.execute(
                "SELECT payload FROM hist_flow_orders_v2 WHERE ticker = ? AND session_date_et = ? ORDER BY occurred_at ASC",
                (tk, session_date_et),
            ).fetchall()
            if not rows and tk == "SPX":
                rows = self.conn.execute(
                    "SELECT payload FROM hist_flow_orders WHERE session_date_et = ? ORDER BY occurred_at ASC",
                    (session_date_et,),
                ).fetchall()
        return [json.loads(r["payload"]) for r in rows]

    def save_vol_cache(self, ticker: str, session_date_et: str, payload: dict[str, Any]) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO vol_cache(ticker, session_date_et, payload) VALUES (?, ?, ?)",
                (str(ticker).upper(), session_date_et, json.dumps(payload, ensure_ascii=False)),
            )
            self.conn.commit()

    def load_vol_cache(self, ticker: str, session_date_et: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT payload FROM vol_cache WHERE ticker = ? AND session_date_et = ?",
                (str(ticker).upper(), session_date_et),
            ).fetchone()
        return json.loads(row["payload"]) if row else None

    def save_event(self, event_id: str, session_date_et: str, kind: str, ts_ms: int, payload: dict[str, Any]) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO events(event_id, session_date_et, kind, ts_ms, payload) VALUES (?, ?, ?, ?, ?)",
                (event_id, session_date_et, kind, int(ts_ms), json.dumps(payload, ensure_ascii=False)),
            )
            self.conn.commit()

    def load_events(
        self,
        session_date_et: str,
        *,
        kind: str | None = None,
        ticker: str | None = None,
    ) -> list[dict[str, Any]]:
        tk = str(ticker).strip().upper() if ticker else None
        with self._lock:
            if kind is not None:
                rows = self.conn.execute(
                    "SELECT event_id, kind, ts_ms, payload FROM events WHERE session_date_et = ? AND kind = ? ORDER BY ts_ms ASC",
                    (session_date_et, kind),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT event_id, kind, ts_ms, payload FROM events WHERE session_date_et = ? ORDER BY ts_ms ASC",
                    (session_date_et,),
                ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            ev_id = str(row["event_id"] or "")
            ev_kind = str(row["kind"] or "")
            try:
                payload = json.loads(row["payload"])
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            if tk is not None:
                if ev_kind == "RESONANCE":
                    if not ev_id.startswith(f"RES-{tk}-"):
                        continue
                elif ev_kind == "PULSE":
                    if ev_id.startswith("pulse-"):
                        if tk != "SPX":
                            continue
                    elif not ev_id.startswith(f"{tk}-"):
                        p_tk = str(payload.get("ticker") or "SPX").strip().upper()
                        if p_tk != tk:
                            continue
                else:
                    p_tk = str(payload.get("ticker") or "SPX").strip().upper()
                    if p_tk != tk:
                        continue
            out.append(payload)
        return out

    def close(self) -> None:
        with self._lock:
            self.conn.close()


def recent_exit_contracts(state_dir: Path = Path("state"), *, now=None) -> set[str]:
    """Reconstruct the optional exit watch from local GEX and T3 closes, including after restart."""
    now = now or datetime.now(ET)
    if now.utcoffset() is None:
        raise ValueError("timestamp required")
    day = now.astimezone(ET).date()
    if not is_nyse_trading_day(day):
        return set()
    start, end = bh.session_bounds(day.isoformat())
    if not start <= now < end:
        return set()
    contracts = set()
    for name in ("gex_buyer_book", "pulse_t3_book"):
        db = state_dir / f"{name}.sqlite3"
        if not db.is_file():
            continue
        conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.05)
        try:
            for symbol, stamp in conn.execute("""SELECT contract_symbol,closed_at FROM positions
                    WHERE session_date_et=? AND status='CLOSED'""", (day.isoformat(),)):
                closed = _parse_ts(stamp)
                symbol = str(symbol or "").strip().upper()
                if (closed and start <= closed <= now <= closed + timedelta(minutes=30, seconds=15)
                        and re.fullmatch(r"[A-Z0-9.]{1,6}\d{6}[CP]\d{8}", symbol)):
                    contracts.add(symbol)
        finally:
            conn.close()
    return contracts


def open_strategy_contracts(state_dir: Path = Path("state")) -> set[str]:
    """Read only the open positions of the four independent local books."""
    contracts = set()
    for name, columns in (("shadow_book", "short_symbol,long_symbol"), ("flow_book", "contract_symbol"),
                          ("gex_buyer_book", "contract_symbol,parity_symbol"), ("pulse_t3_book", "contract_symbol")):
        db = state_dir / f"{name}.sqlite3"
        if not db.is_file():
            continue
        conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1)
        try:
            for row in conn.execute(f"SELECT {columns} FROM positions WHERE status='OPEN'"):
                for symbol in row:
                    if symbol:
                        contracts.add(symbol.strip().upper())
        finally:
            conn.close()
    return contracts


class PulseDeskService:
    """Core orchestrator holding market state, engines, SSE subscribers, & demo replay."""

    def __init__(
        self,
        *,
        db_path: Path = DEFAULT_DB_PATH,
        enable_discord: bool = False,
        enable_ignition: bool = True,
        ignition_discord: bool | None = None,
        discord_min_tier: int = 2,
        enable_t3_shadow: bool = False,
        t3_book_path: Path | None = None,
        now_fn: Callable[[], datetime] | None = None,
        archive_tap: Any | None = None,
        tail_observer: Any | None = None,
        quote_archive_heartbeat_seconds: float = 1.0,
    ) -> None:
        self.store = DeskStore(db_path)
        self.enable_discord = enable_discord
        self.enable_ignition = enable_ignition
        self.ignition_discord = enable_ignition and (enable_discord if ignition_discord is None else ignition_discord)
        self.ignition = None
        self.ignition_queue = queue.Queue(maxsize=32)
        self.discord_min_tier = max(2, int(discord_min_tier))
        self.enable_t3_shadow = bool(enable_t3_shadow)
        self.t3_book: PulseT3Book | None = (
            PulseT3Book(t3_book_path or DEFAULT_T3_DB_PATH) if self.enable_t3_shadow else None
        )
        self.client: NightwatchClient | None = None
        self.now_fn = now_fn
        self.archive_tap = archive_tap
        self._quote_archive_filter = ra.OptionQuoteArchiveFilter(heartbeat_seconds=quote_archive_heartbeat_seconds)
        self._local_protected_ttl: dict[str, float] = {}
        self._vol_warm_last_attempt: dict[tuple[str, str, bool], float] = {}
        self._t3_open_symbol: str | None = None
        self.tail_observer = tail_observer
        self.radar = None
        self.forecast_root = ra.DEFAULT_RESEARCH_DIR
        self.low_freq_cache = None
        self._lock = threading.RLock()
        self._t3_mark_lock = threading.Lock()
        self._t3_wide_hold_tracker = WideSpreadHoldTracker("Pulse T3+")
        self._sse_clients: list[queue.Queue[str]] = []

        self.mode: str = "LIVE"  # "LIVE" or "DEMO"
        self.ticker: str = "SPX"
        self.watchlist: list[str] = list(WATCHLIST)
        self.session_date_et: str = _latest_trading_date_et()
        self.spot: float | None = None
        self.prev_spot: float | None = None
        self.prev_close: float | None = None
        self.vix: float | None = None
        self.quota_remaining: int | None = None
        self.ws_manager: NightwatchStreamManager | None = None
        self.ws_status: dict[str, Any] = {
            "market_ws": "STANDBY",
            "flow_ws": "STANDBY",
            "active_ticker": "SPX",
            "contracts_count": 0,
            "last_index_at": None,
            "last_quote_at": None,
            "last_flow_at": None,
            "last_error": None,
        }
        self._last_stream_health_key: tuple[str, str, str] | None = None
        self._last_stream_health_ts: float | None = None

        self.bars_1m: list[dict[str, Any]] = []
        self.bars_1d: list[dict[str, Any]] = []
        self.sibling_bars_1m: list[dict[str, Any]] = []
        self._ws_minutes = {}
        self._saved_sibling_minute = 0
        self._bar_health = {}
        self._tick_latency_ms = {}
        self.flow_bars_1m: list[dict[str, Any]] = []
        self.gex_live: dict[str, Any] = {}
        self.gex_etag: str | None = None
        self._forecast_gex_ring: deque[tuple[datetime, datetime, dict[str, Any]]] = deque(maxlen=96)
        self._forecast_v2_captured: set[tuple[str, str]] = set()
        self._archived_morning_5m_cache: dict[str, dict[int, dict[str, Any]]] = {}
        self._afternoon_5m_repair_cache: dict[str, dict[int, dict[str, Any]]] = {}
        self._afternoon_5m_repair_last_fetch: float = 0.0
        self._afternoon_5m_repair_calls: dict[str, int] = {}

        self.quotes_by_symbol: dict[str, dict[str, Any]] = {}
        self._flow_heads: dict[str, tuple] = {}
        self.pending_trades: list[dict[str, Any]] = []
        self.recent_tape: deque[dict[str, Any]] = deque(maxlen=80)
        self.generations: deque[dict[str, Any]] = deque(maxlen=420)  # ~35m of 5s frames
        self.cached_flow_orders: list[dict[str, Any]] = []
        self._cached_resonance_signals: list[dict[str, Any]] = []
        self._cached_micro_signals: list[dict[str, Any]] = []
        self._heatmap_cache: dict[tuple[str, str, str], tuple[float, dict[str, Any]]] = {}
        self._live_session_date: str = self.session_date_et
        self._live_states: dict[str, dict[str, Any]] = {}
        self._spx_bg_micro: MicrostructureEngine | None = None
        self._spx_bg_latest_micro_frame: dict[str, Any] = {"available": False, "status": "等待行情帧", "safety": SAFETY_TEXT}
        self._spx_bg_latest_micro_at: datetime | None = None
        self._spx_bg_latest_micro_session: str = ""
        self._spx_bg_nday_skew_baseline: dict[str, Any] | None = None
        self._spx_bg_last_skew_saved_minute: str = ""
        self.offline_mode: bool = False

        self.micro = MicrostructureEngine(is_index=True)
        self.tracker = FlowEventTracker()
        self.latest_pulse: dict[str, Any] = {
            "state": "WARMING",
            "reason": "awaiting_live_frames",
            "safety": SAFETY_TEXT,
            "safety_code": OBSERVATION_SAFETY,
        }
        self.latest_micro_frame: dict[str, Any] = {"available": False, "status": "等待行情帧", "safety": SAFETY_TEXT}
        self._live_backup: dict[str, Any] | None = None
        self._manual_historical: bool = False
        self._last_saved_bar_time: int = 0
        self._notified_res_keys: set[str] = set()
        self._last_notified_res_time: int = 0
        self._last_t3_mark_at: datetime | None = None
        self._last_t3_urgent_at: datetime | None = None
        self._last_skew_saved_minute: str = ""
        self._nday_skew_baseline: dict[str, Any] | None = None
        self._last_spot_ts: datetime | None = None
        self._last_sibling_ts: datetime | None = None
        self._latest_micro_at: datetime | None = None
        self._latest_micro_session: str = ""
        self._dropped_late_ticks: int = 0
        self._dropped_tick_reasons: dict[str, int] = {}
        self._last_dropped_tick: dict[str, Any] | None = None
        self.entries_allowed_by_quota: bool = True
        self.startup_quota_error: str | None = None

    def _record_dropped_tick_locked(self, ticker: str, reason: str, delay_sec: float | None = None) -> None:
        self._dropped_late_ticks += 1
        self._dropped_tick_reasons[reason] = int(self._dropped_tick_reasons.get(reason, 0)) + 1
        self._last_dropped_tick = {
            "ticker": str(ticker or "").strip().upper(),
            "reason": reason,
            "delay_sec": round(float(delay_sec), 3) if delay_sec is not None else None,
        }

    def _spot_is_fresh_locked(self, now: datetime, max_age_sec: float = 15.0) -> bool:
        if self.spot is None or self._last_spot_ts is None:
            return False
        if self._last_spot_ts.astimezone(ET).date().isoformat() != self.session_date_et:
            return False
        age = (now - self._last_spot_ts).total_seconds()
        return 0 <= age <= max_age_sec

    @staticmethod
    def _merge_bars_1m(sql_bars: list[dict[str, Any]], live_bars: list[dict[str, Any]]) -> list[dict[str, Any]]:
        merged: dict[int, dict[str, Any]] = {}
        for b in sql_bars:
            t = int(b["time"])
            merged[t] = dict(b)
        for b in live_bars:
            t = int(b["time"])
            merged[t] = dict(b)
        return [merged[t] for t in sorted(merged)]

    @staticmethod
    def _merge_flow_bars_1m(rest_bars: list[dict[str, Any]], live_bars: list[dict[str, Any]]) -> list[dict[str, Any]]:
        merged: dict[int, dict[str, Any]] = {}
        for b in rest_bars:
            merged[int(b["time"])] = dict(b)
        for b in live_bars:
            t = int(b["time"])
            prev = merged.get(t)
            if prev is None:
                merged[t] = dict(b)
            else:
                merged[t] = {
                    "time": t,
                    "call_premium_usd": max(float(prev.get("call_premium_usd") or 0.0), float(b.get("call_premium_usd") or 0.0)),
                    "put_premium_usd": max(float(prev.get("put_premium_usd") or 0.0), float(b.get("put_premium_usd") or 0.0)),
                }
        return [merged[t] for t in sorted(merged)]

    @staticmethod
    def _new_live_slot(ticker: str, session_date_et: str) -> dict[str, Any]:
        tracker = FlowEventTracker()
        tracker.reset(session_date_et)
        return {
            "ticker": ticker,
            "session_date_et": session_date_et,
            "spot": None,
            "prev_spot": None,
            "last_spot_ts": None,
            "bars_1m": [],
            "last_saved_bar_time": 0,
            "flow_bars_1m": [],
            "cached_flow_orders": [],
            "recent_tape": deque(maxlen=80),
            "pending_trades": [],
            "generations": deque(maxlen=420),
            "flow_heads": {},
            "tracker": tracker,
            "latest_pulse": {
                "state": "WARMING",
                "reason": "awaiting_live_frames",
                "safety": SAFETY_TEXT,
                "safety_code": OBSERVATION_SAFETY,
            },
            "gex_live": {},
            "gex_etag": None,
            "cached_resonance_signals": [],
            "cached_micro_signals": [],
        }

    def _get_or_create_live_slot_locked(self, ticker: str, session_date_et: str) -> dict[str, Any]:
        tk = str(ticker or "SPX").strip().upper()
        slot = self._live_states.get(tk)
        if slot is None or slot.get("session_date_et") != session_date_et:
            slot = self._new_live_slot(tk, session_date_et)
            self._live_states[tk] = slot
        return slot

    def _save_active_to_live_slot_locked(self) -> None:
        if self.mode != "LIVE" or self._manual_historical or self.session_date_et != self._live_session_date:
            return
        tk = self.ticker
        slot = self._get_or_create_live_slot_locked(tk, self._live_session_date)
        slot["spot"] = self.spot
        slot["prev_spot"] = self.prev_spot
        slot["last_spot_ts"] = self._last_spot_ts
        slot["bars_1m"] = list(self.bars_1m)
        slot["last_saved_bar_time"] = self._last_saved_bar_time
        slot["flow_bars_1m"] = list(self.flow_bars_1m)
        slot["cached_flow_orders"] = list(self.cached_flow_orders)
        slot["recent_tape"] = deque(self.recent_tape, maxlen=80)
        slot["pending_trades"] = list(self.pending_trades)
        slot["generations"] = deque(self.generations, maxlen=420)
        slot["flow_heads"] = dict(self._flow_heads)
        slot["tracker"] = self.tracker
        slot["latest_pulse"] = dict(self.latest_pulse)
        slot["gex_live"] = dict(self.gex_live)
        slot["gex_etag"] = self.gex_etag
        slot["cached_resonance_signals"] = list(self._cached_resonance_signals)
        slot["cached_micro_signals"] = list(self._cached_micro_signals)
        if tk == "SPX":
            self._spx_bg_micro = self.micro
            self._spx_bg_latest_micro_frame = dict(self.latest_micro_frame)
            self._spx_bg_latest_micro_at = self._latest_micro_at
            self._spx_bg_latest_micro_session = self._latest_micro_session
            self._spx_bg_nday_skew_baseline = dict(self._nday_skew_baseline) if self._nday_skew_baseline is not None else None
            self._spx_bg_last_skew_saved_minute = self._last_skew_saved_minute

    def _restore_live_slot_to_active_locked(self, ticker: str, session_date_et: str) -> bool:
        tk = str(ticker or "SPX").strip().upper()
        slot = self._live_states.get(tk)
        if slot is None or slot.get("session_date_et") != session_date_et:
            if tk != "SPX":
                self._nday_skew_baseline = None
                self._last_skew_saved_minute = ""
            return False
        self.spot = slot["spot"]
        self.prev_spot = slot["prev_spot"]
        self._last_spot_ts = slot["last_spot_ts"]
        self.bars_1m = list(slot["bars_1m"])
        self._last_saved_bar_time = int(slot["last_saved_bar_time"] or 0)
        self.flow_bars_1m = list(slot["flow_bars_1m"])
        self.cached_flow_orders = list(slot["cached_flow_orders"])
        self.recent_tape = deque(slot["recent_tape"], maxlen=80)
        self.pending_trades = list(slot["pending_trades"])
        self.generations = deque(slot["generations"], maxlen=420)
        self._flow_heads = dict(slot["flow_heads"])
        self.tracker = slot["tracker"]
        self.latest_pulse = dict(slot["latest_pulse"])
        self.gex_live = dict(slot["gex_live"])
        self.gex_etag = slot["gex_etag"]
        self._cached_resonance_signals = list(slot["cached_resonance_signals"])
        self._cached_micro_signals = list(slot["cached_micro_signals"])
        if tk == "SPX":
            if self._spx_bg_micro is not None:
                self.micro = self._spx_bg_micro
            self.latest_micro_frame = dict(self._spx_bg_latest_micro_frame)
            self._latest_micro_at = self._spx_bg_latest_micro_at
            self._latest_micro_session = self._spx_bg_latest_micro_session
            self._nday_skew_baseline = dict(self._spx_bg_nday_skew_baseline) if self._spx_bg_nday_skew_baseline is not None else None
            self._last_skew_saved_minute = self._spx_bg_last_skew_saved_minute
        else:
            self._nday_skew_baseline = None
            self._last_skew_saved_minute = ""
        return True

    def _get_live_spx_context_locked(self) -> tuple[str, float | None, datetime | None, list[dict[str, Any]]]:
        """Return (session_date_et, spot, last_spot_ts, bars_1m) for live SPX regardless of UI view ticker."""
        if self.ticker == "SPX" and not self._manual_historical:
            return self.session_date_et, self.spot, self._last_spot_ts, list(self.bars_1m)
        slot = self._live_states.get("SPX")
        if slot is not None and slot.get("session_date_et") == self._live_session_date:
            return self._live_session_date, slot["spot"], slot["last_spot_ts"], list(slot["bars_1m"])
        return self._live_session_date, None, None, []

    PULSE_MIN_QUOTA_REMAINING = 3000

    def verify_startup_quota(self, client: NightwatchClient, *, min_remaining: int = PULSE_MIN_QUOTA_REMAINING) -> bool:
        """Verify Nightwatch discover() permissions and quota; disable new entries if unverified or low."""
        try:
            disc = client.discover()
            if not isinstance(disc, dict):
                raise NightwatchError("discover() returned invalid payload")
            data = disc.get("data") or {}
            quota = data.get("quota") or {}
            rem = quota.get("monthly_remaining")
            if isinstance(rem, bool) or not isinstance(rem, int):
                raise NightwatchError("discover() missing integer monthly_remaining")
            user = data.get("user") or {}
            scopes = user.get("access_scope")
            if not isinstance(scopes, list) or "data-api:read" not in scopes:
                raise NightwatchError("discover() missing data-api:read permission")
            with self._lock:
                self.quota_remaining = rem
                if rem < min_remaining:
                    self.entries_allowed_by_quota = False
                    self.startup_quota_error = f"monthly quota {rem} below minimum {min_remaining}"
                    return False
                self.entries_allowed_by_quota = True
                self.startup_quota_error = None
            return True
        except Exception as exc:
            msg = f"discover guard blocked new entries: {str(exc)[:140]}"
            with self._lock:
                self.entries_allowed_by_quota = False
                self.startup_quota_error = msg
                self.ws_status["last_error"] = msg
            print(json.dumps({"startup_quota_guard": "BLOCKED_ENTRIES", "reason": msg}, ensure_ascii=False), file=sys.stderr, flush=True)
            return False

    # ---------- Backfill & Context Switching ----------

    def _load_latest_archived_gex_live(self, session_date_et: str, ticker: str) -> dict[str, Any] | None:
        if ticker != "SPX":
            return None
        idx_path = self.forecast_root / "index.sqlite3"
        if not idx_path.exists():
            return None
        try:
            arch = ra.ResearchArchive(self.forecast_root, read_only=True)
            try:
                rows = arch.read_latest_records(
                    dataset="pulse_gex_live",
                    ticker="SPX",
                    session_date_et=session_date_et,
                    latest_only=False,
                )
            finally:
                arch.close()
        except Exception:
            return None
        best_data: dict[str, Any] | None = None
        best_ts: datetime | None = None
        for row in rows:
            if not isinstance(row, dict):
                continue
            payload = row.get("payload")
            if not isinstance(payload, dict):
                continue
            data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
            if not isinstance(data, dict) or not data.get("strikes"):
                continue
            raw_ts = data.get("snapshot_at") or data.get("generated_at") or row.get("event_at_utc")
            dt = _parse_ts(raw_ts)
            if best_data is None or (dt is not None and (best_ts is None or dt >= best_ts)):
                best_data = data
                best_ts = dt
        return best_data

    def _hydrate_saved_events(self, session_date_et: str, ticker: str) -> dict[str, int]:
        """Load persisted RESONANCE / PULSE / MICRO events for offline review and restart continuity."""
        saved_res = self.store.load_events(session_date_et, kind="RESONANCE", ticker=ticker)
        saved_pulse = self.store.load_events(session_date_et, kind="PULSE", ticker=ticker)
        saved_micro = self.store.load_events(session_date_et, kind="MICRO", ticker=ticker)

        dedup_res: dict[tuple[int, str], dict[str, Any]] = {}
        for r in saved_res:
            if isinstance(r.get("time"), (int, float)) and r.get("direction"):
                dedup_res[(int(r["time"]), str(r["direction"]))] = r
        sorted_res = [dedup_res[k] for k in sorted(dedup_res, key=lambda item: (item[0], item[1]))]

        with self._lock:
            self._cached_resonance_signals = sorted_res
            self._cached_micro_signals = saved_micro
            if saved_pulse and not self.tracker.markers:
                self.tracker.reset(session_date_et)
                self.tracker.markers = list(saved_pulse)
                self.tracker.logs = list(reversed(saved_pulse[-80:]))
                if saved_pulse:
                    self.latest_pulse = dict(saved_pulse[-1])
        return {
            "saved_resonance": len(sorted_res),
            "saved_pulse": len(saved_pulse),
            "saved_micro": len(saved_micro),
        }

    def hydrate_local_session(
        self,
        session_date_et: str | None = None,
        ticker: str | None = None,
    ) -> dict[str, Any]:
        """Zero-API offline hydration from local SQLite + read-only research archive (for --no-stream)."""
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        sess = session_date_et or self.session_date_et or _latest_trading_date_et()
        latest_sess = _latest_trading_date_et()
        now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        info: dict[str, Any] = {
            "ticker": tk,
            "session_date_et": sess,
            "bars_loaded": 0,
            "bars_1d_loaded": 0,
            "gex_loaded": False,
        }

        with self._lock:
            self.ticker = tk
            self.session_date_et = sess
            self.micro = MicrostructureEngine(is_index=(tk == "SPX"))

        start, end = bh.session_bounds(sess)
        cached = self.store.load_bars_1m(sess, ticker=tk)
        bars = bh.clean_minutes(cached, sess, now)
        if sess < latest_sess or now >= end + timedelta(minutes=20):
            try:
                _, bars = bh.repair(self.store.path.parent, tk, sess, cached, now)
            except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, AttributeError) as exc:
                info["history_error"] = type(exc).__name__

        expected = max(0, int((min(now, end) - start).total_seconds() // 60))
        health = {
            "policy": "LOCAL_OFFLINE_ONLY",
            "missing_at_load": expected - len(bars),
            "history_sources": sorted({b.get("source", "desk_cache") for b in bars}),
        }
        info.update(bars_loaded=len(bars), bar_health=health)

        bars_1d = [b for b in self.store.load_bars_1d(tk) if b["time"] < sess and bh.valid_bar(b)]
        prev = date.fromisoformat(sess) - timedelta(days=1)
        while not is_nyse_trading_day(prev):
            prev -= timedelta(days=1)
        prev_day = prev.isoformat()
        if not bars_1d or bars_1d[-1]["time"] != prev_day:
            previous = bh.clean_minutes(self.store.load_bars_1m(prev_day, ticker=tk), prev_day, now)
            derived = bh.daily(previous, prev_day)
            if derived:
                bars_1d.append(derived)
                self.store.save_bars_1d(tk, [derived])

        gex_data: dict[str, Any] | None = None
        cached_gex = self.store.load_hist_gex_1m(sess, ticker=tk)
        if cached_gex:
            gex_data = cached_gex[-1]
        else:
            gex_data = self._load_latest_archived_gex_live(sess, tk)

        with self._lock:
            self._bar_health = health
            self.bars_1m = bars
            self._last_saved_bar_time = bars[-1]["time"] if bars else 0
            if bars:
                self.spot = float(bars[-1]["close"])
            self.bars_1d = bars_1d
            self.prev_close = bars_1d[-1]["close"] if bars_1d and bars_1d[-1]["time"] == prev_day else None
            info["bars_1d_loaded"] = len(bars_1d)
            if isinstance(gex_data, dict) and gex_data:
                self.gex_live = gex_data
                if self.spot is None and isinstance(gex_data.get("spot_usd"), (int, float)) and gex_data["spot_usd"] > 0:
                    self.spot = float(gex_data["spot_usd"])
                info["gex_loaded"] = True

        hist_orders = self.store.load_hist_flow_orders(sess, ticker=tk)
        with self._lock:
            self.cached_flow_orders = hist_orders
        if hist_orders:
            try:
                replay_info = self._replay_cached_session(sess, ticker=tk)
                info["cached_pulse_markers"] = replay_info.get("markers_count", 0)
            except Exception:
                pass
        info.update(self._hydrate_saved_events(sess, tk))
        self._seed_resonance_cursor()
        return info

    def backfill_session(
        self,
        client: NightwatchClient,
        session_date_et: str | None = None,
        ticker: str | None = None,
    ) -> dict[str, Any]:
        """Startup/context low-quota backfill (discover + GEX + 1m/1D bars + flow bars)."""
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        sess = session_date_et or _latest_trading_date_et()
        latest_sess = _latest_trading_date_et()
        info: dict[str, Any] = {"ticker": tk, "session_date_et": sess, "bars_loaded": 0, "bars_1d_loaded": 0, "flow_bars_loaded": 0, "gex_loaded": False}

        with self._lock:
            if self.session_date_et != sess or self.ticker != tk:
                self._flow_heads.clear()
            self.ticker = tk
            self.session_date_et = sess
            if sess == latest_sess:
                self._live_session_date = sess
                if tk == "SPX" and self._spx_bg_micro is not None:
                    self.micro = self._spx_bg_micro
                else:
                    self.micro = MicrostructureEngine(is_index=(tk == "SPX"))
                    if tk == "SPX":
                        self._spx_bg_micro = self.micro
            else:
                self.micro = MicrostructureEngine(is_index=(tk == "SPX"))

        if sess == latest_sess and not self.verify_startup_quota(client):
            info["discover_error"] = self.startup_quota_error
            return info

        # 1) Dealer GEX live (ETag conditional) or cached 1m GEX close if historical
        try:
            if sess == latest_sess:
                gex_body, new_etag, rem = dealer_gex_live(
                    client._key,
                    ticker=tk,
                    etag=self.gex_etag,
                    coordinator=getattr(client, "_coordinator", None),
                )
                with self._lock:
                    self.gex_etag = new_etag
                    if rem is not None:
                        self.quota_remaining = rem
                    if isinstance(gex_body, dict) and isinstance(gex_body.get("data"), dict):
                        self.gex_live = gex_body["data"]
                        sp = self.gex_live.get("spot_usd")
                        if isinstance(sp, (int, float)) and sp > 0 and self.spot is None:
                            self.spot = float(sp)
                        info["gex_loaded"] = True
                if info.get("gex_loaded") and tk == "SPX" and self.tail_observer is not None:
                    now_gex = self.now_fn() if self.now_fn is not None else datetime.now(timezone.utc)
                    try:
                        self.tail_observer.ingest_gex_snapshot(
                            self.gex_live,
                            source="pulse_dealer_gex_live",
                            session_date_et=sess,
                            received_at=now_gex,
                        )
                    except Exception:
                        pass
            else:
                cached_gex = self.store.load_hist_gex_1m(sess, ticker=tk)
                if cached_gex:
                    with self._lock:
                        self.gex_live = cached_gex[-1]
                        info["gex_loaded"] = True
        except Exception as exc:
            info["gex_error"] = str(exc)

        # Live warmup is local only. Delayed SIP and reconstructed history stay out of live state.
        now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        cached = self.store.load_bars_1m(sess, ticker=tk)
        bars = bh.clean_minutes(cached, sess, now)
        if sess < latest_sess:
            try:
                _, bars = bh.repair(self.store.path.parent, tk, sess, cached, now)
            except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, AttributeError) as exc:
                info["history_error"] = type(exc).__name__
        start, end = bh.session_bounds(sess)
        expected = max(0, int((min(now, end) - start).total_seconds() // 60))
        health = {"policy": "LOCAL_WS_ONLY", "missing_at_load": expected - len(bars),
                  "history_sources": sorted({b.get("source", "desk_cache") for b in bars})}
        info.update(bars_loaded=len(bars), bar_health=health)
        # Only completed prior sessions. Never use today's daily candle or a later day's close.
        bars_1d = [b for b in self.store.load_bars_1d(tk) if b["time"] < sess and bh.valid_bar(b)]
        prev = date.fromisoformat(sess) - timedelta(days=1)
        while not is_nyse_trading_day(prev):
            prev -= timedelta(days=1)
        prev_day = prev.isoformat()
        if not bars_1d or bars_1d[-1]["time"] != prev_day:
            previous = bh.clean_minutes(self.store.load_bars_1m(prev_day, ticker=tk), prev_day, now)
            derived = bh.daily(previous, prev_day)
            if derived:
                bars_1d.append(derived)
                self.store.save_bars_1d(tk, [derived])
        with self._lock:
            if (self.session_date_et, self.ticker) != (sess, tk):
                return {"status": "CONTEXT_CHANGED"}
            if sess == latest_sess and self.bars_1m:
                live_only = [b for b in self.bars_1m if b.get("source") in (None, "desk_cache")]
                if live_only:
                    bars = self._merge_bars_1m(bars, live_only)
            elif sess == latest_sess:
                slot = self._live_states.get(tk)
                if slot is not None and slot.get("session_date_et") == sess and slot.get("bars_1m"):
                    live_only = [b for b in slot["bars_1m"] if b.get("source") in (None, "desk_cache")]
                    if live_only:
                        bars = self._merge_bars_1m(bars, live_only)
            self._bar_health = health
            self.bars_1m = bars
            if bars:
                self._last_saved_bar_time = max(self._last_saved_bar_time, bars[-1]["time"])
            if sess < latest_sess and bars:
                self.spot = bars[-1]["close"]
            elif sess == latest_sess and self.spot is None and bars:
                self.spot = bars[-1]["close"]
            self.bars_1d = bars_1d
            self.prev_close = bars_1d[-1]["close"] if bars_1d and bars_1d[-1]["time"] == prev_day else None
            info["bars_1d_loaded"] = len(bars_1d)
            info["bars_loaded"] = len(bars)

        # 4) Current price if viewing today's session
        if sess == latest_sess:
            try:
                if tk == "SPX":
                    pnow = client.index_price_now("SPX")
                else:
                    pnow = client.get(f"/v1/stocks/last-trade/{quote(tk)}")
                pdata = pnow.get("data") if isinstance(pnow, dict) else None
                if isinstance(pdata, dict):
                    px = (
                        pdata.get("index_points")
                        or pdata.get("price_usd")
                        or pdata.get("price")
                        or pdata.get("last_usd")
                    )
                    if isinstance(px, (int, float)) and px > 0:
                        with self._lock:
                            self.spot = float(px)
            except Exception:
                pass

        # 5) Flow 1m bars
        if sess == latest_sess:
            try:
                fb = flow_ticker_bars(client, ticker=tk, session_date=sess)
                rows = fb.get("data") if isinstance(fb, dict) else None
                if isinstance(rows, dict):
                    rows = rows.get("bars") or rows.get("rows")
                if isinstance(rows, list):
                    cleaned_fb: list[dict[str, Any]] = []
                    for r in rows:
                        dt = _parse_ts(r.get("bucket_start_at") or r.get("time"))
                        if dt is None:
                            continue
                        cleaned_fb.append({
                            "time": int(dt.timestamp()),
                            "call_premium_usd": float(r.get("call_premium_usd") or 0.0),
                            "put_premium_usd": float(r.get("put_premium_usd") or 0.0),
                        })
                    cleaned_fb.sort(key=lambda x: x["time"])
                    with self._lock:
                        self.flow_bars_1m = self._merge_flow_bars_1m(cleaned_fb, self.flow_bars_1m)
                        info["flow_bars_loaded"] = len(self.flow_bars_1m)
            except Exception as exc:
                info["flow_bars_error"] = str(exc)

        # 5b) Pre-seed local SQLite 1m bars for other watchlist tickers (0 API calls)
        if tk == "SPX" and sess == latest_sess:
            for other_tk in self.watchlist:
                if other_tk == "SPX":
                    continue
                try:
                    other_cached = self.store.load_bars_1m(sess, ticker=other_tk)
                    other_bars = bh.clean_minutes(other_cached, sess, now)
                except Exception:
                    other_bars = []
                with self._lock:
                    other_slot = self._get_or_create_live_slot_locked(other_tk, sess)
                    if other_bars:
                        other_slot["bars_1m"] = self._merge_bars_1m(other_bars, other_slot["bars_1m"])
                        other_slot["last_saved_bar_time"] = max(int(other_slot["last_saved_bar_time"] or 0), int(other_bars[-1]["time"]))
                        if other_slot["spot"] is None:
                            other_slot["spot"] = float(other_slot["bars_1m"][-1]["close"])
                    if other_tk == "QQQ" and other_bars and not self.sibling_bars_1m:
                        self.sibling_bars_1m = list(other_bars[-390:])
                        self._saved_sibling_minute = max(self._saved_sibling_minute, int(other_bars[-1]["time"]))

        # 6) Auto-replay cached historical Pulse markers if saved in SQLite (0 API calls)
        hist_orders = self.store.load_hist_flow_orders(sess, ticker=tk)
        if hist_orders:
            with self._lock:
                self.cached_flow_orders = hist_orders
            try:
                replay_info = self._replay_cached_session(sess, ticker=tk)
                info["cached_pulse_markers"] = replay_info.get("markers_count", 0)
            except Exception:
                pass
        elif sess < latest_sess:
            with self._lock:
                self.cached_flow_orders = []

        info.update(self._hydrate_saved_events(sess, tk))
        self._seed_resonance_cursor()
        return info

    def _seed_resonance_cursor(self) -> None:
        """Mark already-existing resonance bars as seen so restart/backfill never spams Discord."""
        with self._lock:
            if self.mode != "LIVE" or not self.bars_1m:
                return
            tk = self.ticker
            sess = self.session_date_et
            bars_1m = list(self.bars_1m)
            flow_1m = list(self.flow_bars_1m)
            orders_for_res = list(self.cached_flow_orders)
            if not orders_for_res and self.generations:
                orders_for_res = [tr for g in self.generations for tr in (g.get("trades") or [])]
            vwap = compute_vwap_bands(bars_1m, flow_1m, is_index=(tk == "SPX"))
            signals = compute_resonance_signals(
                bars_1m,
                flow_orders=orders_for_res,
                flow_bars_1m=flow_1m,
                pulse_markers=list(self.tracker.markers),
                vwap_series=vwap.get("series"),
                gex_live=self.gex_live,
                micro_signals=None,
                sibling_bars_1m=(self._fresh_sibling_locked(datetime.now(timezone.utc)) if tk == "SPX" else None),
            )
            for r in signals:
                self._notified_res_keys.add(f"{tk}:{sess}:{r['time']}:{r['direction']}")
                if int(r["time"]) > self._last_notified_res_time:
                    self._last_notified_res_time = int(r["time"])
            for r in self._cached_resonance_signals:
                self._notified_res_keys.add(f"{tk}:{sess}:{r['time']}:{r['direction']}")
                if int(r["time"]) > self._last_notified_res_time:
                    self._last_notified_res_time = int(r["time"])

    def switch_context(
        self,
        client: NightwatchClient | None,
        ticker: str,
        session_date_et: str | None = None,
    ) -> dict[str, Any]:
        """Switch active symbol and/or session date dynamically without interrupting live SPX pipelines."""
        tk = str(ticker or "SPX").strip().upper()
        if not re.fullmatch(r"[A-Z]{1,6}", tk):
            raise ValueError("ticker must be 1-6 uppercase letters")
        sess = str(session_date_et or self.session_date_et or _latest_trading_date_et()).strip()
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", sess):
            raise ValueError("session_date_et must be YYYY-MM-DD")
        latest_sess = _latest_trading_date_et()
        ws_pinned = bool(self.ws_manager is not None and getattr(self.ws_manager, "keep_spx_pinned", False))
        day_rollover = False

        with self._lock:
            if self.t3_book is not None:
                open_pos = self.t3_book.open_position()
                if open_pos is not None and (
                    tk != str(open_pos["ticker"]).strip().upper()
                    or sess != str(open_pos["session_date_et"]).strip()
                ):
                    raise ValueError("cannot switch ticker or session_date_et while an open T3 shadow position exists")
            # Preserve current live ticker's accumulated bars/flow/state before switching view.
            self._save_active_to_live_slot_locked()
            day_rollover = (sess == latest_sess and sess != self._live_session_date)
            if day_rollover:
                self._live_session_date = sess
                self._live_states.clear()
                self._spx_bg_micro = None
                self._spx_bg_latest_micro_frame = {"available": False, "status": "等待行情帧", "safety": SAFETY_TEXT}
                self._spx_bg_latest_micro_at = None
                self._spx_bg_latest_micro_session = ""
                self._spx_bg_nday_skew_baseline = None
                self._spx_bg_last_skew_saved_minute = ""
                self.quotes_by_symbol.clear()
                self.sibling_bars_1m = []
                self._saved_sibling_minute = 0
                self._last_sibling_ts = None
            elif sess != self._live_session_date and not ws_pinned:
                pass
            self.mode = "LIVE"
            self.ticker = tk
            self.session_date_et = sess
            self._manual_historical = (sess != latest_sess)
            self.spot = None
            self.prev_spot = None
            self._last_spot_ts = None
            self._latest_micro_at = None
            self._latest_micro_session = ""
            self.prev_close = None
            self.bars_1m = []
            self._bar_health = {}
            self._tick_latency_ms = {}
            self._last_skew_saved_minute = ""
            self._nday_skew_baseline = None
            self.flow_bars_1m = []
            self.gex_live = {}
            self.gex_etag = None
            self.pending_trades.clear()
            self._flow_heads.clear()
            self.recent_tape.clear()
            self.generations.clear()
            self.cached_flow_orders = []
            self._cached_resonance_signals = []
            self._cached_micro_signals = []
            self._last_saved_bar_time = 0
            if not ws_pinned and sess != self._live_session_date:
                self.quotes_by_symbol.clear()
            if not ws_pinned and tk != "SPX":
                self._notified_res_keys.clear()
                self._last_notified_res_time = 0
            self.micro = MicrostructureEngine(is_index=(tk == "SPX"))
            self.tracker = FlowEventTracker()
            self.tracker.reset(sess)
            self.latest_pulse = {
                "state": "WARMING",
                "reason": "awaiting_live_frames",
                "safety": SAFETY_TEXT,
                "safety_code": OBSERVATION_SAFETY,
            }
            self.latest_micro_frame = {"available": False, "status": "等待行情帧", "safety": SAFETY_TEXT}
            if sess == self._live_session_date:
                self._restore_live_slot_to_active_locked(tk, sess)
            elif tk != "SPX":
                self._nday_skew_baseline = None
                self._last_skew_saved_minute = ""

        if self.radar is not None and day_rollover:
            self.radar.reset()
        if self.offline_mode or client is None:
            self.hydrate_local_session(session_date_et=sess, ticker=tk)
        else:
            self.backfill_session(client, session_date_et=sess, ticker=tk)
        if self.tail_observer is not None and (day_rollover or not ws_pinned):
            try:
                eff_mode = "HISTORICAL" if self._manual_historical else self.mode
                self.tail_observer.on_context_change(mode=eff_mode, ticker=tk, session_date_et=sess)
            except Exception:
                pass
        if self.ws_manager is not None and sess == latest_sess:
            self.ws_manager.switch_ticker(tk, sess, self.spot or (7400.0 if tk == "SPX" else 100.0))

        state = self.get_state()
        self._broadcast("state_full", state)
        return state

    def get_heatmap(
        self,
        client: NightwatchClient | None,
        *,
        ticker: str | None = None,
        metric: str = "gex",
        force: bool = False,
    ) -> dict[str, Any]:
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        m = metric if metric in ("gex", "vex") else "gex"
        now_m = time.monotonic()
        now_dt = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        sess = self.session_date_et or _latest_trading_date_et(now_dt)
        now_et = now_dt.astimezone(ET)
        is_today = (
            sess == _latest_trading_date_et(now_dt)
            and sess == now_et.date().isoformat()
            and is_nyse_trading_day(now_et.date())
            and (now_et.hour, now_et.minute) >= (9, 30)
        )
        historical_view = (not is_today) or bool(self._manual_historical)
        cache_key = (tk, m, sess)
        if not force:
            cached = self._heatmap_cache.get(cache_key)
            if cached and (now_m - cached[0]) < 60.0:
                return cached[1]

        state_dir = self.store.path.parent
        shared_db = state_dir / "shared_heatmap_cache.sqlite3"
        mm_db = state_dir / "market_monitor.sqlite3"
        gex_db = state_dir / "gex_buyer_snapshots.sqlite3"
        spot_ref = self.spot if tk == self.ticker else None

        def _missing_historical_grid() -> dict[str, Any]:
            return {
                "available": False,
                "source": "historical_missing",
                "ticker": tk,
                "metric": m,
                "session_date_et": sess,
                "expirations": [],
                "rows": [],
                "error": f"{sess} 无本地 {m.upper()} 历史缓存（历史模式禁止拉取实盘）",
                "safety": SAFETY_TEXT,
                "safety_code": OBSERVATION_SAFETY,
            }

        def _finish_grid(
            data: dict[str, Any] | None,
            *,
            source_tag: str,
            bucket_at: str | None = None,
            cache_origin: str | None = None,
        ) -> dict[str, Any]:
            grid = format_heatmap_grid(data, spot_ref)
            grid["source"] = source_tag
            grid["session_date_et"] = sess
            if bucket_at:
                grid["bucket_at"] = bucket_at
            if cache_origin:
                grid["cache_origin"] = cache_origin
            grid["safety"] = SAFETY_TEXT
            grid["safety_code"] = OBSERVATION_SAFETY
            self._heatmap_cache[cache_key] = (now_m, grid)
            return grid

        if m == "gex":
            if not force or historical_view:
                found = shc.read_latest_completed_snapshot(
                    tk,
                    sess,
                    now_dt,
                    max_age_sec=360.0 if not historical_view else None,
                    shared_db=shared_db,
                    gex_db=gex_db,
                    mm_db=mm_db,
                )
                if found is not None:
                    snap_payload, bucket_iso, origin = found
                    hm_data = shc.snapshot_payload_to_heatmap_data(snap_payload)
                    if hm_data:
                        return _finish_grid(
                            hm_data,
                            source_tag="local_cache",
                            bucket_at=bucket_iso,
                            cache_origin=origin,
                        )
                if historical_view:
                    live_cached = shc.read_live_matrix(tk, "gex", sess, now_dt, max_age_sec=None, db_path=shared_db)
                    if live_cached is not None:
                        return _finish_grid(live_cached, source_tag="local_live_cache", cache_origin="shared_live_matrix")

            if historical_view or client is None:
                return _missing_historical_grid()

            # On cache miss or explicit force refresh: prefer 1-unit /snapshot + write-through to shared DB
            if hasattr(client, "heatmap_snapshot_for"):
                try:
                    snap_raw = client.heatmap_snapshot_for(tk)
                except (NightwatchError, KeyError, TypeError, ValueError, AttributeError):
                    snap_raw = None
                if isinstance(client.monthly_remaining, int):
                    with self._lock:
                        self.quota_remaining = client.monthly_remaining
                if isinstance(snap_raw, dict) and isinstance(snap_raw.get("data"), dict):
                    cells = snap_raw["data"].get("cells")
                    if isinstance(cells, list) and cells:
                        shc.put_completed_snapshot(tk, snap_raw, now_dt, source="pulse_ui", db_path=shared_db)
                        hm_data = shc.snapshot_payload_to_heatmap_data(snap_raw)
                        if hm_data:
                            b_iso = snap_raw["data"].get("bucket_at") or snap_raw["data"].get("generated_at")
                            return _finish_grid(hm_data, source_tag="rest_snapshot_cached", bucket_at=b_iso)

            if not force:
                # Post-close or stale-snapshot fallback before paying 10-unit /live
                found_any = shc.read_latest_completed_snapshot(
                    tk,
                    sess,
                    now_dt,
                    max_age_sec=None,
                    shared_db=shared_db,
                    gex_db=gex_db,
                    mm_db=mm_db,
                )
                if found_any is not None:
                    snap_payload, bucket_iso, origin = found_any
                    hm_data = shc.snapshot_payload_to_heatmap_data(snap_payload)
                    if hm_data:
                        return _finish_grid(
                            hm_data,
                            source_tag="local_cache",
                            bucket_at=bucket_iso,
                            cache_origin=origin,
                        )
                live_cached = shc.read_live_matrix(tk, "gex", sess, now_dt, max_age_sec=300.0, db_path=shared_db)
                if live_cached is not None:
                    return _finish_grid(live_cached, source_tag="local_live_cache", cache_origin="shared_live_matrix")

            raw = client.heatmap_live(tk, "gex")
            data = raw.get("data") if isinstance(raw, dict) else None
            if isinstance(client.monthly_remaining, int):
                with self._lock:
                    self.quota_remaining = client.monthly_remaining
            if isinstance(data, dict):
                shc.put_live_matrix(tk, "gex", sess, data, now_dt, db_path=shared_db)
            return _finish_grid(data, source_tag="rest_live_cached")

        # metric == "vex": check local live_matrices before 10-unit /live
        if not force or historical_view:
            live_cached = shc.read_live_matrix(
                tk,
                "vex",
                sess,
                now_dt,
                max_age_sec=(None if historical_view else 300.0),
                db_path=shared_db,
            )
            if live_cached is not None:
                return _finish_grid(live_cached, source_tag="local_live_cache", cache_origin="shared_live_matrix")

        if historical_view or client is None:
            return _missing_historical_grid()

        raw = client.heatmap_live(tk, "vex")
        data = raw.get("data") if isinstance(raw, dict) else None
        if isinstance(client.monthly_remaining, int):
            with self._lock:
                self.quota_remaining = client.monthly_remaining
        if isinstance(data, dict):
            shc.put_live_matrix(tk, "vex", sess, data, now_dt, db_path=shared_db)
        return _finish_grid(data, source_tag="rest_live_cached")

    def get_volatility(
        self,
        client: NightwatchClient,
        *,
        ticker: str | None = None,
        session_date_et: str | None = None,
    ) -> dict[str, Any]:
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        sess = session_date_et or self.session_date_et or _latest_trading_date_et()
        now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        local_now = now.astimezone(ET)
        post = (local_now.hour, local_now.minute) >= nyse_close_hm(local_now.date())
        cached = self.store.load_vol_cache(tk, sess)
        if _has_vol_payload(cached):
            stamp = _parse_ts(cached.get("received_at_utc"))
            if (stamp and stamp <= now and stamp.astimezone(ET).date() == local_now.date()
                    and bool(cached.get("postmarket")) == post):
                return cached
        bundle = volatility_bundle(client, tk, low_freq_cache=self.low_freq_cache,
                                   as_of_utc=now, session_date_et=sess)
        if isinstance(getattr(client, "monthly_remaining", None), int):
            with self._lock:
                self.quota_remaining = client.monthly_remaining
        received = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        local = received.astimezone(ET)
        bundle["received_at_utc"] = received.astimezone(timezone.utc).isoformat()
        bundle["postmarket"] = (local.hour, local.minute) >= nyse_close_hm(local.date())
        if (self.low_freq_cache and local.date().isoformat() == sess and bundle.get("iv_rank") is not None
                and "iv_rank" not in bundle["low_freq_cache_hits"]):
            phase = None
            if (local.hour, local.minute) < (9, 30):
                phase = "PREMARKET"
            elif (local.hour, local.minute) >= nyse_close_hm(local.date()):
                phase = "POSTMARKET"
            if phase:
                try:
                    self.low_freq_cache.put_entry(ticker=tk, field_group="iv_rank", effective_date_et=sess,
                                                  release_phase=phase, first_visible_at_utc=received,
                                                  payload=bundle["iv_rank"])
                except (sqlite3.Error, OSError):
                    bundle["notices"].append("IV rank cache write unavailable")
        bundle["safety"] = SAFETY_TEXT
        bundle["safety_code"] = OBSERVATION_SAFETY
        if _has_vol_payload(bundle):
            self.store.save_vol_cache(tk, sess, bundle)
        return bundle

    def warm_volatility_once(
        self,
        client: NightwatchClient | None,
        *,
        ticker: str | None = None,
        session_date_et: str | None = None,
        min_remaining: int = PULSE_MIN_QUOTA_REMAINING,
        retry_cooldown_sec: float = 300.0,
    ) -> bool:
        """Warm local `vol_cache` once per ET session/phase in LIVE mode with quota and retry guards."""
        if client is None or self.offline_mode or self.mode != "LIVE" or self._manual_historical:
            return False
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        sess = session_date_et or self.session_date_et or _latest_trading_date_et()
        rem = getattr(client, "monthly_remaining", None)
        if not isinstance(rem, int):
            with self._lock:
                rem = self.quota_remaining
        if isinstance(rem, int) and rem < min_remaining:
            return False
        now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        local_now = now.astimezone(ET)
        post = (local_now.hour, local_now.minute) >= nyse_close_hm(local_now.date())
        cached = self.store.load_vol_cache(tk, sess)
        if _has_vol_payload(cached):
            stamp = _parse_ts(cached.get("received_at_utc"))
            if (stamp and stamp <= now and stamp.astimezone(ET).date() == local_now.date()
                    and bool(cached.get("postmarket")) == post):
                return False
        attempt_key = (tk, sess, post)
        now_ts = now.timestamp()
        with self._lock:
            last_ts = self._vol_warm_last_attempt.get(attempt_key)
            if last_ts is not None and (now_ts - last_ts) < retry_cooldown_sec:
                return False
            self._vol_warm_last_attempt[attempt_key] = now_ts
            if len(self._vol_warm_last_attempt) > 32:
                oldest_key = min(self._vol_warm_last_attempt, key=lambda k: self._vol_warm_last_attempt[k])
                self._vol_warm_last_attempt.pop(oldest_key, None)
        bundle = self.get_volatility(client, ticker=tk, session_date_et=sess)
        return _has_vol_payload(bundle)

    # ---------- Historical Real 0DTE Ignition Reconstruction ----------

    def _replay_cached_session(
        self,
        sess: str,
        *,
        ticker: str | None = None,
        stop_at_last_order: bool = False,
    ) -> dict[str, Any]:
        """Causally replay cached 1m bars + 1m GEX + flow orders into `self.tracker`."""
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        with self._lock:
            bars = list(self.bars_1m)
            gex_rows = self.store.load_hist_gex_1m(sess, ticker=tk)
            flow_rows = self.store.load_hist_flow_orders(sess, ticker=tk)

        if not bars or not flow_rows:
            return {
                "ticker": tk,
                "session_date_et": sess,
                "gex_minutes": len(gex_rows),
                "orders_loaded": len(flow_rows),
                "markers_count": 0,
                "markers": [],
                "span_et": None,
            }

        # Index GEX frames by timestamp ascending
        gex_timeline: list[tuple[float, dict[str, Any]]] = []
        for gr in gex_rows:
            dt = _parse_ts(gr.get("minute_at"))
            if dt is not None:
                gex_timeline.append((dt.timestamp(), gr))
        gex_timeline.sort(key=lambda x: x[0])

        # Normalize real flow orders ascending by occurred_at
        norm_orders: list[tuple[float, dict[str, Any]]] = []
        want_tickers = ("SPX", "SPXW") if tk == "SPX" else (tk,)
        for row in flow_rows:
            if row.get("kind") not in (None, "order"):
                continue
            sym = str(row.get("contract_symbol") or row.get("option_symbol") or "").strip().upper().split(":")[-1]
            if not sym:
                continue
            try:
                occ_tk, exp, right, strike = parse_occ_symbol(sym)
            except ValueError:
                continue
            if occ_tk not in want_tickers:
                continue
            if tk == "SPX" and exp != sess:
                continue
            dt = _parse_ts(row.get("occurred_at") or row.get("timestamp"))
            if dt is None:
                continue
            prem = float(row.get("premium_usd") or 0.0)
            cts = float(row.get("contracts") or row.get("size") or 0.0)
            if prem <= 0 or cts <= 0:
                continue
            norm_orders.append((
                dt.timestamp(),
                {
                    "ts_utc": dt.isoformat(),
                    "et_time": dt.astimezone(ET).strftime("%H:%M:%S"),
                    "contract_symbol": sym,
                    "expiration": exp,
                    "right": right,
                    "strike": strike,
                    "side": str(row.get("side") or "").strip().upper(),
                    "premium_usd": prem,
                    "contracts": cts,
                    "has_sweep": bool(row.get("has_sweep")),
                    "near_wall": False,
                    "is_0dte": exp == sess,
                },
            ))
        norm_orders.sort(key=lambda x: x[0])

        max_order_ts = (
            norm_orders[-1][0]
            if norm_orders and (stop_at_last_order or norm_orders[-1][0] < int(bars[-1]["time"]) - 300)
            else None
        )

        # Causal 15-second stepping across session bars
        generations: deque[dict[str, Any]] = deque(maxlen=160)
        tracker = FlowEventTracker()
        tracker.reset(sess)

        gex_idx = 0
        cur_gex: dict[str, Any] = {}
        order_idx = 0
        latest_pulse: dict[str, Any] = {
            "state": "WARMING",
            "reason": "insufficient_frames",
            "safety": SAFETY_TEXT,
            "safety_code": OBSERVATION_SAFETY,
        }
        first_et: str | None = None
        last_et: str | None = None

        prev_close: float | None = None
        for bar in bars:
            b_time = int(bar["time"])
            b_open = float(bar["open"])
            b_close = float(bar["close"])
            if max_order_ts is not None and b_time > max_order_ts + 15.0:
                break
            for sub in (0, 15, 30, 45):
                t_sec = float(b_time + sub)
                if max_order_ts is not None and t_sec > max_order_ts:
                    break
                # Strict causal spot: bar open for 0..45s (or prev close at 0s if available)
                spot = b_open if sub > 0 else (prev_close if prev_close is not None else b_open)
                t_utc = datetime.fromtimestamp(t_sec, tz=timezone.utc)
                et_s = t_utc.astimezone(ET).strftime("%H:%M:%S")
                if first_et is None:
                    first_et = et_s
                last_et = et_s

                while gex_idx < len(gex_timeline) and gex_timeline[gex_idx][0] <= t_sec:
                    cur_gex = gex_timeline[gex_idx][1]
                    gex_idx += 1

                summary = cur_gex.get("summary") or {}
                strikes = cur_gex.get("strikes") or []
                top3 = [float(s["strike_usd"]) for s in strikes[:3] if s.get("strike_usd") is not None]
                net_gex = float(summary.get("total_gex_usd") or 0.0)

                step_trades: list[dict[str, Any]] = []
                wall_tol = 5.0 if tk == "SPX" else max(0.5, spot * 0.004)
                while order_idx < len(norm_orders) and norm_orders[order_idx][0] <= t_sec:
                    tr = dict(norm_orders[order_idx][1])
                    tr["near_wall"] = any(abs(tk_node - tr["strike"]) <= wall_tol for tk_node in top3)
                    step_trades.append(tr)
                    order_idx += 1

                generations.append({
                    "ts_utc": t_utc.isoformat(),
                    "ts_sec": t_sec,
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": step_trades,
                })
                gen_list = list(generations)
                anchor_idx = max(0, len(gen_list) - 60)  # sliding 15m causal anchor
                analytics = {
                    "ticker": tk,
                    "full_tape_active": True,
                    "net_gex": net_gex,
                    "short_gamma": net_gex < 0.0,
                    "top3_nodes": top3,
                    "anchor_spot": gen_list[anchor_idx]["spot"],
                }
                pulse = calculate_flow_pulse(gen_list, analytics, micro_state=None)
                latest_pulse = pulse
                tracker.record(pulse)
            prev_close = b_close

        with self._lock:
            self.mode = "LIVE"
            self.ticker = tk
            self.session_date_et = sess
            self._manual_historical = (sess != _latest_trading_date_et())
            self.tracker = tracker
            self.latest_pulse = latest_pulse
            self.generations = generations
            self.cached_flow_orders = list(flow_rows)
            for _, tr in norm_orders[-40:]:
                self.recent_tape.appendleft(tr)
            if cur_gex:
                self.gex_live = cur_gex

        for ev in tracker.markers:
            self.store.save_event(f"{tk}-{ev['event_id']}", sess, "PULSE", ev["ts_ms"], ev)

        self._broadcast("state_full", self.get_state())
        return {
            "ticker": tk,
            "session_date_et": sess,
            "gex_minutes": len(gex_timeline),
            "orders_loaded": len(norm_orders),
            "markers_count": len(tracker.markers),
            "markers": list(tracker.markers),
            "span_et": f"{first_et} - {last_et}" if first_et and last_et else None,
        }

    def reconstruct_real_session_pulse(
        self,
        client: NightwatchClient,
        session_date_et: str | None = None,
        *,
        ticker: str | None = None,
        min_premium_usd: int | None = None,
        max_flow_pages: int = 80,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """Fetch & SQLite-cache historical 1m GEX + flow orders, then causally reconstruct Pulse."""
        tk = str(ticker or self.ticker or "SPX").strip().upper()
        sess = session_date_et or self.session_date_et or _latest_trading_date_et()
        if min_premium_usd is None:
            min_prem = 50_000 if tk == "SPX" else (25_000 if tk in ("SPY", "QQQ", "IWM", "NVDA", "TSLA") else 15_000)
        else:
            min_prem = int(min_premium_usd)

        if not self.bars_1m or self.session_date_et != sess or self.ticker != tk:
            info = self.backfill_session(client, sess, ticker=tk)
            if info.get("discover_error"):
                return {"status": "BLOCKED", "discover_error": info["discover_error"]}

        pages_fetched = 0

        # 1) Historical 1m GEX (tolerate tickers without 1m GEX archive)
        gex_rows = [] if force_refresh else self.store.load_hist_gex_1m(sess, ticker=tk)
        flow_rows = [] if force_refresh else self.store.load_hist_flow_orders(sess, ticker=tk)
        if (not gex_rows or not flow_rows) and sess != _latest_trading_date_et():
            if not self.verify_startup_quota(client):
                return {"status": "BLOCKED", "discover_error": self.startup_quota_error}
        if not gex_rows:
            cursor: str | None = None
            fetched_gex: list[dict[str, Any]] = []
            try:
                for _ in range(12):
                    suffix = f"?session_date={sess}" + (f"&cursor={cursor}" if cursor else "")
                    resp = client.get(f"/v1/derived/dealer-gex/{quote(tk)}/history-1m{suffix}")
                    pages_fetched += 1
                    if isinstance(client.monthly_remaining, int):
                        with self._lock:
                            self.quota_remaining = client.monthly_remaining
                    batch = resp.get("data") if isinstance(resp, dict) else None
                    if isinstance(batch, list):
                        fetched_gex.extend(x for x in batch if isinstance(x, dict))
                    meta = resp.get("_meta") if isinstance(resp, dict) else None
                    cursor = (meta or {}).get("next_cursor") if isinstance(meta, dict) else None
                    if not cursor or not batch:
                        break
            except Exception:
                pass
            if fetched_gex:
                self.store.save_hist_gex_1m(sess, fetched_gex, ticker=tk)

        # 2) Historical single-leg flow orders
        hit_page_limit = False
        if not flow_rows:
            cursor_f: str | None = None
            fetched_flow: list[dict[str, Any]] = []
            for pg in range(max_flow_pages):
                params: dict[str, Any] = {
                    "session_date": sess,
                    "tickers": "SPXW" if tk == "SPX" else tk,
                    "kind": "order",
                    "min_premium_usd": min_prem,
                    "sort_by": "occurredAt",
                    "direction": "asc",
                    "limit": 25,
                }
                if tk == "SPX":
                    params["expirations"] = sess
                if cursor_f:
                    params["cursor"] = cursor_f
                resp = client.flow_trades(params)
                pages_fetched += 1
                if isinstance(client.monthly_remaining, int):
                    with self._lock:
                        self.quota_remaining = client.monthly_remaining
                batch = resp.get("data") if isinstance(resp, dict) else None
                if isinstance(batch, list):
                    fetched_flow.extend(x for x in batch if isinstance(x, dict))
                meta = resp.get("_meta") if isinstance(resp, dict) else None
                cursor_f = (meta or {}).get("next_cursor") if isinstance(meta, dict) else None
                if not cursor_f or not batch:
                    break
                if pg + 1 >= max_flow_pages:
                    hit_page_limit = True
            if fetched_flow:
                self.store.save_hist_flow_orders(sess, fetched_flow, ticker=tk)

        summary = self._replay_cached_session(sess, ticker=tk, stop_at_last_order=hit_page_limit)
        summary["pages_fetched"] = pages_fetched
        summary["min_premium_usd"] = min_prem
        summary["hit_page_limit"] = hit_page_limit
        summary["quota_remaining"] = self.quota_remaining
        return summary

    def _poll_single_gex(self, api_key: str, tk: str, sess: str, etag: str | None) -> tuple[dict[str, Any] | None, str | None, int | None]:
        body, new_etag, rem = dealer_gex_live(
            api_key,
            ticker=tk,
            etag=etag,
            coordinator=getattr(self.client, "_coordinator", None),
        )
        if rem is not None:
            with self._lock:
                self.quota_remaining = rem
                if rem < self.PULSE_MIN_QUOTA_REMAINING:
                    self.entries_allowed_by_quota = False
                    self.startup_quota_error = f"monthly quota {rem} below minimum {self.PULSE_MIN_QUOTA_REMAINING}"
        return body, new_etag, rem

    def poll_gex_once(self, api_key: str) -> bool:
        """ETag-conditional poll; consumes 0 quota on 304. Keeps live SPX GEX updated regardless of UI ticker."""
        latest_sess = _latest_trading_date_et()
        live_sess = self._live_session_date if self._manual_historical else self.session_date_et
        if live_sess != latest_sess:
            return False
        updated_any = False

        # 1) Always poll SPX so Forecast V2, Tail Observer, and SPX background engines never pause.
        try:
            with self._lock:
                spx_active = (self.ticker == "SPX" and not self._manual_historical)
                if spx_active:
                    spx_etag = self.gex_etag
                else:
                    spx_etag = self._get_or_create_live_slot_locked("SPX", live_sess).get("gex_etag")
            body, new_etag, _ = self._poll_single_gex(api_key, "SPX", live_sess, spx_etag)
            with self._lock:
                spx_active = (self.ticker == "SPX" and not self._manual_historical)
                if spx_active:
                    self.gex_etag = new_etag
                else:
                    self._get_or_create_live_slot_locked("SPX", live_sess)["gex_etag"] = new_etag
                if isinstance(body, dict) and isinstance(body.get("data"), dict):
                    spx_gex = body["data"]
                    if spx_active:
                        self.gex_live = spx_gex
                    else:
                        self._get_or_create_live_slot_locked("SPX", live_sess)["gex_live"] = spx_gex
                    if self.archive_tap is not None:
                        now_dt = self.now_fn() if self.now_fn is not None else datetime.now(timezone.utc)
                        ev_ts = str(
                            spx_gex.get("generated_at")
                            or spx_gex.get("as_of")
                            or now_dt.astimezone(timezone.utc).isoformat()
                        )
                        self.archive_tap.tap_record(
                            record_key=f"pulse_gex_live:SPX:{ev_ts}",
                            dataset="pulse_gex_live",
                            session_date_et=live_sess,
                            ticker="SPX",
                            event_at_utc=ev_ts,
                            received_at_utc=now_dt.astimezone(timezone.utc).isoformat(),
                            payload=body,
                            metadata={"source": "spx_pulse_desk.poll_gex_once"},
                        )
                    if self.mode == "LIVE":
                        now_gex = self.now_fn() if self.now_fn is not None else datetime.now(timezone.utc)
                        self._forecast_gex_ring.append((now_gex, now_gex, dict(body)))
                        self._maybe_capture_afternoon_forecast_v2(now_gex)
                        if self.tail_observer is not None:
                            try:
                                self.tail_observer.ingest_gex_snapshot(
                                    spx_gex,
                                    source="pulse_dealer_gex_live",
                                    session_date_et=live_sess,
                                    received_at=now_gex,
                                )
                            except Exception:
                                pass
                        if spx_active:
                            self._broadcast("state_patch", {
                                "gex_live": self.gex_live,
                                "gex_diag": compute_gex_diagnostics(self.gex_live, self.spot),
                                "quota_remaining": self.quota_remaining,
                            })
                    updated_any = True
        except Exception as exc:
            with self._lock:
                self.ws_status["last_error"] = f"GEX poll: {str(exc)[:100]}"

        # 2) If UI is viewing a non-SPX ticker on today's live session, poll its GEX too.
        with self._lock:
            active_tk = self.ticker
            poll_active = (active_tk != "SPX" and not self._manual_historical and self.session_date_et == latest_sess)
            active_etag = self.gex_etag if poll_active else None
        if poll_active:
            try:
                body_a, new_etag_a, _ = self._poll_single_gex(api_key, active_tk, latest_sess, active_etag)
                with self._lock:
                    if self.ticker == active_tk and not self._manual_historical:
                        self.gex_etag = new_etag_a
                        if isinstance(body_a, dict) and isinstance(body_a.get("data"), dict):
                            self.gex_live = body_a["data"]
                            if self.mode == "LIVE":
                                self._broadcast("state_patch", {
                                    "gex_live": self.gex_live,
                                    "gex_diag": compute_gex_diagnostics(self.gex_live, self.spot),
                                    "quota_remaining": self.quota_remaining,
                                })
                            updated_any = True
            except Exception as exc:
                with self._lock:
                    self.ws_status["last_error"] = f"GEX poll ({active_tk}): {str(exc)[:80]}"
        return updated_any

    # ---------- Real-time stream ingestion ----------

    def _update_slot_bar_locked(
        self,
        slot: dict[str, Any],
        price: float,
        ts_dt: datetime,
        ref_now: datetime,
        *,
        is_spx: bool,
        live_sess: str,
    ) -> bool:
        t1m = int(ts_dt.timestamp()) - (int(ts_dt.timestamp()) % 60)
        bars = slot["bars_1m"]
        last_ts = slot["last_spot_ts"]
        if (last_ts is not None and ts_dt < last_ts) or (bars and t1m < int(bars[-1]["time"])):
            self._record_dropped_tick_locked("SPX" if is_spx else "", "out_of_order")
            return False
        slot["prev_spot"] = slot["spot"]
        slot["spot"] = float(price)
        slot["last_spot_ts"] = ts_dt
        if not bars or bars[-1]["time"] < t1m:
            bars.append({"time": t1m, "open": price, "high": price, "low": price, "close": price, "volume": 0.0})
            if len(bars) > 420:
                del bars[:-420]
        else:
            b = bars[-1]
            b["high"] = max(b["high"], price)
            b["low"] = min(b["low"], price)
            b["close"] = price
        if is_spx:
            evidence = self._ws_minutes.setdefault(t1m, [price, price, price, price, set(), 0.0])
            evidence[1] = max(price, evidence[1])
            evidence[2] = min(price, evidence[2])
            evidence[3] = price
            evidence[4].add(ts_dt.second)
            evidence[5] = max(evidence[5], (ref_now - ts_dt).total_seconds() * 1000)
            if len(self._ws_minutes) > 5:
                del self._ws_minutes[min(self._ws_minutes)]
            if self.archive_tap is not None:
                self.archive_tap.tap_record(
                    record_key=f"pulse_index_tick:SPX:{ts_dt.astimezone(timezone.utc).isoformat()}:{slot['spot']}",
                    dataset="pulse_index_tick",
                    session_date_et=live_sess,
                    ticker="SPX",
                    event_at_utc=ts_dt.astimezone(timezone.utc).isoformat(),
                    received_at_utc=ref_now.astimezone(timezone.utc).isoformat(),
                    payload={"ticker": "SPX", "price": slot["spot"], "ts_utc": ts_dt.astimezone(timezone.utc).isoformat()},
                    metadata={"source": "spx_pulse_desk.ingest_index_price"},
                )
        return True

    def ingest_index_price(
        self,
        ticker: str,
        price: float,
        ts_raw: Any,
        *,
        now_utc: datetime | None = None,
    ) -> None:
        tk = str(ticker or "").strip().upper()
        ts_dt = _parse_ts(ts_raw)
        if ts_dt is None:
            with self._lock:
                self._record_dropped_tick_locked(tk, "missing_ts")
            return
        ref_now = now_utc or datetime.now(timezone.utc)
        if type(price) not in (int, float) or not math.isfinite(price) or price <= 0:
            with self._lock:
                self._record_dropped_tick_locked(tk, "invalid_price")
            return
        delay_sec = (ref_now - ts_dt).total_seconds()
        if not 0 <= delay_sec <= 15:
            with self._lock:
                self._record_dropped_tick_locked(tk, "stale_or_future", delay_sec)
            return
        with self._lock:
            if self.mode != "LIVE":
                return
            live_sess = self._live_session_date if self._manual_historical else self.session_date_et
            if ts_dt.astimezone(ET).date().isoformat() != live_sess:
                self._record_dropped_tick_locked(tk, "wrong_session", delay_sec)
                return
            if tk not in ("SPX", "QQQ", "VIX", self.ticker) and tk not in self.watchlist and tk not in self._live_states:
                return
            self._tick_latency_ms[tk] = round(delay_sec * 1000, 1)
            if tk == "VIX":
                self.vix = round(price, 2)
                return
            is_active = (tk == self.ticker and not self._manual_historical)
            if tk == "QQQ":
                t1m = int(ts_dt.timestamp()) - (int(ts_dt.timestamp()) % 60)
                if (
                    (self._last_sibling_ts is not None and ts_dt < self._last_sibling_ts)
                    or (self.sibling_bars_1m and t1m < int(self.sibling_bars_1m[-1]["time"]))
                ):
                    self._record_dropped_tick_locked(tk, "out_of_order", delay_sec)
                    return
                if not self.sibling_bars_1m or self.sibling_bars_1m[-1]["time"] < t1m:
                    self.sibling_bars_1m.append({"time": t1m, "open": price, "high": price, "low": price, "close": price, "volume": 0.0})
                    if len(self.sibling_bars_1m) > 420:
                        del self.sibling_bars_1m[:-420]
                else:
                    sb = self.sibling_bars_1m[-1]
                    sb["high"] = max(sb["high"], price)
                    sb["low"] = min(sb["low"], price)
                    sb["close"] = price
                self._last_sibling_ts = ts_dt
                if not is_active:
                    q_slot = self._get_or_create_live_slot_locked("QQQ", live_sess)
                    q_slot["prev_spot"] = q_slot["spot"]
                    q_slot["spot"] = float(price)
                    q_slot["last_spot_ts"] = ts_dt
                    q_slot["bars_1m"] = list(self.sibling_bars_1m[-420:])
                    return
            if not is_active:
                slot = self._get_or_create_live_slot_locked(tk, live_sess)
                self._update_slot_bar_locked(slot, price, ts_dt, ref_now, is_spx=(tk == "SPX"), live_sess=live_sess)
                return
            t1m = int(ts_dt.timestamp()) - (int(ts_dt.timestamp()) % 60)
            if (
                (self._last_spot_ts is not None and ts_dt < self._last_spot_ts)
                or (self.bars_1m and t1m < int(self.bars_1m[-1]["time"]))
            ):
                self._record_dropped_tick_locked(tk, "out_of_order", delay_sec)
                return
            self.prev_spot = self.spot
            self.spot = float(price)
            self._last_spot_ts = ts_dt
            # Dedicated native WS evidence, never populated by chart history, REST or demo bars.
            if tk == "SPX" and not self._manual_historical:
                evidence = self._ws_minutes.setdefault(t1m, [price, price, price, price, set(), 0.0])
                evidence[1] = max(price, evidence[1])
                evidence[2] = min(price, evidence[2])
                evidence[3] = price
                evidence[4].add(ts_dt.second)
                evidence[5] = max(evidence[5], (ref_now - ts_dt).total_seconds() * 1000)
                if len(self._ws_minutes) > 5:
                    del self._ws_minutes[min(self._ws_minutes)]
            if not self.bars_1m or self.bars_1m[-1]["time"] < t1m:
                self.bars_1m.append({"time": t1m, "open": price, "high": price, "low": price, "close": price, "volume": 0.0})
                if len(self.bars_1m) > 420:
                    del self.bars_1m[:-420]
            else:
                b = self.bars_1m[-1]
                b["high"] = max(b["high"], price)
                b["low"] = min(b["low"], price)
                b["close"] = price
            if self.archive_tap is not None and tk == "SPX":
                self.archive_tap.tap_record(
                    record_key=f"pulse_index_tick:{tk}:{ts_dt.astimezone(timezone.utc).isoformat()}:{self.spot}",
                    dataset="pulse_index_tick",
                    session_date_et=self.session_date_et,
                    ticker=tk,
                    event_at_utc=ts_dt.astimezone(timezone.utc).isoformat(),
                    received_at_utc=ref_now.astimezone(timezone.utc).isoformat(),
                    payload={"ticker": tk, "price": self.spot, "ts_utc": ts_dt.astimezone(timezone.utc).isoformat()},
                    metadata={"source": "spx_pulse_desk.ingest_index_price"},
                )

    def _register_immediate_protection(self, symbol: str, *, ttl_seconds: float = 60.0) -> None:
        sym = str(symbol or "").strip().upper()
        if not sym:
            return
        exp = time.monotonic() + max(1.0, float(ttl_seconds))
        with self._lock:
            ttl_map = getattr(self, "_local_protected_ttl", None)
            if ttl_map is None:
                ttl_map = {}
                self._local_protected_ttl = ttl_map
            if exp > ttl_map.get(sym, 0.0):
                ttl_map[sym] = exp
        ws_mgr = getattr(self, "ws_manager", None)
        prot_fn = getattr(ws_mgr, "protect_contracts_immediately", None)
        if callable(prot_fn):
            prot_fn([sym], ttl_seconds=ttl_seconds)
        add_prot = getattr(self.archive_tap, "add_protected_contracts", None)
        if callable(add_prot):
            add_prot({sym})

    def _all_protected_contracts_locked(self) -> frozenset[str]:
        out: set[str] = set()
        tap = self.archive_tap
        if tap is not None:
            for attr in ("protected_contracts", "position_contracts"):
                raw = getattr(tap, attr, frozenset())
                if isinstance(raw, (set, frozenset, list, tuple)):
                    out.update(str(s).strip().upper() for s in raw if str(s).strip())
        ws_mgr = getattr(self, "ws_manager", None)
        if ws_mgr is not None:
            ws_prot = getattr(ws_mgr, "archive_protected_contracts", None)
            if isinstance(ws_prot, (set, frozenset, list, tuple)):
                out.update(str(s).strip().upper() for s in ws_prot if str(s).strip())
        ttl_map = getattr(self, "_local_protected_ttl", None)
        if ttl_map:
            now_mono = time.monotonic()
            expired = [k for k, exp in ttl_map.items() if exp <= now_mono]
            for k in expired:
                del ttl_map[k]
            out.update(ttl_map.keys())
        open_sym = getattr(self, "_t3_open_symbol", None)
        if open_sym:
            out.add(str(open_sym).strip().upper())
        return frozenset(out)

    def _note_pulse_quote_anomaly(
        self,
        *,
        session_date_et: str,
        symbol: str,
        gap_kind: str,
        event_dt: datetime | None,
        received_dt: datetime,
        note: str,
    ) -> None:
        if self.archive_tap is None:
            return
        note_anom = getattr(self.archive_tap, "note_quote_quality_anomaly", None)
        if callable(note_anom):
            note_anom(
                dataset="pulse_option_quote",
                session_date_et=session_date_et,
                ticker=symbol or "UNKNOWN",
                gap_kind=gap_kind,
                event_at_utc=(event_dt or received_dt).astimezone(timezone.utc).isoformat(),
                received_at_utc=received_dt.astimezone(timezone.utc).isoformat(),
                note=note,
            )

    def ingest_option_quote(
        self,
        quote_row: dict[str, Any],
        *,
        now_utc: datetime | None = None,
    ) -> None:
        sym = str(quote_row.get("contract_symbol") or quote_row.get("symbol") or "").strip().upper().split(":")[-1]
        if not sym:
            return
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(sym)
        except ValueError:
            return
        is_spx_opt = occ_tk in ("SPX", "SPXW")
        live_sess = self._live_session_date if self._manual_historical else self.session_date_et
        ws_pinned = bool(self.ws_manager is not None and getattr(self.ws_manager, "keep_spx_pinned", False))
        if not is_spx_opt and (ws_pinned or occ_tk != self.ticker):
            return
        want_exp = nearest_option_expiration(live_sess, "SPX" if is_spx_opt else self.ticker)
        if exp != want_exp:
            return
        ref_now = now_utc or datetime.now(timezone.utc)
        q_dt = _parse_ts(quote_row.get("quoted_at") or quote_row.get("as_of") or quote_row.get("timestamp"))
        if q_dt is None:
            if is_spx_opt:
                self._note_pulse_quote_anomaly(
                    session_date_et=live_sess, symbol=sym, gap_kind="INVALID_QUOTE_SKIPPED",
                    event_dt=None, received_dt=ref_now, note="missing_quoted_at",
                )
            return
        if q_dt > ref_now + timedelta(seconds=5) or q_dt.astimezone(ET).date().isoformat() != live_sess:
            if is_spx_opt:
                self._note_pulse_quote_anomaly(
                    session_date_et=live_sess, symbol=sym, gap_kind="INVALID_QUOTE_SKIPPED",
                    event_dt=q_dt, received_dt=ref_now, note="future_or_wrong_session",
                )
            return
        bid = quote_row.get("bid_usd") if quote_row.get("bid_usd") is not None else quote_row.get("bid")
        ask = quote_row.get("ask_usd") if quote_row.get("ask_usd") is not None else quote_row.get("ask")
        try:
            bid_f = float(bid) if bid is not None else 0.0
            ask_f = float(ask) if ask is not None else 0.0
        except (TypeError, ValueError):
            if is_spx_opt:
                self._note_pulse_quote_anomaly(
                    session_date_et=live_sess, symbol=sym, gap_kind="INVALID_QUOTE_SKIPPED",
                    event_dt=q_dt, received_dt=ref_now, note="non_numeric_price",
                )
            return
        bsz = quote_row.get("bid_size")
        asz = quote_row.get("ask_size")

        def _safe_int_size(val: Any) -> tuple[int | None, bool]:
            if val is None:
                return None, True
            if isinstance(val, bool):
                return None, False
            try:
                fv = float(val)
            except (TypeError, ValueError, OverflowError):
                return None, False
            if not math.isfinite(fv):
                return None, False
            return int(fv), True

        bsz_i, bsz_ok = _safe_int_size(bsz)
        asz_i, asz_ok = _safe_int_size(asz)
        if is_spx_opt and (not bsz_ok or not asz_ok):
            self._note_pulse_quote_anomaly(
                session_date_et=live_sess, symbol=sym, gap_kind="INVALID_SIZE_VALUE",
                event_dt=q_dt, received_dt=ref_now, note="non_finite_or_bool_size",
            )
        with self._lock:
            prev = self.quotes_by_symbol.get(sym)
            if prev is not None:
                prev_dt = _parse_ts(prev.get("quoted_at"))
                if prev_dt is not None and q_dt < prev_dt:
                    if is_spx_opt:
                        self._note_pulse_quote_anomaly(
                            session_date_et=live_sess, symbol=sym, gap_kind="OUT_OF_ORDER_QUOTE_SKIPPED",
                            event_dt=q_dt, received_dt=ref_now, note="out_of_order_vs_live_state",
                        )
                    return
            live_entry = {
                "exit_live": (self.mode == "LIVE" and is_spx_opt
                              and not isinstance(bid, bool) and not isinstance(ask, bool)),
                "symbol": sym,
                "right": right,
                "strike": strike,
                "bid": bid_f,
                "ask": ask_f,
                "quoted_at": q_dt.isoformat(),
                "received_at": ref_now.isoformat(),
                "bid_size": bsz_i,
                "ask_size": asz_i,
            }
            self.quotes_by_symbol[sym] = live_entry
            if self.archive_tap is not None and is_spx_opt:
                protected_syms = self._all_protected_contracts_locked()
                bypass = sym in protected_syms
                q_mode = str(quote_row.get("quote_mode") or quote_row.get("mode") or "unknown").strip().lower()
                ws_epoch = getattr(self.ws_manager, "market_epoch", 0)
                if not isinstance(ws_epoch, int):
                    ws_epoch = 0
                state_sig = (
                    bool(live_entry.get("exit_live")),
                    self.mode,
                    q_mode,
                    quote_row.get("confirmed"),
                    quote_row.get("is_busted"),
                    quote_row.get("revision_status"),
                    quote_row.get("revision_at"),
                    quote_row.get("revised_at"),
                    quote_row.get("available_at"),
                )
                decision = self._quote_archive_filter.evaluate(
                    dataset="pulse_option_quote",
                    symbol=sym,
                    bid=bid,
                    ask=ask,
                    bid_size=bsz,
                    ask_size=asz,
                    state_sig=state_sig,
                    event_dt=q_dt,
                    received_dt=ref_now,
                    epoch=(live_sess, self.mode, ws_epoch),
                    bypass=bypass,
                )
                ev_iso = q_dt.astimezone(timezone.utc).isoformat()
                rx_iso = ref_now.astimezone(timezone.utc).isoformat()
                if decision["archive"]:
                    if bypass and decision.get("transition_from_coalesced"):
                        close_ep = getattr(self.archive_tap, "close_coalesced_episode", None)
                        if callable(close_ep):
                            close_ep("pulse_option_quote", live_sess, sym)
                    # Preserve full revision/withdrawal/confirmation fields in archive payload (R2-01).
                    archive_payload = dict(live_entry)
                    archive_payload["quote_mode"] = q_mode
                    for fld in ("confirmed", "is_busted", "revision_status", "revision_at", "revised_at", "available_at"):
                        if quote_row.get(fld) is not None:
                            archive_payload[fld] = quote_row[fld]
                    meta: dict[str, Any] = {
                        "source": "spx_pulse_desk.ingest_option_quote",
                        "archive_completeness": decision["completeness"],
                        "coalescing_policy": decision["coalescing_policy"],
                        "archive_protected": bool(bypass),
                    }
                    if decision["completeness"] == "COALESCED":
                        meta["coalesce_heartbeat_s"] = decision["heartbeat_seconds"]
                    if decision.get("coalesced_prior_count"):
                        meta["coalesced_prior_count"] = decision["coalesced_prior_count"]
                        meta["coalesced_prior_start_utc"] = decision["coalesced_prior_start_utc"]
                        meta["coalesced_prior_end_utc"] = decision["coalesced_prior_end_utc"]
                        if decision.get("coalesced_prior_rx_start_utc"):
                            meta["coalesced_prior_rx_start_utc"] = decision["coalesced_prior_rx_start_utc"]
                            meta["coalesced_prior_rx_end_utc"] = decision["coalesced_prior_rx_end_utc"]
                    self.archive_tap.tap_record(
                        record_key=f"pulse_option_quote:{sym}:{ev_iso}",
                        dataset="pulse_option_quote",
                        session_date_et=live_sess,
                        ticker=sym,
                        event_at_utc=ev_iso,
                        received_at_utc=rx_iso,
                        payload=archive_payload,
                        metadata=meta,
                    )
                else:
                    note_coal = getattr(self.archive_tap, "note_coalesced_quote", None)
                    if callable(note_coal):
                        note_coal(
                            dataset="pulse_option_quote",
                            session_date_et=live_sess,
                            ticker=sym,
                            event_at_utc=ev_iso,
                            received_at_utc=rx_iso,
                            heartbeat_seconds=decision["heartbeat_seconds"],
                        )

    @staticmethod
    def _replace_flow_head_in(flow_heads, pending, cached_orders, recent_tape, key, rank, trade=None):
        prior = flow_heads.get(key)
        if prior:
            old_rank, old, bar = prior
            if rank < old_rank or (rank == old_rank and (rank[1] >= 0 or rank[2])):
                return False
            if old:
                if trade and all(old[k] == trade[k] for k in ("ts_utc", "contract_symbol", "side",
                                                               "premium_usd", "contracts", "has_sweep")):
                    flow_heads[key] = (rank, old, bar)
                    return False
                for collection in (pending, cached_orders, recent_tape):
                    for i, item in enumerate(collection):
                        if item is old:
                            del collection[i]
                            break
                if bar is not None:
                    field = "call_premium_usd" if old["right"] == "C" else "put_premium_usd"
                    bar[field] = max(0.0, bar[field] - old["premium_usd"])
        flow_heads[key] = (rank, trade, None)
        return True

    def _replace_flow_head(self, key, rank, trade=None):
        """Under _lock, reverse only contributions made by this WS session."""
        return self._replace_flow_head_in(
            self._flow_heads,
            self.pending_trades,
            self.cached_flow_orders,
            self.recent_tape,
            key,
            rank,
            trade,
        )

    def ingest_flow_trade(
        self,
        row: dict[str, Any],
        *,
        now_utc: datetime | None = None,
    ) -> None:
        if not isinstance(row, dict):
            return
        ref_now = now_utc or datetime.now(timezone.utc)
        key = aggregate_key(row)
        rank = revision_rank(row)
        available = _parse_ts(row.get("available_at")) if "available_at" in row else ref_now
        if available is None or available > ref_now:
            return
        stamp = _parse_ts(row.get("occurred_at") or row.get("occurredAt") or row.get("timestamp"))
        live_sess = self._live_session_date if self._manual_historical else self.session_date_et
        if stamp and (stamp > ref_now or stamp.astimezone(ET).date().isoformat() != live_sess):
            return
        raw_sym = str(row.get("contract_symbol") or row.get("option_symbol") or "").strip().upper().split(":")[-1]
        raw_tk = str(row.get("ticker") or "").strip().upper()
        is_spx_hint = raw_tk in ("SPX", "SPXW") or raw_sym.startswith("SPX")
        if key and self.archive_tap is not None and (is_spx_hint or (not raw_sym and self.ticker == "SPX" and not self._manual_historical)):
            self.archive_tap.tap_record(
                record_key=f"flow_ws_revision:{live_sess}:{key}",
                dataset="flow_ws_revision", session_date_et=live_sess,
                ticker="SPX" if is_spx_hint else self.ticker, event_at_utc=(stamp or ref_now).isoformat(),
                received_at_utc=ref_now.isoformat(), payload=dict(row),
                metadata={"source": "spx_pulse_desk", "event_is_receipt": stamp is None},
            )
        if rank[2]:
            if key:
                with self._lock:
                    if key in self._flow_heads:
                        self._replace_flow_head(key, rank)
                    for slot in self._live_states.values():
                        if key in slot["flow_heads"]:
                            self._replace_flow_head_in(
                                slot["flow_heads"],
                                slot["pending_trades"],
                                slot["cached_flow_orders"],
                                slot["recent_tape"],
                                key,
                                rank,
                            )
            return
        if row.get("kind") not in (None, "order"):
            return
        sym = raw_sym
        if not sym:
            return
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(sym)
        except ValueError:
            return
        flow_tk = "SPX" if occ_tk in ("SPX", "SPXW") else occ_tk
        with self._lock:
            if flow_tk != self.ticker and flow_tk not in self.watchlist and flow_tk not in self._live_states:
                return
            is_active = (flow_tk == self.ticker and not self._manual_historical)
        ts_dt = stamp
        if ts_dt is None:
            return
        try:
            prem = float(row.get("premium_usd") or 0.0)
            cts = float(row.get("contracts") or row.get("size") or 0.0)
        except (ValueError, TypeError, OverflowError):
            return
        if not math.isfinite(prem) or not math.isfinite(cts) or prem <= 0 or cts <= 0:
            return
        side = str(row.get("side") or "").strip().upper()
        has_sweep = bool(row.get("has_sweep"))
        iv = row.get("min_iv_pct") or row.get("iv_pct") or row.get("iv")
        iv_f = float(iv) if isinstance(iv, (int, float)) and iv > 0 else None
        if iv_f is not None and iv_f > 5.0:
            iv_f /= 100.0

        # Identify whether strike is near GEX Top-3 wall
        near_wall = False
        want_exp = nearest_option_expiration(live_sess, flow_tk)
        with self._lock:
            is_active = (flow_tk == self.ticker and not self._manual_historical)
            slot = None if is_active else self._get_or_create_live_slot_locked(flow_tk, live_sess)
            gex_ref = self.gex_live if is_active else slot["gex_live"]
            spot_ref = self.spot if is_active else slot["spot"]
            wall_tol = 5.0 if flow_tk == "SPX" else max(0.5, (spot_ref or strike) * 0.004)
            for st in (gex_ref.get("strikes") or [])[:3]:
                if abs(float(st.get("strike_usd") or 0.0) - strike) <= wall_tol:
                    near_wall = True
                    break

            trade = {
                "ts_utc": ts_dt.isoformat(),
                "received_at": ref_now.isoformat(),
                "et_time": ts_dt.astimezone(ET).strftime("%H:%M:%S"),
                "contract_symbol": sym,
                "expiration": exp,
                "right": right,
                "strike": strike,
                "side": side,
                "premium_usd": prem,
                "contracts": cts,
                "has_sweep": has_sweep,
                "iv": iv_f,
                "near_wall": near_wall,
                "is_0dte": exp == want_exp,
            }
            if is_active:
                flow_heads = self._flow_heads
                pending_list = self.pending_trades
                cached_orders = self.cached_flow_orders
                recent_tape = self.recent_tape
                flow_bars = self.flow_bars_1m
            else:
                flow_heads = slot["flow_heads"]
                pending_list = slot["pending_trades"]
                cached_orders = slot["cached_flow_orders"]
                recent_tape = slot["recent_tape"]
                flow_bars = slot["flow_bars_1m"]
            if key and not self._replace_flow_head_in(flow_heads, pending_list, cached_orders, recent_tape, key, rank, trade):
                return
            if trade["is_0dte"]:
                pending_list.append(trade)
            cached_orders.append(trade)
            max_orders = 4500 if flow_tk == "SPX" else 1800
            trim_orders = 4000 if flow_tk == "SPX" else 1500
            if len(cached_orders) > max_orders:
                if is_active:
                    self.cached_flow_orders = cached_orders[-trim_orders:]
                else:
                    slot["cached_flow_orders"] = cached_orders[-trim_orders:]
            recent_tape.appendleft(trade)

            # Update live 1m Flow Call/Put bar monotonically
            t1m = int(ts_dt.timestamp()) - (int(ts_dt.timestamp()) % 60)
            if not flow_bars or flow_bars[-1]["time"] < t1m:
                flow_bars.append({"time": t1m, "call_premium_usd": 0.0, "put_premium_usd": 0.0})
                fb = flow_bars[-1]
                if len(flow_bars) > 500:
                    del flow_bars[:-500]
            elif flow_bars[-1]["time"] == t1m:
                fb = flow_bars[-1]
            else:
                fb = next((b for b in reversed(flow_bars) if b["time"] == t1m), None) if key else None
            if key:
                flow_heads[key] = (rank, trade, fb)
            if fb is not None:
                if right == "C":
                    fb["call_premium_usd"] += prem
                else:
                    fb["put_premium_usd"] += prem
            if self.archive_tap is not None and flow_tk == "SPX":
                self.archive_tap.tap_record(
                    record_key=f"pulse_flow_ws:{sym}:{ts_dt.astimezone(timezone.utc).isoformat()}:{prem}",
                    dataset="pulse_flow_ws",
                    session_date_et=live_sess,
                    ticker=sym,
                    event_at_utc=ts_dt.astimezone(timezone.utc).isoformat(),
                    received_at_utc=ref_now.astimezone(timezone.utc).isoformat(),
                    payload=trade,
                    metadata={"source": "spx_pulse_desk.ingest_flow_trade"},
                )

    def update_ws_status(self, status: dict[str, Any]) -> None:
        self.ws_status = dict(status)
        if self.archive_tap is not None:
            now_dt = self.now_fn() if self.now_fn is not None else datetime.now(timezone.utc)
            status_str = f"market={status.get('market_ws')}|flow={status.get('flow_ws')}"
            active_tk = str(status.get("active_ticker") or self.ticker)
            err_txt = str(status.get("last_error") or "")
            key = (status_str, active_tk, err_txt)
            now_ts = now_dt.timestamp()
            if (
                self._last_stream_health_key == key
                and self._last_stream_health_ts is not None
                and 0.0 <= (now_ts - self._last_stream_health_ts) < 60.0
            ):
                return
            queued = self.archive_tap.tap_stream_health(
                recorded_at_utc=now_dt.astimezone(timezone.utc).isoformat(),
                session_date_et=self.session_date_et,
                stream_kind="market_and_flow",
                status=status_str,
                active_ticker=active_tk,
                subscribed_contracts=[],
                error_text=err_txt,
                metadata=dict(status),
            )
            if queued:
                self._last_stream_health_key = key
                self._last_stream_health_ts = now_ts

    def _maybe_refresh_sibling_bars(self, now: datetime) -> None:
        """Persist closed WS minutes and background multi-ticker 1m bars outside tick callbacks. No REST fallback."""
        with self._lock:
            if self.mode != "LIVE":
                return
            live_sess = self._live_session_date if self._manual_historical else self.session_date_et
            cutoff_t = int(now.timestamp()) - 60
            closed = []
            for minute in list(self._ws_minutes):
                if minute + 60 <= now.timestamp():
                    o, h, l, c, seconds, delay = self._ws_minutes.pop(minute)
                    closed.append((minute, o, h, l, c, len(seconds), delay, now.timestamp()))
            rows = [dict(b) for b in self.sibling_bars_1m
                    if self._saved_sibling_minute < b["time"] <= cutoff_t]
            bg_saves: list[tuple[str, list[dict[str, Any]]]] = []
            for btk, slot in self._live_states.items():
                if slot.get("session_date_et") != live_sess:
                    continue
                if btk == self.ticker and not self._manual_historical:
                    continue
                if btk == "QQQ":
                    # QQQ closed bars are persisted via `rows` from sibling_bars_1m below.
                    continue
                last_saved = int(slot.get("last_saved_bar_time") or 0)
                to_save = [dict(b) for b in slot["bars_1m"] if last_saved < int(b["time"]) <= cutoff_t]
                if to_save:
                    slot["last_saved_bar_time"] = int(to_save[-1]["time"])
                    bg_saves.append((btk, to_save))
        if closed:
            self.store.save_ws_minutes(closed)
        if rows:
            self.store.save_bars_1m(live_sess, rows, ticker="QQQ", overwrite=False)
            with self._lock:
                if self._live_session_date == live_sess:
                    self._saved_sibling_minute = rows[-1]["time"]
                    q_slot = self._live_states.get("QQQ")
                    if q_slot is not None and q_slot.get("session_date_et") == live_sess:
                        q_slot["last_saved_bar_time"] = max(int(q_slot.get("last_saved_bar_time") or 0), int(rows[-1]["time"]))
        for btk, to_save in bg_saves:
            self.store.save_bars_1m(live_sess, to_save, ticker=btk, overwrite=True)

    def _fresh_sibling_locked(self, now):
        if self._last_sibling_ts is None or not 0 <= (now - self._last_sibling_ts).total_seconds() <= 15:
            return []
        return list(self.sibling_bars_1m[-390:])

    def _spot_is_fresh_for_locked(self, spot: float | None, last_ts: datetime | None, sess: str, now: datetime, max_age_sec: float = 15.0) -> bool:
        if spot is None or last_ts is None:
            return False
        if last_ts.astimezone(ET).date().isoformat() != sess:
            return False
        return 0 <= (now - last_ts).total_seconds() <= max_age_sec

    def _step_spx_background_frame(self, now: datetime) -> list[dict[str, Any]]:
        """Advance live SPX micro/pulse/resonance/ignition/T3 while the UI views another ticker."""
        recorded = None
        micro_snap: dict[str, Any] = {}
        skew_to_save: tuple[str, str, str, dict[str, Any]] | None = None
        with self._lock:
            if self.mode != "LIVE" or (self.ticker == "SPX" and not self._manual_historical):
                return []
            live_sess = self._live_session_date
            slot = self._live_states.get("SPX")
            if slot is None or slot.get("session_date_et") != live_sess:
                return []
            spot_ok = self._spot_is_fresh_for_locked(slot["spot"], slot["last_spot_ts"], live_sess, now)
            if spot_ok and self.quotes_by_symbol:
                spot = float(slot["spot"])
                fresh_contracts: list[dict[str, Any]] = []
                for q in self.quotes_by_symbol.values():
                    q_dt = _parse_ts(q.get("quoted_at"))
                    if (
                        q_dt is not None
                        and q_dt.astimezone(ET).date().isoformat() == live_sess
                        and (now - timedelta(seconds=25) <= q_dt <= now + timedelta(seconds=5))
                    ):
                        fresh_contracts.append(q)
                trades_5s = list(slot["pending_trades"])
                slot["pending_trades"].clear()
                if self._spx_bg_micro is None:
                    self._spx_bg_micro = MicrostructureEngine(is_index=True)
                micro_snap = self._spx_bg_micro.update(spot, fresh_contracts, now, trades=trades_5s)
                if self._spx_bg_nday_skew_baseline is not None:
                    micro_snap["nday_skew_baseline"] = dict(self._spx_bg_nday_skew_baseline)
                et_min = str(micro_snap.get("et_time") or "")[:5]
                if micro_snap.get("available") and len(et_min) == 5 and et_min != self._spx_bg_last_skew_saved_minute:
                    skew_to_save = ("SPX", live_sess, et_min, dict(micro_snap))
                self._spx_bg_latest_micro_frame = micro_snap
                self._spx_bg_latest_micro_at = now
                self._spx_bg_latest_micro_session = live_sess
                slot["generations"].append({
                    "ts_utc": now.isoformat(),
                    "ts_sec": now.timestamp(),
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": trades_5s,
                })
                gex = slot["gex_live"] or {}
                summary = gex.get("summary") or {}
                net_gex = float(summary.get("total_gex_usd") or 0.0)
                top3 = [float(s["strike_usd"]) for s in (gex.get("strikes") or [])[:3] if s.get("strike_usd") is not None]
                analytics = {
                    "ticker": "SPX",
                    "full_tape_active": True,
                    "net_gex": net_gex,
                    "short_gamma": net_gex < 0.0,
                    "top3_nodes": top3,
                }
                pulse = calculate_flow_pulse(list(slot["generations"]), analytics, micro_state=self._spx_bg_micro)
                slot["latest_pulse"] = pulse
                recorded = slot["tracker"].record(pulse)
            else:
                spot_stale_flag = bool(slot["spot"] is not None and not spot_ok)
                self._spx_bg_latest_micro_frame = {
                    "available": False,
                    "status": "现货停更/缺失，暂停微结构与新开仓" if spot_stale_flag else "等待新鲜行情帧",
                    "spot_stale": spot_stale_flag,
                    "liq_withdrawal_shock": False,
                    "safety": SAFETY_TEXT,
                }
                self._spx_bg_latest_micro_at = now
                self._spx_bg_latest_micro_session = live_sess

        if skew_to_save is not None:
            tk_s, sess_s, min_s, snap_s = skew_to_save
            try:
                self.store.save_skew_minute(ticker=tk_s, session_date_et=sess_s, et_minute=min_s, point=snap_s)
                baseline = self.store.get_skew_nday_baseline(tk_s, min_s, exclude_session=sess_s)
                if baseline.get("rr25_mean") is not None and baseline.get("rr25_sd") and snap_s.get("rr25") is not None:
                    baseline["rr25_nday_z"] = round((float(snap_s["rr25"]) - float(baseline["rr25_mean"])) / float(baseline["rr25_sd"]), 2)
                with self._lock:
                    if self._live_session_date == sess_s:
                        self._spx_bg_last_skew_saved_minute = min_s
                        self._spx_bg_nday_skew_baseline = dict(baseline)
                        self._spx_bg_latest_micro_frame["nday_skew_baseline"] = dict(baseline)
            except Exception as exc:
                with self._lock:
                    self.ws_status["last_error"] = f"Skew DB: {str(exc)[:100]}"

        if recorded is not None:
            self.store.save_event(recorded["event_id"], recorded["session_date_et"], "PULSE", recorded["ts_ms"], recorded)
        for sig in micro_snap.get("emitted_signals") or []:
            self.store.save_event(f"micro-{sig['id']}-{sig['ts_ms']}", live_sess, "MICRO", sig["ts_ms"], sig)
        return self._check_and_deliver_live_resonance(now, force_spx_bg=True)

    def step_5s_frame(self, ts_utc: datetime | None = None) -> dict[str, Any]:
        """Advance engines by one causal 5-second frame (LIVE mode)."""
        now = ts_utc or datetime.now(timezone.utc)
        if self.t3_book is not None and self.t3_book.open_position() is not None:
            self.maybe_mark_t3_shadow(now)
        try:
            self._maybe_refresh_sibling_bars(now)
        except Exception as exc:
            with self._lock:
                self.ws_status["last_error"] = f"sibling_refresh: {str(exc)[:100]}"
            print(json.dumps({"sibling_refresh_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
        if ts_utc is None:
            now = datetime.now(timezone.utc)

        if self.mode == "LIVE" and (self.ticker != "SPX" or self._manual_historical):
            try:
                self._step_spx_background_frame(now)
            except Exception as exc:
                with self._lock:
                    self.ws_status["last_error"] = f"spx_bg_frame: {str(exc)[:100]}"

        with self._lock:
            spot_ok = self._spot_is_fresh_locked(now)
            is_non_spx_live = (self.mode == "LIVE" and self.ticker != "SPX" and not self._manual_historical)
            if is_non_spx_live and spot_ok and not self.quotes_by_symbol:
                spot = float(self.spot)
                trades_5s = list(self.pending_trades)
                self.pending_trades.clear()
                self.generations.append({
                    "ts_utc": now.isoformat(),
                    "ts_sec": now.timestamp(),
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": trades_5s,
                })
                analytics = self._build_analytics()
                pulse = calculate_flow_pulse(list(self.generations), analytics, micro_state=None)
                self.latest_pulse = pulse
                recorded = self.tracker.record(pulse)
                micro_snap = {"emitted_signals": []}
                skew_to_save = None
                skip_res = False
                no_opt_live = True
            elif self.mode != "LIVE" or not spot_ok or (not self.quotes_by_symbol and not is_non_spx_live):
                spot_stale_flag = bool(self.spot is not None and not spot_ok)
                if spot_stale_flag:
                    self.ws_status["last_error"] = "SPX spot stale or missing"
                self.latest_micro_frame = {
                    "available": False,
                    "status": "现货停更/缺失，暂停微结构与新开仓" if spot_stale_flag else "等待新鲜行情帧",
                    "spot_stale": spot_stale_flag,
                    "liq_withdrawal_shock": False,
                    "safety": SAFETY_TEXT,
                }
                self._latest_micro_at = now
                self._latest_micro_session = self.session_date_et
                skip_res = True
                no_opt_live = False
            elif is_non_spx_live:
                # Non-SPX ticker with shared SPXW quotes present: do NOT feed SPXW quotes into stock micro.
                spot = float(self.spot)
                trades_5s = list(self.pending_trades)
                self.pending_trades.clear()
                self.generations.append({
                    "ts_utc": now.isoformat(),
                    "ts_sec": now.timestamp(),
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": trades_5s,
                })
                analytics = self._build_analytics()
                pulse = calculate_flow_pulse(list(self.generations), analytics, micro_state=None)
                self.latest_pulse = pulse
                recorded = self.tracker.record(pulse)
                micro_snap = {"emitted_signals": []}
                skew_to_save = None
                skip_res = False
                no_opt_live = True
            else:
                skip_res = False
                no_opt_live = False
                spot = float(self.spot)
                fresh_contracts: list[dict[str, Any]] = []
                for q in self.quotes_by_symbol.values():
                    q_dt = _parse_ts(q.get("quoted_at"))
                    if (
                        q_dt is not None
                        and q_dt.astimezone(ET).date().isoformat() == self.session_date_et
                        and (now - timedelta(seconds=25) <= q_dt <= now + timedelta(seconds=5))
                    ):
                        fresh_contracts.append(q)
                trades_5s = list(self.pending_trades)
                self.pending_trades.clear()

                micro_snap = self.micro.update(spot, fresh_contracts, now, trades=trades_5s)
                if self._nday_skew_baseline is not None:
                    micro_snap["nday_skew_baseline"] = dict(self._nday_skew_baseline)
                et_min = str(micro_snap.get("et_time") or "")[:5]
                skew_to_save: tuple[str, str, str, dict[str, Any]] | None = None
                if micro_snap.get("available") and self.ticker == "SPX" and len(et_min) == 5 and et_min != self._last_skew_saved_minute:
                    skew_to_save = (self.ticker, self.session_date_et, et_min, dict(micro_snap))
                self.latest_micro_frame = micro_snap
                self._latest_micro_at = now
                self._latest_micro_session = self.session_date_et
                gen = {
                    "ts_utc": now.isoformat(),
                    "ts_sec": now.timestamp(),
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": trades_5s,
                }
                self.generations.append(gen)

                analytics = self._build_analytics()
                pulse = calculate_flow_pulse(list(self.generations), analytics, micro_state=self.micro)
                self.latest_pulse = pulse
                recorded = self.tracker.record(pulse)

        if skip_res:
            emitted_res = self._check_and_deliver_live_resonance(now)
            if emitted_res or (self.mode == "LIVE" and self.ticker != "SPX" and not self._manual_historical and self.bars_1m):
                self._broadcast("tick", self.get_state())
            return {"skipped": True, "mode": self.mode, "resonance_emitted": emitted_res}

        if skew_to_save is not None:
            tk_s, sess_s, min_s, snap_s = skew_to_save
            try:
                self.store.save_skew_minute(ticker=tk_s, session_date_et=sess_s, et_minute=min_s, point=snap_s)
                baseline = self.store.get_skew_nday_baseline(tk_s, min_s, exclude_session=sess_s)
                if baseline.get("rr25_mean") is not None and baseline.get("rr25_sd") and snap_s.get("rr25") is not None:
                    baseline["rr25_nday_z"] = round((float(snap_s["rr25"]) - float(baseline["rr25_mean"])) / float(baseline["rr25_sd"]), 2)
                with self._lock:
                    if self.ticker == tk_s and self.session_date_et == sess_s:
                        self._last_skew_saved_minute = min_s
                        self._nday_skew_baseline = dict(baseline)
                        self.latest_micro_frame["nday_skew_baseline"] = dict(baseline)
            except Exception as exc:
                with self._lock:
                    self.ws_status["last_error"] = f"Skew DB: {str(exc)[:100]}"

        emitted_res = self._check_and_deliver_live_resonance(now)

        if recorded is not None:
            self.store.save_event(recorded["event_id"], recorded["session_date_et"], "PULSE", recorded["ts_ms"], recorded)
        for sig in micro_snap.get("emitted_signals") or []:
            self.store.save_event(f"micro-{sig['id']}-{sig['ts_ms']}", self.session_date_et, "MICRO", sig["ts_ms"], sig)

        self._broadcast("tick", self.get_state())
        return {
            "pulse": pulse,
            "recorded": recorded,
            "micro_signals": micro_snap.get("emitted_signals") or [],
            "resonance_emitted": emitted_res,
        }

    def _ignition_for_day(self, day: str | None = None):
        target_day = day or self.session_date_et
        if self.ignition is None or self.ignition.day != target_day:
            self.ignition = pulse_ignition.Ignition(self.store, target_day)
        return self.ignition

    def _observe_ignition(
        self,
        now,
        bars,
        minute_side,
        *,
        sess: str | None = None,
        gex_live: dict[str, Any] | None = None,
        pulse: dict[str, Any] | None = None,
        recent_tape: Any = None,
        spot_ok: bool | None = None,
        micro_ok: bool | None = None,
    ):
        # Called under the frame lock. No historical, replay, or stale frame can send.
        eff_sess = sess or self.session_date_et
        eff_spot_ok = self._spot_is_fresh_locked(now) if spot_ok is None else bool(spot_ok)
        if (not self.enable_ignition or self.mode != "LIVE"
                or (sess is None and (self.ticker != "SPX" or self._manual_historical))
                or not eff_spot_ok
                or now.astimezone(ET).date().isoformat() != eff_sess):
            return
        cutoff = int(now.timestamp()) // 60 * 60
        eff_gex = self.gex_live if gex_live is None else gex_live
        source = _parse_ts(eff_gex.get("snapshot_at"))
        net = (eff_gex.get("summary") or {}).get("total_gex_usd")
        if (source is None or not 0 <= (now - source).total_seconds() <= 300
                or eff_gex.get("ticker") != "SPX"
                or source.astimezone(ET).date().isoformat() != eff_sess
                or net is None or not math.isfinite(float(net))
                or not eff_gex.get("strikes")
                or not all(bh.valid_bar(b) for b in bars[-7:])
                or [b["time"] for b in bars[-7:]] != list(range(cutoff-420, cutoff, 60))):
            return
        # Backfilled orders have no WS receipt. Never use them as a heartbeat.
        tape = self.recent_tape if recent_tape is None else recent_tape
        for tr in tape:
            stamp = _parse_ts(tr.get("ts_utc"))
            receipt = _parse_ts(tr.get("received_at"))
            if (tr.get("is_0dte") and stamp and receipt and stamp <= receipt <= now
                    and (now-stamp).total_seconds() <= 60):
                break
        else:
            return
        engine = self._ignition_for_day(eff_sess)
        eff_micro_ok = (
            (self._latest_micro_at == now and self._latest_micro_session == eff_sess
             and self.latest_micro_frame.get("available"))
            if micro_ok is None else bool(micro_ok)
        )
        eff_pulse = self.latest_pulse if pulse is None else pulse
        # Only consider a completed minute during the first 15 seconds after it closes.
        event = engine.observe(now, eff_pulse, eff_micro_ok, minute_side if now.second < 15 else None,
                               [b for b in bars if b["time"] >= engine.start.timestamp()])
        if event and self.ignition_discord:
            self.ignition_queue.put_nowait(event)

    def _send_ignition(self, event):
        now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        live_sess = self._live_session_date if self._manual_historical else self.session_date_et
        if (not self.ignition_discord or self.mode != "LIVE"
                or event["session_date_et"] != live_sess
                or not 0 <= now.timestamp() - event["ts_ms"]/1000 <= 30):
            return
        return deliver_strict(pulse_ignition.message(event), channel="pulse",
                              db_path=str(self.store.path.parent / "discord_events.sqlite3"))

    def ignition_sender(self, stop):
        while not stop.is_set():
            try:
                event = self.ignition_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                result = self._send_ignition(event)
                if result and result["status"] not in ("sent", "already_sent"):
                    print("Ignition delivery:", result["status"], file=sys.stderr)
            except Exception as exc:
                print("Ignition delivery:", type(exc).__name__, file=sys.stderr)

    def _check_and_deliver_live_resonance(self, now: datetime, *, force_spx_bg: bool = False) -> list[dict[str, Any]]:
        """Detect newly completed live 1m multi-indicator resonance bars and send Discord alerts."""
        now_sec = int(now.timestamp())
        cutoff_t = (now_sec - (now_sec % 60)) - 60  # strictly completed 1m bars only
        latest_sess = _latest_trading_date_et()
        with self._lock:
            if self.mode != "LIVE":
                return []
            if force_spx_bg:
                sess = self._live_session_date
                slot = self._live_states.get("SPX")
                if slot is None or slot.get("session_date_et") != sess or sess != latest_sess or not slot["bars_1m"]:
                    return []
                tk = "SPX"
                src_bars = slot["bars_1m"]
                last_saved_t = int(slot.get("last_saved_bar_time") or 0)
                bars_done = [b for b in src_bars if int(b["time"]) <= cutoff_t]
                bars_to_save = [b for b in bars_done if int(b["time"]) > last_saved_t]
                if bars_to_save:
                    slot["last_saved_bar_time"] = int(bars_to_save[-1]["time"])
                flow_1m = list(slot["flow_bars_1m"])
                orders_for_res = list(slot["cached_flow_orders"])
                if not orders_for_res and slot["generations"]:
                    orders_for_res = [tr for g in slot["generations"] for tr in (g.get("trades") or [])]
                gex_ref = slot["gex_live"]
                spot_ref = slot["spot"]
                spot_ts_ref = slot["last_spot_ts"]
                tracker_markers = list(slot["tracker"].markers)
                pulse_ref = slot["latest_pulse"]
                tape_ref = list(slot["recent_tape"])
                micro_ref = self._spx_bg_micro
                micro_frame_ref = self._spx_bg_latest_micro_frame
                micro_at_ref = self._spx_bg_latest_micro_at
                micro_sess_ref = self._spx_bg_latest_micro_session
            else:
                if not self.bars_1m or self.session_date_et != latest_sess:
                    return []
                tk = self.ticker
                sess = self.session_date_et
                bars_done = [b for b in self.bars_1m if int(b["time"]) <= cutoff_t]
                bars_to_save = [b for b in bars_done if int(b["time"]) > self._last_saved_bar_time]
                if bars_to_save:
                    self._last_saved_bar_time = int(bars_to_save[-1]["time"])
                flow_1m = list(self.flow_bars_1m)
                orders_for_res = list(self.cached_flow_orders)
                if not orders_for_res and self.generations:
                    orders_for_res = [tr for g in self.generations for tr in (g.get("trades") or [])]
                gex_ref = self.gex_live
                spot_ref = self.spot
                spot_ts_ref = self._last_spot_ts
                tracker_markers = list(self.tracker.markers)
                pulse_ref = self.latest_pulse
                tape_ref = list(self.recent_tape)
                micro_ref = self.micro if tk == "SPX" else None
                micro_frame_ref = self.latest_micro_frame
                micro_at_ref = self._latest_micro_at
                micro_sess_ref = self._latest_micro_session

            if len(bars_done) < 7:
                bars_pending_save = bars_to_save
                signals = []
                pending = []
                gex_diag = {}
            else:
                bars_pending_save = bars_to_save
                vwap = compute_vwap_bands(bars_done, flow_1m, is_index=(tk == "SPX"))
                gex_diag = compute_gex_diagnostics(gex_ref, spot_ref)
                micro_snap = micro_ref.snapshot() if micro_ref is not None else {"signals": []}
                minute_ignition = {} if self.enable_ignition and tk == "SPX" else None
                signals = compute_resonance_signals(
                    bars_done,
                    flow_orders=orders_for_res,
                    flow_bars_1m=flow_1m,
                    pulse_markers=tracker_markers,
                    vwap_series=vwap.get("series"),
                    gex_live=gex_ref,
                    micro_signals=micro_snap.get("signals"),
                    sibling_bars_1m=(self._fresh_sibling_locked(now) if tk == "SPX" else None),
                    minute_ignition=minute_ignition,
                )
                if minute_ignition is not None:
                    try:
                        if force_spx_bg:
                            bg_spot_ok = self._spot_is_fresh_for_locked(spot_ref, spot_ts_ref, sess, now)
                            bg_micro_ok = bool(micro_at_ref == now and micro_sess_ref == sess and micro_frame_ref.get("available"))
                            self._observe_ignition(
                                now,
                                bars_done,
                                minute_ignition.get(cutoff_t),
                                sess=sess,
                                gex_live=gex_ref,
                                pulse=pulse_ref,
                                recent_tape=tape_ref,
                                spot_ok=bg_spot_ok,
                                micro_ok=bg_micro_ok,
                            )
                        else:
                            self._observe_ignition(now, bars_done, minute_ignition.get(cutoff_t))
                    except Exception as exc:
                        self.ws_status["last_error"] = f"Ignition: {type(exc).__name__}"
                min_tier = self.discord_min_tier
                pending = []
                for r in signals:
                    t_bar = int(r["time"])
                    key = f"{tk}:{sess}:{t_bar}:{r['direction']}"
                    if int(r["tier"]) < min_tier:
                        continue
                    if tk == "SPX" and t_bar <= self._last_notified_res_time:
                        continue
                    if (now_sec - t_bar) > 360:
                        continue
                    if key in self._notified_res_keys:
                        continue
                    self._notified_res_keys.add(key)
                    if tk == "SPX":
                        self._last_notified_res_time = t_bar
                    pending.append(r)

        if bars_pending_save:
            self.store.save_bars_1m(sess, bars_pending_save, ticker=tk)

        for r in pending:
            ev_id = f"RES-{tk}-{sess}-{r['time']}-{r['direction']}"
            self.store.save_event(ev_id, sess, "RESONANCE", r["ts_ms"], r)
            if self.enable_discord and tk == "SPX":
                self._deliver_resonance_discord(r, ticker=tk, session_date_et=sess, gex_diag=gex_diag)
            if self.t3_book is not None and tk == "SPX" and int(r.get("tier") or 0) >= 3:
                with self._lock:
                    if force_spx_bg:
                        spot_fresh_now = self._spot_is_fresh_for_locked(spot_ref, spot_ts_ref, sess, now)
                        cur_micro_frame = self._spx_bg_latest_micro_frame
                        cur_micro_sess = self._spx_bg_latest_micro_session
                        cur_micro_at = self._spx_bg_latest_micro_at
                    else:
                        spot_fresh_now = self._spot_is_fresh_locked(now)
                        cur_micro_frame = self.latest_micro_frame
                        cur_micro_sess = self._latest_micro_session
                        cur_micro_at = self._latest_micro_at
                    latest_bar_ok = [int(b["time"]) for b in bars_done[-7:]] == list(
                        range(cutoff_t - 6 * 60, cutoff_t + 1, 60)
                    )
                    micro_ok = (
                        spot_fresh_now
                        and latest_bar_ok
                        and bool(cur_micro_frame.get("available"))
                        and cur_micro_sess == sess
                        and cur_micro_at is not None
                        and (now - cur_micro_at).total_seconds() <= 15.0
                    )
                    liq_shock = bool(micro_ok and cur_micro_frame.get("liq_withdrawal_shock"))
                def audit_t3(reason):
                    if self.archive_tap is None:
                        return
                    try:
                        decided = datetime.now(timezone.utc)
                        self.archive_tap.tap_decision(
                            audit_id="lab:"+ev_id, engine="pulse_t3", ticker="SPX",
                            session_date_et=sess, decided_at_utc=decided.isoformat(), status="T3_ENTRY_CHECK",
                            payload=dict(direction=r["direction"], tier=r["tier"], first_visible_at=now.isoformat(),
                                         stage=reason))
                    except Exception:
                        # Optional research must never interrupt the next signal.
                        pass
                if not (spot_fresh_now and latest_bar_ok):
                    audit_t3("stale spot/bar")
                    print(json.dumps({
                        "status": "T3_SHADOW_SKIPPED",
                        "reason": "SPX spot or 1m bar stale/missing",
                    }, ensure_ascii=False), flush=True)
                    continue
                sig_for_t3 = {
                    **r,
                    "liq_withdrawal_shock": liq_shock,
                    "liq_snapshot_available": micro_ok,
                }
                result = self._maybe_open_t3_shadow(
                    sig_for_t3,
                    session_date_et=sess,
                    now=now,
                    verify_live_freshness=True,
                )
                audit_t3("filled" if result else sig_for_t3.get("_lab_skip", "unknown"))
        return pending

    def _fetch_single_option_quote(self, symbol: str) -> dict[str, Any] | None:
        if self.client is None:
            return None
        try:
            resp = self.client.option_quotes([symbol])
        except Exception:
            return None
        if not isinstance(resp, dict) or (resp.get("_meta") or {}).get("stale"):
            return None
        data = resp.get("data", resp)
        if not isinstance(data, dict) or data.get("unavailable"):
            return None
        target = symbol.strip().upper()
        for q in data.get("quotes") or []:
            if isinstance(q, dict) and str(q.get("contract_symbol") or "").strip().upper() == target:
                return q
        return None

    def _get_live_option_quote_for_mark(self, symbol: str, now: datetime) -> dict[str, Any] | None:
        """Prefer fresh WS option quote (0 REST quota); fall back to REST if stale or absent."""
        target = symbol.strip().upper()
        with self._lock:
            q = self.quotes_by_symbol.get(target)
        if isinstance(q, dict):
            bid_val = q.get("bid")
            q_stamp = _parse_ts(q.get("quoted_at"))
            if (
                isinstance(bid_val, (int, float))
                and bid_val > 0
                and q_stamp is not None
                and (now - timedelta(seconds=25) <= q_stamp <= now + timedelta(seconds=5))
            ):
                ask_val = q.get("ask")
                return {
                    "contract_symbol": target,
                    "bid_usd": float(bid_val),
                    "ask_usd": ask_val,  # preserve invalid/crossed asks for ledger validation
                    "quoted_at": q_stamp.isoformat(),
                }
        return self._fetch_single_option_quote(target)

    def _current_atr_5m(self, bars_1m: list[dict[str, Any]] | None = None) -> float:
        candles = aggregate_5m_candles(self.bars_1m if bars_1m is None else bars_1m)
        if not candles:
            return 0.0
        window = candles[-min(14, len(candles)):]
        ranges = sorted(max(0.0, float(c["high"]) - float(c["low"])) for c in window)
        mid = len(ranges) // 2
        if len(ranges) % 2 == 1:
            return round(ranges[mid], 4)
        return round(0.5 * (ranges[mid - 1] + ranges[mid]), 4)

    def _sync_runtime_quota_locked(self) -> int | None:
        client_rem = getattr(self.client, "monthly_remaining", None) if self.client is not None else None
        if isinstance(client_rem, int) and not isinstance(client_rem, bool):
            self.quota_remaining = min(self.quota_remaining, client_rem) if self.quota_remaining is not None else client_rem
        if self.quota_remaining is not None and self.quota_remaining < self.PULSE_MIN_QUOTA_REMAINING:
            self.entries_allowed_by_quota = False
            self.startup_quota_error = f"monthly quota {self.quota_remaining} below minimum {self.PULSE_MIN_QUOTA_REMAINING}"
        return self.quota_remaining

    def _maybe_open_t3_shadow(
        self,
        res: dict[str, Any],
        *,
        session_date_et: str,
        now: datetime,
        now_fn: Callable[[], datetime] | None = None,
        verify_live_freshness: bool = False,
    ) -> dict[str, Any] | None:
        if self.t3_book is None or int(res.get("tier") or 0) < 3:
            return None
        with self._lock:
            rem = self._sync_runtime_quota_locked()
            if not self.entries_allowed_by_quota or (rem is not None and rem < self.PULSE_MIN_QUOTA_REMAINING):
                print(
                    json.dumps({"status": "T3_SHADOW_SKIPPED", "reason": self.startup_quota_error or "quota/discover guard active"}, ensure_ascii=False),
                    flush=True,
                )
                res["_lab_skip"] = "quota"
                return None
        if self.t3_book.open_position() is not None:
            res["_lab_skip"] = "occupied"
            return None
        clock = now.astimezone(ET).time()
        bounds = nyse_session_boundaries(
            now.astimezone(ET).date(),
            entry_end_default=(T3_ENTRY_END_ET.hour, T3_ENTRY_END_ET.minute),
            entry_lead_minutes=40,
            flat_default=(15, 40),
            flat_lead_minutes=20,
        )
        end_h, end_m = bounds["entry_end_hm"]
        if clock < T3_ENTRY_START_ET or clock > dt_time(end_h, end_m):
            res["_lab_skip"] = "entry_cutoff"
            return None
        effective_now_fn = now_fn if now_fn is not None else self.now_fn
        try:
            symbol, _strike, _right = select_atm_spxw_contract(
                float(res.get("price") or 0.0),
                session_date_et,
                str(res.get("direction") or ""),
            )
            quote = self._fetch_single_option_quote(symbol)
            post_now = effective_now_fn() if effective_now_fn is not None else now
            post_et = post_now.astimezone(ET)
            post_bounds = nyse_session_boundaries(
                post_et.date(),
                entry_end_default=(T3_ENTRY_END_ET.hour, T3_ENTRY_END_ET.minute),
                entry_lead_minutes=40,
                flat_default=(15, 40),
                flat_lead_minutes=20,
            )
            p_end_h, p_end_m = post_bounds["entry_end_hm"]
            if post_et.date().isoformat() != session_date_et or post_et.time() < T3_ENTRY_START_ET or post_et.time() > dt_time(p_end_h, p_end_m):
                print(json.dumps({"status": "T3_SHADOW_SKIPPED", "reason": "post-fetch entry window closed"}, ensure_ascii=False), flush=True)
                res["_lab_skip"] = "entry_cutoff"
                return None
            with self._lock:
                post_rem = self._sync_runtime_quota_locked()
                if not self.entries_allowed_by_quota or (post_rem is not None and post_rem < self.PULSE_MIN_QUOTA_REMAINING):
                    print(json.dumps({"status": "T3_SHADOW_SKIPPED", "reason": self.startup_quota_error or "post-fetch quota guard active"}, ensure_ascii=False), flush=True)
                    res["_lab_skip"] = "quota"
                    return None
                if verify_live_freshness:
                    post_sec = int(post_now.timestamp())
                    post_cutoff_t = (post_sec - (post_sec % 60)) - 60
                    post_spot_ok = self._spot_is_fresh_locked(post_now)
                    post_bar_ok = any(int(b["time"]) == post_cutoff_t for b in self.bars_1m)
                    post_micro_ok = (
                        bool(self.latest_micro_frame.get("available"))
                        and self._latest_micro_session == session_date_et
                        and self._latest_micro_at is not None
                        and (post_now - self._latest_micro_at).total_seconds() <= 15.0
                    )
                    if not (post_spot_ok and post_bar_ok and post_micro_ok):
                        print(json.dumps({"status": "T3_SHADOW_SKIPPED", "reason": "post-fetch spot/bar/micro stale"}, ensure_ascii=False), flush=True)
                        res["_lab_skip"] = "stale spot/bar"
                        return None
            # Protect candidate contract BEFORE opening to close the 0-5s pre-refresh window.
            cand_sym = str((quote or {}).get("contract_symbol") or (quote or {}).get("symbol") or "").strip().upper()
            if cand_sym:
                self._register_immediate_protection(cand_sym, ttl_seconds=60.0)
            opened = self.t3_book.open_from_signal(
                res,
                quote,
                post_now,
                session_date_et=session_date_et,
                ticker="SPX",
                atr_5m=self._current_atr_5m(),
            )
            self._t3_open_symbol = str(opened.get("contract_symbol") or "").strip().upper() or None
            if self._t3_open_symbol:
                self._register_immediate_protection(self._t3_open_symbol, ttl_seconds=60.0)
        except (PulseT3BookError, ValueError, KeyError, TypeError) as exc:
            print(json.dumps({"status": "T3_SHADOW_SKIPPED", "reason": str(exc)}, ensure_ascii=False), flush=True)
            res["_lab_skip"] = str(exc)[:120]
            return None
        self._last_t3_mark_at = post_now
        print(json.dumps(opened, ensure_ascii=False), flush=True)
        if self.enable_discord:
            right_cn = "Call" if opened["right"] == "C" else "Put"
            side_icon = "🟢" if opened["direction"] == "BULL" else "🔴"
            payload = {
                "event_type": "shadow_open",
                "title_prefix": f"Pulse T{opened['tier']} 0DTE 买方",
                "signal_id": f"{opened['simulation_id']}-t3-open",
                "session_date_et": session_date_et,
                "strategy_version": opened.get("strategy_version"),
                "data_at": post_now.isoformat(),
                "ticker": "SPX",
                "direction": f"{opened['direction']}（买 {right_cn}）",
                "contract": f"{opened['contract_symbol']} × {opened['quantity']}",
                "entry_price": f"${opened['entry_price']:.2f}",
                "score": f"T{opened['tier']}｜VWAP {opened['z_vwap']:+.2f}σ｜现价 {opened['entry_spot']:.2f}",
                "reason": f"{opened['tags_label']}｜本地模拟 · 非券商订单",
                "embed_username": "Nightwatch 多指标点火观察台",
                "embed_color": 0x22C55E if opened["direction"] == "BULL" else 0xEF4444,
                "embed_title": f"{side_icon} [T{opened['tier']}] 模拟买入 {opened['contract_symbol']} @ ${opened['entry_price']:.2f}",
                "embed_footer": f"{opened['simulation_id']} · 本地模拟（非券商订单）",
            }
            try:
                db_file = str(self.store.path.parent / "discord_events.sqlite3")
                deliver_event(payload, db_path=db_file, channel="pulse")
            except Exception as exc:
                print(
                    json.dumps(
                        {
                            "status": "T3_OPEN_DISCORD_FAILED",
                            "simulation_id": opened.get("simulation_id"),
                            "error": f"{type(exc).__name__}: {exc}",
                        },
                        ensure_ascii=False,
                    ),
                    file=sys.stderr,
                )
        return opened

    def maybe_mark_t3_shadow(
        self,
        now: datetime,
        *,
        now_fn: Callable[[], datetime] | None = None,
    ) -> dict[str, Any] | None:
        if self.t3_book is None:
            return None
        with self._t3_mark_lock:
            open_pos = self.t3_book.open_position()
            if open_pos is None:
                return None
            if self._last_t3_mark_at is not None and (now - self._last_t3_mark_at).total_seconds() < 15.0:
                return None
            self._last_t3_mark_at = now
            sym = str(open_pos["contract_symbol"])
            quote = self._get_live_option_quote_for_mark(sym, now)
            effective_now_fn = now_fn if now_fn is not None else self.now_fn
            mark_now = effective_now_fn() if effective_now_fn is not None else now
            self._last_t3_mark_at = mark_now
            with self._lock:
                pos_tk = str(open_pos["ticker"]).strip().upper()
                pos_sess = str(open_pos["session_date_et"]).strip()
                if pos_tk == "SPX":
                    spx_sess, spx_spot, spx_last_ts, spx_bars = self._get_live_spx_context_locked()
                    ctx_ok = (spx_sess == pos_sess)
                    spot_fresh = self._spot_is_fresh_for_locked(spx_spot, spx_last_ts, spx_sess, mark_now, max_age_sec=60.0)
                    spot_for_mark = spx_spot if (ctx_ok and spot_fresh) else None
                    atr_for_mark = self._current_atr_5m(spx_bars) if (ctx_ok and spot_fresh) else 0.0
                    spot_ts_for_mark = spx_last_ts if (ctx_ok and spot_fresh) else None
                else:
                    ctx_ok = (self.ticker == pos_tk and self.session_date_et == pos_sess)
                    spot_fresh = self._spot_is_fresh_locked(mark_now, max_age_sec=60.0)
                    spot_for_mark = self.spot if (ctx_ok and spot_fresh) else None
                    atr_for_mark = self._current_atr_5m() if (ctx_ok and spot_fresh) else 0.0
                    spot_ts_for_mark = self._last_spot_ts if (ctx_ok and spot_fresh) else None
            ev = self.t3_book.mark_open_position(
                quote,
                spot_for_mark,
                mark_now,
                atr_5m=atr_for_mark,
                spot_at=spot_ts_for_mark,
            )
        if ev is None:
            return None
        status = ev.get("status")
        if status == "SHADOW_CLOSE":
            self._t3_open_symbol = None
            self._t3_wide_hold_tracker.clear(str(ev["simulation_id"]))
            closed_sym = str(ev.get("contract_symbol") or "").strip().upper()
            if closed_sym:
                self._register_immediate_protection(closed_sym, ttl_seconds=1815.0)
            print(json.dumps(ev, ensure_ascii=False), flush=True)
            if self.enable_discord:
                pnl = float(ev["realized_pnl_usd"])
                icon = "✅" if pnl >= 0 else "❌"
                payload = {
                    "event_type": "shadow_close",
                    "title_prefix": f"Pulse T{ev['tier']} 0DTE 买方",
                    "signal_id": f"{ev['simulation_id']}-t3-close",
                    "session_date_et": ev["session_date_et"],
                    "data_at": now.isoformat(),
                    "ticker": "SPX",
                    "direction": ev["direction"],
                    "contract": f"{ev['contract_symbol']} × {ev['quantity']}",
                    "entry_price": f"${ev['entry_price']:.2f}",
                    "exit_price": f"${ev['exit_price']:.2f}",
                    "roi_pct": f"{ev['roi_pct']:+.2f}%",
                    "realized_pnl_usd": pnl,
                    "reason": f"退出原因：{ev['reason']}（持仓 {ev['held_minutes']}m｜峰值 {ev['peak_roi_pct']:+.1f}%）｜本地模拟 · 非券商订单",
                    "embed_username": "Nightwatch 多指标点火观察台",
                    "embed_color": 0x22C55E if pnl >= 0 else 0xEF4444,
                    "embed_title": f"{icon} [T{ev['tier']}] 模拟平仓 {ev['contract_symbol']}｜{pnl:+.2f} ({ev['roi_pct']:+.2f}%)",
                    "embed_footer": f"{ev['simulation_id']} · 本地模拟（非券商订单）",
                }
                try:
                    db_file = str(self.store.path.parent / "discord_events.sqlite3")
                    deliver_event(payload, db_path=db_file, channel="pulse")
                except Exception as exc:
                    print(
                        json.dumps(
                            {
                                "status": "T3_CLOSE_DISCORD_FAILED",
                                "simulation_id": ev.get("simulation_id"),
                                "error": f"{type(exc).__name__}: {exc}",
                            },
                            ensure_ascii=False,
                        ),
                        file=sys.stderr,
                    )
        elif status == "SHADOW_HOLD":
            sim_id = str(ev.get("simulation_id") or "")
            wh_event = self._t3_wide_hold_tracker.observe(
                sim_id,
                now,
                is_wide_hold=(ev.get("hold_reason") == "HOLD_STOPS_ON_HOLD"),
                ticker=str(ev.get("ticker") or "SPX"),
                contract=str(ev.get("contract_symbol") or ""),
                bid=ev.get("bid_usd"),
                ask=ev.get("ask_usd"),
                roi_pct=ev.get("roi_pct"),
            )
            if self.enable_discord and wh_event:
                try:
                    db_file = str(self.store.path.parent / "discord_events.sqlite3")
                    deliver_event(wh_event, db_path=db_file, channel="ops")
                    if wh_event.get("event_type") == "fault":
                        self._t3_wide_hold_tracker.mark_notified(sim_id, now)
                except Exception as exc:
                    print(
                        json.dumps(
                            {
                                "status": "T3_WIDE_HOLD_DISCORD_FAILED",
                                "simulation_id": sim_id,
                                "error": f"{type(exc).__name__}: {exc}",
                            },
                            ensure_ascii=False,
                        ),
                        file=sys.stderr,
                    )
        elif status == "SHADOW_URGENT_REVIEW":
            print(json.dumps(ev, ensure_ascii=False), flush=True)
            if self.enable_discord and (
                self._last_t3_urgent_at is None or (now - self._last_t3_urgent_at).total_seconds() >= 300.0
            ):
                sess = str(open_pos["session_date_et"])
                payload = {
                    "event_type": "fault",
                    "title_prefix": "Pulse T3+ 0DTE 模拟盘",
                    "signal_id": f"{ev['simulation_id']}-urgent-{int(now.timestamp()) // 300}",
                    "session_date_et": sess,
                    "ticker": "SPX",
                    "reason": f"{ev['contract_symbol']} 盯市报价异常（{ev['reason']}），本地仓位保持 OPEN",
                    "embed_username": "Nightwatch 多指标点火观察台",
                }
                try:
                    db_file = str(self.store.path.parent / "discord_events.sqlite3")
                    deliver_event(payload, db_path=db_file, channel="ops")
                    self._last_t3_urgent_at = now
                except Exception as exc:
                    print(
                        json.dumps(
                            {
                                "status": "T3_URGENT_DISCORD_FAILED",
                                "simulation_id": ev.get("simulation_id"),
                                "error": f"{type(exc).__name__}: {exc}",
                            },
                            ensure_ascii=False,
                        ),
                        file=sys.stderr,
                    )
        return ev

    def get_t3_shadow_status(self) -> dict[str, Any]:
        if self.t3_book is None:
            return {"enabled": False, "open_position": None, "today": None, "cumulative": None}
        return {
            "enabled": True,
            "open_position": self.t3_book.open_position(),
            "today": self.t3_book.summary(self.session_date_et),
            "cumulative": self.t3_book.summary(),
        }

    def publish_t3_daily_report(self, session_date_et: str) -> str | None:
        if self.t3_book is None or not self.enable_discord:
            return None
        today = self.t3_book.summary(session_date_et)
        cum = self.t3_book.summary()
        payload = {
            "event_type": "report",
            "title_prefix": "Pulse T3+ 0DTE 模拟盘",
            "signal_id": f"pulse-t3-close-{session_date_et}",
            "session_date_et": session_date_et,
            "session_summary": format_t3_summary_text(today),
            "cumulative_summary": format_t3_summary_text(cum),
            "quota_remaining": self.quota_remaining,
            "embed_username": "Nightwatch 多指标点火观察台",
            "embed_footer": f"Pulse T3+ 本地模拟 · 非券商订单 · {session_date_et}",
        }
        try:
            db_file = str(self.store.path.parent / "discord_events.sqlite3")
            return deliver_event(payload, db_path=db_file, channel="report")
        except Exception:
            return None

    def _deliver_resonance_discord(
        self,
        res: dict[str, Any],
        *,
        ticker: str,
        session_date_et: str,
        gex_diag: dict[str, Any],
    ) -> str | None:
        stars = "★" * min(4, int(res["tier"]))
        icon, side = ("🟢", "多头") if res["direction"] == "BULL" else ("🔴", "空头")
        conditions = re.sub(r"⚡(?=(中继|多头|空头)点火)", "◇", res["label"])
        struct = gex_diag.get("structure_label") if gex_diag.get("available") else "GEX观察"
        sig_id = f"RES-{ticker}-{session_date_et}-{res['time']}-{res['direction']}"
        ts_iso = datetime.fromtimestamp(int(res["time"]), tz=timezone.utc).isoformat()
        payload = {
            "event_type": "signal",
            "title_prefix": f"V1 共振 · {ticker}",
            "signal_id": sig_id,
            "session_date_et": session_date_et,
            "data_at": ts_iso,
            "ticker": ticker,
            "direction": res["direction"],
            "score": f"T{res['tier']} 共振｜现价 {res['price']:.2f}｜VWAP {res['z_vwap']:+.2f}σ",
            "reason": f"{conditions}｜{struct}｜{SAFETY_TEXT}",
            "embed_username": "Nightwatch 多指标点火观察台",
            "embed_color": 0x22C55E if res["direction"] == "BULL" else 0xEF4444,
            "embed_title": f"【V1 共振】{icon} {ticker} {side} · T{res['tier']} {stars}",
            "embed_fields": [
                {"name": "现价 · 时间", "value": f"{res['price']:.2f} ｜ {res['et_time']} ET"},
                {"name": "共振条件", "value": conditions},
                {"name": "VWAP", "value": f"{res['z_vwap']:+.2f}σ", "inline": True},
                {"name": "GEX", "value": struct or "暂无", "inline": True},
            ],
            "embed_footer": f"{sig_id} · 交易日 {session_date_et} · {SAFETY_TEXT}",
        }
        try:
            db_file = str(self.store.path.parent / "discord_events.sqlite3")
            return deliver_event(payload, db_path=db_file, channel="pulse")
        except Exception:
            return None

    def _build_analytics(self) -> dict[str, Any]:
        gex = self.gex_live or {}
        summary = gex.get("summary") or {}
        net_gex = float(summary.get("total_gex_usd") or 0.0)
        strikes = gex.get("strikes") or []
        top3 = [float(s["strike_usd"]) for s in strikes[:3] if s.get("strike_usd") is not None]
        return {
            "ticker": self.ticker,
            "full_tape_active": True,
            "net_gex": net_gex,
            "short_gamma": net_gex < 0.0,
            "top3_nodes": top3,
        }

    def _deliver_pulse_discord(self, ev: dict[str, Any], pulse: dict[str, Any]) -> None:
        gates = (pulse.get("gates") or {}).get("lead") or {}
        payload = {
            "event_type": "signal",
            "title_prefix": f"{self.ticker} 点火脉冲",
            "signal_id": ev["event_id"],
            "session_date_et": ev["session_date_et"],
            "data_at": ev["ts_utc"],
            "ticker": self.ticker,
            "direction": ev["direction"],
            "score": f"{ev['lead_score']} 分（分差 {ev['margin']}｜G1:{gates.get('g1')} G2:{gates.get('g2')} G3:{gates.get('g3')} G4:{gates.get('g4')}）",
            "reason": f"{ev['label']}｜{ev['resonance_tier']}｜现价 {ev['spot']:.2f}｜{SAFETY_TEXT}",
            "embed_username": "Nightwatch 多指标点火观察台",
            "embed_color": 0x22C55E if ev["direction"] == "BULL" else 0xEF4444,
            "embed_title": f"{ev['label']} ({self.ticker}) @ {ev['spot']:.2f}（{ev['lead_score']}分）",
            "embed_footer": f"{ev['event_id']} · 交易日 {ev['session_date_et']} · {SAFETY_TEXT}",
        }
        try:
            deliver_event(payload, channel="pulse")
        except Exception:
            pass

    # ---------- Synthetic Causal Demo / Replay ----------

    def run_demo_replay(self) -> dict[str, Any]:
        """Generate a realistic causal SPX 0DTE replay covering Ignition, Reversal, & Micro signals."""
        from spx_microstructure import _bsm_forward

        with self._lock:
            if self.mode == "LIVE":
                self._live_backup = {
                    "session_date_et": self.session_date_et,
                    "spot": self.spot,
                    "bars_1m": list(self.bars_1m),
                    "flow_bars_1m": list(self.flow_bars_1m),
                    "gex_live": dict(self.gex_live),
                    "cached_flow_orders": list(self.cached_flow_orders),
                    "cached_resonance_signals": list(self._cached_resonance_signals),
                    "cached_micro_signals": list(self._cached_micro_signals),
                }
            self.mode = "DEMO"
            if self.radar is not None:
                self.radar.reset()
            sess = _latest_trading_date_et()
            self.session_date_et = sess
            if self.tail_observer is not None:
                try:
                    self.tail_observer.on_context_change(mode="DEMO", ticker=self.ticker, session_date_et=sess)
                except Exception:
                    pass
            self.bars_1m = []
            self.flow_bars_1m = []
            self.recent_tape.clear()
            self.generations.clear()
            self.cached_flow_orders = []
            self._cached_resonance_signals = []
            self._cached_micro_signals = []
            self.micro.reset(sess)
            self.tracker.reset(sess)

            # Build ~75 minutes of causal 5s frames from 14:40 ET -> 15:55 ET
            start_et = datetime.fromisoformat(f"{sess}T14:40:00").replace(tzinfo=ET)
            close_h, close_m = nyse_close_hm(date.fromisoformat(sess))
            if close_h < 16:
                start_et = datetime.fromisoformat(f"{sess}T11:40:00").replace(tzinfo=ET)
            start_utc = start_et.astimezone(timezone.utc)

            # Phase trajectory (15-min setup -> dip+VolCrush reversal -> rally ignition -> tail rich-calls top + put overtake bear)
            steps = 75 * 12  # 900 5s steps
            base_spot = 7406.0
            self.gex_live = {
                "ticker": "SPX",
                "session_date_et": sess,
                "spot_usd": 7416.0,
                "strikes": [
                    {"strike_usd": 7410, "net_gex_usd": -240_000_000, "node_type": "king", "rank": 1, "relative_strength": 1.0},
                    {"strike_usd": 7420, "net_gex_usd": 180_000_000, "node_type": "gatekeeper", "rank": 2, "relative_strength": 0.75},
                    {"strike_usd": 7400, "net_gex_usd": -120_000_000, "node_type": None, "rank": 3, "relative_strength": 0.50},
                ],
                "summary": {
                    "total_gex_usd": -155_000_000,
                    "king_strike_usd": 7410,
                    "gamma_flip_usd": 7414.5,
                    "call_wall_strike_usd": 7420,
                    "put_wall_strike_usd": 7400,
                    "major_positive_strike_usd": 7420,
                    "major_negative_strike_usd": 7410,
                },
            }

            bars_map: dict[int, dict[str, Any]] = {}
            flow_map: dict[int, dict[str, Any]] = {}
            pulse: dict[str, Any] = {"state": "WARMING"}

            for idx in range(steps):
                t_utc = start_utc + timedelta(seconds=5 * idx)
                t_sec = t_utc.timestamp()
                m_idx = idx / 12.0  # minutes elapsed (0..75)

                # Deterministic price path with sharp dip, reversal, rally ignition, and tail top
                if m_idx < 15.0:
                    spot = base_spot - 0.55 * m_idx + 0.6 * math.sin(idx * 0.17)
                elif m_idx < 25.0:
                    # Drop down to ~7395 then VolCrush bounce
                    if m_idx < 21.0:
                        spot = 7398.0 - 1.2 * (m_idx - 15.0)
                    else:
                        spot = 7390.8 + 1.8 * (m_idx - 21.0)
                elif m_idx < 50.0:
                    # Rally ignition through 7410..7421
                    spot = 7398.0 + 0.92 * (m_idx - 25.0) + 0.5 * math.sin(idx * 0.21)
                elif m_idx < 60.0:
                    # Extended high choppy top ~7421 -> 7423
                    spot = 7421.0 + 0.22 * (m_idx - 50.0) + 0.4 * math.sin(idx * 0.25)
                else:
                    # Tail reversal down 7423 -> 7408
                    spot = 7423.2 - 1.05 * (m_idx - 60.0) + 0.4 * math.cos(idx * 0.19)

                spot = round(spot, 2)
                t1m = int(t_sec) - (int(t_sec) % 60)
                if t1m not in bars_map:
                    bars_map[t1m] = {"time": t1m, "open": spot, "high": spot, "low": spot, "close": spot}
                else:
                    b = bars_map[t1m]
                    b["high"] = max(b["high"], spot)
                    b["low"] = min(b["low"], spot)
                    b["close"] = spot

                # Option chain synthesis with controlled VolCrush / Late Rich Calls / Put Overtake shapes
                tau_yr = max(60.0, (steps - idx) * 5.0 + 300.0) / (365.0 * 86400.0)
                base_atm = 0.145
                if 18.0 <= m_idx < 21.0:
                    base_atm = 0.165  # vol spike on drop
                elif 21.0 <= m_idx < 26.0:
                    base_atm = 0.140  # sharp vol crush on bounce

                contracts: list[dict[str, Any]] = []
                center_k = int(round(spot / 5.0) * 5)
                for off in range(-40, 45, 5):
                    k = float(center_k + off)
                    for right in ("C", "P"):
                        dist = (k - spot) / spot
                        # Default balanced skew
                        iv = base_atm + max(0.0, -dist * 2.2 if right == "P" else dist * 1.1)
                        if m_idx >= 48.0 and m_idx < 56.0 and right == "C" and k > spot:
                            iv += 0.045  # Rich calls into tail rally -> late_rich_calls_top
                        if m_idx >= 56.0 and right == "P" and k < spot:
                            iv += 0.055  # Put flex overtakes bear
                        if 20.5 <= m_idx <= 25.0 and right == "C" and k > spot:
                            iv += 0.015  # RR25 repair
                        mid, _, _ = _bsm_forward(spot, k, tau_yr, iv, right)
                        half_sp = 0.15 if abs(off) <= 15 else 0.30
                        bid = max(0.05, round(mid - half_sp, 2))
                        ask = round(mid + half_sp, 2)
                        contracts.append({
                            "right": right, "strike": k, "bid": bid, "ask": ask,
                            "bid_size": 25 if abs(off) <= 15 else 12,
                            "ask_size": 25 if abs(off) <= 15 else 12,
                        })

                trades_5s: list[dict[str, Any]] = []
                if 21.0 <= m_idx <= 25.5:
                    # Bull fast pivot reversal + sweeps
                    for s_off in (0, 5, 10):
                        trades_5s.append({"right": "C", "strike": float(center_k + s_off), "side": "AA", "premium_usd": 65_000.0, "contracts": 110, "has_sweep": True, "ts_utc": t_utc.isoformat(), "near_wall": True})
                    trades_5s.append({"right": "P", "strike": float(center_k - 5), "side": "B", "premium_usd": 48_000.0, "contracts": 80, "has_sweep": True, "ts_utc": t_utc.isoformat(), "near_wall": True})
                elif 30.0 <= m_idx <= 38.0:
                    # Bull trend ignition sweeps
                    for s_off in (0, 5, 10, 15):
                        trades_5s.append({"right": "C", "strike": float(center_k + s_off), "side": "AA", "premium_usd": 58_000.0, "contracts": 95, "has_sweep": True, "ts_utc": t_utc.isoformat(), "near_wall": True})
                elif 56.0 <= m_idx <= 67.0:
                    # Bear reversal / ignition
                    for s_off in (0, -5, -10):
                        trades_5s.append({"right": "P", "strike": float(center_k + s_off), "side": "AA", "premium_usd": 70_000.0, "contracts": 120, "has_sweep": True, "ts_utc": t_utc.isoformat(), "near_wall": True})
                    trades_5s.append({"right": "C", "strike": float(center_k + 5), "side": "BB", "premium_usd": 52_000.0, "contracts": 85, "has_sweep": True, "ts_utc": t_utc.isoformat(), "near_wall": True})
                else:
                    # Balanced ambient background flow
                    trades_5s.append({"right": "C", "strike": float(center_k + 5), "side": "A", "premium_usd": 12_000.0, "contracts": 20, "has_sweep": False, "ts_utc": t_utc.isoformat()})
                    trades_5s.append({"right": "P", "strike": float(center_k - 5), "side": "A", "premium_usd": 11_000.0, "contracts": 18, "has_sweep": False, "ts_utc": t_utc.isoformat()})

                if t1m not in flow_map:
                    flow_map[t1m] = {"time": t1m, "call_premium_usd": 0.0, "put_premium_usd": 0.0}
                for tr in trades_5s:
                    if tr["right"] == "C":
                        flow_map[t1m]["call_premium_usd"] += tr["premium_usd"]
                    else:
                        flow_map[t1m]["put_premium_usd"] += tr["premium_usd"]

                self.latest_micro_frame = self.micro.update(spot, contracts, t_utc, trades=trades_5s)
                self.generations.append({
                    "ts_utc": t_utc.isoformat(),
                    "ts_sec": t_sec,
                    "spot": spot,
                    "full_tape_active": True,
                    "trades": trades_5s,
                })
                an = self._build_analytics()
                # Use sliding 15m anchor so reversal/ignition paths behave realistically
                anchor_idx = max(0, len(self.generations) - 180)
                an["anchor_spot"] = self.generations[anchor_idx]["spot"]
                pulse = calculate_flow_pulse(list(self.generations), an, micro_state=self.micro)
                self.latest_pulse = pulse
                self.tracker.record(pulse)

            self.bars_1m = [bars_map[k] for k in sorted(bars_map)]
            self.flow_bars_1m = [flow_map[k] for k in sorted(flow_map)]
            self.spot = self.bars_1m[-1]["close"] if self.bars_1m else None
            self.gex_live["spot_usd"] = self.spot
            for tr in reversed(trades_5s):
                self.recent_tape.appendleft({**tr, "contract_symbol": f"SPXW{sess[2:].replace('-', '')}{tr['right']}{int(tr['strike']*1000):08d}", "et_time": datetime.fromisoformat(tr["ts_utc"]).astimezone(ET).strftime("%H:%M:%S"), "is_0dte": True})

        state = self.get_state()
        self._broadcast("state_full", state)
        return state

    def reset_to_live(self) -> dict[str, Any]:
        with self._lock:
            self.mode = "LIVE"
            self.ticker = "SPX"
            self.micro = MicrostructureEngine(is_index=True)
            self.generations.clear()
            self.cached_flow_orders = []
            self.tracker.reset(self.session_date_et)
            self.latest_pulse = {"state": "WARMING", "reason": "awaiting_live_frames", "safety": SAFETY_TEXT, "safety_code": OBSERVATION_SAFETY}
            self.latest_micro_frame = {"available": False, "status": "等待实时帧", "safety": SAFETY_TEXT}
            if self._live_backup:
                self.session_date_et = self._live_backup["session_date_et"]
                self.spot = self._live_backup["spot"]
                self.bars_1m = list(self._live_backup["bars_1m"])
                self.flow_bars_1m = list(self._live_backup["flow_bars_1m"])
                self.gex_live = dict(self._live_backup["gex_live"])
                self.cached_flow_orders = list(self._live_backup.get("cached_flow_orders") or [])
                self._cached_resonance_signals = list(self._live_backup.get("cached_resonance_signals") or [])
                self._cached_micro_signals = list(self._live_backup.get("cached_micro_signals") or [])
                self._live_backup = None
        self._seed_resonance_cursor()
        if self.tail_observer is not None:
            try:
                self.tail_observer.on_context_change(mode=self.mode, ticker=self.ticker, session_date_et=self.session_date_et)
            except Exception:
                pass
        state = self.get_state()
        self._broadcast("state_full", state)
        return state

    # ---------- State snapshot & SSE broadcast ----------

    def tap_research(self, event):
        # The tail path has priority and its own failure boundary.
        if self.tail_observer is not None:
            try:
                self.tail_observer.ingest_raw_event(event)
            except Exception:
                pass
        worker = self.radar
        if worker and self.mode == "LIVE":
            worker.ingest(event)

    def radar_now(self):
        worker = self.radar
        if (worker is None or self.mode != "LIVE" or self._manual_historical
                or self.ticker != "SPX" or worker.day != self.session_date_et):
            return None
        report = worker.latest
        if report.get("as_of"):
            now = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
            # A closed snapshot is intentionally frozen at the session cutoff.
            age = (now - radar_store.utc(report["as_of"])).total_seconds()
            if age < 0 or (age > 3 and report.get("status") != "CLOSED"):
                return {"status": "STALE", "reason": "WRITER_DELAY"}
        return report

    def _active_flow_orders_locked(self) -> list[dict[str, Any]]:
        if self.cached_flow_orders:
            return list(self.cached_flow_orders)
        if self.generations:
            return [tr for g in self.generations for tr in (g.get("trades") or [])]
        return []

    def _get_watchlist_spots_locked(self, now_dt: datetime) -> list[dict[str, Any]]:
        """Return strictly in-memory spots for the compact multi-ticker HUD without scaling across symbols."""
        hud_order: list[str] = ["SPX", "SPY", "QQQ", "IWM"]
        if self.ticker and self.ticker not in hud_order:
            hud_order.append(self.ticker)

        is_live_session = (self.mode == "LIVE" and not self._manual_historical)
        sess = self.session_date_et
        out: list[dict[str, Any]] = []

        for sym in hud_order:
            px: float | None = None
            ts_ref: datetime | None = None
            if sym == self.ticker:
                if isinstance(self.spot, (int, float)) and not isinstance(self.spot, bool) and math.isfinite(self.spot) and self.spot > 0:
                    px = float(self.spot)
                    ts_ref = self._last_spot_ts
                elif self.bars_1m:
                    try:
                        c = float(self.bars_1m[-1]["close"])
                        if math.isfinite(c) and c > 0:
                            px = c
                    except (KeyError, TypeError, ValueError):
                        px = None
            elif sym == "QQQ" and is_live_session and self.sibling_bars_1m:
                try:
                    c = float(self.sibling_bars_1m[-1]["close"])
                    if math.isfinite(c) and c > 0:
                        px = c
                        ts_ref = self._last_sibling_ts
                except (KeyError, TypeError, ValueError):
                    px = None

            if px is None and is_live_session:
                slot = self._live_states.get(sym)
                if slot and slot.get("session_date_et") == sess:
                    sp = slot.get("spot")
                    if isinstance(sp, (int, float)) and not isinstance(sp, bool) and math.isfinite(sp) and sp > 0:
                        px = float(sp)
                        ts_ref = slot.get("last_spot_ts")
                    elif slot.get("bars_1m"):
                        try:
                            c = float(slot["bars_1m"][-1]["close"])
                            if math.isfinite(c) and c > 0:
                                px = c
                                ts_ref = slot.get("last_spot_ts")
                        except (KeyError, TypeError, ValueError):
                            px = None

            if px is None:
                continue
            age_sec: float | None = None
            if ts_ref is not None:
                age_sec = max(0.0, (now_dt - ts_ref).total_seconds())
            fresh = (age_sec is not None and age_sec <= 60.0) if is_live_session else True
            out.append({
                "ticker": sym,
                "price": round(px, 2),
                "fresh": fresh,
                "age_sec": round(age_sec, 1) if age_sec is not None else None,
                "active": sym == self.ticker,
            })
        return out

    def get_flow_overview(
        self,
        *,
        window: str = "5m",
        min_prem: float = 10000.0,
        right_filter: str = "ALL",
        direction: str = "ALL",
        only_0dte: bool = False,
        only_sweep: bool = False,
    ) -> dict[str, Any]:
        """Compute right-sidebar 大单全景 payload strictly from in-memory orders (0 REST calls)."""
        now_dt = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        with self._lock:
            orders = self._active_flow_orders_locked()
            spot = self.spot
            tk = self.ticker
            sess = self.session_date_et
            gex_live = dict(self.gex_live)
            mode = self.mode
            manual_hist = self._manual_historical
            ws_flow_status = self.ws_status.get("flow_ws")
        is_hist = manual_hist or (sess != _latest_trading_date_et())
        anchor_mode = "AUTO" if (mode == "LIVE" and not is_hist) else "LAST_ORDER"
        overview = compute_flow_overview(
            orders,
            spot=spot,
            ticker=tk,
            session_date_et=sess,
            gex_live=gex_live,
            window=window,
            min_prem=min_prem,
            right_filter=right_filter,
            direction=direction,
            only_0dte=only_0dte,
            only_sweep=only_sweep,
            now_utc=now_dt,
            anchor_mode=anchor_mode,
        )
        overview.update({
            "ticker": tk,
            "session_date_et": sess,
            "mode": mode,
            "is_historical": is_hist,
            "ws_flow_status": ws_flow_status,
        })
        return overview

    def get_state(self) -> dict[str, Any]:
        now_dt = self.now_fn() if self.now_fn else datetime.now(timezone.utc)
        with self._lock:
            tk = self.ticker
            is_spx = tk == "SPX"
            bars_1m = list(self.bars_1m[-390:])
            bars_5m = aggregate_candles(bars_1m, 300)
            bars_15m = aggregate_candles(bars_1m, 900)
            bars_1d = list(self.bars_1d[-120:])
            flow_1m = list(self.flow_bars_1m[-500:])
            vwap = compute_vwap_bands(
                bars_1m, flow_1m, is_index=is_spx, session_date_et=self.session_date_et, rth_only=True
            )
            rth_regime_pack = compute_rth_regime_state(
                bars_1m,
                vwap_series=vwap.get("series"),
                bars_1d=bars_1d,
                gex_live=self.gex_live,
                session_date_et=self.session_date_et,
                is_index=is_spx,
                is_nq_like=(tk in ("QQQ", "NDX", "NQ")),
            )
            ict = compute_ict_overlays(bars_1m, prev_close=self.prev_close, session_date_et=self.session_date_et)
            intraday_refs = compute_intraday_refs(bars_1m, session_date_et=self.session_date_et)
            gex_diag = compute_gex_diagnostics(self.gex_live, self.spot)
            flow_cum = compute_cumulative_flow(flow_1m, step_sec=60)
            watchlist_spots = self._get_watchlist_spots_locked(now_dt)
            micro_snap = self.micro.snapshot()
            if self._cached_micro_signals:
                live_micro = list(micro_snap.get("signals") or [])
                seen_micro = {(s.get("id"), s.get("ts_ms")) for s in live_micro}
                merged_micro = [s for s in self._cached_micro_signals if (s.get("id"), s.get("ts_ms")) not in seen_micro] + live_micro
                merged_micro.sort(key=lambda s: int(s.get("ts_ms") or 0))
                micro_snap["signals"] = merged_micro
            nday_base = dict(self._nday_skew_baseline) if self._nday_skew_baseline else None
            if nday_base is not None:
                micro_snap["nday_skew_baseline"] = nday_base
            orders_for_res = self._active_flow_orders_locked()
            last_order_ts = (
                orders_for_res[-1].get("ts_utc")
                or orders_for_res[-1].get("occurred_at")
                or orders_for_res[-1].get("timestamp")
                or ""
            ) if orders_for_res else ""
            is_hist = self.session_date_et != _latest_trading_date_et()
            badge_ov = compute_flow_overview(
                orders_for_res,
                spot=self.spot,
                ticker=tk,
                session_date_et=self.session_date_et,
                gex_live=self.gex_live,
                window="5m",
                min_prem=10000.0,
                now_utc=now_dt,
                anchor_mode=("AUTO" if (self.mode == "LIVE" and not is_hist) else "LAST_ORDER"),
            )
            flow_badge = {
                "rev": f"{len(orders_for_res)}:{last_order_ts}:{tk}:{self.session_date_et}:{self.mode}",
                "order_count": len(orders_for_res),
                "call_pct_5m": badge_ov["summary"]["call_pct"],
                "total_count_5m": badge_ov["summary"]["total_count"],
                "side_coverage": badge_ov["side_coverage"],
                "streak": badge_ov["streak"],
            }
            pulse_markers = list(self.tracker.markers)
            sib_bars = self._fresh_sibling_locked(now_dt) if is_spx else []
            cross_smt = (
                compute_cross_index_smt(
                    bars_1m,
                    sib_bars,
                    rth_regime_by_time=rth_regime_pack.get("by_time"),
                )
                if (is_spx and sib_bars)
                else {"events": [], "latest": None, "dual_sweep": {"pools": {}, "events": [], "latest": None}}
            )
            qt_state = compute_qt_and_climax_state(bars_1m)
            resonance_signals = compute_resonance_signals(
                bars_1m,
                flow_orders=orders_for_res,
                flow_bars_1m=flow_1m,
                pulse_markers=pulse_markers,
                vwap_series=vwap.get("series"),
                gex_live=self.gex_live,
                micro_signals=micro_snap.get("signals"),
                sibling_bars_1m=(sib_bars if is_spx else None),
            )
            if self._cached_resonance_signals:
                merged_res: dict[tuple[int, str], dict[str, Any]] = {
                    (int(r["time"]), str(r["direction"])): r
                    for r in self._cached_resonance_signals
                }
                for r in resonance_signals:
                    merged_res[(int(r["time"]), str(r["direction"]))] = r
                resonance_signals = [merged_res[k] for k in sorted(merged_res, key=lambda item: (item[0], item[1]))]
            return {
                "mode": self.mode,
                "ticker": tk,
                "watchlist": list(self.watchlist),
                "watchlist_spots": watchlist_spots,
                "is_spx": is_spx,
                "is_historical": is_hist,
                "session_date_et": self.session_date_et,
                "spot": self.spot,
                "prev_close": self.prev_close,
                "vix": self.vix,
                "quota_remaining": self.quota_remaining,
                "ws_status": dict(self.ws_status),
                "radar": self.radar_now(),
                "bar_health": {
                    **self._bar_health,
                    "last_tick_delay_ms": dict(self._tick_latency_ms),
                    "qqq_fresh": bool(sib_bars),
                    "dropped_ticks": self._dropped_late_ticks,
                    "dropped_tick_reasons": dict(self._dropped_tick_reasons),
                    "last_dropped_tick": dict(self._last_dropped_tick) if self._last_dropped_tick else None,
                },
                "bars_1m": bars_1m,
                "bars_5m": bars_5m,
                "bars_15m": bars_15m,
                "bars_1d": bars_1d,
                "flow_bars_1m": flow_1m,
                "flow_summary": flow_cum["summary"],
                "flow_cum_1m": flow_cum["bars"],
                "flow_badge": flow_badge,
                "gex_live": dict(self.gex_live),
                "gex_diag": gex_diag,
                "vwap": vwap,
                "ict": ict,
                "intraday_refs": intraday_refs,
                "cross_index_smt": {
                    "latest": cross_smt.get("latest"),
                    "events": cross_smt.get("events") or [],
                },
                "dual_sweep": {
                    "pools": ((cross_smt.get("dual_sweep") or {}).get("pools") or {}),
                    "events": ((cross_smt.get("dual_sweep") or {}).get("events") or []),
                    "latest": (cross_smt.get("dual_sweep") or {}).get("latest"),
                },
                "qt_context": qt_state.get("latest"),
                "rth_regime": rth_regime_pack.get("latest"),
                "sh2_events": rth_regime_pack.get("sh2_events") or [],
                "pulse": dict(self.latest_pulse),
                "ignitions": (list(self._ignition_for_day().events)
                              if self.enable_ignition and is_spx and self.mode == "LIVE"
                              and is_nyse_trading_day(date.fromisoformat(self.session_date_et)) else None),
                "pulse_markers": pulse_markers,
                "pulse_logs": list(self.tracker.logs),
                "resonance_signals": resonance_signals,
                "micro": micro_snap,
                "nday_skew_baseline": nday_base,
                "recent_tape": list(self.recent_tape)[:40],
                "safety": SAFETY_TEXT,
                "safety_code": OBSERVATION_SAFETY,
                "generated_at": now_dt.isoformat(),
            }

    def _load_causal_archived_morning_5m(self, ds: str, now_dt: datetime) -> dict[int, dict[str, Any]]:
        """Read-only causal fallback for morning 5m bars from research archive when WS missed a minute."""
        cached = self._archived_morning_5m_cache.get(ds)
        if cached is not None:
            return cached
        idx_path = self.forecast_root / "index.sqlite3"
        out: dict[int, dict[str, Any]] = {}
        if not idx_path.exists():
            return out
        now_utc = now_dt.astimezone(timezone.utc)
        open_dt = spx_forecast_v2.session_open_dt(ds)
        try:
            arch = ra.ResearchArchive(self.forecast_root, read_only=True)
            try:
                for row in spx_forecast_v2.originals(arch, "spx_bars_5m_live", ds):
                    try:
                        if row.get("metadata", {}).get("received_at_known") is not True:
                            continue
                        end_dt = spx_forecast_v2.ts(row["event_at_utc"]).astimezone(ET)
                        recv_dt = spx_forecast_v2.ts(row["received_at_utc"]).astimezone(timezone.utc)
                        if not end_dt <= recv_dt <= now_utc or end_dt.date().isoformat() != ds:
                            continue
                        ohlc = spx_forecast_v2.candle(row["payload"], end_dt)
                        start_sec = int(end_dt.timestamp()) - 300
                        out.setdefault(start_sec, {
                            "ticker": "SPX",
                            "end_at": end_dt.isoformat(),
                            "open": ohlc[0],
                            "high": ohlc[1],
                            "low": ohlc[2],
                            "close": ohlc[3],
                        })
                    except Exception:
                        continue
                for row in spx_forecast_v2.originals(arch, spx_forecast_v2.VERSION, ds):
                    try:
                        pred = row.get("payload")
                        if not isinstance(pred, dict) or pred.get("status") != "OK":
                            continue
                        issued_dt = spx_forecast_v2.ts(pred["issued"]).astimezone(timezone.utc)
                        if issued_dt > now_utc:
                            continue
                        if pred.get("anchor_hm") == "10:05" and isinstance(pred.get("opening"), list) and len(pred["opening"]) == 7:
                            for idx, ohlc in enumerate(pred["opening"]):
                                b_end = open_dt + (idx + 1) * spx_forecast_v2.STEP
                                if b_end <= now_utc and spx_forecast_v2._valid_vector(ohlc, 4):
                                    start_sec = int(b_end.timestamp()) - 300
                                    out.setdefault(start_sec, {
                                        "ticker": "SPX",
                                        "end_at": b_end.isoformat(),
                                        "open": float(ohlc[0]),
                                        "high": float(ohlc[1]),
                                        "low": float(ohlc[2]),
                                        "close": float(ohlc[3]),
                                    })
                        anchor_et = spx_forecast_v2.ts(pred["anchor_et"]).astimezone(ET)
                        if anchor_et <= now_utc and spx_forecast_v2._valid_vector(pred.get("bar"), 4):
                            start_sec = int(anchor_et.timestamp()) - 300
                            b_vec = pred["bar"]
                            out.setdefault(start_sec, {
                                "ticker": "SPX",
                                "end_at": anchor_et.isoformat(),
                                "open": float(b_vec[0]),
                                "high": float(b_vec[1]),
                                "low": float(b_vec[2]),
                                "close": float(b_vec[3]),
                            })
                    except Exception:
                        continue
            finally:
                arch.close()
        except Exception:
            return out
        self._archived_morning_5m_cache = {ds: out}
        return out

    def _load_causal_rest_5m_repair(
        self,
        ds: str,
        now_dt: datetime,
        needed_start_sec: int,
    ) -> tuple[dict[int, dict[str, Any]], datetime | None]:
        """Low-frequency strictly causal REST fallback to patch missing completed 5m SPX buckets."""
        cached = self._afternoon_5m_repair_cache.get(ds, {})
        if needed_start_sec in cached:
            return cached, None
        if self.client is None or getattr(self, "offline_mode", False) or self.mode != "LIVE":
            return cached, None
        mono_now = time.monotonic()
        if self._afternoon_5m_repair_last_fetch > 0.0 and (mono_now - self._afternoon_5m_repair_last_fetch) < 60.0:
            return cached, None
        calls = self._afternoon_5m_repair_calls.get(ds, 0)
        if calls >= 10:
            return cached, None
        self._afternoon_5m_repair_last_fetch = mono_now
        self._afternoon_5m_repair_calls[ds] = calls + 1
        try:
            raw = self.client.spx_five_minute_bars(ds)
            import market_monitor as mm
            normalized = mm.normalize_bars(raw, now_dt)
        except Exception:
            return cached, None
        updated = dict(cached)
        for b in normalized:
            try:
                end_dt = spx_forecast_v2.ts(b["end_at"]).astimezone(ET)
                if end_dt.date().isoformat() != ds or end_dt > now_dt:
                    continue
                start_sec = int(end_dt.timestamp()) - 300
                updated[start_sec] = {
                    "ticker": "SPX",
                    "end_at": end_dt.isoformat(),
                    "open": float(b["open"]),
                    "high": float(b["high"]),
                    "low": float(b["low"]),
                    "close": float(b["close"]),
                }
            except Exception:
                continue
        self._afternoon_5m_repair_cache[ds] = updated
        fetch_dt = self.now_fn() if self.now_fn is not None else datetime.now(timezone.utc)
        return updated, fetch_dt

    def _maybe_capture_afternoon_forecast_v2(self, now_dt: datetime) -> None:
        """Passively archive completed afternoon V2 rolling frames from live Pulse SPX bars & GEX."""
        if self.archive_tap is None or self.mode != "LIVE":
            return
        try:
            now_et = now_dt.astimezone(ET)
            with self._lock:
                ds, _, _, bars_1m = self._get_live_spx_context_locked()
                ring = list(self._forecast_gex_ring)
            if now_et.date().isoformat() != ds:
                return
            close_dt = spx_forecast_v2.session_close_dt(ds)
            morning_end = spx_forecast_v2.morning_archive_end_dt(ds)
            # Determine latest completed 5m anchor strictly > morning_end and within grace window
            anchor_min = (now_et.minute // 5) * 5
            anchor_et = now_et.replace(minute=anchor_min, second=0, microsecond=0)
            if not (morning_end < anchor_et < close_dt):
                return
            if (now_et - anchor_et) >= spx_forecast_v2.GRACE:
                return
            key = (ds, anchor_et.strftime("%H:%M"))
            if key in self._forecast_v2_captured or not ring:
                return

            open_dt = spx_forecast_v2.session_open_dt(ds)
            open_sec = int(open_dt.timestamp())
            anchor_sec = int(anchor_et.timestamp())
            grouped: dict[int, list[dict[str, Any]]] = {}
            for b in bars_1m:
                t_sec = int(b["time"])
                if open_sec <= t_sec < anchor_sec:
                    grouped.setdefault(t_sec - (t_sec % 300), []).append(b)
            morning_fallback: dict[int, dict[str, Any]] | None = None
            bars_5m: list[dict[str, Any]] = []
            _, cur_recv, cur_body = ring[-1]
            latest_bars_recv = max(anchor_et, cur_recv)
            for start_sec in range(open_sec, anchor_sec, 300):
                grp = sorted(grouped.get(start_sec, []), key=lambda item: int(item["time"]))
                if len(grp) == 5 and [int(item["time"]) for item in grp] == [start_sec + 60 * m for m in range(5)]:
                    end_et = datetime.fromtimestamp(start_sec + 300, tz=timezone.utc).astimezone(ET)
                    bars_5m.append({
                        "ticker": "SPX",
                        "end_at": end_et.isoformat(),
                        "open": float(grp[0]["open"]),
                        "high": max(float(item["high"]) for item in grp),
                        "low": min(float(item["low"]) for item in grp),
                        "close": float(grp[-1]["close"]),
                    })
                else:
                    if morning_fallback is None:
                        morning_fallback = self._load_causal_archived_morning_5m(ds, now_dt)
                    fb_bar = morning_fallback.get(start_sec)
                    if fb_bar is None:
                        rest_fallback, fetch_dt = self._load_causal_rest_5m_repair(ds, now_dt, start_sec)
                        if fetch_dt is not None:
                            latest_bars_recv = max(latest_bars_recv, fetch_dt)
                        fb_bar = rest_fallback.get(start_sec)
                    if fb_bar is None:
                        return
                    bars_5m.append(fb_bar)

            old_snap = None
            target_old = anchor_et - timedelta(minutes=30)
            for _, _, snap_body in ring:
                try:
                    _, snap_dt = spx_forecast_v2.nodes_from_pulse_gex(snap_body, ds, target_old, max_age_sec=360)
                    if snap_dt <= target_old:
                        old_snap = snap_body
                except Exception:
                    continue

            spx_forecast_v2.capture_frame(
                self.archive_tap,
                ds,
                bars_5m,
                old_snap,
                cur_body,
                anchor_et=anchor_et,
                snapshot_received=max(anchor_et, cur_recv),
                bars_received=latest_bars_recv,
                clock=self.now_fn or (lambda: datetime.now(timezone.utc)),
                horizon_end_et=close_dt,
                gex_source="pulse_gex_live",
            )
            self._forecast_v2_captured.add(key)
        except Exception:
            pass

    def get_forecast_v2_live_ticker(self) -> dict[str, Any] | None:
        """Read-only snapshot of live SPX spot + forming 5m candle for V2 UI display (0 REST calls)."""
        with self._lock:
            if self.mode != "LIVE":
                return None
            sess, spx_spot, _, bars_1m = self._get_live_spx_context_locked()
            if spx_spot is None:
                return None
            forming = None
            if bars_1m:
                last_t = int(bars_1m[-1]["time"])
                b5_start = last_t - (last_t % 300)
                b5_end = b5_start + 300
                bucket_bars = [b for b in bars_1m if b5_start <= int(b["time"]) < b5_end]
                if bucket_bars:
                    end_et = datetime.fromtimestamp(b5_end, tz=timezone.utc).astimezone(ET)
                    forming = {
                        "start_ts": b5_start,
                        "end_ts": b5_end,
                        "end_hm": end_et.strftime("%H:%M"),
                        "ohlc": [
                            round(float(bucket_bars[0]["open"]), 2),
                            round(max(float(b["high"]) for b in bucket_bars), 2),
                            round(min(float(b["low"]) for b in bucket_bars), 2),
                            round(float(bucket_bars[-1]["close"]), 2),
                        ],
                    }
            return {
                "session_date_et": sess,
                "spot": round(float(spx_spot), 2),
                "updated_at_utc": self.ws_status.get("last_index_at"),
                "forming_bar_5m": forming,
                "source": "pulse_ws_live",
            }

    def subscribe_sse(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._sse_clients.append(q)
        return q

    def unsubscribe_sse(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._sse_clients:
                self._sse_clients.remove(q)

    def _broadcast(self, event_name: str, payload: dict[str, Any]) -> None:
        frame = f"event: {event_name}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
        with self._lock:
            dead: list[queue.Queue[str]] = []
            for q in self._sse_clients:
                try:
                    q.put_nowait(frame)
                except queue.Full:
                    try:
                        q.get_nowait()
                        q.put_nowait(frame)
                    except Exception:
                        dead.append(q)
            for q in dead:
                if q in self._sse_clients:
                    self._sse_clients.remove(q)


def make_http_handler(
    service: PulseDeskService,
    *,
    capability_policy=capabilities,
    remote_v2_only: bool = False,
) -> type[BaseHTTPRequestHandler]:
    hub = PulseViewHub(service)
    workspace_holder: list[PulseDrawingsStore] = []

    def _get_workspace() -> PulseDrawingsStore:
        if not workspace_holder:
            store_path = getattr(getattr(service, "store", None), "path", None)
            if not isinstance(store_path, (Path, str)):
                raise sqlite3.OperationalError("workspace store unavailable")
            workspace_holder.append(PulseDrawingsStore(Path(store_path).parent / "pulse_workspace.sqlite3"))
        return workspace_holder[0]

    class DeskHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return  # silence noisy HTTP access logs

        def _effective_client_address(self) -> str:
            addr = getattr(self, "client_address", None)
            raw = addr[0] if addr else ""
            if raw in ("127.0.0.1", "::1"):
                hdrs = getattr(self, "headers", None)
                if hdrs:
                    for key in ("Tailscale-User-Login", "Tailscale-User-Name", "Forwarded", "X-Real-IP", "X-Forwarded-For"):
                        raw_val = hdrs.get(key)
                        if not isinstance(raw_val, str):
                            continue
                        val = raw_val.strip()
                        if not val:
                            continue
                        if key == "X-Forwarded-For":
                            for part in val.split(","):
                                ip = part.strip()
                                if ip and ip not in ("127.0.0.1", "::1"):
                                    return ip
                            if remote_v2_only:
                                return "tailscale_proxy"
                            continue
                        if key == "X-Real-IP":
                            if val not in ("127.0.0.1", "::1"):
                                return val
                            if remote_v2_only:
                                return "tailscale_proxy"
                            continue
                        return "tailscale_proxy"
            return raw

        def _is_remote_client(self) -> bool:
            return self._effective_client_address() not in ("127.0.0.1", "::1")

        def _send_redirect(self, location: str) -> None:
            self.send_response(HTTPStatus.FOUND)
            self.send_header("Location", location)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _allowed_local_origin(self) -> str | None:
            if self._effective_client_address() not in ("127.0.0.1", "::1"):
                return None
            hdrs = getattr(self, "headers", None)
            if not hdrs:
                return None
            origin = (hdrs.get("Origin") or "").strip()
            if not origin:
                return None
            if origin in ("tauri://localhost", "http://tauri.localhost", "https://tauri.localhost"):
                return origin
            if re.match(r"^http://(?:127\.0\.0\.1|localhost):\d{1,5}$", origin):
                return origin
            return None

        def _send_json(self, code: int, obj: dict[str, Any]) -> None:
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            origin = self._allowed_local_origin()
            if origin:
                self.send_header("Access-Control-Allow-Origin", origin)
                self.send_header("Vary", "Origin")
            if getattr(self, "_v2_unread_body", False):
                self.send_header("Connection", "close")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html_bytes: bytes) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(html_bytes)))
            self.end_headers()
            self.wfile.write(html_bytes)

        def _v2_error(self, status, code, message):
            self._send_json(status, {"ok": False, "code": code, "error": message})

        def _app_asset(self, path):
            rel = unquote(path[len("/app/"):]) or "index.html"
            try:
                root = APP_DIST_DIR.resolve()
                if "\\" in rel or "\0" in rel or ".." in Path(rel).parts or Path(rel).is_absolute():
                    return self._v2_error(403, "INVALID_PATH", "Invalid asset path")
                target = (root / rel).resolve()
                if not target.is_relative_to(root):
                    return self._v2_error(403, "INVALID_PATH", "Invalid asset path")
                if not root.is_dir():
                    return self._v2_error(404, "APP_NOT_BUILT", "Pulse desktop build missing (pulse-desktop/dist/)")
                if not target.is_file():
                    return self._v2_error(404, "NOT_FOUND", "App asset not found")
                body = target.read_bytes()
            except (OSError, RuntimeError, ValueError):
                return self._v2_error(404, "NOT_FOUND", "App asset unavailable")
            self.send_response(200)
            self.send_header("Content-Type", mimetypes.guess_type(target.name)[0] or "application/octet-stream")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _v2_stream(self, stream):
            first = next(stream)  # validate and load before committing the HTTP status
            self.close_connection = True
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Accel-Buffering", "no")
                origin = self._allowed_local_origin()
                if origin:
                    self.send_header("Access-Control-Allow-Origin", origin)
                    self.send_header("Vary", "Origin")
                self.end_headers()
                event, data = first
                while True:
                    raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
                    self.wfile.write(f"event: {event}\ndata: {raw}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    event, data = next(stream)
            except (OSError, StopIteration):
                pass
            finally:
                stream.close()

        def _v2(self, parsed, method):
            name = parsed.path.removeprefix("/api/v2/")
            caps = capability_policy(self._effective_client_address())
            if method != "GET":
                # Close only when rejecting a request with an unconsumed body.
                self._v2_unread_body = (self.headers.get("Content-Length", "0") != "0"
                                        or bool(self.headers.get("Transfer-Encoding")))
                if name not in ("drawings", "workspaces"):
                    return self._v2_error(404, "NOT_FOUND", "Unknown endpoint")
                if not caps["can_write_" + name]:
                    return self._v2_error(403, "READ_ONLY", "Write capability required")
            try:
                query = parse_qs(parsed.query, keep_blank_values=True, max_num_fields=32)
                if any(len(v) != 1 for v in query.values()):
                    raise ValueError("duplicate parameter")
                args = {k: v[0] for k, v in query.items()}
                tk = args.get("ticker", "SPX")
                if method == "PUT":
                    size = int(self.headers.get("Content-Length", "0"))
                    if not 0 < size <= 2 * 1024 * 1024 or self.headers.get("Transfer-Encoding"):
                        raise ValueError("invalid request length")
                    raw = self.rfile.read(size)
                    self._v2_unread_body = False
                    body = json.loads(raw.decode("utf-8"))
                    if not isinstance(body, dict):
                        raise ValueError("expected JSON object")
                    saved = _get_workspace().put_drawing(body) if name == "drawings" else _get_workspace().put_workspace(body)
                    return self._send_json(200, {"ok": True, **saved})
                if method == "DELETE":
                    key = args.get("id")
                    removed = (_get_workspace().delete_drawing(args.get("ticker"), key) if name == "drawings"
                               else _get_workspace().delete_workspace(key))
                    if not removed:
                        return self._v2_error(404, "NOT_FOUND", "Resource not found")
                    return self._send_json(200, {"ok": True})
                day = args.get("date", service.session_date_et)
                tf = args.get("tf", "1m")
                cutoff = args.get("as_of")
                if name == "capabilities":
                    result = caps
                elif name == "drawings":
                    result = {"ticker": tk, "drawings": _get_workspace().list_drawings(tk)}
                elif name == "workspaces":
                    device = args.get("device_kind", "desktop")
                    result = {"device_kind": device, "workspaces": _get_workspace().list_workspaces(device)}
                elif name == "view":
                    result = hub.build_view(tk, day, tf, cutoff)
                elif name == "heatmap":
                    result = hub.get_heatmap_readonly(tk, day, args.get("metric", "gex"), cutoff)
                elif name == "volatility":
                    result = hub.get_volatility_readonly(tk, day, cutoff)
                elif name == "flow-overview":
                    result = hub.build_flow_overview(
                        tk, day, cutoff, window=args.get("window", "5m"),
                        min_prem=float(args.get("min_prem", "10000")), right_filter=args.get("right", "ALL"),
                        direction=args.get("direction", "ALL"),
                        only_0dte=args.get("only_0dte", "0").lower() in ("1", "true", "yes"),
                        only_sweep=args.get("only_sweep", "0").lower() in ("1", "true", "yes"),
                    )
                elif name == "stream":
                    default = 250 if caps["device_scope"] == "desktop_local" else 800
                    return self._v2_stream(hub.stream_topic(tk, day, tf, int(args.get("throttle_ms", default)),
                                                            as_of=cutoff))
                else:
                    return self._v2_error(404, "NOT_FOUND", "Unknown endpoint")
            except (ValueError, OverflowError, RecursionError):
                return self._v2_error(400, "INVALID_INPUT", "Invalid query, JSON or payload size")
            except (sqlite3.Error, OSError, ra.ResearchArchiveError):
                return self._v2_error(503, "ARCHIVE_UNAVAILABLE", "Local storage unavailable")
            self._send_json(200, result)

        def do_OPTIONS(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if not (parsed.path.startswith("/api/v2/") or parsed.path == "/api/forecast/v2"):
                self._v2_error(404, "NOT_FOUND", "Unknown endpoint")
                return
            origin = self._allowed_local_origin()
            if not origin:
                self._v2_error(403, "ORIGIN_DENIED", "Cross-origin access denied")
                return
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Vary", "Origin")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self) -> None:  # noqa: N802
            self._v2(urlparse(self.path), "PUT")

        def do_DELETE(self) -> None:  # noqa: N802
            self._v2(urlparse(self.path), "DELETE")

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if remote_v2_only and self._is_remote_client():
                if parsed.path in ("/", "/index.html", "/app"):
                    return self._send_redirect("/app/")
                if not (
                    parsed.path.startswith("/app/")
                    or parsed.path.startswith("/api/v2/")
                    or parsed.path in ("/api/forecast/v2", "/api/radar")
                ):
                    return self._v2_error(
                        403,
                        "REMOTE_V2_ONLY",
                        "Remote access is restricted to read-only /app/ and /api/v2/*",
                    )
            if parsed.path.startswith("/api/v2/"):
                return self._v2(parsed, "GET")
            if parsed.path.startswith("/app/"):
                return self._app_asset(parsed.path)
            if parsed.path in ("/", "/index.html"):
                if UI_HTML_PATH.exists():
                    self._send_html(UI_HTML_PATH.read_bytes())
                else:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "spx_pulse_ui.html missing"})
                return
            if parsed.path in ("/forecast", "/forecast/"):
                try:
                    template = spx_forecast.UI.read_bytes()
                except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "spx_forecast_ui.html missing"})
                    return
                except OSError:
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "forecast template unavailable"})
                    return
                self._send_html(template)
                return
            if parsed.path.startswith("/static/vendor/"):
                rel = parsed.path[len("/static/vendor/"):]
                if not rel or "\\" in rel or ".." in Path(rel).parts:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "invalid vendor path"})
                    return
                vendor_root = VENDOR_DIR.resolve()
                target = (vendor_root / rel).resolve()
                if not target.is_relative_to(vendor_root):
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "invalid vendor path"})
                    return
                if not target.is_file():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "vendor asset not found"})
                    return
                ctype = (
                    "application/javascript; charset=utf-8" if target.suffix == ".js"
                    else "text/plain; charset=utf-8" if target.suffix == ".txt"
                    else "application/octet-stream"
                )
                body = target.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", ctype)
                self.send_header("Cache-Control", "public, max-age=86400")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if parsed.path == "/api/exit-pair":
                symbols = parse_qs(parsed.query).get("symbol", [])
                pair = []
                with service._lock:
                    if (self.client_address[0] == "127.0.0.1" and service.mode == "LIVE"
                            and len(set(symbols)) == len(symbols) == 2):
                        pair = [service.quotes_by_symbol.get(sym, {}) for sym in symbols]
                if len(pair) == 2 and all(q.get("exit_live") for q in pair):
                    self._send_json(200, pair)
                else:
                    self._send_json(503, {})
                return
            if parsed.path == "/api/forecast":
                try:
                    report = spx_forecast.payload(service.forecast_root)
                except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, EOFError):
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "forecast archive unavailable"})
                    return
                self._send_json(HTTPStatus.OK, report)
                return
            if parsed.path == "/api/forecast/v2":
                qs = parse_qs(parsed.query or "")
                date_q = (qs.get("date") or [None])[0]
                mode_q = (qs.get("mode") or [None])[0]
                full_q = (qs.get("full") or ["0"])[0] in ("1", "true", "yes")
                live_ticker = service.get_forecast_v2_live_ticker() if hasattr(service, "get_forecast_v2_live_ticker") else None
                try:
                    report = spx_forecast_v2.payload(
                        service.forecast_root,
                        mode=mode_q,
                        date_filter=date_q,
                        full=full_q,
                        live_ticker=live_ticker,
                        pulse_db_path=service.store.path,
                    )
                except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, EOFError):
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "forecast v2 archive unavailable"})
                    return
                self._send_json(HTTPStatus.OK, report)
                return
            if parsed.path == "/api/radar":
                try:
                    args = parse_qs(parsed.query, keep_blank_values=True)
                    if set(args) - {"date", "as_of"} or any(len(v) != 1 for v in args.values()):
                        raise ValueError
                    now = service.now_fn() if service.now_fn else datetime.now(timezone.utc)
                    at = radar_store.utc(args["as_of"][0]) if "as_of" in args else now
                    day = args.get("date", [at.astimezone(ET).date().isoformat()])[0]
                    if (date.fromisoformat(day).isoformat() != day or at > now
                            or day > now.astimezone(ET).date().isoformat()):
                        raise ValueError
                    if "as_of" in args and day != at.astimezone(ET).date().isoformat():
                        raise ValueError
                    data = radar_store.read(service.forecast_root / radar_store.DB_NAME, day, at)
                except (ValueError, OverflowError):
                    self._send_json(400, {"error": "expected ET date and timezone-aware as_of, no future"})
                    return
                self._send_json(200, data)
                return
            if parsed.path == "/api/state":
                self._send_json(HTTPStatus.OK, service.get_state())
                return
            if parsed.path == "/api/flow-overview":
                qs = parse_qs(parsed.query or "")
                window_q = (qs.get("window") or ["5m"])[0]
                raw_min = (qs.get("min_prem") or ["10000"])[0]
                try:
                    min_prem_q = float(raw_min)
                    if not math.isfinite(min_prem_q) or min_prem_q < 0:
                        min_prem_q = 10000.0
                except ValueError:
                    min_prem_q = 10000.0
                right_q = (qs.get("right") or ["ALL"])[0]
                dir_q = (qs.get("direction") or ["ALL"])[0]
                only_0dte_q = (qs.get("only_0dte") or ["0"])[0].lower() in ("1", "true", "yes")
                only_sweep_q = (qs.get("only_sweep") or ["0"])[0].lower() in ("1", "true", "yes")
                self._send_json(
                    HTTPStatus.OK,
                    service.get_flow_overview(
                        window=window_q,
                        min_prem=min_prem_q,
                        right_filter=right_q,
                        direction=dir_q,
                        only_0dte=only_0dte_q,
                        only_sweep=only_sweep_q,
                    ),
                )
                return
            if parsed.path == "/api/health":
                self._send_json(HTTPStatus.OK, {"status": "ok", "mode": service.mode, "ticker": service.ticker, "safety": SAFETY_TEXT, "t3_shadow": service.enable_t3_shadow})
                return
            if parsed.path == "/api/t3-shadow":
                self._send_json(HTTPStatus.OK, service.get_t3_shadow_status())
                return
            if parsed.path == "/api/heatmap":
                qs = parse_qs(parsed.query or "")
                tk = (qs.get("ticker") or [service.ticker])[0]
                metric = (qs.get("metric") or ["gex"])[0]
                force_q = (qs.get("force") or ["0"])[0] in ("1", "true", "yes")
                try:
                    if getattr(service, "offline_mode", False) and service.client is None:
                        c = None
                    else:
                        c = service.client or NightwatchClient()
                        service.client = c
                    self._send_json(HTTPStatus.OK, service.get_heatmap(c, ticker=tk, metric=metric, force=force_q))
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"available": False, "error": str(exc)})
                return
            if parsed.path == "/api/volatility":
                qs = parse_qs(parsed.query or "")
                tk = (qs.get("ticker") or [service.ticker])[0]
                try:
                    c = service.client or NightwatchClient()
                    service.client = c
                    self._send_json(HTTPStatus.OK, service.get_volatility(c, ticker=tk))
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ticker": tk, "error": str(exc)})
                return
            if parsed.path == "/api/stream":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                q = service.subscribe_sse()
                try:
                    init_payload = f"event: state_full\ndata: {json.dumps(service.get_state(), ensure_ascii=False)}\n\n"
                    self.wfile.write(init_payload.encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        try:
                            msg = q.get(timeout=15.0)
                            self.wfile.write(msg.encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    self.close_connection = True
                    service.unsubscribe_sse(q)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if remote_v2_only and self._is_remote_client():
                self._v2_unread_body = (
                    self.headers.get("Content-Length", "0") != "0"
                    or bool(self.headers.get("Transfer-Encoding"))
                )
                return self._v2_error(
                    403,
                    "REMOTE_V2_ONLY",
                    "Remote write and legacy POST endpoints are disabled",
                )
            if parsed.path == "/api/demo/replay":
                state = service.run_demo_replay()
                self._send_json(HTTPStatus.OK, {"ok": True, "mode": state["mode"], "markers": len(state["pulse_markers"]), "micro_signals": len(state["micro"]["signals"])})
                return
            if parsed.path == "/api/demo/reset":
                state = service.reset_to_live()
                self._send_json(HTTPStatus.OK, {"ok": True, "mode": state["mode"]})
                return
            if parsed.path == "/api/context":
                try:
                    clen = int(self.headers.get("Content-Length") or "0")
                    raw_body = self.rfile.read(clen) if clen > 0 else b"{}"
                    req_obj = json.loads(raw_body.decode("utf-8")) if raw_body else {}
                    tk = req_obj.get("ticker") or service.ticker
                    sess = req_obj.get("session_date_et") or service.session_date_et
                    if getattr(service, "offline_mode", False) and service.client is None:
                        st = service.switch_context(None, tk, sess)
                    else:
                        c = service.client or NightwatchClient()
                        service.client = c
                        st = service.switch_context(c, tk, sess)
                    self._send_json(HTTPStatus.OK, {"ok": True, "ticker": st["ticker"], "session_date_et": st["session_date_et"], "bars_1m": len(st["bars_1m"]), "markers": len(st["pulse_markers"])})
                except ValueError as exc:
                    code = HTTPStatus.CONFLICT if "open T3 shadow" in str(exc) else HTTPStatus.BAD_REQUEST
                    self._send_json(code, {"ok": False, "error": str(exc)})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                return
            if parsed.path == "/api/history/reconstruct":
                try:
                    c = service.client or NightwatchClient()
                    service.client = c
                    refresh = "refresh=1" in (parsed.query or "")
                    summary = service.reconstruct_real_session_pulse(c, force_refresh=refresh)
                    self._send_json(HTTPStatus.OK, {"ok": True, **summary})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    return DeskHandler


def _safe_deliver_ops(event: dict[str, Any], *, db_path: Path | str) -> None:
    try:
        deliver_event(event, db_path=str(db_path), channel="ops")
    except Exception:
        pass


def _next_standby_handoff_dt(now_et: datetime) -> datetime:
    """Earliest 09:24 ET on an NYSE trading day strictly after `now_et` (2m before 09:26 ET launchd start)."""
    cur = now_et.astimezone(ET)
    d = cur.date()
    while True:
        if is_nyse_trading_day(d):
            cand = datetime(d.year, d.month, d.day, 9, 24, tzinfo=ET)
            if cand > cur:
                return cand
        d += timedelta(days=1)


def main() -> int:
    parser = argparse.ArgumentParser(description="SPX 0DTE Pulse & Microstructure Read-Only Desk")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port (default 8765)")
    parser.add_argument("--demo", action="store_true", help="Start directly in causal demo replay mode")
    parser.add_argument("--reconstruct", action="store_true", help="Backfill 1m GEX + SPXW 0DTE flow to reconstruct today's real Pulse markers")
    parser.add_argument("--min-premium", type=int, default=50000, help="Min option order notional USD for --reconstruct (default 50000)")
    parser.add_argument("--max-flow-pages", type=int, default=80, help="Max flow pages for --reconstruct (default 80)")
    parser.add_argument("--no-radar", action="store_true", help="Disable passive SPX Radar collection")
    parser.add_argument("--no-stream", action="store_true", help="Disable live Nightwatch WS streams")
    parser.add_argument("--discord", action="store_true", help="Send live multi-indicator resonance alerts to Discord")
    parser.add_argument("--ignition", action=argparse.BooleanOptionalAction, default=True, help="Show and record SPX ignition stages (observation only)")
    parser.add_argument("--ignition-discord", action=argparse.BooleanOptionalAction, default=None, help="SPX stage alerts on Pulse (defaults to --discord, requires ignition)")
    parser.add_argument("--discord-min-tier", type=int, default=2, choices=(2, 3), help="Min resonance tier for Discord alerts (2 or 3, default 2)")
    parser.add_argument("--t3-shadow", action="store_true", help="Simulate buying 1 ATM 0DTE SPXW Call/Put on T3+ SPX signals with GEX-0DTE ratchet exits")
    parser.add_argument("--auto-exit-close", action="store_true", help="Exit on NYSE holidays or 5m after market close (for launchd daily jobs)")
    parser.add_argument("--standby-after-close", action="store_true", help="Transition to zero-quota offline read-only standby after close/holidays until 09:24 ET next trading day")
    parser.add_argument("--no-research-archive", action="store_true", help="Disable automatic passive research archive tap")
    parser.add_argument("--tape-ws", action="store_true",
                        help="Allow low-priority TD-032 subscriptions while the local WS consumer is healthy")
    parser.add_argument("--observe-exits", action="store_true",
                        help="Archive GEX/T3 quotes for 30 minutes after exit in spare WS slots (default OFF)")
    parser.add_argument("--research-archive-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="Research archive root directory")
    parser.add_argument("--tail-observe", action="store_true", help="Enable isolated Stage-A/B/C SPX tail observer bypass (default OFF)")
    parser.add_argument("--tail-observer-db", default=str(ra.DEFAULT_RESEARCH_DIR / "spx_tail_observer.sqlite3"), help="Isolated SQLite path for --tail-observe")
    parser.add_argument("--tail-discord", action="store_true", help="Enable strict Discord `tail` channel delivery for tail observer cards (default OFF)")
    parser.add_argument("--tail-discord-reversals", action="store_true", help="Include Section 7.1 A/V reversal observation cards on `tail` channel (default OFF)")
    parser.add_argument("--remote-v2-only", action="store_true", help="Restrict remote/proxied clients to read-only /app/, /api/v2/*, /api/forecast/v2, and /api/radar")
    args = parser.parse_args()

    now_et_start = datetime.now(ET)
    standby_mode = False
    standby_exit_dt: datetime | None = None
    standby_reason: str | None = None
    if args.auto_exit_close:
        today_et = now_et_start.date()
        is_holiday = not is_nyse_trading_day(today_et)
        ch, cm = nyse_close_hm(today_et)
        close_exit_dt = datetime(today_et.year, today_et.month, today_et.day, ch, cm, tzinfo=ET) + timedelta(minutes=5)
        pre_open_handoff_dt = datetime(today_et.year, today_et.month, today_et.day, 9, 24, tzinfo=ET)
        post_close_today = (not is_holiday) and now_et_start >= close_exit_dt
        pre_open_today = (not is_holiday) and now_et_start < pre_open_handoff_dt
        if is_holiday:
            if args.discord:
                _safe_deliver_ops(
                    {
                        "event_type": "ops",
                        "title_prefix": "Pulse 观察台",
                        "signal_id": "pulse-desk-market-closed",
                        "session_date_et": today_et.isoformat(),
                        "reason": (
                            "周末或 NYSE 法定假日，今日休市跳过 Pulse 观察台"
                            + ("（转离线只读待机）" if args.standby_after_close else "")
                        ),
                        "embed_username": "Nightwatch 多指标点火观察台",
                    },
                    db_path=DEFAULT_DB_PATH.parent / "discord_events.sqlite3",
                )
            if not args.standby_after_close:
                print(json.dumps({"status": "MARKET_CLOSED_HOLIDAY", "session_date_et": today_et.isoformat()}, ensure_ascii=False), flush=True)
                return 0
            standby_mode = True
            standby_reason = "MARKET_CLOSED_HOLIDAY"
            standby_exit_dt = _next_standby_handoff_dt(now_et_start)
        elif (post_close_today or pre_open_today) and args.standby_after_close:
            standby_mode = True
            standby_reason = "POST_CLOSE_STANDBY" if post_close_today else "PRE_OPEN_STANDBY"
            standby_exit_dt = _next_standby_handoff_dt(now_et_start)

    effective_no_stream = bool(args.no_stream or standby_mode)
    research_arch, research_tap = ra.create_engine_archive_tap(
        "spx_pulse_desk",
        root_dir=args.research_archive_dir,
        enabled=not args.no_research_archive and not standby_mode,
    )
    service = PulseDeskService(
        enable_discord=False if standby_mode else args.discord,
        enable_ignition=args.ignition,
        ignition_discord=False if effective_no_stream or args.demo else args.ignition_discord,
        discord_min_tier=args.discord_min_tier,
        enable_t3_shadow=False if standby_mode else args.t3_shadow,
        now_fn=lambda: datetime.now(timezone.utc),
        archive_tap=research_tap,
    )
    service.forecast_root = Path(args.research_archive_dir)
    service.offline_mode = effective_no_stream
    if standby_mode:
        with service._lock:
            service.ws_status["market_ws"] = "OFFLINE_STANDBY"
            service.ws_status["flow_ws"] = "OFFLINE_STANDBY"
            service.ws_status["last_error"] = None
    if research_arch is not None:
        try:
            service.low_freq_cache = ra.LowFreqMetadataCache(research_arch.root_dir / "low_freq_cache.sqlite3")
        except (sqlite3.Error, OSError):
            print("IV rank cache unavailable", file=sys.stderr)
    ws_manager: NightwatchStreamManager | None = None
    client: NightwatchClient | None = None
    tail_obs: Any | None = None
    stop_ev = threading.Event()
    if service.ignition_discord:
        threading.Thread(target=service.ignition_sender, args=(stop_ev,), daemon=True).start()
    server_box: list[ThreadingHTTPServer] = []
    preflight_ok = True
    startup_error: str | None = None

    def ensure_radar():
        if args.no_radar or args.no_research_archive or effective_no_stream or args.demo:
            return
        day = datetime.now(ET).date().isoformat()
        if service.radar is not None and service.radar.day == day:
            return
        try:
            if service.radar is not None:
                service.radar.close()
            service.radar = radar_store.RadarWorker(service.forecast_root / radar_store.DB_NAME, day)
        except Exception as exc:
            service.radar = None
            print(f"Radar unavailable ({type(exc).__name__})", file=sys.stderr)

    if args.tail_observe and not effective_no_stream and not args.demo:
        try:
            from tail_observer import TailObserverRuntime
            tail_obs = TailObserverRuntime(
                db_path=args.tail_observer_db,
                session_date_et=service.session_date_et,
                active_ticker=service.ticker,
                now_fn=lambda: datetime.now(timezone.utc),
                enable_discord=bool(args.tail_discord),
                discord_reversal_cards=bool(args.tail_discord_reversals),
            )
            service.tail_observer = tail_obs
            tail_obs.radar_provider = service.radar_now
        except Exception as exc:
            tail_obs = None
            print(json.dumps({"tail_observer_init_error": str(exc)[:140]}, ensure_ascii=False), file=sys.stderr, flush=True)

    if not effective_no_stream:
        try:
            client = NightwatchClient()
            service.client = client
            bf = service.backfill_session(client)
            print(json.dumps({"startup_backfill": bf}, ensure_ascii=False), flush=True)
            if bf.get("discover_error"):
                preflight_ok = False
                startup_error = str(bf["discover_error"])
                print(json.dumps({"startup_preflight_blocked": startup_error}, ensure_ascii=False), file=sys.stderr, flush=True)
            else:
                if args.reconstruct:
                    rec = service.reconstruct_real_session_pulse(
                        client,
                        min_premium_usd=args.min_premium,
                        max_flow_pages=args.max_flow_pages,
                    )
                    print(json.dumps({"historical_reconstruct": rec}, ensure_ascii=False), flush=True)
                ensure_radar()
                ws_manager = NightwatchStreamManager(
                    api_key=client._key,
                    session_date_et=service.session_date_et,
                    active_ticker=service.ticker,
                    initial_spot=service.spot or 7400.0,
                    on_index_price=service.ingest_index_price,
                    on_option_quote=service.ingest_option_quote,
                    on_flow_trade=service.ingest_flow_trade,
                    on_status=service.update_ws_status,
                    coordinator=getattr(client, "_coordinator", None),
                    archive_tap=research_tap,
                    position_contracts=open_strategy_contracts,
                    tape_ws=args.tape_ws,
                    exit_contracts=recent_exit_contracts if args.observe_exits and research_tap is not None else None,
                    on_tail_event=service.tap_research if (tail_obs or service.radar) else None,
                    watchlist=WATCHLIST,
                    keep_spx_pinned=True,
                )
                service.ws_manager = ws_manager
                ws_manager.start()
        except Exception as exc:
            preflight_ok = False
            startup_error = str(exc)
            print(json.dumps({"stream_warning": startup_error}, ensure_ascii=False), file=sys.stderr, flush=True)
        if not preflight_ok and args.discord:
            _safe_deliver_ops(
                {
                    "event_type": "fault",
                    "title_prefix": "Pulse 观察台",
                    "signal_id": "pulse-desk-startup-failure",
                    "session_date_et": service.session_date_et,
                    "quota_remaining": getattr(client, "monthly_remaining", None),
                    "reason": f"Pulse 观察台启动预检/连接失败：{startup_error or 'unknown error'}",
                    "embed_username": "Nightwatch 多指标点火观察台",
                },
                db_path=service.store.path.parent / "discord_events.sqlite3",
            )
    elif not args.demo:
        local_info = service.hydrate_local_session()
        print(json.dumps({"startup_local_hydrate": local_info}, ensure_ascii=False), flush=True)

    if args.demo:
        service.run_demo_replay()

    runtime_state: dict[str, Any] = {
        "standby": standby_mode,
        "handoff_et": standby_exit_dt,
        "tap_ok": True,
        "ws_manager": ws_manager,
        "tail_obs": tail_obs,
        "research_tap": research_tap,
        "research_arch": research_arch,
        "client": client,
    }
    if standby_mode:
        print(
            json.dumps(
                {
                    "status": "OFFLINE_STANDBY",
                    "reason": standby_reason,
                    "handoff_et": standby_exit_dt.isoformat() if standby_exit_dt else None,
                },
                ensure_ascii=False,
            ),
            flush=True,
        )

    def _enter_offline_standby(now_et: datetime) -> None:
        if runtime_state["standby"]:
            return
        handoff_dt = _next_standby_handoff_dt(now_et)
        runtime_state["standby"] = True
        runtime_state["handoff_et"] = handoff_dt
        service.offline_mode = True
        service.enable_discord = False
        service.ignition_discord = False
        service.client = None
        runtime_state["client"] = None
        wm = runtime_state["ws_manager"]
        runtime_state["ws_manager"] = None
        if wm is not None:
            try:
                wm.stop()
            except Exception:
                pass
        service.ws_manager = None
        if service.radar is not None:
            try:
                service.radar.close()
            except Exception:
                pass
            service.radar = None
        to = runtime_state["tail_obs"]
        runtime_state["tail_obs"] = None
        if to is not None:
            try:
                to.close()
            except Exception:
                pass
            service.tail_observer = None
        rt = runtime_state["research_tap"]
        runtime_state["research_tap"] = None
        if rt is not None:
            try:
                runtime_state["tap_ok"] = bool(rt.close(timeout=20.0))
            except Exception:
                runtime_state["tap_ok"] = False
            service.archive_tap = None
        ra_obj = runtime_state["research_arch"]
        runtime_state["research_arch"] = None
        if ra_obj is not None:
            try:
                ra_obj.close()
            except Exception:
                pass
        with service._lock:
            service.ws_status["market_ws"] = "OFFLINE_STANDBY"
            service.ws_status["flow_ws"] = "OFFLINE_STANDBY"
            service.ws_status["last_error"] = None
        print(
            json.dumps(
                {
                    "status": "OFFLINE_STANDBY",
                    "reason": "POST_CLOSE_STANDBY",
                    "et": now_et.isoformat(),
                    "handoff_et": handoff_dt.isoformat(),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )

    def _deliver_startup_ready(session_date_et: str, *, rolled_over: bool = False) -> None:
        if not (args.discord and not effective_no_stream and preflight_ok):
            return
        prefix_note = "（跨日自动切换）" if rolled_over else ""
        _safe_deliver_ops(
            {
                "event_type": "ops",
                "title_prefix": "Pulse 观察台",
                "signal_id": "pulse-desk-startup",
                "session_date_et": session_date_et,
                "quota_remaining": getattr(client, "monthly_remaining", None),
                "reason": (
                    f"Pulse 观察台已就绪{prefix_note}（http://{args.host}:{args.port}｜共振推送≥T{args.discord_min_tier}｜"
                    f"T3+影子单{'开启' if args.t3_shadow else '关闭'}｜收盘自动退出{'开启' if args.auto_exit_close else '关闭'}）"
                ),
                "embed_username": "Nightwatch 多指标点火观察台",
            },
            db_path=service.store.path.parent / "discord_events.sqlite3",
        )

    def _bg_5s_loop() -> None:
        while not stop_ev.is_set():
            if stop_ev.wait(timeout=5.0):
                break
            if runtime_state["standby"]:
                handoff_dt = runtime_state["handoff_et"]
                if handoff_dt is not None and datetime.now(ET) >= handoff_dt:
                    print(json.dumps({"status": "STANDBY_HANDOFF_EXIT", "et": datetime.now(ET).isoformat()}, ensure_ascii=False), flush=True)
                    stop_ev.set()
                    if server_box:
                        threading.Thread(target=server_box[0].shutdown, daemon=True).start()
                    break
                continue
            if args.auto_exit_close:
                now_et = datetime.now(ET)
                ch, cm = nyse_close_hm(now_et.date())
                exit_dt = now_et.replace(hour=ch, minute=cm, second=0, microsecond=0) + timedelta(minutes=5)
                if now_et >= exit_dt:
                    if args.t3_shadow and args.discord:
                        service.publish_t3_daily_report(now_et.date().isoformat())
                    to = runtime_state["tail_obs"]
                    if to is not None and getattr(to, "enable_discord", False):
                        try:
                            to.enqueue_post_close_summary(timeout_sec=2.0)
                        except Exception:
                            pass
                    if args.standby_after_close:
                        _enter_offline_standby(now_et)
                        continue
                    print(json.dumps({"status": "AUTO_EXIT_POST_CLOSE", "et": now_et.isoformat()}, ensure_ascii=False), flush=True)
                    stop_ev.set()
                    if server_box:
                        threading.Thread(target=server_box[0].shutdown, daemon=True).start()
                    break
            try:
                latest_sess = _latest_trading_date_et()
                cur_client = runtime_state["client"]
                if (
                    service.mode == "LIVE"
                    and not service._manual_historical
                    and cur_client is not None
                    and preflight_ok
                    and not effective_no_stream
                    and service.session_date_et != latest_sess
                ):
                    service.switch_context(cur_client, service.ticker, latest_sess)
                    if service.session_date_et == latest_sess:
                        _deliver_startup_ready(latest_sess, rolled_over=True)
                if service.radar is not None:
                    ensure_radar()
                service.step_5s_frame()
            except Exception as exc:
                err_txt = f"bg_5s_loop: {str(exc)[:120]}"
                with service._lock:
                    service.ws_status["last_error"] = err_txt
                print(json.dumps({"pulse_loop_error": err_txt}, ensure_ascii=False), file=sys.stderr, flush=True)

    def _bg_t3_mark_loop() -> None:
        while not stop_ev.is_set():
            if stop_ev.wait(timeout=5.0):
                break
            if runtime_state["standby"]:
                break
            if service.t3_book is None or service.t3_book.open_position() is None:
                continue
            try:
                service.maybe_mark_t3_shadow(datetime.now(timezone.utc))
            except Exception as exc_m:
                print(json.dumps({"t3_mark_loop_error": str(exc_m)}, ensure_ascii=False), file=sys.stderr, flush=True)

    def _bg_gex_loop() -> None:
        def _maybe_warm_vol(cur_client: NightwatchClient | None) -> None:
            if cur_client is None or runtime_state["standby"] or effective_no_stream or not preflight_ok:
                return
            try:
                service.warm_volatility_once(cur_client)
            except Exception as exc:
                print(json.dumps({"vol_warm_error": str(exc)[:120]}, ensure_ascii=False), file=sys.stderr, flush=True)

        if not stop_ev.is_set() and not runtime_state["standby"] and runtime_state["client"] is not None:
            _maybe_warm_vol(runtime_state["client"])
        while not stop_ev.is_set():
            if stop_ev.wait(timeout=30.0):
                break
            cur_client = runtime_state["client"]
            if runtime_state["standby"] or cur_client is None or effective_no_stream or not preflight_ok:
                break
            _maybe_warm_vol(cur_client)
            try:
                service.poll_gex_once(cur_client._key)
            except Exception as exc:
                err_txt = f"bg_gex_loop: {str(exc)[:120]}"
                with service._lock:
                    service.ws_status["last_error"] = err_txt

    t_eval = threading.Thread(target=_bg_5s_loop, name="pulse-5s-eval", daemon=True)
    t_eval.start()
    if service.t3_book is not None and not effective_no_stream:
        t_t3 = threading.Thread(target=_bg_t3_mark_loop, name="pulse-t3-mark", daemon=True)
        t_t3.start()
    if preflight_ok and not effective_no_stream:
        t_gex = threading.Thread(target=_bg_gex_loop, name="pulse-30s-gex", daemon=True)
        t_gex.start()

    server = ThreadingHTTPServer((args.host, args.port), make_http_handler(service, remote_v2_only=args.remote_v2_only))
    server_box.append(server)

    def _shutdown(*_a: Any) -> None:
        stop_ev.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(
        json.dumps({"listening": f"http://{args.host}:{args.port}", "mode": service.mode, "safety": SAFETY_TEXT}, ensure_ascii=False),
        flush=True,
    )
    if (args.discord and preflight_ok and not args.demo and not effective_no_stream
            and not args.no_research_archive and runtime_state["research_arch"] is not None):
        import forecast_discord
        threading.Thread(target=forecast_discord.watch, name="pulse-forecast-discord", daemon=True,
                         args=(service.forecast_root, service.store.path.parent/"discord_events.sqlite3", stop_ev)).start()

    _deliver_startup_ready(service.session_date_et)
    try:
        server.serve_forever()
    finally:
        stop_ev.set()
        wm = runtime_state["ws_manager"]
        if wm is not None:
            wm.stop()
        if service.radar is not None:
            service.radar.close()
        to = runtime_state["tail_obs"]
        if to is not None:
            try:
                to.close()
            except Exception:
                pass
        if service.t3_book is not None:
            service.t3_book.close()
        service.store.close()
        if service.low_freq_cache is not None:
            service.low_freq_cache.close()
        tap_ok = bool(runtime_state["tap_ok"])
        rt = runtime_state["research_tap"]
        if rt is not None:
            tap_ok = rt.close(timeout=20.0)
        ra_obj = runtime_state["research_arch"]
        if ra_obj is not None:
            ra_obj.close()
    return 0 if tap_ok else 3


if __name__ == "__main__":
    raise SystemExit(main())
