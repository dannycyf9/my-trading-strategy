"""Independent isolated SPX tail sampling runtime, SQLite store, deterministic offline replay & archive diagnostics.

Stage A deliverable:
- Default-OFF raw WS tap (`Pulse --tail-observe`) with isolated bounded queues per domain
- Strict per-domain accounting (`received = rejected + coalesced + dropped + pending + persisted`)
- Separate SQLite store (`state/research/spx_tail_observer.sqlite3`) with WAL, batch writer & bounds
- Independent `[T, T+3s)` checkpoint scheduler + `MISSED` marker on late startup
- Offline `--replay`, `--preview`, and `--diagnose-archive` CLI (0 REST, 0 WS, 0 Discord)
"""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import json
import math
from pathlib import Path
import queue
import resource
import sqlite3
import sys
import threading
import time
from typing import Any, Callable
import uuid
from zoneinfo import ZoneInfo

from flow_revisions import aggregate_key
from flow_strategy import parse_occ_symbol
import market_calendar as mcal
from research_archive import DEFAULT_RESEARCH_DIR
from tail_engine import (
    ALL_CHECKPOINTS,
    ET,
    ISSUE_GRACE_SEC,
    MAX_DELAY_SEC,
    UTC,
    VERSION,
    evaluate_checkpoint,
    finite_float,
    flow_revision_rank,
    parse_ts_utc,
    session_checkpoints,
)
from tail_report import render_quality_report, write_local_preview_bundle

DEFAULT_OBSERVER_DB = DEFAULT_RESEARCH_DIR / "spx_tail_observer.sqlite3"
DEFAULT_PREVIEW_OUT_DIR = DEFAULT_RESEARCH_DIR / "tail_observer_previews"
DEFAULT_DESK_DB = Path(__file__).resolve().parent / "state" / "spx_pulse_desk.sqlite3"

DOMAINS = ("index", "option_quote", "flow", "control")


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    idx = min(len(sorted_vals) - 1, max(0, int(math.ceil((pct / 100.0) * len(sorted_vals)) - 1)))
    return round(sorted_vals[idx], 2)


def summarize_latencies(samples: dict[str, list[float]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for k, vals in sorted(samples.items()):
        if not vals:
            out[k] = {"count": 0, "p50": None, "p95": None, "max": None}
            continue
        s = sorted(vals)
        out[k] = {
            "count": len(s),
            "p50": _percentile(s, 50.0),
            "p95": _percentile(s, 95.0),
            "max": round(s[-1], 2),
        }
    return out


class TailObserverStore:
    """Isolated SQLite storage for Stage-A SPX tail observations, counters, gaps, and frozen cards."""

    def __init__(
        self,
        db_path: Path | str = DEFAULT_OBSERVER_DB,
        *,
        read_only: bool = False,
        busy_timeout_ms: int = 1500,
    ) -> None:
        self.path = Path(db_path)
        self.read_only = read_only
        if read_only:
            uri = f"{self.path.resolve().as_uri()}?mode=ro"
            self.conn = sqlite3.connect(uri, uri=True, check_same_thread=False, timeout=max(0.5, busy_timeout_ms / 1000.0))
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=max(0.5, busy_timeout_ms / 1000.0))
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        if not read_only:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS observer_runs (
                    run_id TEXT PRIMARY KEY,
                    session_date_et TEXT NOT NULL,
                    version TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    started_at_utc TEXT NOT NULL,
                    closed_at_utc TEXT,
                    peak_rss_mb REAL,
                    notes TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS control_events (
                    ingest_seq INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    event_kind TEXT NOT NULL,
                    stream_kind TEXT NOT NULL DEFAULT '',
                    active_ticker TEXT NOT NULL DEFAULT '',
                    market_epoch INTEGER NOT NULL DEFAULT 0,
                    flow_epoch INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL,
                    event_at_utc TEXT NOT NULL,
                    received_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_ctrl_session_seq
                    ON control_events (session_date_et, ingest_seq);

                CREATE TABLE IF NOT EXISTS index_ticks (
                    ingest_seq INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    price REAL NOT NULL,
                    source TEXT NOT NULL,
                    quote_mode TEXT NOT NULL DEFAULT '',
                    connection_epoch INTEGER NOT NULL,
                    event_at_utc TEXT NOT NULL,
                    received_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    supplier_visible_at_utc TEXT,
                    quality_flag TEXT NOT NULL DEFAULT 'OK'
                );
                CREATE INDEX IF NOT EXISTS idx_idx_session_event
                    ON index_ticks (session_date_et, symbol, event_at_utc, ingest_seq);

                CREATE TABLE IF NOT EXISTS quote_snapshots (
                    ingest_seq INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    status TEXT NOT NULL,
                    reject_reason TEXT NOT NULL DEFAULT '',
                    bid REAL,
                    ask REAL,
                    bid_size INTEGER,
                    ask_size INTEGER,
                    quote_mode TEXT NOT NULL DEFAULT '',
                    confirmed INTEGER NOT NULL DEFAULT 0,
                    connection_epoch INTEGER NOT NULL,
                    event_at_utc TEXT,
                    received_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    supplier_visible_at_utc TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_quote_session_avail
                    ON quote_snapshots (session_date_et, symbol, available_at_utc, ingest_seq);

                CREATE TABLE IF NOT EXISTS flow_events (
                    ingest_seq INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    aggregate_key TEXT NOT NULL,
                    contract_symbol TEXT NOT NULL DEFAULT '',
                    rev_rank_json TEXT NOT NULL,
                    is_cancel INTEGER NOT NULL DEFAULT 0,
                    connection_epoch INTEGER NOT NULL,
                    event_at_utc TEXT,
                    received_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    supplier_visible_at_utc TEXT,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_flow_session_avail
                    ON flow_events (session_date_et, available_at_utc, ingest_seq);

                CREATE TABLE IF NOT EXISTS domain_gaps (
                    gap_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    domain TEXT NOT NULL,
                    gap_kind TEXT NOT NULL,
                    window_start_utc TEXT NOT NULL,
                    window_end_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    lost_count INTEGER NOT NULL DEFAULT 0,
                    notes TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_gaps_session_dom
                    ON domain_gaps (session_date_et, domain, available_at_utc);

                CREATE TABLE IF NOT EXISTS domain_counters (
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    domain TEXT NOT NULL,
                    received INTEGER NOT NULL,
                    rejected INTEGER NOT NULL,
                    coalesced INTEGER NOT NULL,
                    dropped INTEGER NOT NULL,
                    pending INTEGER NOT NULL,
                    persisted INTEGER NOT NULL,
                    latency_stats_json TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (run_id, domain)
                );

                CREATE TABLE IF NOT EXISTS checkpoint_snapshots (
                    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    version TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    checkpoint_id TEXT NOT NULL,
                    scheduled_at_utc TEXT NOT NULL,
                    issued_at_utc TEXT NOT NULL,
                    input_cutoff_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    verdict TEXT NOT NULL,
                    input_digest_sha256 TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    UNIQUE (session_date_et, version, mode, event_type, checkpoint_id)
                );
                """
            )

    def next_seq_base(self) -> int:
        mx = 0
        for tbl in ("control_events", "index_ticks", "quote_snapshots", "flow_events"):
            row = self.conn.execute(f"SELECT COALESCE(MAX(ingest_seq), 0) FROM {tbl}").fetchone()
            if row and int(row[0]) > mx:
                mx = int(row[0])
        return mx

    def prune_old_days(self, *, keep_days: int = 14, max_db_mb: float = 256.0, ref_day_et: str) -> None:
        if keep_days > 0:
            cutoff_day = (date.fromisoformat(ref_day_et) - timedelta(days=keep_days)).isoformat()
            with self.conn:
                for tbl in ("control_events", "index_ticks", "quote_snapshots", "flow_events", "domain_gaps", "domain_counters", "checkpoint_snapshots", "observer_runs"):
                    self.conn.execute(f"DELETE FROM {tbl} WHERE session_date_et < ?", (cutoff_day,))
        if max_db_mb > 0 and self.path.exists() and self.path.stat().st_size > max_db_mb * 1024 * 1024:
            # Trim oldest raw events from earlier days first while preserving checkpoint snapshots
            old_days = [r[0] for r in self.conn.execute("SELECT DISTINCT session_date_et FROM index_ticks WHERE session_date_et < ? ORDER BY session_date_et ASC LIMIT 2", (ref_day_et,)).fetchall()]
            if old_days:
                with self.conn:
                    for od in old_days:
                        for tbl in ("index_ticks", "quote_snapshots", "flow_events"):
                            self.conn.execute(f"DELETE FROM {tbl} WHERE session_date_et = ?", (od,))

    def close(self) -> None:
        self.conn.close()


class TailObserverRuntime:
    """Isolated non-blocking runtime bridging WS dispatch events into domain queues and Stage-A evaluator."""

    def __init__(
        self,
        *,
        db_path: Path | str = DEFAULT_OBSERVER_DB,
        session_date_et: str,
        active_ticker: str = "SPX",
        index_queue_size: int = 4096,
        quote_queue_size: int = 2048,
        flow_queue_size: int = 2048,
        batch_size: int = 200,
        flush_interval_sec: float = 0.25,
        retention_days: int = 14,
        max_db_mb: float = 256.0,
        now_fn: Callable[[], datetime] | None = None,
        enable_scheduler: bool = True,
        out_dir: Path | str | None = DEFAULT_PREVIEW_OUT_DIR,
    ) -> None:
        self.db_path = Path(db_path)
        self.store = TailObserverStore(self.db_path)
        self.session_date_et = str(session_date_et)
        self.active_ticker = str(active_ticker or "SPX").strip().upper()
        self.context_mode = "LIVE"
        self.now_fn = now_fn or (lambda: datetime.now(UTC))
        self.out_dir = Path(out_dir) if out_dir is not None else None
        self.run_id = f"tail-{self.session_date_et}-{uuid.uuid4().hex[:8]}"

        self.batch_size = max(1, int(batch_size))
        self.flush_interval_sec = max(0.02, float(flush_interval_sec))
        self.retention_days = int(retention_days)
        self.max_db_mb = float(max_db_mb)

        self.index_control_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=max(1, int(index_queue_size)))
        self.quote_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=max(1, int(quote_queue_size)))
        self.flow_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=max(1, int(flow_queue_size)))

        self._seq_lock = threading.Lock()
        self._seq = self.store.next_seq_base()

        self._cnt_lock = threading.Lock()
        self._counters: dict[str, dict[str, int]] = {
            d: {"received": 0, "rejected": 0, "coalesced": 0, "dropped": 0, "persisted": 0, "queued": 0, "buffered": 0}
            for d in DOMAINS
        }
        self._latencies: dict[str, list[float]] = {
            "index_src_to_rx_ms": [],
            "index_rx_to_avail_ms": [],
            "quote_src_to_rx_ms": [],
            "quote_rx_to_avail_ms": [],
            "flow_src_to_rx_ms": [],
            "flow_rx_to_avail_ms": [],
            "flush_latency_ms": [],
            "sched_to_issue_ms": [],
        }

        self._state_lock = threading.Lock()
        self._market_epoch = 0
        self._flow_epoch = 0
        self._confirmed_contracts: set[str] = set()
        self._index_ticks: list[dict[str, Any]] = []
        self._quote_states: dict[str, dict[str, Any]] = {}
        self._flow_events: list[dict[str, Any]] = []
        self._gaps: list[dict[str, Any]] = []
        self._watermarks: dict[str, int] = {d: 0 for d in DOMAINS}
        self._issued_checkpoints: set[str] = set()
        self._cp55_seen_first: dict[str, Any] | None = None

        self._pending_drop_gaps: list[dict[str, Any]] = []
        self._drop_gap_lock = threading.Lock()

        now_utc = self.now_fn()
        with self.store.conn:
            self.store.conn.execute(
                "INSERT INTO observer_runs (run_id, session_date_et, version, mode, started_at_utc) VALUES (?, ?, ?, ?, ?)",
                (self.run_id, self.session_date_et, VERSION, "live", now_utc.isoformat()),
            )
            existing = self.store.conn.execute(
                "SELECT checkpoint_id FROM checkpoint_snapshots WHERE session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview'",
                (self.session_date_et, VERSION),
            ).fetchall()
            for r in existing:
                self._issued_checkpoints.add(str(r[0]))
        try:
            self.store.prune_old_days(keep_days=self.retention_days, max_db_mb=self.max_db_mb, ref_day_et=self.session_date_et)
        except sqlite3.Error:
            pass

        self._stop = threading.Event()
        self._wake_worker = threading.Event()
        self._force_flush = threading.Event()
        self._flush_cv = threading.Condition()
        self._worker_thread = threading.Thread(target=self._worker_loop, name="tail-obs-worker", daemon=True)
        self._worker_thread.start()
        self._sched_thread: threading.Thread | None = None
        if enable_scheduler:
            self._mark_missed_before_startup(now_utc)
            self._sched_thread = threading.Thread(target=self._scheduler_loop, name="tail-obs-sched", daemon=True)
            self._sched_thread.start()

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _record_lat(self, name: str, val_ms: float) -> None:
        if not math.isfinite(val_ms):
            return
        with self._cnt_lock:
            arr = self._latencies[name]
            arr.append(val_ms)
            if len(arr) > 5000:
                del arr[:1000]

    def _record_drop(self, domain: str, seq: int, rx_dt: datetime) -> None:
        with self._cnt_lock:
            self._counters[domain]["dropped"] += 1
        gap = {
            "gap_id": f"drop:{self.run_id}:{domain}:{seq}",
            "run_id": self.run_id,
            "session_date_et": self.session_date_et,
            "domain": domain,
            "gap_kind": "QUEUE_DROP",
            "window_start_utc": rx_dt.isoformat(),
            "window_end_utc": rx_dt.isoformat(),
            "available_at_utc": rx_dt.isoformat(),
            "lost_count": 1,
            "notes": f"{domain} bounded queue full at ingest_seq={seq}",
        }
        with self._drop_gap_lock:
            self._pending_drop_gaps.append(gap)

    def ingest_raw_event(self, ev: dict[str, Any]) -> None:
        """Fast non-blocking WS tap entry point. Must NEVER lock on SQLite or raise."""
        if self._stop.is_set() or not isinstance(ev, dict):
            return
        dom_raw = str(ev.get("domain") or "").lower()
        if dom_raw == "index":
            # Filter out benign sibling ticker streams unless ticker == 'SPX'
            tk = str(ev.get("ticker") or "").strip().upper()
            ch = str(ev.get("channel") or "").lower()
            if tk != "SPX" and ch != "index-price":
                return
            if tk != "SPX":
                return
            target_dom = "index"
            q = self.index_control_q
        elif dom_raw == "control":
            target_dom = "control"
            q = self.index_control_q
        elif dom_raw == "option_quote":
            target_dom = "option_quote"
            q = self.quote_q
        elif dom_raw == "flow":
            target_dom = "flow"
            q = self.flow_q
        else:
            return

        rx_dt = ev.get("received_at")
        if not isinstance(rx_dt, datetime) or rx_dt.tzinfo is None:
            rx_dt = self.now_fn()
        rx_utc = rx_dt.astimezone(UTC)

        seq = self._next_seq()
        with self._cnt_lock:
            self._counters[target_dom]["received"] += 1
        try:
            q.put_nowait((seq, {**ev, "_rx_utc": rx_utc, "_target_dom": target_dom}))
            with self._cnt_lock:
                self._counters[target_dom]["queued"] += 1
            self._wake_worker.set()
        except queue.Full:
            self._record_drop(target_dom, seq, rx_utc)

    def on_context_change(self, *, mode: str, ticker: str, session_date_et: str) -> None:
        self.ingest_raw_event({
            "domain": "control",
            "event_kind": "context_change",
            "mode": str(mode).upper(),
            "active_ticker": str(ticker).upper(),
            "session_date_et": str(session_date_et),
            "received_at": self.now_fn(),
        })

    def _clear_windows_on_break(self, reason: str, at_utc: datetime, domain_scope: str) -> dict[str, Any]:
        self._quote_states.clear()
        self._cp55_seen_first = None
        return {
            "gap_id": f"break:{self.run_id}:{domain_scope}:{uuid.uuid4().hex[:8]}",
            "run_id": self.run_id,
            "session_date_et": self.session_date_et,
            "domain": domain_scope,
            "gap_kind": reason,
            "window_start_utc": at_utc.isoformat(),
            "window_end_utc": at_utc.isoformat(),
            "available_at_utc": at_utc.isoformat(),
            "lost_count": 0,
            "notes": f"stream break ({reason}) cleared transient state",
        }

    def _process_one_event(
        self,
        seq: int,
        ev: dict[str, Any],
        batch_ctrl: list[tuple[Any, ...]],
        batch_idx: list[tuple[Any, ...]],
        batch_quotes: dict[str, tuple[Any, ...]],
        batch_flow: list[tuple[Any, ...]],
        batch_gaps: list[dict[str, Any]],
    ) -> None:
        dom = ev["_target_dom"]
        rx_dt: datetime = ev["_rx_utc"]
        avail_dt = self.now_fn().astimezone(UTC)
        if avail_dt < rx_dt:
            avail_dt = rx_dt

        with self._state_lock:
            self._watermarks[dom] = max(self._watermarks[dom], seq)

        if dom == "control":
            kind = str(ev.get("event_kind") or "control")
            sess = str(ev.get("session_date_et") or self.session_date_et)
            atk = str(ev.get("active_ticker") or self.active_ticker).upper()
            with self._state_lock:
                if kind == "connected":
                    sk = str(ev.get("stream_kind") or "market")
                    if sk == "market":
                        self._market_epoch = int(ev.get("epoch") or (self._market_epoch + 1))
                        self._confirmed_contracts.clear()
                        self._quote_states.clear()
                    else:
                        self._flow_epoch = int(ev.get("epoch") or (self._flow_epoch + 1))
                elif kind == "disconnected":
                    sk = str(ev.get("stream_kind") or "market")
                    if sk == "market":
                        self._market_epoch = int(ev.get("epoch") or (self._market_epoch + 1))
                        self._confirmed_contracts.clear()
                        g = self._clear_windows_on_break("WS_DISCONNECT_MARKET", avail_dt, "all")
                        self._gaps.append(g)
                        batch_gaps.append(g)
                    else:
                        self._flow_epoch = int(ev.get("epoch") or (self._flow_epoch + 1))
                        g = {
                            "gap_id": f"break:{self.run_id}:flow:{uuid.uuid4().hex[:8]}",
                            "run_id": self.run_id,
                            "session_date_et": self.session_date_et,
                            "domain": "flow",
                            "gap_kind": "WS_DISCONNECT_FLOW",
                            "window_start_utc": avail_dt.isoformat(),
                            "window_end_utc": avail_dt.isoformat(),
                            "available_at_utc": avail_dt.isoformat(),
                            "lost_count": 0,
                            "notes": "flow WS disconnected",
                        }
                        self._gaps.append(g)
                        batch_gaps.append(g)
                elif kind == "ticker_switch":
                    self.active_ticker = atk
                    self.session_date_et = sess
                    self._market_epoch = int(ev.get("market_epoch") or (self._market_epoch + 1))
                    self._flow_epoch = int(ev.get("flow_epoch") or (self._flow_epoch + 1))
                    self._confirmed_contracts.clear()
                    g = self._clear_windows_on_break("TICKER_SWITCH", avail_dt, "all")
                    self._gaps.append(g)
                    batch_gaps.append(g)
                elif kind == "context_change":
                    new_mode = str(ev.get("mode") or self.context_mode).upper()
                    if new_mode != self.context_mode or atk != self.active_ticker or sess != self.session_date_et:
                        self.context_mode = new_mode
                        self.active_ticker = atk
                        self.session_date_et = sess
                        self._market_epoch += 1
                        self._flow_epoch += 1
                        self._confirmed_contracts.clear()
                        g = self._clear_windows_on_break("CONTEXT_CHANGE", avail_dt, "all")
                        self._gaps.append(g)
                        batch_gaps.append(g)
                elif kind == "sub_ack":
                    ep = int(ev["epoch"]) if ev.get("epoch") is not None else self._market_epoch
                    if ep == self._market_epoch:
                        self._confirmed_contracts = {str(s).upper() for s in (ev.get("confirmed") or [])}

            batch_ctrl.append((
                seq, self.run_id, self.session_date_et, kind,
                str(ev.get("stream_kind") or ""), self.active_ticker,
                self._market_epoch, self._flow_epoch,
                json.dumps({k: v for k, v in ev.items() if k not in ("_rx_utc", "_target_dom", "received_at")}, default=str),
                rx_dt.isoformat(), rx_dt.isoformat(), avail_dt.isoformat(),
            ))
            with self._cnt_lock:
                self._counters["control"]["buffered"] += 1
            return

        if dom == "index":
            # Reject non-LIVE, non-SPX active ticker, wrong channel, invalid price/ts, future ts, or invalid mode
            ch = str(ev.get("channel") or "").lower()
            ev_dt = parse_ts_utc(ev.get("raw_ts"))
            px = finite_float(ev.get("raw_price"), positive=True)
            out_m = str(ev.get("outer_mode")).strip().lower() if ev.get("outer_mode") not in (None, "") else None
            in_m = str(ev.get("inner_mode")).strip().lower() if ev.get("inner_mode") not in (None, "") else None
            sv_dt = parse_ts_utc(ev.get("supplier_visible_at")) if ev.get("supplier_visible_at") is not None else None
            if (ev.get("supplier_visible_at") is not None and sv_dt is None) or (sv_dt is not None and sv_dt > avail_dt):
                with self._cnt_lock:
                    self._counters["index"]["rejected"] += 1
                return
            mode_bad = (out_m in ("snapshot", "unknown")) or (in_m in ("snapshot", "unknown")) or (out_m and in_m and out_m != in_m)
            ep = int(ev.get("epoch") or 0)
            with self._state_lock:
                ctx_ok = (self.context_mode == "LIVE" and self.active_ticker == "SPX" and ep == self._market_epoch)
                cur_sess = self.session_date_et
            if (not ctx_ok) or ch != "index-price" or ev_dt is None or px is None or ev_dt > rx_dt or mode_bad or ev_dt.astimezone(ET).date().isoformat() != cur_sess:
                with self._cnt_lock:
                    self._counters["index"]["rejected"] += 1
                return

            self._record_lat("index_src_to_rx_ms", (rx_dt - ev_dt).total_seconds() * 1000.0)
            self._record_lat("index_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0)

            tick_row = {
                "ingest_seq": seq,
                "run_id": self.run_id,
                "session_date_et": cur_sess,
                "symbol": "SPX",
                "price": px,
                "source": "nightwatch_ws.index_price",
                "quote_mode": in_m or out_m or "live",
                "connection_epoch": ep,
                "event_at_utc": ev_dt.isoformat(),
                "received_at_utc": rx_dt.isoformat(),
                "available_at_utc": avail_dt.isoformat(),
                "supplier_visible_at_utc": sv_dt.isoformat() if sv_dt else None,
                "quality_flag": "OK",
            }
            with self._state_lock:
                self._index_ticks.append(tick_row)
                if len(self._index_ticks) > 30000:
                    del self._index_ticks[:5000]
            batch_idx.append((
                seq, self.run_id, cur_sess, "SPX", px, "nightwatch_ws.index_price",
                tick_row["quote_mode"], ep, tick_row["event_at_utc"],
                tick_row["received_at_utc"], tick_row["available_at_utc"],
                tick_row["supplier_visible_at_utc"], "OK",
            ))
            with self._cnt_lock:
                self._counters["index"]["buffered"] += 1
            return

        if dom == "option_quote":
            sym = str(ev.get("symbol") or "").strip().upper()
            out_m_raw = ev.get("outer_mode")
            in_m_raw = ev.get("inner_mode")
            out_m = str(out_m_raw).strip().lower() if out_m_raw not in (None, "") else None
            in_m = str(in_m_raw).strip().lower() if in_m_raw not in (None, "") else None
            ev_dt = parse_ts_utc(ev.get("raw_ts"))
            sv_raw = ev.get("supplier_visible_at")
            sv_dt = parse_ts_utc(sv_raw) if sv_raw is not None else None
            bid = finite_float(ev.get("bid"), positive=True)
            ask = finite_float(ev.get("ask"), positive=True)
            ep = int(ev.get("epoch") or 0)
            confirmed_flag = bool(ev.get("confirmed"))

            with self._state_lock:
                ctx_ok = (self.context_mode == "LIVE" and self.active_ticker == "SPX" and ep == self._market_epoch)
                cur_sess = self.session_date_et
                is_conf = confirmed_flag or (sym in self._confirmed_contracts)

            try:
                occ_tk, exp, _, _ = parse_occ_symbol(sym)
                occ_ok = (occ_tk == "SPXW" and exp == cur_sess)
            except ValueError:
                occ_ok = False

            reject_reason: str | None = None
            if not ctx_ok:
                reject_reason = "STALE_EPOCH_OR_NON_LIVE_CTX"
            elif not occ_ok:
                reject_reason = "NOT_SAME_DAY_SPXW"
            elif not is_conf:
                reject_reason = "UNCONFIRMED_CONTRACT"
            elif out_m and in_m and out_m != in_m:
                reject_reason = f"MODE_CONFLICT_{out_m}_{in_m}"
            else:
                eff_mode = in_m or out_m or ""
                if eff_mode != "live":
                    reject_reason = f"BAD_MODE_{eff_mode or 'MISSING'}"
                elif ev_dt is None:
                    reject_reason = "BAD_OR_MISSING_TS"
                elif ev_dt > rx_dt:
                    reject_reason = "FUTURE_QUOTED_AT"
                elif (sv_raw is not None and sv_dt is None) or (sv_dt is not None and sv_dt > avail_dt):
                    reject_reason = "FUTURE_SUPPLIER_VISIBLE"
                elif (avail_dt - rx_dt).total_seconds() > MAX_DELAY_SEC:
                    reject_reason = "CONSUMER_LAG_GT_2S"
                elif bid is None or ask is None or ask < bid:
                    reject_reason = "CROSSED_OR_NONPOS_QUOTES"

            eff_mode_str = (in_m or out_m or "missing")
            bsz = ev.get("bid_size")
            asz = ev.get("ask_size")
            q_state = {
                "ingest_seq": seq,
                "run_id": self.run_id,
                "session_date_et": cur_sess,
                "symbol": sym,
                "status": "VALID" if reject_reason is None else "REJECTED",
                "reject_reason": reject_reason or "",
                "bid": bid,
                "ask": ask,
                "bid_size": int(bsz) if isinstance(bsz, (int, float)) and not isinstance(bsz, bool) else None,
                "ask_size": int(asz) if isinstance(asz, (int, float)) and not isinstance(asz, bool) else None,
                "quote_mode": eff_mode_str,
                "confirmed": bool(is_conf),
                "connection_epoch": ep,
                "event_at_utc": ev_dt.isoformat() if ev_dt else None,
                "received_at_utc": rx_dt.isoformat(),
                "available_at_utc": avail_dt.isoformat(),
                "supplier_visible_at_utc": sv_dt.isoformat() if sv_dt else None,
            }

            if reject_reason is None and ev_dt is not None:
                self._record_lat("quote_src_to_rx_ms", (rx_dt - ev_dt).total_seconds() * 1000.0)
                self._record_lat("quote_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0)

            if occ_ok and sym:
                with self._state_lock:
                    # Latest invalid quote overwrites prior valid quote (no fallback!)
                    self._quote_states[sym] = q_state
                with self._cnt_lock:
                    if sym in batch_quotes:
                        self._counters["option_quote"]["coalesced"] += 1
                    else:
                        self._counters["option_quote"]["buffered"] += 1
                batch_quotes[sym] = (
                    seq, self.run_id, cur_sess, sym, q_state["status"], q_state["reject_reason"],
                    bid, ask, q_state["bid_size"], q_state["ask_size"], eff_mode_str,
                    int(bool(is_conf)), ep, q_state["event_at_utc"], q_state["received_at_utc"],
                    q_state["available_at_utc"], q_state["supplier_visible_at_utc"],
                )
            else:
                with self._cnt_lock:
                    self._counters["option_quote"]["rejected"] += 1
            return

        if dom == "flow":
            with self._state_lock:
                ctx_ok = (self.context_mode == "LIVE" and self.active_ticker == "SPX" and int(ev.get("epoch") or 0) == self._flow_epoch)
                cur_sess = self.session_date_et
            if not ctx_ok:
                with self._cnt_lock:
                    self._counters["flow"]["rejected"] += 1
                return
            key = aggregate_key(ev)
            rank = flow_revision_rank(ev)
            is_cancel = 1 if rank[2] else 0
            raw_sym = str(ev.get("contract_symbol") or "").strip().upper().split(":")[-1]
            occ_dt = parse_ts_utc(ev.get("occurred_at") or ev.get("timestamp"))
            sv_raw = ev.get("supplier_visible_at") if "supplier_visible_at" in ev else ev.get("available_at")
            sv_dt = parse_ts_utc(sv_raw) if sv_raw is not None else None
            if (sv_raw is not None and sv_dt is None) or (sv_dt is not None and sv_dt > avail_dt):
                with self._cnt_lock:
                    self._counters["flow"]["rejected"] += 1
                return

            if not key:
                with self._cnt_lock:
                    self._counters["flow"]["rejected"] += 1
                return
            if not is_cancel:
                if not raw_sym or occ_dt is None or occ_dt > rx_dt:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
                try:
                    occ_tk, exp, _, _ = parse_occ_symbol(raw_sym)
                except ValueError:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
                if occ_tk != "SPXW" or exp != cur_sess:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
                if ev.get("kind") not in (None, "order"):
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
                if finite_float(ev.get("premium_usd"), positive=True) is None or finite_float(ev.get("contracts"), positive=True) is None:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
            else:
                # Cancel must still pass into causal reconstructor unless it unambiguously belongs to another symbol/expiry
                if raw_sym:
                    try:
                        occ_tk, exp, _, _ = parse_occ_symbol(raw_sym)
                        if occ_tk != "SPXW" or exp != cur_sess:
                            with self._cnt_lock:
                                self._counters["flow"]["rejected"] += 1
                            return
                    except ValueError:
                        pass  # allow reconstruct_flow_as_of to flag UNATTRIBUTABLE_CANCEL

            if occ_dt is not None:
                self._record_lat("flow_src_to_rx_ms", (rx_dt - occ_dt).total_seconds() * 1000.0)
            self._record_lat("flow_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0)

            clean_payload = {k: v for k, v in ev.items() if k not in ("_rx_utc", "_target_dom", "received_at")}
            row_obj = {
                "ingest_seq": seq,
                "run_id": self.run_id,
                "session_date_et": cur_sess,
                "aggregate_key": key,
                "contract_symbol": raw_sym,
                "rev_rank": list(rank),
                "is_cancel": is_cancel,
                "connection_epoch": int(ev.get("epoch") or 0),
                "event_at_utc": occ_dt.isoformat() if occ_dt else None,
                "received_at_utc": rx_dt.isoformat(),
                "available_at_utc": avail_dt.isoformat(),
                "supplier_visible_at_utc": sv_dt.isoformat() if sv_dt else None,
                "payload": clean_payload,
            }
            with self._state_lock:
                self._flow_events.append(row_obj)
                if len(self._flow_events) > 20000:
                    del self._flow_events[:4000]
            batch_flow.append((
                seq, self.run_id, cur_sess, key, raw_sym, json.dumps(list(rank)),
                is_cancel, row_obj["connection_epoch"], row_obj["event_at_utc"],
                row_obj["received_at_utc"], row_obj["available_at_utc"],
                row_obj["supplier_visible_at_utc"], json.dumps(clean_payload, default=str),
            ))
            with self._cnt_lock:
                self._counters["flow"]["buffered"] += 1

    def _drain_pending_drop_gaps(self) -> list[dict[str, Any]]:
        with self._drop_gap_lock:
            out = list(self._pending_drop_gaps)
            self._pending_drop_gaps.clear()
        if out:
            with self._state_lock:
                self._gaps.extend(out)
        return out

    def _flush_batches(
        self,
        batch_ctrl: list[tuple[Any, ...]],
        batch_idx: list[tuple[Any, ...]],
        batch_quotes: dict[str, tuple[Any, ...]],
        batch_flow: list[tuple[Any, ...]],
        batch_gaps: list[dict[str, Any]],
    ) -> None:
        drop_gaps = self._drain_pending_drop_gaps()
        all_gaps = [*batch_gaps, *drop_gaps]
        if not (batch_ctrl or batch_idx or batch_quotes or batch_flow or all_gaps):
            return

        t0 = time.monotonic()
        # Normalize quote coalescing vs rejected accounting cleanly:
        # Each quote row entering `batch_quotes[sym]` represents 1 surviving row per unique sym in this batch;
        # any previously displaced item in `batch_quotes` MUST be counted as coalesced (unless already rejected? Wait:
        # simpler and exact: reject counts ONLY unbuffered immediately-rejected rows; rows entering `batch_quotes`
        # are NEVER pre-counted as rejected! So displacing an earlier `batch_quotes[sym]` row ALWAYS adds +1 to coalesced,
        # and flushing `len(batch_quotes)` rows adds +len(batch_quotes) to persisted!).
        quote_rows = list(batch_quotes.values())
        try:
            with self.store.conn:
                if batch_ctrl:
                    self.store.conn.executemany(
                        "INSERT INTO control_events (ingest_seq, run_id, session_date_et, event_kind, stream_kind, active_ticker, market_epoch, flow_epoch, payload_json, event_at_utc, received_at_utc, available_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        batch_ctrl,
                    )
                if batch_idx:
                    self.store.conn.executemany(
                        "INSERT INTO index_ticks (ingest_seq, run_id, session_date_et, symbol, price, source, quote_mode, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc, quality_flag) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        batch_idx,
                    )
                if quote_rows:
                    self.store.conn.executemany(
                        "INSERT INTO quote_snapshots (ingest_seq, run_id, session_date_et, symbol, status, reject_reason, bid, ask, bid_size, ask_size, quote_mode, confirmed, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        quote_rows,
                    )
                if batch_flow:
                    self.store.conn.executemany(
                        "INSERT INTO flow_events (ingest_seq, run_id, session_date_et, aggregate_key, contract_symbol, rev_rank_json, is_cancel, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc, payload_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        batch_flow,
                    )
                if all_gaps:
                    self.store.conn.executemany(
                        "INSERT OR IGNORE INTO domain_gaps (gap_id, run_id, session_date_et, domain, gap_kind, window_start_utc, window_end_utc, available_at_utc, lost_count, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [
                            (
                                g["gap_id"], g["run_id"], g["session_date_et"], g["domain"], g["gap_kind"],
                                g["window_start_utc"], g["window_end_utc"], g["available_at_utc"],
                                int(g.get("lost_count") or 0), str(g.get("notes") or ""),
                            )
                            for g in all_gaps
                        ],
                    )
            with self._cnt_lock:
                self._counters["control"]["persisted"] += len(batch_ctrl)
                self._counters["control"]["buffered"] -= len(batch_ctrl)
                self._counters["index"]["persisted"] += len(batch_idx)
                self._counters["index"]["buffered"] -= len(batch_idx)
                self._counters["option_quote"]["persisted"] += len(quote_rows)
                self._counters["option_quote"]["buffered"] -= len(quote_rows)
                self._counters["flow"]["persisted"] += len(batch_flow)
                self._counters["flow"]["buffered"] -= len(batch_flow)
            self._record_lat("flush_latency_ms", (time.monotonic() - t0) * 1000.0)
        except sqlite3.Error as exc:
            # DB lock or disk failure MUST degrade cleanly and NEVER crash or block WS receiver!
            now_iso = self.now_fn().astimezone(UTC).isoformat()
            err_gap = {
                "gap_id": f"db_err:{self.run_id}:{uuid.uuid4().hex[:8]}",
                "run_id": self.run_id,
                "session_date_et": self.session_date_et,
                "domain": "all",
                "gap_kind": "DB_WRITE_FAILED",
                "window_start_utc": now_iso,
                "window_end_utc": now_iso,
                "available_at_utc": now_iso,
                "lost_count": len(batch_ctrl) + len(batch_idx) + len(quote_rows) + len(batch_flow),
                "notes": str(exc)[:180],
            }
            with self._state_lock:
                self._gaps.append(err_gap)
            with self._cnt_lock:
                self._counters["control"]["dropped"] += len(batch_ctrl)
                self._counters["control"]["buffered"] -= len(batch_ctrl)
                self._counters["index"]["dropped"] += len(batch_idx)
                self._counters["index"]["buffered"] -= len(batch_idx)
                self._counters["option_quote"]["dropped"] += len(quote_rows)
                self._counters["option_quote"]["buffered"] -= len(quote_rows)
                self._counters["flow"]["dropped"] += len(batch_flow)
                self._counters["flow"]["buffered"] -= len(batch_flow)

        batch_ctrl.clear()
        batch_idx.clear()
        batch_quotes.clear()
        batch_flow.clear()
        batch_gaps.clear()

    def _worker_loop(self) -> None:
        batch_ctrl: list[tuple[Any, ...]] = []
        batch_idx: list[tuple[Any, ...]] = []
        batch_quotes: dict[str, tuple[Any, ...]] = {}
        batch_flow: list[tuple[Any, ...]] = []
        batch_gaps: list[dict[str, Any]] = []
        last_flush = time.monotonic()

        while not self._stop.is_set() or not self.index_control_q.empty() or not self.quote_q.empty() or not self.flow_q.empty():
            did_work = False
            # Strict priority: control/index first so high-volume option quotes never delay index ingestion!
            for q in (self.index_control_q, self.flow_q, self.quote_q):
                pulled = 0
                while pulled < self.batch_size:
                    try:
                        seq, ev = q.get_nowait()
                    except queue.Empty:
                        break
                    with self._cnt_lock:
                        self._counters[ev["_target_dom"]]["queued"] -= 1
                    self._process_one_event(seq, ev, batch_ctrl, batch_idx, batch_quotes, batch_flow, batch_gaps)
                    did_work = True
                    pulled += 1

            total_buf = len(batch_ctrl) + len(batch_idx) + len(batch_quotes) + len(batch_flow) + len(batch_gaps)
            flush_due = (
                total_buf >= self.batch_size
                or (total_buf > 0 and (time.monotonic() - last_flush) >= self.flush_interval_sec)
                or (total_buf > 0 and self._force_flush.is_set())
                or (self._stop.is_set() and total_buf > 0)
            )
            if flush_due:
                self._flush_batches(batch_ctrl, batch_idx, batch_quotes, batch_flow, batch_gaps)
                last_flush = time.monotonic()
            elif not did_work:
                if self._pending_drop_gaps:
                    self._flush_batches(batch_ctrl, batch_idx, batch_quotes, batch_flow, batch_gaps)
                queues_empty = self.index_control_q.empty() and self.quote_q.empty() and self.flow_q.empty()
                if queues_empty and not (batch_ctrl or batch_idx or batch_quotes or batch_flow or batch_gaps or self._pending_drop_gaps):
                    self._force_flush.clear()
                    with self._flush_cv:
                        self._flush_cv.notify_all()
                self._wake_worker.wait(timeout=self.flush_interval_sec)
                self._wake_worker.clear()

        if batch_ctrl or batch_idx or batch_quotes or batch_flow or batch_gaps or self._pending_drop_gaps:
            self._flush_batches(batch_ctrl, batch_idx, batch_quotes, batch_flow, batch_gaps)
        self._force_flush.clear()
        with self._flush_cv:
            self._flush_cv.notify_all()

    def _mark_missed_before_startup(self, now_utc: datetime) -> None:
        sched = session_checkpoints(self.session_date_et)
        if not sched["is_trading_day"]:
            return
        for cid in ALL_CHECKPOINTS:
            meta = sched["checkpoints"][cid]
            if now_utc >= meta["window_end_dt"] and cid not in self._issued_checkpoints:
                self.issue_checkpoint_now(cid, issued_at=now_utc, missed=True)

    def issue_checkpoint_now(self, checkpoint_id: str, *, issued_at: datetime, missed: bool = False) -> dict[str, Any] | None:
        self.flush(timeout_sec=0.15)
        with self._state_lock:
            if checkpoint_id in self._issued_checkpoints:
                return None
            ticks = list(self._index_ticks)
            quotes = dict(self._quote_states)
            flows = list(self._flow_events)
            gaps = [*self._gaps]
            watermarks = dict(self._watermarks)
            ep = self._market_epoch
            sess = self.session_date_et

        snap = evaluate_checkpoint(
            session_date_et=sess,
            checkpoint_id=checkpoint_id,
            mode="live",
            issued_at=issued_at.astimezone(UTC),
            index_ticks=ticks,
            quote_states=quotes,
            flow_events=flows,
            gaps=gaps,
            domain_watermarks=watermarks,
            active_epoch=ep,
            missed=missed,
        )
        try:
            with self.store.conn:
                cur = self.store.conn.execute(
                    """
                    INSERT OR IGNORE INTO checkpoint_snapshots (
                        run_id, session_date_et, version, mode, event_type, checkpoint_id,
                        scheduled_at_utc, issued_at_utc, input_cutoff_utc, status, verdict,
                        input_digest_sha256, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self.run_id, sess, VERSION, "live", snap["event_type"], checkpoint_id,
                        snap["scheduled_at_utc"], snap["issued_at_utc"], snap["input_cutoff_utc"],
                        snap["status"], snap["verdict"], snap["input_digest_sha256"],
                        json.dumps(snap, ensure_ascii=False, allow_nan=False),
                    ),
                )
            with self._state_lock:
                self._issued_checkpoints.add(checkpoint_id)
            if cur.rowcount == 1 and not missed:
                self._record_lat("sched_to_issue_ms", float(snap["scheduled_to_issued_ms"]))
            return snap if cur.rowcount == 1 else None
        except sqlite3.Error as exc:
            now_iso = self.now_fn().astimezone(UTC).isoformat()
            with self._state_lock:
                self._gaps.append({
                    "gap_id": f"cp_db_err:{self.run_id}:{checkpoint_id}",
                    "run_id": self.run_id,
                    "session_date_et": sess,
                    "domain": "all",
                    "gap_kind": "CHECKPOINT_PERSIST_FAILED",
                    "window_start_utc": now_iso,
                    "window_end_utc": now_iso,
                    "available_at_utc": now_iso,
                    "lost_count": 1,
                    "notes": str(exc)[:180],
                })
            return None

    def _scheduler_loop(self) -> None:
        sched = session_checkpoints(self.session_date_et)
        if not sched["is_trading_day"]:
            return
        while not self._stop.is_set():
            now_utc = self.now_fn().astimezone(UTC)
            pending_next: list[tuple[datetime, str, datetime]] = []
            for cid in ALL_CHECKPOINTS:
                if cid in self._issued_checkpoints:
                    continue
                meta = sched["checkpoints"][cid]
                if now_utc >= meta["window_end_dt"]:
                    self.issue_checkpoint_now(cid, issued_at=now_utc, missed=True)
                else:
                    pending_next.append((meta["scheduled_dt"], cid, meta["window_end_dt"]))
            if not pending_next:
                break
            pending_next.sort(key=lambda x: x[0])
            sched_dt, cid, win_end_dt = pending_next[0]
            if now_utc < sched_dt:
                wait_s = min(1.0, max(0.01, (sched_dt - now_utc).total_seconds()))
                self._stop.wait(timeout=wait_s)
                continue
            # Inside [T, T+3s): for CP_55 wait briefly for first SPX tick inside window before issuing
            if cid == "CP_55":
                while not self._stop.is_set():
                    cur_now = self.now_fn().astimezone(UTC)
                    with self._state_lock:
                        has_ft = any(
                            sched_dt <= (parse_ts_utc(r.get("event_at_utc")) or cur_now + timedelta(seconds=1)) < cur_now
                            and (parse_ts_utc(r.get("available_at_utc")) or cur_now + timedelta(seconds=1)) <= cur_now
                            for r in self._index_ticks
                        )
                    if has_ft or cur_now >= (sched_dt + timedelta(seconds=2.7)):
                        self.issue_checkpoint_now(cid, issued_at=cur_now, missed=False)
                        break
                    self._stop.wait(timeout=0.05)
            else:
                self.issue_checkpoint_now(cid, issued_at=self.now_fn().astimezone(UTC), missed=False)

    def _pending_total(self) -> int:
        with self._cnt_lock:
            return sum(int(self._counters[d]["queued"]) + int(self._counters[d]["buffered"]) for d in DOMAINS)

    def flush(self, timeout_sec: float = 2.0) -> None:
        deadline = time.monotonic() + timeout_sec
        self._force_flush.set()
        self._wake_worker.set()
        while time.monotonic() < deadline:
            queues_empty = self.index_control_q.empty() and self.quote_q.empty() and self.flow_q.empty()
            if queues_empty and self._pending_total() == 0 and not self._pending_drop_gaps:
                self._force_flush.clear()
                return
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            with self._flush_cv:
                self._flush_cv.wait(timeout=min(0.02, rem))

    def accounting_snapshot(self) -> dict[str, dict[str, Any]]:
        with self._cnt_lock:
            out: dict[str, dict[str, Any]] = {}
            for d in DOMAINS:
                c = self._counters[d]
                out[d] = {
                    "received": int(c["received"]),
                    "rejected": int(c["rejected"]),
                    "coalesced": int(c["coalesced"]),
                    "dropped": int(c["dropped"]),
                    "pending": int(c["queued"]) + int(c["buffered"]),
                    "persisted": int(c["persisted"]),
                }
            return out

    def runtime_stats(self) -> dict[str, Any]:
        rss_raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_mb = round(rss_raw / (1024 * 1024), 2) if sys.platform == "darwin" else round(rss_raw / 1024.0, 2)
        db_bytes = self.db_path.stat().st_size if self.db_path.exists() else 0
        return {"peak_rss_mb": rss_mb, "db_size_bytes": db_bytes}

    def close(self) -> None:
        self._stop.set()
        self._wake_worker.set()
        self._worker_thread.join(timeout=3.0)
        if self._sched_thread is not None:
            self._sched_thread.join(timeout=2.0)

        acc = self.accounting_snapshot()
        with self._cnt_lock:
            lat = summarize_latencies(self._latencies)
        rts = self.runtime_stats()
        now_iso = self.now_fn().astimezone(UTC).isoformat()
        try:
            with self.store.conn:
                for dom, row in acc.items():
                    self.store.conn.execute(
                        """
                        INSERT OR REPLACE INTO domain_counters (
                            run_id, session_date_et, domain, received, rejected, coalesced,
                            dropped, pending, persisted, latency_stats_json, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            self.run_id, self.session_date_et, dom,
                            row["received"], row["rejected"], row["coalesced"],
                            row["dropped"], row["pending"], row["persisted"],
                            json.dumps(lat), now_iso,
                        ),
                    )
                self.store.conn.execute(
                    "UPDATE observer_runs SET closed_at_utc=?, peak_rss_mb=? WHERE run_id=?",
                    (now_iso, rts["peak_rss_mb"], self.run_id),
                )
        except sqlite3.Error:
            pass
        self.store.close()


def replay_session(
    session_date_et: str,
    *,
    db_path: Path | str = DEFAULT_OBSERVER_DB,
    out_dir: Path | str | None = DEFAULT_PREVIEW_OUT_DIR,
) -> dict[str, Any]:
    """Deterministic zero-network offline replay from isolated `spx_tail_observer.sqlite3`.

    Applies persisted index ticks, quote snapshots, flow events, control breaks, and gaps
    strictly in `(available_at_utc, ingest_seq)` order, compares against any frozen `'live'`
    checkpoint digests, and renders the 3 Stage-A local preview cards + quality report.
    """
    db_p = Path(db_path)
    if not db_p.is_file():
        raise FileNotFoundError(f"Observer DB not found: {db_p}")
    sched = session_checkpoints(session_date_et)
    if not sched["is_trading_day"]:
        raise ValueError(f"{session_date_et} is not a NYSE trading day")

    with closing(TailObserverStore(db_p, read_only=True)) as store:
        ctrl_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM control_events WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                (session_date_et,),
            ).fetchall()
        ]
        idx_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM index_ticks WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                (session_date_et,),
            ).fetchall()
        ]
        quote_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM quote_snapshots WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                (session_date_et,),
            ).fetchall()
        ]
        flow_rows = [
            {
                **dict(r),
                "payload": json.loads(r["payload_json"]) if r["payload_json"] else {},
            }
            for r in store.conn.execute(
                "SELECT * FROM flow_events WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                (session_date_et,),
            ).fetchall()
        ]
        gap_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM domain_gaps WHERE session_date_et=? ORDER BY available_at_utc ASC, gap_id ASC",
                (session_date_et,),
            ).fetchall()
        ]
        ctr_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM domain_counters WHERE session_date_et=? ORDER BY updated_at_utc ASC",
                (session_date_et,),
            ).fetchall()
        ]
        live_cp_rows = {
            str(r["checkpoint_id"]): dict(r)
            for r in store.conn.execute(
                "SELECT * FROM checkpoint_snapshots WHERE session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview'",
                (session_date_et, VERSION),
            ).fetchall()
        }
        run_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM observer_runs WHERE session_date_et=? ORDER BY started_at_utc ASC",
                (session_date_et,),
            ).fetchall()
        ]

    # Build canonical unified timeline ordered by (available_at_utc, ingest_seq)
    timeline: list[tuple[str, int, str, dict[str, Any]]] = []
    for r in ctrl_rows:
        timeline.append((str(r["available_at_utc"]), int(r["ingest_seq"]), "control", r))
    for r in idx_rows:
        timeline.append((str(r["available_at_utc"]), int(r["ingest_seq"]), "index", r))
    for r in quote_rows:
        timeline.append((str(r["available_at_utc"]), int(r["ingest_seq"]), "option_quote", r))
    for r in flow_rows:
        timeline.append((str(r["available_at_utc"]), int(r["ingest_seq"]), "flow", r))
    timeline.sort(key=lambda item: (item[0], item[1]))

    replay_snaps: list[dict[str, Any]] = []
    live_match_details: dict[str, Any] = {}

    for cid in ALL_CHECKPOINTS:
        cp_meta = sched["checkpoints"][cid]
        live_row = live_cp_rows.get(cid)
        if live_row is not None:
            cutoff_dt = parse_ts_utc(live_row["input_cutoff_utc"]) or cp_meta["window_end_dt"]
            was_missed = str(live_row["status"]) == "MISSED"
        else:
            cutoff_dt = cp_meta["scheduled_dt"] + timedelta(seconds=1.0)
            was_missed = False

        # Reconstruct exact state visible strictly <= cutoff_dt in (available_at_utc, ingest_seq) order
        replay_ticks: list[dict[str, Any]] = []
        replay_quotes: dict[str, dict[str, Any]] = {}
        replay_flows: list[dict[str, Any]] = []
        watermarks = {d: 0 for d in DOMAINS}
        active_ep = 0

        for av_s, seq, dom, r in timeline:
            av_dt = parse_ts_utc(av_s)
            if av_dt is None or av_dt > cutoff_dt:
                break
            watermarks[dom] = max(watermarks[dom], seq)
            if dom == "control":
                ek = str(r.get("event_kind") or "")
                if ek in ("connected", "disconnected", "ticker_switch", "context_change"):
                    active_ep = int(r["market_epoch"]) if r.get("market_epoch") is not None else active_ep
                    if ek in ("disconnected", "ticker_switch", "context_change"):
                        replay_quotes.clear()
            elif dom == "index":
                replay_ticks.append(r)
            elif dom == "option_quote":
                replay_quotes[str(r["symbol"]).upper()] = r
            elif dom == "flow":
                replay_flows.append(r)

        vis_gaps = [g for g in gap_rows if (parse_ts_utc(g.get("available_at_utc")) or cutoff_dt + timedelta(seconds=1)) <= cutoff_dt]
        snap = evaluate_checkpoint(
            session_date_et=session_date_et,
            checkpoint_id=cid,
            mode="replay",
            issued_at=cutoff_dt,
            index_ticks=replay_ticks,
            quote_states=replay_quotes,
            flow_events=replay_flows,
            gaps=vis_gaps,
            domain_watermarks=watermarks,
            active_epoch=active_ep,
            missed=was_missed,
        )
        replay_snaps.append(snap)
        if live_row is not None:
            live_match_details[cid] = {
                "digest_match": snap["input_digest_sha256"] == live_row["input_digest_sha256"],
                "live_digest": live_row["input_digest_sha256"],
                "replay_digest": snap["input_digest_sha256"],
            }

    # Aggregate accounting across persisted runs for session_date_et
    agg_acc: dict[str, dict[str, int]] = {
        d: {"received": 0, "rejected": 0, "coalesced": 0, "dropped": 0, "pending": 0, "persisted": 0}
        for d in DOMAINS
    }
    lat_summary: dict[str, Any] = {}
    for row in ctr_rows:
        d = str(row["domain"])
        if d in agg_acc:
            for k in ("received", "rejected", "coalesced", "dropped", "pending", "persisted"):
                agg_acc[d][k] += int(row[k])
        try:
            parsed_lat = json.loads(row["latency_stats_json"])
            if isinstance(parsed_lat, dict):
                lat_summary.update(parsed_lat)
        except ValueError:
            pass

    if not ctr_rows:
        # Derive persisted-only summary when inspecting raw seeded fixtures
        agg_acc["index"]["persisted"] = len(idx_rows)
        agg_acc["index"]["received"] = len(idx_rows)
        agg_acc["option_quote"]["persisted"] = len(quote_rows)
        agg_acc["option_quote"]["received"] = len(quote_rows)
        agg_acc["flow"]["persisted"] = len(flow_rows)
        agg_acc["flow"]["received"] = len(flow_rows)
        agg_acc["control"]["persisted"] = len(ctrl_rows)
        agg_acc["control"]["received"] = len(ctrl_rows)

    peak_rss = max((float(r.get("peak_rss_mb") or 0.0) for r in run_rows), default=0.0)
    runtime_stats = {"peak_rss_mb": peak_rss, "db_size_bytes": db_p.stat().st_size}
    report_md = render_quality_report(
        session_date_et,
        mode="replay",
        accounting=agg_acc,
        latencies=lat_summary,
        gaps=gap_rows,
        checkpoints=replay_snaps,
        runtime_stats=runtime_stats,
    )
    report_payload = {
        "version": VERSION,
        "session_date_et": session_date_et,
        "mode": "replay",
        "accounting": agg_acc,
        "latencies": lat_summary,
        "gaps": gap_rows,
        "checkpoints": replay_snaps,
        "live_match": live_match_details,
        "runtime_stats": runtime_stats,
    }
    bundle_info = None
    if out_dir is not None:
        bundle_info = write_local_preview_bundle(
            Path(out_dir),
            session_date_et=session_date_et,
            mode="replay",
            checkpoints=replay_snaps,
            report_payload=report_payload,
            report_md=report_md,
        )
    return {
        "action": "replay",
        "session_date_et": session_date_et,
        "checkpoints_count": len(replay_snaps),
        "live_match_all": all(v["digest_match"] for v in live_match_details.values()) if live_match_details else None,
        "live_match": live_match_details,
        "accounting": agg_acc,
        "gaps_count": len(gap_rows),
        "bundle": bundle_info,
        "report": report_payload,
        "report_md": report_md,
    }


def diagnose_legacy_archive(
    session_date_et: str,
    *,
    research_dir: Path | str = DEFAULT_RESEARCH_DIR,
    desk_db: Path | str = DEFAULT_DESK_DB,
) -> dict[str, Any]:
    """Read-only T2-02 compliant indexed-prefix diagnostic of legacy `index.sqlite3` & `spx_ws_minutes`.

    Strictly filters `(session_date_et, dataset, ticker)` on `idx_archive_gaps_lookup` first,
    then `(dataset, session_date_et, ticker, event_at_utc)` on `idx_records_filter`.
    Never queries `bars_1m_v2` or full-table scans the ~63GB archive, and marks all legacy
    rows `UNVERIFIED`.
    """
    sched = session_checkpoints(session_date_et)
    if not sched["is_trading_day"]:
        raise ValueError(f"{session_date_et} is not a NYSE trading day")
    win_start_utc = sched["warmup_dt"].isoformat()
    win_end_utc = sched["close_dt"].isoformat()

    idx_path = Path(research_dir) / "index.sqlite3"
    gaps_by_ds: dict[str, dict[str, Any]] = {}
    records_by_ds: dict[str, dict[str, Any]] = {}
    query_plans: dict[str, str] = {}

    datasets = (
        ("pulse_index_tick", "SPX"),
        ("spx_heatmap_5m", "SPX"),
        ("pulse_gex_live", "SPX"),
        ("ws_option_quote", "SPX"),
        ("flow_ws_revision", "SPX"),
    )

    if idx_path.is_file():
        conn = sqlite3.connect(f"{idx_path.resolve().as_uri()}?mode=ro", uri=True, timeout=3.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 3000")
        try:
            for ds, tk in datasets:
                # 1) Probe archive_gaps via idx_archive_gaps_lookup covering index first (<= 10001 index entries, zero table hops)
                eqp_gap = " ".join(
                    str(r["detail"])
                    for r in conn.execute(
                        "EXPLAIN QUERY PLAN SELECT gap_kind, status, window_start_utc, window_end_utc, notes FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=?",
                        (session_date_et, ds, tk),
                    ).fetchall()
                )
                query_plans[f"gaps:{ds}"] = eqp_gap
                gap_probe_cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM (SELECT 1 FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=? LIMIT 10001)",
                        (session_date_et, ds, tk),
                    ).fetchone()[0]
                    or 0
                )
                gaps_day_high_volume = gap_probe_cnt > 10000
                if gaps_day_high_volume:
                    sample_g_rows = conn.execute(
                        "SELECT gap_kind, status, window_start_utc, window_end_utc, notes FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=? LIMIT 200",
                        (session_date_et, ds, tk),
                    ).fetchall()
                else:
                    g_rows = conn.execute(
                        "SELECT gap_kind, status, window_start_utc, window_end_utc, notes FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=? AND window_end_utc >= ? AND window_start_utc <= ?",
                        (session_date_et, ds, tk, win_start_utc, win_end_utc),
                    ).fetchall()
                    sample_g_rows = g_rows
                lost_sum = 0
                for gr in sample_g_rows:
                    notes = str(gr["notes"] or "")
                    if "lost_count=" in notes:
                        try:
                            lost_sum += int(notes.split("lost_count=")[1].split()[0].strip(",;"))
                        except (ValueError, IndexError):
                            pass
                gaps_by_ds[ds] = {
                    "verification": "UNVERIFIED",
                    "gap_rows_count": len(sample_g_rows) if not gaps_day_high_volume else gap_probe_cnt,
                    "day_gaps_exceed_10000": gaps_day_high_volume,
                    "reported_lost_count": lost_sum,
                    "reported_lost_is_sample_only": gaps_day_high_volume,
                    "gap_kinds": sorted({str(gr["gap_kind"]) for gr in sample_g_rows}),
                }

                # 2) Probe shards via idx_shards_lookup covering index first (zero table hops before knowing volume)
                eqp_sh = " ".join(
                    str(r["detail"])
                    for r in conn.execute(
                        "EXPLAIN QUERY PLAN SELECT record_count, min_event_at_utc, max_event_at_utc FROM shards WHERE dataset=? AND session_date_et=? AND ticker=? AND state IN ('COMPLETE','RECOVERED_COMPLETE')",
                        (ds, session_date_et, tk),
                    ).fetchall()
                )
                sh_probe_cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM (SELECT 1 FROM shards WHERE dataset=? AND session_date_et=? AND ticker=? AND state IN ('COMPLETE','RECOVERED_COMPLETE') LIMIT 2001)",
                        (ds, session_date_et, tk),
                    ).fetchone()[0]
                    or 0
                )
                shards_high_volume = sh_probe_cnt > 2000
                if shards_high_volume:
                    sh_cnt = sh_probe_cnt
                    sh_total = 0
                else:
                    sh_rows = conn.execute(
                        "SELECT record_count, min_event_at_utc, max_event_at_utc FROM shards WHERE dataset=? AND session_date_et=? AND ticker=? AND state IN ('COMPLETE','RECOVERED_COMPLETE')",
                        (ds, session_date_et, tk),
                    ).fetchall()
                    sh_in_win = [
                        r
                        for r in sh_rows
                        if (r["max_event_at_utc"] is None or str(r["max_event_at_utc"]) >= win_start_utc)
                        and (r["min_event_at_utc"] is None or str(r["min_event_at_utc"]) < win_end_utc)
                    ]
                    sh_cnt = len(sh_in_win)
                    sh_total = sum(int(r["record_count"] or 0) for r in sh_in_win)

                eqp_rec = " ".join(
                    str(r["detail"])
                    for r in conn.execute(
                        "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM records WHERE dataset=? AND session_date_et=? AND ticker=? AND event_at_utc >= ? AND event_at_utc < ?",
                        (ds, session_date_et, tk, win_start_utc, win_end_utc),
                    ).fetchall()
                )
                query_plans[f"shards:{ds}"] = eqp_sh
                query_plans[f"records:{ds}"] = eqp_rec
                if shards_high_volume or sh_total > 50000:
                    rec_cnt: int | None = None
                    rec_source = "skipped_high_volume_dataset"
                else:
                    rec_cnt = int(
                        conn.execute(
                            "SELECT COUNT(*) FROM records WHERE dataset=? AND session_date_et=? AND ticker=? AND event_at_utc >= ? AND event_at_utc < ?",
                            (ds, session_date_et, tk, win_start_utc, win_end_utc),
                        ).fetchone()[0]
                        or 0
                    )
                    rec_source = "covering_index_idx_records_filter"
                records_by_ds[ds] = {
                    "verification": "UNVERIFIED",
                    "completed_shards_in_tail_window": sh_cnt if not shards_high_volume else None,
                    "day_completed_shards_exceed_2000": shards_high_volume,
                    "completed_shard_records_total": sh_total if not shards_high_volume else None,
                    "indexed_rows_in_tail_window": rec_cnt,
                    "indexed_rows_source": rec_source,
                    "note": "legacy archive lacks isolated domain queues / quote_mode / available_at evidence",
                }
        finally:
            conn.close()

    # Check spx_ws_minutes strictly in [C-30m, C) (NEVER read bars_1m_v2!)
    ws_min_summary: dict[str, Any] = {"present": False, "verification": "UNVERIFIED", "rows": 0}
    desk_p = Path(desk_db)
    if desk_p.is_file():
        dconn = sqlite3.connect(f"{desk_p.resolve().as_uri()}?mode=ro", uri=True, timeout=2.0)
        dconn.row_factory = sqlite3.Row
        try:
            tbl = dconn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='spx_ws_minutes'").fetchone()
            if tbl:
                w_start_ts = int(sched["warmup_dt"].timestamp())
                w_end_ts = int(sched["close_dt"].timestamp())
                wrows = dconn.execute(
                    "SELECT start_sec, seconds_seen, max_delay_ms, recorded_at FROM spx_ws_minutes WHERE start_sec >= ? AND start_sec < ? ORDER BY start_sec ASC",
                    (w_start_ts, w_end_ts),
                ).fetchall()
                sec_list = [int(r["seconds_seen"] or 0) for r in wrows]
                late_ge_3s = sum(1 for r in wrows if (float(r["recorded_at"] or 0.0) - (int(r["start_sec"]) + 60)) >= 3.0)
                delay_gt_2s = sum(1 for r in wrows if float(r["max_delay_ms"] or 0.0) > 2000.0)
                ws_min_summary = {
                    "present": True,
                    "verification": "UNVERIFIED",
                    "rows": len(wrows),
                    "seconds_seen_total": sum(sec_list),
                    "seconds_seen_min": min(sec_list) if sec_list else 0,
                    "seconds_seen_max": max(sec_list) if sec_list else 0,
                    "full_60s_minutes": sum(1 for s in sec_list if s >= 60),
                    "recorded_after_end_ge_3s": late_ge_3s,
                    "delay_gt_2000ms_rows": delay_gt_2s,
                }
        finally:
            dconn.close()

    return {
        "action": "diagnose_legacy_archive",
        "session_date_et": session_date_et,
        "window_utc": [win_start_utc, win_end_utc],
        "verification": "UNVERIFIED_DIAGNOSTIC_ONLY",
        "archive_gaps": gaps_by_ds,
        "legacy_records": records_by_ds,
        "spx_ws_minutes": ws_min_summary,
        "query_plans": query_plans,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stage-A SPX Tail Observer offline replay, preview & archive diagnostics (0 REST / 0 WS)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--replay", metavar="YYYY-MM-DD", help="Deterministically replay isolated observer DB for YYYY-MM-DD")
    group.add_argument("--preview", metavar="YYYY-MM-DD", help="Generate 3 local preview cards & Stage-A report for YYYY-MM-DD")
    group.add_argument("--diagnose-archive", metavar="YYYY-MM-DD", help="Read-only indexed-prefix diagnostic of legacy archive for YYYY-MM-DD")
    parser.add_argument("--db", default=str(DEFAULT_OBSERVER_DB), help="Isolated spx_tail_observer.sqlite3 path")
    parser.add_argument("--out-dir", default=str(DEFAULT_PREVIEW_OUT_DIR), help="Local preview output directory")
    parser.add_argument("--research-dir", default=str(DEFAULT_RESEARCH_DIR), help="Legacy research archive directory")
    parser.add_argument("--desk-db", default=str(DEFAULT_DESK_DB), help="Pulse SQLite path for spx_ws_minutes diagnostics")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.diagnose_archive:
        res = diagnose_legacy_archive(args.diagnose_archive, research_dir=args.research_dir, desk_db=args.desk_db)
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0

    target_day = args.replay or args.preview
    res = replay_session(target_day, db_path=args.db, out_dir=args.out_dir)
    if args.json:
        out_summary = {k: v for k, v in res.items() if k not in ("report", "report_md")}
        print(json.dumps(out_summary, indent=2, ensure_ascii=False))
    else:
        print(res["report_md"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
