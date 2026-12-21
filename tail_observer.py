"""Independent isolated SPX tail sampling runtime, SQLite store, deterministic offline replay & archive diagnostics.

Stage A deliverable (hardened for R1 code-review findings SA0-01..SA2-02):
- Default-OFF raw WS tap (`Pulse --tail-observe`) with isolated bounded queues per domain
- Single-writer SQLite worker (`_cmd_q`) eliminating cross-thread transaction races
- Commit-before-apply persistence + durable `DB_WRITE_FAILED` retry + per-domain isolation
- Exact per-domain conservation accounting (`received = rejected + coalesced + dropped + pending + persisted`)
- Tail-window ingestion gating, coalesced gap tracking, DB+WAL size guard & mergeable `LatencyTracker`
- Streaming keyset offline `--replay`, `--preview`, and OCC-aware `--diagnose-archive` (0 REST, 0 WS, 0 Discord)
"""

from __future__ import annotations

import argparse
from collections import OrderedDict, deque
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import heapq
import json
import math
from pathlib import Path
import queue
import resource
import sqlite3
import sys
import threading
import time
from typing import Any, Callable, Iterator
import uuid

from flow_strategy import parse_occ_symbol
import market_calendar as mcal
from research_archive import DEFAULT_RESEARCH_DIR
from tail_discord import (
    TailDiscordDispatcher,
    build_tail_checkpoint_event,
    build_tail_reversal_event,
    build_tail_summary_event,
    enqueue_tail_outbox_conn,
)
from tail_engine import (
    ALL_CHECKPOINTS,
    ET,
    ISSUE_GRACE_SEC,
    MAX_DELAY_SEC,
    PREVIEW_CHECKPOINTS,
    UTC,
    VERSION,
    FlowStateReducer,
    evaluate_checkpoint,
    finite_float,
    flow_aggregate_key,
    flow_revision_rank,
    parse_ts_utc,
    safe_epoch,
    session_checkpoints,
)
from tail_report import render_evaluation_report, render_quality_report, write_local_preview_bundle
from tail_stage_bc import AVReversalTracker, evaluate_multi_day_sessions

DEFAULT_OBSERVER_DB = DEFAULT_RESEARCH_DIR / "spx_tail_observer.sqlite3"
DEFAULT_DESK_DB = Path("state/spx_pulse_desk.sqlite3")
DEFAULT_PREVIEW_OUT_DIR = DEFAULT_RESEARCH_DIR / "tail_previews"

DOMAINS = ("index", "option_quote", "flow", "control")
SQLITE_MAX_INT = (1 << 63) - 1
LAT_HIST_EDGES_MS = (1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0, 60000.0)


def _safe_sqlite_int(val: Any) -> tuple[int | None, bool]:
    """Validate optional non-negative size/count fits SQLite signed 64-bit integer without OverflowError."""
    if val is None:
        return None, True
    if isinstance(val, bool):
        return None, False
    try:
        if isinstance(val, float):
            if not math.isfinite(val) or val != math.trunc(val):
                return None, False
            ival = int(val)
        elif isinstance(val, int):
            ival = val
        else:
            fval = float(str(val).strip())
            if not math.isfinite(fval) or fval != math.trunc(fval):
                return None, False
            ival = int(fval)
    except (TypeError, ValueError, OverflowError):
        return None, False
    if ival < 0 or ival > SQLITE_MAX_INT:
        return None, False
    return ival, True


class LatencyTracker:
    """Histogram-backed per-run latency tracker that merges across restarts cleanly (SA2-01)."""

    def __init__(self, *, run_id: str, sample_cap: int = 4096) -> None:
        self.run_id = run_id
        self.sample_cap = max(16, int(sample_cap))
        self._metrics: dict[str, dict[str, Any]] = {}

    def record(self, metric: str, val_ms: float, *, at_utc: datetime | None = None) -> None:
        if not math.isfinite(val_ms):
            return
        m = self._metrics.get(metric)
        if m is None:
            m = {
                "total_count": 0,
                "min_ms": None,
                "max_ms": None,
                "bins": [0] * (len(LAT_HIST_EDGES_MS) + 1),
                "samples": [],
                "window_start_utc": None,
                "window_end_utc": None,
            }
            self._metrics[metric] = m
        m["total_count"] += 1
        m["min_ms"] = val_ms if m["min_ms"] is None or val_ms < m["min_ms"] else m["min_ms"]
        m["max_ms"] = val_ms if m["max_ms"] is None or val_ms > m["max_ms"] else m["max_ms"]
        placed = False
        for idx, edge in enumerate(LAT_HIST_EDGES_MS):
            if val_ms <= edge:
                m["bins"][idx] += 1
                placed = True
                break
        if not placed:
            m["bins"][-1] += 1
        if len(m["samples"]) < self.sample_cap:
            m["samples"].append(float(val_ms))
        if at_utc is not None:
            iso = at_utc.astimezone(UTC).isoformat()
            if m["window_start_utc"] is None or iso < m["window_start_utc"]:
                m["window_start_utc"] = iso
            if m["window_end_utc"] is None or iso > m["window_end_utc"]:
                m["window_end_utc"] = iso

    @staticmethod
    def _quantile_from_bins(bins: list[int], total: int, q: float, min_ms: float, max_ms: float) -> float:
        if total <= 0:
            return 0.0
        target = q * total
        cum = 0
        edges = [min(min_ms, 0.0), *LAT_HIST_EDGES_MS, max(max_ms, LAT_HIST_EDGES_MS[-1] * 1.5)]
        for i, cnt in enumerate(bins):
            if cnt <= 0:
                continue
            if cum + cnt >= target:
                lo = max(min_ms, edges[i])
                hi = min(max_ms, edges[i + 1])
                if hi <= lo:
                    return round(lo, 2)
                frac = (target - cum) / cnt
                return round(lo + frac * (hi - lo), 2)
            cum += cnt
        return round(max_ms, 2)

    def summarize(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name, m in sorted(self._metrics.items()):
            tot = int(m["total_count"])
            samples = sorted(m["samples"])
            truncated = tot > len(samples)
            if not samples:
                out[name] = {
                    "run_id": self.run_id,
                    "count": 0,
                    "total_count": 0,
                    "sample_count": 0,
                    "truncated": False,
                    "min": None,
                    "p50": None,
                    "p95": None,
                    "max": None,
                    "bins": list(m["bins"]),
                    "window_start_utc": m["window_start_utc"],
                    "window_end_utc": m["window_end_utc"],
                }
                continue
            min_v = round(float(m["min_ms"]), 2)
            max_v = round(float(m["max_ms"]), 2)
            if not truncated:
                n = len(samples)
                p50 = round(samples[min(n - 1, int(0.50 * (n - 1)))], 2)
                p95 = round(samples[min(n - 1, int(0.95 * (n - 1)))], 2)
            else:
                p50 = self._quantile_from_bins(m["bins"], tot, 0.50, float(m["min_ms"]), float(m["max_ms"]))
                p95 = self._quantile_from_bins(m["bins"], tot, 0.95, float(m["min_ms"]), float(m["max_ms"]))
            out[name] = {
                "run_id": self.run_id,
                "count": tot,
                "total_count": tot,
                "sample_count": len(samples),
                "truncated": truncated,
                "min": min_v,
                "p50": p50,
                "p95": p95,
                "max": max_v,
                "bins": list(m["bins"]),
                "window_start_utc": m["window_start_utc"],
                "window_end_utc": m["window_end_utc"],
            }
        return out


def merge_latency_summaries(run_summaries: list[dict[str, Any]]) -> dict[str, Any]:
    """Merge multiple per-run latency dictionaries without overwriting earlier runs (SA2-01)."""
    merged: dict[str, dict[str, Any]] = {}
    for summary in run_summaries:
        if not isinstance(summary, dict):
            continue
        for metric, st in summary.items():
            if not isinstance(st, dict) or int(st.get("total_count") or st.get("count") or 0) <= 0:
                continue
            tot = int(st.get("total_count") or st.get("count") or 0)
            sc = int(st.get("sample_count") or tot)
            bins = list(st.get("bins") or [0] * (len(LAT_HIST_EDGES_MS) + 1))
            cur = merged.get(metric)
            if cur is None:
                merged[metric] = {
                    "run_ids": [st["run_id"]] if st.get("run_id") else [],
                    "total_count": tot,
                    "sample_count": sc,
                    "truncated": bool(st.get("truncated")),
                    "min": st.get("min"),
                    "max": st.get("max"),
                    "bins": bins,
                    "p50_single": st.get("p50"),
                    "p95_single": st.get("p95"),
                    "multi_run": False,
                    "window_start_utc": st.get("window_start_utc"),
                    "window_end_utc": st.get("window_end_utc"),
                }
            else:
                cur["multi_run"] = True
                if st.get("run_id") and st["run_id"] not in cur["run_ids"]:
                    cur["run_ids"].append(st["run_id"])
                cur["total_count"] += tot
                cur["sample_count"] += sc
                cur["truncated"] = cur["truncated"] or bool(st.get("truncated"))
                if st.get("min") is not None:
                    cur["min"] = st["min"] if cur["min"] is None else min(float(cur["min"]), float(st["min"]))
                if st.get("max") is not None:
                    cur["max"] = st["max"] if cur["max"] is None else max(float(cur["max"]), float(st["max"]))
                cur["bins"] = [a + b for a, b in zip(cur["bins"], bins)]
                if st.get("window_start_utc") and (cur["window_start_utc"] is None or st["window_start_utc"] < cur["window_start_utc"]):
                    cur["window_start_utc"] = st["window_start_utc"]
                if st.get("window_end_utc") and (cur["window_end_utc"] is None or st["window_end_utc"] > cur["window_end_utc"]):
                    cur["window_end_utc"] = st["window_end_utc"]

    out: dict[str, Any] = {}
    for metric, m in sorted(merged.items()):
        tot = int(m["total_count"])
        min_v = float(m["min"]) if m["min"] is not None else 0.0
        max_v = float(m["max"]) if m["max"] is not None else 0.0
        if not m["multi_run"] and not m["truncated"] and m["p50_single"] is not None:
            p50 = m["p50_single"]
            p95 = m["p95_single"]
        else:
            p50 = LatencyTracker._quantile_from_bins(m["bins"], tot, 0.50, min_v, max_v)
            p95 = LatencyTracker._quantile_from_bins(m["bins"], tot, 0.95, min_v, max_v)
        out[metric] = {
            "count": tot,
            "total_count": tot,
            "sample_count": int(m["sample_count"]),
            "truncated": bool(m["truncated"]),
            "min": round(min_v, 2),
            "p50": p50,
            "p95": p95,
            "max": round(max_v, 2),
            "run_ids": m["run_ids"],
            "window_start_utc": m["window_start_utc"],
            "window_end_utc": m["window_end_utc"],
        }
    return out


def summarize_latencies(lat_map: dict[str, list[float]]) -> dict[str, dict[str, Any]]:
    """Lightweight helper retained for compatibility with unit callers."""
    tracker = LatencyTracker(run_id="compat")
    for name, vals in lat_map.items():
        for v in vals:
            tracker.record(name, v)
    return tracker.summarize()


class TailObserverStore:
    """Isolated WAL SQLite store for Stage-A SPX tail observer (`state/research/spx_tail_observer.sqlite3`)."""

    def __init__(self, db_path: Path | str = DEFAULT_OBSERVER_DB, *, read_only: bool = False, busy_timeout_ms: int = 1500) -> None:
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

    def _ensure_column(self, table: str, col: str, col_def: str) -> None:
        cols = {str(r["name"]) for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if col not in cols:
            self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_def}")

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
                CREATE INDEX IF NOT EXISTS idx_ctrl_session_avail
                    ON control_events (session_date_et, available_at_utc, ingest_seq);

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
                CREATE INDEX IF NOT EXISTS idx_idx_session_avail
                    ON index_ticks (session_date_et, available_at_utc, ingest_seq);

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
                    outer_mode TEXT NOT NULL DEFAULT '',
                    outer_quote_mode TEXT NOT NULL DEFAULT '',
                    inner_mode TEXT NOT NULL DEFAULT '',
                    inner_quote_mode TEXT NOT NULL DEFAULT '',
                    confirmed INTEGER NOT NULL DEFAULT 0,
                    tombstone INTEGER NOT NULL DEFAULT 0,
                    connection_epoch INTEGER NOT NULL,
                    event_at_utc TEXT,
                    received_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    supplier_visible_at_utc TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_quote_session_avail
                    ON quote_snapshots (session_date_et, symbol, available_at_utc, ingest_seq);
                CREATE INDEX IF NOT EXISTS idx_quote_replay_avail
                    ON quote_snapshots (session_date_et, available_at_utc, ingest_seq);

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
                    source_ts_unknown INTEGER NOT NULL DEFAULT 0,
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
                    persisted_at_utc TEXT NOT NULL DEFAULT '',
                    input_cutoff_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    verdict TEXT NOT NULL,
                    input_digest_sha256 TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    UNIQUE (session_date_et, version, mode, event_type, checkpoint_id)
                );

                CREATE TABLE IF NOT EXISTS gex_snapshots (
                    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ingest_seq INTEGER NOT NULL,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    source TEXT NOT NULL,
                    generated_at_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    UNIQUE (session_date_et, source, generated_at_utc)
                );
                CREATE INDEX IF NOT EXISTS idx_gex_session_avail
                    ON gex_snapshots (session_date_et, available_at_utc, ingest_seq);

                CREATE TABLE IF NOT EXISTS reversal_events (
                    event_id TEXT PRIMARY KEY,
                    dedup_key TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    version TEXT NOT NULL,
                    event_kind TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    pivot_at_utc TEXT NOT NULL,
                    pivot_price REAL NOT NULL,
                    observed_at_utc TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_rev_session_obs
                    ON reversal_events (session_date_et, observed_at_utc, event_id);

                CREATE TABLE IF NOT EXISTS tail_outbox (
                    outbox_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    event_kind TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_retry_at_utc TEXT,
                    message_id TEXT,
                    last_error TEXT,
                    created_at_utc TEXT NOT NULL,
                    expires_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_outbox_pending
                    ON tail_outbox (status, created_at_utc);
                """
            )
            self._ensure_column("quote_snapshots", "outer_mode", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column("quote_snapshots", "outer_quote_mode", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column("quote_snapshots", "inner_mode", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column("quote_snapshots", "inner_quote_mode", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column("quote_snapshots", "tombstone", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column("domain_gaps", "source_ts_unknown", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column("checkpoint_snapshots", "persisted_at_utc", "TEXT NOT NULL DEFAULT ''")

    def next_seq_base(self) -> int:
        mx = 0
        for tbl in ("control_events", "index_ticks", "quote_snapshots", "flow_events", "gex_snapshots"):
            row = self.conn.execute(f"SELECT COALESCE(MAX(ingest_seq), 0) FROM {tbl}").fetchone()
            if row and int(row[0]) > mx:
                mx = int(row[0])
        return mx

    def db_and_wal_bytes(self) -> int:
        total = self.path.stat().st_size if self.path.exists() else 0
        wal = Path(f"{self.path}-wal")
        if wal.exists():
            total += wal.stat().st_size
        shm = Path(f"{self.path}-shm")
        if shm.exists():
            total += shm.stat().st_size
        return total

    def prune_old_days(self, *, keep_days: int = 14, ref_day_et: str) -> None:
        if keep_days > 0:
            cutoff_day = (date.fromisoformat(ref_day_et) - timedelta(days=keep_days)).isoformat()
            with self.conn:
                for tbl in ("control_events", "index_ticks", "quote_snapshots", "flow_events", "domain_gaps", "domain_counters", "checkpoint_snapshots", "observer_runs", "gex_snapshots", "reversal_events", "tail_outbox"):
                    self.conn.execute(f"DELETE FROM {tbl} WHERE session_date_et < ?", (cutoff_day,))
        # Deleting only prices from recent days leaves unreplayable checkpoints.
        # The writer enforces the size limit without destroying retained evidence.

    def close(self) -> None:
        self.conn.close()


class _PendingQuotes:
    """Bounded latest-state mailbox. Replacements move to the new sequence position."""

    def __init__(self, capacity: int) -> None:
        self.maxsize = max(1, capacity)
        self._lock = threading.Lock()
        self._rows = OrderedDict()

    def offer(self, generation: int, seq: int, event: dict[str, Any]) -> bool:
        symbol = str(event.get("symbol") or "").strip().upper()
        key = (generation, str(event.get("epoch")), symbol or seq)
        with self._lock:
            replaced = key in self._rows
            if not replaced and len(self._rows) >= self.maxsize:
                raise queue.Full
            self._rows[key] = (seq, event)
            self._rows.move_to_end(key)
            return replaced

    def get_nowait(self):
        with self._lock:
            if not self._rows:
                raise queue.Empty
            return self._rows.popitem(last=False)[1]

    def empty(self) -> bool:
        with self._lock:
            return not self._rows


class TailObserverRuntime:
    """Isolated single-writer non-blocking runtime bridging WS dispatch events into Stage-A evaluator."""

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
        max_db_mb: float = 4096.0,
        now_fn: Callable[[], datetime] | None = None,
        enable_scheduler: bool = True,
        restrict_to_tail_window: bool = True,
        busy_timeout_ms: int = 1500,
        out_dir: Path | str | None = DEFAULT_PREVIEW_OUT_DIR,
        enable_discord: bool = False,
        discord_reversal_cards: bool = False,
        discord_db_path: Path | str = "state/discord_events.sqlite3",
        discord_opener=None,
    ) -> None:
        self.db_path = Path(db_path)
        self.store = TailObserverStore(self.db_path, busy_timeout_ms=busy_timeout_ms)
        self.session_date_et = str(session_date_et)
        self.active_ticker = str(active_ticker or "SPX").strip().upper()
        self.context_mode = "LIVE"
        self.now_fn = now_fn or (lambda: datetime.now(UTC))
        self.out_dir = Path(out_dir) if out_dir is not None else None
        self.restrict_to_tail_window = bool(restrict_to_tail_window)
        self.enable_discord = bool(enable_discord)
        self.discord_reversal_cards = bool(discord_reversal_cards)
        self.discord_db_path = str(discord_db_path)
        self._discord_opener = discord_opener

        self.batch_size = max(1, int(batch_size))
        self.flush_interval_sec = max(0.02, float(flush_interval_sec))
        self.retention_days = int(retention_days)
        self.max_db_mb = float(max_db_mb)

        self.index_control_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=max(1, int(index_queue_size)))
        self.radar_provider = None
        self.quote_q = _PendingQuotes(quote_queue_size)
        self._quote_generation = 0
        self.flow_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=max(1, int(flow_queue_size)))
        self._gex_q: queue.Queue[tuple[int, dict[str, Any]]] = queue.Queue(maxsize=128)
        self._cmd_q: queue.Queue[tuple[str, dict[str, Any], threading.Event, dict[str, Any]]] = queue.Queue()

        self._seq_lock = threading.Lock()
        self._seq = self.store.next_seq_base()
        self._pending_session = None

        self._cnt_lock = threading.RLock()
        self._counters: dict[str, dict[str, int]] = {
            d: {"received": 0, "rejected": 0, "coalesced": 0, "dropped": 0, "persisted": 0, "queued": 0, "buffered": 0}
            for d in DOMAINS
        }
        self._outside_window_skipped: dict[str, int] = {"index": 0, "option_quote": 0, "flow": 0}

        # Read-only state snapshots updated ONLY by the single worker thread after commit
        self._state_lock = threading.Lock()
        self._ws_market_epoch = 0
        self._ws_flow_epoch = 0
        self._context_epoch = 0
        self._confirmed_contracts: set[str] = set()
        self._seen_sub_ack = False
        self._conf_timeline: deque[tuple[int, set[str]]] = deque(maxlen=64)
        self._index_ticks: list[dict[str, Any]] = []
        self._quote_history: dict[str, deque[dict[str, Any]]] = {}
        self._gaps_by_id: dict[str, dict[str, Any]] = {}
        self._persisted_watermarks: dict[str, int] = {d: 0 for d in DOMAINS}
        self._consumed_watermarks: dict[str, int] = {d: 0 for d in DOMAINS}
        self._issued_checkpoints: set[str] = set()
        self._prior_checkpoints: dict[str, dict[str, Any]] = {}
        self._gex_history: deque[dict[str, Any]] = deque(maxlen=64)
        self._av_tracker: AVReversalTracker | None = None
        self._rev_events: list[dict[str, Any]] = []
        self._worker_healthy = True
        self._storage_degraded = False

        # Coalesced unpersisted drop/write-failure gaps awaiting SQLite retry on next flush
        self._unpersisted_gaps_lock = threading.Lock()
        self._unpersisted_gaps: dict[str, dict[str, Any]] = {}
        self._pending_drop_gaps: dict[tuple[str, str], dict[str, Any]] = {}
        self._drop_seg_seq = 0
        self._db_err_seg_seq = 0
        self._batch_ctx_timeline: list[tuple[int, dict[str, Any]]] = []
        self._flush_count = 0
        self._last_counter_persist = 0.0

        self._sched_lock = threading.Lock()
        self._discord_dispatcher: TailDiscordDispatcher | None = (
            TailDiscordDispatcher(
                db_path=self.db_path,
                discord_db_path=self.discord_db_path,
                now_fn=self.now_fn,
                opener=self._discord_opener,
                busy_timeout_ms=busy_timeout_ms,
            )
            if self.enable_discord
            else None
        )
        self._init_run_for_session(self.session_date_et, initial=True)

        self._stop = threading.Event()
        self._wake_worker = threading.Event()
        self._worker_thread = threading.Thread(target=self._worker_loop, name="tail-obs-worker", daemon=True)
        self._worker_thread.start()
        if self._discord_dispatcher is not None:
            self._discord_dispatcher.start()
        self._sched_thread: threading.Thread | None = None
        if enable_scheduler:
            self._mark_missed_before_startup(self.now_fn().astimezone(UTC))
            self._sched_thread = threading.Thread(target=self._scheduler_loop, name="tail-obs-sched", daemon=True)
            self._sched_thread.start()

    @property
    def _market_epoch(self) -> int:
        return self._ws_market_epoch

    @property
    def _flow_epoch(self) -> int:
        return self._ws_flow_epoch

    @property
    def _gaps(self) -> list[dict[str, Any]]:
        with self._state_lock:
            return list(self._gaps_by_id.values())

    @property
    def _quote_states(self) -> dict[str, dict[str, Any]]:
        with self._state_lock:
            return {sym: dq[-1] for sym, dq in self._quote_history.items() if dq}

    def _init_run_for_session(self, sess: str, *, initial: bool = False) -> None:
        sched = session_checkpoints(sess)
        self.session_date_et = sess
        self._sched = sched
        if sched["is_trading_day"]:
            self._tail_gate_start = sched["warmup_dt"] - timedelta(minutes=5)
            self._tail_gate_end = sched["close_dt"] + timedelta(minutes=5)
            warmup_dt = sched["warmup_dt"]
            close_dt = sched["close_dt"]
        else:
            d_obj = date.fromisoformat(sess)
            self._tail_gate_start = datetime.combine(d_obj, datetime.min.time(), tzinfo=ET).astimezone(UTC)
            self._tail_gate_end = self._tail_gate_start
            warmup_dt = self._tail_gate_start
            close_dt = self._tail_gate_start

        self.run_id = f"tail-{sess}-{uuid.uuid4().hex[:8]}"
        self._latency_tracker = LatencyTracker(run_id=self.run_id)
        cp50_cutoff_dt = sched["checkpoints"]["CP_50"]["scheduled_dt"] if sched["is_trading_day"] else None
        now_utc = self.now_fn().astimezone(UTC)

        with self._state_lock:
            self._flow_reducer = FlowStateReducer(
                session_date_et=sess,
                warmup_dt=warmup_dt,
                close_dt=close_dt,
                cp50_cutoff_utc=cp50_cutoff_dt,
            )
            self._issued_checkpoints.clear()
            self._prior_checkpoints.clear()
            self._index_ticks.clear()
            self._quote_history.clear()
            self._gaps_by_id.clear()
            self._gex_history.clear()
            self._rev_events.clear()
            self._av_tracker = (
                AVReversalTracker(
                    session_date_et=sess,
                    warmup_dt=warmup_dt,
                    cp50_dt=cp50_cutoff_dt,
                )
                if sched["is_trading_day"] and cp50_cutoff_dt is not None
                else None
            )
            self._storage_degraded = False
            # A date change alone does not reconnect either socket. Reset
            # subscriptions, keeping each epoch until its own control event.
            if initial:
                self._ws_market_epoch = 0
                self._ws_flow_epoch = 0
            self._confirmed_contracts.clear()
            self._seen_sub_ack = False
            self._conf_timeline.clear()
            if not initial:
                self._persisted_watermarks = {d: 0 for d in DOMAINS}
                self._consumed_watermarks = {d: 0 for d in DOMAINS}

        prior_runs: list[sqlite3.Row] = []
        if initial:
            prior_runs = self.store.conn.execute(
                "SELECT run_id, started_at_utc, closed_at_utc FROM observer_runs WHERE session_date_et=? ORDER BY started_at_utc ASC, rowid ASC",
                (sess,),
            ).fetchall()

        with self.store.conn:
            self.store.conn.execute(
                "INSERT INTO observer_runs (run_id, session_date_et, version, mode, started_at_utc) VALUES (?, ?, ?, ?, ?)",
                (self.run_id, sess, VERSION, "live", now_utc.isoformat()),
            )

        if initial and prior_runs:
            # SB0-04: Rehydrate committed same-day state from SQLite and record immutable restart control & gap events
            crash_restart = any(not r["closed_at_utc"] for r in prior_runs)
            gap_kind = "PROCESS_CRASH_RESTART" if crash_restart else "PROCESS_RESTART"

            hydrated_ticks: list[dict[str, Any]] = []
            for idx_r in _iter_table_keyset(self.store.conn, "index_ticks", sess):
                hydrated_ticks.append(idx_r)
            if len(hydrated_ticks) > 30000:
                hydrated_ticks = hydrated_ticks[-25000:]

            hydrated_gaps = [
                dict(r)
                for r in self.store.conn.execute(
                    "SELECT * FROM domain_gaps WHERE session_date_et=? ORDER BY available_at_utc ASC, gap_id ASC",
                    (sess,),
                ).fetchall()
            ]
            hydrated_cps = {
                str(r[0])
                for r in self.store.conn.execute(
                    "SELECT checkpoint_id FROM checkpoint_snapshots WHERE session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview'",
                    (sess, VERSION),
                ).fetchall()
            }
            wm_ctrl = int(self.store.conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM control_events WHERE session_date_et=?", (sess,)).fetchone()[0] or 0)
            wm_idx = int(self.store.conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM index_ticks WHERE session_date_et=?", (sess,)).fetchone()[0] or 0)
            wm_qt = int(self.store.conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM quote_snapshots WHERE session_date_et=?", (sess,)).fetchone()[0] or 0)
            wm_fl = int(self.store.conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM flow_events WHERE session_date_et=?", (sess,)).fetchone()[0] or 0)

            with self._state_lock:
                self._index_ticks = hydrated_ticks
                for fl_r in _iter_table_keyset(self.store.conn, "flow_events", sess):
                    if fl_r.get("payload_json"):
                        fl_r["payload"] = json.loads(fl_r["payload_json"])
                    if fl_r.get("rev_rank_json"):
                        fl_r["rev_rank"] = json.loads(fl_r["rev_rank_json"])
                    self._flow_reducer.ingest(fl_r)
                for g in hydrated_gaps:
                    if len(self._gaps_by_id) >= 1000:
                        self._gaps_by_id.pop(next(iter(self._gaps_by_id)), None)
                    self._gaps_by_id[str(g["gap_id"])] = g
                self._issued_checkpoints.update(hydrated_cps)
                self._persisted_watermarks = {"control": wm_ctrl, "index": wm_idx, "option_quote": wm_qt, "flow": wm_fl}
                self._consumed_watermarks = dict(self._persisted_watermarks)

            # Determine gap start from latest committed timestamp <= now_utc
            ts_candidates: list[datetime] = []
            for pr in prior_runs:
                for col in ("closed_at_utc", "started_at_utc"):
                    dt = parse_ts_utc(pr[col])
                    if dt is not None and dt <= now_utc:
                        ts_candidates.append(dt)
            for tbl in ("control_events", "index_ticks", "quote_snapshots", "flow_events"):
                max_av = self.store.conn.execute(f"SELECT MAX(available_at_utc) FROM {tbl} WHERE session_date_et=?", (sess,)).fetchone()[0]
                dt = parse_ts_utc(max_av)
                if dt is not None and dt <= now_utc:
                    ts_candidates.append(dt)
            w_start_dt = max(ts_candidates) if ts_candidates else now_utc

            restart_seq = self._next_seq()
            with self._cnt_lock:
                self._counters["control"]["received"] += 1
            restart_payload = {
                "domain": "control",
                "event_kind": "process_restart",
                "stream_kind": "process",
                "prior_run_count": len(prior_runs),
                "crash_restart": crash_restart,
            }
            try:
                with self.store.conn:
                    self.store.conn.execute(
                        "INSERT INTO control_events (ingest_seq, run_id, session_date_et, event_kind, stream_kind, active_ticker, market_epoch, flow_epoch, payload_json, event_at_utc, received_at_utc, available_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            restart_seq, self.run_id, sess, "process_restart", "process",
                            self.active_ticker, 0, 0, json.dumps(restart_payload),
                            now_utc.isoformat(), now_utc.isoformat(), now_utc.isoformat(),
                        ),
                    )
                with self._state_lock:
                    self._persisted_watermarks["control"] = max(self._persisted_watermarks["control"], restart_seq)
                    self._consumed_watermarks["control"] = max(self._consumed_watermarks["control"], restart_seq)
                with self._cnt_lock:
                    self._counters["control"]["persisted"] += 1
            except sqlite3.Error:
                with self._cnt_lock:
                    self._counters["control"]["dropped"] += 1

            restart_gap = {
                "gap_id": f"restart:{self.run_id}",
                "run_id": self.run_id,
                "session_date_et": sess,
                "domain": "all",
                "gap_kind": gap_kind,
                "window_start_utc": w_start_dt.isoformat(),
                "window_end_utc": now_utc.isoformat(),
                "available_at_utc": now_utc.isoformat(),
                "lost_count": 0,
                "source_ts_unknown": 1 if crash_restart else 0,
                "notes": f"same-day process restart after {len(prior_runs)} prior run(s); crash_restart={crash_restart}",
            }
            if not self._persist_gaps_list([restart_gap]):
                self._add_coalesced_gap(restart_gap, target_unpersisted=True)
            else:
                self._add_coalesced_gap(restart_gap, target_unpersisted=False)
            existing = self.store.conn.execute(
                "SELECT checkpoint_id, payload_json FROM checkpoint_snapshots WHERE session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview' ORDER BY issued_at_utc ASC, snapshot_id ASC",
                (sess, VERSION),
            ).fetchall()
            hydrated_gex = [
                json.loads(str(r["payload_json"]))
                for r in self.store.conn.execute(
                    "SELECT payload_json FROM gex_snapshots WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                    (sess,),
                ).fetchall()
            ]
            hydrated_revs = [
                json.loads(str(r["payload_json"]))
                for r in self.store.conn.execute(
                    "SELECT payload_json FROM reversal_events WHERE session_date_et=? ORDER BY observed_at_utc ASC, event_id ASC",
                    (sess,),
                ).fetchall()
            ]
            with self._state_lock:
                for r in existing:
                    cid_r = str(r["checkpoint_id"])
                    self._issued_checkpoints.add(cid_r)
                    if r["payload_json"]:
                        try:
                            self._prior_checkpoints[cid_r] = json.loads(str(r["payload_json"]))
                        except ValueError:
                            pass
                for gex_r in hydrated_gex:
                    self._gex_history.append(gex_r)
                if self._av_tracker is not None and hydrated_revs:
                    self._av_tracker.load_persisted_events(hydrated_revs)
                    self._av_tracker.reset_window()
                    self._rev_events.extend(hydrated_revs)
        try:
            self.store.prune_old_days(keep_days=self.retention_days, ref_day_et=sess)
        except sqlite3.Error:
            pass

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _add_coalesced_gap(self, gap: dict[str, Any], *, target_unpersisted: bool) -> None:
        gid = str(gap["gap_id"])
        if target_unpersisted:
            with self._unpersisted_gaps_lock:
                cur = self._unpersisted_gaps.get(gid)
                if cur is None:
                    self._unpersisted_gaps[gid] = dict(gap)
                else:
                    cur["window_start_utc"] = min(str(cur["window_start_utc"]), str(gap["window_start_utc"]))
                    cur["window_end_utc"] = max(str(cur["window_end_utc"]), str(gap["window_end_utc"]))
                    cur["available_at_utc"] = max(str(cur["available_at_utc"]), str(gap["available_at_utc"]))
                    cur["lost_count"] = int(cur.get("lost_count") or 0) + int(gap.get("lost_count") or 0)
                    cur["source_ts_unknown"] = max(int(cur.get("source_ts_unknown") or 0), int(gap.get("source_ts_unknown") or 0))
                    cur["notes"] = str(gap.get("notes") or cur.get("notes") or "")
        with self._state_lock:
            cur_mem = self._gaps_by_id.get(gid)
            if cur_mem is None:
                if len(self._gaps_by_id) >= 1000:
                    oldest_k = next(iter(self._gaps_by_id))
                    self._gaps_by_id.pop(oldest_k, None)
                self._gaps_by_id[gid] = dict(gap)
            else:
                cur_mem["window_start_utc"] = min(str(cur_mem["window_start_utc"]), str(gap["window_start_utc"]))
                cur_mem["window_end_utc"] = max(str(cur_mem["window_end_utc"]), str(gap["window_end_utc"]))
                cur_mem["available_at_utc"] = max(str(cur_mem["available_at_utc"]), str(gap["available_at_utc"]))
                cur_mem["lost_count"] = int(cur_mem.get("lost_count") or 0) + int(gap.get("lost_count") or 0)
                cur_mem["source_ts_unknown"] = max(int(cur_mem.get("source_ts_unknown") or 0), int(gap.get("source_ts_unknown") or 0))
                cur_mem["notes"] = str(gap.get("notes") or cur_mem.get("notes") or "")

    def _record_drop(self, domain: str, seq: int, rx_dt: datetime, ev: dict[str, Any]) -> None:
        with self._cnt_lock:
            self._counters[domain]["dropped"] += 1
        src_raw = ev.get("raw_ts") or ev.get("occurred_at") or ev.get("occurredAt") or ev.get("timestamp")
        src_dt = parse_ts_utc(src_raw)
        if src_dt is not None and src_dt <= rx_dt:
            w_start = src_dt
            w_end = rx_dt
            src_unknown = 0
            anchor = src_dt
        else:
            # Missing or non-causal source timestamp on dropped packet: conservative [rx - 60s, rx]
            w_start = rx_dt - timedelta(seconds=60)
            w_end = rx_dt
            src_unknown = 1
            anchor = rx_dt
        min_bucket = anchor.strftime("%Y%m%d%H%M")
        w_start_s = w_start.isoformat()
        w_end_s = w_end.isoformat()
        avail_s = rx_dt.isoformat()
        notes_s = f"{domain} queue full in minute {min_bucket} (last_seq={seq})"

        # Coalesce ONLY inside uncommitted `_pending_drop_gaps`; once promoted for flush each segment is immutable (SB0-05)
        with self._unpersisted_gaps_lock:
            pending_key = (domain, min_bucket)
            cur = self._pending_drop_gaps.get(pending_key)
            if cur is None:
                self._drop_seg_seq += 1
                gid = f"drop:{self.run_id}:{domain}:{min_bucket}:s{self._drop_seg_seq}"
                gap_mem = {
                    "gap_id": gid,
                    "run_id": self.run_id,
                    "session_date_et": self.session_date_et,
                    "domain": domain,
                    "gap_kind": "QUEUE_DROP",
                    "window_start_utc": w_start_s,
                    "window_end_utc": w_end_s,
                    "available_at_utc": avail_s,
                    "lost_count": 1,
                    "source_ts_unknown": src_unknown,
                    "notes": notes_s,
                }
                self._pending_drop_gaps[pending_key] = gap_mem
            else:
                gid = str(cur["gap_id"])
                cur["window_start_utc"] = min(str(cur["window_start_utc"]), w_start_s)
                cur["window_end_utc"] = max(str(cur["window_end_utc"]), w_end_s)
                cur["available_at_utc"] = max(str(cur["available_at_utc"]), avail_s)
                cur["lost_count"] = int(cur.get("lost_count") or 0) + 1
                cur["source_ts_unknown"] = max(int(cur.get("source_ts_unknown") or 0), src_unknown)
                cur["notes"] = notes_s
                gap_mem = dict(cur)

        with self._state_lock:
            if gid not in self._gaps_by_id and len(self._gaps_by_id) >= 1000:
                self._gaps_by_id.pop(next(iter(self._gaps_by_id)), None)
            self._gaps_by_id[gid] = dict(gap_mem)

    def _base_committed_ctx(self) -> dict[str, Any]:
        with self._state_lock:
            return {
                "mode": self.context_mode,
                "active_ticker": self.active_ticker,
                "mkt_ep": self._ws_market_epoch,
                "flow_ep": self._ws_flow_epoch,
                "session_date_et": self.session_date_et,
                "sched": self._sched,
                "confirmed_contracts": set(self._confirmed_contracts),
                "seen_sub_ack": self._seen_sub_ack,
            }

    def _ctx_at_seq(self, seq: int) -> tuple[dict[str, Any], int | None]:
        best_seq: int | None = None
        best_ctx: dict[str, Any] | None = None
        for c_seq, c_state in self._batch_ctx_timeline:
            if c_seq <= seq and (best_seq is None or c_seq > best_seq):
                best_seq = c_seq
                best_ctx = c_state
        if best_ctx is not None:
            return best_ctx, best_seq
        return self._base_committed_ctx(), None

    def ingest_raw_event(self, ev: dict[str, Any]) -> None:
        """Fast non-blocking WS tap entry point. Must NEVER lock on SQLite or raise."""
        if self._stop.is_set() or not isinstance(ev, dict):
            return
        dom_raw = str(ev.get("domain") or "").lower()
        if dom_raw == "index":
            tk = str(ev.get("ticker") or "").strip().upper()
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

        # Publish a sequence and its queue entry together. No database or state
        # lock under this lock. Independent queues retain their own loss budgets.
        with self._seq_lock:
            if self.restrict_to_tail_window and target_dom != "control":
                if not (self._tail_gate_start <= rx_utc <= self._tail_gate_end):
                    # The day-switch command may itself still be in the writer queue.
                    if not self._pending_session or rx_utc.astimezone(ET).date().isoformat() != self._pending_session:
                        with self._cnt_lock:
                            self._outside_window_skipped[target_dom] += 1
                        return
            self._seq += 1
            seq = self._seq
            with self._cnt_lock:
                self._counters[target_dom]["received"] += 1
                try:
                    row = {**ev, "_rx_utc": rx_utc, "_target_dom": target_dom}
                    if target_dom == "option_quote":
                        if self.quote_q.offer(self._quote_generation, seq, row):
                            self._counters[target_dom]["coalesced"] += 1
                            return
                    else:
                        if target_dom == "control":
                            self._quote_generation += 1
                        q.put_nowait((seq, row))
                except queue.Full:
                    dropped = True
                else:
                    dropped = False
                    self._counters[target_dom]["queued"] += 1
                    if target_dom == "control" and ev.get("event_kind") == "context_change" and ev.get("mode") == "LIVE":
                        sess = ev.get("session_date_et")
                        if sess and sess != self.session_date_et:
                            self._pending_session = sess
        if dropped:
            self._record_drop(target_dom, seq, rx_utc, ev)
        self._wake_worker.set()

    def on_context_change(self, *, mode: str, ticker: str, session_date_et: str) -> None:
        self.ingest_raw_event({
            "domain": "control",
            "event_kind": "context_change",
            "mode": str(mode).upper(),
            "active_ticker": str(ticker).upper(),
            "session_date_et": str(session_date_et),
            "received_at": self.now_fn(),
        })

    def ingest_gex_snapshot(
        self,
        gex_data: dict[str, Any],
        *,
        source: str = "pulse_dealer_gex_live",
        session_date_et: str | None = None,
        received_at: datetime | None = None,
        is_304_unmodified: bool = False,
    ) -> None:
        """Non-blocking passive GEX/Heatmap tap (Stage C). Never makes REST calls."""
        if self._stop.is_set() or not isinstance(gex_data, dict):
            return
        rx_dt = received_at if (isinstance(received_at, datetime) and received_at.tzinfo is not None) else self.now_fn()
        rx_utc = rx_dt.astimezone(UTC)
        summary = gex_data.get("summary") or {}
        cw = finite_float(gex_data.get("call_wall") if gex_data.get("call_wall") is not None else summary.get("call_wall_strike_usd"), positive=True)
        pw = finite_float(gex_data.get("put_wall") if gex_data.get("put_wall") is not None else summary.get("put_wall_strike_usd"), positive=True)
        zg = finite_float(gex_data.get("zero_gamma") if gex_data.get("zero_gamma") is not None else summary.get("gamma_flip_usd"), positive=True)
        near_net = finite_float(gex_data.get("near_spot_net_gex") if gex_data.get("near_spot_net_gex") is not None else summary.get("total_gex_usd"))
        gen_raw = gex_data.get("generated_at_utc") or gex_data.get("generated_at") or gex_data.get("as_of_utc") or gex_data.get("as_of")
        spot_val = finite_float(gex_data.get("spot_usd"), positive=True)
        seq = self._next_seq()
        norm = {
            "source": str(source or "pulse_dealer_gex_live"),
            "session_date_et": str(session_date_et or self.session_date_et),
            "generated_at_utc": str(gen_raw) if gen_raw is not None else "",
            "is_304_unmodified": bool(is_304_unmodified),
            "bucket_completed": bool(gex_data.get("bucket_completed", True)),
            "spot_usd": spot_val,
            "call_wall": cw,
            "put_wall": pw,
            "zero_gamma": zg,
            "near_spot_net_gex": near_net,
            "_rx_utc": rx_utc,
        }
        try:
            self._gex_q.put_nowait((seq, norm))
        except queue.Full:
            try:
                self._gex_q.get_nowait()
            except queue.Empty:
                pass
            try:
                self._gex_q.put_nowait((seq, norm))
            except queue.Full:
                pass
        self._wake_worker.set()

    def _drain_gex_queue(
        self,
        def_gex: list[tuple[int, dict[str, Any]]],
        *,
        max_seq: int | None = None,
        max_rx_utc: datetime | None = None,
    ) -> None:
        ready: list[tuple[int, dict[str, Any]]] = []
        kept: list[tuple[int, dict[str, Any]]] = []
        for s, item in def_gex:
            if (max_seq is None or s <= max_seq) and (max_rx_utc is None or item["_rx_utc"] <= max_rx_utc):
                ready.append((s, item))
            else:
                kept.append((s, item))
        def_gex[:] = kept

        while True:
            try:
                s, item = self._gex_q.get_nowait()
            except queue.Empty:
                break
            if (max_seq is not None and s > max_seq) or (max_rx_utc is not None and item["_rx_utc"] > max_rx_utc):
                def_gex.append((s, item))
            else:
                ready.append((s, item))
        if not ready or self._storage_degraded:
            return
        ready.sort(key=lambda pair: pair[0])
        rows_to_persist = []
        norm_objs = []
        avail_now = self.now_fn().astimezone(UTC)
        for seq, item in ready:
            rx_dt = item["_rx_utc"]
            av_dt = max(avail_now, rx_dt)
            obj = {
                "ingest_seq": seq,
                "session_date_et": str(item["session_date_et"]),
                "source": str(item["source"]),
                "generated_at_utc": str(item["generated_at_utc"]),
                "available_at_utc": av_dt.isoformat(),
                "is_304_unmodified": bool(item["is_304_unmodified"]),
                "bucket_completed": bool(item["bucket_completed"]),
                "spot_usd": item["spot_usd"],
                "call_wall": item["call_wall"],
                "put_wall": item["put_wall"],
                "zero_gamma": item["zero_gamma"],
                "near_spot_net_gex": item["near_spot_net_gex"],
            }
            norm_objs.append(obj)
            rows_to_persist.append((
                seq, self.run_id, obj["session_date_et"], obj["source"],
                obj["generated_at_utc"], obj["available_at_utc"],
                json.dumps(obj, ensure_ascii=False, allow_nan=False),
            ))
        try:
            with self.store.conn:
                self.store.conn.executemany(
                    "INSERT OR IGNORE INTO gex_snapshots (ingest_seq, run_id, session_date_et, source, generated_at_utc, available_at_utc, payload_json) VALUES (?,?,?,?,?,?,?)",
                    rows_to_persist,
                )
            with self._state_lock:
                for obj in norm_objs:
                    self._gex_history.append(obj)
        except sqlite3.Error:
            pass

    def _roll_session(self, sess: str, now: datetime) -> None:
        """Called after flushing the old prefix, before staging the switch itself."""
        with self._cnt_lock:
            old = self.accounting_snapshot()
            for dom, counts in self._counters.items():
                # Only the switch has already been dequeued. Everything behind it
                # belongs to the next run and cannot be counted as pending yesterday.
                queued = counts["queued"]
                carry = queued + int(dom == "control")
                old[dom]["received"] -= carry
                old[dom]["pending"] -= queued
                self._counters[dom] = dict.fromkeys(counts, 0)
                self._counters[dom].update(received=carry, queued=queued)
        self._persist_counters_now(old)
        with self.store.conn:
            self.store.conn.execute("UPDATE observer_runs SET closed_at_utc=? WHERE run_id=?",
                                    (now.isoformat(), self.run_id))
        self._init_run_for_session(sess)
        self._flush_count = 0

    def _stage_event(
        self,
        seq: int,
        ev: dict[str, Any],
        staged_ctrl: list[dict[str, Any]],
        staged_idx: list[dict[str, Any]],
        staged_quotes: dict[str, list[dict[str, Any]]],
        staged_flow: list[dict[str, Any]],
    ) -> None:
        """Validate & stage one event without mutating committed live state (commit-before-apply)."""
        dom = ev["_target_dom"]
        rx_dt: datetime = ev["_rx_utc"]
        avail_dt = self.now_fn().astimezone(UTC)
        if avail_dt < rx_dt:
            avail_dt = rx_dt

        if dom == "control" and ev.get("event_kind") == "context_change" and ev.get("mode") == "LIVE":
            sess = str(ev.get("session_date_et") or self.session_date_et)
            if sess != self.session_date_et:
                try:
                    valid = (sess > self.session_date_et and sess == rx_dt.astimezone(ET).date().isoformat()
                             and mcal.is_nyse_trading_day(date.fromisoformat(sess)))
                except ValueError:
                    valid = False
                if not valid:
                    with self._seq_lock:
                        if self._pending_session == sess:
                            self._pending_session = None
                    with self._cnt_lock:
                        self._counters[dom]["rejected"] += 1
                    return
                self._flush_batches(staged_ctrl, staged_idx, staged_quotes, staged_flow)
                self._roll_session(sess, avail_dt)
                with self._seq_lock:
                    if self._pending_session == sess:
                        self._pending_session = None
                avail_dt = max(avail_dt, self.now_fn().astimezone(UTC))

        with self._state_lock:
            self._consumed_watermarks[dom] = max(self._consumed_watermarks[dom], seq)
        if dom != "control" and self.restrict_to_tail_window and not self._tail_gate_start <= rx_dt <= self._tail_gate_end:
            with self._cnt_lock:
                self._counters[dom]["rejected"] += 1
            return

        if dom in ("index", "flow"):
            # These channels can omit mode, but an explicit non-live flag must never
            # become live evidence, including revisions and cancellations.
            flags = ("outer_mode", "outer_quote_mode", "inner_mode", "inner_quote_mode", "mode", "quote_mode")
            if any(str(ev[k]).strip().lower() != "live" for k in flags if ev.get(k) not in (None, "")):
                with self._cnt_lock:
                    self._counters[dom]["rejected"] += 1
                return

        if dom == "control":
            kind = str(ev.get("event_kind") or "control")
            prev_ctx, _ = self._ctx_at_seq(seq)
            cur_sess = str(prev_ctx["session_date_et"])
            cur_mode = str(prev_ctx["mode"])
            cur_tk = str(prev_ctx["active_ticker"])
            cur_sched = prev_ctx["sched"]
            next_mkt_ep = int(prev_ctx["mkt_ep"])
            next_flow_ep = int(prev_ctx["flow_ep"])
            prev_conf = set(prev_ctx["confirmed_contracts"])
            prev_seen_ack = bool(prev_ctx["seen_sub_ack"])

            atk = str(ev.get("active_ticker") or cur_tk).upper()
            confirmed_delta: set[str] | None = None
            unsub_tombstones: list[str] = []
            gap_obj: dict[str, Any] | None = None
            sk = str(ev.get("stream_kind") or "market").lower()
            new_conf_state = set(prev_conf)
            new_seen_ack = prev_seen_ack

            if kind == "connected":
                if sk == "market":
                    next_mkt_ep = safe_epoch(ev.get("epoch"), next_mkt_ep + 1)
                    confirmed_delta = set()
                    new_conf_state = set()
                    new_seen_ack = True
                else:
                    next_flow_ep = safe_epoch(ev.get("epoch"), next_flow_ep + 1)
            elif kind == "disconnected":
                if sk == "market":
                    next_mkt_ep = safe_epoch(ev.get("epoch"), next_mkt_ep + 1)
                    confirmed_delta = set()
                    new_conf_state = set()
                    new_seen_ack = True
                    gap_obj = {
                        "gap_id": f"break:{self.run_id}:market:{seq}",
                        "run_id": self.run_id,
                        "session_date_et": cur_sess,
                        "domain": "market",
                        "gap_kind": "WS_DISCONNECT_MARKET",
                        "window_start_utc": rx_dt.isoformat(),
                        "window_end_utc": avail_dt.isoformat(),
                        "available_at_utc": avail_dt.isoformat(),
                        "lost_count": 0,
                        "source_ts_unknown": 0,
                        "notes": "market WS disconnected",
                    }
                else:
                    next_flow_ep = safe_epoch(ev.get("epoch"), next_flow_ep + 1)
                    gap_obj = {
                        "gap_id": f"break:{self.run_id}:flow:{seq}",
                        "run_id": self.run_id,
                        "session_date_et": cur_sess,
                        "domain": "flow",
                        "gap_kind": "WS_DISCONNECT_FLOW",
                        "window_start_utc": rx_dt.isoformat(),
                        "window_end_utc": avail_dt.isoformat(),
                        "available_at_utc": avail_dt.isoformat(),
                        "lost_count": 0,
                        "source_ts_unknown": 0,
                        "notes": "flow WS disconnected",
                    }
            elif kind == "ticker_switch":
                next_mkt_ep = safe_epoch(ev.get("market_epoch"), next_mkt_ep + 1)
                next_flow_ep = safe_epoch(ev.get("flow_epoch"), next_flow_ep + 1)
                confirmed_delta = set()
                new_conf_state = set()
                new_seen_ack = True
                gap_obj = {
                    "gap_id": f"break:{self.run_id}:switch:{seq}",
                    "run_id": self.run_id,
                    "session_date_et": cur_sess,
                    "domain": "all",
                    "gap_kind": "TICKER_SWITCH",
                    "window_start_utc": rx_dt.isoformat(),
                    "window_end_utc": avail_dt.isoformat(),
                    "available_at_utc": avail_dt.isoformat(),
                    "lost_count": 0,
                    "source_ts_unknown": 0,
                    "notes": f"ticker switch {cur_tk}->{atk}",
                }
            elif kind == "context_change":
                new_mode = str(ev.get("mode") or cur_mode).upper()
                # SA1-03: Never touch _ws_market_epoch / _ws_flow_epoch on DEMO/HISTORICAL pause or LIVE resume!
                if new_mode != "LIVE":
                    if new_mode != cur_mode:
                        cur_mode = new_mode
                        gap_obj = {
                            "gap_id": f"ctx:{self.run_id}:pause:{seq}",
                            "run_id": self.run_id,
                            "session_date_et": cur_sess,
                            "domain": "all",
                            "gap_kind": f"CONTEXT_PAUSED_{new_mode}",
                            "window_start_utc": rx_dt.isoformat(),
                            "window_end_utc": avail_dt.isoformat(),
                            "available_at_utc": avail_dt.isoformat(),
                            "lost_count": 0,
                            "source_ts_unknown": 0,
                            "notes": f"context paused to {new_mode}; live session {cur_sess} & WS epoch {next_mkt_ep} preserved",
                        }
                else:
                    if new_mode != cur_mode or atk != cur_tk:
                        cur_mode = "LIVE"
                        gap_obj = {
                            "gap_id": f"ctx:{self.run_id}:resume:{seq}",
                            "run_id": self.run_id,
                            "session_date_et": cur_sess,
                            "domain": "all",
                            "gap_kind": "CONTEXT_RESUMED_LIVE",
                            "window_start_utc": rx_dt.isoformat(),
                            "window_end_utc": avail_dt.isoformat(),
                            "available_at_utc": avail_dt.isoformat(),
                            "lost_count": 0,
                            "source_ts_unknown": 0,
                            "notes": f"resumed LIVE on {atk} with preserved WS epoch {next_mkt_ep}",
                        }
            elif kind == "sub_ack":
                ep = safe_epoch(ev.get("epoch"), next_mkt_ep)
                if ep == next_mkt_ep:
                    new_conf = {str(s).strip().upper() for s in (ev.get("confirmed") or []) if str(s).strip()}
                    removed = prev_conf - new_conf
                    # SA1-01: unsubscribed or re-added symbols invalidate prior stale quotes via tombstone!
                    confirmed_delta = new_conf
                    new_conf_state = set(new_conf)
                    new_seen_ack = True
                    unsub_tombstones = sorted(removed | (new_conf - prev_conf))

            eff_tk = atk if kind == "ticker_switch" or (kind == "context_change" and cur_mode == "LIVE") else cur_tk
            new_ctx = {
                "mode": cur_mode,
                "active_ticker": eff_tk,
                "mkt_ep": next_mkt_ep,
                "flow_ep": next_flow_ep,
                "session_date_et": cur_sess,
                "sched": cur_sched,
                "confirmed_contracts": new_conf_state,
                "seen_sub_ack": new_seen_ack,
            }
            self._batch_ctx_timeline.append((seq, new_ctx))
            self._batch_ctx_timeline.sort(key=lambda pair: pair[0])

            payload_obj = {k: v for k, v in ev.items() if k not in ("_rx_utc", "_target_dom", "received_at")}
            db_row = (
                seq, self.run_id, cur_sess, kind,
                str(ev.get("stream_kind") or ""), eff_tk,
                next_mkt_ep, next_flow_ep,
                json.dumps(payload_obj, default=str),
                rx_dt.isoformat(), rx_dt.isoformat(), avail_dt.isoformat(),
            )

            staged_ctrl.append({
                "seq": seq,
                "kind": kind,
                "db_row": db_row,
                "new_mode": cur_mode,
                "new_ticker": eff_tk,
                "next_mkt_ep": next_mkt_ep,
                "next_flow_ep": next_flow_ep,
                "confirmed_delta": confirmed_delta,
                "clear_quotes": kind in ("ticker_switch", "context_change") or (
                    kind in ("connected", "disconnected") and sk == "market"
                ),
                "removed_quotes": list(unsub_tombstones) if kind == "sub_ack" else [],
                "gap": gap_obj,
            })
            with self._cnt_lock:
                self._counters["control"]["buffered"] += 1
            return

        if dom == "index":
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["index"]["dropped"] += 1
                return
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
            ep = safe_epoch(ev.get("epoch"), 0)
            ctx, dep_ctrl_seq = self._ctx_at_seq(seq)
            ctx_ok = (ctx["mode"] == "LIVE" and ctx["active_ticker"] == "SPX" and ep == ctx["mkt_ep"])
            cur_sess = str(ctx["session_date_et"])
            if (not ctx_ok) or ch != "index-price" or ev_dt is None or px is None or ev_dt > rx_dt or ev_dt.astimezone(ET).date().isoformat() != cur_sess:
                with self._cnt_lock:
                    self._counters["index"]["rejected"] += 1
                return

            with self._cnt_lock:
                self._latency_tracker.record("index_src_to_rx_ms", (rx_dt - ev_dt).total_seconds() * 1000.0, at_utc=rx_dt)
                self._latency_tracker.record("index_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0, at_utc=avail_dt)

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
            staged_idx.append({
                "seq": seq,
                "dep_ctrl_seq": dep_ctrl_seq,
                "tick": tick_row,
                "db_row": (
                    seq, self.run_id, cur_sess, "SPX", px, "nightwatch_ws.index_price",
                    tick_row["quote_mode"], ep, tick_row["event_at_utc"],
                    tick_row["received_at_utc"], tick_row["available_at_utc"],
                    tick_row["supplier_visible_at_utc"], "OK",
                ),
            })
            with self._cnt_lock:
                self._counters["index"]["buffered"] += 1
            return

        if dom == "option_quote":
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["option_quote"]["dropped"] += 1
                return
            sym = str(ev.get("symbol") or "").strip().upper()
            out_m = str(ev.get("outer_mode")).strip().lower() if ev.get("outer_mode") not in (None, "") else ""
            out_qm = str(ev.get("outer_quote_mode")).strip().lower() if ev.get("outer_quote_mode") not in (None, "") else ""
            in_m = str(ev.get("inner_mode")).strip().lower() if ev.get("inner_mode") not in (None, "") else ""
            in_qm = str(ev.get("inner_quote_mode")).strip().lower() if ev.get("inner_quote_mode") not in (None, "") else ""
            all_modes = [m for m in (out_m, out_qm, in_m, in_qm) if m]

            ev_dt = parse_ts_utc(ev.get("raw_ts"))
            sv_raw = ev.get("supplier_visible_at")
            sv_dt = parse_ts_utc(sv_raw) if sv_raw is not None else None
            bid = finite_float(ev.get("bid"), positive=True)
            ask = finite_float(ev.get("ask"), positive=True)
            bsz, bsz_ok = _safe_sqlite_int(ev.get("bid_size"))
            asz, asz_ok = _safe_sqlite_int(ev.get("ask_size"))
            ep = safe_epoch(ev.get("epoch"), 0)
            # SA1-01 & SB0-03: Must be confirmed both at receipt (`ev["confirmed"]`) and under speculative/committed context at `seq`!
            ctx, dep_ctrl_seq = self._ctx_at_seq(seq)
            ctx_ok = (ctx["mode"] == "LIVE" and ctx["active_ticker"] == "SPX" and ep == ctx["mkt_ep"])
            cur_sess = str(ctx["session_date_et"])
            seen_ack = bool(ctx["seen_sub_ack"])
            in_confirmed_set = sym in ctx["confirmed_contracts"]
            confirmed_at_rx = bool(ev.get("confirmed")) and (in_confirmed_set if seen_ack else True)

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
            elif not bsz_ok or not asz_ok:
                reject_reason = "INVALID_SIZE_RANGE"
            elif not confirmed_at_rx:
                reject_reason = "UNCONFIRMED_CONTRACT"
            elif not all_modes:
                reject_reason = "BAD_MODE_MISSING"
            elif any(m != "live" for m in all_modes):
                reject_reason = f"NON_LIVE_MODE_{','.join(sorted(set(all_modes)))}"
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

            eff_mode_str = in_qm or in_m or out_qm or out_m or "missing"
            q_state = {
                "ingest_seq": seq,
                "run_id": self.run_id,
                "session_date_et": cur_sess,
                "symbol": sym,
                "status": "VALID" if reject_reason is None else "REJECTED",
                "reject_reason": reject_reason or "",
                "bid": bid,
                "ask": ask,
                "bid_size": bsz,
                "ask_size": asz,
                "quote_mode": eff_mode_str,
                "outer_mode": out_m,
                "outer_quote_mode": out_qm,
                "inner_mode": in_m,
                "inner_quote_mode": in_qm,
                "confirmed": bool(confirmed_at_rx),
                "tombstone": False,
                "connection_epoch": ep,
                "event_at_utc": ev_dt.isoformat() if ev_dt else None,
                "received_at_utc": rx_dt.isoformat(),
                "available_at_utc": avail_dt.isoformat(),
                "supplier_visible_at_utc": sv_dt.isoformat() if sv_dt else None,
            }

            if reject_reason is None and ev_dt is not None:
                with self._cnt_lock:
                    self._latency_tracker.record("quote_src_to_rx_ms", (rx_dt - ev_dt).total_seconds() * 1000.0, at_utc=rx_dt)
                    self._latency_tracker.record("quote_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0, at_utc=avail_dt)

            if occ_ok and sym:
                item = {
                    "seq": seq,
                    "dep_ctrl_seq": dep_ctrl_seq,
                    "sym": sym,
                    "q_state": q_state,
                    "db_row": (
                        seq, self.run_id, cur_sess, sym, q_state["status"], q_state["reject_reason"],
                        bid, ask, bsz, asz, eff_mode_str, out_m, out_qm, in_m, in_qm,
                        int(bool(confirmed_at_rx)), 0, ep,
                        q_state["event_at_utc"], q_state["received_at_utc"],
                        q_state["available_at_utc"], q_state["supplier_visible_at_utc"],
                    ),
                }
                bucket = staged_quotes.setdefault(sym, [])
                if bucket:
                    with self._cnt_lock:
                        self._counters["option_quote"]["coalesced"] += 1
                    bucket[-1] = item
                else:
                    bucket.append(item)
                    with self._cnt_lock:
                        self._counters["option_quote"]["buffered"] += 1
            else:
                with self._cnt_lock:
                    self._counters["option_quote"]["rejected"] += 1
            return

        if dom == "flow":
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["flow"]["dropped"] += 1
                return
            ep = safe_epoch(ev.get("epoch"), 0)
            ctx, dep_ctrl_seq = self._ctx_at_seq(seq)
            ctx_ok = (ctx["mode"] == "LIVE" and ctx["active_ticker"] == "SPX" and ep == ctx["flow_ep"])
            cur_sess = str(ctx["session_date_et"])
            ctx_sched = ctx["sched"]
            gs, ge = (ctx_sched["warmup_dt"], ctx_sched["close_dt"]) if ctx_sched["is_trading_day"] else (avail_dt, avail_dt)
            if not ctx_ok:
                with self._cnt_lock:
                    self._counters["flow"]["rejected"] += 1
                return
            key = flow_aggregate_key(ev)
            rank = flow_revision_rank(ev)
            is_cancel = 1 if rank[2] else 0
            raw_sym = str(ev.get("contract_symbol") or ev.get("option_symbol") or "").strip().upper().split(":")[-1]
            occ_dt = parse_ts_utc(ev.get("occurred_at") or ev.get("occurredAt") or ev.get("timestamp"))
            sv_raw = ev.get("supplier_visible_at") if "supplier_visible_at" in ev else ev.get("available_at")
            sv_dt = parse_ts_utc(sv_raw) if sv_raw is not None else None
            if (sv_raw is not None and sv_dt is None) or (sv_dt is not None and sv_dt > avail_dt):
                with self._cnt_lock:
                    self._counters["flow"]["rejected"] += 1
                return

            if is_cancel and any(ev.get(k) is not None for k in ("occurred_at", "occurredAt", "timestamp")):
                if occ_dt is None or occ_dt > rx_dt:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
            if not is_cancel:
                if not key or not raw_sym or occ_dt is None or occ_dt > rx_dt:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
                if occ_dt.astimezone(ET).date().isoformat() != cur_sess or not (gs <= occ_dt < ge):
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
                prem = finite_float(ev.get("premium_usd"), positive=True)
                cts_val = ev.get("contracts") if ev.get("contracts") is not None else ev.get("size")
                cts = finite_float(cts_val, positive=True)
                if prem is None or cts is None:
                    with self._cnt_lock:
                        self._counters["flow"]["rejected"] += 1
                    return
            else:
                # Cancels (even without aggregate_key!) MUST flow into reducer so UNATTRIBUTABLE_CANCEL degrades accurately (SA0-03)!
                if raw_sym:
                    try:
                        occ_tk, exp, _, _ = parse_occ_symbol(raw_sym)
                        if occ_tk != "SPXW" or exp != cur_sess:
                            with self._cnt_lock:
                                self._counters["flow"]["rejected"] += 1
                            return
                    except ValueError:
                        pass

            if occ_dt is not None:
                with self._cnt_lock:
                    self._latency_tracker.record("flow_src_to_rx_ms", (rx_dt - occ_dt).total_seconds() * 1000.0, at_utc=rx_dt)
                    self._latency_tracker.record("flow_rx_to_avail_ms", (avail_dt - rx_dt).total_seconds() * 1000.0, at_utc=avail_dt)

            # Minimal slim payload for O(1) memory & clean DB footprint (SA1-06)
            slim_payload = {
                k: v
                for k, v in ev.items()
                if k not in ("_rx_utc", "_target_dom", "received_at") and v is not None
            }
            row_obj = {
                "ingest_seq": seq,
                "run_id": self.run_id,
                "session_date_et": cur_sess,
                "aggregate_key": key,
                "contract_symbol": raw_sym,
                "rev_rank": list(rank),
                "is_cancel": is_cancel,
                "connection_epoch": ep,
                "event_at_utc": occ_dt.isoformat() if occ_dt else None,
                "received_at_utc": rx_dt.isoformat(),
                "available_at_utc": avail_dt.isoformat(),
                "supplier_visible_at_utc": sv_dt.isoformat() if sv_dt else None,
                "payload": slim_payload,
            }
            staged_flow.append({
                "seq": seq,
                "dep_ctrl_seq": dep_ctrl_seq,
                "row_obj": row_obj,
                "db_row": (
                    seq, self.run_id, cur_sess, key, raw_sym, json.dumps(list(rank)),
                    is_cancel, ep, row_obj["event_at_utc"],
                    row_obj["received_at_utc"], row_obj["available_at_utc"],
                    row_obj["supplier_visible_at_utc"], json.dumps(slim_payload, default=str),
                ),
            })
            with self._cnt_lock:
                self._counters["flow"]["buffered"] += 1

    def _persist_gaps_list(self, gaps: list[dict[str, Any]]) -> bool:
        if not gaps:
            return True
        rows = [
            (
                g["gap_id"], g["run_id"], g["session_date_et"], g["domain"], g["gap_kind"],
                g["window_start_utc"], g["window_end_utc"], g["available_at_utc"],
                int(g.get("lost_count") or 0), int(g.get("source_ts_unknown") or 0), str(g.get("notes") or ""),
            )
            for g in gaps
        ]
        try:
            with self.store.conn:
                self.store.conn.executemany(
                    """
                    INSERT OR IGNORE INTO domain_gaps (
                        gap_id, run_id, session_date_et, domain, gap_kind,
                        window_start_utc, window_end_utc, available_at_utc,
                        lost_count, source_ts_unknown, notes
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    rows,
                )
            return True
        except sqlite3.Error:
            return False

    def _record_db_write_failure(self, domain: str, items: list[dict[str, Any]], err_msg: str) -> None:
        now_utc = self.now_fn().astimezone(UTC)
        times: list[str] = []
        for it in items:
            if "tick" in it:
                times.append(str(it["tick"]["event_at_utc"]))
            elif "q_state" in it:
                times.append(str(it["q_state"].get("event_at_utc") or it["q_state"]["received_at_utc"]))
            elif "row_obj" in it:
                times.append(str(it["row_obj"].get("event_at_utc") or it["row_obj"]["received_at_utc"]))
            elif "db_row" in it:
                times.append(str(it["db_row"][9]))
        w_start = min(times) if times else now_utc.isoformat()
        w_end = max(times) if times else now_utc.isoformat()
        with self._unpersisted_gaps_lock:
            self._db_err_seg_seq += 1
            seg = self._db_err_seg_seq
        gap = {
            "gap_id": f"db_err:{self.run_id}:{domain}:{now_utc.strftime('%Y%m%d%H%M')}:s{seg}",
            "run_id": self.run_id,
            "session_date_et": self.session_date_et,
            "domain": domain,
            "gap_kind": "DB_WRITE_FAILED",
            "window_start_utc": w_start,
            "window_end_utc": w_end,
            "available_at_utc": now_utc.isoformat(),
            "lost_count": len(items),
            "source_ts_unknown": 0,
            "notes": f"{domain} sqlite write error: {err_msg[:140]}",
        }
        # Persist immediately or queue in _unpersisted_gaps for retry after lock clears!
        if not self._persist_gaps_list([gap]):
            self._add_coalesced_gap(gap, target_unpersisted=True)
        else:
            self._add_coalesced_gap(gap, target_unpersisted=False)

    def _persist_counters_now(self, acc: dict[str, dict[str, int]] | None = None) -> None:
        if acc is None:
            acc = self.accounting_snapshot()
        with self._cnt_lock:
            lat = self._latency_tracker.summarize()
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
        except sqlite3.Error:
            pass

    def _flush_batches(
        self,
        staged_ctrl: list[dict[str, Any]],
        staged_idx: list[dict[str, Any]],
        staged_quotes: dict[str, list[dict[str, Any]]],
        staged_flow: list[dict[str, Any]],
    ) -> None:
        # Step 1: Promote coalesced drop groups to immutable segments and retry unpersisted gaps (SA0-06 & SB0-05)
        with self._unpersisted_gaps_lock:
            if self._pending_drop_gaps:
                for pg in self._pending_drop_gaps.values():
                    self._unpersisted_gaps[str(pg["gap_id"])] = pg
                self._pending_drop_gaps.clear()
            pending_gaps = list(self._unpersisted_gaps.values())
        if pending_gaps:
            if self._persist_gaps_list(pending_gaps):
                with self._unpersisted_gaps_lock:
                    for g in pending_gaps:
                        self._unpersisted_gaps.pop(g["gap_id"], None)

        if not (staged_ctrl or staged_idx or staged_quotes or staged_flow):
            return

        # Step 2: Enforce live DB+WAL cap before committing high-volume streams (SA1-06)
        self._flush_count += 1
        if self.max_db_mb > 0 and (self._flush_count % 25 == 1) and not self._storage_degraded:
            if self.store.db_and_wal_bytes() > self.max_db_mb * 1024 * 1024:
                self._storage_degraded = True
                now_iso = self.now_fn().astimezone(UTC).isoformat()
                sgap = {
                    "gap_id": f"storage:{self.run_id}:limit",
                    "run_id": self.run_id,
                    "session_date_et": self.session_date_et,
                    "domain": "all",
                    "gap_kind": "STORAGE_LIMIT_EXCEEDED",
                    "window_start_utc": now_iso,
                    "window_end_utc": now_iso,
                    "available_at_utc": now_iso,
                    "lost_count": 1,
                    "source_ts_unknown": 0,
                    "notes": f"DB+WAL exceeded {self.max_db_mb} MB",
                }
                if not self._persist_gaps_list([sgap]):
                    self._add_coalesced_gap(sgap, target_unpersisted=True)
                else:
                    self._add_coalesced_gap(sgap, target_unpersisted=False)

        t0 = time.monotonic()

        # Domain 1: control (isolated DB commit; live state applied in seq order alongside committed quotes below)
        committed_ctrl: list[dict[str, Any]] = []
        if staged_ctrl:
            ctrl_rows = [it["db_row"] for it in staged_ctrl]
            ctrl_gaps = [it["gap"] for it in staged_ctrl if it["gap"] is not None]
            try:
                with self.store.conn:
                    self.store.conn.executemany(
                        "INSERT INTO control_events (ingest_seq, run_id, session_date_et, event_kind, stream_kind, active_ticker, market_epoch, flow_epoch, payload_json, event_at_utc, received_at_utc, available_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        ctrl_rows,
                    )
                if ctrl_gaps and not self._persist_gaps_list(ctrl_gaps):
                    for cg in ctrl_gaps:
                        self._add_coalesced_gap(cg, target_unpersisted=True)
                else:
                    for cg in ctrl_gaps:
                        self._add_coalesced_gap(cg, target_unpersisted=False)
                committed_ctrl = list(staged_ctrl)
                with self._cnt_lock:
                    self._counters["control"]["persisted"] += len(staged_ctrl)
                    self._counters["control"]["buffered"] -= len(staged_ctrl)
            except sqlite3.Error as exc:
                self._record_db_write_failure("control", staged_ctrl, str(exc))
                with self._cnt_lock:
                    self._counters["control"]["dropped"] += len(staged_ctrl)
                    self._counters["control"]["buffered"] -= len(staged_ctrl)
                failed_ctrl_seq = min(it["seq"] for it in staged_ctrl)
                # SB0-03: Purge staged downstream domain rows that relied on uncommitted control transitions
                dep_idx = [it for it in staged_idx if it.get("dep_ctrl_seq") is not None and it["dep_ctrl_seq"] >= failed_ctrl_seq]
                if dep_idx:
                    staged_idx[:] = [it for it in staged_idx if not (it.get("dep_ctrl_seq") is not None and it["dep_ctrl_seq"] >= failed_ctrl_seq)]
                    self._record_db_write_failure("index", dep_idx, f"rolled back after control commit failure: {exc}")
                    with self._cnt_lock:
                        self._counters["index"]["dropped"] += len(dep_idx)
                        self._counters["index"]["buffered"] -= len(dep_idx)
                dep_q: list[dict[str, Any]] = []
                for sym_k in list(staged_quotes.keys()):
                    kept_q: list[dict[str, Any]] = []
                    for it in staged_quotes[sym_k]:
                        if it.get("dep_ctrl_seq") is not None and it["dep_ctrl_seq"] >= failed_ctrl_seq:
                            dep_q.append(it)
                        else:
                            kept_q.append(it)
                    if kept_q:
                        staged_quotes[sym_k] = kept_q
                    else:
                        staged_quotes.pop(sym_k, None)
                if dep_q:
                    self._record_db_write_failure("option_quote", dep_q, f"rolled back after control commit failure: {exc}")
                    with self._cnt_lock:
                        self._counters["option_quote"]["dropped"] += len(dep_q)
                        self._counters["option_quote"]["buffered"] -= len(dep_q)
                dep_fl = [it for it in staged_flow if it.get("dep_ctrl_seq") is not None and it["dep_ctrl_seq"] >= failed_ctrl_seq]
                if dep_fl:
                    staged_flow[:] = [it for it in staged_flow if not (it.get("dep_ctrl_seq") is not None and it["dep_ctrl_seq"] >= failed_ctrl_seq)]
                    self._record_db_write_failure("flow", dep_fl, f"rolled back after control commit failure: {exc}")
                    with self._cnt_lock:
                        self._counters["flow"]["dropped"] += len(dep_fl)
                        self._counters["flow"]["buffered"] -= len(dep_fl)

        # Domain 2: index (isolated commit before apply!)
        if staged_idx:
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["index"]["dropped"] += len(staged_idx)
                    self._counters["index"]["buffered"] -= len(staged_idx)
            else:
                idx_rows = [it["db_row"] for it in staged_idx]
                try:
                    with self.store.conn:
                        self.store.conn.executemany(
                            "INSERT INTO index_ticks (ingest_seq, run_id, session_date_et, symbol, price, source, quote_mode, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc, quality_flag) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            idx_rows,
                        )
                    with self._state_lock:
                        for it in staged_idx:
                            self._index_ticks.append(it["tick"])
                            self._persisted_watermarks["index"] = max(self._persisted_watermarks["index"], it["seq"])
                        if len(self._index_ticks) > 30000:
                            del self._index_ticks[:5000]
                        tracker = self._av_tracker
                        cur_sess = self.session_date_et
                        cur_mode = self.context_mode
                        cur_tk = self.active_ticker
                        cur_ep = self._ws_market_epoch
                        cur_gaps = list(self._gaps_by_id.values())
                        cur_flow = self._flow_reducer.snapshot()
                        cur_sched = self._sched
                        cur_q_ok = bool(any(q.get("status") == "VALID" for dq in self._quote_history.values() for q in dq))
                    if tracker is not None and cur_mode == "LIVE" and cur_tk == "SPX":
                        new_revs: list[dict[str, Any]] = []
                        for it in staged_idx:
                            new_revs.extend(
                                tracker.on_index_tick(
                                    it["tick"],
                                    gaps=cur_gaps,
                                    flow_snap=cur_flow,
                                    quote_evaluability="OK" if cur_q_ok else "UNAVAILABLE",
                                    active_epoch=cur_ep,
                                )
                            )
                        if new_revs:
                            exp_rev = (cur_sched["close_dt"] + timedelta(minutes=30)) if cur_sched.get("is_trading_day") else (self.now_fn().astimezone(UTC) + timedelta(minutes=30))
                            rev_rows = [
                                (
                                    rv["event_id"], rv["dedup_key"], self.run_id, cur_sess, rv["version"],
                                    rv["event_kind"], rv["direction"], rv["pivot_at_utc"], float(rv["pivot_price"]),
                                    rv["observed_at_utc"], json.dumps(rv, ensure_ascii=False, allow_nan=False),
                                )
                                for rv in new_revs
                            ]
                            try:
                                with self.store.conn:
                                    self.store.conn.executemany(
                                        "INSERT OR IGNORE INTO reversal_events (event_id, dedup_key, run_id, session_date_et, version, event_kind, direction, pivot_at_utc, pivot_price, observed_at_utc, payload_json) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                                        rev_rows,
                                    )
                                    if self.enable_discord and self.discord_reversal_cards:
                                        for rv in new_revs:
                                            ev_pay = build_tail_reversal_event(rv)
                                            enqueue_tail_outbox_conn(
                                                self.store.conn,
                                                outbox_id=f"rev:{rv['event_id']}",
                                                run_id=self.run_id,
                                                session_date_et=cur_sess,
                                                event_kind="tail_reversal",
                                                event_payload=ev_pay,
                                                created_at_utc=self.now_fn().astimezone(UTC),
                                                expires_at_utc=exp_rev,
                                            )
                                with self._state_lock:
                                    self._rev_events.extend(new_revs)
                                if self._discord_dispatcher is not None and self.discord_reversal_cards:
                                    self._discord_dispatcher.wake()
                            except sqlite3.Error:
                                pass
                    with self._cnt_lock:
                        self._counters["index"]["persisted"] += len(staged_idx)
                        self._counters["index"]["buffered"] -= len(staged_idx)
                except sqlite3.Error as exc:
                    self._record_db_write_failure("index", staged_idx, str(exc))
                    with self._cnt_lock:
                        self._counters["index"]["dropped"] += len(staged_idx)
                        self._counters["index"]["buffered"] -= len(staged_idx)

        # Domain 3: option_quote (isolated commit before apply, row-by-row OverflowError/ValueError fallback!)
        flat_quotes = [item for items in staged_quotes.values() for item in items]
        committed_quotes: list[dict[str, Any]] = []
        if flat_quotes:
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["option_quote"]["dropped"] += len(flat_quotes)
                    self._counters["option_quote"]["buffered"] -= len(flat_quotes)
            else:
                rejected_cnt = 0
                try:
                    with self.store.conn:
                        self.store.conn.executemany(
                            "INSERT INTO quote_snapshots (ingest_seq, run_id, session_date_et, symbol, status, reject_reason, bid, ask, bid_size, ask_size, quote_mode, outer_mode, outer_quote_mode, inner_mode, inner_quote_mode, confirmed, tombstone, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            [it["db_row"] for it in flat_quotes],
                        )
                    committed_quotes = flat_quotes
                except (OverflowError, TypeError, ValueError):
                    for it in flat_quotes:
                        try:
                            with self.store.conn:
                                self.store.conn.execute(
                                    "INSERT INTO quote_snapshots (ingest_seq, run_id, session_date_et, symbol, status, reject_reason, bid, ask, bid_size, ask_size, quote_mode, outer_mode, outer_quote_mode, inner_mode, inner_quote_mode, confirmed, tombstone, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                    it["db_row"],
                                )
                            committed_quotes.append(it)
                        except (OverflowError, TypeError, ValueError):
                            rejected_cnt += 1
                except sqlite3.Error as exc:
                    self._record_db_write_failure("option_quote", flat_quotes, str(exc))
                    with self._cnt_lock:
                        self._counters["option_quote"]["dropped"] += len(flat_quotes)
                        self._counters["option_quote"]["buffered"] -= len(flat_quotes)
                    committed_quotes = []

                if committed_quotes or rejected_cnt:
                    with self._cnt_lock:
                        self._counters["option_quote"]["persisted"] += len(committed_quotes)
                        self._counters["option_quote"]["rejected"] += rejected_cnt
                        self._counters["option_quote"]["buffered"] -= (len(committed_quotes) + rejected_cnt)

        # Apply committed control & quote transitions in strict monotonic `seq` order so live matches replay!
        if committed_ctrl or committed_quotes:
            ordered = [
                (it["seq"], "ctrl", it) for it in committed_ctrl
            ] + [
                (it["seq"], "quote", it) for it in committed_quotes
            ]
            ordered.sort(key=lambda pair: pair[0])
            for _, kind_tag, it in ordered:
                if kind_tag == "ctrl":
                    with self._state_lock:
                        self.context_mode = it["new_mode"]
                        self.active_ticker = it["new_ticker"]
                        self._ws_market_epoch = it["next_mkt_ep"]
                        self._ws_flow_epoch = it["next_flow_ep"]
                        if it["confirmed_delta"] is not None:
                            self._confirmed_contracts = set(it["confirmed_delta"])
                            self._seen_sub_ack = True
                        if it["clear_quotes"]:
                            self._quote_history.clear()
                            if self._av_tracker is not None:
                                self._av_tracker.reset_window(new_epoch=it["next_mkt_ep"])
                        elif it["removed_quotes"]:
                            for sym_rem in it["removed_quotes"]:
                                self._quote_history.pop(sym_rem, None)
                        self._persisted_watermarks["control"] = max(self._persisted_watermarks["control"], it["seq"])
                else:
                    with self._state_lock:
                        dq = self._quote_history.setdefault(it["sym"], deque(maxlen=16))
                        dq.append(it["q_state"])
                        self._persisted_watermarks["option_quote"] = max(self._persisted_watermarks["option_quote"], it["seq"])

        # Domain 4: flow (isolated commit before apply to shared FlowStateReducer)
        if staged_flow:
            if self._storage_degraded:
                with self._cnt_lock:
                    self._counters["flow"]["dropped"] += len(staged_flow)
                    self._counters["flow"]["buffered"] -= len(staged_flow)
            else:
                try:
                    with self.store.conn:
                        self.store.conn.executemany(
                            "INSERT INTO flow_events (ingest_seq, run_id, session_date_et, aggregate_key, contract_symbol, rev_rank_json, is_cancel, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc, payload_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            [it["db_row"] for it in staged_flow],
                        )
                    with self._state_lock:
                        for it in staged_flow:
                            self._flow_reducer.ingest(it["row_obj"])
                            self._persisted_watermarks["flow"] = max(self._persisted_watermarks["flow"], it["seq"])
                    with self._cnt_lock:
                        self._counters["flow"]["persisted"] += len(staged_flow)
                        self._counters["flow"]["buffered"] -= len(staged_flow)
                except sqlite3.Error as exc:
                    self._record_db_write_failure("flow", staged_flow, str(exc))
                    with self._cnt_lock:
                        self._counters["flow"]["dropped"] += len(staged_flow)
                        self._counters["flow"]["buffered"] -= len(staged_flow)

        with self._cnt_lock:
            self._latency_tracker.record("flush_latency_ms", (time.monotonic() - t0) * 1000.0, at_utc=self.now_fn().astimezone(UTC))

        now_mono = time.monotonic()
        if (now_mono - self._last_counter_persist) >= 2.0:
            self._persist_counters_now()
            self._last_counter_persist = now_mono

        staged_ctrl.clear()
        staged_idx.clear()
        staged_quotes.clear()
        staged_flow.clear()
        self._batch_ctx_timeline.clear()

    def _issue_checkpoint_on_worker(self, params: dict[str, Any]) -> dict[str, Any] | None:
        """Execute checkpoint freeze & SQLite persistence strictly inside the single writer thread."""
        checkpoint_id = str(params["checkpoint_id"])
        issued_at = params["issued_at"].astimezone(UTC)
        missed = bool(params.get("missed"))
        cancel_ev = params.get("cancel_ev")
        if cancel_ev is not None and cancel_ev.is_set():
            return None

        # The memory cache is bounded. Older committed gaps remain evidence even
        # during an extended outage. Never hold the callback lock for SQLite I/O.
        archived_gaps = {}
        if len(self._gaps_by_id) >= 1000:
            archived_gaps = {
                row["gap_id"]: dict(row) for row in self.store.conn.execute(
                    "SELECT * FROM domain_gaps WHERE session_date_et=?", (self.session_date_et,)
                )
            }
        with self._state_lock:
            if checkpoint_id in self._issued_checkpoints:
                return None
            sess = self.session_date_et
            exp_sess = params.get("session_date_et")
            if exp_sess is not None and str(exp_sess) != sess:
                return None
            sched = self._sched
            if not missed and sched["is_trading_day"] and checkpoint_id in sched["checkpoints"]:
                actual_now = self.now_fn().astimezone(UTC)
                meta = sched["checkpoints"][checkpoint_id]
                win_end_dt = meta["window_end_dt"]
                if actual_now < meta["scheduled_dt"]:
                    return None  # An early call must not occupy the unique checkpoint.
                if actual_now >= win_end_dt:
                    missed = True
                    issued_at = actual_now
                else:
                    issued_at = actual_now
            ticks = [
                t for t in self._index_ticks
                if (av_t := parse_ts_utc(t.get("available_at_utc"))) is None or av_t <= issued_at
            ]
            quotes = {}
            for sym, dq in self._quote_history.items():
                # Pick latest committed snapshot with available_at <= issued_at (prevents future quote clobbering!)
                chosen = None
                for q in dq:
                    av = parse_ts_utc(q.get("available_at_utc"))
                    if av is not None and av <= issued_at:
                        chosen = q
                if chosen is not None:
                    quotes[sym] = chosen
            archived_gaps.update(self._gaps_by_id)
            gaps = sorted(archived_gaps.values(), key=lambda g: (g["available_at_utc"], g["gap_id"]))
            watermarks = dict(self._persisted_watermarks)
            consumed = dict(self._consumed_watermarks)
            ep = self._ws_market_epoch
            flow_ep = self._ws_flow_epoch
            confirmed = frozenset(self._confirmed_contracts) if self._seen_sub_ack else None
            flow_gap_reasons: list[str] = []
            warmup_dt = sched["warmup_dt"] if sched["is_trading_day"] else issued_at
            is_cp50 = (checkpoint_id == "CP_50" and sched["is_trading_day"] and "CP_50" in sched["checkpoints"])
            cp50_sched_dt = sched["checkpoints"]["CP_50"]["scheduled_dt"] if is_cp50 else None
            for g in gaps:
                dom = str(g.get("domain") or "").lower()
                if dom in ("flow", "control", "all"):
                    ws = parse_ts_utc(g.get("window_start_utc"))
                    we = parse_ts_utc(g.get("window_end_utc"))
                    g_av = parse_ts_utc(g.get("available_at_utc") or g.get("window_end_utc") or g.get("window_start_utc"))
                    if is_cp50 and cp50_sched_dt is not None:
                        if (g_av is None or g_av < cp50_sched_dt) and (ws is None or we is None or (we > warmup_dt and ws < cp50_sched_dt)):
                            flow_gap_reasons.append(str(g.get("gap_kind") or "GAP"))
                    else:
                        if (g_av is None or g_av <= issued_at) and (ws is None or we is None or (we > warmup_dt and ws <= issued_at)):
                            flow_gap_reasons.append(str(g.get("gap_kind") or "GAP"))
            if is_cp50:
                flow_snap = self._flow_reducer.snapshot_pre_50(flow_domain_degraded=bool(flow_gap_reasons), flow_gap_reasons=flow_gap_reasons)
            else:
                flow_snap = self._flow_reducer.snapshot(flow_domain_degraded=bool(flow_gap_reasons), flow_gap_reasons=flow_gap_reasons)
            gex_cut = cp50_sched_dt if (is_cp50 and cp50_sched_dt is not None) else issued_at
            chosen_gex = None
            for gx in self._gex_history:
                gx_av = parse_ts_utc(gx.get("available_at_utc"))
                if gx_av is not None and (gx_av < gex_cut if is_cp50 else gx_av <= gex_cut):
                    chosen_gex = gx
            prior_cps_snap = dict(self._prior_checkpoints)
            healthy = self._worker_healthy
            stor_deg = self._storage_degraded

        if cancel_ev is not None and cancel_ev.is_set():
            return None

        freeze_mono = time.monotonic()
        pre_persist_dt = self.now_fn().astimezone(UTC)
        snap = evaluate_checkpoint(
            session_date_et=sess,
            checkpoint_id=checkpoint_id,
            mode="live",
            issued_at=issued_at,
            index_ticks=ticks,
            quote_states=quotes,
            flow_health_override=flow_snap,
            gaps=gaps,
            domain_watermarks=watermarks,
            consumed_audit=consumed,
            active_epoch=ep,
            active_flow_epoch=flow_ep,
            confirmed_contracts=confirmed,
            missed=missed,
            worker_healthy=healthy,
            storage_degraded=stor_deg,
            persisted_at_utc=pre_persist_dt.isoformat(),
            prior_checkpoints=prior_cps_snap,
            gex_snapshot=chosen_gex,
        )
        if cancel_ev is not None and cancel_ev.is_set():
            return None
        # Bind a freeze to the gap segments actually visible, including ties
        # and later reports of older source times. Replay still reads the rows.
        snap["gap_ids_at_freeze"] = [g["gap_id"] for g in gaps]
        outbox_enqueued = False
        try:
            with self.store.conn:
                cur = self.store.conn.execute(
                    """
                    INSERT OR IGNORE INTO checkpoint_snapshots (
                        run_id, session_date_et, version, mode, event_type, checkpoint_id,
                        scheduled_at_utc, issued_at_utc, persisted_at_utc, input_cutoff_utc, status, verdict,
                        input_digest_sha256, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self.run_id, sess, VERSION, "live", snap["event_type"], checkpoint_id,
                        snap["scheduled_at_utc"], snap["issued_at_utc"], snap["persisted_at_utc"],
                        snap["input_cutoff_utc"], snap["status"], snap["verdict"],
                        snap["input_digest_sha256"],
                        json.dumps(snap, ensure_ascii=False, allow_nan=False),
                    ),
                )
                inserted = (cur.rowcount == 1)
                if inserted and self.enable_discord and checkpoint_id in PREVIEW_CHECKPOINTS:
                    sched_cp = (sched.get("checkpoints") or {}).get(checkpoint_id) or {}
                    w_end = sched_cp.get("window_end_dt") or issued_at
                    ttl_delta = timedelta(hours=2) if checkpoint_id == "CP_61" else timedelta(seconds=120)
                    card_ev = build_tail_checkpoint_event(snap)
                    if self.radar_provider and checkpoint_id in ("CP_51", "CP_55"):
                        try:
                            from tail_discord import add_radar_context
                            add_radar_context(card_ev, self.radar_provider(), issued_at)
                        except Exception:
                            pass  # optional context cannot block a checkpoint or its outbox

                    enqueue_tail_outbox_conn(
                        self.store.conn,
                        outbox_id=f"cp:{sess}:{VERSION}:{checkpoint_id}",
                        run_id=self.run_id,
                        session_date_et=sess,
                        event_kind="tail_card",
                        event_payload=card_ev,
                        created_at_utc=pre_persist_dt,
                        expires_at_utc=w_end + ttl_delta,
                    )
                    outbox_enqueued = True
            freeze_to_persist_ms = max(0.0, (time.monotonic() - freeze_mono) * 1000.0)
            persist_dt = self.now_fn().astimezone(UTC)
            if persist_dt > pre_persist_dt:
                snap["persisted_at_utc"] = persist_dt.isoformat()
                if inserted:
                    try:
                        with self.store.conn:
                            self.store.conn.execute(
                                "UPDATE checkpoint_snapshots SET persisted_at_utc=?, payload_json=? WHERE run_id=? AND session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview' AND checkpoint_id=?",
                                (snap["persisted_at_utc"], json.dumps(snap, ensure_ascii=False, allow_nan=False), self.run_id, sess, VERSION, checkpoint_id),
                            )
                    except sqlite3.Error:
                        pass
            with self._cnt_lock:
                self._latency_tracker.record("sched_to_freeze_ms", float(snap["scheduled_to_issued_ms"]), at_utc=issued_at)
                if inserted:
                    self._latency_tracker.record("freeze_to_persist_ms", freeze_to_persist_ms, at_utc=persist_dt)
            self._persist_counters_now()
            with self._state_lock:
                self._issued_checkpoints.add(checkpoint_id)
                if inserted:
                    self._prior_checkpoints[checkpoint_id] = snap
            if outbox_enqueued and self._discord_dispatcher is not None:
                self._discord_dispatcher.wake()
            return snap if inserted else None
        except sqlite3.Error as exc:
            now_iso = self.now_fn().astimezone(UTC).isoformat()
            gap = {
                "gap_id": f"cp_db_err:{self.run_id}:{checkpoint_id}",
                "run_id": self.run_id,
                "session_date_et": sess,
                "domain": "all",
                "gap_kind": "CHECKPOINT_PERSIST_FAILED",
                "window_start_utc": now_iso,
                "window_end_utc": now_iso,
                "available_at_utc": now_iso,
                "lost_count": 1,
                "source_ts_unknown": 0,
                "notes": str(exc)[:180],
            }
            if not self._persist_gaps_list([gap]):
                self._add_coalesced_gap(gap, target_unpersisted=True)
            else:
                self._add_coalesced_gap(gap, target_unpersisted=False)
            return None

    def _drain_queues_step(
        self,
        staged_ctrl: list[dict[str, Any]],
        staged_idx: list[dict[str, Any]],
        staged_quotes: dict[str, list[dict[str, Any]]],
        staged_flow: list[dict[str, Any]],
        *,
        def_lists: dict[str, list[tuple[int, dict[str, Any]]]],
        max_seq: int | None = None,
        max_rx_utc: datetime | None = None,
    ) -> bool:
        # Never apply an ACK or rollover ahead of earlier data from another
        # queue. Keep at most one head per queue across bounded drain steps.
        queues = {"idx_ctrl": self.index_control_q, "flow": self.flow_q, "quote": self.quote_q}
        with self._seq_lock:
            boundary = self._seq if max_seq is None else max_seq
        heads = []

        def pull(key: str) -> None:
            if not def_lists[key]:
                try:
                    def_lists[key].append(queues[key].get_nowait())
                except queue.Empty:
                    return
            seq, _ = def_lists[key][0]
            if seq <= boundary:
                heapq.heappush(heads, (seq, key))

        for key in queues:
            pull(key)
        count = 0
        while heads and count < self.batch_size:
            seq, key = heapq.heappop(heads)
            _, ev = def_lists[key][0]
            if max_rx_utc is not None and ev["_rx_utc"] > max_rx_utc:
                break
            def_lists[key].pop()
            with self._cnt_lock:
                self._counters[ev["_target_dom"]]["queued"] -= 1
            self._stage_event(seq, ev, staged_ctrl, staged_idx, staged_quotes, staged_flow)
            count += 1
            pull(key)
        return count > 0

    def _worker_loop(self) -> None:
        staged_ctrl: list[dict[str, Any]] = []
        staged_idx: list[dict[str, Any]] = []
        staged_quotes: dict[str, list[dict[str, Any]]] = {}
        staged_flow: list[dict[str, Any]] = []
        def_lists: dict[str, list[tuple[int, dict[str, Any]]]] = {"idx_ctrl": [], "flow": [], "quote": []}
        def_gex: list[tuple[int, dict[str, Any]]] = []
        last_flush = time.monotonic()

        while (
            not self._stop.is_set()
            or not self.index_control_q.empty()
            or not self.quote_q.empty()
            or not self.flow_q.empty()
            or not self._gex_q.empty()
            or any(def_lists.values())
            or def_gex
            or not self._cmd_q.empty()
        ):
            try:
                has_cmd = not self._cmd_q.empty()
                did_work = False
                if not has_cmd:
                    did_work = self._drain_queues_step(
                        staged_ctrl, staged_idx, staged_quotes, staged_flow,
                        def_lists=def_lists,
                    )
                    self._drain_gex_queue(def_gex)
                    has_cmd = not self._cmd_q.empty()

                total_buf = len(staged_ctrl) + len(staged_idx) + len(staged_quotes) + len(staged_flow)
                if (
                    total_buf >= self.batch_size
                    or (total_buf > 0 and ((time.monotonic() - last_flush) >= self.flush_interval_sec or self._stop.is_set()))
                    or self._unpersisted_gaps
                    or self._pending_drop_gaps
                ) and not has_cmd:
                    self._flush_batches(staged_ctrl, staged_idx, staged_quotes, staged_flow)
                    last_flush = time.monotonic()

                # Execute synchronous commands inline on sole SQLite writer thread with strict causal cutoff
                while True:
                    try:
                        cmd_name, params, done_ev, box = self._cmd_q.get_nowait()
                    except queue.Empty:
                        break
                    try:
                        cancel_ev = params.get("cancel_ev")
                        if cancel_ev is not None and cancel_ev.is_set():
                            box["result"] = None
                            continue
                        with self._seq_lock:
                            cmd_max_seq = params.get("max_seq", self._seq)
                        cmd_max_rx = params["issued_at"].astimezone(UTC) if cmd_name == "ISSUE_CP" and "issued_at" in params else None
                        while self._drain_queues_step(
                            staged_ctrl, staged_idx, staged_quotes, staged_flow,
                            def_lists=def_lists, max_seq=cmd_max_seq, max_rx_utc=cmd_max_rx,
                        ):
                            if cancel_ev is not None and cancel_ev.is_set():
                                break
                        self._drain_gex_queue(def_gex, max_seq=cmd_max_seq, max_rx_utc=cmd_max_rx)
                        if cancel_ev is not None and cancel_ev.is_set():
                            box["result"] = None
                            continue
                        self._flush_batches(staged_ctrl, staged_idx, staged_quotes, staged_flow)
                        last_flush = time.monotonic()
                        if cmd_name == "ISSUE_CP":
                            box["result"] = self._issue_checkpoint_on_worker(params)
                        elif cmd_name == "ENQUEUE_SUMMARY":
                            box["result"] = self._enqueue_summary_on_worker()
                        elif cmd_name == "FLUSH":
                            box["result"] = True
                        elif cmd_name == "CLOSE_SAVE":
                            self._persist_counters_now()
                            box["result"] = True
                    except Exception as exc:
                        box["error"] = exc
                    finally:
                        done_ev.set()
                    did_work = True

                if not did_work:
                    self._wake_worker.wait(timeout=self.flush_interval_sec)
                    self._wake_worker.clear()
            except Exception as exc:
                # SA1-04: worker loop must never die silently
                with self._state_lock:
                    self._worker_healthy = False
                now_iso = self.now_fn().astimezone(UTC).isoformat()
                gap = {
                    "gap_id": f"worker_err:{self.run_id}:{uuid.uuid4().hex[:8]}",
                    "run_id": self.run_id,
                    "session_date_et": self.session_date_et,
                    "domain": "all",
                    "gap_kind": "WORKER_EXCEPTION",
                    "window_start_utc": now_iso,
                    "window_end_utc": now_iso,
                    "available_at_utc": now_iso,
                    "lost_count": 1,
                    "source_ts_unknown": 0,
                    "notes": f"{type(exc).__name__}: {str(exc)[:140]}",
                }
                self._add_coalesced_gap(gap, target_unpersisted=True)

        while any(def_lists.values()) or def_gex or not self.index_control_q.empty() or not self.flow_q.empty() or not self.quote_q.empty() or not self._gex_q.empty():
            self._drain_gex_queue(def_gex)
            if not self._drain_queues_step(staged_ctrl, staged_idx, staged_quotes, staged_flow, def_lists=def_lists):
                if not def_gex and self._gex_q.empty():
                    break
        if staged_ctrl or staged_idx or staged_quotes or staged_flow or self._unpersisted_gaps or self._pending_drop_gaps:
            self._flush_batches(staged_ctrl, staged_idx, staged_quotes, staged_flow)

    def _run_cmd(self, cmd_name: str, params: dict[str, Any], *, timeout_sec: float = 2.0) -> Any:
        done_ev = threading.Event()
        box: dict[str, Any] = {}
        if "max_seq" not in params:
            with self._seq_lock:
                self._quote_generation += 1
                params["max_seq"] = self._seq
        self._cmd_q.put((cmd_name, params, done_ev, box))
        self._wake_worker.set()
        if not done_ev.wait(timeout=timeout_sec):
            cancel_ev = params.get("cancel_ev")
            if cancel_ev is not None:
                cancel_ev.set()
            raise TimeoutError(f"Worker command {cmd_name} timed out after {timeout_sec}s")
        if "error" in box:
            raise box["error"]
        return box.get("result")

    def _mark_missed_before_startup(self, now_utc: datetime) -> None:
        sched = self._sched
        if not sched["is_trading_day"]:
            return
        for cid in ALL_CHECKPOINTS:
            meta = sched["checkpoints"][cid]
            if now_utc >= meta["window_end_dt"] and cid not in self._issued_checkpoints:
                self.issue_checkpoint_now(cid, issued_at=now_utc, missed=True)

    def issue_checkpoint_now(
        self,
        checkpoint_id: str,
        *,
        issued_at: datetime,
        missed: bool = False,
        timeout_sec: float = 2.0,
        enforce_window: bool = True,  # Compatibility only. The live writer always checks its clock.
    ) -> dict[str, Any] | None:
        if not self._worker_thread.is_alive():
            return None
        cancel_ev = threading.Event()
        with self._state_lock:
            snap_sess = self.session_date_et
        with self._seq_lock:
            self._quote_generation += 1  # Later updates may not replace pre-freeze evidence.
            max_seq = self._seq
        try:
            return self._run_cmd(
                "ISSUE_CP",
                {
                    "checkpoint_id": checkpoint_id,
                    "session_date_et": snap_sess,
                    "issued_at": issued_at,
                    "missed": missed,
                    "max_seq": max_seq,
                    "cancel_ev": cancel_ev,
                },
                timeout_sec=timeout_sec,
            )
        except TimeoutError:
            cancel_ev.set()
            return None

    def _scheduler_loop(self) -> None:
        while not self._stop.is_set():
            with self._state_lock:
                sched = self._sched
                issued_set = set(self._issued_checkpoints)
            if not sched["is_trading_day"]:
                self._stop.wait(timeout=1.0)
                continue
            now_utc = self.now_fn().astimezone(UTC)
            pending_next: list[tuple[datetime, str, datetime]] = []
            for cid in ALL_CHECKPOINTS:
                if cid in issued_set:
                    continue
                meta = sched["checkpoints"][cid]
                if now_utc >= meta["window_end_dt"]:
                    self.issue_checkpoint_now(cid, issued_at=now_utc, missed=True)
                else:
                    pending_next.append((meta["scheduled_dt"], cid, meta["window_end_dt"]))
            if not pending_next:
                self._stop.wait(timeout=1.0)
                continue
            pending_next.sort(key=lambda x: x[0])
            sched_dt, cid, win_end_dt = pending_next[0]
            if now_utc < sched_dt:
                wait_s = min(1.0, max(0.01, (sched_dt - now_utc).total_seconds()))
                self._stop.wait(timeout=wait_s)
                continue
            # Inside [T, T+3s): for CP_55 wait only for a QUALIFIED native SPX tick (delay <= 2s, same epoch) until +2.85s
            if cid == "CP_55":
                deadline_55 = sched_dt + timedelta(seconds=2.85)
                while not self._stop.is_set():
                    cur_now = self.now_fn().astimezone(UTC)
                    with self._state_lock:
                        ep = self._ws_market_epoch
                        has_ft = any(
                            sched_dt <= (ev_d := parse_ts_utc(r.get("event_at_utc")) or cur_now + timedelta(seconds=1)) < cur_now
                            and (rx_d := parse_ts_utc(r.get("received_at_utc"))) is not None
                            and (av_d := parse_ts_utc(r.get("available_at_utc"))) is not None
                            and ev_d <= rx_d <= av_d <= cur_now
                            and 0.0 <= (rx_d - ev_d).total_seconds() <= MAX_DELAY_SEC
                            and safe_epoch(r.get("connection_epoch"), 0) == ep
                            for r in self._index_ticks
                        )
                    if has_ft or cur_now >= deadline_55:
                        rem_s = max(0.05, (win_end_dt - cur_now).total_seconds())
                        issue_t = self.now_fn().astimezone(UTC)
                        if issue_t >= win_end_dt:
                            self.issue_checkpoint_now(cid, issued_at=issue_t, missed=True)
                        else:
                            res = self.issue_checkpoint_now(cid, issued_at=issue_t, missed=False, timeout_sec=rem_s, enforce_window=True)
                            if res is None and self.now_fn().astimezone(UTC) >= win_end_dt:
                                self.issue_checkpoint_now(cid, issued_at=self.now_fn().astimezone(UTC), missed=True)
                        break
                    self._stop.wait(timeout=0.05)
            else:
                issue_t = self.now_fn().astimezone(UTC)
                if issue_t >= win_end_dt:
                    self.issue_checkpoint_now(cid, issued_at=issue_t, missed=True)
                else:
                    rem_s = max(0.05, (win_end_dt - issue_t).total_seconds())
                    res = self.issue_checkpoint_now(cid, issued_at=issue_t, missed=False, timeout_sec=rem_s, enforce_window=True)
                    if res is None and self.now_fn().astimezone(UTC) >= win_end_dt:
                        self.issue_checkpoint_now(cid, issued_at=self.now_fn().astimezone(UTC), missed=True)

    def _enqueue_summary_on_worker(self) -> bool:
        if not self.enable_discord:
            return False
        with self._state_lock:
            sess = self.session_date_et
            cps = [self._prior_checkpoints[c] for c in ALL_CHECKPOINTS if c in self._prior_checkpoints]
            revs = list(self._rev_events)
        if not cps:
            return False
        now_utc = self.now_fn().astimezone(UTC)
        summary_ev = build_tail_summary_event({
            "session_date_et": sess,
            "version": VERSION,
            "checkpoints": cps,
            "reversals": revs,
            "accounting_status": "LIVE_OPEN",
        })
        try:
            with self.store.conn:
                inserted = enqueue_tail_outbox_conn(
                    self.store.conn,
                    outbox_id=f"summary:{sess}:{VERSION}",
                    run_id=self.run_id,
                    session_date_et=sess,
                    event_kind="tail_report",
                    event_payload=summary_ev,
                    created_at_utc=now_utc,
                    expires_at_utc=now_utc + timedelta(hours=4),
                )
            if inserted and self._discord_dispatcher is not None:
                self._discord_dispatcher.wake()
            return bool(inserted)
        except sqlite3.Error:
            return False

    def enqueue_post_close_summary(self, timeout_sec: float = 2.0) -> bool:
        if not self.enable_discord or not self._worker_thread.is_alive():
            return False
        try:
            return bool(self._run_cmd("ENQUEUE_SUMMARY", {}, timeout_sec=timeout_sec))
        except TimeoutError:
            return False

    def flush(self, timeout_sec: float = 2.0) -> None:
        if not self._worker_thread.is_alive():
            return
        try:
            self._run_cmd("FLUSH", {}, timeout_sec=timeout_sec)
        except TimeoutError:
            pass

    def _pending_total(self) -> int:
        with self._cnt_lock:
            return sum(int(self._counters[d]["queued"]) + int(self._counters[d]["buffered"]) for d in DOMAINS)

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
        db_bytes = self.store.db_and_wal_bytes()
        return {"peak_rss_mb": rss_mb, "db_size_bytes": db_bytes}

    def close(self) -> None:
        if self._worker_thread.is_alive():
            try:
                self._run_cmd("CLOSE_SAVE", {}, timeout_sec=2.0)
            except Exception:
                pass
        self._stop.set()
        self._wake_worker.set()
        self._worker_thread.join(timeout=3.0)
        if self._sched_thread is not None:
            self._sched_thread.join(timeout=2.0)
        if self._discord_dispatcher is not None:
            try:
                self._discord_dispatcher.drain_once()
            except Exception:
                pass
            self._discord_dispatcher.stop(timeout_sec=3.0)

        acc = self.accounting_snapshot()
        with self._cnt_lock:
            lat = self._latency_tracker.summarize()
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


def _iter_table_keyset(
    conn: sqlite3.Connection,
    table: str,
    session_date_et: str,
    *,
    chunk_size: int = 2000,
) -> Iterator[dict[str, Any]]:
    """Stream rows strictly in `(available_at_utc, ingest_seq)` order over one ordered snapshot cursor."""
    sql = (
        f"SELECT * FROM {table} WHERE session_date_et=? "
        f"ORDER BY available_at_utc ASC, ingest_seq ASC"
    )
    cur = conn.execute(sql, (session_date_et,))
    try:
        while True:
            rows = cur.fetchmany(chunk_size)
            if not rows:
                break
            for r in rows:
                yield dict(r)
    finally:
        cur.close()


EVENT_TABLES = {
    "control": "control_events", "index": "index_ticks",
    "option_quote": "quote_snapshots", "flow": "flow_events",
}


class _ReplayTimeline:
    """Single pass. A later commit can share the exact clock value of a frozen input."""

    def __init__(self, conn: sqlite3.Connection, session_date_et: str) -> None:
        self.streams = {
            dom: _iter_table_keyset(conn, table, session_date_et)
            for dom, table in EVENT_TABLES.items()
        }
        self.heads = {dom: next(it, None) for dom, it in self.streams.items()}

    def _domain_rows(self, dom: str, cutoff: datetime, limit: int | None):
        while (row := self.heads[dom]) is not None:
            av_s = str(row["available_at_utc"])
            seq = int(row["ingest_seq"])
            av_dt = parse_ts_utc(av_s)
            if (av_dt is not None and av_dt > cutoff) or (limit is not None and seq > limit):
                return  # Leave this head in place for the next checkpoint.
            self.heads[dom] = next(self.streams[dom], None)
            if dom == "flow" and row.get("payload_json"):
                row["payload"] = json.loads(row["payload_json"])
            yield av_s, seq, dom, row

    def through(self, cutoff: datetime, limits: dict[str, int]):
        return heapq.merge(*(self._domain_rows(d, cutoff, limits.get(d)) for d in self.streams))


def replay_session(
    session_date_et: str,
    *,
    db_path: Path | str = DEFAULT_OBSERVER_DB,
    out_dir: Path | str | None = DEFAULT_PREVIEW_OUT_DIR,
) -> dict[str, Any]:
    """Deterministic zero-network streaming offline replay from isolated `spx_tail_observer.sqlite3`."""
    db_p = Path(db_path)
    if not db_p.is_file():
        raise FileNotFoundError(f"Observer DB not found: {db_p}")
    sched = session_checkpoints(session_date_et)
    if not sched["is_trading_day"]:
        raise ValueError(f"{session_date_et} is not a NYSE trading day")

    replay_snaps: list[dict[str, Any]] = []
    live_match_details: dict[str, Any] = {}

    with closing(TailObserverStore(db_p, read_only=True)) as store:
        # One WAL snapshot across counters, checkpoints and the event cursors.
        store.conn.execute("BEGIN")
        db_bytes = store.db_and_wal_bytes()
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
                "SELECT rowid AS frozen_order, * FROM checkpoint_snapshots WHERE session_date_et=? AND version=? AND mode='live' AND event_type='checkpoint_preview'",
                (session_date_et, VERSION),
            ).fetchall()
        }
        run_rows = [
            dict(r) for r in store.conn.execute(
                "SELECT * FROM observer_runs WHERE session_date_et=? ORDER BY started_at_utc ASC",
                (session_date_et,),
            ).fetchall()
        ]
        existing_tbls = {
            str(r[0])
            for r in store.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        gex_rows = (
            [
                json.loads(str(r["payload_json"]))
                for r in store.conn.execute(
                    "SELECT payload_json FROM gex_snapshots WHERE session_date_et=? ORDER BY available_at_utc ASC, ingest_seq ASC",
                    (session_date_et,),
                ).fetchall()
            ]
            if "gex_snapshots" in existing_tbls
            else []
        )
        persisted_rev_rows = (
            [
                json.loads(str(r["payload_json"]))
                for r in store.conn.execute(
                    "SELECT payload_json FROM reversal_events WHERE session_date_et=? ORDER BY observed_at_utc ASC, event_id ASC",
                    (session_date_et,),
                ).fetchall()
            ]
            if "reversal_events" in existing_tbls
            else []
        )

        # Single monotonic streaming pass across all 8 checkpoints ordered by cutoff timestamp
        cp_order = sorted(
            ALL_CHECKPOINTS,
            key=lambda cid: (
                (parse_ts_utc(live_cp_rows[cid]["input_cutoff_utc"]) if cid in live_cp_rows else (sched["checkpoints"][cid]["scheduled_dt"] + timedelta(seconds=1.0))).isoformat(),
                live_cp_rows[cid]["frozen_order"] if cid in live_cp_rows else math.inf,
                cid,
            ),
        )

        replay_ticks: list[dict[str, Any]] = []
        replay_quotes: dict[str, dict[str, Any]] = {}
        cp50_cutoff_dt = sched["checkpoints"]["CP_50"]["scheduled_dt"]
        flow_reducer = FlowStateReducer(
            session_date_et=session_date_et,
            warmup_dt=sched["warmup_dt"],
            close_dt=sched["close_dt"],
            cp50_cutoff_utc=cp50_cutoff_dt,
        )
        av_tracker = AVReversalTracker(
            session_date_et=session_date_et,
            warmup_dt=sched["warmup_dt"],
            cp50_dt=cp50_cutoff_dt,
        )
        watermarks = {d: 0 for d in DOMAINS}
        active_ep = 0
        active_flow_ep = 0
        confirmed_contracts: set[str] | None = None
        seen_sub_ack = False

        timeline = _ReplayTimeline(store.conn, session_date_et)
        snaps_by_cid: dict[str, dict[str, Any]] = {}
        replay_gex_idx = 0
        latest_gex: dict[str, Any] | None = None

        for cid in cp_order:
            cp_meta = sched["checkpoints"][cid]
            live_row = live_cp_rows.get(cid)
            live_payload = {}
            if live_row is not None:
                live_payload = json.loads(live_row["payload_json"]) if live_row.get("payload_json") else {}
                cutoff_dt = parse_ts_utc(live_row["input_cutoff_utc"]) or cp_meta["window_end_dt"]
                was_missed = str(live_row["status"]) == "MISSED"
                persisted_at_s = str(live_row.get("persisted_at_utc") or live_payload.get("persisted_at_utc") or "")
                live_reasons = list(live_payload.get("unavailable_reasons") or [])
                worker_healthy = "WORKER_UNHEALTHY" not in live_reasons
                storage_degraded_flag = "STORAGE_LIMIT_EXCEEDED" in live_reasons
            else:
                cutoff_dt = cp_meta["scheduled_dt"] + timedelta(seconds=1.0)
                was_missed = False
                persisted_at_s = None
                worker_healthy = True
                storage_degraded_flag = False

            limits = live_payload.get("persisted_watermarks") or {}
            for av_s, seq, dom, r in timeline.through(cutoff_dt, limits):
                av_ev_dt = parse_ts_utc(av_s)
                if av_ev_dt is not None:
                    watermarks[dom] = max(watermarks[dom], seq)
                    if dom == "control":
                        ek = str(r.get("event_kind") or "")
                        if ek == "process_restart":
                            # SB0-04: New process starts fresh WS connections while retaining hydrated flow/index state
                            active_ep = 0
                            active_flow_ep = 0
                            replay_quotes.clear()
                            confirmed_contracts = None
                            seen_sub_ack = False
                            av_tracker.reset_window(new_epoch=0)
                        elif ek in ("connected", "disconnected", "ticker_switch", "context_change"):
                            active_ep = safe_epoch(r.get("market_epoch"), active_ep)
                            active_flow_ep = safe_epoch(r.get("flow_epoch"), active_flow_ep)
                            if ek == "ticker_switch" or (
                                ek in ("connected", "disconnected") and str(r.get("stream_kind") or "market").lower() == "market"
                            ):
                                confirmed_contracts = set()
                                seen_sub_ack = True
                                replay_quotes.clear()
                                av_tracker.reset_window(new_epoch=active_ep)
                            elif ek == "context_change":
                                replay_quotes.clear()
                                av_tracker.reset_window(new_epoch=active_ep)
                        elif ek == "sub_ack":
                            payload_d = json.loads(r["payload_json"]) if r.get("payload_json") else {}
                            # market_epoch in the row is the resulting context, not the ACK's origin.
                            ep = safe_epoch(payload_d.get("epoch"), safe_epoch(r.get("market_epoch"), active_ep))
                            if ep == active_ep:
                                new_conf = {str(s).strip().upper() for s in (payload_d.get("confirmed") or []) if str(s).strip()}
                                old_conf = confirmed_contracts or set()
                                for removed_sym in (old_conf - new_conf) | (new_conf - old_conf):
                                    replay_quotes.pop(removed_sym, None)
                                confirmed_contracts = new_conf
                                seen_sub_ack = True
                    elif dom == "index":
                        replay_ticks.append(r)
                        vis_gaps_so_far = [g for g in gap_rows if (parse_ts_utc(g.get("available_at_utc")) or av_ev_dt) <= av_ev_dt]
                        q_ok_so_far = any(str(q.get("status") or "").upper() == "VALID" for q in replay_quotes.values())
                        av_tracker.on_index_tick(
                            r,
                            gaps=vis_gaps_so_far,
                            flow_snap=flow_reducer.snapshot(),
                            quote_evaluability="OK" if q_ok_so_far else "UNAVAILABLE",
                            active_epoch=active_ep,
                        )
                    elif dom == "option_quote":
                        sym = str(r["symbol"]).upper()
                        replay_quotes[sym] = r
                    elif dom == "flow":
                        flow_reducer.ingest(r, cutoff_utc=cutoff_dt)

            is_cp50 = (cid == "CP_50")
            gex_cut = cp50_cutoff_dt if is_cp50 else cutoff_dt
            while replay_gex_idx < len(gex_rows):
                gex_av_d = parse_ts_utc(gex_rows[replay_gex_idx].get("available_at_utc"))
                if gex_av_d is not None and (gex_av_d < gex_cut if is_cp50 else gex_av_d <= gex_cut):
                    latest_gex = gex_rows[replay_gex_idx]
                    replay_gex_idx += 1
                else:
                    break

            frozen_gaps = set(live_payload["gap_ids_at_freeze"]) if "gap_ids_at_freeze" in live_payload else None
            vis_gaps = []
            flow_gap_reasons: list[str] = []
            for g in gap_rows:
                if frozen_gaps is not None and g["gap_id"] not in frozen_gaps:
                    continue
                g_av = parse_ts_utc(g.get("available_at_utc"))
                if g_av is not None and g_av <= cutoff_dt:
                    vis_gaps.append(g)
                    dom = str(g.get("domain") or "").lower()
                    if dom in ("flow", "control", "all"):
                        ws = parse_ts_utc(g.get("window_start_utc"))
                        we = parse_ts_utc(g.get("window_end_utc"))
                        if is_cp50:
                            if g_av < cp50_cutoff_dt and (ws is None or we is None or (we > sched["warmup_dt"] and ws < cp50_cutoff_dt)):
                                flow_gap_reasons.append(str(g.get("gap_kind") or "GAP"))
                        else:
                            if ws is None or we is None or (we > sched["warmup_dt"] and ws <= cutoff_dt):
                                flow_gap_reasons.append(str(g.get("gap_kind") or "GAP"))

            if is_cp50:
                flow_snap = flow_reducer.snapshot_pre_50(flow_domain_degraded=bool(flow_gap_reasons), flow_gap_reasons=flow_gap_reasons)
            else:
                flow_snap = flow_reducer.snapshot(flow_domain_degraded=bool(flow_gap_reasons), flow_gap_reasons=flow_gap_reasons)
            snap = evaluate_checkpoint(
                session_date_et=session_date_et,
                checkpoint_id=cid,
                mode="replay",
                issued_at=cutoff_dt,
                index_ticks=replay_ticks,
                quote_states=replay_quotes,
                flow_health_override=flow_snap,
                gaps=vis_gaps,
                domain_watermarks=dict(watermarks),
                active_epoch=active_ep,
                active_flow_epoch=active_flow_ep,
                confirmed_contracts=confirmed_contracts if seen_sub_ack else None,
                missed=was_missed,
                worker_healthy=worker_healthy,
                storage_degraded=storage_degraded_flag,
                persisted_at_utc=persisted_at_s or None,
                prior_checkpoints=dict(snaps_by_cid),
                gex_snapshot=latest_gex,
            )
            if live_row is not None:
                digest_match = snap["input_digest_sha256"] == live_row["input_digest_sha256"]
                snap["replay_origin"] = "LIVE_DIGEST_MATCHED" if digest_match else "LIVE_DIGEST_MISMATCH"
                live_match_details[cid] = {
                    "digest_match": digest_match,
                    "live_digest": live_row["input_digest_sha256"],
                    "replay_digest": snap["input_digest_sha256"],
                }
            else:
                snap["replay_origin"] = "RECONSTRUCTED_NO_LIVE_SNAPSHOT"
            snaps_by_cid[cid] = snap

        replay_snaps = [snaps_by_cid[cid] for cid in ALL_CHECKPOINTS]
        persisted_counts = {
            (dom, row["run_id"]): int(row["n"])
            for dom, table in EVENT_TABLES.items()
            for row in store.conn.execute(
                f"SELECT run_id, COUNT(*) AS n FROM {table} WHERE session_date_et=? GROUP BY run_id",
                (session_date_et,),
            )
        }

    # Per-run, per-domain honest conservation & completeness audit (SA0-06 & SB1-02)
    unclosed_runs = [str(r["run_id"]) for r in run_rows if not r.get("closed_at_utc")]
    ctr_by_run: dict[str, dict[str, dict[str, Any]]] = {}
    raw_lat_summaries: list[dict[str, Any]] = []
    seen_run_lat: set[str] = set()
    for row in ctr_rows:
        rid = str(row["run_id"])
        d = str(row["domain"])
        ctr_by_run.setdefault(rid, {})[d] = row
        if rid not in seen_run_lat:
            seen_run_lat.add(rid)
            try:
                parsed_lat = json.loads(row["latency_stats_json"])
                if isinstance(parsed_lat, dict):
                    raw_lat_summaries.append(parsed_lat)
            except ValueError:
                pass

    agg_acc: dict[str, dict[str, Any]] = {
        d: {"received": 0, "rejected": 0, "coalesced": 0, "dropped": 0, "pending": 0, "persisted": 0, "status": "VERIFIED"}
        for d in DOMAINS
    }
    if not run_rows or not ctr_rows:
        for d in DOMAINS:
            agg_acc[d]["status"] = "UNKNOWN"
    else:
        for d in DOMAINS:
            dom_unknown = False
            dom_mismatch = False
            for r in run_rows:
                rid = str(r["run_id"])
                if not r.get("closed_at_utc"):
                    dom_unknown = True
                    continue
                crow = ctr_by_run.get(rid, {}).get(d)
                if crow is None:
                    dom_unknown = True
                    continue
                rec = int(crow["received"])
                rej = int(crow["rejected"])
                coa = int(crow["coalesced"])
                drp = int(crow["dropped"])
                pnd = int(crow["pending"])
                prs = int(crow["persisted"])
                agg_acc[d]["received"] += rec
                agg_acc[d]["rejected"] += rej
                agg_acc[d]["coalesced"] += coa
                agg_acc[d]["dropped"] += drp
                agg_acc[d]["pending"] += pnd
                agg_acc[d]["persisted"] += prs
                if pnd != 0 or rec != (rej + coa + drp + pnd + prs) or prs != persisted_counts.get((d, rid), 0):
                    dom_mismatch = True
            if dom_mismatch:
                agg_acc[d]["status"] = "MISMATCH"
            elif dom_unknown or unclosed_runs:
                agg_acc[d]["status"] = "UNKNOWN"

    lat_summary = merge_latency_summaries(raw_lat_summaries)
    if any(agg_acc[d]["status"] == "MISMATCH" for d in DOMAINS):
        accounting_status = "MISMATCH"
    elif any(agg_acc[d]["status"] == "UNKNOWN" for d in DOMAINS):
        accounting_status = "UNKNOWN"
    else:
        accounting_status = "VERIFIED"

    # Explicit live_match completeness check (SA0-06 & SB1-02)
    expected_cnt = len(ALL_CHECKPOINTS)
    live_frozen_cnt = len(live_match_details)
    matched_cnt = sum(1 for v in live_match_details.values() if v["digest_match"])
    mismatched_cnt = sum(1 for v in live_match_details.values() if not v["digest_match"])
    missing_live_cnt = expected_cnt - live_frozen_cnt
    missed_cnt = sum(1 for r in live_cp_rows.values() if str(r.get("status") or "") == "MISSED")
    live_match_summary = {
        "expected_checkpoints": expected_cnt,
        "live_frozen_count": live_frozen_cnt,
        "matched_count": matched_cnt,
        "mismatched_count": mismatched_cnt,
        "missing_live_count": missing_live_cnt,
        "missed_count": missed_cnt,
        "all_expected_matched": (live_frozen_cnt == expected_cnt and matched_cnt == expected_cnt),
    }

    reversals_out = persisted_rev_rows if persisted_rev_rows else list(av_tracker.events)
    peak_rss = max((float(r.get("peak_rss_mb") or 0.0) for r in run_rows), default=0.0)
    runtime_stats = {"peak_rss_mb": peak_rss, "db_size_bytes": db_bytes}
    report_md = render_quality_report(
        session_date_et,
        mode="replay",
        accounting=agg_acc,
        accounting_status=accounting_status,
        live_match_summary=live_match_summary,
        latencies=lat_summary,
        gaps=gap_rows,
        checkpoints=replay_snaps,
        runtime_stats=runtime_stats,
        reversals=reversals_out,
    )
    report_payload = {
        "version": VERSION,
        "session_date_et": session_date_et,
        "mode": "replay",
        "accounting_status": accounting_status,
        "unclosed_runs": unclosed_runs,
        "accounting": agg_acc,
        "latencies": lat_summary,
        "gaps": gap_rows,
        "reversals": reversals_out,
        "checkpoints": replay_snaps,
        "live_match": live_match_details,
        "live_match_summary": live_match_summary,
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
        "accounting_status": accounting_status,
        "live_match_all": live_match_summary["all_expected_matched"],
        "live_match_summary": live_match_summary,
        "live_match": live_match_details,
        "accounting": agg_acc,
        "gaps_count": len(gap_rows),
        "reversals": reversals_out,
        "bundle": bundle_info,
        "report": report_payload,
        "report_md": report_md,
    }


def evaluate_sessions(
    dates: list[str],
    *,
    db_path: Path | str = DEFAULT_OBSERVER_DB,
) -> dict[str, Any]:
    """Zero-network offline Stage-B3 multi-day coverage & paired increment evaluator."""
    sessions_data: list[dict[str, Any]] = []
    for d in dates:
        rep = replay_session(d, db_path=db_path, out_dir=None)
        sessions_data.append({
            "session_date_et": d,
            "checkpoints": rep["report"]["checkpoints"],
            "reversals": rep["reversals"],
        })
    eval_res = evaluate_multi_day_sessions(sessions_data)
    eval_res["report_md"] = render_evaluation_report(eval_res)
    return eval_res


def _query_dataset_prefix(
    conn: sqlite3.Connection,
    *,
    session_date_et: str,
    ds: str,
    tk: str,
    win_start_utc: str,
    win_end_utc: str,
    query_plans: dict[str, str],
    plan_key: str,
    research_dir: Path | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    eqp_gap = " ".join(
        str(r["detail"])
        for r in conn.execute(
            "EXPLAIN QUERY PLAN SELECT gap_kind, status, window_start_utc, window_end_utc, notes FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=?",
            (session_date_et, ds, tk),
        ).fetchall()
    )
    query_plans[f"gaps:{plan_key}"] = eqp_gap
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
        sample_g_rows = conn.execute(
            "SELECT gap_kind, status, window_start_utc, window_end_utc, notes FROM archive_gaps WHERE session_date_et=? AND dataset=? AND ticker=? AND window_end_utc >= ? AND window_start_utc <= ?",
            (session_date_et, ds, tk, win_start_utc, win_end_utc),
        ).fetchall()

    lost_sum = 0
    for gr in sample_g_rows:
        notes = str(gr["notes"] or "")
        if "lost_count=" in notes:
            try:
                lost_sum += int(notes.split("lost_count=")[1].split()[0].strip(",;"))
            except (ValueError, IndexError):
                pass
    gap_rows_cnt = len(sample_g_rows)
    gap_kinds_set = {str(gr["gap_kind"]) for gr in sample_g_rows}

    # Include compressed `archive_gap_chunks` so migrated archives never report zero gaps.
    if research_dir is not None and not gaps_day_high_volume:
        tbl_gc = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='archive_gap_chunks'"
        ).fetchone()
        if tbl_gc is not None:
            import research_archive as _ra
            gc_rows = conn.execute(
                """SELECT rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format
                     FROM archive_gap_chunks
                    WHERE session_date_et = ? AND dataset = ?
                      AND (min_window_start_utc IS NULL OR min_window_start_utc <= ?)
                      AND (max_window_end_utc IS NULL OR max_window_end_utc >= ?)""",
                (session_date_et, ds, win_end_utc, win_start_utc),
            ).fetchall()
            for gcr in gc_rows:
                gp = research_dir / str(gcr["rel_path"])
                if not gp.is_file():
                    continue
                try:
                    with _ra._open_chunk_text_read(gp, str(gcr["storage_format"])) as fh:
                        for raw_line in fh:
                            line = raw_line.strip()
                            if not line:
                                continue
                            g = json.loads(line)
                            if not isinstance(g, dict):
                                continue
                            if str(g.get("ticker") or "").upper() != tk.upper():
                                continue
                            gw_s = str(g.get("window_start_utc") or "")
                            gw_e = str(g.get("window_end_utc") or "")
                            if gw_s <= win_end_utc and (not gw_e or gw_e >= win_start_utc):
                                gap_rows_cnt += 1
                                gap_kinds_set.add(str(g.get("gap_kind") or ""))
                                lost_sum += _ra._extract_lost_count(str(g.get("notes") or ""), int(g.get("lost_count") or 0))
                except Exception:
                    continue

    gap_out = {
        "verification": "UNVERIFIED",
        "tail_window_status": "UNKNOWN_HIGH_VOLUME" if gaps_day_high_volume else "EXACT_WINDOW_COUNT",
        "gap_rows_count": None if gaps_day_high_volume else gap_rows_cnt,
        "day_gaps_exceed_10000": gaps_day_high_volume,
        "day_gap_rows_lower_bound": gap_probe_cnt if gaps_day_high_volume else gap_rows_cnt,
        "reported_lost_count": None if gaps_day_high_volume else lost_sum,
        "day_sample_lost_count": lost_sum if gaps_day_high_volume else None,
        "reported_lost_is_sample_only": gaps_day_high_volume,
        "gap_kinds": sorted(gap_kinds_set),
    }

    eqp_sh = " ".join(
        str(r["detail"])
        for r in conn.execute(
            "EXPLAIN QUERY PLAN SELECT state, record_count, min_event_at_utc, max_event_at_utc FROM shards WHERE dataset=? AND session_date_et=? AND ticker=?",
            (ds, session_date_et, tk),
        ).fetchall()
    )
    sh_probe_cnt = int(
        conn.execute(
            "SELECT COUNT(*) FROM (SELECT 1 FROM shards WHERE dataset=? AND session_date_et=? AND ticker=? LIMIT 2001)",
            (ds, session_date_et, tk),
        ).fetchone()[0]
        or 0
    )
    shards_high_volume = sh_probe_cnt > 2000
    comp_cnt = None
    incomp_cnt = None
    comp_rows_total = None
    if not shards_high_volume:
        sh_rows = conn.execute(
            "SELECT state, record_count, min_event_at_utc, max_event_at_utc FROM shards WHERE dataset=? AND session_date_et=? AND ticker=?",
            (ds, session_date_et, tk),
        ).fetchall()
        sh_in_win = [
            r for r in sh_rows
            if (r["max_event_at_utc"] is None or str(r["max_event_at_utc"]) >= win_start_utc)
            and (r["min_event_at_utc"] is None or str(r["min_event_at_utc"]) < win_end_utc)
        ]
        comp_rows = [r for r in sh_in_win if str(r["state"]) in ("COMPLETE", "RECOVERED_COMPLETE")]
        incomp_rows = [r for r in sh_in_win if str(r["state"]) not in ("COMPLETE", "RECOVERED_COMPLETE")]
        comp_cnt = len(comp_rows)
        incomp_cnt = len(incomp_rows)
        comp_rows_total = sum(int(r["record_count"] or 0) for r in comp_rows)

        tbls = {str(t[0]) for t in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "shard_tickers" in tbls:
            st_rows = conn.execute(
                """
                SELECT s.state, st.record_count, st.min_event_at_utc, st.max_event_at_utc
                  FROM shard_tickers st
                  JOIN shards s ON s.shard_id = st.shard_id
                 WHERE st.dataset=? AND st.session_date_et=? AND st.ticker=?
                   AND s.ticker != st.ticker
                """,
                (ds, session_date_et, tk),
            ).fetchall()
            st_in_win = [
                r for r in st_rows
                if (r["max_event_at_utc"] is None or str(r["max_event_at_utc"]) >= win_start_utc)
                and (r["min_event_at_utc"] is None or str(r["min_event_at_utc"]) < win_end_utc)
            ]
            st_comp = [r for r in st_in_win if str(r["state"]) in ("COMPLETE", "RECOVERED_COMPLETE")]
            st_incomp = [r for r in st_in_win if str(r["state"]) not in ("COMPLETE", "RECOVERED_COMPLETE")]
            comp_cnt += len(st_comp)
            incomp_cnt += len(st_incomp)
            comp_rows_total += sum(int(r["record_count"] or 0) for r in st_comp)

    eqp_rec = " ".join(
        str(r["detail"])
        for r in conn.execute(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM records WHERE dataset=? AND session_date_et=? AND ticker=? AND event_at_utc >= ? AND event_at_utc < ?",
            (ds, session_date_et, tk, win_start_utc, win_end_utc),
        ).fetchall()
    )
    query_plans[f"shards:{plan_key}"] = eqp_sh
    query_plans[f"records:{plan_key}"] = eqp_rec

    if shards_high_volume or (comp_rows_total or 0) > 50000:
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

    rec_out = {
        "verification": "UNVERIFIED",
        "completed_shards_in_tail_window": comp_cnt,
        "incomplete_shards_in_tail_window": incomp_cnt,
        "day_shards_exceed_2000": shards_high_volume,
        "completed_shard_records_total": comp_rows_total,
        "indexed_rows_in_tail_window": rec_cnt,
        "indexed_rows_source": rec_source,
        "note": "legacy archive lacks isolated domain queues / quote_mode / available_at evidence",
    }
    return gap_out, rec_out


def diagnose_legacy_archive(
    session_date_et: str,
    *,
    research_dir: Path | str = DEFAULT_RESEARCH_DIR,
    desk_db: Path | str = DEFAULT_DESK_DB,
    max_option_contracts: int = 12,
) -> dict[str, Any]:
    """Read-only T2-02 compliant indexed-prefix diagnostic of legacy `index.sqlite3` & `spx_ws_minutes`.

    Fixes SA1-05: discovers per-OCC `SPXW` contract tickers for `ws_option_quote` (instead of querying `ticker='SPX'`)
    and reports separate completed vs incomplete shards plus partial-coverage markers.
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

    spx_datasets = (
        ("pulse_index_tick", "SPX"),
        ("spx_heatmap_5m", "SPX"),
        ("pulse_gex_live", "SPX"),
        ("flow_ws_revision", "SPX"),
    )

    if idx_path.is_file():
        conn = sqlite3.connect(f"{idx_path.resolve().as_uri()}?mode=ro", uri=True, timeout=3.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 3000")
        try:
            for ds, tk in spx_datasets:
                g_out, r_out = _query_dataset_prefix(
                    conn,
                    session_date_et=session_date_et,
                    ds=ds,
                    tk=tk,
                    win_start_utc=win_start_utc,
                    win_end_utc=win_end_utc,
                    query_plans=query_plans,
                    plan_key=ds,
                    research_dir=Path(research_dir),
                )
                gaps_by_ds[ds] = g_out
                records_by_ds[ds] = r_out

            # SA1-05 & SB1-03: ws_option_quote stores individual OCC contract symbols as `ticker`.
            # Bound recursive skip-scan strictly to same-day `SPXW{YYMMDD}*` prefix so O(k log N) never scans other symbols!
            day_yymmdd = date.fromisoformat(session_date_et).strftime("%y%m%d")
            pfx_lo = f"SPXW{day_yymmdd}"
            pfx_hi = f"{pfx_lo}\uffff"
            cap = max(1, int(max_option_contracts))
            sh_tickers = [
                str(r[0])
                for r in conn.execute(
                    """
                    WITH RECURSIVE skip(tk, depth) AS (
                        SELECT (SELECT MIN(ticker) FROM shards WHERE dataset='ws_option_quote' AND session_date_et=? AND ticker >= ? AND ticker < ?), 1
                        UNION ALL
                        SELECT (SELECT MIN(ticker) FROM shards WHERE dataset='ws_option_quote' AND session_date_et=? AND ticker > skip.tk AND ticker >= ? AND ticker < ?), depth + 1
                        FROM skip WHERE skip.tk IS NOT NULL AND depth <= ?
                    )
                    SELECT tk FROM skip WHERE tk IS NOT NULL LIMIT ?
                    """,
                    (session_date_et, pfx_lo, pfx_hi, session_date_et, pfx_lo, pfx_hi, cap + 1, cap + 1),
                ).fetchall()
            ]
            gap_tickers = [
                str(r[0])
                for r in conn.execute(
                    """
                    WITH RECURSIVE skip(tk, depth) AS (
                        SELECT (SELECT MIN(ticker) FROM archive_gaps WHERE session_date_et=? AND dataset='ws_option_quote' AND ticker >= ? AND ticker < ?), 1
                        UNION ALL
                        SELECT (SELECT MIN(ticker) FROM archive_gaps WHERE session_date_et=? AND dataset='ws_option_quote' AND ticker > skip.tk AND ticker >= ? AND ticker < ?), depth + 1
                        FROM skip WHERE skip.tk IS NOT NULL AND depth <= ?
                    )
                    SELECT tk FROM skip WHERE tk IS NOT NULL LIMIT ?
                    """,
                    (session_date_et, pfx_lo, pfx_hi, session_date_et, pfx_lo, pfx_hi, cap + 1, cap + 1),
                ).fetchall()
            ]
            occ_tickers_set = set(sh_tickers) | set(gap_tickers)
            tbls = {str(t[0]) for t in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "shard_tickers" in tbls:
                st_tickers = [
                    str(r[0])
                    for r in conn.execute(
                        """
                        SELECT DISTINCT ticker FROM shard_tickers
                         WHERE dataset='ws_option_quote' AND session_date_et=? AND ticker >= ? AND ticker < ?
                         ORDER BY ticker ASC LIMIT ?
                        """,
                        (session_date_et, pfx_lo, pfx_hi, cap + 1),
                    ).fetchall()
                ]
                occ_tickers_set.update(st_tickers)
            if "archive_gap_chunks" in tbls:
                import research_archive as _ra
                for gcr in conn.execute(
                    """SELECT rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format
                         FROM archive_gap_chunks
                        WHERE session_date_et=? AND dataset='ws_option_quote'""",
                    (session_date_et,),
                ).fetchall():
                    gp = Path(research_dir) / str(gcr["rel_path"])
                    if not gp.is_file():
                        continue
                    try:
                        with _ra._open_chunk_text_read(gp, str(gcr["storage_format"])) as fh:
                            for raw_line in fh:
                                line = raw_line.strip()
                                if not line:
                                    continue
                                g = json.loads(line)
                                gtk = str(g.get("ticker") or "").upper()
                                if pfx_lo <= gtk < pfx_hi:
                                    occ_tickers_set.add(gtk)
                                    if len(occ_tickers_set) > cap + 1:
                                        break
                    except Exception:
                        continue
            occ_tickers = sorted(occ_tickers_set)
            partial_occ = len(occ_tickers) > cap
            occ_sample = occ_tickers[:cap]

            opt_gap_cnt = 0
            opt_lost_sum = 0
            opt_gap_unknown = False
            opt_gap_kinds: set[str] = set()
            opt_comp_sh = 0
            opt_incomp_sh = 0
            opt_comp_rows = 0
            opt_indexed_rows = 0
            opt_high_vol = False

            for idx_tk, occ_tk in enumerate(occ_sample):
                g_out, r_out = _query_dataset_prefix(
                    conn,
                    session_date_et=session_date_et,
                    ds="ws_option_quote",
                    tk=occ_tk,
                    win_start_utc=win_start_utc,
                    win_end_utc=win_end_utc,
                    query_plans=query_plans,
                    plan_key=f"ws_option_quote[{idx_tk}]" if idx_tk < 3 else "ws_option_quote",
                    research_dir=Path(research_dir),
                )
                if g_out["gap_rows_count"] is None or g_out["reported_lost_count"] is None:
                    opt_gap_unknown = True
                else:
                    opt_gap_cnt += int(g_out["gap_rows_count"])
                    opt_lost_sum += int(g_out["reported_lost_count"])
                opt_gap_kinds.update(g_out["gap_kinds"])
                opt_high_vol = opt_high_vol or bool(g_out["day_gaps_exceed_10000"]) or bool(r_out["day_shards_exceed_2000"])
                opt_comp_sh += int(r_out["completed_shards_in_tail_window"] or 0)
                opt_incomp_sh += int(r_out["incomplete_shards_in_tail_window"] or 0)
                opt_comp_rows += int(r_out["completed_shard_records_total"] or 0)
                if r_out["indexed_rows_in_tail_window"] is not None:
                    opt_indexed_rows += int(r_out["indexed_rows_in_tail_window"])

            gaps_by_ds["ws_option_quote"] = {
                "verification": "UNVERIFIED",
                "tail_window_status": "UNKNOWN_PARTIAL_OR_HIGH_VOLUME" if (partial_occ or opt_gap_unknown) else ("EXACT_WINDOW_COUNT" if occ_sample else "NONE_FOUND_IN_INDEX"),
                "coverage": "PARTIAL_CONTRACT_SAMPLE" if partial_occ else ("EXACT_SAME_DAY_SPXW_PREFIXES" if occ_sample else "NONE_FOUND_IN_INDEX"),
                "ticker_scope": f"{pfx_lo}*",
                "contracts_queried": len(occ_sample),
                "contracts_truncated_at": cap if partial_occ else None,
                "gap_rows_count": None if (partial_occ or opt_gap_unknown) else opt_gap_cnt,
                "reported_lost_count": None if (partial_occ or opt_gap_unknown) else opt_lost_sum,
                "gap_kinds": sorted(opt_gap_kinds),
            }
            records_by_ds["ws_option_quote"] = {
                "verification": "UNVERIFIED",
                "coverage": "PARTIAL_CONTRACT_SAMPLE" if partial_occ else ("EXACT_SAME_DAY_SPXW_PREFIXES" if occ_sample else "NONE_FOUND_IN_INDEX"),
                "ticker_scope": f"{pfx_lo}*",
                "contracts_queried": len(occ_sample),
                "completed_shards_in_tail_window": opt_comp_sh,
                "incomplete_shards_in_tail_window": opt_incomp_sh,
                "completed_shard_records_total": opt_comp_rows,
                "indexed_rows_in_tail_window": None if (partial_occ or opt_high_vol) else (opt_indexed_rows if occ_sample else 0),
                "indexed_rows_is_partial": bool(partial_occ or opt_high_vol),
                "indexed_rows_source": "per_occ_covering_index_idx_records_filter" if occ_sample else "none",
                "note": "legacy ws_option_quote scoped strictly to SPXW{YYMMDD}* same-day prefixes",
            }
        finally:
            conn.close()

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
    parser = argparse.ArgumentParser(description="SPX Tail Observer offline replay, multi-day evaluation, archive diagnostics & Discord test (0 REST / 0 WS)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--replay", metavar="YYYY-MM-DD", help="Deterministically replay isolated observer DB for YYYY-MM-DD")
    group.add_argument("--preview", metavar="YYYY-MM-DD", help="Generate 3 local preview cards & Stage-A/B/C report for YYYY-MM-DD")
    group.add_argument("--diagnose-archive", metavar="YYYY-MM-DD", help="Read-only indexed-prefix diagnostic of legacy archive for YYYY-MM-DD")
    group.add_argument("--evaluate", nargs="+", metavar="YYYY-MM-DD", help="Offline Stage-B3 paired increment & coverage report across dates")
    group.add_argument("--test-discord", action="store_true", help="Preview (or with --send, deliver) one no-trade test card to `tail` channel")
    parser.add_argument("--send", action="store_true", help="Explicitly deliver `--test-discord` payload to Discord `tail` webhook")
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

    if args.evaluate:
        ev = evaluate_sessions(args.evaluate, db_path=args.db)
        if args.json:
            print(json.dumps({k: v for k, v in ev.items() if k != "report_md"}, indent=2, ensure_ascii=False))
        else:
            print(ev["report_md"])
        return 0

    if args.test_discord:
        from discord_notifier import build_payload, deliver_strict
        today_et = datetime.now(ET).date().isoformat()
        ev = {
            "event_type": "tail_card",
            "title_prefix": "SPX 尾盘观察",
            "session_date_et": today_et,
            "signal_id": f"tail-test-{today_et}-{uuid.uuid4().hex[:6]}",
            "strategy_version": VERSION,
            "embed_username": "SPX 尾盘观察 Bot",
            "embed_title": "🧪 SPX 尾盘 Bot 连接测试（无交易）",
            "embed_description": "Stage A+B+C 独立尾盘通道测试消息，确认路由至 `DISCORD_TAIL_WEBHOOK_URL`（仅研究观察）。",
            "embed_fields": [
                {"name": "通道隔离", "value": "strict no-fallback (`tail`)", "inline": True},
                {"name": "默认开关", "value": "--tail-observe / --tail-discord 默认关闭", "inline": True},
            ],
            "embed_footer": f"{VERSION} · 连接测试 · 无自动交易",
        }
        if not args.send:
            print(json.dumps(build_payload(ev), indent=2, ensure_ascii=False))
            return 0
        out = deliver_strict(ev, channel="tail")
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0 if out.get("status") in ("sent", "already_sent") else 1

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
