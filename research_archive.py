"""Passive research data archive, atomic shard store, and read-only local inventory.

Phase A foundation:
- Stores raw market/engine observations into partitioned gzipped JSONL shards under
  `state/research/shards/` indexed by `state/research/index.sqlite3`.
- Guarantees append-only immutability via content-hash idempotency and versioned
  `REVISION` appends (`(record_key, version)` unique).
- Recovers orphan `.tmp` files / incomplete shard metadata via `recover_orphans()`.
- Exposes non-blocking bounded-queue `AsyncArchiveTap` for live engine hooks.
- Inventories and imports existing local SQLite databases strictly read-only
  (`?mode=ro`), without modifying live ledgers or source files.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import date, datetime, time as dtime, timedelta, timezone
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import shutil
import sqlite3
import sys
import threading
import time
from typing import Any, Iterable, Iterator
import uuid
from zoneinfo import ZoneInfo

import market_calendar as mcal

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
DEFAULT_RESEARCH_DIR = Path("state/research")

SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")


class ResearchArchiveError(RuntimeError):
    """Raised on explicit research archive integrity or configuration violations."""


def _utc_now(now: datetime | None = None) -> datetime:
    ref = now or datetime.now(UTC)
    if ref.tzinfo is None:
        return ref.replace(tzinfo=UTC)
    return ref.astimezone(UTC)


def _iso_utc(dt: datetime | None = None) -> str:
    return _utc_now(dt).isoformat()


def _parse_iso_dt(raw: Any) -> datetime | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _content_hash(payload: Any) -> str:
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _sanitize_segment(raw: str, default: str = "UNKNOWN") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.\-]+", "_", str(raw or "").strip())
    return cleaned or default


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


class ResearchArchive:
    """Partitioned gzipped JSONL shard store backed by SQLite index."""

    def __init__(self, root_dir: Path | str = DEFAULT_RESEARCH_DIR, *, read_only: bool = False) -> None:
        self.root_dir = Path(root_dir)
        self.shards_dir = self.root_dir / "shards"
        self.quarantine_dir = self.root_dir / "quarantine"
        self.locks_dir = self.root_dir / "locks"
        self.index_path = self.root_dir / "index.sqlite3"
        if read_only:
            self._lock = threading.RLock()
            self.conn = sqlite3.connect(self.index_path.resolve().as_uri() + "?mode=ro", uri=True)
            self.conn.row_factory = sqlite3.Row
            return
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.shards_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        self.locks_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.index_path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA busy_timeout=15000")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            cur_mode = str(self.conn.execute("PRAGMA journal_mode").fetchone()[0] or "").lower()
            if cur_mode != "wal":
                self.conn.execute("PRAGMA journal_mode=WAL")
            existing_tables = {
                str(r[0])
                for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            required_tables = {
                "shards",
                "records",
                "daily_manifests",
                "decision_audit",
                "stream_health",
                "archive_gaps",
            }
            if required_tables.issubset(existing_tables):
                shard_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
                if {"owner_pid", "lease_expires_at_utc", "lock_rel_path"}.issubset(shard_cols):
                    return
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS shards (
                    shard_id TEXT PRIMARY KEY,
                    dataset TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    rel_path TEXT NOT NULL,
                    state TEXT NOT NULL,
                    record_count INTEGER NOT NULL DEFAULT 0,
                    min_event_at_utc TEXT,
                    max_event_at_utc TEXT,
                    sha256 TEXT,
                    byte_size INTEGER NOT NULL DEFAULT 0,
                    created_at_utc TEXT NOT NULL,
                    finalized_at_utc TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_shards_lookup
                    ON shards (dataset, session_date_et, ticker, state);

                CREATE TABLE IF NOT EXISTS records (
                    record_uid TEXT PRIMARY KEY,
                    record_key TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    revision_type TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    event_at_utc TEXT NOT NULL,
                    received_at_utc TEXT NOT NULL,
                    shard_id TEXT NOT NULL,
                    line_index INTEGER NOT NULL,
                    metadata_json TEXT NOT NULL,
                    UNIQUE (record_key, version)
                );
                CREATE INDEX IF NOT EXISTS idx_records_filter
                    ON records (dataset, session_date_et, ticker, event_at_utc);
                CREATE INDEX IF NOT EXISTS idx_records_key_hash
                    ON records (record_key, content_hash);

                CREATE TABLE IF NOT EXISTS daily_manifests (
                    session_date_et TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    status TEXT NOT NULL,
                    expected_count INTEGER NOT NULL DEFAULT 0,
                    observed_count INTEGER NOT NULL DEFAULT 0,
                    missing_windows_json TEXT NOT NULL,
                    flags_json TEXT NOT NULL,
                    notes TEXT NOT NULL DEFAULT '',
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (session_date_et, dataset, ticker)
                );

                CREATE TABLE IF NOT EXISTS decision_audit (
                    audit_id TEXT PRIMARY KEY,
                    engine TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    decided_at_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_decision_audit_lookup
                    ON decision_audit (engine, session_date_et, decided_at_utc);

                CREATE TABLE IF NOT EXISTS stream_health (
                    health_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    recorded_at_utc TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    stream_kind TEXT NOT NULL,
                    status TEXT NOT NULL,
                    active_ticker TEXT NOT NULL,
                    subscribed_contracts_json TEXT NOT NULL,
                    error_text TEXT NOT NULL DEFAULT '',
                    metadata_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_stream_health_lookup
                    ON stream_health (session_date_et, stream_kind, recorded_at_utc);

                CREATE TABLE IF NOT EXISTS archive_gaps (
                    gap_id TEXT PRIMARY KEY,
                    session_date_et TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    gap_kind TEXT NOT NULL,
                    window_start_utc TEXT NOT NULL,
                    window_end_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    notes TEXT NOT NULL DEFAULT '',
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_archive_gaps_lookup
                    ON archive_gaps (session_date_et, dataset, ticker, status);
                """
            )
            shard_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
            if "owner_pid" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN owner_pid INTEGER")
            if "lease_expires_at_utc" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN lease_expires_at_utc TEXT")
            if "lock_rel_path" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN lock_rel_path TEXT")

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _shard_lock_path(self, shard_id: str) -> Path:
        return self.locks_dir / f"{_sanitize_segment(shard_id)}.lock"

    @contextmanager
    def _hold_shard_lock(self, shard_id: str) -> Iterator[Path]:
        lock_path = self._shard_lock_path(shard_id)
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            yield lock_path
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()
                try:
                    lock_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _is_shard_locked_by_other(self, shard_id: str, lease_expires_at_utc: str | None = None, *, now: datetime | None = None) -> bool:
        lock_path = self._shard_lock_path(shard_id)
        try:
            fd = os.open(str(lock_path), os.O_RDWR)
        except FileNotFoundError:
            fd = -1
        if fd >= 0:
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                finally:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
            finally:
                os.close(fd)
        if lease_expires_at_utc:
            exp_dt = _parse_iso_dt(lease_expires_at_utc)
            if exp_dt is not None and exp_dt > _utc_now(now):
                return True
        return False

    def recover_orphans(self, *, lease_grace_seconds: int = 300, now: datetime | None = None) -> dict[str, Any]:
        """Reconcile leftover `.tmp` shards and unfinished `WRITING` index entries safely across processes."""
        now_dt = _utc_now(now)
        ts = now_dt.isoformat()
        quarantined_tmp: list[str] = []
        recovered_complete: list[str] = []
        aborted_shards: list[str] = []
        skipped_active_locks: list[str] = []

        with self._lock:
            writing_by_id = {
                str(r["shard_id"]): dict(r)
                for r in self.conn.execute("SELECT * FROM shards WHERE state = 'WRITING'").fetchall()
            }

            for tmp_path in sorted(self.shards_dir.rglob("*.tmp")):
                name = tmp_path.name
                shard_id = name[:-len(".jsonl.gz.tmp")] if name.endswith(".jsonl.gz.tmp") else tmp_path.stem
                w_row = writing_by_id.get(shard_id)
                lease_exp = str(w_row["lease_expires_at_utc"]) if (w_row and w_row.get("lease_expires_at_utc")) else None
                if self._is_shard_locked_by_other(shard_id, lease_exp, now=now_dt):
                    skipped_active_locks.append(shard_id)
                    continue
                rel = str(tmp_path.relative_to(self.root_dir))
                dest = self.quarantine_dir / f"{int(time.time() * 1000)}_{tmp_path.name}"
                shutil.move(str(tmp_path), str(dest))
                quarantined_tmp.append(rel)

            for shard_id, row in writing_by_id.items():
                lease_exp = str(row["lease_expires_at_utc"]) if row.get("lease_expires_at_utc") else None
                if self._is_shard_locked_by_other(shard_id, lease_exp, now=now_dt):
                    if shard_id not in skipped_active_locks:
                        skipped_active_locks.append(shard_id)
                    continue
                target = self.root_dir / str(row["rel_path"])
                indexed_cnt = int(
                    self.conn.execute(
                        "SELECT COUNT(*) FROM records WHERE shard_id = ?",
                        (shard_id,),
                    ).fetchone()[0]
                )
                valid_file = False
                file_lines = 0
                if target.is_file():
                    try:
                        with gzip.open(target, "rt", encoding="utf-8") as fh:
                            for raw_line in fh:
                                line = raw_line.strip()
                                if line:
                                    json.loads(line)
                                    file_lines += 1
                        valid_file = file_lines > 0 and file_lines == indexed_cnt
                    except (OSError, EOFError, ValueError, gzip.BadGzipFile):
                        valid_file = False

                with self.conn:
                    if valid_file:
                        self.conn.execute(
                            """
                            UPDATE shards
                               SET state = 'COMPLETE',
                                   record_count = ?,
                                   sha256 = ?,
                                   byte_size = ?,
                                   finalized_at_utc = ?
                             WHERE shard_id = ?
                            """,
                            (file_lines, _file_sha256(target), target.stat().st_size, ts, shard_id),
                        )
                        recovered_complete.append(shard_id)
                    else:
                        self.conn.execute(
                            "UPDATE shards SET state = 'ABORTED', finalized_at_utc = ? WHERE shard_id = ?",
                            (ts, shard_id),
                        )
                        aborted_shards.append(shard_id)
                        if indexed_cnt > 0:
                            self.conn.execute("DELETE FROM records WHERE shard_id = ?", (shard_id,))

        return {
            "quarantined_tmp": quarantined_tmp,
            "recovered_complete": recovered_complete,
            "aborted_shards": aborted_shards,
            "skipped_active_locks": skipped_active_locks,
            "lease_grace_seconds": lease_grace_seconds,
            "checked_at_utc": ts,
        }

    def append_records(
        self,
        items: Iterable[dict[str, Any]],
        *,
        now: datetime | None = None,
    ) -> dict[str, int]:
        """Atomically persist a batch of normalized research records into partitioned shards.

        Each item dict requires:
        - `record_key`: stable unique identity across versions
        - `dataset`: dataset name (e.g. `spx_heatmap_5m`, `spx_bars_5m_local_cache`)
        - `session_date_et`: `YYYY-MM-DD`
        - `ticker`: underlying or contract symbol
        - `event_at_utc`: ISO timestamp of underlying event
        - `payload`: JSON-serializable object
        Optional:
        - `received_at_utc`: ISO ingestion timestamp
        - `metadata`: extra JSON-serializable dict
        """
        stats = {"written_initial": 0, "written_revision": 0, "duplicates_skipped": 0, "shards_created": 0}
        now_dt = _utc_now(now)
        now_iso = now_dt.isoformat()

        grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        with self._lock:
            latest_cache: dict[str, tuple[int, str]] = {}
            for raw in items:
                record_key = str(raw["record_key"]).strip()
                if not record_key:
                    raise ResearchArchiveError("record_key must be non-empty")
                dataset = _sanitize_segment(str(raw["dataset"]))
                session_date_et = _sanitize_segment(str(raw["session_date_et"]))
                ticker = _sanitize_segment(str(raw.get("ticker") or "UNKNOWN").upper())
                payload = raw["payload"]
                c_hash = _content_hash(payload)

                if record_key in latest_cache:
                    prev_ver, prev_hash = latest_cache[record_key]
                else:
                    row = self.conn.execute(
                        """
                        SELECT version, content_hash
                          FROM records
                         WHERE record_key = ?
                         ORDER BY version DESC
                         LIMIT 1
                        """,
                        (record_key,),
                    ).fetchone()
                    prev_ver = int(row["version"]) if row is not None else 0
                    prev_hash = str(row["content_hash"]) if row is not None else ""

                if prev_ver > 0 and prev_hash == c_hash:
                    stats["duplicates_skipped"] += 1
                    latest_cache[record_key] = (prev_ver, prev_hash)
                    continue

                version = prev_ver + 1
                revision_type = "INITIAL" if version == 1 else "REVISION"
                latest_cache[record_key] = (version, c_hash)

                event_dt = _parse_iso_dt(raw.get("event_at_utc")) or now_dt
                recv_dt = _parse_iso_dt(raw.get("received_at_utc")) or now_dt
                metadata = dict(raw.get("metadata") or {})
                record_uid = f"{uuid.uuid4().hex}"
                envelope = {
                    "record_uid": record_uid,
                    "record_key": record_key,
                    "version": version,
                    "revision_type": revision_type,
                    "content_hash": c_hash,
                    "dataset": dataset,
                    "session_date_et": session_date_et,
                    "ticker": ticker,
                    "event_at_utc": event_dt.isoformat(),
                    "received_at_utc": recv_dt.isoformat(),
                    "metadata": metadata,
                    "payload": payload,
                }
                grouped.setdefault((dataset, session_date_et, ticker), []).append(envelope)

            for (dataset, session_date_et, ticker), envs in grouped.items():
                shard_id = f"{dataset}_{session_date_et}_{ticker}_{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
                rel_dir = Path("shards") / dataset / session_date_et / ticker
                abs_dir = self.root_dir / rel_dir
                abs_dir.mkdir(parents=True, exist_ok=True)
                rel_path = rel_dir / f"{shard_id}.jsonl.gz"
                final_path = self.root_dir / rel_path
                tmp_path = abs_dir / f"{shard_id}.jsonl.gz.tmp"

                min_ev = min(e["event_at_utc"] for e in envs)
                max_ev = max(e["event_at_utc"] for e in envs)
                lease_exp = (now_dt + timedelta(minutes=5)).isoformat()
                lock_rel = str(Path("locks") / f"{_sanitize_segment(shard_id)}.lock")

                with self._hold_shard_lock(shard_id):
                    with self.conn:
                        self.conn.execute(
                            """
                            INSERT INTO shards (
                                shard_id, dataset, session_date_et, ticker, rel_path,
                                state, record_count, min_event_at_utc, max_event_at_utc,
                                sha256, byte_size, created_at_utc, finalized_at_utc,
                                owner_pid, lease_expires_at_utc, lock_rel_path
                            ) VALUES (?, ?, ?, ?, ?, 'WRITING', 0, ?, ?, NULL, 0, ?, NULL, ?, ?, ?)
                            """,
                            (
                                shard_id, dataset, session_date_et, ticker, str(rel_path),
                                min_ev, max_ev, now_iso, os.getpid(), lease_exp, lock_rel,
                            ),
                        )

                    with gzip.open(tmp_path, "wt", encoding="utf-8") as gz:
                        for env in envs:
                            gz.write(_canonical_json(env))
                            gz.write("\n")
                    with tmp_path.open("rb") as fh:
                        os.fsync(fh.fileno())
                    os.replace(str(tmp_path), str(final_path))
                    _fsync_dir(abs_dir)

                    sha = _file_sha256(final_path)
                    bsize = final_path.stat().st_size

                    with self.conn:
                        self.conn.executemany(
                            """
                            INSERT INTO records (
                                record_uid, record_key, version, revision_type, content_hash,
                                dataset, session_date_et, ticker, event_at_utc, received_at_utc,
                                shard_id, line_index, metadata_json
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            [
                                (
                                    env["record_uid"],
                                    env["record_key"],
                                    env["version"],
                                    env["revision_type"],
                                    env["content_hash"],
                                    env["dataset"],
                                    env["session_date_et"],
                                    env["ticker"],
                                    env["event_at_utc"],
                                    env["received_at_utc"],
                                    shard_id,
                                    idx,
                                    _canonical_json(env["metadata"]),
                                )
                                for idx, env in enumerate(envs)
                            ],
                        )
                        self.conn.execute(
                            """
                            UPDATE shards
                               SET state = 'COMPLETE',
                                   record_count = ?,
                                   sha256 = ?,
                                   byte_size = ?,
                                   lease_expires_at_utc = NULL,
                                   finalized_at_utc = ?
                             WHERE shard_id = ?
                            """,
                            (len(envs), sha, bsize, _iso_utc(now), shard_id),
                        )
                stats["shards_created"] += 1
                for env in envs:
                    if env["revision_type"] == "INITIAL":
                        stats["written_initial"] += 1
                    else:
                        stats["written_revision"] += 1

        return stats

    def append_record(self, item: dict[str, Any], *, now: datetime | None = None) -> dict[str, int]:
        return self.append_records([item], now=now)

    def read_latest_records(
        self,
        *,
        dataset: str,
        session_date_et: str | None = None,
        ticker: str | None = None,
        latest_only: bool = True,
    ) -> list[dict[str, Any]]:
        """Read archived envelopes ordered chronologically."""
        clauses = ["r.dataset = ?", "s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')"]
        params: list[Any] = [dataset]
        if session_date_et is not None:
            clauses.append("r.session_date_et = ?")
            params.append(session_date_et)
        if ticker is not None:
            clauses.append("r.ticker = ?")
            params.append(ticker.upper())
        where_sql = " AND ".join(clauses)
        if latest_only:
            sql = f"""
                SELECT r.record_key, r.version, s.rel_path, r.line_index
                  FROM records r
                  JOIN shards s ON s.shard_id = r.shard_id
                  JOIN (
                      SELECT record_key, MAX(version) AS max_ver
                        FROM records
                       WHERE dataset = ?
                       GROUP BY record_key
                  ) m ON m.record_key = r.record_key AND m.max_ver = r.version
                 WHERE {where_sql}
                 ORDER BY r.event_at_utc ASC, r.record_key ASC
            """
            rows = self.conn.execute(sql, [dataset, *params]).fetchall()
        else:
            sql = f"""
                SELECT r.record_key, r.version, s.rel_path, r.line_index
                  FROM records r
                  JOIN shards s ON s.shard_id = r.shard_id
                 WHERE {where_sql}
                 ORDER BY r.event_at_utc ASC, r.version ASC
            """
            rows = self.conn.execute(sql, params).fetchall()

        shard_cache: dict[str, list[dict[str, Any]]] = {}
        out: list[dict[str, Any]] = []
        for row in rows:
            rel = str(row["rel_path"])
            if rel not in shard_cache:
                path = self.root_dir / rel
                loaded: list[dict[str, Any]] = []
                with gzip.open(path, "rt", encoding="utf-8") as fh:
                    for raw_line in fh:
                        line = raw_line.strip()
                        if line:
                            loaded.append(json.loads(line))
                shard_cache[rel] = loaded
            lines = shard_cache[rel]
            idx = int(row["line_index"])
            if 0 <= idx < len(lines):
                out.append(lines[idx])
        return out

    def record_decision_audit(
        self,
        *,
        audit_id: str,
        engine: str,
        session_date_et: str,
        ticker: str,
        decided_at_utc: str,
        status: str,
        payload: dict[str, Any],
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT OR REPLACE INTO decision_audit (
                    audit_id, engine, session_date_et, ticker, decided_at_utc, status, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_id,
                    engine,
                    session_date_et,
                    ticker.upper(),
                    decided_at_utc,
                    status,
                    _canonical_json(payload),
                ),
            )

    def record_stream_health(
        self,
        *,
        recorded_at_utc: str,
        session_date_et: str,
        stream_kind: str,
        status: str,
        active_ticker: str,
        subscribed_contracts: list[str] | None = None,
        error_text: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO stream_health (
                    recorded_at_utc, session_date_et, stream_kind, status,
                    active_ticker, subscribed_contracts_json, error_text, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    recorded_at_utc,
                    session_date_et,
                    stream_kind,
                    status,
                    active_ticker.upper(),
                    _canonical_json(list(subscribed_contracts or [])),
                    str(error_text or "")[:500],
                    _canonical_json(dict(metadata or {})),
                ),
            )

    def upsert_daily_manifest(
        self,
        *,
        session_date_et: str,
        dataset: str,
        ticker: str,
        status: str,
        expected_count: int,
        observed_count: int,
        missing_windows: list[str] | None = None,
        flags: list[str] | None = None,
        notes: str = "",
        now: datetime | None = None,
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT OR REPLACE INTO daily_manifests (
                    session_date_et, dataset, ticker, status,
                    expected_count, observed_count, missing_windows_json,
                    flags_json, notes, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    session_date_et,
                    dataset,
                    ticker.upper(),
                    status,
                    int(expected_count),
                    int(observed_count),
                    _canonical_json(list(missing_windows or [])),
                    _canonical_json(list(flags or [])),
                    notes,
                    _iso_utc(now),
                ),
            )

    def record_gap(
        self,
        *,
        gap_id: str,
        session_date_et: str,
        dataset: str,
        ticker: str,
        gap_kind: str,
        window_start_utc: str,
        window_end_utc: str,
        status: str = "OPEN",
        notes: str = "",
        now: datetime | None = None,
    ) -> None:
        ts = _iso_utc(now)
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO archive_gaps (
                    gap_id, session_date_et, dataset, ticker, gap_kind,
                    window_start_utc, window_end_utc, status, notes,
                    created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(gap_id) DO UPDATE SET
                    status = excluded.status,
                    notes = excluded.notes,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    gap_id,
                    session_date_et,
                    dataset,
                    ticker.upper(),
                    gap_kind,
                    window_start_utc,
                    window_end_utc,
                    status,
                    notes,
                    ts,
                    ts,
                ),
            )


class AsyncArchiveTap:
    """Bounded non-blocking queue writer that taps live engine artifacts passively."""

    def __init__(
        self,
        archive: ResearchArchive,
        *,
        max_queue_size: int = 2048,
        flush_batch_size: int = 64,
        poll_interval_seconds: float = 0.2,
    ) -> None:
        self.archive = archive
        self._queue: queue.Queue[tuple[str, dict[str, Any]] | None] = queue.Queue(maxsize=max(16, int(max_queue_size)))
        self._flush_batch_size = max(1, int(flush_batch_size))
        self._poll_interval_seconds = max(0.01, float(poll_interval_seconds))
        self._stop_event = threading.Event()
        self._idle_cond = threading.Condition()
        self._in_flight = 0
        self._drop_lock = threading.Lock()
        self._drop_agg: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        self.dropped_full_count = 0
        self.error_count = 0
        self.last_error: str | None = None
        self.written_count = 0
        self._worker = threading.Thread(target=self._run, name="research-archive-tap", daemon=True)
        self._worker.start()

    def _enqueue(self, kind: str, data: dict[str, Any]) -> bool:
        if self._stop_event.is_set():
            return False
        try:
            with self._idle_cond:
                self._queue.put_nowait((kind, data))
                self._in_flight += 1
            return True
        except queue.Full:
            self.dropped_full_count += 1
            self._note_loss(kind, data, "QUEUE_DROP")
            return False
        except Exception as exc:
            self.error_count += 1
            self.last_error = str(exc)[:200]
            return False

    def _note_loss(self, kind, data, reason, *, end=None, count=1):
        key = (str(data.get("dataset") or kind), str(data.get("session_date_et") or "UNKNOWN"),
               str(data.get("ticker") or "UNKNOWN").upper(), reason)
        stamp = str(data.get("event_at_utc") or data.get("decided_at_utc") or data.get("recorded_at_utc") or _iso_utc())
        with self._drop_lock:
            bucket = self._drop_agg.setdefault(key, {"count": 0, "start_utc": stamp, "end_utc": stamp})
            bucket["count"] += count
            bucket["start_utc"] = min(stamp, bucket["start_utc"])
            bucket["end_utc"] = max(end or stamp, bucket["end_utc"])

    def _write_failure(self, exc):
        self.error_count += 1
        self.last_error = type(exc).__name__
        if self.error_count == 1 or self.error_count % 100 == 0:
            print(f"Research archive degraded ({self.last_error}), errors={self.error_count}", file=sys.stderr)

    def _drain_drop_gaps(self) -> None:
        with self._drop_lock:
            if not self._drop_agg:
                return
            items = list(self._drop_agg.items())
            self._drop_agg.clear()
        for (ds, sd, tk, reason), info in items:
            try:
                self.archive.record_gap(
                    gap_id=f"{reason.lower()}:{ds}:{sd}:{tk}:{info['start_utc']}",
                    session_date_et=sd,
                    dataset=ds,
                    ticker=tk,
                    gap_kind=reason,
                    window_start_utc=info["start_utc"],
                    window_end_utc=info["end_utc"],
                    status="OPEN",
                    notes=f"lost_count={info['count']}",
                )
            except Exception as exc:
                self._write_failure(exc)
                self._note_loss(ds, {"session_date_et": sd, "ticker": tk, "event_at_utc": info["start_utc"]},
                                reason, end=info["end_utc"], count=info["count"])

    def tap_record(
        self,
        *,
        record_key: str,
        dataset: str,
        session_date_et: str,
        ticker: str,
        event_at_utc: str,
        payload: Any,
        received_at_utc: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        return self._enqueue(
            "record",
            {
                "record_key": record_key,
                "dataset": dataset,
                "session_date_et": session_date_et,
                "ticker": ticker,
                "event_at_utc": event_at_utc,
                "received_at_utc": received_at_utc or _iso_utc(),
                "payload": payload,
                "metadata": metadata or {},
            },
        )

    def tap_decision(
        self,
        *,
        audit_id: str,
        engine: str,
        session_date_et: str,
        ticker: str,
        decided_at_utc: str,
        status: str,
        payload: dict[str, Any],
    ) -> bool:
        return self._enqueue(
            "decision",
            {
                "audit_id": audit_id,
                "engine": engine,
                "session_date_et": session_date_et,
                "ticker": ticker,
                "decided_at_utc": decided_at_utc,
                "status": status,
                "payload": payload,
            },
        )

    def tap_stream_health(
        self,
        *,
        recorded_at_utc: str,
        session_date_et: str,
        stream_kind: str,
        status: str,
        active_ticker: str,
        subscribed_contracts: list[str] | None = None,
        error_text: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        return self._enqueue(
            "stream_health",
            {
                "recorded_at_utc": recorded_at_utc,
                "session_date_et": session_date_et,
                "stream_kind": stream_kind,
                "status": status,
                "active_ticker": active_ticker,
                "subscribed_contracts": list(subscribed_contracts or []),
                "error_text": error_text,
                "metadata": metadata or {},
            },
        )

    def flush(self, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._idle_cond:
            while self._in_flight > 0:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    self._drain_drop_gaps()
                    return False
                self._idle_cond.wait(timeout=min(0.05, rem))
        self._drain_drop_gaps()
        return True

    def close(self, timeout: float = 5.0) -> None:
        self.flush(timeout=timeout)
        self._stop_event.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass
        self._worker.join(timeout=timeout)
        self._drain_drop_gaps()

    def _run(self) -> None:
        while True:
            try:
                first = self._queue.get(timeout=self._poll_interval_seconds)
            except queue.Empty:
                self._drain_drop_gaps()
                if self._stop_event.is_set():
                    break
                continue
            if first is None:
                with self._idle_cond:
                    self._idle_cond.notify_all()
                break

            batch_records: list[dict[str, Any]] = []
            other_events: list[tuple[str, dict[str, Any]]] = []

            def _collect(item: tuple[str, dict[str, Any]]) -> None:
                kind, payload = item
                if kind == "record":
                    batch_records.append(payload)
                else:
                    other_events.append((kind, payload))

            _collect(first)
            stop_seen = False
            while len(batch_records) + len(other_events) < self._flush_batch_size:
                try:
                    nxt = self._queue.get_nowait()
                except queue.Empty:
                    break
                if nxt is None:
                    stop_seen = True
                    break
                _collect(nxt)

            try:
                if batch_records:
                    try:
                        res = self.archive.append_records(batch_records)
                        self.written_count += res["written_initial"] + res["written_revision"]
                    except Exception as exc:
                        self._write_failure(exc)
                        for data in batch_records:
                            self._note_loss("record", data, "WRITE_FAILED")
                for kind, data in other_events:
                    try:
                        if kind == "decision":
                            self.archive.record_decision_audit(**data)
                        elif kind == "stream_health":
                            self.archive.record_stream_health(**data)
                    except Exception as exc:
                        self._write_failure(exc)
                        self._note_loss(kind, data, "WRITE_FAILED")
                self._drain_drop_gaps()
            finally:
                with self._idle_cond:
                    self._in_flight -= len(batch_records) + len(other_events)
                    self._idle_cond.notify_all()

            if stop_seen:
                break


LOW_FREQ_FIELD_GROUPS = frozenset({"daily_oi", "iv_rank", "iv_percentile", "prior_day_rv", "term_structure_eod"})
LIVE_INTRADAY_FIELD_GROUPS = frozenset({"live_iv", "live_skew", "live_liquidity", "nbbo_quote"})


def classify_volatility_field(field_name: str) -> str:
    """Distinguish daily/premarket/postmarket low-frequency inputs from live intraday signals."""
    key = str(field_name or "").strip().lower()
    if key in LOW_FREQ_FIELD_GROUPS or key in ("oi", "open_interest", "ivr", "iv_stats_daily"):
        return "LOW_FREQ_DAILY"
    if key in LIVE_INTRADAY_FIELD_GROUPS or key.startswith("live_"):
        return "LIVE_INTRADAY"
    return "LIVE_INTRADAY"


class LowFreqMetadataCache:
    """Causal store separating PREMARKET/POSTMARKET low-frequency daily fields from intraday feeds."""

    def __init__(self, db_path: Path | str = DEFAULT_RESEARCH_DIR / "low_freq_cache.sqlite3") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA busy_timeout=15000")
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS low_freq_metadata (
                    ticker TEXT NOT NULL,
                    field_group TEXT NOT NULL,
                    effective_date_et TEXT NOT NULL,
                    release_phase TEXT NOT NULL,
                    revision INTEGER NOT NULL DEFAULT 1,
                    first_visible_at_utc TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    recorded_at_utc TEXT NOT NULL,
                    PRIMARY KEY (ticker, field_group, effective_date_et, release_phase, revision)
                );
                CREATE INDEX IF NOT EXISTS idx_low_freq_lookup
                    ON low_freq_metadata (ticker, field_group, first_visible_at_utc, effective_date_et);
                """
            )

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def put_entry(
        self,
        *,
        ticker: str,
        field_group: str,
        effective_date_et: str,
        release_phase: str,
        first_visible_at_utc: str | datetime,
        payload: Any,
        revision: int = 1,
        now: datetime | None = None,
    ) -> None:
        phase = str(release_phase or "").strip().upper()
        if phase not in ("PREMARKET", "POSTMARKET"):
            raise ValueError(f"release_phase must be PREMARKET or POSTMARKET, got {release_phase!r}")
        vis_dt = _parse_iso_dt(
            first_visible_at_utc.isoformat() if isinstance(first_visible_at_utc, datetime) else first_visible_at_utc
        )
        if vis_dt is None:
            raise ValueError("first_visible_at_utc must be a valid timestamp")
        eff_d = date.fromisoformat(effective_date_et)
        ch, cm = mcal.nyse_close_hm(eff_d)
        close_dt_utc = datetime.combine(eff_d, dtime(ch, cm), tzinfo=ET).astimezone(UTC)
        if phase == "POSTMARKET" and vis_dt < close_dt_utc:
            raise ValueError(
                f"POSTMARKET low-freq entry cannot have first_visible_at_utc={vis_dt.isoformat()} before market close {close_dt_utc.isoformat()}"
            )
        tk = ticker.strip().upper()
        fg = field_group.strip().lower()
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT OR REPLACE INTO low_freq_metadata (
                    ticker, field_group, effective_date_et, release_phase, revision,
                    first_visible_at_utc, payload_json, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tk,
                    fg,
                    effective_date_et,
                    phase,
                    int(revision),
                    vis_dt.isoformat(),
                    _canonical_json(payload),
                    _iso_utc(now),
                ),
            )

    def get_visible(
        self,
        *,
        ticker: str,
        field_group: str,
        as_of_utc: str | datetime,
        session_date_et: str | None = None,
    ) -> dict[str, Any] | None:
        """Return latest causally visible entry; never backfills POSTMARKET into intraday."""
        as_of_dt = _parse_iso_dt(as_of_utc.isoformat() if isinstance(as_of_utc, datetime) else as_of_utc)
        if as_of_dt is None:
            raise ValueError("as_of_utc must be valid timestamp")
        as_of_et = as_of_dt.astimezone(ET)
        cur_sd = session_date_et or as_of_et.date().isoformat()
        eff_d = date.fromisoformat(cur_sd)
        ch, cm = mcal.nyse_close_hm(eff_d)
        is_intraday = as_of_et < datetime.combine(eff_d, dtime(ch, cm), tzinfo=ET)
        tk = ticker.strip().upper()
        fg = field_group.strip().lower()

        clauses = ["ticker = ?", "field_group = ?", "first_visible_at_utc <= ?", "effective_date_et <= ?"]
        params: list[Any] = [tk, fg, as_of_dt.isoformat(), cur_sd]
        if is_intraday:
            clauses.append("NOT (effective_date_et = ? AND release_phase = 'POSTMARKET')")
            params.append(cur_sd)
        where_sql = " AND ".join(clauses)
        with self._lock:
            row = self.conn.execute(
                f"""
                SELECT * FROM low_freq_metadata
                 WHERE {where_sql}
                 ORDER BY effective_date_et DESC, first_visible_at_utc DESC, revision DESC
                 LIMIT 1
                """,
                params,
            ).fetchone()
        if row is None:
            return None
        return {
            "ticker": str(row["ticker"]),
            "field_group": str(row["field_group"]),
            "effective_date_et": str(row["effective_date_et"]),
            "release_phase": str(row["release_phase"]),
            "revision": int(row["revision"]),
            "first_visible_at_utc": str(row["first_visible_at_utc"]),
            "payload": json.loads(row["payload_json"]),
        }


def create_engine_archive_tap(
    engine_name: str,
    *,
    root_dir: Path | str = DEFAULT_RESEARCH_DIR,
    enabled: bool = True,
    max_queue_size: int = 4096,
    recover_orphans: bool = False,
) -> tuple[ResearchArchive | None, AsyncArchiveTap | None]:
    """Instantiate archive & non-blocking tap for live engines (`--no-research-archive` opts out).

    Live engine startup skips blocking orphan recovery by default; run
    `python3 research_archive.py --recover` for offline maintenance.
    """
    if not enabled:
        return None, None
    arch = None
    try:
        arch = ResearchArchive(root_dir)
        if recover_orphans:
            arch.recover_orphans()
        return arch, AsyncArchiveTap(arch, max_queue_size=max_queue_size)
    except Exception as exc:
        print(f"{engine_name} research archive disabled ({type(exc).__name__})", file=sys.stderr)
        if arch is not None:
            try:
                arch.close()
            except sqlite3.Error:
                pass
        return None, None


@contextmanager
def _open_sqlite_ro(db_path: Path) -> Iterator[sqlite3.Connection | None]:
    if not db_path.is_file():
        yield None
        return
    conn = sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def _expected_spx_monitor_windows(session_date_et: str) -> dict[str, Any]:
    d = date.fromisoformat(session_date_et)
    if not mcal.is_nyse_trading_day(d):
        return {
            "trading_day": False,
            "early_close": False,
            "expected_snapshots": [],
            "expected_bars_5m": [],
            "expected_observations": [],
        }
    early = mcal.is_nyse_early_close(d)
    flat_h, flat_m = mcal.spx_vertical_flat_by_hm(d)
    start_et = datetime.combine(d, dtime(9, 30), tzinfo=ET)
    flat_et = datetime.combine(d, dtime(flat_h, flat_m), tzinfo=ET)

    snap_buckets: list[str] = []
    bars_5m_ends: list[str] = []
    obs_buckets: list[str] = []

    cur = start_et
    while cur < flat_et:
        snap_utc = cur.astimezone(UTC).isoformat()
        snap_buckets.append(snap_utc)
        bar_end = (cur + timedelta(minutes=5)).astimezone(UTC).isoformat()
        bars_5m_ends.append(bar_end)
        if cur >= start_et + timedelta(minutes=30):
            obs_buckets.append(snap_utc)
        cur += timedelta(minutes=5)

    return {
        "trading_day": True,
        "early_close": early,
        "close_hm_et": f"{mcal.nyse_close_hm(d)[0]:02d}:{mcal.nyse_close_hm(d)[1]:02d}",
        "spx_flat_by_hm_et": f"{flat_h:02d}:{flat_m:02d}",
        "expected_snapshots": snap_buckets,
        "expected_bars_5m": bars_5m_ends,
        "expected_observations": obs_buckets,
    }


def _safe_table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {str(r["name"]) for r in rows}


def inventory_local_state(
    root_dir: Path | str = Path("."),
    *,
    dates: list[str] | None = None,
    archive: ResearchArchive | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read-only inventory of local SQLite state files compared against market calendar."""
    ws = Path(root_dir)
    target_dates: set[str] | None = set(dates) if dates else None

    mm_db = ws / "state/market_monitor.sqlite3"
    gex_db = ws / "state/gex_buyer_snapshots.sqlite3"
    pulse_db = ws / "state/spx_pulse_desk.sqlite3"
    shadow_db = ws / "state/shadow_book.sqlite3"
    flow_db = ws / "state/flow_book.sqlite3"

    discovered_dates: set[str] = set()
    mm_snaps: dict[str, set[str]] = {}
    mm_bars: dict[str, set[str]] = {}
    mm_obs: dict[str, dict[str, int]] = {}
    mm_obs_buckets: dict[str, set[str]] = {}

    with _open_sqlite_ro(mm_db) as conn:
        if conn is not None:
            tables = _safe_table_names(conn)
            if "snapshots" in tables:
                for row in conn.execute("SELECT session_date_et, bucket_at FROM snapshots"):
                    sd = str(row["session_date_et"])
                    if target_dates and sd not in target_dates:
                        continue
                    discovered_dates.add(sd)
                    mm_snaps.setdefault(sd, set()).add(_parse_iso_dt(row["bucket_at"]).isoformat() if _parse_iso_dt(row["bucket_at"]) else str(row["bucket_at"]))
            if "bars_5m" in tables:
                for row in conn.execute("SELECT session_date_et, end_at FROM bars_5m"):
                    sd = str(row["session_date_et"])
                    if target_dates and sd not in target_dates:
                        continue
                    discovered_dates.add(sd)
                    mm_bars.setdefault(sd, set()).add(_parse_iso_dt(row["end_at"]).isoformat() if _parse_iso_dt(row["end_at"]) else str(row["end_at"]))
            if "observations" in tables:
                for row in conn.execute("SELECT bucket_at, status FROM observations"):
                    dt = _parse_iso_dt(row["bucket_at"])
                    if dt is None:
                        continue
                    sd = dt.astimezone(ET).date().isoformat()
                    if target_dates and sd not in target_dates:
                        continue
                    discovered_dates.add(sd)
                    mm_obs_buckets.setdefault(sd, set()).add(dt.isoformat())
                    counts = mm_obs.setdefault(sd, {"total": 0, "NO_TRADE": 0, "RESEARCH_CANDIDATE": 0, "OTHER": 0})
                    counts["total"] += 1
                    st = str(row["status"])
                    if st in ("NO_TRADE", "RESEARCH_CANDIDATE"):
                        counts[st] += 1
                    else:
                        counts["OTHER"] += 1

    gex_counts: dict[str, dict[str, int]] = {}
    with _open_sqlite_ro(gex_db) as conn:
        if conn is not None and "snapshots" in _safe_table_names(conn):
            for row in conn.execute(
                "SELECT session_date_et, ticker, COUNT(*) AS cnt FROM snapshots GROUP BY session_date_et, ticker"
            ):
                sd = str(row["session_date_et"])
                if target_dates and sd not in target_dates:
                    continue
                discovered_dates.add(sd)
                gex_counts.setdefault(sd, {})[str(row["ticker"])] = int(row["cnt"])

    pulse_counts: dict[str, int] = {}
    with _open_sqlite_ro(pulse_db) as conn:
        if conn is not None:
            for tbl in _safe_table_names(conn):
                pulse_counts[tbl] = int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])

    shadow_counts: dict[str, int] = {}
    with _open_sqlite_ro(shadow_db) as conn:
        if conn is not None and "positions" in _safe_table_names(conn):
            for row in conn.execute("SELECT status, COUNT(*) AS cnt FROM positions GROUP BY status"):
                shadow_counts[str(row["status"])] = int(row["cnt"])

    flow_counts: dict[str, dict[str, int]] = {}
    with _open_sqlite_ro(flow_db) as conn:
        if conn is not None and "positions" in _safe_table_names(conn):
            for row in conn.execute("SELECT ledger, status, COUNT(*) AS cnt FROM positions GROUP BY ledger, status"):
                flow_counts.setdefault(str(row["ledger"]), {})[str(row["status"])] = int(row["cnt"])

    if target_dates:
        ordered_dates = sorted(target_dates)
    else:
        ordered_dates = sorted(discovered_dates)

    per_day: dict[str, Any] = {}
    full_spx_days: list[str] = []
    partial_spx_days: list[str] = []

    for sd in ordered_dates:
        exp = _expected_spx_monitor_windows(sd)
        exp_snaps = set(exp["expected_snapshots"])
        exp_bars = set(exp["expected_bars_5m"])
        exp_obs = set(exp["expected_observations"])

        got_snaps = mm_snaps.get(sd, set())
        got_bars = mm_bars.get(sd, set())
        got_obs = mm_obs_buckets.get(sd, set())

        missing_snaps = sorted(exp_snaps - got_snaps)
        missing_bars = sorted(exp_bars - got_bars)
        missing_obs = sorted(exp_obs - got_obs)

        flags: list[str] = []
        if not exp["trading_day"]:
            flags.append("NON_TRADING_DAY")
        if exp["early_close"]:
            flags.append("EARLY_CLOSE_HALF_DAY")
        if len(got_bars) > 0:
            flags.append("BARS_5M_NON_INVERTIBLE_TO_1M")

        if exp["trading_day"] and not missing_snaps and not missing_bars:
            status = "COMPLETE_SNAPSHOTS_AND_5M_CACHE"
            full_spx_days.append(sd)
        elif len(got_snaps) == 0 and len(got_bars) == 0:
            status = "EMPTY"
        else:
            status = "PARTIAL"
            partial_spx_days.append(sd)

        if missing_obs and len(got_obs) > 0:
            flags.append("PARTIAL_OBSERVATIONS")

        day_entry = {
            "session_date_et": sd,
            "status": status,
            "trading_day": exp["trading_day"],
            "early_close": exp["early_close"],
            "spx_snapshots": {
                "expected": len(exp_snaps),
                "observed": len(got_snaps),
                "missing_count": len(missing_snaps),
                "missing_first_3": missing_snaps[:3],
                "missing_last_3": missing_snaps[-3:],
            },
            "spx_bars_5m": {
                "expected": len(exp_bars),
                "observed": len(got_bars),
                "missing_count": len(missing_bars),
                "bars_5m_non_invertible_to_1m": len(got_bars) > 0,
            },
            "spx_observations": {
                "expected": len(exp_obs),
                "observed": len(got_obs),
                "missing_count": len(missing_obs),
                "counts": mm_obs.get(sd, {"total": 0, "NO_TRADE": 0, "RESEARCH_CANDIDATE": 0, "OTHER": 0}),
            },
            "gex_buyer_snapshots_by_ticker": gex_counts.get(sd, {}),
            "flags": flags,
        }
        per_day[sd] = day_entry

        if archive is not None:
            archive.upsert_daily_manifest(
                session_date_et=sd,
                dataset="spx_local_monitor",
                ticker="SPX",
                status=status,
                expected_count=len(exp_snaps),
                observed_count=len(got_snaps),
                missing_windows=missing_snaps + [f"bar:{x}" for x in missing_bars],
                flags=flags,
                notes=f"obs={len(got_obs)}/{len(exp_obs)}",
                now=now,
            )

    return {
        "generated_at_utc": _iso_utc(now),
        "workspace_root": str(ws.resolve()),
        "dates": ordered_dates,
        "summary": {
            "total_dates": len(ordered_dates),
            "full_spx_snapshot_bar_days": full_spx_days,
            "partial_spx_days": partial_spx_days,
            "bars_5m_non_invertible_to_1m": any(
                d["spx_bars_5m"]["bars_5m_non_invertible_to_1m"] for d in per_day.values()
            ),
            "pulse_desk_table_counts": pulse_counts,
            "shadow_book_status_counts": shadow_counts,
            "flow_book_counts": flow_counts,
        },
        "promotion_gates": {
            "forward_shadow_check": "PENDING_5_TRADING_DAYS_FORWARD_CHECK",
            "requires_offline_pass1_equivalence": True,
        },
        "days": per_day,
    }


def import_local_state_to_archive(
    root_dir: Path | str = Path("."),
    archive: ResearchArchive | None = None,
    *,
    dates: list[str] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Import read-only local SQLite snapshots, bars, and observations idempotently."""
    ws = Path(root_dir)
    arch = archive or ResearchArchive(ws / DEFAULT_RESEARCH_DIR)
    target_dates = set(dates) if dates else None

    records_batch: list[dict[str, Any]] = []
    decision_count = 0

    mm_db = ws / "state/market_monitor.sqlite3"
    with _open_sqlite_ro(mm_db) as conn:
        if conn is not None:
            tables = _safe_table_names(conn)
            if "snapshots" in tables:
                for row in conn.execute("SELECT bucket_at, session_date_et, payload FROM snapshots ORDER BY bucket_at ASC"):
                    sd = str(row["session_date_et"])
                    if target_dates and sd not in target_dates:
                        continue
                    bucket_dt = _parse_iso_dt(row["bucket_at"])
                    bucket_iso = bucket_dt.isoformat() if bucket_dt else str(row["bucket_at"])
                    nominal_recv = (
                        (bucket_dt + timedelta(minutes=5)).isoformat()
                        if bucket_dt is not None
                        else bucket_iso
                    )
                    payload = json.loads(row["payload"])
                    records_batch.append(
                        {
                            "record_key": f"spx_heatmap_5m:{bucket_iso}",
                            "dataset": "spx_heatmap_5m",
                            "session_date_et": sd,
                            "ticker": "SPX",
                            "event_at_utc": bucket_iso,
                            "received_at_utc": nominal_recv,
                            "payload": payload,
                            "metadata": {
                                "source": "market_monitor.snapshots",
                                "received_at_known": False,
                                "evidence_tier_hint": "C_LEGACY_UNKNOWN_LATENCY",
                            },
                        }
                    )

            if "bars_5m" in tables:
                for row in conn.execute(
                    "SELECT session_date_et, end_at, open, high, low, close, source FROM bars_5m ORDER BY end_at ASC"
                ):
                    sd = str(row["session_date_et"])
                    if target_dates and sd not in target_dates:
                        continue
                    end_dt = _parse_iso_dt(row["end_at"])
                    end_iso = end_dt.isoformat() if end_dt else str(row["end_at"])
                    records_batch.append(
                        {
                            "record_key": f"spx_bars_5m_local_cache:{sd}:{end_iso}",
                            "dataset": "spx_bars_5m_local_cache",
                            "session_date_et": sd,
                            "ticker": "SPX",
                            "event_at_utc": end_iso,
                            "received_at_utc": end_iso,
                            "payload": {
                                "session_date_et": sd,
                                "end_at": end_iso,
                                "open": float(row["open"]),
                                "high": float(row["high"]),
                                "low": float(row["low"]),
                                "close": float(row["close"]),
                                "source": str(row["source"]),
                            },
                            "metadata": {
                                "source": "market_monitor.bars_5m",
                                "bars_5m_non_invertible_to_1m": True,
                            },
                        }
                    )

            if "observations" in tables:
                for row in conn.execute("SELECT bucket_at, status, payload FROM observations ORDER BY bucket_at ASC"):
                    dt = _parse_iso_dt(row["bucket_at"])
                    if dt is None:
                        continue
                    sd = dt.astimezone(ET).date().isoformat()
                    if target_dates and sd not in target_dates:
                        continue
                    payload = json.loads(row["payload"])
                    records_batch.append(
                        {
                            "record_key": f"spx_observation:{dt.isoformat()}",
                            "dataset": "spx_observation",
                            "session_date_et": sd,
                            "ticker": "SPX",
                            "event_at_utc": dt.isoformat(),
                            "received_at_utc": dt.isoformat(),
                            "payload": payload,
                            "metadata": {"status": str(row["status"]), "source": "market_monitor.observations"},
                        }
                    )
                    arch.record_decision_audit(
                        audit_id=f"spx:{dt.isoformat()}",
                        engine="spx_vertical",
                        session_date_et=sd,
                        ticker="SPX",
                        decided_at_utc=dt.isoformat(),
                        status=str(row["status"]),
                        payload=payload,
                    )
                    decision_count += 1

    gex_db = ws / "state/gex_buyer_snapshots.sqlite3"
    with _open_sqlite_ro(gex_db) as conn:
        if conn is not None and "snapshots" in _safe_table_names(conn):
            for row in conn.execute(
                "SELECT ticker, bucket_at, session_date_et, payload FROM snapshots ORDER BY bucket_at ASC"
            ):
                sd = str(row["session_date_et"])
                if target_dates and sd not in target_dates:
                    continue
                tk = str(row["ticker"]).upper()
                dt = _parse_iso_dt(row["bucket_at"])
                b_iso = dt.isoformat() if dt else str(row["bucket_at"])
                records_batch.append(
                    {
                        "record_key": f"gex_heatmap_5m:{tk}:{b_iso}",
                        "dataset": "gex_heatmap_5m",
                        "session_date_et": sd,
                        "ticker": tk,
                        "event_at_utc": b_iso,
                        "received_at_utc": b_iso,
                        "payload": json.loads(row["payload"]),
                        "metadata": {"source": "gex_buyer_snapshots.snapshots"},
                    }
                )

    pulse_db = ws / "state/spx_pulse_desk.sqlite3"
    with _open_sqlite_ro(pulse_db) as conn:
        if conn is not None:
            tables = _safe_table_names(conn)
            if "hist_gex_1m" in tables:
                for row in conn.execute("SELECT * FROM hist_gex_1m"):
                    row_d = dict(row)
                    ts_raw = row_d.get("timestamp") or row_d.get("bucket_at") or row_d.get("ts")
                    dt = _parse_iso_dt(ts_raw)
                    if dt is None:
                        continue
                    sd = str(row_d.get("session_date_et") or dt.astimezone(ET).date().isoformat())
                    if target_dates and sd not in target_dates:
                        continue
                    tk = str(row_d.get("ticker") or "SPX").upper()
                    records_batch.append(
                        {
                            "record_key": f"pulse_hist_gex_1m:{tk}:{dt.isoformat()}",
                            "dataset": "pulse_hist_gex_1m",
                            "session_date_et": sd,
                            "ticker": tk,
                            "event_at_utc": dt.isoformat(),
                            "received_at_utc": dt.isoformat(),
                            "payload": row_d,
                            "metadata": {"source": "spx_pulse_desk.hist_gex_1m"},
                        }
                    )

    write_stats = arch.append_records(records_batch, now=now)
    inv = inventory_local_state(ws, dates=dates, archive=arch, now=now)
    return {
        "write_stats": write_stats,
        "decision_audit_upserts": decision_count,
        "inventory_summary": inv["summary"],
    }


def _parse_dates_arg(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    return parts or None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Research Archive CLI (Phase A)")
    parser.add_argument("--root-dir", default=".", help="Repository workspace root")
    parser.add_argument("--research-dir", default=str(DEFAULT_RESEARCH_DIR), help="Research archive directory")
    parser.add_argument("--dates", default=None, help="Comma-separated YYYY-MM-DD session dates filter")
    parser.add_argument("--inventory", action="store_true", help="Print read-only local state inventory JSON")
    parser.add_argument("--import-local", action="store_true", help="Import local SQLite state idempotently")
    parser.add_argument("--recover", action="store_true", help="Recover orphan .tmp files / WRITING shards")
    args = parser.parse_args(argv)

    dates = _parse_dates_arg(args.dates)
    ws = Path(args.root_dir)
    research_path = Path(args.research_dir)
    if not research_path.is_absolute():
        research_path = ws / research_path

    if not (args.inventory or args.import_local or args.recover):
        parser.error("Specify at least one of --inventory, --import-local, or --recover")

    result: dict[str, Any] = {}
    if args.inventory and not (args.import_local or args.recover):
        # Strictly read-only: do not even open/create research_archive index when only --inventory is requested
        result["inventory"] = inventory_local_state(ws, dates=dates)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    arch = ResearchArchive(research_path)
    try:
        if args.recover:
            result["recover"] = arch.recover_orphans()
        if args.import_local:
            result["import_local"] = import_local_state_to_archive(ws, arch, dates=dates)
        if args.inventory:
            result["inventory"] = inventory_local_state(ws, dates=dates, archive=arch)
    finally:
        arch.close()

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
