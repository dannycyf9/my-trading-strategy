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
from collections import OrderedDict
from contextlib import contextmanager
from datetime import date, datetime, time as dtime, timedelta, timezone
import fcntl
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import sqlite3
import sys
import threading
import time
from typing import Any, Iterable, Iterator, Mapping, Sequence
import uuid
from zoneinfo import ZoneInfo

try:
    from compression import zstd as _zstd
    _ZSTD_ERRORS: tuple[type[BaseException], ...] = (_zstd.ZstdError,)
except ImportError:
    _zstd = None  # type: ignore[assignment]
    _ZSTD_ERRORS = ()

try:
    import pyarrow as _pa
    import pyarrow.parquet as _pq
except ImportError:
    _pa = None  # type: ignore[assignment]
    _pq = None  # type: ignore[assignment]

import market_calendar as mcal

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
DEFAULT_RESEARCH_DIR = Path("state/research")

SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")
_LOST_COUNT_RE = re.compile(r"lost_count=(\d+)")
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")

HIGH_FREQ_STREAM_DATASETS = frozenset({
    "ws_option_quote",
    "pulse_option_quote",
    "flow_ws_revision",
    "pulse_flow_ws",
    "pulse_index_tick",
    "flow_option_quote",
    "flow_exit_observation",
})
SUPPORTED_CHUNK_FORMATS = ("jsonl.zst", "jsonl.gz", "parquet")
DEFAULT_CHUNK_FORMAT = "jsonl.zst" if _zstd is not None else "jsonl.gz"

_PARQUET_SCHEMA = (
    _pa.schema([
        ("record_uid", _pa.string()),
        ("record_key", _pa.string()),
        ("version", _pa.int64()),
        ("revision_type", _pa.string()),
        ("content_hash", _pa.string()),
        ("dataset", _pa.string()),
        ("session_date_et", _pa.string()),
        ("ticker", _pa.string()),
        ("event_at_utc", _pa.string()),
        ("received_at_utc", _pa.string()),
        ("metadata_json", _pa.string()),
        ("payload_json", _pa.string()),
        ("seq_index", _pa.int64()),
    ])
    if _pa is not None
    else None
)


class ResearchArchiveError(RuntimeError):
    """Raised on explicit research archive integrity or configuration violations."""


def _utc_now(now: datetime | None = None) -> datetime:
    ref = now or datetime.now(UTC)
    if ref.tzinfo is None:
        return ref.replace(tzinfo=UTC)
    return ref.astimezone(UTC)


def _iso_utc(dt: datetime | None = None) -> str:
    return _utc_now(dt).isoformat()


def _normalize_utc_iso(raw: Any, default_now: datetime | None = None) -> str:
    """Normalize any ISO timestamp string (including non-UTC offsets) into canonical UTC ISO-8601."""
    dt = _parse_iso_dt(raw)
    if dt is not None:
        return dt.astimezone(UTC).isoformat()
    return _iso_utc(default_now)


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


def verify_and_read_shard(
    root_dir: Path,
    row: Mapping[str, Any],
    *,
    require_sha256: bool = True,
) -> tuple[list[dict[str, Any]], int, dict[str, Any]]:
    """Verify shard containment, SHA-256, and record count before returning parsed envelopes."""
    root_resolved = Path(root_dir).resolve()
    shards_root = (root_resolved / "shards").resolve()
    rel_path = str(row["rel_path"] or "").strip()
    if not rel_path:
        raise ResearchArchiveError("Source shard rel_path is empty")
    p = (root_resolved / rel_path).resolve()
    try:
        in_shards = p.is_relative_to(shards_root)
    except ValueError:
        in_shards = False
    if not in_shards:
        raise ResearchArchiveError(f"Source shard escapes shards directory: {rel_path}")
    if not p.is_file():
        raise ResearchArchiveError(f"Source shard missing: {p}")

    keys = set(row.keys())
    expected_sha = str(row["sha256"] or "").strip().lower() if "sha256" in keys else ""
    meta: dict[str, Any] = {"sha256_verified": False, "unverified_no_sha256": False}
    if expected_sha:
        if not _HEX64_RE.fullmatch(expected_sha):
            raise ResearchArchiveError(f"Source shard has invalid SHA-256 format: {p}")
        actual_sha = _file_sha256(p)
        if actual_sha != expected_sha:
            raise ResearchArchiveError(
                f"Source shard SHA-256 mismatch: {p} (expected={expected_sha[:12]} actual={actual_sha[:12]})"
            )
        meta["sha256_verified"] = True
        meta["sha256"] = actual_sha
    elif require_sha256:
        raise ResearchArchiveError(f"Source shard missing SHA-256: {p}")
    else:
        meta["unverified_no_sha256"] = True

    fmt = str(row["storage_format"] if "storage_format" in keys and row["storage_format"] else "jsonl.gz")
    st_size = p.stat().st_size
    if fmt == "jsonl.gz":
        try:
            with gzip.open(p, "rt", encoding="utf-8") as fh:
                loaded = [json.loads(line) for line in fh if line.strip()]
        except (OSError, EOFError, ValueError, gzip.BadGzipFile) as exc:
            raise ResearchArchiveError(f"Corrupt jsonl.gz shard {p}: {exc}") from exc
    else:
        loaded = read_chunk_envelopes(p, fmt)

    if "record_count" in keys and row["record_count"] is not None:
        expected_cnt = int(row["record_count"])
        if expected_cnt < 0:
            raise ResearchArchiveError(
                f"Source shard has negative record_count: {p} (expected={expected_cnt})"
            )
        if len(loaded) != expected_cnt:
            raise ResearchArchiveError(
                f"Source shard record_count mismatch: {p} (expected={expected_cnt} actual={len(loaded)})"
            )
    return loaded, st_size, meta


def format_extension(storage_format: str) -> str:
    fmt = str(storage_format or "jsonl.gz").strip().lower()
    if fmt == "parquet":
        return ".parquet"
    if fmt == "jsonl.zst":
        return ".jsonl.zst"
    if fmt == "jsonl.gz":
        return ".jsonl.gz"
    raise ResearchArchiveError(f"Unsupported storage format: {storage_format!r}")


def _resolve_chunk_format(requested: str | None = None) -> str:
    fmt = str(requested or DEFAULT_CHUNK_FORMAT).strip().lower()
    if fmt not in SUPPORTED_CHUNK_FORMATS:
        raise ResearchArchiveError(f"Unsupported chunk format: {fmt!r}")
    if fmt == "jsonl.zst" and _zstd is None:
        return "jsonl.gz"
    if fmt == "parquet" and (_pa is None or _pq is None):
        raise ResearchArchiveError("parquet format requires pyarrow to be installed")
    return fmt


def _open_chunk_text_write(path: Path, storage_format: str):
    if storage_format == "jsonl.zst":
        if _zstd is None:
            raise ResearchArchiveError("jsonl.zst requires Python 3.14 compression.zstd")
        return _zstd.open(path, "wt", encoding="utf-8", level=3)
    if storage_format == "jsonl.gz":
        return gzip.open(path, "wt", encoding="utf-8")
    raise ResearchArchiveError(f"Text write unsupported for format: {storage_format!r}")


def _open_chunk_text_read(path: Path, storage_format: str):
    if storage_format == "jsonl.zst":
        if _zstd is None:
            raise ResearchArchiveError("jsonl.zst requires Python 3.14 compression.zstd")
        return _zstd.open(path, "rt", encoding="utf-8")
    if storage_format == "jsonl.gz":
        return gzip.open(path, "rt", encoding="utf-8")
    raise ResearchArchiveError(f"Text read unsupported for format: {storage_format!r}")


def write_chunk_envelopes(path: Path, envelopes: list[dict[str, Any]], storage_format: str = "jsonl.zst") -> None:
    """Write lossless archive envelopes to a chunk file in `jsonl.zst`, `jsonl.gz`, or `parquet`."""
    fmt = _resolve_chunk_format(storage_format)
    if fmt == "parquet":
        indexed = list(enumerate(envelopes))
        indexed.sort(key=lambda item: (
            str(item[1].get("ticker") or ""),
            str(item[1].get("event_at_utc") or ""),
            str(item[1].get("received_at_utc") or ""),
            item[0],
        ))
        cols: dict[str, list[Any]] = {
            "record_uid": [],
            "record_key": [],
            "version": [],
            "revision_type": [],
            "content_hash": [],
            "dataset": [],
            "session_date_et": [],
            "ticker": [],
            "event_at_utc": [],
            "received_at_utc": [],
            "metadata_json": [],
            "payload_json": [],
            "seq_index": [],
        }
        for seq_idx, env in indexed:
            cols["record_uid"].append(str(env.get("record_uid") or ""))
            cols["record_key"].append(str(env.get("record_key") or ""))
            cols["version"].append(int(env.get("version") or 1))
            cols["revision_type"].append(str(env.get("revision_type") or "INITIAL"))
            cols["content_hash"].append(str(env.get("content_hash") or ""))
            cols["dataset"].append(str(env.get("dataset") or ""))
            cols["session_date_et"].append(str(env.get("session_date_et") or ""))
            cols["ticker"].append(str(env.get("ticker") or ""))
            cols["event_at_utc"].append(str(env.get("event_at_utc") or ""))
            cols["received_at_utc"].append(str(env.get("received_at_utc") or ""))
            cols["metadata_json"].append(_canonical_json(env.get("metadata") or {}))
            cols["payload_json"].append(_canonical_json(env.get("payload")))
            cols["seq_index"].append(int(seq_idx))
        table = _pa.table(cols, schema=_PARQUET_SCHEMA)
        _pq.write_table(table, str(path), compression="zstd", use_dictionary=True)
        return
    with _open_chunk_text_write(path, fmt) as fh:
        for env in envelopes:
            fh.write(_canonical_json(env))
            fh.write("\n")


def read_chunk_envelopes(
    path: Path,
    storage_format: str = "jsonl.gz",
    *,
    ticker: str | None = None,
    start_utc: str | None = None,
    end_utc: str | None = None,
) -> list[dict[str, Any]]:
    """Read lossless archive envelopes from a chunk file with optional exact filtering."""
    fmt = str(storage_format or "jsonl.gz").strip().lower()
    want_tk = ticker.upper() if ticker is not None else None
    out: list[dict[str, Any]] = []
    if fmt == "parquet":
        if _pa is None or _pq is None:
            raise ResearchArchiveError("parquet format requires pyarrow to be installed")
        filters: list[tuple[str, str, Any]] = []
        if want_tk is not None:
            filters.append(("ticker", "=", want_tk))
        if start_utc is not None:
            filters.append(("event_at_utc", ">=", start_utc))
        if end_utc is not None:
            filters.append(("event_at_utc", "<=", end_utc))
        table = _pq.read_table(str(path), filters=filters or None)
        rows = table.to_pylist()
        rows.sort(key=lambda r: (int(r.get("seq_index") or 0), str(r.get("event_at_utc") or ""), str(r.get("received_at_utc") or "")))
        for r in rows:
            out.append({
                "record_uid": str(r["record_uid"]),
                "record_key": str(r["record_key"]),
                "version": int(r["version"]),
                "revision_type": str(r["revision_type"]),
                "content_hash": str(r["content_hash"]),
                "dataset": str(r["dataset"]),
                "session_date_et": str(r["session_date_et"]),
                "ticker": str(r["ticker"]),
                "event_at_utc": str(r["event_at_utc"]),
                "received_at_utc": str(r["received_at_utc"]),
                "metadata": json.loads(r["metadata_json"]) if r.get("metadata_json") else {},
                "payload": json.loads(r["payload_json"]) if r.get("payload_json") is not None else None,
            })
        return out
    try:
        with _open_chunk_text_read(path, fmt) as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                env = json.loads(line)
                if not isinstance(env, dict):
                    continue
                if want_tk is not None and str(env.get("ticker") or "").upper() != want_tk:
                    continue
                ev = str(env.get("event_at_utc") or "")
                if start_utc is not None and ev < start_utc:
                    continue
                if end_utc is not None and ev > end_utc:
                    continue
                out.append(env)
    except _ZSTD_ERRORS as exc:
        raise ResearchArchiveError(f"Corrupt zstd chunk {path.name}: {exc}") from exc
    return out


def _extract_lost_count(notes: str, explicit: int = 0) -> int:
    if explicit and explicit > 0:
        return int(explicit)
    m = _LOST_COUNT_RE.search(str(notes or ""))
    if m:
        try:
            return max(0, int(m.group(1)))
        except ValueError:
            return 0
    return 0


def _strip_tmp_shard_id(name: str) -> str:
    for suffix in (".jsonl.gz.tmp", ".jsonl.zst.tmp", ".parquet.tmp"):
        if name.endswith(suffix):
            return name[: -len(suffix)]
    return Path(name).stem


def _summarize_shard_tickers(envs: list[dict[str, Any]]) -> list[tuple[str, int, str, str, str, str]]:
    """Return per-ticker stats `(ticker, count, min_ev, max_ev, min_recv, max_recv)`."""
    by_tk: dict[str, dict[str, Any]] = {}
    for env in envs:
        tk = str(env.get("ticker") or "UNKNOWN").upper()
        ev = str(env.get("event_at_utc") or "")
        rc = str(env.get("received_at_utc") or "")
        st = by_tk.get(tk)
        if st is None:
            by_tk[tk] = {"count": 1, "min_ev": ev, "max_ev": ev, "min_rc": rc, "max_rc": rc}
        else:
            st["count"] += 1
            if ev < st["min_ev"]:
                st["min_ev"] = ev
            if ev > st["max_ev"]:
                st["max_ev"] = ev
            if rc < st["min_rc"]:
                st["min_rc"] = rc
            if rc > st["max_rc"]:
                st["max_rc"] = rc
    return [
        (tk, int(st["count"]), str(st["min_ev"]), str(st["max_ev"]), str(st["min_rc"]), str(st["max_rc"]))
        for tk, st in sorted(by_tk.items())
    ]


class ResearchArchive:
    """Two-tier archive: lossless chunked high-freq streams + versioned low-freq shards."""

    def __init__(
        self,
        root_dir: Path | str = DEFAULT_RESEARCH_DIR,
        *,
        read_only: bool = False,
        chunk_format: str | None = None,
        require_existing_index: bool = False,
        allow_unverified_legacy_shards: bool = False,
    ) -> None:
        self.root_dir = Path(root_dir)
        self.shards_dir = self.root_dir / "shards"
        self.quarantine_dir = self.root_dir / "quarantine"
        self.locks_dir = self.root_dir / "locks"
        self.session_versions_dir = self.root_dir / "session_versions"
        self.gap_chunks_dir = self.root_dir / "gap_chunks"
        self.index_path = self.root_dir / "index.sqlite3"
        self.read_only = bool(read_only)
        self.allow_unverified_legacy_shards = bool(allow_unverified_legacy_shards)
        self.chunk_format = _resolve_chunk_format(chunk_format) if chunk_format is not None else DEFAULT_CHUNK_FORMAT
        self._index_existed_at_open = self.index_path.is_file()
        self._missing_index_with_existing_sidecars = (
            (not self._index_existed_at_open)
            and self.session_versions_dir.is_dir()
            and any(self.session_versions_dir.glob("*.sqlite3"))
        )
        if require_existing_index and not self._index_existed_at_open:
            raise ResearchArchiveError(f"Required archive index does not exist: {self.index_path}")
        if read_only:
            self._lock = threading.RLock()
            self.conn = sqlite3.connect(self.index_path.resolve().as_uri() + "?mode=ro", uri=True)
            self.conn.row_factory = sqlite3.Row
            return
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.shards_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        self.locks_dir.mkdir(parents=True, exist_ok=True)
        self.session_versions_dir.mkdir(parents=True, exist_ok=True)
        self.gap_chunks_dir.mkdir(parents=True, exist_ok=True)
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
                "shard_tickers",
                "records",
                "daily_manifests",
                "decision_audit",
                "stream_health",
                "archive_gaps",
                "archive_gap_chunks",
                "archive_sampling_intervals",
                "shard_replacements",
            }
            required_shard_cols = {
                "owner_pid",
                "lease_expires_at_utc",
                "lock_rel_path",
                "storage_format",
                "index_mode",
                "min_received_at_utc",
                "max_received_at_utc",
            }
            required_gap_cols = {"lost_count", "first_observed_utc"}
            if required_tables.issubset(existing_tables):
                shard_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
                gap_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(archive_gaps)").fetchall()}
                if required_shard_cols.issubset(shard_cols) and required_gap_cols.issubset(gap_cols):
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
                    finalized_at_utc TEXT,
                    storage_format TEXT NOT NULL DEFAULT 'jsonl.gz',
                    index_mode TEXT NOT NULL DEFAULT 'record',
                    min_received_at_utc TEXT,
                    max_received_at_utc TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_shards_lookup
                    ON shards (dataset, session_date_et, ticker, state);

                CREATE TABLE IF NOT EXISTS shard_tickers (
                    shard_id TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    record_count INTEGER NOT NULL DEFAULT 0,
                    min_event_at_utc TEXT,
                    max_event_at_utc TEXT,
                    min_received_at_utc TEXT,
                    max_received_at_utc TEXT,
                    PRIMARY KEY (shard_id, ticker)
                );
                CREATE INDEX IF NOT EXISTS idx_shard_tickers_lookup
                    ON shard_tickers (dataset, session_date_et, ticker, min_event_at_utc, max_event_at_utc);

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
                    updated_at_utc TEXT NOT NULL,
                    lost_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_archive_gaps_lookup
                    ON archive_gaps (session_date_et, dataset, ticker, status);
                CREATE INDEX IF NOT EXISTS idx_archive_gaps_window
                    ON archive_gaps (session_date_et, dataset, ticker, window_start_utc, window_end_utc);

                CREATE TABLE IF NOT EXISTS archive_gap_chunks (
                    chunk_id TEXT PRIMARY KEY,
                    session_date_et TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    rel_path TEXT NOT NULL,
                    storage_format TEXT NOT NULL DEFAULT 'jsonl.zst',
                    record_count INTEGER NOT NULL DEFAULT 0,
                    min_window_start_utc TEXT,
                    max_window_end_utc TEXT,
                    min_created_at_utc TEXT,
                    max_created_at_utc TEXT,
                    sha256 TEXT,
                    byte_size INTEGER NOT NULL DEFAULT 0,
                    created_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_archive_gap_chunks_lookup
                    ON archive_gap_chunks (session_date_et, dataset, min_window_start_utc, max_window_end_utc);

                CREATE TABLE IF NOT EXISTS archive_sampling_intervals (
                    interval_id TEXT PRIMARY KEY,
                    session_date_et TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    sampling_kind TEXT NOT NULL,
                    heartbeat_seconds REAL NOT NULL,
                    window_start_utc TEXT NOT NULL,
                    window_end_utc TEXT NOT NULL,
                    first_observed_utc TEXT NOT NULL,
                    last_observed_utc TEXT NOT NULL,
                    suppressed_count INTEGER NOT NULL DEFAULT 0,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_sampling_intervals_lookup
                    ON archive_sampling_intervals (session_date_et, dataset, ticker, window_start_utc, window_end_utc);

                CREATE TABLE IF NOT EXISTS shard_replacements (
                    old_shard_id TEXT NOT NULL,
                    new_shard_id TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    session_date_et TEXT NOT NULL,
                    replaced_at_utc TEXT NOT NULL,
                    PRIMARY KEY (old_shard_id, new_shard_id)
                );
                CREATE INDEX IF NOT EXISTS idx_shard_replacements_lookup
                    ON shard_replacements (session_date_et, dataset, old_shard_id);
                """
            )
            shard_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
            if "owner_pid" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN owner_pid INTEGER")
            if "lease_expires_at_utc" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN lease_expires_at_utc TEXT")
            if "lock_rel_path" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN lock_rel_path TEXT")
            if "storage_format" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN storage_format TEXT NOT NULL DEFAULT 'jsonl.gz'")
            if "index_mode" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN index_mode TEXT NOT NULL DEFAULT 'record'")
            if "min_received_at_utc" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN min_received_at_utc TEXT")
            if "max_received_at_utc" not in shard_cols:
                self.conn.execute("ALTER TABLE shards ADD COLUMN max_received_at_utc TEXT")
            gap_cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(archive_gaps)").fetchall()}
            if "lost_count" not in gap_cols:
                self.conn.execute("ALTER TABLE archive_gaps ADD COLUMN lost_count INTEGER NOT NULL DEFAULT 0")
            if "first_observed_utc" not in gap_cols:
                self.conn.execute("ALTER TABLE archive_gaps ADD COLUMN first_observed_utc TEXT")

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _shard_lock_path(self, shard_id: str) -> Path:
        return self.locks_dir / f"{_sanitize_segment(shard_id)}.lock"

    def _session_version_db_path(self, session_date_et: str) -> Path:
        return self.session_versions_dir / f"{_sanitize_segment(session_date_et)}.sqlite3"

    @contextmanager
    def _hold_day_maintenance_lock(self, session_date_et: str) -> Iterator[None]:
        """Unified per-day maintenance mutex shared by compaction and session_versions pruning.

        Always acquire BEFORE `_hold_session_version_lock(session_date_et)` to prevent deadlocks.
        """
        lock_path = self.locks_dir / f"day_maint_{_sanitize_segment(session_date_et)}.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()

    @contextmanager
    def _hold_session_version_lock(self, session_date_et: str) -> Iterator[None]:
        lock_path = self.locks_dir / f"session_ver_{_sanitize_segment(session_date_et)}.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()

    def _recover_day_pruning_staging_locked(self, day: str) -> None:
        """Finish an interrupted per-day `.pruning/<day>/` deletion strictly for `day` (caller holds session lock)."""
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            return
        sv_dir = self.session_versions_dir
        if sv_dir.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked session_versions dir: {sv_dir}")
        db_path = self._session_version_db_path(day)
        staging_root = sv_dir / ".pruning"
        day_dir = staging_root / day
        if staging_root.is_symlink() or day_dir.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked pruning staging path for {day}")
        if day_dir.is_dir():
            manifest_path = day_dir / "manifest.json"
            if manifest_path.is_file() and not manifest_path.is_symlink():
                try:
                    mdoc = json.loads(manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    mdoc = None
                if isinstance(mdoc, dict) and mdoc.get("day") == day and mdoc.get("state") == "DELETING":
                    allowed_names = {f"{day}.sqlite3", f"{day}.sqlite3-wal", f"{day}.sqlite3-shm"}
                    for entry_name in list(mdoc.get("files") or []):
                        if entry_name not in allowed_names:
                            continue
                        src = sv_dir / entry_name
                        staged = day_dir / entry_name
                        if src.exists() and not src.is_symlink():
                            os.replace(str(src), str(staged))
                        if staged.exists() and not staged.is_symlink():
                            staged.unlink(missing_ok=True)
                    _fsync_dir(sv_dir)
                    manifest_path.unlink(missing_ok=True)
                    try:
                        day_dir.rmdir()
                    except OSError:
                        pass
                    try:
                        staging_root.rmdir()
                    except OSError:
                        pass
        # If primary DB is gone, remove orphan WAL/SHM strictly for this day so SQLite cannot reopen stale WAL.
        if not db_path.exists():
            for sfx in ("-wal", "-shm"):
                orphan = Path(f"{db_path}{sfx}")
                if orphan.exists() and not orphan.is_symlink():
                    orphan.unlink(missing_ok=True)
            _fsync_dir(sv_dir)

    def _open_session_version_db(self, session_date_et: str) -> sqlite3.Connection:
        self.session_versions_dir.mkdir(parents=True, exist_ok=True)
        self._recover_day_pruning_staging_locked(session_date_et)
        db_path = self._session_version_db_path(session_date_et)
        vconn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=30.0)
        vconn.execute("PRAGMA busy_timeout=15000")
        vconn.execute("PRAGMA synchronous=NORMAL")
        cur_mode = str(vconn.execute("PRAGMA journal_mode").fetchone()[0] or "").lower()
        if cur_mode != "wal":
            vconn.execute("PRAGMA journal_mode=WAL")
        vconn.executescript(
            """
            CREATE TABLE IF NOT EXISTS key_versions (
                dataset TEXT NOT NULL,
                record_key TEXT NOT NULL,
                version INTEGER NOT NULL,
                content_hash TEXT NOT NULL,
                PRIMARY KEY (dataset, record_key)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS seeded_legacy (
                dataset TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS synced_shards (
                shard_id TEXT PRIMARY KEY,
                dataset TEXT NOT NULL
            );
            """
        )
        return vconn

    def _recover_writing_chunk_shard_locked(
        self,
        row: dict[str, Any],
        *,
        now_dt: datetime | None = None,
    ) -> str:
        """Recover a single `WRITING` chunk shard. Caller holds `_lock` and session version lock.

        Returns `'COMPLETE'`, `'ABORTED'`, or `'LOCKED'`. Raises `ResearchArchiveError` if target file is corrupt.
        """
        shard_id = str(row["shard_id"])
        lease_exp = str(row["lease_expires_at_utc"]) if row.get("lease_expires_at_utc") else None
        if self._is_shard_locked_by_other(shard_id, lease_exp, now=now_dt):
            return "LOCKED"
        ts = _utc_now(now_dt).isoformat()
        target = self.root_dir / str(row["rel_path"])
        storage_fmt = str(row.get("storage_format") or "jsonl.gz").lower()
        if not target.is_file():
            with self.conn:
                self.conn.execute(
                    "UPDATE shards SET state = 'ABORTED', lease_expires_at_utc = NULL, finalized_at_utc = ? WHERE shard_id = ?",
                    (ts, shard_id),
                )
                self.conn.execute("DELETE FROM shard_tickers WHERE shard_id = ?", (shard_id,))
            return "ABORTED"
        try:
            envs = read_chunk_envelopes(target, storage_fmt)
        except (OSError, EOFError, ValueError, gzip.BadGzipFile, ResearchArchiveError) as exc:
            raise ResearchArchiveError(f"Corrupt WRITING chunk shard {shard_id}: {exc}") from exc
        if not envs:
            with self.conn:
                self.conn.execute(
                    "UPDATE shards SET state = 'ABORTED', lease_expires_at_utc = NULL, finalized_at_utc = ? WHERE shard_id = ?",
                    (ts, shard_id),
                )
                self.conn.execute("DELETE FROM shard_tickers WHERE shard_id = ?", (shard_id,))
            return "ABORTED"
        min_ev = min(str(e.get("event_at_utc") or "") for e in envs)
        max_ev = max(str(e.get("event_at_utc") or "") for e in envs)
        min_rc = min(str(e.get("received_at_utc") or "") for e in envs)
        max_rc = max(str(e.get("received_at_utc") or "") for e in envs)
        tk_stats = _summarize_shard_tickers(envs)
        shard_tk = tk_stats[0][0] if len(tk_stats) == 1 else "*"
        with self.conn:
            self.conn.execute(
                """
                UPDATE shards
                   SET state = 'COMPLETE',
                       ticker = ?,
                       record_count = ?,
                       min_event_at_utc = ?,
                       max_event_at_utc = ?,
                       min_received_at_utc = ?,
                       max_received_at_utc = ?,
                       sha256 = ?,
                       byte_size = ?,
                       lease_expires_at_utc = NULL,
                       finalized_at_utc = ?
                 WHERE shard_id = ?
                """,
                (
                    shard_tk, len(envs), min_ev, max_ev, min_rc, max_rc,
                    _file_sha256(target), target.stat().st_size, ts, shard_id,
                ),
            )
            self.conn.execute("DELETE FROM shard_tickers WHERE shard_id = ?", (shard_id,))
            self.conn.executemany(
                """
                INSERT INTO shard_tickers (
                    shard_id, dataset, session_date_et, ticker, record_count,
                    min_event_at_utc, max_event_at_utc, min_received_at_utc, max_received_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (shard_id, str(row["dataset"]), str(row["session_date_et"]), tk, cnt, mn_e, mx_e, mn_r, mx_r)
                    for tk, cnt, mn_e, mx_e, mn_r, mx_r in tk_stats
                ],
            )
        return "COMPLETE"

    def _sync_session_versions_locked(
        self,
        vconn: sqlite3.Connection,
        dataset: str,
        session_date_et: str,
        *,
        now_dt: datetime | None = None,
    ) -> None:
        """Seed or catch up per-session version sidecar from index.sqlite3 safely across out-of-order recovery.

        Fails closed (`ResearchArchiveError`) if any unresolved WRITING chunk is locked/corrupt or any
        COMPLETE chunk is missing/corrupt. Never advances past unverified shards.
        """
        # 1) Resolve any leftover WRITING chunk shards before allocating new versions
        writing_rows = self.conn.execute(
            """
            SELECT * FROM shards
             WHERE dataset = ? AND session_date_et = ?
               AND COALESCE(index_mode, 'record') = 'chunk'
               AND state = 'WRITING'
             ORDER BY rowid ASC
            """,
            (dataset, session_date_et),
        ).fetchall()
        for wrow in writing_rows:
            outcome = self._recover_writing_chunk_shard_locked(dict(wrow), now_dt=now_dt)
            if outcome == "LOCKED":
                raise ResearchArchiveError(
                    f"Unresolved WRITING chunk shard locked by another writer: {wrow['shard_id']}"
                )

        # 2) One-time seed from legacy `records` table
        seeded_row = vconn.execute(
            "SELECT 1 FROM seeded_legacy WHERE dataset = ?",
            (dataset,),
        ).fetchone()
        if seeded_row is None:
            legacy_rows = self.conn.execute(
                """
                SELECT record_key, version, content_hash
                  FROM records
                 WHERE dataset = ? AND session_date_et = ?
                 ORDER BY version ASC
                """,
                (dataset, session_date_et),
            ).fetchall()
            with vconn:
                if legacy_rows:
                    vconn.executemany(
                        """
                        INSERT INTO key_versions (dataset, record_key, version, content_hash)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(dataset, record_key) DO UPDATE SET
                            version = CASE WHEN excluded.version >= key_versions.version THEN excluded.version ELSE key_versions.version END,
                            content_hash = CASE WHEN excluded.version >= key_versions.version THEN excluded.content_hash ELSE key_versions.content_hash END
                        """,
                        [(dataset, str(r["record_key"]), int(r["version"]), str(r["content_hash"])) for r in legacy_rows],
                    )
                vconn.execute("INSERT OR IGNORE INTO seeded_legacy (dataset) VALUES (?)", (dataset,))

        # 3) Sync EVERY unsynced COMPLETE/RECOVERED_COMPLETE chunk shard regardless of rowid order
        already_synced = {
            str(r[0])
            for r in vconn.execute(
                "SELECT shard_id FROM synced_shards WHERE dataset = ?",
                (dataset,),
            ).fetchall()
        }
        all_chunks = self.conn.execute(
            """
            SELECT shard_id, rel_path, sha256, record_count,
                   COALESCE(storage_format, 'jsonl.gz') AS storage_format
              FROM shards
             WHERE dataset = ? AND session_date_et = ?
               AND COALESCE(index_mode, 'record') = 'chunk'
               AND state IN ('COMPLETE', 'RECOVERED_COMPLETE')
             ORDER BY rowid ASC
            """,
            (dataset, session_date_et),
        ).fetchall()
        for ch in all_chunks:
            sid = str(ch["shard_id"])
            path = self.root_dir / str(ch["rel_path"])
            if not path.is_file():
                prefix = f"Missing COMPLETE chunk shard (synced={sid})" if sid in already_synced else "Missing COMPLETE chunk shard during version sync"
                raise ResearchArchiveError(f"{prefix}: {path}")
            if sid in already_synced:
                continue
            try:
                envs, _st_size, _verify_meta = verify_and_read_shard(
                    self.root_dir,
                    ch,
                    require_sha256=not self.allow_unverified_legacy_shards,
                )
            except (OSError, EOFError, ValueError, gzip.BadGzipFile, ResearchArchiveError) as exc:
                raise ResearchArchiveError(f"Corrupt or unverified COMPLETE chunk shard during version sync ({sid}): {exc}") from exc
            with vconn:
                if envs:
                    vconn.executemany(
                        """
                        INSERT INTO key_versions (dataset, record_key, version, content_hash)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(dataset, record_key) DO UPDATE SET
                            version = CASE WHEN excluded.version >= key_versions.version THEN excluded.version ELSE key_versions.version END,
                            content_hash = CASE WHEN excluded.version >= key_versions.version THEN excluded.content_hash ELSE key_versions.content_hash END
                        """,
                        [
                            (dataset, str(e["record_key"]), int(e["version"]), str(e["content_hash"]))
                            for e in envs
                        ],
                    )
                vconn.execute(
                    "INSERT OR IGNORE INTO synced_shards (shard_id, dataset) VALUES (?, ?)",
                    (sid, dataset),
                )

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
                shard_id = _strip_tmp_shard_id(name)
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
                index_mode = str(row.get("index_mode") or "record").lower()
                storage_fmt = str(row.get("storage_format") or "jsonl.gz").lower()

                if index_mode == "chunk":
                    sd = str(row["session_date_et"])
                    ds = str(row["dataset"])
                    with self._hold_session_version_lock(sd):
                        try:
                            outcome = self._recover_writing_chunk_shard_locked(row, now_dt=now_dt)
                        except ResearchArchiveError:
                            # Mark corrupt chunk ABORTED only if unreadable during explicit orphan recovery
                            with self.conn:
                                self.conn.execute(
                                    "UPDATE shards SET state = 'ABORTED', lease_expires_at_utc = NULL, finalized_at_utc = ? WHERE shard_id = ?",
                                    (ts, shard_id),
                                )
                                self.conn.execute("DELETE FROM shard_tickers WHERE shard_id = ?", (shard_id,))
                            aborted_shards.append(shard_id)
                            continue
                        if outcome == "LOCKED":
                            if shard_id not in skipped_active_locks:
                                skipped_active_locks.append(shard_id)
                        elif outcome == "COMPLETE":
                            vconn = self._open_session_version_db(sd)
                            try:
                                self._sync_session_versions_locked(vconn, ds, sd, now_dt=now_dt)
                            finally:
                                vconn.close()
                            recovered_complete.append(shard_id)
                        else:
                            aborted_shards.append(shard_id)
                    continue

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

        tap_recovery = self.recover_incomplete_taps(now=now)
        return {
            "quarantined_tmp": quarantined_tmp,
            "recovered_complete": recovered_complete,
            "aborted_shards": aborted_shards,
            "skipped_active_locks": skipped_active_locks,
            "incomplete_taps": tap_recovery,
            "lease_grace_seconds": lease_grace_seconds,
            "checked_at_utc": ts,
        }

    def recover_incomplete_taps(self, *, now: datetime | None = None) -> dict[str, int]:
        """Convert dead/timed-out `tap_active_*.json` markers into explicit UNCLEAN_SHUTDOWN gaps."""
        locks_dir = self.root_dir / "locks"
        if self.read_only or not locks_dir.is_dir():
            return {"recovered_markers": 0, "gaps_recorded": 0}
        ts_now = _iso_utc(now)
        recovered_markers = 0
        gaps_recorded = 0
        for marker_path in sorted(locks_dir.glob("tap_active_*.json")):
            try:
                meta = json.loads(marker_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(meta, dict):
                continue
            pid = meta.get("pid")
            status = str(meta.get("status") or "ACTIVE")
            is_dead = False
            if isinstance(pid, int) and pid > 0:
                if pid == os.getpid():
                    is_dead = status == "CLOSE_TIMEOUT"
                else:
                    try:
                        os.kill(pid, 0)
                        is_dead = status == "CLOSE_TIMEOUT"
                    except ProcessLookupError:
                        is_dead = True
                    except PermissionError:
                        is_dead = False
            else:
                is_dead = True
            if not is_dead:
                continue

            started = _normalize_utc_iso(meta.get("started_at_utc"), now)
            if status == "CLOSE_TIMEOUT":
                raw_end = meta.get("closed_at_utc") or meta.get("last_activity_utc") or ts_now
                ended = _normalize_utc_iso(raw_end, now)
                if meta.get("last_activity_utc"):
                    ended = max(ended, _normalize_utc_iso(meta.get("last_activity_utc"), now))
            else:
                # Dead ACTIVE crash marker: cover tail conservatively past last_activity_utc.
                last_act = _normalize_utc_iso(meta.get("last_activity_utc"), now) if meta.get("last_activity_utc") else started
                ended = max(last_act, ts_now)
            if ended < started:
                ended = started
            sessions = meta.get("sessions")
            notes = f"unclean_tap_shutdown_unknown_tail_interval;status={status};pid={pid}"
            if isinstance(sessions, dict) and sessions:
                for sd, ds_list in sorted(sessions.items()):
                    datasets = ds_list if isinstance(ds_list, list) and ds_list else ["*"]
                    eff_end = ended
                    if status != "CLOSE_TIMEOUT" and re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(sd)):
                        try:
                            sd_date = date.fromisoformat(str(sd))
                            now_et_date = _utc_now(now).astimezone(ET).date()
                            if sd_date < now_et_date:
                                cap_utc = datetime.combine(sd_date, dtime(23, 59, 59, 999999), tzinfo=ET).astimezone(UTC).isoformat()
                                eff_end = min(ended, max(started, cap_utc))
                        except ValueError:
                            pass
                    for ds in datasets:
                        self.record_gap(
                            gap_id=f"unclean_shutdown:{ds}:{sd}:{marker_path.stem}",
                            session_date_et=str(sd),
                            dataset=str(ds),
                            ticker="*",
                            gap_kind="UNCLEAN_SHUTDOWN",
                            window_start_utc=started,
                            window_end_utc=eff_end,
                            status="OPEN",
                            notes=notes,
                            now=now,
                        )
                        gaps_recorded += 1
            else:
                started_dt = _parse_iso_dt(started)
                sd = started_dt.astimezone(ET).date().isoformat() if started_dt else "UNKNOWN"
                self.record_gap(
                    gap_id=f"unclean_shutdown:*:{sd}:{marker_path.stem}",
                    session_date_et=sd,
                    dataset="*",
                    ticker="*",
                    gap_kind="UNCLEAN_SHUTDOWN",
                    window_start_utc=started,
                    window_end_utc=ended,
                    status="OPEN",
                    notes=notes,
                    now=now,
                )
                gaps_recorded += 1
            try:
                marker_path.unlink(missing_ok=True)
            except OSError:
                pass
            recovered_markers += 1
        return {"recovered_markers": recovered_markers, "gaps_recorded": gaps_recorded}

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

        tier1_items: dict[tuple[str, str], list[dict[str, Any]]] = {}
        tier2_items: list[dict[str, Any]] = []
        for raw in items:
            dataset = _sanitize_segment(str(raw["dataset"]))
            if dataset in HIGH_FREQ_STREAM_DATASETS:
                session_date_et = _sanitize_segment(str(raw["session_date_et"]))
                tier1_items.setdefault((dataset, session_date_et), []).append(raw)
            else:
                tier2_items.append(raw)

        # Tier 1: lossless chunked high-freq stream writes with per-session version sidecar (ZERO rows in `records`).
        with self._lock:
            for (dataset, session_date_et), raw_batch in tier1_items.items():
                with self._hold_session_version_lock(session_date_et):
                    vconn = self._open_session_version_db(session_date_et)
                    try:
                        self._sync_session_versions_locked(vconn, dataset, session_date_et)
                        latest_cache: dict[str, tuple[int, str]] = {}
                        envs: list[dict[str, Any]] = []
                        version_updates: list[tuple[str, str, int, str]] = []
                        for raw in raw_batch:
                            record_key = str(raw["record_key"]).strip()
                            if not record_key:
                                raise ResearchArchiveError("record_key must be non-empty")
                            ticker = _sanitize_segment(str(raw.get("ticker") or "UNKNOWN").upper())
                            payload = raw["payload"]
                            c_hash = _content_hash(payload)

                            if record_key in latest_cache:
                                prev_ver, prev_hash = latest_cache[record_key]
                            else:
                                vrow = vconn.execute(
                                    "SELECT version, content_hash FROM key_versions WHERE dataset = ? AND record_key = ?",
                                    (dataset, record_key),
                                ).fetchone()
                                prev_ver = int(vrow[0]) if vrow is not None else 0
                                prev_hash = str(vrow[1]) if vrow is not None else ""

                            if prev_ver > 0 and prev_hash == c_hash:
                                stats["duplicates_skipped"] += 1
                                latest_cache[record_key] = (prev_ver, prev_hash)
                                continue

                            version = prev_ver + 1
                            revision_type = "INITIAL" if version == 1 else "REVISION"
                            latest_cache[record_key] = (version, c_hash)
                            version_updates.append((dataset, record_key, version, c_hash))

                            event_dt = _parse_iso_dt(raw.get("event_at_utc")) or now_dt
                            recv_dt = _parse_iso_dt(raw.get("received_at_utc")) or now_dt
                            metadata = dict(raw.get("metadata") or {})
                            record_uid = f"{uuid.uuid4().hex}"
                            envs.append({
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
                            })

                        if not envs:
                            continue

                        fmt = self.chunk_format
                        ext = format_extension(fmt)
                        shard_id = f"{dataset}_{session_date_et}_chunk_{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
                        rel_dir = Path("shards") / dataset / session_date_et / "_chunks"
                        abs_dir = self.root_dir / rel_dir
                        abs_dir.mkdir(parents=True, exist_ok=True)
                        rel_path = rel_dir / f"{shard_id}{ext}"
                        final_path = self.root_dir / rel_path
                        tmp_path = abs_dir / f"{shard_id}{ext}.tmp"

                        min_ev = min(e["event_at_utc"] for e in envs)
                        max_ev = max(e["event_at_utc"] for e in envs)
                        min_rc = min(e["received_at_utc"] for e in envs)
                        max_rc = max(e["received_at_utc"] for e in envs)
                        tk_stats = _summarize_shard_tickers(envs)
                        shard_tk = tk_stats[0][0] if len(tk_stats) == 1 else "*"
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
                                        owner_pid, lease_expires_at_utc, lock_rel_path,
                                        storage_format, index_mode, min_received_at_utc, max_received_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, 'WRITING', 0, ?, ?, NULL, 0, ?, NULL, ?, ?, ?, ?, 'chunk', ?, ?)
                                    """,
                                    (
                                        shard_id, dataset, session_date_et, shard_tk, str(rel_path),
                                        min_ev, max_ev, now_iso, os.getpid(), lease_exp, lock_rel,
                                        fmt, min_rc, max_rc,
                                    ),
                                )
                            write_chunk_envelopes(tmp_path, envs, fmt)
                            with tmp_path.open("rb") as fh:
                                os.fsync(fh.fileno())
                            os.replace(str(tmp_path), str(final_path))
                            _fsync_dir(abs_dir)

                            sha = _file_sha256(final_path)
                            bsize = final_path.stat().st_size

                            with self.conn:
                                self.conn.executemany(
                                    """
                                    INSERT OR REPLACE INTO shard_tickers (
                                        shard_id, dataset, session_date_et, ticker, record_count,
                                        min_event_at_utc, max_event_at_utc, min_received_at_utc, max_received_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    [
                                        (shard_id, dataset, session_date_et, tk, cnt, mn_e, mx_e, mn_r, mx_r)
                                        for tk, cnt, mn_e, mx_e, mn_r, mx_r in tk_stats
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

                        # Commit sidecar versions strictly AFTER shard is COMPLETE (crash-safe)
                        with vconn:
                            vconn.executemany(
                                """
                                INSERT INTO key_versions (dataset, record_key, version, content_hash)
                                VALUES (?, ?, ?, ?)
                                ON CONFLICT(dataset, record_key) DO UPDATE SET
                                    version = CASE WHEN excluded.version >= key_versions.version THEN excluded.version ELSE key_versions.version END,
                                    content_hash = CASE WHEN excluded.version >= key_versions.version THEN excluded.content_hash ELSE key_versions.content_hash END
                                """,
                                version_updates,
                            )
                            vconn.execute(
                                "INSERT OR IGNORE INTO synced_shards (shard_id, dataset) VALUES (?, ?)",
                                (shard_id, dataset),
                            )

                        stats["shards_created"] += 1
                        for env in envs:
                            if env["revision_type"] == "INITIAL":
                                stats["written_initial"] += 1
                            else:
                                stats["written_revision"] += 1
                    finally:
                        vconn.close()

            if not tier2_items:
                return stats

            grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
            latest_cache = {}
            for raw in tier2_items:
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
        """Read archived envelopes from both legacy record-indexed and Tier 1 chunk-indexed shards."""
        clauses = ["r.dataset = ?", "s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')"]
        params: list[Any] = [dataset]
        if session_date_et is not None:
            clauses.append("r.session_date_et = ?")
            params.append(session_date_et)
        if ticker is not None:
            clauses.append("r.ticker = ?")
            params.append(ticker.upper())
        where_sql = " AND ".join(clauses)
        sql = f"""
            SELECT r.record_key, r.version, s.rel_path, r.line_index
              FROM records r
              JOIN shards s ON s.shard_id = r.shard_id
             WHERE {where_sql}
             ORDER BY r.event_at_utc ASC, r.received_at_utc ASC, r.version ASC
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

        # Also read any chunk-indexed shards (if migrated schema columns exist)
        shard_cols = {str(r[1]) for r in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
        if "index_mode" in shard_cols:
            tbls = {str(r[0]) for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            want_tk = ticker.upper() if ticker is not None else None
            if want_tk is not None and "shard_tickers" in tbls:
                c_clauses = [
                    "s.dataset = ?",
                    "s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                    "COALESCE(s.index_mode, 'record') = 'chunk'",
                    "st.ticker = ?",
                ]
                c_params: list[Any] = [dataset, want_tk]
                if session_date_et is not None:
                    c_clauses.append("s.session_date_et = ?")
                    c_params.append(session_date_et)
                chunk_rows = self.conn.execute(
                    f"""
                    SELECT DISTINCT s.rel_path, COALESCE(s.storage_format, 'jsonl.gz') AS storage_format
                      FROM shards s
                      JOIN shard_tickers st ON st.shard_id = s.shard_id
                     WHERE {' AND '.join(c_clauses)}
                     ORDER BY s.min_event_at_utc ASC, s.shard_id ASC
                    """,
                    c_params,
                ).fetchall()
            else:
                c_clauses = [
                    "dataset = ?",
                    "state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                    "COALESCE(index_mode, 'record') = 'chunk'",
                ]
                c_params = [dataset]
                if session_date_et is not None:
                    c_clauses.append("session_date_et = ?")
                    c_params.append(session_date_et)
                if want_tk is not None:
                    c_clauses.append("ticker IN (?, '*')")
                    c_params.append(want_tk)
                chunk_rows = self.conn.execute(
                    f"""
                    SELECT rel_path, COALESCE(storage_format, 'jsonl.gz') AS storage_format
                      FROM shards
                     WHERE {' AND '.join(c_clauses)}
                     ORDER BY min_event_at_utc ASC, shard_id ASC
                    """,
                    c_params,
                ).fetchall()
            for crow in chunk_rows:
                path = self.root_dir / str(crow["rel_path"])
                if not path.is_file():
                    raise ResearchArchiveError(f"Missing COMPLETE chunk shard: {path}")
                out.extend(read_chunk_envelopes(path, str(crow["storage_format"]), ticker=want_tk))

        if latest_only:
            by_key: dict[str, tuple[int, dict[str, Any]]] = {}
            for env in out:
                rk = str(env.get("record_key") or "")
                ver = int(env.get("version") or 1)
                if rk not in by_key or ver >= by_key[rk][0]:
                    by_key[rk] = (ver, env)
            out = [pair[1] for pair in by_key.values()]
            out.sort(key=lambda e: (str(e.get("event_at_utc") or ""), str(e.get("record_key") or "")))
        else:
            out.sort(key=lambda e: (
                str(e.get("event_at_utc") or ""),
                str(e.get("received_at_utc") or ""),
                str(e.get("record_key") or ""),
                int(e.get("version") or 1),
            ))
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
        lost_count: int = 0,
        accumulate: bool = False,
        first_observed_utc: str | None = None,
        now: datetime | None = None,
    ) -> None:
        self.record_gaps_batch(
            [{
                "gap_id": gap_id,
                "session_date_et": session_date_et,
                "dataset": dataset,
                "ticker": ticker,
                "gap_kind": gap_kind,
                "window_start_utc": window_start_utc,
                "window_end_utc": window_end_utc,
                "status": status,
                "notes": notes,
                "lost_count": lost_count,
                "accumulate": accumulate,
                "first_observed_utc": first_observed_utc,
            }],
            now=now,
        )

    def record_gaps_batch(
        self,
        items: Sequence[dict[str, Any]],
        *,
        now: datetime | None = None,
    ) -> int:
        if not items:
            return 0
        ts = _iso_utc(now)
        with self._lock, self.conn:
            for item in items:
                gap_id = str(item["gap_id"])
                session_date_et = str(item["session_date_et"])
                dataset = str(item["dataset"])
                ticker = str(item["ticker"]).upper()
                gap_kind = str(item["gap_kind"])
                window_start_utc = _normalize_utc_iso(item["window_start_utc"], now)
                window_end_utc = _normalize_utc_iso(item["window_end_utc"], now)
                status = str(item.get("status") or "OPEN")
                notes = str(item.get("notes") or "")
                eff_lost = _extract_lost_count(notes, int(item.get("lost_count") or 0))
                accumulate = bool(item.get("accumulate", False))
                first_obs = _normalize_utc_iso(item.get("first_observed_utc"), now) if item.get("first_observed_utc") else ts
                if accumulate:
                    self.conn.execute(
                        """
                        INSERT INTO archive_gaps (
                            gap_id, session_date_et, dataset, ticker, gap_kind,
                            window_start_utc, window_end_utc, status, notes,
                            created_at_utc, updated_at_utc, lost_count, first_observed_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(gap_id) DO UPDATE SET
                            window_start_utc = MIN(archive_gaps.window_start_utc, excluded.window_start_utc),
                            window_end_utc = MAX(archive_gaps.window_end_utc, excluded.window_end_utc),
                            first_observed_utc = CASE
                                WHEN archive_gaps.first_observed_utc IS NULL THEN excluded.first_observed_utc
                                WHEN excluded.first_observed_utc < archive_gaps.first_observed_utc THEN excluded.first_observed_utc
                                ELSE archive_gaps.first_observed_utc
                            END,
                            status = excluded.status,
                            lost_count = archive_gaps.lost_count + excluded.lost_count,
                            notes = 'lost_count=' || (archive_gaps.lost_count + excluded.lost_count),
                            updated_at_utc = excluded.updated_at_utc
                        """,
                        (
                            gap_id,
                            session_date_et,
                            dataset,
                            ticker,
                            gap_kind,
                            window_start_utc,
                            window_end_utc,
                            status,
                            notes or (f"lost_count={eff_lost}" if eff_lost else ""),
                            ts,
                            ts,
                            eff_lost,
                            first_obs,
                        ),
                    )
                else:
                    self.conn.execute(
                        """
                        INSERT INTO archive_gaps (
                            gap_id, session_date_et, dataset, ticker, gap_kind,
                            window_start_utc, window_end_utc, status, notes,
                            created_at_utc, updated_at_utc, lost_count, first_observed_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(gap_id) DO UPDATE SET
                            window_start_utc = MIN(archive_gaps.window_start_utc, excluded.window_start_utc),
                            window_end_utc = MAX(archive_gaps.window_end_utc, excluded.window_end_utc),
                            first_observed_utc = CASE
                                WHEN archive_gaps.first_observed_utc IS NULL THEN excluded.first_observed_utc
                                WHEN excluded.first_observed_utc < archive_gaps.first_observed_utc THEN excluded.first_observed_utc
                                ELSE archive_gaps.first_observed_utc
                            END,
                            status = excluded.status,
                            lost_count = CASE WHEN excluded.lost_count > 0 THEN excluded.lost_count ELSE archive_gaps.lost_count END,
                            notes = excluded.notes,
                            updated_at_utc = excluded.updated_at_utc
                        """,
                        (
                            gap_id,
                            session_date_et,
                            dataset,
                            ticker,
                            gap_kind,
                            window_start_utc,
                            window_end_utc,
                            status,
                            notes,
                            ts,
                            ts,
                            eff_lost,
                            first_obs,
                        ),
                    )
        return len(items)

    def record_sampling_intervals_batch(
        self,
        items: Sequence[dict[str, Any]],
        *,
        now: datetime | None = None,
    ) -> int:
        if not items:
            return 0
        ts = _iso_utc(now)
        with self._lock, self.conn:
            for item in items:
                self.conn.execute(
                    """
                    INSERT INTO archive_sampling_intervals (
                        interval_id, session_date_et, dataset, ticker, sampling_kind,
                        heartbeat_seconds, window_start_utc, window_end_utc,
                        first_observed_utc, last_observed_utc, suppressed_count,
                        created_at_utc, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(interval_id) DO UPDATE SET
                        window_start_utc = MIN(archive_sampling_intervals.window_start_utc, excluded.window_start_utc),
                        window_end_utc = MAX(archive_sampling_intervals.window_end_utc, excluded.window_end_utc),
                        first_observed_utc = MIN(archive_sampling_intervals.first_observed_utc, excluded.first_observed_utc),
                        last_observed_utc = MAX(archive_sampling_intervals.last_observed_utc, excluded.last_observed_utc),
                        suppressed_count = archive_sampling_intervals.suppressed_count + excluded.suppressed_count,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (
                        str(item["interval_id"]),
                        str(item["session_date_et"]),
                        str(item["dataset"]),
                        str(item["ticker"]).upper(),
                        str(item.get("sampling_kind") or "QUOTE_COALESCE_1S"),
                        float(item.get("heartbeat_seconds") or 1.0),
                        _normalize_utc_iso(item["window_start_utc"], now),
                        _normalize_utc_iso(item["window_end_utc"], now),
                        _normalize_utc_iso(item.get("first_observed_utc"), now) if item.get("first_observed_utc") else ts,
                        _normalize_utc_iso(item.get("last_observed_utc"), now) if item.get("last_observed_utc") else ts,
                        int(item.get("suppressed_count") or 0),
                        ts,
                        ts,
                    ),
                )
        return len(items)

    def _dir_size_bytes(self, path: Path) -> int:
        if not path.exists():
            return 0
        if path.is_file():
            try:
                return int(path.stat().st_size)
            except OSError:
                return 0
        total = 0
        for root, _dirs, files in os.walk(path):
            for fn in files:
                try:
                    total += int((Path(root) / fn).stat().st_size)
                except OSError:
                    continue
        return total

    def _sqlite_family_bytes(self, db_path: Path) -> int:
        total = 0
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{db_path}{suffix}")
            if p.is_file():
                try:
                    total += int(p.stat().st_size)
                except OSError:
                    continue
        return total

    def _alive_marker_sessions(self) -> dict[str, list[dict[str, Any]]]:
        """Return `{session_date_et: [marker_info, ...]}` for alive tap markers."""
        active: dict[str, list[dict[str, Any]]] = {}
        if not self.locks_dir.is_dir():
            return active
        for mp in sorted(self.locks_dir.glob("tap_active_*.json")):
            try:
                doc = json.loads(mp.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            pid = doc.get("pid")
            status = str(doc.get("status") or "")
            if status != "ACTIVE" or not isinstance(pid, int) or pid <= 0:
                continue
            alive = False
            if pid == os.getpid():
                alive = True
            else:
                try:
                    os.kill(pid, 0)
                    alive = True
                except ProcessLookupError:
                    alive = False
                except PermissionError:
                    alive = True
            if not alive:
                continue
            sessions = doc.get("sessions") or {}
            if isinstance(sessions, dict):
                for sd in sessions.keys():
                    active.setdefault(str(sd), []).append({"marker": mp.name, "pid": pid})
        return active

    def storage_report(
        self,
        *,
        warn_free_gib: float = 60.0,
        critical_free_gib: float = 25.0,
        include_parent_state: bool = True,
    ) -> dict[str, Any]:
        """Return disk usage breakdown across shards, session_versions, index, gaps, and auxiliary state DBs."""
        usage = shutil.disk_usage(self.root_dir)
        free_gib = usage.free / (1024 ** 3)
        total_gib = usage.total / (1024 ** 3)
        if free_gib < critical_free_gib:
            status = "CRITICAL"
        elif free_gib < warn_free_gib:
            status = "WARN"
        else:
            status = "OK"

        shards_dir = self.root_dir / "shards"
        shards_by_dataset: dict[str, int] = {}
        if shards_dir.is_dir():
            for child in sorted(shards_dir.iterdir()):
                if child.is_dir():
                    shards_by_dataset[child.name] = self._dir_size_bytes(child)

        session_versions_by_day: dict[str, int] = {}
        if self.session_versions_dir.is_dir():
            for p in sorted(self.session_versions_dir.glob("*.sqlite3")):
                session_versions_by_day[p.stem] = self._sqlite_family_bytes(p)

        index_bytes = self._sqlite_family_bytes(self.index_path)
        gap_chunks_bytes = self._dir_size_bytes(self.root_dir / "gap_chunks")
        flow_dir = self.root_dir / "flow_files"
        flow_bytes = self._dir_size_bytes(flow_dir)
        flow_days = {}
        stale_flow_days = []
        missing_flow_days = []
        locks_bytes = self._dir_size_bytes(self.locks_dir)
        shards_total_bytes = sum(shards_by_dataset.values())
        sv_total_bytes = sum(session_versions_by_day.values())

        recent_days_by_dataset: dict[str, dict[str, dict[str, Any]]] = {}
        row_counts: dict[str, int] = {}
        with _open_sqlite_ro(self.index_path) as ro:
            if ro is not None:
                tbls = _safe_table_names(ro)
                if "flow_files" in tbls:
                    from flow_file_archive import check_current
                    for item in ro.execute("SELECT * FROM flow_files ORDER BY session_date_et"):
                        day = item["session_date_et"]
                        flow_days[day] = {"rows": item["record_count"], "bytes": item["byte_size"]}
                        try:
                            check_current(self.root_dir, item)
                        except (OSError, ValueError, KeyError, TypeError, OverflowError):
                            if (flow_dir / (day + ".parquet")).is_file():
                                stale_flow_days.append(day)
                            else:
                                missing_flow_days.append(day)
                    row_counts["flow_files"] = len(flow_days)
                for tbl in ("shards", "shard_tickers", "archive_gaps", "archive_gap_chunks", "records"):
                    if tbl in tbls:
                        try:
                            row_counts[tbl] = int(ro.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                        except sqlite3.Error:
                            continue
                if "shards" in tbls:
                    try:
                        rows = ro.execute(
                            """
                            SELECT session_date_et, dataset, COUNT(*) AS n_shards,
                                   COALESCE(SUM(record_count), 0) AS n_recs,
                                   COALESCE(SUM(byte_size), 0) AS n_bytes
                            FROM shards
                            WHERE state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                              AND session_date_et >= (
                                  SELECT COALESCE(MIN(d), '') FROM (
                                      SELECT DISTINCT session_date_et AS d FROM shards
                                      ORDER BY d DESC LIMIT 7
                                  )
                              )
                            GROUP BY session_date_et, dataset
                            ORDER BY session_date_et DESC, n_bytes DESC
                            """
                        ).fetchall()
                        for r in rows:
                            sd = str(r[0])
                            ds = str(r[1])
                            recent_days_by_dataset.setdefault(sd, {})[ds] = {
                                "shards": int(r[2]),
                                "records": int(r[3]),
                                "bytes": int(r[4]),
                                "mib": round(int(r[4]) / (1024 ** 2), 2),
                            }
                    except sqlite3.Error:
                        pass

        aux_state_bytes: dict[str, int] = {}
        parent = self.root_dir.parent
        if include_parent_state and parent.name == "state":
            for name in (
                "gex_buyer_snapshots.sqlite3",
                "shared_heatmap_cache.sqlite3",
                "spx_tail_observer.sqlite3",
                "spx_radar.sqlite3",
                "spx_pulse_desk.sqlite3",
                "market_monitor.sqlite3",
                ".pack-1221",
            ):
                target = parent / name
                if target.exists():
                    aux_state_bytes[name] = (
                        self._sqlite_family_bytes(target) if target.is_file() and name.endswith(".sqlite3")
                        else self._dir_size_bytes(target)
                    )
            for name in ("spx_tail_observer.sqlite3", "spx_radar.sqlite3"):
                target = self.root_dir / name
                if target.exists():
                    aux_state_bytes[f"research/{name}"] = self._sqlite_family_bytes(target)

        return {
            "checked_at_utc": _iso_utc(),
            "root_dir": str(self.root_dir),
            "status": status,
            "disk_free_gib": round(free_gib, 2),
            "disk_total_gib": round(total_gib, 2),
            "warn_free_gib": float(warn_free_gib),
            "critical_free_gib": float(critical_free_gib),
            "research_totals_gib": {
                "shards": round(shards_total_bytes / (1024 ** 3), 3),
                "session_versions": round(sv_total_bytes / (1024 ** 3), 3),
                "index_sqlite3": round(index_bytes / (1024 ** 3), 3),
                "gap_chunks": round(gap_chunks_bytes / (1024 ** 3), 3),
                "flow_files": round(flow_bytes / (1024 ** 3), 3),
                "locks": round(locks_bytes / (1024 ** 3), 3),
                "subtotal": round(
                    (shards_total_bytes + sv_total_bytes + index_bytes + gap_chunks_bytes + locks_bytes
                     + flow_bytes) / (1024 ** 3),
                    3,
                ),
            },
            "shards_by_dataset_mib": {
                k: round(v / (1024 ** 2), 2) for k, v in sorted(shards_by_dataset.items(), key=lambda kv: -kv[1])
            },
            "session_versions_by_day_mib": {
                k: round(v / (1024 ** 2), 2) for k, v in sorted(session_versions_by_day.items())
            },
            "index_row_counts": row_counts,
            "flow_files": {
                "indexed_days": flow_days,
                "indexed_rows": sum(d["rows"] for d in flow_days.values()),
                "unindexed_files": sorted(p.name for p in flow_dir.glob("*.parquet") if p.stem not in flow_days),
                "missing_files": missing_flow_days,
                "stale_files": stale_flow_days,
            },
            "recent_days_by_dataset": recent_days_by_dataset,
            "aux_state_mib": {
                k: round(v / (1024 ** 2), 2) for k, v in sorted(aux_state_bytes.items(), key=lambda kv: -kv[1])
            },
        }

    def _inspect_tap_markers_for_prune(self) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
        """Inspect all `tap_active_*.json` markers fail-closed for prune safety.

        Returns `(by_session, global_blockers)`.
        """
        by_session: dict[str, list[dict[str, Any]]] = {}
        global_blockers: list[dict[str, Any]] = []
        if not self.locks_dir.is_dir():
            return by_session, global_blockers
        for mp in sorted(self.locks_dir.glob("tap_active_*.json")):
            try:
                doc = json.loads(mp.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, ValueError):
                global_blockers.append({"marker": mp.name, "reason": "corrupt_tap_marker"})
                continue
            if not isinstance(doc, dict):
                global_blockers.append({"marker": mp.name, "reason": "corrupt_tap_marker"})
                continue
            pid = doc.get("pid")
            status = str(doc.get("status") or "").strip().upper()
            sessions = doc.get("sessions")
            session_keys = [str(sd) for sd in sessions.keys()] if isinstance(sessions, dict) and sessions else []

            blocker_reason: str | None = None
            if status == "CLOSE_TIMEOUT":
                blocker_reason = "close_timeout_tap_marker"
            elif status == "ACTIVE":
                alive = False
                if isinstance(pid, int) and pid > 0:
                    if pid == os.getpid():
                        alive = True
                    else:
                        try:
                            os.kill(pid, 0)
                            alive = True
                        except ProcessLookupError:
                            alive = False
                        except PermissionError:
                            alive = True
                else:
                    blocker_reason = "corrupt_tap_marker"
                if blocker_reason is None:
                    blocker_reason = "active_tap_marker" if alive else "unrecovered_dead_tap_marker"
            else:
                blocker_reason = "unresolved_tap_marker"

            info = {"marker": mp.name, "pid": pid, "status": status, "reason": blocker_reason}
            if session_keys:
                for sd in session_keys:
                    by_session.setdefault(sd, []).append(info)
            else:
                global_blockers.append(info)
        return by_session, global_blockers

    def _stage_and_delete_sqlite_family(self, db_path: Path, day: str) -> None:
        """Crash-safe per-day removal: manifest + fsync inside `.pruning/<day>/`, move, fsync, unlink.

        Never touches any other day's staging directory or unknown files.
        """
        sv_dir = self.session_versions_dir
        if sv_dir.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked session_versions dir: {sv_dir}")
        staging_root = sv_dir / ".pruning"
        if staging_root.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked pruning staging root: {staging_root}")
        day_dir = staging_root / day
        if day_dir.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked pruning staging dir: {day_dir}")
        files_to_move: list[Path] = []
        for suffix in ("", "-wal", "-shm"):
            src = Path(f"{db_path}{suffix}")
            if src.is_symlink():
                raise ResearchArchiveError(f"Refusing symlinked SQLite file: {src}")
            if src.exists():
                files_to_move.append(src)
        allowed_names = {f"{day}.sqlite3", f"{day}.sqlite3-wal", f"{day}.sqlite3-shm", "manifest.json"}
        if day_dir.is_dir():
            for existing in day_dir.iterdir():
                if existing.is_symlink() or existing.name not in allowed_names:
                    raise ResearchArchiveError(f"Unexpected entry in pruning staging dir {day_dir}: {existing.name}")
        day_dir.mkdir(parents=True, exist_ok=True)
        manifest_path = day_dir / "manifest.json"
        manifest_doc = {
            "day": day,
            "state": "DELETING",
            "files": [p.name for p in files_to_move],
            "started_at_utc": _iso_utc(),
        }
        tmp_manifest = day_dir / "manifest.json.tmp"
        tmp_manifest.write_text(json.dumps(manifest_doc, sort_keys=True), encoding="utf-8")
        with tmp_manifest.open("rb") as fh:
            os.fsync(fh.fileno())
        os.replace(str(tmp_manifest), str(manifest_path))
        _fsync_dir(day_dir)

        moved: list[Path] = []
        for src in files_to_move:
            dst = day_dir / src.name
            os.replace(str(src), str(dst))
            moved.append(dst)
        _fsync_dir(sv_dir)
        _fsync_dir(day_dir)
        for dst in moved:
            dst.unlink(missing_ok=True)
        manifest_path.unlink(missing_ok=True)
        try:
            day_dir.rmdir()
        except OSError:
            pass
        try:
            staging_root.rmdir()
        except OSError:
            pass

    def _check_index_for_prune(self) -> str | None:
        if not self.index_path.is_file() or getattr(self, "_missing_index_with_existing_sidecars", False):
            return "missing_index_db"
        try:
            tbls = {
                str(r[0])
                for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            required = {"shards", "shard_tickers", "records"}
            if not required <= tbls:
                return "incomplete_index_schema"
            qc = self.conn.execute("PRAGMA quick_check(1)").fetchone()
            if qc is None or str(qc[0]).lower() != "ok":
                return "corrupt_index_db"
        except sqlite3.Error:
            return "corrupt_index_db"
        return None

    def _superseded_has_verified_lineage(
        self,
        *,
        shard_id: str,
        dataset: str,
        day: str,
        valid_ids: set[str],
        replacements_by_old: dict[str, list[str]],
    ) -> bool:
        """Return True iff `shard_id` maps through explicit `shard_replacements` to >=1 valid chunk."""
        targets = replacements_by_old.get(shard_id)
        if not targets:
            return False
        seen: set[str] = {shard_id}
        stack = list(targets)
        found_valid = False
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            if cur in valid_ids:
                found_valid = True
                continue
            nxt = replacements_by_old.get(cur)
            if nxt:
                stack.extend(nxt)
            else:
                return False
        return found_valid

    def _inspect_day_prune_eligibility(
        self,
        *,
        db_path: Path,
        day: str,
        size_bytes: int,
        today_et: str,
        verify_shards: bool,
        max_equivalence_keys: int = 250_000,
    ) -> dict[str, Any]:
        """Single shared eligibility evaluator for both dry-run preview and locked apply."""
        if day >= today_et:
            return {"eligible": False, "day": day, "reason": "session_not_closed", "bytes": size_bytes}
        if self.session_versions_dir.is_symlink():
            return {"eligible": False, "day": day, "reason": "symlink_not_allowed", "bytes": size_bytes}
        for sfx in ("", "-wal", "-shm"):
            fp = Path(f"{db_path}{sfx}")
            if fp.is_symlink():
                return {"eligible": False, "day": day, "reason": "symlink_not_allowed", "bytes": size_bytes}

        marker_by_day, global_markers = self._inspect_tap_markers_for_prune()
        if global_markers:
            return {
                "eligible": False,
                "day": day,
                "reason": str(global_markers[0]["reason"]),
                "markers": global_markers,
                "bytes": size_bytes,
            }
        if day in marker_by_day:
            return {
                "eligible": False,
                "day": day,
                "reason": str(marker_by_day[day][0]["reason"]),
                "markers": marker_by_day[day],
                "bytes": size_bytes,
            }

        writing_cnt = int(
            self.conn.execute(
                "SELECT COUNT(*) FROM shards WHERE session_date_et = ? AND state = 'WRITING'",
                (day,),
            ).fetchone()[0]
        )
        if writing_cnt > 0:
            return {
                "eligible": False,
                "day": day,
                "reason": "writing_shards_present",
                "writing_count": writing_cnt,
                "bytes": size_bytes,
            }

        # Inspect sidecar read-only to cross-check key_versions & synced_shards against index.sqlite3
        sv_key_count = 0
        sv_datasets: set[str] = set()
        sv_synced: set[tuple[str, str]] = set()
        sv_key_map: dict[tuple[str, str], tuple[int, str]] | None = None
        try:
            sv_conn = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
            try:
                sv_tbls = {
                    str(r[0])
                    for r in sv_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                if not ({"key_versions", "synced_shards"} <= sv_tbls):
                    return {"eligible": False, "day": day, "reason": "corrupt_session_version_db", "bytes": size_bytes}
                sv_key_count = int(sv_conn.execute("SELECT COUNT(*) FROM key_versions").fetchone()[0])
                sv_datasets = {
                    str(r[0]) for r in sv_conn.execute("SELECT DISTINCT dataset FROM key_versions").fetchall()
                }
                sv_synced = {
                    (str(r[0]), str(r[1]))
                    for r in sv_conn.execute("SELECT shard_id, dataset FROM synced_shards").fetchall()
                }
                if verify_shards:
                    if sv_key_count > max_equivalence_keys:
                        return {
                            "eligible": False,
                            "day": day,
                            "reason": "equivalence_check_exceeded_limit",
                            "key_versions": sv_key_count,
                            "max_equivalence_keys": max_equivalence_keys,
                            "bytes": size_bytes,
                        }
                    sv_key_map = {
                        (str(r[0]), str(r[1])): (int(r[2]), str(r[3]))
                        for r in sv_conn.execute("SELECT dataset, record_key, version, content_hash FROM key_versions").fetchall()
                    }
            finally:
                sv_conn.close()
        except (sqlite3.Error, OSError):
            return {"eligible": False, "day": day, "reason": "corrupt_session_version_db", "bytes": size_bytes}

        all_chunk_rows = self.conn.execute(
            """
            SELECT shard_id, dataset, rel_path, sha256, record_count, state,
                   COALESCE(storage_format, 'jsonl.gz') AS storage_format
              FROM shards
             WHERE session_date_et = ?
               AND COALESCE(index_mode, 'record') = 'chunk'
            """,
            (day,),
        ).fetchall()
        all_indexed_chunks: dict[tuple[str, str], str] = {}
        valid_chunks: list[sqlite3.Row] = []
        valid_chunk_datasets: set[str] = set()
        valid_chunk_ids_by_ds: dict[str, set[str]] = {}
        for r in all_chunk_rows:
            sid = str(r["shard_id"])
            ds = str(r["dataset"])
            st = str(r["state"] or "")
            all_indexed_chunks[(sid, ds)] = st
            if st in ("COMPLETE", "RECOVERED_COMPLETE"):
                valid_chunks.append(r)
                valid_chunk_datasets.add(ds)
                valid_chunk_ids_by_ds.setdefault(ds, set()).add(sid)

        legacy_record_datasets = {
            str(r[0])
            for r in self.conn.execute(
                "SELECT DISTINCT dataset FROM records WHERE session_date_et = ?",
                (day,),
            ).fetchall()
        }

        if sv_key_count > 0 and not all_indexed_chunks and not (sv_datasets <= legacy_record_datasets):
            return {
                "eligible": False,
                "day": day,
                "reason": "empty_index_for_nonempty_version_db",
                "key_versions": sv_key_count,
                "bytes": size_bytes,
            }

        replacements_by_ds: dict[str, dict[str, list[str]]] = {}
        idx_tbls = {
            str(r[0])
            for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        if "shard_replacements" in idx_tbls:
            for old_id, new_id, r_ds in self.conn.execute(
                "SELECT old_shard_id, new_shard_id, dataset FROM shard_replacements WHERE session_date_et = ?",
                (day,),
            ).fetchall():
                replacements_by_ds.setdefault(str(r_ds), {}).setdefault(str(old_id), []).append(str(new_id))

        for sid, ds in sorted(sv_synced):
            st = all_indexed_chunks.get((sid, ds))
            if st is None or st not in ("COMPLETE", "RECOVERED_COMPLETE", "SUPERSEDED"):
                return {
                    "eligible": False,
                    "day": day,
                    "reason": "synced_shard_missing_in_index",
                    "shard_id": sid,
                    "dataset": ds,
                    "bytes": size_bytes,
                }
            if st == "SUPERSEDED":
                has_lineage = self._superseded_has_verified_lineage(
                    shard_id=sid,
                    dataset=ds,
                    day=day,
                    valid_ids=valid_chunk_ids_by_ds.get(ds, set()),
                    replacements_by_old=replacements_by_ds.get(ds, {}),
                )
                if not has_lineage:
                    return {
                        "eligible": False,
                        "day": day,
                        "reason": "superseded_without_verified_replacement",
                        "shard_id": sid,
                        "dataset": ds,
                        "bytes": size_bytes,
                    }

        if sv_key_count > 0 and not valid_chunks and not (sv_datasets <= legacy_record_datasets):
            return {
                "eligible": False,
                "day": day,
                "reason": "empty_index_for_nonempty_version_db",
                "key_versions": sv_key_count,
                "bytes": size_bytes,
            }

        for ds in sorted(sv_datasets):
            if ds not in valid_chunk_datasets and ds not in legacy_record_datasets:
                return {
                    "eligible": False,
                    "day": day,
                    "reason": "missing_dataset_shards_in_index",
                    "dataset": ds,
                    "bytes": size_bytes,
                }

        verified_shards = 0
        full_key_equiv_verified = False
        rebuilt_keys: dict[tuple[str, str], tuple[int, str]] | None = None
        if verify_shards:
            if sv_key_map is not None:
                rebuilt_keys = {}
                for ds in sorted(legacy_record_datasets & sv_datasets):
                    for r_key, r_ver, r_hash in self.conn.execute(
                        "SELECT record_key, version, content_hash FROM records WHERE dataset = ? AND session_date_et = ?",
                        (ds, day),
                    ).fetchall():
                        k = (ds, str(r_key))
                        cand = (int(r_ver), str(r_hash))
                        if k not in rebuilt_keys or cand[0] >= rebuilt_keys[k][0]:
                            rebuilt_keys[k] = cand

            for r in valid_chunks:
                shard_id = str(r["shard_id"])
                ds = str(r["dataset"])
                try:
                    loaded, _st_sz, _meta = verify_and_read_shard(self.root_dir, r, require_sha256=True)
                except ResearchArchiveError as exc:
                    msg = str(exc)
                    if "missing SHA-256" in msg or "invalid SHA-256" in msg:
                        reason = "missing_shard_sha256"
                    elif "SHA-256 mismatch" in msg:
                        reason = "shard_sha256_mismatch"
                    elif "record_count mismatch" in msg:
                        reason = "shard_record_count_mismatch"
                    elif "missing" in msg or "escapes" in msg:
                        reason = "missing_shard_file"
                    else:
                        reason = "corrupt_shard_file"
                    return {"eligible": False, "day": day, "reason": reason, "shard_id": shard_id, "bytes": size_bytes}
                if rebuilt_keys is not None and ds in sv_datasets:
                    for env in loaded:
                        k = (ds, str(env["record_key"]))
                        cand = (int(env["version"]), str(env["content_hash"]))
                        if k not in rebuilt_keys or cand[0] >= rebuilt_keys[k][0]:
                            rebuilt_keys[k] = cand
                verified_shards += 1

            if sv_key_map is not None and rebuilt_keys is not None:
                if rebuilt_keys != sv_key_map:
                    return {
                        "eligible": False,
                        "day": day,
                        "reason": "rebuild_equivalence_mismatch",
                        "bytes": size_bytes,
                    }
                full_key_equiv_verified = True

        return {
            "eligible": True,
            "day": day,
            "bytes": size_bytes,
            "mib": round(size_bytes / (1024 ** 2), 2),
            "verified_shards": verified_shards if verify_shards else None,
            "full_key_equivalence_verified": full_key_equiv_verified,
        }

    def prune_closed_session_versions(
        self,
        *,
        before_date_et: str | None = None,
        dates: Sequence[str] | None = None,
        dry_run: bool = True,
        verify_shards: bool = True,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Safely prune closed-day `session_versions/<day>.sqlite3` sidecars (fail-closed)."""
        if not dry_run and self.read_only:
            raise ResearchArchiveError("Cannot prune session_versions in read-only mode")
        if not dry_run and not verify_shards:
            raise ResearchArchiveError("Cannot skip shard verification when dry_run=False (--apply requires SHA-256 verification)")
        if before_date_et is None and dates is None:
            raise ResearchArchiveError("Specify --before YYYY-MM-DD and/or --dates YYYY-MM-DD,...")

        cutoff_str: str | None = None
        if before_date_et is not None:
            try:
                cutoff_str = date.fromisoformat(str(before_date_et).strip()).isoformat()
            except ValueError as exc:
                raise ResearchArchiveError(f"Invalid --before date (expected YYYY-MM-DD): {before_date_et}") from exc

        date_whitelist: set[str] | None = None
        if dates is not None:
            cleaned_dates: set[str] = set()
            for raw_d in dates:
                try:
                    cleaned_dates.add(date.fromisoformat(str(raw_d).strip()).isoformat())
                except ValueError as exc:
                    raise ResearchArchiveError(f"Invalid --dates entry (expected YYYY-MM-DD): {raw_d}") from exc
            if not cleaned_dates:
                raise ResearchArchiveError("--dates whitelist cannot be empty")
            date_whitelist = cleaned_dates

        idx_err = self._check_index_for_prune()
        if idx_err is not None:
            raise ResearchArchiveError(f"Refusing to prune session_versions: {idx_err}")

        today_et = (now or datetime.now(ET)).astimezone(ET).date().isoformat()
        candidates: list[str] = []
        pruned: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []
        blocked: list[dict[str, Any]] = []
        reclaimable_bytes = 0
        reclaimed_bytes = 0

        if not self.session_versions_dir.is_dir():
            return {
                "dry_run": bool(dry_run),
                "before_date_et": cutoff_str,
                "dates": sorted(date_whitelist) if date_whitelist is not None else None,
                "verify_shards": bool(verify_shards),
                "candidates": candidates,
                "pruned": pruned,
                "skipped": skipped,
                "blocked": blocked,
                "reclaimable_bytes": 0,
                "reclaimable_gib": 0.0,
                "reclaimed_bytes": 0,
                "reclaimed_gib": 0.0,
            }
        if self.session_versions_dir.is_symlink():
            raise ResearchArchiveError(f"Refusing symlinked session_versions dir: {self.session_versions_dir}")

        # Discover candidates strictly by authorized scope (no global .pruning/ sweep!).
        db_files_by_day: dict[str, Path] = {}
        for db_path in sorted(self.session_versions_dir.glob("*.sqlite3")):
            day = db_path.stem
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                skipped.append({"day": day, "reason": "non_date_filename"})
                continue
            db_files_by_day[day] = db_path
        # Also detect authorized days with interrupted `.pruning/<day>/manifest.json`
        staging_root = self.session_versions_dir / ".pruning"
        if staging_root.is_dir() and not staging_root.is_symlink():
            for child in sorted(staging_root.iterdir()):
                if child.is_dir() and not child.is_symlink() and re.fullmatch(r"\d{4}-\d{2}-\d{2}", child.name):
                    day = child.name
                    if date_whitelist is not None and day not in date_whitelist:
                        continue
                    if cutoff_str is not None and day >= cutoff_str:
                        continue
                    if day not in db_files_by_day:
                        db_files_by_day[day] = self._session_version_db_path(day)

        for day in sorted(db_files_by_day.keys()):
            db_path = db_files_by_day[day]
            if date_whitelist is not None and day not in date_whitelist:
                skipped.append({"day": day, "reason": "not_in_date_whitelist"})
                continue
            if cutoff_str is not None and day >= cutoff_str:
                skipped.append({"day": day, "reason": "on_or_after_cutoff"})
                continue
            candidates.append(day)
            size_bytes = self._sqlite_family_bytes(db_path)

            if dry_run:
                res = self._inspect_day_prune_eligibility(
                    db_path=db_path,
                    day=day,
                    size_bytes=size_bytes,
                    today_et=today_et,
                    verify_shards=verify_shards,
                )
                if not res["eligible"]:
                    res.pop("eligible", None)
                    blocked.append(res)
                    continue
                reclaimable_bytes += size_bytes
                res.pop("eligible", None)
                res["deleted"] = False
                pruned.append(res)
            else:
                with self._hold_day_maintenance_lock(day), self._hold_session_version_lock(day):
                    if db_path.is_symlink():
                        blocked.append({"day": day, "reason": "symlink_not_allowed", "bytes": size_bytes})
                        continue
                    # Recover strictly THIS authorized day's interrupted staging if any.
                    if not db_path.exists():
                        self._recover_day_pruning_staging_locked(day)
                        skipped.append({"day": day, "reason": "recovered_or_already_removed"})
                        continue
                    size_bytes = self._sqlite_family_bytes(db_path)
                    res = self._inspect_day_prune_eligibility(
                        db_path=db_path,
                        day=day,
                        size_bytes=size_bytes,
                        today_et=today_et,
                        verify_shards=True,
                    )
                    if not res["eligible"]:
                        res.pop("eligible", None)
                        blocked.append(res)
                        continue
                    self._stage_and_delete_sqlite_family(db_path, day)
                    reclaimable_bytes += size_bytes
                    reclaimed_bytes += size_bytes
                    res.pop("eligible", None)
                    res["deleted"] = True
                    pruned.append(res)

        return {
            "dry_run": bool(dry_run),
            "before_date_et": cutoff_str,
            "dates": sorted(date_whitelist) if date_whitelist is not None else None,
            "verify_shards": bool(verify_shards),
            "candidates": candidates,
            "pruned": pruned,
            "skipped": skipped,
            "blocked": blocked,
            "reclaimable_bytes": reclaimable_bytes,
            "reclaimable_gib": round(reclaimable_bytes / (1024 ** 3), 3),
            "reclaimed_bytes": reclaimed_bytes,
            "reclaimed_gib": round(reclaimed_bytes / (1024 ** 3), 3),
        }


def _classify_quote_price(val: Any) -> tuple[str, float | None]:
    """Classify quote price without Python bool==int/float conflation."""
    if val is None:
        return ("NONE", None)
    if isinstance(val, bool):
        return ("BOOL", None)
    try:
        fv = float(val)
    except (TypeError, ValueError, OverflowError):
        return ("INVALID_TYPE", None)
    if math.isnan(fv):
        return ("NAN", None)
    if not math.isfinite(fv):
        return ("INF", None)
    return ("FINITE", fv)


def _classify_size_boundary(val: Any) -> tuple[str, Any]:
    """Classify size boundary so zero/non-positive/invalid/bool transitions are never suppressed."""
    if val is None:
        return ("NONE", None)
    if isinstance(val, bool):
        return ("BOOL", None)
    try:
        fv = float(val)
    except (TypeError, ValueError, OverflowError):
        return ("INVALID", None)
    if not math.isfinite(fv):
        return ("INVALID", None)
    return ("POS" if fv > 0 else "ZERO_OR_NEG", fv > 0)


class OptionQuoteArchiveFilter:
    """Coalesce sub-second same-price size jitter for non-protected option quote streams.

    Guarantees:
    - Protected (held / pinned / exit-observed / immediately-opened) contracts ALWAYS bypass (`TICK_COMPLETE`).
    - Price, state, size-validity boundary (0 vs >0, None, bool, invalid), non-finite/inverted prices,
      missing timestamps, out-of-order relative to LAST SEEN event time, and heartbeat intervals pass.
    - Tracks `last_seen_dt` separately from `last_passed_dt` so hidden out-of-order quotes (e.g. 0, 800, 500ms) pass.
    - Tracks `last_was_bypass` so switching bypass True -> False never coalesces against a bypass baseline.
    - Bounded LRU + TTL cache with explicit `reset()` and `epoch` boundary invalidation.
    """

    def __init__(
        self,
        heartbeat_seconds: float = 1.0,
        *,
        max_keys: int = 4096,
        ttl_seconds: float = 3600.0,
    ) -> None:
        self.heartbeat_seconds = max(0.0, float(heartbeat_seconds))
        self.max_keys = max(1, int(max_keys))
        self.ttl_seconds = max(1.0, float(ttl_seconds))
        self._lock = threading.Lock()
        self._last: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self.passed_count = 0
        self.coalesced_count = 0
        self.evicted_count = 0
        self.reset_count = 0

    def reset(self, *, reason: str = "") -> None:
        del reason
        with self._lock:
            self._last.clear()
            self.reset_count += 1

    def _evict_locked(self, now_mono: float) -> None:
        while self._last:
            k, st = next(iter(self._last.items()))
            if (now_mono - st["updated_mono"]) > self.ttl_seconds or len(self._last) > self.max_keys:
                self._last.popitem(last=False)
                self.evicted_count += 1
            else:
                break

    def evaluate(
        self,
        *,
        dataset: str,
        symbol: str,
        bid: Any,
        ask: Any,
        state_sig: Any,
        event_dt: datetime | None,
        bid_size: Any = None,
        ask_size: Any = None,
        received_dt: datetime | None = None,
        epoch: Any = None,
        bypass: bool = False,
    ) -> dict[str, Any]:
        key = (str(dataset), str(symbol))
        bid_cls, bid_num = _classify_quote_price(bid)
        ask_cls, ask_num = _classify_quote_price(ask)
        bsz_cls, bsz_ok = _classify_size_boundary(bid_size)
        asz_cls, asz_ok = _classify_size_boundary(ask_size)
        ev_iso = event_dt.astimezone(UTC).isoformat() if event_dt is not None else None
        rx_iso = received_dt.astimezone(UTC).isoformat() if received_dt is not None else ev_iso
        price_valid = (
            bid_cls == "FINITE"
            and ask_cls == "FINITE"
            and bid_num is not None
            and ask_num is not None
            and bid_num > 0.0
            and ask_num >= bid_num
        )
        size_valid_type = bsz_cls not in ("BOOL", "INVALID") and asz_cls not in ("BOOL", "INVALID")
        can_coalesce = (not bypass) and (self.heartbeat_seconds > 0.0) and price_valid and size_valid_type and (event_dt is not None)
        bid_key = (bid_cls, bid_num)
        ask_key = (ask_cls, ask_num)
        size_sig = (bsz_cls, bsz_ok, asz_cls, asz_ok)
        now_mono = time.monotonic()

        with self._lock:
            prev = self._last.get(key)
            # Enforce TTL strictly BEFORE reusing the entry (R2-10).
            if prev is not None and (now_mono - prev["updated_mono"]) > self.ttl_seconds:
                self._last.pop(key, None)
                self.evicted_count += 1
                prev = None
            if prev is not None and prev["epoch"] != epoch:
                prev = None

            prior_count = int(prev["coal_count"]) if prev is not None else 0
            prior_start = prev["coal_start_utc"] if prev is not None else None
            prior_end = prev["coal_end_utc"] if prev is not None else None
            prior_rx_start = prev["coal_rx_start_utc"] if prev is not None else None
            prior_rx_end = prev["coal_rx_end_utc"] if prev is not None else None

            if bypass or self.heartbeat_seconds <= 0.0:
                self._last[key] = {
                    "bid_key": bid_key,
                    "ask_key": ask_key,
                    "size_sig": size_sig,
                    "state_sig": state_sig,
                    "last_passed_dt": event_dt,
                    "last_seen_dt": event_dt,
                    "last_was_bypass": True,
                    "epoch": epoch,
                    "updated_mono": now_mono,
                    "coal_count": 0,
                    "coal_start_utc": None,
                    "coal_end_utc": None,
                    "coal_rx_start_utc": None,
                    "coal_rx_end_utc": None,
                }
                self._last.move_to_end(key)
                self._evict_locked(now_mono)
                self.passed_count += 1
                return {
                    "archive": True,
                    "completeness": "TICK_COMPLETE",
                    "coalescing_policy": "EXEMPT_PROTECTED",
                    "coalesced_prior_count": prior_count,
                    "coalesced_prior_start_utc": prior_start,
                    "coalesced_prior_end_utc": prior_end,
                    "coalesced_prior_rx_start_utc": prior_rx_start,
                    "coalesced_prior_rx_end_utc": prior_rx_end,
                    "heartbeat_seconds": self.heartbeat_seconds,
                    "reason": "bypass" if bypass else "disabled",
                    "transition_from_coalesced": prior_count > 0,
                }

            reason = "first_or_reset"
            if prev is not None:
                last_seen_dt = prev["last_seen_dt"]
                last_passed_dt = prev["last_passed_dt"]
                if not can_coalesce:
                    reason = "invalid_or_missing_field"
                elif prev["last_was_bypass"]:
                    reason = "bypass_to_normal_boundary"
                elif event_dt is not None and last_seen_dt is not None and event_dt < last_seen_dt:
                    reason = "out_of_order_vs_last_seen"
                elif prev["bid_key"] != bid_key or prev["ask_key"] != ask_key:
                    reason = "price_change"
                elif prev["size_sig"] != size_sig:
                    reason = "size_boundary_change"
                elif prev["state_sig"] != state_sig:
                    reason = "state_change"
                elif last_passed_dt is None or (event_dt - last_passed_dt).total_seconds() >= self.heartbeat_seconds:
                    reason = "heartbeat"
                else:
                    # Coalesce this quote: update last_seen_dt (NOT last_passed_dt!)
                    prev["last_seen_dt"] = event_dt
                    prev["updated_mono"] = now_mono
                    prev["coal_count"] = int(prev["coal_count"]) + 1
                    if ev_iso is not None:
                        if prev["coal_start_utc"] is None or ev_iso < prev["coal_start_utc"]:
                            prev["coal_start_utc"] = ev_iso
                        if prev["coal_end_utc"] is None or ev_iso > prev["coal_end_utc"]:
                            prev["coal_end_utc"] = ev_iso
                    if rx_iso is not None:
                        if prev["coal_rx_start_utc"] is None or rx_iso < prev["coal_rx_start_utc"]:
                            prev["coal_rx_start_utc"] = rx_iso
                        if prev["coal_rx_end_utc"] is None or rx_iso > prev["coal_rx_end_utc"]:
                            prev["coal_rx_end_utc"] = rx_iso
                    self._last.move_to_end(key)
                    self._evict_locked(now_mono)
                    self.coalesced_count += 1
                    return {
                        "archive": False,
                        "completeness": "COALESCED",
                        "coalescing_policy": "COALESCE_ELIGIBLE",
                        "coalesced_prior_count": prev["coal_count"],
                        "coalesced_prior_start_utc": prev["coal_start_utc"],
                        "coalesced_prior_end_utc": prev["coal_end_utc"],
                        "coalesced_prior_rx_start_utc": prev["coal_rx_start_utc"],
                        "coalesced_prior_rx_end_utc": prev["coal_rx_end_utc"],
                        "heartbeat_seconds": self.heartbeat_seconds,
                        "reason": "coalesced_subsecond_size_jitter",
                        "transition_from_coalesced": False,
                    }

            self._last[key] = {
                "bid_key": bid_key,
                "ask_key": ask_key,
                "size_sig": size_sig,
                "state_sig": state_sig,
                "last_passed_dt": event_dt,
                "last_seen_dt": event_dt,
                "last_was_bypass": False,
                "epoch": epoch,
                "updated_mono": now_mono,
                "coal_count": 0,
                "coal_start_utc": None,
                "coal_end_utc": None,
                "coal_rx_start_utc": None,
                "coal_rx_end_utc": None,
            }
            self._last.move_to_end(key)
            self._evict_locked(now_mono)
            self.passed_count += 1
            return {
                "archive": True,
                # Separate policy ("COALESCE_ELIGIBLE") from actual suppression ("COALESCED" iff prior_count > 0).
                "completeness": "COALESCED" if prior_count > 0 else "TICK_COMPLETE",
                "coalescing_policy": "COALESCE_ELIGIBLE",
                "coalesced_prior_count": prior_count,
                "coalesced_prior_start_utc": prior_start,
                "coalesced_prior_end_utc": prior_end,
                "coalesced_prior_rx_start_utc": prior_rx_start,
                "coalesced_prior_rx_end_utc": prior_rx_end,
                "heartbeat_seconds": self.heartbeat_seconds,
                "reason": reason,
                "transition_from_coalesced": prior_count > 0,
                "received_at_utc": rx_iso,
            }

    def should_archive(
        self,
        *,
        dataset: str,
        symbol: str,
        bid: Any,
        ask: Any,
        state_sig: Any,
        event_dt: datetime | None,
        bid_size: Any = None,
        ask_size: Any = None,
        epoch: Any = None,
        bypass: bool = False,
    ) -> bool:
        return bool(
            self.evaluate(
                dataset=dataset,
                symbol=symbol,
                bid=bid,
                ask=ask,
                state_sig=state_sig,
                event_dt=event_dt,
                bid_size=bid_size,
                ask_size=ask_size,
                epoch=epoch,
                bypass=bypass,
            )["archive"]
        )

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "passed": self.passed_count,
                "coalesced": self.coalesced_count,
                "tracked_keys": len(self._last),
                "evicted": self.evicted_count,
                "resets": self.reset_count,
            }


class GracefulShutdown(BaseException):
    """Raised on SIGTERM/SIGINT so monitor loops run finally cleanup and flush archive taps."""

    def __init__(self, signum: int) -> None:
        super().__init__(f"received signal {signum}")
        self.signum = signum


class _GracefulShutdownState:
    def __init__(self) -> None:
        self.requested_signal: int | None = None
        self._in_cleanup = False

    def begin_cleanup(self) -> None:
        self._in_cleanup = True


@contextmanager
def install_graceful_shutdown_handlers() -> Iterator[_GracefulShutdownState]:
    """Install SIGTERM/SIGINT handlers on the main thread that raise GracefulShutdown once."""
    state = _GracefulShutdownState()
    if threading.current_thread() is not threading.main_thread():
        yield state
        return
    prev_term = signal.getsignal(signal.SIGTERM)
    prev_int = signal.getsignal(signal.SIGINT)

    def _handler(signum: int, _frame: Any) -> None:
        state.requested_signal = signum
        if state._in_cleanup:
            return
        raise GracefulShutdown(signum)

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)
    try:
        yield state
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


class _ArchiveQueue(queue.Queue):
    """One FIFO with bounded reserved capacity. Never evict or reorder a revision."""

    def __init__(self, capacity: int):
        self.normal_limit = max(16, int(capacity))
        self.position_limit = self.normal_limit + max(16, self.normal_limit // 8)
        self.peak_depth = 0
        self.positions: frozenset[str] = frozenset()
        self.protected: frozenset[str] = frozenset()
        super().__init__(maxsize=self.position_limit + max(16, self.normal_limit // 16))

    def _put(self, item):
        # Queue.put holds its mutex here. Avoid a racy qsize()/put_nowait() pair.
        if item is not None and self._qsize() >= self.normal_limit:
            kind, data = item
            if kind == "record":
                dataset = data["dataset"]
                ticker = data["ticker"]
                meta = data.get("metadata") or {}
                payload = data.get("payload")
                is_flow_withdrawal = dataset in ("flow_ws_revision", "pulse_flow_ws") and isinstance(payload, dict) and bool(
                    payload.get("is_busted") or str(payload.get("revision_status") or "").upper() == "WITHDRAWN"
                )
                is_protected = (dataset in ("ws_option_quote", "pulse_option_quote") and (
                    ticker in self.positions
                    or ticker in self.protected
                    or bool(meta.get("exit_observation"))
                    or bool(meta.get("archive_protected"))
                )) or is_flow_withdrawal
                if not is_protected and dataset not in ("flow_option_quote", "flow_exit_observation",
                                                        "flow_heatmap_5m", "flow_entry_evidence", "flow_exit_evidence",
                                                        "gex_option_quote", "spx_spot_1m_live",
                                                        "pulse_index_tick", "pulse_gex_live", "ws_control_event"):
                    raise queue.Full
                if self._qsize() >= self.position_limit:
                    raise queue.Full
        super()._put(item)
        if item is not None and self._qsize() > self.peak_depth:
            self.peak_depth = self._qsize()


class AsyncArchiveTap:
    """Bounded non-blocking queue writer that taps live engine artifacts passively."""

    _DROP_COALESCE_SECONDS = 5.0
    _MAX_DISCRETE_DROP_INTERVALS = 64
    _DISK_GUARD_RESUME_HYSTERESIS_GIB = 5.0
    _DISK_PROBE_FAILSAFE_CONSECUTIVE = 3
    _DISK_GUARD_BULK_DATASETS = frozenset({
        "ws_option_quote",
        "pulse_option_quote",
        "flow_ws_revision",
        "pulse_flow_ws",
    })

    def __init__(
        self,
        archive: ResearchArchive,
        *,
        max_queue_size: int = 2048,
        flush_batch_size: int = 64,
        poll_interval_seconds: float = 0.2,
        flush_interval_seconds: float = 5.0,
        min_free_gib: float = 20.0,
        disk_check_interval_seconds: float = 60.0,
        disk_probe_error_backoff_seconds: float = 5.0,
        disk_usage_fn: Any = None,
    ) -> None:
        self.archive = archive
        self._queue = _ArchiveQueue(max_queue_size)
        self._flush_batch_size = max(1, int(flush_batch_size))
        self._poll_interval_seconds = max(0.01, float(poll_interval_seconds))
        self._flush_interval_seconds = max(0.01, float(flush_interval_seconds))
        self.min_free_gib = float(min_free_gib)
        self._disk_check_interval_seconds = max(0.0, float(disk_check_interval_seconds))
        self._disk_probe_error_backoff_seconds = max(0.0, float(disk_probe_error_backoff_seconds))
        self._disk_usage_fn = disk_usage_fn or shutil.disk_usage
        self._disk_lock = threading.Lock()
        self.disk_guard_active = False
        self.disk_guard_dropped_count = 0
        self._disk_probe_error_count = 0
        self._disk_probe_consecutive_errors = 0
        self._disk_probe_next_mono = 0.0
        self._last_disk_free_gib: float | None = None
        self._last_disk_check_mono = 0.0
        self._stop_event = threading.Event()
        self._flush_event = threading.Event()
        self._idle_cond = threading.Condition()
        self._in_flight = 0
        self._active_producers = 0
        self._drop_lock = threading.Lock()
        self._drop_agg: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
        self._active_gap_episodes: dict[tuple[str, str, str, str], dict[str, str]] = {}
        self._sampling_lock = threading.Lock()
        # Closing a sampling interval requests one drain, not a persistent flush().
        self._sampling_due = threading.Event()
        self._sampling_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._closed_sampling_queue: list[dict[str, Any]] = []
        self._marker_lock = threading.Lock()
        self._marker_sessions: dict[str, set[str]] = {}
        self._marker_started_utc = _iso_utc()
        self._last_marker_heartbeat_mono = time.monotonic()
        self._marker_path: Path | None = None
        self.marker_error_count = 0
        if not getattr(archive, "read_only", False):
            locks_dir = archive.root_dir / "locks"
            try:
                locks_dir.mkdir(parents=True, exist_ok=True)
                self._marker_path = locks_dir / f"tap_active_{os.getpid()}_{uuid.uuid4().hex[:8]}.json"
                self._write_marker(status="ACTIVE")
            except OSError:
                self._marker_path = None
        self.close_timed_out = False
        self.dropped_full_count = 0
        self.error_count = 0
        self.last_error: str | None = None
        self.written_count = 0
        self.persisted_tier1_count = 0
        self.persisted_tier2_count = 0
        self.write_failed_tier1_count = 0
        self.write_failed_tier2_count = 0
        self.gap_persist_error_count = 0
        self._worker = threading.Thread(target=self._run, name="research-archive-tap", daemon=True)
        self._worker.start()

    def _write_marker(self, *, status: str, extra: dict[str, Any] | None = None) -> None:
        mp = self._marker_path
        if mp is None:
            return
        doc: dict[str, Any] = {
            "pid": os.getpid(),
            "status": status,
            "started_at_utc": self._marker_started_utc,
            "last_activity_utc": _iso_utc(),
            "sessions": {sd: sorted(dss) for sd, dss in sorted(self._marker_sessions.items())},
        }
        if extra:
            doc.update(extra)
        tmp = mp.with_suffix(".json.tmp")
        try:
            tmp.write_text(json.dumps(doc, sort_keys=True), encoding="utf-8")
            os.replace(tmp, mp)
            self._last_marker_heartbeat_mono = time.monotonic()
        except OSError as exc:
            self.marker_error_count += 1
            self.last_error = f"MARKER_{type(exc).__name__}"
            if self.marker_error_count == 1 or self.marker_error_count % 50 == 0:
                print(
                    f"Research archive marker write failed ({type(exc).__name__}, errors={self.marker_error_count}).",
                    file=sys.stderr,
                )
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _track_marker_session(self, kind: str, data: dict[str, Any]) -> None:
        if self._marker_path is None:
            return
        sd = str(data.get("session_date_et") or "").strip()
        ds = str(data.get("dataset") or kind).strip()
        if not sd:
            return
        with self._marker_lock:
            dss = self._marker_sessions.setdefault(sd, set())
            if ds and ds not in dss:
                dss.add(ds)
                self._write_marker(status="ACTIVE")

    def set_position_contracts(self, contracts) -> None:
        """Use the last successful position refresh. Does not alter subscriptions."""
        self._queue.positions = frozenset(str(c).strip().upper() for c in contracts if str(c).strip())

    def set_protected_contracts(self, contracts) -> None:
        """Publish unified archive protection set (positions | pins | exit_watch | immediate)."""
        self._queue.protected = frozenset(str(c).strip().upper() for c in contracts if str(c).strip())

    def add_protected_contracts(self, contracts) -> None:
        extra = frozenset(str(c).strip().upper() for c in contracts if str(c).strip())
        if extra:
            self._queue.protected = self._queue.protected | extra

    @property
    def position_contracts(self) -> frozenset[str]:
        return self._queue.positions

    @property
    def protected_contracts(self) -> frozenset[str]:
        return self._queue.positions | self._queue.protected

    def _is_protected_record(self, data: dict[str, Any]) -> bool:
        dataset = str(data.get("dataset") or "")
        if dataset not in ("ws_option_quote", "pulse_option_quote"):
            return False
        ticker = str(data.get("ticker") or "").upper()
        meta = data.get("metadata") or {}
        return (
            ticker in self._queue.positions
            or ticker in self._queue.protected
            or bool(meta.get("exit_observation"))
            or bool(meta.get("archive_protected"))
        )

    @staticmethod
    def _is_flow_withdrawal(data: dict[str, Any]) -> bool:
        dataset = str(data.get("dataset") or "")
        if dataset not in ("flow_ws_revision", "pulse_flow_ws"):
            return False
        payload = data.get("payload")
        if not isinstance(payload, dict):
            return False
        return bool(payload.get("is_busted") or str(payload.get("revision_status") or "").upper() == "WITHDRAWN")

    def _is_disk_guarded(self) -> bool:
        if self.min_free_gib <= 0.0:
            return False
        now_mono = time.monotonic()
        with self._disk_lock:
            due = (
                self._last_disk_free_gib is None and now_mono >= self._disk_probe_next_mono
            ) or (
                self._last_disk_free_gib is not None
                and now_mono >= self._disk_probe_next_mono
                and (now_mono - self._last_disk_check_mono) >= self._disk_check_interval_seconds
            )
            if due:
                self._last_disk_check_mono = now_mono
                try:
                    usage = self._disk_usage_fn(self.archive.root_dir)
                    free_gib = float(usage.free) / (1024 ** 3)
                except OSError as exc:
                    self._disk_probe_error_count += 1
                    self._disk_probe_consecutive_errors += 1
                    consec = self._disk_probe_consecutive_errors
                    base = max(self._disk_probe_error_backoff_seconds, self._disk_check_interval_seconds)
                    backoff = min(300.0, base * (2 ** min(5, consec - 1))) if base > 0 else 0.0
                    self._disk_probe_next_mono = now_mono + backoff
                    # Fail-safe on cold-start probe failure or repeated consecutive errors
                    if self._last_disk_free_gib is None or consec >= self._DISK_PROBE_FAILSAFE_CONSECUTIVE:
                        self.disk_guard_active = True
                    if consec == 1 or consec == self._DISK_PROBE_FAILSAFE_CONSECUTIVE or consec % 10 == 0:
                        print(
                            f"Research archive disk_usage failed ({type(exc).__name__}, consec={consec}, "
                            f"guard_active={self.disk_guard_active}, backoff={backoff:.1f}s).",
                            file=sys.stderr,
                        )
                    return self.disk_guard_active
                self._disk_probe_consecutive_errors = 0
                self._disk_probe_next_mono = now_mono
                self._last_disk_free_gib = free_gib
                if not self.disk_guard_active and free_gib < self.min_free_gib:
                    self.disk_guard_active = True
                    print(
                        f"Research archive DISK_GUARD engaged (free={free_gib:.2f} GiB < {self.min_free_gib:.2f} GiB); "
                        "pausing non-protected bulk stream writes while preserving Tier-2 and protected quotes.",
                        file=sys.stderr,
                    )
                elif self.disk_guard_active and free_gib >= self.min_free_gib + self._DISK_GUARD_RESUME_HYSTERESIS_GIB:
                    self.disk_guard_active = False
                    print(
                        f"Research archive DISK_GUARD cleared (free={free_gib:.2f} GiB).",
                        file=sys.stderr,
                    )
            return self.disk_guard_active

    def _enqueue(self, kind: str, data: dict[str, Any]) -> bool:
        with self._idle_cond:
            if self._stop_event.is_set():
                return False
            self._active_producers += 1
        try:
            # Track active marker BEFORE DISK_GUARD rejection so crashes still recover the dataset.
            self._track_marker_session(kind, data)
            if kind == "record" and self._is_disk_guarded():
                dataset = str(data.get("dataset") or "")
                if (
                    dataset in self._DISK_GUARD_BULK_DATASETS
                    and not self._is_protected_record(data)
                    and not self._is_flow_withdrawal(data)
                ):
                    with self._disk_lock:
                        self.disk_guard_dropped_count += 1
                    self._note_loss(kind, data, "DISK_GUARD")
                    return False
            try:
                with self._idle_cond:
                    if self._stop_event.is_set():
                        return False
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
        finally:
            with self._idle_cond:
                self._active_producers -= 1
                self._idle_cond.notify_all()

    def note_coalesced_quote(
        self,
        *,
        dataset: str,
        session_date_et: str,
        ticker: str,
        event_at_utc: str,
        received_at_utc: str | None = None,
        heartbeat_seconds: float = 1.0,
    ) -> None:
        with self._idle_cond:
            if self._stop_event.is_set():
                return
            self._active_producers += 1
        try:
            tk = str(ticker or "UNKNOWN").upper()
            sd = str(session_date_et or "UNKNOWN")
            ds = str(dataset or "")
            ev_iso = _normalize_utc_iso(event_at_utc)
            rx_iso = _normalize_utc_iso(received_at_utc) if received_at_utc is not None else ev_iso
            key = (ds, sd, tk)
            with self._sampling_lock:
                cur = self._sampling_agg.get(key)
                if cur is None:
                    self._sampling_agg[key] = {
                        "interval_id": f"coal:{ds}:{sd}:{tk}:{ev_iso}",
                        "session_date_et": sd,
                        "dataset": ds,
                        "ticker": tk,
                        "sampling_kind": "QUOTE_COALESCE_1S",
                        "heartbeat_seconds": float(heartbeat_seconds),
                        "window_start_utc": ev_iso,
                        "window_end_utc": ev_iso,
                        "first_observed_utc": rx_iso,
                        "last_observed_utc": rx_iso,
                        "suppressed_count": 1,
                    }
                else:
                    if ev_iso < cur["window_start_utc"]:
                        cur["window_start_utc"] = ev_iso
                    if ev_iso > cur["window_end_utc"]:
                        cur["window_end_utc"] = ev_iso
                    if rx_iso < cur["first_observed_utc"]:
                        cur["first_observed_utc"] = rx_iso
                    if rx_iso > cur["last_observed_utc"]:
                        cur["last_observed_utc"] = rx_iso
                    cur["suppressed_count"] = int(cur["suppressed_count"]) + 1
        finally:
            with self._idle_cond:
                self._active_producers -= 1
                self._idle_cond.notify_all()

    def close_coalesced_episode(self, dataset: str, session_date_et: str, ticker: str) -> None:
        """Enqueue a contract's coalesced episode for async persistence (NEVER blocks quote callback on SQLite)."""
        key = (str(dataset or ""), str(session_date_et or "UNKNOWN"), str(ticker or "UNKNOWN").upper())
        with self._sampling_lock:
            item = self._sampling_agg.pop(key, None)
            if item is not None:
                self._closed_sampling_queue.append(item)
                self._sampling_due.set()

    def note_quote_quality_anomaly(
        self,
        *,
        dataset: str,
        session_date_et: str,
        ticker: str,
        gap_kind: str,
        event_at_utc: str | None = None,
        received_at_utc: str | None = None,
        note: str = "",
    ) -> None:
        del note
        ts_now = _iso_utc()
        self._note_loss(
            "record",
            {
                "dataset": dataset,
                "session_date_et": session_date_et,
                "ticker": ticker or "UNKNOWN",
                "event_at_utc": event_at_utc or received_at_utc or ts_now,
                "received_at_utc": received_at_utc or ts_now,
            },
            gap_kind,
        )

    def _note_loss(self, kind, data, reason, *, end=None, count=1, conservative=False, first_observed_utc=None):
        key = (str(data.get("dataset") or kind), str(data.get("session_date_et") or "UNKNOWN"),
               str(data.get("ticker") or "UNKNOWN").upper(), reason)
        raw_stamp = data.get("event_at_utc") or data.get("decided_at_utc") or data.get("recorded_at_utc")
        stamp = _normalize_utc_iso(raw_stamp)
        end_stamp = _normalize_utc_iso(end) if end is not None else stamp
        if end_stamp < stamp:
            end_stamp = stamp
        raw_obs = first_observed_utc or data.get("received_at_utc")
        obs_stamp = _normalize_utc_iso(raw_obs)
        s_dt = _parse_iso_dt(stamp)
        e_dt = _parse_iso_dt(end_stamp)
        with self._drop_lock:
            buckets = self._drop_agg.setdefault(key, [])
            merged = False
            if not conservative and s_dt is not None and e_dt is not None:
                for b in buckets:
                    bs_dt = _parse_iso_dt(b["start_utc"])
                    be_dt = _parse_iso_dt(b["end_utc"])
                    if bs_dt is None or be_dt is None:
                        continue
                    # Merge only when within _DROP_COALESCE_SECONDS of an existing interval.
                    if s_dt <= be_dt + timedelta(seconds=self._DROP_COALESCE_SECONDS) and e_dt >= bs_dt - timedelta(seconds=self._DROP_COALESCE_SECONDS):
                        b["count"] += int(count)
                        if stamp < b["start_utc"]:
                            b["start_utc"] = stamp
                        if end_stamp > b["end_utc"]:
                            b["end_utc"] = end_stamp
                        if obs_stamp < b["first_observed_utc"]:
                            b["first_observed_utc"] = obs_stamp
                        merged = True
                        break
            if not merged:
                ep_gap_id: str | None = None
                ep = self._active_gap_episodes.get(key)
                if not conservative and ep is not None and s_dt is not None:
                    ep_end_dt = _parse_iso_dt(ep["last_end_utc"])
                    if ep_end_dt is not None and s_dt <= ep_end_dt + timedelta(seconds=self._DROP_COALESCE_SECONDS) and end_stamp >= ep["last_start_utc"]:
                        ep_gap_id = ep["gap_id"]
                        ep["last_end_utc"] = max(ep["last_end_utc"], end_stamp)
                        ep["first_observed_utc"] = min(ep["first_observed_utc"], obs_stamp)
                if len(buckets) < self._MAX_DISCRETE_DROP_INTERVALS:
                    buckets.append({
                        "count": int(count),
                        "start_utc": stamp,
                        "end_utc": end_stamp,
                        "first_observed_utc": ep["first_observed_utc"] if (ep_gap_id and ep is not None) else obs_stamp,
                        "gap_id": ep_gap_id,
                        "conservative": bool(conservative),
                    })
                else:
                    # Coalesce overflow conservatively and flag explicitly.
                    b = buckets[-1]
                    b["count"] += int(count)
                    if stamp < b["start_utc"]:
                        b["start_utc"] = stamp
                    if end_stamp > b["end_utc"]:
                        b["end_utc"] = end_stamp
                    if obs_stamp < b["first_observed_utc"]:
                        b["first_observed_utc"] = obs_stamp
                    b["conservative"] = True

    def _write_failure(self, exc):
        self.error_count += 1
        self.last_error = type(exc).__name__
        if self.error_count == 1 or self.error_count % 100 == 0:
            print(f"Research archive degraded ({self.last_error}), errors={self.error_count}", file=sys.stderr)

    def _drain_sampling_intervals(self) -> None:
        with self._sampling_lock:
            if not self._closed_sampling_queue and not self._sampling_agg:
                return
            closed_items = list(self._closed_sampling_queue)
            self._closed_sampling_queue.clear()
            self._sampling_due.clear()
            agg_items = list(self._sampling_agg.values())
            self._sampling_agg.clear()
        items = closed_items + agg_items
        try:
            self.archive.record_sampling_intervals_batch(items)
        except Exception as exc:
            self.gap_persist_error_count += 1
            self._write_failure(exc)
            with self._sampling_lock:
                self._closed_sampling_queue = closed_items + self._closed_sampling_queue
                for it in agg_items:
                    key = (it["dataset"], it["session_date_et"], it["ticker"])
                    cur = self._sampling_agg.get(key)
                    if cur is None:
                        self._sampling_agg[key] = it
                    else:
                        cur["suppressed_count"] = int(cur["suppressed_count"]) + int(it["suppressed_count"])
                        cur["window_start_utc"] = min(cur["window_start_utc"], it["window_start_utc"])
                        cur["window_end_utc"] = max(cur["window_end_utc"], it["window_end_utc"])
                        cur["first_observed_utc"] = min(cur["first_observed_utc"], it["first_observed_utc"])
                        cur["last_observed_utc"] = max(cur["last_observed_utc"], it["last_observed_utc"])

    def _drain_drop_gaps(self) -> None:
        with self._drop_lock:
            if not self._drop_agg:
                return
            items = list(self._drop_agg.items())
            self._drop_agg.clear()
        batch: list[dict[str, Any]] = []
        meta_keys: list[tuple[tuple[str, str, str, str], dict[str, Any]]] = []
        for (ds, sd, tk, reason), intervals in items:
            for info in intervals:
                notes = f"lost_count={info['count']}"
                if info.get("conservative"):
                    notes += ";conservative_span=1"
                gid = info.get("gap_id") or f"{reason.lower()}:{ds}:{sd}:{tk}:{info['start_utc']}"
                entry = {
                    "gap_id": gid,
                    "session_date_et": sd,
                    "dataset": ds,
                    "ticker": tk,
                    "gap_kind": reason,
                    "window_start_utc": info["start_utc"],
                    "window_end_utc": info["end_utc"],
                    "status": "OPEN",
                    "notes": notes,
                    "lost_count": int(info["count"]),
                    "accumulate": True,
                    "first_observed_utc": info.get("first_observed_utc") or _iso_utc(),
                }
                batch.append(entry)
                meta_keys.append(((ds, sd, tk, reason), info))
        if not batch:
            return
        # Honor instance-monkeypatched `record_gap` (used by deterministic time fixtures).
        use_batch = "record_gap" not in getattr(self.archive, "__dict__", {}) and hasattr(self.archive, "record_gaps_batch")
        try:
            if use_batch:
                self.archive.record_gaps_batch(batch)
            else:
                for entry in batch:
                    # Drop default wall-clock first_observed_utc so monkeypatched `now=` governs visibility.
                    entry_copy = dict(entry)
                    entry_copy["first_observed_utc"] = None
                    self.archive.record_gap(**entry_copy)
            with self._drop_lock:
                for key, entry in zip((mk[0] for mk in meta_keys), batch):
                    self._active_gap_episodes[key] = {
                        "gap_id": entry["gap_id"],
                        "last_start_utc": entry["window_start_utc"],
                        "last_end_utc": entry["window_end_utc"],
                        "first_observed_utc": entry["first_observed_utc"],
                    }
        except Exception as exc:
            self.gap_persist_error_count += 1
            self._write_failure(exc)
            for (ds, sd, tk, reason), info in meta_keys:
                self._note_loss(
                    ds,
                    {"session_date_et": sd, "ticker": tk, "event_at_utc": info["start_utc"]},
                    reason,
                    end=info["end_utc"],
                    count=info["count"],
                    conservative=bool(info.get("conservative")),
                    first_observed_utc=info.get("first_observed_utc"),
                )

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
        self._flush_event.set()
        timed_out = False
        try:
            with self._idle_cond:
                while self._in_flight > 0 or self._active_producers > 0:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        timed_out = True
                        break
                    self._idle_cond.wait(timeout=min(0.05, rem))
        finally:
            self._flush_event.clear()
        self._drain_drop_gaps()
        self._drain_sampling_intervals()
        if timed_out:
            return False
        with self._drop_lock:
            if self._drop_agg:
                return False
        with self._sampling_lock:
            if self._sampling_agg or self._closed_sampling_queue:
                return False
        return True

    def close(self, timeout: float = 20.0, *, raise_on_timeout: bool = False) -> bool:
        """Stop accepting new items, drain queued writes, verify worker exit, and return clean status."""
        deadline = time.monotonic() + max(0.0, float(timeout))
        # Order the wake-up after every accepted record, under the same lock as
        # admission. A worker persisting intervals on an idle poll must not exit
        # before consuming the tail of the queue (including the sentinel).
        with self._idle_cond:
            if not self._stop_event.is_set():
                self._stop_event.set()
                self._flush_event.set()
                try:
                    self._queue.put_nowait(None)
                except queue.Full:
                    pass  # The worker also checks for shutdown after an empty poll.
            while self._active_producers > 0 or self._in_flight > 0:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                self._idle_cond.wait(timeout=min(0.05, rem))
        join_rem = max(0.05, deadline - time.monotonic())
        self._worker.join(timeout=join_rem)
        self._drain_drop_gaps()
        self._drain_sampling_intervals()
        with self._idle_cond:
            unflushed = self._in_flight
            active_prod = self._active_producers
        with self._drop_lock:
            pending_drops = bool(self._drop_agg)
        with self._sampling_lock:
            pending_sampling = bool(self._sampling_agg or self._closed_sampling_queue)
        worker_alive = self._worker.is_alive()
        clean = (
            (not worker_alive)
            and (active_prod == 0)
            and (unflushed == 0)
            and self._queue.empty()
            and (not pending_drops)
            and (not pending_sampling)
        )
        if clean:
            if self._marker_path is not None:
                try:
                    self._marker_path.unlink(missing_ok=True)
                except OSError:
                    pass
            return True
        self.close_timed_out = True
        self.error_count += 1
        self.last_error = "CLOSE_TIMEOUT"
        with self._marker_lock:
            self._write_marker(
                status="CLOSE_TIMEOUT",
                extra={
                    "closed_at_utc": _iso_utc(),
                    "unflushed_in_flight": unflushed,
                    "worker_alive": worker_alive,
                    "pending_drop_gaps": pending_drops,
                    "pending_sampling": pending_sampling,
                },
            )
        print(
            json.dumps(
                {
                    "status": "ARCHIVE_TAP_CLOSE_TIMEOUT",
                    "unflushed_in_flight": unflushed,
                    "worker_alive": worker_alive,
                    "pending_drop_gaps": pending_drops,
                    "pending_sampling": pending_sampling,
                    "timeout_seconds": float(timeout),
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        if raise_on_timeout:
            raise ResearchArchiveError(
                f"AsyncArchiveTap close timed out (unflushed={unflushed}, worker_alive={worker_alive}, pending_drops={pending_drops})"
            )
        return False

    def _run(self) -> None:
        while True:
            try:
                first = self._queue.get(timeout=self._poll_interval_seconds)
            except queue.Empty:
                self._drain_drop_gaps()
                self._drain_sampling_intervals()
                with self._idle_cond:
                    if self._stop_event.is_set() and self._queue.empty():
                        break
                continue
            if first is None:
                with self._idle_cond:
                    self._idle_cond.notify_all()
                break

            batch_records: list[dict[str, Any]] = []
            other_events: list[tuple[str, dict[str, Any]]] = []
            has_tier2 = False

            def _collect(item: tuple[str, dict[str, Any]]) -> None:
                nonlocal has_tier2
                kind, payload = item
                if kind == "record":
                    batch_records.append(payload)
                    if str(payload.get("dataset") or "") not in HIGH_FREQ_STREAM_DATASETS:
                        has_tier2 = True
                else:
                    other_events.append((kind, payload))

            _collect(first)
            stop_seen = False
            deadline = time.monotonic() + self._flush_interval_seconds
            while len(batch_records) + len(other_events) < self._flush_batch_size:
                try:
                    nxt = self._queue.get_nowait()
                except queue.Empty:
                    if (
                        has_tier2
                        or other_events
                        or self._sampling_due.is_set()
                        or self._flush_event.is_set()
                        or self._stop_event.is_set()
                    ):
                        break
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        break
                    try:
                        nxt = self._queue.get(timeout=min(self._poll_interval_seconds, rem))
                    except queue.Empty:
                        continue
                if nxt is None:
                    stop_seen = True
                    break
                _collect(nxt)

            write_started = time.monotonic()
            slowest_stream, slowest_seconds = None, 0.0
            try:
                if batch_records:
                    # Isolate Tier-2 decision evidence from Tier-1 bulk stream failures.
                    tier2_records = [
                        r for r in batch_records
                        if str(r.get("dataset") or "") not in HIGH_FREQ_STREAM_DATASETS
                    ]
                    tier1_groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
                    for r in batch_records:
                        ds = str(r.get("dataset") or "")
                        if ds in HIGH_FREQ_STREAM_DATASETS:
                            sd = str(r.get("session_date_et") or "")
                            tier1_groups.setdefault((ds, sd), []).append(r)

                    if tier2_records:
                        try:
                            res2 = self.archive.append_records(tier2_records)
                            n2 = res2["written_initial"] + res2["written_revision"]
                            self.written_count += n2
                            self.persisted_tier2_count += n2
                        except Exception as exc:
                            self.write_failed_tier2_count += len(tier2_records)
                            self._write_failure(exc)
                            for data in tier2_records:
                                self._note_loss("record", data, "WRITE_FAILED")

                    for (_ds, _sd), grp in tier1_groups.items():
                        stream_started = time.monotonic()
                        try:
                            res1 = self.archive.append_records(grp)
                            n1 = res1["written_initial"] + res1["written_revision"]
                            self.written_count += n1
                            self.persisted_tier1_count += n1
                        except Exception as exc:
                            self.write_failed_tier1_count += len(grp)
                            self._write_failure(exc)
                            for data in grp:
                                self._note_loss("record", data, "WRITE_FAILED")
                        duration = time.monotonic() - stream_started
                        if duration > slowest_seconds:
                            slowest_stream, slowest_seconds = _ds, duration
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
                self._drain_sampling_intervals()
                if self._marker_path is not None and (time.monotonic() - self._last_marker_heartbeat_mono) >= 30.0:
                    with self._marker_lock:
                        self._write_marker(status="ACTIVE")
            finally:
                with self._idle_cond:
                    self._in_flight -= len(batch_records) + len(other_events)
                    self._idle_cond.notify_all()
            elapsed = time.monotonic() - write_started
            if elapsed >= 5.0:
                try:
                    print(json.dumps({
                        "status": "ARCHIVE_SLOW_WRITE",
                        "elapsed_seconds": round(elapsed, 3),
                        "slowest_stream": slowest_stream,
                        "stream_seconds": round(slowest_seconds, 3),
                        "records": len(batch_records),
                        "queue_depth": self._queue.qsize(),
                        "queue_peak": self._queue.peak_depth,
                        "queue_drops": self.dropped_full_count,
                    }), file=sys.stderr, flush=True)
                except (OSError, ValueError):
                    pass  # A closed stderr must not stop the archive worker.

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


# Pulse multiplexes the two quote streams, Flow revisions and index ticks.
# The largest measured 12/28 stall window represented ~134k messages.
# Queue slots are allocated on demand. Keep the smaller cap on other engines.
PULSE_ARCHIVE_QUEUE_SIZE = 163_840


def create_engine_archive_tap(
    engine_name: str,
    *,
    root_dir: Path | str = DEFAULT_RESEARCH_DIR,
    enabled: bool = True,
    max_queue_size: int | None = None,
    flush_batch_size: int = 25000,
    flush_interval_seconds: float = 5.0,
    min_free_gib: float = 20.0,
    chunk_format: str | None = None,
    recover_orphans: bool = False,
) -> tuple[ResearchArchive | None, AsyncArchiveTap | None]:
    """Instantiate archive & non-blocking tap for live engines (`--no-research-archive` opts out).

    Live engine startup skips blocking orphan recovery by default; run
    `python3 research_archive.py --recover` for offline maintenance.
    """
    if not enabled:
        return None, None
    if max_queue_size is None:
        max_queue_size = PULSE_ARCHIVE_QUEUE_SIZE if engine_name == "spx_pulse_desk" else 32768
    arch = None
    try:
        arch = ResearchArchive(root_dir, chunk_format=chunk_format)
        arch.recover_incomplete_taps()
        if recover_orphans:
            arch.recover_orphans()
        return arch, AsyncArchiveTap(
            arch,
            max_queue_size=max_queue_size,
            flush_batch_size=flush_batch_size,
            flush_interval_seconds=flush_interval_seconds,
            min_free_gib=min_free_gib,
        )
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
    if raw is None:
        return None
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if not parts:
        raise ResearchArchiveError(f"Invalid --dates whitelist (empty): {raw!r}")
    return parts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Research Archive CLI (Phase A)")
    parser.add_argument("--root-dir", default=".", help="Repository workspace root")
    parser.add_argument("--research-dir", default=str(DEFAULT_RESEARCH_DIR), help="Research archive directory")
    parser.add_argument("--dates", default=None, help="Comma-separated YYYY-MM-DD session dates filter")
    parser.add_argument("--inventory", action="store_true", help="Print read-only local state inventory JSON")
    parser.add_argument("--import-local", action="store_true", help="Import local SQLite state idempotently")
    parser.add_argument("--recover", action="store_true", help="Recover orphan .tmp files / WRITING shards")
    parser.add_argument("--storage-report", action="store_true", help="Print read-only storage breakdown and disk status JSON")
    parser.add_argument("--prune-session-versions", action="store_true", help="Prune verified closed-day session_versions sidecars")
    parser.add_argument("--before", default=None, help="Exclusive YYYY-MM-DD cutoff for --prune-session-versions")
    parser.add_argument("--apply", action="store_true", help="Apply deletions (default is dry-run)")
    parser.add_argument("--no-verify-shards", action="store_true", help="Skip SHA-256 shard verification during dry-run/prune")
    args = parser.parse_args(argv)

    dates = _parse_dates_arg(args.dates)
    ws = Path(args.root_dir)
    research_path = Path(args.research_dir)
    if not research_path.is_absolute():
        research_path = ws / research_path

    if not (args.inventory or args.import_local or args.recover or args.storage_report or args.prune_session_versions):
        parser.error("Specify at least one of --inventory, --import-local, --recover, --storage-report, or --prune-session-versions")
    if args.prune_session_versions and not (args.before or dates):
        parser.error("--prune-session-versions requires --before YYYY-MM-DD and/or --dates YYYY-MM-DD,...")
    if args.prune_session_versions and args.apply and args.no_verify_shards:
        parser.error("--prune-session-versions --apply forbids --no-verify-shards (SHA-256 verification is mandatory)")

    result: dict[str, Any] = {}
    if args.inventory and not (args.import_local or args.recover or args.storage_report or args.prune_session_versions):
        # Strictly read-only: do not even open/create research_archive index when only --inventory is requested
        result["inventory"] = inventory_local_state(ws, dates=dates)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.storage_report and not (args.import_local or args.recover or args.prune_session_versions):
        arch_ro = ResearchArchive(research_path, read_only=True)
        try:
            result["storage_report"] = arch_ro.storage_report()
            if args.inventory:
                result["inventory"] = inventory_local_state(ws, dates=dates)
        finally:
            arch_ro.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.prune_session_versions and not (research_path / "index.sqlite3").is_file():
        raise ResearchArchiveError(f"Refusing to prune session_versions: missing index.sqlite3 at {research_path}")

    prune_ro = bool(args.prune_session_versions and not args.apply and not (args.recover or args.import_local))
    arch = ResearchArchive(
        research_path,
        read_only=prune_ro,
        require_existing_index=bool(args.prune_session_versions),
    )
    try:
        if args.recover:
            result["recover"] = arch.recover_orphans()
        if args.import_local:
            result["import_local"] = import_local_state_to_archive(ws, arch, dates=dates)
        if args.storage_report:
            result["storage_report"] = arch.storage_report()
        if args.prune_session_versions:
            result["prune_session_versions"] = arch.prune_closed_session_versions(
                before_date_et=args.before,
                dates=dates,
                dry_run=not args.apply,
                verify_shards=not args.no_verify_shards,
            )
        if args.inventory:
            result["inventory"] = inventory_local_state(ws, dates=dates, archive=arch)
    finally:
        arch.close()

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _prune_session_versions_readonly_preview(
    arch: ResearchArchive,
    *,
    before_date_et: str | None = None,
    dates: Sequence[str] | None = None,
    verify_shards: bool = True,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read-only preview wrapper delegating to the unified fail-closed eligibility engine."""
    return arch.prune_closed_session_versions(
        before_date_et=before_date_et,
        dates=dates,
        dry_run=True,
        verify_shards=verify_shards,
        now=now,
    )


if __name__ == "__main__":
    raise SystemExit(main())
