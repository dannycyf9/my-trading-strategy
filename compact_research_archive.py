"""Lossless, resumable, bounded-memory research archive compaction and cutover verification CLI.

Safety & integrity guarantees (ADR-033 + Codex re-review fixes A-F / §3):
- `--pilot-day` opens `--source-dir` strictly read-only (`?mode=ro`) and NEVER modifies or deletes it.
- Keeps every logical dataset separate (no cross-source merging of `ws_option_quote` / `pulse_option_quote` / `pulse_flow_ws`).
- Preserves exact `record_uid`, `record_key`, `version`, `revision_type`, `content_hash`, timestamps, metadata, payload, and tie order.
- Tracks progress transactionally in target `compaction_progress` bound to `(source_fingerprint, storage_format, max_shards_cap)`.
  - Mismatched inputs against an existing `COMPLETE` scope raise `ResearchArchiveError`.
  - Retries verify existing target file SHA-256 and never duplicate rows even if manifest export fails.
- Uses bounded-memory time-windowed chunking (`--chunk-window-minutes`, `--max-records-per-chunk`) and
  index-backed Tier 2 copy (`SEARCH records USING INDEX idx_records_filter`, never `SCAN records`).
- Streams ALL gaps from BOTH `archive_gaps` AND `archive_gap_chunks` losslessly (never bridges discrete gaps).
- `--verify-parity` performs FULL bidirectional cutover verification across dataset union, shard hashes/counts,
  `shard_tickers`, canonical event digests, `ResearchIndexReader` dual-reads at key cutoffs, `decision_audit`,
  `daily_manifests`, `stream_health` (exact throttle rule + disconnect windows), and FULL gap multisets (no LIMIT 50).
- `--compact-day` uses per-partition `flock`, immutable filenames, readback verification, and transactional `SUPERSEDED` publication.
"""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import sys
import tempfile
import time
from typing import Any, Iterator
import uuid

import research_archive as ra
from trade_review_data import ResearchIndexReader, parse_ts_strict

GIB = 1024 ** 3
MIB = 1024 ** 2
GAP_CHUNK_MAX_ROWS = 100_000


def _normalize_format(fmt: str) -> str:
    raw = str(fmt or "zstd").strip().lower()
    if raw in ("zstd", "jsonl.zst"):
        return ra._resolve_chunk_format("jsonl.zst")
    if raw in ("gzip", "gz", "jsonl.gz"):
        return "jsonl.gz"
    if raw == "parquet":
        return ra._resolve_chunk_format("parquet")
    raise ra.ResearchArchiveError(f"Unsupported compaction format: {fmt!r}")


def _free_gib(path: Path) -> float:
    probe = path
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return shutil.disk_usage(probe).free / GIB


def _check_free_space(path: Path, min_free_gib: float) -> float:
    avail = _free_gib(path)
    if avail < min_free_gib:
        raise ra.ResearchArchiveError(
            f"Insufficient free disk space on {path}: {avail:.2f} GiB < required {min_free_gib:.2f} GiB"
        )
    return avail


def _peak_rss_mib() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB
    if sys.platform == "darwin":
        return round(rss / MIB, 2)
    return round(rss / 1024.0, 2)


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            try:
                total += (Path(root) / fn).stat().st_size
            except OSError:
                pass
    return total


def _source_fingerprint(src_root: Path, snapshot_id: str | None = None) -> str:
    if snapshot_id:
        return str(snapshot_id)
    idx = src_root / "index.sqlite3"
    st = idx.stat()
    raw = f"{src_root.resolve()}|{st.st_size}|{st.st_mtime_ns}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _canonical_event_bytes(env: dict[str, Any]) -> bytes:
    tup = (
        str(env.get("record_uid") or ""),
        str(env.get("record_key") or ""),
        int(env.get("version") or 1),
        str(env.get("revision_type") or ""),
        str(env.get("content_hash") or ""),
        str(env.get("dataset") or ""),
        str(env.get("session_date_et") or ""),
        str(env.get("ticker") or ""),
        str(env.get("event_at_utc") or ""),
        str(env.get("received_at_utc") or ""),
        ra._canonical_json(env.get("metadata") or {}),
        ra._canonical_json(env.get("payload")),
    )
    return json.dumps(tup, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _canonical_event_digest(env: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical_event_bytes(env)).hexdigest()


def _canonical_gap_tuple(g: dict[str, Any]) -> tuple[Any, ...]:
    notes = str(g.get("notes") or "")
    lost = ra._extract_lost_count(notes, int(g.get("lost_count") or 0))
    return (
        str(g.get("gap_id") or ""),
        str(g.get("session_date_et") or ""),
        str(g.get("dataset") or ""),
        str(g.get("ticker") or "").upper(),
        str(g.get("gap_kind") or ""),
        str(g.get("window_start_utc") or ""),
        str(g.get("window_end_utc") or ""),
        str(g.get("status") or ""),
        notes,
        str(g.get("created_at_utc") or ""),
        str(g.get("updated_at_utc") or ""),
        str(g.get("first_observed_utc") or g.get("created_at_utc") or ""),
        lost,
    )


def _canonical_gap_digest(g: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(_canonical_gap_tuple(g), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _init_progress_table(conn: sqlite3.Connection) -> None:
    with conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS compaction_progress (
                session_date_et TEXT NOT NULL,
                scope_key TEXT NOT NULL,
                source_fingerprint TEXT NOT NULL,
                storage_format TEXT NOT NULL,
                max_shards_cap INTEGER NOT NULL DEFAULT -1,
                status TEXT NOT NULL,
                details_json TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (session_date_et, scope_key)
            )
            """
        )


def _check_progress(
    dst_arch: ra.ResearchArchive,
    *,
    day: str,
    scope_key: str,
    source_fp: str,
    storage_fmt: str,
    cap_val: int,
) -> dict[str, Any] | None:
    """Return cached details dict if scope is already COMPLETE with matching inputs and intact files.

    Raises `ResearchArchiveError` if prior progress exists with mismatched inputs.
    """
    row = dst_arch.conn.execute(
        """
        SELECT source_fingerprint, storage_format, max_shards_cap, status, details_json
          FROM compaction_progress
         WHERE session_date_et = ? AND scope_key = ?
        """,
        (day, scope_key),
    ).fetchone()
    if row is None:
        return None
    if (
        str(row["source_fingerprint"]) != source_fp
        or str(row["storage_format"]) != storage_fmt
        or int(row["max_shards_cap"]) != cap_val
    ):
        raise ra.ResearchArchiveError(
            f"Compaction input mismatch for ({day}, {scope_key}): existing progress does not match "
            f"(source/format/cap). Refusing to reuse stale output directory."
        )
    if str(row["status"]) != "COMPLETE":
        return None
    details = json.loads(str(row["details_json"]))
    for fcheck in details.get("output_files", []):
        p = dst_arch.root_dir / str(fcheck["rel_path"])
        if not p.is_file():
            raise ra.ResearchArchiveError(
                f"Previously completed output file missing for ({day}, {scope_key}): {p}"
            )
        if fcheck.get("sha256") and ra._file_sha256(p) != fcheck["sha256"]:
            raise ra.ResearchArchiveError(
                f"Previously completed output file checksum mismatch for ({day}, {scope_key}): {p}"
            )
    return details


def _record_progress_in_tx(
    conn: sqlite3.Connection,
    *,
    day: str,
    scope_key: str,
    source_fp: str,
    storage_fmt: str,
    cap_val: int,
    details: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT OR REPLACE INTO compaction_progress (
            session_date_et, scope_key, source_fingerprint, storage_format,
            max_shards_cap, status, details_json, updated_at_utc
        ) VALUES (?, ?, ?, ?, ?, 'COMPLETE', ?, ?)
        """,
        (
            day, scope_key, source_fp, storage_fmt, cap_val,
            ra._canonical_json(details), datetime.now(timezone.utc).isoformat(),
        ),
    )


def _save_manifest(path: Path, data: dict[str, Any]) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    with tmp.open("rb") as fh:
        os.fsync(fh.fileno())
    os.replace(str(tmp), str(path))


@contextmanager
def _hold_lock(lock_path: Path) -> Iterator[None]:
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


def _discover_datasets_for_day(conn: sqlite3.Connection, day: str) -> list[str]:
    rows = conn.execute(
        """
        WITH RECURSIVE d(ds) AS (
          SELECT (SELECT MIN(dataset) FROM shards WHERE session_date_et = ?)
          UNION ALL
          SELECT (SELECT MIN(dataset) FROM shards WHERE session_date_et = ? AND dataset > d.ds)
          FROM d WHERE d.ds IS NOT NULL
        )
        SELECT ds FROM d WHERE ds IS NOT NULL
        """,
        (day, day),
    ).fetchall()
    return [str(r[0]) for r in rows]


def _iter_source_shard_rows(
    conn: sqlite3.Connection,
    dataset: str,
    day: str,
    *,
    max_shards: int | None = None,
) -> list[sqlite3.Row]:
    shard_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(shards)").fetchall()}
    has_mode = "index_mode" in shard_cols
    sel_cols = "shard_id, dataset, session_date_et, ticker, rel_path, sha256, byte_size, state, record_count, min_event_at_utc, max_event_at_utc, created_at_utc, finalized_at_utc"
    if has_mode:
        sel_cols += ", COALESCE(storage_format, 'jsonl.gz') AS storage_format, COALESCE(index_mode, 'record') AS index_mode"
    else:
        sel_cols += ", 'jsonl.gz' AS storage_format, 'record' AS index_mode"
    sql = (
        f"SELECT {sel_cols} FROM shards "
        "WHERE dataset = ? AND session_date_et = ? AND state IN ('COMPLETE', 'RECOVERED_COMPLETE') "
        "ORDER BY min_event_at_utc ASC, shard_id ASC"
    )
    if max_shards is not None:
        sql += f" LIMIT {int(max_shards)}"
    return conn.execute(sql, (dataset, day)).fetchall()


def _read_single_shard(root_dir: Path, row: sqlite3.Row) -> tuple[list[dict[str, Any]], int]:
    loaded, st_size, _meta = ra.verify_and_read_shard(root_dir, row, require_sha256=True)
    return loaded, st_size


def _iter_source_envelopes_stream(
    conn: sqlite3.Connection,
    root_dir: Path,
    dataset: str,
    day: str,
    *,
    max_shards: int | None = None,
) -> Iterator[dict[str, Any]]:
    for r in _iter_source_shard_rows(conn, dataset, day, max_shards=max_shards):
        loaded, _ = _read_single_shard(root_dir, r)
        for env in loaded:
            yield env


def _iter_source_gaps_for_day(conn: sqlite3.Connection, root_dir: Path, day: str) -> Iterator[dict[str, Any]]:
    """Stream ALL gaps for `day` from BOTH `archive_gaps` (indexed per dataset) AND `archive_gap_chunks`."""
    tbls = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "archive_gaps" in tbls:
        gap_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(archive_gaps)").fetchall()}
        lost_expr = "lost_count" if "lost_count" in gap_cols else "0"
        first_obs_expr = "first_observed_utc" if "first_observed_utc" in gap_cols else "created_at_utc"
        ds_rows = conn.execute(
            """
            WITH RECURSIVE d(ds) AS (
              SELECT (SELECT MIN(dataset) FROM archive_gaps WHERE session_date_et = ?)
              UNION ALL
              SELECT (SELECT MIN(dataset) FROM archive_gaps WHERE session_date_et = ? AND dataset > d.ds)
              FROM d WHERE d.ds IS NOT NULL
            )
            SELECT ds FROM d WHERE ds IS NOT NULL
            """,
            (day, day),
        ).fetchall()
        for (ds,) in ds_rows:
            cur = conn.execute(
                f"""
                SELECT gap_id, session_date_et, dataset, ticker, gap_kind,
                       window_start_utc, window_end_utc, status, notes,
                       created_at_utc, updated_at_utc, {lost_expr} AS lost_count,
                       {first_obs_expr} AS first_observed_utc
                  FROM archive_gaps
                 WHERE session_date_et = ? AND dataset = ?
                """,
                (day, str(ds)),
            )
            for r in cur:
                notes = str(r["notes"] or "")
                yield {
                    "gap_id": str(r["gap_id"]),
                    "session_date_et": str(r["session_date_et"]),
                    "dataset": str(r["dataset"]),
                    "ticker": str(r["ticker"]),
                    "gap_kind": str(r["gap_kind"]),
                    "window_start_utc": str(r["window_start_utc"]),
                    "window_end_utc": str(r["window_end_utc"]),
                    "status": str(r["status"]),
                    "notes": notes,
                    "created_at_utc": str(r["created_at_utc"]),
                    "updated_at_utc": str(r["updated_at_utc"]),
                    "lost_count": ra._extract_lost_count(notes, int(r["lost_count"] or 0)),
                    "first_observed_utc": str(r["first_observed_utc"] or r["created_at_utc"]),
                }

    if "archive_gap_chunks" in tbls:
        gap_chunk_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(archive_gap_chunks)").fetchall()}
        sha_expr = "sha256" if "sha256" in gap_chunk_cols else "''"
        cnt_expr = "record_count" if "record_count" in gap_chunk_cols else "NULL"
        chunks = conn.execute(
            f"""
            SELECT rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format,
                   {sha_expr} AS sha256, {cnt_expr} AS record_count
              FROM archive_gap_chunks
             WHERE session_date_et = ?
             ORDER BY dataset ASC, chunk_id ASC
            """,
            (day,),
        ).fetchall()
        gap_root = (root_dir / "gap_chunks").resolve()
        for ch in chunks:
            p = (root_dir / str(ch["rel_path"])).resolve()
            try:
                in_gaps = p.is_relative_to(gap_root)
            except ValueError:
                in_gaps = False
            if not in_gaps or not p.is_file():
                raise ra.ResearchArchiveError(f"Source archive_gap_chunk missing or escapes gap_chunks/: {p}")
            exp_sha = str(ch["sha256"] or "").strip().lower()
            if not exp_sha or not ra._HEX64_RE.fullmatch(exp_sha):
                raise ra.ResearchArchiveError(f"Source archive_gap_chunk missing or invalid SHA-256: {p}")
            if ra._file_sha256(p) != exp_sha:
                raise ra.ResearchArchiveError(f"Source archive_gap_chunk SHA-256 mismatch: {p}")
            if ch["record_count"] is not None and int(ch["record_count"]) < 0:
                raise ra.ResearchArchiveError(f"Source archive_gap_chunk has negative record_count: {p}")
            line_count = 0
            with ra._open_chunk_text_read(p, str(ch["storage_format"])) as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    g = json.loads(s)
                    if not isinstance(g, dict):
                        raise ra.ResearchArchiveError(f"Source archive_gap_chunk contains non-dict JSON line: {p}")
                    line_count += 1
                    yield g
            if ch["record_count"] is not None and line_count != int(ch["record_count"]):
                raise ra.ResearchArchiveError(
                    f"Source archive_gap_chunk record_count mismatch: {p} (expected={ch['record_count']} actual={line_count})"
                )


def _expected_throttled_stream_health(
    src_conn: sqlite3.Connection,
    day: str,
    heartbeat_seconds: float = 60.0,
) -> tuple[int, list[tuple[Any, ...]]]:
    """Compute exact expected rows under state-change + `heartbeat_seconds` steady-state throttling."""
    src_total = 0
    kept: list[tuple[Any, ...]] = []
    last_steady_key: tuple[str, str, str, str] | None = None
    last_steady_ts: float | None = None

    cursor = src_conn.execute(
        """
        SELECT recorded_at_utc, session_date_et, stream_kind, status,
               active_ticker, subscribed_contracts_json, error_text, metadata_json
          FROM stream_health
         WHERE session_date_et = ?
         ORDER BY recorded_at_utc ASC, health_id ASC
        """,
        (day,),
    )
    for r in cursor:
        src_total += 1
        rec_at, sd, sk, st, tk, subs, err, meta = r
        is_steady = (str(st) == "market=CONNECTED|flow=CONNECTED" and not str(err or ""))
        if is_steady:
            key = (str(sk), str(st), str(tk), str(err or ""))
            dt = parse_ts_strict(rec_at)
            ts = dt.timestamp() if dt is not None else None
            if (
                last_steady_key == key
                and last_steady_ts is not None
                and ts is not None
                and 0.0 <= (ts - last_steady_ts) < heartbeat_seconds
            ):
                continue
            last_steady_key = key
            last_steady_ts = ts
        else:
            last_steady_key = None
            last_steady_ts = None
        kept.append((str(rec_at), str(sd), str(sk), str(st), str(tk), str(subs), str(err or ""), str(meta)))
    return src_total, kept


def _flush_tier1_window_chunk(
    *,
    dst_arch: ra.ResearchArchive,
    dataset: str,
    day: str,
    envs: list[dict[str, Any]],
    storage_fmt: str,
    chunk_idx: int,
    now_iso: str,
) -> dict[str, Any]:
    envs.sort(key=lambda e: (
        str(e.get("event_at_utc") or ""),
        str(e.get("received_at_utc") or ""),
        str(e.get("record_key") or ""),
        int(e.get("version") or 1),
        str(e.get("record_uid") or ""),
    ))
    ext = ra.format_extension(storage_fmt)
    shard_id = f"{dataset}_{day}_w{chunk_idx:04d}_{uuid.uuid4().hex[:8]}"
    rel_dir = Path("shards") / dataset / day / "_chunks"
    abs_dir = dst_arch.root_dir / rel_dir
    abs_dir.mkdir(parents=True, exist_ok=True)
    rel_path = rel_dir / f"{shard_id}{ext}"
    final_path = dst_arch.root_dir / rel_path
    tmp_path = abs_dir / f"{shard_id}{ext}.tmp"

    try:
        ra.write_chunk_envelopes(tmp_path, envs, storage_fmt)
        with tmp_path.open("rb") as fh:
            os.fsync(fh.fileno())
        os.replace(str(tmp_path), str(final_path))
        ra._fsync_dir(abs_dir)

        # Bounded readback verification against written chunk only (NOT whole day in RAM)
        written_counter = Counter(_canonical_event_digest(e) for e in envs)
        read_envs = ra.read_chunk_envelopes(final_path, storage_fmt)
        read_counter = Counter(_canonical_event_digest(e) for e in read_envs)
        if len(read_envs) != len(envs) or read_counter != written_counter:
            raise ra.ResearchArchiveError(f"Readback verification failed for {dataset}/{day} chunk {shard_id}")

        sha = ra._file_sha256(final_path)
        bsz = final_path.stat().st_size
    except Exception:
        tmp_path.unlink(missing_ok=True)
        final_path.unlink(missing_ok=True)
        raise
    min_ev = min(str(e.get("event_at_utc") or "") for e in envs)
    max_ev = max(str(e.get("event_at_utc") or "") for e in envs)
    min_rc = min(str(e.get("received_at_utc") or "") for e in envs)
    max_rc = max(str(e.get("received_at_utc") or "") for e in envs)
    tk_stats = ra._summarize_shard_tickers(envs)
    shard_tk = tk_stats[0][0] if len(tk_stats) == 1 else "*"
    return {
        "shard_id": shard_id,
        "dataset": dataset,
        "session_date_et": day,
        "ticker": shard_tk,
        "rel_path": str(rel_path),
        "record_count": len(envs),
        "min_event_at_utc": min_ev,
        "max_event_at_utc": max_ev,
        "min_received_at_utc": min_rc,
        "max_received_at_utc": max_rc,
        "sha256": sha,
        "byte_size": bsz,
        "created_at_utc": now_iso,
        "storage_format": storage_fmt,
        "tk_stats": tk_stats,
    }


def _publish_tier1_chunks_and_progress(
    *,
    dst_arch: ra.ResearchArchive,
    dataset: str,
    day: str,
    chunk_metas: list[dict[str, Any]],
    source_fp: str,
    storage_fmt: str,
    cap_val: int,
    details: dict[str, Any],
) -> None:
    """Atomically publish all chunks + `shard_tickers` + `compaction_progress` in ONE transaction."""
    with dst_arch.conn:
        for cm in chunk_metas:
            dst_arch.conn.execute(
                """
                INSERT INTO shards (
                    shard_id, dataset, session_date_et, ticker, rel_path,
                    state, record_count, min_event_at_utc, max_event_at_utc,
                    sha256, byte_size, created_at_utc, finalized_at_utc,
                    storage_format, index_mode, min_received_at_utc, max_received_at_utc
                ) VALUES (?, ?, ?, ?, ?, 'COMPLETE', ?, ?, ?, ?, ?, ?, ?, ?, 'chunk', ?, ?)
                """,
                (
                    cm["shard_id"], cm["dataset"], cm["session_date_et"], cm["ticker"], cm["rel_path"],
                    cm["record_count"], cm["min_event_at_utc"], cm["max_event_at_utc"],
                    cm["sha256"], cm["byte_size"], cm["created_at_utc"], cm["created_at_utc"],
                    cm["storage_format"], cm["min_received_at_utc"], cm["max_received_at_utc"],
                ),
            )
            dst_arch.conn.executemany(
                """
                INSERT OR REPLACE INTO shard_tickers (
                    shard_id, dataset, session_date_et, ticker, record_count,
                    min_event_at_utc, max_event_at_utc, min_received_at_utc, max_received_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (cm["shard_id"], dataset, day, tk, cnt, mn_e, mx_e, mn_r, mx_r)
                    for tk, cnt, mn_e, mx_e, mn_r, mx_r in cm["tk_stats"]
                ],
            )
        _record_progress_in_tx(
            dst_arch.conn,
            day=day,
            scope_key=f"dataset:{dataset}",
            source_fp=source_fp,
            storage_fmt=storage_fmt,
            cap_val=cap_val,
            details=details,
        )


def _copy_tier2_dataset_indexed(
    *,
    src_conn: sqlite3.Connection,
    src_root: Path,
    dst_arch: ra.ResearchArchive,
    dataset: str,
    day: str,
    source_fp: str,
    storage_fmt: str,
    cap_val: int,
    max_shards: int | None = None,
) -> dict[str, Any]:
    """Copy a Tier 2 dataset using `idx_records_filter` (NEVER `SCAN records`) + single-tx progress."""
    shards = _iter_source_shard_rows(src_conn, dataset, day, max_shards=max_shards)
    by_ticker: dict[str, set[str]] = {}
    output_files: list[dict[str, str]] = []
    copied_bytes = 0
    for s in shards:
        rel = str(s["rel_path"])
        _loaded, _sz, _meta = ra.verify_and_read_shard(src_root, s, require_sha256=True)
        src_p = src_root / rel
        dst_p = dst_arch.root_dir / rel
        dst_p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(src_p), str(dst_p))
        copied_bytes += dst_p.stat().st_size
        output_files.append({"rel_path": rel, "sha256": ra._file_sha256(dst_p)})
        by_ticker.setdefault(str(s["ticker"]), set()).add(str(s["shard_id"]))

    copied_records = 0
    with dst_arch.conn:
        for s in shards:
            dst_arch.conn.execute(
                """
                INSERT OR REPLACE INTO shards (
                    shard_id, dataset, session_date_et, ticker, rel_path,
                    state, record_count, min_event_at_utc, max_event_at_utc,
                    sha256, byte_size, created_at_utc, finalized_at_utc,
                    storage_format, index_mode
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'jsonl.gz', 'record')
                """,
                (
                    s["shard_id"], s["dataset"], s["session_date_et"], s["ticker"], s["rel_path"],
                    s["state"], s["record_count"], s["min_event_at_utc"], s["max_event_at_utc"],
                    s["sha256"], s["byte_size"], s["created_at_utc"], s["finalized_at_utc"],
                ),
            )
        # Indexed partition batch fetch using idx_records_filter (dataset, session_date_et, ticker, event_at_utc)
        for tk, allowed_sids in sorted(by_ticker.items()):
            cur = src_conn.execute(
                """
                SELECT record_uid, record_key, version, revision_type, content_hash,
                       dataset, session_date_et, ticker, event_at_utc, received_at_utc,
                       shard_id, line_index, metadata_json
                  FROM records
                 WHERE dataset = ? AND session_date_et = ? AND ticker = ?
                """,
                (dataset, day, tk),
            )
            batch: list[tuple[Any, ...]] = []
            for r in cur:
                if str(r["shard_id"]) not in allowed_sids:
                    continue
                batch.append(tuple(r))
                if len(batch) >= 2000:
                    dst_arch.conn.executemany(
                        """
                        INSERT OR REPLACE INTO records (
                            record_uid, record_key, version, revision_type, content_hash,
                            dataset, session_date_et, ticker, event_at_utc, received_at_utc,
                            shard_id, line_index, metadata_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        batch,
                    )
                    copied_records += len(batch)
                    batch.clear()
            if batch:
                dst_arch.conn.executemany(
                    """
                    INSERT OR REPLACE INTO records (
                        record_uid, record_key, version, revision_type, content_hash,
                        dataset, session_date_et, ticker, event_at_utc, received_at_utc,
                        shard_id, line_index, metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    batch,
                )
                copied_records += len(batch)
        details = {
            "status": "COMPLETE",
            "tier": 2,
            "tier2_files": len(shards),
            "tier2_bytes": copied_bytes,
            "tier2_records": copied_records,
            "output_files": output_files,
        }
        _record_progress_in_tx(
            dst_arch.conn,
            day=day,
            scope_key=f"dataset:{dataset}",
            source_fp=source_fp,
            storage_fmt=storage_fmt,
            cap_val=cap_val,
            details=details,
        )
    return details


def _compact_gaps_streaming_for_day(
    *,
    src_conn: sqlite3.Connection,
    src_root: Path,
    dst_arch: ra.ResearchArchive,
    day: str,
    storage_fmt: str,
    source_fp: str,
    cap_val: int,
) -> dict[str, Any]:
    """Stream ALL gaps from `archive_gaps` + `archive_gap_chunks` into bounded `.jsonl.zst` chunks."""
    gap_fmt = "jsonl.zst" if storage_fmt == "parquet" else storage_fmt
    ext = ra.format_extension(gap_fmt)
    now_iso = datetime.now(timezone.utc).isoformat()
    buckets: dict[str, list[dict[str, Any]]] = {}
    written_chunks: list[dict[str, Any]] = []
    total_rows = 0
    total_bytes = 0

    def flush_ds(ds: str, items: list[dict[str, Any]]) -> None:
        nonlocal total_bytes
        if not items:
            return
        chunk_id = f"gaps_{ra._sanitize_segment(ds)}_{day}_{uuid.uuid4().hex[:8]}"
        rel_dir = Path("gap_chunks") / day
        abs_dir = dst_arch.root_dir / rel_dir
        abs_dir.mkdir(parents=True, exist_ok=True)
        rel_path = rel_dir / f"{chunk_id}{ext}"
        final_path = dst_arch.root_dir / rel_path
        tmp_path = abs_dir / f"{chunk_id}{ext}.tmp"
        with ra._open_chunk_text_write(tmp_path, gap_fmt) as fh:
            for obj in items:
                fh.write(ra._canonical_json(obj))
                fh.write("\n")
        with tmp_path.open("rb") as fh:
            os.fsync(fh.fileno())
        os.replace(str(tmp_path), str(final_path))
        ra._fsync_dir(abs_dir)

        sha = ra._file_sha256(final_path)
        bsz = final_path.stat().st_size
        total_bytes += bsz
        written_chunks.append({
            "chunk_id": chunk_id,
            "session_date_et": day,
            "dataset": ds,
            "rel_path": str(rel_path),
            "storage_format": gap_fmt,
            "record_count": len(items),
            "min_window_start_utc": min(x["window_start_utc"] for x in items),
            "max_window_end_utc": max(x["window_end_utc"] for x in items),
            "min_created_at_utc": min(x["created_at_utc"] for x in items),
            "max_created_at_utc": max(x["created_at_utc"] for x in items),
            "sha256": sha,
            "byte_size": bsz,
            "created_at_utc": now_iso,
        })

    for g in _iter_source_gaps_for_day(src_conn, src_root, day):
        ds = str(g["dataset"])
        buf = buckets.setdefault(ds, [])
        buf.append(g)
        total_rows += 1
        if len(buf) >= GAP_CHUNK_MAX_ROWS:
            flush_ds(ds, buf)
            buf.clear()

    for ds, buf in sorted(buckets.items()):
        if buf:
            flush_ds(ds, buf)
            buf.clear()

    details = {
        "source_gap_rows": total_rows,
        "gap_chunks_written": len(written_chunks),
        "gap_chunk_bytes": total_bytes,
        "output_files": [{"rel_path": c["rel_path"], "sha256": c["sha256"]} for c in written_chunks],
    }
    with dst_arch.conn:
        for c in written_chunks:
            dst_arch.conn.execute(
                """
                INSERT OR REPLACE INTO archive_gap_chunks (
                    chunk_id, session_date_et, dataset, rel_path, storage_format,
                    record_count, min_window_start_utc, max_window_end_utc,
                    min_created_at_utc, max_created_at_utc, sha256, byte_size, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    c["chunk_id"], c["session_date_et"], c["dataset"], c["rel_path"], c["storage_format"],
                    c["record_count"], c["min_window_start_utc"], c["max_window_end_utc"],
                    c["min_created_at_utc"], c["max_created_at_utc"], c["sha256"], c["byte_size"], c["created_at_utc"],
                ),
            )
        _record_progress_in_tx(
            dst_arch.conn,
            day=day,
            scope_key="gaps",
            source_fp=source_fp,
            storage_fmt=storage_fmt,
            cap_val=cap_val,
            details=details,
        )
    return details


def pilot_compact_day(
    *,
    day: str,
    source_dir: Path,
    output_dir: Path,
    storage_format: str = "zstd",
    max_shards_per_dataset: int | None = None,
    chunk_window_minutes: int = 15,
    max_records_per_chunk: int = 50_000,
    min_free_gib: float = 1.5,
    source_snapshot_id: str | None = None,
) -> dict[str, Any]:
    """Build an isolated, lossless, multi-day-safe compacted copy of `day` from `source_dir` into `output_dir`."""
    t0 = time.monotonic()
    src_root = Path(source_dir)
    dst_root = Path(output_dir)
    if src_root.resolve() == dst_root.resolve():
        raise ra.ResearchArchiveError("--output-dir must be separate from --source-dir")
    src_idx = src_root / "index.sqlite3"
    if not src_idx.is_file():
        raise ra.ResearchArchiveError(f"Source index not found: {src_idx}")
    fmt = _normalize_format(storage_format)
    cap_val = int(max_shards_per_dataset) if max_shards_per_dataset is not None else -1
    window_secs = max(60, int(chunk_window_minutes) * 60)
    max_recs = max(100, int(max_records_per_chunk))
    source_fp = _source_fingerprint(src_root, source_snapshot_id)

    dst_root.mkdir(parents=True, exist_ok=True)
    out_free = _check_free_space(dst_root, min_free_gib)
    tmp_free = _free_gib(Path(tempfile.gettempdir()))

    src_conn = sqlite3.connect(f"{src_idx.resolve().as_uri()}?mode=ro", uri=True, timeout=30.0)
    src_conn.row_factory = sqlite3.Row
    dst_arch = ra.ResearchArchive(dst_root, chunk_format=fmt)
    try:
        _init_progress_table(dst_arch.conn)
        datasets = _discover_datasets_for_day(src_conn, day)
        now_iso = datetime.now(timezone.utc).isoformat()
        ds_summary: dict[str, Any] = {}

        for ds in datasets:
            scope = f"dataset:{ds}"
            existing = _check_progress(
                dst_arch, day=day, scope_key=scope, source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val
            )
            if existing is not None:
                ds_summary[ds] = existing
                continue

            _check_free_space(dst_root, min_free_gib)
            ds_t0 = time.monotonic()
            if ds in ra.HIGH_FREQ_STREAM_DATASETS:
                src_rows = _iter_source_shard_rows(src_conn, ds, day, max_shards=max_shards_per_dataset)
                buf: list[dict[str, Any]] = []
                cur_bucket: int | None = None
                chunk_metas: list[dict[str, Any]] = []
                chunk_idx = 0
                src_bytes = 0
                total_recs = 0
                total_target_bytes = 0

                for r in src_rows:
                    loaded, st_sz = _read_single_shard(src_root, r)
                    src_bytes += st_sz
                    for env in loaded:
                        ev_dt = parse_ts_strict(env.get("event_at_utc"))
                        ev_bucket = int(ev_dt.timestamp()) // window_secs if ev_dt is not None else -1
                        if buf and (len(buf) >= max_recs or (cur_bucket is not None and ev_bucket != cur_bucket)):
                            cm = _flush_tier1_window_chunk(
                                dst_arch=dst_arch, dataset=ds, day=day, envs=buf,
                                storage_fmt=fmt, chunk_idx=chunk_idx, now_iso=now_iso,
                            )
                            chunk_metas.append(cm)
                            total_recs += cm["record_count"]
                            total_target_bytes += cm["byte_size"]
                            chunk_idx += 1
                            buf = []
                        buf.append(env)
                        cur_bucket = ev_bucket
                if buf:
                    cm = _flush_tier1_window_chunk(
                        dst_arch=dst_arch, dataset=ds, day=day, envs=buf,
                        storage_fmt=fmt, chunk_idx=chunk_idx, now_iso=now_iso,
                    )
                    chunk_metas.append(cm)
                    total_recs += cm["record_count"]
                    total_target_bytes += cm["byte_size"]

                details = {
                    "status": "COMPLETE",
                    "tier": 1,
                    "source_shards": len(src_rows),
                    "record_count": total_recs,
                    "chunk_count": len(chunk_metas),
                    "source_bytes": src_bytes,
                    "target_bytes": total_target_bytes,
                    "output_files": [{"rel_path": c["rel_path"], "sha256": c["sha256"]} for c in chunk_metas],
                    "elapsed_s": round(time.monotonic() - ds_t0, 3),
                }
                _publish_tier1_chunks_and_progress(
                    dst_arch=dst_arch, dataset=ds, day=day, chunk_metas=chunk_metas,
                    source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val, details=details,
                )
                if chunk_metas:
                    with dst_arch._hold_session_version_lock(day):
                        vconn = dst_arch._open_session_version_db(day)
                        try:
                            dst_arch._sync_session_versions_locked(vconn, ds, day)
                        finally:
                            vconn.close()
                ds_summary[ds] = details
            else:
                details = _copy_tier2_dataset_indexed(
                    src_conn=src_conn, src_root=src_root, dst_arch=dst_arch, dataset=ds, day=day,
                    source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val, max_shards=max_shards_per_dataset,
                )
                details["elapsed_s"] = round(time.monotonic() - ds_t0, 3)
                ds_summary[ds] = details

        # Meta: daily_manifests & decision_audit
        meta_details = _check_progress(
            dst_arch, day=day, scope_key="meta", source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val
        )
        if meta_details is None:
            dm_rows = src_conn.execute(
                "SELECT * FROM daily_manifests WHERE session_date_et = ?", (day,)
            ).fetchall()
            da_rows = src_conn.execute(
                "SELECT * FROM decision_audit WHERE session_date_et = ?", (day,)
            ).fetchall()
            meta_details = {
                "daily_manifests_copied": len(dm_rows),
                "decision_audit_copied": len(da_rows),
                "output_files": [],
            }
            with dst_arch.conn:
                if dm_rows:
                    dst_arch.conn.executemany(
                        "INSERT OR REPLACE INTO daily_manifests VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [tuple(r) for r in dm_rows],
                    )
                if da_rows:
                    dst_arch.conn.executemany(
                        "INSERT OR REPLACE INTO decision_audit VALUES (?,?,?,?,?,?,?)",
                        [tuple(r) for r in da_rows],
                    )
                _record_progress_in_tx(
                    dst_arch.conn, day=day, scope_key="meta", source_fp=source_fp,
                    storage_fmt=fmt, cap_val=cap_val, details=meta_details,
                )

        # stream_health (exact 60s steady-state throttling)
        sh_details = _check_progress(
            dst_arch, day=day, scope_key="stream_health", source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val
        )
        if sh_details is None:
            sh_src, kept_rows = _expected_throttled_stream_health(src_conn, day)
            sh_details = {
                "stream_health_source_rows": sh_src,
                "stream_health_kept_rows": len(kept_rows),
                "output_files": [],
            }
            with dst_arch.conn:
                dst_arch.conn.execute("DELETE FROM stream_health WHERE session_date_et = ?", (day,))
                if kept_rows:
                    dst_arch.conn.executemany(
                        """
                        INSERT INTO stream_health (
                            recorded_at_utc, session_date_et, stream_kind, status,
                            active_ticker, subscribed_contracts_json, error_text, metadata_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        kept_rows,
                    )
                _record_progress_in_tx(
                    dst_arch.conn, day=day, scope_key="stream_health", source_fp=source_fp,
                    storage_fmt=fmt, cap_val=cap_val, details=sh_details,
                )

        # archive_gaps + archive_gap_chunks (lossless streaming)
        gap_details = _check_progress(
            dst_arch, day=day, scope_key="gaps", source_fp=source_fp, storage_fmt=fmt, cap_val=cap_val
        )
        if gap_details is None:
            gap_details = _compact_gaps_streaming_for_day(
                src_conn=src_conn, src_root=src_root, dst_arch=dst_arch, day=day,
                storage_fmt=fmt, source_fp=source_fp, cap_val=cap_val,
            )

        # archive_sampling_intervals (lossless copy if present in source)
        src_tbls = {str(r[0]) for r in src_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "archive_sampling_intervals" in src_tbls:
            si_rows = src_conn.execute(
                """
                SELECT interval_id, session_date_et, dataset, ticker, sampling_kind,
                       heartbeat_seconds, window_start_utc, window_end_utc,
                       first_observed_utc, last_observed_utc, suppressed_count,
                       created_at_utc, updated_at_utc
                  FROM archive_sampling_intervals
                 WHERE session_date_et = ?
                """,
                (day,),
            ).fetchall()
            if si_rows:
                with dst_arch._lock, dst_arch.conn:
                    dst_arch.conn.executemany(
                        """
                        INSERT OR REPLACE INTO archive_sampling_intervals (
                            interval_id, session_date_et, dataset, ticker, sampling_kind,
                            heartbeat_seconds, window_start_utc, window_end_utc,
                            first_observed_utc, last_observed_utc, suppressed_count,
                            created_at_utc, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [tuple(r) for r in si_rows],
                    )

        ic = dst_arch.conn.execute("PRAGMA integrity_check").fetchone()[0]
        if str(ic).lower() != "ok":
            raise ra.ResearchArchiveError(f"Target index integrity check failed: {ic}")

        result = {
            "day": day,
            "source_dir": str(src_root.resolve()),
            "output_dir": str(dst_root.resolve()),
            "source_fingerprint": source_fp,
            "storage_format": fmt,
            "max_shards_per_dataset": max_shards_per_dataset,
            "chunk_window_minutes": chunk_window_minutes,
            "max_records_per_chunk": max_recs,
            "datasets": ds_summary,
            "daily_manifests_copied": meta_details["daily_manifests_copied"],
            "decision_audit_copied": meta_details["decision_audit_copied"],
            "stream_health_source_rows": sh_details["stream_health_source_rows"],
            "stream_health_kept_rows": sh_details["stream_health_kept_rows"],
            "source_gap_rows": gap_details["source_gap_rows"],
            "gap_chunks_written": gap_details["gap_chunks_written"],
            "gap_chunk_bytes": gap_details["gap_chunk_bytes"],
            "integrity_check": str(ic),
            "target_index_bytes": dst_arch.index_path.stat().st_size,
            "resources": {
                "peak_rss_mib": _peak_rss_mib(),
                "output_free_gib_start": round(out_free, 2),
                "output_free_gib_end": round(_free_gib(dst_root), 2),
                "tmp_free_gib": round(tmp_free, 2),
                "session_versions_bytes": _dir_size_bytes(dst_arch.session_versions_dir),
            },
            "total_elapsed_s": round(time.monotonic() - t0, 3),
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        # Manifest is informational export only; authoritative state lives in `compaction_progress`.
        _save_manifest(dst_root / "compaction_manifest.json", result)
        return result
    finally:
        src_conn.close()
        dst_arch.close()


def verify_parity(
    *,
    source_dir: Path,
    target_dir: Path,
    day: str,
    datasets: list[str] | None = None,
    max_shards_per_dataset: int | None = None,
) -> dict[str, Any]:
    """Full bidirectional cutover parity verification (Fix B + Fix C).

    Checks dataset union, target shard file SHA-256/counts, `shard_tickers` exact parity,
    streaming canonical event digests, `ResearchIndexReader` dual-read parity at key cutoffs,
    `decision_audit`, `daily_manifests`, `stream_health` (throttled rows + disconnect windows),
    and FULL bidirectional `archive_gaps` + `archive_gap_chunks` multisets (no LIMIT 50).
    """
    src_root = Path(source_dir)
    dst_root = Path(target_dir)
    src_idx = src_root / "index.sqlite3"
    dst_idx = dst_root / "index.sqlite3"
    if not src_idx.is_file() or not dst_idx.is_file():
        raise ra.ResearchArchiveError("Both source and target index.sqlite3 must exist")

    report: dict[str, Any] = {
        "day": day,
        "verification_scope": "PARTIAL_SAMPLE" if max_shards_per_dataset is not None else "FULL_DAY",
        "datasets": {},
        "ok": True,
        "errors": [],
    }
    src_conn = sqlite3.connect(f"{src_idx.resolve().as_uri()}?mode=ro", uri=True, timeout=30.0)
    src_conn.row_factory = sqlite3.Row
    with closing(ra.ResearchArchive(dst_root, read_only=True)) as dst_arch, \
         closing(ResearchIndexReader(src_root)) as src_reader, \
         closing(ResearchIndexReader(dst_root)) as dst_reader:
        try:
            # 1) Dataset union
            src_ds = set(_discover_datasets_for_day(src_conn, day))
            dst_ds = set(_discover_datasets_for_day(dst_arch.conn, day))
            ds_list = sorted(set(datasets)) if datasets else sorted(src_ds | dst_ds)

            dst_shard_cols = {str(r[1]) for r in dst_arch.conn.execute("PRAGMA table_info(shards)").fetchall()}
            dst_tbls = {str(r[0]) for r in dst_arch.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}

            for ds in ds_list:
                # Stream canonical SHA-256 digests from source (bounded memory)
                src_digests: Counter[str] = Counter()
                src_count = 0
                src_min_rc: str | None = None
                src_max_rc: str | None = None
                sample_tks: set[str] = set()
                for env in _iter_source_envelopes_stream(src_conn, src_root, ds, day, max_shards=max_shards_per_dataset):
                    src_digests[_canonical_event_digest(env)] += 1
                    src_count += 1
                    rc = str(env.get("received_at_utc") or "")
                    if rc:
                        src_min_rc = rc if src_min_rc is None or rc < src_min_rc else src_min_rc
                        src_max_rc = rc if src_max_rc is None or rc > src_max_rc else src_max_rc
                    if len(sample_tks) < 3:
                        sample_tks.add(str(env.get("ticker") or "").upper())

                # Verify target shard integrity + shard_tickers + stream canonical digests
                dst_digests: Counter[str] = Counter()
                dst_count = 0
                dst_rows = dst_arch.conn.execute(
                    f"""
                    SELECT shard_id, rel_path, sha256, record_count,
                           {'COALESCE(storage_format, \'jsonl.gz\')' if 'storage_format' in dst_shard_cols else '\'jsonl.gz\''} AS storage_format,
                           {'COALESCE(index_mode, \'record\')' if 'index_mode' in dst_shard_cols else '\'record\''} AS index_mode
                      FROM shards
                     WHERE dataset = ? AND session_date_et = ?
                       AND state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                     ORDER BY min_event_at_utc ASC, shard_id ASC
                    """,
                    (ds, day),
                ).fetchall()

                ticker_errors: list[str] = []
                for dr in dst_rows:
                    p = dst_root / str(dr["rel_path"])
                    if not p.is_file():
                        report["ok"] = False
                        report["errors"].append(f"{day} {ds} shard={dr['shard_id']}: missing target file {dr['rel_path']}")
                        continue
                    if dr["sha256"] and ra._file_sha256(p) != str(dr["sha256"]):
                        report["ok"] = False
                        report["errors"].append(f"{day} {ds} shard={dr['shard_id']}: sha256 mismatch")
                    envs = ra.read_chunk_envelopes(p, str(dr["storage_format"]))
                    if len(envs) != int(dr["record_count"] or 0):
                        report["ok"] = False
                        report["errors"].append(
                            f"{day} {ds} shard={dr['shard_id']}: record_count mismatch index={dr['record_count']} file={len(envs)}"
                        )
                    for env in envs:
                        dst_digests[_canonical_event_digest(env)] += 1
                        dst_count += 1
                    if str(dr["index_mode"]) == "chunk":
                        if "shard_tickers" not in dst_tbls:
                            ticker_errors.append(f"{day} {ds} shard={dr['shard_id']}: shard_tickers table missing")
                        else:
                            expected_tk = {
                                (tk, cnt, mn_e, mx_e, mn_r, mx_r)
                                for tk, cnt, mn_e, mx_e, mn_r, mx_r in ra._summarize_shard_tickers(envs)
                            }
                            actual_tk = {
                                (str(r[0]), int(r[1]), str(r[2] or ""), str(r[3] or ""), str(r[4] or ""), str(r[5] or ""))
                                for r in dst_arch.conn.execute(
                                    """
                                    SELECT ticker, record_count, min_event_at_utc, max_event_at_utc,
                                           min_received_at_utc, max_received_at_utc
                                      FROM shard_tickers
                                     WHERE shard_id = ?
                                    """,
                                    (str(dr["shard_id"]),),
                                ).fetchall()
                            }
                            if expected_tk != actual_tk:
                                missing_tks = sorted({t[0] for t in (expected_tk - actual_tk)})
                                extra_tks = sorted({t[0] for t in (actual_tk - expected_tk)})
                                ticker_errors.append(
                                    f"{day} {ds} shard={dr['shard_id']}: shard_tickers mismatch missing={missing_tks} extra={extra_tks}"
                                )

                if ticker_errors:
                    report["ok"] = False
                    report["errors"].extend(ticker_errors)

                matched = src_digests == dst_digests
                ds_rep: dict[str, Any] = {
                    "source_count": src_count,
                    "target_count": dst_count,
                    "exact_multiset_match": matched,
                }
                if not matched:
                    report["ok"] = False
                    missing = sum((src_digests - dst_digests).values())
                    extra = sum((dst_digests - src_digests).values())
                    ds_rep["missing_in_target"] = missing
                    ds_rep["extra_in_target"] = extra
                    report["errors"].append(f"{day} {ds}: event mismatch missing={missing}, extra={extra}")

                # Dual-read ResearchIndexReader parity at key cutoffs (only when FULL_DAY)
                if max_shards_per_dataset is None and src_count > 0 and src_max_rc:
                    cutoffs = sorted({x for x in (src_min_rc, src_max_rc) if x})
                    for c_iso in cutoffs:
                        c_dt = parse_ts_strict(c_iso)
                        if c_dt is None:
                            continue
                        s_envs, _ = src_reader.query_records_sampled(
                            dataset=ds, session_date_et=day, cutoff_utc=c_dt, latest_only=False
                        )
                        d_envs, _ = dst_reader.query_records_sampled(
                            dataset=ds, session_date_et=day, cutoff_utc=c_dt, latest_only=False
                        )
                        s_keys = [(e.get("record_uid"), e.get("record_key"), e.get("version")) for e in s_envs]
                        d_keys = [(e.get("record_uid"), e.get("record_key"), e.get("version")) for e in d_envs]
                        if s_keys != d_keys:
                            report["ok"] = False
                            report["errors"].append(
                                f"{day} {ds}: reader mismatch at cutoff={c_iso} src={len(s_keys)} dst={len(d_keys)}"
                            )
                    # Per-contract reader parity check (catches dropped shard_tickers!)
                    for tk in sorted(sample_tks):
                        c_dt = parse_ts_strict(src_max_rc)
                        if c_dt is None:
                            continue
                        s_envs, _ = src_reader.query_records_sampled(
                            dataset=ds, session_date_et=day, ticker=tk, cutoff_utc=c_dt, latest_only=False
                        )
                        d_envs, _ = dst_reader.query_records_sampled(
                            dataset=ds, session_date_et=day, ticker=tk, cutoff_utc=c_dt, latest_only=False
                        )
                        if len(s_envs) != len(d_envs):
                            report["ok"] = False
                            report["errors"].append(
                                f"{day} {ds} ticker={tk}: per-contract reader mismatch src={len(s_envs)} dst={len(d_envs)}"
                            )
                if src_reader.shard_errors or dst_reader.shard_errors:
                    report["ok"] = False
                    report["errors"].append(
                        f"{day} {ds}: shard_errors src={src_reader.shard_errors} dst={dst_reader.shard_errors}"
                    )
                report["datasets"][ds] = ds_rep

            # 2) decision_audit exact parity
            src_audits = Counter(
                tuple(r) for r in src_conn.execute(
                    "SELECT audit_id, engine, session_date_et, ticker, decided_at_utc, status, payload_json FROM decision_audit WHERE session_date_et = ?",
                    (day,),
                ).fetchall()
            )
            dst_audits = Counter(
                tuple(r) for r in dst_arch.conn.execute(
                    "SELECT audit_id, engine, session_date_et, ticker, decided_at_utc, status, payload_json FROM decision_audit WHERE session_date_et = ?",
                    (day,),
                ).fetchall()
            )
            if src_audits != dst_audits:
                report["ok"] = False
                report["errors"].append(
                    f"{day} decision_audit: mismatch src={sum(src_audits.values())} dst={sum(dst_audits.values())}"
                )
            report["decision_audit_match"] = (src_audits == dst_audits)

            # 3) daily_manifests exact parity
            src_dm = Counter(
                tuple(r) for r in src_conn.execute(
                    "SELECT session_date_et, dataset, ticker, status, expected_count, observed_count, missing_windows_json, flags_json, notes, updated_at_utc FROM daily_manifests WHERE session_date_et = ?",
                    (day,),
                ).fetchall()
            )
            dst_dm = Counter(
                tuple(r) for r in dst_arch.conn.execute(
                    "SELECT session_date_et, dataset, ticker, status, expected_count, observed_count, missing_windows_json, flags_json, notes, updated_at_utc FROM daily_manifests WHERE session_date_et = ?",
                    (day,),
                ).fetchall()
            )
            if src_dm != dst_dm:
                report["ok"] = False
                report["errors"].append(
                    f"{day} daily_manifests: mismatch src={sum(src_dm.values())} dst={sum(dst_dm.values())}"
                )
            report["daily_manifests_match"] = (src_dm == dst_dm)

            # 4) stream_health parity under exact 60s steady-state throttle rule
            _sh_src_tot, expected_sh = _expected_throttled_stream_health(src_conn, day)
            actual_sh = [
                (str(r[0]), str(r[1]), str(r[2]), str(r[3]), str(r[4]), str(r[5]), str(r[6] or ""), str(r[7]))
                for r in dst_arch.conn.execute(
                    """
                    SELECT recorded_at_utc, session_date_et, stream_kind, status,
                           active_ticker, subscribed_contracts_json, error_text, metadata_json
                      FROM stream_health
                     WHERE session_date_et = ?
                     ORDER BY recorded_at_utc ASC, health_id ASC
                    """,
                    (day,),
                ).fetchall()
            ]
            sh_match = Counter(expected_sh) == Counter(actual_sh)
            if not sh_match:
                report["ok"] = False
                report["errors"].append(
                    f"{day} stream_health: mismatch expected_throttled={len(expected_sh)} actual={len(actual_sh)}"
                )
            report["stream_health_match"] = sh_match

            # 5) FULL bidirectional archive_gaps + archive_gap_chunks parity (NO LIMIT 50!)
            src_gaps: Counter[str] = Counter()
            src_gap_cnt = 0
            dst_gaps: Counter[str] = Counter()
            dst_gap_cnt = 0
            gap_read_err = False
            try:
                for g in _iter_source_gaps_for_day(src_conn, src_root, day):
                    src_gaps[_canonical_gap_digest(g)] += 1
                    src_gap_cnt += 1
            except ra.ResearchArchiveError as exc:
                gap_read_err = True
                report["ok"] = False
                report["errors"].append(f"{day} source archive_gaps integrity error: {exc}")
            try:
                for g in _iter_source_gaps_for_day(dst_arch.conn, dst_root, day):
                    dst_gaps[_canonical_gap_digest(g)] += 1
                    dst_gap_cnt += 1
            except ra.ResearchArchiveError as exc:
                gap_read_err = True
                report["ok"] = False
                report["errors"].append(f"{day} target archive_gaps integrity error: {exc}")
            report["source_gap_count"] = src_gap_cnt
            report["target_gap_count"] = dst_gap_cnt
            gap_match = (not gap_read_err) and (src_gaps == dst_gaps)
            report["gap_mismatches"] = sum((src_gaps - dst_gaps).values()) + sum((dst_gaps - src_gaps).values())
            if not gap_match and not gap_read_err:
                report["ok"] = False
                report["errors"].append(
                    f"{day} archive_gaps: mismatch missing={sum((src_gaps - dst_gaps).values())} "
                    f"extra={sum((dst_gaps - src_gaps).values())} src={src_gap_cnt} dst={dst_gap_cnt}"
                )

            # 6) Full bidirectional archive_sampling_intervals parity check
            src_tbls = {str(r[0]) for r in src_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            dst_tbls = {str(r[0]) for r in dst_arch.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            si_cols = (
                "interval_id, session_date_et, dataset, ticker, sampling_kind, "
                "heartbeat_seconds, window_start_utc, window_end_utc, "
                "first_observed_utc, last_observed_utc, suppressed_count"
            )
            src_si = Counter(
                tuple(r) for r in src_conn.execute(
                    f"SELECT {si_cols} FROM archive_sampling_intervals WHERE session_date_et = ?", (day,)
                ).fetchall()
            ) if "archive_sampling_intervals" in src_tbls else Counter()
            dst_si = Counter(
                tuple(r) for r in dst_arch.conn.execute(
                    f"SELECT {si_cols} FROM archive_sampling_intervals WHERE session_date_et = ?", (day,)
                ).fetchall()
            ) if "archive_sampling_intervals" in dst_tbls else Counter()
            report["source_sampling_count"] = sum(src_si.values())
            report["target_sampling_count"] = sum(dst_si.values())
            report["sampling_intervals_match"] = src_si == dst_si
            if src_si != dst_si:
                report["ok"] = False
                report["errors"].append(
                    f"{day} archive_sampling_intervals: mismatch src={sum(src_si.values())} dst={sum(dst_si.values())}"
                )
        finally:
            src_conn.close()
    return report


def compact_live_day(
    *,
    day: str,
    research_dir: Path,
    storage_format: str = "zstd",
    chunk_window_minutes: int = 15,
    max_records_per_chunk: int = 50_000,
    min_free_gib: float = 1.5,
) -> dict[str, Any]:
    """Safely compact intraday Tier 1 chunk shards for `day` into bounded immutable window chunks.

    Marks superseded chunks `state='SUPERSEDED'` inside the same SQLite transaction after readback
    verification. Never deletes old shard files while concurrent readers may still hold references.
    """
    root = Path(research_dir)
    fmt = _normalize_format(storage_format)
    window_secs = max(60, int(chunk_window_minutes) * 60)
    max_recs = max(100, int(max_records_per_chunk))
    _check_free_space(root, min_free_gib)
    result: dict[str, Any] = {"day": day, "format": fmt, "datasets": {}}

    with closing(ra.ResearchArchive(root, chunk_format=fmt)) as arch:
        with arch._hold_day_maintenance_lock(day), arch._hold_session_version_lock(day):
            datasets = _discover_datasets_for_day(arch.conn, day)
            now_iso = datetime.now(timezone.utc).isoformat()
            # Stage ALL datasets first, then publish atomically in ONE SQLite transaction (R2-08).
            all_staged_files: list[Path] = []
            staged_plans: list[tuple[str, list[str], list[dict[str, Any]], int, int]] = []
            try:
                for ds in datasets:
                    if ds not in ra.HIGH_FREQ_STREAM_DATASETS:
                        continue
                    _check_free_space(root, min_free_gib)
                    rows = arch.conn.execute(
                        """
                        SELECT shard_id, rel_path, sha256, record_count,
                               COALESCE(storage_format, 'jsonl.gz') AS storage_format,
                               COALESCE(index_mode, 'record') AS index_mode
                          FROM shards
                         WHERE dataset = ? AND session_date_et = ?
                           AND state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                           AND COALESCE(index_mode, 'record') = 'chunk'
                         ORDER BY min_event_at_utc ASC, shard_id ASC
                        """,
                        (ds, day),
                    ).fetchall()
                    if len(rows) <= 1:
                        # Still validate single-shard integrity (R2-08)!
                        for r in rows:
                            ra.verify_and_read_shard(root, r, require_sha256=True)
                        result["datasets"][ds] = {"skipped": True, "reason": "<=1 chunk shard", "chunk_shards": len(rows)}
                        continue

                    old_ids = [str(r["shard_id"]) for r in rows]
                    buf: list[dict[str, Any]] = []
                    cur_bucket: int | None = None
                    chunk_metas: list[dict[str, Any]] = []
                    chunk_idx = 0
                    total_recs = 0
                    total_bytes = 0
                    for r in rows:
                        loaded, _st_sz, _meta = ra.verify_and_read_shard(root, r, require_sha256=True)
                        for env in loaded:
                            ev_dt = parse_ts_strict(env.get("event_at_utc"))
                            ev_bucket = int(ev_dt.timestamp()) // window_secs if ev_dt is not None else -1
                            if buf and (len(buf) >= max_recs or (cur_bucket is not None and ev_bucket != cur_bucket)):
                                cm = _flush_tier1_window_chunk(
                                    dst_arch=arch, dataset=ds, day=day, envs=buf,
                                    storage_fmt=fmt, chunk_idx=chunk_idx, now_iso=now_iso,
                                )
                                chunk_metas.append(cm)
                                all_staged_files.append(root / str(cm["rel_path"]))
                                total_recs += cm["record_count"]
                                total_bytes += cm["byte_size"]
                                chunk_idx += 1
                                buf = []
                            buf.append(env)
                            cur_bucket = ev_bucket
                    if buf:
                        cm = _flush_tier1_window_chunk(
                            dst_arch=arch, dataset=ds, day=day, envs=buf,
                            storage_fmt=fmt, chunk_idx=chunk_idx, now_iso=now_iso,
                        )
                        chunk_metas.append(cm)
                        all_staged_files.append(root / str(cm["rel_path"]))
                        total_recs += cm["record_count"]
                        total_bytes += cm["byte_size"]
                    staged_plans.append((ds, old_ids, chunk_metas, total_recs, total_bytes))

                if staged_plans:
                    with arch._lock, arch.conn:
                        for ds, old_ids, chunk_metas, total_recs, total_bytes in staged_plans:
                            for cm in chunk_metas:
                                arch.conn.execute(
                                    """
                                    INSERT INTO shards (
                                        shard_id, dataset, session_date_et, ticker, rel_path,
                                        state, record_count, min_event_at_utc, max_event_at_utc,
                                        sha256, byte_size, created_at_utc, finalized_at_utc,
                                        storage_format, index_mode, min_received_at_utc, max_received_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, 'COMPLETE', ?, ?, ?, ?, ?, ?, ?, ?, 'chunk', ?, ?)
                                    """,
                                    (
                                        cm["shard_id"], ds, day, cm["ticker"], cm["rel_path"],
                                        cm["record_count"], cm["min_event_at_utc"], cm["max_event_at_utc"],
                                        cm["sha256"], cm["byte_size"], now_iso, now_iso,
                                        fmt, cm["min_received_at_utc"], cm["max_received_at_utc"],
                                    ),
                                )
                                arch.conn.executemany(
                                    """
                                    INSERT OR REPLACE INTO shard_tickers (
                                        shard_id, dataset, session_date_et, ticker, record_count,
                                        min_event_at_utc, max_event_at_utc, min_received_at_utc, max_received_at_utc
                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                    """,
                                    [
                                        (cm["shard_id"], ds, day, tk, cnt, mn_e, mx_e, mn_r, mx_r)
                                        for tk, cnt, mn_e, mx_e, mn_r, mx_r in cm["tk_stats"]
                                    ],
                                )
                            # Record explicit replacement lineage for prune safety (R2-07).
                            arch.conn.executemany(
                                """
                                INSERT OR REPLACE INTO shard_replacements (
                                    old_shard_id, new_shard_id, dataset, session_date_et, replaced_at_utc
                                ) VALUES (?, ?, ?, ?, ?)
                                """,
                                [
                                    (old_id, cm["shard_id"], ds, day, now_iso)
                                    for old_id in old_ids
                                    for cm in chunk_metas
                                ],
                            )
                            placeholders = ",".join("?" for _ in old_ids)
                            arch.conn.execute(
                                f"UPDATE shards SET state = 'SUPERSEDED', finalized_at_utc = ? WHERE shard_id IN ({placeholders})",
                                (now_iso, *old_ids),
                            )
                            result["datasets"][ds] = {
                                "skipped": False,
                                "superseded_chunks": len(old_ids),
                                "new_chunks": len(chunk_metas),
                                "record_count": total_recs,
                                "target_bytes": total_bytes,
                            }
            except Exception:
                for sp in all_staged_files:
                    try:
                        sp.unlink(missing_ok=True)
                    except OSError:
                        pass
                raise
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lossless research archive compaction and cutover verification CLI")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pilot-day", help="Compact a single YYYY-MM-DD day read-only into an isolated --output-dir")
    mode.add_argument("--verify-parity", action="store_true", help="Full bidirectional parity check between --source-dir and --target-dir")
    mode.add_argument("--compact-day", help="Compact intraday Tier 1 chunk shards for YYYY-MM-DD in --research-dir")

    parser.add_argument("--source-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="Source research directory (read-only)")
    parser.add_argument("--output-dir", default=None, help="Isolated output directory for --pilot-day")
    parser.add_argument("--target-dir", default=None, help="Target directory for --verify-parity")
    parser.add_argument("--research-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="Research directory for --compact-day")
    parser.add_argument("--day", default=None, help="Session date YYYY-MM-DD for --verify-parity")
    parser.add_argument("--format", default="zstd", choices=("zstd", "gzip", "parquet"), help="Chunk storage format")
    parser.add_argument("--max-shards-per-dataset", type=int, default=None, help="Optional shard cap for bounded pilot tests")
    parser.add_argument("--chunk-window-minutes", type=int, default=15, help="Time window size per chunk file (default: 15m)")
    parser.add_argument("--max-records-per-chunk", type=int, default=50_000, help="Max records per chunk file (default: 50000)")
    parser.add_argument("--min-free-gib", type=float, default=1.5, help="Abort if free disk space falls below this GiB threshold")
    parser.add_argument("--source-snapshot-id", default=None, help="Optional explicit snapshot id for progress binding")
    args = parser.parse_args(argv)

    try:
        if args.pilot_day:
            if not args.output_dir:
                parser.error("--pilot-day requires --output-dir")
            out = pilot_compact_day(
                day=args.pilot_day,
                source_dir=Path(args.source_dir),
                output_dir=Path(args.output_dir),
                storage_format=args.format,
                max_shards_per_dataset=args.max_shards_per_dataset,
                chunk_window_minutes=args.chunk_window_minutes,
                max_records_per_chunk=args.max_records_per_chunk,
                min_free_gib=args.min_free_gib,
                source_snapshot_id=args.source_snapshot_id,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0
        if args.verify_parity:
            if not args.target_dir or not args.day:
                parser.error("--verify-parity requires --target-dir and --day")
            out = verify_parity(
                source_dir=Path(args.source_dir),
                target_dir=Path(args.target_dir),
                day=args.day,
                max_shards_per_dataset=args.max_shards_per_dataset,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0 if out["ok"] else 1
        if args.compact_day:
            out = compact_live_day(
                day=args.compact_day,
                research_dir=Path(args.research_dir),
                storage_format=args.format,
                chunk_window_minutes=args.chunk_window_minutes,
                max_records_per_chunk=args.max_records_per_chunk,
                min_free_gib=args.min_free_gib,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0
    except ra.ResearchArchiveError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
