#!/usr/bin/env python3
"""Offline 4-engine daily post-market trade review generator & strict Discord pager."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time as wall_time
from typing import Any, Callable
from zoneinfo import ZoneInfo

import discord_notifier as dn
import market_calendar as mcal
from trade_investigation import investigate_session_snapshot
from trade_review_data import (
    ET,
    UTC,
    collect_session_snapshot,
    content_sha256,
    default_cutoff_for_session,
    parse_ts_strict,
    resolve_scheduled_session,
)
from trade_review_render import assert_no_secrets, build_discord_pages, render_discord_preview_markdown, render_markdown

RULESET_VERSION = "trade-review-1.0"
RENDER_VERSION = "discord-pager-1.0"

DEFAULT_STATE_DIR = Path("state")
DEFAULT_OUT_DIR = Path("state/trade_reviews")
DEFAULT_RUNS_DB = Path("state/trade_review_runs.sqlite3")
DEFAULT_DISCORD_DB = Path("state/discord_events.sqlite3")
DEFAULT_LOCK_PATH = Path("state/daily_trade_review.lock")


class TradeReviewError(RuntimeError):
    pass


class ReviewRunStore:
    """Durable SQLite state machine for trade review revisions & page-level Discord delivery."""

    def __init__(self, db_path: Path | str = DEFAULT_RUNS_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout = 5000")
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS runs (
                    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_date_et TEXT NOT NULL,
                    report_type TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    report_id TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL,
                    delivery_status TEXT NOT NULL,
                    cutoff_utc TEXT NOT NULL,
                    intraday_preview INTEGER NOT NULL DEFAULT 0,
                    run_kind TEXT NOT NULL DEFAULT 'official',
                    input_hash TEXT NOT NULL,
                    render_version TEXT NOT NULL,
                    out_dir TEXT NOT NULL,
                    total_pages INTEGER NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    UNIQUE(session_date_et, report_type, revision)
                );

                CREATE TABLE IF NOT EXISTS pages (
                    run_id INTEGER NOT NULL,
                    page_num INTEGER NOT NULL,
                    signal_id TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    retry_after_utc TEXT,
                    message_id TEXT,
                    last_error TEXT,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (run_id, page_num),
                    FOREIGN KEY (run_id) REFERENCES runs(run_id)
                );

                CREATE TABLE IF NOT EXISTS schedule_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                """
            )
            cols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(runs)").fetchall()}
            if "run_kind" not in cols:
                self.conn.execute("ALTER TABLE runs ADD COLUMN run_kind TEXT NOT NULL DEFAULT 'official'")

    def close(self) -> None:
        self.conn.close()

    def get_meta(self, key: str) -> str | None:
        row = self.conn.execute("SELECT value FROM schedule_meta WHERE key = ?", (key,)).fetchone()
        return str(row["value"]) if row is not None else None

    def set_meta(self, key: str, value: str, now_utc: datetime) -> None:
        now_iso = now_utc.astimezone(UTC).isoformat()
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO schedule_meta (key, value, updated_at_utc)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at_utc = excluded.updated_at_utc
                """,
                (key, value, now_iso),
            )

    def next_revision(self, session_date_et: str, report_type: str = "daily_review") -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(revision), 0) + 1 AS nxt FROM runs WHERE session_date_et = ? AND report_type = ?",
            (session_date_et, report_type),
        ).fetchone()
        return int(row["nxt"]) if row is not None else 1

    def latest_run(
        self,
        session_date_et: str,
        report_type: str = "daily_review",
        *,
        run_kinds: tuple[str, ...] | None = None,
        revision: int | None = None,
    ) -> dict[str, Any] | None:
        if revision is not None:
            row = self.conn.execute(
                "SELECT * FROM runs WHERE session_date_et = ? AND report_type = ? AND revision = ? LIMIT 1",
                (session_date_et, report_type, int(revision)),
            ).fetchone()
        elif run_kinds is not None:
            placeholders = ",".join("?" for _ in run_kinds)
            row = self.conn.execute(
                f"SELECT * FROM runs WHERE session_date_et = ? AND report_type = ? AND run_kind IN ({placeholders}) ORDER BY revision DESC LIMIT 1",
                (session_date_et, report_type, *run_kinds),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT * FROM runs WHERE session_date_et = ? AND report_type = ? ORDER BY revision DESC LIMIT 1",
                (session_date_et, report_type),
            ).fetchone()
        return dict(row) if row is not None else None

    def has_any_delivery_attempt(self, run_id: int) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM pages WHERE run_id = ? AND (attempts > 0 OR status != 'PENDING') LIMIT 1",
            (run_id,),
        ).fetchone()
        return row is not None

    def completed_official_sessions(self, report_type: str = "daily_review") -> set[str]:
        rows = self.conn.execute(
            "SELECT DISTINCT session_date_et FROM runs WHERE report_type = ? AND run_kind = 'official' AND delivery_status = 'SENT'",
            (report_type,),
        ).fetchall()
        return {str(r["session_date_et"]) for r in rows}

    def blocked_official_sessions(self, report_type: str = "daily_review") -> dict[str, str]:
        completed = self.completed_official_sessions(report_type)
        rows = self.conn.execute(
            """
            SELECT session_date_et, delivery_status
              FROM runs
             WHERE report_type = ? AND run_kind = 'official'
               AND delivery_status IN ('HALTED_UNCERTAIN', 'HALTED_4XX')
             ORDER BY revision DESC
            """,
            (report_type,),
        ).fetchall()
        out: dict[str, str] = {}
        for r in rows:
            s = str(r["session_date_et"])
            if s not in completed and s not in out:
                out[s] = str(r["delivery_status"])
        return out

    def active_or_sent_official_run(self, session_date_et: str, report_type: str = "daily_review") -> dict[str, Any] | None:
        row = self.conn.execute(
            """
            SELECT r.*
              FROM runs r
             WHERE r.session_date_et = ? AND r.report_type = ? AND r.run_kind = 'official'
               AND (
                   r.delivery_status = 'SENT'
                   OR EXISTS (
                       SELECT 1 FROM pages p
                        WHERE p.run_id = r.run_id AND (p.attempts > 0 OR p.status != 'PENDING')
                   )
               )
             ORDER BY r.revision DESC
             LIMIT 1
            """,
            (session_date_et, report_type),
        ).fetchone()
        return dict(row) if row is not None else None

    def get_pages(self, run_id: int) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM pages WHERE run_id = ? ORDER BY page_num ASC", (run_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def create_run_and_pages(
        self,
        *,
        session_date_et: str,
        report_type: str = "daily_review",
        revision: int,
        report_id: str,
        status: str,
        cutoff_utc: str,
        intraday_preview: bool,
        run_kind: str = "official",
        input_hash: str,
        render_version: str,
        out_dir: str,
        pages: list[dict[str, Any]],
        now_utc: datetime,
    ) -> dict[str, Any]:
        now_iso = now_utc.astimezone(UTC).isoformat()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            cur = self.conn.execute(
                """
                INSERT INTO runs (
                    session_date_et, report_type, revision, report_id, status,
                    delivery_status, cutoff_utc, intraday_preview, run_kind, input_hash,
                    render_version, out_dir, total_pages, created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    session_date_et, report_type, revision, report_id, status,
                    cutoff_utc, int(intraday_preview), run_kind, input_hash, render_version,
                    out_dir, len(pages), now_iso, now_iso,
                ),
            )
            run_id = int(cur.lastrowid)
            for p in pages:
                self.conn.execute(
                    """
                    INSERT INTO pages (
                        run_id, page_num, signal_id, payload_hash, status, attempts, updated_at_utc
                    ) VALUES (?, ?, ?, ?, 'PENDING', 0, ?)
                    """,
                    (run_id, int(p["page_num"]), str(p["signal_id"]), str(p["payload_hash"]), now_iso),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        row = self.conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        return dict(row)

    def claim_page_for_send(self, run_id: int, page_num: int, now_utc: datetime) -> dict[str, Any]:
        """Atomically transition PENDING/RETRY_429 -> SENDING; refuse UNCERTAIN or SENT."""
        now_iso = now_utc.astimezone(UTC).isoformat()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            row = self.conn.execute(
                "SELECT * FROM pages WHERE run_id = ? AND page_num = ?", (run_id, page_num)
            ).fetchone()
            if row is None:
                raise TradeReviewError(f"missing page {page_num} for run {run_id}")
            st = str(row["status"])
            if st not in ("PENDING", "RETRY_429"):
                self.conn.rollback()
                return {"claimed": False, "row": dict(row)}
            self.conn.execute(
                "UPDATE pages SET status = 'SENDING', attempts = attempts + 1, updated_at_utc = ? WHERE run_id = ? AND page_num = ?",
                (now_iso, run_id, page_num),
            )
            self.conn.commit()
            updated = self.conn.execute(
                "SELECT * FROM pages WHERE run_id = ? AND page_num = ?", (run_id, page_num)
            ).fetchone()
            return {"claimed": True, "row": dict(updated)}
        except Exception:
            self.conn.rollback()
            raise

    def update_page_result(
        self,
        run_id: int,
        page_num: int,
        *,
        status: str,
        now_utc: datetime,
        message_id: str | None = None,
        retry_after_utc: str | None = None,
        last_error: str | None = None,
    ) -> None:
        now_iso = now_utc.astimezone(UTC).isoformat()
        with self.conn:
            self.conn.execute(
                """
                UPDATE pages
                   SET status = ?,
                       message_id = COALESCE(?, message_id),
                       retry_after_utc = ?,
                       last_error = ?,
                       updated_at_utc = ?
                 WHERE run_id = ? AND page_num = ?
                """,
                (status, message_id, retry_after_utc, (last_error[:300] if last_error else None), now_iso, run_id, page_num),
            )

    def update_run_delivery_status(self, run_id: int, delivery_status: str, now_utc: datetime) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE runs SET delivery_status = ?, updated_at_utc = ? WHERE run_id = ?",
                (delivery_status, now_utc.astimezone(UTC).isoformat(), run_id),
            )


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _compute_input_hash(report: dict[str, Any]) -> str:
    """Deterministic as-of business-content hash ignoring unmasked raw SQLite future rows & volatile paths."""
    payload = {
        "schema_version": report["schema_version"],
        "ruleset_version": RULESET_VERSION,
        "render_version": RENDER_VERSION,
        "session_date_et": report["session_date_et"],
        "cutoff_utc": report["cutoff_utc"],
        "status": report["status"],
        "research_note": report.get("research_note"),
        "research_archive_status": (report.get("research_archive") or {}).get("status"),
        "engine_schemas": {
            eng: {
                "status": m["status"],
                "schema_fingerprint": m["schema_fingerprint"],
            }
            for eng, m in report["engine_coverage"].items()
        },
        "counts": report["counts"],
        "totals": report["totals"],
        "trades": report["trades"],
    }
    return content_sha256(payload)


def _freeze_artifacts(
    out_dir: Path,
    report: dict[str, Any],
    pages: list[dict[str, Any]],
    *,
    report_id: str,
    revision: int,
    input_hash: str,
    intraday_preview: bool,
    now_utc: datetime,
) -> Path:
    run_dir = out_dir / report["session_date_et"] / f"r{revision:03d}"
    run_dir.mkdir(parents=True, exist_ok=True)

    full_report = {
        **report,
        "report_id": report_id,
        "revision": revision,
        "ruleset_version": RULESET_VERSION,
        "render_version": RENDER_VERSION,
        "intraday_preview": intraday_preview,
        "input_hash": input_hash,
        "generated_at_utc": now_utc.astimezone(UTC).isoformat(),
    }
    report_json_text = assert_no_secrets(json.dumps(full_report, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    review_md_text = render_markdown(full_report, revision=revision, intraday_preview=intraday_preview)
    preview_md_text = render_discord_preview_markdown(pages, full_report)
    pages_json_text = assert_no_secrets(json.dumps(pages, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    manifest = {
        "report_id": report_id,
        "session_date_et": report["session_date_et"],
        "revision": revision,
        "status": report["status"],
        "intraday_preview": intraday_preview,
        "cutoff_utc": report["cutoff_utc"],
        "input_hash": input_hash,
        "ruleset_version": RULESET_VERSION,
        "render_version": RENDER_VERSION,
        "generated_at_utc": full_report["generated_at_utc"],
        "total_pages": len(pages),
        "page_hashes": [{"page_num": p["page_num"], "signal_id": p["signal_id"], "payload_hash": p["payload_hash"]} for p in pages],
        "engine_coverage": {eng: {"status": m["status"], "rows_hash": m["rows_hash"]} for eng, m in report["engine_coverage"].items()},
    }
    manifest_text = assert_no_secrets(json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False) + "\n")

    _atomic_write_text(run_dir / "review.json", report_json_text)
    _atomic_write_text(run_dir / "review.md", review_md_text)
    _atomic_write_text(run_dir / "discord_preview.md", preview_md_text)
    _atomic_write_text(run_dir / "pages.json", pages_json_text)
    _atomic_write_text(run_dir / "manifest.json", manifest_text)
    _atomic_write_text(run_dir / ".complete", full_report["generated_at_utc"] + "\n")
    return run_dir


def _validate_run_for_send(
    run_row: dict[str, Any],
    now_utc: datetime,
    *,
    explicit_revision: int | None = None,
) -> None:
    """Enforce calendar, cutoff >= close+20m, clock >= frozen cutoff, non-preview & explicit revision authorization."""
    sess = str(run_row.get("session_date_et") or "")
    try:
        sess_date = date.fromisoformat(sess)
    except ValueError as exc:
        raise TradeReviewError(f"invalid session_date_et for send: {sess}") from exc
    if not mcal.is_nyse_trading_day(sess_date):
        raise TradeReviewError(f"cannot send review for non-trading day {sess}")

    default_cutoff = default_cutoff_for_session(sess, allow_non_trading=False)
    ref_utc = now_utc.astimezone(UTC)
    if ref_utc < default_cutoff:
        raise TradeReviewError(
            f"current time {ref_utc.astimezone(ET).strftime('%H:%M ET')} is before {sess} close + 20m cutoff"
        )

    frozen_cutoff = parse_ts_strict(run_row.get("cutoff_utc"))
    if frozen_cutoff is None:
        raise TradeReviewError("frozen run has invalid cutoff_utc")
    if frozen_cutoff.astimezone(ET).date().isoformat() != sess:
        raise TradeReviewError(f"frozen cutoff {frozen_cutoff.isoformat()} does not belong to {sess}")
    if frozen_cutoff < default_cutoff:
        raise TradeReviewError("intraday preview before market close + 20m cannot be sent to Discord")
    if frozen_cutoff > ref_utc:
        raise TradeReviewError(f"frozen cutoff {frozen_cutoff.isoformat()} is in the future relative to {ref_utc.isoformat()}")

    run_kind = str(run_row.get("run_kind") or "official")
    if int(run_row.get("intraday_preview") or 0) != 0 or run_kind == "preview":
        raise TradeReviewError("preview batch cannot be sent to Discord")
    if run_kind == "revision":
        if explicit_revision is None or int(explicit_revision) != int(run_row["revision"]):
            raise TradeReviewError("revision draft requires explicit --resume --revision N --send authorization")


def _verify_frozen_pages_integrity(
    run_row: dict[str, Any],
    db_pages: list[dict[str, Any]],
    pages: Any,
) -> dict[int, dict[str, Any]]:
    """Verify frozen pages.json matches DB rows, schema, sequence, unique signal_id & rebuilt payload hash."""
    if not isinstance(pages, list) or not pages:
        raise TradeReviewError("frozen pages.json is empty or not a list")
    expected_total = int(run_row["total_pages"])
    if len(pages) != expected_total or len(db_pages) != expected_total:
        raise TradeReviewError(
            f"frozen page count mismatch: db={len(db_pages)}, pages={len(pages)}, expected={expected_total}"
        )

    expected_seq = list(range(1, expected_total + 1))
    db_nums = [int(r["page_num"]) for r in db_pages]
    if db_nums != expected_seq:
        raise TradeReviewError(f"DB page numbers corrupted: {db_nums}")

    by_num: dict[int, dict[str, Any]] = {}
    seen_signals: set[str] = set()
    db_by_num = {int(r["page_num"]): r for r in db_pages}
    sess = str(run_row["session_date_et"])

    for p in pages:
        if not isinstance(p, dict):
            raise TradeReviewError("frozen page entry is not an object")
        try:
            pnum = int(p["page_num"])
        except (KeyError, TypeError, ValueError) as exc:
            raise TradeReviewError("frozen page missing integer page_num") from exc
        if pnum in by_num:
            raise TradeReviewError(f"duplicate frozen page_num {pnum}")
        if pnum not in db_by_num:
            raise TradeReviewError(f"unexpected frozen page_num {pnum}")
        if p.get("total_pages") is not None and int(p["total_pages"]) != expected_total:
            raise TradeReviewError(f"page {pnum} total_pages mismatch")

        db_p = db_by_num[pnum]
        ev = p.get("event")
        if not isinstance(ev, dict):
            raise TradeReviewError(f"page {pnum} missing event dict")
        sig = str(p.get("signal_id") or "")
        if not sig or sig != str(db_p["signal_id"]) or str(ev.get("signal_id") or "") != sig:
            raise TradeReviewError(f"page {pnum} signal_id mismatch against frozen DB record")
        if sig in seen_signals:
            raise TradeReviewError(f"duplicate signal_id {sig}")
        seen_signals.add(sig)
        if str(ev.get("session_date_et") or "") != sess:
            raise TradeReviewError(f"page {pnum} session_date_et mismatch")

        try:
            rebuilt = dn.build_payload(ev)
            dn.validate_embed_budget(rebuilt, max_fields=12, max_field_value=900, max_embed_total=4800)
            assert_no_secrets(json.dumps(rebuilt, ensure_ascii=False))
        except Exception as exc:
            raise TradeReviewError(f"page {pnum} event payload rebuild failed: {exc}") from exc

        rebuilt_hash = content_sha256(rebuilt)
        expected_hash = str(db_p["payload_hash"])
        if rebuilt_hash != expected_hash:
            raise TradeReviewError(f"page {pnum} tampered: rebuilt event payload hash mismatch")
        if p.get("payload_hash") is not None and str(p["payload_hash"]) != expected_hash:
            raise TradeReviewError(f"page {pnum} payload_hash metadata mismatch")
        if p.get("payload") is not None and content_sha256(p["payload"]) != expected_hash:
            raise TradeReviewError(f"page {pnum} cached payload hash mismatch")

        by_num[pnum] = p

    if sorted(by_num.keys()) != expected_seq:
        raise TradeReviewError("missing page numbers in frozen pages.json")
    return by_num


def _send_run_pages(
    store: ReviewRunStore,
    run_row: dict[str, Any],
    pages: list[dict[str, Any]],
    *,
    discord_db: Path,
    opener: Any = None,
    clock_utc: Callable[[], datetime] = lambda: datetime.now(UTC),
    sleep_fn: Callable[[float], None] = wall_time.sleep,
    max_429_wait_sec: float = 5.0,
    explicit_revision: int | None = None,
) -> dict[str, Any]:
    now_utc = clock_utc().astimezone(UTC)
    _validate_run_for_send(run_row, now_utc, explicit_revision=explicit_revision)
    run_id = int(run_row["run_id"])
    db_pages = store.get_pages(run_id)
    page_by_num = _verify_frozen_pages_integrity(run_row, db_pages, pages)

    if str(run_row.get("delivery_status") or "") == "SENT" and all(str(r["status"]) == "SENT" for r in db_pages):
        return {
            "status": "ALREADY_SENT",
            "sent_pages": len(db_pages),
            "total_pages": len(db_pages),
            "network_calls": 0,
        }

    deliver_kwargs: dict[str, Any] = {"channel": "report", "db_path": str(discord_db)}
    if opener is not None:
        deliver_kwargs["opener"] = opener

    sent_pages = 0
    for db_p in db_pages:
        pnum = int(db_p["page_num"])
        st = str(db_p["status"])
        if st == "SENT":
            sent_pages += 1
            continue
        if st in ("UNCERTAIN", "SENDING"):
            store.update_run_delivery_status(run_id, "HALTED_UNCERTAIN", clock_utc())
            return {"status": "HALTED_UNCERTAIN", "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}
        if st == "FAILED_4XX":
            store.update_run_delivery_status(run_id, "HALTED_4XX", clock_utc())
            return {"status": "HALTED_4XX", "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}
        if st == "RETRY_429" and db_p.get("retry_after_utc"):
            ra_dt = parse_ts_strict(db_p["retry_after_utc"])
            now = clock_utc()
            if ra_dt and ra_dt > now:
                wait = (ra_dt - now).total_seconds()
                if wait > max_429_wait_sec:
                    store.update_run_delivery_status(run_id, "RATE_LIMITED", now)
                    return {"status": "RATE_LIMITED", "halted_at_page": pnum, "retry_after_sec": round(wait, 2), "sent_pages": sent_pages, "total_pages": len(pages)}
                sleep_fn(wait)

        claim = store.claim_page_for_send(run_id, pnum, clock_utc())
        if not claim["claimed"]:
            cur_st = claim["row"]["status"]
            if cur_st == "SENT":
                sent_pages += 1
                continue
            store.update_run_delivery_status(run_id, "HALTED_UNCERTAIN", clock_utc())
            return {"status": "HALTED_UNCERTAIN", "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}

        page_obj = page_by_num[pnum]
        try:
            res = dn.deliver_strict(page_obj["event"], **deliver_kwargs)
        except dn.DeliveryError as exc:
            # e.g., missing/invalid DISCORD_REPORT_WEBHOOK_URL -> revert claim back to PENDING (no HTTP attempted!)
            store.update_page_result(run_id, pnum, status="PENDING", now_utc=clock_utc(), last_error=str(exc))
            store.update_run_delivery_status(run_id, "CONFIG_MISSING", clock_utc())
            return {"status": "CONFIG_MISSING", "error": str(exc), "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}
        except Exception as exc:
            store.update_page_result(run_id, pnum, status="UNCERTAIN", now_utc=clock_utc(), last_error=str(exc))
            store.update_run_delivery_status(run_id, "HALTED_UNCERTAIN", clock_utc())
            return {"status": "HALTED_UNCERTAIN", "error": str(exc), "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}

        rst = str(res.get("status") or "")
        if rst == "rate_limited":
            try:
                ra_sec = max(1.0, float(res.get("retry_after_raw") or 5.0))
            except (TypeError, ValueError):
                ra_sec = 5.0
            if ra_sec <= max_429_wait_sec:
                sleep_fn(ra_sec)
                res = dn.deliver_strict(page_obj["event"], **deliver_kwargs)
                rst = str(res.get("status") or "")
                if rst == "rate_limited":
                    try:
                        ra_sec = max(1.0, float(res.get("retry_after_raw") or ra_sec))
                    except (TypeError, ValueError):
                        pass
            if rst == "rate_limited":
                ra_until = (clock_utc() + timedelta(seconds=ra_sec)).isoformat()
                store.update_page_result(run_id, pnum, status="RETRY_429", retry_after_utc=ra_until, last_error=f"HTTP 429 Retry-After={ra_sec}s", now_utc=clock_utc())
                store.update_run_delivery_status(run_id, "RATE_LIMITED", clock_utc())
                return {"status": "RATE_LIMITED", "halted_at_page": pnum, "retry_after_sec": ra_sec, "sent_pages": sent_pages, "total_pages": len(pages)}

        if rst == "sent" or (rst == "already_sent" and res.get("message_id")):
            store.update_page_result(run_id, pnum, status="SENT", message_id=str(res.get("message_id")), now_utc=clock_utc())
            sent_pages += 1
            continue
        if rst == "rejected_4xx":
            store.update_page_result(run_id, pnum, status="FAILED_4XX", last_error=f"HTTP {res.get('http_status')} code={res.get('discord_code')}", now_utc=clock_utc())
            store.update_run_delivery_status(run_id, "HALTED_4XX", clock_utc())
            return {"status": "HALTED_4XX", "halted_at_page": pnum, "http_status": res.get("http_status"), "sent_pages": sent_pages, "total_pages": len(pages)}

        # uncertain / anything else -> halt strictly
        store.update_page_result(run_id, pnum, status="UNCERTAIN", last_error=str(res.get("reason") or res), now_utc=clock_utc())
        store.update_run_delivery_status(run_id, "HALTED_UNCERTAIN", clock_utc())
        return {"status": "HALTED_UNCERTAIN", "halted_at_page": pnum, "sent_pages": sent_pages, "total_pages": len(pages)}

    store.update_run_delivery_status(run_id, "SENT", clock_utc())
    return {"status": "SENT", "sent_pages": sent_pages, "total_pages": len(pages)}


def _ok_delivery_status(st: str) -> bool:
    return st in ("SENT", "ALREADY_SENT", "CONFIG_MISSING", "RATE_LIMITED")


def execute_daily_review(
    *,
    session_date_et: str | None = None,
    as_of: str | None = None,
    scheduled: bool = False,
    enabled_since: str | None = None,
    send: bool = False,
    resume: bool = False,
    revise: bool = False,
    target_revision: int | None = None,
    allow_non_trading: bool = False,
    state_dir: Path | str = DEFAULT_STATE_DIR,
    out_dir: Path | str = DEFAULT_OUT_DIR,
    runs_db: Path | str = DEFAULT_RUNS_DB,
    discord_db: Path | str = DEFAULT_DISCORD_DB,
    lock_path: Path | str = DEFAULT_LOCK_PATH,
    opener: Any = None,
    clock_utc: Callable[[], datetime] = lambda: datetime.now(UTC),
    sleep_fn: Callable[[float], None] = wall_time.sleep,
) -> dict[str, Any]:
    """Run one complete lock-protected offline daily trade review and optional Discord delivery."""
    if revise and send:
        raise TradeReviewError("--revise creates a draft only and cannot be combined with --send; use --resume --revision N --send")
    if scheduled and (resume or revise or target_revision is not None):
        raise TradeReviewError("--scheduled cannot be combined with --resume, --revise, or --revision")

    lock_p = Path(lock_path)
    lock_p.parent.mkdir(parents=True, exist_ok=True)
    with lock_p.open("w", encoding="utf-8") as lock_fh:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"status": "ALREADY_RUNNING", "exit_code": 1}

        now_utc = clock_utc().astimezone(UTC)
        state_root = Path(state_dir)
        out_root = Path(out_dir)

        with closing(ReviewRunStore(runs_db)) as store:
            if scheduled:
                eff_enabled_since = enabled_since
                if eff_enabled_since is not None:
                    date.fromisoformat(eff_enabled_since)
                    store.set_meta("enabled_since", eff_enabled_since, now_utc)
                else:
                    eff_enabled_since = store.get_meta("enabled_since")
                completed = store.completed_official_sessions("daily_review")
                blocked_map = store.blocked_official_sessions("daily_review")
                sched = resolve_scheduled_session(
                    now_utc.astimezone(ET),
                    enabled_since=eff_enabled_since,
                    completed_sessions=completed,
                    blocked_sessions=set(blocked_map.keys()),
                )
                blocked_prior = sched.get("blocked_prior_sessions") or []
                if sched["status"] != "READY":
                    return {**sched, "blocked_prior_sessions": blocked_prior, "exit_code": 0}
                target_day = str(sched["session_date_et"])
                cutoff_utc = parse_ts_strict(sched["cutoff_utc"])
                assert cutoff_utc is not None
                locked_official = store.active_or_sent_official_run(target_day, "daily_review")

                if locked_official is not None:
                    if str(locked_official["delivery_status"]) == "SENT":
                        run_dir = Path(locked_official["out_dir"])
                        pages = json.loads((run_dir / "pages.json").read_text(encoding="utf-8"))
                        report_loaded = json.loads((run_dir / "review.json").read_text(encoding="utf-8"))
                        return {
                            "status": report_loaded["status"],
                            "session_date_et": target_day,
                            "report_id": locked_official["report_id"],
                            "revision": locked_official["revision"],
                            "run_kind": str(locked_official.get("run_kind") or "official"),
                            "is_catchup": bool(sched["is_catchup"]),
                            "reused_existing_run": True,
                            "blocked_prior_sessions": blocked_prior,
                            "out_dir": str(run_dir),
                            "delivery": {"status": "ALREADY_SENT", "network_calls": 0},
                            "report": report_loaded,
                            "pages": pages,
                            "exit_code": 0,
                        }
                    run_dir = Path(locked_official["out_dir"])
                    pages_file = run_dir / "pages.json"
                    review_file = run_dir / "review.json"
                    if not pages_file.is_file() or not review_file.is_file():
                        raise TradeReviewError(f"missing frozen artifacts in {run_dir}")
                    pages = json.loads(pages_file.read_text(encoding="utf-8"))
                    report_loaded = json.loads(review_file.read_text(encoding="utf-8"))
                    _verify_frozen_pages_integrity(
                        locked_official,
                        store.get_pages(int(locked_official["run_id"])),
                        pages,
                    )
                    delivery = (
                        _send_run_pages(store, locked_official, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                        if send
                        else {"status": locked_official["delivery_status"], "network_calls": 0}
                    )
                    return {
                        "status": report_loaded["status"],
                        "session_date_et": target_day,
                        "report_id": locked_official["report_id"],
                        "revision": locked_official["revision"],
                        "run_kind": str(locked_official.get("run_kind") or "official"),
                        "is_catchup": bool(sched["is_catchup"]),
                        "reused_existing_run": True,
                        "blocked_prior_sessions": blocked_prior,
                        "out_dir": str(run_dir),
                        "delivery": delivery,
                        "report": report_loaded,
                        "pages": pages,
                        "exit_code": 0 if (not send or _ok_delivery_status(delivery["status"])) else 2,
                    }

                # Zero delivery attempts for target_day so far -> compute fresh snapshot & reuse latest official only if hash matches
                official_existing = store.latest_run(target_day, "daily_review", run_kinds=("official",))
                snapshot = collect_session_snapshot(state_dir=state_root, session_date_et=target_day, cutoff_utc=cutoff_utc)
                report = investigate_session_snapshot(snapshot, state_dir=state_root)
                input_hash = _compute_input_hash(report)

                if (
                    official_existing is not None
                    and official_existing["cutoff_utc"] == cutoff_utc.isoformat()
                    and int(official_existing["intraday_preview"]) == 0
                    and input_hash == official_existing["input_hash"]
                ):
                    run_row = official_existing
                    run_dir = Path(official_existing["out_dir"])
                    pages = json.loads((run_dir / "pages.json").read_text(encoding="utf-8"))
                    report_loaded = json.loads((run_dir / "review.json").read_text(encoding="utf-8"))
                    _verify_frozen_pages_integrity(run_row, store.get_pages(int(run_row["run_id"])), pages)
                    delivery = (
                        _send_run_pages(store, run_row, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                        if send
                        else {"status": run_row["delivery_status"], "network_calls": 0}
                    )
                    return {
                        "status": report_loaded["status"],
                        "session_date_et": target_day,
                        "report_id": run_row["report_id"],
                        "revision": run_row["revision"],
                        "run_kind": str(run_row.get("run_kind") or "official"),
                        "is_catchup": bool(sched["is_catchup"]),
                        "reused_existing_run": True,
                        "blocked_prior_sessions": blocked_prior,
                        "out_dir": str(run_dir),
                        "delivery": delivery,
                        "report": report_loaded,
                        "pages": pages,
                        "exit_code": 0 if (not send or _ok_delivery_status(delivery["status"])) else 2,
                    }

                rev = store.next_revision(target_day, "daily_review")
                report_id = f"{target_day}-r{rev:03d}"
                pages = build_discord_pages(report, report_id=report_id, revision=rev, intraday_preview=False)
                run_dir = _freeze_artifacts(
                    out_root,
                    report,
                    pages,
                    report_id=report_id,
                    revision=rev,
                    input_hash=input_hash,
                    intraday_preview=False,
                    now_utc=now_utc,
                )
                run_row = store.create_run_and_pages(
                    session_date_et=target_day,
                    revision=rev,
                    report_id=report_id,
                    status=report["status"],
                    cutoff_utc=cutoff_utc.isoformat(),
                    intraday_preview=False,
                    run_kind="official",
                    input_hash=input_hash,
                    render_version=RENDER_VERSION,
                    out_dir=str(run_dir),
                    pages=pages,
                    now_utc=now_utc,
                )
                delivery = (
                    _send_run_pages(store, run_row, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                    if send
                    else {"status": "PREVIEW_ONLY", "network_calls": 0}
                )
                return {
                    "status": report["status"],
                    "session_date_et": target_day,
                    "report_id": report_id,
                    "revision": rev,
                    "run_kind": "official",
                    "is_catchup": bool(sched["is_catchup"]),
                    "intraday_preview": False,
                    "blocked_prior_sessions": blocked_prior,
                    "out_dir": str(run_dir),
                    "delivery": delivery,
                    "report": json.loads((run_dir / "review.json").read_text(encoding="utf-8")),
                    "pages": pages,
                    "exit_code": 0 if (not send or _ok_delivery_status(delivery["status"])) else 2,
                }

            # Non-scheduled execution (--date / --as-of / --resume / --revise)
            target_day = session_date_et or now_utc.astimezone(ET).date().isoformat()
            default_cutoff = default_cutoff_for_session(target_day, allow_non_trading=allow_non_trading)

            if resume:
                existing = (
                    store.latest_run(target_day, "daily_review", revision=target_revision)
                    if target_revision is not None
                    else store.latest_run(target_day, "daily_review", run_kinds=("official",))
                )
                if existing is None:
                    hint = (
                        f"no run revision r{target_revision:03d} found for {target_day}"
                        if target_revision is not None
                        else f"no official run found for {target_day} to resume (use --revision N for explicit revision)"
                    )
                    raise TradeReviewError(hint)
                run_dir = Path(existing["out_dir"])
                pages_file = run_dir / "pages.json"
                review_file = run_dir / "review.json"
                if not pages_file.is_file() or not review_file.is_file():
                    raise TradeReviewError(f"missing frozen artifacts in {run_dir}")
                pages = json.loads(pages_file.read_text(encoding="utf-8"))
                report = json.loads(review_file.read_text(encoding="utf-8"))
                db_pages = store.get_pages(int(existing["run_id"]))
                _verify_frozen_pages_integrity(existing, db_pages, pages)
                if not send:
                    rem = [p["page_num"] for p in db_pages if p["status"] != "SENT"]
                    return {
                        "status": "RESUME_PREVIEW_ONLY",
                        "session_date_et": target_day,
                        "report_id": existing["report_id"],
                        "revision": existing["revision"],
                        "run_kind": str(existing.get("run_kind") or "official"),
                        "out_dir": str(run_dir),
                        "remaining_pages": rem,
                        "report": report,
                        "pages": pages,
                        "exit_code": 0,
                    }

                _validate_run_for_send(existing, now_utc, explicit_revision=target_revision)
                run_kind = str(existing.get("run_kind") or "official")
                if run_kind == "official":
                    locked_official = store.active_or_sent_official_run(target_day, "daily_review")
                    if locked_official is not None and int(locked_official["run_id"]) != int(existing["run_id"]):
                        raise TradeReviewError(
                            f"official batch for {target_day} already locked/sent at r{locked_official['revision']:03d}; cannot resume superseded r{existing['revision']:03d}"
                        )
                    if not store.has_any_delivery_attempt(int(existing["run_id"])):
                        latest_off = store.latest_run(target_day, "daily_review", run_kinds=("official",))
                        if latest_off is not None and int(latest_off["run_id"]) != int(existing["run_id"]):
                            raise TradeReviewError(
                                f"unattempted official preview r{existing['revision']:03d} was superseded by r{latest_off['revision']:03d}"
                            )
                if not store.has_any_delivery_attempt(int(existing["run_id"])):
                    frozen_cut = parse_ts_strict(existing["cutoff_utc"])
                    assert frozen_cut is not None
                    fresh_snap = collect_session_snapshot(state_dir=state_root, session_date_et=target_day, cutoff_utc=frozen_cut)
                    fresh_rep = investigate_session_snapshot(fresh_snap, state_dir=state_root)
                    if _compute_input_hash(fresh_rep) != existing["input_hash"]:
                        raise TradeReviewError(
                            f"ledger or archive inputs changed since unattempted batch r{existing['revision']:03d}; regenerate before sending"
                        )

                delivery = _send_run_pages(
                    store,
                    existing,
                    pages,
                    discord_db=Path(discord_db),
                    opener=opener,
                    clock_utc=clock_utc,
                    sleep_fn=sleep_fn,
                    explicit_revision=target_revision,
                )
                return {
                    "status": report["status"],
                    "session_date_et": target_day,
                    "report_id": existing["report_id"],
                    "revision": existing["revision"],
                    "run_kind": run_kind,
                    "out_dir": str(run_dir),
                    "delivery": delivery,
                    "report": report,
                    "pages": pages,
                    "exit_code": 0 if _ok_delivery_status(delivery["status"]) else 2,
                }

            if as_of is not None:
                cutoff_utc = parse_ts_strict(as_of)
                if cutoff_utc is None:
                    raise TradeReviewError("--as-of must include an explicit timezone offset")
                if cutoff_utc > now_utc:
                    raise TradeReviewError(f"--as-of {cutoff_utc.isoformat()} cannot exceed current time {now_utc.isoformat()}")
            else:
                if now_utc < default_cutoff:
                    if send:
                        raise TradeReviewError("intraday preview before market close + 20m cannot be sent to Discord")
                    cutoff_utc = now_utc
                else:
                    cutoff_utc = default_cutoff

            intraday_preview = cutoff_utc < default_cutoff
            if (intraday_preview or allow_non_trading) and send:
                raise TradeReviewError("intraday or non-trading preview cannot be sent to Discord")

            locked_official = store.active_or_sent_official_run(target_day, "daily_review")
            if intraday_preview or cutoff_utc != default_cutoff or allow_non_trading:
                desired_kind = "preview"
                existing = store.latest_run(target_day, "daily_review", run_kinds=("preview",))
            elif revise:
                official_attempted = locked_official is not None or (
                    store.latest_run(target_day, "daily_review", run_kinds=("official",)) is not None
                    and store.has_any_delivery_attempt(int(store.latest_run(target_day, "daily_review", run_kinds=("official",))["run_id"]))
                )
                desired_kind = "revision" if official_attempted else "official"
                existing = store.latest_run(target_day, "daily_review", run_kinds=("official", "revision"))
            elif locked_official is not None:
                if send:
                    # One official batch per day: resume/dedup the locked official batch cleanly (never create a 2nd official send!)
                    run_dir = Path(locked_official["out_dir"])
                    pages = json.loads((run_dir / "pages.json").read_text(encoding="utf-8"))
                    report_loaded = json.loads((run_dir / "review.json").read_text(encoding="utf-8"))
                    _verify_frozen_pages_integrity(locked_official, store.get_pages(int(locked_official["run_id"])), pages)
                    delivery = (
                        {"status": "ALREADY_SENT", "network_calls": 0}
                        if str(locked_official["delivery_status"]) == "SENT"
                        else _send_run_pages(store, locked_official, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                    )
                    return {
                        "status": report_loaded["status"],
                        "session_date_et": target_day,
                        "report_id": locked_official["report_id"],
                        "revision": locked_official["revision"],
                        "run_kind": str(locked_official.get("run_kind") or "official"),
                        "reused_existing_run": True,
                        "out_dir": str(run_dir),
                        "delivery": delivery,
                        "report": report_loaded,
                        "pages": pages,
                        "exit_code": 0 if _ok_delivery_status(delivery["status"]) else 2,
                    }
                desired_kind = "preview"
                existing = locked_official
            else:
                desired_kind = "official"
                existing = store.latest_run(target_day, "daily_review", run_kinds=("official",))

            snapshot = collect_session_snapshot(state_dir=state_root, session_date_et=target_day, cutoff_utc=cutoff_utc)
            report = investigate_session_snapshot(snapshot, state_dir=state_root)
            input_hash = _compute_input_hash(report)

            same_cutoff = (
                existing is not None
                and existing["cutoff_utc"] == cutoff_utc.isoformat()
                and int(existing["intraday_preview"]) == int(intraday_preview)
            )
            if same_cutoff and input_hash == existing["input_hash"]:
                run_dir = Path(existing["out_dir"])
                pages = json.loads((run_dir / "pages.json").read_text(encoding="utf-8"))
                report_loaded = json.loads((run_dir / "review.json").read_text(encoding="utf-8"))
                _verify_frozen_pages_integrity(existing, store.get_pages(int(existing["run_id"])), pages)
                delivery = (
                    _send_run_pages(store, existing, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                    if send
                    else {"status": existing["delivery_status"], "network_calls": 0}
                )
                return {
                    "status": report_loaded["status"],
                    "session_date_et": target_day,
                    "report_id": existing["report_id"],
                    "revision": existing["revision"],
                    "run_kind": str(existing.get("run_kind") or desired_kind),
                    "reused_existing_run": True,
                    "input_changed_hint": False,
                    "out_dir": str(run_dir),
                    "delivery": delivery,
                    "report": report_loaded,
                    "pages": pages,
                    "exit_code": 0 if (not send or _ok_delivery_status(delivery["status"])) else 2,
                }

            rev = store.next_revision(target_day, "daily_review")
            report_id = f"{target_day}-r{rev:03d}"
            pages = build_discord_pages(report, report_id=report_id, revision=rev, intraday_preview=intraday_preview)
            run_dir = _freeze_artifacts(
                out_root,
                report,
                pages,
                report_id=report_id,
                revision=rev,
                input_hash=input_hash,
                intraday_preview=intraday_preview,
                now_utc=now_utc,
            )
            run_row = store.create_run_and_pages(
                session_date_et=target_day,
                revision=rev,
                report_id=report_id,
                status=report["status"],
                cutoff_utc=cutoff_utc.isoformat(),
                intraday_preview=intraday_preview,
                run_kind=desired_kind,
                input_hash=input_hash,
                render_version=RENDER_VERSION,
                out_dir=str(run_dir),
                pages=pages,
                now_utc=now_utc,
            )

            if send:
                delivery = _send_run_pages(store, run_row, pages, discord_db=Path(discord_db), opener=opener, clock_utc=clock_utc, sleep_fn=sleep_fn)
                exit_code = 0 if _ok_delivery_status(delivery["status"]) else 2
            else:
                delivery = {"status": "PREVIEW_ONLY", "network_calls": 0}
                exit_code = 0

            return {
                "status": report["status"],
                "session_date_et": target_day,
                "report_id": report_id,
                "revision": rev,
                "run_kind": desired_kind,
                "intraday_preview": intraday_preview,
                "out_dir": str(run_dir),
                "delivery": delivery,
                "report": json.loads((run_dir / "review.json").read_text(encoding="utf-8")),
                "pages": pages,
                "exit_code": exit_code,
            }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Daily 4-engine post-market trade review & Discord pager")
    parser.add_argument("--date", help="NYSE trading date YYYY-MM-DD (default: today ET)")
    parser.add_argument("--as-of", help="Explicit ISO-8601 cutoff timestamp with timezone")
    parser.add_argument("--scheduled", action="store_true", help="Resolve latest post-close trading session automatically")
    parser.add_argument("--enabled-since", help="Earliest YYYY-MM-DD eligible for automatic catch-up/send")
    parser.add_argument("--preview", action="store_true", help="Generate artifacts and print preview without sending (default)")
    parser.add_argument("--send", action="store_true", help="Explicitly send pending pages to Discord report channel")
    parser.add_argument("--resume", action="store_true", help="Resume an existing official run's remaining safe pages")
    parser.add_argument("--revise", action="store_true", help="Create next revision draft if inputs changed")
    parser.add_argument("--revision", type=int, help="Explicit revision number N to resume (required for revision drafts)")
    parser.add_argument("--allow-non-trading", action="store_true", help="Allow generating review for a non-trading date")
    parser.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    parser.add_argument("--runs-db", default=str(DEFAULT_RUNS_DB))
    parser.add_argument("--discord-db", default=str(DEFAULT_DISCORD_DB))
    parser.add_argument("--lock-path", default=str(DEFAULT_LOCK_PATH))
    parser.add_argument("--json", action="store_true", help="Print structured JSON summary instead of Discord preview Markdown")
    args = parser.parse_args(argv)

    if args.preview and args.send:
        parser.error("Choose either --preview or --send")
    if args.revise and args.send:
        parser.error("--revise creates a draft only and cannot be combined with --send; use --resume --revision N --send")

    try:
        res = execute_daily_review(
            session_date_et=args.date,
            as_of=args.as_of,
            scheduled=args.scheduled,
            enabled_since=args.enabled_since,
            send=args.send,
            resume=args.resume,
            revise=args.revise,
            target_revision=args.revision,
            allow_non_trading=args.allow_non_trading,
            state_dir=args.state_dir,
            out_dir=args.out_dir,
            runs_db=args.runs_db,
            discord_db=args.discord_db,
            lock_path=args.lock_path,
        )
    except (ValueError, TradeReviewError) as exc:
        print(json.dumps({"status": "ERROR", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2

    if res.get("status") in ("MARKET_CLOSED", "BEFORE_CUTOFF", "ALREADY_RUNNING"):
        print(json.dumps({k: v for k, v in res.items() if k != "exit_code"}, ensure_ascii=False, indent=2))
        return int(res.get("exit_code", 0))

    if args.json:
        compact = {
            "status": res["status"],
            "session_date_et": res["session_date_et"],
            "report_id": res["report_id"],
            "revision": res["revision"],
            "out_dir": res["out_dir"],
            "delivery": res.get("delivery"),
            "counts": res["report"]["counts"],
            "totals": res["report"]["totals"],
            "total_pages": len(res["pages"]),
        }
        print(json.dumps(compact, ensure_ascii=False, indent=2))
    else:
        preview_path = Path(res["out_dir"]) / "discord_preview.md"
        print(preview_path.read_text(encoding="utf-8"))
        print(
            json.dumps(
                {
                    "report_id": res["report_id"],
                    "status": res["status"],
                    "out_dir": res["out_dir"],
                    "delivery": res.get("delivery"),
                },
                ensure_ascii=False,
            )
        )
    return int(res.get("exit_code", 0))


if __name__ == "__main__":
    raise SystemExit(main())
