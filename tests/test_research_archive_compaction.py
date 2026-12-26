"""Tests for two-tier lossless chunked research archive, gap/anomaly safety, and compaction parity."""

from __future__ import annotations

from contextlib import closing
from functools import partial
from datetime import datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import compact_research_archive as cra
import ignition_replay
import lab_events
import radar_review
import research_archive as ra
import s_tier_review
import spx_pulse_desk as spd
import tail_observer
from trade_review_data import ResearchIndexReader

UTC = timezone.utc


def _make_legacy_archive(root: Path, day: str = "2026-12-18") -> None:
    """Create a pure legacy record-indexed `.jsonl.gz` archive (simulating pre-migration state)."""
    root.mkdir(parents=True, exist_ok=True)
    shards_dir = root / "shards"
    shards_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(root / "index.sqlite3"))
    conn.executescript(
        """
        CREATE TABLE shards (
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
            owner_pid INTEGER,
            lease_expires_at_utc TEXT,
            lock_rel_path TEXT
        );
        CREATE INDEX idx_shards_lookup ON shards (dataset, session_date_et, ticker, state);
        CREATE TABLE records (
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
        CREATE INDEX idx_records_filter ON records (dataset, session_date_et, ticker, event_at_utc);
        CREATE INDEX idx_records_key_hash ON records (record_key, content_hash);
        CREATE TABLE daily_manifests (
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
        CREATE TABLE decision_audit (
            audit_id TEXT PRIMARY KEY,
            engine TEXT NOT NULL,
            session_date_et TEXT NOT NULL,
            ticker TEXT NOT NULL,
            decided_at_utc TEXT NOT NULL,
            status TEXT NOT NULL,
            payload_json TEXT NOT NULL
        );
        CREATE TABLE stream_health (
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
        CREATE TABLE archive_gaps (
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
        """
    )

    def add_legacy_shard(sid: str, ds: str, tk: str, envs: list[dict]) -> None:
        rel = Path("shards") / ds / day / tk / f"{sid}.jsonl.gz"
        full = root / rel
        full.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(full, "wt", encoding="utf-8") as fh:
            for env in envs:
                fh.write(ra._canonical_json(env) + "\n")
        sha = ra._file_sha256(full)
        bsz = full.stat().st_size
        min_ev = min(e["event_at_utc"] for e in envs)
        max_ev = max(e["event_at_utc"] for e in envs)
        conn.execute(
            """INSERT INTO shards VALUES (?,?,?,?,?,'COMPLETE',?,?,?,?,?,?,?,NULL,NULL,NULL)""",
            (sid, ds, day, tk, str(rel), len(envs), min_ev, max_ev, sha, bsz, min_ev, max_ev),
        )
        for idx, env in enumerate(envs):
            conn.execute(
                """INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    env["record_uid"], env["record_key"], env["version"], env["revision_type"],
                    env["content_hash"], ds, day, tk, env["event_at_utc"], env["received_at_utc"],
                    sid, idx, ra._canonical_json(env["metadata"]),
                ),
            )

    def mk(uid, rk, ver, rtype, ds, tk, ev, rc, payload, meta=None):
        return {
            "record_uid": uid,
            "record_key": rk,
            "version": ver,
            "revision_type": rtype,
            "content_hash": ra._content_hash(payload),
            "dataset": ds,
            "session_date_et": day,
            "ticker": tk,
            "event_at_utc": ev,
            "received_at_utc": rc,
            "metadata": meta or {},
            "payload": payload,
        }

    # ws_option_quote with v1..v3 revision chain on same record_key
    sym = "SPXW261218C07255000"
    add_legacy_shard("ws_1", "ws_option_quote", sym, [
        mk("u1", f"ws_option_quote:{sym}:t1", 1, "INITIAL", "ws_option_quote", sym,
           f"{day}T15:00:01+00:00", f"{day}T15:00:01.100000+00:00",
           {"contract_symbol": sym, "bid_usd": 10.0, "ask_usd": 10.5, "bid_size": 5, "ask_size": 5,
            "quoted_at": f"{day}T15:00:01+00:00", "quote_mode": "live", "confirmed": True}),
    ])
    add_legacy_shard("ws_2", "ws_option_quote", sym, [
        mk("u2", f"ws_option_quote:{sym}:t1", 2, "REVISION", "ws_option_quote", sym,
           f"{day}T15:00:01+00:00", f"{day}T15:00:01.300000+00:00",
           {"contract_symbol": sym, "bid_usd": 10.2, "ask_usd": 10.6, "bid_size": 4, "ask_size": 5,
            "quoted_at": f"{day}T15:00:01+00:00", "quote_mode": "live", "confirmed": True}),
        mk("u3", f"ws_option_quote:{sym}:t1", 3, "REVISION", "ws_option_quote", sym,
           f"{day}T15:00:01+00:00", f"{day}T15:00:01.500000+00:00",
           {"contract_symbol": sym, "bid_usd": 10.2, "ask_usd": 10.6, "bid_size": 4, "ask_size": 5,
            "quoted_at": f"{day}T15:00:01+00:00", "quote_mode": "live", "confirmed": True, "revision_status": "WITHDRAWN"}),
    ])
    # Separate pulse_option_quote (different received_at_utc!)
    add_legacy_shard("pq_1", "pulse_option_quote", sym, [
        mk("p1", f"pulse_option_quote:{sym}:t1", 1, "INITIAL", "pulse_option_quote", sym,
           f"{day}T15:00:01+00:00", f"{day}T15:00:01.250000+00:00",
           {"symbol": sym, "bid": 10.0, "ask": 10.5, "bid_size": 5, "ask_size": 5,
            "quoted_at": f"{day}T15:00:01+00:00", "received_at": f"{day}T15:00:01.250000+00:00"}),
    ])
    # flow_ws_revision with order + cancel/bust
    add_legacy_shard("fr_1", "flow_ws_revision", "SPX", [
        mk("f1", f"flow_ws_revision:{day}:agg1", 1, "INITIAL", "flow_ws_revision", "SPX",
           f"{day}T15:00:05+00:00", f"{day}T15:00:05.100000+00:00",
           {"aggregate_id": "agg1", "kind": "order", "contract_symbol": sym, "occurred_at": f"{day}T15:00:05+00:00",
            "side": "A", "contracts": 5, "premium_usd": 25000.0}),
        mk("f2", f"flow_ws_revision:{day}:agg1", 2, "REVISION", "flow_ws_revision", "SPX",
           f"{day}T15:00:05+00:00", f"{day}T15:00:06.100000+00:00",
           {"aggregate_id": "agg1", "kind": "cancel", "contract_symbol": sym, "revision_status": "WITHDRAWN"}),
    ])
    # pulse_flow_ws with derived fields (kept separate per Codex P0-3!)
    add_legacy_shard("pf_1", "pulse_flow_ws", sym, [
        mk("pf1", f"pulse_flow_ws:{sym}:t5:25000", 1, "INITIAL", "pulse_flow_ws", sym,
           f"{day}T15:00:05+00:00", f"{day}T15:00:05.200000+00:00",
           {"contract_symbol": sym, "premium_usd": 25000.0, "near_wall": True, "is_0dte": True}),
    ])
    # pulse_index_tick
    add_legacy_shard("it_1", "pulse_index_tick", "SPX", [
        mk("it1", f"pulse_index_tick:SPX:t1", 1, "INITIAL", "pulse_index_tick", "SPX",
           f"{day}T15:00:00+00:00", f"{day}T15:00:00.050000+00:00",
           {"ticker": "SPX", "price": 7250.25, "ts_utc": f"{day}T15:00:00+00:00"}),
    ])
    # Tier 2 spx_heatmap_5m
    add_legacy_shard("hm_1", "spx_heatmap_5m", "SPX", [
        mk("hm1", f"spx_heatmap_5m:SPX:{day}T15:00:00+00:00", 1, "INITIAL", "spx_heatmap_5m", "SPX",
           f"{day}T15:00:00+00:00", f"{day}T15:00:05+00:00",
           {"data": {"ticker": "SPX", "bucket_at": f"{day}T15:00:00+00:00"}}),
    ])
    # Discrete gaps in same minute (must NOT bridge 15:01:15..15:01:30!)
    conn.executemany(
        "INSERT INTO archive_gaps VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        [
            ("g1", day, "ws_option_quote", sym, "QUEUE_DROP", f"{day}T15:01:05+00:00", f"{day}T15:01:08+00:00",
             "OPEN", "lost_count=3", f"{day}T15:01:09+00:00", f"{day}T15:01:09+00:00"),
            ("g2", day, "ws_option_quote", sym, "QUEUE_DROP", f"{day}T15:01:40+00:00", f"{day}T15:01:45+00:00",
             "OPEN", "lost_count=7", f"{day}T15:01:46+00:00", f"{day}T15:01:46+00:00"),
        ],
    )
    # stream_health with steady duplicates + disconnect/reconnect
    conn.executemany(
        """INSERT INTO stream_health (recorded_at_utc, session_date_et, stream_kind, status,
           active_ticker, subscribed_contracts_json, error_text, metadata_json) VALUES (?,?,?,?,?,?,?,?)""",
        [
            (f"{day}T15:00:01+00:00", day, "market_and_flow", "market=CONNECTED|flow=CONNECTED", "SPX", "[]", "", "{}"),
            (f"{day}T15:00:10+00:00", day, "market_and_flow", "market=CONNECTED|flow=CONNECTED", "SPX", "[]", "", "{}"),
            (f"{day}T15:00:20+00:00", day, "market_and_flow", "market=DISCONNECTED|flow=CONNECTED", "SPX", "[]", "ws drop", "{}"),
            (f"{day}T15:01:10+00:00", day, "market_and_flow", "market=CONNECTED|flow=CONNECTED", "SPX", "[]", "", "{}"),
        ],
    )
    conn.execute(
        "INSERT INTO decision_audit VALUES (?,?,?,?,?,?,?)",
        ("a1", "pulse_t3", day, "SPX", f"{day}T15:00:10+00:00", "T3_ENTRY_CHECK", "{}"),
    )
    conn.execute(
        "INSERT INTO daily_manifests VALUES (?,?,?,?,?,?,?,?,?,?)",
        (day, "spx_heatmap_5m", "SPX", "COMPLETE", 1, 1, "[]", "[]", "", f"{day}T21:00:00+00:00"),
    )
    conn.commit()
    conn.close()


class TestResearchArchiveCompaction(unittest.TestCase):
    def test_tier1_chunk_versions_across_batches_restarts_and_zero_records_rows(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            rk = f"ws_option_quote:{sym}:t1"

            # Batch 1: write v1 and duplicate v1 + a second contract in same chunk
            with closing(ra.ResearchArchive(root)) as arch:
                st1 = arch.append_records([
                    {"record_key": rk, "dataset": "ws_option_quote", "session_date_et": day, "ticker": sym,
                     "event_at_utc": f"{day}T15:00:01+00:00", "received_at_utc": f"{day}T15:00:01.1+00:00",
                     "payload": {"bid_usd": 10.0, "ask_usd": 10.5}},
                    {"record_key": rk, "dataset": "ws_option_quote", "session_date_et": day, "ticker": sym,
                     "event_at_utc": f"{day}T15:00:01+00:00", "received_at_utc": f"{day}T15:00:01.15+00:00",
                     "payload": {"bid_usd": 10.0, "ask_usd": 10.5}},
                    {"record_key": f"ws_option_quote:SPXW261218P07250000:t1", "dataset": "ws_option_quote",
                     "session_date_et": day, "ticker": "SPXW261218P07250000",
                     "event_at_utc": f"{day}T15:00:01+00:00", "received_at_utc": f"{day}T15:00:01.1+00:00",
                     "payload": {"bid_usd": 5.0, "ask_usd": 5.4}},
                ])
                self.assertEqual(st1["written_initial"], 2)
                self.assertEqual(st1["duplicates_skipped"], 1)
                self.assertEqual(st1["shards_created"], 1)
                rec_cnt = arch.conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
                self.assertEqual(rec_cnt, 0)

            # Reopen (restart) and append revision v2 + v3
            with closing(ra.ResearchArchive(root)) as arch:
                st2 = arch.append_records([
                    {"record_key": rk, "dataset": "ws_option_quote", "session_date_et": day, "ticker": sym,
                     "event_at_utc": f"{day}T15:00:01+00:00", "received_at_utc": f"{day}T15:00:01.3+00:00",
                     "payload": {"bid_usd": 10.2, "ask_usd": 10.6}},
                    {"record_key": rk, "dataset": "ws_option_quote", "session_date_et": day, "ticker": sym,
                     "event_at_utc": f"{day}T15:00:01+00:00", "received_at_utc": f"{day}T15:00:01.5+00:00",
                     "payload": {"bid_usd": 10.4, "ask_usd": 10.8}},
                ])
                self.assertEqual(st2["written_revision"], 2)
                self.assertEqual(st2["written_initial"], 0)
                envs = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, ticker=sym, latest_only=False)
                self.assertEqual([e["version"] for e in envs], [1, 2, 3])
                self.assertEqual([e["revision_type"] for e in envs], ["INITIAL", "REVISION", "REVISION"])
                latest = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, ticker=sym, latest_only=True)
                self.assertEqual(len(latest), 1)
                self.assertEqual(latest[0]["version"], 3)

    def test_concurrent_two_process_version_allocation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            # Pre-initialize schema (matches production where index.sqlite3 already exists)
            ra.ResearchArchive(root).close()
            code = (
                "import sys, research_archive as ra; "
                f"a = ra.ResearchArchive({str(root)!r}); "
                "n = int(sys.argv[1]); "
                f"a.append_records([{{'record_key':'ws_option_quote:{sym}:shared','dataset':'ws_option_quote',"
                f"'session_date_et':'{day}','ticker':'{sym}','event_at_utc':'{day}T15:00:01+00:00',"
                "'payload':{'bid':10.0+n*0.1}}]); a.close()"
            )
            p1 = subprocess.Popen([sys.executable, "-B", "-c", code, "1"])
            p2 = subprocess.Popen([sys.executable, "-B", "-c", code, "2"])
            self.assertEqual(p1.wait(timeout=15), 0)
            self.assertEqual(p2.wait(timeout=15), 0)
            with closing(ra.ResearchArchive(root, read_only=True)) as arch:
                envs = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, ticker=sym, latest_only=False)
                self.assertEqual(sorted(e["version"] for e in envs), [1, 2])
                self.assertEqual(arch.conn.execute("SELECT COUNT(*) FROM records").fetchone()[0], 0)

    def test_uncapped_gaps_discrete_windows_and_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym_a = "SPXW261218C07255000"
            sym_b = "SPXW261218P07250000"
            t0 = datetime(2026, 12, 18, 15, 0, 0, tzinfo=UTC)
            with closing(ra.ResearchArchive(root)) as arch:
                # 60 gaps; only #21 and #51 overlap target window [15:30:00, 15:30:15]
                for i in range(60):
                    if i in (20, 50):
                        ws = t0 + timedelta(minutes=30, seconds=5)
                        we = t0 + timedelta(minutes=30, seconds=10)
                    else:
                        ws = t0 + timedelta(seconds=i * 10)
                        we = ws + timedelta(seconds=2)
                    arch.record_gap(
                        gap_id=f"g{i}",
                        session_date_et=day,
                        dataset="pulse_option_quote",
                        ticker=sym_a,
                        gap_kind="QUEUE_DROP",
                        window_start_utc=ws.isoformat(),
                        window_end_utc=we.isoformat(),
                        notes=f"lost_count={i+1}",
                        now=ws,
                    )
                # Discrete same-minute gaps for sym_b
                arch.record_gap(
                    gap_id="b1", session_date_et=day, dataset="pulse_option_quote", ticker=sym_b,
                    gap_kind="QUEUE_DROP", window_start_utc=f"{day}T15:01:05+00:00",
                    window_end_utc=f"{day}T15:01:08+00:00", lost_count=2, now=t0 + timedelta(minutes=1, seconds=8),
                )
                arch.record_gap(
                    gap_id="b2", session_date_et=day, dataset="pulse_option_quote", ticker=sym_b,
                    gap_kind="QUEUE_DROP", window_start_utc=f"{day}T15:01:40+00:00",
                    window_end_utc=f"{day}T15:01:45+00:00", lost_count=4, now=t0 + timedelta(minutes=1, seconds=45),
                )

            with closing(ResearchIndexReader(root)) as reader:
                hit_a = reader.has_archive_gap_in_window(
                    dataset="pulse_option_quote", session_date_et=day, ticker=sym_a,
                    start_utc=t0 + timedelta(minutes=30), end_utc=t0 + timedelta(minutes=30, seconds=15),
                    cutoff_utc=t0 + timedelta(minutes=31),
                )
                self.assertTrue(hit_a)
                # Unrelated contract must NOT be rejected
                hit_other = reader.has_archive_gap_in_window(
                    dataset="pulse_option_quote", session_date_et=day, ticker=sym_b,
                    start_utc=t0 + timedelta(minutes=30), end_utc=t0 + timedelta(minutes=30, seconds=15),
                    cutoff_utc=t0 + timedelta(minutes=31),
                )
                self.assertFalse(hit_other)
                # Middle of same minute between b1 and b2 must NOT be falsely bridged
                hit_mid = reader.has_archive_gap_in_window(
                    dataset="pulse_option_quote", session_date_et=day, ticker=sym_b,
                    start_utc=datetime(2026, 12, 18, 15, 1, 15, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 1, 30, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 2, 0, tzinfo=UTC),
                )
                self.assertFalse(hit_mid)
                # Verify s_tier_review.archive_probe catches gap #21/#51 via uncapped check
                row = {
                    "contract_symbol": sym_a,
                    "session_date_et": day,
                    "quantity": 1,
                    "entry_option_price": 10.0,
                    "exit_option_price": 11.0,
                    "fees_usd": 2.0,
                    "realized_pnl_usd": 98.0,
                    "open_quote_at": (t0 + timedelta(minutes=30)).isoformat(),
                    "close_quote_at": (t0 + timedelta(minutes=30, seconds=15)).isoformat(),
                }
                with patch.object(s_tier_review, "ResearchIndexReader", return_value=ResearchIndexReader(root)):
                    res = s_tier_review.archive_probe(
                        Path(td), s_tier_review.PULSE, row,
                        t0 + timedelta(minutes=30), t0 + timedelta(minutes=30, seconds=15),
                    )
                self.assertEqual(res["status"], "ARCHIVE_GAP")
                # Fail-closed when connection is unavailable
                reader.conn.close()
                reader.conn = None
                self.assertIsNone(reader.has_archive_gap_in_window(
                    dataset="pulse_option_quote", session_date_et=day, ticker=sym_a,
                    start_utc=t0, end_utc=t0 + timedelta(seconds=10), cutoff_utc=t0 + timedelta(seconds=10),
                ))

    def test_record_gap_extends_window_and_accumulates_lost_count(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.record_gap(
                    gap_id="qd1", session_date_et="2026-12-18", dataset="ws_option_quote",
                    ticker="SPXW261218C07255000", gap_kind="QUEUE_DROP",
                    window_start_utc="2026-12-18T15:00:10+00:00", window_end_utc="2026-12-18T15:00:12+00:00",
                    lost_count=3, accumulate=True,
                )
                arch.record_gap(
                    gap_id="qd1", session_date_et="2026-12-18", dataset="ws_option_quote",
                    ticker="SPXW261218C07255000", gap_kind="QUEUE_DROP",
                    window_start_utc="2026-12-18T15:00:05+00:00", window_end_utc="2026-12-18T15:00:20+00:00",
                    lost_count=7, accumulate=True,
                )
                row = arch.conn.execute("SELECT window_start_utc, window_end_utc, lost_count, notes FROM archive_gaps WHERE gap_id='qd1'").fetchone()
                self.assertEqual(row[0], "2026-12-18T15:00:05+00:00")
                self.assertEqual(row[1], "2026-12-18T15:00:20+00:00")
                self.assertEqual(row[2], 10)
                self.assertEqual(row[3], "lost_count=10")

    def test_stream_health_throttle_and_cross_window_disconnect(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                with closing(ra.AsyncArchiveTap(arch, poll_interval_seconds=0.02, flush_interval_seconds=0.05)) as tap:
                    clock = [datetime(2026, 12, 18, 15, 0, 0, tzinfo=UTC)]
                    svc = spd.PulseDeskService(
                        db_path=Path(td) / "desk.sqlite3",
                        archive_tap=tap,
                        now_fn=lambda: clock[0],
                    )
                    svc.session_date_et = day
                    ok_status = {"market_ws": "CONNECTED", "flow_ws": "CONNECTED", "active_ticker": "SPX", "last_error": None}
                    svc.update_ws_status(ok_status)
                    clock[0] = datetime(2026, 12, 18, 15, 0, 10, tzinfo=UTC)
                    svc.update_ws_status(ok_status)  # throttled
                    clock[0] = datetime(2026, 12, 18, 15, 0, 20, tzinfo=UTC)
                    svc.update_ws_status({**ok_status, "market_ws": "DISCONNECTED", "last_error": "drop"})  # immediate
                    clock[0] = datetime(2026, 12, 18, 15, 1, 10, tzinfo=UTC)
                    svc.update_ws_status(ok_status)  # immediate recovery
                    clock[0] = datetime(2026, 12, 18, 15, 2, 15, tzinfo=UTC)
                    svc.update_ws_status(ok_status)  # >=60s heartbeat
                    tap.flush(timeout=5.0)
                cnt = arch.conn.execute("SELECT COUNT(*) FROM stream_health WHERE session_date_et=?", (day,)).fetchone()[0]
                self.assertEqual(cnt, 4)

            with closing(ResearchIndexReader(root)) as reader:
                # Inside disconnect span [15:00:30, 15:00:32] must see carry-in DISCONNECTED!
                anoms = reader.query_stream_anomalies_window(
                    session_date_et=day,
                    start_utc=datetime(2026, 12, 18, 15, 0, 30, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 0, 32, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 32, tzinfo=UTC),
                )
                self.assertEqual(len(anoms), 1)
                self.assertIn("DISCONNECTED", anoms[0]["status"])
                # After recovery at 15:01:10, window [15:01:20, 15:01:25] is clean!
                clean = reader.query_stream_anomalies_window(
                    session_date_et=day,
                    start_utc=datetime(2026, 12, 18, 15, 1, 20, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 1, 25, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 1, 25, tzinfo=UTC),
                )
                self.assertEqual(clean, [])

    def test_recover_orphans_handles_chunk_zst_and_tmp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                sid = f"ws_option_quote_{day}_chunk_orphan"
                rel = Path("shards/ws_option_quote") / day / "_chunks" / f"{sid}.jsonl.zst"
                full = root / rel
                full.parent.mkdir(parents=True, exist_ok=True)
                env = {
                    "record_uid": "u99", "record_key": "k99", "version": 1, "revision_type": "INITIAL",
                    "content_hash": ra._content_hash({"bid": 1.0}), "dataset": "ws_option_quote",
                    "session_date_et": day, "ticker": "SPXW261218C07255000",
                    "event_at_utc": f"{day}T15:00:00+00:00", "received_at_utc": f"{day}T15:00:00.1+00:00",
                    "metadata": {}, "payload": {"bid": 1.0},
                }
                ra.write_chunk_envelopes(full, [env], arch.chunk_format)
                tmp_orphan = full.parent / f"{sid}_stray.jsonl.zst.tmp"
                tmp_orphan.write_bytes(b"partial")
                with arch.conn:
                    arch.conn.execute(
                        """INSERT INTO shards (shard_id, dataset, session_date_et, ticker, rel_path, state,
                           record_count, created_at_utc, storage_format, index_mode)
                           VALUES (?, 'ws_option_quote', ?, '*', ?, 'WRITING', 0, ?, ?, 'chunk')""",
                        (sid, day, str(rel), f"{day}T15:00:00+00:00", arch.chunk_format),
                    )
                rec = arch.recover_orphans(now=datetime(2026, 12, 18, 16, 0, 0, tzinfo=UTC))
                self.assertIn(sid, rec["recovered_complete"])
                self.assertEqual(len(rec["quarantined_tmp"]), 1)
                st_cnt = arch.conn.execute("SELECT COUNT(*) FROM shard_tickers WHERE shard_id=?", (sid,)).fetchone()[0]
                self.assertEqual(st_cnt, 1)

    def test_pilot_compaction_parity_causal_cutoffs_and_readers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            dst = Path(td) / "dst"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            _make_legacy_archive(src, day=day)

            # Pilot compact into isolated dst (src stays untouched!)
            manifest = cra.pilot_compact_day(
                day=day, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01
            )
            self.assertEqual(manifest["integrity_check"], "ok")
            self.assertEqual(manifest["stream_health_source_rows"], 4)
            self.assertEqual(manifest["stream_health_kept_rows"], 3)
            self.assertEqual(manifest["source_gap_rows"], 2)

            # Resume idempotency check
            manifest2 = cra.pilot_compact_day(
                day=day, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01
            )
            self.assertEqual(manifest2["datasets"]["ws_option_quote"]["output_files"],
                             manifest["datasets"]["ws_option_quote"]["output_files"])

            # Event-by-event parity verification
            parity = cra.verify_parity(source_dir=src, target_dir=dst, day=day)
            self.assertTrue(parity["ok"], parity["errors"])
            self.assertEqual(parity["gap_mismatches"], 0)
            self.assertEqual(parity["datasets"]["pulse_option_quote"]["source_count"], 1)
            self.assertEqual(parity["datasets"]["pulse_flow_ws"]["source_count"], 1)

            # Verify causal cutoffs strictly between WS v1 (15:00:01.1) and Pulse v1 (15:00:01.25) and WS v2 (15:00:01.3) and WS v3 WITHDRAWN (15:00:01.5)
            with closing(ResearchIndexReader(dst)) as reader:
                q_at_15 = reader.query_records(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 1, 150000, tzinfo=UTC), latest_only=False,
                )
                self.assertEqual([e["version"] for e in q_at_15], [1])
                self.assertEqual(q_at_15[0]["payload"]["bid_usd"], 10.0)

                pq_at_15 = reader.query_records(
                    dataset="pulse_option_quote", session_date_et=day, ticker=sym,
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 1, 150000, tzinfo=UTC), latest_only=False,
                )
                self.assertEqual(pq_at_15, [])  # Pulse not yet received at .15s!

                q_at_35 = reader.query_records(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 1, 350000, tzinfo=UTC), latest_only=False,
                )
                self.assertEqual([e["version"] for e in q_at_35], [1, 2])

                q_at_60 = reader.query_records(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 1, 600000, tzinfo=UTC), latest_only=False,
                )
                # v3 is WITHDRAWN, must be filtered out by ResearchIndexReader
                self.assertEqual([e["version"] for e in q_at_60], [1, 2])

                # Discrete gap check preserved in archive_gap_chunks (must NOT bridge 15:01:15..15:01:30!)
                self.assertFalse(reader.has_archive_gap_in_window(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    start_utc=datetime(2026, 12, 18, 15, 1, 15, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 1, 30, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 2, 0, tzinfo=UTC),
                ))
                self.assertTrue(reader.has_archive_gap_in_window(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    start_utc=datetime(2026, 12, 18, 15, 1, 41, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 1, 42, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 2, 0, tzinfo=UTC),
                ))
                # Causally hidden gap (created_at_utc > cutoff_utc) must NOT leak
                self.assertFalse(reader.has_archive_gap_in_window(
                    dataset="ws_option_quote", session_date_et=day, ticker=sym,
                    start_utc=datetime(2026, 12, 18, 15, 1, 41, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 18, 15, 1, 42, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 18, 15, 1, 43, tzinfo=UTC),
                ))

            # ignition_replay must preserve flow_ws_revision cancel/WITHDRAWN tokens!
            dst_state = Path(td) / "state_wrap"
            dst_state.mkdir(parents=True, exist_ok=True)
            (dst_state / "research").symlink_to(dst)
            counts = {}
            rows = list(ignition_replay.archive_rows(dst_state, day, counts))
            flow_rows = [r for r in rows if r["dataset"] == "flow_ws_revision"]
            self.assertEqual(len(flow_rows), 2)
            self.assertTrue(any(r["payload"].get("revision_status") == "WITHDRAWN" for r in flow_rows))

            # tail_observer chunk-aware discovery
            diag = tail_observer.diagnose_legacy_archive(day, research_dir=dst, desk_db=Path(td) / "none.sqlite3")
            self.assertIn("ws_option_quote", diag["legacy_records"])
            self.assertGreaterEqual(diag["legacy_records"]["ws_option_quote"]["contracts_queried"], 1)

    def test_disk_space_guard_aborts_compaction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            dst = Path(td) / "dst"
            _make_legacy_archive(src, day="2026-12-18")
            with self.assertRaises(ra.ResearchArchiveError):
                cra.pilot_compact_day(
                    day="2026-12-18", source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=999999.0
                )

    def test_compact_live_day_marks_superseded_and_preserves_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([{
                    "record_key": f"ws_option_quote:{sym}:t1", "dataset": "ws_option_quote",
                    "session_date_et": day, "ticker": sym, "event_at_utc": f"{day}T15:00:01+00:00",
                    "received_at_utc": f"{day}T15:00:01.1+00:00", "payload": {"bid_usd": 10.0},
                }])
                arch.append_records([{
                    "record_key": f"ws_option_quote:{sym}:t2", "dataset": "ws_option_quote",
                    "session_date_et": day, "ticker": sym, "event_at_utc": f"{day}T15:00:02+00:00",
                    "received_at_utc": f"{day}T15:00:02.1+00:00", "payload": {"bid_usd": 10.5},
                }])
            res = cra.compact_live_day(day=day, research_dir=root, storage_format="zstd", min_free_gib=0.01)
            self.assertEqual(res["datasets"]["ws_option_quote"]["superseded_chunks"], 2)
            self.assertEqual(res["datasets"]["ws_option_quote"]["record_count"], 2)
            with closing(ra.ResearchArchive(root, read_only=True)) as arch:
                sup = arch.conn.execute("SELECT COUNT(*) FROM shards WHERE state='SUPERSEDED'").fetchone()[0]
                comp = arch.conn.execute("SELECT COUNT(*) FROM shards WHERE state='COMPLETE'").fetchone()[0]
                self.assertEqual(sup, 2)
                self.assertEqual(comp, 1)
                envs = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, latest_only=False)
                self.assertEqual(len(envs), 2)

    def test_spx_backtest_and_flow_exit_observation_read_chunk_archive(self) -> None:
        import spx_backtest
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([
                    {
                        "record_key": f"ws_option_quote:{sym}:q1",
                        "dataset": "ws_option_quote",
                        "session_date_et": day,
                        "ticker": sym,
                        "event_at_utc": f"{day}T15:00:01+00:00",
                        "received_at_utc": f"{day}T15:00:01.100000+00:00",
                        "payload": {
                            "contract_symbol": sym,
                            "bid_usd": 10.0,
                            "ask_usd": 10.5,
                            "quoted_at": f"{day}T15:00:01+00:00",
                            "quote_mode": "live",
                            "confirmed": True,
                        },
                    },
                    {
                        "record_key": f"ws_option_quote:{sym}:q2",
                        "dataset": "ws_option_quote",
                        "session_date_et": day,
                        "ticker": sym,
                        "event_at_utc": f"{day}T15:00:02+00:00",
                        "received_at_utc": f"{day}T15:00:02.100000+00:00",
                        "payload": {
                            "contract_symbol": sym,
                            "bid_usd": 11.0,
                            "ask_usd": 11.5,
                            "quoted_at": f"{day}T15:00:02+00:00",
                            "quote_mode": "delayed",
                            "confirmed": True,
                        },
                    },
                    {
                        "record_key": "flow_exit_observation:pos1:1",
                        "dataset": "flow_exit_observation",
                        "session_date_et": day,
                        "ticker": "NVDA",
                        "event_at_utc": f"{day}T15:00:05+00:00",
                        "received_at_utc": f"{day}T15:00:05.100000+00:00",
                        "payload": {"position_id": "pos1", "bid": 2.5},
                    },
                ])
                # Verify zero rows inserted into `records`
                self.assertEqual(arch.conn.execute("SELECT COUNT(*) FROM records").fetchone()[0], 0)

            with closing(ra.ResearchArchive(root, read_only=True)) as arch:
                store = spx_backtest.load_session_quotes(arch, day)
                # q1 at 15:00:01 is live -> valid
                res1 = store.lookup(
                    [sym],
                    datetime(2026, 12, 18, 15, 0, 1, 500000, tzinfo=UTC),
                    session_date_et=day,
                )
                quotes1 = res1["data"]["quotes"]
                self.assertEqual(len(quotes1), 1)
                self.assertEqual(quotes1[0]["bid_usd"], 10.0)
                # q2 at 15:00:02 is delayed -> invalidates prior live quote (not returned as valid)
                res2 = store.lookup(
                    [sym],
                    datetime(2026, 12, 18, 15, 0, 2, 500000, tzinfo=UTC),
                    session_date_et=day,
                )
                quotes2 = res2["data"]["quotes"]
                self.assertTrue(not quotes2 or quotes2[0].get("bid_usd") is None)
                # flow_exit_observation readable losslessly from chunk shard
                obs = arch.read_latest_records(dataset="flow_exit_observation", session_date_et=day, latest_only=False)
                self.assertEqual(len(obs), 1)
                self.assertEqual(obs[0]["payload"]["position_id"], "pos1")


class TestCodexReReviewRegressions(unittest.TestCase):
    """Reproducible regressions for Findings A-F and §3.1 in storage-optimization-codex-re-review-2026-12-21.md."""

    def test_codex_a_late_recovered_chunk_and_corrupt_shard_version_chain(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            sym = "SPXW261218C07255000"
            rk = f"ws_option_quote:{sym}:K"
            with closing(ra.ResearchArchive(root)) as arch:
                # Install temporary trigger to abort UPDATE shards SET state='COMPLETE' after chunk file publish
                arch.conn.execute(
                    """
                    CREATE TRIGGER abort_complete BEFORE UPDATE OF state ON shards
                    WHEN NEW.state = 'COMPLETE'
                    BEGIN
                        SELECT RAISE(ABORT, 'injected crash before COMPLETE');
                    END;
                    """
                )
                arch.conn.commit()
                with self.assertRaises(sqlite3.IntegrityError):
                    arch.append_records([{
                        "record_key": rk, "dataset": "ws_option_quote", "session_date_et": day,
                        "ticker": sym, "event_at_utc": f"{day}T15:00:01+00:00",
                        "received_at_utc": f"{day}T15:00:01.1+00:00", "payload": {"bid": 10.0},
                    }])
                arch.conn.execute("DROP TRIGGER abort_complete")
                # Expire lease so later recover_orphans / sync can recover chunk 1
                arch.conn.execute(
                    "UPDATE shards SET lease_expires_at_utc = ? WHERE state = 'WRITING'",
                    ("2026-12-18T00:00:00+00:00",),
                )
                arch.conn.commit()
                # Write another key K2 (advances rowid past chunk 1)
                arch.append_records([{
                    "record_key": f"ws_option_quote:{sym}:K2", "dataset": "ws_option_quote",
                    "session_date_et": day, "ticker": sym, "event_at_utc": f"{day}T15:00:02+00:00",
                    "received_at_utc": f"{day}T15:00:02.1+00:00", "payload": {"bid": 20.0},
                }])
                # Recover orphan chunk 1 (if not already recovered cleanly during K2 write)
                arch.recover_orphans(now=datetime(2026, 12, 18, 16, 0, 0, tzinfo=UTC))
                # Now write different payload for K -> MUST be version 2!
                arch.append_records([{
                    "record_key": rk, "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": sym, "event_at_utc": f"{day}T15:00:03+00:00",
                    "received_at_utc": f"{day}T15:00:03.1+00:00", "payload": {"bid": 11.0},
                }])
                envs = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, ticker=sym, latest_only=False)
                k_envs = [e for e in envs if e["record_key"] == rk]
                self.assertEqual([e["version"] for e in k_envs], [1, 2])

            # Sidecar loss: deleting session_versions/<day>.sqlite3 must rebuild from shards -> next K is v3!
            sidecar = root / "session_versions" / f"{day}.sqlite3"
            for p in (sidecar, sidecar.with_suffix(".sqlite3-wal"), sidecar.with_suffix(".sqlite3-shm")):
                p.unlink(missing_ok=True)
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([{
                    "record_key": rk, "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": sym, "event_at_utc": f"{day}T15:00:04+00:00",
                    "received_at_utc": f"{day}T15:00:04.1+00:00", "payload": {"bid": 12.0},
                }])
                envs = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day, ticker=sym, latest_only=False)
                k_envs = [e for e in envs if e["record_key"] == rk]
                self.assertEqual([e["version"] for e in k_envs], [1, 2, 3])

            # Corrupt COMPLETE chunk file: delete sidecar and corrupt one shard -> must refuse write!
            for p in (sidecar, sidecar.with_suffix(".sqlite3-wal"), sidecar.with_suffix(".sqlite3-shm")):
                p.unlink(missing_ok=True)
            with closing(ra.ResearchArchive(root)) as arch:
                rel = arch.conn.execute(
                    "SELECT rel_path FROM shards WHERE dataset='ws_option_quote' AND state='COMPLETE' LIMIT 1"
                ).fetchone()[0]
                (root / str(rel)).write_bytes(b"corrupt zstd payload")
                with self.assertRaises(ra.ResearchArchiveError):
                    arch.append_records([{
                        "record_key": rk, "dataset": "ws_option_quote", "session_date_et": day,
                        "ticker": sym, "event_at_utc": f"{day}T15:00:05+00:00",
                        "received_at_utc": f"{day}T15:00:05.1+00:00", "payload": {"bid": 13.0},
                    }])

    def test_codex_b_verify_parity_catches_missing_audit_manifest_health_and_shard_tickers(self) -> None:
        import shutil
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            base_dst = Path(td) / "base_dst"
            day = "2026-12-18"
            _make_legacy_archive(src, day=day)
            cra.pilot_compact_day(day=day, source_dir=src, output_dir=base_dst, storage_format="zstd", min_free_gib=0.01)
            ok_rep = cra.verify_parity(source_dir=src, target_dir=base_dst, day=day)
            self.assertTrue(ok_rep["ok"], ok_rep["errors"])

            faults = [
                ("decision_audit", "DELETE FROM decision_audit"),
                ("daily_manifests", "DELETE FROM daily_manifests"),
                ("stream_health", "DELETE FROM stream_health"),
                ("shard_tickers", "DELETE FROM shard_tickers WHERE dataset='ws_option_quote'"),
            ]
            for label, sql in faults:
                dst = Path(td) / f"dst_{label}"
                shutil.copytree(base_dst, dst)
                with closing(sqlite3.connect(str(dst / "index.sqlite3"))) as c:
                    c.execute(sql)
                    c.commit()
                rep = cra.verify_parity(source_dir=src, target_dir=dst, day=day)
                self.assertFalse(rep["ok"], f"verify_parity missed injected fault: {label}")
                joined = " ".join(rep["errors"])
                self.assertIn(label if label != "shard_tickers" else "ws_option_quote", joined)

    def test_codex_c_verify_parity_full_gaps_and_re_migration_of_gap_chunks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            dst = Path(td) / "dst"
            dst2 = Path(td) / "dst2"
            day = "2026-12-18"
            _make_legacy_archive(src, day=day)
            # Add 49 more gaps (total 51): #3-#50 share g1 window; #51 is on a brand new contract
            with closing(sqlite3.connect(str(src / "index.sqlite3"))) as c:
                for i in range(3, 51):
                    c.execute(
                        "INSERT INTO archive_gaps VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (f"g{i}", day, "ws_option_quote", "SPXW261218C07255000", "QUEUE_DROP",
                         f"{day}T15:01:05+00:00", f"{day}T15:01:08+00:00", "OPEN", f"lost_count={i}",
                         f"{day}T15:01:09+00:00", f"{day}T15:01:09+00:00"),
                    )
                c.execute(
                    "INSERT INTO archive_gaps VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    ("g51", day, "ws_option_quote", "SPXW261218P07000000", "QUEUE_DROP",
                     f"{day}T15:09:00+00:00", f"{day}T15:09:05+00:00", "OPEN", "lost_count=99",
                     f"{day}T15:09:06+00:00", f"{day}T15:09:06+00:00"),
                )
                c.commit()

            # Build a target that only has g1 & g2 by compacting first, then overwriting gap chunk with 2 rows
            cra.pilot_compact_day(day=day, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            full_rep = cra.verify_parity(source_dir=src, target_dir=dst, day=day)
            self.assertTrue(full_rep["ok"], full_rep["errors"])

            # Re-migrate compacted dst (0 rows in archive_gaps, 51 in archive_gap_chunks) -> dst2
            cra.pilot_compact_day(day=day, source_dir=dst, output_dir=dst2, storage_format="zstd", min_free_gib=0.01)
            re_rep = cra.verify_parity(source_dir=dst, target_dir=dst2, day=day)
            self.assertTrue(re_rep["ok"], re_rep["errors"])
            self.assertEqual(re_rep.get("source_gap_count"), 51)
            self.assertEqual(re_rep.get("target_gap_count"), 51)

            # Truncate dst2 gap chunk to only g1 & g2 -> verify_parity MUST FAIL (catch missing #51!)
            with closing(sqlite3.connect(str(dst2 / "index.sqlite3"))) as c:
                rel, fmt = c.execute("SELECT rel_path, storage_format FROM archive_gap_chunks LIMIT 1").fetchone()
            gap_path = dst2 / str(rel)
            with ra._open_chunk_text_read(gap_path, str(fmt)) as fh:
                lines = [l for l in fh if l.strip()]
            keep = [l for l in lines if '"gap_id":"g1"' in l or '"gap_id":"g2"' in l]
            with ra._open_chunk_text_write(gap_path, str(fmt)) as fh:
                for l in keep:
                    fh.write(l)
            bad_rep = cra.verify_parity(source_dir=src, target_dir=dst2, day=day)
            self.assertFalse(bad_rep["ok"])

    def test_codex_d_interrupted_manifest_save_retry_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            dst = Path(td) / "dst"
            day = "2026-12-18"
            _make_legacy_archive(src, day=day)
            orig_save = cra._save_manifest
            calls = [0]

            def flaky_save(path, data):
                calls[0] += 1
                if calls[0] == 1:
                    raise OSError("injected disk glitch during manifest write")
                return orig_save(path, data)

            with patch.object(cra, "_save_manifest", side_effect=flaky_save):
                with self.assertRaises(OSError):
                    cra.pilot_compact_day(day=day, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            # Retry with identical args -> MUST NOT duplicate any dataset rows!
            cra.pilot_compact_day(day=day, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            rep = cra.verify_parity(source_dir=src, target_dir=dst, day=day)
            self.assertTrue(rep["ok"], rep["errors"])

    def test_codex_e_two_day_pilot_same_output_dir_and_input_mismatch_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            dst = Path(td) / "dst"
            d1, d2 = "2026-12-18", "2026-12-17"
            _make_legacy_archive(src, day=d1)
            # Add a second trading day into the same source archive
            with closing(ra.ResearchArchive(src)) as arch:
                # Insert d2 legacy record directly via sqlite so src remains pure legacy
                sym = "SPXW261217C07200000"
                sid = "ws_d2_1"
                rel = Path("shards/ws_option_quote") / d2 / sym / f"{sid}.jsonl.gz"
                full = src / rel
                full.parent.mkdir(parents=True, exist_ok=True)
                payload = {"contract_symbol": sym, "bid_usd": 9.0, "ask_usd": 9.5, "quoted_at": f"{d2}T15:00:01+00:00", "quote_mode": "live", "confirmed": True}
                env = {
                    "record_uid": "u_d2_1", "record_key": f"ws_option_quote:{sym}:1", "version": 1,
                    "revision_type": "INITIAL", "content_hash": ra._content_hash(payload),
                    "dataset": "ws_option_quote", "session_date_et": d2, "ticker": sym,
                    "event_at_utc": f"{d2}T15:00:01+00:00", "received_at_utc": f"{d2}T15:00:01.1+00:00",
                    "metadata": {}, "payload": payload,
                }
                with gzip.open(full, "wt", encoding="utf-8") as fh:
                    fh.write(ra._canonical_json(env) + "\n")
                arch.conn.execute(
                    "INSERT INTO shards (shard_id, dataset, session_date_et, ticker, rel_path, state, record_count, min_event_at_utc, max_event_at_utc, sha256, byte_size, created_at_utc, finalized_at_utc) VALUES (?,?,?,?,?,'COMPLETE',?,?,?,?,?,?,?)",
                    (sid, "ws_option_quote", d2, sym, str(rel), 1, env["event_at_utc"], env["event_at_utc"], ra._file_sha256(full), full.stat().st_size, env["event_at_utc"], env["event_at_utc"]),
                )
                arch.conn.execute(
                    "INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (env["record_uid"], env["record_key"], 1, "INITIAL", env["content_hash"], "ws_option_quote", d2, sym, env["event_at_utc"], env["received_at_utc"], sid, 0, "{}"),
                )
                arch.conn.commit()

            cra.pilot_compact_day(day=d1, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            cra.pilot_compact_day(day=d2, source_dir=src, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            r1 = cra.verify_parity(source_dir=src, target_dir=dst, day=d1)
            r2 = cra.verify_parity(source_dir=src, target_dir=dst, day=d2)
            self.assertTrue(r1["ok"], r1["errors"])
            self.assertTrue(r2["ok"], r2["errors"])

            # Re-running d1 with mismatched max_shards_per_dataset MUST raise!
            with self.assertRaises(ra.ResearchArchiveError):
                cra.pilot_compact_day(
                    day=d1, source_dir=src, output_dir=dst, storage_format="zstd",
                    max_shards_per_dataset=1, min_free_gib=0.01,
                )

    def test_codex_f_cutoff_coverage_summary_and_compressed_gap_readers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            dst = Path(td) / "dst"
            day = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([
                    {"record_key": f"pulse_index_tick:SPX:{i}", "dataset": "pulse_index_tick",
                     "session_date_et": day, "ticker": "SPX",
                     "event_at_utc": f"{day}T15:00:0{i}+00:00", "received_at_utc": f"{day}T15:00:0{i}+00:00",
                     "payload": {"price": 7250.0 + i}}
                    for i in (1, 2, 3)
                ])
                # Event occurred at 15:00:01, received later at 15:00:02
                arch.append_records([{
                    "record_key": "pulse_index_tick:SPX:late", "dataset": "pulse_index_tick",
                    "session_date_et": day, "ticker": "SPX",
                    "event_at_utc": f"{day}T15:00:01.200000+00:00", "received_at_utc": f"{day}T15:00:02.500000+00:00",
                    "payload": {"price": 7259.0},
                }])
                arch.record_gap(
                    gap_id="g_tail", session_date_et=day, dataset="pulse_index_tick", ticker="SPX",
                    gap_kind="QUEUE_DROP", window_start_utc=f"{day}T20:45:01+00:00",
                    window_end_utc=f"{day}T20:45:02+00:00", lost_count=4,
                    now=datetime(2026, 12, 18, 20, 45, 2, tzinfo=UTC),
                )

            with closing(ResearchIndexReader(root)) as reader:
                cnt, max_ev = reader._count_shards_indexed(
                    dataset="pulse_index_tick", session_date_et=day, ticker="SPX",
                    cutoff_utc=datetime(2026, 12, 18, 15, 0, 1, 500000, tzinfo=UTC),
                )
                self.assertEqual(cnt, 1)
                self.assertEqual(max_ev, f"{day}T15:00:01+00:00")

            # Compact gaps into archive_gap_chunks (0 rows in archive_gaps) and verify summary readers
            cra.pilot_compact_day(day=day, source_dir=root, output_dir=dst, storage_format="zstd", min_free_gib=0.01)
            with closing(ResearchIndexReader(dst)) as reader:
                gaps = reader.query_archive_gaps(
                    session_date_et=day, cutoff_utc=datetime(2026, 12, 18, 20, 50, 0, tzinfo=UTC)
                )
                self.assertEqual(len(gaps), 1)
                self.assertEqual(gaps[0]["dataset"], "pulse_index_tick")
            diag = tail_observer.diagnose_legacy_archive(day, research_dir=dst, desk_db=Path(td) / "none.sqlite3")
            self.assertEqual(diag["archive_gaps"]["pulse_index_tick"]["gap_rows_count"], 1)
            self.assertEqual(diag["archive_gaps"]["pulse_index_tick"]["reported_lost_count"], 4)

    def test_codex_s3_tier2_copy_uses_index_not_full_scan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            _make_legacy_archive(src, day="2026-12-18")
            with closing(sqlite3.connect(str(src / "index.sqlite3"))) as c:
                plan = " ".join(
                    str(r[3])
                    for r in c.execute(
                        "EXPLAIN QUERY PLAN SELECT record_uid FROM records WHERE dataset=? AND session_date_et=? AND ticker=?",
                        ("spx_heatmap_5m", "2026-12-18", "SPX"),
                    ).fetchall()
                )
            self.assertIn("USING INDEX idx_records_filter", plan)
            self.assertNotIn("SCAN records", plan)


class TestPostUpgradeCodexReviewRegressions(unittest.TestCase):
    """Regressions for review/post-upgrade-codex-review-2026-12-21.md (P1 #2, P1 #3, P2 #1-#3, replay)."""

    def test_p1_2_sigterm_graceful_shutdown_drains_queued_record(self) -> None:
        import signal
        import subprocess
        import sys
        import time as pytime

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            script = (
                "import sys, time\n"
                "from pathlib import Path\n"
                "import research_archive as ra\n"
                "arch, tap = ra.create_engine_archive_tap('test_eng', root_dir=Path(sys.argv[1]), flush_interval_seconds=5.0)\n"
                "ok = True\n"
                "with ra.install_graceful_shutdown_handlers() as st:\n"
                "    try:\n"
                "        tap.tap_record(record_key='obs:1', dataset='flow_exit_observation', session_date_et='2026-12-22', "
                "ticker='NVDA', event_at_utc='2026-12-22T15:00:00+00:00', payload={'position_id': 'p1'})\n"
                "        print('ENQUEUED', flush=True)\n"
                "        time.sleep(10)\n"
                "    except ra.GracefulShutdown:\n"
                "        pass\n"
                "    finally:\n"
                "        st.begin_cleanup()\n"
                "        ok = tap.close(timeout=10.0)\n"
                "        arch.close()\n"
                "raise SystemExit(0 if ok else 3)\n"
            )
            proc = subprocess.Popen(
                [sys.executable, "-B", "-c", script, str(root)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                cwd=str(Path(__file__).resolve().parents[1]),
            )
            try:
                line = proc.stdout.readline().strip() if proc.stdout else ""
                err_txt = ""
                if line != "ENQUEUED":
                    proc.wait(timeout=5)
                    err_txt = proc.stderr.read() if proc.stderr else ""
                self.assertEqual(line, "ENQUEUED", msg=err_txt)
                pytime.sleep(0.1)
                proc.send_signal(signal.SIGTERM)
                rc = proc.wait(timeout=10)
                self.assertEqual(rc, 0, msg=proc.stderr.read() if proc.stderr else "")
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()
            self.assertEqual(list((root / "locks").glob("tap_active_*.json")), [])
            with closing(ra.ResearchArchive(root, read_only=True)) as arch:
                recs = arch.read_latest_records(dataset="flow_exit_observation", session_date_et="2026-12-22")
                self.assertEqual(len(recs), 1)
                self.assertEqual(recs[0]["payload"]["position_id"], "p1")

    def test_p1_2_tap_close_timeout_and_dead_marker_recovery(self) -> None:
        import fcntl
        import os

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            arch = ra.ResearchArchive(root)
            tap = ra.AsyncArchiveTap(arch, flush_interval_seconds=0.05)
            # Hold the per-day session_ver lock externally so the worker cannot complete append_records.
            lock_path = arch.locks_dir / "session_ver_2026-12-22.lock"
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            with lock_path.open("a+") as lf:
                fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
                tap.tap_record(
                    record_key="obs:lock",
                    dataset="flow_exit_observation",
                    session_date_et="2026-12-22",
                    ticker="NVDA",
                    event_at_utc="2026-12-22T15:00:00+00:00",
                    payload={"p": 1},
                )
                import time as pytime
                pytime.sleep(0.12)
                ok = tap.close(timeout=0.25)
                self.assertFalse(ok)
                self.assertTrue(tap.close_timed_out)
                with self.assertRaises(ra.ResearchArchiveError):
                    tap.close(timeout=0.05, raise_on_timeout=True)
                markers = list((root / "locks").glob("tap_active_*.json"))
                self.assertEqual(len(markers), 1)
                meta = json.loads(markers[0].read_text(encoding="utf-8"))
                self.assertEqual(meta["status"], "CLOSE_TIMEOUT")
            # Wait briefly for worker to release cleanly, then verify dead-marker recovery writes UNCLEAN_SHUTDOWN gap
            tap._worker.join(timeout=5.0)
            rec = arch.recover_orphans()
            self.assertGreaterEqual(rec["incomplete_taps"]["recovered_markers"], 1)
            self.assertGreaterEqual(rec["incomplete_taps"]["gaps_recorded"], 1)
            gap_row = arch.conn.execute(
                "SELECT gap_kind, dataset, session_date_et FROM archive_gaps WHERE gap_kind='UNCLEAN_SHUTDOWN'"
            ).fetchone()
            self.assertIsNotNone(gap_row)
            arch.close()

            # Simulate hard-killed dead PID marker
            arch2 = ra.ResearchArchive(root)
            dead_mp = root / "locks" / "tap_active_999999_deadbeef.json"
            dead_mp.write_text(
                json.dumps({
                    "pid": 999999,
                    "status": "ACTIVE",
                    "started_at_utc": "2026-12-22T14:30:00+00:00",
                    "last_activity_utc": "2026-12-22T15:05:00+00:00",
                    "sessions": {"2026-12-22": ["flow_exit_observation"]},
                }),
                encoding="utf-8",
            )
            res2 = arch2.recover_incomplete_taps()
            self.assertEqual(res2["recovered_markers"], 1)
            self.assertFalse(dead_mp.exists())
            arch2.close()
            _ = os.getpid()

    def test_p1_3_missing_complete_chunk_fails_closed_and_withdrawn_hides_prior(self) -> None:
        day = "2026-12-22"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([{
                    "record_key": "k:1", "dataset": "flow_exit_observation", "session_date_et": day,
                    "ticker": "NVDA", "event_at_utc": f"{day}T15:00:00+00:00",
                    "received_at_utc": f"{day}T15:00:00+00:00", "payload": {"v": 1},
                }])
                arch.append_records([{
                    "record_key": "k:1", "dataset": "flow_exit_observation", "session_date_et": day,
                    "ticker": "NVDA", "event_at_utc": f"{day}T15:00:01+00:00",
                    "received_at_utc": f"{day}T15:00:01+00:00", "payload": {"v": 2},
                }])
                v2_rel = arch.conn.execute(
                    "SELECT rel_path FROM shards WHERE dataset='flow_exit_observation' ORDER BY rowid DESC LIMIT 1"
                ).fetchone()[0]
                (root / str(v2_rel)).unlink()

                # read_latest_records must fail closed (NOT silently return v1)
                with self.assertRaises(ra.ResearchArchiveError):
                    arch.read_latest_records(dataset="flow_exit_observation", session_date_et=day, latest_only=True)

                # Subsequent write must also fail closed even though v2 was already in synced_shards
                with self.assertRaises(ra.ResearchArchiveError):
                    arch.append_records([{
                        "record_key": "k:1", "dataset": "flow_exit_observation", "session_date_et": day,
                        "ticker": "NVDA", "event_at_utc": f"{day}T15:00:02+00:00",
                        "received_at_utc": f"{day}T15:00:02+00:00", "payload": {"v": 3},
                    }])

            # WITHDRAWN ordering in ResearchIndexReader: v4 WITHDRAWN hides v3 when visible <= cutoff
            wroot = Path(td) / "withdrawn"
            with closing(ra.ResearchArchive(wroot)) as arch:
                arch.append_records([{
                    "record_key": "f:1", "dataset": "flow_ws_revision", "session_date_et": day,
                    "ticker": "SPX", "event_at_utc": f"{day}T15:00:00+00:00",
                    "received_at_utc": f"{day}T15:00:00+00:00",
                    "payload": {"price": 1.0, "available_at": f"{day}T15:00:00+00:00"},
                }])
                arch.append_records([{
                    "record_key": "f:1", "dataset": "flow_ws_revision", "session_date_et": day,
                    "ticker": "SPX", "event_at_utc": f"{day}T15:00:05+00:00",
                    "received_at_utc": f"{day}T15:00:05+00:00",
                    "payload": {"price": 1.0, "revision_status": "WITHDRAWN", "available_at": f"{day}T15:00:05+00:00"},
                }])
            with closing(ResearchIndexReader(wroot)) as reader:
                # Cutoff BEFORE withdrawal -> v3 visible
                r_before = reader.query_records(
                    dataset="flow_ws_revision", session_date_et=day,
                    cutoff_utc=datetime(2026, 12, 22, 15, 0, 2, tzinfo=UTC), latest_only=True,
                )
                self.assertEqual(len(r_before), 1)
                # Cutoff AFTER withdrawal -> latest_only hides v3!
                r_after = reader.query_records(
                    dataset="flow_ws_revision", session_date_et=day,
                    cutoff_utc=datetime(2026, 12, 22, 15, 0, 10, tzinfo=UTC), latest_only=True,
                )
                self.assertEqual(r_after, [])
                # Explicit full revision stream retains both revisions
                r_all = reader.query_records(
                    dataset="flow_ws_revision", session_date_et=day,
                    cutoff_utc=datetime(2026, 12, 22, 15, 0, 10, tzinfo=UTC),
                    latest_only=False, include_withdrawn=True,
                )
                self.assertEqual(len(r_all), 2)

    def test_p2_stream_health_unknown_heartbeat_gaps_gap_summary_discrete_and_replay(self) -> None:
        from collections import Counter
        import ignition_replay

        day = "2026-12-22"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                # Mid-window and tail heartbeat gaps
                arch.record_stream_health(
                    recorded_at_utc=f"{day}T15:00:00+00:00", session_date_et=day,
                    stream_kind="market_and_flow", status="market=CONNECTED|flow=CONNECTED", active_ticker="SPX",
                )
                arch.record_stream_health(
                    recorded_at_utc=f"{day}T15:03:00+00:00", session_date_et=day,
                    stream_kind="market_and_flow", status="market=CONNECTED|flow=CONNECTED", active_ticker="SPX",
                )
            with closing(ResearchIndexReader(root)) as reader:
                anoms = reader.query_stream_anomalies_window(
                    session_date_et=day,
                    start_utc=datetime(2026, 12, 22, 15, 0, 0, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 22, 15, 6, 0, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 22, 16, 0, 0, tzinfo=UTC),
                    max_heartbeat_gap_seconds=60.0,
                )
                stale = [a for a in anoms if a["status"] == "HEARTBEAT_STALE"]
                self.assertGreaterEqual(len(stale), 2)

            # Drop stream_health table -> must return STREAM_HEALTH_UNKNOWN, never []
            with closing(sqlite3.connect(str(root / "index.sqlite3"))) as c:
                c.execute("DROP TABLE stream_health")
                c.commit()
            with closing(ResearchIndexReader(root)) as reader:
                anoms_err = reader.query_stream_anomalies_window(
                    session_date_et=day,
                    start_utc=datetime(2026, 12, 22, 15, 0, 0, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 22, 15, 5, 0, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 22, 16, 0, 0, tzinfo=UTC),
                )
                self.assertTrue(any(a["status"] == "STREAM_HEALTH_UNKNOWN" for a in anoms_err))
                self.assertTrue(reader.shard_errors)

            # P2 #3: discrete drop intervals do NOT bridge :05 and :45 into :25
            droot = Path(td) / "drops"
            with closing(ra.ResearchArchive(droot)) as arch:
                # Record the synthetic gap before the fixture's as-of cutoff on every test date.
                arch.record_gap = partial(arch.record_gap, now=datetime(2026, 12, 22, 15, 1, tzinfo=UTC))
                tap = ra.AsyncArchiveTap(arch, flush_interval_seconds=5.0)
                tap._note_loss("ws_option_quote", {"dataset": "ws_option_quote", "session_date_et": day, "ticker": "SPXW1", "event_at_utc": f"{day}T15:00:05+00:00"}, "QUEUE_DROP")
                tap._note_loss("ws_option_quote", {"dataset": "ws_option_quote", "session_date_et": day, "ticker": "SPXW1", "event_at_utc": f"{day}T15:00:06+00:00"}, "QUEUE_DROP")
                tap._note_loss("ws_option_quote", {"dataset": "ws_option_quote", "session_date_et": day, "ticker": "SPXW1", "event_at_utc": f"{day}T15:00:45+00:00"}, "QUEUE_DROP")
                tap.close(timeout=5.0)
            with closing(ResearchIndexReader(droot)) as reader:
                self.assertTrue(reader.has_archive_gap_in_window(
                    dataset="ws_option_quote", session_date_et=day,
                    start_utc=datetime(2026, 12, 22, 15, 0, 4, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 22, 15, 0, 7, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 22, 16, 0, 0, tzinfo=UTC),
                ))
                self.assertFalse(reader.has_archive_gap_in_window(
                    dataset="ws_option_quote", session_date_et=day,
                    start_utc=datetime(2026, 12, 22, 15, 0, 20, tzinfo=UTC),
                    end_utc=datetime(2026, 12, 22, 15, 0, 30, tzinfo=UTC),
                    cutoff_utc=datetime(2026, 12, 22, 16, 0, 0, tzinfo=UTC),
                ))

            # P2 #2: query_archive_gaps reports confirmed totals separately and surfaces missing chunk errors
            groot = Path(td) / "gaps"
            with closing(ra.ResearchArchive(groot)) as arch:
                arch.conn.execute(
                    """INSERT INTO archive_gap_chunks (
                        chunk_id, session_date_et, dataset, rel_path, storage_format, record_count,
                        min_window_start_utc, max_window_end_utc, min_created_at_utc, max_created_at_utc,
                        sha256, byte_size, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    ("gc_missing", day, "ws_option_quote", "gap_chunks/missing.jsonl.zst", "jsonl.zst", 123,
                     f"{day}T15:00:00+00:00", f"{day}T15:01:00+00:00",
                     f"{day}T15:00:00+00:00", f"{day}T15:01:00+00:00", "deadbeef", 0, f"{day}T15:01:00+00:00"),
                )
                arch.conn.commit()
            with closing(ResearchIndexReader(groot)) as reader:
                gaps = reader.query_archive_gaps(session_date_et=day, cutoff_utc=datetime(2026, 12, 22, 16, 0, 0, tzinfo=UTC))
                self.assertEqual(gaps, [])
                summ = reader.last_archive_gaps_summary
                self.assertEqual(summ["confirmed_total_gaps"], 123)
                self.assertEqual(summ["sample_count"], 0)
                self.assertEqual(summ["chunk_read_errors"], 1)
                self.assertTrue(reader.shard_errors)

            # ignition_replay: corrupt index.sqlite3 must increment unreadable and NOT fall back to legacy shards
            iroot = Path(td) / "state_ign"
            res_dir = iroot / "research"
            legacy_dir = res_dir / "shards" / "pulse_index_tick" / day / "SPX"
            legacy_dir.mkdir(parents=True, exist_ok=True)
            with gzip.open(legacy_dir / "legacy.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps({
                    "session_date_et": day, "ticker": "SPX", "dataset": "pulse_index_tick",
                    "event_at_utc": f"{day}T15:00:00+00:00", "received_at_utc": f"{day}T15:00:00+00:00",
                    "payload": {"price": 7000.0},
                }) + "\n")
            (res_dir / "index.sqlite3").write_bytes(b"not a sqlite database")
            cnts: Counter[str] = Counter()
            rows = list(ignition_replay.archive_rows(iroot, day, cnts))
            self.assertEqual(rows, [])
            self.assertEqual(cnts["unreadable"], 1)


class TestStorageGuardAndPruning(unittest.TestCase):
    """TD-016 / ADR-038 regression tests for quote coalescing, DISK_GUARD, storage report, and safe pruning."""

    def test_option_quote_archive_filter_coalesces_non_held_and_bypasses_held(self) -> None:
        flt = ra.OptionQuoteArchiveFilter(heartbeat_seconds=1.0)
        t0 = datetime(2026, 12, 24, 16, 16, 24, 651000, tzinfo=UTC)
        # First quote passes
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.70, ask=1.75, state_sig=("live", True), event_dt=t0))
        # Sub-second identical bid/ask/state size-only jitter is coalesced
        self.assertFalse(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.70, ask=1.75, state_sig=("live", True), event_dt=t0 + timedelta(milliseconds=200)))
        # Price change passes immediately
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("live", True), event_dt=t0 + timedelta(milliseconds=250)))
        # State change passes immediately
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("snapshot", True), event_dt=t0 + timedelta(milliseconds=300)))
        # Out-of-order timestamp passes immediately
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("snapshot", True), event_dt=t0 + timedelta(milliseconds=100)))
        # Missing timestamp passes immediately
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("snapshot", True), event_dt=None))
        # Heartbeat after >= 1.0s passes
        t1 = t0 + timedelta(seconds=2)
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("snapshot", True), event_dt=t1))
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="QQQ_OPT", bid=1.71, ask=1.75, state_sig=("snapshot", True), event_dt=t1 + timedelta(seconds=1)))
        # Held/pinned/exit-observed contract ALWAYS bypasses coalescing
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="SPXW_HELD", bid=2.0, ask=2.1, state_sig=("live", True), event_dt=t0, bypass=True))
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="SPXW_HELD", bid=2.0, ask=2.1, state_sig=("live", True), event_dt=t0, bypass=True))
        self.assertEqual(flt.stats()["coalesced"], 1)

    def test_async_tap_disk_guard_preserves_tier2_and_held_quotes(self) -> None:
        from types import SimpleNamespace
        day = "2026-12-24"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            free_box = [15.0 * (1024 ** 3)]  # Below 20 GiB threshold
            arch = ra.ResearchArchive(root)
            tap = ra.AsyncArchiveTap(
                arch,
                max_queue_size=128,
                flush_batch_size=32,
                flush_interval_seconds=0.1,
                min_free_gib=20.0,
                disk_check_interval_seconds=0.0,
                disk_usage_fn=lambda _p: SimpleNamespace(total=460 * 1024 ** 3, used=445 * 1024 ** 3, free=free_box[0]),
            )
            try:
                tap.set_position_contracts({"SPXW_HELD"})
                # Non-held bulk quote must be dropped with DISK_GUARD
                self.assertFalse(tap.tap_record(
                    record_key="ws:nonheld:1", dataset="ws_option_quote", session_date_et=day,
                    ticker="QQQ_OTHER", event_at_utc=f"{day}T15:00:00+00:00", payload={"bid": 1.0},
                ))
                # Held quote MUST still be accepted
                self.assertTrue(tap.tap_record(
                    record_key="ws:held:1", dataset="ws_option_quote", session_date_et=day,
                    ticker="SPXW_HELD", event_at_utc=f"{day}T15:00:00+00:00", payload={"bid": 2.0},
                ))
                # Tier-2 decision evidence MUST still be accepted
                self.assertTrue(tap.tap_record(
                    record_key="flow_hm:1", dataset="flow_heatmap_5m", session_date_et=day,
                    ticker="SPX", event_at_utc=f"{day}T15:00:00+00:00", payload={"ok": True},
                ))
                self.assertTrue(tap.disk_guard_active)
                self.assertEqual(tap.disk_guard_dropped_count, 1)
                # Recover above hysteresis (20 + 5 = 25 GiB)
                free_box[0] = 26.0 * (1024 ** 3)
                self.assertTrue(tap.tap_record(
                    record_key="ws:nonheld:2", dataset="ws_option_quote", session_date_et=day,
                    ticker="QQQ_OTHER", event_at_utc=f"{day}T15:01:00+00:00", payload={"bid": 1.1},
                ))
                self.assertFalse(tap.disk_guard_active)
                self.assertTrue(tap.flush(timeout=5.0))
            finally:
                tap.close(timeout=5.0)
                arch.close()

            with closing(ra.ResearchArchive(root, read_only=True)) as ro:
                gap_row = ro.conn.execute(
                    "SELECT COUNT(*) FROM archive_gaps WHERE gap_kind='DISK_GUARD' AND session_date_et=?", (day,)
                ).fetchone()
                self.assertEqual(gap_row[0], 1)
                ws_rows = ro.read_latest_records(dataset="ws_option_quote", session_date_et=day, latest_only=True)
                self.assertEqual({r["record_key"] for r in ws_rows}, {"ws:held:1", "ws:nonheld:2"})
                t2_rows = ro.read_latest_records(dataset="flow_heatmap_5m", session_date_et=day, latest_only=True)
                self.assertEqual(len(t2_rows), 1)

    def test_storage_report_and_prune_closed_session_versions_rebuilds_cleanly(self) -> None:
        import os
        day_ok = "2026-12-22"
        day_corrupt = "2026-12-23"
        day_active = "2026-12-24"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "state" / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                # Write 2 revisions for day_ok, 1 for day_corrupt, 1 for day_active
                for d, sym in [(day_ok, "SPXW_OK"), (day_corrupt, "SPXW_BAD"), (day_active, "SPXW_ACT")]:
                    arch.append_records([
                        {"record_key": f"ws:{sym}:1", "dataset": "ws_option_quote", "session_date_et": d,
                         "ticker": sym, "event_at_utc": f"{d}T15:00:00+00:00", "payload": {"bid": 1.0, "size": 10}},
                        {"record_key": f"ws:{sym}:1", "dataset": "ws_option_quote", "session_date_et": d,
                         "ticker": sym, "event_at_utc": f"{d}T15:00:00+00:00", "payload": {"bid": 1.0, "size": 5}},
                    ])
                # Storage report sanity
                rep = arch.storage_report(warn_free_gib=1e9, critical_free_gib=0.0)
                self.assertEqual(rep["status"], "WARN")
                self.assertIn("session_versions", rep["research_totals_gib"])
                self.assertIn(day_ok, rep["session_versions_by_day_mib"])

                # Corrupt one shard file on day_corrupt -> must be blocked
                bad_rel = arch.conn.execute(
                    "SELECT rel_path FROM shards WHERE session_date_et=? LIMIT 1", (day_corrupt,)
                ).fetchone()[0]
                (root / bad_rel).write_bytes(b"corrupted")

                # Plant alive tap marker for day_active -> must be blocked
                marker = root / "locks" / "tap_active_self.json"
                marker.parent.mkdir(parents=True, exist_ok=True)
                marker.write_text(json.dumps({
                    "pid": os.getpid(),
                    "status": "ACTIVE",
                    "sessions": {day_active: ["ws_option_quote"]},
                }), encoding="utf-8")

                # Dry-run MUST NOT delete anything
                dry = arch.prune_closed_session_versions(before_date_et="2026-12-25", dry_run=True, verify_shards=True)
                self.assertTrue((root / "session_versions" / f"{day_ok}.sqlite3").is_file())
                self.assertEqual([x["day"] for x in dry["pruned"]], [day_ok])
                blocked_map = {x["day"]: x["reason"] for x in dry["blocked"]}
                self.assertEqual(blocked_map[day_corrupt], "shard_sha256_mismatch")
                self.assertEqual(blocked_map[day_active], "active_tap_marker")

                # Apply deletes ONLY day_ok
                applied = arch.prune_closed_session_versions(before_date_et="2026-12-25", dry_run=False, verify_shards=True)
                self.assertFalse((root / "session_versions" / f"{day_ok}.sqlite3").exists())
                self.assertTrue((root / "session_versions" / f"{day_corrupt}.sqlite3").is_file())
                self.assertTrue((root / "session_versions" / f"{day_active}.sqlite3").is_file())
                self.assertEqual([x["day"] for x in applied["pruned"]], [day_ok])

                # Append a late revision on day_ok AFTER pruning -> MUST rebuild from shards and assign version=3!
                arch.append_record({
                    "record_key": "ws:SPXW_OK:1", "dataset": "ws_option_quote", "session_date_et": day_ok,
                    "ticker": "SPXW_OK", "event_at_utc": f"{day_ok}T15:00:00+00:00", "payload": {"bid": 1.0, "size": 1},
                })
                all_vers = arch.read_latest_records(dataset="ws_option_quote", session_date_et=day_ok, latest_only=False)
                self.assertEqual([r["version"] for r in all_vers], [1, 2, 3])

    def test_compact_read_single_shard_rejects_sha256_mismatch(self) -> None:
        day = "2026-12-22"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_record({
                    "record_key": "k1", "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": "SPXW", "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0},
                })
                row = cra._iter_source_shard_rows(arch.conn, "ws_option_quote", day)[0]
                (root / row["rel_path"]).write_bytes(b"tampered")
                with self.assertRaises(ra.ResearchArchiveError) as ctx:
                    cra._read_single_shard(root, row)
                self.assertIn("SHA-256", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
