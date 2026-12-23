from __future__ import annotations

from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import flow_monitor
import gex_buyer_monitor
import market_monitor
import nightwatch_stream
import research_archive as ra
import spx_pulse_desk

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _create_synthetic_local_dbs(ws: Path) -> dict[str, str]:
    state_dir = ws / "state"
    state_dir.mkdir(parents=True, exist_ok=True)

    mm_path = state_dir / "market_monitor.sqlite3"
    conn = sqlite3.connect(str(mm_path))
    conn.executescript(
        """
        CREATE TABLE snapshots (bucket_at TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, payload TEXT NOT NULL);
        CREATE TABLE bars_5m (session_date_et TEXT NOT NULL, end_at TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, source TEXT, PRIMARY KEY(session_date_et, end_at));
        CREATE TABLE observations (bucket_at TEXT PRIMARY KEY, status TEXT NOT NULL, payload TEXT NOT NULL);
        """
    )

    def _populate_day(day_str: str, n_snaps: int, n_bars: int, obs_skip: int = 0, add_cand: bool = False) -> None:
        base_et = datetime.fromisoformat(f"{day_str}T09:30:00-05:00")
        for i in range(n_snaps):
            b_et = base_et + timedelta(minutes=5 * i)
            b_utc = b_et.astimezone(UTC).isoformat()
            snap_payload = {
                "data": {
                    "spot_usd": 7400.0 + i * 0.25,
                    "generated_at": (b_et + timedelta(minutes=5)).astimezone(UTC).isoformat(),
                    "snapshot_bucket_at": b_utc,
                    "heatmap": [{"strike_usd": 7375 + k * 25, "net_gex": 100.0} for k in range(5)],
                }
            }
            conn.execute(
                "INSERT INTO snapshots VALUES (?, ?, ?)",
                (b_utc, day_str, json.dumps(snap_payload)),
            )
            if i >= 6 + obs_skip:
                st = "RESEARCH_CANDIDATE" if (add_cand and i == 16) else "NO_TRADE"
                obs_payload = {"status": st, "bucket_at": b_utc, "spot_usd": 7400.0 + i * 0.25}
                conn.execute("INSERT INTO observations VALUES (?, ?, ?)", (b_utc, st, json.dumps(obs_payload)))
        for i in range(n_bars):
            end_utc = (base_et + timedelta(minutes=5 * (i + 1))).astimezone(UTC).isoformat()
            conn.execute(
                "INSERT INTO bars_5m VALUES (?, ?, ?, ?, ?, ?, ?)",
                (day_str, end_utc, 7400.0, 7405.0, 7398.0, 7402.0, "test"),
            )

    # Full regular days + partial obs on Dec 1 + half-day Nov 27 + partial Nov 30
    _populate_day("2026-12-01", 42, 42, obs_skip=11, add_cand=False)
    _populate_day("2026-12-04", 42, 42, obs_skip=0, add_cand=True)
    _populate_day("2026-12-09", 42, 42, obs_skip=0, add_cand=False)
    _populate_day("2026-11-30", 15, 0, obs_skip=0, add_cand=False)
    _populate_day("2026-11-27", 36, 36, obs_skip=0, add_cand=False)
    conn.commit()
    conn.close()

    gex_path = state_dir / "gex_buyer_snapshots.sqlite3"
    gconn = sqlite3.connect(str(gex_path))
    gconn.execute("CREATE TABLE snapshots (ticker TEXT NOT NULL, bucket_at TEXT NOT NULL, session_date_et TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(ticker, bucket_at))")
    b_utc = datetime.fromisoformat("2026-12-04T14:30:00+00:00").isoformat()
    gconn.execute("INSERT INTO snapshots VALUES (?, ?, ?, ?)", ("QQQ", b_utc, "2026-12-04", json.dumps({"data": {"spot_usd": 620.0}})))
    gconn.commit()
    gconn.close()

    return {
        "mm": _sha(mm_path),
        "gex": _sha(gex_path),
    }


class ResearchArchiveTests(unittest.TestCase):
    def test_idempotency_and_revision_append(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            arch = ra.ResearchArchive(Path(td) / "research")
            try:
                base_item = {
                    "record_key": "spx_heatmap_5m:2026-12-04T15:00:00+00:00",
                    "dataset": "spx_heatmap_5m",
                    "session_date_et": "2026-12-04",
                    "ticker": "SPX",
                    "event_at_utc": "2026-12-04T15:00:00+00:00",
                    "payload": {"spot_usd": 7410.0, "cells": [1, 2]},
                }
                r1 = arch.append_record(base_item)
                self.assertEqual(r1["written_initial"], 1)
                self.assertEqual(r1["shards_created"], 1)

                # Identical hash is skipped without adding shards or versions
                r2 = arch.append_record(dict(base_item))
                self.assertEqual(r2["duplicates_skipped"], 1)
                self.assertEqual(r2["written_initial"], 0)
                self.assertEqual(r2["written_revision"], 0)
                self.assertEqual(r2["shards_created"], 0)

                # Modified payload creates version=2 REVISION without mutating version=1 shard
                rev_item = dict(base_item)
                rev_item["payload"] = {"spot_usd": 7411.5, "cells": [1, 2, 3]}
                r3 = arch.append_record(rev_item)
                self.assertEqual(r3["written_revision"], 1)
                self.assertEqual(r3["shards_created"], 1)

                all_vers = arch.read_latest_records(dataset="spx_heatmap_5m", latest_only=False)
                self.assertEqual([v["version"] for v in all_vers], [1, 2])
                self.assertEqual([v["revision_type"] for v in all_vers], ["INITIAL", "REVISION"])

                latest = arch.read_latest_records(dataset="spx_heatmap_5m", latest_only=True)
                self.assertEqual(len(latest), 1)
                self.assertEqual(latest[0]["version"], 2)
                self.assertEqual(latest[0]["payload"]["spot_usd"], 7411.5)
            finally:
                arch.close()

    def test_recover_orphans_quarantines_tmp_and_cleans_aborted_writing_shards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            arch = ra.ResearchArchive(root)
            try:
                orphan_tmp = arch.shards_dir / "spx_heatmap_5m/2026-12-04/SPX/broken.jsonl.gz.tmp"
                orphan_tmp.parent.mkdir(parents=True, exist_ok=True)
                orphan_tmp.write_bytes(b"corrupted-partial-gzip")

                with arch.conn:
                    arch.conn.execute(
                        """
                        INSERT INTO shards (shard_id, dataset, session_date_et, ticker, rel_path, state, created_at_utc)
                        VALUES ('aborted-1', 'spx_heatmap_5m', '2026-12-04', 'SPX', 'shards/missing.jsonl.gz', 'WRITING', '2026-12-04T15:00:00+00:00')
                        """
                    )

                rec = arch.recover_orphans()
                self.assertEqual(len(rec["quarantined_tmp"]), 1)
                self.assertFalse(orphan_tmp.exists())
                self.assertTrue(any(arch.quarantine_dir.iterdir()))
                self.assertEqual(rec["aborted_shards"], ["aborted-1"])
                row = arch.conn.execute("SELECT state FROM shards WHERE shard_id='aborted-1'").fetchone()
                self.assertEqual(row["state"], "ABORTED")
            finally:
                arch.close()

    def test_async_archive_tap_non_blocking_on_queue_full_and_disk_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            arch = ra.ResearchArchive(Path(td) / "research")
            tap = ra.AsyncArchiveTap(arch, max_queue_size=16, poll_interval_seconds=0.05)
            try:
                with patch.object(arch, "append_records", side_effect=OSError("disk full")):
                    for i in range(40):
                        tap.tap_record(
                            record_key=f"k:{i}",
                            dataset="ds",
                            session_date_et="2026-12-04",
                            ticker="SPX",
                            event_at_utc="2026-12-04T15:00:00+00:00",
                            payload={"i": i},
                        )
                    tap.flush(timeout=2.0)
                    self.assertGreaterEqual(tap.error_count + tap.dropped_full_count, 1)
                    self.assertIsNotNone(tap.last_error)

                # Valid flush succeeds afterward
                ok = tap.tap_record(
                    record_key="k:ok",
                    dataset="ds",
                    session_date_et="2026-12-04",
                    ticker="SPX",
                    event_at_utc="2026-12-04T15:00:00+00:00",
                    payload={"ok": True},
                )
                self.assertTrue(ok)
                self.assertTrue(tap.flush(timeout=2.0))
                recs = arch.read_latest_records(dataset="ds")
                self.assertEqual(len(recs), 1)
                self.assertEqual(recs[0]["payload"], {"ok": True})
            finally:
                for close_target in (locals().get("mm_store"), locals().get("gex_store"), locals().get("fbook"), getattr(locals().get("svc"), "store", None)):
                    if close_target is not None:
                        try:
                            close_target.close()
                        except Exception:
                            pass
                tap.close(timeout=2.0)
                arch.close()

    def test_inventory_and_idempotent_import_keep_source_dbs_unmodified(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            before_hashes = _create_synthetic_local_dbs(ws)
            dates = ["2026-11-27", "2026-11-30", "2026-12-01", "2026-12-04", "2026-12-09"]

            inv = ra.inventory_local_state(ws, dates=dates)
            self.assertEqual(inv["promotion_gates"]["forward_shadow_check"], "PENDING_5_TRADING_DAYS_FORWARD_CHECK")
            self.assertTrue(inv["summary"]["bars_5m_non_invertible_to_1m"])
            self.assertEqual(inv["days"]["2026-12-04"]["status"], "COMPLETE_SNAPSHOTS_AND_5M_CACHE")
            self.assertEqual(inv["days"]["2026-12-04"]["spx_observations"]["counts"]["RESEARCH_CANDIDATE"], 1)
            self.assertEqual(inv["days"]["2026-12-01"]["spx_observations"]["observed"], 25)
            self.assertIn("PARTIAL_OBSERVATIONS", inv["days"]["2026-12-01"]["flags"])
            self.assertEqual(inv["days"]["2026-11-30"]["status"], "PARTIAL")
            self.assertIn("EARLY_CLOSE_HALF_DAY", inv["days"]["2026-11-27"]["flags"])

            arch = ra.ResearchArchive(ws / "state/research")
            try:
                imp1 = ra.import_local_state_to_archive(ws, arch, dates=dates)
                self.assertGreater(imp1["write_stats"]["written_initial"], 100)
                self.assertEqual(imp1["write_stats"]["duplicates_skipped"], 0)

                imp2 = ra.import_local_state_to_archive(ws, arch, dates=dates)
                self.assertEqual(imp2["write_stats"]["written_initial"], 0)
                self.assertEqual(imp2["write_stats"]["written_revision"], 0)
                self.assertGreater(imp2["write_stats"]["duplicates_skipped"], 100)
            finally:
                arch.close()

            after_hashes = {
                "mm": _sha(ws / "state/market_monitor.sqlite3"),
                "gex": _sha(ws / "state/gex_buyer_snapshots.sqlite3"),
            }
            self.assertEqual(before_hashes, after_hashes)

    def test_engine_passive_archive_tap_hooks_non_intrusive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "research")
            tap = ra.AsyncArchiveTap(arch, poll_interval_seconds=0.02)
            try:
                now = datetime(2026, 12, 4, 10, 5, tzinfo=ET)
                t_prev = now - timedelta(minutes=30)
                snap_prev_gen = (t_prev - timedelta(minutes=5)).astimezone(UTC).isoformat()
                snap_now_gen = (now - timedelta(minutes=5)).astimezone(UTC).isoformat()
                spx_cells = [
                    {
                        "expiration": "2026-12-04",
                        "strike_usd": 7375.0 + 25.0 * k,
                        "net_dealer_gex_usd": 100.0 * (k + 1),
                    }
                    for k in range(5)
                ]

                # 1. market_monitor.run_once hook
                mm_store = market_monitor.Store(ws / "mm.sqlite3")
                mm_store.save_snapshot(
                    {
                        "data": {
                            "ticker": "SPX",
                            "session_date_et": "2026-12-04",
                            "spot_usd": 7400.0,
                            "generated_at": snap_prev_gen,
                            "cells": spx_cells,
                        }
                    },
                    t_prev,
                )

                class _FakeMMClient:
                    def heatmap_snapshot(self, ticker: str) -> dict:
                        return {
                            "data": {
                                "ticker": "SPX",
                                "session_date_et": "2026-12-04",
                                "spot_usd": 7405.0,
                                "generated_at": snap_now_gen,
                                "cells": spx_cells,
                            }
                        }

                bars_sample = [
                    {
                        "end_at": (now - timedelta(minutes=5 * k)).astimezone(ET).isoformat(),
                        "open": 7400.0,
                        "high": 7406.0,
                        "low": 7398.0,
                        "close": 7404.0,
                    }
                    for k in range(5, -1, -1)
                ]
                with patch.object(market_monitor, "fetch_spx_5m_bars", return_value=bars_sample):
                    mm_res = market_monitor.run_once(
                        _FakeMMClient(),
                        mm_store,
                        now,
                        allow_candidate_quotes=False,
                        archive_tap=tap,
                    )
                self.assertIn("status", mm_res)

                # 2. gex_buyer_monitor.run_scan_cycle hook
                gex_store = gex_buyer_monitor.SnapshotStore(ws / "gex.sqlite3")

                class _FakeGexClient:
                    def heatmap_snapshot_for(self, ticker: str) -> dict:
                        return {
                            "data": {
                                "ticker": ticker,
                                "session_date_et": "2026-12-04",
                                "spot_usd": 620.0,
                                "generated_at": snap_now_gen,
                                "expirations": ["2026-12-04"],
                                "cells": [
                                    {
                                        "expiration": "2026-12-04",
                                        "strike_usd": 618.0 + k,
                                        "net_dealer_gex_usd": 50.0,
                                    }
                                    for k in range(5)
                                ],
                            }
                        }

                gex_res = gex_buyer_monitor.run_scan_cycle(
                    _FakeGexClient(),
                    gex_store,
                    None,
                    ("QQQ",),
                    now,
                    allow_new_entries=False,
                    archive_tap=tap,
                )
                self.assertEqual(gex_res["status"], "SCAN_5M")

                # 3. flow_monitor.run_flow_scan_cycle hook
                fbook = flow_monitor.FlowBook(ws / "flow.sqlite3")
                fcfg = flow_monitor.FlowConfig(min_premium_usd=200_000)

                class _FakeFlowClient:
                    def flow_trades(self, params: dict) -> dict:
                        return {"data": {"items": []}}

                flow_res = flow_monitor.run_flow_scan_cycle(
                    _FakeFlowClient(),
                    fbook,
                    flow_monitor.HeatmapCache(ttl_seconds=60),
                    fcfg,
                    now,
                    allow_new_entries=False,
                    decision_log_path=ws / "flow_decisions.jsonl",
                    archive_tap=tap,
                )
                self.assertEqual(flow_res["status"], "FLOW_SCAN")

                # 4. spx_pulse_desk.PulseDeskService hook
                svc = spx_pulse_desk.PulseDeskService(
                    db_path=ws / "pulse.sqlite3",
                    now_fn=lambda: now.astimezone(UTC),
                    archive_tap=tap,
                )
                svc.session_date_et = "2026-12-04"
                svc.ingest_index_price("SPX", 7405.5, now.astimezone(UTC).isoformat(), now_utc=now.astimezone(UTC))
                svc.update_ws_status({"market_ws": "CONNECTED", "flow_ws": "CONNECTED", "active_ticker": "SPX"})

                self.assertTrue(tap.flush(timeout=3.0))
                self.assertEqual(len(arch.read_latest_records(dataset="spx_heatmap_5m")), 1)
                self.assertEqual(len(arch.read_latest_records(dataset="gex_heatmap_5m")), 1)
                self.assertEqual(len(arch.read_latest_records(dataset="pulse_index_tick")), 1)

                audits = arch.conn.execute("SELECT engine FROM decision_audit").fetchall()
                engines = {str(r["engine"]) for r in audits}
                self.assertEqual(engines, {"spx_vertical", "gex_buyer", "flow_monitor"})
                sh_rows = arch.conn.execute("SELECT status FROM stream_health").fetchall()
                self.assertEqual(len(sh_rows), 1)
            finally:
                for close_target in (locals().get("mm_store"), locals().get("gex_store"), locals().get("fbook"), getattr(locals().get("svc"), "store", None)):
                    if close_target is not None:
                        try:
                            close_target.close()
                        except Exception:
                            pass
                tap.close(timeout=2.0)
                arch.close()

    def test_r2_02_recover_orphans_respects_active_lock_and_two_process_writes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "state/research"
            arch = ra.ResearchArchive(root)
            try:
                shard_id = "spx_heatmap_5m_2026-12-04_SPX_active"
                tmp_dir = arch.shards_dir / "spx_heatmap_5m/2026-12-04/SPX"
                tmp_dir.mkdir(parents=True, exist_ok=True)
                tmp_path = tmp_dir / f"{shard_id}.jsonl.gz.tmp"
                with gzip.open(tmp_path, "wt", encoding="utf-8") as gz:
                    gz.write('{"partial": true}\n')

                now_utc = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
                future_lease = (now_utc + timedelta(minutes=5)).isoformat()
                with arch._hold_shard_lock(shard_id):
                    with arch.conn:
                        arch.conn.execute(
                            """
                            INSERT INTO shards (
                                shard_id, dataset, session_date_et, ticker, rel_path,
                                state, record_count, min_event_at_utc, max_event_at_utc,
                                created_at_utc, lease_expires_at_utc
                            ) VALUES (?, 'spx_heatmap_5m', '2026-12-04', 'SPX', ?, 'WRITING', 0, ?, ?, ?, ?)
                            """,
                            (
                                shard_id,
                                f"shards/spx_heatmap_5m/2026-12-04/SPX/{shard_id}.jsonl.gz",
                                now_utc.isoformat(),
                                now_utc.isoformat(),
                                now_utc.isoformat(),
                                future_lease,
                            ),
                        )
                    rec1 = arch.recover_orphans(now=now_utc)
                    self.assertIn(shard_id, rec1["skipped_active_locks"])
                    self.assertTrue(tmp_path.is_file())
                    self.assertEqual(rec1["quarantined_tmp"], [])

                # Once lock released & lease expired, orphan is safely quarantined/aborted
                rec2 = arch.recover_orphans(now=now_utc + timedelta(minutes=10))
                self.assertFalse(tmp_path.is_file())
                self.assertIn(shard_id, rec2["aborted_shards"])

                # Two-process concurrent write + recover_orphans test
                flag_file = Path(td) / "child_locked.flag"
                script = (
                    "import time, pathlib, sys\n"
                    "import research_archive as ra\n"
                    "arch = ra.ResearchArchive(sys.argv[1])\n"
                    "sid = 'concurrent_tmp_shard'\n"
                    "tp = arch.shards_dir / 'spx_heatmap_5m/2026-12-04/SPX' / f'{sid}.jsonl.gz.tmp'\n"
                    "tp.parent.mkdir(parents=True, exist_ok=True)\n"
                    "tp.write_bytes(b'busy')\n"
                    "with arch._hold_shard_lock(sid):\n"
                    "    pathlib.Path(sys.argv[2]).write_text('1')\n"
                    "    arch.append_record({'record_key':'k_child_1','dataset':'spx_heatmap_5m','session_date_et':'2026-12-04','ticker':'SPX','event_at_utc':'2026-12-04T15:05:00Z','payload':{'v':1}})\n"
                    "    time.sleep(0.5)\n"
                    "tp.unlink(missing_ok=True)\n"
                    "arch.close()\n"
                )
                proc = subprocess.Popen(
                    [sys.executable, "-c", script, str(root), str(flag_file)],
                    cwd=str(Path(__file__).resolve().parents[1]),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    import time as _t
                    for _ in range(250):
                        if flag_file.is_file() or proc.poll() is not None:
                            break
                        _t.sleep(0.02)
                    if not flag_file.is_file():
                        out, err = proc.communicate(timeout=5)
                        self.fail(f"child failed early rc={proc.returncode} out={out!r} err={err!r}")
                    rec_mid = arch.recover_orphans(now=now_utc)
                    self.assertIn("concurrent_tmp_shard", rec_mid["skipped_active_locks"])
                    out, err = proc.communicate(timeout=15)
                    self.assertEqual(proc.returncode, 0, msg=f"child stderr: {err}")
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()

                arch.append_record(
                    {
                        "record_key": "k_parent_1",
                        "dataset": "spx_heatmap_5m",
                        "session_date_et": "2026-12-04",
                        "ticker": "SPX",
                        "event_at_utc": "2026-12-04T15:10:00Z",
                        "payload": {"v": 2},
                    }
                )
                self.assertFalse(any("concurrent_tmp_shard" in p.name for p in arch.quarantine_dir.iterdir()))
                bad_shards = arch.conn.execute(
                    "SELECT COUNT(*) AS c FROM shards WHERE state != 'COMPLETE' AND shard_id != ?",
                    (shard_id,),
                ).fetchone()["c"]
                self.assertEqual(bad_shards, 0)
                rows = arch.read_latest_records(dataset="spx_heatmap_5m")
                keys = {r["record_key"] for r in rows}
                self.assertEqual(keys, {"k_child_1", "k_parent_1"})
            finally:
                arch.close()

    def test_saturation_reserves_positions_then_audits(self):
        with tempfile.TemporaryDirectory() as td:
            arch = ra.ResearchArchive(Path(td))
            tap = ra.AsyncArchiveTap(arch, max_queue_size=16, flush_batch_size=1)
            day = "2026-12-22"
            stamp = day + "T15:00:00+00:00"
            stream = nightwatch_stream.NightwatchStreamManager(
                "", day, None, None, None, archive_tap=tap, position_contracts=lambda: {"HELD"})
            stream.refresh_position_contracts()
            started, release = threading.Event(), threading.Event()
            append = arch.append_records

            def block(items):
                started.set()
                release.wait(5)
                return append(items)

            def quote(i, symbol):
                return tap.tap_record(record_key=str(i), dataset="ws_option_quote", session_date_et=day,
                                      ticker=symbol, event_at_utc=stamp, payload={"i": i})
            try:
                with patch.object(arch, "append_records", side_effect=block):
                    self.assertTrue(quote(0, "OTHER"))
                    self.assertTrue(started.wait(2))
                    for i in range(1, 17):
                        self.assertTrue(quote(i, "OTHER"))
                    self.assertFalse(quote(17, "OTHER"))
                    for i in range(18, 34):
                        self.assertTrue(quote(i, "HELD"))
                    self.assertFalse(quote(34, "HELD"))
                    self.assertTrue(tap.tap_decision(audit_id="d", engine="pulse_t3", session_date_et=day,
                                                     ticker="SPX", decided_at_utc=stamp, status="NO_TRADE", payload={}))
                    self.assertTrue(tap.tap_stream_health(recorded_at_utc=stamp, session_date_et=day,
                                                          stream_kind="market", status="OK", active_ticker="SPX"))
                    release.set()
                    self.assertTrue(tap.flush())
                self.assertEqual(tap.dropped_full_count, 2)
                self.assertEqual(tap.written_count, 33)
                self.assertEqual(arch.conn.execute("SELECT count(*) FROM decision_audit").fetchone()[0], 1)
                self.assertEqual(arch.conn.execute("SELECT count(*) FROM stream_health").fetchone()[0], 1)
                self.assertEqual(arch.conn.execute("SELECT sum(lost_count) FROM archive_gaps").fetchone()[0], 2)
            finally:
                release.set()
                tap.close()
                arch.close()

    def test_async_archive_tap_queue_full_records_archive_gaps(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            arch = ra.ResearchArchive(Path(td) / "state/research")
            tap = ra.AsyncArchiveTap(arch, max_queue_size=16, poll_interval_seconds=0.05)
            try:
                import time as _t
                orig_append = arch.append_records

                def _slow_append(items, *, now=None):
                    _t.sleep(0.05)
                    return orig_append(items, now=now)

                with patch.object(arch, "append_records", side_effect=_slow_append):
                    for i in range(60):
                        tap.tap_record(
                            record_key=f"qd:{i}",
                            dataset="spx_heatmap_5m",
                            session_date_et="2026-12-04",
                            ticker="SPX",
                            event_at_utc="2026-12-04T15:00:00+00:00",
                            payload={"i": i},
                        )
                    self.assertGreater(tap.dropped_full_count, 0)
                    tap.flush(timeout=5.0)
                gap_rows = arch.conn.execute("SELECT * FROM archive_gaps WHERE gap_kind = 'QUEUE_DROP'").fetchall()
                self.assertGreaterEqual(len(gap_rows), 1)
                self.assertEqual(gap_rows[0]["status"], "OPEN")
            finally:
                tap.close(timeout=2.0)
                arch.close()

    def test_low_freq_metadata_cache_anti_lookahead(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lfc = ra.LowFreqMetadataCache(Path(td) / "low_freq.sqlite3")
            try:
                self.assertEqual(ra.classify_volatility_field("iv_rank"), "LOW_FREQ_DAILY")
                self.assertEqual(ra.classify_volatility_field("daily_oi"), "LOW_FREQ_DAILY")
                self.assertEqual(ra.classify_volatility_field("live_skew"), "LIVE_INTRADAY")

                # POSTMARKET timestamp before NYSE close (16:00 ET = 21:00Z) must be rejected
                with self.assertRaises(ValueError):
                    lfc.put_entry(
                        ticker="SPX",
                        field_group="iv_rank",
                        effective_date_et="2026-12-04",
                        release_phase="POSTMARKET",
                        first_visible_at_utc="2026-12-04T19:00:00+00:00",
                        payload={"iv_rank": 55.0},
                    )

                lfc.put_entry(
                    ticker="SPX",
                    field_group="iv_rank",
                    effective_date_et="2026-12-04",
                    release_phase="PREMARKET",
                    first_visible_at_utc="2026-12-04T13:00:00+00:00",
                    payload={"iv_rank": 40.0},
                )
                lfc.put_entry(
                    ticker="SPX",
                    field_group="iv_rank",
                    effective_date_et="2026-12-04",
                    release_phase="POSTMARKET",
                    first_visible_at_utc="2026-12-04T21:15:00+00:00",
                    payload={"iv_rank": 62.0},
                )

                # Intraday 10:00 ET (15:00Z) sees PREMARKET, never POSTMARKET
                intra = lfc.get_visible(
                    ticker="SPX",
                    field_group="iv_rank",
                    as_of_utc="2026-12-04T15:00:00+00:00",
                    session_date_et="2026-12-04",
                )
                self.assertIsNotNone(intra)
                self.assertEqual(intra["payload"]["iv_rank"], 40.0)
                self.assertEqual(intra["release_phase"], "PREMARKET")

                # Post-close 16:20 ET (21:20Z) sees POSTMARKET
                post = lfc.get_visible(
                    ticker="SPX",
                    field_group="iv_rank",
                    as_of_utc="2026-12-04T21:20:00+00:00",
                    session_date_et="2026-12-04",
                )
                self.assertIsNotNone(post)
                self.assertEqual(post["payload"]["iv_rank"], 62.0)
                self.assertEqual(post["release_phase"], "POSTMARKET")
            finally:
                lfc.close()

    def test_ws_stream_contract_protection_quote_mode_gaps_and_low_freq_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "state/research")
            tap = ra.AsyncArchiveTap(arch, max_queue_size=256, poll_interval_seconds=0.02)
            lfc = ra.LowFreqMetadataCache(ws / "state/research/low_freq.sqlite3")
            try:
                sent_packets: list[dict] = []

                class _FakeWS:
                    def send_json(self, obj: dict) -> None:
                        sent_packets.append(obj)

                mgr = nightwatch_stream.NightwatchStreamManager(
                    api_key="k",
                    session_date_et="2026-12-04",
                    active_ticker="SPX",
                    initial_spot=7400.0,
                    on_index_price=lambda *_a: None,
                    on_option_quote=lambda *_a: None,
                    on_flow_trade=lambda *_a: None,
                    archive_tap=tap,
                )
                mgr._market_ws = _FakeWS()
                mgr._subscribed_contracts = ["SPXW261204C07400000", "SPXW261204C07410000"]
                pinned = mgr.pin_strategy_contracts(["SPXW261204C07410000", "SPXW261204P07380000"])
                self.assertEqual(pinned, ["SPXW261204C07410000", "SPXW261204P07380000"])

                # Switch ticker from SPX -> QQQ and re-center spot: pinned contracts MUST NOT be unsubscribed!
                mgr.switch_ticker("QQQ", "2026-12-04", 510.0)
                mgr.update_center_spot(525.0)
                unsub_contracts = {
                    c
                    for pkt in sent_packets
                    if pkt.get("type") == "unsubscribe" and pkt.get("channel") == "option-quotes"
                    for c in (pkt.get("contracts") or [])
                }
                self.assertNotIn("SPXW261204C07410000", unsub_contracts)
                self.assertNotIn("SPXW261204P07380000", unsub_contracts)
                self.assertIn("SPXW261204C07410000", mgr._subscribed_contracts)
                self.assertIn("SPXW261204P07380000", mgr._subscribed_contracts)

                # Dispatch live and snapshot quotes via WS
                mgr._dispatch_message(
                    "market",
                    {
                        "channel": "option-quotes",
                        "data": {
                            "contract_symbol": "SPXW261204C07410000",
                            "bid_usd": 4.2,
                            "ask_usd": 4.4,
                            "bid_size": 12,
                            "ask_size": 15,
                            "quoted_at": "2026-12-04T15:49:55Z",
                            "quote_mode": "live",
                        },
                    },
                )
                mgr._dispatch_message(
                    "market",
                    {
                        "channel": "option-quotes",
                        "data": {
                            "contract_symbol": "SPXW261204C07415000",
                            "bid_usd": 2.9,
                            "ask_usd": 3.1,
                            "quoted_at": "2026-12-04T15:49:56Z",
                            "mode": "snapshot",
                        },
                    },
                )
                self.assertTrue(tap.flush(timeout=2.0))
                ws_recs = arch.read_latest_records(dataset="ws_option_quote")
                self.assertEqual(len(ws_recs), 2)
                modes = {r["ticker"]: r["metadata"]["quote_mode"] for r in ws_recs}
                self.assertEqual(modes["SPXW261204C07410000"], "live")
                self.assertEqual(modes["SPXW261204C07415000"], "snapshot")

                # Verify compute_ws_dual_leg_freshness
                # Adjust decision time >= received_at so causality check passes
                slot_t = (datetime.now(UTC) + timedelta(seconds=1)).isoformat()
                ws_eval_recs = [
                    {
                        "ticker": r["ticker"],
                        "event_at_utc": slot_t,
                        "received_at_utc": slot_t,
                        "payload": {**r["payload"], "quoted_at": slot_t, "received_at_utc": slot_t},
                    }
                    for r in ws_recs
                ]
                fresh = nightwatch_stream.compute_ws_dual_leg_freshness(
                    ws_eval_recs,
                    [
                        {"decision_now_utc": slot_t, "short_symbol": "SPXW261204C07410000", "long_symbol": "SPXW261204C07415000"},
                        {"decision_now_utc": slot_t, "short_symbol": "SPXW261204C07410000", "long_symbol": "MISSING"},
                    ],
                )
                self.assertEqual(fresh["decision_slots_total"], 2)
                self.assertEqual(fresh["dual_leg_fresh_slots"], 1)
                self.assertEqual(fresh["snapshot_degraded_slots"], 1)
                self.assertEqual(fresh["estimated_rest_units_saved"], 0)

                # Verify volatility_bundle hits causal low-freq cache without fetching iv-rank
                lfc.put_entry(
                    ticker="SPX",
                    field_group="iv_rank",
                    effective_date_et="2026-12-04",
                    release_phase="PREMARKET",
                    first_visible_at_utc="2026-12-04T13:00:00Z",
                    payload={"iv_rank": 38.5},
                )
                called_paths: list[str] = []

                class _FakeVolCli:
                    def get(self, path: str) -> dict:
                        called_paths.append(path)
                        return {"data": {}}

                vb = nightwatch_stream.volatility_bundle(
                    _FakeVolCli(),
                    "SPX",
                    low_freq_cache=lfc,
                    as_of_utc="2026-12-04T15:00:00Z",
                    session_date_et="2026-12-04",
                )
                self.assertEqual(vb["iv_rank"], {"iv_rank": 38.5})
                self.assertIn("iv_rank", vb["low_freq_cache_hits"])
                self.assertFalse(any("iv-rank" in p for p in called_paths))
            finally:
                lfc.close()
                tap.close(timeout=2.0)
                arch.close()

    def test_r1_01_four_engines_cli_auto_archive_and_opt_out(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            orig_cwd = Path.cwd()
            fixed_now_utc = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
            fixed_prev_utc = datetime(2026, 12, 4, 14, 30, tzinfo=UTC)
            spx_cells = [
                {"expiration": "2026-12-04", "strike_usd": 7375.0 + 25.0 * k, "net_dealer_gex_usd": 100.0 * (k + 1)}
                for k in range(5)
            ]
            bars_5m = [
                {
                    "end_at": (fixed_now_utc - timedelta(minutes=5 * k)).astimezone(ET).isoformat(),
                    "open": 7400.0,
                    "high": 7406.0,
                    "low": 7398.0,
                    "close": 7404.0,
                }
                for k in range(5, -1, -1)
            ]

            class _FakeMMCli:
                def __init__(self, calls: list[str]) -> None:
                    self.calls = calls
                    self.monthly_remaining = 60_000

                def discover(self) -> dict:
                    self.calls.append("discover")
                    return {"data": {"user": {"access_scope": ["data-api:read"]}, "quota": {"monthly_remaining": 60_000}}}

                def heatmap_snapshot(self, ticker: str) -> dict:
                    self.calls.append(f"hm:{ticker}")
                    return {
                        "data": {
                            "ticker": ticker,
                            "session_date_et": "2026-12-04",
                            "spot_usd": 7405.0,
                            "generated_at": (fixed_now_utc - timedelta(minutes=5)).isoformat(),
                            "cells": spx_cells,
                        }
                    }

            os.chdir(ws)
            try:
                (ws / "state").mkdir(exist_ok=True)
                mm_store = market_monitor.Store(ws / "state/market_monitor.sqlite3")
                mm_store.save_snapshot(
                    {
                        "data": {
                            "ticker": "SPX",
                            "session_date_et": "2026-12-04",
                            "spot_usd": 7400.0,
                            "generated_at": (fixed_prev_utc - timedelta(minutes=5)).isoformat(),
                            "cells": spx_cells,
                        }
                    },
                    fixed_prev_utc,
                )
                mm_store.close()

                calls_on: list[str] = []
                calls_off: list[str] = []

                class _FixedDT(datetime):
                    @classmethod
                    def now(cls, tz=None):
                        return fixed_now_utc.astimezone(tz) if tz is not None else fixed_now_utc.replace(tzinfo=None)

                # 1. market_monitor.main ON vs OFF
                arch_on_dir = ws / "arch_on"
                arch_off_dir = ws / "arch_off"
                with (
                    patch.object(market_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeMMCli(calls_on)),
                    patch.object(market_monitor, "fetch_spx_5m_bars", return_value=bars_5m),
                    patch.object(market_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["market_monitor.py", "--once", "--research-archive-dir", str(arch_on_dir)]),
                ):
                    self.assertEqual(market_monitor.main(), 0)
                with (
                    patch.object(market_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeMMCli(calls_off)),
                    patch.object(market_monitor, "fetch_spx_5m_bars", return_value=bars_5m),
                    patch.object(market_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["market_monitor.py", "--once", "--no-research-archive", "--research-archive-dir", str(arch_off_dir)]),
                ):
                    self.assertEqual(market_monitor.main(), 0)
                self.assertEqual(calls_on, calls_off)
                self.assertFalse(arch_off_dir.exists())
                arch_check = ra.ResearchArchive(arch_on_dir)
                try:
                    self.assertGreaterEqual(len(arch_check.read_latest_records(dataset="spx_heatmap_5m")), 1)
                finally:
                    arch_check.close()

                # 2. gex_buyer_monitor.main ON vs OFF
                class _FakeGexCli:
                    def __init__(self, calls: list[str]) -> None:
                        self.calls = calls
                        self.monthly_remaining = 60_000

                    def discover(self) -> dict:
                        self.calls.append("discover")
                        return {"data": {"user": {"access_scope": ["data-api:read"]}, "quota": {"monthly_remaining": 60_000}}}

                    def heatmap_snapshot_for(self, ticker: str) -> dict:
                        self.calls.append(f"hm:{ticker}")
                        return {
                            "data": {
                                "ticker": ticker,
                                "session_date_et": "2026-12-04",
                                "spot_usd": 520.0,
                                "generated_at": (fixed_now_utc - timedelta(minutes=5)).isoformat(),
                                "expirations": ["2026-12-04"],
                                "cells": [
                                    {"expiration": "2026-12-04", "strike_usd": 518.0 + k, "net_dealer_gex_usd": 50.0}
                                    for k in range(4)
                                ],
                            }
                        }

                gcalls_on: list[str] = []
                gcalls_off: list[str] = []
                with (
                    patch.object(gex_buyer_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeGexCli(gcalls_on)),
                    patch.object(gex_buyer_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["gex_buyer_monitor.py", "--once", "--tickers", "QQQ", "--research-archive-dir", str(arch_on_dir)]),
                ):
                    self.assertEqual(gex_buyer_monitor.main(), 0)
                with (
                    patch.object(gex_buyer_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeGexCli(gcalls_off)),
                    patch.object(gex_buyer_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["gex_buyer_monitor.py", "--once", "--tickers", "QQQ", "--no-research-archive", "--research-archive-dir", str(arch_off_dir)]),
                ):
                    self.assertEqual(gex_buyer_monitor.main(), 0)
                self.assertEqual(gcalls_on, gcalls_off)
                arch_check = ra.ResearchArchive(arch_on_dir)
                try:
                    self.assertGreaterEqual(len(arch_check.read_latest_records(dataset="gex_heatmap_5m")), 1)
                finally:
                    arch_check.close()

                # 3. flow_monitor.main ON vs OFF
                class _FakeFlowCli:
                    def __init__(self, calls: list[str]) -> None:
                        self.calls = calls
                        self.monthly_remaining = 60_000

                    def discover(self) -> dict:
                        self.calls.append("discover")
                        return {"data": {"user": {"access_scope": ["data-api:read"]}, "quota": {"monthly_remaining": 60_000}}}

                    def flow_trades(self, _params: dict) -> dict:
                        self.calls.append("flow_trades")
                        return {"data": {"items": []}}

                fcalls_on: list[str] = []
                fcalls_off: list[str] = []
                with (
                    patch.object(flow_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeFlowCli(fcalls_on)),
                    patch.object(flow_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["flow_monitor.py", "--once", "--research-archive-dir", str(arch_on_dir)]),
                ):
                    self.assertEqual(flow_monitor.main(), 0)
                with (
                    patch.object(flow_monitor, "NightwatchClient", side_effect=lambda **_kw: _FakeFlowCli(fcalls_off)),
                    patch.object(flow_monitor, "datetime", _FixedDT),
                    patch.object(sys, "argv", ["flow_monitor.py", "--once", "--no-research-archive", "--research-archive-dir", str(arch_off_dir)]),
                ):
                    self.assertEqual(flow_monitor.main(), 0)
                self.assertEqual(fcalls_on, fcalls_off)
                self.assertFalse(arch_off_dir.exists())
                arch_check = ra.ResearchArchive(arch_on_dir)
                try:
                    flow_audits = arch_check.conn.execute("SELECT COUNT(*) AS c FROM decision_audit WHERE engine = 'flow_monitor'").fetchone()["c"]
                    self.assertGreaterEqual(flow_audits, 1)
                finally:
                    arch_check.close()

                # 4. spx_pulse_desk.main passive tap wiring (no-stream shutdown immediately via ThreadingHTTPServer mock)
                class _StubHTTPServer:
                    def __init__(self, *_a, **_kw) -> None:
                        pass

                    def serve_forever(self) -> None:
                        return None

                    def shutdown(self) -> None:
                        return None

                pulse_arch_dir = ws / "pulse_arch"
                with (
                    patch.object(spx_pulse_desk, "ThreadingHTTPServer", _StubHTTPServer),
                    patch.object(sys, "argv", ["spx_pulse_desk.py", "--demo", "--no-stream", "--research-archive-dir", str(pulse_arch_dir)]),
                ):
                    self.assertEqual(spx_pulse_desk.main(), 0)
                self.assertTrue((pulse_arch_dir / "index.sqlite3").is_file())
            finally:
                os.chdir(orig_cwd)

    def test_create_engine_archive_tap_skips_recover_orphans_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            arch_default = tap_default = None
            arch_explicit = tap_explicit = None
            try:
                with patch.object(ra.ResearchArchive, "recover_orphans", autospec=True) as mock_rec:
                    arch_default, tap_default = ra.create_engine_archive_tap("test_engine", root_dir=root)
                    self.assertIsNotNone(arch_default)
                    self.assertIsNotNone(tap_default)
                    mock_rec.assert_not_called()

                    arch_explicit, tap_explicit = ra.create_engine_archive_tap(
                        "test_engine",
                        root_dir=root,
                        recover_orphans=True,
                    )
                    self.assertIsNotNone(arch_explicit)
                    self.assertIsNotNone(tap_explicit)
                    mock_rec.assert_called_once()
            finally:
                for t in (tap_default, tap_explicit):
                    if t is not None:
                        t.close(timeout=2.0)
                for a in (arch_default, arch_explicit):
                    if a is not None:
                        a.close()


if __name__ == "__main__":
    unittest.main()
