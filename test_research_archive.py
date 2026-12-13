from __future__ import annotations

from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import flow_monitor
import gex_buyer_monitor
import market_monitor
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


if __name__ == "__main__":
    unittest.main()
