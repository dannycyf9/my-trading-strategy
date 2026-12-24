"""Synthetic Flow monitor → async archive → local daily review. No live clients."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import daily_rsi_review
import flow_contour_review as contour
import flow_evidence
import flow_monitor as monitor
from flow_paper import FlowBook
from flow_strategy import FlowConfig
import research_archive as ra
from tests.test_flow_engine import ET, FakeFlowClient, _sample_flow_row, _sample_heatmap

DAY = "2026-12-17"
OPEN = datetime(2026, 12, 17, 10, 31, tzinfo=ET)
SYM = "NVDA261231C00105000"
SECOND = "NVDA261231C00110000"


class FlowEvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.book = FlowBook(self.root / "flow_book.sqlite3")
        self.addCleanup(self.book.close)
        self.archive = ra.ResearchArchive(self.root / "research")
        self.addCleanup(self.archive.close)
        self.tap = ra.AsyncArchiveTap(self.archive)
        self.addCleanup(self.tap.close)
        self.cfg = FlowConfig()
        self.cache = monitor.HeatmapCache(self.root / "gex.sqlite3")
        self.payload = _sample_heatmap(OPEN, exp="2026-12-31")
        self.payload["data"]["session_date_et"] = DAY
        self.log = self.root / "decisions.jsonl"
        clock = patch.object(flow_evidence, "utc_now", side_effect=lambda: self.received.astimezone(timezone.utc))
        clock.start()
        self.addCleanup(clock.stop)
        self.received = OPEN - timedelta(milliseconds=10)

    def scan(self, *, second=False, tap=True, quote_time=None):
        symbols = [SYM, SECOND] if second else [SYM]
        alerts = [_sample_flow_row(OPEN, aggregate_id=str(i+1), contract_symbol="O:" + s)
                  for i, s in enumerate(symbols)]
        quotes = {s: dict(contract_symbol=s, bid_usd=4.8, ask_usd=4.95,
                          quoted_at=(quote_time or (OPEN - timedelta(seconds=1))).isoformat())
                  for s in symbols}
        self.client = FakeFlowClient([{"data": alerts}], quotes, {"NVDA": self.payload})
        result = monitor.run_flow_scan_cycle(self.client, self.book, self.cache, self.cfg, OPEN,
                                             decision_log_path=self.log, archive_tap=self.tap if tap else None)
        self.assertEqual(result["opened_main"], 1)
        self.assertEqual(result["opened_f1_shadow"], int(second))
        return result

    def close_trades(self):
        for n in (1, 2):
            t = OPEN + timedelta(minutes=n)
            self.received = t
            for q in self.client.quotes_map.values():
                q.update(bid_usd=3.65, ask_usd=3.75, quoted_at=t.isoformat())
            monitor.run_flow_mark_cycle(self.client, self.book, self.cfg, t, archive_tap=self.tap)
        self.assertFalse(self.book.open_positions())
        self.assertTrue(self.tap.flush())
        self.assertEqual(self.tap.error_count, 0)

    def report(self):
        return contour.build_report(self.root, DAY, now=OPEN + timedelta(hours=8), include_f1_shadow=True)

    def test_exact_rest_memory_main_f1_and_daily(self):
        self.scan(second=True)
        self.close_trades()
        self.assertEqual([k for k, _ in self.client.calls], ["flow_trades", "heatmap", "quotes", "quotes", "quotes", "quotes"])
        db = self.archive.conn
        counts = dict(db.execute("SELECT dataset, count(*) FROM records GROUP BY dataset"))
        self.assertEqual([counts[k] for k in ("flow_heatmap_5m", "flow_entry_evidence", "flow_exit_evidence")],
                         [1, 2, 2])
        refs = [json.loads(line)["flow_snapshot"] for line in self.log.read_text().splitlines()]
        self.assertEqual([r["memory_hit"] for r in refs], [False, True])
        self.assertEqual(refs[0]["record_key"], refs[1]["record_key"])
        self.assertEqual(refs[0]["snapshot_hash"], ra._content_hash(self.payload))
        self.assertFalse((self.root / "shared_heatmap_cache.sqlite3").exists())
        report = self.report()
        self.assertEqual(report["blocked"], {})
        for part in (report, report["accepted_quality"], report["f1_shadow_diagnostic"]):
            self.assertEqual(part["snapshot_audit"]["binding"], "exact")
            self.assertEqual(part["snapshot_audit"]["unconfirmed"], 0)
            self.assertEqual(part["checked"], 1)
        self.assertEqual(report["today"]["A0"]["closed"]["net"], report["daily"][DAY]["A0"])
        self.assertEqual(report["today"]["A0"]["opened"], 1)
        with patch("socket.socket", side_effect=AssertionError("network forbidden")):
            review = daily_rsi_review.run_daily_rsi_review(DAY, state_dir=self.root,
                hub_dir=self.root / "hub", merge_proposals=False)
        result = json.loads(Path(review["json_path"]).read_text())["flow_contour"]
        self.assertEqual(result["groups"], report["groups"])
        self.assertFalse(result["promotion_ready"])
        self.assertIn("F1_SHADOW", Path(review["md_path"]).read_text())
        self.assertIn("当日入选开仓", Path(review["md_path"]).read_text())

    def test_missing_entry_does_not_downgrade_to_legacy_cache(self):
        self.cache.shared_cache_db = self.root / "shared_heatmap_cache.sqlite3"
        self.scan(second=True)
        self.close_trades()
        with self.archive.conn as db:
            db.execute("DELETE FROM records WHERE dataset='flow_entry_evidence' AND record_key LIKE '%F1%'")
        report = self.report()
        self.assertEqual(report["status"], "EXPLORATORY")
        self.assertEqual(report["f1_shadow_diagnostic"]["blocked"], {"flow_entry_evidence_missing": 1})
        with self.archive.conn as db:
            db.execute("DELETE FROM records WHERE dataset='flow_entry_evidence'")
        self.assertEqual(self.report()["blocked"], {"flow_entry_evidence_missing": 1})

    def test_corrupt_shard_never_falls_back(self):
        self.cache.shared_cache_db = self.root / "shared_heatmap_cache.sqlite3"
        self.scan()
        self.close_trades()
        path = self.archive.conn.execute("SELECT rel_path FROM shards WHERE dataset='flow_heatmap_5m'").fetchone()[0]
        (self.root / "research" / path).write_bytes(b"broken")
        self.assertEqual(self.report()["blocked"], {"flow_evidence_shard_invalid": 1})

    def test_future_quote_recorded_unmodified_and_blocked(self):
        self.scan(quote_time=OPEN+timedelta(milliseconds=1))
        self.close_trades()
        self.assertEqual(self.report()["blocked"], {"open_quote_future": 1})

    def test_receipt_order_stricter_than_ledger_alone(self):
        self.scan(quote_time=OPEN-timedelta(milliseconds=1))
        self.close_trades()
        self.assertEqual(self.report()["blocked"], {"entry_quote_receipt_order": 1})

    def test_shared_gex_no_rest_and_exit_loss(self):
        del self.payload["data"]["session_date_et"]
        with sqlite3.connect(self.cache.shared_db) as conn:
            conn.execute("CREATE TABLE snapshots (ticker, session_date_et, bucket_at, payload)")
            conn.execute("INSERT INTO snapshots VALUES (?,?,?,?)",
                         ("NVDA", DAY, self.payload["data"]["bucket_at"], json.dumps(self.payload)))
        conn.close()
        self.scan()
        self.close_trades()
        self.assertNotIn("heatmap", [kind for kind, _ in self.client.calls])
        self.assertEqual(self.report()["snapshot_audit"]["candidate_evidence_by_source"], {"gex_buyer": {"bound": 1}})
        with self.archive.conn as db:
            db.execute("DELETE FROM records WHERE dataset='flow_exit_evidence'")
        self.assertEqual(self.report()["blocked"], {"flow_exit_evidence_missing": 1})

    def test_shared_cache_and_memory_keep_first_flow_receipt(self):
        path = self.root / "shared_heatmap_cache.sqlite3"
        self.cache.shared_cache_db = path
        self.assertTrue(monitor.shc.put_completed_snapshot("NVDA", self.payload, OPEN,
                                                          source="pulse_ui", db_path=path))
        client = FakeFlowClient([], {})
        self.cache.get(client, "NVDA", DAY, OPEN)
        first = self.cache.last_receipt
        self.received += timedelta(seconds=20)
        self.cache.get(client, "NVDA", DAY, OPEN + timedelta(seconds=20))
        self.assertEqual(first[0], "shared:pulse_ui")
        self.assertEqual(self.cache.last_receipt, (first[0], first[1], True))
        self.assertFalse(client.calls)

    def test_same_bucket_later_cache_copy_cannot_replace_original(self):
        self.scan()
        self.close_trades()
        original = self.report()
        replacement = dict(self.payload, data=dict(self.payload["data"], spot_usd=42))
        self.assertTrue(monitor.shc.put_completed_snapshot(
            "NVDA", replacement, OPEN, source="flow_monitor", db_path=self.root / "shared_heatmap_cache.sqlite3"))
        self.assertEqual(self.report(), original)

    def test_archive_failure_does_not_change_fills_or_retry(self):
        real = self.tap.tap_record
        def fail(**item):
            if item["dataset"] != "flow_trades_poll":
                raise OSError("synthetic failure")
            return real(**item)
        with patch.object(self.tap, "tap_record", side_effect=fail):
            self.scan()
        self.assertEqual([k for k, _ in self.client.calls], ["flow_trades", "heatmap", "quotes"])
        self.close_trades()
        self.assertEqual(self.report()["blocked"], {"flow_entry_evidence_missing": 1})

    def test_disabled_tap_has_identical_requests_and_no_archival_side_effects(self):
        self.scan(tap=False)
        self.assertEqual([k for k, _ in self.client.calls], ["flow_trades", "heatmap", "quotes"])
        self.assertNotIn("flow_snapshot", json.loads(self.log.read_text()))
        self.assertEqual(self.archive.conn.execute("SELECT count(*) FROM records").fetchone()[0], 0)
        self.assertEqual(self.archive.conn.execute("SELECT count(*) FROM decision_audit").fetchone()[0], 0)

    def test_log_preserves_missing_binding_when_whole_index_is_absent(self):
        self.scan()
        self.close_trades()
        reader = flow_evidence.Reader(None, self.root / "absent", OPEN, self.log)
        with self.assertRaisesRegex(ValueError, "flow_entry_evidence_missing"):
            reader.resolve(dict(self.book.db.execute("SELECT * FROM positions").fetchone()))
        earlier = flow_evidence.Reader(None, self.root / "absent", OPEN - timedelta(seconds=1), self.log)
        self.assertEqual(earlier.expected, set())

    def test_snapshot_revision_and_ledger_mismatch_fail_closed(self):
        self.scan()
        self.close_trades()
        with self.book.db as db:
            db.execute("UPDATE positions SET entry_bid_usd=4.81")
        self.assertEqual(self.report()["blocked"], {"flow_evidence_trade_mismatch": 1})
        with self.book.db as db:
            db.execute("UPDATE positions SET entry_bid_usd=4.8")
        original = self.archive.conn.execute("SELECT * FROM records WHERE dataset='flow_heatmap_5m'").fetchone()
        item = {key: original[key] for key in ("dataset", "record_key", "ticker", "session_date_et",
                                               "event_at_utc", "received_at_utc")}
        self.archive.append_record(dict(item, payload={"revision": 2}))
        self.assertEqual(self.report()["blocked"], {"flow_evidence_revision": 1})

    def test_scan_counts_actual_buckets_only(self):
        self.scan()
        flow_evidence.skipped_scan(self.tap, OPEN + timedelta(minutes=5), "capacity")
        flow_evidence.skipped_scan(self.tap, OPEN + timedelta(minutes=10), "quota")
        self.assertTrue(self.tap.flush())
        stats = self.report()["scan_coverage"]
        self.assertEqual((stats["status"], stats["observed"], stats["expected"]), ("INCOMPLETE", 1, 78))
        self.assertEqual(stats["skipped_cycles"], {"capacity": 1, "quota": 1})
        reader = flow_evidence.Reader(self.archive.conn, self.archive.root_dir, OPEN)
        self.assertEqual(reader.coverage(DAY)["skipped_cycles"], {})
        self.assertEqual(reader.coverage("2026-12-24")["expected"], 42)
        self.assertEqual(reader.coverage("2026-12-26")["status"], "NON_TRADING_DAY")

    def test_batch_retry_keeps_separate_receipts(self):
        first, later = (OPEN + timedelta(seconds=i) for i in (0, 1))
        client = FakeFlowClient([], {})
        replies = [{"data": {"quotes": [{"contract_symbol": sym}]}} for sym in (SYM, SECOND)]
        with (patch.object(client, "option_quotes_batch", side_effect=replies) as fetch,
              patch.object(flow_evidence, "utc_now", side_effect=[first, later])):
            quotes = monitor._fetch_quotes_map(client, [SYM, SECOND], retry_delay_sec=0)
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(quotes.receipts, {SYM: first, SECOND: later})

    def test_rsi_failure_isolated(self):
        with patch.object(contour, "build_report", side_effect=ValueError("synthetic")):
            result = daily_rsi_review.run_daily_rsi_review(DAY, state_dir=self.root,
                hub_dir=self.root / "hub", merge_proposals=False)
        self.assertEqual(result["flow_contour"]["status"], "UNAVAILABLE")
        self.assertFalse(result["flow_contour"]["promotion_ready"])
        self.assertNotIn("synthetic", Path(result["md_path"]).read_text())
        self.assertIn("flow_spread", result)
