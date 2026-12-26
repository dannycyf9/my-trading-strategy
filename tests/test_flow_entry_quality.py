"""Synthetic, offline entry observations only."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import flow_entry_quality as quality
import flow_evidence
from flow_strategy import ET
from research_archive import ResearchArchive
from trade_review_data import ResearchIndexReader


class EntryQualityTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)/"research"
        self.archive = ResearchArchive(self.root)
        self.addCleanup(self.archive.close)
        self.opened = datetime(2026, 12, 17, 10, 1, tzinfo=ET)
        self.last = datetime(2026, 12, 17, 14, 55, tzinfo=timezone.utc)

    def add(self, offset, price, delay=10, ticker="SPY"):
        t = self.last - timedelta(minutes=5*offset)
        received = t + timedelta(minutes=5, seconds=delay)
        day = t.date().isoformat()
        self.archive.append_record(dict(
            dataset=quality.DATASET, record_key=f"gex_heatmap_5m:SPY:{t.isoformat()}",
            session_date_et=day, ticker="SPY", event_at_utc=t.isoformat(),
            received_at_utc=received.isoformat(), metadata={"source":"gex_buyer_monitor.run_scan_cycle"},
            payload=dict(data=dict(generated_at=t.isoformat(), session_date_et=day,
                                   ticker=ticker, spot_usd=price, cells=[{}]))))

    def context(self, at=None):
        with closing(ResearchIndexReader(self.root)) as idx:
            reader = flow_evidence.Reader(idx.conn, self.root, self.opened+timedelta(hours=1))
            return quality.spy_context(at or self.opened, reader, idx)["status"]

    def test_spread_boundary_and_coverage_controls(self):
        for market in ("EARLY", "MISSING_OR_LATE", "UP", "NOT_UP"):
            self.assertTrue(all(quality.decide("C", 10.175, 9.825, market).values()))
            self.assertEqual(quality.decide("P", 10.1751, 9.825, market),
                             dict(A=True, B=False, K=False, M=False))
        self.assertEqual(quality.decide("P", 10, 9.9, "UP"), dict(A=True, B=True, K=True, M=False))
        self.assertEqual(quality.decide("P", 10, 9.9, "EARLY"), dict(A=True, B=True, K=False, M=False))
        self.assertTrue(all(quality.decide("P", 10, 9.9, "NOT_UP").values()))
        with self.assertRaises(ValueError):
            quality.decide("P", 10, 10.1, "NOT_UP")

    def test_exact_four_buckets_revision_only_after_receipt(self):
        for i in range(4):
            self.add(i, 100-i)
        self.add(0, 89, delay=90)
        self.assertEqual(self.context(), "UP")
        self.assertEqual(self.context(self.opened+timedelta(seconds=31)), "INVALID_EVIDENCE")
        with patch.object(ResearchIndexReader, "has_archive_gap_in_window", return_value=None):
            self.assertEqual(self.context(), "GAP_OR_UNKNOWN")

    def test_missing_middle_or_late_no_backfill(self):
        for i in (0, 1, 3, 4):
            self.add(i, 100+i)
        self.assertEqual(self.context(), "MISSING_OR_LATE")
        self.add(2, 102)
        self.assertEqual(self.context(), "NOT_UP")
        self.assertEqual(self.context(self.opened.replace(second=9, minute=0)), "MISSING_OR_LATE")
        self.assertEqual(self.context(self.opened.replace(hour=9, minute=49)), "EARLY")
        with self.assertRaises(ValueError):
            self.context(self.opened.replace(tzinfo=None))

    def test_invalid_bucket_and_symbol_do_not_score(self):
        self.add(3, 103, ticker="QQQ")
        self.assertEqual(self.context(), "INVALID_SNAPSHOT")

    def test_incomplete_bucket_is_unknown_even_if_received(self):
        self.add(3, 100, delay=-1)
        self.assertEqual(self.context(), "INVALID_SNAPSHOT")

    def test_filter_increment_excludes_early_skip_and_counts_missed_winner(self):
        for i in range(4):
            self.add(i, 100-i)
        def trade(at, pnl):
            return dict(id=at.isoformat(), opened=at, closed=at+timedelta(minutes=3), quantity=1,
                        right="P", ticker="XYZ", session_date_et="2026-12-17", ask=4, bid=3.95,
                        risk=400, occupied=400.65, pnl_usd=pnl)
        rows = [trade(self.opened.replace(hour=9, minute=40),-60), trade(self.opened,40),
                dict(trade(self.opened+timedelta(minutes=5),20),right="C")]
        meta = dict(blocked={}, status="INSUFFICIENT", promotion_ready=False, over_5s=0,
                    strategy_version="flow-gex-ict-1.2")
        with patch.object(quality.spread, "load_rows", return_value=(meta, rows)):
            result = quality.build_report(self.root.parent, "2026-12-17",
                                          strategy_version=meta["strategy_version"],
                                          now=self.opened+timedelta(hours=6))
        groups = result["groups"]
        self.assertEqual(result["narrow_puts"], {"EARLY":1, "UP":1})
        self.assertEqual(groups["K"]["comparison"]["net_delta"], 60)
        self.assertEqual(groups["M"]["comparison"]["net_delta"], -40)
        self.assertEqual(groups["M"]["missed_profit"], 40)
        self.assertEqual(groups["M"]["n"], 1)
        self.assertEqual(groups["M"]["comparison"]["matched"]["informative_days"], 0)
        self.assertEqual(result["market_status"], "INSUFFICIENT")
        self.assertFalse(result["promotion_ready"])
