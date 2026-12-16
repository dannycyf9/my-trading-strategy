"""Unit and cross-engine deduplication tests for `shared_heatmap_cache.py`."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import flow_monitor
import gex_buyer_monitor
import market_monitor
import shared_heatmap_cache as shc
from desk_overlays import format_heatmap_grid
from spx_pulse_desk import PulseDeskService

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _sample_snapshot(
    ticker: str,
    bucket_dt: datetime,
    *,
    spot: float = 6920.0,
    expirations: list[str] | None = None,
    cells: list[dict] | None = None,
) -> dict:
    sess = bucket_dt.astimezone(ET).date().isoformat()
    exps = expirations or [sess, "2026-12-17"]
    if cells is None:
        base_k = round(spot)
        cells = [
            {"strike_usd": float(base_k - 10), "expiration": exps[0], "net_dealer_gex_usd": -2.1e8},
            {"strike_usd": float(base_k - 5), "expiration": exps[0], "net_dealer_gex_usd": -4.2e8},
            {"strike_usd": float(base_k), "expiration": exps[0], "net_dealer_gex_usd": 3.5e8},
            {"strike_usd": float(base_k + 5), "expiration": exps[0], "net_dealer_gex_usd": 1.1e8},
            # Note: deliberately omit base_k + 5 in second expiry to verify ragged missing-cell preservation
            {"strike_usd": float(base_k), "expiration": exps[1], "net_dealer_gex_usd": 2.4e8},
        ]
    return {
        "data": {
            "ticker": ticker,
            "generated_at": bucket_dt.astimezone(UTC).isoformat(),
            "session_date_et": sess,
            "spot_usd": spot,
            "expirations": exps,
            "cells": cells,
        }
    }


def _bar_rows(session_date_et: str, upto_et: datetime, spot: float = 6920.0) -> list[dict]:
    start_et = datetime.fromisoformat(f"{session_date_et}T09:30:00").replace(tzinfo=ET)
    out = []
    cur = start_et + timedelta(minutes=5)
    while cur <= upto_et:
        out.append({
            "end_at": cur.isoformat(),
            "open": spot - 1.0,
            "high": spot + 2.0,
            "low": spot - 2.0,
            "close": spot,
        })
        cur += timedelta(minutes=5)
    return out


class SharedHeatmapCacheTests(unittest.TestCase):
    def test_completed_causality_immutability_and_grid_missing_cell_preservation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "shared_heatmap_cache.sqlite3"
            now = datetime(2026, 12, 16, 10, 5, 25, tzinfo=ET)
            completed_bucket = shc.latest_completed_5m_bucket(now)
            self.assertEqual(completed_bucket.astimezone(ET), datetime(2026, 12, 16, 10, 0, tzinfo=ET))

            # Uncompleted / future bucket must be rejected strictly
            future_bucket = datetime(2026, 12, 16, 10, 5, tzinfo=ET)
            future_snap = _sample_snapshot("SPX", future_bucket)
            self.assertFalse(shc.put_completed_snapshot("SPX", future_snap, now, source="test", db_path=db))
            self.assertIsNone(shc.read_completed_snapshot_for_bucket("SPX", future_bucket, now, db_path=db))

            # Completed bucket stores cleanly and ignores conflicting overwrite
            snap1 = _sample_snapshot("SPX", completed_bucket, spot=6920.0)
            snap_conflict = _sample_snapshot("SPX", completed_bucket, spot=6999.0)
            self.assertTrue(shc.put_completed_snapshot("SPX", snap1, now, source="spx_monitor", db_path=db))
            self.assertFalse(shc.put_completed_snapshot("SPX", snap_conflict, now, source="other", db_path=db))

            got = shc.read_completed_snapshot_for_bucket("SPX", completed_bucket, now, db_path=db, exclude_source="gex_buyer")
            self.assertIsNotNone(got)
            self.assertEqual(got["data"]["spot_usd"], 6920.0)
            # exclude_source filters own writes when requested
            self.assertIsNone(shc.read_completed_snapshot_for_bucket("SPX", completed_bucket, now, db_path=db, exclude_source="spx_monitor"))

            # Ragged conversion preserves missing cells as None (never fills zero)
            hm_data = shc.snapshot_payload_to_heatmap_data(got)
            grid = format_heatmap_grid(hm_data, 6920.0)
            self.assertTrue(grid["available"])
            row_6925 = next(r for r in grid["rows"] if r["strike"] == 6925.0)
            self.assertEqual(row_6925["cells"][0]["net_usd"], 1.1e8)
            self.assertIsNone(row_6925["cells"][1]["net_usd"])

    def test_pulse_ui_reuses_local_engines_and_shares_new_fetches_back_zero_dup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = datetime(2026, 12, 16, 10, 35, 25, tzinfo=ET)
            bucket_now = datetime(2026, 12, 16, 10, 30, tzinfo=ET)
            bucket_prev = datetime(2026, 12, 16, 10, 0, tzinfo=ET)

            # 1) Seed 30m-earlier SPX snapshot in market_monitor.sqlite3, run market_monitor.run_once once
            mm_store = market_monitor.Store(state_dir / "market_monitor.sqlite3")
            spx_client = MagicMock()
            spx_client.heatmap_snapshot.return_value = _sample_snapshot("SPX", bucket_now, spot=6920.0)
            try:
                mm_store.save_snapshot(_sample_snapshot("SPX", bucket_prev, spot=6910.0), bucket_prev + timedelta(minutes=5, seconds=25))
                with patch.object(market_monitor, "fetch_spx_5m_bars", return_value=_bar_rows("2026-12-16", now - timedelta(seconds=25))):
                    mm_res = market_monitor.run_once(spx_client, mm_store, now, allow_candidate_quotes=False)
                self.assertIn("status", mm_res)
                self.assertEqual(spx_client.heatmap_snapshot.call_count, 1)

                # 2) PulseDeskService.get_heatmap("SPX") must hit local cache with ZERO REST calls!
                svc = PulseDeskService(db_path=state_dir / "spx_pulse_desk.sqlite3", now_fn=lambda: now.astimezone(UTC))
                svc.session_date_et = "2026-12-16"
                svc.spot = 6920.0
                pulse_client = MagicMock()
                pulse_client.monthly_remaining = 90000
                try:
                    grid_spx = svc.get_heatmap(pulse_client, ticker="SPX", metric="gex")
                    self.assertTrue(grid_spx["available"])
                    self.assertEqual(grid_spx["source"], "local_cache")
                    pulse_client.heatmap_snapshot_for.assert_not_called()
                    pulse_client.heatmap_live.assert_not_called()

                    # 3) PulseDeskService.get_heatmap("NVDA") when absent locally uses 1-unit /snapshot & shares to all engines!
                    nvda_snap = _sample_snapshot("NVDA", bucket_now, spot=180.0)
                    pulse_client.heatmap_snapshot_for.return_value = nvda_snap
                    grid_nvda = svc.get_heatmap(pulse_client, ticker="NVDA", metric="gex")
                    self.assertTrue(grid_nvda["available"])
                    self.assertEqual(grid_nvda["source"], "rest_snapshot_cached")
                    self.assertEqual(pulse_client.heatmap_snapshot_for.call_count, 1)
                    pulse_client.heatmap_live.assert_not_called()

                    # Flow HeatmapCache reads Pulse-fetched NVDA snapshot with ZERO REST calls!
                    flow_client = MagicMock()
                    f_cache = flow_monitor.HeatmapCache(
                        shared_db=state_dir / "gex_buyer_snapshots.sqlite3",
                        shared_cache_db=state_dir / "shared_heatmap_cache.sqlite3",
                    )
                    got_flow = f_cache.get(flow_client, "NVDA", "2026-12-16", now)
                    self.assertIsNotNone(got_flow)
                    self.assertEqual(got_flow["data"]["spot_usd"], 180.0)
                    flow_client.heatmap_snapshot_for.assert_not_called()

                    # GEX Buyer reads both SPX (from mm) and NVDA (from pulse_ui) with ZERO REST calls!
                    gex_store = gex_buyer_monitor.SnapshotStore(state_dir / "gex_buyer_snapshots.sqlite3")
                    gex_client = MagicMock()
                    try:
                        scan_res = gex_buyer_monitor.run_scan_cycle(
                            gex_client,
                            gex_store,
                            None,
                            ("SPX", "NVDA"),
                            now,
                            allow_new_entries=False,
                        )
                        self.assertEqual(scan_res["ticker_errors"], {})
                        gex_client.heatmap_snapshot_for.assert_not_called()
                    finally:
                        gex_store.close()
                finally:
                    svc.store.conn.close()
            finally:
                mm_store.close()

    def test_market_monitor_and_vex_matrix_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = datetime(2026, 12, 16, 10, 35, 25, tzinfo=ET)
            bucket_now = datetime(2026, 12, 16, 10, 30, tzinfo=ET)
            bucket_prev = datetime(2026, 12, 16, 10, 0, tzinfo=ET)

            # Seed SPX via Flow REST fallback -> writes shared_heatmap_cache -> market_monitor skips REST!
            flow_client = MagicMock()
            flow_client.heatmap_snapshot_for.return_value = _sample_snapshot("SPX", bucket_now, spot=6922.0)
            f_cache = flow_monitor.HeatmapCache(
                shared_db=state_dir / "gex_buyer_snapshots.sqlite3",
                shared_cache_db=state_dir / "shared_heatmap_cache.sqlite3",
            )
            self.assertIsNotNone(f_cache.get(flow_client, "SPX", "2026-12-16", now))
            self.assertEqual(flow_client.heatmap_snapshot_for.call_count, 1)

            mm_store = market_monitor.Store(state_dir / "market_monitor.sqlite3")
            spx_client = MagicMock()
            try:
                mm_store.save_snapshot(_sample_snapshot("SPX", bucket_prev, spot=6910.0), bucket_prev + timedelta(minutes=5, seconds=25))
                with patch.object(market_monitor, "fetch_spx_5m_bars", return_value=_bar_rows("2026-12-16", now - timedelta(seconds=25), spot=6922.0)):
                    mm_res = market_monitor.run_once(spx_client, mm_store, now, allow_candidate_quotes=False)
                self.assertIn("status", mm_res)
                spx_client.heatmap_snapshot.assert_not_called()
            finally:
                mm_store.close()

            # VEX live matrix persists across PulseDeskService instances without overwriting /snapshot table
            vex_body = {
                "data": {
                    "ticker": "SPX",
                    "metric": "vex",
                    "expirations": ["2026-12-16"],
                    "strikes_usd": [[6915.0, 6920.0, 6925.0]],
                    "net_usd": [[-1.2e8, 2.3e8, 0.9e8]],
                    "spot_usd": 6922.0,
                }
            }
            svc1 = PulseDeskService(db_path=state_dir / "spx_pulse_desk.sqlite3", now_fn=lambda: now.astimezone(UTC))
            svc1.session_date_et = "2026-12-16"
            svc1.spot = 6922.0
            c1 = MagicMock()
            c1.monthly_remaining = 89990
            c1.heatmap_live.return_value = vex_body
            try:
                v1 = svc1.get_heatmap(c1, ticker="SPX", metric="vex")
                self.assertEqual(v1["source"], "rest_live_cached")
                self.assertEqual(c1.heatmap_live.call_count, 1)
            finally:
                svc1.store.conn.close()

            svc2 = PulseDeskService(db_path=state_dir / "spx_pulse_desk.sqlite3", now_fn=lambda: (now + timedelta(seconds=90)).astimezone(UTC))
            svc2.session_date_et = "2026-12-16"
            svc2.spot = 6922.0
            c2 = MagicMock()
            try:
                v2 = svc2.get_heatmap(c2, ticker="SPX", metric="vex")
                self.assertEqual(v2["source"], "local_live_cache")
                c2.heatmap_live.assert_not_called()
                # GEX still hits completed snapshot cleanly (not overwritten by VEX live matrix)
                g2 = svc2.get_heatmap(c2, ticker="SPX", metric="gex")
                self.assertEqual(g2["source"], "local_cache")
                c2.heatmap_snapshot_for.assert_not_called()
                c2.heatmap_live.assert_not_called()
            finally:
                svc2.store.conn.close()


if __name__ == "__main__":
    unittest.main()
