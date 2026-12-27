"""M0 safety, cross-day heatmap isolation, static vendor serving & 409 contract tests."""
from __future__ import annotations

import hashlib
import json
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import MagicMock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pulse_t3_paper as t3p
import shared_heatmap_cache as shc
import spx_pulse_desk as desk


class _FakeHeatmapClient:
    def __init__(self) -> None:
        self.monthly_remaining = 50000
        self.snapshot_calls = 0
        self.live_calls = 0

    def heatmap_snapshot_for(self, ticker: str) -> dict:
        self.snapshot_calls += 1
        return {
            "data": {
                "bucket_at": "2026-12-28T15:00:00Z",
                "cells": [{"strike_usd": 6950.0, "expiration": "2026-12-28", "net_gex_usd": 123456.0}],
            }
        }

    def heatmap_live(self, ticker: str, metric: str) -> dict:
        self.live_calls += 1
        return {
            "data": {
                "spot_usd": 6950.0,
                "expirations": ["2026-12-28"],
                "strikes": [{"strike_usd": 6950.0, "expirations": [{"expiration": "2026-12-28", "net_gex_usd": 9999.0}]}],
            }
        }


def _make_service(tmp_dir: Path, *, now_utc: datetime, enable_t3_shadow: bool = False) -> desk.PulseDeskService:
    svc = desk.PulseDeskService(
        db_path=tmp_dir / "pulse_test.sqlite3",
        enable_discord=False,
        enable_ignition=False,
        enable_t3_shadow=enable_t3_shadow,
        now_fn=lambda: now_utc,
    )
    svc.offline_mode = True
    svc.session_date_et = "2026-12-28"
    return svc


class TestPulseSafetyM0(unittest.TestCase):
    def test_heatmap_cache_isolated_across_dates_and_historical_blocks_rest(self) -> None:
        now_utc = datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=now_utc)
            client = _FakeHeatmapClient()
            try:
                # Live session today caches under ("SPX", "gex", "2026-12-28")
                live_res = svc.get_heatmap(client, ticker="SPX", metric="gex", force=False)
                self.assertEqual(live_res.get("session_date_et"), "2026-12-28")
                self.assertIn(("SPX", "gex", "2026-12-28"), svc._heatmap_cache)
                self.assertEqual(client.snapshot_calls, 1)
                self.assertEqual(client.live_calls, 0)

                # Switch to historical day; cache miss MUST NOT hit live cache or call REST
                svc.session_date_et = "2026-12-24"
                svc._manual_historical = True
                for metric in ("gex", "vex"):
                    for force in (False, True):
                        res = svc.get_heatmap(client, ticker="SPX", metric=metric, force=force)
                        self.assertFalse(res.get("available"))
                        self.assertEqual(res.get("source"), "historical_missing")
                        self.assertEqual(res.get("session_date_et"), "2026-12-24")
                self.assertEqual(client.snapshot_calls, 1, "historical mode must never call heatmap_snapshot_for")
                self.assertEqual(client.live_calls, 0, "historical mode must never call heatmap_live")
            finally:
                svc.store.close()

    def test_heatmap_none_client_missing_cache_fails_closed(self) -> None:
        now_utc = datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=now_utc)
            try:
                for metric in ("gex", "vex"):
                    res = svc.get_heatmap(None, ticker="SPX", metric=metric, force=False)
                    self.assertFalse(res.get("available"))
                    self.assertEqual(res.get("source"), "historical_missing")
            finally:
                svc.store.close()

    def test_static_vendor_route_and_traversal_guard(self) -> None:
        now_utc = datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=now_utc)
            server = ThreadingHTTPServer(("127.0.0.1", 0), desk.make_http_handler(svc))
            port = server.server_address[1]
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            try:
                base = f"http://127.0.0.1:{port}"
                with urlopen(f"{base}/static/vendor/lightweight-charts-4.2.1.standalone.production.js", timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("javascript", resp.headers.get("Content-Type", ""))
                    data = resp.read()
                sha_line = (desk.VENDOR_DIR / "SHA256SUMS.txt").read_text(encoding="utf-8").strip().split()[0]
                self.assertEqual(hashlib.sha256(data).hexdigest(), sha_line)

                for bad_path in (
                    "/static/vendor/../spx_pulse_desk.py",
                    "/static/vendor/../../spx_pulse_desk.py",
                    "/static/vendor/%2e%2e/spx_pulse_desk.py",
                ):
                    try:
                        urlopen(f"{base}{bad_path}", timeout=5)
                        self.fail(f"expected HTTP 403/404 for {bad_path}")
                    except HTTPError as err:
                        with err:
                            self.assertIn(err.code, (403, 404))
            finally:
                server.shutdown()
                server.server_close()
                svc.store.close()

    def test_context_switch_returns_409_when_open_t3_position(self) -> None:
        now_utc = datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=now_utc, enable_t3_shadow=False)
            svc.t3_book = MagicMock()
            svc.t3_book.open_position.return_value = {
                "ticker": "SPX",
                "session_date_et": "2026-12-28",
            }
            server = ThreadingHTTPServer(("127.0.0.1", 0), desk.make_http_handler(svc))
            port = server.server_address[1]
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            try:
                req = Request(
                    f"http://127.0.0.1:{port}/api/context",
                    data=json.dumps({"ticker": "NVDA", "session_date_et": "2026-12-24"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    urlopen(req, timeout=5)
                    self.fail("expected HTTP 409 Conflict")
                except HTTPError as err:
                    with err:
                        self.assertEqual(err.code, 409)
                        payload = json.loads(err.read().decode("utf-8"))
                    self.assertFalse(payload.get("ok"))
                    self.assertIn("open T3 shadow", payload.get("error", ""))
                self.assertEqual(svc.ticker, "SPX")
                self.assertEqual(svc.session_date_et, "2026-12-28")
            finally:
                server.shutdown()
                server.server_close()
                svc.store.close()

    def test_weekend_rollback_does_not_trigger_paid_rest(self) -> None:
        # Sunday 2026-12-27 16:00 UTC -> _latest_trading_date_et() rolls back to 2026-12-24
        sunday_utc = datetime(2026, 12, 27, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=sunday_utc)
            svc.session_date_et = "2026-12-24"
            svc._manual_historical = False
            client = _FakeHeatmapClient()
            try:
                for metric in ("gex", "vex"):
                    res = svc.get_heatmap(client, ticker="SPX", metric=metric, force=True)
                    self.assertFalse(res.get("available"))
                    self.assertEqual(res.get("source"), "historical_missing")
                self.assertEqual(client.snapshot_calls, 0)
                self.assertEqual(client.live_calls, 0)
            finally:
                svc.store.close()

    def test_historical_live_matrix_hit_with_unbounded_ttl(self) -> None:
        now_utc = datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=now_utc)
            shared_db = Path(td) / "shared_heatmap_cache.sqlite3"
            sample_matrix = {
                "ticker": "SPX",
                "metric": "gex",
                "spot_usd": 6950.0,
                "expirations": ["2026-12-24"],
                "strikes_usd": [[6950.0]],
                "net_usd": [[250000.0]],
            }
            old_ts = datetime(2026, 12, 24, 20, 0, tzinfo=timezone.utc)
            shc.put_live_matrix("SPX", "gex", "2026-12-24", sample_matrix, old_ts, db_path=shared_db)
            shc.put_live_matrix("SPX", "vex", "2026-12-24", sample_matrix, old_ts, db_path=shared_db)
            svc.session_date_et = "2026-12-24"
            svc._manual_historical = True
            client = _FakeHeatmapClient()
            try:
                for metric in ("gex", "vex"):
                    res = svc.get_heatmap(client, ticker="SPX", metric=metric, force=True)
                    self.assertTrue(res.get("available"))
                    self.assertEqual(res.get("source"), "local_live_cache")
                self.assertEqual(client.snapshot_calls, 0)
                self.assertEqual(client.live_calls, 0)
            finally:
                svc.store.close()

    def test_premarket_0929_blocks_rest_and_0930_allows_live(self) -> None:
        # 2026-12-28 09:29:59 ET = 14:29:59 UTC (premarket, must block paid REST)
        pre_utc = datetime(2026, 12, 28, 14, 29, 59, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=pre_utc)
            svc.session_date_et = "2026-12-28"
            svc._manual_historical = False
            client = _FakeHeatmapClient()
            try:
                for metric in ("gex", "vex"):
                    res = svc.get_heatmap(client, ticker="SPX", metric=metric, force=True)
                    self.assertFalse(res.get("available"))
                    self.assertEqual(res.get("source"), "historical_missing")
                self.assertEqual(client.snapshot_calls, 0)
                self.assertEqual(client.live_calls, 0)
            finally:
                svc.store.close()

        # 2026-12-28 09:30:00 ET = 14:30:00 UTC (regular open, live path permitted)
        open_utc = datetime(2026, 12, 28, 14, 30, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            svc = _make_service(Path(td), now_utc=open_utc)
            svc.session_date_et = "2026-12-28"
            svc._manual_historical = False
            client = _FakeHeatmapClient()
            try:
                res = svc.get_heatmap(client, ticker="SPX", metric="gex", force=True)
                self.assertTrue(res.get("available"))
                self.assertEqual(res.get("source"), "rest_snapshot_cached")
                self.assertEqual(client.snapshot_calls, 1)
                self.assertEqual(client.live_calls, 0)
            finally:
                svc.store.close()


if __name__ == "__main__":
    unittest.main()
