"""Regression tests for passive Nightwatch REST telemetry and TD-007 report generator."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError, URLError

import nightwatch_client as nc
import nightwatch_stream as ns
import rest_quota_report as rqr


class _FakeResponse:
    def __init__(self, body: dict, status: int = 200, headers: dict | None = None):
        self._buf = io.BytesIO(json.dumps(body).encode("utf-8"))
        self.status = status
        self.headers = headers or {}

    def read(self, *args):
        return self._buf.read(*args)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class TestPassiveRestTelemetry(unittest.TestCase):
    def test_client_records_200_429_503_network_without_secrets(self):
        with tempfile.TemporaryDirectory() as tmp:
            tel = Path(tmp) / "tel.jsonl"
            seq = [
                _FakeResponse({"data": {"ok": True}}, 200, {"X-Quota-Remaining": "90000", "X-Quota-Cost": "2"}),
                _FakeResponse({"data": {"ok": True}}, 200, {"X-Quota-Remaining": "null"}),
                HTTPError("https://api.yehangshe.com/v1/flow/trades", 429, "Too Many", {"Retry-After": "1"}, io.BytesIO(b'{"error":{"code":"RATE_LIMITED"}}')),
                HTTPError("https://api.yehangshe.com/v1/flow/trades", 503, "Unavailable", {}, io.BytesIO(b'{"error":{"code":"BUSY","retry_after_seconds":1}}')),
                URLError("offline"),
            ]
            idx = {"i": 0}
            t_val = {"t": 1766500000.0}

            def opener(req, timeout=15):
                item = seq[idx["i"]]
                idx["i"] += 1
                t_val["t"] += 0.05
                if isinstance(item, Exception):
                    raise item
                return item

            cli = nc.NightwatchClient(
                key="SUPER_SECRET_KEY_12345",
                opener=opener,
                min_interval_seconds=0.0,
                telemetry_path=tel,
                telemetry_source="flow_engine",
                time_fn=lambda: t_val["t"],
                sleep_fn=lambda _: None,
            )
            cli.get("/v1/flow/trades?ticker=NVDA&limit=50")
            # Non-digit X-Quota-Remaining must NOT crash (Pro+ null safety)
            cli.get("/v1/flow/trades?ticker=AAPL")
            self.assertEqual(cli.monthly_remaining, 90000)
            with self.assertRaises(nc.NightwatchError):
                cli.get("/v1/flow/trades", max_attempts=1)
            with self.assertRaises(nc.NightwatchError):
                cli.get("/v1/flow/trades", max_attempts=1)
            with self.assertRaises(nc.NightwatchError):
                cli.get("/v1/flow/trades", max_attempts=1)

            raw = tel.read_text(encoding="utf-8")
            self.assertNotIn("SUPER_SECRET_KEY_12345", raw)
            self.assertNotIn("?ticker=", raw)
            rows = [json.loads(line) for line in raw.splitlines()]
            self.assertEqual([r["status_code"] for r in rows], [200, 200, 429, 503, None])
            self.assertEqual(rows[0]["quota_cost"], 2)
            self.assertEqual(rows[0]["quota_remaining"], 90000)
            self.assertIsNone(rows[1]["quota_remaining"])
            self.assertEqual(rows[2]["error_code"], "RATE_LIMITED")
            self.assertEqual(rows[4]["error_code"], "NETWORK_ERROR")

    def test_custom_opener_without_telemetry_path_does_not_write(self):
        cli = nc.NightwatchClient(
            key="k",
            opener=lambda req, timeout=15: _FakeResponse({"data": {}}, 200),
            min_interval_seconds=0.0,
        )
        self.assertIsNone(cli._telemetry_path)

    def test_dealer_gex_live_records_200_and_304(self):
        with tempfile.TemporaryDirectory() as tmp:
            tel = Path(tmp) / "tel.jsonl"
            responses = [
                _FakeResponse({"data": {"spot": 6000}}, 200, {"ETag": "v1", "X-Quota-Remaining": "null", "X-Quota-Cost": "1"}),
                HTTPError("https://api.yehangshe.com/v1/derived/dealer-gex/SPX/live", 304, "Not Modified", {"ETag": "v1"}, io.BytesIO(b"")),
            ]
            i = {"n": 0}
            def opener(req, timeout=15):
                item = responses[i["n"]]
                i["n"] += 1
                if isinstance(item, Exception):
                    raise item
                return item
            body, etag, rem = ns.dealer_gex_live("secret", ticker="SPX", opener=opener, telemetry_path=tel)
            self.assertIsNotNone(body)
            self.assertEqual(etag, "v1")
            self.assertIsNone(rem)
            body2, etag2, rem2 = ns.dealer_gex_live("secret", ticker="SPX", etag="v1", opener=opener, telemetry_path=tel)
            self.assertIsNone(body2)
            self.assertEqual(etag2, "v1")
            self.assertIsNone(rem2)
            rows = [json.loads(line) for line in tel.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([r["status_code"] for r in rows], [200, 304])
            self.assertEqual([r["quota_cost"] for r in rows], [1, 0])


class TestRestQuotaReport(unittest.TestCase):
    def test_builds_report_with_telemetry_deltas_reset_and_rpm(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = root / "state"
            logs = root / "logs"
            state.mkdir()
            logs.mkdir()
            # Synthetic shared_heatmap_cache
            with sqlite3.connect(state / "shared_heatmap_cache.sqlite3") as conn:
                conn.execute("CREATE TABLE completed_snapshots(session_date_et TEXT, source TEXT)")
                conn.execute("INSERT INTO completed_snapshots VALUES('2026-12-24','gex_buyer')")
                conn.execute("INSERT INTO completed_snapshots VALUES('2026-12-24','flow_monitor')")
            # Synthetic stdout logs including monthly reset (87850 -> 100000) and 429
            (logs / "spx_monitor.stdout.log").write_text(
                "\n".join([
                    json.dumps({"status": "READY_LOCAL_SHADOW", "quota_monthly_remaining": 94000}),
                    json.dumps({"status": "READY_LOCAL_SHADOW", "quota_monthly_remaining": 87000}),
                    json.dumps({"status": "READY_LOCAL_SHADOW", "quota_monthly_remaining": 100000}),
                    json.dumps({"status": "READY_LOCAL_SHADOW", "quota_monthly_remaining": 92000}),
                    "2026-12-24 HTTP 429 rate limited",
                ]) + "\n",
                encoding="utf-8",
            )
            (logs / "flow_engine.stdout.log").write_text(
                "\n".join([
                    json.dumps({"status": "FLOW_MARK", "checked_at": "2026-12-24T10:00:00-05:00", "ages": {"a": 1.2, "b": 6.5}}),
                ]) + "\n",
                encoding="utf-8",
            )
            # Synthetic telemetry with 3 calls inside 60s
            (logs / "nightwatch_rest_telemetry.jsonl").write_text(
                "\n".join([
                    json.dumps({"ts_utc": "2026-12-28T14:35:00+00:00", "session_date_et": "2026-12-28", "engine": "flow_engine", "endpoint": "/v1/flow/trades", "status_code": 200, "quota_cost": 1, "quota_remaining": 85000, "latency_ms": 120.0}),
                    json.dumps({"ts_utc": "2026-12-28T14:35:20+00:00", "session_date_et": "2026-12-28", "engine": "flow_engine", "endpoint": "/v1/flow/trades", "status_code": 200, "quota_cost": 1, "quota_remaining": 84999, "latency_ms": 180.0}),
                    json.dumps({"ts_utc": "2026-12-28T14:35:40+00:00", "session_date_et": "2026-12-28", "engine": "gex_buyer", "endpoint": "/v1/derived/heatmap/SPY/snapshot", "status_code": 200, "quota_cost": 5, "quota_remaining": 84994, "latency_ms": 250.0}),
                ]) + "\n",
                encoding="utf-8",
            )
            rep = rqr.build_report(state, logs, as_of="2026-12-25")
            self.assertEqual(rep["remaining_trading_days_before_cutoff"], 14)
            self.assertEqual(rep["historical_stdout"]["observed_between_startup_deltas"], [7000, 8000])
            self.assertEqual(rep["projection"]["avg_observed_inter_startup_delta"], 7500.0)
            self.assertEqual(rep["telemetry"]["peak_rpm_global"], 3)
            self.assertEqual(rep["telemetry"]["by_day"]["2026-12-28"]["observed_cost_units"], 7)
            self.assertEqual(rep["telemetry"]["by_day"]["2026-12-28"]["quota_remaining_delta"], 6)
            self.assertEqual(rep["historical_stdout"]["flow_quote_ages_by_day"]["2026-12-24"]["gt_5s_count"], 1)
            md = rqr.render_markdown(rep)
            self.assertIn("[实测]", md)
            self.assertIn("[估算]", md)
            self.assertIn("[缺测]", md)
            self.assertIn("ADR-037+ full-day", md)


if __name__ == "__main__":
    unittest.main()
