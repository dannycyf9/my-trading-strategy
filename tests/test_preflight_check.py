import io
import json
import unittest
import urllib.error
from datetime import datetime
from zoneinfo import ZoneInfo

from nightwatch_client import NightwatchClient, NightwatchError
from preflight_check import (
    inspect_ohlc_schema,
    run_preflight,
    summarize_discover,
)
from tests.test_strategy import fixture

ET = ZoneInfo("America/New_York")


class FakePreflightClient:
    def __init__(self, now, *, discover_payload=None, heatmap_payload=None, heatmap_live_payload=None, ohlc_payload=None, quote_payload=None):
        self.now = now
        self._key = "fake-nightwatch-secret-key-xyz"
        self.discover_calls = 0
        self.heatmap_calls = 0
        self.heatmap_live_calls = 0
        self.ohlc_calls = 0
        self.quote_calls = 0
        self.openapi_calls = 0
        self.index_ohlc_calls = 0
        self.index_price_now_calls = 0
        self.index_price_ticks_calls = 0
        self.stock_bars_calls = 0
        self.last_ticks_params = None
        self.last_bars_params = None
        self.discover_payload = discover_payload or {
            "data": {
                "user": {"tier": "pro+", "access_scope": ["data-api:read"]},
                "quota": {"monthly_limit": 100000, "monthly_remaining": 100000},
                "capabilities": {
                    "derived.dealer_heatmap_live": True,
                    "derived.dealer_heatmap_history_1m": True,
                    "options.option_quotes": True,
                    "stocks.ohlc": True,
                },
            }
        }
        ex = fixture(now)
        self.heatmap_payload = heatmap_payload or ex["heatmap_now"]
        self.heatmap_live_payload = heatmap_live_payload or {
            "_meta": {"stale": False},
            "data": {
                "ticker": "SPX",
                "metric": "gex",
                "spot_usd": 6004.0,
                "expirations": [now.date().isoformat()],
                "strikes_usd": [5980, 5990, 6000, 6015, 6025],
                "net_usd": [[1.0, 2.0, 3.0, 4.0, 5.0]],
            },
        }
        self.ohlc_payload = ohlc_payload or {"data": {"bars": ex["bars"]}, "_meta": {"stale": False}}
        self.quote_payload = quote_payload or {
            "_meta": {"stale": False},
            "data": {
                "quotes": [
                    {
                        "contract_symbol": "SPXW261111P05995000",
                        "bid_usd": 2.4,
                        "ask_usd": 2.6,
                        "quoted_at": now.isoformat(),
                    }
                ],
                "unavailable": [],
            },
        }

    def discover(self):
        self.discover_calls += 1
        return self.discover_payload

    def heatmap_snapshot(self, ticker="SPX"):
        self.heatmap_calls += 1
        return self.heatmap_payload

    def heatmap_live(self, ticker="SPX", metric="gex"):
        self.heatmap_live_calls += 1
        return self.heatmap_live_payload

    def spx_five_minute_bars(self):
        self.ohlc_calls += 1
        return self.ohlc_payload

    def option_quotes(self, contracts):
        self.quote_calls += 1
        return self.quote_payload

    def openapi(self):
        self.openapi_calls += 1
        return {
            "paths": {
                "/v1/stocks/index-ohlc/{ticker}": {
                    "get": {
                        "operationId": "stocks.index_ohlc",
                        "summary": "Latest session OHLC for a cash index",
                        "parameters": [{"name": "ticker", "in": "path", "required": True, "schema": {"type": "string"}}],
                    }
                },
                "/v1/stocks/bars/{ticker}": {
                    "get": {
                        "operationId": "stocks.bars",
                        "summary": "Historical bars",
                        "parameters": [
                            {"name": "ticker", "in": "path", "required": True, "schema": {"type": "string"}},
                            {"name": "interval", "in": "query", "required": False, "schema": {"type": "string", "enum": ["1m", "1d"]}},
                            {"name": "from", "in": "query", "required": True, "schema": {"type": "string", "format": "date-time"}},
                        ],
                    }
                },
                "/v1/congress/trades": {"get": {"operationId": "congress.trades", "parameters": []}},
            }
        }

    def index_ohlc(self, ticker="SPX"):
        self.index_ohlc_calls += 1
        return {
            "_meta": {"stale": False},
            "data": {"ticker": ticker, "bar_at": self.now.isoformat(), "open": 6000.0, "close": 6004.0},
        }

    def index_price_now(self, ticker="SPX"):
        self.index_price_now_calls += 1
        return {"_meta": {"stale": False}, "data": {"ticker": ticker, "price_usd": 6004.0, "at": self.now.isoformat()}}

    def index_price_ticks(self, ticker="SPX", params=None):
        self.index_price_ticks_calls += 1
        self.last_ticks_params = params
        return {
            "_meta": {"stale": False},
            "data": {
                "ticks": [
                    {"at": self.now.isoformat(), "price_usd": 6003.0},
                    {"at": self.now.isoformat(), "price_usd": 6004.0},
                ]
            },
        }

    def stock_bars(self, ticker, params=None):
        self.stock_bars_calls += 1
        self.last_bars_params = params
        return {
            "_meta": {"stale": False},
            "data": {
                "bars": [
                    {"start_at": self.now.isoformat(), "open": 6000.0, "close": 6002.0},
                    {"start_at": self.now.isoformat(), "open": 6002.0, "close": 6004.0},
                ]
            },
        }


class PreflightTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 10, 45, tzinfo=ET)

    def test_summarize_discover_ready_and_blocked(self):
        many_caps = [f"congress.item_{i:02d}" for i in range(60)] + [
            "derived.dealer_heatmap_live",
            "derived.dealer_heatmap_history_1m",
            "derived.dealer_gex_live",
            "flow.flow_v3",
            "darkpool.darkpool_volume_price_levels",
            "market.market_economic_calendar",
            "options.option_quotes",
            "stocks.ohlc",
        ]
        ok = summarize_discover({
            "data": {
                "user": {"tier": None, "access_scope": ["data-api:read"]},
                "quota": {"monthly_limit": 100000, "monthly_remaining": 100000},
                "capabilities": many_caps,
            }
        })
        self.assertTrue(ok["ready_for_monitor"])
        self.assertTrue(ok["has_data_api_read"])
        self.assertTrue(ok["has_derived_read"])
        self.assertEqual(ok["total_capabilities"], 68)
        self.assertIn("options.option_quotes", ok["trading_capabilities"])
        self.assertIn("stocks.ohlc", ok["trading_capabilities"])
        self.assertTrue(ok["pro_plus_flags"]["dealer_heatmap_live"])
        self.assertTrue(ok["pro_plus_flags"]["dealer_heatmap_history_1m"])
        self.assertTrue(ok["pro_plus_flags"]["dealer_gex_live"])
        self.assertTrue(ok["pro_plus_flags"]["flow_v3"])
        self.assertTrue(ok["pro_plus_flags"]["darkpool_volume_price_levels"])
        self.assertTrue(ok["pro_plus_flags"]["economic_calendar"])

        missing_scope = summarize_discover({
            "data": {
                "user": {"access_scope": ["derived:read"]},
                "quota": {"monthly_remaining": 500},
            }
        })
        self.assertFalse(missing_scope["ready_for_monitor"])
        self.assertFalse(missing_scope["has_data_api_read"])

        zero_quota = summarize_discover({
            "data": {
                "user": {"access_scope": ["data-api:read"]},
                "quota": {"monthly_remaining": 0},
            }
        })
        self.assertFalse(zero_quota["ready_for_monitor"])

        bool_quota = summarize_discover({
            "data": {
                "user": {"access_scope": ["data-api:read"]},
                "quota": {"monthly_remaining": True},
            }
        })
        self.assertFalse(bool_quota["ready_for_monitor"])

    def test_inspect_ohlc_schema_detects_mismatched_timestamp_key(self):
        bars = fixture(self.now)["bars"]
        mismatched = []
        for idx, b in enumerate(bars):
            row = {k: v for k, v in b.items() if k != "end_at"}
            row["t" if idx == 0 else "timestamp"] = b["end_at"]
            if idx > 0:
                row["t"] = b["end_at"]
            mismatched.append(row)
        out = inspect_ohlc_schema({"data": {"candles": mismatched}, "_meta": {"stale": False}}, self.now)
        self.assertFalse(out["normalize_bars_ok"])
        self.assertIn("explicit start_at/end_at", out["normalize_bars_error"])
        self.assertEqual(out["container_key"], "candles")
        self.assertEqual(out["row_count"], 15)
        self.assertEqual(out["sample_first_time_fields"], {"t": bars[0]["end_at"]})
        self.assertIn("timestamp", out["sample_last_time_fields"])

    def test_run_preflight_discover_only_does_not_probe_market(self):
        client = FakePreflightClient(self.now)
        report = run_preflight(client, self.now, probe_spx=False, probe_quote=False, test_discord=False)
        self.assertEqual(client.discover_calls, 1)
        self.assertEqual(client.heatmap_calls, 0)
        self.assertEqual(client.ohlc_calls, 0)
        self.assertEqual(client.quote_calls, 0)
        self.assertTrue(report["discover"]["ready_for_monitor"])
        self.assertNotIn("heatmap_probe", report)
        self.assertNotIn("ohlc_probe", report)
        self.assertNotIn("quote_probe", report)

    def test_run_preflight_full_probes_and_discord_without_leaking_secrets(self):
        client = FakePreflightClient(self.now)
        fake_webhook = "https://discord.com/api/webhooks/999999/secret-webhook-token-abc"
        delivered_events = []

        def fake_deliver(event):
            delivered_events.append((event, fake_webhook))
            return "sent"

        report = run_preflight(
            client,
            self.now,
            probe_spx=True,
            probe_quote=True,
            test_discord=True,
            discord_deliver=fake_deliver,
        )
        self.assertEqual(client.discover_calls, 1)
        self.assertEqual(client.heatmap_calls, 1)
        self.assertEqual(client.heatmap_live_calls, 0)
        self.assertNotIn("heatmap_live_probe", report)
        self.assertEqual(client.ohlc_calls, 1)
        self.assertEqual(client.quote_calls, 1)
        self.assertTrue(report["heatmap_probe"]["bucket_valid"])
        self.assertTrue(report["ohlc_probe"]["normalize_bars_ok"])
        self.assertEqual(report["quote_probe"]["quote_count"], 1)
        self.assertEqual(report["discord_test"]["status"], "sent")
        self.assertEqual(len(delivered_events), 1)

        live_report = run_preflight(
            client,
            self.now,
            probe_spx=True,
            probe_live_matrix=True,
        )
        self.assertEqual(client.heatmap_live_calls, 1)
        self.assertEqual(live_report["heatmap_live_probe"]["strike_count"], 5)
        self.assertIn("net_usd", live_report["heatmap_live_probe"]["matrix_keys"])

        serialized = json.dumps(report, ensure_ascii=False)
        self.assertNotIn(client._key, serialized)
        self.assertNotIn(fake_webhook, serialized)
        self.assertNotIn("secret-webhook-token-abc", serialized)

    def test_probe_spx_price_reads_openapi_and_index_endpoints(self):
        client = FakePreflightClient(self.now)
        report = run_preflight(client, self.now, probe_spx_price=True)
        self.assertEqual(client.openapi_calls, 1)
        self.assertEqual(client.index_ohlc_calls, 1)
        self.assertEqual(client.index_price_now_calls, 1)
        self.assertEqual(client.index_price_ticks_calls, 1)
        self.assertEqual(client.stock_bars_calls, 1)
        self.assertIn("/v1/stocks/index-ohlc/{ticker}", report["openapi_spx_price_endpoints"])
        self.assertIn("/v1/stocks/bars/{ticker}", report["openapi_spx_price_endpoints"])
        self.assertNotIn("/v1/congress/trades", report["openapi_spx_price_endpoints"])
        self.assertEqual(report["index_ohlc_probe"]["sample_first_row"]["ticker"], "SPX")
        self.assertEqual(report["index_price_now_probe"]["sample_first_row"]["price_usd"], 6004.0)
        self.assertEqual(report["index_price_ticks_probe"]["list_key"], "ticks")
        self.assertEqual(report["index_price_ticks_probe"]["sample_last_row"]["price_usd"], 6004.0)
        self.assertEqual(report["stock_bars_spx_probe"]["list_key"], "bars")
        self.assertEqual(report["stock_bars_spx_probe"]["sample_last_row"]["close"], 6004.0)

        self.assertEqual(client.last_ticks_params["date"], "2026-11-11")
        self.assertIn("start_time", client.last_ticks_params)
        self.assertIn("end_time", client.last_ticks_params)
        self.assertIn("limit", client.last_ticks_params)

        self.assertEqual(client.last_bars_params["interval"], "1m")
        self.assertIn("from", client.last_bars_params)
        self.assertIn("to", client.last_bars_params)
        self.assertIn("limit", client.last_bars_params)

        bars_params = report["openapi_spx_price_endpoints"]["/v1/stocks/bars/{ticker}"]["parameters"]
        from_param = next(p for p in bars_params if p["name"] == "from")
        self.assertEqual(from_param["type"], "string")
        self.assertEqual(from_param["format"], "date-time")

        serialized = json.dumps(report, ensure_ascii=False)
        self.assertNotIn(client._key, serialized)

    def test_nightwatch_client_http_400_includes_sanitized_error_detail(self):
        def bad_request(request, timeout=15):
            raise urllib.error.HTTPError(
                request.full_url,
                400,
                "Bad Request",
                {},
                io.BytesIO(b'{"error":{"code":"VALIDATION_ERROR","message":"SPX is a cash index"}}'),
            )

        client = NightwatchClient(key="secret-key-never-printed", opener=bad_request)
        with self.assertRaisesRegex(NightwatchError, r"Nightwatch HTTP 400 \(VALIDATION_ERROR\): SPX is a cash index"):
            client.spx_five_minute_bars()

    def test_nightwatch_spx_five_minute_bars_calls_1m_bars_endpoint(self):
        seen_urls = []

        class FakeResp:
            status = 200
            headers = {"X-Quota-Remaining": "99900"}

            def __init__(self, body_bytes):
                self._buf = io.BytesIO(body_bytes)

            def read(self, *args):
                return self._buf.read(*args)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self._buf.close()

        def ok_opener(request, timeout=15):
            seen_urls.append(request.full_url)
            payload = {
                "data": {
                    "ticker": "SPX",
                    "interval": "1m",
                    "total_bars": 1,
                    "bars": [{"bar_at": "2026-11-27T14:30:00.000Z", "open_usd": 7262.61,
                              "high_usd": 7271.43, "low_usd": 7261.54, "close_usd": 7266.43}],
                }
            }
            return FakeResp(json.dumps(payload).encode("utf-8"))

        client = NightwatchClient(key="secret-key-never-printed", opener=ok_opener)
        out = client.spx_five_minute_bars("2026-11-27")
        self.assertEqual(len(seen_urls), 1)
        self.assertEqual(
            seen_urls[0],
            "https://api.yehangshe.com/v1/stocks/bars/SPX?interval=1m&from=2026-11-27&to=2026-11-27&limit=500",
        )
        self.assertEqual(out["data"]["bars"][0]["open_usd"], 7262.61)


if __name__ == "__main__":
    unittest.main()
