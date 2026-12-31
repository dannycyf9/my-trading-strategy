"""Pulse M1 contract against temporary stores, a fixed ET clock and offline feeds."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import io
import json
from pathlib import Path
import queue
import sqlite3
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pulse_drawings_store as storage
from pulse_view_hub import PulseViewHub, capabilities
import shared_heatmap_cache as shc
import spx_pulse_desk as desk

DAY = "2026-12-15"
OLD = "2026-12-14"
T = datetime(2026, 12, 15, 15, tzinfo=timezone.utc)  # 10:00 ET
NOW = T + timedelta(minutes=30)
LOCAL = "127.0.0.1"
REMOTE = "192.0.2.5"


def at(seconds):
    return (T + timedelta(seconds=seconds)).isoformat()


def bar(seconds, price):
    return dict(time=int(T.timestamp()) + seconds, open=price, high=price, low=price, close=price)


def order(seconds, receipt, **kw):
    return dict(occurred_at=at(seconds), received_at=at(receipt), aggregate_id=str(seconds),
                contract_symbol="SPXW261215C06950000", premium_usd=12000, contracts=10,
                side="ASK", has_sweep=True, **kw)


def event(seconds):
    return dict(event_id=f"ign-{seconds}", ticker="SPX", level=2, ts_ms=int((T.timestamp() + seconds) * 1000))


class HubTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.s = desk.PulseDeskService(db_path=self.root / "desk.sqlite3", now_fn=lambda: NOW)
        self.addCleanup(self.s.store.close)
        self.s.forecast_root = self.root / "research"
        self.s.session_date_et = self.s._live_session_date = DAY
        self.s.client = Mock()
        self.s.switch_context = Mock(side_effect=AssertionError("context write"))
        self.s._poll_single_gex = Mock(side_effect=AssertionError("GEX poll"))
        self.s.get_heatmap = Mock(side_effect=AssertionError("legacy heatmap"))
        self.hub = PulseViewHub(self.s)
        self.handler = desk.make_http_handler(self.s)

    def tearDown(self):
        self.assertEqual(self.s.client.mock_calls, [])
        self.s.switch_context.assert_not_called()
        self.s._poll_single_gex.assert_not_called()
        self.s.get_heatmap.assert_not_called()

    def request(self, path, method="GET", obj=None, address=LOCAL, handler=None):
        raw = obj if isinstance(obj, bytes) else json.dumps(obj, ensure_ascii=False).encode()
        h = object.__new__(handler or self.handler)
        h.path, h.command, h.client_address = path, method, (address, 4321)
        h.headers = {"Content-Length": str(len(raw)), "X-Forwarded-For": LOCAL}
        h.rfile, h.wfile = io.BytesIO(raw), io.BytesIO()
        h.send_response, h.send_header, h.end_headers = Mock(), Mock(), Mock()
        getattr(h, "do_" + method)()
        status = h.send_response.call_args.args[0]
        data = h.wfile.getvalue()
        if path.startswith("/api/") or status != 200:
            data = json.loads(data)
            if status >= 400:
                self.assertFalse(data["ok"])
                self.assertTrue(data["code"] and data["error"])
        return status, data

    def test_parallel_views_open_t3_no_context_or_subscriptions(self):
        self.s.t3_book = Mock()
        self.s.t3_book.open_position.return_value = dict(ticker="SPX", session_date_et=DAY)
        for tk, px in (("NVDA", 145), ("SPX", 6950)):
            self.s.ingest_index_price(tk, px, NOW, now_utc=NOW)
        with ThreadPoolExecutor(max_workers=6) as pool:
            symbols = ["SPX", "NVDA"] * 10
            results = pool.map(lambda tk: self.request(f"/api/v2/view?ticker={tk}&date={DAY}"), symbols)
            for tk, (code, view) in zip(symbols, results):
                self.assertEqual((code, view["ticker"]), (200, tk))
                self.assertEqual(view["bars_1m"][0]["close"], 145 if tk == "NVDA" else 6950)
                self.assertEqual(view["panel_timestamps"]["bars"]["status"], "LIVE")
                self.assertEqual(view["ws_status"]["active_ticker"], tk)
        self.assertEqual((self.s.ticker, self.s.session_date_et), ("SPX", DAY))
        self.assertIsNone(self.s.ignition)
        self.assertEqual(self.s._sse_clients, [])
        self.assertFalse((self.root / "pulse_workspace.sqlite3").exists())

    def test_causal_bucket_and_late_publication(self):
        self.s.gex_live = dict(ticker="SPX", bucket_start=at(0), available_at=at(310),
                               summary={"total_gex_usd": 200})
        data = dict(ticker="SPX", bucket_at=at(0), spot_usd=6950,
                    cells=[dict(expiration=DAY, strike_usd=6950, net_usd=200),
                           dict(expiration="2026-12-16", strike_usd=6960, net_usd=100)])
        db = self.root / "shared_heatmap_cache.sqlite3"
        self.assertTrue(shc.put_completed_snapshot("SPX", {"data": data}, T + timedelta(seconds=310),
                                                   source="test", db_path=db))
        for sec, visible in ((299, False), (300, False), (309, False), (310, True)):
            with self.subTest(sec=sec):
                view = self.hub.build_view("SPX", DAY, "5m", at(sec))
                grid = self.hub.get_heatmap_readonly("SPX", DAY, "gex", at(sec))
                self.assertEqual(grid["available"], visible)
                self.assertEqual(view["gex_live"] is not None, visible)
                self.assertEqual(view["panel_timestamps"]["gex"]["status"], "HISTORICAL" if visible else "MISSING")
                if visible:
                    self.assertIsNone(grid["rows"][0]["cells"][0]["net_usd"])
                    self.assertEqual(grid["rows"][0]["cells"][1]["net_usd"], 100)
                else:
                    self.assertEqual(grid["source"], "historical_missing")
                    self.assertIsNone(view["gex_diag"])
        self.assertFalse(self.hub.get_heatmap_readonly("SPY", DAY, "gex")["available"])
        self.assertFalse(self.hub.get_heatmap_readonly("SPX", OLD, "gex")["available"])

    def test_replay_uses_earlier_archive_not_latest_or_mismatched_gex(self):
        self.s.gex_live = dict(snapshot_at=at(0), ticker="SPY", received_at=at(1))
        with closing(desk.ra.ResearchArchive(self.s.forecast_root)) as archive:
            archive.append_records([
                dict(dataset="pulse_gex_live", record_key=f"gex:{sec}", ticker="SPX", session_date_et=DAY,
                     event_at_utc=at(sec), received_at_utc=at(sec + 10), metadata={"received_at_known": True},
                     payload={"data": dict(ticker="SPX", snapshot_at=at(sec), spot_usd=6900 + sec)})
                for sec in (0, 60)
            ])
        self.assertIsNone(self.hub.build_view("SPX", DAY, "1m", at(9))["gex_live"])
        self.assertEqual(self.hub.build_view("SPX", DAY, "1m", at(69))["gex_live"]["spot_usd"], 6900)
        self.assertEqual(self.hub.build_view("SPX", DAY, "1m", at(70))["gex_live"]["spot_usd"], 6960)
        # Cache hit on same archive fingerprint; auto-invalidates when a new shard is appended
        with patch.object(desk.ra.ResearchArchive, "read_latest_records", side_effect=AssertionError("should hit cache")):
            self.assertEqual(self.hub.build_view("SPX", DAY, "1m", at(70))["gex_live"]["spot_usd"], 6960)
        with closing(desk.ra.ResearchArchive(self.s.forecast_root)) as archive:
            archive.append_records([
                dict(dataset="pulse_gex_live", record_key="gex:120", ticker="SPX", session_date_et=DAY,
                     event_at_utc=at(120), received_at_utc=at(130), metadata={"received_at_known": True},
                     payload={"data": dict(ticker="SPX", snapshot_at=at(120), spot_usd=7020)})
            ])
        self.assertEqual(self.hub.build_view("SPX", DAY, "1m", at(130))["gex_live"]["spot_usd"], 7020)

    def test_cutoff_across_bars_orders_ignition_radar_and_derived_fields(self):
        self.s.bars_1m = [bar(0, 6900), bar(60, 6901), bar(120, 9999)]
        self.s.store.save_bars_1d("SPX", [dict(bar(0, 6890), time=OLD), dict(bar(0, 9999), time=DAY)])
        self.s.bars_1d = [dict(bar(0, 9999), time=OLD)]
        self.s.flow_bars_1m = [dict(time=int(T.timestamp()), call_premium_usd=99999)]
        self.s.spot, self.s._last_spot_ts = 9999, NOW
        self.s.latest_pulse = {"ts_ms": event(500)["ts_ms"], "spot": 9999}
        self.s.radar = SimpleNamespace(day=DAY, latest=dict(as_of=at(500), spot=9999))
        self.s.cached_flow_orders = [order(15, 20), order(16, 200), order(17, 20, available_at=at(121)),
                                     order(18, 20, ticker="NVDA"), order(200, 201), order(-86400, 2)]
        for seconds in (120, 121):
            e = event(seconds)
            self.s.store.save_event(e["event_id"], DAY, "IGNITION", e["ts_ms"], e)
        view = self.hub.build_view("SPX", DAY, "1m", at(120))
        self.assertEqual(view["spot"], 6901)
        self.assertEqual(view["bars_5m"], [])
        self.assertEqual(view["bars_15m"], [])
        self.assertEqual(len(view["bars_1d"]), 1)
        self.assertEqual(view["prev_close"], 6890)
        # v23.11 read-only extensions stay causally attached without outbound calls
        self.assertIn("rth_regime", view)
        self.assertIn("sh2_events", view)
        self.assertIn("amt_boxes", view["ict"])
        self.assertIn("cisds", view["ict"])
        self.assertIn("nano_q", view["qt_context"])
        self.assertIn("r13_verdict", view["qt_context"])
        self.assertEqual(view["vwap"]["anchor"], "RTH_0930")
        self.assertEqual(view["flow_cum_1m"][0]["cum_net_cp"], 12000)
        self.assertEqual(view["flow_badge"]["order_count"], 1)
        self.assertEqual(view["ignitions"], [event(120)])
        self.assertIsNone(view["radar"])
        self.assertNotIn("9999", json.dumps(view))
        self.assertIsNone(self.hub.build_view("NVDA", DAY, "1m", at(120))["ignitions"])
        self.assertIsNone(self.hub.build_view("SPX", "2026-12-13", "1m")["ignitions"])
        self.assertEqual(self.hub.build_flow_overview("SPX", DAY, at(120))["raw_count"], 1)
        self.assertEqual(self.hub.build_view("SPX", DAY, "5m", at(120))["panel_timestamps"]["bars"],
                         {"status": "MISSING", "as_of": None})
        self.assertEqual(self.hub.build_flow_overview("SPX", DAY, at(10))["status"], "MISSING")

    def test_radar_archive_uses_available_time_and_spx_only(self):
        from tests.test_spx_radar import tick, pair

        root = self.s.forecast_root
        root.mkdir()
        clock = T - timedelta(seconds=1)
        worker = desk.radar_store.RadarWorker(root / desk.radar_store.DB_NAME, DAY, clock=lambda: clock, start=False)
        self.addCleanup(worker.close)
        worker.ingest(tick(clock))
        for quote in pair(clock).values():
            worker.ingest(quote)
        clock = T + timedelta(seconds=1)
        worker.step()
        self.s.radar = worker
        self.assertIsNone(self.hub.build_view("SPX", DAY, "1m", at(0))["radar"])
        view = self.hub.build_view("SPX", DAY, "1m", at(1))
        self.assertEqual(view["radar"]["rolling"]["anchor_spot"], 6940)
        self.assertEqual(view["panel_timestamps"]["radar"]["status"], "HISTORICAL")
        self.assertIsNone(self.hub.build_view("NVDA", DAY, "1m", at(1))["radar"])

    def test_early_heatmap_replay_not_limited_to_recent_buckets(self):
        db = self.root / "shared_heatmap_cache.sqlite3"
        for i in range(12):
            start = 300 * (i - 5)
            data = dict(ticker="SPX", bucket_at=at(start), spot_usd=6950,
                        cells=[dict(expiration=DAY, strike_usd=6950, net_usd=i)])
            self.assertTrue(shc.put_completed_snapshot("SPX", {"data": data},
                T + timedelta(seconds=start + 310), source="test", db_path=db))
        grid = self.hub.get_heatmap_readonly("SPX", DAY, "gex", at(-890))
        self.assertEqual(grid["rows"][0]["cells"][0]["net_usd"], 1)

    def test_historical_routes_no_live_fallback_even_with_force(self):
        self.s._manual_historical = True
        self.s.gex_live = dict(snapshot_at=at(0), ticker="SPX")
        self.s.spot, self.s._last_spot_ts = 9999, NOW
        self.s.store.save_hist_flow_orders(OLD, [order(-86400, -86395), order(-86399, -86300)])
        self.s.store.save_bars_1m(OLD, [bar(-86400, 6800)])
        self.s._heatmap_cache[("SPX", "gex", DAY)] = (1, dict(available=True, rows=[1], bucket_at=at(0)))
        params = f"?date={OLD}&ticker=SPX&as_of={OLD}T15:01:00Z"
        with patch.object(desk, "NightwatchClient", side_effect=AssertionError("REST client")):
            code, view = self.request("/api/v2/view" + params)
            self.assertEqual((code, view["spot"]), (200, 6800))
            self.assertIsNone(view["gex_live"])
            self.assertIsNone(view["quota_remaining"])
            self.assertFalse(view["watchlist_spots"])
            code, ov = self.request("/api/v2/flow-overview" + params + "&only_sweep=1&right=C&direction=BUY")
            self.assertEqual((code, ov["filtered_count"], ov["session_date_et"]), (200, 1, OLD))
            self.assertEqual(ov["causal_cutoff_iso"], f"{OLD}T15:01:00Z")
            for m in ("vex", "gex"):
                code, grid = self.request("/api/v2/heatmap" + params + "&force=1&metric=" + m)
                self.assertEqual((code, grid["source"]), (200, "historical_missing"))
        self.assertTrue(self.hub.get_heatmap_readonly("SPX", DAY, "gex")["available"])
        self.assertFalse(self.hub.get_heatmap_readonly("SPX", DAY, "gex", at(500))["available"])

    def test_live_matrix_receipt_and_metric_isolation(self):
        raw = dict(ticker="SPX", expirations=[DAY], strikes_usd=[[6950]], net_usd=[[-55]])
        self.assertTrue(shc.put_live_matrix("SPX", "vex", DAY, raw, NOW, db_path=self.root / "shared_heatmap_cache.sqlite3"))
        self.assertFalse(self.hub.get_heatmap_readonly("SPX", DAY, "vex", at(1799))["available"])
        self.assertTrue(self.hub.get_heatmap_readonly("SPX", DAY, "vex", at(1800))["available"])
        self.assertFalse(self.hub.get_heatmap_readonly("SPX", DAY, "gex")["available"])

    def test_capabilities_and_remote_write_denial(self):
        for addr in (LOCAL, "::1", REMOTE):
            code, caps = self.request("/api/v2/capabilities", address=addr)
            self.assertEqual(code, 200)
            self.assertEqual(caps.pop("device_scope"), "remote_readonly" if addr == REMOTE else "desktop_local")
            self.assertEqual(list(caps.values()), [addr != REMOTE] * 3)
        for resource in ("drawings", "workspaces"):
            for method in ("PUT", "DELETE"):
                self.assertEqual(self.request("/api/v2/" + resource, method, b"{", REMOTE)[0], 403)
        self.assertFalse((self.root / "pulse_workspace.sqlite3").exists())
        handler = desk.make_http_handler(self.s, capability_policy=lambda ip: capabilities(ip, remote_drawings=True))
        caps = self.request("/api/v2/capabilities", address=REMOTE, handler=handler)[1]
        self.assertEqual(caps["device_scope"], "remote_writable")
        self.assertTrue(caps["can_write_drawings"])
        self.assertFalse(caps["can_write_workspaces"])

    def test_drawings_workspaces_crud_and_isolation(self):
        dr, ws = "/api/v2/drawings", "/api/v2/workspaces"
        for kind in storage.KINDS:
            payload = dict(id="dr", ticker="SPX", kind=kind, payload={"label": "早盘"})
            status, result = self.request(dr, "PUT", payload)
            self.assertEqual(status, 200)
            if kind == "fib_retracement":
                self.assertEqual(result["payload"]["levels"], [0, .236, .382, .5, .618, .786, 1])
        self.assertEqual(self.request(dr + "?ticker=NVDA")[1]["drawings"], [])
        self.assertEqual(self.request(dr, address=REMOTE)[1]["drawings"], [payload])
        self.assertEqual(self.request(dr + "?id=dr&ticker=NVDA", "DELETE")[0], 404)
        self.assertEqual(self.request(dr + "?id=dr&ticker=SPX", "DELETE")[0], 200)
        self.assertEqual(self.request(dr)[1]["drawings"], [])
        for name in ("原布局", "第二版"):
            item = dict(id="ws", device_kind="mobile", name=name, layout={"panes": [1, 2]})
            self.assertEqual(self.request(ws, "PUT", item)[0], 200)
        self.assertEqual(self.request(ws)[1]["workspaces"], [])
        self.assertEqual(self.request(ws + "?device_kind=mobile")[1]["workspaces"], [item])
        self.assertEqual(self.request(ws + "?id=ws", "DELETE")[0], 200)
        self.assertEqual(self.request(ws + "?id=ws", "DELETE")[0], 404)
        with closing(sqlite3.connect(self.root / "pulse_workspace.sqlite3")) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")

    def test_invalid_input_and_exact_utf8_limits(self):
        for q in ("ticker=spx", "ticker=", "ticker=ABCDEFG", "date=2026-02-30", "date=20261215",
                  "as_of=2026-12-15T15:00:00", "as_of=2026-12-15T15:30:01Z", "tf=3m", "tf=1m&tf=5m"):
            self.assertEqual(self.request("/api/v2/view?" + q)[0], 400, q)
        dr = dict(id="d", ticker="SPX", kind="text_note", payload={})
        ws = dict(id="w", name="test", device_kind="desktop", layout={})
        for obj in (b"{", [], dict(dr, ticker="SPX1"), dict(dr, kind=[]), dict(dr, kind="pencil"),
                    dict(dr, payload=["x"]), dict(dr, payload={"nested": ["<img src=x>"]}),
                    dict(dr, payload={"password": "x"}), dict(dr, payload={"x": float("nan")})):
            self.assertEqual(self.request("/api/v2/drawings", "PUT", obj)[0], 400)
        self.assertEqual(self.request("/api/v2/workspaces", "PUT", dict(ws, device_kind="tv"))[0], 400)
        for name, obj, field, limit in (("drawings", dr, "payload", 16384), ("workspaces", ws, "layout", 262144)):
            obj[field] = {"x": "a" * (limit - 8)}
            self.assertEqual(self.request("/api/v2/" + name, "PUT", obj)[0], 200)
            obj[field]["x"] += "超"
            self.assertEqual(self.request("/api/v2/" + name, "PUT", obj)[0], 400)
        with patch.object(self.s.store, "load_bars_1m", side_effect=sqlite3.OperationalError("private path")):
            code, data = self.request("/api/v2/view")
            self.assertEqual(code, 503)
            self.assertNotIn("private path", json.dumps(data))

    def test_stream_coalesces_and_releases_each_queue(self):
        queues = []
        factory = queue.Queue

        def capture(**kw):
            queues.append(factory(**kw))
            return queues[-1]

        with patch("pulse_view_hub.queue.Queue", side_effect=capture), patch("pulse_view_hub.time.sleep") as sleep:
            with closing(self.hub.stream_topic("SPX", DAY, "1m", 1)) as stream, \
                    closing(self.hub.stream_topic("NVDA", DAY, "1m", 5000)) as other:
                self.assertEqual(next(stream)[0], "snapshot")
                self.assertEqual(next(other)[0], "snapshot")
                for i in range(50):
                    self.s.ingest_index_price("SPX", 6900 + i, NOW, now_utc=NOW)
                self.s.ingest_flow_trade(order(1799, 1800), now_utc=NOW)
                self.s.gex_live = dict(snapshot_at=at(1790), ticker="SPX", summary={"total_gex_usd": 50})
                self.s.radar = SimpleNamespace(day=DAY, latest={"as_of": at(1800), "status": "OK"})
                self.s.ignition = SimpleNamespace(day=DAY, events=[event(1795), event(1800)])
                name, tick = next(stream)
                self.assertEqual((name, tick["bar"]["close"]), ("bar_tick", 6949))
                sleep.assert_called_once_with(.1)
                self.assertTrue(all(0 < q.maxsize <= 64 for q in queues))
                self.assertGreater(queues[0].qsize(), 0)
                self.assertEqual(next(other)[0], "status_patch")
                sleep.assert_called_with(2)
                names = [next(stream)[0] for _ in range(6)]
                self.assertCountEqual(names, ["flow_patch", "gex_patch", "radar_patch", "ignition_event",
                                              "ignition_event", "status_patch"])
                self.assertEqual(next(stream)[0], "status_patch")
                self.s.ingest_index_price("SPX", 6951, NOW, now_utc=NOW)
                self.assertEqual(next(stream)[0], "bar_tick")
            self.assertEqual(len(queues), 2)
            self.assertTrue(all(q.empty() for q in queues))
            self.assertIsNone(stream.gi_frame)

    def test_sse_http_disconnect(self):
        h = object.__new__(self.handler)
        h.path, h.client_address = "/api/v2/stream?throttle_ms=100", (LOCAL, 42)
        h.send_response, h.send_header, h.end_headers = Mock(), Mock(), Mock()
        h.wfile = Mock()
        h.wfile.write.side_effect = BrokenPipeError()
        h.do_GET()
        h.send_response.assert_called_once_with(200)
        self.assertTrue(h.wfile.write.call_args.args[0].startswith(b"event: snapshot\ndata: {"))
        self.assertTrue(h.close_connection)
        self.assertEqual(self.request("/api/v2/stream?tf=x")[0], 400)

    def test_loopback_v2_http(self):
        with ThreadingHTTPServer((LOCAL, 0), self.handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
            thread.start()
            try:
                with closing(HTTPConnection(*server.server_address, timeout=3)) as client:
                    client.request("GET", "/api/v2/capabilities")
                    self.assertEqual(json.load(client.getresponse())["device_scope"], "desktop_local")
                    client.request("PUT", "/api/v2/drawings", json.dumps(
                        dict(id="x", ticker="SPX", kind="ray", payload={})))
                    self.assertTrue(json.load(client.getresponse())["ok"])
                    client.request("GET", "/api/v2/drawings?ticker=SPX")
                    self.assertEqual(json.load(client.getresponse())["drawings"][0]["id"], "x")
                    client.request("GET", "/api/v2/stream?ticker=NVDA&throttle_ms=100")
                    with client.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        self.assertEqual(response.readline(), b"event: snapshot\n")
                        self.assertEqual(json.loads(response.readline()[6:])["ticker"], "NVDA")
                        self.assertEqual(response.readline(), b"\n")
                        self.assertEqual(response.readline(), b"event: status_patch\n")
            finally:
                server.shutdown()
                thread.join(2)

    def test_app_assets_missing_and_traversal(self):
        dist = self.root / "dist"
        with patch.object(desk, "APP_DIST_DIR", dist):
            self.assertEqual(self.request("/app/")[1]["code"], "APP_NOT_BUILT")
            dist.mkdir()
            (dist / "index.html").write_bytes(b"index")
            (dist / "main.js").write_bytes(b"script")
            (dist / "escape").symlink_to(self.s.store.path)
            self.assertEqual(self.request("/app/"), (200, b"index"))
            self.assertEqual(self.request("/app/main.js?hash=1"), (200, b"script"))
            for rel in ("../desk.sqlite3", "%2e%2e%2Fdesk.sqlite3", "..%5Cdesk.sqlite3",
                        "..\\desk.sqlite3", "%2Fetc/passwd", "escape", "%00", "absent"):
                self.assertIn(self.request("/app/" + rel)[0], (403, 404))

    def test_heatmap_echoes_causal_cutoff_and_volatility_readonly(self):
        utc_iso = lambda s: (T + timedelta(seconds=s)).isoformat().replace("+00:00", "Z")
        # Empty vol cache returns MISSING with cutoff echoed
        code, miss_vol = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={utc_iso(300)}")
        self.assertEqual(code, 200)
        self.assertFalse(miss_vol["available"])
        self.assertEqual(miss_vol["status"], "MISSING")
        self.assertEqual(miss_vol["causal_cutoff_iso"], utc_iso(300))
        self.assertIsNone(miss_vol["iv_rank"])

        # Seed local vol cache published at +310s
        self.s.store.save_vol_cache("SPX", DAY, {
            "ticker": "SPX",
            "received_at_utc": utc_iso(310),
            "iv_rank": {"iv_rank": 44.5},
            "stats": {"iv30_pct": 16.1, "rv20": 13.4},
            "term_structure": [{"tenor": "0DTE", "iv_pct": 17.5}],
            "notices": [],
        })
        code, pre = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={utc_iso(309)}")
        self.assertEqual(code, 200)
        self.assertFalse(pre["available"])
        self.assertEqual(pre["status"], "MISSING")
        self.assertEqual(pre["causal_cutoff_iso"], utc_iso(309))

        code, hit = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={utc_iso(310)}")
        self.assertEqual(code, 200)
        self.assertTrue(hit["available"])
        self.assertEqual(hit["status"], "HISTORICAL")
        self.assertEqual(hit["iv_rank"]["iv_rank"], 44.5)
        self.assertEqual(hit["as_of"], utc_iso(310))
        self.assertEqual(hit["causal_cutoff_iso"], utc_iso(310))

        # Rewind returns MISSING again
        code, rew = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={utc_iso(300)}")
        self.assertEqual(code, 200)
        self.assertFalse(rew["available"])
        self.assertEqual(rew["status"], "MISSING")

        # Heatmap miss also echoes causal_cutoff_iso
        code, hm_miss = self.request(f"/api/v2/heatmap?ticker=SPX&date={DAY}&metric=gex&as_of={utc_iso(309)}")
        self.assertEqual(code, 200)
        self.assertFalse(hm_miss["available"])
        self.assertEqual(hm_miss["causal_cutoff_iso"], utc_iso(309))

    def test_volatility_r1_strict_local_receipt_counterexamples(self):
        # Codex R1 table: cutoff 2026-12-15T15:10:00Z (10:10 ET)
        cutoff = "2026-12-15T15:10:00Z"
        cases = [
            ("only_received_ok", {"received_at_utc": "2026-12-15T15:10:00Z"}, True, "2026-12-15T15:10:00Z"),
            ("only_received_prev_et_day", {"received_at_utc": "2026-12-15T04:59:59Z"}, False, None),
            ("published_before_received_after", {
                "published_at": "2026-12-15T15:00:00Z",
                "received_at_utc": "2026-12-15T15:10:01Z",
            }, False, None),
            ("only_published_no_receipt", {"published_at": "2026-12-15T15:00:00Z"}, False, None),
            ("available_ok_but_received_prev_et_day", {
                "available_at": "2026-12-15T15:00:00Z",
                "received_at_utc": "2026-12-15T04:59:59Z",
            }, False, None),
            ("published_before_received_at_cutoff_echoes_receipt", {
                "published_at": "2026-12-15T15:00:00Z",
                "received_at_utc": "2026-12-15T15:10:00Z",
            }, True, "2026-12-15T15:10:00Z"),
            ("embedded_ticker_mismatch", {
                "ticker": "QQQ",
                "received_at_utc": "2026-12-15T15:10:00Z",
            }, False, None),
            ("embedded_session_date_mismatch", {
                "session_date_et": "2026-12-14",
                "received_at_utc": "2026-12-15T15:10:00Z",
            }, False, None),
            ("secondary_local_receipt_after_cutoff", {
                "received_at_utc": "2026-12-15T15:05:00Z",
                "fetched_at_utc": "2026-12-15T15:10:01Z",
            }, False, None),
        ]
        for name, extra, expect_ok, expect_asof in cases:
            with self.subTest(case=name):
                payload = {"iv_rank": {"iv_rank": 44.5}, **extra}
                self.s.store.save_vol_cache("SPX", DAY, payload)
                code, res = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={cutoff}")
                self.assertEqual(code, 200)
                self.assertEqual(res["available"], expect_ok)
                self.assertEqual(res["causal_cutoff_iso"], cutoff)
                if expect_ok:
                    self.assertEqual(res["status"], "HISTORICAL")
                    self.assertEqual(res["as_of"], expect_asof)
                    self.assertEqual(res["iv_rank"]["iv_rank"], 44.5)
                else:
                    self.assertEqual(res["status"], "MISSING")
                    self.assertIsNone(res["as_of"])
                    self.assertIsNone(res["iv_rank"])

        # All-empty cached error row must report MISSING even with valid receipt timestamp
        self.s.store.save_vol_cache("SPX", DAY, {
            "ticker": "SPX",
            "iv_rank": None,
            "stats": None,
            "term_structure": [],
            "notices": ["iv_rank: Nightwatch network error"],
            "received_at_utc": cutoff,
        })
        code, empty_res = self.request(f"/api/v2/volatility?ticker=SPX&date={DAY}&as_of={cutoff}")
        self.assertEqual(code, 200)
        self.assertFalse(empty_res["available"])
        self.assertEqual(empty_res["status"], "MISSING")
        self.assertIsNone(empty_res["as_of"])
        self.assertIsNone(empty_res["iv_rank"])

    def test_tauri_loopback_cors_and_remote_rejection(self):
        def call(path, method, addr, origin):
            h = object.__new__(self.handler)
            h.path, h.command, h.client_address = path, method, (addr, 4321)
            h.headers = {"Origin": origin, "Content-Length": "0"}
            h.rfile, h.wfile = io.BytesIO(b""), io.BytesIO()
            sent_headers = {}
            h.send_response = Mock()
            h.send_header = Mock(side_effect=lambda k, v: sent_headers.__setitem__(k, v))
            h.end_headers = Mock()
            getattr(h, "do_" + method)()
            return h.send_response.call_args.args[0], sent_headers

        # Loopback + tauri://localhost allowed
        code, hdrs = call("/api/v2/drawings", "OPTIONS", LOCAL, "tauri://localhost")
        self.assertEqual(code, 204)
        self.assertEqual(hdrs.get("Access-Control-Allow-Origin"), "tauri://localhost")
        self.assertIn("PUT", hdrs.get("Access-Control-Allow-Methods", ""))

        code, hdrs = call("/api/v2/capabilities", "GET", LOCAL, "tauri://localhost")
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("Access-Control-Allow-Origin"), "tauri://localhost")

        # Loopback + arbitrary remote origin denied
        code, hdrs = call("/api/v2/drawings", "OPTIONS", LOCAL, "https://evil.example")
        self.assertEqual(code, 403)
        self.assertNotIn("Access-Control-Allow-Origin", hdrs)

        code, hdrs = call("/api/v2/capabilities", "GET", LOCAL, "https://evil.example")
        self.assertEqual(code, 200)
        self.assertNotIn("Access-Control-Allow-Origin", hdrs)

        # Remote peer + tauri://localhost denied
        code, hdrs = call("/api/v2/drawings", "OPTIONS", REMOTE, "tauri://localhost")
        self.assertEqual(code, 403)
        self.assertNotIn("Access-Control-Allow-Origin", hdrs)

        code, hdrs = call("/api/v2/capabilities", "GET", REMOTE, "tauri://localhost")
        self.assertEqual(code, 200)
        self.assertNotIn("Access-Control-Allow-Origin", hdrs)

    def test_tailscale_proxy_headers_force_remote_readonly_and_remote_v2_only(self):
        def call_with(handler_cls, path, method="GET", address=LOCAL, headers=None, body=b""):
            h = object.__new__(handler_cls)
            h.path, h.client_address = path, (address, 42)
            h.headers = {"Content-Length": str(len(body)), **(headers or {})}
            h.rfile, h.wfile = io.BytesIO(body), io.BytesIO()
            sent_headers = {}
            h.send_response = Mock()
            h.send_header = lambda k, v: sent_headers.__setitem__(k, v)
            h.end_headers = Mock()
            getattr(h, "do_" + method)()
            raw = h.wfile.getvalue()
            payload = json.loads(raw.decode("utf-8")) if raw else None
            return h.send_response.call_args.args[0], sent_headers, payload

        # Direct loopback (no proxy headers) stays desktop_local
        code, _, caps = call_with(self.handler, "/api/v2/capabilities")
        self.assertEqual(code, 200)
        self.assertEqual(caps["device_scope"], "desktop_local")
        self.assertTrue(caps["can_write_drawings"])

        code, _, _ = call_with(self.handler, "/api/state")
        self.assertEqual(code, 200)

        code, _, _ = call_with(
            self.handler,
            "/api/v2/drawings",
            "PUT",
            body=json.dumps(dict(id="local1", ticker="SPX", kind="ray", payload={})).encode("utf-8"),
        )
        self.assertEqual(code, 200)

        # Loopback WITH Tailscale / non-loopback proxy headers forces remote_readonly and denies CORS
        for proxy_hdrs in (
            {"Tailscale-User-Login": "friend@example.com"},
            {"Tailscale-User-Name": "Friend"},
            {"X-Forwarded-For": "100.89.235.124, 127.0.0.1"},
            {"X-Real-IP": "100.89.235.124"},
        ):
            code, _, caps = call_with(self.handler, "/api/v2/capabilities", headers=proxy_hdrs)
            self.assertEqual(code, 200)
            self.assertEqual(caps["device_scope"], "remote_readonly")
            self.assertFalse(caps["can_write_drawings"])
            self.assertFalse(caps["can_write_workspaces"])

            code, _, err = call_with(
                self.handler,
                "/api/v2/drawings",
                "PUT",
                headers=proxy_hdrs,
                body=json.dumps(dict(id="p1", ticker="SPX", kind="ray", payload={})).encode("utf-8"),
            )
            self.assertEqual(code, 403)
            self.assertEqual(err["code"], "READ_ONLY")

            code, hdrs, _ = call_with(
                self.handler,
                "/api/v2/drawings",
                "OPTIONS",
                headers={**proxy_hdrs, "Origin": "tauri://localhost"},
            )
            self.assertEqual(code, 403)
            self.assertNotIn("Access-Control-Allow-Origin", hdrs)

        # With remote_v2_only=True, legacy / REST-spending routes are blocked for remote/proxied peers
        locked_handler = desk.make_http_handler(self.s, remote_v2_only=True)
        proxy_hdr = {"Tailscale-User-Login": "friend@example.com"}

        # Even bare loopback X-Forwarded-For is treated as proxied when remote_v2_only=True
        code, _, caps = call_with(locked_handler, "/api/v2/capabilities", headers={"X-Forwarded-For": "127.0.0.1"})
        self.assertEqual(code, 200)
        self.assertEqual(caps["device_scope"], "remote_readonly")

        # Root redirects to /app/
        code, hdrs, _ = call_with(locked_handler, "/", headers=proxy_hdr)
        self.assertEqual(code, 302)
        self.assertEqual(hdrs.get("Location"), "/app/")

        # Allowed read-only endpoints still work
        code, _, caps = call_with(locked_handler, "/api/v2/capabilities", headers=proxy_hdr)
        self.assertEqual(code, 200)
        self.assertEqual(caps["device_scope"], "remote_readonly")

        code, _, _ = call_with(locked_handler, f"/api/radar?date={DAY}", headers=proxy_hdr)
        self.assertNotEqual(code, 403)

        # Legacy GET and all POST endpoints are denied with 403 REMOTE_V2_ONLY
        for path in ("/api/volatility", "/api/heatmap", "/api/state", "/forecast"):
            code, _, err = call_with(locked_handler, path, headers=proxy_hdr)
            self.assertEqual(code, 403, path)
            self.assertEqual(err["code"], "REMOTE_V2_ONLY")

        for path in ("/api/context", "/api/demo/replay"):
            code, _, err = call_with(locked_handler, path, "POST", headers=proxy_hdr, body=b"{}")
            self.assertEqual(code, 403, path)
            self.assertEqual(err["code"], "REMOTE_V2_ONLY")

        # Direct local client still has full access even when remote_v2_only=True
        code, _, caps = call_with(locked_handler, "/api/v2/capabilities")
        self.assertEqual(code, 200)
        self.assertEqual(caps["device_scope"], "desktop_local")
        code, _, _ = call_with(locked_handler, "/api/state")
        self.assertEqual(code, 200)


if __name__ == "__main__":
    unittest.main()
