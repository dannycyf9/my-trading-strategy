"""M4 HTTP contract checks. Only the server socket is real; market data and stores are local fixtures."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlencode, urljoin, urlsplit

import shared_heatmap_cache as shc
import spx_pulse_desk as desk

DAY = "2026-12-15"
START = datetime(2026, 12, 15, 15, tzinfo=timezone.utc)  # 10:00 ET
DIST = Path(__file__).resolve().parents[1] / "pulse-desktop" / "dist"
FIB = {
    "id": "drw_m4", "ticker": "SPX", "kind": "fib_retracement",
    "payload": {
        "points": [{"time": int(START.timestamp()), "price": 6920.25},
                   {"time": int(START.timestamp()) + 60, "price": 6980.75}],
        "hidden_levels": [0.5], "color": "#60a5fa", "label": "早盘回撤",
    },
}


def stamp(offset):
    return (START + timedelta(seconds=offset)).isoformat().replace("+00:00", "Z")


class Assets(HTMLParser):
    def __init__(self):
        super().__init__()
        self.paths = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "script" and a.get("src"):
            self.paths.append(("js", a["src"]))
        elif tag == "link" and a.get("rel") == "modulepreload":
            self.paths.append(("js", a["href"]))
        elif tag == "link" and a.get("rel") == "stylesheet":
            self.paths.append(("css", a["href"]))


class ReplayE2E(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.now = START + timedelta(hours=1)
        self.service = desk.PulseDeskService(db_path=self.root / "desk.sqlite3", now_fn=lambda: self.now)
        self.addCleanup(self.service.store.close)
        self.service.forecast_root = self.root / "research"
        self.service.session_date_et = self.service._live_session_date = DAY
        self.client = self.service.client = Mock(monthly_remaining=50000)
        self.client.heatmap_snapshot_for.return_value = {}
        self.client.heatmap_live.return_value = {}
        self.service.switch_context = Mock(side_effect=AssertionError("global context switch"))
        self.service._poll_single_gex = Mock(side_effect=AssertionError("unexpected GEX poll"))
        guard = patch.object(desk, "NightwatchClient", side_effect=AssertionError("unexpected REST client"))
        self.constructor = guard.start()
        self.addCleanup(guard.stop)
        self.server = self.start_server(desk.make_http_handler(self.service))

    def tearDown(self):
        self.constructor.assert_not_called()
        self.service.switch_context.assert_not_called()
        self.service._poll_single_gex.assert_not_called()
        self.assertEqual([str(call) for call in self.client.mock_calls], [], "unexpected outbound REST attempt")

    def start_server(self, handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        thread = Thread(target=server.serve_forever, args=(.02,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        return server

    def request(self, path, *, body=None, status=200, server=None):
        with closing(HTTPConnection(*(server or self.server).server_address, timeout=5)) as conn:
            headers = {"X-Forwarded-For": "127.0.0.1"}
            if body is not None:
                headers["Content-Type"] = "application/json"
                body = json.dumps(body, ensure_ascii=False).encode()
            conn.request("GET" if body is None else "PUT", path, body, headers)
            with conn.getresponse() as resp:
                data = resp.read()
                self.assertEqual(resp.status, status, path)
                mime = resp.headers.get_content_type()
                if path.startswith("/api/"):
                    self.assertEqual(mime, "application/json")
                    return json.loads(data)
                return mime, data

    def test_built_app_and_linked_assets(self):
        if not DIST.exists():
            self.skipTest("pulse-desktop/dist has not been built")
        dist = shutil.copytree(DIST, self.root / "dist")
        with patch.object(desk, "APP_DIST_DIR", dist):
            mime, html = self.request("/app/")
            self.assertEqual(mime, "text/html")
            self.assertEqual(html, (dist / "index.html").read_bytes())
            parser = Assets()
            parser.feed(html.decode())
            self.assertEqual({kind for kind, _ in parser.paths}, {"css", "js"})
            for kind, ref in parser.paths:
                asset = urlsplit(urljoin("/app/", ref))
                self.assertFalse(asset.netloc or asset.scheme)
                self.assertTrue(asset.path.startswith("/app/"))
                local = (dist / asset.path.removeprefix("/app/")).resolve()
                self.assertTrue(local.is_relative_to(dist.resolve()))
                mime, content = self.request(asset.path)
                self.assertIn("javascript" if kind == "js" else "text/css", mime)
                self.assertTrue(content)
                self.assertEqual(content, local.read_bytes())

    def seed_replay(self):
        # The bucket closes at +300s but the market snapshot and first order arrive at +310s.
        self.service.gex_live = dict(ticker="SPX", bucket_start=stamp(0), available_at=stamp(310),
                                     summary={"total_gex_usd": 700})
        self.service.store.save_bars_1m(DAY, [
            dict(time=int(START.timestamp()) + 60 * i, open=6900+i, high=6900+i, low=6900+i, close=6900+i)
            for i in range(7)
        ])
        self.service.store.save_hist_flow_orders(DAY, [
            dict(aggregate_id=str(occurred), occurred_at=stamp(occurred), received_at=stamp(received),
                 premium_usd=premium, contracts=5, side="ASK", contract_symbol="SPXW261215C06950000")
            for occurred, received, premium in ((30, 310, 12000), (60, 311, 24000), (330, 331, 48000))
        ])
        for offset in (310, 311):
            ms = int(START.timestamp() + offset) * 1000
            self.service.store.save_event(str(ms), DAY, "IGNITION", ms, dict(ts_ms=ms, level=2, ticker="SPX"))
        db = self.root / "shared_heatmap_cache.sqlite3"
        for offset in (0, 300):
            data = dict(ticker="SPX", bucket_at=stamp(offset), spot_usd=6900,
                        cells=[dict(expiration=DAY, strike_usd=6900, net_usd=700+offset),
                               dict(expiration="2026-12-16", strike_usd=6910, net_usd=-90)])
            self.assertTrue(shc.put_completed_snapshot(
                "SPX", {"data": data}, START + timedelta(seconds=offset+310), source="m4", db_path=db))

    def triplet(self, offset):
        qs = urlencode(dict(ticker="SPX", date=DAY, as_of=stamp(offset)))
        view = self.request("/api/v2/view?tf=1m&" + qs)
        overview = self.request("/api/v2/flow-overview?window=all&" + qs)
        grid = self.request("/api/v2/heatmap?metric=gex&" + qs)
        for payload in (view, overview, grid):
            self.assertEqual((payload["ticker"], payload["session_date_et"]), ("SPX", DAY))
        self.assertEqual(view["causal_cutoff_iso"], stamp(offset))
        self.assertEqual(overview["causal_cutoff_iso"], stamp(offset))
        return view, overview, grid

    def test_replay_payloads_before_at_and_after_publication_then_rewind(self):
        self.seed_replay()
        for sec, count, premium in ((299, 0, None), (300, 0, None), (309, 0, None),
                                    (310, 1, 12000), (311, 2, 36000), (299, 0, None)):
            with self.subTest(sec=sec):
                view, overview, grid = self.triplet(sec)
                self.assertEqual(len(view["bars_1m"]), sec // 60)
                self.assertEqual(len(view["bars_5m"]), sec // 300)
                self.assertEqual(view["spot"], 6900 + sec // 60 - 1)
                self.assertEqual(overview["raw_count"], count)
                self.assertEqual(len(view["ignitions"] or []), count)
                self.assertEqual(grid["available"], sec >= 310)
                if not count:
                    self.assertEqual(grid["source"], "historical_missing")
                    self.assertEqual(grid["rows"], [])
                    self.assertIsNone(view["gex_live"])
                    self.assertIsNone(view["flow_summary"])
                    self.assertEqual(view["flow_cum_1m"], [])
                    for name in ("gex", "flow", "ignition"):
                        self.assertEqual(view["panel_timestamps"][name], {"status": "MISSING", "as_of": None})
                else:
                    self.assertEqual(overview["summary"]["total_usd"], premium)
                    self.assertEqual(view["flow_cum_1m"][-1]["cum_net_cp"], premium)
                    self.assertEqual(view["flow_badge"]["order_count"], count)
                    self.assertEqual(view["gex_live"]["summary"]["total_gex_usd"], 700)
                    self.assertEqual(grid["bucket_at"], stamp(0))
                    self.assertEqual(grid["rows"][1]["cells"][0]["net_usd"], 700)
                    self.assertIsNone(grid["rows"][0]["cells"][0]["net_usd"])

    def test_heatmap_echoes_shared_cutoff_on_miss_and_hit(self):
        self.seed_replay()
        for sec in (309, 310):
            with self.subTest(sec=sec):
                view, _, grid = self.triplet(sec)
                self.assertEqual(grid.get("causal_cutoff_iso"), view["causal_cutoff_iso"],
                                 "Heatmap must echo the replay cutoff separately from bucket_at")

    def test_fib_round_trip(self):
        self.assertEqual(self.request("/api/v2/capabilities")["device_scope"], "desktop_local")
        self.request("/api/v2/drawings", body=FIB)
        expected = {**FIB, "payload": {**FIB["payload"], "levels": [0, .236, .382, .5, .618, .786, 1]}}
        self.assertEqual(self.request("/api/v2/drawings?ticker=SPX"), {"ticker": "SPX", "drawings": [expected]})
        self.assertEqual(self.request("/api/v2/drawings?ticker=NVDA")["drawings"], [])

    def test_remote_denied_even_with_loopback_forwarded_header(self):
        class RemotePeer(desk.make_http_handler(self.service)):
            def setup(self):
                super().setup()
                self.client_address = ("192.0.2.42", self.client_address[1])

        remote = self.start_server(RemotePeer)
        self.assertEqual(self.request("/api/v2/capabilities", server=remote), dict(
            device_scope="remote_readonly", can_write_drawings=False, can_write_workspaces=False,
            can_mutate_context=False))
        workspace = dict(id="ws1", name="test", device_kind="mobile", layout={})
        for name, record in (("drawings", FIB), ("workspaces", workspace)):
            denied = self.request("/api/v2/" + name, server=remote, body=record, status=403)
            self.assertFalse(denied["ok"])
        self.assertFalse((self.root / "pulse_workspace.sqlite3").exists())

    def test_legacy_nontrading_days_and_prior_session_before_open(self):
        self.service._manual_historical = False
        for local in ("2026-12-25T11:00", "2026-12-27T11:00", "2026-12-28T08:59", "2026-12-28T09:29"):
            self.now = datetime.fromisoformat(local).replace(tzinfo=desk.ET)
            sessions = ["2026-12-24"]
            if self.now.date().isoformat() != "2026-12-28" or self.now.hour < 9:
                sessions.append(self.now.date().isoformat())
            for session in sessions:
                self.service.session_date_et = session
                for metric in ("gex", "vex"):
                    for force in (0, 1):
                        with self.subTest(local=local, session=session, metric=metric, force=force):
                            grid = self.request(f"/api/heatmap?ticker=SPX&metric={metric}&force={force}")
                            self.assertEqual(grid["source"], "historical_missing")

    def test_legacy_current_session_before_regular_open(self):
        # The service may already have rolled to Monday before the 09:30 ET regular open.
        self.service.session_date_et = "2026-12-28"
        self.service._manual_historical = False
        self.now = datetime(2026, 12, 28, 9, 29, 59, tzinfo=desk.ET)
        for metric in ("gex", "vex"):
            self.request(f"/api/heatmap?ticker=SPX&metric={metric}&force=1")
        # tearDown verifies zero paid calls, even if the handler returns a fallback grid.

    def test_legacy_history_cache_hit_and_finite_ttl(self):
        db = self.root / "shared_heatmap_cache.sqlite3"
        self.now = datetime(2026, 12, 28, 16, tzinfo=timezone.utc)
        self.service.session_date_et = day = "2026-12-24"
        self.service._manual_historical = True
        for metric in ("gex", "vex"):
            data = dict(ticker="SPX", metric=metric, expirations=[day], strikes_usd=[[6950]], net_usd=[[123]])
            self.assertTrue(shc.put_live_matrix("SPX", metric, day, data, self.now - timedelta(days=4), db_path=db))
            self.assertIsNone(shc.read_live_matrix("SPX", metric, day, self.now, db_path=db))
            self.assertEqual(shc.read_live_matrix("SPX", metric, day, self.now, max_age_sec=None, db_path=db), data)
            for force in (0, 1):
                grid = self.request(f"/api/heatmap?ticker=SPX&metric={metric}&force={force}")
                self.assertEqual((grid["source"], grid["metric"]), ("local_live_cache", metric))
                self.assertEqual(grid["rows"][0]["cells"][0]["net_usd"], 123)


if __name__ == "__main__":
    unittest.main()
