"""Offline ADR-023 fixtures. Prices are synthetic, never use the live state directory."""

import io
import json
import unittest
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
from urllib.parse import urlencode

import radar_review as rr
import radar_store as rs
import spx_radar as r
from spx_pulse_desk import PulseDeskService, make_http_handler
from tail_discord import add_radar_context
from tests.test_tail_delivery import build_tail_checkpoint_event, checkpoint

DAY = "2026-12-15"
T = r.et_minute(DAY, 575)
SECOND = timedelta(seconds=1)


def tick(t, price=6940):
    return {
        "domain": "index",
        "channel": "index-price",
        "ticker": "SPX",
        "active_ticker": "SPX",
        "session_date_et": DAY,
        "epoch": 1,
        "raw_price": price,
        "raw_ts": t.isoformat(),
        "received_at": t,
        "seen_at": t,
        "outer_mode": "live",
    }


def pair(t):
    return {
        side: dict(
            tick(t),
            domain="option_quote",
            symbol=f"SPXW261215{side}06940000",
            confirmed=True,
            bid=19.95,
            ask=20.05,
        )
        for side in "CP"
    }


class MathTests(unittest.TestCase):
    def test_reference(self):
        for a, s, lo, hi in [(6940.32, 0.1244, 6896.93, 6983.71), (6947.4, 0.155, 6893.28, 7001.52)]:
            b = r.band(a, s)
            self.assertEqual((round(b["lower"], 2), round(b["upper"], 2)), (lo, hi))
        pos = r.position(b, 6941.76)
        self.assertEqual(round(pos["position_pct"]), 45)
        self.assertEqual(round(pos["used_pct"]), 10)
        self.assertGreater(r.position(b, 7100)["used_pct"], 100)

    def test_variance_invariant(self):
        for clock in [r.PULSE, "ACT/365F", r.CLOCK]:
            sigma, src, dst = r.normalize_iv(24, "percent", clock, 240)
            self.assertAlmostEqual(sigma * sigma * dst, 0.24**2 * src)
            self.assertEqual(r.normalize_iv(sigma, "decimal", r.CLOCK, 240)[0], sigma)
        for a in [
            (0.3, "unknown", r.PULSE, 1),
            (0.3, "decimal", "unknown", 3),
            (float("inf"), "decimal", r.PULSE, 3),
            (0.3, "decimal", r.PULSE, 0),
        ]:
            with self.assertRaises(ValueError):
                r.normalize_iv(*a)

    def test_reject_bad_source_and_preserve_variance(self):
        f = r.surface(tick(T), pair(T), T)
        self.assertAlmostEqual(f["iv_raw"] ** 2 * f["tau_raw"], f["iv_clock"] ** 2 * f["tau_clock"])
        self.assertEqual(f["straddle_mid"], 40)
        self.assertNotEqual(f["halfwidth"], 40)
        for delta in [
            {"symbol": "SPX261215C06940000"},
            {"symbol": "SPXW261216C06940000"},
            {"confirmed": False},
            {"epoch": 2},
            {"outer_mode": "delayed"},
            {"raw_ts": T + SECOND},
            {"revision_at": T + SECOND},
            {"supplier_visible_at": T + SECOND},
            {"seen_at": T + SECOND},
            {"raw_ts": T - 3 * SECOND},
            {"bid": 22},
            {"ask": float("nan")},
            {"bid": 1},
        ]:
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                q = pair(T)
                q["C"].update(delta)
                r.surface(tick(T), q, T)
        for bad in [dict(tick(T), ticker="SPY"), tick(T - 16 * SECOND), tick(T - 61 * SECOND)]:
            with self.assertRaises(ValueError):
                r.surface(bad, pair(T), T)

    def test_calendar(self):
        self.assertEqual(T.hour, 14)
        self.assertEqual(r.et_minute("2026-07-07", 575).hour, 13)
        for day in ["2026-11-27", "2026-12-25", "2026-12-12"]:
            self.assertFalse(r.normal(day))

    def test_exact_edges_and_break_requires_same_epoch(self):
        t = T.timestamp()
        v = {"available_at": T.isoformat(), "upper": 101, "lower": 99}
        prices = [(t, t, 101)]
        bars = [
            (t + 62, t, 102, 101, 102, "A"),
            (t + 122, t + 60, 102, 101, 102, "A"),
            (t + 182, t + 120, 102, 100, 100, "A"),
        ]
        self.assertEqual([e["kind"] for e in r.events(v, prices, bars)], ["TOUCH", "BREAK", "RETURN"])
        for last in [(*bars[1][:-1], "B"), (*bars[1][:-2], 101, "A")]:
            self.assertEqual(len(r.events(v, prices, [bars[0], last])), 1)


class StoreTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / rs.DB_NAME
        self.now = T - SECOND
        self.worker = self.new_worker()

    def new_worker(self):
        w = rs.RadarWorker(self.path, DAY, clock=lambda: self.now, start=False)
        self.addCleanup(w.close)
        return w

    def feed(self):
        self.worker.ingest(tick(self.now))
        for ev in pair(self.now).values():
            self.worker.ingest(ev)

    def anchor(self):
        self.feed()
        self.now = T
        self.worker.step()
        return rs.read(self.path, DAY, T)

    def test_cut_and_future_perturbation(self):
        self.feed()
        self.now = T
        self.worker.ingest(tick(T, 9000))
        self.worker.step()
        prior = rs.read(self.path, DAY, T)
        self.assertEqual(prior["fixed"]["anchor_spot"], 6940)
        self.assertEqual(prior["spot"], 9000)
        self.assertEqual(prior["rolling"]["anchor_spot"], 6940)
        self.assertIsNone(rs.read(self.path, DAY, T - SECOND)["fixed"])
        self.now += SECOND
        self.worker.ingest(tick(self.now, 1000000))
        self.worker.step()
        self.assertEqual(rs.read(self.path, DAY, T), prior)
        self.assertNotEqual(rs.read(self.path, DAY, self.now)["spot"], prior["spot"])

    def test_restart_and_midday_missing(self):
        before = self.anchor()
        self.worker.close()
        self.now = r.et_minute(DAY, 730)
        w = self.new_worker()
        w.step()
        current = rs.read(self.path, DAY, self.now)
        self.assertTrue(current["midday_missing"])
        self.assertEqual(current["fixed"]["version_id"], before["fixed"]["version_id"])
        self.assertIsNone(current["rolling"])
        self.assertIsNone(current["spot"])
        self.assertEqual(rs.read(self.path, DAY, T), before)

    def test_manual_separate_and_stale(self):
        original = self.anchor()
        rs.manual(self.path, self.now)
        after = rs.read(self.path, DAY, T)
        self.assertIsNotNone(after["manual"])
        self.assertEqual(after["fixed"], original["fixed"])
        with self.assertRaises(ValueError):
            rs.manual(self.path, T + 3 * SECOND)

    def test_context_change_and_stale_ack(self):
        self.feed()
        self.worker.ingest({"domain": "control", "event_kind": "disconnected", "epoch": 2})
        self.feed()
        self.now = T
        self.worker.step()
        self.assertIsNone(rs.read(self.path, DAY, T)["fixed"])

    def test_breakout_and_gap(self):
        self.anchor()
        for minute in range(1, 5):
            for sec in range(60):
                self.now = T + (minute * 60 + sec) * SECOND
                if minute != 2 or sec != 5:
                    self.worker.ingest(tick(self.now, 7050))
                if sec % 5 == 0:
                    self.worker.step()
        self.now = T + 302 * SECOND
        self.worker.step()
        view = rs.read(self.path, DAY, self.now)["fixed"]
        self.assertEqual(view["verified_minutes"], 3)
        self.assertEqual([x["kind"] for x in view["events"]], ["TOUCH", "BREAK"])
        self.assertEqual(view["events"][-1]["available_at"], self.now.isoformat())

    def test_close_proxy_and_common_days(self):
        self.anchor()
        db = self.worker.db
        self.assertEqual(rr.summarize(rr.daily(db, DAY))["status"], "NO_COMMON_SAMPLE")
        for minute in (720, 930):
            self.now = r.et_minute(DAY, minute) - SECOND
            self.feed()
            self.now += SECOND
            self.worker.step()
        end = r.et_minute(DAY, 960)
        for i in range(60):
            self.now = end + (i - 60) * SECOND
            self.worker.ingest(tick(self.now))
        self.now = end + 2 * SECOND
        self.worker.step()
        report = rr.daily(db, DAY)
        self.assertEqual(rr.summarize(report)["common_days"], [DAY])
        self.assertEqual(
            [x["slot"] for x in report if x["mode"] == "rolling" and x["status"] == "OK"], ["15:30"]
        )
        db.execute(
            "DELETE FROM anchors WHERE mode='rolling' AND scheduled=?", (r.et_minute(DAY, 930).timestamp(),)
        )
        self.assertEqual(rr.summarize(rr.daily(db, DAY))["common_days"], [])

    def test_rolling_only_session_and_slot_expiry(self):
        self.now = r.et_minute(DAY, 600) - SECOND
        self.feed()
        self.now += SECOND
        self.worker.step()
        self.assertIsNone(self.worker.latest["fixed"])
        self.assertIsNotNone(self.worker.latest["rolling"])
        self.assertEqual(self.worker.latest["status"], "OK")
        self.now += timedelta(minutes=30)
        self.worker.step()
        self.assertIsNone(self.worker.latest["rolling"])
        self.assertEqual(self.worker.latest["status"], "UNAVAILABLE")

    def test_frozen_close_without_live_writer_exemption(self):
        self.anchor()
        svc = PulseDeskService(db_path=self.root / "desk.db", now_fn=lambda: self.now)
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        svc.radar = self.worker
        self.now += timedelta(seconds=4)
        self.assertEqual(svc.radar_now()["reason"], "WRITER_DELAY")
        self.now = r.et_minute(DAY, 980)
        self.worker.step()
        closed = svc.radar_now()
        self.assertEqual(closed["status"], "CLOSED")
        self.assertIsNone(closed["live_straddle"])
        self.assertIsNone(closed["fixed"]["position"])
        self.now = T
        self.assertEqual(svc.radar_now()["status"], "STALE")

    def test_integration(self):
        self.anchor()
        svc = PulseDeskService(db_path=self.root / "desk.db", now_fn=lambda: self.now)
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        svc.forecast_root = self.root
        svc.radar = self.worker
        self.assertEqual(svc.get_state()["radar"]["status"], "OK")
        svc.ticker = "NVDA"
        self.assertIsNone(svc.radar_now())

        def get(**qs):
            cls = make_http_handler(svc)
            h = object.__new__(cls)
            h.path = "/api/radar?" + urlencode(qs)
            h.wfile = io.BytesIO()
            h.send_response = Mock()
            h.send_header = Mock()
            h.end_headers = Mock()
            h.do_GET()
            return h.send_response.call_args.args[0], json.loads(h.wfile.getvalue())

        self.assertEqual(get(as_of=T.isoformat())[1]["fixed"]["straddle_mid"], 40)
        self.assertIsNone(get(as_of=(T - SECOND).isoformat())[1]["fixed"])
        self.assertEqual(get(as_of=(T + SECOND).isoformat())[0], 400)
        self.assertEqual(get(date="../a")[0], 400)
        self.assertEqual(get(as_of="2026-12-15T09:35")[0], 400)
        self.assertEqual(get(date="2026-11-27")[1]["reason"], "NON_REGULAR_SESSION")

    def test_shadow_and_discord_context(self):
        view = self.anchor()
        trade = {
            "engine": "spx_vertical",
            "direction": "PUT_CREDIT",
            "trade_key": "v",
            "raw_meta": {"opened_at_utc": T.isoformat(), "closed_at_utc": (T + SECOND).isoformat()},
            "legs": [{"strike": 6930}],
            "status_as_of": "CLOSED",
            "net_usd": -100,
            "reconciliation": {"status": "RECONCILED"},
        }
        row = rr.observe_trade(self.worker.db, None, DAY, trade)
        self.assertTrue(row["skip"])
        self.assertEqual(rr.pairs([row])["spx_vertical_filter"]["avoided_loss_usd"], 100)
        card = build_tail_checkpoint_event(checkpoint())
        card["session_date_et"] = DAY
        old = card["direction"], card["candidate_valid_until_utc"]
        n = len(card["embed_fields"])
        add_radar_context(card, view, T + 3 * SECOND)
        self.assertEqual(len(card["embed_fields"]), n)
        add_radar_context(card, view, T)
        self.assertEqual(len(card["embed_fields"]), n + 1)
        self.assertEqual(old, (card["direction"], card["candidate_valid_until_utc"]))

    def test_no_evidence_no_trade(self):
        reader = Mock()
        reader.conn.execute.return_value.fetchone.return_value = None
        reader.has_archive_gap_in_window.return_value = False
        reader.query_stream_anomalies_window.return_value = []
        reader.shard_errors = []
        t = T + SECOND
        quote = {
            "received_at_utc": t.isoformat(),
            "event_at_utc": t.isoformat(),
            "payload": {
                "quote_mode": "live",
                "confirmed": True,
                "contract_symbol": "X",
                "bid_usd": 2,
                "ask_usd": 2.1,
                "bid_size": 2,
                "quoted_at": t.isoformat(),
            },
        }
        trade = {
            "legs": [{"symbol": "X"}],
            "quantity": 2,
            "entry": {"option_or_spread_price": 1},
            "costs": {"fees_usd": 4},
        }
        reader.query_records.return_value = [quote]
        base = (reader, DAY, trade, T, T + 3 * SECOND)
        self.assertEqual(rr.quote_exit(*base)["net"], 186)
        for field, value in [("bid_size", 1), ("confirmed", False), ("quote_mode", "delayed")]:
            reader.query_records.return_value = [
                dict(quote, payload={**quote["payload"], field: value}),
                quote,
            ]
            self.assertIsNone(rr.quote_exit(*base))

    def test_read_only_missing(self):
        missing = self.root / "absent"
        self.assertEqual(rs.read(missing, DAY, T)["status"], "UNAVAILABLE")
        self.assertFalse(missing.exists())

    def test_demo_and_release_order(self):
        result = rr.demo()
        self.assertEqual(result["source"], "SYNTHETIC_DEMO")
        self.assertEqual([e["kind"] for e in result["fixed"]["events"]], ["TOUCH", "BREAK", "RETURN"])
        self.assertEqual(result["fixed"]["breakout"], "NOT_CONFIRMED")
        self.assertEqual(self.anchor()["fixed"]["breakout"], "UNKNOWN")

    def test_sparse_and_no_cross_slot_inference(self):
        self.anchor()
        self.now = r.et_minute(DAY, 600)
        self.worker.step()
        result = rs.read(self.path, DAY, self.now)
        self.assertIsNone(result["rolling"])
        self.assertEqual(result["fixed"]["breakout"], "UNKNOWN")
        early = rr.daily(self.worker.db, DAY)
        self.assertIsNone(
            next(x["breakout"] for x in early if x["mode"] == "rolling" and x["slot"] == "09:35")
        )

    def test_bad_latest_and_no_pre_anchor_data_resurrection(self):
        self.feed()
        self.worker.ingest(dict(pair(self.now)["C"], ask=0))
        self.now = T
        self.worker.step()
        self.assertIsNone(rs.read(self.path, DAY, T)["fixed"])
        self.now = T + SECOND
        self.feed()
        self.worker.step()
        self.assertIsNone(rs.read(self.path, DAY, self.now)["fixed"])

    def test_write_failure_not_on_ws_path(self):
        svc = PulseDeskService(db_path=self.root / "desk.db", now_fn=lambda: self.now)
        self.addCleanup(svc.store.close)
        svc.radar = self.worker
        svc.tail_observer = Mock()
        svc.tail_observer.ingest_raw_event.side_effect = RuntimeError()
        svc.tap_research(tick(self.now))
        self.assertTrue(self.worker.pending)
        self.worker.db.close()
        svc.tap_research(tick(self.now))
        self.assertEqual(len(self.worker.pending), 2)

    def test_replay_after_delete_future(self):
        a = self.anchor()
        self.now = r.et_minute(DAY, 720) - SECOND
        self.feed()
        self.now += SECOND
        self.worker.step()
        self.assertEqual(rs.read(self.path, DAY, T), a)
        with self.worker.db as db:
            for table in ("anchors", "ticks", "frames", "bars", "gaps"):
                db.execute(f"DELETE FROM {table} WHERE av>?", (T.timestamp(),))
        self.assertEqual(rs.read(self.path, DAY, T), a)

    def test_offline_shadow_missing_archive(self):
        self.anchor()
        day = date.fromisoformat(DAY)
        report = rr.review(self.path, day, day, self.root)
        self.assertEqual(report["summary"]["status"], "NO_COMMON_SAMPLE")
        self.assertFalse(report["summary"]["eligible_for_trading"])
        self.assertEqual(report["paired"]["pulse_t3_filter"]["status"], "NO_SAMPLE")
        self.assertFalse((self.root / "shadow_book.sqlite3").exists())

    def test_real_tap_wrapping(self):
        from nightwatch_stream import NightwatchStreamManager

        svc = PulseDeskService(db_path=self.root / "tap.db", now_fn=lambda: self.now)
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        svc.radar = self.worker
        manager = NightwatchStreamManager("", DAY, Mock(), Mock(), Mock(), on_tail_event=svc.tap_research)
        manager._market_epoch = 1
        symbols = [x["symbol"] for x in pair(T).values()]
        manager._subscribed_contracts = symbols
        manager._pending["opt-1"] = ("subscribe", symbols)
        for sym in symbols:
            manager._dispatch_message(
                "market", {"type": "subscribed", "id": "opt-1", "contracts": [sym]}, received_at=self.now
            )
        manager._dispatch_message(
            "market",
            {
                "channel": "option-quotes",
                "mode": "live",
                "rows": [
                    {
                        "contract_symbol": s,
                        "quoted_at": self.now.isoformat(),
                        "bid_usd": 12.9,
                        "ask_usd": 13.1,
                    }
                    for s in symbols
                ],
            },
            received_at=self.now,
        )
        manager._dispatch_message(
            "market",
            {
                "channel": "index-price",
                "mode": "live",
                "rows": [{"ticker": "SPX", "index_points": 6940, "as_of": self.now.isoformat()}],
            },
            received_at=self.now,
        )
        self.now = T
        self.worker.step()
        self.assertEqual(svc.radar_now()["fixed"]["straddle_mid"], 26)

    def test_post_trigger_quote_only_and_gap_block(self):
        self.anchor()
        trade = {
            "engine": "pulse_t3",
            "direction": "BULL",
            "trade_key": "fake",
            "raw_meta": {"opened_at_utc": T.isoformat(), "closed_at_utc": (T + 65 * SECOND).isoformat()},
            "legs": [{"right": "C", "symbol": "SPXW261215C06940000"}],
            "status_as_of": "CLOSED",
            "net_usd": -104,
            "quantity": 1,
            "entry": {"option_or_spread_price": 2},
            "costs": {"fees_usd": 2},
            "reconciliation": {"status": "RECONCILED"},
        }
        reader = Mock()
        reader.conn.execute.return_value.fetchone.return_value = None
        reader.has_archive_gap_in_window.return_value = False
        reader.query_stream_anomalies_window.return_value = []
        reader.shard_errors = []
        t = (T + 63 * SECOND).isoformat()
        reader.query_records.return_value = [
            {
                "received_at_utc": t,
                "event_at_utc": t,
                "payload": {
                    "contract_symbol": trade["legs"][0]["symbol"],
                    "bid_usd": 3,
                    "ask_usd": 3.1,
                    "bid_size": 2,
                    "quote_mode": "live",
                    "confirmed": True,
                    "quoted_at": t,
                },
            }
        ]
        for sec in range(60):
            self.now = T + sec * SECOND
            self.worker.ingest(tick(self.now, 7050 if sec < 30 else 6940))
            self.worker.step()
        self.now = T + 62 * SECOND
        self.worker.step()
        row = rr.observe_trade(self.worker.db, reader, DAY, trade)
        self.assertEqual(row["early_exit"]["net"], 93)
        self.assertEqual(row["baseline_net"], -104)
        self.worker.db.execute("INSERT INTO gaps VALUES (?,?,?)", (DAY, T.timestamp() + 40, "DROP"))
        self.assertEqual(
            rr.observe_trade(self.worker.db, reader, DAY, trade)["path_reason"], "INCOMPLETE_MINUTES"
        )

    def test_ui_hover_stability_and_forecast_route(self):
        ui_html = (Path(__file__).resolve().parents[1] / "spx_pulse_ui.html").read_text(encoding="utf-8")
        self.assertIn("if (radar.scaleBand)", ui_html)
        self.assertNotIn("if (radar.active)", ui_html)
        self.assertIn("prevScale?.version_id !== latestV?.version_id", ui_html)
        self.assertIn("height:36px; min-height:36px", ui_html)
        self.assertIn('href="/forecast"', ui_html)

        svc = PulseDeskService(db_path=self.root / "pulse_fc.sqlite3")
        try:
            handler = make_http_handler(svc)
            for route in ("/forecast", "/forecast/"):
                req = Mock(path=route, wfile=io.BytesIO())
                req.send_response = Mock()
                req.send_header = Mock()
                req.end_headers = Mock()
                req._send_html = lambda body, r=req: (r.send_response(200), r.wfile.write(body))
                req._send_json = lambda code, obj, r=req: (r.send_response(code), r.wfile.write(json.dumps(obj).encode()))
                handler.do_GET(req)
                req.send_response.assert_called_once_with(200)
                self.assertIn(b"SPX", req.wfile.getvalue())
        finally:
            svc.store.close()


def browser_fixture():
    """Build synthetic chart data and actual as-of snapshots for the optional browser test."""
    import math
    import random
    from unittest.mock import patch

    snapshots = {}

    def read_with_history(path, day, now):
        for minute in (680, 722):
            at = r.et_minute(day, minute)
            snapshots[int(at.timestamp())] = rs.read(path, day, at)
        return rs.read(path, day, now)

    with patch.object(rr, "read", read_with_history):
        demo = rr.demo()
    with TemporaryDirectory() as folder:
        svc = PulseDeskService(db_path=Path(folder) / "pulse.sqlite3")
        svc.session_date_et = DAY
        svc.spot = demo["spot"]
        svc.vix = 15.37
        rng = random.Random(12)
        prev = 6940.0
        for i in range(155):
            price = 6940 + 12 * math.sin(i / 10) + 3 * math.cos(i / 2) + rng.uniform(-2, 2) + i * 0.055
            if i >= 130:
                price = 6940 + 1.8 * (i - 130) + rng.uniform(-2, 2)
            if i >= 150:
                price = demo["spot"] + (4 if i < 153 else 0)
            svc.bars_1m.append({
                "time": int(r.et_minute(DAY, 570 + i).timestamp()),
                "open": prev,
                "close": price,
                "high": max(price, prev) + rng.uniform(0.3, 2),
                "low": min(price, prev) - rng.uniform(0.3, 2),
                "volume": 1000,
            })
            prev = price
        state = svc.get_state()
        svc.store.close()
        state.update(is_historical=True, radar=None, gex_live={"strikes": [
            {"strike_usd": i, "net_gex_usd": rng.uniform(-3e8, 3e8), "node_type": "king" if i == 6950 else ""}
            for i in range(6900, 6991, 5)
        ]})
    return json.dumps({"state": state, "latest": demo, "snapshots": snapshots})
