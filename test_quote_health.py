import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from threading import Lock
from unittest.mock import Mock, patch

from discord_notifier import build_payload
from flow_monitor import _extract_fresh_bid, _fetch_quotes_map, _publish_marks, _wait_for_clock
from quote_health import QuoteHealth, validated_pair
from spx_pulse_desk import make_http_handler


class QuoteTests(unittest.TestCase):
    now = datetime(2026, 12, 17, 20, 28, tzinfo=timezone.utc)

    def test_wait_once_and_revalidate(self):
        q = {"quoted_at": (self.now + timedelta(milliseconds=90)).isoformat(), "bid_usd": 1.0}
        sleep = Mock()
        for elapsed in (0, 91):
            t = _wait_for_clock({"x": q}, ["x"], self.now,
                                lambda: self.now + timedelta(milliseconds=elapsed), sleep)
            sleep.assert_called_with(.09)
            self.assertEqual(_extract_fresh_bid(q, t, 120)[2] is None, elapsed == 91)
        q["quoted_at"] = (self.now + timedelta(seconds=2)).isoformat()
        self.assertEqual(_wait_for_clock({"x": q}, ["x"], self.now, None, sleep), self.now)
        self.assertEqual(_wait_for_clock({"x": q}, ["x"], self.now, Mock(), sleep), self.now)
        self.assertEqual(sleep.call_count, 2)

    def test_main_retry(self):
        client = Mock()
        client.option_quotes_batch.return_value = {"data": {"quotes": []}}
        _fetch_quotes_map(client, ["MAIN", "F1"], priority={"MAIN"}, retry_delay_sec=0)
        client.option_quotes_batch.assert_called_with(["MAIN"])
        self.assertEqual(client.option_quotes_batch.call_count, 2)

    def test_health_episode(self):
        h = QuoteHealth("SPX")
        self.assertIsNone(h.observe("x", self.now, "bad"))
        alert = h.observe("x", self.now + timedelta(minutes=1), "bad", age=402)
        self.assertIn("🔴", build_payload(alert)["embeds"][0]["title"])
        self.assertIsNone(h.observe("x", self.now + timedelta(minutes=2), "bad"))
        recovered = h.observe("x", self.now + timedelta(minutes=3), backup=True)
        self.assertIn("🟢", build_payload(recovered)["embeds"][0]["title"])
        self.assertEqual((h.seconds, h.backups, h.max_age), (180, 1, 402))
        self.assertFalse(h.pending)
        self.assertIsNone(h.observe("x", self.now + timedelta(minutes=4)))

    @patch("flow_monitor._safe_deliver")
    def test_unchanged_quote_cannot_recover(self, send):
        h = QuoteHealth("Flow")
        rows = [dict(position_id="a", ledger="MAIN", contract_symbol="SPY")]
        out = {"shadow_events": []}
        for i in range(3):
            _publish_marks(out, rows, h, self.now + timedelta(minutes=i), True)
        self.assertEqual(send.call_count, 1)
        _publish_marks(dict(out, fresh_ids=["a"]), rows, h, self.now + timedelta(minutes=4), True)
        self.assertEqual(send.call_args.args[0]["event_type"], "ops")

    def test_ws_endpoint_guard(self):
        syms = ["SPXW261217P07100000", "SPXW261217P07095000"]
        rows = [dict(exit_live=True, symbol=x, bid=.1, ask=.2,
                     quoted_at=self.now.isoformat(), received_at=self.now.isoformat()) for x in syms]
        svc = SimpleNamespace(_lock=Lock(), mode="LIVE", ticker="SPX", _manual_historical=False,
                              quotes_by_symbol=dict(zip(syms, rows)))
        handler = object.__new__(make_http_handler(svc))
        handler.path = "/api/exit-pair?symbol=" + "&symbol=".join(syms)
        handler._send_json = Mock()
        for mode, host, expected in (("LIVE", "127.0.0.1", 200), ("DEMO", "127.0.0.1", 503),
                                     ("LIVE", "10.0.0.1", 503)):
            svc.mode = mode
            handler.client_address = (host, 1)
            handler.do_GET()
            self.assertEqual(handler._send_json.call_args.args[0], expected)
        self.assertIsNotNone(validated_pair(rows, syms, self.now))
        for change in [dict(bid=True), dict(ask=float("nan")), dict(symbol="SPY"),
                       dict(quoted_at=(self.now - timedelta(seconds=6)).isoformat()),
                       dict(received_at=(self.now + timedelta(milliseconds=1)).isoformat())]:
            self.assertIsNone(validated_pair([dict(rows[0], **change), rows[1]], syms, self.now))
