"""Offline checks for historical-only SIP and native WS reuse."""
from datetime import timedelta
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import bar_history as bh
import market_monitor as mm
from spx_pulse_desk import PulseDeskService

DAY = "2026-12-14"
START, END = bh.session_bounds(DAY)
NOW = END + timedelta(minutes=20)


def page(token=None, minute=0):
    stamp = (START + timedelta(minutes=minute)).isoformat()
    return BytesIO(json.dumps(dict(bars={"QQQ": [dict(t=stamp, o=100, h=104, l=99, c=102, v=30)]},
                                   next_page_token=token)).encode())


class BarHistoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_calendar_daily_and_bad_ticks(self):
        for day, size, hour in [("2026-12-24", 210, 14), ("2026-07-06", 390, 13)]:
            start, end = bh.session_bounds(day)
            self.assertEqual(start.astimezone(bh.UTC).hour, hour)
            bars = [dict(time=int(start.timestamp()) + i*60, open=1, high=2, low=1, close=2)
                    for i in range(size)]
            self.assertIsNotNone(bh.daily(bh.clean_minutes(bars, day, end), day))
            self.assertIsNone(bh.daily(bh.clean_minutes(bars, day, end-timedelta(seconds=1)), day))
            bad = [dict(bars[0], high=0), dict(bars[1], low=float("nan")), dict(bars[2], open=True)]
            self.assertFalse(bh.clean_minutes(bad, day, end))
            self.assertFalse(bh.clean_minutes([bars[0], dict(bars[0], close=1)], day, end))
        with self.assertRaises(ValueError):
            bh.session_bounds("2026-12-25")

    @patch("bar_history.get_secret", return_value="mock")
    def test_sip_bounded_history(self, secret):
        get = Mock(side_effect=[page("n"), page(None, 1)])
        self.assertEqual(len(bh.alpaca_minutes("QQQ", DAY, NOW, opener=get)), 2)
        query = parse_qs(urlsplit(get.call_args.args[0].full_url).query)
        self.assertEqual(query["feed"], ["sip"])
        self.assertEqual(query["page_token"], ["n"])
        self.assertEqual(query["adjustment"], ["raw"])
        for ticker, now in [("SPX", NOW), ("QQQ", NOW - timedelta(seconds=1))]:
            with self.assertRaises(ValueError):
                bh.alpaca_minutes(ticker, DAY, now, opener=get)
        self.assertEqual(get.call_count, 2)
        with self.assertRaises(ValueError):
            bh.alpaca_minutes("QQQ", DAY, NOW, opener=Mock(side_effect=[page("x"), page("x")]))

    def test_repair_preserves_local_and_cannot_seed_live(self):
        svc = PulseDeskService(db_path=self.root/"desk.sqlite3", now_fn=lambda: NOW)
        self.addCleanup(svc.store.close)
        row = dict(time=int(START.timestamp()), open=1, high=2, low=1, close=2)
        with patch.object(bh, "alpaca_minutes", return_value=[
                dict(row, close=1), dict(row, time=row["time"]+60)]) as fetch:
            meta, bars = bh.repair(self.root, "QQQ", DAY, [row], NOW, fetch=True)
            self.assertEqual(meta["conflicts"], [row["time"]])
            self.assertEqual(bars[0]["close"], 2)
            self.assertEqual(meta["available"], 2)
            self.assertEqual(len(meta["missing"]), 388)
            self.assertEqual(fetch.call_count, 1)
        with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-15"):
            self.assertEqual(svc.backfill_session(Mock(), DAY, "QQQ")["bars_loaded"], 1)
        client = Mock()
        with patch("spx_pulse_desk._latest_trading_date_et", return_value=DAY), \
             patch.object(svc, "verify_startup_quota", return_value=True), \
             patch("spx_pulse_desk.dealer_gex_live", return_value=({}, None, None)):
            self.assertEqual(svc.backfill_session(client, DAY, "QQQ")["bars_loaded"], 0)
            client.stock_bars.assert_not_called()

    def test_ws_checked_before_paid_live_source(self):
        svc = PulseDeskService(db_path=self.root/"spx_pulse_desk.sqlite3")
        self.addCleanup(svc.store.close)
        svc.session_date_et, svc.mode, svc.ticker = DAY, "LIVE", "SPX"
        for lag in (-1, 16):
            svc.ingest_index_price("SPX", 8999, START, now_utc=START+timedelta(seconds=lag))
        self.assertIsNone(svc.spot)
        for i in range(1800):
            t = START + timedelta(seconds=i)
            svc.ingest_index_price("SPX", 7000+i/100, t, now_utc=t+timedelta(milliseconds=250))
            if i % 60 == 59:
                svc._maybe_refresh_sibling_bars(t+timedelta(seconds=1))
        end = START + timedelta(minutes=30)
        now = end + timedelta(seconds=3)
        store = mm.Store(self.root/"monitor.sqlite3")
        self.addCleanup(store.close)
        client = Mock()
        bars = mm.fetch_spx_5m_bars(client, store, DAY, end, now)
        self.assertEqual(client.mock_calls, [])
        self.assertEqual(len(bars), 6)
        self.assertEqual(bars[-1]["close"], 7017.99)
        self.assertEqual(store.bar_source, "pulse_spx_ws_1s")
        for assignment in ("seconds_seen=59", "max_delay_ms=2001", "recorded_at=9999999999", "high=0"):
            with svc.store.conn:
                svc.store.conn.execute("UPDATE spx_ws_minutes SET "+assignment+" WHERE start_sec=?", (int(START.timestamp()),))
                self.assertFalse(mm._native_ws_bars(store.ws_path, DAY, end, now+timedelta(seconds=65)))
            self.assertFalse(mm._native_ws_bars(store.ws_path, DAY, end, now))
            with svc.store.conn:
                svc.store.conn.execute("UPDATE spx_ws_minutes SET seconds_seen=60,max_delay_ms=250,recorded_at=start_sec+60,high=7000.59 WHERE start_sec=?", (int(START.timestamp()),))
