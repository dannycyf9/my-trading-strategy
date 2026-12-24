import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from local_paper import ShadowBook
from market_monitor import (DataUnavailable, Store, _aggregate_ticks_to_5m_bar,
                            assert_discover, compute_invalidation_spot,
                            extract_spx_gex_king, fetch_spx_spot_now,
                            filter_shadow_discord_event, flush_king_followups,
                            handle_session_end_open_position, mark_open_position_1m,
                            next_mark_tick, next_tick, normalize_bars, osi_put,
                            publish_daily_report, record_king_close,
                            record_king_open, run_once, select_strikes)
from nightwatch_client import NightwatchClient, NightwatchError
from tests.test_strategy import ET, bearish_fixture, fixture


class FakeClient:
    def __init__(self, snapshots, bars):
        self.snapshots = iter(snapshots)
        self.bars = bars
        self.quote_calls = 0

    def heatmap_snapshot(self, ticker):
        assert ticker == "SPX"
        return next(self.snapshots)

    def spx_five_minute_bars(self):
        return {"data": {"bars": self.bars}, "_meta": {"stale": False}}

    def option_quotes(self, symbols):
        self.quote_calls += 1
        return {"data": {"quotes": [
            {"contract_symbol": symbols[0], "bid_usd": 2, "ask_usd": 2.1,
             "quoted_at": self.now.isoformat()},
            {"contract_symbol": symbols[1], "bid_usd": 0.9, "ask_usd": 1,
             "quoted_at": self.now.isoformat()}], "unavailable": []},
            "_meta": {"stale": False}}


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 10, 45, tzinfo=ET)
        self.example = fixture(self.now)

    def test_quota_must_be_verified(self):
        self.assertEqual(assert_discover({"data": {"quota": {"monthly_remaining": 100},
                                                  "user": {"access_scope": ["data-api:read"]}}}), 100)
        with self.assertRaises(DataUnavailable):
            assert_discover({"data": {"quota": {"monthly_remaining": 0}}})

    def test_spx_bars_require_explicit_time_and_full_session(self):
        bars = self.example["bars"]
        self.assertEqual(len(normalize_bars({"data": {"bars": bars}}, self.now)), 15)
        bad = [dict(b) for b in bars]
        bad[0]["timestamp"] = bad[0].pop("end_at")
        with self.assertRaisesRegex(DataUnavailable, "explicit start_at/end_at"):
            normalize_bars({"data": {"bars": bad}}, self.now)

    @staticmethod
    def _build_1m_bars(start_utc: datetime, count: int) -> list[dict]:
        rows = []
        for i in range(count):
            t = start_utc + timedelta(minutes=i)
            o = 6000.0 + (i % 5)
            c = o + 0.5
            rows.append({
                "bar_at": t.isoformat().replace("+00:00", "Z"),
                "open_usd": o,
                "high_usd": o + 2.0,
                "low_usd": o - 1.0,
                "close_usd": c,
                "volume_shares": None,
            })
        return rows

    def test_spx_1m_bars_aggregate_causally_to_5m(self):
        start_utc = datetime(2026, 11, 11, 14, 30, tzinfo=timezone.utc)
        raw_1m = self._build_1m_bars(start_utc, 76)  # 75 bars (09:30..10:44 ET) + 1 in-progress (10:45 ET)
        payload = {"data": {"ticker": "SPX", "interval": "1m", "bars": raw_1m}, "_meta": {"stale": False}}
        eval_now = self.now + timedelta(seconds=70)
        bars_5m = normalize_bars(payload, eval_now)
        self.assertEqual(len(bars_5m), 15)
        self.assertEqual(bars_5m[0]["end_at"], "2026-11-11T09:35:00-05:00")
        self.assertEqual(bars_5m[-1]["end_at"], "2026-11-11T10:45:00-05:00")
        self.assertEqual(bars_5m[0]["open"], 6000.0)
        self.assertEqual(bars_5m[0]["high"], 6006.0)
        self.assertEqual(bars_5m[0]["low"], 5999.0)
        self.assertEqual(bars_5m[0]["close"], 6004.5)

    def test_spx_1m_bars_missing_minute_fails_closed(self):
        start_utc = datetime(2026, 11, 11, 14, 30, tzinfo=timezone.utc)
        raw_1m = self._build_1m_bars(start_utc, 75)
        del raw_1m[7]  # drop 09:37 ET inside completed 09:35-09:40 bucket
        payload = {"data": {"ticker": "SPX", "interval": "1m", "bars": raw_1m}, "_meta": {"stale": False}}
        with self.assertRaisesRegex(DataUnavailable, "incomplete SPX 5m bucket"):
            normalize_bars(payload, self.now)

    def test_osi_spxw_put(self):
        self.assertEqual(osi_put("2026-11-11", 5990), "SPXW261111P05990000")

    def test_monitor_waits_for_old_snapshot_then_emits_research_only(self):
        old = self.example["heatmap_30m_ago"]
        new = self.example["heatmap_now"]
        client = FakeClient([old, new], self.example["bars"])
        client.now = self.now
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            try:
                self.assertEqual(run_once(client, store, self.now - timedelta(minutes=30))["status"], "WAITING")
                result = run_once(client, store, self.now)
            finally:
                store.close()
        self.assertEqual(result["status"], "RESEARCH_CANDIDATE")
        self.assertEqual(result["execution"], "DISABLED_ACCOUNT_AND_ORDER_STATE_UNVERIFIED")
        self.assertTrue(result["new_observation"])
        self.assertEqual(client.quote_calls, 1)

    def test_no_pullback_does_not_spend_quote_units(self):
        example = fixture(self.now)
        example["bars"][-1].update(close=5999, low=5995)
        client = FakeClient([example["heatmap_now"]], example["bars"])
        client.now = self.now
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            store.save_snapshot(example["heatmap_30m_ago"], self.now - timedelta(minutes=30))
            try:
                result = run_once(client, store, self.now)
            finally:
                store.close()
        self.assertEqual(result["status"], "NO_TRADE")
        self.assertEqual(client.quote_calls, 0)

    def test_monitor_emits_call_credit_candidate(self):
        ex = bearish_fixture(self.now)
        client = FakeClient([ex["heatmap_30m_ago"], ex["heatmap_now"]], ex["bars"])
        client.now = self.now
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            try:
                self.assertEqual(run_once(client, store, self.now - timedelta(minutes=30))["status"], "WAITING")
                result = run_once(client, store, self.now)
            finally:
                store.close()
        self.assertEqual(result["status"], "RESEARCH_CANDIDATE")
        self.assertEqual(result["side"], "CALL_CREDIT")
        self.assertEqual(result["quote"]["short_strike"], 6010)
        self.assertEqual(result["quote"]["long_strike"], 6015)
        self.assertEqual(client.quote_calls, 1)

    def test_publish_daily_report_formats_summary_and_routes_report(self):
        sent_events = []

        def fake_deliver(event):
            sent_events.append(event)
            return "sent"

        with tempfile.TemporaryDirectory() as directory:
            book = ShadowBook(Path(directory) / "shadow.sqlite3")
            try:
                status = publish_daily_report(book, "2026-11-11", 99950, deliver_fn=fake_deliver)
            finally:
                book.close()
        self.assertEqual(status, "sent")
        self.assertEqual(len(sent_events), 1)
        ev = sent_events[0]
        self.assertEqual(ev["event_type"], "report")
        self.assertEqual(ev["signal_id"], "daily-close-13et")
        self.assertEqual(ev["session_date_et"], "2026-11-11")
        self.assertEqual(ev["quota_remaining"], 99950)
        self.assertIn("已平仓 0 笔", ev["session_summary"])
        self.assertIn("已平仓 0 笔", ev["cumulative_summary"])

    def test_fetch_spx_spot_now_parses_and_validates(self):
        class SpotClient:
            def __init__(self, payload):
                self.payload = payload

            def index_price_now(self, ticker):
                assert ticker == "SPX"
                return self.payload

        ok = {"_meta": {"stale": False}, "data": {
            "ticker": "SPX", "index_points": 7325.5, "as_of": (self.now - timedelta(seconds=30)).isoformat()
        }}
        self.assertEqual(fetch_spx_spot_now(SpotClient(ok), self.now), 7325.5)

        stale = {"_meta": {"stale": False}, "data": {
            "ticker": "SPX", "index_points": 7325.5, "as_of": (self.now - timedelta(seconds=180)).isoformat()
        }}
        with self.assertRaisesRegex(DataUnavailable, "stale"):
            fetch_spx_spot_now(SpotClient(stale), self.now)

        wrong_ticker = {"_meta": {"stale": False}, "data": {
            "ticker": "SPY", "index_points": 600.0, "as_of": self.now.isoformat()
        }}
        with self.assertRaisesRegex(DataUnavailable, "not SPX"):
            fetch_spx_spot_now(SpotClient(wrong_ticker), self.now)

    def test_next_mark_tick_cadence(self):
        t = datetime(2026, 11, 11, 10, 45, 25, tzinfo=ET)
        self.assertEqual(next_mark_tick(t), datetime(2026, 11, 11, 10, 45, 55, tzinfo=ET))
        t_mid = datetime(2026, 11, 11, 10, 45, 55, tzinfo=ET)
        self.assertEqual(next_mark_tick(t_mid), datetime(2026, 11, 11, 10, 46, 25, tzinfo=ET))
        self.assertEqual(next_tick(t), datetime(2026, 11, 11, 10, 50, 25, tzinfo=ET))
        before_open = datetime(2026, 11, 11, 9, 25, 0, tzinfo=ET)
        self.assertEqual(next_mark_tick(before_open), datetime(2026, 11, 11, 9, 35, 25, tzinfo=ET))

    def test_mark_open_position_1m_closes_without_heatmap_or_bars(self):
        class OneMinClient:
            def __init__(self, now, spot, short_ask, long_bid):
                self.now = now
                self.spot = spot
                self.short_ask = short_ask
                self.long_bid = long_bid
                self.heatmap_calls = 0
                self.bars_calls = 0

            def heatmap_snapshot(self, ticker):
                self.heatmap_calls += 1
                raise AssertionError("1m mark must not call heatmap_snapshot")

            def spx_five_minute_bars(self, *args):
                self.bars_calls += 1
                raise AssertionError("1m mark must not call spx_five_minute_bars")

            def index_price_now(self, ticker):
                return {"_meta": {"stale": False}, "data": {
                    "ticker": ticker, "index_points": self.spot, "as_of": self.now.isoformat()
                }}

            def option_quotes(self, symbols):
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "bid_usd": self.short_ask - 0.1,
                     "ask_usd": self.short_ask, "quoted_at": self.now.isoformat()},
                    {"contract_symbol": symbols[1], "bid_usd": self.long_bid,
                     "ask_usd": self.long_bid + 0.1, "quoted_at": self.now.isoformat()},
                ], "unavailable": []}}

        candidate = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "bucket_at": (self.now - timedelta(minutes=5)).isoformat(),
            "side": "PUT_CREDIT",
            "invalidation_spot": 6000.0,
            "quote": {
                "short_strike": 5980.0, "long_strike": 5975.0,
                "short_bid": 2.5, "short_ask": 2.6, "long_bid": 1.3, "long_ask": 1.4,
                "quoted_at": self.now.isoformat(),
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            book = ShadowBook(Path(directory) / "shadow.sqlite3")
            try:
                opened = book.open_from_candidate(candidate, self.now)
                self.assertEqual(opened["status"], "SHADOW_OPEN")
                mark_time = self.now + timedelta(minutes=1)
                client = OneMinClient(mark_time, spot=5999.0, short_ask=2.2, long_bid=0.9)
                mark_out, shadow_out = mark_open_position_1m(client, book, mark_time)
                self.assertEqual(mark_out["status"], "MARK_1M")
                self.assertEqual(shadow_out["status"], "SHADOW_HOLD")
                self.assertEqual(shadow_out["spot_breach_hits"], 1)

                mark_time2 = mark_time + timedelta(minutes=1)
                client.now = mark_time2
                mark_out2, shadow_out2 = mark_open_position_1m(client, book, mark_time2)
                self.assertEqual(mark_out2["status"], "MARK_1M")
                self.assertEqual(shadow_out2["status"], "SHADOW_CLOSE")
                self.assertEqual(shadow_out2["reason"], "SPOT_INVALIDATION")
                self.assertIsNone(book.open_position())
                self.assertEqual(client.heatmap_calls, 0)
                self.assertEqual(client.bars_calls, 0)
            finally:
                book.close()

    def test_normalize_bars_accepts_six_and_rejects_five(self):
        ten_am = datetime(2026, 11, 11, 10, 0, 25, tzinfo=ET)
        start_utc = datetime(2026, 11, 11, 14, 30, tzinfo=timezone.utc)
        raw_six = self._build_1m_bars(start_utc, 30)  # 09:35..10:00 ET = 6 completed 5m bars
        bars = normalize_bars({"data": {"ticker": "SPX", "interval": "1m", "bars": raw_six}, "_meta": {"stale": False}}, ten_am)
        self.assertEqual(len(bars), 6)
        raw_five = self._build_1m_bars(start_utc, 25)
        with self.assertRaisesRegex(DataUnavailable, "missing or duplicate"):
            normalize_bars({"data": {"ticker": "SPX", "interval": "1m", "bars": raw_five}, "_meta": {"stale": False}}, ten_am)

    def test_select_strikes_avoids_negative_gex_and_records_defense_wall(self):
        session = self.now.date().isoformat()
        bars = self.example["bars"]
        # Base short put strike = floor((min(6000, 6004-10)-0.001)/5)*5 = 5990.
        # Put a dominant negative node at 5990 (-30%) and a positive defense wall at 5995 (+25%).
        heatmap = {"data": {
            "session_date_et": session,
            "cells": [
                {"expiration": session, "strike_usd": 5990, "net_dealer_gex_usd": -30e6},
                {"expiration": session, "strike_usd": 5995, "net_dealer_gex_usd": 25e6},
                {"expiration": session, "strike_usd": 6010, "net_dealer_gex_usd": 25e6},
                {"expiration": session, "strike_usd": 5980, "net_dealer_gex_usd": 20e6},
            ],
        }}
        short, long, wall = select_strikes(bars, spot=6004.0, atr=10.0, side="PUT_CREDIT",
                                           heatmap_now=heatmap, session=session)
        self.assertEqual((short, long, wall), (5985.0, 5980.0, 5995.0))

    def test_mark_open_position_1m_degraded_spot_still_executes_quote_exits(self):
        class DegradedSpotClient:
            def __init__(self, now, short_ask, long_bid):
                self.now = now
                self.short_ask = short_ask
                self.long_bid = long_bid

            def index_price_now(self, ticker):
                raise NightwatchError("Nightwatch read model unavailable")

            def option_quotes(self, symbols):
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "bid_usd": max(0.0, self.short_ask - 0.1),
                     "ask_usd": self.short_ask, "quoted_at": self.now.isoformat()},
                    {"contract_symbol": symbols[1], "bid_usd": self.long_bid,
                     "ask_usd": self.long_bid + 0.1, "quoted_at": self.now.isoformat()},
                ], "unavailable": []}}

        candidate = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "bucket_at": (self.now - timedelta(minutes=5)).isoformat(),
            "side": "PUT_CREDIT",
            "invalidation_spot": 6000.0,
            "quote": {
                "short_strike": 5980.0, "long_strike": 5975.0,
                "short_bid": 2.5, "short_ask": 2.6, "long_bid": 1.3, "long_ask": 1.4,
                "quoted_at": self.now.isoformat(),
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            book = ShadowBook(Path(directory) / "shadow.sqlite3")
            try:
                book.open_from_candidate(candidate, self.now)
                t1 = self.now + timedelta(minutes=1)
                hold_out, hold_shadow = mark_open_position_1m(DegradedSpotClient(t1, short_ask=0.90, long_bid=0.0), book, t1)
                self.assertEqual(hold_out["status"], "MARK_1M_SPOT_DEGRADED")
                self.assertIsNone(hold_out["spot_usd"])
                self.assertEqual(hold_shadow["status"], "SHADOW_HOLD")
                self.assertFalse(hold_shadow["spot_verified"])

                t2 = self.now + timedelta(minutes=2)
                close_hold_out, close_hold_shadow = mark_open_position_1m(DegradedSpotClient(t2, short_ask=2.30, long_bid=0.0), book, t2)
                self.assertEqual(close_hold_out["status"], "MARK_1M_SPOT_DEGRADED")
                self.assertEqual(close_hold_shadow["status"], "SHADOW_HOLD")
                self.assertEqual(close_hold_shadow["loss_breach_hits"], 1)

                t3 = self.now + timedelta(minutes=3)
                close_out, close_shadow = mark_open_position_1m(DegradedSpotClient(t3, short_ask=2.30, long_bid=0.0), book, t3)
                self.assertEqual(close_out["status"], "MARK_1M_SPOT_DEGRADED")
                self.assertEqual(close_shadow["status"], "SHADOW_CLOSE")
                self.assertEqual(close_shadow["reason"], "LOSS_LIMIT_1X_CLEAN_MID")
                self.assertFalse(close_shadow["spot_verified"])
                self.assertIsNone(book.open_position())
            finally:
                book.close()

    def test_nightwatch_client_503_long_retry_after_fails_fast(self):
        attempts = 0

        def fake_opener(req, timeout=15):
            nonlocal attempts
            attempts += 1
            body = json.dumps({
                "error": {"code": "READ_MODEL_UNAVAILABLE", "retry_after_seconds": 3474}
            }).encode("utf-8")
            raise HTTPError(req.full_url, 503, "Service Unavailable", hdrs=None, fp=io.BytesIO(body))

        client = NightwatchClient(key="fake-key", opener=fake_opener, min_interval_seconds=0.0)
        with patch("nightwatch_client.time.sleep") as mock_sleep:
            with self.assertRaises(NightwatchError) as ctx:
                client.get("/v1/stocks/bars/SPX?interval=1m")
        self.assertEqual(attempts, 1)
        mock_sleep.assert_not_called()
        self.assertEqual(ctx.exception.retry_after_seconds, 3474.0)

    def test_run_once_falls_back_to_cached_spx_ticks_when_bars_503(self):
        b_cur = datetime(2026, 11, 11, 10, 5, 0, tzinfo=ET)
        t_cur = b_cur + timedelta(seconds=25)
        b_next = b_cur + timedelta(minutes=5)
        t_next = b_next + timedelta(seconds=25)
        ex0 = fixture(b_cur)
        ex1 = fixture(b_next)
        hm_old = ex0["heatmap_30m_ago"]
        hm_cur = ex0["heatmap_now"]
        hm_next = ex1["heatmap_now"]

        class TickFallbackClient:
            def __init__(self, snapshots):
                self.snapshots = iter(snapshots)
                self.bars_calls = 0
                self.tick_windows: list[tuple[str, str]] = []
                self.quote_calls = 0

            def heatmap_snapshot(self, ticker):
                assert ticker == "SPX"
                return next(self.snapshots)

            def spx_five_minute_bars(self, session_date_et=None):
                self.bars_calls += 1
                raise NightwatchError("Nightwatch read model unavailable", retry_after_seconds=3474.0)

            def spx_index_ticks_window(self, session_date_et, start_time_et, end_time_et, *, limit=500):
                self.tick_windows.append((start_time_et, end_time_et))
                start_dt = datetime.fromisoformat(f"{session_date_et}T{start_time_et}").replace(tzinfo=ET)
                return [
                    {
                        "observed_at": (start_dt + timedelta(seconds=10 * i)).isoformat(),
                        "index_points": 6000.0 + (i * 0.25),
                    }
                    for i in range(12)
                ]

            def option_quotes(self, symbols):
                self.quote_calls += 1
                return {"data": {"quotes": [
                    {"contract_symbol": symbols[0], "bid_usd": 2.0, "ask_usd": 2.1,
                     "quoted_at": t_next.isoformat()},
                    {"contract_symbol": symbols[1], "bid_usd": 0.9, "ask_usd": 1.0,
                     "quoted_at": t_next.isoformat()},
                ], "unavailable": []}, "_meta": {"stale": False}}

        # Verify < 10 ticks fails closed
        b_start = b_cur.replace(hour=9, minute=30, second=0, microsecond=0)
        b_end = b_start + timedelta(minutes=5)
        few_ticks = [{"observed_at": (b_start + timedelta(seconds=i)).isoformat(), "index_points": 6000.0} for i in range(9)]
        with self.assertRaisesRegex(DataUnavailable, "insufficient SPX index ticks"):
            _aggregate_ticks_to_5m_bar(few_ticks, b_start, b_end)

        client = TickFallbackClient([hm_cur, hm_next])
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            try:
                # Seed 30m-ago snapshots for both t_cur and t_next
                store.save_snapshot(hm_old, t_cur - timedelta(minutes=30))
                store.save_snapshot(ex1["heatmap_30m_ago"], t_next - timedelta(minutes=30))
                res1 = run_once(client, store, t_cur, allow_candidate_quotes=False)
                self.assertIn(res1["status"], ("NO_TRADE", "RESEARCH_CANDIDATE"))
                self.assertEqual(client.bars_calls, 1)
                # 09:30..10:05 ET = 7 completed 5m windows fetched once
                self.assertEqual(len(client.tick_windows), 7)
                cached = store.load_bars_5m(t_cur.date().isoformat())
                self.assertEqual(len(cached), 7)

                # Second cycle 5m later skips spx_five_minute_bars (cooldown active) and fetches ONLY 1 new window
                res2 = run_once(client, store, t_next, allow_candidate_quotes=False)
                self.assertIn(res2["status"], ("NO_TRADE", "RESEARCH_CANDIDATE"))
                self.assertEqual(client.bars_calls, 1)
                self.assertEqual(len(client.tick_windows), 8)
                self.assertEqual(client.tick_windows[-1], ("10:05:00", "10:10:00"))
                self.assertEqual(len(store.load_bars_5m(t_cur.date().isoformat())), 8)
            finally:
                store.close()

    def test_gex_king_open_close_and_30m_followup_observations(self):
        session = "2026-12-01"
        t_open = datetime(2026, 12, 1, 10, 15, 25, tzinfo=ET)
        t_close = t_open + timedelta(minutes=7)
        t_30m = t_close + timedelta(minutes=30)

        def _snap(bucket_dt: datetime, spot: float, cells: list[dict]) -> dict:
            return {
                "data": {
                    "ticker": "SPX",
                    "session_date_et": session,
                    "generated_at": bucket_dt.isoformat(),
                    "spot_usd": spot,
                    "cells": cells,
                }
            }

        # Ignore negative nodes and non-0DTE expirations
        snap_open = _snap(
            datetime(2026, 12, 1, 10, 10, 0, tzinfo=ET),
            6005.0,
            [
                {"expiration": session, "strike_usd": 6010.0, "net_dealer_gex_usd": 40_000_000.0},
                {"expiration": session, "strike_usd": 5995.0, "net_dealer_gex_usd": 20_000_000.0},
                {"expiration": session, "strike_usd": 5980.0, "net_dealer_gex_usd": -60_000_000.0},
                {"expiration": "2026-12-04", "strike_usd": 6050.0, "net_dealer_gex_usd": 99_000_000.0},
            ],
        )
        king = extract_spx_gex_king(snap_open, session)
        assert king is not None
        self.assertEqual(king["king_strike"], 6010.0)
        self.assertEqual(king["king_share_pct"], 33.33)  # 40M / (40M+20M+60M)

        snap_close = _snap(
            datetime(2026, 12, 1, 10, 15, 0, tzinfo=ET),
            5994.0,
            [
                {"expiration": session, "strike_usd": 6010.0, "net_dealer_gex_usd": 42_000_000.0},
                {"expiration": session, "strike_usd": 5995.0, "net_dealer_gex_usd": 18_000_000.0},
                {"expiration": session, "strike_usd": 5980.0, "net_dealer_gex_usd": -60_000_000.0},
            ],
        )
        snap_30m = _snap(
            datetime(2026, 12, 1, 10, 45, 0, tzinfo=ET),
            6008.0,
            [
                {"expiration": session, "strike_usd": 6010.0, "net_dealer_gex_usd": 45_000_000.0},
                {"expiration": session, "strike_usd": 5995.0, "net_dealer_gex_usd": 15_000_000.0},
                {"expiration": session, "strike_usd": 5980.0, "net_dealer_gex_usd": -40_000_000.0},
            ],
        )

        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            obs_path = Path(directory) / "spx_king_observations.jsonl"
            try:
                store.save_snapshot(snap_open, t_open)
                open_ev = {
                    "status": "SHADOW_OPEN",
                    "simulation_id": "2026-12-01T10:10:00-05:00",
                    "side": "PUT_CREDIT",
                    "short_strike": 5985.0,
                    "long_strike": 5980.0,
                    "invalidation_spot": 5995.0,
                    "expiration": session,
                }
                rec_open = record_king_open(store, open_ev, t_open, log_path=obs_path)
                self.assertEqual(rec_open["open_king"]["king_strike"], 6010.0)
                self.assertTrue(rec_open["king_favorable"])

                store.save_snapshot(snap_close, t_close)
                close_ev = {
                    "status": "SHADOW_CLOSE",
                    "simulation_id": "2026-12-01T10:10:00-05:00",
                    "side": "PUT_CREDIT",
                    "short_strike": 5985.0,
                    "long_strike": 5980.0,
                    "expiration": session,
                    "reason": "SPOT_INVALIDATION",
                    "realized_pnl_usd": -65.0,
                }
                rec_close = record_king_close(store, close_ev, 5994.0, t_close, log_path=obs_path)
                self.assertTrue(rec_close["king_unchanged"])
                self.assertTrue(rec_close["king_still_favorable"])

                # Before 30m elapses -> not flushed yet
                self.assertEqual(
                    flush_king_followups(store, 5998.0, t_close + timedelta(minutes=15), log_path=obs_path),
                    [],
                )

                # At +30m -> price magnetized back to 6008 (> 5985 short strike)
                store.save_snapshot(snap_30m, t_30m)
                flushed = flush_king_followups(store, 6008.0, t_30m, log_path=obs_path)
                self.assertEqual(len(flushed), 1)
                self.assertTrue(flushed[0]["would_have_stayed_otm"])
                self.assertTrue(flushed[0]["magnetized_back_to_king"])

                rows = [json.loads(line) for line in obs_path.read_text(encoding="utf-8").splitlines()]
                self.assertEqual([r["event"] for r in rows], ["OPEN", "CLOSE", "POST_STOP_30M"])
            finally:
                store.close()

    def test_run_once_handles_live_quote_latency_after_pre_quote_clock(self):
        client = FakeClient([self.example["heatmap_now"]], self.example["bars"])
        client.now = self.now + timedelta(milliseconds=300)
        clocks = iter([
            self.now + timedelta(milliseconds=100),
            self.now + timedelta(milliseconds=500),
        ])
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "monitor.sqlite3")
            book = ShadowBook(Path(directory) / "shadow.sqlite3")
            store.save_snapshot(self.example["heatmap_30m_ago"], self.now - timedelta(minutes=30))
            try:
                result = run_once(client, store, self.now, now_fn=lambda: next(clocks))
                self.assertEqual(result["status"], "RESEARCH_CANDIDATE")
                opened = book.open_from_candidate(result, self.now)
                self.assertEqual(opened["status"], "SHADOW_OPEN")
            finally:
                book.close()
                store.close()

    def test_compute_invalidation_spot_buffers_two_bars_and_caps_inside_short_strike(self):
        # Dec 4 CALL_CREDIT 7335 case: b2_high=7330.22, b1_high=7325.69, atr=17.5 -> min(7334.60, 7333.0) = 7333.0
        bars_call = [
            {"open": 7318.86, "high": 7330.22, "low": 7312.83, "close": 7325.79},
            {"open": 7325.47, "high": 7325.69, "low": 7309.80, "close": 7313.42},
        ]
        self.assertEqual(compute_invalidation_spot(bars_call, 7335.0, 17.5, "CALL_CREDIT"), 7333.0)

        # PUT_CREDIT with tighter ATR: max(7307.0 - 0.50*8 = 7303.0, 7295+2=7297) = 7303.0
        bars_put = [
            {"open": 7312.0, "high": 7318.0, "low": 7307.0, "close": 7314.0},
            {"open": 7314.0, "high": 7320.0, "low": 7310.0, "close": 7318.0},
        ]
        self.assertEqual(compute_invalidation_spot(bars_put, 7295.0, 8.0, "PUT_CREDIT"), 7303.0)

    def test_select_strikes_enforces_125_atr_otm_distance(self):
        bars = self.example["bars"]
        # CALL_CREDIT: max(bar[-1].high=6002, spot=6000 + 1.25*10 = 6012.5) -> ceil(6012.5/5)*5 = 6015
        short_c, long_c, _ = select_strikes(bars, spot=6000.0, atr=10.0, side="CALL_CREDIT")
        self.assertEqual((short_c, long_c), (6015.0, 6020.0))
        # PUT_CREDIT: min(bar[-1].low=5998, spot=6004 - 1.25*10 = 5991.5) -> floor(5991.5/5)*5 = 5990
        short_p, long_p, _ = select_strikes(bars, spot=6004.0, atr=10.0, side="PUT_CREDIT")
        self.assertEqual((short_p, long_p), (5990.0, 5985.0))

    def test_filter_shadow_discord_event_debounces_single_miss_and_resets_on_hold(self):
        streaks = {}
        urgent = {"status": "SHADOW_URGENT_REVIEW", "reason": "closing quote unavailable"}
        # Single transient miss is suppressed from Discord fault alert
        self.assertIsNone(filter_shadow_discord_event(urgent, streaks))
        self.assertEqual(streaks, {"spx-open-position": 1})

        # Recovery on next minute resets miss streak
        self.assertIsNone(filter_shadow_discord_event({"status": "SHADOW_HOLD", "simulation_id": "s1"}, streaks))
        self.assertEqual(streaks, {})

        # Two consecutive misses trigger Discord fault alert
        self.assertIsNone(filter_shadow_discord_event(urgent, streaks))
        emitted = filter_shadow_discord_event(urgent, streaks)
        self.assertEqual(emitted, urgent)

        # Open/close events pass immediately and reset streaks
        opened = {"status": "SHADOW_OPEN", "simulation_id": "s2"}
        self.assertEqual(filter_shadow_discord_event(opened, streaks), opened)
        self.assertEqual(streaks, {})

    def test_p1_12_session_end_open_position_priority_and_urgent_fault_alert(self):
        candidate = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "bucket_at": (self.now - timedelta(minutes=5)).isoformat(),
            "side": "PUT_CREDIT",
            "invalidation_spot": 6000.0,
            "quote": {
                "short_strike": 5980.0, "long_strike": 5975.0,
                "short_bid": 2.5, "short_ask": 2.6, "long_bid": 1.3, "long_ask": 1.4,
                "quoted_at": self.now.isoformat(),
            },
        }
        t_end = datetime(2026, 11, 11, 13, 1, 0, tzinfo=ET)

        # 1) Past 13:00 ET with valid exit quotes closes cleanly without fetching 5m heatmaps/bars
        class EndExitClient:
            def __init__(self, fail_quotes=False):
                self.fail_quotes = fail_quotes
                self.quote_calls = 0

            def index_price_now(self, ticker):
                return {"data": {"ticker": "SPX", "as_of": t_end.isoformat(), "index_points": 6010.0}}

            def option_quotes(self, symbols):
                self.quote_calls += 1
                if self.fail_quotes:
                    raise NightwatchError("HTTP 429 rate limited")
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "ask_usd": 0.4, "bid_usd": 0.3, "quoted_at": t_end.isoformat()},
                    {"contract_symbol": symbols[1], "bid_usd": 0.0, "ask_usd": 0.1, "quoted_at": t_end.isoformat()},
                ], "unavailable": []}}

        with tempfile.TemporaryDirectory() as td:
            b1 = ShadowBook(Path(td) / "s1.sqlite3")
            try:
                b1.open_from_candidate(candidate, self.now)
                res_ok = handle_session_end_open_position(EndExitClient(), b1, t_end, max_retries=2, sleep_fn=lambda _: None)
                self.assertEqual(res_ok["status"], "SHADOW_CLOSE")
                self.assertEqual(res_ok["reason"], "TIME_EXIT_13_ET")
                self.assertIsNone(b1.open_position())
            finally:
                b1.close()

            # 2) Persistent 429 leaves position OPEN (never fabricates price) & sends urgent fault alert
            b2 = ShadowBook(Path(td) / "s2.sqlite3")
            alerts = []
            try:
                b2.open_from_candidate(candidate, self.now)
                c_fail = EndExitClient(fail_quotes=True)
                res_fail = handle_session_end_open_position(
                    c_fail, b2, t_end, max_retries=2, sleep_fn=lambda _: None, deliver_fn=lambda ev: alerts.append(ev)
                )
                self.assertEqual(res_fail["status"], "UNRESOLVED_OPEN_POSITION")
                self.assertEqual(c_fail.quote_calls, 2)
                self.assertIsNotNone(b2.open_position())
                self.assertEqual(len(alerts), 1)
                self.assertEqual(alerts[0]["event_type"], "fault")
            finally:
                b2.close()

    def test_p2_01_shared_rate_limit_coordinator_and_full_429_cooldown(self):
        import io
        from urllib.error import HTTPError
        from email.message import Message
        from nightwatch_client import NightwatchClient, NightwatchError, RateLimitCoordinator, parse_retry_after_seconds
        from nightwatch_stream import dealer_gex_live

        # Verify Retry-After is never truncated down to 60s
        self.assertAlmostEqual(parse_retry_after_seconds("120"), 120.0)

        clock = [1000.0]
        sleeps = []

        def fake_time():
            return clock[0]

        def fake_sleep(sec):
            sleeps.append(sec)
            clock[0] += float(sec)

        class _Resp:
            def __init__(self, body_dict):
                self._raw = json.dumps(body_dict).encode("utf-8")
                self.headers = {}
                self.status = 200

            def read(self):
                return self._raw

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def ok_opener(req, timeout=15):
            if "discover" in req.full_url:
                return _Resp({"data": {"quota": {"monthly_remaining": 5000}}})
            if "dealer-gex" in req.full_url:
                return _Resp({"data": {"ticker": "SPX", "strikes": []}})
            return _Resp({"data": {"ok": True}})

        def opener_429_120s(req, timeout=15):
            hdrs = Message()
            hdrs["Retry-After"] = "120"
            raise HTTPError(req.full_url, 429, "Too Many Requests", hdrs, io.BytesIO(b"{}"))

        with tempfile.TemporaryDirectory() as td:
            rl_path = Path(td) / "rate_limit.json"
            coord1 = RateLimitCoordinator(rl_path, max_rpm=55, min_snapshot_interval_sec=1.05, min_interval_sec=0.25, time_fn=fake_time, sleep_fn=fake_sleep)
            coord2 = RateLimitCoordinator(rl_path, max_rpm=55, min_snapshot_interval_sec=1.05, min_interval_sec=0.25, time_fn=fake_time, sleep_fn=fake_sleep)

            c1 = NightwatchClient(key="k", opener=ok_opener, coordinator=coord1, time_fn=fake_time, sleep_fn=fake_sleep)
            c2 = NightwatchClient(key="k", opener=ok_opener, coordinator=coord2, time_fn=fake_time, sleep_fn=fake_sleep)

            # Snapshot requests from two separate clients share >= 1.05s cooldown
            c1.heatmap_snapshot("SPX")
            c2.heatmap_snapshot("SPX")
            self.assertTrue(any(abs(s - 1.05) < 0.05 for s in sleeps))

            # Long 429 Retry-After (120s) fails cleanly on c_429 and blocks c2 for full 120s (not 60s)
            clock[0] += 1.0
            sleeps.clear()
            c_429 = NightwatchClient(key="k", opener=opener_429_120s, coordinator=coord1, time_fn=fake_time, sleep_fn=fake_sleep)
            with self.assertRaises(NightwatchError) as ctx:
                c_429.discover()
            self.assertEqual(ctx.exception.retry_after_seconds, 120.0)
            self.assertEqual(sleeps, [])  # raised without retrying early

            # Second client (and dealer_gex_live) see full 120s cooldown
            c2.discover()
            self.assertTrue(any(s >= 119.0 for s in sleeps))
            dealer_gex_live("k", ticker="SPX", opener=ok_opener, coordinator=coord2)

            # R2-01: stream_token 429 Retry-After=90 propagates cooldown to second client
            sleeps.clear()
            clock[0] += 1.0
            def token_429(req, timeout=15):
                hdrs = Message()
                hdrs["Retry-After"] = "90"
                raise HTTPError(req.full_url, 429, "Too Many Requests", hdrs, io.BytesIO(b"{}"))
            from nightwatch_stream import stream_token
            with self.assertRaises(NightwatchError) as tok_ctx:
                stream_token("k", opener=token_429, coordinator=coord1)
            self.assertEqual(tok_ctx.exception.retry_after_seconds, 90.0)
            c2.discover()
            self.assertTrue(any(s >= 89.0 for s in sleeps))

    def test_r0_06_spx_half_day_early_close_and_entry_cutoff(self):
        from spread_exit import SpreadPosition, evaluate_exit
        from market_calendar import spx_vertical_entry_cutoff_hm, spx_vertical_flat_by_hm

        # 2026-12-24 is NYSE 13:00 ET early-close day -> flatten at 12:40 ET, entry cutoff at 12:10 ET
        t_half_1239 = datetime(2026, 12, 24, 12, 39, 0, tzinfo=ET)
        t_half_1240 = datetime(2026, 12, 24, 12, 40, 0, tzinfo=ET)
        self.assertEqual(spx_vertical_flat_by_hm(t_half_1240.date()), (12, 40))
        self.assertEqual(spx_vertical_entry_cutoff_hm(t_half_1240.date()), (12, 10))

        pos = SpreadPosition(credit_usd=0.90, width_points=5.0, quantity=1, side="PUT_CREDIT", invalidation_spot=5985.0)
        d_hold = evaluate_exit(pos, short_ask=0.80, long_bid=0.10, spot=6005.0, quote_age_seconds=1.0, now=t_half_1239, short_bid=0.70, long_ask=0.20)
        self.assertFalse(d_hold.close)
        d_flat = evaluate_exit(pos, short_ask=0.80, long_bid=0.10, spot=6005.0, quote_age_seconds=1.0, now=t_half_1240, short_bid=0.70, long_ask=0.20)
        self.assertTrue(d_flat.close)
        self.assertEqual(d_flat.reason, "TIME_EXIT_EARLY_CLOSE_ET")

    def test_t1_04_and_t2_02_session_end_priority_deadline_and_finalize(self):
        import io
        from email.message import Message
        from nightwatch_client import RateLimitCoordinator
        from market_monitor import Store, _finalize_session_end_exit

        t_open = datetime(2026, 12, 3, 10, 35, 0, tzinfo=ET)
        t_end = datetime(2026, 12, 3, 13, 0, 25, tzinfo=ET)
        cand = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "side": "PUT_CREDIT",
            "spot_usd": 6010.0,
            "invalidation_spot": 5985.0,
            "bucket_at": t_open.isoformat(),
            "structures": ["B"],
            "quote": {
                "root": "SPXW", "right": "P", "short_strike": 5990.0, "long_strike": 5985.0,
                "short_bid": 1.40, "short_ask": 1.50, "long_bid": 0.45, "long_ask": 0.50,
                "quoted_at": t_open.isoformat(),
            },
        }

        class SlowSpotGoodQuotesClient:
            def __init__(self):
                self.spot_calls = 0
                self.quote_calls = 0

            def index_price_now(self, ticker="SPX", **kw):
                self.spot_calls += 1
                raise NightwatchError("spot timed out")

            def option_quotes(self, symbols, **kw):
                self.quote_calls += 1
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "ask_usd": 0.40, "bid_usd": 0.30, "quoted_at": t_end.isoformat()},
                    {"contract_symbol": symbols[1], "bid_usd": 0.0, "ask_usd": 0.10, "quoted_at": t_end.isoformat()},
                ], "unavailable": []}}

        with tempfile.TemporaryDirectory() as td:
            book = ShadowBook(Path(td) / "s_prio.sqlite3")
            store = Store(Path(td) / "m_prio.sqlite3")
            try:
                book.open_from_candidate(cand, t_open)
                c = SlowSpotGoodQuotesClient()
                res = handle_session_end_open_position(c, book, t_end, max_retries=2, max_total_seconds=5.0, sleep_fn=lambda _: None)
                self.assertEqual(res["status"], "SHADOW_CLOSE")
                self.assertEqual(res["reason"], "TIME_EXIT_13_ET")
                self.assertEqual(c.quote_calls, 1)
                self.assertEqual(c.spot_calls, 0)  # never blocked on spot first

                # T2-02: _finalize_session_end_exit delivers shadow_close alert and maps UNRESOLVED -> exit_code 2
                delivered = []
                rc_ok = _finalize_session_end_exit(
                    store, res, last_spot_usd=6010.0, now=t_end,
                    discord_enabled=True, session_et="2026-12-03",
                    deliver_fn=lambda ev: delivered.append(ev) or "sent",
                )
                self.assertEqual(rc_ok, 0)
                self.assertEqual(len(delivered), 1)
                self.assertEqual(delivered[0]["event_type"], "shadow_close")
                rc_err = _finalize_session_end_exit(
                    store, {"status": "UNRESOLVED_OPEN_POSITION", "reason": "fail"},
                    last_spot_usd=6010.0, now=t_end, discord_enabled=True, session_et="2026-12-03",
                    deliver_fn=lambda ev: delivered.append(ev) or "sent",
                )
                self.assertEqual(rc_err, 2)

                # T1-04: NightwatchClient with deadline_ts aborts fast when 429 cooldown > budget
                clock = [1000.0]
                sleeps = []
                coord = RateLimitCoordinator(Path(td) / "rl.json", time_fn=lambda: clock[0], sleep_fn=lambda s: sleeps.append(s))
                coord.record_rate_limit(30.0)
                def _unused_opener(req, timeout=15):
                    return io.BytesIO(b"{}")
                nc = NightwatchClient(key="k", opener=_unused_opener, coordinator=coord, time_fn=lambda: clock[0], sleep_fn=lambda s: sleeps.append(s))
                with self.assertRaisesRegex(NightwatchError, "deadline"):
                    nc.option_quotes(["SPXW261203P05990000"], max_attempts=1, deadline_ts=clock[0] + 5.0)
                self.assertEqual(sleeps, [])

                # U1-03: Response arriving AFTER deadline (clock advances 21s > 20s inside opener) MUST NOT commit SHADOW_CLOSE
                book2 = ShadowBook(Path(td) / "s_u103.sqlite3")
                alerts_u103 = []
                try:
                    book2.open_from_candidate(cand, t_open)
                    clock2 = [2000.0]

                    class _RespOk:
                        status = 200
                        headers = {}
                        def __init__(self, body):
                            self._b = json.dumps(body).encode("utf-8")
                        def read(self):
                            return self._b
                        def __enter__(self):
                            return self
                        def __exit__(self, *a):
                            return False

                    def slow_opener(req, timeout=15):
                        clock2[0] += 21.0
                        return _RespOk({"_meta": {"stale": False}, "data": {"quotes": [
                            {"contract_symbol": "SPXW261203P05990000", "ask_usd": 0.40, "bid_usd": 0.30, "quoted_at": t_end.isoformat()},
                            {"contract_symbol": "SPXW261203P05985000", "bid_usd": 0.0, "ask_usd": 0.10, "quoted_at": t_end.isoformat()},
                        ], "unavailable": []}})

                    nc_slow = NightwatchClient(
                        key="k",
                        opener=slow_opener,
                        coordinator=RateLimitCoordinator(Path(td) / "rl2.json", time_fn=lambda: clock2[0], sleep_fn=lambda s: None),
                        time_fn=lambda: clock2[0],
                        sleep_fn=lambda s: None,
                    )
                    res_late = handle_session_end_open_position(
                        nc_slow,
                        book2,
                        t_end,
                        max_retries=2,
                        max_total_seconds=20.0,
                        sleep_fn=lambda _: None,
                        deliver_fn=lambda ev: alerts_u103.append(ev),
                        mono_fn=lambda: clock2[0],
                    )
                    self.assertEqual(res_late["status"], "UNRESOLVED_OPEN_POSITION")
                    self.assertIsNotNone(book2.open_position())
                    self.assertEqual(len(alerts_u103), 1)
                    self.assertEqual(alerts_u103[0]["event_type"], "fault")
                finally:
                    book2.close()
            finally:
                book.close()
                store.close()

    def test_v1_03_sqlite_write_lock_exceeding_deadline_rolls_back(self):
        t_open = datetime(2026, 12, 3, 10, 5, tzinfo=ET)
        t_end = datetime(2026, 12, 3, 13, 0, tzinfo=ET)
        with tempfile.TemporaryDirectory() as td:
            db_v103 = Path(td) / "v103_lock.sqlite3"
            book_lock = ShadowBook(db_v103)
            try:
                obs_lock = {
                    "status": "RESEARCH_CANDIDATE",
                    "new_observation": True,
                    "bucket_at": t_open.isoformat(),
                    "side": "PUT_CREDIT",
                    "invalidation_spot": 5990.0,
                    "quote": {
                        "short_symbol": "SPXW261203P05990000", "long_symbol": "SPXW261203P05985000",
                        "short_strike": 5990.0, "long_strike": 5985.0,
                        "short_bid": 1.4, "short_ask": 1.5, "long_bid": 0.3, "long_ask": 0.4,
                        "quoted_at": t_open.isoformat(),
                    },
                }
                book_lock.open_from_candidate(obs_lock, t_open)

                class _FastQuoteClient:
                    def option_quotes(self, symbols):
                        return {"_meta": {"stale": False}, "data": {"quotes": [
                            {"contract_symbol": "SPXW261203P05990000", "ask_usd": 0.40, "bid_usd": 0.30, "quoted_at": t_end.isoformat()},
                            {"contract_symbol": "SPXW261203P05985000", "bid_usd": 0.0, "ask_usd": 0.10, "quoted_at": t_end.isoformat()},
                        ], "unavailable": []}}

                import sqlite3
                import threading
                import time as _real_time

                blocker = sqlite3.connect(db_v103, check_same_thread=False)
                blocker.execute("BEGIN IMMEDIATE")

                def _release_later():
                    _real_time.sleep(0.8)
                    blocker.rollback()
                    blocker.close()

                th = threading.Thread(target=_release_later, daemon=True)
                th.start()
                alerts_lock: list[dict] = []
                res_locked = handle_session_end_open_position(
                    _FastQuoteClient(),
                    book_lock,
                    t_end,
                    max_retries=1,
                    max_total_seconds=0.5,
                    sleep_fn=lambda _: None,
                    deliver_fn=lambda ev: alerts_lock.append(ev),
                    mono_fn=_real_time.monotonic,
                )
                th.join(timeout=2.0)
                self.assertEqual(res_locked["status"], "UNRESOLVED_OPEN_POSITION")
                self.assertIsNotNone(book_lock.open_position())
                self.assertEqual(len(alerts_lock), 1)
                self.assertEqual(alerts_lock[0]["event_type"], "fault")

                # When lock releases within budget (0.15s < 1.5s budget), session-end cleanly closes once
                blocker2 = sqlite3.connect(db_v103, check_same_thread=False)
                blocker2.execute("BEGIN IMMEDIATE")

                def _release_fast():
                    _real_time.sleep(0.15)
                    blocker2.rollback()
                    blocker2.close()

                th2 = threading.Thread(target=_release_fast, daemon=True)
                th2.start()
                alerts_ok: list[dict] = []
                res_unlocked = handle_session_end_open_position(
                    _FastQuoteClient(),
                    book_lock,
                    t_end,
                    max_retries=2,
                    max_total_seconds=1.5,
                    sleep_fn=lambda _: None,
                    deliver_fn=lambda ev: alerts_ok.append(ev),
                    mono_fn=_real_time.monotonic,
                )
                th2.join(timeout=2.0)
                self.assertEqual(res_unlocked["status"], "SHADOW_CLOSE")
                self.assertIsNone(book_lock.open_position())
                self.assertEqual(alerts_ok, [])
            finally:
                book_lock.close()

    def test_shadow_book_records_strategy_version_without_backfilling_legacy(self):
        import sqlite3
        from spx_vertical import STRATEGY_VERSION

        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "shadow.sqlite3"
            conn = sqlite3.connect(db_path)
            try:
                conn.execute("""CREATE TABLE positions (
                    id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                    side TEXT NOT NULL DEFAULT 'PUT_CREDIT',
                    short_symbol TEXT NOT NULL, long_symbol TEXT NOT NULL,
                    short_strike REAL NOT NULL, long_strike REAL NOT NULL,
                    credit_points REAL NOT NULL, width_points REAL NOT NULL,
                    invalidation_spot REAL NOT NULL, opened_at TEXT NOT NULL,
                    open_quote_at TEXT NOT NULL, closed_at TEXT, close_quote_at TEXT,
                    debit_points REAL, realized_pnl_usd REAL, close_reason TEXT)""")
                conn.execute("""INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points,
                    invalidation_spot, opened_at, open_quote_at, closed_at, close_quote_at,
                    debit_points, realized_pnl_usd, close_reason
                ) VALUES ('legacy-1', '2026-11-10', 'CLOSED', 'PUT_CREDIT', 'S1', 'L1',
                          5980, 5975, 1.2, 5.0, 5990.0, '2026-11-10T15:00:00+00:00',
                          '2026-11-10T15:00:00+00:00', '2026-11-10T16:00:00+00:00',
                          '2026-11-10T16:00:00+00:00', 0.4, 76.0, 'TIME_EXIT_13_ET')""")
                conn.commit()
            finally:
                conn.close()

            book = ShadowBook(db_path)
            try:
                candidate = {
                    "status": "RESEARCH_CANDIDATE",
                    "new_observation": True,
                    "bucket_at": (self.now - timedelta(minutes=5)).isoformat(),
                    "side": "PUT_CREDIT",
                    "invalidation_spot": 6000.0,
                    "quote": {
                        "short_strike": 5980.0, "long_strike": 5975.0,
                        "short_bid": 2.5, "short_ask": 2.6, "long_bid": 1.3, "long_ask": 1.4,
                        "quoted_at": self.now.isoformat(),
                    },
                }
                opened = book.open_from_candidate(candidate, self.now)
                self.assertEqual(opened["strategy_version"], STRATEGY_VERSION)
                rows = dict(book.db.execute("SELECT id, strategy_version FROM positions").fetchall())
                self.assertIsNone(rows["legacy-1"])
                self.assertEqual(rows[candidate["bucket_at"]], STRATEGY_VERSION)
            finally:
                book.close()


if __name__ == "__main__":
    unittest.main()
