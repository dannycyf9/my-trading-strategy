import unittest
import io
import json
import tempfile
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

from discord_notifier import DeliveryError, build_message, build_payload, deliver
from spx_vertical import evaluate
from spread_exit import SpreadPosition, evaluate_exit

ET = ZoneInfo("America/New_York")


def fixture(now):
    bars = []
    for i in range(15):
        end = now - timedelta(minutes=5 * (14 - i))
        bars.append({"end_at": end.isoformat(), "open": 6000, "high": 6005,
                     "low": 5995, "close": 6001})
    bars[-2].update(open=5999, close=6004)
    bars[-1].update(open=6002, close=6004, low=6000)

    def snap(stamp, values):
        return {"data": {"ticker": "SPX", "generated_at": stamp.isoformat(),
                         "session_date_et": now.date().isoformat(), "spot_usd": 6004,
                         "expirations": [now.date().isoformat()],
                         "cells": [{"expiration": now.date().isoformat(), "strike_usd": k,
                                    "net_dealer_gex_usd": v * 1000000} for k, v in values.items()]}}

    return {"bars": bars,
            "heatmap_30m_ago": snap(now - timedelta(minutes=35), {6015: 15, 5990: 45, 6025: -20, 5980: -20}),
            "heatmap_now": snap(now - timedelta(minutes=5), {6015: 40, 5990: 20, 6025: -20, 5980: -20}),
            "side": "PUT_CREDIT", "sleeve_equity_usd": 5000, "session_high_usd": 6005,
            "quote": {"root": "SPXW", "right": "P", "short_strike": 5980,
                      "long_strike": 5975, "short_bid": 2.5, "short_ask": 2.6,
                      "long_bid": 1.4, "long_ask": 1.5,
                      "quoted_at": now.isoformat()}}


def bearish_fixture(now):
    bars = []
    for i in range(15):
        end = now - timedelta(minutes=5 * (14 - i))
        bars.append({"end_at": end.isoformat(), "open": 6000, "high": 6005,
                     "low": 5995, "close": 5999})
    bars[-2].update(open=6001, close=5996)
    bars[-1].update(open=5998, close=5996, high=6000)

    def snap(stamp, values):
        return {"data": {"ticker": "SPX", "generated_at": stamp.isoformat(),
                         "session_date_et": now.date().isoformat(), "spot_usd": 5996,
                         "expirations": [now.date().isoformat()],
                         "cells": [{"expiration": now.date().isoformat(), "strike_usd": k,
                                    "net_dealer_gex_usd": v * 1000000} for k, v in values.items()]}}

    return {"bars": bars,
            "heatmap_30m_ago": snap(now - timedelta(minutes=35), {5985: 15, 6010: 45, 5975: -20, 6020: -20}),
            "heatmap_now": snap(now - timedelta(minutes=5), {5985: 40, 6010: 20, 5975: -20, 6020: -20}),
            "side": "CALL_CREDIT", "sleeve_equity_usd": 5000,
            "session_high_usd": 6005, "session_low_usd": 5995,
            "quote": {"root": "SPXW", "right": "C", "short_strike": 6010,
                      "long_strike": 6015, "short_bid": 2.5, "short_ask": 2.6,
                      "long_bid": 1.4, "long_ask": 1.5,
                      "quoted_at": now.isoformat()}}


class StrategyTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 10, 30, tzinfo=ET)

    def test_bullish_structure_does_not_authorize_call_credit(self):
        p = fixture(self.now)
        p["side"] = "CALL_CREDIT"
        out = evaluate(p, self.now)
        self.assertIn("A_gamma_forward_breakout", out.structures)
        self.assertEqual(out.status, "NO_TRADE")

    def test_missing_visible_node_fails_closed(self):
        p = fixture(self.now)
        p["heatmap_now"]["data"]["cells"].pop()
        self.assertEqual(evaluate(p, self.now).status, "NO_TRADE")

    def test_stale_data_fails_closed(self):
        p = fixture(self.now)
        p["heatmap_now"]["data"]["generated_at"] = (self.now - timedelta(minutes=15)).isoformat()
        self.assertEqual(evaluate(p, self.now).status, "NO_TRADE")

    def test_quote_and_short_strike_guard(self):
        p = fixture(self.now)
        p["quote"]["long_strike"] = 5985
        self.assertEqual(evaluate(p, self.now).status, "NO_TRADE")

    def test_valid_candidate_is_one_contract(self):
        p = fixture(self.now)
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "CANDIDATE_PUT_CREDIT")
        self.assertEqual(out.side, "PUT_CREDIT")
        self.assertEqual(out.max_contracts, 1)

    def test_bearish_structure_authorizes_call_credit(self):
        p = bearish_fixture(self.now)
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "CANDIDATE_CALL_CREDIT")
        self.assertEqual(out.side, "CALL_CREDIT")
        self.assertEqual(out.max_contracts, 1)
        self.assertIn("A_bear_gamma_downward_breakout", out.structures)

    def test_put_credit_blocked_below_session_open_or_vwap(self):
        p = fixture(self.now)
        p["bars"][0]["open"] = 6004.5
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "NO_TRADE")
        self.assertIn("spot below session open or VWAP proxy", out.reasons)

    def test_thin_credit_and_wide_spread_rejected(self):
        p = fixture(self.now)
        p["quote"]["short_bid"] = 1.90
        p["quote"]["long_ask"] = 1.50
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "NO_TRADE")
        self.assertIn("no valid executable credit >= $0.50", out.reasons)

        p_gross_50 = fixture(self.now)
        p_gross_50["quote"].update(short_bid=2.00, short_ask=2.10, long_bid=1.40, long_ask=1.50)
        self.assertEqual(evaluate(p_gross_50, self.now).status, "NO_TRADE")

        p_ok = fixture(self.now)
        p_ok["quote"]["short_bid"] = 2.10
        p_ok["quote"]["short_ask"] = 2.20
        p_ok["quote"]["long_bid"] = 1.40
        p_ok["quote"]["long_ask"] = 1.50
        self.assertEqual(evaluate(p_ok, self.now).status, "CANDIDATE_PUT_CREDIT")

        # P1-04: 10-pt width gross credit 5.10 -> net 5.00, stressed loss $514 > $500 -> rejected; gross 5.24 -> accepted
        p_10w_bad = fixture(self.now)
        p_10w_bad["quote"].update(long_strike=5970, short_bid=6.60, short_ask=6.70, long_bid=1.40, long_ask=1.50)
        self.assertEqual(evaluate(p_10w_bad, self.now).status, "NO_TRADE")

        p_10w_ok = fixture(self.now)
        p_10w_ok["quote"].update(long_strike=5970, short_bid=6.74, short_ask=6.84, long_bid=1.40, long_ask=1.50)
        self.assertEqual(evaluate(p_10w_ok, self.now).status, "CANDIDATE_PUT_CREDIT")

        # P0-09: crossed short/long legs, missing counter-quotes, NaN fail closed; long_bid=0.0 succeeds
        p_inv_short = fixture(self.now)
        p_inv_short["quote"].update(short_bid=2.50, short_ask=1.00, long_bid=1.90, long_ask=1.50)
        self.assertEqual(evaluate(p_inv_short, self.now).status, "NO_TRADE")

        p_inv_long = fixture(self.now)
        p_inv_long["quote"].update(short_bid=2.50, short_ask=2.60, long_bid=1.90, long_ask=1.50)
        self.assertEqual(evaluate(p_inv_long, self.now).status, "NO_TRADE")

        p_missing_counter = fixture(self.now)
        p_missing_counter["quote"].pop("short_ask")
        self.assertEqual(evaluate(p_missing_counter, self.now).status, "NO_TRADE")

        p_nan = fixture(self.now)
        p_nan["quote"]["long_bid"] = float("nan")
        self.assertEqual(evaluate(p_nan, self.now).status, "NO_TRADE")

        p_zero_long = fixture(self.now)
        p_zero_long["quote"].update(short_bid=0.70, short_ask=0.80, long_bid=0.0, long_ask=0.10)
        self.assertEqual(evaluate(p_zero_long, self.now).status, "CANDIDATE_PUT_CREDIT")

        p2 = fixture(self.now)
        p2["quote"]["short_ask"] = 3.2
        p2["quote"]["long_bid"] = 1.0
        out2 = evaluate(p2, self.now)
        self.assertEqual(out2.status, "NO_TRADE")
        self.assertIn("spread bid-ask friction too wide", out2.reasons)

    def test_exit_loss_and_time(self):
        pos = SpreadPosition(1, 5, 1, "PUT_CREDIT", 5980)
        x1 = evaluate_exit(pos, short_ask=3, long_bid=0.5, spot=6000,
                           quote_age_seconds=2, now=self.now)
        self.assertFalse(x1.close)
        self.assertEqual(x1.loss_breach_hits, 1)
        pos2 = SpreadPosition(1, 5, 1, "PUT_CREDIT", 5980, loss_breach_hits=x1.loss_breach_hits)
        x2 = evaluate_exit(pos2, short_ask=3, long_bid=0.5, spot=6000,
                           quote_age_seconds=2, now=self.now)
        self.assertTrue(x2.close)
        self.assertEqual(x2.reason, "LOSS_LIMIT_125_PER_CONTRACT")
        x = evaluate_exit(pos, short_ask=0.7, long_bid=0.3, spot=6000,
                          quote_age_seconds=2, now=self.now.replace(hour=13))
        self.assertEqual(x.reason, "TIME_EXIT_13_ET")

    def test_exit_trailing_ratchet_and_fee_deduction(self):
        pos = SpreadPosition(1.0, 5.0, 1, "PUT_CREDIT", 5980)
        arm = evaluate_exit(pos, short_ask=0.50, long_bid=0.0, spot=6000,
                            quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertFalse(arm.close)
        self.assertTrue(arm.arm_trailing)
        self.assertEqual(arm.reason, "HOLD_TRAILING_ARMED")
        self.assertEqual(arm.estimated_pnl_usd, 46.0)

        armed_pos = SpreadPosition(1.0, 5.0, 1, "PUT_CREDIT", 5980, trailing_armed=True)
        mid = evaluate_exit(armed_pos, short_ask=0.60, long_bid=0.0, spot=6000,
                            quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertFalse(mid.close)
        self.assertFalse(mid.arm_trailing)
        self.assertEqual(mid.reason, "HOLD")

        locked = evaluate_exit(armed_pos, short_ask=0.75, long_bid=0.0, spot=6000,
                               quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertTrue(locked.close)
        self.assertEqual(locked.reason, "TRAILING_PROFIT_LOCK_25_PERCENT")
        self.assertEqual(locked.estimated_pnl_usd, 21.0)

        tp75 = evaluate_exit(armed_pos, short_ask=0.25, long_bid=0.0, spot=6000,
                             quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertTrue(tp75.close)
        self.assertEqual(tp75.reason, "TAKE_PROFIT_75_PERCENT_CREDIT")
        self.assertEqual(tp75.estimated_pnl_usd, 71.0)

    def test_discord_fill_requires_broker_order_id(self):
        event = {"event_type": "filled", "signal_id": "s1",
                 "session_date_et": "2026-11-11"}
        with self.assertRaises(ValueError):
            build_message(event)
        with self.assertRaises(ValueError):
            build_payload(event)

    def test_discord_build_payload_rich_embeds(self):
        open_ev = {
            "event_type": "shadow_open",
            "title_prefix": "GEX 方向买方",
            "signal_id": "PLTR:2026-12-01T15:40:00+00:00",
            "session_date_et": "2026-12-01",
            "ticker": "PLTR",
            "contract": "PLTR261204C00177500 × 1",
            "entry_price": "$4.75",
        }
        p_open = build_payload(open_ev)
        self.assertEqual(p_open["allowed_mentions"], {"parse": []})
        self.assertEqual(p_open["embeds"][0]["color"], 0x22C55E)
        self.assertIn("🟢", p_open["embeds"][0]["title"])
        self.assertIn("非券商订单", p_open["embeds"][0]["footer"]["text"])
        self.assertGreaterEqual(len(p_open["embeds"][0]["fields"]), 2)

        close_win = {
            "event_type": "shadow_close",
            "title_prefix": "GEX 方向买方",
            "signal_id": "win-close",
            "session_date_et": "2026-12-01",
            "ticker": "PLTR",
            "roi_pct": "+21.6%",
            "realized_pnl_usd": 95.0,
        }
        p_win = build_payload(close_win)
        self.assertEqual(p_win["embeds"][0]["color"], 0x22C55E)
        self.assertIn("✅", p_win["embeds"][0]["title"])

        close_loss = {
            "event_type": "shadow_close",
            "title_prefix": "Flow 异动归因",
            "signal_id": "loss-close",
            "session_date_et": "2026-12-01",
            "ticker": "NVDA",
            "roi_pct": "-21.9%",
            "realized_pnl_usd": -250.16,
        }
        p_loss = build_payload(close_loss)
        self.assertEqual(p_loss["embeds"][0]["color"], 0xEF4444)
        self.assertIn("❌", p_loss["embeds"][0]["title"])

        captured_bodies = []

        def opener(request, timeout):
            captured_bodies.append(json.loads(request.data.decode("utf-8")))
            return io.BytesIO(b'{"id":"embed-msg-1"}')

        with tempfile.TemporaryDirectory() as directory:
            with patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL":
                                            f"https://discord.com/api/webhooks/{123}/test-token"}):
                status = deliver(open_ev, db_path=directory + "/events.sqlite3", opener=opener)
                self.assertEqual(status, "sent")
        self.assertIn("embeds", captured_bodies[0])
        self.assertEqual(captured_bodies[0]["embeds"][0]["color"], 0x22C55E)

    def test_discord_event_is_sent_at_most_once(self):
        event = {"event_type": "signal", "signal_id": "s1",
                 "session_date_et": "2026-11-11", "reason": "synthetic test"}
        calls = []

        def opener(request, timeout):
            calls.append(request)
            return io.BytesIO(b'{"id":"test-message"}')

        with tempfile.TemporaryDirectory() as directory:
            with patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL":
                                            f"https://discord.com/api/webhooks/{123}/test-token"}):
                path = directory + "/events.sqlite3"
                self.assertEqual(deliver(event, db_path=path, opener=opener), "sent")
                self.assertEqual(deliver(event, db_path=path, opener=opener),
                                 "already_recorded_or_uncertain")
        self.assertEqual(len(calls), 1)

    def test_discord_403_is_rejected_and_manual_retry_is_possible(self):
        event = {"event_type": "connection_test", "signal_id": "connection-test",
                 "session_date_et": "2026-11-11"}

        def forbidden(request, timeout):
            raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", {},
                                         io.BytesIO(b'{"code":50001,"message":"Missing Access"}'))

        def accepted(request, timeout):
            return io.BytesIO(b'{"id":"test-message"}')

        with tempfile.TemporaryDirectory() as directory:
            with patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL":
                                            f"https://discord.com/api/webhooks/{123}/test-token"}):
                path = directory + "/events.sqlite3"
                with self.assertRaisesRegex(DeliveryError, "Discord code 50001"):
                    deliver(event, db_path=path, opener=forbidden)
                self.assertEqual(deliver(event, db_path=path, opener=accepted), "sent")

    def test_discord_multichannel_routing_and_fallback(self):
        seen_urls = []

        def opener(request, timeout):
            seen_urls.append(request.full_url)
            return io.BytesIO(b'{"id":"test-message"}')

        spx_url = f"https://discord.com/api/webhooks/{101}/spx-token"
        ops_url = f"https://discord.com/api/webhooks/{102}/ops-token"
        rpt_url = f"https://discord.com/api/webhooks/{103}/rpt-token"

        with tempfile.TemporaryDirectory() as directory:
            missing_env = Path(directory) / "nonexistent.env"
            with patch("secrets_loader.DEFAULT_ENV_PATH", missing_env), \
                 patch("secrets_loader.read_keychain", return_value=None):
                with patch.dict("os.environ", {
                    "DISCORD_SPX_WEBHOOK_URL": spx_url,
                    "DISCORD_OPS_WEBHOOK_URL": ops_url,
                    "DISCORD_REPORT_WEBHOOK_URL": rpt_url,
                }, clear=True):
                    db1 = directory + "/events1.sqlite3"
                    deliver({"event_type": "fault", "signal_id": "f1", "session_date_et": "2026-11-11"},
                            db_path=db1, opener=opener)
                    deliver({"event_type": "ops", "signal_id": "o1", "session_date_et": "2026-11-11"},
                            db_path=db1, opener=opener)
                    deliver({"event_type": "report", "signal_id": "r1", "session_date_et": "2026-11-11"},
                            db_path=db1, opener=opener)
                    deliver({"event_type": "signal", "signal_id": "s1", "session_date_et": "2026-11-11"},
                            db_path=db1, opener=opener)

                self.assertEqual(
                    seen_urls,
                    [ops_url + "?wait=true", ops_url + "?wait=true", rpt_url + "?wait=true", spx_url + "?wait=true"],
                )

                seen_urls.clear()
                with patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL": spx_url}, clear=True):
                    db2 = directory + "/events2.sqlite3"
                    deliver({"event_type": "report", "signal_id": "r2", "session_date_et": "2026-11-11"},
                            db_path=db2, opener=opener)
                self.assertEqual(seen_urls, [spx_url + "?wait=true"])

    def test_six_bar_opening_candidate_and_extended_window(self):
        early_now = datetime(2026, 11, 11, 10, 0, tzinfo=ET)
        p = fixture(early_now)
        p["bars"] = p["bars"][-6:]
        # Force D_negative_gamma_momentum path to check len(bars) == 6 safety as well.
        p["heatmap_30m_ago"]["data"]["cells"] = [
            {"expiration": early_now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": -20e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 5990, "net_dealer_gex_usd": 20e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 6005, "net_dealer_gex_usd": 20e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": -20e6},
        ]
        p["heatmap_now"]["data"]["cells"] = [
            {"expiration": early_now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": -50e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 5990, "net_dealer_gex_usd": 10e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 6005, "net_dealer_gex_usd": -15e6},
            {"expiration": early_now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": -10e6},
        ]
        p["bars"][0].update(open=5985, low=5985)
        out_early = evaluate(p, early_now)
        self.assertEqual(out_early.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("D_negative_gamma_momentum", out_early.structures)

        late_ok = datetime(2026, 11, 11, 12, 30, tzinfo=ET)
        p_late_ok = fixture(late_ok)
        p_late_ok["quote"]["quoted_at"] = (late_ok + timedelta(seconds=25)).isoformat()
        self.assertEqual(evaluate(p_late_ok, late_ok + timedelta(seconds=25)).status, "CANDIDATE_PUT_CREDIT")

        late_blocked = datetime(2026, 11, 11, 12, 35, tzinfo=ET)
        out_late = evaluate(fixture(late_blocked), late_blocked)
        self.assertEqual(out_late.status, "NO_TRADE")
        self.assertIn("entry window is 10:00-12:30 ET", out_late.reasons)

    def test_near_high_and_near_low_distance_boundary(self):
        # atr = 10; 1.0 * atr (session_high=6014, spot=6004) passes, 1.5 * atr (6019) fails
        p_ok = fixture(self.now)
        p_ok["session_high_usd"] = 6014
        self.assertEqual(evaluate(p_ok, self.now).status, "CANDIDATE_PUT_CREDIT")

        p_far = fixture(self.now)
        p_far["session_high_usd"] = 6019
        self.assertEqual(evaluate(p_far, self.now).status, "NO_TRADE")

        b_ok = bearish_fixture(self.now)
        b_ok["session_low_usd"] = 5986
        self.assertEqual(evaluate(b_ok, self.now).status, "CANDIDATE_CALL_CREDIT")

        b_far = bearish_fixture(self.now)
        b_far["session_low_usd"] = 5981
        self.assertEqual(evaluate(b_far, self.now).status, "NO_TRADE")

    def test_support_and_resistance_hold_pullbacks(self):
        # Bullish support-hold: b2 red, b1 green closing in upper half above min(b3,b2) low
        p = fixture(self.now)
        p["bars"][-2].update(open=6004, close=6001, high=6005, low=5998)
        p["bars"][-1].update(open=6000, close=6004, high=6005, low=5999)
        self.assertEqual(evaluate(p, self.now).status, "CANDIDATE_PUT_CREDIT")

        # Red bar on PUT_CREDIT still rejected
        p_red = fixture(self.now)
        p_red["bars"][-2].update(open=6004, close=6001, high=6005, low=5998)
        p_red["bars"][-1].update(open=6004, close=6002, high=6005, low=5999)
        out_red = evaluate(p_red, self.now)
        self.assertEqual(out_red.status, "NO_TRADE")
        self.assertIn("no completed pullback confirmation", out_red.reasons)

        # Bearish resistance-hold: b2 green, b1 red closing in lower half below max(b3,b2) high
        b = bearish_fixture(self.now)
        b["bars"][-2].update(open=5996, close=5999, high=6002, low=5995)
        b["bars"][-1].update(open=6000, close=5996, high=6001, low=5995)
        self.assertEqual(evaluate(b, self.now).status, "CANDIDATE_CALL_CREDIT")

    def test_session_open_preserved_beyond_fifteen_bars(self):
        now_1145 = datetime(2026, 11, 11, 11, 45, tzinfo=ET)
        bars = []
        # 27 bars from 09:35 .. 11:45 ET; bar[0] has open=6004.5 (> spot 6004)
        for i in range(27):
            end = now_1145 - timedelta(minutes=5 * (26 - i))
            bars.append({"end_at": end.isoformat(), "open": 6000, "high": 6005, "low": 5995, "close": 6001})
        bars[0]["open"] = 6004.5
        bars[-2].update(open=5999, close=6004)
        bars[-1].update(open=6002, close=6004, low=6000)
        p = fixture(now_1145)
        p["bars"] = bars
        out = evaluate(p, now_1145)
        self.assertEqual(out.status, "NO_TRADE")
        self.assertIn("spot below session open or VWAP proxy", out.reasons)

    def test_structure_f_positive_node_reclaim(self):
        p = fixture(self.now)
        p["session_high_usd"] = 6035
        cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5995, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 10e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": 10e6},
        ]
        p["heatmap_30m_ago"]["data"]["cells"] = cells
        p["heatmap_now"]["data"]["cells"] = list(cells)
        p["bars"][-2].update(open=6002, high=6004, low=5994, close=5996)
        p["bars"][-1].update(open=5998, high=6005, low=5994, close=6004)
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("F_positive_node_reclaim", out.structures)

        b = bearish_fixture(self.now)
        b["session_high_usd"] = 6006
        b["session_low_usd"] = 5965
        bear_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6005, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5985, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 10e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6020, "net_dealer_gex_usd": 10e6},
        ]
        b["heatmap_30m_ago"]["data"]["cells"] = bear_cells
        b["heatmap_now"]["data"]["cells"] = list(bear_cells)
        b["bars"][-2].update(open=5998, high=6006, low=5996, close=6004)
        b["bars"][-1].update(open=6002, high=6006, low=5995, close=5996)
        out_bear = evaluate(b, self.now)
        self.assertEqual(out_bear.status, "CANDIDATE_CALL_CREDIT")
        self.assertIn("F_bear_positive_node_reclaim", out_bear.structures)

    def test_structure_g_positive_gamma_pin_defense(self):
        p = fixture(self.now)
        p["session_high_usd"] = 6025
        cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5985, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 15e6},
        ]
        p["heatmap_30m_ago"]["data"]["cells"] = cells
        p["heatmap_now"]["data"]["cells"] = list(cells)
        out = evaluate(p, self.now)
        self.assertEqual(out.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("G_positive_gamma_support_defense", out.structures)

        b = bearish_fixture(self.now)
        b["session_low_usd"] = 5975
        bear_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 15e6},
        ]
        b["heatmap_30m_ago"]["data"]["cells"] = bear_cells
        b["heatmap_now"]["data"]["cells"] = list(bear_cells)
        out_bear = evaluate(b, self.now)
        self.assertEqual(out_bear.status, "CANDIDATE_CALL_CREDIT")
        self.assertIn("G_bear_positive_gamma_resistance_defense", out_bear.structures)

    def test_exit_decoupled_when_spot_unavailable(self):
        pos = SpreadPosition(1.0, 5.0, 1, "PUT_CREDIT", 5980)
        hold = evaluate_exit(pos, short_ask=0.80, long_bid=0.0, spot=None,
                             quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertFalse(hold.close)
        self.assertEqual(hold.reason, "HOLD_SPOT_UNAVAILABLE")

        loss1 = evaluate_exit(pos, short_ask=2.30, long_bid=0.0, spot=None,
                              quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertFalse(loss1.close)
        self.assertEqual(loss1.loss_breach_hits, 1)
        loss2 = evaluate_exit(SpreadPosition(1.0, 5.0, 1, "PUT_CREDIT", 5980, loss_breach_hits=1),
                              short_ask=2.30, long_bid=0.0, spot=None,
                              quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertTrue(loss2.close)
        self.assertEqual(loss2.reason, "LOSS_LIMIT_125_PER_CONTRACT")

        tp75 = evaluate_exit(pos, short_ask=0.25, long_bid=0.0, spot=None,
                             quote_age_seconds=2, now=self.now, round_trip_fee_usd=4.0)
        self.assertTrue(tp75.close)
        self.assertEqual(tp75.reason, "TAKE_PROFIT_75_PERCENT_CREDIT")
        self.assertTrue(tp75.close_short_only)

        time_exit = evaluate_exit(pos, short_ask=0.80, long_bid=0.0, spot=None,
                                  quote_age_seconds=2, now=self.now.replace(hour=13))
        self.assertTrue(time_exit.close)
        self.assertEqual(time_exit.reason, "TIME_EXIT_13_ET")

    def test_quote_timestamp_skew_tolerance_and_future_rejection(self):
        p_skew = fixture(self.now)
        p_skew["quote"]["quoted_at"] = (self.now + timedelta(seconds=1)).isoformat()
        self.assertEqual(evaluate(p_skew, self.now).status, "CANDIDATE_PUT_CREDIT")

        p_future = fixture(self.now)
        p_future["quote"]["quoted_at"] = (self.now + timedelta(seconds=5)).isoformat()
        out_future = evaluate(p_future, self.now)
        self.assertEqual(out_future.status, "NO_TRADE")
        self.assertIn("spread quote timestamp is in the future", out_future.reasons)

        p_old = fixture(self.now)
        p_old["quote"]["quoted_at"] = (self.now - timedelta(seconds=16)).isoformat()
        out_old = evaluate(p_old, self.now)
        self.assertEqual(out_old.status, "NO_TRADE")
        self.assertIn("spread quote older than 15 seconds", out_old.reasons)

    def test_low_top_node_coverage_skips_delta_structures_but_allows_current_snapshot_structures(self):
        p_delta = fixture(self.now)
        p_delta["heatmap_30m_ago"]["data"]["cells"] = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5990, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": -20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5970, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5960, "net_dealer_gex_usd": 25e6},
        ]
        out_delta = evaluate(p_delta, self.now)
        self.assertEqual(out_delta.status, "NO_TRADE")
        self.assertIsNone(out_delta.upper_positive_change_pp)
        self.assertIn(
            "Top-node coverage below 80%; 30m structures A/C/D/E skipped and none of B/F/G passed",
            out_delta.reasons,
        )

        p_f = fixture(self.now)
        p_f["session_high_usd"] = 6035
        p_f["heatmap_30m_ago"]["data"]["cells"] = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5970, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5965, "net_dealer_gex_usd": 10e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5960, "net_dealer_gex_usd": 10e6},
        ]
        p_f["heatmap_now"]["data"]["cells"] = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5995, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 10e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": 10e6},
        ]
        p_f["bars"][-2].update(open=6002, high=6004, low=5994, close=5996)
        p_f["bars"][-1].update(open=5998, high=6005, low=5994, close=6004)
        out_f = evaluate(p_f, self.now)
        self.assertEqual(out_f.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("F_positive_node_reclaim", out_f.structures)
        self.assertIsNone(out_f.upper_positive_change_pp)

    def test_positive_gex_wall_defense_f_and_g_allowed_below_open_vwap_but_blocked_in_neg_gex(self):
        # 1) Positive-GEX G_positive_gamma_support_defense passes even below open & VWAP proxy
        p_g = fixture(self.now)
        p_g["session_high_usd"] = 6025
        p_g["bars"][0]["open"] = 6012.0  # > spot 6004
        for b in p_g["bars"][:-4]:
            b.update(open=6010.0, high=6015.0, low=6005.0, close=6010.0)
        g_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5985, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 15e6},
        ]
        p_g["heatmap_30m_ago"]["data"]["cells"] = g_cells
        p_g["heatmap_now"]["data"]["cells"] = list(g_cells)
        out_g = evaluate(p_g, self.now)
        self.assertEqual(out_g.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("G_positive_gamma_support_defense", out_g.structures)

        # 2) Positive-GEX F_positive_node_reclaim (net_gex_ratio >= 0) passes below open & VWAP proxy
        p_f = fixture(self.now)
        p_f["session_high_usd"] = 6035
        p_f["bars"][0]["open"] = 6012.0
        for b in p_f["bars"][:-4]:
            b.update(open=6010.0, high=6015.0, low=6005.0, close=6010.0)
        f_pos_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5995, "net_dealer_gex_usd": 30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 10e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": 10e6},
        ]
        p_f["heatmap_30m_ago"]["data"]["cells"] = f_pos_cells
        p_f["heatmap_now"]["data"]["cells"] = list(f_pos_cells)
        p_f["bars"][-2].update(open=6002, high=6004, low=5994, close=5996)
        p_f["bars"][-1].update(open=5998, high=6005, low=5994, close=6004)
        out_f_pos = evaluate(p_f, self.now)
        self.assertEqual(out_f_pos.status, "CANDIDATE_PUT_CREDIT")
        self.assertIn("F_positive_node_reclaim", out_f_pos.structures)

        # 3) Symmetrical G_bear above open/VWAP passes CALL_CREDIT
        b_g = bearish_fixture(self.now)
        b_g["session_low_usd"] = 5975
        b_g["bars"][0]["open"] = 5988.0  # < spot 5996
        for b in b_g["bars"][:-4]:
            b.update(open=5990.0, high=5995.0, low=5985.0, close=5990.0)
        bear_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 15e6},
        ]
        b_g["heatmap_30m_ago"]["data"]["cells"] = bear_cells
        b_g["heatmap_now"]["data"]["cells"] = list(bear_cells)
        out_bg = evaluate(b_g, self.now)
        self.assertEqual(out_bg.status, "CANDIDATE_CALL_CREDIT")
        self.assertIn("G_bear_positive_gamma_resistance_defense", out_bg.structures)

        # 4) Net-negative GEX F_positive_node_reclaim below open/VWAP remains blocked
        p_neg = fixture(self.now)
        p_neg["session_high_usd"] = 6035
        p_neg["bars"][0]["open"] = 6012.0
        for b in p_neg["bars"][:-4]:
            b.update(open=6010.0, high=6015.0, low=6005.0, close=6010.0)
        f_neg_cells = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 5995, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6015, "net_dealer_gex_usd": -30e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": -25e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5980, "net_dealer_gex_usd": -20e6},
        ]
        p_neg["heatmap_30m_ago"]["data"]["cells"] = f_neg_cells
        p_neg["heatmap_now"]["data"]["cells"] = list(f_neg_cells)
        p_neg["bars"][-2].update(open=6002, high=6004, low=5994, close=5996)
        p_neg["bars"][-1].update(open=5998, high=6005, low=5994, close=6004)
        out_neg = evaluate(p_neg, self.now)
        self.assertEqual(out_neg.status, "NO_TRADE")
        self.assertIn("spot below session open or VWAP proxy", out_neg.reasons)

    def test_spot_invalidation_requires_two_consecutive_ticks_while_loss_limit_is_instant(self):
        pos = SpreadPosition(1.5, 5.0, 1, "CALL_CREDIT", 7333.0)
        # First tick >= invalidation stays HOLD with hit=1
        d1 = evaluate_exit(pos, short_ask=2.2, long_bid=0.1, spot=7334.0, quote_age_seconds=2, now=self.now)
        self.assertFalse(d1.close)
        self.assertEqual(d1.spot_breach_hits, 1)

        # Recovery resets counter to 0
        d_rec = evaluate_exit(SpreadPosition(1.5, 5.0, 1, "CALL_CREDIT", 7333.0, spot_breach_hits=d1.spot_breach_hits),
                               short_ask=1.5, long_bid=0.1, spot=7329.0, quote_age_seconds=2, now=self.now)
        self.assertFalse(d_rec.close)
        self.assertEqual(d_rec.spot_breach_hits, 0)

        # Second consecutive breach closes with SPOT_INVALIDATION
        d2 = evaluate_exit(SpreadPosition(1.5, 5.0, 1, "CALL_CREDIT", 7333.0, spot_breach_hits=1),
                           short_ask=2.2, long_bid=0.1, spot=7335.0, quote_age_seconds=2, now=self.now)
        self.assertTrue(d2.close)
        self.assertEqual(d2.reason, "SPOT_INVALIDATION")
        self.assertEqual(d2.spot_breach_hits, 2)

        # Stops-on-Hold pauses option loss stop under wide spread
        d_wide = evaluate_exit(
            pos,
            short_ask=3.5, long_bid=0.1, short_bid=1.5, long_ask=0.4,
            spot=7330.0, quote_age_seconds=2, now=self.now,
        )
        self.assertFalse(d_wide.close)
        self.assertTrue(d_wide.stops_on_hold)
        self.assertEqual(d_wide.reason, "HOLD_STOPS_ON_HOLD")

        # Clean-Mid 1.0x loss requires 2 consecutive clean polls -> LOSS_LIMIT_1X_CLEAN_MID
        c1 = evaluate_exit(
            pos,
            short_ask=3.1, long_bid=0.1, short_bid=2.9, long_ask=0.2,
            spot=7330.0, quote_age_seconds=2, now=self.now,
        )
        self.assertFalse(c1.close)
        self.assertEqual(c1.loss_breach_hits, 1)
        c2 = evaluate_exit(
            SpreadPosition(1.5, 5.0, 1, "CALL_CREDIT", 7333.0, loss_breach_hits=1),
            short_ask=3.1, long_bid=0.1, short_bid=2.9, long_ask=0.2,
            spot=7330.0, quote_age_seconds=2, now=self.now,
        )
        self.assertTrue(c2.close)
        self.assertEqual(c2.reason, "LOSS_LIMIT_1X_CLEAN_MID")

    def test_spx_wall_persistence_and_high_vol_guard(self):
        p_decay = fixture(self.now)
        p_decay["session_high_usd"] = 6025
        p_decay["heatmap_30m_ago"]["data"]["cells"] = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 80e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5985, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 20e6},
        ]
        p_decay["heatmap_now"]["data"]["cells"] = [
            {"expiration": self.now.date().isoformat(), "strike_usd": 6000, "net_dealer_gex_usd": 45e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 6025, "net_dealer_gex_usd": 20e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5985, "net_dealer_gex_usd": 15e6},
            {"expiration": self.now.date().isoformat(), "strike_usd": 5975, "net_dealer_gex_usd": 20e6},
        ]
        out_decay = evaluate(p_decay, self.now)
        self.assertNotIn("G_positive_gamma_support_defense", out_decay.structures)

        p_vix = fixture(self.now)
        p_vix["vix1d"] = 27.5
        out_vix = evaluate(p_vix, self.now)
        self.assertEqual(out_vix.status, "NO_TRADE")
        self.assertIn("high volatility expansion regime: credit spread paused", out_vix.reasons)

    def test_outer_35_absorption_blocks_counter_credit_spread(self):
        # Selling CALL_CREDIT while last 3 bars hug top 35% of recent 6-bar box without 50% C.E break is blocked
        b = bearish_fixture(self.now)
        # Keep box_rng > 0 with lows around 5995 and closes >= 6002 (> 5995 + 0.65*10 = 6001.5)
        b["bars"][-6].update(open=5996, high=6005, low=5995, close=6003)
        b["bars"][-5].update(open=6002, high=6005, low=5999, close=6003)
        b["bars"][-4].update(open=6002, high=6005, low=5999, close=6003)
        b["bars"][-3].update(open=6002, high=6005, low=6000, close=6003)
        b["bars"][-2].update(open=6002, high=6005, low=6001, close=6004)
        b["bars"][-1].update(open=6003, high=6005, low=6001, close=6002.5)
        out_b = evaluate(b, self.now)
        self.assertEqual(out_b.status, "NO_TRADE")
        self.assertTrue(any("outer-35% upside absorption active" in r for r in out_b.reasons))


if __name__ == "__main__":
    unittest.main()
