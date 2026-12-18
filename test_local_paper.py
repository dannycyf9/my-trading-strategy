import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from discord_notifier import build_message
from local_paper import ShadowBook, ShadowError

ET = ZoneInfo("America/New_York")


class Quotes:
    def __init__(self, now, short_ask=2.4, long_bid=0.9, stale=False, short_bid=None, long_ask=None):
        self.now = now
        self.short_ask = short_ask
        self.long_bid = long_bid
        self.stale = stale
        self.short_bid = short_bid
        self.long_ask = long_ask

    def option_quotes(self, symbols):
        stamp = self.now - timedelta(seconds=30) if self.stale else self.now
        q0 = {"contract_symbol": symbols[0], "ask_usd": self.short_ask, "quoted_at": stamp.isoformat()}
        q1 = {"contract_symbol": symbols[1], "bid_usd": self.long_bid, "quoted_at": stamp.isoformat()}
        if self.short_bid is not None:
            q0["bid_usd"] = self.short_bid
        if self.long_ask is not None:
            q1["ask_usd"] = self.long_ask
        return {"data": {"quotes": [q0, q1], "unavailable": []}}


class ShadowTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 10, 45, tzinfo=ET)
        self.obs = {"status": "RESEARCH_CANDIDATE", "new_observation": True,
                    "bucket_at": "2026-11-11T10:40:00-05:00", "invalidation_spot": 5990,
                    "quote": {"short_strike": 5990, "long_strike": 5985,
                              "short_bid": 2, "short_ask": 2.1,
                              "long_bid": 0.9, "long_ask": 1, "quoted_at": self.now.isoformat()}}
        self.temp = tempfile.TemporaryDirectory()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")

    def tearDown(self):
        self.book.close()
        self.temp.cleanup()

    def test_open_is_durable_one_contract_and_idempotent(self):
        opened = self.book.open_from_candidate(self.obs, self.now)
        self.assertEqual(opened["credit_points"], 0.9)
        self.assertEqual(opened["max_loss_usd"], 410)
        with self.assertRaises(ShadowError):
            self.book.open_from_candidate(self.obs, self.now)
        self.book.close()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")
        self.assertEqual(self.book.open_position()["id"], self.obs["bucket_at"])

    def test_live_pair_fallback_and_conflict(self):
        self.book.open_from_candidate(self.obs, self.now)
        t = self.now + timedelta(minutes=1)
        self.book.ws_reader = lambda symbols: [
            dict(symbol=s, bid=b, ask=a, quoted_at=t.isoformat(), received_at=t.isoformat())
            for s, b, a in zip(symbols, (1.5, .7), (1.6, .8))]
        with self.assertRaisesRegex(ShadowError, "conflicting"):
            self.book.evaluate_open(Quotes(t), 6000, t)
        out = self.book.evaluate_open(Quotes(t, stale=True), 6000, t)
        self.assertEqual((out["status"], self.book.quote_source), ("SHADOW_HOLD", "WS"))
        self.assertEqual(self.book.quote_age, 30)
        with self.assertRaisesRegex(ShadowError, "stale"):
            self.book.evaluate_open(Quotes(t, stale=True), 6000, t + timedelta(seconds=16))

    def test_stale_exit_keeps_position_open(self):
        self.book.open_from_candidate(self.obs, self.now)
        with self.assertRaisesRegex(ShadowError, "stale"):
            self.book.evaluate_open(Quotes(self.now, stale=True), 5980, self.now)
        self.assertIsNotNone(self.book.open_position())

    def test_exit_records_pnl_once_and_daily_loss_blocks_reentry(self):
        self.book.open_from_candidate(self.obs, self.now)
        t1 = self.now + timedelta(minutes=5)
        hold = self.book.evaluate_open(Quotes(t1, short_ask=4.9, long_bid=0), 5980, t1)
        self.assertEqual(hold["status"], "SHADOW_HOLD")
        self.assertEqual(hold["loss_breach_hits"], 1)
        later = self.now + timedelta(minutes=6)
        result = self.book.evaluate_open(Quotes(later, short_ask=4.9, long_bid=0), 5980, later)
        self.assertEqual(result["status"], "SHADOW_CLOSE")
        self.assertEqual(result["realized_pnl_usd"], -414.0)
        self.assertEqual(result["fees_usd"], 4.0)
        self.assertEqual(self.book.evaluate_open(Quotes(later), 5980, later)["status"], "NO_SHADOW_POSITION")
        newer = dict(self.obs, bucket_at="2026-11-11T10:45:00-05:00")
        newer["quote"] = dict(self.obs["quote"], quoted_at=later.isoformat())
        with self.assertRaisesRegex(ShadowError, "daily realized loss"):
            self.book.open_from_candidate(newer, later)

    def test_stale_open_rejected_and_discord_label_explicit(self):
        stale = dict(self.obs, quote=dict(self.obs["quote"], quoted_at=(self.now - timedelta(seconds=16)).isoformat()))
        with self.assertRaisesRegex(ShadowError, "stale"):
            self.book.open_from_candidate(stale, self.now)
        msg = build_message({"event_type": "shadow_open", "signal_id": "x",
                             "session_date_et": "2026-11-11"})
        self.assertIn("假设成交", msg)

    def test_summary_tracks_win_rate_drawdown_and_reasons(self):
        opened1 = self.book.open_from_candidate(self.obs, self.now)
        self.assertEqual(opened1["short_strike"], 5990.0)
        self.assertEqual(opened1["long_strike"], 5985.0)
        self.assertEqual(opened1["open_fee_usd"], 2.0)
        self.assertEqual(opened1["expiration"], "2026-11-11")
        t1 = self.now + timedelta(minutes=5)
        res1 = self.book.evaluate_open(Quotes(t1, short_ask=0.10, long_bid=0.0), 6000, t1)
        self.assertEqual(res1["status"], "SHADOW_CLOSE")
        self.assertEqual(res1["realized_pnl_usd"], 66.0)
        self.assertEqual(res1["fees_usd"], 4.0)
        self.assertEqual(res1["short_strike"], 5990.0)

        obs2 = dict(self.obs, bucket_at="2026-11-11T10:50:00-05:00")
        t2 = self.now + timedelta(minutes=10)
        obs2["quote"] = dict(self.obs["quote"], quoted_at=t2.isoformat())
        self.book.open_from_candidate(obs2, t2)
        t3 = self.now + timedelta(minutes=15)
        h_loss = self.book.evaluate_open(Quotes(t3, short_ask=2.3, long_bid=0.0), 6000, t3)
        self.assertEqual(h_loss["status"], "SHADOW_HOLD")
        t4 = self.now + timedelta(minutes=16)
        res2 = self.book.evaluate_open(Quotes(t4, short_ask=2.3, long_bid=0.0), 6000, t4)
        self.assertEqual(res2["status"], "SHADOW_CLOSE")
        self.assertEqual(res2["realized_pnl_usd"], -154.0)

        summary = self.book.summary(session="2026-11-11")
        self.assertEqual(summary["session_filter"], "2026-11-11")
        self.assertIsNone(summary["open_position"])
        self.assertEqual(summary["closed_trades"], 2)
        self.assertEqual(summary["wins"], 1)
        self.assertEqual(summary["losses"], 1)
        self.assertEqual(summary["breakeven"], 0)
        self.assertEqual(summary["win_rate_pct"], 50.0)
        self.assertEqual(summary["total_realized_pnl_usd"], -88.0)
        self.assertEqual(summary["total_fees_usd"], 8.0)
        self.assertEqual(summary["max_drawdown_usd"], 154.0)
        self.assertEqual(
            summary["by_close_reason"],
            {"TAKE_PROFIT_75_PERCENT_CREDIT": 1, "LOSS_LIMIT_125_PER_CONTRACT": 1},
        )

    def test_call_credit_open_and_spot_invalidation_exit(self):
        call_obs = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "side": "CALL_CREDIT",
            "bucket_at": "2026-11-11T10:40:00-05:00",
            "invalidation_spot": 6000.0,
            "quote": {
                "short_strike": 6010.0,
                "long_strike": 6015.0,
                "short_bid": 2.0,
                "short_ask": 2.1,
                "long_bid": 0.9,
                "long_ask": 1.0,
                "quoted_at": self.now.isoformat(),
            },
        }
        opened = self.book.open_from_candidate(call_obs, self.now)
        self.assertEqual(opened["side"], "CALL_CREDIT")
        self.assertEqual(opened["short_symbol"], "SPXW261111C06010000")
        self.assertEqual(opened["long_symbol"], "SPXW261111C06015000")

        # Tick 1 above invalidation holds with spot_breach_hits=1 (survives DB reopen)
        t1 = self.now + timedelta(minutes=1)
        hold1 = self.book.evaluate_open(Quotes(t1, short_ask=1.5, long_bid=0.6), 6002.0, t1, spot_at=t1)
        self.assertEqual(hold1["status"], "SHADOW_HOLD")
        self.assertEqual(hold1["spot_breach_hits"], 1)
        self.book.close()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")
        self.assertEqual(self.book.open_position()["spot_breach_hits"], 1)

        # Recovery resets spot_breach_hits back to 0
        t2 = self.now + timedelta(minutes=2)
        hold_rec = self.book.evaluate_open(Quotes(t2, short_ask=1.3, long_bid=0.6), 5998.0, t2, spot_at=t2)
        self.assertEqual(hold_rec["status"], "SHADOW_HOLD")
        self.assertEqual(hold_rec["spot_breach_hits"], 0)

        # Two consecutive breaches trigger SPOT_INVALIDATION
        t3 = self.now + timedelta(minutes=3)
        hold2 = self.book.evaluate_open(Quotes(t3, short_ask=1.5, long_bid=0.6), 6001.0, t3, spot_at=t3)
        self.assertEqual(hold2["status"], "SHADOW_HOLD")
        self.assertEqual(hold2["spot_breach_hits"], 1)
        t4 = self.now + timedelta(minutes=4)
        closed = self.book.evaluate_open(Quotes(t4, short_ask=1.5, long_bid=0.6), 6002.0, t4, spot_at=t4)
        self.assertEqual(closed["status"], "SHADOW_CLOSE")
        self.assertEqual(closed["side"], "CALL_CREDIT")
        self.assertEqual(closed["reason"], "SPOT_INVALIDATION")

    def test_same_day_revenge_reversal_and_post_stopout_blocked(self):
        self.book.open_from_candidate(self.obs, self.now)
        t1 = self.now + timedelta(minutes=5)
        # Debit 2.3 + 0.1 slippage = 2.4 -> pnl -$154 after $4 round-trip fee (2-tick confirmed)
        h1 = self.book.evaluate_open(Quotes(t1, short_ask=2.3, long_bid=0.0), 6000, t1)
        self.assertEqual(h1["status"], "SHADOW_HOLD")
        t1b = self.now + timedelta(minutes=6)
        res = self.book.evaluate_open(Quotes(t1b, short_ask=2.3, long_bid=0.0), 6000, t1b)
        self.assertEqual(res["reason"], "LOSS_LIMIT_125_PER_CONTRACT")
        self.assertEqual(res["realized_pnl_usd"], -154.0)

        t2 = self.now + timedelta(minutes=10)
        revenge_call = {
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "side": "CALL_CREDIT",
            "bucket_at": "2026-11-11T10:50:00-05:00",
            "invalidation_spot": 6000.0,
            "quote": {
                "short_strike": 6010.0,
                "long_strike": 6015.0,
                "short_bid": 2.0,
                "short_ask": 2.1,
                "long_bid": 0.9,
                "long_ask": 1.0,
                "quoted_at": t2.isoformat(),
            },
        }
        with self.assertRaisesRegex(ShadowError, "same-day revenge reversal blocked"):
            self.book.open_from_candidate(revenge_call, t2)

        reopen_put = dict(self.obs, bucket_at="2026-11-11T10:55:00-05:00")
        reopen_put["quote"] = dict(self.obs["quote"], quoted_at=t2.isoformat())
        with self.assertRaisesRegex(ShadowError, "same-day re-entry blocked after stop-out"):
            self.book.open_from_candidate(reopen_put, t2)

    def test_trailing_ratchet_persists_across_reopen_and_locks_profit(self):
        opened = self.book.open_from_candidate(self.obs, self.now)
        self.assertEqual(opened["open_fee_usd"], 2.0)
        t1 = self.now + timedelta(minutes=5)
        hold = self.book.evaluate_open(Quotes(t1, short_ask=0.35, long_bid=0.0), 6000, t1)
        self.assertEqual(hold["status"], "SHADOW_HOLD")
        self.assertTrue(hold["trailing_armed"])

        # Reopen SQLite DB to confirm trailing_armed survives restart.
        self.book.close()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")
        self.assertEqual(self.book.open_position()["trailing_armed"], 1)

        t2 = self.now + timedelta(minutes=6)
        closed = self.book.evaluate_open(Quotes(t2, short_ask=0.60, long_bid=0.0), 6000, t2)
        self.assertEqual(closed["status"], "SHADOW_CLOSE")
        self.assertEqual(closed["reason"], "TRAILING_PROFIT_LOCK_25_PERCENT")
        self.assertEqual(closed["fees_usd"], 4.0)
        self.assertEqual(closed["realized_pnl_usd"], 16.0)

    def test_evaluate_open_retries_transient_unavailable_quote_once(self):
        class FlakyQuotes:
            def __init__(self, responses):
                self._responses = list(responses)
                self.calls = 0

            def option_quotes(self, symbols):
                self.calls += 1
                return self._responses.pop(0)

        self.book.open_from_candidate(self.obs, self.now)
        t1 = self.now + timedelta(minutes=5)
        t1_retry = t1 + timedelta(seconds=1.5)
        ok_resp = {
            "data": {
                "quotes": [
                    {"contract_symbol": "SPXW261111P05990000", "ask_usd": 0.8, "bid_usd": 0.7, "quoted_at": t1_retry.isoformat()},
                    {"contract_symbol": "SPXW261111P05985000", "bid_usd": 0.2, "ask_usd": 0.3, "quoted_at": t1_retry.isoformat()},
                ],
                "unavailable": [],
            }
        }
        sleeps = []
        client_recover = FlakyQuotes([
            {"data": {"quotes": [], "unavailable": ["SPXW261111P05990000"]}},
            ok_resp,
        ])
        res = self.book.evaluate_open(
            client_recover,
            6000,
            t1,
            now_fn=lambda: t1_retry if sleeps else t1,
            retry_delay_sec=1.5,
            sleep_fn=lambda s: sleeps.append(s),
        )
        self.assertEqual(res["status"], "SHADOW_HOLD")
        self.assertEqual(client_recover.calls, 2)
        self.assertEqual(sleeps, [1.5])

        sleeps2 = []
        client_fail = FlakyQuotes([
            {"data": {"quotes": [], "unavailable": ["SPXW261111P05990000"]}},
            {"data": {"quotes": [], "unavailable": ["SPXW261111P05990000"]}},
        ])
        with self.assertRaisesRegex(ShadowError, "closing quote unavailable"):
            self.book.evaluate_open(
                client_fail,
                6000,
                t1,
                retry_delay_sec=1.5,
                sleep_fn=lambda s: sleeps2.append(s),
            )
        self.assertEqual(client_fail.calls, 2)
        self.assertEqual(sleeps2, [1.5])

    def test_shadow_open_and_close_record_5step_cot_and_loss_reflection(self):
        opened = self.book.open_from_candidate(self.obs, self.now)
        self.assertIn("1_macro_sector", opened["decision_cot"])
        self.assertIn("3_contract_leg", opened["decision_cot"])
        t1 = self.now + timedelta(minutes=5)
        closed = self.book.evaluate_open(
            Quotes(t1, short_ask=0.1, long_bid=0.0),
            6005.0,
            t1,
        )
        self.assertEqual(closed["status"], "SHADOW_CLOSE")
        self.assertEqual(closed["loss_reflection"], "")
        self.assertIn("顺势收租盈利", closed["decision_cot"]["5_review_reflection"])

    def test_p1_03_trailing_loss_blocks_same_and_opposite_reentry_across_restart(self):
        opened = self.book.open_from_candidate(self.obs, self.now)
        self.assertEqual(opened["credit_points"], 0.9)
        t1 = self.now + timedelta(minutes=2)
        hold_arm = self.book.evaluate_open(Quotes(t1, short_ask=0.30, long_bid=0.0), 6000, t1)
        self.assertTrue(hold_arm["trailing_armed"])

        t2 = t1 + timedelta(minutes=1)
        lost_trail = self.book.evaluate_open(Quotes(t2, short_ask=1.10, long_bid=0.0), 6000, t2)
        self.assertEqual(lost_trail["status"], "SHADOW_CLOSE")
        self.assertEqual(lost_trail["reason"], "TRAILING_PROFIT_LOCK_25_PERCENT")
        self.assertEqual(lost_trail["realized_pnl_usd"], -34.0)

        # Reopen book (simulate process restart): both same-side & opposite-side must be blocked same day
        self.book.close()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")
        t3 = t2 + timedelta(minutes=5)
        same_side = dict(self.obs, bucket_at="2026-11-11T10:50:00-05:00")
        same_side["quote"] = dict(self.obs["quote"], quoted_at=t3.isoformat())
        with self.assertRaisesRegex(ShadowError, "same-day re-entry blocked after realized loss"):
            self.book.open_from_candidate(same_side, t3)

        opp_side = dict(self.obs, side="CALL_CREDIT", bucket_at="2026-11-11T10:55:00-05:00")
        opp_side["quote"] = {
            "short_strike": 6010.0, "long_strike": 6015.0,
            "short_bid": 2.0, "short_ask": 2.1, "long_bid": 0.9, "long_ask": 1.0,
            "quoted_at": t3.isoformat(),
        }
        with self.assertRaisesRegex(ShadowError, "same-day revenge reversal blocked"):
            self.book.open_from_candidate(opp_side, t3)

        # Next trading day unlocks
        t_next = datetime(2026, 11, 12, 10, 45, tzinfo=ET)
        next_obs = dict(self.obs, bucket_at="2026-11-12T10:40:00-05:00")
        next_obs["quote"] = dict(self.obs["quote"], quoted_at=t_next.isoformat())
        self.assertEqual(self.book.open_from_candidate(next_obs, t_next)["status"], "SHADOW_OPEN")

    def test_p1_04_ledger_matches_net_credit_and_stressed_max_loss_cap(self):
        obs_gross_50 = dict(self.obs, bucket_at="2026-11-11T10:40:00-05:00")
        obs_gross_50["quote"] = {**self.obs["quote"], "short_bid": 2.0, "short_ask": 2.1, "long_bid": 1.4, "long_ask": 1.5}
        with self.assertRaisesRegex(ShadowError, "executable credit >= \\$0.50"):
            self.book.open_from_candidate(obs_gross_50, self.now)

        obs_10w_bad = dict(self.obs, bucket_at="2026-11-11T10:42:00-05:00")
        obs_10w_bad["quote"] = {**self.obs["quote"], "long_strike": 5980.0, "short_bid": 6.60, "short_ask": 6.70, "long_bid": 1.4, "long_ask": 1.5}
        with self.assertRaisesRegex(ShadowError, "risk sleeve exceeded"):
            self.book.open_from_candidate(obs_10w_bad, self.now)

        obs_10w_ok = dict(self.obs, bucket_at="2026-11-11T10:44:00-05:00")
        obs_10w_ok["quote"] = {**self.obs["quote"], "long_strike": 5980.0, "short_bid": 6.74, "short_ask": 6.84, "long_bid": 1.4, "long_ask": 1.5}
        opened = self.book.open_from_candidate(obs_10w_ok, self.now)
        self.assertEqual(opened["status"], "SHADOW_OPEN")

    def test_r1_01_duplicate_dual_leg_quote_does_not_double_count_loss_or_spot_and_r0_07_now_fn(self):
        opened = self.book.open_from_candidate(self.obs, self.now)
        self.assertEqual(opened["credit_points"], 0.9)
        t_q4 = self.now + timedelta(seconds=4)
        q_loss = Quotes(t_q4, short_ask=3.10, long_bid=1.00, short_bid=3.00, long_ask=1.10)

        # Poll 1 at t+5s: hits loss breach 1
        r1 = self.book.evaluate_open(q_loss, 6000.0, self.now + timedelta(seconds=5), spot_at=self.now + timedelta(seconds=5))
        self.assertEqual(r1["status"], "SHADOW_HOLD")
        self.assertEqual(r1["loss_breach_hits"], 1)

        # Poll 2 at t+9s with SAME 4th-second quote & SAME spot timestamp -> stays HOLD at hit 1
        r2 = self.book.evaluate_open(q_loss, 6000.0, self.now + timedelta(seconds=9), spot_at=self.now + timedelta(seconds=5))
        self.assertEqual(r2["status"], "SHADOW_HOLD")
        self.assertEqual(r2["loss_breach_hits"], 1)

        # R0-07: now_fn post-retry advances clock -> stale 16s-old quote fails instead of passing under old pre-retry `now`
        q_loss2 = Quotes(t_q4 + timedelta(seconds=10), short_ask=3.10, long_bid=1.00, short_bid=3.00, long_ask=1.10)
        with self.assertRaisesRegex(ShadowError, "closing leg quote stale"):
            self.book.evaluate_open(
                q_loss2, 6000.0, t_q4 + timedelta(seconds=10),
                now_fn=lambda: t_q4 + timedelta(seconds=28),
            )

        # Newer independent loss quote confirms 2nd hit -> LOSS_LIMIT_1X_CLEAN_MID
        r3 = self.book.evaluate_open(q_loss2, 6000.0, t_q4 + timedelta(seconds=12), spot_at=t_q4 + timedelta(seconds=12))
        self.assertEqual(r3["status"], "SHADOW_CLOSE")
        self.assertEqual(r3["reason"], "LOSS_LIMIT_1X_CLEAN_MID")

    def test_t0_01_tz_equivalence_leg_regression_missing_spot_ts_and_recovery_clears_diag(self):
        self.book.open_from_candidate(self.obs, self.now)

        class LegQuotes:
            def __init__(self, sq_at, lq_at, *, short_ask=3.10, long_bid=1.00, short_bid=3.00, long_ask=1.10):
                self.sq_at = sq_at
                self.lq_at = lq_at
                self.sa = short_ask
                self.lb = long_bid
                self.sb = short_bid
                self.la = long_ask

            def option_quotes(self, symbols):
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "ask_usd": self.sa, "bid_usd": self.sb, "quoted_at": self.sq_at},
                    {"contract_symbol": symbols[1], "ask_usd": self.la, "bid_usd": self.lb, "quoted_at": self.lq_at},
                ], "unavailable": []}}

        t1 = self.now + timedelta(seconds=5)
        r1 = self.book.evaluate_open(LegQuotes(t1.isoformat(), t1.isoformat()), 6000.0, t1, spot_at=t1)
        self.assertEqual(r1["status"], "SHADOW_HOLD")
        self.assertEqual(r1["loss_breach_hits"], 1)
        diag1 = json.loads(self.book.open_position()["exit_diagnostics_json"])
        self.assertIn("first_breach_clean_mid_debit", diag1)

        # Equivalent UTC 'Z' representation of the exact same instant must NOT increment loss_breach_hits
        t1_z = t1.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        r_eq = self.book.evaluate_open(LegQuotes(t1_z, t1_z), 6000.0, t1 + timedelta(seconds=4), spot_at=t1)
        self.assertEqual(r_eq["status"], "SHADOW_HOLD")
        self.assertEqual(r_eq["loss_breach_hits"], 1)

        # Regressing long leg timestamp blocks loss_breach_hits even if short leg advances
        t_s_adv = (t1 + timedelta(seconds=2)).isoformat()
        t_l_reg = (t1 - timedelta(seconds=1)).isoformat()
        r_reg = self.book.evaluate_open(LegQuotes(t_s_adv, t_l_reg), 6000.0, t1 + timedelta(seconds=5), spot_at=t1)
        self.assertEqual(r_reg["status"], "SHADOW_HOLD")
        self.assertEqual(r_reg["loss_breach_hits"], 1)

        # Advancing option quote (clean-mid recovered) + breached spot with spot_at=None:
        # loss_breach_hits resets -> clears first_breach_* diagnostics, AND spot_breach_hits stays 0!
        t2 = self.now + timedelta(seconds=12)
        r_no_spot_ts = self.book.evaluate_open(
            LegQuotes(t2.isoformat(), t2.isoformat(), short_ask=1.10, long_bid=0.60, short_bid=1.00, long_ask=0.70),
            5980.0,
            t2,
            spot_at=None,
        )
        self.assertEqual(r_no_spot_ts["status"], "SHADOW_HOLD")
        self.assertEqual(r_no_spot_ts["spot_breach_hits"], 0)
        self.assertEqual(r_no_spot_ts["loss_breach_hits"], 0)
        diag_rec = json.loads(self.book.open_position()["exit_diagnostics_json"])
        self.assertNotIn("first_breach_clean_mid_debit", diag_rec)
        self.assertNotIn("first_breach_executable_debit", diag_rec)
        self.assertNotIn("first_breach_at", diag_rec)

    def test_u0_03_pre_open_and_regressed_quotes_blocked_before_tp_or_trailing_exit(self):
        self.book.open_from_candidate(self.obs, self.now)

        # Pre-open quote (self.now - 2s) with take-profit prices must NOT close as TAKE_PROFIT_75_PERCENT_CREDIT
        t_eval1 = self.now + timedelta(seconds=5)
        r_pre = self.book.evaluate_open(
            Quotes(self.now - timedelta(seconds=2), short_ask=0.10, long_bid=0.0, short_bid=0.05, long_ask=0.05),
            6000.0,
            t_eval1,
            spot_at=t_eval1,
        )
        self.assertEqual(r_pre["status"], "SHADOW_HOLD")
        self.assertEqual(r_pre["hold_reason"], "out_of_order_or_duplicate_quote")
        self.assertIsNotNone(self.book.open_position())

        # Valid +5s quote arms trailing (+50% profit lock threshold)
        t_arm = self.now + timedelta(seconds=5)
        r_arm = self.book.evaluate_open(
            Quotes(t_arm, short_ask=0.25, long_bid=0.0, short_bid=0.20, long_ask=0.05),
            6000.0,
            t_arm,
            spot_at=t_arm,
        )
        self.assertEqual(r_arm["status"], "SHADOW_HOLD")
        self.assertTrue(r_arm["trailing_armed"])

        # Earlier +2s regressed quote with trailing-lock debit (0.80) at +8s must NOT close TRAILING_PROFIT_LOCK_25_PERCENT
        t_reg = self.now + timedelta(seconds=2)
        r_reg = self.book.evaluate_open(
            Quotes(t_reg, short_ask=0.80, long_bid=0.0, short_bid=0.75, long_ask=0.05),
            6000.0,
            self.now + timedelta(seconds=8),
            spot_at=self.now + timedelta(seconds=8),
        )
        self.assertEqual(r_reg["status"], "SHADOW_HOLD")
        self.assertEqual(r_reg["hold_reason"], "out_of_order_or_duplicate_quote")
        self.assertIsNotNone(self.book.open_position())

    def test_v0_03_requires_both_legs_advance_and_alternating_recovery_not_frozen(self):
        class LegQuotes:
            def __init__(self, sq_at, lq_at, *, short_ask=1.25, long_bid=1.00, short_bid=1.23, long_ask=1.02):
                self.sq_at = sq_at
                self.lq_at = lq_at
                self.sa = short_ask
                self.lb = long_bid
                self.sb = short_bid
                self.la = long_ask

            def option_quotes(self, symbols):
                return {"_meta": {"stale": False}, "data": {"quotes": [
                    {"contract_symbol": symbols[0], "ask_usd": self.sa, "bid_usd": self.sb, "quoted_at": self.sq_at},
                    {"contract_symbol": symbols[1], "ask_usd": self.la, "bid_usd": self.lb, "quoted_at": self.lq_at},
                ], "unavailable": []}}

        # 1) Short-only advance must NOT trigger TP 75% or LOSS_LIMIT 2nd hit
        self.book.open_from_candidate(self.obs, self.now)
        t5 = self.now + timedelta(seconds=5)
        t8 = self.now + timedelta(seconds=8)
        r_base = self.book.evaluate_open(LegQuotes(t5.isoformat(), t5.isoformat(), short_ask=1.25, long_bid=1.00, short_bid=1.23, long_ask=1.02), 6000.0, t5, spot_at=t5)
        self.assertEqual(r_base["status"], "SHADOW_HOLD")

        # Short leg advances to +8s with TP price (1.04-1.00+0.10 = 0.14 <= 0.225), long stays +5s -> MUST stay HOLD
        r_short_tp = self.book.evaluate_open(LegQuotes(t8.isoformat(), t5.isoformat(), short_ask=1.04, long_bid=1.00, short_bid=1.02, long_ask=1.02), 6000.0, t8, spot_at=t8)
        self.assertEqual(r_short_tp["status"], "SHADOW_HOLD")
        self.assertEqual(r_short_tp["hold_reason"], "out_of_order_or_duplicate_quote")
        self.assertIsNotNone(self.book.open_position())

        # Regression below +8s on short leg (e.g. +6s even if long becomes +9s) must be rejected
        t6 = self.now + timedelta(seconds=6)
        t9 = self.now + timedelta(seconds=9)
        r_short_reg = self.book.evaluate_open(LegQuotes(t6.isoformat(), t9.isoformat(), short_ask=1.04, long_bid=1.00, short_bid=1.02, long_ask=1.02), 6000.0, t9, spot_at=t9)
        self.assertEqual(r_short_reg["status"], "SHADOW_HOLD")
        self.assertEqual(r_short_reg["hold_reason"], "out_of_order_or_duplicate_quote")

        # Alternating completion (+9s, +9s > +5s,+5s and >= seen +8s,+5s) succeeds
        r_tp_both = self.book.evaluate_open(LegQuotes(t9.isoformat(), t9.isoformat(), short_ask=1.04, long_bid=1.00, short_bid=1.02, long_ask=1.02), 6000.0, t9, spot_at=t9)
        self.assertEqual(r_tp_both["status"], "SHADOW_CLOSE")
        self.assertEqual(r_tp_both["reason"], "TAKE_PROFIT_75_PERCENT_CREDIT")

        # 2) Long-only update after loss hit 1 stays HOLD (never freezes recovery), and complete recovery pair resets hits to 0 + clears diag
        with tempfile.TemporaryDirectory() as tmp2:
            b2 = ShadowBook(Path(tmp2) / "v03_loss.sqlite3")
            try:
                b2.open_from_candidate(self.obs, self.now)
                t5s = self.now + timedelta(seconds=5)
                t8s = self.now + timedelta(seconds=8)
                t11s = self.now + timedelta(seconds=11)
                t15s = self.now + timedelta(seconds=15)
                h1 = b2.evaluate_open(LegQuotes(t5s.isoformat(), t5s.isoformat(), short_ask=3.10, long_bid=1.00, short_bid=3.00, long_ask=1.10), 6000.0, t5s, spot_at=t5s)
                self.assertEqual(h1["loss_breach_hits"], 1)

                # Long-only update (+5s, +8s): neither triggers 2nd loss hit nor advances mark pair
                h_long_only = b2.evaluate_open(LegQuotes(t5s.isoformat(), t8s.isoformat(), short_ask=3.10, long_bid=1.40, short_bid=3.00, long_ask=1.50), 6000.0, t8s, spot_at=t8s)
                self.assertEqual(h_long_only["status"], "SHADOW_HOLD")
                self.assertEqual(h_long_only["hold_reason"], "out_of_order_or_duplicate_quote")
                self.assertEqual(h_long_only["loss_breach_hits"], 1)

                # Alternating pair completes at (+11s, +11s) with recovered debit -> resets hits to 0 and clears diag
                h_rec = b2.evaluate_open(LegQuotes(t11s.isoformat(), t11s.isoformat(), short_ask=1.10, long_bid=0.60, short_bid=1.00, long_ask=0.70), 6000.0, t11s, spot_at=t11s)
                self.assertEqual(h_rec["status"], "SHADOW_HOLD")
                self.assertEqual(h_rec["loss_breach_hits"], 0)
                diag = json.loads(b2.open_position()["exit_diagnostics_json"])
                self.assertNotIn("first_breach_clean_mid_debit", diag)

                # Subsequent breach is ONLY hit 1, NOT close
                h_again = b2.evaluate_open(LegQuotes(t15s.isoformat(), t15s.isoformat(), short_ask=3.10, long_bid=1.00, short_bid=3.00, long_ask=1.10), 6000.0, t15s, spot_at=t15s)
                self.assertEqual(h_again["status"], "SHADOW_HOLD")
                self.assertEqual(h_again["loss_breach_hits"], 1)
                self.assertIsNotNone(b2.open_position())
            finally:
                b2.close()

    def test_v0_04_exact_invalidation_boundary_consistent_when_option_quotes_duplicate(self):
        # PUT_CREDIT exact boundary spot == invalidation_spot (5990.0)
        self.book.open_from_candidate(self.obs, self.now)
        t5 = self.now + timedelta(seconds=5)
        t10 = self.now + timedelta(seconds=10)
        q_put = Quotes(t5, short_ask=0.90, long_bid=0.0, short_bid=0.80, long_ask=0.05)
        r1 = self.book.evaluate_open(q_put, 5990.0, t5, spot_at=t5)
        self.assertEqual(r1["status"], "SHADOW_HOLD")
        self.assertEqual(r1["spot_breach_hits"], 1)

        # Duplicate option quotes + second exact boundary spot at t10 -> must preserve count=2 and raise ShadowError (no synthetic fill)
        with self.assertRaisesRegex(ShadowError, "pre-open, regressed, or duplicate"):
            self.book.evaluate_open(q_put, 5990.0, t10, spot_at=t10)
        self.assertEqual(self.book.open_position()["spot_breach_hits"], 2)

        # CALL_CREDIT exact boundary spot == invalidation_spot (6010.0)
        with tempfile.TemporaryDirectory() as tmpc:
            bc = ShadowBook(Path(tmpc) / "call.sqlite3")
            try:
                call_obs = dict(self.obs)
                call_obs["side"] = "CALL_CREDIT"
                call_obs["invalidation_spot"] = 6010.0
                call_obs["quote"] = {
                    "short_symbol": "SPXW261203C06010000", "long_symbol": "SPXW261203C06015000",
                    "short_strike": 6010.0, "long_strike": 6015.0,
                    "short_bid": 1.4, "short_ask": 1.5, "long_bid": 0.3, "long_ask": 0.4,
                    "quoted_at": self.now.isoformat(),
                }
                bc.open_from_candidate(call_obs, self.now)
                rc1 = bc.evaluate_open(q_put, 6010.0, t5, spot_at=t5)
                self.assertEqual(rc1["spot_breach_hits"], 1)
                with self.assertRaisesRegex(ShadowError, "pre-open, regressed, or duplicate"):
                    bc.evaluate_open(q_put, 6010.0, t10, spot_at=t10)
                self.assertEqual(bc.open_position()["spot_breach_hits"], 2)
            finally:
                bc.close()


    def test_entry_and_mixed_leg_watermarks_survive_restart(self):
        self.book.open_from_candidate(self.obs, self.now)

        def mark(n, short, long, take_profit=False):
            sq = self.now + timedelta(seconds=short)
            lq = self.now + timedelta(seconds=long)

            class Legs:
                def option_quotes(self, symbols):
                    q = Quotes(sq, 1.01 if take_profit else 2, .90, False,
                               .99 if take_profit else 1.90, 1.).option_quotes(symbols)
                    q["data"]["quotes"][1]["quoted_at"] = lq.isoformat()
                    return q
            return self.book.evaluate_open(Legs(), None, self.now + timedelta(seconds=n))

        self.assertEqual(mark(4, 4, 0, True)["status"], "SHADOW_HOLD")
        self.assertFalse(self.book.open_position()["trailing_armed"])
        self.assertEqual(mark(5, 5, 5)["status"], "SHADOW_HOLD")
        with self.assertRaisesRegex(ShadowError, "timestamp skew"):
            mark(12, 12, 4)
        self.book.close()
        self.book = ShadowBook(Path(self.temp.name) / "shadow.sqlite3")
        self.assertEqual(mark(13, 10, 13, True)["status"], "SHADOW_HOLD")
        self.assertEqual(mark(14, 14, 11, True)["status"], "SHADOW_HOLD")
        with self.assertRaisesRegex(ShadowError, "stale"):
            mark(21, 21, 4)
        self.assertEqual(mark(22, 20, 22, True)["status"], "SHADOW_HOLD")
        self.assertEqual(mark(23, 21, 23, True)["reason"], "TAKE_PROFIT_75_PERCENT_CREDIT")

    def test_bad_pair_retry_unresolved_then_clean_time_exit(self):
        self.book.open_from_candidate(self.obs, self.now)
        tm = self.now.replace(hour=13)
        calls = []

        class QuotesSequence:
            def option_quotes(self, symbols):
                calls.append(1)
                return Quotes(tm, 1, 1.30 if len(calls) < 4 else 0).option_quotes(symbols)

        with self.assertRaisesRegex(ShadowError, "unverified closing debit -0.300000"):
            self.book.evaluate_open(QuotesSequence(), None, tm, retry_delay_sec=0)
        self.assertEqual(len(calls), 2)
        self.assertFalse(self.book.open_position()["trailing_armed"])
        self.assertEqual(self.book.day_pnl(tm.date().isoformat()), 0)
        result = self.book.evaluate_open(QuotesSequence(), None, tm, retry_delay_sec=0)
        self.assertEqual(len(calls), 4)
        self.assertEqual(result["reason"], "TIME_EXIT_13_ET")
        self.assertEqual(result["realized_pnl_usd"], -24)
        self.assertIsNone(self.book.open_position())

    def test_opening_timestamp_skew_limit(self):
        self.obs["quote"].update(short_quoted_at=self.now.isoformat())
        with self.assertRaisesRegex(ShadowError, "incomplete opening leg"):
            self.book.open_from_candidate(self.obs, self.now)
        self.obs["quote"]["long_quoted_at"] = (self.now + timedelta(seconds=2.001)).isoformat()
        with self.assertRaisesRegex(ShadowError, "skew"):
            self.book.open_from_candidate(self.obs, self.now + timedelta(seconds=3))
        self.obs["quote"]["long_quoted_at"] = (self.now + timedelta(seconds=2)).isoformat()
        self.book.open_from_candidate(self.obs, self.now + timedelta(seconds=3))

    def test_pure_rejects_negative_and_overwidth_before_cost(self):
        from spread_exit import SpreadPosition, evaluate_exit
        pos = SpreadPosition(1.5, 5, 1, "CALL_CREDIT", 7400)
        for ask, bid in [(1, 1.30), (1, 1.01), (6, .2), (float("nan"), 0), (0, 0)]:
            res = evaluate_exit(pos, short_ask=ask, long_bid=bid, spot=7350,
                                quote_age_seconds=1, now=self.now, slippage_points=.1)
            self.assertEqual(res.reason, "URGENT_MANUAL_REVIEW_BAD_QUOTE")
            self.assertIsNone(res.estimated_pnl_usd)
        res = evaluate_exit(pos, short_ask=5.05, long_bid=0, short_bid=2, long_ask=.1,
                            spot=7350, quote_age_seconds=1, now=datetime(2026, 11, 27, 12, 40, tzinfo=ET),
                            slippage_points=.1, round_trip_fee_usd=4)
        self.assertEqual(res.reason, "TIME_EXIT_EARLY_CLOSE_ET")
        self.assertEqual(res.estimated_pnl_usd, -369)

    def test_independent_spot_recovery_on_unavailable_options(self):
        from nightwatch_client import NightwatchError

        class Failed:
            def option_quotes(self, symbols):
                raise NightwatchError("request failed")

        self.book.open_from_candidate(self.obs, self.now)
        for n in range(1, 5):
            tm = self.now + timedelta(minutes=n)
            if n in (2, 4):
                client = Quotes(tm, stale=True) if n == 2 else Failed()
                with self.assertRaises((ShadowError, NightwatchError)):
                    self.book.evaluate_open(client, 6001, tm, spot_at=tm)
                self.assertEqual(self.book.open_position()["spot_breach_hits"], 0)
            else:
                result = self.book.evaluate_open(Quotes(tm, 2., .9), 5988, tm, spot_at=tm)
                self.assertEqual(result["spot_breach_hits"], 1)
        self.assertIsNotNone(self.book.open_position())


    def test_confirmed_spot_stop_requires_fresh_evidence_after_outage(self):
        self.book.open_from_candidate(self.obs, self.now)
        first = self.now + timedelta(minutes=1)
        second = first + timedelta(minutes=1)
        self.book.evaluate_open(Quotes(first, 2, .9), 5988., first, spot_at=first)
        with self.assertRaisesRegex(ShadowError, "stale"):
            self.book.evaluate_open(Quotes(second, stale=True), 5988., second, spot_at=second)
        self.assertEqual(self.book.open_position()["spot_breach_hits"], 2)
        third = second + timedelta(seconds=5)
        with self.assertRaisesRegex(ShadowError, "confirmed spot"):
            self.book.evaluate_open(Quotes(third, 2, .9), None, third)
        fourth = third + timedelta(seconds=5)
        event = self.book.evaluate_open(Quotes(fourth, 2, .9), 5988., fourth, spot_at=second)
        self.assertEqual(event["reason"], "SPOT_INVALIDATION")


if __name__ == "__main__":
    unittest.main()
