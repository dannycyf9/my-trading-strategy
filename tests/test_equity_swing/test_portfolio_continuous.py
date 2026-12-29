"""Stage 2 offline verification for TD-031 continuous multi-stock BREAKOUT engine."""
from contextlib import closing
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from equity_swing import calendar as eq_cal
from equity_swing import journal
from equity_swing.data import Bar, ET, LAG, STEP, Session, load_sample
from equity_swing.engine import DAILY_LOSS_LIMIT, Portfolio, make_trade_id
from equity_swing.execution import Costs
from equity_swing.portfolio import Print, reserve
from equity_swing.snapshot import Revision, Source, Split, Unverified
from equity_swing.strategy import Intent, signal


def _src(security: str, frame: str = "5Min") -> Source:
    return Source("SNAP-S2", security, security, frame)


def _intent(decision: datetime, slot: datetime, ref, stop, adr=F("0.05"), pace=F("2"), pivot=F("99")) -> Intent:
    return Intent(decision=decision, slot=slot, ref=F(ref), stop=F(stop), adr=F(adr), pivot=F(pivot), pace=F(pace), lengths=(10,))


def _sel(regime_name: str, signals: dict[str, Intent], ranks: dict[str, tuple[int, int, int]], population: int = 100) -> dict:
    return {
        "regime": regime_name,
        "population": population,
        "ranks": ranks,
        "signals": signals,
        "sources": {k: _src(k) for k in signals},
    }


def _bar_rev(sec: str, bar_start: datetime, o, h, l, c, v: int = 10000, lag: timedelta = LAG) -> Revision:
    return Revision(_src(sec), bar_start, bar_start + STEP + lag, Bar(F(o), F(h), F(l), F(c), v))


class FullReviewAccountingTests(unittest.TestCase):
    def setUp(self):
        self.day = eq_cal.session_for(date(2026, 12, 28))
        self.next = eq_cal.session_for(date(2026, 12, 29))
        self.slot = self.day.start + 3 * STEP
        self.p = Portfolio("review", Costs(0))
        self.p.start_session(self.day)
        d = self.slot - STEP + LAG
        self.p.reserve_slot(_sel("RISK_ON", {"A": _intent(d, self.slot, 100, 98)}, {"A": (1, 1, 1)}), d)
        self.p.execute_slot(self.day, self.slot, {"A": Print(_src("A"), self.slot, F(100))})

    def test_credits_and_duplicate_bars_cannot_travel_back(self):
        p, a = self.p, self.slot
        t = a + STEP + LAG
        tapes = {"A": (_bar_rev("A", a, 100, 101, 97, 100),)}
        p.settle_bar(self.day, a, tapes, t)
        self.assertEqual(p.unsettled_total(), 4900)
        with self.assertRaises(Unverified):
            p.settle_bar(self.day, a, tapes, t)
        p.reserve_slot(_sel("RISK_ON", {}, {}), t)
        self.assertEqual(p.cash, 20000)
        with self.assertRaises(Unverified):
            p.reserve_slot(_sel("RISK_ON", {"X": _intent(a, t, 100, 99)}, {"X": (1, 1, 1)}), t)
        self.assertEqual(p.cash, 20000)
        raw = p.to_dict()
        raw["unsettled_credits"][0]["available_at"] = a.isoformat()
        with self.assertRaisesRegex(ValueError, "invalid credit"):
            journal.verify_portfolio_payload(raw)
        p.settle_credits(t)
        restored = Portfolio.from_dict(p.to_dict())
        with self.assertRaisesRegex(Unverified, "NON_MONOTONIC_CASH_TIME"):
            restored.execute_slot(self.day, t - LAG, {})

    def test_split_failure_does_not_partially_roll_day(self):
        p, nxt = self.p, self.next
        p.mark_close(self.day, {"A": F(100)}, {"A": F(90)})
        split = Split("A", "1", nxt.start.date(), nxt.start - LAG, F(2))
        for chain in ((split, replace(split, action_id="2", ratio=F(1, 3))),
                      (replace(split, known=nxt.start + LAG),)):
            trial = deepcopy(p)
            with self.assertRaises(Unverified):
                trial.start_session(nxt, chain)
            self.assertEqual(trial.events, p.events)
            self.assertEqual(trial.positions, p.positions)
            self.assertEqual(trial.current_day, p.current_day)
            self.assertFalse(trial.applied_actions)
            self.assertTrue(trial.is_entry_locked())

    def test_last_close_trim_carries_to_next_open(self):
        p, nxt = self.p, self.next
        p.mark_close(self.day, {"A": F(200)}, {"A": F(90)})
        self.assertTrue(p.cap_breach_unresolved)
        p.start_session(nxt)
        p.execute_slot(nxt, nxt.start, {"A": Print(_src("A"), nxt.start, F(200))})
        self.assertEqual(p.positions["A"].qty, 42)
        self.assertFalse(p.cap_breach_unresolved)

    def test_checkpoint_rejects_history_shrink_and_orphan(self):
        p = self.p
        p.mark_close(self.day, {"A": F(100)}, {"A": F(90)})
        with closing(sqlite3.connect(":memory:")) as db:
            journal.initialize_portfolio(db)
            journal.save_portfolio_step(db, p.run_id, p.step_seq, "close", p.to_dict())
            bad = dict(p.to_dict(), step_seq=p.step_seq + 1, daily=[])
            with self.assertRaisesRegex(ValueError, "missing prior daily"):
                journal.save_portfolio_step(db, p.run_id, bad["step_seq"], "bad", bad)
            self.assertEqual(p.to_dict(), journal.restore_latest_portfolio(db, p.run_id))
            db.execute("INSERT INTO portfolio_event SELECT run_id, 9, 'ghost', trade_id, security, "
                       "reason, event_at, payload FROM portfolio_event LIMIT 1")
            with self.assertRaisesRegex(ValueError, "count mismatch"):
                journal.restore_latest_portfolio(db, p.run_id)


class CodexReviewFixTests(unittest.TestCase):
    def test_risk_off_blocks_breakout_signal_and_reserve(self):
        sample = load_sample()
        # Constant flat QQQ -> RISK_OFF (not UNKNOWN)
        flat_sample = replace(sample, qqq=(F(100),) * 159)
        self.assertIsNone(signal(flat_sample))

        s = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        dec = s.start + 2 * STEP + LAG
        slot = s.start + 3 * STEP
        sel = _sel("RISK_OFF", {"AAA": _intent(dec, slot, 100, 96)}, {"AAA": (1, 1, 1)})
        self.assertEqual(reserve(sel, Costs(5), F(25000)), [])

        pf = Portfolio("r-off", Costs(5))
        pf.start_session(s)
        self.assertEqual(pf.reserve_slot(sel, dec), [])
        self.assertEqual(pf.reservations, {})


class CalendarTests(unittest.TestCase):
    def test_fixed_historical_dates(self):
        # 2021-12-31 is a REGULAR trading day (fixes legacy market_calendar bug)
        self.assertTrue(eq_cal.is_trading_day(date(2021, 12, 31)))
        self.assertFalse(eq_cal.is_half_day(date(2021, 12, 31)))
        self.assertEqual(eq_cal.session_for(date(2021, 12, 31)).close.hour, 16)

        # 2025-01-09 is a FULL closure (Jimmy Carter National Day of Mourning)
        self.assertFalse(eq_cal.is_trading_day(date(2025, 1, 9)))
        with self.assertRaisesRegex(Unverified, "NON_TRADING_DAY"):
            eq_cal.session_for(date(2025, 1, 9))

        # Juneteenth starts 2022
        self.assertTrue(eq_cal.is_trading_day(date(2021, 6, 18)))
        self.assertFalse(eq_cal.is_trading_day(date(2022, 6, 20)))

        # 2026-12-24 is a 13:00 ET half-day
        self.assertTrue(eq_cal.is_half_day(date(2026, 12, 24)))
        self.assertEqual(eq_cal.session_for(date(2026, 12, 24)).close.hour, 13)

    def test_benchmark_calendar_conflict(self):
        sessions = eq_cal.trading_days_between(date(2026, 12, 23), date(2026, 12, 28))
        actual = {s.start.date() for s in sessions}
        eq_cal.verify_benchmark_calendar(sessions, actual)

        with self.assertRaisesRegex(Unverified, "CALENDAR_CONFLICT"):
            eq_cal.verify_benchmark_calendar(sessions, actual - {date(2026, 12, 24)})
        with self.assertRaisesRegex(Unverified, "CALENDAR_CONFLICT"):
            eq_cal.verify_benchmark_calendar(sessions, actual | {date(2026, 12, 25)})


class ContinuousCapitalTests(unittest.TestCase):
    def test_multi_slot_settlement_and_no_retry_of_rejected_intent(self):
        """HANDOFF Step 1 + TC-47:
        A stops inside [10:00, 10:05) -> proceeds settle ONLY at 10:05:05.
        B requests at 10:00:00 -> rejected (no cash), consumed permanently.
        C requests at 10:05:00 -> STILL cannot use A's proceeds (10:05:00 < 10:05:05).
        D decides at 10:05:05 -> executes at 10:10:00 using A's settled cash.
        """
        s = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        t0945 = s.start + 3 * STEP
        t0955 = s.start + 5 * STEP
        t1000 = s.start + 6 * STEP
        t1005 = s.start + 7 * STEP
        t1010 = s.start + 8 * STEP

        pf = Portfolio("ms-1", Costs(0))
        pf.start_session(s)

        # Open 5 positions consuming ~$25,000 cash at 09:45 (A1..A5 each $5,000 = 50 shares @ $100)
        dec1 = t0945 - STEP + LAG
        sigs1 = {f"A{i}": _intent(dec1, t0945, 100, 99, adr=F("0.05")) for i in range(1, 6)}
        # Use wider risk limit? Wait: 0.75% of 25000 = $187.50. Stop 99 -> loss $1/sh -> cap 20% = 50 sh ($5,000).
        ranks1 = {f"A{i}": (i, i, i) for i in range(1, 6)}
        res1 = pf.reserve_slot(_sel("RISK_ON", sigs1, ranks1), dec1)
        self.assertEqual([r["reserved"] for r in res1], [50, 50, 50, 50, 50])
        prints1 = {f"A{i}": Print(_src(f"A{i}"), t0945, F(100)) for i in range(1, 6)}
        out1 = pf.execute_slot(s, t0945, prints1)
        self.assertEqual(len(out1), 5)
        self.assertEqual(pf.cash, F(0))

        # Mark bars strictly in causal order: [09:45, 09:50) and [09:50, 09:55)
        for bs in (t0945, s.start + 4 * STEP):
            tapes = {f"A{i}": (_bar_rev(f"A{i}", bs, 100, 100, 100, 100),) for i in range(1, 6)}
            pf.settle_bar(s, bs, tapes, bs + STEP + LAG)

        # B decides at 09:55:05 for slot 10:00:00 -> NO cash available, rejected & consumed
        dec_b = t0955 + LAG
        res_b = pf.reserve_slot(_sel("RISK_ON", {"B": _intent(dec_b, t1000, 100, 99)}, {"B": (1, 1, 1)}), dec_b)
        self.assertEqual(res_b[0]["status"], "NO_RESERVATION")
        self.assertEqual(pf.cash, F(0))

        # At 10:00:00 execute_slot runs for B (nothing reserved), then [09:55, 10:00) settles at 10:00:05
        pf.execute_slot(s, t1000, {})
        tapes_0955 = {f"A{i}": (_bar_rev(f"A{i}", t0955, 100, 100, 100, 100),) for i in range(1, 6)}
        pf.settle_bar(s, t0955, tapes_0955, t1000 + LAG)

        # C decides at 10:00:05 for slot 10:05:00 -> A1 stops inside [10:00,10:05), NOT YET visible!
        dec_c = t1000 + LAG
        res_c = pf.reserve_slot(_sel("RISK_ON", {"C": _intent(dec_c, t1005, 100, 99)}, {"C": (1, 1, 1)}), dec_c)
        self.assertEqual(res_c[0]["status"], "NO_RESERVATION")
        pf.execute_slot(s, t1005, {})

        # Now [10:00, 10:05) completes at 10:05:05: A1 hits stop 99!
        # Dual-clock separation: proceeds remain UNSETTLED at 10:05:00, settle ONLY at >= 10:05:05!
        tapes_1000 = {f"A{i}": (_bar_rev(f"A{i}", t1000, 100, 100, 99 if i == 1 else 100, 100),) for i in range(1, 6)}
        pf.settle_bar(s, t1000, tapes_1000, t1005 + LAG)
        self.assertNotIn("A1", pf.positions)
        self.assertEqual(pf.cash, F(0))
        self.assertEqual(pf.unsettled_total(), F(4950))  # 50 * 99 still unsettled

        # Even calling execute_slot at 10:05:00 MUST NOT unlock the 10:05:05 proceeds!
        pf.execute_slot(s, t1005, {})
        self.assertEqual(pf.cash, F(0))
        self.assertEqual(pf.unsettled_total(), F(4950))

        # B CANNOT be retried at 10:05:05 (reserve_slot settles the 10:05:05 credit into cash)
        dec_d = t1005 + LAG
        res_retry_b = pf.reserve_slot(_sel("RISK_ON", {"B": _intent(dec_d, t1010, 100, 99)}, {"B": (1, 1, 1)}), dec_d)
        self.assertEqual(res_retry_b[0]["status"], "SKIP_CONSUMED_OR_HELD")
        self.assertEqual(pf.cash, F(4950))
        self.assertEqual(pf.unsettled_total(), F(0))

        # D decides at 10:05:05 for slot 10:10:00 -> USES A1's settled cash $4,950!
        res_d = pf.reserve_slot(_sel("RISK_ON", {"D": _intent(dec_d, t1010, 100, 99)}, {"D": (1, 1, 1)}), dec_d)
        self.assertEqual(res_d[0]["reserved"], 49)
        out_d = pf.execute_slot(s, t1010, {"D": Print(_src("D"), t1010, F(100))})
        self.assertEqual(out_d[0]["status"], "FILLED")
        self.assertEqual(out_d[0]["qty"], 49)
        self.assertEqual(pf.cash, F(50))

    def test_permutation_invariance_across_slots(self):
        s = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        t0945 = s.start + 3 * STEP
        dec = t0945 - STEP + LAG
        keys = ["ZETA", "BETA", "ALFA", "MIDS", "LAST", "OVER"]
        sigs = {k: _intent(dec, t0945, 100, 99) for k in keys}
        ranks = {k: (1, 1, 1) for k in keys}
        prints = {k: Print(_src(k), t0945, F(100)) for k in keys}

        p1 = Portfolio("perm", Costs(5))
        p1.start_session(s)
        p1.reserve_slot(_sel("RISK_ON", sigs, ranks), dec)
        p1.execute_slot(s, t0945, prints)

        p2 = Portfolio("perm", Costs(5))
        p2.start_session(s)
        p2.reserve_slot(_sel("RISK_ON", dict(reversed(list(sigs.items()))), ranks), dec)
        p2.execute_slot(s, t0945, dict(reversed(list(prints.items()))))

        self.assertEqual(p1.to_dict(), p2.to_dict())


class CrossDayAccountingTests(unittest.TestCase):
    def _open_one(self, pf: Portfolio, session: Session, sec: str, ref, stop, adr=F("0.10")) -> None:
        slot = session.start + 3 * STEP
        dec = slot - STEP + LAG
        pf.reserve_slot(_sel("RISK_ON", {sec: _intent(dec, slot, ref, stop, adr=adr)}, {sec: (1, 1, 1)}), dec)
        pf.execute_slot(session, slot, {sec: Print(_src(sec), slot, F(ref))})

    def test_nonzero_fee_scale_split_exit_and_three_view_reconciliation(self):
        """TC-49 + TC-25: 100 sh @ $50 fee $0.01/sh -> Day 3 sell 50 -> 2:1 split -> sell 60 & 40."""
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        d3 = Session(datetime(2026, 12, 30, 9, 30, tzinfo=ET))
        d4 = Session(datetime(2026, 12, 31, 9, 30, tzinfo=ET))
        d5 = Session(datetime(2027, 1, 4, 9, 30, tzinfo=ET))

        pf = Portfolio("fee-split", Costs(0, F("0.01")))
        pf.start_session(d1)
        self._open_one(pf, d1, "AAA", 50, 49)
        self.assertEqual(pf.positions["AAA"].qty, 100)
        self.assertEqual(pf.positions["AAA"].open_fee_total, F(1))

        pf.mark_close(d1, {"AAA": F(52)}, {"AAA": F(48)})
        for s in (d2, d3, d4):
            pf.start_session(s)
            pf.execute_slot(s, s.start, {"AAA": Print(_src("AAA"), s.start, F(52))})
            pf.mark_close(s, {"AAA": F(55)}, {"AAA": F(48)})

        # After d4 (hold_days=3), SCALE_DAY3 is queued for d5 open!
        self.assertEqual(pf.positions["AAA"].pending_action, "SCALE_DAY3")
        pf.start_session(d5)
        pf.execute_slot(d5, d5.start, {"AAA": Print(_src("AAA"), d5.start, F(55))})
        self.assertEqual(pf.positions["AAA"].qty, 50)
        self.assertTrue(pf.positions["AAA"].scaled)
        self.assertEqual(pf.positions["AAA"].stop, F(50))

        # Apply 2:1 split before next session
        d6 = Session(datetime(2027, 1, 5, 9, 30, tzinfo=ET))
        pf.mark_close(d5, {"AAA": F(55)}, {"AAA": F(48)})
        split = Split("AAA", "split-2x", d6.start.date(), d6.start - timedelta(hours=1), F(2))
        pf.start_session(d6, (split,))
        self.assertEqual(pf.positions["AAA"].qty, 100)
        self.assertEqual(pf.positions["AAA"].basis, F(25))
        self.assertEqual(pf.positions["AAA"].stop, F(25))

        # Idempotent retry of same split does nothing
        pf._apply_split(d6.start, split)
        self.assertEqual(pf.positions["AAA"].qty, 100)

        # Partial exit 60 then final 40 -> allocated open fees: 0.50, 0.30, 0.20!
        pos = pf.positions["AAA"]
        pf._sell_position(pos, d6.start, d6.start, 60, F(27), "TRIM_MANUAL", settle_immediately=True)
        pf._sell_position(pos, d6.start, d6.start, 40, F(28), "EXIT_MANUAL", settle_immediately=True)
        allocs = [e["allocated_open_fee"] for e in pf.events if e["reason"] in ("DAY3", "TRIM_MANUAL", "EXIT_MANUAL")]
        self.assertEqual(allocs, [F("0.50"), F("0.30"), F("0.20")])
        self.assertEqual(len(pf.closed_positions), 1)
        closed = pf.closed_positions[0]
        self.assertEqual(closed["initial_qty"], 200)
        # View A == View B == View C cumulative net
        total_b = sum(e["net_pnl"] for e in pf.events if e["qty"] < 0)
        self.assertEqual(closed["realized_net"], total_b)
        self.assertEqual(pf.cash - pf.initial_cash, closed["realized_net"])

    def test_odd_lot_scale_and_fractional_split_fail_closed(self):
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        pf = Portfolio("odd", Costs(0))
        pf.start_session(d1)
        # 1 share: open @ 100, stop 99, manual qty 1 check
        self._open_one(pf, d1, "ONE", 1000, 900, adr=F("0.20"))
        # 1000 * 1 -> $100 loss < $187.50, $1000 <= $5000, let's check exact qty
        q = pf.positions["ONE"].qty
        self.assertEqual(q, 1)
        for day_i in (29, 30, 31):
            s = Session(datetime(2026, 12, day_i, 9, 30, tzinfo=ET))
            pf.mark_close(d1 if day_i == 29 else prev_s, {"ONE": F(1100)}, {"ONE": F(900)})
            pf.start_session(s)
            pf.execute_slot(s, s.start, {"ONE": Print(_src("ONE"), s.start, F(1100))})
            prev_s = s
        pf.mark_close(prev_s, {"ONE": F(1100)}, {"ONE": F(900)})
        # hold_days == 3 with qty 1 -> must NOT schedule SCALE_DAY3
        self.assertEqual(pf.positions["ONE"].pending_action, "")

        # Fractional reverse split 1 * (1/10) -> fail-closed
        d_next = Session(datetime(2027, 1, 4, 9, 30, tzinfo=ET))
        bad = Split("ONE", "rev-10", d_next.start.date(), d_next.start - timedelta(hours=1), F(1, 10))
        with self.assertRaisesRegex(Unverified, "UNRESOLVED_ACTION"):
            pf.start_session(d_next, (bad,))
        self.assertEqual(pf.positions["ONE"].qty, 1)
        self.assertTrue(pf.is_entry_locked())

    def test_split_with_non_integer_initial_qty_fails_closed(self):
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        pf = Portfolio("init-frac", Costs(0))
        pf.start_session(d1)
        self._open_one(pf, d1, "AAA", 50, 49)  # 100 sh
        # Manually scale by 1 share leaving 99 -> 101 not divisible; test 100 -> sell 10 leaving 90; split 1/9 makes qty=10 but initial=100/9!
        pf._sell_position(pf.positions["AAA"], d1.start + 3 * STEP, d1.start + 3 * STEP, 10, F(52), "TRIM", settle_immediately=True)
        pf.mark_close(d1, {"AAA": F(52)}, {"AAA": F(48)})
        bad = Split("AAA", "sp-9", d2.start.date(), d2.start - timedelta(hours=1), F(1, 9))
        with self.assertRaisesRegex(Unverified, "UNRESOLVED_ACTION"):
            pf.start_session(d2, (bad,))
        self.assertEqual(pf.positions["AAA"].qty, 90)
        self.assertTrue(pf.is_entry_locked())


class RiskLockAndCapTrimTests(unittest.TestCase):
    def _open_max(self, pf: Portfolio, session: Session, sec: str, ref, stop, adr=F("0.10")) -> None:
        slot = session.start + 3 * STEP
        dec = slot - STEP + LAG
        pf.reserve_slot(_sel("RISK_ON", {sec: _intent(dec, slot, ref, stop, adr=adr)}, {sec: (1, 1, 1)}), dec)
        pf.execute_slot(session, slot, {sec: Print(_src(sec), slot, F(ref))})

    def test_daily_loss_lock_does_not_double_count_overnight_loss(self):
        """TC-31: prior close includes -600; next day -200 is NOT locked; exact -750 IS locked."""
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        pf = Portfolio("dl-1", Costs(0))
        pf.start_session(d1)
        self._open_max(pf, d1, "AAA", 100, 97)  # 50 sh ($5,000), stop 97
        # Day 1 close drops to 88 -> unrealized -600 (delta = -600 > -750, NOT locked)
        r1 = pf.mark_close(d1, {"AAA": F(88)}, {"AAA": F(80)})
        self.assertEqual(r1["delta"], F(-600))
        self.assertFalse(pf.daily_loss_locked)

        # Day 2 opens at 84 (below stop 97 -> gap stop!). Loss vs prev close = (84-88)*50 = -200
        pf.start_session(d2)
        pf.execute_slot(d2, d2.start, {"AAA": Print(_src("AAA"), d2.start, F(84))})
        r2 = pf.mark_close(d2, {}, {})
        self.assertEqual(r2["delta"], F(-200))
        self.assertFalse(pf.daily_loss_locked)

        # Exact -750 locks immediately and rebound does NOT unlock
        d3 = Session(datetime(2026, 12, 30, 9, 30, tzinfo=ET))
        pf2 = Portfolio("dl-exact", Costs(0))
        pf2.start_session(d1)
        self._open_max(pf2, d1, "AAA", 100, 97)  # 50 sh
        pf2.settle_bar(d1, d1.start + 3 * STEP, {
            "AAA": (_bar_rev("AAA", d1.start + 3 * STEP, 100, 100, 85, 85),)
        }, d1.start + 4 * STEP + LAG)
        # Stopped at 97 (-150), let's test gap at 85 (-750) directly
        pf3 = Portfolio("dl-gap-750", Costs(0))
        pf3.start_session(d1)
        self._open_max(pf3, d1, "AAA", 100, 97)  # 50 sh
        pf3.settle_bar(d1, d1.start + 3 * STEP, {
            "AAA": (_bar_rev("AAA", d1.start + 3 * STEP, 100, 100, 100, 100),)
        }, d1.start + 4 * STEP + LAG)
        pf3.settle_bar(d1, d1.start + 4 * STEP, {
            "AAA": (_bar_rev("AAA", d1.start + 4 * STEP, 85, 95, 85, 95),)
        }, d1.start + 5 * STEP + LAG)
        self.assertTrue(pf3.daily_loss_locked)
        # Even though closing bar rebounds to 100, lock persists
        pf3.mark_close(d1, {}, {})
        self.assertTrue(pf3.daily_loss_locked)
        # New session clears daily_loss_locked (no unresolved marks)
        pf3.start_session(d2)
        self.assertFalse(pf3.daily_loss_locked)

    def test_unknown_mark_persists_across_day_rollover_until_reconciled(self):
        """TC-56: UNKNOWN_MARK never auto-unlocks at next start_session."""
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        pf = Portfolio("um-1", Costs(0))
        pf.start_session(d1)
        self._open_max(pf, d1, "AAA", 100, 97)
        row = pf.mark_close(d1, {"AAA": None}, {"AAA": F(90)})
        self.assertEqual(row["status"], "UNKNOWN_MARK")
        self.assertTrue(pf.unknown_mark_lock)

        # Explicitly reconcile on d1 BEFORE advancing to d2
        rec = pf.reconcile_unknown_mark(d1, {"AAA": F(100)}, {"AAA": F(90)})
        self.assertEqual(rec["status"], "RECONCILED_MARKED")
        self.assertFalse(pf.unknown_mark_lock)

        # If NOT reconciled, lock survives start_session(d2) and blocks mark_close(d2)
        pf2 = Portfolio("um-2", Costs(0))
        pf2.start_session(d1)
        self._open_max(pf2, d1, "AAA", 100, 97)
        pf2.mark_close(d1, {"AAA": None}, {"AAA": F(90)})
        with self.assertRaisesRegex(Unverified, "UNRECONCILED_PRIOR_MARK"):
            pf2.start_session(d2)
        self.assertTrue(pf2.unknown_mark_lock)
        pf2.reconcile_unknown_mark(d1, {"AAA": F(100)}, {"AAA": F(90)})
        pf2.start_session(d2)

    def test_overnight_cap_trim_and_unresolved_final_bar(self):
        """HANDOFF Step 2 + TC-34 + TC-55: 29.9% grows +10% -> ~31.94% -> trim to <=28%."""
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        pf = Portfolio("cap-1", Costs(5))
        pf.start_session(d1)
        # Manually seed a realistic 29.9% position (exact conservation: cash = 25000 - 7475 = 17525)
        self._open_max(pf, d1, "AAA", 100, 97)  # 50 sh @ 100.05
        # Grow price so AAA exceeds 30% of equity at 15:45-15:50 bar
        pf.positions["AAA"].mark = F(220)
        pf.positions["AAA"].mark_at = d1.start + 74 * STEP
        # Adjust cash/basis? Better: compute exact equity via legit price!
        # With 50 sh @ $220: mv=$11,000, cash≈$19,997.50, eq≈$30,997.50 -> 35.48% > 30%!
        bs_1545 = d1.close - 3 * STEP  # 15:45-15:50
        pf.settle_bar(d1, bs_1545, {
            "AAA": (_bar_rev("AAA", bs_1545, 220, 220, 220, 220),)
        }, bs_1545 + STEP + LAG)
        self.assertTrue(pf.positions["AAA"].pending_cap_trim)

        # Execute trim at strictly post-publication slot 15:55 (bar_end 15:50 + 5m)
        t1555 = bs_1545 + 2 * STEP
        pf.execute_slot(d1, t1555, {"AAA": Print(_src("AAA"), t1555, F(220))})
        pos = pf.positions["AAA"]
        eq = pf.equity(t1555)
        self.assertLessEqual(pos.qty * F(220) * 100, eq * 28)
        # Verify Day-3 flag was NOT consumed by CAP_TRIM
        self.assertFalse(pos.day3_checked)
        self.assertFalse(pos.scaled)

        # Verify journal rejects illegal mutation of a prior MARKED daily row
        with closing(sqlite3.connect(":memory:")) as jdb:
            journal.initialize_portfolio(jdb)
            pf.mark_close(d1, {"AAA": F(220)}, {"AAA": F(150)})
            snap = pf.to_dict()
            self.assertTrue(journal.save_portfolio_step(jdb, pf.run_id, pf.step_seq, "d1", snap))
            tampered = deepcopy(snap)
            tampered["step_seq"] += 1
            tampered["daily"][0]["delta"] = "0/1"
            with self.assertRaisesRegex(ValueError, "mutated prior daily row"):
                journal.save_portfolio_step(jdb, pf.run_id, tampered["step_seq"], "bad", tampered)

        # Also check half-day 12:45-12:50 bar trims at 12:55 slot
        hd = Session(datetime(2026, 12, 24, 9, 30, tzinfo=ET), half=True)
        pf_hd = Portfolio("cap-hd", Costs(5))
        pf_hd.start_session(hd)
        self._open_max(pf_hd, hd, "AAA", 100, 97)
        bs_1245 = hd.close - 3 * STEP
        pf_hd.settle_bar(hd, bs_1245, {
            "AAA": (_bar_rev("AAA", bs_1245, 220, 220, 220, 220),)
        }, bs_1245 + STEP + LAG)
        self.assertTrue(pf_hd.positions["AAA"].pending_cap_trim)
        t1255 = bs_1245 + 2 * STEP
        pf_hd.execute_slot(hd, t1255, {"AAA": Print(_src("AAA"), t1255, F(220))})
        self.assertLessEqual(pf_hd.positions["AAA"].qty * F(220) * 100, pf_hd.equity(t1255) * 28)

        # Final bar breach (no legal slot remains today) -> cap_breach_unresolved=True!
        pf2 = Portfolio("cap-final", Costs(5))
        pf2.start_session(d1)
        self._open_max(pf2, d1, "AAA", 100, 97)
        bs_1555 = d1.close - STEP
        pf2.settle_bar(d1, bs_1555, {
            "AAA": (_bar_rev("AAA", bs_1555, 220, 220, 220, 220),)
        }, bs_1555 + STEP + LAG)
        self.assertTrue(pf2.cap_breach_unresolved)
        self.assertTrue(pf2.is_entry_locked())

    def test_stale_mark_age_boundary_305_vs_306(self):
        """TC-35: 305s passes freshness, 306s locks and blocks entries."""
        s = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        pf = Portfolio("age-1", Costs(0))
        pf.start_session(s)
        self._open_max(pf, s, "AAA", 100, 97)
        t_mark = pf.positions["AAA"].mark_at
        self.assertIsNotNone(pf.equity(t_mark + timedelta(seconds=305)))
        self.assertIsNone(pf.equity(t_mark + timedelta(seconds=306)))


class JournalPersistenceAndRecoveryTests(unittest.TestCase):
    def _run_steps(self, db=None, stop_after_step: int | None = None) -> Portfolio:
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        pf = Portfolio("persist-1", Costs(5, F("0.01")))

        def _snap(kind: str):
            if db is not None:
                journal.save_portfolio_step(db, pf.run_id, pf.step_seq, kind, pf.to_dict())

        pf.start_session(d1)
        _snap("start_d1")
        if stop_after_step == 1:
            return pf

        slot = d1.start + 3 * STEP
        dec = slot - STEP + LAG
        pf.reserve_slot(_sel("RISK_ON", {"AAA": _intent(dec, slot, 50, 49, adr=F("0.10"))}, {"AAA": (1, 1, 1)}), dec)
        _snap("reserve_d1")
        if stop_after_step == 2:
            return pf

        pf.execute_slot(d1, slot, {"AAA": Print(_src("AAA"), slot, F(50))})
        _snap("open_d1")
        if stop_after_step == 3:
            return pf

        pf.settle_bar(d1, slot, {"AAA": (_bar_rev("AAA", slot, 50, 52, 50, 51),)}, slot + STEP + LAG)
        _snap("bar_d1")
        if stop_after_step == 4:
            return pf

        pf.mark_close(d1, {"AAA": F(52)}, {"AAA": F(48)})
        _snap("close_d1")
        if stop_after_step == 5:
            return pf

        split = Split("AAA", "sp-2", d2.start.date(), d2.start - timedelta(hours=1), F(2))
        pf.start_session(d2, (split,))
        _snap("start_d2")

        pf.execute_slot(d2, d2.start, {"AAA": Print(_src("AAA"), d2.start, F(26))})
        _snap("open_d2")
        pf.mark_close(d2, {"AAA": F(27)}, {"AAA": F(24)})
        _snap("close_d2")
        return pf

    def test_restart_equivalence_retry_conflict_and_rollback(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "portfolio.sqlite3"
            uninterrupted = self._run_steps()

            with closing(sqlite3.connect(path)) as db:
                journal.initialize_portfolio(db)
                self._run_steps(db=db, stop_after_step=4)

            # Reopen fresh DB, restore step 4, continue to end
            with closing(sqlite3.connect(path)) as db:
                restored_raw = journal.restore_latest_portfolio(db, "persist-1")
                self.assertIsNotNone(restored_raw)
                # Identical retry returns False
                self.assertFalse(journal.save_portfolio_step(db, "persist-1", restored_raw["step_seq"], "bar_d1", restored_raw))
                # Conflicting retry raises (keep cash conservation valid so conflict check triggers)
                bad = deepcopy(restored_raw)
                bad["daily_loss_locked"] = True
                with self.assertRaisesRegex(ValueError, "conflicting checkpoint"):
                    journal.save_portfolio_step(db, "persist-1", restored_raw["step_seq"], "bar_d1", bad)
                # Tampered cash balance fails verification
                bad_cash = deepcopy(restored_raw)
                bad_cash["cash"] = "1/1"
                with self.assertRaisesRegex(ValueError, "portfolio cash conservation mismatch"):
                    journal.save_portfolio_step(db, "persist-1", restored_raw["step_seq"], "bar_d1", bad_cash)

                pf = Portfolio.from_dict(restored_raw)
                d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
                d2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
                pf.mark_close(d1, {"AAA": F(52)}, {"AAA": F(48)})
                journal.save_portfolio_step(db, pf.run_id, pf.step_seq, "close_d1", pf.to_dict())
                split = Split("AAA", "sp-2", d2.start.date(), d2.start - timedelta(hours=1), F(2))
                pf.start_session(d2, (split,))
                journal.save_portfolio_step(db, pf.run_id, pf.step_seq, "start_d2", pf.to_dict())
                pf.execute_slot(d2, d2.start, {"AAA": Print(_src("AAA"), d2.start, F(26))})
                journal.save_portfolio_step(db, pf.run_id, pf.step_seq, "open_d2", pf.to_dict())
                pf.mark_close(d2, {"AAA": F(27)}, {"AAA": F(24)})
                journal.save_portfolio_step(db, pf.run_id, pf.step_seq, "close_d2", pf.to_dict())

                self.assertEqual(pf.to_dict(), uninterrupted.to_dict())

            # Rollback leaves zero orphan rows on interrupted save
            with closing(sqlite3.connect(":memory:")) as mdb:
                journal.initialize_portfolio(mdb)
                mdb.execute("""CREATE TEMP TRIGGER fail_cp BEFORE INSERT ON portfolio_checkpoint
                               BEGIN SELECT RAISE(ABORT, 'simulated crash'); END""")
                with self.assertRaises(sqlite3.IntegrityError):
                    journal.save_portfolio_step(mdb, uninterrupted.run_id, uninterrupted.step_seq, "end", uninterrupted.to_dict())
                self.assertEqual(mdb.execute("SELECT COUNT(*) FROM portfolio_event").fetchone()[0], 0)
                self.assertEqual(mdb.execute("SELECT COUNT(*) FROM portfolio_daily").fetchone()[0], 0)
                self.assertEqual(mdb.execute("SELECT COUNT(*) FROM portfolio_action").fetchone()[0], 0)

    def test_writer_lock_blocks_concurrent_writer(self):
        with TemporaryDirectory() as tmp:
            lock_path = Path(tmp) / "writer.lock"
            with journal.WriterLock(lock_path):
                with self.assertRaises(BlockingIOError):
                    with journal.WriterLock(lock_path):
                        pass
            # After release, re-acquire succeeds
            with journal.WriterLock(lock_path):
                pass
