"""Stage 4 unit tests for Setup 2 (EP) and physically isolated PARABOLIC_SHORT."""
from dataclasses import replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
import unittest

from equity_swing.calendar import session_for
from equity_swing.data import ET, LAG, STEP, Bar, Session
from equity_swing.engine import Portfolio
from equity_swing.execution import Costs, size
from equity_swing.portfolio import Print, priority
from equity_swing.short_obs import (
    SHORT_LEDGER,
    ShortObservationBook,
    VWAPBar,
    cumulative_vwap,
    parabolic_prescreen,
    parabolic_short_confirmation,
    short_tail_stress_report,
)
from equity_swing.snapshot import Revision, Source, Unverified
from equity_swing.strategy import Intent, ep_confirmation, merge_long_signals


def _src(sec: str, sym: str) -> Source:
    return Source(snapshot="s4-snap", security=sec, symbol=sym, frame="5Min", feed="SYNTHETIC_SIP")


def _ep_days(close: F = F(100), n: int = 70) -> tuple[Bar, ...]:
    return tuple(Bar(close, close + F(1), close - F(1), close, 1_000_000) for _ in range(n))


def _short_days(n: int = 155) -> tuple[Bar, ...]:
    rows = [Bar(F(40), F(41), F(39), F(40), 1_000_000) for _ in range(n - 11)]
    closes = [F(40), F(41), F(42), F(43), F(44), F(45), F(46), F(48), F(54), F(62), F(72)]
    for c in closes:
        rows.append(Bar(c - F(1), c + F(1), c - F(1), c, 2_000_000))
    return tuple(rows)


def _ep_bars(open_p: F = F(112), v1: int = 300_000, v2: int = 250_000, v3: int = 250_000, v4: int = 200_000):
    return [
        VWAPBar(open_p, open_p + F(2), open_p - F(2), open_p + F(1), v1, open_p),
        VWAPBar(open_p + F(1), open_p + F(1), open_p - F(1), open_p, v2, open_p),
        VWAPBar(open_p, open_p + F(2), open_p - F(1), open_p + F(1), v3, open_p + F(1)),
        VWAPBar(open_p + F(1), open_p + F(4), open_p + F(1), open_p + F(3), v4, open_p + F(2)),
    ]


class EpAndShortObsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.s1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        self.s_half = Session(datetime(2026, 12, 24, 9, 30, tzinfo=ET), half=True)

    def test_tc38_ep_neglect_gap_and_news_metadata(self) -> None:
        days = list(_ep_days(F(100)))
        # Exact boundary R_20 == 0.20 must be rejected (strict <).
        days[-21] = Bar(F(100), F(101), F(99), F(100), 1_000_000)
        days[-1] = Bar(F(119), F(121), F(118), F(120), 1_000_000)
        bars_20 = _ep_bars(F(138))
        self.assertIsNone(ep_confirmation(self.s1, tuple(days), tuple(days[-20:]), bars_20, F(6, 100), "RISK_ON", normal_open_verified=True))

        # Exact boundary R_63 == 0.40 must be rejected (strict <).
        days = list(_ep_days(F(100)))
        days[-64] = Bar(F(100), F(101), F(99), F(100), 1_000_000)
        days[-1] = Bar(F(139), F(141), F(138), F(140), 1_000_000)
        days[-21] = Bar(F(130), F(131), F(129), F(130), 1_000_000)
        self.assertIsNone(ep_confirmation(self.s1, tuple(days), tuple(days[-20:]), _ep_bars(F(160)), F(6, 100), "RISK_ON", normal_open_verified=True))

        # RISK_ON accepts 10% gap; RISK_OFF requires >= 15% gap.
        clean = _ep_days(F(100))
        self.assertIsNotNone(ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(110)), F(6, 100), "RISK_ON", normal_open_verified=True))
        self.assertIsNone(ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(114)), F(6, 100), "RISK_OFF", normal_open_verified=True))
        ep_off = ep_confirmation(
            self.s1, clean, clean[-20:], _ep_bars(F(115)), F(6, 100), "RISK_OFF",
            normal_open_verified=True, news_headlines=("BEAT",),
        )
        self.assertIsNotNone(ep_off)
        self.assertEqual(ep_off.risk_pct, F(1, 400))  # exact 1/3 of 0.75%
        self.assertEqual(ep_off.news_status, "ATTACHED")

        ep_no_news = ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(110)), F(6, 100), "RISK_ON", normal_open_verified=True)
        self.assertEqual(ep_no_news.news_status, "MISSING")

        # Missing normal-open evidence also fails closed.
        self.assertIsNone(ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(112)), F(6, 100), "RISK_ON"))
        self.assertIsNone(
            ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(112)), F(6, 100), "RISK_ON", normal_open_verified=False)
        )
        self.assertIsNone(ep_confirmation(self.s1, clean, clean[-20:], _ep_bars(F(112)), F(6, 100), "UNKNOWN", normal_open_verified=True))

    def test_tc46_ep_fixed_3bar_volume_window_never_extended(self) -> None:
        days = _ep_days(F(100))
        # Only 3 bars visible -> cannot confirm yet (earliest slot 09:55 ET).
        bars = _ep_bars(F(112))
        self.assertIsNone(ep_confirmation(self.s1, days, days[-20:], bars[:3], F(6, 100), "RISK_ON", normal_open_verified=True))

        # Low 3-bar volume (740k/1M = 0.74 < 0.75) NOT rescued by huge bar 4 volume.
        low_bars = _ep_bars(F(112), v1=250_000, v2=250_000, v3=240_000, v4=5_000_000)
        self.assertIsNone(ep_confirmation(self.s1, days, days[-20:], low_bars, F(6, 100), "RISK_ON", normal_open_verified=True))

        # 4th bar confirmation gives earliest slot 09:55:00 ET.
        good = ep_confirmation(self.s1, days, days[-20:], bars, F(6, 100), "RISK_ON", normal_open_verified=True)
        self.assertIsNotNone(good)
        self.assertEqual(good.slot, self.s1.start.replace(hour=9, minute=55))
        self.assertEqual(good.open_vol_ratio, F(4, 5))

    def test_tc32_collision_merge_and_ep_priority(self) -> None:
        days = _ep_days(F(100))
        ep = ep_confirmation(self.s1, days, days[-20:], _ep_bars(F(112)), F(6, 100), "RISK_ON", normal_open_verified=True)
        bo = Intent(
            decision=ep.decision, slot=ep.slot, ref=F(50), stop=F(48),
            adr=F(6, 100), pivot=F(49), pace=F(3), lengths=(10,),
        )
        merged = merge_long_signals({"A": bo, "B": bo}, {"A": ep})
        self.assertEqual(merged["A"].setup, "EP")
        self.assertEqual(merged["A"].tags, ("EP", "BREAKOUT"))
        self.assertEqual(merged["B"].setup, "BREAKOUT")
        with self.assertRaisesRegex(ValueError, "different signal auctions"):
            merge_long_signals({"A": replace(bo, slot=bo.slot + STEP)}, {"A": ep})

        sel = {"signals": merged, "ranks": {"B": (1, 1, 1)}, "population": 100}
        self.assertLess(priority(sel, "A"), priority(sel, "B"))

    def test_tc04_ep_risk_off_and_tc36_stop_cutoff_sma20_roundtrip(self) -> None:
        # TC-36: size allows 1.0 < stop_dist <= 1.5 ADR for EP, blocks for BO.
        days = _ep_days(F(100))
        ep_raw = ep_confirmation(self.s1, days, days[-20:], _ep_bars(F(115)), F(6, 100), "RISK_OFF", normal_open_verified=True)
        bo_like = Intent(
            decision=ep_raw.decision, slot=ep_raw.slot, ref=F(100), stop=F(92),
            adr=F(6, 100), pivot=F(99), pace=F(2), lengths=(10,),
        )
        ep_wide = Intent(
            decision=ep_raw.decision, slot=ep_raw.slot, ref=F(100), stop=F(92),
            adr=F(6, 100), pivot=F(99), pace=F(2), lengths=(),
            setup="EP", risk_pct=F(1, 400), stop_dist_max_adr=F(3, 2), exit_sma_len=20,
            gap_pct=F(15, 100), open_vol_ratio=F(4, 5), tags=("EP",),
        )
        costs = Costs(bps=0)
        self.assertEqual(size(bo_like, F(100), costs, F(25000), F(25000)), 0)
        ep_qty = size(ep_wide, F(100), costs, F(25000), F(25000))
        self.assertEqual(ep_qty, 7)  # floor(62.5 / 8) = 7 shares under 0.25% ($62.50) risk

        # TC-04: RISK_OFF blocks BO, allows EP (0.25%), rejects EP with >0.25% risk.
        port = Portfolio(run_id="ep-risk-off", costs=costs)
        port.start_session(self.s1)
        src_ep, src_bo = _src("EP1", "EP1"), _src("BO1", "BO1")
        bad_ep = Intent(
            decision=ep_raw.decision, slot=ep_raw.slot, ref=F(100), stop=F(95),
            adr=F(6, 100), pivot=F(99), pace=F(2), lengths=(),
            setup="EP", risk_pct=F(3, 400), stop_dist_max_adr=F(3, 2), exit_sma_len=20,
        )
        with self.assertRaisesRegex(Unverified, "RISK_OFF_BUDGET_VIOLATION"):
            port.reserve_slot(
                {"regime": "RISK_OFF", "signals": {"EP1": bad_ep}, "sources": {"EP1": src_ep}},
                ep_raw.decision,
            )
        with self.assertRaisesRegex(Unverified, "UNKNOWN_REGIME"):
            port.reserve_slot(
                {"regime": "UNKNOWN", "signals": {"EP1": ep_wide}, "sources": {"EP1": src_ep}},
                ep_raw.decision,
            )

        res = port.reserve_slot(
            {
                "regime": "RISK_OFF",
                "signals": {"EP1": ep_wide, "BO1": bo_like},
                "sources": {"EP1": src_ep, "BO1": src_bo},
                "ranks": {"BO1": (1, 1, 1)},
                "population": 10,
            },
            ep_raw.decision,
        )
        self.assertEqual([r["security"] for r in res], ["EP1"])
        out = port.execute_slot(self.s1, ep_raw.slot, {"EP1": Print(src_ep, ep_raw.slot, F(100))})
        self.assertEqual(out[0]["status"], "FILLED")
        self.assertEqual(port.positions["EP1"].exit_sma_len, 20)

        # Checkpoint round-trip preserves EP metadata.
        restored = Portfolio.from_dict(port.to_dict())
        self.assertEqual(restored.positions["EP1"].setup, "EP")
        self.assertEqual(restored.positions["EP1"].exit_sma_len, 20)

        # Missing sma20 triggers UNKNOWN_MARK even if sma10 is present.
        t1000 = self.s1.start.replace(hour=10, minute=0)
        port.settle_bar(
            self.s1, ep_raw.slot,
            {"EP1": (Revision(src_ep, ep_raw.slot, t1000 + LAG, Bar(F(100), F(102), F(99), F(101), 10_000)),)},
            t1000 + LAG,
        )
        row_missing = port.mark_close(self.s1, {"EP1": F(101)}, {"EP1": F(95)}, sma20_by_sec={})
        self.assertEqual(row_missing["status"], "UNKNOWN_MARK")

        # Reconcile with close < sma20 schedules EXIT_SMA20 -> closes with SMA20 on Day 2 open.
        rec = port.reconcile_unknown_mark(self.s1, {"EP1": F(101)}, {}, sma20_by_sec={"EP1": F(105)})
        self.assertEqual(rec["status"], "RECONCILED_MARKED")
        self.assertEqual(port.positions["EP1"].pending_action, "EXIT_SMA20")
        s2 = Session(datetime(2026, 12, 29, 9, 30, tzinfo=ET))
        port.start_session(s2)
        port.execute_slot(s2, s2.start, {"EP1": Print(src_ep, s2.start, F(102))})
        self.assertEqual(port.closed_positions[0]["close_reason"], "SMA20")
        self.assertEqual(port.closed_positions[0]["setup"], "EP")

        # Cutoff: 11:05 ET is rejected for EP (even on regular session); 11:00 ET is allowed.
        late_bars = _ep_bars(F(112)) + [
            VWAPBar(F(114), F(114), F(113), F(113), 100_000, F(113)) for _ in range(13)
        ] + [VWAPBar(F(113), F(116), F(113), F(115), 200_000, F(114))]
        # 18 bars ending at 11:00 -> slot 11:05 -> rejected.
        self.assertIsNone(ep_confirmation(self.s1, days, days[-20:], late_bars, F(6, 100), "RISK_ON", normal_open_verified=True))
        # 17 bars ending at 10:55 -> slot 11:00 -> allowed.
        ok_1100 = _ep_bars(F(112))[:3] + [
            VWAPBar(F(113), F(113), F(111), F(112), 100_000, F(112)) for _ in range(13)
        ] + [VWAPBar(F(113), F(116), F(113), F(115), 200_000, F(114))]
        res_1100 = ep_confirmation(self.s1, days, days[-20:], ok_1100, F(6, 100), "RISK_ON", normal_open_verified=True)
        self.assertIsNotNone(res_1100)
        self.assertEqual(res_1100.slot, self.s1.start.replace(hour=11, minute=0))

    def test_tc37_parabolic_prescreen_vwap_and_triggers(self) -> None:
        days = _short_days()
        self.assertIsNotNone(parabolic_prescreen(days, F(6, 100)))
        # Break 3-day streak -> rejected.
        flat_days = list(days)
        flat_days[-2] = Bar(F(57), F(58), F(55), F(56), 2_000_000)
        flat_days[-3] = Bar(F(55), F(57), F(54), F(56), 2_000_000)
        self.assertIsNone(parabolic_prescreen(tuple(flat_days), F(6, 100)))

        # Missing native vw returns None (never fabricates (H+L+C)/3).
        no_vw = [VWAPBar(F(62), F(64), F(61), F(62), 100, None)]
        self.assertIsNone(cumulative_vwap(no_vw))

        # Both ORL_BREAK and VWAP_REJECT -> trigger="ORL_BREAK" with both tags.
        both_bars = [
            VWAPBar(F(62), F(64), F(61), F(62), 100, F(63)),
            VWAPBar(F(62), F(64), F(59), F(60), 100, F(61)),
        ]
        intent = parabolic_short_confirmation(self.s1, days, both_bars, F(8, 100), "RISK_ON", "SH1")
        self.assertIsNotNone(intent)
        self.assertEqual(intent.trigger, "ORL_BREAK")
        self.assertEqual(intent.tags, ("ORL_BREAK", "VWAP_REJECT"))
        self.assertIsNone(parabolic_short_confirmation(self.s1, days, both_bars, F(8, 100), "UNKNOWN", "SH1"))

    def test_tc19_tc20_tc21_tc58_short_intrabar_and_subbars(self) -> None:
        days = _short_days()
        # Verify stop = min(hod, vwap_signal) when vwap_signal > entry.
        vwap_bars = [
            VWAPBar(F(62), F(63), F(61), F(62), 100, F(62)),
            VWAPBar(F(62), F(63), F(59), F(60), 100, F(60)),
        ]
        vwap_intent = parabolic_short_confirmation(self.s1, days, vwap_bars, F(10, 100), "RISK_ON", "SH1")
        assert vwap_intent is not None
        bk_vw = ShortObservationBook(run_id="sh-vw", costs=Costs(bps=0))
        self.assertTrue(bk_vw.enter(vwap_intent, vwap_intent.slot, F(60), locate_available=True))
        self.assertEqual(bk_vw.positions["SH1"].stop, F(61))  # min(hod=63, vwap=61)
        self.assertEqual(bk_vw.positions["SH1"].target_2r, F(58))

        # Now use vwap_signal == 60 <= entry so stop = hod = 63 and target_2r = 54.
        bars = [
            VWAPBar(F(62), F(63), F(61), F(62), 100, F(60)),
            VWAPBar(F(62), F(63), F(59), F(60), 100, F(60)),
        ]
        intent = parabolic_short_confirmation(self.s1, days, bars, F(10, 100), "RISK_ON", "SH1")
        assert intent is not None

        def _open_book() -> ShortObservationBook:
            bk = ShortObservationBook(run_id="sh-test", costs=Costs(bps=0))
            self.assertEqual(bk.ledger, SHORT_LEDGER)
            self.assertTrue(bk.enter(intent, intent.slot, F(60), locate_available=True))
            return bk

        # TC-19: Stop + 2R touched same bar without sub_bars -> conservative stop + ambiguity_log.
        bk19 = _open_book()
        pos19 = bk19.positions["SH1"]
        self.assertEqual(pos19.basis, F(60))
        self.assertEqual(pos19.stop, F(63))
        self.assertEqual(pos19.target_2r, F(54))
        bk19.settle_bar(
            self.s1, intent.slot,
            {"SH1": VWAPBar(F(60), F(64), F(53), F(58), 100, F(58))},
            intent.slot + STEP + LAG,
        )
        self.assertEqual(bk19.closed_positions[0]["close_reason"], "STOP_AMBIGUOUS_CONSERVATIVE")
        self.assertEqual(len(bk19.ambiguity_log), 1)
        self.assertFalse(bk19.enter(intent, intent.slot, F(60), locate_available=True))
        bad = _open_book()
        bad.settle_bar(self.s1, intent.slot, {"SH1": Bar(60, 64, 53, 60, 100)}, intent.slot + STEP + LAG,
                       sub_bars_by_sec={"SH1": [Bar(60, 61, 59, 60, 1)]})
        self.assertEqual(bad.closed_positions[0]["close_reason"], "STOP_AMBIGUOUS_CONSERVATIVE")
        late = _open_book()
        late.positions["SH1"].hold_day_count = 5
        slot = self.s1.close - STEP
        late.settle_bar(self.s1, slot, {"SH1": Bar(60, 61, 59, 60, 1)}, slot + STEP + LAG)
        self.assertEqual(late.closed_positions[0]["close_reason"], "FORCED_COVER_DAY5")

        # TC-20: Open gap past Day-1 2R scales half at bar.o, tightens stop to basis, checks bar.h.
        bk20 = _open_book()
        init_qty = bk20.positions["SH1"].qty
        bk20.settle_bar(
            self.s1, intent.slot,
            {"SH1": VWAPBar(F(53), F(56), F(52), F(55), 100, F(54))},
            intent.slot + STEP + LAG,
        )
        self.assertIn("SH1", bk20.positions)
        self.assertEqual(bk20.positions["SH1"].qty, init_qty - init_qty // 2)
        self.assertEqual(bk20.positions["SH1"].stop, F(60))
        self.assertEqual(bk20.events[-1]["reason"], "TARGET_2R_GAP")

        # TC-21: Intrabar 2R touch + reversal back to basis -> scale + conservative breakeven.
        bk21 = _open_book()
        bk21.settle_bar(
            self.s1, intent.slot,
            {"SH1": VWAPBar(F(60), F(61), F(53), F(59), 100, F(58))},
            intent.slot + STEP + LAG,
        )
        self.assertEqual(bk21.closed_positions[0]["close_reason"], "BREAKEVEN_AMBIGUOUS_AFTER_2R")
        self.assertEqual(len(bk21.ambiguity_log), 1)

        # TC-58: sub_bars resolves order deterministically (2R first, then stop/breakeven).
        bk58 = _open_book()
        bk58.settle_bar(
            self.s1, intent.slot,
            {"SH1": VWAPBar(F(60), F(64), F(53), F(63), 100, F(58))},
            intent.slot + STEP + LAG,
            sources={"SH1": _src("SH1", "SH1")},
            sub_bars_by_sec={"SH1": [
                Revision(replace(_src("SH1", "SH1"), frame="1Min"),
                         intent.slot + timedelta(minutes=i), intent.slot + STEP + LAG,
                         Bar(F(o), F(h), F(l), F(c), 20))
                for i, (o, h, l, c) in enumerate([
                    (60, 60, 53, 55), (55, 56, 55, 56), (56, 57, 56, 56),
                    (56, 58, 56, 57), (57, 64, 57, 63),
                ])
            ]},
        )
        reasons = [e["reason"] for e in bk58.events]
        self.assertIn("TARGET_2R", reasons)
        self.assertEqual(bk58.closed_positions[0]["close_reason"], "BREAKEVEN_AMBIGUOUS_AFTER_2R")

    def test_tc39_borrow_fee_day5_forced_cover_and_tail_stress(self) -> None:
        days = _short_days()
        bars = [
            VWAPBar(F(62), F(63), F(61), F(62), 100, F(62)),
            VWAPBar(F(62), F(63), F(59), F(60), 100, F(60)),
        ]
        friday = session_for(date(2027, 1, 8))
        intent = parabolic_short_confirmation(friday, days, bars, F(10, 100), "RISK_ON", "SH1")
        assert intent is not None

        bk = ShortObservationBook(run_id="sh-borrow", costs=Costs(bps=0))
        self.assertFalse(bk.enter(intent, intent.slot, F(60), locate_available=False))
        self.assertEqual(bk.order_log[-1]["status"], "NO_LOCATE")

        self.assertTrue(bk.enter(intent, intent.slot, F(60), locate_available=True))
        pos = bk.positions["SH1"]
        # Force exact $2,500 notional check via manual mark price = 2500 / qty.
        mark_2500 = F(2500, pos.qty)
        # Fri -> Mon = 3 calendar days at 15% annual -> $1.04 * 3 = $3.12 exact.
        fri = date(2027, 1, 8)
        mon = date(2027, 1, 11)
        fee = bk.accrue_overnight_borrow(fri, mon, {"SH1": mark_2500}, F(15, 100), sma10_by_sec={"SH1": F(45)})
        self.assertEqual(fee, F(312, 100))
        self.assertEqual(bk.accrue_overnight_borrow(fri, mon, {"SH1": mark_2500}, F(15, 100), sma10_by_sec={"SH1": F(45)}), 0)
        self.assertEqual(pos.hold_day_count, 2)
        self.assertIsNone(pos.target_2r)

        # Advance to Day 5, miss 15:45 bar -> overdue_unresolved -> cover at resumed open.
        pos.hold_day_count = 5
        monday = session_for(mon)
        t1545 = monday.close - 3 * STEP
        t1550 = t1545 + STEP
        bk.settle_bar(monday, t1545, {"SH1": None}, t1545 + STEP + LAG, confirmed_halts={"SH1"})
        self.assertTrue(pos.overdue_unresolved)
        self.assertEqual(pos.prev_sma10, F(45))
        with self.assertRaisesRegex(Unverified, "UNVERIFIED_RESUMPTION"):
            bk.settle_bar(monday, t1550, {"SH1": Bar(120, 121, 119, 120, 100)}, t1550 + STEP + LAG)
        bk.settle_bar(
            monday, t1550,
            {"SH1": VWAPBar(F(120), F(121), F(119), F(120), 100, F(120))},  # +100% uncapped squeeze!
            t1550 + STEP + LAG, confirmed_resumptions={"SH1"},
        )
        self.assertEqual(bk.closed_positions[0]["close_reason"], "FORCED_COVER_DAY5_RESUMED")
        self.assertLess(bk.closed_positions[0]["realized_net"], F(0))

        # Half-day forced cover at 12:45 ET.
        bk_half = ShortObservationBook(run_id="sh-half", costs=Costs(bps=0))
        half_intent = parabolic_short_confirmation(self.s_half, days, bars, F(10, 100), "RISK_ON", "SH1")
        assert half_intent is not None
        self.assertTrue(bk_half.enter(half_intent, half_intent.slot, F(60), locate_available=True))
        bk_half.positions["SH1"].hold_day_count = 5
        t1245 = self.s_half.start.replace(hour=12, minute=45)
        bk_half.settle_bar(
            self.s_half, t1245,
            {"SH1": VWAPBar(F(60), F(61), F(59), F(60), 100, F(60))},
            t1245 + STEP + LAG,
        )
        self.assertEqual(bk_half.closed_positions[0]["close_reason"], "FORCED_COVER_DAY5")

        stress = short_tail_stress_report()
        self.assertTrue(stress["losses_uncapped"])
        self.assertTrue(stress["observation_only"])
        self.assertFalse(stress["promotable"])
        self.assertEqual(stress["scenarios"]["SINGLE_OVERNIGHT_GAPS"]["+100%"], "-2500.00")
        self.assertEqual(stress["scenarios"]["DUAL_POSITION_SQUEEZE"]["two_positions_+50%"], "-2500.00")


if __name__ == "__main__":
    unittest.main()
