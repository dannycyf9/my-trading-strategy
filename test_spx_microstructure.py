"""Acceptance tests for spx_microstructure.py (0DTE Liq / Flex module)."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from spx_microstructure import (
    MicrostructureEngine,
    _bsm_forward,
    evaluate_microstructure_resonance,
)

ET = ZoneInfo("America/New_York")


def _make_chain(
    spot: float,
    t_utc: datetime,
    *,
    atm_iv: float = 0.15,
    call_skew: float = 0.0,
    put_skew: float = 0.015,
    spread_mult: float = 1.0,
    include_sizes: bool = True,
    bid_size: int = 20,
    ask_size: int = 20,
    put_spread_mult: float | None = None,
    call_spread_mult: float | None = None,
) -> list[dict]:
    et = t_utc.astimezone(ET)
    close_dt = et.replace(hour=16, minute=0, second=0, microsecond=0)
    tau = max(60.0, (close_dt - et).total_seconds())
    t_years = tau / (365.0 * 86400.0)
    center = int(round(spot / 5.0) * 5)
    out = []
    for off in range(-45, 50, 5):
        k = float(center + off)
        for right in ("C", "P"):
            dist = (k - spot) / spot
            if right == "C":
                iv = max(0.03, atm_iv + max(0.0, dist) * 1.2 + (call_skew if k > spot else 0.0))
                sm = call_spread_mult if call_spread_mult is not None else spread_mult
            else:
                iv = max(0.03, atm_iv + max(0.0, -dist) * 1.6 + (put_skew if k < spot else 0.0))
                sm = put_spread_mult if put_spread_mult is not None else spread_mult
            mid, _, _ = _bsm_forward(spot, k, t_years, iv, right)
            half = max(0.05, 0.15 * sm)
            row = {
                "right": right,
                "strike": k,
                "bid": max(0.05, round(mid - half, 4)),
                "ask": round(mid + half, 4),
            }
            if include_sizes:
                row["bid_size"] = bid_size
                row["ask_size"] = ask_size
            out.append(row)
    return out


class TestMicrostructure(unittest.TestCase):
    def test_1_parity_forward_desync_rejected(self) -> None:
        eng = MicrostructureEngine(is_index=True)
        t = datetime(2026, 12, 2, 9, 31, tzinfo=ET).astimezone(timezone.utc)
        # Build quotes implied around spot=7450 while passing stale spot=7400 (>25pt gap)
        chain = _make_chain(7450.0, t)
        res = eng.update(7400.0, chain, t)
        self.assertFalse(res["available"])
        self.assertEqual(res["status"], "盘口与Spot未同步")

    def test_2_no_size_backed_put_surge_only_emits_vacuum_watch(self) -> None:
        eng = MicrostructureEngine(is_index=True)
        start = datetime(2026, 12, 2, 11, 0, tzinfo=ET).astimezone(timezone.utc)
        # Warm 5m baseline with balanced spreads and NO sizes
        for i in range(60):
            t = start + timedelta(seconds=5 * i)
            chain = _make_chain(7400.0, t, include_sizes=False, spread_mult=1.0)
            eng.update(7400.0, chain, t)
        # Spike ONLY Put spreads sharply without sizes
        t_spike = start + timedelta(seconds=305)
        chain_spike = _make_chain(
            7400.0, t_spike, include_sizes=False, call_spread_mult=1.0, put_spread_mult=4.5,
        )
        res = eng.update(7400.0, chain_spike, t_spike)
        self.assertFalse(res["size_backed"])
        emitted_ids = {s["id"] for s in res["emitted_signals"]}
        self.assertNotIn("put_liq_repel", emitted_ids)
        self.assertIn("put_liq_vacuum_watch", emitted_ids)

    def test_3_bilateral_shock_suppresses_unilateral_signals(self) -> None:
        eng = MicrostructureEngine(is_index=True)
        start = datetime(2026, 12, 2, 11, 0, tzinfo=ET).astimezone(timezone.utc)
        for i in range(40):
            t = start + timedelta(seconds=5 * i)
            eng.update(7400.0, _make_chain(7400.0, t, include_sizes=True), t)
        # Both Call & Put spread widen nearly identically >= 2x -> bilateral shock
        t_shk = start + timedelta(seconds=205)
        chain_shk = _make_chain(7400.0, t_shk, include_sizes=True, call_spread_mult=3.0, put_spread_mult=3.0)
        res = eng.update(7400.0, chain_shk, t_shk)
        self.assertTrue(res["is_bilateral_shock"])
        emitted_ids = {s["id"] for s in res["emitted_signals"]}
        self.assertNotIn("call_liq_repel", emitted_ids)
        self.assertNotIn("put_liq_repel", emitted_ids)

    def test_4_verified_turning_signals_cooldown_and_hysteresis(self) -> None:
        # 4a) late_rich_calls_top + hysteresis + cooldown
        eng = MicrostructureEngine(is_index=True)
        t0 = datetime(2026, 12, 2, 14, 40, tzinfo=ET).astimezone(timezone.utc)
        # Build >60m? No, 15:35 is tail <=35m: feed 50 mins from 14:40 to 15:30 with balanced skew (30s buckets > 8)
        for i in range(600):
            t = t0 + timedelta(seconds=5 * i)
            sp = 7400.0 if i < 420 else 7400.0 + (i - 420) * 0.05  # +9pt in last 15m
            c_sk = 0.0 if i < 590 else 0.08
            eng.update(sp, _make_chain(sp, t, call_skew=c_sk, put_skew=0.01), t)
        emitted_a = [s["id"] for s in eng.signals]
        self.assertIn("late_rich_calls_top", emitted_a)

        # Immediately feeding another rich call frame without hysteresis reset should NOT re-fire
        t_next = t0 + timedelta(seconds=5 * 600)
        res_dup = eng.update(7409.5, _make_chain(7409.5, t_next, call_skew=0.08, put_skew=0.01), t_next)
        self.assertNotIn("late_rich_calls_top", [s["id"] for s in res_dup["emitted_signals"]])

        # 4b) late_put_flex_overtake_bear
        eng2 = MicrostructureEngine(is_index=True)
        base_t = datetime(2026, 12, 2, 15, 0, tzinfo=ET).astimezone(timezone.utc)
        for i in range(400):
            t = base_t + timedelta(seconds=5 * i)
            m = i / 12.0
            if m < 15.0:
                sp = 7400.0 + m * 0.4  # 7400 -> 7406
                c_sk, p_sk = 0.04, 0.01
            elif m < 30.0:
                sp = 7406.0 + (m - 15.0) * 0.5  # 7406 -> 7413.5 (ret15 >= +7pt, pos30 ~ 1.0)
                c_sk, p_sk = 0.045, 0.005
            else:
                sp = 7413.2
                c_sk, p_sk = 0.0, 0.09  # sudden Put flex overtake + Call pullback
            eng2.update(sp, _make_chain(sp, t, call_skew=c_sk, put_skew=p_sk), t)
        self.assertIn("late_put_flex_overtake_bear", {s["id"] for s in eng2.signals})

        # 4c) rich_puts_floor_accum_bull
        eng3 = MicrostructureEngine(is_index=True)
        t_open_later = datetime(2026, 12, 2, 11, 0, tzinfo=ET).astimezone(timezone.utc)
        for i in range(420):
            t = t_open_later + timedelta(seconds=5 * i)
            m = i / 12.0
            if m < 2.0:
                sp, iv = 7412.0, 0.17
            elif m < 30.0:
                # 28m oscillating in bottom 6pt floor [7400..7404], rich puts & weak calls
                sp = 7400.0 + (3.0 if (i % 6 < 3) else 0.0)
                iv = 0.17
            else:
                # bounce 3-14pt and IV crush >=5%
                sp = 7400.0 + min(7.0, (m - 30.0) * 2.0)
                iv = 0.145
            eng3.update(sp, _make_chain(sp, t, atm_iv=iv, call_skew=-0.01, put_skew=0.06), t)
        self.assertIn("rich_puts_floor_accum_bull", {s["id"] for s in eng3.signals})

        # 4d) vol_crush_turn_confirm & 4e) late_put_exhaustion_bull (in <=35m tail window after 15:25 ET)
        eng4 = MicrostructureEngine(is_index=True)
        t_start = datetime(2026, 12, 2, 14, 48, tzinfo=ET).astimezone(timezone.utc)
        # Feed 40m of varied spot-vol moves (80 buckets of 30s -> >=20 OLS buckets), then drop & turn at ~15:35 ET
        for i in range(600):
            t = t_start + timedelta(seconds=5 * i)
            m = i / 12.0
            if m < 40.0:
                sp = 7415.0 + 4.0 * ((i % 24) / 24.0 - 0.5)
                iv = 0.15 - 0.002 * (sp - 7415.0)
                c_sk, p_sk = 0.01, 0.02
            elif m < 45.0:
                # 急跌 <= -4pt + IV spike + Put rich (so z60 <= -1.5 & exc <= -0.025)
                sp = 7415.0 - (m - 40.0) * 2.5  # drops ~12.5pt to 7402.5
                iv = 0.15 + (m - 40.0) * 0.008  # surges +25%
                c_sk, p_sk = 0.0, 0.08
            else:
                # 急跌后 IV 急降 + RR25 修复 + 1m 反弹 >= 0.5pt -> vol_crush_turn_confirm & late_put_exhaustion_bull
                sp = 7402.5 + min(4.5, (m - 45.0) * 1.5)
                iv = max(0.135, 0.19 - (m - 45.0) * 0.025)
                c_sk, p_sk = 0.04, 0.01
            eng4.update(sp, _make_chain(sp, t, atm_iv=iv, call_skew=c_sk, put_skew=p_sk), t)
        ids4 = {s["id"] for s in eng4.signals}
        self.assertIn("vol_crush_turn_confirm", ids4)
        self.assertIn("late_put_exhaustion_bull", ids4)

        # Verify spot_up_vol_up_resid explicitly around 11:30 ET (secs_to_close > 25m)
        eng5 = MicrostructureEngine(is_index=True)
        t_mid = datetime(2026, 12, 2, 10, 30, tzinfo=ET).astimezone(timezone.utc)
        for i in range(600):
            t = t_mid + timedelta(seconds=5 * i)
            m = i / 12.0
            if m < 35.0:
                sp = 7400.0 + 3.0 * ((i % 20) / 20.0 - 0.5)
                iv = 0.15 - 0.002 * (sp - 7400.0)
                c_sk, p_sk = 0.02, 0.015
            elif m < 41.0:
                sp = 7400.0 + (m - 35.0) * 2.5  # up +15pt -> pos30 ~ 1.0, rng30 >= 8
                iv = 0.15 + (m - 35.0) * 0.012
                c_sk, p_sk = 0.04, 0.0
            else:
                sp = 7415.0 - (m - 41.0) * 0.6  # gentle 1m stall <= -0.3pt while IV spikes & bs_cp_z60 stays >= 0
                iv = 0.25
                c_sk, p_sk = 0.035, 0.015
            eng5.update(sp, _make_chain(sp, t, atm_iv=iv, call_skew=c_sk, put_skew=p_sk), t)
        self.assertIn("spot_up_vol_up_resid", {s["id"] for s in eng5.signals})

    def test_5_silence_before_close_and_gap_guard_and_resonance(self) -> None:
        eng = MicrostructureEngine(is_index=True)
        t0 = datetime(2026, 12, 2, 15, 59, 0, tzinfo=ET).astimezone(timezone.utc)
        for i in range(5):
            t = t0 + timedelta(seconds=5 * i)
            eng.update(7400.0, _make_chain(7400.0, t, include_sizes=True), t)
        # At 15:59:25 (<45s to 16:00 close), even extreme surge must stay silent
        t_late = datetime(2026, 12, 2, 15, 59, 25, tzinfo=ET).astimezone(timezone.utc)
        res = eng.update(7400.0, _make_chain(7400.0, t_late, put_spread_mult=5.0, include_sizes=True), t_late)
        self.assertEqual(res["emitted_signals"], [])

        # Data gap > 90s guard
        eng_gap = MicrostructureEngine(is_index=True)
        tg = datetime(2026, 12, 2, 11, 0, 0, tzinfo=ET).astimezone(timezone.utc)
        eng_gap.update(7400.0, _make_chain(7400.0, tg), tg)
        tg2 = tg + timedelta(seconds=120)
        res_gap = eng_gap.update(7400.0, _make_chain(7400.0, tg2, call_spread_mult=5.0), tg2)
        self.assertEqual(res_gap["emitted_signals"], [])

        # Resonance query check
        fake_micro = {
            "latest": {"bs_cp_z60": 1.6},
            "signals": [{"id": "vol_crush_turn_confirm", "verified": True, "direction": "BULL", "ts_utc": tg2.isoformat()}],
        }
        r_bull = evaluate_microstructure_resonance(fake_micro, tg2 + timedelta(seconds=60), "C")
        self.assertEqual(r_bull["alignment"], "aligned")
        self.assertTrue(r_bull["flex_crowded"])
        self.assertTrue(r_bull["iv_crush_tailwind"])
        r_bear = evaluate_microstructure_resonance(fake_micro, tg2 + timedelta(seconds=60), "P")
        self.assertEqual(r_bear["alignment"], "opposed")

    def test_6_variance_clock_and_skew_leading_signals(self) -> None:
        from spx_microstructure import effective_variance_tau_years

        t_open_y, frac_open = effective_variance_tau_years(23400.0, 0.0, 23400.0)
        t_mid_y, frac_mid = effective_variance_tau_years(11700.0, 11700.0, 23400.0)
        t_close_y, frac_close = effective_variance_tau_years(120.0, 23280.0, 23400.0)
        self.assertAlmostEqual(frac_open, 1.0, places=4)
        self.assertGreater(frac_open, frac_mid)
        self.assertGreater(frac_mid, frac_close)
        self.assertGreaterEqual(t_close_y * 365.0 * 86400.0, 60.0)

        # Steep 25-delta put skew shock should emit skew_steepening_bear
        eng_bear = MicrostructureEngine(is_index=True)
        t_start = datetime(2026, 12, 2, 10, 0, tzinfo=ET).astimezone(timezone.utc)
        last_res = {}
        for i in range(60):
            t = t_start + timedelta(seconds=30 * i)
            p_sk = 0.015 if i < 55 else 0.085
            last_res = eng_bear.update(7400.0, _make_chain(7400.0, t, call_skew=0.0, put_skew=p_sk), t)
        self.assertTrue(last_res["variance_clock"])
        self.assertIn("skew_steepening_bear", {s["id"] for s in eng_bear.signals})

        # Call skew inversion shock should emit call_skew_inversion_bull
        eng_bull = MicrostructureEngine(is_index=True)
        for i in range(60):
            t = t_start + timedelta(seconds=30 * i)
            c_sk = 0.00 if i < 55 else 0.080
            p_sk = 0.015 if i < 55 else 0.00
            eng_bull.update(7400.0, _make_chain(7400.0, t, call_skew=c_sk, put_skew=p_sk), t)
        self.assertIn("call_skew_inversion_bull", {s["id"] for s in eng_bull.signals})

    def test_7_liq_bilateral_withdrawal_shock_and_ep4_pullback_fsm(self) -> None:
        eng = MicrostructureEngine(is_index=True)
        t0 = datetime(2026, 12, 3, 10, 30, tzinfo=ET).astimezone(timezone.utc)
        # Warm baseline depth (bid_size=ask_size=20 -> avg=20)
        for i in range(10):
            t = t0 + timedelta(seconds=10 * i)
            eng.update(7400.0, _make_chain(7400.0, t, include_sizes=True, bid_size=20, ask_size=20), t)

        # 1) Bilateral liquidity withdrawal >= 65% drop (20 -> 3 = -85%) triggers red card & resets Ep.4 FSM
        t_drop = t0 + timedelta(seconds=110)
        res_drop = eng.update(7400.0, _make_chain(7400.0, t_drop, include_sizes=True, bid_size=3, ask_size=3), t_drop)
        self.assertTrue(res_drop["liq_withdrawal_shock"])
        self.assertLessEqual(res_drop["call_liq_drop_pct"], -65.0)
        self.assertLessEqual(res_drop["put_liq_drop_pct"], -65.0)
        self.assertIn("liq_bilateral_withdrawal_shock", {s["id"] for s in res_drop["emitted_signals"]})
        self.assertEqual(res_drop["ep4_fsm"]["stage"], "IDLE")

        # 2) Ep.4 5-step pullback confirmation FSM on fresh engine
        eng_ep4 = MicrostructureEngine(is_index=True)
        t_ep = datetime(2026, 12, 3, 11, 0, tzinfo=ET).astimezone(timezone.utc)
        for i in range(12):
            t = t_ep + timedelta(seconds=30 * i)
            eng_ep4.update(7400.0, _make_chain(7400.0, t, include_sizes=True, spread_mult=1.0), t)
        # Ring touch: OTM Call spread surge >= 1.55x -> 1_RING_TOUCH
        t1 = t_ep + timedelta(seconds=370)
        res1 = eng_ep4.update(7400.0, _make_chain(7400.0, t1, include_sizes=True, call_spread_mult=2.2, put_spread_mult=1.0), t1)
        self.assertEqual(res1["ep4_fsm"]["stage"], "1_RING_TOUCH")
        # Active Call txn spike -> 2_TXN_SIDE (BULL) without chasing
        t2 = t1 + timedelta(seconds=5)
        chain2 = _make_chain(7403.0, t2, include_sizes=True)
        res2 = eng_ep4.update(7403.0, chain2, t2, trades=[{"right": "C", "strike": 7415.0, "side": "A", "iv": 0.45, "premium_usd": 50_000.0}])
        self.assertEqual(res2["ep4_fsm"]["stage"], "2_TXN_SIDE")
        self.assertEqual(res2["ep4_fsm"]["direction"], "BULL")
        # Wait frame with slight higher spot -> 3_WAIT_PULLBACK
        t3 = t2 + timedelta(seconds=5)
        res3 = eng_ep4.update(7404.0, _make_chain(7404.0, t3, include_sizes=True), t3)
        self.assertEqual(res3["ep4_fsm"]["stage"], "3_WAIT_PULLBACK")
        # Pullback from 7404.0 -> 7402.0 (>= 0.8pt pullback, above touch invalidation) -> 4_READY
        t4 = t3 + timedelta(seconds=5)
        res4 = eng_ep4.update(7402.0, _make_chain(7402.0, t4, include_sizes=True), t4)
        self.assertEqual(res4["ep4_fsm"]["stage"], "4_READY")
        self.assertIn("ep4_pullback_ready_bull", {s["id"] for s in res4["emitted_signals"]})


if __name__ == "__main__":
    unittest.main()
