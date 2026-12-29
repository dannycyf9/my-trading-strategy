"""Stage 3 offline verification for fees, trial registry, eval_gate, and continuous_demo."""
from dataclasses import replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from equity_swing import calendar as eq_cal
from equity_swing import continuous_demo
from equity_swing.data import ET, LAG, STEP, Session
from equity_swing.engine import Portfolio
from equity_swing.eval_gate import evaluate_equity_run
from equity_swing.execution import Costs
from equity_swing.fees import (
    SCENARIO_US_EQUITY_REG_2026,
    SYNTHETIC_ZERO_FEES,
    FeeRule,
    FeeSchedule,
)
from equity_swing.portfolio import Print
from equity_swing.snapshot import Source, Unverified
from equity_swing.strategy import Intent
from equity_swing.trials import TrialRegistry, canonical_trial_key


def _base_spec(version: str = "bo-1.0", setups=("BREAKOUT",), cost_bps: int = 5) -> dict:
    return {
        "family": "qullamaggie_stock",
        "strategy_version": version,
        "setups": list(setups),
        "params": {"risk_pct": F(3, 400), "adr_min": F(1, 25)},
        "universe_protocol": {"min_price": 5, "feed": "SYNTHETIC_SIP"},
        "execution_mode": "BAR_CLOSE_CONFIRM",
        "cost_model": {"bps": cost_bps},
    }


class FeeScheduleTests(unittest.TestCase):
    def test_scenario_reg_fee_exact_math_and_clamping(self):
        # Buy side incurs $0 regulatory fee in SCENARIO_US_EQUITY_REG_2026
        self.assertEqual(SCENARIO_US_EQUITY_REG_2026.calculate(date(2026, 12, 28), "BUY", 100, F(50)), F(0))
        # Small sell ($5,000, 100 sh): SEC=$0.14 (0.139 -> 0.14), TAF=$0.02 (0.0166 -> 0.02) => $0.16
        sell_fee = SCENARIO_US_EQUITY_REG_2026.calculate(date(2026, 12, 28), "SELL", 100, F(50))
        self.assertEqual(sell_fee, F("0.16"))
        # Huge share sell (100,000 sh): TAF capped at $8.30
        taf_rule = SCENARIO_US_EQUITY_REG_2026.rules[1]
        self.assertEqual(taf_rule.compute(100_000, F(1)), F("8.30"))
        # Zero-fee synthetic fixture
        self.assertEqual(SYNTHETIC_ZERO_FEES.calculate(date(2026, 12, 28), "SELL", 100, F(50)), F(0))

    def test_overlap_and_gap_rejected(self):
        r1 = FeeRule("SEC", date(2025, 1, 1), date(2025, 12, 31), "SELL", "notional", F(1, 10000))
        r2 = FeeRule("SEC", date(2025, 6, 1), date(2026, 1, 1), "BOTH", "notional", F(1, 10000))
        with self.assertRaisesRegex(ValueError, "overlapping fee rules"):
            FeeSchedule("bad", "SCENARIO_ASSUMPTION", (r1, r2), date(2025, 1, 1), date(2026, 1, 1))
        with self.assertRaisesRegex(ValueError, "FEE_SCHEDULE_GAP"):
            FeeSchedule("short", "SCENARIO_ASSUMPTION", (r1,), date(2025, 1, 1), date(2026, 1, 1))
        with self.assertRaisesRegex(ValueError, "FEE_SCHEDULE_GAP"):
            replace(SCENARIO_US_EQUITY_REG_2026, rules=SCENARIO_US_EQUITY_REG_2026.rules[:1])
        with self.assertRaisesRegex(Unverified, "FEE_SCHEDULE_GAP"):
            SCENARIO_US_EQUITY_REG_2026.calculate(date(2019, 12, 31), "SELL", 100, F(50))

    def test_portfolio_conservation_with_reg_fees(self):
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        pf = Portfolio("fee-reg", Costs(5), fee_schedule=SCENARIO_US_EQUITY_REG_2026)
        pf.start_session(d1)
        slot = d1.start + 3 * STEP
        dec = slot - STEP + LAG
        src = Source("S", "AAA", "AAA", "5Min")
        intent = Intent(dec, slot, F(50), F(49), F("0.10"), F(49), F(2), (10,))
        pf.reserve_slot({"regime": "RISK_ON", "population": 100, "ranks": {"AAA": (1, 1, 1)},
                         "signals": {"AAA": intent}, "sources": {"AAA": src}}, dec)
        pf.execute_slot(d1, slot, {"AAA": Print(src, slot, F(50))})
        pos = pf.positions["AAA"]
        pf._sell_position(pos, slot + STEP, slot + STEP, pos.qty, F(55), "MANUAL_EXIT", settle_immediately=True)
        pf.mark_close(d1, {}, {})
        row = pf.daily[-1]
        self.assertEqual(row["delta"], row["realized_gross"] + row["unrealized_change"] - row["paid_fees"])
        self.assertEqual(row["ret_compound"], row["delta"] / row["prev_close_equity"])
        self.assertEqual(row["unrealized_gross"], 0)
        self.assertGreater(pf.closed_positions[0]["total_exit_fees"], F(0))
        self.assertEqual(pf.cash - pf.initial_cash, pf.closed_positions[0]["realized_net"])


class TrialRegistryTests(unittest.TestCase):
    def test_canonical_key_rational_equivalence_and_tc44_counting(self):
        # Float 0.0075 and Fraction(3, 400) produce IDENTICAL canonical trial key!
        s1 = _base_spec()
        s2 = _base_spec()
        s2["params"] = {"adr_min": 0.04, "risk_pct": 0.0075}
        self.assertEqual(canonical_trial_key(s1), canonical_trial_key(s2))
        s2["params"] = {"adr_min": "0.04", "risk_pct": "6/800"}
        self.assertEqual(canonical_trial_key(s1), canonical_trial_key(s2))

        for fields in ({"undeclared_threshold": 4}, {"risk_pct": "0.1%"}, {"risk_pct": True}):
            with self.assertRaises(ValueError):
                canonical_trial_key({**s1, "params": fields})
        with self.assertRaisesRegex(ValueError, "invalid trial spec keys"):
            canonical_trial_key({**s1, "extra": 1})

        # TC-44: 4 distinct (1 failed), rerun identical, add abandoned -> 4, 4, 5; manual floor 7 -> DSR uses 7
        def _json_spec(ver: str) -> dict:
            sp = _base_spec(ver)
            sp["params"] = {"risk_pct": "3/400", "adr_min": "1/25"}
            return sp

        specs = [
            ("v1", "EVALUATED", _json_spec("v1")),
            ("v2", "EVALUATED", _json_spec("v2")),
            ("v3", "EVALUATED", _json_spec("v3")),
            ("v4-fail", "FAILED", _json_spec("v4")),
            ("v1-rerun", "EVALUATED", _json_spec("v1")),
            ("v5-abandoned", "ABANDONED", _json_spec("v5")),
            ("v6-hyp", "HYPOTHESIS", _json_spec("v6")),
        ]
        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "trials.json"
            doc = {
                "schema": 1,
                "families": {
                    "qullamaggie_stock": {
                        "complete": False,
                        "entries": [
                            {"variant_id": vid, "status": st, "frozen_at_utc": None, "spec": sp}
                            for vid, st, sp in specs
                        ],
                    }
                },
            }
            p.write_text(json.dumps(doc))
            reg = TrialRegistry.load(p)
            summary = reg.family_summary("qullamaggie_stock")
            self.assertEqual(summary["distinct_count"], 5)  # v1,v2,v3,v4,v5 (v1 rerun deduped, v6 hypothesis excluded)
            self.assertEqual(summary["hypothesis_count"], 1)
            self.assertFalse(summary["complete"])
            self.assertEqual(reg.family_summary("qullamaggie_stock", manual_floor=7)["effective_trials"], 7)

        # Default shipped equity_swing/trials.json loads cleanly with complete=False
        shipped = TrialRegistry.load().family_summary("qullamaggie_stock")
        self.assertFalse(shipped["complete"])
        self.assertEqual(shipped["distinct_count"], 0)


class EvalGateTests(unittest.TestCase):
    def test_no_option_10_dollar_slippage_and_hard_ban_promote_ready(self):
        # Build 100-share $50 buy, split-exit $55/$45 (net ~$0 before option clamp)
        d1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        src = Source("S", "AAA", "AAA", "5Min")

        def _make_pf(bps: int) -> Portfolio:
            pf = Portfolio(f"eg-{bps}", Costs(bps))
            pf.start_session(d1)
            slot = d1.start + 3 * STEP
            dec = slot - STEP + LAG
            intent = Intent(dec, slot, F(50), F(49), F("0.10"), F(49), F(2), (10,))
            pf.reserve_slot({"regime": "RISK_ON", "population": 100, "ranks": {"AAA": (1, 1, 1)},
                             "signals": {"AAA": intent}, "sources": {"AAA": src}}, dec)
            pf.execute_slot(d1, slot, {"AAA": Print(src, slot, F(50))})
            pos = pf.positions["AAA"]
            # Exact symmetric two-leg exit around entry ($55 / $45 -> gross $0 before slippage)
            half1 = pos.qty // 2
            half2 = pos.qty - half1
            pf._sell_position(pos, slot + STEP, slot + STEP, half1, F(55), "LEG1", settle_immediately=True)
            pf._sell_position(pos, slot + STEP, slot + STEP, half2, F(45), "LEG2", settle_immediately=True)
            pf.mark_close(d1, {}, {})
            return pf

        pf_std = _make_pf(5)
        pf_str = _make_pf(15)
        res = evaluate_equity_run(pf_std, pf_str, trials_complete=True, protocol_approved=False)
        # Verify exact 5/15 bps round-trip slippage (around -$5 / -$15, NEVER -$1,000!)
        self.assertGreater(F(res["standard"]["realized_net_pnl_usd"]), F(-10))
        self.assertLess(F(res["standard"]["realized_net_pnl_usd"]), F(0))
        self.assertGreater(F(res["stress"]["realized_net_pnl_usd"]), F(-20))
        self.assertLess(F(res["stress"]["realized_net_pnl_usd"]), F(res["standard"]["realized_net_pnl_usd"]))
        self.assertNotEqual(res["verdict"], "PROMOTE_READY")
        self.assertFalse(res["gates"]["G6_TRUE_OOS_CROSS_FOLD_PROTOCOL"])

    def test_2022_drawdown_stop_line_triggers(self):
        pf_std = Portfolio("dd-2022-s", Costs(5))
        pf_str = Portfolio("dd-2022-t", Costs(15))
        pf_std.daily = [
            {"day": date(2021, 12, 31), "status": "FLAT_VERIFIED", "prev_close_equity": F(25000),
             "cash": F(25000), "unsettled": F(0), "mv": F(0), "equity": F(25000), "delta": F(0), "ret_fixed_base": F(0)},
            {"day": date(2022, 6, 1), "status": "FLAT_VERIFIED", "prev_close_equity": F(25000),
             "cash": F(19900), "unsettled": F(0), "mv": F(0), "equity": F(19900), "delta": F(-5100), "ret_fixed_base": F(-5100, 25000)},
        ]
        pf_str.daily = list(pf_std.daily)
        res = evaluate_equity_run(pf_std, pf_str)
        self.assertTrue(res["standard"]["stop_2022"]["applicable"])
        self.assertTrue(res["standard"]["stop_2022"]["triggered"])
        self.assertEqual(res["verdict"], "STOP_2022_DRAWDOWN")
        forged = evaluate_equity_run(pf_std, pf_std, protocol_approved=True, trials_complete=True,
                                     evidence_level="L4_APPROVED_FORWARD")
        self.assertEqual(forged["verdict"], "STOP_2022_DRAWDOWN")
        for gate, value in forged["gates"].items():
            if gate.startswith(("G1_", "G6_", "G7_", "G8_", "G9_")):
                self.assertFalse(value)


class ContinuousDemoTests(unittest.TestCase):
    def test_end_to_end_demo_conservation_and_restart_equivalence(self):
        out = continuous_demo.demo()
        self.assertEqual(out["mode"], "SYNTHETIC_ONLY")
        self.assertTrue(out["restart_equivalent"])
        self.assertNotEqual(out["evaluation"]["verdict"], "PROMOTE_READY")
        self.assertTrue(out["evaluation"]["standard"]["conservation"]["three_view_ok"])
        self.assertTrue(out["evaluation"]["stress"]["conservation"]["three_view_ok"])
        self.assertGreater(F(out["evaluation"]["standard"]["total_fees_usd"]), F(0))
        self.assertGreater(F(out["evaluation"]["stress"]["total_fees_usd"]), F(0))
        self.assertEqual(out["evaluation"]["standard"]["observed_trading_days"], 5)
        # Reconciled Day 3 should not remain UNKNOWN_MARK
        self.assertFalse(out["evaluation"]["standard"]["has_unknown_mark"])
