"""Tests for strategy_eval_gate.py (Doc 07 + Doc 09 offline anti-overfitting gate)."""

from __future__ import annotations

import io
import json
import math
import random
import sqlite3
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import strategy_eval_gate as seg
from strategy_eval_gate import (
    DEFAULT_PROMOTION_TRIALS,
    aggregate_daily_pnl,
    cpcv_contiguous_oos,
    deflated_sharpe_ratio,
    evaluate_promotion_gate,
    evaluate_walkforward_folds,
    load_ledger_trades,
    trade_tail_and_cost_metrics,
)


class StrategyEvalGateTests(unittest.TestCase):
    def test_daily_aggregation_and_dsr_decay_with_trials(self) -> None:
        trades = [
            {"session_date_et": f"2026-0{(i // 20) + 1}-{(i % 20) + 1:02d}", "pnl_usd": 60.0 if i % 3 != 0 else -45.0, "fees_usd": 4.0, "quantity": 1}
            for i in range(60)
        ]
        # Multiple intraday trades on same day must still aggregate into trading days
        trades.append({"session_date_et": "2026-01-02", "pnl_usd": 20.0, "fees_usd": 4.0, "quantity": 1})
        daily = aggregate_daily_pnl(trades, capital_usd=5000.0)
        self.assertEqual(len(daily), 60)

        rets = [r for _, _, r in daily]
        d1 = deflated_sharpe_ratio(rets, n_trials=1)
        d4 = deflated_sharpe_ratio(rets, n_trials=4)
        d250 = deflated_sharpe_ratio(rets, n_trials=250)
        self.assertEqual(d1["dsr"], d1["psr"])
        self.assertGreater(d4["dsr"], d250["dsr"])

        # Negative lag-1 autocorrelation must never inflate t_eff above t_days
        alt_rets = [0.02 if i % 2 == 0 else -0.01 for i in range(12)]
        d_alt = deflated_sharpe_ratio(alt_rets, n_trials=1)
        self.assertLess(d_alt["rho1"], 0.0)
        self.assertLessEqual(d_alt["t_eff"], d_alt["t_days"])

    def test_cpcv_cvar_and_promotion_verdicts(self) -> None:
        good_trades = [
            {"session_date_et": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}", "pnl_usd": 75.0 if i % 4 != 0 else -35.0, "fees_usd": 4.0, "quantity": 1}
            for i in range(60)
        ]
        res_diag = evaluate_promotion_gate("spx_vertical", good_trades, capital_usd=5000.0, n_trials=4, min_days=60)
        self.assertEqual(res_diag["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
        self.assertEqual(res_diag["block_stability"]["mode"], "FIXED_CURVE_BLOCK_STABILITY")
        self.assertGreater(res_diag["cpcv_oos"]["positive_oos_ratio"], 0.8)
        self.assertFalse(res_diag["gates"]["G6_TRUE_OOS_EVIDENCE"])

        # True walk-forward OOS proof (with train/test split boundaries, version, and costs) upgrades verdict
        wf_folds = []
        for idx in range(3):
            sl = good_trades[idx * 20:(idx + 1) * 20]
            first_test = date.fromisoformat(sl[0]["session_date_et"])
            wf_folds.append({
                "fold": idx + 1,
                "train_start_date": (first_test - timedelta(days=30)).isoformat(),
                "train_end_date": (first_test - timedelta(days=1)).isoformat(),
                "test_start_date": sl[0]["session_date_et"],
                "test_end_date": sl[-1]["session_date_et"],
                "strategy_version": "spx_v2.3",
                "params_id": "frozen_default",
                "test_trades": sl,
            })
        res_good = evaluate_promotion_gate(
            "spx_vertical",
            good_trades,
            capital_usd=5000.0,
            n_trials=4,
            min_days=60,
            oos_fold_results=wf_folds,
        )
        self.assertEqual(res_good["verdict"], "PROMOTE_READY")
        self.assertTrue(res_good["gates"]["G6_TRUE_OOS_EVIDENCE"])
        self.assertEqual(res_good["true_oos"]["mode"], "TRUE_WALKFORWARD_OOS")

        # Insufficient sample (< min_days) reports INSUFFICIENT_SAMPLE
        res_short = evaluate_promotion_gate("spx_vertical", good_trades[:20], capital_usd=5000.0, n_trials=4, min_days=60)
        self.assertEqual(res_short["verdict"], "INSUFFICIENT_SAMPLE")

        # Stressed slippage flips thin edge into negative -> REJECT_OVERFIT_OR_NEGATIVE
        thin_trades = [
            {"session_date_et": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}", "pnl_usd": 6.0, "fees_usd": 2.0, "quantity": 1}
            for i in range(60)
        ]
        res_thin = evaluate_promotion_gate(
            "spx_vertical", thin_trades, capital_usd=5000.0, n_trials=4, min_days=60, extra_slippage_per_contract_usd=10.0
        )
        self.assertEqual(res_thin["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
        self.assertLess(res_thin["trade_tail_and_cost"]["stressed_net_pnl_usd"], 0.0)

        tail = trade_tail_and_cost_metrics([
            {"session_date_et": "2026-01-01", "pnl_usd": 100.0, "fees_usd": 2.0, "quantity": 1},
            {"session_date_et": "2026-01-02", "pnl_usd": -400.0, "fees_usd": 2.0, "quantity": 1},
        ])
        self.assertEqual(tail["cvar_95_usd"], -400.0)
        self.assertEqual(tail["profit_factor"], 0.25)

    def test_load_ledger_trades_handles_missing_and_populated_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing.sqlite3"
            self.assertEqual(load_ledger_trades("spx_vertical", missing), [])

            db_path = Path(tmp) / "shadow.sqlite3"
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE positions (id TEXT PRIMARY KEY, session_date_et TEXT, status TEXT, opened_at TEXT, closed_at TEXT, realized_pnl_usd REAL, fees_usd REAL)"
            )
            conn.execute(
                "INSERT INTO positions VALUES ('1', '2026-12-04', 'CLOSED', '2026-12-04T10:00:00-05:00', '2026-12-04T10:30:00-05:00', -114.0, 4.0)"
            )
            # Overnight trade opened 12/04, realized 12/05
            conn.execute(
                "INSERT INTO positions VALUES ('2', '2026-12-04', 'CLOSED', '2026-12-04T15:00:00-05:00', '2026-12-05T10:15:00-05:00', 80.0, 4.0)"
            )
            conn.commit()
            conn.close()

            loaded_cutoff = load_ledger_trades("spx_vertical", db_path, as_of_date_et="2026-12-04")
            self.assertEqual(len(loaded_cutoff), 1)
            self.assertEqual(loaded_cutoff[0]["pnl_usd"], -114.0)

            loaded_all = load_ledger_trades("spx_vertical", db_path, as_of_date_et="2026-12-05")
            self.assertEqual(len(loaded_all), 2)
            daily = aggregate_daily_pnl(loaded_all, capital_usd=5000.0)
            self.assertEqual([d[0] for d in daily], ["2026-12-04", "2026-12-05"])

            # Missing/naive closed_at must fail loudly
            bad_db = Path(tmp) / "bad.sqlite3"
            bconn = sqlite3.connect(bad_db)
            bconn.execute(
                "CREATE TABLE positions (id TEXT PRIMARY KEY, session_date_et TEXT, status TEXT, opened_at TEXT, closed_at TEXT, realized_pnl_usd REAL, fees_usd REAL)"
            )
            bconn.execute(
                "INSERT INTO positions VALUES ('1', '2026-12-04', 'CLOSED', '2026-12-04T10:00:00', '2026-12-04T10:30:00', -50.0, 4.0)"
            )
            bconn.commit()
            bconn.close()
            with self.assertRaises(ValueError):
                load_ledger_trades("spx_vertical", bad_db)

    def test_default_trials_parity_and_walkforward_test_mutation_rejection(self) -> None:
        rng = random.Random(0)
        base_d = date(2026, 1, 2)
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "shadow.sqlite3"
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE positions (id TEXT PRIMARY KEY, session_date_et TEXT, status TEXT, opened_at TEXT, closed_at TEXT, realized_pnl_usd REAL, fees_usd REAL)"
            )
            trades = []
            for i in range(60):
                d_str = (base_d + timedelta(days=i)).isoformat()
                pnl = round(45.0 + rng.uniform(-15.0, 25.0), 2) if rng.random() > 0.25 else -32.0
                closed_at = f"{d_str}T10:30:00-05:00"
                opened_at = f"{d_str}T09:45:00-05:00"
                conn.execute(
                    "INSERT INTO positions VALUES (?, ?, 'CLOSED', ?, ?, ?, 4.0)",
                    (f"t-{i}", d_str, opened_at, closed_at, pnl),
                )
                trades.append({"session_date_et": d_str, "closed_at": closed_at, "pnl_usd": pnl, "fees_usd": 4.0, "quantity": 1})
            conn.commit()
            conn.close()

            py_out = evaluate_promotion_gate("spx_vertical", trades, capital_usd=5000.0, min_days=60)
            self.assertEqual(py_out["daily_stats"]["n_trials"], DEFAULT_PROMOTION_TRIALS)

            buf = io.StringIO()
            with patch.object(sys, "argv", ["strategy_eval_gate.py", "--ledger", "spx_vertical", "--db", str(db_path), "--json"]):
                with redirect_stdout(buf):
                    self.assertEqual(seg.main(), 0)
            cli_out = json.loads(buf.getvalue())
            self.assertEqual(cli_out["daily_stats"]["n_trials"], py_out["daily_stats"]["n_trials"])
            self.assertEqual(cli_out["daily_stats"]["dsr"], py_out["daily_stats"]["dsr"])
            self.assertEqual(cli_out["verdict"], py_out["verdict"])

            # R1-02: Raw {"passed": True} dict without verifiable folds cannot promote
            res_bool = evaluate_promotion_gate(
                "spx_vertical", trades, capital_usd=5000.0, min_days=60, oos_fold_results={"passed": True}
            )
            self.assertEqual(res_bool["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
            self.assertFalse(res_bool["gates"]["G6_TRUE_OOS_EVIDENCE"])

            # R1-02: Raw test_returns without costs/dates/version, duplicate folds, or negative folds must reject
            dup_returns_folds = [
                {"fold": idx + 1, "test_returns": [0.0001, 0.0002]}
                for idx in range(3)
            ]
            wf_dup = evaluate_walkforward_folds(dup_returns_folds, capital_usd=5000.0)
            self.assertFalse(wf_dup["passed"])
            res_dup = evaluate_promotion_gate(
                "spx_vertical", trades, capital_usd=5000.0, min_days=60, oos_fold_results=dup_returns_folds
            )
            self.assertEqual(res_dup["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

            # Mutating test trades negative / overlapping test windows / missing fees must reject
            mutated_folds = []
            for idx in range(3):
                sl = trades[idx * 20:(idx + 1) * 20]
                bad_sl = [{**t, "pnl_usd": -25.0} for t in sl]
                first_test = date.fromisoformat(bad_sl[0]["session_date_et"])
                mutated_folds.append({
                    "fold": idx + 1,
                    "train_start_date": (first_test - timedelta(days=30)).isoformat(),
                    "train_end_date": (first_test - timedelta(days=1)).isoformat(),
                    "test_start_date": bad_sl[0]["session_date_et"],
                    "test_end_date": bad_sl[-1]["session_date_et"],
                    "strategy_version": "spx_v2.3",
                    "params_id": "frozen_default",
                    "test_trades": bad_sl,
                })
            wf_bad = evaluate_walkforward_folds(mutated_folds, capital_usd=5000.0)
            self.assertFalse(wf_bad["passed"])
            res_mut = evaluate_promotion_gate(
                "spx_vertical", trades, capital_usd=5000.0, min_days=60, oos_fold_results=mutated_folds
            )
            self.assertEqual(res_mut["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

    def test_t1_01_and_t1_02_pooled_oos_expectation_disjoint_windows_realized_dates_and_cohort(self) -> None:
        base_good = [
            {"session_date_et": (date(2026, 1, 2) + timedelta(days=i)).isoformat(), "pnl_usd": 75.0 if i % 4 != 0 else -20.0, "fees_usd": 2.0, "quantity": 1}
            for i in range(60)
        ]

        # T1-01: Simpson's paradox — 2 folds slightly positive (+70 each), 1 fold deep negative (-500)
        # Pooled net = -360 (< 0) and stressed = -420 (< 0) -> MUST REJECT despite positive median fold Sharpe!
        paradox_folds = [
            {
                "fold": 1,
                "train_start_date": "2026-03-01",
                "train_end_date": "2026-04-05",
                "test_start_date": "2026-04-06",
                "test_end_date": "2026-04-07",
                "strategy_version": "spx_v2.3",
                "params_id": "frozen_default",
                "test_trades": [
                    {"id": "p1", "session_date_et": "2026-04-06", "closed_at": "2026-04-06T12:00:00-04:00", "pnl_usd": 30.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "p2", "session_date_et": "2026-04-07", "closed_at": "2026-04-07T12:00:00-04:00", "pnl_usd": 40.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                "fold": 2,
                "train_start_date": "2026-03-01",
                "train_end_date": "2026-04-12",
                "test_start_date": "2026-04-13",
                "test_end_date": "2026-04-14",
                "strategy_version": "spx_v2.3",
                "params_id": "frozen_default",
                "test_trades": [
                    {"id": "p3", "session_date_et": "2026-04-13", "closed_at": "2026-04-13T12:00:00-04:00", "pnl_usd": 30.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "p4", "session_date_et": "2026-04-14", "closed_at": "2026-04-14T12:00:00-04:00", "pnl_usd": 40.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                "fold": 3,
                "train_start_date": "2026-03-01",
                "train_end_date": "2026-04-19",
                "test_start_date": "2026-04-20",
                "test_end_date": "2026-04-21",
                "strategy_version": "spx_v2.3",
                "params_id": "frozen_default",
                "test_trades": [
                    {"id": "p5", "session_date_et": "2026-04-20", "closed_at": "2026-04-20T12:00:00-04:00", "pnl_usd": -200.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "p6", "session_date_et": "2026-04-21", "closed_at": "2026-04-21T12:00:00-04:00", "pnl_usd": -300.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
        ]
        res_paradox = evaluate_promotion_gate(
            "spx_vertical", base_good, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=paradox_folds
        )
        self.assertFalse(res_paradox["true_oos"]["passed"])
        self.assertEqual(res_paradox["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
        self.assertLess(res_paradox["true_oos"]["pooled_oos"]["total_net_pnl_usd"], 0.0)

        # Exact zero pooled stressed PnL must reject as well
        zero_stressed = [
            {
                **paradox_folds[0],
                "test_trades": [
                    {"id": "z1", "session_date_et": "2026-04-06", "closed_at": "2026-04-06T12:00:00-04:00", "pnl_usd": 50.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "z2", "session_date_et": "2026-04-07", "closed_at": "2026-04-07T12:00:00-04:00", "pnl_usd": 60.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                **paradox_folds[1],
                "test_trades": [
                    {"id": "z3", "session_date_et": "2026-04-13", "closed_at": "2026-04-13T12:00:00-04:00", "pnl_usd": 50.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "z4", "session_date_et": "2026-04-14", "closed_at": "2026-04-14T12:00:00-04:00", "pnl_usd": 60.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                **paradox_folds[2],
                "test_trades": [
                    {"id": "z5", "session_date_et": "2026-04-20", "closed_at": "2026-04-20T12:00:00-04:00", "pnl_usd": -70.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "z6", "session_date_et": "2026-04-21", "closed_at": "2026-04-21T12:00:00-04:00", "pnl_usd": -90.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
        ]
        # sum(pnls) = 220 - 160 = +60, extra slippage 6*10 = 60 -> stressed_net_pnl_usd = 0.0 -> rejected
        wf_zero = evaluate_walkforward_folds(zero_stressed, capital_usd=5000.0)
        self.assertFalse(wf_zero["passed"])
        self.assertEqual(wf_zero["pooled_oos"]["stressed_net_pnl_usd"], 0.0)

        # T1-02a: Realized closed_at outside fold test window must reject
        bad_close_window = [
            {
                **paradox_folds[0],
                "test_trades": [
                    {"id": "wc1", "session_date_et": "2026-04-06", "closed_at": "2026-05-04T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "wc2", "session_date_et": "2026-04-07", "closed_at": "2026-05-05T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {**paradox_folds[1], "test_trades": [
                {"id": "wc3", "session_date_et": "2026-04-13", "closed_at": "2026-04-13T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                {"id": "wc4", "session_date_et": "2026-04-14", "closed_at": "2026-04-14T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
            ]},
            {**paradox_folds[2], "test_trades": [
                {"id": "wc5", "session_date_et": "2026-04-20", "closed_at": "2026-04-20T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                {"id": "wc6", "session_date_et": "2026-04-21", "closed_at": "2026-04-21T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
            ]},
        ]
        self.assertIn("outside_test_window", evaluate_walkforward_folds(bad_close_window).get("error", ""))

        # T1-02b: Overlapping test intervals even with disjoint sampled days must reject
        overlap_folds = [
            {
                "fold": 1, "train_start_date": "2026-03-01", "train_end_date": "2026-04-05",
                "test_start_date": "2026-04-06", "test_end_date": "2026-04-21",
                "strategy_version": "spx_v2.3", "params_id": "p1",
                "test_trades": [
                    {"id": "o1", "session_date_et": "2026-04-06", "closed_at": "2026-04-06T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "o2", "session_date_et": "2026-04-07", "closed_at": "2026-04-07T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                "fold": 2, "train_start_date": "2026-03-01", "train_end_date": "2026-04-05",
                "test_start_date": "2026-04-06", "test_end_date": "2026-04-21",
                "strategy_version": "spx_v2.3", "params_id": "p1",
                "test_trades": [
                    {"id": "o3", "session_date_et": "2026-04-13", "closed_at": "2026-04-13T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "o4", "session_date_et": "2026-04-14", "closed_at": "2026-04-14T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                "fold": 3, "train_start_date": "2026-03-01", "train_end_date": "2026-04-05",
                "test_start_date": "2026-04-06", "test_end_date": "2026-04-21",
                "strategy_version": "spx_v2.3", "params_id": "p1",
                "test_trades": [
                    {"id": "o5", "session_date_et": "2026-04-20", "closed_at": "2026-04-20T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "o6", "session_date_et": "2026-04-21", "closed_at": "2026-04-21T12:00:00-04:00", "pnl_usd": 90.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
        ]
        self.assertEqual(evaluate_walkforward_folds(overlap_folds).get("error"), "fold_2_overlapping_test_windows")

        # T1-02c: Mixed strategy_version or mixed params_id without selection_rationale rejects;
        # valid overnight trade closing inside test window with uniform version + rationale passes
        good_disjoint = [
            {
                **paradox_folds[0],
                "test_trades": [
                    {"id": "g1", "session_date_et": "2026-04-05", "closed_at": "2026-04-06T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "g2", "session_date_et": "2026-04-07", "closed_at": "2026-04-07T12:00:00-04:00", "pnl_usd": 95.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                **paradox_folds[1],
                "test_trades": [
                    {"id": "g3", "session_date_et": "2026-04-13", "closed_at": "2026-04-13T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "g4", "session_date_et": "2026-04-14", "closed_at": "2026-04-14T12:00:00-04:00", "pnl_usd": 95.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
            {
                **paradox_folds[2],
                "test_trades": [
                    {"id": "g5", "session_date_et": "2026-04-20", "closed_at": "2026-04-20T12:00:00-04:00", "pnl_usd": 80.0, "fees_usd": 2.0, "quantity": 1},
                    {"id": "g6", "session_date_et": "2026-04-21", "closed_at": "2026-04-21T12:00:00-04:00", "pnl_usd": 95.0, "fees_usd": 2.0, "quantity": 1},
                ],
            },
        ]
        mixed_ver = [dict(good_disjoint[0]), dict(good_disjoint[1], strategy_version="spx_v2.4"), dict(good_disjoint[2])]
        self.assertEqual(evaluate_walkforward_folds(mixed_ver).get("error"), "mixed_strategy_version_in_cohort")

        mixed_params_no_rat = [dict(good_disjoint[0]), dict(good_disjoint[1], params_id="alt_p"), dict(good_disjoint[2])]
        self.assertEqual(evaluate_walkforward_folds(mixed_params_no_rat).get("error"), "mixed_params_id_without_selection_rationale")

        mixed_params_with_rat = [
            dict(f, selection_rationale=f"train_fold_{i + 1}_highest_dsr")
            for i, f in enumerate(mixed_params_no_rat)
        ]
        wf_ok = evaluate_walkforward_folds(mixed_params_with_rat, capital_usd=5000.0)
        self.assertTrue(wf_ok["passed"])
        self.assertEqual(wf_ok["pooled_oos"]["total_net_pnl_usd"], 525.0)


if __name__ == "__main__":
    unittest.main()
