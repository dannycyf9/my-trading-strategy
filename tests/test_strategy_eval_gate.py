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
            {
                "id": f"good-{i}",
                "ledger": "spx_vertical",
                "session_date_et": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}",
                "closed_at": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}T12:00:00-05:00",
                "pnl_usd": 75.0 if i % 4 != 0 else -35.0,
                "fees_usd": 4.0,
                "quantity": 1,
            }
            for i in range(60)
        ]
        res_diag = evaluate_promotion_gate("spx_vertical", good_trades, capital_usd=5000.0, n_trials=4, min_days=60)
        self.assertEqual(res_diag["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
        self.assertEqual(res_diag["block_stability"]["mode"], "FIXED_CURVE_BLOCK_STABILITY")
        self.assertGreater(res_diag["cpcv_oos"]["positive_oos_ratio"], 0.8)
        self.assertFalse(res_diag["gates"]["G6_TRUE_OOS_EVIDENCE"])

        # Unverified legacy folds including weekends cannot promote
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
        self.assertEqual(res_good["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
        self.assertFalse(res_good["gates"]["G6_TRUE_OOS_EVIDENCE"])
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
                trades.append({"id": f"t-{i}", "session_date_et": d_str, "closed_at": closed_at, "pnl_usd": pnl, "fees_usd": 4.0, "quantity": 1})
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
        # opening before the test window invalidates an otherwise positive fold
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
        self.assertIn("entry_before_test_window", evaluate_walkforward_folds(good_disjoint)["error"])
        good_disjoint[0]["test_trades"][0]["session_date_et"] = "2026-04-06"
        mixed_ver = [dict(good_disjoint[0]), dict(good_disjoint[1], strategy_version="spx_v2.4"), dict(good_disjoint[2])]
        self.assertEqual(evaluate_walkforward_folds(mixed_ver).get("error"), "mixed_strategy_version_in_cohort")

        mixed_params_no_rat = [dict(good_disjoint[0]), dict(good_disjoint[1], params_id="alt_p"), dict(good_disjoint[2])]
        self.assertEqual(evaluate_walkforward_folds(mixed_params_no_rat).get("error"), "mixed_params_id_without_selection_rationale")

        mixed_params_with_rat = [
            dict(f, selection_rationale=f"train_fold_{i + 1}_highest_dsr")
            for i, f in enumerate(mixed_params_no_rat)
        ]
        wf_ok = evaluate_walkforward_folds(mixed_params_with_rat, capital_usd=5000.0)
        self.assertFalse(wf_ok["passed"])
        self.assertEqual(wf_ok["error"], "fold_under_10_days")
        self.assertEqual(wf_ok["pooled_oos"]["total_net_pnl_usd"], 525.0)

    def test_u1_01_and_u1_02_trade_id_dedup_mandatory_closed_at_and_param_conflict(self) -> None:
        # 1. Verify load_ledger_trades emits ledger and trade_id for both id and position_id ledgers
        with tempfile.TemporaryDirectory() as tmp:
            spx_db = Path(tmp) / "shadow.sqlite3"
            sconn = sqlite3.connect(spx_db)
            sconn.execute(
                "CREATE TABLE positions (id TEXT PRIMARY KEY, session_date_et TEXT, status TEXT, opened_at TEXT, closed_at TEXT, realized_pnl_usd REAL, fees_usd REAL)"
            )
            sconn.execute(
                "INSERT INTO positions VALUES ('spx-001', '2026-12-04', 'CLOSED', '2026-12-04T10:00:00-05:00', '2026-12-04T11:00:00-05:00', 80.0, 4.0)"
            )
            sconn.commit()
            sconn.close()
            spx_rows = load_ledger_trades("spx_vertical", spx_db)
            self.assertEqual(len(spx_rows), 1)
            self.assertEqual(spx_rows[0]["ledger"], "spx_vertical")
            self.assertEqual(spx_rows[0]["trade_id"], "spx_vertical:spx-001")

            flow_db = Path(tmp) / "flow.sqlite3"
            fconn = sqlite3.connect(flow_db)
            fconn.execute(
                "CREATE TABLE positions (position_id TEXT PRIMARY KEY, ledger TEXT, session_date_et TEXT, status TEXT, closed_at TEXT, net_pnl_usd REAL, entry_fee_usd REAL, exit_fee_usd REAL, qty INTEGER)"
            )
            fconn.execute(
                "INSERT INTO positions VALUES ('flw-77', 'MAIN', '2026-12-04', 'CLOSED', '2026-12-04T14:00:00-05:00', 120.0, 0.65, 0.65, 2)"
            )
            fconn.commit()
            fconn.close()
            flow_rows = load_ledger_trades("flow", flow_db)
            self.assertEqual(len(flow_rows), 1)
            self.assertEqual(flow_rows[0]["ledger"], "flow")
            self.assertEqual(flow_rows[0]["trade_id"], "flow:flw-77")

        # Helper to build 60 valid curve trades + 3 disjoint passing OOS folds
        base_trades = [
            {
                "id": f"b-{i}",
                "ledger": "spx_vertical",
                "session_date_et": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}",
                "closed_at": f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}T12:00:00-05:00",
                "pnl_usd": 80.0 if i % 4 != 0 else -30.0,
                "fees_usd": 4.0,
                "quantity": 1,
            }
            for i in range(60)
        ]

        def _make_fold(idx: int, sl: list[dict], **extra) -> dict:
            d0 = date.fromisoformat(sl[0]["session_date_et"])
            out = {
                "fold": idx + 1,
                "train_start_date": (d0 - timedelta(days=30)).isoformat(),
                "train_end_date": (d0 - timedelta(days=1)).isoformat(),
                "test_start_date": sl[0]["session_date_et"],
                "test_end_date": sl[-1]["session_date_et"],
                "strategy_version": "spx_v2.3",
                "params_id": "frozen_default",
                "selected_params": {"k": 10},
                "test_trades": [dict(t) for t in sl],
            }
            out.update(extra)
            return out

        valid_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        ok_res = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=valid_folds)
        self.assertEqual(ok_res["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")

        # 2. U1-01: Missing trade_id/id -> diagnostic_only=True -> DIAGNOSTIC_ONLY_NO_OOS_PROOF
        no_id_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        del no_id_folds[1]["test_trades"][0]["id"]
        no_id_oos = evaluate_walkforward_folds(no_id_folds, capital_usd=5000.0)
        self.assertFalse(no_id_oos["passed"])
        self.assertEqual(no_id_oos["error"], "fold_2_missing_trade_id")
        self.assertTrue(no_id_oos["diagnostic_only"])
        no_id_gate = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=no_id_folds)
        self.assertEqual(no_id_gate["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")

        # U1-01b: Integer id=0 must NOT be treated as missing, while bool id must be rejected
        zero_id_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        zero_id_folds[0]["test_trades"][0]["id"] = 0
        self.assertEqual(evaluate_walkforward_folds(zero_id_folds, capital_usd=5000.0)["days"], 60)
        bool_id_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        bool_id_folds[0]["test_trades"][0]["id"] = False
        self.assertEqual(evaluate_walkforward_folds(bool_id_folds, capital_usd=5000.0)["error"], "fold_1_missing_trade_id")

        # 3. U1-01: Duplicate trade_id within a fold or across folds -> REJECT_OVERFIT_OR_NEGATIVE
        dup_within = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        dup_within[0]["test_trades"][1]["id"] = dup_within[0]["test_trades"][0]["id"]
        dup_within_gate = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=dup_within)
        self.assertEqual(dup_within_gate["true_oos"]["error"], "fold_1_duplicate_trade_id")
        self.assertEqual(dup_within_gate["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

        dup_across = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        dup_across[2]["test_trades"][0]["id"] = dup_across[0]["test_trades"][0]["id"]
        dup_across_gate = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=dup_across)
        self.assertEqual(dup_across_gate["true_oos"]["error"], "fold_3_duplicate_trade_id")
        self.assertEqual(dup_across_gate["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

        # Multiple distinct trades realized on the same date with unique IDs still require sufficient OOS days
        same_day_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        same_day_folds[0]["test_trades"][1]["session_date_et"] = same_day_folds[0]["test_trades"][0]["session_date_et"]
        same_day_folds[0]["test_trades"][1]["closed_at"] = same_day_folds[0]["test_trades"][0]["session_date_et"] + "T14:00:00-05:00"
        same_day_res = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=same_day_folds)
        self.assertEqual(same_day_res["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")

        # 4. U1-02: Missing closed_at -> DIAGNOSTIC_ONLY_NO_OOS_PROOF (must NOT fall back to session_date_et/closed_date_et)
        no_closed_folds = [_make_fold(idx, base_trades[idx * 20:(idx + 1) * 20]) for idx in range(3)]
        del no_closed_folds[0]["test_trades"][0]["closed_at"]
        no_closed_folds[0]["test_trades"][0]["closed_date_et"] = no_closed_folds[0]["test_trades"][0]["session_date_et"]
        no_closed_oos = evaluate_walkforward_folds(no_closed_folds, capital_usd=5000.0)
        self.assertFalse(no_closed_oos["passed"])
        self.assertEqual(no_closed_oos["error"], "fold_1_missing_closed_at")
        self.assertTrue(no_closed_oos["diagnostic_only"])
        no_closed_gate = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=no_closed_folds)
        self.assertEqual(no_closed_gate["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")

        # 5. U1-02: Same params_id across folds with conflicting selected_params -> REJECT_OVERFIT_OR_NEGATIVE
        conflict_folds = [
            _make_fold(idx, base_trades[idx * 20:(idx + 1) * 20], selected_params={"k": (idx + 1) * 10})
            for idx in range(3)
        ]
        conflict_oos = evaluate_walkforward_folds(conflict_folds, capital_usd=5000.0)
        self.assertFalse(conflict_oos["passed"])
        self.assertEqual(conflict_oos["error"], "conflicting_selected_params_for_params_id")
        conflict_gate = evaluate_promotion_gate("spx_vertical", base_trades, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=conflict_folds)
        self.assertEqual(conflict_gate["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

    def test_v1_01_and_v1_02_canonical_pk_dedup_and_ledger_ownership(self) -> None:
        # Build 60 passing Mon-Fri baseline trades starting 2026-01-05 (+90, +70, -20 cycle)
        mon_fri_days: list[date] = []
        d_cur = date(2026, 1, 5)
        while len(mon_fri_days) < 60:
            if d_cur.weekday() < 5:
                mon_fri_days.append(d_cur)
            d_cur += timedelta(days=1)
        cycle = (90.0, 70.0, -20.0)
        main_curve = [
            {
                "id": f"c-{i}",
                "ledger": "spx_vertical",
                "session_date_et": d_v.isoformat(),
                "closed_at": f"{d_v.isoformat()}T11:00:00-04:00",
                "pnl_usd": cycle[i % 3],
                "fees_usd": 2.0,
                "quantity": 1,
            }
            for i, d_v in enumerate(mon_fri_days)
        ]

        # Exact V1-01 folds: [30, 40], [30, 40], [-75, -85] -> net = -20 (< 0)
        def _v1_fold(idx: int, days_pnls: list[tuple[str, float]], *, ledger: str | None = "spx_vertical", id_fn=None) -> dict:
            trades_f = []
            for j, (d_s, pnl_v) in enumerate(days_pnls):
                pk = f"{d_s}T10:30:0{j}-04:00"
                rec = {
                    "id": id_fn(pk) if id_fn else pk,
                    "session_date_et": d_s,
                    "closed_at": f"{d_s}T11:00:00-04:00",
                    "pnl_usd": pnl_v,
                    "fees_usd": 2.0,
                    "quantity": 1,
                }
                if ledger is not None:
                    rec["ledger"] = ledger
                trades_f.append(rec)
            return {
                "fold": idx + 1,
                "train_start_date": "2026-01-05",
                "train_end_date": "2026-04-01",
                "test_start_date": days_pnls[0][0],
                "test_end_date": days_pnls[-1][0],
                "strategy_version": "frozen",
                "params_id": "A",
                "selected_params": {"a": 1},
                "test_trades": trades_f,
            }

        orig_folds = [
            _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)]),
            _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)]),
            _v1_fold(2, [("2026-04-20", -75.0), ("2026-04-21", -85.0)]),
        ]
        orig_res = evaluate_promotion_gate("spx_vertical", main_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=orig_folds)
        self.assertEqual(orig_res["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

        # V1-01: Re-inserting winning fold trades with loader-style prefix ("spx_vertical:2026-04-06T10:30:00-04:00")
        # alongside raw PKs ("2026-04-06T10:30:00-04:00") MUST collide & reject (both within fold and across folds)
        mixed_within = [dict(f, test_trades=[dict(t) for t in f["test_trades"]]) for f in orig_folds]
        dup_t = dict(mixed_within[0]["test_trades"][0], id="spx_vertical:" + mixed_within[0]["test_trades"][0]["id"])
        mixed_within[0]["test_trades"].append(dup_t)
        res_mix_within = evaluate_promotion_gate("spx_vertical", main_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=mixed_within)
        self.assertEqual(res_mix_within["true_oos"]["error"], "fold_1_duplicate_trade_id")
        self.assertEqual(res_mix_within["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

        # Same collision for GEX buyer compound ID ("NVDA:2026-..." vs "gex_buyer:NVDA:2026-...")
        gex_f1 = _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)], ledger="gex_buyer", id_fn=lambda pk: f"NVDA:{pk}")
        gex_f2 = _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)], ledger="gex_buyer", id_fn=lambda pk: f"gex_buyer:NVDA:2026-04-06T10:30:00-04:00" if "13" in pk else f"NVDA:{pk}")
        gex_f3 = _v1_fold(2, [("2026-04-20", 30.0), ("2026-04-21", 40.0)], ledger="gex_buyer", id_fn=lambda pk: f"NVDA:{pk}")
        gex_curve = [dict(t, ledger="gex_buyer") for t in main_curve]
        gex_dup = evaluate_promotion_gate("gex_buyer", gex_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=[gex_f1, gex_f2, gex_f3])
        self.assertEqual(gex_dup["true_oos"]["error"], "fold_2_duplicate_trade_id")
        self.assertEqual(gex_dup["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")

        # Legitimate distinct trades on the same realized day with unique IDs still require sufficient OOS days
        spx_win_folds = [
            _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)]),
            _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)]),
            _v1_fold(2, [("2026-04-20", 30.0), ("2026-04-21", 40.0)]),
        ]
        spx_win_folds[0]["test_trades"].append({
            "id": "2026-04-06T14:15:00-04:00",
            "ledger": "spx_vertical",
            "session_date_et": "2026-04-06",
            "closed_at": "2026-04-06T14:45:00-04:00",
            "pnl_usd": 35.0,
            "fees_usd": 2.0,
            "quantity": 1,
        })
        self.assertEqual(
            evaluate_promotion_gate("spx_vertical", main_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=spx_win_folds)["verdict"],
            "DIAGNOSTIC_ONLY_NO_OOS_PROOF",
        )

        pulse_curve = [dict(t, ledger="pulse_t3") for t in main_curve]
        # V1-02: SPX folds passed to pulse_t3 MUST reject (list and wrapper dict)
        res_cross_list = evaluate_promotion_gate("pulse_t3", pulse_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=spx_win_folds)
        self.assertEqual(res_cross_list["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
        self.assertIn("mismatch", res_cross_list["true_oos"]["error"])

        res_cross_dict = evaluate_promotion_gate(
            "pulse_t3", pulse_curve, capital_usd=5000.0, n_trials=4, min_days=60,
            oos_fold_results={"ledger": "spx_vertical", "folds": spx_win_folds},
        )
        self.assertEqual(res_cross_dict["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
        self.assertEqual(res_cross_dict["true_oos"]["error"], "oos_ledger_mismatch")

        # Mixing 1 foreign trade into pulse_t3 folds MUST reject
        pulse_mixed = [
            _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)], ledger="pulse_t3"),
            _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)], ledger="pulse_t3"),
            _v1_fold(2, [("2026-04-20", 30.0), ("2026-04-21", 40.0)], ledger="pulse_t3"),
        ]
        pulse_mixed[1]["test_trades"][0]["ledger"] = "spx_vertical"
        self.assertEqual(
            evaluate_promotion_gate("pulse_t3", pulse_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=pulse_mixed)["verdict"],
            "REJECT_OVERFIT_OR_NEGATIVE",
        )

        # Unattributed OOS trades without ledger provenance downgrade to DIAGNOSTIC_ONLY_NO_OOS_PROOF
        unattr_folds = [
            _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)], ledger=None),
            _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)], ledger=None),
            _v1_fold(2, [("2026-04-20", 30.0), ("2026-04-21", 40.0)], ledger=None),
        ]
        res_unattr = evaluate_promotion_gate("pulse_t3", pulse_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=unattr_folds)
        self.assertEqual(res_unattr["true_oos"]["error"], "unverified_trade_ledger")
        self.assertEqual(res_unattr["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")

        # Same-ledger folds still need sufficient test days
        pulse_ok = [
            _v1_fold(0, [("2026-04-06", 30.0), ("2026-04-07", 40.0)], ledger="pulse_t3"),
            _v1_fold(1, [("2026-04-13", 30.0), ("2026-04-14", 40.0)], ledger="pulse_t3"),
            _v1_fold(2, [("2026-04-20", 30.0), ("2026-04-21", 40.0)], ledger="pulse_t3"),
        ]
        # The same clean folds cannot validate a main sample from SPX.
        wrong_main = evaluate_promotion_gate("pulse_t3", main_curve, oos_fold_results=pulse_ok)
        self.assertEqual(wrong_main["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
        self.assertIn("mismatch", wrong_main["main_input_error"])
        self.assertEqual(
            evaluate_promotion_gate("pulse_t3", pulse_curve, capital_usd=5000.0, n_trials=4, min_days=60, oos_fold_results=pulse_ok)["verdict"],
            "DIAGNOSTIC_ONLY_NO_OOS_PROOF",
        )


    def test_gex_ledger_identity_and_quantity_evidence(self):
        import copy
        main = [
            dict(ledger="gex_buyer", trade_id=f"m{i}", quantity=1, fees_usd=2,
                 session_date_et=(date(2026, 1, 5) + timedelta(days=i // 5 * 7 + i % 5)).isoformat(),
                 pnl_usd=[90., 70., -20.][i % 3])
            for i in range(60)
        ]
        folds = []
        for day in (6, 13, 20):
            days = [f"2026-04-{n:02}" for n in (day, day + 1)]
            folds.append(dict(
                train_start_date="2025-01-01", train_end_date="2026-04-01",
                test_start_date=days[0], test_end_date=days[1],
                strategy_version="frozen", params_id="A", ledger="gex_buyer",
                test_trades=[dict(ledger="gex_buyer", trade_id=f"NVDA:{d}T10:30:00-04:00",
                                  session_date_et=d, closed_at=d+"T11:00:00-04:00",
                                  pnl_usd=net, quantity=1, fees_usd=2)
                             for d, net in zip(days, (15., 18.))]
            ))

        def gate(oos, curve=main):
            return evaluate_promotion_gate("gex_buyer", curve, oos_fold_results=oos)

        self.assertEqual(gate(folds)["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
        self.assertEqual(gate(folds, [dict(t, ledger="flow") for t in main])["verdict"],
                         "REJECT_OVERFIT_OR_NEGATIVE")
        for layer in ("wrapper", "fold", "trade"):
            package = dict(ledger="gex_buyer", folds=copy.deepcopy(folds))
            first = package["folds"][0]
            item = {"wrapper": package, "fold": first, "trade": first["test_trades"][0]}[layer]
            item["engine"] = "spx_vertical"
            self.assertEqual(gate(package)["verdict"], "REJECT_OVERFIT_OR_NEGATIVE", layer)
        for qty in (2, None, 1.9, "", True, 0):
            sample = copy.deepcopy(folds)
            for fold in sample:
                for t in fold["test_trades"]:
                    if qty is None:
                        del t["quantity"]
                    else:
                        t["quantity"] = qty
            res = gate(sample)
            if qty is None:
                self.assertEqual(res["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
            else:
                self.assertEqual(res["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
            if qty == 2:
                self.assertEqual(res["true_oos"]["pooled_oos"]["stressed_net_pnl_usd"], -21.)
        for alias in ("double", "utc"):
            sample = copy.deepcopy(folds)
            for i, fold in enumerate(sample):
                for t, pnl in zip(fold["test_trades"], (30, 40) if i < 2 else (-75, -85)):
                    t["pnl_usd"] = pnl
                if i < 2:
                    for t in list(fold["test_trades"]):
                        pk = t["trade_id"]
                        other = ("gex_buyer:gex_buyer:" + pk if alias == "double"
                                 else pk.replace("10:30:00-04:00", "14:30:00Z"))
                        fold["test_trades"].append(dict(t, trade_id=other))
            self.assertEqual(gate(sample)["verdict"], "REJECT_OVERFIT_OR_NEGATIVE")
            self.assertIn("trade_id", gate(sample)["true_oos"]["error"])
        missing = gate(folds, [dict(t, quantity=None) for t in main])
        self.assertIsNone(missing["trade_tail_and_cost"]["stressed_net_pnl_usd"])
        self.assertEqual(missing["verdict"], "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
        self.assertIn("StressedPnL=unverified", seg._format_report([missing]))

    def test_old_multicontract_table_has_unknown_quantity(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "gex"
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE positions(id, session_date_et, status, closed_at, realized_pnl_usd, fees_usd)")
                conn.execute("INSERT INTO positions VALUES ('n','2026-04-06','CLOSED','2026-04-06T11:00:00-04:00',42,2)")
                conn.commit()
            finally:
                conn.close()
            rows = load_ledger_trades("gex_buyer", path)
            self.assertIsNone(rows[0]["quantity"])
            self.assertIsNone(trade_tail_and_cost_metrics(rows)["stressed_net_pnl_usd"])


if __name__ == "__main__":
    unittest.main()
