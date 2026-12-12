import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import daily_rsi_review as drr
import junkman_distiller as jd


class DailyRsiReviewTests(unittest.TestCase):
    def test_classify_loss_reflection_covers_all_five_buckets(self):
        self.assertEqual(
            drr.classify_loss_reflection("spx_vertical", {"close_reason": "URGENT_MANUAL_REVIEW_DATA_FAILURE", "pnl_usd": -50.0})[0],
            "DATA_FAULT",
        )
        self.assertEqual(
            drr.classify_loss_reflection("pulse_t3", {"close_reason": "TRAILING_STOP", "roi_pct": -4.3, "peak_roi_pct": 29.8, "trailing_stop_level_pct": 17.3, "pnl_usd": -62.0})[0],
            "PROFIT_GIVEBACK",
        )
        self.assertEqual(
            drr.classify_loss_reflection("pulse_t3", {"close_reason": "INITIAL_STOP_LOSS", "roi_pct": -29.3, "peak_roi_pct": 0.0, "pnl_usd": -342.0})[0],
            "EXECUTION_SLIPPAGE",
        )
        self.assertEqual(
            drr.classify_loss_reflection("pulse_t3", {"close_reason": "SPOT_STOP", "roi_pct": -17.6, "peak_roi_pct": 1.6, "z_vwap": -1.41, "entry_price": 15.0, "pnl_usd": -442.0})[0],
            "BAD_REGIME_ENTRY",
        )
        self.assertEqual(
            drr.classify_loss_reflection("spx_vertical", {"close_reason": "SPOT_INVALIDATION", "pnl_usd": -114.0})[0],
            "DIRECTION_WRONG",
        )

    def test_expectancy_math_and_anti_overfitting_gate(self):
        trades = [
            {"engine": "pulse_t3", "session_date_et": "2026-12-10", "pnl_usd": 200.0, "fees_usd": 2.0, "close_reason": "HARD_TP_CAP", "peak_roi_pct": 155.0},
            {"engine": "pulse_t3", "session_date_et": "2026-12-10", "pnl_usd": -100.0, "fees_usd": 2.0, "close_reason": "INITIAL_STOP_LOSS", "roi_pct": -20.0, "peak_roi_pct": 0.0},
            {"engine": "pulse_t3", "session_date_et": "2026-12-11", "pnl_usd": -50.0, "fees_usd": 2.0, "close_reason": "INITIAL_STOP_LOSS", "roi_pct": -15.0, "peak_roi_pct": 0.0},
        ]
        m = drr.compute_engine_metrics(trades)
        self.assertEqual(m["count"], 3)
        self.assertEqual(m["wins"], 1)
        self.assertEqual(m["losses"], 2)
        self.assertEqual(m["total_pnl_usd"], 50.0)
        self.assertAlmostEqual(m["expectancy_usd"], 16.67, places=2)
        self.assertAlmostEqual(m["profit_factor"], 1.33, places=2)

        # Only 2 DIRECTION_WRONG losses -> blocked by anti-overfitting gate (requires >=3 across >=2 days or >=5)
        props_blocked = drr.generate_auto_rsi_proposals("2026-12-11", {"pulse_t3": {"label": "Pulse", "cumulative": m}}, [])
        self.assertEqual(props_blocked, [])

        # Add a 3rd loss across >=2 days -> emits CANDIDATE proposal
        trades.append({"engine": "pulse_t3", "session_date_et": "2026-12-11", "pnl_usd": -50.0, "fees_usd": 2.0, "close_reason": "INITIAL_STOP_LOSS", "roi_pct": -15.0, "peak_roi_pct": 0.0})
        m2 = drr.compute_engine_metrics(trades)
        props_ok = drr.generate_auto_rsi_proposals("2026-12-11", {"pulse_t3": {"label": "Pulse", "cumulative": m2}}, [])
        self.assertEqual(len(props_ok), 1)
        self.assertEqual(props_ok[0]["status"], "CANDIDATE")

    def test_end_to_end_review_and_cli_with_distiller(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            st_dir = tmp_p / "state"
            st_dir.mkdir(parents=True)
            hub = tmp_p / "knowledge_hub"
            jd.seed_knowledge_hub(hub)

            # Seed pulse_t3_book.sqlite3 with 3 recurring PROFIT_GIVEBACK trades across 2 days
            con = sqlite3.connect(st_dir / "pulse_t3_book.sqlite3")
            con.execute("""CREATE TABLE positions (
                id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
                tier INTEGER NOT NULL, tags_label TEXT NOT NULL, z_vwap REAL NOT NULL DEFAULT 0.0,
                expiration TEXT NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
                quantity INTEGER NOT NULL, entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
                opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
                peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
                peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
                trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
                breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
                closed_at TEXT, close_quote_at TEXT, exit_spot REAL, exit_option_price REAL,
                roi_pct REAL, realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0,
                close_reason TEXT
            )""")
            rows = [
                ("p1", "2026-12-10", "CLOSED", "SPX", "BEAR", "P", 3, "t", 1.2, "2026-12-10", 7100.0, "SPXW1", 1, 7100.0, 10.0, "2026-12-10T16:00:00+00:00", "2026-12-10T16:00:00+00:00", 7095.0, 12.0, 20.0, -22.0, 9.5, 1, 1, "2026-12-10T16:10:00+00:00", "2026-12-10T16:10:00+00:00", 7101.0, 9.5, -5.0, -52.0, 2.0, "TRAILING_STOP"),
                ("p2", "2026-12-10", "CLOSED", "SPX", "BEAR", "P", 3, "t", 0.5, "2026-12-10", 7100.0, "SPXW2", 1, 7100.0, 10.0, "2026-12-10T17:00:00+00:00", "2026-12-10T17:00:00+00:00", 7095.0, 12.0, 20.0, -22.0, 9.5, 1, 1, "2026-12-10T17:10:00+00:00", "2026-12-10T17:10:00+00:00", 7101.0, 9.6, -4.0, -42.0, 2.0, "TRAILING_STOP"),
                ("p3", "2026-12-11", "CLOSED", "SPX", "BEAR", "P", 4, "t", 0.4, "2026-12-11", 7080.0, "SPXW3", 1, 7080.0, 10.0, "2026-12-11T17:30:00+00:00", "2026-12-11T17:30:00+00:00", 7075.0, 12.5, 25.0, -22.0, 13.0, 1, 1, "2026-12-11T17:40:00+00:00", "2026-12-11T17:40:00+00:00", 7081.0, 9.2, -8.0, -82.0, 2.0, "TRAILING_STOP"),
            ]
            con.executemany(
                "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            con.commit()
            con.close()

            # Write matching Junkman distilled day
            (hub / "distilled" / "2026-12-11.json").write_text(json.dumps({
                "date_et": "2026-12-11",
                "one_line_summary": "12:00 没破前高转均值回归，快速锁利防回吐",
                "knowledge_points": [{
                    "id": "kp1",
                    "title": "中午12:00未破前高迅速锁利防反抽回吐",
                    "tickers": ["SPX"],
                    "summary": "午盘未破前高反抽极快，触发保护立刻锁利不扛回吐",
                }],
            }, ensure_ascii=False), encoding="utf-8")

            res = drr.run_daily_rsi_review("2026-12-11", state_dir=st_dir, hub_dir=hub, merge_proposals=True)
            self.assertEqual(res["day_trades_count"], 1)
            self.assertEqual(len(res["daily_loss_reflections"]), 1)
            self.assertEqual(res["daily_loss_reflections"][0]["loss_bucket"], "PROFIT_GIVEBACK")
            self.assertEqual(len(res["junkman_cross_matches"]), 1)
            self.assertEqual(len(res["auto_proposals"]), 1)
            self.assertTrue(Path(res["md_path"]).exists())
            self.assertTrue(Path(res["json_path"]).exists())
            merged = json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8"))
            self.assertTrue(any(p.get("source") == "daily_rsi_review" for p in merged))

            # Also verify CLI integration with junkman_distiller --run-rsi-review
            with patch.object(sys, "argv", ["junkman_distiller.py", "--hub-dir", str(hub), "--date", "2026-12-11", "--mode", "offline", "--skip-if-empty", "--run-rsi-review"]):
                self.assertEqual(jd.main(), 0)

    def test_causal_as_of_date_cutoff_and_replay_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            st_dir = tmp_p / "state"
            st_dir.mkdir(parents=True)
            hub = tmp_p / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            initial_props = (hub / "rsi_proposals.json").read_text(encoding="utf-8")

            con = sqlite3.connect(st_dir / "pulse_t3_book.sqlite3")
            con.execute("""CREATE TABLE positions (
                id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
                tier INTEGER NOT NULL, tags_label TEXT NOT NULL, z_vwap REAL NOT NULL DEFAULT 0.0,
                expiration TEXT NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
                quantity INTEGER NOT NULL, entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
                opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
                peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
                peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
                trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
                breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
                closed_at TEXT, close_quote_at TEXT, exit_spot REAL, exit_option_price REAL,
                roi_pct REAL, realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0,
                close_reason TEXT
            )""")
            # Day 1: 1 realized loss on 2026-12-10 + 1 trade opened 12/10 but closed 12/11 + 2 losses on 12/11
            con.execute(
                "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("p1", "2026-12-10", "CLOSED", "SPX", "BEAR", "P", 3, "t", 0.5, "2026-12-10", 7100.0, "SPXW1", 1, 7100.0, 10.0,
                 "2026-12-10T10:00:00-05:00", "2026-12-10T10:00:00-05:00", 7095.0, 12.0, 20.0, -22.0, 9.5, 1, 1,
                 "2026-12-10T10:15:00-05:00", "2026-12-10T10:15:00-05:00", 7101.0, 9.5, -5.0, -52.0, 2.0, "TRAILING_STOP"),
            )
            con.commit()
            base_1210 = drr.run_daily_rsi_review("2026-12-10", state_dir=st_dir, hub_dir=hub)

            # Now append future trades (closed on 2026-12-11)
            con.executemany(
                "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    ("p_overnight", "2026-12-10", "CLOSED", "SPX", "BEAR", "P", 3, "t", 0.4, "2026-12-11", 7100.0, "SPXW_OVN", 1, 7100.0, 10.0,
                     "2026-12-10T15:00:00-05:00", "2026-12-10T15:00:00-05:00", 7095.0, 12.0, 20.0, -22.0, 9.5, 1, 1,
                     "2026-12-11T09:45:00-05:00", "2026-12-11T09:45:00-05:00", 7101.0, 9.5, -5.0, -52.0, 2.0, "TRAILING_STOP"),
                    ("p2", "2026-12-11", "CLOSED", "SPX", "BEAR", "P", 4, "t", 0.4, "2026-12-11", 7080.0, "SPXW2", 1, 7080.0, 10.0,
                     "2026-12-11T10:30:00-05:00", "2026-12-11T10:30:00-05:00", 7075.0, 12.5, 25.0, -22.0, 13.0, 1, 1,
                     "2026-12-11T10:40:00-05:00", "2026-12-11T10:40:00-05:00", 7081.0, 9.2, -8.0, -82.0, 2.0, "TRAILING_STOP"),
                ],
            )
            con.commit()
            con.close()

            replayed_1210 = drr.run_daily_rsi_review("2026-12-10", state_dir=st_dir, hub_dir=hub)
            self.assertEqual(replayed_1210["day_trades_count"], 1)
            self.assertEqual(replayed_1210["engines"]["pulse_t3"]["cumulative"]["count"], 1)
            self.assertEqual(replayed_1210["auto_proposals"], [])
            self.assertEqual(base_1210["engines"]["pulse_t3"], replayed_1210["engines"]["pulse_t3"])
            # Historical replay default must not touch rsi_proposals.json
            self.assertEqual((hub / "rsi_proposals.json").read_text(encoding="utf-8"), initial_props)

    def test_vertical_loss_limit_and_strict_junkman_cross_match(self):
        # P1-08: spx_vertical -100% 1xCredit stop is planned DIRECTION_WRONG, not -20% buyer slippage
        self.assertEqual(
            drr.classify_loss_reflection("spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "roi_pct": -100.0, "pnl_usd": -110.0})[0],
            "DIRECTION_WRONG",
        )
        # Extreme vertical slippage (-150%) IS EXECUTION_SLIPPAGE with credit wording
        v_slip_bkt, v_slip_msg = drr.classify_loss_reflection(
            "spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "roi_pct": -150.0, "pnl_usd": -165.0}
        )
        self.assertEqual(v_slip_bkt, "EXECUTION_SLIPPAGE")
        self.assertIn("Credit", v_slip_msg)

        # P1-09: Generic "午"/"tp" text without real bucket alignment must NOT match, and text-only != 图文已确认
        day_distilled = {
            "date_et": "2026-12-11",
            "image_count": 0,
            "knowledge_points": [
                {"id": "kp_noise", "title": "下午市场闲聊", "tickers": ["SPX"], "summary": "中午吃个饭看看 tp"},
                {"id": "kp_text_only", "title": "12:00 快速锁利", "tickers": ["SPX"], "summary": "反抽回吐极快"},
            ],
        }
        refls = [
            {"engine": "pulse_t3", "trade_id": "t1", "ticker": "SPX", "opened_at_et": "12:30", "pnl_usd": -60.0, "loss_bucket": "PROFIT_GIVEBACK"},
        ]
        matches = drr.cross_match_junkman(day_distilled, refls)
        self.assertEqual(len(matches), 1)
        self.assertEqual(matches[0]["kp_id"], "kp_text_only")
        self.assertFalse(matches[0]["has_image_evidence"])

        props = drr.generate_auto_rsi_proposals(
            "2026-12-11",
            {
                "pulse_t3": {
                    "label": "Pulse",
                    "cumulative": {
                        "loss_buckets": {"PROFIT_GIVEBACK": {"count": 3, "distinct_days": 2, "total_pnl_usd": -180.0}},
                    },
                },
            },
            matches,
        )
        self.assertEqual(len(props), 1)
        self.assertEqual(props[0]["evidence_tier"], "文字证据")
        self.assertEqual(props[0]["id"], "rsi-auto-pulse_t3-profit_giveback-v1")

        # Count growth (3 -> 4) keeps exact same root-cause ID (no duplicate proposal churn)
        props2 = drr.generate_auto_rsi_proposals(
            "2026-12-12",
            {
                "pulse_t3": {
                    "label": "Pulse",
                    "cumulative": {
                        "loss_buckets": {"PROFIT_GIVEBACK": {"count": 4, "distinct_days": 3, "total_pnl_usd": -240.0}},
                    },
                },
            },
            [],
        )
        self.assertEqual(props2[0]["id"], props[0]["id"])
        self.assertEqual(props2[0]["title"], props[0]["title"])


if __name__ == "__main__":
    unittest.main()
