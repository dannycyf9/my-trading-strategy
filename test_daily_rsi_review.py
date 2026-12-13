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
                    "et_hhmm": "12:05",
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
        # R1-03: spx_vertical LOSS_LIMIT compares against real min(2*credit, credit+1.25) threshold
        # Low credit 0.90 -> threshold 1.80 -> exit 1.90 (-100% ROI) is planned DIRECTION_WRONG
        self.assertEqual(
            drr.classify_loss_reflection("spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "entry_price": 0.90, "exit_price": 1.90, "roi_pct": -111.1, "pnl_usd": -104.0})[0],
            "DIRECTION_WRONG",
        )
        # High credit 2.50 -> threshold 3.75 (-50% ROI) -> exit 3.85 is normal trigger DIRECTION_WRONG;
        # exit 4.90 (-96% ROI) materially exceeds 3.75 + 0.10 -> EXECUTION_SLIPPAGE
        self.assertEqual(
            drr.classify_loss_reflection("spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "entry_price": 2.50, "exit_price": 3.85, "roi_pct": -54.0, "pnl_usd": -139.0})[0],
            "DIRECTION_WRONG",
        )
        v_slip_bkt, v_slip_msg = drr.classify_loss_reflection(
            "spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "entry_price": 2.50, "exit_price": 4.90, "roi_pct": -96.0, "pnl_usd": -244.0}
        )
        self.assertEqual(v_slip_bkt, "EXECUTION_SLIPPAGE")
        self.assertIn("3.75", v_slip_msg)
        # Missing credit/debit -> marked UNVERIFIED and excluded from root-cause loss_buckets
        b_miss, m_miss = drr.classify_loss_reflection("spx_vertical", {"close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "roi_pct": -150.0, "pnl_usd": -165.0})
        self.assertEqual(b_miss, "UNVERIFIED")
        self.assertIn("待核实", m_miss)

        # R1-04: Post-trade 15:30 text + missing.png for 09:50 trade does NOT set has_image_evidence or upgrade tier;
        # Pre-trade 12:05 text without image -> 文字证据; Pre-trade with existing image file -> 图文已确认
        with tempfile.TemporaryDirectory() as tmp:
            hub_dir = Path(tmp) / "hub"
            img_rel = "raw/images/2026-12-11/real_shot.png"
            (hub_dir / "raw" / "images" / "2026-12-11").mkdir(parents=True, exist_ok=True)
            (hub_dir / img_rel).write_bytes(b"\x89PNG\r\n\x1a\nfake")

            day_distilled = {
                "date_et": "2026-12-11",
                "image_count": 5,  # must NOT leak onto unrelated knowledge points
                "knowledge_points": [
                    {"id": "kp_noise", "et_hhmm": "10:00", "title": "下午市场闲聊", "tickers": ["SPX"], "summary": "中午吃个饭看看 tp"},
                    {"id": "kp_post_missing_img", "et_hhmm": "15:30", "title": "15:30 事后复盘 VWAP", "tickers": ["SPX"], "summary": "早盘高波动接飞刀", "local_images": ["raw/images/2026-12-11/missing.png"]},
                    {"id": "kp_text_only", "et_hhmm": "12:05", "title": "12:00 快速锁利", "tickers": ["SPX"], "summary": "反抽回吐极快"},
                    {"id": "kp_pre_img", "et_hhmm": "09:40", "title": "09:40 破位回收", "tickers": ["SPX"], "summary": "大紫假跌破防追", "local_images": [img_rel]},
                ],
            }
            refls = [
                {"engine": "pulse_t3", "trade_id": "t_early", "ticker": "SPX", "opened_at_et": "09:50", "pnl_usd": -60.0, "loss_bucket": "BAD_REGIME_ENTRY"},
                {"engine": "pulse_t3", "trade_id": "t1", "ticker": "SPX", "opened_at_et": "12:30", "pnl_usd": -60.0, "loss_bucket": "PROFIT_GIVEBACK"},
                {"engine": "spx_vertical", "trade_id": "t_dir", "ticker": "SPX", "opened_at_et": "10:05", "pnl_usd": -80.0, "loss_bucket": "DIRECTION_WRONG"},
            ]
            matches = drr.cross_match_junkman(day_distilled, refls, hub_dir=hub_dir)
            m_post = next(m for m in matches if m["trade_id"] == "t_early")
            self.assertEqual(m_post["timing_relation"], "POST_TRADE")
            self.assertFalse(m_post["has_image_evidence"])  # missing.png + day image_count=5 must NOT count!

            m_pre_txt = next(m for m in matches if m["trade_id"] == "t1")
            self.assertEqual(m_pre_txt["kp_id"], "kp_text_only")
            self.assertEqual(m_pre_txt["timing_relation"], "PRE_TRADE")
            self.assertFalse(m_pre_txt["has_image_evidence"])

            m_pre_img = next(m for m in matches if m["trade_id"] == "t_dir")
            self.assertEqual(m_pre_img["timing_relation"], "PRE_TRADE")
            self.assertTrue(m_pre_img["has_image_evidence"])

            props = drr.generate_auto_rsi_proposals(
                "2026-12-11",
                {
                    "pulse_t3": {
                        "label": "Pulse",
                        "cumulative": {
                            "loss_buckets": {
                                "BAD_REGIME_ENTRY": {"count": 3, "distinct_days": 2, "total_pnl_usd": -180.0},
                                "PROFIT_GIVEBACK": {"count": 3, "distinct_days": 2, "total_pnl_usd": -180.0},
                            },
                        },
                    },
                    "spx_vertical": {
                        "label": "SPX",
                        "cumulative": {
                            "loss_buckets": {"DIRECTION_WRONG": {"count": 3, "distinct_days": 2, "total_pnl_usd": -200.0}},
                        },
                    },
                },
                matches,
            )
            by_id = {p["id"]: p for p in props}
            self.assertEqual(by_id["rsi-auto-pulse_t3-bad_regime_entry-v1"]["evidence_tier"], "研究假设")
            self.assertEqual(by_id["rsi-auto-pulse_t3-profit_giveback-v1"]["evidence_tier"], "文字证据")
            self.assertEqual(by_id["rsi-auto-spx_vertical-direction_wrong-v1"]["evidence_tier"], "图文已确认")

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
            self.assertEqual(props2[0]["id"], "rsi-auto-pulse_t3-profit_giveback-v1")
            self.assertEqual(props2[0]["title"], by_id["rsi-auto-pulse_t3-profit_giveback-v1"]["title"])

    def test_t1_05_and_t1_06_loss_limit_125_unverified_isolation_and_mixed_time_evidence(self):
        # T1-05a: Historical LOSS_LIMIT_125_PER_CONTRACT without diagnostics JSON uses ent+1.25 (1.85), NOT 2*ent (1.20)
        b_125_norm, m_125_norm = drr.classify_loss_reflection(
            "spx_vertical",
            {"close_reason": "LOSS_LIMIT_125_PER_CONTRACT", "entry_price": 0.60, "exit_price": 1.88, "pnl_usd": -132.0},
        )
        self.assertEqual(b_125_norm, "DIRECTION_WRONG")
        self.assertIn("1.85", m_125_norm)

        # T1-05b: True large excess above 1.85 still flags EXECUTION_SLIPPAGE
        b_125_slip, _ = drr.classify_loss_reflection(
            "spx_vertical",
            {"close_reason": "LOSS_LIMIT_125_PER_CONTRACT", "entry_price": 0.60, "exit_price": 2.40, "pnl_usd": -184.0},
        )
        self.assertEqual(b_125_slip, "EXECUTION_SLIPPAGE")

        # T1-05c: UNVERIFIED losses stay in overall total_pnl_usd/count but are EXCLUDED from loss_buckets
        metrics = drr.compute_engine_metrics([
            {"engine": "spx_vertical", "closed_date_et": "2026-12-10", "close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "pnl_usd": -150.0, "fees_usd": 4.0},
            {"engine": "spx_vertical", "closed_date_et": "2026-12-11", "close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "pnl_usd": -140.0, "fees_usd": 4.0},
            {"engine": "spx_vertical", "closed_date_et": "2026-12-12", "close_reason": "LOSS_LIMIT_1X_CLEAN_MID", "pnl_usd": -160.0, "fees_usd": 4.0},
        ])
        self.assertEqual(metrics["losses"], 3)
        self.assertEqual(metrics["total_pnl_usd"], -450.0)
        self.assertEqual(metrics["loss_buckets"], {})
        self.assertEqual(metrics["unverified_losses"]["count"], 3)

        # T1-06: Mixed-time knowledge point (09:31 noise + 15:30 VWAP rule) + .txt attachment for 09:50 trade
        # must bind to 15:30 POST_TRADE and reject non-image attachment!
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "hub"
            att_dir = hub / "raw" / "images" / "2026-12-11"
            att_dir.mkdir(parents=True, exist_ok=True)
            (att_dir / "note.txt").write_text("not an image", encoding="utf-8")
            day_dist = {
                "date_et": "2026-12-11",
                "knowledge_points": [
                    {
                        "id": "kp_mix",
                        "title": "混合时段 VWAP 总结",
                        "tickers": ["SPX"],
                        "summary": "日内 VWAP 均值回归约束",
                        "raw_quotes": [
                            {"et_hhmm": "09:31", "text": "开盘了先观察盘口"},
                            {"et_hhmm": "15:30", "text": "复盘看 VWAP 均值回归不宜接飞刀"},
                        ],
                        "local_images": ["raw/images/2026-12-11/note.txt"],
                    },
                    {
                        "id": "kp_same_min",
                        "title": "同分钟测试 VWAP",
                        "tickers": ["SPX"],
                        "summary": "VWAP 均值回归",
                        "raw_quotes": [{"et_hhmm": "09:50", "text": "VWAP 均值回归"}],
                    },
                ],
            }
            refls = [
                {"engine": "pulse_t3", "trade_id": "t_0950", "ticker": "SPX", "session_date_et": "2026-12-11", "opened_at_et": "09:50", "pnl_usd": -80.0, "loss_bucket": "BAD_REGIME_ENTRY"},
                {"engine": "pulse_t3", "trade_id": "t_overnight", "ticker": "SPX", "session_date_et": "2026-12-10", "opened_at_et": "15:45", "pnl_usd": -90.0, "loss_bucket": "BAD_REGIME_ENTRY"},
            ]
            matches = drr.cross_match_junkman(day_dist, refls, hub_dir=hub)
            m_mix = next(m for m in matches if m["trade_id"] == "t_0950" and m["kp_id"] == "kp_mix")
            self.assertEqual(m_mix["timing_relation"], "POST_TRADE")
            self.assertFalse(m_mix["has_image_evidence"])
            m_same = next(m for m in matches if m["trade_id"] == "t_0950" and m["kp_id"] == "kp_same_min")
            self.assertEqual(m_same["timing_relation"], "UNKNOWN_TIME")
            # Overnight trade opened 12-10 matched against 12-11 KP at 09:31 must be POST_TRADE
            m_overnight = next(m for m in matches if m["trade_id"] == "t_overnight" and m["kp_id"] == "kp_same_min")
            self.assertEqual(m_overnight["timing_relation"], "POST_TRADE")

    def test_u1_05_distiller_roundtrip_preserves_quote_timestamps_and_blocks_late_image(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "hub"
            jd.seed_knowledge_hub(hub)
            img_dir = hub / "raw" / "images" / "2026-12-01"
            img_dir.mkdir(parents=True, exist_ok=True)
            img_rel = "raw/images/2026-12-01/late_or_pre.png"
            (hub / img_rel).write_bytes(b"\x89PNG\r\n\x1a\nFAKEPNG")

            ext = Path(tmp) / "d1201.json"
            ext.write_text(json.dumps({
                "date_et": "2026-12-01",
                "title": "2026-12-01｜U1-05端到端时间保留",
                "one_line_summary": "测试混合时间戳",
                "knowledge_points": [
                    {
                        "id": "kp_iso_mix",
                        "title": "早盘与盘后VWAP对比",
                        "tickers": ["SPX"],
                        "summary": "VWAP 均值回归约束",
                        "raw_quotes": [
                            {"et_hhmm": "09:31", "text": "开盘了先看量"},
                            {"timestamp": "2026-12-01T15:30:00-05:00", "text": "VWAP 均值回归别逆势接飞刀"},
                        ],
                        "local_images": [img_rel],
                    },
                    {
                        "id": "kp_no_ts",
                        "title": "缺时间规则",
                        "tickers": ["SPX"],
                        "summary": "VWAP 均值回归",
                        "raw_quotes": [
                            {"et_hhmm": "09:31", "text": "开盘先等等"},
                            {"text": "VWAP 均值回归不要追单"},
                        ],
                    },
                ],
            }, ensure_ascii=False), encoding="utf-8")
            saved = jd.apply_distillation_file(hub, ext)
            saved_q1 = saved["knowledge_points"][0]["raw_quotes"][1]
            self.assertEqual(saved_q1["et_hhmm"], "15:30")
            self.assertEqual(saved_q1["timestamp"], "2026-12-01T15:30:00-05:00")

            matches = drr.cross_match_junkman(
                saved,
                [{"engine": "pulse_t3", "trade_id": "t_0950", "ticker": "SPX", "session_date_et": "2026-12-01", "opened_at_et": "09:50", "pnl_usd": -80.0, "loss_bucket": "BAD_REGIME_ENTRY"}],
                hub_dir=hub,
            )
            m_iso = next(m for m in matches if m["kp_id"] == "kp_iso_mix")
            self.assertEqual(m_iso["timing_relation"], "POST_TRADE")
            self.assertFalse(m_iso["has_image_evidence"])

            m_missing = next(m for m in matches if m["kp_id"] == "kp_no_ts")
            self.assertEqual(m_missing["timing_relation"], "UNKNOWN_TIME")

    def test_u1_04_spx_loss_limit_125_parity_with_and_without_diagnostics(self):
        # LOSS_LIMIT_125_PER_CONTRACT threshold is already executable-debit (+1.25 above entry_price);
        # classification must NOT add a phantom +0.10 when exit_diagnostics is absent or present.
        base = {
            "close_reason": "LOSS_LIMIT_125_PER_CONTRACT",
            "entry_price": 0.60,
            "pnl_usd": -165.0,
        }
        slip_with_diag = drr.classify_loss_reflection(
            "spx_vertical",
            {**base, "exit_price": 2.25, "exit_diagnostics": {"loss_threshold": 1.85}},
        )
        slip_no_diag = drr.classify_loss_reflection(
            "spx_vertical",
            {**base, "exit_price": 2.25},
        )
        self.assertEqual(slip_with_diag[0], "EXECUTION_SLIPPAGE")
        self.assertEqual(slip_no_diag[0], "EXECUTION_SLIPPAGE")

        dir_with_diag = drr.classify_loss_reflection(
            "spx_vertical",
            {**base, "exit_price": 2.19, "pnl_usd": -159.0, "exit_diagnostics": {"loss_threshold": 1.85}},
        )
        dir_no_diag = drr.classify_loss_reflection(
            "spx_vertical",
            {**base, "exit_price": 2.19, "pnl_usd": -159.0},
        )
        self.assertEqual(dir_with_diag[0], "DIRECTION_WRONG")
        self.assertEqual(dir_no_diag[0], "DIRECTION_WRONG")


if __name__ == "__main__":
    unittest.main()
