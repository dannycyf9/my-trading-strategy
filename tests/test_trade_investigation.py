"""Unit tests for per-loss investigation, Flow O2/ICT separation, Pulse dual-clock & anti-hindsight."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock
from zoneinfo import ZoneInfo

from flow_monitor import FlowStockFeed, run_flow_mark_cycle
from flow_paper import FlowBook
from flow_strategy import FlowConfig, STRATEGY_VERSION, classify_gex_3d, execution_gate, normalize_flow_trade
from research_archive import AsyncArchiveTap, ResearchArchive
from tests.test_daily_trade_review import _create_empty_books
from tests.test_flow_engine import FakeFlowClient, _sample_flow_row, _sample_heatmap
from tests.test_flow_ict import BREAK, DISCOVER, SWEEP, response as ict_bars_response
from trade_investigation import investigate_session_snapshot
from trade_review_data import collect_session_snapshot, default_cutoff_for_session
from trade_review_render import build_discord_pages

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


class TradeInvestigationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state_dir = self.root / "state"
        self.state_dir.mkdir()
        _create_empty_books(self.state_dir)

    def test_flow_o2_versions_winners_losers_cost_only_and_broken_path(self):
        sess = "2026-12-14"
        t0 = datetime(2026, 12, 14, 10, 35, tzinfo=ET)
        cfg = FlowConfig()
        hm = _sample_heatmap(t0, spot=100.0, bucket_at=t0 - timedelta(minutes=10))
        gex = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=4, now_et=t0, cfg=cfg, expected_ticker="NVDA", session_date_et=sess)

        with closing(FlowBook(self.state_dir / "flow_book.sqlite3")) as book, \
                closing(ResearchArchive(self.state_dir / "research")) as archive:
            with closing(AsyncArchiveTap(archive)) as tap:
                # 1) Losing v2 giveback trade where O2 triggers (+20% peak -> +4% exit vs -20% hard stop)
                a1 = normalize_flow_trade(_sample_flow_row(t0, aggregate_id="agg-lose", contract_symbol="NVDA261218C00105000", avg_price_usd=10.0, premium_usd=250_000.0), t0)
                g1 = execution_gate(a1, {"bid_usd": 9.9, "ask_usd": 10.0, "quoted_at": t0.isoformat()}, t0, cfg)
                p1 = book.open_position(ledger="MAIN", alert=a1, gate=g1, gex=gex, quantity=1, now_et=t0)
                for m, (bid, ask) in enumerate([(12.0, 12.1), (10.3, 10.4), (7.8, 7.9), (7.5, 7.6)], 1):
                    mt = t0 + timedelta(minutes=m)
                    run_flow_mark_cycle(FakeFlowClient([], {a1.contract_symbol: {"contract_symbol": a1.contract_symbol, "bid_usd": bid, "ask_usd": ask, "quoted_at": mt.isoformat()}}), book, cfg, mt, archive_tap=tap)

                # 2) Winning v2 trade included in O2 sample (proves O2 doesn't only look at losers!)
                a2 = normalize_flow_trade(_sample_flow_row(t0, aggregate_id="agg-win", contract_symbol="AAPL261218C00200000", avg_price_usd=5.0, premium_usd=250_000.0), t0)
                g2 = execution_gate(a2, {"bid_usd": 4.9, "ask_usd": 5.0, "quoted_at": t0.isoformat()}, t0, cfg)
                p2 = book.open_position(ledger="MAIN", alert=a2, gate=g2, gex=gex, quantity=1, now_et=t0)
                for m, (bid, ask) in enumerate([(8.0, 8.1), (6.5, 6.6)], 1):
                    mt = t0 + timedelta(minutes=m)
                    run_flow_mark_cycle(FakeFlowClient([], {a2.contract_symbol: {"contract_symbol": a2.contract_symbol, "bid_usd": bid, "ask_usd": ask, "quoted_at": mt.isoformat()}}), book, cfg, mt, archive_tap=tap)

                # 3) Cost-only loser (buy 5.0, sell 5.0 -> gross 0, net -1.30), missing archive path
                a3 = normalize_flow_trade(_sample_flow_row(t0, aggregate_id="agg-cost", contract_symbol="PLTR261218C00050000", avg_price_usd=5.0, premium_usd=250_000.0), t0)
                g3 = execution_gate(a3, {"bid_usd": 4.9, "ask_usd": 5.0, "quoted_at": t0.isoformat()}, t0, cfg)
                p3 = book.open_position(ledger="MAIN", alert=a3, gate=g3, gex=gex, quantity=1, now_et=t0)
                book.close_position(p3["position_id"], exit_bid_usd=5.0, exit_reason="EOD_FLATTEN", now_et=t0 + timedelta(minutes=10), close_quote_at=(t0 + timedelta(minutes=10)).isoformat())

        cutoff = default_cutoff_for_session(sess)
        snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff)
        rep = investigate_session_snapshot(snap, state_dir=self.state_dir)

        fs = rep["counterfactuals"]["flow_o2_by_version"][STRATEGY_VERSION]
        self.assertEqual(fs["eligible_closed"], 3)
        self.assertEqual(fs["paired_count"], 2)
        self.assertEqual(fs["winners_paired"], 1)
        self.assertEqual(fs["losers_paired"], 1)
        self.assertEqual(fs["excluded_counts"].get("NO_MARK_PATH"), 1)

        t_cost = next(t for t in rep["trades"] if t["native_id"] == p3["position_id"])
        self.assertEqual(t_cost["investigation"]["primary_candidate"], "COST_ONLY")
        self.assertTrue(t_cost["investigation"]["loss_components"]["cost_only"])
        self.assertEqual(t_cost["investigation"]["avoidability"], "证据不足")
        self.assertEqual(t_cost["investigation"]["alternatives"][0]["excluded_reason"], "NO_MARK_PATH")

        t_lose = next(t for t in rep["trades"] if t["native_id"] == p1["position_id"])
        self.assertEqual(t_lose["investigation"]["primary_candidate"], "PROFIT_GIVEBACK")
        self.assertEqual(t_lose["investigation"]["avoidability"], "替代规则可避免")
        self.assertEqual(t_lose["investigation"]["alternatives"][0]["net_usd"], 28.70)

    def test_pulse_dual_clock_hindsight_rejection_and_spot_direction(self):
        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 13, 41, 4, tzinfo=ET)
        t_close = datetime(2026, 12, 14, 13, 42, 51, tzinfo=ET)
        sym = "SPXW261214P07040000"

        with closing(sqlite3.connect(self.state_dir / "pulse_t3_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, tier, tags_label, z_vwap,
                    expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                    opened_at, open_quote_at, peak_spot, peak_option_price, peak_roi_pct,
                    trailing_stop_level_pct, soft_stop_level_pct, closed_at, close_quote_at,
                    exit_spot, exit_option_price, realized_pnl_usd, fees_usd, close_reason,
                    decision_cot_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "PULSE-1", sess, "CLOSED", "SPX", "BEAR", "P", 3, "买卖翻空", -0.63,
                    sess, 7040.0, sym, 1, 7040.98, 9.70,
                    t_open.isoformat(), t_open.isoformat(), 7047.44, 9.70, 0.0,
                    -999.0, -22.0, t_close.isoformat(), t_close.isoformat(),
                    7047.44, 7.30, -242.0, 2.0, "INITIAL_STOP",
                    json.dumps({"5_review_reflection": "虚假CoT禁止当入场事实"}),
                ),
            )
            db.commit()

        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            cutoff = default_cutoff_for_session(sess)
            # 1) Valid quote at 13:42:10 ET showing 7.40/7.60 (<= 7.566 stop ref)
            q_breach = datetime(2026, 12, 14, 13, 42, 10, tzinfo=ET).astimezone(UTC)
            arch.append_record({
                "record_key": f"pulse_option_quote:{sym}:q1",
                "dataset": "pulse_option_quote",
                "session_date_et": sess,
                "ticker": sym,
                "event_at_utc": q_breach.isoformat(),
                "received_at_utc": q_breach.isoformat(),
                "payload": {"contract_symbol": sym, "quoted_at": q_breach.isoformat(), "bid_usd": 7.40, "ask_usd": 7.60, "bid_size": 10},
            })
            # 2) Post-cutoff future quote (received > 16:20 ET) & zero-bid / wide-spread quotes must be excluded!
            q_future = (cutoff + timedelta(minutes=5)).isoformat()
            arch.append_record({
                "record_key": f"pulse_option_quote:{sym}:q_future",
                "dataset": "pulse_option_quote",
                "session_date_et": sess,
                "ticker": sym,
                "event_at_utc": q_breach.isoformat(),
                "received_at_utc": q_future,
                "payload": {"contract_symbol": sym, "quoted_at": q_breach.isoformat(), "bid_usd": 88.75, "ask_usd": 89.25, "bid_size": 5},
            })
            arch.append_record({
                "record_key": f"pulse_option_quote:{sym}:q_wide",
                "dataset": "pulse_option_quote",
                "session_date_et": sess,
                "ticker": sym,
                "event_at_utc": (q_breach + timedelta(seconds=5)).isoformat(),
                "received_at_utc": (q_breach + timedelta(seconds=5)).isoformat(),
                "payload": {"contract_symbol": sym, "quoted_at": (q_breach + timedelta(seconds=5)).isoformat(), "bid_usd": 5.0, "ask_usd": 7.0, "bid_size": 1},
            })

        snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess))
        rep = investigate_session_snapshot(snap, state_dir=self.state_dir)
        t = rep["trades"][0]
        inv = t["investigation"]
        self.assertEqual(inv["primary_candidate"], "DIRECTION_WRONG")
        # Must never treat 5_review_reflection as verified entry fact and never assume earlier counterfactual PnL without evaluated_at
        self.assertEqual(inv["avoidability"], "证据不足")
        self.assertEqual(t["pulse_timeline"]["valid_quotes_count"], 1)
        self.assertEqual(t["pulse_timeline"]["bad_or_wide_quotes_count"], 1)
        self.assertNotIn("88.75", json.dumps(rep))
        self.assertNotIn("虚假CoT禁止当入场事实", json.dumps(inv["verified_facts"], ensure_ascii=False))

    def test_dtr06_pulse_holding_window_excludes_pre_entry_post_exit_and_stale_quotes(self):
        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 15, 30, 10, tzinfo=UTC)
        t_close = datetime(2026, 12, 14, 15, 30, 20, tzinfo=UTC)
        sym = "SPXW261214P07045000"
        with closing(sqlite3.connect(self.state_dir / "pulse_t3_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, tier, tags_label, z_vwap,
                    expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                    opened_at, open_quote_at, peak_spot, peak_option_price, peak_roi_pct,
                    trailing_stop_level_pct, soft_stop_level_pct, closed_at, close_quote_at,
                    exit_spot, exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("PULSE-WIN", sess, "CLOSED", "SPX", "BEAR", "P", 3, "T3", -0.4, sess, 7045.0, sym, 1,
                 7045.0, 10.0, t_open.isoformat(), t_open.isoformat(), 7042.0, 12.0, 20.0, 5.0, -22.0,
                 t_close.isoformat(), t_close.isoformat(), 7043.0, 11.0, 98.0, 2.0, "TRAILING_STOP"),
            )
            db.commit()

        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            quotes = [
                # 1) Pre-entry high bid (15:30:00 < 15:30:10) -> must NEVER enter holding stats!
                ("q_pre", t_open - timedelta(seconds=10), t_open - timedelta(seconds=10), 18.0, 18.2),
                # 2) Post-exit high bid (15:30:25 > 15:30:20) -> must NEVER enter holding stats!
                ("q_post", t_close + timedelta(seconds=5), t_close + timedelta(seconds=5), 19.0, 19.2),
                # 3) Delayed breach (quoted inside, received AFTER closed_at) -> must NEVER enter holding stats!
                ("q_delayed", t_open + timedelta(seconds=5), t_close + timedelta(seconds=5), 5.0, 5.2),
                # 4) Stale quote (received - quoted = 25s > 15s) -> rejected
                ("q_stale", t_open - timedelta(seconds=20), t_open + timedelta(seconds=5), 16.0, 16.2),
                # 5) Valid in-holding quote -> included cleanly
                ("q_in", t_open + timedelta(seconds=2), t_open + timedelta(seconds=3), 12.0, 12.2),
            ]
            for rk, q_dt, r_dt, bid, ask in quotes:
                arch.append_record({
                    "record_key": f"pulse_option_quote:{sym}:{rk}",
                    "dataset": "pulse_option_quote",
                    "session_date_et": sess,
                    "ticker": sym,
                    "event_at_utc": q_dt.isoformat(),
                    "received_at_utc": r_dt.isoformat(),
                    "payload": {"symbol": sym, "quoted_at": q_dt.isoformat(), "bid": bid, "ask": ask, "bid_size": 10},
                })

        rep = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        t = rep["trades"][0]
        pt = t["pulse_timeline"]
        self.assertEqual(pt["valid_quotes_count"], 1)
        self.assertEqual(pt["observed_peak_bid"], 12.0)
        self.assertEqual(pt["observed_min_bid"], 12.0)
        self.assertEqual(pt["earlier_higher_bid_observed"]["bid"], 12.0)
        self.assertIsNone(pt["first_stop_breach_observed"])

    def test_dtr07_corrupt_archive_missing_table_and_corrupt_shard_graceful_partial(self):
        sess = "2026-12-14"
        t0 = datetime(2026, 12, 14, 10, 0, tzinfo=ET)
        t1 = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        # Seed closed trades in SPX and Flow
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-RESIL", sess, "CLOSED", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0, 1.0, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 0.0, 96.0, "TP", 4.0),
            )
            db.commit()
        cfg = FlowConfig()
        hm = _sample_heatmap(t0, spot=100.0, bucket_at=t0 - timedelta(minutes=10))
        gex = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=4, now_et=t0, cfg=cfg, expected_ticker="NVDA", session_date_et=sess)
        with closing(FlowBook(self.state_dir / "flow_book.sqlite3")) as book:
            a1 = normalize_flow_trade(_sample_flow_row(t0, aggregate_id="agg-res", contract_symbol="NVDA261218C00105000", avg_price_usd=10.0, premium_usd=250_000.0), t0)
            g1 = execution_gate(a1, {"bid_usd": 9.9, "ask_usd": 10.0, "quoted_at": t0.isoformat()}, t0, cfg)
            p1 = book.open_position(ledger="MAIN", alert=a1, gate=g1, gex=gex, quantity=1, now_et=t0)
            book.close_position(p1["position_id"], exit_bid_usd=8.0, exit_reason="HARD_STOP_20PCT", now_et=t1, close_quote_at=t1.isoformat())

        rdir = self.state_dir / "research"
        idx = rdir / "index.sqlite3"
        # Subcase A: corrupt index.sqlite3 bytes
        rdir.mkdir(parents=True, exist_ok=True)
        idx.write_bytes(b"corrupted non-sqlite bytes")
        rep_a = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        self.assertEqual(rep_a["status"], "PARTIAL")
        self.assertEqual(rep_a["counts"]["closed_today"], 2)
        flow_t = next(t for t in rep_a["trades"] if t["engine"] == "flow")
        self.assertEqual(flow_t["investigation"]["alternatives"][0]["status"], "EXCLUDED")

        # Subcase B: valid sqlite missing records/shards table
        idx.unlink()
        with closing(sqlite3.connect(idx)) as db:
            db.execute("CREATE TABLE unrelated (x TEXT)")
            db.commit()
        rep_b = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        self.assertEqual(rep_b["status"], "PARTIAL")
        self.assertEqual(rep_b["counts"]["closed_today"], 2)

        # Subcase C: valid index pointing to corrupt .jsonl.gz shard
        idx.unlink()
        with closing(ResearchArchive(rdir)) as arch:
            arch.append_record({
                "record_key": "flow_exit_observation:badshard:1",
                "dataset": "flow_exit_observation",
                "session_date_et": sess,
                "ticker": "NVDA",
                "event_at_utc": t0.astimezone(UTC).isoformat(),
                "received_at_utc": t0.astimezone(UTC).isoformat(),
                "payload": {"position_id": p1["position_id"]},
            })
        for shard_file in (*rdir.rglob("*.jsonl.gz"), *rdir.rglob("*.jsonl.zst"), *rdir.rglob("*.parquet")):
            shard_file.write_bytes(b"not a valid shard")
        rep_c = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        self.assertEqual(rep_c["status"], "PARTIAL")
        self.assertEqual(rep_c["counts"]["closed_today"], 2)
        flow_tc = next(t for t in rep_c["trades"] if t["engine"] == "flow")
        self.assertEqual(flow_tc["investigation"]["alternatives"][0]["excluded_reason"], "CORRUPT_SHARD")

    def test_dtr09_flow_v2_ict_independent_loss_card_and_avoidability(self):
        from datetime import time as dtime
        sess = "2026-12-01"
        t_end = datetime(2026, 12, 1, 10, 30, tzinfo=ET)
        t_open = t_end - timedelta(minutes=10)
        t_seen = t_end + timedelta(seconds=25)
        cfg = FlowConfig()
        hm = _sample_heatmap(t_open, spot=100.0, bucket_at=t_open - timedelta(minutes=10))
        gex = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=17, now_et=t_open, cfg=cfg, expected_ticker="NVDA", session_date_et=sess)
        discover = DISCOVER

        with closing(FlowBook(self.state_dir / "flow_book.sqlite3")) as book, \
                closing(ResearchArchive(self.state_dir / "research")) as arch:
            book.ict_enabled = True
            with closing(AsyncArchiveTap(arch)) as tap:
                def _run_seq_trade(ticker: str, agg_id: str, sym: str, gex_obj, client, feed):
                    a = normalize_flow_trade(_sample_flow_row(t_open, ticker=ticker, aggregate_id=agg_id, contract_symbol=sym, avg_price_usd=5.0, premium_usd=250_000.0), t_open)
                    g = execution_gate(a, {"bid_usd": 4.95, "ask_usd": 5.0, "quoted_at": t_open.isoformat()}, t_open, cfg)
                    pos = book.open_position(ledger="MAIN", alert=a, gate=g, gex=gex_obj, quantity=1, now_et=t_open)
                    for idx_m in range(1, 14):
                        mt = t_open + idx_m * timedelta(minutes=1) + timedelta(seconds=25)
                        bid = 5.50 if idx_m <= 11 else 3.90
                        client.quotes_map = {sym: {"contract_symbol": sym, "quoted_at": mt.isoformat(), "bid_usd": bid, "ask_usd": bid + 0.05}}
                        run_flow_mark_cycle(client, book, cfg, mt, stock_feed=feed, archive_tap=tap)
                        feed.refresh(client, book.open_positions(), dtime(15, 40, 25), clock=lambda: mt)
                    return pos

                # Trade 1 (NVDA): O2 NO_TRIGGER (bid 5.50 < +15% peak 5.75), ICT TRIGGERED (SWEEP turns -111.30 -> +48.70)
                c1 = FakeFlowClient([], {})
                c1.stock_bars = Mock(return_value=ict_bars_response(SWEEP, end=t_end))
                f1 = FlowStockFeed(discover, book)
                p1 = _run_seq_trade("NVDA", "ict-win", "NVDA261218C00105000", gex, c1, f1)

                # Trade 2 (AAPL): QUOTA_GUARD (monthly_remaining below threshold)
                c2 = FakeFlowClient([], {})
                c2.monthly_remaining = 1000
                f2 = FlowStockFeed(discover, book)
                gex_aapl = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=17, now_et=t_open, cfg=cfg, expected_ticker="AAPL", session_date_et=sess)
                p2 = _run_seq_trade("AAPL", "ict-budget", "AAPL261218C00200000", gex_aapl, c2, f2)

                # Trade 3 (AMD): READY window with non-exhaustion bars -> READY_NO_SIGNAL
                c3 = FakeFlowClient([], {})
                up_bars = [[97, 99, 96, 98], [98, 100, 97, 99], [99, 101, 98, 100], [100, 103, 100, 102], [102, 105, 101, 104]]
                r_amd = ict_bars_response(up_bars, end=t_end)
                r_amd["data"]["ticker"] = "AMD"
                c3.stock_bars = Mock(return_value=r_amd)
                f3 = FlowStockFeed(discover, book)
                gex_amd = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=17, now_et=t_open, cfg=cfg, expected_ticker="AMD", session_date_et=sess)
                p3 = _run_seq_trade("AMD", "ict-nosig", "AMD261218C00150000", gex_amd, c3, f3)

        rep = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        t_win_ict = next(t for t in rep["trades"] if t["native_id"] == p1["position_id"])
        t_budget = next(t for t in rep["trades"] if t["native_id"] == p2["position_id"])
        t_nosig = next(t for t in rep["trades"] if t["native_id"] == p3["position_id"])

        self.assertEqual(t_win_ict["investigation"]["avoidability"], "替代规则可避免")
        ict_alt1 = next(a for a in t_win_ict["investigation"]["alternatives"] if a["rule_id"] == "flow-ict-exhaustion-v2")
        self.assertEqual(ict_alt1["status"], "TRIGGERED")
        self.assertGreater(ict_alt1["delta_usd"], 0.0)

        ict_alt2 = next(a for a in t_budget["investigation"]["alternatives"] if a["rule_id"] == "flow-ict-exhaustion-v2")
        self.assertEqual(ict_alt2["status"], "UNKNOWN_NO_VALID_OBSERVATION")
        self.assertEqual(ict_alt2["ict_sampling_status"], "QUOTA_GUARD")

        ict_alt3 = next(a for a in t_nosig["investigation"]["alternatives"] if a["rule_id"] == "flow-ict-exhaustion-v2")
        self.assertEqual(ict_alt3["status"], "NO_TRIGGER")
        self.assertEqual(ict_alt3["ict_sampling_status"], "READY_NO_SIGNAL")

        pages = build_discord_pages(rep, report_id=f"{sess}-r001")
        all_text = "\n".join(f["value"] for p in pages for f in p["payload"]["embeds"][0]["fields"])
        self.assertIn("READY_TRIGGERED", all_text)
        self.assertIn("QUOTA_GUARD", all_text)
        self.assertIn("有效无信号", all_text)


if __name__ == "__main__":
    unittest.main()
