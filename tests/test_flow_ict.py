"""Offline integration tests for technical exits and recycled MAIN capacity."""

from contextlib import closing
from dataclasses import replace
from datetime import datetime, time, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

import flow_monitor

from flow_ict import MINUTE, TruncatedWindow, _bearish, apply_exhaustion, stock_window
from flow_monitor import FlowStockFeed, flow_startup_status, run_flow_mark_cycle, publish_daily_report
from flow_o2_review import paired_report, replay_pair
from flow_paper import FlowBook, FlowBookError, ICT_DAILY_UNITS, ICT_REQUEST_UNITS
from flow_strategy import (ET, FlowConfig, LEGACY_STRATEGY_VERSION, STRATEGY_VERSION, classify_gex_3d, evaluate_flow_exit,
                           execution_gate, normalize_flow_trade)
from nightwatch_client import NightwatchError
from research_archive import AsyncArchiveTap, ResearchArchive
from tests.test_flow_engine import FakeFlowClient, _sample_flow_row, _sample_heatmap


END = datetime(2026, 12, 1, 10, 30, tzinfo=ET)
OPEN = END - 10 * MINUTE
SEEN = END + timedelta(seconds=25)
MARK = SEEN + MINUTE
DISCOVER = {"data": {"capabilities_detail": {"stocks.stocks_bars": {"available": True}}}}
RALLY = [[97, 99, 96, 98], [98, 101, 97, 100], [100, 103, 99, 102]]
SWEEP = RALLY + [[102, 105, 100, 101], [101, 102, 98, 99]]
BREAK = RALLY + [[102, 103, 98, 99], [99, 100, 95, 96]]


def response(pattern=SWEEP, end=END):
    bars = []
    for i in range(25):
        o, h, low, c = pattern[i // 5]
        stamp = (end - (25 - i) * MINUTE).astimezone(timezone.utc)
        bars.append(dict(bar_at=stamp.isoformat(), open_usd=o, high_usd=h, low_usd=low, close_usd=c))
    return {"data": {"ticker": "NVDA", "bars": bars}}


class FlowICTTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.book = FlowBook(self.root / "flow_book.sqlite3")
        self.addCleanup(self.book.close)
        self.cfg = FlowConfig()
        self.alert = normalize_flow_trade(_sample_flow_row(OPEN), OPEN)
        self.gate = execution_gate(self.alert, dict(bid_usd=4.95, ask_usd=5, quoted_at=OPEN.isoformat()), OPEN, self.cfg)
        self.gex = classify_gex_3d(_sample_heatmap(OPEN), right="C", strike=105, expiration="2026-12-18",
                                  dte=17, now_et=OPEN, cfg=self.cfg)
        self.window = stock_window(response(), "NVDA", SEEN, SEEN)

    def enter(self, i=0, now=OPEN, qty=1):
        alert = replace(self.alert, aggregate_id=f"agg-{i}", contract_symbol=f"NVDA261218C{105000+i*1000:08d}")
        return self.book.open_position(ledger="MAIN", alert=alert, gate=self.gate, gex=self.gex, quantity=qty, now_et=now)

    def decision(self, pos, bid=4.65, ask=4.70, *, window=None, now=MARK, quote=MARK):
        base = evaluate_flow_exit(pos, bid, now, self.cfg, ask_usd=ask)
        return apply_exhaustion(base, pos, window or self.window, now, quote, bid, ask, self.cfg)

    def test_both_directions_profit_loss_and_structure_without_sweep(self):
        pos = self.enter()
        for bid in (4.65, 6.1):
            for bars, pattern in [(SWEEP, "SWEEP"), (BREAK, "STRUCTURE")]:
                decision = self.decision(pos, bid, bid+.1, window=dict(self.window, bars_5m=bars))
                self.assertEqual(decision.reason, "ICT_BULL_EXHAUSTION_" + pattern)
                mirror = [[200-o, 200-low, 200-h, 200-c] for o, h, low, c in bars]
                w = dict(self.window, bars_5m=mirror)
                self.assertFalse(self.decision(pos, bid, bid+.1, window=w).should_exit)
                self.assertEqual(self.decision(dict(pos, right="P"), bid, bid+.1, window=w).reason,
                                 "ICT_BEAR_EXHAUSTION_" + pattern)
        noise = SWEEP[:-1] + [[101, 102, 98, 100]]
        self.assertFalse(self.decision(pos, window=dict(self.window, bars_5m=noise)).should_exit)

    def test_no_pre_entry_cross_ticker_stale_future_or_nonexecutable_signal(self):
        pos = self.enter()
        for kwargs in [dict(window=dict(self.window, ticker="AMD")), dict(quote=SEEN-timedelta(seconds=1)),
                       dict(quote=MARK+MINUTE), dict(quote=MARK-3*MINUTE), dict(now=END+5*MINUTE, quote=END+5*MINUTE),
                       dict(ask=None), dict(ask=4), dict(ask=6), dict(bid=0.1, ask=0.2)]:
            self.assertFalse(self.decision(pos, **kwargs).should_exit, kwargs)
        for d in (dict(opened_at=(OPEN+MINUTE).isoformat()), dict(ledger="F1_SHADOW")):
            self.assertFalse(self.decision(dict(pos, **d)).should_exit)

    def test_hard_risk_and_time_exits_win(self):
        pos = self.enter()
        self.assertEqual(self.decision(dict(pos, stop_hits=1), 3.95, 4.05).reason, "HARD_STOP_20PCT")
        self.assertEqual(self.decision(dict(pos, peak_bid_usd=8), 6.8, 6.9).reason, "TRAILING_STOP_20PP")
        self.assertEqual(self.decision(dict(pos, expiration="2026-12-02")).reason, "DTE_EXIT")
        self.assertEqual(self.decision(pos, now=END.replace(hour=15, minute=40)).reason, "EOD_FLATTEN")

    def test_window_exact_minutes_dst_and_incomplete_data(self):
        summer = datetime(2026, 7, 6, 9, 55, tzinfo=ET)
        raw = response(end=summer)
        raw["data"]["bars"].append(dict(raw["data"]["bars"][0], bar_at=summer.isoformat(), high_usd=999))
        self.assertEqual(stock_window(raw, "NVDA", summer, summer)["bars_5m"], SWEEP)
        for mutate in (lambda bars: bars.pop(), lambda bars: bars.append(bars[0]),
                       lambda bars: bars[0].update(complete=False), lambda bars: bars[0].update(high_usd=float("nan")),
                       lambda bars: bars[0].update(bar_at="2026-12-01T10:05:00"),
                       lambda bars: bars[0].update(available_at=MARK.isoformat())):
            body = response()
            mutate(body["data"]["bars"])
            with self.assertRaises(ValueError):
                stock_window(body, "NVDA", SEEN, SEEN)
        with self.assertRaises(ValueError):
            stock_window(response(), "AMD", SEEN, SEEN)
        with self.assertRaises(ValueError):
            stock_window(dict(response(), _meta={"stale": True}), "NVDA", SEEN, SEEN)

    def test_feed_discover_quota_failure_and_dedup(self):
        pos = self.enter()
        client = Mock(monthly_remaining=90000)
        def refresh(feed):
            feed.refresh(client, [pos, pos], time(15, 40, 25), clock=lambda: SEEN)
        refresh(FlowStockFeed({"data": {}}, self.book))
        feed = FlowStockFeed(DISCOVER, self.book)
        client.monthly_remaining = 15000
        refresh(feed)
        client.stock_bars.assert_not_called()
        self.assertEqual(feed.observation(pos, MARK)[0], "QUOTA_GUARD")
        feed = FlowStockFeed(DISCOVER, self.book)
        client.monthly_remaining = 90000
        client.stock_bars.side_effect = NightwatchError("busy", status_code=429)
        refresh(feed)
        refresh(feed)
        client.stock_bars.assert_called_once()
        self.assertEqual(client.stock_bars.call_args.kwargs["max_attempts"], 1)
        self.assertFalse(feed.windows)
        self.assertEqual(feed.status["NVDA"], "UNAVAILABLE")

    def test_permission_denied_does_not_stop_risk_management(self):
        pos = self.enter()
        sym = pos["contract_symbol"]
        client = FakeFlowClient([], {})
        client.stock_bars = Mock(side_effect=NightwatchError("denied", status_code=403))
        feed = FlowStockFeed(DISCOVER, self.book)
        feed.refresh(client, [pos], time(15, 40, 25), clock=lambda: SEEN)
        self.assertFalse(feed.enabled)
        for i, expected in enumerate((1, 0)):
            t = MARK + i*MINUTE
            client.quotes_map[sym] = dict(contract_symbol=sym, bid_usd=3.9, ask_usd=4, quoted_at=t.isoformat())
            out = run_flow_mark_cycle(client, self.book, self.cfg, t, stock_feed=feed)
            self.assertEqual(out["open_count"], expected)
        self.assertEqual(out["shadow_events"][0]["exit_reason"], "HARD_STOP_20PCT")

    def test_future_bid_does_not_increment_or_close(self):
        pos = self.enter()
        sym = pos["contract_symbol"]
        future = (MARK + timedelta(seconds=1)).isoformat()
        q = dict(contract_symbol=sym, bid_usd=3.9, ask_usd=4, quoted_at=future)
        out = run_flow_mark_cycle(FakeFlowClient([], {sym: q}), self.book, self.cfg, MARK)
        self.assertEqual(out["shadow_events"][0]["status"], "SHADOW_URGENT_REVIEW")
        self.assertEqual(self.book.open_positions()[0]["stop_hits"], 0)

    def test_full_book_stagger_and_window_expiry(self):
        pos = self.enter()
        rows = [dict(pos, ticker=t) for t in ("NVDA", "AAPL", "AMD", "QQQ", "SPY")]
        client = Mock(monthly_remaining=50000)
        def bars(ticker, *args, **kwargs):
            body = response()
            body["data"]["ticker"] = ticker
            return body
        client.stock_bars.side_effect = bars
        feed = FlowStockFeed(DISCOVER, self.book)
        for i in range(5):
            feed.refresh(client, rows, time(15, 40, 25), clock=lambda: SEEN + i*MINUTE)
            self.assertEqual(client.stock_bars.call_count, 2)
        self.assertEqual(set(feed.windows), {"NVDA", "AAPL"})
        self.assertEqual(feed.observation(pos, MARK + 3*MINUTE), ("EXPIRED", None))
        feed.refresh(client, rows, time(15, 40, 25), clock=lambda: SEEN + 5*MINUTE)
        self.assertFalse(feed.windows)
        self.assertEqual(feed.status["AAPL"], "ALREADY_SAMPLED")
        self.assertEqual(feed.status["AMD"], "QUOTA_GUARD")
        self.assertEqual([c.args[0] for c in client.stock_bars.call_args_list], ["NVDA", "AAPL"])

    def test_monitor_deferred_bid_fees_and_versioned_o2(self):
        self.book.ict_enabled = True
        pos = self.enter()
        sym = pos["contract_symbol"]
        client = FakeFlowClient([], {})
        client.stock_bars = Mock(return_value=response())
        feed = FlowStockFeed(DISCOVER, self.book)
        with closing(ResearchArchive(self.root / "research")) as archive:
            with closing(AsyncArchiveTap(archive)) as tap:
                for i in range(1, 14):
                    t = OPEN + i * MINUTE + timedelta(seconds=25)
                    bid = 4.65 if i <= 11 else 3.90
                    client.quotes_map[sym] = dict(contract_symbol=sym, quoted_at=t.isoformat(),
                                                   bid_usd=bid, ask_usd=bid+.05)
                    out = run_flow_mark_cycle(client, self.book, self.cfg, t, stock_feed=feed, archive_tap=tap)
                    if i < 13:
                        self.assertEqual(out["open_count"], 1)
                    feed.refresh(client, self.book.open_positions(), time(15, 40, 25), clock=lambda: t)
            client.stock_bars.assert_called_once()
            closed = out["shadow_events"][0]
            self.assertEqual(closed["exit_reason"], "HARD_STOP_20PCT")
            self.assertEqual(closed["net_pnl_usd"], -111.3)
            obs = archive.read_latest_records(dataset="flow_exit_observation")
            pair = replay_pair(closed, obs)
            self.assertEqual(pair["baseline"]["net_usd"], -111.3)
            self.assertEqual(pair["ict_shadow"]["net_usd"], -36.3)
            self.assertEqual(pair["ict_delta_usd"], 75)
            self.assertEqual(pair["ict_shadow"]["reason"], "ICT_BULL_EXHAUSTION_SWEEP")
            self.assertEqual(pair["ict_window_status"]["READY"], 1)
            self.assertEqual(pair["session_entry_seq"], 1)
            self.assertTrue(all(env["payload"]["ict_enabled"] for env in obs))
            bad = json.loads(json.dumps(obs))
            for env in bad:
                env["payload"]["stock_window"] = None
            with self.assertRaises(ValueError):
                replay_pair(closed, bad)
            for env in bad:
                env["metadata"]["schema"] = 1
                env["payload"]["strategy"] = LEGACY_STRATEGY_VERSION
                del env["payload"]["stock_window"]
            with self.assertRaises(ValueError):
                replay_pair(closed, bad)
        self.assertEqual(paired_report(self.root, MARK.isoformat())["closed_main"], 0)
        self.assertEqual(paired_report(self.root, t.isoformat())["paired"], 1)
        self.assertEqual(paired_report(self.root, t.isoformat(), legacy=True)["status"], "NO_SAMPLE")

    def test_sixth_and_later_allow_recycled_capital_without_duplicate(self):
        for i in range(8):
            pos = self.enter(i)
            self.book.close_position(pos["position_id"], exit_bid_usd=5, exit_reason="test", now_et=MARK)
        self.assertEqual(pos["position_id"], "FLOW-20261201-008")
        with self.assertRaisesRegex(FlowBookError, "同合约"):
            self.enter(0)
        with self.assertRaisesRegex(FlowBookError, "总资金"):
            self.enter(9, qty=15)

    def test_carry_loss_counts_on_exit_day_and_blocks_new_entries(self):
        tomorrow = OPEN + timedelta(days=1)
        pos = self.enter(qty=2)
        day = tomorrow.date().isoformat()
        self.assertEqual(self.book.summary(day)["main"]["open_count"], 1)
        self.book.close_position(pos["position_id"], exit_bid_usd=2.50, exit_reason="test", now_et=tomorrow)
        self.assertEqual(self.book.daily_realized_pnl(day), -502.6)
        self.assertEqual(self.book.summary(day)["main"]["net_pnl_usd"], -502.6)
        self.assertEqual(self.book.summary("2026-12-01")["main"]["net_pnl_usd"], 0)
        self.assertFalse(self.book.can_accept_any_new_position(day))
        with self.assertRaisesRegex(FlowBookError, "亏损达限"):
            self.enter(1, now=tomorrow)
        with self.book.db:
            self.book.db.execute("UPDATE positions SET closed_at='2026-12-03T00:05:00Z'")
        self.assertEqual(self.book.daily_realized_pnl(day), -502.6)
        with self.book.db:
            self.book.db.execute("UPDATE positions SET closed_at='bad'")
        self.assertFalse(self.book.can_accept_any_new_position(day))
        with self.assertRaisesRegex(FlowBookError, "平仓时间异常"):
            self.enter(1, now=tomorrow)

    def test_fic01_premarket_cursor_fails_closed_without_repolling(self):
        pos = self.enter()
        end = END.replace(hour=12)
        start = end.replace(hour=4, minute=0)
        rows = [dict(response()["data"]["bars"][0], bar_at=(start + i*MINUTE).isoformat())
                for i in range(500)]
        client = Mock(monthly_remaining=99000)
        client.stock_bars.return_value = {"data": {"bars": rows, "next_cursor": "p2"}}
        for offset in (0, 5):
            feed = FlowStockFeed(DISCOVER, self.book)
            feed.refresh(client, [pos], time(15, 40), clock=lambda: end + offset*MINUTE + timedelta(seconds=25))
            self.assertEqual(feed.status["NVDA"], "TRUNCATED")
            self.assertFalse(feed.windows)
        client.stock_bars.assert_called_once()
        params = client.stock_bars.call_args.args[1]
        self.assertEqual(params["from"], end.date().isoformat())
        self.assertEqual(params["to"], params["from"])
        self.assertEqual(int(params["limit"]), 500)
        with self.assertRaises(TruncatedWindow):
            stock_window({"data": {"bars": rows}}, "NVDA", end, end)
        for meta in (dict(next_cursor="more"), dict(total_bars=501), dict(has_more=True)):
            with self.assertRaises(TruncatedWindow):
                stock_window(dict(response(), _meta=meta), "NVDA", SEEN, SEEN)

    def test_fic01_daily_budget_survives_restart_missing_headers_and_timeouts(self):
        pos = self.enter()
        client = Mock(monthly_remaining=95000)
        client.stock_bars.side_effect = TimeoutError()
        count = ICT_DAILY_UNITS // ICT_REQUEST_UNITS
        for i in range(count + 1):
            with closing(FlowBook(self.root / "flow_book.sqlite3")) as book:
                feed = FlowStockFeed(DISCOVER, book)
                feed.refresh(client, [dict(pos, ticker=f"T{i}")], time(15, 40), clock=lambda: SEEN + 5*i*MINUTE)
        self.assertEqual(client.stock_bars.call_count, count)
        self.assertEqual(feed.status[f"T{count}"], "QUOTA_GUARD")
        self.assertFalse(self.book.reserve_ict(END, "OTHER"))
        self.assertTrue(self.book.reserve_ict(END + timedelta(days=1), "NVDA"))
        self.assertFalse(self.book.reserve_ict(END + timedelta(days=1), "NVDA"))

    def test_fic01_bad_request_stops_all_further_attempts(self):
        pos = self.enter()
        client = Mock(monthly_remaining=95000)
        client.stock_bars.side_effect = NightwatchError("bad bounds", status_code=400)
        for t in (SEEN, SEEN + 5*MINUTE):
            feed = FlowStockFeed(DISCOVER, self.book)
            feed.refresh(client, [pos], time(15, 40), clock=lambda: t)
            self.assertEqual(feed.status["NVDA"], "WINDOW_REJECTED")
        client.stock_bars.assert_called_once()

    def test_fic02_old_columns_migrate_twice_without_rewriting_positions(self):
        pos = self.enter()
        db = self.book.db
        with db:
            # Simulate an old schema without relying on SQLite DROP COLUMN support.
            columns = [r[1] for r in db.execute("PRAGMA table_info(positions)")
                       if r[1] not in ("strategy_version", "session_entry_seq", "ict_enabled")]
            db.execute("CREATE TABLE old_positions AS SELECT " + ",".join(columns) + " FROM positions")
            db.execute("DROP TABLE positions")
            db.execute("ALTER TABLE old_positions RENAME TO positions")
        for _ in range(2):
            with closing(FlowBook(self.root / "flow_book.sqlite3")) as book:
                old = book.open_positions()[0]
                self.assertEqual(old["position_id"], pos["position_id"])
                self.assertIsNone(old["strategy_version"])
                self.assertIsNone(old["session_entry_seq"])
                self.assertEqual(old["ict_enabled"], 0)
        self.book.close_position(pos["position_id"], exit_bid_usd=5, exit_reason="test", now_et=OPEN)
        new = self.enter(1)
        self.assertEqual(new["strategy_version"], STRATEGY_VERSION)
        self.assertEqual(new["session_entry_seq"], 2)

    def test_fic02_fic06_mixed_versions_invalid_close_and_daily_report(self):
        with closing(ResearchArchive(self.root / "research")) as archive:
            for i in (0, 1):
                pos = self.enter(i)
                sym = pos["contract_symbol"]
                tap = Mock()
                for j in (1, 2):
                    t = OPEN + j*MINUTE
                    q = dict(contract_symbol=sym, quoted_at=t.isoformat(), bid_usd=3.9, ask_usd=4)
                    run_flow_mark_cycle(FakeFlowClient([], {sym: q}), self.book, self.cfg, t, archive_tap=tap)
                    record = next(call.kwargs for call in tap.tap_record.call_args_list
                                  if call.kwargs["dataset"] == "flow_exit_observation")
                    tap.reset_mock()
                    payload = record["payload"]
                    self.assertFalse(payload["ict_enabled"])
                    self.assertEqual(payload["ict_window_status"], "DISABLED")
                    if not i:
                        record["metadata"]["schema"] = 1
                        payload["strategy"] = LEGACY_STRATEGY_VERSION
                        for k in ("stock_window", "ict_enabled", "ict_shadow_signal", "ict_window_status",
                                  "session_entry_seq"):
                            del payload[k]
                    archive.append_record(record)
                if not i:
                    with self.book.db:
                        self.book.db.execute("UPDATE positions SET strategy_version=?", (LEGACY_STRATEGY_VERSION,))
        for legacy in (False, True):
            report = paired_report(self.root, MARK.isoformat(), legacy=legacy)
            self.assertEqual((report["status"], report["closed_main"], report["paired"],
                              report["other_version_skipped"], report["excluded"]), ("PAIRED", 1, 1, 1, {}), report)
        deliver = Mock()
        publish_daily_report(self.book, OPEN.date().isoformat(), 99999, deliver_fn=deliver)
        self.assertIn("主账本 平仓1笔", deliver.call_args.args[0]["cumulative_summary"])
        bad = self.enter(2)
        self.book.close_position(bad["position_id"], exit_bid_usd=5, exit_reason="test", now_et=MARK)
        with self.book.db:
            self.book.db.execute("UPDATE positions SET closed_at='bad' WHERE position_id=?", (bad["position_id"],))
        report = paired_report(self.root, MARK.isoformat())
        self.assertEqual((report["status"], report["paired"], report["excluded"]), ("PARTIAL", 1, {"INVALID_CLOSED_AT": 1}))
        self.assertEqual(paired_report(self.root, MARK.isoformat(), legacy=True)["status"], "PAIRED")

    def test_fic03_loss_reduces_capital_in_transaction(self):
        pos = self.enter()
        self.book.close_position(pos["position_id"], exit_bid_usd=.213, exit_reason="test", now_et=OPEN)
        self.assertEqual(self.book.daily_realized_pnl("2026-12-01"), -480)
        # Available capital = $4,000 (5000 sleeve - 1000 reserve) - $480 realized loss = $3,520
        for i, tk in enumerate(("AAA", "BBB", "CCC")):
            alert = replace(self.alert, ticker=tk, aggregate_id=str(i), contract_symbol=tk+"261218C00105000")
            def add():
                return self.book.open_position(ledger="MAIN", alert=alert, gate=replace(self.gate, fill_ask_usd=14.9935),
                                               gex=self.gex, quantity=1, now_et=MARK)
            if i < 2:
                add()
            else:
                with self.assertRaisesRegex(FlowBookError, "总资金"):
                    add()
        self.assertEqual(self.book.deployed_capital_main(), 3000)
        self.assertIsNone(self.book.check_main_capacity("2026-12-01", "ZZZ", "C", "X", proposed_cost_usd=520))
        self.assertIsNotNone(self.book.check_main_capacity("2026-12-01", "ZZZ", "C", "X", proposed_cost_usd=520.01))

    def test_fic03_daily_fuse_and_ict_cooldown(self):
        t = OPEN.replace(minute=11)
        pos = self.enter(now=t-MINUTE)
        self.book.close_position(pos["position_id"], exit_bid_usd=5, exit_reason="ICT_BULL_EXHAUSTION_SWEEP", now_et=t)
        with self.assertRaisesRegex(FlowBookError, "ICT 同向冷却"):
            self.enter(5, now=t+2*MINUTE)
        self.assertIsNone(self.book.check_main_capacity("2026-12-01", "NVDA", "P", "other", now_et=t+2*MINUTE))
        for i in range(1, 10):
            pos = self.enter(i, now=t+20*MINUTE)
            self.assertEqual(pos["session_entry_seq"], i+1)
            self.book.close_position(pos["position_id"], exit_bid_usd=5, exit_reason="test", now_et=t+20*MINUTE)
        self.assertFalse(self.book.can_accept_any_new_position("2026-12-01"))
        with self.assertRaisesRegex(FlowBookError, "日开仓达限"):
            self.enter(10, now=t+21*MINUTE)

    def test_fic04_micro_sweep_and_micro_structure(self):
        tiny_sweep = [[100,100.10,99.95,100.02],[100.02,100.08,99.98,100.04],[100.04,100.09,100,100.06],
                      [100.06,100.11,100.05,100.09],[100.09,100.09,100.03,100.04]]
        tiny_break = [[100,100.02,99.99,100.01],[100.01,100.04,100.01,100.03],[100.03,100.06,100.02,100.05],
                      [100.05,100.05,100.03,100.04],[100.04,100.04,100,100]]
        for bars in (tiny_sweep, tiny_break):
            self.assertIsNone(_bearish(bars))
            self.assertIsNone(_bearish([(-o, -low, -h, -c) for o,h,low,c in bars]))
        self.assertEqual(_bearish(SWEEP), "SWEEP")
        self.assertEqual(_bearish(BREAK), "STRUCTURE")

    def test_fic05_expiry_and_once_per_window(self):
        pos = self.enter()
        self.assertFalse(self.decision(pos, now=END+timedelta(seconds=265), quote=END+timedelta(seconds=260)).should_exit)
        self.assertTrue(self.decision(pos, now=END+2*MINUTE, quote=MARK).should_exit)
        self.assertFalse(self.decision(pos, now=END+timedelta(seconds=121), quote=MARK).should_exit)
        self.assertFalse(self.decision(dict(pos, last_mark_quote_at=MARK.isoformat()),
                                       now=MARK+timedelta(seconds=5), quote=MARK+timedelta(seconds=5)).should_exit)

    def test_fic05_fic07_one_urgent_or_404_does_not_starve_healthy_symbol(self):
        pos = self.enter()
        bad = dict(pos, ticker="BAD", position_id="bad")
        client = Mock(monthly_remaining=99000)
        body = dict(response(), _meta=None)
        client.stock_bars.return_value = body
        feed = FlowStockFeed(DISCOVER, self.book)
        feed.refresh(client, [bad, pos], time(15, 40), urgent_ids={"bad"}, clock=lambda: SEEN)
        self.assertEqual(feed.observation(bad, MARK), ("URGENT_BLOCKED", None))
        self.assertEqual(feed.observation(pos, MARK)[0], "READY")
        client.stock_bars.assert_called_once()
        t = SEEN + 5*MINUTE
        # New session, with a fresh budget for the two-symbol 404 case.
        t += timedelta(days=1)
        client.stock_bars.side_effect = [NightwatchError("missing", status_code=404),
                                         response(end=END+5*MINUTE+timedelta(days=1))]
        for i in range(2):
            feed.refresh(client, [bad, pos], time(15, 40), clock=lambda: t + i*5*MINUTE)
            self.assertEqual(feed.status, {"BAD":"UNSUPPORTED", "NVDA":"READY" if not i else "ALREADY_SAMPLED"})
        self.assertEqual([call.args[0] for call in client.stock_bars.call_args_list], ["NVDA", "BAD", "NVDA"])

    def test_fic07_startup_and_no_permission_coverage(self):
        pos = self.enter()
        off = flow_startup_status(self.book, None, OPEN, 20000)
        self.assertIn("DISABLED", off["reason"])
        feed = FlowStockFeed({"data": {}}, self.book)
        self.assertEqual(feed.observation(pos, MARK)[0], "NO_PERMISSION")
        self.assertIn("ict_permitted=False", flow_startup_status(self.book, feed, OPEN, 20000)["reason"])
        feed = FlowStockFeed(DISCOVER, self.book)
        self.assertEqual(feed.observation(pos, OPEN)[0], "NOT_ELIGIBLE")
        self.book.close_position(pos["position_id"], exit_bid_usd=5, exit_reason="test", now_et=OPEN)
        with self.book.db:
            self.book.db.execute("UPDATE positions SET net_pnl_usd=-500")
        info = flow_startup_status(self.book, feed, OPEN, 20000)
        self.assertTrue(info["daily_loss_blocked"])
        self.assertIn("SHADOW_ONLY", info["reason"])
        self.assertIn("已阻断", info["reason"])

    def test_fic01_fic05_watch_default_off_then_single_missing_quote(self):
        pos = self.enter()
        alert = replace(self.alert, aggregate_id="bad", contract_symbol="BAD261218C00105000", ticker="BAD")
        self.book.open_position(ledger="MAIN", alert=alert, gate=self.gate, gex=self.gex, quantity=1, now_et=OPEN)
        client = Mock(monthly_remaining=98000)
        client.discover.return_value = {"data": {**DISCOVER["data"], "quota": {"monthly_remaining": 98000},
                                                "user": {"access_scope": ["data-api:read"]}}}
        client.stock_bars.return_value = response()
        quotes = {pos["contract_symbol"]: dict(bid_usd=4.95, ask_usd=5, quoted_at=SEEN.isoformat())}
        for opts in ([], ["--no-ict-exit"], ["--ict-shadow-rest"]):
            tap = Mock()
            # Two real mark cycles at :25 and +85s. Stop before a third tick.
            with (patch.object(flow_monitor, "datetime") as dt,
                  patch.object(flow_monitor, "LOCK_PATH", self.root / "watch.lock"),
                  patch.object(flow_monitor, "NightwatchClient", return_value=client),
                  patch.object(flow_monitor, "FlowBook", side_effect=lambda **kw: FlowBook(self.root / "flow_book.sqlite3", **kw)),
                  patch.object(flow_monitor.ra, "create_engine_archive_tap", return_value=(None, tap)),
                  patch.object(flow_monitor, "_fetch_quotes_map", return_value=quotes),
                  patch.object(flow_monitor, "run_flow_scan_cycle", return_value={}),
                  patch.object(flow_monitor.wall_time, "sleep", side_effect=[None, None, StopIteration()]) as sleep,
                  patch("sys.argv", ["flow_monitor.py", "--watch", *opts]), patch("builtins.print")):
                dt.now.side_effect = lambda *_: SEEN if sleep.call_count <= 1 else MARK
                def qmap(*_):
                    quotes[pos["contract_symbol"]]["quoted_at"] = dt.now().isoformat()
                    return quotes
                flow_monitor._fetch_quotes_map.side_effect = qmap
                with self.assertRaises(StopIteration):
                    flow_monitor.main()
            marks = [call.kwargs["payload"] for call in tap.tap_record.call_args_list
                     if call.kwargs["dataset"] == "flow_exit_observation"]
            if opts == ["--ict-shadow-rest"]:
                client.stock_bars.assert_called_once()
                self.assertEqual(client.stock_bars.call_args.args[0], "NVDA")
                self.assertEqual(marks[-1]["ict_window_status"], "READY")
                self.assertTrue(marks[-1]["ict_enabled"])
            else:
                client.stock_bars.assert_not_called()
                self.assertEqual(marks[-1]["ict_window_status"], "DISABLED")
            with self.book.db:
                self.book.db.execute("UPDATE positions SET last_mark_quote_at=NULL")

    def test_fic01_complete_premarket_prefix_and_daily_restart_no_repoll(self):
        pos = self.enter()
        start = END.replace(hour=4, minute=0)
        body = response()
        body["data"]["bars"][:0] = [
            dict(body["data"]["bars"][0], bar_at=(start+i*MINUTE).isoformat())
            for i in range(int((END - 25*MINUTE - start) / MINUTE))]
        self.assertEqual(stock_window(body, "NVDA", SEEN, SEEN)["bars_5m"], SWEEP)
        client = Mock(monthly_remaining=98000)
        client.stock_bars.return_value = body
        for t in (SEEN, SEEN + 5*MINUTE):
            with closing(FlowBook(self.root / "flow_book.sqlite3")) as book:
                feed = FlowStockFeed(DISCOVER, book)
                feed.refresh(client, [pos], time(15, 40), clock=lambda: t)
                self.assertEqual(feed.status["NVDA"], "READY" if t == SEEN else "ALREADY_SAMPLED")
        client.stock_bars.assert_called_once()
        limit = client.stock_bars.call_args.args[1]["limit"]
        self.assertLessEqual((limit+19)//20, ICT_REQUEST_UNITS)

    def test_fic_r2_01_02_urgent_clears_window_immediate_reserve_and_startup_close(self):
        pos = self.enter()
        client = Mock(monthly_remaining=98000)
        client.stock_bars.return_value = response()
        feed = FlowStockFeed(DISCOVER, self.book)
        feed.refresh(client, [pos], time(15, 40), clock=lambda: SEEN)
        self.assertEqual(feed.observation(pos, MARK)[0], "READY")
        feed.refresh(client, [pos], time(15, 40), urgent_ids={pos["position_id"]}, clock=lambda: SEEN + timedelta(seconds=10))
        self.assertEqual(feed.observation(pos, MARK), ("URGENT_BLOCKED", None))
        self.assertEqual(feed.windows, {})

        # Concurrent SQLite writer holds immediate lock briefly; reserve_ict waits via busy_timeout cleanly.
        started = threading.Event()
        errors = []
        db_path = self.root / "flow_book.sqlite3"
        def hold_lock():
            conn = sqlite3.connect(db_path)
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("INSERT OR REPLACE INTO meta VALUES ('lock_probe', '1')")
                started.set()
                threading.Event().wait(0.05)
                conn.commit()
            except Exception as exc:
                errors.append(exc)
            finally:
                conn.close()
        t_writer = threading.Thread(target=hold_lock)
        t_writer.start()
        self.assertTrue(started.wait(2.0))
        self.assertTrue(self.book.reserve_ict(END + timedelta(days=2), "NVDA"))
        t_writer.join(timeout=2.0)
        self.assertEqual(errors, [])

        # Startup failure after FlowBook() still closes the opened FlowBook cleanly.
        opened_books = []
        def make_book(**kw):
            b = FlowBook(db_path, **kw)
            orig_close = b.close
            b._closed_count = 0
            def counted_close():
                b._closed_count += 1
                orig_close()
            b.close = counted_close
            opened_books.append(b)
            return b
        client.discover.return_value = {"data": {**DISCOVER["data"], "quota": {"monthly_remaining": 98000},
                                                "user": {"access_scope": ["data-api:read"]}}}
        with (patch.object(flow_monitor, "LOCK_PATH", self.root / "startup_fail.lock"),
              patch.object(flow_monitor, "NightwatchClient", return_value=client),
              patch.object(flow_monitor, "assert_discover", return_value=98000),
              patch.object(flow_monitor, "FlowBook", side_effect=make_book),
              patch.object(flow_monitor.ra, "create_engine_archive_tap", side_effect=FlowBookError("archive init failed")),
              patch("sys.argv", ["flow_monitor.py", "--once"]),
              patch("builtins.print")):
            rc = flow_monitor.main()
        self.assertEqual(rc, 2)
        self.assertEqual(len(opened_books), 1)
        self.assertEqual(opened_books[0]._closed_count, 1)
