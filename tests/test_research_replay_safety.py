"""Offline archive, transport, and replay regressions for the 2026-12-13 follow-up."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

from nightwatch_client import NightwatchClient
from nightwatch_stream import NightwatchStreamManager, compute_ws_dual_leg_freshness
import research_archive as ra
import research_backfill as rb
import spx_backtest as sb
from spx_pulse_desk import open_strategy_contracts, recent_exit_contracts
from tests.test_spx_backtest import _build_call_candidate_session

DAY = "2026-12-04"
T = datetime(2026, 12, 4, 15, 50, tzinfo=timezone.utc)
SHORT = "SPXW261204C07335000"
LONG = "SPXW261204C07340000"


def quote(symbol, when=T):
    return {"contract_symbol": symbol, "requested_at": when.isoformat(),
            "quoted_at": (when - timedelta(milliseconds=22)).isoformat(), "bid_usd": 2, "ask_usd": 2.1}


class ResearchSafetyTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.directory = self.root / "state/research"
        self.arch = ra.ResearchArchive(self.directory)
        self.addCleanup(self.arch.close)
        self.cp = rb.BackfillCheckpointStore(self.directory / "backfill_state.sqlite3")
        self.addCleanup(self.cp.close)
        self.api = Mock()
        self.api.discover.return_value = {"data": {"quota": {"monthly_remaining": 70000},
                                                  "capabilities": ["options.contract_at_time", "flow.trades"]}}

    def test_exact_pit_and_strict_legacy_receipt(self):
        row = quote(SHORT)
        self.arch.append_record(dict(record_key="legacy", dataset="spx_option_pit_quote",
                                    session_date_et=DAY, ticker=SHORT, event_at_utc=T.isoformat(),
                                    received_at_utc="2026-12-13T00:00:00Z", payload={"data": row}))
        store = sb.load_session_quotes(self.arch, DAY)
        for delta in [-60000, -1, 0, 1]:
            got = store.lookup([SHORT], T + timedelta(milliseconds=delta))["data"]["quotes"]
            self.assertEqual(len(got), int(delta == 0))
        for changes in ({"requested_at": None}, {"quoted_at": (T + timedelta(milliseconds=1)).isoformat()},
                        {"contract_symbol": LONG}, {"requested_at": (T + timedelta(milliseconds=1)).isoformat()}):
            self.assertIsNone(sb.parse_contract_at_time_quote({**row, **changes},
                              expected_symbol=SHORT, expected_requested_at=T.isoformat()))
        path = self.root / "empty.json"
        path.write_text(json.dumps({"passed_candidates": [], "candidates": [{"session_date_et": DAY}]}))
        self.assertEqual(sb.plan_exit_quote_backfill(self.directory, path)["exit_queries"], [])

    def test_legacy_candidate_requires_verified_receipt_and_leg_timestamps(self):
        spread = dict(root="SPXW", right="C", short_strike=7335, long_strike=7340,
                      short_quoted_at=T.isoformat(), long_quoted_at=T.isoformat(),
                      short_bid=4, short_ask=4.2, long_bid=2.2, long_ask=2.3)
        self.arch.append_record(dict(record_key="candidate", dataset="spx_candidate_quote",
                                ticker="SPX", session_date_et=DAY, event_at_utc=T.isoformat(),
                                received_at_utc=(T + timedelta(seconds=2)).isoformat(),
                                metadata={"received_at_known": True}, payload=spread))
        store = sb.load_session_quotes(self.arch, DAY)
        self.assertEqual(store.lookup([SHORT, LONG], T)["data"]["quotes"], [])
        self.assertEqual(len(store.lookup([SHORT, LONG], T + timedelta(seconds=2))["data"]["quotes"]), 2)

    def test_delayed_live_bars_and_revisions(self):
        bars = [{"end_at": T.isoformat(), "received_at_utc": (T + timedelta(seconds=i)).isoformat(),
                 "close": i} for i in (15, 7)]
        for delta, expected in [(0, []), (8, [7]), (20, [15])]:
            visible, _ = sb.build_causal_5m_bars(as_of=T + timedelta(seconds=delta),
                                                 session_date_et=DAY, bars_5m_cache=bars)
            self.assertEqual([b["close"] for b in visible], expected)

    def test_freeze_on_first_missing_exit_and_single_delay(self):
        snaps, bars, marks, *_ = _build_call_candidate_session()
        sig = sb.run_spx_pass1_signals(session_date_et=DAY, snapshots=snaps, bars_1m=bars)["required_quote_specs"][0]
        at = datetime.fromisoformat(sig["decision_now_utc"])
        store = sb.OfflineQuoteStore()
        store.add_quote(contract_symbol=sig["short_symbol"], quoted_at=at, bid_usd=3, ask_usd=3.1)
        store.add_quote(contract_symbol=sig["long_symbol"], quoted_at=at, bid_usd=1.3, ask_usd=1.4)
        ticks = [{"at": (at + timedelta(minutes=1)).isoformat(), "spot_usd": 7333,
                  "received_at_utc": (at + timedelta(seconds=67)).isoformat()}]
        sessions = {DAY: dict(snapshots=snaps, bars_1m=bars, spot_ticks_1m=ticks, quote_store=store),
                    "2026-12-07": {}}
        result = sb.run_spx_backtest(sessions=sessions, root_dir=self.root, isolated_book_path=self.root/"bt.db",
                                     delay_seconds_list=(0, 3))
        for delay in (0, 3):
            path = result["by_delay"][f"delay_{delay}s"]
            run = path["sessions"][DAY]["pass2"]
            self.assertEqual(run["decisions"][0]["at"], (at + timedelta(seconds=delay)).isoformat())
            self.assertEqual(run["decisions"][0]["type"], "SHADOW_OPEN")
            self.assertIsNone(run["decisions"][-1]["spot_usd"])
            self.assertEqual(len(run["incremental_quote_plan"]), 1)
            self.assertEqual(path["blocked_dates"], ["2026-12-07"])
            self.assertEqual(path["aggregate_summary"]["unresolved_open_count"], 1)

    def test_negative_exit_debit_is_unresolved_without_paid_missing_legs(self):
        snaps, bars, *_ = _build_call_candidate_session()
        sig = sb.run_spx_pass1_signals(session_date_et=DAY, snapshots=snaps, bars_1m=bars)["required_quote_specs"][0]
        at = datetime.fromisoformat(sig["decision_now_utc"])
        mark = at.replace(second=0, microsecond=0) + timedelta(minutes=1)
        store = sb.OfflineQuoteStore()
        for dt, sbid, lbid in [(at, 3, 1.3), (mark, .95, 1.3)]:
            store.add_quote(contract_symbol=sig["short_symbol"], quoted_at=dt, bid_usd=sbid, ask_usd=sbid+.1)
            store.add_quote(contract_symbol=sig["long_symbol"], quoted_at=dt, bid_usd=lbid, ask_usd=lbid+.1)
        sessions = {DAY: dict(snapshots=snaps, bars_1m=bars, spot_ticks_1m=[], quote_store=store)}
        result = sb.run_spx_backtest(sessions=sessions, root_dir=self.root, isolated_book_path=self.root/"bt.db",
                                     delay_seconds_list=(0,))
        path = result["by_delay"]["delay_0s"]
        self.assertEqual(path["aggregate_summary"]["unresolved_open_count"], 1)
        gap = path["sessions"][DAY]["pass2"]["incremental_quote_plan"][0]
        self.assertEqual(gap["missing_symbols"], [])
        self.assertIn("unverified closing debit", gap["reason"])

    def test_claim_timeout_recovery_and_atomic_confirmation(self):
        other = rb.BackfillCheckpointStore(self.cp.db_path)
        self.addCleanup(other.close)
        claim = dict(bucket="SPX", task_key="X", units=1, monthly_remaining_snapshot=70000, policy=rb.BudgetPolicy())
        entry = self.cp.reserve_units_atomic(run_id="a", **claim)["entry_id"]
        self.assertFalse(other.reserve_units_atomic(run_id="b", **claim)["reserved"])
        with patch.object(self.cp, "_write_page", side_effect=sqlite3.OperationalError):
            with self.assertRaises(sqlite3.OperationalError):
                self.cp.confirm_reservation(entry, page={"task_key": "X"})
        self.assertEqual(self.cp.open_reserved_total(), 1)
        self.api.option_contract_at_time.side_effect = TimeoutError
        cand = [{"decision_now_utc": T.isoformat(), "short_symbol": SHORT}]
        with self.assertRaises(TimeoutError):
            rb.execute_spx_pass2_entry_screen(self.api, self.arch, self.cp, cand, execute=True)
        paused = rb.execute_spx_pass2_entry_screen(self.api, self.arch, other, cand, execute=True)
        self.assertEqual(paused["status"], "PAUSED_TASK_CLAIMED")
        key = f"spx_pit_entry:{DAY}:10:50:00:{SHORT}"
        self.arch.append_record(dict(record_key=key, dataset="spx_option_pit_quote", session_date_et=DAY,
                                    ticker=SHORT, event_at_utc=T.isoformat(), payload={"data": quote(SHORT)}))
        rb.execute_spx_pass2_entry_screen(self.api, self.arch, other, cand, execute=True)
        self.assertEqual(other.get_page(key, 0)["status"], "COMPLETED")
        self.api.option_contract_at_time.assert_called_once()

    def test_explicit_denial_and_absent_capabilities(self):
        for flags in ({}, {"capabilities_detail": {"flow.trades": False}, "capabilities": ["flow.flow_trades"]}):
            self.api.discover.return_value = {"data": {"quota": {"monthly_remaining": 70000}, **flags}}
            runner = rb.BackfillRunner(self.api, self.arch, self.cp)
            with self.assertRaises(rb.BackfillPermissionError):
                runner.preflight_discover(execute=True, required_commands=["flow.flow_trades"])

    def test_resume_after_page_limit(self):
        runner = rb.BackfillRunner(self.api, self.arch, self.cp)
        get = Mock(side_effect=[{"data": [], "_meta": {"next_cursor": "next"}}, {"data": []}])
        for status in ("MAX_PAGES_REACHED", "COMPLETED", "COMPLETED_FROM_CHECKPOINT"):
            result = runner.run_paginated_task(execute=True, task_key="pages", bucket="FLOW", ticker="FLOW",
                session_date_et=DAY, dataset="flow_trades_history", fetch_page=get, make_record=Mock(),
                max_pages=1, estimated_units_per_page=1, required_command="flow.flow_trades")
            self.assertEqual(result["status"], status)
        self.assertEqual([c.args[0] for c in get.call_args_list], [None, "next"])

    def test_flow_occurrence_and_quarantine(self):
        store = rb.FlowVersionStore(self.directory / "flow.db")
        self.addCleanup(store.close)
        row = {"aggregate_id": "a", "contract_symbol": SHORT, "premium_usd": 310000}
        self.api.flow_trades.return_value = {"data": [dict(row, occurred_at="2026-12-04T19:35:25.014Z"),
                                                     dict(row, aggregate_id="b"),
                                                     dict(row, aggregate_id="c", occurredAt="2026-12-05T18:00:00Z")]}
        result = rb.execute_flow_history_backfill(self.api, self.arch, self.cp, store,
                                                   start_date=DAY, end_date=DAY, execute=True)
        self.assertEqual(result["status"], "PARTIAL")
        self.assertEqual(self.api.flow_trades.call_args.args[0]["session_date"], DAY)
        self.assertEqual(len(self.arch.read_latest_records(dataset="flow_quarantine")), 2)
        event, = self.arch.read_latest_records(dataset="flow_trades_history")
        self.assertEqual(event["event_at_utc"], "2026-12-04T19:35:25.014000+00:00")
        self.assertFalse(event["metadata"]["visibility_known"])

    def test_preview_calendar_disjoint_gaps_and_corruption(self):
        def plan(day):
            return rb.plan_backfill(day, day, monthly_remaining=None, local_root=self.root)
        for ds, expected in [(DAY, (70, 450)), ("2026-11-27", (40, 300))]:
            engines = plan(ds)["phase2_engines"]
            self.assertEqual((engines["PULSE"]["estimated_units"], engines["GEX"]["estimated_sample_15_calc"]), expected)
        self.arch.append_records([dict(record_key=t, dataset="spx_heatmap_5m_history", session_date_et=DAY,
                                       ticker="SPX", event_at_utc=t, payload={"minute_at": t})
                                  for i, t in enumerate(sb._expected_spx_window_buckets(DAY)) if i not in (2, 4, 6)])
        self.assertEqual(plan(DAY)["incremental_remaining_cost"]["spx_pass1_heatmap_gap_units"], 30)
        path = self.directory / self.arch.conn.execute("SELECT rel_path FROM shards LIMIT 1").fetchone()[0]
        path.write_bytes(b"damaged")
        inc = plan(DAY)["incremental_remaining_cost"]
        self.assertEqual((inc["missing_shard_files"], inc["spx_pass1_heatmap_gap_units"]), (1, 20))

    def test_archive_failure_isolated_and_gap_retried(self):
        with patch.object(ra, "ResearchArchive", side_effect=sqlite3.OperationalError):
            self.assertEqual(ra.create_engine_archive_tap("test"), (None, None))
        tap = ra.AsyncArchiveTap(self.arch)
        try:
            with patch.object(self.arch, "append_records", side_effect=OSError), \
                 patch.object(self.arch, "record_gap", side_effect=sqlite3.OperationalError):
                tap.tap_record(record_key="x", dataset="sample", session_date_et=DAY,
                               ticker="SPX", event_at_utc=T.isoformat(), payload={})
                tap.tap_decision(audit_id="ok", engine="spx", session_date_et=DAY,
                                 ticker="SPX", decided_at_utc=T.isoformat(), status="OK", payload={})
                self.assertFalse(tap.flush())
            self.assertTrue(tap.flush())
            self.assertEqual(self.arch.conn.execute("SELECT gap_kind FROM archive_gaps").fetchone()[0], "WRITE_FAILED")
            self.assertEqual(self.arch.conn.execute("SELECT audit_id FROM decision_audit").fetchone()[0], "ok")
        finally:
            tap.close()

    def test_exit_watch_from_local_books_expires(self):
        db = sqlite3.connect(self.root / "gex_buyer_book.sqlite3")
        self.addCleanup(db.close)
        with db:
            db.execute("CREATE TABLE positions(session_date_et,status,contract_symbol,closed_at)")
            for symbol, stamp in ((SHORT,T.isoformat()),(LONG,(T+timedelta(hours=1)).isoformat()),
                                  ("invalid",T.isoformat()),(LONG,T.replace(tzinfo=None).isoformat())):
                db.execute("INSERT INTO positions VALUES(?,?,?,?)",(DAY,"CLOSED",symbol,stamp))
        self.assertEqual(recent_exit_contracts(self.root,now=T),{SHORT})
        self.assertEqual(recent_exit_contracts(self.root,now=T+timedelta(seconds=1815)),{SHORT})
        self.assertFalse(recent_exit_contracts(self.root,now=T+timedelta(seconds=1816)))
        self.assertFalse(recent_exit_contracts(self.root,now=T.replace(hour=21)))

    def test_exit_quotes_only_use_spare_slots_and_never_feed_signals(self):
        watch = {SHORT}
        held = set()
        tap = Mock()
        mgr = NightwatchStreamManager(api_key="fixture", session_date_et=DAY, on_index_price=Mock(),
              on_option_quote=Mock(), on_flow_trade=Mock(), on_tail_event=Mock(), archive_tap=tap,
              position_contracts=lambda: set(held), exit_contracts=lambda: set(watch))
        mgr._market_ws = Mock()
        mgr.refresh_position_contracts(reconnect=True)
        full = [str(i) for i in range(50)]
        mgr._sync_contracts(mgr._market_ws,full)
        self.assertEqual(mgr._subscribed_contracts,full)
        mgr._sync_contracts(mgr._market_ws,full[:-1])
        self.assertEqual(mgr._subscribed_contracts[-1],SHORT)
        mgr.pin_strategy_contracts([LONG])
        self.assertIn(LONG,mgr._subscribed_contracts)
        self.assertNotIn(SHORT,mgr._subscribed_contracts)
        mgr._sync_contracts(mgr._market_ws,[])
        for rid in list(mgr._pending):
            mgr._dispatch_message("market", {"type": "subscribed", "id": rid})
        msg = {"channel":"option-quotes","data":dict(quote(SHORT),quote_mode="live")}
        tap.reset_mock()
        mgr.on_tail_event.reset_mock()
        mgr._dispatch_message("market",msg,received_at=T)
        self.assertTrue(tap.tap_record.call_args.kwargs["metadata"]["exit_observation"])
        self.assertTrue(tap.tap_record.call_args.kwargs["payload"]["confirmed"])
        mgr.on_option_quote.assert_not_called()
        mgr.on_tail_event.assert_not_called()
        watch.clear()
        mgr.refresh_position_contracts()
        self.assertNotIn(SHORT,mgr._subscribed_contracts)
        mgr._dispatch_message("market",msg,received_at=T)
        mgr.on_option_quote.assert_not_called()
        held.add(SHORT)
        mgr.refresh_position_contracts()
        tap.set_position_contracts.assert_called_with({SHORT})
        mgr._dispatch_message("market",msg,received_at=T)
        mgr.on_option_quote.assert_called_once()

    def test_exit_coverage_requires_heartbeat_and_confirmed_live_bid(self):
        import strategy_lab as lab
        engine="gex_buyer"
        event=dict(engine=engine,day=DAY,closed_day=DAY,exit=T.isoformat(),key="g")
        row=dict(contract_symbol=SHORT)
        def coverage():
            with patch.object(lab,"load_books",return_value=([event],{"g":row})):
                return lab.exit_coverage(self.root/"state",DAY,now=T+timedelta(hours=1))["minutes"][engine]
        self.assertEqual(coverage()["1"],{"unknown_health":1})
        for n in (1,5,15,30):
            target=T+timedelta(minutes=n)
            self.arch.record_stream_health(recorded_at_utc=target.isoformat(),session_date_et=DAY,
                stream_kind="market_and_flow",status="market=CONNECTED|flow=CONNECTED",active_ticker="SPX")
            received=target+timedelta(seconds=1)
            payload=dict(quote(SHORT,received),confirmed=n!=5,quote_mode="live",is_busted=n==15)
            if n==30:
                payload["available_at"]=(received+timedelta(seconds=1)).isoformat()
            self.arch.append_record(dict(record_key=str(n),dataset="ws_option_quote",ticker=SHORT,
                session_date_et=DAY,event_at_utc=payload["quoted_at"],received_at_utc=received.isoformat(),
                payload=payload))
        self.assertEqual(coverage(),{"1":{"observed":1},"5":{"unconfirmed_or_delayed":1},
                                    "15":{"revision":1},"30":{"invalid_visibility":1}})

    def test_open_book_ws_switch_reconnect_close_and_invalid_quotes(self):
        db = sqlite3.connect(self.root / "shadow_book.sqlite3")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE positions(status,short_symbol,long_symbol)")
        db.execute("INSERT INTO positions VALUES('OPEN',?,?)", (SHORT, LONG))
        db.commit()
        tap = Mock()
        mgr = NightwatchStreamManager(api_key="fixture", session_date_et=DAY, on_index_price=Mock(),
              on_option_quote=Mock(), on_flow_trade=Mock(), archive_tap=tap,
              position_contracts=lambda: open_strategy_contracts(self.root))
        mgr._market_ws = Mock()
        mgr.refresh_position_contracts()
        mgr.switch_ticker("QQQ", DAY, 510)
        self.assertIn(SHORT, mgr._subscribed_contracts)
        mgr._subscribed_contracts.clear()
        mgr._pending.clear()
        mgr._market_ws = Mock()
        mgr.refresh_position_contracts(reconnect=True)
        mgr._sync_contracts(mgr._market_ws, [str(i) for i in range(220)])
        self.assertEqual(len(mgr._subscribed_contracts), 200)
        self.assertFalse(mgr._confirmed)
        for rid in list(mgr._pending):
            mgr._dispatch_message("market", {"type": "subscribed", "id": rid})
        self.assertIn(LONG, mgr._confirmed)
        db.execute("UPDATE positions SET status='CLOSED'")
        db.commit()
        mgr.refresh_position_contracts()
        self.assertNotIn(LONG, mgr._subscribed_contracts)
        tap.reset_mock()
        mgr._dispatch_message("market", {"channel": "option-quotes", "data": {"contract_symbol": SHORT}})
        tap.tap_record.assert_not_called()
        quotes = [dict(quote(s), quote_mode="live", received_at_utc=T.isoformat()) for s in (SHORT, LONG)]
        slots = [dict(decision_now_utc=T.isoformat(), short_symbol=SHORT, long_symbol=LONG)]
        self.assertEqual(compute_ws_dual_leg_freshness(quotes, slots)["estimated_rest_units_saved"], 2)
        quotes.append(dict(quotes[0], bid_usd=4))
        self.assertEqual(compute_ws_dual_leg_freshness(quotes, slots)["estimated_rest_units_saved"], 0)

    def test_volatility_cache_separates_same_day_pre_and_post(self):
        from spx_pulse_desk import PulseDeskService
        now = T.replace(hour=13)
        desk = PulseDeskService(db_path=self.root / "desk.sqlite3", now_fn=lambda: now)
        self.addCleanup(desk.store.close)
        cache = ra.LowFreqMetadataCache(self.directory / "vol.sqlite3")
        self.addCleanup(cache.close)
        desk.low_freq_cache = cache
        self.api.get.return_value = {"data": {"rank": 11}}
        self.assertEqual(desk.get_volatility(self.api, session_date_et=DAY)["iv_rank"]["rank"], 11)
        now = T.replace(hour=22)
        self.api.get.return_value = {"data": {"rank": 22}}
        self.assertEqual(desk.get_volatility(self.api, session_date_et=DAY)["iv_rank"]["rank"], 22)
        now = T
        self.assertEqual(desk.get_volatility(self.api, session_date_et=DAY)["iv_rank"]["rank"], 11)
        self.assertEqual(sum("iv-rank" in c.args[0] for c in self.api.get.call_args_list), 2)

    def test_rest_legs_recorded_and_replayable_only_after_receipt(self):
        client = NightwatchClient(key="fixture")
        tap = ra.AsyncArchiveTap(self.arch)
        client.archive_tap = tap
        try:
            client.get = Mock(return_value={"data": {"quotes": [quote(SHORT), quote(LONG)]}})
            with patch("nightwatch_client.datetime") as clock:
                clock.now.return_value = T
                client.option_quotes([SHORT, LONG])
        finally:
            tap.close()
        store = sb.load_session_quotes(self.arch, DAY)
        self.assertEqual(store.lookup([SHORT, LONG], T-timedelta(milliseconds=1))["data"]["quotes"], [])
        self.assertEqual(len(store.lookup([SHORT, LONG], T)["data"]["quotes"]), 2)
