"""Comprehensive regression, fault-injection, concurrency, and control tests for TD-016 / ADR-039."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import gzip
import json
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import compact_research_archive as cra
import ignition_replay
import lab_events as le
from nightwatch_stream import NightwatchStreamManager
import radar_review as rr
import research_archive as ra
import s_tier_review as st
import spx_backtest as sb
from spx_pulse_desk import PulseDeskService
from trade_review_data import ResearchIndexReader

UTC = timezone.utc
DAY = "2026-12-18"
T0 = datetime(2026, 12, 18, 15, 0, 0, tzinfo=UTC)
SYM = "SPXW261218C07400000"
SYM2 = "SPXW261218P07350000"


class _MemTap:
    def __init__(self, positions: set[str] | frozenset[str] = frozenset()) -> None:
        self.records: list[dict] = []
        self.coalesced: list[dict] = []
        self.anomalies: list[dict] = []
        self.closed_episodes: list[tuple[str, str, str]] = []
        self.position_contracts: frozenset[str] = frozenset(positions)
        self.protected_contracts: frozenset[str] = frozenset(positions)

    def set_position_contracts(self, contracts) -> None:
        self.position_contracts = frozenset(str(c).upper() for c in contracts)

    def set_protected_contracts(self, contracts) -> None:
        self.protected_contracts = frozenset(str(c).upper() for c in contracts)

    def add_protected_contracts(self, contracts) -> None:
        self.protected_contracts = self.protected_contracts | frozenset(str(c).upper() for c in contracts)

    def tap_record(self, **kw) -> bool:
        self.records.append(dict(
            record_key=kw["record_key"],
            dataset=kw["dataset"],
            session_date_et=kw["session_date_et"],
            ticker=kw["ticker"],
            event_at_utc=kw["event_at_utc"],
            received_at_utc=kw.get("received_at_utc") or kw["event_at_utc"],
            payload=kw["payload"],
            metadata=kw.get("metadata") or {},
            version=1,
        ))
        return True

    def note_coalesced_quote(self, **kw) -> None:
        self.coalesced.append(kw)

    def close_coalesced_episode(self, dataset: str, session_date_et: str, ticker: str) -> None:
        self.closed_episodes.append((dataset, session_date_et, ticker))

    def note_quote_quality_anomaly(self, **kw) -> None:
        self.anomalies.append(kw)


def _make_pulse(heartbeat: float, tap: _MemTap | None = None, ws_manager=None) -> tuple[PulseDeskService, _MemTap]:
    t = tap if tap is not None else _MemTap()
    svc = PulseDeskService.__new__(PulseDeskService)
    svc._lock = threading.RLock()
    svc.mode = "LIVE"
    svc.ticker = "SPX"
    svc.ws_manager = ws_manager
    svc._manual_historical = False
    svc.session_date_et = DAY
    svc._live_session_date = DAY
    svc.quotes_by_symbol = {}
    svc.archive_tap = t
    svc._local_protected_ttl = {}
    svc._t3_open_symbol = None
    svc._quote_archive_filter = ra.OptionQuoteArchiveFilter(heartbeat_seconds=heartbeat)
    return svc, t


def _make_ws(
    heartbeat: float,
    tap: _MemTap | None = None,
    *,
    positions=(),
    protected=(),
    exit_watch=(),
    archive_only=(),
    on_tail=None,
) -> tuple[NightwatchStreamManager, _MemTap, Mock, Mock]:
    t = tap if tap is not None else _MemTap(set(positions))
    on_q = Mock()
    tail_cb = on_tail if on_tail is not None else Mock()
    mgr = NightwatchStreamManager(
        api_key="fixture",
        session_date_et=DAY,
        on_index_price=Mock(),
        on_option_quote=on_q,
        on_flow_trade=Mock(),
        on_tail_event=tail_cb,
        archive_tap=t,
        position_contracts=lambda: set(positions),
        exit_contracts=(lambda: set(exit_watch)) if exit_watch else None,
        quote_archive_heartbeat_seconds=heartbeat,
    )
    mgr._position_pins = set(positions)
    mgr._protected_contracts = set(protected)
    mgr._exit_watch = set(exit_watch)
    mgr._archive_only = frozenset(archive_only)
    mgr._confirmed = {SYM}
    mgr._publish_dispatch_snapshot_locked()
    return mgr, t, on_q, tail_cb


def _send_ws_quote(mgr: NightwatchStreamManager, dt_s: float, bid, ask=None, bid_size=5, ask_size=5, sym=SYM, extra=None) -> None:
    t = T0 + timedelta(seconds=dt_s)
    data = {
        "contract_symbol": sym,
        "bid_usd": bid,
        "ask_usd": (round(float(bid) + 0.10, 2) if (ask is None and isinstance(bid, (int, float)) and not isinstance(bid, bool)) else ask),
        "bid_size": bid_size,
        "ask_size": ask_size,
        "quoted_at": t.isoformat(),
        "quote_mode": "live",
    }
    if extra:
        data.update(extra)
    mgr._dispatch_message("market", {"channel": "option-quotes", "data": data}, received_at=t)


def _send_pulse_quote(svc: PulseDeskService, dt_s: float, bid, ask=None, bid_size=5, ask_size=5, sym=SYM, extra=None) -> None:
    t = T0 + timedelta(seconds=dt_s)
    row = {
        "contract_symbol": sym,
        "bid_usd": bid,
        "ask_usd": (round(float(bid) + 0.10, 2) if (ask is None and isinstance(bid, (int, float)) and not isinstance(bid, bool)) else ask),
        "bid_size": bid_size,
        "ask_size": ask_size,
        "quoted_at": t.isoformat(),
    }
    if extra:
        row.update(extra)
    svc.ingest_option_quote(row, now_utc=t)


class TestFourControlExperiments(unittest.TestCase):
    """P1-01: Verify all 4 Codex synthetic controls fail closed when coalesced and match raw when protected."""

    def test_stier_control_fails_closed_when_coalesced_and_exact_when_protected(self) -> None:
        seq = [(1, 12.0, 5), (2, 10.9, 5), (2.2, 10.9, 3), (2.4, 10.5, 5)]
        row = {"contract_symbol": SYM, "entry_option_price": 10.0, "quantity": 1, "fees_usd": 2.0, "realized_pnl_usd": 48.0}

        # Protected (held) with 1s coalescing enabled -> 100% tick exact ($88, 0.2s)
        svc_prot, tap_prot = _make_pulse(1.0, tap=_MemTap({SYM}))
        for s, b, sz in seq:
            _send_pulse_quote(svc_prot, s, b, bid_size=sz)
        res_prot = st.replay(st.PULSE, row, T0, T0 + timedelta(seconds=10), tap_prot.records)
        self.assertEqual(res_prot["status"], "PAIRED")
        self.assertEqual(res_prot["net_usd"], 88.0)
        self.assertEqual(res_prot["delay_sec"], 0.2)

        # Non-protected coalesced stream -> MUST refuse PAIRED ($48 must NEVER be reported!)
        svc_coal, tap_coal = _make_pulse(1.0)
        for s, b, sz in seq:
            _send_pulse_quote(svc_coal, s, b, bid_size=sz)
        self.assertEqual(len(tap_coal.coalesced), 1)
        res_coal = st.replay(st.PULSE, row, T0, T0 + timedelta(seconds=10), tap_coal.records)
        self.assertEqual(res_coal["status"], "COALESCED_STREAM")

    def test_radar_control_fails_closed_when_coalesced_and_rejects_on_zero_size(self) -> None:
        seq = [(0.9, 10.0, 5), (1.1, 10.0, 0), (1.4, 12.0, 5)]
        trade = {"legs": [{"symbol": SYM}], "quantity": 1, "entry": {"option_or_spread_price": 10.0}, "costs": {"fees_usd": 2.0}}

        def eval_radar(recs, sampled_hit=False):
            reader = Mock()
            reader.conn = object()
            reader.shard_errors = []
            reader.query_stream_anomalies_window.return_value = []
            reader.has_archive_gap_in_window.return_value = False
            reader.has_sampling_interval_in_window.return_value = sampled_hit
            reader.query_records.return_value = recs
            return rr.quote_exit(reader, DAY, trade, T0 + timedelta(seconds=1), T0 + timedelta(seconds=5))

        # With size boundary fix, (1.1, bid=10, bid_size=0) is ALWAYS retained even when non-protected!
        mgr_np, tap_np, _, _ = _make_ws(1.0)
        for s, b, sz in seq:
            _send_ws_quote(mgr_np, s, b, bid_size=sz)
        # First post-trigger quote is still the invalid bid_size=0 quote -> returns None (no fake +$193)
        self.assertIsNone(eval_radar(tap_np.records, sampled_hit=False))
        # Even if sampling interval overlaps window -> strictly returns None
        self.assertIsNone(eval_radar(tap_np.records, sampled_hit=True))
        # Also verify metadata check alone blocks coalesced records even if sampling table returns False
        bad_coal = [dict(r, metadata={"archive_completeness": "COALESCED"}) for r in tap_np.records]
        self.assertIsNone(eval_radar(bad_coal, sampled_hit=False))

    def test_lab_control_protects_overlapping_exit_watch_and_fails_closed_when_coalesced(self) -> None:
        seq = [(59.9, 10.0, 5), (60.1, 10.0, 3), (60.4, 12.0, 5)]

        def eval_lab(recs, sampled_hit=False):
            reader = Mock()
            reader.conn = Mock()
            reader.conn.execute.return_value.fetchone.return_value = (1,)
            reader.shard_errors = []
            reader.query_stream_anomalies_window.return_value = []
            reader.has_archive_gap_in_window.return_value = False
            reader.has_sampling_interval_in_window.return_value = sampled_hit
            def qrs(**kw):
                s, e = kw["start_utc"], kw["end_utc"]
                sub = [r for r in recs if s <= datetime.fromisoformat(r["received_at_utc"]) <= e]
                return sub, {"total_indexed_rows": len(sub)}
            reader.query_records_sampled.side_effect = qrs
            reader._shard_cache = {}
            return le.post_bid(reader, {"engine": "gex_buyer", "contract_symbol": SYM}, T0, T0 + timedelta(minutes=2), minutes=1, ws=True)

        # Overlapping exit_watch is NOW protected -> retains 60.1 Bid 10.0!
        mgr_ew, tap_ew, _, _ = _make_ws(1.0, exit_watch={SYM})
        for s, b, sz in seq:
            _send_ws_quote(mgr_ew, s, b, bid_size=sz)
        res_ew = eval_lab(tap_ew.records, sampled_hit=False)
        self.assertEqual(res_ew["status"], "observed")
        self.assertEqual(res_ew["bid"], 10.0)

        # Non-protected coalesced stream -> explicitly returns coalesced_stream (never Bid 12!)
        mgr_np, tap_np, _, _ = _make_ws(1.0)
        for s, b, sz in seq:
            _send_ws_quote(mgr_np, s, b, bid_size=sz)
        res_np = eval_lab(tap_np.records, sampled_hit=True)
        self.assertEqual(res_np["status"], "coalesced_stream")
        res_np2 = eval_lab(tap_np.records, sampled_hit=False)
        self.assertEqual(res_np2["status"], "coalesced_stream")

    def test_backtest_control_returns_explicit_coalesced_unavailable(self) -> None:
        seq = [(0.0, 10.0, 5), (0.9, 10.0, 3)]
        mgr_np, tap_np, _, _ = _make_ws(1.0)
        for s, b, sz in seq:
            _send_ws_quote(mgr_np, s, b, bid_size=sz)
        self.assertEqual(len(tap_np.records), 1)
        self.assertEqual(len(tap_np.coalesced), 1)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                for r in tap_np.records:
                    arch.append_record(r)
                arch.record_sampling_intervals_batch([{
                    "interval_id": f"coal:ws:{DAY}:{SYM}:0",
                    "session_date_et": DAY,
                    "dataset": "ws_option_quote",
                    "ticker": SYM,
                    "sampling_kind": "QUOTE_COALESCE_1S",
                    "heartbeat_seconds": 1.0,
                    "window_start_utc": (T0 + timedelta(seconds=0.9)).isoformat(),
                    "window_end_utc": (T0 + timedelta(seconds=0.9)).isoformat(),
                    "first_observed_utc": (T0 + timedelta(seconds=0.9)).isoformat(),
                    "last_observed_utc": (T0 + timedelta(seconds=0.9)).isoformat(),
                    "suppressed_count": 1,
                }])
                store = sb.load_session_quotes(arch, DAY)
                out = store.lookup([SYM], T0 + timedelta(seconds=15.5), max_age_seconds=15.0, session_date_et=DAY)
                self.assertTrue(out["data"].get("unavailable"))
                self.assertEqual(out["data"]["reason"], "COALESCED_WS_QUOTES")
                self.assertEqual(out["data"]["coalesced_symbols"], [SYM])
                self.assertEqual(out["data"]["quotes"], [])

                # Protected (TICK_COMPLETE) stream stays valid!
                mgr_p, tap_p, _, _ = _make_ws(1.0, positions={SYM})
                for s, b, sz in seq:
                    _send_ws_quote(mgr_p, s, b, bid_size=sz)
                store_ok = sb.OfflineQuoteStore()
                for r in tap_p.records:
                    store_ok.add_quote(
                        contract_symbol=SYM,
                        quoted_at=r["event_at_utc"],
                        bid_usd=r["payload"]["bid_usd"],
                        ask_usd=r["payload"]["ask_usd"],
                        received_at_utc=r["received_at_utc"],
                        archive_completeness=r["metadata"]["archive_completeness"],
                        source_dataset="ws_option_quote",
                    )
                out_ok = store_ok.lookup([SYM], T0 + timedelta(seconds=15.5), max_age_seconds=15.0, session_date_et=DAY)
                self.assertEqual(len(out_ok["data"]["quotes"]), 1)
                self.assertFalse(out_ok["data"].get("unavailable", False))


class TestUnifiedProtectionAndConcurrency(unittest.TestCase):
    """P1-02, P2-01, NEW-01, NEW-03: Unified protection matrix, lock safety, and race stress."""

    def test_full_protection_matrix_ws_and_pulse(self) -> None:
        seq = [(0.0, 10.0, 3), (0.2, 10.0, 1)]
        cases = [
            ("normal", dict(positions=(), protected=(), exit_watch=(), archive_only=()), 1, 1, 2),
            ("held", dict(positions={SYM}), 2, 2, 2),
            ("extra_exit_watch", dict(exit_watch={SYM}, archive_only={SYM}), 2, 0, 0),
            ("overlap_exit_watch", dict(exit_watch={SYM}), 2, 2, 2),
            ("pinned", dict(protected={SYM}), 2, 2, 2),
        ]
        for name, kw, exp_ws, exp_pulse, exp_cb in cases:
            with self.subTest(case=name):
                mgr, tap, on_q, on_tail = _make_ws(1.0, **kw)
                for s, b, sz in seq:
                    _send_ws_quote(mgr, s, b, bid_size=sz)
                self.assertEqual(len(tap.records), exp_ws)
                self.assertEqual(on_q.call_count, exp_cb)
                if name == "extra_exit_watch":
                    on_tail.assert_not_called()
                if name != "extra_exit_watch":
                    ptap = _MemTap()
                    svc, _ = _make_pulse(1.0, tap=ptap, ws_manager=mgr)
                    for s, b, sz in seq:
                        _send_pulse_quote(svc, s, b, bid_size=sz)
                    self.assertEqual(len(ptap.records), exp_pulse)

    def test_immediate_protection_before_refresh_and_exit_watch_retained_on_error(self) -> None:
        tap = _MemTap()
        svc, _ = _make_pulse(1.0, tap=tap)
        mgr, _, _, _ = _make_ws(1.0, tap=tap, exit_watch={SYM})
        svc.ws_manager = mgr
        # Synchronously protect before refresh_position_contracts ever runs
        svc._register_immediate_protection(SYM2, ttl_seconds=60.0)
        _send_ws_quote(mgr, 0.0, 10.0, bid_size=3, sym=SYM2)
        _send_ws_quote(mgr, 0.2, 10.0, bid_size=1, sym=SYM2)
        self.assertEqual(len(tap.records), 2)

        # exit_contracts() raises -> prior _exit_watch MUST be retained (NEW-01)
        mgr.exit_contracts = Mock(side_effect=sqlite3.OperationalError("locked"))
        mgr.refresh_position_contracts()
        self.assertIn(SYM, mgr._exit_watch)
        self.assertIn(SYM, mgr.archive_protected_contracts)

    def test_sub_ack_callback_runs_outside_sub_lock(self) -> None:
        lock_was_free = []
        mgr = None

        def tail_cb(ev):
            if ev.get("event_kind") == "sub_ack":
                acquired = mgr._sub_lock.acquire(blocking=False)
                lock_was_free.append(acquired)
                if acquired:
                    mgr._sub_lock.release()

        mgr, _, _, _ = _make_ws(1.0, on_tail=tail_cb)
        mgr._pending["opt-1"] = ("subscribe", [SYM])
        mgr._subscribed_contracts = [SYM]
        mgr._dispatch_message("market", {"type": "subscribed", "id": "opt-1", "contracts": [SYM]}, received_at=T0)
        self.assertEqual(lock_was_free, [True])

    def test_concurrent_pin_unpin_and_dispatch_no_race(self) -> None:
        mgr, tap, _, _ = _make_ws(1.0)
        errors = []
        stop = threading.Event()

        def flipper():
            i = 0
            while not stop.is_set():
                try:
                    if i % 2 == 0:
                        mgr.pin_strategy_contracts([SYM])
                    else:
                        mgr.unpin_strategy_contracts([SYM])
                    i += 1
                except Exception as exc:
                    errors.append(exc)

        th = threading.Thread(target=flipper)
        th.start()
        try:
            for i in range(100):
                _send_ws_quote(mgr, i * 0.01, 10.0, bid_size=3 + (i % 2))
        finally:
            stop.set()
            th.join(timeout=2.0)
        self.assertEqual(errors, [])
        self.assertGreater(len(tap.records), 0)


class TestFilterEdgeCasesAndQualityRecords(unittest.TestCase):
    """P1-03 & P2-05: Out-of-order, bool==float, None vs 0, NaN, size boundary, bypass toggle, LRU/reset."""

    def test_filter_edge_cases(self) -> None:
        flt = ra.OptionQuoteArchiveFilter(heartbeat_seconds=1.0, max_keys=2, ttl_seconds=60.0)
        # Out-of-order relative to LAST SEEN (0ms, 800ms, 500ms) -> [True, False, True]
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="S1", bid=1.0, ask=1.1, bid_size=5, ask_size=5, state_sig=("live",), event_dt=T0))
        self.assertFalse(flt.should_archive(dataset="ws_option_quote", symbol="S1", bid=1.0, ask=1.1, bid_size=3, ask_size=5, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=800)))
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="S1", bid=1.0, ask=1.1, bid_size=3, ask_size=5, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=500)))

        # Python 1.0 == True must NOT conflate
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="S2", bid=1.0, ask=1.1, state_sig=("live",), event_dt=T0))
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="S2", bid=True, ask=1.1, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=200)))

        # LRU eviction bounds tracked keys
        self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="S3", bid=2.0, ask=2.1, state_sig=("live",), event_dt=T0))
        st_info = flt.stats()
        self.assertLessEqual(st_info["tracked_keys"], 2)
        self.assertGreaterEqual(st_info["evicted"], 1)

        # NaN / inverted / None / 0.0 never coalesced
        for bad_bid, bad_ask in [(float("nan"), 1.0), (2.0, 1.0), (None, 1.0), (0.0, 1.0)]:
            self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="BAD", bid=bad_bid, ask=bad_ask, state_sig=("live",), event_dt=T0))
            self.assertTrue(flt.should_archive(dataset="ws_option_quote", symbol="BAD", bid=bad_bid, ask=bad_ask, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=100)))

        # bypass True -> False resets baseline so first normal quote is archived
        flt3 = ra.OptionQuoteArchiveFilter(heartbeat_seconds=1.0)
        self.assertTrue(flt3.evaluate(dataset="ws_option_quote", symbol="BX", bid=5.0, ask=5.1, state_sig=("live",), event_dt=T0, bypass=True)["archive"])
        dec = flt3.evaluate(dataset="ws_option_quote", symbol="BX", bid=5.0, ask=5.1, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=100), bypass=False)
        self.assertTrue(dec["archive"])
        self.assertEqual(dec["reason"], "bypass_to_normal_boundary")

        # epoch change resets baseline
        dec_ep = flt3.evaluate(dataset="ws_option_quote", symbol="BX", bid=5.0, ask=5.1, state_sig=("live",), event_dt=T0 + timedelta(milliseconds=200), epoch=("2026-12-18", 2))
        self.assertTrue(dec_ep["archive"])

        # explicit reset()
        flt3.reset(reason="test")
        self.assertEqual(flt3.stats()["tracked_keys"], 0)
        self.assertEqual(flt3.stats()["resets"], 1)

    def test_prefilter_anomalies_recorded_for_ws_and_pulse(self) -> None:
        mgr, tap_ws, _, _ = _make_ws(1.0)
        mgr._dispatch_message("market", {
            "channel": "option-quotes",
            "data": {"contract_symbol": SYM, "bid_usd": 1.0, "ask_usd": 1.1},
        }, received_at=T0)
        self.assertEqual(len(tap_ws.anomalies), 1)
        self.assertEqual(tap_ws.anomalies[0]["gap_kind"], "INVALID_QUOTE_SKIPPED")

        svc, tap_p = _make_pulse(1.0)
        _send_pulse_quote(svc, 1.0, 1.0)
        _send_pulse_quote(svc, 0.5, 1.0)
        self.assertEqual(len(tap_p.anomalies), 1)
        self.assertEqual(tap_p.anomalies[0]["gap_kind"], "OUT_OF_ORDER_QUOTE_SKIPPED")

        # Pulse preserves None vs 0.0 for filter (never coalesces None into 0.0)
        svc2, tap_p2 = _make_pulse(1.0)
        _send_pulse_quote(svc2, 0.0, None, ask=1.0)
        _send_pulse_quote(svc2, 0.2, 0.0, ask=1.0)
        self.assertEqual(len(tap_p2.records), 2)


class TestArchiveBurstHandling(unittest.TestCase):
    def test_protection_transition_drains_once_and_resumes_batching(self):
        with tempfile.TemporaryDirectory() as td, closing(ra.ResearchArchive(Path(td))) as arch:
            saved = threading.Event()
            persist = arch.record_sampling_intervals_batch

            def notify(items):
                persist(items)
                saved.set()

            with patch.object(arch, "record_sampling_intervals_batch", side_effect=notify):
                with closing(ra.AsyncArchiveTap(arch, poll_interval_seconds=0.02,
                                                flush_interval_seconds=10, min_free_gib=0)) as tap:
                    tap.note_coalesced_quote(dataset="ws_option_quote", session_date_et=DAY,
                                             ticker=SYM, event_at_utc=T0.isoformat())
                    tap.close_coalesced_episode("ws_option_quote", DAY, SYM)
                    self.assertTrue(saved.wait(2))
                    self.assertFalse(tap._flush_event.is_set())
                    self.assertFalse(tap._sampling_due.is_set())
                    for n in range(3):
                        self.assertTrue(tap.tap_record(
                            record_key="same", dataset="ws_option_quote", session_date_et=DAY,
                            ticker=SYM, event_at_utc=T0.isoformat(), payload={"bid": 10 + n},
                            metadata={"archive_protected": True}))
                        # Let the worker collect this record before sending the next.
                        with tap._queue.not_full:
                            self.assertTrue(tap._queue.not_full.wait_for(
                                lambda: not tap._queue.queue, timeout=2))
                    self.assertTrue(tap.flush(3))
                    self.assertEqual(tap.written_count, 3)
            shards = arch.conn.execute("SELECT * FROM shards").fetchall()
            self.assertEqual(len(shards), 1)
            entries, _, _ = ra.verify_and_read_shard(Path(td), shards[0])
            self.assertEqual([(e["version"], e["payload"]["bid"]) for e in entries],
                             [(1, 10), (2, 11), (3, 12)])

    def test_new_episode_during_persistence_and_retry_preserve_both_boundaries(self):
        with tempfile.TemporaryDirectory() as td, closing(ra.ResearchArchive(Path(td))) as arch:
            started = threading.Event()
            persist = arch.record_sampling_intervals_batch

            def fail_once(items):
                if not started.is_set():
                    started.set()
                    tap._stop_event.wait(3)
                    raise OSError("simulated write failure")
                return persist(items)

            with patch.object(arch, "record_sampling_intervals_batch", side_effect=fail_once):
                with closing(ra.AsyncArchiveTap(arch, poll_interval_seconds=0.02, min_free_gib=0)) as tap:
                    for offset in (0, 30):
                        stamp = (T0 + timedelta(seconds=offset)).isoformat()
                        tap.note_coalesced_quote(dataset="pulse_option_quote", session_date_et=DAY,
                                                 ticker=SYM, event_at_utc=stamp)
                        tap.close_coalesced_episode("pulse_option_quote", DAY, SYM)
                        self.assertTrue(started.wait(2))
                    self.assertTrue(tap._sampling_due.is_set())
                    # Shutdown races with the idle drain. The already accepted
                    # record must be consumed before the worker exits.
                    self.assertTrue(tap.tap_record(record_key="tail", dataset="pulse_index_tick",
                                                   session_date_et=DAY, ticker="SPX",
                                                   event_at_utc=T0.isoformat(), payload={"spot": 10}))
            self.assertFalse(tap.close_timed_out)
            self.assertEqual(tap.written_count, 1)
            self.assertEqual(tap.gap_persist_error_count, 1)
            self.assertFalse(tap._sampling_due.is_set())
            self.assertEqual([tuple(r) for r in arch.conn.execute(
                "SELECT suppressed_count, window_start_utc=window_end_utc FROM archive_sampling_intervals"
            )], [(1, 1), (1, 1)])

    def test_pulse_buffer_is_scoped_bounded_and_respects_smaller_overrides(self):
        for engine, options, limit in (("spx_pulse_desk", {}, 163840),
                                       ("flow_monitor", {}, 32768),
                                       ("spx_pulse_desk", {"max_queue_size": 16}, 16)):
            with self.subTest(engine=engine, options=options), tempfile.TemporaryDirectory() as td:
                arch, tap = ra.create_engine_archive_tap(engine, root_dir=Path(td), **options)
                with closing(arch), closing(tap):
                    self.assertEqual(tap._queue.normal_limit, limit)
                    self.assertGreater(tap._queue.maxsize, tap._queue.position_limit)

    def test_full_queue_keeps_reserve_and_reports_exact_overflow(self):
        with tempfile.TemporaryDirectory() as td, closing(ra.ResearchArchive(Path(td))) as arch:
            blocked, release = threading.Event(), threading.Event()
            persist = arch.append_records

            def slow(items):
                blocked.set()
                release.wait(5)
                return persist(items)

            with patch.object(arch, "append_records", side_effect=slow):
                with closing(ra.AsyncArchiveTap(arch, max_queue_size=16, min_free_gib=0)) as tap:
                    def submit(n, dataset="ws_option_quote", protected=False):
                        return tap.tap_record(record_key=str(n), dataset=dataset, session_date_et=DAY,
                                              ticker=SYM, event_at_utc=T0.isoformat(), payload={"n": n},
                                              metadata={"archive_protected": protected})
                    try:
                        self.assertTrue(submit(-1, "pulse_gex_live"))
                        self.assertTrue(blocked.wait(2))
                        for n in range(16):
                            self.assertTrue(submit(n))
                        self.assertFalse(submit(16))
                        self.assertTrue(submit(17, "pulse_index_tick"))
                        for n in range(18, 33):
                            self.assertTrue(submit(n, protected=True))
                        self.assertFalse(submit(33, protected=True))
                        self.assertEqual(tap._queue.peak_depth, 32)
                    finally:
                        release.set()
                    self.assertTrue(tap.flush(5))
                    self.assertEqual((tap.written_count, tap.dropped_full_count), (33, 2))
                    self.assertEqual(arch.conn.execute(
                        "SELECT SUM(lost_count) FROM archive_gaps WHERE gap_kind='QUEUE_DROP'"
                    ).fetchone()[0], 2)


class TestDiskGuardQueueAndIgnition(unittest.TestCase):
    """P1-06, P2-02, P2-03, NEW-04: DISK_GUARD, OSError backoff, Tier-2 isolation, gap visibility, ignition."""

    def test_disk_guard_protects_exit_observation_tracks_marker_and_flow_withdrawal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                tap = ra.AsyncArchiveTap(
                    arch,
                    max_queue_size=64,
                    flush_batch_size=16,
                    flush_interval_seconds=0.05,
                    min_free_gib=20.0,
                    disk_check_interval_seconds=0.0,
                    disk_usage_fn=lambda _p: SimpleNamespace(total=100 * 1024**3, used=90 * 1024**3, free=10 * 1024**3),
                )
                try:
                    # Non-held bulk quote dropped by DISK_GUARD -> marker MUST STILL contain session/dataset!
                    self.assertFalse(tap.tap_record(
                        record_key="ws:drop:1", dataset="ws_option_quote", session_date_et=DAY,
                        ticker="QQQ_DROP", event_at_utc=T0.isoformat(), payload={"bid": 1.0},
                    ))
                    self.assertIsNotNone(tap._marker_path)
                    marker = json.loads(tap._marker_path.read_text(encoding="utf-8"))
                    self.assertIn("ws_option_quote", marker["sessions"][DAY])

                    # exit_observation=True non-held WS quote MUST pass DISK_GUARD!
                    self.assertTrue(tap.tap_record(
                        record_key="ws:exit:1", dataset="ws_option_quote", session_date_et=DAY,
                        ticker=SYM, event_at_utc=T0.isoformat(), payload={"bid": 2.0},
                        metadata={"exit_observation": True},
                    ))
                    # Flow WITHDRAWN record MUST pass DISK_GUARD!
                    self.assertTrue(tap.tap_record(
                        record_key="flow:wd:1", dataset="flow_ws_revision", session_date_et=DAY,
                        ticker="SPX", event_at_utc=T0.isoformat(),
                        payload={"revision_status": "WITHDRAWN", "is_busted": True},
                    ))
                    self.assertTrue(tap.flush(timeout=5.0))
                finally:
                    tap.close(timeout=5.0)

    def test_disk_probe_oserror_backoff_and_cold_start_failsafe(self) -> None:
        calls = []

        def boom(_p):
            calls.append(1)
            raise OSError("disk probe failed")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                tap = ra.AsyncArchiveTap(
                    arch,
                    min_free_gib=20.0,
                    disk_check_interval_seconds=10.0,
                    disk_probe_error_backoff_seconds=10.0,
                    disk_usage_fn=boom,
                )
                try:
                    for i in range(5):
                        tap.tap_record(
                            record_key=f"ws:{i}", dataset="ws_option_quote", session_date_et=DAY,
                            ticker="QQQ", event_at_utc=T0.isoformat(), payload={"bid": 1.0},
                        )
                    # Backoff ensures only 1 probe runs (not 5!) and cold-start OSError engages fail-safe guard
                    self.assertEqual(len(calls), 1)
                    self.assertTrue(tap.disk_guard_active)
                finally:
                    tap.close(timeout=5.0)

    def test_delayed_flush_gap_visible_across_cutoff_and_tier1_failure_isolates_tier2(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                # Simulate delayed flush: gap covers T0..T0+2s, first_observed_utc=T0+1s, created_at_utc=T0+60s
                arch.record_gap(
                    gap_id="dg:delayed:1",
                    session_date_et=DAY,
                    dataset="ws_option_quote",
                    ticker=SYM,
                    gap_kind="DISK_GUARD",
                    window_start_utc=T0.isoformat(),
                    window_end_utc=(T0 + timedelta(seconds=2)).isoformat(),
                    first_observed_utc=(T0 + timedelta(seconds=1)).isoformat(),
                    now=T0 + timedelta(seconds=60),
                )
                with closing(ResearchIndexReader(root)) as reader:
                    # Caught even at cutoff=T0+3s because first_observed_utc <= cutoff!
                    self.assertTrue(reader.has_archive_gap_in_window(
                        dataset="ws_option_quote", session_date_et=DAY, ticker=SYM,
                        start_utc=T0, end_utc=T0 + timedelta(seconds=3), cutoff_utc=T0 + timedelta(seconds=3),
                    ))
                    # Caught with include_post_cutoff_audit=True even before first_observed_utc!
                    self.assertTrue(reader.has_archive_gap_in_window(
                        dataset="ws_option_quote", session_date_et=DAY, ticker=SYM,
                        start_utc=T0, end_utc=T0 + timedelta(seconds=3), cutoff_utc=T0 + timedelta(milliseconds=500),
                        include_post_cutoff_audit=True,
                    ))

                # Tier-1 failure must NOT prevent Tier-2 from persisting!
                orig_append = arch.append_records

                def selective_fail(items, **kw):
                    items_list = list(items)
                    if any(it.get("dataset") == "ws_option_quote" for it in items_list):
                        raise OSError(28, "No space left on device")
                    return orig_append(items_list, **kw)

                tap = ra.AsyncArchiveTap(arch, flush_batch_size=16, flush_interval_seconds=0.05)
                try:
                    with patch.object(arch, "append_records", side_effect=selective_fail):
                        tap.tap_record(
                            record_key="ws:fail:1", dataset="ws_option_quote", session_date_et=DAY,
                            ticker=SYM, event_at_utc=T0.isoformat(), payload={"bid": 1.0},
                        )
                        tap.tap_record(
                            record_key="t2:ok:1", dataset="flow_heatmap_5m", session_date_et=DAY,
                            ticker="SPX", event_at_utc=T0.isoformat(), payload={"ok": True},
                        )
                        self.assertTrue(tap.flush(timeout=5.0))
                finally:
                    tap.close(timeout=5.0)
                t2 = arch.read_latest_records(dataset="flow_heatmap_5m", session_date_et=DAY, latest_only=True)
                self.assertEqual(len(t2), 1)
                self.assertEqual(tap.write_failed_tier1_count, 1)
                self.assertEqual(tap.persisted_tier2_count, 1)

    def test_ignition_replay_skips_frames_covered_by_flow_gap(self) -> None:
        from collections import Counter
        cnts: Counter[str] = Counter()
        t_start = T0.timestamp()
        gaps = [("flow_ws_revision", t_start - 10, t_start + 10)]
        list(ignition_replay.frames([], DAY, cnts, gaps=gaps))
        self.assertGreater(cnts["archive_gap"], 0)
        self.assertGreater(cnts["gap_flow_ws_revision"], 0)


class TestPruningAndCompactionIntegrity(unittest.TestCase):
    """P1-04, P1-05, P2-04: Fail-closed pruning, tampered-valid-shard rejection, lock & rebuild equivalence."""

    def test_prune_blocks_missing_index_empty_index_blank_sha_unclosed_and_bad_markers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            # Missing index.sqlite3 MUST fail closed and NOT auto-create an empty DB
            (root / "session_versions").mkdir(parents=True)
            sv_fake = root / "session_versions" / "2026-12-18.sqlite3"
            sqlite3.connect(str(sv_fake)).close()
            proc = subprocess.run(
                [sys.executable, "-B", "research_archive.py", "--research-dir", str(root),
                 "--prune-session-versions", "--dates", "2026-12-18"],
                capture_output=True, text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse((root / "index.sqlite3").exists())

            # --apply with --no-verify-shards MUST be rejected by CLI
            proc2 = subprocess.run(
                [sys.executable, "-B", "research_archive.py", "--research-dir", str(root),
                 "--prune-session-versions", "--before", "2026-12-20", "--apply", "--no-verify-shards"],
                capture_output=True, text=True,
            )
            self.assertNotEqual(proc2.returncode, 0)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day_ok = "2026-12-18"
            day_blank_sha = "2026-12-19"
            day_empty_idx = "2026-12-20"
            day_future = "2026-12-25"
            day_ct = "2026-12-21"
            with closing(ra.ResearchArchive(root)) as arch:
                for d in (day_ok, day_blank_sha, day_empty_idx, day_future, day_ct):
                    arch.append_record({
                        "record_key": f"ws:{d}:1", "dataset": "ws_option_quote", "session_date_et": d,
                        "ticker": SYM, "event_at_utc": f"{d}T15:00:00+00:00", "payload": {"bid": 1.0},
                    })
                # Blank out sha256 on day_blank_sha
                arch.conn.execute("UPDATE shards SET sha256='' WHERE session_date_et=?", (day_blank_sha,))
                # Delete index rows for day_empty_idx while sidecar stays non-empty
                arch.conn.execute("DELETE FROM shards WHERE session_date_et=?", (day_empty_idx,))
                arch.conn.commit()

                # CLOSE_TIMEOUT marker for day_ct
                mp = root / "locks" / "tap_active_ct.json"
                mp.parent.mkdir(parents=True, exist_ok=True)
                mp.write_text(json.dumps({"pid": 999999, "status": "CLOSE_TIMEOUT", "sessions": {day_ct: ["ws_option_quote"]}}))

                # Prune using now=2026-12-25 so day_future is unclosed
                res = arch.prune_closed_session_versions(
                    before_date_et="2027-01-01",
                    dry_run=True,
                    verify_shards=True,
                    now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC),
                )
                self.assertEqual([x["day"] for x in res["pruned"]], [day_ok])
                bmap = {x["day"]: x["reason"] for x in res["blocked"]}
                self.assertEqual(bmap[day_blank_sha], "missing_shard_sha256")
                self.assertEqual(bmap[day_empty_idx], "empty_index_for_nonempty_version_db")
                self.assertEqual(bmap[day_future], "session_not_closed")
                self.assertEqual(bmap[day_ct], "close_timeout_tap_marker")

                # Explicit --dates whitelist respects only named date
                res_wl = arch.prune_closed_session_versions(
                    dates=[day_ok], dry_run=False, verify_shards=True,
                    now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC),
                )
                self.assertEqual([x["day"] for x in res_wl["pruned"]], [day_ok])
                self.assertFalse((root / "session_versions" / f"{day_ok}.sqlite3").exists())
                self.assertTrue((root / "session_versions" / f"{day_blank_sha}.sqlite3").is_file())

    def test_tampered_valid_compressed_shard_rejected_by_compact_and_rebuild(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_record({
                    "record_key": "k1", "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0},
                })
                arch.append_record({
                    "record_key": "k1", "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": SYM, "event_at_utc": f"{day}T15:00:01+00:00", "payload": {"bid": 2.0},
                })
                rows = cra._iter_source_shard_rows(arch.conn, "ws_option_quote", day)
                self.assertEqual(len(rows), 2)
                target_row = rows[0]
                target_path = root / str(target_row["rel_path"])
                fmt = str(target_row["storage_format"])

                # Overwrite shard with a VALID compressed file containing altered payload (same format!)
                tampered_env = {
                    "record_uid": "tampered", "record_key": "k1", "version": 1, "revision_type": "INITIAL",
                    "content_hash": "0" * 64, "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00",
                    "received_at_utc": f"{day}T15:00:00+00:00", "metadata": {}, "payload": {"bid": 999.0},
                }
                ra.write_chunk_envelopes(target_path, [tampered_env], fmt)

            # --compact-day MUST fail closed and leave original shards COMPLETE with 0 replacements!
            with self.assertRaises(ra.ResearchArchiveError) as ctx:
                cra.compact_live_day(research_dir=root, day=day, min_free_gib=0.01)
            self.assertIn("SHA-256", str(ctx.exception))
            with closing(ra.ResearchArchive(root, read_only=True)) as ro:
                states = [r[0] for r in ro.conn.execute("SELECT state FROM shards WHERE session_date_et=?", (day,)).fetchall()]
                self.assertEqual(states, ["COMPLETE", "COMPLETE"])

            # Delete sidecar and attempt late revision -> rebuild MUST reject tampered valid shard!
            for sfx in ("", "-wal", "-shm"):
                Path(f"{root / 'session_versions' / day}.sqlite3{sfx}").unlink(missing_ok=True)
            with closing(ra.ResearchArchive(root)) as arch:
                with self.assertRaises(ra.ResearchArchiveError) as ctx2:
                    arch.append_record({
                        "record_key": "k1", "dataset": "ws_option_quote", "session_date_et": day,
                        "ticker": SYM, "event_at_utc": f"{day}T15:00:02+00:00", "payload": {"bid": 3.0},
                    })
                self.assertIn("SHA-256", str(ctx2.exception))

    def test_rebuild_equivalence_and_hot_path_skips_synced_rehash(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_records([
                    {"record_key": "kA", "dataset": "ws_option_quote", "session_date_et": day,
                     "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0, "sz": 5}},
                    {"record_key": "kA", "dataset": "ws_option_quote", "session_date_et": day,
                     "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0, "sz": 3}},
                    {"record_key": "kB", "dataset": "pulse_option_quote", "session_date_et": day,
                     "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 2.0}},
                ])
                # Snapshot exact (dataset, record_key) -> (max version, content_hash) before prune
                sv_path = root / "session_versions" / f"{day}.sqlite3"
                with closing(sqlite3.connect(sv_path.resolve().as_uri() + "?mode=ro", uri=True)) as sv:
                    before_map = {
                        (r[0], r[1]): (int(r[2]), str(r[3]))
                        for r in sv.execute("SELECT dataset, record_key, version, content_hash FROM key_versions").fetchall()
                    }
                # Prune safely
                pr = arch.prune_closed_session_versions(
                    dates=[day], dry_run=False, verify_shards=True,
                    now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC),
                )
                self.assertEqual([x["day"] for x in pr["pruned"]], [day])

                # Rebuild by inserting exact duplicate of kA v2 -> MUST be idempotent (0 written)!
                dup_res = arch.append_record({
                    "record_key": "kA", "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0, "sz": 3},
                })
                self.assertEqual(dup_res["duplicates_skipped"], 1)
                self.assertEqual(dup_res["written_initial"] + dup_res["written_revision"], 0)

                # Check rebuilt ws_option_quote version map matches before_map
                with closing(sqlite3.connect(sv_path.resolve().as_uri() + "?mode=ro", uri=True)) as sv:
                    rebuilt_ws = {
                        (r[0], r[1]): (int(r[2]), str(r[3]))
                        for r in sv.execute("SELECT dataset, record_key, version, content_hash FROM key_versions").fetchall()
                    }
                self.assertEqual(rebuilt_ws[("ws_option_quote", "kA")], before_map[("ws_option_quote", "kA")])

                # Late revision increments cleanly to v3
                late_res = arch.append_record({
                    "record_key": "kA", "dataset": "ws_option_quote", "session_date_et": day,
                    "ticker": SYM, "event_at_utc": f"{day}T15:00:00+00:00", "payload": {"bid": 1.0, "sz": 1},
                })
                self.assertEqual(late_res["written_revision"], 1)

                # Hot-path append MUST NOT re-hash already-synced shards!
                with patch.object(ra, "_file_sha256", wraps=ra._file_sha256) as spy_sha:
                    arch.append_record({
                        "record_key": "kC", "dataset": "ws_option_quote", "session_date_et": day,
                        "ticker": SYM, "event_at_utc": f"{day}T15:00:05+00:00", "payload": {"bid": 9.9},
                    })
                    # Only 1 SHA-256 call (for the newly written shard), NOT for the 2 old synced shards!
                    self.assertEqual(spy_sha.call_count, 1)

    def test_prune_superseded_without_replacement_and_maintenance_mutex_and_staging_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day_sup_ok = "2026-12-17"
            day_sup_bad = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                for d in (day_sup_ok, day_sup_bad):
                    arch.append_record(
                        {"record_key": f"k:{d}:1", "dataset": "ws_option_quote", "session_date_et": d,
                         "ticker": SYM, "event_at_utc": f"{d}T15:00:00+00:00", "payload": {"bid": 1.0}},
                    )
                    arch.append_record(
                        {"record_key": f"k:{d}:2", "dataset": "ws_option_quote", "session_date_et": d,
                         "ticker": SYM, "event_at_utc": f"{d}T15:00:01+00:00", "payload": {"bid": 2.0}},
                    )
                # Compact day_sup_ok cleanly -> old shards SUPERSEDED, new shard COMPLETE + lineage -> prune MUST succeed!
                comp_res = cra.compact_live_day(research_dir=root, day=day_sup_ok, min_free_gib=0.01)
                self.assertFalse(comp_res["datasets"]["ws_option_quote"]["skipped"])
                # Mark ALL chunks of day_sup_bad SUPERSEDED with NO replacement -> prune MUST block!
                arch.conn.execute(
                    "UPDATE shards SET state='SUPERSEDED' WHERE session_date_et=?",
                    (day_sup_bad,),
                )
                arch.conn.commit()
                # Plant unrelated unknown leftover staging dir -> R2-09 MUST NOT delete unknown entries!
                leftover = root / "session_versions" / ".pruning" / "stale_dir"
                leftover.mkdir(parents=True, exist_ok=True)
                (leftover / "old.sqlite3-wal").write_bytes(b"partial")

                rep = arch.prune_closed_session_versions(
                    dates=[day_sup_ok, day_sup_bad],
                    dry_run=False,
                    verify_shards=True,
                    now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC),
                )
                self.assertEqual([x["day"] for x in rep["pruned"]], [day_sup_ok])
                bmap = {x["day"]: x["reason"] for x in rep["blocked"]}
                self.assertEqual(bmap[day_sup_bad], "superseded_without_verified_replacement")
                # Unrelated leftover staging dir MUST remain untouched; day_sup_ok's own staging dir cleaned up.
                self.assertTrue((leftover / "old.sqlite3-wal").is_file())
                self.assertFalse((root / "session_versions" / ".pruning" / day_sup_ok).exists())

                # Verify day_sup_ok maintenance lock excludes a second locker across threads
                lock_events: list[str] = []
                def hold_in_thread():
                    with arch._hold_day_maintenance_lock(day_sup_ok):
                        lock_events.append("entered")
                        time.sleep(0.05)
                with arch._hold_day_maintenance_lock(day_sup_ok):
                    t = threading.Thread(target=hold_in_thread)
                    t.start()
                    time.sleep(0.05)
                    lock_events.append("parent_releasing")
                t.join(timeout=2.0)
                self.assertEqual(lock_events, ["parent_releasing", "entered"])

            # Direct Python API: missing index with existing sidecars MUST block
            root_miss = Path(td) / "miss_research"
            (root_miss / "session_versions").mkdir(parents=True)
            sqlite3.connect(str(root_miss / "session_versions" / "2026-12-18.sqlite3")).close()
            with closing(ra.ResearchArchive(root_miss)) as arch_miss:
                with self.assertRaises(ra.ResearchArchiveError) as ctx:
                    arch_miss.prune_closed_session_versions(dates=["2026-12-18"], dry_run=True)
                self.assertIn("missing_index_db", str(ctx.exception))


class TestRound3CodexR2Regressions(unittest.TestCase):
    """Direct regressions for Codex R2-01 through R2-10 (real archives, no fake passes)."""

    def test_r2_01_withdrawn_protected_quotes_refused_in_stier_and_radar(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            res_dir = state_dir / "research"
            with closing(ra.ResearchArchive(res_dir)) as arch:
                tap = ra.AsyncArchiveTap(arch, flush_batch_size=32, flush_interval_seconds=0.05, min_free_gib=0.0)
                tap.set_protected_contracts({SYM})
                # Real Pulse path: t=1 (12.0), t=2 (10.9 trigger), t=2.2 WITHDRAWN (10.9), t=2.4 (10.5)
                svc, _ = _make_pulse(1.0, tap=tap)
                _send_pulse_quote(svc, 1.0, 12.0, bid_size=5)
                _send_pulse_quote(svc, 2.0, 10.9, bid_size=5)
                _send_pulse_quote(svc, 2.2, 10.9, bid_size=5, extra={"is_busted": True, "revision_status": "WITHDRAWN"})
                _send_pulse_quote(svc, 2.4, 10.5, bid_size=5)
                self.assertTrue(tap.flush(timeout=5.0))
                tap.close(timeout=5.0)

            row_st = {
                "contract_symbol": SYM, "session_date_et": DAY, "entry_option_price": 10.0,
                "exit_option_price": 10.5, "quantity": 1, "fees_usd": 2.0, "realized_pnl_usd": 48.0,
            }
            with patch("s_tier_review.entry._quote_flags", return_value=[]):
                st_res = st.archive_probe(state_dir, st.PULSE, row_st, T0, T0 + timedelta(seconds=10))
            # MUST NOT produce PAIRED +$88 when t=2.2 was withdrawn!
            self.assertEqual(st_res["status"], "REVISION")

        with tempfile.TemporaryDirectory() as td:
            res_dir = Path(td) / "research"
            with closing(ra.ResearchArchive(res_dir)) as arch:
                tap = ra.AsyncArchiveTap(arch, flush_batch_size=32, flush_interval_seconds=0.05, min_free_gib=0.0)
                mgr, _, _, _ = _make_ws(1.0, tap=tap, positions={SYM})
                # Real WS path: t=1.1 WITHDRAWN (10.0), t=1.4 live (12.0)
                _send_ws_quote(mgr, 0.9, 10.0, bid_size=5)
                _send_ws_quote(mgr, 1.1, 10.0, bid_size=5, extra={"is_busted": True, "revision_status": "WITHDRAWN"})
                _send_ws_quote(mgr, 1.4, 12.0, bid_size=5)
                self.assertTrue(tap.flush(timeout=5.0))
                tap.close(timeout=5.0)

            trade = {"legs": [{"symbol": SYM}], "quantity": 1, "entry": {"option_or_spread_price": 10.0}, "costs": {"fees_usd": 2.0}}
            with closing(ResearchIndexReader(res_dir)) as reader:
                out = rr.quote_exit(reader, DAY, trade, T0 + timedelta(seconds=1), T0 + timedelta(seconds=5))
            # MUST reject (never jump over withdrawn t=1.1 to fabricate +$193 at t=1.4!)
            self.assertIsNone(out)

    def test_r2_02_backtest_mixed_source_and_corrupt_sampling_table_and_gap(self) -> None:
        # Mixed source: older REST Bid=9 + newer coalesced WS Bid=12 -> MUST refuse WS 12!
        store = sb.OfflineQuoteStore()
        store.add_quote(contract_symbol=SYM, quoted_at=T0, bid_usd=9.0, ask_usd=9.1,
                        received_at_utc=T0, source_dataset="spx_rest_quote")
        store.add_quote(contract_symbol=SYM, quoted_at=T0 + timedelta(seconds=1), bid_usd=12.0, ask_usd=12.1,
                        received_at_utc=T0 + timedelta(seconds=1), archive_completeness="COALESCED",
                        source_dataset="ws_option_quote")
        out = store.lookup([SYM], T0 + timedelta(seconds=2), max_age_seconds=15.0, session_date_et=DAY)
        self.assertTrue(out["data"].get("unavailable"))
        self.assertEqual(out["data"]["reason"], "COALESCED_WS_QUOTES")

        # Corrupted archive_sampling_intervals schema -> fail closed!
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_record({
                    "record_key": f"ws:{SYM}:1", "dataset": "ws_option_quote", "session_date_et": DAY,
                    "ticker": SYM, "event_at_utc": T0.isoformat(), "received_at_utc": T0.isoformat(),
                    "payload": {"contract_symbol": SYM, "bid_usd": 10.0, "ask_usd": 10.1,
                                "quoted_at": T0.isoformat(), "quote_mode": "live"},
                })
                arch.conn.execute("DROP TABLE archive_sampling_intervals")
                arch.conn.execute("CREATE TABLE archive_sampling_intervals (bad_col TEXT)")
                arch.conn.commit()
                st_bad = sb.load_session_quotes(arch, DAY)
                res_bad = st_bad.lookup([SYM], T0 + timedelta(seconds=2), max_age_seconds=15.0, session_date_et=DAY)
                self.assertTrue(res_bad["data"].get("unavailable"))
                self.assertEqual(res_bad["data"]["reason"], "ARCHIVE_INTEGRITY_CHECK_FAILED")

    def test_r2_03_no_suppression_is_tick_complete_and_prewindow_coalescing_does_not_poison(self) -> None:
        # Two different-price non-protected WS quotes -> zero suppression -> MUST be TICK_COMPLETE!
        mgr, tap, _, _ = _make_ws(1.0)
        _send_ws_quote(mgr, 60.1, 10.0, bid_size=5)
        _send_ws_quote(mgr, 60.4, 12.0, bid_size=5)
        self.assertEqual(len(tap.coalesced), 0)
        self.assertEqual([r["metadata"]["archive_completeness"] for r in tap.records], ["TICK_COMPLETE", "TICK_COMPLETE"])
        self.assertEqual([r["metadata"]["coalescing_policy"] for r in tap.records], ["COALESCE_ELIGIBLE", "COALESCE_ELIGIBLE"])

        # Lab MUST accept this unsuppressed stream as observed Bid 10.0 (not false coalesced_stream!)
        reader = Mock()
        reader.conn = Mock()
        reader.conn.execute.return_value.fetchone.return_value = (1,)
        reader.shard_errors = []
        reader.query_stream_anomalies_window.return_value = []
        reader.has_archive_gap_in_window.return_value = False
        reader.has_sampling_interval_in_window.return_value = False
        reader.query_records_sampled.return_value = (tap.records, {"total_indexed_rows": len(tap.records)})
        reader._shard_cache = {}
        lab_res = le.post_bid(reader, {"engine": "gex_buyer", "contract_symbol": SYM}, T0, T0 + timedelta(minutes=2), minutes=1, ws=True)
        self.assertEqual(lab_res["status"], "observed")
        self.assertEqual(lab_res["bid"], 10.0)

        # Pre-open coalescing (0.0, 0.1) followed by protection at 0.5 -> quote at 1.0 carries prior_count=1
        # S-tier MUST NOT reject [0.5, 5.0] because prior span [0.1, 0.1] is strictly BEFORE window!
        svc, ptap = _make_pulse(1.0)
        _send_pulse_quote(svc, 0.0, 10.0, bid_size=5)
        _send_pulse_quote(svc, 0.1, 10.0, bid_size=3)  # coalesced before open!
        ptap.set_protected_contracts({SYM})
        _send_pulse_quote(svc, 1.0, 12.0, bid_size=5)
        _send_pulse_quote(svc, 2.0, 10.9, bid_size=5)
        _send_pulse_quote(svc, 2.2, 10.9, bid_size=3)
        _send_pulse_quote(svc, 2.4, 10.5, bid_size=5)
        row_st = {"contract_symbol": SYM, "entry_option_price": 10.0, "quantity": 1, "fees_usd": 2.0, "realized_pnl_usd": 48.0}
        res_st = st.replay(st.PULSE, row_st, T0 + timedelta(milliseconds=500), T0 + timedelta(seconds=5), ptap.records)
        self.assertEqual(res_st["status"], "PAIRED")
        self.assertEqual(res_st["net_usd"], 88.0)

    def test_r2_05_nonblocking_close_episode_and_on_status_outside_lock_and_protected_flag(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                tap = ra.AsyncArchiveTap(arch, max_queue_size=16, flush_batch_size=8, flush_interval_seconds=0.5, min_free_gib=0.0)
                try:
                    tap.note_coalesced_quote(
                        dataset="ws_option_quote", session_date_et=DAY, ticker=SYM,
                        event_at_utc=T0.isoformat(), received_at_utc=T0.isoformat(),
                    )
                    # Hold arch._lock for 100ms in another thread; close_coalesced_episode MUST return immediately!
                    locked = threading.Event()
                    def hold_arch():
                        with arch._lock:
                            locked.set()
                            time.sleep(0.1)
                    th = threading.Thread(target=hold_arch)
                    th.start()
                    locked.wait(timeout=1.0)
                    t_s = time.monotonic()
                    tap.close_coalesced_episode("ws_option_quote", DAY, SYM)
                    elapsed_ms = (time.monotonic() - t_s) * 1000.0
                    th.join(timeout=2.0)
                    self.assertLess(elapsed_ms, 50.0)

                    # archive_protected=True passes queue reserved capacity even after set_protected_contracts clears!
                    q = ra._ArchiveQueue(16)
                    for i in range(16):
                        q.put_nowait(("record", {"dataset": "ws_option_quote", "ticker": f"NORM{i}", "metadata": {}}))
                    q.put_nowait(("record", {"dataset": "ws_option_quote", "ticker": SYM, "metadata": {"archive_protected": True}}))
                    # Flow WITHDRAWN also passes reserved capacity!
                    q.put_nowait(("record", {"dataset": "flow_ws_revision", "ticker": "SPX", "metadata": {}, "payload": {"revision_status": "WITHDRAWN"}}))
                    self.assertTrue(tap.flush(timeout=5.0))
                finally:
                    tap.close(timeout=5.0)

        # on_status callback MUST run strictly outside _sub_lock!
        status_lock_free = []
        mgr_ref = []
        def on_st(_s):
            if mgr_ref:
                acq = mgr_ref[0]._sub_lock.acquire(blocking=False)
                status_lock_free.append(acq)
                if acq:
                    mgr_ref[0]._sub_lock.release()
        mgr, _, _, _ = _make_ws(1.0)
        mgr.on_status = on_st
        mgr_ref.append(mgr)
        mgr.pin_strategy_contracts([SYM2])
        self.assertEqual(status_lock_free, [True])

    def test_r2_06_ignition_missing_chunk_utc_norm_flush_false_and_crash_tail(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                # Non-UTC offset (-05:00) normalized to UTC in sampling table
                arch.record_sampling_intervals_batch([{
                    "interval_id": "tz:1", "session_date_et": DAY, "dataset": "ws_option_quote",
                    "ticker": SYM, "sampling_kind": "QUOTE_COALESCE_1S", "heartbeat_seconds": 1.0,
                    "window_start_utc": "2026-12-18T10:00:00-05:00",
                    "window_end_utc": "2026-12-18T10:00:00-05:00",
                    "first_observed_utc": "2026-12-18T10:00:00-05:00",
                    "last_observed_utc": "2026-12-18T10:00:00-05:00",
                    "suppressed_count": 1,
                }])
                with closing(ResearchIndexReader(root)) as reader:
                    self.assertTrue(reader.has_sampling_interval_in_window(
                        dataset="ws_option_quote", session_date_et=DAY, ticker=SYM,
                        start_utc=datetime(2026, 12, 18, 14, 59, 59, tzinfo=UTC),
                        end_utc=datetime(2026, 12, 18, 15, 0, 1, tzinfo=UTC),
                    ))

                # Missing indexed archive_gap_chunks -> ignition_replay.archive_gaps returns __CHECK_ERROR__
                arch.conn.execute(
                    """INSERT INTO archive_gap_chunks (
                        chunk_id, session_date_et, dataset, rel_path, storage_format, record_count,
                        min_window_start_utc, max_window_end_utc, min_created_at_utc, max_created_at_utc,
                        sha256, byte_size, created_at_utc
                    ) VALUES ('gc1', ?, 'flow_ws_revision', 'gap_chunks/nope.jsonl.zst', 'jsonl.zst', 1, ?, ?, ?, ?, '', 0, ?)""",
                    (DAY, T0.isoformat(), T0.isoformat(), T0.isoformat(), T0.isoformat(), T0.isoformat()),
                )
                arch.conn.commit()
                ig_gaps = ignition_replay.archive_gaps(Path(td), DAY)
                self.assertEqual(ig_gaps[0][0], "__CHECK_ERROR__")

                # flush() MUST return False if sampling interval persistence fails!
                tap = ra.AsyncArchiveTap(arch, flush_interval_seconds=0.5, min_free_gib=0.0)
                try:
                    tap.note_coalesced_quote(
                        dataset="ws_option_quote", session_date_et=DAY, ticker=SYM,
                        event_at_utc=T0.isoformat(), received_at_utc=T0.isoformat(),
                    )
                    with patch.object(arch, "record_sampling_intervals_batch", side_effect=OSError("disk err")):
                        self.assertFalse(tap.flush(timeout=2.0))
                finally:
                    tap.close(timeout=2.0)

                # Dead ACTIVE crash marker recovers conservatively past last_activity_utc
                mp = root / "locks" / "tap_active_999999_dead.json"
                mp.parent.mkdir(parents=True, exist_ok=True)
                mp.write_text(json.dumps({
                    "pid": 999999, "status": "ACTIVE",
                    "started_at_utc": f"{DAY}T15:00:00+00:00",
                    "last_activity_utc": f"{DAY}T15:00:01+00:00",
                    "sessions": {DAY: ["ws_option_quote"]},
                }), encoding="utf-8")
                arch.recover_incomplete_taps(now=datetime(2026, 12, 18, 16, 0, tzinfo=UTC))
                g_row = arch.conn.execute(
                    "SELECT window_end_utc FROM archive_gaps WHERE gap_kind='UNCLEAN_SHUTDOWN' AND session_date_et=?",
                    (DAY,),
                ).fetchone()
                self.assertEqual(str(g_row[0]), "2026-12-18T16:00:00+00:00")

    def test_r2_07_08_09_lineage_record_count_rebuild_sha_and_scoped_pruning(self) -> None:
        # Blank --dates whitelist MUST raise (never degrade to --before!)
        with self.assertRaises(ra.ResearchArchiveError):
            ra._parse_dates_arg(" , ")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            day_a = "2026-12-17"
            day_b = "2026-12-18"
            with closing(ra.ResearchArchive(root)) as arch:
                # Two separate chunks on day_a for kA and kB
                arch.append_record({"record_key": "kA", "dataset": "ws_option_quote", "session_date_et": day_a,
                                    "ticker": SYM, "event_at_utc": f"{day_a}T15:00:00+00:00", "payload": {"bid": 1.0}})
                arch.append_record({"record_key": "kB", "dataset": "ws_option_quote", "session_date_et": day_a,
                                    "ticker": SYM, "event_at_utc": f"{day_a}T15:00:01+00:00", "payload": {"bid": 2.0}})
                # Mark kA shard SUPERSEDED WITHOUT shard_replacements lineage -> MUST block!
                first_sid = arch.conn.execute(
                    "SELECT shard_id FROM shards WHERE session_date_et=? ORDER BY rowid ASC LIMIT 1", (day_a,)
                ).fetchone()[0]
                arch.conn.execute("UPDATE shards SET state='SUPERSEDED' WHERE shard_id=?", (first_sid,))
                arch.conn.commit()
                p1 = arch.prune_closed_session_versions(dates=[day_a], dry_run=True, now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC))
                self.assertEqual(p1["blocked"][0]["reason"], "superseded_without_verified_replacement")

                # Restore kA shard to COMPLETE, tamper record_count=999 -> MUST block!
                arch.conn.execute("UPDATE shards SET state='COMPLETE', record_count=999 WHERE shard_id=?", (first_sid,))
                arch.conn.commit()
                p2 = arch.prune_closed_session_versions(dates=[day_a], dry_run=True, now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC))
                self.assertEqual(p2["blocked"][0]["reason"], "shard_record_count_mismatch")

                # Restore record_count=1, plant unrelated `.pruning/day_b/keep.txt` -> apply day_a MUST NOT touch day_b!
                arch.conn.execute("UPDATE shards SET record_count=1 WHERE shard_id=?", (first_sid,))
                arch.conn.commit()
                arch.append_record({"record_key": "kX", "dataset": "ws_option_quote", "session_date_et": day_b,
                                    "ticker": SYM, "event_at_utc": f"{day_b}T15:00:00+00:00", "payload": {"bid": 5.0}})
                unrelated_file = root / "session_versions" / ".pruning" / day_b / "keep.txt"
                unrelated_file.parent.mkdir(parents=True, exist_ok=True)
                unrelated_file.write_text("do-not-delete", encoding="utf-8")

                # Real compact_live_day on day_a records shard_replacements lineage -> prune succeeds with full equivalence!
                cra.compact_live_day(research_dir=root, day=day_a, min_free_gib=0.01)
                p3 = arch.prune_closed_session_versions(dates=[day_a], dry_run=False, verify_shards=True,
                                                        now=datetime(2026, 12, 25, 16, 0, tzinfo=UTC))
                self.assertEqual([x["day"] for x in p3["pruned"]], [day_a])
                self.assertTrue(p3["pruned"][0]["full_key_equivalence_verified"])
                self.assertTrue(unrelated_file.is_file())

                # R2-08: unsynced rebuild MUST reject blank SHA-256 by default
                arch.conn.execute("UPDATE shards SET sha256='' WHERE session_date_et=?", (day_b,))
                arch.conn.commit()
                for sfx in ("", "-wal", "-shm"):
                    Path(f"{root / 'session_versions' / day_b}.sqlite3{sfx}").unlink(missing_ok=True)
                with self.assertRaises(ra.ResearchArchiveError):
                    arch.append_record({"record_key": "kY", "dataset": "ws_option_quote", "session_date_et": day_b,
                                        "ticker": SYM, "event_at_utc": f"{day_b}T15:00:01+00:00", "payload": {"bid": 6.0}})

    def test_r2_10_ttl_before_read_nan_size_and_ws_epoch_in_pulse(self) -> None:
        # TTL checked BEFORE reusing entry
        flt = ra.OptionQuoteArchiveFilter(heartbeat_seconds=1.0, ttl_seconds=1.0)
        with patch("research_archive.time.monotonic", return_value=10.0):
            self.assertTrue(flt.evaluate(dataset="ws_option_quote", symbol=SYM, bid=1.0, ask=1.1,
                                         state_sig=("live",), event_dt=T0)["archive"])
        with patch("research_archive.time.monotonic", return_value=10000.0):
            dec = flt.evaluate(dataset="ws_option_quote", symbol=SYM, bid=1.0, ask=1.1,
                               state_sig=("live",), event_dt=T0)
            self.assertTrue(dec["archive"])
            self.assertEqual(dec["reason"], "first_or_reset")
            self.assertEqual(flt.stats()["evicted"], 1)

        # Pulse NaN bid_size does NOT crash and records INVALID_SIZE_VALUE
        svc, tap = _make_pulse(1.0)
        _send_pulse_quote(svc, 0.0, 10.0, bid_size=float("nan"))
        self.assertEqual(len(tap.anomalies), 1)
        self.assertEqual(tap.anomalies[0]["gap_kind"], "INVALID_SIZE_VALUE")

        # WS market_epoch change invalidates Pulse filter baseline even in same LIVE mode
        mgr, _, _, _ = _make_ws(1.0)
        svc2, tap2 = _make_pulse(1.0, ws_manager=mgr)
        _send_pulse_quote(svc2, 0.0, 10.0, bid_size=5)
        self.assertFalse(svc2._quote_archive_filter.evaluate(
            dataset="pulse_option_quote", symbol=SYM, bid=10.0, ask=10.1, bid_size=3, ask_size=5,
            state_sig=(True, "LIVE", "unknown", None, None, None, None, None, None),
            event_dt=T0 + timedelta(milliseconds=100), epoch=(DAY, "LIVE", mgr.market_epoch),
        )["archive"])
        with mgr._sub_lock:
            mgr._market_epoch += 1
            mgr._publish_dispatch_snapshot_locked()
        _send_pulse_quote(svc2, 0.2, 10.0, bid_size=3)
        self.assertEqual(len(tap2.records), 2)

    def test_adversarial_p1_fixes_equiv_limit_gap_chunk_and_negative_count(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "research"
            with closing(ra.ResearchArchive(root)) as arch:
                arch.append_record({
                    "record_key": "k1", "dataset": "ws_option_quote", "session_date_et": DAY,
                    "ticker": SYM, "event_at_utc": T0.isoformat(), "payload": {"bid": 1.0},
                })
                # 1) Above max_equivalence_keys -> MUST fail closed (NOT silently skip equivalence!)
                sv_path = root / "session_versions" / f"{DAY}.sqlite3"
                res = arch._inspect_day_prune_eligibility(
                    db_path=sv_path, day=DAY, size_bytes=1024, today_et="2026-12-25",
                    verify_shards=True, max_equivalence_keys=0,
                )
                self.assertFalse(res["eligible"])
                self.assertEqual(res["reason"], "equivalence_check_exceeded_limit")

                # 2) verify_and_read_shard rejects negative record_count
                srow = dict(arch.conn.execute("SELECT shard_id, rel_path, sha256, record_count, storage_format FROM shards LIMIT 1").fetchone())
                srow["record_count"] = -1
                with self.assertRaises(ra.ResearchArchiveError):
                    ra.verify_and_read_shard(root, srow, require_sha256=True)

                # 3) _iter_source_gaps_for_day rejects blank SHA-256 & non-dict JSON
                gc_dir = root / "gap_chunks" / DAY
                gc_dir.mkdir(parents=True, exist_ok=True)
                gc_file = gc_dir / "bad.jsonl.zst"
                with ra._open_chunk_text_write(gc_file, "jsonl.zst") as fh:
                    fh.write("[1, 2, 3]\n")
                gc_sha = ra._file_sha256(gc_file)
                arch.conn.execute(
                    """INSERT INTO archive_gap_chunks (
                        chunk_id, session_date_et, dataset, rel_path, storage_format, record_count,
                        min_window_start_utc, max_window_end_utc, min_created_at_utc, max_created_at_utc,
                        sha256, byte_size, created_at_utc
                    ) VALUES ('gcb1', ?, 'ws_option_quote', ?, 'jsonl.zst', 1, ?, ?, ?, ?, '', ?, ?)""",
                    (DAY, f"gap_chunks/{DAY}/bad.jsonl.zst", T0.isoformat(), T0.isoformat(), T0.isoformat(), T0.isoformat(), gc_file.stat().st_size, T0.isoformat()),
                )
                arch.conn.commit()
                with self.assertRaises(ra.ResearchArchiveError):
                    list(cra._iter_source_gaps_for_day(arch.conn, root, DAY))

                # With valid SHA, non-dict line still raises in both compaction AND spx_backtest!
                arch.conn.execute("UPDATE archive_gap_chunks SET sha256=? WHERE chunk_id='gcb1'", (gc_sha,))
                arch.conn.commit()
                with self.assertRaises(ra.ResearchArchiveError):
                    list(cra._iter_source_gaps_for_day(arch.conn, root, DAY))
                st_bt = sb.load_session_quotes(arch, DAY)
                self.assertIsNotNone(st_bt.sampling_check_error)
                lk = st_bt.lookup([SYM], T0 + timedelta(seconds=1), max_age_seconds=15.0, session_date_et=DAY)
                self.assertTrue(lk["data"].get("unavailable"))
                self.assertEqual(lk["data"]["reason"], "ARCHIVE_INTEGRITY_CHECK_FAILED")


if __name__ == "__main__":
    unittest.main()
