"""Offline regressions for multiplexed WS input, tail buffering and the final Discord embed."""
from datetime import datetime, timedelta, timezone
import io
import json
import urllib.error
from pathlib import Path
import queue
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from discord_notifier import build_payload
from nightwatch_stream import NightwatchStreamManager, SimpleWebSocketClient, WebSocketClosed
from tail_discord import (TailDiscordDispatcher, build_tail_checkpoint_event,
                          build_tail_summary_event, enqueue_tail_outbox_conn)
from tail_engine import evaluate_checkpoint, minute_grade
from tail_observer import TailObserverRuntime, TailObserverStore, _PendingQuotes

DAY = "2026-12-16"
NOW = datetime(2026, 12, 16, 20, 51, 0, 100000, tzinfo=timezone.utc)


def checkpoint(bull=True, second=False, sparse=False):
    now = NOW + timedelta(minutes=4 if second else 0)
    sign = 1 if bull else -1
    spot = 6980 + sign * (6 if second else 1)
    ticks = []
    for i in range(0, 61 if second else 60, 7 if sparse else 1):
        ev = now.replace(microsecond=0) - timedelta(seconds=60 - i)
        ticks.append(dict(ingest_seq=i+1, symbol="SPX", price=spot - sign * 8 * max(0, 59-i)/59,
                          connection_epoch=1, event_at_utc=ev.isoformat(),
                          received_at_utc=(ev + timedelta(milliseconds=20)).isoformat(),
                          available_at_utc=(ev + timedelta(milliseconds=25)).isoformat()))
    ts = (now - timedelta(milliseconds=200)).isoformat()
    quotes = {}
    atm = spot - sign
    for right, strike in [("C", atm), ("P", atm), ("C" if bull else "P", atm + sign * 5)]:
        sym = f"SPXW261216{right}{strike * 1000:08d}"
        quotes[sym] = dict(status="VALID", confirmed=True, connection_epoch=1, quote_mode="live",
                           bid=1.20, ask=1.30, event_at_utc=ts, received_at_utc=ts, available_at_utc=ts)
    return evaluate_checkpoint(session_date_et=DAY, checkpoint_id="CP_55" if second else "CP_51",
                               mode="LIVE", issued_at=now, index_ticks=ticks, quote_states=quotes,
                               prior_checkpoints={"CP_51": checkpoint(bull)} if second else {},
                               active_epoch=1, confirmed_contracts=set(quotes),
                               flow_health_override=dict(status="OK", call_premium_usd=90000 if bull else 0,
                                                         put_premium_usd=0 if bull else 90000))


class TailDeliveryTests(unittest.TestCase):
    def test_one_read_keeps_multiple_frames_ping_and_close(self):
        ws = SimpleWebSocketClient("wss://example.invalid", [])
        ws._sock = Mock()
        ws._sock.recv.side_effect = [b'\x81\x07{"a":1}\x89\x01p\x81\x07{"b":2}\x88\x02\x03\xe8', TimeoutError()]
        with patch.object(ws, "send_pong") as pong:
            self.assertEqual(ws.recv_message(timeout=1), {"a": 1})
            pong.assert_called_once_with(b"p")
            first = ws.message_received_at
            self.assertEqual(ws.recv_message(timeout=1), {"b": 2})
            self.assertEqual(first, ws.message_received_at)
            with self.assertRaisesRegex(WebSocketClosed, "1000"):
                ws.recv_message(timeout=1)
        self.assertEqual(ws._sock.recv.call_count, 1)
        self.assertEqual((ws.text_decoded, ws.text_delivered, ws.batched_extra), (2, 2, 1))

    def test_split_text_with_interleaved_ping_and_next_frame(self):
        ws = SimpleWebSocketClient("wss://example.invalid", [])
        ws._sock = Mock()
        ws._sock.recv.side_effect = [b'\x01\x04{"', b'a"\x89\x01p\x80\x03:1}\x81\x02{}']
        self.assertEqual(ws.recv_message(), {"a": 1})
        self.assertEqual(ws.recv_message(), {})
        self.assertEqual(ws._sock.sendall.call_count, 1)

    def test_many_acks_per_request_and_recenter(self):
        events = []
        stream = NightwatchStreamManager("", DAY, Mock(), Mock(), Mock(), on_tail_event=events.append)
        ws = Mock()
        names = [f"SPXW261216C{6900000 + i*5000:08d}" for i in range(50)]
        stream._sync_contracts(ws, names)

        def ack(rid, names, kind="subscribed"):
            stream._dispatch_message("market", dict(type=kind, id=rid, contracts=names))

        ack("opt-1", ["unrelated"])
        ack("opt-1", names[:1], "unsubscribed")
        ack("opt-1", names[:1])
        ack("opt-1", names[:1])
        self.assertEqual(stream._confirmed, {names[0]})
        for name in names[1:]:
            ack("opt-1", [name])
        self.assertEqual(len(events), 50)
        self.assertEqual(stream._confirmed_snapshot, set(names))
        self.assertFalse(stream._pending)
        stream._sync_contracts(ws, names[2:])
        self.assertFalse(stream._confirmed.intersection(names[:2]))
        ack("opt-2", names[:1], "unsubscribed")
        stream._sync_contracts(ws, names)
        ack("opt-3", names[:2])
        ack("opt-2", names[1:2], "unsubscribed")
        self.assertEqual(stream._confirmed_snapshot, set(names))

    def test_burst_coalesces_by_symbol_preserving_order_and_invalid_latest(self):
        q = _PendingQuotes(2)
        for i in range(10000):
            self.assertEqual(q.offer(0, i, dict(symbol=str(i % 2), epoch=1, bid=1)), i >= 2)
        self.assertTrue(q.offer(0, 10000, dict(symbol="0", epoch=1, bid=None)))
        with self.assertRaises(queue.Full):
            q.offer(0, 10001, dict(symbol="other", epoch=1))
        self.assertEqual(q.get_nowait()[0], 9999)
        self.assertIsNone(q.get_nowait()[1]["bid"])
        self.assertTrue(q.empty())

    def test_queue_accounting_with_paused_writer_and_bad_last_quote(self):
        gate = threading.Event()
        original = TailObserverRuntime._worker_loop

        def delayed_start(runtime):
            gate.wait(5)
            original(runtime)

        with tempfile.TemporaryDirectory() as tmp, patch.object(TailObserverRuntime, "_worker_loop", delayed_start):
            obs = TailObserverRuntime(db_path=Path(tmp) / "db", session_date_et=DAY, enable_scheduler=False,
                                      now_fn=lambda: NOW, quote_queue_size=2, out_dir=None)
            try:
                for i in range(10000):
                    obs.ingest_raw_event(dict(domain="option_quote", symbol=f"SPXW261216{'CP'[i%2]}06980000",
                                              raw_ts=NOW.isoformat(), received_at=NOW, epoch=0,
                                              confirmed=True, outer_mode="live", bid=1, ask=0 if i == 9999 else 1.2))
                self.assertEqual(obs.accounting_snapshot()["option_quote"],
                                 dict(received=10000, coalesced=9998, dropped=0, pending=2, persisted=0, rejected=0))
                gate.set()
                obs.flush()
                self.assertEqual(obs.accounting_snapshot()["option_quote"]["persisted"], 2)
                rows = obs.store.conn.execute("SELECT status FROM quote_snapshots ORDER BY symbol").fetchall()
                self.assertEqual([r[0] for r in rows], ["VALID", "REJECTED"])
            finally:
                gate.set()
                obs.close()

    def test_epoch_and_control_or_freeze_boundary(self):
        q = _PendingQuotes(3)
        for seq, (gen, ep) in enumerate([(0, 1), (1, 1), (1, 2)]):
            self.assertFalse(q.offer(gen, seq, dict(symbol="A", epoch=ep)))
        self.assertEqual([q.get_nowait()[0] for _ in range(3)], [0, 1, 2])

    def test_complete_minutes_select_one_contract_each_way(self):
        for bull, title, be in [(True, "6985 Call", "6,986.30"), (False, "6975 Put", "6,973.70")]:
            event = build_tail_checkpoint_event(checkpoint(bull))
            embed = build_payload(event)["embeds"][0]
            self.assertIn(title, embed["title"])
            text = str(embed["fields"])
            for match in ["$130.00", "5.30", "8.00", be, "可能全部损失"]:
                self.assertIn(match, text)
            self.assertNotIn("expired_view", text)

    def test_55_requires_continuation(self):
        snap = checkpoint(False, second=True)
        self.assertIn("6970 Put", build_tail_checkpoint_event(snap)["embed_title"])
        snap["stage_b"]["period_55_hypothesis"]["verdict"] = "NOT_CONFIRMED"
        self.assert_skip(snap)

    def assert_skip(self, snap):
        event = build_tail_checkpoint_event(snap)
        self.assertIsNone(event["direction"])
        self.assertNotIn("candidate_valid_until_utc", event)
        self.assertNotIn("SPXW", str(build_payload(event)))
        self.assertIn("观望", event["embed_title"])

    def test_skip_bad_data_and_conflicting_signals(self):
        sparse = checkpoint(sparse=True)
        self.assert_skip(sparse)
        self.assertIn("9/60", str(build_payload(build_tail_checkpoint_event(sparse))))
        for updates in [dict(ask=0.9), dict(ask=6, bid=5.95), dict(symbol="SPXW261217C06985000"),
                        dict(symbol="SPY261216C06985000"), dict(ask=float("nan")),
                        dict(quoted_at_utc=(NOW-timedelta(seconds=3)).isoformat()),
                        dict(available_at_utc=(NOW+timedelta(milliseconds=1)).isoformat())]:
            with self.subTest(updates=updates):
                snap = checkpoint()
                snap["straddle_space"]["otm_calls"][0].update(updates)
                self.assert_skip(snap)
        for key, changes in [("stage_b", dict(comparison=dict(label="CONFLICT"))),
                             ("stage_c", dict(flow_vote=0)), ("stage_c", dict(spread=20)),
                             ("straddle_space", dict(status="UNAVAILABLE")),
                             ("straddle_space", dict(otm_calls=[]))]:
            snap = checkpoint()
            snap[key].update(changes)
            self.assert_skip(snap)

    def test_reference_is_display_only_even_with_full_coverage(self):
        snap = checkpoint(False)
        m = snap["minutes"]["m50"]
        self.assertEqual(minute_grade(snap)[0], "A")
        snap["status"] = "OBSERVED_PARTIAL"
        m.update(verified_minute=False, quality_class="OBSERVED_ONLY",
                 unavailable_reasons=["DELAY_3915MS_GT_2000MS"])
        m["observed"]["max_delay_ms"] = 3915
        snap["stage_b"]["baseline"].update(status="UNAVAILABLE", direction=None)
        frozen = json.dumps(snap)
        self.assert_skip(snap)
        card = str(build_tail_checkpoint_event(snap)["embed_fields"])
        for token in ("B 仅参考", "偏空", "60/60", "3.915 秒"):
            self.assertIn(token, card)
        self.assertEqual(json.dumps(snap), frozen)

    def test_grade_boundaries_and_c_suppresses_hints(self):
        snap = checkpoint()
        snap["status"] = "OBSERVED_PARTIAL"
        m = snap["minutes"]["m50"]
        m.update(verified_minute=False, quality_class="OBSERVED_ONLY",
                 unavailable_reasons=["SECONDS_57_OF_60", "DELAY_5000MS_GT_2000MS"])
        obs = m["observed"]
        obs.update(distinct_source_seconds=57, max_gap_sec=2, max_delay_ms=5000)
        self.assertEqual(minute_grade(snap)[0], "B")
        for key, bad in [("distinct_source_seconds", 56), ("max_delay_ms", 5001),
                         ("max_gap_sec", 2.001), ("first_source_ts", obs["last_source_ts"]),
                         ("last_source_ts", obs["first_source_ts"]), ("sample_high", None)]:
            with self.subTest(key=key), patch.dict(obs, {key: bad}):
                self.assertEqual(minute_grade(snap)[0], "C")
                self.assert_skip(snap)
                self.assertNotIn("偏多", str(build_tail_checkpoint_event(snap)))
        for bad in [dict(epochs=[1, 2]), dict(quality_class="UNAVAILABLE"),
                    dict(unavailable_reasons=["INDEX_GAP"])]:
            with patch.dict(m, bad):
                self.assertEqual(minute_grade(snap)[0], "C")
        with patch.dict(snap, status="MISSED"):
            self.assertEqual(minute_grade(snap)[0], "C")

    def test_recap_orders_windows_and_excludes_close(self):
        a, b = checkpoint(second=True), checkpoint(False)
        b["status"] = "OBSERVED_PARTIAL"
        m = b["minutes"]["m50"]
        m.update(verified_minute=False, quality_class="OBSERVED_ONLY",
                 unavailable_reasons=["SECONDS_59_OF_60"])
        m["observed"].update(distinct_source_seconds=59, max_gap_sec=2)
        b["stage_b"]["baseline"].update(status="UNAVAILABLE", direction=None)
        close = dict(a, checkpoint_id="CP_61")
        event = build_tail_summary_event(dict(session_date_et=DAY, checkpoints=[close, a, b]))
        text = str(build_payload(event))
        self.assertLess(text.index("15:51"), text.index("15:55"))
        for token in ("119/420", "A 完整 1", "B 仅参考 1", "偏空 -8.00", "偏多 +8.00"):
            self.assertIn(token, text)

    def test_close_and_recap_are_not_trade_cards(self):
        snap = checkpoint()
        snap["checkpoint_id"] = "CP_61"
        snap["label_et"] = "16:01 ET"
        for event in [build_tail_checkpoint_event(snap),
                      build_tail_summary_event(dict(session_date_et=DAY, checkpoints=[checkpoint(sparse=True), snap]))]:
            text = str(build_payload(event))
            for token in ("SPXW", "UNAVAILABLE", "OBSERVED_PARTIAL", "CP_61", "0/0"):
                self.assertNotIn(token, text)

    def test_retry_suppresses_stale_pick_and_keeps_same_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "outbox.db"
            store = TailObserverStore(path)
            event = build_tail_checkpoint_event(checkpoint())
            with store.conn:
                enqueue_tail_outbox_conn(store.conn, outbox_id="x", run_id="r", session_date_et=DAY,
                                         event_kind="tail_card", event_payload=event, created_at_utc=NOW,
                                         expires_at_utc=NOW+timedelta(seconds=120))
            store.close()
            clock = [NOW]
            opener = Mock(side_effect=[
                urllib.error.HTTPError("https://example.invalid/", 429, "limited", {"Retry-After": "3"}, io.BytesIO(b"{}")),
                io.BytesIO(b'{"id":"fake"}'),
            ])
            dispatcher = TailDiscordDispatcher(db_path=path, now_fn=lambda: clock[0], opener=opener,
                                               discord_db_path=Path(tmp) / "deliveries.db")
            with patch("discord_notifier._strict_webhook_url", return_value="https://example.invalid/"):
                self.assertEqual(dispatcher.drain_once(), 1)
                clock[0] += timedelta(seconds=3)
                self.assertEqual(dispatcher.drain_once(), 1)
                first, retry = [json.loads(c.args[0].data)["embeds"][0] for c in opener.call_args_list]
                self.assertIn("6985 Call", first["title"])
                self.assertNotIn("6985", json.dumps(retry))
                self.assertIn("已过期", str(retry))
                self.assertIn("观望", retry["title"])
