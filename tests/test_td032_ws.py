"""Offline TD-032. Synthetic prices exercise mechanics only."""
import json
import multiprocessing
import queue
import socket
import tempfile
import time
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from nightwatch_stream import NightwatchStreamManager, SimpleWebSocketClient
from tape_research.pool import Pool
from tape_research.rules import hours, iso, Quote
from tape_research.ws_bridge import Publisher
from tape_research.ws_consumer import listen, publish, run
from tape_research.ws_experiment import Experiment, parse

DAY = date(2026, 12, 14)
T = hours(DAY)[0]+1800
SYM = "QQQ270115P00677000"
BASE = "SPXW261214C06950000"
NAMES = tuple(f"QQQ270115P{677000+i:08d}" for i in range(28))


def quote(at, mid=10, sym=SYM, **changes):
    return dict(dict(contract_symbol=sym, quoted_at=iso(at), bid_usd=mid-.1, ask_usd=mid+.1,
                     bid_size=4, ask_size=4), **changes)


class Replay(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)/"experiment.sqlite3"
        self.seq = 0
        self.epoch = 1
        self.open(T-3)
        self.entry()

    def open(self, at):
        self.x = Experiment(self.path, at)
        self.addCleanup(self.x.db.close)
        self.sql = self.x.db.execute

    def entry(self, sym=SYM, at=T-2):
        self.sym = sym
        with self.x.db:
            self.sql("INSERT INTO signals VALUES('a',?,?,?,'WAIT')", (sym, at-3, at-3))
        self.rows(at, 10)
        # Review section 5 explicitly fixes one contract. Production uses quantity().
        self.assertEqual(self.sql("SELECT qty FROM entries").fetchone()[0], 2)
        with self.x.db:
            self.sql("UPDATE entries SET qty=1")

    def packet(self, at, kind, data, **kw):
        self.seq += 1
        packet = [kind, self.epoch, self.seq, kw.get("gen", self.x.generation),
                  at, kw.get("mono", at), data]
        self.x.consume(packet, kw.get("visible", at), kw.get("vm", at), kw.get("dm", at))
        return packet

    def rows(self, at, *mids, **kw):
        rows = [(i, self.sym, kw.get("ack", "live"), quote(kw.get("source", at), mid, self.sym,
                                                         **kw.get("fields", {})))
                for i, mid in enumerate(mids)]
        return self.packet(at, "ROWS", (kw.get("mode", "live"), None, rows), **kw)

    def beat(self, at):
        self.packet(at, "HEARTBEAT", at)

    def results(self):
        return {(r["freq"], r["trail"], r["pricing"]): (r["status"], r["closed"], r["net"])
                for r in self.sql("SELECT * FROM results")}

    def check_path(self, prices, expected):
        for dt, mid in zip((15, 22, 28, 34, 45, 75), prices):
            if dt == 75:
                self.beat(T+60)
            self.rows(T+dt, mid)
        results = self.results()
        self.assertEqual(len(results), 12)
        for (freq, trail, pricing), result in results.items():
            row = expected.get((freq, trail))
            if not row:
                self.assertEqual(result, ("OPEN", None, None))
            else:
                reason, when, mid, bid = row
                self.assertEqual(result, (reason, T+when, mid if pricing == "MID" else bid))

    def test_A(self):
        self.check_path([10, 20, 17.5, 15, 15, 11.5], {
            ("30s", 10): ("TRAIL", 75, 148.7, 128.7), ("30s", 20): ("TRAIL", 75, 148.7, 128.7),
            ("EVENT", 10): ("TRAIL", 28, 748.7, 728.7), ("EVENT", 20): ("TRAIL", 34, 498.7, 478.7)})

    def test_B(self):
        self.check_path([10, 7.5, 10.5, 11, 14, 19], {
            ("EVENT", t): ("STOP", 22, -251.3, -271.3) for t in (10, 20)})

    def test_change_only_and_late_scheduler(self):
        self.rows(T+15, 10)
        self.rows(T+22, 20)
        self.rows(T+25, 15)
        self.beat(T+40)
        self.rows(T+46, 25)
        self.assertEqual(tuple(self.sql("SELECT quality,quote_age_at_check_sec FROM checks WHERE slot=?",
                                        (T+45,)).fetchone()), ("NO_CHANGE_CARRY", 20))
        self.beat(T+60)
        self.rows(T+75, 11.5)
        self.assertEqual(self.results()["30s", 20, "MID"], ("TRAIL", T+75, 148.7))
        self.assertEqual(self.results()["60s", 20, "MID"][0], "OPEN")

    def test_batch_and_restart(self):
        p = self.rows(T+22, 20, 17.5)
        self.assertEqual(self.results()["EVENT", 10, "MID"], ("TRAIL", T+22, 748.7))
        self.assertEqual(self.sql("SELECT max(peak) FROM states WHERE freq!='EVENT'").fetchone()[0], 10)
        self.assertEqual(self.sql("SELECT row_idx FROM states WHERE freq='EVENT' AND trail=10").fetchone()[0], 1)
        self.open(T+23)
        self.x.consume(p, T+24, T+24, T+24)
        self.assertEqual(self.sql("SELECT count(*) FROM exits").fetchone()[0], 2)
        self.assertEqual(self.sql("SELECT count(*) FROM events").fetchone()[0], 3)
        self.assertEqual(self.sql("SELECT review FROM entries").fetchone()[0], 1)

    def test_zero_drawdown(self):
        for i, mid in enumerate((10, 12.9, 13, 20)):
            self.rows(T+i, mid)
        self.assertEqual(self.sql("SELECT sum(zero_drawdown) FROM exits").fetchone()[0], 4)
        self.assertEqual([r[0] for r in self.sql("SELECT zero_drawdown FROM summary WHERE freq='EVENT'")], [1]*4)

    def test_gap_reasons(self):
        for i, kind in enumerate(("DISCONNECT", "OVERFLOW", "snapshot", "missing", "epoch", "timeout")):
            at = T+60*i
            self.rows(at, 11)
            self.rows(at+15, 11)
            if kind == "snapshot":
                self.rows(at+25, 7, mode="snapshot")
            elif kind == "missing":
                self.seq += 1
                self.rows(at+25, 7)
            elif kind == "epoch":
                self.epoch += 1
                self.beat(at+25)
            elif kind != "timeout":
                self.x.consume(["RESEARCH_GAP", kind], at+25, at+25, at+25)
            self.x.tick(at+45, at+45)
            self.assertEqual(self.sql("SELECT quality FROM checks WHERE slot=?", (at+45,)).fetchone()[0],
                             "GAP", kind)
        self.assertEqual(self.sql("SELECT count(*) FROM exits").fetchone()[0], 0)
        self.assertEqual(self.sql("SELECT review FROM entries").fetchone()[0], 1)

    def test_reject(self):
        self.rows(T-2, 7)
        self.rows(T, 10, source=T+.2)
        self.rows(T+1, 7, source=T)
        self.rows(T+2, 7, source=T+4)
        self.rows(T+3, 7, ack=None)
        for i, bad in enumerate([dict(bid_usd=True), dict(ask_usd=float("nan")), dict(bid_size=0),
                                 dict(ask_size=False), dict(bid_size=-1), dict(ask_usd=float("inf")),
                                 dict(bid_usd=0), dict(is_busted=True), dict(revision_status="WITHDRAWN")]):
            self.rows(T+4+i, 7, fields=bad)
        reasons = [r[0] for r in self.sql("SELECT quality FROM events ORDER BY batch_seq")]
        self.assertEqual(reasons, ["OK", "BEFORE_ENTRY", "OK", "REVERSED_QUOTE", "CLOCK_SKEW_REJECT",
                                   "NOT_LIVE"]+["BAD_BOOK"]*7+["WITHDRAWN"]*2)
        self.assertFalse(self.sql("SELECT * FROM exits").fetchall())
        for age in (-1, -.2, 15):
            self.assertEqual(parse(quote(T-age), T)[1], "OK")
        for age in (-2, 15.01):
            self.assertEqual(parse(quote(T-age), T)[1], "CLOCK_SKEW_REJECT")

    def test_mono_and_late_visibility(self):
        self.rows(T+10, 11)
        self.rows(T+12, 7, mono=T+12.001)
        self.rows(T+13, 7, dm=T+12.999)
        self.rows(T+14, 11)
        self.rows(T+14.5, 7, visible=T+16, vm=T+16, dm=T+17)
        self.assertEqual(self.results()["60s", 10, "MID"][0], "OPEN")
        self.assertEqual(self.results()["EVENT", 10, "MID"][0], "STOP")
        self.assertEqual(self.sql("SELECT count(*) FROM gaps WHERE reason='MONOTONIC_REJECT'").fetchone()[0], 2)

    def test_downgrade_latches_until_confirmed_new_epoch(self):
        self.rows(T, 20)
        self.rows(T+1, 7, mode="snapshot")
        self.rows(T+2, 7)
        self.assertFalse(self.sql("SELECT * FROM exits").fetchall())
        self.epoch += 1
        self.rows(T+3, 7, ack=None)
        self.assertFalse(self.sql("SELECT * FROM exits").fetchall())
        self.rows(T+4, 16)
        self.assertEqual(self.results()["EVENT", 20, "MID"], ("TRAIL", T+4, 598.7))

    def test_overnight(self):
        self.rows(T, 20)
        self.x.tick(T+26, T+26)
        self.epoch += 1
        when = hours(date(2026, 12, 15))[0]+1
        self.rows(when, 16)
        self.assertEqual(self.results()["EVENT", 10, "MID"], ("TRAIL", when, 598.7))
        self.assertEqual(self.results()["60s", 20, "MID"][0], "OPEN")

    def test_gap_invalidates_old_generation(self):
        self.rows(T, 11)
        old = self.x.generation
        self.x.consume(["RESEARCH_GAP", "OVERFLOW"], T+2, T+2, T+2)
        self.rows(T+4, 7, gen=old)
        self.x.tick(T+15, T+15)
        self.assertFalse(self.sql("SELECT * FROM exits").fetchall())
        self.assertEqual(self.sql("SELECT quality FROM checks LIMIT 1").fetchone()[0], "GAP")
        self.rows(T+16, 7)
        self.assertEqual(self.results()["EVENT", 10, "MID"][0], "STOP")

    def test_due(self):
        close = hours(date(2026, 12, 23))[1]
        self.x.tick(close-680, close-680)
        self.rows(close-650, 10)
        self.x.tick(close-595, close-595)
        self.assertEqual(self.sql("SELECT count(*) FROM exits").fetchone()[0], 0)
        self.rows(close-585, 10)
        self.assertEqual(set(self.results().values()), {("TIME", close-585, -1.3), ("TIME", close-585, -21.3)})

    def test_final(self):
        close = hours(date(2026, 12, 23))[1]
        self.x.tick(close-1, close-1)
        self.rows(close, 10)
        self.assertEqual(self.sql("SELECT count(*) FROM exits WHERE net IS NOT NULL").fetchone()[0], 12)

    def test_short_session(self):
        self.path = Path(self.temp.name)/"short.sqlite3"
        day = date(2026, 11, 27)
        op, close = hours(day)
        self.assertEqual(close-op, 210*60)
        self.open(op)
        self.entry("QQQ261127P00677000", op+30)
        self.rows(close-15, 11)
        self.x.tick(close, close)
        self.assertEqual(set(self.results().values()), {("UNRESOLVED", None, None)})

    def test_pool_read_only_and_slot(self):
        file = Path(self.temp.name)/"pool.sqlite3"
        pool = Pool(file)
        close = hours(date(2026, 12, 23))[1]
        with pool.db:
            pool.db.execute("INSERT INTO candidates VALUES('b',?,?,?,?,'NO_QUOTE')", (BASE,T,T,T))
            pool.db.execute("INSERT INTO candidates VALUES('c',?,?,?,?,'WAIT')", (SYM,T,T,T))
        pool.step(T+2, {SYM: ("REST", Quote(T+1, T+1, 9.9, 10.1))})
        pool.step(close-595, {SYM: ("REST", Quote(close-596, close-596, 9.9, 10.1))}, close-645)
        self.assertEqual(pool.db.execute("SELECT count(*) FROM books WHERE status='OPEN'").fetchone()[0], 4)
        pool.db.close()
        before = file.read_bytes()
        self.assertIn(BASE, self.x.refresh(file, T+3))
        self.assertEqual(file.read_bytes(), before)
        self.assertEqual(self.sql("SELECT count(*) FROM entries").fetchone()[0], 1)


class Dispatch(unittest.TestCase):
    def manager(self, enabled):
        self.ws = Mock(last_wire_mono=time.monotonic(), message_received_mono=0)
        self.archive = Mock()
        self.quotes = []
        self.tail = []
        m = NightwatchStreamManager("", str(DAY), Mock(), self.quotes.append, Mock(),
                                    archive_tap=self.archive, on_tail_event=self.tail.append, tape_ws=enabled)
        m._market_ws = self.ws
        self.m = m
        if enabled:
            self.r = m._research
            self.r.publisher.connected = True
            self.lease(NAMES)
        self.now = time.monotonic()

    def lease(self, names):
        self.r.publisher.snapshot = (time.monotonic()+5, "g", names)

    def send(self, **msg):
        self.m._dispatch_message("market", msg, received_at=datetime.fromtimestamp(T, timezone.utc))

    def sync(self, base):
        self.m._sync_contracts(self.ws, base)

    def tick(self, delay=.3):
        self.now += delay
        self.m._research_tick(self.ws, self.now)

    def sent(self):
        return [c.args[0] for c in self.ws.send_json.call_args_list]

    def ack(self, item):
        self.send(**dict(item, type=item["type"]+"d", mode="live"))

    def trace(self, enabled):
        self.manager(enabled)
        m = self.m
        self.sync([BASE])
        self.assertEqual(len(self.sent()), 1)
        self.ack(self.sent()[0])
        if enabled:
            for _ in range(4):
                self.tick()
                self.ack(self.sent()[-1])
            self.assertEqual(self.r.active, set(NAMES))
            self.assertTrue(set(NAMES).isdisjoint(m.archive_protected_contracts | m._confirmed | m._archive_only))
            self.send(channel="option-quotes", rows=[quote(T)])
            self.assertIsNone(m._status["last_quote_at"])
            self.send(channel="option-quotes", type="error", id="res-opt-999")
            self.assertIsNone(m._status["last_error"])
        self.send(channel="option-quotes", rows=[quote(T, sym=BASE)] + ([quote(T)] if enabled else []))
        m.pin_strategy_contracts([SYM])
        self.assertEqual(m._dashboard_contracts, (BASE,))
        self.assertEqual(m._owners[SYM], {"baseline", "research"} if enabled else {"baseline"})
        self.ack(self.sent()[-1])
        self.send(channel="option-quotes", rows=[quote(T)])
        if enabled:
            self.lease(())
            self.tick()
            self.assertEqual(m._owners[SYM], {"baseline"})
            self.assertNotIn(SYM, self.sent()[-1]["contracts"])
            self.ack(self.sent()[-1])
            self.send(channel="option-quotes", rows=[quote(T, sym=NAMES[-1])])
        self.sync([BASE, "X"])
        self.send(id=self.sent()[-1]["id"], channel="option-quotes", type="subscribe_rejected", contracts=["X"])
        self.assertNotIn(self.sent()[-1]["id"], m._pending)
        self.sync([BASE])
        self.send(id=self.sent()[-1]["id"], channel="option-quotes", type="unsubscribe_rejected", contracts=["X"])
        self.sync([BASE]+[f"B{i}" for i in range(188)])
        if enabled:
            self.lease(NAMES)
            self.tick()
            self.assertEqual(self.r.active, {SYM})
        return ([p for p in self.sent() if p["id"].startswith("opt-")], self.quotes,
                [{k: v for k, v in t.items() if k != "received_at"} for t in self.tail],
                [(c.kwargs["dataset"], c.kwargs["payload"]) for c in self.archive.tap_record.call_args_list],
                m._confirmed, m._status)

    def test_zero_difference(self):
        off = self.trace(False)
        self.assertEqual(off, self.trace(True))
        self.assertEqual(len(off[1]), 2)

    def test_demotion_no_physical_unsubscribe(self):
        self.manager(True)
        self.sync([BASE, SYM])
        self.ack(self.sent()[0])
        self.sync([BASE])
        self.assertEqual(self.m._owners[SYM], {"research"})
        self.assertNotIn(SYM, self.m._confirmed)
        self.assertFalse(any(x["type"] == "unsubscribe" for x in self.sent()))
        self.send(channel="option-quotes", rows=[quote(T)])
        self.assertFalse(self.quotes)
        self.lease(())
        self.tick()
        self.assertIn(SYM, self.sent()[-1]["contracts"])

    def test_pending_capacity_priority_and_rotation(self):
        self.manager(True)
        base = [f"B{i}" for i in range(172)]
        self.sync(base)
        self.tick()
        self.assertFalse(self.r.active)
        self.tick(3.1)
        self.assertEqual(len(self.r.active), 8)
        self.ack(self.sent()[-1])
        self.lease(NAMES[8:])
        self.tick()
        self.assertEqual(self.sent()[-1]["type"], "unsubscribe")
        self.assertEqual(len(self.r.pending_unsub), 8)
        self.tick()
        self.assertFalse(self.r.active)
        self.ack(self.sent()[-1])
        self.tick()
        self.assertEqual(len(self.r.active), 8)
        self.sync(base+[f"C{i}" for i in range(18)])
        self.assertEqual([p["type"] for p in self.sent()[-2:]], ["unsubscribe", "subscribe"])
        self.assertFalse(self.r.active)
        self.sync(base)
        self.tick()
        self.assertFalse(self.r.active)
        self.assertEqual(len(self.m._pending_unsub), 18)
        self.r.reset(2)
        self.m._subscribed_contracts.clear()
        self.m._confirmed.clear()
        self.m._pending.clear()
        self.m._pending_unsub.clear()
        self.ws.reset_mock()
        self.now = time.monotonic()
        self.sync([BASE])
        self.assertTrue(all(p["id"].startswith("opt-") for p in self.sent()))
        self.ack(self.sent()[0])
        self.tick()
        self.assertTrue(self.sent()[-1]["id"].startswith("res-opt-"))

    def test_rejections_and_partial_ack(self):
        self.manager(True)
        self.sync([])
        rid = self.sent()[-1]["id"]
        self.send(id=rid, type="subscribed")
        self.assertFalse(self.r.confirmed)
        self.send(id=rid, type="subscribed", mode="snapshot", contracts=[SYM])
        self.assertEqual(self.r.mode[SYM], "snapshot")
        self.send(id=rid, type="subscribe_rejected", contracts=[NAMES[1]], channel="option-quotes")
        self.send(id=rid, type="error", channel="option-quotes")
        self.assertNotIn(rid, self.r.pending)
        self.lease(())
        self.tick()
        self.send(id=self.sent()[-1]["id"], type="unsubscribe_rejected", channel="option-quotes")
        self.assertIn(SYM, self.r.pending_unsub)
        self.assertFalse(self.m._confirmed or self.quotes or self.tail)
        self.assertFalse(self.archive.tap_record.called)
        self.assertIsNone(self.m._status["last_error"])
        self.ws.close.assert_not_called()

    def test_stall_queue_full(self):
        self.manager(True)
        self.sync([BASE])
        self.ack(self.sent()[0])
        self.tick()
        publisher = self.r.publisher
        publisher.queue = queue.Queue(1)
        with patch("tape_research.ws_bridge.json.dumps", side_effect=AssertionError), \
                patch("tape_research.ws_bridge.socket.socket", side_effect=AssertionError):
            for _ in range(100):
                self.send(channel="option-quotes", rows=[quote(T), quote(T, sym=BASE)])
        self.assertEqual(len(self.quotes), 100)
        self.assertEqual(publisher.drops, 99)
        publisher.snapshot = (0, "expired", NAMES)
        self.tick()
        self.assertEqual(self.m._owners, {BASE: {"baseline"}})
        self.ws.close.assert_not_called()

    def test_renewal_waits_for_release(self):
        self.manager(True)
        self.lease((SYM,))
        self.sync([])
        self.ack(self.sent()[-1])
        self.r.publisher.snapshot = (time.monotonic()+5, "g2", (SYM,))
        self.tick()
        self.tick()
        self.assertEqual([p["type"] for p in self.sent()], ["subscribe", "unsubscribe"])
        self.ack(self.sent()[-1])
        self.tick()
        self.assertEqual(self.sent()[-1]["type"], "subscribe")
        self.assertNotIn(SYM, self.r.confirmed)

    def test_wire_batch_to_sql(self):
        self.manager(True)
        self.lease((SYM,))
        self.sync([])
        self.ack(self.sent()[0])
        x = Experiment(":memory:", T-5)
        self.addCleanup(x.db.close)
        x.generation = "g"
        with x.db:
            x.db.execute("INSERT INTO signals VALUES('e',?,?,?,'WAIT')", (SYM, T-3, T-3))
        for seq, (at, rows) in enumerate(((T, [quote(T)]),
                                        (T+1, [quote(T+1, 20), quote(T+1, 17.5)]),
                                        (T+2, [quote(T+4, 7)])), 1):
            self.ws.message_received_mono = at
            self.m._dispatch_message("market", dict(channel="option-quotes", rows=rows, mode="live"),
                                     received_at=datetime.fromtimestamp(at, timezone.utc))
            _, epoch, gen, kind, rx, mono, data = self.r.publisher.queue.get_nowait()
            packet = json.loads(json.dumps([kind, epoch, seq, gen, rx, mono, data]))
            x.consume(packet, at, at, at)
        self.assertEqual(x.db.execute("SELECT count(*) FROM exits").fetchone()[0], 2)
        self.assertEqual(x.db.execute("SELECT quality FROM events WHERE batch_seq=3").fetchone()[0],
                         "CLOCK_SKEW_REJECT")
        self.assertFalse(self.quotes or self.tail or self.archive.tap_record.called)

    def test_raw_wire(self):
        ws = SimpleWebSocketClient("wss://example.invalid", [])
        ws._sock = Mock()
        ws._sock.recv.return_value = b"\x8a\x00\x81\x02{}"
        self.assertEqual(ws.recv_message(), {})
        self.assertEqual(ws.raw_wire_bytes_in, 6)
        self.assertGreater(ws.last_wire_mono, 0)

    def test_consumer_process_stops_without_pulse(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            root = Path(tmp)
            home = root / "ws"
            pool = root / "pool.sqlite3"
            Pool(pool).db.close()
            before = pool.read_bytes()
            process = multiprocessing.get_context("spawn").Process(target=run, args=(home, pool))
            process.start()
            try:
                deadline = time.monotonic()+5
                while not (home / "lease").exists() and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue((home / "lease").exists())
                self.assertEqual(home.stat().st_mode & 0o777, 0o700)
                self.assertEqual((home / "feed.sock").stat().st_mode & 0o777, 0o600)
                (home / "stop").touch()
                process.join(4)
                self.assertEqual(process.exitcode, 0)
                self.assertFalse((home / "lease").exists() or (home / "feed.sock").exists())
                self.assertTrue((home / "experiment.sqlite3").exists())
                self.assertEqual(pool.read_bytes(), before)
            finally:
                if process.is_alive():
                    process.terminate()
                    process.join()

    def test_unix_recovery(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            home = Path(tmp)
            publish(home, "g", [SYM])
            pub = Publisher(home, capacity=1)
            with listen(home) as server:
                self.assertEqual((home/"feed.sock").stat().st_mode & 0o777, 0o600)
                server.settimeout(3)
                pub.start()
                try:
                    peer, _ = server.accept()
                    with peer, peer.makefile("rb") as stream:
                        peer.settimeout(3)
                        self.assertEqual(json.loads(stream.readline())[0], "RESEARCH_GAP")
                        pub.offer(1, "g", "ROWS", T, T, "x"*500000)
                        self.assertFalse(stream.read().endswith(b"\n"))
                    peer, _ = server.accept()
                    with peer, peer.makefile("rb") as stream:
                        peer.settimeout(3)
                        self.assertEqual(json.loads(stream.readline())[0], "RESEARCH_GAP")
                        self.assertGreater(pub.drops, 0)
                        for _ in range(1000):
                            pub.offer(1, "g", "ROWS", T, T, [])
                        for _ in range(100):
                            if json.loads(stream.readline())[:2] == ["RESEARCH_GAP", "OVERFLOW"]:
                                break
                        else:
                            self.fail("expected explicit overflow gap")
                        pub.offer(1, "g", "HEARTBEAT", T, T, T)
                        for _ in range(100):
                            if json.loads(stream.readline())[0] == "HEARTBEAT":
                                break
                        else:
                            self.fail("no new frames after loss")
                finally:
                    pub.close()
