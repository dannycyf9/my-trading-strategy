"""TD-032 pure WS exit experiment. The REST ledger supplies only screened signal IDs."""
from __future__ import annotations

from bisect import bisect_right
import math
import sqlite3
import uuid
from datetime import date
from functools import lru_cache

from .carry import update
from .engine import Arm, quantity
from .pool_cost import horizon
from .rules import FEE, Quote, hours, local, sessions, stamp, terms
from .ws_bridge import mode_of

LABEL = "UNCONSTRAINED_RESEARCH_ONLY"
FREQUENCIES = ("60s", "30s", "EVENT")
SCHEMA = """
CREATE TABLE IF NOT EXISTS signals(id TEXT PRIMARY KEY,symbol TEXT,seen REAL,detected REAL,status TEXT);
CREATE TABLE IF NOT EXISTS entries(
 id TEXT PRIMARY KEY,symbol TEXT,opened REAL,quoted REAL,received REAL,mid REAL,ask REAL,
 qty INTEGER,last_day TEXT,last_slot REAL,review INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS states(
 id TEXT,freq TEXT,trail INTEGER,peak REAL,status TEXT DEFAULT 'OPEN',
 market_epoch INTEGER,batch_seq INTEGER,row_idx INTEGER,closed REAL,zero_drawdown INTEGER DEFAULT 0,
 PRIMARY KEY(id,freq,trail));
CREATE TABLE IF NOT EXISTS exits(
 id TEXT,freq TEXT,trail INTEGER,pricing TEXT,px REAL,net REAL,zero_drawdown INTEGER,
 PRIMARY KEY(id,freq,trail,pricing));
CREATE TABLE IF NOT EXISTS events(
 market_epoch INTEGER,batch_seq INTEGER,row_idx INTEGER,symbol TEXT,received REAL,rx_mono REAL,
 visible REAL,visible_mono REAL,decision_mono REAL,quoted REAL,bid REAL,ask REAL,bid_size INTEGER,
 ask_size INTEGER,quality TEXT,PRIMARY KEY(market_epoch,batch_seq,row_idx));
CREATE TABLE IF NOT EXISTS checks(
 id TEXT,freq TEXT,slot REAL,quality TEXT,quote_age_at_check_sec REAL,
 market_epoch INTEGER,batch_seq INTEGER,row_idx INTEGER,decision_mono REAL,PRIMARY KEY(id,freq,slot));
CREATE TABLE IF NOT EXISTS gaps(at REAL,symbol TEXT,reason TEXT);
CREATE TABLE IF NOT EXISTS cursor(singleton INTEGER PRIMARY KEY,epoch INTEGER,seq INTEGER);
CREATE VIEW IF NOT EXISTS results AS
 SELECT s.*,p.pricing,e.px,e.net,w.review,'UNCONSTRAINED_RESEARCH_ONLY' AS scope
 FROM states s JOIN entries w USING(id)
 CROSS JOIN (SELECT 'MID' AS pricing UNION ALL SELECT 'ASK_BID') p
 LEFT JOIN exits e USING(id,freq,trail,pricing);
CREATE VIEW IF NOT EXISTS summary AS
 SELECT freq,trail,pricing,status,count(*) AS n,sum(net) AS net,sum(zero_drawdown) AS zero_drawdown,
 sum(review) AS review,scope FROM results GROUP BY freq,trail,pricing,status,scope;
"""


def number(x):
    return type(x) in (int, float) and math.isfinite(x)


def parse(row, rx):
    try:
        at = stamp(row.get("quoted_at"))
        bid = row.get("bid_usd", row.get("bid"))
        ask = row.get("ask_usd", row.get("ask"))
        sizes = row.get("bid_size"), row.get("ask_size")
        if row.get("is_busted") or str(row.get("revision_status") or row.get("status")).upper() == "WITHDRAWN":
            return None, "WITHDRAWN"
        if not -1 <= rx - at <= 15:
            return None, "CLOCK_SKEW_REJECT"
        if (not number(bid) or not number(ask) or not 0 < bid <= ask or not number(bid + ask)
                or any(x is not None and (type(x) is not int or not 0 < x < 2**63) for x in sizes)):
            return None, "BAD_BOOK"
        return Quote(rx, at, bid, ask, *sizes), "OK"
    except (TypeError, ValueError, OverflowError, OSError):
        return None, "INVALID_QUOTE"


@lru_cache(128)
def calendar(first, last, symbol):
    expiry = terms(symbol)[1]
    days = list(sessions(first, last))
    slots = []
    due = {}
    for held, day in enumerate(days, 1):
        op, close = map(int, hours(day))
        standard = close - op == 390 * 60
        if held >= 8 or (expiry - day).days <= 1:
            due[day] = close - 585 if standard else math.inf
        slots.extend(range(op + 15, close, 30))
        if standard:
            slots.append(close)
    return slots, due


class Experiment:
    def __init__(self, path, now):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.latest = {}
        self.downgraded = set()
        self.highwater = dict(self.db.execute("""SELECT symbol,max(quoted) FROM events
                               WHERE quality='OK' GROUP BY symbol"""))
        self.heartbeat = None
        self.generation = uuid.uuid4().hex
        self.next_slot = 0
        with self.db:
            self.gap(now, "STARTUP")

    def refresh(self, pool_path, now):
        # Do not condition admission on the REST entry result or read any REST prices.
        source = sqlite3.connect(pool_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=.1)
        try:
            rows = source.execute("""SELECT id,symbol,seen,detected FROM candidates
                WHERE seen BETWEEN ? AND ? AND detected<=?""", (now-60, now, now)).fetchall()
        finally:
            source.close()
        with self.db as db:
            db.executemany("INSERT OR IGNORE INTO signals VALUES(?,?,?,?,'WAIT')", rows)
            db.execute("UPDATE signals SET status='MISSED' WHERE status='WAIT' AND seen<?", (now-60,))
        return self.wanted(now)

    def wanted(self, now):
        day = local(now).date()
        op, close = hours(day)
        if not op <= now < close or not list(sessions(day, day)):
            return ()
        symbols = [r[0] for r in self.db.execute(
            "SELECT symbol FROM entries WHERE last_day>=? ORDER BY opened,id", (str(day),))]
        symbols.extend(r[0] for r in self.db.execute(
            "SELECT symbol FROM signals WHERE status='WAIT' AND seen>=? ORDER BY seen,id", (now-60,)))
        return tuple(dict.fromkeys(symbols))

    def gap(self, now, reason, symbol=None, *, renew=False):
        self.db.execute("INSERT INTO gaps VALUES(?,?,?)", (now, symbol, reason))
        self.db.execute("""UPDATE entries SET review=1 WHERE (? IS NULL OR symbol=?)
                         AND id IN (SELECT id FROM states WHERE status='OPEN')""", (symbol, symbol))
        if symbol is None:
            self.latest.clear()
            self.heartbeat = None
        else:
            self.latest.pop(symbol, None)
        if renew:
            self.generation = uuid.uuid4().hex

    def _entry(self, sym, q, visible, key):
        day = local(visible).date()
        if visible >= hours(day)[1] - 600:
            return
        signal = self.db.execute("""SELECT * FROM signals WHERE symbol=? AND status='WAIT'
            AND seen>=? AND seen<? AND detected<=? ORDER BY seen,id LIMIT 1""",
            (sym, visible-60, min(q.at, q.seen), q.seen)).fetchone()
        if signal is None:
            return
        if round(q.mid, 4) <= 0:
            self.gap(visible, "BAD_ENTRY_PRICE", sym)
            return
        qty = quantity(q, Arm("L2"))
        status = "SELECTED"
        if (q.ask-q.bid)/q.mid > .10 + 1e-9:
            status = "WIDE"
        elif q.ask_size is not None and q.ask_size < qty:
            status = "SMALL"
        self.db.execute("UPDATE signals SET status=? WHERE id=?", (status, signal["id"]))
        if status != "SELECTED":
            return
        last = horizon(day, sym)[-1]
        self.db.execute("""INSERT INTO entries VALUES(?,?,?,?,?,?,?,?,?,?,0)""",
                        (signal["id"], sym, visible, q.at, q.seen, q.mid, q.ask, qty, str(last), visible))
        self.db.executemany("""INSERT INTO states(id,freq,trail,peak,market_epoch,batch_seq,row_idx)
                            VALUES(?,?,?,?,?,?,?)""",
                            [(signal["id"], f, t, round(q.mid, 4), *key)
                             for f in FREQUENCIES for t in (10, 20)])
        self.next_slot = 0

    def _evaluate(self, w, freq, when, q, key):
        day = local(when).date()
        _, due = calendar(local(w["opened"]).date(), date.fromisoformat(w["last_day"]), w["symbol"])
        ref = round(w["mid"], 4)
        states = self.db.execute("SELECT * FROM states WHERE id=? AND freq=? AND status='OPEN'",
                                 (w["id"], freq)).fetchall()
        for state in states:
            trail, prev = state["trail"], state["peak"]
            peak, reason = update(ref, prev, q.bid, q.ask, trail, when >= due.get(day, math.inf),
                                  when == hours(day)[1])
            zero = int(reason == "trail" and prev < ref*1.30 and q.mid == max(prev, q.mid))
            fields = (w["id"], freq, trail)
            self.db.execute("""UPDATE states SET peak=?,status=?,market_epoch=?,batch_seq=?,row_idx=?,
                            closed=?,zero_drawdown=? WHERE id=? AND freq=? AND trail=?""",
                            (peak, (reason or "OPEN").upper(), *key, when if reason else None, zero, *fields))
            if reason:
                for name, entry, px in (("MID", w["mid"], q.mid), ("ASK_BID", w["ask"], q.bid)):
                    net = round(((px-entry)*100-2*FEE)*w["qty"], 2)
                    self.db.execute("INSERT INTO exits VALUES(?,?,?,?,?,?,?)", (*fields, name, px, net, zero))

    def _advance(self, now, mono, decision, *, inclusive):
        if now < self.next_slot:
            return
        self.next_slot = math.inf
        for w in self.db.execute("""SELECT * FROM entries WHERE id IN
                                 (SELECT id FROM states WHERE status='OPEN')""").fetchall():
            first = local(w["opened"]).date()
            last = date.fromisoformat(w["last_day"])
            slots, due = calendar(first, last, w["symbol"])
            end = hours(last)[1]
            cursor = w["last_slot"]
            for i in range(bisect_right(slots, cursor), len(slots)):
                slot = slots[i]
                if slot > now or (slot == now and not inclusive):
                    self.next_slot = min(self.next_slot, slot)
                    break
                cursor = slot
                day = local(slot).date()
                item = self.latest.get(w["symbol"])
                valid = (item and item[0] <= slot and item[1].at >= hours(day)[0]
                         and self.heartbeat is not None and 0 <= mono-(now-slot)-self.heartbeat <= 25)
                if valid:
                    visible, q, key = item
                    age = slot-q.at
                    quality = "FRESH_TICK" if age <= 15 else "NO_CHANGE_CARRY"
                else:
                    quality, age, key = "GAP", None, (None, None, None)
                    self.db.execute("UPDATE entries SET review=1 WHERE id=?", (w["id"],))
                for freq in (("60s", "30s") if slot % 60 in (0, 15) else ("30s",)):
                    self.db.execute("INSERT INTO checks VALUES(?,?,?,?,?,?,?,?,?)",
                                    (w["id"], freq, slot, quality, age, *key, decision))
                    if valid:
                        self._evaluate(w, freq, slot, q, key)
            if cursor != w["last_slot"]:
                self.db.execute("UPDATE entries SET last_slot=? WHERE id=?", (cursor, w["id"]))
            # A short session cannot manufacture a 15:50 exit.
            short_due = any(t == math.inf and now >= hours(day)[1] for day, t in due.items())
            if short_due or now > end or (inclusive and now == end):
                self.db.execute("UPDATE states SET status='UNRESOLVED' WHERE id=? AND status='OPEN'", (w["id"],))
            else:
                self.next_slot = min(self.next_slot, end, *(hours(d)[1] for d, t in due.items() if t == math.inf))

    def tick(self, now, mono):
        with self.db:
            self._advance(now, mono, mono, inclusive=True)
            self._timeout(now, mono)

    def _timeout(self, now, mono):
        if self.heartbeat is not None and mono-self.heartbeat > 25:
            self.gap(now, "HEARTBEAT_TIMEOUT", renew=True)

    def consume(self, packet, visible, visible_mono, decision_mono):
        with self.db:
            if packet[0] == "RESEARCH_GAP":
                self.gap(visible, packet[1], renew=True)
                return
            kind, epoch, seq, gen, rx, mono, data = packet
            prev = self.db.execute("SELECT epoch,seq FROM cursor").fetchone()
            if prev and (epoch, seq) <= tuple(prev):
                return
            self.db.execute("INSERT OR REPLACE INTO cursor VALUES(1,?,?)", (epoch, seq))
            if prev and epoch != prev[0]:
                self.downgraded.clear()
                self.gap(visible, "EPOCH")
            elif prev and seq != prev[1]+1:
                self.gap(visible, "MISSING_SEQUENCE", renew=True)
                return
            if gen != self.generation:
                return
            if (not all(map(number, (rx, mono, visible, visible_mono, decision_mono)))
                    or not mono <= visible_mono <= decision_mono):
                self.gap(visible, "MONOTONIC_REJECT", renew=True)
                return
            if kind == "GAP":
                reason, names = data
                for sym in names or [None]:
                    self.gap(visible, reason, sym, renew=reason == "TICKER_SWITCH")
                return
            self._advance(visible, visible_mono, decision_mono, inclusive=False)
            self._timeout(visible, visible_mono)
            if self.generation != gen:
                return
            if kind == "HEARTBEAT":
                if number(data) and 0 < data <= mono and visible_mono-data <= 25:
                    self.heartbeat = max(self.heartbeat or 0, data)
            elif kind == "ROWS":
                if visible_mono-mono > 25:
                    self.gap(visible, "STALE_TRANSPORT", renew=True)
                    return
                self.heartbeat = max(self.heartbeat or 0, mono)
                mode, quote_mode, rows = data
                outer = dict(mode=mode, quote_mode=quote_mode)
                for idx, sym, ack, row in rows:
                    self._row((epoch, seq, idx), sym, ack, outer, row, rx, mono,
                              visible, visible_mono, decision_mono)
            self._advance(visible, visible_mono, decision_mono, inclusive=True)

    def _row(self, key, sym, ack, outer, row, rx, mono, visible, vm, dm):
        if isinstance(row, str):
            q, quality = None, row
            mode = mode_of(outer)
        else:
            q, quality = parse(row, rx)
            mode = mode_of(outer, row)
        day = local(visible).date()
        op, close = hours(day)
        w = self.db.execute("SELECT * FROM entries WHERE symbol=? AND last_day>=? ORDER BY opened DESC LIMIT 1",
                            (sym, str(day))).fetchone()
        if mode == "snapshot" or ack == "snapshot":
            # Quarantine only this contract until a new market epoch and positive ACK.
            self.downgraded.add(sym)
        if ack is None or sym in self.downgraded or (mode or ack) != "live":
            quality = "NOT_LIVE"
        elif q:
            if not op <= visible <= close or q.at < op or not list(sessions(day, day)):
                quality = "OUTSIDE_SESSION"
            elif w and (q.at <= w["quoted"] or rx <= w["received"]):
                quality = "BEFORE_ENTRY"
            elif q.at < self.highwater.get(sym, 0):
                quality = "REVERSED_QUOTE"
        self.db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (*key, sym, rx, mono, visible, vm, dm, *(q[1:] if q else [None]*5), quality))
        if quality != "OK":
            self.gap(visible, quality, sym)
            return
        self.highwater[sym] = q.at
        if w is None:
            self._entry(sym, q, visible, key)
            return
        self.latest[sym] = (visible, q, key)
        self._evaluate(w, "EVENT", visible, q, key)
