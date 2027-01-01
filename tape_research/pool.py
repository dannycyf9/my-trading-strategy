"""TD-032 independent simulation. A contract stays in the sample after both exits."""
from __future__ import annotations

import sqlite3
from datetime import date
from math import isfinite

from market_calendar import is_nyse_trading_day
from .carry import update
from .engine import Arm, gate, quantity
from .pool_cost import horizon
from .rules import FEE, Signal, hours, iso, local, sessions, terms

SCHEMA = """
CREATE TABLE IF NOT EXISTS candidates(
 id TEXT PRIMARY KEY, symbol TEXT, event REAL, seen REAL, detected REAL, status TEXT);
CREATE TABLE IF NOT EXISTS watches(
 id TEXT PRIMARY KEY, symbol TEXT, first_day TEXT, last_day TEXT,
 opened REAL, entry_mid REAL, entry_ask REAL, qty INTEGER);
CREATE TABLE IF NOT EXISTS books(
 id TEXT, trail INTEGER, pricing TEXT, entry REAL, peak REAL,
 status TEXT, closed REAL, exit REAL, net REAL, depth TEXT,
 PRIMARY KEY(id,trail,pricing));
CREATE TABLE IF NOT EXISTS samples(
 id TEXT, slot INTEGER, checked REAL, source TEXT, received REAL, quoted REAL,
 bid REAL, ask REAL, bid_size INTEGER, ask_size INTEGER, quality TEXT,
 PRIMARY KEY(id,slot));
CREATE TABLE IF NOT EXISTS health(
 slot INTEGER PRIMARY KEY, checked REAL, active INTEGER, missing INTEGER,
 pending INTEGER, urgent INTEGER, error TEXT);
CREATE INDEX IF NOT EXISTS pending ON candidates(status,seen);
CREATE INDEX IF NOT EXISTS window ON watches(last_day,first_day);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v REAL);
"""


def usable(q, now):
    return (q is not None and q.valid() and 0 <= now-q.seen <= 15 and now-q.at <= 15
            and all(x is None or (isinstance(x,int) and not isinstance(x,bool) and x>0)
                    for x in (q.bid_size,q.ask_size)))


def depth(size,qty):
    return 'unknown' if size is None else ('short' if size<qty else 'ok')


def slots(day):
    op,cl=hours(day)
    return range(int(op)+15,int(cl),60)


def missed_slots(start,end):
    for d in sessions(local(start).date(),local(end).date()):
        for t in slots(d):
            if start < t < end:
                yield t


class Pool:
    def __init__(self,path):
        self.db=sqlite3.connect(path,timeout=1)
        self.db.row_factory=sqlite3.Row
        self.db.executescript(SCHEMA)

    def active(self,now):
        d=local(now).date().isoformat()
        return self.db.execute('SELECT * FROM watches WHERE first_day<=? AND last_day>=? ORDER BY opened,id',
                               (d,d)).fetchall()

    def candidates(self,now,signals):
        day=local(now).date()
        if not is_nyse_trading_day(day):
            return
        with self.db as db:
            db.execute("UPDATE candidates SET status='NO_QUOTE' WHERE status='WAIT' AND seen<?",(now-60,))
            for key,s in sorted(signals,key=lambda x:x[1].seen):
                if (not isinstance(s,Signal) or s.day!=day or not key or s.seen>now or gate(s,'L2')
                        or not isfinite(s.spot)):
                    continue
                status='WAIT' if now<=s.seen+60 and now<hours(day)[1]-600 else 'LATE'
                db.execute('INSERT OR IGNORE INTO candidates VALUES(?,?,?,?,?,?)',
                           (key,s.symbol,s.event,s.seen,now,status))

    def targets(self,now):
        # Oldest first, unique even with four books or overlapping signals.
        syms=[w['symbol'] for w in self.active(now)]
        syms.extend(r[0] for r in self.db.execute(
            "SELECT symbol FROM candidates WHERE status='WAIT' AND seen BETWEEN ? AND ? ORDER BY seen",
            (now-60,now)))
        return list(dict.fromkeys(syms))

    def _sample(self,key,slot,now,src,q,why):
        self.db.execute('INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                        (key,slot,now,src,*(q if q is not None else [None]*6),why))

    def _open(self,now,quotes):
        day=local(now).date()
        db=self.db
        busy={w['symbol'] for w in self.active(now)}
        for r in db.execute("SELECT * FROM candidates WHERE status='WAIT' ORDER BY seen,id").fetchall():
            sym,key=r['symbol'],r['id']
            src,q=quotes.get(sym,('',None))
            if now>r['seen']+60 or now>=hours(day)[1]-600:
                status='NO_QUOTE'
            elif sym in busy:
                status='DUPLICATE'
            elif not usable(q,now) or q.at<=r['seen'] or q.seen<=r['seen']:
                continue
            elif (q.ask-q.bid)/q.mid>0.10+1e-9:
                status='WIDE'
            elif depth(q.ask_size,quantity(q,Arm('L2')))=='short':
                status='SMALL'
            else:
                status='SELECTED'
                qty=quantity(q,Arm('L2'))
                last=horizon(day,sym)[-1]
                db.execute('INSERT INTO watches VALUES(?,?,?,?,?,?,?,?)',
                           (key,sym,str(day),str(last),now,q.mid,q.ask,qty))
                self._sample(key,-1,now,src,q,'ENTRY')
                for trail in (10,20):
                    for price,px in [('MID',q.mid),('ASK_BID',q.ask)]:
                        db.execute("INSERT INTO books VALUES(?,?,?,?,?,'OPEN',NULL,NULL,NULL,?)",
                                   (key,trail,price,px,round(q.mid,4),depth(q.ask_size,qty)))
                busy.add(sym)
            db.execute('UPDATE candidates SET status=? WHERE id=?',(status,key))

    def _mark(self,w,slot,now,quotes):
        db=self.db
        sym,key=w['symbol'],w['id']
        src,q=quotes.get(sym,('',None))
        prev=db.execute('SELECT max(quoted) FROM samples WHERE id=?',(key,)).fetchone()[0]
        if not usable(q,now) or q.at<=prev or q.at<hours(local(slot).date())[0]:
            self._sample(key,slot,now,'',None,'GAP')
            return 1
        self._sample(key,slot,now,src,q,'OK')
        today=local(slot).date()
        held=len(list(sessions(date.fromisoformat(w['first_day']),today)))
        due=(held>=8 or (terms(sym)[1]-today).days<=1) and (local(slot).hour,local(slot).minute)>=(15,50)
        for row in db.execute("SELECT * FROM books WHERE id=? AND status='OPEN'",(key,)).fetchall():
            peak,reason=update(round(w['entry_mid'],4),row['peak'],q.bid,q.ask,row['trail'],due,False)
            fields=(key,row['trail'],row['pricing'])
            if not reason:
                db.execute('UPDATE books SET peak=? WHERE id=? AND trail=? AND pricing=?',(peak,*fields))
                continue
            px=q.mid if row['pricing']=='MID' else q.bid
            pnl=round(((px-row['entry'])*100-2*FEE)*w['qty'],2)
            sizes={row['depth'],depth(q.bid_size,w['qty'])}
            quality='short' if 'short' in sizes else 'unknown' if 'unknown' in sizes else 'ok'
            db.execute('UPDATE books SET peak=?,status=?,closed=?,exit=?,net=?,depth=? '
                       'WHERE id=? AND trail=? AND pricing=?',
                       (peak,reason.upper(),now,px,pnl,quality,*fields))
        return 0

    def _roll(self,now,slot):
        db=self.db
        marker=db.execute("SELECT v FROM meta WHERE k='slot'").fetchone()
        if marker is None:
            first=db.execute("SELECT min(opened) FROM watches").fetchone()[0]
            marker=(first,) if first is not None else None
        if marker is not None:
            if marker[0]>=slot:
                return False
            for old in missed_slots(marker[0],slot):
                rows=[w for w in self.active(old) if w['opened']<old]
                for w in rows:
                    self._sample(w['id'],old,now,'',None,'OFFLINE')
                db.execute('INSERT INTO health VALUES(?,?,?,?,?,?,?)',
                           (old,now,len(rows),len(rows),0,len(rows),'MISSED_ROUND'))
        db.execute("INSERT OR REPLACE INTO meta VALUES('slot',?)",(slot,))
        return True

    def finish(self,now):
        # If the computer resumed after the close, account for every skipped slot.
        d=local(now).date()
        if is_nyse_trading_day(d) and now>=hours(d)[1]:
            with self.db:
                self._roll(now,int(hours(d)[1]))
        self.expire(now)

    def expire(self,now):
        day=local(now).date()
        closed=now>=hours(day)[1]
        with self.db as db:
            db.execute("UPDATE candidates SET status='NO_QUOTE' WHERE status='WAIT' AND seen<?",(now-60,))
            db.execute("""UPDATE books SET status='UNRESOLVED' WHERE status='OPEN' AND id IN
                          (SELECT id FROM watches WHERE last_day<? OR (last_day=? AND ?))""",
                       (str(day),str(day),closed))

    def step(self,now,quotes,slot=None,error=''):
        day=local(now).date()
        op,cl=hours(day)
        if not is_nyse_trading_day(day) or not op<=now<cl:
            return
        if slot is not None and (slot not in slots(day) or not 0<=now-slot<60):
            raise ValueError('invalid round')
        self.expire(now)
        with self.db as db:
            if slot is not None and self._roll(now,slot):
                rows=[w for w in self.active(now) if w['opened']<slot]
                missing=urgent=0
                for w in rows:
                    if self._mark(w,slot,now,quotes):
                        missing+=1
                        urgent+=bool(db.execute("SELECT 1 FROM books WHERE id=? AND status='OPEN'",
                                                (w['id'],)).fetchone())
                pending=db.execute("SELECT count(*) FROM candidates WHERE status='WAIT'").fetchone()[0]
                db.execute('INSERT INTO health VALUES(?,?,?,?,?,?,?)',
                           (slot,now,len(rows),missing,pending,urgent,error))
            if not error:
                self._open(now,quotes)

    def report(self,now):
        db=self.db
        last=db.execute('SELECT * FROM health ORDER BY slot DESC LIMIT 1').fetchone()
        op,cl=hours(local(now).date())
        return dict(as_of=iso(now),mode='LOCAL_ONLY',nightwatch_extra=0,watching=[w['symbol'] for w in self.active(now)],
                    candidates=dict(db.execute('SELECT status,count(*) FROM candidates GROUP BY status')),
                    health=dict(last) if last else None,
                    day_quality=dict(db.execute("""SELECT count(*) expected,
                        coalesce(sum(quality='OK'),0) valid,coalesce(sum(quality='GAP'),0) gaps,
                        coalesce(sum(quality='OFFLINE'),0) offline FROM samples WHERE slot>=? AND slot<?""",
                        (op,cl)).fetchone()),
                    unresolved=db.execute("SELECT count(*) FROM books WHERE status='UNRESOLVED'").fetchone()[0],
                    books=[dict(r) for r in db.execute("""WITH variants(trail,pricing) AS (
                           VALUES (10,'MID'),(10,'ASK_BID'),(20,'MID'),(20,'ASK_BID'))
                           SELECT trail,pricing,count(id) positions,count(net) closed,
                           round(sum(net),2) realized_net FROM variants LEFT JOIN books USING(trail,pricing)
                           GROUP BY trail,pricing ORDER BY trail,pricing""")])
