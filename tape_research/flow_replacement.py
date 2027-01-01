"""Exclusive replacement for the legacy Flow scanner. No broker or messaging path."""
from __future__ import annotations

import fcntl
import os
import sqlite3
import subprocess
import time
from urllib.parse import urlencode

from flow_revisions import scan_candidates
from flow_strategy import visible_flow_row, parse_ts_tz
from market_calendar import is_nyse_trading_day
from nightwatch_client import NightwatchClient, NightwatchError
from .pool_watch import ROOT, extract, signal, utc
from .rules import hours, iso, local, terms

LIMITS = {'scan': 380, 'entry': 100, 'mark': 520}
LEGACY = 'com.mytradingstrategy.flow-engine'
SCHEMA = """
CREATE TABLE IF NOT EXISTS requests(
 day TEXT, kind TEXT, minute INTEGER, units INTEGER, started REAL, status TEXT,
 PRIMARY KEY(day,kind,minute));
CREATE TABLE IF NOT EXISTS rotations(symbol TEXT PRIMARY KEY, attempted REAL);
CREATE TABLE IF NOT EXISTS signal_evidence(
 id TEXT PRIMARY KEY, premium REAL, spot REAL, volume INTEGER, oi INTEGER, legs INTEGER);
CREATE TABLE IF NOT EXISTS revisions(k TEXT PRIMARY KEY, v TEXT);
"""


def exclusive():
    """Require explicit retirement of the old LaunchAgent and take its process lock."""
    domain = f'gui/{os.getuid()}'
    check = subprocess.run(['/bin/launchctl', 'print-disabled', domain], timeout=3,
                           capture_output=True, text=True)
    if check.returncode or f'"{LEGACY}" => disabled' not in check.stdout:
        raise RuntimeError('LEGACY_NOT_DISABLED')
    handle = (ROOT/'state/flow_engine.lock').open('a')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


class Replacement:
    def __init__(self, pool, sidecar, clock=time.time, client_factory=NightwatchClient):
        self.pool, self.local, self.clock = pool, sidecar, clock
        self.db = pool.db
        self.db.executescript(SCHEMA)
        self.factory = client_factory
        self.client = self.last_flow = None
        self.until = self.retry = self.balance = 0
        self.issue = ''
        self.scan = 'NOT_SCANNED'
        self.local_issue = ''
        self.entry_allowed = False

    def get_meta(self, key):
        row = self.db.execute('SELECT v FROM revisions WHERE k=?', (key,)).fetchone()
        return row[0] if row else None

    def set_meta(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO revisions VALUES(?,?)', (key, value))

    def spent(self, now):
        rows = self.db.execute('SELECT kind,sum(units) FROM requests WHERE day=? GROUP BY kind',
                               (str(local(now).date()),))
        return {**dict.fromkeys(LIMITS, 0), **dict(rows)}

    def authorize(self, now, units):
        if now < self.retry:
            return False
        if now >= self.until:
            if self.client is None:
                self.client = self.factory(telemetry_source='flow_carry')
            data = self.client.get('/v1/discover', max_attempts=1, deadline_ts=now+5)['data']
            caps = {c['command'] for c in data['capabilities_detail']
                    if c.get('available') is True and c.get('weight') == 1}
            remaining = data['quota']['monthly_remaining']
            if (not isinstance(data['user']['access_scope'],list) or 'data-api:read' not in data['user']['access_scope']
                    or not {'flow.trades','options.quotes'} <= caps or type(remaining) is not int):
                raise ValueError('permissions')
            self.balance = remaining
            self.until = now + 300
        # Keep a buffer for concurrent consumers between account snapshots.
        if self.balance - units < 3500:
            self.issue = 'RESERVE'
            self.retry = self.until
            return False
        return True

    def request(self, kind, now, units, path, symbols=()):
        day = local(now).date()
        op, cl = hours(day)
        minute = int(now//60)
        tag = (str(day), kind, minute)
        if (not is_nyse_trading_day(day) or not op <= now < cl
                or not 1 <= units <= 50 or self.spent(now)[kind]+units > LIMITS[kind]
                or self.db.execute('SELECT 1 FROM requests WHERE day=? AND kind=? AND minute=?', tag).fetchone()):
            return None
        try:
            if not self.authorize(now, units):
                return None
            end = min(cl, (minute+1)*60, self.clock()+5)
            if self.clock() >= end:
                return None
            # Commit worst-case cost BEFORE dispatch. Timeouts/crashes never refund units.
            with self.db:
                self.db.execute("INSERT INTO requests VALUES(?,?,?,?,?,'RESERVED')", (*tag, units, now))
                self.db.executemany('INSERT OR REPLACE INTO rotations VALUES(?,?)',
                                    [(sym, now) for sym in symbols])
            self.balance -= units
            self.client.monthly_remaining = None
            resp = self.client.get(path, max_attempts=1, deadline_ts=end)
            rem = self.client.monthly_remaining
            if type(rem) is int:
                self.balance = min(rem, self.balance)
            data = resp['data']
            if (resp.get('_meta', {}).get('stale') or
                    isinstance(data, dict) and (data.get('unavailable') or data.get('stale'))):
                raise ValueError('stale')
            if not isinstance(data, (dict,list)):
                raise ValueError('shape')
            self.issue = ''
            return data
        except (NightwatchError, OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            self.issue = 'REST_'+str(getattr(exc,'status_code',None) or type(exc).__name__)
            self.until = 0
            self.retry = self.clock()+max(60, getattr(exc,'retry_after_seconds',None) or 0)
            self.record(kind, now, self.issue)
            return None

    def record(self, kind, now, status):
        with self.db:
            self.db.execute('UPDATE requests SET status=? WHERE day=? AND kind=? AND minute=?',
                            (status, str(local(now).date()), kind, int(now//60)))

    def signals(self, now):
        day = local(now).date()
        op, cl = hours(day)
        self.entry_allowed = False
        if not is_nyse_trading_day(day) or not op <= now < cl-600 or not 30 <= now%60 < 55:
            return []
        params = dict(kind='order', min_premium_usd=200000, session_date=str(day),
                      sort_by='occurredAt', direction='desc', limit=25, sides='A,AA')
        data = self.request('scan', now, 1, '/v1/flow/trades?'+urlencode(params))
        if data is None:
            return []
        seen = self.clock()
        if isinstance(data, dict):
            data = next((data[k] for k in ('rows','items','trades','results','list','orders','data')
                         if isinstance(data.get(k), list)), None)
        if not isinstance(data, list) or not all(isinstance(x, dict) for x in data):
            self.scan = 'INVALID_PAGE'
        elif len(data) >= 25 and not any(
                dt and dt.timestamp() < (self.last_flow or seen-300)
                for dt in [parse_ts_tz(r.get('occurred_at') or r.get('occurredAt')) for r in data]):
            self.scan = 'PAGE_OVERFLOW'
        else:
            self.scan = 'OK' if data else 'EMPTY'
        self.record('scan', now, self.scan)
        if self.scan not in ('OK','EMPTY'):
            return []
        self.last_flow = seen
        result = []
        visible = [r for r in data if visible_flow_row(r, local(seen))]
        with self.db:
            for row in scan_candidates(visible, self, str(day)):
                # The archived order feed uses zero even on ordinary outright prints.
                if row.get('leg_count') not in (None, 0, 1) or row.get('strategy') not in (None, '', 'single'):
                    continue
                try:
                    pair = signal(dict(payload=row, received_at_utc=utc(seen)))
                except (KeyError, ValueError, TypeError, OverflowError):
                    continue
                if pair:
                    key, s = pair
                    self.db.execute('INSERT OR IGNORE INTO signal_evidence VALUES(?,?,?,?,?,?)',
                                    (key,s.premium,s.spot,s.volume,s.oi,row.get('leg_count')))
                    result.append(pair)
        self.entry_allowed = True
        return result

    def quotes(self, now, targets, due):
        try:
            result = dict(self.local.quotes(now, targets)) if self.local else {}
            self.local_issue = '' if self.local else 'LOCAL_UNAVAILABLE'
        except (sqlite3.Error, OSError, ValueError, KeyError, TypeError):
            result = {}
            self.local_issue = 'LOCAL_UNAVAILABLE'
        active = {w['symbol']: w for w in self.pool.active(now)}
        op, cl = hours(local(now).date())
        spent = self.spent(now)
        if due and active:
            attempts = dict(self.db.execute('SELECT symbol,attempted FROM rotations'))
            opened = {r[0] for r in self.db.execute("SELECT DISTINCT id FROM books WHERE status='OPEN'")}
            def priority(sym):
                w = active[sym]
                expiring = (terms(sym)[1]-local(now).date()).days <= 1
                urgent = (now >= cl-600 and w['id'] in opened and
                          (w['last_day'] == str(local(now).date()) or expiring))
                return (not urgent, attempts.get(sym, 0), sym)
            # Reserve fifty for the final ten minutes, avoid bursts after a restart.
            allowance = (int(470*(int((now-op)//60)+1)*60/(cl-op-600))
                         if now < cl-600 else LIMITS['mark'])
            count = max(0, min(5, allowance-spent['mark']))
            syms = sorted(set(active)-result.keys(), key=priority)[:count]
            self.fetch('mark', now, syms, result)
        if self.entry_allowed and self.clock() < cl-600:
            waiting = self.db.execute("SELECT symbol,max(seen) FROM candidates WHERE status='WAIT' GROUP BY symbol")
            needed = [s for s,seen in waiting if s not in active and
                      (s not in result or result[s][1].at <= seen)]
            self.fetch('entry', self.clock(), needed[:LIMITS['entry']-spent['entry']], result)
        return result

    def fetch(self, kind, now, syms, result):
        if not syms:
            return
        path = '/v1/options/quotes?'+urlencode({'contracts':','.join(syms)})
        data = self.request(kind, now, len(syms), path, syms)
        if data is None:
            return
        seen = self.clock()
        found = {}
        rows = data.get('quotes') if isinstance(data, dict) else None
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                sym, _, q = extract(dict(dataset='flow_carry_rest', payload=row,
                                         received_at_utc=utc(seen)), seen)
                if sym in syms:
                    found[sym] = None if sym in found else q
        valid = {k:('flow_carry_rest',v) for k,v in found.items() if v}
        result.update(valid)
        self.record(kind, now, 'OK' if len(valid)==len(syms) else 'QUOTE_GAP')

    def describe(self, state, now):
        state.pop('nightwatch_extra', None)
        state.update(mode='REPLACE_FLOW', reserved=self.spent(now), limits=LIMITS,
                     last_flow_et=iso(self.last_flow), last_scan=self.scan)
        if self.issue or self.local_issue:
            state['error'] = self.issue or self.local_issue
        if now >= hours(local(now).date())[1]-600:
            state['signal_source'] = 'SCAN_WINDOW_CLOSED'
        elif self.issue or self.scan in ('INVALID_PAGE','PAGE_OVERFLOW'):
            state['signal_source'] = 'SCAN_DEGRADED'
