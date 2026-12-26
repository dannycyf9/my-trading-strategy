"""Close-only gap repair for retrospective labels. No trading client imports."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
import json
import math
import re
import sqlite3
import time
from urllib.error import HTTPError
from urllib.request import build_opener

import bar_history as bars
import lab_events as study


class Limit(Exception):
    pass


class FreeFeed:
    def __init__(self, db, now, opener=None, *, pause=None, wait_for_slot=False):
        self.pause = pause
        self.db = db
        self.now = now
        self.open = opener or build_opener(bars.NoRedirect).open
        self.day = now.astimezone(bars.ET).date().isoformat()
        # A full 50-page day needs at most nine normal 60s waits. Bound the
        # scheduler's patience even if another writer or a clock jump intervenes.
        self.deadline = time.monotonic() + 600 if wait_for_slot else None
        self.block = None
        db.execute("CREATE TABLE IF NOT EXISTS requests(day, at REAL, symbol, session, status, retry REAL)")
        self.symbol = self.session = None

    def _check_pause(self):
        if self.pause is not None and self.pause.exists():
            raise Limit("paused")

    def _reserve(self):
        while True:
            self._check_pause()
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                at = time.time()
                if self.deadline is not None and datetime.fromtimestamp(at, bars.ET).date().isoformat() != self.day:
                    raise Limit("day_changed")
                count = self.db.execute("SELECT count(*) FROM requests WHERE day=?", (self.day,)).fetchone()[0]
                if count >= 50 or self.db.execute("SELECT 1 FROM requests WHERE retry>?", (at,)).fetchone():
                    raise Limit("daily_or_cooldown")
                fifth = self.db.execute(
                    "SELECT at FROM requests WHERE at>? ORDER BY at DESC LIMIT 1 OFFSET 4", (at-60,)
                ).fetchone()
                if fifth is None:
                    return self.db.execute("INSERT INTO requests VALUES(?,?,?,?,?,0)",
                                           (self.day, at, self.symbol, self.session, "reserved")).lastrowid
            # Never sleep in a transaction. Re-check all limits atomically on wake.
            ready = fifth[0] + 60
            while (delay := ready - time.time()) > 0:
                self._check_pause()
                if self.deadline is None or time.monotonic() + delay > self.deadline:
                    raise Limit("minute_limit")
                time.sleep(min(1.0, delay))

    def __call__(self, req, timeout):
        if not req.full_url.startswith("https://data.alpaca.markets/v2/stocks/bars?"):
            raise Limit("endpoint")
        num = self._reserve()
        try:
            self._check_pause()
            response=self.open(req, timeout=timeout)
            with self.db:
                self.db.execute("UPDATE requests SET status='received' WHERE rowid=?",(num,))
            return response
        except HTTPError as exc:
            if exc.code in (401, 403, 429):
                raw = (exc.headers or {}).get("Retry-After", "")
                try:
                    until = time.time()+max(60, int(raw))
                except ValueError:
                    try:
                        until = max(time.time()+60, parsedate_to_datetime(raw).timestamp())
                    except (TypeError, ValueError, OverflowError):
                        until = time.time()+900
                if exc.code != 429:
                    until = max(until, time.time()+86400)
                with self.db:
                    self.db.execute("UPDATE requests SET status=?,retry=? WHERE rowid=?", (str(exc.code),until,num))
                self.block = "HTTP_"+str(exc.code)
            exc.close()
            raise


def coverage(state, events, now, feed=None):
    groups = defaultdict(list)
    missing = Counter()
    pairs = []
    for e in events:
        groups[e["ticker"],e["day"]].append(e)
    attempts={}
    if feed:
        attempts={(t,d):at for t,d,at in feed.db.execute(
            "SELECT symbol,session,max(at) FROM requests GROUP BY symbol,session")}
    # Untouched gaps first, then oldest attempt. Hard-to-fill symbols cannot starve the queue.
    for ticker,day in sorted(groups,key=lambda k:(attempts.get(k,0),k[1],k[0])):
        if not re.fullmatch(r"[A-Z]{1,5}(?:\.[A-Z])?",ticker):
            missing["unsupported"] += 1
            continue
        try:
            start,end = bars.session_bounds(day)
            grid = study.minute_grid(state,ticker,day,now)
            file = bars.history_path(state,ticker,day)
            bad = set(json.loads(file.read_text()).get("conflicts",[])) if file.exists() else set()
        except (ValueError, OSError, KeyError, sqlite3.Error, TypeError):
            missing["invalid_source"] += 1
            continue
        windows = []
        for e in groups[ticker,day]:
            t = math.floor(datetime.fromisoformat(e["decision"]).timestamp()/60)*60+60
            for width in study.WINDOWS:
                if t < start.timestamp() or t+60*width > end.timestamp():
                    missing["outside_session"] += 1
                elif t+60*width > now.timestamp():
                    missing["not_mature"] += 1
                else:
                    windows.append((e["engine"],e["key"],width,t))
        def measure(grid):
            return [dict(engine=eng,key=key,width=w,start=t,
                         valid=all(i in grid and i not in bad for i in range(t,t+w*60,60)))
                    for eng,key,w,t in windows]
        before = measure(grid)
        if all(w["valid"] for w in before):
            continue
        status = "local_gap"
        if now < end+timedelta(minutes=20):
            status = "not_mature"
        elif ticker in bars.INDEXES and ticker != "SPX":
            status = "unsupported"
        elif bad:
            status = "conflict"
        elif feed:
            if ticker != "SPX" and (feed.block or feed.db.execute(
                "SELECT 1 FROM requests WHERE day=? AND symbol=? AND session=?",
                (feed.day,ticker,day)).fetchone()):
                status = feed.block or "attempted"
            else:
                try:
                    feed.symbol,feed.session = ticker,day
                    info,_ = bars.repair(state,ticker,day,list(grid.values()),now,
                                         fetch=ticker!="SPX",opener=feed)
                    grid = study.minute_grid(state,ticker,day,now)
                    status = "conflict" if info["conflicts"] else "checked"
                except Limit as exc:
                    status = feed.block = str(exc)
                except Exception as exc:
                    if isinstance(exc,ValueError) and str(exc).startswith("Missing APCA_"):
                        feed.block="credentials_missing"
                    status = feed.block or type(exc).__name__
        after = measure(grid)
        pairs.append(dict(ticker=ticker,day=day,status=status,before=before,after=after,
                          checked_at=now.isoformat(),source="native" if ticker=="SPX" else "equity_history"))
    return dict(pairs=pairs, excluded=dict(missing), yhs_requests=0)
