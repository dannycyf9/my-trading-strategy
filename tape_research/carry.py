"""Offline replica of tape_live.Tape.manage at 3d5e1881. No persistence in a live ledger."""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache

from .rules import MAX_GAP, MAX_QUOTE_AGE, Quote, hours, local, sessions


@dataclass(frozen=True)
class Round:
    when: float
    day: date
    final: bool
    due_time: bool


@lru_cache(None)
def schedule(first, last):
    """Minute at :15 plus final pass. Never generate after-hours evidence on short days."""
    result = []
    for day in sessions(first,last):
        start, close = hours(day)
        standard = close-start == 390*60
        for t in range(int(start)+15, int(close), 60):
            result.append(Round(t, day, False, standard and t >= close-600))
        if standard:
            result.append(Round(close, day, True, True))
    return tuple(result)


@dataclass(frozen=True)
class Observation:
    q: Quote
    source: str


def sample(quotes, first, last):
    """Latest available quote at a scheduled check, never a subsequent print."""
    ticks = schedule(first,last)
    result = {}
    for source, stream in quotes:
        for q in stream:
            if q.bid < 0 or q.ask <= 0 or q.ask < q.bid or q.at > q.seen:
                continue
            i = bisect_right(ticks, q.seen, key=lambda r:r.when)
            if i and ticks[i-1].when == q.seen:
                i -= 1
            if i == len(ticks) or not 0 <= ticks[i].when-q.at <= MAX_QUOTE_AGE:
                continue
            if q.at < hours(ticks[i].day)[0]:
                continue
            old = result.get(i)
            if old is None or (q.at,q.seen) > (old.q.at,old.q.seen):
                result[i] = Observation(q, source)
    return result


def update(ref, peak, bid, ask, trail, due, final):
    """Preserve exact peak test, update order, binary comparisons and final bid handling."""
    if ask <= 0:
        return peak, None
    mid = (ask+bid)/2 if bid > 0 else ask/2
    current = max(peak, mid)
    saved = round(current,4) if current > peak else peak
    reason = None
    if mid/ref-1 <= -0.22:
        reason = 'stop'
    elif current/ref-1 >= 0.30 and mid <= max(ref*1.30,current*(1-trail/100)):
        reason = 'trail'
    elif due:
        reason = 'time'
    return saved, reason if bid > 0 or final else None


@dataclass(frozen=True)
class Outcome:
    reason: str
    sell: Quote | None
    peak: float
    rounds: int
    observed: int
    longest_missed: int
    held: int
    last: Quote
    source: str
    proxies: int
    prints: int
    missing_days: int
    exit_seen: float | None
    gap120: bool


def holes(streams, first, last):
    """Actual gaps above 120s inside sessions, ignoring the overnight clock."""
    seen = sorted(q.seen for _,quotes in streams for q in quotes)
    result = []
    for d in sessions(first,last):
        op, cl = hours(d)
        prev = op
        for t in seen[bisect_right(seen,op):bisect_right(seen,cl)]:
            if t-prev > MAX_GAP:
                result.append((prev,t))
            prev = t
        if cl-prev > MAX_GAP:
            result.append((prev,cl))
    return result


def has_gap(gaps,start,end):
    i = bisect_right(gaps,start,key=lambda pair:pair[1])
    while i<len(gaps) and gaps[i][0]<end:
        left,right = gaps[i]
        if min(right,end)-max(left,start)>MAX_GAP:
            return True
        i += 1
    return False


class Path:
    """Hold across sessions with no daily peak reset. Missing data never creates an exit."""
    def __init__(self, first, last, observations, gaps=()):
        self.ticks = schedule(first,last)
        self.obs = observations
        self.indices = sorted(observations)
        self.sessions = list(sessions(first,last))
        self.days = {d:i for i,d in enumerate(self.sessions)}
        self.gaps = gaps

    def trace(self, buy, expiry, trail):
        day = local(buy.seen).date()
        start = bisect_right(self.ticks,buy.seen,key=lambda r:r.when)
        end_day = min(expiry, self.sessions[-1])
        end = bisect_right(self.ticks,end_day,key=lambda r:r.day)
        peak = ref = round(buy.mid,4)
        last, source, prev = buy, '', start-1
        count = max_gap = proxies = prints = 0
        seen_days = {day}
        first_day = self.days[day]
        held = 1
        for k in range(bisect_right(self.indices,prev),len(self.indices)):
            i = self.indices[k]
            if i >= end:
                break
            tick, ob = self.ticks[i], self.obs[i]
            if ob.q.seen <= buy.seen or ob.q.at <= buy.at:
                continue
            held = self.days[tick.day]-first_day+1
            seen_days.add(tick.day)
            due = (held >= 8 or tick.day >= expiry-timedelta(days=1)) and tick.due_time
            max_gap = max(max_gap,i-prev-1)
            last, source, prev = ob.q, ob.source, i
            count += 1
            proxies += source == 'orders'
            prints += source == 'prints'
            peak, why = update(ref, peak, last.bid, last.ask, trail, due, tick.final)
            if why:
                return Outcome(why, last._replace(seen=tick.when), peak, i-start+1,
                               count,max_gap,held,last,source,proxies,prints,held-len(seen_days),last.seen,
                               has_gap(self.gaps,buy.seen,last.seen))
        held = bisect_right(self.sessions,end_day)-first_day
        reason = 'expired_no_exit' if expiry <= self.sessions[-1] else 'sample_end'
        return Outcome(reason,None,peak,end-start,count,max(max_gap,end-prev-1),held,
                       last,source,proxies,prints,held-len(seen_days),None,
                       has_gap(self.gaps,buy.seen,hours(self.sessions[first_day+held-1])[1]))
