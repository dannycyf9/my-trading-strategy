"""Deterministic long-option replay. A missing exit never releases capital."""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import timedelta
from functools import lru_cache
from itertools import product
from math import floor

from .rules import (Quote, Signal, MAX_GAP, FEE, WAIT, STRESS, deadline, hours, local,
                    sessions, iso)


@dataclass(frozen=True)
class Arm:
    layer: str
    delay: int = 0
    trail: int = 20
    single: bool = False

    @property
    def label(self):
        if self.layer == "A":
            return "A"
        return f"B-{self.layer}-{self.delay}s-{self.trail}pct-{'one' if self.single else 'target'}"


A = Arm("A", 300, 10)
ARMS = [A] + [Arm(*p) for p in product(("L1", "L2", "L3"), (0, 60, 300), (20, 10, 15), (False, True))]
# L2 restricted to informative GEX, for a coverage-matched comparison to L3.
ARMS.append(Arm("known"))


def gate(s, layer):
    if not s.eligible():
        return "ineligible"
    if layer != "A" and s.premium < 200000:
        return "premium"
    if layer != "L1" and not s.contract_ok(layer == "A"):
        return "contract"
    status = s.gex_a if layer == "A" else s.gex
    if layer in ("A", "L3", "known") and status == "unknown":
        return "gex_unknown"
    if layer in ("A", "L3") and status != "pass":
        return "gex_fail"
    return ""


def quantity(q, arm):
    if arm.single:
        return 1
    return max(1, round(18 / q.ask) if arm == A else floor(18 / q.ask + 0.5 + 1e-10))


def entry(s, quotes, delay, strict):
    target = max(s.seen, s.event + 300) if delay == "A" else s.seen + delay
    stop = min(hours(s.day)[1] - 600, deadline(s.day, s.terms[1]))
    if target >= stop:
        return None, "cutoff"
    i = bisect_right(quotes, target, key=lambda q: q.seen)
    while i < len(quotes):
        q = quotes[i]
        if q.seen >= stop or q.seen > target + WAIT:
            break
        if q.valid() and (not strict or q.at > target):
            return i, ""
        i += 1
    return None, "no_quote"


@lru_cache(None)
def next_day(d):
    return next(sessions(d + timedelta(days=1), d + timedelta(days=10)))


def trace(quotes, index, end, due, trail, strict, minute=False):
    """Return the first observed trigger. Never bridge a missing session."""
    first = prev = quotes[index]
    ref = peak = first.mid
    day = local(first.seen).date()
    close = hours(day)[1]
    sparse = False
    last_check = first.seen
    for i in range(index + 1, len(quotes)):
        q = quotes[i]
        if q.seen > end:
            break
        if q.seen <= prev.seen or not q.valid():
            continue
        if q.seen >= close:
            new_day = local(q.seen).date()
            if new_day != next_day(day) or due < close:
                return "missing_session", None, peak, prev, True
            op, new_close = hours(new_day)
            gap = max(close - prev.seen, q.seen - op)
            day, close = new_day, new_close
        else:
            gap = q.seen - prev.seen
        if gap > MAX_GAP:
            sparse = True
            if strict:
                return "gap", None, peak, prev, True
        prev = q
        if minute and q.seen < last_check + 60 and q.seen < due:
            continue
        last_check = q.seen
        old_peak = peak
        peak = max(peak, q.mid)
        reason = None
        if q.mid <= ref * 0.78 + 1e-9:
            reason = "stop"
        elif (old_peak >= ref * 1.30 - 1e-9 and q.mid < old_peak
              and q.mid <= max(1.30 * ref, old_peak * (1 - trail / 100)) + 1e-9):
            reason = "trail"
        elif q.seen >= due:
            reason = "time"
        if reason:
            return reason, q, peak, q, sparse
    missing = end - prev.seen > MAX_GAP
    reason = "missing_exit" if end >= due else "sample_end"
    if missing and strict:
        reason = "gap"
    return reason, None, peak, prev, sparse or missing


@dataclass
class Trade:
    signal: Signal
    buy: Quote
    qty: int
    reason: str
    sell: Quote | None
    peak: float
    last: Quote
    sparse: bool

    @property
    def cost(self):
        return round(self.qty * (100 * self.buy.ask + FEE), 2)

    @property
    def net(self):
        if not self.sell:
            return None
        return round(self.qty * (100 * (self.sell.bid - self.buy.ask) - 2 * FEE), 2)

    @property
    def stressed(self):
        return round(self.net - self.qty * STRESS, 2) if self.sell else None

    @property
    def key(self):
        return self.signal.symbol, self.signal.seen, self.signal.event

    def export(self, arm, end):
        s, q, x = self.signal, self.buy, self.sell
        fresh = (not x and self.reason == "sample_end" and 0 <= end - self.last.seen <= MAX_GAP
                 and (self.last.bid_size is None or self.last.bid_size >= self.qty))
        return dict(symbol=s.symbol, event_et=iso(s.event), seen_et=iso(s.seen),
                    premium=s.premium, gex=s.gex_a if arm == A else s.gex,
                    buy_et=iso(q.seen), buy_quote_et=iso(q.at),
                    ask=round(q.ask, 6), ask_size=q.ask_size, entry_mid=round(q.mid, 5), qty=self.qty,
                    cost=self.cost, peak_mid=round(self.peak, 5), reason=self.reason,
                    sell_et=iso(x.seen if x else None), sell_quote_et=iso(x.at if x else None),
                    bid=round(x.bid, 6) if x else None, bid_size=x.bid_size if x else None,
                    last_seen_et=iso(self.last.seen), last_bid=round(self.last.bid, 6), sparse=self.sparse,
                    open_mark=round(self.last.bid*100*self.qty-self.cost, 2) if fresh else None,
                    net=self.net, stressed=self.stressed)


def simulate_symbol(signals, quotes, strict, end, arms, rejects):
    """Cache quote paths within one contract. Never use a realized outcome for entry."""
    paths, candidates = {}, defaultdict(list)
    for s in signals:
        checks, entries = {}, {}
        for arm in arms:
            layer = arm.layer
            if layer not in checks:
                checks[layer] = gate(s, layer)
            reason = checks[layer]
            if reason:
                rejects[arm][reason] += 1
                continue
            delay = "A" if arm == A else arm.delay
            if delay not in entries:
                entries[delay] = entry(s, quotes, delay, strict)
            i, reason = entries[delay]
            if i is None:
                rejects[arm][reason] += 1
                continue
            q = quotes[i]
            cap = 0.25 if arm == A else 0.10
            if layer != "L1" and q.ask - q.bid > cap * q.mid + 1e-9:
                rejects[arm]["spread"] += 1
                continue
            if arm == A and q.ask > 36:
                rejects[arm]["cost"] += 1
                continue
            qty = quantity(q, arm)
            if q.ask_size is not None and q.ask_size < qty:
                rejects[arm]["depth"] += 1
                continue
            k = i, arm.trail, arm == A
            if k not in paths:
                paths[k] = trace(quotes, i, end, deadline(s.day, s.terms[1]), arm.trail, strict, arm == A)
            why, sell, peak, last, sparse = paths[k]
            if sell and sell.bid_size is not None and sell.bid_size < qty:
                why, sell = "exit_depth", None
            candidates[arm].append(Trade(s, q, qty, why, sell, peak, last, sparse))
    return candidates


def select(trades, arm, rejected):
    """Chronological admission. Unknown positions continue to consume slots."""
    admitted, open_book, closed, used = [], {}, {}, Counter()
    for t in sorted(trades, key=lambda x: (x.buy.seen, x.signal.event, x.signal.symbol)):
        s, day = t.signal, t.signal.day
        if arm == A:
            for sym, held in list(open_book.items()):
                if held.sell and held.sell.seen < t.buy.seen:
                    closed[sym] = local(held.sell.seen).date()
                    del open_book[sym]
        elif s.symbol in open_book:
            held = open_book[s.symbol]
            if held.sell and held.sell.seen < s.seen:
                closed[s.symbol] = local(held.sell.seen).date()
                del open_book[s.symbol]
        if s.symbol in open_book or closed.get(s.symbol) == day or (arm == A and s.symbol in closed):
            rejected["duplicate"] += 1
        elif arm == A and (used[day] >= 5 or len(open_book) >= 10):
            rejected["capacity"] += 1
        else:
            open_book[s.symbol] = t
            used[day] += 1
            admitted.append(t)
    return admitted
