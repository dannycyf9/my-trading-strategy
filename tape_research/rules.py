"""Frozen December research rules. All internal timestamps are UTC epoch seconds."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from math import isfinite
from typing import NamedTuple

from flow_strategy import ET, parse_occ_symbol, parse_ts_tz
from market_calendar import is_nyse_trading_day, nyse_close_hm

FEE = 0.65
STRESS = 10.0
WAIT = 60
MAX_QUOTE_AGE = 15
MAX_GAP = 120
INDEX = set("SPX SPXW NDX NDXP XSP RUT RUTW VIX VIXW DJX OEX XEO NANOS XND MRUT".split())


def stamp(raw):
    dt = parse_ts_tz(raw)
    if dt is None:
        raise ValueError("timestamp with explicit timezone required")
    return dt.timestamp()


def local(ts):
    return datetime.fromtimestamp(ts, ET)


def iso(ts):
    return local(ts).isoformat(timespec="microseconds") if ts is not None else ""


@lru_cache(None)
def hours(day):
    start = datetime.combine(day, time(9, 30), ET)
    end = datetime.combine(day, time(*nyse_close_hm(day)), ET)
    return start.timestamp(), end.timestamp()


def sessions(start, end):
    d = start
    while d <= end:
        if is_nyse_trading_day(d):
            yield d
        d += timedelta(days=1)


@lru_cache(None)
def deadline(day, expiry):
    last = expiry - timedelta(days=1)
    while not is_nyse_trading_day(last):
        last -= timedelta(days=1)
    days = list(sessions(day, day + timedelta(days=21)))
    return hours(min(last, days[7]))[1] - 600


class Quote(NamedTuple):
    seen: float
    at: float
    bid: float
    ask: float
    bid_size: int | None = None
    ask_size: int | None = None

    @property
    def mid(self):
        return (self.bid + self.ask) / 2

    def valid(self):
        return (0 < self.bid <= self.ask and isfinite(self.ask)
                and 0 <= self.seen - self.at <= MAX_QUOTE_AGE
                and self.bid_size != 0 and self.ask_size != 0)


@dataclass(frozen=True)
class Signal:
    symbol: str
    event: float
    seen: float
    premium: float
    spot: float
    volume: int
    oi: int
    gex: str = "unknown"
    gex_a: str = "unknown"

    @property
    def day(self):
        return local(self.seen).date()

    @property
    def terms(self):
        return terms(self.symbol)

    def eligible(self):
        ticker, expiry, _, _ = self.terms
        op, cl = hours(self.day)
        return (ticker not in INDEX and is_nyse_trading_day(self.day)
                and op <= self.event <= self.seen < cl - 600
                and self.seen - self.event <= 300 and self.premium >= 150000
                and self.volume > self.oi >= 0 and isfinite(self.premium)
                and self.seen < deadline(self.day, expiry))

    def contract_ok(self, a=False):
        _, expiry, side, strike = self.terms
        if not isfinite(self.spot) or self.spot <= 0:
            return False
        dist = (strike - self.spot) / self.spot * (1 if side == "C" else -1)
        dte = (expiry - self.day).days
        if a:
            return 2 <= dte <= 75 and 0 <= dist <= 0.08
        return 2 <= dte <= 120 and -0.05 <= dist <= 0.10


@lru_cache(None)
def terms(symbol):
    ticker, exp, side, strike = parse_occ_symbol(symbol)
    return ticker, date.fromisoformat(exp), side, strike


def gex_state(signal, snapshots, decision):
    """Use newest completed, received bucket. Missing Top cells are unknown."""
    ticker, expiry, side, strike = signal.terms
    visible = [(t, seen, data) for t, seen, data in snapshots.get(ticker, ())
               if t + 300 <= decision < t + 600 and seen <= decision]
    if not visible:
        return "unknown"
    data = max(visible, key=lambda item: item[:2])[2]
    try:
        spot = float(data["spot_usd"])
        by_exp, total = {}, defaultdict(float)
        for cell in data["cells"]:
            k, g = float(cell["strike_usd"]), float(cell["net_dealer_gex_usd"])
            if not (isfinite(g) and isfinite(k)):
                return "unknown"
            total[k] += g
            if cell["expiration"] == expiry.isoformat():
                by_exp[k] = g
        if strike not in by_exp or not isfinite(spot) or spot <= 0:
            return "unknown"
    except (TypeError, KeyError, ValueError):
        return "unknown"
    ranked = sorted(by_exp, key=lambda k: -abs(by_exp[k]))
    wall = max(total, key=lambda k: abs(total[k]))
    aligned = ranked[0] > spot if side == "C" else ranked[0] < spot
    ok = (strike in ranked[:4] and by_exp[strike] < 0 and aligned
          and wall > spot and total[wall] < 0)
    return "pass" if ok else "fail"
