"""Causal, counterfactual exhaustion labels for Flow MAIN. Never closes a position."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import math
from statistics import median

from flow_strategy import ET, FlowConfig, FlowExitDecision, parse_ts_tz
from market_calendar import is_nyse_trading_day, nyse_close_hm

MINUTE = timedelta(minutes=1)
WINDOW = 25 * MINUTE
SIGNAL_TTL = 2 * MINUTE
MIN_MOVE = 0.002
PAGE_LIMIT = 500


class TruncatedWindow(ValueError):
    """A single date page cannot establish coverage of this window."""


def bucket_end(now: datetime) -> datetime:
    et = now.astimezone(ET)
    return et.replace(minute=et.minute // 5 * 5, second=0, microsecond=0)


def _candle(values):
    if len(values) != 4 or any(isinstance(x, bool) for x in values):
        raise ValueError("bad OHLC")
    o, h, low, c = map(float, values)
    if not (0 < low <= min(o, c) <= max(o, c) <= h and all(map(math.isfinite, (o, h, low, c)))):
        raise ValueError("bad OHLC")
    return o, h, low, c


def stock_window(body: dict, ticker: str, requested: datetime, received: datetime) -> dict:
    """Keep only the 25 exact, contiguous, closed RTH minutes ending at the request boundary."""
    data = body["data"]
    end = bucket_end(requested)
    start = end - WINDOW
    meta = body.get("_meta") or {}
    if not isinstance(meta, dict) or not isinstance(data, dict) or not isinstance(data.get("bars"), list):
        raise ValueError("invalid stock response")
    count = len(data["bars"])
    for source in (body, meta, data):
        if (source.get("next_cursor") or source.get("has_more") or count > PAGE_LIMIT
                or int(source.get("total_bars") or 0) > count):
            raise TruncatedWindow("pagination or oversized response")
    if (meta.get("stale") or data.get("ticker", ticker) != ticker
            or data.get("interval", "1m") != "1m" or received < requested or bucket_end(received) != end
            or not is_nyse_trading_day(end.date()) or (end.hour, end.minute) < (9, 55)
            or (end.hour, end.minute) > nyse_close_hm(end.date())):
        raise ValueError("invalid stock window")
    minutes = {}
    for b in data["bars"]:
        stamp = parse_ts_tz(b.get("bar_at") or b.get("start_at"))
        if stamp is None:
            raise ValueError("minute lacks timestamp")
        if stamp.astimezone(ET).date() != end.date():
            raise TruncatedWindow("unexpected trading date")
        # A date-only page may include premarket and the forming minute.
        if not start <= stamp < end:
            continue
        if (stamp.second or stamp.microsecond or stamp in minutes or b.get("ticker", ticker) != ticker
                or b.get("complete") is False or b.get("is_final") is False):
            raise ValueError("bad minute")
        if "available_at" in b:
            available = parse_ts_tz(b["available_at"])
            if available is None or not stamp + MINUTE <= available <= received:
                raise ValueError("minute not visible")
        minutes[stamp] = _candle([b[k + "_usd"] for k in ("open", "high", "low", "close")])
    if len(minutes) != 25:
        if count == PAGE_LIMIT:
            raise TruncatedWindow("full page without current window")
        raise ValueError("missing minute")
    ordered = [minutes[t] for t in sorted(minutes)]
    bars = []
    for i in range(0, 25, 5):
        block = ordered[i:i+5]
        bars.append([block[0][0], max(b[1] for b in block), min(b[2] for b in block), block[-1][3]])
    return dict(ticker=ticker, end=end.isoformat(), received_at=received.isoformat(), bars_5m=bars)


def _bearish(bars):
    """Evaluate in call coordinates. A put mirrors the entire price axis."""
    a, b, c, sweep, last = bars
    # abs() keeps the threshold symmetric on the reflected put price axis.
    typical = median(h - low for _, h, low, _ in bars)
    minimum = max(abs(c[3]) * MIN_MOVE, typical)
    if max(bar[1] for bar in bars) - min(bar[2] for bar in bars) < minimum:
        return None
    ceiling = max(a[1], b[1], c[1])
    if (sweep[1] > ceiling > sweep[3] and last[3] < last[0] and last[3] < sweep[2]
            and sweep[1] - last[3] >= minimum and sweep[1] - ceiling >= minimum * 0.1):
        return "SWEEP"
    # A rising sequence followed by two opposite bodies and a close below
    # both prior impulse lows. One small pullback cannot qualify.
    if (a[3] < b[3] < c[3] and b[3] > b[0] and c[3] > c[0]
            and sweep[3] < sweep[0] and last[3] < last[0]
            and last[3] < sweep[3] < c[3] and last[3] < min(b[2], c[2])
            and c[3] - last[3] >= minimum):
        return "STRUCTURE"
    return None


def apply_exhaustion(decision: FlowExitDecision, pos: dict, window: dict | None,
                     now: datetime, quote_at: datetime, bid: float, ask: float | None,
                     cfg: FlowConfig) -> FlowExitDecision:
    """Return a hypothetical exit. Retain the caller's baseline decision unchanged."""
    if (not window or pos.get("ledger") != "MAIN" or pos.get("right") not in ("C", "P")
            or decision.reason not in ("HOLD", "HOLD_STOP_BREACH_1") or decision.should_exit
            or ask is None or not (0 < bid <= ask and math.isfinite(ask))
            or (ask - bid) / ((ask + bid) / 2) > cfg.stops_on_hold_spread_pct
            or not 0 <= (now - quote_at).total_seconds() <= cfg.max_exit_quote_age_sec):
        return decision
    end = bucket_end(now)
    opened = parse_ts_tz(pos.get("opened_at"))
    seen = parse_ts_tz(window.get("received_at"))
    previous = parse_ts_tz(pos.get("last_mark_quote_at"))
    if (window.get("ticker") != pos["ticker"] or parse_ts_tz(window.get("end")) != end
            or not seen or not end <= seen < quote_at or not opened or opened > end - 10 * MINUTE
            or now - end > SIGNAL_TTL or (previous is not None and previous > seen)
            or not is_nyse_trading_day(end.date()) or (end.hour, end.minute) < (9, 55)
            or (end.hour, end.minute) > nyse_close_hm(end.date())):
        return decision
    bars = [_candle(row) for row in window["bars_5m"]]
    call = pos["right"] == "C"
    pattern = _bearish(bars if call else [(-o, -low, -h, -c) for o, h, low, c in bars])
    if pattern:
        side = "BULL" if call else "BEAR"
        return replace(decision, should_exit=True, reason=f"ICT_{side}_EXHAUSTION_{pattern}")
    return decision
