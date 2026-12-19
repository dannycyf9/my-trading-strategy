"""Closed RTH bars only. No Nightwatch client, broker endpoints or live quote fallback."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, HTTPRedirectHandler, Request
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_trading_day, nyse_close_hm
from secrets_loader import get_secret

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
INDEXES = {"SPX", "VIX", "VIX1D", "NDX", "RUT", "DJI", "XSP"}
FIELDS = ("open", "high", "low", "close")


def session_bounds(day):
    d = date.fromisoformat(day)
    if not is_nyse_trading_day(d) or d.isoformat() != day:
        raise ValueError("Expected an NYSE trading date YYYY-MM-DD")
    return (datetime.combine(d, time(9, 30), ET), datetime.combine(d, time(*nyse_close_hm(d)), ET))


def valid_bar(row):
    try:
        o, h, l, c = [row[k] for k in FIELDS]
        v = row.get("volume", 0)
        return (all(type(x) in (int, float) and math.isfinite(x) for x in (o, h, l, c, v))
                and 0 < l <= min(o, c) <= max(o, c) <= h and v >= 0)
    except (KeyError, TypeError, OverflowError):
        return False


def clean_minutes(rows, day, now):
    """Reject off-grid, conflicting and incomplete bars. Never interpolate OHLC."""
    start, end = session_bounds(day)
    by_time = {}
    for b in rows:
        t = b.get("time")
        if type(t) is not int or t % 60 or not start.timestamp() <= t < end.timestamp():
            continue
        if t + 60 > now.timestamp() or not valid_bar(b):
            continue
        if t in by_time and by_time[t] != b:
            by_time[t] = None
        else:
            by_time[t] = b
    return [by_time[t] for t in sorted(by_time) if by_time[t] is not None]


def daily(rows, day):
    start, end = session_bounds(day)
    if [b["time"] for b in rows] != list(range(int(start.timestamp()), int(end.timestamp()), 60)):
        return None
    return dict(time=day, open=rows[0]["open"], high=max(b["high"] for b in rows),
                low=min(b["low"] for b in rows), close=rows[-1]["close"],
                volume=sum(b.get("volume", 0) for b in rows))


def spx_archive_minutes(archive, day, now):
    rows = []
    for env in archive.read_latest_records(dataset="spx_bars_1m_history", session_date_et=day, ticker="SPX"):
        b = env["payload"]
        if b.get("ticker", "SPX") != "SPX":
            continue
        stamp = datetime.fromisoformat(b["bar_at"].replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.microsecond:
            continue
        rows.append(dict(time=int(stamp.timestamp()), volume=0,
                         **{k: b.get(k + "_usd", b.get(k)) for k in FIELDS}))
    return clean_minutes(rows, day, now)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def alpaca_minutes(ticker, day, now, *, opener=None):
    """Single symbol, completed session, unadjusted SIP, no automatic retries."""
    start, end = session_bounds(day)
    if ticker in INDEXES or not re.fullmatch(r"[A-Z]{1,5}(?:\.[A-Z])?", ticker):
        raise ValueError("Only US equity/ETF symbols are supported by this adapter")
    if now < end + timedelta(minutes=20):
        raise ValueError("Historical SIP disabled until NYSE close + 20 minutes")
    key, secret = (get_secret(k) for k in ("APCA_API_KEY_ID", "APCA_API_SECRET_KEY"))
    if not key or not secret:
        raise ValueError("Missing APCA_API_KEY_ID / APCA_API_SECRET_KEY")
    fetch = opener or build_opener(NoRedirect).open
    params = dict(symbols=ticker, timeframe="1Min", feed="sip", adjustment="raw", asof="-",
                  start=start.isoformat(), end=(end - timedelta(seconds=1)).isoformat(), limit=1000)
    bars, seen = [], set()
    for _ in range(5):
        req = Request("https://data.alpaca.markets/v2/stocks/bars?" + urlencode(params),
                      headers={"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
        with fetch(req, timeout=10) as response:
            data = json.load(response)
        if not isinstance(data, dict) or not isinstance(data.get("bars"), dict) or set(data["bars"]) != {ticker}:
            raise ValueError("No matching bars in Alpaca response")
        for b in data["bars"][ticker]:
            stamp = datetime.fromisoformat(b["t"].replace("Z", "+00:00"))
            if stamp.tzinfo is None or stamp.microsecond:
                raise ValueError("Invalid timestamp")
            bars.append(dict(time=int(stamp.timestamp()), open=b["o"], high=b["h"],
                             low=b["l"], close=b["c"], volume=b["v"]))
        token = data["next_page_token"]
        if token is None:
            return clean_minutes(bars, day, now)
        if not isinstance(token, str) or not token or token in seen:
            raise ValueError("Invalid pagination token")
        seen.add(token)
        params["page_token"] = token
    raise ValueError("Truncated Alpaca response")


def history_path(state, ticker, day):
    session_bounds(day)
    if not re.fullmatch(r"[A-Z0-9.]{1,12}", ticker) or ticker.startswith("."):
        raise ValueError("Invalid symbol")
    return Path(state) / "bar_history" / ticker / (day + ".json")


def repair(state, ticker, day, cached, now, *, fetch=False, opener=None):
    """Fill holes in a separate historical view. Never rewrite live or original bars."""
    file = history_path(state, ticker, day)
    start, end = session_bounds(day)
    base = clean_minutes(cached, day, now)
    indexed = {b["time"]: dict(b, source="desk_cache") for b in base}
    conflicts = []
    disputed = {}
    if file.exists():
        doc = json.loads(file.read_text())
        if doc["ticker"] != ticker or doc["day"] != day:
            raise ValueError("History file does not match session")
        conflicts.extend(doc.get("conflicts", []))
        disputed.update(doc.get("disputed", {}))
        for b in clean_minutes(doc["bars"], day, now):
            if b.get("source") in ("alpaca_sip", "spx_archive"):
                t = b["time"]
                if t in indexed and any(indexed[t][k]!=b[k] for k in FIELDS):
                    conflicts.append(t)
                    disputed[str(t)] = [indexed[t], b]
                indexed.setdefault(t, b)
    grid = range(int(start.timestamp()), min(int(end.timestamp()), int(now.timestamp()) // 60 * 60), 60)
    source = None
    extra = []
    if fetch and ticker in INDEXES:
        raise ValueError("Alpaca equity bars cannot substitute for index prices")
    if len(indexed) < len(grid):
        archive_root = Path(state) / "research"
        if ticker == "SPX" and (archive_root / "index.sqlite3").exists():
            from research_archive import ResearchArchive
            with closing(ResearchArchive(archive_root, read_only=True)) as archive:
                extra = spx_archive_minutes(archive, day, now)
            source = "spx_archive"
        elif fetch:
            extra = alpaca_minutes(ticker, day, now, opener=opener) if opener else alpaca_minutes(ticker, day, now)
            source = "alpaca_sip"
    for b in extra:
        t = b["time"]
        if t in indexed and any(indexed[t][k] != b[k] for k in FIELDS):
            conflicts.append(t)
            disputed[str(t)] = [indexed[t], dict(b,source=source)]
        indexed.setdefault(t, dict(b, source=source))
    bars = [indexed[t] for t in grid if t in indexed]
    missing = [t for t in grid if t not in indexed]
    result = dict(ticker=ticker, day=day, expected=len(grid), missing=missing,
                  conflicts=sorted(set(conflicts)), available=len(bars), source_checked=source,
                  yhs_rest_calls=0, history_only=True, as_of=now.astimezone(UTC).isoformat())
    if extra:
        file.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=file.parent, delete=False) as tmp:
            json.dump(dict(result, bars=bars, disputed=disputed), tmp, allow_nan=False)
        os.replace(tmp.name, file)
    return result, bars


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--ticker", required=True, type=str.upper)
    parser.add_argument("--state-dir", type=Path, default=Path("state"))
    parser.add_argument("--alpaca", action="store_true", help="Use historical SIP only for missing equity minutes")
    args = parser.parse_args()
    db = args.state_dir / "spx_pulse_desk.sqlite3"
    rows = []
    try:
        if db.is_file():
            with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                rows = [dict(b) for b in conn.execute(
                    "SELECT time_sec AS time,open,high,low,close,volume FROM bars_1m_v2 WHERE ticker=? AND session_date_et=?",
                    (args.ticker, args.date))]
        result, _ = repair(args.state_dir, args.ticker, args.date, rows, datetime.now(UTC), fetch=args.alpaca)
    except HTTPError as exc:
        parser.error(f"Alpaca HTTP {exc.code}, Retry-After={exc.headers.get('Retry-After', 'unknown')}. No fallback.")
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
        parser.error(str(exc) if isinstance(exc, ValueError) else type(exc).__name__)
    print(json.dumps(result, indent=2))
    return 2 if result["missing"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
