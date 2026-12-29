"""Bounded TD-031 data checks. No monitoring cycle, account access, or notifications."""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout
from datetime import timedelta
import json
import sys
import time

from .calendar import session_for, trading_days_between
from .data import ET, LAG, STEP
from .eod_watchlist import build_eod_watchlist
from .live_monitor import EquitySwingMonitor
from .moomoo_client import MoomooDataClient, PILOT, local_quotes, observe_rollover, quota
from .snapshot import Unverified
from .universe import load_universe


def check_history(client, today):
    prior = trading_days_between(today - timedelta(days=275), today - timedelta(days=1))
    regular = [s for s in prior if not s.half][-20:]
    if len(prior) < 159 or len(regular) < 20:
        raise Unverified("MOOMOO_SHORT_CALENDAR")
    daily = client.fetch_bars(PILOT, timeframe="1Day", expected_feed="MOOMOO",
                              start=prior[0].start.replace(hour=0, minute=0), end=prior[-1].close)
    intraday = client.fetch_bars(PILOT, timeframe="5Min", expected_feed="MOOMOO",
                                 start=regular[0].start, end=regular[-1].close)
    required = {s.start.date() for s in prior[-159:]}
    slots = {s.start + i * STEP for s in regular for i in range(78)}
    summary = {}
    for sym in PILOT:
        dates = {b["t"].date() for b in daily[sym]}
        bars = {b["t"]: b for b in intraday[sym]}
        summary[sym] = {"daily": len(dates), "missing_last_159": len(required - dates),
                        "regular_5m": len(slots.intersection(bars)),
                        "fractional_5m": sum(bars[t]["volume_shares"].denominator != 1
                                             for t in slots.intersection(bars)),
                        "missing_5m": len(slots.difference(bars)),
                        "zero_volume_5m": sum(bars[t]["v"] == 0 for t in slots.intersection(bars))}
    if any(s["missing_last_159"] or s["missing_5m"] for s in summary.values()):
        raise Unverified(f"MOOMOO_INCOMPLETE_HISTORY:{summary}")
    # Exercise the engine's actual input conversion against the same frozen responses.
    class Snapshot:
        feed = "moomoo"
        feed_label = "MOOMOO"
        snapshot_store = None

        def fetch_bars(self, symbols, *, timeframe, start, end, expected_feed):
            if expected_feed != self.feed_label:
                raise Unverified("MOOMOO_FEED_MISMATCH")
            data = {"1Day": daily, "5Min": intraday}[timeframe]
            return {sym: [r for r in data[sym] if start <= r["t"] and r["end"] <= end]
                    for sym in symbols}

    members, _ = load_universe()
    sample = tuple(m for m in members if m.symbol in ("AAPL", "NVDA"))
    snapshot = Snapshot()
    eod = build_eod_watchlist(snapshot, target_date=prior[-1].start.date(), universe_members=sample,
                              universe_meta={"evidence_level": "DIAGNOSTIC_ONLY"}, include_news=False,
                              now_utc=client.clock())
    if eod["feed"] != "MOOMOO" or eod["funnel"]["history_complete"] != 2:
        raise Unverified("MOOMOO_EOD_INPUTS")
    monitor = EquitySwingMonitor(feed="moomoo", client=snapshot, universe=sample)
    next_session = trading_days_between(prior[-1].start.date() + timedelta(days=1),
                                        today + timedelta(days=7))[0]
    prepared = monitor.prepare_premarket(next_session, now=client.clock(), use_cache=False)
    sources = prepared["sources"]
    if (prepared["funnel"]["history_complete"] != 2 or prepared["regime"] == "UNKNOWN"
            or len(sources) != 2 or any(s.feed != "MOOMOO" or s.filtering != "moomoo-raw-end-v1"
                                         for s in sources.values())):
        raise Unverified("MOOMOO_PREMARKET_INPUTS")
    return {"through": str(prior[-1].start.date()), "first_full_session": str(regular[0].start.date()),
            "eod_history_complete": eod["funnel"]["history_complete"],
            "coverage": summary, "engine_history_complete": prepared["funnel"]["history_complete"]}


def check_live(client):
    now = client.clock()
    session = session_for(now.date())
    boundary = session.start + ((now - session.start) // STEP + 1) * STEP
    if boundary - now < timedelta(seconds=10):
        boundary += STEP
    if now < session.start or boundary >= session.close:
        raise Unverified("MOOMOO_NEED_RTH_ROLLOVER")
    timing = observe_rollover(client.q, client.sdk, boundary)
    time.sleep(max(0, (boundary + LAG - client.clock()).total_seconds()))
    rows, tags = client.fetch_intraday_5min(PILOT, session, as_of=client.clock())
    for sym in PILOT:
        item = timing["US." + sym]
        if (not item["before"] or item["next_bar_seconds"] is None
                or tags[sym] != "ELIGIBLE" or rows[sym][-1]["end"] != boundary):
            raise Unverified(f"MOOMOO_UNVERIFIED_ROLLOVER:{sym}")
        item["completed_bars"] = len(rows[sym])
        item["read_seconds"] = (rows[sym][-1]["received_at"] - boundary).total_seconds()
    # Separate fetch after observation. Never backfill the observed values.
    history = client.fetch_bars(PILOT, timeframe="5Min", start=session.start, end=boundary,
                                expected_feed="MOOMOO")
    for sym in PILOT:
        live = rows[sym]
        check = history[sym]
        if [x["t"] for x in live] != [x["t"] for x in check]:
            raise Unverified(f"MOOMOO_RECHECK_COVERAGE:{sym}")
        item = timing["US." + sym]
        item["ohlc_diffs"] = sum(any(a[k] != b[k] for k in ("o", "h", "l", "c"))
                                 for a, b in zip(live, check))
        item["volume_diffs"] = sum(a["volume_shares"] != b["volume_shares"]
                                   for a, b in zip(live, check))
    different = any(x["ohlc_diffs"] or x["volume_diffs"] for x in timing.values())
    return {"boundary": boundary.isoformat(), "timing": timing,
            "comparison": "REVIEW_DIFFERENCES" if different else "MATCH"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", action="store_true", help="Check five symbols, using history quota")
    parser.add_argument("--live", action="store_true", help="Observe one RTH rollover and compare history for five symbols")
    args = parser.parse_args()
    if not (args.history or args.live):
        parser.error("choose --history and/or --live")
    with redirect_stdout(sys.stderr), local_quotes() as (q, sdk):
        client = MoomooDataClient(q, sdk)
        result = {"status": "DIAGNOSTIC_ONLY", "before": quota(q)}
        if args.history:
            result["history"] = check_history(client, client.clock().date())
        if args.live:
            result["live"] = check_live(client)
        result["as_of"] = client.clock().isoformat()
        result["before_disconnect"] = quota(q)
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
