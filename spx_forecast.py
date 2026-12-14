"""SPX morning scenarios. No broker, network, strategy state or training loop."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
import json
import math
import os
from pathlib import Path
from statistics import mean, median
import tempfile
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_trading_day
from research_archive import DEFAULT_RESEARCH_DIR, ResearchArchive
from spx_vertical import ts

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
VERSION = "spx_forecast_v1"
UI = Path(__file__).with_name("spx_forecast_ui.html")
STEP = timedelta(minutes=5)
GRACE = timedelta(minutes=3)
# 5m offsets from 10:05 ET. No afternoon labels required on short sessions.
CHECKS = (5, 11, 17, 23, 29)
LAST = CHECKS[-1]


def anchor(ds: str) -> datetime:
    return datetime.combine(date.fromisoformat(ds), time(10, 5), ET)


def number(v):
    if isinstance(v, bool) or not math.isfinite(float(v)):
        raise ValueError("invalid number")
    return float(v)


def candle(bar, expected):
    if ts(bar["end_at"]) != expected or bar.get("ticker", "SPX") != "SPX":
        raise ValueError("misaligned SPX bars")
    o, h, low, c = (number(bar[k]) for k in ("open", "high", "low", "close"))
    if not 0 < low <= min(o, c) <= max(o, c) <= h:
        raise ValueError("invalid OHLC")
    return [o, h, low, c]


def nodes(snapshot, ds, bucket):
    data = snapshot["data"]
    if (snapshot.get("_meta", {}).get("stale")
            or data["ticker"] != "SPX" or data["session_date_et"] != ds
            or ts(data["generated_at"]) != bucket or number(data["spot_usd"]) <= 0):
        raise ValueError("wrong SPX snapshot")
    out = {}
    for row in data["cells"]:
        if row["expiration"] != ds:
            continue
        k = number(row["strike_usd"])
        if k <= 0 or k in out:
            raise ValueError("bad strike")
        out[k] = number(row["net_dealer_gex_usd"])
    if len(out) < 2 or not sum(map(abs, out.values())):
        raise ValueError("insufficient 0DTE nodes")
    return out


def dominance(gex):
    """Signed balance of visible nodes only. Never impute a missing strike."""
    return sum(gex.values()) / sum(map(abs, gex.values()))


def issue(ds, bars, opening, current, *, received, issued):
    """Pure v1 forecast. Only accepts the 7 complete opening candles."""
    at = anchor(ds)
    if (not is_nyse_trading_day(at.date()) or not at <= received <= issued < at + GRACE
            or len(bars) != 7):
        raise ValueError("outside opening window or incomplete bars")
    candles = [candle(b, at + (i-6)*STEP) for i, b in enumerate(bars)]
    old = nodes(opening, ds, at - 7*STEP)
    now = nodes(current, ds, at - STEP)
    price = candles[-1][-1]
    center = mean(b[-1] for b in candles)
    unit = median(b[1]-b[2] for b in candles)
    if unit <= 0:
        raise ValueError("degenerate range")
    balance = dominance(now)
    change = balance - dominance(old)
    drift = (price-center) / unit
    # Hypotheses only. Positive visible balance favors rotation, negative
    # balance favors expansion. The ranks are not fitted probabilities.
    bias = max(-1, min(1, drift + (price-candles[0][0]) / (4*unit)))
    rotation = balance + 0.25*change
    scores = {"up": 1 + .55*bias - .20*rotation,
              "range": 1.4 - .55*abs(bias) + .35*rotation,
              "down": 1 - .55*bias - .20*rotation}
    # Nearest strong visible node in the opening neighborhood, or price mean.
    near = [k for k in now if abs(k-price) <= unit]
    pivot = max(near, key=lambda k: (abs(now[k]), -k)) if near else center
    pull = max(-.8, min(.8, (pivot-price)/unit))
    offsets = {"up": (.7, 1.35, 1.05, 1.85, 2.25),
               "range": (pull*.5, pull+.22, pull-.24, pull+.12, pull),
               "down": (-.7, -1.35, -1.05, -1.85, -2.25)}
    paths = []
    for name in sorted(scores, key=scores.get, reverse=True):
        paths.append({"id": name, "weight": round(scores[name]/sum(scores.values()), 5),
                      "targets": [round(price + unit*x, 2) for x in offsets[name]]})
    return {"date": ds, "version": VERSION, "ticker": "SPX",
            "issued": issued.astimezone(UTC).isoformat(), "opening": candles,
            "price": price, "unit": round(unit, 6), "mean": center,
            "balance": balance, "change": change, "pivot": pivot,
            "nodes": sorted(now.items()), "paths": paths}


def capture(tap, ds, bars, opening, current, snapshot_received, bars_received, clock):
    """Best-effort passive tap. Read side always selects the original version."""
    if not anchor(ds) <= snapshot_received <= bars_received:
        raise ValueError("invalid receipt order")
    result = issue(ds, bars, opening, current, received=bars_received, issued=clock())
    accepted = tap.tap_record(
        dataset=VERSION, record_key=f"{VERSION}:{ds}", ticker="SPX",
        session_date_et=ds, event_at_utc=result["issued"],
        received_at_utc=result["issued"], payload=result,
        metadata={"source": "live.run_once", "received_at_known": True,
                  "snapshot_received": snapshot_received.isoformat(),
                  "bars_received": bars_received.isoformat()},
    )
    if accepted is False:
        raise RuntimeError("forecast queue unavailable")


def evaluate_day(pred, actual, mode):
    """Join labels after issuance. Missing checkpoints leave a day unscored."""
    day = {"forecast": pred, "actual": actual, "mode": mode, "score": None}
    if not all(actual[i-1] for i in CHECKS):
        return day
    prices = [actual[i-1][-1] for i in CHECKS]
    errors = [[round(y-x, 6) for x, y in zip(p["targets"], prices)] for p in pred["paths"]]
    maes = [mean(map(abs, e)) for e in errors]
    day["score"] = {
        "mae": maes, "errors": errors[0], "top": maes[0] <= pred["unit"],
        "any": min(maes) <= pred["unit"], "closest": maes[0] == min(maes),
        "flat": mean(abs(y-pred["price"]) for y in prices),
        "mean": mean(abs(y-pred["mean"]) for y in prices),
    }
    return day


def summarize(days):
    scores = [d["score"] for d in days if d["score"]]
    if not scores:
        return {"n": 0}
    return {"n": len(scores), **{k: mean(float(s[k]) for s in scores)
                                  for k in ("top", "any", "closest", "flat", "mean")},
            "mae": mean(s["mae"][0] for s in scores),
            "check_mae": [mean(abs(s["errors"][i]) for s in scores) for i in range(len(CHECKS))]}


# Invalid envelopes must not mask other days. Archive I/O failures still propagate.
ROW_ERRORS = (KeyError, TypeError, ValueError, AttributeError, OverflowError)


def originals(archive, dataset, ds=None):
    return [r for r in archive.read_latest_records(dataset=dataset, ticker="SPX",
            session_date_et=ds, latest_only=False) if isinstance(r, dict) and r.get("version") == 1]


def _valid_prediction(pred):
    """Check frozen v1 fields used by the chart and scorer without refitting them."""
    def vector(values, size):
        return (isinstance(values, list) and len(values) == size
                and all(type(v) in (int, float) and math.isfinite(v) for v in values))

    paths = pred["paths"]
    return (vector([pred[k] for k in ("price", "unit", "mean", "pivot", "balance", "change")], 6)
            and pred["unit"] > 0 and pred["price"] > 0
            and isinstance(pred["opening"], list) and len(pred["opening"]) == 7
            and all(vector(b, 4) for b in pred["opening"])
            and isinstance(pred["nodes"], list) and len(pred["nodes"]) >= 2
            and all(vector(n, 2) for n in pred["nodes"])
            and isinstance(paths, list) and len(paths) == 3
            and {p["id"] for p in paths} == {"up", "range", "down"}
            and all(vector(p["targets"], len(CHECKS)) and vector([p["weight"]], 1)
                    and 0 <= p["weight"] <= 1 for p in paths))


def _forward_labels(archive, ds, at, now):
    actual = [None]*LAST
    first = {}
    for row in originals(archive, "spx_bars_5m_live", ds):
        try:
            if row["metadata"].get("received_at_known") is not True:
                continue
            end, recv = ts(row["event_at_utc"]), ts(row["received_at_utc"])
            ix, rem = divmod(end-at, STEP)
            if rem or not 1 <= ix <= LAST or not end <= recv <= now:
                continue
            if ix not in first or recv < first[ix]:
                actual[ix-1] = candle(row["payload"], end)
                first[ix] = recv
        except ROW_ERRORS:
            continue
    return actual


def forward_days(archive, now):
    days = []
    for row in originals(archive, VERSION):
        try:
            ds = row["session_date_et"]
            pred, meta = row["payload"], row["metadata"]
            at = anchor(ds)
            stamp = ts(pred["issued"])
            if (not is_nyse_trading_day(at.date()) or at.date().isoformat() != ds
                    or row["record_key"] != f"{VERSION}:{ds}" or pred["date"] != ds
                    or pred["version"] != VERSION or pred["ticker"] != "SPX"
                    or meta.get("source") != "live.run_once" or meta.get("received_at_known") is not True
                    or not at <= stamp < at + GRACE or not stamp <= ts(row["received_at_utc"]) <= now
                    or not at <= ts(meta["snapshot_received"]) <= ts(meta["bars_received"]) <= stamp
                    or not _valid_prediction(pred)):
                continue
        except ROW_ERRORS:
            continue
        actual = _forward_labels(archive, ds, at, now)
        day = evaluate_day(pred, actual, "forward")
        # A delayed label is useful for scoring, never imply the feed is current.
        expected = min(LAST, (now - at - GRACE) // STEP)
        day["lagging"] = expected > 0 and not any(actual[expected-1:])
        days.append(day)
    return days


def replay_day(archive, ds):
    from spx_backtest import (BacktestSafetyError, _session_snapshots,
                              build_causal_5m_bars, snapshot_visible_at)
    at = anchor(ds)

    def heat(name):
        return [r for r in originals(archive, name, ds)
                if ts(r["event_at_utc"]) in (at-7*STEP, at-STEP)]

    snaps, _ = _session_snapshots(heat("spx_heatmap_5m"), heat("spx_heatmap_5m_history"), ds)
    by_time = {}
    issued = at
    for snap in snaps:
        _, bucket, visible = snapshot_visible_at(snap)
        if bucket in (at-7*STEP, at-STEP):
            by_time[bucket] = snap
            issued = max(issued, visible)
    if len(by_time) != 2 or issued >= at + GRACE:
        raise ValueError("opening heatmap missing or late")

    # Separate opening data from labels before aggregation. A malformed future
    # minute cannot invalidate the opening, nor any other five-minute window.
    minutes = originals(archive, "spx_bars_1m_history", ds)
    rows = minutes or originals(archive, "spx_bars_5m_local_cache", ds)
    buckets = {}
    for row in rows:
        try:
            b = row["payload"]
            if minutes:
                start = ts(b["bar_at"])
                end = at + ((start-at)//STEP + 1)*STEP
            else:
                end = ts(b["end_at"])
            if at - 7*STEP < end <= at + LAST*STEP:
                # A backfill's download timestamp is not a live receipt.
                # Only explicit receipts may delay the opening issue.
                if end <= at:
                    if row.get("metadata", {}).get("received_at_known") is True:
                        issued = max(issued, ts(row["received_at_utc"]))
                    if b.get("received_at_utc"):
                        issued = max(issued, ts(b["received_at_utc"]))
                buckets.setdefault(end, []).append(b)
        except ROW_ERRORS:
            continue

    def bar_at(end):
        group = buckets.get(end, [])
        if len(group) != (5 if minutes else 1):
            raise ValueError("missing or duplicate bar")
        # Historical labels may have arrived after their candle closed.
        # The group contains only that candle, never later prices.
        cutoff = issued if end <= at else (end if minutes else at + LAST*STEP)
        bars, _ = build_causal_5m_bars(as_of=cutoff, session_date_et=ds,
                                      bars_1m=group if minutes else None,
                                      bars_5m_cache=None if minutes else group)
        bar, = bars
        return bar

    opening = [bar_at(at-i*STEP) for i in range(6, -1, -1)]
    pred = issue(ds, opening, by_time[at-7*STEP], by_time[at-STEP], received=issued, issued=issued)
    actual = [None]*LAST
    for i in range(1, LAST+1):
        end = at + i*STEP
        try:
            actual[i-1] = candle(bar_at(end), end)
        except (BacktestSafetyError, *ROW_ERRORS):
            continue
    return evaluate_day(pred, actual, "replay")


def replay(archive, today):
    from spx_backtest import BacktestSafetyError
    rows = archive.conn.execute("""
        SELECT DISTINCT session_date_et FROM records WHERE ticker='SPX'
        AND dataset IN ('spx_bars_1m_history','spx_bars_5m_local_cache','spx_heatmap_5m_history')
        AND session_date_et < ? ORDER BY session_date_et""", (today,))
    days, skipped = [], []
    for ds, in rows.fetchall():
        try:
            days.append(replay_day(archive, ds))
        except (BacktestSafetyError, *ROW_ERRORS):
            skipped.append(ds)
    return {"days": days, "skipped": skipped, "version": VERSION}


def payload(root, now=None):
    root = Path(root)
    now = now or datetime.now(UTC)
    cache = root / (VERSION+".json")
    data = json.loads(cache.read_text()) if cache.exists() else {"days": [], "skipped": [], "version": VERSION}
    if data["version"] != VERSION:
        raise ValueError("incompatible replay cache")
    forward = []
    if (root/"index.sqlite3").exists():
        with closing(ResearchArchive(root, read_only=True)) as archive:
            forward = forward_days(archive, now)
    return {**data, "checks": CHECKS, "asof": now.isoformat(), "forward": forward,
            "stats": {"forward": summarize(forward), "replay": summarize(data["days"])}}


def atomic_write(path, text):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as f:
        try:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
        finally:
            Path(f.name).unlink(missing_ok=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--research-dir", type=Path, default=DEFAULT_RESEARCH_DIR)
    args = p.parse_args()
    root = args.research_dir
    marker = "/*OFFLINE*/null"
    try:
        template = UI.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        p.error("forecast template unavailable; previous exports preserved")
    if template.count(marker) != 1:
        p.error("expected exactly one offline marker; previous exports preserved")
    with closing(ResearchArchive(root, read_only=True)) as archive:
        result = replay(archive, datetime.now(ET).date().isoformat())
    if not result["days"]:
        p.error("no complete opening data; previous export preserved")
    atomic_write(root/(VERSION+".json"), json.dumps(result, allow_nan=False, separators=(",", ":")))
    data = payload(root)
    embedded = json.dumps(data, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    html = template.replace(marker, embedded, 1)
    atomic_write(root/(VERSION+".html"), html)
    print(json.dumps({"stats": data["stats"], "skipped": data["skipped"],
                      "html": str(root/(VERSION+".html"))}, indent=2))


if __name__ == "__main__":
    main()
