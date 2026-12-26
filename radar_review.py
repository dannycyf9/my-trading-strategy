"""Offline Radar replay, aligned daily comparisons and ledger-side counterfactuals."""

from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import mean, median
from tempfile import TemporaryDirectory

from market_calendar import is_nyse_trading_day
from radar_store import (
    DB_NAME,
    RadarWorker,
    load_versions,
    manual,
    read,
    series,
    snapshot,
)
from spx_radar import ET, FIXED, ROLLING, UTC, et_minute, events, normal, utc
from trade_investigation import _valid_pulse_quote
from trade_review_data import (
    ResearchIndexReader,
    collect_session_snapshot,
    default_cutoff_for_session,
)


def daily(db, day):
    """Close is explicitly a verified minute proxy. Never substitute the last earlier rolling slot."""
    end = et_minute(day, 960).timestamp()
    versions = load_versions(db, day, end + 5)
    ticks, bars = series(db, day, end + 5)
    close = next((b[4] for b in bars if b[1] == end - 60), None)
    rows = []
    for mode, slots in (("fixed", FIXED), ("rolling", ROLLING)):
        for i, minute in enumerate(slots):
            t = et_minute(day, minute)
            v = next((r for r in versions if r["mode"] == mode and r["scheduled_at"] == t.isoformat()), None)
            row = {
                "day": day,
                "mode": mode,
                "slot": t.astimezone(ET).strftime("%H:%M"),
                "target": "15:59_verified_proxy",
                "close": close,
                "status": "MISSING",
                "reason": v["reason"] if v else "NO_VERSION",
            }
            rows.append(row)
            if not v or v["quality"] != "OK":
                continue
            start = utc(v["available_at"]).timestamp()
            stop = et_minute(day, slots[i + 1]).timestamp() if i + 1 < len(slots) else end
            # A missing midday anchor keeps the opening label active.
            if mode == "fixed" and i == 0:
                noon = next(
                    (
                        x
                        for x in versions
                        if x["mode"] == "fixed"
                        and x["quality"] == "OK"
                        and x["scheduled_at"] == et_minute(day, 720).isoformat()
                    ),
                    None,
                )
                stop = utc(noon["available_at"]).timestamp() if noon else end
            through = end + 5 if stop == end else stop
            segment = [b for b in bars if start <= b[1] and b[1] + 60 <= stop and b[0] < through]
            evs = events(v, [x for x in ticks if x[0] < through and x[1] < stop], segment)
            # A bar is released no earlier than minute-end + 2 seconds.
            expected = max(0, math.floor(min(stop, through - 2) / 60) - math.ceil(start / 60))
            complete = expected > 0 and len(segment) == expected
            row.update(
                status="EVENTS_ONLY",
                reason=None,
                version_id=v["version_id"],
                available_at=v["available_at"],
                anchor=v["anchor_spot"],
                upper=v["upper"],
                lower=v["lower"],
                iv=v["iv_clock"],
                halfwidth=v["halfwidth"],
                valid_minutes=len(segment),
                expected_minutes=expected,
                touch=True if any(e["kind"] == "TOUCH" for e in evs) else (False if complete else None),
                breakout=True if any(e["kind"] == "BREAK" for e in evs) else (False if complete else None),
            )
            if mode == "rolling" and minute != 930:
                continue
            if close is None:
                row.update(reason="NO_VERIFIED_CLOSE", status="MISSING")
                continue
            dist = abs(close - v["anchor_spot"])
            row.update(
                status="OK",
                anchor_error=dist,
                boundary_error=abs(dist - v["halfwidth"]),
                fixed_pct_error=abs(dist - 0.005 * v["anchor_spot"]),
                inside=dist <= v["halfwidth"],
            )
    return rows


def summarize(rows):
    keys = ("fixed09:35", "fixed12:00", "rolling15:30")
    ready = {
        k: {r["day"]: r for r in rows if r["mode"] + r["slot"] == k and r["status"] == "OK"} for k in keys
    }
    days = sorted(set.intersection(*(set(v) for v in ready.values())))
    report = {"status": "DESCRIPTIVE" if days else "NO_COMMON_SAMPLE", "common_days": days, "bands": {}}
    for k in keys:
        group = [ready[k][d] for d in days]
        if not group:
            continue
        errors = [r["boundary_error"] for r in group]
        report["bands"][k] = dict(
            n=len(group),
            mean=mean(errors),
            median=median(errors),
            within_1=mean(e <= 1 for e in errors),
            within_5=mean(e <= 5 for e in errors),
            **{
                f"mean_{field}": mean(r[field] for r in group)
                for field in ("inside", "halfwidth", "anchor_error", "fixed_pct_error")
            },
        )
    report["events"] = {}
    for mode in ("fixed", "rolling"):
        group = [r for r in rows if r["mode"] == mode and r["day"] in days]
        for name in ("touch", "breakout"):
            sample = [r[name] for r in group if r.get(name) is not None]
            report["events"][mode + "_" + name] = {
                "n": len(sample),
                "unknown": len(group) - len(sample),
                "rate": mean(sample) if sample else None,
            }
    report["milestones"] = {str(k): len(days) >= k for k in (5, 20, 60)}
    report["eligible_for_trading"] = False
    return report


def quote_exit(reader, day, trade, trigger, closed):
    """First post-trigger observation only. Never choose the highest bid retrospectively."""
    sym = trade["legs"][0]["symbol"]
    end = min(trigger + timedelta(seconds=2), closed)
    if (
        not sym
        or end <= trigger
        or reader.conn is None
        or not trade["quantity"]
        or trade["quantity"] <= 0
        or trade["entry"]["option_or_spread_price"] <= 0
        or trade["costs"]["fees_usd"] <= 0
    ):
        return None
    if reader.query_stream_anomalies_window(
        session_date_et=day, start_utc=trigger, end_utc=end, cutoff_utc=end
    ):
        return None
    try:
        gap = reader.has_archive_gap_in_window(
            dataset="ws_option_quote",
            datasets=("ws_option_quote", "pulse_option_quote", "*"),
            session_date_et=day,
            ticker=sym,
            start_utc=trigger,
            end_utc=end,
            cutoff_utc=end,
            include_post_cutoff_audit=True,
        )
    except TypeError:
        gap = reader.has_archive_gap_in_window(
            dataset="ws_option_quote",
            datasets=("ws_option_quote", "pulse_option_quote", "*"),
            session_date_et=day,
            start_utc=trigger,
            end_utc=end,
            cutoff_utc=end,
        )
    if gap is None or gap:
        return None
    if hasattr(reader, "has_sampling_interval_in_window"):
        sampled = reader.has_sampling_interval_in_window(
            dataset="ws_option_quote",
            session_date_et=day,
            ticker=sym,
            start_utc=trigger,
            end_utc=end,
            cutoff_utc=end,
        )
        if sampled is None or sampled is True:
            return None
    records = reader.query_records(
        dataset="ws_option_quote",
        session_date_et=day,
        ticker=sym,
        start_utc=trigger,
        end_utc=end,
        cutoff_utc=end,
        latest_only=False,
        include_withdrawn=True,
    )
    if reader.shard_errors:
        return None
    from trade_review_data import envelope_coalescing_overlaps_window
    if any(envelope_coalescing_overlaps_window(r, trigger, end) for r in records):
        return None
    candidates = [
        r for r in records if utc(r["event_at_utc"]) > trigger and utc(r["received_at_utc"]) < closed
    ]
    if not candidates:
        return None
    first = min(candidates, key=lambda r: utc(r["received_at_utc"]))
    p = first["payload"]
    if p.get("is_busted") or str(p.get("revision_status") or "").upper() == "WITHDRAWN":
        return None
    if first.get("version", 1) != 1 or any(
        utc(p[k]) > utc(first["received_at_utc"])
        for k in ("revision_at", "revised_at", "available_at")
        if p.get(k)
    ):
        return None
    eligible, q, _ = _valid_pulse_quote(first, end, max_quote_age_sec=2)
    if (
        not eligible
        or p.get("quote_mode") != "live"
        or p.get("confirmed") is not True
        or p.get("contract_symbol") != sym
        or utc(q["quoted_at_utc"]) <= trigger
        or (p.get("bid_size") or 0) < trade["quantity"]
        or q["bid"] <= 0.05
    ):
        return None
    fill = q["bid"] - 0.05
    net = (fill - trade["entry"]["option_or_spread_price"]) * 100 * trade["quantity"] - trade["costs"][
        "fees_usd"
    ]
    return {"bid": q["bid"], "ask": q["ask"], "received": q["received_at_utc"], "net": round(net, 2)}


def observe_trade(db, reader, day, trade):
    engine = trade["engine"]
    row = {"trade_key": trade["trade_key"], "engine": engine, "day": day, "status": "CONTEXT_ONLY"}
    meta = trade["raw_meta"]
    opened = utc(meta["opened_at_utc"])
    closed = utc(meta["closed_at_utc"]) if meta.get("closed_at_utc") else None
    for label, at in (("entry", opened), ("exit", closed)):
        if not at or at.astimezone(ET).date().isoformat() != day:
            continue
        report = snapshot(db, day, at, detail=False)
        row[label] = report.get("fixed") if report["status"] == "OK" else None
    v = row.get("entry")
    if not v or engine not in ("spx_vertical", "pulse_t3"):
        return row
    if engine == "spx_vertical":
        short = trade["legs"][0]["strike"]
        if trade["direction"] not in ("PUT_CREDIT", "CALL_CREDIT"):
            return row
        put = trade["direction"] == "PUT_CREDIT"
        row["short_outside_pts"] = v["lower"] - short if put else short - v["upper"]
        skip = row["short_outside_pts"] < 0
        side = "LOWER" if put else "UPPER"
    else:
        side = {"C": "UPPER", "P": "LOWER"}[trade["legs"][0]["right"]]
        skip = v["position"]["side"] == side
    row.update(skip=skip, side=side)
    if (
        not closed
        or closed <= opened
        or closed.astimezone(ET).date().isoformat() != day
        or trade["status_as_of"] != "CLOSED"
        or trade["reconciliation"]["status"] != "RECONCILED"
        or trade["net_usd"] is None
    ):
        return row
    base = trade["net_usd"]
    row.update(
        status="PAIRED_ENTRY",
        baseline_net=base,
        filtered_net=0 if skip else base,
        closed_at=closed.isoformat(),
    )
    # Keep the original entry-band version until replacement, with no future re-labelling.
    ticks, bars = series(db, day, closed.timestamp())
    replaced = next(
        (
            utc(x["available_at"])
            for x in load_versions(db, day, closed.timestamp())
            if x["mode"] == "fixed" and x["quality"] == "OK" and utc(x["available_at"]) > opened
        ),
        None,
    )
    until = replaced or closed
    if replaced:
        row["path_cutoff"] = "BAND_CHANGED"
    ts = opened.timestamp()
    path = events(
        v,
        [x for x in ticks if x[1] >= ts and x[0] < until.timestamp()],
        [x for x in bars if x[1] >= ts and x[0] < until.timestamp()],
    )
    row["path"] = path
    if engine == "spx_vertical":
        row["adverse_breaks"] = [x for x in path if x["side"] == side and x["kind"] == "BREAK"]
    if engine == "pulse_t3":
        signal = next((e for e in path if e["side"] == side and e["kind"] == "RETURN"), None)
        if signal:
            trigger = utc(signal["available_at"])
            # A gap must not move the first exit signal to a more favourable later quote.
            elapsed = [b for b in bars if b[1] >= ts and b[0] <= trigger.timestamp()]
            if (
                not elapsed
                or len(elapsed) != int(elapsed[-1][1] / 60) - math.ceil(ts / 60) + 1
                or len({b[-1] for b in elapsed}) != 1
                or db.execute(
                    "SELECT 1 FROM gaps WHERE day=? AND av BETWEEN ? AND ?", (day, ts, trigger.timestamp())
                ).fetchone()
            ):
                row["path_reason"] = "INCOMPLETE_MINUTES"
                return row
            row["early_exit"] = quote_exit(reader, day, trade, trigger, until)
            if not row["early_exit"]:
                row["path_reason"] = "UNVERIFIED_EXIT_QUOTE"
    return row


def pairs(rows):
    report = {}
    for engine, label in (("pulse_t3", "filter"), ("spx_vertical", "filter"), ("pulse_t3", "early_exit")):
        eligible = sorted(
            [r for r in rows if r["engine"] == engine and "baseline_net" in r], key=lambda r: r["closed_at"]
        )
        data = [
            (r["baseline_net"], r["filtered_net"] if label == "filter" else r["early_exit"]["net"])
            for r in eligible
            if label == "filter" or r.get("early_exit")
        ]
        result = {"n": len(data), "eligible": len(eligible), "status": "CONDITIONAL" if data else "NO_SAMPLE"}
        for i, key in enumerate(("original", "alternative")):
            equity = peak = dd = 0
            for pair in data:
                equity += pair[i]
                peak = max(peak, equity)
                dd = max(dd, peak - equity)
            result[key] = {"expectancy": mean(p[i] for p in data), "realized_dd": dd} if data else None
        result["avoided_loss_usd"] = sum(min(-a, b - a) for a, b in data if a < 0 and b > a)
        result["missed_profit_usd"] = sum(min(a, a - b) for a, b in data if a > 0 and b < a)
        report[engine + "_" + label] = result
    return report


def shadows(db, root, day):
    cutoff = default_cutoff_for_session(day)
    source = collect_session_snapshot(state_dir=root, session_date_et=day, cutoff_utc=cutoff)
    trades, forecasts = [], []
    with closing(ResearchIndexReader(root / "research")) as reader:
        for t in source["trades"]:
            try:
                trades.append(observe_trade(db, reader, day, t))
            except (ValueError, KeyError, TypeError, IndexError, sqlite3.Error):
                trades.append(
                    {"day": day, "engine": t["engine"], "trade_key": t["trade_key"], "status": "UNVERIFIABLE"}
                )
        for env in reader.query_records(
            dataset="spx_forecast_v2", ticker="SPX", session_date_et=day, cutoff_utc=cutoff, latest_only=False
        ):
            frame = env.get("payload") or {}
            if env.get("version") != 1 or frame.get("status") != "OK":
                continue
            try:
                issued = utc(frame.get("issued"))
                received = utc(env.get("received_at_utc"))
            except ValueError:
                continue
            if (
                issued > cutoff
                or issued.astimezone(ET).date().isoformat() != day
                or frame.get("ticker") != "SPX"
                or frame.get("date") != day
                or received > issued
            ):
                continue
            view = snapshot(db, day, issued, detail=False)
            forecasts.append(
                {"issued": frame["issued"], "dominant": frame.get("dominant_id"), "radar": view.get("fixed")}
            )
    return {
        "trades": trades,
        "forecasts": forecasts,
        "coverage": source["engine_coverage"],
        "warnings": source["warnings"],
    }


def review(path, start, stop, state=None):
    if stop < start or datetime.now(UTC) < et_minute(stop.isoformat(), 980):
        raise ValueError("use completed sessions after 16:20 ET")
    rows, sessions = [], {}
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        for i in range((stop - start).days + 1):
            d = start + timedelta(days=i)
            day = d.isoformat()
            if not is_nyse_trading_day(d):
                continue
            if not normal(day):
                rows.append(
                    {"day": day, "mode": "none", "slot": "", "status": "MISSING", "reason": "EARLY_CLOSE"}
                )
                continue
            rows.extend(daily(db, day))
            if state:
                sessions[day] = shadows(db, state, day)
    aggregate = summarize(rows)
    groups = {}
    for day in aggregate["common_days"]:
        noon = next(r for r in rows if r["day"] == day and r["mode"] == "fixed" and r["slot"] == "12:00")
        for group in (day[:7], "iv_lt_20pct" if noon["iv"] < 0.20 else "iv_ge_20pct"):
            groups.setdefault(group, set()).add(day)
    return {
        "summary": aggregate,
        "by_group": {k: summarize([r for r in rows if r["day"] in v]) for k, v in groups.items()},
        "daily": rows,
        "sessions": sessions,
        "paired": pairs([r for s in sessions.values() for r in s["trades"]]),
    }


def demo():
    """Disposable synthetic wire-to-store exercise. Never mix with live anchors."""
    day = "2026-12-15"
    now = et_minute(day, 575) - timedelta(seconds=1)
    with TemporaryDirectory() as temp:
        path = Path(temp) / DB_NAME
        with closing(RadarWorker(path, day, start=False, clock=lambda: now)) as w:
            for minute, price in (
                (575, 6940),
                (600, 6950),
                (630, 6945),
                (660, 6955),
                (690, 6950),
                (720, 6940),
            ):
                now = et_minute(day, minute) - timedelta(seconds=1)
                raw = {
                    "active_ticker": "SPX",
                    "session_date_et": day,
                    "epoch": 1,
                    "raw_ts": now.isoformat(),
                    "received_at": now,
                    "outer_mode": "live",
                }
                w.ingest(dict(raw, domain="index", ticker="SPX", channel="index-price", raw_price=price))
                for side in "CP":
                    w.ingest(
                        dict(
                            raw,
                            domain="option_quote",
                            symbol=f"SPXW261215{side}{price * 1000:08d}",
                            confirmed=True,
                            bid=12.95,
                            ask=13.05,
                        )
                    )
                now += timedelta(seconds=1)
                w.step()
            # Two full minutes outside the upper edge, then a close back inside.
            anchor = w.latest["fixed"]
            for sec in range(1, 243):
                now = et_minute(day, 720) + timedelta(seconds=sec)
                price = anchor["upper"] + (1 if sec < 180 else -3)
                w.ingest(
                    dict(
                        raw,
                        domain="index",
                        ticker="SPX",
                        channel="index-price",
                        raw_price=price,
                        raw_ts=now.isoformat(),
                        received_at=now,
                    )
                )
                w.step()
            result = read(path, day, now)
            result["source"] = "SYNTHETIC_DEMO"
            result["disclaimer"] = "合成行情，只用于联调，不代表历史表现"
            for row in [*result["versions"], result["fixed"], result["rolling"]]:
                row["iv_source"] = "SYNTHETIC_DEMO"
            return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state-dir", type=Path, default=Path("state"))
    p.add_argument("--db", type=Path)
    action = p.add_mutually_exclusive_group(required=True)
    action.add_argument("--demo", action="store_true")
    action.add_argument("--manual", action="store_true")
    action.add_argument("--as-of")
    action.add_argument("--from-date", type=date.fromisoformat)
    p.add_argument("--to-date", type=date.fromisoformat)
    p.add_argument("--shadows", action="store_true")
    p.add_argument("--csv", type=Path)
    args = p.parse_args()
    db = args.db or args.state_dir / "research" / DB_NAME
    now = datetime.now(UTC)
    if not args.from_date and (args.csv or args.shadows or args.to_date):
        p.error("--csv, --shadows and --to-date require --from-date")
    if args.demo:
        result = demo()
    elif args.manual:
        result = manual(db, now)
    elif args.as_of:
        at = utc(args.as_of)
        if at > now:
            p.error("future as-of")
        result = read(db, at.astimezone(ET).date().isoformat(), at)
    else:
        result = review(
            db, args.from_date, args.to_date or args.from_date, args.state_dir if args.shadows else None
        )
        if args.csv:
            with args.csv.open("x", newline="", encoding="utf-8-sig") as f:
                columns = list(dict.fromkeys(k for row in result["daily"] for k in row))
                w = csv.DictWriter(f, fieldnames=columns)
                w.writeheader()
                w.writerows(result["daily"])
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, default=str))


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error, ValueError) as exc:
        raise SystemExit(f"Radar unavailable: {exc}") from exc
