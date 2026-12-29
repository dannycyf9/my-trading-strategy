"""Frozen ADR-028 event study. All bars here are retrospective labels, never signal inputs."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import random
import sqlite3
from statistics import fmean

from bar_history import ET, clean_minutes, history_path, session_bounds
from trade_review_data import ResearchIndexReader, parse_ts_strict
from trade_investigation import _valid_pulse_quote

FORWARD = "2026-12-21"
WINDOWS = (5, 15, 30, 60)
N = 500


def rng(key):
    return random.Random(hashlib.sha256(("lab-v1:" + key).encode()).digest())


def minute_grid(root, ticker, day, cutoff):
    """Use native bars only. Exclude timestamps where the two archived views disagree."""
    rows, conflicts = [], set()
    desk = root / "spx_pulse_desk.sqlite3"
    if desk.exists():
        with closing(sqlite3.connect(desk.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name='bars_1m_v2'").fetchone():
                rows = [dict(zip(("time", "open", "high", "low", "close"), r)) for r in conn.execute(
                    "SELECT time_sec,open,high,low,close FROM bars_1m_v2 WHERE ticker=? AND session_date_et=?",
                    (ticker, day))]
    file = history_path(root, ticker, day)
    if file.exists():
        doc = json.loads(file.read_text())
        if (doc.get("ticker"), doc.get("day")) != (ticker, day):
            raise ValueError("wrong_symbol_or_session")
        conflicts.update(doc.get("conflicts", []))
        for b in doc["bars"]:
            if b.get("source") in ("desk_cache", "spx_archive" if ticker == "SPX" else "alpaca_sip"):
                rows.append({k: b[k] for k in ("time", "open", "high", "low", "close")})
    return {b["time"]: b for b in clean_minutes(rows, day, cutoff) if b["time"] not in conflicts}


def path(grid, start, minutes, sign):
    bars = [grid.get(start + 60*i) for i in range(minutes)]
    if not all(bars):
        return None
    price = bars[0]["open"]
    fav, adv = ("high", "low") if sign == 1 else ("low", "high")
    def bp(x):
        return round(sign * (x / price - 1) * 10000, 4)
    gains = [sign * (b[fav] - price) for b in bars]
    peak = gains.index(max(gains))
    return dict(bp=bp(bars[-1]["close"]), points=round(sign*(bars[-1]["close"]-price), 4),
                mfe_bp=bp(bars[peak][fav]), mae_bp=min(bp(b[adv]) for b in bars), peak_min=peak+1)


def measure(event, grid, cutoff):
    stamp = datetime.fromisoformat(event["decision"])
    start = int(stamp.timestamp()) // 60 * 60 + 60
    opening, close = session_bounds(event["day"])
    bucket = start // 1800 * 1800
    windows = {}
    for h in WINDOWS:
        end = start + 60*h
        if start < opening.timestamp() or end > close.timestamp():
            windows[str(h)] = {"missing": "outside_session"}
            continue
        if end > cutoff.timestamp():
            windows[str(h)] = {"missing": "not_mature"}
            continue
        result = path(grid, start, h, event["sign"])
        if not result:
            windows[str(h)] = {"missing": "bar_gap"}
            continue
        candidates = []
        for t in range(bucket, bucket+1800, 60):
            if abs(t-start) < h*60 or t+h*60 > min(close.timestamp(), cutoff.timestamp()):
                continue
            if t in grid and all(t+i*60 in grid for i in range(h)):
                candidates.append(t)
        result["eligible_starts"] = len(candidates)
        if candidates:
            vals = [event["sign"] * (grid[t+(h-1)*60]["close"]/grid[t]["open"]-1)*10000 for t in candidates]
            sample = rng(event["key"]+":"+str(h)).choices(vals, k=N)
            result.update(control_bp=round(fmean(sample), 4), excess_bp=round(result["bp"]-fmean(sample), 4),
                          percentile=round(100*fmean((round(v, 4) < result["bp"]) + .5*(round(v, 4) == result["bp"]) for v in sample), 2))
        windows[str(h)] = result
    event["windows"] = windows


def stats(events, width):
    rows = [e["windows"][str(width)] for e in events]
    days, paired = defaultdict(list), defaultdict(list)
    for e, row in zip(events, rows):
        if "bp" in row:
            days[e["day"]].append(row["bp"])
        if "excess_bp" in row:
            paired[e["day"]].append(row)
    out = dict(total=len(rows), valid=sum(map(len, days.values())), days=len(days),
               mean_bp=round(fmean(map(fmean, days.values())), 3) if days else None,
               correct=sum(r.get("bp", 0)>0 for r in rows), missing=dict(Counter(
                   r["missing"] for r in rows if "missing" in r)), matched=sum(map(len, paired.values())),
               paired_days=len(paired), ci95=None, excess_bp=None, percentile=None)
    if paired:
        def means(key):
            return [fmean(x[key] for x in paired[d]) for d in sorted(paired)]
        delta = means("excess_bp")
        for k in ("excess_bp", "control_bp", "percentile", "bp"):
            out["matched_bp" if k == "bp" else k] = round(fmean(means(k)), 3)
        if len(delta) >= 5:
            gen = rng("bootstrap:"+str(width))
            dist = sorted(fmean(gen.choices(delta, k=len(delta))) for _ in range(2000))
            out["ci95"] = [round(dist[i], 3) for i in (49, 1949)]
    return out


def post_bid(reader, row, closed, cutoff, *, minutes=5, ws=False):
    """First visible post-exit Bid. A mark, never a simulated fill."""
    if minutes not in (1, 5, 15, 30):
        raise ValueError("invalid horizon")
    target = closed + timedelta(minutes=minutes)
    if target > min(session_bounds(closed.astimezone(ET).date().isoformat())[1], cutoff):
        return {"status": "outside_window"}
    if reader is None or reader.conn is None or row.get("partial_harvested"):
        return {"status": "no_complete_source"}
    pulse = row["engine"] == "pulse_t3"
    dataset = "ws_option_quote" if ws else "pulse_option_quote" if pulse else "gex_option_quote"
    end = min(target + timedelta(seconds=15 if pulse or ws else 90), cutoff,
              session_bounds(closed.astimezone(ET).date().isoformat())[1])
    kw = dict(session_date_et=closed.astimezone(ET).date().isoformat(), start_utc=target.astimezone(timezone.utc),
              end_utc=end.astimezone(timezone.utc), cutoff_utc=end.astimezone(timezone.utc))
    if ws:
        try:
            heartbeat = reader.conn.execute("""SELECT 1 FROM stream_health
                WHERE session_date_et=? AND stream_kind='market_and_flow'
                AND recorded_at_utc BETWEEN ? AND ? LIMIT 1""", (kw["session_date_et"],
                (kw["start_utc"]-timedelta(seconds=90)).isoformat(), kw["start_utc"].isoformat())).fetchone()
        except sqlite3.Error:
            return {"status": "unknown_health"}
        if not heartbeat:
            return {"status": "unknown_health"}
    if (pulse or ws) and reader.query_stream_anomalies_window(**kw):
        return {"status": "stream_gap"}
    # Uncapped exact window overlap check across archive_gaps and compressed archive_gap_chunks.
    if hasattr(reader, "has_archive_gap_in_window"):
        try:
            gap = reader.has_archive_gap_in_window(
                dataset=dataset,
                session_date_et=kw["session_date_et"],
                ticker=row["contract_symbol"],
                start_utc=kw["start_utc"],
                end_utc=kw["end_utc"],
                cutoff_utc=kw["cutoff_utc"],
                include_post_cutoff_audit=True,
            )
        except TypeError:
            gap = reader.has_archive_gap_in_window(
                dataset=dataset,
                session_date_et=kw["session_date_et"],
                ticker=row["contract_symbol"],
                start_utc=kw["start_utc"],
                end_utc=kw["end_utc"],
                cutoff_utc=kw["cutoff_utc"],
            )
        if gap is None:
            return {"status": "gap_check_unavailable"}
    else:
        try:
            gcols = {str(r[1]) for r in reader.conn.execute("PRAGMA table_info(archive_gaps)").fetchall()}
            if {"window_start_utc", "window_end_utc"} <= gcols:
                gap = reader.conn.execute(
                    """SELECT 1 FROM archive_gaps
                       WHERE session_date_et=? AND dataset=? AND ticker IN ('', '*', ?)
                         AND created_at_utc<=?
                         AND window_start_utc<=? AND (window_end_utc IS NULL OR window_end_utc>=?)
                       LIMIT 1""",
                    (
                        kw["session_date_et"],
                        dataset,
                        row["contract_symbol"],
                        kw["cutoff_utc"].isoformat(),
                        kw["end_utc"].isoformat(),
                        kw["start_utc"].isoformat(),
                    ),
                ).fetchone()
            else:
                gap = reader.conn.execute(
                    """SELECT 1 FROM archive_gaps
                       WHERE session_date_et=? AND dataset=? AND ticker IN ('', '*', ?)
                         AND created_at_utc<=? LIMIT 1""",
                    (kw["session_date_et"], dataset, row["contract_symbol"], kw["cutoff_utc"].isoformat()),
                ).fetchone()
        except sqlite3.Error:
            return {"status": "gap_check_unavailable"}
    if gap:
        return {"status": "archive_gap"}
    if hasattr(reader, "has_sampling_interval_in_window"):
        sampled = reader.has_sampling_interval_in_window(
            dataset=dataset,
            session_date_et=kw["session_date_et"],
            ticker=row["contract_symbol"],
            start_utc=kw["start_utc"],
            end_utc=kw["end_utc"],
            cutoff_utc=kw["cutoff_utc"],
        )
        if sampled is None:
            return {"status": "sampling_check_unavailable"}
        if sampled is True:
            return {"status": "coalesced_stream"}
    if ws:
        kw["include_withdrawn"] = True
    records, meta = reader.query_records_sampled(dataset=dataset, ticker=row["contract_symbol"],
                                                 latest_only=False, **kw)
    reader._shard_cache.clear()
    if reader.shard_errors or len(records) != meta["total_indexed_rows"]:
        return {"status": "incomplete"}
    if not records:
        return {"status": "missing_bid"}
    from trade_review_data import envelope_coalescing_overlaps_window
    if any(envelope_coalescing_overlaps_window(e, kw["start_utc"], kw["end_utc"]) for e in records):
        return {"status": "coalesced_stream"}
    if any(e.get("version") != 1 for e in records):
        return {"status": "revision"}
    first = min(records, key=lambda e: e["received_at_utc"])
    if ws:
        data = first.get("payload") or {}
        if (data.get("confirmed") is not True or data.get("quote_mode") != "live"
                or data.get("contract_symbol") != row["contract_symbol"]):
            return {"status": "unconfirmed_or_delayed"}
        if any((r.get("payload") or {}).get(k) for r in records
               for k in ("revision_at","revised_at","is_busted","revision_status")):
            return {"status": "revision"}
        if data.get("available_at") is not None:
            available = parse_ts_strict(data["available_at"])
            received = parse_ts_strict(first["received_at_utc"])
            if not available or not received or available > received:
                return {"status": "invalid_visibility"}
    ok, q, reason = _valid_pulse_quote(first, end)
    if not ok:
        return {"status": reason}
    stamp = parse_ts_strict(q["quoted_at_utc"])
    if stamp < target or not target <= parse_ts_strict(q["received_at_utc"]) <= end:
        return {"status": "wrong_window"}
    if ws:
        return dict(status="observed", bid=q["bid"], at=q["received_at_utc"])
    return dict(status="observed", bid=q["bid"], at=q["received_at_utc"],
                change=round(q["bid"]-row["exit_option_price"], 4))


def daily_line(trades, state_dir, cutoff):
    from lab_signals import direction
    grids = {}
    valid = correct = losses = 0
    for trade in trades:
        opened = parse_ts_strict(trade["raw_meta"].get("opened_at_utc"))
        sign = direction(trade.get("direction"))
        if not sign or not opened or not trade.get("ticker"):
            continue
        key = trade["ticker"], opened.astimezone(ET).date().isoformat()
        if key not in grids:
            grids[key] = minute_grid(state_dir, *key, cutoff)
        result = path(grids[key], int(opened.timestamp())//60*60+60, 15, sign)
        if result:
            valid += 1
            if result["bp"] > 0:
                correct += 1
                losses += int(trade.get("net_usd") is not None and trade["net_usd"] < 0)
    return (f"今日平仓中，入场后 15 分钟标的走势可查 {valid}/{len(trades)} 笔，"
            f"方向有利 {correct} 笔，其中仍亏损 {losses} 笔。" if valid else
            f"今日平仓后复盘 · 入场后 15 分钟走势可查 0/{len(trades)} 笔，暂不判断。")
