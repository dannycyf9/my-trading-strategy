"""TD-004: historical GEX loss attribution only. No orders or replacement trades."""
import argparse
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
import sqlite3

from bar_history import ET
from flow_entry_review import compare_entries
from gex_buyer_strategy import format_occ_symbol
from lab_signals import direction
from optimization_eval import matched_control
from strategy_lab import trade_event
from trade_review_data import parse_ts_strict


def gex_features(row):
    score, zero = row["score"], row["is_0dte"]
    expiry = datetime.strptime(row["expiration"], "%Y-%m-%d").date().isoformat()
    if (type(score) not in (float, int) or not 0 <= score <= 100 or expiry < row["session_date_et"]
            or direction(row["direction"]) != direction(row["right"])
            or type(zero) is not int or zero != int(expiry == row["session_date_et"])
            or format_occ_symbol(row["ticker"], expiry, row["right"], row["strike_usd"])
            != row["contract_symbol"]):
        raise ValueError("entry_features")
    return dict(score=score, is_0dte=zero)


def classify(positions, cutoff):
    """Order by actual entry, before partitioning by version or filtering any trade."""
    records = []
    for raw in positions:
        opened = parse_ts_strict(raw["opened_at"])
        if not opened:
            raise ValueError("missing entry timestamp")
        if opened >= cutoff:
            continue
        if raw["status"] != "CLOSED" or raw["partial_harvested"] != 0:
            raise ValueError("incomplete path")
        e = trade_event("gex_buyer", raw, cutoff - timedelta(microseconds=1))
        if not e or e["closed_day"] != e["day"]:
            raise ValueError("unsupported path")
        score = gex_features(raw)["score"]
        fees = round(raw["fees_usd"] + e["costs"]["original"] - e["costs"]["standard"], 2)
        records.append((opened, e, score, fees))
    seen = {}
    ids = set()
    trades = []
    for opened, e, score, fees in sorted(records, key=lambda item: item[0]):
        if e["key"] in ids:
            raise ValueError("duplicate position")
        ids.add(e["key"])
        key = (e["day"], e["ticker"], e["sign"])
        if seen.get(key) == opened:
            raise ValueError("ambiguous entry order")
        repeat = key in seen
        seen[key] = opened
        early = opened.astimezone(ET).time() < time(10, 30)
        small = e["qty"] <= 3
        high = score >= 80
        cell = "/".join(("early" if early else "late", "repeat" if repeat else "first",
                         "1-3" if small else "4+", "80+" if high else "<80"))
        trades.append(dict(id=e["key"], session_date_et=e["day"], close_day=e["closed_day"],
                           closed=datetime.fromisoformat(e["exit"]), quantity=e["qty"], risk=e["risk"],
                           version=e["version"], cell=cell, original=e["costs"]["original"],
                           pnl_usd=e["costs"]["standard"], fees_usd=fees,
                           keep=dict(A=True, skip_repeat=not repeat, before_1030=early,
                                     qty_le_3=small, score_ge_80=high)))
    return sorted(trades, key=lambda r: (r["closed"], r["id"]))


def summarize(rows):
    arms = tuple(rows[0]["keep"])
    comparison = compare_entries(rows, arms)
    days = sorted({r["close_day"] for r in rows})
    cells = defaultdict(list)
    for r in rows:
        cells[r["cell"]].append(r)
    for arm, metrics in comparison["groups"].items():
        kept = [r for r in rows if r["keep"][arm]]
        metrics["original"] = round(sum(r["original"] for r in kept), 2)
        metrics["daily_delta"] = round(metrics["delta_vs_a_usd"] / len(days), 2)
        if arm != "A":
            metrics["matched"] = matched_control(rows, {r["id"] for r in kept}, days)
    return dict(days=len(days), groups=comparison["groups"],
                cells={k:dict(n=len(v), standard=round(sum(r["pnl_usd"] for r in v), 2),
                              stress=round(sum(r["pnl_usd"]-10*r["quantity"] for r in v), 2))
                       for k, v in sorted(cells.items())})


def report(state, day):
    cutoff = datetime.combine(date.fromisoformat(day) + timedelta(days=1), time.min, ET)
    if cutoff > datetime.now(ET):
        raise ValueError("use a completed ET date")
    path = Path(state) / "gex_buyer_book.sqlite3"
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = classify((dict(r) for r in db.execute("SELECT * FROM positions WHERE session_date_et<=?", (day,))), cutoff)
    versions = defaultdict(list)
    for row in rows:
        versions[row["version"]].append(row)
    return dict(through_et=day, promotion_ready=False, capital_replayed=False,
                reconciliation=summarize(rows) if rows else None,
                by_version={v:summarize(group) for v, group in versions.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--state-dir", type=Path, default=Path(__file__).resolve().parent/"state")
    args = parser.parse_args()
    print(json.dumps(report(args.state_dir, args.date), ensure_ascii=False, indent=2, allow_nan=False))
