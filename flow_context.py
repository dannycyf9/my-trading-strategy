"""Read-only as-of labels for observed Flow samples. Never authorizes an entry."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import timedelta
import json
import math
from pathlib import Path

from flow_strategy import ASK_SIDES, ET, parse_occ_symbol, parse_ts_tz
from flow_revisions import aggregate_key, revision_rank
from research_archive import ResearchArchive

UNKNOWN = "UNKNOWN"
SECTORS = {
    "semis": ("SMH SOXX", "NVDA AVGO AMD MU TSM"),
    "megatech": ("QQQ XLK", "AAPL MSFT META AMZN GOOGL"),
    "high_beta_crypto": ("IBIT ARKK", "TSLA MSTR COIN PLTR"),
    "financials": ("XLF", "JPM GS"),
    "energy_macro": ("XLE GLD TLT URA", "XOM CVX SLV GDX"),
}


def number(x):
    if isinstance(x, bool) or not isinstance(x, (float, int)) or not math.isfinite(x):
        raise ValueError("missing numeric input")
    return x


def sector_label(ticker, stocks):
    for name, (etfs, leaders) in SECTORS.items():
        names = etfs.split() + leaders.split()
        if ticker not in names:
            continue
        weights, signals = [], []
        for symbol in names:
            s = stocks[symbol]
            vol = number(s["dollar_vol"])
            if vol < 0:
                raise ValueError("negative dollar volume")
            weight = 1.4 if symbol in etfs.split() + leaders.split()[:3] else 1
            weights.append(weight * (1 + min(.5, math.log10(max(1, vol)) / 20)))
            signals.append(.5 * number(s["chg_pct"]) + .8 * number(s["vwap_dev_pct"])
                           + 3 * number(s["money_flow_ratio"]))
        avg = sum(w * s for w, s in zip(weights, signals)) / sum(weights)
        bull = 100 * sum(s > 0 for s in signals) / len(names)
        bear = 100 * sum(s < 0 for s in signals) / len(names)
        bias = "NEUTRAL"
        if (avg >= .25 and bull >= 50) or (avg > 0 and bull >= 65):
            bias = "BULL"
        elif (avg <= -.25 and bear >= 50) or (avg < 0 and bear >= 65):
            bias = "BEAR"
        return {"sector": name, "bias": bias, "score": round(max(-100, min(100, 28*avg + .45*(bull-bear))), 2)}
    return UNKNOWN


def visible_rows(events, cutoff):
    day = cutoff.astimezone(ET).date()
    ordered = []
    invalid = 0
    for env in events:
        row = env["payload"]
        received = parse_ts_tz(env.get("received_at_utc"))
        if not received:
            invalid += 1
            continue
        if received > cutoff or received.astimezone(ET).date() != day:
            continue
        key = aggregate_key(row)
        occurred = parse_ts_tz(row.get("occurred_at") or row.get("occurredAt") or row.get("executed_at"))
        available = parse_ts_tz(row["available_at"]) if "available_at" in row else received
        rank = revision_rank(row)
        if not key or not available or (not occurred and not rank[2]):
            invalid += 1
            continue
        if occurred and occurred.astimezone(ET).date() != day:
            continue
        visible = max(received, available, occurred or received)
        if visible <= cutoff:
            ordered.append((visible, env.get("version", 0), key, rank, row, occurred))
    return sorted(ordered, key=lambda r: r[:3]), invalid


def flow_labels(events, ticker, cutoff, *, certified=False):
    """Correct before aggregating. Day-to-date Ask counts and 15m NADP have separate windows."""
    rows, invalid = visible_rows(events, cutoff)
    heads, active, pending = {}, {}, {}
    totals = defaultdict(lambda: [0, 0])
    for visible, _, key, rank, row, occurred in rows:
        prior = heads.get(key)
        if prior and (rank < prior or (rank == prior and rank[1] >= 0)):
            continue
        heads[key] = rank
        changed = set()
        old = active.pop(key, None)
        if old and old[1]:
            changed.add(old[0])
            totals[old[0]][0] -= 1
            totals[old[0]][1] -= old[1]
        if not rank[2]:
            try:
                sym = str(row["contract_symbol"]).upper().split(":")[-1]
                tk, _, right, _ = parse_occ_symbol(sym)
                side = str(row.get("side_nbbo70") or row.get("side") or "").upper()
                sign = 1 if side in ASK_SIDES else -1 if side in {"B", "BB", "BID", "AT_BID", "BELOW_BID"} else 0
                if tk == ticker and not (row.get("is_multileg") or row.get("is_package") or row.get("contains_stock_leg")):
                    if not sign and side != "MID":
                        raise ValueError("unknown side")
                    prem = number(row["premium_usd"])
                    if prem <= 0:
                        raise ValueError("nonpositive premium")
                    qty = 0
                    if sign == 1 and not row.get("is_closing"):
                        qty = number(row.get("contracts", row.get("size")))
                        if qty <= 0 or int(qty) != qty:
                            raise ValueError("invalid size")
                        totals[sym][0] += 1
                        totals[sym][1] += int(qty)
                        changed.add(sym)
                    active[key] = sym, qty, occurred, prem, sign if right == "C" else -sign
            except (KeyError, TypeError, ValueError, OverflowError):
                invalid += 1
        for sym in changed:
            count, size = totals[sym]
            if count >= 3 and size >= 350:
                pending.setdefault(sym, visible)
            else:
                pending.pop(sym, None)
    clusters = []
    for sym, (count, size) in sorted(totals.items()):
        if not count:
            continue
        start = pending.get(sym)
        state = "BELOW_THRESHOLD"
        if start:
            state = "OBSERVED_5S" if (cutoff-start).total_seconds() >= 5 else "PENDING"
        clusters.append(dict(symbol=sym, ask_events=count, contracts=size, state=state))
    label = UNKNOWN
    if certified and not invalid:
        recent = [(p, sign) for _, _, at, p, sign in active.values() if cutoff-timedelta(minutes=15) < at <= cutoff]
        total = sum(p for p, _ in recent)
        if total:
            nadp = sum(p * sign for p, sign in recent)
            bias = "NEUTRAL"
            if abs(nadp) >= 75000 and abs(nadp) / total >= .08:
                bias = "BULL" if nadp > 0 else "BEAR"
            label = dict(nadp_usd=round(nadp, 2), bias=bias)
    return dict(option_flow=label, observed_clusters=clusters, invalid=invalid,
                visible_versions=len(rows), advisory_only=True)


def context_report(events, ticker, cutoff, snapshot=None):
    if cutoff.tzinfo is None:
        raise ValueError("as-of requires an explicit UTC offset")
    labels = dict(sector=UNKNOWN, macro=UNKNOWN, ict=UNKNOWN, option_flow=UNKNOWN)
    result = dict(ticker=ticker, as_of=cutoff.isoformat(), labels=labels,
                  observed_subset=flow_labels(events, ticker, cutoff))
    if not snapshot or snapshot.get("ticker") != ticker:
        return result
    event, recv = (parse_ts_tz(snapshot.get(k)) for k in ("as_of", "received_at"))
    if not (event and recv and event <= recv <= cutoff and cutoff-event <= timedelta(minutes=5)
            and event.astimezone(ET).date() == cutoff.astimezone(ET).date()):
        return result
    result["snapshot_at"] = event.isoformat()
    try:
        labels["sector"] = sector_label(ticker, snapshot["stocks"])
    except (KeyError, TypeError, ValueError):
        pass
    # Only accept independently supplied classifications. Missing rules are not estimated.
    if snapshot.get("macro") in ("RISK_ON_TREND", "RISK_OFF_SELL", "MACRO_DIVERGENCE_CAUTION",
                                  "INDEX_PIN_STOCK_ROTATION"):
        labels["macro"] = snapshot["macro"]
    if snapshot.get("ict") in ("BULL", "BEAR", "NEUTRAL"):
        labels["ict"] = snapshot["ict"]
    if snapshot.get("two_sided_complete_15m") is True and isinstance(snapshot.get("flow"), list):
        labels["option_flow"] = flow_labels(snapshot["flow"], ticker, event, certified=True)["option_flow"]
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--ticker", required=True)
    ap.add_argument("--as-of", required=True, type=parse_ts_tz)
    ap.add_argument("--root-dir", type=Path, default=Path("state/research"))
    ap.add_argument("--snapshot", type=Path)
    args = ap.parse_args()
    if not args.as_of:
        ap.error("as-of requires an explicit UTC offset")
    day = args.as_of.astimezone(ET).date().isoformat()
    events = []
    with closing(ResearchArchive(args.root_dir, read_only=True)) as archive:
        for dataset in ("flow_trades_poll", "flow_ws_revision"):
            events.extend(archive.read_latest_records(dataset=dataset, session_date_et=day, latest_only=False))
    snapshot = json.loads(args.snapshot.read_text()) if args.snapshot else None
    print(json.dumps(context_report(events, args.ticker.upper(), args.as_of, snapshot), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
