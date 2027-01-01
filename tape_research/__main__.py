"""Replay a frozen input directory. Results and figures are independent of any live ledger."""
from __future__ import annotations

import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from strategy_eval_gate import evaluate_promotion_gate
from .engine import ARMS, Arm, select, simulate_symbol
from .inputs import WORK, digest
from .rules import ET, FEE, Quote, Signal, hours, iso, local


def save_csv(path, rows, fields=None):
    with path.open("x", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def quote_groups(folder, manifest):
    """Slice sorted Arrow columns by symbol. Only one contract is converted to Python at once."""
    groups = defaultdict(list)
    for day, info in manifest["days"].items():
        if info.get("missing") or not info["quotes"]:
            continue
        q = pq.read_table(folder / f"{day}.parquet")
        q = q.take(pc.sort_indices(q["symbol"]))
        at = 0
        for row in pc.value_counts(q["symbol"]).to_pylist():
            name, n = row["values"], row["counts"]
            if q["symbol"][at].as_py() != name or q["symbol"][at+n-1].as_py() != name:
                raise ValueError("non-contiguous quote partition")
            groups[name].append(q.slice(at, n))
            at += n
    return groups


def load_quotes(parts, strict):
    quotes = []
    for part in parts:
        for vals in zip(*(col.to_pylist() for col in part.columns[1:])):
            q = Quote(*vals)
            if q.valid():
                quotes.append(q)
    quotes.sort(key=lambda q: (q.seen, q.at))
    unique = []
    for q in quotes:
        if unique and (q.seen == unique[-1].seen or (strict and q.at <= unique[-1].at)):
            continue
        unique.append(q)
    return unique


def summary(arm, book, rejects, days):
    closed = sorted((t for t in book if t.sell), key=lambda t: t.sell.seen)
    amounts = [t.net for t in closed]
    pos = sum(v for v in amounts if v > 0)
    loss = -sum(v for v in amounts if v < 0)
    cash = high = dd = used = peak = 0
    events = []
    equity = {d: [0, 0, 0] for d in days}
    for t in book:
        equity[str(t.signal.day)][0] += 1
        events.append((t.buy.seen, t.cost))
        if t.sell:
            events.append((t.sell.seen, -t.cost))
            stat = equity[str(local(t.sell.seen).date())]
            stat[1] += 1
            stat[2] += t.net
    for _, cost in sorted(events, key=lambda v: (v[0], -v[1])):
        used += cost
        peak = max(used, peak)
    for v in amounts:
        cash = round(cash + v, 2)
        high = max(high, cash)
        dd = max(dd, high - cash)
    daily, run = [], 0
    for day, (opens, exits, pnl) in equity.items():
        run += pnl
        daily.append(dict(arm=arm.label, day=day, opens=opens, exits=exits, realized=round(pnl, 2),
                          cumulative=round(run, 2)))
    peaks = [t for t in closed if t.peak > t.buy.ask]
    gross_peak = sum((t.peak - t.buy.ask) * 100 * t.qty for t in peaks)
    reasons = Counter(t.reason for t in book)
    result = dict(arm=arm.label, entries=len(book), closed=len(closed), pending=len(book)-len(closed),
                  net=cash if closed else None, stressed=round(sum(t.stressed for t in closed), 2) if closed else None,
                  mean=round(cash/len(closed), 2) if closed else None,
                  win_pct=round(100*sum(v > 0 for v in amounts)/len(closed), 2) if closed else None,
                  pf=round(pos/loss, 3) if loss else None, realized_dd=round(dd, 2) if closed else None,
                  peak_cost=round(peak, 2), pending_cost=round(used, 2),
                  capture_pct=round(100*sum(t.net for t in peaks)/gross_peak, 2) if gross_peak else None,
                  stops=reasons["stop"], trails=reasons["trail"], timed=reasons["time"],
                  sparse_closed=sum(t.sparse for t in closed),
                  no_gap_net=round(sum(t.net for t in closed if not t.sparse), 2)
                  if any(not t.sparse for t in closed) else None,
                  cross_day=sum(t.signal.day < local(t.sell.seen).date() for t in closed),
                  no_quote=rejects["no_quote"], spread=rejects["spread"], depth=rejects["depth"],
                  duplicate=rejects["duplicate"], gex_unknown=rejects["gex_unknown"])
    result["mid_gross"] = round(sum((t.sell.mid-t.buy.mid)*100*t.qty for t in closed), 2) if closed else None
    result["fees"] = round(sum(2*FEE*t.qty for t in closed), 2)
    result["spread_cost"] = round(result["mid_gross"] - cash - result["fees"], 2) if closed else None
    result["cross_day_net"] = round(sum(t.net for t in closed if t.signal.day < local(t.sell.seen).date()), 2) if result["cross_day"] else None
    if closed:
        trades = [dict(ledger="tape_research", closed_date_et=str(local(t.sell.seen).date()),
                       quantity=t.qty, pnl_usd=t.net, fees_usd=2*FEE*t.qty) for t in closed]
        audit = evaluate_promotion_gate("tape_research", trades, capital_usd=peak, n_trials=2*len(ARMS))
        tail = audit["trade_tail_and_cost"]
        if (tail["total_net_pnl_usd"], tail["stressed_net_pnl_usd"]) != (cash, result["stressed"]):
            raise ValueError("cost reconciliation failed")
        result["gate"] = audit["verdict"]
        result["exit_days"] = len({x["closed_date_et"] for x in trades})
        result["cvar95"] = tail["cvar_95_usd"]
    else:
        result.update(gate="NO_CLOSED_TRADES", exit_days=0, cvar95=None)
    return result, daily


def compare(a, b, left, right):
    # Count skipped opportunities, but never treat an unresolved outcome as a flat trade.
    x, y = ({t.key: t for t in book} for book in (left, right))
    keys = sorted(x.keys() & y.keys())
    paired = [k for k in keys if x[k].sell and y[k].sell]
    removed = [x[k] for k in sorted(x.keys() - y.keys()) if x[k].sell]
    added = [y[k] for k in sorted(y.keys() - x.keys()) if y[k].sell]
    delta = sum(y[k].net - x[k].net for k in paired)
    return dict(baseline=a.label, variant=b.label, common=len(keys), paired=len(paired),
                common_ask_delta=round(sum(y[k].buy.ask-x[k].buy.ask for k in keys)/len(keys), 5) if keys else None,
                paired_net_delta=round(delta, 2) if paired else None,
                removed_closed=len(removed), avoided_loss=round(-sum(t.net for t in removed if t.net<0), 2),
                missed_gain=round(sum(t.net for t in removed if t.net>0), 2),
                added_closed=len(added), added_net=round(sum(t.net for t in added), 2),
                unresolved_keys=len(x.keys() | y.keys()) - len(removed) - len(added) - len(paired))


def fixed_entries(books, candidates):
    """Counterfactual exits on identical entries, independent of later portfolio locks."""
    for layer in ("L1", "L2", "L3"):
        arms = [Arm(layer), Arm(layer, 0, 10), Arm(layer, 0, 15), Arm(layer, single=True)]
        by_arm = {a: {t.key: t for t in candidates[a]} for a in arms}
        for baseline in books[arms[0]]:
            row = {"layer": layer, "symbol": baseline.signal.symbol,
                   "seen_et": iso(baseline.signal.seen), "buy_et": iso(baseline.buy.seen),
                   "qty": baseline.qty}
            for arm in arms:
                t = by_arm[arm][baseline.key]
                assert t.buy == baseline.buy
                name = "one" if arm.single else str(arm.trail)
                row["net_" + name] = t.net
                row["status_" + name] = t.reason
            yield row


def reference_rows(path, signals, books, manifest):
    """Post-hoc only. No reference data enters the strategy or price path."""
    result = []
    for line in path.read_text().splitlines():
        m = re.match(r"^\| ([A-Z]+) ([\d.]+)([CP]) (\d{4}) \| 12/(\d+) (\d\d:\d\d) \|", line)
        if not m:
            continue
        ticker, strike, side, exp, day, hm = m.groups()
        symbol = f"{ticker}27{exp}{side}{round(float(strike)*1000):08d}"
        when = datetime.fromisoformat(f"2026-12-{day}T{hm}").replace(tzinfo=ET)
        info = manifest["days"].get(str(when.date()), {})
        def matches(s):
            return s.symbol == symbol and -90 <= s.event - when.timestamp() < 60
        matches_here = [s for s in signals.get(symbol, []) if matches(s)]
        row = dict(symbol=symbol, reported_et=when.isoformat(), covered=bool(info and not info.get("missing")),
                   found=len(matches_here), first_seen=iso(min((s.seen for s in matches_here), default=None)))
        for arm in (ARMS[0], Arm("L1"), Arm("L2"), Arm("L3")):
            row[arm.layer] = next((iso(t.buy.seen) for t in books[arm] if matches(t.signal)), "")
        result.append(row)
    if len(result) != 28:
        raise ValueError("Expected 28 reference trades in the December 31 audit")
    return result


def replay(folder, out, reference=None):
    manifest = json.loads((folder/"manifest.json").read_text())
    for name, expected in manifest["files"].items():
        if Path(name).name != name or digest(folder/name) != expected:
            raise ValueError("input snapshot changed")
    strict = manifest["mode"] == "strict"
    signals = defaultdict(list)
    for day, info in manifest["days"].items():
        if info.get("missing"):
            continue
        for row in json.loads((folder/f"{day}.json").read_text()):
            s = Signal(**row)
            signals[s.symbol].append(s)
    if not signals:
        raise ValueError("no signals: verify coverage")
    end = hours(date.fromisoformat(manifest["end"]))[1]
    grouped = quote_groups(folder, manifest)
    rejects = defaultdict(Counter)
    candidates = defaultdict(list)
    for sym, rows in sorted(signals.items()):
        quotes = load_quotes(grouped.pop(sym, []), strict)
        results = simulate_symbol(rows, quotes, strict, end, ARMS, rejects)
        for arm, trades in results.items():
            candidates[arm].extend(trades)
    books, stats, curves, details = {}, [], [], []
    for arm in ARMS:
        book = select(candidates[arm], arm, rejects[arm])
        books[arm] = book
        assert len(book) + sum(rejects[arm].values()) == sum(map(len, signals.values()))
        record, daily = summary(arm, book, rejects[arm], manifest["days"])
        stats.append(record)
        curves.extend(daily)
        details.extend(dict(arm=arm.label, **t.export(arm, end)) for t in book)
    pairs = [(Arm("L1"), Arm("L2")), (Arm("known"), Arm("L3"))]
    for l in ("L1", "L2", "L3"):
        pairs.extend((Arm(l), b) for b in [Arm(l, 60), Arm(l, 300), Arm(l, 0, 10),
                                          Arm(l, 0, 15), Arm(l, single=True)])
    out.mkdir(parents=True, exist_ok=False)
    save_csv(out/"summary.csv", stats)
    save_csv(out/"daily.csv", curves)
    if details:
        save_csv(out/"trades.csv", details)
    fixed = list(fixed_entries(books, candidates))
    if fixed:
        save_csv(out/"fixed_entries.csv", fixed)
    save_csv(out/"paired.csv", [compare(a,b,books[a],books[b]) for a,b in pairs])
    save_csv(out/"candidates.csv", [dict(symbol=s.symbol, event_et=iso(s.event), seen_et=iso(s.seen),
                                          premium=s.premium, spot=s.spot, volume=s.volume, oi=s.oi,
                                          gex=s.gex, gex_a=s.gex_a, contract_ok=s.contract_ok())
                                   for group in signals.values() for s in group])
    if reference:
        save_csv(out/"matches.csv", reference_rows(reference, signals, books, manifest))
    manifest["rejects"] = {arm.label: dict(rejects[arm]) for arm in ARMS}
    manifest["code"] = {p.name: digest(p) for p in sorted(Path(__file__).parent.glob("*.py"))}
    (out/"manifest.json").write_text(json.dumps(manifest, sort_keys=True, indent=2))
    for r in stats:
        if r["arm"] == "A" or r["arm"].endswith("-0s-20pct-target"):
            print(r["arm"], r["entries"], r["closed"], r["net"], r["pending_cost"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["strict", "expanded"])
    parser.add_argument("--run", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument("--reference", type=Path)
    a = parser.parse_args()
    if not all(x.replace("-", "").isalnum() for x in (a.run, a.report)):
        parser.error("use alphanumeric or hyphenated names")
    replay(WORK / a.run / a.mode, Path("review") / a.report / a.mode, a.reference)
