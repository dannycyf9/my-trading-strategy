"""Offline, descriptive SPX signal study. No broker, network or live strategy updates."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import fmean, median

from bar_history import ET, session_bounds
from ignition_replay import replay
from lab_events import minute_grid, path, rng
from pulse_ignition import atr14
from spx_microstructure import evaluate_microstructure_resonance

VERSION = "spx-ignition-v1"
VARIANTS = ("buffer_full", "five_full", "buffer_sampled", "five_sampled")
STAGES = {1: "preheat", 2: "confirmed", 3: "strong"}


def classify(peak, end, threshold):
    if peak >= threshold:
        return "effective" if end >= threshold / 2 else "exhausted"
    return "reverse" if end <= -threshold else "flat"


def evaluate(grid, day, stamp, direction, atr, floor, factor, cutoff):
    """Observe from the next complete minute. Never substitute zero for a missing bar."""
    start = int(stamp) // 60 * 60 + 60
    opening, close = session_bounds(day)
    result = {}
    if direction not in ("BULL", "BEAR") or not opening.timestamp() <= stamp < close.timestamp():
        return dict(missing="invalid_signal")
    if not atr or not 0 < atr < math.inf:
        return dict(missing="atr_gap")
    sign = 1 if direction == "BULL" else -1
    threshold = max(floor, factor * atr)
    result["threshold"] = threshold
    for h in (5, 15, 30):
        end = start + h * 60
        if end > close.timestamp():
            row = dict(missing="outside_session")
        elif end > cutoff.timestamp():
            row = dict(missing="not_mature")
        else:
            row = path(grid, start, h, sign) or dict(missing="bar_gap")
        if "missing" not in row:
            entry = grid[start]["open"]
            peak = grid[start + (row["peak_min"]-1)*60]["high" if sign == 1 else "low"]
            row["peak_points"] = round(sign * (peak-entry), 8)
        result[str(h)] = row
    main = result["15"]
    if "missing" in main:
        result["missing"] = main["missing"]
    else:
        result["outcome"] = classify(main["peak_points"], main["points"], threshold)
    return result


def read_events(db, day):
    """Legacy events have a bar label or score time, not a verified first visible time."""
    formal, reversals, chart, live, micro = [], [], [], [], []
    caution = set()
    for key, kind, ms, raw in db.execute(
        "SELECT event_id,kind,ts_ms,payload FROM events WHERE session_date_et=? "
        "AND kind IN ('PULSE','RESONANCE','IGNITION','MICRO') ORDER BY ts_ms,event_id", (day,)
    ):
        item = json.loads(raw)
        side = item.get("direction")
        if side not in ("BULL", "BEAR"):
            continue
        pair = (ms / 1000, side)
        if kind == "PULSE" and key.startswith("pulse-"):
            if item["state"] == "TREND_IGNITION":
                formal.append(pair)
                if item.get("resonance_tier") == "CAUTION_CONFLICT":
                    caution.add(pair)
            elif item["state"] == "REVERSAL_CONFIRMED":
                reversals.append(pair)
        elif kind == "RESONANCE" and key.startswith("RES-SPX-"):
            if any(tag.startswith("⚡") and "点火" in tag for tag in item.get("tags", [])):
                chart.append(pair)
        elif kind == "IGNITION" and item.get("level") and item["ticker"] == "SPX":
            live.append(item)
        elif kind == "MICRO" and item.get("verified") and item.get("ticker", "SPX") == "SPX":
            micro.append(item)
    # A retrospective association only. Missing saved signals do not prove neutrality.
    aligned = []
    for t, side in formal:
        detail = evaluate_microstructure_resonance({"signals": micro}, t, side)
        if (t, side) not in caution and detail["alignment"] == "aligned":
            aligned.append((t, side))
    return formal, reversals, chart, live, aligned, len(micro)


def sources(formal, reversals, chart):
    """Use the chart's current/previous minute rule. Coincidence is not proof of origin."""
    matched = set()
    counts = Counter()
    for t, side in chart:
        window = (int(t)//60, int(t)//60-1)
        same = {x for x in formal if int(x[0])//60 in window and x[1] == side}
        matched.update(same)
        if same:
            counts["same_direction"] += 1
        elif any(int(s)//60 in window and d == side for s, d in reversals):
            counts["reversal_nearby"] += 1
        elif any(int(s)//60 in window and d != side for s, d in formal):
            counts["opposite_nearby"] += 1
        else:
            counts["chart_only"] += 1
    counts["formal_only"] = len(formal) - len(matched)
    return counts


def daily(rows):
    days = defaultdict(list)
    for row in rows:
        if row.get("outcome"):
            days[row["day"]].append(row["outcome"])
    return {day: {key: sum(v in outcomes for v in values) / len(values)
                  for key, outcomes in (("false", ("reverse", "flat")), ("exhausted", ("exhausted",)),
                                        ("effective", ("effective",)))}
            for day, values in days.items()}


def summary(rows):
    by_day = daily(rows)
    counts = Counter(row["outcome"] for row in rows if "outcome" in row)
    return dict(total=len(rows), valid=sum(counts.values()), days=len(by_day), outcomes=dict(counts),
                missing=dict(Counter(r["missing"] for r in rows if "missing" in r)),
                daily_mean={key: fmean(d[key] for d in by_day.values()) if by_day else None
                            for key in ("false", "exhausted", "effective")})


def comparison(base, candidate):
    left, right = daily(base), daily(candidate)
    paired = sorted(left.keys() & right.keys())
    diff = [right[d]["false"] - left[d]["false"] for d in paired]
    ci = None
    if len(diff) >= 5:
        gen = rng(VERSION)
        samples = sorted(fmean(gen.choices(diff, k=len(diff))) for _ in range(2000))
        ci = [samples[i] for i in (49, 1949)]

    def by_bucket(rows):
        return {(r["day"], r["side"], int(r["time"]) // 300): r for r in rows if "outcome" in r}

    a, b = by_bucket(base), by_bucket(candidate)
    effective = {key for key in a if a[key]["outcome"] == "effective"}
    retained = effective & b.keys()
    delays = [b[key]["time"]-a[key]["time"] for key in a.keys() & b.keys()]
    return dict(paired_days=len(diff), false_rate_delta=fmean(diff) if diff else None, ci95=ci,
                effective_base=len(effective), retained=len(retained), missed=len(effective-retained),
                retention=len(retained)/len(effective) if effective else None,
                still_effective=sum(b[k]["outcome"] == "effective" for k in retained),
                new_effective=sum(b[k]["outcome"] == "effective" for k in b.keys()-a.keys()),
                median_model_delay_s=median(delays) if delays else None)


def study(root, start, end, floor, factor, split, *, replay_days=(), replay_fn=replay, cutoff=None):
    for day in (start, split, end):
        datetime.strptime(day, "%Y-%m-%d")
    if not (0 < floor < math.inf and 0 < factor < math.inf and start < split <= end):
        raise ValueError("Positive finite thresholds and a chronological split are required")
    cutoff = cutoff or datetime.now(timezone.utc)
    db_path = root / "spx_pulse_desk.sqlite3"
    rows, coverage, lead = [], {}, []
    with closing(sqlite3.connect(db_path.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        days = {r[0] for r in db.execute("SELECT DISTINCT session_date_et FROM events WHERE session_date_et BETWEEN ? AND ?", (start, end))}
        for day in sorted(days | set(replay_days)):
            if not start <= day <= end:
                raise ValueError("Replay day outside study range")
            session_bounds(day)
            grid = minute_grid(root, "SPX", day, cutoff)
            formal, rev, chart, live, aligned, verified = read_events(db, day)
            coverage[day] = dict(bars=len(grid), co_occurrence=sources(formal, rev, chart),
                                 legacy_pulse=len(formal), legacy_chart=len(chart),
                                 reversals=len(rev), stage_events=len(live), verified_micro=verified,
                                 stage_micro_missing=sum(e.get("alignment") is None for e in live if e["level"] >= 2))
            atrs = {}

            def add(name, ts, side, event=None):
                minute = int(ts)//60*60
                if event is None:
                    # Retrospective scale only. Cached OHLC is never fed to the scorer.
                    if minute not in atrs:
                        atrs[minute] = atr14([grid[t] for t in sorted(grid) if t < minute]) if minute-60 in grid else None
                    scale = atrs[minute]
                else:
                    scale = event.get("atr")
                label = evaluate(grid, day, ts, side, scale, floor, factor, cutoff)
                rows.append(dict(day=day, source=name, time=ts, side=side, atr=scale, **label))

            for t, side in formal:
                add("legacy_pulse", t, side)
            for t, side in aligned:
                add("legacy_aligned_subset", t, side)
            for t, side in chart:
                # Earliest possible evaluation is after the chart bar completes.
                add("legacy_chart", t+60, side)
            starts = {}
            for e in live:
                ts = e["ts_ms"]/1000
                if e["level"] == 1:
                    starts[e["wave"]] = ts
                elif e["previous"] == 1 and e["wave"] in starts:
                    lead.append(ts-starts[e["wave"]])
                add(STAGES[e["level"]], ts, e["direction"], e)
                if e["level"] == 3 and e["previous"] < 2:
                    add("confirmed", ts, e["direction"], e)
            if day in replay_days:
                data = replay_fn(root, day)
                coverage[day]["replay"] = data["counts"]
                for name, t, side in data["events"]:
                    add(name, t, side)
    partitions = {}
    for title, test in (("exploration", False), ("later", True)):
        groups = defaultdict(list)
        for r in rows:
            if (r["day"] >= split) == test:
                groups[r["source"]].append(r)
        paired = {name: comparison(groups[VARIANTS[0]], groups[name]) for name in VARIANTS[1:]}
        paired["legacy_aligned_subset"] = comparison(groups["legacy_pulse"], groups["legacy_aligned_subset"])
        partitions[title] = dict(summary={name: summary(group) for name, group in groups.items()}, paired=paired)
    return dict(version=VERSION, diagnostic_only=True, promotion=False,
                settings=dict(start=start, end=end, split=split, floor=floor, factor=factor, variants=VARIANTS,
                              replay_days=sorted(set(replay_days)), retention_fraction=0.5,
                              cutoff_utc=cutoff.astimezone(timezone.utc).isoformat()),
                notes=["Legacy chart times are bar labels. Legacy Pulse ticker inferred by desk convention.",
                       "Replay is 30s sensitivity only. Archive completeness and full tape are unverified.",
                       "No execution, profit or independent promotion evidence."],
                preheat_to_confirmation_s=median(lead) if lead else None, matched_preheats=len(lead),
                coverage=coverage, partitions=partitions, events=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("state"))
    for name in ("start", "end", "split"):
        parser.add_argument("--"+name, required=True)
    parser.add_argument("--floor", type=float, required=True)
    parser.add_argument("--factor", type=float, required=True)
    parser.add_argument("--replay-day", action="append", default=[])
    args = parser.parse_args()
    result = study(args.root, args.start, args.end, args.floor, args.factor, args.split,
                   replay_days=args.replay_day)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
