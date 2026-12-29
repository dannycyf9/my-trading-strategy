"""A deterministic synthetic cross-section. No real calendar or symbol master."""
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from fractions import Fraction as F
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from . import journal

from .backtest import render, source_id
from .data import Bar, Session, LAG, STEP, load_sample
from .execution import Costs
from .portfolio import Print, auction, settle_first_bar
from .snapshot import Benchmark, Daily, History, Member, Revision, Schedule, Source, Split, select


def synthetic_schedule(today):
    # Deliberate half-day and gaps in weekday numbering to exercise the date join.
    prior = []
    start = today.start
    while len(prior) < 159:
        start -= timedelta(days=1)
        if start.weekday() < 5 and start.strftime("%m%d") not in {"1225", "1126"}:
            prior.append(Session(start, half=start.strftime("%m%d") in {"1224", "1127"}))
    return Schedule(tuple(reversed(prior)), today)


def fixture():
    sample = load_sample()
    calendar = synthetic_schedule(sample.session)
    snapshot = "SYNTHETIC-BASKET-1-" + sample.digest
    benchmark = Benchmark(Source(snapshot, "QQQ", "QQQ", "1Day"), tuple(
        Daily(s.start.date(), Bar(c,c,c,c,100000), s.close + LAG)
        for s, c in zip(calendar.prior, sample.qqq, strict=True)))
    rows = []
    for s, b in zip(calendar.prior[-150:], sample.history, strict=True):
        each, extra = divmod(b.v - 20000, 76)
        profile = (10000, 10000) + (each + 1,) * extra + (each,) * (76-extra)
        rows.append(Daily(s.start.date(), b, s.close + LAG, None if s.half else profile))
    rows = tuple(rows)
    histories, tapes, prints = [], {}, {}
    start = sample.session.start
    for i in range(123):
        key = f"TEST{i:03}"
        member = Member(key, key, start - timedelta(days=1), calendar.prior[0].start.date())
        if i == 121:
            member = replace(member, kind="ETF")
        if i == 122:
            member = replace(member, known=start + STEP)
        daily = Source(snapshot, key, key, "1Day")
        minutes = replace(daily, frame="5Min")
        actions = ()
        ratio = 2 if i == 0 else 1
        if ratio == 2:
            actions = (Split(key, "split-1", start.date(), member.known, F(2)),)
        histories.append(History(member, daily, minutes, rows, actions))
        # Only the first seven symbols can pass the frozen RS tie-break.
        if i >= 7:
            continue
        path = []
        for j, bar in enumerate(sample.bars):
            t = start + j * STEP
            current = Bar(bar.o/ratio, bar.h/ratio, bar.l/ratio, bar.c/ratio, bar.v*ratio)
            path.append(Revision(minutes, t, t + STEP + LAG, current))
        opening = sample.next_price / ratio
        prints[key] = Print(minutes, sample.next_at, opening)
        low = F(99,ratio) if i == 0 else opening
        last = Bar(opening, opening, low, opening, 10000*ratio)
        path.append(Revision(minutes, sample.next_at, sample.next_at + STEP + LAG, last))
        tapes[key] = tuple(path)
    return (tuple(histories), calendar, snapshot, benchmark, tapes, start + 2*STEP + LAG), prints


def restart_check(run_id, opening, marked):
    """Crash-after-commit case. Use a private disposable DB and reopen it for retries."""
    with TemporaryDirectory() as name:
        path = Path(name) / "synthetic.sqlite3"
        for phase, state in enumerate((opening, marked), 1):
            payload = json.loads(json.dumps(state, default=render))
            with closing(sqlite3.connect(path)) as db:
                journal.initialize(db)
                if not journal.save(db, run_id, phase, payload):
                    raise ValueError("unexpected prior state")
            with closing(sqlite3.connect(path)) as db:
                if journal.save(db, run_id, phase, payload):
                    raise ValueError("replayed state changed the journal")
        return db_event_count(path, run_id)


def db_event_count(path, run_id):
    with closing(sqlite3.connect(path)) as db:
        return db.execute("SELECT count(*) FROM basket_event WHERE run_id=?", (run_id,)).fetchone()[0]


def demo():
    args, prints = fixture()
    selection = select(*args)
    result = {"mode": "SYNTHETIC_ONLY", "evaluation": "DIAGNOSTIC_ONLY",
              "source_sha256": source_id(), "snapshot": args[2], "runs": []}
    for field in ("regime", "population", "ranks", "excluded"):
        result[field] = selection[field]
    for bps in (5, 15):
        costs = Costs(bps)
        at_open = auction(selection, costs, prints, args[0])
        marked = settle_first_bar(at_open, selection, costs, args[4], args[5] + 2*STEP)
        key = f"{result['source_sha256']}|{args[2]}|{bps}"
        marked["run_id"] = sha256(key.encode()).hexdigest()
        marked["verified_event_count"] = restart_check(marked["run_id"], at_open, marked)
        marked["opening_cash"] = at_open["cash"]
        result["runs"].append(marked)
    return result


if __name__ == "__main__":
    print(json.dumps(demo(), indent=2, default=render))
