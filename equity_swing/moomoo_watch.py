"""Independent Qullamaggie observer. Never creates, advances or reads a portfolio."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from io import StringIO
import json
from pathlib import Path
import plistlib
import sys
import time

from .calendar import is_trading_day, session_for, trading_days_between
from .data import ET, LAG, STEP, Bar
from .data_adapter import SnapshotStore
from . import ep_universe
from .intraday_watchlist import (daily_level, empty_groups, event_from_intraday, group_observation,
                                 observation_slot, sort_groups)
from .journal import WriterLock
from .live_monitor import DEFAULT_STATE_DIR, _digest
from .moomoo_client import _merge, _normalize, _stamp, local_quotes, quota
from .moomoo_market import OpenDMarket, WebMarket, fresh, screen, snapshots, ticker
from .notify import EquitySwingNotifier, build_discord_payload
from .ops import WatchOps
from .snapshot import Unverified
from .strategy import regime
from .universe import load_universe

INDEX = {"QQQ", "SPY"}


def clock():
    return datetime.now(ET)


def previous(day):
    return trading_days_between(day - timedelta(days=14), day - timedelta(days=1))[-1]


def coverage(client, session):
    leaders, stats = screen(client, diagnostic=True)
    baseline = {m.symbol for m in load_universe()[0]}
    quotes = snapshots(client, set(leaders) | INDEX | baseline)
    now = clock()
    if now >= session.close:
        raise Unverified("CLOSED_DURING_PROBE")
    good = fresh(quotes, session, now)
    result = dict(screen=stats, received_at=now.isoformat(), requested=len(set(leaders) | INDEX | baseline))
    for label, pool in (("dynamic", set(leaders)), ("original", baseline), ("benchmarks", INDEX)):
        result[label] = dict(total=len(pool), received=len(pool & quotes.keys()), fresh=len(pool & good.keys()))
    return result


def build_levels(client, leaders, tracked, close):
    """Use complete daily bars only, including the named close and never a later session."""
    day = close.start.date()
    prior = trading_days_between(day - timedelta(days=275), day)
    dates = [s.start.date() for s in prior]
    regular = [s.start.date() for s in prior if not s.half][-20:]
    symbols = sorted(set(leaders) | set(tracked) | INDEX)
    levels, received, excluded = {}, set(), []
    market = "UNKNOWN"
    for sym, rows in client.daily(symbols):
        now = clock()
        if sym not in symbols or sym in received or now < close.close + LAG:
            raise Unverified("INVALID_DAILY_BATCH")
        received.add(sym)
        bars = {}
        required = set(dates[-159:] if sym in INDEX else dates[-63:] + regular)
        for row in rows:
            if _stamp(row["time_key"]).date() not in required:
                continue
            try:
                bar = _normalize(row, sym, "1Day", now)
            except Unverified as exc:
                if str(exc) not in {"MOOMOO_MALFORMED_BAR", "MOOMOO_BAD_SHARE_VOLUME"}:
                    raise
                # Zero-filled or inconsistent daily bars leave this symbol unverified.
                bars.clear()
                break
            _merge(bars, bar)
        by_day = {t.date(): Bar(r["o"], r["h"], r["l"], r["c"], r["v"]) for t, r in bars.items()}
        if sym in INDEX:
            if sym == "QQQ":
                market = regime(tuple(by_day[d].c if d in by_day else None for d in dates[-159:]))
            continue
        if not all(d in by_day for d in dates[-63:] + regular):
            excluded.append(sym)
            continue
        ref = daily_level(tuple(by_day[d] for d in dates[-63:]), tuple(by_day[d] for d in regular), sym in tracked)
        ref.update(leaders.get(sym, {}))
        levels[sym] = {k: str(v) if isinstance(v, F) else v for k, v in ref.items()}
    if set(symbols) != received or not levels:
        raise Unverified("INCOMPLETE_DAILY_BATCH")
    return dict(feed=client.feed, close_day=str(day), levels=levels, regime=market,
                no_history=excluded, ready_at=clock().isoformat())


def _screen(client, tracked):
    members = {}
    try:
        leaders, stats = screen(client, tracked=tracked, ep_members=members)
    except Unverified as exc:
        if client.feed != OpenDMarket.feed or str(exc) != "INCOMPLETE_SCREEN":
            raise
        # Rankings can shift between OpenD pages. Discard the entire pass.
        time.sleep(10)
        leaders, stats = screen(client, tracked=tracked, ep_members=members)
        stats["retried"] = True
    return leaders, stats, members


def prepare_ep(client, store):
    started = clock()
    _, day = ep_universe.window(started)
    if (store.root / ep_universe.path(day)).exists():
        raise Unverified("EP_ALREADY_FROZEN")
    _, stats, members = _screen(client, ())
    return ep_universe.freeze(store, members, stats, started, clock())


def prepare(client, session, store, tracked):
    now = clock()
    if now < session.close + timedelta(minutes=20) or now.date() != session.start.date():
        raise Unverified("PREPARE_AFTER_CLOSE_PLUS_20M_ONLY")
    path = f"{client.feed}/close-{now.date()}.json"
    if (store.root / path).exists():
        raise Unverified("CLOSE_ALREADY_FROZEN")
    leaders, stats, members = _screen(client, tracked)
    ep = None
    if client.feed == OpenDMarket.feed:
        try:
            ep = ep_universe.freeze(store, members, stats, now, clock())
        except (Unverified, OSError, ValueError) as exc:
            # Optional EP publication must not suppress the existing intraday list.
            ep = {"error": str(exc).split(":")[0] if isinstance(exc, Unverified) else type(exc).__name__}
    baseline = build_levels(client, leaders, tracked, session)
    if clock().date() != now.date():
        raise Unverified("PREPARE_CROSSED_DATE")
    baseline.update(screen=stats, tracked=sorted(tracked))
    store.write_json(path, dict(baseline, digest=_digest(baseline)))
    return dict(screen=stats, usable=len(baseline["levels"]), no_history=len(baseline["no_history"]),
                ready_at=baseline["ready_at"], path=path, ep=ep)


def load_close(store, feed, session):
    prior = previous(session.start.date())
    day = str(prior.start.date())
    path = f"{feed}/close-{day}.json"
    if not (store.root / path).is_file():
        raise Unverified("MISSING_PREVIOUS_CLOSE")
    doc = store.read_json(path)
    if (doc.pop("digest", None) != _digest(doc) or doc["feed"] != feed or doc["close_day"] != day
            or not doc["screen"]["complete"]
            or not prior.close + timedelta(minutes=20) <= datetime.fromisoformat(doc["ready_at"]) < session.start):
        raise Unverified("INVALID_FROZEN_CLOSE")
    return doc


def analyze(session, now, baseline, quotes, first):
    if not session.start < now < session.close:
        raise Unverified("NOT_RTH")
    good = fresh(quotes, session, now)
    if not INDEX.issubset(good):
        raise Unverified("STALE_MARKET_BENCHMARK")
    changes = {s: float(good[s]["price"]/good[s]["prev"] - 1) for s in INDEX}
    levels = baseline["levels"]
    groups, missing, changed, timestamps = empty_groups(), [], [], {}
    for sym, item in levels.items():
        if sym not in good:
            missing.append(sym)
            continue
        ref = dict(item)
        for key in ("prev", "pivot", "high42", "adr", "adv"):
            ref[key] = F(ref[key])
        quote = good[sym]
        if abs(quote["prev"] - ref["prev"]) > F("0.01"):
            changed.append(sym)
            continue
        timestamps[sym] = quote["time"].isoformat()
        elapsed = int((quote["time"] - session.start).total_seconds())
        ratio = None
        if not session.half and elapsed >= 300 and ref["adv"] > 0:
            ratio = quote["volume"] * 23400 / (ref["adv"] * elapsed)
        group_observation(groups, first, sym, ref, quote["price"], ratio,
                          quote["price"]/quote["low"] - 1, ratio is not None, [])
    sort_groups(groups)
    stats = baseline["screen"]
    sectors = Counter(levels[row["symbol"]].get("industry") for row in groups["highs"])
    clusters = [(s, n) for s, n in sectors.most_common() if s and n >= 3]
    return dict(day=str(now.date()), feed=baseline["feed"], sectors=clusters, as_of=now.strftime("%H:%M"),
                received_at=now.isoformat(), quote_times=timestamps, regime=baseline["regime"],
                indices=changes, scanned=len(levels) + len(baseline["no_history"]),
                leaders=stats["leaders"], platforms=sum(bool(v["base"]) for v in levels.values()),
                no_history=baseline["no_history"], missing=sorted(missing+changed), basis_mismatch=changed,
                groups=groups, screen=stats,
                monitor=f"筛选 {stats['scanned']} · 股价可比 {len(timestamps)} · 昨收不符 {len(changed)} · 独立观察")


def scan(client, session, store, notifier):
    baseline = load_close(store, client.feed, session)
    now = clock()
    slot = observation_slot(session, now)
    if slot is None:
        raise Unverified("OUTSIDE_SCAN_SLOT")
    mode = "live" if notifier.live_http else "preview"
    root = f"{client.feed}/{now.date()}-{mode}"
    path = root + "/latest.json"
    last = store.read_json(path) if (store.root / path).is_file() else {}
    if last.get("as_of", "") >= slot.strftime("%H:%M"):
        return {"status": "ALREADY_OBSERVED"}
    first = last.get("first", {"breakout": {}, "high": {}})
    quotes = snapshots(client, set(baseline["levels"]) | INDEX)
    received = clock()
    if received >= slot + STEP:
        raise Unverified("STALE_MARKET_SCAN")
    report = analyze(session, received, baseline, quotes, first)
    report["as_of"] = slot.strftime("%H:%M")
    report["monitor"] += f" · 收到 {received:%H:%M:%S} ET"
    for group, kind in (("new", "breakout"), ("highs", "high")):
        for row in report["groups"][group]:
            sym = row["symbol"]
            ref = baseline["levels"][sym]
            first[kind].setdefault(sym, dict(time=report["as_of"], price=row["price"],
                                             pivot=ref["pivot"], base=ref["base"]))
    event = event_from_intraday(report)
    store.write_json(f"{root}/{slot:%H%M}.json", report)
    store.write_json(path, dict(as_of=report["as_of"], first=first))
    return dict(status=notifier.dispatch(event)["status"], coverage=len(report["quote_times"]),
                card=build_discord_payload(event)["embeds"][0])


def launchd_preview(state_dir, *, discord=False, send=False, first_close=None):
    """Pacific-time Mac schedule. Explicit delivery opt-in applies only to observations."""
    if send and not discord:
        raise ValueError("--send requires --discord")
    work = Path(__file__).resolve().parent.parent
    # Local PT. A one-minute delay accommodates both the slot guard and the quote clock.
    times = list(range(6*60+51, 13*60, 45)) + [13*60+35]
    intervals = [dict(Weekday=w, Hour=t//60, Minute=t%60) for w in range(1, 6) for t in times]
    deps = work / "state/equity_swing/moomoo/screen_deps"
    args = [sys.executable, "-B", "-m", "equity_swing.moomoo_watch", "--scheduled",
            "--state-dir", str(state_dir.resolve())]
    if first_close:
        args.extend(["--first-close", first_close.isoformat()])
    if discord:
        args.append("--discord")
    if send:
        args.append("--send")
    return plistlib.dumps(dict(Label="com.yifanchen.equity-swing-moomoo-observe",
                               WorkingDirectory=str(work), ProgramArguments=["/usr/bin/caffeinate", "-ims", *args],
                               StandardOutPath=str(state_dir.resolve() / "moomoo-watch.stdout.log"),
                               StandardErrorPath=str(state_dir.resolve() / "moomoo-watch.stderr.log"),
                               EnvironmentVariables={"PYTHONPATH": str(deps), "PYTHONUNBUFFERED": "1"},
                               StartCalendarInterval=intervals, RunAtLoad=False)).decode()


def scheduled_mode(now):
    if not is_trading_day(now.date()):
        return None
    session = session_for(now.date())
    if observation_slot(session, now):
        return "scan"
    if now.hour == 16 and 35 <= now.minute < 45:
        return "prepare"
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--scheduled", action="store_true", help="Run a due OpenD observation or prepare the closing list")
    mode.add_argument("--print-launchd", action="store_true", help="Print a Pacific-time LaunchAgent template, dry-run by default")
    mode.add_argument("--probe", action="store_true", help="RTH batch coverage only, no subscriptions")
    mode.add_argument("--prepare-ep", action="store_true", help="Freeze only the upcoming EP pool before 04:00 ET")
    mode.add_argument("--prepare", action="store_true", help="Freeze tonight's list and read daily bars")
    mode.add_argument("--scan", action="store_true", help="Use the previous close at a scheduled RTH slot")
    parser.add_argument("--source", choices=("opend", "web"), default="opend")
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--track", default="", help="Extra tickers for --prepare")
    parser.add_argument("--first-close", type=date.fromisoformat, help="Wait for the first scheduled close YYYY-MM-DD")
    parser.add_argument("--discord", action="store_true")
    parser.add_argument("--send", action="store_true")
    args = parser.parse_args(argv)
    scheduled = args.scheduled or args.print_launchd
    if (args.send and not args.discord) or (args.discord and not (scheduled or args.scan)):
        parser.error("delivery requires --scan, --scheduled or --print-launchd and --discord")
    if args.first_close and not scheduled:
        parser.error("--first-close only applies to scheduled operation")
    if args.track and not args.prepare:
        parser.error("--track requires --prepare")
    if (scheduled or args.prepare_ep) and args.source != "opend":
        parser.error("scheduled templates use OpenD only")
    if args.print_launchd:
        print(launchd_preview(args.state_dir, discord=args.discord, send=args.send,
                              first_close=args.first_close), end="")
        return 0
    now = clock()
    if args.scheduled:
        operation = scheduled_mode(now)
        if not operation:
            print(json.dumps({"status": "NOT_DUE"}))
            return 0
        args.prepare = operation == "prepare"
        if args.first_close and (now.date() < args.first_close or
                                 (now.date() == args.first_close and not args.prepare)):
            print(json.dumps({"status": "WAITING_FOR_FIRST_CLOSE", "day": str(now.date())}))
            return 0
    store = SnapshotStore(args.state_dir / "snapshots" / "moomoo-watch")

    def run(client, session):
        if args.probe:
            return coverage(client, session)
        if args.prepare:
            tracked = {ticker(s.strip().upper()) for s in args.track.split(",") if s.strip()} - INDEX
            return prepare(client, session, store, tracked)
        notifier = EquitySwingNotifier(args.state_dir / "discord.sqlite3",
                                      send_enabled=args.discord, live_http=args.send)
        return scan(client, session, store, notifier)

    ops = WatchOps(now.date(), "MOOMOO_OPEND", send=args.send) if args.scheduled and args.discord else None
    try:
        session = None if args.prepare_ep else session_for(now.date())
        if args.probe and not session.start < now < session.close:
            raise Unverified("PROBE_RTH_ONLY")
        with WriterLock(store.root / "observer.lock"):
            if args.source == "web":
                result = run(WebMarket(), session)
            else:
                with redirect_stdout(StringIO()), local_quotes() as (q, sdk):
                    if args.prepare_ep:
                        result = prepare_ep(OpenDMarket(q, sdk), store)
                    else:
                        before = quota(q)
                        result = run(OpenDMarket(q, sdk), session)
                        result.update(before=before, after=quota(q))
    except Exception as exc:
        if ops:
            ops.watchlist_failure(exc, prepare=args.prepare)
        reason = str(exc) if isinstance(exc, Unverified) else type(exc).__name__
        print(json.dumps({"status": "BLOCKED", "reason": reason if reason.isidentifier() else "INPUT_FAILURE"}))
        return 1
    ok = result.get("status") in (None, "DISABLED", "SENT", "RECORDED_DRY_RUN", "ALREADY_OBSERVED")
    if not ok and ops:
        ops.watchlist_failure(Unverified("WATCHLIST_DELIVERY_UNCONFIRMED"))
    if args.scheduled:
        result.pop("card", None)
        result.update(operation=operation, started_at=now.isoformat())
    print(json.dumps(dict(result, source=args.source, orders=0), ensure_ascii=False, indent=2))
    return int(not ok)


if __name__ == "__main__":
    sys.exit(main())
