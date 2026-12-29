"""Offline import of a closed-session legacy copy. Never edit or install a live ledger."""
from __future__ import annotations

import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3

from .calendar import session_for, trading_days_between
from .data import LAG
from .engine import Portfolio
from .fees import SCENARIO_US_EQUITY_REG_2026
from .journal import initialize_portfolio, restore_latest_portfolio, save_portfolio_step
from .live_monitor import EquitySwingMonitor, _source_for
from .snapshot import Unverified
from .universe import load_universe


def migrate(source: Path, destination: Path, monitor: EquitySwingMonitor, *, expected_sha256: str):
    """Replay immutable v1 checkpoints into a fresh database, rejecting ambiguous clocks."""
    if source.is_symlink() or any(Path(str(source) + suffix).exists() for suffix in ("-wal", "-journal", "-shm")):
        raise Unverified("STANDALONE_COPY_REQUIRED")
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    blob = source.read_bytes()
    if sha256(blob).hexdigest() != expected_sha256:
        raise Unverified("SOURCE_DIGEST_MISMATCH")
    run = monitor.run_id
    schedule = monitor.fee_schedule
    with closing(sqlite3.connect(":memory:")) as old, closing(sqlite3.connect(":memory:")) as new:
        old.deserialize(blob)
        old.execute("PRAGMA trusted_schema=OFF")
        old.execute("PRAGMA query_only=ON")
        if old.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise Unverified("INVALID_DATABASE")
        initialize_portfolio(new)
        # Only the explicitly named run is imported. Never synthesize historical alerts.
        count = 0
        clock = None
        for seq, kind, body, digest in old.execute(
                "SELECT step_seq,step_kind,payload,digest FROM portfolio_checkpoint WHERE run_id=? ORDER BY step_seq",
                (run,)):
            if sha256(body.encode()).hexdigest() != digest:
                raise Unverified("DAMAGED_LEGACY_CHECKPOINT")
            raw = json.loads(body)
            if any(k in raw for k in ("fee_schedule_digest", "cash_as_of", "config_digest", "feed")):
                raise Unverified("NOT_LEGACY_FORMAT")
            if raw["fee_schedule_id"] != (schedule.profile_id if schedule else None):
                raise Unverified("FEE_PROFILE_CHANGED")
            if raw["ledger"] != "qstock_long" or raw["initial_cash"] != "25000/1":
                raise Unverified("UNEXPECTED_LEDGER")
            raw.update(feed=monitor.feed_label, fee_schedule_digest=schedule.digest if schedule else None,
                       config_digest=monitor.config_digest)
            port = Portfolio.from_dict(raw)
            if port.costs != monitor.costs or port.current_day is None:
                raise Unverified("INCOMPATIBLE_COSTS_OR_DAY")
            session = session_for(port.current_day)
            snapshot = f"{monitor.feed_label}-{port.current_day}"
            for sec, item in [*port.positions.items(), *port.reservations.items()]:
                member = monitor._member_by_sec.get(sec)
                if member is None or item.source != _source_for(snapshot, member, monitor.feed_label):
                    raise Unverified("UNVERIFIED_LEGACY_SOURCE")
            if kind == "EXECUTE_SLOT":
                clock = port.last_market_at
            elif kind == "RESERVE_SLOT":
                decisions = [r.intent.decision for r in port.reservations.values()]
                decisions.extend(row["at"] for row in port.order_log if row.get("at"))
                if not decisions:
                    raise Unverified("MISSING_LEGACY_DECISION")
                clock = max(decisions)
            elif kind == "MARK_CLOSE":
                clock = session.close + LAG
            elif kind not in {"START_SESSION", "SETTLE_BAR"}:
                raise Unverified("UNSUPPORTED_LEGACY_STEP")
            raw["cash_as_of"] = clock.isoformat() if clock else None
            port._verify_invariants()
            save_portfolio_step(new, run, seq, kind, raw)
            count += 1
        if not count:
            raise Unverified("LEGACY_RUN_NOT_FOUND")
        for table, key in (("portfolio_event", "seq"), ("portfolio_daily", "day"),
                           ("portfolio_action", "action_id")):
            query = f"SELECT * FROM {table} WHERE run_id=? ORDER BY {key}"
            if old.execute(query, (run,)).fetchall() != new.execute(query, (run,)).fetchall():
                raise Unverified("LEGACY_PROJECTION_MISMATCH")
        final = Portfolio.from_dict(restore_latest_portfolio(new, run))
        if (not final.daily or final.daily[-1]["day"] != final.current_day
                or final.unknown_mark_lock or final.unresolved_actions or final.cap_breach_unresolved
                or final.reservations or final.unsettled_credits
                or final.last_market_at != session_for(final.current_day).close
                or final.equity() != final.prev_close_equity):
            raise Unverified("UNRECONCILED_LEGACY_BOOK")
        calendar = trading_days_between(final.daily[0]["day"], final.current_day)
        if [s.start.date() for s in calendar] != [row["day"] for row in final.daily]:
            raise Unverified("LEGACY_DAY_GAP")
        new.execute("CREATE TABLE legacy_origin (run_id TEXT PRIMARY KEY, source_sha256 TEXT)")
        new.execute("INSERT INTO legacy_origin VALUES(?,?)", (run, expected_sha256))
        new.commit()
        output = new.serialize()
    # Exclusive, private output only after all projections and checks pass.
    with open(destination, "xb", opener=lambda p, flags: os.open(p, flags, 0o600)) as target:
        target.write(output)
        target.flush()
        os.fsync(target.fileno())
    return {"checkpoints": count, "held_count": len(final.positions),
            "last_day": final.current_day.isoformat(), "installed": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--feed", required=True, choices=("iex", "sip"))
    parser.add_argument("--universe-file")
    args = parser.parse_args()
    members, _ = load_universe(args.universe_file)
    monitor = EquitySwingMonitor(run_id=args.run_id, feed=args.feed, universe=members,
                                 fee_schedule=SCENARIO_US_EQUITY_REG_2026)
    print(json.dumps(migrate(args.source, args.destination, monitor, expected_sha256=args.sha256)))


if __name__ == "__main__":
    main()
