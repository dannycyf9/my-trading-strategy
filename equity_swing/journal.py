"""Atomic checkpoints for synthetic basket runs only. The caller owns the database."""
import json
from fractions import Fraction as F
from hashlib import sha256


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def initialize(db):
    if db.in_transaction:
        raise ValueError("journal needs its own connection")
    db.execute("""CREATE TABLE IF NOT EXISTS basket_checkpoint (
        run_id TEXT NOT NULL, phase INTEGER NOT NULL, payload TEXT NOT NULL,
        digest TEXT NOT NULL, PRIMARY KEY(run_id, phase))""")
    db.execute("""CREATE TABLE IF NOT EXISTS basket_event (
        run_id TEXT NOT NULL, security TEXT NOT NULL, reason TEXT NOT NULL,
        event_at TEXT NOT NULL, phase INTEGER NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL,
        UNIQUE(run_id, seq),
        PRIMARY KEY(run_id, security, reason, event_at))""")


def verify(payload, phase):
    if phase not in (1, 2) or ("marked_at" in payload) != (phase == 2):
        raise ValueError("expected opening or first-bar checkpoint")
    cash = F(payload["starting"])
    holdings = {}
    for e in payload["events"]:
        key, qty, reason = e["security"], e["qty"], e["reason"]
        if type(qty) is not int or not qty or F(e["price"]) <= 0:
            raise ValueError("invalid execution")
        if reason == "OPEN" and qty > 0 and key not in holdings:
            holdings[key] = qty
        elif phase == 2 and reason == "STOP_INTRABAR" and qty < 0 and holdings.get(key) == -qty:
            holdings[key] = 0
        else:
            raise ValueError("duplicate or unsupported fill")
        # These snapshots have zero explicit fees. Reject unsupported fee schedules.
        if F(payload["fee_per_share"]) or F(e["cash_delta"]) != -qty * F(e["price"]):
            raise ValueError("cash flow mismatch")
        cash += F(e["cash_delta"])
        if cash < 0:
            raise ValueError("negative cash")
    if cash != F(payload["cash"]):
        raise ValueError("cash mismatch")
    remaining = {k: v for k, v in holdings.items() if v}
    if remaining != {k: p["qty"] for k, p in payload["positions"].items()}:
        raise ValueError("holding mismatch")
    marks = [p["mark"] for p in payload["positions"].values()]
    if None in marks:
        if payload["equity"] is not None or not payload["locked"]:
            raise ValueError("unknown mark must lock account")
    elif cash + sum(p["qty"] * F(p["mark"]) for p in payload["positions"].values()) != F(payload["equity"]):
        raise ValueError("equity mismatch")


def restore(db, run_id, phase):
    row = db.execute("SELECT payload, digest FROM basket_checkpoint WHERE run_id=? AND phase=?",
                     (run_id, phase)).fetchone()
    if row is None:
        return None
    body, digest = row
    if sha256(body.encode()).hexdigest() != digest:
        raise ValueError("damaged checkpoint")
    payload = json.loads(body)
    verify(payload, phase)
    recorded = db.execute("""SELECT security,reason,event_at,payload FROM basket_event
                             WHERE run_id=? AND phase<=? ORDER BY seq""", (run_id, phase))
    expected = [(e["security"], e["reason"], e["at"], canonical(e)) for e in payload["events"]]
    if list(recorded) != expected:
        raise ValueError("event and checkpoint mismatch")
    return payload


def save(db, run_id, phase, payload):
    """Return False on a verified identical retry. Never replace an existing record."""
    if db.in_transaction:
        raise ValueError("journal needs its own transaction")
    body = canonical(payload)
    verify(payload, phase)
    db.execute("BEGIN IMMEDIATE")
    try:
        existing = restore(db, run_id, phase)
        if existing is not None:
            if canonical(existing) != body:
                raise ValueError("conflicting checkpoint")
            db.commit()
            return False
        previous = restore(db, run_id, 1) if phase == 2 else None
        offset = 0
        if phase == 2:
            if previous is None:
                raise ValueError("opening checkpoint missing")
            offset = len(previous["events"])
            if (payload["events"][:offset] != previous["events"]
                    or any(payload[k] != previous[k] for k in ("orders", "starting", "bps", "fee_per_share"))):
                raise ValueError("changed opening state")
        for seq, e in enumerate(payload["events"][offset:], start=offset):
            db.execute("INSERT INTO basket_event VALUES(?,?,?,?,?,?,?)",
                       (run_id, e["security"], e["reason"], e["at"], phase, seq, canonical(e)))
        db.execute("INSERT INTO basket_checkpoint VALUES(?,?,?,?)",
                   (run_id, phase, body, sha256(body.encode()).hexdigest()))
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise


# ---------------------------------------------------------------------------
# Stage 2: Full-state multi-slot, multi-day portfolio persistence & lock
# ---------------------------------------------------------------------------

import fcntl
import os
from pathlib import Path


def _parse_exact(raw):
    if raw is None:
        return None
    if isinstance(raw, int) and not isinstance(raw, bool):
        return F(raw)
    if isinstance(raw, str) and "/" in raw:
        num, den = raw.split("/", 1)
        return F(int(num), int(den))
    return F(raw)


class WriterLock:
    """Non-blocking exclusive advisory file lock preventing concurrent writers."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._fd: int | None = None

    def __enter__(self) -> "WriterLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise BlockingIOError(f"writer lock already held: {self.path}")
        self._fd = fd
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


def initialize_portfolio(db) -> None:
    """Create full-state portfolio persistence tables (separate from legacy basket tables)."""
    if db.in_transaction:
        raise ValueError("journal needs its own connection")
    db.execute("""CREATE TABLE IF NOT EXISTS portfolio_checkpoint (
        run_id TEXT NOT NULL,
        step_seq INTEGER NOT NULL,
        step_kind TEXT NOT NULL,
        payload TEXT NOT NULL,
        digest TEXT NOT NULL,
        PRIMARY KEY(run_id, step_seq)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS portfolio_event (
        run_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event_id TEXT NOT NULL,
        trade_id TEXT NOT NULL,
        security TEXT NOT NULL,
        reason TEXT NOT NULL,
        event_at TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY(run_id, seq),
        UNIQUE(run_id, event_id)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS portfolio_daily (
        run_id TEXT NOT NULL,
        day TEXT NOT NULL,
        status TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY(run_id, day)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS portfolio_action (
        run_id TEXT NOT NULL,
        action_id TEXT NOT NULL,
        security TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY(run_id, action_id)
    )""")


def verify_portfolio_payload(payload: dict) -> None:
    """Validate exact cash, holding, fee, unsettled credit, and lock invariants."""
    if payload.get("schema") != "equity-swing-portfolio-v1":
        raise ValueError("unsupported portfolio schema")
    initial_cash = _parse_exact(payload["initial_cash"])
    settled_cash = _parse_exact(payload["cash"])
    if initial_cash is None or initial_cash <= 0 or settled_cash is None or settled_cash < 0:
        raise ValueError("invalid cash balances")
    unsettled_sum = sum((_parse_exact(c["amount"]) for c in payload["unsettled_credits"]), F(0))
    if any(_parse_exact(c["amount"]) < 0 for c in payload["unsettled_credits"]):
        raise ValueError("negative unsettled credit")

    holdings: dict[str, int] = {}
    open_fee_rem: dict[str, F] = {}
    event_ids: set[str] = set()
    cash_from_events = initial_cash
    for idx, e in enumerate(payload["events"]):
        if e["seq"] != idx:
            raise ValueError("non-contiguous event seq")
        eid = e["event_id"]
        if eid in event_ids:
            raise ValueError("duplicate event_id")
        event_ids.add(eid)
        sec = e["security"]
        qty = e["qty"]
        reason = e["reason"]
        delta = _parse_exact(e["cash_delta"])
        fee = _parse_exact(e["fee"])
        alloc = _parse_exact(e["allocated_open_fee"])
        if fee < 0 or alloc < 0:
            raise ValueError("negative fee")
        if reason == "OPEN":
            if type(qty) is not int or qty <= 0 or sec in holdings:
                raise ValueError("invalid or duplicate open event")
            holdings[sec] = qty
            open_fee_rem[sec] = fee
        elif reason == "REBASE":
            ratio = _parse_exact(e["ratio"])
            if sec not in holdings or ratio is None or ratio <= 0 or (holdings[sec] * ratio) % 1 != 0:
                raise ValueError("invalid rebase event")
            holdings[sec] = int(holdings[sec] * ratio)
            if delta != 0:
                raise ValueError("rebase must have zero cash delta")
        else:
            if type(qty) is not int or qty >= 0 or holdings.get(sec, 0) < -qty:
                raise ValueError("invalid exit event")
            holdings[sec] += qty
            open_fee_rem[sec] -= alloc
            if open_fee_rem[sec] < 0:
                raise ValueError("over-allocated open fee")
            if holdings[sec] == 0:
                if open_fee_rem[sec] != 0:
                    raise ValueError("unallocated open fee on closed position")
                del holdings[sec]
                del open_fee_rem[sec]
        cash_from_events += delta
        if delta != 0 and cash_from_events < 0:
            raise ValueError("event stream went negative cash")

    if settled_cash + unsettled_sum != cash_from_events:
        raise ValueError("portfolio cash conservation mismatch")

    pos_qtys = {k: v["qty"] for k, v in payload["positions"].items()}
    if pos_qtys != holdings:
        raise ValueError("portfolio holdings mismatch")
    for sec, pos in payload["positions"].items():
        if _parse_exact(pos["open_fee_remaining"]) != open_fee_rem[sec]:
            raise ValueError("portfolio open fee mismatch")
        if pos["mark"] is None and not payload["unknown_mark_lock"]:
            raise ValueError("unknown mark must lock portfolio")


def restore_portfolio_step(db, run_id: str, step_seq: int) -> dict | None:
    row = db.execute(
        "SELECT payload, digest FROM portfolio_checkpoint WHERE run_id=? AND step_seq=?",
        (run_id, step_seq),
    ).fetchone()
    if row is None:
        return None
    body, digest = row
    if sha256(body.encode()).hexdigest() != digest:
        raise ValueError("damaged checkpoint")
    payload = json.loads(body)
    verify_portfolio_payload(payload)
    recorded = db.execute(
        "SELECT seq, event_id, trade_id, security, reason, event_at, payload "
        "FROM portfolio_event WHERE run_id=? AND seq<? ORDER BY seq",
        (run_id, len(payload["events"])),
    ).fetchall()
    expected = [
        (e["seq"], e["event_id"], e["trade_id"], e["security"], e["reason"], e["at"], canonical(e))
        for e in payload["events"]
    ]
    if recorded != expected:
        raise ValueError("portfolio event and checkpoint mismatch")
    if payload["daily"]:
        last_day = payload["daily"][-1]["day"]
        rec_daily = db.execute(
            "SELECT day, status, payload FROM portfolio_daily WHERE run_id=? AND day<=? ORDER BY day",
            (run_id, last_day),
        ).fetchall()
        exp_daily = [(d["day"], d["status"], canonical(d)) for d in payload["daily"]]
        if rec_daily != exp_daily:
            raise ValueError("portfolio daily and checkpoint mismatch")
    for aid, arec in payload["applied_actions"].items():
        rec_act = db.execute(
            "SELECT security, payload FROM portfolio_action WHERE run_id=? AND action_id=?",
            (run_id, aid),
        ).fetchone()
        if rec_act != (arec["security"], canonical(arec)):
            raise ValueError("portfolio action and checkpoint mismatch")
    return payload


def restore_latest_portfolio(db, run_id: str) -> dict | None:
    row = db.execute(
        "SELECT MAX(step_seq) FROM portfolio_checkpoint WHERE run_id=?",
        (run_id,),
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return restore_portfolio_step(db, run_id, int(row[0]))


def save_portfolio_step(db, run_id: str, step_seq: int, step_kind: str, payload: dict) -> bool:
    """Atomically persist one portfolio checkpoint, events, daily rows, and actions.

    Returns False on an identical verified retry. Raises on conflicts or corruption.
    """
    if db.in_transaction:
        raise ValueError("journal needs its own transaction")
    if payload.get("run_id") != run_id or payload.get("step_seq") != step_seq:
        raise ValueError("checkpoint identity mismatch")
    body = canonical(payload)
    verify_portfolio_payload(payload)
    db.execute("BEGIN IMMEDIATE")
    try:
        existing = restore_portfolio_step(db, run_id, step_seq)
        if existing is not None:
            if canonical(existing) != body:
                raise ValueError("conflicting checkpoint")
            db.commit()
            return False

        prior_row = db.execute(
            "SELECT MAX(step_seq) FROM portfolio_checkpoint WHERE run_id=? AND step_seq<?",
            (run_id, step_seq),
        ).fetchone()
        offset = 0
        if prior_row is not None and prior_row[0] is not None:
            prior = restore_portfolio_step(db, run_id, int(prior_row[0]))
            offset = len(prior["events"])
            if (
                payload["events"][:offset] != prior["events"]
                or any(
                    payload.get(k) != prior.get(k)
                    for k in ("initial_cash", "bps", "fee_per_share", "ledger", "run_id", "fee_schedule_id")
                )
            ):
                raise ValueError("mutated prior portfolio state")

        for e in payload["events"][offset:]:
            db.execute(
                "INSERT INTO portfolio_event VALUES(?,?,?,?,?,?,?,?)",
                (run_id, e["seq"], e["event_id"], e["trade_id"], e["security"], e["reason"], e["at"], canonical(e)),
            )
        for d in payload["daily"]:
            new_body = canonical(d)
            old_row = db.execute(
                "SELECT status, payload FROM portfolio_daily WHERE run_id=? AND day=?",
                (run_id, d["day"]),
            ).fetchone()
            if old_row is None:
                db.execute(
                    "INSERT INTO portfolio_daily VALUES(?,?,?,?)",
                    (run_id, d["day"], d["status"], new_body),
                )
            elif old_row != (d["status"], new_body):
                # Only UNKNOWN_MARK -> RECONCILED_MARKED is permitted on an existing daily row.
                if old_row[0] == "UNKNOWN_MARK" and d["status"] == "RECONCILED_MARKED":
                    db.execute(
                        "UPDATE portfolio_daily SET status=?, payload=? WHERE run_id=? AND day=?",
                        (d["status"], new_body, run_id, d["day"]),
                    )
                else:
                    raise ValueError(f"mutated prior daily row: {d['day']}")
        for aid, arec in payload["applied_actions"].items():
            db.execute(
                "INSERT OR IGNORE INTO portfolio_action VALUES(?,?,?,?)",
                (run_id, aid, arec["security"], canonical(arec)),
            )
        db.execute(
            "INSERT INTO portfolio_checkpoint VALUES(?,?,?,?,?)",
            (run_id, step_seq, step_kind, body, sha256(body.encode()).hexdigest()),
        )
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise
