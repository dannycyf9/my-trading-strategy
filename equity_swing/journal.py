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
