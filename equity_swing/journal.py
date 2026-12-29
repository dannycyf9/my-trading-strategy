"""Atomic checkpoints for synthetic basket runs only. The caller owns the database."""
import json
from datetime import datetime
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
    db.execute("""CREATE TABLE IF NOT EXISTS portfolio_outbox (
        run_id TEXT NOT NULL, mode TEXT NOT NULL, event_key TEXT NOT NULL,
        payload TEXT NOT NULL, expires TEXT,
        PRIMARY KEY(run_id, mode, event_key)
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

    credits = {c["credit_id"]: c for c in payload["unsettled_credits"]}
    if len(credits) != len(payload["unsettled_credits"]):
        raise ValueError("duplicate credit")
    cutoff = datetime.fromisoformat(payload["cash_as_of"]) if payload.get("cash_as_of") else None
    from .data import ET
    from .engine import ATTRIBUTION, make_trade_id
    from .execution import Costs, cents
    from .fees import resolve_fee_schedule

    schedule = resolve_fee_schedule(payload.get("fee_schedule_id"))
    if payload.get("fee_schedule_digest") != (schedule.digest if schedule else None):
        raise ValueError("fee schedule digest mismatch")
    costs = Costs(payload["bps"], _parse_exact(payload["fee_per_share"]))
    trade_ids = {}
    closed = {}
    bases = {}
    net_by_trade = {}
    legs = {}
    actions = set()
    holdings: dict[str, int] = {}
    open_fee_rem: dict[str, F] = {}
    event_ids: set[str] = set()
    daily_totals = {}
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
        price = _parse_exact(e["price"])
        if type(qty) is not int or price <= 0 or delta != -qty * price - fee:
            raise ValueError("invalid event cash delta")
        at = datetime.fromisoformat(e["at"])
        available = datetime.fromisoformat(e["available_at"])
        if available < at or at.tzinfo is None:
            raise ValueError("invalid event clock")
        tid = e["trade_id"]
        if reason == "OPEN":
            if tid != make_trade_id(payload["run_id"], payload["ledger"], sec, at) or tid in legs:
                raise ValueError("trade identity mismatch")
            trade_ids[sec] = tid
            net_by_trade[tid] = F(0)
            bases[sec] = price
        if tid != trade_ids.get(sec):
            raise ValueError("trade leg identity mismatch")
        legs[tid] = legs.get(tid, 0) + 1
        if eid != f"{tid}#{legs[tid]}":
            raise ValueError("trade leg sequence mismatch")
        expected_fee = costs.fee(abs(qty))
        if schedule and qty:
            expected_fee += schedule.calculate(at.astimezone(ET).date(), "BUY" if qty > 0 else "SELL", abs(qty), price)
        if fee != expected_fee:
            raise ValueError("event fee mismatch")
        if qty < 0:
            credit = credits.pop(eid + ":credit", None)
            if credit is None:
                if cutoff is None or available > cutoff:
                    raise ValueError("premature settlement")
            elif (credit["security"] != sec or credit["reason"] != reason
                  or _parse_exact(credit["amount"]) != delta or credit["available_at"] != e["available_at"]
                  or (cutoff and available < cutoff)):
                raise ValueError("invalid credit")
        if fee < 0 or alloc < 0:
            raise ValueError("negative fee")
        if reason == "OPEN":
            if type(qty) is not int or qty <= 0 or sec in holdings:
                raise ValueError("invalid or duplicate open event")
            holdings[sec] = qty
            open_fee_rem[sec] = fee
        elif reason == "REBASE":
            aid = e["action_id"]
            action = payload["applied_actions"].get(aid)
            if (not action or aid in actions or action["security"] != sec or action["action_id"] != aid
                    or action["ratio"] != e["ratio"] or qty != 0):
                raise ValueError("invalid action")
            actions.add(aid)
            ratio = _parse_exact(e["ratio"])
            if sec not in holdings or ratio is None or ratio <= 0 or (holdings[sec] * ratio) % 1 != 0:
                raise ValueError("invalid rebase event")
            holdings[sec] = int(holdings[sec] * ratio)
            bases[sec] /= ratio
            if price != bases[sec]:
                raise ValueError("rebase price mismatch")
            if delta != 0:
                raise ValueError("rebase must have zero cash delta")
        else:
            if type(qty) is not int or qty >= 0 or holdings.get(sec, 0) < -qty:
                raise ValueError("invalid exit event")
            expected_alloc = (open_fee_rem[sec] if holdings[sec] == -qty
                              else cents(open_fee_rem[sec] * -qty / holdings[sec]))
            gross = (price - bases[sec]) * -qty
            if alloc != expected_alloc or _parse_exact(e["gross_pnl"]) != gross or _parse_exact(e["net_pnl"]) != gross - fee - alloc:
                raise ValueError("exit allocation mismatch")
            net_by_trade[tid] += gross - fee - alloc
            holdings[sec] += qty
            open_fee_rem[sec] -= alloc
            if open_fee_rem[sec] < 0:
                raise ValueError("over-allocated open fee")
            if holdings[sec] == 0:
                if open_fee_rem[sec] != 0:
                    raise ValueError("unallocated open fee on closed position")
                closed[tid] = net_by_trade[tid]
                del trade_ids[sec]
                del holdings[sec]
                del open_fee_rem[sec]
        if qty >= 0 and (alloc or _parse_exact(e["gross_pnl"]) or _parse_exact(e["net_pnl"])):
            raise ValueError("unexpected realized amount")
        day = at.astimezone(ET).date().isoformat()
        gross_day, fees_day = daily_totals.get(day, (F(0), F(0)))
        daily_totals[day] = (gross_day + _parse_exact(e["gross_pnl"]), fees_day + fee)
        if e["remaining"] != holdings.get(sec, 0):
            raise ValueError("event remainder mismatch")
        cash_from_events += delta
        if delta != 0 and cash_from_events < 0:
            raise ValueError("event stream went negative cash")

    opening = initial_cash
    prior_day = None
    prior_floating = F(0)
    for i, row in enumerate(payload["daily"]):
        if ((prior_day is not None and row["day"] <= prior_day)
                or _parse_exact(row["prev_close_equity"]) != opening):
            raise ValueError("mutated prior daily row or discontinuous balance")
        prior_day = row["day"]
        if row["status"] == "UNKNOWN_MARK":
            if (i + 1 != len(payload["daily"]) or not payload["unknown_mark_lock"]
                    or any(row[k] is not None for k in ("delta", "equity", "mv", "ret_fixed_base"))):
                raise ValueError("unlocked or incomplete unknown mark")
            break
        equity = sum((_parse_exact(row[k]) for k in ("cash", "unsettled", "mv")), F(0))
        if (equity != _parse_exact(row["equity"]) or equity - opening != _parse_exact(row["delta"])
                or (equity - opening) / initial_cash != _parse_exact(row["ret_fixed_base"])):
            raise ValueError("mutated prior daily row or invalid daily accounting")
        gross, fees = daily_totals.get(row["day"], (F(0), F(0)))
        change = equity - opening - gross + fees
        prior_floating += change
        if any(key in row for key in ATTRIBUTION):
            expected = (gross, change, prior_floating, fees, F(0), F(0),
                        (equity - opening) / opening if opening > 0 else None)
            if tuple(_parse_exact(row[k]) for k in ATTRIBUTION) != expected:
                raise ValueError("daily attribution mismatch")
        opening = equity
    if _parse_exact(payload["prev_close_equity"]) != opening:
        raise ValueError("missing prior daily row or invalid previous equity")
    if credits or actions != set(payload["applied_actions"]):
        raise ValueError("orphan credit or action")
    if settled_cash + unsettled_sum != cash_from_events:
        raise ValueError("portfolio cash conservation mismatch")

    if (legs != payload["leg_counters"] or len(closed) != len(payload["closed_positions"])
            or closed != {c["trade_id"]: _parse_exact(c["realized_net"]) for c in payload["closed_positions"]}):
        raise ValueError("trade summary mismatch")
    pos_qtys = {k: v["qty"] for k, v in payload["positions"].items()}
    if pos_qtys != holdings:
        raise ValueError("portfolio holdings mismatch")
    for sec, pos in payload["positions"].items():
        if (pos["trade_id"] != trade_ids[sec] or _parse_exact(pos["basis"]) != bases[sec]
                or _parse_exact(pos["realized_net"]) != net_by_trade[trade_ids[sec]]):
            raise ValueError("position basis or realized mismatch")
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
    if payload["run_id"] != run_id or payload["step_seq"] != step_seq:
        raise ValueError("checkpoint identity mismatch")
    verify_portfolio_payload(payload)
    latest = not db.execute(
        "SELECT 1 FROM portfolio_checkpoint WHERE run_id=? AND step_seq>? LIMIT 1",
        (run_id, step_seq),
    ).fetchone()
    if latest:
        for table, key in (("portfolio_event", "events"), ("portfolio_daily", "daily"),
                           ("portfolio_action", "applied_actions")):
            count, = db.execute(f"SELECT COUNT(*) FROM {table} WHERE run_id=?", (run_id,)).fetchone()
            if count != len(payload[key]):
                raise ValueError(f"{table} and checkpoint count mismatch")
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
        if (not latest and rec_daily and exp_daily[-1][1] == "UNKNOWN_MARK"
                and rec_daily[-1][:2] == (last_day, "RECONCILED_MARKED")):
            # Daily projection is mutable only for reconciliation. Original is in the digest.
            rec_daily[-1] = exp_daily[-1]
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


def save_portfolio_step(db, run_id: str, step_seq: int, step_kind: str, payload: dict, *, outbox=()) -> bool:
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
            kind, = db.execute("SELECT step_kind FROM portfolio_checkpoint WHERE run_id=? AND step_seq=?",
                               (run_id, step_seq)).fetchone()
            if kind != step_kind or canonical(existing) != body:
                raise ValueError("conflicting checkpoint")
            db.commit()
            return False

        prior_row = db.execute(
            "SELECT MAX(step_seq) FROM portfolio_checkpoint WHERE run_id=?",
            (run_id,),
        ).fetchone()
        offset = 0
        if prior_row is not None and prior_row[0] is not None:
            if prior_row[0] >= step_seq:
                raise ValueError("non-monotonic checkpoint")
            prior = restore_portfolio_step(db, run_id, int(prior_row[0]))
            for i, old in enumerate(prior["daily"]):
                if i >= len(payload["daily"]):
                    raise ValueError("missing prior daily row")
                new = payload["daily"][i]
                if old != new and not (
                    i == len(prior["daily"]) - 1 and old["status"] == "UNKNOWN_MARK"
                    and new["status"] == "RECONCILED_MARKED" and old["day"] == new["day"]
                    and all(old[k] == new[k] for k in ("prev_close_equity", "cash", "unsettled"))
                ):
                    raise ValueError("mutated prior daily row")
            for aid, old in prior["applied_actions"].items():
                if payload["applied_actions"].get(aid) != old:
                    raise ValueError("mutated prior action")
            for clock in ("cash_as_of", "last_market_at", "last_visible_at"):
                if prior.get(clock) and (not payload.get(clock) or
                        datetime.fromisoformat(payload[clock]) < datetime.fromisoformat(prior[clock])):
                    raise ValueError("checkpoint clock regression")
            offset = len(prior["events"])
            if (
                payload["events"][:offset] != prior["events"]
                or any(
                    payload.get(k) != prior.get(k)
                    for k in ("initial_cash", "bps", "fee_per_share", "ledger", "run_id", "fee_schedule_id", "fee_schedule_digest", "feed", "config_digest")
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
        for mode, key, message, expires in outbox:
            db.execute("INSERT INTO portfolio_outbox VALUES(?,?,?,?,?)",
                       (run_id, mode, key, canonical(message), expires))
        restore_portfolio_step(db, run_id, step_seq)
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise
