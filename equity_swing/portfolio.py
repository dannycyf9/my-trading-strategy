"""One morning BO auction with a shared cash balance and causal stop settlement."""
from dataclasses import dataclass
from datetime import datetime
from fractions import Fraction as F

from .data import LAG, STEP
from .execution import Costs, size
from .snapshot import Source, Unverified, aware


@dataclass(frozen=True)
class Print:
    source: Source
    at: datetime
    price: F


def priority(selection, key):
    intent = selection["signals"][key]
    if getattr(intent, "setup", "BREAKOUT") == "EP":
        return 0, -intent.open_vol_ratio, -intent.gap_pct, key
    rank = min(selection["ranks"][key])
    return 1, F(rank, selection["population"]), -intent.pace, key


def reserve(selection, costs, cash):
    """Do not inspect future opening prints or any same-slot sale proceeds."""
    orders = []
    balance = cash
    signals = selection["signals"]
    if selection["regime"] not in {"RISK_ON", "RISK_OFF"}:
        raise Unverified("UNKNOWN_REGIME")
    if selection["regime"] == "RISK_OFF":
        return []
    if len({(i.decision, i.slot) for i in signals.values()}) > 1:
        raise Unverified("DIFFERENT_AUCTIONS")
    for key in sorted(signals, key=lambda k: priority(selection, k)):
        intent = signals[key]
        if not LAG <= intent.slot - intent.decision <= STEP - LAG:
            raise Unverified("BAD_TIME")
        qty = size(intent, intent.ref, costs, cash, balance)
        amount = qty * costs.fill(intent.ref, buy=True) + costs.fee(qty)
        balance -= amount
        orders.append(dict(security=key, reserved=qty, amount=amount))
    return orders


def auction(selection, costs: Costs, prints, histories, *, cash=F(25000)):
    """Synthetic flat start. Each reservation survives until that ticket is processed."""
    if type(cash) not in (F, int) or not 0 < cash <= 25000:
        raise ValueError("invalid synthetic balance")
    starting = F(cash)
    orders = reserve(selection, costs, starting)
    future = sum(o["amount"] for o in orders)
    records = {h.member.security: h for h in histories}
    if len(records) != len(histories):
        raise Unverified("AMBIGUOUS_SECURITY")
    positions, events = {}, []
    gross = F(0)
    for order in orders:
        key = order["security"]
        intent = selection["signals"][key]
        future -= order["amount"]
        opening = prints.get(key)
        if not order["reserved"]:
            order["status"] = "NO_RESERVATION"
            continue
        history = records.get(key)
        if (not history or history.profile_source != selection["sources"][key]
                or any(intent.decision < aware(a.known) <= intent.slot
                       and a.effective <= intent.slot.date() for a in history.actions)):
            order["status"] = "UNVERIFIED_ACTIONS"
            continue
        if (not opening or opening.source != selection["sources"][key]
                or opening.at != intent.slot or type(opening.price) not in (F, int)
                or opening.price <= 0):
            order["status"] = "UNVERIFIED_OPEN"
            continue
        budget = min(F(25000), cash + gross)
        free = min(cash, budget - gross) - future
        qty = size(intent, opening.price, costs, budget, free, order["reserved"])
        fill = costs.fill(opening.price, buy=True)
        while qty:
            debit = fill * qty + costs.fee(qty)
            equity = cash - debit + gross + qty * opening.price
            if equity - starting > -750 and cash - debit >= future:
                break
            qty -= 1
        if not qty:
            order["status"] = "REJECTED_AT_OPEN"
            continue
        cash -= debit
        gross += qty * opening.price
        order["status"] = "FILLED"
        events.append(dict(security=key, at=opening.at, qty=qty, price=fill,
                           cash_delta=-debit, reason="OPEN"))
        positions[key] = dict(qty=qty, stop=intent.stop, mark=opening.price)
    if cash < 0 or starting + sum(e["cash_delta"] for e in events) != cash:
        raise ArithmeticError("auction cash mismatch")
    return dict(bps=costs.bps, fee_per_share=costs.fee_per_share, starting=starting,
                orders=orders, positions=positions,
                events=events, cash=cash, equity=cash + gross, locked=False)


def settle_first_bar(run, selection, costs, tapes, as_of):
    """Returns a new snapshot. Intrabar proceeds stay unavailable through the next open."""
    if (run["bps"] != costs.bps or run["fee_per_share"] != costs.fee_per_share
            or "marked_at" in run):
        raise ValueError("wrong profile or already settled")
    result = {**run, "positions": {}, "events": list(run["events"]), "marked_at": as_of}
    cash = run["cash"]
    for key, position in sorted(run["positions"].items()):
        intent = selection["signals"][key]
        if aware(as_of) != intent.slot + STEP + LAG:
            raise Unverified("BAR_NOT_AVAILABLE")
        expected = selection["sources"][key]
        # Only the execution bar is needed here. Its opening print is immutable.
        versions = {}
        for row in tapes.get(key, ()):
            if aware(row.seen) > as_of or row.start != intent.slot:
                continue
            if (row.source != expected or row.seen < as_of
                    or versions.setdefault(row.seen, row.bar) != row.bar):
                raise Unverified("CONFLICTING_EXECUTION_BAR")
        bar = versions.get(as_of)
        if bar is None or bar.o != position["mark"]:
            result["locked"] = True
            result["positions"][key] = {**position, "mark": None}
            continue
        if bar.l <= position["stop"]:
            qty = position["qty"]
            fill = costs.fill(position["stop"])
            credit = qty * fill - costs.fee(qty)
            cash += credit
            result["events"].append(dict(security=key, at=as_of, qty=-qty, price=fill,
                                         cash_delta=credit, reason="STOP_INTRABAR"))
        else:
            result["positions"][key] = {**position, "mark": bar.c}
    result["cash"] = cash
    if cash != run["starting"] + sum(e["cash_delta"] for e in result["events"]):
        raise ArithmeticError("settlement cash mismatch")
    result["equity"] = None
    if not result["locked"]:
        result["equity"] = cash + sum(p["mark"] * p["qty"] for p in result["positions"].values())
        result["locked"] = result["equity"] - run["starting"] <= -750
    return result
