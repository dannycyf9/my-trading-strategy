"""Single-position, in-memory arithmetic for isolated synthetic replays."""
from dataclasses import dataclass, field
from datetime import datetime
from fractions import Fraction as F

from .data import Bar, LAG, STEP, Session
from .strategy import Intent


def cents(amount):
    return F((amount * 100 + F(1, 2)) // 1, 100)


@dataclass(frozen=True)
class Costs:
    bps: int
    fee_per_share: F = F(0)

    def __post_init__(self):
        if (type(self.bps) is not int or self.bps not in (0, 5, 15)
                or type(self.fee_per_share) not in (F, int) or self.fee_per_share < 0):
            raise ValueError("unsupported synthetic costs")

    def fill(self, price, buy=False):
        return price * (1 + F(self.bps if buy else -self.bps, 10000))

    def fee(self, qty):
        return cents(qty * self.fee_per_share)


def size(intent, ref, costs, budget, cash, reserved=None):
    if type(ref) not in (F, int) or ref <= 0:
        return 0
    entry = costs.fill(ref, buy=True)
    stop_dist_max = getattr(intent, "stop_dist_max_adr", F(1))
    risk_pct = getattr(intent, "risk_pct", F(3, 400))
    if (budget <= 0 or cash <= 0 or not 0 < entry - intent.stop <= stop_dist_max * intent.adr * entry
            or ref <= intent.stop):
        return 0
    capacity = min(F(25000), budget)
    loss = entry - costs.fill(intent.stop)
    high = min((capacity / 5) // entry, cash // entry)
    if reserved is not None:
        high = min(high, reserved)
    # Fees round per fill, so do not approximate by a fixed per-share loss.
    low = 0
    while low < high:
        q = (low + high + 1) // 2
        fee = costs.fee(q)
        after = budget - fee - q * (entry - ref)
        if (q * loss + 2 * fee <= capacity * risk_pct
                and q * entry + fee <= cash and q * ref <= after):
            low = q
        else:
            high = q - 1
    return low


@dataclass
class Book:
    costs: Costs
    cash: F = F(25000)
    qty: int = 0
    basis: F = F(0)
    stop: F = F(0)
    open_fee: F = F(0)
    realized: F = F(0)
    previous: F = F(25000)
    pending: str = ""
    locked: bool = False
    events: list = field(default_factory=list)
    daily: list = field(default_factory=list)
    actions: dict = field(default_factory=dict)

    def enter(self, intent: Intent, at, ref):
        if (self.locked or self.events or at != intent.slot or at <= intent.decision
                or at - intent.decision > STEP - LAG):
            return False
        reserve = size(intent, intent.ref, self.costs, self.previous, self.cash)
        qty = size(intent, ref, self.costs, self.previous, self.cash, reserve)
        if not qty:
            return False
        entry = self.costs.fill(ref, buy=True)
        fee = self.costs.fee(qty)
        change = -qty * entry - fee
        if self.cash + change + qty * ref - self.previous <= -750:
            return False
        self.cash += change
        self.qty, self.basis, self.stop, self.open_fee = qty, entry, intent.stop, fee
        self.events.append(dict(at=at, reason="OPEN", qty=qty, price=entry, fee=fee,
                                cash_delta=change, remaining=qty))
        return True

    def rebase(self, at, action_id, ratio):
        """Only exact integer-share synthetic splits. No fractional cash assumptions."""
        if action_id in self.actions:
            if self.actions[action_id] != (at, ratio):
                self.locked = True
                raise ValueError("conflicting action")
            return
        if (type(ratio) not in (F, int) or ratio <= 0 or not self.qty
                or (self.qty * ratio) % 1 or at < self.events[-1]["at"]):
            self.locked = True
            raise ValueError("unresolved action")
        self.actions[action_id] = (at, ratio)
        self.qty = int(self.qty * ratio)
        self.basis = F(self.basis, ratio)
        self.stop = F(self.stop, ratio)
        self.events.append(dict(at=at, reason="REBASE", action_id=action_id,
                                ratio=ratio, cash_delta=0, remaining=self.qty))

    def sell(self, at, qty, ref, reason):
        if (type(qty) is not int or not 0 < qty <= self.qty or ref <= 0
                or at < self.events[-1]["at"]):
            raise ValueError("invalid exit")
        price = self.costs.fill(ref)
        fee = self.costs.fee(qty)
        allocated = self.open_fee if qty == self.qty else cents(self.open_fee * qty / self.qty)
        net = (price - self.basis) * qty - fee - allocated
        change = price * qty - fee
        self.cash += change
        self.realized += net
        self.open_fee -= allocated
        self.qty -= qty
        self.pending = ""
        self.events.append(dict(at=at, reason=reason, qty=-qty, price=price, fee=fee,
                                allocated_open_fee=allocated, net=net, cash_delta=change,
                                remaining=self.qty))

    def opening(self, at, ref):
        if not self.qty:
            return
        if type(ref) not in (F, int) or ref <= 0:
            self.locked = True
            raise ValueError("invalid opening price")
        if ref <= self.stop:
            reason = "STOP_GAP_AND_SMA10" if self.pending == "EXIT" else "STOP_GAP"
            self.sell(at, self.qty, ref, reason)
        elif self.pending == "EXIT":
            self.sell(at, self.qty, ref, "SMA10")
        elif self.pending == "SCALE":
            self.pending = ""
            if self.qty >= 2:
                self.sell(at, self.qty // 2, ref, "DAY3")
                self.stop = max(self.stop, self.basis)
                if ref <= self.stop:
                    self.sell(at, self.qty, ref, "NEW_STOP_MARKETABLE")

    def protect(self, start: datetime, bar: Bar):
        if not self.qty:
            return
        if bar.o <= self.stop:
            self.sell(start, self.qty, bar.o, "STOP_GAP")
        elif bar.l <= self.stop:
            # Exact intrabar time is unknown. Recognize proceeds only at publication.
            self.sell(start + STEP + LAG, self.qty, self.stop, "STOP_INTRABAR")
            self.events[-1]["trigger_interval_start"] = start

    def mark(self, session: Session, close, sma10=None):
        if self.daily and session.start.date() <= self.daily[-1]["day"]:
            raise ValueError("duplicate or reversed session")
        day = session.start.date()
        if self.qty and (close is None or close <= 0 or sma10 is None):
            self.locked = True
            self.daily.append(dict(day=day, status="UNKNOWN_MARK", equity=None,
                                   cash=self.cash, qty=self.qty, delta=None))
            return
        if self.daily and self.daily[-1]["equity"] is None:
            raise ValueError("missing prior mark, reconcile before continuing")
        mv = self.qty * close if self.qty else F(0)
        equity = self.cash + mv
        if (self.cash != 25000 + sum(e["cash_delta"] for e in self.events)
                or equity != 25000 + self.realized + mv - self.qty * self.basis - self.open_fee):
            raise ArithmeticError("cash or P&L mismatch")
        delta = equity - self.previous
        self.previous = equity
        breach = bool(self.qty and (equity <= 0 or 10 * mv > 3 * equity))
        self.locked = self.locked or delta <= -750 or breach
        self.daily.append(dict(day=day, status="CAP_BREACH_UNRESOLVED" if breach else "MARKED",
                               cash=self.cash, qty=self.qty, mv=mv, equity=equity, delta=delta))
        if self.qty:
            liquid = (self.costs.fill(close) - self.basis) * self.qty
            liquid -= self.open_fee + self.costs.fee(self.qty)
            if close < sma10:
                self.pending = "EXIT"
            elif len(self.daily) == 4 and self.qty >= 2 and liquid > 0:
                self.pending = "SCALE"

    def position(self):
        status = "CLOSED" if not self.qty else "OPEN"
        if self.qty and any(event.get("qty", 0) < 0 for event in self.events):
            status = "PARTIAL_SCALED"
        return dict(status=status,
                    remaining=self.qty, realized=self.realized, open_fee=self.open_fee)
