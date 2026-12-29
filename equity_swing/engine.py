"""Continuous multi-stock, multi-slot, multi-day synthetic BREAKOUT portfolio engine.

Enforces V2.1 causal cash settlement, exact Fraction accounting, cross-day MTM,
daily loss lock, persistent unknown-mark lock, late-day overnight cap trim,
atomic corporate-action rebasing, and lossless checkpoint serialization.

Research & synthetic verification only; never connects to any broker or API.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
import json
from copy import deepcopy
from .calendar import trading_days_between
from uuid import NAMESPACE_URL, uuid5

from .data import ET, LAG, STEP, Session
from .execution import Costs, cents, size
from .portfolio import Print, priority
from .snapshot import History, Revision, Split, Unverified, aware
from .strategy import Intent

ATTRIBUTION = ("realized_gross", "unrealized_change", "unrealized_gross", "paid_fees",
               "borrow", "cash_actions", "ret_compound")
MAX_CAPITAL = F(25000)
DAILY_LOSS_LIMIT = F(-750)
MARK_MAX_AGE = timedelta(seconds=305)
ENTRY_TTL = timedelta(seconds=300)
CAP_BREACH_RATIO = F(3, 10)      # 30%
CAP_TRIM_TARGET = F(28, 100)     # 28%
CAP_CHECK_LEAD = timedelta(minutes=15)


def _enc_f(value: F | int | None) -> str | None:
    if value is None:
        return None
    frac = F(value)
    return f"{frac.numerator}/{frac.denominator}"


def _dec_f(raw: str | int | None) -> F | None:
    if raw is None:
        return None
    if isinstance(raw, int) and not isinstance(raw, bool):
        return F(raw)
    if isinstance(raw, str):
        if "/" in raw:
            num, den = raw.split("/", 1)
            return F(int(num), int(den))
        return F(raw)
    raise ValueError(f"invalid exact rational: {raw!r}")


def _enc_dt(dt: datetime | None) -> str | None:
    return None if dt is None else aware(dt).isoformat()


def _dec_dt(raw: str | None) -> datetime | None:
    return None if raw is None else aware(datetime.fromisoformat(raw))


def _enc_src(src) -> dict:
    return {
        "snapshot": src.snapshot,
        "security": src.security,
        "symbol": src.symbol,
        "frame": src.frame,
        "feed": src.feed,
        "session": src.session,
        "filtering": src.filtering,
        "basis": src.basis,
        "factors": src.factors,
    }


def _dec_src(d: dict):
    from .snapshot import Source
    return Source(**d)


def make_trade_id(run_id: str, ledger: str, security: str, opened_at: datetime) -> str:
    seed = f"{run_id}|{ledger}|{security}|{aware(opened_at).isoformat()}"
    return f"qstock:{str(uuid5(NAMESPACE_URL, seed)).lower()}"


def _enc_intent(intent: Intent) -> dict:
    return {
        "decision": _enc_dt(intent.decision),
        "slot": _enc_dt(intent.slot),
        "ref": _enc_f(intent.ref),
        "stop": _enc_f(intent.stop),
        "adr": _enc_f(intent.adr),
        "pivot": _enc_f(intent.pivot),
        "pace": _enc_f(intent.pace),
        "lengths": list(intent.lengths),
        "setup": intent.setup,
        "risk_pct": _enc_f(intent.risk_pct),
        "stop_dist_max_adr": _enc_f(intent.stop_dist_max_adr),
        "exit_sma_len": intent.exit_sma_len,
        "gap_pct": _enc_f(intent.gap_pct),
        "open_vol_ratio": _enc_f(intent.open_vol_ratio),
        "tags": list(intent.tags),
        "news_status": intent.news_status,
        "news_headlines": list(intent.news_headlines),
    }


def _dec_intent(d: dict) -> Intent:
    return Intent(
        decision=_dec_dt(d["decision"]),
        slot=_dec_dt(d["slot"]),
        ref=_dec_f(d["ref"]),
        stop=_dec_f(d["stop"]),
        adr=_dec_f(d["adr"]),
        pivot=_dec_f(d["pivot"]),
        pace=_dec_f(d["pace"]),
        lengths=tuple(d["lengths"]),
        setup=d.get("setup", "BREAKOUT"),
        risk_pct=_dec_f(d.get("risk_pct")) if d.get("risk_pct") is not None else F(3, 400),
        stop_dist_max_adr=_dec_f(d.get("stop_dist_max_adr")) if d.get("stop_dist_max_adr") is not None else F(1),
        exit_sma_len=d.get("exit_sma_len", 10),
        gap_pct=_dec_f(d.get("gap_pct")) if d.get("gap_pct") is not None else F(0),
        open_vol_ratio=_dec_f(d.get("open_vol_ratio")) if d.get("open_vol_ratio") is not None else F(0),
        tags=tuple(d.get("tags", ("BREAKOUT",))),
        news_status=d.get("news_status", "NA"),
        news_headlines=tuple(d.get("news_headlines", ())),
    )


def _min_trim_qty(qty: int, ref: F, equity_before: F, costs: Costs) -> int:
    """Smallest positive integer q such that post-sell mv <= 28% * post-sell equity.

    Returns 0 if current exposure is already <= 28% of equity_before.
    """
    if qty <= 0 or ref <= 0:
        return 0
    if equity_before <= 0:
        return qty
    mv = qty * ref
    if mv * 100 <= equity_before * 28:
        return 0
    fill = costs.fill(ref, buy=False)
    for q in range(1, qty + 1):
        post_mv = (qty - q) * ref
        post_eq = equity_before - q * (ref - fill) - costs.fee(q)
        if post_eq > 0 and post_mv * 100 <= post_eq * 28:
            return q
    return qty


@dataclass
class Position:
    trade_id: str
    security: str
    source: object
    opened_at: datetime
    opened_day: date
    initial_qty: int
    qty: int
    basis: F
    stop: F
    open_fee_total: F
    open_fee_remaining: F
    realized_net: F = F(0)
    mark: F | None = None
    mark_at: datetime | None = None
    hold_days: int = 0
    day3_checked: bool = False
    scaled: bool = False
    pending_action: str = ""  # "", "EXIT_SMA10", "EXIT_SMA20", "SCALE_DAY3"
    pending_cap_trim: bool = False
    cap_trim_earliest_slot: datetime | None = None
    exit_qty_total: int = 0
    exit_notional_total: F = F(0)
    total_exit_fees: F = F(0)
    setup: str = "BREAKOUT"
    tags: tuple[str, ...] = ("BREAKOUT",)
    exit_sma_len: int = 10

    def to_dict(self) -> dict:
        return {
            "trade_id": self.trade_id,
            "security": self.security,
            "source": _enc_src(self.source),
            "opened_at": _enc_dt(self.opened_at),
            "opened_day": self.opened_day.isoformat(),
            "initial_qty": self.initial_qty,
            "qty": self.qty,
            "basis": _enc_f(self.basis),
            "stop": _enc_f(self.stop),
            "open_fee_total": _enc_f(self.open_fee_total),
            "open_fee_remaining": _enc_f(self.open_fee_remaining),
            "realized_net": _enc_f(self.realized_net),
            "mark": _enc_f(self.mark),
            "mark_at": _enc_dt(self.mark_at),
            "hold_days": self.hold_days,
            "day3_checked": self.day3_checked,
            "scaled": self.scaled,
            "pending_action": self.pending_action,
            "pending_cap_trim": self.pending_cap_trim,
            "cap_trim_earliest_slot": _enc_dt(self.cap_trim_earliest_slot),
            "exit_qty_total": self.exit_qty_total,
            "exit_notional_total": _enc_f(self.exit_notional_total),
            "total_exit_fees": _enc_f(self.total_exit_fees),
            "setup": self.setup,
            "tags": list(self.tags),
            "exit_sma_len": self.exit_sma_len,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Position":
        return cls(
            trade_id=d["trade_id"],
            security=d["security"],
            source=_dec_src(d["source"]),
            opened_at=_dec_dt(d["opened_at"]),
            opened_day=date.fromisoformat(d["opened_day"]),
            initial_qty=d["initial_qty"],
            qty=d["qty"],
            basis=_dec_f(d["basis"]),
            stop=_dec_f(d["stop"]),
            open_fee_total=_dec_f(d["open_fee_total"]),
            open_fee_remaining=_dec_f(d["open_fee_remaining"]),
            realized_net=_dec_f(d["realized_net"]),
            mark=_dec_f(d["mark"]),
            mark_at=_dec_dt(d["mark_at"]),
            hold_days=d["hold_days"],
            day3_checked=d["day3_checked"],
            scaled=d["scaled"],
            pending_action=d["pending_action"],
            pending_cap_trim=d["pending_cap_trim"],
            cap_trim_earliest_slot=_dec_dt(d.get("cap_trim_earliest_slot")),
            exit_qty_total=d["exit_qty_total"],
            exit_notional_total=_dec_f(d["exit_notional_total"]),
            total_exit_fees=_dec_f(d["total_exit_fees"]),
            setup=d.get("setup", "BREAKOUT"),
            tags=tuple(d.get("tags", ("BREAKOUT",))),
            exit_sma_len=d.get("exit_sma_len", 10),
        )


@dataclass(frozen=True)
class UnsettledCredit:
    credit_id: str
    security: str
    amount: F
    available_at: datetime
    reason: str

    def to_dict(self) -> dict:
        return {
            "credit_id": self.credit_id,
            "security": self.security,
            "amount": _enc_f(self.amount),
            "available_at": _enc_dt(self.available_at),
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "UnsettledCredit":
        return cls(
            credit_id=d["credit_id"],
            security=d["security"],
            amount=_dec_f(d["amount"]),
            available_at=_dec_dt(d["available_at"]),
            reason=d["reason"],
        )


@dataclass(frozen=True)
class Reservation:
    business_key: str
    security: str
    source: object
    intent: Intent
    reserved_qty: int
    reserved_notional: F
    reserved_fee: F
    priority_key: tuple[str, ...]

    def to_dict(self) -> dict:
        return {
            "business_key": self.business_key,
            "security": self.security,
            "source": _enc_src(self.source),
            "intent": _enc_intent(self.intent),
            "reserved_qty": self.reserved_qty,
            "reserved_notional": _enc_f(self.reserved_notional),
            "reserved_fee": _enc_f(self.reserved_fee),
            "priority_key": list(self.priority_key),
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Reservation":
        return cls(
            business_key=d["business_key"],
            security=d["security"],
            source=_dec_src(d["source"]),
            intent=_dec_intent(d["intent"]),
            reserved_qty=d["reserved_qty"],
            reserved_notional=_dec_f(d["reserved_notional"]),
            reserved_fee=_dec_f(d["reserved_fee"]),
            priority_key=tuple(d["priority_key"]),
        )


@dataclass
class Portfolio:
    run_id: str
    costs: Costs
    ledger: str = "qstock_long"
    initial_cash: F = F(25000)
    cash: F = F(25000)
    unsettled_credits: list[UnsettledCredit] = field(default_factory=list)
    positions: dict[str, Position] = field(default_factory=dict)
    closed_positions: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    daily: list[dict] = field(default_factory=list)
    prev_close_equity: F = F(25000)
    current_day: date | None = None
    daily_loss_locked: bool = False
    unknown_mark_lock: bool = False
    cap_breach_unresolved: bool = False
    unresolved_actions: dict[str, str] = field(default_factory=dict)
    applied_actions: dict[str, dict] = field(default_factory=dict)
    consumed_intents: dict[str, list[str]] = field(default_factory=dict)
    reservations: dict[str, Reservation] = field(default_factory=dict)
    order_log: list[dict] = field(default_factory=list)
    cash_as_of: datetime | None = None
    last_market_at: datetime | None = None
    last_visible_at: datetime | None = None
    step_seq: int = 0
    leg_counters: dict[str, int] = field(default_factory=dict)
    fee_schedule: object = None
    feed: str | None = None
    config_digest: str | None = None

    def _entry_fee(self, trade_date: date, qty: int, fill: F) -> F:
        base = self.costs.fee(qty)
        if self.fee_schedule is None:
            return base
        return base + self.fee_schedule.calculate(trade_date, "BUY", qty, fill)

    def _exit_fee(self, trade_date: date, qty: int, fill: F) -> F:
        base = self.costs.fee(qty)
        if self.fee_schedule is None:
            return base
        return base + self.fee_schedule.calculate(trade_date, "SELL", qty, fill)

    def __post_init__(self) -> None:
        if not self.run_id or not isinstance(self.run_id, str):
            raise ValueError("run_id required")
        if type(self.initial_cash) not in (F, int) or self.initial_cash <= 0:
            raise ValueError("initial_cash must be positive exact Fraction/int")
        self.initial_cash = F(self.initial_cash)
        self.cash = F(self.cash)
        self.prev_close_equity = F(self.prev_close_equity)

    def _next_leg(self, trade_id: str) -> int:
        seq = self.leg_counters.get(trade_id, 0) + 1
        self.leg_counters[trade_id] = seq
        return seq

    def _mark_consumed(self, day: date, security: str) -> None:
        k = day.isoformat()
        seen = self.consumed_intents.setdefault(k, [])
        if security not in seen:
            seen.append(security)
            seen.sort()

    def _is_consumed(self, day: date, security: str) -> bool:
        return security in self.consumed_intents.get(day.isoformat(), ())

    def is_entry_locked(self) -> bool:
        return (
            self.daily_loss_locked
            or self.unknown_mark_lock
            or self.cap_breach_unresolved
            or bool(self.unresolved_actions)
        )

    def unsettled_total(self) -> F:
        return sum((c.amount for c in self.unsettled_credits), F(0))

    def settle_credits(self, now: datetime) -> list[UnsettledCredit]:
        aware(now)
        if any(t and now < t for t in (self.last_market_at, self.cash_as_of)):
            raise Unverified("NON_MONOTONIC_CASH_TIME")
        self.cash_as_of = now
        settled: list[UnsettledCredit] = []
        remaining: list[UnsettledCredit] = []
        for credit in self.unsettled_credits:
            if credit.available_at <= now:
                self.cash += credit.amount
                settled.append(credit)
            else:
                remaining.append(credit)
        self.unsettled_credits = remaining
        return settled

    def _marks_fresh(self, now: datetime | None) -> bool:
        for pos in self.positions.values():
            if pos.mark is None or pos.mark <= 0:
                return False
            if now is not None:
                if pos.mark_at is None:
                    return False
                age = now - pos.mark_at
                if age < timedelta(0) or age > MARK_MAX_AGE:
                    return False
                if pos.mark_at.astimezone(ET).date() != now.astimezone(ET).date():
                    return False
        return True

    def equity(self, now: datetime | None = None) -> F | None:
        if self.unknown_mark_lock:
            return None
        if not self._marks_fresh(now):
            return None
        mv = sum((p.qty * p.mark for p in self.positions.values()), F(0))
        return self.cash + self.unsettled_total() + mv

    def _verify_invariants(self) -> None:
        if self.cash < 0:
            raise ArithmeticError("settled cash became negative")
        expected_cash = self.initial_cash + sum((e["cash_delta"] for e in self.events), F(0))
        actual_cash = self.cash + self.unsettled_total()
        if actual_cash != expected_cash:
            raise ArithmeticError(f"cash conservation mismatch: {actual_cash} != {expected_cash}")
        if not self.unknown_mark_lock and all(p.mark is not None for p in self.positions.values()):
            eq = self.cash + self.unsettled_total() + sum(
                (p.qty * p.mark for p in self.positions.values()), F(0)
            )
            realized = sum((c["realized_net"] for c in self.closed_positions), F(0)) + sum(
                (p.realized_net for p in self.positions.values()), F(0)
            )
            unrealized = sum(
                (p.qty * (p.mark - p.basis) - p.open_fee_remaining for p in self.positions.values()),
                F(0),
            )
            if eq != self.initial_cash + realized + unrealized:
                raise ArithmeticError("equity / P&L conservation mismatch")

    def _append_event(self, payload: dict) -> dict:
        event = {"seq": len(self.events), **payload}
        self.events.append(event)
        return event

    def _sell_position(
        self,
        pos: Position,
        at: datetime,
        available_at: datetime,
        qty: int,
        ref: F,
        reason: str,
        *,
        settle_immediately: bool = False,
    ) -> F:
        if type(qty) is not int or not (0 < qty <= pos.qty) or ref <= 0:
            raise ValueError("invalid exit quantity or price")
        fill = self.costs.fill(ref, buy=False)
        fee = self._exit_fee(at.astimezone(ET).date(), qty, fill)
        allocated = pos.open_fee_remaining if qty == pos.qty else cents(pos.open_fee_remaining * qty / pos.qty)
        gross = (fill - pos.basis) * qty
        net = gross - fee - allocated
        proceeds = qty * fill - fee
        if proceeds < 0:
            raise ArithmeticError("negative exit proceeds")

        pos.open_fee_remaining -= allocated
        pos.realized_net += net
        pos.qty -= qty
        pos.exit_qty_total += qty
        pos.exit_notional_total += qty * fill
        pos.total_exit_fees += fee

        if settle_immediately:
            self.cash += proceeds
        else:
            credit_id = f"{pos.trade_id}#{self.leg_counters.get(pos.trade_id, 0) + 1}:credit"
            self.unsettled_credits.append(
                UnsettledCredit(credit_id, pos.security, proceeds, available_at, reason)
            )

        leg_seq = self._next_leg(pos.trade_id)
        self._append_event({
            "event_id": f"{pos.trade_id}#{leg_seq}",
            "trade_id": pos.trade_id,
            "security": pos.security,
            "at": at,
            "available_at": available_at,
            "reason": reason,
            "qty": -qty,
            "price": fill,
            "fee": fee,
            "allocated_open_fee": allocated,
            "gross_pnl": gross,
            "net_pnl": net,
            "cash_delta": proceeds,
            "remaining": pos.qty,
        })

        if pos.qty == 0:
            del self.positions[pos.security]
            self.closed_positions.append({
                "trade_id": pos.trade_id,
                "ledger": self.ledger,
                "security": pos.security,
                "opened_at": pos.opened_at,
                "session_date_et": pos.opened_day.isoformat(),
                "closed_at": at,
                "closed_date_et": at.astimezone(ET).date().isoformat(),
                "initial_qty": pos.initial_qty,
                "avg_entry_price": pos.basis,
                "weighted_exit_price": pos.exit_notional_total / pos.exit_qty_total,
                "open_fee_total": pos.open_fee_total,
                "total_exit_fees": pos.total_exit_fees,
                "total_fees": pos.open_fee_total + pos.total_exit_fees,
                "realized_net": pos.realized_net,
                "close_reason": reason,
                "setup": pos.setup,
                "tags": list(pos.tags),
            })
        return proceeds

    def start_session(self, session: Session, actions: tuple[Split, ...] = ()) -> None:
        day = session.start.date()
        if self.current_day is not None and day <= self.current_day:
            raise Unverified("NON_MONOTONIC_SESSION")
        if self.current_day is not None:
            if not self.daily or self.daily[-1]["day"] != self.current_day:
                raise Unverified("MISSING_PRIOR_CLOSE")
            if self.daily[-1]["status"] == "UNKNOWN_MARK" or self.unknown_mark_lock:
                raise Unverified("UNRECONCILED_PRIOR_MARK")
            if len(trading_days_between(self.current_day, day)) != 2:
                raise Unverified("NON_CONTIGUOUS_SESSION")

        relevant = sorted(
            (a for a in actions if a.security in self.positions and a.effective <= day
             and (a.effective > self.positions[a.security].opened_day or a.action_id in self.applied_actions)),
            key=lambda a: (a.effective, a.security, a.action_id),
        )
        if self.unresolved_actions:
            raise Unverified("UNRESOLVED_ACTION")
        if relevant:
            staged = deepcopy(self)
            try:
                for action in relevant:
                    if (action.action_id not in staged.applied_actions
                            and (action.effective != day or aware(action.known) > session.start)):
                        raise Unverified("LATE_ACTION")
                    staged._apply_split(session.start, action)
                staged._verify_invariants()
            except Unverified as exc:
                self.unresolved_actions[action.security] = f"{exc}:{action.action_id}"
                self.step_seq += 1
                raise
            self.__dict__.update(staged.__dict__)
        self.daily_loss_locked = False
        self.reservations.clear()
        self.current_day = day
        self._verify_invariants()
        self.step_seq += 1

    def _apply_split(self, at: datetime, action: Split) -> None:
        pos = self.positions.get(action.security)
        if pos is None:
            return
        aid = action.action_id
        record = {
            "action_id": aid,
            "security": action.security,
            "effective": action.effective.isoformat(),
            "known": aware(action.known).isoformat(),
            "ratio": _enc_f(action.ratio),
            "version": action.version,
        }
        if aid in self.applied_actions:
            if self.applied_actions[aid] != record:
                self.unresolved_actions[action.security] = f"CONFLICTING_ACTION:{aid}"
                raise Unverified("CONFLICTING_ACTION")
            return
        if (
            not aid
            or action.version != pos.source.factors
            or type(action.ratio) not in (int, F)
            or action.ratio <= 0
            or (pos.qty * action.ratio) % 1 != 0
            or (pos.initial_qty * action.ratio) % 1 != 0
            or (pos.exit_qty_total and (pos.exit_qty_total * action.ratio) % 1 != 0)
        ):
            self.unresolved_actions[action.security] = f"UNRESOLVED_ACTION:{aid}"
            raise Unverified("UNRESOLVED_ACTION")

        r = F(action.ratio)
        self.applied_actions[aid] = record
        pos.qty = int(pos.qty * r)
        pos.initial_qty = int(pos.initial_qty * r)
        pos.basis = pos.basis / r
        pos.stop = pos.stop / r
        if pos.mark is not None:
            pos.mark = pos.mark / r
        if pos.exit_qty_total:
            pos.exit_qty_total = int(pos.exit_qty_total * r)
            # exit_notional_total stays invariant in USD, so weighted_exit_price scales by 1/r.
        leg_seq = self._next_leg(pos.trade_id)
        self._append_event({
            "event_id": f"{pos.trade_id}#{leg_seq}",
            "trade_id": pos.trade_id,
            "security": pos.security,
            "at": at,
            "available_at": at,
            "reason": "REBASE",
            "action_id": aid,
            "ratio": r,
            "qty": 0,
            "price": pos.basis,
            "fee": F(0),
            "allocated_open_fee": F(0),
            "gross_pnl": F(0),
            "net_pnl": F(0),
            "cash_delta": F(0),
            "remaining": pos.qty,
        })

    def reserve_slot(self, selection: dict, decision_at: datetime) -> list[dict]:
        aware(decision_at)
        day = decision_at.astimezone(ET).date()
        if selection["regime"] not in {"RISK_ON", "RISK_OFF"}:
            raise Unverified("UNKNOWN_REGIME")
        signals = selection["signals"]
        if selection["regime"] == "RISK_OFF":
            # EP allowed under RISK_OFF (with max 0.25% risk); BREAKOUT blocked.
            for k, i in signals.items():
                if i.setup == "EP" and i.risk_pct > F(1, 400):
                    raise Unverified("RISK_OFF_BUDGET_VIOLATION")
            signals = {k: v for k, v in signals.items() if v.setup == "EP"}
            if not signals:
                return []
        if day != self.current_day or (self.last_visible_at and decision_at < self.last_visible_at):
            raise Unverified("BAD_TIME")
        if len({(i.decision, i.slot) for i in signals.values()}) > 1:
            raise Unverified("DIFFERENT_AUCTIONS")
        for intent in signals.values():
            if intent.decision != decision_at or not timedelta(0) < intent.slot - decision_at <= STEP - LAG:
                raise Unverified("BAD_TIME")
        if not signals:
            return []
        if self.cash_as_of and decision_at < self.cash_as_of:
            raise Unverified("NON_MONOTONIC_CASH_TIME")
        if not self._marks_fresh(decision_at):
            if not self.unknown_mark_lock:
                self.unknown_mark_lock = True
                self.step_seq += 1
            return []
        eq = self.equity(decision_at)
        if eq is None:
            return []
        if eq - self.prev_close_equity <= DAILY_LOSS_LIMIT:
            if not self.daily_loss_locked:
                self.daily_loss_locked = True
                self.step_seq += 1
            return []
        if self.is_entry_locked():
            return []

        results: list[dict] = []
        budget = min(MAX_CAPITAL, eq)
        gross = sum((p.qty * p.mark for p in self.positions.values()), F(0))
        existing_notional = sum((r.reserved_notional for r in self.reservations.values()), F(0))
        existing_fee = sum((r.reserved_fee for r in self.reservations.values()), F(0))

        eff_selection = selection if signals is selection["signals"] else {**selection, "signals": signals}
        ordered = sorted(signals, key=lambda k: priority(eff_selection, k))
        if any(selection["sources"][key].security != key for key in ordered):
            raise Unverified("BAD_SIGNAL_SOURCE")
        self.settle_credits(decision_at)
        for seq_idx, key in enumerate(ordered):
            intent = signals[key]
            if key in self.positions or key in self.reservations or self._is_consumed(day, key):
                results.append({"security": key, "reserved": 0, "status": "SKIP_CONSUMED_OR_HELD"})
                continue
            rem_gross = budget - gross - existing_notional
            avail_cash = self.cash - existing_notional - existing_fee
            qty = size(intent, intent.ref, self.costs, budget, min(avail_cash, rem_gross))
            if qty == 0:
                self._mark_consumed(day, key)
                entry = {"security": key, "reserved": 0, "amount": F(0), "status": "NO_RESERVATION", "at": decision_at}
                self.order_log.append(entry)
                results.append(entry)
                continue
            fill = self.costs.fill(intent.ref, buy=True)
            fee = self._entry_fee(day, qty, fill)
            notional = qty * fill
            # Double-check gross cap, settled cash & planned risk (incl. reg fees) strictly.
            stop_fill = self.costs.fill(intent.stop, buy=False)
            while qty > 0 and (
                notional > rem_gross
                or notional + fee > avail_cash
                or qty * (fill - stop_fill) + fee + self._exit_fee(day, qty, stop_fill) > budget * intent.risk_pct
            ):
                qty -= 1
                if qty == 0:
                    break
                fee = self._entry_fee(day, qty, fill)
                notional = qty * fill
            if qty == 0:
                self._mark_consumed(day, key)
                entry = {"security": key, "reserved": 0, "amount": F(0), "status": "NO_RESERVATION", "at": decision_at}
                self.order_log.append(entry)
                results.append(entry)
                continue
            existing_notional += notional
            existing_fee += fee
            bkey = f"{self.run_id}|{self.ledger}|{key}|{intent.decision.isoformat()}|OPEN|{seq_idx}"
            pr = priority(eff_selection, key)
            res = Reservation(
                business_key=bkey,
                security=key,
                source=selection["sources"][key],
                intent=intent,
                reserved_qty=qty,
                reserved_notional=notional,
                reserved_fee=fee,
                priority_key=(
                    str(pr[0]),
                    f"{pr[1].numerator}/{pr[1].denominator}",
                    f"{pr[2].numerator}/{pr[2].denominator}",
                    pr[3],
                ),
            )
            self.reservations[key] = res
            entry = {
                "security": key,
                "business_key": bkey,
                "reserved": qty,
                "amount": notional + fee,
                "status": "RESERVED",
                "at": decision_at,
            }
            self.order_log.append(entry)
            results.append(entry)

        self.step_seq += 1
        return results

    def _priority_sort_key(self, res: Reservation) -> tuple[int, F, F, str]:
        pk = res.priority_key
        if len(pk) == 4:
            return (int(pk[0]), _dec_f(pk[1]), _dec_f(pk[2]), pk[3])
        return (1, _dec_f(pk[0]), _dec_f(pk[1]), pk[2])

    def execute_slot(
        self,
        session: Session,
        at: datetime,
        prints: dict[str, Print],
        histories: tuple[History, ...] = (),
    ) -> list[dict]:
        aware(at)
        if self.last_market_at is not None and at < self.last_market_at:
            raise Unverified("NON_MONOTONIC_TIME")
        if not (session.start <= at < session.close) or (at - session.start) % STEP:
            raise Unverified("OUTSIDE_SESSION")
        day = session.start.date()
        if self.current_day != day:
            raise Unverified("SESSION_NOT_STARTED")

        records = {h.member.security: h for h in histories}
        if len(records) != len(histories):
            raise Unverified("AMBIGUOUS_SECURITY")

        outcomes: list[dict] = []

        self.settle_credits(at)
        # Mark the entire book at the same instant before sizing any trim.
        for sec, pos in self.positions.items():
            p = prints.get(sec)
            if p is None and at != session.start:
                continue
            if (p is None or p.source != pos.source or aware(p.at) != at
                    or type(p.price) not in (F, int) or p.price <= 0):
                self.unknown_mark_lock = True
                pos.mark = pos.mark_at = None
            else:
                pos.mark, pos.mark_at = F(p.price), at

        # Phase 1: Existing position exits FIRST (sorted deterministically by security).
        is_open_slot = (at == session.start)
        for sec in sorted(list(self.positions)):
            pos = self.positions.get(sec)
            if pos is None:
                continue
            p = prints.get(sec)
            if pos.mark is None:
                continue
            if is_open_slot:
                ref = F(p.price)
                if ref <= pos.stop:
                    if pos.pending_action == "EXIT_SMA20":
                        reason = "STOP_GAP_AND_SMA20"
                    elif pos.pending_action == "EXIT_SMA10":
                        reason = "STOP_GAP_AND_SMA10"
                    else:
                        reason = "STOP_GAP"
                    pos.pending_action = ""
                    pos.pending_cap_trim = False
                    self._sell_position(pos, at, at + LAG, pos.qty, ref, reason)
                elif pos.pending_action in ("EXIT_SMA10", "EXIT_SMA20"):
                    reason = "SMA20" if pos.pending_action == "EXIT_SMA20" else "SMA10"
                    pos.pending_action = ""
                    pos.pending_cap_trim = False
                    self._sell_position(pos, at, at + LAG, pos.qty, ref, reason)
                elif pos.pending_action == "SCALE_DAY3" or pos.pending_cap_trim:
                    do_scale = pos.pending_action == "SCALE_DAY3" and pos.qty >= 2
                    do_trim = pos.pending_cap_trim
                    pos.pending_action = ""
                    pos.pending_cap_trim = False
                    scale_qty = (pos.qty // 2) if do_scale else 0
                    trim_qty = 0
                    if do_trim:
                        eq_now = self.equity(at)
                        pos.pending_cap_trim = eq_now is None or eq_now <= 0
                        trim_qty = self._compute_trim_qty(pos, ref, eq_now, day)
                    exec_qty = max(scale_qty, trim_qty)
                    if exec_qty > 0:
                        if scale_qty > 0 and trim_qty > 0:
                            reason = "DAY3_AND_CAP_TRIM"
                        elif scale_qty > 0:
                            reason = "DAY3"
                        else:
                            reason = "CAP_TRIM"
                        self._sell_position(pos, at, at + LAG, exec_qty, ref, reason)
                        if scale_qty > 0:
                            pos.scaled = True
                            pos.stop = max(pos.stop, pos.basis)
                            if pos.qty > 0 and ref <= pos.stop:
                                self._sell_position(pos, at, at + LAG, pos.qty, ref, "NEW_STOP_MARKETABLE")
            else:
                if p is not None and p.price <= pos.stop:
                    self._sell_position(pos, at, at + LAG, pos.qty, F(p.price), "STOP_GAP")
                    continue
                if pos.pending_cap_trim:
                    if pos.cap_trim_earliest_slot is not None and at < pos.cap_trim_earliest_slot:
                        continue
                    if p is None:
                        self.cap_breach_unresolved = True
                        continue
                    eq_now = self.equity(at)
                    if eq_now is None or eq_now <= 0:
                        self.cap_breach_unresolved = True
                        continue
                    pos.pending_cap_trim = False
                    pos.cap_trim_earliest_slot = None
                    trim_qty = self._compute_trim_qty(pos, F(p.price), eq_now, day)
                    if trim_qty > 0:
                        self._sell_position(pos, at, at + LAG, trim_qty, F(p.price), "CAP_TRIM")

        # Phase 2: Re-verify marks & daily loss lock before any new entry.
        if not self._marks_fresh(at):
            self.unknown_mark_lock = True
        eq_check = self.equity(at)
        if (self.cap_breach_unresolved and eq_check is not None and eq_check > 0
                and all(pos.qty * pos.mark <= eq_check * CAP_BREACH_RATIO
                        and not pos.pending_cap_trim for pos in self.positions.values())):
            self.cap_breach_unresolved = False
        if eq_check is not None and eq_check - self.prev_close_equity <= DAILY_LOSS_LIMIT:
            self.daily_loss_locked = True

        # Phase 3: Expire overdue reservations & process reservations targeting `at`.
        overdue = [k for k, r in self.reservations.items() if r.intent.slot < at]
        for k in sorted(overdue):
            r = self.reservations.pop(k)
            self._mark_consumed(day, k)
            rec = {"security": k, "business_key": r.business_key, "status": "EXPIRED", "at": at}
            self.order_log.append(rec)
            outcomes.append(rec)

        due = sorted(
            (r for r in self.reservations.values() if r.intent.slot == at),
            key=self._priority_sort_key,
        )
        for r in due:
            del self.reservations[r.security]
        future_notional = sum((r.reserved_notional for r in self.reservations.values()), F(0)) + sum(
            (r.reserved_notional for r in due), F(0)
        )
        future_fees = sum((r.reserved_fee for r in self.reservations.values()), F(0)) + sum(
            (r.reserved_fee for r in due), F(0)
        )

        for r in due:
            key = r.security
            intent = r.intent
            future_notional -= r.reserved_notional
            future_fees -= r.reserved_fee
            self._mark_consumed(day, key)

            def _reject(status: str) -> None:
                rec = {"security": key, "business_key": r.business_key, "status": status, "at": at}
                self.order_log.append(rec)
                outcomes.append(rec)

            if self.is_entry_locked():
                _reject("LOCKED_SKIP")
                continue
            cutoff = session.start.replace(hour=11, minute=0) if intent.setup == "EP" else session.close - 6 * STEP
            if at > cutoff:
                _reject("PAST_CUTOFF")
                continue
            if at - (intent.decision - LAG) > ENTRY_TTL:
                _reject("TTL_EXPIRED")
                continue
            if key in self.positions:
                _reject("ALREADY_HELD")
                continue
            history = records.get(key)
            if histories and (
                not history
                or history.profile_source != r.source
                or any(
                    intent.decision < aware(a.known) <= at and a.effective <= day
                    for a in history.actions
                )
            ):
                _reject("UNVERIFIED_ACTIONS")
                continue
            p = prints.get(key)
            if (
                p is None or p.source != r.source or aware(p.at) != at
                or type(p.price) not in (F, int) or p.price <= 0
            ):
                _reject("UNVERIFIED_OPEN")
                continue

            eq_now = self.equity(at)
            if eq_now is None or eq_now <= 0:
                _reject("UNKNOWN_EQUITY")
                continue
            budget = min(MAX_CAPITAL, eq_now)
            gross = sum((pos.qty * pos.mark for pos in self.positions.values()), F(0))
            rem_gross = budget - gross - future_notional
            avail_cash = self.cash - future_notional - future_fees
            ref = F(p.price)
            qty = size(intent, ref, self.costs, budget, min(avail_cash, rem_gross), r.reserved_qty)
            fill = self.costs.fill(ref, buy=True)
            stop_fill = self.costs.fill(intent.stop, buy=False)
            chosen = 0
            while qty > 0:
                fee = self._entry_fee(day, qty, fill)
                debit = fill * qty + fee
                eq_after = self.cash - debit + self.unsettled_total() + gross + qty * ref
                if (
                    self.cash - debit >= future_notional + future_fees
                    and gross + qty * ref <= budget - future_notional
                    and qty * (fill - stop_fill) + fee + self._exit_fee(day, qty, stop_fill) <= budget * intent.risk_pct
                    and eq_after - self.prev_close_equity > DAILY_LOSS_LIMIT
                ):
                    chosen = qty
                    break
                qty -= 1
            if chosen == 0:
                _reject("REJECTED_AT_OPEN")
                continue

            fee = self._entry_fee(day, chosen, fill)
            debit = fill * chosen + fee
            self.cash -= debit
            trade_id = make_trade_id(self.run_id, self.ledger, key, at)
            pos = Position(
                trade_id=trade_id,
                security=key,
                source=r.source,
                opened_at=at,
                opened_day=day,
                initial_qty=chosen,
                qty=chosen,
                basis=fill,
                stop=intent.stop,
                open_fee_total=fee,
                open_fee_remaining=fee,
                mark=ref,
                mark_at=at,
                setup=intent.setup,
                tags=intent.tags,
                exit_sma_len=intent.exit_sma_len,
            )
            self.positions[key] = pos
            leg_seq = self._next_leg(trade_id)
            self._append_event({
                "event_id": f"{trade_id}#{leg_seq}",
                "trade_id": trade_id,
                "security": key,
                "at": at,
                "available_at": at,
                "reason": "OPEN",
                "source": _enc_src(r.source),
                "qty": chosen,
                "price": fill,
                "fee": fee,
                "allocated_open_fee": F(0),
                "gross_pnl": F(0),
                "net_pnl": F(0),
                "cash_delta": -debit,
                "remaining": chosen,
            })
            rec = {"security": key, "business_key": r.business_key, "trade_id": trade_id,
                   "qty": chosen, "status": "FILLED", "at": at}
            self.order_log.append(rec)
            outcomes.append(rec)

        self._verify_invariants()
        self.last_market_at = at
        self.step_seq += 1
        return outcomes

    def _compute_trim_qty(self, pos: Position, ref: F, eq_now: F | None, trade_date: date) -> int:
        if eq_now is None or eq_now <= 0:
            self.cap_breach_unresolved = True
            return 0
        if pos.qty <= 0 or ref <= 0:
            return 0
        if pos.qty * ref * 100 <= eq_now * 28:
            return 0
        fill = self.costs.fill(ref, buy=False)
        for q in range(1, pos.qty + 1):
            post_mv = (pos.qty - q) * ref
            post_eq = eq_now - q * (ref - fill) - self._exit_fee(trade_date, q, fill)
            if post_eq > 0 and post_mv * 100 <= post_eq * 28:
                return q
        return pos.qty

    def settle_bar(
        self,
        session: Session,
        bar_start: datetime,
        tapes: dict[str, tuple[Revision, ...]],
        as_of: datetime,
    ) -> None:
        aware(bar_start)
        aware(as_of)
        if as_of != bar_start + STEP + LAG:
            raise Unverified("BAR_NOT_AVAILABLE")
        bar_end = bar_start + STEP
        if self.last_market_at is not None and bar_end < self.last_market_at:
            raise Unverified("NON_MONOTONIC_TIME")
        if self.last_visible_at is not None and as_of <= self.last_visible_at:
            raise Unverified("NON_MONOTONIC_VISIBLE_TIME")
        if self.current_day != session.start.date() or (self.cash_as_of and self.cash_as_of > as_of):
            raise Unverified("BAD_TIME")
        if any(pos.opened_at > bar_start for pos in self.positions.values()):
            raise Unverified("BAR_BEFORE_ENTRY")
        if not (session.start <= bar_start < session.close and bar_end <= session.close) or (bar_start - session.start) % STEP:
            raise Unverified("OUTSIDE_SESSION")

        for sec in sorted(list(self.positions)):
            pos = self.positions.get(sec)
            if pos is None:
                continue
            versions = {}
            for row in tapes.get(sec, ()):
                if aware(row.seen) > as_of or aware(row.start) != bar_start:
                    continue
                if row.source != pos.source or row.seen < as_of or versions.setdefault(row.seen, row.bar) != row.bar:
                    raise Unverified("CONFLICTING_EXECUTION_BAR")
            bar = versions.get(as_of)
            if bar is None or (pos.opened_at == bar_start and bar.o != pos.mark):
                self.unknown_mark_lock = True
                pos.mark = None
                pos.mark_at = None
                continue
            # Keep stop proceeds UNSETTLED until caller reaches >= as_of (strict causal separation!).
            if bar.o <= pos.stop:
                self._sell_position(pos, as_of, as_of, pos.qty, bar.o, "STOP_GAP", settle_immediately=False)
            elif bar.l <= pos.stop:
                self._sell_position(pos, as_of, as_of, pos.qty, pos.stop, "STOP_INTRABAR", settle_immediately=False)
            else:
                pos.mark = bar.c
                pos.mark_at = bar_end

        eq_now = self.equity(bar_end) if self.positions else self.equity(as_of)
        if eq_now is not None and eq_now - self.prev_close_equity <= DAILY_LOSS_LIMIT:
            self.daily_loss_locked = True

        # Overnight 30% position cap monitoring from close - 15m (15:45 regular, 12:45 half-day).
        # Next legal 5Min execution slot must be strictly after publication `as_of` and before close.
        if self.positions and bar_end >= session.close - CAP_CHECK_LEAD:
            if eq_now is None or eq_now <= 0:
                self.cap_breach_unresolved = True
            else:
                next_slot = bar_end + STEP
                for pos in self.positions.values():
                    mv = pos.qty * pos.mark
                    if mv * 10 > eq_now * 3:
                        if pos.pending_cap_trim and bar_end < session.close:
                            # Already scheduled for an upcoming legal trim slot before close.
                            continue
                        if next_slot < session.close and next_slot >= as_of:
                            pos.pending_cap_trim = True
                            pos.cap_trim_earliest_slot = next_slot
                        else:
                            # No legal post-publication 5Min slot remains today — never backfill!
                            self.cap_breach_unresolved = True
                    elif pos.pending_cap_trim and mv * 100 <= eq_now * 28:
                        pos.pending_cap_trim = False
                        pos.cap_trim_earliest_slot = None

        self._verify_invariants()
        self.last_market_at = bar_end
        self.last_visible_at = as_of
        self.step_seq += 1

    def _exit_sma_for(
        self,
        pos: Position,
        sma10_by_sec: dict[str, F | None],
        sma20_by_sec: dict[str, F | None] | None,
    ) -> tuple[F | None, str]:
        if pos.exit_sma_len == 20:
            sma = None if sma20_by_sec is None else sma20_by_sec.get(pos.security)
            return sma, "EXIT_SMA20"
        return sma10_by_sec.get(pos.security), "EXIT_SMA10"

    def _attribute_day(self, row: dict) -> None:
        day = row["day"]
        gross = fees = prior_net = F(0)
        for event in self.events:
            if event["at"].astimezone(ET).date() == day:
                gross += event["gross_pnl"]
                fees += event["fee"]
            else:
                prior_net += event["gross_pnl"] - event["fee"]
        previous = row["prev_close_equity"]
        row.update(realized_gross=gross, paid_fees=fees, borrow=F(0), cash_actions=F(0),
                   unrealized_gross=None, unrealized_change=None, ret_compound=None)
        if row["delta"] is not None:
            floating = sum((p.qty * (p.mark - p.basis) for p in self.positions.values()), F(0))
            change = floating - (previous - self.initial_cash - prior_net)
            if gross + change - fees != row["delta"]:
                raise ArithmeticError("daily attribution mismatch")
            row.update(unrealized_gross=floating, unrealized_change=change,
                       ret_compound=row["delta"] / previous if previous > 0 else None)

    def mark_close(
        self,
        session: Session,
        close_marks: dict[str, F | None],
        sma10_by_sec: dict[str, F | None],
        sma20_by_sec: dict[str, F | None] | None = None,
    ) -> dict:
        day = session.start.date()
        if day != self.current_day:
            raise Unverified("SESSION_NOT_STARTED")
        if self.daily and day <= self.daily[-1]["day"]:
            raise Unverified("DUPLICATE_OR_REVERSED_SESSION")
        if self.daily and self.daily[-1]["status"] == "UNKNOWN_MARK":
            raise Unverified("UNRECONCILED_PRIOR_MARK")
        self.settle_credits(session.close + LAG)

        missing = False
        for sec, pos in sorted(self.positions.items()):
            c = close_marks.get(sec)
            sma, _ = self._exit_sma_for(pos, sma10_by_sec, sma20_by_sec)
            if c is None or type(c) not in (F, int) or c <= 0 or sma is None or type(sma) not in (F, int) or sma <= 0:
                missing = True
                pos.mark = None
                pos.mark_at = None
            else:
                pos.mark = F(c)
                pos.mark_at = session.close

        if missing or self.unknown_mark_lock:
            self.unknown_mark_lock = True
            row = {
                "day": day,
                "status": "UNKNOWN_MARK",
                "prev_close_equity": self.prev_close_equity,
                "cash": self.cash,
                "unsettled": self.unsettled_total(),
                "mv": None,
                "equity": None,
                "delta": None,
                "ret_fixed_base": None,
            }
            self._attribute_day(row)
            self.daily.append(row)
            self.last_market_at = session.close
            self.last_visible_at = session.close + LAG
            self.step_seq += 1
            return row

        mv = sum((p.qty * p.mark for p in self.positions.values()), F(0))
        unsettled = self.unsettled_total()
        eq = self.cash + unsettled + mv
        delta = eq - self.prev_close_equity
        ret_fixed = delta / self.initial_cash

        breach = False
        if self.positions:
            if eq <= 0 or any(p.qty * p.mark * 10 > eq * 3 for p in self.positions.values()):
                breach = True
        if breach:
            self.cap_breach_unresolved = True
        if delta <= DAILY_LOSS_LIMIT:
            self.daily_loss_locked = True

        status = "CAP_BREACH_UNRESOLVED" if self.cap_breach_unresolved else ("FLAT_VERIFIED" if not self.positions else "MARKED")
        row = {
            "day": day,
            "status": status,
            "prev_close_equity": self.prev_close_equity,
            "cash": self.cash,
            "unsettled": unsettled,
            "mv": mv,
            "equity": eq,
            "delta": delta,
            "ret_fixed_base": ret_fixed,
        }
        self._attribute_day(row)
        self.daily.append(row)
        self.prev_close_equity = eq

        # Schedule next-open actions strictly from completed session close.
        self._schedule_eod_actions(day, sma10_by_sec, sma20_by_sec)
        self._verify_invariants()
        self.last_market_at = session.close
        self.last_visible_at = session.close + LAG
        self.step_seq += 1
        return row

    def _schedule_eod_actions(
        self,
        day: date,
        sma10_by_sec: dict[str, F | None],
        sma20_by_sec: dict[str, F | None] | None = None,
    ) -> None:
        for sec, pos in sorted(self.positions.items()):
            if pos.qty * pos.mark > self.prev_close_equity * CAP_BREACH_RATIO:
                pos.pending_cap_trim = True
                pos.cap_trim_earliest_slot = None  # next session open
            if day > pos.opened_day:
                pos.hold_days += 1
            raw_sma, exit_action = self._exit_sma_for(pos, sma10_by_sec, sma20_by_sec)
            sma = F(raw_sma)
            if pos.mark < sma:
                pos.pending_action = exit_action
            elif pos.hold_days == 3 and not pos.day3_checked:
                pos.day3_checked = True
                close_fill = self.costs.fill(pos.mark, buy=False)
                liquid = (
                    (close_fill - pos.basis) * pos.qty
                    - pos.open_fee_remaining
                    - self._exit_fee(day, pos.qty, close_fill)
                )
                if pos.qty >= 2 and liquid > 0:
                    pos.pending_action = "SCALE_DAY3"

    def reconcile_unknown_mark(
        self,
        session: Session,
        close_marks: dict[str, F],
        sma10_by_sec: dict[str, F],
        sma20_by_sec: dict[str, F | None] | None = None,
    ) -> dict:
        """Explicitly reconcile the most recent UNKNOWN_MARK daily row (no backfilled intraday trades)."""
        day = session.start.date()
        if not self.daily or self.daily[-1]["status"] != "UNKNOWN_MARK" or self.daily[-1]["day"] != day:
            raise Unverified("NO_MATCHING_UNKNOWN_MARK")
        if self.current_day != day:
            raise Unverified("RECONCILE_BEFORE_NEXT_SESSION")
        for sec, pos in sorted(self.positions.items()):
            c = close_marks.get(sec)
            sma, _ = self._exit_sma_for(pos, sma10_by_sec, sma20_by_sec)
            if c is None or type(c) not in (F, int) or c <= 0 or sma is None or type(sma) not in (F, int) or sma <= 0:
                raise Unverified("INCOMPLETE_RECONCILE_MARKS")
        for sec, pos in self.positions.items():
            pos.mark = F(close_marks[sec])
            pos.mark_at = session.close

        mv = sum((p.qty * p.mark for p in self.positions.values()), F(0))
        unsettled = self.unsettled_total()
        eq = self.cash + unsettled + mv
        prev = self.daily[-1]["prev_close_equity"]
        delta = eq - prev
        ret_fixed = delta / self.initial_cash
        if delta <= DAILY_LOSS_LIMIT:
            self.daily_loss_locked = True
        if self.positions and (eq <= 0 or any(p.qty * p.mark * 10 > eq * 3 for p in self.positions.values())):
            self.cap_breach_unresolved = True
        self.unknown_mark_lock = False
        reconciled = {
            "day": day,
            "status": "RECONCILED_MARKED",
            "prev_close_equity": prev,
            "cash": self.cash,
            "unsettled": unsettled,
            "mv": mv,
            "equity": eq,
            "delta": delta,
            "ret_fixed_base": ret_fixed,
        }
        self._attribute_day(reconciled)
        self.daily[-1] = reconciled
        self.prev_close_equity = eq
        self._schedule_eod_actions(day, sma10_by_sec, sma20_by_sec)
        self._verify_invariants()
        self.step_seq += 1
        return reconciled

    def to_dict(self) -> dict:
        def _enc_event(e: dict) -> dict:
            out = {}
            for k, v in e.items():
                if isinstance(v, datetime):
                    out[k] = _enc_dt(v)
                elif isinstance(v, F):
                    out[k] = _enc_f(v)
                else:
                    out[k] = v
            return out

        def _enc_closed(c: dict) -> dict:
            out = {}
            for k, v in c.items():
                if isinstance(v, datetime):
                    out[k] = _enc_dt(v)
                elif isinstance(v, F):
                    out[k] = _enc_f(v)
                else:
                    out[k] = v
            return out

        def _enc_daily(d: dict) -> dict:
            return {
                "day": d["day"].isoformat(),
                "status": d["status"],
                "prev_close_equity": _enc_f(d["prev_close_equity"]),
                "cash": _enc_f(d["cash"]),
                "unsettled": _enc_f(d["unsettled"]),
                "mv": _enc_f(d["mv"]),
                "equity": _enc_f(d["equity"]),
                "delta": _enc_f(d["delta"]),
                "ret_fixed_base": _enc_f(d["ret_fixed_base"]),
                **{k: _enc_f(d[k]) for k in ATTRIBUTION if k in d},
            }

        def _enc_order(o: dict) -> dict:
            out = {}
            for k, v in o.items():
                if isinstance(v, datetime):
                    out[k] = _enc_dt(v)
                elif isinstance(v, F):
                    out[k] = _enc_f(v)
                else:
                    out[k] = v
            return out

        return {
            "schema": "equity-swing-portfolio-v1",
            "run_id": self.run_id,
            "ledger": self.ledger,
            "bps": self.costs.bps,
            "fee_per_share": _enc_f(self.costs.fee_per_share),
            "initial_cash": _enc_f(self.initial_cash),
            "cash": _enc_f(self.cash),
            "unsettled_credits": [c.to_dict() for c in self.unsettled_credits],
            "positions": {k: self.positions[k].to_dict() for k in sorted(self.positions)},
            "closed_positions": [_enc_closed(c) for c in self.closed_positions],
            "events": [_enc_event(e) for e in self.events],
            "daily": [_enc_daily(d) for d in self.daily],
            "prev_close_equity": _enc_f(self.prev_close_equity),
            "current_day": None if self.current_day is None else self.current_day.isoformat(),
            "daily_loss_locked": self.daily_loss_locked,
            "unknown_mark_lock": self.unknown_mark_lock,
            "cap_breach_unresolved": self.cap_breach_unresolved,
            "unresolved_actions": dict(sorted(self.unresolved_actions.items())),
            "applied_actions": dict(sorted(self.applied_actions.items())),
            "consumed_intents": {k: sorted(v) for k, v in sorted(self.consumed_intents.items())},
            "reservations": {k: self.reservations[k].to_dict() for k in sorted(self.reservations)},
            "order_log": [_enc_order(o) for o in self.order_log],
            "cash_as_of": _enc_dt(self.cash_as_of),
            "last_market_at": _enc_dt(self.last_market_at),
            "last_visible_at": _enc_dt(self.last_visible_at),
            "step_seq": self.step_seq,
            "leg_counters": dict(sorted(self.leg_counters.items())),
            "feed": self.feed,
            "config_digest": self.config_digest,
            "fee_schedule_digest": None if self.fee_schedule is None else self.fee_schedule.digest,
            "fee_schedule_id": None if self.fee_schedule is None else self.fee_schedule.profile_id,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Portfolio":
        if d.get("schema") != "equity-swing-portfolio-v1":
            raise ValueError("unsupported portfolio schema")
        costs = Costs(bps=d["bps"], fee_per_share=_dec_f(d["fee_per_share"]))

        def _dec_event(e: dict) -> dict:
            out = dict(e)
            for k in ("at", "available_at"):
                if k in out:
                    out[k] = _dec_dt(out[k])
            for k in ("price", "fee", "allocated_open_fee", "gross_pnl", "net_pnl", "cash_delta", "ratio"):
                if k in out:
                    out[k] = _dec_f(out[k])
            return out

        def _dec_closed(c: dict) -> dict:
            out = dict(c)
            for k in ("opened_at", "closed_at"):
                out[k] = _dec_dt(out[k])
            for k in ("avg_entry_price", "weighted_exit_price", "open_fee_total", "total_exit_fees", "total_fees", "realized_net"):
                out[k] = _dec_f(out[k])
            return out

        def _dec_daily(row: dict) -> dict:
            return {
                "day": date.fromisoformat(row["day"]),
                "status": row["status"],
                "prev_close_equity": _dec_f(row["prev_close_equity"]),
                "cash": _dec_f(row["cash"]),
                "unsettled": _dec_f(row["unsettled"]),
                "mv": _dec_f(row["mv"]),
                "equity": _dec_f(row["equity"]),
                "delta": _dec_f(row["delta"]),
                "ret_fixed_base": _dec_f(row["ret_fixed_base"]),
                **{k: _dec_f(row[k]) for k in ATTRIBUTION if k in row},
            }

        def _dec_order(o: dict) -> dict:
            out = dict(o)
            if "at" in out:
                out["at"] = _dec_dt(out["at"])
            if "amount" in out:
                out["amount"] = _dec_f(out["amount"])
            return out

        from .fees import resolve_fee_schedule
        schedule = resolve_fee_schedule(d.get("fee_schedule_id"))
        if d.get("fee_schedule_digest") != (schedule.digest if schedule else None):
            raise Unverified("FEE_SCHEDULE_MISMATCH")
        return cls(
            run_id=d["run_id"],
            costs=costs,
            ledger=d["ledger"],
            initial_cash=_dec_f(d["initial_cash"]),
            cash=_dec_f(d["cash"]),
            unsettled_credits=[UnsettledCredit.from_dict(c) for c in d["unsettled_credits"]],
            positions={k: Position.from_dict(v) for k, v in d["positions"].items()},
            closed_positions=[_dec_closed(c) for c in d["closed_positions"]],
            events=[_dec_event(e) for e in d["events"]],
            daily=[_dec_daily(row) for row in d["daily"]],
            prev_close_equity=_dec_f(d["prev_close_equity"]),
            current_day=None if d["current_day"] is None else date.fromisoformat(d["current_day"]),
            daily_loss_locked=d["daily_loss_locked"],
            unknown_mark_lock=d["unknown_mark_lock"],
            cap_breach_unresolved=d["cap_breach_unresolved"],
            unresolved_actions=dict(d["unresolved_actions"]),
            applied_actions=dict(d["applied_actions"]),
            consumed_intents={k: list(v) for k, v in d["consumed_intents"].items()},
            reservations={k: Reservation.from_dict(v) for k, v in d["reservations"].items()},
            order_log=[_dec_order(o) for o in d["order_log"]],
            cash_as_of=_dec_dt(d.get("cash_as_of")),
            last_market_at=_dec_dt(d.get("last_market_at")),
            last_visible_at=_dec_dt(d.get("last_visible_at")),
            step_seq=d["step_seq"],
            leg_counters=dict(d["leg_counters"]),
            fee_schedule=schedule,
            feed=d.get("feed"),
            config_digest=d.get("config_digest"),
        )
