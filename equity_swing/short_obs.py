"""Physically isolated PARABOLIC_SHORT observation engine (V2.1 §6.4 / §7.3).

Strictly separate from the long Portfolio:
- Independent $25,000 observation ledger (`qstock_short_obs`).
- Never shares cash, risk budget, position slots, or promotion statistics with long setups.
- Observation-only; losses are NEVER artificially capped.
- Zero broker order paths and zero API calls.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from uuid import NAMESPACE_URL, uuid5

from .data import ET, LAG, STEP, Bar, Session
from .execution import Costs, cents
from .calendar import trading_days_between
from .snapshot import Revision, Source, Unverified, aware

SHORT_LEDGER = "qstock_short_obs"
SHORT_INITIAL_CASH = F(25000)
SHORT_RISK_PCT = F(1, 200)          # 0.50% ($125 on $25,000)
SHORT_SINGLE_CAP_PCT = F(1, 10)     # 10% ($2,500 on $25,000)
SHORT_MAX_POSITIONS = 2
SHORT_GROSS_CAP_PCT = F(1, 5)       # 20% ($5,000 on $25,000)
SHORT_DAILY_LOSS_LIMIT = F(-750)
SHORT_MAX_HOLD_DAYS = 5


def make_short_trade_id(run_id: str, security: str, opened_at: datetime) -> str:
    seed = f"{run_id}|{SHORT_LEDGER}|{security}|{aware(opened_at).isoformat()}"
    return f"qshort:{str(uuid5(NAMESPACE_URL, seed)).lower()}"


@dataclass(frozen=True)
class VWAPBar:
    """Bar with optional native provider VWAP. Never synthesizes (H+L+C)/3."""

    o: F
    h: F
    l: F
    c: F
    v: int
    vw: F | None = None

    def __post_init__(self) -> None:
        if type(self.v) is not int or self.v < 0:
            raise ValueError("invalid or missing share volume")
        if not all(type(x) in (F, int) for x in (self.o, self.h, self.l, self.c)):
            raise ValueError("use exact prices")
        if not 0 < self.l <= min(self.o, self.c) <= max(self.o, self.c) <= self.h:
            raise ValueError("inconsistent OHLC")
        if self.vw is not None and (type(self.vw) not in (F, int) or self.vw <= 0):
            raise ValueError("invalid native vw")


@dataclass(frozen=True)
class ShortIntent:
    decision: datetime
    slot: datetime
    security: str
    ref: F
    hod: F
    vwap_signal: F | None
    prev_sma10: F
    adr: F
    trigger: str
    tags: tuple[str, ...]
    regime_name: str


@dataclass
class ShortPosition:
    trade_id: str
    security: str
    opened_at: datetime
    opened_day: date
    initial_qty: int
    qty: int
    basis: F
    stop: F
    hod: F
    prev_sma10: F
    target_2r: F | None
    open_fee_total: F
    open_fee_remaining: F
    realized_net: F = F(0)
    borrow_fees_total: F = F(0)
    hold_day_count: int = 1
    scaled_2r: bool = False
    mark: F | None = None
    overdue_unresolved: bool = False
    halted: bool = False
    exit_qty_total: int = 0
    exit_notional_total: F = F(0)
    total_exit_fees: F = F(0)


def parabolic_prescreen(days: tuple[Bar, ...], adr: F) -> F | None:
    """V2.1 §6.4 parabolic extension prescreen on T-1 daily history."""
    if adr is None or type(adr) not in (F, int) or adr <= 0:
        return None
    if len(days) < 150 or any(d is None for d in days[-150:]):
        return None
    # Strictly 3 consecutive positive daily closes.
    if not (days[-1].c > days[-2].c > days[-3].c > days[-4].c):
        return None
    r5 = F(days[-1].c, days[-6].c) - 1
    r10 = F(days[-1].c, days[-11].c) - 1
    if not (r5 >= F(35, 100) or r10 >= F(50, 100)):
        return None
    sma10 = F(sum(d.c for d in days[-10:]), 10)
    d_ext = F(days[-1].c, sma10) - 1
    threshold = max(4 * F(adr), F(25, 100))
    if d_ext < threshold:
        return None
    return d_ext


def cumulative_vwap(bars: tuple[VWAPBar, ...] | list[VWAPBar]) -> F | None:
    """Volume-weighted average of native provider VWAP. Returns None if any bar lacks vw."""
    if not bars:
        return None
    total_v = 0
    total_pv = F(0)
    for b in bars:
        if not isinstance(b, VWAPBar) or b.vw is None or b.v <= 0:
            return None
        total_v += b.v
        total_pv += F(b.vw) * b.v
    if total_v == 0:
        return None
    return total_pv / total_v


def parabolic_short_confirmation(
    session: Session,
    days: tuple[Bar, ...],
    visible: tuple[VWAPBar, ...] | list[VWAPBar],
    adr: F,
    regime_name: str,
    security: str,
) -> ShortIntent | None:
    """Confirm PARABOLIC_SHORT entry trigger on completed 5Min bar."""
    if regime_name not in {"RISK_ON", "RISK_OFF"}:
        return None
    if parabolic_prescreen(days, adr) is None:
        return None
    if len(visible) < 2 or any(b is None for b in visible):
        return None

    orl = visible[0].l
    prev, curr = visible[-2], visible[-1]
    orl_break = prev.c >= orl > curr.c

    vwap_prev = cumulative_vwap(visible[:-1])
    vwap_curr = cumulative_vwap(visible)
    vwap_reject = (
        vwap_prev is not None
        and vwap_curr is not None
        and prev.c < vwap_prev
        and curr.h >= vwap_prev
        and curr.c < vwap_curr
        and curr.c < curr.o
    )

    if not (orl_break or vwap_reject):
        return None
    if orl_break and vwap_reject:
        trigger = "ORL_BREAK"
        tags = ("ORL_BREAK", "VWAP_REJECT")
    elif orl_break:
        trigger = "ORL_BREAK"
        tags = ("ORL_BREAK",)
    else:
        trigger = "VWAP_REJECT"
        tags = ("VWAP_REJECT",)

    end = session.start + len(visible) * STEP
    decision = end + LAG
    slot = session.slot_after(end, decision)
    if slot is None:
        return None

    hod = max(b.h for b in visible)
    prev_sma10 = F(sum(d.c for d in days[-10:]), 10)
    return ShortIntent(
        decision=decision,
        slot=slot,
        security=security,
        ref=curr.c,
        hod=hod,
        vwap_signal=vwap_curr,
        prev_sma10=prev_sma10,
        adr=F(adr),
        trigger=trigger,
        tags=tags,
        regime_name=regime_name,
    )


def _verified_minutes(sec, parent, source, start, as_of, rows):
    """Only a full, same-basis 1Min tape may refine a 5Min protective bar."""
    if not rows or len(rows) != 5 or source is None or source.security != sec or source.frame != "5Min":
        return ()
    minute = timedelta(minutes=1)
    for i, row in enumerate(rows):
        if (not isinstance(row, Revision) or row.source != replace(source, frame="1Min")
                or row.start != start + i * minute or not row.start + minute <= aware(row.seen) <= as_of):
            return ()
    bars = tuple(r.bar for r in rows)
    if (bars[0].o, max(b.h for b in bars), min(b.l for b in bars), bars[-1].c, sum(b.v for b in bars)) != (
            parent.o, parent.h, parent.l, parent.c, parent.v):
        return ()
    return bars


@dataclass
class ShortObservationBook:
    """Physically isolated observation-only short ledger."""

    run_id: str
    costs: Costs
    ledger: str = SHORT_LEDGER
    initial_cash: F = SHORT_INITIAL_CASH
    cash: F = SHORT_INITIAL_CASH
    prev_close_equity: F = SHORT_INITIAL_CASH
    positions: dict[str, ShortPosition] = field(default_factory=dict)
    closed_positions: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    order_log: list[dict] = field(default_factory=list)
    ambiguity_log: list[dict] = field(default_factory=list)
    daily_loss_locked: bool = False
    unknown_mark_lock: bool = False
    consumed: set[tuple[str, date]] = field(default_factory=set)
    borrow_records: dict[date, tuple] = field(default_factory=dict)
    last_bar: datetime | None = None
    path: str = "conservative"
    session_day: date | None = None
    borrow_blocked: bool = False

    def __post_init__(self):
        if (not self.run_id or self.ledger != SHORT_LEDGER or self.initial_cash != SHORT_INITIAL_CASH
                or self.path not in {"conservative", "alternate"}):
            raise ValueError("invalid short book identity")

    def equity(self) -> F | None:
        if self.unknown_mark_lock or self.borrow_blocked:
            return None
        liability = F(0)
        for p in self.positions.values():
            if p.mark is None or p.mark <= 0:
                return None
            liability += p.qty * p.mark
        return self.cash - liability

    def enter(
        self,
        intent: ShortIntent,
        at: datetime,
        ref: F,
        *,
        locate_available: bool = False,
    ) -> bool:
        aware(at)
        if locate_available is not True:
            self.order_log.append({
                "security": intent.security,
                "at": at,
                "status": "NO_LOCATE",
            })
            return False
        if (
            self.daily_loss_locked
            or self.borrow_blocked
            or self.unknown_mark_lock
            or (self.session_day is not None and at.astimezone(ET).date() != self.session_day)
            or any(p.halted for p in self.positions.values())
            or at != intent.slot
            or not (LAG <= at - intent.decision <= STEP - LAG)
            or (intent.security, at.astimezone(ET).date()) in self.consumed
            or (self.last_bar and at < self.last_bar + STEP)
            or intent.security in self.positions
            or len(self.positions) >= SHORT_MAX_POSITIONS
        ):
            self.order_log.append({
                "security": intent.security,
                "at": at,
                "status": "REJECTED_GUARD",
            })
            return False
        if type(ref) not in (F, int) or ref <= 0:
            return False

        entry = self.costs.fill(F(ref), buy=False)
        if intent.vwap_signal is not None and intent.vwap_signal > entry:
            stop = min(intent.hod, intent.vwap_signal)
        else:
            stop = intent.hod
        if stop <= entry or F(stop - entry, entry) > intent.adr:
            self.order_log.append({
                "security": intent.security,
                "at": at,
                "status": "REJECTED_STOP_GEOMETRY",
            })
            return False

        eq = self.equity()
        if eq is None or eq <= 0:
            return False
        budget = min(self.initial_cash, eq)
        # Short proceeds NEVER expand remaining gross capacity.
        existing_gross = sum(
            (p.qty * (p.mark if p.mark is not None else p.basis) for p in self.positions.values()),
            F(0),
        )
        rem_gross = budget * SHORT_GROSS_CAP_PCT - existing_gross
        single_cap = min(budget * SHORT_SINGLE_CAP_PCT, rem_gross)
        if single_cap <= 0:
            return False

        stop_cover = self.costs.fill(stop, buy=True)
        loss_per_share = stop_cover - entry
        high = int(single_cap // entry)
        low = 0
        while low < high:
            q = (low + high + 1) // 2
            fee = self.costs.fee(q)
            if q * loss_per_share + 2 * fee <= budget * SHORT_RISK_PCT and q * entry <= single_cap:
                low = q
            else:
                high = q - 1
        if low == 0:
            self.order_log.append({
                "security": intent.security,
                "at": at,
                "status": "REJECTED_ZERO_QTY",
            })
            return False

        fee = self.costs.fee(low)
        proceeds = low * entry - fee
        self.cash += proceeds
        target_2r = entry - 2 * (stop - entry)
        trade_id = make_short_trade_id(self.run_id, intent.security, at)
        pos = ShortPosition(
            trade_id=trade_id,
            security=intent.security,
            opened_at=at,
            opened_day=at.astimezone(ET).date(),
            initial_qty=low,
            qty=low,
            basis=entry,
            stop=stop,
            hod=intent.hod,
            prev_sma10=intent.prev_sma10,
            target_2r=target_2r,
            open_fee_total=fee,
            open_fee_remaining=fee,
            hold_day_count=1,
            mark=F(ref),
        )
        self.session_day = pos.opened_day
        self.consumed.add((intent.security, pos.opened_day))
        self.positions[intent.security] = pos
        self.events.append({
            "trade_id": trade_id,
            "security": intent.security,
            "at": at,
            "reason": f"SHORT_OPEN:{intent.trigger}",
            "qty": -low,
            "price": entry,
            "fee": fee,
            "cash_delta": proceeds,
            "remaining": low,
            "tags": list(intent.tags),
        })
        self.order_log.append({
            "security": intent.security,
            "trade_id": trade_id,
            "at": at,
            "qty": low,
            "status": "SHORT_FILLED",
        })
        return True

    def _cover(self, pos: ShortPosition, at: datetime, qty: int, ref: F, reason: str) -> F:
        if type(qty) is not int or not (0 < qty <= pos.qty) or ref <= 0:
            raise ValueError("invalid cover qty or price")
        fill = self.costs.fill(F(ref), buy=True)
        fee = self.costs.fee(qty)
        allocated = pos.open_fee_remaining if qty == pos.qty else cents(pos.open_fee_remaining * qty / pos.qty)
        gross = (pos.basis - fill) * qty
        net = gross - fee - allocated
        cost = qty * fill + fee
        # Uncapped loss: cash may legitimately go negative under severe squeeze.
        self.cash -= cost
        pos.open_fee_remaining -= allocated
        pos.realized_net += net
        pos.qty -= qty
        pos.exit_qty_total += qty
        pos.exit_notional_total += qty * fill
        pos.total_exit_fees += fee
        self.events.append({
            "trade_id": pos.trade_id,
            "security": pos.security,
            "at": at,
            "reason": reason,
            "qty": qty,
            "price": fill,
            "fee": fee,
            "allocated_open_fee": allocated,
            "gross_pnl": gross,
            "net_pnl": net,
            "cash_delta": -cost,
            "remaining": pos.qty,
        })
        if pos.qty == 0:
            del self.positions[pos.security]
            self.closed_positions.append({
                "trade_id": pos.trade_id,
                "ledger": self.ledger,
                "security": pos.security,
                "opened_at": pos.opened_at,
                "closed_at": at,
                "initial_qty": pos.initial_qty,
                "avg_entry_price": pos.basis,
                "weighted_exit_price": pos.exit_notional_total / pos.exit_qty_total,
                "open_fee_total": pos.open_fee_total,
                "total_exit_fees": pos.total_exit_fees,
                "borrow_fees_total": pos.borrow_fees_total,
                "realized_net": pos.realized_net,
                "close_reason": reason,
                "observation_only": True,
            })
        return cost

    def _settle_single_bar(
        self,
        pos: ShortPosition,
        bar_start: datetime,
        as_of: datetime,
        bar: VWAPBar | Bar,
        forced_slot: datetime,
        *,
        is_sub_bar: bool = False,
    ) -> None:
        if pos.qty <= 0:
            return
        if pos.overdue_unresolved:
            pos.overdue_unresolved = False
            self._cover(pos, as_of, pos.qty, bar.o, "FORCED_COVER_DAY5_RESUMED")
            return
        if not is_sub_bar and pos.hold_day_count >= SHORT_MAX_HOLD_DAYS and bar_start >= forced_slot:
            self._cover(pos, as_of, pos.qty, bar.o, "FORCED_COVER_DAY5")
            return

        # 1. Open gap checks (deterministic at bar.o).
        if bar.o >= pos.stop:
            self._cover(pos, as_of, pos.qty, bar.o, "STOP_GAP")
            return
        if pos.prev_sma10 is not None and bar.o <= pos.prev_sma10:
            self._cover(pos, as_of, pos.qty, bar.o, "SMA10_GAP")
            return
        if pos.target_2r is not None and not pos.scaled_2r and bar.o <= pos.target_2r:
            scale_qty = pos.qty // 2
            if scale_qty > 0:
                self._cover(pos, as_of, scale_qty, bar.o, "TARGET_2R_GAP")
                pos.scaled_2r = True
                pos.stop = min(pos.stop, pos.basis)
            if pos.qty > 0 and bar.h >= pos.stop:
                self._cover(pos, as_of, pos.qty, pos.stop, "BREAKEVEN_AFTER_2R_GAP")
                return
            if pos.qty > 0 and pos.prev_sma10 is not None and bar.l <= pos.prev_sma10:
                self._cover(pos, as_of, pos.qty, pos.prev_sma10, "SMA10_AFTER_2R_GAP")
                return
            if pos.qty > 0:
                pos.mark = F(bar.c)
            return

        # 2. Intrabar touches.
        hit_stop = bar.h >= pos.stop
        hit_2r = pos.target_2r is not None and not pos.scaled_2r and bar.l <= pos.target_2r
        hit_sma10 = pos.prev_sma10 is not None and bar.l <= pos.prev_sma10

        # Both paths respect deterministic opening gaps and known minute order.
        # Alternate assumes the favorable threshold first where the order is unknowable.
        pre_scale_stop = hit_stop
        if self.path == "alternate" and hit_stop and (hit_sma10 or (hit_2r and pos.qty >= 2)):
            self.ambiguity_log.append({"trade_id": pos.trade_id, "security": pos.security,
                                       "bar_start": bar_start.isoformat(), "rule": "TARGET_FIRST"})
            hit_stop = False
        if hit_stop and (hit_2r or hit_sma10):
            self.ambiguity_log.append({
                "trade_id": pos.trade_id,
                "security": pos.security,
                "bar_start": bar_start.isoformat(),
                "rule": "TC-19_STOP_VS_TARGET_OR_SMA10_CONSERVATIVE",
            })
            self._cover(pos, as_of, pos.qty, pos.stop, "STOP_AMBIGUOUS_CONSERVATIVE")
            return
        if hit_stop:
            self._cover(pos, as_of, pos.qty, pos.stop, "STOP_INTRABAR")
            return
        if hit_2r and hit_sma10:
            # Downward traversal hits the higher price first.
            if pos.prev_sma10 >= pos.target_2r:
                reason = "SMA10_AND_2R_EQUAL" if pos.prev_sma10 == pos.target_2r else "SMA10_BEFORE_2R"
                self._cover(pos, as_of, pos.qty, pos.prev_sma10, reason)
                return
            scale_qty = pos.qty // 2
            if scale_qty > 0:
                self._cover(pos, as_of, scale_qty, pos.target_2r, "TARGET_2R")
                pos.scaled_2r = True
                pos.stop = min(pos.stop, pos.basis)
            if scale_qty > 0 and bar.h >= pos.stop and self.path == "conservative":
                self.ambiguity_log.append({"trade_id": pos.trade_id, "security": pos.security,
                                           "bar_start": bar_start.isoformat(), "rule": "2R_BREAKEVEN_VS_SMA10"})
                self._cover(pos, as_of, pos.qty, pos.stop, "BREAKEVEN_AMBIGUOUS_AFTER_2R")
            elif pos.qty > 0:
                self._cover(pos, as_of, pos.qty, pos.prev_sma10, "SMA10_AFTER_2R")
            return
        if hit_2r:
            scale_qty = pos.qty // 2
            if scale_qty > 0:
                self._cover(pos, as_of, scale_qty, pos.target_2r, "TARGET_2R")
                pos.scaled_2r = True
                pos.stop = min(pos.stop, pos.basis)
                # The original stop/high must occur after 2R on the alternate
                # stop-vs-target path. A closing print above basis also proves a revisit.
                if pos.qty > 0 and bar.h >= pos.stop and (
                    self.path == "conservative" or pre_scale_stop or bar.c >= pos.stop
                ):
                    self.ambiguity_log.append({
                        "trade_id": pos.trade_id,
                        "security": pos.security,
                        "bar_start": bar_start.isoformat(),
                        "rule": "TC-21_2R_AND_BREAKEVEN_CONSERVATIVE",
                    })
                    self._cover(pos, as_of, pos.qty, pos.stop, "BREAKEVEN_AMBIGUOUS_AFTER_2R")
                    return
            if pos.qty > 0:
                pos.mark = F(bar.c)
            return
        if hit_sma10:
            self._cover(pos, as_of, pos.qty, pos.prev_sma10, "SMA10_INTRABAR")
            return
        pos.mark = F(bar.c)

    def settle_bar(
        self,
        session: Session,
        bar_start: datetime,
        bars_by_sec: dict[str, VWAPBar | Bar | None],
        as_of: datetime,
        *,
        sub_bars_by_sec: dict[str, list[Revision]] | None = None,
        sources: dict[str, Source] | None = None,
        confirmed_halts: frozenset[str] = frozenset(),
        confirmed_resumptions: frozenset[str] = frozenset(),
    ) -> None:
        aware(bar_start)
        aware(as_of)
        if as_of != bar_start + STEP + LAG:
            raise Unverified("BAR_NOT_AVAILABLE")
        if (not session.start <= bar_start < session.close or (bar_start - session.start) % STEP
                or (self.last_bar and bar_start <= self.last_bar)
                or any(p.opened_at > bar_start for p in self.positions.values())):
            raise Unverified("BAD_SHORT_BAR_TIME")
        if self.session_day and self.session_day != session.start.date():
            raise Unverified("SHORT_ROLLOVER_REQUIRED")
        for sec, pos in self.positions.items():
            if sec in confirmed_halts and bars_by_sec.get(sec) is not None:
                raise Unverified("CONFLICTING_HALT_EVIDENCE")
            if pos.halted and bars_by_sec.get(sec) is not None and sec not in confirmed_resumptions:
                raise Unverified("UNVERIFIED_RESUMPTION")
        self.session_day = session.start.date()
        self.last_bar = bar_start
        forced_slot = session.close - timedelta(minutes=15)
        for sec in sorted(list(self.positions)):
            pos = self.positions.get(sec)
            if pos is None:
                continue
            bar = bars_by_sec.get(sec)
            if bar is None:
                pos.mark = None
                if sec in confirmed_halts:
                    pos.halted = True
                    if pos.hold_day_count >= SHORT_MAX_HOLD_DAYS and bar_start >= forced_slot:
                        pos.overdue_unresolved = True
                else:
                    self.unknown_mark_lock = True
                continue
            pos.halted = False
            if pos.overdue_unresolved or (pos.hold_day_count >= SHORT_MAX_HOLD_DAYS and bar_start >= forced_slot):
                self._settle_single_bar(pos, bar_start, as_of, bar, forced_slot)
                continue
            subs = _verified_minutes(sec, bar, (sources or {}).get(sec), bar_start, as_of,
                                     (sub_bars_by_sec or {}).get(sec))
            if subs:
                for idx, sb in enumerate(subs):
                    if pos.security not in self.positions:
                        break
                    self._settle_single_bar(pos, bar_start + timedelta(minutes=idx), as_of, sb, forced_slot, is_sub_bar=True)
            else:
                self._settle_single_bar(pos, bar_start, as_of, bar, forced_slot, is_sub_bar=False)

        eq = self.equity()
        if eq is not None and eq - self.prev_close_equity <= SHORT_DAILY_LOSS_LIMIT:
            self.daily_loss_locked = True

    def accrue_overnight_borrow(
        self,
        close_day: date,
        next_trading_day: date,
        close_marks: dict[str, F | None],
        annual_rate: F,
        *,
        sma10_by_sec: dict[str, F],
    ) -> F:
        calendar_days = (next_trading_day - close_day).days
        if calendar_days <= 0:
            raise ValueError("next_trading_day must be strictly after close_day")
        if type(annual_rate) not in (F, int) or annual_rate < 0:
            raise ValueError("invalid annual borrow rate")
        rate = F(annual_rate)
        record = (next_trading_day, rate, tuple(sorted(close_marks.items())), tuple(sorted(sma10_by_sec.items())))
        if close_day in self.borrow_records:
            if record != self.borrow_records[close_day]:
                raise Unverified("CONFLICTING_BORROW_RECORD")
            return F(0)
        days = trading_days_between(close_day, next_trading_day)
        if (self.session_day is not None and close_day != self.session_day):
            raise Unverified("BAD_BORROW_SESSION")
        if ([s.start.date() for s in days] != [close_day, next_trading_day]
                or (self.borrow_records and self.borrow_records[max(self.borrow_records)][0] != close_day)
                or any(pos.opened_day > close_day for pos in self.positions.values())):
            raise Unverified("BAD_BORROW_INTERVAL")
        if any(type(close_marks.get(sec)) not in (F, int) or close_marks[sec] <= 0 for sec in self.positions):
            self.borrow_blocked = True
            raise Unverified("MISSING_BORROW_MARK")
        if any(type(sma10_by_sec.get(sec)) not in (F, int) or sma10_by_sec[sec] <= 0 for sec in self.positions):
            self.borrow_blocked = True
            raise Unverified("MISSING_SHORT_SMA10")
        # Carry closing equity before charging the next session's borrow.
        closing = self.cash - sum((pos.qty * close_marks[sec] for sec, pos in self.positions.items()), F(0))
        total = F(0)
        for sec, pos in sorted(self.positions.items()):
            pos.prev_sma10 = F(sma10_by_sec[sec])
            mark = close_marks[sec]
            pos.mark = F(mark)
            daily_fee = cents(abs(pos.qty * F(mark)) * rate / 360)
            fee = daily_fee * calendar_days
            self.cash -= fee
            pos.borrow_fees_total += fee
            pos.realized_net -= fee
            total += fee
            self.events.append({
                "trade_id": pos.trade_id,
                "security": sec,
                "day": close_day.isoformat(),
                "calendar_days": calendar_days,
                "reason": "BORROW_FEE",
                "qty": 0,
                "fee": fee,
                "cash_delta": -fee,
                "remaining": pos.qty,
            })
            # Advance trading hold day & expire Day-1 2R target.
            pos.hold_day_count += 1
            pos.target_2r = None
        self.borrow_blocked = False
        self.borrow_records[close_day] = record
        self.session_day = next_trading_day
        if not self.unknown_mark_lock:
            self.prev_close_equity = closing
            self.daily_loss_locked = -total <= SHORT_DAILY_LOSS_LIMIT
        return total


def short_tail_stress_report(
    notional_per_pos: F = F(2500),
    max_positions: int = SHORT_MAX_POSITIONS,
) -> dict:
    """Mandatory V2.1 §6.4 / §7.3 tail-risk & borrow stress scenarios (uncapped losses)."""
    n = F(notional_per_pos)
    borrow_scenarios = {}
    for pct in (15, 50, 150):
        daily = cents(n * F(pct, 100) / 360)
        borrow_scenarios[f"{pct}pct_annual"] = {
            "daily_usd": str(float(daily)),
            "daily_exact": f"{daily.numerator}/{daily.denominator}",
            "five_day_usd": str(float(daily * 5)),
        }
    return {
        "observation_only": True,
        "promotable": False,
        "losses_uncapped": True,
        "notional_per_pos_usd": str(n),
        "max_positions": max_positions,
        "scenarios": {
            "UNBORROWABLE_NO_LOCATE": {
                "filled": False,
                "pnl_usd": "0",
                "note": "Fail closed when locate is unavailable.",
            },
            "BORROW_RATES": borrow_scenarios,
            "SINGLE_OVERNIGHT_GAPS": {
                "+30%": f"{float(-n * F(30, 100)):.2f}",
                "+50%": f"{float(-n * F(50, 100)):.2f}",
                "+100%": f"{float(-n * F(100, 100)):.2f}",
            },
            "DUAL_POSITION_SQUEEZE": {
                "two_positions_+50%": f"{float(-max_positions * n * F(50, 100)):.2f}",
            },
            "HALT_RECALL_FORCED_BUYIN": {
                "stressed_gap": "+100%",
                "loss_usd": f"{float(-n):.2f}",
                "note": "Forced buy-in may exceed initial equity; never truncated.",
            },
        },
    }
