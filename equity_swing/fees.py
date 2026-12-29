"""Explicit dated regulatory & broker fee schedules using exact Fraction cents.

Per V2.1 §5:
- Each fee rule specifies effective dates, side, calculation basis, rate, min/max
  bounds, and rounds individually to cents with ROUND_HALF_UP.
- Missing or overlapping date rules fail closed (never silently assume zero).
- Built-in SCENARIO_US_EQUITY_REG_2026 is explicitly labeled SCENARIO_ASSUMPTION
  for offline research diagnostics only, not a claim of verified live broker fees.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from fractions import Fraction as F
from hashlib import sha256
import json

from .execution import cents
from .snapshot import Unverified

VALID_SIDES = frozenset({"BUY", "SELL", "BOTH"})
VALID_BASES = frozenset({"notional", "shares"})
VALID_LABELS = frozenset({"SYNTHETIC_ZERO_FEE", "SCENARIO_ASSUMPTION", "VERIFIED_SCHEDULE"})


def _enc_f(val: F | int | None) -> str | None:
    if val is None:
        return None
    frac = F(val)
    return f"{frac.numerator}/{frac.denominator}"


@dataclass(frozen=True)
class FeeRule:
    name: str
    effective_from: date
    effective_to: date
    side: str
    basis: str
    rate: F
    min_fee: F = F(0)
    max_fee: F | None = None

    def __post_init__(self) -> None:
        if not self.name or not isinstance(self.name, str):
            raise ValueError("fee rule name required")
        if self.effective_from > self.effective_to:
            raise ValueError("fee rule effective_from > effective_to")
        if self.side not in VALID_SIDES:
            raise ValueError(f"unsupported fee side: {self.side!r}")
        if self.basis not in VALID_BASES:
            raise ValueError(f"unsupported fee basis: {self.basis!r}")
        if type(self.rate) not in (F, int) or self.rate < 0:
            raise ValueError("fee rate must be non-negative exact Fraction/int")
        if type(self.min_fee) not in (F, int) or self.min_fee < 0:
            raise ValueError("min_fee must be non-negative exact Fraction/int")
        if self.max_fee is not None and (type(self.max_fee) not in (F, int) or self.max_fee < self.min_fee):
            raise ValueError("max_fee must be >= min_fee")

    def matches(self, trade_date: date, side: str) -> bool:
        if not (self.effective_from <= trade_date <= self.effective_to):
            return False
        return self.side == "BOTH" or self.side == side

    def compute(self, qty: int, fill_price: F) -> F:
        if type(qty) is not int or qty <= 0 or fill_price <= 0:
            raise ValueError("invalid qty or fill_price for fee calculation")
        raw = (qty * F(fill_price) * F(self.rate)) if self.basis == "notional" else (qty * F(self.rate))
        bounded = max(F(self.min_fee), raw)
        if self.max_fee is not None:
            bounded = min(F(self.max_fee), bounded)
        return cents(bounded)

    def to_canonical_dict(self) -> dict:
        return {
            "name": self.name,
            "effective_from": self.effective_from.isoformat(),
            "effective_to": self.effective_to.isoformat(),
            "side": self.side,
            "basis": self.basis,
            "rate": _enc_f(self.rate),
            "min_fee": _enc_f(self.min_fee),
            "max_fee": _enc_f(self.max_fee),
        }


@dataclass(frozen=True)
class FeeSchedule:
    profile_id: str
    label: str
    rules: tuple[FeeRule, ...]
    covered_from: date | None = None
    covered_to: date | None = None
    digest: str = ""

    def __post_init__(self) -> None:
        if not self.profile_id or not isinstance(self.profile_id, str):
            raise ValueError("profile_id required")
        if self.label not in VALID_LABELS:
            raise ValueError(f"unsupported fee schedule label: {self.label!r}")
        if (self.covered_from is None) != (self.covered_to is None):
            raise ValueError("covered_from and covered_to must both be set or both None")
        if self.covered_from is not None and self.covered_from > self.covered_to:
            raise ValueError("covered_from > covered_to")
        if self.label != "SYNTHETIC_ZERO_FEE" and self.covered_from is None:
            raise ValueError("non-zero fee schedules require explicit coverage window")

        # Validate no overlapping date windows for identical (name, overlapping side).
        ordered = sorted(self.rules, key=lambda r: (r.name, r.effective_from, r.effective_to))
        for i, a in enumerate(ordered):
            for b in ordered[i + 1:]:
                if a.name != b.name:
                    break
                sides_overlap = a.side == "BOTH" or b.side == "BOTH" or a.side == b.side
                dates_overlap = not (a.effective_to < b.effective_from or b.effective_to < a.effective_from)
                if sides_overlap and dates_overlap:
                    raise ValueError(f"overlapping fee rules for {a.name} ({a.side}/{b.side})")

        if self.label == "SYNTHETIC_ZERO_FEE" and ordered:
            raise ValueError("synthetic zero schedule must have no rules")
        if self.profile_id == "scenario-us-equity-reg-2026-v1":
            if {(r.name, r.side) for r in ordered} != {("SEC_FEE", "SELL"), ("FINRA_TAF", "SELL")}:
                raise ValueError("FEE_SCHEDULE_GAP: missing or unexpected scenario component")
        if self.label != "SYNTHETIC_ZERO_FEE":
            if not ordered:
                raise ValueError("FEE_SCHEDULE_GAP: empty rules")
            for name in {r.name for r in ordered}:
                for side in ("BUY", "SELL"):
                    rules = [r for r in ordered if r.name == name and r.side in (side, "BOTH")]
                    if not rules:
                        continue
                    cursor = self.covered_from.toordinal()
                    for rule in rules:
                        if rule.effective_from.toordinal() > cursor:
                            break
                        cursor = max(cursor, rule.effective_to.toordinal() + 1)
                    if cursor <= self.covered_to.toordinal():
                        raise ValueError(f"FEE_SCHEDULE_GAP: {name} {side}")
        payload = {
            "profile_id": self.profile_id,
            "label": self.label,
            "covered_from": None if self.covered_from is None else self.covered_from.isoformat(),
            "covered_to": None if self.covered_to is None else self.covered_to.isoformat(),
            "rules": [r.to_canonical_dict() for r in ordered],
        }
        computed = sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        ).hexdigest()
        object.__setattr__(self, "digest", computed)

    def calculate(self, trade_date: date, side: str, qty: int, fill_price: F) -> F:
        if side not in ("BUY", "SELL"):
            raise ValueError(f"side must be BUY or SELL, got {side!r}")
        if self.covered_from is not None and not (self.covered_from <= trade_date <= self.covered_to):
            raise Unverified(f"FEE_SCHEDULE_GAP: {trade_date.isoformat()} outside {self.profile_id}")
        total = F(0)
        for rule in self.rules:
            if rule.matches(trade_date, side):
                total += rule.compute(qty, fill_price)
        return total


SYNTHETIC_ZERO_FEES = FeeSchedule(
    profile_id="synthetic-zero-v1",
    label="SYNTHETIC_ZERO_FEE",
    rules=(),
)

# Explicit research scenario schedule (NOT a verified broker live tariff table).
SCENARIO_US_EQUITY_REG_2026 = FeeSchedule(
    profile_id="scenario-us-equity-reg-2026-v1",
    label="SCENARIO_ASSUMPTION",
    covered_from=date(2020, 1, 1),
    covered_to=date(2027, 12, 31),
    rules=(
        FeeRule(
            name="SEC_FEE",
            effective_from=date(2020, 1, 1),
            effective_to=date(2027, 12, 31),
            side="SELL",
            basis="notional",
            rate=F(278, 10_000_000),  # $27.80 per $1,000,000 notional
            min_fee=F(1, 100),        # $0.01
            max_fee=None,
        ),
        FeeRule(
            name="FINRA_TAF",
            effective_from=date(2020, 1, 1),
            effective_to=date(2027, 12, 31),
            side="SELL",
            basis="shares",
            rate=F(166, 1_000_000),   # $0.000166 per share
            min_fee=F(1, 100),        # $0.01
            max_fee=F(83, 10),        # $8.30
        ),
    ),
)

BUILTIN_SCHEDULES: dict[str, FeeSchedule] = {
    SYNTHETIC_ZERO_FEES.profile_id: SYNTHETIC_ZERO_FEES,
    SCENARIO_US_EQUITY_REG_2026.profile_id: SCENARIO_US_EQUITY_REG_2026,
}


def resolve_fee_schedule(profile_id: str | None) -> FeeSchedule | None:
    if profile_id is None:
        return None
    sched = BUILTIN_SCHEDULES.get(profile_id)
    if sched is None:
        raise ValueError(f"unknown fee_schedule profile_id: {profile_id!r}")
    return sched
