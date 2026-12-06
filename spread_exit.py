"""Pure exit decision for one SPXW credit spread, using executable net debit."""

from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class SpreadPosition:
    credit_usd: float  # per share, actual opening fill
    width_points: float
    quantity: int
    side: str  # PUT_CREDIT or CALL_CREDIT
    invalidation_spot: float
    trailing_armed: bool = False
    spot_breach_hits: int = 0
    required_spot_breach_hits: int = 2


@dataclass(frozen=True)
class ExitDecision:
    close: bool
    reason: str
    estimated_pnl_usd: float | None
    arm_trailing: bool = False
    spot_breach_hits: int = 0


def evaluate_exit(pos: SpreadPosition, *, short_ask: float | None,
                  long_bid: float | None, spot: float | None, quote_age_seconds: float,
                  now: datetime, data_healthy: bool = True,
                  round_trip_fee_usd: float = 0.0) -> ExitDecision:
    if pos.side not in ("PUT_CREDIT", "CALL_CREDIT") or pos.quantity < 1:
        raise ValueError("invalid position")
    if pos.credit_usd <= 0 or pos.credit_usd >= pos.width_points:
        raise ValueError("invalid opening credit")
    et_time = now.astimezone(ET).time()
    expired = et_time >= time(13, 0)
    if spot is None:
        crossed = False
        next_breach_hits = pos.spot_breach_hits
    else:
        crossed = spot <= pos.invalidation_spot if pos.side == "PUT_CREDIT" else spot >= pos.invalidation_spot
        next_breach_hits = (pos.spot_breach_hits + 1) if crossed else 0
    if not data_healthy or quote_age_seconds > 15 or short_ask is None or long_bid is None:
        # A broker order is never inferred from stale data; operator must resolve a live position.
        return ExitDecision(True, "URGENT_MANUAL_REVIEW_DATA_FAILURE", None, spot_breach_hits=pos.spot_breach_hits)
    if short_ask < 0 or long_bid < 0:
        return ExitDecision(True, "URGENT_MANUAL_REVIEW_BAD_QUOTE", None, spot_breach_hits=pos.spot_breach_hits)
    debit = max(0.0, short_ask - long_bid)
    pnl = round((pos.credit_usd - debit) * 100 * pos.quantity - round_trip_fee_usd * pos.quantity, 2)
    if expired:
        return ExitDecision(True, "TIME_EXIT_13_ET", pnl, spot_breach_hits=next_breach_hits)
    if debit >= pos.credit_usd + 1.25:
        return ExitDecision(True, "LOSS_LIMIT_125_PER_CONTRACT", pnl, spot_breach_hits=next_breach_hits)
    if crossed and next_breach_hits >= max(1, pos.required_spot_breach_hits):
        return ExitDecision(True, "SPOT_INVALIDATION", pnl, spot_breach_hits=next_breach_hits)
    if debit <= pos.credit_usd * 0.25:
        return ExitDecision(True, "TAKE_PROFIT_75_PERCENT_CREDIT", pnl, spot_breach_hits=next_breach_hits)
    if pos.trailing_armed and debit >= pos.credit_usd * 0.75:
        return ExitDecision(True, "TRAILING_PROFIT_LOCK_25_PERCENT", pnl, spot_breach_hits=next_breach_hits)
    if not pos.trailing_armed and debit <= pos.credit_usd * 0.50:
        return ExitDecision(False, "HOLD_TRAILING_ARMED", pnl, arm_trailing=True, spot_breach_hits=next_breach_hits)
    return ExitDecision(False, "HOLD_SPOT_UNAVAILABLE" if spot is None else "HOLD", pnl, arm_trailing=False, spot_breach_hits=next_breach_hits)
