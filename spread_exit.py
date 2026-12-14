"""Pure exit decision for one SPXW credit spread, using executable net debit."""

import math
from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_early_close, spx_vertical_flat_by_hm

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
    loss_breach_hits: int = 0
    required_loss_breach_hits: int = 2
    max_stop_spread_pct: float = 0.15


@dataclass(frozen=True)
class ExitDecision:
    close: bool
    reason: str
    estimated_pnl_usd: float | None
    arm_trailing: bool = False
    spot_breach_hits: int = 0
    loss_breach_hits: int = 0
    stops_on_hold: bool = False
    close_short_only: bool = False
    clean_mid_debit: float | None = None
    loss_threshold: float | None = None


def is_spot_invalidated(side: str, spot: float, invalidation_spot: float) -> bool:
    """Return True when spot reaches or crosses the invalidation boundary."""
    if side == "PUT_CREDIT":
        return spot <= invalidation_spot
    if side == "CALL_CREDIT":
        return spot >= invalidation_spot
    raise ValueError("invalid position")


def checked_close_debit(width, short_ask, long_bid, short_bid=None, long_ask=None, slippage=0.0):
    """Validate the raw executable credit-spread close before applying friction."""
    prices = (width, short_ask, long_bid, slippage) + tuple(
        x for x in (short_bid, long_ask) if x is not None
    )
    if any(isinstance(x, bool) or not isinstance(x, (int, float)) or
           not math.isfinite(x) or x < 0 for x in prices) or width <= 0 or short_ask <= 0:
        raise ValueError("invalid closing price")
    if ((short_bid is not None and short_bid > short_ask) or
            (long_ask is not None and long_bid > long_ask)):
        raise ValueError("inverted closing leg quote")
    raw = short_ask - long_bid
    if raw < 0 or raw > width + 0.05 + 1e-9:
        raise ValueError(f"unverified closing debit {raw:.6f} (ask={short_ask}, bid={long_bid}, width={width})")
    return round(raw + slippage, 4)


def evaluate_exit(pos: SpreadPosition, *, short_ask: float | None,
                  long_bid: float | None, spot: float | None, quote_age_seconds: float,
                  now: datetime, data_healthy: bool = True,
                  round_trip_fee_usd: float = 0.0,
                  short_bid: float | None = None,
                  long_ask: float | None = None,
                  slippage_points: float = 0.0,
                  allow_spot_increment: bool = True,
                  allow_loss_increment: bool = True) -> ExitDecision:
    if pos.side not in ("PUT_CREDIT", "CALL_CREDIT") or pos.quantity < 1:
        raise ValueError("invalid position")
    if pos.credit_usd <= 0 or pos.credit_usd >= pos.width_points:
        raise ValueError("invalid opening credit")
    et_dt = now.astimezone(ET)
    et_time = et_dt.time()
    flat_h, flat_m = spx_vertical_flat_by_hm(et_dt.date())
    expired = et_time >= time(flat_h, flat_m)
    time_exit_reason = "TIME_EXIT_EARLY_CLOSE_ET" if is_nyse_early_close(et_dt.date()) else "TIME_EXIT_13_ET"
    if spot is None:
        crossed = False
        next_breach_hits = pos.spot_breach_hits
    else:
        crossed = is_spot_invalidated(pos.side, spot, pos.invalidation_spot)
        if allow_spot_increment:
            next_breach_hits = (pos.spot_breach_hits + 1) if crossed else 0
        else:
            next_breach_hits = pos.spot_breach_hits
    if (not data_healthy or not math.isfinite(quote_age_seconds)
            or not 0 <= quote_age_seconds <= 15 or short_ask is None or long_bid is None):
        # A broker order is never inferred from stale data; operator must resolve a live position.
        return ExitDecision(
            True,
            "URGENT_MANUAL_REVIEW_DATA_FAILURE",
            None,
            spot_breach_hits=pos.spot_breach_hits,
            loss_breach_hits=pos.loss_breach_hits,
        )
    try:
        debit = checked_close_debit(pos.width_points, short_ask, long_bid, short_bid, long_ask, slippage_points)
    except ValueError:
        return ExitDecision(
            True, "URGENT_MANUAL_REVIEW_BAD_QUOTE", None,
            spot_breach_hits=pos.spot_breach_hits, loss_breach_hits=pos.loss_breach_hits,
        )

    pnl = round((pos.credit_usd - debit) * 100 * pos.quantity - round_trip_fee_usd * pos.quantity, 2)
    close_short_only = long_bid == 0.0 and short_ask > 0.0

    clean_mid_debit: float | None = None
    if short_bid is not None and long_ask is not None:
        short_mid = 0.5 * (short_bid + short_ask)
        long_mid = 0.5 * (long_bid + long_ask)
        clean_mid_debit = max(0.0, short_mid - long_mid)
        net_spread_w = (short_ask - short_bid) + (long_ask - long_bid)
        stops_on_hold = (
            short_bid <= 0.0
            or (short_mid > 0.25 and (short_ask - short_bid) / short_mid > pos.max_stop_spread_pct)
            or (clean_mid_debit > 0.50 and net_spread_w / clean_mid_debit > 0.35)
        )
        loss_threshold = min(pos.credit_usd * 2.0, pos.credit_usd + 1.25)
        loss_breached = (not stops_on_hold) and (clean_mid_debit >= loss_threshold)
        loss_reason = "LOSS_LIMIT_1X_CLEAN_MID"
    else:
        stops_on_hold = False
        loss_threshold = pos.credit_usd + 1.25
        loss_breached = debit >= loss_threshold
        loss_reason = "LOSS_LIMIT_125_PER_CONTRACT"

    if stops_on_hold or not allow_loss_increment:
        next_loss_hits = pos.loss_breach_hits
    else:
        next_loss_hits = (pos.loss_breach_hits + 1) if loss_breached else 0

    if expired:
        return ExitDecision(
            True,
            time_exit_reason,
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if crossed and next_breach_hits >= max(1, pos.required_spot_breach_hits):
        return ExitDecision(
            True,
            "SPOT_INVALIDATION",
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if loss_breached and next_loss_hits >= max(1, pos.required_loss_breach_hits):
        return ExitDecision(
            True,
            loss_reason,
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if stops_on_hold:
        return ExitDecision(
            False,
            "HOLD_STOPS_ON_HOLD",
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            stops_on_hold=True,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if debit <= pos.credit_usd * 0.25:
        return ExitDecision(
            True,
            "TAKE_PROFIT_75_PERCENT_CREDIT",
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            close_short_only=close_short_only,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if pos.trailing_armed and debit >= pos.credit_usd * 0.75:
        return ExitDecision(
            True,
            "TRAILING_PROFIT_LOCK_25_PERCENT",
            pnl,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            close_short_only=close_short_only,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    if not pos.trailing_armed and debit <= pos.credit_usd * 0.50:
        return ExitDecision(
            False,
            "HOLD_TRAILING_ARMED",
            pnl,
            arm_trailing=True,
            spot_breach_hits=next_breach_hits,
            loss_breach_hits=next_loss_hits,
            clean_mid_debit=clean_mid_debit,
            loss_threshold=loss_threshold,
        )
    return ExitDecision(
        False,
        "HOLD_SPOT_UNAVAILABLE" if spot is None else "HOLD",
        pnl,
        arm_trailing=False,
        spot_breach_hits=next_breach_hits,
        loss_breach_hits=next_loss_hits,
        clean_mid_debit=clean_mid_debit,
        loss_threshold=loss_threshold,
    )
