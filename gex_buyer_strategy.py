"""GEX Heatmap 0DTE/1DTE directional buyer strategy & dual-track exit engine.

Pure Python standard library implementation porting the 3-layer Heatmap regime/
evolution/archetype scoring model, strict 8% spread cap, notional sizing, and
continuous option + spot ratchet exit rules. No broker orders are ever sent.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import nyse_flat_by_hm, nyse_session_boundaries

ET = ZoneInfo("America/New_York")
STRATEGY_VERSION = "gex-buyer-1.2"
MAX_CONTRACTS_PER_TRADE = 3

DEFAULT_WATCHLIST = (
    "SPY", "QQQ", "IWM", "NVDA", "TSLA",
    "AAPL", "MSFT", "META", "AMZN", "AMD",
    "AVGO", "PLTR", "COIN", "MSTR", "GOOGL",
)
INDEX_TICKERS = {"SPX", "SPXW", "NDX", "QQQ"}

OUTER_WALL_STEPS = 3
PATH_NEG_RATIO = 1.5
PIN_NEAR_PCT = 0.01
PIN_NEG_MULT = 3.0
BIG_NODE_RATIO = 0.43
OUTSIDE_WALL_RATIO = 0.5
MAGNET_MIN_DIST = 0.006
SQ_WALL_VS_NEAR = 0.5
SQ_BELOW_NEG_RATIO = 0.5
SQ_MOMENTUM_15M = 0.003
SQ_PATH_NEG_RATIO = 2.0


class BuyerDataError(ValueError):
    pass


def parse_ts(value: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise BuyerDataError("timestamp required")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise BuyerDataError("timezone offset required")
    return dt


def format_occ_symbol(ticker: str, expiration: str, right: str, strike: float) -> str:
    clean = ticker.strip().upper()
    if not clean.isalnum() or not (1 <= len(clean) <= 6):
        raise BuyerDataError("invalid ticker")
    if right not in ("C", "P"):
        raise BuyerDataError("option right must be C or P")
    if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", expiration):
        raise BuyerDataError("expiration must be YYYY-MM-DD")
    if not math.isfinite(strike) or strike <= 0:
        raise BuyerDataError("invalid strike")
    root = "SPXW" if clean == "SPX" else clean
    return f"{root}{expiration[2:4]}{expiration[5:7]}{expiration[8:10]}{right}{round(strike * 1000):08d}"


@dataclass(frozen=True)
class HeatmapWeights:
    min_index_node_gex_usd: float = 2_500_000.0
    min_stock_node_gex_usd: float = 1_500_000.0
    min_smallcap_node_gex_usd: float = 800_000.0
    spot_gex_scale_factor: float = 8_000.0

    min_dist_cliff_stock: float = 0.0005
    min_dist_cliff_index: float = 0.0010
    min_dist_spring_stock: float = 0.0025
    min_dist_spring_index: float = 0.0015
    max_wall_dist_stock: float = 0.0180
    max_wall_dist_index: float = 0.0080
    min_target_space_stock: float = 0.0100
    min_target_space_index: float = 0.0040
    min_reasonable_disp_stock: float = 0.0040
    min_reasonable_disp_index: float = 0.0020
    min_reward_to_risk_ratio: float = 1.35
    min_stop_loss_spot_pct: float = 0.0080

    local_band_pct: float = 0.030
    trend_driver_max_pos_share: float = 0.45
    range_buffer_min_pos_share: float = 0.65
    speed_bump_mud_min_pos_share: float = 0.72
    stacked_flip_max_gap_pct: float = 0.012
    disordered_min_alternations: int = 4

    node_growing_threshold_pct: float = 8.0
    node_decaying_threshold_pct: float = -10.0

    exhaustion_intraday_ret_pct: float = 0.065
    exhaustion_rebound_from_extreme_pct: float = 0.0025

    base_confirmed_score: float = 58.0
    min_passing_score: float = 55.0

    weight_node_growing: float = +12.0
    # Frozen historical constant (retained unused; unseen Top nodes now map to "UNKNOWN" with 0 bonus)
    weight_node_new: float = +8.0
    weight_node_flat: float = +4.0
    weight_node_decaying_at_wall: float = -16.0
    weight_node_decaying_in_trend: float = -2.0

    weight_regime_mud_or_whipsaw: float = -22.0
    weight_regime_trend_driver_aligned: float = +10.0
    weight_regime_range_buffer_aligned: float = +8.0

    weight_wall_migration_aligned: float = +10.0
    weight_wall_migration_opposed: float = -12.0

    weight_per_same_sign_confluence: float = +6.0
    max_confluence_bonus: float = +12.0
    weight_expiry_sign_conflict: float = -14.0

    weight_mtf_momentum_aligned: float = +8.0

    size_mult_tier_high: float = 1.15
    size_mult_tier_mid: float = 0.85
    size_mult_tier_low: float = 0.50


HW = HeatmapWeights()


@dataclass(frozen=True)
class ExitWeights:
    """Exit weights tuned per 2026-11-30 empirical baseline settings."""

    initial_stop_loss_roi_pct: float = -22.0
    hard_take_profit_roi_pct: float = 150.0
    scale_out_half_roi_pct: float = 80.0
    breakeven_trigger_roi_pct: float = 12.0
    breakeven_floor_roi_pct: float = 3.0
    opening_scalp_lock_ratio: float = 0.85

    tier1_mfe_pct: float = 6.0
    tier1_soft_sl_pct: float = -12.0
    tier2_mfe_pct: float = 10.0
    tier2_soft_sl_pct: float = -5.0
    tier2_base_lock: float = 3.0
    tier2_slope: float = 0.65
    tier3_mfe_pct: float = 20.0
    tier3_base_lock: float = 9.5
    tier3_slope: float = 0.80
    tier4_mfe_pct: float = 40.0
    tier4_base_lock: float = 25.5
    tier4_slope: float = 0.86
    tier5_mfe_pct: float = 80.0
    tier5_base_lock: float = 59.9
    tier5_slope: float = 0.90

    spot_ratchet_m10_cut_risk: float = 0.50
    spot_ratchet_m25_lock_gain: float = 0.50
    spot_ratchet_m40_lock_gain: float = 0.70
    spot_ratchet_m60_lock_gain: float = 0.80

    stage0_0dte_minutes: float = float("inf")
    stage0_0dte_max_mfe_pct: float = 1.0
    stage0_0dte_mae_floor_pct: float = -12.0

    stage1_dead_minutes: float = 18.0
    stage1_dead_max_mfe_pct: float = 4.0
    stage1_dead_mae_floor_pct: float = -17.0

    stage2_stag_minutes: float = 25.0
    stage2_stag_max_mfe_pct: float = 6.0
    stage2_stag_mae_floor_pct: float = -15.0

    max_intraday_hold_minutes: float = 180.0
    eod_0dte_force_close_hhmm: tuple[int, int] = (15, 40)
    stops_on_hold_spread_pct: float = 0.15
    required_stop_confirm_ticks: int = 2
    trailing_stop_confirm_ticks: int = 1
    use_delta_chandelier: bool = True
    chandelier_base_atr: float = 2.4
    chandelier_deep_itm_atr: float = 1.4
    atr_initial_stop_mult: float = 1.3


EW = ExitWeights()


@dataclass
class PositionState:
    position_id: str
    ticker: str
    direction: str
    entry_spot: float
    entry_option_price: float
    initial_stop_loss_spot: float
    stop_loss_spot: float
    target_spot: float
    is_0dte: bool = True
    is_same_day_overnight: bool = False
    is_opening_scalp: bool = False
    quantity: int = 1
    partial_harvested: bool = False

    peak_spot: float = 0.0
    peak_option_price: float = 0.0
    peak_roi_pct: float = 0.0
    soft_stop_level_pct: float = -22.0
    trailing_stop_level_pct: float = -999.0
    breakeven_locked: bool = False
    trailing_active: bool = False
    stop_confirm_hits: int = 0
    spot_stop_hits: int = 0
    entry_atr_5m: float = 0.0


def min_gex(ticker: str, spot: float) -> float:
    if ticker.upper() in INDEX_TICKERS:
        return HW.min_index_node_gex_usd
    return max(HW.min_smallcap_node_gex_usd, min(HW.min_stock_node_gex_usd, spot * HW.spot_gex_scale_factor))


def is_index(ticker: str) -> bool:
    return ticker.upper() in INDEX_TICKERS


def compute_local_gamma_regime(
    cells_t1: list[dict[str, Any]],
    spot: float,
    min_gex_usd: float,
    wall_migration: str = "STABLE",
    w: HeatmapWeights = HW,
) -> tuple[str, float]:
    """Layer 1: Classify +/-3% local Dealer GEX microenvironment into 6 regimes."""
    near_3pct = [
        c for c in cells_t1
        if abs(float(c.get("strike_usd", 0)) - spot) / spot <= w.local_band_pct
    ] or cells_t1
    top6 = sorted(near_3pct, key=lambda c: abs(float(c.get("net_dealer_gex_usd", 0))), reverse=True)[:6]
    top6_pos = sum(float(c.get("net_dealer_gex_usd", 0)) for c in top6 if float(c.get("net_dealer_gex_usd", 0)) > 0)
    top6_neg = sum(abs(float(c.get("net_dealer_gex_usd", 0))) for c in top6 if float(c.get("net_dealer_gex_usd", 0)) < 0)
    top6_abs = top6_pos + top6_neg + 1e-6
    pos_abs_share = top6_pos / top6_abs

    pos_near = [c for c in near_3pct if float(c.get("net_dealer_gex_usd", 0)) > 0]
    neg_near = [c for c in near_3pct if float(c.get("net_dealer_gex_usd", 0)) < 0]
    king_pos = max(pos_near, key=lambda c: float(c.get("net_dealer_gex_usd", 0)), default=None)
    king_neg = min(neg_near, key=lambda c: float(c.get("net_dealer_gex_usd", 0)), default=None)
    kp_k = float(king_pos["strike_usd"]) if king_pos else 0.0
    kn_k = float(king_neg["strike_usd"]) if king_neg else 0.0

    tight_pos = [
        c for c in near_3pct
        if abs(float(c.get("strike_usd", 0)) - spot) / spot <= 0.012
        and float(c.get("net_dealer_gex_usd", 0)) >= min_gex_usd * 0.55
    ]
    has_pos_above = any(float(c["strike_usd"]) > spot * 1.0005 for c in tight_pos)
    has_pos_below = any(float(c["strike_usd"]) < spot * 0.9995 for c in tight_pos)
    is_speed_bump_mud = (
        len(tight_pos) >= 3
        and has_pos_above
        and has_pos_below
        and pos_abs_share >= w.speed_bump_mud_min_pos_share
    )

    near_25pct = sorted(
        [
            c for c in near_3pct
            if abs(float(c.get("strike_usd", 0)) - spot) / spot <= 0.025
            and abs(float(c.get("net_dealer_gex_usd", 0))) >= min_gex_usd * 0.65
        ],
        key=lambda c: float(c.get("strike_usd", 0)),
    )
    sign_alternations = sum(
        1 for i in range(1, len(near_25pct))
        if float(near_25pct[i - 1].get("net_dealer_gex_usd", 0)) * float(near_25pct[i].get("net_dealer_gex_usd", 0)) < 0
    )
    top1_conc = (abs(float(top6[0].get("net_dealer_gex_usd", 0))) / top6_abs) if top6 else 1.0
    is_disordered = (
        (len(near_25pct) >= 5 and sign_alternations >= w.disordered_min_alternations and top1_conc < 0.20)
        or wall_migration == "WHIPSAW"
    )

    is_stacked_flip = False
    if king_pos and king_neg:
        if (
            abs(kp_k - kn_k) / spot <= w.stacked_flip_max_gap_pct
            and abs(spot - 0.5 * (kp_k + kn_k)) / spot <= 0.008
            and float(king_pos["net_dealer_gex_usd"]) >= min_gex_usd * 0.8
            and abs(float(king_neg["net_dealer_gex_usd"])) >= min_gex_usd * 0.8
        ):
            is_stacked_flip = True

    pos_above_abs = sum(float(c.get("net_dealer_gex_usd", 0)) for c in top6 if float(c.get("net_dealer_gex_usd", 0)) > 0 and float(c.get("strike_usd", 0)) > spot * 1.001)
    pos_below_abs = sum(float(c.get("net_dealer_gex_usd", 0)) for c in top6 if float(c.get("net_dealer_gex_usd", 0)) > 0 and float(c.get("strike_usd", 0)) < spot * 0.999)
    has_bidir_buffer = (pos_above_abs >= top6_abs * 0.15 and pos_below_abs >= top6_abs * 0.15)

    if is_speed_bump_mud:
        regime = "SPEED_BUMP_MUD"
    elif is_disordered:
        regime = "DISORDERED_WHIPSAW"
    elif is_stacked_flip:
        regime = "STACKED_FLIP_ZONE"
    elif pos_abs_share <= w.trend_driver_max_pos_share or wall_migration in ("MIGRATING_UP", "MIGRATING_DOWN"):
        regime = "TREND_DRIVER"
    elif pos_abs_share >= w.range_buffer_min_pos_share and has_bidir_buffer:
        regime = "RANGE_BUFFER"
    else:
        regime = "NEUTRAL"

    return regime, round(pos_abs_share, 4)


def compute_structure_confirmation_score(
    structure_type: str,
    local_gamma_regime: str,
    node_growth_state_val: str,
    wall_migration: str,
    reaction_trigger_type: str,
    same_sign_confluences: int,
    has_expiry_conflict: bool,
    tick_ret_5m: float,
    ret_15m: float,
    w: HeatmapWeights = HW,
) -> tuple[float, bool, float]:
    """Compute 0-100 3-Layer Composite Confirmation Score and size multiplier."""
    score = w.base_confirmed_score

    if node_growth_state_val == "GROWING":
        score += w.weight_node_growing
    elif node_growth_state_val == "FLAT":
        score += w.weight_node_flat
    elif node_growth_state_val == "DECAYING":
        if reaction_trigger_type in ("REJECTION_BOUNCE", "REJECTION_DROP"):
            score += w.weight_node_decaying_at_wall
        else:
            score += w.weight_node_decaying_in_trend

    is_bull = structure_type in ("SPRINGBOARD_STRUCTURE", "SHORT_GAMMA_VACUUM_SQUEEZE")
    is_bear = structure_type in ("CLIFF_STRUCTURE", "SHORT_GAMMA_AVALANCHE")

    if local_gamma_regime in ("SPEED_BUMP_MUD", "DISORDERED_WHIPSAW"):
        score += w.weight_regime_mud_or_whipsaw
    elif local_gamma_regime == "TREND_DRIVER" and (
        structure_type in ("SHORT_GAMMA_VACUUM_SQUEEZE", "SHORT_GAMMA_AVALANCHE")
        or reaction_trigger_type in ("TREND_PULLBACK_REJECT", "TREND_PULLBACK_HOLD")
    ):
        score += w.weight_regime_trend_driver_aligned
    elif local_gamma_regime == "RANGE_BUFFER" and structure_type in (
        "SPRINGBOARD_STRUCTURE", "CLIFF_STRUCTURE", "PINNING_MAGNET"
    ):
        score += w.weight_regime_range_buffer_aligned

    if (is_bull and wall_migration == "MIGRATING_UP") or (is_bear and wall_migration == "MIGRATING_DOWN"):
        score += w.weight_wall_migration_aligned
    elif (is_bull and wall_migration == "MIGRATING_DOWN") or (is_bear and wall_migration == "MIGRATING_UP"):
        score += w.weight_wall_migration_opposed

    score += min(w.max_confluence_bonus, same_sign_confluences * w.weight_per_same_sign_confluence)
    if has_expiry_conflict:
        score += w.weight_expiry_sign_conflict

    if (is_bull and tick_ret_5m > 0.0005 and ret_15m > 0.0015) or (
        is_bear and tick_ret_5m < -0.0005 and ret_15m < -0.0015
    ):
        score += w.weight_mtf_momentum_aligned

    score = max(0.0, min(100.0, round(score, 1)))
    passed = score >= w.min_passing_score
    if score >= 75.0:
        size_weight = w.size_mult_tier_high
    elif score >= w.min_passing_score:
        size_weight = w.size_mult_tier_mid
    else:
        size_weight = w.size_mult_tier_low
    return score, passed, size_weight


def compute_continuous_option_ratchet(
    peak_roi_pct: float,
    is_opening_scalp: bool = False,
    w: ExitWeights = EW,
) -> tuple[float, float]:
    M = peak_roi_pct
    if M < w.tier1_mfe_pct:
        soft_sl, trail_floor = w.initial_stop_loss_roi_pct, -999.0
    elif M < w.tier2_mfe_pct:
        soft_sl, trail_floor = w.tier1_soft_sl_pct, -999.0
    elif M < w.tier3_mfe_pct:
        soft_sl = w.tier2_soft_sl_pct
        trail_floor = w.tier2_base_lock + w.tier2_slope * (M - w.tier2_mfe_pct)
    elif M < w.tier4_mfe_pct:
        soft_sl = 0.0
        trail_floor = w.tier3_base_lock + w.tier3_slope * (M - w.tier3_mfe_pct)
    elif M < w.tier5_mfe_pct:
        soft_sl = 0.0
        trail_floor = w.tier4_base_lock + w.tier4_slope * (M - w.tier4_mfe_pct)
    else:
        soft_sl = 0.0
        trail_floor = w.tier5_base_lock + w.tier5_slope * (M - w.tier5_mfe_pct)

    if is_opening_scalp and M >= 22.0:
        trail_floor = max(trail_floor, round(M * w.opening_scalp_lock_ratio, 2))
    return round(soft_sl, 2), round(trail_floor, 2)


def update_spot_ratchet_stop(pos: PositionState, w: ExitWeights = EW) -> float:
    init_sl = pos.initial_stop_loss_spot or pos.stop_loss_spot
    if init_sl <= 0 or pos.is_same_day_overnight:
        return pos.stop_loss_spot
    M = pos.peak_roi_pct
    if pos.direction == "BULLISH":
        if M >= 10.0 and init_sl < pos.entry_spot:
            pos.stop_loss_spot = max(pos.stop_loss_spot, round(init_sl + (pos.entry_spot - init_sl) * w.spot_ratchet_m10_cut_risk, 2))
        if M >= 15.0:
            pos.stop_loss_spot = max(pos.stop_loss_spot, pos.entry_spot)
        if M >= 25.0 and pos.peak_spot > pos.entry_spot:
            pos.stop_loss_spot = max(pos.stop_loss_spot, round(pos.entry_spot + (pos.peak_spot - pos.entry_spot) * w.spot_ratchet_m25_lock_gain, 2))
        if M >= 40.0 and pos.peak_spot > pos.entry_spot:
            pos.stop_loss_spot = max(pos.stop_loss_spot, round(pos.entry_spot + (pos.peak_spot - pos.entry_spot) * w.spot_ratchet_m40_lock_gain, 2))
        if M >= 60.0 and pos.peak_spot > pos.entry_spot:
            pos.stop_loss_spot = max(pos.stop_loss_spot, round(pos.entry_spot + (pos.peak_spot - pos.entry_spot) * w.spot_ratchet_m60_lock_gain, 2))
    elif pos.direction == "BEARISH":
        if M >= 10.0 and init_sl > pos.entry_spot:
            pos.stop_loss_spot = min(pos.stop_loss_spot, round(init_sl - (init_sl - pos.entry_spot) * w.spot_ratchet_m10_cut_risk, 2))
        if M >= 15.0:
            pos.stop_loss_spot = min(pos.stop_loss_spot, pos.entry_spot)
        if M >= 25.0 and pos.peak_spot < pos.entry_spot:
            pos.stop_loss_spot = min(pos.stop_loss_spot, round(pos.entry_spot - (pos.entry_spot - pos.peak_spot) * w.spot_ratchet_m25_lock_gain, 2))
        if M >= 40.0 and pos.peak_spot < pos.entry_spot:
            pos.stop_loss_spot = min(pos.stop_loss_spot, round(pos.entry_spot - (pos.entry_spot - pos.peak_spot) * w.spot_ratchet_m40_lock_gain, 2))
        if M >= 60.0 and pos.peak_spot < pos.entry_spot:
            pos.stop_loss_spot = min(pos.stop_loss_spot, round(pos.entry_spot - (pos.entry_spot - pos.peak_spot) * w.spot_ratchet_m60_lock_gain, 2))
    return pos.stop_loss_spot


def compute_delta_chandelier_stop(
    pos: PositionState,
    atr_5m: float,
    option_delta: float | None = None,
    w: ExitWeights = EW,
) -> float:
    """Underlying Delta-adaptive Chandelier trailing stop (tightens from 2.4 to 1.4 ATR)."""
    if atr_5m <= 0 or not math.isfinite(atr_5m) or pos.peak_spot <= 0:
        return pos.stop_loss_spot
    if option_delta is not None and math.isfinite(option_delta) and 0.0 < abs(option_delta) <= 1.0:
        abs_d = abs(option_delta)
    else:
        abs_d = min(0.85, max(0.50, 0.50 + max(0.0, pos.peak_roi_pct - 25.0) * (0.30 / 95.0)))
    if abs_d <= 0.50:
        mult = w.chandelier_base_atr
    elif abs_d >= 0.80:
        mult = w.chandelier_deep_itm_atr
    else:
        ratio = (abs_d - 0.50) / 0.30
        mult = w.chandelier_base_atr - ratio * (w.chandelier_base_atr - w.chandelier_deep_itm_atr)
    if pos.direction == "BULLISH":
        cand = pos.peak_spot - mult * atr_5m
        return max(pos.stop_loss_spot, cand) if pos.stop_loss_spot > 0 else cand
    if pos.direction == "BEARISH":
        cand = pos.peak_spot + mult * atr_5m
        return min(pos.stop_loss_spot, cand) if pos.stop_loss_spot > 0 else cand
    return pos.stop_loss_spot


def spot_stop_crossed(direction: str, stop: float, spot: float | None) -> bool:
    return spot is not None and stop > 0 and (
        (direction == "BULLISH" and spot <= stop) or (direction == "BEARISH" and spot >= stop)
    )


def validated_mark_prices(bid: Any, ask: Any) -> tuple[float, float | None]:
    """A missing ask is allowed for a bid-only exit. Never discard a crossed ask."""
    if isinstance(bid, bool) or isinstance(ask, bool):
        raise BuyerDataError("invalid closing quote")
    try:
        bid_px = float(bid)
        ask_px = None if ask is None else float(ask)
    except (TypeError, ValueError, OverflowError) as exc:
        raise BuyerDataError("invalid closing quote") from exc
    if not math.isfinite(bid_px) or bid_px < 0:
        raise BuyerDataError("invalid closing bid_usd")
    if ask_px is not None and (not math.isfinite(ask_px) or ask_px < bid_px):
        raise BuyerDataError("invalid or crossed closing ask_usd")
    return bid_px, ask_px


def evaluate_exit_tick(
    pos: PositionState,
    current_spot: float | None,
    current_option_price: float,
    held_minutes: float,
    current_et_hhmm: tuple[int, int] = (14, 0),
    w: ExitWeights = EW,
    *,
    current_option_ask: float | None = None,
    atr_5m: float | None = None,
    option_delta: float | None = None,
    session_date: date | None = None,
    allow_option_stop_increment: bool = True,
    allow_spot_stop_increment: bool = True,
) -> tuple[str, str | None, float]:
    """Dual-track mark-to-market exit engine: HOLD, SCALE_OUT_50, or CLOSE_ALL."""
    current_option_price, current_option_ask = validated_mark_prices(current_option_price, current_option_ask)
    unrealized_roi_pct = round(((current_option_price - pos.entry_option_price) / pos.entry_option_price) * 100.0, 2)

    if pos.peak_spot == 0.0:
        pos.peak_spot = pos.entry_spot
    if current_option_price > pos.peak_option_price:
        pos.peak_option_price = current_option_price
        pos.peak_roi_pct = unrealized_roi_pct
        if current_spot is not None and current_spot > 0:
            pos.peak_spot = current_spot

    stops_on_hold = False
    if current_option_ask is not None and math.isfinite(current_option_ask):
        mid = 0.5 * (current_option_price + current_option_ask)
        stops_on_hold = (
            current_option_price <= 0.0
            or current_option_ask < current_option_price
            or (mid >= 0.25 and (current_option_ask - current_option_price) / mid > w.stops_on_hold_spread_pct)
        )

    eff_atr = float(atr_5m) if (atr_5m is not None and math.isfinite(atr_5m) and atr_5m > 0) else pos.entry_atr_5m
    if eff_atr > 0 and pos.entry_spot > 0:
        if pos.initial_stop_loss_spot <= 0 and pos.stop_loss_spot <= 0:
            init_stop = (
                pos.entry_spot - w.atr_initial_stop_mult * eff_atr
                if pos.direction == "BULLISH"
                else pos.entry_spot + w.atr_initial_stop_mult * eff_atr
            )
            pos.initial_stop_loss_spot = init_stop
            pos.stop_loss_spot = init_stop
        if w.use_delta_chandelier and (pos.peak_roi_pct >= 25.0 or pos.breakeven_locked):
            pos.stop_loss_spot = compute_delta_chandelier_stop(pos, eff_atr, option_delta, w)

    update_spot_ratchet_stop(pos, w)
    if not pos.is_same_day_overnight:
        soft_sl, trail_floor = compute_continuous_option_ratchet(pos.peak_roi_pct, pos.is_opening_scalp, w)
        pos.soft_stop_level_pct = max(pos.soft_stop_level_pct, soft_sl)
        if trail_floor > -900.0:
            pos.breakeven_locked = True
            pos.trailing_active = True
            pos.trailing_stop_level_pct = max(pos.trailing_stop_level_pct, trail_floor)
        elif pos.peak_roi_pct >= w.breakeven_trigger_roi_pct:
            pos.breakeven_locked = True
            pos.trailing_stop_level_pct = max(pos.trailing_stop_level_pct, w.breakeven_floor_roi_pct)

    stop_spot_hit = spot_stop_crossed(pos.direction, pos.stop_loss_spot, current_spot)
    if current_spot is not None and pos.stop_loss_spot > 0:
        if allow_spot_stop_increment:
            pos.spot_stop_hits = (pos.spot_stop_hits + 1) if stop_spot_hit else 0

    target_hit = (
        current_spot is not None
        and pos.target_spot > 0
        and (
            (pos.direction == "BULLISH" and current_spot >= pos.target_spot)
            or (pos.direction == "BEARISH" and current_spot <= pos.target_spot)
        )
    )

    req_hits = max(1, int(w.required_stop_confirm_ticks))

    def _confirm_option_stop(reason: str) -> tuple[str, str | None, float]:
        if allow_option_stop_increment:
            pos.stop_confirm_hits += 1
        if pos.stop_confirm_hits >= req_hits:
            return "CLOSE_ALL", reason, current_option_price
        return "HOLD", "HOLD_STOP_BREACH_1", current_option_price

    if pos.is_same_day_overnight:
        if stop_spot_hit and pos.spot_stop_hits >= req_hits:
            return "CLOSE_ALL", "SPOT_STOP_OVERNIGHT", current_option_price
        if not stops_on_hold and unrealized_roi_pct <= w.initial_stop_loss_roi_pct:
            return _confirm_option_stop("INITIAL_STOP_LOSS_OVERNIGHT")
        pos.stop_confirm_hits = 0 if not stops_on_hold else pos.stop_confirm_hits
        if unrealized_roi_pct >= 60.0 and pos.quantity >= 2 and not pos.partial_harvested:
            pos.partial_harvested = True
            return "SCALE_OUT_50", "SCALE_OUT_50_OVERNIGHT", current_option_price
        return "HOLD", ("HOLD_STOPS_ON_HOLD" if stops_on_hold else None), current_option_price

    eod_flat_hm = (
        nyse_flat_by_hm(session_date, default_hm=w.eod_0dte_force_close_hhmm, lead_minutes=20)
        if session_date is not None
        else w.eod_0dte_force_close_hhmm
    )
    if pos.is_0dte and current_et_hhmm >= eod_flat_hm:
        return "CLOSE_ALL", "EOD_0DTE_CLOSE", current_option_price

    if stop_spot_hit and pos.spot_stop_hits >= req_hits:
        is_spot_be = (
            (pos.direction == "BULLISH" and pos.stop_loss_spot >= pos.entry_spot)
            or (pos.direction == "BEARISH" and pos.stop_loss_spot <= pos.entry_spot)
        )
        return "CLOSE_ALL", ("SPOT_PROFIT_STOP" if is_spot_be else "SPOT_STOP"), current_option_price
    if target_hit:
        return "CLOSE_ALL", "STRUCTURE_TARGET", current_option_price
    if held_minutes >= w.max_intraday_hold_minutes:
        return "CLOSE_ALL", "MAX_HOLD", current_option_price

    if stops_on_hold:
        return "HOLD", "HOLD_STOPS_ON_HOLD", current_option_price

    if pos.is_0dte and held_minutes >= w.stage0_0dte_minutes and pos.peak_roi_pct <= w.stage0_0dte_max_mfe_pct and unrealized_roi_pct <= w.stage0_0dte_mae_floor_pct:
        return _confirm_option_stop("DEAD_MOMENTUM_TRUNCATE_0DTE_8M")
    if held_minutes >= w.stage1_dead_minutes and pos.peak_roi_pct < w.stage1_dead_max_mfe_pct and unrealized_roi_pct <= w.stage1_dead_mae_floor_pct:
        return _confirm_option_stop("DEAD_MOMENTUM_TRUNCATE_10M")
    if held_minutes >= w.stage2_stag_minutes and pos.peak_roi_pct < w.stage2_stag_max_mfe_pct and unrealized_roi_pct <= w.stage2_stag_mae_floor_pct:
        return _confirm_option_stop("THETA_STAGNATION_TRUNCATE_25M")

    if unrealized_roi_pct >= w.scale_out_half_roi_pct and pos.quantity >= 2 and not pos.partial_harvested:
        pos.partial_harvested = True
        pos.breakeven_locked = True
        pos.trailing_stop_level_pct = max(pos.trailing_stop_level_pct, w.breakeven_floor_roi_pct)
        pos.stop_confirm_hits = 0
        return "SCALE_OUT_50", "SCALE_OUT_50", current_option_price

    def _confirm_profit_stop(reason: str) -> tuple[str, str | None, float]:
        if int(w.trailing_stop_confirm_ticks) <= 1:
            pos.stop_confirm_hits = 0
            return "CLOSE_ALL", reason, current_option_price
        pos.stop_confirm_hits += 1
        if pos.stop_confirm_hits >= int(w.trailing_stop_confirm_ticks):
            return "CLOSE_ALL", reason, current_option_price
        return "HOLD", "HOLD_STOP_BREACH_1", current_option_price

    if unrealized_roi_pct >= w.hard_take_profit_roi_pct:
        return "CLOSE_ALL", "HARD_TP_CAP", current_option_price
    if pos.trailing_active and unrealized_roi_pct <= pos.trailing_stop_level_pct:
        return _confirm_profit_stop("TRAILING_STOP")
    if pos.breakeven_locked and unrealized_roi_pct <= w.breakeven_floor_roi_pct:
        return _confirm_profit_stop("BREAKEVEN_STOP")
    if pos.soft_stop_level_pct > w.initial_stop_loss_roi_pct and unrealized_roi_pct <= pos.soft_stop_level_pct:
        return _confirm_option_stop("RATCHET_SOFT_STOP")
    if not pos.breakeven_locked and unrealized_roi_pct <= w.initial_stop_loss_roi_pct:
        return _confirm_option_stop("INITIAL_STOP_LOSS")

    if allow_option_stop_increment:
        pos.stop_confirm_hits = 0
    return "HOLD", None, current_option_price


@dataclass(frozen=True)
class HeatmapFrame:
    ticker: str
    bucket_at: datetime
    session_date_et: str
    spot: float
    exp: str
    is_0dte: bool
    cells: tuple[tuple[float, float], ...]
    by_exp: dict[str, dict[float, float]]
    listed_strikes: tuple[float, ...]


@dataclass(frozen=True)
class IntradayContext:
    spot: float
    open_spot: float
    vwap: float
    intraday_ret: float
    tick_ret_5m: float | None
    ret_15m: float | None
    day_high: float
    day_low: float
    n_frames: int


@dataclass(frozen=True)
class _StructureCandidate:
    structure_type: str
    direction: str
    acting_strike: float
    acting_gex: float
    target_strike: float
    wall_dist: float | None
    target_space: float
    rr: float
    trigger: str
    notes: str


@dataclass(frozen=True)
class BuyerCandidate:
    ticker: str
    bucket_at: str
    session_date_et: str
    direction: str
    right: str
    structure_type: str
    score: float
    expiration: str
    is_0dte: bool
    spot_usd: float
    strike_usd: float
    contract_symbol: str
    parity_symbol: str
    stop_loss_spot: float
    target_spot: float
    regime: str
    node_growth: str
    wall_migration: str
    confluence: int
    conflict: bool
    notes: str


def parse_heatmap_frame(
    ticker: str,
    response: dict[str, Any],
    now: datetime,
    *,
    check_freshness: bool = True,
    enforce_causal: bool = True,
    max_dte: int = 7,
) -> HeatmapFrame:
    """Validate and normalize one Nightwatch Heatmap snapshot into HeatmapFrame."""
    if not isinstance(response, dict) or response.get("_meta", {}).get("stale"):
        raise BuyerDataError("heatmap response stale or invalid")
    data = response.get("data")
    if not isinstance(data, dict):
        raise BuyerDataError("heatmap response lacks data")
    if str(data.get("ticker", "")).upper() != ticker.upper():
        raise BuyerDataError("heatmap ticker mismatch")
    now_et = now.astimezone(ET)
    today_str = now_et.date().isoformat()
    if data.get("session_date_et") != today_str:
        raise BuyerDataError("heatmap session date mismatch")
    raw_bucket = data.get("bucket_at") or data.get("generated_at", "")
    bucket_at = parse_ts(str(raw_bucket))
    if enforce_causal and now < bucket_at + timedelta(minutes=5):
        raise BuyerDataError("heatmap bucket unavailable causally")
    if check_freshness:
        if now - bucket_at > timedelta(minutes=11):
            raise BuyerDataError("heatmap bucket unavailable or stale")
    raw_spot = data.get("spot_usd")
    if isinstance(raw_spot, bool) or raw_spot is None:
        raise BuyerDataError("missing spot_usd")
    spot = float(raw_spot)
    if not math.isfinite(spot) or spot <= 0:
        raise BuyerDataError("invalid spot_usd")

    by_exp: dict[str, dict[float, float]] = {}
    for c in data.get("cells") or []:
        if not isinstance(c, dict):
            continue
        exp = c.get("expiration")
        k_raw = c.get("strike_usd")
        g_raw = c.get("net_dealer_gex_usd")
        if not isinstance(exp, str) or isinstance(k_raw, bool) or isinstance(g_raw, bool):
            continue
        try:
            k, g = float(k_raw), float(g_raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(k) and k > 0 and math.isfinite(g) and g != 0:
            by_exp.setdefault(exp, {})[k] = g

    if not by_exp:
        raise BuyerDataError("no valid heatmap cells")

    today_d = now_et.date()
    eligible: list[tuple[date, str]] = []
    for exp_str in data.get("expirations") or by_exp.keys():
        if not isinstance(exp_str, str) or exp_str not in by_exp:
            continue
        try:
            exp_d = date.fromisoformat(exp_str)
        except ValueError:
            continue
        dte = (exp_d - today_d).days
        if 0 <= dte <= max_dte:
            eligible.append((exp_d, exp_str))
    if not eligible:
        raise BuyerDataError(f"no heatmap expiration within 0..{max_dte} DTE")
    eligible.sort()
    chosen_d, chosen_exp = eligible[0]
    cells = tuple(sorted(by_exp[chosen_exp].items()))
    if len(cells) < 4:
        raise BuyerDataError("insufficient visible heatmap nodes")
    strikes = tuple(k for k, _ in cells)
    return HeatmapFrame(
        ticker=ticker.upper(),
        bucket_at=bucket_at,
        session_date_et=today_str,
        spot=spot,
        exp=chosen_exp,
        is_0dte=(chosen_d == today_d),
        cells=cells,
        by_exp=by_exp,
        listed_strikes=strikes,
    )


def _pick_reference(history: list[HeatmapFrame], cur_t: datetime, lo_s: float, hi_s: float, target_s: float) -> HeatmapFrame | None:
    best: HeatmapFrame | None = None
    best_err = float("inf")
    for fr in history:
        dt_s = (cur_t - fr.bucket_at).total_seconds()
        if lo_s <= dt_s <= hi_s:
            err = abs(dt_s - target_s)
            if err < best_err:
                best = fr
                best_err = err
    return best


def _build_context(history: list[HeatmapFrame]) -> IntradayContext:
    cur = history[-1]
    spots = [f.spot for f in history]
    prev = None
    for fr in reversed(history[:-1]):
        if (cur.bucket_at - fr.bucket_at).total_seconds() >= 180:
            prev = fr
            break
    r15 = _pick_reference(history[:-1], cur.bucket_at, 660, 1500, 900)
    return IntradayContext(
        spot=cur.spot,
        open_spot=history[0].spot,
        vwap=sum(spots) / len(spots),
        intraday_ret=cur.spot / history[0].spot - 1.0,
        tick_ret_5m=(cur.spot / prev.spot - 1.0) if prev else None,
        ret_15m=(cur.spot / r15.spot - 1.0) if r15 else None,
        day_high=max(spots),
        day_low=min(spots),
        n_frames=len(history),
    )


def node_growth_state(history: list[HeatmapFrame], strike: float, current_abs_gex: float | None = None) -> str:
    if not history:
        return "UNKNOWN"
    cur = history[-1]
    cur_map = dict(cur.cells)
    g_now = cur_map.get(strike)
    if g_now is None:
        if current_abs_gex is None:
            return "UNKNOWN"
        g_now_abs = abs(current_abs_gex)
    else:
        g_now_abs = abs(g_now)
    ref = _pick_reference(history[:-1], cur.bucket_at, 540, 1600, 900)
    if ref is None or ref.exp != cur.exp:
        return "UNKNOWN"
    g_prev = dict(ref.cells).get(strike)
    if g_prev is None:
        return "UNKNOWN"
    pct = (g_now_abs - abs(g_prev)) / (abs(g_prev) + 1e-6) * 100.0
    if pct >= HW.node_growing_threshold_pct:
        return "GROWING"
    if pct <= HW.node_decaying_threshold_pct:
        return "DECAYING"
    return "FLAT"


def _king_pos(cells: tuple[tuple[float, float], ...]) -> float | None:
    pos = [(k, g) for k, g in cells if g > 0]
    return max(pos, key=lambda c: c[1])[0] if pos else None


def _walls(cells: tuple[tuple[float, float], ...], spot: float, gmin: float):
    above = [(k, g) for k, g in cells if g >= gmin and k > spot]
    below = [(k, g) for k, g in cells if g >= gmin and k <= spot]
    return (
        min(above, key=lambda c: c[0]) if above else None,
        max(below, key=lambda c: c[0]) if below else None,
    )


def wall_migration_state(history: list[HeatmapFrame], gmin: float | None = None) -> str:
    if len(history) < 2:
        return "STABLE"
    cur = history[-1]
    gmin_val = gmin if gmin is not None else min_gex(cur.ticker, cur.spot)
    last6 = [f for f in history[-6:] if f.exp == cur.exp]
    kps = [_king_pos(f.cells) for f in last6]
    jumps: list[int] = []
    for a, b in zip(kps, kps[1:]):
        if a is not None and b is not None and abs(b - a) / cur.spot > 0.003:
            jumps.append(1 if b > a else -1)
    if len(jumps) >= 2 and 1 in jumps and -1 in jumps:
        return "WHIPSAW"
    ref = _pick_reference(history[:-1], cur.bucket_at, 600, 2100, 1800)
    if ref is None or ref.exp != cur.exp:
        return "STABLE"
    kp_now, kp_ref = _king_pos(cur.cells), _king_pos(ref.cells)
    ceil_now, floor_now = _walls(cur.cells, cur.spot, gmin_val)
    ceil_ref, floor_ref = _walls(ref.cells, ref.spot, gmin_val)
    up_struct = (
        (kp_now is not None and kp_ref is not None and kp_now > kp_ref)
        or (floor_now is not None and floor_ref is not None and floor_now[0] > floor_ref[0])
        or (ceil_ref is not None and ceil_now is None)
    )
    down_struct = (
        (kp_now is not None and kp_ref is not None and kp_now < kp_ref)
        or (ceil_now is not None and ceil_ref is not None and ceil_now[0] < ceil_ref[0])
    )
    if up_struct and cur.spot > 1.001 * ref.spot:
        return "MIGRATING_UP"
    if down_struct and cur.spot < 0.999 * ref.spot:
        return "MIGRATING_DOWN"
    return "STABLE"


def multi_expiry_confluence(frame: HeatmapFrame, strike: float, sign: int | None = None) -> tuple[int, bool]:
    g0 = dict(frame.cells).get(strike)
    ref_sign = sign if sign is not None else (1 if (g0 or 0) > 0 else -1 if (g0 or 0) < 0 else 0)
    if ref_sign == 0:
        return 0, False
    later = sorted(e for e in frame.by_exp if e > frame.exp)[:2]
    same, conflict = 0, False
    for idx, exp in enumerate(later):
        g = frame.by_exp[exp].get(strike)
        if g is None:
            continue
        if g * ref_sign > 0:
            same += 1
        elif idx == 0 and g * ref_sign < 0:
            conflict = True
    return same, conflict


def _trunc_floors(cells: tuple[tuple[float, float], ...]) -> tuple[float, float]:
    pos = [g for _, g in cells if g > 0]
    neg = [abs(g) for _, g in cells if g < 0]
    return (min(pos) if len(pos) >= 8 else 0.0), (min(neg) if len(neg) >= 8 else 0.0)


def _strike_step(cells: tuple[tuple[float, float], ...], spot: float) -> float:
    ks = sorted({k for k, _ in cells if abs(k / spot - 1.0) <= 0.05})
    diffs = [round(b - a, 4) for a, b in zip(ks, ks[1:]) if b - a > 1e-9]
    return min(diffs) if diffs else spot * 0.005


def _outer_bigger_wall(cells: tuple[tuple[float, float], ...], wall_k: float, wall_g: float, step: float, above: bool):
    if above:
        cand = [(k, g) for k, g in cells if wall_k < k <= wall_k + OUTER_WALL_STEPS * step + 1e-6 and g > wall_g]
    else:
        cand = [(k, g) for k, g in cells if wall_k - OUTER_WALL_STEPS * step - 1e-6 <= k < wall_k and g > wall_g]
    return max(cand, key=lambda x: x[1]) if cand else None


def _outside_wall_ok(cells: tuple[tuple[float, float], ...], wall_k: float, wall_g: float, above: bool) -> tuple[bool, str]:
    out = [(k, g) for k, g in cells if g > 0 and ((k > wall_k) if above else (k < wall_k))]
    if not out:
        return True, ""
    k, g = max(out, key=lambda x: x[1])
    if wall_g < OUTSIDE_WALL_RATIO * g:
        return False, f"acting wall {wall_k:g} weaker than 50% of outside max wall {k:g}"
    return True, ""


def _magnet_ok(cells: tuple[tuple[float, float], ...], history: list[HeatmapFrame], spot: float, wall_k: float, d_wall: float, above: bool) -> tuple[bool, str]:
    if d_wall <= MAGNET_MIN_DIST:
        return True, ""
    side = [(k, g) for k, g in cells if g > 0 and ((k > spot) if above else (k < spot)) and abs(k / spot - 1.0) <= 0.045]
    if not side or max(side, key=lambda x: x[1])[0] != wall_k:
        return True, ""
    gs = node_growth_state(history, wall_k) if history else "UNKNOWN"
    if gs == "GROWING":
        return False, f"distant wall {wall_k:g} growing ({gs}); magnet pull risk"
    return True, ""


def _next_big_positive(cells: tuple[tuple[float, float], ...], spot: float, acting_gex: float, gmin: float, below: bool):
    thr = max(0.85 * gmin, BIG_NODE_RATIO * abs(acting_gex))
    if below:
        cand = [(k, g) for k, g in cells if g >= thr and k < spot and (spot - k) / spot <= 0.045]
        return max(cand, key=lambda x: x[0]) if cand else None
    cand = [(k, g) for k, g in cells if g >= thr and k > spot and (k - spot) / spot <= 0.045]
    return min(cand, key=lambda x: x[0]) if cand else None


def _path_ok(cells: tuple[tuple[float, float], ...], spot: float, target: float, gmin: float) -> tuple[bool, str]:
    lo, hi = sorted((spot, target))
    path = [(k, g) for k, g in cells if lo < k < hi and abs(g) >= gmin]
    neg = [(k, g) for k, g in path if g < 0]
    pos = [(k, g) for k, g in path if g > 0]
    if not neg:
        return False, f"no significant negative GEX fuel between spot and target {target:g}"
    ns, ps = sum(-g for _, g in neg), sum(g for _, g in pos)
    if ps > 0 and ns < PATH_NEG_RATIO * ps:
        return False, f"negative path GEX {ns / 1e6:.1f}M < {PATH_NEG_RATIO}x positive {ps / 1e6:.1f}M"
    return True, f"path neg {ns / 1e6:.1f}M / pos {ps / 1e6:.1f}M"


def _pin_veto(cells: tuple[tuple[float, float], ...], spot: float, target: float, wall_g: float) -> tuple[bool, str]:
    if not cells or not wall_g:
        return False, ""
    lo, hi = sorted((spot, target))
    cand = [(k, g) for k, g in cells if g < 0 and (lo < k < hi or abs(k - spot) / spot <= PIN_NEAR_PCT)]
    if not cand:
        return False, ""
    k, g = min(cand, key=lambda x: x[1])
    if abs(g) >= PIN_NEG_MULT * abs(wall_g):
        return True, f"pinning risk at negative node {k:g} >= 3x wall"
    return False, ""


def _gatekeeper(cells: tuple[tuple[float, float], ...], spot: float, target: float, acting_gex: float, gmin: float, bullish: bool, idx: bool) -> tuple[bool, float, str]:
    thr = max(0.85 * gmin, 0.45 * abs(acting_gex))
    if bullish:
        gk = [(k, g) for k, g in cells if spot < k < target and g >= thr]
        near = min(gk, key=lambda c: c[0]) if gk else None
    else:
        gk = [(k, g) for k, g in cells if target < k < spot and g >= thr]
        near = max(gk, key=lambda c: c[0]) if gk else None
    if not near:
        return False, target, ""
    d = abs(near[0] - spot) / spot
    veto_d = HW.min_reasonable_disp_index if idx else HW.min_reasonable_disp_stock
    move_d = HW.min_target_space_index if idx else HW.min_target_space_stock
    if d < veto_d:
        return True, target, f"intermediate wall {near[0]:g} too close ({d * 100:.2f}%)"
    if d >= move_d:
        return False, near[0], f"target adjusted to gatekeeper {near[0]:g}"
    return False, target, ""


def _gap_ok(cells: tuple[tuple[float, float], ...], spot: float, target: float) -> tuple[bool, str]:
    lo, hi = sorted((spot, target))
    if any(lo < k < hi for k, _ in cells):
        return True, ""
    return False, f"no heatmap strike between spot {spot:g} and target {target:g}"


def _stop_risk(wall_dist: float | None) -> float:
    if wall_dist is None:
        return HW.min_stop_loss_spot_pct
    return max(HW.min_stop_loss_spot_pct, min(wall_dist, 0.012) + 0.003)


def _find_cliff(ticker: str, fr: HeatmapFrame, cx: IntradayContext, gmin: float, migration: str, history: list[HeatmapFrame]) -> tuple[_StructureCandidate | None, str]:
    S, cells, idx = fr.spot, fr.cells, is_index(ticker)
    ceil, _ = _walls(cells, S, gmin)
    if not ceil:
        return None, "no significant positive ceiling above spot"
    d_ceil = (ceil[0] - S) / S
    strong_bear = cx.intraday_ret <= -0.012 and S <= 0.995 * cx.vwap
    max_d = HW.max_wall_dist_index if idx else (0.027 if strong_bear else HW.max_wall_dist_stock)
    min_d = HW.min_dist_cliff_index if idx else HW.min_dist_cliff_stock
    if not (min_d <= d_ceil <= max_d):
        return None, f"ceiling distance {d_ceil * 100:.2f}% out of range"
    step = _strike_step(cells, S)
    if _outer_bigger_wall(cells, ceil[0], ceil[1], step, above=True):
        return None, "larger positive wall within 3 strikes outside ceiling"
    ok, note = _outside_wall_ok(cells, ceil[0], ceil[1], above=True)
    if not ok:
        return None, note
    ok, note = _magnet_ok(cells, history, S, ceil[0], d_ceil, above=True)
    if not ok:
        return None, note
    min_sp = HW.min_target_space_index if idx else HW.min_target_space_stock
    sup = _next_big_positive(cells, S, ceil[1], gmin, below=True)
    if sup is None:
        return None, "no large positive support target below within 4.5%"
    space = (S - sup[0]) / S
    if space < min_sp:
        return None, f"downside space {space * 100:.2f}% below min {min_sp * 100:.1f}%"
    ok, path_note = _path_ok(cells, S, sup[0], gmin)
    if not ok:
        return None, path_note
    veto_pin, pin_note = _pin_veto(cells, S, sup[0], ceil[1])
    if veto_pin:
        return None, pin_note
    rr = space / _stop_risk(d_ceil)
    if rr < HW.min_reward_to_risk_ratio:
        return None, f"R:R {rr:.2f} < {HW.min_reward_to_risk_ratio}"
    if any(g >= gmin and k < S and (S - k) / S <= 0.0045 for k, g in cells):
        return None, "strong positive floor within 0.45% below spot"
    veto_gk, target, gk_note = _gatekeeper(cells, S, sup[0], ceil[1], gmin, False, idx)
    if veto_gk:
        return None, gk_note
    ok, gap_note = _gap_ok(cells, S, target)
    if not ok:
        return None, gap_note
    t5, t15 = cx.tick_ret_5m, cx.ret_15m
    if t5 is None or t15 is None:
        return None, "insufficient 5m/15m return context"
    if t5 > 0.0025 and t15 > 0.0035:
        return None, "upward impulse breakout blocks bearish cliff"
    trig1 = t5 <= 0.0005 and (t15 <= 0.0005 or S <= cx.vwap or migration == "MIGRATING_DOWN")
    trig2 = cx.intraday_ret <= -0.012 and S <= 0.995 * cx.vwap and t5 <= 0.0025
    if not (trig1 or trig2):
        return None, "no bearish rejection or trend pullback confirmation"
    trigger = "REJECTION_DROP" if d_ceil <= 0.006 else "TREND_PULLBACK_REJECT"
    return _StructureCandidate(
        "CLIFF_STRUCTURE", "BEARISH", ceil[0], ceil[1], target, d_ceil, space, rr, trigger,
        f"Ceiling {ceil[0]:g} ({d_ceil * 100:.2f}%) -> Target {target:g} | {path_note} | R:R {rr:.2f}"
        + (f" | {gk_note}" if gk_note else ""),
    ), ""


def _find_springboard(ticker: str, fr: HeatmapFrame, cx: IntradayContext, gmin: float, migration: str, history: list[HeatmapFrame]) -> tuple[_StructureCandidate | None, str]:
    S, cells, idx = fr.spot, fr.cells, is_index(ticker)
    ceil, floor = _walls(cells, S, gmin)
    if not floor:
        return None, "no significant positive floor below spot"
    g_ceil = ceil[1] if ceil else 0.0
    if floor[1] <= 1.2 * g_ceil:
        return None, "floor not >= 1.2x overhead ceiling"
    d_floor = (S - floor[0]) / S
    min_d = HW.min_dist_spring_index if idx else HW.min_dist_spring_stock
    max_d = HW.max_wall_dist_index if idx else HW.max_wall_dist_stock
    if not (min_d <= d_floor <= max_d):
        return None, f"floor distance {d_floor * 100:.2f}% out of range"
    step = _strike_step(cells, S)
    if _outer_bigger_wall(cells, floor[0], floor[1], step, above=False):
        return None, "larger positive wall within 3 strikes below floor"
    ok, note = _outside_wall_ok(cells, floor[0], floor[1], above=False)
    if not ok:
        return None, note
    ok, note = _magnet_ok(cells, history, S, floor[0], d_floor, above=False)
    if not ok:
        return None, note
    min_sp = HW.min_target_space_index if idx else HW.min_target_space_stock
    res = _next_big_positive(cells, S, floor[1], gmin, below=False)
    if res is None:
        return None, "no large positive resistance target above within 4.5%"
    space = (res[0] - S) / S
    if space < min_sp:
        return None, f"upside space {space * 100:.2f}% below min {min_sp * 100:.1f}%"
    ok, path_note = _path_ok(cells, S, res[0], gmin)
    if not ok:
        return None, path_note
    veto_pin, pin_note = _pin_veto(cells, S, res[0], floor[1])
    if veto_pin:
        return None, pin_note
    rr = space / _stop_risk(d_floor)
    if rr < HW.min_reward_to_risk_ratio:
        return None, f"R:R {rr:.2f} < {HW.min_reward_to_risk_ratio}"
    if any(g >= gmin and k > S and (k - S) / S <= 0.0045 for k, g in cells):
        return None, "strong positive ceiling within 0.45% above spot"
    veto_gk, target, gk_note = _gatekeeper(cells, S, res[0], floor[1], gmin, True, idx)
    if veto_gk:
        return None, gk_note
    ok, gap_note = _gap_ok(cells, S, target)
    if not ok:
        return None, gap_note
    t5, t15 = cx.tick_ret_5m, cx.ret_15m
    if t5 is None or t15 is None:
        return None, "insufficient 5m/15m return context"
    if cx.n_frames < 3 or not (cx.intraday_ret >= 0.0005 or migration == "MIGRATING_UP"):
        return None, "catching falling knife disallowed"
    if not (t5 >= -0.0005 and t15 >= -0.0005):
        return None, "no bullish stabilization confirmation"
    if d_floor <= 0.006:
        gs = node_growth_state(history, floor[0])
        if gs != "GROWING" and t5 < 0.0010:
            return None, "near floor without wall growth or 5m bounce"
    trigger = "REJECTION_BOUNCE" if d_floor <= 0.006 else "TREND_PULLBACK_HOLD"
    return _StructureCandidate(
        "SPRINGBOARD_STRUCTURE", "BULLISH", floor[0], floor[1], target, d_floor, space, rr, trigger,
        f"Floor {floor[0]:g} ({d_floor * 100:.2f}%) -> Target {target:g} | {path_note} | R:R {rr:.2f}"
        + (f" | {gk_note}" if gk_note else ""),
    ), ""


def _purple_to_yellow_channel(
    cells: tuple[tuple[float, float], ...],
    spot: float,
    gmin: float,
    *,
    below: bool,
) -> tuple[float, float, float, float] | None:
    """Find dominant negative GEX ('Purple') paired with outer positive GEX ('Yellow') magnet."""
    if spot <= 0:
        return None
    if below:
        neg_nodes = [(k, g) for k, g in cells if g <= -gmin and k < spot and (spot - k) / spot <= 0.035]
        if not neg_nodes:
            return None
        pk, pg = min(neg_nodes, key=lambda c: c[1])
        pos_outer = [(k, g) for k, g in cells if g >= max(gmin, 0.50 * abs(pg)) and k < pk]
        if not pos_outer:
            return None
        yk, yg = max(pos_outer, key=lambda c: c[1])
        return pk, pg, yk, yg
    neg_nodes = [(k, g) for k, g in cells if g <= -gmin and k > spot and (k - spot) / spot <= 0.035]
    if not neg_nodes:
        return None
    pk, pg = min(neg_nodes, key=lambda c: c[1])
    pos_outer = [(k, g) for k, g in cells if g >= max(gmin, 0.50 * abs(pg)) and k > pk]
    if not pos_outer:
        return None
    yk, yg = max(pos_outer, key=lambda c: c[1])
    return pk, pg, yk, yg


def _find_avalanche(
    ticker: str,
    fr: HeatmapFrame,
    cx: IntradayContext,
    gmin: float,
    regime: str,
    history: list[HeatmapFrame],
    clock_et: time | None = None,
) -> tuple[_StructureCandidate | None, str]:
    """Downside Purple->Yellow vacuum waterfall (Playbook VACUUM_TO_MAGNET_INTRADAY)."""
    S, cells, idx = fr.spot, fr.cells, is_index(ticker)
    if regime == "RANGE_BUFFER":
        return None, "RANGE_BUFFER regime"
    chan = _purple_to_yellow_channel(cells, S, gmin, below=True)
    if chan is None:
        return None, "no below Purple->Yellow vacuum channel"
    pk, pg, yk, yg = chan
    if clock_et is not None and clock_et > time(10, 30):
        if node_growth_state(history, pk) == "GROWING":
            return None, "post-10:30 purple GEX expansion favors pin (2.1% breakout)"
    if any(yk < k < S and g >= max(gmin, 0.25 * yg) for k, g in cells):
        return None, "intermediate positive floor blocks avalanche"
    veto_pin, pin_note = _pin_veto(cells, S, yk, yg)
    if veto_pin:
        return None, pin_note
    run = (S - yk) / S
    min_sp = HW.min_target_space_index if idx else 0.012
    if not (min_sp <= run <= 0.055):
        return None, f"avalanche runway {run * 100:.2f}% out of range"
    ok, gap_note = _gap_ok(cells, S, yk)
    if not ok:
        return None, gap_note
    path = [(k, g) for k, g in cells if yk < k < S and abs(g) >= 0.1 * gmin]
    ns, ps = sum(-g for _, g in path if g < 0), sum(g for _, g in path if g > 0)
    if ns <= 0 or ns < SQ_PATH_NEG_RATIO * ps:
        return None, "insufficient negative gamma fuel along avalanche path"
    t5, t15 = cx.tick_ret_5m, cx.ret_15m
    if t5 is None or t15 is None:
        return None, "insufficient 5m/15m return context"
    if not (cx.intraday_ret <= -0.0015 and t5 <= 0 and t15 <= -0.0008 and S <= cx.vwap):
        return None, "bearish breakdown criteria unmet"
    if len(history) < 4:
        return None, "need 4 snapshots for 15m avalanche momentum"
    prev_spots = [f.spot for f in history[-4:-1]]
    drop = 1.0 - S / prev_spots[0]
    if not (S < min(prev_spots) and drop >= SQ_MOMENTUM_15M):
        return None, "not a 15m low with >= -0.3% momentum"
    return _StructureCandidate(
        "SHORT_GAMMA_AVALANCHE", "BEARISH", pk, pg, yk, None, run,
        run / _stop_risk(None), "EFFECTIVE_BREAKOUT",
        f"Purple {pk:g} -> Yellow {yk:g} ({run * 100:.2f}%) | neg fuel {ns / 1e6:.1f}M",
    ), ""


def _find_squeeze(
    fr: HeatmapFrame,
    cx: IntradayContext,
    gmin: float,
    regime: str,
    history: list[HeatmapFrame],
    clock_et: time | None = None,
) -> tuple[_StructureCandidate | None, str]:
    S, cells = fr.spot, fr.cells
    if regime == "RANGE_BUFFER":
        return None, "RANGE_BUFFER regime"
    if clock_et is not None and clock_et > time(10, 30):
        near_neg = [k for k, g in cells if g <= -gmin and S * 0.995 <= k <= S * 1.005]
        if any(node_growth_state(history, k) == "GROWING" for k in near_neg):
            return None, "post-10:30 purple GEX expansion favors pin (2.1% breakout)"
    above = [(k, g) for k, g in cells if g > 0 and k > S]
    if not above:
        return None, "no positive node above spot"
    cw = max(above, key=lambda c: c[1])
    tp, _ = _trunc_floors(cells)
    pos_total = sum(g for _, g in cells if g > 0) or 1.0
    if cw[1] < max(gmin, 2.0 * tp) or cw[1] / pos_total < 0.18:
        return None, "call wall concentration < 18% or below threshold"
    if clock_et is not None and clock_et >= time(13, 0) and cw[1] / pos_total < 0.25:
        return None, "afternoon 0DTE squeeze requires >= 25% outer Yellow magnet"
    if any(S < k < cw[0] and g > 0.25 * cw[1] for k, g in cells):
        return None, "intermediate positive wall blocks squeeze"
    step = _strike_step(cells, S)
    if any(abs(k - S) <= OUTER_WALL_STEPS * step + 1e-6 and g > cw[1] for k, g in cells):
        return None, "larger positive magnet near spot"
    veto_pin, pin_note = _pin_veto(cells, S, cw[0], cw[1])
    if veto_pin:
        return None, pin_note
    zone = [(k, g) for k, g in cells if S * 0.995 <= k < S]
    if zone:
        _, zg = max(zone, key=lambda c: abs(c[1]))
        if cw[1] < SQ_WALL_VS_NEAR * abs(zg):
            return None, "call wall < 50% of near-below node"
    run = (cw[0] - S) / S
    if not (0.012 <= run <= 0.055):
        return None, f"squeeze runway {run * 100:.2f}% outside 1.2%..5.5%"
    ok, gap_note = _gap_ok(cells, S, cw[0])
    if not ok:
        return None, gap_note
    path = [(k, g) for k, g in cells if S < k < cw[0] and abs(g) >= 0.1 * gmin]
    ns, ps = sum(-g for _, g in path if g < 0), sum(g for _, g in path if g > 0)
    if ns <= 0 or ns < SQ_PATH_NEG_RATIO * ps:
        return None, "insufficient negative gamma fuel along squeeze path"
    below_neg = [(k, g) for k, g in cells if S * 0.995 <= k < S and g < 0]
    if below_neg:
        _, bg = min(below_neg, key=lambda c: c[1])
        if -bg >= SQ_BELOW_NEG_RATIO * ns:
            return None, "heavy negative node below spot risks breakdown"
    t5, t15 = cx.tick_ret_5m, cx.ret_15m
    if t5 is None or t15 is None:
        return None, "insufficient 5m/15m return context"
    if not (cx.intraday_ret >= 0.0015 and t5 >= 0 and t15 >= 0.0008 and S >= cx.vwap):
        return None, "breakout trend criteria unmet"
    if len(history) < 4:
        return None, "need 4 snapshots for 15m squeeze momentum"
    prev_spots = [f.spot for f in history[-4:-1]]
    rise = S / prev_spots[0] - 1.0
    if not (S > max(prev_spots) and rise >= SQ_MOMENTUM_15M):
        return None, "not a 15m high with >= +0.3% momentum"
    return _StructureCandidate(
        "SHORT_GAMMA_VACUUM_SQUEEZE", "BULLISH", cw[0], cw[1], cw[0], None, run,
        run / _stop_risk(None), "EFFECTIVE_BREAKOUT",
        f"Call Wall {cw[0]:g} runway {run * 100:.2f}% | neg fuel {ns / 1e6:.1f}M",
    ), ""


def _select_buyer_strike(listed_strikes: tuple[float, ...], spot: float, target_spot: float, right: str, max_otm_pct: float = 0.005) -> float:
    limit = spot * (1.0 + max_otm_pct) if right == "C" else spot * (1.0 - max_otm_pct)
    eligible = [k for k in listed_strikes if (k <= limit + 1e-6 if right == "C" else k >= limit - 1e-6)]
    if eligible:
        return min(eligible, key=lambda k: (abs(k - target_spot), abs(k - spot)))
    if listed_strikes:
        return min(listed_strikes, key=lambda k: abs(k - spot))
    return round(limit, 2)


def evaluate_gex_buyer(
    ticker: str,
    history: list[HeatmapFrame],
    now: datetime,
) -> tuple[BuyerCandidate | None, list[str]]:
    """Evaluate 3-layer GEX Buyer signal for one ticker at causal snapshot time."""
    if not history:
        return None, ["no heatmap snapshots observed"]
    cur = history[-1]
    now_et = now.astimezone(ET)
    clock = now_et.time()
    bounds = nyse_session_boundaries(
        now_et.date(),
        entry_end_default=(15, 0),
        entry_lead_minutes=60,
        flat_default=(15, 40),
        flat_lead_minutes=20,
        loop_end_default=(15, 50),
        loop_lead_minutes=10,
    )
    end_h, end_m = bounds["entry_end_hm"]
    entry_end = time(end_h, end_m)
    if clock < time(9, 45) or clock >= entry_end:
        return None, [f"entry window is 09:45-{entry_end.strftime('%H:%M')} ET"]
    if len(history) < 3:
        return None, [f"need >= 3 heatmap frames ({len(history)}/3)"]

    cx = _build_context(history)
    gmin = min_gex(ticker, cur.spot)
    bear_exh = cx.intraday_ret <= -HW.exhaustion_intraday_ret_pct and (
        cur.spot > cx.day_low * (1.0 + HW.exhaustion_rebound_from_extreme_pct) or (cx.ret_15m or 0.0) > -0.0025
    )
    bull_exh = cx.intraday_ret >= HW.exhaustion_intraday_ret_pct and (
        cur.spot < cx.day_high * (1.0 - HW.exhaustion_rebound_from_extreme_pct) or (cx.ret_15m or 0.0) < 0.0025
    )

    migration = wall_migration_state(history, gmin)
    cells_d = [{"strike_usd": k, "net_dealer_gex_usd": g} for k, g in cur.cells]
    regime, _ = compute_local_gamma_regime(cells_d, cur.spot, gmin, migration, HW)

    reasons: list[str] = []
    best: BuyerCandidate | None = None
    finders = (
        ("CLIFF", lambda: _find_cliff(ticker, cur, cx, gmin, migration, history)),
        ("SPRINGBOARD", lambda: _find_springboard(ticker, cur, cx, gmin, migration, history)),
        ("SQUEEZE", lambda: _find_squeeze(cur, cx, gmin, regime, history, clock)),
        ("AVALANCHE", lambda: _find_avalanche(ticker, cur, cx, gmin, regime, history, clock)),
    )
    for label, fn in finders:
        cand, why = fn()
        if cand is None:
            reasons.append(f"{label}: {why}")
            continue
        if (cand.direction == "BEARISH" and bear_exh) or (cand.direction == "BULLISH" and bull_exh):
            reasons.append(f"{label}: intraday exhaustion veto ({cx.intraday_ret * 100:+.1f}%)")
            continue
        growth = node_growth_state(history, cand.acting_strike)
        conf, conflict = multi_expiry_confluence(cur, cand.acting_strike)
        score, passed, _ = compute_structure_confirmation_score(
            cand.structure_type,
            regime,
            growth,
            migration,
            cand.trigger,
            conf,
            conflict,
            cx.tick_ret_5m or 0.0,
            cx.ret_15m or 0.0,
            HW,
        )
        if not passed:
            reasons.append(f"{label}: score {score:.1f} < {HW.min_passing_score}")
            continue
        risk = _stop_risk(cand.wall_dist)
        stop_spot = round(cur.spot * (1.0 + risk) if cand.direction == "BEARISH" else cur.spot * (1.0 - risk), 2)
        right = "P" if cand.direction == "BEARISH" else "C"
        opp_right = "C" if right == "P" else "P"
        strike = _select_buyer_strike(cur.listed_strikes, cur.spot, cand.target_strike, right)
        contract_sym = format_occ_symbol(ticker, cur.exp, right, strike)
        parity_sym = format_occ_symbol(ticker, cur.exp, opp_right, strike)
        candidate = BuyerCandidate(
            ticker=cur.ticker,
            bucket_at=cur.bucket_at.isoformat(),
            session_date_et=cur.session_date_et,
            direction=cand.direction,
            right=right,
            structure_type=cand.structure_type,
            score=score,
            expiration=cur.exp,
            is_0dte=cur.is_0dte,
            spot_usd=cur.spot,
            strike_usd=strike,
            contract_symbol=contract_sym,
            parity_symbol=parity_sym,
            stop_loss_spot=stop_spot,
            target_spot=cand.target_strike,
            regime=regime,
            node_growth=growth,
            wall_migration=migration,
            confluence=conf,
            conflict=conflict,
            notes=cand.notes,
        )
        if best is None or candidate.score > best.score:
            best = candidate

    return best, reasons


def validate_buyer_quote(
    quote: dict[str, Any] | None,
    now: datetime,
    *,
    max_spread_pct: float = 0.08,
    min_ask_usd: float = 0.05,
    max_contract_usd: float = 1000.0,
) -> tuple[bool, str, dict[str, float | str] | None]:
    """Enforce freshness, bid > 0, <= 8% spread cap, and <= $1,000/contract cap."""
    if not isinstance(quote, dict):
        return False, "missing option quote", None
    try:
        stamp = parse_ts(str(quote.get("quoted_at", "")))
    except BuyerDataError:
        return False, "quote missing valid quoted_at", None
    if not (now - timedelta(seconds=15) <= stamp <= now + timedelta(seconds=2)):
        return False, "option quote older than 15 seconds", None
    try:
        bid = float(quote["bid_usd"])
        ask = float(quote["ask_usd"])
    except (KeyError, TypeError, ValueError):
        return False, "invalid bid/ask quote", None
    if not (math.isfinite(bid) and math.isfinite(ask) and bid > 0 and ask >= bid):
        return False, "bid <= 0 or inverted quote", None
    mid = 0.5 * (bid + ask)
    spread_pct = (ask - bid) / mid if mid > 0 else 1.0
    if spread_pct > max_spread_pct + 1e-9:
        return False, f"spread {spread_pct * 100:.1f}% > {max_spread_pct * 100:.0f}% cap", None
    if ask < min_ask_usd - 1e-9:
        return False, f"ask ${ask:.2f} < ${min_ask_usd:.2f} floor", None
    if ask * 100.0 > max_contract_usd + 1e-9:
        return False, f"single contract ${ask * 100:.0f} > ${max_contract_usd:.0f} cap", None
    return True, "OK", {
        "bid_usd": round(bid, 4),
        "ask_usd": round(ask, 4),
        "mid_usd": round(mid, 4),
        "spread_pct": round(spread_pct, 4),
        "quoted_at": stamp.isoformat(),
    }


def contracts_for(
    ask_usd: float,
    target_usd: float = 650.0,
    max_band_usd: float = 800.0,
    max_contracts: int = MAX_CONTRACTS_PER_TRADE,
) -> int:
    cost = ask_usd * 100.0
    if cost <= 0 or cost >= 500.0:
        return 1
    max_n = max(1, min(max(1, int(max_contracts)), int(max_band_usd // cost)))
    return max(1, min(max_n, round(target_usd / cost)))


def parity_spot_from_quotes(
    strike: float,
    call_q: dict[str, Any] | None,
    put_q: dict[str, Any] | None,
    now: datetime,
) -> float | None:
    """Estimate spot via put-call parity K + C_mid - P_mid when both legs are valid & fresh."""
    if not isinstance(call_q, dict) or not isinstance(put_q, dict):
        return None
    mids: list[float] = []
    for q in (call_q, put_q):
        try:
            stamp = parse_ts(str(q.get("quoted_at", "")))
            if not (now - timedelta(seconds=15) <= stamp <= now + timedelta(seconds=2)):
                return None
            bid, ask = validated_mark_prices(q["bid_usd"], q["ask_usd"])
            if ask is None:
                return None
        except (BuyerDataError, KeyError, TypeError, ValueError):
            return None
        if not (math.isfinite(bid) and math.isfinite(ask) and bid > 0 and ask >= bid):
            return None
        mids.append(0.5 * (bid + ask))
    spot = strike + mids[0] - mids[1]
    return round(spot, 4) if math.isfinite(spot) and spot > 0 else None
