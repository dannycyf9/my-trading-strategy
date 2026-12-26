"""Pure functional 5-layer Unusual Options Flow x GEX Attribution strategy.

Layers:
  1. Hard alert filter (single-leg Ask/AA aggressive buys, notional >= $200k,
     avg_price >= $2.00, 2 <= DTE <= 45, alert age <= 300s, non-index ticker).
  2. 3D Dealer GEX Heatmap classification (跳板/悬崖/无序, 主导墙+/-上/下,
     路径厚/薄) + ANCHOR spatial/time room attribution.
  3. Execution reality gate (fresh <= 15s quote, bid > 0, spread <= 10%,
     chase <= +10% above alert avg, simulated buy at live ask, F1 gap tag).
  4. Position sizing ($1,500 target budget, $2,000 max single-contract cost).
  5. Exit evaluation (EOD / early-close flatten, DTE <= 1, max hold 14d,
     2-tick confirmed -20% hard stop, +50% armed / 20pp trailing / +30% floor).
     Flow MAIN separately labels hypothetical exhaustion exits, preserving its baseline.

Research & local shadow simulation only; never submits broker orders.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from flow_revisions import aggregate_key, revision_rank
from market_calendar import nyse_close_hm, nyse_flat_by_hm

ET = ZoneInfo("America/New_York")
LEGACY_STRATEGY_VERSION = "flow-gex-1.0"
STRATEGY_VERSION = "flow-gex-ict-1.4"
KNOWN_STRATEGY_VERSIONS: tuple[str, ...] = (
    LEGACY_STRATEGY_VERSION,
    "flow-gex-ict-1.1",
    "flow-gex-ict-1.2",
    "flow-gex-ict-1.3",
    "flow-gex-ict-1.4",
)
OCC_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})\Z")
ASK_SIDES = {"A", "AA", "AT_ASK", "ABOVE_ASK", "ASK"}
EXCLUDED_OPRA_CONDITIONS = frozenset({
    "k", "n", "o", "p", "q", "r", "s", "c", "d", "h", "P",
    "SLCN", "SCLI", "MLCT", "QCC", "STOCK_TIED",
})


@dataclass(frozen=True)
class FlowConfig:
    # Layer 1: Hard Alert Filter
    blacklist: tuple[str, ...] = ("SPX", "SPXW", "NDX", "VIX", "XSP", "RUT")
    min_avg_price: float = 2.0
    min_dte: int = 2
    max_dte: int = 45
    min_premium_usd: float = 200_000.0
    max_alert_age_sec: float = 300.0
    session_start: str = "09:31"
    session_end: str = "15:59"

    # Layer 2: GEX 3D + ANCHOR Attribution
    window_pct: float = 0.25
    thick_ratio: float = 0.40
    spring_pct: float = 0.025
    anchor_window_pct: float = 0.15
    anchor_wall_ratio: float = 0.35
    anchor_min_room_pct: float = 0.01
    max_heatmap_lag_min: float = 13.0
    late_minutes: int = 90

    # Layer 3: Execution Reality Gate
    max_spread_pct: float = 0.10
    max_chase_pct: float = 0.10
    max_quote_age_sec: float = 15.0
    max_exit_quote_age_sec: float = 120.0
    max_mark_quote_age_sec: float = 1800.0
    require_quote: bool = True

    # Layer 4: Sizing
    budget_per_trade_usd: float = 1_500.0
    max_contract_cost_usd: float = 2_000.0

    # Layer 5: Exit & Risk Management
    hard_stop_pct: float = -0.20
    hard_stop_confirm_ticks: int = 2
    trail_activate_pct: float = 0.50
    trail_giveback_pp: float = 0.20
    trail_floor_pct: float = 0.30
    exit_dte: int = 1
    max_hold_days: int = 14
    flat_by_hm: tuple[int, int] = (15, 40)
    stops_on_hold_spread_pct: float = 0.15


@dataclass(frozen=True)
class FlowAlert:
    aggregate_id: str
    ticker: str
    contract_symbol: str
    expiration: str
    right: str
    strike_usd: float
    dte: int
    side: str
    contracts: int
    premium_usd: float
    avg_price_usd: float
    occurred_at_et: datetime
    has_sweep: bool = False
    session_volume: int | None = None
    open_interest: int | None = None
    condition_code: str | None = None


@dataclass(frozen=True)
class Gex3DResult:
    ok: bool
    spot_usd: float | None
    structure: str | None
    dom_strike: float | None
    dom_sign: str | None
    dom_side: str | None
    ahead: bool | None
    path_density_label: str | None
    path_ratio: float | None
    score: int
    label: str
    anchor_room_ok: bool
    anchor_permission: str
    anchor_target_wall: float | None = None
    anchor_room_pct: float | None = None
    anchor_room_reason: str | None = None
    generated_at: str | None = None
    reason: str | None = None
    purple_regime: str | None = None
    purple_warning: str | None = None


@dataclass(frozen=True)
class ExecutionGateResult:
    ok: bool
    reason: str | None
    fill_ask_usd: float | None
    bid_usd: float | None
    mid_usd: float | None
    spread_pct: float | None
    chase_pct: float | None
    quoted_at: str | None
    f1_below_avg: bool | None
    f1_gap_pct: float | None


@dataclass(frozen=True)
class FlowExitDecision:
    should_exit: bool
    reason: str
    next_peak_bid_usd: float
    next_stop_hits: int
    next_trailing_armed: bool
    roi_pct: float | None = None


def _num(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def parse_ts_tz(raw: Any) -> datetime | None:
    """Parse ISO-8601 timestamp requiring an explicit timezone."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt


def extract_flow_rows(payload: dict | list | None) -> list[dict]:
    """Extract trade/order rows from Nightwatch `/v1/flow/trades` payloads."""
    if isinstance(payload, list):
        return [r for r in payload if isinstance(r, dict)]
    if not isinstance(payload, dict):
        return []
    data = payload.get("data", payload)
    if isinstance(data, list):
        return [r for r in data if isinstance(r, dict)]
    if isinstance(data, dict):
        for key in ("rows", "items", "trades", "results", "list", "orders", "data"):
            val = data.get(key)
            if isinstance(val, list):
                return [r for r in val if isinstance(r, dict)]
        for val in data.values():
            if isinstance(val, list) and all(isinstance(x, dict) for x in val):
                return val
    return []


def parse_occ_symbol(symbol: str) -> tuple[str, str, str, float]:
    """Parse OCC option symbol (accepts optional `O:` prefix)."""
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("missing contract_symbol")
    core = symbol.strip().upper().split(":")[-1]
    match = OCC_RE.fullmatch(core)
    if not match:
        raise ValueError(f"invalid OCC contract_symbol: {symbol}")
    ticker, yy, mm, dd, right, strike_raw = match.groups()
    expiry = f"20{yy}-{mm}-{dd}"
    date.fromisoformat(expiry)  # validates calendar date
    strike = int(strike_raw) / 1000.0
    if strike <= 0:
        raise ValueError("strike must be positive")
    return ticker, expiry, right, strike


def visible_flow_row(row, now_et):
    """A cancellation can lack an occurrence time, but cannot arrive from the future."""
    if not isinstance(row, dict):
        return False
    stamp = row.get("occurred_at") or row.get("occurredAt") or row.get("executed_at") or row.get("timestamp")
    if stamp is not None:
        occurred = parse_ts_tz(stamp)
        if (not occurred or occurred > now_et
                or occurred.astimezone(ET).date() != now_et.astimezone(ET).date()):
            return False
    elif not revision_rank(row)[2]:
        return False
    if "available_at" in row:
        available = parse_ts_tz(row["available_at"])
        if not available or available > now_et:
            return False
    return True


def normalize_flow_trade(row: dict[str, Any], now_et: datetime) -> FlowAlert | None:
    """Normalize a single Nightwatch `/v1/flow/trades` row.

    Rejects multi-leg packages, non-Ask/AA prints, malformed OCC symbols,
    naive or future timestamps, and withdrawn revisions.
    """
    if not visible_flow_row(row, now_et) or revision_rank(row)[2]:
        return None
    kind = row.get("kind")
    if kind is not None and str(kind).strip().lower() != "order":
        return None
    if row.get("is_package") or row.get("is_multileg") or row.get("contains_stock_leg"):
        return None
    raw_cond = row.get("trade_condition") or row.get("condition_code") or row.get("opra_condition")
    condition_code = str(raw_cond).strip() if raw_cond is not None and str(raw_cond).strip() else None
    if condition_code in EXCLUDED_OPRA_CONDITIONS:
        return None

    side_raw = str(row.get("side") or row.get("aggressor") or "").strip().upper()
    if side_raw not in ASK_SIDES:
        return None
    side = "AA" if side_raw in ("AA", "ABOVE_ASK") else "A"

    sym_raw = row.get("contract_symbol") or row.get("option_symbol") or row.get("symbol")
    try:
        ticker, expiration, right, strike = parse_occ_symbol(str(sym_raw or ""))
    except ValueError:
        return None
    clean_symbol = str(sym_raw).strip().upper().split(":")[-1]

    occ_ts = parse_ts_tz(
        row.get("occurred_at") or row.get("occurredAt") or row.get("executed_at") or row.get("timestamp")
    )
    if occ_ts is None:
        return None
    now_ref = now_et.astimezone(ET)
    occ_et = occ_ts.astimezone(ET)
    if occ_et > now_ref:
        return None

    premium = _num(row.get("premium_usd") or row.get("total_premium_usd") or row.get("notional_usd"))
    if premium is None:
        pc = _num(row.get("premium_cents") or row.get("premiumCents"))
        premium = pc / 100.0 if pc is not None else None
    contracts_num = _num(row.get("contracts") or row.get("size") or row.get("quantity"))
    if premium is None or premium <= 0 or contracts_num is None or contracts_num <= 0:
        return None
    contracts = int(round(contracts_num))
    if contracts <= 0:
        return None

    explicit_avg = _num(row.get("avg_price_usd") or row.get("price_usd") or row.get("avg_price"))
    avg_price = explicit_avg if (explicit_avg is not None and explicit_avg > 0) else (premium / (contracts * 100.0))
    if not math.isfinite(avg_price) or avg_price <= 0:
        return None

    dte = (date.fromisoformat(expiration) - now_ref.date()).days
    agg_raw = aggregate_key(row)
    agg_id = str(agg_raw).strip() if agg_raw else f"{occ_ts.isoformat()}|{clean_symbol}|{round(premium)}"

    vol = _num(row.get("session_volume") or row.get("day_volume") or row.get("volume"))
    oi = _num(row.get("open_interest") or row.get("oi"))
    return FlowAlert(
        aggregate_id=agg_id,
        ticker=ticker,
        contract_symbol=clean_symbol,
        expiration=expiration,
        right=right,
        strike_usd=strike,
        dte=dte,
        side=side,
        contracts=contracts,
        premium_usd=round(premium, 2),
        avg_price_usd=round(avg_price, 4),
        occurred_at_et=occ_et,
        has_sweep=bool(row.get("has_sweep")),
        session_volume=int(vol) if vol is not None else None,
        open_interest=int(oi) if oi is not None else None,
        condition_code=condition_code,
    )


def classify_flow_conviction(alert: FlowAlert) -> dict[str, Any]:
    """Rank Flow alert conviction using ISO sweep status, Vol/OI freshness, and auction flag."""
    vol_oi_ratio: float | None = None
    is_opening_fresh = False
    if alert.session_volume is not None and alert.open_interest is not None:
        if alert.open_interest > 0:
            vol_oi_ratio = round(alert.session_volume / float(alert.open_interest), 2)
            is_opening_fresh = alert.session_volume > alert.open_interest
        elif alert.session_volume > 0:
            is_opening_fresh = True
    if alert.has_sweep and is_opening_fresh:
        tier, weight = "ISO_OPENING", 1.50
    elif alert.has_sweep:
        tier, weight = "SWEEP", 1.25
    elif is_opening_fresh:
        tier, weight = "LOB_OPENING", 1.15
    elif alert.condition_code in ("a", "SLAN") and alert.premium_usd < 250_000:
        tier, weight = "AUCTION_SMALL", 0.70
    else:
        tier, weight = "STANDARD", 1.00
    return {
        "vol_oi_ratio": vol_oi_ratio,
        "is_opening_fresh": is_opening_fresh,
        "conviction_tier": tier,
        "conviction_weight": weight,
    }


def hard_filter(alert: FlowAlert, cfg: FlowConfig, now_et: datetime) -> str | None:
    """Layer 1 filter. Returns None if passed, else rejection reason."""
    if alert.ticker in cfg.blacklist:
        return "黑名单"
    if alert.avg_price_usd < cfg.min_avg_price:
        return f"单价<{cfg.min_avg_price:g}"
    if not (cfg.min_dte <= alert.dte <= cfg.max_dte):
        return f"DTE不在{cfg.min_dte}-{cfg.max_dte}"
    if alert.premium_usd < cfg.min_premium_usd:
        return f"权利金<{cfg.min_premium_usd / 1000.0:.0f}K"
    hhmm = alert.occurred_at_et.strftime("%H:%M")
    if not (cfg.session_start <= hhmm <= cfg.session_end):
        return "时段外"
    age = (now_et.astimezone(ET) - alert.occurred_at_et).total_seconds()
    if age > cfg.max_alert_age_sec:
        return f"告警已过{age / 60.0:.0f}分钟"
    return None


def _anchor_room(
    agg_all: dict[float, float],
    spot: float,
    right: str,
    dte: int,
    now_et: datetime,
    cfg: FlowConfig,
) -> tuple[bool, str, float | None, float | None, str | None]:
    et = now_et.astimezone(ET)
    close_h, close_m = nyse_close_hm(et.date())
    close_dt = et.replace(hour=close_h, minute=close_m, second=0, microsecond=0)
    minutes_left = max(0, int((close_dt - et).total_seconds() // 60))
    hold_days = max(0, min(cfg.max_hold_days, dte - cfg.exit_dte))

    target_wall: float | None = None
    room_pct: float | None = None
    if agg_all and spot > 0:
        win = {k: v for k, v in agg_all.items() if abs(k / spot - 1.0) <= cfg.anchor_window_pct}
        top = max((abs(v) for v in win.values()), default=0.0)
        up = right == "C"
        walls = [
            k
            for k, v in win.items()
            if v > 0 and v >= cfg.anchor_wall_ratio * top and (k > spot if up else k < spot)
        ]
        if walls:
            target_wall = min(walls) if up else max(walls)
            room_pct = round(abs(target_wall / spot - 1.0), 4)

    if room_pct is not None and room_pct < cfg.anchor_min_room_pct:
        return (
            False,
            "剩余空间不足",
            target_wall,
            room_pct,
            f"前方正墙 {target_wall:g} 只剩 {room_pct:.2%}",
        )
    if hold_days <= 1 and minutes_left < cfg.late_minutes:
        return (
            False,
            "剩余空间不足",
            target_wall,
            room_pct,
            f"只剩 {hold_days} 个持有日且离收盘 {minutes_left} 分钟",
        )
    return True, "可执行", target_wall, room_pct, None


def validate_completed_heatmap_payload(
    payload: dict[str, Any] | None,
    *,
    expected_ticker: str | None = None,
    session_date_et: str | None = None,
    now_et: datetime,
    max_lag_min: float = 13.0,
) -> tuple[bool, str | None, str | None]:
    """Validate that a Heatmap snapshot is non-stale, matches ticker/session, and its 5m bucket is completed."""
    if not isinstance(payload, dict):
        return False, "heatmap_missing", None
    if isinstance(payload.get("_meta"), dict) and payload["_meta"].get("stale"):
        return False, "heatmap_stale_meta", None
    data = payload.get("data", payload)
    if not isinstance(data, dict):
        return False, "heatmap_invalid", None

    if expected_ticker:
        raw_tk = str(data.get("ticker") or "").strip().upper()
        if not raw_tk:
            return False, "heatmap_missing_ticker", None
        if raw_tk != str(expected_ticker).strip().upper():
            return False, f"heatmap_ticker_mismatch:{raw_tk}", None

    now_ref = now_et.astimezone(ET)
    explicit_bucket_raw = data.get("bucket_at")
    gen_raw = data.get("generated_at")
    has_explicit_bucket = explicit_bucket_raw is not None
    bucket_raw = explicit_bucket_raw if has_explicit_bucket else gen_raw
    if bucket_raw is None:
        return False, "heatmap_missing_bucket_at", None
    b_dt = parse_ts_tz(bucket_raw)
    if b_dt is None:
        return False, "heatmap_invalid_bucket_at", None
    b_et = b_dt.astimezone(ET)
    sess = session_date_et or now_ref.date().isoformat()
    if b_et.date().isoformat() != sess:
        return False, f"heatmap_wrong_session:{b_et.date().isoformat()}", str(bucket_raw)
    explicit_sess_raw = data.get("session_date_et")
    if explicit_sess_raw is None:
        explicit_sess_raw = payload.get("session_date_et")
    if explicit_sess_raw is not None:
        explicit_sess = str(explicit_sess_raw).strip()
        if explicit_sess and (explicit_sess != sess or explicit_sess != b_et.date().isoformat()):
            return False, f"heatmap_session_mismatch:{explicit_sess}", str(bucket_raw)
    if b_et > now_ref or b_et + timedelta(minutes=5) > now_ref:
        return False, "heatmap_incomplete_bucket", str(bucket_raw)
    lag_min = (now_ref - b_et).total_seconds() / 60.0
    if lag_min > max_lag_min:
        return False, f"heatmap_stale_{lag_min:.0f}m", str(bucket_raw)

    if has_explicit_bucket and gen_raw is not None:
        g_dt2 = parse_ts_tz(gen_raw)
        if g_dt2 is None:
            return False, "heatmap_invalid_generated_at", str(bucket_raw)
        g_et2 = g_dt2.astimezone(ET)
        if g_et2.date().isoformat() != sess:
            return False, f"heatmap_wrong_session:{g_et2.date().isoformat()}", str(bucket_raw)
        if g_et2 > now_ref:
            return False, "heatmap_future_generated_at", str(bucket_raw)
        if g_et2 < b_et + timedelta(minutes=5):
            return False, "heatmap_generated_before_bucket_complete", str(bucket_raw)

    return True, None, str(bucket_raw)


def classify_gex_3d(
    payload: dict[str, Any] | None,
    *,
    right: str,
    strike: float,
    expiration: str,
    dte: int,
    now_et: datetime,
    cfg: FlowConfig,
    expected_ticker: str | None = None,
    session_date_et: str | None = None,
) -> Gex3DResult:
    """Layer 2: Compute 3D GEX Heatmap structure + ANCHOR spatial room attribution."""
    ok_hm, err_reason, ts_str = validate_completed_heatmap_payload(
        payload,
        expected_ticker=expected_ticker,
        session_date_et=session_date_et,
        now_et=now_et,
        max_lag_min=cfg.max_heatmap_lag_min,
    )
    if not ok_hm:
        spot_maybe = _num(payload.get("data", payload).get("spot_usd")) if isinstance(payload, dict) and isinstance(payload.get("data", payload), dict) else None
        return Gex3DResult(
            ok=False, spot_usd=spot_maybe, structure=None, dom_strike=None, dom_sign=None,
            dom_side=None, ahead=None, path_density_label=None, path_ratio=None,
            score=0, label=f"GEX 无效 ({err_reason})", anchor_room_ok=False, anchor_permission="阻断",
            generated_at=ts_str, reason=err_reason,
        )
    assert isinstance(payload, dict)
    data = payload.get("data", payload)
    spot = _num(data.get("spot_usd"))
    gen_raw = ts_str
    if spot is None or spot <= 0:
        return Gex3DResult(
            ok=False, spot_usd=None, structure=None, dom_strike=None, dom_sign=None,
            dom_side=None, ahead=None, path_density_label=None, path_ratio=None,
            score=0, label="GEX 无现价", anchor_room_ok=False, anchor_permission="阻断",
            generated_at=str(gen_raw), reason="heatmap_missing_spot",
        )

    cells = data.get("cells") or []
    agg_le: dict[float, float] = {}
    agg_all: dict[float, float] = {}
    for cell in cells:
        if not isinstance(cell, dict):
            continue
        k = _num(cell.get("strike_usd"))
        v = _num(cell.get("net_dealer_gex_usd"))
        if k is None or v is None:
            continue
        agg_all[k] = agg_all.get(k, 0.0) + v
        exp_str = cell.get("expiration")
        if not exp_str or str(exp_str) <= expiration:
            agg_le[k] = agg_le.get(k, 0.0) + v

    agg = agg_le or agg_all
    nodes = {k: v for k, v in agg.items() if abs(k / spot - 1.0) <= cfg.window_pct}
    if not nodes:
        return Gex3DResult(
            ok=False, spot_usd=spot, structure=None, dom_strike=None, dom_sign=None,
            dom_side=None, ahead=None, path_density_label=None, path_ratio=None,
            score=0, label="GEX 窗口内无节点", anchor_room_ok=False, anchor_permission="阻断",
            generated_at=str(gen_raw), reason="no_nodes_in_window",
        )

    dom_strike, dom_val = max(nodes.items(), key=lambda kv: abs(kv[1]))
    dom_sign = "+" if dom_val >= 0 else "-"
    dom_side = "上" if dom_strike >= spot else "下"
    up = right == "C"
    ahead = (dom_side == "上") == up

    lo, hi = sorted((spot, dom_strike))
    total_abs = sum(abs(v) for v in nodes.values())
    path_ratio = (sum(abs(v) for k, v in nodes.items() if lo < k <= hi) / total_abs) if total_abs > 0 else 0.0
    path_density = "厚" if path_ratio >= cfg.thick_ratio else "薄"

    pos_strike = max((k for k, v in nodes.items() if v > 0), key=lambda k: nodes[k], default=None)
    neg_strike = min((k for k, v in nodes.items() if v < 0), key=lambda k: nodes[k], default=None)
    structure = "无序"
    if pos_strike is not None and neg_strike is not None and abs(spot / pos_strike - 1.0) <= cfg.spring_pct:
        if pos_strike < neg_strike and spot >= pos_strike:
            structure = "跳板"
        elif pos_strike > neg_strike and spot <= pos_strike:
            structure = "悬崖"

    purple_regime: str | None = None
    purple_warning: str | None = None
    purple_delta = 0
    if dom_sign == "-":
        abs_dom = abs(dom_val)
        outer_yellow_above = any(k > dom_strike and v >= 0.50 * abs_dom for k, v in nodes.items() if v > 0)
        outer_yellow_below = any(k < dom_strike and v >= 0.50 * abs_dom for k, v in nodes.items() if v > 0)
        if not up and dom_side == "下":
            if outer_yellow_below:
                purple_delta = 2
                purple_regime = "BELOW_VACUUM_YELLOW"
            else:
                purple_delta = 1
                purple_regime = "BELOW_VACUUM"
        elif up and dom_side == "上":
            if outer_yellow_above:
                purple_delta = 0
                purple_regime = "ABOVE_PURPLE_TO_YELLOW"
            else:
                purple_delta = -1
                purple_regime = "ABOVE_BROKEN_PW"
                purple_warning = "上方孤立大紫(Broken Put Wall)阻力，禁追Call"
        elif not up and dom_side == "上" and outer_yellow_above:
            purple_delta = -1
            purple_regime = "ABOVE_SQUEEZE_TRAP"
            purple_warning = "上方紫→黄逼空陷阱警示(慎死扛Put)"

    score = (
        (1 if path_density == "薄" else 0)
        + purple_delta
        - (1 if structure == ("悬崖" if up else "跳板") else 0)
    )
    label = f"GEX {structure}结构 | 主导墙{dom_sign}{dom_side} | 路径{path_density}"

    room_ok, permission, tgt_wall, room_pct, room_reason = _anchor_room(
        agg_all, spot, right, dte, now_et, cfg
    )
    if room_ok and up and purple_regime == "ABOVE_BROKEN_PW" and abs(dom_strike / spot - 1.0) <= 0.03:
        room_ok = False
        permission = "破位紫阻警示"
        room_reason = f"上方孤立破位大紫 {dom_strike:g} 压制"
    return Gex3DResult(
        ok=True,
        spot_usd=round(spot, 4),
        structure=structure,
        dom_strike=dom_strike,
        dom_sign=dom_sign,
        dom_side=dom_side,
        ahead=ahead,
        path_density_label=path_density,
        path_ratio=round(path_ratio, 4),
        score=score,
        label=label,
        anchor_room_ok=room_ok,
        anchor_permission=permission,
        anchor_target_wall=tgt_wall,
        anchor_room_pct=room_pct,
        anchor_room_reason=room_reason,
        generated_at=str(gen_raw),
        reason=None,
        purple_regime=purple_regime,
        purple_warning=purple_warning,
    )


def execution_gate(
    alert: FlowAlert,
    quote: dict[str, Any] | None,
    now_et: datetime,
    cfg: FlowConfig,
) -> ExecutionGateResult:
    """Layer 3 execution reality gate; simulated fill is ALWAYS live ask."""
    if not isinstance(quote, dict):
        if cfg.require_quote:
            return ExecutionGateResult(False, "无报价", None, None, None, None, None, None, None, None)
        fallback_ask = round(alert.avg_price_usd * 1.05, 4)
        return ExecutionGateResult(
            True, None, fallback_ask, None, fallback_ask, 0.0, 0.05, None, False, 5.0
        )

    q_dt = parse_ts_tz(quote.get("quoted_at"))
    if q_dt is None:
        return ExecutionGateResult(False, "报价无有效时间", None, None, None, None, None, None, None, None)
    age_sec = (now_et.astimezone(ET) - q_dt.astimezone(ET)).total_seconds()
    if age_sec > cfg.max_quote_age_sec or age_sec < -5.0:
        return ExecutionGateResult(False, f"报价过期({age_sec:.0f}s)", None, None, None, None, None, str(quote.get("quoted_at")), None, None)

    bid = _num(quote.get("bid_usd"))
    ask = _num(quote.get("ask_usd"))
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return ExecutionGateResult(False, "无有效双边报价", None, bid, ask, None, None, str(quote.get("quoted_at")), None, None)

    mid = (bid + ask) / 2.0
    spread_pct = (ask - bid) / mid if mid > 0 else 1.0
    chase_pct = (ask / alert.avg_price_usd) - 1.0
    f1_below = ask < alert.avg_price_usd
    f1_gap = round(chase_pct * 100.0, 2)

    if spread_pct > cfg.max_spread_pct:
        return ExecutionGateResult(
            False,
            f"价差{spread_pct:.0%}>{cfg.max_spread_pct:.0%}",
            None, bid, round(mid, 4), round(spread_pct, 4), round(chase_pct, 4),
            str(quote.get("quoted_at")), f1_below, f1_gap,
        )
    if ask > alert.avg_price_usd * (1.0 + cfg.max_chase_pct):
        return ExecutionGateResult(
            False,
            f"已追高{chase_pct:+.0%}",
            None, bid, round(mid, 4), round(spread_pct, 4), round(chase_pct, 4),
            str(quote.get("quoted_at")), f1_below, f1_gap,
        )
    return ExecutionGateResult(
        True, None, round(ask, 4), round(bid, 4), round(mid, 4),
        round(spread_pct, 4), round(chase_pct, 4), str(quote.get("quoted_at")),
        f1_below, f1_gap,
    )


def is_narrow_entry(ask: float, bid: float) -> bool:
    """ADR-034/043 research label only. Compare without rounding the spread."""
    if not all(type(v) in (int, float) and math.isfinite(v) for v in (ask, bid)) or not 0 < bid <= ask:
        raise ValueError("invalid_book")
    a, b = Decimal(str(ask)), Decimal(str(bid))
    return 2000 * (a - b) <= 35 * (a + b)


def compute_flow_quantity(ask_usd: float, cfg: FlowConfig) -> int:
    """Layer 4 sizing: target $1,500 budget, reject single contract > $2,000."""
    per_contract = ask_usd * 100.0
    if not math.isfinite(per_contract) or per_contract <= 0 or per_contract > cfg.max_contract_cost_usd:
        return 0
    return max(1, int(cfg.budget_per_trade_usd // per_contract))


def evaluate_flow_exit(
    pos: dict[str, Any],
    bid_usd: float | None,
    now_et: datetime,
    cfg: FlowConfig,
    *,
    ask_usd: float | None = None,
    allow_stop_increment: bool = True,
) -> FlowExitDecision:
    """Layer 5 exit rules evaluated against live realizable bid price with Stops-on-Hold."""
    et = now_et.astimezone(ET)
    entry = float(pos["entry_ask_usd"])
    peak_bid = float(pos.get("peak_bid_usd") or entry)
    stop_hits = int(pos.get("stop_hits") or 0)
    trailing_armed = bool(pos.get("trailing_armed"))
    roi_pct = round(((bid_usd / entry) - 1.0) * 100.0, 2) if (bid_usd is not None and bid_usd > 0) else None

    flat_hm = nyse_flat_by_hm(et.date(), cfg.flat_by_hm, lead_minutes=20)
    if (et.hour, et.minute) >= flat_hm:
        return FlowExitDecision(True, "EOD_FLATTEN", peak_bid, stop_hits, trailing_armed, roi_pct)

    exp_date = date.fromisoformat(str(pos["expiration"]))
    if (exp_date - et.date()).days <= cfg.exit_dte:
        return FlowExitDecision(True, "DTE_EXIT", peak_bid, stop_hits, trailing_armed, roi_pct)

    open_date = date.fromisoformat(str(pos["session_date_et"]))
    if (et.date() - open_date).days >= cfg.max_hold_days:
        return FlowExitDecision(True, "TIME_EXIT", peak_bid, stop_hits, trailing_armed, roi_pct)

    if bid_usd is None or not math.isfinite(bid_usd) or bid_usd <= 0:
        return FlowExitDecision(False, "HOLD_MISSING_BID", peak_bid, stop_hits, trailing_armed, None)

    if ask_usd is not None and math.isfinite(ask_usd):
        mid = 0.5 * (bid_usd + ask_usd)
        if ask_usd < bid_usd or (mid >= 0.25 and (ask_usd - bid_usd) / mid > cfg.stops_on_hold_spread_pct):
            return FlowExitDecision(False, "HOLD_STOPS_ON_HOLD", peak_bid, stop_hits, trailing_armed, roi_pct)

    bid_px = round(float(bid_usd), 4)
    next_peak = round(max(peak_bid, bid_px), 4)
    peak_ret = (next_peak / entry) - 1.0
    arm_px = round(entry * (1.0 + cfg.trail_activate_pct), 4)
    next_armed = trailing_armed or (next_peak >= arm_px)

    if next_armed:
        floor_ret = max(peak_ret - cfg.trail_giveback_pp, cfg.trail_floor_pct)
        stop_px = round(entry * (1.0 + floor_ret), 4)
        if bid_px <= stop_px:
            return FlowExitDecision(True, "TRAILING_STOP_20PP", next_peak, 0, True, roi_pct)

    hard_stop_px = round(entry * (1.0 + cfg.hard_stop_pct), 4)
    if (not next_armed) and bid_px <= hard_stop_px:
        next_hits = (stop_hits + 1) if allow_stop_increment else stop_hits
        if next_hits >= cfg.hard_stop_confirm_ticks:
            return FlowExitDecision(True, "HARD_STOP_20PCT", next_peak, next_hits, next_armed, roi_pct)
        return FlowExitDecision(False, "HOLD_STOP_BREACH_1", next_peak, next_hits, next_armed, roi_pct)

    next_hits = 0 if allow_stop_increment else stop_hits
    return FlowExitDecision(False, "HOLD", next_peak, next_hits, next_armed, roi_pct)
