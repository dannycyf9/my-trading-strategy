"""0DTE Surface Microstructure (Liquidity / Quote Flex / Txn Flex) engine.

Read-only causal observation module implementing Liq/Flex microstructure
metrics, BS-IV solver, 60m causal Z-scores, 30s-bucket spot-vol residual
regression, verified turning-point signals, and resonance query.

基于 SPX 0DTE 标定，换标的/换券商须重新观察。
"""

from __future__ import annotations

import math
import statistics
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import nyse_close_hm

ET = ZoneInfo("America/New_York")
SECONDS_PER_YEAR = 365.0 * 86400.0
SESSION_SECONDS = 23400.0  # 6.5h standard cash session

# ==============================================================================
# Top-level calibrated constants — 基于 SPX 0DTE 标定，换标的/换券商须重新观察
# ==============================================================================
SAMPLE_INTERVAL_SECONDS = 5
MAX_POINTS = 5000
MAX_SIGNALS = 200
SPX_POINT_SCALE = 1.0

SAFETY_TEXT = "仅观察 · 非建议"
SAFETY_CODE = "OBSERVATION_ONLY"

# Parity / BS-IV bounds
SPX_PAIR_BAND_PTS = 25.0
DESYNC_MAX_DIFF_PTS = 25.0
MIN_TAU_SECONDS = 15.0
IV_MIN = 0.01
IV_MAX = 5.0

# Liquidity bounds
LIQ_DELTA_MIN = 0.08
LIQ_DELTA_MAX = 0.48
LIQ_SCORE_CAP = 60.0
DEFAULT_MISSING_SIZE = 10.0
MAX_MISSING_PULLS_PER_SIDE = 3
EMPTY_BID_ASK_FLOOR = 0.50

# EMA & Rolling windows
EMA_TAU_SECONDS = 18.0
BUCKET_SECONDS = 30
BASELINE_WINDOW_SECONDS = 3600
SURGE_WINDOW_SECONDS = 300
MIN_BASE60_BUCKETS = 8
MIN_OLS_BUCKETS = 20
OLS_DIFF_SECONDS = 180
CLOSE_SILENCE_SECONDS = 45.0
MAX_DATA_GAP_SECONDS = 90.0
DATA_GAP_LOOKBACK_SECONDS = 240.0

# Hysteresis & Cooldowns (seconds)
COOLDOWN_LATE_RICH_CALLS_TOP = 600.0
COOLDOWN_LATE_PUT_FLEX_OVERTAKE = 240.0
COOLDOWN_VOL_CRUSH_TURN = 600.0
COOLDOWN_LATE_PUT_EXHAUSTION = 300.0
COOLDOWN_RICH_PUTS_FLOOR_ACCUM = 1800.0
COOLDOWN_SPOT_UP_VOL_UP_RESID = 600.0
COOLDOWN_LIQ_SIGNAL = 300.0
COOLDOWN_TXN_SIGNAL = 240.0
COOLDOWN_SKEW_SIGNAL = 300.0

VERIFIED_MICRO_SIGNALS = frozenset({
    "late_rich_calls_top",
    "late_put_flex_overtake_bear",
    "vol_crush_turn_confirm",
    "late_put_exhaustion_bull",
    "rich_puts_floor_accum_bull",
    "spot_up_vol_up_resid",
    "skew_steepening_bear",
    "call_skew_inversion_bull",
    "ep4_pullback_ready_bull",
    "ep4_pullback_ready_bear",
})

SIGNAL_META: dict[str, dict[str, str]] = {
    "late_rich_calls_top": {"label": "尾盘Call偏贵逃顶", "short": "★Call多竭/逃顶", "direction": "BEAR", "priority": "HIGH"},
    "late_put_flex_overtake_bear": {"label": "尾盘Put曲率反超", "short": "▼Put反超看空", "direction": "BEAR", "priority": "HIGH"},
    "vol_crush_turn_confirm": {"label": "急跌降波确认反转", "short": "◆VolCrush转强", "direction": "BULL", "priority": "HIGH"},
    "late_put_exhaustion_bull": {"label": "尾盘Put空竭修复", "short": "★Put空竭", "direction": "BULL", "priority": "HIGH"},
    "rich_puts_floor_accum_bull": {"label": "高Put曲率筑底吸筹", "short": "▲Put筑底承接", "direction": "BULL", "priority": "HIGH"},
    "spot_up_vol_up_resid": {"label": "急拉升波残差滞涨", "short": "★Call多竭", "direction": "BEAR", "priority": "NORMAL"},
    "skew_steepening_bear": {"label": "25Δ Put偏度急陡(看空预警)", "short": "▼Skew急陡空", "direction": "BEAR", "priority": "HIGH"},
    "call_skew_inversion_bull": {"label": "25Δ Call偏度倒挂(看多追价)", "short": "▲Call偏度倒挂多", "direction": "BULL", "priority": "HIGH"},
    "liq_bilateral_withdrawal_shock": {"label": "双边撤单冲击红牌(禁接飞刀)", "short": "⛔Liq双边撤单", "direction": "WATCH", "priority": "WARN"},
    "ep4_pullback_ready_bull": {"label": "Ep.4五步回踩就绪(BULL)", "short": "🔔Ep4回踩BULL", "direction": "BULL", "priority": "HIGH"},
    "ep4_pullback_ready_bear": {"label": "Ep.4五步回踩就绪(BEAR)", "short": "🔔Ep4回踩BEAR", "direction": "BEAR", "priority": "HIGH"},
    "call_liq_repel": {"label": "Call L1撤单排斥", "short": "L1 Call排斥", "direction": "BEAR", "priority": "NORMAL"},
    "put_liq_repel": {"label": "Put L1撤单托底", "short": "L1 Put排斥", "direction": "BULL", "priority": "NORMAL"},
    "put_liq_vacuum_watch": {"label": "下行流动性真空(慎接飞刀)", "short": "⚠Put真空警示", "direction": "WATCH", "priority": "WARN"},
    "mm_skew_reprice_bear": {"label": "大单尖峰后做市商偏度重定价(空)", "short": "Skew重定价空", "direction": "BEAR", "priority": "NORMAL"},
    "mm_skew_reprice_bull": {"label": "大单尖峰后做市商偏度重定价(多)", "short": "Skew重定价多", "direction": "BULL", "priority": "NORMAL"},
    "txn_call_exhaustion": {"label": "Call买单尖峰力竭", "short": "Txn Call力竭", "direction": "BEAR", "priority": "NORMAL"},
    "txn_put_exhaustion": {"label": "Put买单尖峰力竭", "short": "Txn Put力竭", "direction": "BULL", "priority": "NORMAL"},
}


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def effective_variance_tau_years(
    secs_to_close: float,
    secs_from_open: float,
    session_total_secs: float = SESSION_SECONDS,
) -> tuple[float, float]:
    """U-shaped intraday Variance Clock with 60s ATM singularity floor."""
    total = max(3600.0, float(session_total_secs))
    u = _clamp(float(secs_from_open) / total, 0.0, 1.0)
    base_e_close = math.exp(-1.0 / 0.12)

    def _cum_w(x: float) -> float:
        return x + 0.09 * (1.0 - math.exp(-x / 0.10)) + 0.084 * (math.exp(-(1.0 - x) / 0.12) - base_e_close)

    w_full = _cum_w(1.0)
    w_now = _cum_w(u)
    var_frac = _clamp((w_full - w_now) / max(w_full, 1e-9), 0.0, 1.0)
    # Respect exact close proximity when <60s left linearly, otherwise smooth Variance Clock with 60s floor.
    eff_tau_sec = max(60.0, var_frac * total) if secs_to_close > 60.0 else max(MIN_TAU_SECONDS, var_frac * total)
    return eff_tau_sec / SECONDS_PER_YEAR, var_frac


def _bsm_forward(forward: float, strike: float, t_years: float, sigma: float, right: str) -> tuple[float, float, float]:
    """Return (price, delta, vega_per_unit_vol) under Forward Black-76 (df=1)."""
    sqrt_t = math.sqrt(t_years)
    sig_sqrt = sigma * sqrt_t
    d1 = (math.log(forward / strike) + 0.5 * sigma * sigma * t_years) / sig_sqrt
    d2 = d1 - sig_sqrt
    nd1 = _norm_cdf(d1)
    nd2 = _norm_cdf(d2)
    if right == "C":
        price = forward * nd1 - strike * nd2
        delta = nd1
    else:
        price = strike * (1.0 - nd2) - forward * (1.0 - nd1)
        delta = nd1 - 1.0
    vega = forward * _norm_pdf(d1) * sqrt_t
    return price, delta, vega


def solve_forward_bs_iv(
    forward: float,
    strike: float,
    t_years: float,
    target_mid: float,
    right: str,
    *,
    max_iter: int = 8,
) -> tuple[float, float, float] | None:
    """Solve Forward BS-IV in [0.01, 5.0] using 8-step bracketed Newton-Raphson."""
    if forward <= 0 or strike <= 0 or t_years <= 0 or target_mid <= 0:
        return None
    r = right.upper()
    intrinsic = max(0.0, forward - strike) if r == "C" else max(0.0, strike - forward)
    if target_mid <= intrinsic:
        target_mid = intrinsic + 1e-4

    lo, hi = IV_MIN, IV_MAX
    p_lo, _, _ = _bsm_forward(forward, strike, t_years, lo, r)
    p_hi, _, _ = _bsm_forward(forward, strike, t_years, hi, r)
    if target_mid <= p_lo:
        sigma = lo
        _, delta, vega = _bsm_forward(forward, strike, t_years, sigma, r)
        return sigma, delta, vega
    if target_mid >= p_hi:
        sigma = hi
        _, delta, vega = _bsm_forward(forward, strike, t_years, sigma, r)
        return sigma, delta, vega

    sigma = 0.20
    for _ in range(max_iter):
        price, delta, vega = _bsm_forward(forward, strike, t_years, sigma, r)
        diff = price - target_mid
        if abs(diff) < 1e-5:
            return sigma, delta, vega
        if diff > 0:
            hi = min(hi, sigma)
        else:
            lo = max(lo, sigma)
        if vega > 1e-5:
            cand = sigma - diff / vega
            if lo < cand < hi:
                sigma = cand
            else:
                sigma = 0.5 * (lo + hi)
        else:
            sigma = 0.5 * (lo + hi)
    _, delta, vega = _bsm_forward(forward, strike, t_years, sigma, r)
    return sigma, delta, vega


def _interp_iv_at_delta(points: list[tuple[float, float]], target_abs_delta: float) -> float | None:
    """Linearly interpolate IV against |delta|, clamping gently at boundary points."""
    if not points:
        return None
    pts = sorted(points, key=lambda x: x[0])
    if len(pts) == 1 or target_abs_delta <= pts[0][0]:
        return pts[0][1]
    if target_abs_delta >= pts[-1][0]:
        return pts[-1][1]
    for i in range(1, len(pts)):
        d0, iv0 = pts[i - 1]
        d1, iv1 = pts[i]
        if d0 <= target_abs_delta <= d1:
            if abs(d1 - d0) < 1e-9:
                return 0.5 * (iv0 + iv1)
            w = (target_abs_delta - d0) / (d1 - d0)
            return iv0 + w * (iv1 - iv0)
    return pts[-1][1]


def _parse_contract_ts_strict(raw: Any) -> datetime | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo is not None else None
    if isinstance(raw, (int, float)):
        v = float(raw)
        if v > 1e12:
            v /= 1000.0
        return datetime.fromtimestamp(v, tz=timezone.utc)
    s = str(raw).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.astimezone(timezone.utc)


def _parse_utc(ts: datetime | str | int | float) -> datetime:
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    if isinstance(ts, (int, float)):
        v = float(ts)
        if v > 1e12:
            v /= 1000.0
        return datetime.fromtimestamp(v, tz=timezone.utc)
    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _secs_to_close_et(ts_utc: datetime) -> tuple[float, float, str]:
    """Return (secs_to_close, secs_from_open, session_date_et)."""
    et = ts_utc.astimezone(ET)
    d = et.date()
    ch, cm = nyse_close_hm(d)
    open_dt = et.replace(hour=9, minute=30, second=0, microsecond=0)
    close_dt = et.replace(hour=ch, minute=cm, second=0, microsecond=0)
    return (close_dt - et).total_seconds(), (et - open_dt).total_seconds(), d.isoformat()


def _causal_ols_residual_z(
    pairs: list[tuple[float, float]],
    cur_x: float,
    cur_y: float,
    *,
    slope_bounds: tuple[float, float] | None,
    sd_floor: float,
) -> float | None:
    """Fit OLS y ~ a + b*x on prior (x, y) pairs and return standardized residual of (cur_x, cur_y)."""
    if len(pairs) < MIN_OLS_BUCKETS:
        return None
    n = len(pairs)
    mx = sum(p[0] for p in pairs) / n
    my = sum(p[1] for p in pairs) / n
    sxx = sum((p[0] - mx) ** 2 for p in pairs)
    if sxx < 1e-9:
        slope = 0.0
    else:
        sxy = sum((p[0] - mx) * (p[1] - my) for p in pairs)
        slope = sxy / sxx
    if slope_bounds is not None:
        slope = _clamp(slope, slope_bounds[0], slope_bounds[1])
    intercept = my - slope * mx
    resids = [y - (intercept + slope * x) for x, y in pairs]
    sd = max(statistics.pstdev(resids) if len(resids) >= 2 else 0.0, sd_floor)
    cur_resid = cur_y - (intercept + slope * cur_x)
    return cur_resid / sd


@dataclass
class _PendingTxnSpike:
    side: str  # "C" or "P"
    ts_sec: float
    bs_flex_at_spike: float
    opp_liq_at_spike: float
    atm_iv_at_spike: float
    spot_at_spike: float


@dataclass
class MicrostructureEngine:
    """Stateful causal 0DTE Liq / Flex microstructure evaluator."""

    is_index: bool = True
    max_points: int = MAX_POINTS
    max_signals: int = MAX_SIGNALS

    session_date_et: str | None = field(default=None, init=False)
    points: deque[dict[str, Any]] = field(init=False)
    signals: deque[dict[str, Any]] = field(init=False)
    buckets_30s: deque[dict[str, Any]] = field(init=False)
    _bs_cp_ema: float | None = field(default=None, init=False)
    _last_ts_sec: float | None = field(default=None, init=False)
    _cooldowns: dict[str, float] = field(default_factory=dict, init=False)
    _armed: dict[str, bool] = field(default_factory=dict, init=False)
    _txn_history: deque[tuple[float, str, float]] = field(default_factory=deque, init=False)
    _pending_txn: _PendingTxnSpike | None = field(default=None, init=False)
    _call_depth_hist: deque[float] = field(default_factory=deque, init=False)
    _put_depth_hist: deque[float] = field(default_factory=deque, init=False)
    _ep4_state: dict[str, Any] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        self.reset()

    @staticmethod
    def _idle_ep4_state() -> dict[str, Any]:
        return {
            "stage": "IDLE",
            "direction": None,
            "stage_ts": 0.0,
            "touch_spot": None,
            "extreme_spot": None,
            "detail": "等待触位/成交确认",
        }

    def reset(self, session_date_et: str | None = None) -> None:
        self.session_date_et = session_date_et
        self.points = deque(maxlen=self.max_points)
        self.signals = deque(maxlen=self.max_signals)
        self.buckets_30s = deque(maxlen=2000)
        self._bs_cp_ema = None
        self._last_ts_sec = None
        self._cooldowns = {}
        self._armed = {
            "late_rich_calls_top": True,
            "late_put_flex_overtake_bear": True,
            "vol_crush_turn_confirm": True,
            "late_put_exhaustion_bull": True,
            "rich_puts_floor_accum_bull": True,
            "spot_up_vol_up_resid": True,
        }
        self._txn_history = deque(maxlen=2000)
        self._pending_txn = None
        self._call_depth_hist = deque(maxlen=60)
        self._put_depth_hist = deque(maxlen=60)
        self._ep4_state = self._idle_ep4_state()

    def _can_fire(self, sig_id: str, ts_sec: float, cooldown: float) -> bool:
        if not self._armed.get(sig_id, True):
            return False
        last = self._cooldowns.get(sig_id)
        return last is None or (ts_sec - last) >= cooldown

    def _emit_signal(
        self,
        sig_id: str,
        ts_utc: datetime,
        ts_sec: float,
        spot: float,
        detail: str,
        *,
        extra: dict[str, Any] | None = None,
        arm_after_fire: bool | None = None,
    ) -> dict[str, Any]:
        meta = SIGNAL_META.get(sig_id, {"label": sig_id, "short": sig_id, "direction": "WATCH", "priority": "NORMAL"})
        self._cooldowns[sig_id] = ts_sec
        if arm_after_fire is not None:
            self._armed[sig_id] = arm_after_fire
        et_dt = ts_utc.astimezone(ET)
        sig = {
            "id": sig_id,
            "label": meta["label"],
            "short": meta["short"],
            "direction": meta["direction"],
            "priority": meta["priority"],
            "verified": sig_id in VERIFIED_MICRO_SIGNALS,
            "ts_utc": ts_utc.isoformat(),
            "ts_ms": int(ts_sec * 1000),
            "et_time": et_dt.strftime("%H:%M:%S"),
            "spot": round(spot, 2),
            "detail": detail,
            "safety": SAFETY_TEXT,
            "safety_code": SAFETY_CODE,
            **(extra or {}),
        }
        self.signals.append(sig)
        return sig

    def update(
        self,
        spot: float,
        contracts: list[dict[str, Any]],
        ts: datetime | str | int | float,
        *,
        trades: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Consume one 5-second causal frame and return updated microstructure snapshot."""
        ts_utc = _parse_utc(ts)
        ts_sec = ts_utc.timestamp()
        secs_to_close, secs_from_open, sess_date = _secs_to_close_et(ts_utc)
        if self.session_date_et is not None and self.session_date_et != sess_date:
            self.reset(sess_date)
        else:
            self.session_date_et = sess_date

        if spot <= 0 or not math.isfinite(spot):
            return self._unavailable(ts_utc, ts_sec, spot, "spot 无效")

        pair_band = SPX_PAIR_BAND_PTS if self.is_index else max(2.5, spot * 0.025)
        desync_limit = DESYNC_MAX_DIFF_PTS if self.is_index else max(25.0, spot * 0.01)

        # Group by strike for Put-Call Parity forward calculation
        by_strike: dict[float, dict[str, dict[str, Any]]] = {}
        valid_contracts: list[dict[str, Any]] = []
        empty_bid_pulls: dict[str, int] = {"C": 0, "P": 0}
        sized_count = 0

        for raw in contracts:
            q_raw = raw.get("quoted_at") or raw.get("as_of") or raw.get("timestamp")
            if q_raw is not None:
                q_dt = _parse_contract_ts_strict(q_raw)
                if q_dt is None:
                    continue
                if q_dt.astimezone(ET).date().isoformat() != sess_date:
                    continue
                if q_dt > ts_utc + timedelta(seconds=5) or (ts_utc - q_dt).total_seconds() > 25.0:
                    continue
            right = str(raw.get("right") or "").strip().upper()
            if right not in ("C", "P"):
                continue
            try:
                strike = float(raw["strike"])
                bid = float(raw.get("bid") if raw.get("bid") is not None else raw.get("bid_usd", 0.0))
                ask = float(raw.get("ask") if raw.get("ask") is not None else raw.get("ask_usd", 0.0))
            except (KeyError, TypeError, ValueError):
                continue
            if strike <= 0 or not (math.isfinite(bid) and math.isfinite(ask)):
                continue

            bsz_raw = raw.get("bid_size")
            asz_raw = raw.get("ask_size")
            has_bid_sz = isinstance(bsz_raw, (int, float)) and not isinstance(bsz_raw, bool) and bsz_raw >= 0
            has_ask_sz = isinstance(asz_raw, (int, float)) and not isinstance(asz_raw, bool) and asz_raw >= 0

            # Track one-sided empty bid pull before filtering out bid<=0 from BSM pairs
            if bid <= 0.0 and ask >= EMPTY_BID_ASK_FLOOR:
                empty_bid_pulls[right] += 1
                continue
            if bid <= 0.0 or ask < bid:
                continue

            mid = 0.5 * (bid + ask)
            if has_bid_sz or has_ask_sz:
                sized_count += 1
            item = {
                "right": right,
                "strike": strike,
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "bid_size": float(bsz_raw) if has_bid_sz else None,
                "ask_size": float(asz_raw) if has_ask_sz else None,
            }
            valid_contracts.append(item)
            if abs(strike - spot) <= pair_band and (ask - bid) <= 25.0 and mid >= 0.10:
                by_strike.setdefault(strike, {})[right] = item

        forward_candidates: list[float] = []
        for strike, pair in by_strike.items():
            if "C" in pair and "P" in pair:
                forward_candidates.append(strike + pair["C"]["mid"] - pair["P"]["mid"])

        forward = statistics.median(forward_candidates) if forward_candidates else spot
        if len(forward_candidates) >= 2 and abs(forward - spot) > desync_limit:
            return self._unavailable(
                ts_utc,
                ts_sec,
                spot,
                "盘口与Spot未同步",
                extra={"forward": round(forward, 2), "parity_pairs": len(forward_candidates)},
            )

        if not valid_contracts:
            return self._unavailable(ts_utc, ts_sec, spot, "无有效双边期权报价")

        session_total_secs = max(3600.0, secs_to_close + secs_from_open)
        t_years, tau_var_frac = effective_variance_tau_years(secs_to_close, secs_from_open, session_total_secs)
        sqrt_t = math.sqrt(t_years)

        solved: list[dict[str, Any]] = []
        for item in valid_contracts:
            res = solve_forward_bs_iv(forward, item["strike"], t_years, item["mid"], item["right"])
            if res is None:
                continue
            iv, delta, vega = res
            solved.append({**item, "iv": iv, "delta": delta, "vega": vega})

        if not solved:
            return self._unavailable(ts_utc, ts_sec, spot, "BS-IV 求解样本不足")

        # ATM IV: 4 closest to |delta| = 0.50
        atm_sorted = sorted(solved, key=lambda x: abs(abs(x["delta"]) - 0.50))[:4]
        atm_iv = statistics.median(x["iv"] for x in atm_sorted)
        if atm_iv <= 0:
            return self._unavailable(ts_utc, ts_sec, spot, "ATM IV 无效")

        # Wing outlier filter
        max_k_dist = max(40.0, 4.5 * forward * atm_iv * sqrt_t)
        iv_hi = max(2.0, 3.0 * atm_iv)
        iv_lo = 0.25 * atm_iv
        filtered = [
            x for x in solved
            if iv_lo <= x["iv"] <= iv_hi and abs(x["strike"] - forward) <= max_k_dist
        ]
        if len(filtered) < 2:
            filtered = solved

        # Liquidity metrics
        size_backed = sized_count >= max(2, len(valid_contracts) // 3)
        call_scores: list[float] = []
        put_scores: list[float] = []
        call_depths: list[float] = []
        put_depths: list[float] = []
        call_delta_pts: list[tuple[float, float]] = []
        put_delta_pts: list[tuple[float, float]] = []
        quote_iv_by_key: dict[tuple[str, float], float] = {}

        for x in filtered:
            abs_d = abs(x["delta"])
            r = x["right"]
            k = x["strike"]
            quote_iv_by_key[(r, k)] = x["iv"]
            if r == "C" and k > forward:
                call_delta_pts.append((abs_d, x["iv"]))
            elif r == "P" and k < forward:
                put_delta_pts.append((abs_d, x["iv"]))

            is_otm = (r == "C" and k > forward) or (r == "P" and k < forward)
            if not is_otm or not (LIQ_DELTA_MIN <= abs_d <= LIQ_DELTA_MAX):
                continue
            vega_per_pt = x["vega"] / 100.0
            if vega_per_pt <= 1e-6:
                continue
            iv_spread = (x["ask"] - x["bid"]) / vega_per_pt
            if size_backed:
                bsz = x["bid_size"] if x["bid_size"] is not None else DEFAULT_MISSING_SIZE
                asz = x["ask_size"] if x["ask_size"] is not None else DEFAULT_MISSING_SIZE
                avg_sz = 0.5 * (bsz + asz)
                sc = min(LIQ_SCORE_CAP, iv_spread / (math.sqrt(max(0.0, avg_sz)) + 0.5))
                if r == "C":
                    call_depths.append(avg_sz)
                else:
                    put_depths.append(avg_sz)
            else:
                sc = min(LIQ_SCORE_CAP, iv_spread)
            if r == "C":
                call_scores.append(sc)
            else:
                put_scores.append(sc)

        # Missing bid pulls penalty when size_backed
        if size_backed:
            tau_ratio_term = 4.0 * math.sqrt(_clamp(tau_var_frac, 0.0, 2.0))
            for r_side, arr in (("C", call_scores), ("P", put_scores)):
                pulls = min(MAX_MISSING_PULLS_PER_SIDE, empty_bid_pulls[r_side])
                if pulls > 0:
                    max_val = max(arr) if arr else 0.0
                    penalty = min(LIQ_SCORE_CAP, max(max_val * 1.5, tau_ratio_term))
                    arr.extend([penalty] * pulls)

        otm_call_liq = sum(call_scores) / len(call_scores) if call_scores else 0.0
        otm_put_liq = sum(put_scores) / len(put_scores) if put_scores else 0.0
        otm_cp_liq_ratio = otm_call_liq / max(otm_put_liq, 0.05)
        pc_iv = otm_put_liq / max(otm_call_liq, 0.05)

        prior_5m = [p for p in self.points if p.get("available") and (ts_sec - SURGE_WINDOW_SECONDS) <= p["ts_sec"] < ts_sec]
        med_c = statistics.median(p["otm_call_liq"] for p in prior_5m) if prior_5m else otm_call_liq
        med_p = statistics.median(p["otm_put_liq"] for p in prior_5m) if prior_5m else otm_put_liq
        call_liq_surge = otm_call_liq / max(med_c, 0.05)
        put_liq_surge = otm_put_liq / max(med_p, 0.05)
        liq_asym = call_liq_surge / max(put_liq_surge, 0.2)
        put_liq_asym = put_liq_surge / max(call_liq_surge, 0.2)
        is_bilateral_shock = (
            min(call_liq_surge, put_liq_surge) >= 2.0
            and max(
                call_liq_surge / max(put_liq_surge, 1e-6),
                put_liq_surge / max(call_liq_surge, 1e-6),
            ) < 1.35
        )
        call_liq_drop_pct: float | None = None
        put_liq_drop_pct: float | None = None
        if size_backed and call_depths and put_depths:
            cur_c_depth = sum(call_depths) / len(call_depths)
            cur_p_depth = sum(put_depths) / len(put_depths)
            if len(self._call_depth_hist) >= 6:
                med_c_dep = statistics.median(self._call_depth_hist)
                if med_c_dep > 0:
                    call_liq_drop_pct = round((cur_c_depth - med_c_dep) / med_c_dep * 100.0, 2)
            if len(self._put_depth_hist) >= 6:
                med_p_dep = statistics.median(self._put_depth_hist)
                if med_p_dep > 0:
                    put_liq_drop_pct = round((cur_p_depth - med_p_dep) / med_p_dep * 100.0, 2)
            self._call_depth_hist.append(cur_c_depth)
            self._put_depth_hist.append(cur_p_depth)
        liq_withdrawal_shock = bool(
            is_bilateral_shock
            or (
                size_backed
                and call_liq_drop_pct is not None
                and put_liq_drop_pct is not None
                and call_liq_drop_pct <= -65.0
                and put_liq_drop_pct <= -65.0
            )
        )

        # Quote Flex
        iv15c = _interp_iv_at_delta(call_delta_pts, 0.15) or atm_iv
        iv15p = _interp_iv_at_delta(put_delta_pts, 0.15) or atm_iv
        iv25c = _interp_iv_at_delta(call_delta_pts, 0.25) or atm_iv
        iv25p = _interp_iv_at_delta(put_delta_pts, 0.25) or atm_iv

        call_flex_15d = _clamp(iv15c / atm_iv, 0.2, 15.0)
        put_flex_15d = _clamp(iv15p / atm_iv, 0.2, 15.0)
        rr25 = (iv25c - iv25p) / atm_iv
        bfly25 = (0.5 * (iv25c + iv25p) - atm_iv) / atm_iv
        bs_cp_flex = call_flex_15d / max(put_flex_15d, 1e-6)

        if self._bs_cp_ema is None or self._last_ts_sec is None:
            bs_cp_ema = bs_cp_flex
        else:
            dt = _clamp(ts_sec - self._last_ts_sec, 0.0, 60.0)
            alpha = 1.0 - math.exp(-dt / EMA_TAU_SECONDS)
            bs_cp_ema = alpha * bs_cp_flex + (1.0 - alpha) * self._bs_cp_ema
        self._bs_cp_ema = bs_cp_ema

        # Causal 30s-bucketed 60m baseline
        cur_bucket_id = int(ts_sec // BUCKET_SECONDS)
        cutoff_60m = ts_sec - BASELINE_WINDOW_SECONDS
        prior_buckets = [
            b for b in self.buckets_30s
            if b["bucket_id"] < cur_bucket_id and b["ts_sec"] >= cutoff_60m
        ]

        bs_cp_base60: float | None = None
        bs_cp_sd60: float | None = None
        bs_cp_exc: float | None = None
        bs_cp_z60: float | None = None
        if len(prior_buckets) >= MIN_BASE60_BUCKETS:
            vals = [b["bs_cp_ema"] for b in prior_buckets]
            bs_cp_base60 = statistics.median(vals)
            bs_cp_sd60 = max(statistics.pstdev(vals) if len(vals) >= 2 else 0.0, 0.015)
            bs_cp_exc = bs_cp_ema - bs_cp_base60
            bs_cp_z60 = bs_cp_exc / bs_cp_sd60

        # Update current 30s bucket in deque (latest causal value for this 30s bucket)
        cur_bucket_obj = {
            "bucket_id": cur_bucket_id,
            "ts_sec": ts_sec,
            "spot": spot,
            "atm_iv": atm_iv,
            "rr25": rr25,
            "bs_cp_ema": bs_cp_ema,
        }
        if self.buckets_30s and self.buckets_30s[-1]["bucket_id"] == cur_bucket_id:
            self.buckets_30s[-1] = cur_bucket_obj
        else:
            self.buckets_30s.append(cur_bucket_obj)

        # 30s-bucketed causal spot-vol residual regression (3m changes over prior 60m buckets)
        bucket_by_id = {b["bucket_id"]: b for b in self.buckets_30s}
        ols_atm_pairs: list[tuple[float, float]] = []
        ols_rr_pairs: list[tuple[float, float]] = []
        for b in prior_buckets:
            ref = bucket_by_id.get(b["bucket_id"] - 6)  # 6 * 30s = 180s
            if ref is None:
                continue
            d_spot = b["spot"] - ref["spot"]
            ols_atm_pairs.append((d_spot, b["atm_iv"] - ref["atm_iv"]))
            ols_rr_pairs.append((d_spot, b["rr25"] - ref["rr25"]))

        cur_ref_b = bucket_by_id.get(cur_bucket_id - 6)
        res_atm_z: float | None = None
        res_rr25_z: float | None = None
        d_rr25_3m: float | None = None
        if cur_ref_b is not None:
            cur_d_spot = spot - cur_ref_b["spot"]
            d_rr25_3m = rr25 - cur_ref_b["rr25"]
            res_atm_z = _causal_ols_residual_z(
                ols_atm_pairs, cur_d_spot, atm_iv - cur_ref_b["atm_iv"],
                slope_bounds=(-0.02, 0.0), sd_floor=0.004,
            )
            res_rr25_z = _causal_ols_residual_z(
                ols_rr_pairs, cur_d_spot, d_rr25_3m,
                slope_bounds=None, sd_floor=0.008,
            )

        # Txn Flex optional computation
        txn_call_flex, txn_put_flex, txn_call_excess, txn_put_excess, txn_best = self._compute_txn_flex(
            ts_sec, spot, atm_iv, quote_iv_by_key, trades or [],
        )

        # Check gaps in last 4m
        gap_blocked = self._has_data_gap(ts_sec)

        point = {
            "available": True,
            "status": "OK",
            "ts_utc": ts_utc.isoformat(),
            "ts_sec": ts_sec,
            "ts_ms": int(ts_sec * 1000),
            "et_time": ts_utc.astimezone(ET).strftime("%H:%M:%S"),
            "spot": round(spot, 4),
            "forward": round(forward, 4),
            "atm_iv": round(atm_iv, 6),
            "size_backed": size_backed,
            "otm_call_liq": round(otm_call_liq, 4),
            "otm_put_liq": round(otm_put_liq, 4),
            "otm_cp_liq_ratio": round(otm_cp_liq_ratio, 4),
            "pc_iv": round(pc_iv, 4),
            "call_liq_surge": round(call_liq_surge, 4),
            "put_liq_surge": round(put_liq_surge, 4),
            "liq_asym": round(liq_asym, 4),
            "put_liq_asym": round(put_liq_asym, 4),
            "is_bilateral_shock": is_bilateral_shock,
            "liq_withdrawal_shock": liq_withdrawal_shock,
            "call_liq_drop_pct": call_liq_drop_pct,
            "put_liq_drop_pct": put_liq_drop_pct,
            "iv25c": round(iv25c, 6),
            "iv25p": round(iv25p, 6),
            "call_flex_15d": round(call_flex_15d, 6),
            "put_flex_15d": round(put_flex_15d, 6),
            "rr25": round(rr25, 6),
            "bfly25": round(bfly25, 6),
            "tau_var_frac": round(tau_var_frac, 4),
            "variance_clock": True,
            "d_rr25_3m": round(d_rr25_3m, 6) if d_rr25_3m is not None else None,
            "bs_cp_flex": round(bs_cp_flex, 6),
            "bs_cp_ema": round(bs_cp_ema, 6),
            "bs_cp_base60": round(bs_cp_base60, 6) if bs_cp_base60 is not None else None,
            "bs_cp_sd60": round(bs_cp_sd60, 6) if bs_cp_sd60 is not None else None,
            "bs_cp_exc": round(bs_cp_exc, 6) if bs_cp_exc is not None else None,
            "bs_cp_z60": round(bs_cp_z60, 4) if bs_cp_z60 is not None else None,
            "res_atm_z": round(res_atm_z, 4) if res_atm_z is not None else None,
            "res_rr25_z": round(res_rr25_z, 4) if res_rr25_z is not None else None,
            "txn_call_flex": round(txn_call_flex, 4) if txn_call_flex is not None else None,
            "txn_put_flex": round(txn_put_flex, 4) if txn_put_flex is not None else None,
            "txn_call_excess": round(txn_call_excess, 4) if txn_call_excess is not None else None,
            "txn_put_excess": round(txn_put_excess, 4) if txn_put_excess is not None else None,
            "safety": SAFETY_TEXT,
            "safety_code": SAFETY_CODE,
        }
        self.points.append(point)
        self._last_ts_sec = ts_sec

        # Evaluate signals unless silenced
        emitted: list[dict[str, Any]] = []
        if secs_to_close > CLOSE_SILENCE_SECONDS and not gap_blocked:
            emitted = self._evaluate_signals(
                point=point,
                ts_utc=ts_utc,
                ts_sec=ts_sec,
                secs_to_close=secs_to_close,
                secs_from_open=secs_from_open,
                txn_best=txn_best,
            )

        point["emitted_signals"] = emitted
        point["ep4_fsm"] = dict(self._ep4_state)
        return {**point, "active_signals": list(self.signals)[-12:]}

    def _unavailable(
        self,
        ts_utc: datetime,
        ts_sec: float,
        spot: float,
        reason: str,
        *,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._last_ts_sec = ts_sec
        return {
            "available": False,
            "status": reason,
            "ts_utc": ts_utc.isoformat(),
            "ts_sec": ts_sec,
            "ts_ms": int(ts_sec * 1000),
            "et_time": ts_utc.astimezone(ET).strftime("%H:%M:%S"),
            "spot": round(spot, 4) if math.isfinite(spot) else None,
            "emitted_signals": [],
            "active_signals": list(self.signals)[-12:],
            "safety": SAFETY_TEXT,
            "safety_code": SAFETY_CODE,
            **(extra or {}),
        }

    def _has_data_gap(self, ts_sec: float) -> bool:
        recent = [p["ts_sec"] for p in self.points if p.get("available") and (ts_sec - DATA_GAP_LOOKBACK_SECONDS) <= p["ts_sec"] <= ts_sec]
        if not recent:
            return False
        if (ts_sec - recent[-1]) > MAX_DATA_GAP_SECONDS:
            return True
        for i in range(1, len(recent)):
            if (recent[i] - recent[i - 1]) > MAX_DATA_GAP_SECONDS:
                return True
        return False

    def _compute_txn_flex(
        self,
        ts_sec: float,
        spot: float,
        atm_iv: float,
        quote_iv_by_key: dict[tuple[str, float], float],
        trades: list[dict[str, Any]],
    ) -> tuple[float | None, float | None, float | None, float | None, dict[str, Any] | None]:
        best_by_side: dict[str, tuple[float, float, float, float]] = {}
        min_dist = 5.0 if self.is_index else max(0.5, spot * 0.005)

        for tr in trades:
            side_aggr = str(tr.get("side") or "").strip().upper()
            if side_aggr in ("B", "BB", "BID", "SELL"):
                continue
            r = str(tr.get("right") or "").strip().upper()
            if r not in ("C", "P"):
                continue
            try:
                strike = float(tr["strike"])
                iv = float(tr["iv"])
                prem = float(tr.get("premium_usd") or 0.0)
            except (KeyError, TypeError, ValueError):
                continue
            if iv <= 0 or prem < 10_000.0:
                continue
            if r == "C" and (strike - spot) < min_dist:
                continue
            if r == "P" and (spot - strike) < min_dist:
                continue
            q_iv = float(tr.get("quote_iv") or quote_iv_by_key.get((r, strike)) or atm_iv)
            score = (iv - q_iv) / atm_iv + 0.25 * (iv / atm_iv)
            # Prefer explicit active buys
            if side_aggr in ("A", "AA", "ASK", "BUY"):
                score += 0.05
            prev = best_by_side.get(r)
            if prev is None or score > prev[0]:
                flex = iv / atm_iv
                excess = iv - q_iv
                best_by_side[r] = (score, flex, excess, prem)

        c_flex = best_by_side["C"][1] if "C" in best_by_side else None
        p_flex = best_by_side["P"][1] if "P" in best_by_side else None
        c_exc = best_by_side["C"][2] if "C" in best_by_side else None
        p_exc = best_by_side["P"][2] if "P" in best_by_side else None

        if c_flex is not None:
            self._txn_history.append((ts_sec, "C", c_flex))
        if p_flex is not None:
            self._txn_history.append((ts_sec, "P", p_flex))

        best_overall: dict[str, Any] | None = None
        for r_side in ("C", "P"):
            if r_side not in best_by_side:
                continue
            _, flex, exc, prem = best_by_side[r_side]
            med15 = [v for t, s, v in self._txn_history if s == r_side and (ts_sec - 900.0) <= t < ts_sec]
            med_val = statistics.median(med15) if med15 else flex
            if prem >= 20_000.0 and exc >= 0.03 and flex >= max(1.85, 1.45 * med_val):
                if best_overall is None or flex > best_overall["flex"]:
                    best_overall = {"side": r_side, "flex": flex, "excess": exc, "premium_usd": prem}
        return c_flex, p_flex, c_exc, p_exc, best_overall

    def _point_before(self, target_ts: float, tol: float = 20.0) -> dict[str, Any] | None:
        best: dict[str, Any] | None = None
        best_diff = tol + 1.0
        for p in self.points:
            if not p.get("available"):
                continue
            d = abs(p["ts_sec"] - target_ts)
            if p["ts_sec"] <= target_ts + 2.0 and d < best_diff:
                best = p
                best_diff = d
        return best

    def _window_points(self, ts_sec: float, lookback: float) -> list[dict[str, Any]]:
        cutoff = ts_sec - lookback
        return [p for p in self.points if p.get("available") and p["ts_sec"] >= cutoff]

    def _evaluate_signals(
        self,
        *,
        point: dict[str, Any],
        ts_utc: datetime,
        ts_sec: float,
        secs_to_close: float,
        secs_from_open: float,
        txn_best: dict[str, Any] | None,
    ) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        spot = point["spot"]
        ps = SPX_POINT_SCALE if self.is_index else _clamp(spot / 7000.0, 0.01, 1.0)
        bilateral = point["is_bilateral_shock"]

        p_1m = self._point_before(ts_sec - 60.0)
        p_3m = self._point_before(ts_sec - 180.0)
        p_5m = self._point_before(ts_sec - 300.0)
        p_15m = self._point_before(ts_sec - 900.0)
        pts_30m = self._window_points(ts_sec, 1800.0)
        pts_20m = self._window_points(ts_sec, 1200.0)
        pts_10m = self._window_points(ts_sec, 600.0)
        pts_3m = self._window_points(ts_sec, 180.0)

        ret1 = (spot - p_1m["spot"]) if p_1m else 0.0
        ret3 = (spot - p_3m["spot"]) if p_3m else 0.0
        ret5 = (spot - p_5m["spot"]) if p_5m else 0.0
        ret15 = (spot - p_15m["spot"]) if p_15m else 0.0

        hi30 = max(p["spot"] for p in pts_30m) if pts_30m else spot
        lo30 = min(p["spot"] for p in pts_30m) if pts_30m else spot
        rng30 = hi30 - lo30
        pos30 = (spot - lo30) / max(rng30, 1e-6) if rng30 > 0 else 0.5

        z60 = point["bs_cp_z60"]
        exc = point["bs_cp_exc"]
        res_atm_z = point["res_atm_z"]
        res_rr25_z = point["res_rr25_z"]
        c_flex = point["call_flex_15d"]
        p_flex = point["put_flex_15d"]
        atm_iv = point["atm_iv"]
        rr25 = point["rr25"]

        # Hysteresis resets
        if z60 is not None and exc is not None:
            if z60 < 0.8 or exc < 0.005:
                self._armed["late_rich_calls_top"] = True
        if p_flex <= c_flex:
            self._armed["late_put_flex_overtake_bear"] = True
        if pos30 > 0.35:
            self._armed["vol_crush_turn_confirm"] = True
            self._armed["late_put_exhaustion_bull"] = True
            self._armed["rich_puts_floor_accum_bull"] = True
        if pos30 < 0.65:
            self._armed["spot_up_vol_up_resid"] = True

        # 1. late_rich_calls_top (BEAR)
        if (
            secs_to_close <= 35 * 60
            and not bilateral
            and z60 is not None and exc is not None
            and ret15 >= 6.0 * ps
            and ret5 >= 0.0
            and z60 >= 1.5
            and exc >= 0.02
            and self._can_fire("late_rich_calls_top", ts_sec, COOLDOWN_LATE_RICH_CALLS_TOP)
        ):
            out.append(self._emit_signal(
                "late_rich_calls_top", ts_utc, ts_sec, spot,
                f"尾盘Call曲率偏贵 z60={z60:.2f}, exc={exc:+.3f}, ret15={ret15:+.1f}pt",
                arm_after_fire=False,
            ))

        # 2. late_put_flex_overtake_bear (BEAR)
        if (
            secs_to_close <= 35 * 60
            and not bilateral
            and pos30 >= 0.65
            and rng30 >= 8.0 * ps
            and ret15 >= 4.0 * ps
            and p_flex > c_flex + 0.010
            and p_1m is not None
            and p_1m["put_flex_15d"] <= p_1m["call_flex_15d"] + 0.010
            and len(pts_3m) >= 2
        ):
            min_p_3m = min(p["put_flex_15d"] for p in pts_3m)
            max_c_3m = max(p["call_flex_15d"] for p in pts_3m)
            if (p_flex - min_p_3m) >= 0.030 and (max_c_3m - c_flex) >= 0.015:
                if self._can_fire("late_put_flex_overtake_bear", ts_sec, COOLDOWN_LATE_PUT_FLEX_OVERTAKE):
                    out.append(self._emit_signal(
                        "late_put_flex_overtake_bear", ts_utc, ts_sec, spot,
                        f"Put曲率反超Call (+{p_flex - c_flex:.3f}), pos30={pos30:.2f}",
                        arm_after_fire=False,
                    ))

        # 3. vol_crush_turn_confirm (BULL)
        if (
            pos30 <= 0.25
            and rng30 >= 8.0 * ps
            and p_3m is not None and p_1m is not None
            and res_rr25_z is not None and res_rr25_z >= 0.5
        ):
            drop_pre_3m = p_1m["spot"] - p_3m["spot"]
            atm_iv_surge_pre = (p_1m["atm_iv"] - p_3m["atm_iv"]) / max(p_3m["atm_iv"], 1e-6)
            atm_iv_drop_1m = (atm_iv - p_1m["atm_iv"]) / max(p_1m["atm_iv"], 1e-6)
            rr25_fix_1m = rr25 - p_1m["rr25"]
            if (
                drop_pre_3m <= -4.0 * ps
                and ret1 >= 0.5 * ps
                and atm_iv_surge_pre >= 0.03
                and atm_iv_drop_1m <= -0.02
                and rr25_fix_1m >= 0.015
                and self._can_fire("vol_crush_turn_confirm", ts_sec, COOLDOWN_VOL_CRUSH_TURN)
            ):
                out.append(self._emit_signal(
                    "vol_crush_turn_confirm", ts_utc, ts_sec, spot,
                    f"急跌后IV急降({atm_iv_drop_1m*100:+.1f}%) + RR25修复({rr25_fix_1m:+.3f})",
                    extra={"iv_crush_tailwind": True},
                    arm_after_fire=False,
                ))

        # 4. late_put_exhaustion_bull (BULL)
        if (
            secs_to_close <= 35 * 60
            and not bilateral
            and pos30 <= 0.25
            and rng30 >= 10.0 * ps
            and ret15 <= -6.0 * ps
            and z60 is not None
            and res_rr25_z is not None and res_rr25_z >= 1.0
            and ret1 >= 0.3 * ps
            and pts_10m
        ):
            z_vals_10m = [p["bs_cp_z60"] for p in pts_10m if p.get("bs_cp_z60") is not None]
            exc_vals_10m = [p["bs_cp_exc"] for p in pts_10m if p.get("bs_cp_exc") is not None]
            max_p_10m = max(p["put_flex_15d"] for p in pts_10m)
            if (
                z_vals_10m and exc_vals_10m
                and min(z_vals_10m) <= -1.5 and min(exc_vals_10m) <= -0.025
                and (z60 - min(z_vals_10m)) >= 0.8
                and (max_p_10m - p_flex) >= 0.008
                and self._can_fire("late_put_exhaustion_bull", ts_sec, COOLDOWN_LATE_PUT_EXHAUSTION)
            ):
                out.append(self._emit_signal(
                    "late_put_exhaustion_bull", ts_utc, ts_sec, spot,
                    f"尾盘Put空竭修复 z60={z60:+.2f}, res_rr25_z={res_rr25_z:+.2f}",
                    arm_after_fire=False,
                ))

        # 5. rich_puts_floor_accum_bull (BULL)
        if (
            secs_from_open >= 20 * 60
            and secs_to_close >= 45 * 60
            and len(pts_30m) >= 4
            and rng30 >= 10.0 * ps
            and (3.0 * ps) <= (spot - lo30) <= (14.0 * ps)
            and ret3 >= 3.0 * ps
            and pts_20m
        ):
            rich_share = sum(1 for p in pts_30m if p["put_flex_15d"] >= 1.12 and p["call_flex_15d"] <= 1.00) / len(pts_30m)
            bottom_pts = [p for p in pts_30m if (p["spot"] - lo30) <= 6.0 * ps]
            bottom_span = (bottom_pts[-1]["ts_sec"] - bottom_pts[0]["ts_sec"]) if len(bottom_pts) >= 2 else 0.0
            max_iv_20m = max(p["atm_iv"] for p in pts_20m)
            iv_drop_20m = (max_iv_20m - atm_iv) / max(max_iv_20m, 1e-6)
            if (
                rich_share >= 0.75
                and bottom_span >= 8 * 60
                and iv_drop_20m >= 0.05
                and self._can_fire("rich_puts_floor_accum_bull", ts_sec, COOLDOWN_RICH_PUTS_FLOOR_ACCUM)
            ):
                out.append(self._emit_signal(
                    "rich_puts_floor_accum_bull", ts_utc, ts_sec, spot,
                    f"底部反复测试({bottom_span/60:.0f}m) + Put贵占比{rich_share*100:.0f}% + IV回落{iv_drop_20m*100:.1f}%",
                    arm_after_fire=False,
                ))

        # 6. spot_up_vol_up_resid (BEAR)
        if (
            secs_from_open >= 15 * 60
            and secs_to_close > 25 * 60
            and z60 is not None and z60 >= 0.0
            and pos30 >= 0.75
            and rng30 >= 8.0 * ps
            and p_3m is not None and p_1m is not None
            and res_atm_z is not None and res_rr25_z is not None
        ):
            pre_rally_3m = p_1m["spot"] - p_3m["spot"]
            if (
                pre_rally_3m >= 4.0 * ps
                and ret1 <= -0.3 * ps
                and res_atm_z >= 1.2
                and res_rr25_z <= -0.8
                and self._can_fire("spot_up_vol_up_resid", ts_sec, COOLDOWN_SPOT_UP_VOL_UP_RESID)
            ):
                out.append(self._emit_signal(
                    "spot_up_vol_up_resid", ts_utc, ts_sec, spot,
                    f"急拉升波滞涨 res_atm_z={res_atm_z:+.2f}, res_rr25_z={res_rr25_z:+.2f}",
                    arm_after_fire=False,
                ))

        # 6b. 25-Delta Intraday Skew Steepening & Call Skew Inversion (Doc 06)
        if not bilateral and res_rr25_z is not None and p_3m is not None:
            skew_3m_chg = rr25 - p_3m["rr25"]
            if (
                res_rr25_z <= -2.0
                and skew_3m_chg <= -0.025
                and self._can_fire("skew_steepening_bear", ts_sec, COOLDOWN_SKEW_SIGNAL)
            ):
                out.append(self._emit_signal(
                    "skew_steepening_bear", ts_utc, ts_sec, spot,
                    f"25Δ Put偏度急陡 res_rr25_z={res_rr25_z:+.2f}, ΔRR25_3m={skew_3m_chg:+.3f}",
                ))
            if (
                res_rr25_z >= 2.0
                and skew_3m_chg >= 0.025
                and rr25 > 0.0
                and self._can_fire("call_skew_inversion_bull", ts_sec, COOLDOWN_SKEW_SIGNAL)
            ):
                out.append(self._emit_signal(
                    "call_skew_inversion_bull", ts_utc, ts_sec, spot,
                    f"25Δ Call偏度倒挂 res_rr25_z={res_rr25_z:+.2f}, RR25={rr25:+.3f}",
                ))

        # 7. L1 Repel vs Liquidity Vacuum guardrail
        c_surge = point["call_liq_surge"]
        p_surge = point["put_liq_surge"]
        cp_ratio = point["otm_cp_liq_ratio"]
        pc_ratio = point["pc_iv"]
        if not bilateral:
            if point["size_backed"]:
                if (
                    c_surge >= 1.55 and point["liq_asym"] >= 1.35 and cp_ratio >= 1.35
                    and self._can_fire("call_liq_repel", ts_sec, COOLDOWN_LIQ_SIGNAL)
                ):
                    out.append(self._emit_signal(
                        "call_liq_repel", ts_utc, ts_sec, spot,
                        f"L1 Call撤单排斥 surge={c_surge:.2f}x, asym={point['liq_asym']:.2f}",
                    ))
                if (
                    p_surge >= 1.55 and point["put_liq_asym"] >= 1.35 and pc_ratio >= 1.35
                    and self._can_fire("put_liq_repel", ts_sec, COOLDOWN_LIQ_SIGNAL)
                ):
                    out.append(self._emit_signal(
                        "put_liq_repel", ts_utc, ts_sec, spot,
                        f"L1 Put撤单托底 surge={p_surge:.2f}x, asym={point['put_liq_asym']:.2f}",
                    ))
            else:
                # size_backed == False: NEVER emit put_liq_repel; only vacuum watch warning
                if (
                    p_surge >= 1.85 and point["put_liq_asym"] >= 1.65 and pc_ratio >= 1.65
                    and self._can_fire("put_liq_vacuum_watch", ts_sec, COOLDOWN_LIQ_SIGNAL)
                ):
                    out.append(self._emit_signal(
                        "put_liq_vacuum_watch", ts_utc, ts_sec, spot,
                        f"下行流动性真空慎接飞刀 (无L1深度) p_surge={p_surge:.2f}x",
                    ))

        # 8. Optional Txn spike & 60s two-branch confirmation
        if self._pending_txn is not None:
            pend = self._pending_txn
            if (ts_sec - pend.ts_sec) <= 60.0:
                if pend.side == "C":
                    flex_lift = point["call_flex_15d"] - pend.bs_flex_at_spike
                    opp_pull = point["otm_put_liq"] / max(pend.opp_liq_at_spike, 0.05)
                    if flex_lift >= max(0.06, 0.05 * pend.bs_flex_at_spike) or opp_pull >= 1.20:
                        if self._can_fire("mm_skew_reprice_bull", ts_sec, COOLDOWN_TXN_SIGNAL):
                            out.append(self._emit_signal(
                                "mm_skew_reprice_bull", ts_utc, ts_sec, spot,
                                f"Call大单后偏度重定价 (+{flex_lift:.3f})",
                            ))
                        self._pending_txn = None
                    elif pos30 >= 0.70 and ((point["atm_iv"] - pend.atm_iv_at_spike) / max(pend.atm_iv_at_spike, 1e-6)) <= -0.02:
                        if self._can_fire("txn_call_exhaustion", ts_sec, COOLDOWN_TXN_SIGNAL):
                            out.append(self._emit_signal(
                                "txn_call_exhaustion", ts_utc, ts_sec, spot,
                                "Call主动买尖峰后未重定价且IV回落",
                            ))
                        self._pending_txn = None
                else:
                    flex_lift = point["put_flex_15d"] - pend.bs_flex_at_spike
                    opp_pull = point["otm_call_liq"] / max(pend.opp_liq_at_spike, 0.05)
                    if flex_lift >= max(0.06, 0.05 * pend.bs_flex_at_spike) or opp_pull >= 1.20:
                        if self._can_fire("mm_skew_reprice_bear", ts_sec, COOLDOWN_TXN_SIGNAL):
                            out.append(self._emit_signal(
                                "mm_skew_reprice_bear", ts_utc, ts_sec, spot,
                                f"Put大单后偏度重定价 (+{flex_lift:.3f})",
                            ))
                        self._pending_txn = None
                    elif pos30 <= 0.30 and ((point["atm_iv"] - pend.atm_iv_at_spike) / max(pend.atm_iv_at_spike, 1e-6)) <= -0.02:
                        if self._can_fire("txn_put_exhaustion", ts_sec, COOLDOWN_TXN_SIGNAL):
                            out.append(self._emit_signal(
                                "txn_put_exhaustion", ts_utc, ts_sec, spot,
                                "Put主动买尖峰后未重定价且IV回落",
                            ))
                        self._pending_txn = None
            else:
                self._pending_txn = None

        if txn_best is not None and self._pending_txn is None:
            s = txn_best["side"]
            self._pending_txn = _PendingTxnSpike(
                side=s,
                ts_sec=ts_sec,
                bs_flex_at_spike=point["call_flex_15d"] if s == "C" else point["put_flex_15d"],
                opp_liq_at_spike=point["otm_put_liq"] if s == "C" else point["otm_call_liq"],
                atm_iv_at_spike=point["atm_iv"],
                spot_at_spike=spot,
            )

        # 9. Liq bilateral withdrawal shock red card & Ep.4 5-step pullback FSM
        if point.get("liq_withdrawal_shock"):
            self._ep4_state = self._idle_ep4_state()
            if self._can_fire("liq_bilateral_withdrawal_shock", ts_sec, 180.0):
                out.append(self._emit_signal(
                    "liq_bilateral_withdrawal_shock",
                    ts_utc,
                    ts_sec,
                    spot,
                    f"双边深度骤降/点差扩散 red card (call_drop={point.get('call_liq_drop_pct')}, put_drop={point.get('put_liq_drop_pct')})",
                ))
        else:
            ep4_sig = self._step_ep4_fsm(point=point, ts_utc=ts_utc, ts_sec=ts_sec, txn_best=txn_best)
            if ep4_sig is not None:
                out.append(ep4_sig)

        return out

    def _step_ep4_fsm(
        self,
        *,
        point: dict[str, Any],
        ts_utc: datetime,
        ts_sec: float,
        txn_best: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        """Causal 5-step Ep.4 Pullback Bell FSM: IDLE -> 1_RING_TOUCH -> 2_TXN_SIDE -> 3_WAIT_PULLBACK -> 4_READY."""
        st = self._ep4_state
        stage = str(st.get("stage") or "IDLE")
        spot = float(point["spot"])
        stage_ts = float(st.get("stage_ts") or 0.0)

        if stage != "IDLE":
            max_age = 120.0 if stage == "4_READY" else 600.0
            if (ts_sec - stage_ts) > max_age:
                self._ep4_state = self._idle_ep4_state()
                stage = "IDLE"
                st = self._ep4_state

        z60 = point.get("bs_cp_z60")
        ring_touch = (
            (z60 is not None and abs(float(z60)) >= 1.5)
            or (point.get("size_backed") and (float(point["call_liq_surge"]) >= 1.55 or float(point["put_liq_surge"]) >= 1.55))
        )

        txn_dir: str | None = None
        if txn_best is not None:
            txn_dir = "BULL" if txn_best["side"] == "C" else "BEAR"
        elif point.get("txn_call_excess") is not None and float(point["txn_call_excess"]) >= 0.025:
            txn_dir = "BULL"
        elif point.get("txn_put_excess") is not None and float(point["txn_put_excess"]) >= 0.025:
            txn_dir = "BEAR"

        if stage == "IDLE":
            if ring_touch:
                self._ep4_state = {
                    "stage": "1_RING_TOUCH",
                    "direction": None,
                    "stage_ts": ts_sec,
                    "touch_spot": spot,
                    "extreme_spot": spot,
                    "detail": f"铃触位 @ {spot:.2f}，等待 Txn 定边",
                }
            return None

        if stage == "1_RING_TOUCH":
            if txn_dir is not None:
                self._ep4_state = {
                    "stage": "2_TXN_SIDE",
                    "direction": txn_dir,
                    "stage_ts": ts_sec,
                    "touch_spot": float(st.get("touch_spot") or spot),
                    "extreme_spot": spot,
                    "detail": f"Txn 定边 {txn_dir} @ {spot:.2f}，严格不追脉冲",
                }
            return None

        direction = str(st.get("direction") or "")
        touch_spot = float(st.get("touch_spot") or spot)
        extreme_spot = float(st.get("extreme_spot") or spot)
        if direction == "BULL":
            extreme_spot = max(extreme_spot, spot)
        elif direction == "BEAR":
            extreme_spot = min(extreme_spot, spot)

        pb_req = max(0.5, spot * 0.0001)
        inv_buf = max(2.0, spot * 0.0004)
        if stage in ("2_TXN_SIDE", "3_WAIT_PULLBACK"):
            inval = (spot < touch_spot - inv_buf) if direction == "BULL" else (spot > touch_spot + inv_buf)
            if inval:
                self._ep4_state = self._idle_ep4_state()
                return None
            pulled_back = (
                (spot <= extreme_spot - pb_req) if direction == "BULL" else (spot >= extreme_spot + pb_req)
            )
            if pulled_back:
                self._ep4_state = {
                    "stage": "4_READY",
                    "direction": direction,
                    "stage_ts": ts_sec,
                    "touch_spot": touch_spot,
                    "extreme_spot": extreme_spot,
                    "detail": f"4.READY {direction} 回踩就绪 @ {spot:.2f}（极值 {extreme_spot:.2f}）",
                }
                sig_id = "ep4_pullback_ready_bull" if direction == "BULL" else "ep4_pullback_ready_bear"
                if self._can_fire(sig_id, ts_sec, 240.0):
                    return self._emit_signal(sig_id, ts_utc, ts_sec, spot, self._ep4_state["detail"])
                return None
            if stage == "2_TXN_SIDE" and ts_sec > stage_ts:
                self._ep4_state = {
                    "stage": "3_WAIT_PULLBACK",
                    "direction": direction,
                    "stage_ts": ts_sec,
                    "touch_spot": touch_spot,
                    "extreme_spot": extreme_spot,
                    "detail": f"3.等回踩 {direction}（不追高，当前极值 {extreme_spot:.2f}）",
                }
            else:
                st["extreme_spot"] = extreme_spot
            return None

        return None

    def snapshot(self) -> dict[str, Any]:
        """Return JSON-serializable state for UI & resonance consumers."""
        latest = self.points[-1] if self.points else None
        return {
            "available": bool(latest and latest.get("available")),
            "latest": latest,
            "series": [
                {
                    "ts_ms": p["ts_ms"],
                    "et_time": p["et_time"],
                    "spot": p["spot"],
                    "otm_call_liq": p["otm_call_liq"],
                    "otm_put_liq": p["otm_put_liq"],
                    "call_liq_surge": p["call_liq_surge"],
                    "put_liq_surge": p["put_liq_surge"],
                    "call_flex_15d": p["call_flex_15d"],
                    "put_flex_15d": p["put_flex_15d"],
                    "bs_cp_ema": p["bs_cp_ema"],
                    "bs_cp_base60": p["bs_cp_base60"],
                    "bs_cp_sd60": p["bs_cp_sd60"],
                    "bs_cp_z60": p["bs_cp_z60"],
                    "txn_call_flex": p["txn_call_flex"],
                    "txn_put_flex": p["txn_put_flex"],
                    "size_backed": p["size_backed"],
                    "liq_withdrawal_shock": p.get("liq_withdrawal_shock", False),
                    "iv25c": p.get("iv25c"),
                    "iv25p": p.get("iv25p"),
                    "rr25": p.get("rr25"),
                }
                for p in list(self.points)[-400:]
                if p.get("available")
            ],
            "ep4_fsm": dict(self._ep4_state),
            "signals": list(self.signals),
            "point_count": len(self.points),
            "safety": SAFETY_TEXT,
            "safety_code": SAFETY_CODE,
        }


def evaluate_microstructure_resonance(
    micro: MicrostructureEngine | dict[str, Any] | None,
    at_utc: datetime | str | int | float,
    market_side: str,
) -> dict[str, Any]:
    """Query verified microstructure resonance in the past 600s for Pulse tiering."""
    side_norm = str(market_side or "").strip().upper()
    want_dir = "BULL" if side_norm in ("C", "CALL", "BULL") else ("BEAR" if side_norm in ("P", "PUT", "BEAR") else None)

    if micro is None or want_dir is None:
        return {
            "alignment": "neutral",
            "flex_crowded": False,
            "iv_crush_tailwind": False,
            "matched_signals": [],
        }

    ts_sec = _parse_utc(at_utc).timestamp()
    if isinstance(micro, MicrostructureEngine):
        signals_list = list(micro.signals)
        latest = micro.points[-1] if micro.points else None
    elif isinstance(micro, dict):
        signals_list = list(micro.get("signals") or [])
        latest = micro.get("latest")
    else:
        signals_list = []
        latest = None

    recent_verified = [
        s for s in signals_list
        if s.get("verified")
        and (ts_sec - 600.0) <= (_parse_utc(s["ts_utc"]).timestamp() if s.get("ts_utc") else float(s.get("ts_ms", 0)) / 1000.0) <= ts_sec + 1e-6
    ]

    aligned_sigs = [s for s in recent_verified if s.get("direction") == want_dir]
    opposed_sigs = [s for s in recent_verified if s.get("direction") in ("BULL", "BEAR") and s.get("direction") != want_dir]

    if opposed_sigs:
        alignment = "opposed"
    elif aligned_sigs:
        alignment = "aligned"
    else:
        alignment = "neutral"

    z60 = latest.get("bs_cp_z60") if isinstance(latest, dict) else None
    flex_crowded = bool(
        z60 is not None
        and ((want_dir == "BULL" and float(z60) >= 1.5) or (want_dir == "BEAR" and float(z60) <= -1.5))
    )
    iv_crush_tailwind = any(
        s.get("id") == "vol_crush_turn_confirm" or s.get("iv_crush_tailwind")
        for s in aligned_sigs
    )

    return {
        "alignment": alignment,
        "flex_crowded": flex_crowded,
        "iv_crush_tailwind": iv_crush_tailwind,
        "matched_signals": aligned_sigs if alignment == "aligned" else opposed_sigs,
    }
