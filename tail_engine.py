"""Pure deterministic Stage-A computation engine for SPX tail observation.

Zero I/O, zero network, zero wall-clock calls. All time comparisons operate on
explicit UTC timestamps and caller-provided `issued_at` cutoffs.

Observational prototype only: does NOT score CALL/PUT votes, produce trading
signals, simulate option P&L, or infer official exchange MOC imbalance.
"""

from __future__ import annotations

from datetime import date, datetime, time as dtime, timedelta, timezone
import hashlib
import json
import math
from typing import Any
from zoneinfo import ZoneInfo

from flow_revisions import revision_rank
from flow_strategy import parse_occ_symbol
import market_calendar as mcal
from tail_stage_bc import evaluate_stage_b_checkpoint, evaluate_stage_c_votes

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

VERSION = "spx_tail_observer_a1"
ISSUE_GRACE_SEC = 3.0
MAX_DELAY_SEC = 2.0
MAX_QUOTE_AGE_SEC = 2.0
MAX_LEG_SYNC_SEC = 2.0
MAX_ATM_DISTANCE_PTS = 5.0
QUOTE_RECOVERY_WINDOW_SEC = 60.0

PREVIEW_CHECKPOINTS = ("CP_51", "CP_55", "CP_61")
ALL_CHECKPOINTS = ("CP_50", "CP_51", "CP_52", "CP_55", "CP_56", "CP_57", "CP_59", "CP_61")

STAGE_A_DISCLAIMER = "Stage A 仅作研究采样与质量观测，不生成方向预测、期权收益或交易信号。"


def flow_aggregate_key(row: dict[str, Any]) -> str:
    """Resolve canonical Flow aggregate key including `trade_id` alias."""
    return str(row.get("aggregate_id") or row.get("id") or row.get("trade_id") or "").strip()


def flow_revision_rank(row: dict[str, Any]) -> tuple[int, int, int]:
    """Normalize Flow WS/REST revision & withdrawal fields before delegating to `revision_rank`."""
    seq = row.get("revision_seq")
    if seq is None:
        seq = row.get("revisionSeq")
    if seq is None:
        seq = row.get("revision")
    if seq is None:
        seq = row.get("version")
    if seq is None:
        seq = row.get("seq")
    busted = False
    for k in ("is_busted", "isBusted", "is_cancelled", "cancelled", "canceled"):
        val = row.get(k)
        if val is not None and str(val).strip().lower() not in {"false", "0", "none", ""}:
            busted = True
            break
    if not busted:
        rev_st = str(row.get("revision_status") or row.get("status") or "").strip().upper()
        if rev_st in {"WITHDRAWN", "CANCELLED", "CANCELED", "BUSTED", "VOID", "REVOKED"}:
            busted = True
    if not busted and str(row.get("kind") or "").strip().lower() in {"bust", "cancel", "cancelled", "canceled", "withdrawn"}:
        busted = True
    norm = {
        "revision_seq": seq,
        "is_busted": busted,
        "kind": "bust" if busted else row.get("kind"),
    }
    return revision_rank(norm)


def parse_ts_utc(raw: Any) -> datetime | None:
    """Parse an explicit ISO-8601 timestamp with timezone offset to UTC."""
    if raw is None or isinstance(raw, (bool, int, float)):
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(UTC) if raw.tzinfo is not None else None
    s = str(raw).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.astimezone(UTC)


def finite_float(raw: Any, *, positive: bool = False, nonneg: bool = False) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(val):
        return None
    if positive and val <= 0.0:
        return None
    if nonneg and val < 0.0:
        return None
    return val


def minute_grade(snapshot: dict) -> tuple[str, str]:
    """Presentation only. Never mutate frozen evidence or promote an observed hint."""
    m = next(iter((snapshot.get("minutes") or {}).values()), {})
    obs = m.get("observed") or {}
    secs = obs.get("distinct_source_seconds")
    delay = finite_float(obs.get("max_delay_ms"), nonneg=True)
    gap = finite_float(obs.get("max_gap_sec"), nonneg=True)
    if snapshot.get("status") == "MISSED":
        return "C", "错过观察窗口"
    if type(secs) is not int or not 1 <= secs <= 60:
        return "C", "无可用点位"
    if (any(finite_float(obs.get(k), positive=True) is None
            for k in ("sample_open", "sample_high", "sample_low", "sample_close"))
            or finite_float(obs.get("range_pts"), nonneg=True) is None
            or finite_float(obs.get("delta_pts")) is None):
        return "C", "缺少有效价格"
    issues = []
    if secs < 60:
        issues.append(f"缺 {60-secs} 秒")
    if delay is None:
        issues.append("延迟未知")
    elif delay > MAX_DELAY_SEC * 1000:
        issues.append(f"最大延迟 {delay/1000:.3f} 秒")
    if len(m.get("epochs") or []) != 1:
        issues.append("连接切换或代次未知")
    if m.get("quality_class") == "UNAVAILABLE":
        issues.append("采集断档")
    if snapshot.get("status") not in ("STAGE_A_OBSERVED", "OBSERVED_PARTIAL"):
        issues.append("检查点条件未满足")
    if (not issues and m.get("verified_minute") is True and m.get("quality_class") == "VERIFIED_MINUTE"
            and not m.get("unavailable_reasons") and snapshot["status"] == "STAGE_A_OBSERVED"):
        return "A", "完整分钟"
    start = parse_ts_utc(m.get("window_start_utc"))
    first = parse_ts_utc(obs.get("first_source_ts"))
    last = parse_ts_utc(obs.get("last_source_ts"))
    edges = (start and first and last and 0 <= (first-start).total_seconds() < 1
             and 59 <= (last-start).total_seconds() < 60)
    if not edges:
        issues.append("首秒或末秒缺失")
    if gap is None or gap > 2:
        issues.append("最大间隔未知" if gap is None else f"最大间隔 {gap:g} 秒")
    reference = (
        snapshot.get("status") == "OBSERVED_PARTIAL" and m.get("quality_class") == "OBSERVED_ONLY"
        and not m.get("verified_minute") and len(m.get("epochs") or []) == 1
        and edges and gap is not None and gap <= 2 and secs >= 57 and delay is not None and delay <= 5000
        and (secs < 60 or delay > MAX_DELAY_SEC * 1000)
        and all(r.startswith(("SECONDS_", "DELAY_")) for r in m.get("unavailable_reasons", []))
    )
    return ("B" if reference else "C"), "，".join(issues) or "未通过完整性检查"


def safe_epoch(raw: Any, default: int = 0) -> int:
    if raw is None or isinstance(raw, bool):
        return default
    try:
        return int(raw)
    except (TypeError, ValueError, OverflowError):
        return default


def session_checkpoints(session_date_et: str) -> dict[str, Any]:
    """Return NYSE session schedule (handling regular & early-close half-days) and checkpoint timestamps."""
    d_obj = date.fromisoformat(session_date_et)
    if not mcal.is_nyse_trading_day(d_obj):
        return {
            "session_date_et": session_date_et,
            "is_trading_day": False,
            "close_hm_et": None,
            "close_utc": None,
            "warmup_utc": None,
            "checkpoints": {},
        }
    ch, cm = mcal.nyse_close_hm(d_obj)
    close_et = datetime.combine(d_obj, dtime(ch, cm), tzinfo=ET)
    close_utc = close_et.astimezone(UTC)

    offsets_min = {
        "CP_50": -10,
        "CP_51": -9,
        "CP_52": -8,
        "CP_55": -5,
        "CP_56": -4,
        "CP_57": -3,
        "CP_59": -1,
        "CP_61": +1,
    }
    cps: dict[str, dict[str, Any]] = {}
    for cid, off_m in offsets_min.items():
        sched_et = close_et + timedelta(minutes=off_m)
        sched_utc = sched_et.astimezone(UTC)
        cps[cid] = {
            "checkpoint_id": cid,
            "offset_minutes": off_m,
            "label_et": sched_et.strftime("%H:%M ET"),
            "scheduled_et": sched_et.isoformat(),
            "scheduled_utc": sched_utc.isoformat(),
            "window_end_utc": (sched_utc + timedelta(seconds=ISSUE_GRACE_SEC)).isoformat(),
            "scheduled_dt": sched_utc,
            "window_end_dt": sched_utc + timedelta(seconds=ISSUE_GRACE_SEC),
        }

    warmup_utc = (close_et - timedelta(minutes=30)).astimezone(UTC)
    return {
        "session_date_et": session_date_et,
        "is_trading_day": True,
        "is_early_close": ch < 16,
        "close_hm_et": f"{ch:02d}:{cm:02d}",
        "close_utc": close_utc.isoformat(),
        "close_dt": close_utc,
        "warmup_utc": warmup_utc.isoformat(),
        "warmup_dt": warmup_utc,
        "checkpoints": cps,
    }


def _gap_overlaps_half_open(
    ws: datetime | None,
    we: datetime | None,
    start_utc: datetime,
    end_utc: datetime,
) -> bool:
    """Return True if interval `[ws, we)` or zero-length point `ws == we` intersects `[start_utc, end_utc)`."""
    if ws is None or we is None:
        return True
    if we <= ws:
        return start_utc <= ws < end_utc
    return ws < end_utc and we > start_utc


def _count_sign_flips(prices: list[float], open_px: float) -> int | None:
    """Count non-zero sign changes of (price - open_px) along source sequence, ignoring equal prices."""
    if not prices:
        return None
    flips = 0
    prev_sign = 0
    for px in prices:
        diff = px - open_px
        if diff == 0.0:
            continue
        sign = 1 if diff > 0.0 else -1
        if prev_sign != 0 and sign != prev_sign:
            flips += 1
        prev_sign = sign
    return flips


def evaluate_minute_window(
    ticks: list[dict[str, Any]],
    *,
    start_utc: datetime,
    end_utc: datetime,
    issued_at: datetime,
    gaps: list[dict[str, Any]] | None = None,
    strict_avail_lt: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate one half-open `[start_utc, end_utc)` native SPX tick window strictly at `issued_at`.

    When `strict_avail_lt` is set (e.g., `CP_50` pre-15:50 judgment), rows with
    `available_at_utc >= strict_avail_lt` are excluded even if `issued_at` is inside `[T, T+3s)`.
    """
    eligible: list[tuple[datetime, int, float, int, datetime, datetime]] = []
    for row in ticks:
        ev_dt = parse_ts_utc(row.get("event_at_utc"))
        rx_dt = parse_ts_utc(row.get("received_at_utc"))
        av_dt = parse_ts_utc(row.get("available_at_utc"))
        px = finite_float(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            continue
        if strict_avail_lt is not None and av_dt >= strict_avail_lt:
            continue
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at or (strict_avail_lt is not None and sv_dt >= strict_avail_lt):
                continue
        if start_utc <= ev_dt < end_utc:
            ep = safe_epoch(row.get("connection_epoch"), 0)
            seq = safe_epoch(row.get("ingest_seq"), 0)
            eligible.append((ev_dt, seq, px, ep, rx_dt, av_dt))

    eligible.sort(key=lambda item: (item[0], item[1]))

    gap_cutoff = strict_avail_lt if strict_avail_lt is not None and strict_avail_lt < issued_at else issued_at
    overlapping_gaps: list[str] = []
    for g in (gaps or []):
        dom = str(g.get("domain") or "").lower()
        if dom not in ("index", "market", "control", "all"):
            continue
        g_av = parse_ts_utc(g.get("available_at_utc") or g.get("window_end_utc") or g.get("window_start_utc"))
        if g_av is not None and (g_av > gap_cutoff or (strict_avail_lt is not None and g_av >= strict_avail_lt)):
            continue
        if bool(g.get("source_ts_unknown")):
            # Missing source timestamps: check conservative [rx - 60s, rx] intersection
            ws = parse_ts_utc(g.get("window_start_utc"))
            we = parse_ts_utc(g.get("window_end_utc"))
            if _gap_overlaps_half_open(ws, we, start_utc, end_utc):
                overlapping_gaps.append(str(g.get("gap_kind") or "UNKNOWN_SOURCE_TS_GAP"))
            continue
        ws = parse_ts_utc(g.get("window_start_utc"))
        we = parse_ts_utc(g.get("window_end_utc"))
        if _gap_overlaps_half_open(ws, we, start_utc, end_utc):
            overlapping_gaps.append(str(g.get("gap_kind") or "INDEX_GAP"))

    selected_tick_evidence = [
        {
            "ingest_seq": item[1],
            "event_at_utc": item[0].isoformat(),
            "received_at_utc": item[4].isoformat(),
            "available_at_utc": item[5].isoformat(),
            "price": round(item[2], 4),
            "connection_epoch": item[3],
        }
        for item in eligible
    ]

    if not eligible:
        reasons = list(dict.fromkeys([*overlapping_gaps, "NO_TICKS_IN_WINDOW"]))
        return {
            "window_start_et": start_utc.astimezone(ET).strftime("%H:%M:%S"),
            "window_end_et": end_utc.astimezone(ET).strftime("%H:%M:%S"),
            "window_start_utc": start_utc.isoformat(),
            "window_end_utc": end_utc.isoformat(),
            "observed": {
                "tick_count": 0,
                "distinct_source_seconds": 0,
                "first_source_ts": None,
                "last_source_ts": None,
                "max_gap_sec": None,
                "max_delay_ms": None,
                "sample_open": None,
                "sample_high": None,
                "sample_low": None,
                "sample_close": None,
                "delta_pts": None,
                "range_pts": None,
                "body_ratio": None,
                "body_pct": None,
                "body_pct_int": None,
                "flips": None,
            },
            "verified_minute": False,
            "quality_class": "UNAVAILABLE",
            "unavailable_reasons": reasons,
            "epochs": [],
            "_selected_ticks": selected_tick_evidence,
        }

    source_dts = [item[0] for item in eligible]
    prices = [item[2] for item in eligible]
    epochs = sorted({item[3] for item in eligible})
    rx_dts = [item[4] for item in eligible]

    distinct_secs = len({int(math.floor(dt.timestamp())) for dt in source_dts})
    delays_ms = [(rx - ev).total_seconds() * 1000.0 for ev, _, _, _, rx, _ in eligible]
    max_delay_ms = max(delays_ms) if delays_ms else None

    gap_edges = [start_utc, *source_dts, end_utc]
    max_gap_sec = round(max((b - a).total_seconds() for a, b in zip(gap_edges, gap_edges[1:])), 3)

    s_open = prices[0]
    s_close = prices[-1]
    s_high = max(prices)
    s_low = min(prices)
    delta_pts = round(s_close - s_open, 4)
    range_pts = round(s_high - s_low, 4)
    body_ratio = (abs(delta_pts) / range_pts) if range_pts > 0.0 else 0.0
    body_pct = round(body_ratio * 100.0, 2)
    body_pct_int = int(round(body_ratio * 100.0))
    flips = _count_sign_flips(prices, s_open)

    reasons = list(dict.fromkeys(overlapping_gaps))
    if distinct_secs < 60:
        reasons.append(f"SECONDS_{distinct_secs}_OF_60")
    if max_delay_ms is not None and max_delay_ms > MAX_DELAY_SEC * 1000.0:
        reasons.append(f"DELAY_{int(round(max_delay_ms))}MS_GT_2000MS")
    if len(epochs) > 1:
        reasons.append("MULTI_CONNECTION_EPOCH")

    verified = (
        distinct_secs == 60
        and max_delay_ms is not None
        and max_delay_ms <= MAX_DELAY_SEC * 1000.0
        and len(epochs) == 1
        and not overlapping_gaps
    )
    quality_class = "VERIFIED_MINUTE" if verified else ("UNAVAILABLE" if overlapping_gaps else "OBSERVED_ONLY")

    return {
        "window_start_et": start_utc.astimezone(ET).strftime("%H:%M:%S"),
        "window_end_et": end_utc.astimezone(ET).strftime("%H:%M:%S"),
        "window_start_utc": start_utc.isoformat(),
        "window_end_utc": end_utc.isoformat(),
        "observed": {
            "tick_count": len(eligible),
            "distinct_source_seconds": distinct_secs,
            "first_source_ts": source_dts[0].isoformat(),
            "last_source_ts": source_dts[-1].isoformat(),
            "max_gap_sec": max_gap_sec,
            "max_delay_ms": max_delay_ms,
            "sample_open": round(s_open, 4),
            "sample_high": round(s_high, 4),
            "sample_low": round(s_low, 4),
            "sample_close": round(s_close, 4),
            "delta_pts": delta_pts,
            "range_pts": range_pts,
            "body_ratio": round(body_ratio, 6),
            "body_pct": body_pct,
            "body_pct_int": body_pct_int,
            "flips": flips,
        },
        "verified_minute": verified,
        "quality_class": quality_class,
        "unavailable_reasons": reasons,
        "epochs": epochs,
        "_selected_ticks": selected_tick_evidence,
    }


def _quote_modes_valid(q: dict[str, Any]) -> tuple[bool, str | None]:
    """Validate every preserved mode attribute (`quote_mode`, outer/inner mode & quote_mode)."""
    raw_fields = (
        ("quote_mode", q.get("quote_mode")),
        ("outer_mode", q.get("outer_mode")),
        ("outer_quote_mode", q.get("outer_quote_mode")),
        ("inner_mode", q.get("inner_mode")),
        ("inner_quote_mode", q.get("inner_quote_mode")),
    )
    seen: list[tuple[str, str]] = []
    for name, val in raw_fields:
        if val in (None, ""):
            continue
        s = str(val).strip().lower()
        if s != "live":
            return False, f"NON_LIVE_{name.upper()}_{s}"
        seen.append((name, s))
    if not seen:
        return False, "MISSING_LIVE_MODE"
    return True, None


def evaluate_straddle_space(
    quote_states: dict[str, dict[str, Any]],
    *,
    session_date_et: str,
    issued_at: datetime,
    spot: float | None,
    spot_ts: datetime | None,
    active_epoch: int | None,
    spot_ref_cutoff: datetime | None = None,
    confirmed_contracts: set[str] | frozenset[str] | None = None,
    recent_quote_gaps: list[dict[str, Any]] | None = None,
    quote_domain_degraded: bool = False,
    quote_gap_reasons: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Evaluate nearest-ATM SPXW reference contracts and synchronized straddle width `W = C_mid + P_mid`.

    Implements SA1-01, SA1-02 & SB1-01 fixes:
    - Rejects unconfirmed or post-unsubscription quotes (must satisfy active `confirmed_contracts`).
    - Validates all preserved outer/inner mode fields against `'live'` with zero conflicts.
    - Selects nearest strike K* FIRST across candidate SPXW same-day strikes (`tie -> lower K`),
      and fails closed if K* is missing/invalid rather than skipping to a neighboring strike.
    - Requires BOTH selected legs of K* to have valid post-gap quotes when a recent quote gap exists.
    """
    age_ref_dt = spot_ref_cutoff or issued_at
    base_out: dict[str, Any] = {
        "status": "UNAVAILABLE",
        "reason": None,
        "observation_at_utc": issued_at.isoformat(),
        "spot_cutoff_utc": age_ref_dt.isoformat(),
        "spot_usd": round(spot, 4) if spot is not None else None,
        "spot_ts_utc": spot_ts.isoformat() if spot_ts is not None else None,
        "near_call": None,
        "near_put": None,
        "otm_calls": [],
        "otm_puts": [],
        "otm_visibility_note": "可见合约（未证明相邻档完整）",
        "space": None,
        "valid_contracts_count": 0,
    }

    if quote_domain_degraded:
        base_out["reason"] = ";".join(dict.fromkeys(str(r) for r in quote_gap_reasons)) or "QUOTE_DOMAIN_DEGRADED"
        return base_out

    if spot is None or spot_ts is None or not math.isfinite(spot) or spot <= 0.0:
        base_out["reason"] = "MISSING_REF_SPX_SPOT"
        return base_out
    spot_age = (age_ref_dt - spot_ts).total_seconds()
    if not (0.0 <= spot_age <= MAX_QUOTE_AGE_SEC):
        base_out["reason"] = f"REF_SPX_SPOT_AGE_{round(spot_age, 3)}S_OUT_OF_RANGE"
        return base_out

    norm_confirmed = {str(s).strip().upper() for s in confirmed_contracts} if confirmed_contracts is not None else None

    latest_by_sym: dict[str, dict[str, Any]] = {}
    for sym, row in quote_states.items():
        if isinstance(row, list):
            cands = [r for r in row if (parse_ts_utc(r.get("available_at_utc")) or issued_at + timedelta(seconds=1)) <= issued_at]
            if not cands:
                continue
            cands.sort(key=lambda r: (parse_ts_utc(r.get("available_at_utc")).isoformat(), safe_epoch(r.get("ingest_seq"), 0)))
            latest = cands[-1]
        elif isinstance(row, dict):
            av_dt = parse_ts_utc(row.get("available_at_utc"))
            if av_dt is None or av_dt > issued_at:
                continue
            latest = row
        else:
            continue
        latest_by_sym[str(sym).strip().upper()] = latest

    valid_by_key: dict[tuple[float, str], dict[str, Any]] = {}
    rejected_reasons_by_sym: dict[str, str] = {}
    candidate_strikes: set[float] = set()

    if norm_confirmed is not None:
        for cs in norm_confirmed:
            try:
                occ_tk, exp, _, strike = parse_occ_symbol(cs)
                if occ_tk == "SPXW" and exp == session_date_et:
                    candidate_strikes.add(strike)
            except ValueError:
                pass

    for sym, q in latest_by_sym.items():
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(sym)
        except ValueError:
            rejected_reasons_by_sym[sym] = "BAD_OCC"
            continue
        if occ_tk != "SPXW" or exp != session_date_et:
            rejected_reasons_by_sym[sym] = "WRONG_UNDERLYING_OR_EXPIRY"
            continue
        if q.get("tombstone"):
            # Symbol was explicitly unsubscribed or cleared by stream break
            rejected_reasons_by_sym[sym] = str(q.get("reject_reason") or "UNSUBSCRIBED")
            continue
        candidate_strikes.add(strike)

        if str(q.get("status") or "").upper() != "VALID":
            rejected_reasons_by_sym[sym] = str(q.get("reject_reason") or q.get("status") or "INVALID")
            continue
        if not bool(q.get("confirmed")):
            rejected_reasons_by_sym[sym] = "UNCONFIRMED"
            continue
        if norm_confirmed is not None and sym not in norm_confirmed:
            rejected_reasons_by_sym[sym] = "NOT_IN_CONFIRMED_SUBS"
            continue
        modes_ok, mode_err = _quote_modes_valid(q)
        if not modes_ok:
            rejected_reasons_by_sym[sym] = mode_err or "BAD_MODE"
            continue
        q_ep = safe_epoch(q.get("connection_epoch"), -1)
        if active_epoch is not None and q_ep != int(active_epoch):
            rejected_reasons_by_sym[sym] = "STALE_EPOCH"
            continue
        sv_raw = q.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                rejected_reasons_by_sym[sym] = "FUTURE_SUPPLIER_VISIBLE"
                continue

        ev_dt = parse_ts_utc(q.get("event_at_utc"))
        rx_dt = parse_ts_utc(q.get("received_at_utc"))
        av_dt = parse_ts_utc(q.get("available_at_utc"))
        bid = finite_float(q.get("bid"), positive=True)
        ask = finite_float(q.get("ask"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or bid is None or ask is None:
            rejected_reasons_by_sym[sym] = "INCOMPLETE_FIELDS"
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            rejected_reasons_by_sym[sym] = "BAD_CLOCK_ORDER"
            continue
        if ask < bid:
            rejected_reasons_by_sym[sym] = "CROSSED_BOOK"
            continue
        spread = ask - bid
        if spread > max(0.30, 0.20 * bid):
            rejected_reasons_by_sym[sym] = "WIDE_SPREAD"
            continue
        age_sec = (issued_at - ev_dt).total_seconds()
        if not (0.0 <= age_sec <= MAX_QUOTE_AGE_SEC):
            rejected_reasons_by_sym[sym] = f"STALE_AGE_{round(age_sec, 2)}S"
            continue

        # Consumer backlog can make a pre-gap packet available after the gap.
        # A genuine refresh needs a new source quote, including the OTM display.
        blocking_gap = next((
            g for g in (recent_quote_gaps or [])
            if str(g.get("symbol") or "").strip().upper() in ("", sym)
            and ev_dt <= (parse_ts_utc(g.get("window_end_utc")) or parse_ts_utc(g.get("window_start_utc")) or issued_at)
        ), None)
        if blocking_gap is not None:
            leg = "CALL" if right == "C" else "PUT"
            rejected_reasons_by_sym[sym] = f"ATM_{leg}_UNRECOVERED_AFTER_{blocking_gap.get('gap_kind') or 'QUOTE_GAP'}"
            continue

        valid_by_key[(strike, right)] = {
            "symbol": sym,
            "ingest_seq": safe_epoch(q.get("ingest_seq"), 0),
            "strike": strike,
            "right": right,
            "bid": round(bid, 4),
            "ask": round(ask, 4),
            "mid": round(0.5 * (bid + ask), 4),
            "spread": round(spread, 4),
            "quoted_at_utc": ev_dt.isoformat(),
            "received_at_utc": rx_dt.isoformat(),
            "available_at_utc": av_dt.isoformat(),
            "age_ms": round(age_sec * 1000.0, 2),
            "connection_epoch": q_ep,
            "ev_dt": ev_dt,
            "av_dt": av_dt,
        }

    base_out["valid_contracts_count"] = len(valid_by_key)

    def _strip_dt(item: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in item.items() if k not in ("ev_dt", "av_dt")}

    calls = sorted([v for (_, r), v in valid_by_key.items() if r == "C"], key=lambda x: (abs(x["strike"] - spot), x["strike"]))
    puts = sorted([v for (_, r), v in valid_by_key.items() if r == "P"], key=lambda x: (abs(x["strike"] - spot), x["strike"]))
    if calls:
        base_out["near_call"] = _strip_dt(calls[0])
    if puts:
        base_out["near_put"] = _strip_dt(puts[0])

    # Strictly observable visible OTM contracts (not claiming adjacent strikes are complete)
    otm_c = sorted([v for (_, r), v in valid_by_key.items() if r == "C" and v["strike"] > spot], key=lambda x: x["strike"])
    otm_p = sorted([v for (_, r), v in valid_by_key.items() if r == "P" and v["strike"] < spot], key=lambda x: -x["strike"])
    base_out["otm_calls"] = [_strip_dt(x) for x in otm_c[:2]]
    base_out["otm_puts"] = [_strip_dt(x) for x in otm_p[:2]]

    if not candidate_strikes:
        base_out["reason"] = "NO_LIVE_SPXW_QUOTES"
        return base_out

    # SA1-02: Identify nearest candidate strike K* FIRST (tie favoring lower strike), never skip missing legs!
    k_star = sorted(candidate_strikes, key=lambda k: (abs(k - spot), k))[0]
    dist_star = abs(k_star - spot)
    if dist_star > MAX_ATM_DISTANCE_PTS:
        base_out["reason"] = f"NEAREST_STRIKE_{k_star:g}_DISTANCE_{round(dist_star, 2)}_GT_{MAX_ATM_DISTANCE_PTS:g}"
        return base_out

    c_leg = valid_by_key.get((k_star, "C"))
    p_leg = valid_by_key.get((k_star, "P"))
    if c_leg is None or p_leg is None:
        exp_c = f"SPXW{session_date_et.replace('-', '')[2:]}C{int(round(k_star * 1000)):08d}"
        exp_p = f"SPXW{session_date_et.replace('-', '')[2:]}P{int(round(k_star * 1000)):08d}"
        missing_parts = []
        if c_leg is None:
            missing_parts.append(f"C:{rejected_reasons_by_sym.get(exp_c, 'MISSING')}")
        if p_leg is None:
            missing_parts.append(f"P:{rejected_reasons_by_sym.get(exp_p, 'MISSING')}")
        base_out["reason"] = f"NEAREST_STRIKE_{k_star:g}_UNAVAILABLE ({', '.join(missing_parts)})"
        return base_out

    leg_diff = abs((c_leg["ev_dt"] - p_leg["ev_dt"]).total_seconds())
    if leg_diff > MAX_LEG_SYNC_SEC:
        base_out["reason"] = f"PAIR_{k_star:g}_DESYNC_{round(leg_diff, 3)}S_GT_2S"
        return base_out

    w = round(c_leg["mid"] + p_leg["mid"], 4)
    base_out["status"] = "OK"
    base_out["space"] = {
        "strike": k_star,
        "distance_pts": round(dist_star, 4),
        "call_symbol": c_leg["symbol"],
        "put_symbol": p_leg["symbol"],
        "call_ingest_seq": c_leg["ingest_seq"],
        "put_ingest_seq": p_leg["ingest_seq"],
        "call_mid": c_leg["mid"],
        "put_mid": p_leg["mid"],
        "call_quoted_at_utc": c_leg["quoted_at_utc"],
        "put_quoted_at_utc": p_leg["quoted_at_utc"],
        "leg_diff_ms": round(leg_diff * 1000.0, 2),
        "straddle_width_w": w,
        "upper_bound": round(k_star + w, 2),
        "lower_bound": round(k_star - w, 2),
        "scale_note": "同步 ATM 跨式权利金尺度（非方向概率）",
    }
    return base_out


class FlowStateReducer:
    """Shared deterministic Flow causal reducer used identically by live runtime and offline replay."""

    def __init__(
        self,
        *,
        session_date_et: str,
        warmup_dt: datetime,
        close_dt: datetime,
        cp50_cutoff_utc: datetime | None = None,
        max_keys: int = 100000,
    ) -> None:
        self.session_date_et = session_date_et
        self.warmup_dt = warmup_dt
        self.close_dt = close_dt
        self.cp50_cutoff_utc = cp50_cutoff_utc
        self.max_keys = max(1, int(max_keys))

        self.heads: dict[str, tuple[tuple[int, int, int], dict[str, Any] | None]] = {}
        self.known_contracts_by_key: dict[str, str] = {}
        self.visible_events_count = 0
        self.rejected_count = 0
        self.unattributable_cancels = 0
        self.capacity_exceeded = False
        self.call_premium_usd = 0.0
        self.put_premium_usd = 0.0
        self.active_orders_count = 0
        self._pre50: FlowStateReducer | None = (
            FlowStateReducer(
                session_date_et=session_date_et,
                warmup_dt=warmup_dt,
                close_dt=close_dt,
                cp50_cutoff_utc=None,
                max_keys=max_keys,
            )
            if cp50_cutoff_utc is not None
            else None
        )

    def _apply_order_delta(self, old_order: dict[str, Any] | None, new_order: dict[str, Any] | None) -> None:
        if old_order is not None:
            self.active_orders_count -= 1
            if old_order["right"] == "C":
                self.call_premium_usd -= float(old_order["premium_usd"])
            else:
                self.put_premium_usd -= float(old_order["premium_usd"])
        if new_order is not None:
            self.active_orders_count += 1
            if new_order["right"] == "C":
                self.call_premium_usd += float(new_order["premium_usd"])
            else:
                self.put_premium_usd += float(new_order["premium_usd"])

    def ingest(self, ev: dict[str, Any], *, cutoff_utc: datetime | None = None, strict_lt: bool = False) -> None:
        av_dt = parse_ts_utc(ev.get("available_at_utc"))
        if av_dt is None:
            return
        if cutoff_utc is not None and (av_dt >= cutoff_utc if strict_lt else av_dt > cutoff_utc):
            return
        sv_raw = ev.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or (cutoff_utc is not None and (sv_dt >= cutoff_utc if strict_lt else sv_dt > cutoff_utc)):
                return

        if self._pre50 is not None:
            self._pre50.ingest(ev, cutoff_utc=self.cp50_cutoff_utc, strict_lt=True)

        self.visible_events_count += 1
        payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else ev
        key = str(ev.get("aggregate_key") or "").strip() or flow_aggregate_key(payload)
        rank = flow_revision_rank(payload)

        raw_sym = (
            str(
                payload.get("contract_symbol")
                or payload.get("option_symbol")
                or ev.get("contract_symbol")
                or ""
            )
            .strip()
            .upper()
            .split(":")[-1]
        )
        if not raw_sym and key and key in self.known_contracts_by_key:
            raw_sym = self.known_contracts_by_key[key]

        if rank[2]:  # bust / cancel event
            cancel_ts = payload.get("occurred_at") or payload.get("occurredAt") or payload.get("timestamp") or ev.get("event_at_utc")
            if cancel_ts is not None:
                cancel_dt = parse_ts_utc(cancel_ts)
                if cancel_dt is None or cancel_dt > (parse_ts_utc(ev.get("received_at_utc")) or av_dt):
                    self.rejected_count += 1
                    return
            if not key or not raw_sym:
                if key and key in self.heads:
                    prior_rank, prior_order = self.heads[key]
                    if rank >= prior_rank or prior_order is not None:
                        self.heads[key] = (rank, None)
                        self._apply_order_delta(prior_order, None)
                else:
                    self.unattributable_cancels += 1
                return
            try:
                occ_tk, exp, _, _ = parse_occ_symbol(raw_sym)
            except ValueError:
                self.unattributable_cancels += 1
                return
            if occ_tk != "SPXW" or exp != self.session_date_et:
                self.rejected_count += 1
                return
            if key not in self.heads and len(self.heads) >= self.max_keys:
                self.capacity_exceeded = True
                return
            self.known_contracts_by_key[key] = raw_sym
            prior = self.heads.get(key)
            if prior is None:
                self.heads[key] = (rank, None)
            elif rank >= prior[0]:
                self.heads[key] = (rank, None)
                self._apply_order_delta(prior[1], None)
            return

        if not key:
            self.rejected_count += 1
            return
        if payload.get("kind") not in (None, "order"):
            self.rejected_count += 1
            return
        if not raw_sym:
            self.rejected_count += 1
            return
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(raw_sym)
        except ValueError:
            self.rejected_count += 1
            return
        if occ_tk != "SPXW" or exp != self.session_date_et:
            self.rejected_count += 1
            return
        occ_dt = parse_ts_utc(payload.get("occurred_at") or payload.get("occurredAt") or payload.get("timestamp") or ev.get("event_at_utc"))
        if occ_dt is None:
            self.rejected_count += 1
            return
        if cutoff_utc is not None and (occ_dt >= cutoff_utc if strict_lt else occ_dt > cutoff_utc):
            self.rejected_count += 1
            return
        if occ_dt.astimezone(ET).date().isoformat() != self.session_date_et:
            self.rejected_count += 1
            return
        if not (self.warmup_dt <= occ_dt < self.close_dt):
            self.rejected_count += 1
            return
        prem = finite_float(payload.get("premium_usd"), positive=True)
        cts = finite_float(payload.get("contracts") if payload.get("contracts") is not None else payload.get("size"), positive=True)
        if prem is None or cts is None:
            self.rejected_count += 1
            return

        prior = self.heads.get(key)
        if prior is None and len(self.heads) >= self.max_keys:
            self.capacity_exceeded = True
            return
        self.known_contracts_by_key[key] = raw_sym
        if prior is not None and (rank < prior[0] or (rank == prior[0] and prior[0][2])):
            return
        new_order = {
            "aggregate_key": key,
            "contract_symbol": raw_sym,
            "right": right,
            "strike": strike,
            "occurred_at_utc": occ_dt.isoformat(),
            "premium_usd": prem,
            "contracts": cts,
            "side": str(payload.get("side") or "").strip().upper(),
            "has_sweep": bool(payload.get("has_sweep")),
        }
        old_order = prior[1] if prior is not None else None
        self.heads[key] = (rank, new_order)
        self._apply_order_delta(old_order, new_order)

    def snapshot(
        self,
        *,
        flow_domain_degraded: bool = False,
        flow_gap_reasons: list[str] | tuple[str, ...] = (),
    ) -> dict[str, Any]:
        reasons = list(dict.fromkeys(str(r) for r in flow_gap_reasons))
        degraded = bool(flow_domain_degraded)
        if self.unattributable_cancels > 0:
            degraded = True
            if "UNATTRIBUTABLE_CANCEL" not in reasons:
                reasons.append("UNATTRIBUTABLE_CANCEL")
        if self.capacity_exceeded:
            degraded = True
            if "FLOW_STATE_CAPACITY_EXCEEDED" not in reasons:
                reasons.append("FLOW_STATE_CAPACITY_EXCEEDED")
        return {
            "status": "DEGRADED" if degraded else "OK",
            "degraded": degraded,
            "degraded_reasons": reasons,
            "visible_events_count": self.visible_events_count,
            "active_orders_count": self.active_orders_count,
            "call_premium_usd": round(self.call_premium_usd, 2),
            "put_premium_usd": round(self.put_premium_usd, 2),
            "rejected_count": self.rejected_count,
            "unattributable_cancels": self.unattributable_cancels,
            "capacity_exceeded": self.capacity_exceeded,
        }


    def snapshot_pre_50(
        self,
        *,
        flow_domain_degraded: bool = False,
        flow_gap_reasons: list[str] | tuple[str, ...] = (),
    ) -> dict[str, Any]:
        target = self._pre50 if self._pre50 is not None else self
        return target.snapshot(flow_domain_degraded=flow_domain_degraded, flow_gap_reasons=flow_gap_reasons)


def reconstruct_flow_as_of(
    flow_events: list[dict[str, Any]],
    *,
    session_date_et: str,
    cutoff_utc: datetime,
    strict_lt: bool = False,
    flow_domain_degraded: bool = False,
    flow_gap_reasons: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Causally reconstruct SPXW tail-window PM-expiring Flow health strictly as of `cutoff_utc`."""
    sched = session_checkpoints(session_date_et)
    if sched["is_trading_day"]:
        warmup_dt = sched["warmup_dt"]
        close_dt = sched["close_dt"]
    else:
        d_obj = date.fromisoformat(session_date_et)
        warmup_dt = datetime.combine(d_obj, dtime(9, 30), tzinfo=ET).astimezone(UTC)
        close_dt = datetime.combine(d_obj, dtime(16, 0), tzinfo=ET).astimezone(UTC)

    visible = []
    for ev in flow_events:
        av_dt = parse_ts_utc(ev.get("available_at_utc"))
        if av_dt is None or (av_dt >= cutoff_utc if strict_lt else av_dt > cutoff_utc):
            continue
        sv_raw = ev.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or (sv_dt >= cutoff_utc if strict_lt else sv_dt > cutoff_utc):
                continue
        visible.append(ev)
    visible.sort(key=lambda e: (str(e.get("available_at_utc") or ""), safe_epoch(e.get("ingest_seq"), 0)))

    reducer = FlowStateReducer(session_date_et=session_date_et, warmup_dt=warmup_dt, close_dt=close_dt)
    for ev in visible:
        reducer.ingest(ev, cutoff_utc=cutoff_utc, strict_lt=strict_lt)
    return reducer.snapshot(flow_domain_degraded=flow_domain_degraded, flow_gap_reasons=flow_gap_reasons)


def _find_first_tick_in_window(
    ticks: list[dict[str, Any]],
    *,
    win_start_utc: datetime,
    win_end_utc: datetime,
    issued_at: datetime,
    active_epoch: int | None = None,
    max_delay_sec: float = MAX_DELAY_SEC,
) -> tuple[dict[str, Any] | None, str | None]:
    """Return the first qualified native SPX tick with event_at and received_at in [win_start, win_end)."""
    cands: list[tuple[datetime, datetime, int, float, int, datetime]] = []
    for row in ticks:
        ev_dt = parse_ts_utc(row.get("event_at_utc"))
        rx_dt = parse_ts_utc(row.get("received_at_utc"))
        av_dt = parse_ts_utc(row.get("available_at_utc"))
        px = finite_float(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            continue
        ep = safe_epoch(row.get("connection_epoch"), 0)
        if active_epoch is not None and ep != int(active_epoch):
            continue
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                continue
        if win_start_utc <= ev_dt < win_end_utc and win_start_utc <= rx_dt < win_end_utc and av_dt < win_end_utc:
            delay = (rx_dt - ev_dt).total_seconds()
            if 0.0 <= delay <= max_delay_sec:
                cands.append((av_dt, ev_dt, safe_epoch(row.get("ingest_seq"), 0), px, ep, rx_dt))
    if not cands:
        return None, "NO_QUALIFIED_FIRST_TICK_IN_3S_WINDOW"
    cands.sort(key=lambda x: (x[0], x[2]))
    av_dt, ev_dt, seq, px, ep, rx_dt = cands[0]
    src_to_rx_ms = round((rx_dt - ev_dt).total_seconds() * 1000.0, 2)
    rx_to_avail_ms = round((av_dt - rx_dt).total_seconds() * 1000.0, 2)
    src_to_avail_ms = round((av_dt - ev_dt).total_seconds() * 1000.0, 2)
    return {
        "price": round(px, 4),
        "event_at_utc": ev_dt.isoformat(),
        "received_at_utc": rx_dt.isoformat(),
        "available_at_utc": av_dt.isoformat(),
        "ingest_seq": seq,
        "connection_epoch": ep,
        "src_to_rx_ms": src_to_rx_ms,
        "rx_to_avail_ms": rx_to_avail_ms,
        "src_to_avail_ms": src_to_avail_ms,
        "delay_ms": src_to_rx_ms,
    }, None


def _find_last_spot_before(
    ticks: list[dict[str, Any]],
    *,
    cutoff_utc: datetime,
    issued_at: datetime,
    strict_avail_lt: datetime | None = None,
    max_age_sec: float = MAX_QUOTE_AGE_SEC,
) -> tuple[float | None, datetime | None, str | None]:
    cands: list[tuple[datetime, int, float]] = []
    for row in ticks:
        ev_dt = parse_ts_utc(row.get("event_at_utc"))
        rx_dt = parse_ts_utc(row.get("received_at_utc"))
        av_dt = parse_ts_utc(row.get("available_at_utc"))
        px = finite_float(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            continue
        if strict_avail_lt is not None and av_dt >= strict_avail_lt:
            continue
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at or (strict_avail_lt is not None and sv_dt >= strict_avail_lt):
                continue
        if ev_dt < cutoff_utc and (cutoff_utc - ev_dt).total_seconds() <= max_age_sec:
            cands.append((ev_dt, safe_epoch(row.get("ingest_seq"), 0), px))
    if not cands:
        return None, None, "NO_QUALIFIED_SPX_WITHIN_2S"
    cands.sort(key=lambda x: (x[0], x[1]))
    ev_dt, _seq, px = cands[-1]
    return round(px, 4), ev_dt, None


def compute_input_digest(canonical_obj: dict[str, Any]) -> str:
    encoded = json.dumps(canonical_obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _collect_recent_quote_gaps(
    quote_gaps: list[dict[str, Any]],
    issued_at: datetime,
) -> tuple[bool, list[str], list[dict[str, Any]]]:
    """Filter quote gaps overlapping `[issued_at - 60s, issued_at]` for per-selected-leg recovery verification."""
    if not quote_gaps:
        return False, [], []
    recent_cutoff = issued_at - timedelta(seconds=QUOTE_RECOVERY_WINDOW_SEC)
    recent_gaps: list[dict[str, Any]] = []
    hard_degraded = False
    hard_reasons: list[str] = []
    for g in quote_gaps:
        ws = parse_ts_utc(g.get("window_start_utc"))
        we = parse_ts_utc(g.get("window_end_utc"))
        if _gap_overlaps_half_open(ws, we, recent_cutoff, issued_at + timedelta(microseconds=1)):
            recent_gaps.append(g)
            gk = str(g.get("gap_kind") or "QUOTE_GAP")
            if gk in ("STORAGE_LIMIT_EXCEEDED", "WORKER_EXCEPTION"):
                hard_degraded = True
                hard_reasons.append(gk)
    return hard_degraded, list(dict.fromkeys(hard_reasons)), recent_gaps


def evaluate_checkpoint(
    *,
    session_date_et: str,
    checkpoint_id: str,
    mode: str,
    issued_at: datetime,
    index_ticks: list[dict[str, Any]],
    quote_states: dict[str, Any],
    flow_events: list[dict[str, Any]] | None = None,
    flow_health_override: dict[str, Any] | None = None,
    gaps: list[dict[str, Any]] | None = None,
    domain_watermarks: dict[str, int] | None = None,
    consumed_audit: dict[str, Any] | None = None,
    active_epoch: int | None = None,
    active_flow_epoch: int | None = None,
    confirmed_contracts: set[str] | frozenset[str] | None = None,
    missed: bool = False,
    worker_healthy: bool = True,
    storage_degraded: bool = False,
    persisted_at_utc: str | None = None,
    prior_checkpoints: dict[str, dict[str, Any]] | None = None,
    gex_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate one Stage-A checkpoint snapshot strictly at `issued_at`.

    Enforces:
    - Hard `[T, T+3s)` issuance gate (`>= T+3s` forces `MISSED`, `< T` forces `UNAVAILABLE`).
    - Separated `data_cutoff_utc`, `frozen_at_utc`, `persisted_at_utc`.
    - `CP_50` pre-15:50 judgment strictly uses `available_at < T`.
    - Canonical SHA-256 `input_digest_sha256` built over exact persisted input tuples.
    """
    sched = session_checkpoints(session_date_et)
    if not sched["is_trading_day"]:
        raise ValueError(f"{session_date_et} is not a NYSE trading day")
    cp_meta = sched["checkpoints"][checkpoint_id]
    sched_dt = cp_meta["scheduled_dt"]
    win_end_dt = cp_meta["window_end_dt"]
    close_dt = sched["close_dt"]
    warmup_dt = sched["warmup_dt"]

    effective_missed = bool(missed)
    outside_reason: str | None = None
    if not effective_missed:
        if issued_at >= win_end_dt:
            effective_missed = True
            outside_reason = "OUTSIDE_ISSUE_WINDOW_GE_T_PLUS_3S"
        elif issued_at < sched_dt:
            outside_reason = "BEFORE_SCHEDULED_WINDOW"

    all_gaps = list(gaps or [])
    visible_gaps = []
    index_degraded_reasons: list[str] = []
    quote_gap_objs: list[dict[str, Any]] = []
    flow_gap_reasons: list[str] = []
    is_cp50 = checkpoint_id == "CP_50"
    for g in all_gaps:
        g_av = parse_ts_utc(g.get("available_at_utc") or g.get("window_end_utc") or g.get("window_start_utc"))
        if g_av is not None and g_av > issued_at:
            continue
        visible_gaps.append(g)
        dom = str(g.get("domain") or "").lower()
        gk = str(g.get("gap_kind") or "GAP")
        ws = parse_ts_utc(g.get("window_start_utc"))
        we = parse_ts_utc(g.get("window_end_utc"))
        if dom in ("index", "market", "control", "all"):
            index_degraded_reasons.append(gk)
        if dom in ("option_quote", "quote", "market", "control", "all"):
            quote_gap_objs.append(g)
        if dom in ("flow", "control", "all"):
            flow_cut = sched_dt if is_cp50 else issued_at
            if g_av is None or (g_av < sched_dt if is_cp50 else g_av <= issued_at):
                if _gap_overlaps_half_open(ws, we, warmup_dt, flow_cut + (timedelta(0) if is_cp50 else timedelta(microseconds=1))):
                    flow_gap_reasons.append(gk)

    # Separate minute windows strictly before T (for CP_50, available_at < T prevents late 15:49:59 leak!)
    minutes: dict[str, dict[str, Any]] = {}
    strict_lt = sched_dt if is_cp50 else None
    if is_cp50:
        minutes["m49"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps, strict_avail_lt=strict_lt)
    elif checkpoint_id == "CP_51":
        minutes["m50"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_52":
        minutes["m51"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_55":
        minutes["m54"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_56":
        minutes["m55"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_57":
        minutes["m56"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_59":
        minutes["m58"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
    elif checkpoint_id == "CP_61":
        minutes["m59"] = evaluate_minute_window(index_ticks, start_utc=close_dt - timedelta(minutes=1), end_utc=close_dt, issued_at=issued_at, gaps=visible_gaps)

    selected_tick_evidence: list[dict[str, Any]] = []
    clean_minutes: dict[str, dict[str, Any]] = {}
    for mk, mv in minutes.items():
        mv_copy = dict(mv)
        selected_tick_evidence.extend(mv_copy.pop("_selected_ticks", []))
        clean_minutes[mk] = mv_copy
    minutes = clean_minutes

    warmup_cut = sched_dt if is_cp50 else issued_at
    has_warmup = any(
        (parse_ts_utc(r.get("event_at_utc")) or issued_at) <= warmup_dt + timedelta(minutes=5)
        and (
            (av := parse_ts_utc(r.get("available_at_utc"))) is not None
            and (av < warmup_cut if is_cp50 else av <= warmup_cut)
        )
        for r in index_ticks
    )

    extra_obs: dict[str, Any] = {}
    ref_spot: float | None = None
    ref_spot_dt: datetime | None = None
    spot_err: str | None = None
    data_cutoff_dt = sched_dt if checkpoint_id == "CP_50" else issued_at

    if effective_missed:
        status = "MISSED"
        verdict = "MISSED"
        reasons = [outside_reason or "PROCESS_MISSED_ISSUE_WINDOW"]
    elif outside_reason == "BEFORE_SCHEDULED_WINDOW":
        status = "UNAVAILABLE"
        verdict = "UNAVAILABLE"
        reasons = ["BEFORE_SCHEDULED_WINDOW"]
    elif not worker_healthy or storage_degraded:
        status = "UNAVAILABLE"
        verdict = "UNAVAILABLE"
        reasons = []
        if not worker_healthy:
            reasons.append("WORKER_UNHEALTHY")
        if storage_degraded:
            reasons.append("STORAGE_LIMIT_EXCEEDED")
    elif checkpoint_id == "CP_55":
        ft, ft_err = _find_first_tick_in_window(
            index_ticks,
            win_start_utc=sched_dt,
            win_end_utc=win_end_dt,
            issued_at=issued_at,
            active_epoch=active_epoch,
        )
        extra_obs["first_tick_55"] = ft
        if ft is not None:
            ref_spot = float(ft["price"])
            ref_spot_dt = parse_ts_utc(ft["event_at_utc"])
        else:
            spot_err = ft_err
        m54 = minutes["m54"]
        if ft is None or m54["quality_class"] == "UNAVAILABLE":
            status = "UNAVAILABLE"
            verdict = "UNAVAILABLE"
            reasons = list(dict.fromkeys([*m54["unavailable_reasons"], *([ft_err] if ft_err else [])]))
        else:
            status = "STAGE_A_OBSERVED" if m54["verified_minute"] else "OBSERVED_PARTIAL"
            verdict = "STAGE_A_OBSERVE_ONLY"
            reasons = list(m54["unavailable_reasons"])
    elif checkpoint_id == "CP_61":
        m59 = minutes["m59"]
        tail_gap_blocked = (m59["quality_class"] == "UNAVAILABLE") or len(m59.get("epochs") or []) > 1
        last_px, last_dt, last_err = _find_last_spot_before(index_ticks, cutoff_utc=close_dt, issued_at=issued_at)
        if last_px is None:
            extra_obs["last_visible_spx"] = {
                "price": None,
                "raw_price": None,
                "event_at_utc": None,
                "verified": False,
                "label": "PENDING",
                "reason": last_err,
            }
            ref_spot, ref_spot_dt, spot_err = None, None, last_err
            status = "UNAVAILABLE" if m59["quality_class"] == "UNAVAILABLE" else "PENDING"
            verdict = "UNAVAILABLE"
            reasons = list(dict.fromkeys([last_err or "NO_CLOSE_SPX", *m59["unavailable_reasons"]]))
        elif tail_gap_blocked:
            extra_obs["last_visible_spx"] = {
                "price": None,
                "raw_price": last_px,
                "event_at_utc": last_dt.isoformat() if last_dt is not None else None,
                "verified": False,
                "label": "UNVERIFIED_RAW_TAIL_SPX",
                "reason": "TAIL_WINDOW_GAP_OR_EPOCH_BREAK",
            }
            ref_spot, ref_spot_dt, spot_err = None, None, "UNVERIFIED_TAIL_SPOT"
            status = "UNAVAILABLE"
            verdict = "UNAVAILABLE"
            reasons = list(dict.fromkeys([*m59["unavailable_reasons"], "UNVERIFIED_TAIL_WINDOW_GAP"]))
        else:
            extra_obs["last_visible_spx"] = {
                "price": last_px,
                "raw_price": last_px,
                "event_at_utc": last_dt.isoformat() if last_dt is not None else None,
                "verified": True,
                "label": "最后可见 SPX",
                "reason": None,
            }
            ref_spot, ref_spot_dt, spot_err = last_px, last_dt, None
            status = "STAGE_A_OBSERVED" if m59["verified_minute"] else "OBSERVED_PARTIAL"
            verdict = "STAGE_A_OBSERVE_ONLY"
            reasons = list(m59["unavailable_reasons"])
    else:
        if is_cp50:
            ft50, _ = _find_first_tick_in_window(
                index_ticks,
                win_start_utc=sched_dt,
                win_end_utc=win_end_dt,
                issued_at=issued_at,
                active_epoch=active_epoch,
            )
            extra_obs["first_tick_50_separate"] = ft50
            # SB0-02: CP_50 primary reference spot MUST be strictly available_at < sched_dt (immune to post-T ticks!)
            ref_spot, ref_spot_dt, spot_err = _find_last_spot_before(
                index_ticks,
                cutoff_utc=sched_dt,
                issued_at=issued_at,
                strict_avail_lt=sched_dt,
            )
        else:
            ref_spot, ref_spot_dt, spot_err = _find_last_spot_before(index_ticks, cutoff_utc=issued_at, issued_at=issued_at)
        primary_m = next(iter(minutes.values()))
        if not has_warmup and primary_m["observed"]["tick_count"] == 0:
            status = "WARMING_UP"
            verdict = "WARMING_UP"
            reasons = ["MISSING_WARMUP_HISTORY", *primary_m["unavailable_reasons"]]
        elif primary_m["quality_class"] == "UNAVAILABLE":
            status = "UNAVAILABLE"
            verdict = "UNAVAILABLE"
            reasons = list(primary_m["unavailable_reasons"])
        else:
            status = "STAGE_A_OBSERVED" if primary_m["verified_minute"] else "OBSERVED_PARTIAL"
            verdict = "STAGE_A_OBSERVE_ONLY"
            reasons = list(primary_m["unavailable_reasons"])

    if not effective_missed and checkpoint_id != "CP_61" and spot_err and spot_err not in reasons:
        reasons.append(spot_err)

    q_hard_deg, q_hard_reasons, recent_q_gaps = _collect_recent_quote_gaps(quote_gap_objs, issued_at)
    straddle_space = evaluate_straddle_space(
        quote_states,
        session_date_et=session_date_et,
        issued_at=issued_at,
        spot=ref_spot,
        spot_ts=ref_spot_dt,
        active_epoch=active_epoch,
        spot_ref_cutoff=data_cutoff_dt,
        confirmed_contracts=confirmed_contracts,
        recent_quote_gaps=recent_q_gaps,
        quote_domain_degraded=q_hard_deg,
        quote_gap_reasons=q_hard_reasons,
    )

    if flow_health_override is not None:
        flow_health = dict(flow_health_override)
        if flow_gap_reasons:
            flow_health["degraded"] = True
            flow_health["status"] = "DEGRADED"
            flow_health["degraded_reasons"] = list(dict.fromkeys([*(flow_health.get("degraded_reasons") or []), *flow_gap_reasons]))
    else:
        flow_health = reconstruct_flow_as_of(
            list(flow_events or []),
            session_date_et=session_date_et,
            cutoff_utc=sched_dt if is_cp50 else issued_at,
            strict_lt=is_cp50,
            flow_domain_degraded=bool(flow_gap_reasons),
            flow_gap_reasons=flow_gap_reasons,
        )

    # Canonical input evidence for deterministic replay verification (SA0-05)
    selected_quote_evidence = []
    for sym_k in sorted(quote_states.keys()):
        qv = quote_states[sym_k]
        if isinstance(qv, dict):
            av_q = parse_ts_utc(qv.get("available_at_utc"))
            if av_q is not None and av_q <= issued_at:
                selected_quote_evidence.append(
                    {
                        "symbol": sym_k,
                        "ingest_seq": safe_epoch(qv.get("ingest_seq"), 0),
                        "status": str(qv.get("status") or ""),
                        "bid": qv.get("bid"),
                        "ask": qv.get("ask"),
                        "quote_mode": qv.get("quote_mode"),
                        "outer_mode": qv.get("outer_mode"),
                        "inner_mode": qv.get("inner_mode"),
                        "confirmed": bool(qv.get("confirmed")),
                        "connection_epoch": safe_epoch(qv.get("connection_epoch"), -1),
                        "event_at_utc": qv.get("event_at_utc"),
                        "available_at_utc": qv.get("available_at_utc"),
                    }
                )

    stage_b = evaluate_stage_b_checkpoint(
        session_date_et=session_date_et,
        checkpoint_id=checkpoint_id,
        issued_at=issued_at,
        scheduled_dt=sched_dt,
        minutes=minutes,
        extra_obs=extra_obs,
        ref_spot=ref_spot,
        ref_spot_dt=ref_spot_dt,
        effective_missed=effective_missed,
        prior_checkpoints=prior_checkpoints,
    )
    stage_c_cutoff = sched_dt if is_cp50 else issued_at
    stage_c, gex_health = evaluate_stage_c_votes(
        stage_b=stage_b,
        flow_health=flow_health,
        gex_snapshot=gex_snapshot,
        session_date_et=session_date_et,
        issued_at=stage_c_cutoff,
        ref_spot=ref_spot,
        strict_lt=is_cp50,
    )

    visible_gap_ids = sorted(str(g.get("gap_id") or f"{g.get('domain')}:{g.get('gap_kind')}:{g.get('window_start_utc')}") for g in visible_gaps)
    wm = dict(domain_watermarks or {})
    gex_canon = (
        {
            "source": gex_snapshot.get("source"),
            "session_date_et": gex_snapshot.get("session_date_et"),
            "generated_at_utc": gex_snapshot.get("generated_at_utc"),
            "available_at_utc": gex_snapshot.get("available_at_utc"),
            "is_304_unmodified": bool(gex_snapshot.get("is_304_unmodified")),
            "call_wall": gex_snapshot.get("call_wall"),
            "put_wall": gex_snapshot.get("put_wall"),
            "zero_gamma": gex_snapshot.get("zero_gamma"),
            "near_spot_net_gex": gex_snapshot.get("near_spot_net_gex"),
        }
        if isinstance(gex_snapshot, dict)
        else None
    )

    canonical_inputs = {
        "session_date_et": session_date_et,
        "version": VERSION,
        "checkpoint_id": checkpoint_id,
        "scheduled_utc": cp_meta["scheduled_utc"],
        "data_cutoff_utc": data_cutoff_dt.isoformat(),
        "frozen_at_utc": issued_at.isoformat(),
        "missed": effective_missed,
        "status": status,
        "active_market_epoch": active_epoch,
        "active_flow_epoch": active_flow_epoch,
        "confirmed_contracts": sorted(confirmed_contracts) if confirmed_contracts is not None else None,
        "persisted_watermarks": wm,
        "selected_ticks": selected_tick_evidence,
        "selected_quotes": selected_quote_evidence,
        "visible_gap_ids": visible_gap_ids,
        "minutes": minutes,
        "extra_obs": extra_obs,
        "straddle_space": straddle_space,
        "flow_health": flow_health,
        "gex_input": gex_canon,
        "stage_b": stage_b,
        "stage_c": stage_c,
    }
    digest = compute_input_digest(canonical_inputs)

    return {
        "version": VERSION,
        "session_date_et": session_date_et,
        "mode": mode,
        "event_type": "checkpoint_preview",
        "checkpoint_id": checkpoint_id,
        "label_et": cp_meta["label_et"],
        "scheduled_at_utc": cp_meta["scheduled_utc"],
        "data_cutoff_utc": data_cutoff_dt.isoformat(),
        "frozen_at_utc": issued_at.isoformat(),
        "issued_at_utc": issued_at.isoformat(),
        "persisted_at_utc": persisted_at_utc,
        "input_cutoff_utc": issued_at.isoformat(),
        "scheduled_to_issued_ms": round((issued_at - sched_dt).total_seconds() * 1000.0, 2),
        "status": status,
        "verdict": verdict,
        "unavailable_reasons": list(dict.fromkeys(reasons)),
        "minutes": minutes,
        "extra_obs": extra_obs,
        "straddle_space": straddle_space,
        "flow_health": flow_health,
        "gex_health": gex_health,
        "stage_b": stage_b,
        "stage_c": stage_c,
        "domain_watermarks": wm,
        "persisted_watermarks": wm,
        "consumed_audit": dict(consumed_audit or {}),
        "input_digest_sha256": digest,
        "disclaimer": STAGE_A_DISCLAIMER,
    }
