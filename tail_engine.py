"""Pure deterministic Stage-A computation engine for SPX tail observation.

Zero I/O, zero network, zero wall-clock calls. All time comparisons operate on
explicit UTC timestamps and caller-provided `issued_at_utc` cutoffs.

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

from flow_revisions import aggregate_key, revision_rank
from flow_strategy import parse_occ_symbol
import market_calendar as mcal


def flow_revision_rank(row: dict[str, Any]) -> tuple[int, int, int]:
    """Normalize Flow WS/REST revision & withdrawal fields before calling `revision_rank`."""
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

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

VERSION = "spx_tail_observer_a1"
ISSUE_GRACE_SEC = 3.0
MAX_DELAY_SEC = 2.0
MAX_QUOTE_AGE_SEC = 2.0
MAX_LEG_SYNC_SEC = 2.0
MAX_ATM_DISTANCE_PTS = 5.0

PREVIEW_CHECKPOINTS = ("CP_51", "CP_55", "CP_61")
ALL_CHECKPOINTS = ("CP_50", "CP_51", "CP_52", "CP_55", "CP_56", "CP_57", "CP_59", "CP_61")

STAGE_A_DISCLAIMER = "Stage A 仅作研究采样与质量观测，不生成方向预测、期权收益或交易信号。"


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
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val):
        return None
    if positive and val <= 0.0:
        return None
    if nonneg and val < 0.0:
        return None
    return val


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
) -> dict[str, Any]:
    """Evaluate one half-open `[start_utc, end_utc)` native SPX tick window strictly at `issued_at`.

    Maintains strict 3-layer separation:
    - `observed`: sample OHLC, distinct source seconds, max gap, max delay, flips
    - `verified_minute`: True only with 60 distinct source seconds, max_delay <= 2000ms,
      single contiguous epoch, and zero overlapping index/control gaps
    - `quality_class`: `VERIFIED_MINUTE` | `OBSERVED_ONLY` | `UNAVAILABLE` (never `NEUTRAL`)
    """
    eligible: list[tuple[datetime, int, float, int, datetime]] = []
    for row in ticks:
        ev_dt = parse_ts_utc(row.get("event_at_utc"))
        rx_dt = parse_ts_utc(row.get("received_at_utc"))
        av_dt = parse_ts_utc(row.get("available_at_utc"))
        px = finite_float(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            continue
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                continue
        if start_utc <= ev_dt < end_utc:
            ep = int(row.get("connection_epoch") or 0)
            seq = int(row.get("ingest_seq") or 0)
            eligible.append((ev_dt, seq, px, ep, rx_dt))

    eligible.sort(key=lambda item: (item[0], item[1]))

    overlapping_gaps: list[str] = []
    for g in (gaps or []):
        dom = str(g.get("domain") or "").lower()
        if dom not in ("index", "control", "all"):
            continue
        g_av = parse_ts_utc(g.get("available_at_utc") or g.get("window_end_utc") or g.get("window_start_utc"))
        if g_av is not None and g_av > issued_at:
            continue
        ws = parse_ts_utc(g.get("window_start_utc"))
        we = parse_ts_utc(g.get("window_end_utc"))
        if ws is None or we is None:
            overlapping_gaps.append(str(g.get("gap_kind") or "UNKNOWN_GAP"))
            continue
        if ws < end_utc and we > start_utc:
            overlapping_gaps.append(str(g.get("gap_kind") or "INDEX_GAP"))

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
        }

    prices = [x[2] for x in eligible]
    source_dts = [x[0] for x in eligible]
    rx_dts = [x[4] for x in eligible]
    epochs = sorted({x[3] for x in eligible})
    distinct_secs = len({int(dt.timestamp()) for dt in source_dts})

    gap_edges = [(source_dts[0] - start_utc).total_seconds()]
    for idx in range(1, len(source_dts)):
        gap_edges.append((source_dts[idx] - source_dts[idx - 1]).total_seconds())
    gap_edges.append((end_utc - source_dts[-1]).total_seconds())
    max_gap_sec = round(max(0.0, max(gap_edges)), 3)
    max_delay_ms = round(max((r - s).total_seconds() * 1000.0 for s, r in zip(source_dts, rx_dts)), 2)

    s_open = prices[0]
    s_high = max(prices)
    s_low = min(prices)
    s_close = prices[-1]
    delta_pts = round(s_close - s_open, 4)
    range_pts = round(s_high - s_low, 4)
    body_ratio = (abs(delta_pts) / range_pts) if range_pts > 0.0 else 0.0
    body_pct = round(body_ratio * 100.0, 2)
    body_pct_int = int(round(body_ratio * 100.0))
    flips = _count_sign_flips(prices, s_open)

    reasons = list(dict.fromkeys(overlapping_gaps))
    if distinct_secs < 60:
        reasons.append(f"SECONDS_{distinct_secs}_OF_60")
    if max_delay_ms > MAX_DELAY_SEC * 1000.0:
        reasons.append(f"DELAY_{int(round(max_delay_ms))}MS_GT_2000MS")
    if len(epochs) > 1:
        reasons.append("MULTI_CONNECTION_EPOCH")

    verified = (
        distinct_secs == 60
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
    }


def evaluate_straddle_space(
    quote_states: dict[str, dict[str, Any]],
    *,
    session_date_et: str,
    issued_at: datetime,
    spot: float | None,
    spot_ts: datetime | None,
    active_epoch: int | None,
    quote_domain_degraded: bool = False,
    quote_gap_reasons: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Evaluate near-ATM SPXW reference contracts and synchronized straddle width W = C_mid + P_mid.

    Fails closed when:
    - quote domain is degraded (queue drop / lag / write error)
    - reference SPX spot is missing or outside [0, 2s] age at `issued_at`
    - any leg's LATEST state is invalid (never falls back to older valid quote!)
    - mode != 'live', unconfirmed, cross-epoch, spread > max(0.30, 0.20*bid),
      age > 2s, leg desync > 2s, or |K - spot| > 5.0 pts
    """
    base_out = {
        "status": "UNAVAILABLE",
        "reason": None,
        "spot_usd": round(spot, 4) if spot is not None else None,
        "spot_ts_utc": spot_ts.isoformat() if spot_ts is not None else None,
        "near_call": None,
        "near_put": None,
        "otm_calls": [],
        "otm_puts": [],
        "space": None,
        "valid_contracts_count": 0,
    }

    if quote_domain_degraded:
        base_out["reason"] = ";".join(dict.fromkeys(str(r) for r in quote_gap_reasons)) or "QUOTE_DOMAIN_DEGRADED"
        return base_out

    if spot is None or spot_ts is None or not math.isfinite(spot) or spot <= 0.0:
        base_out["reason"] = "MISSING_REF_SPX_SPOT"
        return base_out
    spot_age = (issued_at - spot_ts).total_seconds()
    if not (0.0 <= spot_age <= MAX_QUOTE_AGE_SEC):
        base_out["reason"] = f"REF_SPX_SPOT_AGE_{round(spot_age, 3)}S_OUT_OF_RANGE"
        return base_out

    valid_by_key: dict[tuple[float, str], dict[str, Any]] = {}
    rejected_latest_reasons: list[str] = []

    # Step 1: Resolve latest event strictly <= issued_at per symbol so a newer invalid state masks any stale quote!
    latest_by_sym: dict[str, dict[str, Any]] = {}
    for sym, row in quote_states.items():
        if isinstance(row, list):
            cands = [r for r in row if (parse_ts_utc(r.get("available_at_utc")) or issued_at + timedelta(seconds=1)) <= issued_at]
            if not cands:
                continue
            cands.sort(key=lambda r: (parse_ts_utc(r.get("available_at_utc")).isoformat(), int(r.get("ingest_seq") or 0)))
            latest = cands[-1]
        elif isinstance(row, dict):
            av_dt = parse_ts_utc(row.get("available_at_utc"))
            if av_dt is None or av_dt > issued_at:
                continue
            latest = row
        else:
            continue
        latest_by_sym[str(sym).strip().upper()] = latest

    for sym, q in latest_by_sym.items():
        if str(q.get("status") or "").upper() != "VALID":
            rejected_latest_reasons.append(f"{sym}:{q.get('reject_reason') or q.get('status') or 'INVALID'}")
            continue
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(sym)
        except ValueError:
            rejected_latest_reasons.append(f"{sym}:BAD_OCC")
            continue
        if occ_tk != "SPXW" or exp != session_date_et:
            rejected_latest_reasons.append(f"{sym}:WRONG_UNDERLYING_OR_EXPIRY")
            continue
        if str(q.get("quote_mode") or "").lower() != "live":
            rejected_latest_reasons.append(f"{sym}:NON_LIVE_MODE")
            continue
        if not bool(q.get("confirmed")):
            rejected_latest_reasons.append(f"{sym}:UNCONFIRMED")
            continue
        ep_raw = q.get("connection_epoch")
        q_ep = -1 if ep_raw is None else int(ep_raw)
        if active_epoch is not None and q_ep != int(active_epoch):
            rejected_latest_reasons.append(f"{sym}:STALE_EPOCH")
            continue
        sv_raw = q.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                rejected_latest_reasons.append(f"{sym}:FUTURE_SUPPLIER_VISIBLE")
                continue

        ev_dt = parse_ts_utc(q.get("event_at_utc"))
        rx_dt = parse_ts_utc(q.get("received_at_utc"))
        av_dt = parse_ts_utc(q.get("available_at_utc"))
        bid = finite_float(q.get("bid"), positive=True)
        ask = finite_float(q.get("ask"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or bid is None or ask is None:
            rejected_latest_reasons.append(f"{sym}:INCOMPLETE_FIELDS")
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            rejected_latest_reasons.append(f"{sym}:BAD_CLOCK_ORDER")
            continue
        if ask < bid:
            rejected_latest_reasons.append(f"{sym}:CROSSED_BOOK")
            continue
        spread = ask - bid
        if spread > max(0.30, 0.20 * bid):
            rejected_latest_reasons.append(f"{sym}:WIDE_SPREAD")
            continue
        age_sec = (issued_at - ev_dt).total_seconds()
        if not (0.0 <= age_sec <= MAX_QUOTE_AGE_SEC):
            rejected_latest_reasons.append(f"{sym}:STALE_AGE_{round(age_sec, 2)}S")
            continue

        valid_by_key[(strike, right)] = {
            "symbol": sym,
            "strike": strike,
            "right": right,
            "bid": round(bid, 4),
            "ask": round(ask, 4),
            "mid": round(0.5 * (bid + ask), 4),
            "spread": round(spread, 4),
            "quoted_at_utc": ev_dt.isoformat(),
            "received_at_utc": rx_dt.isoformat(),
            "age_ms": round(age_sec * 1000.0, 2),
            "ev_dt": ev_dt,
        }

    base_out["valid_contracts_count"] = len(valid_by_key)

    def _strip_dt(item: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in item.items() if k != "ev_dt"}

    calls = sorted([v for (_, r), v in valid_by_key.items() if r == "C"], key=lambda x: (abs(x["strike"] - spot), x["strike"]))
    puts = sorted([v for (_, r), v in valid_by_key.items() if r == "P"], key=lambda x: (abs(x["strike"] - spot), x["strike"]))
    if calls:
        base_out["near_call"] = _strip_dt(calls[0])
    if puts:
        base_out["near_put"] = _strip_dt(puts[0])

    # Strictly observable real OTM 1st / 2nd strikes (no inferred spacing)
    otm_c = sorted([v for (_, r), v in valid_by_key.items() if r == "C" and v["strike"] > spot], key=lambda x: x["strike"])
    otm_p = sorted([v for (_, r), v in valid_by_key.items() if r == "P" and v["strike"] < spot], key=lambda x: -x["strike"])
    base_out["otm_calls"] = [_strip_dt(x) for x in otm_c[:2]]
    base_out["otm_puts"] = [_strip_dt(x) for x in otm_p[:2]]

    # Find synchronized ATM pair K with tie favoring lower strike and |K - spot| <= 5.0
    all_strikes = sorted({k for k, _ in valid_by_key}, key=lambda k: (abs(k - spot), k))
    saw_pair = False
    desync_reason = None
    far_reason = None
    chosen_space = None

    for k in all_strikes:
        c_leg = valid_by_key.get((k, "C"))
        p_leg = valid_by_key.get((k, "P"))
        if c_leg is None or p_leg is None:
            continue
        saw_pair = True
        dist = abs(k - spot)
        if dist > MAX_ATM_DISTANCE_PTS:
            far_reason = far_reason or f"NEAREST_PAIR_{k:g}_DISTANCE_{round(dist, 2)}_GT_{MAX_ATM_DISTANCE_PTS:g}"
            continue
        leg_diff = abs((c_leg["ev_dt"] - p_leg["ev_dt"]).total_seconds())
        if leg_diff > MAX_LEG_SYNC_SEC:
            desync_reason = desync_reason or f"PAIR_{k:g}_DESYNC_{round(leg_diff, 3)}S_GT_2S"
            continue
        w = round(c_leg["mid"] + p_leg["mid"], 4)
        chosen_space = {
            "strike": k,
            "distance_pts": round(dist, 4),
            "call_symbol": c_leg["symbol"],
            "put_symbol": p_leg["symbol"],
            "call_mid": c_leg["mid"],
            "put_mid": p_leg["mid"],
            "call_quoted_at_utc": c_leg["quoted_at_utc"],
            "put_quoted_at_utc": p_leg["quoted_at_utc"],
            "leg_diff_ms": round(leg_diff * 1000.0, 2),
            "straddle_width_w": w,
            "upper_bound": round(k + w, 2),
            "lower_bound": round(k - w, 2),
            "scale_note": "同步 ATM 跨式权利金尺度（非方向概率）",
        }
        break

    if chosen_space is not None:
        base_out["status"] = "OK"
        base_out["space"] = chosen_space
    else:
        if far_reason:
            base_out["reason"] = far_reason
        elif desync_reason:
            base_out["reason"] = desync_reason
        elif not saw_pair and valid_by_key:
            base_out["reason"] = "MISSING_PAIR_LEG"
        elif rejected_latest_reasons:
            base_out["reason"] = f"NO_VALID_ATM_PAIR ({rejected_latest_reasons[0]})"
        else:
            base_out["reason"] = "NO_LIVE_SPXW_QUOTES"
    return base_out


def reconstruct_flow_as_of(
    flow_events: list[dict[str, Any]],
    *,
    session_date_et: str,
    cutoff_utc: datetime,
    flow_domain_degraded: bool = False,
    flow_gap_reasons: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Causally reconstruct SPXW same-day PM-expiring Flow health strictly as of `cutoff_utc`.

    Fixes T0-04: ignores outer index ticker `'SPX'`, inspects OCC contract ticker + expiration +
    explicit `occurred_at` + `available_at <= cutoff_utc`, rebuilds by `(aggregate_key, revision_rank)`,
    and degrades if any cancellation lacks an attributable contract.
    """
    reasons = list(dict.fromkeys(str(r) for r in flow_gap_reasons))
    degraded = bool(flow_domain_degraded)

    # Sort deterministically by (available_at_utc, ingest_seq)
    visible: list[dict[str, Any]] = []
    for ev in flow_events:
        av_dt = parse_ts_utc(ev.get("available_at_utc"))
        if av_dt is None or av_dt > cutoff_utc:
            continue
        sv_raw = ev.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > cutoff_utc:
                continue
        visible.append(ev)

    visible.sort(key=lambda e: (str(e.get("available_at_utc") or ""), int(e.get("ingest_seq") or 0)))

    heads: dict[str, tuple[tuple[int, int, int], dict[str, Any] | None]] = {}
    known_contracts_by_key: dict[str, str] = {}
    rejected_count = 0
    unattributable_cancels = 0

    for ev in visible:
        payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else ev
        key = str(ev.get("aggregate_key") or "").strip() or aggregate_key(payload)
        if not key:
            rejected_count += 1
            continue
        rank = flow_revision_rank(payload)

        raw_sym = str(payload.get("contract_symbol") or payload.get("option_symbol") or ev.get("contract_symbol") or "").strip().upper().split(":")[-1]
        if not raw_sym and key in known_contracts_by_key:
            raw_sym = known_contracts_by_key[key]

        if rank[2]:  # bust / cancel event
            if not raw_sym:
                # Could be an SPXW order whose contract is missing on cancel message!
                if key in heads:
                    heads[key] = (rank, None)
                else:
                    unattributable_cancels += 1
                    degraded = True
                    if "UNATTRIBUTABLE_CANCEL" not in reasons:
                        reasons.append("UNATTRIBUTABLE_CANCEL")
                continue
            try:
                occ_tk, exp, _, _ = parse_occ_symbol(raw_sym)
            except ValueError:
                unattributable_cancels += 1
                degraded = True
                if "UNATTRIBUTABLE_CANCEL" not in reasons:
                    reasons.append("UNATTRIBUTABLE_CANCEL")
                continue
            if occ_tk != "SPXW" or exp != session_date_et:
                rejected_count += 1
                continue
            known_contracts_by_key[key] = raw_sym
            prior = heads.get(key)
            if prior is None or rank >= prior[0]:
                heads[key] = (rank, None)
            continue

        # Non-cancel Flow order: MUST carry valid SPXW same-day OCC, explicit occurred_at, and kind in (None, 'order')
        if payload.get("kind") not in (None, "order"):
            rejected_count += 1
            continue
        if not raw_sym:
            rejected_count += 1
            continue
        try:
            occ_tk, exp, right, strike = parse_occ_symbol(raw_sym)
        except ValueError:
            rejected_count += 1
            continue
        if occ_tk != "SPXW" or exp != session_date_et:
            rejected_count += 1
            continue
        occ_dt = parse_ts_utc(payload.get("occurred_at") or payload.get("occurredAt") or payload.get("timestamp"))
        if occ_dt is None or occ_dt > cutoff_utc:
            rejected_count += 1
            continue
        prem = finite_float(payload.get("premium_usd"), positive=True)
        cts = finite_float(payload.get("contracts") if payload.get("contracts") is not None else payload.get("size"), positive=True)
        if prem is None or cts is None:
            rejected_count += 1
            continue

        known_contracts_by_key[key] = raw_sym
        prior = heads.get(key)
        if prior is not None and (rank < prior[0] or (rank == prior[0] and prior[0][2])):
            continue
        heads[key] = (
            rank,
            {
                "aggregate_key": key,
                "contract_symbol": raw_sym,
                "right": right,
                "strike": strike,
                "occurred_at_utc": occ_dt.isoformat(),
                "premium_usd": prem,
                "contracts": cts,
                "side": str(payload.get("side") or "").strip().upper(),
                "has_sweep": bool(payload.get("has_sweep")),
            },
        )

    active_orders = [v[1] for v in heads.values() if v[1] is not None]
    call_prem = round(sum(o["premium_usd"] for o in active_orders if o["right"] == "C"), 2)
    put_prem = round(sum(o["premium_usd"] for o in active_orders if o["right"] == "P"), 2)
    return {
        "status": "DEGRADED" if degraded else "OK",
        "degraded": degraded,
        "degraded_reasons": reasons,
        "visible_events_count": len(visible),
        "active_orders_count": len(active_orders),
        "call_premium_usd": call_prem,
        "put_premium_usd": put_prem,
        "rejected_count": rejected_count,
        "unattributable_cancels": unattributable_cancels,
    }


def _find_first_tick_in_window(
    ticks: list[dict[str, Any]],
    *,
    win_start_utc: datetime,
    win_end_utc: datetime,
    issued_at: datetime,
    max_delay_sec: float = MAX_DELAY_SEC,
) -> tuple[dict[str, Any] | None, str | None]:
    """Return the first qualified native SPX tick with event_at and available_at in [win_start, win_end)."""
    cands: list[tuple[datetime, datetime, int, float, int]] = []
    for row in ticks:
        ev_dt = parse_ts_utc(row.get("event_at_utc"))
        rx_dt = parse_ts_utc(row.get("received_at_utc"))
        av_dt = parse_ts_utc(row.get("available_at_utc"))
        px = finite_float(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            continue
        if not (ev_dt <= rx_dt <= av_dt <= issued_at):
            continue
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                continue
        if win_start_utc <= ev_dt < win_end_utc and win_start_utc <= rx_dt < win_end_utc and av_dt < win_end_utc:
            delay = (rx_dt - ev_dt).total_seconds()
            if 0.0 <= delay <= max_delay_sec:
                cands.append((av_dt, ev_dt, int(row.get("ingest_seq") or 0), px, int(row.get("connection_epoch") or 0)))
    if not cands:
        return None, "NO_QUALIFIED_FIRST_TICK_IN_3S_WINDOW"
    cands.sort(key=lambda x: (x[0], x[2]))
    av_dt, ev_dt, seq, px, ep = cands[0]
    return {
        "price": round(px, 4),
        "event_at_utc": ev_dt.isoformat(),
        "available_at_utc": av_dt.isoformat(),
        "ingest_seq": seq,
        "connection_epoch": ep,
        "delay_ms": round((av_dt - ev_dt).total_seconds() * 1000.0, 2),
    }, None


def _find_last_spot_before(
    ticks: list[dict[str, Any]],
    *,
    cutoff_utc: datetime,
    issued_at: datetime,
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
        sv_raw = row.get("supplier_visible_at_utc")
        if sv_raw is not None:
            sv_dt = parse_ts_utc(sv_raw)
            if sv_dt is None or sv_dt > issued_at:
                continue
        if ev_dt < cutoff_utc and (cutoff_utc - ev_dt).total_seconds() <= max_age_sec:
            cands.append((ev_dt, int(row.get("ingest_seq") or 0), px))
    if not cands:
        return None, None, "NO_QUALIFIED_SPX_WITHIN_2S"
    cands.sort(key=lambda x: (x[0], x[1]))
    ev_dt, _seq, px = cands[-1]
    return round(px, 4), ev_dt, None


def compute_input_digest(canonical_obj: dict[str, Any]) -> str:
    encoded = json.dumps(canonical_obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def evaluate_checkpoint(
    *,
    session_date_et: str,
    checkpoint_id: str,
    mode: str,  # "live" | "replay"
    issued_at: datetime,
    index_ticks: list[dict[str, Any]],
    quote_states: dict[str, Any],
    flow_events: list[dict[str, Any]],
    gaps: list[dict[str, Any]] | None = None,
    domain_watermarks: dict[str, int] | None = None,
    active_epoch: int | None = None,
    missed: bool = False,
) -> dict[str, Any]:
    """Evaluate one Stage-A checkpoint snapshot strictly at `issued_at`.

    Produces deterministic canonical inputs, separated minute tiers, synchronized
    SPXW straddle space, Flow health diagnostics, and `input_digest_sha256`.
    """
    sched = session_checkpoints(session_date_et)
    if not sched["is_trading_day"]:
        raise ValueError(f"{session_date_et} is not a NYSE trading day")
    cp_meta = sched["checkpoints"][checkpoint_id]
    sched_dt = cp_meta["scheduled_dt"]
    win_end_dt = cp_meta["window_end_dt"]
    close_dt = sched["close_dt"]
    warmup_dt = sched["warmup_dt"]

    all_gaps = list(gaps or [])
    visible_gaps = []
    index_degraded_reasons: list[str] = []
    quote_gap_reasons: list[str] = []
    flow_gap_reasons: list[str] = []
    for g in all_gaps:
        g_av = parse_ts_utc(g.get("available_at_utc") or g.get("window_end_utc") or g.get("window_start_utc"))
        if g_av is not None and g_av > issued_at:
            continue
        visible_gaps.append(g)
        dom = str(g.get("domain") or "").lower()
        gk = str(g.get("gap_kind") or "GAP")
        if dom in ("index", "control", "all"):
            index_degraded_reasons.append(gk)
        if dom in ("option_quote", "quote", "control", "all"):
            quote_gap_reasons.append(gk)
        if dom in ("flow", "control", "all"):
            flow_gap_reasons.append(gk)

    # Separate minute windows cleanly (T-60s, T) strictly before T
    minutes: dict[str, dict[str, Any]] = {}
    if checkpoint_id == "CP_50":
        minutes["m49"] = evaluate_minute_window(index_ticks, start_utc=sched_dt - timedelta(minutes=1), end_utc=sched_dt, issued_at=issued_at, gaps=visible_gaps)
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

    # Warmup sufficiency check: prior minutes in [C-30m, T)
    has_warmup = any(
        (parse_ts_utc(r.get("event_at_utc")) or issued_at) <= warmup_dt + timedelta(minutes=5)
        and (parse_ts_utc(r.get("available_at_utc")) or issued_at + timedelta(seconds=1)) <= issued_at
        for r in index_ticks
    )

    extra_obs: dict[str, Any] = {}
    ref_spot: float | None = None
    ref_spot_dt: datetime | None = None
    spot_err: str | None = None

    if missed:
        status = "MISSED"
        verdict = "MISSED"
        reasons = ["PROCESS_MISSED_ISSUE_WINDOW"]
    elif checkpoint_id == "CP_55":
        ft, ft_err = _find_first_tick_in_window(index_ticks, win_start_utc=sched_dt, win_end_utc=win_end_dt, issued_at=issued_at)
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
        # Close reconciliation: require last valid SPX within 2s before C, labeled "最后可见 SPX" (never official settle)
        last_px, last_dt, last_err = _find_last_spot_before(index_ticks, cutoff_utc=close_dt, issued_at=issued_at)
        extra_obs["last_visible_spx"] = {
            "price": last_px,
            "event_at_utc": last_dt.isoformat() if last_dt is not None else None,
            "label": "最后可见 SPX" if last_px is not None else "PENDING",
            "reason": last_err,
        }
        ref_spot, ref_spot_dt, spot_err = last_px, last_dt, last_err
        if last_px is None:
            status = "PENDING"
            verdict = "UNAVAILABLE"
            reasons = [last_err or "NO_CLOSE_SPX"]
        else:
            status = "STAGE_A_OBSERVED"
            verdict = "STAGE_A_OBSERVE_ONLY"
            reasons = list(minutes["m59"]["unavailable_reasons"])
    else:
        if checkpoint_id == "CP_50":
            # Observe first tick after 15:50 separately without writing it back into pre-15:50 judgment!
            ft50, _ = _find_first_tick_in_window(index_ticks, win_start_utc=sched_dt, win_end_utc=win_end_dt, issued_at=issued_at)
            extra_obs["first_tick_50_separate"] = ft50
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

    if not missed and checkpoint_id != "CP_61" and spot_err and spot_err not in reasons:
        # Missing ref spot only blocks options/spot reference, report explicitly
        reasons.append(spot_err)

    straddle_space = evaluate_straddle_space(
        quote_states,
        session_date_et=session_date_et,
        issued_at=issued_at,
        spot=ref_spot,
        spot_ts=ref_spot_dt,
        active_epoch=active_epoch,
        quote_domain_degraded=bool(quote_gap_reasons),
        quote_gap_reasons=quote_gap_reasons,
    )
    flow_health = reconstruct_flow_as_of(
        flow_events,
        session_date_et=session_date_et,
        cutoff_utc=issued_at,
        flow_domain_degraded=bool(flow_gap_reasons),
        flow_gap_reasons=flow_gap_reasons,
    )

    canonical_inputs = {
        "session_date_et": session_date_et,
        "version": VERSION,
        "checkpoint_id": checkpoint_id,
        "scheduled_utc": cp_meta["scheduled_utc"],
        "input_cutoff_utc": issued_at.isoformat(),
        "missed": bool(missed),
        "minutes": minutes,
        "extra_obs": extra_obs,
        "straddle_space": straddle_space,
        "flow_health": flow_health,
        "domain_watermarks": dict(domain_watermarks or {}),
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
        "issued_at_utc": issued_at.isoformat(),
        "input_cutoff_utc": issued_at.isoformat(),
        "scheduled_to_issued_ms": round((issued_at - sched_dt).total_seconds() * 1000.0, 2),
        "status": status,
        "verdict": verdict,
        "unavailable_reasons": list(dict.fromkeys(reasons)),
        "minutes": minutes,
        "extra_obs": extra_obs,
        "straddle_space": straddle_space,
        "flow_health": flow_health,
        "gex_health": {"status": "UNVERIFIED_NOT_IN_STAGE_A", "note": "5m Heatmap/GEX 于 B/C 阶段按完成桶独立接入"},
        "domain_watermarks": dict(domain_watermarks or {}),
        "input_digest_sha256": digest,
        "disclaimer": STAGE_A_DISCLAIMER,
    }
