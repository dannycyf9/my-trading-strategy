"""Pure deterministic Stage-B (baselines & A/V reversals) and Stage-C (frozen independent votes) engine.

Zero I/O, zero network, zero wall-clock calls. Research & observability only:
- Stage B direction baselines assign direction ONLY on verified_minute=True;
  missing/unverified minutes remain UNAVAILABLE (never coerced to NEUTRAL).
- Stage B A/V reversal tracker freezes candidates on FIRST satisfaction inside
  [C-30m, C-10m) and appends immutable invalidation records without mutating
  or overwriting timed checkpoints.
- Stage C frozen independent vote engine (spec `tail_votes_c1`) leaves scores as
  None when required inputs are missing or stale; negative gamma may only amplify
  an already established direction, never originate direction alone.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta, timezone
import hashlib
import math
from typing import Any
from zoneinfo import ZoneInfo

import market_calendar as mcal

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

STAGE_B_VERSION = "tail_b1"
STAGE_C_VOTE_SPEC_VERSION = "tail_votes_c1"

VOTE_STRUCTURE_PTS = 30
VOTE_FLOW_PTS = 25
VOTE_GEX_PTS = 20
VOTE_NEG_GAMMA_AMP_PTS = 10
VOTE_SPREAD_THRESHOLD = 21

FLOW_MIN_PREMIUM_USD = 50_000.0
FLOW_DIRECTIONAL_SHARE = 0.60

GEX_HEATMAP_5M_TTL_SEC = 300.0
GEX_DEALER_LIVE_TTL_SEC = 120.0
MAX_SPOT_AGE_SEC = 2.0


def _parse_ts(raw: Any) -> datetime | None:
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


def _finite(raw: Any, *, positive: bool = False) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v):
        return None
    if positive and v <= 0.0:
        return None
    return v


def _safe_int(raw: Any, default: int = 0) -> int:
    if raw is None or isinstance(raw, bool):
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _sign_label(delta_pts: float) -> str:
    if delta_pts > 0.0:
        return "BULL"
    if delta_pts < 0.0:
        return "BEAR"
    return "FLAT"


def minute_direction_baseline(minute_block: dict[str, Any] | None) -> dict[str, Any]:
    """Compute Stage-B preset baseline for one minute window without masquerading unverified minutes as NEUTRAL."""
    if not isinstance(minute_block, dict):
        return {
            "status": "UNAVAILABLE",
            "direction": None,
            "observed_hint": None,
            "verified_minute": False,
            "delta_pts": None,
            "range_pts": None,
            "body_ratio": None,
            "reason": "MISSING_MINUTE_BLOCK",
        }
    obs = minute_block.get("observed") or {}
    if int(obs.get("tick_count") or 0) <= 0:
        return {
            "status": "UNAVAILABLE",
            "direction": None,
            "observed_hint": None,
            "verified_minute": False,
            "delta_pts": None,
            "range_pts": None,
            "body_ratio": None,
            "reason": ",".join(minute_block.get("unavailable_reasons") or ["NO_TICKS"]),
        }
    s_open = float(obs["sample_open"])
    s_high = float(obs["sample_high"])
    s_low = float(obs["sample_low"])
    s_close = float(obs["sample_close"])
    delta = round(s_close - s_open, 4)
    rng = round(s_high - s_low, 4)
    body_ratio = (abs(s_close - s_open) / rng) if rng > 0.0 else 0.0
    if rng > 0.0 and body_ratio >= 0.5:
        hint = "BULL" if delta > 0.0 else "BEAR"
    else:
        hint = "NEUTRAL"

    verified = bool(minute_block.get("verified_minute"))
    if verified:
        return {
            "status": "OK",
            "direction": hint,
            "observed_hint": hint,
            "verified_minute": True,
            "delta_pts": delta,
            "range_pts": rng,
            "body_ratio": round(body_ratio, 6),
            "reason": None,
        }
    reasons = minute_block.get("unavailable_reasons") or [str(minute_block.get("quality_class") or "UNVERIFIED_MINUTE")]
    return {
        "status": "UNAVAILABLE",
        "direction": None,
        "observed_hint": hint,
        "verified_minute": False,
        "delta_pts": delta,
        "range_pts": rng,
        "body_ratio": round(body_ratio, 6),
        "reason": ",".join(str(r) for r in reasons),
    }


def _extract_verified_obs(cp_snap: dict[str, Any] | None, minute_key: str) -> dict[str, Any] | None:
    if not isinstance(cp_snap, dict) or cp_snap.get("status") == "MISSED":
        return None
    m = (cp_snap.get("minutes") or {}).get(minute_key)
    if not isinstance(m, dict) or not m.get("verified_minute"):
        return None
    obs = m.get("observed") or {}
    return obs if int(obs.get("tick_count") or 0) > 0 else None


def evaluate_stage_b_checkpoint(
    *,
    session_date_et: str,
    checkpoint_id: str,
    issued_at: datetime,
    scheduled_dt: datetime,
    minutes: dict[str, dict[str, Any]],
    extra_obs: dict[str, Any],
    ref_spot: float | None,
    ref_spot_dt: datetime | None,
    effective_missed: bool,
    prior_checkpoints: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Compute Stage-B baseline direction, comparisons, 55-continuation, 56-verification & 61-reconciliation."""
    prior = dict(prior_checkpoints or {})
    spot_cutoff = scheduled_dt if checkpoint_id == "CP_50" else issued_at
    spot_valid_2s = (
        ref_spot is not None
        and ref_spot_dt is not None
        and 0.0 <= (spot_cutoff - ref_spot_dt).total_seconds() <= MAX_SPOT_AGE_SEC
    )
    out: dict[str, Any] = {
        "version": STAGE_B_VERSION,
        "checkpoint_id": checkpoint_id,
        "status": "MISSED" if effective_missed else "OBSERVED",
        "ref_spot_usd": round(float(ref_spot), 4) if spot_valid_2s else None,
        "ref_spot_ts_utc": ref_spot_dt.isoformat() if spot_valid_2s else None,
        "baseline": {
            "status": "UNAVAILABLE",
            "direction": None,
            "observed_hint": None,
            "verified_minute": False,
            "reason": "MISSED" if effective_missed else None,
        },
        "comparison": None,
        "period_55_hypothesis": None,
        "minute_55_local_check": None,
        "risk_notice": None,
        "segments": {},
        "close_reconciliation": None,
    }
    if effective_missed:
        return out

    primary_mk = next(iter(minutes.keys()), None)
    if primary_mk and checkpoint_id != "CP_61":
        out["baseline"] = minute_direction_baseline(minutes.get(primary_mk))

    def _prior_dir(cid: str) -> str | None:
        ps = prior.get(cid)
        if not isinstance(ps, dict) or ps.get("status") == "MISSED":
            return None
        sb = ps.get("stage_b") or {}
        bl = sb.get("baseline") or {}
        return bl.get("direction") if bl.get("status") == "OK" else None

    def _prior_status(cid: str) -> str | None:
        ps = prior.get(cid)
        if not isinstance(ps, dict) or ps.get("status") == "MISSED":
            return None
        sb = ps.get("stage_b") or {}
        bl = sb.get("baseline") or {}
        return bl.get("status")

    if checkpoint_id == "CP_51":
        d50 = _prior_dir("CP_50")
        s50 = _prior_status("CP_50")
        d51 = out["baseline"]["direction"]
        s51 = out["baseline"]["status"]
        if s50 == "OK" and s51 == "OK":
            if d50 in ("BULL", "BEAR") and d51 in ("BULL", "BEAR"):
                label = "TWO_MIN_ALIGNED" if d50 == d51 else "CONFLICT"
            else:
                label = "NO_DIRECTION"
        else:
            label = "MISSING_DATA"
        out["comparison"] = {
            "pair": "CP_50_vs_CP_51",
            "label": label,
            "cp50_direction": d50,
            "cp51_direction": d51,
        }

    elif checkpoint_id == "CP_52":
        d51 = _prior_dir("CP_51")
        d52 = out["baseline"]["direction"]
        s51 = _prior_status("CP_51")
        s52 = out["baseline"]["status"]
        if s51 == "OK" and s52 == "OK" and d51 in ("BULL", "BEAR"):
            if d52 == d51:
                label = "CONTINUATION"
            elif d52 in ("BULL", "BEAR"):
                label = "PULLBACK"
            else:
                label = "NEUTRAL"
        elif s51 == "OK" and s52 == "OK":
            label = "NO_PRIOR_DIRECTION"
        else:
            label = "MISSING_DATA"
        out["comparison"] = {
            "pair": "CP_51_vs_CP_52",
            "label": label,
            "cp51_direction": d51,
            "cp52_direction": d52,
        }

    elif checkpoint_id == "CP_55":
        d51 = _prior_dir("CP_51")
        m50_obs = _extract_verified_obs(prior.get("CP_51"), "m50")
        m54_block = minutes.get("m54") or {}
        m54_obs = m54_block.get("observed") or {}
        ft55 = extra_obs.get("first_tick_55")

        if m50_obs is not None and m54_block.get("verified_minute") and int(m54_obs.get("tick_count") or 0) > 0:
            out["segments"]["seg_50_54_delta_pts"] = round(float(m54_obs["sample_close"]) - float(m50_obs["sample_open"]), 4)
        else:
            out["segments"]["seg_50_54_delta_pts"] = None

        if d51 not in ("BULL", "BEAR"):
            reason = "CP_51_NEUTRAL" if _prior_status("CP_51") == "OK" else "MISSING_CP_51_DIRECTION"
            out["period_55_hypothesis"] = {
                "status": "UNAVAILABLE",
                "verdict": "UNAVAILABLE",
                "cp51_direction": d51,
                "reason": reason,
            }
        elif not m54_block.get("verified_minute") or m50_obs is None or ft55 is None:
            miss_reasons = []
            if not m54_block.get("verified_minute"):
                miss_reasons.append("M54_NOT_VERIFIED")
            if m50_obs is None:
                miss_reasons.append("M50_NOT_VERIFIED")
            if ft55 is None:
                miss_reasons.append("MISSING_FIRST_TICK_55")
            out["period_55_hypothesis"] = {
                "status": "UNAVAILABLE",
                "verdict": "UNAVAILABLE",
                "cp51_direction": d51,
                "reason": ",".join(miss_reasons),
            }
        else:
            m54_body_mid = (float(m54_obs["sample_open"]) + float(m54_obs["sample_close"])) / 2.0
            ft_px = float(ft55["price"])
            m54_close = float(m54_obs["sample_close"])
            if d51 == "BEAR":
                cond1 = m54_close < float(m50_obs["sample_low"])
                cond2 = ft_px < m54_body_mid
                verdict = "BEAR_CONTINUATION_OBSERVED" if (cond1 and cond2) else "NOT_CONFIRMED"
            else:
                cond1 = m54_close > float(m50_obs["sample_high"])
                cond2 = ft_px > m54_body_mid
                verdict = "BULL_CONTINUATION_OBSERVED" if (cond1 and cond2) else "NOT_CONFIRMED"
            out["period_55_hypothesis"] = {
                "status": "OK",
                "verdict": verdict,
                "confirmed": bool(cond1 and cond2),
                "cp51_direction": d51,
                "m54_close": m54_close,
                "m54_body_midpoint": round(m54_body_mid, 4),
                "first_tick_55_price": ft_px,
                "m50_high": float(m50_obs["sample_high"]),
                "m50_low": float(m50_obs["sample_low"]),
            }

    elif checkpoint_id == "CP_56":
        m55_block = minutes.get("m55") or {}
        m55_obs = m55_block.get("observed") or {}
        cp55_prior = prior.get("CP_55") or {}
        cp55_hyp = (cp55_prior.get("stage_b") or {}).get("period_55_hypothesis") or {}
        ref_dir = cp55_hyp.get("cp51_direction") or _prior_dir("CP_51")
        if int(m55_obs.get("tick_count") or 0) > 0:
            o = float(m55_obs["sample_open"])
            h = float(m55_obs["sample_high"])
            l = float(m55_obs["sample_low"])
            c = float(m55_obs["sample_close"])
            upper_wick = round(h - max(o, c), 4)
            lower_wick = round(min(o, c) - l, 4)
            max_adv = None
            if ref_dir == "BULL":
                max_adv = round(max(0.0, o - l), 4)
            elif ref_dir == "BEAR":
                max_adv = round(max(0.0, h - o), 4)
            out["minute_55_local_check"] = {
                "status": "OK" if m55_block.get("verified_minute") else "UNAVAILABLE_UNVERIFIED_MINUTE",
                "verified_minute": bool(m55_block.get("verified_minute")),
                "direction_ref": ref_dir,
                "upper_wick_pts": upper_wick,
                "lower_wick_pts": lower_wick,
                "max_adverse_excursion_pts": max_adv,
                "initial_cp55_preserved": True,
            }
        else:
            out["minute_55_local_check"] = {"status": "UNAVAILABLE", "verified_minute": False, "initial_cp55_preserved": True}

    elif checkpoint_id == "CP_57":
        d51 = _prior_dir("CP_51")
        d57 = out["baseline"]["direction"]
        s57 = out["baseline"]["status"]
        if d51 in ("BULL", "BEAR") and s57 == "OK":
            if d57 == d51:
                lbl = "CONTINUATION"
            elif d57 in ("BULL", "BEAR"):
                lbl = "FLIP_OR_RETRACE"
            else:
                lbl = "NEUTRAL"
        else:
            lbl = "MISSING_DATA" if s57 != "OK" else "NO_PRIOR_DIRECTION"
        out["comparison"] = {"pair": "CP_51_vs_CP_57", "label": lbl, "cp51_direction": d51, "cp57_direction": d57}

    elif checkpoint_id == "CP_59":
        m55_obs = _extract_verified_obs(prior.get("CP_56"), "m55")
        m58_obs = _extract_verified_obs({"status": "OK", "minutes": minutes}, "m58")
        seg_55_59 = round(float(m58_obs["sample_close"]) - float(m55_obs["sample_open"]), 4) if (m55_obs and m58_obs) else None
        out["segments"]["seg_55_59_delta_pts"] = seg_55_59
        out["risk_notice"] = {
            "status": "FINAL_MINUTE_RISK_NOTICE",
            "prior_judgments_preserved": True,
            "cp50_direction": _prior_dir("CP_50"),
            "cp51_direction": _prior_dir("CP_51"),
            "cp55_baseline_direction": _prior_dir("CP_55"),
            "m58_direction": out["baseline"]["direction"],
            "m58_verified": out["baseline"]["verified_minute"],
        }

    elif checkpoint_id == "CP_61":
        lv = extra_obs.get("last_visible_spx") or {}
        if lv.get("verified") and lv.get("price") is not None:
            end_px = float(lv["price"])
            end_ts = lv.get("event_at_utc")
            recs: dict[str, dict[str, Any]] = {}
            for cid, ps in prior.items():
                sb = (ps.get("stage_b") or {}) if isinstance(ps, dict) else {}
                bl = sb.get("baseline") or {}
                r_px = sb.get("ref_spot_usd")
                r_ts = sb.get("ref_spot_ts_utc")
                p_dir = bl.get("direction") if bl.get("status") == "OK" else None
                if r_px is None or r_ts is None:
                    recs[cid] = {
                        "label": "MISSING_REF_SPOT",
                        "direction": p_dir,
                        "ref_spot_usd": None,
                        "end_price_usd": end_px,
                        "move_pts": None,
                        "hit": None,
                    }
                    continue
                move = round(end_px - float(r_px), 4)
                lbl = _sign_label(move)
                hit: bool | None = None
                if p_dir in ("BULL", "BEAR") and lbl in ("BULL", "BEAR"):
                    hit = (p_dir == lbl)
                recs[cid] = {
                    "label": lbl,
                    "direction": p_dir,
                    "ref_spot_usd": float(r_px),
                    "ref_spot_ts_utc": r_ts,
                    "end_price_usd": end_px,
                    "end_ts_utc": end_ts,
                    "move_pts": move,
                    "hit": hit,
                }
            out["close_reconciliation"] = {
                "status": "OK",
                "end_price_usd": end_px,
                "end_ts_utc": end_ts,
                "note": "仅使用收盘前最后可见 SPX 现货对账，非官方交易所结算价",
                "checkpoints": recs,
            }
        else:
            out["close_reconciliation"] = {
                "status": "PENDING",
                "end_price_usd": None,
                "reason": lv.get("reason") or "NO_VERIFIED_CLOSE_SPX",
                "checkpoints": {},
            }

    return out


@dataclass(frozen=True)
class _TickPoint:
    seq: int
    ev_dt: datetime
    rx_dt: datetime
    av_dt: datetime
    price: float
    epoch: int
    delay_ms: float


class AVReversalTracker:
    """Deterministic Stage-B Section 7.1 A/V intraday reversal tracker in [C-30m, C-10m).

    Strict causality & isolation rules:
    - Never touches or alters timed checkpoints (CP_50..CP_61).
    - Reconnect / epoch change / pause resets active rolling window.
    - Deduplicates ticks by timestamp & avoids repeated candidate triggers for same pivot.
    - Freezes candidate at FIRST satisfaction timestamp (`observed_at_utc`).
    - Appends immutable `INVALIDATED` events when subsequent price breaches pivot.
    """

    def __init__(
        self,
        *,
        session_date_et: str,
        warmup_dt: datetime,
        cp50_dt: datetime,
        lookback_sec: float = 150.0,
    ) -> None:
        self.session_date_et = session_date_et
        self.warmup_dt = warmup_dt
        self.cp50_dt = cp50_dt
        self.lookback_sec = float(lookback_sec)

        self._ticks: list[_TickPoint] = []
        self._active_epoch: int | None = None
        self._last_ev_dt: datetime | None = None
        self._seen_dedup_keys: set[str] = set()
        self._active_candidates: dict[str, dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []

    def reset_window(self, *, new_epoch: int | None = None) -> None:
        self._ticks.clear()
        self._active_epoch = new_epoch

    def load_persisted_events(self, rows: list[dict[str, Any]]) -> None:
        """Hydrate previously committed reversal & invalidation events on same-day restart."""
        for r in rows:
            ev = dict(r)
            self.events.append(ev)
            dk = str(ev.get("dedup_key") or "")
            etype = str(ev.get("event_kind") or "")
            if etype == "REVERSAL_CANDIDATE" and dk:
                self._seen_dedup_keys.add(dk)
                self._active_candidates[dk] = ev
            elif etype == "REVERSAL_INVALIDATED" and dk:
                self._active_candidates.pop(dk, None)

    def _has_overlapping_index_gap(self, w_start: datetime, w_end: datetime, gaps: list[dict[str, Any]]) -> bool:
        for g in gaps:
            dom = str(g.get("domain") or "").lower()
            if dom not in ("index", "control", "all"):
                continue
            g_kind = str(g.get("gap_kind") or "")
            # Restart outside window may have domain=all; only block if interval actually overlaps tick window
            ws = _parse_ts(g.get("window_start_utc"))
            we = _parse_ts(g.get("window_end_utc"))
            if ws is None or we is None:
                return True
            if we <= ws:
                if w_start <= ws <= w_end:
                    return True
            elif ws <= w_end and we >= w_start:
                # Ignore WS_CONNECT_* zero-loss markers; actual QUEUE_DROP/DISCONNECT/RESTART blocks
                if not g_kind.startswith("WS_CONNECT"):
                    return True
        return False

    def _check_invalidations(self, pt: _TickPoint) -> list[dict[str, Any]]:
        invalidations: list[dict[str, Any]] = []
        for dk in list(self._active_candidates.keys()):
            cand = self._active_candidates[dk]
            piv_px = float(cand["pivot_price"])
            direction = str(cand["direction"])
            breached = (pt.price > piv_px) if direction == "A" else (pt.price < piv_px)
            if breached:
                inv = {
                    "event_id": f"rev_inv:{hashlib.sha256(f'{dk}:{pt.seq}'.encode()).hexdigest()[:16]}",
                    "dedup_key": dk,
                    "session_date_et": self.session_date_et,
                    "version": STAGE_B_VERSION,
                    "event_kind": "REVERSAL_INVALIDATED",
                    "direction": direction,
                    "pivot_at_utc": cand["pivot_at_utc"],
                    "pivot_price": piv_px,
                    "invalidated_at_utc": pt.ev_dt.isoformat(),
                    "observed_at_utc": pt.av_dt.isoformat(),
                    "breach_price": pt.price,
                    "ingest_seq": pt.seq,
                    "status": "INVALIDATED",
                }
                self._active_candidates.pop(dk, None)
                self.events.append(inv)
                invalidations.append(inv)
        return invalidations

    @staticmethod
    def _geometry_check(win: list[_TickPoint], direction: str) -> dict[str, Any] | None:
        if len(win) < 6:
            return None
        span_sec = (win[-1].ev_dt - win[0].ev_dt).total_seconds()
        if span_sec < 75.0:
            return None

        cur = win[-1]
        penult = win[-2]
        if direction == "A":
            piv_val = max(t.price for t in win)
            piv_idx = next(i for i, t in enumerate(win) if t.price == piv_val)
            if piv_idx < 2 or (len(win) - 1 - piv_idx) < 2:
                return None
            pre_ticks = win[:piv_idx]
            ori_val = min(t.price for t in pre_ticks)
            ori_idx = max(i for i, t in enumerate(pre_ticks) if t.price == ori_val)
            if (piv_idx - ori_idx) < 2:
                return None
            ori = win[ori_idx]
            piv = win[piv_idx]
            front_sec = (piv.ev_dt - ori.ev_dt).total_seconds()
            back_sec = (cur.ev_dt - piv.ev_dt).total_seconds()
            if front_sec < 15.0 or not (15.0 <= back_sec <= 60.0):
                return None
            up_pts = piv.price - ori.price
            down_pts = piv.price - cur.price
            if up_pts < 3.0 or down_pts < max(3.0, up_pts * 0.50):
                return None
            if penult.price > piv.price - 0.5 or cur.price > penult.price - 0.25:
                return None
            post_low = min(t.price for t in win[piv_idx + 1:])
            if (cur.price - post_low) > 1.0:
                return None
            amp = up_pts
            pullback = down_pts
        else:
            piv_val = min(t.price for t in win)
            piv_idx = next(i for i, t in enumerate(win) if t.price == piv_val)
            if piv_idx < 2 or (len(win) - 1 - piv_idx) < 2:
                return None
            pre_ticks = win[:piv_idx]
            ori_val = max(t.price for t in pre_ticks)
            ori_idx = max(i for i, t in enumerate(pre_ticks) if t.price == ori_val)
            if (piv_idx - ori_idx) < 2:
                return None
            ori = win[ori_idx]
            piv = win[piv_idx]
            front_sec = (piv.ev_dt - ori.ev_dt).total_seconds()
            back_sec = (cur.ev_dt - piv.ev_dt).total_seconds()
            if front_sec < 15.0 or not (15.0 <= back_sec <= 60.0):
                return None
            drop_pts = ori.price - piv.price
            rebound_pts = cur.price - piv.price
            if drop_pts < 3.0 or rebound_pts < max(3.0, drop_pts * 0.50):
                return None
            if penult.price < piv.price + 0.5 or cur.price < penult.price + 0.25:
                return None
            post_high = max(t.price for t in win[piv_idx + 1:])
            if (post_high - cur.price) > 1.0:
                return None
            amp = drop_pts
            pullback = rebound_pts

        return {
            "direction": direction,
            "pivot_at_utc": piv.ev_dt.isoformat(),
            "pivot_price": round(piv.price, 4),
            "origin_at_utc": ori.ev_dt.isoformat(),
            "origin_price": round(ori.price, 4),
            "front_sec": round(front_sec, 3),
            "back_sec": round(back_sec, 3),
            "amplitude_pts": round(amp, 4),
            "pullback_pts": round(pullback, 4),
            "retrace_ratio": round(pullback / amp, 4) if amp > 0 else 0.0,
        }

    def on_index_tick(
        self,
        row: dict[str, Any],
        *,
        gaps: list[dict[str, Any]] | None = None,
        flow_snap: dict[str, Any] | None = None,
        quote_evaluability: str = "UNKNOWN",
        active_epoch: int | None = None,
    ) -> list[dict[str, Any]]:
        """Process one committed native SPX tick and return newly triggered/invalidated events."""
        ev_dt = _parse_ts(row.get("event_at_utc"))
        rx_dt = _parse_ts(row.get("received_at_utc"))
        av_dt = _parse_ts(row.get("available_at_utc"))
        px = _finite(row.get("price"), positive=True)
        if ev_dt is None or rx_dt is None or av_dt is None or px is None:
            return []
        if not (ev_dt <= rx_dt <= av_dt):
            return []
        delay_ms = round((rx_dt - ev_dt).total_seconds() * 1000.0, 2)
        if delay_ms < 0.0 or delay_ms > 2000.0:
            return []
        ep = _safe_int(row.get("connection_epoch"), 0)
        if active_epoch is not None and ep != int(active_epoch):
            return []
        if ev_dt < self.warmup_dt:
            return []

        if self._active_epoch is not None and ep != self._active_epoch:
            self._ticks.clear()
        self._active_epoch = ep

        # Ignore duplicate/non-advancing source timestamps
        if self._last_ev_dt is not None and ev_dt <= self._last_ev_dt:
            return []
        self._last_ev_dt = ev_dt

        pt = _TickPoint(
            seq=_safe_int(row.get("ingest_seq"), 0),
            ev_dt=ev_dt,
            rx_dt=rx_dt,
            av_dt=av_dt,
            price=px,
            epoch=ep,
            delay_ms=delay_ms,
        )
        emitted: list[dict[str, Any]] = []
        emitted.extend(self._check_invalidations(pt))

        # New reversal formation only inside [C-30m, C-10m)
        if ev_dt >= self.cp50_dt:
            self._ticks.clear()
            return emitted

        self._ticks.append(pt)
        min_keep = ev_dt - timedelta(seconds=self.lookback_sec)
        self._ticks = [t for t in self._ticks if t.ev_dt >= min_keep]

        if len(self._ticks) < 6:
            return emitted
        if self._has_overlapping_index_gap(self._ticks[0].ev_dt, self._ticks[-1].ev_dt, gaps or []):
            return emitted

        for direction in ("A", "V"):
            geom = self._geometry_check(self._ticks, direction)
            if geom is None:
                continue
            dk = f"{self.session_date_et}:{STAGE_B_VERSION}:{direction}:{geom['pivot_at_utc']}"
            if dk in self._seen_dedup_keys:
                continue
            target_dir = "BEAR" if direction == "A" else "BULL"
            align_lbl = _classify_flow_alignment(flow_snap, target_dir) if flow_snap is not None else "UNKNOWN"
            cand = {
                "event_id": f"rev:{hashlib.sha256(dk.encode()).hexdigest()[:16]}",
                "dedup_key": dk,
                "session_date_et": self.session_date_et,
                "version": STAGE_B_VERSION,
                "event_kind": "REVERSAL_CANDIDATE",
                "direction": direction,
                "bias": target_dir,
                "observed_at_utc": av_dt.isoformat(),
                "trigger_event_at_utc": ev_dt.isoformat(),
                "trigger_price": round(px, 4),
                "src_delay_ms": delay_ms,
                "flow_alignment": align_lbl,
                "quote_evaluability": quote_evaluability,
                "ingest_seq": pt.seq,
                "status": "ACTIVE",
                **geom,
            }
            self._seen_dedup_keys.add(dk)
            self._active_candidates[dk] = cand
            self.events.append(cand)
            emitted.append(cand)
        return emitted


def _classify_flow_alignment(flow_snap: dict[str, Any] | None, target_dir: str) -> str:
    if not isinstance(flow_snap, dict) or flow_snap.get("status") != "OK":
        return "UNKNOWN"
    call_p = float(flow_snap.get("call_premium_usd") or 0.0)
    put_p = float(flow_snap.get("put_premium_usd") or 0.0)
    tot = call_p + put_p
    if tot < FLOW_MIN_PREMIUM_USD or tot <= 0.0:
        return "UNKNOWN"
    share = (call_p / tot) if target_dir == "BULL" else (put_p / tot)
    opp_share = 1.0 - share
    if share >= FLOW_DIRECTIONAL_SHARE:
        return "ALIGNED"
    if opp_share >= FLOW_DIRECTIONAL_SHARE:
        return "CONFLICT"
    return "UNKNOWN"


def validate_gex_snapshot(
    gex_snapshot: dict[str, Any] | None,
    *,
    session_date_et: str,
    issued_at: datetime,
    strict_lt: bool = False,
) -> tuple[bool, dict[str, Any], dict[str, Any]]:
    """Validate passive SPX 0DTE GEX/Heatmap snapshot freshness, completion, and missing-cell rules."""
    if not isinstance(gex_snapshot, dict):
        return False, {"status": "UNVERIFIED_MISSING_GEX", "reason": "NO_GEX_SNAPSHOT"}, {
            "vote": None,
            "reason": "NO_GEX_SNAPSHOT",
        }
    if bool(gex_snapshot.get("is_304_unmodified")):
        return False, {"status": "UNVERIFIED_STALE_304", "reason": "HTTP_304_NO_TIMESTAMP_REFRESH"}, {
            "vote": None,
            "reason": "HTTP_304_NOT_REFRESHED",
        }
    g_sess = str(gex_snapshot.get("session_date_et") or "")
    if g_sess != session_date_et:
        return False, {"status": "UNVERIFIED_WRONG_SESSION", "reason": f"GEX_SESSION_{g_sess}_MISMATCH"}, {
            "vote": None,
            "reason": "WRONG_SESSION",
        }
    gen_dt = _parse_ts(gex_snapshot.get("generated_at_utc") or gex_snapshot.get("as_of_utc"))
    av_dt = _parse_ts(gex_snapshot.get("available_at_utc")) or gen_dt
    if gen_dt is None or av_dt is None:
        return False, {"status": "UNVERIFIED_MISSING_TS", "reason": "MISSING_GEX_GENERATED_AT"}, {
            "vote": None,
            "reason": "MISSING_GEX_TS",
        }
    if (av_dt >= issued_at or gen_dt >= issued_at) if strict_lt else (av_dt > issued_at or gen_dt > issued_at):
        return False, {"status": "UNVERIFIED_FUTURE_GEX", "reason": "FUTURE_GEX_SNAPSHOT"}, {
            "vote": None,
            "reason": "FUTURE_GEX",
        }

    src = str(gex_snapshot.get("source") or "pulse_dealer_gex_live")
    ttl = GEX_HEATMAP_5M_TTL_SEC if "heatmap" in src.lower() else GEX_DEALER_LIVE_TTL_SEC
    if "heatmap" in src.lower() and not bool(gex_snapshot.get("bucket_completed", True)):
        return False, {"status": "UNVERIFIED_INCOMPLETE_BUCKET", "reason": "HEATMAP_BUCKET_INCOMPLETE"}, {
            "vote": None,
            "reason": "INCOMPLETE_BUCKET",
        }
    age_sec = (issued_at - gen_dt).total_seconds()
    if age_sec > ttl:
        return False, {"status": "UNVERIFIED_STALE_GEX", "age_sec": round(age_sec, 2), "reason": f"GEX_STALE_{round(age_sec, 1)}S"}, {
            "vote": None,
            "reason": "STALE_GEX",
        }
    return True, {
        "status": "OK",
        "source": src,
        "generated_at_utc": gen_dt.isoformat(),
        "available_at_utc": av_dt.isoformat(),
        "age_sec": round(age_sec, 2),
        "call_wall": gex_snapshot.get("call_wall"),
        "put_wall": gex_snapshot.get("put_wall"),
        "zero_gamma": gex_snapshot.get("zero_gamma"),
        "near_spot_net_gex": gex_snapshot.get("near_spot_net_gex"),
    }, {}


def evaluate_stage_c_votes(
    *,
    stage_b: dict[str, Any],
    flow_health: dict[str, Any] | None,
    gex_snapshot: dict[str, Any] | None,
    session_date_et: str,
    issued_at: datetime,
    ref_spot: float | None,
    strict_lt: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Frozen Stage-C independent vote evaluator (`tail_votes_c1`, spread >= 21).

    Returns `(stage_c_votes, updated_gex_health)`.
    """
    bl = (stage_b or {}).get("baseline") or {}
    b_dir = bl.get("direction") if bl.get("status") == "OK" else None
    structure_vote: int | None
    if b_dir == "BULL":
        structure_vote = VOTE_STRUCTURE_PTS
    elif b_dir == "BEAR":
        structure_vote = -VOTE_STRUCTURE_PTS
    elif b_dir == "NEUTRAL":
        structure_vote = 0
    else:
        structure_vote = None

    # Flow component (0 double counting; degraded or < $50k remains None/Unknown)
    flow_vote: int | None = None
    flow_reason: str | None = None
    fl = flow_health or {}
    if fl.get("status") != "OK":
        flow_reason = f"FLOW_{fl.get('status') or 'UNKNOWN'}"
    else:
        call_p = float(fl.get("call_premium_usd") or 0.0)
        put_p = float(fl.get("put_premium_usd") or 0.0)
        tot = call_p + put_p
        if tot < FLOW_MIN_PREMIUM_USD or tot <= 0.0:
            flow_reason = "FLOW_BELOW_MIN_PREMIUM"
        else:
            c_share = call_p / tot
            if c_share >= FLOW_DIRECTIONAL_SHARE:
                flow_vote = VOTE_FLOW_PTS
            elif (1.0 - c_share) >= FLOW_DIRECTIONAL_SHARE:
                flow_vote = -VOTE_FLOW_PTS
            else:
                flow_vote = 0

    # GEX Key Level component (Top nodes only, missing cells unknown, 0 stale/304)
    gex_ok, gex_health, _ = validate_gex_snapshot(gex_snapshot, session_date_et=session_date_et, issued_at=issued_at, strict_lt=strict_lt)
    gex_vote: int | None = None
    gex_reason: str | None = gex_health.get("reason")
    near_net_gex: float | None = None
    if gex_ok and gex_snapshot is not None:
        near_net_gex = _finite(gex_snapshot.get("near_spot_net_gex"))
        spot_val = _finite(ref_spot, positive=True) or _finite(gex_snapshot.get("spot_usd"), positive=True)
        cw = _finite(gex_snapshot.get("call_wall"), positive=True)
        pw = _finite(gex_snapshot.get("put_wall"), positive=True)
        zg = _finite(gex_snapshot.get("zero_gamma"), positive=True)
        if spot_val is None or (cw is None and pw is None and zg is None and near_net_gex is None):
            gex_ok = False
            gex_health["status"] = "UNVERIFIED_MISSING_LEVELS"
            gex_health["reason"] = "MISSING_SPOT_OR_VISIBLE_GEX_LEVELS"
            gex_reason = gex_health["reason"]
        else:
            bias = 0
            if zg is not None:
                if spot_val > zg:
                    bias += 1
                elif spot_val < zg:
                    bias -= 1
            if cw is not None and pw is not None:
                dist_cw = abs(cw - spot_val)
                dist_pw = abs(spot_val - pw)
                if cw > spot_val and pw < spot_val:
                    if dist_pw + 2.0 < dist_cw:
                        bias += 1  # closer to support put wall with room toward call wall
                    elif dist_cw + 2.0 < dist_pw:
                        bias -= 1  # pinned/rejected below nearby call wall with downside space
            if bias > 0:
                gex_vote = VOTE_GEX_PTS
            elif bias < 0:
                gex_vote = -VOTE_GEX_PTS
            else:
                gex_vote = 0

    valid_parts = [v for v in (structure_vote, flow_vote, gex_vote) if v is not None]
    neg_gamma_active = bool(gex_ok and near_net_gex is not None and near_net_gex < 0.0)
    neg_gamma_amp: int = 0

    if structure_vote is None or len(valid_parts) < 2:
        missing_components = []
        if structure_vote is None:
            missing_components.append("STRUCTURE")
        if flow_vote is None:
            missing_components.append(f"FLOW({flow_reason or 'UNKNOWN'})")
        if gex_vote is None:
            missing_components.append(f"GEX({gex_reason or 'UNKNOWN'})")
        return {
            "spec_version": STAGE_C_VOTE_SPEC_VERSION,
            "status": "UNAVAILABLE_INCOMPLETE_VOTES",
            "verdict": "UNAVAILABLE",
            "call_score": None,
            "put_score": None,
            "spread": None,
            "threshold": VOTE_SPREAD_THRESHOLD,
            "structure_vote": structure_vote,
            "flow_vote": flow_vote,
            "gex_key_level_vote": gex_vote,
            "negative_gamma_amplifier": 0,
            "negative_gamma_regime": neg_gamma_active,
            "missing_components": missing_components,
        }, gex_health

    call_base = sum(v for v in valid_parts if v > 0)
    put_base = sum(-v for v in valid_parts if v < 0)
    if neg_gamma_active:
        # Negative Gamma ONLY reinforces an existing non-zero leading direction; NEVER originates one!
        if call_base > put_base:
            call_base += VOTE_NEG_GAMMA_AMP_PTS
            neg_gamma_amp = VOTE_NEG_GAMMA_AMP_PTS
        elif put_base > call_base:
            put_base += VOTE_NEG_GAMMA_AMP_PTS
            neg_gamma_amp = -VOTE_NEG_GAMMA_AMP_PTS

    diff = call_base - put_base
    spread = abs(diff)
    if spread >= VOTE_SPREAD_THRESHOLD:
        verdict = "CALL_BIAS_RESEARCH_ONLY" if diff > 0 else "PUT_BIAS_RESEARCH_ONLY"
    else:
        verdict = "NO_EDGE"

    return {
        "spec_version": STAGE_C_VOTE_SPEC_VERSION,
        "status": "OK",
        "verdict": verdict,
        "call_score": int(call_base),
        "put_score": int(put_base),
        "spread": int(spread),
        "threshold": VOTE_SPREAD_THRESHOLD,
        "structure_vote": structure_vote,
        "flow_vote": flow_vote,
        "gex_key_level_vote": gex_vote,
        "negative_gamma_amplifier": neg_gamma_amp,
        "negative_gamma_regime": neg_gamma_active,
        "missing_components": [
            name for name, val in (("FLOW", flow_vote), ("GEX", gex_vote)) if val is None
        ],
    }, gex_health


def evaluate_multi_day_sessions(sessions: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute per-checkpoint coverage, hit counts, and T1-02 leakage-free paired review increments."""
    all_cids = ("CP_50", "CP_51", "CP_52", "CP_55", "CP_56", "CP_57", "CP_59", "CP_61")
    cov: dict[str, dict[str, int]] = {
        cid: {
            "expected": 0,
            "valid_minute": 0,
            "directional": 0,
            "neutral": 0,
            "missing": 0,
            "labeled": 0,
            "hits": 0,
            "denominator": 0,
            "flats": 0,
        }
        for cid in all_cids
    }

    by_day_snaps: list[tuple[str, dict[str, dict[str, Any]]]] = []
    all_reversals: list[dict[str, Any]] = []

    for s_entry in sessions:
        sess = str(s_entry["session_date_et"])
        raw_cps = s_entry.get("checkpoints") or {}
        if isinstance(raw_cps, list):
            cp_map = {str(c["checkpoint_id"]): c for c in raw_cps if isinstance(c, dict) and "checkpoint_id" in c}
        else:
            cp_map = {str(k): v for k, v in raw_cps.items()}
        by_day_snaps.append((sess, cp_map))
        all_reversals.extend(s_entry.get("reversals") or [])

        cp61 = cp_map.get("CP_61") or {}
        recon = ((cp61.get("stage_b") or {}).get("close_reconciliation") or {})
        recon_cps = recon.get("checkpoints") or {}

        for cid in all_cids:
            row = cov[cid]
            row["expected"] += 1
            snap = cp_map.get(cid)
            if not snap or snap.get("status") == "MISSED":
                row["missing"] += 1
                continue
            sb = snap.get("stage_b") or {}
            bl = sb.get("baseline") or {}
            if cid != "CP_61":
                if bl.get("status") == "OK":
                    row["valid_minute"] += 1
                    d = bl.get("direction")
                    if d in ("BULL", "BEAR"):
                        row["directional"] += 1
                    else:
                        row["neutral"] += 1
                else:
                    row["missing"] += 1
                rc = recon_cps.get(cid) or {}
                lbl = rc.get("label")
                if lbl in ("BULL", "BEAR", "FLAT"):
                    row["labeled"] += 1
                    if lbl == "FLAT":
                        row["flats"] += 1
                    elif rc.get("hit") is True:
                        row["denominator"] += 1
                        row["hits"] += 1
                    elif rc.get("hit") is False:
                        row["denominator"] += 1
            else:
                if recon.get("status") == "OK":
                    row["valid_minute"] += 1
                else:
                    row["missing"] += 1

    def _paired_increment(early_cid: str, late_cid: str) -> dict[str, Any]:
        stats = {
            "pair": f"{early_cid}->{late_cid}",
            "common_days": 0,
            "corrected_right": 0,
            "flipped_wrong": 0,
            "unchanged": 0,
            "one_sided_missing": 0,
            "both_missing": 0,
            "neutral": 0,
            "flats": 0,
            "early_baseline_hits_on_common_ref": 0,
            "late_hits_on_common_ref": 0,
            "directional_evaluable_days": 0,
            "days": [],
        }
        for sess, cp_map in by_day_snaps:
            cp_early = cp_map.get(early_cid)
            cp_late = cp_map.get(late_cid)
            cp61 = cp_map.get("CP_61")
            end_px = ((cp61 or {}).get("stage_b") or {}).get("close_reconciliation", {}).get("end_price_usd")

            d_early = ((cp_early or {}).get("stage_b") or {}).get("baseline", {}).get("direction") if (cp_early and cp_early.get("status") != "MISSED" and ((cp_early.get("stage_b") or {}).get("baseline") or {}).get("status") == "OK") else None
            d_late = ((cp_late or {}).get("stage_b") or {}).get("baseline", {}).get("direction") if (cp_late and cp_late.get("status") != "MISSED" and ((cp_late.get("stage_b") or {}).get("baseline") or {}).get("status") == "OK") else None
            # Anchor BOTH to the SAME later-checkpoint reference price (age <= 2s) so waiting drift NEVER inflates review increment (T1-02)
            common_ref_px = ((cp_late or {}).get("stage_b") or {}).get("ref_spot_usd")

            if d_early is None and d_late is None:
                stats["both_missing"] += 1
                continue
            if d_early is None or d_late is None or end_px is None or common_ref_px is None:
                stats["one_sided_missing"] += 1
                continue

            stats["common_days"] += 1
            end_label = _sign_label(round(float(end_px) - float(common_ref_px), 4))
            if end_label == "FLAT":
                stats["flats"] += 1
                stats["days"].append({"session_date_et": sess, "outcome": "FLAT"})
                continue
            if d_early == "NEUTRAL" or d_late == "NEUTRAL":
                stats["neutral"] += 1
                stats["days"].append({"session_date_et": sess, "outcome": "NEUTRAL"})
                continue

            stats["directional_evaluable_days"] += 1
            e_hit = (d_early == end_label)
            l_hit = (d_late == end_label)
            if e_hit:
                stats["early_baseline_hits_on_common_ref"] += 1
            if l_hit:
                stats["late_hits_on_common_ref"] += 1
            if not e_hit and l_hit:
                stats["corrected_right"] += 1
                out = "CORRECTED_RIGHT"
            elif e_hit and not l_hit:
                stats["flipped_wrong"] += 1
                out = "FLIPPED_WRONG"
            else:
                stats["unchanged"] += 1
                out = "UNCHANGED_HIT" if e_hit else "UNCHANGED_MISS"
            stats["days"].append({
                "session_date_et": sess,
                "common_ref_spot": float(common_ref_px),
                "end_price_usd": float(end_px),
                "end_label": end_label,
                "early_dir": d_early,
                "late_dir": d_late,
                "outcome": out,
            })
        return stats

    paired_50_51 = _paired_increment("CP_50", "CP_51")
    paired_51_55 = _paired_increment("CP_51", "CP_55")

    return {
        "sessions_count": len(by_day_snaps),
        "coverage": cov,
        "paired_increments": {
            "CP_50->CP_51": paired_50_51,
            "CP_51->CP_55": paired_51_55,
        },
        "reversals_count": sum(1 for r in all_reversals if r.get("event_kind") == "REVERSAL_CANDIDATE"),
        "reversals_invalidated_count": sum(1 for r in all_reversals if r.get("event_kind") == "REVERSAL_INVALIDATED"),
    }


def evaluate_av_flow_increment(
    candidates: list[dict[str, Any]],
    index_ticks: list[dict[str, Any]],
) -> dict[str, Any]:
    """Answer Section 7.2 Q1: compare +1/+3/+5m directional moves across ALL / ALIGNED / CONFLICT / UNKNOWN."""
    parsed_ticks: list[tuple[datetime, float]] = []
    for t in index_ticks:
        ev_d = _parse_ts(t.get("event_at_utc"))
        px = _finite(t.get("price"), positive=True)
        if ev_d is not None and px is not None:
            parsed_ticks.append((ev_d, px))
    parsed_ticks.sort(key=lambda x: x[0])

    groups: dict[str, dict[str, Any]] = {
        g: {"count": 0, "horizons": {h: {"n": 0, "dir_pts": [], "mfe": [], "mae": []} for h in (1, 3, 5)}}
        for g in ("ALL", "ALIGNED", "CONFLICT", "UNKNOWN")
    }

    for cand in candidates:
        if cand.get("event_kind") != "REVERSAL_CANDIDATE":
            continue
        obs_dt = _parse_ts(cand.get("observed_at_utc"))
        base_px = _finite(cand.get("trigger_price"), positive=True)
        if obs_dt is None or base_px is None:
            continue
        sign = 1.0 if str(cand.get("direction")) == "V" else -1.0
        align = str(cand.get("flow_alignment") or "UNKNOWN").upper()
        if align not in ("ALIGNED", "CONFLICT", "UNKNOWN"):
            align = "UNKNOWN"

        for grp_name in ("ALL", align):
            grp = groups[grp_name]
            grp["count"] += 1
            for h_min in (1, 3, 5):
                target_dt = obs_dt + timedelta(minutes=h_min)
                win_px = [p for d, p in parsed_ticks if obs_dt < d <= target_dt]
                if not win_px:
                    continue
                end_px = win_px[-1]
                dir_pts = (end_px - base_px) * sign
                moves = [(p - base_px) * sign for p in win_px]
                mfe = max(0.0, max(moves))
                mae = max(0.0, -min(moves))
                h_row = grp["horizons"][h_min]
                h_row["n"] += 1
                h_row["dir_pts"].append(round(dir_pts, 4))
                h_row["mfe"].append(round(mfe, 4))
                h_row["mae"].append(round(mae, 4))

    summarized: dict[str, Any] = {}
    for gname, gdata in groups.items():
        h_out: dict[str, Any] = {}
        for h_min, h_row in gdata["horizons"].items():
            n = h_row["n"]
            h_out[f"+{h_min}m"] = {
                "n": n,
                "avg_dir_pts": round(sum(h_row["dir_pts"]) / n, 4) if n else None,
                "avg_mfe_pts": round(sum(h_row["mfe"]) / n, 4) if n else None,
                "avg_mae_pts": round(sum(h_row["mae"]) / n, 4) if n else None,
            }
        summarized[gname] = {"candidates_count": gdata["count"], "horizons": h_out}
    return summarized


def compare_option_exit_rules(
    *,
    entry_ask: float | None,
    quote_stream: list[dict[str, Any]],
    rules: list[dict[str, Any]],
    contracts: int = 1,
    odd_lot_mode: str = "sell1_keep2",
    fee_per_contract_usd: float = 1.0,
    slippage_per_contract_usd: float = 0.05,
    invalidation_events: list[datetime] | None = None,
) -> dict[str, Any]:
    """Answer Section 7.2 Q2 offline on ONE continuous quote stream; missing chain -> UNEVALUATED."""
    if entry_ask is None or entry_ask <= 0.0 or contracts < 1:
        return {"status": "UNEVALUATED", "reason": "INVALID_ENTRY_OR_MISSING_ASK", "rules": {}}

    clean_quotes: list[tuple[datetime, float]] = []
    for q in quote_stream:
        if str(q.get("status") or "VALID").upper() != "VALID":
            return {"status": "UNEVALUATED", "reason": "QUOTE_GAP_OR_INVALID_STREAM", "rules": {}}
        if str(q.get("quote_mode") or "").lower() != "live":
            return {"status": "UNEVALUATED", "reason": "NON_LIVE_QUOTE_IN_STREAM", "rules": {}}
        av = _parse_ts(q.get("available_at_utc"))
        bid = _finite(q.get("bid"), positive=True)
        ask = _finite(q.get("ask"), positive=True)
        if av is None or bid is None or ask is None or ask < bid:
            return {"status": "UNEVALUATED", "reason": "CROSSED_OR_MISSING_BID_ASK", "rules": {}}
        clean_quotes.append((av, bid))
    clean_quotes.sort(key=lambda x: x[0])
    if not clean_quotes:
        return {"status": "UNEVALUATED", "reason": "EMPTY_QUOTE_STREAM", "rules": {}}

    inv_ts = sorted(invalidation_events or [])
    entry_cost_per_c = float(entry_ask) + float(slippage_per_contract_usd)
    results: dict[str, Any] = {}

    for rule in rules:
        r_name = str(rule["name"])
        r_kind = str(rule.get("kind") or "FIXED_TIME")
        peak_bid = 0.0
        half_done = False
        breakeven_armed = False
        rem_cts = int(contracts)
        realized_net_usd = 0.0
        exit_details: list[dict[str, Any]] = []

        if rem_cts == 1:
            half_qty = 0
        elif rem_cts % 2 == 0:
            half_qty = rem_cts // 2
        else:
            half_qty = (rem_cts // 2) if odd_lot_mode == "sell1_keep2" else ((rem_cts + 1) // 2)

        def _close_slice(q_dt: datetime, qty: int, bid_px: float, reason: str) -> None:
            nonlocal rem_cts, realized_net_usd
            fill_bid = max(0.0, bid_px - float(slippage_per_contract_usd))
            pnl = (fill_bid - entry_cost_per_c) * 100.0 * qty - float(fee_per_contract_usd) * 2.0 * qty
            realized_net_usd += pnl
            rem_cts -= qty
            exit_details.append({"at_utc": q_dt.isoformat(), "qty": qty, "bid": bid_px, "reason": reason, "net_usd": round(pnl, 2)})

        exit_at_utc = _parse_ts(rule.get("exit_at_utc"))
        tp_pct = float(rule.get("half_tp_pct") or 0.55)
        be_trigger_pct = float(rule.get("breakeven_trigger_pct") or 0.55)
        be_floor_pct = float(rule.get("breakeven_floor_pct") or 0.05)
        trail_dd = float(rule.get("peak_trail_dd_pct") or 0.20)
        hard_sl_pct = float(rule.get("hard_sl_pct") or -0.35)

        for q_dt, bid_px in clean_quotes:
            if rem_cts <= 0:
                break
            peak_bid = max(peak_bid, bid_px)
            roi = (bid_px - entry_ask) / entry_ask

            if r_kind == "FIXED_TIME" and exit_at_utc is not None and q_dt >= exit_at_utc:
                _close_slice(q_dt, rem_cts, bid_px, "FIXED_TIME")
                break
            if r_kind == "STRUCTURE_INVALIDATION":
                if any(it <= q_dt for it in inv_ts):
                    _close_slice(q_dt, rem_cts, bid_px, "STRUCTURE_INVALIDATION")
                    break
                if exit_at_utc is not None and q_dt >= exit_at_utc:
                    _close_slice(q_dt, rem_cts, bid_px, "TIME_CAP")
                    break
            elif r_kind == "SCREENSHOT_COMBO":
                if roi <= hard_sl_pct:
                    _close_slice(q_dt, rem_cts, bid_px, "HARD_SL")
                    break
                if not half_done and half_qty > 0 and roi >= tp_pct:
                    _close_slice(q_dt, half_qty, bid_px, "HALF_TP")
                    half_done = True
                if roi >= be_trigger_pct:
                    breakeven_armed = True
                if breakeven_armed and roi <= be_floor_pct and rem_cts > 0:
                    _close_slice(q_dt, rem_cts, bid_px, "BREAKEVEN_FLOOR")
                    break
                if peak_bid > 0 and bid_px <= peak_bid * (1.0 - trail_dd) and breakeven_armed and rem_cts > 0:
                    _close_slice(q_dt, rem_cts, bid_px, "PEAK_TRAIL_20PCT")
                    break
                if exit_at_utc is not None and q_dt >= exit_at_utc and rem_cts > 0:
                    _close_slice(q_dt, rem_cts, bid_px, "TIME_CAP")
                    break

        if rem_cts > 0:
            # Close at final observable stream quote without assuming unseen fills
            q_last_dt, q_last_bid = clean_quotes[-1]
            _close_slice(q_last_dt, rem_cts, q_last_bid, "END_OF_OBSERVED_STREAM")

        results[r_name] = {
            "kind": r_kind,
            "odd_lot_mode": odd_lot_mode,
            "realized_net_usd": round(realized_net_usd, 2),
            "peak_observed_bid": round(peak_bid, 4),
            "slices": exit_details,
        }

    return {"status": "OK", "contracts": contracts, "entry_ask": entry_ask, "rules": results}
