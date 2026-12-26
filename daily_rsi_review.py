#!/usr/bin/env python3
"""Zero-API daily closed-loop RSI reviewer across all four shadow books & Junkman hub.

Reads local shadow SQLite ledgers (read-only), computes after-cost Expectancy
(E = p*W - (1-p)*L) and Profit Factor, classifies losing/giveback trades into
5 canonical `loss_reflection` buckets, cross-matches against same-day Junkman
distilled insights/screenshots, enforces anti-overfitting sample thresholds before
emitting RSI candidate proposals, and renders daily Markdown + JSON reports.

Strictly offline & read-only on ledgers; never submits broker orders.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import junkman_distiller as jd
import strategy_eval_gate as seg

ET = ZoneInfo("America/New_York")
REPO_ROOT = Path(__file__).resolve().parent

CANONICAL_LOSS_BUCKETS = (
    "DATA_FAULT",
    "PROFIT_GIVEBACK",
    "EXECUTION_SLIPPAGE",
    "BAD_REGIME_ENTRY",
    "DIRECTION_WRONG",
)

ENGINE_DB_FILES: dict[str, tuple[str, str]] = {
    "spx_vertical": ("shadow_book.sqlite3", "SPX 0DTE 垂直价差"),
    "pulse_t3": ("pulse_t3_book.sqlite3", "Pulse T3+ 0DTE 买方"),
    "gex_buyer": ("gex_buyer_book.sqlite3", "GEX 0DTE/1DTE 买方"),
    "flow": ("flow_book.sqlite3", "Flow 异常大单主账本"),
}


def _safe_float(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        val = float(v)
        return val if val == val else None
    except (TypeError, ValueError):
        return None


def _safe_json_dict(raw: Any) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        obj = json.loads(str(raw))
        return obj if isinstance(obj, dict) else {}
    except (TypeError, ValueError):
        return {}


def _et_hhmm_from_iso(raw: Any) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    try:
        dt = datetime.fromisoformat(s[:-1] + "+00:00" if s.endswith("Z") else s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(ET).strftime("%H:%M")
    except ValueError:
        return ""


def load_detailed_closed_trades(
    engine: str,
    db_path: Path,
    *,
    as_of_date_et: str | None = None,
) -> list[dict[str, Any]]:
    """Load closed trades with rich diagnostics for loss_reflection classification."""
    if not db_path.exists():
        return []
    cutoff_et: datetime | None = None
    if as_of_date_et is not None:
        d_cut = date.fromisoformat(str(as_of_date_et).strip())
        cutoff_et = datetime(d_cut.year, d_cut.month, d_cut.day, tzinfo=ET) + timedelta(days=1)

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(positions)").fetchall()}
        if not cols:
            return []
        if "closed_at" not in cols:
            raise ValueError(f"positions table missing closed_at column in {engine}")
        where = "status = 'CLOSED' AND ledger = 'MAIN'" if engine == "flow" else "status = 'CLOSED'"
        rows = conn.execute(f"SELECT * FROM positions WHERE {where} ORDER BY closed_at ASC").fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            try:
                closed_dt = seg.parse_ts_tz_strict(d.get("closed_at"))
            except ValueError as exc:
                raise ValueError(f"closed trade missing timezone-aware closed_at in {engine}: {exc}") from None
            closed_et = closed_dt.astimezone(ET)
            if cutoff_et is not None and closed_et >= cutoff_et:
                continue
            closed_date_et = closed_et.date().isoformat()
            if engine == "flow":
                pnl = float(d.get("net_pnl_usd") or 0.0)
                fees = float(d.get("entry_fee_usd") or 0.0) + float(d.get("exit_fee_usd") or 0.0)
                reason = str(d.get("exit_reason") or "")
                ent = _safe_float(d.get("entry_ask_usd"))
                ex = _safe_float(d.get("exit_bid_usd"))
                pk_b = _safe_float(d.get("peak_bid_usd"))
                peak_roi = ((pk_b - ent) / ent * 100.0) if (ent and ent > 0 and pk_b is not None) else None
                roi = _safe_float(d.get("roi_pct"))
                ticker = str(d.get("ticker") or "")
                direction = "BULL" if str(d.get("right") or "").upper() == "C" else "BEAR"
                tid = str(d.get("position_id") or "")
            else:
                pnl = float(d.get("realized_pnl_usd") or 0.0)
                fees = float(d.get("fees_usd") or 0.0)
                reason = str(d.get("close_reason") or "")
                ticker = str(d.get("ticker") or ("SPX" if engine in ("spx_vertical", "pulse_t3") else ""))
                direction = str(d.get("direction") or d.get("side") or "")
                tid = str(d.get("id") or "")
                if engine == "spx_vertical":
                    ent = _safe_float(d.get("credit_points"))
                    ex = _safe_float(d.get("debit_points"))
                    roi = ((ent - ex) / ent * 100.0) if (ent and ent > 0 and ex is not None) else None
                    peak_roi = None
                else:
                    ent = _safe_float(d.get("entry_option_price"))
                    ex = _safe_float(d.get("exit_option_price"))
                    roi = _safe_float(d.get("roi_pct"))
                    if roi is None and ent and ent > 0 and ex is not None:
                        roi = (ex - ent) / ent * 100.0
                    peak_roi = _safe_float(d.get("peak_roi_pct"))
            opened_raw = d.get("opened_at")
            opened_iso = ""
            if opened_raw:
                try:
                    opened_dt = seg.parse_ts_tz_strict(opened_raw).astimezone(ET)
                    # Preserve minute precision across SQLite -> ET -> evidence matching.
                    precise = _ISO_HAS_SECONDS_RE.search(str(opened_raw).strip())
                    opened_iso = opened_dt.isoformat(timespec="auto" if precise else "minutes")
                except ValueError:
                    opened_iso = ""
            out.append({
                "engine": engine,
                "trade_id": tid,
                "session_date_et": str(d.get("session_date_et") or ""),
                "closed_date_et": closed_date_et,
                "closed_at": closed_et.isoformat(),
                "opened_at": opened_iso,
                "ticker": ticker,
                "direction": direction,
                "opened_at_et": _et_hhmm_from_iso(d.get("opened_at")),
                "closed_at_et": closed_et.strftime("%H:%M"),
                "entry_price": ent,
                "exit_price": ex,
                "roi_pct": round(roi, 2) if roi is not None else None,
                "peak_roi_pct": round(peak_roi, 2) if peak_roi is not None else None,
                "pnl_usd": round(pnl, 2),
                "health_pnl_verified": d.get("net_pnl_usd" if engine == "flow" else "realized_pnl_usd")
                                       is not None and math.isfinite(pnl),
                "fees_usd": round(fees, 2),
                "close_reason": reason,
                "z_vwap": _safe_float(d.get("z_vwap")),
                "tier": d.get("tier"),
                "score": _safe_float(d.get("score")),
                "is_0dte": d.get("is_0dte"),
                "dte_at_open": d.get("dte_at_open"),
                "structure_type": d.get("structure_type") or d.get("gex_structure") or "",
                "trailing_stop_level_pct": _safe_float(d.get("trailing_stop_level_pct")),
                "stored_loss_reflection": str(d.get("loss_reflection") or "").strip(),
                "exit_diagnostics": _safe_json_dict(d.get("exit_diagnostics_json")),
            })
        return out
    finally:
        conn.close()


def classify_loss_reflection(engine: str, trade: dict[str, Any]) -> tuple[str, str]:
    """Classify a losing/giveback trade into one of the 5 canonical buckets."""
    reason = str(trade.get("close_reason") or "").upper()
    pnl = float(trade.get("pnl_usd") or 0.0)
    roi = _safe_float(trade.get("roi_pct"))
    peak_roi = _safe_float(trade.get("peak_roi_pct"))
    trail_lvl = _safe_float(trade.get("trailing_stop_level_pct"))
    ent = _safe_float(trade.get("entry_price"))
    z_vwap = _safe_float(trade.get("z_vwap"))
    opened_hhmm = str(trade.get("opened_at_et") or "")
    dte = trade.get("dte_at_open")
    score = _safe_float(trade.get("score"))
    is_0dte = trade.get("is_0dte")
    struct = str(trade.get("structure_type") or "").upper()

    if any(k in reason for k in ("URGENT", "DATA_FAILURE", "BAD_QUOTE", "NO_QUOTE")):
        return "DATA_FAULT", f"行情/报价异常导致非正常退出（{reason}）"

    if (
        any(k in reason for k in ("TRAILING", "BREAKEVEN", "SPOT_PROFIT_STOP"))
        and pnl <= 0.0
    ):
        msg = (
            f"曾触及移动锁利（峰值 {peak_roi:+.1f}% / 锁利线 {trail_lvl or 0.0:+.1f}%），确认/回落延迟吐回至 {roi or 0.0:+.1f}%"
            if peak_roi is not None
            else f"锁利/保本线触发后仍净亏 ${pnl:.2f}"
        )
        return ("PROFIT_GIVEBACK", msg)

    if peak_roi is not None and peak_roi >= 10.0 and pnl <= 0.0:
        return (
            "PROFIT_GIVEBACK",
            f"盘中最高浮盈 +{peak_roi:.1f}% 未及时锁利，最终转亏（{reason or 'EXIT'}，ROI {roi or 0.0:+.1f}%）",
        )

    if any(k in reason for k in ("INITIAL_STOP", "HARD_STOP", "SPOT_STOP", "RATCHET_SOFT_STOP", "LOSS_LIMIT")):
        if engine == "spx_vertical":
            debit = _safe_float(trade.get("exit_price"))
            diag = trade.get("exit_diagnostics") if isinstance(trade.get("exit_diagnostics"), dict) else {}
            if "LOSS_LIMIT" in reason:
                thresh = _safe_float(diag.get("loss_threshold"))
                if ent is None or ent <= 0 or debit is None:
                    return (
                        "UNVERIFIED",
                        f"待核实：缺少完整信用/平仓借方记录，无法判定是否穿仓滑移（{reason}，净亏 ${pnl:.2f}）",
                    )
                if "LOSS_LIMIT_125_PER_CONTRACT" in reason:
                    # Executable-debit threshold (already includes slippage; do NOT add another +0.10)
                    base_thresh = thresh if thresh is not None else (ent + 1.25)
                    expected_debit = base_thresh
                    thresh_desc = f"固定损失上限信用阈值 {base_thresh:.2f}（含滑点）"
                else:
                    clean_thresh = thresh if thresh is not None else min(ent * 2.0, ent + 1.25)
                    expected_debit = clean_thresh + 0.10
                    thresh_desc = f"clean-mid 阈值 {clean_thresh:.2f} +0.10滑点={expected_debit:.2f}"
                excess = debit - expected_debit
                if excess >= max(0.35, 0.20 * ent):
                    return (
                        "EXECUTION_SLIPPAGE",
                        f"信用价差止损穿仓滑移（{thresh_desc}，实际平在 {debit:.2f}，净亏 ${pnl:.2f}）",
                    )
                return (
                    "DIRECTION_WRONG",
                    f"信用价差按规则止损退出（{thresh_desc}，实际平在 {debit:.2f}，属正常触发未超滑移容差）",
                )
            if roi is not None and roi <= -125.0 and ent is not None and debit is not None:
                return (
                    "EXECUTION_SLIPPAGE",
                    f"信用价差止损超预期滑移（Credit {ent:.2f} / Debit {debit:.2f}，净亏 ${pnl:.2f}）",
                )
        else:
            if roi is not None and roi <= -25.0:
                return (
                    "EXECUTION_SLIPPAGE",
                    f"买方止损穿仓滑移（预期约 -20%~-22%，实际平在 {roi:+.1f}%，净亏 ${pnl:.2f}）",
                )

    if "STAGNATION" in reason or "DEAD_MOMENTUM" in reason:
        return (
            "BAD_REGIME_ENTRY",
            f"入场后行情钝化/无跟进（{reason}），属于震荡或低动能环境入场",
        )

    if engine == "pulse_t3":
        if z_vwap is not None and abs(z_vwap) > 1.0:
            return (
                "BAD_REGIME_ENTRY",
                f"偏离 VWAP 过远（z_vwap={z_vwap:+.2f}σ）逆势摸顶或追涨杀跌",
            )
        if ent is not None and ent >= 20.0:
            return (
                "BAD_REGIME_ENTRY",
                f"早盘高权利金/高 IV 合约（Ask ${ent:.2f} >= $20）导致单笔敞口过高",
            )
    elif engine == "flow":
        if opened_hhmm and "09:30" <= opened_hhmm <= "09:44":
            return (
                "BAD_REGIME_ENTRY",
                f"开盘 {opened_hhmm} ET 噪音窗口扫单抢跑，未等 09:45 后稳定大单",
            )
        if dte is not None and int(dte) <= 2:
            return (
                "BAD_REGIME_ENTRY",
                f"极短到期 0-2 DTE（dte={int(dte)}）Theta 衰减过快",
            )
    elif engine == "gex_buyer":
        if struct == "SHORT_GAMMA_VACUUM_SQUEEZE" or (score is not None and score < 80.0) or is_0dte == 1:
            return (
                "BAD_REGIME_ENTRY",
                f"低质量买方环境（struct={struct or 'N/A'}, score={score or 0:.0f}, 0dte={is_0dte}）",
            )

    return "DIRECTION_WRONG", f"常规规则止损/失效（{reason or 'CLOSED'}），属信号方向判断偏差样本"


def _health_window(pnls):
    n = len(pnls)
    gain = round(sum(x for x in pnls if x > 0), 2)
    loss = round(-sum(x for x in pnls if x < 0), 2)
    pf = gain / loss if loss else (math.inf if gain else None)
    wr = sum(x > 0 for x in pnls) / n if n else 0
    return pf, wr


def _window_status(pnls, right_skew):
    if len(pnls) < 5:
        return "INSUFFICIENT"
    pf, wr = _health_window(pnls)
    if pf is not None and pf < .60:
        return "RED"
    if (pf is not None and pf < .85) or (not right_skew and wr < .35):
        return "WATCH"
    return "OBSERVE"


def _health_alert(trades, *, right_skew=False):
    """Chronological replay. A recovery needs new outcomes after the warning."""
    history = []
    alert = None
    start = None
    recovered = None
    for trade in trades:
        history.append(trade["pnl_usd"])
        current = _window_status(history[-10:], right_skew)
        if ((current == "RED" and alert != "RED")
                or (current == "WATCH" and alert is None)):
            alert = current
            start = len(history)
            recovered = None
        elif alert and len(history) - start >= 8:
            post_pf, post_wr = _health_window(history[max(start, len(history) - 10):])
            if post_pf is not None and post_pf >= 1.30 and post_wr >= 0.52:
                recovered = trade["closed_at"]
                alert, start = None, None
    pf, wr = _health_window(history[-10:])
    return {"status": alert or ("INSUFFICIENT" if len(history) < 5 else
                               "RECOVERY_OBSERVED" if recovered else "OBSERVE"),
            "window_status": _window_status(history[-10:], right_skew),
            "n": min(10, len(history)), "win_rate_pct": round(100 * wr, 2) if history else None,
            "pf": round(pf, 4) if pf is not None and math.isfinite(pf) else None,
            "no_losses_with_gains": pf == math.inf,
            "alert_at": trades[start - 1]["closed_at"] if start else None,
            "new_since_alert": len(history) - start if start else 0,
            "recovered_at": recovered}


def shadow_health(trades, decision_at):
    if decision_at.tzinfo is None:
        raise ValueError("health check requires a timezone")
    cutoff = decision_at.astimezone(timezone.utc) - timedelta(minutes=5)
    eligible = []
    for t in trades:
        at = seg.parse_ts_tz_strict(t["closed_at"]).astimezone(timezone.utc)
        if (at <= cutoff and t.get("health_pnl_verified", True)
                and t.get("ledger", "MAIN") == "MAIN" and math.isfinite(t["pnl_usd"])):
            eligible.append((at, t))
    groups = defaultdict(list)
    groups["ALL"] = []
    for _, trade in sorted(eligible, key=lambda pair: (pair[0], pair[1]["trade_id"])):
        groups["ALL"].append(trade)
        direction = trade.get("direction") or "UNKNOWN"
        family = trade.get("structure_type") or trade["engine"]
        groups[f"{family}/{direction}"].append(trade)
    return {"advisory_only": True, "cutoff_utc": cutoff.isoformat(),
            "groups": {name: _health_alert(items) for name, items in groups.items()}}


def compute_engine_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute Expectancy (E), Profit Factor, MFE leakage, and loss buckets."""
    n = len(trades)
    if n == 0:
        return {
            "count": 0,
            "wins": 0,
            "losses": 0,
            "win_rate_pct": 0.0,
            "total_pnl_usd": 0.0,
            "total_fees_usd": 0.0,
            "avg_win_usd": 0.0,
            "avg_loss_usd": 0.0,
            "payoff_ratio": 0.0,
            "expectancy_usd": 0.0,
            "profit_factor": 0.0,
            "giveback_losses": 0,
            "distinct_days": 0,
            "loss_buckets": {},
        }

    wins = [t for t in trades if float(t.get("pnl_usd") or 0.0) > 0.0]
    losses = [t for t in trades if float(t.get("pnl_usd") or 0.0) <= 0.0]
    tot_pnl = round(sum(float(t.get("pnl_usd") or 0.0) for t in trades), 2)
    tot_fees = round(sum(float(t.get("fees_usd") or 0.0) for t in trades), 2)
    gross_w = sum(float(t.get("pnl_usd") or 0.0) for t in wins)
    gross_l = abs(sum(float(t.get("pnl_usd") or 0.0) for t in losses))
    avg_w = (gross_w / len(wins)) if wins else 0.0
    avg_l = (gross_l / len(losses)) if losses else 0.0
    p_win = len(wins) / n
    expectancy = p_win * avg_w - (1.0 - p_win) * avg_l
    pf = (gross_w / gross_l) if gross_l > 0 else (99.9 if gross_w > 0 else 0.0)
    payoff = (avg_w / avg_l) if avg_l > 0 else (99.9 if avg_w > 0 else 0.0)

    bucket_counts: Counter[str] = Counter()
    bucket_days: dict[str, set[str]] = defaultdict(set)
    bucket_pnl: dict[str, float] = defaultdict(float)
    unverified_cnt = 0
    unverified_days: set[str] = set()
    unverified_pnl = 0.0
    givebacks = 0
    for t in losses:
        bkt, _ = classify_loss_reflection(str(t.get("engine") or ""), t)
        d_str = str(t.get("closed_date_et") or t.get("session_date_et") or "")
        pnl_v = float(t.get("pnl_usd") or 0.0)
        if bkt == "UNVERIFIED":
            unverified_cnt += 1
            if d_str:
                unverified_days.add(d_str)
            unverified_pnl += pnl_v
        else:
            bucket_counts[bkt] += 1
            bucket_days[bkt].add(d_str)
            bucket_pnl[bkt] += pnl_v
        pk = _safe_float(t.get("peak_roi_pct"))
        if pk is not None and pk >= 10.0:
            givebacks += 1

    loss_buckets = {
        bkt: {
            "count": cnt,
            "distinct_days": len(bucket_days[bkt]),
            "total_pnl_usd": round(bucket_pnl[bkt], 2),
        }
        for bkt, cnt in bucket_counts.most_common()
    }
    return {
        "count": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(p_win * 100.0, 2),
        "total_pnl_usd": tot_pnl,
        "total_fees_usd": tot_fees,
        "avg_win_usd": round(avg_w, 2),
        "avg_loss_usd": round(-avg_l, 2) if losses else 0.0,
        "payoff_ratio": round(payoff, 2),
        "expectancy_usd": round(expectancy, 2),
        "profit_factor": round(pf, 2),
        "giveback_losses": givebacks,
        "distinct_days": len({str(t.get("closed_date_et") or t.get("session_date_et") or "") for t in trades if (t.get("closed_date_et") or t.get("session_date_et"))}),
        "loss_buckets": loss_buckets,
        "unverified_losses": {
            "count": unverified_cnt,
            "distinct_days": len(unverified_days),
            "total_pnl_usd": round(unverified_pnl, 2),
        },
    }


def _load_distilled_day(hub_dir: Path, date_et: str) -> dict[str, Any] | None:
    p = hub_dir / "distilled" / f"{date_et}.json"
    if not p.exists():
        return None
    try:
        obj = json.loads(p.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def _contains_token(text: str, phrases: tuple[str, ...]) -> bool:
    for p in phrases:
        if p.isascii() and p.replace("-", "").replace(" ", "").isalnum():
            if re.search(rf"(?<![a-z0-9]){re.escape(p)}(?![a-z0-9])", text):
                return True
        elif p in text:
            return True
    return False


def _extract_kp_et_hhmm(kp: dict[str, Any]) -> str:
    direct = str(kp.get("et_hhmm") or "").strip()
    if re.fullmatch(r"\d{2}:\d{2}", direct):
        return direct
    times: list[str] = []
    for rq in kp.get("raw_quotes") or []:
        if isinstance(rq, dict):
            hh = str(rq.get("et_hhmm") or "").strip()
            if re.fullmatch(r"\d{2}:\d{2}", hh):
                times.append(hh)
    return min(times) if times else ""


def _kp_has_verified_image(kp: dict[str, Any], hub_dir: Path | None) -> bool:
    imgs: list[str] = []
    for key in ("local_images", "evidence_images"):
        raw = kp.get(key)
        if isinstance(raw, list):
            imgs.extend(str(x).strip() for x in raw if str(x).strip())
    if not imgs or hub_dir is None:
        return False
    for rel in imgs:
        if jd.resolve_safe_image_path(hub_dir, rel) is not None:
            return True
    return False


def _match_root_cause_reasons(text_lower: str, bucket: str, opened_hhmm: str) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    root_matched = False
    if bucket == "BAD_REGIME_ENTRY" and _contains_token(
        text_lower, ("vwap", "均值回归", "12:00", "破前高", "接飞刀", "put-ask", "高iv", "高波动", "箱体震荡")
    ):
        reasons.append("Junkman 当日提示过入场环境/反例约束")
        root_matched = True
    elif bucket == "PROFIT_GIVEBACK" and _contains_token(
        text_lower, ("锁利", "回吐", "保本", "移动止盈", "止盈", "反抽", "trailing")
    ):
        reasons.append("Junkman 当日强调快速锁利/拒回立刻离场")
        root_matched = True
    elif bucket == "EXECUTION_SLIPPAGE" and _contains_token(
        text_lower, ("流动性", "点差", "滑点", "假突破")
    ):
        reasons.append("Junkman 当日提示点差/流动性滑点风险")
        root_matched = True
    elif bucket == "DIRECTION_WRONG" and _contains_token(
        text_lower, ("gamma flip", "king strike", "gex", "大紫", "破位回收", "假跌破")
    ):
        reasons.append("Junkman 当日分析结构位/方向关键阈值")
        root_matched = True

    if opened_hhmm >= "11:45" and _contains_token(text_lower, ("12:00", "12点", "午盘分水岭", "未破前高", "破前高")):
        reasons.append("午盘时段契合 12:00 ET 破前高分水岭")
    return root_matched, reasons


_ISO_HAS_SECONDS_RE = re.compile(r"[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:?\d{2})$")


def _parse_et_datetime_and_precision(
    *,
    iso_raw: Any = None,
    date_et: str = "",
    hhmm_raw: Any = None,
) -> tuple[datetime | None, bool]:
    s_iso = str(iso_raw or "").strip()
    if s_iso:
        try:
            dt = seg.parse_ts_tz_strict(s_iso).astimezone(ET)
            has_seconds = bool(_ISO_HAS_SECONDS_RE.search(s_iso))
            return dt, has_seconds
        except ValueError:
            pass
    d_str = str(date_et or "").strip()
    hh = str(hhmm_raw or "").strip()
    if re.fullmatch(r"20\d{2}-\d{2}-\d{2}", d_str) and re.fullmatch(r"\d{2}:\d{2}", hh):
        try:
            dt = datetime.fromisoformat(f"{d_str}T{hh}:00").replace(tzinfo=ET)
            return dt, False
        except ValueError:
            pass
    return None, False


def _extract_kp_evidence_dt(
    kp: dict[str, Any],
    *,
    day_date_et: str,
    bucket: str,
    opened_hhmm: str,
) -> tuple[datetime | None, bool, str, list[dict[str, Any]], bool]:
    raw_quotes = kp.get("raw_quotes") or []
    matching_dts: list[tuple[datetime, bool]] = []
    matching_quotes: list[dict[str, Any]] = []
    all_dts: list[tuple[datetime, bool]] = []
    matched_missing_ts = False
    any_missing_ts = False
    for rq in raw_quotes:
        if not isinstance(rq, dict):
            continue
        q_dt, q_submin = _parse_et_datetime_and_precision(
            iso_raw=rq.get("timestamp") or rq.get("created_at") or rq.get("ts"),
            date_et=str(rq.get("date_et") or day_date_et),
            hhmm_raw=rq.get("et_hhmm"),
        )
        q_text = str(rq.get("text") or "").lower()
        q_matched = False
        if q_text:
            q_matched, _ = _match_root_cause_reasons(q_text, bucket, opened_hhmm)
        if q_matched:
            matching_quotes.append(rq)
        if q_dt is not None:
            all_dts.append((q_dt, q_submin))
            if q_matched:
                matching_dts.append((q_dt, q_submin))
        else:
            any_missing_ts = True
            if q_matched:
                matched_missing_ts = True

    if matching_quotes:
        if matched_missing_ts or not matching_dts:
            return None, False, "", matching_quotes, any_missing_ts
        chosen_dt, chosen_submin = min(matching_dts, key=lambda x: x[0])
        return chosen_dt, chosen_submin, chosen_dt.strftime("%H:%M"), matching_quotes, any_missing_ts
    if raw_quotes:
        if any_missing_ts or not all_dts:
            return None, False, "", matching_quotes, True
        chosen_dt, chosen_submin = max(all_dts, key=lambda x: x[0])
        return chosen_dt, chosen_submin, chosen_dt.strftime("%H:%M"), matching_quotes, False

    direct_dt, direct_submin = _parse_et_datetime_and_precision(
        iso_raw=kp.get("timestamp") or kp.get("created_at"),
        date_et=str(kp.get("date_et") or day_date_et),
        hhmm_raw=_extract_kp_et_hhmm(kp),
    )
    return direct_dt, direct_submin, (direct_dt.strftime("%H:%M") if direct_dt is not None else ""), matching_quotes, False


def _compare_et_instants(
    kp_dt: datetime | None,
    kp_submin: bool,
    trade_dt: datetime | None,
    trade_submin: bool,
) -> str:
    if kp_dt is None or trade_dt is None:
        return "UNKNOWN_TIME"
    same_min = (
        kp_dt.year == trade_dt.year
        and kp_dt.month == trade_dt.month
        and kp_dt.day == trade_dt.day
        and kp_dt.hour == trade_dt.hour
        and kp_dt.minute == trade_dt.minute
    )
    if same_min and not (kp_submin and trade_submin):
        return "UNKNOWN_TIME"
    if kp_dt < trade_dt:
        return "PRE_TRADE"
    if kp_dt > trade_dt:
        return "POST_TRADE"
    return "UNKNOWN_TIME"


def _kp_has_verified_pretrade_image(
    kp: dict[str, Any],
    hub_dir: Path | None,
    *,
    day_date_et: str,
    trade_open_dt: datetime | None,
    trade_submin: bool,
    timing_rel: str,
    matching_quotes: list[dict[str, Any]],
) -> bool:
    if hub_dir is None or timing_rel != "PRE_TRADE":
        return False
    # Check per-quote attached images bound directly to pre-trade matching quotes
    has_any_quote_imgs = False
    for q in matching_quotes:
        q_imgs = [str(x).strip() for x in (q.get("local_images") or []) if str(x).strip()]
        if not q_imgs:
            continue
        has_any_quote_imgs = True
        q_dt, q_sub = _parse_et_datetime_and_precision(
            iso_raw=q.get("timestamp") or q.get("created_at") or q.get("ts"),
            date_et=str(q.get("date_et") or day_date_et),
            hhmm_raw=q.get("et_hhmm"),
        )
        if _compare_et_instants(q_dt, q_sub, trade_open_dt, trade_submin) != "PRE_TRADE":
            continue
        for rel in q_imgs:
            if jd.resolve_safe_image_path(hub_dir, rel) is not None:
                return True
    if has_any_quote_imgs:
        return False
    # Otherwise KP-level images only count if ALL quotes in this KP are pre-trade
    raw_quotes = kp.get("raw_quotes") or []
    for rq in raw_quotes:
        if not isinstance(rq, dict):
            continue
        q_dt, q_sub = _parse_et_datetime_and_precision(
            iso_raw=rq.get("timestamp") or rq.get("created_at") or rq.get("ts"),
            date_et=str(rq.get("date_et") or day_date_et),
            hhmm_raw=rq.get("et_hhmm"),
        )
        if _compare_et_instants(q_dt, q_sub, trade_open_dt, trade_submin) != "PRE_TRADE":
            return False
    return _kp_has_verified_image(kp, hub_dir)


def cross_match_junkman(
    day_distilled: dict[str, Any] | None,
    day_reflections: list[dict[str, Any]],
    *,
    hub_dir: Path | str | None = None,
) -> list[dict[str, Any]]:
    """Cross-reference day's losing trades against Junkman's same-day distilled rules."""
    if not day_distilled or not day_reflections:
        return []
    kps = day_distilled.get("knowledge_points") or []
    day_date_et = str(day_distilled.get("date_et") or "").strip()
    hub_p = Path(hub_dir) if hub_dir is not None else None
    matches: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str, str]] = set()
    for tr in day_reflections:
        tk = str(tr.get("ticker") or "").upper()
        bucket = str(tr.get("loss_bucket") or "")
        hhmm = str(tr.get("opened_at_et") or "")
        trade_open_dt, trade_submin = _parse_et_datetime_and_precision(
            iso_raw=tr.get("opened_at"),
            date_et=str(tr.get("session_date_et") or day_date_et),
            hhmm_raw=hhmm,
        )
        for kp in kps:
            if not isinstance(kp, dict):
                continue
            kp_tks = {str(x).upper() for x in (kp.get("tickers") or [])}
            kp_text = " ".join([
                str(kp.get("title") or ""),
                str(kp.get("summary") or ""),
                str(kp.get("invalidation") or ""),
                str(kp.get("when_to_use") or ""),
            ]).lower()
            reasons: list[str] = []
            ticker_matched = bool(tk and (tk in kp_tks or (tk == "SPX" and ("SPXW" in kp_tks or "ES" in kp_tks))))
            if ticker_matched:
                reasons.append(f"同标的 {tk}")

            root_matched, root_reasons = _match_root_cause_reasons(kp_text, bucket, hhmm)
            reasons.extend(root_reasons)

            kp_dt, kp_submin, kp_hhmm, matching_quotes, _ = _extract_kp_evidence_dt(
                kp,
                day_date_et=day_date_et,
                bucket=bucket,
                opened_hhmm=hhmm,
            )
            timing_rel = _compare_et_instants(kp_dt, kp_submin, trade_open_dt, trade_submin)
            kp_has_images = _kp_has_verified_pretrade_image(
                kp,
                hub_p,
                day_date_et=day_date_et,
                trade_open_dt=trade_open_dt,
                trade_submin=trade_submin,
                timing_rel=timing_rel,
                matching_quotes=matching_quotes,
            )
            if ticker_matched and root_matched and len(reasons) >= 2:
                pair = (
                    str(tr.get("engine") or ""),
                    str(tr.get("trade_id") or ""),
                    str(kp.get("id") or kp.get("title") or ""),
                )
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)
                matches.append({
                    "engine": tr.get("engine"),
                    "trade_id": tr.get("trade_id"),
                    "ticker": tk,
                    "opened_at_et": hhmm,
                    "kp_et_hhmm": kp_hhmm,
                    "timing_relation": timing_rel,
                    "pnl_usd": tr.get("pnl_usd"),
                    "loss_bucket": bucket,
                    "kp_id": str(kp.get("id") or ""),
                    "kp_title": str(kp.get("title") or ""),
                    "match_reasons": reasons,
                    "has_image_evidence": kp_has_images,
                })
    return matches[:12]


_BUCKET_PROPOSAL_TEMPLATES: dict[tuple[str, str], dict[str, str]] = {
    ("pulse_t3", "PROFIT_GIVEBACK"): {
        "target_file": "gex_buyer_strategy.py / pulse_t3_paper.py",
        "title": "Pulse 移动锁利回吐治理（已部署 1-tick + 15s WS 盯市，持续观察）",
        "hypothesis": "追踪止损 2-tick 确认 + 60s 轮询将盈利单拖成亏损；1-tick 锁利与 15s 盯市可提升 MFE 留存率。",
        "suggested_change": "维持 trailing_stop_confirm_ticks=1 与 15s WS 优先盯市，观察 5-10 个交易日是否将 PROFIT_GIVEBACK 降至 <= 1 笔。",
    },
    ("pulse_t3", "BAD_REGIME_ENTRY"): {
        "target_file": "pulse_t3_paper.py",
        "title": "Pulse T3+ 偏离 VWAP 与高权利金逆风区间门控（|z_vwap|<=1.0 & Ask<=$20）",
        "hypothesis": "远离 VWAP 追涨/摸顶及早盘 >= $20 贵合约为主要负期望来源，限制在 VWAP 附近与中等权利金可显著改善单笔期望。",
        "suggested_change": "保持 MAX_ENTRY_ABS_Z_VWAP=1.0 与 MAX_ENTRY_OPTION_ASK_USD=20.0，配合 Ep.4 回踩确认观察效果。",
    },
    ("pulse_t3", "EXECUTION_SLIPPAGE"): {
        "target_file": "spx_pulse_desk.py / pulse_t3_paper.py",
        "title": "Pulse 硬止损穿仓压缩（WS 15s 报价优先与点差风控）",
        "hypothesis": "60s REST 轮询延误触发导致 -22% 硬止损常滑穿至 -30%~-57%；15s WS 盯市可将滑移压缩至可控范围。",
        "suggested_change": "检查 15s WS 优先盯市上线后的 EXECUTION_SLIPPAGE 占比，若仍穿仓则考虑点位 ATR/时间动态收紧。",
    },
    ("spx_vertical", "BAD_REGIME_ENTRY"): {
        "target_file": "spx_vertical.py / market_monitor.py",
        "title": "SPX 垂直价差 12:00 ET 破前高分水岭与 1.25×ATR 安全缓冲校验",
        "hypothesis": "在午盘未能延续破前高或结构缓冲不足 1.25×ATR 时开垂直价差容易被反抽洗盘扫损。",
        "suggested_change": "对比 1.25×ATR 选腿与 0.50×ATR 失效缓冲上线后的 SPX 期望曲线，积累 15+ 交易日后过 strategy_eval_gate.py。",
    },
    ("gex_buyer", "BAD_REGIME_ENTRY"): {
        "target_file": "gex_buyer_strategy.py",
        "title": "GEX 买方聚焦 score>=80 与 1DTE+（限制低胜率个股 0DTE 与真空挤压）",
        "hypothesis": "累计账本中个股 0DTE 胜率仅 30%、score<80 胜率 37.5%、VACUUM_SQUEEZE 仅 16.7%，而 1DTE+ 达 60%。",
        "suggested_change": "待用户确认后回测 min_score=80 与屏蔽个股 0DTE VACUUM_SQUEEZE，需过 strategy_eval_gate.py。",
    },
    ("flow", "BAD_REGIME_ENTRY"): {
        "target_file": "flow_strategy.py / flow_monitor.py",
        "title": "Flow 大单增加 09:45 ET 开盘冷静期、开仓节流与 15-45 DTE 权重倾斜",
        "hypothesis": "09:35-09:39 数分钟打满 5 个名额吃进大量隔夜噪音单，屏蔽开盘 15 分钟并限制 0-2 DTE 可提升主账本期望。",
        "suggested_change": "增加 09:45 ET 开盘冷静期与每 30 分钟开仓节流，并对 +25%/+35% 中段增加保本锁利（需用户审批）。",
    },
    ("flow", "PROFIT_GIVEBACK"): {
        "target_file": "flow_strategy.py",
        "title": "Flow 大单增加中段移动保本阶梯（+25% 锁本/+35% 锁 +15%）",
        "hypothesis": "主账本 16 笔峰值 +15%~+50% 的持仓因必须到 +50% 才武装追踪止盈，平均吐回至 +3% 甚至倒亏。",
        "suggested_change": "降低移动锁利启动阈值（+25% 提至保本），并过样本外检查。",
    },
}


def generate_auto_rsi_proposals(
    date_et: str,
    engine_reports: dict[str, Any],
    cross_matches: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Generate CANDIDATE/HYPOTHESIS RSI proposals only when multi-day repetition counts are met."""
    out: list[dict[str, Any]] = []
    matches_by_key: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for m in cross_matches:
        matches_by_key[(str(m.get("engine") or ""), str(m.get("loss_bucket") or ""))].append(m)

    for eng, rep in engine_reports.items():
        cum = rep.get("cumulative") or {}
        loss_buckets = cum.get("loss_buckets") or {}
        for bkt, info in loss_buckets.items():
            cnt = int(info.get("count") or 0)
            days = int(info.get("distinct_days") or 0)
            # Repetition screen only (true OOS promotion requires strategy_eval_gate walk-forward proof)
            if not ((cnt >= 3 and days >= 2) or cnt >= 5):
                continue
            bkt_matches = matches_by_key.get((eng, bkt), [])
            pre_matches = [m for m in bkt_matches if m.get("timing_relation") == "PRE_TRADE"]
            post_matches = [m for m in bkt_matches if m.get("timing_relation") != "PRE_TRADE"]
            match_notes = [f"{m.get('kp_title')}({m.get('opened_at_et')})" for m in pre_matches]
            has_img = any(bool(m.get("has_image_evidence")) for m in pre_matches)
            tpl = _BUCKET_PROPOSAL_TEMPLATES.get((eng, bkt))
            if tpl is None:
                title = f"{rep.get('label', eng)} 重复根因 {bkt} 治理"
                target_file = f"{eng}.py"
                hypothesis = (
                    f"{bkt} 已在 {days} 个交易日累计发生 {cnt} 笔，合计影响 ${float(info.get('total_pnl_usd') or 0.0):+.2f}。"
                )
                suggested = "收集结构与盘口特征样本并构造对比回放后，通过 strategy_eval_gate.py Walk-Forward OOS 验证再改动。"
            else:
                title = tpl["title"]
                target_file = tpl["target_file"]
                hypothesis = tpl["hypothesis"] + f"（实测累计 {cnt} 笔 / 跨 {days} 日，净影响 ${float(info.get('total_pnl_usd') or 0.0):+.2f}）"
                suggested = tpl["suggested_change"]

            if match_notes:
                suggested += f" 事前 Junkman 交叉印证：{'; '.join(match_notes[:2])}。"
            elif post_matches:
                suggested += f" 事后复盘参考：{post_matches[0].get('kp_title')}。"

            if has_img:
                ev_tier = "图文已确认"
            elif pre_matches:
                ev_tier = "文字证据"
            else:
                ev_tier = "研究假设"

            out.append({
                "id": f"rsi-auto-{eng}-{bkt.lower()}-v1",
                "root_cause_key": f"{eng}:{bkt}",
                "date_et": date_et,
                "as_of_date_et": date_et,
                "engine": eng.upper(),
                "target_file": target_file,
                "title": title,
                "coverage": "PARAM_TUNE" if bkt in ("BAD_REGIME_ENTRY", "PROFIT_GIVEBACK") else "NEW_GAP",
                "status": "CANDIDATE",
                "lifecycle_stage": "HYPOTHESIS",
                "evidence_tier": ev_tier,
                "hypothesis": hypothesis,
                "suggested_change": suggested,
                "verification_plan": "运行本地账本回测与 strategy_eval_gate.py（交易日粒度 DSR + Walk-Forward 样本外 + 压力滑点），确认正期望后由人工批准升级。",
                "source": "daily_rsi_review",
                "stats": {"count": cnt, "distinct_days": days, "total_pnl_usd": info.get("total_pnl_usd")},
            })
    return out


def _render_markdown_report(report: dict[str, Any]) -> str:
    date_et = report["date_et"]
    lines: list[str] = [
        f"# 每日闭环 RSI 复盘报告 · {date_et}",
        "",
        f"> 生成时间：{report['generated_at']} ｜ 严格只读离线归因（0 API 消耗 · 不下券商单）",
        "",
        "## 一、四引擎期望全景（Expectancy First）",
        "",
        "| 引擎 | 当日笔数 / 胜率 / 净盈亏 | 当日期望 E | 累计笔数 / 胜率 / 净盈亏 | 累计期望 E | 盈亏因子 PF | 样本天数 | Gate 状态 |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for eng in ("spx_vertical", "pulse_t3", "gex_buyer", "flow"):
        er = report["engines"][eng]
        d = er["daily"]
        c = er["cumulative"]
        gate = er.get("eval_gate") or {}
        gate_str = f"{gate.get('status', 'INSUFFICIENT_SAMPLE')}"
        lines.append(
            f"| {er['label']} | {d['count']} / {d['win_rate_pct']:.1f}% / ${d['total_pnl_usd']:+.2f} | "
            f"${d['expectancy_usd']:+.2f} | {c['count']} / {c['win_rate_pct']:.1f}% / ${c['total_pnl_usd']:+.2f} | "
            f"${c['expectancy_usd']:+.2f} | {c['profit_factor']:.2f} | {c['distinct_days']}d | {gate_str} |"
        )

    lines.extend(["", "### 影子账本近 10 笔健康观察", "",
                  "扣费后统计，延迟 5 分钟。历史告警需至少 8 笔新样本、PF ≥ 1.30 且胜率 ≥ 52% 才解除。仅供复核。", "",
                  "| 引擎及分组 | 近期 | 持续告警或恢复 | 笔数 | PF | 胜率 | 告警后新样本 |",
                  "|---|---|---|---:|---:|---:|---:|"])
    for er in report["engines"].values():
        for group, h in er.get("shadow_health", {}).get("groups", {}).items():
            if group != "ALL" and h["n"] < 5:
                continue
            pf = "∞" if h["no_losses_with_gains"] else (h["pf"] if h["pf"] is not None else "—")
            wr = f"{h['win_rate_pct']}%" if h["n"] else "—"
            alert = h["status"] if h["alert_at"] or h["recovered_at"] else "—"
            lines.append(f"| {er['label']} / {group} | {h['window_status']} | {alert} | {h['n']} | "
                         f"{pf} | {wr} | {h['new_since_alert']} |")

    lines.extend(["", "## 二、当日亏损 / 回吐 `loss_reflection` 根因拆解", ""])
    refs = report.get("daily_loss_reflections") or []
    if not refs:
        lines.append("- 当日无已平仓亏损单。")
    else:
        for r in refs:
            pk = f"{r['peak_roi_pct']:+.1f}%" if r.get("peak_roi_pct") is not None else "N/A"
            roi = f"{r['roi_pct']:+.1f}%" if r.get("roi_pct") is not None else "N/A"
            lines.append(
                f"- **[{r['loss_bucket']}]** `{r['engine']}` `{r['ticker']}` ({r['opened_at_et']}→{r['closed_at_et']} ET) "
                f"PnL `${r['pnl_usd']:+.2f}` (ROI `{roi}`, Peak `{pk}`, `{r['close_reason']}`): {r['reflection']}"
            )

    lines.extend(["", "## 三、当日 Junkman 发言/截图交叉印证", ""])
    matches = report.get("junkman_cross_matches") or []
    if not matches:
        dist = report.get("junkman_day_summary")
        if dist:
            lines.append(f"- 当日 Junkman 摘要：{dist}")
            lines.append("- 未命中需要告警的结构反例重合。")
        else:
            lines.append("- 当日暂无已蒸馏 Junkman 记录（`knowledge_hub/distilled/` 未找到当日 JSON）。")
    else:
        for m in matches:
            lines.append(
                f"- `{m['engine']}` `{m['ticker']}` `{m['opened_at_et']} ET` (`${m['pnl_usd']:+.2f}`, `{m['loss_bucket']}`) "
                f"↔ **{m['kp_title']}**（{'；'.join(m['match_reasons'])}）"
            )

    lines.extend(["", "## 四、自动 RSI 候选假设提案（待 Walk-Forward 样本外验证）", ""])
    props = report.get("auto_proposals") or []
    if not props:
        lines.append("- 本日无新增或达标候选假设（初筛门禁要求同类根因累计 `>=3 笔且跨 >=2 日` 或 `>=5 笔`，正式晋级仍需通过 Walk-Forward 样本外验证）。")
    else:
        for p in props:
            lines.append(f"- **`{p['id']}`** [`{p['engine']}`] {p['title']} → `{p['target_file']}`")
            lines.append(f"  - 假设：{p['hypothesis']}")
            lines.append(f"  - 建议：{p['suggested_change']}")
    lines.append("")
    if report.get("flow_entry_abcd"):
        lines.extend(["## 五、Flow 开仓时间与 DTE 配对实验", "", report["flow_entry_abcd"]["markdown"]])

    if report.get("strategy_lab"):
        lines.extend(["## 策略研究", "", report["strategy_lab"]["markdown"], ""])
    if report.get("s_tier"):
        lines.extend(["## 六、GEX 入场与止损、Flow 方向、Pulse 锁利", "", report["s_tier"]["markdown"]])
    if report.get("flow_spread"):
        lines.extend(["", "## 七、Flow 价差、结构与资金对照", "", report["flow_spread"]["markdown"]])
    if report.get("flow_contour"):
        lines.extend(["", "## 八、Flow Contour Stage 1 离线对照", "", report["flow_contour"]["markdown"]])
    if report.get("flow_entry_quality"):
        lines.extend(["", "## 九、Flow 入场价差与 Put 市场方向", "", report["flow_entry_quality"]["markdown"]])
    return "\n".join(lines)


def run_daily_rsi_review(
    date_et: str | None = None,
    *,
    state_dir: Path | str = REPO_ROOT / "state",
    hub_dir: Path | str = REPO_ROOT / "knowledge_hub",
    merge_proposals: bool | None = None,
) -> dict[str, Any]:
    """Run full offline closed-loop daily RSI review for `date_et`."""
    today_et = datetime.now(ET).date().isoformat()
    target_date = date_et or today_et
    should_merge = (target_date == today_et) if merge_proposals is None else bool(merge_proposals)
    st_dir = Path(state_dir)
    hub = Path(hub_dir)
    engine_reports: dict[str, Any] = {}
    daily_reflections: list[dict[str, Any]] = []
    day_trades_total = 0
    health_at = min(datetime.now(ET), datetime.fromisoformat(target_date).replace(tzinfo=ET) + timedelta(days=1))

    for eng, (db_name, label) in ENGINE_DB_FILES.items():
        db_path = st_dir / db_name
        all_trades = load_detailed_closed_trades(eng, db_path, as_of_date_et=target_date)
        day_trades = [t for t in all_trades if t["closed_date_et"] == target_date]
        day_trades_total += len(day_trades)

        for t in day_trades:
            if float(t.get("pnl_usd") or 0.0) <= 0.0:
                bkt, refl = classify_loss_reflection(eng, t)
                daily_reflections.append({
                    **t,
                    "loss_bucket": bkt,
                    "reflection": refl,
                })

        try:
            seg_trades = seg.load_ledger_trades(eng, db_path=db_path, as_of_date_et=target_date)
            cap = float(seg.LEDGER_SPECS[eng]["capital_usd"])
            gate_out = seg.evaluate_promotion_gate(
                eng,
                seg_trades,
                capital_usd=cap,
                n_trials=seg.DEFAULT_PROMOTION_TRIALS,
            )
        except Exception as exc:
            gate_out = {"verdict": "ERROR", "error": str(exc)}

        verdict = str(gate_out.get("verdict") or gate_out.get("status") or "INSUFFICIENT_SAMPLE")
        engine_reports[eng] = {
            "label": label,
            "daily": compute_engine_metrics(day_trades),
            "cumulative": compute_engine_metrics(all_trades),
            "shadow_health": shadow_health(all_trades, health_at),
            "eval_gate": {
                "status": verdict,
                "promotion_ready": verdict == "PROMOTE_READY",
                "n_trials": (gate_out.get("daily_stats") or {}).get("n_trials", seg.DEFAULT_PROMOTION_TRIALS),
                "gates": gate_out.get("gates") or {},
            },
        }

    distilled = _load_distilled_day(hub, target_date)
    cross_matches = cross_match_junkman(distilled, daily_reflections, hub_dir=hub)
    auto_proposals = generate_auto_rsi_proposals(target_date, engine_reports, cross_matches)

    if should_merge and auto_proposals:
        jd.merge_rsi_proposals(hub, auto_proposals)

    report = {
        "date_et": target_date,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "day_trades_count": day_trades_total,
        "engines": engine_reports,
        "daily_loss_reflections": daily_reflections,
        "junkman_day_summary": (distilled or {}).get("one_line_summary", ""),
        "junkman_cross_matches": cross_matches,
        "auto_proposals": auto_proposals,
    }

    # Isolate this optional report from the existing daily review and proposal lifecycle.
    try:
        import flow_entry_review as entry

        experiment = entry.build_report(st_dir, target_date, now=health_at if target_date == today_et else None)
        compact = entry.summary(experiment)
        compact["markdown"] = entry.render_markdown(compact, brief=True)
        entry.write_report(experiment, hub)
        report["flow_entry_abcd"] = compact
    except Exception as exc:
        report["flow_entry_abcd"] = {
            "status": "UNAVAILABLE", "promotion_ready": False,
            "markdown": f"实验不可用（{type(exc).__name__}），本日无对照结论。",
        }

    try:
        import s_tier_review

        report["s_tier"] = s_tier_review.run(st_dir, hub, target_date)
    except Exception as exc:
        report["s_tier"] = {
            "status": "UNAVAILABLE", "promotion_ready": False,
            "markdown": f"S 级实验不可用（{type(exc).__name__}），本日无对照结论。",
        }

    try:
        import strategy_lab
        report["strategy_lab"] = strategy_lab.run(st_dir, hub, target_date)
    except Exception as exc:
        report["strategy_lab"] = dict(status="UNAVAILABLE", promotion_ready=False,
                                      markdown=f"策略研究不可用（{type(exc).__name__}）。")

    try:
        import flow_spread_review
        spread = flow_spread_review.build_report(st_dir, target_date, now=health_at)
        report["flow_spread"] = dict(spread, markdown=flow_spread_review.render(spread))
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, OverflowError) as exc:
        report["flow_spread"] = dict(status="UNAVAILABLE", promotion_ready=False,
                                     markdown=f"Flow 价差对照不可用（{type(exc).__name__}）。")

    # Only enrich the local review after proposal generation. Never publish or promote these arms.
    try:
        import flow_contour_review as contour
        observation = contour.build_report(st_dir, target_date, now=health_at, include_f1_shadow=True)
        json.dumps(observation, allow_nan=False)
        report["flow_contour"] = dict(observation, markdown=contour.render(observation))
    except Exception as exc:
        report["flow_contour"] = dict(status="UNAVAILABLE", promotion_ready=False,
                                      markdown=f"Contour 观察不可用（{type(exc).__name__}），本日无对照结论。")

    try:
        import flow_entry_quality as quality
        comparison = quality.build_report(st_dir, target_date, now=health_at)
        json.dumps(comparison, allow_nan=False)
        report["flow_entry_quality"] = dict(comparison, markdown=quality.render(comparison))
    except Exception as exc:
        report["flow_entry_quality"] = dict(status="UNAVAILABLE", promotion_ready=False,
            markdown=f"Flow 入场质量证据不可用（{type(exc).__name__}），本日无对照结论。")

    reviews_dir = hub / "rsi_reviews"
    reviews_dir.mkdir(parents=True, exist_ok=True)
    json_path = reviews_dir / f"{target_date}.json"
    md_path = reviews_dir / f"{target_date}.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(_render_markdown_report(report), encoding="utf-8")

    return {
        **report,
        "json_path": str(json_path),
        "md_path": str(md_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline daily RSI review & expectancy gate checker")
    parser.add_argument("--date", default="", help="US Eastern trading date YYYY-MM-DD (default: today ET)")
    parser.add_argument("--state-dir", default=str(REPO_ROOT / "state"), help="State SQLite directory")
    parser.add_argument("--hub-dir", default=str(REPO_ROOT / "knowledge_hub"), help="Knowledge hub directory")
    parser.add_argument("--no-merge", action="store_true", help="Do not merge auto proposals into rsi_proposals.json")
    parser.add_argument("--merge-proposals", action="store_true", help="Explicitly merge proposals even when replaying a historical date")
    args = parser.parse_args(argv)

    merge_arg: bool | None = False if args.no_merge else (True if args.merge_proposals else None)
    res = run_daily_rsi_review(
        args.date.strip() or None,
        state_dir=Path(args.state_dir).expanduser(),
        hub_dir=Path(args.hub_dir).expanduser(),
        merge_proposals=merge_arg,
    )
    print(json.dumps({
        "action": "daily_rsi_review",
        "date_et": res["date_et"],
        "day_trades_count": res["day_trades_count"],
        "loss_reflections": len(res["daily_loss_reflections"]),
        "cross_matches": len(res["junkman_cross_matches"]),
        "auto_proposals": len(res["auto_proposals"]),
        "md_path": res["md_path"],
        "json_path": res["json_path"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
