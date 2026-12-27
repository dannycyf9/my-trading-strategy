"""Read-only SQLite & research-archive adapters for the 4-engine daily trade review."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import gzip
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
from typing import Any, Iterator
from zoneinfo import ZoneInfo

from flow_strategy import FlowConfig, LEGACY_STRATEGY_VERSION, STRATEGY_VERSION, evaluate_flow_exit
import market_calendar as mcal

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

ENGINE_ORDER: tuple[str, ...] = ("spx_vertical", "gex_buyer", "pulse_t3", "flow")

ENGINE_SPECS: dict[str, dict[str, str]] = {
    "spx_vertical": {"db": "shadow_book.sqlite3", "label": "SPX 垂直价差", "ledger": "SHADOW"},
    "gex_buyer": {"db": "gex_buyer_book.sqlite3", "label": "GEX 买方", "ledger": "SHADOW"},
    "pulse_t3": {"db": "pulse_t3_book.sqlite3", "label": "Pulse T3", "ledger": "SHADOW"},
    "flow": {"db": "flow_book.sqlite3", "label": "Flow MAIN", "ledger": "MAIN"},
}

RECONCILIATION_TOLERANCE_USD = Decimal("0.01")


def parse_ts_strict(raw: Any) -> datetime | None:
    """Parse an explicit timezone-aware ISO-8601 timestamp into UTC, else None."""
    if not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s[:-1] + "+00:00" if s.endswith("Z") else s)
    except ValueError:
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        return None
    try:
        return dt.astimezone(UTC)
    except (OverflowError, OSError, ValueError):
        return None


def parse_et_day(raw: Any) -> str | None:
    """Return YYYY-MM-DD in America/New_York if `raw` is a tz-aware ISO timestamp."""
    dt = parse_ts_strict(raw)
    if dt is None:
        return None
    try:
        return dt.astimezone(ET).date().isoformat()
    except (OverflowError, OSError, ValueError):
        return None


def to_decimal(val: Any) -> Decimal | None:
    """Convert numeric input to finite Decimal; reject bool/NaN/Inf."""
    if val is None or isinstance(val, bool):
        return None
    try:
        if isinstance(val, float) and not math.isfinite(val):
            return None
        d = Decimal(str(val))
        return d if d.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def parse_strict_nonneg_int(val: Any) -> int | None:
    """Strictly parse a non-negative integer; reject bools, NaN/Inf, fractions & invalid strings."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val if val >= 0 else None
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            return None
        iv = int(val)
        return iv if iv >= 0 else None
    if isinstance(val, str):
        s = val.strip()
        if not s or not re.fullmatch(r"\d+", s):
            return None
        return int(s)
    return None


def round_cents(d: Decimal) -> Decimal:
    return d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def round_price(d: Decimal) -> Decimal:
    return d.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def fmt_et_hms(raw: Any) -> str | None:
    dt = parse_ts_strict(raw)
    return dt.astimezone(ET).strftime("%H:%M:%S") if dt is not None else None


def content_sha256(obj: Any) -> str:
    encoded = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def default_cutoff_for_session(session_date_et: str, *, allow_non_trading: bool = False) -> datetime:
    """Return NYSE close + 20 minutes in UTC for session `D` (16:20 regular / 13:20 early close)."""
    d = date.fromisoformat(session_date_et)
    if not allow_non_trading and not mcal.is_nyse_trading_day(d):
        raise ValueError(f"{session_date_et} is not an NYSE trading day")
    close_h, close_m = mcal.nyse_close_hm(d)
    close_et = datetime(d.year, d.month, d.day, close_h, close_m, tzinfo=ET)
    return (close_et + timedelta(minutes=20)).astimezone(UTC)


def resolve_scheduled_session(
    now_et: datetime | None = None,
    *,
    enabled_since: str | None = None,
    lookback_days: int = 7,
    completed_sessions: set[str] | None = None,
    blocked_sessions: set[str] | None = None,
) -> dict[str, Any]:
    """Resolve the target trading session `D` and cutoff for a scheduled run at `now_et`."""
    ref_et = (now_et or datetime.now(ET)).astimezone(ET)
    ref_utc = ref_et.astimezone(UTC)
    today = ref_et.date()
    min_date = date.fromisoformat(enabled_since) if enabled_since else None
    done_set = set(completed_sessions or ())
    blocked_set = set(blocked_sessions or ())

    if not mcal.is_nyse_trading_day(today):
        return {
            "status": "MARKET_CLOSED",
            "session_date_et": None,
            "cutoff_utc": None,
            "reason": "weekend or NYSE holiday",
        }

    today_cutoff = default_cutoff_for_session(today.isoformat())
    today_iso = today.isoformat()

    # Without explicit `enabled_since`, never catch up to prior days before activation.
    if min_date is None:
        if ref_utc >= today_cutoff:
            return {
                "status": "READY",
                "session_date_et": today_iso,
                "cutoff_utc": today_cutoff.isoformat(),
                "is_catchup": False,
                "blocked_prior_sessions": [],
                "reason": "eligible post-close window reached",
            }
        return {
            "status": "BEFORE_CUTOFF",
            "session_date_et": today_iso,
            "cutoff_utc": today_cutoff.isoformat(),
            "blocked_prior_sessions": [],
            "reason": "current ET time is before today's close + 20m cutoff",
        }

    start_day = max(min_date, today - timedelta(days=max(0, lookback_days)))
    ready_days: list[tuple[date, datetime]] = []
    cur = start_day
    while cur <= today:
        if mcal.is_nyse_trading_day(cur):
            c_cut = default_cutoff_for_session(cur.isoformat())
            if ref_utc >= c_cut:
                ready_days.append((cur, c_cut))
        cur += timedelta(days=1)

    blocked_prior = [d_obj.isoformat() for d_obj, _ in ready_days if d_obj < today and d_obj.isoformat() in blocked_set]

    # Priority 1: Today if post-close cutoff reached and today not already done or blocked.
    if today >= min_date and ref_utc >= today_cutoff and today_iso not in done_set and today_iso not in blocked_set:
        return {
            "status": "READY",
            "session_date_et": today_iso,
            "cutoff_utc": today_cutoff.isoformat(),
            "is_catchup": False,
            "blocked_prior_sessions": blocked_prior,
            "reason": "eligible post-close window reached",
        }

    # Priority 2: Retryable catch-up days (>= enabled_since) not done and not blocked.
    if completed_sessions is not None or blocked_sessions is not None:
        retryable_prior = [
            (d_obj, c_cut)
            for d_obj, c_cut in ready_days
            if d_obj < today and d_obj.isoformat() not in done_set and d_obj.isoformat() not in blocked_set
        ]
        if retryable_prior:
            cand, c_cut = retryable_prior[0]
            return {
                "status": "READY",
                "session_date_et": cand.isoformat(),
                "cutoff_utc": c_cut.isoformat(),
                "is_catchup": True,
                "blocked_prior_sessions": blocked_prior,
                "reason": "eligible post-close catch-up window reached",
            }
        # Priority 3: Today post-cutoff even if already completed or halted today (so caller returns ALREADY_SENT / today's halt cleanly).
        if today >= min_date and ref_utc >= today_cutoff:
            return {
                "status": "READY",
                "session_date_et": today_iso,
                "cutoff_utc": today_cutoff.isoformat(),
                "is_catchup": False,
                "blocked_prior_sessions": blocked_prior,
                "reason": "today's post-close window already processed",
            }
    elif ready_days:
        cand, c_cut = ready_days[-1]
        return {
            "status": "READY",
            "session_date_et": cand.isoformat(),
            "cutoff_utc": c_cut.isoformat(),
            "is_catchup": cand < today,
            "blocked_prior_sessions": blocked_prior,
            "reason": "eligible post-close window reached",
        }

    return {
        "status": "BEFORE_CUTOFF",
        "session_date_et": today_iso,
        "cutoff_utc": today_cutoff.isoformat(),
        "blocked_prior_sessions": blocked_prior,
        "reason": "current ET time is before today's close + 20m cutoff",
    }


def _open_ro_sqlite(db_path: Path) -> sqlite3.Connection:
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=3.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 3000")
    return conn


def _classify_sqlite_error(exc: sqlite3.Error) -> str:
    msg = str(exc).lower()
    if "locked" in msg or "busy" in msg:
        return "LOCK_TIMEOUT"
    if "no such table" in msg:
        return "MISSING_TABLE"
    if "not a database" in msg or "malformed" in msg or "corrupt" in msg:
        return "CORRUPT_DB"
    return "DEGRADED"


def _load_positions_ro(engine: str, db_path: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Read raw rows from `positions` read-only with schema fingerprint and extraction status."""
    extracted_at = datetime.now(UTC).isoformat()
    meta: dict[str, Any] = {
        "engine": engine,
        "label": ENGINE_SPECS[engine]["label"],
        "db_path": str(db_path.name),
        "extracted_at_utc": extracted_at,
        "status": "OK",
        "schema_fingerprint": None,
        "rows_hash": None,
        "total_rows_scanned": 0,
        "error": None,
    }
    if not db_path.exists():
        meta["status"] = "MISSING_DB"
        meta["error"] = f"database file not found: {db_path.name}"
        return meta, []
    try:
        with closing(_open_ro_sqlite(db_path)) as conn:
            col_rows = conn.execute("PRAGMA table_info(positions)").fetchall()
            if not col_rows:
                meta["status"] = "MISSING_TABLE"
                meta["error"] = "positions table missing"
                return meta, []
            schema_cols = sorted((str(r["name"]), str(r["type"])) for r in col_rows)
            meta["schema_fingerprint"] = content_sha256(schema_cols)
            where = "WHERE ledger = 'MAIN'" if engine == "flow" else ""
            order_col = "opened_at" if any(c[0] == "opened_at" for c in schema_cols) else "rowid"
            rows = [dict(r) for r in conn.execute(f"SELECT * FROM positions {where} ORDER BY {order_col} ASC").fetchall()]
            meta["total_rows_scanned"] = len(rows)
            meta["rows_hash"] = content_sha256(rows)
            return meta, rows
    except sqlite3.Error as exc:
        meta["status"] = _classify_sqlite_error(exc)
        meta["error"] = str(exc)[:200]
        return meta, []


def _parse_json_obj(raw: Any) -> dict[str, Any] | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        val = json.loads(raw)
        return val if isinstance(val, dict) else None
    except ValueError:
        return None


def _reconcile_net(
    ledger_net: Decimal | None,
    recomputed_net: Decimal | None,
    *,
    partial_events_missing: bool = False,
    qty_conflict: bool = False,
    qty_conflict_reason: str | None = None,
) -> dict[str, Any]:
    if qty_conflict:
        return {
            "status": "QUANTITY_CONFLICT",
            "ledger_net_usd": float(round_cents(ledger_net)) if ledger_net is not None else None,
            "recomputed_net_usd": float(round_cents(recomputed_net)) if recomputed_net is not None else None,
            "diff_usd": None,
            "reason": qty_conflict_reason or "GEX 数量不守恒或分批事件与平仓剩余张数冲突",
        }
    if partial_events_missing:
        return {
            "status": "PARTIAL_EVENTS_MISSING",
            "ledger_net_usd": float(round_cents(ledger_net)) if ledger_net is not None else None,
            "recomputed_net_usd": None,
            "diff_usd": None,
            "reason": "GEX 曾部分减仓但缺失完整分批事件，保留账本可信净额且不反推单批价格",
        }
    if ledger_net is None or recomputed_net is None:
        return {
            "status": "UNVERIFIABLE",
            "ledger_net_usd": float(round_cents(ledger_net)) if ledger_net is not None else None,
            "recomputed_net_usd": float(round_cents(recomputed_net)) if recomputed_net is not None else None,
            "diff_usd": None,
            "reason": "缺少净额、入场/出场价格、张数或费用字段",
        }
    l_c = round_cents(ledger_net)
    r_c = round_cents(recomputed_net)
    diff = l_c - r_c
    if abs(diff) <= RECONCILIATION_TOLERANCE_USD:
        return {
            "status": "RECONCILED",
            "ledger_net_usd": float(l_c),
            "recomputed_net_usd": float(r_c),
            "diff_usd": float(diff),
            "reason": None,
        }
    return {
        "status": "RECONCILIATION_FAILED",
        "ledger_net_usd": float(l_c),
        "recomputed_net_usd": float(r_c),
        "diff_usd": float(diff),
        "reason": f"账本净额 ${float(l_c):.2f} 与公式复算 ${float(r_c):.2f} 相差 ${float(diff):+.2f}",
    }


def _recompute_gex_scale_outs(
    raw: dict[str, Any],
    reductions: list[dict[str, Any]],
) -> tuple[Decimal | None, bool, bool, str | None, dict[str, Any]]:
    """Verify GEX Buyer partial scale-outs against strict quantity conservation & realized PnL."""
    init_qty = raw.get("initial_qty")
    rem_qty_db = raw.get("remaining_qty")
    entry_px = to_decimal(raw.get("entry_option_price"))
    exit_px = to_decimal(raw.get("exit_option_price"))
    partial_flag = bool(raw.get("partial_harvested"))

    init_q = parse_strict_nonneg_int(init_qty)
    if init_q is None or init_q <= 0:
        return None, partial_flag, True, f"initial_qty 非法：{init_qty!r}", {"qty_conserved": False}

    # Closed GEX positions must have remaining_qty == 0.
    rem_q = parse_strict_nonneg_int(rem_qty_db)
    if rem_q != 0:
        return (
            None,
            partial_flag,
            True,
            f"已平仓位 remaining_qty={rem_qty_db!r} 非 0 或格式非法（initial_qty={init_q}）",
            {"qty_conserved": False, "initial_qty": init_q, "remaining_qty": rem_qty_db},
        )

    if not partial_flag and not reductions:
        if entry_px is None or exit_px is None:
            return None, False, False, None, {"qty_conserved": True}
        round_trip_fee = Decimal(init_q) * Decimal("0.08")
        recomputed = round_cents((exit_px - entry_px) * Decimal(100) * Decimal(init_q) - round_trip_fee)
        return recomputed, False, False, None, {"qty_conserved": True, "final_qty": init_q}

    if partial_flag and not reductions:
        return None, True, False, None, {"qty_conserved": True, "missing": "no SHADOW_SCALE_OUT audit rows <= cutoff"}

    ordered_red = sorted(reductions, key=lambda e: str(e.get("decided_at_utc") or ""))
    running_rem = init_q
    sold_total = 0
    partial_pnl_sum = Decimal("0.00")
    for idx, ev in enumerate(ordered_red, 1):
        sq = ev.get("sold_qty")
        epx = to_decimal(ev.get("exit_price"))
        sq_i = parse_strict_nonneg_int(sq)
        if sq_i is None or sq_i <= 0:
            return None, False, True, f"分批事件 #{idx} sold_qty 非法：{sq!r}", {"qty_conserved": False}
        if sq_i > running_rem:
            return None, False, True, f"分批卖出超出剩余张数（第 {idx} 批卖 {sq_i} > 剩 {running_rem}）", {"qty_conserved": False}
        running_rem -= sq_i
        sold_total += sq_i
        ev_rem = ev.get("remaining_qty")
        if ev_rem is not None:
            ev_rem_i = parse_strict_nonneg_int(ev_rem)
            if ev_rem_i != running_rem:
                return (
                    None,
                    False,
                    True,
                    f"分批事件 #{idx} remaining_qty={ev_rem!r} 与守恒推算 {running_rem} 矛盾",
                    {"qty_conserved": False, "sold_total": sold_total},
                )
        if epx is None or entry_px is None:
            return None, True, False, None, {"qty_conserved": False}
        ev_fee = round_cents(Decimal(sq_i) * Decimal("0.08"))
        ev_pnl = round_cents((epx - entry_px) * Decimal(100) * Decimal(sq_i) - ev_fee)
        ev_net_d = to_decimal(ev.get("net_pnl_usd"))
        if ev_net_d is not None and abs(round_cents(ev_net_d) - ev_pnl) > RECONCILIATION_TOLERANCE_USD:
            return (
                None,
                False,
                True,
                f"分批事件 #{idx} 净盈亏 ${float(round_cents(ev_net_d)):.2f} 与公式 ${float(ev_pnl):.2f} 矛盾",
                {"qty_conserved": False, "sold_total": sold_total},
            )
        partial_pnl_sum += ev_pnl

    final_q = running_rem
    if sold_total + final_q != init_q or final_q < 0:
        return None, False, True, f"分批与终平数量不守恒：init={init_q}, sold={sold_total}, final={final_q}", {"qty_conserved": False}
    if final_q == 0 and exit_px is None:
        return round_cents(partial_pnl_sum), False, False, None, {"qty_conserved": True, "sold_total": sold_total, "final_qty": 0}
    if exit_px is None or entry_px is None:
        return None, True, False, None, {"qty_conserved": False}

    final_fee = round_cents(Decimal(final_q) * Decimal("0.08"))
    final_pnl = round_cents((exit_px - entry_px) * Decimal(100) * Decimal(final_q) - final_fee)
    return round_cents(partial_pnl_sum + final_pnl), False, False, None, {
        "qty_conserved": True,
        "sold_total": sold_total,
        "final_qty": final_q,
    }


def _extract_raw_ledger_amounts(engine: str, raw: dict[str, Any]) -> tuple[float | None, float | None]:
    """Safely read raw ledger net & fee totals for anomalous/unreconciled reporting without assuming valid timestamps."""
    if engine == "flow":
        net_d = to_decimal(raw.get("net_pnl_usd"))
        ef = to_decimal(raw.get("entry_fee_usd"))
        xf = to_decimal(raw.get("exit_fee_usd"))
        fees_d = round_cents(ef + xf) if (ef is not None and xf is not None) else None
    else:
        net_d = to_decimal(raw.get("realized_pnl_usd"))
        fees_d = to_decimal(raw.get("fees_usd"))
    net_f = float(round_cents(net_d)) if net_d is not None else None
    fees_f = float(round_cents(fees_d)) if fees_d is not None else None
    return net_f, fees_f


def _build_invalid_opened_trade(
    *,
    engine: str,
    ledger: str,
    native_id: str,
    trade_key: str,
    raw: dict[str, Any],
    opened_day_hint: str | None,
) -> dict[str, Any]:
    """Construct a complete render-safe anomaly record for rows with invalid opened_at."""
    raw_net, raw_fees = _extract_raw_ledger_amounts(engine, raw)
    qty_raw = raw.get("quantity") if raw.get("quantity") is not None else raw.get("initial_qty")
    qty_clean = parse_strict_nonneg_int(qty_raw)
    reason = f"opened_at 缺失、无时区或不可解析（{raw.get('opened_at')!r}）"
    return {
        "trade_key": trade_key,
        "engine": engine,
        "engine_label": ENGINE_SPECS[engine]["label"],
        "ledger": ledger,
        "native_id": native_id,
        "aggregate_id": raw.get("aggregate_id"),
        "strategy_version": raw.get("strategy_version"),
        "session_entry_seq": parse_strict_nonneg_int(raw.get("session_entry_seq")),
        "ict_enabled": bool(raw.get("ict_enabled")) if "ict_enabled" in raw else False,
        "cohort_flags": {"opened_today": False, "closed_today": False, "carryover_open": False, "as_of_masked": True},
        "status_as_of": "INVALID_OPENED_AT",
        "ticker": str(raw.get("ticker") or ("SPX" if engine in ("spx_vertical", "pulse_t3") else "")).strip().upper(),
        "legs": [],
        "direction": str(raw.get("direction") or raw.get("side") or raw.get("right") or ""),
        "quantity": qty_clean,
        "entry": {
            "decided_at": None,
            "quote_at": raw.get("open_quote_at"),
            "spot_at": None,
            "spot": None,
            "spot_source": None,
            "option_or_spread_price": None,
            "price_basis": None,
            "reason_code": "INVALID_OPENED_AT",
            "reason_text": reason,
            "gate_facts": [],
            "risk_plan": {},
            "evidence_refs": [],
            "missing_reason": reason,
        },
        "reductions": [],
        "exit": None,
        "path": {
            "peak_spot": None,
            "peak_option_price": None,
            "peak_roi_pct": None,
            "stop_confirm_hits": None,
            "spot_stop_hits": None,
            "loss_breach_hits": None,
            "trailing_active": None,
            "soft_stop_level_pct": None,
            "trailing_stop_level_pct": None,
            "trailing_stop_display": "AS_OF_UNKNOWN",
            "as_of_masked": True,
            "state_source": "INVALID_OPENED_AT",
            "hold_seconds": None,
        },
        "costs": {"fees_usd": raw_fees, "gross_usd": None},
        "roi_pct": None,
        "net_usd": None,
        "reconciliation": {
            "status": "INVALID_OPENED_AT",
            "ledger_net_usd": raw_net,
            "recomputed_net_usd": None,
            "diff_usd": None,
            "reason": reason,
        },
        "raw_meta": {
            "session_date_et": opened_day_hint or raw.get("session_date_et"),
            "opened_at_utc": None,
            "closed_at_utc": None,
            "bad_closed_at": True,
            "decision_cot_checked": False,
        },
    }


def _normalize_single_trade(
    engine: str,
    raw: dict[str, Any],
    *,
    session_date_et: str,
    cutoff_utc: datetime,
    scale_out_events: list[dict[str, Any]],
    flow_recon: dict[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Normalize one ledger row strictly as of `cutoff_utc`.

    Returns `(trade_dict, error_warning)` or `(None, None)` if scoped outside `session_date_et` / `cutoff_utc`.
    """
    ledger = ENGINE_SPECS[engine]["ledger"]
    native_id = str(raw.get("position_id") if engine == "flow" else raw.get("id") or "").strip()
    if not native_id:
        return None, f"{engine}: encountered row without primary key"
    trade_key = f"{engine}:{ledger}:{native_id}"

    closed_dt = parse_ts_strict(raw.get("closed_at")) if raw.get("closed_at") is not None else None
    opened_dt = parse_ts_strict(raw.get("opened_at"))
    if opened_dt is None:
        closed_day_et = closed_dt.astimezone(ET).date().isoformat() if closed_dt is not None else None
        raw_sess = str(raw.get("session_date_et") or "").strip()
        valid_raw_sess = None
        if raw_sess:
            try:
                valid_raw_sess = date.fromisoformat(raw_sess).isoformat()
            except ValueError:
                valid_raw_sess = None
        if closed_day_et == session_date_et or valid_raw_sess == session_date_et:
            anom = _build_invalid_opened_trade(
                engine=engine,
                ledger=ledger,
                native_id=native_id,
                trade_key=trade_key,
                raw=raw,
                opened_day_hint=closed_day_et or valid_raw_sess,
            )
            return anom, f"{trade_key}: opened_at 非法但归属于 {session_date_et}（{anom['reconciliation']['reason']}）"
        if closed_day_et is not None or valid_raw_sess is not None:
            return None, None
        return None, f"数据质量告警（无法归属交易日）：{trade_key} opened_at={raw.get('opened_at')!r}, session_date_et={raw_sess!r}"

    if opened_dt > cutoff_utc:
        return None, None

    opened_day_et = opened_dt.astimezone(ET).date().isoformat()
    opened_today = opened_day_et == session_date_et

    raw_status = str(raw.get("status") or "").strip().upper()
    as_of_masked = False
    bad_closed = False
    bad_closed_reason: str | None = None

    if raw_status == "CLOSED":
        if closed_dt is None:
            status_as_of = "INVALID_CLOSED_AT"
            bad_closed = True
            bad_closed_reason = f"平仓时间缺失、无时区或不可解析（{raw.get('closed_at')!r}）"
        elif closed_dt < opened_dt:
            status_as_of = "INVALID_CLOSED_ORDER"
            bad_closed = True
            bad_closed_reason = f"平仓时间早于开仓时间（closed_at={closed_dt.isoformat()} < opened_at={opened_dt.isoformat()}）"
        elif closed_dt > cutoff_utc:
            status_as_of = "OPEN_AS_OF_CUTOFF"
            as_of_masked = True
        else:
            status_as_of = "CLOSED"
    elif raw_status == "OPEN":
        status_as_of = "OPEN"
    else:
        status_as_of = raw_status or "UNKNOWN"

    closed_today = (
        status_as_of == "CLOSED"
        and closed_dt is not None
        and closed_dt.astimezone(ET).date().isoformat() == session_date_et
    )
    carryover_open = (not opened_today) and status_as_of in ("OPEN", "OPEN_AS_OF_CUTOFF")
    bad_closed_today = bad_closed and (
        opened_today
        or str(raw.get("session_date_et") or "") == session_date_et
        or (closed_dt is not None and closed_dt.astimezone(ET).date().isoformat() == session_date_et)
    )
    is_visible_today = opened_today or closed_today or carryover_open or bad_closed_today or (
        status_as_of == "EXPIRED_NO_QUOTE" and str(raw.get("session_date_et") or "") == session_date_et
    )
    if not is_visible_today:
        return None, None

    # Filter GEX partial reductions strictly <= cutoff_utc and matching opened_day/session
    reductions = [ev for ev in scale_out_events if parse_ts_strict(ev.get("decided_at_utc")) and parse_ts_strict(ev.get("decided_at_utc")) <= cutoff_utc]
    mutable_unverified = status_as_of != "CLOSED"

    ticker = str(raw.get("ticker") or ("SPX" if engine in ("spx_vertical", "pulse_t3") else "")).strip().upper()
    cot = _parse_json_obj(raw.get("decision_cot_json"))
    diag = _parse_json_obj(raw.get("exit_diagnostics_json")) if not mutable_unverified else None

    legs: list[dict[str, Any]] = []
    entry_block: dict[str, Any] = {
        "decided_at": opened_dt.astimezone(ET).isoformat(),
        "quote_at": raw.get("open_quote_at"),
        "spot_at": None,
        "spot": None,
        "spot_source": None,
        "option_or_spread_price": None,
        "price_basis": None,
        "reason_code": None,
        "reason_text": None,
        "gate_facts": [],
        "risk_plan": {},
        "evidence_refs": [],
        "missing_reason": None,
    }
    exit_block: dict[str, Any] | None = None
    path_block: dict[str, Any] = {
        "peak_spot": None if mutable_unverified else to_float(raw.get("peak_spot")),
        "peak_option_price": None if mutable_unverified else to_float(raw.get("peak_option_price") or raw.get("peak_bid_usd")),
        "peak_roi_pct": None if mutable_unverified else to_float(raw.get("peak_roi_pct")),
        "stop_confirm_hits": None if mutable_unverified else raw.get("stop_confirm_hits", raw.get("stop_hits")),
        "spot_stop_hits": None if mutable_unverified else raw.get("spot_stop_hits", raw.get("spot_breach_hits")),
        "loss_breach_hits": None if mutable_unverified else raw.get("loss_breach_hits"),
        "trailing_active": None if mutable_unverified else bool(raw.get("trailing_active") or raw.get("trailing_armed")),
        "soft_stop_level_pct": None,
        "trailing_stop_level_pct": None,
        "trailing_stop_display": "AS_OF_UNKNOWN" if mutable_unverified else None,
        "as_of_masked": mutable_unverified,
        "state_source": "UNVERIFIED_OPEN_MUTABLE" if mutable_unverified else "LEDGER_CLOSED_FINAL",
    }

    ledger_net_d: Decimal | None = None
    recomputed_net_d: Decimal | None = None
    partial_missing = False
    qty_conflict = False
    qty_conflict_reason: str | None = None
    fees_d: Decimal | None = None
    gross_d: Decimal | None = None
    direction = ""
    qty_display: Any = 1
    strategy_version: str | None = None
    seq: int | None = None
    ict_enabled: bool | None = None

    if engine == "spx_vertical":
        strategy_version = "v2.3"
        side = str(raw.get("side") or "PUT_CREDIT").upper()
        direction = side
        qty_display = 1
        short_sym = str(raw.get("short_symbol") or "")
        long_sym = str(raw.get("long_symbol") or "")
        legs = [
            {"role": "SHORT", "symbol": short_sym, "strike": to_float(raw.get("short_strike"))},
            {"role": "LONG", "symbol": long_sym, "strike": to_float(raw.get("long_strike"))},
        ]
        credit_d = to_decimal(raw.get("credit_points"))
        debit_d = None if mutable_unverified else to_decimal(raw.get("debit_points"))
        entry_spot, spot_source = cot_spot_from_spx(cot, raw)
        entry_block.update({
            "spot": entry_spot,
            "spot_at": raw.get("open_quote_at") if spot_source == "STRUCTURED_LEDGER" else None,
            "spot_source": spot_source,
            "option_or_spread_price": float(credit_d) if credit_d is not None else None,
            "price_basis": "net_credit_points",
            "reason_code": cot_structure_code(cot) or side,
            "reason_text": cot.get("2_structure_trigger") if cot else None,
            "gate_facts": [cot["1_macro_sector"]] if cot and cot.get("1_macro_sector") else [],
            "risk_plan": {
                "invalidation_spot": to_float(raw.get("invalidation_spot")),
                "width_points": to_float(raw.get("width_points")),
                "tp_target_pct": 75.0,
                "trailing_arm_pct": 50.0,
                "trailing_lock_pct": 25.0,
            },
            "missing_reason": (
                "决策上下文现货（时间未知）"
                if spot_source == "DECISION_COT_CONTEXT"
                else ("开仓现货未记录" if entry_spot is None else None)
            ),
        })
        if status_as_of == "CLOSED" and closed_dt is not None:
            fees_d = to_decimal(raw.get("fees_usd"))
            ledger_net_d = to_decimal(raw.get("realized_pnl_usd"))
            if credit_d is not None and debit_d is not None and fees_d is not None:
                gross_d = round_cents((credit_d - debit_d) * Decimal(100))
                recomputed_net_d = round_cents(gross_d - fees_d)
            exit_spot = to_float(diag.get("spot_usd")) if diag else None
            exit_block = {
                "decided_at": closed_dt.astimezone(ET).isoformat(),
                "quote_at": raw.get("close_quote_at"),
                "spot_at": raw.get("last_mark_spot_at") if exit_spot is not None else None,
                "spot": exit_spot,
                "option_or_spread_price": float(debit_d) if debit_d is not None else None,
                "price_basis": "net_debit_points",
                "reason_code": raw.get("close_reason"),
                "reason_text": raw.get("close_reason"),
                "trigger_threshold": diag.get("loss_threshold") if diag else None,
                "first_breach_at": diag.get("first_breach_at") if diag else None,
                "confirmed_at": closed_dt.astimezone(ET).isoformat() if diag and "LOSS_LIMIT" in str(raw.get("close_reason") or "") else None,
                "non_exit_reason": None,
                "missing_reason": "平仓现货未核实" if exit_spot is None else None,
                "close_short_only": bool(diag.get("close_short_only")) if diag else False,
            }

    elif engine == "gex_buyer":
        strategy_version = "gex-buyer"
        direction = str(raw.get("direction") or "")
        qty_display = parse_strict_nonneg_int(raw.get("initial_qty"))
        legs = [{"role": "LONG", "symbol": str(raw.get("contract_symbol") or ""), "strike": to_float(raw.get("strike_usd")), "right": raw.get("right"), "expiration": raw.get("expiration")}]
        entry_px_d = to_decimal(raw.get("entry_option_price"))
        entry_block.update({
            "spot": to_float(raw.get("entry_spot")),
            "spot_source": "STRUCTURED_LEDGER" if to_float(raw.get("entry_spot")) is not None else None,
            "option_or_spread_price": float(entry_px_d) if entry_px_d is not None else None,
            "price_basis": "ask_usd",
            "reason_code": raw.get("structure_type"),
            "reason_text": f"结构 {raw.get('structure_type')} | 评分 {raw.get('score')}",
            "gate_facts": [f"score={raw.get('score')}", f"is_0dte={bool(raw.get('is_0dte'))}"],
            "risk_plan": {
                "initial_stop_loss_spot": to_float(raw.get("initial_stop_loss_spot")),
                "current_stop_loss_spot": None if mutable_unverified else to_float(raw.get("stop_loss_spot")),
                "target_spot": to_float(raw.get("target_spot")),
                "initial_soft_stop_pct": -22.0,
            },
        })
        path_block["soft_stop_level_pct"] = None if mutable_unverified else to_float(raw.get("soft_stop_level_pct"))
        trail_raw = None if mutable_unverified else to_float(raw.get("trailing_stop_level_pct"))
        path_block["trailing_stop_level_pct"] = trail_raw
        path_block["trailing_stop_display"] = "AS_OF_UNKNOWN" if mutable_unverified else ("未武装" if (trail_raw is None or trail_raw <= -900) else f"{trail_raw:+.2f}%")
        if status_as_of == "CLOSED" and closed_dt is not None:
            fees_d = to_decimal(raw.get("fees_usd"))
            ledger_net_d = to_decimal(raw.get("realized_pnl_usd"))
            recomputed_net_d, partial_missing, qty_conflict, qty_conflict_reason, _qinfo = _recompute_gex_scale_outs(raw, reductions)
            if recomputed_net_d is not None and fees_d is not None:
                gross_d = round_cents(recomputed_net_d + fees_d)
            elif ledger_net_d is not None and fees_d is not None:
                gross_d = round_cents(ledger_net_d + fees_d)
            exit_px_d = to_decimal(raw.get("exit_option_price"))
            exit_block = {
                "decided_at": closed_dt.astimezone(ET).isoformat(),
                "quote_at": raw.get("close_quote_at"),
                "spot_at": raw.get("last_mark_spot_at"),
                "spot": None,
                "option_or_spread_price": float(exit_px_d) if exit_px_d is not None else None,
                "price_basis": "bid_usd",
                "reason_code": raw.get("close_reason"),
                "reason_text": raw.get("close_reason"),
                "trigger_threshold": None,
                "first_breach_at": None,
                "confirmed_at": None,
                "non_exit_reason": None,
                "missing_reason": "exit_spot未单列于positions",
            }

    elif engine == "pulse_t3":
        strategy_version = "pulse-t3"
        direction = str(raw.get("direction") or "")
        qty_val = raw.get("quantity")
        qty_display = parse_strict_nonneg_int(qty_val)
        qty_d = Decimal(qty_display) if qty_display is not None else None
        legs = [{"role": "LONG", "symbol": str(raw.get("contract_symbol") or ""), "strike": to_float(raw.get("strike_usd")), "right": raw.get("right"), "expiration": raw.get("expiration")}]
        entry_px_d = to_decimal(raw.get("entry_option_price"))
        z_vwap = to_float(raw.get("z_vwap"))
        entry_block.update({
            "spot": to_float(raw.get("entry_spot")),
            "spot_source": "STRUCTURED_LEDGER" if to_float(raw.get("entry_spot")) is not None else None,
            "option_or_spread_price": float(entry_px_d) if entry_px_d is not None else None,
            "price_basis": "ask_usd",
            "reason_code": f"T{raw.get('tier')}",
            "reason_text": f"T{raw.get('tier')} {raw.get('tags_label') or ''}".strip(),
            "gate_facts": [f"z_vwap={z_vwap:+.2f}" if z_vwap is not None else "z_vwap=N/A"],
            "risk_plan": {
                "initial_stop_loss_spot": to_float(raw.get("initial_stop_loss_spot")),
                "current_stop_loss_spot": None if mutable_unverified else to_float(raw.get("stop_loss_spot")),
                "initial_soft_stop_pct": -22.0,
                "entry_atr_5m": to_float(raw.get("entry_atr_5m")),
            },
        })
        path_block["soft_stop_level_pct"] = None if mutable_unverified else to_float(raw.get("soft_stop_level_pct"))
        trail_raw = None if mutable_unverified else to_float(raw.get("trailing_stop_level_pct"))
        path_block["trailing_stop_level_pct"] = trail_raw
        path_block["trailing_stop_display"] = "AS_OF_UNKNOWN" if mutable_unverified else ("未武装" if (trail_raw is None or trail_raw <= -900) else f"{trail_raw:+.2f}%")
        if status_as_of == "CLOSED" and closed_dt is not None:
            fees_d = to_decimal(raw.get("fees_usd"))
            ledger_net_d = to_decimal(raw.get("realized_pnl_usd"))
            exit_px_d = to_decimal(raw.get("exit_option_price"))
            if entry_px_d is not None and exit_px_d is not None and qty_d is not None and fees_d is not None:
                gross_d = round_cents((exit_px_d - entry_px_d) * Decimal(100) * qty_d)
                recomputed_net_d = round_cents(gross_d - fees_d)
            exit_block = {
                "decided_at": closed_dt.astimezone(ET).isoformat(),
                "quote_at": raw.get("close_quote_at"),
                "spot_at": raw.get("last_mark_spot_at"),
                "spot": to_float(raw.get("exit_spot")),
                "option_or_spread_price": float(exit_px_d) if exit_px_d is not None else None,
                "price_basis": "bid_usd",
                "reason_code": raw.get("close_reason"),
                "reason_text": raw.get("close_reason"),
                "trigger_threshold": path_block["trailing_stop_display"] if "TRAILING" in str(raw.get("close_reason") or "").upper() else to_float(raw.get("soft_stop_level_pct")),
                "first_breach_at": None,
                "confirmed_at": closed_dt.astimezone(ET).isoformat(),
                "non_exit_reason": None,
                "missing_reason": "positions仅保留平仓终态，未逐tick记录评估与确认时刻",
            }

    elif engine == "flow":
        strategy_version = str(raw.get("strategy_version") or "flow-gex-1.0")
        seq = parse_strict_nonneg_int(raw.get("session_entry_seq"))
        ict_enabled = bool(raw.get("ict_enabled")) if "ict_enabled" in raw else False
        right = str(raw.get("right") or "").upper()
        direction = "BULL" if right == "C" else ("BEAR" if right == "P" else right)
        qty_val = raw.get("quantity")
        qty_display = parse_strict_nonneg_int(qty_val)
        qty_d = Decimal(qty_display) if qty_display is not None else None
        legs = [{"role": "LONG", "symbol": str(raw.get("contract_symbol") or ""), "strike": to_float(raw.get("strike_usd")), "right": right, "expiration": raw.get("expiration"), "dte_at_open": raw.get("dte_at_open")}]
        entry_px_d = to_decimal(raw.get("entry_ask_usd"))
        if not mutable_unverified and entry_px_d and raw.get("peak_bid_usd") is not None:
            pk_b = to_decimal(raw.get("peak_bid_usd"))
            if pk_b is not None and entry_px_d > 0:
                path_block["peak_roi_pct"] = float(round_cents((pk_b - entry_px_d) / entry_px_d * Decimal(100)))
        if mutable_unverified and flow_recon is not None:
            path_block.update(flow_recon)
        else:
            path_block["trailing_stop_display"] = (
                "AS_OF_UNKNOWN"
                if mutable_unverified
                else ("已武装(+50%->20pp/底+30%)" if path_block["trailing_active"] else "未武装")
            )
        entry_block.update({
            "spot": None,
            "spot_at": None,
            "option_or_spread_price": float(entry_px_d) if entry_px_d is not None else None,
            "price_basis": "ask_usd",
            "entry_bid_usd": to_float(raw.get("entry_bid_usd")),
            "reason_code": raw.get("conviction_tier") or raw.get("flow_side"),
            "reason_text": f"{raw.get('gex_label') or ''} | ANCHOR {raw.get('anchor_permission') or ''}".strip(" |"),
            "gate_facts": [
                f"flow={raw.get('flow_side')} ${to_float(raw.get('flow_premium_usd')) or 0:,.0f}",
                f"anchor={raw.get('anchor_permission')}",
                f"f1_gap={raw.get('f1_gap_pct')}%",
            ],
            "risk_plan": {
                "hard_stop_pct": -20.0,
                "hard_stop_confirm_ticks": 2,
                "trail_activate_pct": 50.0,
                "trail_giveback_pp": 20.0,
                "trail_floor_pct": 30.0,
            },
            "missing_reason": "Flow positions 未持久化同步标的现货点位",
        })
        if status_as_of == "CLOSED" and closed_dt is not None:
            ef = to_decimal(raw.get("entry_fee_usd"))
            xf = to_decimal(raw.get("exit_fee_usd"))
            fees_d = round_cents(ef + xf) if (ef is not None and xf is not None) else None
            ledger_net_d = to_decimal(raw.get("net_pnl_usd"))
            exit_px_d = to_decimal(raw.get("exit_bid_usd"))
            if entry_px_d is not None and exit_px_d is not None and qty_d is not None and fees_d is not None:
                gross_d = round_cents((exit_px_d - entry_px_d) * Decimal(100) * qty_d)
                recomputed_net_d = round_cents(gross_d - fees_d)
            exit_block = {
                "decided_at": closed_dt.astimezone(ET).isoformat(),
                "quote_at": raw.get("close_quote_at"),
                "spot_at": None,
                "spot": None,
                "option_or_spread_price": float(exit_px_d) if exit_px_d is not None else None,
                "price_basis": "bid_usd",
                "reason_code": raw.get("exit_reason"),
                "reason_text": raw.get("exit_reason"),
                "trigger_threshold": None,
                "first_breach_at": None,
                "confirmed_at": closed_dt.astimezone(ET).isoformat(),
                "non_exit_reason": None,
                "missing_reason": "未持久化同步标的现货点位",
            }

    if status_as_of == "CLOSED":
        recon = _reconcile_net(
            ledger_net_d,
            recomputed_net_d,
            partial_events_missing=partial_missing,
            qty_conflict=qty_conflict,
            qty_conflict_reason=qty_conflict_reason,
        )
    elif bad_closed:
        raw_net_anom, raw_fees_anom = _extract_raw_ledger_amounts(engine, raw)
        recon = {
            "status": status_as_of,
            "ledger_net_usd": raw_net_anom,
            "recomputed_net_usd": None,
            "diff_usd": None,
            "reason": bad_closed_reason or status_as_of,
        }
        if fees_d is None and raw_fees_anom is not None:
            fees_d = Decimal(str(raw_fees_anom))
    else:
        recon = {
            "status": "OPEN_OR_UNCLOSED",
            "ledger_net_usd": None,
            "recomputed_net_usd": None,
            "diff_usd": None,
            "reason": "截至截止时刻尚未全平",
        }

    net_usd = float(round_cents(ledger_net_d)) if (status_as_of == "CLOSED" and ledger_net_d is not None) else None
    fees_usd = float(round_cents(fees_d)) if (fees_d is not None and (status_as_of == "CLOSED" or bad_closed)) else None
    gross_usd = float(round_cents(gross_d)) if (status_as_of == "CLOSED" and gross_d is not None) else None
    roi_pct = None
    if status_as_of == "CLOSED":
        roi_pct = to_float(raw.get("roi_pct"))
        if roi_pct is None and ledger_net_d is not None and engine == "spx_vertical":
            credit_f = to_float(raw.get("credit_points"))
            debit_f = to_float(raw.get("debit_points"))
            if credit_f and debit_f is not None and credit_f > 0:
                roi_pct = round((credit_f - debit_f) / credit_f * 100.0, 2)
        elif roi_pct is None and entry_block.get("option_or_spread_price") and exit_block and exit_block.get("option_or_spread_price") is not None:
            ent_f = float(entry_block["option_or_spread_price"])
            ex_f = float(exit_block["option_or_spread_price"])
            if ent_f > 0:
                roi_pct = round((ex_f - ent_f) / ent_f * 100.0, 2)

    hold_seconds = None
    if closed_dt is not None and status_as_of == "CLOSED" and closed_dt >= opened_dt:
        hold_seconds = round((closed_dt - opened_dt).total_seconds(), 2)

    bad_closed_warn = f"{trade_key}: {bad_closed_reason}" if bad_closed and bad_closed_reason else None

    return {
        "trade_key": trade_key,
        "engine": engine,
        "engine_label": ENGINE_SPECS[engine]["label"],
        "ledger": ledger,
        "native_id": native_id,
        "aggregate_id": raw.get("aggregate_id"),
        "strategy_version": strategy_version,
        "session_entry_seq": seq,
        "ict_enabled": ict_enabled,
        "cohort_flags": {
            "opened_today": opened_today,
            "closed_today": closed_today,
            "carryover_open": carryover_open,
            "as_of_masked": as_of_masked,
        },
        "status_as_of": status_as_of,
        "ticker": ticker,
        "legs": legs,
        "direction": direction,
        "quantity": qty_display,
        "entry": entry_block,
        "reductions": reductions,
        "exit": exit_block,
        "path": {**path_block, "hold_seconds": hold_seconds},
        "costs": {"fees_usd": fees_usd, "gross_usd": gross_usd},
        "roi_pct": roi_pct,
        "net_usd": net_usd,
        "reconciliation": recon,
        "raw_meta": {
            "session_date_et": raw.get("session_date_et"),
            "opened_at_utc": opened_dt.isoformat(),
            "closed_at_utc": closed_dt.isoformat() if (closed_dt is not None and status_as_of == "CLOSED") else None,
            "bad_closed_at": bad_closed,
            "decision_cot_checked": bool(cot),
            "flow_premium_usd": to_float(raw.get("flow_premium_usd")),
            "flow_avg_price_usd": to_float(raw.get("flow_avg_price_usd")),
            "flow_side": raw.get("flow_side"),
            "gex_label": raw.get("gex_label"),
            "gex_structure": raw.get("gex_structure"),
            "anchor_permission": raw.get("anchor_permission"),
            "score": to_float(raw.get("score")),
            "tier": raw.get("tier"),
            "tags_label": raw.get("tags_label"),
            "z_vwap": to_float(raw.get("z_vwap")),
        },
    }, bad_closed_warn


def to_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except (TypeError, ValueError):
        return None


def cot_spot_from_spx(cot: dict[str, Any] | None, raw: dict[str, Any] | None = None) -> tuple[float | None, str | None]:
    """Return (spot_usd, source) preferring structured ledger fields over anchored CoT text."""
    if raw:
        s_raw = to_float(raw.get("entry_spot") if raw.get("entry_spot") is not None else raw.get("spot_usd"))
        if s_raw is not None and 0.0 < s_raw < 100000.0:
            return s_raw, "STRUCTURED_LEDGER"
    if not cot:
        return None, None
    s_cot = to_float(cot.get("entry_spot") if cot.get("entry_spot") is not None else cot.get("spot_usd"))
    if s_cot is not None and 0.0 < s_cot < 100000.0:
        return s_cot, "STRUCTURED_LEDGER"
    macro = str(cot.get("1_macro_sector") or "")
    m = re.search(r"(?:现货|spot)\s*[:：=]?\s*([0-9]+(?:\.[0-9]+)?)", macro, flags=re.IGNORECASE)
    if m:
        val = to_float(m.group(1))
        if val is not None and 100.0 <= val <= 50000.0:
            return val, "DECISION_COT_CONTEXT"
    return None, None


def cot_structure_code(cot: dict[str, Any] | None) -> str | None:
    if not cot:
        return None
    trig = str(cot.get("2_structure_trigger") or "")
    if "结构" in trig:
        parts = trig.split()
        for idx, tok in enumerate(parts):
            if tok == "结构" and idx + 1 < len(parts):
                return parts[idx + 1]
    return None


def envelope_coalescing_overlaps_window(
    env: dict[str, Any],
    window_start_utc: datetime,
    window_end_utc: datetime,
) -> bool:
    """Return True iff coalescing recorded on `env.metadata` overlaps `[window_start_utc, window_end_utc]`.

    Distinguishes pre-position/pre-window coalescing from in-window suppression (R2-03).
    """
    meta = env.get("metadata")
    if not isinstance(meta, dict):
        return False
    completeness = str(meta.get("archive_completeness") or "").upper()
    prior_cnt = int(meta.get("coalesced_prior_count") or 0)
    if completeness != "COALESCED" and prior_cnt <= 0:
        return False
    ws = window_start_utc.astimezone(UTC)
    we = window_end_utc.astimezone(UTC)
    # Check both event-time and receive-time coalesced spans when recorded.
    checked_any = False
    for sk, ek in (
        ("coalesced_prior_start_utc", "coalesced_prior_end_utc"),
        ("coalesced_prior_rx_start_utc", "coalesced_prior_rx_end_utc"),
    ):
        s_dt = parse_ts_strict(meta.get(sk))
        e_dt = parse_ts_strict(meta.get(ek))
        if s_dt is not None and e_dt is not None:
            checked_any = True
            if s_dt <= we and e_dt >= ws:
                return True
    if checked_any:
        return False
    # Legacy/unbounded COALESCED envelope without prior bounds: fail closed if envelope time touches window.
    ev_dt = parse_ts_strict(env.get("event_at_utc"))
    rx_dt = parse_ts_strict(env.get("received_at_utc"))
    if ev_dt is not None and ws <= ev_dt <= we:
        return True
    if rx_dt is not None and ws <= rx_dt <= we:
        return True
    return False


class ResearchIndexReader:
    """Fast indexed read-only query interface to `state/research/index.sqlite3`."""

    def __init__(self, research_dir: Path) -> None:
        self.root_dir = Path(research_dir)
        self.index_path = self.root_dir / "index.sqlite3"
        self.status = "OK"
        self.error: str | None = None
        self.conn: sqlite3.Connection | None = None
        self._shard_cache: dict[str, list[dict[str, Any]]] = {}
        self.shard_errors: list[str] = []
        self.last_archive_gaps_summary: dict[str, Any] = {
            "sample_count": 0,
            "confirmed_total_gaps": 0,
            "legacy_rows_total": 0,
            "chunk_rows_total": 0,
            "chunks_total": 0,
            "chunks_scanned": 0,
            "chunk_read_errors": 0,
            "truncated": False,
            "error": None,
        }

        if not self.index_path.is_file():
            self.status = "MISSING_ARCHIVE"
            self.error = "research/index.sqlite3 not found"
            return
        try:
            self.conn = _open_ro_sqlite(self.index_path)
            tbls = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not {"records", "shards"} <= tbls:
                self.status = "MISSING_TABLE"
                self.error = "research index missing records/shards"
                self.conn.close()
                self.conn = None
        except sqlite3.Error as exc:
            self.status = _classify_sqlite_error(exc)
            self.error = str(exc)[:200]
            self.conn = None

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def iter_flow_trades(
        self, session_date_et: str, *, ticker: str | None = None, contract_symbol: str | None = None,
        start_utc: datetime | None = None, end_utc: datetime | None = None,
        cutoff_utc: datetime | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Retrospective Parquet rows only. Pass cutoff_utc to enforce file availability."""
        from flow_file_archive import iter_trades
        if self.conn is None:
            raise LookupError("research index unavailable")
        return iter_trades(self.conn, self.root_dir, session_date_et, ticker=ticker,
                           contract_symbol=contract_symbol, start_utc=start_utc,
                           end_utc=end_utc, cutoff_utc=cutoff_utc)

    def _read_shard_line(self, rel_path: str, line_index: int) -> dict[str, Any] | None:
        if rel_path not in self._shard_cache:
            full = self.root_dir / rel_path
            lines: list[dict[str, Any]] = []
            try:
                with gzip.open(full, "rt", encoding="utf-8") as fh:
                    for raw in fh:
                        s = raw.strip()
                        if s:
                            lines.append(json.loads(s))
            except (OSError, ValueError, EOFError) as exc:
                self.shard_errors.append(f"{rel_path}: {type(exc).__name__}: {str(exc)[:120]}")
                lines = []
            self._shard_cache[rel_path] = lines
        cached = self._shard_cache[rel_path]
        if 0 <= line_index < len(cached):
            return cached[line_index]
        return None

    def query_records(
        self,
        *,
        dataset: str,
        session_date_et: str,
        cutoff_utc: datetime,
        ticker: str | None = None,
        start_utc: datetime | None = None,
        end_utc: datetime | None = None,
        latest_only: bool = True,
        include_withdrawn: bool = False,
    ) -> list[dict[str, Any]]:
        """Query `records` strictly via `idx_records_filter` with causal `received_at_utc <= cutoff_utc`."""
        rows, _meta = self.query_records_sampled(
            dataset=dataset,
            session_date_et=session_date_et,
            cutoff_utc=cutoff_utc,
            ticker=ticker,
            start_utc=start_utc,
            end_utc=end_utc,
            latest_only=latest_only,
            include_withdrawn=include_withdrawn,
        )
        return rows

    def query_records_sampled(
        self,
        *,
        dataset: str,
        session_date_et: str,
        cutoff_utc: datetime,
        ticker: str | None = None,
        start_utc: datetime | None = None,
        end_utc: datetime | None = None,
        latest_only: bool = True,
        include_withdrawn: bool = False,
        max_shards_edge_sample: int | None = None,
        max_rows_edge_sample: int | None = None,
        edge_windows_utc: list[tuple[datetime, datetime]] | None = None,
        interior_bucket_seconds: int = 2,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """Query `records` and chunk-indexed shards with optional deterministic edge-preserving interior sampling."""
        empty_meta = {
            "sampling_mode": "FULL",
            "total_indexed_rows": 0,
            "inspected_rows": 0,
            "total_shards": 0,
            "inspected_shards": 0,
        }
        if self.conn is None:
            return [], empty_meta
        import research_archive as _ra

        clauses = ["r.dataset = ?", "r.session_date_et = ?", "s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')"]
        params: list[Any] = [dataset, session_date_et]
        want_tk = ticker.upper() if ticker is not None else None
        if want_tk is not None:
            clauses.append("r.ticker = ?")
            params.append(want_tk)
        if start_utc is not None:
            clauses.append("r.event_at_utc >= ?")
            params.append(start_utc.astimezone(UTC).isoformat())
        eff_end = min(end_utc.astimezone(UTC), cutoff_utc) if end_utc is not None else cutoff_utc
        clauses.append("r.event_at_utc <= ?")
        params.append(eff_end.isoformat())

        where_sql = " AND ".join(clauses)
        # Group reads by shard so each .jsonl.gz shard is decompressed at most once.
        sql = f"""
            SELECT r.record_key, r.version, r.event_at_utc, r.received_at_utc, s.rel_path, r.line_index
              FROM records r
              JOIN shards s ON s.shard_id = r.shard_id
             WHERE {where_sql}
             ORDER BY s.rel_path ASC, r.line_index ASC
        """
        rows = self.conn.execute(sql, params).fetchall()
        causal_rows: list[tuple[sqlite3.Row, datetime, datetime | None]] = []
        for r in rows:
            recv_dt = parse_ts_strict(r["received_at_utc"])
            ev_dt = parse_ts_strict(r["event_at_utc"])
            if recv_dt is None or recv_dt > cutoff_utc:
                continue
            if ev_dt is not None and ev_dt > cutoff_utc:
                continue
            causal_rows.append((r, recv_dt, ev_dt))

        # Discover chunk-indexed shards (if migrated schema columns exist).
        chunk_shard_errors: list[str] = []
        chunk_envelopes: list[tuple[dict[str, Any], datetime, datetime | None, str]] = []
        chunk_shard_paths: set[str] = set()
        shard_cols = {str(c[1]) for c in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
        tbls = {str(t[0]) for t in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        eff_start_iso = start_utc.astimezone(UTC).isoformat() if start_utc is not None else None
        eff_end_iso = eff_end.isoformat()
        if "index_mode" in shard_cols:
            if want_tk is not None and "shard_tickers" in tbls:
                cc = [
                    "s.dataset = ?",
                    "s.session_date_et = ?",
                    "s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                    "COALESCE(s.index_mode, 'record') = 'chunk'",
                    "st.ticker = ?",
                    "(st.min_event_at_utc IS NULL OR st.min_event_at_utc <= ?)",
                ]
                cp: list[Any] = [dataset, session_date_et, want_tk, eff_end_iso]
                if eff_start_iso is not None:
                    cc.append("(st.max_event_at_utc IS NULL OR st.max_event_at_utc >= ?)")
                    cp.append(eff_start_iso)
                chunk_meta_rows = self.conn.execute(
                    f"""
                    SELECT DISTINCT s.rel_path, COALESCE(s.storage_format, 'jsonl.gz') AS storage_format
                      FROM shards s
                      JOIN shard_tickers st ON st.shard_id = s.shard_id
                     WHERE {' AND '.join(cc)}
                     ORDER BY s.rel_path ASC
                    """,
                    cp,
                ).fetchall()
            else:
                cc = [
                    "dataset = ?",
                    "session_date_et = ?",
                    "state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                    "COALESCE(index_mode, 'record') = 'chunk'",
                    "(min_event_at_utc IS NULL OR min_event_at_utc <= ?)",
                ]
                cp = [dataset, session_date_et, eff_end_iso]
                if want_tk is not None:
                    cc.append("ticker IN (?, '*')")
                    cp.append(want_tk)
                if eff_start_iso is not None:
                    cc.append("(max_event_at_utc IS NULL OR max_event_at_utc >= ?)")
                    cp.append(eff_start_iso)
                chunk_meta_rows = self.conn.execute(
                    f"""
                    SELECT rel_path, COALESCE(storage_format, 'jsonl.gz') AS storage_format
                      FROM shards
                     WHERE {' AND '.join(cc)}
                     ORDER BY rel_path ASC
                    """,
                    cp,
                ).fetchall()
            for crow in chunk_meta_rows:
                rel = str(crow["rel_path"])
                fmt = str(crow["storage_format"])
                chunk_shard_paths.add(rel)
                full = self.root_dir / rel
                try:
                    loaded = _ra.read_chunk_envelopes(
                        full,
                        fmt,
                        ticker=want_tk,
                        start_utc=eff_start_iso,
                        end_utc=eff_end_iso,
                    )
                except (OSError, ValueError, EOFError, _ra.ResearchArchiveError) as exc:
                    err_txt = f"{rel}: {type(exc).__name__}: {str(exc)[:120]}"
                    self.shard_errors.append(err_txt)
                    chunk_shard_errors.append(err_txt)
                    continue
                for env in loaded:
                    recv_dt = parse_ts_strict(env.get("received_at_utc"))
                    ev_dt = parse_ts_strict(env.get("event_at_utc"))
                    if recv_dt is None or recv_dt > cutoff_utc:
                        continue
                    if ev_dt is not None and ev_dt > cutoff_utc:
                        continue
                    chunk_envelopes.append((env, recv_dt, ev_dt, rel))

        legacy_shards = {str(r["rel_path"]) for r, _, _ in causal_rows}
        total_shards = len(legacy_shards | chunk_shard_paths)
        total_causal_rows = len(causal_rows) + len(chunk_envelopes)
        sampling_mode = "FULL"
        selected_rows = causal_rows
        selected_chunk_envs = chunk_envelopes
        row_cap = max_rows_edge_sample
        if row_cap is None and max_shards_edge_sample is not None and chunk_shard_paths:
            row_cap = max_shards_edge_sample * 2
        if max_shards_edge_sample is not None and len(legacy_shards) > max_shards_edge_sample:
            bucket_secs = max(1, int(interior_bucket_seconds))
            sampling_mode = f"EDGE_FULL_INTERIOR_{bucket_secs}S"
            windows = [(w0.astimezone(UTC), w1.astimezone(UTC)) for w0, w1 in (edge_windows_utc or [])]
            interior_bucket_shard: dict[int, str] = {}
            chosen_pairs: list[tuple[sqlite3.Row, datetime, datetime | None]] = []
            # Iterate in event-time order so bucket representative choice is independent of rel_path hash.
            ordered = sorted(causal_rows, key=lambda item: (str(item[0]["event_at_utc"]), str(item[0]["rel_path"]), int(item[0]["line_index"])))
            for r, recv_dt, ev_dt in ordered:
                ref_dt = ev_dt or recv_dt
                in_edge = any(w0 <= ref_dt <= w1 for w0, w1 in windows)
                if in_edge:
                    chosen_pairs.append((r, recv_dt, ev_dt))
                    continue
                b_idx = int(ref_dt.timestamp()) // bucket_secs
                rp = str(r["rel_path"])
                rep_rp = interior_bucket_shard.get(b_idx)
                if rep_rp is None or rep_rp == rp:
                    interior_bucket_shard[b_idx] = rp
                    chosen_pairs.append((r, recv_dt, ev_dt))
            chosen_pairs.sort(key=lambda item: (str(item[0]["rel_path"]), int(item[0]["line_index"])))
            selected_rows = chosen_pairs
        elif row_cap is not None and len(chunk_envelopes) > row_cap:
            bucket_secs = max(1, int(interior_bucket_seconds))
            sampling_mode = f"EDGE_FULL_INTERIOR_{bucket_secs}S"
            windows = [(w0.astimezone(UTC), w1.astimezone(UTC)) for w0, w1 in (edge_windows_utc or [])]
            seen_buckets: set[int] = set()
            chosen_envs: list[tuple[dict[str, Any], datetime, datetime | None, str]] = []
            ordered_envs = sorted(
                chunk_envelopes,
                key=lambda item: (str(item[0].get("event_at_utc") or ""), str(item[0].get("received_at_utc") or ""), str(item[0].get("record_key") or "")),
            )
            for env, recv_dt, ev_dt, rp in ordered_envs:
                ref_dt = ev_dt or recv_dt
                if any(w0 <= ref_dt <= w1 for w0, w1 in windows):
                    chosen_envs.append((env, recv_dt, ev_dt, rp))
                    continue
                b_idx = int(ref_dt.timestamp()) // bucket_secs
                if b_idx not in seen_buckets:
                    seen_buckets.add(b_idx)
                    chosen_envs.append((env, recv_dt, ev_dt, rp))
            selected_chunk_envs = chosen_envs

        chosen: list[dict[str, Any]] = []
        by_key: dict[str, tuple[int, dict[str, Any]]] = {}

        def _is_withdrawn(env: dict[str, Any]) -> bool:
            payload = env.get("payload")
            return isinstance(payload, dict) and bool(
                payload.get("is_busted") or payload.get("revision_status") == "WITHDRAWN"
            )

        def _accept_env(env: dict[str, Any], rk: str, ver: int) -> None:
            payload = env.get("payload")
            if isinstance(payload, dict):
                avail_raw = payload.get("available_at")
                if avail_raw is not None:
                    avail_dt = parse_ts_strict(avail_raw)
                    if avail_dt is None or avail_dt > cutoff_utc:
                        return
            if latest_only:
                # Select the latest causally visible revision BEFORE interpreting WITHDRAWN/busted,
                # so a withdrawn v4 hides v3 rather than resurrecting it as latest.
                if rk not in by_key or ver >= by_key[rk][0]:
                    by_key[rk] = (ver, env)
            else:
                if include_withdrawn or not _is_withdrawn(env):
                    chosen.append(env)

        for r, _recv_dt, _ev_dt in selected_rows:
            env = self._read_shard_line(str(r["rel_path"]), int(r["line_index"]))
            if not isinstance(env, dict):
                continue
            _accept_env(env, str(r["record_key"]), int(r["version"]))
        for env, _recv_dt, _ev_dt, _rp in selected_chunk_envs:
            _accept_env(env, str(env.get("record_key") or ""), int(env.get("version") or 1))

        if latest_only:
            chosen = [pair[1] for pair in by_key.values() if include_withdrawn or not _is_withdrawn(pair[1])]
        chosen.sort(key=lambda e: (
            str(e.get("event_at_utc") or ""),
            str(e.get("received_at_utc") or ""),
            str(e.get("record_key") or ""),
            int(e.get("version") or 1),
        ))
        inspected_shards = len(
            {str(r["rel_path"]) for r, _, _ in selected_rows}
            | {rp for _, _, _, rp in selected_chunk_envs}
        )
        meta = {
            "sampling_mode": sampling_mode,
            "total_indexed_rows": total_causal_rows,
            "inspected_rows": len(selected_rows) + len(selected_chunk_envs),
            "total_shards": total_shards,
            "inspected_shards": inspected_shards,
            "shard_errors": chunk_shard_errors,
        }
        return chosen, meta

    def query_decision_audits(
        self,
        *,
        engine: str,
        session_date_et: str,
        cutoff_utc: datetime,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if self.conn is None:
            return []
        try:
            tbl = self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_audit'").fetchone()
            if not tbl:
                return []
            clauses = ["engine = ?", "session_date_et = ?", "decided_at_utc <= ?"]
            params: list[Any] = [engine, session_date_et, cutoff_utc.astimezone(UTC).isoformat()]
            if status is not None:
                clauses.append("status = ?")
                params.append(status)
            rows = self.conn.execute(
                f"SELECT audit_id, engine, session_date_et, ticker, decided_at_utc, status, payload_json "
                f"FROM decision_audit WHERE {' AND '.join(clauses)} ORDER BY decided_at_utc ASC",
                params,
            ).fetchall()
        except sqlite3.Error:
            return []
        out: list[dict[str, Any]] = []
        for r in rows:
            dt = parse_ts_strict(r["decided_at_utc"])
            if dt is None or dt > cutoff_utc:
                continue
            payload = _parse_json_obj(r["payload_json"]) or {}
            out.append({
                "audit_id": r["audit_id"],
                "engine": r["engine"],
                "session_date_et": r["session_date_et"],
                "ticker": r["ticker"],
                "decided_at_utc": dt.isoformat(),
                "status": r["status"],
                "payload": payload,
            })
        return out

    def _discover_stream_kinds(self, session_date_et: str, *, strict: bool = False) -> list[str]:
        if self.conn is None:
            return []
        kinds = ["market_and_flow"]
        try:
            extra = self.conn.execute(
                """SELECT DISTINCT stream_kind
                     FROM (
                         SELECT stream_kind
                           FROM stream_health
                          WHERE session_date_et = ? AND stream_kind != 'market_and_flow'
                          LIMIT 20
                     )""",
                (session_date_et,),
            ).fetchall()
            for r in extra:
                sk = str(r[0])
                if sk and sk not in kinds:
                    kinds.append(sk)
        except sqlite3.Error:
            if strict:
                raise
        return kinds

    def query_stream_anomalies(self, *, session_date_et: str, cutoff_utc: datetime) -> list[dict[str, Any]]:
        if self.conn is None:
            return []
        cutoff_iso = cutoff_utc.astimezone(UTC).isoformat()
        try:
            rows = self.conn.execute(
                """SELECT recorded_at_utc, stream_kind, status, active_ticker, error_text
                     FROM stream_health
                    WHERE session_date_et = ? AND recorded_at_utc <= ?
                      AND status != 'market=CONNECTED|flow=CONNECTED'
                    LIMIT 100""",
                (session_date_et, cutoff_iso),
            ).fetchall()
            out = [dict(r) for r in rows]
            out.sort(key=lambda d: str(d.get("recorded_at_utc") or ""))
            return out
        except sqlite3.Error:
            return []

    def query_stream_anomalies_window(
        self,
        *,
        session_date_et: str,
        start_utc: datetime,
        end_utc: datetime,
        cutoff_utc: datetime,
        max_heartbeat_gap_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        eff_end_dt = min(end_utc.astimezone(UTC), cutoff_utc.astimezone(UTC))
        eff_start_dt = start_utc.astimezone(UTC)
        eff_end = eff_end_dt.isoformat()
        eff_start = eff_start_dt.isoformat()
        if self.conn is None:
            if self.status not in ("OK", "MISSING_ARCHIVE"):
                return [{
                    "recorded_at_utc": eff_start,
                    "stream_kind": "stream_health",
                    "status": "STREAM_HEALTH_UNKNOWN",
                    "active_ticker": "",
                    "error_text": f"archive_status:{self.status}",
                }]
            return []
        out: list[dict[str, Any]] = []
        seen: set[tuple[str, str, str, str]] = set()
        try:
            cutoff_iso = cutoff_utc.astimezone(UTC).isoformat()
            for sk in self._discover_stream_kinds(session_date_et, strict=True):
                rows = self.conn.execute(
                    """SELECT recorded_at_utc, stream_kind, status, active_ticker, error_text
                         FROM stream_health
                        WHERE session_date_et = ? AND stream_kind = ?
                          AND recorded_at_utc >= ? AND recorded_at_utc <= ?
                          AND (status != 'market=CONNECTED|flow=CONNECTED' OR COALESCE(error_text, '') != '')
                        LIMIT 50""",
                    (session_date_et, sk, eff_start, eff_end),
                ).fetchall()
                for r in rows:
                    item = dict(r)
                    k = (str(item.get("recorded_at_utc")), str(item.get("stream_kind")), str(item.get("status")), str(item.get("error_text")))
                    if k not in seen:
                        seen.add(k)
                        out.append(item)
                # Cross-window state carry-in: check latest state strictly prior to eff_start and within cutoff
                prev = self.conn.execute(
                    """SELECT recorded_at_utc, stream_kind, status, active_ticker, error_text
                         FROM stream_health
                        WHERE session_date_et = ? AND stream_kind = ?
                          AND recorded_at_utc < ? AND recorded_at_utc <= ?
                        ORDER BY recorded_at_utc DESC
                        LIMIT 1""",
                    (session_date_et, sk, eff_start, cutoff_iso),
                ).fetchone()
                prev_dt: datetime | None = None
                prev_tk = ""
                if prev is not None:
                    p_item = dict(prev)
                    p_status = str(p_item.get("status") or "")
                    p_err = str(p_item.get("error_text") or "")
                    prev_tk = str(p_item.get("active_ticker") or "")
                    prev_dt = parse_ts_strict(p_item.get("recorded_at_utc"))
                    if p_status != "market=CONNECTED|flow=CONNECTED" or p_err:
                        k = (str(p_item.get("recorded_at_utc")), str(p_item.get("stream_kind")), p_status, p_err)
                        if k not in seen:
                            seen.add(k)
                            out.append(p_item)
                if max_heartbeat_gap_seconds is not None:
                    hb_rows = self.conn.execute(
                        """SELECT recorded_at_utc, active_ticker
                             FROM stream_health
                            WHERE session_date_et = ? AND stream_kind = ?
                              AND recorded_at_utc >= ? AND recorded_at_utc <= ?
                            ORDER BY recorded_at_utc ASC""",
                        (session_date_et, sk, eff_start, eff_end),
                    ).fetchall()
                    checkpoints: list[tuple[datetime, str]] = []
                    if prev_dt is not None:
                        checkpoints.append((prev_dt, prev_tk))
                    for hr in hb_rows:
                        hdt = parse_ts_strict(hr[0])
                        if hdt is not None:
                            checkpoints.append((hdt, str(hr[1] or prev_tk)))
                    if checkpoints:
                        for i in range(len(checkpoints) - 1):
                            t0, tk0 = checkpoints[i]
                            t1, _ = checkpoints[i + 1]
                            gap_s = (t1 - t0).total_seconds()
                            if gap_s > max_heartbeat_gap_seconds and t1 >= eff_start_dt:
                                marker_at = max(t0, eff_start_dt).isoformat()
                                out.append({
                                    "recorded_at_utc": marker_at,
                                    "stream_kind": sk,
                                    "status": "HEARTBEAT_STALE",
                                    "active_ticker": tk0,
                                    "error_text": f"heartbeat_gap_s={gap_s:.1f}",
                                })
                        last_dt, last_tk = checkpoints[-1]
                        tail_gap_s = (eff_end_dt - last_dt).total_seconds()
                        if tail_gap_s > max_heartbeat_gap_seconds and eff_end_dt > last_dt:
                            out.append({
                                "recorded_at_utc": eff_end,
                                "stream_kind": sk,
                                "status": "HEARTBEAT_STALE",
                                "active_ticker": last_tk,
                                "error_text": f"heartbeat_gap_s={tail_gap_s:.1f}",
                            })
            out.sort(key=lambda d: str(d.get("recorded_at_utc") or ""))
            return out
        except sqlite3.Error as exc:
            self.shard_errors.append(f"stream_health_query_error:{type(exc).__name__}:{str(exc)[:120]}")
            return [{
                "recorded_at_utc": eff_start,
                "stream_kind": "stream_health",
                "status": "STREAM_HEALTH_UNKNOWN",
                "active_ticker": "",
                "error_text": f"sqlite_error:{type(exc).__name__}",
            }]

    def has_archive_gap_in_window(
        self,
        *,
        dataset: str,
        session_date_et: str,
        start_utc: datetime,
        end_utc: datetime,
        cutoff_utc: datetime,
        ticker: str | None = None,
        datasets: tuple[str, ...] | None = None,
        include_post_cutoff_audit: bool = False,
    ) -> bool | None:
        """Uncapped exact window overlap check across `archive_gaps` and compressed `archive_gap_chunks`.

        Returns:
            True  - at least one overlapping gap exists in `[start_utc, min(end_utc, cutoff_utc)]`.
            False - no overlapping gap found.
            None  - check failed (DB/chunk error); strict callers must fail closed.
        """
        if self.conn is None:
            return None
        ds_list = tuple(datasets) if datasets else (dataset,)
        ds_placeholders = ",".join("?" for _ in ds_list)
        eff_start = start_utc.astimezone(UTC).isoformat()
        eff_end = min(end_utc.astimezone(UTC), cutoff_utc.astimezone(UTC)).isoformat()
        cutoff_iso = cutoff_utc.astimezone(UTC).isoformat()
        want_tk = ticker.upper() if ticker is not None else None
        try:
            gap_cols = {
                str(r[1]) for r in self.conn.execute("PRAGMA table_info(archive_gaps)").fetchall()
            }
            if include_post_cutoff_audit:
                vis_clause = ""
                vis_params: tuple[Any, ...] = ()
            elif "first_observed_utc" in gap_cols:
                vis_clause = "AND COALESCE(first_observed_utc, created_at_utc) <= ?"
                vis_params = (cutoff_iso,)
            else:
                vis_clause = "AND created_at_utc <= ?"
                vis_params = (cutoff_iso,)

            if want_tk is not None:
                row = self.conn.execute(
                    f"""SELECT 1 FROM archive_gaps
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           AND ticker IN ('', '*', ?)
                           {vis_clause}
                           AND window_start_utc <= ?
                           AND (window_end_utc IS NULL OR window_end_utc >= ?)
                         LIMIT 1""",
                    (session_date_et, *ds_list, want_tk, *vis_params, eff_end, eff_start),
                ).fetchone()
            else:
                row = self.conn.execute(
                    f"""SELECT 1 FROM archive_gaps
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           {vis_clause}
                           AND window_start_utc <= ?
                           AND (window_end_utc IS NULL OR window_end_utc >= ?)
                         LIMIT 1""",
                    (session_date_et, *ds_list, *vis_params, eff_end, eff_start),
                ).fetchone()
            if row is not None:
                return True

            tbl = self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='archive_gap_chunks'"
            ).fetchone()
            if tbl is None:
                return False
            import research_archive as _ra

            if include_post_cutoff_audit:
                chunks = self.conn.execute(
                    f"""SELECT rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format
                          FROM archive_gap_chunks
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           AND (min_window_start_utc IS NULL OR min_window_start_utc <= ?)
                           AND (max_window_end_utc IS NULL OR max_window_end_utc >= ?)""",
                    (session_date_et, *ds_list, eff_end, eff_start),
                ).fetchall()
            else:
                chunks = self.conn.execute(
                    f"""SELECT rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format
                          FROM archive_gap_chunks
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           AND (min_window_start_utc IS NULL OR min_window_start_utc <= ?)
                           AND (max_window_end_utc IS NULL OR max_window_end_utc >= ?)""",
                    (session_date_et, *ds_list, eff_end, eff_start),
                ).fetchall()
            for ch in chunks:
                path = self.root_dir / str(ch["rel_path"])
                fmt = str(ch["storage_format"])
                if not path.is_file():
                    return None
                with _ra._open_chunk_text_read(path, fmt) as fh:
                    for raw_line in fh:
                        line = raw_line.strip()
                        if not line:
                            continue
                        g = json.loads(line)
                        if not isinstance(g, dict):
                            continue
                        if str(g.get("dataset") or "") not in ds_list:
                            continue
                        if want_tk is not None and str(g.get("ticker") or "").upper() not in ("", "*", want_tk):
                            continue
                        if not include_post_cutoff_audit:
                            g_vis = str(g.get("first_observed_utc") or g.get("created_at_utc") or "")
                            if g_vis and g_vis > cutoff_iso:
                                continue
                        g_start = str(g.get("window_start_utc") or "")
                        g_end = g.get("window_end_utc")
                        if g_start <= eff_end and (g_end is None or str(g_end) >= eff_start):
                            return True
            return False
        except Exception as exc:
            if isinstance(exc, (sqlite3.Error, OSError, EOFError, ValueError, RuntimeError)):
                return None
            if type(exc).__name__ == "ZstdError":
                return None
            raise

    def has_sampling_interval_in_window(
        self,
        *,
        dataset: str,
        session_date_et: str,
        start_utc: datetime,
        end_utc: datetime,
        cutoff_utc: datetime | None = None,
        ticker: str | None = None,
        datasets: tuple[str, ...] | None = None,
    ) -> bool | None:
        """Check whether quote coalescing/sampling overlaps `[start_utc, min(end_utc, cutoff_utc)]`.

        Returns:
            True  - coalescing interval overlaps window (tick completeness NOT guaranteed).
            False - no overlapping coalescing interval (or legacy archive without table).
            None  - check failed; strict callers must fail closed.
        """
        if self.conn is None:
            return None
        ds_list = tuple(datasets) if datasets else (dataset,)
        ds_placeholders = ",".join("?" for _ in ds_list)
        eff_start = start_utc.astimezone(UTC).isoformat()
        eff_end_dt = min(end_utc.astimezone(UTC), cutoff_utc.astimezone(UTC)) if cutoff_utc is not None else end_utc.astimezone(UTC)
        eff_end = eff_end_dt.isoformat()
        want_tk = ticker.upper() if ticker is not None else None
        try:
            tbl = self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='archive_sampling_intervals'"
            ).fetchone()
            if tbl is None:
                return False
            if want_tk is not None:
                row = self.conn.execute(
                    f"""SELECT 1 FROM archive_sampling_intervals
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           AND ticker IN ('', '*', ?)
                           AND window_start_utc <= ?
                           AND window_end_utc >= ?
                         LIMIT 1""",
                    (session_date_et, *ds_list, want_tk, eff_end, eff_start),
                ).fetchone()
            else:
                row = self.conn.execute(
                    f"""SELECT 1 FROM archive_sampling_intervals
                         WHERE session_date_et = ?
                           AND dataset IN ({ds_placeholders})
                           AND window_start_utc <= ?
                           AND window_end_utc >= ?
                         LIMIT 1""",
                    (session_date_et, *ds_list, eff_end, eff_start),
                ).fetchone()
            return row is not None
        except sqlite3.Error:
            return None

    def query_archive_gaps(self, *, session_date_et: str, cutoff_utc: datetime) -> list[dict[str, Any]]:
        if self.conn is None:
            return []
        cutoff_iso = cutoff_utc.astimezone(UTC).isoformat()
        core_datasets = (
            "pulse_option_quote",
            "pulse_index_tick",
            "flow_exit_observation",
            "flow_trades_poll",
            "gex_heatmap_5m",
            "gex_option_quote",
            "spx_gex_snapshot",
            "flow_ws_revision",
        )
        seen: set[tuple[Any, ...]] = set()
        out: list[dict[str, Any]] = []
        try:
            # Query per core dataset using idx_archive_gaps_lookup without full-table ORDER BY TEMP B-TREE.
            for ds in core_datasets:
                rows = self.conn.execute(
                    """SELECT dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc
                         FROM archive_gaps
                        WHERE session_date_et = ? AND dataset = ? AND created_at_utc <= ?
                        LIMIT 20""",
                    (session_date_et, ds, cutoff_iso),
                ).fetchall()
                for r in rows:
                    item = dict(r)
                    k = (item.get("dataset"), item.get("ticker"), item.get("gap_kind"), item.get("window_start_utc"), item.get("window_end_utc"), item.get("status"))
                    if k not in seen:
                        seen.add(k)
                        out.append(item)
            fallback_rows = self.conn.execute(
                """SELECT dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc
                     FROM archive_gaps
                    WHERE session_date_et = ? AND created_at_utc <= ?
                    LIMIT 50""",
                (session_date_et, cutoff_iso),
            ).fetchall()
            for r in fallback_rows:
                item = dict(r)
                k = (item.get("dataset"), item.get("ticker"), item.get("gap_kind"), item.get("window_start_utc"), item.get("window_end_utc"), item.get("status"))
                if k not in seen:
                    seen.add(k)
                    out.append(item)

            # Confirmed totals from SQLite metadata (kept separate from bounded sample list).
            legacy_rows_total = int(
                self.conn.execute(
                    "SELECT COUNT(*) FROM archive_gaps WHERE session_date_et = ? AND created_at_utc <= ?",
                    (session_date_et, cutoff_iso),
                ).fetchone()[0]
                or 0
            )
            chunk_rows_total = 0
            chunks_total = 0
            chunks_scanned = 0
            chunk_read_errors = 0

            # Also read compressed `archive_gap_chunks` so migrated archives never report zero gaps.
            tbl = self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='archive_gap_chunks'"
            ).fetchone()
            if tbl is not None:
                import research_archive as _ra

                cnt_row = self.conn.execute(
                    """SELECT COUNT(*), COALESCE(SUM(record_count), 0)
                         FROM archive_gap_chunks
                        WHERE session_date_et = ?
                          AND (min_created_at_utc IS NULL OR min_created_at_utc <= ?)""",
                    (session_date_et, cutoff_iso),
                ).fetchone()
                chunks_total = int(cnt_row[0] or 0)
                chunk_rows_total = int(cnt_row[1] or 0)

                chunks = self.conn.execute(
                    """SELECT dataset, rel_path, COALESCE(storage_format, 'jsonl.zst') AS storage_format
                         FROM archive_gap_chunks
                        WHERE session_date_et = ?
                          AND (min_created_at_utc IS NULL OR min_created_at_utc <= ?)""",
                    (session_date_et, cutoff_iso),
                ).fetchall()
                per_ds_cnt: dict[str, int] = {}
                total_chunk_kept = 0
                for ch in chunks:
                    ds_name = str(ch["dataset"])
                    is_core = ds_name in core_datasets
                    if (is_core and per_ds_cnt.get(ds_name, 0) >= 20 and total_chunk_kept >= 50) or (
                        not is_core and total_chunk_kept >= 50
                    ):
                        continue
                    chunks_scanned += 1
                    rel_p = str(ch["rel_path"])
                    path = self.root_dir / rel_p
                    if not path.is_file():
                        chunk_read_errors += 1
                        self.shard_errors.append(f"gap_chunk_missing:{rel_p}")
                        continue
                    try:
                        with _ra._open_chunk_text_read(path, str(ch["storage_format"])) as fh:
                            for raw_line in fh:
                                if (is_core and per_ds_cnt.get(ds_name, 0) >= 20 and total_chunk_kept >= 50) or (
                                    not is_core and total_chunk_kept >= 50
                                ):
                                    break
                                line = raw_line.strip()
                                if not line:
                                    continue
                                g = json.loads(line)
                                if not isinstance(g, dict):
                                    continue
                                g_cr = str(g.get("created_at_utc") or "")
                                if g_cr and g_cr > cutoff_iso:
                                    continue
                                k = (
                                    g.get("dataset"), g.get("ticker"), g.get("gap_kind"),
                                    g.get("window_start_utc"), g.get("window_end_utc"), g.get("status"),
                                )
                                if k in seen:
                                    continue
                                g_ds = str(g.get("dataset") or "")
                                if (g_ds in core_datasets and per_ds_cnt.get(g_ds, 0) < 20) or total_chunk_kept < 50:
                                    seen.add(k)
                                    out.append({
                                        "dataset": g.get("dataset"),
                                        "ticker": g.get("ticker"),
                                        "gap_kind": g.get("gap_kind"),
                                        "window_start_utc": g.get("window_start_utc"),
                                        "window_end_utc": g.get("window_end_utc"),
                                        "status": g.get("status"),
                                        "notes": g.get("notes") or "",
                                        "created_at_utc": g_cr,
                                    })
                                    per_ds_cnt[g_ds] = per_ds_cnt.get(g_ds, 0) + 1
                                    total_chunk_kept += 1
                    except Exception as exc:
                        chunk_read_errors += 1
                        self.shard_errors.append(f"gap_chunk_error:{rel_p}:{type(exc).__name__}")
                        continue
            out.sort(key=lambda d: (str(d.pop("created_at_utc", "") or ""), str(d.get("dataset") or ""), str(d.get("window_start_utc") or "")))
            for item in out:
                item.pop("created_at_utc", None)
            confirmed_total = legacy_rows_total + chunk_rows_total
            self.last_archive_gaps_summary = {
                "sample_count": len(out),
                "confirmed_total_gaps": confirmed_total,
                "legacy_rows_total": legacy_rows_total,
                "chunk_rows_total": chunk_rows_total,
                "chunks_total": chunks_total,
                "chunks_scanned": chunks_scanned,
                "chunk_read_errors": chunk_read_errors,
                "truncated": confirmed_total > len(out) or chunk_read_errors > 0,
                "error": None,
            }
            return out
        except sqlite3.Error as exc:
            err_txt = f"archive_gaps_query_error:{type(exc).__name__}:{str(exc)[:120]}"
            self.shard_errors.append(err_txt)
            self.last_archive_gaps_summary = {
                "sample_count": 0,
                "confirmed_total_gaps": None,
                "legacy_rows_total": None,
                "chunk_rows_total": None,
                "chunks_total": None,
                "chunks_scanned": 0,
                "chunk_read_errors": 0,
                "truncated": True,
                "error": err_txt,
            }
            return []

    def _count_shards_indexed(
        self,
        *,
        dataset: str,
        session_date_et: str,
        cutoff_utc: datetime,
        ticker: str | None = None,
    ) -> tuple[int, str | None]:
        """Count causally visible records (both `event_at_utc <= cutoff` and `received_at_utc <= cutoff`)."""
        if self.conn is None:
            return 0, None
        import research_archive as _ra

        cutoff_dt = cutoff_utc.astimezone(UTC)
        cutoff_iso = cutoff_dt.isoformat()
        want_tk = ticker.upper() if ticker is not None else None
        total = 0
        max_ev: str | None = None

        def _bump_max(cand: str | None) -> None:
            nonlocal max_ev
            if cand and (max_ev is None or str(cand) > str(max_ev)):
                max_ev = str(cand)

        try:
            shard_cols = {str(c[1]) for c in self.conn.execute("PRAGMA table_info(shards)").fetchall()}
            has_mode = "index_mode" in shard_cols
            has_rc_bounds = "max_received_at_utc" in shard_cols

            # 1) Legacy record-indexed shards
            rec_clauses = [
                "dataset = ?",
                "session_date_et = ?",
                "state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                "(min_event_at_utc IS NULL OR min_event_at_utc <= ?)",
            ]
            rec_params: list[Any] = [dataset, session_date_et, cutoff_iso]
            if want_tk is not None:
                rec_clauses.insert(2, "ticker = ?")
                rec_params.insert(2, want_tk)
            if has_mode:
                rec_clauses.append("COALESCE(index_mode, 'record') = 'record'")
            sel_rc = "min_received_at_utc, max_received_at_utc" if has_rc_bounds else "NULL AS min_received_at_utc, NULL AS max_received_at_utc"
            legacy_shards = self.conn.execute(
                f"""SELECT shard_id, record_count, max_event_at_utc, {sel_rc}
                      FROM shards
                     WHERE {' AND '.join(rec_clauses)}""",
                rec_params,
            ).fetchall()
            for ls in legacy_shards:
                s_max_ev = ls["max_event_at_utc"]
                s_min_rc = ls["min_received_at_utc"]
                s_max_rc = ls["max_received_at_utc"]
                if s_min_rc and str(s_min_rc) > cutoff_iso:
                    continue
                if s_max_ev and s_max_rc and str(s_max_ev) <= cutoff_iso and str(s_max_rc) <= cutoff_iso:
                    total += int(ls["record_count"] or 0)
                    _bump_max(str(s_max_ev))
                else:
                    rrow = self.conn.execute(
                        """SELECT COUNT(*), MAX(event_at_utc)
                             FROM records
                            WHERE shard_id = ? AND event_at_utc <= ? AND received_at_utc <= ?""",
                        (str(ls["shard_id"]), cutoff_iso, cutoff_iso),
                    ).fetchone()
                    if rrow and int(rrow[0] or 0) > 0:
                        total += int(rrow[0])
                        _bump_max(rrow[1])

            # 2) Tier 1 chunk-indexed shards
            if has_mode:
                tbl = self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='shard_tickers'").fetchone()
                if want_tk is not None and tbl is not None:
                    chunk_rows = self.conn.execute(
                        """SELECT s.rel_path, COALESCE(s.storage_format, 'jsonl.gz') AS storage_format,
                                  st.record_count, st.max_event_at_utc, st.min_received_at_utc, st.max_received_at_utc
                             FROM shard_tickers st
                             JOIN shards s ON s.shard_id = st.shard_id
                            WHERE s.dataset = ? AND s.session_date_et = ?
                              AND s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                              AND COALESCE(s.index_mode, 'record') = 'chunk'
                              AND st.ticker = ?
                              AND (st.min_event_at_utc IS NULL OR st.min_event_at_utc <= ?)""",
                        (dataset, session_date_et, want_tk, cutoff_iso),
                    ).fetchall()
                else:
                    c_clauses = [
                        "dataset = ?",
                        "session_date_et = ?",
                        "state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                        "COALESCE(index_mode, 'record') = 'chunk'",
                        "(min_event_at_utc IS NULL OR min_event_at_utc <= ?)",
                    ]
                    c_params: list[Any] = [dataset, session_date_et, cutoff_iso]
                    if want_tk is not None:
                        c_clauses.insert(2, "ticker = ?")
                        c_params.insert(2, want_tk)
                    chunk_rows = self.conn.execute(
                        f"""SELECT rel_path, COALESCE(storage_format, 'jsonl.gz') AS storage_format,
                                   record_count, max_event_at_utc,
                                   {sel_rc}
                              FROM shards
                             WHERE {' AND '.join(c_clauses)}""",
                        c_params,
                    ).fetchall()
                for cr in chunk_rows:
                    c_max_ev = cr["max_event_at_utc"]
                    c_min_rc = cr["min_received_at_utc"]
                    c_max_rc = cr["max_received_at_utc"]
                    if c_min_rc and str(c_min_rc) > cutoff_iso:
                        continue
                    if c_max_ev and c_max_rc and str(c_max_ev) <= cutoff_iso and str(c_max_rc) <= cutoff_iso:
                        total += int(cr["record_count"] or 0)
                        _bump_max(str(c_max_ev))
                    else:
                        full = self.root_dir / str(cr["rel_path"])
                        if not full.is_file():
                            continue
                        try:
                            envs = _ra.read_chunk_envelopes(full, str(cr["storage_format"]), ticker=want_tk, end_utc=cutoff_iso)
                        except (OSError, EOFError, ValueError, _ra.ResearchArchiveError):
                            continue
                        for env in envs:
                            ev_dt = parse_ts_strict(env.get("event_at_utc"))
                            rc_dt = parse_ts_strict(env.get("received_at_utc"))
                            if ev_dt is not None and rc_dt is not None and ev_dt <= cutoff_dt and rc_dt <= cutoff_dt:
                                total += 1
                                _bump_max(ev_dt.isoformat())
            return total, max_ev
        except sqlite3.Error:
            return 0, None

    def engine_scan_coverage(self, *, session_date_et: str, cutoff_utc: datetime) -> dict[str, dict[str, Any]]:
        """Summarize observable monitoring/scan coverage for zero-trade clarity."""
        audit_map = {"spx_vertical": "spx_vertical", "gex_buyer": "gex_buyer", "flow": "flow_monitor", "pulse_t3": "pulse_t3"}
        cov: dict[str, dict[str, Any]] = {}
        for eng, audit_eng in audit_map.items():
            audits = self.query_decision_audits(engine=audit_eng, session_date_et=session_date_et, cutoff_utc=cutoff_utc)
            if audits:
                cov[eng] = {
                    "monitoring_known": True,
                    "audit_events_count": len(audits),
                    "last_audit_at_utc": audits[-1]["decided_at_utc"],
                    "status_note": f"已核实 {len(audits)} 条扫描/盯市审计记录",
                }
            elif eng == "pulse_t3":
                tick_cnt, last_ev = self._count_shards_indexed(
                    dataset="pulse_index_tick",
                    session_date_et=session_date_et,
                    cutoff_utc=cutoff_utc,
                    ticker="SPX",
                )
                if tick_cnt > 0:
                    cov[eng] = {
                        "monitoring_known": True,
                        "audit_events_count": 0,
                        "last_audit_at_utc": last_ev,
                        "status_note": f"已核实 {tick_cnt} 条 Pulse SPX tick 归档（未单列零开仓审计）",
                    }
                else:
                    cov[eng] = {"monitoring_known": False, "audit_events_count": 0, "last_audit_at_utc": None, "status_note": "监控状态未知（无当日归档）"}
            elif eng == "gex_buyer":
                hm_cnt, last_ev = self._count_shards_indexed(
                    dataset="gex_heatmap_5m",
                    session_date_et=session_date_et,
                    cutoff_utc=cutoff_utc,
                )
                if hm_cnt > 0:
                    cov[eng] = {
                        "monitoring_known": False,
                        "audit_events_count": 0,
                        "last_audit_at_utc": last_ev,
                        "status_note": f"仅有 {hm_cnt} 条 Heatmap 记录但缺扫描拒绝审计，当日扫描覆盖未核实",
                    }
                else:
                    cov[eng] = {"monitoring_known": False, "audit_events_count": 0, "last_audit_at_utc": None, "status_note": "监控状态未知（无当日扫描审计与开仓记录）"}
            else:
                cov[eng] = {"monitoring_known": False, "audit_events_count": 0, "last_audit_at_utc": None, "status_note": "监控状态未知（未见当日归档扫描记录）"}
        return cov


def _extract_gex_scale_out_map(
    reader: ResearchIndexReader,
    session_dates: list[str],
    cutoff_utc: datetime,
) -> dict[str, list[dict[str, Any]]]:
    """Map GEX Buyer simulation_id -> SHADOW_SCALE_OUT events decided <= cutoff_utc."""
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for sess in sorted(set(session_dates)):
        audits = reader.query_decision_audits(engine="gex_buyer", session_date_et=sess, cutoff_utc=cutoff_utc, status="MARK_1M")
        for a in audits:
            events = a["payload"].get("shadow_events") or []
            for ev in events:
                if isinstance(ev, dict) and ev.get("status") == "SHADOW_SCALE_OUT" and ev.get("simulation_id"):
                    out[str(ev["simulation_id"])].append({
                        "decided_at_utc": a["decided_at_utc"],
                        "event_date_et": parse_et_day(a["decided_at_utc"]) or sess,
                        "sold_qty": ev.get("sold_qty"),
                        "remaining_qty": ev.get("remaining_qty"),
                        "exit_price": ev.get("exit_price"),
                        "spot": ev.get("exit_spot"),
                        "net_pnl_usd": to_float(ev.get("realized_pnl_usd")),
                        "reason": ev.get("reason"),
                    })
    return out


def _reconstruct_flow_state_as_of(
    reader: ResearchIndexReader,
    flow_rows: list[dict[str, Any]],
    *,
    session_date_et: str,
    cutoff_utc: datetime,
) -> dict[str, dict[str, Any]]:
    """Reconstruct open/post-cutoff Flow position state strictly from causal archived marks <= cutoff_utc."""
    candidates: list[dict[str, Any]] = []
    sessions_needed: set[str] = set()
    for raw in flow_rows:
        pid = str(raw.get("position_id") or "").strip()
        opened_dt = parse_ts_strict(raw.get("opened_at"))
        if not pid or opened_dt is None or opened_dt > cutoff_utc:
            continue
        raw_status = str(raw.get("status") or "").strip().upper()
        closed_dt = parse_ts_strict(raw.get("closed_at")) if raw.get("closed_at") is not None else None
        is_closed_at_t = raw_status == "CLOSED" and closed_dt is not None and closed_dt <= cutoff_utc
        if is_closed_at_t:
            continue
        candidates.append(raw)
        if raw.get("session_date_et"):
            sessions_needed.add(str(raw["session_date_et"]))
        sessions_needed.add(session_date_et)

    if not candidates or reader.conn is None:
        return {}

    obs_by_pid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for sess in sorted(s for s in sessions_needed if s <= session_date_et):
        try:
            envs = reader.query_records(
                dataset="flow_exit_observation",
                session_date_et=sess,
                cutoff_utc=cutoff_utc,
                latest_only=False,
            )
        except sqlite3.Error:
            envs = []
        for env in envs:
            payload = env.get("payload")
            if isinstance(payload, dict) and payload.get("position_id"):
                obs_by_pid[str(payload["position_id"])].append(env)

    cfg = FlowConfig()
    expected_cfg = json.loads(json.dumps(asdict(cfg)))
    out: dict[str, dict[str, Any]] = {}
    for raw in candidates:
        pid = str(raw["position_id"])
        opened_dt = parse_ts_strict(raw.get("opened_at"))
        open_quote_dt = parse_ts_strict(raw.get("open_quote_at"))
        entry_ask = to_float(raw.get("entry_ask_usd"))
        if opened_dt is None or open_quote_dt is None or entry_ask is None or entry_ask <= 0:
            continue
        if not (0.0 <= (opened_dt - open_quote_dt).total_seconds() <= cfg.max_quote_age_sec):
            continue

        ver = str(raw.get("strategy_version") or LEGACY_STRATEGY_VERSION)
        is_legacy = ver == LEGACY_STRATEGY_VERSION
        expected_schema = 1 if is_legacy else 2
        expected_strategy = LEGACY_STRATEGY_VERSION if is_legacy else STRATEGY_VERSION
        expected_sym = str(raw.get("contract_symbol") or "")

        envs = obs_by_pid.get(pid) or []
        if not envs:
            continue

        sortable: list[tuple[datetime, dict[str, Any]]] = []
        parse_ok = True
        for env in envs:
            r_dt = parse_ts_strict(env.get("received_at_utc"))
            if r_dt is None or r_dt > cutoff_utc:
                parse_ok = False
                break
            sortable.append((r_dt, env))
        if not parse_ok or not sortable:
            continue
        sortable.sort(key=lambda item: item[0])

        state = {
            "entry_ask_usd": entry_ask,
            "peak_bid_usd": entry_ask,
            "stop_hits": 0,
            "trailing_armed": False,
            "expiration": str(raw.get("expiration") or session_date_et),
            "session_date_et": str(raw.get("session_date_et") or session_date_et),
        }
        prev: datetime | None = None
        last_check = opened_dt
        chain_valid = True
        for checked, env in sortable:
            stamp = parse_ts_strict(env.get("event_at_utc"))
            meta = env.get("metadata")
            payload = env.get("payload")
            if stamp is None or not isinstance(meta, dict) or not isinstance(payload, dict):
                chain_valid = False
                break
            if (
                meta.get("schema") != expected_schema
                or payload.get("strategy") != expected_strategy
                or payload.get("config") != expected_cfg
                or payload.get("position_id") != pid
                or payload.get("contract_symbol") != expected_sym
            ):
                chain_valid = False
                break
            prior_raw = payload.get("previous_quote_at")
            if prior_raw is not None:
                prior = parse_ts_strict(prior_raw)
                if prior is None:
                    chain_valid = False
                    break
            else:
                prior = None
            if (
                prior != prev
                or (prev is not None and stamp <= prev)
                or stamp < opened_dt
                or not (0.0 < (checked - last_check).total_seconds() <= 90.0)
                or not (0.0 <= (checked - stamp).total_seconds() <= cfg.max_exit_quote_age_sec)
            ):
                chain_valid = False
                break
            bid = to_float(payload.get("bid"))
            ask = to_float(payload.get("ask"))
            if bid is None or ask is None or bid <= 0.0 or ask <= 0.0 or ask < bid:
                chain_valid = False
                break
            dec = evaluate_flow_exit(state, bid, checked, cfg, ask_usd=ask)
            if payload.get("baseline_reason") != dec.reason or dec.should_exit:
                chain_valid = False
                break
            prev, last_check = stamp, checked
            state["peak_bid_usd"] = dec.next_peak_bid_usd
            state["stop_hits"] = dec.next_stop_hits
            state["trailing_armed"] = dec.next_trailing_armed

        if not chain_valid or prev is None:
            continue

        pk = float(state["peak_bid_usd"])
        pk_roi = float(round_cents((Decimal(str(pk)) - Decimal(str(entry_ask))) / Decimal(str(entry_ask)) * Decimal(100)))
        armed = bool(state["trailing_armed"])
        out[pid] = {
            "peak_option_price": pk,
            "peak_roi_pct": pk_roi,
            "stop_confirm_hits": int(state["stop_hits"]),
            "trailing_active": armed,
            "trailing_stop_display": "已武装(+50%->20pp/底+30%)" if armed else "未武装",
            "state_source": "ARCHIVED_MARK_RECONSTRUCTED",
            "reconstructed_marks_count": len(sortable),
        }
    return out


def collect_session_snapshot(
    *,
    state_dir: Path | str,
    session_date_et: str,
    cutoff_utc: datetime,
) -> dict[str, Any]:
    """Load and normalize all 4 shadow ledgers & indexed research evidence as of `cutoff_utc`."""
    state_root = Path(state_dir)
    engine_raw: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    gex_dates = [session_date_et]
    for engine in ENGINE_ORDER:
        meta, raw_rows = _load_positions_ro(engine, state_root / ENGINE_SPECS[engine]["db"])
        engine_raw[engine] = (meta, raw_rows)
        if engine == "gex_buyer":
            for raw in raw_rows:
                od = parse_et_day(raw.get("opened_at"))
                if od and od != session_date_et:
                    gex_dates.append(od)

    reader = ResearchIndexReader(state_root / "research")
    try:
        gex_scale_map = _extract_gex_scale_out_map(reader, gex_dates, cutoff_utc)
        flow_recon_map = _reconstruct_flow_state_as_of(
            reader,
            engine_raw["flow"][1],
            session_date_et=session_date_et,
            cutoff_utc=cutoff_utc,
        )
        scan_cov = reader.engine_scan_coverage(session_date_et=session_date_et, cutoff_utc=cutoff_utc)
        stream_anomalies = reader.query_stream_anomalies(session_date_et=session_date_et, cutoff_utc=cutoff_utc)
        archive_gaps = reader.query_archive_gaps(session_date_et=session_date_et, cutoff_utc=cutoff_utc)
        archive_gaps_summary = dict(reader.last_archive_gaps_summary)
        shard_errors = list(reader.shard_errors)
    finally:
        reader.close()

    engine_meta: dict[str, Any] = {}
    trades: list[dict[str, Any]] = []
    warnings: list[str] = []
    seen_keys: set[str] = set()

    if reader.status not in ("OK", "MISSING_ARCHIVE"):
        warnings.append(f"研究归档索引异常（{reader.status}）：{reader.error}")
    if shard_errors:
        warnings.append(f"研究归档分片损坏（{len(shard_errors)} 处）：{shard_errors[0]}")

    for engine in ENGINE_ORDER:
        meta, raw_rows = engine_raw[engine]
        if meta["status"] != "OK":
            warnings.append(f"{ENGINE_SPECS[engine]['label']} 读取异常（{meta['status']}）：{meta['error']}")
        eng_cov = scan_cov.get(engine, {})
        meta["monitoring_known"] = bool(eng_cov.get("monitoring_known"))
        meta["monitoring_note"] = eng_cov.get("status_note")
        engine_meta[engine] = meta

        for raw in raw_rows:
            nid = str(raw.get("position_id") if engine == "flow" else raw.get("id") or "")
            so_events = gex_scale_map.get(nid, []) if engine == "gex_buyer" else []
            f_rec = flow_recon_map.get(nid) if engine == "flow" else None
            try:
                norm, warn = _normalize_single_trade(
                    engine,
                    raw,
                    session_date_et=session_date_et,
                    cutoff_utc=cutoff_utc,
                    scale_out_events=so_events,
                    flow_recon=f_rec,
                )
            except Exception as exc:
                warnings.append(f"{ENGINE_SPECS[engine]['label']} 记录规范化异常（{nid or 'UNKNOWN'}）：{type(exc).__name__}: {str(exc)[:120]}")
                continue
            if warn:
                warnings.append(warn)
            if norm is None:
                continue
            tk = norm["trade_key"]
            if tk in seen_keys:
                warnings.append(f"重复交易键冲突：{tk}")
                norm["status_as_of"] = "DUPLICATE_KEY_CONFLICT"
            seen_keys.add(tk)
            trades.append(norm)

    # Stable chronological sort
    trades.sort(key=lambda t: (str(t["entry"].get("decided_at") or ""), ENGINE_ORDER.index(t["engine"]), t["native_id"]))

    return {
        "session_date_et": session_date_et,
        "cutoff_utc": cutoff_utc.astimezone(UTC).isoformat(),
        "state_dir": str(state_root),
        "research_archive": {
            "status": reader.status,
            "error": reader.error,
            "shard_errors_count": len(shard_errors),
            "shard_errors": shard_errors[:10],
        },
        "engine_coverage": engine_meta,
        "stream_anomalies": stream_anomalies,
        "archive_gaps": archive_gaps,
        "archive_gaps_summary": archive_gaps_summary,
        "trades": trades,
        "warnings": warnings,
    }
