"""Timed, read-only Unusual Options Flow x GEX Attribution monitor.

Polls Nightwatch `GET /v1/flow/trades` (limit <= 25) every 2 minutes during
09:35-15:50 ET (clamped cleanly on NYSE 13:00 ET early-close sessions), reuses
fresh 5-minute GEX Heatmap snapshots cached by Engine 2 before fetching 1-unit
snapshots on demand, simulates Ask fills / Bid exits in `MAIN` + `F1_SHADOW`
ledgers (`state/flow_book.sqlite3`), and routes alerts to Discord `#flow`.

Never submits broker orders.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
from collections.abc import Callable
import contextlib
import fcntl
import json
import math
import sqlite3
import sys
import time as wall_time
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from quote_health import QuoteHealth, WideSpreadHoldTracker
import flow_evidence as evidence
import research_archive as ra
import shared_heatmap_cache as shc
from discord_notifier import DeliveryError, deliver
from flow_ict import (MINUTE, PAGE_LIMIT, SIGNAL_TTL, TruncatedWindow,
                      apply_exhaustion, bucket_end, stock_window)
from research_backfill import BackfillRunner
from flow_revisions import aggregate_key, revision_rank, scan_candidates
from flow_paper import (
    DEFAULT_DECISION_LOG,
    F1_CAPACITY_REASONS,
    DAILY_LOSS_LIMIT_USD, ICT_DAILY_UNITS, ICT_REQUEST_UNITS, MAX_DAILY_MAIN,
    FlowBook,
    FlowBookError,
    OPTION_FEE_PER_CONTRACT_SIDE,
    append_decision_log,
)
from flow_strategy import (
    STRATEGY_VERSION,
    FlowAlert,
    FlowConfig,
    classify_gex_3d,
    classify_flow_conviction,
    compute_flow_quantity,
    evaluate_flow_exit,
    execution_gate,
    extract_flow_rows,
    hard_filter,
    is_narrow_entry,
    normalize_flow_trade,
    visible_flow_row,
    parse_ts_tz,
    validate_completed_heatmap_payload,
)
from market_calendar import is_nyse_early_close, is_nyse_trading_day, nyse_flat_by_hm
from market_monitor import DataUnavailable, assert_discover
from nightwatch_client import NightwatchClient, NightwatchError

ET = ZoneInfo("America/New_York")
LOCK_PATH = Path("state/flow_engine.lock")
SHARED_HEATMAP_DB = Path("state/gex_buyer_snapshots.sqlite3")
QUOTA_WARN_THRESHOLD = 15000
QUOTA_PAUSE_ENTRIES_THRESHOLD = 3000


class FlowStockFeed:
    """Opt-in single date-page sampling. Never fetch on the quote/exit path."""

    def __init__(self, discover: dict, book: FlowBook):
        permissions, _ = BackfillRunner._parse_capabilities(discover["data"])
        self.enabled = permissions.get("stocks.stocks_bars", False)
        self.book = book
        self.end = None
        self.windows = {}
        self.status = {}
        self.unsupported_tickers = set()

    def observation(self, row, now):
        end = bucket_end(now)
        tk = row["ticker"]
        if not self.enabled:
            return "NO_PERMISSION", None
        if (parse_ts_tz(row["opened_at"]) or now) > end - 10 * MINUTE or (end.hour, end.minute) < (9, 55):
            return "NOT_ELIGIBLE", None
        if now - end > SIGNAL_TTL:
            return "EXPIRED", None
        if self.end != end:
            return "PENDING", None
        status = self.status.get(tk, "UNAVAILABLE")
        return status, (self.windows.get(tk) if status == "READY" else None)

    def refresh(self, client, rows, flat_cutoff, *, urgent_ids=(), clock=lambda: datetime.now(ET)):
        now = clock().astimezone(ET)
        end = bucket_end(now)
        if self.end is None or end.date() != self.end.date():
            self.unsupported_tickers.clear()
        if end != self.end:
            self.end, self.windows, self.status = end, {}, {}
        # The next mark, not the current one, can use this response.
        next_mark = _next_tick(now, interval_seconds=30)
        if (not self.enabled or not is_nyse_trading_day(now.date())
                or (now.hour, now.minute) < (9, 55) or next_mark > end + SIGNAL_TTL
                or next_mark.time() >= flat_cutoff):
            return
        day = end.date().isoformat()
        eligible = [r for r in rows if r["ledger"] == "MAIN"
                    and (parse_ts_tz(r["opened_at"]) or now) <= end - 10 * MINUTE]
        healthy = list(dict.fromkeys(r["ticker"] for r in eligible if r["position_id"] not in urgent_ids))
        for row in eligible:
            if row["ticker"] not in healthy:
                self.status[row["ticker"]] = "URGENT_BLOCKED"
                self.windows.pop(row["ticker"], None)
        pause_key = "ict_pause:" + day
        paused = self.book.get_meta(pause_key)
        pending = []
        for tk in healthy:
            if tk in self.status:
                continue
            if paused:
                self.status[tk] = paused
            elif tk in self.unsupported_tickers or self.book.get_meta(f"ict_404:{day}:{tk}"):
                self.status[tk] = "UNSUPPORTED"
            elif self.book.sampled_ict(day, tk):
                self.status[tk] = "ALREADY_SAMPLED"
            else:
                pending.append(tk)
        if not pending:
            return
        # NVDA rejected ISO timestamps. Never poll date pages repeatedly.
        deadline = min(now.timestamp() + 8, next_mark.timestamp() - 10)
        for ticker in pending:
            self.status[ticker] = "SCHEDULE_BLOCKED"
        for ticker in pending[:2]:
            if clock().timestamp() >= deadline:
                break
            if (not client.monthly_remaining
                    or client.monthly_remaining - ICT_REQUEST_UNITS < QUOTA_WARN_THRESHOLD):
                self.status[ticker] = "QUOTA_GUARD"
                continue
            try:
                if not self.book.reserve_ict(end, ticker):
                    self.status[ticker] = "QUOTA_GUARD"
                    continue
                self.status[ticker] = "UNAVAILABLE"
                body = client.stock_bars(
                    ticker, {"interval": "1m", "from": day, "to": day, "limit": PAGE_LIMIT},
                    max_attempts=1, deadline_ts=deadline)
                self.windows[ticker] = stock_window(body, ticker, now, clock())
                self.status[ticker] = "READY"
            except TruncatedWindow:
                self.status[ticker] = "TRUNCATED"
                self.book.set_meta(pause_key, "TRUNCATED")
                break
            except NightwatchError as exc:
                if exc.status_code == 404:
                    self.status[ticker] = "UNSUPPORTED"
                    self.unsupported_tickers.add(ticker)
                    self.book.set_meta(f"ict_404:{day}:{ticker}", "1")
                    continue
                if exc.status_code in (400, 422):
                    self.status[ticker] = "WINDOW_REJECTED"
                    self.book.set_meta(pause_key, "WINDOW_REJECTED")
                elif exc.status_code in (401, 403):
                    self.enabled = False
                    self.status[ticker] = "NO_PERMISSION"
                elif exc.error_code == "QUOTA_EXHAUSTED":
                    self.status[ticker] = "QUOTA_GUARD"
                    self.book.set_meta(pause_key, "QUOTA_GUARD")
                break
            except (OSError, sqlite3.Error):
                self.status[ticker] = "UNAVAILABLE"
                break
            except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                continue


def read_shared_heatmap_snapshot(
    ticker: str,
    session_date_et: str,
    now_et: datetime,
    *,
    shared_db: Path = SHARED_HEATMAP_DB,
    max_age_sec: float = 360.0,
) -> dict[str, Any] | None:
    """Read a fresh, completed Heatmap snapshot cached by Engine 2 without spending quota."""
    if not shared_db.exists():
        return None
    try:
        uri = f"file:{shared_db.resolve()}?mode=ro"
        with contextlib.closing(sqlite3.connect(uri, uri=True)) as conn:
            rows = conn.execute(
                "SELECT payload FROM snapshots WHERE ticker = ? AND session_date_et = ? "
                "ORDER BY bucket_at DESC LIMIT 6",
                (ticker.upper(), session_date_et),
            ).fetchall()
    except sqlite3.Error:
        return None
    for (raw_json,) in rows:
        try:
            payload = json.loads(raw_json)
        except ValueError:
            continue
        ok, _why, _ts = validate_completed_heatmap_payload(
            payload,
            expected_ticker=ticker.upper(),
            session_date_et=session_date_et,
            now_et=now_et,
            max_lag_min=max_age_sec / 60.0,
        )
        if ok:
            return payload
    return None


class HeatmapCache:
    """In-memory + shared SQLite Heatmap snapshot cache to minimize API units."""

    def __init__(
        self,
        shared_db: Path = SHARED_HEATMAP_DB,
        *,
        ttl_seconds: float = 300.0,
        shared_cache_db: Path | None = None,
    ):
        self.shared_db = shared_db
        self.ttl_seconds = ttl_seconds
        if shared_cache_db is not None:
            self.shared_cache_db: Path | None = Path(shared_cache_db)
        elif shared_db == SHARED_HEATMAP_DB:
            self.shared_cache_db = self.shared_db.parent / "shared_heatmap_cache.sqlite3"
        else:
            # Explicit custom shared_db keeps isolated unit-test behavior unless shared_cache_db is provided
            self.shared_cache_db = None
        self._mem: dict[str, tuple[datetime, dict[str, Any]]] = {}
        self._receipts = {}
        self.last_receipt = None

    def get(
        self,
        client: NightwatchClient,
        ticker: str,
        session_date_et: str,
        now_et: datetime,
        *,
        max_lag_min: float = 13.0,
    ) -> dict[str, Any] | None:
        tk = ticker.upper()
        self.last_receipt = None
        cached = self._mem.get(tk)
        if cached is not None:
            fetched_at, payload = cached
            ok_mem, _why, _ts = validate_completed_heatmap_payload(
                payload,
                expected_ticker=tk,
                session_date_et=session_date_et,
                now_et=now_et,
                max_lag_min=max_lag_min,
            )
            if ok_mem and (now_et - fetched_at).total_seconds() <= self.ttl_seconds:
                if tk in self._receipts:
                    self.last_receipt = (*self._receipts[tk], True)
                return payload
            self._mem.pop(tk, None)
            self._receipts.pop(tk, None)

        source = "gex_buyer"
        shared = read_shared_heatmap_snapshot(
            tk,
            session_date_et,
            now_et,
            shared_db=self.shared_db,
            max_age_sec=min(self.ttl_seconds + 60.0, max_lag_min * 60.0),
        )
        if shared is None and self.shared_cache_db is not None:
            mm_db = self.shared_cache_db.parent / "market_monitor.sqlite3"
            latest = shc.read_latest_completed_snapshot(
                tk,
                session_date_et,
                now_et,
                max_age_sec=min(self.ttl_seconds + 60.0, max_lag_min * 60.0),
                shared_db=self.shared_cache_db,
                gex_db=self.shared_db,
                mm_db=mm_db,
            )
            if latest is not None:
                cand_payload = latest[0]
                ok_shared, _why_shared, _ts_shared = validate_completed_heatmap_payload(
                    cand_payload,
                    expected_ticker=tk,
                    session_date_et=session_date_et,
                    now_et=now_et,
                    max_lag_min=max_lag_min,
                )
                if ok_shared:
                    shared = cand_payload
                    source = latest[2]
        if shared is not None:
            self._receipts[tk] = (source, evidence.utc_now())
            self.last_receipt = (*self._receipts[tk], False)
            self._mem[tk] = (now_et, shared)
            return shared

        try:
            payload = client.heatmap_snapshot_for(tk)
            received_at = evidence.utc_now()
        except NightwatchError:
            return None
        ok_rest, _why, _ts = validate_completed_heatmap_payload(
            payload,
            expected_ticker=tk,
            session_date_et=session_date_et,
            now_et=now_et,
            max_lag_min=max_lag_min,
        )
        if ok_rest and isinstance(payload, dict):
            self._receipts[tk] = ("flow_monitor", received_at)
            self.last_receipt = (*self._receipts[tk], False)
            self._mem[tk] = (now_et, payload)
            if self.shared_cache_db is not None:
                shc.put_completed_snapshot(tk, payload, now_et, source="flow_monitor", db_path=self.shared_cache_db)
            return payload
        return None


class _QuoteMap(dict):
    """Preserve per-response receipt times across batches and the existing retry."""
    def __init__(self):
        super().__init__()
        self.receipts = {}


def _fetch_quotes_map(
    client: NightwatchClient,
    symbols: list[str],
    *,
    priority=(),
    retry_delay_sec: float = 1.0,
    sleep_fn: Callable[[float], None] = wall_time.sleep,
) -> dict[str, dict[str, Any]]:
    unique = list(dict.fromkeys(str(s).strip().upper().split(":")[-1] for s in symbols if s))
    out = _QuoteMap()
    for idx in range(0, len(unique), 50):
        chunk = unique[idx : idx + 50]
        resp = client.option_quotes_batch(chunk)
        received_at = evidence.utc_now()
        if not isinstance(resp, dict) or not isinstance(resp.get("_meta", {}), dict) or resp.get("_meta", {}).get("stale"):
            raise NightwatchError("option quotes response stale or invalid")
        data = resp.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("quotes"), list):
            raise NightwatchError("option quotes response shape unverified")
        for quote in data["quotes"]:
            if isinstance(quote, dict) and quote.get("contract_symbol"):
                sym = str(quote["contract_symbol"]).strip().upper().split(":")[-1]
                out[sym] = quote
                out.receipts[sym] = received_at
        missing = [s for s in chunk if s not in out]
        # Spend the existing retry on MAIN first. F1-only misses must not delay MAIN.
        if priority:
            missing = [sym for sym in missing if sym in priority]
        if missing:
            if retry_delay_sec > 0:
                sleep_fn(retry_delay_sec)
            retry_resp = client.option_quotes_batch(missing)
            retry_received = evidence.utc_now()
            if (isinstance(retry_resp, dict) and isinstance(retry_resp.get("_meta", {}), dict)
                    and not retry_resp.get("_meta", {}).get("stale")):
                retry_data = retry_resp.get("data")
                if isinstance(retry_data, dict) and isinstance(retry_data.get("quotes"), list):
                    for quote in retry_data["quotes"]:
                        if isinstance(quote, dict) and quote.get("contract_symbol"):
                            sym = str(quote["contract_symbol"]).strip().upper().split(":")[-1]
                            if sym in missing:
                                out[sym] = quote
                                out.receipts[sym] = retry_received
    return out


def poll_flow_trades(
    client: NightwatchClient,
    session_date_et: str,
    cursor_newest: str | None,
    *,
    min_premium_usd: int = 200_000,
    max_pages: int = 2,
) -> tuple[list[dict[str, Any]], str | None]:
    """Fetch recent Ask-side Flow orders cleanly within limit<=25 page bounds."""
    rows_out: list[dict[str, Any]] = []
    next_cursor: str | None = None
    use_sides_filter = True
    newest_dt = parse_ts_tz(cursor_newest) if cursor_newest else None
    top_seen_iso: str | None = cursor_newest
    top_seen_dt = newest_dt

    pages_limit = 1 if cursor_newest is None else max(1, max_pages)
    for _ in range(pages_limit):
        params: dict[str, Any] = {
            "kind": "order",
            "min_premium_usd": int(min_premium_usd),
            "session_date": session_date_et,
            "sort_by": "occurredAt",
            "direction": "desc",
            "limit": 25,
        }
        if use_sides_filter:
            params["sides"] = "A,AA"
        if next_cursor:
            params["cursor"] = next_cursor
        try:
            payload = client.flow_trades(params)
        except NightwatchError as exc:
            if use_sides_filter and "HTTP 400" in str(exc):
                use_sides_filter = False
                params.pop("sides", None)
                payload = client.flow_trades(params)
            else:
                raise

        batch = extract_flow_rows(payload)
        reached_prior = False
        for row in batch:
            occ_raw = row.get("occurred_at") or row.get("occurredAt") or row.get("executed_at")
            occ_dt = parse_ts_tz(occ_raw)
            if occ_dt is not None:
                if top_seen_dt is None or occ_dt > top_seen_dt:
                    top_seen_dt = occ_dt
                    top_seen_iso = str(occ_raw)
                if newest_dt is not None and occ_dt < newest_dt:
                    reached_prior = True
                    # Corrections may retain the original occurrence time.
                    if revision_rank(row) == (0, -1, 0):
                        continue
            rows_out.append(row)

        meta = payload.get("_meta") if isinstance(payload, dict) else None
        data = payload.get("data") if isinstance(payload, dict) else None
        next_cursor = None
        if isinstance(meta, dict) and meta.get("next_cursor"):
            next_cursor = str(meta["next_cursor"])
        elif isinstance(data, dict) and data.get("next_cursor"):
            next_cursor = str(data["next_cursor"])
        if reached_prior or not next_cursor or not batch:
            break

    return rows_out, top_seen_iso


def entry_cutoff_hm(d) -> tuple[int, int]:
    return (11, 30) if is_nyse_early_close(d) else (14, 30)


def run_flow_scan_cycle(
    client: NightwatchClient,
    book: FlowBook,
    hm_cache: HeatmapCache,
    cfg: FlowConfig,
    now_et: datetime,
    *,
    allow_new_entries: bool = True,
    decision_log_path: Path = DEFAULT_DECISION_LOG,
    now_fn: Callable[[], datetime] | None = None,
    archive_tap: object | None = None,
) -> dict[str, Any]:
    et = now_et.astimezone(ET)
    session = et.date().isoformat()
    newest_key = f"flow_newest:{session}"
    prior_newest = book.get_meta(newest_key)

    raw_rows, _ = poll_flow_trades(
        client,
        session,
        prior_newest,
        min_premium_usd=int(cfg.min_premium_usd),
    )
    received = now_fn().astimezone(ET) if now_fn is not None else et
    if archive_tap is not None and raw_rows:
        poll_vis_utc = received.astimezone(timezone.utc).isoformat()
        for row in raw_rows:
            sym = str(row.get("contract_symbol") or row.get("option_symbol") or row.get("ticker") or "UNKNOWN")
            occ = str(row.get("occurred_at") or row.get("occurredAt") or row.get("executed_at") or poll_vis_utc)
            tid = aggregate_key(row)
            identity = tid or f"{sym}:{occ}"
            archive_tap.tap_record(
                record_key=f"flow_trades_poll:{session}:{identity}",
                dataset="flow_trades_poll",
                session_date_et=session,
                ticker=sym,
                event_at_utc=occ,
                received_at_utc=poll_vis_utc,
                payload=row,
                metadata={"poll_visible_at_utc": poll_vis_utc, "source": "flow_monitor.run_flow_scan_cycle"},
            )

    cutoff_hm = entry_cutoff_hm(et.date())
    evidence_ids = []
    shadow_events: list[dict[str, Any]] = []
    counts = {
        "polled": len(raw_rows),
        "new_alerts": 0,
        "opened_main": 0,
        "opened_f1_shadow": 0,
        "rejected": 0,
    }

    visible = [r for r in raw_rows if received.date() == et.date() and visible_flow_row(r, received)]
    candidates = list(scan_candidates(visible, book, session))
    cursor_at = parse_ts_tz(prior_newest)
    stamps = (parse_ts_tz(r.get("occurred_at") or r.get("occurredAt") or r.get("executed_at")) for r in visible)
    newest = max((t for t in stamps if t), default=None)
    if newest and (not cursor_at or newest > cursor_at):
        book.set_meta(newest_key, newest.isoformat())
    for raw in candidates:
        alert = normalize_flow_trade(raw, received)
        if alert is None or (cursor_at and alert.occurred_at_et < cursor_at):
            continue
        if book.is_seen(alert.aggregate_id):
            continue
        book.mark_seen(alert.aggregate_id, session, et.isoformat())
        counts["new_alerts"] += 1

        conv = classify_flow_conviction(alert)
        base_log: dict[str, Any] = {
            "ts_et": et.isoformat(),
            "first_visible_at": received.isoformat(),
            "strategy_version": STRATEGY_VERSION,
            "session_date_et": session,
            "aggregate_id": alert.aggregate_id,
            "ticker": alert.ticker,
            "contract_symbol": alert.contract_symbol,
            "right": alert.right,
            "expiration": alert.expiration,
            "dte": alert.dte,
            "side": alert.side,
            "premium_usd": alert.premium_usd,
            "avg_price_usd": alert.avg_price_usd,
            "has_sweep": alert.has_sweep,
            "conviction": conv,
        }

        hard_why = hard_filter(alert, cfg, received)
        if hard_why is not None:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "hard_filter", "reason": hard_why},
                decision_log_path,
            )
            continue

        if not allow_new_entries:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "quota_paused", "reason": "配额低于安全阈值暂停新仓"},
                decision_log_path,
            )
            continue

        if (et.hour, et.minute) >= cutoff_hm:
            counts["rejected"] += 1
            append_decision_log(
                {
                    **base_log,
                    "stage": "entry_cutoff",
                    "reason": f"超过入场截止时间 {cutoff_hm[0]:02d}:{cutoff_hm[1]:02d} ET",
                },
                decision_log_path,
            )
            continue

        if alert.avg_price_usd * 100.0 > cfg.max_contract_cost_usd * 1.25:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "sizing", "reason": "均价远超单张预算(免查报价)"},
                decision_log_path,
            )
            continue

        pre_cap_why = book.check_main_capacity(
            session, alert.ticker, alert.right, alert.contract_symbol, now_et=received
        )
        if pre_cap_why is not None:
            if pre_cap_why not in F1_CAPACITY_REASONS:
                counts["rejected"] += 1
                append_decision_log(
                    {**base_log, "stage": "portfolio_rejected", "reason": pre_cap_why},
                    decision_log_path,
                )
                continue
            f1_why = book.check_f1_capacity(session, alert.contract_symbol)
            if f1_why is not None:
                counts["rejected"] += 1
                append_decision_log(
                    {**base_log, "stage": "portfolio_rejected", "reason": f"{pre_cap_why} ({f1_why})"},
                    decision_log_path,
                )
                continue

        hm_payload = hm_cache.get(client, alert.ticker, session, et, max_lag_min=cfg.max_heatmap_lag_min)
        gex = classify_gex_3d(
            hm_payload,
            right=alert.right,
            strike=alert.strike_usd,
            expiration=alert.expiration,
            dte=alert.dte,
            now_et=et,
            cfg=cfg,
            expected_ticker=alert.ticker,
            session_date_et=session,
        )
        ref = evidence.snapshot(archive_tap, alert.ticker, session, hm_payload,
                                getattr(hm_cache, "last_receipt", None), evidence.utc_now())
        if archive_tap is not None:
            base_log["flow_snapshot"] = ref
        base_log["gex"] = {
            "ok": gex.ok,
            "label": gex.label,
            "score": gex.score,
            "structure": gex.structure,
            "anchor_permission": gex.anchor_permission,
            "anchor_room_pct": gex.anchor_room_pct,
            "purple_regime": gex.purple_regime,
            "purple_warning": gex.purple_warning,
        }
        gex_block_reason: str | None = None
        if not gex.ok:
            gex_block_reason = gex.reason or gex.label or "gex_invalid"
        elif gex.purple_regime == "ABOVE_BROKEN_PW":
            gex_block_reason = gex.purple_warning or gex.anchor_room_reason or "ABOVE_BROKEN_PW"
        elif not gex.anchor_room_ok:
            gex_block_reason = gex.anchor_room_reason or gex.anchor_permission or "anchor_room_blocked"
        if gex_block_reason is not None:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "gex_gate", "reason": gex_block_reason},
                decision_log_path,
            )
            continue

        try:
            quotes = _fetch_quotes_map(client, [alert.contract_symbol])
            quote = quotes.get(alert.contract_symbol)
        except NightwatchError as exc:
            quote = None
            base_log["quote_error"] = str(exc)

        quote_now = now_fn().astimezone(ET) if now_fn is not None else et
        if quote_now.date().isoformat() != session:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "entry_cutoff", "reason": f"取价后跨交易日 ({quote_now.date().isoformat()})"},
                decision_log_path,
            )
            continue
        q_cutoff_hm = entry_cutoff_hm(quote_now.date())
        if (quote_now.hour, quote_now.minute) >= q_cutoff_hm:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "entry_cutoff", "reason": f"取价后超过入场截止时间 {q_cutoff_hm[0]:02d}:{q_cutoff_hm[1]:02d} ET"},
                decision_log_path,
            )
            continue
        post_hard_why = hard_filter(alert, cfg, quote_now)
        if post_hard_why is not None:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "hard_filter", "reason": f"取价后复核拦截: {post_hard_why}"},
                decision_log_path,
            )
            continue
        ok_hm_post, why_hm_post, _ = validate_completed_heatmap_payload(
            hm_payload,
            expected_ticker=alert.ticker,
            session_date_et=session,
            now_et=quote_now,
            max_lag_min=cfg.max_heatmap_lag_min,
        )
        if not ok_hm_post:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "gex_gate", "reason": f"取价后 Heatmap 复核失败: {why_hm_post}"},
                decision_log_path,
            )
            continue

        gate = execution_gate(alert, quote, quote_now, cfg)
        base_log["execution"] = {
            "ok": gate.ok,
            "reason": gate.reason,
            "fill_ask_usd": gate.fill_ask_usd,
            "spread_pct": gate.spread_pct,
            "f1_below_avg": gate.f1_below_avg,
            "f1_gap_pct": gate.f1_gap_pct,
        }
        if not gate.ok or gate.fill_ask_usd is None:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "execution_gate", "reason": gate.reason},
                decision_log_path,
            )
            continue

        qty = compute_flow_quantity(gate.fill_ask_usd, cfg)
        if qty <= 0:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "sizing", "reason": "单张超预算"},
                decision_log_path,
            )
            continue

        proposed_cost = round(float(gate.fill_ask_usd) * 100.0 * qty + qty * OPTION_FEE_PER_CONTRACT_SIDE, 2)
        cap_why = book.check_main_capacity(
            session, alert.ticker, alert.right, alert.contract_symbol, proposed_cost_usd=proposed_cost, now_et=quote_now
        )
        if cap_why is None:
            try:
                pos = book.open_position(
                    ledger="MAIN",
                    alert=alert,
                    gate=gate,
                    gex=gex,
                    quantity=qty,
                    now_et=quote_now,
                )
            except FlowBookError as exc:
                counts["rejected"] += 1
                append_decision_log(
                    {**base_log, "stage": "portfolio_rejected", "reason": str(exc)},
                    decision_log_path,
                )
                continue
            counts["opened_main"] += 1
            evidence_ids.append(pos["position_id"])
            # Passive label after the baseline decision. No additional price reads.
            stamp = parse_ts_tz(gate.quoted_at)
            base_log["narrow_spread_shadow"] = (
                is_narrow_entry(gate.fill_ask_usd, gate.bid_usd)
                if stamp and 0 <= (quote_now-stamp).total_seconds() <= cfg.max_quote_age_sec
                and gate.bid_usd and 0 < gate.bid_usd <= gate.fill_ask_usd else None
            )
            if archive_tap is not None:
                base_log["entry_decision_at_utc"] = quote_now.astimezone(timezone.utc).isoformat()
                base_log["entry_evidence_queued"] = evidence.trade(archive_tap, pos, "entry", quotes, ref)
            shadow_events.append({**pos, "status": "SHADOW_OPEN"})
            append_decision_log(
                {
                    **base_log,
                    "stage": "filled",
                    "ledger": "MAIN",
                    "position_id": pos["position_id"],
                    "quantity": qty,
                },
                decision_log_path,
            )
        elif cap_why in F1_CAPACITY_REASONS:
            counts["rejected"] += 1
            try:
                f1_pos = book.open_position(
                    ledger="F1_SHADOW",
                    alert=alert,
                    gate=gate,
                    gex=gex,
                    quantity=1,
                    now_et=quote_now,
                    reject_reason=cap_why,
                )
                counts["opened_f1_shadow"] += 1
                evidence_ids.append(f1_pos["position_id"])
                if archive_tap is not None:
                    base_log["entry_decision_at_utc"] = quote_now.astimezone(timezone.utc).isoformat()
                    base_log["entry_evidence_queued"] = evidence.trade(archive_tap, f1_pos, "entry", quotes, ref)
                append_decision_log(
                    {
                        **base_log,
                        "stage": "f1_shadow_open",
                        "ledger": "F1_SHADOW",
                        "position_id": f1_pos["position_id"],
                        "reason": cap_why,
                    },
                    decision_log_path,
                )
            except FlowBookError as exc:
                append_decision_log(
                    {**base_log, "stage": "portfolio_rejected", "reason": f"{cap_why} ({exc})"},
                    decision_log_path,
                )
        else:
            counts["rejected"] += 1
            append_decision_log(
                {**base_log, "stage": "portfolio_rejected", "reason": cap_why},
                decision_log_path,
            )

    result_payload = {
        "status": "FLOW_SCAN",
        "checked_at": et.isoformat(),
        **counts,
        "shadow_events": shadow_events,
    }
    if archive_tap is not None:
        archive_tap.tap_decision(
            audit_id=f"flow_scan:{et.astimezone(timezone.utc).isoformat()}",
            engine="flow_monitor",
            session_date_et=session,
            ticker="MULTI",
            decided_at_utc=et.astimezone(timezone.utc).isoformat(),
            status="FLOW_SCAN",
            payload=dict(result_payload, flow_evidence_ids=evidence_ids) if evidence_ids else result_payload,
        )
    return result_payload


def _extract_fresh_bid(
    quote: dict[str, Any] | None,
    now_et: datetime,
    max_age_sec: float,
) -> tuple[float | None, datetime | None, str | None]:
    if not isinstance(quote, dict):
        return None, None, "missing closing quote"
    q_dt = parse_ts_tz(quote.get("quoted_at"))
    if q_dt is None:
        return None, None, "closing quote missing quoted_at"
    now_ref = now_et.astimezone(ET)
    q_et = q_dt.astimezone(ET)
    if q_et.date() != now_ref.date():
        return None, None, f"closing quote not from current session ({q_et.date().isoformat()})"
    age = (now_ref - q_et).total_seconds()
    if age < 0:
        return None, None, f"closing quote ahead by {-age*1000:.1f}ms"
    if age > max_age_sec:
        return None, None, f"closing quote stale ({age:.0f}s)"
    if isinstance(quote.get("bid_usd"), bool):
        return None, None, "invalid closing bid_usd"
    try:
        bid = float(quote["bid_usd"])
    except (KeyError, TypeError, ValueError):
        return None, None, "invalid closing bid_usd"
    if not math.isfinite(bid) or bid <= 0:
        return None, None, "non-positive closing bid_usd"
    return round(bid, 4), q_et, None


def _extract_optional_ask(quote: dict[str, Any] | None) -> float | None:
    if not isinstance(quote, dict) or quote.get("ask_usd") is None or isinstance(quote["ask_usd"], bool):
        return None
    try:
        ask = float(quote["ask_usd"])
    except (TypeError, ValueError):
        return None
    return round(ask, 4) if (math.isfinite(ask) and ask >= 0) else None


def _wait_for_clock(quotes, priority, now, clock, sleep=wall_time.sleep):
    """Wait once, never advance the clock synthetically or relax freshness."""
    if clock is None:
        return now
    leads = []
    for sym in priority:
        stamp = parse_ts_tz(quotes.get(sym, {}).get("quoted_at"))
        if stamp:
            lead = (stamp - now).total_seconds()
            if 0 < lead <= .25:
                leads.append(lead)
    if leads:
        sleep(max(leads))
        return clock().astimezone(ET)
    return now


def _publish_marks(result, rows, health, now, enabled, final=False, wide_hold_tracker=None):
    problems = {e["position_id"]: e["reason"] for e in result["shadow_events"]
                if e["status"] == "SHADOW_URGENT_REVIEW"}
    wide_holds = result.get("wide_holds") or {}
    closed_ids = {e["position_id"] for e in result["shadow_events"] if e["status"] == "SHADOW_CLOSE"}
    for row in rows:
        if row["ledger"] != "MAIN":
            continue
        pid = row["position_id"]
        if wide_hold_tracker is not None:
            if pid in closed_ids:
                wide_hold_tracker.clear(pid)
            elif pid in result.get("fresh_ids", []):
                info = wide_holds.get(pid)
                wh_event = wide_hold_tracker.observe(
                    pid,
                    now,
                    is_wide_hold=info is not None,
                    ticker=str(row["ticker"]),
                    contract=str(row["contract_symbol"]),
                    bid=info.get("bid_usd") if info else None,
                    ask=info.get("ask_usd") if info else None,
                    roi_pct=info.get("roi_pct") if info else None,
                )
                if enabled and wh_event:
                    if _safe_deliver(wh_event, channel="ops") and wh_event.get("event_type") == "fault":
                        wide_hold_tracker.mark_notified(pid, now)
        problem = problems.get(pid)
        if not problem and pid not in result.get("fresh_ids", []):
            problem = "未取得更新的可用报价"
        if problem:
            if problem.startswith("closing quote ahead"):
                problem = problem.replace("closing quote ahead by", "报价时间超前")
            elif problem.startswith("closing quote stale") or problem.startswith("stale"):
                problem = "报价过期或倒序"
            else:
                problem = "缺少有效平仓报价"
        event = health.observe(f"{pid} {row['contract_symbol']}", now, problem,
                               age=result.get("ages", {}).get(pid), immediate=final)
        if enabled and event:
            _safe_deliver(event, channel="ops")
    if enabled:
        publish_shadow_events([e for e in result["shadow_events"]
                               if e["status"] != "SHADOW_URGENT_REVIEW"], now)


def run_flow_mark_cycle(
    client: NightwatchClient,
    book: FlowBook,
    cfg: FlowConfig,
    now_et: datetime,
    *,
    ledgers: tuple[str, ...] | None = None,
    stock_feed: FlowStockFeed | None = None,
    now_fn: Callable[[], datetime] | None = None,
    archive_tap: Any | None = None,
) -> dict[str, Any]:
    et = now_et.astimezone(ET)
    all_open = book.open_positions()
    if ledgers is None:
        open_rows = all_open
    else:
        allowed = set(ledgers)
        open_rows = [r for r in all_open if r["ledger"] in allowed]
    if not open_rows:
        return {
            "status": "FLOW_MARK",
            "checked_at": et.isoformat(),
            "open_count": len(all_open),
            "marked_count": 0,
            "shadow_events": [],
        }

    open_rows = sorted(open_rows, key=lambda r: r["ledger"] != "MAIN")
    symbols = [str(r["contract_symbol"]) for r in open_rows]
    priority = {r["contract_symbol"] for r in open_rows if r["ledger"] == "MAIN"}
    try:
        flat = nyse_flat_by_hm(et.date(), cfg.flat_by_hm, lead_minutes=20)
        if priority and set(symbols) - priority and (et.hour, et.minute) < flat:
            quotes = _fetch_quotes_map(client, symbols, priority=priority)
        else:
            quotes = _fetch_quotes_map(client, symbols)
    except (NightwatchError, ValueError) as exc:
        urgent = [
            {
                "status": "SHADOW_URGENT_REVIEW",
                "position_id": r["position_id"],
                "ticker": r["ticker"],
                "contract_symbol": r["contract_symbol"],
                "reason": str(exc),
            }
            for r in open_rows
            if r["ledger"] == "MAIN"
        ]
        return {
            "status": "FLOW_MARK",
            "checked_at": et.isoformat(),
            "open_count": len(all_open),
            "marked_count": len(open_rows),
            "shadow_events": urgent,
        }

    received = now_fn().astimezone(ET) if now_fn is not None else et
    quote_now = _wait_for_clock(quotes, priority, received, now_fn)
    ages, fresh_ids = {}, []
    wide_holds: dict[str, dict[str, Any]] = {}
    shadow_events: list[dict[str, Any]] = []
    ict_statuses, ict_signals = {}, {}
    for row in open_rows:
        sym = str(row["contract_symbol"])
        quote_obj = quotes.get(sym)
        stamp = parse_ts_tz((quote_obj or {}).get("quoted_at"))
        if stamp and row["ledger"] == "MAIN":
            ages[row["position_id"]] = (quote_now - stamp).total_seconds()
        bid, q_et, quote_err = _extract_fresh_bid(quote_obj, quote_now, cfg.max_mark_quote_age_sec)
        if quote_err is not None or bid is None or q_et is None:
            if row["ledger"] == "MAIN":
                shadow_events.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "position_id": row["position_id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "reason": quote_err,
                })
            continue

        ask = _extract_optional_ask(quote_obj)
        opened_parsed = parse_ts_tz(row["opened_at"])
        opened_et = opened_parsed.astimezone(ET) if opened_parsed is not None else None
        prev_q_et: datetime | None = None
        if row["last_mark_quote_at"] if "last_mark_quote_at" in row.keys() else None:
            parsed_prev = parse_ts_tz(row["last_mark_quote_at"])
            prev_q_et = parsed_prev.astimezone(ET) if parsed_prev is not None else None

        flat_hm = nyse_flat_by_hm(quote_now.date(), cfg.flat_by_hm, lead_minutes=20)
        eod_due = (quote_now.hour, quote_now.minute) >= flat_hm
        quote_before_open = opened_et is not None and q_et < opened_et
        quote_out_of_order = prev_q_et is not None and q_et <= prev_q_et
        if quote_before_open or quote_out_of_order:
            if eod_due and row["ledger"] == "MAIN":
                shadow_events.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "position_id": row["position_id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "reason": "stale/out-of-order quote at EOD flatten; manual review required",
                })
            continue

        allow_stop_inc = True
        next_q_iso = q_et.isoformat()

        decision = evaluate_flow_exit(
            row, bid, quote_now, cfg, ask_usd=ask, allow_stop_increment=allow_stop_inc
        )
        quote_age_sec = (quote_now - q_et).total_seconds()
        exit_fresh = quote_age_sec <= cfg.max_exit_quote_age_sec

        if not exit_fresh:
            # Separate observation/alert suppression from executable exit fills:
            # never confirm stop hits or close on stale bids; keep OPEN and alert if an exit is due.
            if (decision.should_exit or decision.reason == "HOLD_STOP_BREACH_1") and row["ledger"] == "MAIN":
                shadow_events.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "position_id": row["position_id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "reason": f"stale exit quote ({quote_age_sec:.0f}s > {cfg.max_exit_quote_age_sec:.0f}s); manual review required",
                })
            continue

        fresh_ids.append(row["position_id"])
        window, signal, window_status = None, None, "DISABLED"
        if row["ledger"] == "MAIN" and stock_feed is not None:
            window_status, window = stock_feed.observation(row, quote_now)
            candidate = apply_exhaustion(decision, row, window, quote_now, q_et, bid, ask, cfg)
            if candidate.should_exit and not decision.should_exit:
                signal = candidate.reason
                ict_signals[row["position_id"]] = signal
        if row["ledger"] == "MAIN":
            ict_statuses[row["ticker"]] = window_status

        book.update_mark(
            row["position_id"],
            peak_bid_usd=decision.next_peak_bid_usd,
            stop_hits=decision.next_stop_hits,
            trailing_armed=decision.next_trailing_armed,
            last_mark_quote_at=next_q_iso,
        )
        if decision.should_exit:
            closed = book.close_position(
                row["position_id"],
                exit_bid_usd=bid,
                exit_reason=decision.reason,
                now_et=quote_now,
                close_quote_at=q_et.isoformat(),
            )
            evidence.trade(archive_tap, closed, "exit", quotes)
            if row["ledger"] == "MAIN":
                shadow_events.append({**closed, "status": "SHADOW_CLOSE"})
        elif row["ledger"] == "MAIN" and decision.reason == "HOLD_STOPS_ON_HOLD":
            wide_holds[row["position_id"]] = {
                "ticker": row["ticker"],
                "contract": sym,
                "bid_usd": bid,
                "ask_usd": ask,
                "roi_pct": decision.roi_pct,
            }
        if archive_tap is not None and row["ledger"] == "MAIN":
            # Link only marks the book actually consumed. A missing link invalidates a pair.
            archive_tap.tap_record(
                record_key=f"flow_exit_observation:{row['position_id']}:{next_q_iso}",
                dataset="flow_exit_observation", session_date_et=quote_now.date().isoformat(),
                ticker=sym, event_at_utc=q_et.astimezone(timezone.utc).isoformat(),
                received_at_utc=quote_now.astimezone(timezone.utc).isoformat(),
                payload={"position_id": row["position_id"], "contract_symbol": sym,
                         "previous_quote_at": row.get("last_mark_quote_at"),
                         "bid": bid, "ask": ask, "baseline_reason": decision.reason,
                         "ict_enabled": stock_feed is not None, "ict_window_status": window_status,
                         "ict_shadow_signal": signal, "session_entry_seq": row["session_entry_seq"],
                         "stock_window": window, "config": asdict(cfg), "strategy": STRATEGY_VERSION},
                metadata={"source": "flow_monitor.run_flow_mark_cycle", "schema": 2},
            )

    result_payload = {
        "status": "FLOW_MARK",
        "checked_at": quote_now.isoformat(),
        "open_count": len(book.open_positions()),
        "marked_count": len(open_rows),
        "ages": ages, "fresh_ids": fresh_ids,
        "wide_holds": wide_holds,
        "ict_windows": ict_statuses,
        "ict_shadow_signals": ict_signals,
        "shadow_events": shadow_events,
    }
    if archive_tap is not None:
        q_now_iso = quote_now.astimezone(timezone.utc).isoformat()
        session = quote_now.astimezone(ET).date().isoformat()
        for sym, q in quotes.items():
            archive_tap.tap_record(
                record_key=f"flow_option_quote:{sym}:{q.get('quoted_at') or q_now_iso}",
                dataset="flow_option_quote",
                session_date_et=session,
                ticker=str(sym),
                event_at_utc=str(q.get("quoted_at") or q_now_iso),
                received_at_utc=received.astimezone(timezone.utc).isoformat(),
                payload=q,
                metadata={"source": "flow_monitor.run_flow_mark_cycle"},
            )
        archive_tap.tap_decision(
            audit_id=f"flow_mark:{q_now_iso}",
            engine="flow_monitor",
            session_date_et=session,
            ticker="MULTI",
            decided_at_utc=q_now_iso,
            status="FLOW_MARK",
            payload=result_payload,
        )
    return result_payload


def _safe_deliver(event: dict[str, Any], *, channel: str | None = None) -> bool:
    try:
        status = deliver(event, channel=channel)
        print(json.dumps({"discord": status, "channel": channel}, ensure_ascii=False), flush=True)
        return True
    except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
        print(
            json.dumps({"discord": "FAILED", "channel": channel, "reason": str(exc)}, ensure_ascii=False),
            file=sys.stderr,
        )
        return False


def filter_flow_mark_discord_events(
    events: list[dict[str, Any]],
    marked_main_ids: set[str],
    miss_streaks: dict[str, int],
    *,
    min_fault_streak: int = 2,
) -> list[dict[str, Any]]:
    """Suppress transient single-minute SHADOW_URGENT_REVIEW Discord alerts for MAIN Flow positions."""
    urgent_ids: set[str] = set()
    for ev in events:
        if ev.get("status") == "SHADOW_URGENT_REVIEW":
            urgent_ids.add(str(ev.get("position_id") or ev.get("contract_symbol") or ev.get("ticker") or "unknown"))

    for pid in marked_main_ids - urgent_ids:
        miss_streaks.pop(pid, None)
    for stale_key in list(miss_streaks):
        if stale_key not in marked_main_ids and stale_key not in urgent_ids:
            miss_streaks.pop(stale_key, None)

    filtered: list[dict[str, Any]] = []
    for ev in events:
        if ev.get("status") == "SHADOW_URGENT_REVIEW":
            key = str(ev.get("position_id") or ev.get("contract_symbol") or ev.get("ticker") or "unknown")
            miss_streaks[key] = miss_streaks.get(key, 0) + 1
            if miss_streaks[key] >= max(1, min_fault_streak):
                filtered.append(ev)
        else:
            pid = ev.get("position_id")
            if pid is not None:
                miss_streaks.pop(str(pid), None)
            filtered.append(ev)
    return filtered


def _flow_exit_reason_cn(reason: str | None) -> str:
    mapping = {
        "ICT_BULL_EXHAUSTION_SWEEP": "正股扫高回落，跌破扫高 K 低点，退出 Call",
        "ICT_BEAR_EXHAUSTION_SWEEP": "正股扫低回升，突破扫低 K 高点，退出 Put",
        "ICT_BULL_EXHAUSTION_STRUCTURE": "正股多头衰竭，连续收阴跌破支撑，退出 Call",
        "ICT_BEAR_EXHAUSTION_STRUCTURE": "正股空头衰竭，连续收阳突破阻力，退出 Put",
        "HARD_STOP_20PCT": "双 Tick 触及 -20% 硬止损",
        "TRAILING_STOP_20PP": "回吐 20pp 移动止盈（保底 +30%）",
        "EOD_FLATTEN": "尾盘统一清仓",
        "DTE_EXIT": "临近到期平仓（DTE ≤ 1）",
        "TIME_EXIT": "达到最大持有天数（14 天）",
    }
    raw = str(reason or "平仓")
    return mapping.get(raw, raw)


def _flow_short_c(ev: dict[str, Any]) -> str:
    strike = ev.get("strike_usd")
    right = ev.get("right", "")
    if strike is not None and right:
        return f"{float(strike):g}{right}"
    return str(ev.get("contract_symbol", ""))


def _flow_held_label(ev: dict[str, Any], now_et: datetime) -> str:
    closed_dt = parse_ts_tz(ev.get("closed_at")) or now_et.astimezone(ET)
    closed_et = closed_dt.astimezone(ET)
    opened_dt = parse_ts_tz(ev.get("opened_at"))
    if opened_dt is not None:
        mins = max(0, int(round((closed_et - opened_dt.astimezone(ET)).total_seconds() / 60.0)))
        if mins >= 1440:
            return f"{closed_et.strftime('%H:%M')}（持仓 {mins // 1440} 天）"
        return f"{closed_et.strftime('%H:%M')}（持仓 {mins} 分钟）"
    return closed_et.strftime("%H:%M")


def publish_shadow_events(events: list[dict[str, Any]], now_et: datetime) -> None:
    session = now_et.astimezone(ET).date().isoformat()
    now_hm = now_et.astimezone(ET).strftime("%H:%M")
    for ev in events:
        status = ev.get("status")
        if status == "SHADOW_OPEN":
            f1_text = "N/A"
            if ev.get("f1_below_avg") is not None and ev.get("f1_gap_pct") is not None:
                tag = "ask < avg" if ev["f1_below_avg"] else "ask >= avg"
                f1_text = f"{tag} ({float(ev['f1_gap_pct']):+.1f}%)"
            short_c = _flow_short_c(ev)
            dir_text = "CALL（看涨）" if ev["right"] == "C" else "PUT（看跌）"
            ledger = ev.get("ledger", "MAIN")
            entry_px = float(ev["entry_ask_usd"])
            qty = int(ev.get("quantity") or 1)
            total_cost = entry_px * 100.0 * qty
            opened_dt = parse_ts_tz(ev.get("opened_at"))
            open_hm = opened_dt.astimezone(ET).strftime("%H:%M") if opened_dt else now_hm
            prem_text = f"${float(ev['flow_premium_usd']):,.0f}（{ev['flow_side']} · 均价 ${float(ev['flow_avg_price_usd']):.2f}）"
            _safe_deliver({
                "event_type": "shadow_open",
                "title_prefix": "Flow 异动归因",
                "strategy_version": STRATEGY_VERSION,
                "signal_id": ev["position_id"],
                "session_date_et": session,
                "ledger": ledger,
                "ticker": ev["ticker"],
                "direction": "CALL" if ev["right"] == "C" else "PUT",
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} × {qty}",
                "notional_usd": prem_text,
                "gex_label": ev.get("gex_label"),
                "anchor_state": ev.get("anchor_permission"),
                "f1_tag": f1_text,
                "entry_price": f"${entry_px:.2f}",
                "reason": "本地模拟开仓（实盘 Ask 成交；非券商订单）",
                "embed_title": f"🟢 开仓 {ev['ticker']} {short_c}｜Flow 异动归因",
                "embed_fields": [
                    {"name": "方向 / 账本", "value": f"{dir_text} / {ledger}", "inline": True},
                    {"name": "开仓时间 (美东)", "value": open_hm, "inline": True},
                    {"name": "大单权利金", "value": prem_text, "inline": True},
                    {"name": "期权买入价", "value": f"${entry_px:.2f}（按 ask）", "inline": True},
                    {"name": "张数 / 总成本", "value": f"{qty} 张 / ${total_cost:,.0f}", "inline": True},
                    {"name": "合约", "value": f"`{ev['contract_symbol']}`\n(到期 {ev['expiration']})", "inline": True},
                    {"name": "GEX 三维归因", "value": str(ev.get("gex_label") or "N/A"), "inline": True},
                    {"name": "ANCHOR 空间", "value": str(ev.get("anchor_permission") or "N/A"), "inline": True},
                    {"name": "F1 价差标签", "value": f1_text, "inline": True},
                    {"name": "开仓说明", "value": "按实时 Ask 模拟成交，持续追踪 GEX 归因与 F1 表现", "inline": False},
                ],
                "embed_footer": f"{ev['position_id']} · 本地模拟盘（假设成交，非券商订单）",
            }, channel="flow")
        elif status == "SHADOW_CLOSE":
            total_fee = round(float(ev.get("entry_fee_usd", 0.0)) + float(ev.get("exit_fee_usd", 0.0)), 2)
            short_c = _flow_short_c(ev)
            dir_text = "CALL（看涨）" if ev["right"] == "C" else "PUT（看跌）"
            ledger = ev.get("ledger", "MAIN")
            entry_px = float(ev["entry_ask_usd"])
            exit_px = float(ev["exit_bid_usd"])
            roi = float(ev["roi_pct"])
            pnl = float(ev["net_pnl_usd"])
            pnl_s = f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}"
            icon = "✅" if pnl >= 0 else "❌"
            qty = int(ev.get("quantity") or 1)
            reason_full = f"{_flow_exit_reason_cn(ev.get('exit_reason'))}（含估算手续费 ${total_fee:.2f}）"
            _safe_deliver({
                "event_type": "shadow_close",
                "title_prefix": "Flow 异动归因",
                "strategy_version": STRATEGY_VERSION,
                "signal_id": f"{ev['position_id']}-close",
                "session_date_et": session,
                "ledger": ledger,
                "ticker": ev["ticker"],
                "direction": "CALL" if ev["right"] == "C" else "PUT",
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} × {qty}",
                "gex_label": ev.get("gex_label"),
                "entry_price": f"${entry_px:.2f}",
                "exit_price": f"${exit_px:.2f}",
                "roi_pct": f"{roi:+.1f}%",
                "realized_pnl_usd": ev["net_pnl_usd"],
                "reason": reason_full,
                "embed_title": f"{icon} 平仓 {ev['ticker']} {short_c}｜{pnl_s} ({roi:+.1f}%)",
                "embed_fields": [
                    {"name": "方向 / 账本", "value": f"{dir_text} / {ledger}", "inline": True},
                    {"name": "平仓时间 (美东)", "value": _flow_held_label(ev, now_et), "inline": True},
                    {"name": "平仓价格", "value": f"${exit_px:.2f}（买入 ${entry_px:.2f}）", "inline": True},
                    {"name": "净盈亏", "value": f"{pnl_s}（{roi:+.1f}%，{qty} 张）", "inline": True},
                    {"name": "GEX 三维归因", "value": str(ev.get("gex_label") or "N/A"), "inline": True},
                    {"name": "合约", "value": f"`{ev['contract_symbol']}`\n(到期 {ev['expiration']})", "inline": True},
                    {"name": "平仓原因", "value": reason_full, "inline": False},
                ],
                "embed_footer": f"{ev['position_id']} · 本地模拟盘（假设成交，非券商订单）",
            }, channel="flow")
        elif status == "SHADOW_URGENT_REVIEW":
            et = now_et.astimezone(ET)
            floored = et.replace(minute=et.minute - (et.minute % 30), second=0, microsecond=0)
            _safe_deliver({
                "event_type": "fault",
                "title_prefix": "Flow 异动归因",
                "signal_id": f"flow-fault-{ev.get('ticker', 'unknown')}-{floored.isoformat()}",
                "session_date_et": session,
                "ticker": ev.get("ticker"),
                "contract": ev.get("contract_symbol"),
                "reason": ev.get("reason", "closing quote unavailable while Flow position open"),
            }, channel="ops")


def _format_flow_summary(stats: dict[str, Any]) -> str:
    main = stats["main"]
    f1 = stats["f1_shadow"]
    main_wr = f"{main['win_rate_pct']}%" if main.get("win_rate_pct") is not None else "N/A"
    f1_wr = f"{f1['win_rate_pct']}%" if f1.get("win_rate_pct") is not None else "N/A"
    return (
        f"主账本 平仓{main['closed_count']}笔/胜率{main_wr}/净盈亏${main['net_pnl_usd']}/持仓{main['open_count']} | "
        f"F1影子 平仓{f1['closed_count']}笔/胜率{f1_wr}/净盈亏${f1['net_pnl_usd']}/持仓{f1['open_count']}"
    )


def publish_daily_report(
    book: FlowBook,
    session_date: str,
    quota_remaining: int | None,
    *,
    deliver_fn=deliver, health=None,
) -> str:
    event = {
        "event_type": "report",
        "title_prefix": "Flow 异动归因",
        "strategy_version": STRATEGY_VERSION,
        "signal_id": "flow-daily-close",
        "session_date_et": session_date,
        "session_summary": _format_flow_summary(book.summary(session_date_et=session_date, version=STRATEGY_VERSION)) + (health.summary() if health else ""),
        "cumulative_summary": _format_flow_summary(book.summary(version=STRATEGY_VERSION)),
        "quota_remaining": quota_remaining,
        "reason": "Flow 异常大单 × GEX 三维归因收盘自动汇总（含 F1 容量拒单影子对照）",
    }
    return deliver_fn(event, channel="report")


def _next_tick(
    now_et: datetime,
    *,
    interval_minutes: int | None = None,
    interval_seconds: int | None = None,
) -> datetime:
    et = now_et.astimezone(ET)
    start = et.replace(hour=9, minute=35, second=25, microsecond=0)
    if et < start:
        return start
    step = interval_seconds if interval_seconds is not None else (interval_minutes or 1) * 60
    if step <= 0:
        raise ValueError("tick interval must be positive")
    elapsed = (et - start).total_seconds()
    return start + timedelta(seconds=step * (math.floor(elapsed / step) + 1))


def flow_startup_status(book, feed, now, remaining):
    permitted = bool(feed and feed.enabled)
    realized = book.daily_realized_pnl(now.astimezone(ET).date().isoformat())
    blocked = realized is None or realized <= DAILY_LOSS_LIMIT_USD
    mode = "SHADOW_ONLY" if feed else "DISABLED"
    return {"ict_mode": mode, "ict_permitted": permitted, "daily_loss_blocked": blocked,
            "reason": (f"Flow 已启动，ICT {mode}，ict_permitted={permitted}，只打标不提前平仓。"
                       f"股票 REST 日预留上限 {ICT_DAILY_UNITS if feed else 0} units，月余量 {remaining}。"
                       f"每日最多 {MAX_DAILY_MAIN} 笔，日损门禁 ${DAILY_LOSS_LIMIT_USD:g} "
                       f"{'已阻断' if blocked else '未触发'}。保留双确认止损、移动止盈及强平。")}


def main() -> int:
    parser = argparse.ArgumentParser(description="Flow x GEX Attribution Paper Monitor")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--once", action="store_true", help="run one scan + mark cycle")
    group.add_argument("--watch", action="store_true", help="watch RTH and flatten before EOD")
    group.add_argument("--summary", action="store_true", help="print FlowBook JSON summary")
    parser.add_argument("--shadow", action="store_true", help="use durable local shadow ledger")
    ict_mode = parser.add_mutually_exclusive_group()
    ict_mode.add_argument("--ict-shadow-rest", action="store_true",
                          help="opt in to one stock page per ticker (max two pages/day), labels only (watch)")
    ict_mode.add_argument("--no-ict-exit", action="store_true", help="disable ICT sampling (default)")
    parser.add_argument("--discord", action="store_true", help="send notifications to Discord")
    parser.add_argument("--no-research-archive", action="store_true", help="disable automatic passive research archive tap")
    parser.add_argument("--research-archive-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="research archive root directory")
    args = parser.parse_args()

    if args.ict_shadow_rest and (not args.watch or args.no_research_archive):
        parser.error("--ict-shadow-rest requires --watch and the research archive")

    if args.summary:
        book = FlowBook()
        try:
            print(json.dumps(book.summary(), ensure_ascii=False, indent=2))
        finally:
            book.close()
        return 0

    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another flow_monitor is already running", file=sys.stderr)
            return 1

        now_et = datetime.now(ET)
        if args.watch and not is_nyse_trading_day(now_et.date()):
            print(json.dumps({"status": "MARKET_CLOSED", "reason": "weekend or NYSE holiday"}), flush=True)
            if args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "title_prefix": "Flow 异动归因",
                    "signal_id": "flow-market-closed",
                    "session_date_et": now_et.date().isoformat(),
                    "reason": "周末或 NYSE 法定假日，今日休市跳过 Flow 大单归因监控",
                }, channel="ops")
            return 0

        cfg = FlowConfig()
        book = None
        research_arch = None
        research_tap = None
        tap_close_ok = True
        with ra.install_graceful_shutdown_handlers() as shutdown_state:
          try:
            client = NightwatchClient(min_interval_seconds=1.5)
            discover = client.discover()
            remaining = assert_discover(discover)
            book = FlowBook(ict_enabled=args.ict_shadow_rest)
            stock_feed = FlowStockFeed(discover, book) if args.ict_shadow_rest else None
            startup = flow_startup_status(book, stock_feed, now_et, remaining)
            print(json.dumps({
                "status": "READY_FLOW_ENGINE",
                "version": STRATEGY_VERSION,
                **startup,
                "quota_monthly_remaining": remaining,
            }), flush=True)
            if args.watch and args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "title_prefix": "Flow 异动归因",
                    "strategy_version": STRATEGY_VERSION,
                    "signal_id": "flow-monitor-start",
                    "session_date_et": now_et.date().isoformat(),
                    "quota_remaining": remaining,
                    "reason": startup["reason"],
                }, channel="ops")

            hm_cache = HeatmapCache()
            research_arch, research_tap = ra.create_engine_archive_tap(
                "flow_monitor",
                root_dir=args.research_archive_dir,
                enabled=not args.no_research_archive,
            )
            quota_warned = False
            quota_paused = False

            def _check_quota(rem: int | None) -> None:
                nonlocal quota_warned, quota_paused
                if rem is None:
                    return
                session_et = datetime.now(ET).date().isoformat()
                if rem < QUOTA_PAUSE_ENTRIES_THRESHOLD and not quota_paused:
                    quota_paused = True
                    quota_warned = True
                    if args.watch and args.discord:
                        _safe_deliver({
                            "event_type": "ops",
                            "title_prefix": "Flow 异动归因",
                            "signal_id": "flow-quota-pause-entries",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": f"Nightwatch 月剩余额度仅 {rem} (< {QUOTA_PAUSE_ENTRIES_THRESHOLD})，Flow 引擎暂停新仓，仅保留平仓盯盘",
                        }, channel="ops")
                elif rem < QUOTA_WARN_THRESHOLD and not quota_warned:
                    quota_warned = True
                    if args.watch and args.discord:
                        _safe_deliver({
                            "event_type": "ops",
                            "title_prefix": "Flow 异动归因",
                            "signal_id": "flow-quota-warning",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": f"Nightwatch 月剩余额度低于预警线：{rem} (< {QUOTA_WARN_THRESHOLD})",
                        }, channel="ops")

            _check_quota(remaining)
            last_f1_mark_at: datetime | None = None
            health = QuoteHealth("Flow")
            wide_hold_tracker = WideSpreadHoldTracker("Flow")
            last_flow_scan_at: datetime | None = None
            try:
                while True:
                    et = datetime.now(ET)
                    flat_h, flat_m = nyse_flat_by_hm(et.date(), cfg.flat_by_hm, lead_minutes=20)
                    flat_cutoff = time(flat_h, flat_m, 25)
                    open_all = book.open_positions()
                    main_open = sum(1 for r in open_all if r["ledger"] == "MAIN")
                    f1_open = sum(1 for r in open_all if r["ledger"] == "F1_SHADOW")
                    open_count = len(open_all)

                    if args.watch:
                        if et.time() >= flat_cutoff:
                            if open_count > 0:
                                final_mark = run_flow_mark_cycle(
                                    client,
                                    book,
                                    cfg,
                                    et,
                                    ledgers=None,
                                    stock_feed=stock_feed,
                                    now_fn=lambda: datetime.now(ET),
                                    archive_tap=research_tap,
                                )
                                print(json.dumps(final_mark, ensure_ascii=False), flush=True)
                                _publish_marks(final_mark, open_all, health, datetime.now(ET), args.discord, True, wide_hold_tracker)
                            expired_f1 = book.expire_unquoted_f1_shadow(
                                now_et=et,
                                reason="EOD_NO_QUOTE_CLEANUP",
                            )
                            if expired_f1 > 0:
                                print(
                                    json.dumps(
                                        {
                                            "status": "F1_SHADOW_EOD_CLEANUP",
                                            "expired_count": expired_f1,
                                            "checked_at": et.isoformat(),
                                        },
                                        ensure_ascii=False,
                                    ),
                                    flush=True,
                                )
                            break
                        due = _next_tick(et, interval_seconds=30 if main_open > 0 else 60)
                        if due.time() > flat_cutoff:
                            due = et.replace(hour=flat_h, minute=flat_m, second=25, microsecond=0)
                        wall_time.sleep(max(0.0, (due - et).total_seconds()))
                        et = datetime.now(ET)

                    _check_quota(client.monthly_remaining)
                    allow_new = (
                        client.monthly_remaining is None
                        or client.monthly_remaining >= QUOTA_PAUSE_ENTRIES_THRESHOLD
                    )

                    mark_f1_now = f1_open > 0 and (
                        (not args.watch)
                        or last_f1_mark_at is None
                        or (et - last_f1_mark_at).total_seconds() >= 295.0
                    )
                    ledgers_to_mark: list[str] = []
                    if main_open > 0:
                        ledgers_to_mark.append("MAIN")
                    if mark_f1_now:
                        ledgers_to_mark.append("F1_SHADOW")

                    urgent_ids = set()
                    if ledgers_to_mark:
                        mark_out = run_flow_mark_cycle(
                            client,
                            book,
                            cfg,
                            et,
                            ledgers=tuple(ledgers_to_mark),
                            stock_feed=stock_feed,
                            now_fn=lambda: datetime.now(ET),
                            archive_tap=research_tap,
                        )
                        if "F1_SHADOW" in ledgers_to_mark:
                            last_f1_mark_at = et
                        urgent_ids = {ev["position_id"] for ev in mark_out["shadow_events"]
                                      if ev["status"] == "SHADOW_URGENT_REVIEW"}
                        print(json.dumps(mark_out, ensure_ascii=False), flush=True)
                        _publish_marks(mark_out, open_all, health, datetime.now(ET), args.discord,
                                       not args.watch or et.time() >= flat_cutoff, wide_hold_tracker)

                    should_poll_flow = (
                        (not args.watch)
                        or (main_open == 0)
                        or (last_flow_scan_at is None)
                        or ((et - last_flow_scan_at).total_seconds() >= 55.0)
                    )
                    cutoff_h, cutoff_m = entry_cutoff_hm(et.date())
                    before_entry_cutoff = (et.hour, et.minute) < (cutoff_h, cutoff_m)
                    can_poll_entries = (not args.watch) or (
                        allow_new
                        and before_entry_cutoff
                        and book.can_accept_any_new_position(et.date().isoformat())
                    )
                    if should_poll_flow and et.time() < flat_cutoff and can_poll_entries:
                        scan_out = run_flow_scan_cycle(
                            client,
                            book,
                            hm_cache,
                            cfg,
                            et,
                            allow_new_entries=allow_new,
                            now_fn=lambda: datetime.now(ET),
                            archive_tap=research_tap,
                        )
                        last_flow_scan_at = et
                        print(json.dumps(scan_out, ensure_ascii=False), flush=True)
                        if args.discord and scan_out.get("shadow_events"):
                            publish_shadow_events(scan_out["shadow_events"], et)
                    elif research_tap is not None and args.watch:
                        reason = ("flat_cutoff" if et.time() >= flat_cutoff else
                                  "entry_cutoff" if not before_entry_cutoff else
                                  "quota" if not allow_new else
                                  "capacity" if not can_poll_entries else "cadence")
                        evidence.skipped_scan(research_tap, et, reason)

                    if stock_feed and main_open and research_tap is not None:
                        try:
                            stock_feed.refresh(client, book.open_positions("MAIN"), flat_cutoff,
                                               urgent_ids=urgent_ids)
                        except sqlite3.Error:
                            # Budget storage is mandatory for polling, never for checking existing exits.
                            print('{"status":"ICT_BUDGET_STORE_UNAVAILABLE"}', flush=True)
                    _check_quota(client.monthly_remaining)
                    if args.once:
                        return 0

                if args.watch and args.discord:
                    try:
                        status = publish_daily_report(
                            book, datetime.now(ET).date().isoformat(), client.monthly_remaining, health=health
                        )
                        print(json.dumps({"discord": status, "channel": "report"}, ensure_ascii=False), flush=True)
                    except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
                        print(json.dumps({"discord": "FAILED", "channel": "report", "reason": str(exc)}),
                              file=sys.stderr)
            except ra.GracefulShutdown:
                print(json.dumps({"status": "GRACEFUL_SHUTDOWN", "signal": shutdown_state.requested_signal}), flush=True)
            finally:
                shutdown_state.begin_cleanup()
                if research_tap is not None:
                    tap_close_ok = research_tap.close(timeout=20.0) and tap_close_ok
                    research_tap = None
                if research_arch is not None:
                    research_arch.close()
                    research_arch = None
                if book is not None:
                    book.close()
                    book = None
          except (NightwatchError, DataUnavailable, FlowBookError) as exc:
            print(json.dumps({"status": "STARTUP_FAILURE", "reason": str(exc)}), file=sys.stderr)
            if args.discord:
                _safe_deliver({
                    "event_type": "fault",
                    "title_prefix": "Flow 异动归因",
                    "signal_id": "flow-startup-failure",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "reason": str(exc),
                }, channel="ops")
            return 2
          except ra.GracefulShutdown:
            print(json.dumps({"status": "GRACEFUL_SHUTDOWN", "signal": shutdown_state.requested_signal}), flush=True)
          finally:
            shutdown_state.begin_cleanup()
            if research_tap is not None:
                tap_close_ok = research_tap.close(timeout=20.0) and tap_close_ok
                research_tap = None
            if research_arch is not None:
                research_arch.close()
                research_arch = None
            if book is not None:
                book.close()
                book = None
    return 0 if tap_close_ok else 3


if __name__ == "__main__":
    raise SystemExit(main())
