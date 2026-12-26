"""Timed, read-only GEX Heatmap 0DTE/1DTE directional buyer monitor.

Scans 15 liquid watchlist tickers every 5 minutes (09:35–15:00 ET) using
1-unit Nightwatch Heatmap snapshots and switches to 1-minute batched option
NBBO + parity-spot marking while any local shadow position is open (through
15:50 ET 0DTE close). Never submits live or paper broker orders.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
import fcntl
import json
import math
import sqlite3
import sys
import time as wall_time
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from discord_notifier import DeliveryError, deliver
from quote_health import WideSpreadHoldTracker
from gex_buyer_paper import BuyerBookError, GexBuyerBook
from gex_buyer_strategy import (
    BuyerCandidate,
    BuyerDataError,
    DEFAULT_WATCHLIST,
    HeatmapFrame,
    STRATEGY_VERSION,
    evaluate_gex_buyer,
    parse_heatmap_frame,
    parse_ts,
)
from market_calendar import is_nyse_trading_day, nyse_session_boundaries
from market_monitor import DataUnavailable, assert_discover
from nightwatch_client import NightwatchClient, NightwatchError
import research_archive as ra
import shared_heatmap_cache as shc

ET = ZoneInfo("America/New_York")
SNAPSHOT_DB = Path("state/gex_buyer_snapshots.sqlite3")
LOCK_PATH = Path("state/gex_buyer.lock")
QUOTA_WARN_THRESHOLD = 15000
QUOTA_PAUSE_ENTRIES_THRESHOLD = 3000


def completed_bucket_end(bucket_at: datetime) -> datetime:
    """Return completion instant of a 5-minute Nightwatch Heatmap bucket."""
    return bucket_at + timedelta(minutes=5)


class SnapshotStore:
    def __init__(self, path: Path = SNAPSHOT_DB):
        self.db_path = Path(path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.db_path)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS snapshots "
            "(ticker TEXT NOT NULL, bucket_at TEXT NOT NULL, session_date_et TEXT NOT NULL, "
            "payload TEXT NOT NULL, PRIMARY KEY (ticker, bucket_at))"
        )
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def save(self, ticker: str, response: dict, now: datetime) -> HeatmapFrame:
        frame = parse_heatmap_frame(ticker, response, now, check_freshness=True)
        bucket = frame.bucket_at.isoformat()
        row = self.db.execute(
            "SELECT payload FROM snapshots WHERE ticker = ? AND bucket_at = ?",
            (frame.ticker, bucket),
        ).fetchone()
        if row is not None:
            prior = json.loads(row[0])
            if prior.get("data") != response.get("data"):
                raise BuyerDataError(f"{frame.ticker} completed Heatmap bucket changed after storage")
            return frame
        self.db.execute(
            "INSERT INTO snapshots VALUES (?, ?, ?, ?)",
            (frame.ticker, bucket, frame.session_date_et, json.dumps(response)),
        )
        self.db.commit()
        return frame

    def session_frames(self, ticker: str, session_date_et: str, now: datetime) -> list[HeatmapFrame]:
        rows = self.db.execute(
            "SELECT payload FROM snapshots WHERE ticker = ? AND session_date_et = ? ORDER BY bucket_at ASC",
            (ticker.upper(), session_date_et),
        ).fetchall()
        frames: list[HeatmapFrame] = []
        for (raw_json,) in rows:
            try:
                fr = parse_heatmap_frame(
                    ticker, json.loads(raw_json), now, check_freshness=False, enforce_causal=True
                )
                if fr.bucket_at + timedelta(minutes=5) <= now:
                    frames.append(fr)
            except BuyerDataError:
                continue
        frames.sort(key=lambda f: f.bucket_at)
        return frames

    def latest_spot_records(
        self,
        session_date_et: str,
        now: datetime | None = None,
        *,
        max_age_sec: float = 900.0,
    ) -> dict[str, tuple[float, datetime]]:
        rows = self.db.execute(
            "SELECT ticker, bucket_at, payload FROM snapshots "
            "WHERE session_date_et = ? ORDER BY ticker ASC, bucket_at DESC",
            (session_date_et,),
        ).fetchall()
        out: dict[str, tuple[float, datetime]] = {}
        for tk, bucket_raw, raw_json in rows:
            if tk in out:
                continue
            try:
                b_dt = parse_ts(str(bucket_raw))
                bucket_end = completed_bucket_end(b_dt)
                if now is not None and (bucket_end > now or (now - bucket_end).total_seconds() > max_age_sec):
                    continue
                spot = float(json.loads(raw_json)["data"]["spot_usd"])
                if math.isfinite(spot) and spot > 0:
                    out[tk] = (spot, bucket_end)
            except (KeyError, TypeError, ValueError):
                continue
        return out

    def latest_spots(
        self,
        session_date_et: str,
        now: datetime | None = None,
        *,
        max_age_sec: float = 900.0,
    ) -> dict[str, float]:
        return {
            tk: val[0]
            for tk, val in self.latest_spot_records(session_date_et, now, max_age_sec=max_age_sec).items()
        }


def next_scan_tick(now: datetime) -> datetime:
    et = now.astimezone(ET)
    start = et.replace(hour=9, minute=35, second=25, microsecond=0)
    if et < start:
        return start
    elapsed = (et - start).total_seconds()
    return start + timedelta(minutes=5 * (math.floor(elapsed / 300) + 1))


def next_mark_tick(now: datetime) -> datetime:
    et = now.astimezone(ET)
    start = et.replace(hour=9, minute=35, second=25, microsecond=0)
    if et < start:
        return start
    elapsed = (et - start).total_seconds()
    return start + timedelta(seconds=30 * (math.floor(elapsed / 30) + 1))


def _fetch_quotes_map(client: NightwatchClient, symbols: list[str]) -> dict[str, dict]:
    unique = list(dict.fromkeys(str(s).strip().upper().split(":")[-1] for s in symbols if s))
    out: dict[str, dict] = {}
    for i in range(0, len(unique), 50):
        chunk = unique[i : i + 50]
        resp = client.option_quotes_batch(chunk)
        if not isinstance(resp, dict) or resp.get("_meta", {}).get("stale"):
            raise NightwatchError("option quotes response stale or invalid")
        data = resp.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("quotes"), list):
            raise NightwatchError("option quotes response shape unverified")
        for q in data["quotes"]:
            if isinstance(q, dict) and q.get("contract_symbol"):
                sym = str(q["contract_symbol"]).strip().upper().split(":")[-1]
                out[sym] = q
        missing = [s for s in chunk if s not in out]
        if missing:
            retry_resp = client.option_quotes_batch(missing)
            if isinstance(retry_resp, dict) and not retry_resp.get("_meta", {}).get("stale"):
                retry_data = retry_resp.get("data")
                if isinstance(retry_data, dict) and isinstance(retry_data.get("quotes"), list):
                    for q in retry_data["quotes"]:
                        if isinstance(q, dict) and q.get("contract_symbol"):
                            sym = str(q["contract_symbol"]).strip().upper().split(":")[-1]
                            out[sym] = q
    return out


def run_scan_cycle(
    client: NightwatchClient,
    store: SnapshotStore,
    book: GexBuyerBook | None,
    tickers: tuple[str, ...],
    now: datetime,
    *,
    allow_new_entries: bool = True,
    now_fn: Callable[[], datetime] | None = None,
    archive_tap: object | None = None,
) -> dict:
    session = now.astimezone(ET).date().isoformat()
    open_rows = book.open_positions() if book else []
    open_tickers = {r["ticker"] for r in open_rows}

    candidates: list[BuyerCandidate] = []
    entry_checks = {}
    latest_spot_recs = store.latest_spot_records(session, now)
    latest_spots: dict[str, float] = {tk: v[0] for tk, v in latest_spot_recs.items()}
    latest_spot_times: dict[str, datetime] = {tk: v[1] for tk, v in latest_spot_recs.items()}
    ticker_errors: dict[str, str] = {}

    shared_db = store.db_path.parent / "shared_heatmap_cache.sqlite3"
    expected_bucket = shc.latest_completed_5m_bucket(now)

    for tk in tickers:
        try:
            raw = shc.read_completed_snapshot_for_bucket(
                tk,
                expected_bucket,
                now,
                db_path=shared_db,
                exclude_source="gex_buyer",
            )
            if raw is not None:
                try:
                    parse_heatmap_frame(tk, raw, now, check_freshness=True)
                except BuyerDataError:
                    raw = None
            if raw is None:
                raw = client.heatmap_snapshot_for(tk)
            received_utc = datetime.now(timezone.utc).isoformat()
            frame = store.save(tk, raw, now)
            shc.put_completed_snapshot(tk, raw, now, source="gex_buyer", db_path=shared_db)
            if archive_tap is not None:
                bucket_iso = frame.bucket_at.astimezone(timezone.utc).isoformat()
                archive_tap.tap_record(
                    record_key=f"gex_heatmap_5m:{tk}:{bucket_iso}",
                    dataset="gex_heatmap_5m",
                    session_date_et=session,
                    ticker=tk,
                    event_at_utc=bucket_iso,
                    received_at_utc=received_utc,
                    payload=raw,
                    metadata={"source": "gex_buyer_monitor.run_scan_cycle", "expiration": frame.exp},
                )
            bucket_end = completed_bucket_end(frame.bucket_at)
            now_utc = now.astimezone(timezone.utc)
            if bucket_end.astimezone(timezone.utc) <= now_utc and (now_utc - bucket_end.astimezone(timezone.utc)).total_seconds() <= 900.0:
                latest_spots[tk] = frame.spot
                latest_spot_times[tk] = bucket_end
            if allow_new_entries and tk not in open_tickers:
                history = store.session_frames(tk, session, now)
                cand, _reasons = evaluate_gex_buyer(tk, history, now)
                entry_checks[tk] = {"visible": received_utc, "reasons": list(_reasons or [])}
                if cand is not None:
                    candidates.append(cand)
            else:
                entry_checks[tk] = {"reasons": ["occupied" if tk in open_tickers else "quota"]}
        except (NightwatchError, BuyerDataError, KeyError, TypeError, ValueError) as exc:
            ticker_errors[tk] = str(exc)

    needed_symbols: list[str] = []
    for row in open_rows:
        needed_symbols.append(str(row["contract_symbol"]))
        needed_symbols.append(str(row["parity_symbol"]))
    for cand in candidates:
        needed_symbols.append(cand.contract_symbol)

    quotes_map: dict[str, dict] = {}
    quote_error: str | None = None
    if needed_symbols:
        try:
            quotes_map = _fetch_quotes_map(client, needed_symbols)
        except (NightwatchError, ValueError) as exc:
            quote_error = str(exc)

    quote_now = now_fn() if now_fn is not None else now
    shadow_events: list[dict] = []
    if book and open_rows:
        shadow_events = book.mark_open_positions(
            quotes_map, latest_spots, quote_now, fallback_spot_times=latest_spot_times
        )
        if quote_error:
            for event in shadow_events:
                event["reason"] = quote_error

    candidates.sort(key=lambda c: c.score, reverse=True)
    if book and allow_new_entries and candidates and not quote_error:
        for cand in candidates:
            q = quotes_map.get(cand.contract_symbol)
            if q is None:
                continue
            try:
                opened = book.open_from_candidate(cand, q, quote_now)
                shadow_events.append(opened)
            except BuyerBookError as exc:
                shadow_events.append({
                    "status": "SHADOW_SKIPPED",
                    "ticker": cand.ticker,
                    "contract_symbol": cand.contract_symbol,
                    "reason": str(exc),
                })

    result_payload = {
        "status": "SCAN_5M",
        "checked_at": now.isoformat(),
        "scanned_tickers": len(tickers) - len(ticker_errors),
        "ticker_errors": ticker_errors,
        "candidates": [
            {
                "ticker": c.ticker,
                "direction": c.direction,
                "structure_type": c.structure_type,
                "score": c.score,
                "contract_symbol": c.contract_symbol,
                "spot_usd": c.spot_usd,
                "stop_loss_spot": c.stop_loss_spot,
                "target_spot": c.target_spot,
            }
            for c in candidates
        ],
        "shadow_events": shadow_events,
    }
    if archive_tap is not None:
        q_now_iso = quote_now.astimezone(timezone.utc).isoformat()
        for sym, q in quotes_map.items():
            archive_tap.tap_record(
                record_key=f"gex_option_quote:{sym}:{q.get('quoted_at') or q_now_iso}",
                dataset="gex_option_quote",
                session_date_et=session,
                ticker=str(sym),
                event_at_utc=str(q.get("quoted_at") or q_now_iso),
                received_at_utc=q_now_iso,
                payload=q,
                metadata={"source": "gex_buyer_monitor.run_scan_cycle"},
            )
        archive_tap.tap_decision(
            audit_id=f"gex_buyer:{now.astimezone(timezone.utc).isoformat()}",
            engine="gex_buyer",
            session_date_et=session,
            ticker="MULTI",
            decided_at_utc=now.astimezone(timezone.utc).isoformat(),
            status="SCAN_5M",
            payload=dict(result_payload, entry_checks=entry_checks, decision_at=q_now_iso),
        )
    return result_payload


def run_mark_cycle(
    client: NightwatchClient,
    store: SnapshotStore,
    book: GexBuyerBook,
    now: datetime,
    *,
    now_fn: Callable[[], datetime] | None = None,
    archive_tap: object | None = None,
) -> dict:
    session = now.astimezone(ET).date().isoformat()
    open_rows = book.open_positions()
    if not open_rows:
        return {"status": "MARK_1M", "checked_at": now.isoformat(), "shadow_events": []}
    symbols: list[str] = []
    for row in open_rows:
        symbols.append(str(row["contract_symbol"]))
        symbols.append(str(row["parity_symbol"]))
    latest_spot_recs = store.latest_spot_records(session, now)
    latest_spots = {tk: v[0] for tk, v in latest_spot_recs.items()}
    latest_spot_times = {tk: v[1] for tk, v in latest_spot_recs.items()}
    quote_error = None
    try:
        quotes_map = _fetch_quotes_map(client, symbols)
    except (NightwatchError, ValueError) as exc:
        quotes_map = {}
        quote_error = str(exc)
    quote_now = now_fn() if now_fn is not None else now
    shadow_events = book.mark_open_positions(
        quotes_map, latest_spots, quote_now, fallback_spot_times=latest_spot_times
    )
    if quote_error:
        for event in shadow_events:
            event["reason"] = quote_error
    result_payload = {
        "status": "MARK_1M",
        "checked_at": now.isoformat(),
        "shadow_events": shadow_events,
    }
    if archive_tap is not None:
        q_now_iso = quote_now.astimezone(timezone.utc).isoformat()
        for sym, q in quotes_map.items():
            archive_tap.tap_record(
                record_key=f"gex_option_quote:{sym}:{q.get('quoted_at') or q_now_iso}",
                dataset="gex_option_quote",
                session_date_et=session,
                ticker=str(sym),
                event_at_utc=str(q.get("quoted_at") or q_now_iso),
                received_at_utc=q_now_iso,
                payload=q,
                metadata={"source": "gex_buyer_monitor.run_mark_cycle"},
            )
        archive_tap.tap_decision(
            audit_id=f"gex_buyer_mark:{q_now_iso}",
            engine="gex_buyer",
            session_date_et=session,
            ticker="MULTI",
            decided_at_utc=q_now_iso,
            status="MARK_1M",
            payload=result_payload,
        )
    return result_payload


def _fault_bucket_id(prefix: str, now: datetime, bucket_minutes: int = 15) -> str:
    et = now.astimezone(ET)
    floored = et.replace(minute=et.minute - (et.minute % bucket_minutes), second=0, microsecond=0)
    return f"{prefix}-{floored.isoformat()}"


def _safe_deliver(event: dict, *, channel: str | None = None) -> bool:
    try:
        status = deliver(event, channel=channel)
        print(json.dumps({"discord": status, "channel": channel}, ensure_ascii=False), flush=True)
        return True
    except (DeliveryError, ValueError, sqlite3.Error, OSError) as exc:
        print(json.dumps({"discord": "FAILED", "channel": channel, "reason": str(exc)}, ensure_ascii=False),
              file=sys.stderr)
        return False


def _fmt_strike(strike: float | None) -> str:
    if strike is None:
        return ""
    return f"{float(strike):g}"


def _structure_label_cn(structure_type: str | None, direction: str | None) -> str:
    dir_cn = "看涨" if direction == "BULLISH" else "看跌" if direction == "BEARISH" else (direction or "")
    mapping = {
        "SHORT_GAMMA_VACUUM_SQUEEZE": "逼空",
        "SPRINGBOARD_STRUCTURE": "跳板",
        "CLIFF_STRUCTURE": "悬崖",
    }
    base = mapping.get(str(structure_type or ""), str(structure_type or "结构"))
    return f"{base}（{dir_cn}）" if dir_cn else base


def _exit_reason_cn(reason: str | None) -> str:
    mapping = {
        "INITIAL_STOP_LOSS": "触及初始止损（-22% 硬止损）",
        "DEAD_MOMENTUM_TRUNCATE_10M": "18 分钟动能衰减截断",
        "TIME_DECAY_STAGNATION": "25 分钟横盘滞涨退出",
        "TRAILING_STOP": "连续棘轮锁利回落触发",
        "SPOT_STOP_LOSS": "触及现货止损 / 保本止损线",
        "STRUCTURE_TARGET": "到达结构目标位",
        "HARD_TAKE_PROFIT": "触及 +150% 硬止盈上限",
        "SCALE_OUT_50": "触及 +80% 减半止盈",
        "EOD_0DTE_CLOSE": "15:40 ET 0DTE 尾盘强平（避开 MOC 跳空）",
    }
    raw = str(reason or "平仓")
    return mapping.get(raw, raw)


def publish_shadow_events(events: list[dict], now: datetime) -> None:
    session = now.astimezone(ET).date().isoformat()
    now_hm = now.astimezone(ET).strftime("%H:%M")
    for ev in events:
        status = ev.get("status")
        if status == "SHADOW_OPEN":
            strike_txt = _fmt_strike(ev.get("strike_usd"))
            right = ev.get("right", "")
            short_c = f"{strike_txt}{right}" if strike_txt and right else ev.get("contract_symbol", "")
            cat_cn = _structure_label_cn(ev.get("structure_type"), ev.get("direction"))
            entry_px = float(ev["entry_price"])
            qty = int(ev.get("quantity") or 1)
            total_cost = entry_px * 100.0 * qty
            single_cost = entry_px * 100.0
            bid_px = ev.get("bid_price")
            ask_px = ev.get("ask_price")
            px_text = (
                f"${entry_px:.2f}（按 ask；bid {float(bid_px):.2f} / ask {float(ask_px):.2f}）"
                if bid_px is not None and ask_px is not None
                else f"${entry_px:.2f}（按 ask）"
            )
            entry_spot = float(ev["entry_spot"])
            target_spot = float(ev["target_spot"])
            stop_spot = float(ev["stop_loss_spot"])
            risk_pts = abs(entry_spot - stop_spot)
            rr_text = f"{abs(target_spot - entry_spot) / risk_pts:.2f}" if risk_pts > 1e-6 else "N/A"
            env_text = (
                f"{ev.get('regime')} / {ev.get('node_growth')} / {ev.get('wall_migration')}"
                if ev.get("regime")
                else ("0DTE" if ev.get("is_0dte") else "近月")
            )
            notes_val = ev.get("notes")
            if isinstance(notes_val, (list, tuple)):
                basis_text = "；".join(str(x) for x in notes_val if x) or str(ev.get("note", "local hypothetical buy"))
            else:
                basis_text = str(notes_val or ev.get("note", "local hypothetical buy"))
            _safe_deliver({
                "event_type": "shadow_open",
                "title_prefix": "GEX 方向买方",
                "signal_id": ev["simulation_id"],
                "session_date_et": session,
                "ticker": ev["ticker"],
                "structure": ev["structure_type"],
                "score": f"{ev['score']:.1f}/100",
                "direction": f"{ev['direction']} ({right})",
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} × {qty}",
                "entry_price": f"${entry_px:.2f}",
                "target_spot": f"{target_spot:.2f}",
                "stop_spot": f"{stop_spot:.2f}",
                "reason": basis_text,
                "embed_title": f"🟢 开仓 {ev['ticker']} {short_c}｜{cat_cn}",
                "embed_fields": [
                    {"name": "类别", "value": cat_cn, "inline": True},
                    {"name": "开仓时间 (美东)", "value": ev.get("opened_at_et") or now_hm, "inline": True},
                    {"name": "评分", "value": f"{ev['score']:.0f}（≥55 放行）", "inline": True},
                    {"name": "期权买入价", "value": px_text, "inline": True},
                    {"name": "张数 / 总成本", "value": f"{qty} 张 / ${total_cost:,.0f}（单张 ${single_cost:,.0f}）", "inline": True},
                    {"name": "合约", "value": f"`{ev['contract_symbol']}`\n(到期 {ev['expiration']})", "inline": True},
                    {"name": "开仓现价", "value": f"{entry_spot:.2f}", "inline": True},
                    {"name": "目标价", "value": f"{target_spot:.2f}", "inline": True},
                    {"name": "现货止损", "value": f"{stop_spot:.2f}", "inline": True},
                    {"name": "结构盈亏比", "value": rr_text, "inline": True},
                    {"name": "环境 / 演化 / 迁移", "value": env_text, "inline": True},
                    {"name": "周期", "value": "0DTE 当日到期" if ev.get("is_0dte") else "1DTE+ 短波段", "inline": True},
                    {"name": "开仓依据", "value": basis_text, "inline": False},
                ],
                "embed_footer": f"{ev['simulation_id']} · 本地模拟盘（假设成交，非券商订单）",
            }, channel="gex_buyer")
        elif status == "SHADOW_SCALE_OUT":
            strike_txt = _fmt_strike(ev.get("strike_usd"))
            right = ev.get("right", "")
            short_c = f"{strike_txt}{right}" if strike_txt and right else ev.get("contract_symbol", "")
            cat_cn = _structure_label_cn(ev.get("structure_type"), ev.get("direction"))
            pnl = float(ev["realized_pnl_usd"])
            pnl_s = f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}"
            held = ev.get("held_minutes")
            time_txt = f"{ev.get('closed_at_et') or now_hm}（持仓 {held} 分钟）" if held is not None else (ev.get("closed_at_et") or now_hm)
            spot_txt = (
                f"{float(ev['entry_spot']):.2f} → {float(ev['exit_spot']):.2f}"
                if ev.get("entry_spot") is not None and ev.get("exit_spot") is not None
                else "N/A"
            )
            _safe_deliver({
                "event_type": "exit_signal",
                "title_prefix": "GEX 方向买方",
                "signal_id": f"{ev['simulation_id']}-scale50",
                "session_date_et": session,
                "ticker": ev["ticker"],
                "structure": ev["structure_type"],
                "direction": ev["direction"],
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} 平半 {ev['sold_qty']} 张 / 留 {ev['remaining_qty']} 张",
                "entry_price": f"${ev['entry_price']:.2f}",
                "exit_price": f"${ev['exit_price']:.2f}",
                "roi_pct": f"{ev['roi_pct']:+.1f}%",
                "realized_pnl_usd": ev["realized_pnl_usd"],
                "reason": ev.get("reason", "SCALE_OUT_50"),
                "embed_title": f"🟡 减半止盈 {ev['ticker']} {short_c}｜{pnl_s} ({ev['roi_pct']:+.1f}%)",
                "embed_fields": [
                    {"name": "类别", "value": cat_cn, "inline": True},
                    {"name": "触发时间 (美东)", "value": time_txt, "inline": True},
                    {"name": "卖出价格", "value": f"${ev['exit_price']:.2f}（买入 ${ev['entry_price']:.2f}）", "inline": True},
                    {"name": "落袋盈亏", "value": f"{pnl_s}（平半 {ev['sold_qty']} 张）", "inline": True},
                    {"name": "现价变化", "value": spot_txt, "inline": True},
                    {"name": "剩余持仓", "value": f"留 {ev['remaining_qty']} 张\n`{ev['contract_symbol']}`", "inline": True},
                    {"name": "触发原因", "value": _exit_reason_cn(ev.get("reason")), "inline": False},
                ],
                "embed_footer": f"{ev['simulation_id']} · 本地模拟盘（假设成交，非券商订单）",
            }, channel="gex_buyer")
        elif status == "SHADOW_CLOSE":
            strike_txt = _fmt_strike(ev.get("strike_usd"))
            right = ev.get("right", "")
            short_c = f"{strike_txt}{right}" if strike_txt and right else ev.get("contract_symbol", "")
            cat_cn = _structure_label_cn(ev.get("structure_type"), ev.get("direction"))
            pnl = float(ev["realized_pnl_usd"])
            pnl_s = f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}"
            icon = "✅" if pnl >= 0 else "❌"
            held = ev.get("held_minutes")
            time_txt = f"{ev.get('closed_at_et') or now_hm}（持仓 {held} 分钟）" if held is not None else (ev.get("closed_at_et") or now_hm)
            if ev.get("entry_spot") is not None and ev.get("exit_spot") is not None:
                tgt = ev.get("target_spot")
                tgt_txt = f"（目标 {_fmt_strike(tgt)}）" if tgt is not None else ""
                spot_txt = f"{float(ev['entry_spot']):.2f} → {float(ev['exit_spot']):.2f}{tgt_txt}"
            else:
                spot_txt = "N/A"
            peak = ev.get("peak_roi_pct")
            peak_txt = f"{float(peak):+.1f}%\n`{ev['contract_symbol']}`" if peak is not None else f"`{ev['contract_symbol']}`"
            reason_cn = _exit_reason_cn(ev.get("reason"))
            trail_lvl = ev.get("trailing_stop_level_pct")
            if ev.get("reason") == "TRAILING_STOP" and peak is not None and trail_lvl is not None:
                reason_cn = f"{reason_cn}：期间最高 {float(peak):+.1f}%，锁利线 {float(trail_lvl):+.1f}%，回落到 {ev['roi_pct']:+.1f}% 触发"
            reason_full = f"{reason_cn}（含估算手续费 ${ev.get('fees_usd', 0.0):.2f}）"
            opened_tag = f"开仓 {ev['opened_at_et']} · " if ev.get("opened_at_et") else ""
            _safe_deliver({
                "event_type": "shadow_close",
                "title_prefix": "GEX 方向买方",
                "signal_id": f"{ev['simulation_id']}-close",
                "session_date_et": session,
                "ticker": ev["ticker"],
                "structure": ev["structure_type"],
                "direction": ev["direction"],
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} × {ev['quantity']}",
                "entry_price": f"${ev['entry_price']:.2f}",
                "exit_price": f"${ev['exit_price']:.2f}",
                "roi_pct": f"{ev['roi_pct']:+.1f}%",
                "realized_pnl_usd": ev["realized_pnl_usd"],
                "reason": reason_full,
                "embed_title": f"{icon} 平仓 {ev['ticker']} {short_c}｜{pnl_s} ({ev['roi_pct']:+.1f}%)",
                "embed_fields": [
                    {"name": "类别", "value": cat_cn, "inline": True},
                    {"name": "平仓时间 (美东)", "value": time_txt, "inline": True},
                    {"name": "平仓价格", "value": f"${ev['exit_price']:.2f}（买入 ${ev['entry_price']:.2f}）", "inline": True},
                    {"name": "净盈亏", "value": f"{pnl_s}（{ev['roi_pct']:+.1f}%，{ev['quantity']} 张）", "inline": True},
                    {"name": "现价", "value": spot_txt, "inline": True},
                    {"name": "峰值 / 合约", "value": peak_txt, "inline": True},
                    {"name": "平仓原因", "value": reason_full, "inline": False},
                ],
                "embed_footer": f"{ev['simulation_id']} · {opened_tag}本地模拟盘（假设成交，非券商订单）",
            }, channel="gex_buyer")
        elif status == "SHADOW_URGENT_REVIEW":
            _safe_deliver({
                "event_type": "fault",
                "title_prefix": "GEX 方向买方",
                "signal_id": _fault_bucket_id(f"gex-buyer-fault-{ev.get('ticker', 'unknown')}", now, 15),
                "session_date_et": session,
                "ticker": ev.get("ticker"),
                "contract": ev.get("contract_symbol"),
                "reason": ev.get("reason", "quote unavailable while position open"),
            }, channel="ops")


def _format_buyer_summary(summary: dict) -> str:
    win_rate = f"{summary['win_rate_pct']}%" if summary.get("win_rate_pct") is not None else "N/A"
    return (
        f"已平仓 {summary['closed_trades']} 笔｜胜率 {win_rate}｜"
        f"净盈亏 ${summary['total_realized_pnl_usd']}（含费 ${summary.get('total_fees_usd', 0.0)}）｜"
        f"最大回撤 ${summary['max_drawdown_usd']}｜未平仓 {summary['open_count']} 笔"
    )


def publish_daily_report(
    book: GexBuyerBook,
    session_date: str,
    quota_remaining: int | None,
    *,
    deliver_fn=deliver,
) -> str:
    event = {
        "event_type": "report",
        "title_prefix": "GEX 方向买方",
        "signal_id": "gex-buyer-daily-close",
        "session_date_et": session_date,
        "session_summary": _format_buyer_summary(book.summary(session=session_date)),
        "cumulative_summary": _format_buyer_summary(book.summary()),
        "quota_remaining": quota_remaining,
        "reason": "GEX 0DTE/1DTE 方向买方收盘自动复盘（15只核心标的｜本地影子账本）",
    }
    return deliver_fn(event, channel="report")


def _parse_tickers(raw: str | None) -> tuple[str, ...]:
    if not raw:
        return DEFAULT_WATCHLIST
    items = tuple(dict.fromkeys(p.strip().upper() for p in raw.split(",") if p.strip()))
    if not items:
        raise ValueError("tickers list cannot be empty")
    return items


def main() -> int:
    parser = argparse.ArgumentParser(description="GEX Heatmap 0DTE/1DTE directional buyer monitor")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--once", action="store_true", help="run one scan cycle")
    group.add_argument("--watch", action="store_true", help="poll 09:35–15:50 ET")
    parser.add_argument("--shadow", action="store_true", help="enable local shadow ledger")
    parser.add_argument("--discord", action="store_true", help="send notifications to Discord")
    parser.add_argument("--tickers", help="comma-separated watchlist override")
    parser.add_argument("--no-research-archive", action="store_true", help="disable automatic passive research archive tap")
    parser.add_argument("--research-archive-dir", default=str(ra.DEFAULT_RESEARCH_DIR), help="research archive root directory")
    args = parser.parse_args()

    tickers = _parse_tickers(args.tickers)
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another gex_buyer_monitor is already running", file=sys.stderr)
            return 1

        if args.watch and not is_nyse_trading_day(datetime.now(ET).date()):
            print(json.dumps({"status": "MARKET_CLOSED", "reason": "weekend or NYSE holiday"}), flush=True)
            if args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "title_prefix": "GEX 方向买方",
                    "signal_id": "gex-buyer-market-closed",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "reason": "周末或 NYSE 法定假日，今日休市跳过 GEX 买方监控",
                }, channel="ops")
            return 0

        try:
            client = NightwatchClient(min_interval_seconds=1.5)
            remaining = assert_discover(client.discover())
            print(json.dumps({
                "status": "READY_GEX_BUYER",
                "tickers": len(tickers),
                "quota_monthly_remaining": remaining,
            }), flush=True)
            if args.watch and args.discord:
                _safe_deliver({
                    "event_type": "ops",
                    "title_prefix": "GEX 方向买方",
                    "signal_id": "gex-buyer-startup",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "quota_remaining": remaining,
                    "reason": (
                        f"GEX 0DTE/1DTE 买方已就绪（{len(tickers)} 只核心标的｜"
                        "3层评分≥55｜价差≤8%｜止损-22%/+150%双轨棘轮）"
                    ),
                }, channel="ops")

            store = SnapshotStore()
            book = GexBuyerBook() if args.shadow else None
            research_arch, research_tap = ra.create_engine_archive_tap(
                "gex_buyer_monitor",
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
                            "title_prefix": "GEX 方向买方",
                            "signal_id": "quota-pause-entries",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": f"Nightwatch 月剩余额度仅 {rem} (< {QUOTA_PAUSE_ENTRIES_THRESHOLD})，暂停新开仓，仅保留持仓盯盘",
                        }, channel="ops")
                elif rem < QUOTA_WARN_THRESHOLD and not quota_warned:
                    quota_warned = True
                    if args.watch and args.discord:
                        _safe_deliver({
                            "event_type": "ops",
                            "title_prefix": "GEX 方向买方",
                            "signal_id": "quota-warning",
                            "session_date_et": session_et,
                            "quota_remaining": rem,
                            "reason": f"Nightwatch 月剩余额度低于预警线：{rem} (< {QUOTA_WARN_THRESHOLD})",
                        }, channel="ops")

            _check_quota(remaining)
            miss_streaks: dict[str, int] = {}
            wide_hold_tracker = WideSpreadHoldTracker("GEX 方向买方")
            tap_close_ok = True
            with ra.install_graceful_shutdown_handlers() as shutdown_state:
              try:
                while True:
                    now = datetime.now(timezone.utc)
                    et = now.astimezone(ET)
                    open_count = len(book.open_positions()) if book else 0
                    bounds = nyse_session_boundaries(
                        et.date(),
                        entry_end_default=(15, 0),
                        entry_lead_minutes=60,
                        flat_default=(15, 40),
                        flat_lead_minutes=20,
                        loop_end_default=(15, 50),
                        loop_lead_minutes=10,
                    )
                    entry_end_t = time(bounds["entry_end_hm"][0], bounds["entry_end_hm"][1], 25)
                    loop_end_t = time(bounds["loop_end_hm"][0], bounds["loop_end_hm"][1], 25)
                    due: datetime | None = None
                    if args.watch:
                        if et.time() >= loop_end_t:
                            break
                        if et.time() >= entry_end_t and open_count == 0:
                            break
                        due = next_mark_tick(now) if open_count > 0 else next_scan_tick(now)
                        if due.time() > loop_end_t:
                            break
                        if due.time() >= entry_end_t and open_count == 0:
                            break
                        wall_time.sleep(max(0.0, (due - et).total_seconds()))
                        now = datetime.now(timezone.utc)
                        et = now.astimezone(ET)

                    _check_quota(client.monthly_remaining)
                    allow_new = (
                        (client.monthly_remaining is None or client.monthly_remaining >= QUOTA_PAUSE_ENTRIES_THRESHOLD)
                        and et.time() < entry_end_t
                    )
                    is_5m_scan_slot = (due is None) or (due.minute % 5 == 0 and due.second == 25)
                    if args.watch and open_count > 0 and (not is_5m_scan_slot or et.time() >= entry_end_t):
                        assert book is not None
                        out = run_mark_cycle(
                            client,
                            store,
                            book,
                            now,
                            now_fn=lambda: datetime.now(timezone.utc),
                            archive_tap=research_tap,
                        )
                    else:
                        out = run_scan_cycle(
                            client,
                            store,
                            book,
                            tickers,
                            now,
                            allow_new_entries=allow_new,
                            now_fn=lambda: datetime.now(timezone.utc),
                            archive_tap=research_tap,
                        )
                    _check_quota(client.monthly_remaining)
                    print(json.dumps(out, ensure_ascii=False), flush=True)
                    events_to_publish: list[dict] = []
                    for ev in out.get("shadow_events", []):
                        st = ev.get("status")
                        key = str(
                            ev.get("simulation_id")
                            or ev.get("contract_symbol")
                            or ev.get("ticker")
                            or "unknown"
                        )
                        if st == "SHADOW_URGENT_REVIEW":
                            miss_streaks[key] = miss_streaks.get(key, 0) + 1
                            if miss_streaks[key] >= 2:
                                events_to_publish.append(ev)
                        else:
                            if st in ("SHADOW_HOLD", "SHADOW_SCALE_OUT", "SHADOW_CLOSE", "SHADOW_OPEN"):
                                miss_streaks.pop(key, None)
                            if st == "SHADOW_CLOSE":
                                wide_hold_tracker.clear(key)
                            elif st == "SHADOW_HOLD":
                                wh_event = wide_hold_tracker.observe(
                                    key,
                                    now,
                                    is_wide_hold=(ev.get("hold_reason") == "HOLD_STOPS_ON_HOLD"),
                                    ticker=str(ev.get("ticker") or ""),
                                    contract=str(ev.get("contract_symbol") or key),
                                    bid=ev.get("bid_usd"),
                                    ask=ev.get("ask_usd"),
                                    roi_pct=ev.get("roi_pct"),
                                )
                                if args.discord and wh_event:
                                    if _safe_deliver(wh_event, channel="ops") and wh_event.get("event_type") == "fault":
                                        wide_hold_tracker.mark_notified(key, now)
                            events_to_publish.append(ev)
                    if args.discord and events_to_publish:
                        publish_shadow_events(events_to_publish, now)
                    if args.once:
                        return 0

                if args.watch and args.discord and book is not None:
                    try:
                        status = publish_daily_report(
                            book, datetime.now(ET).date().isoformat(), client.monthly_remaining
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
                    tap_close_ok = research_tap.close(timeout=20.0)
                if research_arch is not None:
                    research_arch.close()
                store.close()
                if book:
                    book.close()
            if not tap_close_ok:
                return 3
        except (NightwatchError, DataUnavailable, BuyerDataError) as exc:
            print(json.dumps({"status": "STARTUP_FAILURE", "reason": str(exc)}), file=sys.stderr)
            if args.discord:
                _safe_deliver({
                    "event_type": "fault",
                    "title_prefix": "GEX 方向买方",
                    "signal_id": "gex-buyer-startup-failure",
                    "session_date_et": datetime.now(ET).date().isoformat(),
                    "reason": str(exc),
                }, channel="ops")
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
