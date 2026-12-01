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
from gex_buyer_paper import BuyerBookError, GexBuyerBook
from gex_buyer_strategy import (
    BuyerCandidate,
    BuyerDataError,
    DEFAULT_WATCHLIST,
    HeatmapFrame,
    evaluate_gex_buyer,
    parse_heatmap_frame,
)
from market_calendar import is_nyse_trading_day
from market_monitor import DataUnavailable, assert_discover
from nightwatch_client import NightwatchClient, NightwatchError

ET = ZoneInfo("America/New_York")
SNAPSHOT_DB = Path("state/gex_buyer_snapshots.sqlite3")
LOCK_PATH = Path("state/gex_buyer.lock")
QUOTA_WARN_THRESHOLD = 15000
QUOTA_PAUSE_ENTRIES_THRESHOLD = 3000


class SnapshotStore:
    def __init__(self, path: Path = SNAPSHOT_DB):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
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
                frames.append(parse_heatmap_frame(ticker, json.loads(raw_json), now, check_freshness=False))
            except BuyerDataError:
                continue
        frames.sort(key=lambda f: f.bucket_at)
        return frames

    def latest_spots(self, session_date_et: str) -> dict[str, float]:
        rows = self.db.execute(
            """SELECT s.ticker, s.payload FROM snapshots s
               INNER JOIN (
                   SELECT ticker, MAX(bucket_at) AS max_b FROM snapshots
                   WHERE session_date_et = ? GROUP BY ticker
               ) m ON s.ticker = m.ticker AND s.bucket_at = m.max_b""",
            (session_date_et,),
        ).fetchall()
        out: dict[str, float] = {}
        for tk, raw_json in rows:
            try:
                spot = float(json.loads(raw_json)["data"]["spot_usd"])
                if math.isfinite(spot) and spot > 0:
                    out[tk] = spot
            except (KeyError, TypeError, ValueError):
                continue
        return out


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
    cand_min = et.replace(second=0, microsecond=0)
    while True:
        sec = 25 if (cand_min.minute % 5 == 0) else 35
        cand = cand_min.replace(second=sec)
        if cand > et:
            return cand
        cand_min = cand_min + timedelta(minutes=1)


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
) -> dict:
    session = now.astimezone(ET).date().isoformat()
    open_rows = book.open_positions() if book else []
    open_tickers = {r["ticker"] for r in open_rows}

    candidates: list[BuyerCandidate] = []
    latest_spots: dict[str, float] = store.latest_spots(session)
    ticker_errors: dict[str, str] = {}

    for tk in tickers:
        try:
            raw = client.heatmap_snapshot_for(tk)
            frame = store.save(tk, raw, now)
            latest_spots[tk] = frame.spot
            if allow_new_entries and tk not in open_tickers:
                history = store.session_frames(tk, session, now)
                cand, _reasons = evaluate_gex_buyer(tk, history, now)
                if cand is not None:
                    candidates.append(cand)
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
        if quote_error:
            for row in open_rows:
                shadow_events.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": row["contract_symbol"],
                    "reason": quote_error,
                })
        else:
            shadow_events.extend(book.mark_open_positions(quotes_map, latest_spots, quote_now))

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

    return {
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


def run_mark_cycle(
    client: NightwatchClient,
    store: SnapshotStore,
    book: GexBuyerBook,
    now: datetime,
    *,
    now_fn: Callable[[], datetime] | None = None,
) -> dict:
    session = now.astimezone(ET).date().isoformat()
    open_rows = book.open_positions()
    if not open_rows:
        return {"status": "MARK_1M", "checked_at": now.isoformat(), "shadow_events": []}
    symbols: list[str] = []
    for row in open_rows:
        symbols.append(str(row["contract_symbol"]))
        symbols.append(str(row["parity_symbol"]))
    latest_spots = store.latest_spots(session)
    try:
        quotes_map = _fetch_quotes_map(client, symbols)
        quote_now = now_fn() if now_fn is not None else now
        shadow_events = book.mark_open_positions(quotes_map, latest_spots, quote_now)
    except (NightwatchError, ValueError) as exc:
        shadow_events = [
            {
                "status": "SHADOW_URGENT_REVIEW",
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "contract_symbol": row["contract_symbol"],
                "reason": str(exc),
            }
            for row in open_rows
        ]
    return {
        "status": "MARK_1M",
        "checked_at": now.isoformat(),
        "shadow_events": shadow_events,
    }


def _fault_bucket_id(prefix: str, now: datetime, bucket_minutes: int = 15) -> str:
    et = now.astimezone(ET)
    floored = et.replace(minute=et.minute - (et.minute % bucket_minutes), second=0, microsecond=0)
    return f"{prefix}-{floored.isoformat()}"


def _safe_deliver(event: dict, *, channel: str | None = None) -> None:
    try:
        status = deliver(event, channel=channel)
        print(json.dumps({"discord": status, "channel": channel}, ensure_ascii=False), flush=True)
    except (DeliveryError, ValueError) as exc:
        print(json.dumps({"discord": "FAILED", "channel": channel, "reason": str(exc)}, ensure_ascii=False),
              file=sys.stderr)


def publish_shadow_events(events: list[dict], now: datetime) -> None:
    session = now.astimezone(ET).date().isoformat()
    for ev in events:
        status = ev.get("status")
        if status == "SHADOW_OPEN":
            _safe_deliver({
                "event_type": "shadow_open",
                "title_prefix": "GEX 方向买方",
                "signal_id": ev["simulation_id"],
                "session_date_et": session,
                "ticker": ev["ticker"],
                "structure": ev["structure_type"],
                "score": f"{ev['score']:.1f}/100",
                "direction": f"{ev['direction']} ({ev['right']})",
                "expiration": ev["expiration"],
                "contract": f"{ev['contract_symbol']} × {ev['quantity']}",
                "entry_price": f"${ev['entry_price']:.2f}",
                "target_spot": f"{ev['target_spot']:.2f}",
                "stop_spot": f"{ev['stop_loss_spot']:.2f}",
                "reason": ev.get("note", "local hypothetical buy"),
            }, channel="gex_buyer")
        elif status == "SHADOW_SCALE_OUT":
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
            }, channel="gex_buyer")
        elif status == "SHADOW_CLOSE":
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
                "reason": f"{ev.get('reason')}（含估算手续费 ${ev.get('fees_usd', 0.0):.2f}）",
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
            try:
                while True:
                    now = datetime.now(timezone.utc)
                    et = now.astimezone(ET)
                    open_count = len(book.open_positions()) if book else 0
                    if args.watch:
                        if et.time() >= time(15, 50, 25):
                            break
                        if et.time() >= time(15, 0, 25) and open_count == 0:
                            break
                        due = next_mark_tick(now) if open_count > 0 else next_scan_tick(now)
                        if due.time() > time(15, 50, 25):
                            break
                        if due.time() >= time(15, 0, 25) and open_count == 0:
                            break
                        wall_time.sleep(max(0.0, (due - et).total_seconds()))
                        now = datetime.now(timezone.utc)
                        et = now.astimezone(ET)

                    _check_quota(client.monthly_remaining)
                    allow_new = (
                        (client.monthly_remaining is None or client.monthly_remaining >= QUOTA_PAUSE_ENTRIES_THRESHOLD)
                        and et.time() < time(15, 0, 25)
                    )
                    if args.watch and open_count > 0 and (et.minute % 5 != 0 or et.time() >= time(15, 0, 25)):
                        assert book is not None
                        out = run_mark_cycle(client, store, book, now, now_fn=lambda: datetime.now(timezone.utc))
                    else:
                        out = run_scan_cycle(
                            client,
                            store,
                            book,
                            tickers,
                            now,
                            allow_new_entries=allow_new,
                            now_fn=lambda: datetime.now(timezone.utc),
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
                    except (DeliveryError, ValueError) as exc:
                        print(json.dumps({"discord": "FAILED", "channel": "report", "reason": str(exc)}),
                              file=sys.stderr)
            finally:
                store.close()
                if book:
                    book.close()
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
