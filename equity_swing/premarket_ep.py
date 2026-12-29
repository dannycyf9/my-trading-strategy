"""Read-only premarket EP candidate scanner & `#qullamaggie-setup` Discord card.

Design invariants:
- Strictly read-only Alpaca Market Data (`data.alpaca.markets`); zero broker orders.
- Zero Nightwatch imports and zero Nightwatch quota usage.
- Defaults to delayed free `sip` capped at `now - 20m` (respects Alpaca's 15-minute
  embargo with a 5-minute safety margin) so full-market premarket volume & gaps
  are visible without triggering HTTP 403.
- Read-only watchlist ONLY: never writes to the shadow portfolio ledger, never
  places or simulates orders, and never mixes into intraday `iex` pacing.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from fractions import Fraction as F
import json
from pathlib import Path
import plistlib
import sys

from .alpaca_client import DEFAULT_HEADROOM_PCT, AlpacaDataClient, configure_rotating_logger
from .calendar import is_trading_day, trading_days_between
from .data import ET, Bar
from .data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from .eod_watchlist import extract_risk_tag
from .live_monitor import DEFAULT_STATE_DIR
from .notify import (
    DISCORD_CHANNEL_LABEL,
    EquitySwingNotifier,
    NotificationEvent,
    _default_webhook_resolver,
)
from .snapshot import Unverified
from .strategy import qualified, regime
from .universe import BENCHMARK_SYMBOL, load_universe

PREMARKET_START_HM = (4, 0)
PREMARKET_CUTOFF_HM = (9, 25)
NEAR_MOVER_MIN_GAP = F(5, 100)              # +5%
NEAR_MOVER_MIN_DOLLAR_VOL = F(1_000_000)    # $1M premarket dollar volume
PREMARKET_DISCLAIMER = "等开盘放量、升破开盘区间高点再看，止损当日低点。只是盘前观察名单，不是买卖建议。"


def _row_to_bar(row: dict) -> Bar:
    return Bar(F(row["o"]), F(row["h"]), F(row["l"]), F(row["c"]), int(row["v"]))


def _fmt_price(val: F | int | float) -> str:
    if isinstance(val, F):
        return f"${Decimal(val.numerator) / Decimal(val.denominator):.2f}"
    return f"${float(val):.2f}"


def _fmt_signed_pct(val: F | int | float) -> str:
    if isinstance(val, F):
        dec = (Decimal(val.numerator) / Decimal(val.denominator)) * Decimal(100)
        return f"{dec:+.1f}%"
    return f"{float(val) * 100:+.1f}%"


def _fmt_dollar_vol(val: F | int | float) -> str:
    num = float(Decimal(val.numerator) / Decimal(val.denominator)) if isinstance(val, F) else float(val)
    if num >= 1_000_000:
        return f"${num / 1_000_000:.1f}M"
    if num >= 1_000:
        return f"${num / 1_000:.0f}K"
    return f"${num:.0f}"


def build_premarket_ep(
    client: AlpacaDataClient,
    *,
    target_date: date,
    universe_members: tuple,
    universe_meta: dict,
    tracked_symbols: tuple[str, ...] = (),
    include_news: bool = True,
    now_utc: datetime | None = None,
) -> dict:
    """Scan premarket gaps & dollar volume using strictly prior daily history + safe premarket window."""
    if not is_trading_day(target_date):
        return {
            "status": "NON_TRADING_DAY",
            "day": target_date.isoformat(),
            "feed": client.feed_label,
            "candidates": [],
            "near_movers": [],
            "nightwatch_quota_used": 0,
            "broker_orders_placed": 0,
        }

    now_ref = datetime.now(timezone.utc) if now_utc is None else now_utc
    now_et = now_ref.astimezone(ET)
    pm_start = datetime.combine(target_date, time(*PREMARKET_START_HM), tzinfo=ET)
    pm_cap = datetime.combine(target_date, time(*PREMARKET_CUTOFF_HM), tzinfo=ET)
    if client.feed == "sip":
        pm_end = min(pm_cap, now_et - timedelta(minutes=20))
    else:
        pm_end = min(pm_cap, now_et)
    if pm_end <= pm_start:
        raise Unverified("PREMARKET_WINDOW_NOT_OPEN")

    lookback_start = target_date - timedelta(days=275)
    prev_day = target_date - timedelta(days=1)
    prior_sessions = trading_days_between(lookback_start, prev_day)
    if not prior_sessions:
        raise Unverified("EMPTY_PRIOR_CALENDAR")
    prior_dates = [s.start.date() for s in prior_sessions]
    reg_dates = [s.start.date() for s in prior_sessions if not s.half][-20:]

    uni_syms = [m.symbol for m in universe_members]
    tracked_clean = tuple(sorted({s.strip().upper() for s in tracked_symbols if s.strip()}))
    all_syms = sorted(set(uni_syms) | set(tracked_clean))
    fetch_daily_syms = sorted(set(all_syms) | {BENCHMARK_SYMBOL})

    daily_start = datetime.combine(prior_dates[0], time(0, 0), tzinfo=ET)
    daily_end = prior_sessions[-1].close
    daily_raw = client.fetch_bars(
        fetch_daily_syms,
        timeframe="1Day",
        start=daily_start,
        end=daily_end,
        expected_feed=client.feed_label,
    )

    qqq_by_day = {
        r["t"].astimezone(ET).date(): r
        for r in daily_raw.get(BENCHMARK_SYMBOL, [])
        if r["t"].astimezone(ET).date() < target_date
    }
    qqq_closes = tuple(F(qqq_by_day[d]["c"]) for d in prior_dates if d in qqq_by_day)
    primary_regime = regime(qqq_closes)
    min_gap = F(10, 100) if primary_regime == "RISK_ON" else F(15, 100)

    pm_raw = client.fetch_bars(
        all_syms,
        timeframe="5Min",
        start=pm_start,
        end=pm_end,
        expected_feed=client.feed_label,
    )

    candidates: list[dict] = []
    near_movers: list[dict] = []
    filtered_gap_reasons: dict[str, int] = {}
    with_premarket_bars = 0
    gap_threshold_hits = 0

    for sym in all_syms:
        by_day = {
            r["t"].astimezone(ET).date(): r
            for r in daily_raw.get(sym, [])
            if r["t"].astimezone(ET).date() < target_date
        }
        ordered = tuple(_row_to_bar(by_day[d]) for d in prior_dates if d in by_day)
        if not ordered:
            continue
        prev_close = ordered[-1].c

        pre_bars = [
            r for r in pm_raw.get(sym, [])
            if pm_start <= r["t"].astimezone(ET) <= pm_end
        ]
        if not pre_bars:
            continue
        with_premarket_bars += 1
        pre_bars.sort(key=lambda r: r["t"])
        last_price = F(pre_bars[-1]["c"])
        gap_pct = (last_price - prev_close) / prev_close
        pm_vol = sum(int(b["v"]) for b in pre_bars)
        pm_dollar_vol = sum((F(b["c"]) * int(b["v"]) for b in pre_bars), F(0))

        reg_bars = tuple(_row_to_bar(by_day[d]) for d in reg_dates if d in by_day) if len(reg_dates) == 20 else ()
        adv20 = F(sum(b.v for b in reg_bars), 20) if len(reg_bars) == 20 else F(0)
        pm_vol_ratio = F(pm_vol, adv20) if adv20 > 0 else None

        liquidity_eligible = (
            len(ordered) >= 150
            and len(reg_bars) == 20
            and qualified(ordered, regular=reg_bars) is not None
        )
        neglect_ok = (
            len(ordered) >= 64
            and (F(ordered[-1].c, ordered[-64].c) - 1) < F(40, 100)
            and (F(ordered[-1].c, ordered[-21].c) - 1) < F(20, 100)
        )

        record = {
            "symbol": sym,
            "last_price": last_price,
            "prev_close": prev_close,
            "gap_pct": gap_pct,
            "pm_vol": pm_vol,
            "pm_dollar_vol": pm_dollar_vol,
            "pm_vol_ratio": pm_vol_ratio,
            "tracked": sym in tracked_clean,
            "risk_tag": None,
            "headline": "原因未查清",
        }

        if primary_regime in {"RISK_ON", "RISK_OFF"} and gap_pct >= min_gap:
            gap_threshold_hits += 1
            if liquidity_eligible and neglect_ok:
                candidates.append(record)
            else:
                reason = "LIQUIDITY_OR_HISTORY" if not liquidity_eligible else "NOT_NEGLECTED"
                filtered_gap_reasons[reason] = filtered_gap_reasons.get(reason, 0) + 1
        elif liquidity_eligible and gap_pct >= NEAR_MOVER_MIN_GAP and pm_dollar_vol >= NEAR_MOVER_MIN_DOLLAR_VOL:
            near_movers.append(record)

    candidates.sort(key=lambda r: (-r["pm_dollar_vol"], -r["gap_pct"], r["symbol"]))
    near_movers.sort(key=lambda r: (-r["pm_dollar_vol"], -r["gap_pct"], r["symbol"]))
    candidates = candidates[:8]
    near_movers = near_movers[:3]

    if include_news:
        news_end = min(now_ref, pm_end + timedelta(minutes=20))
        news_start = pm_start - timedelta(days=2)
        for item in (candidates + near_movers)[:8]:
            headlines = client.fetch_news_headlines(
                item["symbol"], start=news_start, end=news_end, limit=3
            )
            item["risk_tag"] = extract_risk_tag(headlines)
            if headlines:
                item["headline"] = headlines[0][:100]

    def _ser(item: dict) -> dict:
        return {
            "symbol": item["symbol"],
            "last_price": _fmt_price(item["last_price"]),
            "prev_close": _fmt_price(item["prev_close"]),
            "gap_pct": _fmt_signed_pct(item["gap_pct"]),
            "pm_vol": item["pm_vol"],
            "pm_dollar_vol": _fmt_dollar_vol(item["pm_dollar_vol"]),
            "pm_vol_ratio": None if item["pm_vol_ratio"] is None else f"{float(item['pm_vol_ratio']):.2f}x",
            "tracked": bool(item["tracked"]),
            "risk_tag": item.get("risk_tag"),
            "headline": item.get("headline", "原因未查清"),
        }

    return {
        "status": "OK",
        "day": target_date.isoformat(),
        "data_as_of_et": pm_end.strftime("%H:%M"),
        "feed": client.feed_label,
        "evidence_level": universe_meta.get("evidence_level", "L1_CURATED_WATCHLIST"),
        "regime": primary_regime,
        "min_gap_pct": f"{int(min_gap * 100)}%",
        "candidates": [_ser(x) for x in candidates],
        "near_movers": [_ser(x) for x in near_movers],
        "funnel": {
            "observed": universe_meta.get("observed", len(uni_syms)),
            "scanned": len(all_syms),
            "with_premarket_bars": with_premarket_bars,
            "gap_threshold_hits": gap_threshold_hits,
            "qualified_candidates": len(candidates),
            "near_movers": len(near_movers),
        },
        "filtered_gap_reasons": dict(sorted(filtered_gap_reasons.items())),
        "disclaimer": PREMARKET_DISCLAIMER,
        "nightwatch_quota_used": 0,
        "broker_orders_placed": 0,
    }


def event_from_premarket_ep(report: dict) -> NotificationEvent:
    """Build a phone-friendly Chinese Discord Embed for `#qullamaggie-setup`."""
    day = report["day"]
    mmdd = day[5:]
    feed = report["feed"]
    as_of = report.get("data_as_of_et", "--:--")
    regime_name = report.get("regime", "UNKNOWN")
    min_gap = report.get("min_gap_pct", "10%")
    cands = report.get("candidates") or []
    movers = report.get("near_movers") or []
    funnel = report.get("funnel") or {}
    reasons = report.get("filtered_gap_reasons") or {}

    if not cands:
        summary = "今天盘前没有合格的 EP 候选。"
    else:
        summary = f"今日盘前筛出 {len(cands)} 只合格 EP 候选（QQQ {regime_name}，跳空门槛 ≥{min_gap}）。"

    fields: list[tuple[str, str, bool]] = []
    if cands:
        c_lines = []
        for item in cands:
            vr = f" · 盘前量/ADV20={item['pm_vol_ratio']}" if item.get("pm_vol_ratio") else ""
            news = item.get("risk_tag") or item.get("headline") or "原因未查清"
            c_lines.append(
                f"• **{item['symbol']}** {item['last_price']}（{item['gap_pct']}，成交 {item['pm_dollar_vol']}{vr}）· {news}"
            )
        fields.append(("🚀 盘前 EP 候选", "\n".join(c_lines), False))

    reason_parts = []
    if reasons.get("LIQUIDITY_OR_HISTORY"):
        reason_parts.append(f"流动性/历史不足 {reasons['LIQUIDITY_OR_HISTORY']} 只")
    if reasons.get("NOT_NEGLECTED"):
        reason_parts.append(f"前期已大涨非被忽视 {reasons['NOT_NEGLECTED']} 只")
    reason_suffix = f"（其中：{'，'.join(reason_parts)}）" if reason_parts else ""
    fields.append((
        "📊 盘前扫描漏斗",
        f"观察池 {funnel.get('scanned', 0)} 只 → 有盘前成交 {funnel.get('with_premarket_bars', 0)} 只 → "
        f"跳空 ≥{min_gap} 共 {funnel.get('gap_threshold_hits', 0)} 只 → 合格 {len(cands)} 只{reason_suffix}",
        False,
    ))

    if movers:
        m_lines = []
        for item in movers:
            news = item.get("risk_tag") or item.get("headline") or "原因未查清"
            m_lines.append(
                f"• **{item['symbol']}**：盘前 {item['gap_pct']}，{item['last_price']}，成交约 {item['pm_dollar_vol']}，{news}"
            )
        fields.append(("👀 未达门槛但盘前放量异动（不算候选）", "\n".join(m_lines), False))

    fields.append((
        "口径说明",
        f"数据源 `{feed}`（截至 {as_of} ET，延迟源仅供盘前观察）· {report.get('disclaimer', PREMARKET_DISCLAIMER)}",
        False,
    ))

    return NotificationEvent(
        run_id="premarket-ep",
        ledger="qstock_watchlist",
        event_id=f"premarket-ep:{day}:{feed}",
        event_type="daily_summary",
        channel="equity_swing",
        summary=summary,
        title=f"🌅 {mmdd} 盘前 · EP 候选（数据 {as_of} ET {feed}）",
        fields=tuple(fields),
        footer=f"盘前观察名单｜未下单、非买卖建议 · {DISCORD_CHANNEL_LABEL}",
        color=0xF59E0B if cands else 0x64748B,
    )


def render_premarket_launchd_plist(
    *,
    workdir: Path,
    feed: str = "sip",
    state_dir: Path = DEFAULT_STATE_DIR,
    with_send: bool = False,
    account_budget_db: Path | None = None,
) -> str:
    """Render a macOS LaunchAgent plist for weekday 05:55 PT (08:55 ET)."""
    work = Path(workdir).resolve()
    st = Path(state_dir)
    if not st.is_absolute():
        st = work / st
    logs_dir = st / "logs"
    prog = [
        sys.executable,
        "-B",
        "-m",
        "equity_swing.premarket_ep",
        "--feed",
        feed,
        "--state-dir",
        str(st),
        "--discord",
    ]
    if account_budget_db is not None:
        prog.extend(("--account-budget-db", str(account_budget_db.resolve())))
    if with_send:
        prog.append("--send")
    intervals = [{"Weekday": wd, "Hour": 5, "Minute": 55} for wd in (1, 2, 3, 4, 5)]
    spec = {
        "Label": "com.yifanchen.equity-swing-premarket-ep",
        "WorkingDirectory": str(work),
        "EnvironmentVariables": {
            "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
            "PYTHONUNBUFFERED": "1",
        },
        "ProgramArguments": prog,
        "StartCalendarInterval": intervals,
        "StandardOutPath": str(logs_dir / "premarket_ep.stdout.log"),
        "StandardErrorPath": str(logs_dir / "premarket_ep.stderr.log"),
        "RunAtLoad": False,
        "ProcessType": "Background",
    }
    return plistlib.dumps(spec, sort_keys=True).decode("utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only premarket EP candidate scanner for #qullamaggie-setup")
    parser.add_argument("--feed", choices=("sip", "iex"), default="sip")
    parser.add_argument("--date", default=None, help="ET trading date YYYY-MM-DD")
    parser.add_argument("--universe-file", default=None)
    parser.add_argument("--track", default=None, help="Comma-separated extra tickers to include in scan")
    parser.add_argument("--no-news", action="store_true", help="Skip optional news lookup")
    parser.add_argument("--discord", action="store_true", help="Build/record #qullamaggie-setup Discord card")
    parser.add_argument("--send", action="store_true", help="Send live HTTPS card to #qullamaggie-setup (requires --discord)")
    parser.add_argument("--print-launchd", action="store_true", help="Print weekday 08:55 ET LaunchAgent plist preview")
    parser.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    parser.add_argument("--account-budget-db", type=Path, help="Shared Alpaca account budget SQLite path")
    parser.add_argument("--env-file", default=None)
    args = parser.parse_args(argv)

    if args.send and not args.discord:
        parser.error("--send requires --discord")

    state_dir = Path(args.state_dir)
    budget_path = args.account_budget_db or state_dir / "alpaca_budget.sqlite3"
    if args.print_launchd:
        print(
            render_premarket_launchd_plist(
                workdir=Path.cwd(),
                feed=args.feed,
                state_dir=state_dir,
                with_send=args.send,
                account_budget_db=args.account_budget_db,
            ),
            end="",
        )
        return 0

    target_date = date.fromisoformat(args.date) if args.date else datetime.now(ET).date()
    universe_members, universe_meta = load_universe(args.universe_file)
    tracked_symbols = tuple(sorted({x.strip().upper() for x in (args.track or "").split(",") if x.strip()}))

    if not is_trading_day(target_date):
        print(json.dumps({"status": "NON_TRADING_DAY", "day": target_date.isoformat(), "nightwatch_quota_used": 0}))
        return 0

    budget = AlpacaBudgetCoordinator(budget_path, headroom_pct=DEFAULT_HEADROOM_PCT)
    store = SnapshotStore(state_dir / "snapshots")
    logger = configure_rotating_logger(state_dir / "logs" / "equity_swing.log")
    env_path = Path(args.env_file) if args.env_file else None
    client = AlpacaDataClient(
        feed=args.feed,
        budget=budget,
        snapshot_store=store,
        logger=logger,
        env_path=env_path,
    )
    report = build_premarket_ep(
        client,
        target_date=target_date,
        universe_members=universe_members,
        universe_meta=universe_meta,
        tracked_symbols=tracked_symbols,
        include_news=not args.no_news,
    )
    store.write_json(f"premarket_ep/{target_date.isoformat()}-{args.feed}.json", report)

    output = {"report": report}
    if args.discord:
        notifier = EquitySwingNotifier(
            state_dir / "discord.sqlite3",
            send_enabled=True,
            live_http=args.send,
            webhook_resolver=(lambda k: _default_webhook_resolver(k, env_path)) if args.send else None,
        )
        ev = event_from_premarket_ep(report)
        output["discord"] = notifier.dispatch(ev)

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
