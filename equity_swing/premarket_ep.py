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
from .data import ET, STEP, Bar
from .data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from . import ep_news, ep_universe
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


def _completed(rows, start, end):
    return sorted((r for r in rows if start <= r["t"] <= end - STEP
                   and (r["t"] - start) % STEP == timedelta(0)), key=lambda r: r["t"])


def _expand(client, symbols, prior, daily_start, pm_start, pm_end):
    """Check the entire extension. Fetch long histories only for fresh potential movers."""
    def bars(names, tf, start, end):
        return client.fetch_bars(names, timeframe=tf, start=start, end=end, expected_feed=client.feed_label)

    midnight = datetime.combine(prior.start.date(), time.min, ET)
    daily = bars(symbols, "1Day", midnight, prior.close)
    pm = bars(symbols, "5Min", pm_start, pm_end)
    verify = {}
    for sym in symbols:
        quotes = _completed(pm.get(sym, ()), pm_start, pm_end)
        prev = [r["c"] for r in daily.get(sym, ()) if r["t"].astimezone(ET).date() == prior.start.date()]
        if len(prev) != 1 or not quotes or pm_end - quotes[-1]["t"] > 2*STEP:
            continue
        if F(quotes[-1]["c"]) >= F(prev[0]) * (1 + NEAR_MOVER_MIN_GAP):
            verify[sym] = prev[0]
    if verify:
        history = bars(sorted(verify), "1Day", daily_start, prior.close)
        for sym, close in verify.items():
            rows = history.get(sym, [])
            if [r["c"] for r in rows if r["t"].astimezone(ET).date() == prior.start.date()] != [close]:
                daily[sym] = []  # never combine conflicting prior closes
            else:
                daily[sym] = rows
    return daily, pm, len(verify)


def build_premarket_ep(
    client: AlpacaDataClient,
    *,
    target_date: date,
    universe_members: tuple,
    universe_meta: dict,
    tracked_symbols: tuple[str, ...] = (),
    include_news: bool = True,
    dynamic_store: SnapshotStore | None = None,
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
    pm_end = pm_start + ((pm_end - pm_start) // STEP) * STEP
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
    qqq_closes = tuple(F(qqq_by_day[d]["c"]) if d in qqq_by_day else None for d in prior_dates[-159:])
    primary_regime = regime(qqq_closes)
    min_gap = F(10, 100) if primary_regime == "RISK_ON" else F(15, 100)

    pm_raw = client.fetch_bars(
        all_syms,
        timeframe="5Min",
        start=pm_start,
        end=pm_end,
        expected_feed=client.feed_label,
    )

    members = {}
    base = set(all_syms)
    coverage = {"status": "FIXED"}
    if dynamic_store is not None and client.feed == "sip":
        members, coverage = ep_universe.load(dynamic_store, target_date, now_ref)
        extra = sorted(members.keys() - base)
        if extra:
            try:
                daily, pm, deep = _expand(client, extra, prior_sessions[-1], daily_start, pm_start, pm_end)
            except Unverified as exc:
                # A failed page invalidates the extension. The independent L1 scan is intact.
                coverage.update(status="FETCH_FAILED", error=str(exc).split(":")[0])
                members = {}
            else:
                daily_raw.update(daily)
                pm_raw.update(pm)
                all_syms.extend(extra)
                coverage["extra_histories"] = deep
    coverage.update(baseline=len(base), liquid=len(members), added=len(all_syms)-len(base))

    candidates: list[dict] = []
    near_movers: list[dict] = []
    rejected, active = [], []
    missing_close, no_trade, stale = [], [], []
    filtered_gap_reasons: dict[str, int] = {}
    with_premarket_bars = 0
    gap_threshold_hits = 0

    for sym in all_syms:
        by_day = {
            r["t"].astimezone(ET).date(): r
            for r in daily_raw.get(sym, [])
            if r["t"].astimezone(ET).date() < target_date
        }
        if prior_dates[-1] not in by_day:
            missing_close.append(sym)
            continue
        ordered = tuple(_row_to_bar(by_day[d]) for d in prior_dates[-150:] if d in by_day)
        prev_close = ordered[-1].c

        pre_bars = _completed(pm_raw.get(sym, ()), pm_start, pm_end)
        if not pre_bars:
            no_trade.append(sym)
            continue
        with_premarket_bars += 1
        last_end = pre_bars[-1]["t"].astimezone(ET) + STEP
        if pm_end - last_end > STEP:
            stale.append(sym)
            continue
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
            "last_et": last_end.strftime("%H:%M"),
            "prev_close": prev_close,
            "gap_pct": gap_pct,
            "pm_vol": pm_vol,
            "pm_dollar_vol": pm_dollar_vol,
            "pm_vol_ratio": pm_vol_ratio,
            "tracked": sym in tracked_clean,
            "dynamic_only": sym not in base,
            "industry": members.get(sym, {}).get("industry", ""),
            "risk_tag": None,
            "headline": "原因未查清",
        }

        if gap_pct >= min_gap:
            gap_threshold_hits += 1
            reason = None
            if primary_regime == "UNKNOWN":
                reason = "REGIME_UNKNOWN"
            elif not liquidity_eligible:
                reason = "LIQUIDITY_OR_HISTORY"
            elif not neglect_ok:
                reason = "NOT_NEGLECTED"
            if reason:
                rejected.append(dict(record, reason=reason))
                filtered_gap_reasons[reason] = filtered_gap_reasons.get(reason, 0) + 1
            else:
                candidates.append(record)
        elif liquidity_eligible and gap_pct >= NEAR_MOVER_MIN_GAP and pm_dollar_vol >= NEAR_MOVER_MIN_DOLLAR_VOL:
            near_movers.append(record)
        elif pm_dollar_vol > 0:
            active.append(record)

    candidates.sort(key=lambda r: (-r["pm_dollar_vol"], -r["gap_pct"], r["symbol"]))
    near_movers.sort(key=lambda r: (-r["pm_dollar_vol"], -r["gap_pct"], r["symbol"]))
    rejected.sort(key=lambda r: (-r["gap_pct"], r["symbol"]))
    active.sort(key=lambda r: (-r["pm_dollar_vol"], r["symbol"]))
    leaders = active[:3] if not (candidates or rejected or near_movers) else []

    coverage["added_candidates"] = sum(r["dynamic_only"] for r in candidates)
    coverage["added_gap_hits"] = sum(r["dynamic_only"] for r in candidates + rejected)
    comparable = set(all_syms) - set(missing_close) - set(no_trade) - set(stale)
    coverage["added_comparable"] = len(comparable - base)
    coverage["baseline_comparable"] = len(comparable & base)
    coverage["baseline_candidates"] = len(candidates) - coverage["added_candidates"]
    coverage["baseline_gap_hits"] = gap_threshold_hits - coverage["added_gap_hits"]
    news_end = min(now_ref, pm_cap)
    news_summary = (ep_news.enrich(client, candidates, rejected, near_movers, members, daily_end, news_end)
                    if include_news else {})
    checked_news = news_summary.get("companies", 0)

    def _ser(item: dict) -> dict:
        return {
            "symbol": item["symbol"],
            "last_price": _fmt_price(item["last_price"]),
            "last_et": item["last_et"],
            "reason": item.get("reason"),
            "prev_close": _fmt_price(item["prev_close"]),
            "gap_pct": _fmt_signed_pct(item["gap_pct"]),
            "pm_vol": item["pm_vol"],
            "pm_dollar_vol": _fmt_dollar_vol(item["pm_dollar_vol"]),
            "pm_vol_ratio": None if item["pm_vol_ratio"] is None else f"{float(item['pm_vol_ratio']):.2f}x",
            "tracked": bool(item["tracked"]),
            "dynamic_only": item["dynamic_only"],
            "industry": item["industry"],
            "news_status": item.get("news_status", "NOT_CHECKED"),
            **{k: item[k] for k in ("news_evidence", "news_truncated", "company_status", "sector_peers",
                                    "sector_tagged", "sector_status", "sector_truncated") if k in item},
            "risk_tag": item.get("risk_tag"),
            "has_headline": item.get("has_headline"),
            "headline": item.get("headline", "原因未查清"),
        }

    return {
        "status": "OK",
        "day": target_date.isoformat(),
        "data_as_of_et": pm_end.strftime("%H:%M"),
        "feed": client.feed_label,
        "evidence_level": ("L1_CURATED_PLUS_OPEND_SCREEN" if coverage["added"]
                           else universe_meta.get("evidence_level", "L1_CURATED_WATCHLIST")),
        "universe": coverage,
        "regime": primary_regime,
        "min_gap_pct": f"{int(min_gap * 100)}%",
        "candidates": [_ser(x) for x in candidates],
        "near_movers": [_ser(x) for x in near_movers[:3]],
        "rejected": [_ser(x) for x in rejected],
        "leaders": [_ser(x) for x in leaders],
        "missing_close": missing_close,
        "no_trade": no_trade,
        "stale": stale,
        "news_as_of_et": news_end.astimezone(ET).strftime("%H:%M") if checked_news else None,
        "news_attempted": checked_news,
        "news_summary": news_summary,
        "news_window": [daily_end.isoformat(), news_end.astimezone(ET).isoformat()] if checked_news else None,
        "funnel": {
            "observed": universe_meta.get("observed", len(uni_syms)) + coverage["added"],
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
    rejected = report.get("rejected", [])
    labels = {"LIQUIDITY_OR_HISTORY": "流动性或历史不足", "NOT_NEGLECTED": "前期已大涨",
              "REGIME_UNKNOWN": "大盘资料不足"}

    usable = funnel.get("with_premarket_bars", 0) - len(report.get("stale", []))
    if not usable or regime_name == "UNKNOWN":
        summary = "盘前资料不足，无法完整评估 EP。"
    elif not cands:
        summary = "今天盘前没有合格的 EP 候选。"
    else:
        summary = f"量价初筛通过 {len(cands)} 只，催化剂仍需核实。"
    summary += f" 昨收 QQQ {regime_name} · 跳空 ≥{min_gap} 共 {funnel.get('gap_threshold_hits', 0)} 只。"

    coverage = report.get("universe", {})
    if coverage.get("status") == "READY":
        summary += (f" 固定 {coverage['baseline']} + 动态新增（＋）{coverage['added']}，"
                    f"新增可比 {coverage['added_comparable']}，新增候选 {coverage['added_candidates']}。")
    elif coverage.get("status") not in (None, "FIXED"):
        summary = f"动态池不可用（{coverage['status']}），仅固定池。 " + summary
    fields = []
    leaders = report.get("leaders", [])
    with_news = [r for r in cands if r.get("has_headline") and r.get("news_status") != "SECTOR"]
    contextual = [r for r in cands if r.get("news_status") == "SECTOR"]
    unconfirmed = [r for r in cands if not r.get("has_headline")]
    for title, rows, limit in (
        ("盘前 EP 初筛 · 有新闻线索，个股待核实", with_news, 8),
        ("行业背景 · 个股是否受益待核实", contextual, 8),
        ("仅量价达标 · 催化剂未知", unconfirmed, 8),
        ("跳空达标但剔除", rejected, 3),
        ("接近门槛 · 仅观察", movers, 3),
        ("盘前成交额前三 · 非候选", leaders, 3),
    ):
        if not rows:
            continue
        lines = []
        for item in rows[:limit]:
            sym = item["symbol"] + ("★" if item.get("tracked") else "")
            if item.get("dynamic_only"):
                sym += "＋"
            ratio = item.get("pm_vol_ratio") or "—"
            reason = labels.get(item.get("reason"))
            news = item.get("headline") or "原因未查清"
            status = item.get("news_status")
            if status == "SECTOR":
                news = f"{item['industry'][:20]}（关联 {','.join(item['sector_tagged'])[:20]}）· {news}"
            elif not item.get("has_headline"):
                news = {"ERROR": "新闻查询失败", "FILTERED": "未找到可信归属",
                        "EMPTY": "无新闻结果"}.get(status, "未检索新闻")
                if item.get("sector_status") == "ERROR":
                    news += " · 行业查询失败"
            if item.get("risk_tag"):
                news = item["risk_tag"] + " · " + news
            note = reason or ("" if rows is leaders else news[:60])
            lines.append(f"**{sym}** {item['last_price']} {item['gap_pct']} · {item['pm_dollar_vol']} "
                         f"· 量/ADV20 {ratio} · {item.get('last_et', as_of)} {note}".strip())
        if len(rows) > limit:
            lines.append(f"另 {len(rows)-limit} 只见本地快照")
        for start in range(0, len(lines), 4):
            fields.append((title if not start else title + "（续）", "\n".join(lines[start:start+4]), False))
    news_time = report.get("news_as_of_et")
    stats = report.get("news_summary", {})
    note = (f"个股 {report.get('news_attempted', 0)} 只，行业 {stats.get('sectors', 0)} 组，"
            f"失败 {stats.get('errors', 0)}，有后页 {stats.get('truncated', 0)}，截至 {news_time} ET。标题仅作线索。")
    fields.append(("扫描覆盖", f"观察池 {funnel.get('scanned', 0)} · 可比 {usable} · 缺昨收 {len(report.get('missing_close', []))}"
                   f" · 无盘前柱 {len(report.get('no_trade', []))} · 报价过旧 {len(report.get('stale', []))}\n"
                   + (note if news_time else "未检索新闻。"), False))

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
    fixed_only: bool = False,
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
    if fixed_only:
        prog.append("--fixed-only")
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
    parser.add_argument("--fixed-only", action="store_true", help="Skip the frozen EP extension")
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
                fixed_only=args.fixed_only,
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
        dynamic_store=None if args.fixed_only or args.universe_file else SnapshotStore(store.root / "moomoo-watch"),
    )
    suffix = "-fixed" if args.fixed_only else ""
    store.write_json(f"premarket_ep/{target_date.isoformat()}-{args.feed}{suffix}.json", report)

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
