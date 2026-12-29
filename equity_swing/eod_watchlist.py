"""Post-close Qullamaggie EOD Watchlist & Tracked-Stock Diagnostic Card (`#qullamaggie-setup`).

Strictly read-only research & watchlist reporting:
- Uses `QQQ` as the ONLY primary regime gate (`strategy.regime`, frozen V2.1 §6.1).
  `SPY` and `IWM` are strictly diagnostic overlays and NEVER alter trading gates.
- Does NOT modify `strategy.py` or any frozen trading rule; calls `strategy.lengths`
  and adds read-only failure-reason diagnostics so tracked stocks group cleanly.
- Defaults to homogeneous `sip` 1Day bars for post-close coverage (never mixed with
  intraday `iex` pacing).
- Zero Nightwatch quota usage, zero broker order paths.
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
from .calendar import is_trading_day, session_for, trading_days_between
from .data import ET, Bar
from .data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from .live_monitor import DEFAULT_STATE_DIR, benchmark_closes
from .notify import (
    DISCORD_CHANNEL_LABEL,
    EquitySwingNotifier,
    NotificationEvent,
    _default_webhook_resolver,
)
from .snapshot import Unverified
from .strategy import ema, lengths, qualified, rank_pool, regime
from .universe import load_universe

MACRO_SYMBOLS = ("QQQ", "SPY", "IWM")
DEFAULT_DISCLAIMER = "只是观察名单，未经回测验证，不是买卖建议。"

STATUS_LABELS_ZH = {
    "BREAKOUT_FRESH": "今日突破",
    "BREAKOUT_EXTENDED": "已突破·涨远不好追",
    "READY_NEAR_PIVOT": "临近突破",
    "BUILDING_BASE": "平台构筑中",
    "EXTENDED_FROM_SMA10": "远离10日线",
    "DEEP_PULLBACK": "回吐过大 >25%",
    "NO_HIGHER_LOWS": "低点还没抬高",
    "NO_PRIOR_LEG": "还没有前置主升段",
    "BELOW_TREND": "均线未多头 10<20",
    "INSUFFICIENT_HISTORY": "历史不足",
}

_MA_KEYWORDS = (
    "acquire", "acquisition", "buyout", "merger", "takeover", "rumor", "rumour",
    "deal", "bid for", "explore sale", "收购", "并购", "传闻",
)
_VOL_KEYWORDS = (
    "offering", "secondary", "dilution", "earnings", "guidance", "fda", "trial",
    "lawsuit", "sec investigation", "增发", "财报",
)


def _fmt_num(val: F | int | float | None, decimals: int = 2) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, F):
        dec = Decimal(val.numerator) / Decimal(val.denominator)
        return f"{dec:.{decimals}f}"
    return f"{float(val):.{decimals}f}"


def _fmt_pct(val: F | int | float | None) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, F):
        dec = (Decimal(val.numerator) / Decimal(val.denominator)) * Decimal(100)
        return f"{dec:+.1f}%"
    return f"{float(val) * 100:+.1f}%"


def _row_to_bar(row: dict) -> Bar:
    return Bar(F(row["o"]), F(row["h"]), F(row["l"]), F(row["c"]), int(row["v"]))


def _has_prior_leg(days: tuple[Bar, ...]) -> bool:
    if len(days) < 63:
        return False
    low = days[-63].l
    for j in range(-62, -5):
        if days[j].h * 10 >= low * 13:
            return True
        if days[j].l < low:
            low = days[j].l
    return False


def evaluate_macro(index_closes: dict[str, tuple[F, ...]]) -> dict:
    """Evaluate primary QQQ gate and diagnostic-only SPY/IWM trend overlays."""
    qqq = tuple(index_closes.get("QQQ") or ())
    primary = regime(qqq)

    details: dict[str, dict] = {}
    for sym in MACRO_SYMBOLS:
        series = tuple(index_closes.get(sym) or ())
        if len(series) < 159 or any(x is None or x <= 0 for x in series):
            details[sym] = {
                "close": None,
                "ema10": None,
                "ema20": None,
                "trend_up": None,
                "regime": "UNKNOWN",
            }
            continue
        e10 = ema(series, 10)
        e20 = ema(series, 20)
        c = series[-1]
        sym_regime = "RISK_ON" if min(c, e10) > e20 else "RISK_OFF"
        details[sym] = {
            "close": float(Decimal(c.numerator) / Decimal(c.denominator)),
            "ema10": float(Decimal(e10.numerator) / Decimal(e10.denominator)),
            "ema20": float(Decimal(e20.numerator) / Decimal(e20.denominator)),
            "trend_up": bool(e10 > e20),
            "regime": sym_regime,
        }

    spy_up = details["SPY"]["trend_up"]
    iwm_up = details["IWM"]["trend_up"]
    qqq_up = details["QQQ"]["trend_up"]
    diverged = (
        (qqq_up is not None and spy_up is not None and qqq_up != spy_up)
        or (qqq_up is not None and iwm_up is not None and qqq_up != iwm_up)
    )

    if primary == "UNKNOWN":
        summary_zh = "QQQ 数据不足（UNKNOWN，按纪律暂停多头新开）"
    elif diverged:
        parts = [f"QQQ {primary}（主门控）"]
        if spy_up is not None:
            parts.append(f"SPY 10日线{'高于' if spy_up else '低于'}20日线")
        if iwm_up is not None:
            parts.append(f"IWM 10日线{'高于' if iwm_up else '低于'}20日线")
        summary_zh = "信号不一致（" + "，".join(parts) + "[仅诊断]）"
    else:
        summary_zh = f"大盘一致：{primary}（QQQ 主门控，SPY/IWM 仅诊断）"

    return {
        "primary_regime": primary,
        "diverged": diverged,
        "summary_zh": summary_zh,
        "details": details,
    }


def diagnose_breakout(
    days: tuple[Bar, ...],
    adr: F | None,
    *,
    regular: tuple[Bar, ...] | None = None,
) -> dict:
    """Read-only breakout diagnostic matching strategy.lengths without modifying it."""
    if len(days) < 63 or any(d is None for d in days[-63:]):
        return {
            "status": "INSUFFICIENT_HISTORY",
            "label_zh": STATUS_LABELS_ZH["INSUFFICIENT_HISTORY"],
            "close": None,
            "pivot": None,
            "dist_pct": None,
            "lengths": [],
        }

    close = F(days[-1].c)
    if adr is None or adr <= 0:
        window = days[-20:] if regular is None else regular
        if len(window) == 20 and all(d is not None for d in window):
            adr = sum((F(d.h, d.l) - 1 for d in window), F(0)) / 20
        else:
            return {
                "status": "INSUFFICIENT_HISTORY",
                "label_zh": STATUS_LABELS_ZH["INSUFFICIENT_HISTORY"],
                "close": close,
                "pivot": None,
                "dist_pct": None,
                "lengths": [],
            }

    sma10 = F(sum(b.c for b in days[-10:]), 10)
    sma20 = F(sum(b.c for b in days[-20:]), 20)
    sma_aligned = sma10 >= sma20
    prior_leg = _has_prior_leg(days)

    # Check if already broke out above the prior 20-day high BEFORE near-pivot check.
    prior_pivot = max(b.h for b in days[-21:-1])
    if prior_leg and sma_aligned and close > prior_pivot:
        ext_sma = (close / sma10 - 1) > F(3, 2) * adr
        ext_piv = (close / prior_pivot - 1) > F(5, 100)
        status = "BREAKOUT_EXTENDED" if (ext_sma or ext_piv) else "BREAKOUT_FRESH"
        return {
            "status": status,
            "label_zh": STATUS_LABELS_ZH[status],
            "close": close,
            "pivot": prior_pivot,
            "dist_pct": (prior_pivot - close) / close,
            "lengths": [],
        }

    cands = lengths(days, adr, regular=regular)
    if cands:
        best_l = cands[-1]
        pivot = max(b.h for b in days[-best_l:])
        dist_pct = (pivot - close) / close if close > 0 else F(0)
        return {
            "status": "READY_NEAR_PIVOT",
            "label_zh": STATUS_LABELS_ZH["READY_NEAR_PIVOT"],
            "close": close,
            "pivot": pivot,
            "dist_pct": dist_pct,
            "lengths": list(cands),
        }

    # Failure-reason classification (ordered by structural clarity).
    if not prior_leg:
        status = "NO_PRIOR_LEG"
    elif not sma_aligned:
        status = "BELOW_TREND"
    elif close * 4 < 3 * max(b.h for b in days[-20:]):
        status = "DEEP_PULLBACK"
    else:
        seg10 = days[-10:]
        a, b, c = (min(r.l for r in seg10[m * 10 // 3 : (m + 1) * 10 // 3]) for m in range(3))
        if not (a < b < c):
            status = "NO_HIGHER_LOWS"
        elif abs(close / sma10 - 1) > F(3, 2) * adr:
            status = "EXTENDED_FROM_SMA10"
        else:
            status = "BUILDING_BASE"

    return {
        "status": status,
        "label_zh": STATUS_LABELS_ZH[status],
        "close": close,
        "pivot": prior_pivot,
        "dist_pct": (prior_pivot - close) / close,
        "lengths": [],
    }


def extract_risk_tag(headlines: tuple[str, ...] | list[str]) -> str | None:
    """Return lightweight Chinese risk tag for M&A/rumor or offering/earnings news."""
    if not headlines:
        return None
    joined = " ".join(str(h) for h in headlines).lower()
    if any(kw in joined for kw in _MA_KEYWORDS):
        return "有收购/并购消息，注意核实"
    if any(kw in joined for kw in _VOL_KEYWORDS):
        return "有增发/财报事件，注意波动"
    return None


def resolve_default_target_date(now_utc: datetime, *, feed: str = "sip") -> date:
    """Pick today after close (+20m for SIP, +5m for IEX), else last completed trading day."""
    now_et = now_utc.astimezone(ET)
    today = now_et.date()
    lead = timedelta(minutes=20) if feed.lower() == "sip" else timedelta(minutes=5)
    if is_trading_day(today):
        sess = session_for(today)
        if now_et >= sess.close + lead:
            return today
    prior = trading_days_between(today - timedelta(days=14), today - timedelta(days=1))
    if not prior:
        raise Unverified("NO_RECENT_TRADING_DAY")
    return prior[-1].start.date()


def build_eod_watchlist(
    client: AlpacaDataClient,
    *,
    target_date: date,
    universe_members: tuple,
    universe_meta: dict,
    tracked_symbols: tuple[str, ...] = (),
    include_news: bool = True,
    now_utc: datetime | None = None,
) -> dict:
    """Fetch homogeneous 1Day bars up to target_date and build the EOD watchlist report."""
    if not is_trading_day(target_date):
        raise Unverified(f"NON_TRADING_DAY:{target_date.isoformat()}")
    target_session = session_for(target_date)
    end_dt = target_session.close
    now_ref = datetime.now(timezone.utc) if now_utc is None else now_utc
    if client.feed == "sip" and now_ref < end_dt + timedelta(minutes=20):
        raise Unverified("SIP_EMBARGO_WINDOW")
    if now_ref < end_dt:
        raise Unverified("INCOMPLETE_EOD_SESSION")

    lookback_start = target_date - timedelta(days=275)
    sessions = trading_days_between(lookback_start, target_date)
    if not sessions:
        raise Unverified("EMPTY_CALENDAR_WINDOW")
    session_dates = [s.start.date() for s in sessions]
    regular_dates = [s.start.date() for s in sessions if not s.half][-20:]

    uni_syms = [m.symbol for m in universe_members]
    tracked_clean = tuple(sorted({s.strip().upper() for s in tracked_symbols if s.strip()}))
    all_syms = sorted(set(MACRO_SYMBOLS) | set(uni_syms) | set(tracked_clean))

    start_dt = datetime.combine(session_dates[0], time(0, 0), tzinfo=ET)
    daily_raw = client.fetch_bars(
        all_syms,
        timeframe="1Day",
        start=start_dt,
        end=end_dt,
        expected_feed=client.feed_label,
    )

    # Strictly <= target_date (zero lookahead).
    def _series_for(sym: str) -> dict[date, Bar]:
        out: dict[date, Bar] = {}
        for r in daily_raw.get(sym, []):
            d = r["t"].astimezone(ET).date()
            if d <= target_date:
                out[d] = _row_to_bar(r)
        return out

    index_closes: dict[str, tuple[F, ...]] = {}
    for idx_sym in MACRO_SYMBOLS:
        by_day = _series_for(idx_sym)
        if idx_sym == "QQQ":
            index_closes[idx_sym] = benchmark_closes(client, session_dates, {d: b.c for d, b in by_day.items()})
        else:
            index_closes[idx_sym] = tuple(by_day[d].c for d in session_dates[-159:] if d in by_day)
    macro = evaluate_macro(index_closes)

    history_complete = 0
    liquidity_eligible = 0
    qualified_pool: dict[str, tuple[Bar, ...]] = {}
    adr_map: dict[str, F] = {}
    reg_map: dict[str, tuple[Bar, ...]] = {}
    diag_all: dict[str, dict] = {}

    for sym in sorted(set(uni_syms) | set(tracked_clean)):
        by_day = _series_for(sym)
        ordered = tuple(by_day[d] for d in session_dates[-150:] if d in by_day)
        reg_bars = tuple(by_day[d] for d in regular_dates if d in by_day) if len(regular_dates) == 20 else ()
        adr = None
        if len(ordered) >= 150 and len(reg_bars) == 20:
            if sym in uni_syms:
                history_complete += 1
            adr = qualified(ordered, regular=reg_bars)
            if adr is not None and sym in uni_syms:
                liquidity_eligible += 1
                qualified_pool[sym] = ordered
                adr_map[sym] = adr
                reg_map[sym] = reg_bars
        diag_all[sym] = diagnose_breakout(ordered, adr, regular=reg_bars if len(reg_bars) == 20 else None)

    ranks = rank_pool(qualified_pool) if qualified_pool else {}

    near_breakout: list[dict] = []
    broken_out: list[dict] = []
    for sym in sorted(qualified_pool):
        info = dict(diag_all[sym])
        info["symbol"] = sym
        info["rs_leader"] = sym in ranks
        info["risk_tag"] = None
        if info["status"] == "READY_NEAR_PIVOT":
            near_breakout.append(info)
        elif info["status"] in ("BREAKOUT_FRESH", "BREAKOUT_EXTENDED"):
            broken_out.append(info)

    near_breakout.sort(key=lambda r: (0 if r["rs_leader"] else 1, r["dist_pct"], r["symbol"]))
    broken_out.sort(key=lambda r: (0 if r["status"] == "BREAKOUT_FRESH" else 1, 0 if r["rs_leader"] else 1, r["symbol"]))
    near_breakout = near_breakout[:10]
    broken_out = broken_out[:8]

    if include_news:
        news_end = min(end_dt + timedelta(hours=4), now_ref)
        news_start = news_end - timedelta(days=7)
        shortlist = (broken_out + near_breakout)[:10]
        for item in shortlist:
            headlines = client.fetch_news_headlines(
                item["symbol"], start=news_start, end=news_end, limit=5
            )
            item["risk_tag"] = extract_risk_tag(headlines)

    tracked_groups: dict[str, list[str]] = {}
    for sym in tracked_clean:
        label = diag_all[sym]["label_zh"] if sym in diag_all else STATUS_LABELS_ZH["INSUFFICIENT_HISTORY"]
        tracked_groups.setdefault(label, []).append(sym)

    def _serialize_item(item: dict) -> dict:
        return {
            "symbol": item["symbol"],
            "status": item["status"],
            "label_zh": item["label_zh"],
            "close": None if item["close"] is None else _fmt_num(item["close"]),
            "pivot": None if item["pivot"] is None else _fmt_num(item["pivot"]),
            "dist_pct": None if item["dist_pct"] is None else _fmt_pct(item["dist_pct"]),
            "rs_leader": bool(item["rs_leader"]),
            "risk_tag": item.get("risk_tag"),
        }

    return {
        "day": target_date.isoformat(),
        "feed": client.feed_label,
        "evidence_level": universe_meta.get("evidence_level", "L1_CURATED_WATCHLIST"),
        "macro": macro,
        "broken_out": [_serialize_item(x) for x in broken_out],
        "near_breakout": [_serialize_item(x) for x in near_breakout],
        "tracked_groups": {k: sorted(v) for k, v in sorted(tracked_groups.items())},
        "funnel": {
            "observed": universe_meta.get("observed", len(uni_syms)),
            "classified": len(uni_syms),
            "history_complete": history_complete,
            "liquidity_eligible": liquidity_eligible,
            "rs_top5_count": len(ranks),
            "broken_out_count": len(broken_out),
            "near_breakout_count": len(near_breakout),
        },
        "disclaimer": DEFAULT_DISCLAIMER,
        "nightwatch_quota_used": 0,
        "broker_orders_placed": 0,
    }


def event_from_eod_watchlist(report: dict) -> NotificationEvent:
    """Format EOD watchlist report as a phone-friendly Discord Embed for `#qullamaggie-setup`."""
    day = report["day"]
    feed = report["feed"]
    macro = report["macro"]

    lines = [f"**大盘**：{macro['summary_zh']}"]
    fields: list[tuple[str, str, bool]] = []

    broken = report.get("broken_out") or []
    if broken:
        b_lines = []
        for item in broken:
            tag = " · 涨远了，不好追" if item["status"] == "BREAKOUT_EXTENDED" else ""
            rs = " ★RS" if item.get("rs_leader") else ""
            news = f" · {item['risk_tag']}" if item.get("risk_tag") else ""
            b_lines.append(f"• **{item['symbol']}** {item['close']}（突破位 {item['pivot']}）{rs}{tag}{news}")
        fields.append(("🚀 已突破", "\n".join(b_lines), False))
    else:
        fields.append(("🚀 已突破", "今日无符合条件的已突破标的", False))

    near = report.get("near_breakout") or []
    if near:
        n_lines = []
        for item in near:
            rs = " ★RS" if item.get("rs_leader") else ""
            news = f" · {item['risk_tag']}" if item.get("risk_tag") else ""
            n_lines.append(f"• **{item['symbol']}** {item['close']} → {item['pivot']}（{item['dist_pct']}）{rs}{news}")
        fields.append(("🎯 临近突破（现价 → 突破位）", "\n".join(n_lines), False))
    else:
        fields.append(("🎯 临近突破（现价 → 突破位）", "当前无进入待突破平台的标的", False))

    tracked = report.get("tracked_groups") or {}
    if tracked:
        t_lines = [f"• {label}：{'、'.join(syms)}" for label, syms in tracked.items()]
        fields.append(("👀 我的跟踪", "\n".join(t_lines), False))

    f = report.get("funnel") or {}
    funnel_text = (
        f"池 {f.get('classified', 0)} → 历史 {f.get('history_complete', 0)} → "
        f"流动性合格 {f.get('liquidity_eligible', 0)} → RS前5% {f.get('rs_top5_count', 0)}"
    )
    fields.append(("📊 扫描漏斗", funnel_text, False))
    fields.append(("口径说明", f"数据源 `{feed}` · {report.get('disclaimer', DEFAULT_DISCLAIMER)}", False))

    return NotificationEvent(
        run_id="eod-watchlist",
        ledger="qstock_watchlist",
        event_id=f"eod-watchlist:{day}:{feed}",
        event_type="daily_summary",
        channel="equity_swing",
        summary="\n".join(lines),
        title=f"📋 盘后选股与观察名单｜{day}（{feed}）",
        fields=tuple(fields),
        footer=f"盘后观察名单｜未回测、非买卖建议 · {DISCORD_CHANNEL_LABEL}",
        color=0x3B82F6,
    )


def render_eod_launchd_plist(
    *,
    workdir: Path,
    feed: str = "sip",
    state_dir: Path = DEFAULT_STATE_DIR,
    with_send: bool = False,
    account_budget_db: Path | None = None,
) -> str:
    """Render a read-only macOS LaunchAgent plist for weekday 13:37 PT (16:37 ET)."""
    work = Path(workdir).resolve()
    st = Path(state_dir)
    if not st.is_absolute():
        st = work / st
    logs_dir = st / "logs"
    prog = [
        sys.executable,
        "-B",
        "-m",
        "equity_swing.eod_watchlist",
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
    intervals = [{"Weekday": wd, "Hour": 13, "Minute": 37} for wd in (1, 2, 3, 4, 5)]
    spec = {
        "Label": "com.yifanchen.equity-swing-eod-watchlist",
        "WorkingDirectory": str(work),
        "ProgramArguments": prog,
        "StartCalendarInterval": intervals,
        "StandardOutPath": str(logs_dir / "eod_watchlist.stdout.log"),
        "StandardErrorPath": str(logs_dir / "eod_watchlist.stderr.log"),
        "RunAtLoad": False,
        "ProcessType": "Background",
    }
    return plistlib.dumps(spec, sort_keys=True).decode("utf-8")


def _load_tracked_symbols(track_arg: str | None, track_file: str | None) -> tuple[str, ...]:
    syms: list[str] = []
    if track_arg:
        syms.extend(x.strip().upper() for x in track_arg.split(",") if x.strip())
    if track_file:
        p = Path(track_file)
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, list):
            syms.extend(str(x).strip().upper() for x in data if str(x).strip())
        else:
            raise ValueError("--track-file must be a JSON list of ticker strings")
    return tuple(sorted(set(syms)))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Post-close Qullamaggie EOD watchlist card for #qullamaggie-setup")
    parser.add_argument("--feed", choices=("sip", "iex"), default="sip")
    parser.add_argument("--date", default=None, help="ET trading date YYYY-MM-DD")
    parser.add_argument("--universe-file", default=None)
    parser.add_argument("--track", default=None, help="Comma-separated tracked tickers (e.g. PANW,SHOP,RBLX)")
    parser.add_argument("--track-file", default=None, help="JSON list file of tracked tickers")
    parser.add_argument("--no-news", action="store_true", help="Skip optional news/M&A risk tag lookup")
    parser.add_argument("--discord", action="store_true", help="Build/record #qullamaggie-setup Discord card")
    parser.add_argument("--send", action="store_true", help="Send live HTTPS card to #qullamaggie-setup (requires --discord)")
    parser.add_argument("--print-launchd", action="store_true", help="Print weekday 16:37 ET LaunchAgent plist preview")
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
            render_eod_launchd_plist(
                workdir=Path.cwd(),
                feed=args.feed,
                state_dir=state_dir,
                with_send=args.send,
                account_budget_db=args.account_budget_db,
            ),
            end="",
        )
        return 0

    target_date = date.fromisoformat(args.date) if args.date else resolve_default_target_date(datetime.now(timezone.utc), feed=args.feed)
    universe_members, universe_meta = load_universe(args.universe_file)
    tracked_symbols = _load_tracked_symbols(args.track, args.track_file)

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
    report = build_eod_watchlist(
        client,
        target_date=target_date,
        universe_members=universe_members,
        universe_meta=universe_meta,
        tracked_symbols=tracked_symbols,
        include_news=not args.no_news,
    )
    store.write_json(f"watchlist/{target_date.isoformat()}-{args.feed}.json", report)

    output = {"report": report}
    if args.discord:
        notifier = EquitySwingNotifier(
            state_dir / "discord.sqlite3",
            send_enabled=True,
            live_http=args.send,
            webhook_resolver=(lambda k: _default_webhook_resolver(k, env_path)) if args.send else None,
        )
        ev = event_from_eod_watchlist(report)
        output["discord"] = notifier.dispatch(ev)

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
