"""ADR-024. Offline, paired entry filters over the observed Flow MAIN path."""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import re
import sqlite3
import tempfile
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
from pathlib import Path

from flow_strategy import ET, LEGACY_STRATEGY_VERSION, STRATEGY_VERSION
from market_calendar import is_nyse_trading_day, nyse_close_hm
from strategy_eval_gate import parse_ts_tz_strict, trade_tail_and_cost_metrics

ROOT = Path(__file__).resolve().parent
EXPERIMENT = "flow-entry-abcd-v1"
FORWARD = date(2026, 12, 17)
STRESS = 10.0
ARMS = {
    "A": "全部 2–45 DTE",
    "B": "09:45 前跳过 2–14 DTE",
    "C": "全天仅 15–45 DTE",
    "D": "仅 09:45 起开仓",
}


def decisions(opened: datetime, dte: int) -> dict[str, bool]:
    """No outcome, mark or quote information is an input to arm assignment."""
    if opened.utcoffset() is None or type(dte) is not int or not 2 <= dte <= 45:
        raise ValueError("invalid entry")
    late = opened.astimezone(ET).time() >= time(9, 45)
    return {"A": True, "B": late or dte >= 15, "C": dte >= 15, "D": late}


def _instant(value):
    try:
        return parse_ts_tz_strict(value).astimezone(ET)
    except (ValueError, TypeError, OverflowError):
        return None


def _quote_flags(row, opened, closed):
    flags = []
    for leg, moment, maximum in (("open", opened, 15), ("close", closed, 120)):
        ts = _instant(row.get(leg + "_quote_at"))
        if ts is None:
            flags.append(leg + "_quote_missing_or_invalid")
        elif ts > moment:
            flags.append(leg + "_quote_future")
        elif (moment - ts).total_seconds() > maximum or ts.date() != moment.date():
            flags.append(leg + "_quote_stale")
    return flags


def _validate(row, opened, closed):
    """Return a normalized trade or a stable reason for rejecting it."""
    day = opened.date()
    if (closed < opened or row["session_date_et"] != day.isoformat()
            or not is_nyse_trading_day(day)
            or not time(9, 30) <= opened.time() < time(*nyse_close_hm(day))):
        return "invalid_session_or_order"
    dte = row["dte_at_open"]
    try:
        days = (date.fromisoformat(row["expiration"]) - day).days
    except (ValueError, TypeError):
        return "invalid_expiry"
    if type(dte) is not int or dte != days:
        return "dte_mismatch"
    if not 2 <= dte <= 45:
        return "outside_dte"
    qty = row["quantity"]
    if type(qty) is not int or qty <= 0:
        return "invalid_quantity"
    values = [row[k] for k in ("entry_ask_usd", "exit_bid_usd", "entry_fee_usd",
                               "exit_fee_usd", "net_pnl_usd")]
    if not all(isinstance(n, (int, float)) and math.isfinite(n) for n in values):
        return "invalid_amount"
    ask, bid, entry_fee, exit_fee, pnl = values
    if ask <= 0 or bid < 0 or min(entry_fee, exit_fee) < 0:
        return "invalid_amount"
    net = round((bid - ask) * 100 * qty - entry_fee - exit_fee, 2)
    if net != pnl:
        return "net_mismatch"
    forward = day >= FORWARD
    version = row.get("strategy_version")
    if not version:
        if forward:
            return "missing_forward_version"
        version = LEGACY_STRATEGY_VERSION
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,80}", str(version)):
        return "invalid_version"
    flags = _quote_flags(row, opened, closed)
    if forward and flags:
        return flags[0]
    return {
        "position_id": row["position_id"], "ticker": row["ticker"],
        "period": "forward" if forward else "history", "strategy_version": str(version),
        "opened_at_et": opened.isoformat(), "closed_at_et": closed.isoformat(),
        "close_day": closed.date().isoformat(), "dte": dte, "quantity": qty,
        "entry_ask_usd": ask, "exit_bid_usd": bid, "fees_usd": round(entry_fee + exit_fee, 2),
        "right": row.get("right"), "gex_structure": row.get("gex_structure"),
        "pnl_usd": net, "quote_flags": flags, "keep": decisions(opened, dte),
    }


def _read(path, until, now):
    trades, excluded = [], Counter()
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        for raw in db.execute("SELECT * FROM positions WHERE ledger='MAIN'"):
            row = dict(raw)
            opened = _instant(row["opened_at"])
            if opened is None:
                excluded["invalid_open_time"] += 1
                continue
            if opened >= until or opened > now:
                continue
            closed = _instant(row["closed_at"])
            if row["status"] != "CLOSED" or (closed and (closed >= until or closed > now)):
                # Do not reveal whether or when a position will eventually close.
                excluded["not_closed_as_of"] += 1
                continue
            if closed is None:
                excluded["invalid_close_time"] += 1
                continue
            result = _validate(row, opened, closed)
            if isinstance(result, str):
                excluded[result] += 1
            else:
                trades.append(result)
    trades.sort(key=lambda x: (x["closed_at_et"], x["position_id"]))
    return trades, dict(sorted(excluded.items()))


def compare_entries(rows, arms):
    days = sorted({r["close_day"] for r in rows})
    daily = {day: dict.fromkeys(arms, 0) for day in days}
    groups = {}
    for arm in arms:
        kept = [r for r in rows if r["keep"][arm]]
        dropped = [r["pnl_usd"] for r in rows if not r["keep"][arm]]
        for r in kept:
            daily[r["close_day"]][arm] += round(100 * r["pnl_usd"])
        stats = trade_tail_and_cost_metrics(kept, extra_slippage_per_contract_usd=STRESS)
        winners = sorted((r["pnl_usd"] for r in kept if r["pnl_usd"] > 0), reverse=True)
        if not any(r["pnl_usd"] < 0 for r in kept):
            stats["profit_factor"] = None  # No finite ratio without losses.
        total = stats["total_net_pnl_usd"]
        groups[arm] = dict(
            **stats, kept_days=len({r["close_day"] for r in kept}), skipped=len(dropped),
            expectancy_usd=round(total / len(kept), 2) if kept else None,
            avoided_loss_usd=round(-sum(p for p in dropped if p < 0), 2),
            missed_profit_usd=round(sum(p for p in dropped if p > 0), 2),
            delta_vs_a_usd=round(-sum(dropped), 2),
            ex_top1_usd=round(total - sum(winners[:1]), 2),
            ex_top2_usd=round(total - sum(winners[:2]), 2),
        )
    curve = []
    running = dict.fromkeys(arms, 0)
    for day, amounts in daily.items():
        point = {"date_et": day}
        for arm, cents in amounts.items():
            running[arm] += cents
            point[arm] = {"net_usd": cents / 100, "delta_vs_a_usd": (cents - amounts["A"]) / 100,
                          "cumulative_usd": running[arm] / 100}
        curve.append(point)
    return {"paired_days": len(days), "groups": groups, "curve": curve}


def build_report(state_dir, date_et, *, now=None):
    day = date.fromisoformat(date_et)
    now = now or datetime.now(ET)
    if now.utcoffset() is None or day.isoformat() != date_et or day > now.astimezone(ET).date():
        raise ValueError("Expected a non-future YYYY-MM-DD in ET")
    until = datetime.combine(day + timedelta(days=1), time.min, ET)
    rows, excluded = _read(Path(state_dir) / "flow_book.sqlite3", until, now)
    history = [r for r in rows if r["period"] == "history"]
    versions = defaultdict(list)
    for r in rows:
        versions[(r["period"], r["strategy_version"])].append(r)
    sections = {
        "history_all": compare_entries(history, ARMS),
        "history_quote_checked": compare_entries([r for r in history if not r["quote_flags"]], ARMS),
    }
    for period in ("history", "forward"):
        keys = {v for p, v in versions if p == period} | {STRATEGY_VERSION}
        for version in sorted(keys):
            section = compare_entries(versions[period, version], ARMS)
            if period == "forward":
                d = section["paired_days"]
                section["checkpoint"] = ("REVIEW_ONLY" if d >= 60 else "INTERIM" if d >= 20
                                         else "QUALITY" if d >= 5 else "COLLECTING")
            sections[period + "/" + version] = section
    return {
        "experiment": EXPERIMENT, "date_et": date_et, "forward_from_et": FORWARD.isoformat(),
        "status": "OK" if rows else "NO_SAMPLE", "promotion_ready": False,
        "arms": ARMS, "stress_per_contract_usd": STRESS, "current_version": STRATEGY_VERSION,
        "excluded": excluded, "sections": sections, "trades": rows,
        "history_quote_flags": dict(Counter(k for r in history for k in r["quote_flags"])),
    }


def summary(report):
    """Compact local-only data for daily RSI. No trade identities or full curves."""
    return {
        **{key: report[key] for key in ("experiment", "status", "date_et", "current_version",
                                        "promotion_ready", "excluded", "history_quote_flags")},
        "sections": {key: {k: v for k, v in section.items() if k != "curve"}
                     for key, section in report["sections"].items()},
    }


def _num(value):
    return "—" if value is None else f"{value:,.2f}"


def entry_table(section):
    lines = ["| 组 | 保留 / 跳过 | 有成交日 | 胜率 % | 净额 | 单笔期望 | PF | 回撤 | 压力净额 | 少亏 | 错失盈利 | 较 A |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for arm, s in section["groups"].items():
        metrics = ("win_rate_pct", "total_net_pnl_usd", "expectancy_usd", "profit_factor",
                   "max_drawdown_usd", "stressed_net_pnl_usd", "avoided_loss_usd",
                   "missed_profit_usd", "delta_vs_a_usd")
        values = " | ".join(_num(s[k]) for k in metrics)
        lines.append(f"| {arm} | {s['closed_trades']} / {s['skipped']} | {s['kept_days']} | {values} |")
    return lines


def render_markdown(report, *, brief=False):
    version = report["current_version"]
    lines = [
        f"Flow 开仓过滤 · {report['experiment']} · 截至 {report['date_et']} ET",
        "",
        "仅对 MAIN 实际开仓做跳过对照，不模拟补位或后续资金与风控变化，不参与晋级。金额单位 USD。",
        "  ".join(f"**{key}** {value}" for key, value in ARMS.items()),
        "",
        f"前向从 {FORWARD} ET 开仓起按版本分开。以平仓日配对，压力成本每张另计 ${STRESS:g}。",
        "历史含报价时间缺失或错位的记录，只用于复现。时间核验子集不保证成交质量。无亏损时 PF 留空。",
    ]
    labels = {"history_all": "历史探索 · 跨版本", "history_quote_checked": "历史探索 · 报价时间核验子集"}
    for name, section in report["sections"].items():
        if brief and name not in ("forward/" + version, "history/" + version, "history_quote_checked"):
            continue
        title = labels.get(name, name.replace("forward/", "前向 · ").replace("history/", "历史 · "))
        count = section["paired_days"]
        stage = " · " + section["checkpoint"] if "checkpoint" in section else ""
        lines.extend(["", f"### {title} · {count} 个配对日{stage}", ""])
        if not count:
            lines.append("暂无符合条件的已平仓样本。")
            continue
        lines.extend(entry_table(section))
        if not brief:
            lines.extend(["", "| 组 | 双边费用 | 最差交易 | CVaR 95% | 去最大盈利 | 去两笔最大盈利 |",
                          "|---|---|---|---|---|---|"])
            for arm, s in section["groups"].items():
                values = " | ".join(_num(s[k]) for k in (
                    "total_fees_usd", "worst_trade_usd", "cvar_95_usd", "ex_top1_usd", "ex_top2_usd"))
                lines.append(f"| {arm} | {values} |")
    for label, key in (("排除", "excluded"), ("历史报价时间异常（可重叠）", "history_quote_flags")):
        counts = "、".join(f"{k} × {n}" for k, n in report[key].items())
        lines.extend(["", f"{label}  {counts or '无'}"])
    return "\n".join(lines) + "\n"


def _csv(rows):
    out = io.StringIO(newline="")
    fields = ["position_id", "ticker", "period", "strategy_version", "opened_at_et", "closed_at_et",
              "dte", "quantity", "entry_ask_usd", "exit_bid_usd", "fees_usd", "pnl_usd", "quote_flags"]
    writer = csv.DictWriter(out, fieldnames=fields + list(ARMS))
    writer.writeheader()
    for row in rows:
        values = {key: row[key] for key in fields}
        for key in ("position_id", "ticker"):
            if str(values[key]).lstrip().startswith(("=", "@", "+", "-")):
                values[key] = "'" + str(values[key])
        values["quote_flags"] = ",".join(row["quote_flags"])
        writer.writerow({**values, **{arm: "KEEP" if keep else "SKIP" for arm, keep in row["keep"].items()}})
    return out.getvalue()


def write_report(report, hub_dir):
    folder = Path(hub_dir) / "rsi_reviews" / "flow_entry_abcd"
    folder.mkdir(parents=True, exist_ok=True)
    data = {"csv": _csv(report["trades"]), "md": "# " + render_markdown(report),
            "json": json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"}
    for ext, text in data.items():
        target = folder / f"{report['date_et']}.{ext}"
        with tempfile.NamedTemporaryFile(dir=folder, delete=False, mode="w", encoding="utf-8", newline="") as f:
            tmp = Path(f.name)
            try:
                f.write(text)
                f.flush()
                os.replace(tmp, target)
            finally:
                tmp.unlink(missing_ok=True)
    return folder / (report["date_et"] + ".md")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default=datetime.now(ET).date().isoformat(), help="YYYY-MM-DD ET")
    parser.add_argument("--state-dir", type=Path, default=ROOT / "state")
    parser.add_argument("--hub-dir", type=Path, default=ROOT / "knowledge_hub")
    args = parser.parse_args()
    try:
        report = build_report(args.state_dir.expanduser(), args.date)
        path = write_report(report, args.hub_dir.expanduser())
    except (sqlite3.Error, OSError, ValueError, KeyError, OverflowError) as exc:
        parser.exit(1, f"Flow entry review unavailable ({type(exc).__name__}): {exc}\n")
    print(json.dumps({"status": report["status"], "md_path": str(path),
                      "forward_days": report["sections"]["forward/" + STRATEGY_VERSION]["paired_days"],
                      "promotion_ready": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
