"""ADR-034. Offline Flow MAIN matched-subset diagnosis. Never a promotion path."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
import argparse
import json
import math
from pathlib import Path
import sqlite3

from bar_history import session_bounds
import flow_entry_review as entry
from flow_paper import DAILY_LOSS_LIMIT_USD, MAX_DAILY_MAIN, MAX_OPEN_MAIN
from flow_strategy import KNOWN_STRATEGY_VERSIONS, is_narrow_entry as is_narrow, parse_occ_symbol
from optimization_eval import SLEEVE, RESERVE, matched_control
from strategy_lab import costs

ARMS = {"A": "原入场", "B": "价差 ≤3.5%", "C": "排除无序", "D": "价差＋结构"}
VERSION = "flow-spread-v1"


def classify(ask, bid, structure):
    narrow = is_narrow(ask, bid)
    if structure not in ("无序", "跳板", "悬崖"):
        raise ValueError("unknown_structure")
    known = structure != "无序"
    return dict(A=True, B=narrow, C=known, D=narrow and known)


def _verified_contract(raw):
    """Bind ledger fields to the priced OCC contract before using them as features."""
    symbol = str(raw.get("contract_symbol") or "").strip().upper()
    if not symbol:
        raise ValueError("missing_contract")
    core = symbol.removeprefix("O:")
    if ":" in core:
        raise ValueError("invalid_contract_symbol")
    try:
        ticker, expiry, right, strike = parse_occ_symbol(core)
    except ValueError:
        raise ValueError("invalid_contract_symbol") from None
    # OCC strikes encode exact thousandths. Never round a conflicting ledger value.
    if (ticker != str(raw.get("ticker") or "").strip().upper()
            or expiry != raw.get("expiration")
            or right != str(raw.get("right") or "").strip().upper()
            or type(raw.get("strike_usd")) not in (int, float)
            or raw["strike_usd"] != strike):
        raise ValueError("contract_identity_mismatch")
    return core


def review_row(raw, cutoff):
    """Validate and price a single observed Flow trade for offline comparisons."""
    opened = entry._instant(raw["opened_at"])
    closed = entry._instant(raw["closed_at"])
    if not opened or not closed or opened >= closed or closed > cutoff or raw["status"] != "CLOSED":
        raise ValueError("unsettled_or_invalid")
    if not str(raw.get("position_id") or "").strip():
        raise ValueError("missing_id")
    normal = entry._validate(raw, opened, closed)
    if isinstance(normal, str):
        raise ValueError(normal)
    if normal["quote_flags"]:
        raise ValueError(normal["quote_flags"][0])
    if normal["exit_bid_usd"] <= 0:
        raise ValueError("nonpositive_exit_bid")
    lo, hi = session_bounds(closed.date().isoformat())
    if not lo <= closed <= hi:
        raise ValueError("close_outside_session")
    qty = normal["quantity"]
    ask = normal["entry_ask_usd"]
    symbol = _verified_contract(raw)
    flags = classify(ask, raw["entry_bid_usd"], raw["gex_structure"])
    fee = normal["fees_usd"]
    money = costs("flow", qty, normal["pnl_usd"], fee, symbol.startswith("SPXW"))
    open_fee = round((money["original"] + fee - money["standard"])/2, 2)
    if not all(math.isfinite(n) for n in (ask*100*qty, money["standard"], open_fee)):
        raise ValueError("invalid_amount")
    slow = any((at-entry._instant(raw[field])).total_seconds() > 5
               for at, field in ((opened,"open_quote_at"), (closed,"close_quote_at")))
    return dict(id=normal["position_id"], opened=opened, closed=closed, keep=flags, quantity=qty,
                right=raw["right"].strip().upper(), ticker=raw["ticker"], ask=ask, bid=raw["entry_bid_usd"],
                session_date_et=opened.date().isoformat(), risk=round(ask*100*qty, 2),
                occupied=round(ask*100*qty+open_fee, 2), pnl_usd=money["standard"], slow=slow)


def compare_arms(rows, arms, baseline, comparisons, *, match_filter=None):
    """Reserve every baseline slot to its observed exit. No substituted trades."""
    timeline = []
    for r in rows:
        timeline.extend([(r["opened"], 1, r), (r["closed"], 0, r)])
    if len({r["id"] for r in rows}) != len(rows):
        raise ValueError("duplicate position")
    active = {}
    accepted = []
    limits = Counter()
    entries = Counter()
    equity = dict.fromkeys(arms, SLEEVE)
    realized = defaultdict(Counter)
    invalid = set()
    peak = 0
    for instant, opening, r in sorted(timeline, key=lambda t: (t[0], t[1], t[2]["id"])):
        key = r["id"]
        today = realized[instant.date()]
        if not opening:
            if active.pop(key, None) is not None:
                for arm in arms:
                    if r["keep"][arm]:
                        today[arm] = round(today[arm] + r["pnl_usd"], 2)
                        equity[arm] = round(equity[arm] + r["pnl_usd"], 2)
                        if equity[arm] < RESERVE:
                            invalid.add(arm)
            continue
        need = round(sum(active.values()) + r["occupied"], 2)
        if len(active) >= MAX_OPEN_MAIN:
            limits["slots"] += 1
        elif entries[instant.date()] >= MAX_DAILY_MAIN:
            limits["daily_entries"] += 1
        elif today[baseline] <= DAILY_LOSS_LIMIT_USD:
            limits["daily_loss"] += 1
        elif need > min(SLEEVE, equity[baseline]) - RESERVE + .001:
            limits["capital"] += 1
        else:
            # Never remove a losing trade selectively to rescue a candidate.
            for arm in arms:
                if (need > min(SLEEVE, equity[arm]) - RESERVE + .001
                        or (r["keep"][arm] and today[arm] <= DAILY_LOSS_LIMIT_USD)):
                    invalid.add(arm)
            accepted.append(r)
            entries[instant.date()] += 1
            active[key] = r["occupied"]
            peak = max(peak, need)
    groups = {}
    days = sorted({r["session_date_et"] for r in accepted})
    for arm in arms:
        kept = [r for r in accepted if r["keep"][arm]]
        skipped = [r["pnl_usd"] for r in accepted if not r["keep"][arm]]
        net = round(sum(r["pnl_usd"] for r in kept), 2)
        groups[arm] = dict(n=len(kept), contracts=sum(r["quantity"] for r in kept),
                           path_ok=arm not in invalid, net=net,
                           stress=round(net-10*sum(r["quantity"] for r in kept), 2),
                           avoided_loss=round(-sum(v for v in skipped if v < 0), 2),
                           missed_profit=round(sum(v for v in skipped if v > 0), 2))

    for arm, base in comparisons:
        pool = [r for r in accepted if r["keep"][base]
                and (match_filter is None or match_filter(arm, r))]
        matched = matched_control(pool, {r["id"] for r in pool if r["keep"][arm]}, days)
        groups[arm]["comparison"] = dict(base=base, matched=matched,
            net_delta=round(groups[arm]["net"]-groups[base]["net"], 2),
            stress_delta=round(groups[arm]["stress"]-groups[base]["stress"], 2))
    daily = {d.isoformat(): {arm: round(realized[d][arm], 2) for arm in arms}
             for d in sorted({r["closed"].date() for r in accepted})}
    for arm in arms:
        balance = high = drawdown = 0
        for amounts in daily.values():
            balance += amounts[arm]
            high = max(high, balance)
            drawdown = max(drawdown, high-balance)
        groups[arm]["realized_daily_drawdown"] = round(drawdown, 2)
    return dict(groups=groups, daily=daily, zero_trade_net=0, limited=dict(limits), peak_reserved=peak,
                entry_days=len(days), invalid_paths=sorted(invalid)), accepted


def compare(rows):
    result, _ = compare_arms(rows, ARMS, "A", (("B", "A"), ("D", "B")))
    groups = result["groups"]
    for group in groups.values():
        group["vs_a"] = round(group["net"] - groups["A"]["net"], 2)
    return result


def load_rows(state_dir, date_et, *, now=None, strategy_version=None, verify=None):
    """Common validated MAIN cohort for offline, version-specific comparisons."""
    target_version = strategy_version or entry.STRATEGY_VERSION
    day = date.fromisoformat(date_et)
    now = now or datetime.now(entry.ET)
    if now.utcoffset() is None or day > now.astimezone(entry.ET).date() or day.isoformat() != date_et:
        raise ValueError("invalid cutoff")
    until = datetime.combine(day + timedelta(days=1), time.min, entry.ET)
    uri = (Path(state_dir)/"flow_book.sqlite3").resolve().as_uri() + "?mode=ro"
    rows, blocked, other_versions = [], Counter(), Counter()
    other_spans = []
    outside = 0
    start = datetime.combine(entry.FORWARD, time.min, entry.ET)
    cutoff = min(now, until-timedelta(microseconds=1))
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        for record in db.execute("SELECT * FROM positions WHERE ledger='MAIN'"):
            raw = dict(record)
            opened = entry._instant(raw["opened_at"])
            if opened and (opened >= until or opened > now):
                continue
            if opened and opened < start:
                outside += 1
                closed = entry._instant(raw["closed_at"])
                if cutoff >= start and (not closed or closed >= start):
                    blocked["carry_in"] += 1
                continue
            ver = raw.get("strategy_version")
            if ver != target_version:
                if ver in KNOWN_STRATEGY_VERSIONS:
                    other_versions[ver] += 1
                    other_spans.append((opened, entry._instant(raw["closed_at"]), raw.get("status")))
                else:
                    blocked["unverified_version"] += 1
                continue
            if not raw["position_id"]:
                blocked["missing_id"] += 1
                continue
            try:
                row = review_row(raw, cutoff)
                if verify is not None:
                    verify(raw)
                rows.append(row)
            except ValueError as exc:
                blocked[str(exc)] += 1
    if rows and other_spans:
        min_target_open = min(r["opened"] for r in rows)
        for o_opened, o_closed, o_status in other_spans:
            if (o_status != "CLOSED" or o_closed is None or o_closed > cutoff
                    or o_closed >= min_target_open or (o_opened is not None and o_opened >= min_target_open)):
                blocked["prior_version_carry_in"] += 1
    report = dict(experiment=VERSION, date_et=date_et, strategy_version=target_version,
                  promotion_ready=False, status="INSUFFICIENT", blocked=dict(blocked),
                  other_versions=dict(other_versions),
                  from_et=entry.FORWARD.isoformat(), before_window=outside,
                  checked=len(rows), over_5s=sum(r["slow"] for r in rows),
                  overnight=sum(r["opened"].date()!=r["closed"].date() for r in rows))
    return report, rows


def build_report(state_dir, date_et, *, now=None, strategy_version=None):
    report, rows = load_rows(state_dir, date_et, now=now, strategy_version=strategy_version)
    if rows and not report["blocked"]:
        report.update(compare(rows))
        if report["entry_days"] and not report["invalid_paths"]:
            report["status"] = "EXPLORATORY"
    return report


def render(report):
    lines = [f'{VERSION} · {report["strategy_version"]} · 仅历史诊断，不参与晋级。',
             f'沿用 {report["from_et"]} ET 起的观察窗口。研究本金 ${SLEEVE:,}，保留 ${RESERVE:,}。核验 {report["checked"]} 笔。'
             f'报价超过 5 秒 {report["over_5s"]} 笔，跨日 {report["overnight"]} 笔。']
    if report.get("other_versions"):
        lines.append(f'已按版本隔离其余已知版本记录：{report["other_versions"]}（不混入当前版本统计）。')
    if report["status"] != "EXPLORATORY":
        lines.append(f'证据不足，暂不比较。阻断 {report["blocked"]}，资金路径异常 {report.get("invalid_paths", [])}。')
        return "\n\n".join(lines)
    lines.extend([f'基线因资金、仓位或日损限制跳过 {sum(report["limited"].values())} 笔。'
                  '各组共用基线持仓时段，不补位。美元计，零交易基准为 0。', '',
                  '| 组别 | 笔数 | 张数 | 标准净额 | 压力净额 | 较 A | 少亏 | 错过盈利 | 日终已实现回撤 |',
                  '|---|---:|---:|---:|---:|---:|---:|---:|---:|'])
    for arm, label in ARMS.items():
        g = report["groups"][arm]
        lines.append(f'| {arm} {label} | {g["n"]} | {g["contracts"]} | {g["net"]:.2f} | {g["stress"]:.2f} | '
                     f'{g["vs_a"]:+.2f} | {g["avoided_loss"]:.2f} | {g["missed_profit"]:.2f} | '
                     f'{g["realized_daily_drawdown"]:.2f} |')
    for arm in ("B", "D"):
        c = report["groups"][arm]["comparison"]
        m = c["matched"]
        if m["status"] == "INSUFFICIENT":
            extra = m.get("reason", "随机对照样本不足")
        else:
            lo, hi = m["ci95"]
            extra = (f'相对匹配随机组累计 {m["excess_usd"]:+.2f}，单侧 p={m["p_one_sided"]:.4f}，'
                     f'日均超额 95% 区间 [{lo:.2f}, {hi:.2f}]，{m["status"]}')
        lines.extend(["", f'{arm} 对 {c["base"]} 压力后净差 {c["stress_delta"]:+.2f}，'
                      f'可替换 {m.get("informative_days", 0)} 个入场日，{extra}。'])
    return "\n".join(lines)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--date", required=True)
    cli.add_argument("--state-dir", type=Path, default=entry.ROOT/"state")
    cli.add_argument("--strategy-version", default=None)
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    report = build_report(args.state_dir, args.date, strategy_version=args.strategy_version)
    print(json.dumps(report, ensure_ascii=False, allow_nan=False) if args.json else render(report))
