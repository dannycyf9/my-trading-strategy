"""ADR-043. Flow MAIN shadow entry filters. No network, orders or strategy changes."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3

from bar_history import session_bounds
import flow_evidence
import flow_spread_review as spread
from flow_strategy import ET, KNOWN_STRATEGY_VERSIONS, STRATEGY_VERSION
from shared_heatmap_cache import latest_completed_5m_bucket, validate_completed_snapshot
from trade_review_data import ResearchIndexReader

DATASET = "gex_heatmap_5m"
STEP = timedelta(minutes=5)
ARMS = {"A": "可负担基线", "B": "价差 ≤3.5%", "K": "B 且 Put 有完整市场记录",
        "M": "K 且 Put 入场前 SPY 未上涨"}
COMPARISONS = (("B", "A"), ("K", "B"), ("M", "K"))


def spy_context(opened, reader, index):
    """Use only four consecutive SPY spots actually received by the decision."""
    if opened.utcoffset() is None:
        raise ValueError("missing_entry_timezone")
    day = opened.astimezone(ET).date().isoformat()
    start, end = session_bounds(day)
    if not start <= opened < end:
        raise ValueError("outside_session")
    last = latest_completed_5m_bucket(opened)
    first = last - 3*STEP
    if first < start:
        return {"status": "EARLY"}
    if index.conn is None:
        return {"status": "MISSING_ARCHIVE"}
    cutoff = opened.astimezone(timezone.utc)
    spots, receipts = [], []
    try:
        for i in range(4):
            bucket = first + i*STEP
            key = f"{DATASET}:SPY:{bucket.isoformat()}"
            env = reader._record(key, DATASET, cutoff=cutoff)
            if env is None:
                return {"status": "MISSING_OR_LATE"}
            received = flow_evidence._utc(env["received_at_utc"])
            payload = env["payload"]
            ok, at, _ = validate_completed_snapshot("SPY", payload, received, session_date_et=day)
            if (not ok or at != bucket or not bucket+STEP <= received <= cutoff
                    or env["ticker"] != "SPY" or env["session_date_et"] != day
                    or flow_evidence._utc(env["event_at_utc"]) != bucket
                    or env["metadata"].get("source") != "gex_buyer_monitor.run_scan_cycle"):
                return {"status": "INVALID_SNAPSHOT"}
            price = payload["data"]["spot_usd"]
            if type(price) not in (int, float) or not math.isfinite(price) or price <= 0:
                return {"status": "INVALID_SPOT"}
            spots.append(price)
            receipts.append(received)
        if index.has_archive_gap_in_window(dataset=DATASET, ticker="SPY", session_date_et=day,
                                           start_utc=first, end_utc=cutoff, cutoff_utc=cutoff) is not False:
            return {"status": "GAP_OR_UNKNOWN"}
    except (KeyError, AttributeError, TypeError, ValueError, IndexError, OverflowError, OSError, sqlite3.Error):
        return {"status": "INVALID_EVIDENCE"}
    return dict(status="UP" if spots[-1] > spots[0] else "NOT_UP",
                change_bp=round((spots[-1]/spots[0]-1)*10000, 4),
                first_bucket_utc=first.isoformat(), last_bucket_utc=last.isoformat(),
                last_receipt_utc=max(receipts).isoformat())


def decide(right, ask, bid, market):
    """All arms are nested. Missing evidence never counts as a down market."""
    if right not in ("C", "P"):
        raise ValueError("invalid_right")
    narrow = spread.is_narrow(ask, bid)
    covered = right == "C" or market in ("UP", "NOT_UP")
    return dict(A=True, B=narrow, K=narrow and covered,
                M=narrow and covered and (right == "C" or market == "NOT_UP"))


def build_report(state_dir, date_et, *, now=None, strategy_version=None):
    now = now or datetime.now(ET)
    version = strategy_version or STRATEGY_VERSION
    if version not in KNOWN_STRATEGY_VERSIONS:
        raise ValueError("unknown_strategy_version")
    root = Path(state_dir)/"research"
    with closing(ResearchIndexReader(root)) as index:
        reader = flow_evidence.Reader(index.conn, root, now)

        def verify(raw):
            if reader.resolve(raw) is None:
                raise ValueError("missing_flow_evidence")

        report, rows = spread.load_rows(state_dir, date_et, now=now, strategy_version=version,
                                        verify=verify if version == STRATEGY_VERSION else None)
        report.update(experiment="flow-entry-quality-v1", market_status="INSUFFICIENT",
                      binding="required" if version == STRATEGY_VERSION else "historical_ledger")
        if not rows or report["blocked"]:
            return report
        for row in rows:
            market = (spy_context(row["opened"], reader, index)
                      if row["right"] == "P" else {"status": "CALL"})
            row["market"] = market
            row["keep"] = decide(row["right"], row["ask"], row["bid"], market["status"])

    # Never replace a Put with a Call in a Put-only selection test.
    result, accepted = spread.compare_arms(rows, ARMS, "A", COMPARISONS,
        match_filter=lambda arm, row: arm == "B" or row["right"] == "P")
    report.update(result)
    report["entries"] = [dict(ticker=r["ticker"], right=r["right"], opened_at=r["opened"].isoformat(),
                              spread_pct=round(200*(r["ask"]-r["bid"])/(r["ask"]+r["bid"]), 5),
                              market=r["market"], keep=r["keep"]) for r in accepted]
    counts = Counter(r["market"]["status"] for r in accepted if r["right"] == "P" and r["keep"]["B"])
    report["narrow_puts"] = dict(counts)
    report["observed_puts"] = counts["UP"] + counts["NOT_UP"]
    if accepted and not result["invalid_paths"]:
        report["status"] = "EXPLORATORY"
        if set(counts) - {"EARLY", "UP", "NOT_UP"}:
            report["market_status"] = "INCOMPLETE"
        elif counts["UP"] and counts["NOT_UP"]:
            report["market_status"] = "EXPLORATORY"
    return report


def render(report):
    lines = [f'{report["strategy_version"]} · MAIN 研究对照，沿用原平仓与资金占用，跳过不补位。']
    if report["status"] != "EXPLORATORY":
        why = report["blocked"] or report.get("invalid_paths") or "无可用样本"
        return lines[0] + f' 证据不足，暂不比较（{why}）。'
    counts = report["narrow_puts"]
    early = counts.get("EARLY", 0)
    missing = sum(counts.values()) - early - report["observed_puts"]
    lines += [f'可负担的窄价差 Put 共 {sum(counts.values())} 笔，入场前 SPY 快照齐全 '
              f'{report["observed_puts"]} 笔，其中上涨 {counts.get("UP", 0)} 笔。'
              f'开盘不足 20 分钟 {early} 笔，其他证据缺失 {missing} 笔。'
              f'全样本报价超过 5 秒 {report["over_5s"]} 笔。',
              '', '| 组别 | 笔数 | 净额 | 压力净额 | 较上组 | 较 A 少亏 | 较 A 错过盈利 | 日终回撤 |',
              '|---|---:|---:|---:|---:|---:|---:|---:|']
    for arm, name in ARMS.items():
        g = report["groups"][arm]
        delta = f'{g["comparison"]["net_delta"]:+.2f}' if arm != "A" else "—"
        lines.append(f'| {arm} {name} | {g["n"]} | {g["net"]:.2f} | {g["stress"]:.2f} | {delta} | '
                     f'{g["avoided_loss"]:.2f} | {g["missed_profit"]:.2f} | {g["realized_daily_drawdown"]:.2f} |')
    comp = report["groups"]["M"]["comparison"]
    lines += ['', '美元计。K 对 B 只反映样本可用性和开盘时间。Call 只检查价差。']
    if report["market_status"] != "EXPLORATORY":
        lines.append('市场证据不完整或缺少双向样本，不能判断市场过滤效果。')
    else:
        lines.append(f'M 对 K 压力后净差 {comp["stress_delta"]:+.2f}，可替换入场日 '
                     f'{comp["matched"].get("informative_days", 0)}，随机对照 {comp["matched"]["status"]}。')
    lines.append('仅供诊断，不参与晋级。')
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--state-dir", type=Path, default=spread.entry.ROOT/"state")
    parser.add_argument("--strategy-version", choices=KNOWN_STRATEGY_VERSIONS)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    report = build_report(args.state_dir, args.date, strategy_version=args.strategy_version)
    print(json.dumps(report, ensure_ascii=False, allow_nan=False) if args.json else render(report))
