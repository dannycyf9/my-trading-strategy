#!/usr/bin/env python3
"""Read-only Nightwatch REST quota metering & TD-007 Pro vs Pro+ decision report.

Never calls external APIs and never opens SQLite databases in write mode.
Separates [实测] (observed telemetry/logs), [估算] (projections), and [缺测] (missing evidence).
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import date, datetime, timedelta
import json
import math
from pathlib import Path
import re
import sqlite3
from typing import Any
from zoneinfo import ZoneInfo

from market_calendar import is_nyse_trading_day

ET = ZoneInfo("America/New_York")
CUTOFF_DATE = date(2027, 1, 18)
PRO_MONTHLY_UNITS = 100_000
DATE_RE = re.compile(r"(?<!\d)(20\d{2}-\d{2}-\d{2})(?!\d)")

LOG_ENGINES = (
    ("spx_monitor", "spx_monitor.stdout.log"),
    ("gex_buyer", "gex_buyer.stdout.log"),
    ("flow_engine", "flow_engine.stdout.log"),
    ("pulse_desk", "pulse_desk.stdout.log"),
)


def _regime_for_day(day: str) -> str:
    if day <= "2026-12-23":
        return "pre-ADR-037"
    if day == "2026-12-24":
        return "ADR-037 half-day"
    return "ADR-037+ full-day"


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil((pct / 100.0) * len(s))) - 1))
    return round(float(s[idx]), 2)


def _remaining_trading_days(as_of: date, cutoff: date = CUTOFF_DATE) -> list[str]:
    out: list[str] = []
    cur = as_of + timedelta(days=1)
    while cur < cutoff:
        if is_nyse_trading_day(cur):
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _peak_rolling_rpm(timestamps: list[float]) -> int:
    if not timestamps:
        return 0
    s = sorted(timestamps)
    dq: deque[float] = deque()
    best = 0
    for ts in s:
        dq.append(ts)
        while dq and ts - dq[0] >= 60.0:
            dq.popleft()
        if len(dq) > best:
            best = len(dq)
    return best


def _parse_telemetry(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {"present": False, "rows": 0, "by_day": {}, "peak_rpm_global": 0, "by_engine_peak_rpm": {}}
    rows = 0
    by_day: dict[str, dict[str, Any]] = {}
    all_ts: list[float] = []
    eng_ts: dict[str, list[float]] = defaultdict(list)

    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(rec, dict):
                continue
            rows += 1
            day = str(rec.get("session_date_et") or "unknown")
            eng = str(rec.get("engine") or "unknown")
            ep = str(rec.get("endpoint") or "unknown").split("?", 1)[0]
            sc = rec.get("status_code")
            cost = rec.get("quota_cost")
            lat = rec.get("latency_ms")
            ts_raw = rec.get("ts_utc")
            ts_val: float | None = None
            if isinstance(ts_raw, str):
                try:
                    dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    ts_val = dt.timestamp()
                    all_ts.append(ts_val)
                    eng_ts[eng].append(ts_val)
                except ValueError:
                    pass

            d_slot = by_day.setdefault(day, {
                "regime": _regime_for_day(day) if re.fullmatch(r"20\d{2}-\d{2}-\d{2}", day) else "unknown",
                "requests": 0,
                "statuses": Counter(),
                "observed_cost_units": 0,
                "cost_header_rows": 0,
                "engines": defaultdict(lambda: {
                    "requests": 0,
                    "statuses": Counter(),
                    "observed_cost_units": 0,
                    "endpoints": Counter(),
                    "latencies_ms": [],
                }),
                "endpoints": Counter(),
                "latencies_ms": [],
                "timestamps": [],
                "quota_remaining_samples": [],
            })
            d_slot["requests"] += 1
            st_key = str(sc) if sc is not None else "ERR"
            d_slot["statuses"][st_key] += 1
            d_slot["endpoints"][ep] += 1
            if ts_val is not None:
                d_slot["timestamps"].append(ts_val)
            rem = rec.get("quota_remaining")
            if isinstance(rem, int) and not isinstance(rem, bool):
                d_slot["quota_remaining_samples"].append((ts_val or 0.0, rem))
            if isinstance(cost, int) and not isinstance(cost, bool):
                d_slot["observed_cost_units"] += cost
                d_slot["cost_header_rows"] += 1
            if isinstance(lat, (int, float)) and not isinstance(lat, bool) and math.isfinite(float(lat)):
                d_slot["latencies_ms"].append(float(lat))

            e_slot = d_slot["engines"][eng]
            e_slot["requests"] += 1
            e_slot["statuses"][st_key] += 1
            e_slot["endpoints"][ep] += 1
            if isinstance(cost, int) and not isinstance(cost, bool):
                e_slot["observed_cost_units"] += cost
            if isinstance(lat, (int, float)) and not isinstance(lat, bool) and math.isfinite(float(lat)):
                e_slot["latencies_ms"].append(float(lat))

    out_days: dict[str, Any] = {}
    for day in sorted(by_day):
        slot = by_day[day]
        rem_samples = sorted(slot["quota_remaining_samples"], key=lambda x: x[0])
        rem_delta = None
        if len(rem_samples) >= 2:
            first_r, last_r = rem_samples[0][1], rem_samples[-1][1]
            if last_r <= first_r:
                rem_delta = first_r - last_r
        out_engines: dict[str, Any] = {}
        for eng in sorted(slot["engines"]):
            es = slot["engines"][eng]
            out_engines[eng] = {
                "requests": es["requests"],
                "statuses": dict(es["statuses"]),
                "observed_cost_units": es["observed_cost_units"],
                "top_endpoints": dict(es["endpoints"].most_common(8)),
                "latency_p50_ms": _percentile(es["latencies_ms"], 50),
                "latency_p95_ms": _percentile(es["latencies_ms"], 95),
            }
        out_days[day] = {
            "regime": slot["regime"],
            "requests": slot["requests"],
            "statuses": dict(slot["statuses"]),
            "observed_cost_units": slot["observed_cost_units"],
            "cost_header_rows": slot["cost_header_rows"],
            "quota_remaining_delta": rem_delta,
            "peak_rpm": _peak_rolling_rpm(slot["timestamps"]),
            "latency_p50_ms": _percentile(slot["latencies_ms"], 50),
            "latency_p95_ms": _percentile(slot["latencies_ms"], 95),
            "engines": out_engines,
        }
    return {
        "present": True,
        "rows": rows,
        "by_day": out_days,
        "peak_rpm_global": _peak_rolling_rpm(all_ts),
        "by_engine_peak_rpm": {k: _peak_rolling_rpm(v) for k, v in sorted(eng_ts.items())},
    }


def _extract_day_from_record(rec: dict[str, Any], raw_line: str) -> str | None:
    for key in ("session_date_et", "checked_at", "timestamp", "bucket_at", "as_of"):
        val = rec.get(key)
        if isinstance(val, str):
            m = DATE_RE.search(val)
            if m:
                return m.group(1)
    m = DATE_RE.search(raw_line)
    return m.group(1) if m else None


def _parse_stdout_logs(logs_dir: Path) -> dict[str, Any]:
    ready_quotas: list[dict[str, Any]] = []
    cycles_by_day_engine: dict[str, dict[str, dict[str, int]]] = defaultdict(lambda: defaultdict(Counter))
    http_429_by_day_engine: dict[str, dict[str, int]] = defaultdict(Counter)
    flow_ages_by_day: dict[str, list[float]] = defaultdict(list)

    for eng, filename in LOG_ENGINES:
        path = logs_dir / filename
        if not path.is_file():
            continue
        last_seen_day = "unknown"
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                raw = line.strip()
                if not raw:
                    continue
                is_429 = "429" in raw
                rec: dict[str, Any] | None = None
                if raw.startswith("{"):
                    try:
                        parsed = json.loads(raw)
                        if isinstance(parsed, dict):
                            rec = parsed
                    except json.JSONDecodeError:
                        rec = None
                day = _extract_day_from_record(rec, raw) if rec is not None else None
                if day is None:
                    m = DATE_RE.search(raw)
                    day = m.group(1) if m else last_seen_day
                else:
                    last_seen_day = day

                if is_429:
                    http_429_by_day_engine[day][eng] += 1
                if rec is None:
                    continue
                st = str(rec.get("status") or "")
                if st:
                    cycles_by_day_engine[day][eng][st] += 1
                if "quota_monthly_remaining" in rec:
                    val = rec.get("quota_monthly_remaining")
                    if isinstance(val, int) and not isinstance(val, bool):
                        ready_quotas.append({"engine": eng, "status": st, "remaining": val, "hint_day": day})
                if eng == "flow_engine" and st == "FLOW_MARK" and isinstance(rec.get("ages"), dict):
                    for age_val in rec["ages"].values():
                        if isinstance(age_val, (int, float)) and not isinstance(age_val, bool) and math.isfinite(float(age_val)):
                            flow_ages_by_day[day].append(float(age_val))

    # Use a single canonical engine series (prefer spx_monitor) so account-wide
    # startup snapshots are not tripled across spx_monitor/gex_buyer/flow_engine.
    series_by_engine: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in ready_quotas:
        series_by_engine[item["engine"]].append(item)
    canonical_engine = None
    if "spx_monitor" in series_by_engine:
        canonical_engine = "spx_monitor"
    elif series_by_engine:
        canonical_engine = max(series_by_engine, key=lambda e: len(series_by_engine[e]))
    canonical_series = series_by_engine.get(canonical_engine, []) if canonical_engine else []

    start_snapshots: list[dict[str, Any]] = []
    for item in canonical_series:
        if not start_snapshots or start_snapshots[-1]["remaining"] != item["remaining"]:
            delta = None
            reset_detected = False
            if start_snapshots:
                prev_rem = start_snapshots[-1]["remaining"]
                if item["remaining"] <= prev_rem:
                    delta = prev_rem - item["remaining"]
                else:
                    reset_detected = True
            start_snapshots.append({
                "remaining": item["remaining"],
                "first_engine": item["engine"],
                "used_since_prev_snapshot": delta,
                "monthly_reset_detected": reset_detected,
            })

    non_reset_deltas = [
        s["used_since_prev_snapshot"]
        for s in start_snapshots
        if isinstance(s["used_since_prev_snapshot"], int) and s["used_since_prev_snapshot"] >= 0
    ]
    age_summary: dict[str, dict[str, Any]] = {}
    for day in sorted(flow_ages_by_day):
        vals = flow_ages_by_day[day]
        age_summary[day] = {
            "samples": len(vals),
            "p50_sec": _percentile(vals, 50),
            "p95_sec": _percentile(vals, 95),
            "max_sec": round(max(vals), 2) if vals else None,
            "gt_5s_count": sum(1 for v in vals if v > 5.0),
        }

    cycles_out = {
        day: {eng: dict(cnt) for eng, cnt in sorted(eng_map.items())}
        for day, eng_map in sorted(cycles_by_day_engine.items())
    }
    return {
        "startup_quota_snapshots": start_snapshots,
        "observed_between_startup_deltas": non_reset_deltas,
        "cycles_by_day_engine": cycles_out,
        "http_429_by_day_engine": {d: dict(c) for d, c in sorted(http_429_by_day_engine.items())},
        "flow_quote_ages_by_day": age_summary,
    }


def _read_heatmap_cache_counts(state_dir: Path) -> dict[str, dict[str, int]]:
    db_path = state_dir / "shared_heatmap_cache.sqlite3"
    if not db_path.is_file():
        return {}
    out: dict[str, dict[str, int]] = defaultdict(dict)
    try:
        with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            for day, source, count in conn.execute(
                "SELECT session_date_et, source, COUNT(*) FROM completed_snapshots "
                "GROUP BY session_date_et, source ORDER BY session_date_et ASC, source ASC"
            ):
                out[str(day)][str(source)] = int(count)
    except sqlite3.Error:
        return {}
    return dict(out)


def build_report(
    state_dir: Path | str = Path("state"),
    logs_dir: Path | str = Path("logs"),
    *,
    as_of: str | None = None,
) -> dict[str, Any]:
    state_p = Path(state_dir)
    logs_p = Path(logs_dir)
    as_of_date = date.fromisoformat(as_of) if as_of else datetime.now(ET).date()
    remaining_days = _remaining_trading_days(as_of_date, CUTOFF_DATE)
    telemetry = _parse_telemetry(logs_p / "nightwatch_rest_telemetry.jsonl")
    stdout = _parse_stdout_logs(logs_p)
    heatmap_counts = _read_heatmap_cache_counts(state_p)

    deltas = stdout["observed_between_startup_deltas"]
    avg_daily_est = round(sum(deltas) / len(deltas), 1) if deltas else None
    max_daily_est = max(deltas) if deltas else None
    monthly_est_avg = round(avg_daily_est * 21.0, 0) if avg_daily_est is not None else None
    monthly_est_max = round(max_daily_est * 21.0, 0) if max_daily_est is not None else None

    total_429 = sum(sum(c.values()) for c in stdout["http_429_by_day_engine"].values())
    unmeasured_gaps = [
        "ADR-037+ 完整交易日（2026-12-28 起）分引擎精确 REST units、端点权重、200/304 命中率与实时滚动 RPM 尚未采集（新遥测埋点自下次交易日生效）。",
        "dealer-gex/live 实际 200 vs 304 命中率与切分后普通 Pro 是否保留实时帧权限，尚未通过官方最新公开页面与实盘遥测独立核实。",
        "2027-01-18 订阅切分公告与商业条款（Pro $220/季 vs Pro+ $179/月 / $459/季 / $1,599/年）仍待官网/账单页人工核实。",
        "WS 与 Pro REST 降频代理对照尚未积累前向配对样本（严禁把 WS 降采样冒充真实 REST 延迟）。",
    ]
    if telemetry["rows"] > 0:
        unmeasured_gaps[0] = (
            f"已有 {telemetry['rows']} 条 REST 遥测样本；请确认覆盖足够的 ADR-037+ 完整交易日（2026-12-28 起）再做最终月耗外推。"
        )

    return {
        "report": "td-007-pro-vs-pro-plus",
        "as_of_et": as_of_date.isoformat(),
        "cutoff_date": CUTOFF_DATE.isoformat(),
        "remaining_trading_days_before_cutoff": len(remaining_days),
        "remaining_trading_days": remaining_days,
        "pro_monthly_units_limit": PRO_MONTHLY_UNITS,
        "telemetry": telemetry,
        "historical_stdout": stdout,
        "shared_heatmap_cache_counts": heatmap_counts,
        "projection": {
            "evidence_tag": "估算（基于启动余量差值，不含月内重置期间缺口与 ADR-037+ 完整日）",
            "avg_observed_inter_startup_delta": avg_daily_est,
            "max_observed_inter_startup_delta": max_daily_est,
            "est_monthly_units_at_avg_21d": monthly_est_avg,
            "est_monthly_units_at_max_21d": monthly_est_max,
            "pro_100k_headroom_at_avg": (
                round(PRO_MONTHLY_UNITS - monthly_est_avg, 0) if monthly_est_avg is not None else None
            ),
            "historical_log_429_mentions_total": total_429,
        },
        "recommendation": {
            "default": "PRO_QUARTERLY ($220/季，待官网条款人工复核)",
            "conditional_td003": "仅在决定升 Pro+ 且确认 /v1/discover monthly_remaining=null 时将 TD-003 升为 P0",
            "upgrade_triggers": [
                "ADR-037+ 完整日实测（含 304 与共享缓存）基础刚需月耗仍硬超 90,000 units/月；或",
                "依赖 Pro+ 实时能力的策略在足够前向窗口证明扣压成本净期望 > 0 且相对 Pro 降频方案具备覆盖年费增量的可持续净收益。",
            ],
        },
        "unmeasured_gaps": unmeasured_gaps,
    }


def render_markdown(rep: dict[str, Any]) -> str:
    lines = [
        f"# TD-007 · Nightwatch Pro vs Pro+ 决策资料包（截至 {rep['as_of_et']}）",
        "",
        f"- **切分日期**：`{rep['cutoff_date']}`（剩余 NYSE 交易日：**{rep['remaining_trading_days_before_cutoff']}** 天：{', '.join(rep['remaining_trading_days'][:5])}{' … ' + rep['remaining_trading_days'][-1] if len(rep['remaining_trading_days']) > 5 else ''}）",
        f"- **Pro 参考额度**：`{rep['pro_monthly_units_limit']:,} units/月`（商业条款与 `1/18` 切分细节仍需官网/账单页人工核实）",
        f"- **默认建议**：`{rep['recommendation']['default']}`",
        "",
        "## 一、[实测] 历史启动余量快照与消耗差值",
        "",
        "| 序号 | 启动余量 | 较上次消耗 | 月度重置 | 首次记录引擎 |",
        "|---:|---:|---:|---|---|",
    ]
    snaps = rep["historical_stdout"]["startup_quota_snapshots"]
    if not snaps:
        lines.append("| — | 缺测 | — | — | — |")
    else:
        for i, s in enumerate(snaps, 1):
            used = f"{s['used_since_prev_snapshot']:,}" if s["used_since_prev_snapshot"] is not None else "—"
            reset = "是" if s["monthly_reset_detected"] else "否"
            lines.append(f"| {i} | {s['remaining']:,} | {used} | {reset} | `{s['first_engine']}` |")

    proj = rep["projection"]
    lines.extend([
        "",
        "## 二、[估算] Pro 100k units/月 可行性粗估",
        "",
        f"> {proj['evidence_tag']}",
        "",
        f"- 观测到的非重置间隔消耗均值：`{proj['avg_observed_inter_startup_delta']}` units/间隔（峰值：`{proj['max_observed_inter_startup_delta']}`）",
        f"- 按 21 交易日外推月耗：均值 **`{proj['est_monthly_units_at_avg_21d']}`** / 峰值 **`{proj['est_monthly_units_at_max_21d']}`** units",
        f"- 相对 `100,000` 余量（按均值）：`{proj['pro_100k_headroom_at_avg']}` units",
        f"- 历史 stdout 日志 `429` 文本提及总数：`{proj['historical_log_429_mentions_total']}`",
        "",
        "## 三、[实测] 被动 REST 遥测（`logs/nightwatch_rest_telemetry.jsonl`）",
        "",
    ])
    tel = rep["telemetry"]
    if not tel["present"] or tel["rows"] == 0:
        lines.append("- `[缺测]` 尚未产生实时遥测样本；自 `2026-12-28` 首个交易日起自动采集。")
    else:
        lines.extend([
            f"- 遥测总条数：`{tel['rows']}`｜全局滚动 60s 峰值 RPM：`{tel['peak_rpm_global']}`｜分引擎峰值 RPM：`{tel['by_engine_peak_rpm']}`",
            "",
            "| 交易日 | 制度分群 | 请求数 | 状态分布 | 实测消耗(Header) | 余量差值 | 峰值 RPM | 延迟 p50/p95 ms |",
            "|---|---|---:|---|---:|---:|---:|---|",
        ])
        for day, info in tel["by_day"].items():
            lines.append(
                f"| {day} | {info['regime']} | {info['requests']} | `{info['statuses']}` | "
                f"{info['observed_cost_units']} ({info['cost_header_rows']}行) | {info['quota_remaining_delta']} | "
                f"{info['peak_rpm']} | {info['latency_p50_ms']}/{info['latency_p95_ms']} |"
            )

    lines.extend([
        "",
        "## 四、[实测] Heatmap 缓存分日/分来源计数（最近 10 天）",
        "",
        "| 交易日 | 制度分群 | 来源分布 |",
        "|---|---|---|",
    ])
    hm = rep["shared_heatmap_cache_counts"]
    for day in sorted(hm, reverse=True)[:10]:
        lines.append(f"| {day} | {_regime_for_day(day)} | `{hm[day]}` |")

    lines.extend([
        "",
        "## 五、[实测] Flow 报价时效分布（最近 6 天 `FLOW_MARK` ages）",
        "",
        "| 交易日 | 样本数 | p50(s) | p95(s) | max(s) | >5s 次数 |",
        "|---|---:|---:|---:|---:|---:|",
    ])
    ages = rep["historical_stdout"]["flow_quote_ages_by_day"]
    for day in sorted(ages, reverse=True)[:6]:
        a = ages[day]
        lines.append(
            f"| {day} | {a['samples']} | {a['p50_sec']} | {a['p95_sec']} | {a['max_sec']} | {a['gt_5s_count']} |"
        )

    lines.extend([
        "",
        "## 六、[缺测] 尚未覆盖的决策证据与边界",
        "",
    ])
    for item in rep["unmeasured_gaps"]:
        lines.append(f"- {item}")

    lines.extend([
        "",
        "## 七、升级改判触发条件与 `TD-003` 门控",
        "",
    ])
    for trig in rep["recommendation"]["upgrade_triggers"]:
        lines.append(f"- {trig}")
    lines.append(f"- **`TD-003` 联动**：{rep['recommendation']['conditional_td003']}")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path("state"))
    parser.add_argument("--logs-dir", type=Path, default=Path("logs"))
    parser.add_argument("--as-of", default=None, help="ET date YYYY-MM-DD")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--out", type=Path, default=None, help="optional output path for Markdown/JSON")
    args = parser.parse_args(argv)
    rep = build_report(args.state_dir, args.logs_dir, as_of=args.as_of)
    text = json.dumps(rep, ensure_ascii=False, indent=2) + "\n" if args.json else render_markdown(rep)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
