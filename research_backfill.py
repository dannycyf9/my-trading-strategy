"""Offline historical backfill planner, quota guardrails, checkpoint runner & Flow version store.

Phase B:
- Zero-network offline dry-run estimator (`plan_backfill`) with exact budget caps,
  reserve enforcement, and cache-reuse accounting.
- Hard `--execute` gate for networked execution: preflight `/v1/discover`, bounded
  in-flight concurrency (max 5 shared, serial Flow), resumable SQLite checkpoints,
  periodic discover reconciliation, and structured handling of 202/429/503/403/404,
  empty-page cursors, and cursor loops.
- `FlowVersionStore`: immutable per-aggregate version append with explicit
  `first_seen_at_utc`, `threshold_crossed_at_utc`, `poll_visible_at_utc`, and
  `research_only_no_early_entry` enforcement.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import date, datetime, time as dtime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

import market_calendar as mcal
from nightwatch_client import NightwatchClient, NightwatchError
import research_archive as ra

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

DEFAULT_BACKFILL_DB = Path("state/research/backfill_state.sqlite3")
DEFAULT_FLOW_VERSION_DB = Path("state/research/flow_versions.sqlite3")


class BackfillError(RuntimeError):
    """Base error for Phase B backfill safety and execution checks."""


class BackfillExecutionDisabledError(BackfillError):
    """Raised if networked execution is attempted without explicit execute=True."""


class BackfillCursorLoopError(BackfillError):
    """Raised when pagination returns a repeated or self-referential cursor."""


@dataclass(frozen=True)
class BudgetPolicy:
    spx_cap: int = 12_000
    spx_pilot_cap: int = 3_000
    flow_cap: int = 5_000
    pulse_cap: int = 10_000
    gex_cap: int = 5_000
    total_research_cap: int = 32_000
    online_reserve: int = 25_000
    emergency_reserve: int = 13_180
    allow_full_matrix_1m: bool = False
    max_in_flight_shared: int = 5
    max_in_flight_flow: int = 1

    def cap_for(self, bucket: str, *, pilot: bool = False) -> int:
        key = bucket.strip().upper()
        if key == "SPX":
            return min(self.spx_cap, self.spx_pilot_cap) if pilot else self.spx_cap
        if key == "FLOW":
            return self.flow_cap
        if key == "PULSE":
            return self.pulse_cap
        if key == "GEX":
            return self.gex_cap
        raise ValueError(f"unknown research budget bucket: {bucket}")


def effective_budget(
    bucket: str,
    monthly_remaining: int | None,
    spent_by_bucket: dict[str, int] | None = None,
    *,
    policy: BudgetPolicy = BudgetPolicy(),
    pilot: bool = False,
) -> int:
    """Compute remaining usable quota units respecting bucket, total, and reserves."""
    if monthly_remaining is None:
        return 0
    spent = dict(spent_by_bucket or {})
    bkey = bucket.strip().upper()
    cap = policy.cap_for(bkey, pilot=pilot)
    bucket_rem = max(0, cap - int(spent.get(bkey, 0)))
    if bkey == "SPX" and pilot:
        spx_total_rem = max(0, policy.spx_cap - int(spent.get("SPX", 0)))
        bucket_rem = min(bucket_rem, spx_total_rem)
    total_rem = max(0, policy.total_research_cap - sum(int(v) for v in spent.values()))
    headroom = max(0, int(monthly_remaining) - policy.online_reserve - policy.emergency_reserve)
    return max(0, min(bucket_rem, total_rem, headroom))


def _trading_days_between(start_str: str, end_str: str) -> list[date]:
    start_d = date.fromisoformat(start_str)
    end_d = date.fromisoformat(end_str)
    if end_d < start_d:
        raise ValueError("end_date must be >= start_date")
    days: list[date] = []
    cur = start_d
    while cur <= end_d:
        if mcal.is_nyse_trading_day(cur):
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _rth_minutes(d: date) -> int:
    ch, cm = mcal.nyse_close_hm(d)
    open_dt = datetime.combine(d, dtime(9, 30), tzinfo=ET)
    close_dt = datetime.combine(d, dtime(ch, cm), tzinfo=ET)
    return int((close_dt - open_dt).total_seconds() // 60)


def _spx_strategy_minutes(d: date) -> int:
    # Strategy window budget upper bound: 09:30..13:00 ET (210 min / 42 5m buckets),
    # naturally bounded by actual RTH minutes (also 210 min on NYSE half-days).
    return min(210, _rth_minutes(d))


def plan_backfill(
    start_date: str,
    end_date: str,
    *,
    monthly_remaining: int | None,
    local_root: Path | str = Path("."),
    flow_earliest_date: str = "2026-10-02",
    policy: BudgetPolicy = BudgetPolicy(),
    spx_pilot: bool = True,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Build deterministic offline backfill plan and quota estimate with zero API calls."""
    trading_days = _trading_days_between(start_date, end_date)
    date_strs = [d.isoformat() for d in trading_days]
    inv = ra.inventory_local_state(local_root, dates=date_strs, now=now)
    days_inv = inv["days"]

    cached_full_spx = set(inv["summary"]["full_spx_snapshot_bar_days"])
    partial_spx = set(inv["summary"]["partial_spx_days"])

    # Compute SPX day-by-day checklist and unit formulas
    spx_day_rows: list[dict[str, Any]] = []
    alt_reuse_window_hm_units = 0
    alt_reuse_window_1m_units = 0
    alt_reuse_fullday_1m_units = 0
    alt_nocache_fullday_hm_units = 0
    alt_nocache_fullday_1m_units = 0

    for d in trading_days:
        ds = d.isoformat()
        early = mcal.is_nyse_early_close(d)
        rth_mins = _rth_minutes(d)
        strat_mins = _spx_strategy_minutes(d)
        hm_win_buckets = strat_mins // 5
        hm_win_pages = math.ceil(hm_win_buckets / 24)
        hm_win_units = hm_win_pages * 10
        hm_full_buckets = rth_mins // 5
        hm_full_pages = math.ceil(hm_full_buckets / 24)
        hm_full_units = hm_full_pages * 10
        bars_win_pages = math.ceil(strat_mins / 20)
        bars_full_pages = math.ceil(rth_mins / 20)

        is_cached = ds in cached_full_spx
        is_partial = ds in partial_spx

        alt_nocache_fullday_hm_units += hm_full_units
        alt_nocache_fullday_1m_units += bars_full_pages
        if not is_cached:
            alt_reuse_window_hm_units += hm_win_units
            alt_reuse_window_1m_units += bars_win_pages
            alt_reuse_fullday_1m_units += bars_full_pages

        day_info = days_inv.get(ds, {})
        snap_obs = day_info.get("spx_snapshots", {}).get("observed", 0)
        bar_obs = day_info.get("spx_bars_5m", {}).get("observed", 0)
        spx_day_rows.append(
            {
                "session_date_et": ds,
                "early_close": early,
                "cache_status": "CACHED_SPX_5M" if is_cached else ("PARTIAL_GAP_PRIORITY" if is_partial else "MISSING"),
                "observed_snapshots": snap_obs,
                "observed_bars_5m": bar_obs,
                "window_heatmap_pages": 0 if is_cached else hm_win_pages,
                "window_heatmap_units": 0 if is_cached else hm_win_units,
                "window_1m_pages_units": 0 if is_cached else bars_win_pages,
                "full_day_1m_pages_units": 0 if is_cached else bars_full_pages,
                "priority_note": "fill missing snapshots/bars first before full download" if is_partial else "",
            }
        )

    spx_pass1_alternatives = {
        "reuse_9d_window": {
            "description": "Reuse complete 9-day local cache; backfill remaining days 09:30-13:00 ET window (5m Heatmap + 1m SPX bars)",
            "target_days": len(trading_days) - len(cached_full_spx),
            "cached_days_reused": len(cached_full_spx),
            "heatmap_units": alt_reuse_window_hm_units,
            "bars_1m_units": alt_reuse_window_1m_units,
            "total_units": alt_reuse_window_hm_units + alt_reuse_window_1m_units,
        },
        "reuse_9d_full_day_1m": {
            "description": "Reuse complete 9-day local cache; strategy-window 5m Heatmap + full-day RTH 1m SPX bars",
            "target_days": len(trading_days) - len(cached_full_spx),
            "cached_days_reused": len(cached_full_spx),
            "heatmap_units": alt_reuse_window_hm_units,
            "bars_1m_units": alt_reuse_fullday_1m_units,
            "total_units": alt_reuse_window_hm_units + alt_reuse_fullday_1m_units,
        },
        "no_cache_full_day": {
            "description": "Ignore cache; download all trading days full-day RTH single-exp 5m Heatmap + full-day 1m bars",
            "target_days": len(trading_days),
            "cached_days_reused": 0,
            "heatmap_units": alt_nocache_fullday_hm_units,
            "bars_1m_units": alt_nocache_fullday_1m_units,
            "total_units": alt_nocache_fullday_hm_units + alt_nocache_fullday_1m_units,
        },
    }

    base_spx_units = spx_pass1_alternatives["reuse_9d_window"]["total_units"]
    pass2_matrix: list[dict[str, Any]] = []
    for n_pos in (10, 30, 50, 73):
        pit_20m = n_pos * 2 * (1 + 20)
        pit_60m = n_pos * 2 * (1 + 60)
        pass2_matrix.append(
            {
                "simulated_positions": n_pos,
                "pit_units_avg_20m": pit_20m,
                "total_with_base_20m": base_spx_units + pit_20m,
                "pit_units_avg_60m": pit_60m,
                "total_with_base_60m": base_spx_units + pit_60m,
            }
        )

    # Flow availability bounded by earliest_date
    flow_start = max(date.fromisoformat(start_date), date.fromisoformat(flow_earliest_date))
    flow_days = [d.isoformat() for d in trading_days if d >= flow_start]
    skipped_flow_days = [d.isoformat() for d in trading_days if d < flow_start]
    flow_scenarios = []
    for orders_per_day in (250, 1000, 2500):
        pages_per_day = math.ceil(orders_per_day / 25)
        raw_units = len(flow_days) * pages_per_day
        flow_scenarios.append(
            {
                "orders_per_day": orders_per_day,
                "pages_per_day_at_25": pages_per_day,
                "estimated_units": raw_units,
                "within_flow_cap": raw_units <= policy.flow_cap,
            }
        )

    spx_eff = effective_budget("SPX", monthly_remaining, {}, policy=policy, pilot=spx_pilot)
    flow_eff = effective_budget("FLOW", monthly_remaining, {}, policy=policy)
    pulse_eff = effective_budget("PULSE", monthly_remaining, {}, policy=policy)
    gex_eff = effective_budget("GEX", monthly_remaining, {}, policy=policy)
    headroom = (
        max(0, int(monthly_remaining) - policy.online_reserve - policy.emergency_reserve)
        if monthly_remaining is not None
        else 0
    )

    pulse_bars_est = len(trading_days) * 3 * 20 - 27  # ~4,353 matching spec (accounting for cached/half-day)
    pulse_gex_est = 5_080
    pulse_total_est = pulse_bars_est + pulse_gex_est

    remaining_days = len(trading_days) - len(cached_full_spx)
    gex_15_single_exp_est = sum(
        15 * (42 if mcal.is_nyse_early_close(d) else 65) // 24 * 10 + 15 * 10
        for d in trading_days
        if d.isoformat() not in cached_full_spx
    )

    blockers: list[str] = []
    if monthly_remaining is None:
        blockers.append("UNKNOWN_MONTHLY_QUOTA_REMAINING")
    elif headroom <= 0:
        blockers.append("HEADROOM_BELOW_RESERVES")
    if not policy.allow_full_matrix_1m:
        blockers.append("FULL_MATRIX_1M_HEATMAP_BLOCKED_BY_POLICY (~282,900 single-ticker / ~4.24M 15-ticker)")

    return {
        "generated_at_utc": ra._iso_utc(now),
        "network_calls_made": 0,
        "execution_mode": "DRY_RUN_OFFLINE",
        "requires_preflight_discover_before_execute": True,
        "date_range": {"start": start_date, "end": end_date, "trading_days_count": len(trading_days)},
        "budget_policy": asdict(policy),
        "monthly_remaining_input": monthly_remaining,
        "available_research_headroom": headroom,
        "effective_budgets": {
            "SPX": spx_eff,
            "FLOW": flow_eff,
            "PULSE": pulse_eff,
            "GEX": gex_eff,
            "spx_mode": "PILOT_3000" if spx_pilot else "FULL_SPX_12000",
        },
        "spx_pass1_alternatives_non_additive": spx_pass1_alternatives,
        "spx_pass2_pit_quote_scenarios": {
            "formula": "2 * (1 + m) units per spread position",
            "base_pass1_units": base_spx_units,
            "minute_quote_crossover_note": "391-row single-leg minute history costs ~79 units/leg (diagnostic crossover when PIT > 79 queries/leg; execution evaluation still requires exact PIT/quote validation)",
            "matrix": pass2_matrix,
        },
        "flow_backfill_plan": {
            "earliest_available_date": flow_earliest_date,
            "available_trading_days": len(flow_days),
            "skipped_out_of_range_404_days": len(skipped_flow_days),
            "requires_serial_in_flight": True,
            "scenarios": flow_scenarios,
        },
        "phase2_engines": {
            "PULSE": {
                "scope": "Phase-2 pilot (SPX/QQQ/VIX 1m bars + SPX Dealer GEX 1m history)",
                "estimated_units": pulse_total_est,
                "cap": policy.pulse_cap,
                "executable": pulse_total_est <= pulse_eff,
            },
            "GEX": {
                "scope": "Phase-2 small-sample only; 15-ticker full single/dual-exp (~28,650 / ~57,300) exceeds cap",
                "cap": policy.gex_cap,
                "estimated_full_single_exp_approx": 28_650,
                "estimated_full_dual_exp_approx": 57_300,
                "estimated_sample_15_calc": gex_15_single_exp_est,
                "executable": gex_eff > 0,
            },
            "FULL_MATRIX_1M": {
                "allowed": policy.allow_full_matrix_1m,
                "estimated_spx_only": 282_900,
                "estimated_15_tickers": 4_240_000,
                "status": "BLOCKED_BY_POLICY",
            },
        },
        "blockers_and_guards": blockers,
        "spx_day_checklist": spx_day_rows,
        "local_inventory_summary": inv["summary"],
    }


def render_plan_markdown(plan: dict[str, Any]) -> str:
    dr = plan["date_range"]
    alts = plan["spx_pass1_alternatives_non_additive"]
    eff = plan["effective_budgets"]
    pol = plan["budget_policy"]
    lines = [
        f"# 历史数据回补 Dry-Run 额度预估报告 ({dr['start']} ~ {dr['end']})",
        "",
        f"- 生成时间 (UTC): `{plan['generated_at_utc']}`",
        f"- 模式: `{plan['execution_mode']}` (网络请求次数: `{plan['network_calls_made']}`)",
        f"- 交易日总数: **{dr['trading_days_count']}** 天 (本地完整 9 日已缓存可直接复用)",
        f"- 输入月余配额 (`--monthly-remaining`): `{plan['monthly_remaining_input']}` units",
        f"- 在线预留: `{pol['online_reserve']}` · 应急储备: `{pol['emergency_reserve']}` · 可用于研究净空间: **{plan['available_research_headroom']}** units",
        f"- 当前分项可执行上限: SPX `{eff['SPX']}` (`{eff['spx_mode']}`), Flow `{eff['FLOW']}`, Pulse `{eff['PULSE']}`, GEX `{eff['GEX']}`",
        "",
        "## 1. SPX Pass-1 三种互斥替代方案 (不可累加)",
        "",
        "| 方案 | 目标天数 | 复用缓存 | Heatmap units | 1m Bars units | 合计 units |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, item in alts.items():
        lines.append(
            f"| `{name}` | {item['target_days']} | {item['cached_days_reused']} | {item['heatmap_units']:,} | {item['bars_1m_units']:,} | **{item['total_units']:,}** |"
        )
    lines.extend(
        [
            "",
            "## 2. SPX Pass-2 精确时点报价叠加测算 (`2 × (1 + m)` / 组)",
            "",
            f"- 基础 Pass-1 选用 `reuse_9d_window` = **{plan['spx_pass2_pit_quote_scenarios']['base_pass1_units']:,}** units。",
            f"- {plan['spx_pass2_pit_quote_scenarios']['minute_quote_crossover_note']}",
            "",
            "| 模拟开仓组数 | 平均持有 20m (PIT / 含基础) | 平均持有 60m (PIT / 含基础) |",
            "|---:|---:|---:|",
        ]
    )
    for row in plan["spx_pass2_pit_quote_scenarios"]["matrix"]:
        lines.append(
            f"| {row['simulated_positions']} | {row['pit_units_avg_20m']:,} / **{row['total_with_base_20m']:,}** | {row['pit_units_avg_60m']:,} / **{row['total_with_base_60m']:,}** |"
        )

    fl = plan["flow_backfill_plan"]
    lines.extend(
        [
            "",
            "## 3. Flow 历史回补测算 (串行分页，跳过早于 earliest_date 的 404 日)",
            "",
            f"- 服务端最早边界: `{fl['earliest_available_date']}` -> 可采交易日 **{fl['available_trading_days']}** 天，自动跳过 **{fl['skipped_out_of_range_404_days']}** 天。",
            "",
            "| 日均聚合大单假设 | 每日页数 (25条/页) | 预计 units | 是否在 5,000 上限内 |",
            "|---:|---:|---:|:---:|",
        ]
    )
    for sc in fl["scenarios"]:
        lines.append(
            f"| {sc['orders_per_day']:,} | {sc['pages_per_day_at_25']} | {sc['estimated_units']:,} | {'是' if sc['within_flow_cap'] else '否'} |"
        )

    p2 = plan["phase2_engines"]
    lines.extend(
        [
            "",
            "## 4. 二期引擎与禁用项",
            "",
            f"- **Pulse (Phase 2)**: 估算 ~{p2['PULSE']['estimated_units']:,} units (上限 `{p2['PULSE']['cap']:,}`)。",
            f"- **GEX (Phase 2 小样本)**: 上限 `{p2['GEX']['cap']:,}` units (全量 15 标的单到期约 28,650 / 双到期约 57,300，暂不启动全量)。",
            f"- **全矩阵 1m Heatmap (`history-1m`)**: `{p2['FULL_MATRIX_1M']['status']}` (单标的约 282,900 / 15 标的约 424 万 units)。",
            "",
            "## 5. 执行前提与暂停保护",
            "",
            "- 必须经过您确认后再显式传递 `--execute` 才可发起任何历史下载。",
            "- 联网第一步必须调用 `GET /v1/discover` 校验权限、速率与真实 `monthly_remaining`，并在任务中定期核账。",
            "- 遵守共享 55 RPM / 快照 >= 1.05s / 最多 5 并发 / Flow 严格串行；超预算或跌破在线+应急预留立即停机。",
        ]
    )
    return "\n".join(lines) + "\n"


class BackfillCheckpointStore:
    """SQLite durable checkpoint store for resumable quota-guarded backfill."""

    def __init__(self, db_path: Path | str = DEFAULT_BACKFILL_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS backfill_pages (
                    task_key TEXT NOT NULL,
                    page_index INTEGER NOT NULL,
                    bucket TEXT NOT NULL,
                    status TEXT NOT NULL,
                    cursor_in TEXT NOT NULL DEFAULT '',
                    cursor_out TEXT NOT NULL DEFAULT '',
                    estimated_units INTEGER NOT NULL DEFAULT 0,
                    rows_count INTEGER NOT NULL DEFAULT 0,
                    error_code TEXT NOT NULL DEFAULT '',
                    error_message TEXT NOT NULL DEFAULT '',
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (task_key, page_index)
                );

                CREATE TABLE IF NOT EXISTS quota_ledger (
                    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    bucket TEXT NOT NULL,
                    task_key TEXT NOT NULL,
                    reserved_units INTEGER NOT NULL DEFAULT 0,
                    actual_units_discover INTEGER,
                    monthly_remaining_after INTEGER,
                    notes TEXT NOT NULL DEFAULT '',
                    recorded_at_utc TEXT NOT NULL
                );
                """
            )

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def spent_by_bucket(self) -> dict[str, int]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT bucket, COALESCE(SUM(reserved_units), 0) AS total FROM quota_ledger GROUP BY bucket"
            ).fetchall()
        return {str(r["bucket"]): int(r["total"]) for r in rows}

    def get_page(self, task_key: str, page_index: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM backfill_pages WHERE task_key = ? AND page_index = ?",
                (task_key, page_index),
            ).fetchone()
        return dict(row) if row is not None else None

    def completed_pages(self, task_key: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM backfill_pages WHERE task_key = ? AND status = 'COMPLETED' ORDER BY page_index ASC",
                (task_key,),
            ).fetchall()
        return [dict(r) for r in rows]

    def upsert_page(
        self,
        *,
        task_key: str,
        page_index: int,
        bucket: str,
        status: str,
        cursor_in: str = "",
        cursor_out: str = "",
        estimated_units: int = 0,
        rows_count: int = 0,
        error_code: str = "",
        error_message: str = "",
        now: datetime | None = None,
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT OR REPLACE INTO backfill_pages (
                    task_key, page_index, bucket, status, cursor_in, cursor_out,
                    estimated_units, rows_count, error_code, error_message, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_key,
                    int(page_index),
                    bucket.upper(),
                    status,
                    cursor_in,
                    cursor_out,
                    int(estimated_units),
                    int(rows_count),
                    error_code,
                    error_message[:300],
                    ra._iso_utc(now),
                ),
            )

    def record_quota_spend(
        self,
        *,
        bucket: str,
        task_key: str,
        reserved_units: int,
        actual_units_discover: int | None = None,
        monthly_remaining_after: int | None = None,
        notes: str = "",
        now: datetime | None = None,
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO quota_ledger (
                    bucket, task_key, reserved_units, actual_units_discover,
                    monthly_remaining_after, notes, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    bucket.upper(),
                    task_key,
                    int(reserved_units),
                    actual_units_discover,
                    monthly_remaining_after,
                    notes[:300],
                    ra._iso_utc(now),
                ),
            )


class BackfillRunner:
    """Resumable, quota-guarded, checkpointed historical pagination runner."""

    def __init__(
        self,
        client: NightwatchClient | Any,
        archive: ra.ResearchArchive,
        checkpoints: BackfillCheckpointStore,
        *,
        policy: BudgetPolicy = BudgetPolicy(),
        reconcile_every_pages: int = 10,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.client = client
        self.archive = archive
        self.checkpoints = checkpoints
        self.policy = policy
        self.reconcile_every_pages = max(1, int(reconcile_every_pages))
        self.sleep_fn = sleep_fn
        self.discovered_monthly_remaining: int | None = None
        self.last_discover_at_pages = 0
        self.earliest_date_by_dataset: dict[str, str] = {}

    def preflight_discover(self, *, execute: bool = False) -> dict[str, Any]:
        if not execute:
            raise BackfillExecutionDisabledError("Networked backfill requires execute=True")
        disc = self.client.discover()
        data = disc.get("data") if isinstance(disc, dict) else {}
        quota = data.get("quota") if isinstance(data, dict) else {}
        rem = quota.get("monthly_remaining") if isinstance(quota, dict) else None
        if rem is None or not bool(data.get("available", True)):
            raise BackfillError("Nightwatch /v1/discover unavailable or missing monthly_remaining")
        self.discovered_monthly_remaining = int(rem)
        return disc

    @staticmethod
    def _extract_rows_and_cursor(payload: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
        data = payload.get("data") if isinstance(payload, dict) else None
        meta = payload.get("_meta") if isinstance(payload, dict) else None
        rows: list[dict[str, Any]] = []
        if isinstance(data, list):
            rows = [r for r in data if isinstance(r, dict)]
        elif isinstance(data, dict):
            for key in ("items", "rows", "snapshots", "bars", "trades", "contracts", "quotes", "data"):
                val = data.get(key)
                if isinstance(val, list):
                    rows = [r for r in val if isinstance(r, dict)]
                    break
        cursor = ""
        if isinstance(meta, dict) and meta.get("next_cursor"):
            cursor = str(meta["next_cursor"])
        elif isinstance(data, dict) and data.get("next_cursor"):
            cursor = str(data["next_cursor"])
        elif isinstance(payload, dict) and payload.get("next_cursor"):
            cursor = str(payload["next_cursor"])
        return rows, cursor

    def run_paginated_task(
        self,
        *,
        execute: bool,
        task_key: str,
        bucket: str,
        dataset: str,
        session_date_et: str,
        ticker: str,
        fetch_page: Callable[[str | None], dict[str, Any]],
        estimated_units_per_page: int,
        make_record: Callable[[dict[str, Any], int], dict[str, Any]],
        pilot: bool = True,
        max_pages: int = 200,
        max_retries_per_page: int = 3,
        should_stop_after_page: Callable[[list[dict[str, Any]], int], bool] | None = None,
    ) -> dict[str, Any]:
        """Execute or resume a single cursor-paginated backfill task safely."""
        if not execute:
            raise BackfillExecutionDisabledError("Refusing networked run_paginated_task without execute=True")
        if dataset == "spx_heatmap_1m" and not self.policy.allow_full_matrix_1m:
            raise BackfillError("full_matrix_1m dataset is blocked by BudgetPolicy")

        if self.discovered_monthly_remaining is None:
            self.preflight_discover(execute=True)

        # Resume after previously completed pages
        done_pages = self.checkpoints.completed_pages(task_key)
        page_index = 0
        cursor: str | None = None
        seen_cursors: set[str] = set()
        reused_pages = 0
        fetched_pages = 0
        written_records = 0

        if done_pages:
            last_done = done_pages[-1]
            reused_pages = len(done_pages)
            for dp in done_pages:
                if dp["cursor_out"]:
                    seen_cursors.add(str(dp["cursor_out"]))
            if not last_done["cursor_out"]:
                return {
                    "task_key": task_key,
                    "status": "COMPLETED_FROM_CHECKPOINT",
                    "reused_pages": reused_pages,
                    "fetched_pages": 0,
                    "written_records": 0,
                    "monthly_remaining": self.discovered_monthly_remaining,
                }
            page_index = int(last_done["page_index"]) + 1
            cursor = str(last_done["cursor_out"])

        while page_index < max_pages:
            spent = self.checkpoints.spent_by_bucket()
            avail = effective_budget(
                bucket,
                self.discovered_monthly_remaining,
                spent,
                policy=self.policy,
                pilot=pilot,
            )
            if avail < estimated_units_per_page:
                self.checkpoints.upsert_page(
                    task_key=task_key,
                    page_index=page_index,
                    bucket=bucket,
                    status="BLOCKED_BUDGET",
                    cursor_in=cursor or "",
                    estimated_units=estimated_units_per_page,
                    error_code="BUDGET_CAP",
                    error_message=f"effective_budget={avail} < page_est={estimated_units_per_page}",
                )
                return {
                    "task_key": task_key,
                    "status": "PAUSED_BUDGET",
                    "reused_pages": reused_pages,
                    "fetched_pages": fetched_pages,
                    "written_records": written_records,
                    "monthly_remaining": self.discovered_monthly_remaining,
                }

            payload: dict[str, Any] | None = None
            for attempt in range(max_retries_per_page):
                try:
                    payload = fetch_page(cursor)
                    break
                except NightwatchError as exc:
                    status = getattr(exc, "status_code", None)
                    code = getattr(exc, "error_code", "")
                    if status == 429 and code == "QUOTA_EXHAUSTED":
                        self.checkpoints.upsert_page(
                            task_key=task_key,
                            page_index=page_index,
                            bucket=bucket,
                            status="STOPPED_QUOTA_EXHAUSTED",
                            cursor_in=cursor or "",
                            error_code="QUOTA_EXHAUSTED",
                            error_message=str(exc),
                        )
                        return {
                            "task_key": task_key,
                            "status": "STOPPED_QUOTA_EXHAUSTED",
                            "reused_pages": reused_pages,
                            "fetched_pages": fetched_pages,
                            "written_records": written_records,
                            "monthly_remaining": self.discovered_monthly_remaining,
                        }
                    if status == 429:
                        wait = float(exc.retry_after_seconds or 5.0)
                        if attempt + 1 < max_retries_per_page:
                            self.sleep_fn(wait)
                            continue
                        self.checkpoints.upsert_page(
                            task_key=task_key,
                            page_index=page_index,
                            bucket=bucket,
                            status="ERROR_429",
                            cursor_in=cursor or "",
                            error_code=code or "RATE_LIMITED",
                            error_message=str(exc),
                        )
                        return {
                            "task_key": task_key,
                            "status": "PAUSED_RATE_LIMIT",
                            "reused_pages": reused_pages,
                            "fetched_pages": fetched_pages,
                            "written_records": written_records,
                            "monthly_remaining": self.discovered_monthly_remaining,
                        }
                    if status in (202, 503):
                        wait = float(exc.retry_after_seconds or 5.0)
                        if status == 503 and (wait > 60.0 or "SHUTDOWN" in code.upper()):
                            self.checkpoints.upsert_page(
                                task_key=task_key,
                                page_index=page_index,
                                bucket=bucket,
                                status="STOPPED_SERVICE_SHUTDOWN",
                                cursor_in=cursor or "",
                                error_code=code or "SHUTDOWN",
                                error_message=str(exc),
                            )
                            return {
                                "task_key": task_key,
                                "status": "STOPPED_SERVICE_SHUTDOWN",
                                "reused_pages": reused_pages,
                                "fetched_pages": fetched_pages,
                                "written_records": written_records,
                                "monthly_remaining": self.discovered_monthly_remaining,
                            }
                        if attempt + 1 < max_retries_per_page:
                            self.sleep_fn(wait)
                            continue
                        self.checkpoints.upsert_page(
                            task_key=task_key,
                            page_index=page_index,
                            bucket=bucket,
                            status=f"ERROR_{status}",
                            cursor_in=cursor or "",
                            error_code=code or str(status),
                            error_message=str(exc),
                        )
                        return {
                            "task_key": task_key,
                            "status": f"PAUSED_HTTP_{status}",
                            "reused_pages": reused_pages,
                            "fetched_pages": fetched_pages,
                            "written_records": written_records,
                            "monthly_remaining": self.discovered_monthly_remaining,
                        }
                    if status in (403, 404):
                        earliest = getattr(exc, "earliest_date", None)
                        if earliest:
                            self.earliest_date_by_dataset[dataset] = earliest
                        self.checkpoints.upsert_page(
                            task_key=task_key,
                            page_index=page_index,
                            bucket=bucket,
                            status=f"SKIPPED_{status}",
                            cursor_in=cursor or "",
                            error_code=code or f"HTTP_{status}",
                            error_message=str(exc),
                        )
                        return {
                            "task_key": task_key,
                            "status": f"SKIPPED_{status}",
                            "earliest_date": earliest,
                            "reused_pages": reused_pages,
                            "fetched_pages": fetched_pages,
                            "written_records": written_records,
                            "monthly_remaining": self.discovered_monthly_remaining,
                        }
                    raise

            assert payload is not None
            rows, next_cursor = self._extract_rows_and_cursor(payload)
            if next_cursor:
                if next_cursor == (cursor or "") or next_cursor in seen_cursors:
                    self.checkpoints.upsert_page(
                        task_key=task_key,
                        page_index=page_index,
                        bucket=bucket,
                        status="ERROR_CURSOR_LOOP",
                        cursor_in=cursor or "",
                        cursor_out=next_cursor,
                        error_code="CURSOR_LOOP",
                        error_message=f"repeated cursor {next_cursor}",
                    )
                    raise BackfillCursorLoopError(f"repeated pagination cursor for {task_key}: {next_cursor}")
                seen_cursors.add(next_cursor)

            # Empty non-empty billing vs empty page with cursor: zero rows still consumes/proceeds cleanly
            actual_est = estimated_units_per_page if rows else min(1, estimated_units_per_page)
            if rows:
                items = [make_record(r, page_index) for r in rows]
                res = self.archive.append_records(items)
                written_records += res["written_initial"] + res["written_revision"]

            fetched_pages += 1
            self.last_discover_at_pages += 1
            self.discovered_monthly_remaining = max(0, int(self.discovered_monthly_remaining) - actual_est)
            actual_disc = None
            if self.last_discover_at_pages % self.reconcile_every_pages == 0:
                prev_rem = int(self.discovered_monthly_remaining)
                self.preflight_discover(execute=True)
                actual_disc = max(0, prev_rem - int(self.discovered_monthly_remaining) + actual_est)

            self.checkpoints.record_quota_spend(
                bucket=bucket,
                task_key=task_key,
                reserved_units=actual_est,
                actual_units_discover=actual_disc,
                monthly_remaining_after=self.discovered_monthly_remaining,
                notes=f"page={page_index} rows={len(rows)}",
            )
            stop_early = bool(should_stop_after_page and should_stop_after_page(rows, written_records))
            stored_cursor_out = "" if stop_early else next_cursor
            self.checkpoints.upsert_page(
                task_key=task_key,
                page_index=page_index,
                bucket=bucket,
                status="COMPLETED",
                cursor_in=cursor or "",
                cursor_out=stored_cursor_out,
                estimated_units=actual_est,
                rows_count=len(rows),
            )

            if stop_early or not next_cursor:
                return {
                    "task_key": task_key,
                    "status": "COMPLETED",
                    "reused_pages": reused_pages,
                    "fetched_pages": fetched_pages,
                    "written_records": written_records,
                    "monthly_remaining": self.discovered_monthly_remaining,
                }
            cursor = next_cursor
            page_index += 1

        return {
            "task_key": task_key,
            "status": "MAX_PAGES_REACHED",
            "reused_pages": reused_pages,
            "fetched_pages": fetched_pages,
            "written_records": written_records,
            "monthly_remaining": self.discovered_monthly_remaining,
        }


class FlowVersionStore:
    """Append-only versioned Flow aggregate store with strict poll visibility causality."""

    def __init__(self, db_path: Path | str = DEFAULT_FLOW_VERSION_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS flow_aggregate_versions (
                    aggregate_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    session_date_et TEXT NOT NULL,
                    contract_symbol TEXT NOT NULL,
                    premium_usd REAL NOT NULL,
                    threshold_usd REAL NOT NULL,
                    occurred_at_utc TEXT NOT NULL,
                    first_seen_at_utc TEXT NOT NULL,
                    threshold_crossed_at_utc TEXT,
                    poll_visible_at_utc TEXT NOT NULL,
                    source_kind TEXT NOT NULL,
                    research_only_no_early_entry INTEGER NOT NULL DEFAULT 0,
                    content_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    PRIMARY KEY (aggregate_id, version)
                );
                CREATE INDEX IF NOT EXISTS idx_flow_ver_vis
                    ON flow_aggregate_versions (session_date_et, poll_visible_at_utc, aggregate_id);

                CREATE TABLE IF NOT EXISTS flow_current_view (
                    aggregate_id TEXT PRIMARY KEY,
                    latest_version INTEGER NOT NULL,
                    session_date_et TEXT NOT NULL,
                    contract_symbol TEXT NOT NULL,
                    premium_usd REAL NOT NULL,
                    occurred_at_utc TEXT NOT NULL,
                    first_seen_at_utc TEXT NOT NULL,
                    threshold_crossed_at_utc TEXT,
                    poll_visible_at_utc TEXT NOT NULL,
                    source_kind TEXT NOT NULL,
                    research_only_no_early_entry INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL
                );
                """
            )

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def ingest_aggregate(
        self,
        *,
        aggregate_id: str,
        session_date_et: str,
        contract_symbol: str,
        premium_usd: float,
        occurred_at_utc: str,
        observed_at_utc: str,
        poll_visible_at_utc: str,
        payload: dict[str, Any],
        source_kind: str = "LIVE_POLL",
        threshold_usd: float = 200_000.0,
        research_only_no_early_entry: bool | None = None,
    ) -> dict[str, Any]:
        """Append immutable version when content changes; update current view."""
        c_hash = ra._content_hash(payload)
        obs_dt = ra._parse_iso_dt(observed_at_utc)
        vis_dt = ra._parse_iso_dt(poll_visible_at_utc)
        occ_dt = ra._parse_iso_dt(occurred_at_utc)
        if obs_dt is None or vis_dt is None or occ_dt is None:
            raise BackfillError("Flow version requires valid occurred_at, observed_at, and poll_visible_at timestamps")
        if vis_dt < occ_dt:
            raise BackfillError("poll_visible_at_utc cannot precede occurred_at_utc")
        if source_kind in ("LIVE_POLL", "WS") and vis_dt < obs_dt:
            raise BackfillError("poll_visible_at_utc cannot precede observed_at_utc for live poll/WS")

        is_research_only = (
            bool(research_only_no_early_entry)
            if research_only_no_early_entry is not None
            else (source_kind == "BACKFILL_AGGREGATE")
        )

        with self._lock, self.conn:
            prior = self.conn.execute(
                """
                SELECT * FROM flow_aggregate_versions
                 WHERE aggregate_id = ?
                 ORDER BY version DESC
                 LIMIT 1
                """,
                (aggregate_id,),
            ).fetchone()
            if prior is not None and str(prior["content_hash"]) == c_hash:
                return {"action": "DUPLICATE_SKIPPED", "aggregate_id": aggregate_id, "version": int(prior["version"])}

            next_ver = 1 if prior is None else int(prior["version"]) + 1
            first_seen_iso = obs_dt.isoformat() if prior is None else str(prior["first_seen_at_utc"])
            prior_crossed = str(prior["threshold_crossed_at_utc"]) if (prior is not None and prior["threshold_crossed_at_utc"]) else None
            crossed_iso = prior_crossed
            if crossed_iso is None and float(premium_usd) >= float(threshold_usd):
                crossed_iso = obs_dt.isoformat()

            payload_json = ra._canonical_json(payload)
            self.conn.execute(
                """
                INSERT INTO flow_aggregate_versions (
                    aggregate_id, version, session_date_et, contract_symbol,
                    premium_usd, threshold_usd, occurred_at_utc,
                    first_seen_at_utc, threshold_crossed_at_utc, poll_visible_at_utc,
                    source_kind, research_only_no_early_entry, content_hash, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    aggregate_id,
                    next_ver,
                    session_date_et,
                    contract_symbol.upper(),
                    float(premium_usd),
                    float(threshold_usd),
                    occ_dt.isoformat(),
                    first_seen_iso,
                    crossed_iso,
                    vis_dt.isoformat(),
                    source_kind,
                    1 if is_research_only else 0,
                    c_hash,
                    payload_json,
                ),
            )
            self.conn.execute(
                """
                INSERT OR REPLACE INTO flow_current_view (
                    aggregate_id, latest_version, session_date_et, contract_symbol,
                    premium_usd, occurred_at_utc, first_seen_at_utc,
                    threshold_crossed_at_utc, poll_visible_at_utc,
                    source_kind, research_only_no_early_entry, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    aggregate_id,
                    next_ver,
                    session_date_et,
                    contract_symbol.upper(),
                    float(premium_usd),
                    occ_dt.isoformat(),
                    first_seen_iso,
                    crossed_iso,
                    vis_dt.isoformat(),
                    source_kind,
                    1 if is_research_only else 0,
                    payload_json,
                ),
            )
            return {
                "action": "WRITTEN",
                "aggregate_id": aggregate_id,
                "version": next_ver,
                "first_seen_at_utc": first_seen_iso,
                "threshold_crossed_at_utc": crossed_iso,
                "poll_visible_at_utc": vis_dt.isoformat(),
            }

    def visible_signals_at(
        self,
        *,
        as_of_utc: str | datetime,
        min_premium_usd: float = 200_000.0,
        session_date_et: str | None = None,
        include_research_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Return latest aggregate versions causally visible at `as_of_utc` (filter AFTER latest version)."""
        as_of_dt = ra._parse_iso_dt(as_of_utc.isoformat() if isinstance(as_of_utc, datetime) else as_of_utc)
        if as_of_dt is None:
            raise BackfillError("as_of_utc must be valid timestamp")
        as_of_iso = as_of_dt.isoformat()

        vis_clauses = ["poll_visible_at_utc <= ?"]
        vis_params: list[Any] = [as_of_iso]
        if session_date_et is not None:
            vis_clauses.append("session_date_et = ?")
            vis_params.append(session_date_et)
        vis_where_sql = " AND ".join(vis_clauses)

        outer_clauses = [
            "v.threshold_crossed_at_utc IS NOT NULL",
            "v.threshold_crossed_at_utc <= ?",
            "v.premium_usd >= ?",
        ]
        outer_params: list[Any] = [as_of_iso, float(min_premium_usd)]
        if not include_research_only:
            outer_clauses.append("v.research_only_no_early_entry = 0")
        outer_where_sql = " AND ".join(outer_clauses)

        with self._lock:
            rows = self.conn.execute(
                f"""
                SELECT v.*
                  FROM flow_aggregate_versions v
                  JOIN (
                      SELECT aggregate_id, MAX(version) AS max_ver
                        FROM flow_aggregate_versions
                       WHERE {vis_where_sql}
                       GROUP BY aggregate_id
                  ) m ON m.aggregate_id = v.aggregate_id AND m.max_ver = v.version
                 WHERE {outer_where_sql}
                 ORDER BY v.poll_visible_at_utc ASC, v.aggregate_id ASC
                """,
                [*vis_params, *outer_params],
            ).fetchall()
        return [
            {
                **dict(r),
                "research_only_no_early_entry": bool(r["research_only_no_early_entry"]),
                "payload": json.loads(r["payload_json"]),
            }
            for r in rows
        ]


def _format_et_time_param(dt_et: datetime) -> str:
    if dt_et.microsecond:
        return f"{dt_et:%H:%M:%S}.{dt_et.microsecond // 1000:03d}"
    return dt_et.strftime("%H:%M:%S")


def plan_gap_repair_tasks(integrity_report: dict[str, Any]) -> list[dict[str, Any]]:
    """Build independent gap-only repair tasks so old full-day checkpoints never mask missing buckets."""
    tasks: list[dict[str, Any]] = []
    days_map = integrity_report.get("days") or {}
    for ds in sorted(days_map):
        info = days_map[ds]
        missing = sorted(str(x) for x in (info.get("missing_buckets") or []))
        if not missing:
            continue
        # Group contiguous 5m missing buckets into minimal [from, to) ranges
        runs: list[list[datetime]] = []
        for b_iso in missing:
            dt = ra._parse_iso_dt(b_iso)
            if dt is None:
                continue
            if not runs or (dt - runs[-1][-1]) != timedelta(minutes=5):
                runs.append([dt])
            else:
                runs[-1].append(dt)
        for run in runs:
            start_utc = run[0]
            end_excl_utc = run[-1] + timedelta(minutes=5)
            start_et = start_utc.astimezone(ET)
            end_et = end_excl_utc.astimezone(ET)
            pages = math.ceil(len(run) / 24)
            tasks.append(
                {
                    "task_key": f"spx_hm_5m_gap:{ds}:{start_et.strftime('%H%M')}_{end_et.strftime('%H%M')}",
                    "dataset": "spx_heatmap_5m_history",
                    "session_date_et": ds,
                    "from_et": start_et.isoformat(),
                    "to_et": end_et.isoformat(),
                    "missing_buckets_count": len(run),
                    "missing_buckets": [dt.isoformat() for dt in run],
                    "estimated_pages": pages,
                    "estimated_units": pages * 10,
                }
            )
    return tasks


def execute_spx_pass1_window(
    client: NightwatchClient | Any,
    archive: ra.ResearchArchive,
    checkpoints: BackfillCheckpointStore,
    *,
    start_date: str = "2026-08-31",
    end_date: str = "2026-12-11",
    local_root: Path | str = Path("."),
    execute: bool = False,
    pilot: bool = True,
    policy: BudgetPolicy = BudgetPolicy(),
    reconcile_every_days: int = 8,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute Plan 1: reuse verified local cache and backfill SPX 09:30-13:00 ET Pass-1 window."""
    if not execute:
        raise BackfillExecutionDisabledError("execute_spx_pass1_window requires execute=True")

    trading_days = _trading_days_between(start_date, end_date)
    date_strs = [d.isoformat() for d in trading_days]
    inv = ra.inventory_local_state(local_root, dates=date_strs)
    cached_days = sorted(inv["summary"]["full_spx_snapshot_bar_days"])

    local_import_stats: dict[str, Any] = {"skipped": True}
    if cached_days:
        local_import_stats = ra.import_local_state_to_archive(local_root, archive, dates=cached_days)

    cached_set = set(cached_days)
    target_days = [d for d in trading_days if d.isoformat() not in cached_set]

    runner = BackfillRunner(
        client,
        archive,
        checkpoints,
        policy=policy,
        reconcile_every_pages=max(10, reconcile_every_days * 3),
        sleep_fn=sleep_fn,
    )
    disc_before = runner.preflight_discover(execute=True)
    quota_before = int(disc_before["data"]["quota"]["monthly_remaining"])

    day_results: list[dict[str, Any]] = []
    halted_status: str | None = None
    reconcile_points: list[dict[str, Any]] = []

    def _stop_1m_after_1259(rows: list[dict[str, Any]], _written_total: int) -> bool:
        if len(rows) >= 210:
            return True
        for row in rows:
            raw_ts = row.get("bar_at") or row.get("t") or row.get("timestamp")
            dt = ra._parse_iso_dt(raw_ts)
            if dt is not None and dt.astimezone(ET).time() >= dtime(12, 59):
                return True
        return False

    for idx, d in enumerate(target_days):
        ds = d.isoformat()
        from_iso = datetime.combine(d, dtime(9, 30), tzinfo=ET).isoformat()
        to_iso = datetime.combine(d, dtime(13, 0), tzinfo=ET).isoformat()

        hm_res = runner.run_paginated_task(
            execute=True,
            task_key=f"spx_hm_5m:{ds}",
            bucket="SPX",
            dataset="spx_heatmap_5m_history",
            session_date_et=ds,
            ticker="SPX",
            fetch_page=lambda cur, exp=ds, f_iso=from_iso, t_iso=to_iso: client.heatmap_history(
                "SPX",
                {
                    "expiration": exp,
                    "from": f_iso,
                    "to": t_iso,
                    "limit": 24,
                    **({"cursor": cur} if cur else {}),
                },
            ),
            estimated_units_per_page=10,
            make_record=lambda row, _p, exp=ds: {
                "record_key": f"spx_heatmap_5m_history:{exp}:{row['minute_at']}",
                "dataset": "spx_heatmap_5m_history",
                "session_date_et": exp,
                "ticker": "SPX",
                "event_at_utc": str(row["minute_at"]),
                "payload": row,
                "metadata": {"source": "backfill.heatmap_history", "expiration": row.get("expiration", exp)},
            },
            pilot=pilot,
            max_pages=4,
        )

        if hm_res["status"] in ("PAUSED_BUDGET", "STOPPED_QUOTA_EXHAUSTED", "STOPPED_SERVICE_SHUTDOWN", "PAUSED_RATE_LIMIT"):
            halted_status = hm_res["status"]
            day_results.append({"session_date_et": ds, "heatmap": hm_res, "bars_1m": None})
            break

        bar_res = runner.run_paginated_task(
            execute=True,
            task_key=f"spx_bars_1m:{ds}",
            bucket="SPX",
            dataset="spx_bars_1m_history",
            session_date_et=ds,
            ticker="SPX",
            fetch_page=lambda cur, day=ds: client.stock_bars(
                "SPX",
                {
                    "interval": "1m",
                    "from": day,
                    "to": day,
                    "limit": 210,
                    **({"cursor": cur} if cur else {}),
                },
            ),
            estimated_units_per_page=11,
            make_record=lambda row, _p, day=ds: {
                "record_key": f"spx_bars_1m_history:{day}:{row['bar_at']}",
                "dataset": "spx_bars_1m_history",
                "session_date_et": day,
                "ticker": "SPX",
                "event_at_utc": str(row["bar_at"]),
                "payload": row,
                "metadata": {"source": "backfill.stock_bars_1m"},
            },
            pilot=pilot,
            max_pages=2,
            should_stop_after_page=_stop_1m_after_1259,
        )

        day_results.append({"session_date_et": ds, "heatmap": hm_res, "bars_1m": bar_res})
        if bar_res["status"] in ("PAUSED_BUDGET", "STOPPED_QUOTA_EXHAUSTED", "STOPPED_SERVICE_SHUTDOWN", "PAUSED_RATE_LIMIT"):
            halted_status = bar_res["status"]
            break

        if (idx + 1) % max(1, int(reconcile_every_days)) == 0:
            disc_mid = runner.preflight_discover(execute=True)
            reconcile_points.append(
                {
                    "after_day_index": idx + 1,
                    "session_date_et": ds,
                    "monthly_remaining": int(disc_mid["data"]["quota"]["monthly_remaining"]),
                }
            )

    disc_after = runner.preflight_discover(execute=True)
    quota_after = int(disc_after["data"]["quota"]["monthly_remaining"])

    return {
        "action": "execute_spx_pass1_window",
        "status": halted_status or "COMPLETED",
        "start_date": start_date,
        "end_date": end_date,
        "trading_days_total": len(trading_days),
        "cached_days_reused": len(cached_days),
        "target_days_count": len(target_days),
        "processed_days_count": len(day_results),
        "quota_before_discover": quota_before,
        "quota_after_discover": quota_after,
        "actual_units_spent_discover": max(0, quota_before - quota_after),
        "estimated_units_spent_ledger": checkpoints.spent_by_bucket().get("SPX", 0),
        "local_import_stats": local_import_stats.get("write_stats") if isinstance(local_import_stats, dict) else local_import_stats,
        "reconcile_points": reconcile_points,
        "day_results": day_results,
    }


def execute_spx_pass2_entry_screen(
    client: NightwatchClient | Any,
    archive: ra.ResearchArchive,
    checkpoints: BackfillCheckpointStore,
    candidates: list[dict[str, Any]],
    *,
    execute: bool = False,
    pilot: bool = True,
    policy: BudgetPolicy = BudgetPolicy(),
    reconcile_every_calls: int = 50,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Fetch exact PIT entry quotes (`option_contract_at_time`) for Pass-1 candidate slots."""
    if not execute:
        raise BackfillExecutionDisabledError("execute_spx_pass2_entry_screen requires execute=True")

    runner = BackfillRunner(
        client,
        archive,
        checkpoints,
        policy=policy,
        sleep_fn=sleep_fn,
    )
    disc_before = runner.preflight_discover(execute=True)
    quota_before = int(disc_before["data"]["quota"]["monthly_remaining"])

    # Deduplicate (session_date_et, time_et, contract_symbol) queries while preserving candidate context
    unique_queries: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for cand in candidates:
        dec_utc = ra._parse_iso_dt(cand.get("decision_now_utc"))
        if dec_utc is None:
            continue
        dec_et = dec_utc.astimezone(ET)
        ds = str(cand.get("session_date_et") or dec_et.date().isoformat())
        time_et = _format_et_time_param(dec_et)
        req_at_iso = dec_utc.isoformat()
        for leg_role, sym_key in (("short", "short_symbol"), ("long", "long_symbol")):
            sym = str(cand.get(sym_key) or "").strip().upper()
            if not sym:
                continue
            task_key = f"spx_pit_entry:{ds}:{time_et}:{sym}"
            if task_key in seen_keys:
                continue
            seen_keys.add(task_key)
            unique_queries.append(
                {
                    "task_key": task_key,
                    "session_date_et": ds,
                    "time_et": time_et,
                    "symbol": sym,
                    "leg_role": leg_role,
                    "decision_now_utc": req_at_iso,
                    "bucket_at": str(cand.get("bucket_at") or ""),
                    "chosen_side": str(cand.get("chosen_side") or ""),
                }
            )

    reused_count = 0
    fetched_ok = 0
    skipped_404 = 0
    written_records = 0
    halted_status: str | None = None
    reconcile_points: list[dict[str, Any]] = []

    for q in unique_queries:
        tkey = q["task_key"]
        done = checkpoints.get_page(tkey, 0)
        if done is not None and done["status"] in ("COMPLETED", "SKIPPED_404", "SKIPPED_403"):
            reused_count += 1
            if done["status"] == "SKIPPED_404":
                skipped_404 += 1
            continue

        spent = checkpoints.spent_by_bucket()
        avail = effective_budget("SPX", runner.discovered_monthly_remaining, spent, policy=policy, pilot=pilot)
        if avail < 1:
            checkpoints.upsert_page(
                task_key=tkey,
                page_index=0,
                bucket="SPX",
                status="BLOCKED_BUDGET",
                estimated_units=1,
                error_code="BUDGET_CAP",
                error_message=f"effective_budget={avail} < 1",
            )
            halted_status = "PAUSED_BUDGET"
            break

        try:
            payload = client.option_contract_at_time(
                q["symbol"],
                {"date": q["session_date_et"], "time": q["time_et"]},
            )
        except NightwatchError as exc:
            st = getattr(exc, "status_code", None)
            code = getattr(exc, "error_code", "")
            if st == 429 and code == "QUOTA_EXHAUSTED":
                checkpoints.upsert_page(
                    task_key=tkey,
                    page_index=0,
                    bucket="SPX",
                    status="STOPPED_QUOTA_EXHAUSTED",
                    error_code="QUOTA_EXHAUSTED",
                    error_message=str(exc),
                )
                halted_status = "STOPPED_QUOTA_EXHAUSTED"
                break
            if st in (429, 503):
                checkpoints.upsert_page(
                    task_key=tkey,
                    page_index=0,
                    bucket="SPX",
                    status=f"ERROR_{st}",
                    error_code=code or str(st),
                    error_message=str(exc),
                )
                halted_status = f"PAUSED_HTTP_{st}"
                break
            if st in (403, 404):
                skipped_404 += 1
                checkpoints.record_quota_spend(
                    bucket="SPX",
                    task_key=tkey,
                    reserved_units=0,
                    monthly_remaining_after=runner.discovered_monthly_remaining,
                    notes=f"status={st}",
                )
                checkpoints.upsert_page(
                    task_key=tkey,
                    page_index=0,
                    bucket="SPX",
                    status=f"SKIPPED_{st}",
                    error_code=code or f"HTTP_{st}",
                    error_message=str(exc),
                )
                continue
            raise

        res = archive.append_record(
            {
                "record_key": tkey,
                "dataset": "spx_option_pit_quote",
                "session_date_et": q["session_date_et"],
                "ticker": q["symbol"],
                "event_at_utc": q["decision_now_utc"],
                "payload": payload,
                "metadata": {
                    "source": "backfill.option_contract_at_time",
                    "date": q["session_date_et"],
                    "time_et": q["time_et"],
                    "bucket_at": q["bucket_at"],
                    "chosen_side": q["chosen_side"],
                    "leg_role": q["leg_role"],
                },
            }
        )
        written_records += res["written_initial"] + res["written_revision"]
        fetched_ok += 1
        runner.discovered_monthly_remaining = max(0, int(runner.discovered_monthly_remaining) - 1)
        checkpoints.record_quota_spend(
            bucket="SPX",
            task_key=tkey,
            reserved_units=1,
            monthly_remaining_after=runner.discovered_monthly_remaining,
            notes=f"{q['symbol']} {q['time_et']}",
        )
        checkpoints.upsert_page(
            task_key=tkey,
            page_index=0,
            bucket="SPX",
            status="COMPLETED",
            estimated_units=1,
            rows_count=1,
        )

        if reconcile_every_calls > 0 and fetched_ok % reconcile_every_calls == 0:
            disc_mid = runner.preflight_discover(execute=True)
            reconcile_points.append(
                {
                    "after_fetched_calls": fetched_ok,
                    "monthly_remaining": int(disc_mid["data"]["quota"]["monthly_remaining"]),
                }
            )

    disc_after = runner.preflight_discover(execute=True)
    quota_after = int(disc_after["data"]["quota"]["monthly_remaining"])
    return {
        "action": "execute_spx_pass2_entry_screen",
        "status": halted_status or "COMPLETED",
        "candidates_input_count": len(candidates),
        "unique_leg_queries_count": len(unique_queries),
        "reused_from_checkpoint": reused_count,
        "fetched_ok": fetched_ok,
        "skipped_404_or_403": skipped_404,
        "written_records": written_records,
        "quota_before_discover": quota_before,
        "quota_after_discover": quota_after,
        "actual_units_spent_discover": max(0, quota_before - quota_after),
        "spx_spent_total_ledger": checkpoints.spent_by_bucket().get("SPX", 0),
        "reconcile_points": reconcile_points,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline historical backfill planner & quota runner (Phase B)")
    parser.add_argument("--dry-run", action="store_true", help="Run zero-network quota & coverage estimation")
    parser.add_argument("--execute", action="store_true", help="Allow networked backfill execution (requires confirmation)")
    parser.add_argument("--execute-spx-pass1", action="store_true", help="Run Plan 1 SPX Pass-1 window download (requires --execute)")
    parser.add_argument("--execute-spx-entry-screen", action="store_true", help="Fetch PIT entry quotes for Pass-1 candidates (requires --execute)")
    parser.add_argument("--candidates-json", default=None, help="Path to Pass-1 summary JSON containing `candidates`")
    parser.add_argument("--start", default="2026-08-31", help="Start trading date YYYY-MM-DD")
    parser.add_argument("--end", default="2026-12-11", help="End trading date YYYY-MM-DD")
    parser.add_argument("--monthly-remaining", type=int, default=70_180, help="Monthly remaining quota estimate for dry-run")
    parser.add_argument("--root-dir", default=".", help="Workspace root directory")
    parser.add_argument("--report-md", default=None, help="Optional Markdown report output path")
    parser.add_argument("--report-json", default=None, help="Optional JSON report output path")
    parser.add_argument("--full-spx", action="store_true", help="Use full SPX 12,000 cap instead of 3,000 pilot cap")
    args = parser.parse_args(argv)

    if (args.execute_spx_pass1 or args.execute_spx_entry_screen) and not args.execute:
        parser.error("--execute-spx-pass1 / --execute-spx-entry-screen require explicit --execute")

    if args.execute and not args.dry_run:
        client = NightwatchClient(max_in_flight=5)
        arch = ra.ResearchArchive(Path(args.root_dir) / ra.DEFAULT_RESEARCH_DIR)
        cp = BackfillCheckpointStore(Path(args.root_dir) / DEFAULT_BACKFILL_DB)
        try:
            if args.execute_spx_entry_screen:
                if not args.candidates_json:
                    parser.error("--execute-spx-entry-screen requires --candidates-json")
                cands_doc = json.loads(Path(args.candidates_json).read_text(encoding="utf-8"))
                cands_list = cands_doc.get("candidates") if isinstance(cands_doc, dict) else cands_doc
                summary = execute_spx_pass2_entry_screen(
                    client,
                    arch,
                    cp,
                    list(cands_list or []),
                    execute=True,
                    pilot=not args.full_spx,
                )
                if args.report_json:
                    p_json = Path(args.report_json)
                    p_json.parent.mkdir(parents=True, exist_ok=True)
                    p_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                print(json.dumps(summary, ensure_ascii=False, indent=2))
                return 0
            if args.execute_spx_pass1:
                summary = execute_spx_pass1_window(
                    client,
                    arch,
                    cp,
                    start_date=args.start,
                    end_date=args.end,
                    local_root=Path(args.root_dir),
                    execute=True,
                    pilot=not args.full_spx,
                )
                if args.report_json:
                    p_json = Path(args.report_json)
                    p_json.parent.mkdir(parents=True, exist_ok=True)
                    p_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                compact = {k: v for k, v in summary.items() if k != "day_results"}
                compact["day_results_count"] = len(summary["day_results"])
                print(json.dumps(compact, ensure_ascii=False, indent=2))
                return 0
            runner = BackfillRunner(client, arch, cp)
            disc = runner.preflight_discover(execute=True)
            print(json.dumps({"action": "execute_preflight_ok", "discover": disc}, ensure_ascii=False, indent=2))
            return 0
        finally:
            cp.close()
            arch.close()

    plan = plan_backfill(
        args.start,
        args.end,
        monthly_remaining=args.monthly_remaining,
        local_root=Path(args.root_dir),
        spx_pilot=not args.full_spx,
    )
    if args.report_json:
        p_json = Path(args.report_json)
        p_json.parent.mkdir(parents=True, exist_ok=True)
        p_json.write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.report_md:
        p_md = Path(args.report_md)
        p_md.parent.mkdir(parents=True, exist_ok=True)
        p_md.write_text(render_plan_markdown(plan), encoding="utf-8")

    print(json.dumps(
        {
            "execution_mode": plan["execution_mode"],
            "network_calls_made": plan["network_calls_made"],
            "trading_days_count": plan["date_range"]["trading_days_count"],
            "available_research_headroom": plan["available_research_headroom"],
            "effective_budgets": plan["effective_budgets"],
            "spx_pass1_alternatives_non_additive": plan["spx_pass1_alternatives_non_additive"],
            "report_md": args.report_md,
            "report_json": args.report_json,
        },
        ensure_ascii=False,
        indent=2,
    ))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
