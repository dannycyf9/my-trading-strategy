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
from typing import Any, Callable, Sequence
import uuid
from zoneinfo import ZoneInfo

import market_calendar as mcal
from flow_revisions import revision_rank
from flow_strategy import parse_ts_tz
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


class BackfillPermissionError(BackfillError):
    """Raised when /v1/discover or endpoint reports missing command permission (403/disabled)."""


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

    # R2-01: inspect research archive + backfill checkpoints strictly read-only if present
    research_index_path = Path(local_root) / "state/research/index.sqlite3"
    research_cp_path = Path(local_root) / "state/research/backfill_state.sqlite3"
    from gex_buyer_strategy import DEFAULT_WATCHLIST
    from spx_backtest import _expected_spx_window_buckets

    coverage: dict[tuple[str, str, str], set[datetime]] = {}
    pit_keys: set[str] = set()
    bad_shards: set[str] = set()
    if research_index_path.is_file():
        with ra._open_sqlite_ro(research_index_path) as iconn:
            if iconn is not None and {"records", "shards"} <= set(ra._safe_table_names(iconn)):
                for shard in iconn.execute(
                    "SELECT rel_path, sha256 FROM shards WHERE state IN ('COMPLETE','RECOVERED_COMPLETE')"
                ):
                    rel = shard["rel_path"]
                    try:
                        if ra._file_sha256(research_index_path.parent / rel) != shard["sha256"]:
                            bad_shards.add(rel)
                    except OSError:
                        bad_shards.add(rel)
                for row in iconn.execute("""
                    SELECT r.dataset,r.ticker,r.session_date_et,r.event_at_utc,r.metadata_json,r.record_key,s.rel_path
                    FROM records r JOIN shards s ON s.shard_id=r.shard_id
                    WHERE s.state IN ('COMPLETE','RECOVERED_COMPLETE') AND r.session_date_et BETWEEN ? AND ?
                    AND r.version=(SELECT MAX(v.version) FROM records v WHERE v.record_key=r.record_key)
                """, (start_date, end_date)):
                    if row["rel_path"] in bad_shards:
                        continue
                    dataset, ticker, sd = row["dataset"], row["ticker"], row["session_date_et"]
                    if dataset == "spx_option_pit_quote":
                        pit_keys.add(row["record_key"])
                        continue
                    stamp = ra._parse_iso_dt(row["event_at_utc"])
                    if stamp is None:
                        continue
                    expiry = json.loads(row["metadata_json"]).get("expiration")
                    if expiry and expiry != sd:
                        continue
                    if dataset == "gex_heatmap_5m" and not expiry:
                        continue
                    coverage.setdefault((dataset, sd, ticker), set()).add(stamp)
    missing_shard_files = len(bad_shards)
    arch_pit_count = len(pit_keys)

    cp_spent_by_bucket: dict[str, int] = {}
    cp_pending_reconcile: list[dict[str, Any]] = []
    cp_completed_pages = 0
    cp_paused_permission_pages = 0
    cp_skipped_404_pages = 0
    if research_cp_path.is_file():
        with ra._open_sqlite_ro(research_cp_path) as cconn:
            if cconn is not None:
                tbls = ra._safe_table_names(cconn)
                if "quota_ledger" in tbls:
                    qcols = {str(r["name"]) for r in cconn.execute("PRAGMA table_info(quota_ledger)")}
                    where_st = "WHERE status IN ('RESERVED', 'CONFIRMED', 'PENDING_RECONCILE')" if "status" in qcols else ""
                    for row in cconn.execute(
                        f"SELECT bucket, COALESCE(SUM(reserved_units), 0) AS total FROM quota_ledger {where_st} GROUP BY bucket"
                    ):
                        cp_spent_by_bucket[str(row["bucket"])] = int(row["total"])
                    if "status" in qcols:
                        for row in cconn.execute(
                            "SELECT entry_id, bucket, task_key, reserved_units, status FROM quota_ledger WHERE status IN ('RESERVED', 'PENDING_RECONCILE')"
                        ):
                            cp_pending_reconcile.append(dict(row))
                if "backfill_pages" in tbls:
                    for prow in cconn.execute(
                        "SELECT status, COUNT(*) AS cnt FROM backfill_pages GROUP BY status"
                    ):
                        pst = str(prow["status"])
                        pcnt = int(prow["cnt"])
                        if pst == "COMPLETED":
                            cp_completed_pages += pcnt
                        elif pst == "PAUSED_PERMISSION_403":
                            cp_paused_permission_pages += pcnt
                        elif pst == "SKIPPED_404":
                            cp_skipped_404_pages += pcnt

    # Incremental remaining cost calculation against archive & expected bucket sets
    inc_hm_units = 0
    inc_1m_units = 0
    replay_only_1m = []
    gap_days_list: list[dict[str, Any]] = []
    for d in trading_days:
        ds = d.isoformat()
        got_hm = coverage.get(("spx_heatmap_5m_history", ds, "SPX"), set()) | coverage.get(("spx_heatmap_5m", ds, "SPX"), set())
        got_1m = coverage.get(("spx_bars_1m_history", ds, "SPX"), set())
        start = datetime.combine(d, dtime(9, 30), tzinfo=ET)
        missing = [t for t in _expected_spx_window_buckets(ds) if datetime.fromisoformat(t) not in got_hm]
        if ds not in cached_full_spx:
            for task in plan_gap_repair_tasks({"days": {ds: {"missing_buckets": missing}}}):
                inc_hm_units += task["estimated_units"]
                gap_days_list.append(task)
        need_1m = sum(start + timedelta(minutes=i) not in got_1m for i in range(_spx_strategy_minutes(d)))
        if need_1m and (ds in cached_full_spx or coverage.get(("spx_bars_5m_local_cache", ds, "SPX"))):
            replay_only_1m.append(ds)
        elif need_1m:
            # The bars API starts at the session date, even for an isolated hole.
            units = math.ceil(_spx_strategy_minutes(d) / 20)
            inc_1m_units += units
            gap_days_list.append({"session_date_et": ds, "dataset": "spx_bars_1m_history",
                                   "missing_bars": need_1m, "estimated_units": units})

    spx_eff = effective_budget("SPX", monthly_remaining, cp_spent_by_bucket, policy=policy, pilot=spx_pilot)
    flow_eff = effective_budget("FLOW", monthly_remaining, cp_spent_by_bucket, policy=policy)
    pulse_eff = effective_budget("PULSE", monthly_remaining, cp_spent_by_bucket, policy=policy)
    gex_eff = effective_budget("GEX", monthly_remaining, cp_spent_by_bucket, policy=policy)
    headroom = (
        max(0, int(monthly_remaining) - policy.online_reserve - policy.emergency_reserve)
        if monthly_remaining is not None
        else None
    )

    pulse_bars_est = sum(3 * math.ceil(_rth_minutes(d) / 20) for d in trading_days)
    pulse_gex_est = sum(10 * math.ceil(_rth_minutes(d) / 60) for d in trading_days)
    pulse_total_est = pulse_bars_est + pulse_gex_est
    gex_15_single_exp_est = 0
    for d in trading_days:
        ds = d.isoformat()
        start = datetime.combine(d, dtime(9, 30), tzinfo=ET)
        buckets = 42 if mcal.is_nyse_early_close(d) else 65
        for tk in DEFAULT_WATCHLIST:
            seen = coverage.get(("gex_heatmap_5m", ds, tk), set())
            missing = [(start + timedelta(minutes=5*i)).isoformat() for i in range(buckets)
                       if start + timedelta(minutes=5*i) not in seen]
            gex_15_single_exp_est += sum(t["estimated_units"] for t in
                                       plan_gap_repair_tasks({"days": {ds: {"missing_buckets": missing}}}))

    blockers: list[str] = []
    unknown_items: list[str] = []
    if monthly_remaining is None:
        blockers.append("UNKNOWN_MONTHLY_QUOTA_REMAINING")
        unknown_items.append("UNKNOWN_MONTHLY_QUOTA_REQUIRES_DISCOVER")
    elif headroom is not None and headroom <= 0:
        blockers.append("HEADROOM_BELOW_RESERVES")
    if cp_pending_reconcile:
        unknown_items.append(f"UNRECONCILED_RESERVATIONS:{len(cp_pending_reconcile)}")
    if missing_shard_files > 0:
        unknown_items.append(f"MISSING_SHARD_FILES:{missing_shard_files}")
    if cp_paused_permission_pages > 0:
        unknown_items.append(f"PAUSED_PERMISSION_PAGES:{cp_paused_permission_pages}")
    if not policy.allow_full_matrix_1m:
        blockers.append("FULL_MATRIX_1M_HEATMAP_BLOCKED_BY_POLICY (~282,900 single-ticker / ~4.24M 15-ticker)")

    return {
        "generated_at_utc": ra._iso_utc(now),
        "network_calls_made": 0,
        "execution_mode": "DRY_RUN_OFFLINE",
        "requires_preflight_discover_before_execute": True,
        "date_range": {"start": start_date, "end": end_date, "trading_days_count": len(trading_days)},
        "budget_policy": asdict(policy),
        "monthly_remaining_input": monthly_remaining if monthly_remaining is not None else "UNKNOWN_REQUIRES_DISCOVER",
        "available_research_headroom": headroom,
        "cumulative_spent_by_bucket": cp_spent_by_bucket,
        "effective_budgets": {
            "SPX": spx_eff,
            "FLOW": flow_eff,
            "PULSE": pulse_eff,
            "GEX": gex_eff,
            "spx_mode": "PILOT_3000" if spx_pilot else "FULL_SPX_12000",
        },
        "first_time_full_cost": spx_pass1_alternatives["reuse_9d_window"]["total_units"],
        "incremental_remaining_cost": {
            "spx_pass1_heatmap_gap_units": inc_hm_units,
            "spx_pass1_bars_1m_gap_units": inc_1m_units,
            "spx_pass1_total_gap_units": inc_hm_units + inc_1m_units,
            "replay_only_missing_1m_dates": replay_only_1m,
            "replay_only_1m_units": sum(math.ceil(_spx_strategy_minutes(date.fromisoformat(ds))/20)
                                        for ds in replay_only_1m),
            "archived_pit_quotes_count": arch_pit_count,
            "completed_pages_count": cp_completed_pages,
            "paused_permission_pages": cp_paused_permission_pages,
            "skipped_404_pages": cp_skipped_404_pages,
            "missing_shard_files": missing_shard_files,
            "gap_items": gap_days_list,
        },
        "unknown_or_pending_items": unknown_items,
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
                "scope": "15 tickers, one same-day expiration, 65 buckets per regular day or 42 per half-day",
                "cap": policy.gex_cap,
                "estimated_full_single_exp_approx": gex_15_single_exp_est,
                "estimated_full_dual_exp_approx": gex_15_single_exp_est + sum(len(DEFAULT_WATCHLIST) * (20 if mcal.is_nyse_early_close(d) else 30) for d in trading_days),
                "estimated_sample_15_calc": gex_15_single_exp_est,
                "executable": gex_eff >= gex_15_single_exp_est,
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
        f"- 交易日总数: **{dr['trading_days_count']}** 天，含 {alts['reuse_9d_window']['cached_days_reused']} 天本地缓存",
        f"- 输入月余配额 (`--monthly-remaining`): `{plan['monthly_remaining_input']}` units",
        f"- 在线预留: `{pol['online_reserve']}` · 应急储备: `{pol['emergency_reserve']}` · 可用于研究净空间: **{plan['available_research_headroom']}** units",
        f"- 当前分项可执行上限: SPX `{eff['SPX']}` (`{eff['spx_mode']}`), Flow `{eff['FLOW']}`, Pulse `{eff['PULSE']}`, GEX `{eff['GEX']}`",
        f"- 首次全量 SPX Pass-1 成本: `{plan.get('first_time_full_cost')}` units · **当前归档后剩余增量补洞成本**: `{plan.get('incremental_remaining_cost', {}).get('spx_pass1_total_gap_units', 0)}` units · 已归档 PIT 报价数: `{plan.get('incremental_remaining_cost', {}).get('archived_pit_quotes_count', 0)}`",
        "",
        f"- 有 5m 缓存但分钟线不完整的日期共 {len(plan['incremental_remaining_cost']['replay_only_missing_1m_dates'])} 天，补齐分钟线另估 {plan['incremental_remaining_cost']['replay_only_1m_units']} units。",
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
            f"- **GEX (Phase 2 小样本)**: 上限 `{p2['GEX']['cap']:,}` units (15 标的单到期约 {p2['GEX']['estimated_full_single_exp_approx']:,} / 双到期约 {p2['GEX']['estimated_full_dual_exp_approx']:,})。",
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
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA busy_timeout=15000")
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
                    run_id TEXT NOT NULL DEFAULT '',
                    bucket TEXT NOT NULL,
                    task_key TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'CONFIRMED',
                    reserved_units INTEGER NOT NULL DEFAULT 0,
                    actual_units_discover INTEGER,
                    monthly_remaining_after INTEGER,
                    notes TEXT NOT NULL DEFAULT '',
                    recorded_at_utc TEXT NOT NULL
                );
                """
            )
            qcols = {str(r["name"]) for r in self.conn.execute("PRAGMA table_info(quota_ledger)").fetchall()}
            if "run_id" not in qcols:
                self.conn.execute("ALTER TABLE quota_ledger ADD COLUMN run_id TEXT NOT NULL DEFAULT ''")
            if "status" not in qcols:
                self.conn.execute("ALTER TABLE quota_ledger ADD COLUMN status TEXT NOT NULL DEFAULT 'CONFIRMED'")
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_quota_task ON quota_ledger(task_key,status)")

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def spent_by_bucket(self) -> dict[str, int]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT bucket, COALESCE(SUM(reserved_units), 0) AS total
                  FROM quota_ledger
                 WHERE status IN ('RESERVED', 'CONFIRMED', 'PENDING_RECONCILE')
                 GROUP BY bucket
                """
            ).fetchall()
        return {str(r["bucket"]): int(r["total"]) for r in rows}

    def open_reserved_total(self) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COALESCE(SUM(reserved_units), 0) AS total FROM quota_ledger WHERE status = 'RESERVED'"
            ).fetchone()
        return int(row["total"]) if row is not None else 0

    def pending_reconcile_rows(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM quota_ledger WHERE status IN ('RESERVED', 'PENDING_RECONCILE') ORDER BY entry_id ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def reserve_units_atomic(
        self,
        *,
        run_id: str,
        bucket: str,
        task_key: str,
        units: int,
        monthly_remaining_snapshot: int | None,
        policy: BudgetPolicy,
        pilot: bool = True,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Atomically check & lock budget units inside BEGIN IMMEDIATE BEFORE sending HTTP request (R1-03)."""
        if monthly_remaining_snapshot is None:
            return {"reserved": False, "reason": "UNKNOWN_MONTHLY_QUOTA", "available": 0}
        bkey = bucket.upper()
        req_units = max(0, int(units))
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                base, sep, idx = task_key.rpartition(":p")
                page_key = (base, int(idx)) if sep and idx.isdigit() else (task_key, 0)
                claim = self.conn.execute(
                    "SELECT status FROM quota_ledger WHERE task_key=? AND status IN ('RESERVED','PENDING_RECONCILE','CONFIRMED')",
                    (task_key,),
                ).fetchone()
                completed = self.conn.execute(
                    "SELECT 1 FROM backfill_pages WHERE task_key=? AND page_index=? AND status IN ('COMPLETED','SKIPPED_404')",
                    page_key,
                ).fetchone()
                if claim or completed:
                    self.conn.rollback()
                    return {"reserved": False, "reason": "TASK_ALREADY_CLAIMED", "available": 0}
                rows = self.conn.execute(
                    """
                    SELECT bucket, COALESCE(SUM(reserved_units), 0) AS total
                      FROM quota_ledger
                     WHERE status IN ('RESERVED', 'CONFIRMED', 'PENDING_RECONCILE')
                     GROUP BY bucket
                    """
                ).fetchall()
                spent = {str(r["bucket"]): int(r["total"]) for r in rows}
                open_res_row = self.conn.execute(
                    "SELECT COALESCE(SUM(reserved_units), 0) AS open_res FROM quota_ledger WHERE status IN ('RESERVED','PENDING_RECONCILE')"
                ).fetchone()
                open_res = int(open_res_row["open_res"]) if open_res_row is not None else 0
                eff_monthly = max(0, int(monthly_remaining_snapshot) - open_res)
                avail = effective_budget(bkey, eff_monthly, spent, policy=policy, pilot=pilot)
                if avail < req_units:
                    self.conn.rollback()
                    return {"reserved": False, "reason": "BUDGET_EXHAUSTED", "available": avail}
                cur = self.conn.execute(
                    """
                    INSERT INTO quota_ledger (
                        run_id, bucket, task_key, status, reserved_units,
                        actual_units_discover, monthly_remaining_after, notes, recorded_at_utc
                    ) VALUES (?, ?, ?, 'RESERVED', ?, NULL, ?, 'atomic_reserve', ?)
                    """,
                    (run_id, bkey, task_key, req_units, max(0, eff_monthly - req_units), ra._iso_utc(now)),
                )
                self.conn.commit()
                return {"reserved": True, "entry_id": int(cur.lastrowid), "available_after": avail - req_units}
            except Exception:
                self.conn.rollback()
                raise

    def confirm_reservation(
        self,
        entry_id: int,
        *,
        actual_units: int | None = None,
        actual_units_discover: int | None = None,
        monthly_remaining_after: int | None = None,
        notes: str = "",
        page: dict[str, Any] | None = None,
    ) -> None:
        with self._lock, self.conn:
            if actual_units is not None:
                self.conn.execute(
                    """
                    UPDATE quota_ledger
                       SET status = 'CONFIRMED',
                           reserved_units = ?,
                           actual_units_discover = COALESCE(?, actual_units_discover),
                           monthly_remaining_after = COALESCE(?, monthly_remaining_after),
                           notes = CASE WHEN ? != '' THEN ? ELSE notes END
                     WHERE entry_id = ?
                    """,
                    (int(actual_units), actual_units_discover, monthly_remaining_after, notes[:300], notes[:300], int(entry_id)),
                )
            else:
                self.conn.execute(
                    """
                    UPDATE quota_ledger
                       SET status = 'CONFIRMED',
                           actual_units_discover = COALESCE(?, actual_units_discover),
                           monthly_remaining_after = COALESCE(?, monthly_remaining_after),
                           notes = CASE WHEN ? != '' THEN ? ELSE notes END
                     WHERE entry_id = ?
                    """,
                    (actual_units_discover, monthly_remaining_after, notes[:300], notes[:300], int(entry_id)),
                )

            if page is not None:
                self._write_page(**page)

    def reconcile_archived_pit(self, key: str) -> None:
        """Only a validated, exact archived response can close an interrupted PIT claim."""
        with self._lock, self.conn:
            updated = self.conn.execute(
                "UPDATE quota_ledger SET status='CONFIRMED', notes='recovered archived PIT' "
                "WHERE task_key=? AND status IN ('RESERVED','PENDING_RECONCILE')", (key,))
            if updated.rowcount:
                self._write_page(task_key=key, page_index=0, bucket="SPX", status="COMPLETED",
                                 estimated_units=1, rows_count=1)

    def release_reservation(self, entry_id: int, *, notes: str = "") -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE quota_ledger SET status = 'RELEASED', reserved_units = 0, notes = ? WHERE entry_id = ?",
                (notes[:300], int(entry_id)),
            )

    def mark_pending_reconcile(self, entry_id: int, *, notes: str = "") -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE quota_ledger SET status = 'PENDING_RECONCILE', notes = ? WHERE entry_id = ?",
                (notes[:300], int(entry_id)),
            )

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

    def get_paused_permission_page(self, task_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM backfill_pages WHERE task_key = ? AND status = 'PAUSED_PERMISSION_403' ORDER BY page_index ASC LIMIT 1",
                (task_key,),
            ).fetchone()
        return dict(row) if row is not None else None

    def upsert_page(self, **page: Any) -> None:
        with self._lock, self.conn:
            self._write_page(**page)

    def _write_page(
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
        run_id: str = "",
        now: datetime | None = None,
    ) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO quota_ledger (
                    run_id, bucket, task_key, status, reserved_units, actual_units_discover,
                    monthly_remaining_after, notes, recorded_at_utc
                ) VALUES (?, ?, ?, 'CONFIRMED', ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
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
        run_id: str | None = None,
    ) -> None:
        self.client = client
        self.archive = archive
        self.checkpoints = checkpoints
        self.policy = policy
        self.reconcile_every_pages = max(1, int(reconcile_every_pages))
        self.sleep_fn = sleep_fn
        self.run_id = run_id or f"run_{uuid.uuid4().hex[:10]}"
        self.discovered_monthly_remaining: int | None = None
        self.last_discover_at_pages = 0
        self.earliest_date_by_dataset: dict[str, str] = {}
        self.capabilities_detail: dict[str, Any] = {}
        self.paused_datasets: set[str] = set()

    @staticmethod
    def _command_key(cmd: str) -> str:
        aliases = {"stocks.bars": "stocks.stocks_bars", "flow.trades": "flow.flow_trades",
                   "options.contract_at_time": "options.options_contract_at_time"}
        return aliases.get(cmd, cmd)

    @staticmethod
    def _parse_capabilities(data: dict[str, Any]) -> tuple[dict[str, bool], bool]:
        """Extract command-level availability from capabilities_detail / capabilities."""
        caps_avail: dict[str, bool] = {}
        for source in ("capabilities_detail", "capabilities"):
            raw = data.get(source)
            if isinstance(raw, dict):
                pairs = raw.items()
            elif isinstance(raw, list):
                pairs = [(item.get("command") or item.get("name"), item)
                         if isinstance(item, dict) else (item, True) for item in raw]
            else:
                continue
            for cmd, info in pairs:
                name = str(cmd or "").strip()
                key = BackfillRunner._command_key(name)
                if not key:
                    continue
                if isinstance(info, dict):
                    info = info.get("available", info.get("enabled", info.get("allowed", info.get("status"))))
                    if info is None:
                        continue
                allowed = str(info).strip().upper() in ("OK", "AVAILABLE", "ENABLED", "ALLOWED", "TRUE", "1")
                caps_avail[key] = caps_avail.get(key, True) and allowed
        return caps_avail, bool(caps_avail)

    def preflight_discover(
        self,
        *,
        execute: bool = False,
        required_commands: Sequence[str] = (),
    ) -> dict[str, Any]:
        if not execute:
            raise BackfillExecutionDisabledError("Networked backfill requires execute=True")
        disc = self.client.discover()
        data = disc.get("data") if isinstance(disc, dict) else {}
        quota = data.get("quota") if isinstance(data, dict) else {}
        rem = quota.get("monthly_remaining") if isinstance(quota, dict) else None
        if rem is None or not bool(data.get("available", True)):
            raise BackfillError("Nightwatch /v1/discover unavailable or missing monthly_remaining")
        caps_avail, _ = self._parse_capabilities(data if isinstance(data, dict) else {})
        self.capabilities_detail = dict(caps_avail)
        if required_commands:
            for cmd in required_commands:
                if not caps_avail.get(self._command_key(cmd), False):
                    raise BackfillPermissionError(f"Nightwatch /v1/discover command unavailable or denied: {cmd}")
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
        required_command: str | None = None,
        retry_paused_permission: bool = False,
    ) -> dict[str, Any]:
        """Execute or resume a single cursor-paginated backfill task safely."""
        if not execute:
            raise BackfillExecutionDisabledError("Refusing networked run_paginated_task without execute=True")
        if dataset == "spx_heatmap_1m" and not self.policy.allow_full_matrix_1m:
            raise BackfillError("full_matrix_1m dataset is blocked by BudgetPolicy")

        if required_command:
            required_command = self._command_key(required_command)
        if self.discovered_monthly_remaining is None:
            req_cmds = (required_command,) if required_command else ()
            self.preflight_discover(execute=True, required_commands=req_cmds)
        elif required_command and not self.capabilities_detail.get(required_command, False):
            raise BackfillPermissionError(f"Nightwatch /v1/discover command unavailable or denied: {required_command}")

        # R1-04: Do not silently treat previous 403 permission failures as completed
        paused_perm = self.checkpoints.get_paused_permission_page(task_key)
        if paused_perm is not None and not retry_paused_permission:
            self.paused_datasets.add(dataset)
            return {
                "task_key": task_key,
                "status": "PAUSED_PERMISSION_403",
                "reused_pages": len(self.checkpoints.completed_pages(task_key)),
                "fetched_pages": 0,
                "written_records": 0,
                "monthly_remaining": self.discovered_monthly_remaining,
            }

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
            if not last_done["cursor_out"] and paused_perm is None:
                return {
                    "task_key": task_key,
                    "status": "COMPLETED_FROM_CHECKPOINT",
                    "reused_pages": reused_pages,
                    "fetched_pages": 0,
                    "written_records": 0,
                    "monthly_remaining": self.discovered_monthly_remaining,
                }
            if last_done["cursor_out"]:
                page_index = int(last_done["page_index"]) + 1
                cursor = str(last_done["cursor_out"])
        if paused_perm is not None and retry_paused_permission:
            page_index = int(paused_perm["page_index"])
            cursor = str(paused_perm["cursor_in"]) or cursor

        while fetched_pages < max_pages:
            if required_command and not self.capabilities_detail.get(required_command, False):
                raise BackfillPermissionError(f"Command no longer permitted: {required_command}")
            # R1-03: Atomically reserve budget inside SQLite BEGIN IMMEDIATE before issuing HTTP request
            resv = self.checkpoints.reserve_units_atomic(
                run_id=self.run_id,
                bucket=bucket,
                task_key=f"{task_key}:p{page_index}",
                units=estimated_units_per_page,
                monthly_remaining_snapshot=self.discovered_monthly_remaining,
                policy=self.policy,
                pilot=pilot,
            )
            if not resv["reserved"]:
                if resv["reason"] == "TASK_ALREADY_CLAIMED":
                    return {"task_key": task_key, "status": "PAUSED_TASK_CLAIMED", "reused_pages": reused_pages,
                            "fetched_pages": fetched_pages, "written_records": written_records,
                            "monthly_remaining": self.discovered_monthly_remaining}
                self.checkpoints.upsert_page(
                    task_key=task_key,
                    page_index=page_index,
                    bucket=bucket,
                    status="BLOCKED_BUDGET",
                    cursor_in=cursor or "",
                    estimated_units=estimated_units_per_page,
                    error_code="BUDGET_CAP",
                    error_message=f"effective_budget={resv.get('available', 0)} < page_est={estimated_units_per_page}",
                )
                return {
                    "task_key": task_key,
                    "status": "PAUSED_BUDGET",
                    "reused_pages": reused_pages,
                    "fetched_pages": fetched_pages,
                    "written_records": written_records,
                    "monthly_remaining": self.discovered_monthly_remaining,
                }
            entry_id = int(resv["entry_id"])

            payload: dict[str, Any] | None = None
            try:
                for attempt in range(max_retries_per_page):
                    try:
                        payload = fetch_page(cursor)
                        break
                    except NightwatchError as exc:
                        status = getattr(exc, "status_code", None)
                        code = getattr(exc, "error_code", "")
                        if status == 429 and code == "QUOTA_EXHAUSTED":
                            self.checkpoints.release_reservation(entry_id, notes="QUOTA_EXHAUSTED")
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
                            self.checkpoints.release_reservation(entry_id, notes="RATE_LIMIT")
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
                                self.checkpoints.release_reservation(entry_id, notes="SERVICE_SHUTDOWN")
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
                            self.checkpoints.release_reservation(entry_id, notes=f"HTTP_{status}")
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
                        if status == 403:
                            self.checkpoints.release_reservation(entry_id, notes="HTTP_403_PERMISSION")
                            self.paused_datasets.add(dataset)
                            self.checkpoints.upsert_page(
                                task_key=task_key,
                                page_index=page_index,
                                bucket=bucket,
                                status="PAUSED_PERMISSION_403",
                                cursor_in=cursor or "",
                                error_code=code or "HTTP_403",
                                error_message=str(exc),
                            )
                            return {
                                "task_key": task_key,
                                "status": "PAUSED_PERMISSION_403",
                                "reused_pages": reused_pages,
                                "fetched_pages": fetched_pages,
                                "written_records": written_records,
                                "monthly_remaining": self.discovered_monthly_remaining,
                            }
                        if status == 404:
                            self.checkpoints.release_reservation(entry_id, notes="HTTP_404_RANGE")
                            earliest = getattr(exc, "earliest_date", None)
                            if earliest:
                                self.earliest_date_by_dataset[dataset] = earliest
                            self.checkpoints.upsert_page(
                                task_key=task_key,
                                page_index=page_index,
                                bucket=bucket,
                                status="SKIPPED_404",
                                cursor_in=cursor or "",
                                error_code=code or "HTTP_404",
                                error_message=str(exc),
                            )
                            return {
                                "task_key": task_key,
                                "status": "SKIPPED_404",
                                "earliest_date": earliest,
                                "reused_pages": reused_pages,
                                "fetched_pages": fetched_pages,
                                "written_records": written_records,
                                "monthly_remaining": self.discovered_monthly_remaining,
                            }
                        raise
            except Exception as pre_exc:
                if payload is None:
                    self.checkpoints.mark_pending_reconcile(entry_id, notes=f"PRE_RESP_{type(pre_exc).__name__}")
                raise

            assert payload is not None
            try:
                rows, next_cursor = self._extract_rows_and_cursor(payload)
                if next_cursor:
                    if next_cursor == (cursor or "") or next_cursor in seen_cursors:
                        self.checkpoints.mark_pending_reconcile(entry_id, notes=f"CURSOR_LOOP:{next_cursor}")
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

                stop_early = bool(should_stop_after_page and should_stop_after_page(rows, written_records))
                stored_cursor_out = "" if stop_early else next_cursor
                self.checkpoints.confirm_reservation(
                    entry_id,
                    actual_units=actual_est,
                    actual_units_discover=actual_disc,
                    monthly_remaining_after=self.discovered_monthly_remaining,
                    notes=f"page={page_index} rows={len(rows)}",
                    page=dict(
                        task_key=task_key,
                        page_index=page_index,
                        bucket=bucket,
                        status="COMPLETED",
                        cursor_in=cursor or "",
                        cursor_out=stored_cursor_out,
                        estimated_units=actual_est,
                        rows_count=len(rows),
                    ),
                )
            except BackfillCursorLoopError:
                raise
            except Exception as post_exc:
                self.checkpoints.mark_pending_reconcile(entry_id, notes=f"POST_RESP_{type(post_exc).__name__}")
                raise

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


def _flow_utc(raw):
    stamp = parse_ts_tz(raw)
    return stamp.astimezone(UTC) if stamp else None


class FlowVersionStore:
    """Append-only versioned Flow aggregate store with strict poll visibility causality."""

    def __init__(self, db_path: Path | str = DEFAULT_FLOW_VERSION_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self.conn:
            self.conn.execute("PRAGMA busy_timeout=15000")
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

    def known_occurrence(self, aggregate_id, session_date_et):
        with self._lock:
            return self.conn.execute(
                "SELECT occurred_at_utc, contract_symbol FROM flow_aggregate_versions "
                "WHERE aggregate_id=? AND session_date_et=? ORDER BY version LIMIT 1",
                (aggregate_id, session_date_et),
            ).fetchone()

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
        obs_dt = _flow_utc(observed_at_utc)
        vis_dt = _flow_utc(poll_visible_at_utc)
        occ_dt = _flow_utc(occurred_at_utc)
        if obs_dt is None or vis_dt is None or occ_dt is None:
            raise BackfillError("Flow version requires valid occurred_at, observed_at, and poll_visible_at timestamps")
        if occ_dt.astimezone(ET).date().isoformat() != session_date_et:
            raise BackfillError("Flow occurrence outside session")
        if "available_at" in payload:
            available = _flow_utc(payload["available_at"])
            if not available:
                raise BackfillError("Flow available_at needs a timezone")
            vis_dt = max(vis_dt, available)
        if vis_dt < occ_dt:
            raise BackfillError("poll_visible_at_utc cannot precede occurred_at_utc")
        if source_kind in ("LIVE_POLL", "WS") and vis_dt < obs_dt:
            raise BackfillError("poll_visible_at_utc cannot precede observed_at_utc for live poll/WS")

        is_research_only = source_kind == "BACKFILL_AGGREGATE" or bool(research_only_no_early_entry)
        rank = revision_rank(payload)
        if rank[2]:
            premium_usd = 0.0

        with self._lock, self.conn:
            if rank[1] >= 0:
                duplicate = self.conn.execute(
                    """SELECT version FROM flow_aggregate_versions
                       WHERE aggregate_id=? AND session_date_et=? AND content_hash=? AND source_kind=?
                         AND research_only_no_early_entry=? AND poll_visible_at_utc<=? LIMIT 1""",
                    (aggregate_id, session_date_et, c_hash, source_kind, int(is_research_only), vis_dt.isoformat()),
                ).fetchone()
                if duplicate:
                    return {"action": "DUPLICATE_SKIPPED", "aggregate_id": aggregate_id,
                            "version": int(duplicate["version"])}
            prior = self.conn.execute(
                """
                SELECT * FROM flow_aggregate_versions
                 WHERE aggregate_id = ?
                 ORDER BY version DESC
                 LIMIT 1
                """,
                (aggregate_id,),
            ).fetchone()
            if (prior is not None and str(prior["content_hash"]) == c_hash
                    and prior["session_date_et"] == session_date_et
                    and prior["source_kind"] == source_kind
                    and prior["research_only_no_early_entry"] == int(is_research_only)
                    and prior["poll_visible_at_utc"] <= vis_dt.isoformat()):
                return {"action": "DUPLICATE_SKIPPED", "aggregate_id": aggregate_id, "version": int(prior["version"])}

            next_ver = 1 if prior is None else int(prior["version"]) + 1
            current = self.conn.execute(
                "SELECT * FROM flow_current_view WHERE aggregate_id = ?", (aggregate_id,)
            ).fetchone()
            active = current if current and current["session_date_et"] == session_date_et else None
            first_seen_iso = min(obs_dt.isoformat(), active["first_seen_at_utc"]) if active else obs_dt.isoformat()
            crossed_iso = active["threshold_crossed_at_utc"] if active else None
            if not rank[2] and float(premium_usd) >= float(threshold_usd):
                crossed_iso = min(crossed_iso or obs_dt.isoformat(), obs_dt.isoformat())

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
            # Keep out-of-order history for earlier as-of queries without regressing the head.
            if current and (session_date_et, rank, vis_dt.isoformat()) < (
                current["session_date_et"], revision_rank(json.loads(current["payload_json"])),
                current["poll_visible_at_utc"]
            ):
                return {"action": "WRITTEN", "aggregate_id": aggregate_id,
                        "version": next_ver, "superseded": True}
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
        as_of_dt = _flow_utc(as_of_utc.isoformat() if isinstance(as_of_utc, datetime) else as_of_utc)
        if as_of_dt is None:
            raise BackfillError("as_of_utc must be valid timestamp")
        as_of_iso = as_of_dt.isoformat()

        vis_clauses = ["poll_visible_at_utc <= ?"]
        vis_params: list[Any] = [as_of_iso]
        if session_date_et is not None:
            vis_clauses.append("session_date_et = ?")
            vis_params.append(session_date_et)
        vis_where_sql = " AND ".join(vis_clauses)

        latest = {}
        with self._lock:
            for row in self.conn.execute(
                f"SELECT * FROM flow_aggregate_versions WHERE {vis_where_sql}", vis_params
            ):
                key = row["session_date_et"], row["aggregate_id"]
                payload = json.loads(row["payload_json"])
                rank = revision_rank(payload), row["poll_visible_at_utc"], row["version"]
                if key not in latest or rank > latest[key][0]:
                    latest[key] = rank, row, payload
        out = []
        for rank, row, payload in latest.values():
            if (rank[0][2] or not row["threshold_crossed_at_utc"]
                    or row["threshold_crossed_at_utc"] > as_of_iso
                    or row["premium_usd"] < min_premium_usd
                    or (row["research_only_no_early_entry"] and not include_research_only)):
                continue
            out.append({**dict(row), "payload": payload,
                        "research_only_no_early_entry": bool(row["research_only_no_early_entry"])})
        return sorted(out, key=lambda r: (r["poll_visible_at_utc"], r["aggregate_id"]))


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


def execute_spx_gap_repair(client, archive, checkpoints, *, start_date: str, end_date: str,
                           execute: bool = False, pilot: bool = True, retry_paused_permission: bool = False):
    """Recompute holes locally. A completed whole-day checkpoint is not a repair checkpoint."""
    from spx_backtest import run_pass1_from_research_archive

    if not execute:
        raise BackfillExecutionDisabledError("Gap repair requires --execute")

    def remaining():
        report = run_pass1_from_research_archive(archive.root_dir, start_date=start_date, end_date=end_date)
        return plan_gap_repair_tasks(report)

    tasks = remaining()
    results = []
    runner = BackfillRunner(client, archive, checkpoints)
    for task in tasks:
        ds = task["session_date_et"]
        params = {"expiration": ds, "from": task["from_et"], "to": task["to_et"], "limit": 24}
        def record(row, _page):
            stamp = ra._parse_iso_dt(row.get("minute_at"))
            if (not stamp or stamp.isoformat() not in task["missing_buckets"]
                    or row.get("expiration", ds) != ds or row.get("ticker", "SPX") != "SPX"):
                raise BackfillError("Heatmap response outside repair scope")
            return {"record_key": f"spx_heatmap_5m_history:{ds}:{row['minute_at']}",
                    "dataset": task["dataset"], "session_date_et": ds, "ticker": "SPX",
                    "event_at_utc": stamp.isoformat(), "payload": row,
                    "metadata": {"source": "backfill.heatmap_history", "expiration": ds,
                                 "received_at_known": False}}
        result = runner.run_paginated_task(
            execute=True, task_key=task["task_key"] + ":" + ra._content_hash(params)[:12],
            bucket="SPX", dataset=task["dataset"], session_date_et=ds, ticker="SPX",
            fetch_page=lambda cur: client.heatmap_history("SPX", {**params, **({"cursor": cur} if cur else {})}),
            estimated_units_per_page=10, make_record=record, pilot=pilot, max_pages=task["estimated_pages"],
            required_command="derived.dealer_heatmap_history", retry_paused_permission=retry_paused_permission)
        results.append(result)
        if result["status"] not in ("COMPLETED", "COMPLETED_FROM_CHECKPOINT"):
            break
    left = remaining() if tasks else []
    ok = not left and all(r["status"] in ("COMPLETED", "COMPLETED_FROM_CHECKPOINT") for r in results)
    return {"action": "execute_spx_gap_repair", "status": "COMPLETED" if ok else "PARTIAL",
            "tasks": results, "remaining": left}


def execute_spx_exit_step(client, archive, checkpoints, *, start_date: str, end_date: str,
                          root_dir: Path, execute: bool = False, pilot: bool = True,
                          retry_paused_permission: bool = False):
    """Rebuild the path locally and buy only missing legs of the first blocked exit timer."""
    from spx_backtest import run_replay_backtest_from_archive
    if not execute:
        raise BackfillExecutionDisabledError("Exit step requires --execute")
    replay = run_replay_backtest_from_archive(archive.root_dir, start_date=start_date, end_date=end_date,
                                              root_dir=root_dir, out_dir="state/research/exit_steps")
    gap = next(iter(replay["incremental_quote_plan"]), None)
    if not gap or not gap.get("simulation_id") or not gap.get("missing_symbols"):
        return {"action": "execute_spx_exit_step", "status": "NO_ACTIONABLE_EXIT",
                "replay_status": replay["status"], "first_gap": gap, "network_calls_made": 0}
    request = {"session_date_et": gap["session_date_et"], "decision_now_utc": gap["at_utc"],
               "bucket_at": gap["simulation_id"]}
    for key in ("short_symbol", "long_symbol"):
        if gap[key] in gap["missing_symbols"]:
            request[key] = gap[key]
    result = execute_spx_pass2_entry_screen(client, archive, checkpoints, [request], purpose="exit",
                                           execute=True, pilot=pilot, retry_paused_permission=retry_paused_permission)
    return {**result, "first_gap": gap, "replay_requires_rerun": True}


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
    retry_paused_permission: bool = False,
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
    disc_before = runner.preflight_discover(
        execute=True,
        required_commands=("derived.dealer_heatmap_history", "stocks.stocks_bars"),
    )
    quota_before = int(disc_before["data"]["quota"]["monthly_remaining"])

    day_results: list[dict[str, Any]] = []
    halted_status: str | None = None
    had_partial = False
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
            required_command="derived.dealer_heatmap_history",
            retry_paused_permission=retry_paused_permission,
        )

        if hm_res["status"] not in ("COMPLETED", "COMPLETED_FROM_CHECKPOINT"):
            had_partial = True
        if hm_res["status"] in ("PAUSED_BUDGET", "STOPPED_QUOTA_EXHAUSTED", "STOPPED_SERVICE_SHUTDOWN", "PAUSED_RATE_LIMIT", "PAUSED_PERMISSION_403"):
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
            required_command="stocks.stocks_bars",
            retry_paused_permission=retry_paused_permission,
        )

        if bar_res["status"] not in ("COMPLETED", "COMPLETED_FROM_CHECKPOINT"):
            had_partial = True
        day_results.append({"session_date_et": ds, "heatmap": hm_res, "bars_1m": bar_res})
        if bar_res["status"] in ("PAUSED_BUDGET", "STOPPED_QUOTA_EXHAUSTED", "STOPPED_SERVICE_SHUTDOWN", "PAUSED_RATE_LIMIT", "PAUSED_PERMISSION_403"):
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
        "status": halted_status or ("PARTIAL" if had_partial else "COMPLETED"),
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
    retry_paused_permission: bool = False,
    sleep_fn: Callable[[float], None] = time.sleep,
    purpose: str = "entry",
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
    disc_before = runner.preflight_discover(
        execute=True,
        required_commands=("options.options_contract_at_time",),
    )
    quota_before = int(disc_before["data"]["quota"]["monthly_remaining"])

    from spx_backtest import parse_contract_at_time_quote
    if purpose not in ("entry", "exit"):
        raise BackfillError("Invalid PIT purpose")
    archived = {}
    for env in archive.read_latest_records(dataset="spx_option_pit_quote"):
        valid = parse_contract_at_time_quote(env["payload"], expected_symbol=env["ticker"],
                                             expected_requested_at=env["event_at_utc"])
        if valid:
            archived[(env["ticker"], ra._parse_iso_dt(env["event_at_utc"]))] = env["record_key"]
    # Deduplicate (session_date_et, time_et, contract_symbol) queries while preserving candidate context
    unique_queries: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for cand in candidates:
        dec_utc = ra._parse_iso_dt(cand.get("decision_now_utc"))
        if dec_utc is None or datetime.fromisoformat(str(cand["decision_now_utc"]).replace("Z", "+00:00")).tzinfo is None:
            raise BackfillError("Timezone-aware PIT decision required")
        dec_et = dec_utc.astimezone(ET)
        ds = str(cand.get("session_date_et") or dec_et.date().isoformat())
        time_et = _format_et_time_param(dec_et)
        req_at_iso = dec_utc.isoformat()
        for leg_role, sym_key in (("short", "short_symbol"), ("long", "long_symbol")):
            sym = str(cand.get(sym_key) or "").strip().upper()
            if not sym:
                continue
            if ds != dec_et.date().isoformat() or dec_utc.microsecond % 1000:
                raise BackfillError("Invalid PIT date or sub-millisecond decision time")
            # One HTTP identity for both purposes. Preserve existing entry record keys.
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
    paused_403 = 0
    written_records = 0
    halted_status: str | None = None
    reconcile_points: list[dict[str, Any]] = []

    for q in unique_queries:
        tkey = q["task_key"]
        done = checkpoints.get_page(tkey, 0)
        cached = archived.get((q["symbol"], ra._parse_iso_dt(q["decision_now_utc"])))
        if cached:
            if not done and cached == tkey:
                checkpoints.reconcile_archived_pit(tkey)
            reused_count += 1
            continue
        if not runner.capabilities_detail.get("options.options_contract_at_time", False):
            halted_status = "PAUSED_PERMISSION"
            break
        if done is not None:
            if done["status"] in ("COMPLETED", "INVALID_PIT_RESPONSE"):
                halted_status = "PAUSED_MISSING_OR_INVALID_ARCHIVE"
                break
            if done["status"] == "SKIPPED_404":
                reused_count += 1
                skipped_404 += 1
                continue
            if done["status"] in ("PAUSED_PERMISSION_403", "SKIPPED_403") and not retry_paused_permission:
                paused_403 += 1
                halted_status = "PAUSED_PERMISSION_403"
                break

        resv = checkpoints.reserve_units_atomic(
            run_id=runner.run_id,
            bucket="SPX",
            task_key=tkey,
            units=1,
            monthly_remaining_snapshot=runner.discovered_monthly_remaining,
            policy=policy,
            pilot=pilot,
        )
        if not resv["reserved"]:
            if resv["reason"] == "TASK_ALREADY_CLAIMED":
                halted_status = "PAUSED_TASK_CLAIMED"
                break
            checkpoints.upsert_page(
                task_key=tkey,
                page_index=0,
                bucket="SPX",
                status="BLOCKED_BUDGET",
                estimated_units=1,
                error_code="BUDGET_CAP",
                error_message=f"effective_budget={resv.get('available', 0)} < 1",
            )
            halted_status = "PAUSED_BUDGET"
            break
        entry_id = int(resv["entry_id"])

        payload: dict[str, Any] | None = None
        try:
            payload = client.option_contract_at_time(
                q["symbol"],
                {"date": q["session_date_et"], "time": q["time_et"]},
            )
        except NightwatchError as exc:
            st = getattr(exc, "status_code", None)
            code = getattr(exc, "error_code", "")
            if st not in (403, 404, 429, 202, 503):
                checkpoints.mark_pending_reconcile(entry_id, notes=f"HTTP_{st}")
                raise
            if st == 404:
                skipped_404 += 1
                checkpoints.confirm_reservation(entry_id, actual_units=0, notes="HTTP_404",
                    page=dict(task_key=tkey, page_index=0, bucket="SPX", status="SKIPPED_404",
                              error_code=code or "HTTP_404", error_message=str(exc)))
                continue
            checkpoints.release_reservation(entry_id, notes=f"HTTP_{st}")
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
            if st in (202, 429, 503):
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
            if st == 403:
                paused_403 += 1
                checkpoints.upsert_page(
                    task_key=tkey,
                    page_index=0,
                    bucket="SPX",
                    status="PAUSED_PERMISSION_403",
                    error_code=code or "HTTP_403",
                    error_message=str(exc),
                )
                halted_status = "PAUSED_PERMISSION_403"
                break
            raise
        except Exception as pre_exc:
            checkpoints.mark_pending_reconcile(entry_id, notes=f"PRE_RESP_{type(pre_exc).__name__}")
            raise

        try:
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
                        "purpose": purpose, "received_at_known": False,
                        "date": q["session_date_et"],
                        "time_et": q["time_et"],
                        "bucket_at": q["bucket_at"],
                        "chosen_side": q["chosen_side"],
                        "leg_role": q["leg_role"],
                    },
                }
            )
            written_records += res["written_initial"] + res["written_revision"]
            valid = parse_contract_at_time_quote(payload, expected_symbol=q["symbol"],
                                                 expected_requested_at=q["decision_now_utc"])
            if valid:
                fetched_ok += 1
            else:
                halted_status = "PAUSED_INVALID_PIT_RESPONSE"
            runner.discovered_monthly_remaining = max(0, int(runner.discovered_monthly_remaining) - 1)
            checkpoints.confirm_reservation(
                entry_id,
                actual_units=1,
                monthly_remaining_after=runner.discovered_monthly_remaining,
                notes=f"{q['symbol']} {q['time_et']}",
                page=dict(
                    task_key=tkey,
                    page_index=0,
                    bucket="SPX",
                    status="COMPLETED" if valid else "INVALID_PIT_RESPONSE",
                    estimated_units=1,
                    rows_count=1,
                ),
            )
        except Exception as post_exc:
            checkpoints.mark_pending_reconcile(entry_id, notes=f"POST_RESP_{type(post_exc).__name__}")
            raise

        if halted_status:
            break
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
    final_status = halted_status or ("PARTIAL" if skipped_404 > 0 else "COMPLETED")
    return {
        "action": "execute_spx_pass2_entry_screen" if purpose == "entry" else "execute_spx_exit_step",
        "status": final_status,
        "candidates_input_count": len(candidates),
        "unique_leg_queries_count": len(unique_queries),
        "reused_from_checkpoint": reused_count,
        "fetched_ok": fetched_ok,
        "skipped_404": skipped_404,
        "paused_403": paused_403,
        "skipped_404_or_403": skipped_404 + paused_403,
        "written_records": written_records,
        "quota_before_discover": quota_before,
        "quota_after_discover": quota_after,
        "actual_units_spent_discover": max(0, quota_before - quota_after),
        "spx_spent_total_ledger": checkpoints.spent_by_bucket().get("SPX", 0),
        "reconcile_points": reconcile_points,
    }


def execute_flow_history_backfill(
    client: NightwatchClient | Any,
    archive: ra.ResearchArchive,
    checkpoints: BackfillCheckpointStore,
    flow_store: FlowVersionStore,
    *,
    start_date: str = "2026-10-02",
    end_date: str = "2026-12-11",
    execute: bool = False,
    policy: BudgetPolicy = BudgetPolicy(),
    retry_paused_permission: bool = False,
    min_premium_usd: float = 200_000.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute serial Flow historical backfill (`in_flight=1`) with versioned `research_only_no_early_entry=True` ingestion (R1-02)."""
    if not execute:
        raise BackfillExecutionDisabledError("execute_flow_history_backfill requires execute=True")

    trading_days = _trading_days_between(start_date, end_date)
    runner = BackfillRunner(
        client,
        archive,
        checkpoints,
        policy=policy,
        sleep_fn=sleep_fn,
    )
    disc_before = runner.preflight_discover(execute=True, required_commands=("flow.flow_trades",))
    quota_before = int(disc_before["data"]["quota"]["monthly_remaining"])

    day_results: list[dict[str, Any]] = []
    halted_status: str | None = None
    had_partial = False
    skipped_before_earliest = 0
    flow_written = 0

    for d in trading_days:
        ds = d.isoformat()
        earliest = runner.earliest_date_by_dataset.get("flow_trades_history")
        if earliest and ds < earliest:
            had_partial = True
            skipped_before_earliest += 1
            day_results.append({"session_date_et": ds, "status": "SKIPPED_BEFORE_EARLIEST_DATE", "earliest_date": earliest})
            continue

        def _make_flow_record(row: dict[str, Any], _page_idx: int, day_str: str = ds) -> dict[str, Any]:
            nonlocal flow_written, had_partial
            agg_id = str(row.get("aggregate_id") or row.get("id") or row.get("trade_id") or ra._content_hash(row)[:16])
            sym = str(row.get("contract_symbol") or row.get("symbol") or "UNKNOWN").strip().upper()
            prem = float(row.get("premium_usd") or row.get("notional_usd") or 0.0)
            stamp = next((row[k] for k in ("occurred_at", "occurredAt", "occurred_at_utc", "executed_at", "timestamp")
                          if row.get(k)), None)
            try:
                occurred = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
            except ValueError:
                occurred = None
            received = ra._iso_utc()
            # A sparse cancellation can only inherit an already documented occurrence.
            if stamp is None and revision_rank(row)[2]:
                prior = flow_store.known_occurrence(agg_id, day_str)
                if prior:
                    occurred = _flow_utc(prior["occurred_at_utc"])
                    sym = prior["contract_symbol"]
            if (not occurred or not occurred.tzinfo or occurred.astimezone(ET).date().isoformat() != day_str
                    or ("available_at" in row and not _flow_utc(row["available_at"]))):
                had_partial = True
                return {"record_key": f"flow_quarantine:{day_str}:{ra._content_hash(row)}",
                        "dataset": "flow_quarantine", "session_date_et": day_str, "ticker": sym,
                        "event_at_utc": received, "payload": row,
                        "metadata": {"reason": "INVALID_OCCURRENCE_OR_SESSION", "event_is_ingestion": True}}
            occ_iso = occurred.astimezone(UTC).isoformat()
            visible = row.get("poll_visible_at_utc") or row.get("visible_at") or row.get("available_at")
            observed = row.get("threshold_crossed_at_utc") or row.get("observed_at_utc")
            vis_dt = _flow_utc(visible)
            obs_dt = _flow_utc(observed)
            known = bool(vis_dt and vis_dt >= occurred)
            vis_iso = vis_dt.isoformat() if known else received
            obs_iso = obs_dt.isoformat() if obs_dt and obs_dt >= occurred else vis_iso
            ver_res = flow_store.ingest_aggregate(
                aggregate_id=agg_id,
                session_date_et=day_str,
                contract_symbol=sym,
                premium_usd=prem,
                occurred_at_utc=occ_iso,
                observed_at_utc=obs_iso,
                poll_visible_at_utc=vis_iso,
                payload=row,
                source_kind="BACKFILL_AGGREGATE",
                threshold_usd=min_premium_usd,
                research_only_no_early_entry=True,
            )
            if ver_res.get("action") == "WRITTEN":
                flow_written += 1
            return {
                "record_key": f"flow_trades_history:{day_str}:{agg_id}",
                "dataset": "flow_trades_history",
                "session_date_et": day_str,
                "ticker": sym,
                "event_at_utc": occ_iso,
                "payload": row,
                "metadata": {"source": "backfill.flow_trades", "research_only_no_early_entry": True, "visibility_known": known},
            }

        res = runner.run_paginated_task(
            execute=True,
            task_key=f"flow_trades:v2:{ds}:{int(min_premium_usd)}:A,AA",
            bucket="FLOW",
            dataset="flow_trades_history",
            session_date_et=ds,
            ticker="FLOW",
            fetch_page=lambda cur, day_str=ds: client.flow_trades(
                {"session_date": day_str, "kind": "order", "min_premium_usd": int(min_premium_usd),
                 "sides": "A,AA", "sort_by": "occurredAt", "direction": "desc",
                 "limit": 25, **({"cursor": cur} if cur else {})}
            ),
            estimated_units_per_page=1,
            make_record=_make_flow_record,
            pilot=False,
            max_pages=200,
            required_command="flow.flow_trades",
            retry_paused_permission=retry_paused_permission,
        )
        if archive.read_latest_records(dataset="flow_quarantine", session_date_et=ds):
            had_partial = True
            res["quarantined"] = True
        day_results.append(res)
        if res["status"] not in ("COMPLETED", "COMPLETED_FROM_CHECKPOINT"):
            had_partial = True
        if res["status"] in ("PAUSED_BUDGET", "STOPPED_QUOTA_EXHAUSTED", "STOPPED_SERVICE_SHUTDOWN", "PAUSED_RATE_LIMIT", "PAUSED_PERMISSION_403"):
            halted_status = res["status"]
            break

    disc_after = runner.preflight_discover(execute=True)
    quota_after = int(disc_after["data"]["quota"]["monthly_remaining"])
    return {
        "action": "execute_flow_history_backfill",
        "status": halted_status or ("PARTIAL" if had_partial else "COMPLETED"),
        "start_date": start_date,
        "end_date": end_date,
        "serial_in_flight": 1,
        "skipped_before_earliest_count": skipped_before_earliest,
        "earliest_date_discovered": runner.earliest_date_by_dataset.get("flow_trades_history"),
        "flow_versions_written": flow_written,
        "quota_before_discover": quota_before,
        "quota_after_discover": quota_after,
        "actual_units_spent_discover": max(0, quota_before - quota_after),
        "flow_spent_total_ledger": checkpoints.spent_by_bucket().get("FLOW", 0),
        "day_results": day_results,
    }


def simulate_peripheral_tiered_sampling(
    records_or_archive: ra.ResearchArchive | Sequence[dict[str, Any]],
    *,
    midday_interval_min: int = 10,
    tickers: Sequence[str] | None = None,
    open_position_tickers: Sequence[str] = (),
    midday_start_hm: tuple[int, int] = (11, 30),
    midday_end_hm: tuple[int, int] = (14, 0),
) -> dict[str, Any]:
    """Offline Junkman #3 simulation: evaluate 10m/15m midday sampling ONLY on peripheral watchlist tickers (SPX & open positions excluded)."""
    if midday_interval_min not in (10, 15):
        raise ValueError("midday_interval_min must be 10 or 15")

    excluded_core = {"SPX", *{str(t or "").strip().upper() for t in open_position_tickers if str(t or "").strip()}}
    if isinstance(records_or_archive, ra.ResearchArchive):
        raw_records = list(records_or_archive.read_latest_records(dataset="gex_heatmap_5m"))
    else:
        raw_records = list(records_or_archive)

    want_tickers = {str(t).strip().upper() for t in tickers if str(t).strip()} if tickers is not None else None
    skipped_core_records = 0
    peripheral_rows: list[dict[str, Any]] = []
    start_m = midday_start_hm[0] * 60 + midday_start_hm[1]
    end_m = midday_end_hm[0] * 60 + midday_end_hm[1]

    for rec in raw_records:
        p = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
        data = p.get("data", p) if isinstance(p, dict) else {}
        if not isinstance(data, dict):
            continue
        tk = str(data.get("ticker") or rec.get("ticker") or "").strip().upper()
        if not tk:
            continue
        if tk in excluded_core:
            skipped_core_records += 1
            continue
        if want_tickers is not None and tk not in want_tickers:
            continue
        ev_raw = rec.get("event_at_utc") or data.get("generated_at") or data.get("minute_at")
        dt = ra._parse_iso_dt(ev_raw)
        if dt is None:
            continue
        et = dt.astimezone(ET)
        hm_min = et.hour * 60 + et.minute
        in_midday = start_m <= hm_min < end_m
        kept = (not in_midday) or (((hm_min - start_m) % midday_interval_min) == 0)
        cells = data.get("cells") or []
        max_abs_gex = max((abs(float(c.get("net_dealer_gex_usd") or 0.0)) for c in cells if isinstance(c, dict)), default=0.0)
        has_signal = bool(rec.get("signal_candidate") or data.get("signal_candidate") or max_abs_gex >= 1_000_000.0)
        peripheral_rows.append(
            {
                "ticker": tk,
                "bucket_key": et.strftime("%Y-%m-%dT%H:%M"),
                "session_date_et": et.date().isoformat(),
                "in_midday": in_midday,
                "kept": kept,
                "max_abs_gex": max_abs_gex,
                "has_signal": has_signal,
            }
        )

    baseline_calls = len(peripheral_rows)
    tiered_calls = sum(1 for r in peripheral_rows if r["kept"])
    calls_saved = baseline_calls - tiered_calls
    missed_midday_buckets = sum(1 for r in peripheral_rows if not r["kept"])
    missed_signal_candidates = sum(1 for r in peripheral_rows if (not r["kept"]) and r["has_signal"])

    # Compare per-bucket top-1 ticker rank under baseline vs forward-filled tiered state
    by_bucket: dict[str, dict[str, dict[str, Any]]] = {}
    for r in peripheral_rows:
        by_bucket.setdefault(r["bucket_key"], {})[r["ticker"]] = r
    last_tiered: dict[str, dict[str, Any]] = {}
    rank_changes = 0
    for bkey in sorted(by_bucket):
        cur_map = by_bucket[bkey]
        for tk, r in cur_map.items():
            if r["kept"]:
                last_tiered[tk] = r
        base_top = max(cur_map.values(), key=lambda x: x["max_abs_gex"])["ticker"]
        tier_pool = [last_tiered[tk] for tk in cur_map if tk in last_tiered]
        if tier_pool:
            tier_top = max(tier_pool, key=lambda x: x["max_abs_gex"])["ticker"]
            if tier_top != base_top:
                rank_changes += 1

    # History repair of skipped 5m buckets costs 10 units per <=24 buckets per ticker-day
    est_repair_pages = math.ceil(missed_midday_buckets / 24) if missed_midday_buckets > 0 else 0
    est_repair_cost = est_repair_pages * 10
    return {
        "action": "simulate_peripheral_tiered_sampling",
        "midday_interval_min": midday_interval_min,
        "excluded_core_tickers": sorted(excluded_core),
        "skipped_core_records": skipped_core_records,
        "baseline_calls": baseline_calls,
        "tiered_calls": tiered_calls,
        "calls_saved": calls_saved,
        "savings_pct": round(100.0 * calls_saved / baseline_calls, 2) if baseline_calls > 0 else 0.0,
        "missed_midday_buckets": missed_midday_buckets,
        "missed_signal_candidates": missed_signal_candidates,
        "rank_changes": rank_changes,
        "estimated_history_backfill_repair_units": est_repair_cost,
        "backfill_break_even_note": (
            "If skipped 5m buckets must later be repaired via heatmap_history (10 units/page), repair cost may offset or exceed live snapshot savings."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline historical backfill planner & quota runner (Phase B)")
    parser.add_argument("--dry-run", action="store_true", help="Run zero-network quota & coverage estimation")
    parser.add_argument("--execute", action="store_true", help="Allow networked backfill execution (requires confirmation)")
    parser.add_argument("--execute-spx-gap-repair", action="store_true", help="Recompute and repair only missing SPX Heatmap intervals")
    parser.add_argument("--execute-spx-exit-step", action="store_true", help="Fetch at most one confirmed exit timer (1-2 legs)")
    parser.add_argument("--execute-spx-pass1", action="store_true", help="Run Plan 1 SPX Pass-1 window download (requires --execute)")
    parser.add_argument("--execute-spx-entry-screen", action="store_true", help="Fetch PIT entry quotes for Pass-1 candidates (requires --execute)")
    parser.add_argument("--execute-flow-history", action="store_true", help="Run serial Flow history backfill into FlowVersionStore (requires --execute)")
    parser.add_argument("--candidates-json", default=None, help="Path to Pass-1 summary JSON containing `candidates`")
    parser.add_argument("--start", default="2026-08-31", help="Start trading date YYYY-MM-DD")
    parser.add_argument("--end", default="2026-12-11", help="End trading date YYYY-MM-DD")
    parser.add_argument("--monthly-remaining", type=int, default=None, help="Monthly remaining quota estimate for dry-run (None => unknown until /v1/discover)")
    parser.add_argument("--root-dir", default=".", help="Workspace root directory")
    parser.add_argument("--report-md", default=None, help="Optional Markdown report output path")
    parser.add_argument("--report-json", default=None, help="Optional JSON report output path")
    parser.add_argument("--full-spx", action="store_true", help="Use full SPX 12,000 cap instead of 3,000 pilot cap")
    parser.add_argument("--retry-paused-permission", action="store_true", help="Retry pages previously paused on HTTP 403 permission error")
    args = parser.parse_args(argv)

    modes = [args.execute_spx_pass1, args.execute_spx_entry_screen, args.execute_flow_history,
             args.execute_spx_gap_repair, args.execute_spx_exit_step]
    if sum(modes) > 1 or (any(modes) and (not args.execute or args.dry_run)):
        parser.error("Choose one networked task with --execute and without --dry-run")

    if args.execute and not args.dry_run:
        in_flight_limit = 1 if args.execute_flow_history else 5
        client = NightwatchClient(max_in_flight=in_flight_limit)
        arch = ra.ResearchArchive(Path(args.root_dir) / ra.DEFAULT_RESEARCH_DIR)
        cp = BackfillCheckpointStore(Path(args.root_dir) / DEFAULT_BACKFILL_DB)
        try:
            if args.execute_spx_gap_repair or args.execute_spx_exit_step:
                action = execute_spx_gap_repair if args.execute_spx_gap_repair else execute_spx_exit_step
                extra = {"root_dir": Path(args.root_dir)} if args.execute_spx_exit_step else {}
                summary = action(client, arch, cp, start_date=args.start, end_date=args.end, execute=True,
                                 pilot=not args.full_spx, retry_paused_permission=args.retry_paused_permission, **extra)
                output = json.dumps(summary, ensure_ascii=False, indent=2)
                if args.report_json:
                    Path(args.report_json).parent.mkdir(parents=True, exist_ok=True)
                    Path(args.report_json).write_text(output + "\n", encoding="utf-8")
                print(output)
                return 0
            if args.execute_flow_history:
                fvs = FlowVersionStore(Path(args.root_dir) / DEFAULT_FLOW_VERSION_DB)
                try:
                    summary = execute_flow_history_backfill(
                        client,
                        arch,
                        cp,
                        fvs,
                        start_date=args.start,
                        end_date=args.end,
                        execute=True,
                        retry_paused_permission=bool(args.retry_paused_permission),
                    )
                finally:
                    fvs.close()
                if args.report_json:
                    p_json = Path(args.report_json)
                    p_json.parent.mkdir(parents=True, exist_ok=True)
                    p_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                compact = {k: v for k, v in summary.items() if k != "day_results"}
                compact["day_results_count"] = len(summary["day_results"])
                print(json.dumps(compact, ensure_ascii=False, indent=2))
                return 0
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
                    retry_paused_permission=bool(args.retry_paused_permission),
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
                    retry_paused_permission=bool(args.retry_paused_permission),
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
