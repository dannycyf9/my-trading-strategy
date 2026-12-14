from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

import nightwatch_client
import research_archive as ra
import research_backfill as rb

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


class _FakeHTTPResponse:
    def __init__(self, payload: dict, *, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self._bytes = json.dumps(payload).encode("utf-8")
        self.status = status
        self.headers = headers or {}
        self._buf = io.BytesIO(self._bytes)

    def read(self, n: int = -1) -> bytes:
        return self._buf.read(n)

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args) -> None:
        return None


def _http_err(code: int, payload: dict | None = None, *, headers: dict[str, str] | None = None) -> HTTPError:
    raw = json.dumps(payload or {}).encode("utf-8")
    return HTTPError(
        url="https://api.yehangshe.com/v1/test",
        code=code,
        msg=f"HTTP {code}",
        hdrs=headers or {},
        fp=io.BytesIO(raw),
    )


def _create_9d_spx_cache(ws: Path) -> None:
    state_dir = ws / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(state_dir / "market_monitor.sqlite3"))
    conn.executescript(
        """
        CREATE TABLE snapshots (bucket_at TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, payload TEXT NOT NULL);
        CREATE TABLE bars_5m (session_date_et TEXT NOT NULL, end_at TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, source TEXT, PRIMARY KEY(session_date_et, end_at));
        CREATE TABLE observations (bucket_at TEXT PRIMARY KEY, status TEXT NOT NULL, payload TEXT NOT NULL);
        """
    )
    nine_days = [
        "2026-12-01",
        "2026-12-02",
        "2026-12-03",
        "2026-12-04",
        "2026-12-07",
        "2026-12-08",
        "2026-12-09",
        "2026-12-10",
        "2026-12-11",
    ]
    for ds in nine_days:
        base_et = datetime.fromisoformat(f"{ds}T09:30:00-05:00")
        for i in range(42):
            b_utc = (base_et + timedelta(minutes=5 * i)).astimezone(UTC).isoformat()
            end_utc = (base_et + timedelta(minutes=5 * (i + 1))).astimezone(UTC).isoformat()
            conn.execute("INSERT INTO snapshots VALUES (?, ?, ?)", (b_utc, ds, json.dumps({"data": {"spot_usd": 7400.0}})))
            conn.execute("INSERT INTO bars_5m VALUES (?, ?, ?, ?, ?, ?, ?)", (ds, end_utc, 7400.0, 7402.0, 7398.0, 7401.0, "test"))
    # Nov 30 partial
    base_nov = datetime.fromisoformat("2026-11-30T11:45:00-05:00")
    for i in range(15):
        b_utc = (base_nov + timedelta(minutes=5 * i)).astimezone(UTC).isoformat()
        conn.execute("INSERT INTO snapshots VALUES (?, ?, ?)", (b_utc, "2026-11-30", json.dumps({"data": {"spot_usd": 7390.0}})))
    conn.commit()
    conn.close()


class ResearchBackfillTests(unittest.TestCase):
    def test_offline_dry_run_exact_math_budget_caps_and_reserves(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            _create_9d_spx_cache(ws)

            plan = rb.plan_backfill(
                "2026-08-31",
                "2026-12-11",
                monthly_remaining=70_180,
                local_root=ws,
            )
            self.assertEqual(plan["execution_mode"], "DRY_RUN_OFFLINE")
            self.assertEqual(plan["network_calls_made"], 0)
            self.assertEqual(plan["date_range"]["trading_days_count"], 73)
            self.assertEqual(plan["available_research_headroom"], 32_000)
            self.assertEqual(plan["effective_budgets"]["SPX"], 3_000)
            self.assertEqual(plan["effective_budgets"]["FLOW"], 5_000)
            self.assertEqual(plan["effective_budgets"]["PULSE"], 10_000)
            self.assertEqual(plan["effective_budgets"]["GEX"], 5_000)

            alts = plan["spx_pass1_alternatives_non_additive"]
            self.assertEqual(alts["reuse_9d_window"]["total_units"], 1_984)
            self.assertEqual(alts["reuse_9d_window"]["heatmap_units"], 1_280)
            self.assertEqual(alts["reuse_9d_window"]["bars_1m_units"], 704)
            self.assertEqual(alts["reuse_9d_full_day_1m"]["total_units"], 2_551)
            self.assertEqual(alts["no_cache_full_day"]["total_units"], 4_351)

            pit_by_n = {row["simulated_positions"]: row for row in plan["spx_pass2_pit_quote_scenarios"]["matrix"]}
            self.assertEqual(pit_by_n[10]["total_with_base_20m"], 2_404)
            self.assertEqual(pit_by_n[10]["total_with_base_60m"], 3_204)
            self.assertEqual(pit_by_n[30]["total_with_base_20m"], 3_244)
            self.assertEqual(pit_by_n[30]["total_with_base_60m"], 5_644)
            self.assertEqual(pit_by_n[50]["total_with_base_20m"], 4_084)
            self.assertEqual(pit_by_n[50]["total_with_base_60m"], 8_084)
            self.assertEqual(pit_by_n[73]["total_with_base_20m"], 5_050)
            self.assertEqual(pit_by_n[73]["total_with_base_60m"], 10_890)

            self.assertEqual(plan["phase2_engines"]["FULL_MATRIX_1M"]["status"], "BLOCKED_BY_POLICY")
            md = rb.render_plan_markdown(plan)
            self.assertIn("1,984", md)
            self.assertIn("2,551", md)
            self.assertIn("4,351", md)

            # Unknown quota -> effective_budget == 0; below reserves -> 0
            self.assertEqual(rb.effective_budget("SPX", None, {}), 0)
            self.assertEqual(rb.effective_budget("SPX", 38_180, {}), 0)
            self.assertEqual(rb.effective_budget("SPX", 70_180, {"FLOW": 5_000, "PULSE": 10_000, "GEX": 5_000}, pilot=False), 12_000)

    def test_nightwatch_client_history_endpoints_and_error_fields(self) -> None:
        calls: list[str] = []

        def fake_opener(req, timeout=15):
            path = req.full_url.replace("https://api.yehangshe.com", "")
            calls.append(path)
            if "/v1/flow/trades" in path:
                raise _http_err(
                    404,
                    {"error": {"code": "NOT_FOUND", "message": "Earliest available flow date is 2026-10-02"}},
                )
            return _FakeHTTPResponse({"data": {"ok": True}, "path": path})

        client = nightwatch_client.NightwatchClient(
            key="test-key",
            opener=fake_opener,
            min_interval_seconds=0.0,
            max_in_flight=5,
            sleep_fn=lambda _: None,
        )
        client.heatmap_history("SPX", {"session_date": "2026-12-04"})
        client.dealer_gex_history("SPX", {"session_date": "2026-12-04"})
        client.dealer_gex_history_1m("SPX", {"session_date": "2026-12-04"})
        client.option_contracts_on_date("SPX", {"session_date": "2026-12-04"})
        client.option_contract_at_time("SPXW261204C07335000", {"at": "2026-12-04T15:50:32.902Z"})
        client.option_contract_quote_history("SPXW261204C07335000", {"session_date": "2026-12-04"})
        client.option_chain_history("SPX", {"expiration": "2026-12-04"})
        client.option_chain_greeks_history("SPX", {"expiration": "2026-12-04"})

        self.assertEqual(len(calls), 8)
        with self.assertRaises(nightwatch_client.NightwatchError) as ctx:
            client.flow_trades({"session_date": "2026-09-17"})
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(ctx.exception.error_code, "NOT_FOUND")
        self.assertEqual(ctx.exception.earliest_date, "2026-10-02")

    def test_runner_execute_gate_empty_cursor_resume_reconcile_and_http_failures(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "research")
            cp = rb.BackfillCheckpointStore(ws / "backfill.sqlite3")
            try:
                discover_calls = 0

                def _make_client_with_pages(responses: list[Any]):
                    idx = {"n": 0}
                    sleeps: list[float] = []

                    def opener(req, timeout=15):
                        nonlocal discover_calls
                        if req.full_url.endswith("/v1/discover"):
                            discover_calls += 1
                            return _FakeHTTPResponse({"data": {"available": True, "capabilities": ["stocks.bars", "derived.dealer_heatmap_history"], "quota": {"monthly_remaining": 70_180}}})
                        resp = responses[idx["n"]]
                        idx["n"] += 1
                        if isinstance(resp, Exception):
                            raise resp
                        return resp

                    cli = nightwatch_client.NightwatchClient(
                        key="k",
                        opener=opener,
                        min_interval_seconds=0.0,
                        max_in_flight=5,
                        sleep_fn=sleeps.append,
                    )
                    return cli, sleeps

                # 1. Refuses network call when execute=False
                cli0, _ = _make_client_with_pages([])
                runner0 = rb.BackfillRunner(cli0, arch, cp, sleep_fn=lambda _: None)
                with self.assertRaises(rb.BackfillExecutionDisabledError):
                    runner0.run_paginated_task(
                        execute=False,
                        task_key="t0",
                        bucket="SPX",
                        dataset="spx_heatmap_5m",
                        session_date_et="2026-12-04",
                        ticker="SPX",
                        fetch_page=lambda c: {},
                        estimated_units_per_page=10,
                        make_record=lambda r, p: r,
                    )
                self.assertEqual(discover_calls, 0)

                # 2. 202 + empty page with next_cursor -> crash/restart checkpoint reuse!
                cli1, sleeps1 = _make_client_with_pages([
                    _FakeHTTPResponse({"_meta": {"retry_after_seconds": 1}}, status=202),  # retried inside NightwatchClient.get
                    _FakeHTTPResponse({"data": {"items": []}, "_meta": {"next_cursor": "c1"}}),  # page 0 empty with next_cursor
                ])
                runner1 = rb.BackfillRunner(cli1, arch, cp, reconcile_every_pages=1, sleep_fn=sleeps1.append)

                def _fetch_two_pages(cursor: str | None) -> dict:
                    return cli1.heatmap_history("SPX", {"cursor": cursor} if cursor else None)

                # Stop on page 1 due to simulated crash (budget exhaustion on page 1)
                low_budget_policy = rb.BudgetPolicy(spx_cap=5, spx_pilot_cap=5)
                runner1.policy = low_budget_policy
                res1 = runner1.run_paginated_task(
                    execute=True,
                    task_key="spx_hm_2026-12-04",
                    bucket="SPX",
                    dataset="spx_heatmap_5m",
                    session_date_et="2026-12-04",
                    ticker="SPX",
                    fetch_page=_fetch_two_pages,
                    estimated_units_per_page=10,  # page 0 empty only takes 1 unit, page 1 blocked
                    make_record=lambda r, p: r,
                )
                # Page 0 paused because avail=5 < page_est=10
                self.assertEqual(res1["status"], "PAUSED_BUDGET")

                # Re-run with full policy: page 0 succeeds (empty + cursor c1), page 1 completes after restart!
                cli2, _ = _make_client_with_pages([
                    _FakeHTTPResponse({"data": {"items": []}, "_meta": {"next_cursor": "c1"}}),
                ])
                runner2 = rb.BackfillRunner(cli2, arch, cp, sleep_fn=lambda _: None)
                # Make page 1 fetch separately after simulated crash after page 0
                runner2.discovered_monthly_remaining = 70_180
                res_p0 = runner2.run_paginated_task(
                    execute=True,
                    task_key="task_resume",
                    bucket="SPX",
                    dataset="spx_heatmap_5m",
                    session_date_et="2026-12-04",
                    ticker="SPX",
                    fetch_page=lambda cur: {"data": {"items": []}, "_meta": {"next_cursor": "c1"}} if cur is None else {"data": {"items": [{"bucket_at": "2026-12-04T14:30:00+00:00"}]}},
                    estimated_units_per_page=10,
                    make_record=lambda r, p: {
                        "record_key": f"hm:{r['bucket_at']}",
                        "dataset": "spx_heatmap_5m",
                        "session_date_et": "2026-12-04",
                        "ticker": "SPX",
                        "event_at_utc": r["bucket_at"],
                        "payload": r,
                    },
                )
                self.assertEqual(res_p0["status"], "COMPLETED")
                self.assertEqual(res_p0["fetched_pages"], 2)
                self.assertEqual(res_p0["written_records"], 1)

                # Restarting completed task reuses checkpoints with 0 new fetches
                res_re = runner2.run_paginated_task(
                    execute=True,
                    task_key="task_resume",
                    bucket="SPX",
                    dataset="spx_heatmap_5m",
                    session_date_et="2026-12-04",
                    ticker="SPX",
                    fetch_page=lambda cur: (_ for _ in ()).throw(AssertionError("should not fetch completed task")),
                    estimated_units_per_page=10,
                    make_record=lambda r, p: r,
                )
                self.assertEqual(res_re["status"], "COMPLETED_FROM_CHECKPOINT")
                self.assertEqual(res_re["reused_pages"], 2)
                self.assertEqual(res_re["fetched_pages"], 0)

                # 3. Cursor loop raises BackfillCursorLoopError
                with self.assertRaises(rb.BackfillCursorLoopError):
                    runner2.run_paginated_task(
                        execute=True,
                        task_key="task_loop",
                        bucket="SPX",
                        dataset="spx_heatmap_5m",
                        session_date_et="2026-12-04",
                        ticker="SPX",
                        fetch_page=lambda cur: {"data": {"items": []}, "_meta": {"next_cursor": "same"}},
                        estimated_units_per_page=10,
                        make_record=lambda r, p: r,
                    )

                # 4. 429 QUOTA_EXHAUSTED, 429 Retry-After, 503 shutdown, 404 earliest_date
                def _err_runner(err_exc: Exception, key: str) -> dict:
                    return runner2.run_paginated_task(
                        execute=True,
                        task_key=key,
                        bucket="FLOW",
                        dataset="flow_trades",
                        session_date_et="2026-09-17",
                        ticker="MULTI",
                        fetch_page=lambda cur: (_ for _ in ()).throw(err_exc),
                        estimated_units_per_page=1,
                        make_record=lambda r, p: r,
                        max_retries_per_page=2,
                    )

                r_404 = _err_runner(
                    nightwatch_client.NightwatchError("HTTP 404", status_code=404, error_code="NOT_FOUND", earliest_date="2026-10-02"),
                    "t_404",
                )
                self.assertEqual(r_404["status"], "SKIPPED_404")
                self.assertEqual(r_404["earliest_date"], "2026-10-02")

                r_qex = _err_runner(
                    nightwatch_client.NightwatchError("monthly quota exhausted", status_code=429, error_code="QUOTA_EXHAUSTED"),
                    "t_qex",
                )
                self.assertEqual(r_qex["status"], "STOPPED_QUOTA_EXHAUSTED")

                r_429 = _err_runner(
                    nightwatch_client.NightwatchError("rate limited", retry_after_seconds=12.0, status_code=429, error_code="RATE_LIMITED"),
                    "t_429",
                )
                self.assertEqual(r_429["status"], "PAUSED_RATE_LIMIT")

                r_503 = _err_runner(
                    nightwatch_client.NightwatchError("shutdown", retry_after_seconds=120.0, status_code=503, error_code="SERVICE_SHUTDOWN"),
                    "t_503",
                )
                self.assertEqual(r_503["status"], "STOPPED_SERVICE_SHUTDOWN")
            finally:
                cp.close()
                arch.close()

    def test_flow_version_store_causal_poll_visibility_1001_1003_1004(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fvs = rb.FlowVersionStore(Path(td) / "flow_versions.sqlite3")
            try:
                t1001 = datetime(2026, 12, 4, 10, 1, 0, tzinfo=ET).astimezone(UTC).isoformat()
                t1003 = datetime(2026, 12, 4, 10, 3, 0, tzinfo=ET).astimezone(UTC).isoformat()
                t1004 = datetime(2026, 12, 4, 10, 4, 0, tzinfo=ET).astimezone(UTC).isoformat()

                # 10:01 seen at $120k (below $200k threshold)
                r1 = fvs.ingest_aggregate(
                    aggregate_id="agg-001",
                    session_date_et="2026-12-04",
                    contract_symbol="NVDA261211C00200000",
                    premium_usd=120_000.0,
                    occurred_at_utc=t1001,
                    observed_at_utc=t1001,
                    poll_visible_at_utc=t1001,
                    payload={"premium_usd": 120_000.0},
                    source_kind="LIVE_POLL",
                )
                self.assertEqual(r1["version"], 1)
                self.assertIsNone(r1["threshold_crossed_at_utc"])

                # 10:03 grew to $230k on exchange, first observed by 10:04 poll
                r2 = fvs.ingest_aggregate(
                    aggregate_id="agg-001",
                    session_date_et="2026-12-04",
                    contract_symbol="NVDA261211C00200000",
                    premium_usd=230_000.0,
                    occurred_at_utc=t1003,
                    observed_at_utc=t1004,
                    poll_visible_at_utc=t1004,
                    payload={"premium_usd": 230_000.0},
                    source_kind="LIVE_POLL",
                )
                self.assertEqual(r2["version"], 2)
                self.assertEqual(r2["first_seen_at_utc"], t1001)
                self.assertEqual(r2["threshold_crossed_at_utc"], t1004)
                self.assertEqual(r2["poll_visible_at_utc"], t1004)

                # Must NOT be visible at 10:01, 10:02:59, or 10:03:59
                self.assertEqual(fvs.visible_signals_at(as_of_utc=t1001), [])
                self.assertEqual(fvs.visible_signals_at(as_of_utc=t1003), [])
                t100359 = datetime(2026, 12, 4, 10, 3, 59, tzinfo=ET).astimezone(UTC).isoformat()
                self.assertEqual(fvs.visible_signals_at(as_of_utc=t100359), [])

                # Visible strictly at 10:04:00
                vis = fvs.visible_signals_at(as_of_utc=t1004)
                self.assertEqual(len(vis), 1)
                self.assertEqual(vis[0]["version"], 2)
                self.assertEqual(vis[0]["premium_usd"], 230_000.0)
                self.assertFalse(vis[0]["research_only_no_early_entry"])

                # Historical backfill without intermediate tick trail is flagged research_only_no_early_entry
                r_bf = fvs.ingest_aggregate(
                    aggregate_id="agg-hist-002",
                    session_date_et="2026-12-03",
                    contract_symbol="QQQ261211C00600000",
                    premium_usd=350_000.0,
                    occurred_at_utc="2026-12-03T15:00:00+00:00",
                    observed_at_utc="2026-12-12T00:00:00+00:00",
                    poll_visible_at_utc="2026-12-03T15:02:00+00:00",
                    payload={"premium_usd": 350_000.0},
                    source_kind="BACKFILL_AGGREGATE",
                )
                self.assertEqual(r_bf["version"], 1)
                cur = fvs.conn.execute(
                    "SELECT research_only_no_early_entry FROM flow_current_view WHERE aggregate_id = 'agg-hist-002'"
                ).fetchone()
                self.assertEqual(cur["research_only_no_early_entry"], 1)
            finally:
                fvs.close()

    def test_execute_spx_pass1_window_stops_1m_after_1259_and_reuses_cache(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            _create_9d_spx_cache(ws)
            arch = ra.ResearchArchive(ws / "state/research")
            cp = rb.BackfillCheckpointStore(ws / "state/research/backfill_state.sqlite3")
            try:
                api_calls: list[str] = []

                def fake_opener(req, timeout=15):
                    url = req.full_url
                    api_calls.append(url)
                    if url.endswith("/v1/discover"):
                        return _FakeHTTPResponse({"data": {"available": True, "capabilities": ["stocks.bars", "derived.dealer_heatmap_history"], "quota": {"monthly_remaining": 70_180}}})
                    if "/v1/derived/heatmap/SPX/history" in url:
                        return _FakeHTTPResponse(
                            {
                                "data": [
                                    {
                                        "minute_at": "2026-11-30T14:30:00Z",
                                        "expiration": "2026-11-30",
                                        "spot_usd": 7390.0,
                                        "cells": [{"strike_usd": 7400.0, "net_dealer_gex_usd": 500_000.0}],
                                    }
                                ],
                                "_meta": {},
                            }
                        )
                    if "/v1/stocks/bars/SPX" in url:
                        # 1m bars reaching 12:59 ET on page 0 -> stop early even though next_cursor exists for afternoon!
                        base = datetime(2026, 11, 30, 9, 30, tzinfo=ET)
                        bars = [
                            {
                                "bar_at": (base + timedelta(minutes=m)).astimezone(UTC).isoformat(),
                                "open_usd": 7390.0,
                                "high_usd": 7392.0,
                                "low_usd": 7389.0,
                                "close_usd": 7391.0,
                            }
                            for m in range(210)
                        ]
                        return _FakeHTTPResponse({"data": {"bars": bars, "next_cursor": "afternoon-should-skip"}})
                    raise AssertionError(f"Unexpected URL: {url}")

                cli = nightwatch_client.NightwatchClient(
                    key="k",
                    opener=fake_opener,
                    min_interval_seconds=0.0,
                    max_in_flight=5,
                    sleep_fn=lambda _: None,
                )
                # Refuses without execute=True
                with self.assertRaises(rb.BackfillExecutionDisabledError):
                    rb.execute_spx_pass1_window(
                        cli,
                        arch,
                        cp,
                        start_date="2026-11-30",
                        end_date="2026-12-01",
                        local_root=ws,
                        execute=False,
                    )

                res = rb.execute_spx_pass1_window(
                    cli,
                    arch,
                    cp,
                    start_date="2026-11-30",
                    end_date="2026-12-01",
                    local_root=ws,
                    execute=True,
                )
                self.assertEqual(res["status"], "COMPLETED")
                # Dec 1 is already in 9d cache -> only Nov 30 fetched!
                self.assertEqual(res["cached_days_reused"], 1)
                self.assertEqual(res["target_days_count"], 1)
                self.assertEqual(res["processed_days_count"], 1)
                # Afternoon 1m cursor must NOT be fetched (1 hm call + 1 bar call + 2 discover calls)
                bar_calls = [u for u in api_calls if "/v1/stocks/bars/SPX" in u]
                self.assertEqual(len(bar_calls), 1)
                self.assertEqual(len(arch.read_latest_records(dataset="spx_heatmap_5m_history", session_date_et="2026-11-30")), 1)
                self.assertEqual(len(arch.read_latest_records(dataset="spx_bars_1m_history", session_date_et="2026-11-30")), 210)
            finally:
                cp.close()
                arch.close()

    def test_execute_spx_pass2_entry_screen_dedup_404_skip_and_resume(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "state/research")
            cp = rb.BackfillCheckpointStore(ws / "state/research/backfill_state.sqlite3")
            try:
                calls: list[str] = []

                def fake_opener(req, timeout=15):
                    url = req.full_url
                    calls.append(url)
                    if url.endswith("/v1/discover"):
                        return _FakeHTTPResponse({"data": {"available": True, "capabilities": ["options.contract_at_time"], "quota": {"monthly_remaining": 68_194}}})
                    if "SPXW261204C07335000" in url:
                        return _FakeHTTPResponse(
                            {
                                "data": {
                                    "contract_symbol": "SPXW261204C07335000",
                                    "requested_at": "2026-12-04T15:50:00Z",
                                    "quoted_at": "2026-12-04T15:50:00Z",
                                    "bid_usd": 11.0,
                                    "ask_usd": 11.1,
                                }
                            }
                        )
                    if "SPXW261204C07340000" in url:
                        return _FakeHTTPResponse(
                            {
                                "data": {
                                    "contract_symbol": "SPXW261204C07340000",
                                    "requested_at": "2026-12-04T15:50:00Z",
                                    "quoted_at": "2026-12-04T15:50:00Z",
                                    "bid_usd": 9.3,
                                    "ask_usd": 9.4,
                                }
                            }
                        )
                    raise _http_err(404, {"error": {"code": "NOT_FOUND", "message": "No quote"}})

                cli = nightwatch_client.NightwatchClient(
                    key="k",
                    opener=fake_opener,
                    min_interval_seconds=0.0,
                    max_in_flight=5,
                    sleep_fn=lambda _: None,
                )
                cands = [
                    {
                        "session_date_et": "2026-12-04",
                        "bucket_at": "2026-12-04T15:45:00+00:00",
                        "decision_now_utc": "2026-12-04T15:50:00+00:00",
                        "chosen_side": "CALL_CREDIT",
                        "short_symbol": "SPXW261204C07335000",
                        "long_symbol": "SPXW261204C07340000",
                    },
                    {
                        "session_date_et": "2026-12-03",
                        "bucket_at": "2026-12-03T16:00:00+00:00",
                        "decision_now_utc": "2026-12-03T16:05:00+00:00",
                        "chosen_side": "PUT_CREDIT",
                        "short_symbol": "SPXW261203P07380000",
                        "long_symbol": "SPXW261203P07375000",
                    },
                ]
                res = rb.execute_spx_pass2_entry_screen(
                    cli,
                    arch,
                    cp,
                    cands,
                    execute=True,
                )
                self.assertEqual(res["status"], "PARTIAL")
                self.assertEqual(res["fetched_ok"], 2)
                self.assertEqual(res["skipped_404_or_403"], 2)

                # Re-running reuses all 4 checkpoints with 0 option quote calls
                calls.clear()
                res2 = rb.execute_spx_pass2_entry_screen(
                    cli,
                    arch,
                    cp,
                    cands,
                    execute=True,
                )
                self.assertEqual(res2["reused_from_checkpoint"], 4)
                self.assertEqual(res2["fetched_ok"], 0)
            finally:
                cp.close()
                arch.close()

    def test_r0_06_flow_revision_below_threshold_never_resurrects_v1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fvs = rb.FlowVersionStore(Path(td) / "flow_ver.sqlite3")
            try:
                t1001 = "2026-12-04T15:01:00+00:00"
                t1004 = "2026-12-04T15:04:00+00:00"
                t1005 = "2026-12-04T15:05:00+00:00"
                t1006 = "2026-12-04T15:06:00+00:00"

                # v1 crosses threshold at 10:04 ($230k)
                fvs.ingest_aggregate(
                    aggregate_id="agg-rev",
                    session_date_et="2026-12-04",
                    contract_symbol="NVDA261211C00200000",
                    premium_usd=230_000.0,
                    occurred_at_utc=t1001,
                    observed_at_utc=t1004,
                    poll_visible_at_utc=t1004,
                    payload={"premium_usd": 230_000.0},
                    source_kind="LIVE_POLL",
                )
                self.assertEqual(len(fvs.visible_signals_at(as_of_utc=t1005)), 1)

                # v2 revised down to $120k (below $200k threshold) at 10:06
                fvs.ingest_aggregate(
                    aggregate_id="agg-rev",
                    session_date_et="2026-12-04",
                    contract_symbol="NVDA261211C00200000",
                    premium_usd=120_000.0,
                    occurred_at_utc=t1001,
                    observed_at_utc=t1006,
                    poll_visible_at_utc=t1006,
                    payload={"premium_usd": 120_000.0},
                    source_kind="LIVE_POLL",
                )
                # At 10:06, querying must see v2 ($120k < $200k) and NEVER resurrect v1!
                self.assertEqual(fvs.visible_signals_at(as_of_utc=t1006), [])
                # Earlier causal query at 10:05 still sees v1
                self.assertEqual(len(fvs.visible_signals_at(as_of_utc=t1005)), 1)

                # Live poll cannot have poll_visible_at < observed_at
                with self.assertRaises(rb.BackfillError):
                    fvs.ingest_aggregate(
                        aggregate_id="agg-bad-time",
                        session_date_et="2026-12-04",
                        contract_symbol="NVDA261211C00200000",
                        premium_usd=250_000.0,
                        occurred_at_utc=t1001,
                        observed_at_utc=t1006,
                        poll_visible_at_utc=t1005,
                        payload={"premium_usd": 250_000.0},
                        source_kind="LIVE_POLL",
                    )

                # Backfill research_only excluded by default, visible only when include_research_only=True
                fvs.ingest_aggregate(
                    aggregate_id="agg-bf",
                    session_date_et="2026-12-04",
                    contract_symbol="QQQ261211C00600000",
                    premium_usd=350_000.0,
                    occurred_at_utc=t1001,
                    observed_at_utc=t1006,
                    poll_visible_at_utc=t1004,
                    payload={"premium_usd": 350_000.0},
                    source_kind="BACKFILL_AGGREGATE",
                )
                self.assertEqual(fvs.visible_signals_at(as_of_utc=t1006), [])
                self.assertEqual(len(fvs.visible_signals_at(as_of_utc=t1006, include_research_only=True)), 1)
            finally:
                fvs.close()

    def test_r1_03_atomic_reservation_concurrency_and_crash_pending_reconcile(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            db_path = ws / "state/research/backfill_state.sqlite3"
            cp1 = rb.BackfillCheckpointStore(db_path)
            cp2 = rb.BackfillCheckpointStore(db_path)
            arch = ra.ResearchArchive(ws / "state/research")
            try:
                pol = rb.BudgetPolicy(spx_pilot_cap=20, spx_cap=20, total_research_cap=20, online_reserve=0, emergency_reserve=0)
                # Pre-spend 10 -> 10 remaining in pilot budget; two contenders race for 10 units each
                r0 = cp1.reserve_units_atomic(run_id="r0", bucket="SPX", task_key="pre", units=10, monthly_remaining_snapshot=50, policy=pol, pilot=True)
                self.assertTrue(r0["reserved"])
                cp1.confirm_reservation(r0["entry_id"], actual_units=10, monthly_remaining_after=40)

                r1 = cp1.reserve_units_atomic(run_id="r1", bucket="SPX", task_key="t1", units=10, monthly_remaining_snapshot=40, policy=pol, pilot=True)
                r2 = cp2.reserve_units_atomic(run_id="r2", bucket="SPX", task_key="t2", units=10, monthly_remaining_snapshot=40, policy=pol, pilot=True)
                self.assertTrue(r1["reserved"])
                self.assertFalse(r2["reserved"])
                self.assertEqual(r2["reason"], "BUDGET_EXHAUSTED")
                self.assertEqual(cp1.spent_by_bucket()["SPX"], 20)
                cp1.release_reservation(r1["entry_id"], notes="cleanup")

                # Simulate crash after HTTP response received during archive write -> PENDING_RECONCILE
                def fake_opener(req, timeout=15):
                    url = req.full_url
                    if url.endswith("/v1/discover"):
                        return _FakeHTTPResponse({"data": {"available": True, "quota": {"monthly_remaining": 40}}})
                    return _FakeHTTPResponse({"data": {"items": [{"minute_at": "2026-12-04T14:30:00Z"}]}})

                cli = nightwatch_client.NightwatchClient(key="k", opener=fake_opener, min_interval_seconds=0.0, sleep_fn=lambda _: None)
                runner = rb.BackfillRunner(cli, arch, cp1, policy=pol, sleep_fn=lambda _: None)
                runner.preflight_discover(execute=True)

                def exploding_record(_row, _p):
                    raise RuntimeError("disk write failed after HTTP 200")

                with self.assertRaises(RuntimeError):
                    runner.run_paginated_task(
                        execute=True,
                        task_key="crash_task",
                        bucket="SPX",
                        dataset="spx_heatmap_5m_history",
                        session_date_et="2026-12-04",
                        ticker="SPX",
                        fetch_page=lambda _cur: cli.heatmap_history("SPX", {}),
                        estimated_units_per_page=10,
                        make_record=exploding_record,
                        pilot=True,
                    )
                pending = cp1.pending_reconcile_rows()
                self.assertEqual(len(pending), 1)
                self.assertEqual(pending[0]["status"], "PENDING_RECONCILE")
                plan = rb.plan_backfill("2026-12-04", "2026-12-04", monthly_remaining=None, local_root=ws)
                self.assertTrue(any(x.startswith("UNRECONCILED_RESERVATIONS:1") for x in plan["unknown_or_pending_items"]))
            finally:
                cp1.close()
                cp2.close()
                arch.close()

    def test_r1_04_endpoint_capabilities_403_pause_recovery_and_404_partial(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "state/research")
            cp = rb.BackfillCheckpointStore(ws / "state/research/backfill_state.sqlite3")
            try:
                state = {"cap_ok": False, "allow_quote": False}

                def fake_opener(req, timeout=15):
                    url = req.full_url
                    if url.endswith("/v1/discover"):
                        return _FakeHTTPResponse(
                            {
                                "data": {
                                    "available": True,
                                    "quota": {"monthly_remaining": 68_000},
                                    "capabilities_detail": {
                                        "options.options_contract_at_time": {"available": state["cap_ok"]},
                                        "derived.dealer_heatmap_history": {"available": True},
                                    },
                                }
                            }
                        )
                    if not state["allow_quote"]:
                        raise _http_err(403, {"error": {"code": "FORBIDDEN", "message": "Upgrade tier required"}})
                    return _FakeHTTPResponse(
                        {
                            "data": {
                                "contract_symbol": "SPXW261204C07335000" if "C07335000" in url else "SPXW261204C07340000",
                                "requested_at": "2026-12-04T15:50:00Z",
                                "quoted_at": "2026-12-04T15:50:00Z",
                                "bid_usd": 11.0,
                                "ask_usd": 11.1,
                            }
                        }
                    )

                cli = nightwatch_client.NightwatchClient(key="k", opener=fake_opener, min_interval_seconds=0.0, sleep_fn=lambda _: None)
                cands = [
                    {
                        "session_date_et": "2026-12-04",
                        "bucket_at": "2026-12-04T15:45:00+00:00",
                        "decision_now_utc": "2026-12-04T15:50:00+00:00",
                        "chosen_side": "CALL_CREDIT",
                        "short_symbol": "SPXW261204C07335000",
                        "long_symbol": "SPXW261204C07340000",
                    }
                ]
                # 1. Endpoint preflight rejects unavailable command
                with self.assertRaises(rb.BackfillPermissionError):
                    rb.execute_spx_pass2_entry_screen(cli, arch, cp, cands, execute=True)

                # 2. Discover allows command, but endpoint itself returns 403 -> PAUSED_PERMISSION_403 (never COMPLETED)
                state["cap_ok"] = True
                r_403 = rb.execute_spx_pass2_entry_screen(cli, arch, cp, cands, execute=True)
                self.assertEqual(r_403["status"], "PAUSED_PERMISSION_403")
                self.assertEqual(cp.spent_by_bucket().get("SPX", 0), 0)

                # 3. Without retry_paused_permission=True, rerun stays PAUSED_PERMISSION_403 without hitting API
                r_still_paused = rb.execute_spx_pass2_entry_screen(cli, arch, cp, cands, execute=True)
                self.assertEqual(r_still_paused["status"], "PAUSED_PERMISSION_403")
                self.assertEqual(r_still_paused["fetched_ok"], 0)

                # 4. After permission recovers + retry_paused_permission=True, it completes
                state["allow_quote"] = True
                r_rec = rb.execute_spx_pass2_entry_screen(cli, arch, cp, cands, execute=True, retry_paused_permission=True)
                self.assertEqual(r_rec["status"], "COMPLETED")
                self.assertEqual(r_rec["fetched_ok"], 2)
            finally:
                cp.close()
                arch.close()

    def test_r2_01_unknown_quota_and_incremental_archive_deduction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            plan_unk = rb.plan_backfill("2026-12-03", "2026-12-04", monthly_remaining=None, local_root=ws)
            self.assertEqual(plan_unk["monthly_remaining_input"], "UNKNOWN_REQUIRES_DISCOVER")
            self.assertIsNone(plan_unk["available_research_headroom"])
            self.assertIn("UNKNOWN_MONTHLY_QUOTA_REQUIRES_DISCOVER", plan_unk["unknown_or_pending_items"])
            md = rb.render_plan_markdown(plan_unk)
            self.assertIn("UNKNOWN_REQUIRES_DISCOVER", md)

            # Archive 1 full day of Heatmap + 1m bars -> incremental cost must drop below first_time_full_cost
            arch = ra.ResearchArchive(ws / "state/research")
            try:
                day = "2026-12-03"
                items = [
                    {
                        "record_key": f"spx_heatmap_5m_history:{day}:b{k}",
                        "dataset": "spx_heatmap_5m_history",
                        "session_date_et": day,
                        "ticker": "SPX",
                        "event_at_utc": (datetime(2026, 12, 3, 14, 30, tzinfo=UTC) + timedelta(minutes=5 * k)).isoformat(),
                        "payload": {"spot_usd": 7400.0},
                    }
                    for k in range(42)
                ] + [
                    {
                        "record_key": f"spx_bars_1m_history:{day}:m{k}",
                        "dataset": "spx_bars_1m_history",
                        "session_date_et": day,
                        "ticker": "SPX",
                        "event_at_utc": (datetime(2026, 12, 3, 14, 30, tzinfo=UTC) + timedelta(minutes=k)).isoformat(),
                        "payload": {"close_usd": 7400.0},
                    }
                    for k in range(210)
                ]
                arch.append_records(items)
            finally:
                arch.close()

            plan_inc = rb.plan_backfill("2026-12-03", "2026-12-04", monthly_remaining=67_732, local_root=ws)
            self.assertLess(
                plan_inc["incremental_remaining_cost"]["spx_pass1_total_gap_units"],
                plan_inc["first_time_full_cost"],
            )

    def test_r1_02_flow_history_backfill_and_peripheral_tiered_sampling(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            arch = ra.ResearchArchive(ws / "state/research")
            cp = rb.BackfillCheckpointStore(ws / "state/research/backfill_state.sqlite3")
            fvs = rb.FlowVersionStore(ws / "state/research/flow_versions.sqlite3")
            try:
                flow_calls: list[str] = []

                def fake_opener(req, timeout=15):
                    url = req.full_url
                    flow_calls.append(url)
                    if url.endswith("/v1/discover"):
                        return _FakeHTTPResponse(
                            {
                                "data": {
                                    "available": True,
                                    "quota": {"monthly_remaining": 67_000},
                                    "capabilities_detail": {"flow.flow_trades": {"available": True}},
                                }
                            }
                        )
                    if "date=2026-10-01" in url or "date=2026-10-02" in url:
                        if "date=2026-10-01" in url:
                            raise _http_err(404, {"error": {"code": "DATA_UNAVAILABLE", "message": "before earliest", "earliest_date": "2026-10-02"}})
                    return _FakeHTTPResponse(
                        {
                            "data": {
                                "items": [
                                    {
                                        "aggregate_id": "agg-hist-1",
                                        "contract_symbol": "QQQ261009C00500000",
                                        "premium_usd": 310_000.0,
                                        "occurred_at_utc": "2026-10-02T14:40:00+00:00",
                                        "poll_visible_at_utc": "2026-10-02T14:41:00+00:00",
                                    }
                                ]
                            }
                        }
                    )

                cli = nightwatch_client.NightwatchClient(
                    key="k",
                    opener=fake_opener,
                    min_interval_seconds=0.0,
                    max_in_flight=1,
                    sleep_fn=lambda _: None,
                )
                bf_res = rb.execute_flow_history_backfill(
                    cli,
                    arch,
                    cp,
                    fvs,
                    start_date="2026-10-01",
                    end_date="2026-10-02",
                    execute=True,
                )
                self.assertEqual(bf_res["status"], "PARTIAL")
                self.assertEqual(bf_res["earliest_date_discovered"], "2026-10-02")
                self.assertEqual(bf_res["flow_versions_written"], 1)
                # Backfill rows marked research_only_no_early_entry=True
                self.assertEqual(fvs.visible_signals_at(as_of_utc="2026-10-02T15:00:00+00:00"), [])
                self.assertEqual(len(fvs.visible_signals_at(as_of_utc="2026-10-02T15:00:00+00:00", include_research_only=True)), 1)

                # Junkman #3 offline peripheral tiered sampling simulator
                # Archive SPX (must be excluded), NVDA (open position -> excluded), QQQ & META (peripheral)
                sim_recs = []
                base_et = datetime(2026, 12, 4, 11, 30, tzinfo=ET)
                for m in range(0, 30, 5):  # 11:30..11:55 (6 buckets)
                    ev = (base_et + timedelta(minutes=m)).astimezone(UTC).isoformat()
                    for tk, gex in (("SPX", 9_000_000.0), ("NVDA", 5_000_000.0), ("QQQ", 2_000_000.0 if m != 5 else 8_000_000.0), ("META", 3_000_000.0)):
                        sim_recs.append(
                            {
                                "ticker": tk,
                                "event_at_utc": ev,
                                "payload": {
                                    "ticker": tk,
                                    "generated_at": ev,
                                    "cells": [{"strike_usd": 100.0, "net_dealer_gex_usd": gex}],
                                },
                            }
                        )
                sim10 = rb.simulate_peripheral_tiered_sampling(
                    sim_recs,
                    midday_interval_min=10,
                    open_position_tickers=("NVDA",),
                )
                self.assertEqual(sim10["excluded_core_tickers"], ["NVDA", "SPX"])
                self.assertEqual(sim10["skipped_core_records"], 12)
                self.assertEqual(sim10["baseline_calls"], 12)
                self.assertEqual(sim10["tiered_calls"], 6)
                self.assertEqual(sim10["calls_saved"], 6)
                self.assertGreater(sim10["missed_signal_candidates"], 0)
                self.assertGreater(sim10["rank_changes"], 0)

                sim15 = rb.simulate_peripheral_tiered_sampling(
                    sim_recs,
                    midday_interval_min=15,
                    open_position_tickers=("NVDA",),
                )
                self.assertEqual(sim15["tiered_calls"], 4)
            finally:
                fvs.close()
                cp.close()
                arch.close()


if __name__ == "__main__":
    unittest.main()
