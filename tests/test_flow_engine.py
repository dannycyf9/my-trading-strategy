import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import discord_notifier
import flow_monitor
from flow_paper import FlowBook, FlowBookError, MAX_OPEN_MAIN, MAX_OPEN_F1_SHADOW
from flow_strategy import (
    FlowAlert,
    FlowConfig,
    classify_gex_3d,
    compute_flow_quantity,
    evaluate_flow_exit,
    execution_gate,
    extract_flow_rows,
    hard_filter,
    normalize_flow_trade,
    parse_occ_symbol,
)
from nightwatch_client import NightwatchClient

ET = ZoneInfo("America/New_York")


def _sample_heatmap(
    now_et: datetime,
    *,
    ticker: str = "NVDA",
    spot: float = 100.0,
    exp: str = "2026-12-18",
    cells: list[dict] | None = None,
    bucket_at: datetime | None = None,
) -> dict:
    if cells is None:
        cells = [
            {"strike_usd": 92.0, "expiration": exp, "net_dealer_gex_usd": 700_000.0},
            {"strike_usd": 99.0, "expiration": exp, "net_dealer_gex_usd": 800_000.0},
            {"strike_usd": 102.0, "expiration": exp, "net_dealer_gex_usd": -1_000_000.0},
            {"strike_usd": 110.0, "expiration": exp, "net_dealer_gex_usd": 700_000.0},
        ]
    b_dt = bucket_at or (now_et - timedelta(minutes=6))
    return {
        "data": {
            "ticker": ticker,
            "spot_usd": spot,
            "bucket_at": b_dt.isoformat(),
            "generated_at": (b_dt + timedelta(minutes=5)).isoformat(),
            "cells": cells,
        }
    }


def _sample_flow_row(now_et: datetime, **overrides) -> dict:
    row = {
        "aggregate_id": "agg-nvda-001",
        "kind": "order",
        "contract_symbol": "O:NVDA261218C00105000",
        "side": "AA",
        "contracts": 500,
        "premium_usd": 260_000.0,
        "avg_price_usd": 5.20,
        "occurred_at": (now_et - timedelta(seconds=30)).isoformat(),
    }
    row.update(overrides)
    return row


class FakeFlowClient(NightwatchClient):
    def __init__(self, flow_payloads: list[dict], quotes_map: dict[str, dict], heatmaps: dict[str, dict] | None = None):
        self._key = "fake-test-key"
        self._opener = None
        self._min_interval = 0.0
        self._last_request = 0.0
        self.monthly_remaining = 95_000
        self.flow_payloads = list(flow_payloads)
        self.quotes_map = quotes_map
        self.heatmaps = heatmaps or {}
        self.calls: list[tuple[str, object]] = []

    def flow_trades(self, params: dict | None = None) -> dict:
        if params and "limit" in params and not (1 <= int(params["limit"]) <= 25):
            raise ValueError("limit out of bounds")
        self.calls.append(("flow_trades", params))
        if self.flow_payloads:
            return self.flow_payloads.pop(0)
        return {"data": []}

    def heatmap_snapshot_for(self, ticker: str) -> dict:
        self.calls.append(("heatmap", ticker))
        return self.heatmaps[ticker]

    def option_quotes_batch(self, contracts: list[str]) -> dict:
        self.calls.append(("quotes", tuple(contracts)))
        quotes = [self.quotes_map[c] for c in contracts if c in self.quotes_map]
        return {"data": {"quotes": quotes}, "_meta": {"stale": False}}


class FlowEngineTests(unittest.TestCase):
    def setUp(self):
        self.now_et = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)
        self.cfg = FlowConfig()

    def test_occ_parsing_and_normalize_flow_trade(self):
        tk, exp, right, strike = parse_occ_symbol("O:NVDA261218C00105000")
        self.assertEqual((tk, exp, right, strike), ("NVDA", "2026-12-18", "C", 105.0))
        self.assertEqual(parse_occ_symbol("AAPL261218P00220000"), ("AAPL", "2026-12-18", "P", 220.0))
        with self.assertRaises(ValueError):
            parse_occ_symbol("INVALID")

        # Valid AA single-leg order with avg fallback
        row = _sample_flow_row(self.now_et, avg_price_usd=None, contracts=400, premium_usd=220_000.0)
        alert = normalize_flow_trade(row, self.now_et)
        self.assertIsNotNone(alert)
        assert alert is not None
        self.assertEqual(alert.ticker, "NVDA")
        self.assertEqual(alert.contract_symbol, "NVDA261218C00105000")
        self.assertAlmostEqual(alert.avg_price_usd, 5.50)
        self.assertEqual(alert.dte, 17)

        # Reject multi-leg package & Bid print
        self.assertIsNone(normalize_flow_trade(_sample_flow_row(self.now_et, kind="package"), self.now_et))
        self.assertIsNone(normalize_flow_trade(_sample_flow_row(self.now_et, side="B"), self.now_et))
        # Reject naive timestamp
        self.assertIsNone(
            normalize_flow_trade(_sample_flow_row(self.now_et, occurred_at="2026-12-01T10:29:00"), self.now_et)
        )
        # extract_flow_rows handles dict/list shapes
        self.assertEqual(len(extract_flow_rows({"data": {"rows": [row]}})), 1)
        self.assertEqual(len(extract_flow_rows({"data": [row]})), 1)

    def test_hard_filter_layer1_gates(self):
        alert = normalize_flow_trade(_sample_flow_row(self.now_et), self.now_et)
        assert alert is not None
        self.assertIsNone(hard_filter(alert, self.cfg, self.now_et))

        # Blacklist
        spx = FlowAlert(**{**alert.__dict__, "ticker": "SPXW"})
        self.assertEqual(hard_filter(spx, self.cfg, self.now_et), "黑名单")
        # Low avg price
        cheap = FlowAlert(**{**alert.__dict__, "avg_price_usd": 1.75})
        self.assertIn("单价", hard_filter(cheap, self.cfg, self.now_et) or "")
        # DTE < 2 or > 45
        dte0 = FlowAlert(**{**alert.__dict__, "dte": 1})
        self.assertIn("DTE", hard_filter(dte0, self.cfg, self.now_et) or "")
        dte46 = FlowAlert(**{**alert.__dict__, "dte": 46})
        self.assertEqual(hard_filter(dte46, self.cfg, self.now_et), "DTE不在2-45")
        dte45 = FlowAlert(**{**alert.__dict__, "dte": 45})
        self.assertIsNone(hard_filter(dte45, self.cfg, self.now_et))
        # Premium < 200k
        small = FlowAlert(**{**alert.__dict__, "premium_usd": 180_000.0})
        self.assertIn("权利金", hard_filter(small, self.cfg, self.now_et) or "")
        # Stale age > 300s
        old = FlowAlert(**{**alert.__dict__, "occurred_at_et": self.now_et - timedelta(seconds=350)})
        self.assertIn("告警已过", hard_filter(old, self.cfg, self.now_et) or "")

    def test_classify_gex_3d_springboard_cliff_and_anchor_room(self):
        # Springboard: pos=99 (< spot=100) < neg=102, thin path to dominant wall -102
        hm_spring = _sample_heatmap(self.now_et, spot=100.0)
        res = classify_gex_3d(
            hm_spring, right="C", strike=105.0, expiration="2026-12-18",
            dte=17, now_et=self.now_et, cfg=self.cfg,
        )
        self.assertTrue(res.ok)
        self.assertEqual(res.structure, "跳板")
        self.assertEqual((res.dom_sign, res.dom_side), ("-", "上"))
        self.assertEqual(res.path_density_label, "薄")
        self.assertEqual(res.label, "GEX 跳板结构 | 主导墙-上 | 路径薄")
        self.assertTrue(res.anchor_room_ok)
        self.assertEqual(res.anchor_permission, "可执行")

        # Cliff: pos=101 (> spot=100) > neg=98, and ANCHOR opposing wall < 1% away (100.8 vs 100.0)
        hm_cliff = _sample_heatmap(
            self.now_et,
            spot=100.0,
            cells=[
                {"strike_usd": 100.8, "expiration": "2026-12-18", "net_dealer_gex_usd": 900_000.0},
                {"strike_usd": 98.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -500_000.0},
            ],
        )
        res2 = classify_gex_3d(
            hm_cliff, right="C", strike=102.0, expiration="2026-12-18",
            dte=17, now_et=self.now_et, cfg=self.cfg,
        )
        self.assertTrue(res2.ok)
        self.assertEqual(res2.structure, "悬崖")
        self.assertFalse(res2.anchor_room_ok)
        self.assertEqual(res2.anchor_permission, "剩余空间不足")

        # Stale heatmap fails cleanly
        stale_hm = {
            "data": {
                "spot_usd": 100.0,
                "generated_at": (self.now_et - timedelta(minutes=20)).isoformat(),
                "cells": hm_spring["data"]["cells"],
            }
        }
        res_stale = classify_gex_3d(
            stale_hm, right="C", strike=105.0, expiration="2026-12-18",
            dte=17, now_et=self.now_et, cfg=self.cfg,
        )
        self.assertFalse(res_stale.ok)

    def test_execution_gate_and_sizing(self):
        alert = normalize_flow_trade(_sample_flow_row(self.now_et, avg_price_usd=5.00), self.now_et)
        assert alert is not None

        # Valid ask below alert avg (F1=True)
        q_ok = {
            "contract_symbol": alert.contract_symbol,
            "bid_usd": 4.75,
            "ask_usd": 4.90,
            "quoted_at": (self.now_et - timedelta(seconds=3)).isoformat(),
        }
        g_ok = execution_gate(alert, q_ok, self.now_et, self.cfg)
        self.assertTrue(g_ok.ok)
        self.assertEqual(g_ok.fill_ask_usd, 4.90)
        self.assertTrue(g_ok.f1_below_avg)

        # Wide spread > 10% rejected
        q_wide = {
            "contract_symbol": alert.contract_symbol,
            "bid_usd": 4.00,
            "ask_usd": 5.00,
            "quoted_at": self.now_et.isoformat(),
        }
        self.assertFalse(execution_gate(alert, q_wide, self.now_et, self.cfg).ok)

        # Chase > +10% rejected
        q_chase = {
            "contract_symbol": alert.contract_symbol,
            "bid_usd": 5.45,
            "ask_usd": 5.60,
            "quoted_at": self.now_et.isoformat(),
        }
        self.assertFalse(execution_gate(alert, q_chase, self.now_et, self.cfg).ok)

        # Sizing checks
        self.assertEqual(compute_flow_quantity(5.00, self.cfg), 3)
        self.assertEqual(compute_flow_quantity(16.00, self.cfg), 1)
        self.assertEqual(compute_flow_quantity(22.00, self.cfg), 0)

    def test_exit_rules_two_tick_stop_trailing_and_early_close(self):
        pos = {
            "entry_ask_usd": 5.00,
            "peak_bid_usd": 5.00,
            "stop_hits": 0,
            "trailing_armed": 0,
            "expiration": "2026-12-18",
            "session_date_et": "2026-12-01",
        }
        # 1st -22% tick -> HOLD with stop_hits=1
        d1 = evaluate_flow_exit(pos, 3.90, self.now_et, self.cfg)
        self.assertFalse(d1.should_exit)
        self.assertEqual(d1.next_stop_hits, 1)

        # Recovery tick -> resets stop_hits to 0
        pos_breach1 = {**pos, "stop_hits": d1.next_stop_hits}
        d_rec = evaluate_flow_exit(pos_breach1, 4.40, self.now_et, self.cfg)
        self.assertFalse(d_rec.should_exit)
        self.assertEqual(d_rec.next_stop_hits, 0)

        # 2nd consecutive breach -> HARD_STOP_20PCT
        d2 = evaluate_flow_exit(pos_breach1, 3.85, self.now_et, self.cfg)
        self.assertTrue(d2.should_exit)
        self.assertEqual(d2.reason, "HARD_STOP_20PCT")

        # +60% peak arms trailing -> floor at +40% (+60% - 20pp) -> bid 6.95 <= 7.00 triggers TRAILING_STOP_20PP
        pos_trail = {**pos, "peak_bid_usd": 8.00, "trailing_armed": 1}
        d_trail = evaluate_flow_exit(pos_trail, 6.95, self.now_et, self.cfg)
        self.assertTrue(d_trail.should_exit)
        self.assertEqual(d_trail.reason, "TRAILING_STOP_20PP")

        # Regular EOD 15:40 ET flatten (MOC shield)
        eod_regular = datetime(2026, 12, 1, 15, 40, 0, tzinfo=ET)
        self.assertEqual(evaluate_flow_exit(pos, 5.10, eod_regular, self.cfg).reason, "EOD_FLATTEN")

        # Wide spread Stops-on-Hold pauses -20% stop
        wide_hold = evaluate_flow_exit(pos, 3.80, self.now_et + timedelta(minutes=10), self.cfg, ask_usd=5.20)
        self.assertFalse(wide_hold.should_exit)
        self.assertEqual(wide_hold.reason, "HOLD_STOPS_ON_HOLD")

        # NYSE Early-Close 12:40 ET flatten (Day after Thanksgiving 2026-11-27 & Christmas Eve 2026-12-24)
        eod_early_1 = datetime(2026, 11, 27, 12, 40, 0, tzinfo=ET)
        pos_early1 = {**pos, "session_date_et": "2026-11-27"}
        self.assertEqual(evaluate_flow_exit(pos_early1, 5.10, eod_early_1, self.cfg).reason, "EOD_FLATTEN")

        eod_early_2 = datetime(2026, 12, 24, 12, 40, 0, tzinfo=ET)
        pos_early2 = {**pos, "session_date_et": "2026-12-24", "expiration": "2026-12-31"}
        self.assertEqual(evaluate_flow_exit(pos_early2, 5.10, eod_early_2, self.cfg).reason, "EOD_FLATTEN")

        # OPRA excluded condition & conviction tiering
        from flow_strategy import classify_flow_conviction
        stock_tied = _sample_flow_row(self.now_et)
        stock_tied["condition_code"] = "k"
        self.assertIsNone(normalize_flow_trade(stock_tied, self.now_et))
        conv_std = classify_flow_conviction(normalize_flow_trade(_sample_flow_row(self.now_et), self.now_et))
        self.assertEqual(conv_std["conviction_tier"], "STANDARD")
        self.assertEqual(conv_std["conviction_weight"], 1.00)
        conv_iso = classify_flow_conviction(
            normalize_flow_trade(
                _sample_flow_row(self.now_et, has_sweep=True, session_volume=800, open_interest=200),
                self.now_et,
            )
        )
        self.assertEqual(conv_iso["conviction_tier"], "ISO_OPENING")
        self.assertEqual(conv_iso["conviction_weight"], 1.50)

        # DTE <= 1 exit
        next_day_exp = datetime(2026, 12, 17, 10, 0, 0, tzinfo=ET)
        self.assertEqual(evaluate_flow_exit(pos, 5.10, next_day_exp, self.cfg).reason, "DTE_EXIT")

    def test_flow_book_main_f1_shadow_fees_and_loss_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "flow_book.sqlite3"
            book = FlowBook(db_path)
            try:
                alert = normalize_flow_trade(_sample_flow_row(self.now_et), self.now_et)
                assert alert is not None
                gex = classify_gex_3d(
                    _sample_heatmap(self.now_et),
                    right="C", strike=105.0, expiration="2026-12-18",
                    dte=17, now_et=self.now_et, cfg=self.cfg,
                )
                quote = {"bid_usd": 4.90, "ask_usd": 5.00, "quoted_at": self.now_et.isoformat()}
                gate = execution_gate(alert, quote, self.now_et, self.cfg)

                main_pos = book.open_position(
                    ledger="MAIN", alert=alert, gate=gate, gex=gex, quantity=2, now_et=self.now_et
                )
                self.assertEqual(main_pos["entry_fee_usd"], 1.30)
                self.assertEqual(main_pos["conviction_tier"], "STANDARD")

                # Same ticker+right rejected for capacity -> routed to F1_SHADOW
                cap_why = book.check_main_capacity(
                    "2026-12-01", "NVDA", "C", "NVDA261218C00110000"
                )
                self.assertEqual(cap_why, "同标的同方向已有仓")
                alert2 = FlowAlert(**{**alert.__dict__, "contract_symbol": "NVDA261218C00110000", "aggregate_id": "agg-2"})
                f1_pos = book.open_position(
                    ledger="F1_SHADOW", alert=alert2, gate=gate, gex=gex,
                    quantity=1, now_et=self.now_et, reject_reason=cap_why,
                )
                self.assertEqual(f1_pos["quantity"], 1)
                self.assertEqual(f1_pos["entry_fee_usd"], 0.65)

                # Close MAIN with $200 gross profit -> net $200 - $2.60 fees = $197.40
                closed = book.close_position(
                    main_pos["position_id"], exit_bid_usd=6.00, exit_reason="TRAILING_STOP_20PP", now_et=self.now_et
                )
                self.assertEqual(closed["net_pnl_usd"], 197.40)

                summary = book.summary("2026-12-01")
                self.assertEqual(summary["main"]["closed_count"], 1)
                self.assertEqual(summary["main"]["net_pnl_usd"], 197.40)
                self.assertIn("STANDARD", summary["main"]["by_conviction_tier"])
                self.assertEqual(summary["f1_shadow"]["open_count"], 1)
            finally:
                book.close()

    def test_monitor_shared_cache_end_to_end_and_discord_flow_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "gex_buyer_snapshots.sqlite3"
            flow_db = tmp_dir / "flow_book.sqlite3"
            decision_log = tmp_dir / "flow_decisions.jsonl"
            discord_db = tmp_dir / "discord_events.sqlite3"

            # Populate Engine 2 shared snapshot cache for NVDA -> Engine 3 must NOT spend a heatmap unit
            hm_payload = _sample_heatmap(self.now_et, spot=100.0)
            with sqlite3.connect(shared_db) as sconn:
                sconn.execute(
                    "CREATE TABLE snapshots (ticker TEXT NOT NULL, bucket_at TEXT NOT NULL, "
                    "session_date_et TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (ticker, bucket_at))"
                )
                sconn.execute(
                    "INSERT INTO snapshots VALUES (?, ?, ?, ?)",
                    ("NVDA", (self.now_et - timedelta(minutes=6)).isoformat(), "2026-12-01", json.dumps(hm_payload)),
                )
                sconn.commit()
            sconn.close()

            sym = "NVDA261218C00105000"
            row = _sample_flow_row(self.now_et, avg_price_usd=5.00)
            quotes_map = {
                sym: {
                    "contract_symbol": sym,
                    "bid_usd": 4.80,
                    "ask_usd": 4.95,
                    "quoted_at": (self.now_et - timedelta(seconds=2)).isoformat(),
                }
            }
            client = FakeFlowClient([{"data": [row]}], quotes_map)
            hm_cache = flow_monitor.HeatmapCache(shared_db=shared_db)
            book = FlowBook(flow_db)
            sent_urls: list[str] = []

            class DummyResp:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return False

                def read(self):
                    return b'{"id": "msg-flow-1"}'

            def fake_opener(req, timeout=20):
                sent_urls.append(req.full_url)
                return DummyResp()

            try:
                scan = flow_monitor.run_flow_scan_cycle(
                    client, book, hm_cache, self.cfg, self.now_et, decision_log_path=decision_log
                )
                self.assertEqual(scan["opened_main"], 1)
                self.assertEqual(scan["shadow_events"][0]["status"], "SHADOW_OPEN")
                # Verify Heatmap API was NOT called because shared cache hit!
                self.assertFalse(any(call[0] == "heatmap" for call in client.calls))
                self.assertTrue(decision_log.exists())

                # Deliver open event via publish_shadow_events to Discord flow channel
                flow_url = "https://discord.com/api/webhooks/111/fake_flow_hook"
                ops_url = "https://discord.com/api/webhooks/222/fake_ops_hook"
                with patch("secrets_loader.DEFAULT_ENV_PATH", tmp_dir / "missing.env"), \
                     patch("secrets_loader.read_keychain", return_value=None), \
                     patch("flow_monitor.deliver", side_effect=lambda ev, channel=None: discord_notifier.deliver(ev, db_path=str(discord_db), opener=fake_opener, channel=channel)), \
                     patch.dict("os.environ", {"DISCORD_FLOW_WEBHOOK_URL": flow_url, "DISCORD_OPS_WEBHOOK_URL": ops_url}, clear=True):
                    flow_monitor.publish_shadow_events(scan["shadow_events"], self.now_et)
                self.assertEqual(len(sent_urls), 1)
                self.assertIn("fake_flow_hook", sent_urls[0])

                # 2 consecutive -25% bid marks close the position and emit SHADOW_CLOSE -> Discord flow channel
                t1 = self.now_et + timedelta(minutes=1)
                quotes_map[sym] = {"contract_symbol": sym, "bid_usd": 3.70, "ask_usd": 3.85, "quoted_at": t1.isoformat()}
                m1 = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t1)
                self.assertEqual(m1["open_count"], 1)

                t2 = self.now_et + timedelta(minutes=2)
                quotes_map[sym] = {"contract_symbol": sym, "bid_usd": 3.65, "ask_usd": 3.80, "quoted_at": t2.isoformat()}
                m2 = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t2)
                self.assertEqual(m2["open_count"], 0)
                self.assertEqual(m2["shadow_events"][0]["status"], "SHADOW_CLOSE")
                self.assertEqual(m2["shadow_events"][0]["exit_reason"], "HARD_STOP_20PCT")

                with patch("secrets_loader.DEFAULT_ENV_PATH", tmp_dir / "missing.env"), \
                     patch("secrets_loader.read_keychain", return_value=None), \
                     patch("flow_monitor.deliver", side_effect=lambda ev, channel=None: discord_notifier.deliver(ev, db_path=str(discord_db), opener=fake_opener, channel=channel)), \
                     patch.dict("os.environ", {"DISCORD_FLOW_WEBHOOK_URL": flow_url, "DISCORD_OPS_WEBHOOK_URL": ops_url}, clear=True):
                    flow_monitor.publish_shadow_events(m2["shadow_events"], t2)
                self.assertEqual(len(sent_urls), 2)
                self.assertIn("fake_flow_hook", sent_urls[1])
            finally:
                book.close()

    def test_mark_quote_freshness_window_and_scan_wall_clock_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "gex_buyer_snapshots.sqlite3"
            flow_db = tmp_dir / "flow_book.sqlite3"
            decision_log = tmp_dir / "flow_decisions.jsonl"
            discord_db = tmp_dir / "discord_events.sqlite3"
            sym = "GRRR261218P00022500"
            row = _sample_flow_row(
                self.now_et,
                aggregate_id="agg-grrr-1",
                contract_symbol=sym,
                avg_price_usd=17.20,
                contracts=14,
                premium_usd=240_800.0,
            )
            # Live quote arrives at cycle_start + 12s while cycle started at self.now_et
            quote_time = self.now_et + timedelta(seconds=12)
            quotes_map = {
                sym: {
                    "contract_symbol": sym,
                    "bid_usd": 17.00,
                    "ask_usd": 17.40,
                    "quoted_at": quote_time.isoformat(),
                }
            }
            grrr_cells = [
                {"strike_usd": 18.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -700_000.0},
                {"strike_usd": 19.5, "expiration": "2026-12-18", "net_dealer_gex_usd": -900_000.0},
                {"strike_usd": 20.5, "expiration": "2026-12-18", "net_dealer_gex_usd": 500_000.0},
            ]
            client = FakeFlowClient(
                [{"data": [row]}],
                quotes_map,
                heatmaps={"GRRR": _sample_heatmap(self.now_et, ticker="GRRR", spot=20.0, cells=grrr_cells)},
            )
            hm_cache = flow_monitor.HeatmapCache(shared_db=shared_db)
            book = FlowBook(flow_db)
            try:
                scan = flow_monitor.run_flow_scan_cycle(
                    client,
                    book,
                    hm_cache,
                    self.cfg,
                    self.now_et,
                    decision_log_path=decision_log,
                    now_fn=lambda: quote_time,
                )
                self.assertEqual(scan["opened_main"], 1)
                self.assertEqual(scan["shadow_events"][0]["status"], "SHADOW_OPEN")

                # Quiet same-session mark quote 600s old marks cleanly without SHADOW_URGENT_REVIEW
                t_quiet = self.now_et + timedelta(minutes=11)
                quotes_map[sym]["quoted_at"] = (t_quiet - timedelta(seconds=600)).isoformat()
                m_quiet = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t_quiet)
                self.assertEqual(m_quiet["shadow_events"], [])

                # >1800s stale mark quote DOES emit SHADOW_URGENT_REVIEW (deduped in 30m buckets)
                quotes_map[sym]["quoted_at"] = (t_quiet - timedelta(seconds=1850)).isoformat()
                m_stale = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t_quiet)
                self.assertEqual(m_stale["shadow_events"][0]["status"], "SHADOW_URGENT_REVIEW")

                # Prior-day mark quote also emits SHADOW_URGENT_REVIEW
                quotes_map[sym]["quoted_at"] = (t_quiet - timedelta(days=1)).isoformat()
                m_prev_day = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t_quiet)
                self.assertEqual(m_prev_day["shadow_events"][0]["status"], "SHADOW_URGENT_REVIEW")
                self.assertIn("not from current session", m_prev_day["shadow_events"][0]["reason"])

                sent_urls: list[str] = []
                class DummyResp:
                    def __enter__(self): return self
                    def __exit__(self, *args): return False
                    def read(self): return b'{"id": "ops-1"}'
                def fake_opener(req, timeout=20):
                    sent_urls.append(req.full_url)
                    return DummyResp()

                ops_url = "https://discord.com/api/webhooks/222/fake_ops_hook"
                with patch("secrets_loader.DEFAULT_ENV_PATH", tmp_dir / "missing.env"), \
                     patch("secrets_loader.read_keychain", return_value=None), \
                     patch("flow_monitor.deliver", side_effect=lambda ev, channel=None: discord_notifier.deliver(ev, db_path=str(discord_db), opener=fake_opener, channel=channel)), \
                     patch.dict("os.environ", {"DISCORD_OPS_WEBHOOK_URL": ops_url}, clear=True):
                    # Two faults in same 30m window (10:41 and 10:56) only send once
                    flow_monitor.publish_shadow_events(m_stale["shadow_events"], self.now_et + timedelta(minutes=11))
                    flow_monitor.publish_shadow_events(m_stale["shadow_events"], self.now_et + timedelta(minutes=26))
                    self.assertEqual(len(sent_urls), 1)
                    # Next 30m bucket (11:01) sends again
                    flow_monitor.publish_shadow_events(m_stale["shadow_events"], self.now_et + timedelta(minutes=31))
                    self.assertEqual(len(sent_urls), 2)
            finally:
                book.close()

    def test_f1_shadow_cap_15_and_selective_ledger_marking(self):
        self.assertEqual(MAX_OPEN_F1_SHADOW, 15)
        with tempfile.TemporaryDirectory() as tmp:
            flow_db = Path(tmp) / "flow_book.sqlite3"
            book = FlowBook(flow_db)
            try:
                gex = classify_gex_3d(
                    _sample_heatmap(self.now_et),
                    right="C", strike=105.0, expiration="2026-12-18",
                    dte=17, now_et=self.now_et, cfg=self.cfg,
                )
                base_alert = normalize_flow_trade(_sample_flow_row(self.now_et), self.now_et)
                assert base_alert is not None
                quote = {"bid_usd": 4.90, "ask_usd": 5.00, "quoted_at": self.now_et.isoformat()}
                gate = execution_gate(base_alert, quote, self.now_et, self.cfg)

                # Open 1 MAIN position
                main_sym = "NVDA261218C00105000"
                book.open_position(
                    ledger="MAIN", alert=base_alert, gate=gate, gex=gex, quantity=1, now_et=self.now_et
                )

                # Open 15 distinct F1_SHADOW positions -> succeeds; 16th -> rejected
                f1_syms: list[str] = []
                for idx in range(MAX_OPEN_F1_SHADOW):
                    strike_k = 110 + idx * 5
                    sym = f"NVDA261218C{strike_k * 1000:08d}"
                    f1_syms.append(sym)
                    a = FlowAlert(**{
                        **base_alert.__dict__,
                        "aggregate_id": f"agg-f1-{idx}",
                        "contract_symbol": sym,
                        "strike_usd": float(strike_k),
                    })
                    book.open_position(
                        ledger="F1_SHADOW", alert=a, gate=gate, gex=gex,
                        quantity=1, now_et=self.now_et, reject_reason="同标的同方向已有仓",
                    )

                extra_a = FlowAlert(**{
                    **base_alert.__dict__,
                    "aggregate_id": "agg-f1-16",
                    "contract_symbol": "NVDA261218C00999000",
                    "strike_usd": 999.0,
                })
                with self.assertRaisesRegex(FlowBookError, "capacity limit"):
                    book.open_position(
                        ledger="F1_SHADOW", alert=extra_a, gate=gate, gex=gex,
                        quantity=1, now_et=self.now_et, reject_reason="同标的同方向已有仓",
                    )

                # Selective mark ledgers=("MAIN",) only quotes MAIN contract
                t_mark = self.now_et + timedelta(minutes=1)
                quotes_map = {
                    s: {"contract_symbol": s, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_mark.isoformat()}
                    for s in [main_sym, *f1_syms]
                }
                client = FakeFlowClient([], quotes_map)

                m_main = flow_monitor.run_flow_mark_cycle(
                    client, book, self.cfg, t_mark, ledgers=("MAIN",)
                )
                self.assertEqual(m_main["open_count"], 16)
                self.assertEqual(m_main["marked_count"], 1)
                self.assertEqual(client.calls[-1], ("quotes", (main_sym,)))

                # ledgers=("MAIN", "F1_SHADOW") marks all 16 open contracts
                m_all = flow_monitor.run_flow_mark_cycle(
                    client, book, self.cfg, t_mark, ledgers=("MAIN", "F1_SHADOW")
                )
                self.assertEqual(m_all["marked_count"], 16)
                self.assertEqual(len(client.calls[-1][1]), 16)

                # Expire lingering F1_SHADOW rows without touching MAIN or polluting CLOSED P&L
                expired = book.expire_unquoted_f1_shadow(now_et=t_mark + timedelta(hours=5))
                self.assertEqual(expired, 15)
                summary = book.summary("2026-12-01")
                self.assertEqual(summary["main"]["open_count"], 1)
                self.assertEqual(summary["f1_shadow"]["open_count"], 0)
                self.assertEqual(summary["f1_shadow"]["closed_count"], 0)
                self.assertEqual(summary["f1_shadow"]["net_pnl_usd"], 0)
            finally:
                book.close()

    def test_scan_short_circuits_over_budget_and_full_capacity_with_zero_extra_api(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "gex_buyer_snapshots.sqlite3"
            flow_db = tmp_dir / "flow_book.sqlite3"
            decision_log = tmp_dir / "flow_decisions.jsonl"
            book = FlowBook(flow_db)
            hm_cache = flow_monitor.HeatmapCache(shared_db=shared_db)
            session = self.now_et.date().isoformat()
            try:
                gex = classify_gex_3d(
                    _sample_heatmap(self.now_et),
                    right="C", strike=105.0, expiration="2026-12-18",
                    dte=17, now_et=self.now_et, cfg=self.cfg,
                )
                base_alert = normalize_flow_trade(_sample_flow_row(self.now_et), self.now_et)
                assert base_alert is not None
                quote = {"bid_usd": 4.90, "ask_usd": 5.00, "quoted_at": self.now_et.isoformat()}
                gate = execution_gate(base_alert, quote, self.now_et, self.cfg)

                # 1) Over-budget avg_price = 45.75 (> $25.00) rejects at sizing with 0 heatmap / 0 quote calls
                expensive_row = _sample_flow_row(
                    self.now_et,
                    aggregate_id="agg-expensive",
                    contract_symbol="AVGO261218P00380000",
                    avg_price_usd=45.75,
                    contracts=200,
                    premium_usd=915_000.0,
                )
                client_exp = FakeFlowClient([{"data": [expensive_row]}], {}, heatmaps={"AVGO": _sample_heatmap(self.now_et)})
                scan_exp = flow_monitor.run_flow_scan_cycle(
                    client_exp, book, hm_cache, self.cfg, self.now_et, decision_log_path=decision_log
                )
                self.assertEqual(scan_exp["rejected"], 1)
                self.assertEqual([c[0] for c in client_exp.calls], ["flow_trades"])
                last_log = json.loads(decision_log.read_text(encoding="utf-8").splitlines()[-1])
                self.assertEqual(last_log["stage"], "sizing")

                # 2) Fill MAIN concurrent limit (5) across distinct tickers and F1_SHADOW open cap (15)
                for idx, m_tk in enumerate(("AAPL", "AMD", "GOOGL", "META", "NFLX")[:MAX_OPEN_MAIN]):
                    sym = f"{m_tk}261218C{(200 + idx * 5) * 1000:08d}"
                    a = FlowAlert(**{**base_alert.__dict__, "ticker": m_tk, "aggregate_id": f"m-{idx}", "contract_symbol": sym})
                    book.open_position(ledger="MAIN", alert=a, gate=gate, gex=gex, quantity=1, now_et=self.now_et)

                last_f1_id = ""
                for idx in range(MAX_OPEN_F1_SHADOW):
                    sym = f"MSFT261218C{(400 + idx * 5) * 1000:08d}"
                    a = FlowAlert(**{**base_alert.__dict__, "ticker": "MSFT", "aggregate_id": f"f-{idx}", "contract_symbol": sym})
                    pos = book.open_position(
                        ledger="F1_SHADOW", alert=a, gate=gate, gex=gex,
                        quantity=1, now_et=self.now_et, reject_reason="持仓已满",
                    )
                    last_f1_id = pos["position_id"]

                self.assertFalse(book.can_accept_any_new_position(session))

                # Full capacity -> scan rejects new alert BEFORE heatmap/quote calls
                new_row = _sample_flow_row(
                    self.now_et,
                    aggregate_id="agg-full-skip",
                    contract_symbol="CRM261218C00300000",
                    avg_price_usd=5.00,
                )
                client_full = FakeFlowClient([{"data": [new_row]}], {}, heatmaps={"CRM": _sample_heatmap(self.now_et)})
                scan_full = flow_monitor.run_flow_scan_cycle(
                    client_full, book, hm_cache, self.cfg, self.now_et, decision_log_path=decision_log
                )
                self.assertEqual(scan_full["rejected"], 1)
                self.assertEqual([c[0] for c in client_full.calls], ["flow_trades"])
                last_log2 = json.loads(decision_log.read_text(encoding="utf-8").splitlines()[-1])
                self.assertEqual(last_log2["stage"], "portfolio_rejected")

                # 3) Closing 1 F1_SHADOW position re-enables accepting new capacity-rejected trades
                book.close_position(last_f1_id, exit_bid_usd=5.10, exit_reason="EOD_FLATTEN", now_et=self.now_et)
                self.assertTrue(book.can_accept_any_new_position(session))
            finally:
                book.close()

    def test_purple_wall_asymmetry_and_squeeze_trap(self):
        # 1) Isolated Above-Spot Purple (Broken Put Wall) penalizes Call & blocks room
        hm_broken = _sample_heatmap(
            self.now_et,
            spot=100.0,
            cells=[
                {"strike_usd": 98.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 300_000.0},
                {"strike_usd": 102.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -1_000_000.0},
            ],
        )
        res_call = classify_gex_3d(
            hm_broken, right="C", strike=103.0, expiration="2026-12-18", dte=17, now_et=self.now_et, cfg=self.cfg
        )
        self.assertEqual(res_call.purple_regime, "ABOVE_BROKEN_PW")
        self.assertFalse(res_call.anchor_room_ok)
        self.assertEqual(res_call.anchor_permission, "破位紫阻警示")
        self.assertLessEqual(res_call.score, 0)

        # 2) Below-Spot Purple->Yellow vacuum channel gives +2 Put boost
        hm_put = _sample_heatmap(
            self.now_et,
            spot=100.0,
            cells=[
                {"strike_usd": 101.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 400_000.0},
                {"strike_usd": 97.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -1_000_000.0},
                {"strike_usd": 93.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 900_000.0},
            ],
        )
        res_put = classify_gex_3d(
            hm_put, right="P", strike=97.0, expiration="2026-12-18", dte=17, now_et=self.now_et, cfg=self.cfg
        )
        self.assertEqual(res_put.purple_regime, "BELOW_VACUUM_YELLOW")
        self.assertGreaterEqual(res_put.score, 2)

        # 3) PLTR-style Above Purple + Outer Yellow warns Put squeeze trap
        hm_pltr = _sample_heatmap(
            self.now_et,
            spot=100.0,
            cells=[
                {"strike_usd": 102.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -1_000_000.0},
                {"strike_usd": 106.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 900_000.0},
            ],
        )
        res_pltr = classify_gex_3d(
            hm_pltr, right="P", strike=99.0, expiration="2026-12-18", dte=17, now_et=self.now_et, cfg=self.cfg
        )
        self.assertEqual(res_pltr.purple_regime, "ABOVE_SQUEEZE_TRAP")
        self.assertIsNotNone(res_pltr.purple_warning)

    def test_fetch_quotes_map_backoff_and_fault_miss_streak_debounce(self):
        class SplitBatchClient:
            def __init__(self):
                self.calls = []

            def option_quotes_batch(self, contracts):
                self.calls.append(tuple(contracts))
                if len(self.calls) == 1:
                    return {"data": {"quotes": [{"contract_symbol": "AAPL261218C00250000", "bid_usd": 3.0}]}, "_meta": {"stale": False}}
                return {"data": {"quotes": [{"contract_symbol": "SPY261231P00692000", "bid_usd": 4.8}]}, "_meta": {"stale": False}}

        client = SplitBatchClient()
        sleeps = []
        qmap = flow_monitor._fetch_quotes_map(
            client,
            ["AAPL261218C00250000", "SPY261231P00692000"],
            retry_delay_sec=1.0,
            sleep_fn=lambda s: sleeps.append(s),
        )
        self.assertEqual(sleeps, [1.0])
        self.assertEqual(client.calls, [("AAPL261218C00250000", "SPY261231P00692000"), ("SPY261231P00692000",)])
        self.assertIn("SPY261231P00692000", qmap)

        # Debounce single-minute SHADOW_URGENT_REVIEW and reset on clean mark cycle
        streaks = {}
        urgent = {"status": "SHADOW_URGENT_REVIEW", "position_id": "FLOW-20261208-003", "ticker": "SPY", "reason": "missing closing quote"}
        close_ev = {"status": "SHADOW_CLOSE", "position_id": "FLOW-20261208-001", "ticker": "NVDA"}

        out1 = flow_monitor.filter_flow_mark_discord_events([urgent, close_ev], {"FLOW-20261208-003", "FLOW-20261208-001"}, streaks)
        self.assertEqual(out1, [close_ev])
        self.assertEqual(streaks, {"FLOW-20261208-003": 1})

        # Recovery minute (urgent absent) clears streak
        out_ok = flow_monitor.filter_flow_mark_discord_events([], {"FLOW-20261208-003"}, streaks)
        self.assertEqual(out_ok, [])
        self.assertEqual(streaks, {})

        # Two consecutive misses emit SHADOW_URGENT_REVIEW on the 2nd minute
        self.assertEqual(flow_monitor.filter_flow_mark_discord_events([urgent], {"FLOW-20261208-003"}, streaks), [])
        out2 = flow_monitor.filter_flow_mark_discord_events([urgent], {"FLOW-20261208-003"}, streaks)
        self.assertEqual(out2, [urgent])

    def test_p0_05_incomplete_bucket_empty_heatmap_and_broken_pw_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "gex_buyer_snapshots.sqlite3"
            decision_log = tmp_dir / "flow_decisions.jsonl"
            sym = "NVDA261218C00105000"
            t_1034 = datetime(2026, 12, 1, 10, 34, 59, tzinfo=ET)
            t_1035 = datetime(2026, 12, 1, 10, 35, 0, tzinfo=ET)
            b_1030 = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)

            row_1034 = _sample_flow_row(t_1034, aggregate_id="agg-incomplete", avg_price_usd=5.00)
            q_1034 = {sym: {"contract_symbol": sym, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_1034.isoformat()}}
            hm_1030 = _sample_heatmap(t_1035, ticker="NVDA", spot=100.0, bucket_at=b_1030)

            # 1) 10:34:59 with 10:30 bucket -> bucket incomplete -> rejected before open
            book1 = FlowBook(tmp_dir / "fb1.sqlite3")
            try:
                c1 = FakeFlowClient([{"data": [row_1034]}], q_1034, heatmaps={"NVDA": hm_1030})
                s1 = flow_monitor.run_flow_scan_cycle(
                    c1, book1, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1034, decision_log_path=decision_log
                )
                self.assertEqual(s1["opened_main"], 0)
                self.assertEqual(s1["rejected"], 1)
            finally:
                book1.close()

            # 2) 10:35:00 with 10:30 bucket -> bucket completed -> opens MAIN
            book2 = FlowBook(tmp_dir / "fb2.sqlite3")
            try:
                row_1035 = _sample_flow_row(t_1035, aggregate_id="agg-complete", avg_price_usd=5.00)
                q_1035 = {sym: {"contract_symbol": sym, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_1035.isoformat()}}
                c2 = FakeFlowClient([{"data": [row_1035]}], q_1035, heatmaps={"NVDA": hm_1030})
                s2 = flow_monitor.run_flow_scan_cycle(
                    c2, book2, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1035, decision_log_path=decision_log
                )
                self.assertEqual(s2["opened_main"], 1)
            finally:
                book2.close()

            # 3) Empty heatmap -> rejected; isolated ABOVE_BROKEN_PW -> rejected
            book3 = FlowBook(tmp_dir / "fb3.sqlite3")
            try:
                row_1035_b = _sample_flow_row(t_1035, aggregate_id="agg-empty-hm", avg_price_usd=5.00)
                q_1035 = {sym: {"contract_symbol": sym, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_1035.isoformat()}}
                c3 = FakeFlowClient([{"data": [row_1035_b]}], q_1035, heatmaps={"NVDA": {}})
                s3 = flow_monitor.run_flow_scan_cycle(
                    c3, book3, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1035, decision_log_path=decision_log
                )
                self.assertEqual(s3["opened_main"], 0)

                hm_pw = _sample_heatmap(
                    t_1035,
                    ticker="NVDA",
                    spot=100.0,
                    bucket_at=b_1030,
                    cells=[
                        {"strike_usd": 98.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 200_000.0},
                        {"strike_usd": 102.0, "expiration": "2026-12-18", "net_dealer_gex_usd": -1_000_000.0},
                    ],
                )
                row_1035_c = _sample_flow_row(t_1035, aggregate_id="agg-broken-pw", avg_price_usd=5.00)
                c4 = FakeFlowClient([{"data": [row_1035_c]}], q_1035, heatmaps={"NVDA": hm_pw})
                s4 = flow_monitor.run_flow_scan_cycle(
                    c4, book3, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1035, decision_log_path=decision_log
                )
                self.assertEqual(s4["opened_main"], 0)
                self.assertEqual(s4["rejected"], 1)
            finally:
                book3.close()

    def test_p0_06_stale_exit_bid_blocks_eod_flatten_and_fresh_bid_records_close_quote_at(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "gex_buyer_snapshots.sqlite3"
            flow_db = tmp_dir / "flow_book.sqlite3"
            sym = "NVDA261218C00105000"
            t_open = datetime(2026, 12, 1, 10, 35, 0, tzinfo=ET)
            book = FlowBook(flow_db)
            try:
                gex = classify_gex_3d(
                    _sample_heatmap(t_open),
                    right="C", strike=105.0, expiration="2026-12-18",
                    dte=17, now_et=t_open, cfg=self.cfg, expected_ticker="NVDA", session_date_et="2026-12-01",
                )
                alert = normalize_flow_trade(_sample_flow_row(t_open, avg_price_usd=5.00), t_open)
                assert alert is not None
                gate = execution_gate(alert, {"bid_usd": 4.90, "ask_usd": 5.00, "quoted_at": t_open.isoformat()}, t_open, self.cfg)
                book.open_position(ledger="MAIN", alert=alert, gate=gate, gex=gex, quantity=1, now_et=t_open)

                # At 15:40 ET, 15:11 Bid (29m old) must NOT trigger EOD_FLATTEN; keeps OPEN & alerts urgent
                t_eod = datetime(2026, 12, 1, 15, 40, 0, tzinfo=ET)
                t_1511 = datetime(2026, 12, 1, 15, 11, 0, tzinfo=ET)
                quotes_map = {sym: {"contract_symbol": sym, "bid_usd": 4.20, "ask_usd": 4.35, "quoted_at": t_1511.isoformat()}}
                client = FakeFlowClient([], quotes_map)
                m_stale = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t_eod)
                self.assertEqual(m_stale["open_count"], 1)
                self.assertEqual(m_stale["shadow_events"][0]["status"], "SHADOW_URGENT_REVIEW")
                self.assertIn("stale exit quote", m_stale["shadow_events"][0]["reason"])

                # Fresh 15:39:30 Bid at 15:40 ET closes cleanly and stores close_quote_at
                t_153930 = datetime(2026, 12, 1, 15, 39, 30, tzinfo=ET)
                quotes_map[sym] = {"contract_symbol": sym, "bid_usd": 4.25, "ask_usd": 4.40, "quoted_at": t_153930.isoformat()}
                m_ok = flow_monitor.run_flow_mark_cycle(client, book, self.cfg, t_eod)
                self.assertEqual(m_ok["open_count"], 0)
                self.assertEqual(m_ok["shadow_events"][0]["status"], "SHADOW_CLOSE")
                self.assertEqual(m_ok["shadow_events"][0]["exit_reason"], "EOD_FLATTEN")
                self.assertEqual(m_ok["shadow_events"][0]["close_quote_at"], t_153930.isoformat())
            finally:
                book.close()

    def test_p1_01_p1_02_p1_05_flow_exact_stop_trailing_priority_dedup_and_capital_cap(self):
        # P1-02: exact -20% (5.00 -> 4.00) counts stop breach; 4.01 holds; armed peak 8.00 gap to 3.95 uses TRAILING_STOP_20PP
        pos = {"entry_ask_usd": 5.00, "peak_bid_usd": 5.00, "stop_hits": 0, "trailing_armed": 0, "expiration": "2026-12-18", "session_date_et": "2026-12-01"}
        self.assertEqual(evaluate_flow_exit(pos, 4.01, self.now_et, self.cfg).next_stop_hits, 0)
        d_exact = evaluate_flow_exit(pos, 4.00, self.now_et, self.cfg)
        self.assertEqual(d_exact.reason, "HOLD_STOP_BREACH_1")
        self.assertEqual(d_exact.next_stop_hits, 1)
        pos_armed = {"entry_ask_usd": 5.00, "peak_bid_usd": 8.00, "stop_hits": 0, "trailing_armed": 1, "expiration": "2026-12-18", "session_date_et": "2026-12-01"}
        d_gap = evaluate_flow_exit(pos_armed, 3.95, self.now_et, self.cfg)
        self.assertTrue(d_gap.should_exit)
        self.assertEqual(d_gap.reason, "TRAILING_STOP_20PP")

        # P1-01 & P1-05: repeated quote timestamp doesn't double-increment stop_hits; $7,500 deployed cap enforced atomically
        with tempfile.TemporaryDirectory() as tmp:
            flow_db = Path(tmp) / "flow_p1.sqlite3"
            book = FlowBook(flow_db)
            try:
                gex = classify_gex_3d(
                    _sample_heatmap(self.now_et), right="C", strike=105.0,
                    expiration="2026-12-18", dte=17, now_et=self.now_et, cfg=self.cfg,
                    expected_ticker="NVDA", session_date_et="2026-12-01",
                )
                t_open = self.now_et
                a1 = normalize_flow_trade(_sample_flow_row(t_open, aggregate_id="agg-p1-1", avg_price_usd=20.0), t_open)
                assert a1 is not None
                g20 = execution_gate(a1, {"bid_usd": 19.60, "ask_usd": 20.00, "quoted_at": t_open.isoformat()}, t_open, self.cfg)
                p1 = book.open_position(ledger="MAIN", alert=a1, gate=g20, gex=gex, quantity=1, now_et=t_open)

                # Same stop quote polled twice -> stays HOLD at stop_hits=1; new quote hits stop_hits=2 -> HARD_STOP_20PCT
                t_m1 = t_open + timedelta(seconds=30)
                quotes_m = {a1.contract_symbol: {"contract_symbol": a1.contract_symbol, "bid_usd": 15.80, "ask_usd": 16.00, "quoted_at": t_m1.isoformat()}}
                c_m = FakeFlowClient([], quotes_m)
                m1 = flow_monitor.run_flow_mark_cycle(c_m, book, self.cfg, t_m1)
                self.assertEqual(m1["open_count"], 1)
                m2 = flow_monitor.run_flow_mark_cycle(c_m, book, self.cfg, t_m1 + timedelta(seconds=20))
                self.assertEqual(m2["open_count"], 1)
                t_m2 = t_m1 + timedelta(seconds=35)
                quotes_m[a1.contract_symbol]["quoted_at"] = t_m2.isoformat()
                m3 = flow_monitor.run_flow_mark_cycle(c_m, book, self.cfg, t_m2)
                self.assertEqual(m3["open_count"], 0)
                self.assertEqual(m3["shadow_events"][0]["exit_reason"], "HARD_STOP_20PCT")
                self.assertIsNotNone(p1["position_id"])

                # Deployed capital cap ($7,500): 3 x $2,000 (~$6,002) succeeds, 4th x $2,000 (>$7,500) rejected atomically
                book2 = FlowBook(Path(tmp) / "flow_cap.sqlite3")
                try:
                    for idx, tk in enumerate(("AAPL", "MSFT", "META")):
                        sym_k = f"{tk}261218C00105000"
                        al = FlowAlert(**{**a1.__dict__, "aggregate_id": f"cap-{idx}", "ticker": tk, "contract_symbol": sym_k})
                        book2.open_position(ledger="MAIN", alert=al, gate=g20, gex=gex, quantity=1, now_et=t_open)
                    al4 = FlowAlert(**{**a1.__dict__, "aggregate_id": "cap-3", "ticker": "AMZN", "contract_symbol": "AMZN261218C00105000"})
                    with self.assertRaisesRegex(FlowBookError, "总资金占用达限"):
                        book2.open_position(ledger="MAIN", alert=al4, gate=g20, gex=gex, quantity=1, now_et=t_open)
                finally:
                    book2.close()
            finally:
                book.close()

    def test_r0_01_r0_02_r0_07_bucket_required_chronological_quotes_and_cutoff_recheck(self):
        from flow_strategy import validate_completed_heatmap_payload

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            shared_db = tmp_dir / "shared.sqlite3"
            decision_log = tmp_dir / "flow_decisions.jsonl"
            sym = "NVDA261218C00105000"

            # R0-01: Missing both bucket_at and generated_at, incomplete generated_at-only bucket,
            # future generated_at (+30s), or generated_at < bucket+5m all rejected
            t_1034 = datetime(2026, 12, 1, 10, 34, 59, tzinfo=ET)
            t_1030 = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)
            hm_no_ts = _sample_heatmap(t_1030, ticker="NVDA", spot=100.0)
            hm_no_ts["data"].pop("bucket_at", None)
            hm_no_ts["data"].pop("generated_at", None)
            hm_incomplete_gen = _sample_heatmap(t_1030, ticker="NVDA", spot=100.0, bucket_at=t_1030)
            hm_incomplete_gen["data"].pop("bucket_at", None)
            hm_incomplete_gen["data"]["generated_at"] = t_1030.isoformat()
            hm_future_gen = _sample_heatmap(t_1034, ticker="NVDA", spot=100.0, bucket_at=t_1030)
            hm_future_gen["data"]["generated_at"] = (t_1034 + timedelta(seconds=30)).isoformat()
            hm_early_gen = _sample_heatmap(t_1030, ticker="NVDA", spot=100.0, bucket_at=t_1030)
            hm_early_gen["data"]["generated_at"] = (t_1030 + timedelta(minutes=2)).isoformat()
            for hm_bad, now_ref in (
                (hm_no_ts, t_1034),
                (hm_incomplete_gen, t_1034),
                (hm_future_gen, t_1034),
                (hm_early_gen, datetime(2026, 12, 1, 10, 35, 0, tzinfo=ET)),
            ):
                ok_h, _, _ = validate_completed_heatmap_payload(
                    hm_bad, expected_ticker="NVDA", session_date_et="2026-12-01", now_et=now_ref, max_lag_min=13.0
                )
                self.assertFalse(ok_h)

            # End-to-end R0-01 missing/incomplete heatmap timestamps cannot open MAIN at 10:34:59
            book1 = FlowBook(tmp_dir / "fb_r01.sqlite3")
            try:
                row_1034 = _sample_flow_row(t_1034, aggregate_id="agg-nobucket", avg_price_usd=5.00)
                q_1034 = {sym: {"contract_symbol": sym, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_1034.isoformat()}}
                s1 = flow_monitor.run_flow_scan_cycle(
                    FakeFlowClient([{"data": [row_1034]}], q_1034, heatmaps={"NVDA": hm_no_ts}),
                    book1, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1034, decision_log_path=decision_log,
                )
                self.assertEqual(s1["opened_main"], 0)
                row_1034_b = _sample_flow_row(t_1034, aggregate_id="agg-incomplete-gen", avg_price_usd=5.00)
                s2 = flow_monitor.run_flow_scan_cycle(
                    FakeFlowClient([{"data": [row_1034_b]}], q_1034, heatmaps={"NVDA": hm_incomplete_gen}),
                    book1, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_1034, decision_log_path=decision_log,
                )
                self.assertEqual(s2["opened_main"], 0)
            finally:
                book1.close()

            # R0-07: Scan begins at 14:29:59, clock advances to 14:30:04 during quote fetch -> blocked at post-quote cutoff recheck
            t_142959 = datetime(2026, 12, 1, 14, 29, 59, tzinfo=ET)
            t_143004 = datetime(2026, 12, 1, 14, 30, 4, tzinfo=ET)
            hm_1420 = _sample_heatmap(datetime(2026, 12, 1, 14, 25, 0, tzinfo=ET), ticker="NVDA", spot=100.0, bucket_at=datetime(2026, 12, 1, 14, 20, 0, tzinfo=ET))
            row_late = _sample_flow_row(t_142959, aggregate_id="agg-cutoff-cross", avg_price_usd=5.00)
            q_late = {sym: {"contract_symbol": sym, "bid_usd": 4.85, "ask_usd": 5.00, "quoted_at": t_143004.isoformat()}}
            book2 = FlowBook(tmp_dir / "fb_r07.sqlite3")
            try:
                s_cut = flow_monitor.run_flow_scan_cycle(
                    FakeFlowClient([{"data": [row_late]}], q_late, heatmaps={"NVDA": hm_1420}),
                    book2, flow_monitor.HeatmapCache(shared_db=shared_db), self.cfg, t_142959,
                    decision_log_path=decision_log, now_fn=lambda: t_143004,
                )
                self.assertEqual(s_cut["opened_main"], 0)
            finally:
                book2.close()

            # R0-02: Peak 8.00 at 10:35:59 arms trailing; out-of-order 10:35:29 Bid 5.00 at 10:36:04 must stay OPEN;
            # newer 10:36:10 Bid 5.00 triggers TRAILING_STOP_20PP cleanly
            book3 = FlowBook(tmp_dir / "fb_r02.sqlite3")
            try:
                t_open = datetime(2026, 12, 1, 10, 34, 59, tzinfo=ET)
                t_peak = datetime(2026, 12, 1, 10, 35, 59, tzinfo=ET)
                t_ooo_now = datetime(2026, 12, 1, 10, 36, 4, tzinfo=ET)
                t_ooo_quote = datetime(2026, 12, 1, 10, 35, 29, tzinfo=ET)
                t_real_dip = datetime(2026, 12, 1, 10, 36, 10, tzinfo=ET)

                hm_ok = _sample_heatmap(t_open, ticker="NVDA", spot=100.0, bucket_at=datetime(2026, 12, 1, 10, 25, 0, tzinfo=ET))
                gex = classify_gex_3d(
                    hm_ok, right="C", strike=105.0, expiration="2026-12-18", dte=17,
                    now_et=t_open, cfg=self.cfg, expected_ticker="NVDA", session_date_et="2026-12-01",
                )
                al = normalize_flow_trade(_sample_flow_row(t_open, aggregate_id="agg-r02", avg_price_usd=5.00), t_open)
                assert al is not None
                g5 = execution_gate(al, {"bid_usd": 4.90, "ask_usd": 5.00, "quoted_at": t_open.isoformat()}, t_open, self.cfg)
                book3.open_position(ledger="MAIN", alert=al, gate=g5, gex=gex, quantity=1, now_et=t_open)

                q_m = {sym: {"contract_symbol": sym, "bid_usd": 8.00, "ask_usd": 8.10, "quoted_at": t_peak.isoformat()}}
                m_arm = flow_monitor.run_flow_mark_cycle(FakeFlowClient([], q_m), book3, self.cfg, t_peak)
                self.assertEqual(m_arm["open_count"], 1)

                q_m[sym] = {"contract_symbol": sym, "bid_usd": 5.00, "ask_usd": 5.10, "quoted_at": t_ooo_quote.isoformat()}
                m_ooo = flow_monitor.run_flow_mark_cycle(FakeFlowClient([], q_m), book3, self.cfg, t_ooo_now)
                self.assertEqual(m_ooo["open_count"], 1)
                self.assertEqual(book3.open_positions()[0]["last_mark_quote_at"], t_peak.isoformat())

                q_m[sym] = {"contract_symbol": sym, "bid_usd": 5.00, "ask_usd": 5.10, "quoted_at": t_real_dip.isoformat()}
                m_dip = flow_monitor.run_flow_mark_cycle(FakeFlowClient([], q_m), book3, self.cfg, t_real_dip)
                self.assertEqual(m_dip["open_count"], 0)
                self.assertEqual(m_dip["shadow_events"][0]["exit_reason"], "TRAILING_STOP_20PP")
                self.assertEqual(m_dip["shadow_events"][0]["close_quote_at"], t_real_dip.isoformat())
            finally:
                book3.close()

    def test_t0_04_explicit_heatmap_session_date_mismatch_rejected(self):
        from flow_strategy import validate_completed_heatmap_payload

        t_bucket = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)
        t_now = datetime(2026, 12, 1, 10, 36, 0, tzinfo=ET)
        hm = _sample_heatmap(t_now, ticker="NVDA", spot=100.0, bucket_at=t_bucket)
        hm["data"]["session_date_et"] = "2026-11-30"
        ok, reason, _ = validate_completed_heatmap_payload(
            hm, expected_ticker="NVDA", session_date_et="2026-12-01", now_et=t_now, max_lag_min=13.0
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "heatmap_session_mismatch:2026-11-30")

    def test_real_nightwatch_generated_at_only_heatmap_causal_and_shared_cache(self):
        from flow_strategy import validate_completed_heatmap_payload

        # Real Nightwatch Heatmap payloads label the 5m bucket start in data['generated_at'] without data['bucket_at'].
        payload = {
            "data": {
                "ticker": "SPY",
                "generated_at": "2026-12-14T16:20:00.000Z",  # 11:20:00 ET
                "session_date_et": "2026-12-14",
                "spot_usd": 600.0,
                "expirations": ["2026-12-18"],
                "cells": [
                    {"strike_usd": 595.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 800_000.0},
                    {"strike_usd": 605.0, "expiration": "2026-12-18", "net_dealer_gex_usd": 900_000.0},
                ],
            },
            "_meta": {"stale": False},
        }
        t_incomplete = datetime(2026, 12, 14, 11, 24, 59, tzinfo=ET)
        t_exact = datetime(2026, 12, 14, 11, 25, 0, tzinfo=ET)
        t_live = datetime(2026, 12, 14, 11, 25, 25, tzinfo=ET)
        t_stale = datetime(2026, 12, 14, 11, 34, 0, tzinfo=ET)

        ok, reason, _ = validate_completed_heatmap_payload(
            payload, expected_ticker="SPY", session_date_et="2026-12-14", now_et=t_incomplete
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "heatmap_incomplete_bucket")

        for now_ref in (t_exact, t_live):
            ok_ok, reason_ok, stamp = validate_completed_heatmap_payload(
                payload, expected_ticker="SPY", session_date_et="2026-12-14", now_et=now_ref
            )
            self.assertTrue(ok_ok, reason_ok)
            self.assertEqual(stamp, "2026-12-14T16:20:00.000Z")

        ok_stale, reason_stale, _ = validate_completed_heatmap_payload(
            payload, expected_ticker="SPY", session_date_et="2026-12-14", now_et=t_stale
        )
        self.assertFalse(ok_stale)
        self.assertTrue(str(reason_stale).startswith("heatmap_stale_"))

        with tempfile.TemporaryDirectory() as tmp:
            shared_db = Path(tmp) / "gex_buyer_snapshots.sqlite3"
            conn = sqlite3.connect(shared_db)
            try:
                conn.execute(
                    "CREATE TABLE snapshots (ticker TEXT, bucket_at TEXT, session_date_et TEXT, payload TEXT)"
                )
                conn.execute(
                    "INSERT INTO snapshots (ticker, bucket_at, session_date_et, payload) VALUES (?, ?, ?, ?)",
                    ("SPY", "2026-12-14T16:20:00+00:00", "2026-12-14", json.dumps(payload)),
                )
                conn.commit()
            finally:
                conn.close()

            client = FakeFlowClient([], {})
            cache = flow_monitor.HeatmapCache(shared_db=shared_db)
            got = cache.get(client, "SPY", "2026-12-14", t_live)
            self.assertIsNotNone(got)
            self.assertEqual(got["data"]["spot_usd"], 600.0)
            self.assertEqual(client.calls, [])

    def test_next_tick_seconds_and_strategy_version(self):
        from flow_strategy import STRATEGY_VERSION

        self.assertEqual(STRATEGY_VERSION, "flow-gex-ict-1.3")
        t = datetime(2026, 12, 24, 10, 45, 25, tzinfo=ET)
        self.assertEqual(
            flow_monitor._next_tick(t, interval_seconds=60),
            datetime(2026, 12, 24, 10, 46, 25, tzinfo=ET),
        )
        self.assertEqual(
            flow_monitor._next_tick(t, interval_seconds=30),
            datetime(2026, 12, 24, 10, 45, 55, tzinfo=ET),
        )
        self.assertEqual(
            flow_monitor._next_tick(t, interval_minutes=2),
            datetime(2026, 12, 24, 10, 47, 25, tzinfo=ET),
        )
        before_open = datetime(2026, 12, 24, 9, 24, 0, tzinfo=ET)
        self.assertEqual(
            flow_monitor._next_tick(before_open, interval_seconds=30),
            datetime(2026, 12, 24, 9, 35, 25, tzinfo=ET),
        )


if __name__ == "__main__":
    unittest.main()
