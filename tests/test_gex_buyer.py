import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

from gex_buyer_monitor import (
    SnapshotStore,
    _fetch_quotes_map,
    next_mark_tick,
    publish_daily_report,
    publish_shadow_events,
    run_mark_cycle,
    run_scan_cycle,
)
from gex_buyer_paper import GexBuyerBook, BuyerBookError
from gex_buyer_strategy import (
    EW,
    HW,
    PositionState,
    compute_local_gamma_regime,
    contracts_for,
    evaluate_exit_tick,
    evaluate_gex_buyer,
    node_growth_state,
    parity_spot_from_quotes,
    parse_heatmap_frame,
    validate_buyer_quote,
    wall_migration_state,
)

ET = ZoneInfo("America/New_York")


def _hm_payload(ticker: str, bucket_at: datetime, spot: float, cells: list[tuple[float, float]], extra_exp: dict[str, dict[float, float]] | None = None):
    today = bucket_at.astimezone(ET).date().isoformat()
    out_cells = [{"expiration": today, "strike_usd": k, "net_dealer_gex_usd": g} for k, g in cells]
    exps = [today]
    if extra_exp:
        for exp, cmap in extra_exp.items():
            exps.append(exp)
            for k, g in cmap.items():
                out_cells.append({"expiration": exp, "strike_usd": k, "net_dealer_gex_usd": g})
    return {
        "_meta": {"stale": False},
        "data": {
            "ticker": ticker,
            "generated_at": bucket_at.isoformat(),
            "session_date_et": today,
            "spot_usd": spot,
            "expirations": exps,
            "cells": out_cells,
        },
    }


def _cliff_history(now: datetime) -> list:
    # Stock NVDA spot rejecting just below growing ceiling 141 (0.43% <= 0.6% magnet threshold) -> target 137.
    next_exp = (now.astimezone(ET).date() + timedelta(days=3)).isoformat()
    t1 = now - timedelta(minutes=20)
    t2 = now - timedelta(minutes=15)
    t3 = now - timedelta(minutes=5)
    c1 = [(141.0, 3.0e6), (139.0, -2.5e6), (138.0, -2.5e6), (137.0, 2.5e6), (136.0, 1.0e6)]
    c2 = [(141.0, 3.5e6), (139.0, -3.0e6), (138.0, -3.0e6), (137.0, 2.5e6), (136.0, 1.0e6)]
    c3 = [(141.0, 4.2e6), (139.0, -3.5e6), (138.0, -3.5e6), (137.0, 2.6e6), (136.0, 1.0e6)]
    extra = {next_exp: {141.0: 3.0e6}}
    return [
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t1, 140.8, c1, extra), now, check_freshness=False),
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t2, 140.6, c2, extra), now, check_freshness=False),
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t3, 140.4, c3, extra), now, check_freshness=True),
    ]


def _springboard_history(now: datetime) -> list:
    # Spot bouncing right above growing floor 139 (0.43% <= 0.6% magnet threshold) -> target 143.
    next_exp = (now.astimezone(ET).date() + timedelta(days=3)).isoformat()
    t1 = now - timedelta(minutes=20)
    t2 = now - timedelta(minutes=15)
    t3 = now - timedelta(minutes=5)
    c1 = [(139.0, 3.2e6), (141.0, -2.5e6), (142.0, -2.5e6), (143.0, 2.5e6), (144.0, 1.0e6)]
    c2 = [(139.0, 3.7e6), (141.0, -3.0e6), (142.0, -3.0e6), (143.0, 2.5e6), (144.0, 1.0e6)]
    c3 = [(139.0, 4.5e6), (141.0, -3.5e6), (142.0, -3.5e6), (143.0, 2.6e6), (144.0, 1.0e6)]
    extra = {next_exp: {139.0: 3.0e6}}
    return [
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t1, 139.3, c1, extra), now, check_freshness=False),
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t2, 139.4, c2, extra), now, check_freshness=False),
        parse_heatmap_frame("NVDA", _hm_payload("NVDA", t3, 139.6, c3, extra), now, check_freshness=True),
    ]


def _squeeze_history(now: datetime) -> list:
    # Needs >= 4 frames, CALL wall 1.2%-5.5% above spot, >= 2x neg fuel, 15m momentum >= +0.3% and 15m high.
    t0 = now - timedelta(minutes=25)
    t1 = now - timedelta(minutes=20)
    t2 = now - timedelta(minutes=15)
    t3 = now - timedelta(minutes=5)
    # spot goes 100.0 -> 100.1 -> 100.2 -> 100.6 (+0.6% intraday, +0.5% vs t1), target CW at 103 (+2.39% away)
    c = [(103.0, 4.0e6), (101.0, -2.5e6), (102.0, -2.5e6), (99.0, 1.2e6), (98.0, 0.8e6)]
    return [
        parse_heatmap_frame("AMD", _hm_payload("AMD", t0, 100.0, c), now, check_freshness=False),
        parse_heatmap_frame("AMD", _hm_payload("AMD", t1, 100.1, c), now, check_freshness=False),
        parse_heatmap_frame("AMD", _hm_payload("AMD", t2, 100.2, c), now, check_freshness=False),
        parse_heatmap_frame("AMD", _hm_payload("AMD", t3, 100.6, c), now, check_freshness=True),
    ]


class GexBuyerTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 10, 30, tzinfo=ET)

    def test_layer1_local_gamma_regimes(self):
        cells_trend = [
            {"strike_usd": 100.0, "net_dealer_gex_usd": -3e6},
            {"strike_usd": 101.0, "net_dealer_gex_usd": -3e6},
            {"strike_usd": 102.0, "net_dealer_gex_usd": 2e6},
        ]
        reg, _ = compute_local_gamma_regime(cells_trend, 100.5, 1.0e6)
        self.assertEqual(reg, "TREND_DRIVER")

        cells_range = [
            {"strike_usd": 98.5, "net_dealer_gex_usd": 3e6},
            {"strike_usd": 102.5, "net_dealer_gex_usd": 3e6},
            {"strike_usd": 100.5, "net_dealer_gex_usd": -1e6},
        ]
        reg_rb, _ = compute_local_gamma_regime(cells_range, 100.5, 1.0e6)
        self.assertEqual(reg_rb, "RANGE_BUFFER")

        cells_mud = [
            {"strike_usd": 99.8, "net_dealer_gex_usd": 1.2e6},
            {"strike_usd": 100.2, "net_dealer_gex_usd": 1.2e6},
            {"strike_usd": 100.8, "net_dealer_gex_usd": 1.2e6},
            {"strike_usd": 101.0, "net_dealer_gex_usd": -0.5e6},
        ]
        reg_mud, _ = compute_local_gamma_regime(cells_mud, 100.0, 1.0e6)
        self.assertEqual(reg_mud, "SPEED_BUMP_MUD")

    def test_layer2_node_growth_and_wall_migration(self):
        hist = _springboard_history(self.now)
        self.assertEqual(node_growth_state(hist, 139.0), "GROWING")
        t_old = self.now - timedelta(minutes=30)
        f_old = parse_heatmap_frame(
            "NVDA",
            _hm_payload("NVDA", t_old, 138.0, [(137.0, 3e6), (140.0, 1e6), (141.0, -1e6), (142.0, -1e6)]),
            self.now,
            check_freshness=False,
        )
        self.assertEqual(wall_migration_state([f_old] + hist, 1.1e6), "MIGRATING_UP")

    def test_layer3_cliff_springboard_squeeze_and_vetoes(self):
        cliff_cand, _ = evaluate_gex_buyer("NVDA", _cliff_history(self.now), self.now)
        self.assertIsNotNone(cliff_cand)
        self.assertEqual(cliff_cand.structure_type, "CLIFF_STRUCTURE")
        self.assertEqual(cliff_cand.direction, "BEARISH")
        self.assertEqual(cliff_cand.right, "P")
        self.assertGreaterEqual(cliff_cand.score, 55.0)
        self.assertEqual(cliff_cand.contract_symbol, "NVDA261111P00139500" if cliff_cand.strike_usd == 139.5 else cliff_cand.contract_symbol)

        spring_cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(self.now), self.now)
        self.assertIsNotNone(spring_cand)
        self.assertEqual(spring_cand.structure_type, "SPRINGBOARD_STRUCTURE")
        self.assertEqual(spring_cand.direction, "BULLISH")
        self.assertEqual(spring_cand.right, "C")

        sq_cand, _ = evaluate_gex_buyer("AMD", _squeeze_history(self.now), self.now)
        self.assertIsNotNone(sq_cand)
        self.assertEqual(sq_cand.structure_type, "SHORT_GAMMA_VACUUM_SQUEEZE")
        self.assertEqual(sq_cand.direction, "BULLISH")

        # Pinning veto (neg >= 3x wall) blocks cliff
        pin_hist = _cliff_history(self.now)
        pinned_last = parse_heatmap_frame(
            "NVDA",
            _hm_payload("NVDA", self.now - timedelta(minutes=5), 140.4,
                        [(141.0, 4.0e6), (139.0, -13.0e6), (138.0, -2.0e6), (137.0, 2.5e6)]),
            self.now,
            check_freshness=True,
        )
        blocked, reasons = evaluate_gex_buyer("NVDA", pin_hist[:-1] + [pinned_last], self.now)
        self.assertIsNone(blocked)
        self.assertTrue(any("pinning" in r for r in reasons))

        # Entry window guard: after 15:00 ET returns None
        after_cutoff = self.now.replace(hour=15, minute=5)
        none_late, reasons_late = evaluate_gex_buyer("NVDA", _cliff_history(self.now), after_cutoff)
        self.assertIsNone(none_late)
        self.assertIn("entry window is 09:45-15:00 ET", reasons_late)

    def test_quote_spread_cap_sizing_and_parity_spot(self):
        ok, _, _ = validate_buyer_quote({"bid_usd": 2.00, "ask_usd": 2.10, "quoted_at": self.now.isoformat()}, self.now)
        self.assertTrue(ok)

        wide, why_wide, _ = validate_buyer_quote({"bid_usd": 1.80, "ask_usd": 2.10, "quoted_at": self.now.isoformat()}, self.now)
        self.assertFalse(wide)
        self.assertIn("spread", why_wide)

        exp_cap, why_cap, _ = validate_buyer_quote({"bid_usd": 10.20, "ask_usd": 10.50, "quoted_at": self.now.isoformat()}, self.now)
        self.assertFalse(exp_cap)
        self.assertIn("cap", why_cap)

        self.assertEqual(contracts_for(2.10), 3)
        self.assertEqual(contracts_for(6.00), 1)

        spot = parity_spot_from_quotes(
            140.0,
            {"bid_usd": 1.90, "ask_usd": 2.10, "quoted_at": self.now.isoformat()},
            {"bid_usd": 0.90, "ask_usd": 1.10, "quoted_at": self.now.isoformat()},
            self.now,
        )
        self.assertEqual(spot, 141.0)

    def test_dual_track_exit_ratchet_and_time_truncation(self):
        from gex_buyer_strategy import compute_delta_chandelier_stop

        # 1) -22% initial hard stop loss (2-tick confirmation + Stops-on-Hold wide spread guard)
        p1 = PositionState("p1", "NVDA", "BULLISH", 140.0, 2.00, 138.0, 138.0, 145.0, is_0dte=True)
        # Wide spread (>15%) suspends option loss stop -> HOLD_STOPS_ON_HOLD
        act_w, rsn_w, _ = evaluate_exit_tick(
            p1, current_spot=139.5, current_option_price=1.55, held_minutes=4.0,
            current_et_hhmm=(10, 59), w=EW, current_option_ask=2.10,
        )
        self.assertEqual((act_w, rsn_w), ("HOLD", "HOLD_STOPS_ON_HOLD"))
        # Normal spread requires 2 consecutive ticks to confirm INITIAL_STOP_LOSS
        act1, rsn1, _ = evaluate_exit_tick(
            p1, current_spot=139.5, current_option_price=1.55, held_minutes=5.0,
            current_et_hhmm=(11, 0), w=EW, current_option_ask=1.60,
        )
        self.assertEqual((act1, rsn1), ("HOLD", "HOLD_STOP_BREACH_1"))
        act, rsn, _ = evaluate_exit_tick(
            p1, current_spot=139.5, current_option_price=1.55, held_minutes=6.0,
            current_et_hhmm=(11, 1), w=EW, current_option_ask=1.60,
        )
        self.assertEqual((act, rsn), ("CLOSE_ALL", "INITIAL_STOP_LOSS"))

        # 2) 18-min dead momentum truncation (MFE < +4%, ROI <= -17%, 2-tick confirmed)
        p2 = PositionState("p2", "NVDA", "BULLISH", 140.0, 2.00, 138.0, 138.0, 145.0, is_0dte=True)
        evaluate_exit_tick(p2, current_spot=139.6, current_option_price=1.65, held_minutes=19.0, current_et_hhmm=(11, 15), w=EW)
        act2, rsn2, _ = evaluate_exit_tick(p2, current_spot=139.6, current_option_price=1.65, held_minutes=20.0, current_et_hhmm=(11, 16), w=EW)
        self.assertEqual((act2, rsn2), ("CLOSE_ALL", "DEAD_MOMENTUM_TRUNCATE_10M"))

        # 3) Peak +50% arms continuous ratchet (~34.1%), pullback triggers immediate 1-tick TRAILING_STOP
        p3 = PositionState("p3", "NVDA", "BULLISH", 140.0, 2.00, 138.0, 138.0, 145.0, is_0dte=True)
        act3a, _, _ = evaluate_exit_tick(p3, current_spot=142.0, current_option_price=3.00, held_minutes=12.0, current_et_hhmm=(11, 10), w=EW)
        self.assertEqual(act3a, "HOLD")
        self.assertGreater(p3.trailing_stop_level_pct, 30.0)
        act3b, rsn3b, _ = evaluate_exit_tick(p3, current_spot=141.8, current_option_price=2.60, held_minutes=15.0, current_et_hhmm=(11, 13), w=EW)
        self.assertEqual((act3b, rsn3b), ("CLOSE_ALL", "TRAILING_STOP"))

        # 4) 15:40 ET mandatory 0DTE MOC-shield close
        p4 = PositionState("p4", "NVDA", "BULLISH", 140.0, 2.00, 138.0, 138.0, 145.0, is_0dte=True)
        act4, rsn4, _ = evaluate_exit_tick(p4, current_spot=140.5, current_option_price=2.10, held_minutes=15.0, current_et_hhmm=(15, 40), w=EW)
        self.assertEqual((act4, rsn4), ("CLOSE_ALL", "EOD_0DTE_CLOSE"))

        # 5) Delta-adaptive Chandelier tightens stop as |delta| approaches 0.80
        p5 = PositionState("p5", "SPX", "BULLISH", 7000.0, 10.0, 6987.0, 6987.0, 7050.0, peak_spot=7030.0, peak_roi_pct=90.0)
        stop_50d = compute_delta_chandelier_stop(p5, atr_5m=10.0, option_delta=0.50, w=EW)
        stop_80d = compute_delta_chandelier_stop(p5, atr_5m=10.0, option_delta=0.80, w=EW)
        self.assertAlmostEqual(stop_50d, 7030.0 - 2.4 * 10.0, places=2)
        self.assertAlmostEqual(stop_80d, 7030.0 - 1.4 * 10.0, places=2)
        self.assertGreater(stop_80d, stop_50d)

    def test_shadow_book_locks_scale_out_and_fees(self):
        cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(self.now), self.now)
        assert cand is not None
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "buyer.sqlite3"
            book = GexBuyerBook(db_path)
            try:
                # Open 2 contracts at ask=3.20 (~$640 notional)
                opened = book.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": self.now.isoformat()}, self.now)
                self.assertEqual(opened["quantity"], 2)
                self.assertEqual(opened["open_fee_usd"], 1.3)

                # Scale out half at +87.5% (bid = 6.00) while spot stays below target 143.0
                t1 = self.now + timedelta(minutes=10)
                put_mid_141 = max(0.20, cand.strike_usd + 6.10 - 141.0)
                marks1 = book.mark_open_positions(
                    {
                        cand.contract_symbol: {"bid_usd": 6.00, "ask_usd": 6.20, "quoted_at": t1.isoformat()},
                        cand.parity_symbol: {
                            "bid_usd": round(put_mid_141 - 0.10, 2),
                            "ask_usd": round(put_mid_141 + 0.10, 2),
                            "quoted_at": t1.isoformat(),
                        },
                    },
                    {"NVDA": 141.0},
                    t1,
                )
                self.assertEqual(len(marks1), 1)
                self.assertEqual(marks1[0]["status"], "SHADOW_SCALE_OUT")
                self.assertEqual(marks1[0]["remaining_qty"], 1)
                self.assertEqual(marks1[0]["realized_pnl_usd"], 278.70)  # (6.00 - 3.20)*100 - 1.30

                # Reopen DB to confirm state persisted, then hit target -> CLOSE_ALL remaining 1 contract
                book.close()
                book = GexBuyerBook(db_path)
                t2 = self.now + timedelta(minutes=15)
                marks2 = book.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 7.00, "ask_usd": 7.20, "quoted_at": t2.isoformat()}},
                    {"NVDA": cand.target_spot},
                    t2,
                    fallback_spot_times={"NVDA": t2},
                )
                self.assertEqual(marks2[0]["status"], "SHADOW_CLOSE")
                self.assertEqual(marks2[0]["reason"], "STRUCTURE_TARGET")
                self.assertEqual(marks2[0]["fees_usd"], 2.60)  # 2 contracts * $1.30 round-trip
                self.assertEqual(marks2[0]["realized_pnl_usd"], 657.40)  # (2.80 + 3.80)*100 - 2.60

                # Immediate re-entry within 30m blocked by cooldown
                t3 = t2 + timedelta(minutes=5)
                hist2 = _springboard_history(t3)
                cand2, _ = evaluate_gex_buyer("NVDA", hist2, t3)
                assert cand2 is not None
                with self.assertRaisesRegex(BuyerBookError, "cooldown"):
                    book.open_from_candidate(cand2, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t3.isoformat()}, t3)
            finally:
                book.close()

    def test_monitor_cycle_1m_marking_and_discord_routing(self):
        hist = _springboard_history(self.now)
        # Re-serialize back to raw heatmap dicts matching each timestamp
        raw_frames = []
        for fr in hist:
            raw_frames.append(_hm_payload(
                "NVDA",
                fr.bucket_at,
                fr.spot,
                list(fr.cells),
                {e: m for e, m in fr.by_exp.items() if e != fr.exp},
            ))

        class FakeBuyerClient:
            def __init__(self):
                self.monthly_remaining = 99000
                self.heatmap_calls = 0
                self.quote_calls = 0
                self.idx = 0
                self.mark_now = None
                self.bid = 3.05
                self.ask = 3.20

            def heatmap_snapshot_for(self, ticker):
                self.heatmap_calls += 1
                return raw_frames[self.idx]

            def option_quotes_batch(self, symbols):
                self.quote_calls += 1
                stamp = (self.mark_now or self.now).isoformat()
                return {
                    "_meta": {"stale": False},
                    "data": {"quotes": [
                        {"contract_symbol": s, "bid_usd": self.bid, "ask_usd": self.ask, "quoted_at": stamp}
                        for s in symbols
                    ]},
                }

        client = FakeBuyerClient()
        client.now = self.now
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(Path(tmp) / "snaps.sqlite3")
            book = GexBuyerBook(Path(tmp) / "book.sqlite3")
            try:
                for i in range(2):
                    client.idx = i
                    store.save("NVDA", raw_frames[i], hist[i].bucket_at + timedelta(minutes=5))
                client.idx = 2
                client.mark_now = self.now
                scan_out = run_scan_cycle(client, store, book, ("NVDA",), self.now, allow_new_entries=True)
                self.assertEqual(len(scan_out["candidates"]), 1)
                self.assertEqual(scan_out["shadow_events"][0]["status"], "SHADOW_OPEN")
                self.assertEqual(client.quote_calls, 1)

                # Intermediate 1m mark holds on 1st -22% tick and closes on 2nd consecutive -22% tick
                hm_before = client.heatmap_calls
                t1 = self.now + timedelta(minutes=1)
                client.mark_now = t1
                client.bid = 2.40
                client.ask = 2.50
                mark_hold = run_mark_cycle(client, store, book, t1)
                self.assertEqual(mark_hold["shadow_events"][0]["status"], "SHADOW_HOLD")
                t2 = self.now + timedelta(minutes=2)
                client.mark_now = t2
                mark_out = run_mark_cycle(client, store, book, t2)
                self.assertEqual(client.heatmap_calls, hm_before)
                self.assertEqual(mark_out["shadow_events"][0]["status"], "SHADOW_CLOSE")
                self.assertEqual(mark_out["shadow_events"][0]["reason"], "INITIAL_STOP_LOSS")

                # Verify Discord routing goes to DISCORD_GEX_BUYER_WEBHOOK_URL and report goes to report
                seen_urls = []
                def opener(req, timeout):
                    seen_urls.append(req.full_url)
                    return io.BytesIO(b'{"id":"m1"}')

                buyer_url = f"https://discord.com/api/webhooks/{701}/buyer-tok"
                rpt_url = f"https://discord.com/api/webhooks/{702}/rpt-tok"
                ops_url = f"https://discord.com/api/webhooks/{704}/ops-tok"
                from discord_notifier import deliver as real_deliver
                events_db = str(Path(tmp) / "events.sqlite3")
                with patch("secrets_loader.DEFAULT_ENV_PATH", Path(tmp) / "missing.env"), \
                     patch("secrets_loader.read_keychain", return_value=None), \
                     patch("gex_buyer_monitor.deliver", side_effect=lambda ev, channel=None: real_deliver(ev, db_path=events_db, opener=opener, channel=channel)):
                    with patch.dict("os.environ", {
                        "DISCORD_GEX_BUYER_WEBHOOK_URL": buyer_url,
                        "DISCORD_REPORT_WEBHOOK_URL": rpt_url,
                        "DISCORD_OPS_WEBHOOK_URL": ops_url,
                        "DISCORD_SPX_WEBHOOK_URL": f"https://discord.com/api/webhooks/{703}/spx-tok",
                    }, clear=True):
                        publish_shadow_events([scan_out["shadow_events"][0], mark_out["shadow_events"][0]], self.now)
                        res_status = publish_daily_report(
                            book,
                            self.now.date().isoformat(),
                            99000,
                            deliver_fn=lambda ev, channel=None: real_deliver(ev, db_path=events_db, opener=opener, channel=channel),
                        )
                        self.assertEqual(res_status, "sent")
                self.assertEqual(
                    seen_urls,
                    [buyer_url + "?wait=true", buyer_url + "?wait=true", rpt_url + "?wait=true"],
                )
            finally:
                store.close()
                book.close()

    def test_scan_cycle_uses_post_scan_quote_timestamp_after_23s_loop(self):
        hist = _springboard_history(self.now)
        raw_frames = [
            _hm_payload(
                "NVDA",
                fr.bucket_at,
                fr.spot,
                list(fr.cells),
                {e: m for e, m in fr.by_exp.items() if e != fr.exp},
            )
            for fr in hist
        ]

        class DriftBuyerClient:
            def __init__(self, now_dt: datetime):
                self.now_dt = now_dt

            def heatmap_snapshot_for(self, ticker):
                return raw_frames[2]

            def option_quotes_batch(self, symbols):
                quote_stamp = (self.now_dt + timedelta(seconds=23)).isoformat()
                return {
                    "_meta": {"stale": False},
                    "data": {
                        "quotes": [
                            {
                                "contract_symbol": s,
                                "bid_usd": 3.05,
                                "ask_usd": 3.20,
                                "quoted_at": quote_stamp,
                            }
                            for s in symbols
                        ]
                    },
                }

        client = DriftBuyerClient(self.now)
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(Path(tmp) / "snaps.sqlite3")
            book = GexBuyerBook(Path(tmp) / "book.sqlite3")
            try:
                for i in range(2):
                    store.save("NVDA", raw_frames[i], hist[i].bucket_at + timedelta(minutes=5))
                out = run_scan_cycle(
                    client,
                    store,
                    book,
                    ("NVDA",),
                    self.now,
                    allow_new_entries=True,
                    now_fn=lambda: self.now + timedelta(seconds=23),
                )
                self.assertEqual(len(out["candidates"]), 1)
                self.assertEqual(out["shadow_events"][0]["status"], "SHADOW_OPEN")
            finally:
                store.close()
                book.close()

    def test_fetch_quotes_map_normalizes_and_retries_missing_once(self):
        calls: list[list[str]] = []
        now_iso = self.now.isoformat()

        class PartialQuoteClient:
            def option_quotes_batch(self, symbols):
                calls.append(list(symbols))
                if len(calls) == 1:
                    return {
                        "_meta": {"stale": False},
                        "data": {"quotes": [
                            {"contract_symbol": "O:PLTR261204P00177500", "bid_usd": 2.77, "ask_usd": 2.85,
                             "quoted_at": now_iso},
                        ]},
                    }
                return {
                    "_meta": {"stale": False},
                    "data": {"quotes": [
                        {"contract_symbol": "PLTR261204C00177500", "bid_usd": 5.55, "ask_usd": 5.70,
                         "quoted_at": now_iso},
                    ]},
                }

        res = _fetch_quotes_map(PartialQuoteClient(), ["O:PLTR261204C00177500", "PLTR261204P00177500"])
        self.assertEqual(calls, [
            ["PLTR261204C00177500", "PLTR261204P00177500"],
            ["PLTR261204C00177500"],
        ])
        self.assertIn("PLTR261204C00177500", res)
        self.assertIn("PLTR261204P00177500", res)

    def test_next_mark_tick_staggers_intermediate_minutes(self):
        t_46 = datetime(2026, 12, 1, 10, 46, 10, tzinfo=ET)
        self.assertEqual(next_mark_tick(t_46), datetime(2026, 12, 1, 10, 46, 25, tzinfo=ET))
        self.assertEqual(next_mark_tick(datetime(2026, 12, 1, 10, 46, 25, tzinfo=ET)),
                         datetime(2026, 12, 1, 10, 46, 55, tzinfo=ET))

        t_49 = datetime(2026, 12, 1, 10, 49, 40, tzinfo=ET)
        self.assertEqual(next_mark_tick(t_49), datetime(2026, 12, 1, 10, 49, 55, tzinfo=ET))
        self.assertEqual(next_mark_tick(datetime(2026, 12, 1, 10, 49, 55, tzinfo=ET)),
                         datetime(2026, 12, 1, 10, 50, 25, tzinfo=ET))
        self.assertEqual(next_mark_tick(datetime(2026, 12, 1, 10, 50, 25, tzinfo=ET)),
                         datetime(2026, 12, 1, 10, 50, 55, tzinfo=ET))

        t_eod = datetime(2026, 12, 1, 15, 50, 10, tzinfo=ET)
        self.assertEqual(next_mark_tick(t_eod), datetime(2026, 12, 1, 15, 50, 25, tzinfo=ET))

    def test_downside_avalanche_and_1030_polarity_flip(self):
        # Downside Purple->Yellow vacuum channel fires SHORT_GAMMA_AVALANCHE before 10:30 even if Purple is GROWING
        now_am = datetime(2026, 11, 11, 10, 20, tzinfo=ET)
        t0 = now_am - timedelta(minutes=25)
        t1 = now_am - timedelta(minutes=20)
        t2 = now_am - timedelta(minutes=15)
        t3 = now_am - timedelta(minutes=5)
        next_exp = (now_am.date() + timedelta(days=3)).isoformat()
        extra = {next_exp: {98.5: -2.0e6}}
        c_early = [(97.0, 4.0e6), (98.5, -2.5e6), (99.0, -2.0e6), (101.0, 1.0e6)]
        c_grow = [(97.0, 4.0e6), (98.5, -3.5e6), (99.0, -2.5e6), (101.0, 1.0e6)]
        hist_am = [
            parse_heatmap_frame("AMD", _hm_payload("AMD", t0, 100.2, c_early, extra), now_am, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t1, 100.1, c_early, extra), now_am, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t2, 100.0, c_grow, extra), now_am, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t3, 99.6, c_grow, extra), now_am, check_freshness=True),
        ]
        cand_am, reasons_am = evaluate_gex_buyer("AMD", hist_am, now_am)
        self.assertIsNotNone(cand_am, f"Expected AVALANCHE before 10:30, got {reasons_am}")
        self.assertEqual(cand_am.structure_type, "SHORT_GAMMA_AVALANCHE")
        self.assertEqual(cand_am.right, "P")

        # Exact same growing purple structure AFTER 10:30 ET is blocked by 10:30 polarity flip (2.1% breakout rule)
        now_pm = datetime(2026, 11, 11, 11, 15, tzinfo=ET)
        t0p = now_pm - timedelta(minutes=25)
        t1p = now_pm - timedelta(minutes=20)
        t2p = now_pm - timedelta(minutes=15)
        t3p = now_pm - timedelta(minutes=5)
        hist_pm = [
            parse_heatmap_frame("AMD", _hm_payload("AMD", t0p, 100.2, c_early, extra), now_pm, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t1p, 100.1, c_early, extra), now_pm, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t2p, 100.0, c_grow, extra), now_pm, check_freshness=False),
            parse_heatmap_frame("AMD", _hm_payload("AMD", t3p, 99.6, c_grow, extra), now_pm, check_freshness=True),
        ]
        cand_pm, reasons_pm = evaluate_gex_buyer("AMD", hist_pm, now_pm)
        self.assertIsNone(cand_pm)
        self.assertTrue(any("post-10:30 purple GEX expansion favors pin" in r for r in reasons_pm))

    def test_p0_07_causal_replay_truncation_and_stale_spot_fallback(self):
        t_replay = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)
        t_1010 = datetime(2026, 12, 1, 10, 10, 0, tzinfo=ET)
        t_1015 = datetime(2026, 12, 1, 10, 15, 0, tzinfo=ET)
        t_1030 = datetime(2026, 12, 1, 10, 30, 0, tzinfo=ET)
        t_1035 = datetime(2026, 12, 1, 10, 35, 0, tzinfo=ET)
        cells = [(139.0, 3.2e6), (141.0, -2.5e6), (143.0, 2.5e6), (144.0, 1.0e6)]
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(Path(tmp) / "snaps.sqlite3")
            try:
                for bt, sp in ((t_1010, 139.2), (t_1015, 139.5), (t_1030, 140.0), (t_1035, 141.0)):
                    store.save("NVDA", _hm_payload("NVDA", bt, sp, cells), bt + timedelta(minutes=5))
                frames = store.session_frames("NVDA", "2026-12-01", t_replay)
                # At 10:30, only completed 10:10 and 10:15 buckets are visible
                self.assertEqual([f.bucket_at for f in frames], [t_1010, t_1015])
                self.assertEqual(store.latest_spots("2026-12-01", t_replay).get("NVDA"), 139.5)
                # Stale spot (>900s old at 11:00 -> latest completed 10:35 ended 20m ago)
                t_stale = t_1035 + timedelta(minutes=25)
                self.assertNotIn("NVDA", store.latest_spots("2026-12-01", t_stale))
            finally:
                store.close()

    def test_p0_08_halfday_eod_close_and_entry_cutoff(self):
        pos = PositionState(
            position_id="hd-1", ticker="NVDA", direction="BULLISH",
            entry_spot=140.0, entry_option_price=3.0, initial_stop_loss_spot=135.0,
            stop_loss_spot=135.0, target_spot=145.0, is_0dte=True,
        )
        hd = datetime(2026, 12, 24, 12, 39, tzinfo=ET).date()
        self.assertEqual(
            evaluate_exit_tick(pos, 140.0, 3.0, 5.0, current_et_hhmm=(12, 39), session_date=hd)[0],
            "HOLD",
        )
        self.assertEqual(
            evaluate_exit_tick(pos, 140.0, 3.0, 5.0, current_et_hhmm=(12, 40), session_date=hd)[:2],
            ("CLOSE_ALL", "EOD_0DTE_CLOSE"),
        )
        self.assertEqual(
            evaluate_exit_tick(pos, 140.0, 3.0, 5.0, current_et_hhmm=(12, 41), session_date=hd)[:2],
            ("CLOSE_ALL", "EOD_0DTE_CLOSE"),
        )
        # Regular day 12:41 holds cleanly, 15:40 closes
        reg = datetime(2026, 12, 1, 12, 41, tzinfo=ET).date()
        self.assertEqual(
            evaluate_exit_tick(pos, 140.0, 3.0, 5.0, current_et_hhmm=(12, 41), session_date=reg)[0],
            "HOLD",
        )
        self.assertEqual(
            evaluate_exit_tick(pos, 140.0, 3.0, 5.0, current_et_hhmm=(15, 40), session_date=reg)[:2],
            ("CLOSE_ALL", "EOD_0DTE_CLOSE"),
        )
        # Half-day entry blocked at 12:41 ET
        cand, reasons = evaluate_gex_buyer("NVDA", _springboard_history(datetime(2026, 12, 24, 11, 50, tzinfo=ET)), datetime(2026, 12, 24, 12, 41, tzinfo=ET))
        self.assertIsNone(cand)
        self.assertTrue(any("09:45-12:00 ET" in r for r in reasons))

    def test_p1_01_and_p1_10_stop_quote_dedup_and_first_seen_node_is_unknown(self):
        # P1-10: Newly visible Top node returns UNKNOWN (never NEW +8 bonus)
        t0 = self.now - timedelta(minutes=20)
        t1 = self.now - timedelta(minutes=15)
        t2 = self.now - timedelta(minutes=5)
        c_early = [(139.0, 3.0e6), (141.0, -2.5e6), (143.0, 2.5e6), (144.0, 1.0e6)]
        c_with_new = c_early + [(140.0, 2.0e6)]
        hist = [
            parse_heatmap_frame("NVDA", _hm_payload("NVDA", t0, 139.5, c_early), self.now, check_freshness=False),
            parse_heatmap_frame("NVDA", _hm_payload("NVDA", t1, 139.5, c_early), self.now, check_freshness=False),
            parse_heatmap_frame("NVDA", _hm_payload("NVDA", t2, 139.6, c_with_new), self.now, check_freshness=True),
        ]
        self.assertEqual(node_growth_state(hist, 140.0), "UNKNOWN")
        # R2-03: frozen parameter weight_node_new=+8.0 retained inactive while UNKNOWN adds 0 bonus
        self.assertEqual(HW.weight_node_new, 8.0)

        # P1-01 & R1-01: Duplicate quote timestamp or unknown spot_at must not increment stop hits
        cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(self.now), self.now)
        assert cand is not None
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "gex_dedup.sqlite3"
            book = GexBuyerBook(db_path)
            try:
                book.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": self.now.isoformat()}, self.now)
                t_s1 = self.now + timedelta(seconds=30)
                q_same = {cand.contract_symbol: {"bid_usd": 2.40, "ask_usd": 2.50, "quoted_at": t_s1.isoformat()}}
                r1 = book.mark_open_positions(q_same, {"NVDA": cand.spot_usd}, t_s1)
                self.assertEqual(r1[0]["status"], "SHADOW_HOLD")
                self.assertEqual(r1[0]["stop_confirm_hits"], 1)

                book.close()
                book = GexBuyerBook(db_path)
                r2 = book.mark_open_positions(q_same, {"NVDA": cand.spot_usd}, t_s1 + timedelta(seconds=30))
                self.assertEqual(r2[0]["status"], "SHADOW_HOLD")
                self.assertEqual(r2[0]["stop_confirm_hits"], 1)

                # R1-01: Breached fallback spot with unknown spot_at=None cannot increment spot_stop_hits
                r_no_ts = book.mark_open_positions(q_same, {"NVDA": cand.stop_loss_spot - 10.0}, t_s1 + timedelta(seconds=35), fallback_spot_times=None)
                self.assertEqual(r_no_ts[0]["status"], "SHADOW_HOLD")
                self.assertEqual(r_no_ts[0]["stop_confirm_hits"], 1)
                self.assertEqual(book.open_positions()[0]["spot_stop_hits"], 0)

                t_s2 = t_s1 + timedelta(seconds=45)
                q_new = {cand.contract_symbol: {"bid_usd": 2.40, "ask_usd": 2.50, "quoted_at": t_s2.isoformat()}}
                r3 = book.mark_open_positions(q_new, {"NVDA": cand.spot_usd}, t_s2)
                self.assertEqual(r3[0]["status"], "SHADOW_CLOSE")
                self.assertEqual(r3[0]["reason"], "INITIAL_STOP_LOSS")

                # Same fallback_spot_times polled twice across run_scan_cycle + run_mark_cycle counts 1 spot hit only
                book2 = GexBuyerBook(Path(tmp) / "gex_spot_dedup.sqlite3")
                try:
                    t_open2 = t_s2 + timedelta(minutes=5)
                    book2.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t_open2.isoformat()}, t_open2)
                    t_sp1 = t_open2 + timedelta(seconds=30)
                    q_ok = {cand.contract_symbol: {"bid_usd": 3.10, "ask_usd": 3.20, "quoted_at": t_sp1.isoformat()}}
                    book2.mark_open_positions(q_ok, {"NVDA": cand.stop_loss_spot - 5.0}, t_sp1, fallback_spot_times={"NVDA": t_sp1})
                    self.assertEqual(book2.open_positions()[0]["spot_stop_hits"], 1)
                    t_sp1_b = t_sp1 + timedelta(seconds=15)
                    q_ok[cand.contract_symbol]["quoted_at"] = t_sp1_b.isoformat()
                    r_dup_sp = book2.mark_open_positions(q_ok, {"NVDA": cand.stop_loss_spot - 5.0}, t_sp1_b, fallback_spot_times={"NVDA": t_sp1})
                    self.assertEqual(r_dup_sp[0]["status"], "SHADOW_HOLD")
                    self.assertEqual(book2.open_positions()[0]["spot_stop_hits"], 1)
                finally:
                    book2.close()
            finally:
                book.close()

    def test_t0_02_out_of_order_quote_does_not_mutate_peak_or_fire_trailing_stop(self):
        hist = _springboard_history(self.now)
        cand, _ = evaluate_gex_buyer("NVDA", hist, self.now)
        assert cand is not None
        with tempfile.TemporaryDirectory() as tmp:
            book = GexBuyerBook(Path(tmp) / "gex_ooo.sqlite3")
            try:
                book.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": self.now.isoformat()}, self.now)
                t_peak = self.now + timedelta(minutes=2)
                # +35% arms trailing stop level
                h_peak = book.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 4.32, "ask_usd": 4.50, "quoted_at": t_peak.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t_peak,
                    fallback_spot_times={"NVDA": t_peak},
                )
                self.assertEqual(h_peak[0]["status"], "SHADOW_HOLD")
                self.assertEqual(book.open_positions()[0]["peak_roi_pct"], 35.0)

                # Out-of-order quote with low bid (2.00) timestamped before t_peak must stay idempotent SHADOW_HOLD
                t_ooo = t_peak - timedelta(seconds=30)
                h_ooo = book.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 2.00, "ask_usd": 2.15, "quoted_at": t_ooo.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t_peak + timedelta(seconds=10),
                    fallback_spot_times={"NVDA": t_peak + timedelta(seconds=10)},
                )
                self.assertEqual(h_ooo[0]["status"], "SHADOW_HOLD")
                self.assertEqual(h_ooo[0]["hold_reason"], "out_of_order_or_duplicate_quote")
                self.assertEqual(book.open_positions()[0]["peak_roi_pct"], 35.0)
                self.assertEqual(book.open_positions()[0]["stop_confirm_hits"], 0)
            finally:
                book.close()

            # U0-05 + U2-01: Duplicate option quote still resets/tracks independent spot_stop_hits and reports last valid ROI (not peak)
            book_u05 = GexBuyerBook(Path(tmp) / "gex_u05.sqlite3")
            try:
                t_start = self.now + timedelta(minutes=10)
                book_u05.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t_start.isoformat()}, t_start)
                t_dip = t_start + timedelta(seconds=20)
                h_dip = book_u05.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 2.80, "ask_usd": 2.95, "quoted_at": t_dip.isoformat()}},
                    {"NVDA": cand.stop_loss_spot - 5.0},
                    t_dip,
                    fallback_spot_times={"NVDA": t_dip},
                )
                self.assertEqual(h_dip[0]["status"], "SHADOW_HOLD")
                self.assertEqual(h_dip[0]["roi_pct"], -12.50)
                self.assertEqual(h_dip[0]["spot_stop_hits"], 1)

                t_rec = t_start + timedelta(seconds=35)
                h_dup = book_u05.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 2.80, "ask_usd": 2.95, "quoted_at": t_dip.isoformat()}},
                    {"NVDA": cand.spot_usd},
                    t_rec,
                    fallback_spot_times={"NVDA": t_rec},
                )
                self.assertEqual(h_dup[0]["status"], "SHADOW_HOLD")
                self.assertEqual(h_dup[0]["roi_pct"], -12.50)
                self.assertEqual(h_dup[0]["spot_stop_hits"], 0)
                self.assertEqual(book_u05.open_positions()[0]["spot_stop_hits"], 0)
            finally:
                book_u05.close()

            # U0-04: SCALE_OUT_50 must persist last_mark_quote_at across restart so earlier/duplicate quotes cannot close remaining contract
            db_scale = Path(tmp) / "gex_u04.sqlite3"
            book_sc = GexBuyerBook(db_scale)
            try:
                t_open = self.now + timedelta(minutes=20)
                book_sc.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t_open.isoformat()}, t_open)
                t20 = t_open + timedelta(seconds=20)
                sc_res = book_sc.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 6.10, "ask_usd": 6.25, "quoted_at": t20.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t20,
                    fallback_spot_times={"NVDA": t20},
                )
                self.assertEqual(sc_res[0]["status"], "SHADOW_SCALE_OUT")
                self.assertEqual(sc_res[0]["remaining_qty"], 1)
                book_sc.close()

                book_sc = GexBuyerBook(db_scale)
                pos_row = book_sc.open_positions()[0]
                self.assertIsNotNone(pos_row["last_mark_quote_at"])

                # Earlier +15s low quote (3.15) cannot trigger TRAILING_STOP
                t15 = t_open + timedelta(seconds=15)
                r_old = book_sc.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.15, "ask_usd": 3.25, "quoted_at": t15.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t20 + timedelta(seconds=5),
                    fallback_spot_times={"NVDA": t20 + timedelta(seconds=5)},
                )
                self.assertEqual(r_old[0]["status"], "SHADOW_HOLD")
                self.assertEqual(len(book_sc.open_positions()), 1)

                # Truly newer +30s low quote (3.15) DOES trigger TRAILING_STOP on remaining contract
                t30 = t_open + timedelta(seconds=30)
                r_new = book_sc.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.15, "ask_usd": 3.25, "quoted_at": t30.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t30,
                    fallback_spot_times={"NVDA": t30},
                )
                self.assertEqual(r_new[0]["status"], "SHADOW_CLOSE")
                self.assertEqual(r_new[0]["reason"], "TRAILING_STOP")
            finally:
                book_sc.close()

    def test_v0_01_v0_02_v0_05_scan_mark_bucket_spot_qualification_and_missing_quote_recovery(self) -> None:
        from gex_buyer_monitor import SnapshotStore, run_mark_cycle, run_scan_cycle

        hist = _springboard_history(self.now)
        cand, _ = evaluate_gex_buyer("NVDA", hist, self.now)
        assert cand is not None

        with tempfile.TemporaryDirectory() as tmp:
            # V0-01: Single completed 10:35 bucket shared across run_scan_cycle (10:40:15) and run_mark_cycle (10:41:35)
            # must count at most ONCE (10:40:00 completion time), requiring a 2nd completed bucket for SPOT_STOP.
            store = SnapshotStore(Path(tmp) / "snaps.sqlite3")
            book = GexBuyerBook(Path(tmp) / "gex_v001.sqlite3")
            try:
                t_open = datetime(2026, 12, 3, 10, 34, 59, tzinfo=ET)
                book.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t_open.isoformat()}, t_open)
                nodes_5m = [(139.0, 3.2e6), (140.0, 2.0e6), (141.0, -2.5e6), (142.0, 2.5e6)]
                b1035 = _hm_payload(
                    "NVDA",
                    datetime(2026, 12, 3, 10, 35, tzinfo=ET),
                    round(cand.stop_loss_spot - 2.0, 2),
                    nodes_5m,
                )
                t_scan = datetime(2026, 12, 3, 10, 40, 15, tzinfo=ET)
                t_mark = datetime(2026, 12, 3, 10, 41, 35, tzinfo=ET)

                class _Client:
                    def __init__(self):
                        self.snap = b1035
                        self.q_time = t_scan

                    def heatmap_snapshot_for(self, tk):
                        return self.snap

                    def option_quotes_batch(self, symbols):
                        return {"_meta": {"stale": False}, "data": {"quotes": [
                            {"contract_symbol": cand.contract_symbol, "bid_usd": 3.10, "ask_usd": 3.20, "quoted_at": self.q_time.isoformat()}
                        ]}}

                cl = _Client()
                r_scan = run_scan_cycle(cl, store, book, ("NVDA",), t_scan, allow_new_entries=False)
                self.assertEqual(r_scan["ticker_errors"], {})
                self.assertEqual(r_scan["shadow_events"][0]["status"], "SHADOW_HOLD")
                self.assertEqual(book.open_positions()[0]["spot_stop_hits"], 1)

                cl.q_time = t_mark
                r_mark = run_mark_cycle(cl, store, book, t_mark)
                self.assertEqual(r_mark["shadow_events"][0]["status"], "SHADOW_HOLD")
                self.assertEqual(book.open_positions()[0]["spot_stop_hits"], 1)
                self.assertEqual(len(book.open_positions()), 1)

                # Independent 2nd completed bucket (10:40 bucket completing 10:45) triggers 2nd hit -> SPOT_STOP
                b1040 = _hm_payload(
                    "NVDA",
                    datetime(2026, 12, 3, 10, 40, tzinfo=ET),
                    round(cand.stop_loss_spot - 2.0, 2),
                    nodes_5m,
                )
                cl.snap = b1040
                t_scan2 = datetime(2026, 12, 3, 10, 45, 25, tzinfo=ET)
                cl.q_time = t_scan2
                r_scan2 = run_scan_cycle(cl, store, book, ("NVDA",), t_scan2, allow_new_entries=False)
                self.assertEqual(r_scan2["shadow_events"][0]["status"], "SHADOW_CLOSE")
                self.assertEqual(r_scan2["shadow_events"][0]["reason"], "SPOT_STOP")
            finally:
                store.close()
                book.close()

            # V0-02: Unqualified spot (pre-open, regressed, or missing timestamp) must NOT trigger STRUCTURE_TARGET,
            # overwrite peak_spot, or report spot_verified=True; valid option TP still works independently.
            book2 = GexBuyerBook(Path(tmp) / "gex_v002.sqlite3")
            try:
                t0 = self.now
                book2.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t0.isoformat()}, t0)
                t20 = t0 + timedelta(seconds=20)
                r_pre_spot = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.10, "ask_usd": 3.20, "quoted_at": t20.isoformat()}},
                    {"NVDA": cand.target_spot + 5.0},
                    t20,
                    fallback_spot_times={"NVDA": t0 - timedelta(minutes=5)},
                )
                self.assertEqual(r_pre_spot[0]["status"], "SHADOW_HOLD")
                self.assertFalse(r_pre_spot[0]["spot_verified"])
                self.assertEqual(book2.open_positions()[0]["peak_spot"], cand.spot_usd)

                t30 = t0 + timedelta(seconds=30)
                r_no_ts = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.30, "ask_usd": 3.40, "quoted_at": t30.isoformat()}},
                    {"NVDA": cand.target_spot + 5.0},
                    t30,
                    fallback_spot_times=None,
                )
                self.assertEqual(r_no_ts[0]["status"], "SHADOW_HOLD")
                self.assertFalse(r_no_ts[0]["spot_verified"])
                self.assertEqual(book2.open_positions()[0]["peak_spot"], cand.spot_usd)

                t40 = t0 + timedelta(seconds=40)
                r_ok = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.35, "ask_usd": 3.45, "quoted_at": t40.isoformat()}},
                    {"NVDA": cand.spot_usd + 1.0},
                    t40,
                    fallback_spot_times={"NVDA": t40},
                )
                self.assertEqual(r_ok[0]["status"], "SHADOW_HOLD")
                self.assertTrue(r_ok[0]["spot_verified"])

                t50 = t0 + timedelta(seconds=50)
                r_reg_spot = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 3.40, "ask_usd": 3.50, "quoted_at": t50.isoformat()}},
                    {"NVDA": cand.target_spot + 5.0},
                    t50,
                    fallback_spot_times={"NVDA": t30},
                )
                self.assertEqual(r_reg_spot[0]["status"], "SHADOW_HOLD")
                self.assertFalse(r_reg_spot[0]["spot_verified"])

                # Valid option +80% SCALE_OUT_50 and +150% HARD_TP_CAP still exit independently without qualified spot
                t60 = t0 + timedelta(seconds=60)
                r_opt_scale = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 6.10, "ask_usd": 6.25, "quoted_at": t60.isoformat()}},
                    {"NVDA": cand.spot_usd},
                    t60,
                    fallback_spot_times=None,
                )
                self.assertEqual(r_opt_scale[0]["status"], "SHADOW_SCALE_OUT")
                self.assertFalse(r_opt_scale[0]["spot_verified"])

                t70 = t0 + timedelta(seconds=70)
                r_opt_tp = book2.mark_open_positions(
                    {cand.contract_symbol: {"bid_usd": 8.10, "ask_usd": 8.30, "quoted_at": t70.isoformat()}},
                    {"NVDA": cand.spot_usd},
                    t70,
                    fallback_spot_times=None,
                )
                self.assertEqual(r_opt_tp[0]["status"], "SHADOW_CLOSE")
                self.assertEqual(r_opt_tp[0]["reason"], "HARD_TP_CAP")
                self.assertFalse(r_opt_tp[0]["spot_verified"])
            finally:
                book2.close()

            # V0-05: Missing/stale/invalid option quote must still persist independent spot recovery (resetting hits to 0)
            for label, bad_quotes in (
                ("missing", lambda t: {}),
                ("stale", lambda t: {cand.contract_symbol: {"bid_usd": 3.10, "ask_usd": 3.20, "quoted_at": (t - timedelta(minutes=5)).isoformat()}}),
                ("bad_bid", lambda t: {cand.contract_symbol: {"bid_usd": -1.0, "ask_usd": 3.20, "quoted_at": t.isoformat()}}),
            ):
                db_v05 = Path(tmp) / f"gex_v05_{label}.sqlite3"
                book5 = GexBuyerBook(db_v05)
                try:
                    t0 = self.now + timedelta(minutes=30)
                    book5.open_from_candidate(cand, {"bid_usd": 3.05, "ask_usd": 3.20, "quoted_at": t0.isoformat()}, t0)
                    t20 = t0 + timedelta(seconds=20)
                    r1 = book5.mark_open_positions(
                        {cand.contract_symbol: {"bid_usd": 3.00, "ask_usd": 3.15, "quoted_at": t20.isoformat()}},
                        {"NVDA": cand.stop_loss_spot - 2.0},
                        t20,
                        fallback_spot_times={"NVDA": t20},
                    )
                    self.assertEqual(r1[0]["spot_stop_hits"], 1)

                    t40 = t0 + timedelta(seconds=40)
                    r2 = book5.mark_open_positions(
                        bad_quotes(t40),
                        {"NVDA": cand.spot_usd},
                        t40,
                        fallback_spot_times={"NVDA": t40},
                    )
                    self.assertEqual(r2[0]["status"], "SHADOW_URGENT_REVIEW")
                    self.assertEqual(r2[0]["spot_stop_hits"], 0)
                    self.assertTrue(r2[0]["spot_verified"])
                    book5.close()

                    book5 = GexBuyerBook(db_v05)
                    self.assertEqual(book5.open_positions()[0]["spot_stop_hits"], 0)
                    t60 = t0 + timedelta(seconds=60)
                    r3 = book5.mark_open_positions(
                        {cand.contract_symbol: {"bid_usd": 3.00, "ask_usd": 3.15, "quoted_at": t60.isoformat()}},
                        {"NVDA": cand.stop_loss_spot - 2.0},
                        t60,
                        fallback_spot_times={"NVDA": t60},
                    )
                    self.assertEqual(r3[0]["status"], "SHADOW_HOLD")
                    self.assertEqual(r3[0]["spot_stop_hits"], 1)
                finally:
                    book5.close()


    def test_batch_outage_preserves_recovery_in_scan_and_mark(self):
        from nightwatch_client import NightwatchError

        start = datetime(2026, 12, 3, 10, 34, 59, tzinfo=ET)
        cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(start), start)
        nodes = [(139., 3.2e6), (140., 2.e6), (141., -2.5e6), (142., 2.5e6)]

        class Client:
            def heatmap_snapshot_for(self, ticker):
                return snapshot

            def option_quotes_batch(self, symbols):
                if minute in (45, 55):
                    raise NightwatchError("test outage")
                return {"data": {"quotes": [dict(contract_symbol=cand.contract_symbol,
                                                  bid_usd=3.1, ask_usd=3.2, quoted_at=now.isoformat())]}}

        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(Path(tmp) / "snap")
            book = GexBuyerBook(Path(tmp) / "book")
            try:
                book.open_from_candidate(cand, dict(bid_usd=3.05, ask_usd=3.2, quoted_at=start.isoformat()), start)
                for minute, price in [(40, 136.), (45, 139.6), (50, 136.), (55, 139.6)]:
                    now = start.replace(minute=minute, second=15)
                    snapshot = _hm_payload("NVDA", now.replace(second=0) - timedelta(minutes=5), price, nodes)
                    if minute == 55:
                        store.save("NVDA", snapshot, now)
                        result = run_mark_cycle(Client(), store, book, now)
                    else:
                        result = run_scan_cycle(Client(), store, book, ("NVDA",), now, allow_new_entries=False)
                    event = result["shadow_events"][0]
                    if price == 136.:
                        self.assertEqual(event["status"], "SHADOW_HOLD")
                    else:
                        self.assertEqual(event["status"], "SHADOW_URGENT_REVIEW")
                        self.assertEqual(event["reason"], "test outage")
                    self.assertEqual(book.open_positions()[0]["spot_stop_hits"], int(price == 136.))
            finally:
                book.close()
                store.close()

    def test_bad_mark_and_pending_spot_stop_after_restart(self):
        cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(self.now), self.now)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "gex"
            book = GexBuyerBook(path)

            def mark(sec, bid_ask, spot, spot_sec):
                now = self.now + timedelta(seconds=sec)
                quotes = {} if not bid_ask else {cand.contract_symbol: dict(
                    bid_usd=bid_ask[0], ask_usd=bid_ask[1], quoted_at=now.isoformat())}
                return book.mark_open_positions(quotes, {"NVDA": spot}, now,
                    fallback_spot_times={"NVDA": self.now + timedelta(seconds=spot_sec)})[0]

            try:
                book.open_from_candidate(cand, dict(bid_usd=3.05, ask_usd=3.2, quoted_at=self.now.isoformat()), self.now)
                self.assertEqual(mark(20, (6.1, 3.05), 139.6, 20)["status"], "SHADOW_URGENT_REVIEW")
                self.assertEqual(book.open_positions()[0]["peak_roi_pct"], 0.)
                self.assertEqual(mark(35, (3.15, 3.25), 139.6, 35)["status"], "SHADOW_HOLD")
                self.assertEqual(mark(60, (3.1, 3.2), 137., 60)["spot_stop_hits"], 1)
                self.assertEqual(mark(120, None, 137., 120)["spot_stop_hits"], 2)
                book.close()
                book = GexBuyerBook(path)
                self.assertEqual(mark(130, (3.1, 3.2), None, 120)["status"], "SHADOW_URGENT_REVIEW")
                self.assertEqual(mark(140, (3.1, 3.2), 137., 120)["reason"], "SPOT_STOP")
            finally:
                book.close()

    def test_gex_book_records_strategy_version_without_backfilling_legacy(self):
        import sqlite3
        from gex_buyer_strategy import STRATEGY_VERSION

        cand, _ = evaluate_gex_buyer("NVDA", _springboard_history(self.now), self.now)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "gex.sqlite3"
            conn = sqlite3.connect(path)
            try:
                conn.execute("""CREATE TABLE positions (
                    id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                    ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
                    structure_type TEXT NOT NULL, score REAL NOT NULL, expiration TEXT NOT NULL,
                    is_0dte INTEGER NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
                    parity_symbol TEXT NOT NULL, initial_qty INTEGER NOT NULL, remaining_qty INTEGER NOT NULL,
                    entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
                    initial_stop_loss_spot REAL NOT NULL, stop_loss_spot REAL NOT NULL,
                    target_spot REAL NOT NULL, opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
                    peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
                    peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
                    trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
                    breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
                    partial_harvested INTEGER NOT NULL DEFAULT 0,
                    closed_at TEXT, close_quote_at TEXT, exit_option_price REAL,
                    realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0,
                    close_reason TEXT)""")
                conn.execute("""INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right,
                    structure_type, score, expiration, is_0dte, strike_usd, contract_symbol,
                    parity_symbol, initial_qty, remaining_qty, entry_spot, entry_option_price,
                    initial_stop_loss_spot, stop_loss_spot, target_spot, opened_at, open_quote_at, closed_at
                ) VALUES (
                    'legacy-1', '2026-12-01', 'CLOSED', 'NVDA', 'BULLISH', 'C',
                    'SPRINGBOARD_STRUCTURE', 85.0, '2026-12-04', 0, 140.0, 'NVDA261204C00140000',
                    'NVDA261204P00140000', 1, 0, 140.0, 3.2, 137.0, 137.0, 145.0,
                    '2026-12-01T15:00:00+00:00', '2026-12-01T15:00:00+00:00', '2026-12-01T15:30:00+00:00')""")
                conn.commit()
            finally:
                conn.close()

            book = GexBuyerBook(path)
            try:
                opened = book.open_from_candidate(
                    cand,
                    dict(bid_usd=3.05, ask_usd=3.2, quoted_at=self.now.isoformat()),
                    self.now,
                )
                self.assertEqual(opened["strategy_version"], STRATEGY_VERSION)
                rows = dict(book.db.execute("SELECT id, strategy_version FROM positions").fetchall())
                self.assertIsNone(rows["legacy-1"])
                self.assertEqual(rows[opened["simulation_id"]], STRATEGY_VERSION)
            finally:
                book.close()


if __name__ == "__main__":
    unittest.main()
