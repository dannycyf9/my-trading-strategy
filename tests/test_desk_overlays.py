"""Unit tests for causal chart overlays & structure diagnostics (`desk_overlays.py`)."""

from __future__ import annotations

from datetime import datetime, timezone
import unittest
from zoneinfo import ZoneInfo

from desk_overlays import (
    aggregate_candles,
    compute_cumulative_flow,
    compute_gex_diagnostics,
    compute_ict_overlays,
    compute_resonance_signals,
    compute_vwap_bands,
    format_heatmap_grid,
)

ET = ZoneInfo("America/New_York")


def _et_ts(date_str: str, hm: str) -> int:
    dt = datetime.fromisoformat(f"{date_str}T{hm}:00").replace(tzinfo=ET)
    return int(dt.astimezone(timezone.utc).timestamp())


class TestDeskOverlays(unittest.TestCase):
    def test_1_aggregate_candles_5m_and_15m(self) -> None:
        base = _et_ts("2026-12-02", "09:30")
        bars_1m = [
            {"time": base + i * 60, "open": 100.0 + i, "high": 102.0 + i, "low": 99.0 + i, "close": 101.0 + i, "volume": 10.0}
            for i in range(15)
        ]
        bars_5m = aggregate_candles(bars_1m, 300)
        self.assertEqual(len(bars_5m), 3)
        self.assertEqual(bars_5m[0]["open"], 100.0)
        self.assertEqual(bars_5m[0]["close"], 105.0)
        self.assertEqual(bars_5m[0]["high"], 106.0)
        self.assertEqual(bars_5m[0]["low"], 99.0)
        self.assertAlmostEqual(bars_5m[0]["volume"], 50.0)

        bars_15m = aggregate_candles(bars_1m, 900)
        self.assertEqual(len(bars_15m), 1)
        self.assertAlmostEqual(bars_15m[0]["volume"], 150.0)

    def test_2_compute_vwap_bands_all_three_bases(self) -> None:
        base = _et_ts("2026-12-02", "09:30")
        bars = [
            {"time": base, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 100.0},
            {"time": base + 60, "open": 100.0, "high": 104.0, "low": 102.0, "close": 103.0, "volume": 300.0},
        ]
        res_vol = compute_vwap_bands(bars, is_index=False)
        self.assertEqual(res_vol["basis"], "VOLUME_VWAP")
        self.assertEqual(len(res_vol["series"]), 2)
        # TP1=100 w=100, TP2=103 w=300 => weighted avg = 102.25
        self.assertAlmostEqual(res_vol["series"][1]["vwap"], 102.25, places=3)
        self.assertGreater(res_vol["series"][1]["upper1"], res_vol["series"][1]["vwap"])
        self.assertLess(res_vol["series"][1]["lower1"], res_vol["series"][1]["vwap"])

        # Index mode with option premium flow => FLOW_VWAP
        flow_bars = [
            {"time": base, "call_premium_usd": 1000.0, "put_premium_usd": 1000.0},
            {"time": base + 60, "call_premium_usd": 4000.0, "put_premium_usd": 4000.0},
        ]
        res_flow = compute_vwap_bands(bars, flow_bars_1m=flow_bars, is_index=True)
        self.assertEqual(res_flow["basis"], "FLOW_VWAP")
        self.assertAlmostEqual(res_flow["series"][1]["vwap"], 102.4, places=3)

        # Index mode without matching flow weights => TWAP
        res_twap = compute_vwap_bands(bars, flow_bars_1m=[], is_index=True)
        self.assertEqual(res_twap["basis"], "TWAP")
        self.assertAlmostEqual(res_twap["series"][1]["vwap"], 101.5, places=3)

    def test_3_compute_ict_overlays_causal_fvg_ib_gap_and_sweeps(self) -> None:
        base = _et_ts("2026-12-02", "09:30")
        bars = []
        # Create 25 bars inside 09:30-10:00 ET
        # Bar 0..2: Bullish FVG between b0.high=101 and b2.low=103, then later mitigated at bar 5
        for i in range(25):
            t = base + i * 60
            bars.append({"time": t, "open": 104.0, "high": 105.0, "low": 103.5, "close": 104.2, "volume": 100.0})
        bars[0] = {"time": base, "open": 100.0, "high": 101.0, "low": 99.5, "close": 100.5, "volume": 100.0}
        bars[1] = {"time": base + 60, "open": 100.5, "high": 103.5, "low": 100.5, "close": 103.2, "volume": 150.0}
        bars[2] = {"time": base + 120, "open": 103.2, "high": 104.5, "low": 103.0, "close": 104.0, "volume": 120.0}
        # Mitigate the BULL_FVG (mid=102.0) at bar 5 (after creation index 2)
        bars[5] = {"time": base + 300, "open": 103.5, "high": 103.8, "low": 101.8, "close": 103.0, "volume": 130.0}
        # BSL Sweep at bar 20: prior 15 bars max high <= 105.0, spike high 107.0 then close < 105 and close < open
        bars[20] = {"time": base + 20 * 60, "open": 104.8, "high": 107.0, "low": 104.0, "close": 104.1, "volume": 200.0}

        ict = compute_ict_overlays(bars, prev_close=98.0, session_date_et="2026-12-02")
        self.assertAlmostEqual(ict["session_open"], 100.0)
        self.assertAlmostEqual(ict["prev_close"], 98.0)
        self.assertAlmostEqual(ict["gap_mid"], 99.0)
        self.assertAlmostEqual(ict["ibh"], 107.0)
        self.assertAlmostEqual(ict["ibl"], 99.5)
        self.assertEqual(len(ict["sessions"]), 10)
        self.assertIsNotNone(ict["first_p_fvg"])
        self.assertTrue(ict["first_p_fvg"]["is_first_p_fvg"])

        bull_fvgs = [f for f in ict["fvgs"] if f["kind"] == "BULL_FVG"]
        self.assertTrue(len(bull_fvgs) >= 1)
        f0 = bull_fvgs[0]
        self.assertTrue(f0["mitigated"])
        self.assertEqual(f0["mitigated_time"], base + 300)
        self.assertEqual(f0["start_time"], base)

        bsl = [s for s in ict["sweeps"] if s["kind"] == "BSL_SWEEP"]
        self.assertEqual(len(bsl), 1)
        self.assertEqual(bsl[0]["time"], base + 20 * 60)
        self.assertIn("cisd_confirmed", bsl[0])
        self.assertIn("srp_score", bsl[0])

    def test_3b_ifvg_inversion_and_late_macro_tags(self) -> None:
        base = _et_ts("2026-12-02", "15:25")
        bars = [{"time": base + i * 60, "open": 105.0, "high": 105.5, "low": 104.5, "close": 105.0, "volume": 100.0} for i in range(30)]
        # Create a 09:30-style FVG inside bars? Wait: use late session sweep at 15:40 (CM-1) and 15:52 (CM-3)
        bars[2] = {"time": base + 120, "open": 106.0, "high": 108.0, "low": 106.0, "close": 107.5, "volume": 100.0}
        # Inversion bar closes below bars[0].high (105.5) -> BEAR_IFVG
        bars[3] = {"time": base + 180, "open": 107.0, "high": 107.2, "low": 104.0, "close": 104.2, "volume": 100.0}
        # BSL sweep at 15:42 (index 17)
        bars[17] = {"time": _et_ts("2026-12-02", "15:42"), "open": 105.3, "high": 109.0, "low": 104.8, "close": 104.9, "volume": 100.0}
        ict = compute_ict_overlays(bars, prev_close=105.0, session_date_et="2026-12-02")
        self.assertTrue(any(f["inverted"] and f["inverted_kind"] == "BEAR_IFVG" for f in ict["fvgs"]))
        self.assertTrue(any(s["macro_tag"] == "CM-1 15:30预谋" for s in ict["sweeps"]))

    def test_4_compute_gex_diagnostics_cumulative_flow_and_heatmap(self) -> None:
        gex_live = {
            "spot_usd": 7400.0,
            "summary": {
                "total_gex_usd": 50_000_000.0,
                "king_strike_usd": 7415.0,
                "gamma_flip_usd": 7380.0,
                "call_wall_strike_usd": 7420.0,
                "put_wall_strike_usd": 7370.0,
            },
            "strikes": [
                {"rank": 1, "strike_usd": 7415.0, "net_gex_usd": 30_000_000.0, "node_type": "KING", "relative_strength": 1.0},
                {"rank": 2, "strike_usd": 7380.0, "net_gex_usd": -20_000_000.0, "node_type": "PUT_WALL", "relative_strength": 0.67},
            ],
        }
        diag = compute_gex_diagnostics(gex_live, 7400.0)
        self.assertTrue(diag["available"])
        self.assertEqual(diag["regime"], "POSITIVE_GAMMA")
        self.assertIn("跳板结构", diag["structure_label"])
        self.assertGreater(diag["spot_vs_flip_pct"], 0.0)
        self.assertLess(diag["spot_vs_king_pct"], 0.0)
        self.assertEqual(len(diag["top_strikes"]), 2)

        flow = compute_cumulative_flow([
            {"time": 600, "call_premium_usd": 2000.0, "put_premium_usd": 500.0},
            {"time": 660, "call_premium_usd": 1000.0, "put_premium_usd": 2000.0},
        ])
        self.assertEqual(len(flow["bars"]), 2)
        self.assertAlmostEqual(flow["bars"][0]["cum_net_cp"], 1500.0)
        self.assertAlmostEqual(flow["bars"][1]["cum_net_cp"], 500.0)
        self.assertAlmostEqual(flow["summary"]["total_net_usd"], 500.0)

        hm = format_heatmap_grid(
            {
                "ticker": "SPX",
                "metric": "gex",
                "expirations": ["2026-12-02", "2026-12-03"],
                "strikes_usd": [[7395.0, 7400.0, 7405.0], [7400.0, 7410.0]],
                "net_usd": [[-1e7, 2e7, 5e7], [1e7, -3e7]],
                "spot_usd": 7400.0,
            },
            7400.0,
            strikes_each_side=5,
        )
        self.assertTrue(hm["available"])
        self.assertEqual(hm["strikes"], [7410.0, 7405.0, 7400.0, 7395.0])
        king_cells = [c for row in hm["rows"] for c in row["cells"] if c["is_king"]]
        self.assertEqual(len(king_cells), 1)
        self.assertEqual(king_cells[0]["strike"], 7405.0)

    def test_5_vwap_2sigma_and_causal_multi_indicator_resonance(self) -> None:
        base = _et_ts("2026-12-02", "09:30")
        bars = []
        orders = []

        # 0..9: initial selloff 7402 -> 7386 on Put-buying surge
        for i in range(10):
            t = base + i * 60
            px = 7402.0 - i * 1.6
            bars.append({"time": t, "open": px + 0.6, "high": px + 1.0, "low": px - 1.2, "close": px, "volume": 0.0})
            orders.append({"ts_ms": t * 1000, "right": "P", "side": "AT_ASK", "premium_usd": 450_000.0})

        # 10: bottom absorption + Put exhaustion + flow flip BULL! (low wick + Put Bid + Call Ask, close up)
        t10 = base + 10 * 60
        bars.append({"time": t10, "open": 7386.5, "high": 7390.5, "low": 7384.0, "close": 7390.0, "volume": 0.0})
        orders.append({"ts_ms": t10 * 1000, "right": "P", "side": "AT_BID", "premium_usd": 400_000.0})
        orders.append({"ts_ms": t10 * 1000 + 5000, "right": "C", "side": "AT_ASK", "premium_usd": 350_000.0})

        # 11..16: rally high & stretch above +2sigma VWAP (bar 15 tries to chase BULL — must be suppressed by Anti-Chase!)
        for k in range(6):
            idx = 11 + k
            t = base + idx * 60
            px = 7392.0 + k * 5.0
            bars.append({"time": t, "open": px - 3.5, "high": px + 0.5, "low": px - 3.8, "close": px, "volume": 0.0})
            orders.append({"ts_ms": t * 1000, "right": "C", "side": "AT_ASK", "premium_usd": 700_000.0 if k < 4 else 180_000.0})

        # 17: Top exhaustion & distribution reversal BEAR! (stretched above VWAP + Call Bid + red close)
        t17 = base + 17 * 60
        bars.append({"time": t17, "open": 7417.5, "high": 7419.5, "low": 7412.0, "close": 7412.5, "volume": 0.0})
        orders.append({"ts_ms": t17 * 1000, "right": "C", "side": "AT_BID", "premium_usd": 650_000.0})
        orders.append({"ts_ms": t17 * 1000 + 2000, "right": "P", "side": "AT_ASK", "premium_usd": 400_000.0})

        vwap = compute_vwap_bands(bars, is_index=True)
        self.assertIn("upper2", vwap["series"][-1])
        self.assertIn("lower2", vwap["series"][-1])
        self.assertGreater(vwap["series"][-1]["upper2"], vwap["series"][-1]["upper1"])

        # Fake late bull pulse at stretched bar 15 to verify anti-chase suppression
        pulse_markers = [{"ts_ms": (base + 15 * 60) * 1000, "direction": "BULL", "state": "TREND_IGNITION"}]
        sigs = compute_resonance_signals(
            bars,
            flow_orders=orders,
            pulse_markers=pulse_markers,
            vwap_series=vwap["series"],
        )

        # Must catch bottom BULL reversal at t10 and top BEAR reversal at t17, and NOT chase at t15!
        bull_t10 = [s for s in sigs if s["time"] == t10 and s["direction"] == "BULL"]
        self.assertTrue(bull_t10, f"Expected bottom BULL resonance at t10, got {sigs}")
        self.assertGreaterEqual(bull_t10[0]["tier"], 2)

        chase_t15 = [s for s in sigs if s["time"] == (base + 15 * 60) and s["direction"] == "BULL"]
        self.assertEqual(chase_t15, [])

        bear_t17 = [s for s in sigs if s["time"] == t17 and s["direction"] == "BEAR"]
        self.assertTrue(bear_t17, f"Expected top BEAR resonance at t17, got {sigs}")
        self.assertIn("★Call多竭", bear_t17[0]["tags"])

        # Verify fallback to flow_bars_1m when no order tape exists
        flow_bars = [{"time": b["time"], "call_premium_usd": 200_000.0 if i >= 10 and i <= 15 else 50_000.0, "put_premium_usd": 300_000.0 if i < 10 or i == 17 else 40_000.0} for i, b in enumerate(bars)]
        sigs_fb = compute_resonance_signals(bars, flow_orders=[], flow_bars_1m=flow_bars, vwap_series=vwap["series"])
        self.assertTrue(any(s["source"] == "FLOW_BARS" for s in sigs_fb))

    def test_6_hybrid_orders_and_flow_bars_scale_isolation(self) -> None:
        base = _et_ts("2026-12-03", "09:30")
        bars = []
        flow_bars = []
        for i in range(10):
            t = base + i * 60
            px = 7360.0 - i * 1.4
            bars.append({"time": t, "open": px + 0.5, "high": px + 0.9, "low": px - 1.1, "close": px, "volume": 0.0})
            flow_bars.append({"time": t, "call_premium_usd": 1_000_000.0, "put_premium_usd": 5_000_000.0})
        # Bottom reversal bar 10 in flow_bars_1m ($10M call vs $1M put)
        t10 = base + 10 * 60
        bars.append({"time": t10, "open": 7347.0, "high": 7352.0, "low": 7345.0, "close": 7351.5, "volume": 0.0})
        flow_bars.append({"time": t10, "call_premium_usd": 10_000_000.0, "put_premium_usd": 1_000_000.0})
        # Bar 11 + only 2 tiny live WS orders from a mid-day restart
        t11 = base + 11 * 60
        bars.append({"time": t11, "open": 7351.5, "high": 7353.0, "low": 7351.0, "close": 7352.5, "volume": 0.0})
        flow_bars.append({"time": t11, "call_premium_usd": 6_000_000.0, "put_premium_usd": 1_500_000.0})
        recent_orders = [
            {"ts_ms": t11 * 1000 + 2000, "right": "C", "side": "AT_ASK", "premium_usd": 180_000.0},
            {"ts_ms": t11 * 1000 + 8000, "right": "P", "side": "AT_BID", "premium_usd": 120_000.0},
        ]
        vwap = compute_vwap_bands(bars, flow_bars, is_index=True)
        sigs = compute_resonance_signals(bars, flow_orders=recent_orders, flow_bars_1m=flow_bars, vwap_series=vwap["series"])
        self.assertTrue(any(s["time"] == t10 and s["source"] == "FLOW_BARS" and s["direction"] == "BULL" for s in sigs), f"Expected t10 FLOW_BARS signal, got {sigs}")

    def test_7_cross_index_smt_and_dual_cisd_trap_cap(self) -> None:
        from desk_overlays import compute_cross_index_smt

        base = _et_ts("2026-12-03", "10:00")
        p_bars = []
        s_bars = []
        for i in range(25):
            t = base + i * 60
            # Both drift down modestly over bars 0..17, with prior lows = 7350 (p) / 500 (s)
            p_px = 7360.0 - (i % 5) * 2.0
            s_px = 505.0 - (i % 5) * 0.5
            p_bars.append({"time": t, "open": p_px + 0.5, "high": p_px + 1.0, "low": p_px - 0.5, "close": p_px, "volume": 100.0})
            s_bars.append({"time": t, "open": s_px + 0.2, "high": s_px + 0.4, "low": s_px - 0.2, "close": s_px, "volume": 100.0})
        # Make bar 15 bullish so bar 16 starts a fresh bearish delivery run, then explicit prior swing lows at bar 16
        p_bars[15] = {"time": base + 15 * 60, "open": 7354.0, "high": 7356.0, "low": 7353.5, "close": 7355.5, "volume": 100.0}
        s_bars[15] = {"time": base + 15 * 60, "open": 502.0, "high": 503.0, "low": 501.8, "close": 502.8, "volume": 100.0}
        p_bars[16] = {"time": base + 16 * 60, "open": 7356.0, "high": 7356.5, "low": 7350.0, "close": 7351.0, "volume": 100.0}
        s_bars[16] = {"time": base + 16 * 60, "open": 503.0, "high": 503.2, "low": 500.0, "close": 500.5, "volume": 100.0}
        # Bar 17: Primary sweeps below 7350 and reclaims + breaks CISD (>7356), while sibling holds >= 500 and NEVER breaks CISD (>503)
        p_bars[17] = {"time": base + 17 * 60, "open": 7350.5, "high": 7358.0, "low": 7347.0, "close": 7357.5, "volume": 100.0}
        s_bars[17] = {"time": base + 17 * 60, "open": 501.0, "high": 502.0, "low": 500.5, "close": 501.2, "volume": 100.0}
        # Bars 18..24: sibling remains flat/bearish without breaking CISD -> >4m later becomes SINGLE_ONLY_TRAP
        for j in range(18, 25):
            t = base + j * 60
            p_bars[j] = {"time": t, "open": 7356.0, "high": 7358.0, "low": 7355.0, "close": 7357.0, "volume": 100.0}
            s_bars[j] = {"time": t, "open": 501.5, "high": 501.8, "low": 500.2, "close": 500.8, "volume": 100.0}

        res = compute_cross_index_smt(p_bars, s_bars)
        self.assertTrue(any(e["kind"] == "BULL_SMT" and e["primary_swept"] for e in res["events"]))
        self.assertEqual(res["by_time"][base + 17 * 60]["bull_cisd_status"], "PENDING")
        self.assertEqual(res["latest"]["bull_cisd_status"], "SINGLE_ONLY_TRAP")

    def test_8_dual_index_opening_pool_dual_sweep_vs_single_sweep_reversal(self) -> None:
        from desk_overlays import compute_dual_index_opening_sweep

        t_0930 = _et_ts("2026-12-03", "09:30")
        p_bars: list[dict] = []
        s_bars: list[dict] = []
        # Build OPEN_IB (09:30-09:44 ET): primary [7348..7355], sibling [500..503]
        for m in range(15):
            t = t_0930 + m * 60
            p_bars.append({"time": t, "open": 7350.0, "high": 7355.0 if m == 5 else 7352.0, "low": 7348.0 if m == 10 else 7349.5, "close": 7351.0, "volume": 100.0})
            s_bars.append({"time": t, "open": 501.0, "high": 503.0 if m == 5 else 502.0, "low": 500.0 if m == 10 else 500.5, "close": 501.2, "volume": 100.0})

        # 09:45: bar 15 -> Primary sweeps below OPEN_IB low (7348 -> 7345) while Sibling holds >= 500.2
        t_45 = t_0930 + 15 * 60
        p_bars.append({"time": t_45, "open": 7349.0, "high": 7349.2, "low": 7345.0, "close": 7346.5, "volume": 100.0})
        s_bars.append({"time": t_45, "open": 500.8, "high": 501.0, "low": 500.2, "close": 500.6, "volume": 100.0})

        # 09:46: bar 16 -> Reclaim back above 7348 + Sibling bullish close above 500.0 + displacement (>=0.35*ATR from 7345 low) -> SINGLE_SWEEP_REVERSAL BULL
        t_46 = t_0930 + 16 * 60
        p_bars.append({"time": t_46, "open": 7346.5, "high": 7350.5, "low": 7346.0, "close": 7350.2, "volume": 100.0})
        s_bars.append({"time": t_46, "open": 500.6, "high": 501.8, "low": 500.5, "close": 501.6, "volume": 100.0})

        # 09:47: bar 17 -> Both break & close strongly above OPEN_IB high (7355 / 503) -> DUAL_SWEEP_CONT BULL
        t_47 = t_0930 + 17 * 60
        p_bars.append({"time": t_47, "open": 7350.5, "high": 7358.0, "low": 7350.2, "close": 7357.2, "volume": 100.0})
        s_bars.append({"time": t_47, "open": 501.6, "high": 504.2, "low": 501.5, "close": 504.0, "volume": 100.0})

        res = compute_dual_index_opening_sweep(p_bars, s_bars)
        self.assertTrue(res["pools"]["OPEN_IB"]["ready"])
        evs = res["events"]
        self.assertTrue(any(e["kind"] == "SINGLE_SWEEP_REVERSAL" and e["direction"] == "BULL" and e["solo_sweeper"] == "PRIMARY" for e in evs), evs)
        self.assertTrue(any(e["kind"] == "DUAL_SWEEP_CONT" and e["direction"] == "BULL" and e["pool"] == "OPEN_IB" for e in evs), evs)

    def test_9_qt_sequence_369_t90mo_and_q4_climax_lock(self) -> None:
        from desk_overlays import compute_qt_and_climax_state

        # Build 09:30..10:55 ET bars on 2026-12-03: calm ~3pt 15m ranges from 09:30..10:44, then Q4 climax breakout at 10:45..10:53
        t_0930 = _et_ts("2026-12-03", "09:30")
        bars: list[dict] = []
        for m in range(85):  # 09:30 .. 10:54 ET
            t = t_0930 + m * 60
            if m < 30:  # 09:30..09:59 calm base
                px = 7350.0 + (m % 3) * 0.8
                bars.append({"time": t, "open": px, "high": px + 0.6, "low": px - 0.6, "close": px + 0.2, "volume": 100.0})
            elif m < 75:  # 10:00..10:44 steady rally from 7350 to 7360 (~3pt per 15m bucket)
                px = 7350.0 + (m - 30) * (10.0 / 45.0)
                bars.append({"time": t, "open": px, "high": px + 0.5, "low": px - 0.5, "close": px + 0.2, "volume": 100.0})
            else:  # 10:45..10:54 Q4 climax expansion >= 1.85*ATR15m (~12pt range) & close > 10:45 open
                op = 7360.0 + (m - 75) * 1.2
                cl = op + 1.4
                bars.append({"time": t, "open": op, "high": cl + 0.3, "low": op - 0.2, "close": cl, "volume": 100.0})

        # Also add 12:15 ET on normal session and early-close Dec 24 session
        t_lunch = _et_ts("2026-12-03", "12:15")
        bars.append({"time": t_lunch, "open": 7370.0, "high": 7371.0, "low": 7369.0, "close": 7370.5, "volume": 100.0})
        t_early_lunch = _et_ts("2026-12-24", "12:15")
        bars.append({"time": t_early_lunch, "open": 7370.0, "high": 7371.0, "low": 7369.0, "close": 7370.5, "volume": 100.0})

        qt = compute_qt_and_climax_state(bars)
        r_0953 = qt["by_time"][_et_ts("2026-12-03", "09:53")]
        self.assertEqual(r_0953["qt_seq"], "3-3-3")
        self.assertTrue(r_0953["is_369"])

        r_1053 = qt["by_time"][_et_ts("2026-12-03", "10:53")]
        self.assertIsNotNone(r_1053["t90_open"])
        self.assertEqual(r_1053["q4_climax_lock_dir"], "BULL")

        self.assertTrue(qt["by_time"][t_lunch]["ny_lunch_chop"])
        self.assertFalse(qt["by_time"][t_early_lunch]["ny_lunch_chop"])

    def test_10_intraday_refs_or30_and_causal_session_mid(self) -> None:
        from desk_overlays import compute_intraday_refs

        # Empty input
        empty = compute_intraday_refs([], session_date_et="2026-12-03")
        self.assertFalse(empty["available"])
        self.assertEqual(empty["session_mid_series"], [])

        t_0929 = _et_ts("2026-12-03", "09:29")
        t_0930 = _et_ts("2026-12-03", "09:30")
        t_0945 = _et_ts("2026-12-03", "09:45")
        t_0959 = _et_ts("2026-12-03", "09:59")
        t_1000 = _et_ts("2026-12-03", "10:00")
        t_1015 = _et_ts("2026-12-03", "10:15")
        bars = [
            # Premarket bar must NOT affect OR30 or RTH running mid
            {"time": t_0929, "open": 7000.0, "high": 7200.0, "low": 6800.0, "close": 7000.0},
            {"time": t_0930, "open": 7000.0, "high": 7010.0, "low": 6990.0, "close": 7005.0},
            {"time": t_0945, "open": 7005.0, "high": 7020.0, "low": 6995.0, "close": 7015.0},
            {"time": t_0959, "open": 7015.0, "high": 7018.0, "low": 6980.0, "close": 7010.0},
        ]
        # Before 10:00 bar arrives -> or30_complete is False
        partial = compute_intraday_refs(bars, session_date_et="2026-12-03")
        self.assertTrue(partial["available"])
        self.assertFalse(partial["or30_complete"])
        self.assertEqual(partial["or30_bars"], 3)
        self.assertAlmostEqual(partial["or30_high"], 7020.0)
        self.assertAlmostEqual(partial["or30_low"], 6980.0)
        self.assertAlmostEqual(partial["or30_mid"], 7000.0)

        # Add 10:00 (closes OR30) and 10:15 breakout bar (extends session_mid, NOT OR30)
        bars.extend([
            {"time": t_1000, "open": 7010.0, "high": 7060.0, "low": 7005.0, "close": 7050.0},
            {"time": t_1015, "open": 7050.0, "high": 7100.0, "low": 7040.0, "close": 7090.0},
        ])
        full = compute_intraday_refs(bars, session_date_et="2026-12-03")
        self.assertTrue(full["or30_complete"])
        self.assertAlmostEqual(full["or30_high"], 7020.0)
        self.assertAlmostEqual(full["or30_low"], 6980.0)
        self.assertAlmostEqual(full["or30_mid"], 7000.0)
        self.assertAlmostEqual(full["session_high"], 7100.0)
        self.assertAlmostEqual(full["session_low"], 6980.0)
        self.assertAlmostEqual(full["session_mid"], 7040.0)

        # Running mid series is strictly causal (first bar = 0.5*(7010+6990)=7000, second = 0.5*(7020+6990)=7005)
        mids = {p["time"]: p["value"] for p in full["session_mid_series"]}
        self.assertNotIn(t_0929, mids)
        self.assertAlmostEqual(mids[t_0930], 7000.0)
        self.assertAlmostEqual(mids[t_0945], 7005.0)
        self.assertAlmostEqual(mids[t_0959], 7000.0)
        self.assertAlmostEqual(mids[t_1000], 7020.0)
        self.assertAlmostEqual(mids[t_1015], 7040.0)

    def test_11_gex_diagnostics_snapshot_timestamp_and_count(self) -> None:
        gex = {
            "generated_at": "2026-12-03T20:59:12Z",  # 15:59 ET (EST)
            "spot_usd": 7010.0,
            "summary": {"total_gex_usd": 500_000_000.0, "king_strike_usd": 7020.0},
            "strikes": [
                {"rank": 1, "strike_usd": 7020.0, "net_gex_usd": 300_000_000.0, "node_type": "king"},
                {"rank": 2, "strike_usd": 7000.0, "net_gex_usd": -120_000_000.0},
            ],
        }
        diag = compute_gex_diagnostics(gex, 7010.0)
        self.assertEqual(diag["snapshot_et"], "15:59 ET")
        self.assertEqual(diag["snapshot_ts_utc"], "2026-12-03T20:59:12+00:00")
        self.assertEqual(diag["strike_count"], 2)

        # Missing timestamp -> None, never fabricated
        diag_no_ts = compute_gex_diagnostics({"spot_usd": 7010.0, "strikes": []}, 7010.0)
        self.assertIsNone(diag_no_ts["snapshot_et"])
        self.assertIsNone(diag_no_ts["snapshot_ts_utc"])
        self.assertEqual(diag_no_ts["strike_count"], 0)

    def test_12_flow_overview_aggregation_streak_coverage_and_filters(self) -> None:
        from datetime import datetime, timezone
        from desk_overlays import compute_flow_overview

        # Empty coverage
        empty = compute_flow_overview([], spot=7421.04, ticker="SPX", session_date_et="2026-12-03")
        self.assertEqual(empty["side_coverage"], "EMPTY")
        self.assertFalse(empty["streak"]["active"])
        self.assertEqual(empty["strikes"], [])

        base_ts = _et_ts("2026-12-03", "09:40")
        def _iso(offset_sec: int) -> str:
            return datetime.fromtimestamp(base_ts + offset_sec, tz=timezone.utc).isoformat()

        # Mix of LIVE normalized dicts and raw SQLite/REST dicts (SPXW normalized to SPX)
        orders = [
            # Old order (>5m before last order) -> excluded in 5m, included in all
            {"ts_utc": _iso(0), "contract_symbol": "SPXW261203C07400000", "right": "C", "strike": 7400.0, "side": "B", "premium_usd": 50_000.0, "contracts": 50, "is_0dte": True},
            # Wrong ticker -> always filtered out
            {"occurred_at": _iso(340), "contract_symbol": "SPY261203C00740000", "side": "A", "premium_usd": 999_999.0, "size": 500},
            # Non-order row -> filtered out
            {"kind": "sweep_summary", "occurred_at": _iso(345), "contract_symbol": "SPXW261203C07420000", "side": "A", "premium_usd": 999_999.0, "size": 10},
            # Within 5m window (max_ts = base+400):
            # Put sell (B) -> SELL (makes side_coverage TWO_SIDED)
            {"occurred_at": _iso(320), "contract_symbol": "SPXW261203P07415000", "side": "BB", "premium_usd": 200_000.0, "size": 200, "has_sweep": False},
            # Non-0DTE Call below $10K -> filtered out by min_prem
            {"occurred_at": _iso(330), "contract_symbol": "SPXW261210C07420000", "side": "A", "premium_usd": 5_000.0, "size": 5},
            # Non-0DTE Put >= $10K -> included when only_0dte=False
            {"occurred_at": _iso(335), "contract_symbol": "SPXW261210P07415000", "side": "A", "premium_usd": 60_000.0, "size": 40, "has_sweep": True},
            # Far-OTM Call (outside ATM band) -> in ladder, NOT in ATM chip tape
            {"occurred_at": _iso(350), "contract_symbol": "SPXW261203C07550000", "side": "A", "premium_usd": 80_000.0, "size": 30},
            # 3 consecutive ATM Call active buys (latest 3 orders inside ±22pt of 7421.04) -> triggers streak!
            {"ts_utc": _iso(380), "contract_symbol": "SPXW261203C07415000", "right": "C", "strike": 7415.0, "side": "A", "premium_usd": 30_000.0, "contracts": 20, "has_sweep": True, "is_0dte": True},
            {"ts_utc": _iso(390), "contract_symbol": "SPXW261203C07420000", "right": "C", "strike": 7420.0, "side": "AA", "premium_usd": 40_000.0, "contracts": 25, "has_sweep": True, "is_0dte": True},
            {"ts_utc": _iso(400), "contract_symbol": "SPXW261203C07425000", "right": "C", "strike": 7425.0, "side": "ABOVE_ASK", "premium_usd": 20_000.0, "contracts": 15, "has_sweep": False, "is_0dte": True},
        ]
        gex_live = {"summary": {"king_strike_usd": 7420.0, "call_wall_strike_usd": 7425.0, "put_wall_strike_usd": 7415.0}}

        ov = compute_flow_overview(
            orders,
            spot=7421.04,
            ticker="SPX",
            session_date_et="2026-12-03",
            gex_live=gex_live,
            window="5m",
            min_prem=10_000.0,
            now_utc=datetime.fromtimestamp(base_ts + 410, tz=timezone.utc),
            anchor_mode="AUTO",
        )
        self.assertEqual(ov["window_anchor_mode"], "LIVE_CLOCK")
        self.assertEqual(ov["side_coverage"], "TWO_SIDED")
        self.assertEqual(ov["filtered_count"], 6)
        self.assertTrue(ov["streak"]["active"])
        self.assertEqual(ov["streak"]["right"], "C")
        self.assertEqual(ov["streak"]["count"], 3)
        self.assertEqual(ov["streak"]["strikes"], ["7415C", "7420C", "7425C"])
        self.assertAlmostEqual(ov["streak"]["total_usd"], 90_000.0)
        # Newest chip is index 0
        self.assertEqual(ov["atm_tape"][0]["strike"], 7425.0)
        self.assertEqual(ov["atm_tape"][0]["side_cls"], "BUY")
        # Ladder sorted descending with max flags and GEX wall tags
        strikes_desc = [r["strike"] for r in ov["strikes"]]
        self.assertEqual(strikes_desc, sorted(strikes_desc, reverse=True))
        by_k = {r["strike"]: r for r in ov["strikes"]}
        self.assertTrue(by_k[7550.0]["is_max_call"])
        self.assertTrue(by_k[7415.0]["is_max_put"])
        self.assertIn("KING", by_k[7420.0]["gex_tags"])
        self.assertIn("CW", by_k[7425.0]["gex_tags"])
        self.assertIn("PW", by_k[7415.0]["gex_tags"])

        # only_0dte + only_sweep filters
        ov_sw = compute_flow_overview(
            orders,
            spot=7421.04,
            ticker="SPX",
            session_date_et="2026-12-03",
            window="5m",
            min_prem=10_000.0,
            only_0dte=True,
            only_sweep=True,
            now_utc=datetime.fromtimestamp(base_ts + 410, tz=timezone.utc),
        )
        self.assertEqual(ov_sw["filtered_count"], 2)

        # ASK_ONLY detection when no SELL/MID orders exist in window
        ask_only_orders = [o for o in orders if o.get("side") in ("A", "AA", "ABOVE_ASK")]
        ov_ask = compute_flow_overview(
            ask_only_orders,
            spot=7421.04,
            ticker="SPX",
            session_date_et="2026-12-03",
            window="all",
        )
        self.assertEqual(ov_ask["side_coverage"], "ASK_ONLY")
        self.assertEqual(ov_ask["window_anchor_mode"], "FULL_SESSION")

    def test_13_rth_0930_vwap_reset_and_spx_integrity(self) -> None:
        t_pre = _et_ts("2026-12-03", "09:20")
        t_930 = _et_ts("2026-12-03", "09:30")
        t_931 = _et_ts("2026-12-03", "09:31")
        bars = [
            # Premarket outlier must NOT pollute RTH 09:30 VWAP
            {"time": t_pre, "open": 500.0, "high": 600.0, "low": 400.0, "close": 500.0, "volume": 10000.0},
            {"time": t_930, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 100.0},
            {"time": t_931, "open": 100.0, "high": 103.0, "low": 101.0, "close": 102.0, "volume": 300.0},
        ]
        res = compute_vwap_bands(bars, is_index=False, session_date_et="2026-12-03", rth_only=True)
        self.assertEqual(res["anchor"], "RTH_0930")
        self.assertEqual([pt["time"] for pt in res["series"]], [t_930, t_931])
        self.assertAlmostEqual(res["series"][0]["vwap"], 100.0, places=3)
        self.assertAlmostEqual(res["series"][1]["vwap"], 101.5, places=3)

        # SPX ignores bar volume and uses TWAP without flow bars
        res_spx = compute_vwap_bands(bars, flow_bars_1m=[], is_index=True, session_date_et="2026-12-03", rth_only=True)
        self.assertEqual(res_spx["basis"], "TWAP")
        self.assertEqual(res_spx["anchor"], "RTH_0930")
        self.assertAlmostEqual(res_spx["series"][1]["vwap"], 101.0, places=3)

        # Premarket-only fallback preserves output instead of dropping everything
        res_pre = compute_vwap_bands(bars[:1], is_index=False, session_date_et="2026-12-03", rth_only=True)
        self.assertEqual(res_pre["anchor"], "PREMARKET_ONLY")
        self.assertEqual(len(res_pre["series"]), 1)

    def test_14_rth_regime_or15_anc945_orh_shield_cliff_and_sh2(self) -> None:
        from desk_overlays import compute_rth_regime_state

        t_0930 = _et_ts("2026-12-03", "09:30")
        bars_1d = [
            {"time": "2026-12-01", "open": 6980.0, "high": 7010.0, "low": 6970.0, "close": 7000.0},
            {"time": "2026-12-02", "open": 7000.0, "high": 7025.0, "low": 6985.0, "close": 7005.0},
        ]
        bars: list[dict] = []
        # 09:30..09:44: OR15 [7000..7010], close 7009 > open_930 (7002) and > VWAP -> anc945 = +2
        for m in range(15):
            t = t_0930 + m * 60
            bars.append({
                "time": t,
                "open": 7002.0 + m * 0.4,
                "high": 7010.0 if m == 12 else 7003.5 + m * 0.4,
                "low": 7000.0 if m == 2 else 7001.5 + m * 0.4,
                "close": 7009.0 if m == 14 else 7002.5 + m * 0.4,
            })
        # 09:45..10:05: break OR15H+0.15*ATR at 09:50 (7012) -> ORH shield active at 10:00
        for m in range(15, 36):
            t = t_0930 + m * 60
            px = 7009.0 + (m - 14) * 0.5
            bars.append({"time": t, "open": px - 0.3, "high": px + 0.6, "low": px - 0.4, "close": px + 0.3})
        # 10:06..10:49: gentle pullback holding above VWAP and below wall (7025), then 10:50 strong breakout (SH2_BULL)
        for m in range(36, 80):
            t = t_0930 + m * 60
            px = 7019.0 - (0.08 * (m - 36))
            bars.append({"time": t, "open": px, "high": px + 0.5, "low": px - 0.5, "close": px + 0.1})
        bars.append({"time": t_0930 + 80 * 60, "open": 7024.0, "high": 7027.5, "low": 7023.8, "close": 7027.0})

        # Add GEX walls right above current spot to verify Range Cliff fusion
        gex_live = {"summary": {"call_wall_strike_usd": 7030.0, "put_wall_strike_usd": 7000.0}}
        vwap = compute_vwap_bands(bars, is_index=True, session_date_et="2026-12-03", rth_only=True)
        pack = compute_rth_regime_state(
            bars,
            vwap_series=vwap["series"],
            bars_1d=bars_1d,
            gex_live=gex_live,
            session_date_et="2026-12-03",
            is_index=True,
        )
        r_945 = pack["by_time"][t_0930 + 15 * 60]
        self.assertTrue(r_945["or15_complete"])
        self.assertEqual(r_945["anc945"], 2)
        self.assertEqual(r_945["im_source"], "HIST_AND_OR15")

        r_1000 = pack["by_time"][t_0930 + 30 * 60]
        self.assertTrue(r_1000["orh_broken_before_1030"])
        self.assertTrue(r_1000["orh_shield_active"])
        self.assertEqual(r_1000["regime_badge"], "🛡️ORH护盾")

        latest = pack["latest"]
        self.assertEqual(latest["up_wall_name"], "Call Wall")
        self.assertEqual(latest["cliff_zone_up"], "BLOCK")

        # Strict prefix-causality invariant: appending future bars MUST NOT change t=10:00 output
        prefix_bars = [b for b in bars if b["time"] <= t_0930 + 30 * 60]
        vwap_pref = compute_vwap_bands(prefix_bars, is_index=True, session_date_et="2026-12-03", rth_only=True)
        pack_pref = compute_rth_regime_state(
            prefix_bars,
            vwap_series=vwap_pref["series"],
            bars_1d=bars_1d,
            gex_live=gex_live,
            session_date_et="2026-12-03",
            is_index=True,
        )
        self.assertEqual(pack_pref["by_time"][t_0930 + 30 * 60], r_1000)

    def test_15_qt_nano_r13_and_sibling_solo_high_trap(self) -> None:
        from desk_overlays import compute_dual_index_opening_sweep, compute_qt_and_climax_state

        t_0930 = _et_ts("2026-12-03", "09:30")
        p_bars: list[dict] = []
        s_bars: list[dict] = []
        for m in range(25):
            t = t_0930 + m * 60
            p_bars.append({"time": t, "open": 7350.0, "high": 7355.0 if m == 5 else 7352.0, "low": 7348.0 if m == 10 else 7349.5, "close": 7351.0})
            s_bars.append({"time": t, "open": 501.0, "high": 503.0 if m == 5 else 502.0, "low": 500.0 if m == 10 else 500.5, "close": 501.2})
        # Sibling (QQQ) sweeps high alone at 09:45, then both reject at 09:46
        p_bars[15] = {"time": t_0930 + 15 * 60, "open": 7351.0, "high": 7354.5, "low": 7350.5, "close": 7352.0}
        s_bars[15] = {"time": t_0930 + 15 * 60, "open": 501.5, "high": 504.5, "low": 501.2, "close": 503.5}
        p_bars[16] = {"time": t_0930 + 16 * 60, "open": 7352.0, "high": 7352.2, "low": 7349.0, "close": 7349.5}
        s_bars[16] = {"time": t_0930 + 16 * 60, "open": 503.5, "high": 503.6, "low": 501.8, "close": 502.0}

        reg_map = {t_0930 + 16 * 60: {"orh_shield_active": True}}
        ds = compute_dual_index_opening_sweep(p_bars, s_bars, rth_regime_by_time=reg_map)
        traps = [e for e in ds["events"] if e.get("sibling_solo_high_trap")]
        self.assertTrue(traps, f"Expected sibling_solo_high_trap, got {ds['events']}")
        self.assertTrue(traps[0]["orh_shield_suppressed"])
        self.assertIn("QQQ独扫慎空", traps[0]["label"])

        qt = compute_qt_and_climax_state(p_bars)
        latest = qt["latest"]
        self.assertIn(latest["nano_q"], (1, 2, 3, 4))
        self.assertIn(latest["r13_verdict"], ("TRAP_WASH", "GOLD_S", "LATE_N4_CAUTION", "NEUTRAL_A"))
        self.assertTrue(latest["qt_full_code"].startswith(latest["qt_seq"] + "·N"))
        self.assertGreaterEqual(latest["next_inflection_min"], 1)

    def test_16_ict_fvg_fill_pct_amt_boxes_and_mtf_cisds(self) -> None:
        t_0930 = _et_ts("2026-12-03", "09:30")
        bars: list[dict] = []
        # Create 75 minutes of oscillating 5m bars (15 complete 5m bars) inside [7000..7008]
        # Even buckets bullish, odd buckets bearish (so bearish runs exist for CISD!), plus one Judas spike at m=22
        for m in range(75):
            t = t_0930 + m * 60
            bucket = m // 5
            is_bull_b = bucket % 2 == 0
            base_p = 7004.0 + (2.2 if is_bull_b else -2.2)
            op_p = base_p - 0.5 if is_bull_b else base_p + 0.5
            cl_p = base_p + 0.5 if is_bull_b else base_p - 0.5
            hi = max(op_p, cl_p) + 0.7
            lo = min(op_p, cl_p) - 0.7
            if m == 22:
                hi = 7013.0  # isolated Judas spike above box
            bars.append({"time": t, "open": op_p, "high": hi, "low": lo, "close": cl_p})
        # Add bullish displacement at minute 75..80 closing above box and prior bearish 5m run open
        for m in range(75, 85):
            t = t_0930 + m * 60
            px = 7005.0 + (m - 74) * 1.2
            bars.append({"time": t, "open": px - 0.5, "high": px + 0.8, "low": px - 0.6, "close": px + 0.6})

        ict = compute_ict_overlays(bars, prev_close=6998.0, session_date_et="2026-12-03")
        self.assertIn("amt_boxes", ict)
        self.assertIn("cisds", ict)
        self.assertTrue(all("fill_pct" in f and 0.0 <= f["fill_pct"] <= 1.0 for f in ict["fvgs"]))
        self.assertTrue(any(bx["judas_hi"] is not None for bx in ict["amt_boxes"]), ict["amt_boxes"])
        self.assertTrue(any(c["tf"] in ("M5", "M15") and not c["invalidated"] for c in ict["cisds"]), ict["cisds"])

    def test_17_sweep_cisd_strict_prefix_causality(self) -> None:
        base = _et_ts("2026-12-03", "10:00")

        def _flat(n: int) -> list[dict]:
            return [
                {"time": base + i * 60, "open": 102.0, "high": 105.0, "low": 100.0, "close": 102.0}
                for i in range(n)
            ]

        # 1) BSL sweep on bar 18 with CISD only occurring on bar 19 (next bar)
        bsl_next = _flat(17) + [
            {"time": base + 17 * 60, "open": 102.0, "high": 104.5, "low": 101.5, "close": 104.0},
            {"time": base + 18 * 60, "open": 104.5, "high": 106.5, "low": 103.0, "close": 103.5},
            {"time": base + 19 * 60, "open": 103.5, "high": 103.6, "low": 100.5, "close": 101.0},
        ]
        ict_at = compute_ict_overlays(bsl_next[:19], prev_close=102.0, session_date_et="2026-12-03")
        ict_after = compute_ict_overlays(bsl_next[:20], prev_close=102.0, session_date_et="2026-12-03")
        self.assertEqual(len(ict_at["sweeps"]), 1)
        self.assertEqual(ict_at["sweeps"][0]["kind"], "BSL_SWEEP")
        self.assertFalse(ict_at["sweeps"][0]["cisd_confirmed"])
        self.assertEqual(ict_at["sweeps"][0]["srp_score"], 30)
        self.assertEqual(ict_at["precursors"]["srp_latest"], 30)
        sw_after = next(s for s in ict_after["sweeps"] if s["time"] == base + 18 * 60)
        self.assertEqual(sw_after, ict_at["sweeps"][0])
        self.assertEqual(ict_after["precursors"]["srp_latest"], 30)

        # 2) SSL sweep on bar 18 with CISD only occurring on bar 19 (next bar)
        ssl_next = _flat(17) + [
            {"time": base + 17 * 60, "open": 102.0, "high": 102.5, "low": 100.2, "close": 100.5},
            {"time": base + 18 * 60, "open": 100.5, "high": 101.5, "low": 98.5, "close": 101.2},
            {"time": base + 19 * 60, "open": 101.2, "high": 103.5, "low": 101.0, "close": 103.0},
        ]
        ict_at_s = compute_ict_overlays(ssl_next[:19], prev_close=102.0, session_date_et="2026-12-03")
        ict_after_s = compute_ict_overlays(ssl_next[:20], prev_close=102.0, session_date_et="2026-12-03")
        self.assertEqual(len(ict_at_s["sweeps"]), 1)
        self.assertEqual(ict_at_s["sweeps"][0]["kind"], "SSL_SWEEP")
        self.assertFalse(ict_at_s["sweeps"][0]["cisd_confirmed"])
        self.assertEqual(ict_at_s["sweeps"][0]["srp_score"], 30)
        sw_after_s = next(s for s in ict_after_s["sweeps"] if s["time"] == base + 18 * 60)
        self.assertEqual(sw_after_s, ict_at_s["sweeps"][0])
        self.assertEqual(ict_after_s["precursors"]["srp_latest"], 30)

        # 3) Same-bar CISD confirmed stays intact for both BSL and SSL
        bsl_same = _flat(17) + [
            {"time": base + 17 * 60, "open": 103.5, "high": 104.8, "low": 103.2, "close": 104.5},
            {"time": base + 18 * 60, "open": 104.5, "high": 106.5, "low": 101.8, "close": 102.0},
        ]
        ict_bsl_same = compute_ict_overlays(bsl_same, prev_close=102.0, session_date_et="2026-12-03")
        self.assertTrue(ict_bsl_same["sweeps"][0]["cisd_confirmed"])
        self.assertGreaterEqual(ict_bsl_same["sweeps"][0]["srp_score"], 60)

        ssl_same = _flat(17) + [
            {"time": base + 17 * 60, "open": 101.5, "high": 101.8, "low": 100.2, "close": 100.5},
            {"time": base + 18 * 60, "open": 100.5, "high": 103.2, "low": 98.5, "close": 103.0},
        ]
        ict_ssl_same = compute_ict_overlays(ssl_same, prev_close=102.0, session_date_et="2026-12-03")
        self.assertTrue(ict_ssl_same["sweeps"][0]["cisd_confirmed"])
        self.assertGreaterEqual(ict_ssl_same["sweeps"][0]["srp_score"], 60)

        # 4) Timestamp gap (+180s) before bar 19 CISD must not mutate bar 18 sweep
        bsl_gap = list(bsl_next[:-1]) + [
            {"time": base + 18 * 60 + 180, "open": 103.5, "high": 103.6, "low": 100.5, "close": 101.0},
        ]
        ict_gap_after = compute_ict_overlays(bsl_gap, prev_close=102.0, session_date_et="2026-12-03")
        self.assertEqual(ict_gap_after["sweeps"][0], ict_at["sweeps"][0])

        # 5) Cooldown (300s), last-bar boundary, and sweeps[-10:] truncation invariance
        seq: list[dict] = []
        hi_level = 105.0
        for m in range(110):
            seq.append({"time": base + m * 60, "open": 102.0, "high": hi_level, "low": 100.0, "close": 102.0})
        # 12 spaced BSL sweeps every 7 minutes starting at bar 20, plus 1 cooldown-suppressed candidate at bar 22
        sweep_bars = [20 + k * 7 for k in range(12)]
        for k, idx in enumerate(sweep_bars):
            seq[idx - 1] = {"time": base + (idx - 1) * 60, "open": 102.0, "high": 104.5, "low": 101.5, "close": 104.0}
            # Raise high progressively only by small amounts so prior 15-bar max is still <= prior bar high
            peak = 105.5 + k * 0.6
            seq[idx] = {"time": base + idx * 60, "open": 104.5, "high": peak, "low": 103.0, "close": 103.5}
            seq[idx + 1] = {"time": base + (idx + 1) * 60, "open": 103.5, "high": 103.6, "low": 100.5, "close": 101.0}
        # Suppressed candidate inside 300s cooldown after bar 20 (exceeds prior_hi=105.5, stays below bar 27 peak=106.1)
        seq[22] = {"time": base + 22 * 60, "open": 104.5, "high": 105.6, "low": 103.0, "close": 103.5}

        seen: dict[tuple[int, str], dict] = {}
        last_sweeps: list[dict] = []
        for end in range(18, len(seq) + 1):
            cur = compute_ict_overlays(seq[:end], prev_close=102.0, session_date_et="2026-12-03")["sweeps"]
            self.assertLessEqual(len(cur), 10)
            for sw in cur:
                key = (sw["time"], sw["kind"])
                if key in seen:
                    self.assertEqual(sw, seen[key], f"Sweep mutated at prefix end={end}: {key}")
                else:
                    seen[key] = dict(sw)
            last_sweeps = cur
        self.assertEqual(len(last_sweeps), 10)
        self.assertNotIn((base + 22 * 60, "BSL_SWEEP"), seen)
        self.assertGreater(len(seen), 10)


if __name__ == "__main__":
    unittest.main()
