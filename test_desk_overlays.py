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
        self.assertEqual(len(ict["sessions"]), 4)

        bull_fvgs = [f for f in ict["fvgs"] if f["kind"] == "BULL_FVG"]
        self.assertTrue(len(bull_fvgs) >= 1)
        f0 = bull_fvgs[0]
        self.assertTrue(f0["mitigated"])
        self.assertEqual(f0["mitigated_time"], base + 300)
        self.assertEqual(f0["start_time"], base)

        bsl = [s for s in ict["sweeps"] if s["kind"] == "BSL_SWEEP"]
        self.assertEqual(len(bsl), 1)
        self.assertEqual(bsl[0]["time"], base + 20 * 60)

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


if __name__ == "__main__":
    unittest.main()
