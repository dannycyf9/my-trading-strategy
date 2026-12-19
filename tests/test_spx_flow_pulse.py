"""Acceptance tests for spx_flow_pulse.py (4-gate Flow Pulse engine)."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from spx_flow_pulse import FlowEventTracker, PULSE_BUCKET_MS, calculate_flow_pulse

ET = ZoneInfo("America/New_York")


def _bull_trades(spot: float, ts_iso: str, *, prem: float = 55_000.0, cts: float = 100.0, sweep: bool = True) -> list[dict]:
    k0 = float(round(spot / 5.0) * 5)
    return [
        {"right": "C", "strike": k0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
        {"right": "C", "strike": k0 + 5.0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
        {"right": "C", "strike": k0 + 10.0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
    ]


def _bear_trades(spot: float, ts_iso: str, *, prem: float = 60_000.0, cts: float = 110.0, sweep: bool = True) -> list[dict]:
    k0 = float(round(spot / 5.0) * 5)
    return [
        {"right": "P", "strike": k0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
        {"right": "P", "strike": k0 - 5.0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
        {"right": "P", "strike": k0 - 10.0, "side": "AA", "premium_usd": prem, "contracts": cts, "has_sweep": sweep, "ts_utc": ts_iso},
    ]


class TestFlowPulse(unittest.TestCase):
    def test_1_warmup_under_60s_returns_warming(self) -> None:
        t0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = [
            {"ts_utc": t0.isoformat(), "spot": 7400.0, "trades": []},
            {"ts_utc": (t0 + timedelta(seconds=30)).isoformat(), "spot": 7401.0, "trades": []},
        ]
        res = calculate_flow_pulse(gens, {"short_gamma": True})
        self.assertEqual(res["state"], "WARMING")

    def test_2_positive_gamma_plus_10pt_call_chase_suppressed(self) -> None:
        t0 = datetime(2026, 12, 2, 11, 0, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = []
        # Pre-10m neutral to +10pt rally under positive gamma
        for i in range(25):
            t = t0 + timedelta(seconds=30 * i)
            sp = 7400.0 + (i / 24.0) * 10.5
            trades = _bull_trades(sp, t.isoformat()) if i >= 21 else [{"right": "P", "strike": 7400.0, "side": "A", "premium_usd": 5_000.0, "contracts": 10, "has_sweep": False, "ts_utc": t.isoformat()}]
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": trades})

        res = calculate_flow_pulse(gens, {"short_gamma": False, "net_gex": 200_000_000, "top3_nodes": [7410.0]})
        self.assertEqual(res["state"], "TREND_WATCH")
        self.assertEqual(res["reason_tag"], "overextended_call_chase_suppressed")

    def test_3_positive_gamma_shallow_put_blocked_then_allowed_on_neg_gamma(self) -> None:
        t0 = datetime(2026, 12, 2, 11, 0, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = []
        for i in range(24):
            t = t0 + timedelta(seconds=30 * i)
            sp = 7400.0 - (i / 23.0) * 3.0  # -3pt shallow drop
            if i < 16:
                trades = [{"right": "C", "strike": 7400.0, "side": "A", "premium_usd": 8_000.0, "contracts": 15, "has_sweep": False, "ts_utc": t.isoformat()}]
            else:
                trades = _bear_trades(sp, t.isoformat(), prem=80_000.0, cts=140.0)
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": trades})

        res_pos = calculate_flow_pulse(gens, {"short_gamma": False, "net_gex": 120_000_000, "top3_nodes": [7397.0]})
        self.assertNotEqual(res_pos["state"], "TREND_IGNITION")
        self.assertEqual(res_pos["reason_tag"], "positive_gamma_shallow_put_blocked")

        res_neg = calculate_flow_pulse(gens, {"short_gamma": True, "net_gex": -120_000_000, "top3_nodes": [7397.0]})
        self.assertEqual(res_neg["state"], "TREND_IGNITION")
        self.assertEqual(res_neg["direction"], "BEAR")

    def test_4_fast_pivot_reversal_bypasses_10m_lag(self) -> None:
        t0 = datetime(2026, 12, 2, 11, 30, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = []
        # 10m heavy bear selling pressure while spot dropped -7pt (7410 -> 7403)
        for i in range(18):
            t = t0 + timedelta(seconds=30 * i)
            sp = 7410.0 - (i / 17.0) * 7.0
            trades = [
                {"right": "P", "strike": 7405.0, "side": "AA", "premium_usd": 40_000.0, "contracts": 120, "has_sweep": False, "ts_utc": t.isoformat()},
            ]
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": trades})
        # Sharp 60s bull turn + bounce +2.2pt + Put Bid floor (sell puts) + Call sweep, while 10m band stays net Put
        # Place Put Bid sell at spot-0.5% (outside 0.4% ATM band, inside 0.6% fast band) and keep Call net modest so lead_score < 60
        for j in range(3):
            t = t0 + timedelta(seconds=30 * (18 + j))
            sp = 7403.0 + (j + 1) * 0.8  # +2.4pt bounce >= 1.5pt, net window still -4.6pt <= -4pt
            trades = [
                {"right": "C", "strike": 7405.0, "side": "AA", "premium_usd": 45_000.0, "contracts": 30.0, "has_sweep": True, "ts_utc": t.isoformat()},
                {"right": "P", "strike": 7405.0, "side": "A", "premium_usd": 25_000.0, "contracts": 18.0, "has_sweep": False, "ts_utc": t.isoformat()},
                {"right": "P", "strike": 7370.0, "side": "B", "premium_usd": 140_000.0, "contracts": 15.0, "has_sweep": False, "ts_utc": t.isoformat()},
            ]
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": trades})

        res = calculate_flow_pulse(gens, {"short_gamma": False, "net_gex": 50_000_000, "top3_nodes": [7405.0]})
        self.assertGreater(res["gates"]["g3_put"], res["gates"]["g3_call"])
        self.assertEqual(res["state"], "REVERSAL_CONFIRMED")
        self.assertEqual(res["direction"], "BULL")
        self.assertTrue(res["fast_pivot_used"])

    def test_5_bucket_dedup_and_microstructure_resonance_tiers(self) -> None:
        t0 = datetime(2026, 12, 2, 11, 30, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = []
        for i in range(18):
            t = t0 + timedelta(seconds=30 * i)
            sp = 7410.0 - (i / 17.0) * 7.0
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": [
                {"right": "P", "strike": 7405.0, "side": "AA", "premium_usd": 35_000.0, "contracts": 110, "has_sweep": False, "ts_utc": t.isoformat()}
            ]})
        t_rev = t0 + timedelta(seconds=30 * 19)
        for j in range(3):
            t = t0 + timedelta(seconds=30 * (18 + j))
            sp = 7403.0 + (j + 1) * 0.8
            gens.append({"ts_utc": t.isoformat(), "spot": sp, "trades": _bull_trades(sp, t.isoformat(), prem=80_000.0, cts=70.0) + [
                {"right": "P", "strike": 7405.0, "side": "B", "premium_usd": 150_000.0, "contracts": 50.0, "has_sweep": False, "ts_utc": t.isoformat()}
            ]})

        # Aligned micro -> REV_MICRO_CONFIRMED (★)
        aligned_micro = {
            "latest": {"bs_cp_z60": 0.4},
            "signals": [{"id": "vol_crush_turn_confirm", "verified": True, "direction": "BULL", "ts_utc": t_rev.isoformat()}],
        }
        p_star = calculate_flow_pulse(gens, {"short_gamma": False, "top3_nodes": [7405.0]}, micro_state=aligned_micro)
        self.assertEqual(p_star["state"], "REVERSAL_CONFIRMED")
        self.assertEqual(p_star["resonance_tier"], "REV_MICRO_CONFIRMED")

        # Opposed micro -> CAUTION_CONFLICT (⚠)
        opposed_micro = {
            "latest": {"bs_cp_z60": 0.4},
            "signals": [{"id": "late_rich_calls_top", "verified": True, "direction": "BEAR", "ts_utc": t_rev.isoformat()}],
        }
        p_warn = calculate_flow_pulse(gens, {"short_gamma": False, "top3_nodes": [7405.0]}, micro_state=opposed_micro)
        self.assertEqual(p_warn["resonance_tier"], "CAUTION_CONFLICT")

        # Tracker 5m bucket dedup
        tracker = FlowEventTracker()
        e1 = tracker.record(p_star)
        self.assertIsNotNone(e1)
        self.assertEqual(e1["sound"], "double")
        # Duplicate inside same 5m bucket is suppressed
        e2 = tracker.record({**p_star, "ts_ms": p_star["ts_ms"] + 5000})
        self.assertIsNone(e2)
        # Next 5m bucket records again
        e3 = tracker.record({**p_star, "ts_ms": p_star["ts_ms"] + PULSE_BUCKET_MS})
        self.assertIsNotNone(e3)

    def test_6_at_ask_and_at_bid_side_normalization(self) -> None:
        from spx_flow_pulse import _normalize_side
        self.assertEqual(_normalize_side("at_ask"), "ASK")
        self.assertEqual(_normalize_side("above_ask"), "ASK")
        self.assertEqual(_normalize_side("at_bid"), "BID")
        self.assertEqual(_normalize_side("below_bid"), "BID")
        self.assertEqual(_normalize_side("above_mid"), "MID")

    def test_7_non_spx_adaptive_point_scale(self) -> None:
        t0 = datetime(2026, 12, 2, 11, 30, 0, tzinfo=ET).astimezone(timezone.utc)
        gens = []
        # NVDA around 148.0 (ps = 148/7400 = 0.02):
        # Phase 1: 18 frames dropping -0.25pt (148.40 -> 148.15) on heavy Put AA (~12.5pt SPX-equiv drop)
        for i in range(18):
            t = t0 + timedelta(seconds=30 * i)
            sp = 148.40 - (i / 17.0) * 0.25
            gens.append({
                "ts_utc": t.isoformat(),
                "spot": sp,
                "trades": [{"right": "P", "strike": 148.0, "side": "AA", "premium_usd": 45_000.0, "contracts": 200.0, "has_sweep": False, "ts_utc": t.isoformat()}],
            })
        # Phase 2: 3 frames rebounding +0.12pt (148.15 -> 148.27) with Call sweep + Put Bid support
        for j in range(3):
            t = t0 + timedelta(seconds=30 * (18 + j))
            sp = 148.15 + (j + 1) * 0.04
            gens.append({
                "ts_utc": t.isoformat(),
                "spot": sp,
                "trades": [
                    {"right": "C", "strike": 148.0, "side": "AA", "premium_usd": 60_000.0, "contracts": 100.0, "has_sweep": True, "ts_utc": t.isoformat()},
                    {"right": "P", "strike": 148.0, "side": "A", "premium_usd": 20_000.0, "contracts": 30.0, "has_sweep": False, "ts_utc": t.isoformat()},
                    {"right": "P", "strike": 147.0, "side": "B", "premium_usd": 140_000.0, "contracts": 60.0, "has_sweep": False, "ts_utc": t.isoformat()},
                ],
            })

        res_nvda = calculate_flow_pulse(gens, {"ticker": "NVDA", "short_gamma": False, "net_gex": 50_000_000.0, "top3_nodes": [148.0]})
        self.assertEqual(res_nvda["state"], "REVERSAL_CONFIRMED")
        self.assertEqual(res_nvda["direction"], "BULL")
        self.assertTrue(res_nvda["fast_pivot_used"])

        # Contrast: same 0.12pt bounce under SPX scale (ps=1.0) fails fast-pivot threshold
        res_spx = calculate_flow_pulse(gens, {"ticker": "SPX", "short_gamma": False, "net_gex": 50_000_000.0, "top3_nodes": [148.0]})
        self.assertNotEqual(res_spx["state"], "REVERSAL_CONFIRMED")


if __name__ == "__main__":
    unittest.main()
