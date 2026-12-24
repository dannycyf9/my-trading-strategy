"""Unit tests for flow_contour_review (Nightwatch Contour v0.1.0 offline comparison)."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import flow_contour_review as fcr
import flow_entry_review as entry
import flow_spread_review as spread
from flow_strategy import FlowConfig, classify_gex_3d

NOW = datetime.fromisoformat("2027-04-01T23:59:00-04:00")
DAY = "2026-12-17"

# Official synthetic demo.json from Nightwatch-GEX/nightwatch-contour v0.1.0
DEMO_SNAPSHOT = {
    "data": {
        "ticker": "DEMO",
        "session_date_et": "2026-09-11",
        "generated_at": "2026-09-11T10:30:00-04:00",
        "spot_usd": 100,
        "expirations": ["2026-09-18", "2026-09-25"],
        "cells": [
            {"strike_usd": 95, "expiration": "2026-09-18", "net_dealer_gex_usd": -60_000_000},
            {"strike_usd": 95, "expiration": "2026-09-25", "net_dealer_gex_usd": -40_000_000},
            {"strike_usd": 98, "expiration": "2026-09-25", "net_dealer_gex_usd": 10_000_000},
            {"strike_usd": 100, "expiration": "2026-09-18", "net_dealer_gex_usd": 5_000_000},
            {"strike_usd": 102, "expiration": "2026-09-25", "net_dealer_gex_usd": 10_000_000},
            {"strike_usd": 105, "expiration": "2026-09-25", "net_dealer_gex_usd": 80_000_000},
        ],
    }
}


def _make_snapshot(
    ticker: str,
    bucket_utc: str,
    session_et: str,
    spot: float,
    cells: list[dict],
) -> dict:
    return {
        "data": {
            "ticker": ticker,
            "session_date_et": session_et,
            "bucket_at": bucket_utc,
            "generated_at": (
                datetime.fromisoformat(bucket_utc.replace("Z", "+00:00")) + timedelta(minutes=5, seconds=10)
            ).isoformat(),
            "spot_usd": spot,
            "cells": cells,
        }
    }


class ContourAlgorithmTests(unittest.TestCase):
    def test_official_demo_golden_values(self):
        c102 = fcr.analyze_heatmap(DEMO_SNAPSHOT, direction="call", strike=102, expiration="2026-09-25")
        self.assertEqual(c102.formation, "range_bound")
        self.assertEqual(c102.key_levels.dominant_wall.strike, 95.0)
        self.assertEqual(c102.key_levels.dominant_wall.net_gex, -100_000_000.0)
        self.assertEqual(c102.key_levels.peak_positive_gex.strike, 105.0)
        self.assertEqual(c102.path.path_gex, 10_000_000.0)
        self.assertEqual(c102.path.mirror_gex, 15_000_000.0)
        self.assertFalse(c102.path.thick)
        s102 = fcr.assess_structure(c102)
        self.assertEqual(s102.score, 0)
        self.assertEqual(s102.status, "neutral")
        self.assertEqual(s102.reasons, ())

        c105 = fcr.analyze_heatmap(DEMO_SNAPSHOT, direction="call", strike=105, expiration="2026-09-25")
        self.assertEqual(c105.path.path_gex, 90_000_000.0)
        self.assertEqual(c105.path.mirror_gex, -85_000_000.0)
        self.assertTrue(c105.path.thick)
        s105 = fcr.assess_structure(c105)
        self.assertEqual(s105.score, -1)
        self.assertEqual(s105.status, "penalty")
        self.assertEqual(s105.reasons, ("thick_path", "negative_wall_at_or_below_spot"))

        p95 = fcr.analyze_heatmap(DEMO_SNAPSHOT, direction="put", strike=95, expiration="2026-09-25")
        self.assertEqual(p95.path.path_gex, -90_000_000.0)
        self.assertEqual(p95.path.mirror_gex, 95_000_000.0)
        self.assertFalse(p95.path.thick)
        s95 = fcr.assess_structure(p95)
        self.assertEqual(s95.score, 1)
        self.assertEqual(s95.status, "boost")
        self.assertEqual(s95.reasons, ("no_primary_speed_bump", "negative_wall_at_or_below_spot"))

    def test_all_formations_and_out_of_band(self):
        # speed_bump spanning spot (priority 1)
        sb_snap = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 99, "expiration": "2026-12-24", "net_dealer_gex_usd": 40},
                {"strike_usd": 100, "expiration": "2026-12-24", "net_dealer_gex_usd": 50},
                {"strike_usd": 101, "expiration": "2026-12-24", "net_dealer_gex_usd": 100},
            ],
        )
        res = fcr.analyze_heatmap(sb_snap, direction="put", strike=98, expiration="2026-12-24")
        self.assertEqual(res.formation, "speed_bump")
        self.assertEqual(res.formation_position, "contains_spot")
        ps = fcr.assess_structure(res)
        self.assertEqual(ps.score, -1)
        self.assertEqual(ps.reasons, ("speed_bump", "positive_wall_above_spot"))

        # cliff
        cliff_snap = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 98, "expiration": "2026-12-24", "net_dealer_gex_usd": 10},
                {"strike_usd": 102, "expiration": "2026-12-24", "net_dealer_gex_usd": 100},
            ],
        )
        self.assertEqual(fcr.analyze_heatmap(cliff_snap).formation, "cliff")

        # springboard + call boost
        spring_snap = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 98, "expiration": "2026-12-24", "net_dealer_gex_usd": 100},
                {"strike_usd": 102, "expiration": "2026-12-24", "net_dealer_gex_usd": 20},
                {"strike_usd": 103, "expiration": "2026-12-24", "net_dealer_gex_usd": 110},
            ],
        )
        # 103 is >100 and biggest positive in future, but make it outside 5% band so band stays springboard
        spring_boost_snap = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 98, "expiration": "2026-12-17", "net_dealer_gex_usd": 100},
                {"strike_usd": 102, "expiration": "2026-12-24", "net_dealer_gex_usd": 10},
                {"strike_usd": 106, "expiration": "2026-12-24", "net_dealer_gex_usd": 80},
            ],
        )
        sb = fcr.analyze_heatmap(spring_boost_snap, direction="call", strike=102, expiration="2026-12-24")
        self.assertEqual(sb.formation, "springboard")
        self.assertEqual(sb.key_levels.peak_positive_gex.strike, 106.0)
        self.assertEqual(sb.path.path_gex, 10.0)
        self.assertEqual(sb.path.mirror_gex, 0.0)
        # Path is thick (10 > 0) here; test thin when mirror >= path
        spring_thin = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 98, "expiration": "2026-12-17", "net_dealer_gex_usd": 100},
                {"strike_usd": 99, "expiration": "2026-12-24", "net_dealer_gex_usd": 15},
                {"strike_usd": 102, "expiration": "2026-12-24", "net_dealer_gex_usd": 10},
                {"strike_usd": 106, "expiration": "2026-12-24", "net_dealer_gex_usd": 80},
            ],
        )
        st = fcr.analyze_heatmap(spring_thin, direction="call", strike=102, expiration="2026-12-24")
        self.assertEqual(st.formation, "springboard")
        self.assertFalse(st.path.thick)
        self.assertEqual(fcr.assess_structure(st).score, 1)
        self.assertEqual(
            fcr.assess_structure(st).reasons,
            ("springboard", "peak_positive_gex_above_spot", "thin_path"),
        )
        self.assertEqual(fcr.analyze_heatmap(spring_snap).formation, "range_bound")

        # unstructured
        unstr = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [
                {"strike_usd": 98, "expiration": "2026-12-24", "net_dealer_gex_usd": 30},
                {"strike_usd": 102, "expiration": "2026-12-24", "net_dealer_gex_usd": 30},
                {"strike_usd": 110, "expiration": "2026-12-24", "net_dealer_gex_usd": 100},
            ],
        )
        self.assertEqual(fcr.analyze_heatmap(unstr).formation, "unstructured")

        # out_of_band
        oob = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [{"strike_usd": 120, "expiration": "2026-12-24", "net_dealer_gex_usd": 100}],
        )
        roob = fcr.analyze_heatmap(oob, direction="call", strike=120, expiration="2026-12-24")
        self.assertEqual(roob.formation, "out_of_band")
        self.assertIsNone(fcr.assess_structure(roob))

    def test_0dte_path_is_none_and_put_missing_wall(self):
        snap_0dte = _make_snapshot(
            "AAA",
            "2026-12-17T14:35:00+00:00",
            DAY,
            100.0,
            [{"strike_usd": 98, "expiration": DAY, "net_dealer_gex_usd": 50}],
        )
        rc = fcr.analyze_heatmap(snap_0dte, direction="call", strike=102, expiration=DAY)
        self.assertIsNone(rc.path)
        self.assertIsNone(fcr.assess_structure(rc))

        rp = fcr.analyze_heatmap(snap_0dte, direction="put", strike=98, expiration=DAY)
        self.assertIsNone(rp.path)
        self.assertIsNone(rp.key_levels.dominant_wall)
        self.assertIsNone(fcr.assess_structure(rp))


    def test_empty_windows_and_zero_width_never_mean_thick_or_thin(self):
        for strike, cells, reason in (
            (98, [(99, -80)], "itm"),
            (100, [(100, -80)], "zero_width"),
            (102, [(99, -80)], "no_observed_path_strike"),
            (102, [(102, 80)], "no_observed_mirror_strike"),
        ):
            with self.subTest(reason=reason):
                a = analyze_grid(cells, strike)
                self.assertIsNone(a.path.thick)
                self.assertIsNone(fcr.assess_structure(a))
                self.assertEqual(fcr._path_reason(a), reason)
                self.assertEqual(fcr._path_bucket(a), "none")
                flags = fcr.classify_arms(5, 4.9, a, None)
                self.assertTrue(flags["C1"] and flags["C2"] and flags["BC2"])
        a = analyze_grid([(99, -80), (100, 80), (102, 10)], 102)
        self.assertEqual(a.path.mirror_gex, 0)
        self.assertEqual(a.path.mirror_strike_count, 2)
        self.assertTrue(a.path.thick)
        self.assertFalse(fcr.classify_arms(5, 4.9, a, fcr.assess_structure(a))["C2"])

    def test_spacing_bump_range_and_wall_ties(self):
        row = fcr.StrikeRow
        self.assertEqual(fcr.infer_strike_spacing([]), 0)
        self.assertEqual(fcr.infer_strike_spacing([row(k, 1, 1) for k in (96, 98, 99)]), 2)
        for gap, expected in ((1 + 5e-10, "contains_spot"), (1 + 2e-9, None)):
            band = [row(k, 1, .25) for k in (99, 100, 100 + gap)]
            self.assertEqual(fcr._speed_bump(band, 99, 1), expected)
        band = [row(97, 1, .5), row(99, -1, .5), row(101, 1, .5)]
        self.assertTrue(fcr._range_bound(band, 100))
        self.assertFalse(fcr._range_bound(band + [row(100, -1, .25)], 100))
        for pairs in ([(99, -100), (101, 100)], [(101, 100), (99, -100)]):
            self.assertEqual(analyze_grid(pairs, 101).key_levels.dominant_wall.strike, 99)
        self.assertEqual(analyze_grid([(101, 100), (99, 100)], 101).key_levels.peak_positive_gex.strike, 99)

    def test_score_precedence_and_put_without_path(self):
        call = analyze_grid([(90, -100), (110, 60)], 110)
        self.assertEqual(call.formation, "out_of_band")
        self.assertEqual(fcr.assess_structure(call).score, -1)
        put = analyze_grid([(90, -100), (110, 60)], 110, "put")
        self.assertIsNone(fcr.assess_structure(put))
        self.assertEqual(fcr.assess_structure(analyze_grid([(99, -100)], 101, "put")).score, 1)
        bump = analyze_grid([(99, 50), (100, 50), (101, 50)], 98, "put", DAY)
        self.assertIsNone(bump.key_levels.dominant_wall)
        self.assertIsNone(bump.path)
        self.assertEqual(fcr.assess_structure(bump).score, -1)
        self.assertFalse(fcr.classify_arms(5, 4.9, bump, fcr.assess_structure(bump))["C2"])

    def test_invalid_or_duplicate_cells_block(self):
        for pairs, exp in (([(100, 2), (100, 5)], EXPIRY), ([(100, 1)], "2026-12-16"),
                           ([(100, 1), (101, float("inf"))], EXPIRY)):
            with self.assertRaises(ValueError):
                analyze_grid(pairs, 101, expiry=exp)


EXPIRY = "2026-12-31"
OLD = DAY + "T14:35:00+00:00"
NEW = DAY + "T14:40:00+00:00"


def grid(pairs, expiry=EXPIRY):
    return [dict(strike_usd=k, expiration=expiry, net_dealer_gex_usd=v) for k, v in pairs]


def analyze_grid(pairs, strike, direction="call", expiry=EXPIRY):
    snap = _make_snapshot("XYZ", NEW, DAY, 100, grid(pairs, expiry))
    return fcr.analyze_heatmap(snap, direction=direction, strike=strike, expiration=EXPIRY)


class FlowContourReportTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.flow_path = self.root / "flow_book.sqlite3"
        self.cache_path = self.root / "shared_heatmap_cache.sqlite3"
        self.flow_db = sqlite3.connect(self.flow_path)
        self.cache_db = sqlite3.connect(self.cache_path)
        self.addCleanup(self.flow_db.close)
        self.addCleanup(self.cache_db.close)
        self.flow_db.execute(
            """CREATE TABLE positions (
                position_id TEXT PRIMARY KEY, ledger TEXT, status TEXT, session_date_et TEXT,
                ticker TEXT, contract_symbol TEXT, expiration TEXT, right TEXT, strike_usd REAL,
                dte_at_open INTEGER, quantity INTEGER, opened_at TEXT, closed_at TEXT,
                open_quote_at TEXT, close_quote_at TEXT, entry_ask_usd REAL, entry_bid_usd REAL,
                exit_bid_usd REAL, entry_fee_usd REAL, exit_fee_usd REAL, net_pnl_usd REAL,
                strategy_version TEXT, gex_structure TEXT, gex_dom_sign TEXT, gex_dom_side TEXT,
                gex_path_density TEXT, gex_score INTEGER, anchor_permission TEXT, anchor_room_pct REAL, gex_ok INTEGER
            )"""
        )
        self.cache_db.execute(
            """CREATE TABLE completed_snapshots (
                ticker TEXT NOT NULL, bucket_at TEXT NOT NULL, session_date_et TEXT NOT NULL,
                fetched_at_utc TEXT NOT NULL, source TEXT NOT NULL, payload_json TEXT NOT NULL,
                PRIMARY KEY (ticker, bucket_at)
            )"""
        )
        self.cfg = FlowConfig()

    def _put_snap(self, ticker: str, bucket_utc: str, fetched_utc: str, spot: float, cells: list[dict], source: str = "flow_monitor"):
        session = datetime.fromisoformat(bucket_utc.replace("Z", "+00:00")).astimezone(entry.ET).date().isoformat()
        payload = _make_snapshot(ticker, bucket_utc, session, spot, cells)
        self.cache_db.execute(
            "INSERT INTO completed_snapshots VALUES (?, ?, ?, ?, ?, ?)",
            (ticker, bucket_utc, session, fetched_utc, source, json.dumps(payload)),
        )
        self.cache_db.commit()
        return payload

    def _add_trade(
        self,
        pid: str,
        payload_for_parity: dict,
        *,
        ledger: str = "MAIN",
        ticker: str = "XYZ",
        day: str = DAY,
        clock: str = "09:46:00",
        right: str = "C",
        strike: float = 105.0,
        dte: int = 14,
        qty: int = 1,
        ask: float = 5.0,
        bid: float = 4.9,
        exit_bid: float = 6.0,
        override_gex: dict | None = None,
    ):
        opened = datetime.fromisoformat(f"{day}T{clock}").replace(tzinfo=entry.ET)
        closed = opened + timedelta(minutes=5)
        expiration = (opened.date() + timedelta(days=dte)).isoformat()
        gex = classify_gex_3d(
            payload_for_parity,
            right=right,
            strike=strike,
            expiration=expiration,
            dte=dte,
            now_et=opened,
            cfg=self.cfg,
            expected_ticker=ticker,
            session_date_et=day,
        )
        row = {
            "position_id": pid,
            "ledger": ledger,
            "status": "CLOSED",
            "session_date_et": day,
            "ticker": ticker,
            "contract_symbol": f"{ticker}{expiration.replace('-', '')[2:]}{right}{round(strike*1000):08d}",
            "expiration": expiration,
            "right": right,
            "strike_usd": strike,
            "dte_at_open": dte,
            "quantity": qty,
            "opened_at": opened.isoformat(),
            "closed_at": closed.isoformat(),
            "open_quote_at": opened.isoformat(),
            "close_quote_at": closed.isoformat(),
            "entry_ask_usd": ask,
            "entry_bid_usd": bid,
            "exit_bid_usd": exit_bid,
            "entry_fee_usd": round(0.65 * qty, 2),
            "exit_fee_usd": round(0.65 * qty, 2),
            "net_pnl_usd": round((exit_bid - ask) * 100 * qty - 1.30 * qty, 2),
            "strategy_version": entry.STRATEGY_VERSION,
            "gex_structure": gex.structure,
            "gex_dom_sign": gex.dom_sign,
            "gex_dom_side": gex.dom_side,
            "gex_path_density": gex.path_density_label,
            "gex_score": gex.score,
            "anchor_permission": gex.anchor_permission,
            "anchor_room_pct": gex.anchor_room_pct,
            "gex_ok": int(gex.ok),
        }
        if override_gex:
            row.update(override_gex)
        self.flow_db.execute(
            "INSERT INTO positions VALUES (" + ",".join(f":{k}" for k in row) + ")",
            row,
        )
        self.flow_db.commit()

    def test_causal_snapshot_rejects_future_and_stale(self):
        cells = [
            {"strike_usd": 98, "expiration": "2026-12-31", "net_dealer_gex_usd": 50},
            {"strike_usd": 102, "expiration": "2026-12-31", "net_dealer_gex_usd": 100},
        ]
        # Future fetch relative to 09:46:00 ET (14:46:00 UTC)
        p_future = self._put_snap("XYZ", "2026-12-17T14:40:00+00:00", "2026-12-17T14:47:00+00:00", 100.0, cells)
        self._add_trade("T1", p_future, clock="09:46:00")
        rep = fcr.build_report(self.root, DAY, now=NOW)
        self.assertEqual(rep["status"], "INSUFFICIENT")
        self.assertEqual(rep["blocked"], {"snapshot_missing": 1})

    def test_cache_lag_fallback_and_parity_mismatch(self):
        cells_old = [
            {"strike_usd": 95, "expiration": "2026-12-24", "net_dealer_gex_usd": -100},
            {"strike_usd": 98, "expiration": "2026-12-31", "net_dealer_gex_usd": 10},
            {"strike_usd": 102, "expiration": "2026-12-31", "net_dealer_gex_usd": 10},
            {"strike_usd": 105, "expiration": "2026-12-31", "net_dealer_gex_usd": 80},
        ]
        cells_new = [
            {"strike_usd": 98, "expiration": "2026-12-31", "net_dealer_gex_usd": 10},
            {"strike_usd": 104, "expiration": "2026-12-31", "net_dealer_gex_usd": 100},
        ]
        p_old = self._put_snap("XYZ", "2026-12-17T14:35:00+00:00", "2026-12-17T14:40:20+00:00", 100.0, cells_old, source="gex_buyer")
        p_new = self._put_snap("XYZ", "2026-12-17T14:40:00+00:00", "2026-12-17T14:45:20+00:00", 100.0, cells_new, source="gex_buyer")
        self._receipt(p_old, DAY + "T14:40:21Z")
        self._receipt(p_new, DAY + "T14:45:21Z")
        # Trade used p_old even though p_new arrived 11s earlier in shared cache
        self._add_trade("T1", p_old, clock="09:45:31", right="C", strike=105.0, dte=14, bid=4.9, exit_bid=4.0)
        rep = fcr.build_report(self.root, DAY, now=NOW)
        self.assertEqual(rep["status"], "EXPLORATORY")
        self.assertFalse(rep["promotion_ready"])
        self.assertEqual(rep["cache_lag_fallback"], 1)
        self.assertEqual(rep["groups"]["A0"]["n"], 1)
        self.assertEqual(rep["groups"]["C1"]["n"], 0)  # 105C on DEMO-like grid scores -1
        self.assertEqual(rep["groups"]["C2"]["n"], 0)  # thick call excluded

        # Mismatched audit field must fail closed
        self._add_trade("T2", p_old, clock="09:45:40", right="C", strike=105.0, dte=14, override_gex={"gex_score": 99})
        rep2 = fcr.build_report(self.root, DAY, now=NOW)
        self.assertEqual(rep2["status"], "INSUFFICIENT")
        self.assertEqual(rep2["blocked"], {"snapshot_parity_mismatch": 1})

    def test_end_to_end_arms_slices_and_f1_shadow(self):
        cells_demo = DEMO_SNAPSHOT["data"]["cells"]
        # Use valid future expirations for 2026-12-17
        cells_grid = [
            {"strike_usd": 95, "expiration": "2026-12-24", "net_dealer_gex_usd": -60_000_000},
            {"strike_usd": 95, "expiration": "2026-12-31", "net_dealer_gex_usd": -40_000_000},
            {"strike_usd": 98, "expiration": "2026-12-31", "net_dealer_gex_usd": 10_000_000},
            {"strike_usd": 100, "expiration": "2026-12-24", "net_dealer_gex_usd": 5_000_000},
            {"strike_usd": 102, "expiration": "2026-12-31", "net_dealer_gex_usd": 10_000_000},
            {"strike_usd": 105, "expiration": "2026-12-31", "net_dealer_gex_usd": 80_000_000},
        ]
        self.assertEqual(len(cells_demo), len(cells_grid))
        p = self._put_snap("XYZ", "2026-12-17T14:40:00+00:00", "2026-12-17T14:45:15+00:00", 100.0, cells_grid)
        # T1: 102C narrow (spread=2%), thin, score=0 -> kept by all arms
        self._add_trade("T1", p, clock="09:46:00", right="C", strike=102.0, ask=5.0, bid=4.9, exit_bid=6.0)
        # T2: 105C wide (spread=10%), thick, score=-1 -> excluded by B, C1, C2, BC2
        self._add_trade("T2", p, clock="09:47:00", right="C", strike=105.0, ask=5.0, bid=4.5, exit_bid=3.5)
        # T3: 95P narrow (spread=2%), thin, score=+1 -> kept by all arms
        self._add_trade("T3", p, clock="09:48:00", right="P", strike=95.0, ask=5.0, bid=4.9, exit_bid=5.5)
        # F1 shadow trade (excluded from MAIN replay)
        self._add_trade("F1", p, ledger="F1_SHADOW", clock="09:49:00", right="C", strike=105.0, ask=5.0, bid=4.9, exit_bid=4.0)

        rep = fcr.build_report(self.root, DAY, now=NOW, include_f1_shadow=True)
        self.assertEqual(rep["status"], "EXPLORATORY")
        self.assertFalse(rep["promotion_ready"])
        self.assertEqual(rep["accepted_count"], 3)
        self.assertEqual(rep["groups"]["A0"]["n"], 3)
        self.assertEqual(rep["groups"]["B"]["n"], 2)
        self.assertEqual(rep["groups"]["C1"]["n"], 2)
        self.assertEqual(rep["groups"]["C2"]["n"], 2)
        self.assertEqual(rep["groups"]["BC2"]["n"], 2)
        self.assertEqual(rep["slices"]["by_contour_score"]["+1"]["n"], 1)
        self.assertEqual(rep["slices"]["by_contour_score"]["0"]["n"], 1)
        self.assertEqual(rep["slices"]["by_contour_score"]["-1"]["n"], 1)
        self.assertEqual(rep["f1_shadow_diagnostic"]["checked"], 1)
        self.assertEqual(rep["f1_shadow_diagnostic"]["slices"]["by_contour_score"]["-1"]["n"], 1)
        text = fcr.render(rep)
        self.assertIn("F1_SHADOW", text)
        self.assertIn("BC2", text)


    def _candidate(self, bucket=NEW, value=5, source="flow_monitor"):
        stamp = (datetime.fromisoformat(bucket) + timedelta(minutes=5, seconds=20)).isoformat()
        return self._put_snap("XYZ", bucket, stamp, 100,
                              grid([(95, -100), (98, 10), (102, value), (105, 80)]), source)

    def _receipt(self, payload, stamp, digest=None):
        import hashlib
        canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        checksum = digest or hashlib.sha256(canonical.encode()).hexdigest()
        folder = self.root / "research"
        folder.mkdir(exist_ok=True)
        with closing(sqlite3.connect(folder / "index.sqlite3")) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS records (dataset, record_key, content_hash, received_at_utc)")
            db.execute("INSERT INTO records VALUES (?, ?, ?, ?)",
                       ("gex_heatmap_5m", "gex_heatmap_5m:XYZ:" + payload["data"]["bucket_at"], checksum, stamp))

    def _report(self, shadow=False):
        return fcr.build_report(self.root, DAY, now=NOW, include_f1_shadow=shadow)

    def test_contract_identity_checked_before_classification_for_both_ledgers(self):
        p = self._candidate()
        for ledger in ("MAIN", "F1_SHADOW"):
            self._add_trade(ledger, p, ledger=ledger, strike=102)
        for field, value in (("strike_usd", 99), ("strike_usd", 102.0001),
                             ("ticker", "ABC"), ("right", "P"),
                             ("contract_symbol", "XYZ261230C00102000"),
                             ("contract_symbol", "fake:XYZ261231C00102000"),
                             ("contract_symbol", "XYZ261332C00102000")):
            with self.subTest(field=field, value=value):
                with self.flow_db:
                    self.flow_db.execute("UPDATE positions SET ticker='XYZ', right='C', strike_usd=102,"
                                         "contract_symbol='XYZ261231C00102000'")
                    self.flow_db.execute(f"UPDATE positions SET {field}=?", (value,))
                both = self._report(True)
                reason = ("invalid_contract_symbol" if value in ("fake:XYZ261231C00102000", "XYZ261332C00102000")
                          else "contract_identity_mismatch")
                for report in (both, both["f1_shadow_diagnostic"], spread.build_report(self.root, DAY, now=NOW)):
                    self.assertEqual(report["blocked"], {reason: 1})
                    self.assertNotIn("groups", report)

    def test_fractional_occ_and_zero_bid_shadow_isolation(self):
        p = self._candidate()
        self._add_trade("main", p, strike=102.125, override_gex={"contract_symbol": " o:xyz261231c00102125 "})
        self._add_trade("zero", p, ledger="F1_SHADOW", exit_bid=0)
        self._add_trade("mismatch", p, ledger="F1_SHADOW", override_gex={"right": "P"})
        both = self._report(True)
        shadow = both.pop("f1_shadow_diagnostic")
        self.assertEqual(both, self._report())
        self.assertEqual(both["accepted_count"], 1)
        self.assertEqual(shadow["blocked"], {"nonpositive_exit_bid": 1, "contract_identity_mismatch": 1})
        self.assertEqual(shadow["checked"], 0)
        self.assertIsNone(shadow["slices"])
        with self.flow_db:
            self.flow_db.execute("UPDATE positions SET ledger='MAIN' WHERE position_id='zero'")
        for report in (self._report(), spread.build_report(self.root, DAY, now=NOW)):
            self.assertEqual(report["blocked"], {"nonpositive_exit_bid": 1})
            self.assertNotIn("groups", report)

    def test_unrecognized_source_cannot_bypass_receipt_gate(self):
        self._add_trade("A", self._candidate(OLD))
        self._candidate()
        for source in ("unknown", "spx_monitor", "gex_buyer-extra", "  "):
            with self.subTest(source=source):
                with self.cache_db:
                    self.cache_db.execute("UPDATE completed_snapshots SET source=? WHERE bucket_at=?", (source, NEW))
                reason = "unknown_snapshot_source" if source.strip() else "missing_snapshot_source"
                self.assertEqual(self._report()["blocked"], {reason: 1})

    def test_missing_index_and_missing_receipt_exclude_gex_but_allow_independent_flow(self):
        p = self._candidate(source="gex_buyer", value=20)
        self._add_trade("A", p, strike=102)
        no_index = self._report()
        self.assertFalse(no_index["archive_index_present"])
        self.assertEqual(no_index["blocked"], {"snapshot_gex_receipt_missing": 1})
        self.assertIn("缺少归档索引", fcr.render(no_index))
        self.assertEqual(no_index["snapshot_audit"]["candidate_evidence_by_source"],
                         {"gex_buyer": {"no_index": 1}})
        old = self._candidate(OLD)
        reduced = self._report()
        self.assertEqual(reduced["snapshot_audit"]["unconfirmed_by_source"], {"flow_monitor": 1})
        self._receipt(old, DAY + "T14:40:30Z")
        report = self._report()
        self.assertTrue(report["archive_index_present"])
        self.assertEqual(report["cache_lag_fallback"], 1)
        self.assertEqual(report["snapshot_audit"]["candidate_evidence_by_source"],
                         {"gex_buyer": {"missing": 1}, "flow_monitor": {"received": 1}})
        self.assertEqual(report["groups"]["C1"]["n"], 1)
        self._receipt(p, DAY + "T14:46:01Z")
        self.assertEqual(self._report()["groups"], report["groups"])
        self.assertEqual(reduced["groups"], report["groups"])

    def test_only_distinct_pre_entry_revisions_block(self):
        p = self._candidate(source="gex_buyer")
        self._add_trade("A", p)
        self._receipt(p, DAY + "T14:45:30Z")
        self._receipt(p, DAY + "T14:45:31Z")
        self._receipt(p, DAY + "T14:46:00.001Z", digest="later")
        self.assertEqual(self._report()["accepted_count"], 1)
        self._receipt(p, DAY + "T14:46:00Z", digest="different")
        self.assertEqual(self._report()["blocked"], {"snapshot_revision_conflict": 1})
        self._receipt(p, DAY + "T14:46:00Z")
        self.assertEqual(self._report()["blocked"], {"snapshot_revision_conflict": 1})

    def test_parity_collision_different_features_blocks(self):
        self._add_trade("A", self._candidate(OLD), strike=102)
        self._candidate(value=20)
        report = self._report()
        self.assertEqual(report["blocked"], {"snapshot_ambiguous_features": 1})
        self.assertNotIn("groups", report)

    def test_same_classification_is_disclosed_not_exact(self):
        self._add_trade("A", self._candidate(OLD), strike=102)
        self._candidate(value=6)
        audit = self._report()["snapshot_audit"]
        self.assertEqual(audit["binding"], "inferred")
        self.assertEqual(audit["multiple_matches"], 1)
        self.assertEqual(audit["match_counts"], {"2": 1})
        self.assertEqual(audit["archive_evidence"], {"no_index": 1})

    def test_late_gex_receipt_rejected_even_with_early_cache_stamp(self):
        p = self._candidate(value=20, source=" GEX_BuYeR ")
        self._add_trade("A", p, strike=102)
        self._add_trade("F", p, strike=102, ledger="F1_SHADOW")
        self._receipt(p, DAY + "T14:46:00.001Z")
        both = self._report(True)
        for ledger in (both, both["f1_shadow_diagnostic"]):
            self.assertEqual(ledger["blocked"], {"snapshot_late_receipt": 1})
            self.assertEqual(ledger["snapshot_audit"]["late_rejected"], 1)
        self.assertIn("晚到 1 次", fcr.render(both))
        old = self._candidate(OLD, source="gex_buyer")
        self._receipt(old, DAY + "T14:46:00Z")
        report = self._report()
        self.assertEqual(report["cache_lag_fallback"], 1)
        self.assertEqual(report["snapshot_audit"]["late_rejected"], 1)
        self.assertEqual(report["accepted_quality"]["snapshot_audit"]["late_rejected"], 1)
        self.assertEqual(report["snapshot_audit"]["archive_evidence"], {"received": 1})
        self.assertEqual(report["groups"]["C1"]["n"], 1)

    def test_flow_cache_later_copy_is_unconfirmed(self):
        p = self._candidate(source="flow_monitor")
        self._add_trade("A", p)
        self._receipt(p, DAY + "T14:46:01Z")
        audit = self._report()["snapshot_audit"]
        self.assertEqual(audit["archive_evidence"], {"late": 1})
        self.assertEqual(audit["unconfirmed"], 1)

    def test_hash_conflict_and_false_gex_block(self):
        p = self._candidate(source="gex_buyer")
        self._add_trade("A", p)
        self._receipt(p, DAY + "T14:45:30Z", digest="different")
        self.assertEqual(self._report()["blocked"], {"snapshot_hash_mismatch": 1})
        # A future match must not turn an existing conflict into an allowed fallback.
        self._candidate(OLD)
        self._receipt(p, DAY + "T14:46:00.001Z")
        self.assertEqual(self._report()["blocked"], {"snapshot_hash_mismatch": 1})
        with self.flow_db:
            self.flow_db.execute("UPDATE positions SET gex_ok=0")
        self.assertEqual(self._report()["blocked"], {"invalid_ledger_gex": 1})

    def test_cache_clock_bucket_and_corruption_fail_closed(self):
        self._add_trade("A", self._candidate(OLD))
        p = self._candidate()
        wrong = dict(p, data=dict(p["data"], bucket_at=OLD))
        for body, stamp, reason in (
            (json.dumps(p), "14:44:59", "invalid_cache_time"),
            (json.dumps(p), "14:45:05", "snapshot_generated_after_cache_time"),
            (json.dumps(wrong), "14:45:15", "invalid_snapshot_metadata"),
            ("broken", "14:45:15", "invalid_snapshot_json"),
        ):
            with self.subTest(reason=reason), self.cache_db:
                self.cache_db.execute("UPDATE completed_snapshots SET payload_json=?, fetched_at_utc=? WHERE bucket_at=?",
                                      (body, DAY + "T" + stamp + "Z", NEW))
            self.assertEqual(self._report()["blocked"], {reason: 1})

    def test_stale_bucket_and_missing_schema(self):
        self._add_trade("A", self._candidate(OLD), clock="09:48:00")
        self.assertEqual(self._report()["checked"], 1)
        with self.flow_db:
            self.flow_db.execute("UPDATE positions SET opened_at=?", (DAY + "T14:48:01Z",))
        self.assertEqual(self._report()["blocked"], {"snapshot_missing": 1})
        with self.cache_db:
            self.cache_db.execute("ALTER TABLE completed_snapshots RENAME TO unrelated")
        self.assertEqual(self._report()["blocked"], {"database_or_schema_error": 1})
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(fcr.build_report(folder, DAY, now=NOW)["blocked"], {"snapshot_cache_missing": 1})
            path = Path(folder) / "shared_heatmap_cache.sqlite3"
            path.touch()
            self.assertEqual(fcr.build_report(folder, DAY, now=NOW)["blocked"], {"flow_book_missing": 1})
            self.assertFalse((Path(folder) / "flow_book.sqlite3").exists())

    def test_last_close_reserve_breach_blocks_both_reports(self):
        p = self._candidate()
        for pid in ("A", "B"):
            self._add_trade(pid, p, ask=19.99, bid=19.98, exit_bid=0.001)
        for result in (self._report(), spread.build_report(self.root, DAY, now=NOW)):
            self.assertEqual(result["status"], "INSUFFICIENT")
            self.assertIn("B", result["invalid_paths"])
        self.assertNotIn("groups", self._report())

    def test_f1_quality_and_cutoff_isolation(self):
        p = self._candidate()
        self._add_trade("main", p)
        for pid, changes in (
            ("", {}), ("cross", {"entry_bid_usd": 6}),
            ("future", {"open_quote_at": DAY + "T14:46:00.001Z"}),
            ("outside", {"closed_at": DAY + "T22:40:00Z", "close_quote_at": DAY + "T22:40:00Z"}),
            ("later", {"closed_at": "2026-12-18T15:00:00Z", "status": "EXPIRED_NO_QUOTE"}),
            ("slow", {"open_quote_at": DAY + "T14:45:54Z"}),
        ):
            self._add_trade(pid, p, ledger="F1_SHADOW", override_gex=changes)
        both = self._report(True)
        shadow = both.pop("f1_shadow_diagnostic")
        self.assertEqual(both, self._report())
        self.assertEqual(shadow["blocked"], dict(missing_id=1, invalid_book=1, open_quote_future=1,
                                                  close_outside_session=1, unsettled_or_invalid=1))
        self.assertEqual((shadow["checked"], shadow["over_5s"], shadow["overnight"]), (1, 1, 0))

    def test_readonly_strict_json_and_baseline_equivalence(self):
        p = self._candidate()
        self._add_trade("A", p, strike=102)
        self._add_trade("B", p, clock="09:47:00", bid=4.6)
        before = [path.read_bytes() for path in (self.flow_path, self.cache_path)]
        with patch("socket.socket", side_effect=AssertionError("network forbidden")):
            report = self._report()
            base = spread.build_report(self.root, DAY, now=NOW)
        self.assertEqual(before, [path.read_bytes() for path in (self.flow_path, self.cache_path)])
        self.assertEqual(report, json.loads(json.dumps(report, allow_nan=False)))
        for arm, old in (("A0", "A"), ("B", "B")):
            for k, value in base["groups"][old].items():
                if k == "comparison":
                    value = dict(value, base="A0")
                self.assertEqual(report["groups"][arm]["vs_a0" if k == "vs_a" else k], value)
            self.assertEqual(report["daily"][DAY][arm], base["daily"][DAY][old])
        self.assertIn("无法识别筛选能力", fcr.render(report))
        matched = report["groups"]["BC2"]["comparison"]["matched"]
        self.assertEqual(matched["informative_days"], 0)
        self.assertIsNone(matched["ci95"])
        self.assertIsNone(matched["p_one_sided"])


if __name__ == "__main__":
    unittest.main()
