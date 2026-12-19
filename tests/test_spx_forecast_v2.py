from contextlib import closing, redirect_stderr
from copy import deepcopy
from datetime import date, datetime, time, timedelta
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import market_monitor
import research_archive as ra
import spx_forecast as fc_v1
import spx_forecast_v2 as v2
import spx_pulse_desk as desk
from tests.test_market_monitor import FakeClient
from tests.test_strategy import fixture


def _build_session_data(
    ds: str,
    *,
    close_hm: tuple[int, int] = (16, 0),
    prices: list[float] | None = None,
    missing_hm: set[str] | None = None,
    gex_bias_fn=None,
):
    """Create causally valid 1m bars and 5m heatmaps for `ds`."""
    d = date.fromisoformat(ds)
    open_dt = datetime.combine(d, time(9, 30), v2.ET)
    end_dt = min(datetime.combine(d, time(*close_hm), v2.ET), datetime.combine(d, time(13, 30), v2.ET))
    total_bars = (end_dt - open_dt) // v2.STEP
    if prices is None:
        prices = [6000.0 + 1.5 * i for i in range(total_bars)]
    missing_hm = missing_hm or set()

    bars_5m = []
    bars_1m_rows = []
    hm_rows = []
    snaps_by_bucket = {}

    # Seed 09:30..end_dt 5m snapshots & 1m bars
    for i in range(total_bars):
        b_start = open_dt + i * v2.STEP
        b_end = b_start + v2.STEP
        c = float(prices[min(i, len(prices) - 1)])
        o = float(prices[min(max(0, i - 1), len(prices) - 1)]) if i > 0 else c - 0.5
        hi = max(o, c) + 4.0
        lo = min(o, c) - 4.0
        bars_5m.append(
            {
                "ticker": "SPX",
                "end_at": b_end.isoformat(),
                "open": o,
                "high": hi,
                "low": lo,
                "close": c,
            }
        )
        for m in range(5):
            m_start = b_start + timedelta(minutes=m)
            bars_1m_rows.append(
                {
                    "record_key": f"m:{ds}:{m_start.strftime('%H%M')}",
                    "dataset": "spx_bars_1m_history",
                    "session_date_et": ds,
                    "ticker": "SPX",
                    "event_at_utc": m_start.isoformat(),
                    "received_at_utc": (m_start + timedelta(minutes=1)).isoformat(),
                    "metadata": {"received_at_known": True},
                    "payload": {
                        "bar_at": m_start.isoformat(),
                        "open_usd": o,
                        "high_usd": hi,
                        "low_usd": lo,
                        "close_usd": c,
                    },
                }
            )
        hm_key = b_start.strftime("%H:%M")
        if hm_key not in missing_hm:
            gex_vals = gex_bias_fn(i, c) if gex_bias_fn else [5_000_000.0, 3_000_000.0, -2_000_000.0, 4_000_000.0]
            base_k = round(c / 5.0) * 5.0
            cells = [
                {"expiration": ds, "strike_usd": base_k - 10 + 5 * k_i, "net_dealer_gex_usd": g_v}
                for k_i, g_v in enumerate(gex_vals)
            ]
            snap = {
                "data": {
                    "ticker": "SPX",
                    "session_date_et": ds,
                    "generated_at": b_start.isoformat(),
                    "spot_usd": c,
                    "cells": cells,
                }
            }
            snaps_by_bucket[b_start] = snap
            hm_rows.append(
                {
                    "record_key": f"hm:{ds}:{b_start.strftime('%H%M')}",
                    "dataset": "spx_heatmap_5m",
                    "session_date_et": ds,
                    "ticker": "SPX",
                    "event_at_utc": b_start.isoformat(),
                    "received_at_utc": (b_start + v2.STEP + timedelta(seconds=10)).isoformat(),
                    "metadata": {"received_at_known": True},
                    "payload": snap,
                }
            )

    return bars_5m, bars_1m_rows, hm_rows, snaps_by_bucket


class ForecastV2Test(unittest.TestCase):
    def setUp(self):
        self.ds = "2026-12-11"
        self.at = fc_v1.anchor(self.ds)
        self.now = self.at + timedelta(seconds=25)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_normal_day_rolling_replay_and_v1_baseline(self):
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(self.ds)
        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + hm_rows)
            v1_day = fc_v1.replay_day(archive, self.ds)
            day = v2.replay_day(archive, self.ds, v1_forecast=v1_day["forecast"])

        self.assertEqual(day["session_scope"], "MORNING_ARCHIVE_1300")
        self.assertEqual(len(day["frames"]), 35)
        self.assertEqual(day["telemetry"]["valid_frames"], 35)
        self.assertEqual(day["telemetry"]["skipped_frames"], 0)
        self.assertEqual(day["frames"][0]["horizon_steps"][-1], 35)
        self.assertEqual(day["frames"][-1]["horizon_steps"], [1])
        for idx, fr in enumerate(day["frames"]):
            self.assertEqual(fr["status"], "OK")
            self.assertAlmostEqual(sum(p["weight"] for p in fr["paths"]), 1.0, places=4)
            for p in fr["paths"]:
                for t_val, lo_val, hi_val in zip(p["targets"], p["band_low"], p["band_high"]):
                    self.assertIsNotNone(t_val)
                    self.assertLess(lo_val, t_val)
                    self.assertLess(t_val, hi_val)
            self.assertEqual(fr["reference_box"]["kind"], "OBSERVATION_ONLY")
        h30 = day["score"]["by_horizon"]["30"]
        self.assertEqual(h30["n"], 30)
        self.assertGreater(h30["v1_overlap_n"], 0)
        self.assertIsNotNone(h30["v1_fixed_mae"])
        self.assertIsNotNone(h30["v2_on_v1_mae"])
        self.assertEqual(day["score"]["by_horizon"]["close"]["n"], 35)

    def test_early_close_half_day_truncation(self):
        half_ds = "2026-11-27"  # Day after Thanksgiving: 13:00 ET close
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(half_ds, close_hm=(13, 0))
        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + hm_rows)
            # Even with an aggressive afternoon end_hm, half-day clamps strictly < 13:00 ET.
            day = v2.replay_day(archive, half_ds, end_hm=(15, 30))

        anchors = [f["anchor_hm"] for f in day["frames"]]
        self.assertEqual(day["session_scope"], "HALF_DAY_1300")
        self.assertTrue(all(hm < "13:00" for hm in anchors))
        self.assertEqual(anchors[-1], "12:55")
        last_fr = day["frames"][-1]
        self.assertEqual(last_fr["status"], "OK")
        # At 12:55 on a 13:00 close, horizon_steps shrinks smoothly to [1] (extending strictly to 13:00 close)
        self.assertEqual(last_fr["horizon_steps"], [1])
        self.assertEqual(len(last_fr["paths"][0]["targets"]), 1)

    def test_single_frame_missing_fail_closed_and_coverage_degradation(self):
        # Remove 10:35 heatmap (used at anchor 10:40 as cur and at 11:10 as 30m-old) -> only 10:40 and 11:10 skip
        bars_5m, bars_1m_rows, hm_rows, snaps = _build_session_data(self.ds, missing_hm={"10:35"})
        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + hm_rows)
            day = v2.replay_day(archive, self.ds)

        by_hm = {f["anchor_hm"]: f for f in day["frames"]}
        self.assertEqual(by_hm["10:35"]["status"], "OK")
        self.assertEqual(by_hm["10:40"]["status"], "SKIPPED")
        self.assertIn("heatmap", by_hm["10:40"]["unavailable_reason"])
        self.assertEqual(by_hm["11:10"]["status"], "SKIPPED")
        self.assertEqual(by_hm["11:15"]["status"], "OK")

        # Test <80% common strike coverage degrades 30m GEX change safely to 0.0
        old_snap = deepcopy(snaps[datetime.combine(date.fromisoformat(self.ds), time(9, 30), v2.ET)])
        cur_snap = deepcopy(snaps[datetime.combine(date.fromisoformat(self.ds), time(10, 0), v2.ET)])
        for cell in cur_snap["data"]["cells"]:
            cell["strike_usd"] = cell["strike_usd"] + 200.0
        fr_deg = v2.issue_frame(
            self.ds,
            bars_5m[:7],
            old_snap,
            cur_snap,
            anchor_et=self.at,
            received=self.at,
            issued=self.now,
        )
        self.assertTrue(fr_deg["gex_30m_degraded"])
        self.assertEqual(fr_deg["change"], 0.0)

    def test_counterexample_1_future_perturbation_byte_identical(self):
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(self.ds)
        cutoff_hm = "11:00"
        cutoff_et = datetime.combine(date.fromisoformat(self.ds), time(11, 0), v2.ET)

        dir_clean = self.root / "clean"
        dir_mut = self.root / "mutated"
        dir_clean.mkdir()
        dir_mut.mkdir()
        with closing(ra.ResearchArchive(dir_clean)) as a1:
            a1.append_records(bars_1m_rows + hm_rows)
            d1 = v2.replay_day(a1, self.ds)

        mut_bars = deepcopy(bars_1m_rows)
        for row in mut_bars:
            if v2.ts(row["event_at_utc"]).astimezone(v2.ET) >= cutoff_et:
                for key in ("open_usd", "high_usd", "low_usd", "close_usd"):
                    row["payload"][key] += 500.0
        mut_hms = deepcopy(hm_rows)
        for row in mut_hms:
            if v2.ts(row["event_at_utc"]).astimezone(v2.ET) >= cutoff_et:
                row["payload"]["data"]["spot_usd"] += 500.0
                for cell in row["payload"]["data"]["cells"]:
                    cell["net_dealer_gex_usd"] = -cell["net_dealer_gex_usd"]

        with closing(ra.ResearchArchive(dir_mut)) as a2:
            a2.append_records(mut_bars + mut_hms)
            d2 = v2.replay_day(a2, self.ds)

        before_frames = [f for f in d1["frames"] if f["anchor_hm"] <= cutoff_hm]
        after_frames = [f for f in d2["frames"] if f["anchor_hm"] <= cutoff_hm]
        # Ignore post-hoc realized horizon_scores and check causal predictions are byte-for-byte identical.
        strip_scores = lambda fs: [{k: v for k, v in f.items() if k != "horizon_scores"} for f in fs]
        self.assertEqual(strip_scores(before_frames), strip_scores(after_frames))

    def test_counterexample_2_late_out_of_order_revision_and_spy_rejected(self):
        bars_5m, _, _, snaps = _build_session_data(self.ds)
        old_snap = snaps[datetime.combine(date.fromisoformat(self.ds), time(9, 30), v2.ET)]
        cur_snap = snaps[datetime.combine(date.fromisoformat(self.ds), time(10, 0), v2.ET)]

        for bad_snap in (
            {**cur_snap, "_meta": {"stale": True}},
            {"data": {**cur_snap["data"], "ticker": "SPY"}},
            {"data": {**cur_snap["data"], "session_date_et": "2026-12-10"}},
            {"data": {**cur_snap["data"], "cells": [{**c, "expiration": "2026-12-18"} for c in cur_snap["data"]["cells"]]}},
        ):
            with self.assertRaises(ValueError):
                v2.issue_frame(self.ds, bars_5m[:7], old_snap, bad_snap, anchor_et=self.at, received=self.at, issued=self.now)

        for bad_kw in (
            {"received": self.at - timedelta(seconds=1), "issued": self.now},
            {"received": self.at, "issued": self.at + v2.GRACE},
            {"received": self.now + timedelta(seconds=1), "issued": self.now},
        ):
            with self.assertRaises(ValueError):
                v2.issue_frame(self.ds, bars_5m[:7], old_snap, cur_snap, anchor_et=self.at, **bad_kw)

        # Immutable version==1 rule in forward_days
        with closing(ra.ResearchArchive(self.root)) as archive, closing(ra.AsyncArchiveTap(archive)) as tap:
            v1_frame = v2.capture_frame(
                tap,
                self.ds,
                bars_5m[:7],
                old_snap,
                cur_snap,
                anchor_et=self.at,
                snapshot_received=self.at,
                bars_received=self.at,
                clock=lambda: self.now,
            )
            tampered_bars = deepcopy(bars_5m[:7])
            tampered_bars[-1]["close"] = 6099.0
            tampered_bars[-1]["high"] = 6105.0
            v2.capture_frame(
                tap,
                self.ds,
                tampered_bars,
                old_snap,
                cur_snap,
                anchor_et=self.at,
                snapshot_received=self.at,
                bars_received=self.at,
                clock=lambda: self.now + timedelta(seconds=5),
            )
            self.assertTrue(tap.flush(timeout=3))
            fwd = v2.forward_days(archive, self.at + v2.GRACE + timedelta(minutes=1))
        self.assertEqual(len(fwd), 1)
        self.assertEqual(fwd[0]["frames"][0]["price"], v1_frame["price"])

    def test_counterexample_3_monitor_capture_failure_zero_impact(self):
        data = fixture(self.at)
        bars_7 = data["bars"][-7:]
        old, raw = data["heatmap_30m_ago"], data["heatmap_now"]
        results = []
        for fail in (False, True):
            with closing(market_monitor.Store(self.root / f"mon_{fail}.db")) as store:
                store.save_snapshot(old, self.now - 6 * fc_v1.STEP)
                client = FakeClient([raw], bars_7)
                with patch("spx_forecast_v2.capture_frame", side_effect=RuntimeError("boom")) as cap_v2, redirect_stderr(io.StringIO()):
                    res = market_monitor.run_once(
                        client,
                        store,
                        self.now,
                        allow_candidate_quotes=False,
                        now_fn=lambda: self.now,
                        archive_tap=Mock() if fail else None,
                    )
                    results.append(res)
                    self.assertEqual(cap_v2.call_count, int(fail))
        self.assertEqual(*results)

        # Verify rolling V2 captures at 10:10 ET (beyond 10:05 V1 window)
        bars_5m, _, _, snaps = _build_session_data(self.ds)
        t_1010 = self.at + v2.STEP
        recv_1010 = t_1010 + timedelta(seconds=20)
        with closing(ra.ResearchArchive(self.root / "roll")) as archive, closing(ra.AsyncArchiveTap(archive)) as tap:
            with closing(market_monitor.Store(self.root / "roll_mon.db")) as store:
                store.save_snapshot(snaps[t_1010 - 7 * v2.STEP], t_1010 - 6 * v2.STEP)
                client = FakeClient([snaps[t_1010 - v2.STEP]], bars_5m[:8])
                with patch("spx_forecast.capture") as cap_v1:
                    market_monitor.run_once(
                        client,
                        store,
                        recv_1010,
                        allow_candidate_quotes=False,
                        now_fn=lambda: recv_1010,
                        archive_tap=tap,
                    )
                    self.assertEqual(cap_v1.call_count, 0)
            self.assertTrue(tap.flush(timeout=3))
            fwd = v2.forward_days(archive, recv_1010 + timedelta(minutes=5))
        self.assertEqual(len(fwd), 1)
        hm_ok = [f["anchor_hm"] for f in fwd[0]["frames"] if f["status"] == "OK"]
        self.assertEqual(hm_ok, ["10:10"])

    def test_counterexample_4_synthetic_baselines_flips_and_whipsaw(self):
        # Construct monotonic rally then sharp pullback to induce deterministic flips & whipsaw check
        prices = [6000.0 + 3.0 * i for i in range(10)] + [6030.0 - 6.0 * i for i in range(6)] + [5995.0 + 5.0 * i for i in range(25)]
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(self.ds, prices=prices)
        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + hm_rows)
            day = v2.replay_day(archive, self.ds)

        self.assertGreaterEqual(day["telemetry"]["flip_count"], 1)
        flips = [f for f in day["frames"] if f.get("flipped_from")]
        self.assertTrue(all(f["switch_reason"] for f in flips))
        summary = v2.summarize_v2([day])
        self.assertGreater(summary["flip_rate"], 0.0)
        self.assertEqual(summary["by_horizon"]["15"]["n"], day["score"]["by_horizon"]["15"]["n"])

        # Strict replay vs forward separation check
        rep = v2.payload(self.root)
        self.assertEqual(rep["stats"]["replay"]["days_total"], 0)
        self.assertEqual(rep["stats"]["forward"]["days_total"], 0)

    def test_api_forecast_v2_routes_live_ticker_and_offline_export(self):
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(self.ds)
        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + hm_rows)
        fc_v1_html_before = (self.root / "spx_forecast_v1.html")
        self.assertFalse(fc_v1_html_before.exists())

        with patch("sys.argv", ["spx_forecast_v2", "--research-dir", str(self.root), "--today", "2026-12-12"]), redirect_stderr(io.StringIO()):
            with io.StringIO() as buf, patch("sys.stdout", buf):
                v2.main()
                out_json = json.loads(buf.getvalue())

        self.assertEqual(out_json["stats"]["replay"]["days_with_frames"], 1)
        self.assertTrue((self.root / "spx_forecast_v2.json").exists())
        html_text = (self.root / "spx_forecast_v2.html").read_text(encoding="utf-8")
        self.assertIn("spx_forecast_v2", html_text)
        self.assertEqual(html_text.count("/*OFFLINE*/null"), 0)
        self.assertFalse(fc_v1_html_before.exists())

        # Route /api/forecast/v2 + live_ticker read-only wiring on PulseDeskService
        service = Mock(forecast_root=self.root)
        service.get_forecast_v2_live_ticker.return_value = {
            "session_date_et": "2026-12-15",
            "spot": 6055.25,
            "updated_at_utc": "2026-12-15T15:30:00+00:00",
            "forming_bar_5m": {"start_ts": 100, "end_ts": 400, "end_hm": "10:35", "ohlc": [6050.0, 6056.0, 6049.0, 6055.25]},
            "source": "pulse_ws_live",
        }
        handler = desk.make_http_handler(service)
        req = Mock(path="/api/forecast/v2?mode=replay&date=2026-12-11")
        handler.do_GET(req)
        code, body = req._send_json.call_args.args
        self.assertEqual(code, 200)
        self.assertEqual(body["selected_date"], "2026-12-11")
        self.assertEqual(body["day"]["date"], "2026-12-11")
        self.assertEqual(body["live_ticker"]["spot"], 6055.25)
        self.assertFalse(service.client.mock_calls)

    def test_full_day_1600_to_close_projection_and_pulse_gex_afternoon(self):
        # Full 09:30-16:00 ET session with morning heatmaps + afternoon passive pulse_gex_live
        bars_5m, bars_1m_rows, hm_rows, _ = _build_session_data(self.ds, close_hm=(16, 0))
        open_dt = v2.session_open_dt(self.ds)
        extra_1m = []
        pulse_rows = []
        # Build bars for 13:30..16:00 (already in bars_1m_rows only up to 13:30 because of helper cap)
        for i in range(48, 78):
            b_start = open_dt + i * v2.STEP
            c = 6050.0 + (i - 48) * 1.2
            o = c - 0.5
            for m in range(5):
                m_start = b_start + timedelta(minutes=m)
                extra_1m.append(
                    {
                        "record_key": f"m:{self.ds}:{m_start.strftime('%H%M')}",
                        "dataset": "spx_bars_1m_history",
                        "session_date_et": self.ds,
                        "ticker": "SPX",
                        "event_at_utc": m_start.isoformat(),
                        "received_at_utc": (m_start + timedelta(minutes=1)).isoformat(),
                        "metadata": {"received_at_known": True},
                        "payload": {"bar_at": m_start.isoformat(), "open_usd": o, "high_usd": c + 3.0, "low_usd": o - 3.0, "close_usd": c},
                    }
                )
        for i in range(42, 78):  # 13:00..15:55
            t_et = open_dt + i * v2.STEP
            pulse_rows.append(
                {
                    "record_key": f"pgl:{self.ds}:{t_et.strftime('%H%M')}",
                    "dataset": "pulse_gex_live",
                    "session_date_et": self.ds,
                    "ticker": "SPX",
                    "event_at_utc": t_et.astimezone(v2.UTC).isoformat(),
                    "received_at_utc": (t_et + timedelta(seconds=15)).astimezone(v2.UTC).isoformat(),
                    "metadata": {"received_at_known": True},
                    "payload": {
                        "data": {
                            "ticker": "SPX",
                            "session_date_et": self.ds,
                            "snapshot_at": t_et.astimezone(v2.UTC).isoformat(),
                            "spot_usd": 6060.0,
                            "strikes": [
                                {"strike_usd": 6050, "net_gex_usd": 4_000_000.0},
                                {"strike_usd": 6070, "net_gex_usd": -2_000_000.0},
                            ],
                        }
                    },
                }
            )

        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(bars_1m_rows + extra_1m + hm_rows + pulse_rows)
            day = v2.replay_day(archive, self.ds)

        self.assertEqual(day["session_scope"], "FULL_DAY_1600")
        self.assertEqual(day["horizon_end_hm"], "16:00")
        self.assertEqual(len(day["frames"]), 71)
        self.assertEqual(day["frames"][0]["anchor_hm"], "10:05")
        self.assertEqual(day["frames"][0]["horizon_steps"][-1], 71)  # 10:05 projects all the way to 16:00 close
        self.assertEqual(day["frames"][-1]["anchor_hm"], "15:55")
        self.assertEqual(day["frames"][-1]["horizon_steps"], [1])
        self.assertEqual(day["frames"][-1]["gex_source"], "pulse_gex_live")
        self.assertGreater(day["score"]["by_horizon"]["close"]["n"], 60)

    def test_forward_days_merges_causal_pulse_afternoon_bars_without_fabricating_frames(self) -> None:
        bars_5m, _, hm_rows, _ = _build_session_data(self.ds)
        open_dt = v2.session_open_dt(self.ds)
        # Capture only a single 10:05 live V2 frame
        at = open_dt + 7 * v2.STEP
        frame = v2.issue_frame(
            self.ds,
            bars_5m[:7],
            hm_rows[0]["payload"],
            hm_rows[6]["payload"],
            anchor_et=at,
            received=at + timedelta(seconds=10),
            issued=at + timedelta(seconds=20),
            horizon_end_et=v2.session_close_dt(self.ds),
        )
        # Populate a temporary pulse SQLite with complete 1m bars through 14:30 ET (including afternoon)
        import sqlite3

        pulse_db = self.root / "pulse_test.sqlite3"
        conn = sqlite3.connect(pulse_db)
        conn.execute(
            """
            CREATE TABLE bars_1m_v2 (
                ticker TEXT, session_date_et TEXT, time_sec INTEGER,
                open REAL, high REAL, low REAL, close REAL, volume REAL
            )
            """
        )
        rows_1m = []
        # 13:00..14:30 ET (18 five-minute buckets = 90 one-minute bars)
        start_aft = open_dt + 42 * v2.STEP
        for m in range(90):
            t_et = start_aft + timedelta(minutes=m)
            px = 6060.0 + m * 0.2
            rows_1m.append(("SPX", self.ds, int(t_et.timestamp()), px - 0.1, px + 0.5, px - 0.5, px, 100.0))
        conn.executemany(
            "INSERT INTO bars_1m_v2 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            rows_1m,
        )
        conn.commit()
        conn.close()

        with closing(ra.ResearchArchive(self.root)) as archive:
            archive.append_records(
                [
                    {
                        "record_key": f"{v2.VERSION}:{self.ds}:1005",
                        "dataset": v2.VERSION,
                        "ticker": "SPX",
                        "session_date_et": self.ds,
                        "event_at_utc": at.astimezone(v2.UTC).isoformat(),
                        "received_at_utc": frame["issued"],
                        "payload": frame,
                        "metadata": {
                            "source": "live.run_once",
                            "received_at_known": True,
                            "snapshot_received": (at + timedelta(seconds=5)).astimezone(v2.UTC).isoformat(),
                            "bars_received": (at + timedelta(seconds=10)).astimezone(v2.UTC).isoformat(),
                        },
                    }
                ]
            )
            # Cutoff at 14:05 ET: afternoon bars <= 14:05 must appear; 14:10..14:30 must NOT leak!
            cutoff_now = open_dt + 55 * v2.STEP + timedelta(seconds=10)
            days = v2.forward_days(archive, cutoff_now, pulse_db_path=pulse_db)

        self.assertEqual(len(days), 1)
        by_hm = {b["end_hm"]: b["ohlc"] for b in days[0]["bars"]}
        self.assertIsNotNone(by_hm["13:05"])
        self.assertIsNotNone(by_hm["14:05"])
        self.assertIsNone(by_hm["14:10"])
        # Afternoon V2 frames remain honestly SKIPPED (never fabricated)
        aft_frames = [f for f in days[0]["frames"] if f["anchor_hm"] == "14:00"]
        self.assertEqual(len(aft_frames), 1)
        self.assertEqual(aft_frames[0]["status"], "SKIPPED")


if __name__ == "__main__":
    unittest.main()
