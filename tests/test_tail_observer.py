"""Comprehensive offline Stage-A unit & counterexample tests for SPX Tail Observer."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from nightwatch_stream import NightwatchStreamManager
from research_archive import ResearchArchive
import spx_pulse_desk as desk
import tail_engine as te
from tail_observer import (
    LatencyTracker,
    TailObserverRuntime,
    TailObserverStore,
    _iter_table_keyset,
    diagnose_legacy_archive,
    merge_latency_summaries,
    replay_session,
)
from tail_report import render_quality_report

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _dt_et(y: int, m: int, d: int, hh: int, mm: int, ss: int = 0, us: int = 0) -> datetime:
    return datetime(y, m, d, hh, mm, ss, us, tzinfo=ET).astimezone(UTC)


class _FakeWsClient:
    def __init__(self, *args, **kwargs):
        self.sent = []

    def send_json(self, obj):
        self.sent.append(obj)

    def close(self):
        pass


def _make_full_minute_ticks(
    sess: str,
    hh: int,
    mm: int,
    *,
    base_px: float = 6920.0,
    delay_ms: float = 100.0,
    epoch: int = 1,
) -> list[dict]:
    d = datetime.fromisoformat(f"{sess}T{hh:02d}:{mm:02d}:00").replace(tzinfo=ET)
    out = []
    for s in range(60):
        ev = (d + timedelta(seconds=s)).astimezone(UTC)
        rx = ev + timedelta(milliseconds=delay_ms)
        av = rx + timedelta(milliseconds=5)
        px = base_px + (0.5 if s % 4 in (1, 2) else -0.25 if s % 4 == 3 else 0.0)
        if s == 59:
            px = base_px - 2.0
        out.append(
            {
                "ingest_seq": s + 1,
                "symbol": "SPX",
                "price": round(px, 2),
                "connection_epoch": epoch,
                "event_at_utc": ev.isoformat(),
                "received_at_utc": rx.isoformat(),
                "available_at_utc": av.isoformat(),
            }
        )
    return out


class TailObserverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_ab_recorded_stream_identical_rest_subs_and_bounded_latency(self):
        sess = "2026-12-15"
        ws_a = _FakeWsClient()
        ws_b = _FakeWsClient()
        callbacks_a = {"idx": [], "q": [], "fl": [], "st": []}
        callbacks_b = {"idx": [], "q": [], "fl": [], "st": []}

        obs_db = self.root / "tail_ab.sqlite3"
        sim_now = [_dt_et(2026, 12, 15, 15, 50, 10)]
        obs = TailObserverRuntime(
            db_path=obs_db,
            session_date_et=sess,
            active_ticker="SPX",
            enable_scheduler=False,
            now_fn=lambda: sim_now[0],
            out_dir=None,
        )
        self.addCleanup(obs.close)

        mgr_a = NightwatchStreamManager(
            api_key="dummy-key",
            session_date_et=sess,
            on_index_price=lambda tk, px, ts_s: callbacks_a["idx"].append((tk, px, ts_s)),
            on_option_quote=lambda row: callbacks_a["q"].append(dict(row)),
            on_flow_trade=lambda row: callbacks_a["fl"].append(dict(row)),
            on_status=lambda st: callbacks_a["st"].append(dict(st)),
            active_ticker="SPX",
            initial_spot=6920.0,
        )
        mgr_b = NightwatchStreamManager(
            api_key="dummy-key",
            session_date_et=sess,
            on_index_price=lambda tk, px, ts_s: callbacks_b["idx"].append((tk, px, ts_s)),
            on_option_quote=lambda row: callbacks_b["q"].append(dict(row)),
            on_flow_trade=lambda row: callbacks_b["fl"].append(dict(row)),
            on_status=lambda st: callbacks_b["st"].append(dict(st)),
            active_ticker="SPX",
            initial_spot=6920.0,
            on_tail_event=obs.ingest_raw_event,
        )
        mgr_a._market_ws = ws_a
        mgr_b._market_ws = ws_b
        mgr_a._market_epoch = 0
        mgr_b._market_epoch = 0
        mgr_a._flow_epoch = 0
        mgr_b._flow_epoch = 0
        mgr_a._subscribed_contracts = ["SPXW261215C06920000", "SPXW261215P06920000"]
        mgr_b._subscribed_contracts = ["SPXW261215C06920000", "SPXW261215P06920000"]

        t0 = _dt_et(2026, 12, 15, 15, 50, 10)
        recorded = [
            ("market", {"type": "subscribed", "id": "opt-1", "contracts": ["SPXW261215C06920000", "SPXW261215P06920000"]}, t0),
            (
                "market",
                {
                    "channel": "index-price",
                    "mode": "live",
                    "data": [
                        {"ticker": "SPX", "price": 6920.0, "as_of": t0.isoformat()},
                        {"ticker": "VIX", "price": 17.2, "as_of": t0.isoformat()},
                    ],
                },
                t0 + timedelta(milliseconds=50),
            ),
            (
                "market",
                {
                    "channel": "index-price",
                    "mode": "live",
                    "data": [{"ticker": "SPX", "price": 6937.0, "as_of": (t0 + timedelta(seconds=1)).isoformat()}],
                },
                t0 + timedelta(seconds=1, milliseconds=60),
            ),
            (
                "market",
                {
                    "channel": "option-quotes",
                    "mode": "live",
                    "data": [
                        {
                            "contract_symbol": "SPXW261215C06920000",
                            "bid_usd": 5.4,
                            "ask_usd": 5.6,
                            "quoted_at": (t0 + timedelta(seconds=2)).isoformat(),
                        }
                    ],
                },
                t0 + timedelta(seconds=2, milliseconds=40),
            ),
            (
                "flow",
                {
                    "channel": "flow",
                    "data": [
                        {
                            "aggregate_id": "agg-ab-1",
                            "contract_symbol": "SPXW261215P06920000",
                            "ticker": "SPX",
                            "occurred_at": (t0 + timedelta(seconds=3)).isoformat(),
                            "side": "ASK",
                            "premium_usd": 120000.0,
                            "contracts": 200,
                            "revision": 1,
                        }
                    ],
                },
                t0 + timedelta(seconds=3, milliseconds=30),
            ),
        ]

        with patch("urllib.request.urlopen", side_effect=AssertionError("REST forbidden in WS dispatch")):
            mgr_a._pending["opt-1"] = ("subscribe", ["SPXW261215C06920000", "SPXW261215P06920000"])
            mgr_b._pending["opt-1"] = ("subscribe", ["SPXW261215C06920000", "SPXW261215P06920000"])
            elapsed_b = []
            for kind, msg, rx in recorded:
                sim_now[0] = rx + timedelta(milliseconds=2)
                mgr_a._dispatch_message(kind, msg, received_at=rx)
                t_s = time.monotonic()
                mgr_b._dispatch_message(kind, msg, received_at=rx)
                elapsed_b.append((time.monotonic() - t_s) * 1000.0)
                obs.flush()

        obs.flush()
        self.assertEqual(ws_a.sent, ws_b.sent)
        self.assertEqual(callbacks_a, callbacks_b)
        self.assertLess(max(elapsed_b), 25.0)
        acc = obs.accounting_snapshot()
        self.assertEqual(acc["index"]["persisted"], 2)
        self.assertEqual(acc["option_quote"]["persisted"], 1)
        self.assertEqual(acc["flow"]["persisted"], 1)

    def test_t0_01_queue_drop_isolation_and_minute_downgrade(self):
        sess = "2026-12-15"
        obs_db = self.root / "tail_qdrop.sqlite3"
        obs = TailObserverRuntime(
            db_path=obs_db,
            session_date_et=sess,
            index_queue_size=128,
            quote_queue_size=2,
            flow_queue_size=2,
            enable_scheduler=False,
            out_dir=None,
        )
        t_base = _dt_et(2026, 12, 15, 15, 50, 0)
        for i in range(60):
            ev = t_base + timedelta(seconds=i)
            rx = ev + timedelta(milliseconds=40)
            obs.ingest_raw_event(
                {
                    "domain": "index",
                    "channel": "index-price",
                    "ticker": "SPX",
                    "raw_price": 6920.0 + i * 0.01,
                    "raw_ts": ev.isoformat(),
                    "outer_mode": "live",
                    "epoch": 0,
                    "received_at": rx,
                }
            )
        for j in range(100):
            rx = t_base + timedelta(seconds=59, milliseconds=50 + j)
            obs.ingest_raw_event(
                {
                    "domain": "option_quote",
                    "symbol": f"SPXW261215C06{900 + j % 5:03d}000",
                    "bid": 4.0,
                    "ask": 4.2,
                    "raw_ts": rx.isoformat(),
                    "outer_mode": "live",
                    "confirmed": True,
                    "epoch": 0,
                    "received_at": rx,
                }
            )
            obs.ingest_raw_event(
                {
                    "domain": "flow",
                    "aggregate_id": f"fl-{j}",
                    "contract_symbol": "SPXW261215P06920000",
                    "occurred_at": rx.isoformat(),
                    "premium_usd": 50000,
                    "contracts": 50,
                    "epoch": 0,
                    "received_at": rx,
                }
            )

        obs.flush()
        acc = obs.accounting_snapshot()
        obs.close()

        # Index MUST have zero drops regardless of quote/flow burst!
        self.assertEqual(acc["index"]["received"], 60)
        self.assertEqual(acc["index"]["dropped"], 0)
        self.assertEqual(acc["index"]["persisted"], 60)
        self.assertGreater(acc["option_quote"]["dropped"], 0)
        self.assertGreater(acc["flow"]["dropped"], 0)
        for dom, row in acc.items():
            self.assertEqual(
                row["received"],
                row["rejected"] + row["coalesced"] + row["dropped"] + row["pending"] + row["persisted"],
                msg=f"conservation failed for {dom}: {row}",
            )

        # Prove T0-01 minute downgrade when index domain DOES suffer a QUEUE_DROP
        ticks = _make_full_minute_ticks(sess, 15, 50)
        drop_gaps = [
            {
                "domain": "index",
                "gap_kind": "QUEUE_DROP",
                "window_start_utc": _dt_et(2026, 12, 15, 15, 50, 30).isoformat(),
                "window_end_utc": _dt_et(2026, 12, 15, 15, 50, 31).isoformat(),
                "available_at_utc": _dt_et(2026, 12, 15, 15, 50, 31).isoformat(),
            }
        ]
        res_clean = te.evaluate_minute_window(
            ticks,
            start_utc=_dt_et(2026, 12, 15, 15, 50),
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        res_drop = te.evaluate_minute_window(
            ticks,
            start_utc=_dt_et(2026, 12, 15, 15, 50),
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
            gaps=drop_gaps,
        )
        self.assertTrue(res_clean["verified_minute"])
        self.assertEqual(res_clean["quality_class"], "VERIFIED_MINUTE")
        self.assertFalse(res_drop["verified_minute"])
        self.assertEqual(res_drop["quality_class"], "UNAVAILABLE")
        self.assertIn("QUEUE_DROP", res_drop["unavailable_reasons"])

    def test_t0_02_clock_boundaries_tiers_half_day_dst_and_missed(self):
        sess = "2026-12-15"
        ticks_50 = _make_full_minute_ticks(sess, 15, 50, base_px=6920.0, delay_ms=150.0)
        # Inject tick at exact 15:51:00.000 ET -> MUST NOT enter [15:50, 15:51)
        ticks_50.append(
            {
                "ingest_seq": 999,
                "symbol": "SPX",
                "price": 7999.99,
                "connection_epoch": 1,
                "event_at_utc": _dt_et(2026, 12, 15, 15, 51, 0).isoformat(),
                "received_at_utc": _dt_et(2026, 12, 15, 15, 51, 0, 100000).isoformat(),
                "available_at_utc": _dt_et(2026, 12, 15, 15, 51, 0, 120000).isoformat(),
            }
        )
        m50 = te.evaluate_minute_window(
            ticks_50,
            start_utc=_dt_et(2026, 12, 15, 15, 50),
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        self.assertTrue(m50["verified_minute"])
        self.assertEqual(m50["observed"]["tick_count"], 60)
        self.assertLess(m50["observed"]["sample_high"], 7000.0)

        # 15 distinct seconds -> OBSERVED_ONLY (never VERIFIED_MINUTE)
        sparse_ticks = _make_full_minute_ticks(sess, 15, 50)[:15]
        m_sparse = te.evaluate_minute_window(
            sparse_ticks,
            start_utc=_dt_et(2026, 12, 15, 15, 50),
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        self.assertFalse(m_sparse["verified_minute"])
        self.assertEqual(m_sparse["quality_class"], "OBSERVED_ONLY")
        self.assertIn("SECONDS_15_OF_60", m_sparse["unavailable_reasons"])

        # Delay > 2000ms -> fails VERIFIED_MINUTE
        slow_ticks = _make_full_minute_ticks(sess, 15, 50, delay_ms=2500.0)
        m_slow = te.evaluate_minute_window(
            slow_ticks,
            start_utc=_dt_et(2026, 12, 15, 15, 50),
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 5),
        )
        self.assertFalse(m_slow["verified_minute"])
        self.assertEqual(m_slow["quality_class"], "OBSERVED_ONLY")
        self.assertTrue(any("GT_2000MS" in r for r in m_slow["unavailable_reasons"]))

        # CP_55 freeze invariance: 2nd tick in 15:55 cannot overwrite issued CP_55
        obs_db = self.root / "tail_cp55.sqlite3"
        ticks_54 = _make_full_minute_ticks(sess, 15, 54, base_px=6915.0)
        ft_55_1 = _dt_et(2026, 12, 15, 15, 55, 0, 400000)
        ft_55_2 = _dt_et(2026, 12, 15, 15, 55, 1, 200000)
        cp55_now = [_dt_et(2026, 12, 15, 15, 54, 0)]
        obs = TailObserverRuntime(db_path=obs_db, session_date_et=sess, enable_scheduler=False, now_fn=lambda: cp55_now[0], out_dir=None)
        for t in ticks_54:
            rx_dt = datetime.fromisoformat(t["received_at_utc"])
            cp55_now[0] = rx_dt + timedelta(milliseconds=5)
            obs.ingest_raw_event(
                {
                    "domain": "index",
                    "channel": "index-price",
                    "ticker": "SPX",
                    "raw_price": t["price"],
                    "raw_ts": t["event_at_utc"],
                    "outer_mode": "live",
                    "epoch": 0,
                    "received_at": rx_dt,
                }
            )
            obs.flush()
        cp55_now[0] = ft_55_1 + timedelta(milliseconds=85)
        obs.ingest_raw_event(
            {
                "domain": "index",
                "channel": "index-price",
                "ticker": "SPX",
                "raw_price": 6912.50,
                "raw_ts": ft_55_1.isoformat(),
                "outer_mode": "live",
                "epoch": 0,
                "received_at": ft_55_1 + timedelta(milliseconds=80),
            }
        )
        obs.flush()
        cp55_now[0] = _dt_et(2026, 12, 15, 15, 55, 0, 900000)
        snap_55 = obs.issue_checkpoint_now("CP_55", issued_at=cp55_now[0])
        self.assertIsNotNone(snap_55)
        self.assertEqual(snap_55["extra_obs"]["first_tick_55"]["price"], 6912.50)

        cp55_now[0] = ft_55_2 + timedelta(milliseconds=85)
        obs.ingest_raw_event(
            {
                "domain": "index",
                "channel": "index-price",
                "ticker": "SPX",
                "raw_price": 6900.00,
                "raw_ts": ft_55_2.isoformat(),
                "outer_mode": "live",
                "epoch": 0,
                "received_at": ft_55_2 + timedelta(milliseconds=80),
            }
        )
        obs.flush()
        second_attempt = obs.issue_checkpoint_now("CP_55", issued_at=_dt_et(2026, 12, 15, 15, 55, 2))
        self.assertIsNone(second_attempt)
        obs.close()

        # Half-day (2026-12-24 -> 13:00 ET) and DST (2026-08-31 EDT vs 2026-12-15 EST) + late restart MISSED
        hd = te.session_checkpoints("2026-12-24")
        self.assertTrue(hd["is_early_close"])
        self.assertEqual(hd["checkpoints"]["CP_51"]["label_et"], "12:51 ET")
        self.assertEqual(hd["checkpoints"]["CP_55"]["label_et"], "12:55 ET")
        self.assertEqual(hd["checkpoints"]["CP_61"]["label_et"], "13:01 ET")
        aug = te.session_checkpoints("2026-08-31")
        self.assertEqual(aug["checkpoints"]["CP_51"]["scheduled_utc"], "2026-08-31T19:51:00+00:00")
        dec = te.session_checkpoints("2026-12-15")
        self.assertEqual(dec["checkpoints"]["CP_51"]["scheduled_utc"], "2026-12-15T20:51:00+00:00")

        late_db = self.root / "tail_late.sqlite3"
        late_obs = TailObserverRuntime(
            db_path=late_db,
            session_date_et=sess,
            enable_scheduler=True,
            now_fn=lambda: _dt_et(2026, 12, 15, 15, 51, 10),
            out_dir=None,
        )
        late_obs.close()
        with closing(TailObserverStore(late_db, read_only=True)) as st:
            rows = {
                r["checkpoint_id"]: r["status"]
                for r in st.conn.execute(
                    "SELECT checkpoint_id, status FROM checkpoint_snapshots WHERE session_date_et=?", (sess,)
                ).fetchall()
            }
            self.assertEqual(rows.get("CP_50"), "MISSED")
            self.assertEqual(rows.get("CP_51"), "MISSED")
            self.assertNotIn("CP_55", rows)

    def test_t0_03_quote_validation_zero_rest_and_no_fallback(self):
        sess = "2026-12-15"
        issued = _dt_et(2026, 12, 15, 15, 51, 0, 500000)
        spot_dt = _dt_et(2026, 12, 15, 15, 50, 59, 900000)

        eng_src = Path(te.__file__).read_text(encoding="utf-8") + Path(replay_session.__code__.co_filename).read_text(encoding="utf-8")
        self.assertNotIn("_get_live_option_quote_for_mark", eng_src)
        self.assertNotIn("option-quotes?", eng_src)

        bad_cases = [
            ("outer_snapshot", {"quote_mode": "snapshot", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("missing_mode", {"quote_mode": "", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("unknown_mode", {"quote_mode": "unknown", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("stale_epoch", {"quote_mode": "live", "confirmed": True, "connection_epoch": 0, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("unconfirmed", {"quote_mode": "live", "confirmed": False, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("future_1ms", {"quote_mode": "live", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": (spot_dt + timedelta(milliseconds=1)).isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("age_gt_2s", {"quote_mode": "live", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": (issued - timedelta(seconds=2, milliseconds=1)).isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
            ("crossed_book", {"quote_mode": "live", "confirmed": True, "connection_epoch": 1, "bid": 5.3, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}),
        ]
        good_put = {"quote_mode": "live", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": spot_dt.isoformat(), "received_at_utc": spot_dt.isoformat(), "available_at_utc": spot_dt.isoformat(), "status": "VALID"}

        for label, bad_call in bad_cases:
            with self.subTest(case=label):
                res = te.evaluate_straddle_space(
                    {"SPXW261215C06920000": bad_call, "SPXW261215P06920000": good_put},
                    session_date_et=sess,
                    issued_at=issued,
                    spot=6920.0,
                    spot_ts=spot_dt,
                    active_epoch=1,
                )
                self.assertEqual(res["status"], "UNAVAILABLE")
                self.assertIsNone(res["space"])

        qdb = self.root / "tail_q_nofallback.sqlite3"
        q_now = [spot_dt - timedelta(seconds=5)]
        obs = TailObserverRuntime(db_path=qdb, session_date_et=sess, enable_scheduler=False, now_fn=lambda: q_now[0], out_dir=None)
        self.addCleanup(obs.close)
        obs.ingest_raw_event(
            {
                "domain": "control",
                "event_kind": "sub_ack",
                "epoch": 0,
                "confirmed": ["SPXW261215C06920000", "SPXW261215P06920000"],
                "received_at": q_now[0],
            }
        )
        obs.flush()
        t_v = _dt_et(2026, 12, 15, 15, 50, 59, 500000)
        q_now[0] = t_v + timedelta(milliseconds=15)
        obs.ingest_raw_event(
            {
                "domain": "option_quote",
                "symbol": "SPXW261215C06920000",
                "bid": 5.1,
                "ask": 5.3,
                "raw_ts": t_v.isoformat(),
                "outer_mode": "live",
                "confirmed": True,
                "epoch": 0,
                "received_at": t_v + timedelta(milliseconds=10),
            }
        )
        obs.ingest_raw_event(
            {
                "domain": "option_quote",
                "symbol": "SPXW261215P06920000",
                "bid": 4.9,
                "ask": 5.1,
                "raw_ts": t_v.isoformat(),
                "outer_mode": "live",
                "confirmed": True,
                "epoch": 0,
                "received_at": t_v + timedelta(milliseconds=10),
            }
        )
        obs.flush()
        sp_ok = te.evaluate_straddle_space(
            obs._quote_states,
            session_date_et=sess,
            issued_at=issued,
            spot=6920.0,
            spot_ts=spot_dt,
            active_epoch=0,
        )
        self.assertEqual(sp_ok["status"], "OK")

        # Newer snapshot quote arrives for Call at 15:50:59.950 -> overwrites valid quote, NO fallback!
        t_bad = _dt_et(2026, 12, 15, 15, 50, 59, 950000)
        q_now[0] = t_bad + timedelta(milliseconds=15)
        obs.ingest_raw_event(
            {
                "domain": "option_quote",
                "symbol": "SPXW261215C06920000",
                "bid": 6.0,
                "ask": 6.2,
                "raw_ts": t_bad.isoformat(),
                "outer_mode": "live",
                "inner_mode": "snapshot",
                "confirmed": True,
                "epoch": 0,
                "received_at": t_bad + timedelta(milliseconds=10),
            }
        )
        obs.flush()
        sp_bad = te.evaluate_straddle_space(
            obs._quote_states,
            session_date_et=sess,
            issued_at=issued,
            spot=6920.0,
            spot_ts=spot_dt,
            active_epoch=0,
        )
        self.assertEqual(sp_bad["status"], "UNAVAILABLE")
        self.assertIsNone(sp_bad["space"])

    def test_t0_04_flow_causal_reconstruction_and_cancels(self):
        sess = "2026-12-15"
        t1 = _dt_et(2026, 12, 15, 15, 51, 0)
        t2 = _dt_et(2026, 12, 15, 15, 55, 0)
        events = [
            {"ingest_seq": 1, "available_at_utc": _dt_et(2026, 12, 15, 15, 50, 10).isoformat(), "payload": {"aggregate_id": "nv1", "contract_symbol": "NVDA261218C00150000", "ticker": "SPX", "occurred_at": _dt_et(2026, 12, 15, 15, 50, 9).isoformat(), "premium_usd": 200000, "contracts": 100, "revision": 1}},
            {"ingest_seq": 2, "available_at_utc": _dt_et(2026, 12, 15, 15, 50, 12).isoformat(), "payload": {"aggregate_id": "exp1", "contract_symbol": "SPXW261218C06920000", "ticker": "SPX", "occurred_at": _dt_et(2026, 12, 15, 15, 50, 11).isoformat(), "premium_usd": 150000, "contracts": 50, "revision": 1}},
            {"ingest_seq": 3, "available_at_utc": _dt_et(2026, 12, 15, 15, 50, 20).isoformat(), "payload": {"aggregate_id": "spxw1", "contract_symbol": "SPXW261215P06920000", "ticker": "SPX", "occurred_at": _dt_et(2026, 12, 15, 15, 50, 19).isoformat(), "premium_usd": 100000, "contracts": 80, "revision": 1}},
            {"ingest_seq": 4, "available_at_utc": _dt_et(2026, 12, 15, 15, 52, 0).isoformat(), "payload": {"aggregate_id": "spxw1", "contract_symbol": "SPXW261215P06920000", "ticker": "SPX", "revision_status": "WITHDRAWN", "revision": 2}},
        ]
        f1 = te.reconstruct_flow_as_of(events, session_date_et=sess, cutoff_utc=t1)
        f2 = te.reconstruct_flow_as_of(events, session_date_et=sess, cutoff_utc=t2)
        self.assertEqual(f1["status"], "OK")
        self.assertEqual(f1["put_premium_usd"], 100000.0)
        self.assertEqual(f2["put_premium_usd"], 0.0)

        unattr = events + [
            {"ingest_seq": 5, "available_at_utc": _dt_et(2026, 12, 15, 15, 53, 0).isoformat(), "payload": {"aggregate_id": "unknown-999", "ticker": "SPX", "is_cancelled": True}},
        ]
        f_deg = te.reconstruct_flow_as_of(unattr, session_date_et=sess, cutoff_utc=t2)
        self.assertEqual(f_deg["status"], "DEGRADED")
        self.assertIn("UNATTRIBUTABLE_CANCEL", f_deg["degraded_reasons"])

    def test_straddle_space_and_screenshot_exact_math(self):
        sess = "2026-12-15"
        t0 = _dt_et(2026, 12, 15, 15, 50, 0)
        # Exact screenshot math: 6923.30 / 6923.30 / 6912.15 / 6916.55 -> -6.75, 11.15, 60.54% (61%)
        px_seq = [6923.30, 6918.00, 6912.15, 6916.55]
        ticks = [
            {
                "ingest_seq": idx + 1,
                "symbol": "SPX",
                "price": px,
                "connection_epoch": 1,
                "event_at_utc": (t0 + timedelta(seconds=idx * 10)).isoformat(),
                "received_at_utc": (t0 + timedelta(seconds=idx * 10, milliseconds=50)).isoformat(),
                "available_at_utc": (t0 + timedelta(seconds=idx * 10, milliseconds=60)).isoformat(),
            }
            for idx, px in enumerate(px_seq)
        ]
        m = te.evaluate_minute_window(
            ticks,
            start_utc=t0,
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        obs = m["observed"]
        self.assertEqual(obs["delta_pts"], -6.75)
        self.assertEqual(obs["range_pts"], 11.15)
        self.assertEqual(obs["body_pct"], 60.54)
        self.assertEqual(obs["body_pct_int"], 61)

        # Zero range -> body_ratio = 0.0; empty ticks -> flips is None
        flat_ticks = [{**ticks[0], "price": 6920.0}, {**ticks[1], "price": 6920.0}]
        m_flat = te.evaluate_minute_window(
            flat_ticks,
            start_utc=t0,
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        self.assertEqual(m_flat["observed"]["body_ratio"], 0.0)
        m_empty = te.evaluate_minute_window(
            [],
            start_utc=t0,
            end_utc=_dt_et(2026, 12, 15, 15, 51),
            issued_at=_dt_et(2026, 12, 15, 15, 51, 1),
        )
        self.assertIsNone(m_empty["observed"]["flips"])

        # Distance > 5 pts rejected; tie strike picks lower strike
        issued = _dt_et(2026, 12, 15, 15, 51, 0, 500000)
        q_ts = _dt_et(2026, 12, 15, 15, 50, 59, 900000)
        q_ok = {"quote_mode": "live", "confirmed": True, "connection_epoch": 1, "bid": 5.0, "ask": 5.2, "event_at_utc": q_ts.isoformat(), "received_at_utc": q_ts.isoformat(), "available_at_utc": q_ts.isoformat(), "status": "VALID"}
        sp_far = te.evaluate_straddle_space(
            {"SPXW261215C06925000": q_ok, "SPXW261215P06925000": q_ok},
            session_date_et=sess,
            issued_at=issued,
            spot=6916.55,
            spot_ts=q_ts,
            active_epoch=1,
        )
        self.assertEqual(sp_far["status"], "UNAVAILABLE")
        sp_tie = te.evaluate_straddle_space(
            {
                "SPXW261215C06920000": q_ok,
                "SPXW261215P06920000": q_ok,
                "SPXW261215C06925000": q_ok,
                "SPXW261215P06925000": q_ok,
            },
            session_date_et=sess,
            issued_at=issued,
            spot=6922.50,
            spot_ts=q_ts,
            active_epoch=1,
        )
        self.assertEqual(sp_tie["status"], "OK")
        self.assertEqual(sp_tie["space"]["strike"], 6920.0)
        self.assertEqual(sp_tie["space"]["straddle_width_w"], 10.2)

    def test_fault_isolation_deterministic_replay_future_invariance_and_3card_preview(self):
        sess = "2026-12-15"
        db_path = self.root / "tail_replay.sqlite3"
        out_dir = self.root / "previews"
        rep_now = [_dt_et(2026, 12, 15, 15, 30, 0)]
        obs = TailObserverRuntime(db_path=db_path, session_date_et=sess, enable_scheduler=False, now_fn=lambda: rep_now[0], out_dir=out_dir)

        obs.ingest_raw_event(
            {
                "domain": "control",
                "event_kind": "sub_ack",
                "epoch": 0,
                "confirmed": ["SPXW261215C06920000", "SPXW261215P06920000"],
                "received_at": rep_now[0],
            }
        )
        obs.flush()
        for t in _make_full_minute_ticks(sess, 15, 30, base_px=6925.0)[:5] + _make_full_minute_ticks(sess, 15, 50, base_px=6920.0):
            rx_dt = datetime.fromisoformat(t["received_at_utc"])
            rep_now[0] = rx_dt + timedelta(milliseconds=5)
            obs.ingest_raw_event(
                {
                    "domain": "index",
                    "channel": "index-price",
                    "ticker": "SPX",
                    "raw_price": t["price"],
                    "raw_ts": t["event_at_utc"],
                    "outer_mode": "live",
                    "epoch": 0,
                    "received_at": rx_dt,
                }
            )
            obs.flush()
        qt = _dt_et(2026, 12, 15, 15, 50, 59, 800000)
        rep_now[0] = qt + timedelta(milliseconds=15)
        obs.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215C06920000", "bid": 6.0, "ask": 6.2, "raw_ts": qt.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 0, "received_at": qt + timedelta(milliseconds=10)})
        obs.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215P06920000", "bid": 5.8, "ask": 6.0, "raw_ts": qt.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 0, "received_at": qt + timedelta(milliseconds=10)})
        obs.flush()
        rep_now[0] = _dt_et(2026, 12, 15, 15, 51, 0, 500000)
        live_51 = obs.issue_checkpoint_now("CP_51", issued_at=rep_now[0])
        self.assertIsNotNone(live_51)
        self.assertEqual(live_51["straddle_space"]["status"], "OK")
        self.assertEqual(live_51["straddle_space"]["space"]["straddle_width_w"], 12.0)

        # Simulate SQLite write lock contention -> MUST NOT crash!
        locker = sqlite3.connect(str(db_path), timeout=0.05)
        try:
            locker.execute("BEGIN IMMEDIATE")
            obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6910.0, "raw_ts": _dt_et(2026, 12, 15, 15, 55, 0, 200000).isoformat(), "outer_mode": "live", "epoch": 0, "received_at": _dt_et(2026, 12, 15, 15, 55, 0, 300000)})
            time.sleep(0.15)
        finally:
            locker.rollback()
            locker.close()

        # Disconnect + ticker switch -> resets active window & increments epoch cleanly
        obs.ingest_raw_event({"domain": "control", "event_kind": "ticker_switch", "active_ticker": "QQQ", "session_date_et": sess, "market_epoch": 1, "flow_epoch": 1, "received_at": _dt_et(2026, 12, 15, 15, 56, 0)})
        obs.close()

        rep1 = replay_session(sess, db_path=db_path, out_dir=out_dir)
        rep2 = replay_session(sess, db_path=db_path, out_dir=out_dir)
        self.assertEqual(rep1["live_match"]["CP_51"]["digest_match"], True)
        self.assertEqual(rep1["live_match_all"], False)  # only 1/8 live checkpoints frozen
        self.assertEqual(rep1["live_match_summary"]["missing_live_count"], 7)
        self.assertEqual(
            [c["input_digest_sha256"] for c in rep1["report"]["checkpoints"]],
            [c["input_digest_sha256"] for c in rep2["report"]["checkpoints"]],
        )
        cp51_digest_before = next(c["input_digest_sha256"] for c in rep1["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")

        # Inject future perturbation AFTER CP_51 issued_at -> CP_51 digest MUST remain bit-for-bit identical!
        with closing(TailObserverStore(db_path)) as st:
            with st.conn:
                st.conn.execute(
                    "INSERT INTO index_ticks (ingest_seq, run_id, session_date_et, symbol, price, source, quote_mode, connection_epoch, event_at_utc, received_at_utc, available_at_utc, supplier_visible_at_utc, quality_flag) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        99999,
                        "future-inject",
                        sess,
                        "SPX",
                        6800.0,
                        "nightwatch_ws.index_price",
                        "live",
                        0,
                        _dt_et(2026, 12, 15, 15, 54, 10).isoformat(),
                        _dt_et(2026, 12, 15, 15, 54, 10, 50000).isoformat(),
                        _dt_et(2026, 12, 15, 15, 54, 10, 60000).isoformat(),
                        None,
                        "OK",
                    ),
                )
        rep_after = replay_session(sess, db_path=db_path, out_dir=out_dir)
        cp51_digest_after = next(c["input_digest_sha256"] for c in rep_after["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")
        self.assertEqual(cp51_digest_before, cp51_digest_after)

        p3 = Path(rep1["bundle"]["preview_3cards_md"])
        self.assertTrue(p3.is_file())
        md_txt = p3.read_text(encoding="utf-8")
        self.assertIn("SPX 尾盘观察｜15:51 ET", md_txt)
        self.assertIn("SPX 尾盘观察｜15:55 ET", md_txt)
        self.assertIn("SPX 尾盘观察｜16:01 ET", md_txt)
        self.assertIn("Stage A 仅作研究采样与质量观测", md_txt)

    def test_t2_02_legacy_archive_indexed_prefix_diagnostic(self):
        sess = "2026-12-15"
        rdir = self.root / "research"
        with closing(ResearchArchive(rdir)) as arch:
            with arch.conn:
                arch.conn.execute(
                    "INSERT INTO archive_gaps (gap_id, session_date_et, dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    ("g1", sess, "pulse_index_tick", "SPX", "QUEUE_DROP", _dt_et(2026, 12, 15, 15, 50).isoformat(), _dt_et(2026, 12, 15, 15, 55).isoformat(), "OPEN", "lost_count=424 queue full", _dt_et(2026, 12, 15, 15, 55).isoformat(), _dt_et(2026, 12, 15, 15, 55).isoformat()),
                )

        desk_db = self.root / "desk.sqlite3"
        with closing(sqlite3.connect(str(desk_db))) as dconn:
            # Verify actual production schema column `start_sec`
            dconn.execute("CREATE TABLE spx_ws_minutes (start_sec INTEGER PRIMARY KEY, open REAL, high REAL, low REAL, close REAL, seconds_seen INTEGER, max_delay_ms REAL, recorded_at REAL)")
            dconn.execute("CREATE TABLE bars_1m_v2 (ticker TEXT, session_date_et TEXT, start_sec INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL)")
            t_50 = int(_dt_et(2026, 12, 15, 15, 50).timestamp())
            dconn.execute("INSERT INTO spx_ws_minutes VALUES (?, 6917.92, 6919.52, 6914.32, 6917.34, 15, 3356.0, ?)", (t_50, t_50 + 62.775))
            dconn.commit()

        diag = diagnose_legacy_archive(sess, research_dir=rdir, desk_db=desk_db)
        self.assertEqual(diag["verification"], "UNVERIFIED_DIAGNOSTIC_ONLY")
        self.assertEqual(diag["archive_gaps"]["pulse_index_tick"]["reported_lost_count"], 424)
        self.assertEqual(diag["spx_ws_minutes"]["rows"], 1)
        self.assertEqual(diag["spx_ws_minutes"]["seconds_seen_total"], 15)
        self.assertEqual(diag["spx_ws_minutes"]["delay_gt_2000ms_rows"], 1)
        for k, qp in diag["query_plans"].items():
            self.assertNotIn("SCAN records", qp, msg=f"non-indexed scan in {k}: {qp}")
            self.assertIn("USING", qp)

    def test_pulse_desk_tail_observe_default_off_and_no_stream_guard(self):
        svc = desk.PulseDeskService(db_path=self.root / "pulse_default.sqlite3", now_fn=lambda: _dt_et(2026, 12, 15, 15, 50, 0))
        self.addCleanup(svc.store.close)
        self.assertIsNone(svc.tail_observer)
        # Constructor defaults bind at import, so patching DEFAULT_DB_PATH alone
        # could still open the user's Pulse database during this CLI guard test.
        service_type = desk.PulseDeskService
        self.enterContext(patch.object(desk, "PulseDeskService", side_effect=lambda **kw:
                                      service_type(db_path=self.root / "pulse_cli.sqlite3", **kw)))

        # CLI main() with --no-stream (and even --tail-observe) MUST leave tail_observer unstarted,
        # and default invocation MUST have --tail-observe OFF.
        class _DummyServer:
            def __init__(self, *args, **kwargs):
                pass
            def serve_forever(self):
                return None
            def shutdown(self):
                return None
            def server_close(self):
                return None

        created_runtimes: list = []
        with patch("spx_pulse_desk.DEFAULT_DB_PATH", self.root / "pulse_cli.sqlite3"), \
             patch("spx_pulse_desk.ThreadingHTTPServer", _DummyServer), \
             patch("tail_observer.TailObserverRuntime", side_effect=lambda *a, **k: created_runtimes.append((a, k))), \
             patch("sys.argv", ["spx_pulse_desk.py", "--no-stream", "--no-research-archive", "--tail-observe", "--port", "0"]):
            rc = desk.main()
        self.assertEqual(rc, 0)
        self.assertEqual(created_runtimes, [])

        with patch("spx_pulse_desk.DEFAULT_DB_PATH", self.root / "pulse_cli.sqlite3"), \
             patch("spx_pulse_desk.ThreadingHTTPServer", _DummyServer), \
             patch("tail_observer.TailObserverRuntime", side_effect=lambda *a, **k: created_runtimes.append((a, k))), \
             patch("sys.argv", ["spx_pulse_desk.py", "--demo", "--no-stream", "--no-research-archive", "--tail-observe", "--port", "0"]):
            rc_demo = desk.main()
        self.assertEqual(rc_demo, 0)
        self.assertEqual(created_runtimes, [])

    # --- Formal regression tests for Codex R1 review findings (SA0-01 .. SA2-02) ---

    def test_sa0_01_hard_issue_window_cp50_strict_lt_and_cp55_qualified_wait(self):
        sess = "2026-12-15"
        t_50 = _dt_et(2026, 12, 15, 15, 50, 0)
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)

        # 1) CP_50: 15:49:59 tick (price 7777) arriving at 15:50:00.200 MUST NOT enter m49 even if CP_50 issued at 15:50:00.500!
        r49 = _make_full_minute_ticks(sess, 15, 49, base_px=6910.0)
        r49[-1].update(
            received_at_utc=(t_50 + timedelta(milliseconds=200)).isoformat(),
            available_at_utc=(t_50 + timedelta(milliseconds=200)).isoformat(),
            price=7777.0,
        )
        cp50 = te.evaluate_checkpoint(
            session_date_et=sess, checkpoint_id="CP_50", mode="live",
            issued_at=t_50 + timedelta(milliseconds=500), index_ticks=r49, quote_states={}, flow_events=[],
        )
        self.assertNotEqual(cp50["minutes"]["m49"]["observed"]["sample_close"], 7777.0)
        self.assertEqual(cp50["data_cutoff_utc"], t_50.isoformat())
        self.assertEqual(cp50["frozen_at_utc"], (t_50 + timedelta(milliseconds=500)).isoformat())

        # 2) Hard [T, T+3s) issuance gate: exact T+3s or T+4s forces MISSED (never backfills STAGE_A_OBSERVED)
        r50 = _make_full_minute_ticks(sess, 15, 50, base_px=6920.0)
        for delta_s in (3.0, 4.0):
            cp_late = te.evaluate_checkpoint(
                session_date_et=sess, checkpoint_id="CP_51", mode="live",
                issued_at=t_51 + timedelta(seconds=delta_s), index_ticks=r50, quote_states={}, flow_events=[],
            )
            self.assertEqual(cp_late["status"], "MISSED")
            self.assertEqual(cp_late["verdict"], "MISSED")

        # 3) CP_55 scheduler waits past +2.7s for qualified first tick at +2.8s (while rejecting slow >2s delay tick)
        dbp = self.root / "sa0_01_cp55.sqlite3"
        t_55 = _dt_et(2026, 12, 15, 15, 55, 0)
        clock = [t_55 - timedelta(seconds=2)]
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        self.addCleanup(obs.close)
        for tk in _make_full_minute_ticks(sess, 15, 54, base_px=6915.0):
            rx = datetime.fromisoformat(tk["received_at_utc"])
            clock[0] = rx + timedelta(milliseconds=5)
            obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": tk["price"], "raw_ts": tk["event_at_utc"], "epoch": 0, "received_at": rx})
        # Bad delay tick at +0.2s (source 15:55:00 -> delay 2.5s > 2s) MUST NOT satisfy first_tick_55 (nor taint m54)
        clock[0] = t_55 + timedelta(milliseconds=2550)
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6999.0, "raw_ts": t_55.isoformat(), "epoch": 0, "received_at": t_55 + timedelta(milliseconds=2500)})
        # Qualified tick at +2.8s (source +2.75s, rx +2.80s)
        ev_28 = t_55 + timedelta(milliseconds=2750)
        rx_28 = t_55 + timedelta(milliseconds=2800)
        clock[0] = t_55 + timedelta(milliseconds=2820)
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6916.25, "raw_ts": ev_28.isoformat(), "epoch": 0, "received_at": rx_28})
        obs.flush()
        clock[0] = t_55 + timedelta(milliseconds=2900)
        snap55 = obs.issue_checkpoint_now("CP_55", issued_at=clock[0])
        self.assertIsNotNone(snap55)
        self.assertEqual(snap55["status"], "STAGE_A_OBSERVED")
        self.assertEqual(snap55["extra_obs"]["first_tick_55"]["price"], 6916.25)

        # 4) Simulated lock wait pushing effective issuance past T+3s marks MISSED
        clock[0] = _dt_et(2026, 12, 15, 15, 56, 3, 100000)
        snap56_late = obs.issue_checkpoint_now("CP_56", issued_at=clock[0])
        self.assertIsNotNone(snap56_late)
        self.assertEqual(snap56_late["status"], "MISSED")

    def test_sa0_02_point_gap_boundary_sourceless_drop_and_cp61_gap_invalidation(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        rows = _make_full_minute_ticks(sess, 15, 50)
        # Zero-length gap at exact 15:50:00.000 MUST downgrade m50 to UNAVAILABLE
        pt_gap = {"domain": "index", "gap_kind": "QUEUE_DROP", "window_start_utc": rows[0]["event_at_utc"], "window_end_utc": rows[0]["event_at_utc"], "available_at_utc": rows[0]["event_at_utc"]}
        cp51 = te.evaluate_checkpoint(session_date_et=sess, checkpoint_id="CP_51", mode="live", issued_at=t_51, index_ticks=rows, quote_states={}, flow_events=[], gaps=[pt_gap])
        self.assertEqual(cp51["minutes"]["m50"]["quality_class"], "UNAVAILABLE")

        # Sourceless packet drop uses conservative [rx - 60s, rx] and degrades overlapping minute
        dbp = self.root / "sa0_02_drop.sqlite3"
        t_drop = _dt_et(2026, 12, 15, 15, 50, 45)
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: t_drop, out_dir=None)
        obs._record_drop("index", 1, t_drop, {"domain": "index", "ticker": "SPX"})
        g_list = obs._gaps
        obs.close()
        self.assertEqual(len(g_list), 1)
        self.assertEqual(g_list[0]["source_ts_unknown"], 1)
        cp_sless = te.evaluate_checkpoint(session_date_et=sess, checkpoint_id="CP_51", mode="live", issued_at=t_51, index_ticks=rows, quote_states={}, flow_events=[], gaps=g_list)
        self.assertEqual(cp_sless["minutes"]["m50"]["quality_class"], "UNAVAILABLE")

        # CP_61 with gap at 15:59:58 MUST mark UNVERIFIED_RAW_TAIL_SPX and status UNAVAILABLE (never STAGE_A_OBSERVED)
        r59 = _make_full_minute_ticks(sess, 15, 59, base_px=6918.0)
        t_61 = _dt_et(2026, 12, 15, 16, 1, 0)
        gap_59 = {"domain": "index", "gap_kind": "QUEUE_DROP", "window_start_utc": r59[-2]["event_at_utc"], "window_end_utc": r59[-2]["event_at_utc"], "available_at_utc": r59[-2]["event_at_utc"]}
        cp61 = te.evaluate_checkpoint(session_date_et=sess, checkpoint_id="CP_61", mode="live", issued_at=t_61, index_ticks=r59, quote_states={}, flow_events=[], gaps=[gap_59])
        self.assertEqual(cp61["status"], "UNAVAILABLE")
        self.assertFalse(cp61["extra_obs"]["last_visible_spx"]["verified"])
        self.assertEqual(cp61["extra_obs"]["last_visible_spx"]["label"], "UNVERIFIED_RAW_TAIL_SPX")
        self.assertIsNone(cp61["extra_obs"]["last_visible_spx"]["price"])

    def test_sa0_03_ws_dispatch_preserves_flow_revisions_trade_id_and_idless_cancel(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=5)]
        dbp = self.root / "sa0_03_flow.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        self.addCleanup(obs.close)
        mgr = NightwatchStreamManager(
            api_key="dummy", session_date_et=sess,
            on_index_price=lambda *a: None, on_option_quote=lambda *a: None, on_flow_trade=lambda *a: None, on_status=lambda *a: None,
            initial_spot=6920.0, on_tail_event=obs.ingest_raw_event,
        )
        # Send revision_seq=2 ($200) THEN stale revision_seq=1 ($100) through real WS _dispatch_message!
        for rev in (2, 1):
            rx = t_51 - timedelta(seconds=4 - (2 - rev))
            clock[0] = rx + timedelta(milliseconds=2)
            payload = {"aggregate_id": "abc", "revision_seq": rev, "occurred_at": rx.isoformat(), "contracts": 2, "contract_symbol": "SPXW261215P06920000", "premium_usd": 100.0 * rev}
            mgr._dispatch_message("flow", {"channel": "flow", "data": [payload]}, received_at=rx)
        # Also send trade_id order then ID-less cancel through real WS dispatch -> must mark DEGRADED (UNATTRIBUTABLE_CANCEL)
        clock[0] = t_51 - timedelta(seconds=1)
        mgr._dispatch_message("flow", {"channel": "flow", "data": [{"trade_id": "tid-1", "revisionSeq": 1, "occurred_at": clock[0].isoformat(), "size": 3, "contract_symbol": "SPXW261215C06920000", "premium_usd": 500.0}]}, received_at=clock[0])
        mgr._dispatch_message("flow", {"channel": "flow", "data": [{"isBusted": True, "ticker": "SPX"}]}, received_at=clock[0])
        obs.flush()
        clock[0] = t_51
        snap = obs.issue_checkpoint_now("CP_51", issued_at=t_51)
        self.assertEqual(snap["flow_health"]["put_premium_usd"], 200.0)
        self.assertEqual(snap["flow_health"]["call_premium_usd"], 500.0)
        self.assertEqual(snap["flow_health"]["status"], "DEGRADED")
        self.assertIn("UNATTRIBUTABLE_CANCEL", snap["flow_health"]["degraded_reasons"])

    def test_sa0_04_high_volume_20001_flow_parity_and_window_bounds(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=5)]
        dbp = self.root / "sa0_04_20k.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, batch_size=500, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        for n in range(20001):
            ev_t = t_51 - timedelta(seconds=4)
            clock[0] = ev_t + timedelta(milliseconds=1)
            obs.ingest_raw_event({"domain": "flow", "epoch": 0, "aggregate_id": str(n), "revision": 1, "occurred_at": ev_t.isoformat(), "contracts": 2, "contract_symbol": "SPXW261215P06920000", "premium_usd": 100.0, "received_at": ev_t})
            if n % 500 == 499:
                obs.flush()
        # Out-of-window morning flow (10:00 ET) MUST be rejected by tail-window reducer
        morn_dt = _dt_et(2026, 12, 15, 10, 0, 0)
        obs.ingest_raw_event({"domain": "flow", "epoch": 0, "aggregate_id": "morn-1", "revision": 1, "occurred_at": morn_dt.isoformat(), "contracts": 2, "contract_symbol": "SPXW261215P06920000", "premium_usd": 99999.0, "received_at": t_51 - timedelta(seconds=2)})
        obs.flush()
        clock[0] = t_51
        live51 = obs.issue_checkpoint_now("CP_51", issued_at=t_51)
        acc = obs.accounting_snapshot()
        obs.close()

        self.assertEqual(acc["flow"]["received"], 20002)
        self.assertEqual(acc["flow"]["dropped"], 0)
        self.assertEqual(acc["flow"]["persisted"], 20001)
        self.assertEqual(acc["flow"]["rejected"], 1)
        self.assertEqual(live51["flow_health"]["active_orders_count"], 20001)
        self.assertEqual(live51["flow_health"]["status"], "OK")

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        cp51_rep = next(c for c in rep["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")
        self.assertEqual(cp51_rep["flow_health"]["active_orders_count"], 20001)

    def test_sa0_05_rejected_input_watermark_parity_and_post_freeze_quote_isolation(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=2)]
        dbp = self.root / "sa0_05_wm.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": clock[0].isoformat(), "outer_mode": "live", "epoch": 0, "received_at": clock[0]})
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": -1.0, "raw_ts": clock[0].isoformat(), "outer_mode": "live", "epoch": 0, "received_at": clock[0]})
        obs.flush()
        clock[0] = t_51
        live51 = obs.issue_checkpoint_now("CP_51", issued_at=t_51)
        # Send post-freeze quote AFTER freeze timestamp; must not invalidate replay of CP_51
        clock[0] = t_51 + timedelta(milliseconds=400)
        obs.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215C06920000", "bid": 1.0, "ask": 1.1, "raw_ts": clock[0].isoformat(), "outer_mode": "snapshot", "confirmed": True, "epoch": 0, "received_at": clock[0]})
        obs.close()

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        cp51_rep = next(c for c in rep["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")
        self.assertEqual(live51["persisted_watermarks"], cp51_rep["persisted_watermarks"])
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        self.assertEqual(live51["consumed_audit"]["index"], 2)

    def test_sa0_06_write_lock_isolation_unclosed_unknown_and_partial_live_match(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=2)]
        dbp = self.root / "sa0_06_lock.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, busy_timeout_ms=25, now_fn=lambda: clock[0], out_dir=None)
        locker = sqlite3.connect(str(dbp), timeout=0.05)
        try:
            locker.execute("BEGIN IMMEDIATE")
            obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": clock[0].isoformat(), "outer_mode": "live", "epoch": 0, "received_at": clock[0]})
            obs.flush(timeout_sec=0.35)
        finally:
            locker.rollback()
            locker.close()

        clock[0] = t_51
        # Next flush retries unpersisted DB_WRITE_FAILED gap cleanly! Uncommitted tick MUST NOT be present in live51!
        obs.flush()
        live51 = obs.issue_checkpoint_now("CP_51", issued_at=t_51)
        self.assertEqual(live51["minutes"]["m50"]["observed"]["tick_count"], 0)
        # Simulate abrupt crash / unclosed DB run without close() -> accounting_status MUST be UNKNOWN, NOT PASS
        obs._stop.set()
        obs._wake_worker.set()
        obs._worker_thread.join(timeout=2.0)
        obs.store.close()
        rep_unclosed = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertEqual(rep_unclosed["accounting_status"], "UNKNOWN")
        self.assertIn("UNKNOWN", rep_unclosed["report_md"])
        self.assertNotIn("| `index` | 1 |", rep_unclosed["report_md"])
        self.assertGreaterEqual(rep_unclosed["gaps_count"], 1)
        self.assertTrue(rep_unclosed["live_match"]["CP_51"]["digest_match"])
        self.assertFalse(rep_unclosed["live_match_all"])
        self.assertEqual(rep_unclosed["live_match_summary"]["missing_live_count"], 7)
        cp50_rep = next(c for c in rep_unclosed["report"]["checkpoints"] if c["checkpoint_id"] == "CP_50")
        self.assertEqual(cp50_rep["replay_origin"], "RECONSTRUCTED_NO_LIVE_SNAPSHOT")

    def test_sa1_01_unsubscribe_tombstone_pre_ack_and_mode_conflict_rejection(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=10)]
        dbp = self.root / "sa1_01_sub.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        mgr = NightwatchStreamManager(
            api_key="dummy", session_date_et=sess,
            on_index_price=lambda *a: None, on_option_quote=lambda *a: None, on_flow_trade=lambda *a: None, on_status=lambda *a: None,
            initial_spot=6920.0, on_tail_event=obs.ingest_raw_event,
        )
        # Pre-ACK quote MUST stay unconfirmed even if sub_ack arrives right afterward
        rx0 = clock[0]
        mgr._dispatch_message("option-quotes", {"channel": "option-quotes", "mode": "live", "data": [{"contract_symbol": "SPXW261215P06920000", "bid_usd": 5.0, "ask_usd": 5.1, "quoted_at": rx0.isoformat()}]}, received_at=rx0)
        mgr._subscribed_contracts = ["SPXW261215P06920000", "SPXW261215C06920000"]
        mgr._pending["s1"] = ("subscribe", ["SPXW261215P06920000"])
        mgr._dispatch_message("market", {"type": "subscribed", "id": "s1", "contracts": ["SPXW261215P06920000"]}, received_at=rx0)
        obs.flush()
        # Mode conflict outer quote_mode='snapshot' with outer mode='live' MUST reject
        rx1 = t_51 - timedelta(seconds=2)
        clock[0] = rx1 + timedelta(milliseconds=5)
        mgr._dispatch_message("option-quotes", {"channel": "option-quotes", "mode": "live", "quote_mode": "snapshot", "data": [{"contract_symbol": "SPXW261215P06920000", "bid_usd": 5.0, "ask_usd": 5.1, "quoted_at": rx1.isoformat()}]}, received_at=rx1)
        obs.flush()
        # Valid confirmed quote, then unsubscribed -> MUST immediately tombstone valid_contracts_count=0!
        rx2 = t_51 - timedelta(seconds=1)
        clock[0] = rx2 + timedelta(milliseconds=5)
        mgr._dispatch_message("option-quotes", {"channel": "option-quotes", "mode": "live", "data": [{"contract_symbol": "SPXW261215P06920000", "bid_usd": 5.0, "ask_usd": 5.1, "quoted_at": rx2.isoformat()}]}, received_at=rx2)
        mgr._pending["u1"] = ("unsubscribe", ["SPXW261215P06920000"])
        mgr._dispatch_message("market", {"type": "unsubscribed", "id": "u1", "contracts": ["SPXW261215P06920000"]}, received_at=rx2)
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": rx2.isoformat(), "epoch": 0, "received_at": rx2})
        obs.flush()
        clock[0] = t_51
        snap = obs.issue_checkpoint_now("CP_51", issued_at=t_51)
        obs.close()

        self.assertEqual(snap["straddle_space"]["valid_contracts_count"], 0)
        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])

    def test_sa1_02_nearest_strike_never_skips_incomplete_pair(self):
        sess = "2026-12-15"
        t = _dt_et(2026, 12, 15, 15, 51, 0)
        z = t.isoformat()
        quotes = {
            s: {"bid": 1.0, "ask": 1.1, "quote_mode": "live", "confirmed": True, "status": "VALID", "connection_epoch": 1, "event_at_utc": z, "received_at_utc": z, "available_at_utc": z}
            for s in ("SPXW261215C06920000", "SPXW261215C06925000", "SPXW261215P06925000")
        }
        sp = te.evaluate_straddle_space(quotes, session_date_et=sess, issued_at=t, spot=6920.0, spot_ts=t, active_epoch=1)
        self.assertEqual(sp["status"], "UNAVAILABLE")
        self.assertIsNone(sp["space"])
        self.assertIn("6920", sp["reason"])

    def test_sa1_03_demo_historical_pause_preserves_ws_epoch_and_date_rollover(self):
        sess1 = "2026-12-15"
        sess2 = "2026-12-16"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=5)]
        dbp = self.root / "sa1_03_ctx.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess1, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        self.addCleanup(obs.close)
        obs.on_context_change(mode="DEMO", ticker="SPX", session_date_et="2026-12-11")
        obs.flush()
        self.assertEqual(obs.session_date_et, sess1)  # DEMO never overwrites live sampling date!
        self.assertEqual(obs._market_epoch, 0)  # WS epoch untouched!
        obs.on_context_change(mode="LIVE", ticker="SPX", session_date_et=sess1)
        obs.flush()
        self.assertEqual(obs._market_epoch, 0)
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": clock[0].isoformat(), "epoch": 0, "received_at": clock[0]})
        obs.flush()
        self.assertEqual(obs.accounting_snapshot()["index"]["persisted"], 1)

        # True LIVE rollover to next trading day starts new run_id cleanly
        old_run_id = obs.run_id
        clock[0] = _dt_et(2026, 12, 16, 15, 50, 0)
        obs.on_context_change(mode="LIVE", ticker="SPX", session_date_et=sess2)
        obs.flush()
        self.assertEqual(obs.session_date_et, sess2)
        self.assertNotEqual(obs.run_id, old_run_id)

    def test_sa1_04_overflow_quote_isolated_worker_remains_alive_for_index(self):
        sess = "2026-12-15"
        t_51 = _dt_et(2026, 12, 15, 15, 51, 0)
        clock = [t_51 - timedelta(seconds=2)]
        dbp = self.root / "sa1_04_overflow.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        obs.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215P06920000", "raw_ts": clock[0].isoformat(), "received_at": clock[0], "bid": 1.0, "ask": 1.1, "bid_size": 1e30, "confirmed": True, "inner_mode": "live", "epoch": 0})
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": clock[0].isoformat(), "epoch": 0, "received_at": clock[0]})
        obs.flush()
        alive = obs._worker_thread.is_alive()
        acc = obs.accounting_snapshot()
        obs.close()
        self.assertTrue(alive)
        self.assertEqual(acc["index"]["persisted"], 1)
        with closing(TailObserverStore(dbp, read_only=True)) as st:
            qrow = st.conn.execute("SELECT status, reject_reason, bid_size FROM quote_snapshots").fetchone()
            self.assertEqual(qrow["status"], "REJECTED")
            self.assertEqual(qrow["reject_reason"], "INVALID_SIZE_RANGE")
            self.assertIsNone(qrow["bid_size"])

    def test_sa1_05_legacy_occ_option_quote_discovery_and_incomplete_shards(self):
        sess = "2026-12-15"
        rdir = self.root / "research_sa105"
        with closing(ResearchArchive(rdir)) as arch:
            with arch.conn:
                arch.conn.execute(
                    "INSERT INTO archive_gaps (gap_id, session_date_et, dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    ("g-occ", sess, "ws_option_quote", "SPXW261215P06915000", "QUEUE_DROP", _dt_et(2026, 12, 15, 15, 50).isoformat(), _dt_et(2026, 12, 15, 15, 51).isoformat(), "OPEN", "lost_count=509 queue full", _dt_et(2026, 12, 15, 15, 51).isoformat(), _dt_et(2026, 12, 15, 15, 51).isoformat()),
                )
                arch.conn.execute(
                    "INSERT INTO shards (shard_id, dataset, session_date_et, ticker, rel_path, state, record_count, min_event_at_utc, max_event_at_utc, created_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    ("sh-incomp", "ws_option_quote", sess, "SPXW261215P06915000", "fake.jsonl", "OPEN_WRITING", 12, _dt_et(2026, 12, 15, 15, 50).isoformat(), _dt_et(2026, 12, 15, 15, 51).isoformat(), _dt_et(2026, 12, 15, 15, 51).isoformat()),
                )
        diag = diagnose_legacy_archive(sess, research_dir=rdir, desk_db=self.root / "missing.sqlite3")
        self.assertEqual(diag["archive_gaps"]["ws_option_quote"]["reported_lost_count"], 509)
        self.assertEqual(diag["legacy_records"]["ws_option_quote"]["incomplete_shards_in_tail_window"], 1)
        self.assertEqual(diag["legacy_records"]["ws_option_quote"]["completed_shards_in_tail_window"], 0)
        for k, qp in diag["query_plans"].items():
            self.assertNotIn("SCAN ", qp, msg=f"table scan in {k}: {qp}")

    def test_sa1_06_tail_gating_coalesced_drops_wal_cap_and_gap_recovery(self):
        sess = "2026-12-15"
        morn = _dt_et(2026, 12, 15, 10, 0, 0)
        clock = [morn]
        dbp = self.root / "sa1_06_gate.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, restrict_to_tail_window=True, now_fn=lambda: clock[0], out_dir=None)
        # Morning flow/index skipped cleanly while control stays active!
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6900.0, "raw_ts": morn.isoformat(), "epoch": 0, "received_at": morn})
        obs.ingest_raw_event({"domain": "control", "event_kind": "sub_ack", "epoch": 0, "confirmed": ["SPXW261215C06920000", "SPXW261215P06920000"], "received_at": morn})
        obs.flush()
        self.assertEqual(obs._outside_window_skipped["index"], 1)
        self.assertEqual(obs.accounting_snapshot()["control"]["persisted"], 1)

        # Drop coalescing inside same minute produces 1 row with lost_count=10
        t_50 = _dt_et(2026, 12, 15, 15, 50, 10)
        clock[0] = t_50
        for s in range(10):
            obs._record_drop("option_quote", 500 + s, t_50, {"domain": "option_quote", "raw_ts": t_50.isoformat()})
        obs.flush()
        self.assertEqual(len(obs._gaps), 1)
        self.assertEqual(obs._gaps[0]["lost_count"], 10)
        # Recovery: valid quotes arriving AFTER the drop gap restore straddle_space!
        qt = t_50 + timedelta(seconds=10)
        clock[0] = qt + timedelta(milliseconds=10)
        for sym in ("SPXW261215C06920000", "SPXW261215P06920000"):
            obs.ingest_raw_event({"domain": "option_quote", "symbol": sym, "bid": 5.0, "ask": 5.2, "raw_ts": qt.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 0, "received_at": qt})
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": qt.isoformat(), "epoch": 0, "received_at": qt})
        obs.flush()
        t_rec_check = qt + timedelta(milliseconds=200)
        sp_ok = te.evaluate_straddle_space(obs._quote_states, session_date_et=sess, issued_at=t_rec_check, spot=6920.0, spot_ts=qt, active_epoch=0, quote_domain_degraded=False)
        self.assertEqual(sp_ok["status"], "OK")
        obs.close()

        # Tiny max_db_mb trips STORAGE_LIMIT_EXCEEDED cleanly
        dbp_cap = self.root / "sa1_06_cap.sqlite3"
        t_cap = _dt_et(2026, 12, 15, 15, 50, 0)
        obs_cap = TailObserverRuntime(db_path=dbp_cap, session_date_et=sess, enable_scheduler=False, max_db_mb=0.001, batch_size=1, now_fn=lambda: t_cap, out_dir=None)
        obs_cap.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": t_cap.isoformat(), "epoch": 0, "received_at": t_cap})
        obs_cap.flush()
        self.assertTrue(obs_cap._storage_degraded)
        self.assertTrue(any(g["gap_kind"] == "STORAGE_LIMIT_EXCEEDED" for g in obs_cap._gaps))
        obs_cap.close()

    def test_sa2_01_latency_histogram_multi_run_merge_and_cp55_split_delays(self):
        t1 = LatencyTracker(run_id="run-early", sample_cap=16)
        t1.record("index_src_to_rx_ms", 1800.0, at_utc=_dt_et(2026, 12, 15, 15, 30, 0))
        for _ in range(30):
            t1.record("index_src_to_rx_ms", 12.0, at_utc=_dt_et(2026, 12, 15, 15, 31, 0))
        t2 = LatencyTracker(run_id="run-late", sample_cap=16)
        t2.record("index_src_to_rx_ms", 25.0, at_utc=_dt_et(2026, 12, 15, 15, 55, 0))
        merged = merge_latency_summaries([t1.summarize(), t2.summarize()])
        st = merged["index_src_to_rx_ms"]
        self.assertEqual(st["total_count"], 32)
        self.assertEqual(st["max"], 1800.0)
        self.assertEqual(st["run_ids"], ["run-early", "run-late"])

        # CP_55 keeps src_to_rx_ms separate from rx_to_avail_ms
        t_55 = _dt_et(2026, 12, 15, 15, 55, 0)
        ft, err = te._find_first_tick_in_window(
            [{
                "ingest_seq": 1, "price": 6920.0, "connection_epoch": 0,
                "event_at_utc": (t_55 + timedelta(milliseconds=100)).isoformat(),
                "received_at_utc": (t_55 + timedelta(milliseconds=250)).isoformat(),
                "available_at_utc": (t_55 + timedelta(milliseconds=650)).isoformat(),
            }],
            win_start_utc=t_55, win_end_utc=t_55 + timedelta(seconds=3), issued_at=t_55 + timedelta(seconds=1),
        )
        self.assertIsNone(err)
        self.assertEqual(ft["src_to_rx_ms"], 150.0)
        self.assertEqual(ft["rx_to_avail_ms"], 400.0)
        self.assertEqual(ft["delay_ms"], 150.0)

    def test_sa2_02_production_load_ab_no_per_msg_flush_concurrent_issue_and_lock(self):
        sess = "2026-12-15"
        t_50 = _dt_et(2026, 12, 15, 15, 50, 0)
        clock = [t_50]
        dbp = self.root / "sa2_02_prodload.sqlite3"
        obs = TailObserverRuntime(
            db_path=dbp, session_date_et=sess, batch_size=32, flush_interval_sec=0.05,
            enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None,
        )
        cb_a, cb_b = {"idx": 0, "q": 0, "fl": 0}, {"idx": 0, "q": 0, "fl": 0}
        mgr_a = NightwatchStreamManager(
            api_key="dummy", session_date_et=sess,
            on_index_price=lambda *a: cb_a.__setitem__("idx", cb_a["idx"] + 1),
            on_option_quote=lambda *a: cb_a.__setitem__("q", cb_a["q"] + 1),
            on_flow_trade=lambda *a: cb_a.__setitem__("fl", cb_a["fl"] + 1),
            on_status=lambda *a: None, active_ticker="SPX", initial_spot=6920.0,
        )
        mgr_b = NightwatchStreamManager(
            api_key="dummy", session_date_et=sess,
            on_index_price=lambda *a: cb_b.__setitem__("idx", cb_b["idx"] + 1),
            on_option_quote=lambda *a: cb_b.__setitem__("q", cb_b["q"] + 1),
            on_flow_trade=lambda *a: cb_b.__setitem__("fl", cb_b["fl"] + 1),
            on_status=lambda *a: None, active_ticker="SPX", initial_spot=6920.0,
            on_tail_event=obs.ingest_raw_event,
        )
        mgr_a._market_ws = _FakeWsClient()
        mgr_b._market_ws = _FakeWsClient()
        mgr_a._subscribed_contracts = ["SPXW261215C06920000", "SPXW261215P06920000"]
        mgr_b._subscribed_contracts = ["SPXW261215C06920000", "SPXW261215P06920000"]
        mgr_a._pending["p1"] = ("subscribe", ["SPXW261215C06920000", "SPXW261215P06920000"])
        mgr_b._pending["p1"] = ("subscribe", ["SPXW261215C06920000", "SPXW261215P06920000"])

        # Burst 60 index + 120 quote + 60 flow frames WITHOUT per-message flush()!
        with patch("urllib.request.urlopen", side_effect=AssertionError("REST forbidden")):
            for kind, msg, rx in [("market", {"type": "subscribed", "id": "p1", "contracts": ["SPXW261215C06920000", "SPXW261215P06920000"]}, t_50)]:
                mgr_a._dispatch_message(kind, msg, received_at=rx)
                mgr_b._dispatch_message(kind, msg, received_at=rx)
            for s in range(60):
                ev_t = t_50 + timedelta(seconds=s)
                rx = ev_t + timedelta(milliseconds=40)
                clock[0] = rx + timedelta(milliseconds=2)
                idx_m = {"channel": "index-price", "mode": "live", "data": [{"ticker": "SPX", "price": 6920.0 + (s % 3) * 0.25, "as_of": ev_t.isoformat()}]}
                q_m = {"channel": "option-quotes", "mode": "live", "data": [
                    {"contract_symbol": "SPXW261215C06920000", "bid_usd": 5.0, "ask_usd": 5.1, "quoted_at": ev_t.isoformat()},
                    {"contract_symbol": "SPXW261215P06920000", "bid_usd": 4.9, "ask_usd": 5.0, "quoted_at": ev_t.isoformat()},
                ]}
                f_m = {"channel": "flow", "data": [{"aggregate_id": f"ab-{s}", "revision_seq": 1, "contract_symbol": "SPXW261215P06920000", "occurred_at": ev_t.isoformat(), "premium_usd": 1000.0, "contracts": 10}]}
                for k, m in (("market", idx_m), ("market", q_m), ("flow", f_m)):
                    mgr_a._dispatch_message(k, m, received_at=rx)
                    mgr_b._dispatch_message(k, m, received_at=rx)

        clock[0] = _dt_et(2026, 12, 15, 15, 51, 0, 500000)
        snap51 = obs.issue_checkpoint_now("CP_51", issued_at=clock[0])
        obs.close()

        self.assertEqual(mgr_a._market_ws.sent, mgr_b._market_ws.sent)
        self.assertEqual(cb_a, cb_b)
        self.assertEqual(snap51["status"], "STAGE_A_OBSERVED")
        self.assertEqual(snap51["straddle_space"]["status"], "OK")
        self.assertEqual(snap51["flow_health"]["active_orders_count"], 60)

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        self.assertEqual(rep["accounting_status"], "VERIFIED")

    def test_sb0_01_cutoff_bounded_drain_timeout_cancel_and_window_overrun(self):
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t_50 = sched["checkpoints"]["CP_50"]["scheduled_dt"]
        t_50_win_end = sched["checkpoints"]["CP_50"]["window_end_dt"]
        clock = [t_50 - timedelta(seconds=10)]
        dbp = self.root / "sb0_01.sqlite3"

        obs = TailObserverRuntime(
            db_path=dbp, session_date_et=sess, enable_scheduler=False,
            now_fn=lambda: clock[0], batch_size=2, flush_interval_sec=0.05, out_dir=None,
        )
        # Send valid tick within 2s before CP_50
        t49 = t_50 - timedelta(seconds=1)
        obs.ingest_raw_event({
            "domain": "index", "channel": "index-price", "ticker": "SPX",
            "raw_price": 6920.0, "raw_ts": t49.isoformat(), "epoch": 0, "received_at": t49,
        })
        obs.flush()

        # Pre-queue a post-cutoff tick (rx > t_50) BEFORE freeze, then freeze at t_50
        t_post = t_50 + timedelta(milliseconds=200)
        obs.ingest_raw_event({
            "domain": "index", "channel": "index-price", "ticker": "SPX",
            "raw_price": 6999.0, "raw_ts": t_post.isoformat(), "epoch": 0, "received_at": t_post,
        })
        clock[0] = t_50
        snap50 = obs.issue_checkpoint_now("CP_50", issued_at=t_50)
        self.assertIsNotNone(snap50)
        self.assertEqual(snap50["minutes"]["m49"]["observed"]["sample_close"], 6920.0)
        self.assertEqual(snap50["straddle_space"]["spot_usd"], 6920.0)
        # Deferred post-cutoff event must still drain and persist afterward!
        clock[0] = t_post + timedelta(milliseconds=10)
        obs.flush()
        self.assertEqual(obs.accounting_snapshot()["index"]["persisted"], 2)

        # Window overrun check: enforce_window=True converts delayed freeze past win_end into MISSED once
        clock[0] = sched["checkpoints"]["CP_51"]["window_end_dt"] + timedelta(seconds=1)
        snap51 = obs.issue_checkpoint_now("CP_51", issued_at=sched["checkpoints"]["CP_51"]["scheduled_dt"], enforce_window=True)
        self.assertEqual(snap51["status"], "MISSED")
        self.assertIsNone(obs.issue_checkpoint_now("CP_51", issued_at=clock[0], missed=True))

        # Timed-out / cancelled ISSUE_CP MUST NEVER persist a late non-MISSED snapshot after timeout
        done_ev = threading.Event()
        cancel_ev = threading.Event()
        box: dict[str, object] = {}
        t_52 = sched["checkpoints"]["CP_52"]["scheduled_dt"]
        obs._cmd_q.put((
            "ISSUE_CP",
            {
                "checkpoint_id": "CP_52", "session_date_et": sess, "issued_at": t_52,
                "missed": False, "max_seq": obs._seq, "cancel_ev": cancel_ev, "enforce_window": True,
            },
            done_ev, box,
        ))
        cancel_ev.set()
        obs._wake_worker.set()
        self.assertTrue(done_ev.wait(timeout=2.0))
        self.assertIsNone(box.get("result"))
        obs.close()

        with closing(TailObserverStore(dbp, read_only=True)) as st:
            cp52_rows = st.conn.execute(
                "SELECT * FROM checkpoint_snapshots WHERE session_date_et=? AND checkpoint_id='CP_52'",
                (sess,),
            ).fetchall()
            self.assertEqual(len(cp52_rows), 0)

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_50"]["digest_match"])
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])

    def test_sb0_02_cp50_strict_pre_t_spot_flow_supplier_visible_and_probe_b(self):
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t_50 = sched["checkpoints"]["CP_50"]["scheduled_dt"]

        def run_probe_b(tick_t200_price: float, name: str):
            clock = [t_50 - timedelta(seconds=15)]
            dbp = self.root / f"sb0_02_{name}.sqlite3"
            obs = TailObserverRuntime(
                db_path=dbp, session_date_et=sess, enable_scheduler=False,
                now_fn=lambda: clock[0], out_dir=None,
            )
            t49 = t_50 - timedelta(seconds=1)
            clock[0] = t49 + timedelta(milliseconds=10)
            obs.ingest_raw_event({
                "domain": "index", "channel": "index-price", "ticker": "SPX",
                "raw_price": 6920.0, "raw_ts": t49.isoformat(), "epoch": 0, "received_at": t49,
                "supplier_visible_at": (t49 + timedelta(milliseconds=5)).isoformat(),
            })
            # Tick with supplier_visible_at == t_50 MUST also be excluded by strict < T!
            obs.ingest_raw_event({
                "domain": "index", "channel": "index-price", "ticker": "SPX",
                "raw_price": 6945.0, "raw_ts": (t_50 - timedelta(milliseconds=500)).isoformat(), "epoch": 0,
                "received_at": t49 + timedelta(milliseconds=520),
                "supplier_visible_at": t_50.isoformat(),
            })
            obs.flush()
            # Quotes valid at issuance T+300ms (around 6920 AND around 6930)
            t_obs = t_50 + timedelta(milliseconds=250)
            clock[0] = t_obs
            for sym, b, a in (
                ("SPXW261215C06920000", 5.0, 5.2), ("SPXW261215P06920000", 4.8, 5.0),
                ("SPXW261215C06930000", 2.0, 2.2), ("SPXW261215P06930000", 8.0, 8.2),
            ):
                obs.ingest_raw_event({
                    "domain": "option_quote", "symbol": sym, "bid": b, "ask": a,
                    "raw_ts": t_obs.isoformat(), "outer_mode": "live", "confirmed": True,
                    "epoch": 0, "received_at": t_obs,
                })
            # Tick occurring at 15:49:59 but available_at == T+200ms AND Probe A $200 Put at T+200ms
            t_post = t_50 + timedelta(milliseconds=200)
            clock[0] = t_post
            obs.ingest_raw_event({
                "domain": "index", "channel": "index-price", "ticker": "SPX",
                "raw_price": tick_t200_price, "raw_ts": (t_50 - timedelta(seconds=1)).isoformat(),
                "epoch": 0, "received_at": t_post,
            })
            obs.ingest_raw_event({
                "domain": "flow", "aggregate_id": "probe-a-put", "revision_seq": 1,
                "contract_symbol": "SPXW261215P06920000", "occurred_at": (t_50 - timedelta(seconds=1)).isoformat(),
                "premium_usd": 200.0, "contracts": 2, "epoch": 0, "received_at": t_post,
            })
            clock[0] = t_50 + timedelta(milliseconds=300)
            obs.flush()
            snap50 = obs.issue_checkpoint_now("CP_50", issued_at=clock[0])
            obs.close()
            rep = replay_session(sess, db_path=dbp, out_dir=None)
            return snap50, rep

        s1, r1 = run_probe_b(6920.0, "a")
        s2, r2 = run_probe_b(6930.0, "b")

        # Probe A: Flow must remain $0 (T+200ms Put excluded from CP_50)
        self.assertEqual(s1["flow_health"]["active_orders_count"], 0)
        self.assertEqual(s1["flow_health"]["put_premium_usd"], 0.0)
        # Probe B: Disturbing T+200ms spot from 6920 -> 6930 must NOT shift strike from 6920 or change CP_50 digest,
        # while keeping valid issuance-time quotes at T+250ms visible with explicit observation_at_utc!
        self.assertEqual(s1["straddle_space"]["status"], "OK", msg=str(s1["straddle_space"]))
        self.assertEqual(s1["straddle_space"]["space"]["strike"], 6920.0)
        self.assertEqual(s2["straddle_space"]["space"]["strike"], 6920.0)
        self.assertEqual(s1["straddle_space"]["spot_cutoff_utc"], t_50.isoformat())
        self.assertEqual(s1["straddle_space"]["observation_at_utc"], (t_50 + timedelta(milliseconds=300)).isoformat())
        self.assertEqual(s1["input_digest_sha256"], s2["input_digest_sha256"])
        self.assertTrue(r1["live_match"]["CP_50"]["digest_match"])
        self.assertTrue(r2["live_match"]["CP_50"]["digest_match"])

    def test_sb0_03_same_batch_control_epochs_both_orders_ack_and_rollback(self):
        sess = "2026-12-15"
        t0 = _dt_et(2026, 12, 15, 15, 50, 5)
        clock = [t0]

        # Order 1: connected(market, 1) -> immediate index(1) -> connected(flow, 1) WITHOUT flush()!
        db1 = self.root / "sb0_03_ord1.sqlite3"
        obs1 = TailObserverRuntime(db_path=db1, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        obs1.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "market", "epoch": 1, "received_at": t0})
        obs1.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6921.0, "raw_ts": t0.isoformat(), "epoch": 1, "received_at": t0})
        obs1.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "flow", "epoch": 1, "received_at": t0})
        # Pre-ack quote rejected (persisted with status=REJECTED), then sub_ack + post-ack quotes accepted in SAME batch!
        obs1.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215C06925000", "bid": 3.0, "ask": 3.2, "raw_ts": t0.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 1, "received_at": t0})
        obs1.ingest_raw_event({"domain": "control", "event_kind": "sub_ack", "epoch": 1, "confirmed": ["SPXW261215C06920000", "SPXW261215P06920000"], "received_at": t0})
        obs1.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215C06920000", "bid": 4.1, "ask": 4.3, "raw_ts": t0.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 1, "received_at": t0})
        obs1.ingest_raw_event({"domain": "option_quote", "symbol": "SPXW261215P06920000", "bid": 4.1, "ask": 4.3, "raw_ts": t0.isoformat(), "outer_mode": "live", "confirmed": True, "epoch": 1, "received_at": t0})
        obs1.ingest_raw_event({"domain": "flow", "aggregate_id": "fl-1", "revision_seq": 1, "contract_symbol": "SPXW261215C06920000", "occurred_at": t0.isoformat(), "premium_usd": 3000.0, "contracts": 5, "epoch": 1, "received_at": t0})
        # Disconnecting flow must NOT clobber market epoch!
        obs1.ingest_raw_event({"domain": "control", "event_kind": "disconnected", "stream_kind": "flow", "epoch": 2, "received_at": t0})
        obs1.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6922.0, "raw_ts": t0.isoformat(), "epoch": 1, "received_at": t0})
        obs1.flush()

        acc1 = obs1.accounting_snapshot()
        self.assertEqual(acc1["index"]["persisted"], 2)
        self.assertEqual(acc1["index"]["rejected"], 0)
        self.assertEqual(acc1["option_quote"]["persisted"], 3)
        self.assertEqual(obs1._ws_market_epoch, 1)
        self.assertEqual(obs1._ws_flow_epoch, 2)
        q_statuses = {r["symbol"]: (r["status"], r["reject_reason"]) for r in obs1.store.conn.execute("SELECT symbol, status, reject_reason FROM quote_snapshots").fetchall()}
        self.assertEqual(q_statuses["SPXW261215C06925000"], ("REJECTED", "UNCONFIRMED_CONTRACT"))
        self.assertEqual(q_statuses["SPXW261215C06920000"], ("VALID", ""))
        self.assertEqual(q_statuses["SPXW261215P06920000"], ("VALID", ""))
        obs1.close()

        # Order 2: connected(flow, 1) -> connected(market, 1) in reverse order must also yield (1, 1)
        db2 = self.root / "sb0_03_ord2.sqlite3"
        obs2 = TailObserverRuntime(db_path=db2, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        obs2.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "flow", "epoch": 1, "received_at": t0})
        obs2.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "market", "epoch": 1, "received_at": t0})
        obs2.flush()
        self.assertEqual((obs2._ws_market_epoch, obs2._ws_flow_epoch), (1, 1))
        obs2.close()

        # Control commit failure must roll back dependent same-batch ticks!
        db3 = self.root / "sb0_03_rollback.sqlite3"
        obs3 = TailObserverRuntime(db_path=db3, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        with obs3.store.conn:
            obs3.store.conn.execute(
                "CREATE TRIGGER fail_ctrl_insert BEFORE INSERT ON control_events BEGIN SELECT RAISE(ABORT, 'simulated control failure'); END;"
            )
        obs3.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "market", "epoch": 5, "received_at": t0})
        obs3.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6921.0, "raw_ts": t0.isoformat(), "epoch": 5, "received_at": t0})
        obs3.flush()
        acc3 = obs3.accounting_snapshot()
        self.assertEqual(acc3["control"]["persisted"], 0)
        self.assertEqual(acc3["index"]["persisted"], 0)
        self.assertEqual(acc3["index"]["dropped"], 1)
        obs3.close()

    def test_sb0_04_same_day_clean_and_crash_restart_hydration_and_cancel_parity(self):
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t_warm = sched["warmup_dt"] + timedelta(minutes=2)
        clock = [t_warm]
        dbp = self.root / "sb0_04_restart.sqlite3"

        # Run 1: Warmup $10,000 Call order, clean close
        r1 = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        r1.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "flow", "epoch": 1, "received_at": t_warm})
        r1.ingest_raw_event({"domain": "flow", "aggregate_id": "agg-r1", "revision_seq": 1, "contract_symbol": "SPXW261215C06920000", "occurred_at": t_warm.isoformat(), "premium_usd": 10000.0, "contracts": 10, "epoch": 1, "received_at": t_warm})
        r1.flush()
        r1.close()

        # Run 2: Same-day clean restart -> must hydrate agg-r1 AND allow Run 2 cancel & new order!
        t_r2 = sched["checkpoints"]["CP_50"]["scheduled_dt"] + timedelta(seconds=10)
        clock[0] = t_r2
        r2 = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        r2.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "flow", "epoch": 1, "received_at": t_r2})
        r2.ingest_raw_event({"domain": "control", "event_kind": "connected", "stream_kind": "market", "epoch": 1, "received_at": t_r2})
        r2.ingest_raw_event({"domain": "flow", "aggregate_id": "agg-r2", "revision_seq": 1, "contract_symbol": "SPXW261215C06925000", "occurred_at": t_r2.isoformat(), "premium_usd": 5000.0, "contracts": 5, "epoch": 1, "received_at": t_r2})
        # Cancel Run 1's order after restart
        r2.ingest_raw_event({"domain": "flow", "aggregate_id": "agg-r1", "revision_seq": 2, "is_cancelled": True, "contract_symbol": "SPXW261215C06920000", "occurred_at": (t_r2 + timedelta(seconds=1)).isoformat(), "epoch": 1, "received_at": t_r2 + timedelta(seconds=1)})
        r2.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": t_r2.isoformat(), "epoch": 1, "received_at": t_r2})
        clock[0] = sched["checkpoints"]["CP_51"]["scheduled_dt"] + timedelta(milliseconds=200)
        snap51 = r2.issue_checkpoint_now("CP_51", issued_at=clock[0])
        r2.close()

        self.assertEqual(snap51["flow_health"]["active_orders_count"], 1)
        self.assertEqual(snap51["flow_health"]["call_premium_usd"], 5000.0)
        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        self.assertEqual(rep["accounting_status"], "VERIFIED")
        self.assertTrue(any(g["gap_kind"] == "PROCESS_RESTART" for g in rep["report"]["gaps"]))

        # Run 3: Crash simulation (unclosed Run 3 -> Run 4 must emit PROCESS_CRASH_RESTART & replay accounting=UNKNOWN)
        t_r3 = sched["checkpoints"]["CP_52"]["scheduled_dt"]
        clock[0] = t_r3
        r3 = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        # Drop worker/store without calling close()!
        r3._stop.set()
        r3._wake_worker.set()
        r3._worker_thread.join(timeout=2.0)
        r3.store.close()

        clock[0] = t_r3 + timedelta(seconds=5)
        r4 = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        self.assertIn("CP_51", r4._issued_checkpoints)
        snap52 = r4.issue_checkpoint_now("CP_52", issued_at=clock[0])
        r4.close()
        rep2 = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(any(g["gap_kind"] == "PROCESS_CRASH_RESTART" for g in rep2["report"]["gaps"]))
        self.assertEqual(rep2["accounting_status"], "UNKNOWN")
        self.assertTrue(rep2["live_match"]["CP_52"]["digest_match"])

    def test_sb0_05_append_only_domain_gaps_post_freeze_drop_immutability(self):
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t51 = sched["checkpoints"]["CP_51"]["scheduled_dt"]
        clock = [t51]
        dbp = self.root / "sb0_05.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        t_tick = t51 - timedelta(seconds=10)
        clock[0] = t_tick
        obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0, "raw_ts": t_tick.isoformat(), "epoch": 0, "received_at": t_tick})
        clock[0] = t51

        # Drop #1 at T (source T-1s) -> flush & freeze CP_51
        obs._record_drop("index", 1, t51, {"domain": "index", "raw_ts": (t51 - timedelta(seconds=1)).isoformat()})
        obs.flush()
        snap51_live = obs.issue_checkpoint_now("CP_51", issued_at=t51)
        self.assertEqual(snap51_live["status"], "UNAVAILABLE")

        # Drop #2 at T+1s in SAME source minute -> MUST create new segment `:s2` without altering `:s1`!
        clock[0] = t51 + timedelta(seconds=1)
        obs._record_drop("index", 2, clock[0], {"domain": "index", "raw_ts": (t51 - timedelta(milliseconds=500)).isoformat()})
        obs.close()

        with closing(TailObserverStore(dbp, read_only=True)) as st:
            rows = st.conn.execute("SELECT gap_id, lost_count, available_at_utc FROM domain_gaps ORDER BY gap_id ASC").fetchall()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["lost_count"], 1)
            self.assertEqual(rows[1]["lost_count"], 1)
            self.assertEqual(rows[0]["available_at_utc"], t51.isoformat())

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        cp51_rep = next(c for c in rep["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")
        self.assertEqual(cp51_rep["status"], "UNAVAILABLE")

    def test_sb1_01_per_selected_leg_quote_gap_recovery(self):
        sess = "2026-12-15"
        t51 = _dt_et(2026, 12, 15, 15, 51, 0)
        t_old = t51 - timedelta(milliseconds=1500)
        t_gap_end = t51 - timedelta(milliseconds=900)
        t_new = t51 - timedelta(milliseconds=300)
        ticks = [{"event_at_utc": t_new.isoformat(), "received_at_utc": t_new.isoformat(), "available_at_utc": t_new.isoformat(), "price": 6920.0, "connection_epoch": 0}]
        gaps = [{"domain": "option_quote", "gap_kind": "QUEUE_DROP", "window_start_utc": (t_gap_end - timedelta(seconds=5)).isoformat(), "window_end_utc": t_gap_end.isoformat(), "available_at_utc": t_gap_end.isoformat()}]

        # Unrelated 6975C and ATM 6920C refreshed, but ATM 6920P is STILL from before gap -> MUST stay UNAVAILABLE!
        quotes = {
            "SPXW261215C06975000": {"status": "VALID", "confirmed": True, "tombstone": False, "bid": 0.5, "ask": 0.6, "quote_mode": "live", "connection_epoch": 0, "event_at_utc": t_new.isoformat(), "received_at_utc": t_new.isoformat(), "available_at_utc": t_new.isoformat()},
            "SPXW261215C06920000": {"status": "VALID", "confirmed": True, "tombstone": False, "bid": 5.0, "ask": 5.2, "quote_mode": "live", "connection_epoch": 0, "event_at_utc": t_new.isoformat(), "received_at_utc": t_new.isoformat(), "available_at_utc": t_new.isoformat()},
            "SPXW261215P06920000": {"status": "VALID", "confirmed": True, "tombstone": False, "bid": 4.8, "ask": 5.0, "quote_mode": "live", "connection_epoch": 0, "event_at_utc": t_old.isoformat(), "received_at_utc": t_old.isoformat(), "available_at_utc": t_old.isoformat()},
        }
        sp_bad = te.evaluate_straddle_space(quotes, session_date_et=sess, issued_at=t51, spot=6920.0, spot_ts=t_new, active_epoch=0, recent_quote_gaps=gaps)
        self.assertEqual(sp_bad["status"], "UNAVAILABLE")
        self.assertIn("ATM_PUT", sp_bad["reason"])

        # Refreshing 6920P after gap restores OK!
        quotes["SPXW261215P06920000"]["available_at_utc"] = t_new.isoformat()
        quotes["SPXW261215P06920000"]["event_at_utc"] = t_new.isoformat()
        quotes["SPXW261215P06920000"]["received_at_utc"] = t_new.isoformat()
        sp_ok = te.evaluate_straddle_space(quotes, session_date_et=sess, issued_at=t51, spot=6920.0, spot_ts=t_new, active_epoch=0, recent_quote_gaps=gaps)
        self.assertEqual(sp_ok["status"], "OK")

    def test_sb1_02_honest_replay_origin_per_domain_accounting_and_missed_count(self):
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t50 = sched["checkpoints"]["CP_50"]["scheduled_dt"]
        clock = [t50]
        dbp = self.root / "sb1_02.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        obs.issue_checkpoint_now("CP_50", issued_at=t50, missed=True)
        clock[0] = sched["checkpoints"]["CP_51"]["scheduled_dt"]
        self.assertIsNotNone(obs.issue_checkpoint_now("CP_51", issued_at=clock[0], missed=False))
        obs.close()

        # Tamper CP_51 live digest and break `index` counter conservation in DB!
        with closing(TailObserverStore(dbp)) as st:
            with st.conn:
                st.conn.execute("UPDATE checkpoint_snapshots SET input_digest_sha256='0000deadbeef' WHERE checkpoint_id='CP_51'")
                st.conn.execute("UPDATE domain_counters SET received=99 WHERE domain='index'")

        rep = replay_session(sess, db_path=dbp, out_dir=None)
        rep_cps = rep["report"]["checkpoints"]
        cp50 = next(c for c in rep_cps if c["checkpoint_id"] == "CP_50")
        cp51 = next(c for c in rep_cps if c["checkpoint_id"] == "CP_51")
        self.assertEqual(cp50["replay_origin"], "LIVE_DIGEST_MATCHED")
        self.assertEqual(cp51["replay_origin"], "LIVE_DIGEST_MISMATCH")
        self.assertEqual(rep["live_match_summary"]["missed_count"], 1)
        self.assertEqual(rep["live_match_summary"]["mismatched_count"], 1)
        self.assertEqual(rep["accounting_status"], "MISMATCH")
        self.assertEqual(rep["accounting"]["index"]["status"], "MISMATCH")
        self.assertEqual(rep["accounting"]["control"]["status"], "VERIFIED")
        md = render_quality_report(
            sess, mode="replay", accounting=rep["accounting"], accounting_status=rep["accounting_status"],
            live_match_summary=rep["live_match_summary"], latencies=rep["report"]["latencies"],
            gaps=rep["report"]["gaps"], checkpoints=rep_cps, runtime_stats={"peak_rss_mb": 10.0, "db_size_bytes": 1024},
        )
        self.assertIn("LIVE_MISMATCH", md)
        self.assertIn("错窗 `1`", md)
        self.assertIn("| `index` | 99 |", md)
        self.assertIn("MISMATCH", md)

    def test_sb1_03_scoped_spxw_skip_scan_and_high_volume_null_counts(self):
        sess = "2026-12-15"
        rdir = self.root / "research_sb103"
        t_in = _dt_et(2026, 12, 15, 15, 50).isoformat()
        with closing(ResearchArchive(rdir)) as arch:
            with arch.conn:
                # Non-SPXW noise tickers that unscoped skip-scan previously hit first!
                for tk in ("AAPL", "GOOGL", "NVDA", "SPXW261215C06920000", "SPXW261216C06920000"):
                    arch.conn.execute(
                        "INSERT INTO archive_gaps (gap_id, session_date_et, dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (f"g-{tk}", sess, "ws_option_quote", tk, "QUEUE_DROP", t_in, t_in, "OPEN", "lost_count=7", t_in, t_in),
                    )
                # >10000 rows on flow_ws_revision to verify UNKNOWN_HIGH_VOLUME yields None rather than 10001
                rows = [
                    (f"hf-{i}", sess, "flow_ws_revision", "SPX", "QUEUE_DROP", t_in, t_in, "OPEN", "lost_count=5", t_in, t_in)
                    for i in range(10005)
                ]
                arch.conn.executemany(
                    "INSERT INTO archive_gaps (gap_id, session_date_et, dataset, ticker, gap_kind, window_start_utc, window_end_utc, status, notes, created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    rows,
                )
        diag = diagnose_legacy_archive(sess, research_dir=rdir, desk_db=self.root / "missing.sqlite3")
        self.assertEqual(diag["archive_gaps"]["ws_option_quote"]["contracts_queried"], 1)
        self.assertEqual(diag["archive_gaps"]["ws_option_quote"]["ticker_scope"], "SPXW261215*")
        self.assertEqual(diag["archive_gaps"]["ws_option_quote"]["reported_lost_count"], 7)
        self.assertEqual(diag["archive_gaps"]["flow_ws_revision"]["tail_window_status"], "UNKNOWN_HIGH_VOLUME")
        self.assertIsNone(diag["archive_gaps"]["flow_ws_revision"]["gap_rows_count"])
        self.assertIsNone(diag["archive_gaps"]["flow_ws_revision"]["reported_lost_count"])
        self.assertEqual(diag["archive_gaps"]["flow_ws_revision"]["day_gap_rows_lower_bound"], 10001)

    def test_sb2_01_and_sb2_02_streaming_cursor_and_post_commit_persist_latency(self):
        sess = "2026-12-15"
        t0 = _dt_et(2026, 12, 15, 15, 50, 0)
        clock = [t0]
        dbp = self.root / "sb2_01_02.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        for i in range(5):
            ti = t0 + timedelta(seconds=i)
            clock[0] = ti
            obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6920.0 + i, "raw_ts": ti.isoformat(), "epoch": 0, "received_at": ti})
        clock[0] = _dt_et(2026, 12, 15, 15, 51, 0)
        snap51 = obs.issue_checkpoint_now("CP_51", issued_at=clock[0])
        lat = obs._latency_tracker.summarize()
        obs.close()

        # Verify single cursor streams cleanly across tiny chunk_size=2 boundaries in exact order
        with closing(TailObserverStore(dbp, read_only=True)) as st:
            streamed = list(_iter_table_keyset(st.conn, "index_ticks", sess, chunk_size=2))
        self.assertEqual([r["price"] for r in streamed], [6920.0, 6921.0, 6922.0, 6923.0, 6924.0])
        # Post-commit freeze_to_persist_ms MUST be measured & recorded (>0ms monotonic)
        self.assertIn("freeze_to_persist_ms", lat)
        self.assertGreater(lat["freeze_to_persist_ms"]["max"], 0.0)
        rep = replay_session(sess, db_path=dbp, out_dir=None)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        self.assertEqual(snap51["input_digest_sha256"], next(c for c in rep["report"]["checkpoints"] if c["checkpoint_id"] == "CP_51")["input_digest_sha256"])


class TailFreezeRegressionTests(unittest.TestCase):
    sess = "2026-12-15"
    t = _dt_et(2026, 12, 15, 15, 51)
    call = "SPXW261215C06920000"
    put = "SPXW261215P06920000"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "tail.sqlite3"
        self.now = self.t - timedelta(seconds=1)
        self.obs = TailObserverRuntime(
            db_path=self.db, session_date_et=self.sess, enable_scheduler=False,
            now_fn=lambda: self.now, batch_size=2, out_dir=None,
        )
        self.addCleanup(self.obs.close)

    def send(self, domain, **fields):
        self.obs.ingest_raw_event(dict(domain=domain, received_at=self.now, **fields))

    def tick(self, epoch=0, **fields):
        self.send("index", ticker="SPX", channel="index-price", raw_price=6920,
                  raw_ts=self.now.isoformat(), epoch=epoch, **fields)

    def flow(self, key="a", **fields):
        self.send("flow", aggregate_id=key, contract_symbol=self.put, contracts=1,
                  occurred_at=self.now.isoformat(), premium_usd=200, epoch=0, **fields)

    def freeze(self, cid="CP_51"):
        self.now = te.session_checkpoints(self.obs.session_date_et)["checkpoints"][cid]["scheduled_dt"]
        snap = self.obs.issue_checkpoint_now(cid, issued_at=self.now)
        self.assertIsNotNone(snap)
        return snap

    def replay(self, day=None):
        return replay_session(day or self.sess, db_path=self.db, out_dir=None)

    def test_clock_rejects_early_and_backdated_direct_freeze(self):
        self.assertIsNone(self.obs.issue_checkpoint_now("CP_51", issued_at=self.t))
        self.now = self.t + timedelta(seconds=3)
        late = self.obs.issue_checkpoint_now("CP_51", issued_at=self.t, enforce_window=False)
        self.assertEqual(late["status"], "MISSED")
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_real_timeout_with_blocked_writer_cannot_backfill(self):
        entered, release = threading.Event(), threading.Event()
        stage = self.obs._stage_event

        def blocked(*args):
            entered.set()
            release.wait(3)
            stage(*args)

        with patch.object(self.obs, "_stage_event", side_effect=blocked):
            try:
                self.tick()
                self.assertTrue(entered.wait(2))
                self.now = self.t
                self.assertIsNone(self.obs.issue_checkpoint_now("CP_51", issued_at=self.t, timeout_sec=0.02))
                self.now += timedelta(seconds=4)
                self.flow()
            finally:
                release.set()
            self.obs.flush()
        self.assertNotIn("CP_51", self.replay()["live_match"])
        self.assertEqual(self.obs.issue_checkpoint_now("CP_51", issued_at=self.now, missed=True)["status"], "MISSED")
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_nonlive_flags_including_nested_ws_modes_and_future_cancel(self):
        mgr = NightwatchStreamManager(
            api_key="dummy", session_date_et=self.sess, initial_spot=6920,
            on_index_price=lambda *a: None, on_option_quote=lambda *a: None,
            on_flow_trade=lambda *a: None, on_status=lambda *a: None,
            on_tail_event=self.obs.ingest_raw_event,
        )
        self.flow()
        self.tick(outer_mode="delayed")
        self.flow("b", inner_mode="historical")
        mgr._dispatch_message("market", {"channel": "index-price", "mode": "live",
            "data": [{"quote_mode": "demo", "ticker": "SPX", "price": 6999, "as_of": self.now.isoformat()}]},
            received_at=self.now)
        mgr._dispatch_message("flow", {"channel": "flow", "quote_mode": "snapshot",
            "data": [{"aggregate_id": "a", "is_busted": True, "revision": 2}]}, received_at=self.now)
        self.send("flow", aggregate_id="a", is_busted=True, revision=3, epoch=0,
                  occurred_at=(self.t + timedelta(seconds=4)).isoformat())
        snap = self.freeze()
        self.assertEqual(snap["minutes"]["m50"]["observed"]["tick_count"], 0)
        self.assertEqual(snap["flow_health"]["put_premium_usd"], 200)
        self.assertEqual(self.obs.accounting_snapshot()["index"]["rejected"], 2)
        self.assertEqual(self.obs.accounting_snapshot()["flow"]["rejected"], 3)
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_flow_disconnect_preserves_market_ack_and_prices(self):
        self.send("control", event_kind="sub_ack", confirmed=[self.call, self.put], epoch=0)
        self.tick()
        for sym in (self.call, self.put):
            self.send("option_quote", symbol=sym, bid=2, ask=2.1, confirmed=True, outer_mode="live",
                      raw_ts=self.now.isoformat(), epoch=0)
        self.send("control", event_kind="disconnected", stream_kind="flow", epoch=1)
        snap = self.freeze()
        self.assertEqual(snap["flow_health"]["status"], "DEGRADED")
        self.assertEqual(snap["straddle_space"]["status"], "OK")
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_stale_ack_cannot_be_replayed_as_current_epoch(self):
        self.send("control", event_kind="connected", stream_kind="market", epoch=1)
        self.send("control", event_kind="sub_ack", epoch=0, confirmed=[self.put])
        self.tick(1)
        self.freeze()
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_post_freeze_same_clock_events_deferred_to_next_checkpoint(self):
        self.tick()
        self.freeze()
        self.flow()
        self.send("control", event_kind="disconnected", stream_kind="flow", epoch=1)
        self.obs.flush()
        self.freeze("CP_52")
        rep = self.replay()
        by_id = {c["checkpoint_id"]: c for c in rep["report"]["checkpoints"]}
        for cid, count in (("CP_51", 0), ("CP_52", 1)):
            self.assertTrue(rep["live_match"][cid]["digest_match"])
            self.assertEqual(by_id[cid]["flow_health"]["active_orders_count"], count)

    def test_rollover_assigns_switch_and_immediate_tick_to_new_run(self):
        self.send("control", event_kind="connected", stream_kind="market", epoch=2)
        self.tick(2)
        self.obs.flush()
        tomorrow = "2026-12-16"
        self.now += timedelta(days=1)
        self.obs.on_context_change(mode="LIVE", ticker="SPX", session_date_et=tomorrow)
        self.tick(2)
        self.obs.flush()
        self.assertEqual(self.obs.session_date_et, tomorrow)
        self.assertEqual(self.freeze()["minutes"]["m50"]["observed"]["tick_count"], 1)
        self.obs.close()
        for day in (self.sess, tomorrow):
            rep = self.replay(day)
            self.assertEqual(rep["accounting_status"], "VERIFIED")
            self.assertEqual(rep["accounting"]["control"]["persisted"], 1)
            self.assertEqual(rep["accounting"]["index"]["persisted"], 1)
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])

    def test_missing_physical_row_fails_even_when_counters_balance(self):
        self.tick()
        self.freeze()
        self.obs.close()
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute("DELETE FROM index_ticks")
        rep = self.replay()
        self.assertEqual(rep["accounting_status"], "MISMATCH")
        self.assertFalse(rep["live_match"]["CP_51"]["digest_match"])

    def test_quote_waiting_in_queue_does_not_repair_later_gap(self):
        gap = self.now + timedelta(milliseconds=300)
        q = dict(status="VALID", confirmed=True, bid=1, ask=1.1, quote_mode="live", connection_epoch=0,
                 event_at_utc=self.now.isoformat(), received_at_utc=self.now.isoformat(), available_at_utc=self.t.isoformat())
        space = te.evaluate_straddle_space(
            {self.call:q, self.put:q}, session_date_et=self.sess, issued_at=self.t, spot=6920,
            spot_ts=self.now, active_epoch=0, recent_quote_gaps=[{"window_end_utc": gap.isoformat()}],
        )
        self.assertEqual(space["status"], "UNAVAILABLE")
        self.assertEqual(space["valid_contracts_count"], 0)

    def test_complete_day_eight_frozen_digests_and_one_clock_tie(self):
        schedule = te.session_checkpoints(self.sess)
        for cid in te.ALL_CHECKPOINTS:
            deadline = schedule["checkpoints"][cid]["scheduled_dt"]
            end = min(deadline, schedule["close_dt"])
            self.now = end - timedelta(seconds=1)
            self.tick()
            self.flow(cid)
            self.obs.flush()
            self.now = deadline
            if cid == "CP_55":
                self.tick()
            self.freeze(cid)
            if cid == "CP_52":
                self.flow("after52")
                self.obs.flush()
        self.obs.close()
        report = self.replay()
        self.assertTrue(report["live_match_all"], report["live_match"])
        self.assertEqual(report["live_match_summary"]["matched_count"], 8)
        self.assertEqual(report["live_match_summary"]["missed_count"], 0)
        self.assertEqual(report["accounting_status"], "VERIFIED")

    def test_gap_cache_eviction_cannot_erase_first_loss(self):
        self.tick()
        self.obs.flush()
        ts = self.now.isoformat()
        gaps = [dict(gap_id=f"g-{i}", run_id=self.obs.run_id, session_date_et=self.sess,
                     domain="index" if i == 0 else "flow", gap_kind="QUEUE_DROP",
                     window_start_utc=ts, window_end_utc=ts, available_at_utc=ts, lost_count=1)
                for i in range(1001)]
        self.assertTrue(self.obs._persist_gaps_list(gaps))
        for g in gaps:
            self.obs._add_coalesced_gap(g, target_unpersisted=False)
        self.assertEqual(self.freeze()["status"], "UNAVAILABLE")
        self.assertTrue(self.replay()["live_match"]["CP_51"]["digest_match"])

    def test_exact_gap_cutoff_and_unrounded_latency(self):
        t50 = self.t - timedelta(minutes=1)
        ticks = _make_full_minute_ticks(self.sess, 15, 49)
        gap = dict(domain="index", gap_kind="QUEUE_DROP", window_start_utc=(t50 - timedelta(seconds=1)).isoformat(),
                   window_end_utc=t50.isoformat(), available_at_utc=t50.isoformat())

        def observed():
            return te.evaluate_minute_window(ticks, start_utc=t50 - timedelta(minutes=1), end_utc=t50,
                                             issued_at=t50, gaps=[gap], strict_avail_lt=t50)
        self.assertTrue(observed()["verified_minute"])
        rx = t50 - timedelta(seconds=58) + timedelta(microseconds=1)
        ticks[0].update(received_at_utc=rx.isoformat(), available_at_utc=rx.isoformat())
        self.assertFalse(observed()["verified_minute"])


if __name__ == "__main__":
    unittest.main()
