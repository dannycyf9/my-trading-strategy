"""Comprehensive offline Stage-A unit & counterexample tests for SPX Tail Observer."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from nightwatch_stream import NightwatchStreamManager
from research_archive import ResearchArchive
import spx_pulse_desk as desk
import tail_engine as te
from tail_observer import (
    TailObserverRuntime,
    TailObserverStore,
    diagnose_legacy_archive,
    replay_session,
)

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
            obs.store.conn.execute("PRAGMA busy_timeout = 50")
            obs.ingest_raw_event({"domain": "index", "channel": "index-price", "ticker": "SPX", "raw_price": 6910.0, "raw_ts": _dt_et(2026, 12, 15, 15, 55, 0, 200000).isoformat(), "outer_mode": "live", "epoch": 0, "received_at": _dt_et(2026, 12, 15, 15, 55, 0, 300000)})
            time.sleep(0.35)
        finally:
            locker.rollback()
            locker.close()
        obs.store.conn.execute("PRAGMA busy_timeout = 1500")

        # Disconnect + ticker switch -> resets active window & increments epoch cleanly
        obs.ingest_raw_event({"domain": "control", "event_kind": "ticker_switch", "active_ticker": "QQQ", "session_date_et": sess, "market_epoch": 1, "flow_epoch": 1, "received_at": _dt_et(2026, 12, 15, 15, 56, 0)})
        obs.close()

        rep1 = replay_session(sess, db_path=db_path, out_dir=out_dir)
        rep2 = replay_session(sess, db_path=db_path, out_dir=out_dir)
        self.assertEqual(rep1["live_match"]["CP_51"]["digest_match"], True)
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
        self.assertIsNone(svc.tail_observer)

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


if __name__ == "__main__":
    unittest.main()
