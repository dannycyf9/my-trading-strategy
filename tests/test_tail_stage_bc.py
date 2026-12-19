"""Comprehensive offline Stage-B & Stage-C regression tests for SPX Tail Observer."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.message import Message
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import urllib.error
from zoneinfo import ZoneInfo

import discord_notifier as dn
import manage_schedule as ms
import spx_pulse_desk as desk
from tail_discord import TailDiscordDispatcher
import tail_engine as te
from tail_observer import TailObserverRuntime, TailObserverStore, evaluate_sessions, main as tail_cli_main, replay_session
import tail_stage_bc as bc

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _dt_et(y: int, m: int, d: int, hh: int, mm: int, ss: int = 0, us: int = 0) -> datetime:
    return datetime(y, m, d, hh, mm, ss, us, tzinfo=ET).astimezone(UTC)


def _verified_minute(o: float, h: float, l: float, c: float) -> dict:
    rng = h - l
    delta = c - o
    br = abs(delta) / rng if rng > 0 else 0.0
    return {
        "verified_minute": True,
        "quality_class": "VERIFIED_MINUTE",
        "unavailable_reasons": [],
        "observed": {
            "tick_count": 60,
            "distinct_source_seconds": 60,
            "sample_open": o,
            "sample_high": h,
            "sample_low": l,
            "sample_close": c,
            "delta_pts": round(delta, 4),
            "range_pts": round(rng, 4),
            "body_ratio": round(br, 6),
        },
    }


def _send_verified_minute_ticks(obs: TailObserverRuntime, minute_start: datetime, prices: list[float], *, clock: list[datetime]) -> None:
    """Ingest 60 distinct source-second ticks across [minute_start, minute_start+60s)."""
    n = len(prices)
    for sec in range(60):
        px = prices[min(sec, n - 1)] if sec < 59 else prices[-1]
        t_ev = minute_start + timedelta(seconds=sec)
        rx = t_ev + timedelta(milliseconds=20)
        clock[0] = rx + timedelta(milliseconds=2)
        obs.ingest_raw_event({
            "domain": "index", "channel": "index-price", "ticker": "SPX",
            "raw_price": px, "raw_ts": t_ev.isoformat(), "epoch": 0, "received_at": rx,
        })
    obs.flush()


class _FakeHttpResponse:
    def __init__(self, payload: dict):
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self, n: int = -1) -> bytes:
        return self._raw if n < 0 else self._raw[:n]

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class TailStageBCTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_b1_minute_baselines_and_comparisons(self):
        # Unverified OBSERVED_ONLY minute must stay UNAVAILABLE (never fake NEUTRAL)
        unver = {
            "verified_minute": False,
            "quality_class": "OBSERVED_ONLY",
            "unavailable_reasons": ["SPARSE_15_OF_60"],
            "observed": {"tick_count": 15, "sample_open": 6920.0, "sample_high": 6925.0, "sample_low": 6919.0, "sample_close": 6924.0},
        }
        b_unver = bc.minute_direction_baseline(unver)
        self.assertEqual(b_unver["status"], "UNAVAILABLE")
        self.assertIsNone(b_unver["direction"])
        self.assertEqual(b_unver["observed_hint"], "BULL")

        # Zero amplitude -> NEUTRAL; body_ratio 0.49 -> NEUTRAL; 0.50 -> BULL/BEAR
        self.assertEqual(bc.minute_direction_baseline(_verified_minute(6920.0, 6920.0, 6920.0, 6920.0))["direction"], "NEUTRAL")
        self.assertEqual(bc.minute_direction_baseline(_verified_minute(6920.0, 6930.0, 6920.0, 6924.9))["direction"], "NEUTRAL")
        self.assertEqual(bc.minute_direction_baseline(_verified_minute(6920.0, 6930.0, 6920.0, 6925.0))["direction"], "BULL")
        self.assertEqual(bc.minute_direction_baseline(_verified_minute(6925.0, 6930.0, 6920.0, 6920.0))["direction"], "BEAR")

        # CP_50 BEAR & CP_51 BEAR -> TWO_MIN_ALIGNED; CP_55 exact tie vs strict <
        sess = "2026-12-15"
        t50 = _dt_et(2026, 12, 15, 15, 50)
        t51 = _dt_et(2026, 12, 15, 15, 51)
        t55 = _dt_et(2026, 12, 15, 15, 55)
        t56 = _dt_et(2026, 12, 15, 15, 56)
        t61 = _dt_et(2026, 12, 15, 16, 1)

        m49 = _verified_minute(6930.0, 6931.0, 6922.0, 6923.0)  # BEAR
        m50 = _verified_minute(6923.0, 6924.0, 6916.0, 6917.0)  # BEAR, low=6916.0
        cp50 = {"stage_b": bc.evaluate_stage_b_checkpoint(session_date_et=sess, checkpoint_id="CP_50", issued_at=t50, scheduled_dt=t50, minutes={"m49": m49}, extra_obs={}, ref_spot=6923.0, ref_spot_dt=t50 - timedelta(seconds=1), effective_missed=False)}
        cp51 = {"minutes": {"m50": m50}, "stage_b": bc.evaluate_stage_b_checkpoint(session_date_et=sess, checkpoint_id="CP_51", issued_at=t51, scheduled_dt=t51, minutes={"m50": m50}, extra_obs={}, ref_spot=6917.0, ref_spot_dt=t51 - timedelta(seconds=1), effective_missed=False, prior_checkpoints={"CP_50": cp50})}
        self.assertEqual(cp51["stage_b"]["comparison"]["label"], "TWO_MIN_ALIGNED")

        # Exact tie m54.close == m50.low (6916.0) must NOT confirm BEAR_CONTINUATION_OBSERVED
        m54_tie = _verified_minute(6918.0, 6919.0, 6915.0, 6916.0)
        sb55_tie = bc.evaluate_stage_b_checkpoint(
            session_date_et=sess, checkpoint_id="CP_55", issued_at=t55, scheduled_dt=t55,
            minutes={"m54": m54_tie}, extra_obs={"first_tick_55": {"price": 6915.5}},
            ref_spot=6915.5, ref_spot_dt=t55, effective_missed=False, prior_checkpoints={"CP_50": cp50, "CP_51": cp51},
        )
        self.assertEqual(sb55_tie["period_55_hypothesis"]["verdict"], "NOT_CONFIRMED")

        # Strict < m50.low AND < m54 body midpoint -> confirmed!
        m54_brk = _verified_minute(6918.0, 6918.5, 6913.0, 6914.0)  # mid = 6916.0
        sb55_ok = bc.evaluate_stage_b_checkpoint(
            session_date_et=sess, checkpoint_id="CP_55", issued_at=t55, scheduled_dt=t55,
            minutes={"m54": m54_brk}, extra_obs={"first_tick_55": {"price": 6915.0}},
            ref_spot=6915.0, ref_spot_dt=t55, effective_missed=False, prior_checkpoints={"CP_50": cp50, "CP_51": cp51},
        )
        self.assertEqual(sb55_ok["period_55_hypothesis"]["verdict"], "BEAR_CONTINUATION_OBSERVED")

        # CP_56 verifies complete m55 without mutating CP_55
        m55_full = _verified_minute(6915.0, 6917.5, 6910.0, 6911.0)
        sb56 = bc.evaluate_stage_b_checkpoint(
            session_date_et=sess, checkpoint_id="CP_56", issued_at=t56, scheduled_dt=t56,
            minutes={"m55": m55_full}, extra_obs={}, ref_spot=6911.0, ref_spot_dt=t56 - timedelta(seconds=1),
            effective_missed=False, prior_checkpoints={"CP_50": cp50, "CP_51": cp51, "CP_55": {"stage_b": sb55_ok}},
        )
        self.assertEqual(sb56["minute_55_local_check"]["upper_wick_pts"], 2.5)
        self.assertEqual(sb56["minute_55_local_check"]["max_adverse_excursion_pts"], 2.5)
        self.assertTrue(sb56["minute_55_local_check"]["initial_cp55_preserved"])

        # CP_61 close reconciliation
        sb61 = bc.evaluate_stage_b_checkpoint(
            session_date_et=sess, checkpoint_id="CP_61", issued_at=t61, scheduled_dt=t61,
            minutes={"m59": m55_full},
            extra_obs={"last_visible_spx": {"verified": True, "price": 6910.0, "event_at_utc": _dt_et(2026, 12, 15, 15, 59, 59).isoformat()}},
            ref_spot=6910.0, ref_spot_dt=_dt_et(2026, 12, 15, 15, 59, 59),
            effective_missed=False, prior_checkpoints={"CP_50": cp50, "CP_51": cp51},
        )
        self.assertTrue(sb61["close_reconciliation"]["checkpoints"]["CP_50"]["hit"])
        self.assertTrue(sb61["close_reconciliation"]["checkpoints"]["CP_51"]["hit"])

    def test_b2_av_reversal_geometry_dedup_invalidation_and_halfday(self):
        # Test exact Section 7.1 geometry on a half-day session (2026-11-27 closes 13:00 ET, [12:30, 12:50) ET)
        sess = "2026-11-27"
        sched = te.session_checkpoints(sess)
        self.assertTrue(sched["is_early_close"])
        tracker = bc.AVReversalTracker(
            session_date_et=sess,
            warmup_dt=sched["warmup_dt"],
            cp50_dt=sched["checkpoints"]["CP_50"]["scheduled_dt"],
        )
        t0 = sched["warmup_dt"] + timedelta(minutes=2)  # 12:32:00 ET

        # 1) Single-spike (< 15s front leg) must NOT trigger
        fast_pts = [
            (0, 6900.0), (4, 6902.0), (8, 6906.0), (30, 6904.0), (60, 6902.5), (90, 6902.0),
        ]
        for off_s, px in fast_pts:
            ev_t = t0 + timedelta(seconds=off_s)
            res = tracker.on_index_tick({
                "ingest_seq": off_s + 1, "price": px, "connection_epoch": 0,
                "event_at_utc": ev_t.isoformat(), "received_at_utc": ev_t.isoformat(), "available_at_utc": ev_t.isoformat(),
            })
            self.assertEqual(res, [])

        # Reset & feed valid A-shape reversal (origin 12:35:00=6900, pivot 12:35:45=6906, drop to 6902.8 >= 50% retrace)
        tracker.reset_window(new_epoch=0)
        t1 = sched["warmup_dt"] + timedelta(minutes=5)
        a_pts = [
            (0, 6900.0),    # origin (idx 0)
            (20, 6903.0),   # idx 1
            (45, 6906.0),   # pivot (idx 2, front=45s >= 15s, up=6pt >= 3pt)
            (60, 6904.2),   # idx 3
            (75, 6903.3),   # idx 4 (penult <= pivot - 0.5)
            (85, 6902.8),   # idx 5 (back=40s in [15,60], down=3.2 >= 3.0 & >= 50%, <= penult - 0.25, span=85s >= 75s)
        ]
        triggered = []
        for idx_i, (off_s, px) in enumerate(a_pts):
            ev_t = t1 + timedelta(seconds=off_s)
            av_t = ev_t + timedelta(milliseconds=5)
            triggered.extend(tracker.on_index_tick({
                "ingest_seq": 100 + idx_i, "price": px, "connection_epoch": 0,
                "event_at_utc": ev_t.isoformat(), "received_at_utc": ev_t.isoformat(), "available_at_utc": av_t.isoformat(),
            }, flow_snap={"status": "OK", "call_premium_usd": 10000.0, "put_premium_usd": 90000.0}, quote_evaluability="OK"))
        self.assertEqual(len(triggered), 1)
        cand = triggered[0]
        self.assertEqual(cand["event_kind"], "REVERSAL_CANDIDATE")
        self.assertEqual(cand["direction"], "A")
        self.assertEqual(cand["flow_alignment"], "ALIGNED")
        self.assertNotEqual(cand["observed_at_utc"], cand["pivot_at_utc"])
        orig_obs_ts = cand["observed_at_utc"]

        # Duplicate tick timestamp or continued move on same pivot must NOT re-trigger
        dup_t = t1 + timedelta(seconds=85)
        self.assertEqual(tracker.on_index_tick({
            "ingest_seq": 199, "price": 6902.0, "connection_epoch": 0,
            "event_at_utc": dup_t.isoformat(), "received_at_utc": dup_t.isoformat(), "available_at_utc": dup_t.isoformat(),
        }), [])
        next_t = t1 + timedelta(seconds=90)
        self.assertEqual(tracker.on_index_tick({
            "ingest_seq": 200, "price": 6902.1, "connection_epoch": 0,
            "event_at_utc": next_t.isoformat(), "received_at_utc": next_t.isoformat(), "available_at_utc": next_t.isoformat(),
        }), [])
        self.assertEqual(cand["observed_at_utc"], orig_obs_ts)

        # Post-12:50 ET breach > pivot_price (6906.0) appends immutable REVERSAL_INVALIDATED without deleting candidate
        breach_t = sched["checkpoints"]["CP_50"]["scheduled_dt"] + timedelta(seconds=20)
        inv_res = tracker.on_index_tick({
            "ingest_seq": 201, "price": 6906.5, "connection_epoch": 0,
            "event_at_utc": breach_t.isoformat(), "received_at_utc": breach_t.isoformat(), "available_at_utc": breach_t.isoformat(),
        })
        self.assertEqual(len(inv_res), 1)
        self.assertEqual(inv_res[0]["event_kind"], "REVERSAL_INVALIDATED")
        self.assertEqual(len(tracker.events), 2)

    def test_b3_paired_increment_av_flow_and_option_exits(self):
        # T1-02 counterexample: full drop occurs between 15:50 and 15:51, then drifts sideways until close (slightly DOWN).
        # Suppose CP_50 predicted BULL (stale before drop) and CP_51 predicted BULL, or CP_50 BEAR vs CP_51 BULL:
        # Both MUST be judged from CP_51's reference spot (6910.0) to close (6909.0 -> BEAR), so waiting drift (6920->6910)
        # MUST NOT credit CP_51 with extra accuracy!
        sess = "2026-12-15"
        t50 = _dt_et(2026, 12, 15, 15, 50)
        t51 = _dt_et(2026, 12, 15, 15, 51)
        t55 = _dt_et(2026, 12, 15, 15, 55)
        t61 = _dt_et(2026, 12, 15, 16, 1)
        end_px = 6911.0  # slight bounce after 15:51 -> BULL from 6910.0, even though BEAR from 6920.0!

        cp50 = {"checkpoint_id": "CP_50", "status": "STAGE_A_OBSERVED", "stage_b": bc.evaluate_stage_b_checkpoint(session_date_et=sess, checkpoint_id="CP_50", issued_at=t50, scheduled_dt=t50, minutes={"m49": _verified_minute(6918.0, 6921.0, 6917.5, 6920.5)}, extra_obs={}, ref_spot=6920.0, ref_spot_dt=t50 - timedelta(seconds=1), effective_missed=False)}
        cp51 = {"checkpoint_id": "CP_51", "status": "STAGE_A_OBSERVED", "minutes": {"m50": _verified_minute(6920.0, 6920.5, 6910.0, 6910.5)}, "stage_b": bc.evaluate_stage_b_checkpoint(session_date_et=sess, checkpoint_id="CP_51", issued_at=t51, scheduled_dt=t51, minutes={"m50": _verified_minute(6920.0, 6920.5, 6910.0, 6910.5)}, extra_obs={}, ref_spot=6910.0, ref_spot_dt=t51 - timedelta(seconds=1), effective_missed=False, prior_checkpoints={"CP_50": cp50})}
        cp55 = {"checkpoint_id": "CP_55", "status": "OBSERVED_PARTIAL", "stage_b": {"baseline": {"status": "UNAVAILABLE", "direction": None}, "ref_spot_usd": None}}
        cp61 = {"checkpoint_id": "CP_61", "status": "STAGE_A_OBSERVED", "stage_b": bc.evaluate_stage_b_checkpoint(session_date_et=sess, checkpoint_id="CP_61", issued_at=t61, scheduled_dt=t61, minutes={"m59": _verified_minute(6910.5, 6912.0, 6910.0, 6911.0)}, extra_obs={"last_visible_spx": {"verified": True, "price": end_px, "event_at_utc": _dt_et(2026, 12, 15, 15, 59, 59).isoformat()}}, ref_spot=end_px, ref_spot_dt=_dt_et(2026, 12, 15, 15, 59, 59), effective_missed=False, prior_checkpoints={"CP_50": cp50, "CP_51": cp51})}

        ev = bc.evaluate_multi_day_sessions([{"session_date_et": sess, "checkpoints": {"CP_50": cp50, "CP_51": cp51, "CP_55": cp55, "CP_61": cp61}, "reversals": []}])
        p50_51 = ev["paired_increments"]["CP_50->CP_51"]
        # From common CP_51 ref_spot=6910 -> end_px=6911 (BULL): CP_50 (BULL) HIT, CP_51 (BEAR) FLIPPED_WRONG!
        self.assertEqual(p50_51["early_baseline_hits_on_common_ref"], 1)
        self.assertEqual(p50_51["late_hits_on_common_ref"], 0)
        self.assertEqual(p50_51["flipped_wrong"], 1)
        # Missing CP_55 counts cleanly as one_sided_missing
        self.assertEqual(ev["paired_increments"]["CP_51->CP_55"]["one_sided_missing"], 1)

        # Offline option exit comparison (odd-lot 3 contracts: sell1_keep2 vs sell2_keep1, missing stream -> UNEVALUATED)
        t_q0 = _dt_et(2026, 12, 15, 15, 35, 0)
        q_stream = [
            {"available_at_utc": (t_q0 + timedelta(seconds=30)).isoformat(), "quote_mode": "live", "status": "VALID", "bid": 4.0, "ask": 4.2},
            {"available_at_utc": (t_q0 + timedelta(seconds=60)).isoformat(), "quote_mode": "live", "status": "VALID", "bid": 6.5, "ask": 6.7},  # +62.5% -> triggers 55% half-TP & BE arm
            {"available_at_utc": (t_q0 + timedelta(seconds=120)).isoformat(), "quote_mode": "live", "status": "VALID", "bid": 5.0, "ask": 5.2},  # < 20% drawdown from 6.5 (<=5.20)
        ]
        rules = [
            {"name": "FIXED_2M", "kind": "FIXED_TIME", "exit_at_utc": (t_q0 + timedelta(seconds=120)).isoformat()},
            {"name": "COMBO", "kind": "SCREENSHOT_COMBO", "exit_at_utc": (t_q0 + timedelta(seconds=300)).isoformat()},
        ]
        res_keep2 = bc.compare_option_exit_rules(entry_ask=4.0, quote_stream=q_stream, rules=rules, contracts=3, odd_lot_mode="sell1_keep2")
        res_keep1 = bc.compare_option_exit_rules(entry_ask=4.0, quote_stream=q_stream, rules=rules, contracts=3, odd_lot_mode="sell2_keep1")
        self.assertEqual(res_keep2["status"], "OK")
        self.assertNotEqual(res_keep2["rules"]["COMBO"]["realized_net_usd"], res_keep1["rules"]["COMBO"]["realized_net_usd"])
        # Gap in quote stream -> UNEVALUATED (never fills at threshold)
        q_bad = [*q_stream, {"available_at_utc": (t_q0 + timedelta(seconds=150)).isoformat(), "quote_mode": "snapshot", "status": "VALID", "bid": 7.0, "ask": 7.2}]
        self.assertEqual(bc.compare_option_exit_rules(entry_ask=4.0, quote_stream=q_bad, rules=rules)["status"], "UNEVALUATED")

    def test_c1_independent_votes_gex_validation_and_negative_gamma_guard(self):
        sess = "2026-12-15"
        t51 = _dt_et(2026, 12, 15, 15, 51)
        sb_neutral = {"baseline": {"status": "OK", "direction": "NEUTRAL"}}
        sb_bull = {"baseline": {"status": "OK", "direction": "BULL"}}
        fl_ok_bull = {"status": "OK", "call_premium_usd": 80_000.0, "put_premium_usd": 20_000.0}
        fl_small = {"status": "OK", "call_premium_usd": 10_000.0, "put_premium_usd": 0.0}
        gex_fresh_neg = {
            "session_date_et": sess,
            "source": "pulse_dealer_gex_live",
            "generated_at_utc": (t51 - timedelta(seconds=30)).isoformat(),
            "available_at_utc": (t51 - timedelta(seconds=29)).isoformat(),
            "call_wall": 6940.0,
            "put_wall": 6915.0,
            "zero_gamma": 6918.0,
            "near_spot_net_gex": -50_000_000.0,
            "spot_usd": 6920.0,
        }

        # Incomplete votes (<2 valid components when Flow < $50k and GEX missing) -> None
        sc_inc, gh_inc = bc.evaluate_stage_c_votes(stage_b=sb_bull, flow_health=fl_small, gex_snapshot=None, session_date_et=sess, issued_at=t51, ref_spot=6920.0)
        self.assertEqual(sc_inc["status"], "UNAVAILABLE_INCOMPLETE_VOTES")
        self.assertIsNone(sc_inc["call_score"])
        self.assertIsNone(sc_inc["put_score"])
        self.assertEqual(gh_inc["status"], "UNVERIFIED_MISSING_GEX")

        # HTTP 304 GEX rejected as stale
        gex_304 = {**gex_fresh_neg, "is_304_unmodified": True}
        sc_304, gh_304 = bc.evaluate_stage_c_votes(stage_b=sb_bull, flow_health=fl_ok_bull, gex_snapshot=gex_304, session_date_et=sess, issued_at=t51, ref_spot=6920.0)
        self.assertEqual(gh_304["status"], "UNVERIFIED_STALE_304")
        self.assertIsNone(sc_304["gex_key_level_vote"])

        # Stale >120s GEX rejected
        gex_old = {**gex_fresh_neg, "generated_at_utc": (t51 - timedelta(seconds=150)).isoformat()}
        sc_old, gh_old = bc.evaluate_stage_c_votes(stage_b=sb_bull, flow_health=fl_ok_bull, gex_snapshot=gex_old, session_date_et=sess, issued_at=t51, ref_spot=6920.0)
        self.assertEqual(gh_old["status"], "UNVERIFIED_STALE_GEX")
        self.assertIsNone(sc_old["gex_key_level_vote"])

        # Negative Gamma MUST NEVER originate direction when structure & flow are balanced!
        fl_bal = {"status": "OK", "call_premium_usd": 50_000.0, "put_premium_usd": 50_000.0}
        gex_zero_bias = {**gex_fresh_neg, "call_wall": 6930.0, "put_wall": 6910.0, "zero_gamma": 6920.0}
        sc_no_dir, _ = bc.evaluate_stage_c_votes(stage_b=sb_neutral, flow_health=fl_bal, gex_snapshot=gex_zero_bias, session_date_et=sess, issued_at=t51, ref_spot=6920.0)
        self.assertEqual(sc_no_dir["negative_gamma_amplifier"], 0)
        self.assertEqual(sc_no_dir["verdict"], "NO_EDGE")

        # With aligned direction (Struct=+30, Flow=+25, GEX=+20) and negative gamma -> +10 amplifier -> 85 vs 0!
        sc_strong, gh_ok = bc.evaluate_stage_c_votes(stage_b=sb_bull, flow_health=fl_ok_bull, gex_snapshot=gex_fresh_neg, session_date_et=sess, issued_at=t51, ref_spot=6920.0)
        self.assertEqual(gh_ok["status"], "OK")
        self.assertEqual(sc_strong["negative_gamma_amplifier"], 10)
        self.assertEqual(sc_strong["call_score"], 85)
        self.assertEqual(sc_strong["verdict"], "CALL_BIAS_RESEARCH_ONLY")

        # Zero extra REST call when PulseDeskService.poll_gex_once passively forwards SPX GEX to tail_observer!
        clock = [t51]
        dbp = self.root / "gex_tap.sqlite3"
        obs = TailObserverRuntime(db_path=dbp, session_date_et=sess, enable_scheduler=False, now_fn=lambda: clock[0], out_dir=None)
        svc = desk.PulseDeskService(db_path=self.root / "desk_gex.sqlite3", now_fn=lambda: clock[0], tail_observer=obs)
        svc.session_date_et = sess
        call_count = [0]

        def _fake_dealer_gex(api_key, *, ticker, etag=None, coordinator=None):
            call_count[0] += 1
            if call_count[0] == 2:
                return (None, '"etag1"', 99998)  # 304 Not Modified MUST NOT ingest new GEX
            return ({"data": {
                "spot_usd": 6920.0,
                "generated_at": (t51 - timedelta(seconds=10)).isoformat(),
                "summary": {"call_wall_strike_usd": 6940.0, "put_wall_strike_usd": 6915.0, "gamma_flip_usd": 6918.0, "total_gex_usd": -2e7},
            }}, '"etag1"', 99999)

        with patch("spx_pulse_desk._latest_trading_date_et", return_value=sess), patch("spx_pulse_desk.dealer_gex_live", side_effect=_fake_dealer_gex):
            svc.poll_gex_once("dummy-key")
            svc.poll_gex_once("dummy-key")
        obs.flush()
        self.assertEqual(call_count[0], 2)
        self.assertEqual(len(obs._gex_history), 1)
        obs.close()
        svc.store.close()

    def test_c2_strict_tail_discord_outbox_expiry_429_timeout_and_replay_parity(self):
        # 1) Strict NO-FALLBACK: DISCORD_SPX_WEBHOOK_URL alone MUST fail for channel="tail"!
        clean_env = {k: v for k, v in os.environ.items() if k not in ("DISCORD_TAIL_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL")}
        clean_env["DISCORD_SPX_WEBHOOK_URL"] = "https://discord.com/api/" + "webhooks/" + ("1" * 18) + "/" + ("a" * 36)
        with patch.dict(os.environ, clean_env, clear=True), patch("discord_notifier.get_secret", side_effect=lambda k: clean_env.get(k)):
            with self.assertRaises(dn.DeliveryError):
                dn.deliver_strict(
                    {"event_type": "tail_card", "session_date_et": "2026-12-15", "signal_id": "test-1"},
                    db_path=str(self.root / "disc_nf.sqlite3"),
                    channel="tail",
                )

        # 2) Full live Day-flow with Discord outbox, A/V reversal, GEX tap, clean restart & zero-network replay parity!
        sess = "2026-12-15"
        sched = te.session_checkpoints(sess)
        t50 = sched["checkpoints"]["CP_50"]["scheduled_dt"]
        clock = [sched["warmup_dt"] + timedelta(minutes=1)]
        dbp = self.root / "c2_full.sqlite3"
        disc_db = self.root / "disc_c2.sqlite3"
        tail_url = "https://discord.com/api/" + "webhooks/" + ("2" * 18) + "/" + ("t" * 36)
        sent_urls: list[str] = []

        def _opener(req, timeout=20):
            sent_urls.append(req.full_url)
            return _FakeHttpResponse({"id": f"msg-{len(sent_urls)}"})

        sec_map = {"DISCORD_TAIL_WEBHOOK_URL": tail_url}
        with patch("discord_notifier.get_secret", side_effect=lambda k: sec_map.get(k)):
            obs = TailObserverRuntime(
                db_path=dbp, session_date_et=sess, enable_scheduler=False,
                now_fn=lambda: clock[0], out_dir=None,
                enable_discord=True, discord_reversal_cards=True,
                discord_db_path=disc_db, discord_opener=_opener,
            )
            _send_verified_minute_ticks(obs, t50 - timedelta(minutes=1), [6920.0] * 59 + [6925.0], clock=clock)
            obs.ingest_gex_snapshot({
                "generated_at_utc": (t50 - timedelta(seconds=15)).isoformat(),
                "spot_usd": 6925.0, "call_wall": 6945.0, "put_wall": 6915.0, "zero_gamma": 6920.0, "near_spot_net_gex": -1e7,
            }, received_at=clock[0])
            clock[0] = t50 + timedelta(milliseconds=100)
            snap50 = obs.issue_checkpoint_now("CP_50", issued_at=clock[0])
            # CP_50 is NOT a preview card; uninterrupted m50 ticks allow CP_51 verified TWO_MIN_ALIGNED!
            _send_verified_minute_ticks(obs, t50, [6925.0] * 59 + [6930.0], clock=clock)
            clock[0] = sched["checkpoints"]["CP_51"]["scheduled_dt"] + timedelta(milliseconds=150)
            snap51 = obs.issue_checkpoint_now("CP_51", issued_at=clock[0])
            self.assertEqual(snap51["stage_b"]["comparison"]["label"], "TWO_MIN_ALIGNED")
            obs._discord_dispatcher.drain_once()
            obs.close()

            # Clean restart AFTER CP_51: hydrated CP_50/CP_51 + GEX keep exact digests & deliver post-close summary!
            clock[0] = sched["checkpoints"]["CP_51"]["scheduled_dt"] + timedelta(seconds=5)
            obs_r = TailObserverRuntime(
                db_path=dbp, session_date_et=sess, enable_scheduler=False,
                now_fn=lambda: clock[0], out_dir=None,
                enable_discord=True, discord_reversal_cards=True,
                discord_db_path=disc_db, discord_opener=_opener,
            )
            self.assertEqual(obs_r._prior_checkpoints["CP_50"]["input_digest_sha256"], snap50["input_digest_sha256"])
            self.assertEqual(obs_r._prior_checkpoints["CP_51"]["input_digest_sha256"], snap51["input_digest_sha256"])
            self.assertEqual(len(obs_r._gex_history), 1)
            obs_r.enqueue_post_close_summary()
            obs_r._discord_dispatcher.drain_once()
            obs_r.close()

        # CP_51 + post-close summary delivered strictly to tail webhook!
        self.assertEqual(len(sent_urls), 2)
        self.assertTrue(all(u.startswith(tail_url) for u in sent_urls))

        # Replay MUST be 0 Discord sends & identical live_match_all across restart!
        with patch("discord_notifier.deliver_strict", side_effect=AssertionError("Discord forbidden in replay")):
            rep = replay_session(sess, db_path=dbp, out_dir=None)
            ev = evaluate_sessions([sess], db_path=dbp)
            # CLI smoke: --test-discord (no --send) & --evaluate must run with 0 network!
            stdout_buf = io.StringIO()
            with patch("sys.stdout", stdout_buf):
                self.assertEqual(tail_cli_main(["--test-discord"]), 0)
                self.assertEqual(tail_cli_main(["--evaluate", sess, "--db", str(dbp), "--json"]), 0)
            self.assertIn("strict no-fallback", stdout_buf.getvalue())
        self.assertTrue(rep["live_match"]["CP_50"]["digest_match"])
        self.assertTrue(rep["live_match"]["CP_51"]["digest_match"])
        self.assertEqual(ev["coverage"]["CP_51"]["directional"], 1)

        # 3) Outbox handling of EXPIRED_SKIPPED, 429 RETRY_WAIT -> SENT, and network timeout -> UNCERTAIN
        ob_db = self.root / "ob_edge.sqlite3"
        with closing(TailObserverStore(ob_db)) as st:
            now_b = _dt_et(2026, 12, 15, 15, 51, 30)
            ev_ok = {"event_type": "tail_card", "title_prefix": "SPX 尾盘观察", "session_date_et": sess, "signal_id": "s-429"}
            ev_exp = {"event_type": "tail_card", "title_prefix": "SPX 尾盘观察", "session_date_et": sess, "signal_id": "s-exp"}
            ev_to = {"event_type": "tail_card", "title_prefix": "SPX 尾盘观察", "session_date_et": sess, "signal_id": "s-to"}
            with st.conn:
                for oid, payload, exp in (
                    ("o-exp", ev_exp, now_b - timedelta(seconds=10)),
                    ("o-429", ev_ok, now_b + timedelta(seconds=30)),
                    ("o-to", ev_to, now_b + timedelta(seconds=30)),
                ):
                    st.conn.execute(
                        "INSERT INTO tail_outbox VALUES (?,?,?,?,?,'PENDING',0,NULL,NULL,NULL,?,?,?)",
                        (oid, "run-1", sess, "tail_card", json.dumps(payload), now_b.isoformat(), exp.isoformat(), now_b.isoformat()),
                    )

        calls = {"n": 0}
        def _edge_opener(req, timeout=20):
            calls["n"] += 1
            body = json.loads(req.data.decode("utf-8"))
            title = json.dumps(body)
            if "s-429" in title and calls["n"] == 1:
                hdrs = Message()
                hdrs["Retry-After"] = "3"
                raise urllib.error.HTTPError(req.full_url, 429, "Rate Limited", hdrs, io.BytesIO(b"{}"))
            if "s-429" in title:
                return _FakeHttpResponse({"id": "ok-429-retry"})
            raise TimeoutError("simulated timeout")

        t_clk = [now_b]
        disp = TailDiscordDispatcher(db_path=ob_db, discord_db_path=self.root / "disc_edge.sqlite3", now_fn=lambda: t_clk[0], opener=_edge_opener)
        with patch("discord_notifier.get_secret", side_effect=lambda k: sec_map.get(k)):
            disp.drain_once()
            t_clk[0] = now_b + timedelta(seconds=4)
            disp.drain_once()  # retries ONLY o-429; NEVER retries o-to (UNCERTAIN) or o-exp (EXPIRED_SKIPPED)!

        with closing(TailObserverStore(ob_db, read_only=True)) as st:
            statuses = {str(r["outbox_id"]): str(r["status"]) for r in st.conn.execute("SELECT outbox_id, status FROM tail_outbox").fetchall()}
        self.assertEqual(statuses["o-exp"], "EXPIRED_SKIPPED")
        self.assertEqual(statuses["o-429"], "SENT")
        self.assertEqual(statuses["o-to"], "UNCERTAIN")

        # 4) LaunchAgent pulse flags stay opt-in (default unchanged; --with-tail-* appends safely)
        p_def = ms.build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", 6, 26, service="pulse")
        self.assertNotIn("--tail-observe", p_def["ProgramArguments"])
        self.assertNotIn("--tail-discord", p_def["ProgramArguments"])
        p_tail = ms.build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", 6, 26, service="pulse", with_tail_discord=True)
        self.assertIn("--tail-observe", p_tail["ProgramArguments"])
        self.assertIn("--tail-discord", p_tail["ProgramArguments"])


if __name__ == "__main__":
    unittest.main()
