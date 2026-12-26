"""Regression tests for TD-018: wide-spread stop-hold alerts, Pulse urgent delivery, and Discord hardening."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import discord_notifier
import flow_monitor
import spx_pulse_desk
from quote_health import WideSpreadHoldTracker

ET = ZoneInfo("America/New_York")


class TestWideSpreadHoldTracker(unittest.TestCase):
    def test_consecutive_threshold_retry_and_recovery(self):
        tracker = WideSpreadHoldTracker("Flow", consecutive_threshold=2, repeat_interval_seconds=300.0)
        t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)

        # First wide hold does not alert yet
        self.assertIsNone(
            tracker.observe("p1", t0, is_wide_hold=True, ticker="NVDA", contract="NVDA261224C00110000", bid=1.0, ask=1.8, roi_pct=-10.0)
        )
        # Second consecutive wide hold emits alert
        ev1 = tracker.observe("p1", t0 + timedelta(seconds=30), is_wide_hold=True, ticker="NVDA", contract="NVDA261224C00110000", bid=1.0, ask=1.8, roi_pct=-10.0)
        self.assertIsNotNone(ev1)
        self.assertEqual(ev1["event_type"], "fault")
        self.assertIn("宽价差止损挂起", ev1["embed_title"])
        self.assertIn("时间退出与现货止损仍有效", ev1["reason"])

        # Delivery failed -> mark_notified NOT called -> next cycle retries immediately!
        ev_retry = tracker.observe("p1", t0 + timedelta(seconds=60), is_wide_hold=True, ticker="NVDA", contract="NVDA261224C00110000", bid=1.0, ask=1.9, roi_pct=-12.0)
        self.assertIsNotNone(ev_retry)

        # Mark notified -> throttled within 300s
        tracker.mark_notified("p1", t0 + timedelta(seconds=60))
        self.assertIsNone(
            tracker.observe("p1", t0 + timedelta(seconds=120), is_wide_hold=True, ticker="NVDA", contract="NVDA261224C00110000", bid=1.0, ask=1.9, roi_pct=-12.0)
        )

        # Past repeat interval -> alerts again
        ev_repeat = tracker.observe("p1", t0 + timedelta(seconds=365), is_wide_hold=True, ticker="NVDA", contract="NVDA261224C00110000", bid=1.0, ask=2.0, roi_pct=-15.0)
        self.assertIsNotNone(ev_repeat)

        # Clears -> emits recovery event
        rec = tracker.observe("p1", t0 + timedelta(seconds=400), is_wide_hold=False, ticker="NVDA", contract="NVDA261224C00110000")
        self.assertIsNotNone(rec)
        self.assertEqual(rec["event_type"], "ops")
        self.assertIn("宽价差挂起恢复", rec["embed_title"])

        # Further healthy ticks stay silent
        self.assertIsNone(
            tracker.observe("p1", t0 + timedelta(seconds=430), is_wide_hold=False, ticker="NVDA", contract="NVDA261224C00110000")
        )

    def test_clear_drops_closed_position_without_recovery_spam(self):
        tracker = WideSpreadHoldTracker("GEX", consecutive_threshold=1)
        t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
        ev = tracker.observe("p1", t0, is_wide_hold=True, ticker="SPY", contract="SPY261224C00600000")
        self.assertIsNotNone(ev)
        tracker.mark_notified("p1", t0)
        tracker.clear("p1")
        self.assertIsNone(tracker.observe("p1", t0 + timedelta(seconds=30), is_wide_hold=False, ticker="SPY", contract="SPY261224C00600000"))


class TestFlowPublishMarksWideHold(unittest.TestCase):
    def test_flow_wide_hold_marks_notified_only_after_success(self):
        tracker = WideSpreadHoldTracker("Flow", consecutive_threshold=2, repeat_interval_seconds=300.0)
        health = flow_monitor.QuoteHealth("Flow")
        t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
        rows = [{"position_id": "FLOW-1", "ledger": "MAIN", "ticker": "NVDA", "contract_symbol": "NVDA261224C00110000"}]
        result = {
            "shadow_events": [],
            "fresh_ids": ["FLOW-1"],
            "ages": {"FLOW-1": 1.0},
            "wide_holds": {"FLOW-1": {"ticker": "NVDA", "contract": "NVDA261224C00110000", "bid_usd": 1.0, "ask_usd": 2.0, "roi_pct": -5.0}},
        }
        sent = []
        def fail_once(ev, channel=None):
            sent.append((ev["event_type"], channel, len(sent)))
            return False if len(sent) == 1 else True

        with patch.object(flow_monitor, "_safe_deliver", side_effect=fail_once):
            flow_monitor._publish_marks(result, rows, health, t0, True, False, tracker)
            self.assertEqual(len(sent), 0)  # count=1 < 2
            flow_monitor._publish_marks(result, rows, health, t0 + timedelta(seconds=30), True, False, tracker)
            self.assertEqual(len(sent), 1)  # failed send
            flow_monitor._publish_marks(result, rows, health, t0 + timedelta(seconds=60), True, False, tracker)
            self.assertEqual(len(sent), 2)  # retried immediately and succeeded!
            flow_monitor._publish_marks(result, rows, health, t0 + timedelta(seconds=90), True, False, tracker)
            self.assertEqual(len(sent), 2)  # now throttled!


class TestPulseUrgentAndWideHoldAlerts(unittest.TestCase):
    def test_pulse_urgent_alert_does_not_throttle_on_failure_and_logs(self):
        with tempfile.TemporaryDirectory() as tmp:
            svc = spx_pulse_desk.PulseDeskService(
                db_path=Path(tmp) / "desk.sqlite3",
                enable_discord=True,
                enable_ignition=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3.sqlite3",
            )
            try:
                t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
                fake_pos = {"id": "RES-1", "session_date_et": "2026-12-24", "ticker": "SPX", "contract_symbol": "SPXW261224C06000000"}
                fake_ev = {
                    "status": "SHADOW_URGENT_REVIEW",
                    "simulation_id": "RES-1",
                    "contract_symbol": "SPXW261224C06000000",
                    "reason": "missing closing bid quote",
                }
                err_buf = io.StringIO()
                with (
                    patch.object(svc.t3_book, "open_position", return_value=fake_pos),
                    patch.object(svc, "_fetch_single_option_quote", return_value=None),
                    patch.object(svc.t3_book, "mark_open_position", return_value=fake_ev),
                    patch.object(spx_pulse_desk, "deliver_event", side_effect=RuntimeError("boom")) as mock_del,
                    redirect_stderr(err_buf),
                ):
                    svc.maybe_mark_t3_shadow(t0)
                    self.assertIsNone(svc._last_t3_urgent_at)
                    self.assertIn("T3_URGENT_DISCORD_FAILED", err_buf.getvalue())
                    self.assertEqual(mock_del.call_count, 1)

                # Subsequent call retries and only sets _last_t3_urgent_at after success
                with (
                    patch.object(svc.t3_book, "open_position", return_value=fake_pos),
                    patch.object(svc, "_fetch_single_option_quote", return_value=None),
                    patch.object(svc.t3_book, "mark_open_position", return_value=fake_ev),
                    patch.object(spx_pulse_desk, "deliver_event", return_value="sent") as mock_del,
                ):
                    svc.maybe_mark_t3_shadow(t0 + timedelta(seconds=30))
                    self.assertEqual(svc._last_t3_urgent_at, t0 + timedelta(seconds=30))
                    self.assertEqual(mock_del.call_count, 1)
                    # Throttled within 300s
                    svc.maybe_mark_t3_shadow(t0 + timedelta(seconds=60))
                    self.assertEqual(mock_del.call_count, 1)
            finally:
                svc.store.close()
                if svc.t3_book:
                    svc.t3_book.close()

    def test_pulse_wide_hold_alert_emitted_after_two_ticks(self):
        with tempfile.TemporaryDirectory() as tmp:
            svc = spx_pulse_desk.PulseDeskService(
                db_path=Path(tmp) / "desk.sqlite3",
                enable_discord=True,
                enable_ignition=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3.sqlite3",
            )
            try:
                t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
                fake_pos = {"id": "RES-1", "session_date_et": "2026-12-24", "ticker": "SPX", "contract_symbol": "SPXW261224C06000000"}
                hold_ev = {
                    "status": "SHADOW_HOLD",
                    "simulation_id": "RES-1",
                    "ticker": "SPX",
                    "contract_symbol": "SPXW261224C06000000",
                    "hold_reason": "HOLD_STOPS_ON_HOLD",
                    "bid_usd": 5.0,
                    "ask_usd": 8.0,
                    "roi_pct": -10.0,
                }
                with (
                    patch.object(svc.t3_book, "open_position", return_value=fake_pos),
                    patch.object(svc, "_fetch_single_option_quote", return_value=None),
                    patch.object(svc.t3_book, "mark_open_position", return_value=hold_ev),
                    patch.object(spx_pulse_desk, "deliver_event", return_value="sent") as mock_del,
                ):
                    svc.maybe_mark_t3_shadow(t0)
                    self.assertEqual(mock_del.call_count, 0)
                    svc.maybe_mark_t3_shadow(t0 + timedelta(seconds=15))
                    self.assertEqual(mock_del.call_count, 1)
                    self.assertEqual(mock_del.call_args.kwargs["channel"], "ops")
                    self.assertIn("宽价差止损挂起", mock_del.call_args.args[0]["embed_title"])
            finally:
                svc.store.close()
                if svc.t3_book:
                    svc.t3_book.close()


class TestDiscordNotifierHardening(unittest.TestCase):
    def test_strict_channel_blocks_fallback_and_non_strict_warns(self):
        spx_url = "https://discord.com/api/webhooks/101/spx-token"
        with tempfile.TemporaryDirectory() as tmp:
            missing_env = Path(tmp) / "missing.env"
            with (
                patch("secrets_loader.DEFAULT_ENV_PATH", missing_env),
                patch("secrets_loader.read_keychain", return_value=None),
                patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL": spx_url}, clear=True),
            ):
                with self.assertRaisesRegex(discord_notifier.DeliveryError, "DISCORD_OPS_WEBHOOK_URL"):
                    discord_notifier._webhook_url("ops", strict=True)
                err_buf = io.StringIO()
                with redirect_stderr(err_buf):
                    resolved = discord_notifier._webhook_url("ops", strict=False)
                self.assertEqual(resolved, spx_url)
                self.assertIn("falling back to DISCORD_SPX_WEBHOOK_URL", err_buf.getvalue())

    def test_deliver_uses_begin_immediate_and_prevents_duplicate_send(self):
        spx_url = "https://discord.com/api/webhooks/101/spx-token"
        calls = []
        def opener(req, timeout=20):
            calls.append(req.full_url)
            return io.BytesIO(b'{"id":"msg-1"}')
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "discord.sqlite3")
            missing_env = Path(tmp) / "missing.env"
            with (
                patch("secrets_loader.DEFAULT_ENV_PATH", missing_env),
                patch("secrets_loader.read_keychain", return_value=None),
                patch.dict("os.environ", {"DISCORD_SPX_WEBHOOK_URL": spx_url}, clear=True),
            ):
                ev = {"event_type": "ops", "signal_id": "s1", "session_date_et": "2026-12-24", "reason": "test"}
                self.assertEqual(discord_notifier.deliver(ev, db_path=db, opener=opener), "sent")
                self.assertEqual(discord_notifier.deliver(ev, db_path=db, opener=opener), "already_recorded_or_uncertain")
                self.assertEqual(len(calls), 1)
            with sqlite3.connect(db) as conn:
                status = conn.execute("SELECT status FROM deliveries").fetchone()[0]
            self.assertEqual(status, "sent")


if __name__ == "__main__":
    unittest.main()
