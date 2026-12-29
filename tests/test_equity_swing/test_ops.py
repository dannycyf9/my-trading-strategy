"""Offline checks for monitor health cards, separate from setup delivery."""
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
from io import BytesIO, StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import discord_notifier
from equity_swing import live_monitor
from equity_swing.data import ET
from equity_swing.ops import WatchOps
from equity_swing.snapshot import Unverified


DAY = date(2026, 12, 29)


class Morning(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 29, 9, 25, tzinfo=ET).astimezone(tz)


class WatchOpsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.args = ["--watch", "--discord", "--send", "--max-cycles", "1", "--state-dir", tmp.name]
        self.pre = {
            "funnel": {"classified": 2, "history_complete": 2, "ep_pool": 1, "vol_gate_computable": 1},
            "day": str(DAY), "feed": "IEX", "snapshot_id": f"IEX-{DAY}", "regime": "RISK_ON",
            "sources": {}, "ep_pool": ("example",), "cache_hit": False,
        }
        self.waiting = {"status": "WAITING_FOR_OPEN", "entry_locked": False, "positions": [], "reservations": []}
        self.events = []
        def send(event, **kwargs):
            self.events.append((event, kwargs))
            return "sent"
        self.delivery = patch("equity_swing.ops.deliver", side_effect=send)
        self.mock_send = self.delivery.start()
        self.addCleanup(self.delivery.stop)

    def run_cli(self, args=None):
        self.out, self.err = StringIO(), StringIO()
        with patch.object(live_monitor, "datetime", Morning), patch.object(live_monitor.signal, "signal"), \
                patch.object(live_monitor, "configure_rotating_logger"), \
                redirect_stdout(self.out), redirect_stderr(self.err):
            return live_monitor.main(self.args if args is None else args)

    def test_preopen_success_only_after_ledger_check(self):
        with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket", return_value=self.pre), \
                patch.object(live_monitor.EquitySwingMonitor, "_session_evidence", return_value=({"example"}, set(), ())):
            self.assertEqual(self.run_cli(), 0)
        (event, route), = self.events
        self.assertEqual(route, {"channel": "ops", "strict_channel": True})
        self.assertIn("启动成功", event["embed_title"])
        self.assertIn("待开盘核实", event["reason"])
        self.assertIn("日线 2/2", event["reason"])
        self.assertIn("持仓 0", event["reason"])
        self.assertEqual(discord_notifier.build_payload(event)["allowed_mentions"], {"parse": []})

    def test_empty_portfolio_budget_failure_and_secondary_restore_error(self):
        with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket",
                          side_effect=Unverified("BUDGET_BLOCKED:ACCOUNT_BUDGET_UNVERIFIED")):
            self.assertEqual(self.run_cli(), 1)
            with patch.object(live_monitor, "restore_latest_portfolio", side_effect=ValueError("private")):
                with self.assertRaises(ValueError):
                    self.run_cli()
        self.assertEqual(len(self.events), 2)
        for event, route in self.events:
            self.assertEqual(event["event_type"], "fault")
            self.assertIn("启动失败", event["embed_title"])
            self.assertIn("ACCOUNT_BUDGET_UNVERIFIED", event["reason"])
            self.assertNotIn("private", str(event))

    def test_ledger_failure_no_false_ready_or_raw_error(self):
        with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket", return_value=self.pre), \
                patch.object(live_monitor, "restore_latest_portfolio", side_effect=ValueError("private")):
            with self.assertRaises(ValueError):
                self.run_cli()
        (event, _), = self.events
        self.assertIn("启动失败", event["embed_title"])
        self.assertNotIn("private", str(event))

    def test_holiday_before_data_and_only_explicit_live_watch(self):
        holiday = ["--date", "2026-12-25"]
        with patch.object(live_monitor, "AlpacaBudgetCoordinator", side_effect=AssertionError):
            for flags in (["--watch"], ["--once", "--discord", "--send"], ["--watch", "--discord"]):
                self.assertEqual(self.run_cli(flags + holiday), 0)
            self.assertIn("ops_preview", self.out.getvalue())
            self.assertFalse(self.events)
            self.assertEqual(self.run_cli(self.args + holiday), 0)
        (event, _), = self.events
        self.assertEqual(event["session_date_et"], "2026-12-25")
        self.assertIn("休市", event["embed_title"])

    def test_partial_history_and_post_open_evidence_warning_only_once(self):
        ops = WatchOps(DAY, "iex", send=True)
        self.pre["cache_hit"] = True
        self.pre["funnel"]["history_complete"] = 1
        with redirect_stderr(StringIO()):
            ops.observe(self.pre, self.waiting, set)
            ops.observe(self.pre, self.waiting, set)
            opened = dict(self.waiting, status="OK", pool_normal=0, pool_basis=0)
            for _ in range(3):
                ops.observe(self.pre, opened, None)
            ops.observe(self.pre, dict(opened, stale_symbols=1), None)
            ops.observe(self.pre, dict(opened, entry_locked=True), None)
        first, second, third, fourth = [e for e, _ in self.events]
        self.assertIn("降级", first["embed_title"])
        self.assertIn("未重新验证 Alpaca 连接", first["reason"])
        self.assertIn("股本证明不足", first["reason"])
        self.assertNotIn("正常开盘证明不足", first["reason"])
        self.assertIn("正常开盘证明不足", second["reason"])
        self.assertIn("过期", third["reason"])
        self.assertIn("账本已锁", fourth["reason"])

    def test_unavailable_webhook_does_not_stop_monitor(self):
        self.mock_send.side_effect = RuntimeError("private")
        with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket", return_value=self.pre):
            self.assertEqual(self.run_cli(), 0)
        self.assertIn("DELIVERY_UNCONFIRMED", self.err.getvalue())
        self.assertNotIn("private", self.err.getvalue())

    def test_auth_halt_and_budget_retry_never_report_ready(self):
        for code, label in (("HTTP_403_AUTH_HALT", "启动失败"), ("HTTP_429_RATE_LIMITED", "受阻")):
            with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket", return_value=self.pre), \
                    patch.object(live_monitor.EquitySwingMonitor, "run_cycle", side_effect=Unverified(code)):
                self.assertEqual(self.run_cli(), 1)
            (event, _), = self.events
            self.assertIn(label, event["embed_title"])
            self.assertIn(code, event["reason"])
            self.events.clear()

    def test_fee_mismatch_and_initialization_errors(self):
        with patch.object(live_monitor, "AlpacaBudgetCoordinator", side_effect=OSError("private")):
            with self.assertRaises(OSError):
                self.run_cli()
        with patch.object(live_monitor.EquitySwingMonitor, "prepare_premarket", return_value=self.pre), \
                patch.object(live_monitor, "restore_latest_portfolio", side_effect=ValueError("fee schedule digest mismatch")):
            with self.assertRaises(ValueError):
                self.run_cli()
        init, ledger = [e for e, _ in self.events]
        self.assertEqual(init["event_type"], "fault")
        self.assertNotIn("private", str(init))
        self.assertIn("费用表", ledger["reason"])

    def test_busy_lock_retry_then_ready_and_fatal_exit(self):
        ops = WatchOps(DAY, "iex", send=True)
        with redirect_stderr(StringIO()):
            ops.observe(self.pre, {"status": "WRITER_LOCK_HELD"}, None)
            ops.failure(Unverified("HTTP_429_RATE_LIMITED"), retrying=True)
            ops.observe(self.pre, self.waiting, lambda: {"example"})
            ops.failure(Unverified("HTTP_403_AUTH_HALT"))
        titles = [e["embed_title"] for e, _ in self.events]
        self.assertEqual(len(titles), 4)
        self.assertIn("受阻", titles[0])
        self.assertIn("受阻", titles[1])
        self.assertIn("成功", titles[2])
        self.assertIn("异常退出", titles[3])

    def test_real_dedup_and_strict_missing_ops_never_fallback(self):
        calls = []
        def opener(request, timeout):
            calls.append(json.loads(request.data))
            return BytesIO(b'{"id":"ok"}')
        def local(event, **kwargs):
            return discord_notifier.deliver(event, db_path=str(self.root / "ops.db"), opener=opener, **kwargs)
        self.mock_send.side_effect = local
        with patch.object(discord_notifier, "get_secret", return_value=None) as secret, redirect_stderr(StringIO()):
            WatchOps(DAY, "iex", send=True).closed()
            secret.assert_called_once_with("DISCORD_OPS_WEBHOOK_URL")
            self.assertFalse(calls)
        with patch.object(discord_notifier, "_webhook_url", return_value="https://example.invalid"), \
                redirect_stderr(StringIO()):
            for d in (DAY, DAY, DAY + timedelta(days=1)):
                WatchOps(d, "iex", send=True).observe(self.pre, self.waiting, lambda: {"example"})
        self.assertEqual(len(calls), 2)
