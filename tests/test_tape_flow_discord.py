import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import discord_notifier
from tape_research import pool_watch
from tape_research.flow_discord import FlowAlerts, configure, enabled_since, recent
from tape_research.flow_replacement import Replacement
from tape_research.pool import Pool
from tests.test_tape_pool import O, SYM, admit, quote


class FlowTest(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        root = Path(td.name)
        self.pool, self.switch, self.delivery = root/"pool.sqlite3", root/"enabled", root/"deliveries.sqlite3"
        self.p = Pool(self.pool)
        self.addCleanup(self.p.db.close)
        Replacement(self.p, None)
        with self.p.db:
            self.p.db.execute("INSERT INTO signal_evidence VALUES('a',250000,680,301,300,1)")
        self.now = O+6
        self.worker = self.make_worker()
        self.send = Mock(return_value={"status": "sent"})
        mock = patch("tape_research.flow_discord.deliver_strict", self.send)
        mock.start()
        self.addCleanup(mock.stop)

    def make_worker(self):
        return FlowAlerts(self.pool, self.switch, self.delivery, lambda: self.now)

    def enable(self):
        self.switch.write_text(str(O))

    def test_watcher_wakes_worker_after_tick_and_stops_at_close(self):
        order = []
        with (patch.object(pool_watch, "HOME", self.pool.parent),
              patch.object(pool_watch, "time") as clock,
              patch.object(pool_watch, "Sidecar"),
              patch.object(pool_watch, "publish"),
              patch.object(pool_watch, "tick", side_effect=lambda *a, **kw: order.append("tick")),
              patch("tape_research.flow_replacement.exclusive"),
              patch("tape_research.flow_discord.FlowAlerts") as factory):
            clock.time.side_effect = [O+5, O+6, O+390*60]
            worker = factory.return_value
            worker.thread.start.side_effect = lambda: order.append("start")
            worker.wake.set.side_effect = lambda: order.append("wake")
            worker.close.side_effect = lambda: order.append("close")
            pool_watch.run(True, replace_flow=True)
            factory.assert_called_once_with(self.pool)
            self.assertEqual(order, ["start", "tick", "wake", "close"])
        self.send.assert_not_called()

    def test_strict_opt_in(self):
        with self.assertRaises(ValueError):
            configure("enable", self.switch)
        with patch("discord_notifier.get_secret", return_value=None) as lookup:
            with self.assertRaises(discord_notifier.DeliveryError):
                configure("enable", self.switch, send=True)
            lookup.assert_called_once_with("DISCORD_FLOW_WEBHOOK_URL")
        self.assertIsNone(enabled_since(self.switch))
        with patch("tape_research.flow_discord._strict_webhook_url") as check:
            self.assertTrue(configure("enable", self.switch, send=True))
            check.assert_called_once_with("flow")
        self.assertIsNone(configure("disable", self.switch))

    def test_only_committed_primary_entry_and_exit(self):
        admit(self.p)
        self.worker.poll()
        self.send.assert_not_called()
        self.enable()
        before = self.pool.read_bytes()
        self.worker.poll()
        self.worker.poll()
        self.assertEqual(self.pool.read_bytes(), before)
        self.assertEqual(self.send.call_count, 1)
        entry = self.send.call_args.args[0]
        self.assertEqual(entry["event_type"], "shadow_open")
        self.assertEqual(self.send.call_args.kwargs["channel"], "flow")
        payload = discord_notifier.build_payload(entry)
        self.assertEqual(payload["allowed_mentions"]["parse"], [])
        self.assertIn(SYM, str(payload))
        self.assertIn("未下单", str(payload))
        self.assertIn("$250,000", str(payload))
        for off, mid in [(15, 20), (75, 17.5)]:
            self.now = O+off
            self.p.step(self.now, quote(self.now, mid), self.now)
            self.worker.poll()
        self.assertEqual(self.send.call_count, 1)
        self.now = O+135
        self.p.step(self.now, quote(self.now, 15.5), self.now)
        self.worker.poll()
        self.assertEqual(self.send.call_count, 2)
        close = self.send.call_args.args[0]
        self.assertEqual(close["event_type"], "shadow_close")
        self.assertEqual(close["realized_pnl_usd"], 1057.4)
        self.assertIn("追踪止盈", str(discord_notifier.build_payload(close)))
        self.assertEqual(entry["signal_id"], close["signal_id"])

    def test_no_backfill_or_stale_entry(self):
        admit(self.p)
        self.assertFalse(recent(self.pool, O+6, self.now))
        self.enable()
        self.now = O+95
        self.worker.poll()
        self.send.assert_not_called()
        self.assertFalse(self.delivery.exists())

    def test_only_exit_when_already_stopped(self):
        self.enable()
        admit(self.p)
        self.now = O+15
        self.p.step(self.now, quote(self.now, 7.5), self.now)
        self.worker.poll()
        self.assertEqual(self.send.call_count, 1)
        self.assertIn("硬止损", str(self.send.call_args.args[0]))
        self.assertEqual(self.send.call_args.args[0]["event_type"], "shadow_close")

    def test_rate_limit_and_disable(self):
        self.enable()
        admit(self.p)
        self.send.side_effect = [{"status": "rate_limited", "retry_after_raw": "8"}, {"status": "sent"}]
        self.worker.poll()
        self.now += 7
        self.worker.poll()
        self.assertEqual(self.send.call_count, 1)
        self.now += 1
        configure("disable", self.switch)
        self.worker.poll()
        self.assertEqual(self.send.call_count, 1)
        self.enable()
        self.worker.poll()
        self.assertEqual(self.send.call_count, 2)

    def verify_dedup(self, opener):
        self.enable()
        admit(self.p)
        self.send.side_effect = lambda *args, **kw: discord_notifier.deliver_strict(*args, opener=opener, **kw)
        with patch("discord_notifier._strict_webhook_url", return_value="https://example.invalid/"):
            self.worker.poll()
            self.make_worker().poll()
        self.assertEqual(opener.call_count, 1)
        db = sqlite3.connect(self.delivery)
        self.addCleanup(db.close)
        return db.execute("SELECT status FROM deliveries").fetchone()[0]

    def test_persistent_dedup(self):
        opener = Mock(return_value=io.BytesIO(json.dumps({"id": "123"}).encode()))
        self.assertEqual(self.verify_dedup(opener), "sent")

    def test_timeout_no_blind_retry(self):
        self.assertEqual(self.verify_dedup(Mock(side_effect=TimeoutError)), "sending")
