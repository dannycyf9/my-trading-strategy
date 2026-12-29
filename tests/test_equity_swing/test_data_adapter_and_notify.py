"""Stage 4 unit tests for offline data_adapter, notify, and multi-setup runner."""
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from fractions import Fraction as F
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

from equity_swing.data import ET, LAG, STEP, Bar, Session
from equity_swing.data_adapter import (
    AlpacaBudgetCoordinator,
    SnapshotStore,
    assert_homogeneous_feed,
    check_delayed_feed_ttl,
    parse_alpaca_bars_pages,
)
from equity_swing.engine import Portfolio
from equity_swing.execution import Costs
from equity_swing.notify import (
    DISCORD_CHANNEL_LABEL,
    EquitySwingNotifier,
    NotificationEvent,
    build_discord_payload,
    event_from_daily_row,
    event_from_long_signal,
    event_from_portfolio_event,
    event_from_short_event,
    event_from_short_signal,
)
from equity_swing.portfolio import Print
from equity_swing.runner import demo as runner_demo
from equity_swing.short_obs import ShortObservationBook, VWAPBar, parabolic_short_confirmation
from equity_swing.snapshot import Revision, Source, Unverified
from equity_swing.strategy import Intent


class DataAdapterNotifyAndRunnerTests(unittest.TestCase):
    def test_tc06_tc07_feed_homogeneity_and_derived_rejection(self) -> None:
        self.assertEqual(assert_homogeneous_feed(["sip", "SIP"]), "SIP")
        with self.assertRaisesRegex(Unverified, "MIXED_FEED"):
            assert_homogeneous_feed(["IEX", "SIP"])
        with self.assertRaisesRegex(Unverified, "DERIVED_FEED_DISALLOWED"):
            assert_homogeneous_feed(["SPY_TO_SPX_SCALED"])
        with self.assertRaisesRegex(Unverified, "EMPTY_FEED"):
            assert_homogeneous_feed([])

    def test_tc08_delayed_feed_ttl(self) -> None:
        t0 = datetime(2026, 12, 28, 15, 0, tzinfo=timezone.utc)
        self.assertEqual(check_delayed_feed_ttl(t0, t0 + timedelta(seconds=300)), "ELIGIBLE")
        self.assertEqual(check_delayed_feed_ttl(t0, t0 + timedelta(seconds=301)), "LABEL_ONLY_TTL_EXPIRED")
        with self.assertRaisesRegex(Unverified, "FUTURE_TIMESTAMP"):
            check_delayed_feed_ttl(t0, t0 - timedelta(seconds=1))

    def test_tc09_pagination_and_duplicate_conflict_checks(self) -> None:
        b1 = {"t": "2026-12-28T14:30:00Z", "o": "100", "h": "102", "l": "99", "c": "101", "v": 1000}
        b2 = {"t": "2026-12-28T14:35:00Z", "o": "101", "h": "103", "l": "100", "c": "102", "v": 2000}
        pages = [
            {"bars": [b1], "next_page_token": "tok1"},
            {"bars": [b1, b2], "next_page_token": None},  # exact duplicate deduplicates cleanly
        ]
        with self.assertRaisesRegex(Unverified, "PAGINATION_TRUNCATED"):
            parse_alpaca_bars_pages(pages[:1], expected_feed="SIP")
        with self.assertRaisesRegex(Unverified, "MIXED_FEED"):
            parse_alpaca_bars_pages([{"bars": [{**b1, "feed": "IEX"}]}], expected_feed="SIP")
        merged = parse_alpaca_bars_pages(pages, expected_feed="SIP")
        self.assertEqual(len(merged), 2)

        # Cyclic token rejected.
        with self.assertRaisesRegex(Unverified, "PAGINATION_CYCLE"):
            parse_alpaca_bars_pages(
                [
                    {"bars": [b1], "next_page_token": "loop"},
                    {"bars": [b2], "next_page_token": "loop"},
                ],
                expected_feed="SIP",
            )

        # Missing or negative volume rejected (never defaults to 0).
        bad_vol = dict(b1)
        del bad_vol["v"]
        with self.assertRaisesRegex(Unverified, "INVALID_OR_MISSING_VOLUME"):
            parse_alpaca_bars_pages([{"bars": [bad_vol], "next_page_token": None}], expected_feed="SIP")

        # Duplicate timestamp with conflicting volume rejected.
        b1_diff_v = dict(b1, v=1001)
        with self.assertRaisesRegex(Unverified, "DUPLICATE_TIMESTAMP_CONFLICT"):
            parse_alpaca_bars_pages(
                [{"bars": [b1, b1_diff_v], "next_page_token": None}],
                expected_feed="SIP",
            )

    def test_tc43_snapshot_store_and_budget_coordinator(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(Path(tmp) / "snaps", min_free_bytes=1024)
            p = store.write_json("day/a.json", {"ok": True})
            self.assertEqual(store.read_json("day/a.json"), {"ok": True})
            self.assertTrue(p.exists())

            tiny_guard = SnapshotStore(Path(tmp) / "snaps2", min_free_bytes=10**18)
            with self.assertRaisesRegex(Unverified, "LOW_DISK_SPACE"):
                tiny_guard.write_json("day/b.json", {"ok": False})

            rolling = AlpacaBudgetCoordinator(Path(tmp) / "rolling.sqlite3", rpm_limit=10)
            self.assertEqual(rolling.effective_rpm, 7)
            for _ in range(7):
                self.assertTrue(rolling.acquire(now_epoch=59.9)[0])
            self.assertFalse(rolling.acquire(now_epoch=60.1)[0])
            self.assertTrue(rolling.acquire(now_epoch=120)[0])
            coord = AlpacaBudgetCoordinator(Path(tmp) / "budget.sqlite3", rpm_limit=200, headroom_pct=0.20)
            self.assertEqual(coord.effective_rpm, 160)
            t_now = 1_800_000_000.0
            self.assertEqual(coord.acquire(now_epoch=t_now), (True, "ACQUIRED"))

            # HTTP-date Retry-After sets cooldown.
            future_dt = datetime.fromtimestamp(t_now + 30, tz=timezone.utc)
            self.assertEqual(
                coord.record_response(429, format_datetime(future_dt), now_epoch=t_now),
                "COOLDOWN_SET",
            )
            self.assertEqual(coord.acquire(now_epoch=t_now + 5), (False, "COOLDOWN_ACTIVE"))
            self.assertEqual(coord.acquire(now_epoch=t_now + 35), (True, "ACQUIRED"))

            # Integer Retry-After sets cooldown.
            self.assertEqual(coord.record_response(429, "10", now_epoch=t_now + 40), "COOLDOWN_SET")
            self.assertEqual(coord.acquire(now_epoch=t_now + 45), (False, "COOLDOWN_ACTIVE"))

            # Missing Retry-After halts batch.
            self.assertEqual(
                coord.record_response(429, None, now_epoch=t_now + 60),
                "HTTP_429_MISSING_RETRY_AFTER",
            )
            self.assertEqual(coord.acquire(now_epoch=t_now + 120), (False, "HTTP_429_MISSING_RETRY_AFTER"))

            # 401/403 halts globally; explicit clear_halt() restores acquire.
            coord2 = AlpacaBudgetCoordinator(Path(tmp) / "budget2.sqlite3")
            self.assertEqual(coord2.record_response(403, now_epoch=t_now), "HTTP_403_AUTH_HALT")
            self.assertEqual(coord2.acquire(now_epoch=t_now + 60), (False, "HTTP_403_AUTH_HALT"))
            cleared = coord2.clear_halt()
            self.assertIsNone(cleared["global_halt_reason"])
            self.assertEqual(coord2.acquire(now_epoch=t_now + 60), (True, "ACQUIRED"))

    def test_tc41_notify_isolation_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "notify.sqlite3"
            off = EquitySwingNotifier(db, send_enabled=False)
            ev = NotificationEvent("r1", "qstock_long", "tid#2", "exit_fill", "equity_swing", "partial 1", "ord-1")
            res = off.dispatch(ev)
            self.assertEqual(res["status"], "DISABLED")
            self.assertEqual(res["webhook_env_key"], "DISCORD_EQUITY_SWING_WEBHOOK_URL")

            # SPX channel strictly forbidden (no fallback).
            with self.assertRaisesRegex(ValueError, "DISALLOWED_CHANNEL"):
                off.dispatch(NotificationEvent("r1", "qstock_long", "tid#1", "signal", "spx", "nope"))

            # Fill without broker_order_id blocked.
            with self.assertRaisesRegex(ValueError, "FILL_REQUIRES_BROKER_ORDER_ID"):
                off.dispatch(NotificationEvent("r1", "qstock_long", "tid#2", "filled", "equity_swing", "bad"))

            # Distinct partial exits never collide; exact duplicate suppressed.
            on = EquitySwingNotifier(db, send_enabled=True)
            self.assertEqual(on.dispatch(ev)["status"], "RECORDED_DRY_RUN")
            self.assertEqual(on.dispatch(ev)["status"], "DUPLICATE_SUPPRESSED")
            ev2 = NotificationEvent("r1", "qstock_long", "tid#3", "exit_fill", "equity_swing", "partial 2", "ord-2")
            self.assertEqual(on.dispatch(ev2)["status"], "RECORDED_DRY_RUN")

    def test_qullamaggie_payload_badges_and_event_builders(self) -> None:
        s1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
        t0950 = s1.start.replace(hour=9, minute=50)
        d0950 = t0950 + LAG
        t0955 = s1.start.replace(hour=9, minute=55)
        t1000 = s1.start.replace(hour=10, minute=0)
        src = Source(snapshot="n-snap", security="SEC_A", symbol="NVDA", frame="5Min", feed="SYNTHETIC_SIP")

        # Long BREAKOUT signal -> never claims fill, includes #qullamaggie-setup & synthetic badge.
        intent = Intent(
            decision=d0950, slot=t0955, ref=F(50), stop=F(48),
            adr=F(6, 100), pivot=F(49), pace=F(2), lengths=(10,),
        )
        sig_ev = event_from_long_signal("r-sig", "SEC_A", "NVDA", intent, synthetic=True)
        payload = build_discord_payload(sig_ev)
        self.assertEqual(payload["allowed_mentions"], {"parse": []})
        self.assertNotIn("discord", payload["username"].lower())
        self.assertNotIn("clyde", payload["username"].lower())
        embed = payload["embeds"][0]
        self.assertIn("【合成演练】", embed["title"])
        self.assertIn("仅研究信号｜未下单", embed["footer"]["text"])
        self.assertIn(DISCORD_CHANNEL_LABEL, embed["footer"]["text"])
        self.assertNotIn("券商确认成交", embed["footer"]["text"])

        # Real Portfolio -> OPEN, exit, REBASE, daily summary, UNKNOWN_MARK fault.
        port = Portfolio(run_id="r-port", costs=Costs(bps=0))
        port.start_session(s1)
        port.reserve_slot(
            {"regime": "RISK_ON", "signals": {"SEC_A": intent}, "sources": {"SEC_A": src},
             "ranks": {"SEC_A": (1, 1, 1)}, "population": 10},
            d0950,
        )
        port.execute_slot(s1, t0955, {"SEC_A": Print(src, t0955, F(50))})
        open_ev = event_from_portfolio_event("r-port", port.ledger, port.events[0], symbol="NVDA", setup="BREAKOUT")
        self.assertIsNotNone(open_ev)
        self.assertEqual(open_ev.event_type, "shadow_open")
        open_payload = build_discord_payload(open_ev)
        self.assertIn("本地模拟｜非券商订单", open_payload["embeds"][0]["footer"]["text"])
        self.assertIsNone(event_from_portfolio_event("r-port", port.ledger, {"reason": "REBASE"}))

        port.settle_bar(
            s1, t0955,
            {"SEC_A": (Revision(src, t0955, t1000 + LAG, Bar(F(50), F(51), F(47), F(49), 10_000)),)},
            t1000 + LAG,
        )
        close_ev = event_from_portfolio_event("r-port", port.ledger, port.events[1], symbol="NVDA", setup="BREAKOUT")
        self.assertIsNotNone(close_ev)
        self.assertEqual(close_ev.event_type, "shadow_close")
        self.assertIn("-$", build_discord_payload(close_ev)["embeds"][0]["title"])

        row_ok = port.mark_close(s1, {}, {})
        daily_ok = event_from_daily_row("r-port", port.ledger, row_ok, open_count=0)
        self.assertEqual(daily_ok.event_type, "daily_summary")
        daily_fault = event_from_daily_row(
            "r-port", port.ledger,
            {"day": s1.start.date(), "status": "UNKNOWN_MARK", "cash": F(25000), "unsettled": F(0), "equity": None, "delta": None},
            open_count=1,
        )
        self.assertEqual(daily_fault.event_type, "fault")
        self.assertIn("故障告警｜需人工核查", build_discord_payload(daily_fault)["embeds"][0]["footer"]["text"])

        # Real ShortObservationBook -> PARABOLIC_SHORT signal, SHORT_OPEN, cover, BORROW_FEE ignored.
        rows = [Bar(F(40), F(41), F(39), F(40), 1_000_000) for _ in range(144)]
        for c in (F(40), F(41), F(42), F(43), F(44), F(45), F(46), F(48), F(54), F(62), F(72)):
            rows.append(Bar(c - F(1), c + F(1), c - F(1), c, 2_000_000))
        short_bars = [
            VWAPBar(F(72), F(74), F(71), F(72), 500_000, F(72)),
            VWAPBar(F(72), F(72), F(69), F(70), 600_000, F(70)),
        ]
        sh_intent = parabolic_short_confirmation(s1, tuple(rows), short_bars, F(8, 100), "RISK_ON", "SEC_SH")
        assert sh_intent is not None
        sh_sig_ev = event_from_short_signal("r-sh", "SEC_SH", "MEME", sh_intent)
        self.assertIn("PARABOLIC_SHORT 仅观察", build_discord_payload(sh_sig_ev)["embeds"][0]["footer"]["text"])

        bk = ShortObservationBook(run_id="r-sh", costs=Costs(bps=0))
        self.assertTrue(bk.enter(sh_intent, sh_intent.slot, F(70), locate_available=True))
        sh_open = event_from_short_event("r-sh", bk.ledger, bk.events[0], symbol="MEME")
        self.assertIsNotNone(sh_open)
        self.assertEqual(sh_open.event_type, "shadow_open")
        self.assertIn("PARABOLIC_SHORT 仅观察", build_discord_payload(sh_open)["embeds"][0]["title"])
        self.assertIsNone(event_from_short_event("r-sh", bk.ledger, {"reason": "BORROW_FEE"}))

        bk.settle_bar(
            s1, sh_intent.slot,
            {"SEC_SH": VWAPBar(F(70), F(75), F(69), F(74), 100_000, F(73))},
            sh_intent.slot + STEP + LAG,
        )
        sh_close = event_from_short_event("r-sh", bk.ledger, bk.events[1], symbol="MEME")
        self.assertIsNotNone(sh_close)
        self.assertEqual(sh_close.event_type, "shadow_close")

        # Embed length bounds: >25 fields truncated cleanly.
        many_fields = tuple((f"f{i}", "x" * 1200, True) for i in range(30))
        big_ev = NotificationEvent("r", "qstock_long", "big", "signal", "equity_swing", "s" * 5000, title="T" * 300, fields=many_fields)
        big_p = build_discord_payload(big_ev)["embeds"][0]
        self.assertLessEqual(len(big_p["title"]), 256)
        self.assertLessEqual(len(big_p["description"]), 4096)
        self.assertEqual(len(big_p["fields"]), 25)
        self.assertLessEqual(len(big_p["fields"][0]["value"]), 1024)

    def test_live_http_mocked_delivery_states_and_migration(self) -> None:
        valid_hook = "https://discord.com/api/webhooks/" + "123456789012345678/abcDEF_123-xyz"
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "live_notify.sqlite3"
            # Pre-create legacy table without status/http_status/retry_after_s to verify migration.
            conn = sqlite3.connect(db)
            conn.execute(
                """CREATE TABLE equity_swing_notifications (
                    dedup_key TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    ledger TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    broker_order_id TEXT
                )"""
            )
            conn.commit()
            conn.close()

            calls = []

            def _ev(eid: str) -> NotificationEvent:
                return NotificationEvent("r1", "qstock_long", eid, "signal", "equity_swing", f"msg {eid}")

            # 1. Missing webhook -> MISSING_WEBHOOK, not inserted in dedup table.
            missing = EquitySwingNotifier(db, send_enabled=True, live_http=True, webhook_resolver=lambda _: None)
            self.assertEqual(missing.dispatch(_ev("e1"))["status"], "MISSING_WEBHOOK")

            # 2. Invalid webhook URL -> INVALID_WEBHOOK_URL, not inserted in dedup table.
            bad = EquitySwingNotifier(db, send_enabled=True, live_http=True, webhook_resolver=lambda _: "https://evil.example/hook")
            self.assertEqual(bad.dispatch(_ev("e1"))["status"], "INVALID_WEBHOOK_URL")

            # 3. 204 SENT -> repeat DUPLICATE_SUPPRESSED (no second transport call).
            def _ok_transport(url, payload, timeout_s):
                calls.append((url, payload, timeout_s))
                return 204, {}

            n_ok = EquitySwingNotifier(db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook, transport=_ok_transport)
            r1 = n_ok.dispatch(_ev("e1"))
            self.assertEqual(r1["status"], "SENT")
            self.assertTrue(r1["sent"])
            self.assertEqual(r1["http_status"], 204)
            r2 = n_ok.dispatch(_ev("e1"))
            self.assertEqual(r2["status"], "DUPLICATE_SUPPRESSED")
            self.assertEqual(len(calls), 1)

            # 4. 429 RATE_LIMITED parses Retry-After.
            n_429 = EquitySwingNotifier(
                db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook,
                transport=lambda u, p, t: (429, {"Retry-After": "12"}),
            )
            r429 = n_429.dispatch(_ev("e429"))
            self.assertEqual(r429["status"], "RATE_LIMITED")
            self.assertEqual(r429["retry_after_s"], 12)
            self.assertFalse(r429["sent"])
            self.assertEqual(n_429.dispatch(_ev("e429"))["status"], "DUPLICATE_SUPPRESSED")
            with patch("equity_swing.notify.time.time", return_value=10**10):
                self.assertEqual(n_429.dispatch(_ev("e429"))["status"], "RATE_LIMITED")

            # 5. 400 FAILED_HTTP.
            n_400 = EquitySwingNotifier(
                db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook,
                transport=lambda u, p, t: (400, {}),
            )
            self.assertEqual(n_400.dispatch(_ev("e400"))["status"], "FAILED_HTTP")

            # 6. TimeoutError / URLError -> UNCERTAIN and remains suppressed on retry.
            def _boom(u, p, t):
                raise TimeoutError("timed out")

            n_to = EquitySwingNotifier(db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook, transport=_boom)
            self.assertEqual(n_to.dispatch(_ev("eto"))["status"], "UNCERTAIN")
            self.assertEqual(n_to.dispatch(_ev("eto"))["status"], "DUPLICATE_SUPPRESSED")

            def _url_err(u, p, t):
                raise urllib.error.URLError("reset")

            n_ue = EquitySwingNotifier(db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook, transport=_url_err)
            self.assertEqual(n_ue.dispatch(_ev("eue"))["status"], "UNCERTAIN")
            self.assertEqual(n_ue.dispatch(_ev("eue"))["status"], "DUPLICATE_SUPPRESSED")

            # 7. Dry-run dedup is isolated from live_http=True so --send is never blocked.
            n_dry = EquitySwingNotifier(db, send_enabled=True, live_http=False)
            self.assertEqual(n_dry.dispatch(_ev("edry"))["status"], "RECORDED_DRY_RUN")
            self.assertEqual(n_dry.dispatch(_ev("edry"))["status"], "DUPLICATE_SUPPRESSED")
            calls_dry = []
            n_after_dry = EquitySwingNotifier(
                db, send_enabled=True, live_http=True, webhook_resolver=lambda _: valid_hook,
                transport=lambda u, p, t: (calls_dry.append(1) or (204, {})),
            )
            self.assertEqual(n_after_dry.dispatch(_ev("edry"))["status"], "SENT")
            self.assertEqual(len(calls_dry), 1)
            self.assertEqual(n_after_dry.dispatch(_ev("edry"))["status"], "DUPLICATE_SUPPRESSED")

            # 8. Legacy pre-upgrade RECORDED_DRY_RUN row in equity_swing_notifications upgrades to SENT.
            legacy_ev = _ev("elegacy")
            conn = sqlite3.connect(db)
            conn.execute(
                "INSERT INTO equity_swing_notifications "
                "(dedup_key, run_id, ledger, event_id, event_type, channel, summary, broker_order_id, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'RECORDED_DRY_RUN')",
                (legacy_ev.dedup_key, legacy_ev.run_id, legacy_ev.ledger, legacy_ev.event_id,
                 legacy_ev.event_type, legacy_ev.channel, legacy_ev.summary),
            )
            conn.commit()
            conn.close()
            self.assertEqual(n_after_dry.dispatch(legacy_ev)["status"], "SENT")
            self.assertEqual(n_after_dry.dispatch(legacy_ev)["status"], "DUPLICATE_SUPPRESSED")

    def test_tc60_runner_demo_end_to_end(self) -> None:
        out = runner_demo()
        self.assertEqual(out["kind"], "SYNTHETIC_ONLY")
        self.assertEqual(out["status"], "DIAGNOSTIC_ONLY")
        self.assertFalse(out["promotable"])
        self.assertFalse(out["long"]["promote_ready"])
        self.assertEqual(out["nightwatch_quota_used"], 0)
        self.assertEqual(out["broker_orders_placed"], 0)
        self.assertEqual(out["long"]["ep_tags"], ["EP", "BREAKOUT"])
        self.assertTrue(out["short_observation"]["physically_isolated"])
        f = out["funnel"]
        self.assertGreaterEqual(f["observed"], f["classified"])
        self.assertGreaterEqual(f["classified"], f["history_complete"])
        self.assertGreaterEqual(f["history_complete"], f["liquidity_eligible"])
        self.assertGreaterEqual(f["liquidity_eligible"], f["vol_gate_computable"])
        self.assertGreaterEqual(f["vol_gate_computable"], f["executable"])
        self.assertGreaterEqual(f["executable"], f["closed"])


if __name__ == "__main__":
    unittest.main()
