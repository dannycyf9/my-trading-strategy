"""No SDK, network, production state or real webhook required."""
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from equity_swing import moomoo_watch as watch
from equity_swing.calendar import session_for, trading_days_between
from equity_swing.data import LAG, STEP, load_sample
from equity_swing.data_adapter import SnapshotStore
from equity_swing.moomoo_market import OpenDMarket, WebMarket, fresh, screen, snapshots
from equity_swing.snapshot import Unverified

TODAY = session_for(date(2026, 12, 30))
CLOSE = watch.previous(TODAY.start.date())
NOW = TODAY.start + 4 * STEP + LAG


def quote(sym, now=NOW, price=103, **overrides):
    row = dict(code="US."+sym, update_time=now.strftime("%Y-%m-%d %H:%M:%S"), last_price=price,
               prev_close_price=101, low_price=price-1, high_price=price+1, volume=700000, suspension=False)
    return dict(row, **overrides)


def daily(sym):
    prior = trading_days_between(CLOSE.start.date() - timedelta(days=275), CLOSE.start.date())
    sample = load_sample().history
    return [dict(code="US."+sym, time_key=s.start.strftime("%Y-%m-%d 00:00:00"), volume=b.v,
                 open=b.o, high=b.h, low=b.l, close=b.c) for b, s in zip(sample, prior[-len(sample):])]


def candidate(sym, n):
    return sym, 3, 200_000_000, [n, -n, None if n == 0 else n], "Software"


class Markets(unittest.TestCase):
    def test_pages_and_independent_ranks(self):
        c = Mock()
        rows = [candidate("A"+str(n), n) for n in range(100)]
        c.page.side_effect = [(rows[:55], 100, 55), (rows[55:], 100, None)]
        c.listed.side_effect = lambda x: x - {"A99"}
        picks, stats = screen(c)
        self.assertEqual(len(picks), 12)
        self.assertEqual(stats["ranked"]["126"], 98)
        self.assertEqual(picks["A98"]["ranks"], {"21": 1, "126": 1})
        self.assertEqual(picks["A0"]["ranks"], {"63": 1})
        self.assertEqual(stats["filtered"], 1)

    def test_truncated_inconsistent_duplicate_or_bad_units_rejected(self):
        row = candidate("ABC", 1)
        for pages in ([([row], 2, None)], [([row, row], 2, None)],
                      [([row], 2, 1), ([row], 2, 1)],
                      [([("BAD", 100, 10_000_000, [1, 1, 1], "")], 1, None)]):
            client = Mock()
            client.page.side_effect = pages
            with self.assertRaises(Unverified):
                screen(client)

    def test_reject_unlisted_tracker_before_subscription(self):
        client = Mock()
        client.page.return_value = ([candidate("ABC", 1)], 1, None)
        client.listed.return_value = {"ABC"}
        with self.assertRaisesRegex(Unverified, "UNSUPPORTED_TRACKED"):
            screen(client, tracked={"OTC"})
        client.daily.assert_not_called()

    @patch("equity_swing.moomoo_market.time.sleep")
    def test_snapshots_dedup_chunk_and_conflicts(self, sleep):
        c = Mock()
        c.snapshots.side_effect = lambda syms: [quote(s) for s in syms]
        self.assertEqual(len(snapshots(c, ["A"+str(i) for i in range(410)]+["A0"])), 410)
        self.assertEqual([len(k.args[0]) for k in c.snapshots.call_args_list], [400, 10])
        c.snapshots.side_effect = lambda syms: [quote("OTHER")]
        with self.assertRaises(Unverified):
            snapshots(c, ["ABC"])

    def test_fresh_time_and_integrity(self):
        data = dict(OK=quote("OK"), OLD=quote("OLD", NOW-STEP-LAG), EMPTY=quote("EMPTY", volume=0),
                    HALT=quote("HALT", suspension=True), FUT=quote("FUT", NOW+LAG),
                    BAD=quote("BAD", low_price=107), NAN=quote("NAN", last_price="NaN"))
        self.assertEqual(set(fresh(data, TODAY, NOW)), {"OK"})

    def test_web_token_absent_and_endpoint_guard(self):
        with patch("secrets_loader.get_secret", return_value=None):
            with self.assertRaisesRegex(Unverified, "TOKEN_MISSING"):
                WebMarket()
        with patch("secrets_loader.get_secret", return_value="placeholder"):
            web = WebMarket()
        with self.assertRaisesRegex(Unverified, "READ_ONLY"):
            web._fetch("../orders", {})

    def test_web_scaling_and_quote_time(self):
        with patch("secrets_loader.get_secret", return_value="placeholder"):
            web = WebMarket()
        results = []
        for name, n, raw in [(2201, None, 103000), (3105, 20, 240000000000),
                             (3102, 21, 10000), (3102, 63, 30000), (3102, 126, 20000)]:
            key = "simple_property_result" if n is None else "cumulative_property_result"
            results.append({key: {"property": dict(name=name, days=n), "res": {"ival": str(raw)},
                                  "value": str(raw)}})
        web._fetch = Mock(return_value={"data": {"items": [dict(code="US.ABC", results=results)]},
                                       "pagination": {"total": 1, "has_more": False}})
        self.assertEqual(screen(web)[0]["ABC"]["moves"], [.1, .3, .2])
        web._fetch.return_value = {"data": {"quote_list": [dict(quote("ABC"), data_time=NOW.timestamp()*1000)]}}
        self.assertIn("ABC", fresh(snapshots(web, ["ABC"]), TODAY, NOW))

    def test_opend_daily_reserve_and_local_release(self):
        q, sdk = Mock(), Mock()
        q.subscribe.return_value = q.unsubscribe.return_value = (0, None)
        frame = Mock()
        frame.to_dict.return_value = []
        q.get_cur_kline.return_value = (0, frame)
        client = OpenDMarket(q, sdk)
        with patch("equity_swing.moomoo_market.quota", return_value={"subscriptions": (68, 32)}), \
                patch("equity_swing.moomoo_market.time.sleep") as sleep:
            self.assertEqual(len(list(client.daily(["ABC", "DEF", "GHI"]))), 3)
            self.assertEqual([len(c.args[0]) for c in q.subscribe.call_args_list], [2, 1])
            self.assertEqual([c.args for c in q.subscribe.call_args_list], [c.args for c in q.unsubscribe.call_args_list])
            self.assertEqual(sum(c.args[0] > 60 for c in sleep.call_args_list), 2)
        with patch("equity_swing.moomoo_market.quota", return_value={"subscriptions": (70, 30)}):
            with self.assertRaisesRegex(Unverified, "RESERVE"):
                list(client.daily(["ABC"]))
        q.unsubscribe_all.assert_not_called()


class Watch(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = SnapshotStore(self.root, min_free_bytes=0)
        self.client = Mock(feed="MOOMOO_OPEND")
        self.client.page.return_value = ([candidate("ABC", 2)], 1, None)
        self.client.listed.side_effect = lambda s: s
        self.client.daily.side_effect = lambda syms: [(s, daily(s)) for s in syms]
        self.client.snapshots.side_effect = lambda syms: [quote(s) for s in syms]
        self.notifier = Mock(live_http=False)
        self.notifier.dispatch.return_value = dict(status="RECORDED_DRY_RUN")

    def prepare(self):
        with patch.object(watch, "clock", return_value=CLOSE.close + timedelta(minutes=35)):
            watch.prepare(self.client, CLOSE, self.store, {"ABC"})

    @patch("equity_swing.moomoo_watch.time.sleep")
    def test_close_restarts_incomplete_pages_once_without_merging(self, sleep):
        bad = ([candidate("OLD", 5)] * 2, 2, None)
        self.client.page.side_effect = [bad, bad]
        with self.assertRaisesRegex(Unverified, "INCOMPLETE_SCREEN"):
            self.prepare()
        self.client.daily.assert_not_called()
        self.assertFalse(any(self.root.rglob("close-*.json")))
        sleep.assert_called_once_with(10)
        self.client.page.side_effect = [bad, self.client.page.return_value]
        self.prepare()
        doc = watch.load_close(self.store, self.client.feed, TODAY)
        self.assertEqual(set(doc["levels"]), {"ABC"})
        self.assertTrue(doc["screen"]["retried"])

    def test_prepare_then_scan_no_ledger_or_cross_feed(self):
        self.prepare()
        with self.assertRaisesRegex(Unverified, "ALREADY_FROZEN"):
            self.prepare()
        with self.assertRaisesRegex(Unverified, "MISSING_PREVIOUS_CLOSE"):
            watch.load_close(self.store, "MOOMOO_WEB", TODAY)
        with patch.object(watch, "clock", return_value=NOW):
            first = watch.scan(self.client, TODAY, self.store, self.notifier)
            self.assertEqual(first["coverage"], 1)
            self.assertIn("MOOMOO_OPEND", first["card"]["footer"]["text"])
            self.assertNotIn("IEX", str(first["card"]))
            self.assertIn("新突破 1", first["card"]["title"])
            self.assertEqual(watch.scan(self.client, TODAY, self.store, self.notifier)["status"], "ALREADY_OBSERVED")
        later = NOW + STEP*9
        self.client.snapshots.side_effect = lambda syms: [quote(s, later, price=100) for s in syms]
        with patch.object(watch, "clock", return_value=later):
            second = watch.scan(self.client, TODAY, self.store, self.notifier)
        self.assertIn("首见 09:50", str(second["card"]))
        self.assertIn("已跌回", str(second["card"]))
        self.assertEqual(self.client.snapshots.call_count, 2)
        self.assertFalse(any(self.root.rglob("*portfolio*")))

    def test_invalid_prior_close_missing_symbol_and_stale_indices(self):
        self.prepare()
        baseline = watch.load_close(self.store, self.client.feed, TODAY)
        quotes = {s: quote(s, prev_close_price=110) for s in ("ABC","SPY","QQQ")}
        first = {"breakout": {}, "high": {}}
        report = watch.analyze(TODAY, NOW, baseline, quotes, first)
        self.assertEqual(report["basis_mismatch"], ["ABC"])
        self.assertFalse(report["groups"]["new"])
        del quotes["SPY"]
        with self.assertRaisesRegex(Unverified, "BENCHMARK"):
            watch.analyze(TODAY, NOW, baseline, quotes, first)
        path = f"{self.client.feed}/close-{CLOSE.start.date()}.json"
        doc = self.store.read_json(path)
        doc["levels"]["ABC"]["prev"] = "110"
        self.store.write_json(path, doc)
        with self.assertRaisesRegex(Unverified, "INVALID_FROZEN_CLOSE"):
            watch.load_close(self.store, self.client.feed, TODAY)

    def test_bad_daily_isolated_and_no_future_data(self):
        good = daily("ABC") + [dict(daily("ABC")[-1], time_key="2026-12-30 00:00:00", high=500)]
        bad = daily("BAD")
        bad[-2]["high"] = 0
        self.client.daily.side_effect = lambda syms: [("ABC", good), ("BAD", bad), ("QQQ", []), ("SPY", [])]
        with patch.object(watch, "clock", return_value=NOW):
            report = watch.build_levels(self.client, {"ABC": {}, "BAD": {}}, [], CLOSE)
        self.assertEqual(report["no_history"], ["BAD"])
        self.assertEqual(report["levels"]["ABC"]["pivot"], "205/2")
        self.assertEqual(report["regime"], "UNKNOWN")

    def test_early_prepare_and_stale_scan_leave_no_state(self):
        with patch.object(watch, "clock", return_value=NOW):
            with self.assertRaisesRegex(Unverified, "PREPARE_AFTER"):
                watch.prepare(self.client, TODAY, self.store, set())
        self.client.page.assert_not_called()
        self.prepare()
        with patch.object(watch, "clock", side_effect=[NOW, NOW + STEP]):
            with self.assertRaisesRegex(Unverified, "STALE_MARKET_SCAN"):
                watch.scan(self.client, TODAY, self.store, self.notifier)
        self.notifier.dispatch.assert_not_called()
        self.assertFalse(any(self.root.rglob("latest.json")))

    def test_local_template_and_half_days(self):
        import plistlib
        spec = plistlib.loads(watch.launchd_preview(self.root).encode())
        self.assertIn("--scheduled", spec["ProgramArguments"])
        self.assertNotIn("--send", spec["ProgramArguments"])
        self.assertNotIn("--discord", spec["ProgramArguments"])
        self.assertFalse(self.root.joinpath("snapshots").exists())
        self.assertEqual(len(spec["StartCalendarInterval"]), 50)
        early = session_for(date(2026, 11, 27))
        self.assertIsNone(watch.scheduled_mode(early.start.replace(hour=15, minute=51)))
        self.assertEqual(watch.scheduled_mode(early.start.replace(hour=16, minute=35)), "prepare")
        self.assertEqual(watch.scheduled_mode(NOW), "scan")
        self.assertIsNone(watch.scheduled_mode(NOW.replace(day=25)))

    def test_live_template_cutover_and_one_card_only(self):
        import plistlib
        from contextlib import nullcontext, redirect_stdout
        from io import StringIO

        with self.assertRaises(ValueError):
            watch.launchd_preview(self.root, send=True)
        spec = plistlib.loads(watch.launchd_preview(
            self.root, discord=True, send=True, first_close=CLOSE.start.date()).encode())
        args = spec["ProgramArguments"]
        args = args[args.index("--scheduled"):]
        self.assertIn("--send", args)
        self.assertIn("--discord", args)
        self.assertFalse(spec["RunAtLoad"])
        self.assertNotIn("WEBHOOK", str(spec))
        notifier = Mock(live_http=True)
        notifier.dispatch.return_value = {"status": "SENT"}
        with patch.object(watch, "local_quotes", side_effect=lambda: nullcontext((Mock(), Mock()))) as quotes, \
                patch.object(watch, "OpenDMarket", return_value=self.client), \
                patch.object(watch, "quota", return_value={}), \
                patch.object(watch, "EquitySwingNotifier", return_value=notifier) as factory, \
                patch.object(watch, "WatchOps") as ops, redirect_stdout(StringIO()) as out:
            with patch.object(watch, "clock", return_value=CLOSE.start + 4*STEP + LAG):
                self.assertEqual(watch.main(args), 0)
                self.assertIn("WAITING_FOR_FIRST_CLOSE", out.getvalue())
                quotes.assert_not_called()
            with patch.object(watch, "clock", return_value=CLOSE.close + timedelta(minutes=35)):
                self.assertEqual(watch.main(args), 0)
                factory.assert_not_called()
            with patch.object(watch, "clock", return_value=NOW):
                self.assertEqual(watch.main(args), 0)
                self.assertEqual(watch.main(args), 0)
            factory.assert_called_with(self.root.resolve()/"discord.sqlite3", send_enabled=True, live_http=True)
            notifier.dispatch.assert_called_once()
            self.assertEqual(notifier.dispatch.call_args.args[0].channel, "equity_swing")
            ops.return_value.watchlist_failure.assert_not_called()

    def test_scheduled_failure_alert_and_delivery_guard(self):
        from contextlib import redirect_stdout, redirect_stderr
        from io import StringIO

        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            watch.main(["--scheduled", "--send"])
        args = ["--scheduled", "--discord", "--send", "--state-dir", str(self.root)]
        with patch.object(watch, "clock", return_value=CLOSE.close + timedelta(minutes=35)), \
                patch.object(watch, "local_quotes", side_effect=Unverified("MOOMOO_NOT_LOGGED_IN")), \
                patch.object(watch, "WatchOps") as ops, redirect_stdout(StringIO()):
            self.assertEqual(watch.main(args), 1)
            ops.return_value.watchlist_failure.assert_called_once()
            self.assertTrue(ops.return_value.watchlist_failure.call_args.kwargs["prepare"])
