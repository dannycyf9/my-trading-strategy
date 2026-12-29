"""Offline tests. No SDK or OpenD installation required."""
from datetime import datetime, timedelta
from fractions import Fraction
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from equity_swing.calendar import session_for
from equity_swing.data import ET, LAG, STEP
from equity_swing.live_monitor import EquitySwingMonitor
from equity_swing.moomoo_client import MoomooDataClient, PILOT, _normalize
from equity_swing.snapshot import Unverified


def row(at="09:35:00", **changes):
    return dict(dict(code="US.QQQ", time_key="2026-12-29 " + at,
                     open=10, high=11, low=9, close=10.15, volume=250.0), **changes)


def frame(*records):
    return SimpleNamespace(to_dict=lambda orient: records)


class MoomooTests(unittest.TestCase):
    def setUp(self):
        self.session = session_for(datetime(2026, 12, 29).date())
        self.start = self.session.start
        self.now = self.start + 2 * STEP + LAG
        self.q = Mock()
        self.q.get_history_kl_quota.return_value = (0, (0, 100, []))
        self.q.query_subscription.return_value = (0, dict(total_used=0, remain=100))
        sdk = SimpleNamespace(KLType=SimpleNamespace(K_DAY="day", K_5M="5m"),
                              AuType=SimpleNamespace(NONE="raw"), Session=SimpleNamespace(RTH="RTH"))
        self.client = MoomooDataClient(self.q, sdk, clock=lambda: self.now)

    def history(self, **changes):
        args = dict(symbols=["QQQ"], timeframe="5Min", start=self.start, end=self.now,
                    expected_feed="MOOMOO")
        args.update(changes)
        with patch("equity_swing.moomoo_client.time.sleep"):
            return self.client.fetch_bars(**args)

    def test_paging_raw_dedup_end_to_start_and_received(self):
        self.q.request_history_kline.side_effect = [
            (0, frame(row()), b"p"), (0, frame(row(), row("09:40:00"), row("09:45:00")), None)]
        a, b = self.history()["QQQ"]
        self.assertEqual(a["c"], Fraction(1015, 100))
        self.assertEqual((a["t"], a["end"], b["t"]), (self.start, self.start+STEP, self.start+STEP))
        self.assertEqual((a["received_at"], a["feed"], a["v"], a["vw"]), (self.now, "MOOMOO", 250, None))
        call = self.q.request_history_kline.call_args.kwargs
        self.assertEqual((call["autype"], call["session"], call["page_req_key"]), ("raw", "RTH", b"p"))

    def test_fractional_volume_kept_and_compared_before_floor(self):
        self.q.request_history_kline.return_value = (0, frame(row(volume=250.123)), None)
        bar, = self.history()["QQQ"]
        self.assertEqual((bar["v"], bar["volume_shares"]), (250, Fraction(250123, 1000)))
        self.q.request_history_kline.return_value = (0, frame(row(volume=250.1), row(volume=250.2)), None)
        with self.assertRaisesRegex(Unverified, "CONFLICTING"):
            self.history()

    def test_bad_fields_and_slots(self):
        for bad in (row(volume=None), row(volume=-1), row(volume=float("inf")), row(close=float("nan")),
                    row(high=9), row("09:30:00"), row("09:36:00"), row(code="US.AAPL"),
                    row(time_key="2026-12-24 13:05:00"), row(time_key="2026-12-25 11:00:00")):
            with self.subTest(bad=bad), self.assertRaises(Unverified):
                _normalize(bad, "QQQ", "5Min", self.now)

    def test_half_day_daily_close_and_lag(self):
        self.now = datetime(2026, 12, 24, 13, 0, 4, tzinfo=ET)
        self.q.request_history_kline.return_value = (0, frame(row(time_key="2026-12-24 00:00:00")), None)
        args = dict(timeframe="1Day", start=self.now.replace(hour=0, second=0))
        self.assertEqual(self.history(**args)["QQQ"], [])
        self.now += timedelta(seconds=1)
        self.assertEqual(self.history(**args)["QQQ"][0]["end"], self.now-LAG)

    def test_wrong_feed_symbols_and_future_rejected_before_io(self):
        for args in (dict(expected_feed="IEX"), dict(timeframe="1Min"), dict(symbols=["SPX"]),
                     dict(end=self.now+STEP), dict(start=self.start.replace(tzinfo=None))):
            with self.assertRaises(Unverified):
                self.history(**args)
        self.assertFalse(self.q.mock_calls)

    def test_history_quota(self):
        self.q.get_history_kl_quota.return_value = (0, (66, 34, None))
        with self.assertRaisesRegex(Unverified, "RESERVE"):
            self.history(symbols=PILOT)
        self.q.request_history_kline.assert_not_called()

    def test_no_partial_result(self):
        for page in ((0, frame(row(volume=251)), None), (0, frame(row()), b"p"), (-1, None, None)):
            self.q.request_history_kline.side_effect = [(0, frame(row()), b"p"), page]
            with self.assertRaises(Unverified):
                self.history()

    def test_current_ignores_unfinished_and_prior_days(self):
        self.q.get_cur_kline.return_value = (0, frame(
            row(time_key="2026-12-28 16:00:00"), row(), row("09:40:00"), row("09:45:00")))
        for delta, n in ((-1, 1), (0, 2)):
            bars, tags = self.client.fetch_intraday_5min(
                ["QQQ"], self.session, as_of=self.now+timedelta(seconds=delta))
            self.assertEqual(len(bars["QQQ"]), n)
            self.assertEqual(tags["QQQ"], "ELIGIBLE" if delta == 0 else "LABEL_ONLY_TTL_EXPIRED")
        self.assertEqual(self.q.get_cur_kline.call_args.kwargs["autype"], "raw")

    def test_partial_or_stale(self):
        self.q.get_cur_kline.return_value = (0, frame(row("09:40:00")))
        with self.assertRaisesRegex(Unverified, "PREFIX"):
            self.client.fetch_intraday_5min(["QQQ"], self.session, as_of=self.now)
        self.now += STEP
        self.q.get_cur_kline.return_value = (0, frame(row(), row("09:40:00")))
        _, tags = self.client.fetch_intraday_5min(["QQQ"], self.session, as_of=self.now-STEP)
        self.assertEqual(tags["QQQ"], "LABEL_ONLY_TTL_EXPIRED")

    def test_no_ledger_or_feed_impersonation(self):
        with self.assertRaisesRegex(Unverified, "FEED_MISMATCH"):
            EquitySwingMonitor(client=self.client, feed="iex")
        monitor = EquitySwingMonitor(client=self.client, feed="moomoo")
        with self.assertRaisesRegex(Unverified, "DIAGNOSTICS_ONLY"):
            monitor.run_cycle(self.session, {}, now=self.now)
        self.assertFalse(self.q.mock_calls)

    def test_history_probe_uses_both_engine_inputs(self):
        from equity_swing.calendar import trading_days_between
        from equity_swing.moomoo_probe import check_history
        sessions = trading_days_between(self.start.date()-timedelta(days=275),
                                        self.start.date()-timedelta(days=1))
        regular = [s for s in sessions if not s.half][-20:]

        def fixture(t):
            return dict(t=t, end=t+STEP, o=100, h=101, l=99, c=100, v=123456, volume_shares=Fraction(123456), feed="MOOMOO", vw=None)

        daily = [dict(fixture(s.start), end=s.close) for s in sessions]
        intraday = [fixture(s.start+i*STEP) for s in regular for i in range(78)]
        client = Mock()
        client.clock.return_value = self.now
        client.fetch_bars.side_effect = lambda symbols, timeframe, **kwargs: dict.fromkeys(
            symbols, daily if timeframe == "1Day" else intraday)
        report = check_history(client, self.now.date())
        self.assertEqual(report["engine_history_complete"], 2)
        self.assertEqual(report["eod_history_complete"], 2)
        self.assertEqual(report["coverage"]["SPY"]["regular_5m"], 1560)
        intraday.pop()
        with self.assertRaisesRegex(Unverified, "INCOMPLETE_HISTORY"):
            check_history(client, self.now.date())

    def test_close_only_our_connection_on_failure(self):
        from equity_swing.moomoo_client import local_quotes
        sdk = Mock()
        sdk.OpenQuoteContext.return_value = self.q
        self.q.get_global_state.return_value = (0, {"qot_logined": False})
        with patch.dict("sys.modules", moomoo=sdk), patch("equity_swing.moomoo_client.WriterLock"):
            with self.assertRaisesRegex(Unverified, "NOT_LOGGED_IN"), local_quotes():
                self.fail("unexpected quote connection")
        sdk.OpenQuoteContext.assert_called_once_with(host="127.0.0.1", port=11111, ai_type=1)
        self.q.close.assert_called_once_with()
        self.q.unsubscribe_all.assert_not_called()

    def test_rollover_subscription_guard(self):
        from equity_swing.moomoo_client import observe_rollover
        self.q.query_subscription.return_value = (0, dict(total_used=70, remain=30))
        with self.assertRaisesRegex(Unverified, "RESERVE"):
            observe_rollover(self.q, self.client.sdk, self.now)
        self.q.subscribe.assert_not_called()

    def test_live_probe_cannot_subscribe_outside_session(self):
        from equity_swing.moomoo_probe import check_live
        for self.now in (self.start-STEP, self.session.close-STEP, self.session.close+STEP):
            with self.assertRaisesRegex(Unverified, "NEED_RTH_ROLLOVER"):
                check_live(self.client)
        self.assertFalse(self.q.mock_calls)

    def test_live_probe_checks_response_time_and_revisions_without_backfill(self):
        from equity_swing.moomoo_probe import check_live
        client = Mock()
        boundary = self.start + STEP
        observed = boundary + LAG
        client.clock.side_effect = [self.start, observed, observed]
        timing = {"US." + sym: dict(before=True, next_bar_seconds=0.25) for sym in PILOT}
        bars = {s: [_normalize(row(code="US."+s), s, "5Min", observed)] for s in PILOT}
        client.fetch_intraday_5min.return_value = (bars, dict.fromkeys(PILOT, "ELIGIBLE"))
        changes = {s: [dict(bars[s][0])] for s in PILOT}
        changes["QQQ"][0]["volume_shares"] += Fraction(1, 100)
        changes["AAPL"][0]["c"] += Fraction(1, 100)
        client.fetch_bars.return_value = changes
        with patch("equity_swing.moomoo_probe.observe_rollover", return_value=timing):
            data = check_live(client)
        self.assertEqual(data["comparison"], "REVIEW_DIFFERENCES")
        self.assertEqual(data["timing"]["US.QQQ"]["volume_diffs"], 1)
        self.assertEqual(data["timing"]["US.AAPL"]["ohlc_diffs"], 1)
        self.assertEqual(data["timing"]["US.IWM"]["read_seconds"], 5)
        self.assertEqual(bars["QQQ"][0]["volume_shares"], 250)
        self.assertEqual(bars["AAPL"][0]["c"], Fraction(1015, 100))

    def test_rollover_counts_only_target_symbols_and_type(self):
        from equity_swing.moomoo_client import observe_rollover
        boundary = self.start + STEP

        class Base:
            def on_recv_rsp(self, data):
                return 0, SimpleNamespace(itertuples=lambda: data)

        def send(*args, **kwargs):
            handler, = self.q.set_handler.call_args.args
            for when in ("09:35:00", "09:40:00"):
                rows = [SimpleNamespace(code="US."+s, k_type="5m", time_key="2026-12-29 "+when)
                        for s in PILOT + ("OTHER",)]
                rows.append(SimpleNamespace(code="US.QQQ", k_type="1m"))
                handler.on_recv_rsp(rows)
            return 0, None

        self.client.sdk.CurKlineHandlerBase = Base
        self.client.sdk.SubType = self.client.sdk.KLType
        self.q.subscribe.side_effect = send
        with patch("equity_swing.moomoo_client.datetime", wraps=datetime) as dt:
            dt.now.side_effect = [boundary-LAG, boundary+timedelta(milliseconds=300), boundary+LAG]
            timing = observe_rollover(self.q, self.client.sdk, boundary)
        self.assertEqual(len(timing), 5)
        self.assertEqual(timing["US.QQQ"], {"updates": 2, "before": True, "next_bar_seconds": .3})
        self.assertEqual(self.q.subscribe.call_args.kwargs["session"], "RTH")
        self.assertFalse(self.q.subscribe.call_args.kwargs["is_first_push"])
