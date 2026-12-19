from contextlib import closing, redirect_stderr
from copy import deepcopy
from datetime import timedelta
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import market_monitor
import research_archive as ra
import spx_forecast as fc
from tests.test_market_monitor import FakeClient
from tests.test_strategy import fixture


class ForecastTest(unittest.TestCase):
    def setUp(self):
        self.ds = "2026-12-11"
        self.at = fc.anchor(self.ds)
        self.now = self.at + timedelta(seconds=25)
        data = fixture(self.at)
        self.bars = data["bars"][-7:]
        self.old, self.raw = data["heatmap_30m_ago"], data["heatmap_now"]
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def issue(self, **kw):
        return fc.issue(self.ds, kw.get("bars", self.bars), self.old, kw.get("raw", self.raw),
                        received=kw.get("received", self.at), issued=kw.get("issued", self.now))

    def test_times_and_paths(self):
        for ds, hour in [("2026-10-30", 14), ("2026-11-02", 15), ("2026-11-27", 15)]:
            at = fc.anchor(ds).astimezone(fc.UTC)
            self.assertEqual(at.hour, hour)
            data = fixture(at)
            pred = fc.issue(ds, data["bars"][-7:], data["heatmap_30m_ago"], data["heatmap_now"],
                            received=at, issued=at)
            self.assertEqual(len(pred["paths"]), 3)
            self.assertEqual(len(pred["nodes"]), 4)
            self.assertAlmostEqual(sum(p["weight"] for p in pred["paths"]), 1, places=4)
            self.assertEqual(len({p["targets"][-1] for p in pred["paths"]}), 3)

    def test_reject_early_stale_wrong_or_missing(self):
        for data in ({"ticker": "SPY"}, {"session_date_et": "2026-12-10"},
                     {"generated_at": self.at.isoformat()}, {"cells": []}, {"spot_usd": float("nan")}):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.issue(raw={"data": {**self.raw["data"], **data}})
        for kw in ({"received": self.at-timedelta(seconds=1)}, {"issued": self.at+fc.GRACE},
                   {"raw": {**self.raw, "_meta": {"stale": True}}}, {"bars": self.bars[1:]},
                   {"bars": self.bars[:6]+[self.bars[4]]}):
            with self.assertRaises(ValueError):
                self.issue(**kw)

    def test_score_has_fixed_denominator_and_baselines(self):
        pred = self.issue()
        actual = [None]*fc.LAST
        for i, y in zip(fc.CHECKS, pred["paths"][1]["targets"]):
            actual[i-1] = [y]*4
        day = fc.evaluate_day(pred, actual, "replay")
        self.assertTrue(day["score"]["any"])
        self.assertEqual(day["score"]["mae"][1], 0)
        self.assertFalse(day["score"]["closest"])
        actual[-1] = None
        partial = fc.evaluate_day(pred, actual, "replay")
        self.assertIsNone(partial["score"])
        self.assertEqual(fc.summarize([day, partial])["n"], 1)
        self.assertEqual(fc.summarize([partial]), {"n": 0})

    def test_monitor_passive_capture_and_immutable_revisions(self):
        with closing(ra.ResearchArchive(self.root)) as archive, closing(ra.AsyncArchiveTap(archive)) as tap:
            client = FakeClient([self.old, self.raw], self.bars)
            with closing(market_monitor.Store(self.root/"monitor.db")) as store:
                market_monitor.run_once(client, store, self.now-6*fc.STEP)
                market_monitor.run_once(client, store, self.now, allow_candidate_quotes=False,
                                        now_fn=lambda: self.now, archive_tap=tap)
            self.assertEqual(client.quote_calls, 0)
            self.assertTrue(tap.flush(timeout=3))
            self.assertEqual(fc.forward_days(archive, self.at), [])
            first = fc.forward_days(archive, self.now)[0]["forecast"]
            self.assertEqual(first["price"], 6004)
            changed = deepcopy(self.bars)
            changed[-1]["close"] = 6002
            fc.capture(tap, self.ds, changed, self.old, self.raw, self.at, self.now, lambda: self.now)
            self.assertTrue(tap.flush(timeout=3))
            self.assertEqual(len(archive.read_latest_records(dataset=fc.VERSION, latest_only=False)), 2)
            self.assertEqual(fc.payload(self.root, self.now)["forward"][0]["forecast"], first)

    def test_capture_failure_does_not_change_monitor_result(self):
        results = []
        for fail in (False, True):
            with closing(market_monitor.Store(self.root/str(fail))) as store:
                store.save_snapshot(self.old, self.now-6*fc.STEP)
                client = FakeClient([self.raw], self.bars)
                with patch("spx_forecast.capture", side_effect=RuntimeError) as capture, redirect_stderr(io.StringIO()):
                    from unittest.mock import Mock
                    results.append(market_monitor.run_once(client, store, self.now, allow_candidate_quotes=False,
                                   now_fn=lambda: self.now, archive_tap=Mock() if fail else None))
                    self.assertEqual(capture.call_count, int(fail))
        self.assertEqual(*results)

    def test_labels_hidden_until_received_and_no_backdating(self):
        with closing(ra.ResearchArchive(self.root)) as archive, closing(ra.AsyncArchiveTap(archive)) as tap:
            fc.capture(tap, self.ds, self.bars, self.old, self.raw, self.at, self.now, lambda: self.now)
            for i in (*fc.CHECKS, 2, 3):
                end = self.at + i*fc.STEP
                recv = end + timedelta(seconds=(-1 if i == 2 else 30))
                tap.tap_record(record_key=f"bar:{i}", dataset="spx_bars_5m_live", session_date_et=self.ds,
                               ticker="SPX", event_at_utc=end.isoformat(), received_at_utc=recv.isoformat(),
                               metadata={"received_at_known": i != 3},
                               payload={**self.bars[-1], "end_at": end.isoformat()})
            self.assertTrue(tap.flush(timeout=3))
            finish = self.at + fc.LAST*fc.STEP
            partial = fc.forward_days(archive, finish)[0]
            self.assertIsNone(partial["score"])
            self.assertEqual(partial["actual"][1:3], [None, None])
            self.assertIsNone(partial["actual"][-1])
            result = fc.payload(self.root, finish + timedelta(seconds=30))
            self.assertEqual(result["stats"]["forward"]["n"], 1)
            self.assertEqual(result["stats"]["forward"]["flat"], 0)
            self.assertEqual(result["days"], [])

    def test_replay_future_prices_never_change_issue(self):
        def row(dataset, dt, payload):
            return {"record_key": f"{dataset}:{dt}", "dataset": dataset, "session_date_et": self.ds,
                    "ticker": "SPX", "event_at_utc": dt.isoformat(), "received_at_utc": dt.isoformat(),
                    "metadata": {"received_at_known": False}, "payload": payload}
        with closing(ra.ResearchArchive(self.root)) as archive:
            rows = [row("spx_bars_5m_local_cache", fc.ts(b["end_at"]), b) for b in self.bars]
            for snap in (self.old, self.raw):
                rows.append(row("spx_heatmap_5m", fc.ts(snap["data"]["generated_at"]), snap))
            archive.append_records(rows)
            before = fc.replay_day(archive, self.ds)
            self.assertIsNone(before["score"])
            future = []
            for i in range(1, fc.LAST+1):
                end = self.at + i*fc.STEP
                future.append(row("spx_bars_5m_local_cache", end, {"end_at": end.isoformat(),
                               "open": 6100, "close": 6100, "high": 6110, "low": 6090}))
            archive.append_records(future)
            after = fc.replay_day(archive, self.ds)
            self.assertEqual(before["forecast"], after["forecast"])
            self.assertEqual(after["score"]["flat"], 96)
            self.assertEqual(fc.replay(archive, self.ds)["days"], [])
            self.assertEqual(fc.forward_days(archive, end), [])


    def history(self, archive, *, delay=0, missing=None, bar_delay=None):
        rows = []
        for snap, offset in ((self.old, -7), (self.raw, -1)):
            start = self.at + offset*fc.STEP
            recv = start + fc.STEP + timedelta(seconds=delay)
            rows.append(dict(record_key=f"heat:{offset}", dataset="spx_heatmap_5m",
                             session_date_et=self.ds, ticker="SPX", event_at_utc=start.isoformat(),
                             received_at_utc=recv.isoformat(), metadata={"received_at_known": True},
                             payload=snap))
        for minute in range(-35, 145):
            if minute == missing:
                continue
            start = (self.at + timedelta(minutes=minute)).isoformat()
            rows.append(dict(record_key=f"m:{minute}", dataset="spx_bars_1m_history",
                             session_date_et=self.ds, ticker="SPX", event_at_utc=start,
                             payload=dict(bar_at=start, open_usd=6000, low_usd=5995,
                                          high_usd=6005, close_usd=6001)))
            if minute == -1 and bar_delay is not None:
                rows[-1].update(metadata={"received_at_known": True},
                                received_at_utc=(self.at + timedelta(seconds=bar_delay)).isoformat())
        archive.append_records(rows)

    def test_replay_honors_actual_heatmap_arrival_without_backdating(self):
        for seconds in (5, 179, 180):
            with self.subTest(seconds=seconds), closing(ra.ResearchArchive(self.root/str(seconds))) as a:
                self.history(a, delay=seconds)
                result = fc.replay(a, "2026-12-12")
                if seconds == 180:
                    self.assertEqual(result["skipped"], [self.ds])
                    continue
                self.assertFalse(result["skipped"])
                pred = result["days"][0]["forecast"]
                self.assertEqual(fc.ts(pred["issued"]), self.at + timedelta(seconds=seconds))
                self.assertEqual(len(pred["opening"]), 7)
                self.assertFalse(fc.forward_days(a, self.at + fc.STEP))

    def test_replay_waits_for_last_known_opening_input(self):
        for seconds in (25, 180):
            with self.subTest(seconds=seconds), closing(ra.ResearchArchive(self.root/str(seconds))) as a:
                self.history(a, delay=5, bar_delay=seconds)
                result = fc.replay(a, "2026-12-12")
                if seconds == 180:
                    self.assertEqual(result["skipped"], [self.ds])
                else:
                    self.assertEqual(fc.ts(result["days"][0]["forecast"]["issued"]), self.now)

    def test_replay_isolates_missing_minutes_before_and_after_issue(self):
        for minute in (-1, 54, 56):
            with self.subTest(minute=minute), closing(ra.ResearchArchive(self.root/str(minute))) as a:
                self.history(a, missing=minute)
                result = fc.replay(a, "2026-12-12")
                if minute < 0:
                    self.assertEqual(result["skipped"], [self.ds])
                    continue
                day, = result["days"]
                self.assertEqual(day["actual"].count(None), 1)
                self.assertIsNone(day["actual"][minute//5])
                self.assertEqual(day["score"] is None, minute == 54)

    def test_safety_error_after_issue_preserves_forecast(self):
        import spx_backtest as bt
        build = bt.build_causal_5m_bars

        def guarded(**kw):
            if kw["as_of"] == self.at + 11*fc.STEP:
                raise bt.BacktestSafetyError("damaged labels")
            return build(**kw)

        with closing(ra.ResearchArchive(self.root)) as a:
            self.history(a)
            with patch.object(bt, "build_causal_5m_bars", side_effect=guarded):
                result = fc.replay(a, "2026-12-12")
            self.assertFalse(result["skipped"])
            self.assertIsNone(result["days"][0]["score"])
            self.assertEqual(result["days"][0]["actual"].count(None), 1)

    def test_forward_bad_rows_do_not_hide_good_days_or_labels(self):
        with closing(ra.ResearchArchive(self.root)) as a:
            issued = self.now.isoformat()
            meta = dict(source="live.run_once", received_at_known=True,
                        snapshot_received=issued, bars_received=issued)
            rows = []
            for i, ds in enumerate((self.ds, "2026-12-10", "2026-12-09", "2026-12-08",
                                    "2026-12-07", "2026-12-05", "bad-date")):
                stamp = issued if ds == "bad-date" else fc.anchor(ds).isoformat()
                pred = dict(self.issue(), date=ds, issued=stamp)
                metadata = dict(meta, snapshot_received=stamp, bars_received=stamp)
                if i == 1:
                    del metadata["snapshot_received"]
                if i == 2:
                    pred["issued"] = None
                if i == 3:
                    pred["paths"][0]["targets"] = []
                if i == 4:
                    pred.pop("nodes")
                rows.append(dict(record_key=f"{fc.VERSION}:{ds}", dataset=fc.VERSION, ticker="SPX",
                                 session_date_et=ds, event_at_utc=stamp, received_at_utc=stamp,
                                 payload=pred, metadata=metadata))
            for i, recv in enumerate(("bad", 40, 10)):
                end = self.at + fc.STEP
                stamp = (end+timedelta(seconds=recv)).isoformat() if i else recv
                rows.append(dict(record_key=f"live:{i}", dataset="spx_bars_5m_live", ticker="SPX",
                                 session_date_et=self.ds, event_at_utc=end.isoformat(), received_at_utc=stamp,
                                 metadata=meta, payload=dict(self.bars[-1], end_at=end.isoformat(), close=6000+i)))
            a.append_records(rows)
            report = fc.payload(self.root, self.at + 2*fc.STEP)
            day, = report["forward"]
            self.assertEqual(day["forecast"]["date"], self.ds)
            self.assertEqual(day["actual"][0][-1], 6002)
            self.assertIsNone(day["score"])

    def test_invalid_templates_preserve_previous_exports(self):
        with closing(ra.ResearchArchive(self.root)) as a:
            self.history(a)
        template = self.root/"template.html"
        files = [self.root/(fc.VERSION+suffix) for suffix in (".json", ".html")]
        for path in files:
            path.write_text("previous")
        with patch.object(fc, "UI", template), patch("sys.argv", ["forecast", "--research-dir", str(self.root)]):
            for count in (0, 2):
                template.write_text("/*OFFLINE*/null"*count)
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    fc.main()
                self.assertEqual([p.read_text() for p in files], ["previous"]*2)
        self.assertEqual(fc.UI.read_text().count("/*OFFLINE*/null"), 1)

    def test_forecast_routes_handle_missing_file_and_empty_data(self):
        import spx_pulse_desk as desk
        from unittest.mock import Mock
        service = Mock(forecast_root=self.root)
        handler = desk.make_http_handler(service)
        request = Mock(path="/forecast")
        with patch.object(fc, "UI", self.root/"missing.html"):
            handler.do_GET(request)
        self.assertEqual(request._send_json.call_args.args[0], 404)
        request.path = "/api/forecast"
        handler.do_GET(request)
        status, data = request._send_json.call_args.args
        self.assertEqual(status, 200)
        self.assertEqual(data["checks"], fc.CHECKS)
        self.assertEqual(data["stats"], {"replay": {"n": 0}, "forward": {"n": 0}})
        self.assertFalse(service.client.mock_calls)


if __name__ == "__main__":
    unittest.main()
