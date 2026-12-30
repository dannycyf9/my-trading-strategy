"""Offline observation, restart and frozen-portfolio regression checks."""
from contextlib import closing
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from equity_swing import live_monitor
from equity_swing.calendar import session_for, trading_days_between
from equity_swing.data import LAG, STEP, load_sample
from equity_swing.data_adapter import SnapshotStore
from equity_swing.intraday_watchlist import (
    IntradayWatch, analyze, event_from_intraday, observation_slot, prepare_levels,
)
from equity_swing.live_monitor import (
    DEFAULT_RUN_ID, EquitySwingMonitor, _ledger_universe, _observe_watchlist,
)
from equity_swing.notify import EquitySwingNotifier, build_discord_payload
from equity_swing.premarket_ep import build_premarket_ep, event_from_premarket_ep
from equity_swing.snapshot import Unverified
from equity_swing.universe import ORIGINAL_L1_MEMBERS, load_universe


DAY = date(2026, 12, 30)
SESSION = session_for(DAY)
END = SESSION.start + 4 * STEP
NOW = END + LAG
FIRST = {"breakout": {}, "high": {}}


def quote(t, price=103, volume=100000):
    return dict(t=t, o=price, h=price, l=price-1, c=price, v=volume)


def daily():
    dates = trading_days_between(DAY - timedelta(days=275), DAY - timedelta(days=1))
    history = load_sample().history
    return [dict(t=s.start, o=b.o, h=b.h, l=b.l, c=b.c, v=b.v)
            for s, b in zip(dates[-len(history):], history)]


class IntradayTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.client = Mock(feed_label="IEX", snapshot_store=SnapshotStore(self.root, min_free_bytes=0))
        self.client.fetch_bars.return_value = {"ABC": daily() + [quote(SESSION.start, 900)]}
        self.pre = {"day": str(DAY), "feed": "IEX", "sources": {}, "profiles_by_sec": {}}
        self.notify = EquitySwingNotifier(self.root / "discord.sqlite3", send_enabled=True, live_http=False)
        self.bars = [quote(SESSION.start + i * STEP) for i in range(4)]
        self.client.fetch_intraday_5min.return_value = ({"ABC": self.bars}, {})

    def test_slots_only_after_completion_and_no_late_replay(self):
        self.assertIsNone(observation_slot(SESSION, END))
        self.assertEqual(observation_slot(SESSION, NOW), END)
        self.assertIsNone(observation_slot(SESSION, NOW + STEP))
        self.assertEqual(observation_slot(SESSION, NOW + 9 * STEP), END + 9 * STEP)
        half = session_for(date(2026, 11, 27))
        self.assertIsNone(observation_slot(half, half.start + 49 * STEP + LAG))

    def test_prior_only_volume_and_missing_bars(self):
        baseline = prepare_levels(self.client, SESSION, ["ABC"], {"ABC"})
        levels, indices, market = baseline
        self.assertEqual(levels["ABC"]["pivot"], F("102.5"))
        self.assertEqual(market, "UNKNOWN")
        self.assertLess(self.client.fetch_bars.call_args.kwargs["end"], SESSION.start)
        profiles = {"ABC": ((50000,) * 78,) * 20}
        quotes = {"ABC": self.bars + [quote(END, 990)]}
        def scan():
            return analyze(SESSION, END, baseline, ["ABC", "DEF"], quotes, profiles, FIRST)
        report = scan()
        row, = report["groups"]["new"]
        self.assertEqual((row["price"], row["ratio"], row["estimated"]), (103, 2, False))
        self.assertEqual(report["no_history"], ["DEF"])
        quotes["ABC"].pop(1)
        report = scan()
        self.assertFalse(report["groups"]["new"])
        self.assertEqual(report["gaps"], ["ABC"])
        self.assertIsNone(report["groups"]["incomplete"][0]["width"])
        quotes["ABC"] = self.bars[:-1]
        self.assertEqual(scan()["missing"], ["ABC"])

    def test_restart_same_slot_then_hold_and_fade(self):
        def scan(i):
            watch = IntradayWatch(self.client, self.notify, ["ABC"])
            now = NOW + i * 9 * STEP
            return watch.scan(SESSION, now, self.pre, "仅观察", lambda: now)
        self.assertEqual(scan(0)["new"], 1)
        self.assertIsNone(scan(0))
        self.assertEqual(self.client.fetch_intraday_5min.call_count, 1)
        # A revised daily high on restart must not move the previously observed pivot.
        self.client.fetch_bars.return_value["ABC"][-2]["h"] = F(110)
        for i, price, key in [(1, 104, "held"), (2, 100, "lost")]:
            self.bars.extend(quote(SESSION.start + j * STEP, price) for j in range(len(self.bars), 4 + i*9))
            result = scan(i)
            self.assertEqual(result["new"], 0)
            path = f"intraday/{DAY}-iex-preview/{result['as_of'].replace(':', '')}.json"
            report = self.client.snapshot_store.read_json(path)
            self.assertEqual(report["groups"][key][0]["first"], {"time": "09:50", "price": 103, "pivot": "205/2", "base": 12})
            self.assertIn("首见 09:50", str(event_from_intraday(report).fields))
        self.assertFalse((self.root / "portfolio.sqlite3").exists())

    def test_clock_overrun_and_no_cross_feed(self):
        watch = IntradayWatch(self.client, self.notify, ["ABC"])
        with self.assertRaisesRegex(Unverified, "STALE_WATCHLIST"):
            watch.scan(SESSION, NOW, self.pre, "", lambda: NOW + STEP)
        self.assertFalse((self.root / f"intraday/{DAY}-iex-preview/latest.json").exists())
        self.client.feed_label = "SIP"
        self.assertIsNone(watch.scan(SESSION, NOW, self.pre, "", lambda: NOW))

    def test_empty_coverage_is_explicit_and_card_size_bounded(self):
        baseline = prepare_levels(self.client, SESSION, ["ABC"], ())
        report = analyze(SESSION, END, baseline, ["ABC"], {}, {}, FIRST)
        report["monitor"] = "仅观察"
        self.assertIn("无法判断", event_from_intraday(report).summary)
        report = analyze(SESSION, END, baseline, ["ABC"], {"ABC": self.bars}, {}, FIRST)
        report["monitor"] = "仅观察"
        row = report["groups"]["new"][0]
        self.assertTrue(row["estimated"])
        for key in report["groups"]:
            report["groups"][key] = [dict(row, symbol="ABCDE", first=None, reasons=["量比未知"]*3)] * 220
        payload = build_discord_payload(event_from_intraday(report))["embeds"][0]
        total = len(payload["title"] + payload["description"] + payload["footer"]["text"])
        for f in payload["fields"]:
            self.assertLess(len(f["value"]), 1024)
            total += len(f["value"] + f["name"])
        self.assertLess(total, 6000)

    def test_old_digest_only_and_custom_mismatch_stays_blocked(self):
        full, meta = load_universe()
        old = tuple(m for m in full if (m.symbol, m.exchange) in ORIGINAL_L1_MEMBERS)
        mon = EquitySwingMonitor(state_dir=self.root, universe=old)
        with closing(mon._connect_portfolio()) as db:
            p = mon._load_or_init_portfolio(db)
            p.start_session(SESSION)
            mon._save_portfolio(db, p, "START_SESSION")
            selected, info = _ledger_universe(self.root, DEFAULT_RUN_ID, "iex", full, meta)
            self.assertEqual((len(selected), info["classified"], len(full)), (110, 110, 220))
            other, _ = _ledger_universe(self.root, DEFAULT_RUN_ID, "iex", full, dict(meta, source="file:custom"))
            with self.assertRaisesRegex(Unverified, "RUN_CONFIG_MISMATCH"):
                EquitySwingMonitor(state_dir=self.root, universe=other)._load_or_init_portfolio(db)
            self.assertEqual(mon._load_or_init_portfolio(db).config_digest, p.config_digest)

    def test_ledger_gap_still_scans_but_auth_or_budget_does_not(self):
        watch, ops = Mock(), Mock()
        watch.scan.return_value = None
        result = {"status": "RETRYABLE_BLOCK", "error": "NON_CONTIGUOUS_SESSION"}
        _observe_watchlist(watch, SESSION, NOW, self.pre, result, ops)
        self.assertIn("受阻", watch.scan.call_args.args[3])
        for code in ("BUDGET_BLOCKED", "AUTH_HALT", "HELD_BASIS_UNVERIFIED"):
            _observe_watchlist(watch, SESSION, NOW, self.pre, dict(result, error=code), ops)
        self.assertEqual(watch.scan.call_count, 1)
        watch.scan.side_effect = ValueError("broken feed")
        _observe_watchlist(watch, SESSION, NOW, self.pre, result, ops)
        ops.watchlist_failure.assert_called_once()
        self.assertEqual(result["status"], "RETRYABLE_BLOCK")

    def test_scheduled_watch_keeps_observing_without_inventing_daily_row(self):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return NOW.astimezone(tz)

        full, _ = load_universe()
        old = tuple(m for m in full if (m.symbol, m.exchange) in ORIGINAL_L1_MEMBERS)
        mon = EquitySwingMonitor(state_dir=self.root, universe=old)
        previous = session_for(date(2026, 12, 28))
        with closing(mon._connect_portfolio()) as db:
            p = mon._load_or_init_portfolio(db)
            p.start_session(previous)
            p.mark_close(previous, {}, {})
            mon._save_portfolio(db, p, "MARK_CLOSE")
        pre = dict(self.pre, snapshot_id=f"IEX-{DAY}")
        with patch.object(live_monitor, "datetime", Clock), patch.object(live_monitor.signal, "signal"), \
                patch.object(live_monitor, "AlpacaDataClient", return_value=self.client), \
                patch.object(live_monitor, "configure_rotating_logger"), \
                patch.object(EquitySwingMonitor, "prepare_premarket", return_value=pre):
            with patch.object(live_monitor, "IntradayWatch") as iex:
                live_monitor.main(["--watch", "--state-dir", str(self.root), "--max-cycles", "1"])
                iex.assert_not_called()
            rc = live_monitor.main(["--watch", "--state-dir", str(self.root), "--max-cycles", "1", "--track", "ABC"])
        self.assertEqual(rc, 1)
        result = self.client.snapshot_store.read_json(f"intraday/{DAY}-iex-preview/0950.json")
        self.assertEqual(result["scanned"], 221)
        self.assertIn("NON_CONTIGUOUS_SESSION", result["monitor"])
        with closing(mon._connect_portfolio()) as db:
            self.assertEqual(mon._load_or_init_portfolio(db).to_dict(), p.to_dict())

    def test_premarket_cutoff_previous_close_and_quiet_day(self):
        self.client.feed = "sip"
        self.client.feed_label = "SIP"
        now = SESSION.start - 7 * STEP
        cutoff = now - 4 * STEP
        dates = trading_days_between(DAY - timedelta(days=275), DAY - timedelta(days=1))
        rows = [quote(d.start, 100) for d in dates]
        self.client.fetch_bars.side_effect = [
            {"QQQ": rows, "ABC": rows, "STALE": rows, "OLD": rows[:-1], "NONE": rows},
            {"ABC": [quote(cutoff - STEP, 101), quote(cutoff, 200)],
             "STALE": [quote(cutoff - STEP*3)], "OLD": [quote(cutoff - STEP)]},
        ]
        rep = build_premarket_ep(self.client, target_date=DAY, universe_members=(), universe_meta={},
                                 tracked_symbols=("ABC", "STALE", "OLD", "NONE"), now_utc=now)
        self.assertEqual(rep["missing_close"], ["OLD"])
        self.assertEqual(rep["no_trade"], ["NONE"])
        self.assertEqual(rep["stale"], ["STALE"])
        self.assertEqual(rep["leaders"][0]["gap_pct"], "+1.0%")
        self.assertIn("成交额前三", str(event_from_premarket_ep(rep).fields))
        self.assertFalse(rep["candidates"])
