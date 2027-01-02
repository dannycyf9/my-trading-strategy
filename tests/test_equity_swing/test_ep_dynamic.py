"""Offline EP universe, same-feed extension, catalyst attribution and failure modes."""
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

from equity_swing import ep_news, ep_universe, moomoo_watch
from equity_swing.alpaca_client import AlpacaDataClient
from equity_swing.calendar import trading_days_between
from equity_swing.data import ET
from equity_swing.data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from equity_swing.moomoo_market import OpenDMarket, screen
from equity_swing.premarket_ep import build_premarket_ep, event_from_premarket_ep, render_premarket_launchd_plist
from equity_swing.snapshot import Unverified
from equity_swing.universe import UniverseMember

DAY = date(2027, 1, 4)
NOW = datetime(2027, 1, 4, 8, 55, tzinfo=ET)
READY = datetime(2027, 1, 2, 12, tzinfo=ET)
PRIOR = trading_days_between(DAY - timedelta(days=275), DAY - timedelta(days=1))
START = PRIOR[-1].close
COPPER = ("FCX", "IE", "TGB")
MEMBERS = {s: dict(names=[name], industry=industry) for s, name, industry in (
    ("FCX", "Freeport-McMoRan", "Copper"), ("TGB", "Taseko Mines", "Copper"),
    ("IE", "Ivanhoe Electric", "Copper"), ("SA", "Seabridge Gold", "Gold"),
    ("NVDA", "Nvidia", "Semiconductors"), ("BRK.B", "Berkshire", "Insurance"),
    ("XYZ.PRA", "Stock", "Banks"), ("STRD", "STRATEGY PREF SER A", "Software"))}


def article(title, *tags, when=NOW):
    return dict(headline=title, symbols=list(tags), created_at=when.isoformat())


def bar(dt, c):
    return dict(t=dt.isoformat(), o=str(c), h=str(c+3), l=str(c-3), c=str(c), v=1_000_000)


class Tape:
    """Use real batching, timestamp parsing, pricing, budget and local persistence."""
    def __init__(self):
        self.calls = Counter()
        self.histories = []
        self.failure = False
        self.conflict = False

    def __call__(self, url, headers, timeout):
        q = parse_qs(urlparse(url).query)
        syms = q["symbols"][0].split(",")
        if "/news" in url:
            self.calls["news"] += 1
            assert datetime.fromisoformat(q["start"][0]) == START
            assert datetime.fromisoformat(q["end"][0]) == NOW
            rows = []
            if len(syms) > 1:
                assert tuple(syms) == COPPER
                rows = [article("Copper tariffs announced", "FCX")]
            if syms == ["FCX"]:
                rows = [article("Freeport-McMoRan reports earnings", "FCX")]
            return 200, {}, {"news": rows}
        assert q["feed"] == ["sip"] and q["adjustment"] == ["raw"]
        end = datetime.fromisoformat(q["end"][0])
        if q["timeframe"] == ["5Min"]:
            assert end == NOW - timedelta(minutes=20)
            self.calls["premarket"] += 1
            if self.failure and "IE" in syms:
                return 500, {}, {}
            rows = {s: [bar(end-timedelta(minutes=5), 112 if s in COPPER else 100),
                        bar(end, 180)] for s in syms}
        elif datetime.fromisoformat(q["start"][0]).astimezone(ET).date() == START.date():
            self.calls["prior"] += 1
            rows = {s: [bar(PRIOR[-1].start, 100)] for s in syms}
        else:
            self.calls["history"] += 1
            self.histories.extend(syms)
            rows = {s: [bar(d.start, 300+i if s == "QQQ" else 100) for i, d in enumerate(PRIOR)]
                    for s in syms}
            if self.conflict and "IE" in rows:
                rows["IE"][-1] = bar(PRIOR[-1].start, 101)
        return 200, {}, {"bars": rows}


class DynamicTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = SnapshotStore(Path(tmp.name)/"pool", min_free_bytes=0)
        self.tape = Tape()
        self.client = AlpacaDataClient(
            feed="sip", budget=AlpacaBudgetCoordinator(Path(tmp.name)/"budget.db", headroom_pct=.3),
            transport=self.tape, credentials_resolver=lambda: ("mock", "mock"), rss_bytes_fn=lambda: 1024)

    def freeze(self):
        ep_universe.freeze(self.store, MEMBERS, dict(complete=True, eligible=len(MEMBERS)), READY, READY)

    def scan(self, **kwargs):
        return build_premarket_ep(self.client, target_date=DAY, now_utc=NOW,
                                  universe_members=(UniverseMember("US:NASDAQ:NVDA", "NVDA", "NASDAQ"),),
                                  universe_meta={}, dynamic_store=self.store, **kwargs)

    def test_screen_freezes_liquid_nonleaders_without_history_or_overwrite(self):
        client = Mock(feed=OpenDMarket.feed, names={s: set(m["names"]) for s, m in MEMBERS.items()})
        batch = [(s, 10, 210_000_000, [20-i]*3, "Copper")
                 for i, s in enumerate([*MEMBERS, "QQQ", "SPY", "OTC"])]
        client.listed.side_effect = lambda syms: syms - {"OTC"}
        client.page.return_value = batch, len(batch), None
        self.assertEqual(set(screen(client)[0]), {"FCX"})
        with patch.object(moomoo_watch, "clock", return_value=READY):
            moomoo_watch.prepare_ep(client, self.store)
            with self.assertRaisesRegex(Unverified, "ALREADY_FROZEN"):
                moomoo_watch.prepare_ep(client, self.store)
        client.daily.assert_not_called()
        members, status = ep_universe.load(self.store, DAY, NOW)
        self.assertEqual(status["excluded_preferred"], 2)
        self.assertEqual(set(members), set(MEMBERS)-{"XYZ.PRA", "STRD"})
        self.assertEqual(members["IE"], MEMBERS["IE"])

    def test_holiday_half_day_window_and_tamper(self):
        self.assertEqual(ep_universe.window(READY), (START.date(), DAY))
        self.assertEqual(ep_universe.window(datetime(2026, 12, 24, 13, 20, tzinfo=ET))[1], date(2026, 12, 28))
        for dt in (START + timedelta(minutes=19), NOW.replace(hour=4, minute=0)):
            with self.assertRaises(Unverified):
                ep_universe.window(dt)
        with self.assertRaises(Unverified):
            ep_universe.freeze(self.store, MEMBERS, dict(complete=False), READY, READY)
        self.freeze()
        self.assertFalse(ep_universe.load(self.store, DAY, READY-timedelta(seconds=1))[0])
        path = ep_universe.path(DAY)
        doc = self.store.read_json(path)
        self.store.write_json(ep_universe.path(DAY+timedelta(days=1)), doc)
        self.assertEqual(ep_universe.load(self.store, DAY+timedelta(days=1), NOW)[1]["status"], "INVALID")
        doc["members"]["IE"]["industry"] = "Gold"
        self.store.write_json(path, doc)
        self.assertEqual(self.scan()["universe"]["status"], "INVALID")

    def test_scheduled_close_publishes_both_lists_and_keeps_existing_freeze(self):
        client = Mock(feed=OpenDMarket.feed, names={"IE": {"Ivanhoe Electric"}})
        client.listed.side_effect = lambda syms: syms
        client.page.return_value = ([(s, 10, 210_000_000, [20-i]*3, "Copper")
                                     for i, s in enumerate(COPPER)], 3, None)
        with patch.object(moomoo_watch, "clock", return_value=START+timedelta(minutes=35)), \
                patch.object(moomoo_watch, "build_levels",
                             return_value=dict(levels={"FCX": {}}, no_history=[], ready_at=START.isoformat())):
            result = moomoo_watch.prepare(client, PRIOR[-1], self.store, ())
            self.assertEqual(result["ep"]["count"], 3)
            self.assertEqual(result["usable"], 1)
            self.assertEqual(client.page.call_count, 1)
            with self.assertRaisesRegex(Unverified, "CLOSE_ALREADY_FROZEN"):
                moomoo_watch.prepare(client, PRIOR[-1], self.store, ())
        self.assertEqual(set(ep_universe.load(self.store, DAY, NOW)[0]), set(COPPER))

    def test_fixed_only_template_and_explicit_iex_never_expand(self):
        self.freeze()
        self.assertIn("--fixed-only", render_premarket_launchd_plist(workdir=self.store.root, fixed_only=True))
        self.assertNotIn("--fixed-only", render_premarket_launchd_plist(workdir=self.store.root))
        other = Mock(feed="iex", feed_label="IEX")
        other.fetch_bars.return_value = {}
        with patch.object(ep_universe, "load") as load:
            report = build_premarket_ep(other, target_date=DAY, universe_members=(), universe_meta={},
                                        now_utc=NOW, dynamic_store=self.store)
        load.assert_not_called()
        self.assertEqual(report["universe"]["status"], "FIXED")

    def test_extension_dedup_timing_and_sector_card(self):
        self.freeze()
        report = self.scan()
        u = report["universe"]
        self.assertEqual((u["added"], u["added_comparable"], u["added_candidates"]), (5, 5, 3))
        self.assertEqual(self.tape.histories, ["NVDA", "QQQ", *COPPER])
        self.assertEqual(report["funnel"]["scanned"], 6)
        self.assertEqual(report["news_summary"]["contextual"], 2)
        direct, ie, tgb = report["candidates"]
        self.assertEqual((direct["symbol"], direct["news_status"]), ("FCX", "DIRECT"))
        for row in (ie, tgb):
            self.assertEqual((row["sector_tagged"], row["sector_peers"]), (["FCX"], list(COPPER)))
            self.assertEqual((row["news_status"], row["last_et"], row["gap_pct"]), ("SECTOR", "08:35", "+12.0%"))
            self.assertIn("fetched_at", row["news_evidence"])
        fields = str(event_from_premarket_ep(report).fields)
        for label in ("行业背景", "Copper", "FCX＋", "Freeport-McMoRan"):
            self.assertIn(label, fields)
        no_news = self.scan(include_news=False)
        self.assertEqual(no_news["funnel"], report["funnel"])
        self.assertEqual(self.tape.calls["news"], 4)

    def test_missing_or_partial_scan_falls_back_to_fixed_and_tracked(self):
        fixed = self.scan(tracked_symbols=("FCX",))
        self.assertEqual(fixed["universe"]["status"], "MISSING")
        self.freeze()
        self.tape.failure = True
        failed = self.scan(tracked_symbols=("FCX",))
        self.assertEqual(failed["universe"]["status"], "FETCH_FAILED")
        self.assertEqual(failed["funnel"], fixed["funnel"])
        self.assertTrue(failed["candidates"][0]["tracked"])
        self.assertIn("仅固定池", event_from_premarket_ep(failed).summary)

    def test_conflicting_prior_suppresses_gap_and_sector(self):
        self.freeze()
        self.tape.conflict = True
        report = self.scan()
        self.assertEqual(report["missing_close"], ["IE"])
        self.assertEqual(report["news_summary"]["sectors"], 0)
        self.assertEqual(report["universe"]["added_candidates"], 2)


class NewsTests(unittest.TestCase):
    def test_names_ambiguous_tokens_noise_and_time_bounds(self):
        names = ["Seabridge Gold", "西桥黄金"]
        for title in ("Seabridge Gold announces deal", "西桥黄金获批", "Deal (SA)", "$SA approval", "SA.US outlook"):
            self.assertTrue(ep_news.mentions(title, "SA", names))
        for title in ("Total Energy SA announces deal", "SA joins", "SAP", "NASA"):
            self.assertFalse(ep_news.mentions(title, "SA", names))
        self.assertFalse(ep_news.mentions("HBM 存储芯片需求上升", "HBM", ["Hudbay Minerals"]))
        rows = [article(t, "SA") for t in ("$SA shares jump 10%", "SA.US 除息", "SA.US 内部人减持",
                                           "Insider sells $SA", "SA.US 涨超5%", "Premarket movers (SA)")]
        rows += [article("$SA deal", when=NOW+timedelta(seconds=1)),
                 article("$SA deal", when=START-timedelta(seconds=1)),
                 dict(article("$SA deal"), updated_at=(NOW+timedelta(minutes=1)).isoformat()),
                 {"headline": "$SA deal"}, {"headline": "$SA deal", "created_at": "bad"}]
        self.assertEqual(list(ep_news.articles(rows, START, NOW)), [])
        self.assertEqual(len(list(ep_news.articles([article("$SA shares surge after approval", when=START)],
                                                   START, NOW))), 1)

    def test_sector_requires_industry_and_tag_and_never_fills_errors(self):
        for title, tag, expected in [("铜关税调整", "FCX", "SECTOR"), ("Copper tariffs", "TSLA", "EMPTY"),
                                     ("Mining demand", "FCX", "EMPTY")]:
            client = Mock()
            client.fetch_ep_news.side_effect = [
                ([article("FCX dividend", "TSLA")], False), ([], False), Unverified("HTTP_500"),
                ([article(title, tag)], True)]
            rows = [dict(symbol=s, industry="Copper") for s in COPPER]
            counts = ep_news.enrich(client, rows, [], [], MEMBERS, START, NOW)
            self.assertEqual(rows[0]["news_status"], "SECTOR" if expected == "SECTOR" else "FILTERED")
            self.assertEqual(rows[1]["news_status"], expected)
            self.assertEqual(rows[2]["news_status"], "ERROR")
            self.assertEqual(counts["errors"], 1)
            self.assertEqual(counts["truncated"], 1)

    def test_near_movers_never_make_third_peer_and_budgets_are_bounded(self):
        client = Mock()
        client.fetch_ep_news.return_value = ([], False)
        rows = [dict(symbol=s, industry="Copper") for s in COPPER]
        self.assertEqual(ep_news.enrich(client, rows[:2], [], rows[2:], {}, START, NOW)["sectors"], 0)
        rows = [dict(symbol=f"S{i}", industry="Copper") for i in range(30)]
        counts = ep_news.enrich(client, rows, [], [], {}, START, NOW)
        self.assertEqual((counts["companies"], counts["sectors"]), (8, 1))
        self.assertNotIn("news_status", rows[8])

    def test_sector_failure_is_not_evidence_and_unknown_industry_never_clusters(self):
        client = Mock()
        client.fetch_ep_news.side_effect = [([], False)]*3 + [Unverified("HTTP_500")]
        rows = [dict(symbol=s, industry="Copper") for s in COPPER]
        counts = ep_news.enrich(client, rows, [], [], MEMBERS, START, NOW)
        self.assertEqual(counts["errors"], 1)
        self.assertTrue(all(not r["has_headline"] and r["sector_status"] == "ERROR" for r in rows))
        client.fetch_ep_news.side_effect = [([], False)]*3
        rows = [dict(symbol=s, industry="UNKNOWN") for s in COPPER]
        self.assertEqual(ep_news.enrich(client, rows, [], [], {}, START, NOW)["sectors"], 0)
