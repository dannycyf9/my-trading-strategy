"""Phase 4 offline mocked unit tests for AlpacaDataClient, universe, and EquitySwingMonitor."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from fractions import Fraction as F
import json
from pathlib import Path
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

from equity_swing.alpaca_client import (
    DEFAULT_HEADROOM_PCT,
    MAX_RSS_BYTES,
    AlpacaDataClient,
    configure_rotating_logger,
    validate_readonly_url,
)
from equity_swing.calendar import session_for, trading_days_between
from equity_swing.data import ET, LAG, STEP, Bar, Session
from equity_swing.data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from equity_swing.execution import Costs
from equity_swing.portfolio import Print
from .test_portfolio_continuous import _intent, _sel
from equity_swing.journal import WriterLock
from equity_swing.live_monitor import (
    EquitySwingMonitor,
    benchmark_closes,
    render_launchd_plist,
    seconds_until_next_bar_check,
)
from equity_swing.notify import EquitySwingNotifier
from equity_swing.snapshot import Unverified
from equity_swing.universe import UniverseMember, load_universe

_MOCK_HOOK = "https://discord.com/api/webhooks/" + "999999999999999999/mock_token_abc"


def _bar_dict(dt_et: datetime, o: str, h: str, l: str, c: str, v: int, vw: str | None = None) -> dict:
    row = {
        "t": dt_et.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "o": o,
        "h": h,
        "l": l,
        "c": c,
        "v": v,
    }
    if vw is not None:
        row["vw"] = vw
    return row


class AlpacaClientAndUniverseTests(unittest.TestCase):
    def test_readonly_url_validation_blocks_trading_and_non_get(self) -> None:
        validate_readonly_url("https://data.alpaca.markets/v2/stocks/bars?symbols=QQQ", "GET")
        validate_readonly_url("https://data.alpaca.markets/v1beta1/news?symbols=NVDA", "GET")
        for bad_url, method in (
            ("https://paper-api.alpaca.markets/v2/orders", "GET"),
            ("https://api.alpaca.markets/v2/account", "GET"),
            ("https://data.alpaca.markets/v2/orders", "GET"),
            ("https://data.alpaca.markets/v2/stocks/bars", "POST"),
            ("http://data.alpaca.markets/v2/stocks/bars", "GET"),
        ):
            with self.assertRaisesRegex(Unverified, "DISALLOWED_ALPACA_ENDPOINT"):
                validate_readonly_url(bad_url, method)

    def test_multiday_profiles_split_without_suppressing_truncation(self):
        with tempfile.TemporaryDirectory() as tmp:
            budget = AlpacaBudgetCoordinator(Path(tmp) / "budget.sqlite3")
            batches = []
            def transport(url, headers, timeout):
                params = parse_qs(urlparse(url).query)
                names = params["symbols"][0].split(",")
                batches.append((len(names), "page_token" in params))
                return 200, {}, {"bars": {}, "next_page_token": None if "page_token" in params else "next"}
            client = AlpacaDataClient(budget=budget, credentials_resolver=lambda: ("a", "b"),
                                      transport=transport, rss_bytes_fn=lambda: 0)
            symbols = [f"T{i:02}" for i in range(11)]
            start = datetime(2026, 11, 25, 9, 30, tzinfo=ET)
            end = datetime(2026, 12, 28, 16, tzinfo=ET)
            bars = client.fetch_bars(symbols, timeframe="5Min", start=start, end=end)
            self.assertEqual(sorted(bars), symbols)
            self.assertEqual(batches, [(5, False), (5, True)] * 2 + [(1, False), (1, True)])
            batches.clear()
            client.fetch_bars(symbols, timeframe="5Min", start=end-STEP, end=end)
            self.assertEqual(batches, [(11, False), (11, True)])
            client.max_pages_per_batch = 1
            with self.assertRaisesRegex(Unverified, "PAGINATION_TRUNCATED"):
                client.fetch_bars(symbols, timeframe="5Min", start=start, end=end)

    def test_batch_chunking_headroom_rss_and_feed_homogeneity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            budget = AlpacaBudgetCoordinator(
                tmp_path / "budget.sqlite3", rpm_limit=200, headroom_pct=DEFAULT_HEADROOM_PCT
            )
            self.assertEqual(budget.effective_rpm, 140)
            logger = configure_rotating_logger(tmp_path / "logs" / "p4.log", name="test_p4_logger")
            seen_urls: list[str] = []

            def _transport(url: str, headers: dict, timeout_s: float):
                seen_urls.append(url)
                qs = parse_qs(urlparse(url).query)
                syms = qs["symbols"][0].split(",")
                ts = datetime(2026, 12, 24, 9, 30, tzinfo=ET)
                return 200, {}, {
                    "bars": {s: [_bar_dict(ts, "100", "102", "99", "101", 1000)] for s in syms},
                    "next_page_token": None,
                }

            client = AlpacaDataClient(
                feed="iex",
                budget=budget,
                credentials_resolver=lambda: ("mock-key", "mock-sec"),
                transport=_transport,
                rss_bytes_fn=lambda: 1024,
                logger=logger,
            )

            # Feed mismatch rejected before making any HTTP call.
            with self.assertRaisesRegex(Unverified, "MIXED_FEED"):
                client.fetch_bars(
                    ["AAPL"], timeframe="1Day",
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                    end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
                    expected_feed="SIP",
                )
            self.assertEqual(len(seen_urls), 0)

            # 55 symbols split into 2 batches (50 + 5).
            syms_55 = [f"SYM{i:02d}" for i in range(55)]
            bars = client.fetch_bars(
                syms_55, timeframe="1Day",
                start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(len(bars), 55)
            self.assertEqual(len(seen_urls), 2)
            self.assertEqual(len(parse_qs(urlparse(seen_urls[0]).query)["symbols"][0].split(",")), 50)
            self.assertEqual(len(parse_qs(urlparse(seen_urls[1]).query)["symbols"][0].split(",")), 5)
            self.assertTrue((tmp_path / "logs" / "p4.log").exists())

            # RSS >= 1 GiB halts client.
            oom_client = AlpacaDataClient(
                feed="iex",
                budget=budget,
                credentials_resolver=lambda: ("mock-key", "mock-sec"),
                transport=_transport,
                rss_bytes_fn=lambda: MAX_RSS_BYTES,
            )
            with self.assertRaisesRegex(Unverified, "RSS_LIMIT_EXCEEDED"):
                oom_client.fetch_bars(
                    ["AAPL"], timeframe="1Day",
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                    end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
                )

            # 429 cooldown and 403 auth halt propagated cleanly.
            t_now = 1_800_000_000.0
            c429 = AlpacaDataClient(
                feed="iex",
                budget=AlpacaBudgetCoordinator(tmp_path / "b429.sqlite3", headroom_pct=0.30),
                credentials_resolver=lambda: ("k", "s"),
                transport=lambda u, h, t: (429, {"Retry-After": "15"}, {}),
                rss_bytes_fn=lambda: 1024,
            )
            with self.assertRaisesRegex(Unverified, "HTTP_429_RATE_LIMITED"):
                c429.fetch_bars(
                    ["AAPL"], timeframe="1Day",
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                    end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
                    now_epoch=t_now,
                )

            c403 = AlpacaDataClient(
                feed="iex",
                budget=AlpacaBudgetCoordinator(tmp_path / "b403.sqlite3", headroom_pct=0.30),
                credentials_resolver=lambda: ("k", "s"),
                transport=lambda u, h, t: (403, {}, {}),
                rss_bytes_fn=lambda: 1024,
            )
            with self.assertRaisesRegex(Unverified, "HTTP_403_AUTH_HALT"):
                c403.fetch_bars(
                    ["AAPL"], timeframe="1Day",
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                    end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
                    now_epoch=t_now,
                )
            with self.assertRaisesRegex(Unverified, "BUDGET_BLOCKED:HTTP_403_AUTH_HALT"):
                c403.fetch_bars(
                    ["AAPL"], timeframe="1Day",
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
                    end=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
                    now_epoch=t_now + 60,
                )

            # Delayed feed TTL > 300s -> LABEL_ONLY_TTL_EXPIRED.
            sess = session_for(datetime(2026, 12, 28, 9, 30, tzinfo=ET).date())
            b0930 = sess.start
            c_delay = AlpacaDataClient(
                feed="sip",
                budget=AlpacaBudgetCoordinator(tmp_path / "bd.sqlite3", headroom_pct=0.30),
                credentials_resolver=lambda: ("k", "s"),
                transport=lambda u, h, t: (200, {}, {"bars": {"AAPL": [_bar_dict(b0930, "100", "101", "99", "100", 500)]}, "next_page_token": None}),
                rss_bytes_fn=lambda: 1024,
            )
            _, ttl_map = c_delay.fetch_intraday_5min(["AAPL"], sess, as_of=b0930 + timedelta(minutes=11))
            self.assertEqual(ttl_map["AAPL"], "LABEL_ONLY_TTL_EXPIRED")

            # Probe uses the shared halt on SIP 403, including future probes.
            def _probe_tx(url: str, h: dict, t: float):
                feed_q = parse_qs(urlparse(url).query)["feed"][0]
                if feed_q == "sip":
                    return 403, {}, {}
                return 200, {}, {"bars": {"QQQ": [_bar_dict(b0930, "500", "501", "499", "500", 100)]}}

            c_probe = AlpacaDataClient(
                feed="iex",
                budget=AlpacaBudgetCoordinator(tmp_path / "bp.sqlite3", headroom_pct=0.30),
                credentials_resolver=lambda: ("k", "s"),
                transport=_probe_tx,
                rss_bytes_fn=lambda: 1024,
            )
            probe = c_probe.probe_permissions()
            self.assertEqual(probe["nightwatch_quota_used"], 0)
            self.assertEqual(probe["broker_endpoints_touched"], 0)
            self.assertTrue(probe["iex"]["accessible"])
            self.assertFalse(probe["sip"]["accessible"])
            self.assertEqual(probe["recommended_free_feed"], "iex")
            self.assertEqual(c_probe.budget.state()["global_halt_reason"], "HTTP_403_AUTH_HALT")
            c_probe._transport = lambda *args: self.fail("probe bypassed halt")
            self.assertIsNone(c_probe.probe_permissions()["recommended_free_feed"])

    def test_universe_filters_non_common_and_discloses_l1(self) -> None:
        members, meta = load_universe()
        self.assertEqual(meta["evidence_level"], "L1_CURATED_WATCHLIST")
        self.assertTrue(meta["survivorship_bias_disclosed"])
        self.assertFalse(meta["pit_verified"])
        self.assertTrue(all(m.symbol != "QQQ" for m in members))
        self.assertGreaterEqual(len(members), 30)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "uni.json"
            p.write_text(json.dumps([
                {"security_id": "US:NASDAQ:NVDA", "symbol": "NVDA", "exchange": "NASDAQ", "kind": "COMMON_STOCK"},
                {"security_id": "US:NASDAQ:QQQ", "symbol": "QQQ", "exchange": "NASDAQ", "kind": "COMMON_STOCK"},
                {"security_id": "US:NYSE:SPY", "symbol": "SPY", "exchange": "NYSE", "kind": "ETF"},
                {"security_id": "US:NYSE:BABA", "symbol": "BABA", "exchange": "NYSE", "kind": "ADR"},
                {"security_id": "US:NYSE:O", "symbol": "O", "exchange": "NYSE", "kind": "REIT"},
                {"security_id": "US:NASDAQ:SPACU", "symbol": "SPACU", "exchange": "NASDAQ", "kind": "SPAC"},
                {"security_id": "US:OTC:PENNY", "symbol": "PENNY", "exchange": "OTC", "kind": "COMMON_STOCK"},
            ]), encoding="utf-8")
            filtered, fmeta = load_universe(p)
            self.assertEqual([m.symbol for m in filtered], ["NVDA"])
            self.assertEqual(fmeta["observed"], 7)
            self.assertEqual(fmeta["excluded"], 6)
            self.assertEqual(fmeta["exclusion_reasons"]["BENCHMARK_ONLY"], 1)
            self.assertEqual(fmeta["exclusion_reasons"]["DISALLOWED_KIND:ETF"], 1)
            self.assertEqual(fmeta["exclusion_reasons"]["DISALLOWED_KIND:ADR"], 1)
            self.assertEqual(fmeta["exclusion_reasons"]["DISALLOWED_EXCHANGE:OTC"], 1)


def attest(state_dir, sess):
    directory = state_dir / "evidence"
    directory.mkdir(exist_ok=True, parents=True)
    day = sess.start.date()
    (directory / f"{day}-iex.json").write_text(json.dumps({
        "day": str(day), "feed": "IEX", "from": str(day - timedelta(days=275)),
        "known_at": sess.start.isoformat(), "unchanged": ["US:NASDAQ:EP1"],
        "normal_open_at": {"US:NASDAQ:EP1": sess.start.isoformat()},
    }))


class EquitySwingMonitorTests(unittest.TestCase):
    def _build_ep_mock_transport(self, target_sess: Session, intraday_bars: list[dict], *, missing_at: set[datetime] | None = None):
        prior_sessions = trading_days_between(target_sess.start.date() - timedelta(days=275), target_sess.start.date() - timedelta(days=1))
        qqq_daily = [
            _bar_dict(s.start, str(300 + i), str(302 + i), str(299 + i), str(301 + i), 1_000_000)
            for i, s in enumerate(prior_sessions)
        ]
        # Flat liquid EP stock ($100, ADR = 6%, dollar vol = $100M >= $20M, neglect R63=0, R20=0).
        ep_daily = [
            _bar_dict(s.start, "100", "103", "97.16", "100", 1_000_000)
            for s in prior_sessions
        ]
        reg_20 = [s for s in prior_sessions if not s.half][-20:]
        ep_hist_5m = []
        for s in reg_20:
            for idx in range(78):
                ep_hist_5m.append(_bar_dict(s.start + idx * STEP, "100", "101", "99", "100", 10_000))

        def _transport(url: str, headers: dict, timeout_s: float):
            qs = parse_qs(urlparse(url).query)
            tf = qs["timeframe"][0]
            syms = qs["symbols"][0].split(",")
            start_dt = datetime.fromisoformat(qs["start"][0])
            bars_out: dict[str, list[dict]] = {}
            if tf == "1Day":
                for s in syms:
                    bars_out[s] = qqq_daily if s == "QQQ" else ep_daily
            elif tf == "5Min" and start_dt.date() < target_sess.start.date():
                for s in syms:
                    bars_out[s] = ep_hist_5m if s == "EP1" else []
            else:
                for s in syms:
                    if s == "EP1":
                        rows = [
                            r for r in intraday_bars
                            if missing_at is None or datetime.fromisoformat(r["t"].replace("Z", "+00:00")).astimezone(ET) not in missing_at
                        ]
                        bars_out[s] = rows
                    else:
                        bars_out[s] = []
            return 200, {}, {"bars": bars_out, "next_page_token": None}

        return _transport

    def _review_monitor(self, root, sess, rows, *, clock=None, drop_qqq=False):
        tx = self._build_ep_mock_transport(sess, rows)

        def mocked(url, headers, timeout):
            status, response, data = tx(url, headers, timeout)
            if drop_qqq and "QQQ" in data["bars"]:
                data["bars"]["QQQ"] = data["bars"]["QQQ"][:-1]
            return status, response, data

        client = AlpacaDataClient(feed="iex", budget=AlpacaBudgetCoordinator(root / "budget.db"),
                                  credentials_resolver=lambda: ("mock", "mock"), transport=mocked)
        uni = (UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ", "COMMON_STOCK"),)
        mon = EquitySwingMonitor(state_dir=root, client=client, universe=uni, now_fn=clock,
                                 costs=Costs(0), fee_schedule=None)
        return mon, mon.prepare_premarket(sess, now=sess.start - STEP)

    def _seed(self, mon, pre, sess, *, close=False):
        sec = "US:NASDAQ:EP1"
        with closing(mon._connect_portfolio()) as db:
            port = mon._load_or_init_portfolio(db)
            port.start_session(sess)
            a = sess.start + 3 * STEP
            d = a - STEP + LAG
            selection = _sel("RISK_ON", {sec: _intent(d, a, 100, 98)}, {sec: (1, 1, 1)})
            selection["sources"] = pre["sources"]
            port.reserve_slot(selection, d)
            port.execute_slot(sess, a, {sec: Print(pre["sources"][sec], a, F(100))})
            if close:
                port.mark_close(sess, {sec: F(101)}, {sec: F(102)})
            mon._save_portfolio(db, port, "seed")

    def test_review_restart_without_buy_executes_open_exit(self):
        s = session_for(datetime(2026, 12, 28).date())
        nxt = session_for(s.start.date() + timedelta(days=1))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mon, pre = self._review_monitor(root, s, [])
            self._seed(mon, pre, s, close=True)
            mon, pre = self._review_monitor(root, nxt, [_bar_dict(nxt.start, "101", "102", "100", "101", 100)])
            attest(root, nxt)
            out = mon.run_cycle(nxt, pre, now=nxt.start + STEP + LAG)
            self.assertEqual(out["positions"], [])
            with closing(mon._connect_portfolio()) as db:
                restored = mon._load_or_init_portfolio(db)
                self.assertEqual([e["reason"] for e in restored.events], ["OPEN", "SMA10"])

    def test_verified_split_rebases_before_open_and_never_applies_twice(self):
        s = session_for(datetime(2026, 12, 28).date())
        nxt = session_for(s.start.date() + timedelta(days=1))
        sec = "US:NASDAQ:EP1"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mon, pre = self._review_monitor(root, s, [])
            self._seed(mon, pre, s, close=True)
            mon, pre = self._review_monitor(root, nxt, [_bar_dict(nxt.start, "51", "52", "50", "51", 100)])
            attest(root, nxt)
            path = root / "evidence" / f"{nxt.start.date()}-iex.json"
            evidence = json.loads(path.read_text())
            evidence.update(unchanged=[], splits=[{
                "security": sec, "action_id": "A2", "effective": str(nxt.start.date()),
                "known": (nxt.start - STEP).isoformat(), "version": "raw-unadjusted-v1", "ratio": "2/1",
            }])
            path.write_text(json.dumps(evidence))
            now = nxt.start + STEP + LAG
            _, _, splits = mon._session_evidence(nxt, now)
            self.assertEqual(mon._exit_closes(nxt.start.date(), sec, (F(100), F(102)), splits), (50, 51))
            for _ in range(2):
                self.assertEqual(mon.run_cycle(nxt, pre, now=now)["positions"], [])
            with closing(mon._connect_portfolio()) as db:
                restored = mon._load_or_init_portfolio(db)
                self.assertEqual([e["reason"] for e in restored.events], ["OPEN", "REBASE", "SMA10"])
                self.assertEqual(restored.events[-1]["qty"], -100)
                self.assertEqual(restored.equity(), 25100)

    def test_review_crash_after_commit_recovers_only_unsent_fault(self):
        s = session_for(datetime(2026, 12, 28).date())
        now = s.start + 4 * STEP + LAG
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mon, pre = self._review_monitor(root, s, [])
            self._seed(mon, pre, s)
            attest(root, s)
            mon._notifier = EquitySwingNotifier(mon.discord_db, send_enabled=True)
            with WriterLock(mon.lock_path), closing(mon._connect_portfolio()) as db:
                mon._run_cycle_locked(db, s, pre, now=now)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM portfolio_outbox").fetchone()[0], 1)
            restarted, pre = self._review_monitor(root, s, [])
            restarted._notifier = EquitySwingNotifier(mon.discord_db, send_enabled=True)
            out = restarted.run_cycle(s, pre, now=now)
            self.assertEqual([n["status"] for n in out["notifications"]], ["RECORDED_DRY_RUN"])
            self.assertEqual(restarted.run_cycle(s, pre, now=now)["notifications"], [])

    def test_review_middle_gap_and_failed_transport_lock_on_disk(self):
        s = session_for(datetime(2026, 12, 28).date())
        rows = [_bar_dict(s.start + i * STEP, "100", "101", "99", "100", 100) for i in (3, 5)]
        for failure in ("gap", "transport", "basis"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                mon, pre = self._review_monitor(root, s, rows)
                self._seed(mon, pre, s)
                if failure != "basis":
                    attest(root, s)
                if failure == "transport":
                    mon.client._transport = lambda *args: (403, {}, {})
                if failure == "gap":
                    result = mon.run_cycle(s, pre, now=s.start + 6 * STEP + LAG)
                    self.assertEqual(result["status"], "HELD_DATA_LOCK")
                    self.assertTrue(result["notifications"])
                else:
                    with self.assertRaises(Unverified):
                        mon.run_cycle(s, pre, now=s.start + 6 * STEP + LAG)
                self.assertTrue(mon.status_report()["portfolio"]["locks"]["unknown_mark_lock"])

    def test_review_no_late_entry_and_no_compressed_qqq(self):
        s = session_for(datetime(2026, 12, 28).date())
        rows = [_bar_dict(s.start + i * STEP, str(o), str(h), str(l), str(c), v, str(c))
                for i, (o,h,l,c,v) in enumerate([
                    (112,114,110,113,300000), (113,113,111,112,250000),
                    (112,114,111,113,250000), (113,116,113,115,200000)])]
        deadline = s.start + 5 * STEP
        for case in ("late", "slow", "no_proof", "missing_qqq", "on_time"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                now = deadline if case == "late" else deadline - timedelta(seconds=1)
                root = Path(tmp)
                mon, pre = self._review_monitor(root, s, rows, clock=lambda: deadline if case == "slow" else now,
                                                drop_qqq=case == "missing_qqq")
                if case != "no_proof":
                    attest(root, s)
                if case == "missing_qqq":
                    self.assertEqual(pre["regime"], "UNKNOWN")
                out = mon.run_cycle(s, pre, now=now)
                self.assertEqual(bool(out["reservations"]), case == "on_time")
                self.assertEqual(out["signals_emitted"], out["reservations"])
                if case == "on_time":
                    with closing(mon._connect_portfolio()) as db:
                        port = mon._load_or_init_portfolio(db)
                        self.assertEqual(port.reservations["US:NASDAQ:EP1"].intent.decision, now)

    def test_review_benchmark_seed_is_stable_and_revisions_fail_closed(self):
        days = [s.start.date() for s in trading_days_between(datetime(2026, 1, 2).date(),
                                                             datetime(2026, 12, 28).date())]
        prices = {day: F(i + 100) for i, day in enumerate(days)}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            client = AlpacaDataClient(feed="iex", budget=AlpacaBudgetCoordinator(root / "budget.db"),
                                      snapshot_store=SnapshotStore(root, min_free_bytes=1))
            first = benchmark_closes(client, days[:-1], prices)
            second = benchmark_closes(client, days[1:], prices)
            self.assertEqual(second, (*first, prices[days[-1]]))
            prices[days[-2]] += 1
            self.assertEqual(benchmark_closes(client, days[1:], prices), ())

    def test_review_status_and_template_are_passive(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mon = EquitySwingMonitor(state_dir=root)
            self.assertFalse(mon.status_report()["portfolio"]["exists"])
            self.assertNotIn("--send", render_launchd_plist(workdir=root, feed="iex", state_dir=root))
            self.assertEqual(list(root.iterdir()), [])
            with self.assertRaises(Unverified):
                validate_readonly_url("https://data.alpaca.markets/v2/stocks/bars-extra")

    def test_full_intraday_lifecycle_dedup_writer_lock_and_status(self) -> None:
        sess = session_for(datetime(2026, 12, 28, 9, 30, tzinfo=ET).date())
        # EP1 gaps up +12% (112), 3-bar vol = 800k / 1M = 0.80 >= 0.75, crosses ORH=114 at 09:45 bar.
        # Slot bar 09:55 opens at 115, stays flat, then stops out at 10:00 bar (low=108 <= stop=110).
        intraday = [
            _bar_dict(sess.start + 0 * STEP, "112", "114", "110", "113", 300_000, "112"),
            _bar_dict(sess.start + 1 * STEP, "113", "113", "111", "112", 250_000, "112"),
            _bar_dict(sess.start + 2 * STEP, "112", "114", "111", "113", 250_000, "113"),
            _bar_dict(sess.start + 3 * STEP, "113", "116", "113", "115", 200_000, "114"),  # 09:45-09:50 -> decision 09:50:05, slot 09:55
            _bar_dict(sess.start + 4 * STEP, "115", "115", "114", "114.5", 100_000, "114.5"),  # 09:50-09:55
            _bar_dict(sess.start + 5 * STEP, "115", "116", "114", "115", 120_000, "115"),  # 09:55-10:00 (fill at 115)
            _bar_dict(sess.start + 6 * STEP, "115", "115", "108", "109", 150_000, "110"),  # 10:00-10:05 (stop hit at 110)
        ]

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "eq_state"
            sent_events: list[dict] = []

            def _discord_tx(url: str, payload: dict, timeout_s: float):
                sent_events.append(payload)
                return 204, {}

            budget = AlpacaBudgetCoordinator(state_dir / "alpaca_budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT)
            store = SnapshotStore(state_dir / "snapshots", min_free_bytes=1024)
            client = AlpacaDataClient(
                feed="iex",
                budget=budget,
                snapshot_store=store,
                credentials_resolver=lambda: ("mock-k", "mock-s"),
                transport=self._build_ep_mock_transport(sess, intraday),
                rss_bytes_fn=lambda: 1024,
            )
            notifier = EquitySwingNotifier(
                state_dir / "discord.sqlite3",
                send_enabled=True,
                live_http=True,
                webhook_resolver=lambda _: _MOCK_HOOK,
                transport=_discord_tx,
            )
            uni = (UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ", "COMMON_STOCK"),)
            mon = EquitySwingMonitor(
                state_dir=state_dir,
                run_id="p4-test",
                feed="iex",
                client=client,
                universe=uni,
                universe_meta={"observed": 1, "classified": 1},
                notifier=notifier,
                costs=Costs(bps=5),
            )
            attest(state_dir, sess)
            pre = mon.prepare_premarket(sess, now=sess.start - timedelta(minutes=10))
            self.assertEqual(pre["regime"], "RISK_ON")
            self.assertEqual(pre["funnel"]["ep_pool"], 1)

            # Cycle 1 at 09:50:10 -> EP signal emitted & reserved for slot 09:55.
            out1 = mon.run_cycle(sess, pre, now=sess.start + 4 * STEP + LAG + timedelta(seconds=5))
            self.assertEqual(out1["signals_emitted"], ["US:NASDAQ:EP1"])
            self.assertEqual(out1["reservations"], ["US:NASDAQ:EP1"])
            self.assertEqual(out1["nightwatch_quota_used"], 0)
            self.assertEqual(out1["broker_orders_placed"], 0)

            # Concurrent WriterLock blocks second writer cleanly.
            with WriterLock(mon.lock_path):
                blocked = mon.run_cycle(sess, pre, now=sess.start + 6 * STEP + LAG)
                self.assertEqual(blocked["status"], "WRITER_LOCK_HELD")

            # Cycle 2 at 10:00:10 -> executes slot 09:55 (shadow_open) & settles [09:55,10:00).
            out2 = mon.run_cycle(sess, pre, now=sess.start + 6 * STEP + LAG + timedelta(seconds=5))
            self.assertEqual(out2["positions"], ["US:NASDAQ:EP1"])

            # Cycle 3 at 10:05:10 -> settles [10:00,10:05) stop hit (shadow_close).
            out3 = mon.run_cycle(sess, pre, now=sess.start + 7 * STEP + LAG + timedelta(seconds=5))
            self.assertEqual(out3["positions"], [])

            # Cycle 4 post-close at 16:01 ET -> marks daily close & emits daily_summary.
            out4 = mon.run_cycle(sess, pre, now=sess.close + timedelta(minutes=1))
            self.assertEqual(out4["status"], "OK")

            # Restart replay produces zero duplicate opens and zero duplicate Discord sends.
            count_before = len(sent_events)
            mon_restart = EquitySwingMonitor(
                state_dir=state_dir,
                run_id="p4-test",
                feed="iex",
                client=client,
                universe=uni,
                universe_meta={"observed": 1, "classified": 1},
                notifier=notifier,
                costs=Costs(bps=5),
            )
            mon_restart.run_cycle(sess, pre, now=sess.close + timedelta(minutes=2))
            self.assertEqual(len(sent_events), count_before)

            titles = [p["embeds"][0]["title"] for p in sent_events]
            self.assertTrue(any("候选信号" in t for t in titles))
            self.assertTrue(any("本地模拟开仓" in t for t in titles))
            self.assertTrue(any("本地模拟平仓" in t for t in titles))
            self.assertTrue(any("日终汇总" in t for t in titles))

            st = mon_restart.status_report()
            self.assertTrue(st["portfolio"]["exists"])
            self.assertEqual(st["portfolio"]["closed_trades"], 1)
            self.assertEqual(st["portfolio"]["daily_rows"], 1)

    def test_missing_bar_for_open_position_locks_and_emits_fault(self) -> None:
        sess = session_for(datetime(2026, 12, 28, 9, 30, tzinfo=ET).date())
        base_bars = [
            _bar_dict(sess.start + 0 * STEP, "112", "114", "110", "113", 300_000, "112"),
            _bar_dict(sess.start + 1 * STEP, "113", "113", "111", "112", 250_000, "112"),
            _bar_dict(sess.start + 2 * STEP, "112", "114", "111", "113", 250_000, "113"),
            _bar_dict(sess.start + 3 * STEP, "113", "116", "113", "115", 200_000, "114"),
            _bar_dict(sess.start + 4 * STEP, "115", "115", "114", "114.5", 100_000, "114.5"),
            _bar_dict(sess.start + 5 * STEP, "115", "116", "114", "115", 120_000, "115"),
        ]

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "eq_fault"
            sent_events: list[dict] = []
            budget = AlpacaBudgetCoordinator(state_dir / "alpaca_budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT)
            client_ok = AlpacaDataClient(
                feed="iex", budget=budget,
                credentials_resolver=lambda: ("k", "s"),
                transport=self._build_ep_mock_transport(sess, base_bars),
                rss_bytes_fn=lambda: 1024,
            )
            notifier = EquitySwingNotifier(
                state_dir / "discord.sqlite3",
                send_enabled=True, live_http=True,
                webhook_resolver=lambda _: _MOCK_HOOK,
                transport=lambda u, p, t: (sent_events.append(p) or (204, {})),
            )
            uni = (UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ", "COMMON_STOCK"),)
            mon = EquitySwingMonitor(
                state_dir=state_dir, run_id="p4-fault", feed="iex",
                client=client_ok, universe=uni, universe_meta={"observed": 1}, notifier=notifier,
            )
            attest(state_dir, sess)
            pre = mon.prepare_premarket(sess, now=sess.start - timedelta(minutes=10))
            mon.run_cycle(sess, pre, now=sess.start + 4 * STEP + LAG + timedelta(seconds=5))
            mon.run_cycle(sess, pre, now=sess.start + 6 * STEP + LAG + timedelta(seconds=5))

            # At 10:05:10 bar 10:00-10:05 is missing -> MUST lock and emit fault card.
            out = mon.run_cycle(sess, pre, now=sess.start + 7 * STEP + LAG + timedelta(seconds=5))
            self.assertTrue(out["locks"]["unknown_mark_lock"])
            self.assertEqual(out["positions"], ["US:NASDAQ:EP1"])
            self.assertTrue(any("持仓缺柱锁账" in p["embeds"][0]["title"] for p in sent_events))

    def test_premarket_cache_hit_invalidation_watch_alignment_and_plist(self) -> None:
        sess = session_for(datetime(2026, 12, 28, 9, 30, tzinfo=ET).date())
        base_tx = self._build_ep_mock_transport(sess, [])
        calls = [0]

        def _counting_tx(url: str, headers: dict, timeout_s: float):
            calls[0] += 1
            return base_tx(url, headers, timeout_s)

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "eq_cache"
            budget = AlpacaBudgetCoordinator(state_dir / "alpaca_budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT)
            store = SnapshotStore(state_dir / "snapshots", min_free_bytes=1024)
            client = AlpacaDataClient(
                feed="iex", budget=budget, snapshot_store=store,
                credentials_resolver=lambda: ("k", "s"),
                transport=_counting_tx, rss_bytes_fn=lambda: 1024,
            )
            uni1 = (UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ", "COMMON_STOCK"),)
            mon1 = EquitySwingMonitor(
                state_dir=state_dir, run_id="p4-cache", feed="iex",
                client=client, universe=uni1, universe_meta={"observed": 1},
            )
            p1 = mon1.prepare_premarket(sess, now=sess.start - timedelta(minutes=10))
            self.assertFalse(p1["cache_hit"])
            first_calls = calls[0]
            self.assertGreater(first_calls, 0)

            # Second call hits cache with ZERO Alpaca calls and exact Fraction/Bar/profile equality.
            p2 = mon1.prepare_premarket(sess, now=sess.start - timedelta(minutes=5))
            self.assertTrue(p2["cache_hit"])
            self.assertEqual(calls[0], first_calls)
            self.assertEqual(p2["adr_by_sec"], p1["adr_by_sec"])
            self.assertEqual(p2["days_by_sec"], p1["days_by_sec"])
            self.assertEqual(p2["profiles_by_sec"], p1["profiles_by_sec"])
            self.assertEqual(p2["funnel"], p1["funnel"])

            # use_cache=False forces refresh.
            p3 = mon1.prepare_premarket(sess, now=sess.start - timedelta(minutes=5), use_cache=False)
            self.assertFalse(p3["cache_hit"])
            self.assertGreater(calls[0], first_calls)

            # Changed universe invalidates cache.
            after_refresh = calls[0]
            uni2 = (
                UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ", "COMMON_STOCK"),
                UniverseMember("US:NASDAQ:EP2", "EP2", "NASDAQ", "COMMON_STOCK"),
            )
            mon2 = EquitySwingMonitor(
                state_dir=state_dir, run_id="p4-cache", feed="iex",
                client=client, universe=uni2, universe_meta={"observed": 2},
            )
            p4 = mon2.prepare_premarket(sess, now=sess.start - timedelta(minutes=5))
            self.assertFalse(p4["cache_hit"])
            self.assertGreater(calls[0], after_refresh)

            # Aligned 5Min wait calculation.
            self.assertAlmostEqual(
                seconds_until_next_bar_check(sess, sess.start + timedelta(minutes=2)),
                3 * 60 + 6,
                places=1,
            )
            self.assertAlmostEqual(
                seconds_until_next_bar_check(sess, sess.start + timedelta(minutes=6)),
                4 * 60 + 6,
                places=1,
            )
            self.assertAlmostEqual(
                seconds_until_next_bar_check(sess, sess.close - timedelta(seconds=10)),
                16.0,
                places=1,
            )

            # LaunchAgent plist preview has no filesystem side effects.
            plist = render_launchd_plist(workdir=Path(tmp), feed="iex", state_dir=state_dir, with_send=True)
            self.assertIn("com.yifanchen.equity-swing-monitor", plist)
            self.assertIn("--watch", plist)
            self.assertIn("--discord", plist)
            self.assertIn("--send", plist)
            self.assertIn("<integer>6</integer>", plist)
            self.assertIn("<integer>25</integer>", plist)


if __name__ == "__main__":
    unittest.main()
