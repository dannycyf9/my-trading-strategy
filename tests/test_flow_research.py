import json
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest

from daily_rsi_review import shadow_health
from flow_context import context_report, flow_labels
from flow_monitor import poll_flow_trades, run_flow_mark_cycle
from flow_o2_review import paired_report, replay_pair
from flow_paper import FlowBook
from flow_revisions import scan_candidates
from flow_strategy import ET, FlowConfig, classify_gex_3d, execution_gate, normalize_flow_trade
from research_archive import AsyncArchiveTap, ResearchArchive
from research_backfill import BackfillError, FlowVersionStore
from spx_pulse_desk import PulseDeskService
from tests.test_flow_engine import FakeFlowClient, _sample_flow_row, _sample_heatmap

NOW = datetime(2026, 12, 1, 10, 30, tzinfo=ET)
DAY = NOW.date().isoformat()


def at(seconds):
    return (NOW + timedelta(seconds=seconds)).isoformat()


def event(key, seconds=0, revision=1, **overrides):
    row = _sample_flow_row(NOW, aggregate_id=str(key), revision_seq=revision, contracts=120)
    return dict(received_at_utc=at(seconds), payload={**row, **overrides})


class FlowResearchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_poll_sees_bust_below_cursor_and_watermark_survives_restart(self):
        first = event(1)["payload"]
        bust = dict(first, is_busted=True, revision_seq=2)
        client = FakeFlowClient([{"data": [dict(first, occurred_at=at(-80), revision_seq=None),
                                           bust, first]}], {})
        rows, _ = poll_flow_trades(client, DAY, at(-10))
        self.assertIn(bust, rows)
        path = self.root / "book.db"
        with closing(FlowBook(path)) as book:
            self.assertEqual(list(scan_candidates(rows, book, DAY)), [])
        with closing(FlowBook(path)) as book:
            self.assertEqual(list(scan_candidates([first], book, DAY)), [])
        self.assertIsNone(normalize_flow_trade(bust, NOW))
        self.assertIsNone(normalize_flow_trade(dict(first, occurred_at=at(.001)), NOW))

    def test_versions_as_of_before_and_after_out_of_order_bust(self):
        with closing(FlowVersionStore(self.root / "versions.db")) as store:
            def write(seq, sec, bust=False):
                return store.ingest_aggregate(aggregate_id="x", session_date_et=DAY,
                    contract_symbol="NVDA261218C00105000", premium_usd=210000, occurred_at_utc=at(-5),
                    observed_at_utc=at(sec), poll_visible_at_utc=at(sec),
                    payload={"revision_seq": seq, "is_busted": bust})
            write(3, 3, True)
            write(1, 1)
            write(2, 4)
            self.assertEqual(write(1, 5)["action"], "DUPLICATE_SKIPPED")
            self.assertEqual(store.visible_signals_at(as_of_utc=at(2))[0]["payload"]["revision_seq"], 1)
            self.assertEqual(store.visible_signals_at(as_of_utc=at(3)), [])
            self.assertEqual(store.visible_signals_at(as_of_utc=at(5)), [])
            self.assertEqual(store.conn.execute("SELECT premium_usd FROM flow_current_view").fetchone()[0], 0)
            write(4, 6)
            self.assertEqual(write(4, 7)["action"], "DUPLICATE_SKIPPED")
            self.assertEqual(len(store.visible_signals_at(as_of_utc=at(7))), 1)

    def test_available_at_delays_visibility_and_requires_offset(self):
        with closing(FlowVersionStore(self.root / "versions.db")) as store:
            store.ingest_aggregate(aggregate_id="x", session_date_et=DAY, contract_symbol="NVDA261218C00105000",
                premium_usd=250000, occurred_at_utc=at(-5), observed_at_utc=at(0), poll_visible_at_utc=at(0),
                payload=dict(revision_seq=1, available_at=at(2)))
            self.assertFalse(store.visible_signals_at(as_of_utc=at(1)))
            self.assertTrue(store.visible_signals_at(as_of_utc=at(2)))
            with self.assertRaises(BackfillError):
                store.visible_signals_at(as_of_utc="2026-12-01T15:31:00")
        self.assertIsNone(normalize_flow_trade(event(1, available_at=at(.1))["payload"], NOW))

    def test_ws_corrects_bar_and_pending_once(self):
        svc = PulseDeskService(db_path=self.root / "pulse.db")
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        row = dict(event(1)["payload"], contract_symbol="SPXW261201C07410000")
        amended = dict(row, revision_seq=2, premium_usd=220000)
        for payload in (row, row, amended, row):
            svc.ingest_flow_trade(payload, now_utc=NOW)
        self.assertEqual(len(svc.pending_trades), 1)
        self.assertEqual(svc.flow_bars_1m[0]["call_premium_usd"], 220000)
        bust = dict(aggregate_id="1", revision_seq=3, is_busted=True)
        for payload in (bust, bust, amended):
            svc.ingest_flow_trade(payload, now_utc=NOW)
        self.assertFalse(svc.recent_tape or svc.pending_trades or svc.cached_flow_orders)
        self.assertEqual(svc.flow_bars_1m[0]["call_premium_usd"], 0)

    def test_debounce_correction_and_unknown_coverage(self):
        rows = [event(i) for i in range(3)] + [event(1)]
        def cluster(sec):
            return flow_labels(rows, "NVDA", NOW + timedelta(seconds=sec))["observed_clusters"][0]
        self.assertEqual(cluster(4.9)["state"], "PENDING")
        self.assertEqual(cluster(5)["state"], "OBSERVED_5S")
        rows.extend([event(1, 4.9, 2, contracts=60), event(1, 5, 1)])
        self.assertEqual(cluster(5)["contracts"], 300)
        self.assertEqual(cluster(5)["state"], "BELOW_THRESHOLD")
        rows.append(event(1, 6, 3))
        self.assertEqual(cluster(10)["state"], "PENDING")
        rows.append(event(1, 10.9, 4, is_busted=True))
        self.assertEqual(cluster(11)["ask_events"], 2)
        self.assertEqual(flow_labels(rows, "NVDA", NOW)["option_flow"], "UNKNOWN")
        self.assertEqual(flow_labels(rows, "NVDA", NOW + timedelta(days=1))["observed_clusters"], [])

    def test_market_labels_have_separate_input_and_visibility(self):
        put = "NVDA261218P00105000"
        rows = [event(1), event(2, side="B", premium_usd=100000),
                event(3, side="A", contract_symbol=put, premium_usd=50000),
                event(4, side="B", contract_symbol=put, premium_usd=20000),
                event(1, revision=2, available_at=at(1), is_busted=True)]
        stocks = {s: dict(chg_pct=1, vwap_dev_pct=0, money_flow_ratio=0, dollar_vol=1000)
                  for s in "SMH SOXX NVDA AVGO AMD MU TSM".split()}
        snapshot = dict(ticker="NVDA", as_of=at(0), received_at=at(0), stocks=stocks,
                        macro="RISK_ON_TREND", ict="BULL", flow=rows, two_sided_complete_15m=True)
        labels = context_report([], "NVDA", NOW, snapshot)["labels"]
        self.assertEqual(labels["option_flow"], {"nadp_usd": 130000, "bias": "BULL"})
        self.assertEqual(labels["sector"]["bias"], "BULL")
        self.assertEqual(labels["ict"], "BULL")
        for when in (NOW - timedelta(seconds=1), NOW + timedelta(minutes=6)):
            self.assertEqual(set(context_report([], "NVDA", when, snapshot)["labels"].values()), {"UNKNOWN"})

    def test_health_advisory_strict_age_and_new_sample_recovery(self):
        def health(n):
            trades = [dict(engine="flow", trade_id=str(i), pnl_usd=(-1 if i < 5 else 1),
                           closed_at=at(i)) for i in range(n)]
            trades += [dict(trades[0], closed_at=at(100)), dict(trades[0], ledger="F1_SHADOW")]
            return shadow_health(trades[::-1], NOW + timedelta(seconds=315))["groups"]["ALL"]
        self.assertEqual(health(4)["status"], "INSUFFICIENT")
        self.assertEqual(health(5)["status"], "RED")
        self.assertEqual(health(12)["new_since_alert"], 7)
        self.assertEqual(health(12)["window_status"], "OBSERVE")
        self.assertEqual(health(12)["status"], "RED")
        self.assertEqual(health(13)["status"], "RECOVERY_OBSERVED")
        self.assertTrue(health(15)["no_losses_with_gains"])
        json.dumps(health(15), allow_nan=False)

    def test_real_mark_tap_paired_replay_gap_and_winner_truncation(self):
        cfg = FlowConfig()
        alert = normalize_flow_trade(_sample_flow_row(NOW), NOW)
        gate = execution_gate(alert, dict(bid_usd=4.95, ask_usd=5, quoted_at=at(0)), NOW, cfg)
        gex = classify_gex_3d(_sample_heatmap(NOW), right="C", strike=105, expiration="2026-12-18",
                              dte=17, now_et=NOW, cfg=cfg, expected_ticker="NVDA", session_date_et=DAY)
        with closing(FlowBook(self.root / "flow_book.sqlite3")) as book, \
                closing(ResearchArchive(self.root / "research")) as archive:
            book.open_position(ledger="MAIN", alert=alert, gate=gate, gex=gex, quantity=1, now_et=NOW)
            with closing(AsyncArchiveTap(archive)) as tap:
                for i, (bid, ask) in enumerate([(5.75, 5.8), (5.1, 7), (4.9, 5), (8, 8.1), (6.8, 6.9)], 1):
                    quote = dict(contract_symbol=alert.contract_symbol, bid_usd=bid, ask_usd=ask,
                                 quoted_at=at(60*i))
                    run_flow_mark_cycle(FakeFlowClient([], {alert.contract_symbol: quote}), book, cfg,
                                        NOW + timedelta(minutes=i), archive_tap=tap)
            row = dict(book.db.execute("SELECT * FROM positions").fetchone())
            obs = archive.read_latest_records(dataset="flow_exit_observation")
            self.assertEqual(len(obs), 5)
            for bad in (obs[1:], obs[:-1], obs[:2]+obs[3:], obs + [obs[-1]],
                        [dict(obs[0], event_at_utc=at(61))] + obs[1:]):
                with self.assertRaises(ValueError):
                    replay_pair(row, bad)
        self.assertEqual(paired_report(self.root, at(299))["closed_main"], 0)
        result = paired_report(self.root, at(300))
        self.assertEqual(result["paired"], 1, result)
        pair = result["pairs"][0]
        self.assertEqual(pair["baseline"]["reason"], "TRAILING_STOP_20PP")
        self.assertEqual(pair["wide_holds"], 1)
        self.assertEqual(pair["o2"]["bid"], 4.9)
        self.assertEqual(pair["o2"]["net_usd"], -11.3)
        self.assertEqual(pair["o2"]["stress_usd"], -21.3)
        self.assertEqual(pair["delta_usd"], -190)
