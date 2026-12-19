"""Acceptance tests for the SPX observation layer, with no external services."""
import io
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import discord_notifier
from bar_history import ET, session_bounds
from desk_overlays import compute_resonance_signals
from ignition_replay import candidates, frames, visible_rows
from ignition_study import classify, comparison, evaluate, sources, study
from pulse_ignition import Ignition, atr14, message, stage
from spx_pulse_desk import DeskStore, PulseDeskService

DAY = "2026-12-17"
NOW = datetime(2026, 12, 17, 10, 4, 55, tzinfo=ET)


def bars(start, count):
    return [dict(time=start+i*60, open=7400, high=7401, low=7399, close=7400) for i in range(count)]


def pulse(when, state="TREND_IGNITION", direction="BULL", alignment="neutral"):
    return dict(ts_ms=int(when.timestamp()*1000), direction=direction, state=state,
                spot=7400, fast_net_60s=1, spot_move_window=3, resonance_detail=dict(alignment=alignment))


class IgnitionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "spx_pulse_desk.sqlite3"
        self.store = DeskStore(self.db)
        self.addCleanup(self.store.close)
        self.engine = Ignition(self.store, DAY)
        self.bars = bars(int(NOW.timestamp())//60*60-15*60, 15)

    def at(self, sec, *args, available=True):
        now = NOW + timedelta(seconds=sec)
        return self.engine.observe(now, pulse(now, *args), available, None, self.bars)

    def test_restart_upgrade_and_same_minute(self):
        pre = self.at(0, "TREND_WATCH")
        confirmed = self.at(5)
        self.engine = Ignition(self.store, DAY)
        self.assertIsNone(self.at(7))
        strong = self.at(9, "TREND_IGNITION", "BULL", "aligned")
        self.assertEqual([pre["level"], confirmed["level"], strong["level"]], [1, 2, 3])
        self.assertEqual(strong["first_ms"], pre["ts_ms"])
        self.assertIsNone(self.at(12))
        self.assertIsNone(self.at(15, "TREND_IGNITION", "BULL", "aligned"))
        self.assertEqual(len(Ignition(self.store, DAY).events), 3)
        self.assertEqual(self.at(16, "TREND_IGNITION", "BEAR")["previous"], 0)
        self.assertEqual(Ignition(self.store, "2026-12-18").events, [])

    def test_direct_and_end_and_data_loss(self):
        self.assertEqual(self.at(0, "TREND_IGNITION", "BULL", "aligned")["previous"], 0)
        self.at(5, "NEUTRAL")
        self.at(500, "NEUTRAL")
        self.assertIsNone(self.at(505))
        for i in range(510, 571, 5):
            self.at(i, "NEUTRAL")
        self.engine = Ignition(self.store, DAY)
        self.assertEqual(self.at(580)["previous"], 0)
        self.assertEqual(len(self.engine.events), 2)
        self.assertIsNone(self.at(579))
        self.assertIsNone(self.at(581, "REVERSAL_CONFIRMED"))
        self.assertIsNone(self.engine.active)

    def test_guarded_watches_and_micro(self):
        for reason in ("overextended_call_chase_suppressed", "positive_gamma_shallow_put_blocked"):
            self.assertEqual(stage(dict(pulse(NOW, "TREND_WATCH"), reason_tag=reason), True, "BULL")[0], 0)
        self.assertEqual(stage(pulse(NOW, "REVERSAL_CONFIRMED"), True, "BULL")[0], 0)
        self.assertEqual(stage(pulse(NOW, "NEUTRAL"), False, "BEAR")[:2], (1, "BEAR"))
        aligned = pulse(NOW, alignment="aligned")
        self.assertEqual(stage(aligned, False)[0], 2)
        self.assertEqual(stage(dict(aligned, resonance_tier="CAUTION_CONFLICT"), True)[0], 2)
        self.assertEqual(stage(pulse(NOW, alignment="opposed"), True)[0], 2)

    def test_skip_confirmation_and_no_repeat_across_buckets(self):
        self.at(0, "TREND_WATCH")
        upgraded = self.at(6, "TREND_IGNITION", "BULL", "aligned")
        self.assertEqual(upgraded["previous"], 1)
        self.assertIsNone(self.at(306, "TREND_IGNITION", "BULL", "aligned"))
        self.assertEqual([e["level"] for e in self.engine.events], [1, 3])

    def test_live_frame_gaps_do_not_generate_or_backfill(self):
        svc = PulseDeskService(db_path=self.db, enable_ignition=True)
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        svc._manual_historical = False
        svc._last_spot_ts = NOW
        svc.spot = 7400
        svc.latest_pulse = pulse(NOW, alignment="aligned")
        svc.recent_tape.append(dict(ts_utc=NOW.isoformat(), received_at=NOW.isoformat(), is_0dte=True))
        svc.gex_live = dict(snapshot_at=(NOW + timedelta(seconds=2)).isoformat(), ticker="SPX",
                            summary=dict(total_gex_usd=-1), strikes=[dict(strike_usd=7400)])
        svc._observe_ignition(NOW, self.bars, None)
        svc.gex_live["snapshot_at"] = NOW.isoformat()
        svc._observe_ignition(NOW, self.bars[:-1], None)
        self.assertIsNone(svc.ignition)
        svc._observe_ignition(NOW, self.bars, None)
        self.assertEqual(svc.ignition.events[0]["level"], 2)
        self.assertTrue(svc.ignition_queue.empty())
        svc.enable_ignition = False
        self.assertIsNone(svc.get_state()["ignitions"])

    def test_resonance_count_unchanged(self):
        orders = [dict(ts_utc=b["time"], right="C", side="ASK", premium_usd=200000) for b in self.bars]
        orders[-1]["premium_usd"] = 600000
        self.bars[-1].update(close=7402, high=7402)
        minute = {}
        before = compute_resonance_signals(self.bars, flow_orders=orders)
        after = compute_resonance_signals(self.bars, flow_orders=orders, minute_ignition=minute)
        self.assertEqual(before, after)
        self.assertEqual(minute[self.bars[-1]["time"]], "BULL")

    def test_ignition_delivery_defaults_to_discord_opt_in(self):
        for flags, expected in [
            ({}, False), (dict(enable_discord=True), True),
            (dict(enable_discord=True, ignition_discord=False), False),
            (dict(enable_discord=True, enable_ignition=False), False),
            (dict(ignition_discord=True), True),
        ]:
            svc = PulseDeskService(db_path=self.db, **flags)
            self.addCleanup(svc.store.close)
            self.assertIs(svc.ignition_discord, expected)

    def test_live_only_independent_of_resonance_tier(self):
        svc = PulseDeskService(db_path=self.db, ignition_discord=True, discord_min_tier=3, now_fn=lambda: NOW)
        self.addCleanup(svc.store.close)
        svc.session_date_et = DAY
        svc._manual_historical = False
        svc.bars_1m = self.bars
        svc.latest_pulse = pulse(NOW)
        svc.spot = 7400
        svc._last_spot_ts = NOW
        svc.gex_live = dict(snapshot_at=NOW.isoformat(), ticker="SPX", summary=dict(total_gex_usd=-1),
                            strikes=[dict(strike_usd=7400)])
        svc._observe_ignition(NOW, self.bars, None)
        self.assertTrue(svc.ignition_queue.empty())
        svc.recent_tape.append(dict(ts_utc=NOW.isoformat(), received_at=NOW.isoformat(), is_0dte=True))
        with patch("spx_pulse_desk._latest_trading_date_et", return_value=DAY):
            self.assertEqual(svc._check_and_deliver_live_resonance(NOW), [])
            svc._check_and_deliver_live_resonance(NOW)
            self.assertEqual(svc.ignition_queue.qsize(), 1)
            item = svc.ignition_queue.get_nowait()
            self.assertEqual(svc.get_state()["ignitions"], [item])
            with patch("spx_pulse_desk.deliver_strict") as send:
                svc._send_ignition(item)
                self.assertEqual(send.call_args.kwargs["channel"], "pulse")
                svc._manual_historical = True
                svc._send_ignition(item)
                svc._manual_historical = False
                svc.mode = "DEMO"
                svc._send_ignition(item)
                svc.mode = "LIVE"
                svc.ignition_discord = False
                svc._send_ignition(item)
                self.assertEqual(send.call_count, 1)

    def test_versioned_discord_cards(self):
        svc = PulseDeskService(db_path=self.db)
        self.addCleanup(svc.store.close)
        for side, color, text in (("BULL", 0x22C55E, "多头"), ("BEAR", 0xEF4444, "空头")):
            res = dict(tier=3, direction=side, time=123, price=7400, z_vwap=0.65,
                       et_time="10:02", label="⚡中继点火 · ⚡双扫顺势")
            with patch("spx_pulse_desk.deliver_event") as send:
                svc._deliver_resonance_discord(res, ticker="SPX", session_date_et=DAY, gex_diag={})
            payload = send.call_args.args[0]
            self.assertEqual(payload["signal_id"], f"RES-SPX-{DAY}-123-{side}")
            card = discord_notifier.build_payload(payload)["embeds"][0]
            self.assertTrue(card["title"].startswith("【V1 共振】"))
            self.assertIn(f"SPX {text} · T3 ★★★", card["title"])
            self.assertEqual(card["color"], color)
            self.assertEqual(card["fields"][1]["value"], "◇中继点火 · ⚡双扫顺势")
            self.assertTrue(res["label"].startswith("⚡"))
        events = [self.at(0, "TREND_WATCH"), self.at(5), self.at(10, "TREND_IGNITION", "BULL", "aligned"),
                  self.at(15, "TREND_IGNITION", "BEAR", "aligned")]
        for e, stage_name in zip(events, ("预热", "确认", "强势", "强势")):
            payload = message(e)
            self.assertEqual(payload["signal_id"], e["event_id"])
            card = discord_notifier.build_payload(payload)["embeds"][0]
            self.assertTrue(card["title"].startswith("【V2 点火】"))
            self.assertTrue(card["title"].endswith(stage_name))
            self.assertEqual(card["color"], 0x22C55E if e["direction"] == "BULL" else 0xEF4444)
            self.assertEqual(card["fields"][1]["name"], "首次强势" if e is events[-1] else "首次预热")
        self.assertEqual(message(events[2])["embed_fields"][2]["value"], "⚡ 确认 → 🔥 强势")
        self.assertNotIn("→", message(events[-1])["embed_fields"][2]["value"])

    def test_persistent_delivery_and_uncertain(self):
        events = [self.at(0, "TREND_WATCH"), self.at(3), self.at(6, "TREND_IGNITION", "BULL", "aligned")]
        self.assertEqual(len({e["wave"] for e in events}), 1)
        sent = []

        def opener(request, **kwargs):
            sent.append(request)
            return io.BytesIO(b'{}' if len(sent) == 3 else b'{"id":"fake"}')

        with patch("discord_notifier._strict_webhook_url", return_value="https://example.invalid/test"):
            for event in events * 2:
                result = discord_notifier.deliver_strict(message(event), db_path=str(self.root/"delivery.db"),
                                                         opener=opener, channel="pulse")
        self.assertEqual(len(sent), 3)
        self.assertEqual(result["status"], "uncertain")
        self.assertTrue(all(message(e)["event_type"] == "signal" for e in events))

    def test_outcomes_and_windows(self):
        self.assertEqual([classify(m, d, 6) for m, d in [(6, 3), (12, 4), (12, -6), (1, -6), (2, 1)]],
                         ["effective", "effective", "exhausted", "reverse", "flat"])
        start = int(NOW.timestamp())//60*60 + 60
        for side in ("BEAR", "BULL"):
            grid = {b["time"]: b for b in bars(start, 15)}
            if side == "BULL":
                grid[start]["low"] -= 4
                grid[start+840].update(high=7406, close=7403)
            else:
                grid[start]["high"] += 4
                grid[start+840].update(low=7394, close=7397)
            metrics = evaluate(grid, DAY, NOW.timestamp(), side, 3, 5, 2, session_bounds(DAY)[1])
            self.assertEqual(metrics["outcome"], "effective")
            self.assertEqual(metrics["30"]["missing"], "bar_gap")
            self.assertEqual(metrics["15"]["peak_min"], 15)
            del grid[start+60]
            self.assertEqual(evaluate(grid, DAY, NOW.timestamp(), side, 1, 5, 2, session_bounds(DAY)[1])["missing"], "bar_gap")
        self.assertEqual(atr14(self.bars), 2)
        self.assertIsNone(atr14(self.bars[:7] + self.bars[8:]))
        _, early = session_bounds("2026-11-27")
        result = evaluate({}, "2026-11-27", early.timestamp()-600, "BULL", 1, 5, 2, early)
        self.assertEqual((result["threshold"], result["missing"]), (5, "outside_session"))

    def test_reporting_and_overlap(self):
        self.at(0, "TREND_WATCH")
        self.at(5, "TREND_IGNITION", "BULL", "aligned")
        self.store.save_bars_1m(DAY, bars(int(NOW.timestamp())//60*60, 35))
        report = study(self.root, "2026-12-15", DAY, 5, 2, DAY, cutoff=session_bounds(DAY)[1])
        self.assertEqual(report["preheat_to_confirmation_s"], 5)
        later = report["partitions"]["later"]["summary"]
        for name in ("preheat", "confirmed", "strong"):
            self.assertEqual(later[name]["valid"], 1)
        self.assertFalse(report["promotion"])
        self.assertEqual(sources([(60, "BULL")], [], [(120, "BULL")])["same_direction"], 1)
        self.assertIsNone(comparison([], [])["false_rate_delta"])

    def test_replay_rejects_lookahead_and_honors_withdrawal(self):
        start = int(session_bounds(DAY)[0].timestamp())
        rows = []

        def add(name, sec, recv, payload):
            ts = datetime.fromtimestamp(start+sec, ET).isoformat()
            rows.append(dict(dataset=name, event_at_utc=ts,
                             received_at_utc=datetime.fromtimestamp(start+recv, ET).isoformat(), payload=payload))
        for sec in range(59, 721, 60):
            add("pulse_index_tick", sec, sec, dict(price=7400+sec/60))
        add("pulse_gex_live", 550, 595, dict(data=dict(ticker="SPX", snapshot_at=datetime.fromtimestamp(start+550, ET).isoformat(),
            summary=dict(total_gex_usd=-1), strikes=[dict(strike_usd=7400)])))
        order = dict(kind="order", contract_symbol="SPXW261217C07400000", aggregate_id="x",
                     occurred_at=datetime.fromtimestamp(start+599, ET).isoformat(), premium_usd=50000,
                     contracts=100, side="ASK")
        add("flow_ws_revision", 599, 600, order)
        add("flow_ws_revision", 601, 602, dict(kind="cancel", aggregate_id="x"))
        add("flow_ws_revision", 599, 650, dict(order, aggregate_id="y", available_at=(NOW+timedelta(hours=1)).isoformat()))
        counts = Counter()
        projected = list(frames(visible_rows(rows, DAY, counts), DAY, counts))
        self.assertEqual(counts["invalid_time"], 1)
        self.assertEqual([f["t"]-start for f in projected], [600])
        self.assertEqual(projected[0]["move"], 5)
        self.assertEqual(len(list(candidates(projected[0]))), 4)
        self.assertEqual(projected, list(frames(visible_rows(reversed(rows), DAY, Counter()), DAY, Counter())))
