from dataclasses import replace
from datetime import timedelta
from fractions import Fraction as F
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from equity_swing.backtest import SCENARIOS, replay
from equity_swing.data import Bar, DEMO, LAG, STEP, Session, load_sample
from equity_swing.execution import Book, Costs, size
from equity_swing.strategy import leaders, lengths, pace, qualified, regime, signal


class SampleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sample = load_sample()
        cls.days = cls.sample.history
        cls.session = cls.sample.session

    def test_tc30(self):
        intent = signal(self.sample)
        self.assertEqual(intent.lengths, (6, 9, 10, 11, 12))
        self.assertEqual((intent.pivot, intent.stop, intent.pace), (F("102.5"), 100, F("1.5")))
        self.assertEqual(intent.decision.strftime("%H:%M:%S"), "09:40:05")
        self.assertEqual(intent.slot.strftime("%H:%M:%S"), "09:45:00")
        self.assertEqual(regime(self.sample.qqq), "RISK_ON")
        for r, price in zip(replay(self.sample, "entry")["runs"], ["103.0515","103.1545"]):
            self.assertEqual(len(r["events"]), 1)
            fill = r["events"][0]
            self.assertEqual((fill["at"], fill["qty"], fill["price"]), (intent.slot,48,F(price)))
            self.assertEqual(r["daily"], [])

    def test_oracle_never_an_input(self):
        doc = json.loads(DEMO.read_text())
        doc["expected"] = {"qty": 999999, "stop": -1}
        with TemporaryDirectory() as d:
            f = Path(d) / "case.json"
            f.write_text(json.dumps(doc))
            self.assertEqual(load_sample(f), self.sample)
            doc["kind"] = "LIVE"
            f.write_text(json.dumps(doc))
            with self.assertRaises(ValueError):
                load_sample(f)

    def test_incomplete_and_malformed_input(self):
        for row in ([1,2,1,1], [1,2,1,1,None], [1,2,1,1,True],
                    [1,2,1,1,-1], [2,1,1,1,0], ["NaN",2,1,1,1]):
            with self.assertRaises(ValueError):
                Bar.parse(row)
        self.assertEqual(Bar.parse([1,2,1,1,0]).v, 0)

    def test_delay_and_half_day(self):
        end = self.session.start + 2 * STEP
        with self.assertRaises(ValueError):
            self.session.slot_after(end, end)
        self.assertEqual(self.session.slot_after(end, end+LAG), end+STEP)
        self.assertIsNone(self.session.slot_after(end, end+STEP))
        for half in (True, False):
            s = replace(self.session, half=half)
            cutoff = s.close - 6 * STEP
            self.assertEqual(s.slot_after(cutoff-STEP, cutoff-STEP+LAG), cutoff)
            self.assertIsNone(s.slot_after(cutoff, cutoff+LAG))

    def test_qqq_and_history(self):
        self.assertEqual(regime(self.sample.qqq[1:]), "UNKNOWN")
        self.assertIsNone(signal(replace(self.sample, qqq=())))
        self.assertEqual(regime((F(20),)*159), "RISK_OFF")
        self.assertIsNone(qualified(self.days[1:]))
        self.assertGreater(F(19,21)**138, F(1,10**6))
        self.assertLess(F(19,21)**139, F(1,10**6))

    def test_ties_and_pool(self):
        pool = {f"T{i:02}": self.days for i in reversed(range(21))}
        pool["INELIGIBLE"] = self.days[1:]
        self.assertEqual(leaders(pool), {"T00":(1,1,1), "T01":(2,2,2)})
        del pool["T20"]
        self.assertEqual(leaders(pool), {"T00":(1,1,1)})

    def test_strict_higher_lows_and_ordered_leg(self):
        # With no early swing, a high before a low cannot be the qualifying pair.
        days = list(self.days)
        days[129] = replace(days[129], l=F("96.5"))
        days[-63] = replace(days[-63], h=F(145))
        self.assertFalse(lengths(days, qualified(days)))
        days[130] = replace(days[130], l=F(70))
        self.assertTrue(lengths(days, qualified(days)))
        days[-20:] = [replace(b, l=F(96)) for b in days[-20:]]
        self.assertFalse(lengths(days, F("0.10")))

    def test_dryup_and_history_unknown(self):
        days = tuple(replace(b,v=400000) for b in self.days)
        self.assertEqual(lengths(days, qualified(days)), ())
        for rows in (self.sample.volume_profiles[:-1], ((0,)*78,)*20, ((1,)*77,)*20):
            self.assertIsNone(pace(rows, self.sample.bars))
        self.assertIsNone(signal(replace(self.sample, volume_profiles=())))

    def test_no_backfill_after_late_volume(self):
        a,b,c = self.sample.bars
        late = (a, replace(b,v=1), replace(c,v=100000))
        self.assertIsNone(signal(replace(self.sample, bars=late)))
        retry = late + (Bar.parse([103,103,102,102,10000]), b)
        self.assertEqual(signal(replace(self.sample,bars=retry)).slot, self.session.start + 6*STEP)

    def test_future_low_not_used_at_entry(self):
        future = replace(self.sample.bars[-1], l=F(1), h=F(999), v=1)
        self.assertEqual(signal(replace(self.sample,bars=self.sample.bars[:2]+(future,))),
                         signal(self.sample))

    def test_price_gap_and_no_increase(self):
        intent = signal(self.sample)
        for ref in (99, 100, 110):
            self.assertFalse(Book(Costs(5)).enter(intent, intent.slot, F(ref)))
        book = Book(Costs(5))
        self.assertTrue(book.enter(intent, intent.slot, F(101)))
        self.assertEqual(book.qty, 48)
        self.assertFalse(book.enter(intent, intent.slot, F(101)))
        self.assertFalse(Book(Costs(5)).enter(intent, intent.decision, F(101)))
        self.assertEqual(size(intent, F(101), Costs(5), F(25000), F(0)), 0)

    def test_slippage_changes_distance_at_boundary(self):
        intent = replace(signal(self.sample), ref=F(100), stop=F(96), adr=F("0.04"))
        self.assertGreater(size(intent, F(100), Costs(0), F(25000), F(25000)), 0)
        self.assertEqual(size(intent, F(100), Costs(5), F(25000), F(25000)), 0)

    def test_isolation_and_determinism(self):
        ids = set()
        for scenario in SCENARIOS:
            a = replay(self.sample, scenario)
            self.assertEqual(a["evaluation"], "DIAGNOSTIC_ONLY")
            self.assertEqual(a, replay(self.sample, scenario))
            ids.update(r["run_id"] for r in a["runs"])
        self.assertEqual(len(ids), 2*len(SCENARIOS))

    def test_scale_then_gap(self):
        for run, net in zip(replay(self.sample, "hold-and-gap")["runs"], ("67.02","57.06")):
            self.assertEqual([e["reason"] for e in run["events"]], ["OPEN","DAY3","STOP_GAP"])
            self.assertEqual([e["qty"] for e in run["events"]], [48,-24,-24])
            self.assertEqual(sum(d["delta"] for d in run["daily"]), F(net))
            self.assertEqual(run["position"]["realized"], F(net))
            self.assertEqual(run["daily"][-1]["cash"], 25000 + F(net))

    def test_gap_without_data_does_not_release_cash(self):
        self.assertFalse(Book(Costs(5)).enter(signal(self.sample), self.sample.next_at, None))
        b = Book(Costs(5))
        b.enter(signal(self.sample), self.sample.next_at, F(103))
        before = (b.cash, b.qty)
        with self.assertRaises(ValueError):
            b.opening(self.sample.next_at + STEP, None)
        self.assertTrue(b.locked)
        self.assertEqual((b.cash, b.qty), before)

    def test_entry_bar_stop(self):
        for run in replay(self.sample, "stop")["runs"]:
            opening, stop = run["events"]
            self.assertEqual(stop["reason"], "STOP_INTRABAR")
            self.assertEqual(stop["at"], opening["at"]+STEP+LAG)
            self.assertEqual(stop["remaining"], 0)

    def test_missing_mark(self):
        for run in replay(self.sample, "missing-mark")["runs"]:
            self.assertTrue(run["locked"])
            self.assertIsNone(run["daily"][-1]["equity"])
            self.assertEqual(run["position"]["remaining"], 48)
            self.assertEqual(len(run["events"]), 1)


class LedgerTests(unittest.TestCase):
    def setUp(self):
        sample = load_sample()
        self.session = sample.session
        self.intent = replace(signal(sample), ref=F(50), stop=F(49))
        self.at = self.intent.slot
        self.book = Book(Costs(0))
        self.assertTrue(self.book.enter(self.intent, self.at, F(50)))

    def test_split_after_partial_exit(self):
        b = Book(Costs(0, F("0.01")))
        self.assertTrue(b.enter(self.intent, self.at, F(50)))
        b.sell(self.at, 50, F(55), "SALE")
        b.rebase(self.at, "split-1", 2)
        b.rebase(self.at, "split-1", 2)
        self.assertEqual((b.qty,b.basis,b.stop), (100,25,F("24.5")))
        b.sell(self.at, 60, F(27), "TRIM")
        b.sell(self.at, 40, F(28), "EXIT")
        self.assertEqual([e["allocated_open_fee"] for e in b.events if "net" in e],
                         [F(".50"),F(".30"),F(".20")])
        self.assertEqual(b.cash - 25000, b.realized)
        self.assertEqual(b.open_fee, 0)
        with self.assertRaises(ValueError):
            b.rebase(self.at, "split-1", 3)

    def test_fractional_split(self):
        self.book.sell(self.at, 1, F(51), "SALE")
        with self.assertRaises(ValueError):
            self.book.rebase(self.at, "bad", F(1,10))
        self.assertTrue(self.book.locked)
        self.assertEqual(self.book.qty,99)

    def test_exit_supersedes_scale(self):
        b = self.book
        for i in range(4):
            s = Session(self.session.start + timedelta(days=i))
            b.mark(s,F(55),F(56 if i==3 else 49))
        self.assertEqual(b.pending,"EXIT")
        b.opening(s.start + timedelta(days=1),F(42))
        self.assertEqual(len(b.events),2)
        self.assertEqual(b.events[-1]["reason"],"STOP_GAP_AND_SMA10")
        self.assertEqual(b.qty,0)
        with self.assertRaises(ValueError):
            b.sell(s.start + timedelta(days=1), 1, F(41), "INVALID")

    def test_unknown_mark_never_reset(self):
        self.book.mark(self.session,None)
        with self.assertRaises(ValueError):
            self.book.mark(Session(self.session.start+timedelta(days=1)),F(50),F(49))
        self.assertTrue(self.book.locked)

    def test_cash_mtm_and_exact_loss_limit(self):
        b = self.book
        b.sell(self.at,50,F(60),"SALE")
        b.mark(self.session,F(60),F(49))
        self.assertEqual((b.cash,b.previous,b.realized),(23000,26000,500))
        b.sell(self.at+timedelta(days=1),50,F(42),"EXIT")
        b.mark(Session(self.session.start+timedelta(days=1)),None)
        self.assertEqual((b.cash,b.realized,b.daily[-1]["delta"]),(25100,100,-900))
        self.assertTrue(b.locked)
        b = Book(Costs(0))
        b.enter(self.intent,self.at,F(50))
        b.opening(self.at+STEP,F("42.5"))
        b.mark(self.session,None)
        self.assertEqual(b.daily[-1]["delta"],-750)
        self.assertTrue(b.locked)
