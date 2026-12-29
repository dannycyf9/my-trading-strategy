from dataclasses import replace
from datetime import timedelta
from fractions import Fraction as F
import unittest

from equity_swing.basket_demo import fixture
from equity_swing.data import LAG, STEP
from equity_swing.execution import Costs
from equity_swing.portfolio import auction, reserve, settle_first_bar
from equity_swing.snapshot import (
    Unverified, prepare, select, visible_bars,
)


class SnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        args, cls.prints = fixture()
        cls.histories, cls.calendar, cls.snapshot, cls.benchmark, cls.tapes, cls.decision = args
        cls.stock = cls.histories[0]
        cls.key = cls.stock.member.security
        cls.tape = cls.tapes[cls.key]

    def prepare(self, stock):
        return prepare(stock, self.calendar, self.snapshot)

    def choose(self, stock):
        return select([stock], self.calendar, self.snapshot,
                      self.benchmark, self.tapes, self.decision)

    def visible(self, rows):
        return visible_bars(self.stock.profile_source, self.calendar.today, rows, self.decision)

    def test_preselected_regular_window(self):
        p = self.prepare(self.stock)
        self.assertEqual(len(p.regular), 20)
        self.assertTrue(self.calendar.prior[-1].half)
        self.assertEqual(p.regular[-1], p.days[-2])
        rows = list(self.stock.frozen)
        rows[-2] = replace(rows[-2], profile=None)
        with self.assertRaisesRegex(Unverified, "MISSING_PROFILE"):
            self.prepare(replace(self.stock, frozen=tuple(rows)))

    def test_no_date_skipping_or_late_history(self):
        rows = self.stock.frozen
        for last in (rows[-2], replace(rows[-1], available=self.decision)):
            with self.assertRaisesRegex(Unverified, "HISTORY_GAP_OR_DELAY"):
                self.prepare(replace(self.stock, frozen=rows[:-1]+(last,)))

    def test_identity_and_volume(self):
        for change in (dict(snapshot="other"), dict(session="extended"), dict(feed="IEX"),
                       dict(frame="1Min"), dict(security="other"), dict(symbol="alias"),
                       dict(basis="split"), dict(factors="wrong"), dict(filtering="other")):
            with self.subTest(change=change), self.assertRaisesRegex(Unverified, "SOURCE_MISMATCH"):
                self.prepare(replace(self.stock, profile_source=replace(self.stock.profile_source, **change)))
        rows = self.stock.frozen
        bad = replace(rows[-2], profile=(0,)*78)
        with self.assertRaisesRegex(Unverified, "VOLUME_MISMATCH"):
            self.prepare(replace(self.stock, frozen=rows[:-2]+(bad, rows[-1])))

    def test_action_price_volume_and_raw_eligibility(self):
        p = self.prepare(self.stock)
        raw = self.stock.frozen[-1].bar
        self.assertEqual(p.days[-1].c, raw.c/2)
        self.assertEqual(p.days[-1].v, raw.v*2)
        self.assertEqual(p.days[-1].c*p.days[-1].v, raw.c*raw.v)
        signal = self.choose(self.stock)["signals"][self.key]
        self.assertEqual((signal.pivot, signal.pace), (F("51.25"), F("1.5")))
        # A split effective today must not rewrite the five-dollar gate yesterday.
        big = replace(self.stock.actions[0], ratio=F(25))
        self.assertLess(self.prepare(replace(self.stock, actions=(big,))).days[-1].c, 5)

    def test_action_chain_and_conflicts(self):
        a = self.stock.actions[0]
        self.assertEqual(self.prepare(replace(self.stock, actions=(a,a))), self.prepare(self.stock))
        with self.assertRaisesRegex(Unverified, "CONFLICTING_ACTION"):
            self.prepare(replace(self.stock, actions=(a, replace(a,ratio=3))))
        future = replace(a, action_id="new", effective=a.effective+timedelta(days=1))
        self.assertEqual(self.prepare(replace(self.stock, actions=(future,a))), self.prepare(self.stock))
        reverse = replace(a, action_id="reverse", ratio=F(1,2))
        both = self.prepare(replace(self.stock, actions=(reverse,a)))
        self.assertEqual(both, self.prepare(replace(self.stock, actions=())))
        late = replace(a, known=self.decision)
        self.assertEqual(self.choose(replace(self.stock, actions=(late,)))["excluded"][self.key],
                         "LATE_ACTION")

    def test_revision_cutoff_and_tie(self):
        row = self.tape[0]
        changed = replace(row, bar=replace(row.bar, v=0))
        future = replace(changed, seen=self.decision+timedelta(seconds=1))
        self.assertEqual(self.visible(self.tape+(future,)), self.visible(self.tape))
        revised = replace(changed, seen=self.decision)
        self.assertEqual(self.visible((revised,)+self.tape)[0].v, 0)
        with self.assertRaisesRegex(Unverified, "REVISION_CONFLICT"):
            self.visible(self.tape+(changed,))

    def test_gap_naive_and_premature_inputs(self):
        for rows, reason in (
                (self.tape[1:], "MISSING_BAR"),
                ((replace(self.tape[0], seen=self.decision.replace(tzinfo=None)),), "TIMEZONE"),
                ((replace(self.tape[0], seen=self.tape[0].seen-LAG),), "IMPOSSIBLE_TIME"),
                ((replace(self.tape[0], source=self.stock.daily_source),), "SOURCE_MISMATCH")):
            with self.subTest(reason=reason), self.assertRaisesRegex(Unverified, reason):
                self.visible(rows)

    def test_benchmark_and_member(self):
        with self.assertRaisesRegex(Unverified, "BENCHMARK_HISTORY"):
            replace(self.benchmark, rows=self.benchmark.rows[1:]).check(self.calendar,self.snapshot)
        with self.assertRaisesRegex(Unverified, "BENCHMARK_SOURCE"):
            replace(self.benchmark, source=replace(self.benchmark.source, feed="IEX")).check(
                self.calendar, self.snapshot)
        for member in (replace(self.stock.member, kind="REIT"),
                       replace(self.stock.member, exchange="OTC"),
                       replace(self.stock.member, removed=self.decision.date()),
                       replace(self.stock.member, known=self.decision)):
            self.assertEqual(self.choose(replace(self.stock, member=member))["population"], 0)

    def test_duplicate_identity(self):
        with self.assertRaisesRegex(Unverified,"AMBIGUOUS_SECURITY"):
            select([self.stock,self.stock],self.calendar,self.snapshot,
                   self.benchmark,self.tapes,self.decision)


class AuctionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.args, cls.prints = fixture()
        cls.histories = cls.args[0]
        cls.selection = select(*cls.args)
        cls.costs = Costs(5)
        cls.at = cls.args[-1] + 2*STEP
        cls.first = "TEST000"
        cls.orders = auction(cls.selection, cls.costs, cls.prints, cls.histories)

    def test_point_in_time_denominator(self):
        self.assertEqual(self.selection["population"], 121)
        self.assertEqual(len(self.selection["signals"]), 7)
        self.assertEqual(set(self.selection["excluded"]), {"TEST121","TEST122"})
        missing = select(*self.args[:4], {}, self.args[-1])
        self.assertEqual(missing["ranks"], self.selection["ranks"])
        self.assertFalse(missing["signals"])

    def test_order_independent(self):
        rev = select(tuple(reversed(self.histories)), *self.args[1:])
        self.assertEqual(auction(rev, self.costs, self.prints, self.histories), self.orders)

    def test_cash_competition_and_two_paths(self):
        for bps, expected, cash in ((5,97,"10.01125"),(15,96,"36.611")):
            with self.subTest(bps=bps):
                run = auction(self.selection, Costs(bps), self.prints, self.histories)
                self.assertEqual([e["qty"] for e in run["events"]], [expected,48,48,48,48,2])
                self.assertEqual(run["cash"], F(cash))
                self.assertEqual(run["orders"][-1]["status"], "NO_RESERVATION")
                self.assertEqual(run["cash"]+sum(p["qty"]*p["mark"] for p in
                                                 run["positions"].values()),run["equity"])

    def test_no_future_cash(self):
        marked = settle_first_bar(self.orders,self.selection,self.costs,self.args[4],self.at)
        self.assertGreater(marked["cash"], self.orders["cash"])
        self.assertEqual(marked["events"][-1]["at"], self.at)
        self.assertNotIn("TEST006", marked["positions"])
        self.assertEqual(marked["equity"], F("24839.58625"))
        self.assertEqual(len(self.orders["events"]), 6)
        with self.assertRaisesRegex(Unverified, "BAR_NOT_AVAILABLE"):
            settle_first_bar(self.orders,self.selection,self.costs,self.args[4],self.at-LAG)
        with self.assertRaises(ValueError):
            settle_first_bar(marked,self.selection,self.costs,self.args[4],self.at)

    def test_missing_holding_retains_capital(self):
        tapes = dict(self.args[4])
        del tapes[self.first]
        result = settle_first_bar(self.orders,self.selection,self.costs,tapes,self.at)
        self.assertTrue(result["locked"])
        self.assertIsNone(result["equity"])
        self.assertEqual(result["cash"], self.orders["cash"])
        self.assertEqual(result["positions"][self.first]["qty"], 97)

    def test_missing_or_mismatched_open(self):
        opening = self.prints[self.first]
        for p in (None, replace(opening, at=opening.at-STEP),
                  replace(opening, source=replace(opening.source, feed="IEX"))):
            run = auction(self.selection, self.costs, {**self.prints,self.first:p}, self.histories)
            self.assertEqual(run["orders"][0]["status"], "UNVERIFIED_OPEN")
            self.assertNotIn(self.first,run["positions"])
            self.assertNotIn("TEST006",run["positions"])

    def test_late_action_between_signal_and_open(self):
        stock = self.histories[0]
        a = replace(stock.actions[0], action_id="another", known=self.args[-1]+LAG)
        stock = replace(stock, actions=stock.actions+(a,))
        histories = (stock,)+self.histories[1:]
        selected = select(histories,*self.args[1:])
        self.assertEqual(selected["signals"],self.selection["signals"])
        run = auction(selected,self.costs,self.prints,histories)
        self.assertEqual(run["orders"][0]["status"], "UNVERIFIED_ACTIONS")

    def test_price_shock_preserves_other_reservations(self):
        opening = self.prints[self.first]
        prints = {**self.prints,self.first:replace(opening, price=F("52"))}
        run = auction(self.selection,self.costs,prints,self.histories)
        self.assertLess(run["positions"][self.first]["qty"],97)
        self.assertEqual(run["positions"]["TEST005"]["qty"],2)
        self.assertGreaterEqual(run["cash"],0)

    def test_different_slots_cannot_be_ranked_together(self):
        signals = dict(self.selection["signals"])
        signals[self.first] = replace(signals[self.first],slot=self.at)
        with self.assertRaisesRegex(Unverified,"DIFFERENT_AUCTIONS"):
            reserve({**self.selection,"signals":signals},self.costs,F(25000))
