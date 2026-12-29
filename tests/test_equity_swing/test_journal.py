from contextlib import closing
from copy import deepcopy
import json
import sqlite3
import unittest

from equity_swing import journal
from equity_swing.backtest import render
from equity_swing.basket_demo import fixture, restart_check
from equity_swing.execution import Costs
from equity_swing.portfolio import auction, settle_first_bar
from equity_swing.snapshot import select
from equity_swing.data import STEP


class JournalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        args, prints = fixture()
        selection = select(*args)
        costs = Costs(5)
        opening = auction(selection, costs, prints, args[0])
        marked = settle_first_bar(opening, selection, costs, args[4], args[-1] + 2*STEP)
        cls.opening, cls.marked = json.loads(json.dumps([opening, marked], default=render))

    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        journal.initialize(self.db)

    def test_reopen_and_retry(self):
        self.assertEqual(restart_check("test-run", self.opening, self.marked), 7)

    def test_conflicting_retry_and_isolation(self):
        journal.save(self.db, "a", 1, self.opening)
        changed = deepcopy(self.opening)
        changed["orders"][0]["reserved"] += 1
        with self.assertRaisesRegex(ValueError, "conflicting checkpoint"):
            journal.save(self.db, "a", 1, changed)
        self.assertTrue(journal.save(self.db, "b", 1, self.opening))
        self.assertFalse(journal.save(self.db, "a", 1, self.opening))
        self.assertEqual(journal.restore(self.db, "a", 1), self.opening)

    def test_fill_corruption(self):
        for field in ("cash_delta", "price", "qty"):
            data = deepcopy(self.opening)
            data["events"][0][field] = 1
            with self.subTest(field=field), self.assertRaises(ValueError):
                journal.save(self.db, "a", 1, data)
        self.assertIsNone(journal.restore(self.db, "a", 1))

    def test_rollback_between_events_and_checkpoint(self):
        self.db.execute("""CREATE TEMP TRIGGER fail_save BEFORE INSERT ON basket_checkpoint
                         BEGIN SELECT RAISE(ABORT, 'simulated interruption'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            journal.save(self.db, "a", 1, self.opening)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM basket_event").fetchone()[0], 0)
        self.db.execute("DROP TRIGGER fail_save")
        self.assertTrue(journal.save(self.db, "a", 1, self.opening))
        self.assertEqual(journal.restore(self.db, "a", 1), self.opening)

    def test_missing_and_mutated_prior(self):
        with self.assertRaisesRegex(ValueError, "opening checkpoint missing"):
            journal.save(self.db, "a", 2, self.marked)
        journal.save(self.db, "a", 1, self.opening)
        changed = deepcopy(self.marked)
        changed["events"][0]["at"] = changed["marked_at"]
        with self.assertRaisesRegex(ValueError, "changed opening state"):
            journal.save(self.db, "a", 2, changed)
        self.assertTrue(journal.save(self.db, "a", 2, self.marked))
        self.assertEqual(journal.restore(self.db, "a", 1), self.opening)

    def test_inconsistent_journal(self):
        journal.save(self.db, "a", 1, self.opening)
        self.db.execute("UPDATE basket_event SET payload='{}' WHERE seq=0")
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "event and checkpoint mismatch"):
            journal.save(self.db, "a", 1, self.opening)
        self.db.execute("UPDATE basket_checkpoint SET payload='{}'")
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "damaged checkpoint"):
            journal.restore(self.db, "a", 1)
