"""Offline recovery and account-budget adversarial checks. Only temporary ledgers."""
from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
from fractions import Fraction as F
from hashlib import sha256
import fcntl
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from equity_swing.alpaca_client import AlpacaDataClient
from equity_swing.calendar import session_for
from equity_swing.data import Bar, LAG, STEP
from equity_swing.data_adapter import AlpacaBudgetCoordinator
from equity_swing.engine import Portfolio, ATTRIBUTION
from equity_swing.execution import Costs
from equity_swing.journal import canonical, initialize_portfolio, restore_latest_portfolio
from equity_swing.live_monitor import EquitySwingMonitor, _source_for
from equity_swing.migrate_legacy import migrate
from equity_swing.portfolio import Print
from equity_swing.short_journal import ShortReplay
from equity_swing.short_obs import ShortIntent
from equity_swing.snapshot import Unverified
from equity_swing.universe import UniverseMember
from .test_portfolio_continuous import _intent, _sel


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.s = session_for(date(2026, 12, 28))
        self.a = self.s.start + STEP * 3
        self.intent = ShortIntent(self.a - STEP + LAG, self.a, "S", F(60), F(63), None, F(48),
                                  F(1, 10), "ORL_BREAK", ("ORL_BREAK",), "RISK_ON")
        self.path = self.root / "short_obs.sqlite3"

    def replay(self):
        return ShortReplay(self.path, "short", Costs(0))

    def test_short_forks_preserve_both_balances_and_reject_changed_retry(self):
        r = self.replay()
        stale = self.replay()
        self.assertTrue(r.record("open", "enter", self.intent, self.a, F(60), locate_available=True))
        self.assertFalse(r.record("open", "enter", self.intent, self.a, F(60), locate_available=True))
        with self.assertRaisesRegex(Unverified, "CONFLICTING_SHORT_RETRY"):
            r.record("open", "enter", self.intent, self.a, F(61), locate_available=True)
        args = (self.s, self.a, {"S": Bar(60, 64, 53, 59, 100)}, self.a + STEP + LAG)
        with self.assertRaisesRegex(ValueError, "stale"):
            stale.record("bar", "settle_bar", *args)
        r.record("bar", "settle_bar", *args)
        self.assertEqual(r.books["conservative"].cash, 25000 - 41 * 3)
        self.assertEqual(r.books["alternate"].cash, 25000 + 20 * 6)
        self.assertEqual(self.replay().books, r.books)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM short_command WHERE seq=2")
        with self.assertRaisesRegex(ValueError, "damaged"):
            self.replay()

    def test_short_missing_is_not_a_halt_and_never_unlocks_on_next_print(self):
        r = self.replay()
        r.record("open", "enter", self.intent, self.a, F(60), locate_available=True)
        r.record("gap", "settle_bar", self.s, self.a, {}, self.a + STEP + LAG)
        r.record("bar", "settle_bar", self.s, self.a + STEP, {"S": Bar(60,61,59,60,20)}, self.a + 2*STEP + LAG)
        for book in self.replay().books.values():
            self.assertTrue(book.unknown_mark_lock)
            self.assertFalse(book.positions["S"].halted)
            self.assertIsNone(book.equity())

    def test_short_borrow_atomic_and_idempotent_across_restart(self):
        r = self.replay()
        for sec in ("S", "T"):
            r.record(sec, "enter", replace(self.intent, security=sec), self.a, F(60), locate_available=True)
        args = (self.s.start.date(), self.s.start.date() + timedelta(days=1))
        sma = {"S": F(45), "T": F(46)}
        with self.assertRaisesRegex(Unverified, "MISSING_BORROW_MARK"):
            r.record("close", "accrue_overnight_borrow", *args, {"S": 60}, F(15,100), sma10_by_sec=sma)
        self.assertEqual(r.books["conservative"].positions["S"].borrow_fees_total, 0)
        self.assertTrue(self.replay().books["alternate"].borrow_blocked)
        r.record("close", "accrue_overnight_borrow", *args, {"S": 60, "T": 60}, F(15,100), sma10_by_sec=sma)
        reopened = self.replay()
        self.assertEqual(reopened.books, r.books)
        for book in reopened.books.values():
            self.assertEqual(book.prev_close_equity, 25000)
            self.assertEqual(book.equity(), 25000 - F(206,100))
            self.assertEqual(book.positions["T"].prev_sma10, 46)
            self.assertEqual(book.positions["S"].hold_day_count, 2)

    def _legacy(self):
        source = self.root / "copy.sqlite3"
        member = UniverseMember("US:NASDAQ:A", "A", "NASDAQ")
        mon = EquitySwingMonitor(state_dir=self.root, run_id="legacy", universe=(member,))
        sec, day = member.security_id, self.s.start.date()
        src = _source_for(f"IEX-{day}", member, "IEX")
        p = Portfolio(mon.run_id, mon.costs, fee_schedule=mon.fee_schedule)
        with closing(sqlite3.connect(source)) as db, db:
            initialize_portfolio(db)

            def save(kind):
                payload = p.to_dict()
                for key in ("cash_as_of", "config_digest", "feed", "fee_schedule_digest"):
                    del payload[key]
                for e in payload["events"]:
                    e.pop("source", None)
                    db.execute("INSERT OR IGNORE INTO portfolio_event VALUES(?,?,?,?,?,?,?,?)",
                               (p.run_id, e["seq"], e["event_id"], e["trade_id"], sec, e["reason"], e["at"], canonical(e)))
                for row in payload["daily"]:
                    for k in ATTRIBUTION:
                        row.pop(k, None)
                    db.execute("INSERT INTO portfolio_daily VALUES(?,?,?,?)",
                               (p.run_id, row["day"], row["status"], canonical(row)))
                body = canonical(payload)
                db.execute("INSERT INTO portfolio_checkpoint VALUES(?,?,?,?,?)",
                           (p.run_id, p.step_seq, kind, body, sha256(body.encode()).hexdigest()))

            p.start_session(self.s)
            save("START_SESSION")
            d = self.a - STEP + LAG
            sel = _sel("RISK_ON", {sec: _intent(d, self.a, 100, 98)}, {sec: (1,1,1)})
            sel["sources"][sec] = src
            p.reserve_slot(sel, d)
            save("RESERVE_SLOT")
            p.execute_slot(self.s, self.a, {sec: Print(src, self.a, F(100))})
            save("EXECUTE_SLOT")
            p.mark_close(self.s, {sec: F(101)}, {sec: F(99)})
            save("MARK_CLOSE")
        return source, mon, p

    def test_legacy_copy_only_pins_identity_and_preserves_holdings(self):
        source, mon, p = self._legacy()
        destination = self.root / "new.db"
        digest = sha256(source.read_bytes()).hexdigest()
        self.assertEqual(migrate(source, destination, mon, expected_sha256=digest)["checkpoints"], 4)
        self.assertEqual(sha256(source.read_bytes()).hexdigest(), digest)
        with closing(sqlite3.connect(destination)) as db:
            saved = mon._load_or_init_portfolio(db)
            self.assertEqual(saved.positions, p.positions)
            self.assertEqual(saved.daily, [{k: v for k, v in row.items() if k not in ATTRIBUTION} for row in p.daily])
            self.assertEqual(saved.cash, p.cash)
            self.assertEqual(restore_latest_portfolio(db, p.run_id)["feed"], "IEX")
        with self.assertRaises(FileExistsError):
            migrate(source, destination, mon, expected_sha256=digest)

    def test_legacy_bad_projection_or_bad_digest_never_creates_output(self):
        source, mon, _ = self._legacy()
        target = self.root / "new.db"
        with self.assertRaisesRegex(Unverified, "SOURCE_DIGEST_MISMATCH"):
            migrate(source, target, mon, expected_sha256="bad")
        with closing(sqlite3.connect(source)) as db, db:
            db.execute("DELETE FROM portfolio_daily")
        with self.assertRaisesRegex(Unverified, "PROJECTION_MISMATCH"):
            migrate(source, target, mon, expected_sha256=sha256(source.read_bytes()).hexdigest())
        self.assertFalse(target.exists())

    def test_unverified_budget_never_resolves_credentials(self):
        coord = AlpacaBudgetCoordinator(self.root / "shared.db")
        client = AlpacaDataClient(feed="iex", budget=coord, credentials_resolver=lambda: self.fail("secret read"),
                                  rss_bytes_fn=lambda: 0)
        self.assertIsNone(client.probe_permissions()["recommended_free_feed"])
        proof = {"mode": "exclusive_window", "database": str(coord.db_path.resolve()),
                 "prior_requests_drained": True, "rpm": 200,
                 "start": self.a.isoformat(), "end": (self.a + STEP).isoformat()}
        coord.db_path.with_suffix(".access.json").write_text(json.dumps(proof))
        with patch("equity_swing.data_adapter.time.time", return_value=self.a.timestamp()):
            self.assertTrue(coord.acquire(live_timeout=10)[0])
        with patch("equity_swing.data_adapter.time.time", return_value=(self.a + STEP).timestamp()):
            self.assertFalse(coord.acquire(live_timeout=10)[0])

    def _guarded_budget(self):
        coord = AlpacaBudgetCoordinator(self.root / "shared.db")
        proof = {"mode": "optimizer_exclusive_window", "database": str(coord.db_path.resolve()),
                 "optimizer_dir": str(self.root.resolve()), "prior_requests_drained": True, "rpm": 200,
                 "start": self.a.isoformat(), "end": (self.a + STEP).isoformat()}
        coord.db_path.with_suffix(".access.json").write_text(json.dumps(proof))
        (self.root / "loop.lock").touch()
        with closing(sqlite3.connect(self.root / "loop.sqlite3")) as db:
            db.execute("CREATE TABLE requests(at REAL, retry REAL)")
        return coord

    def test_optimizer_guard_holds_through_transport_and_releases_after_error(self):
        coord = self._guarded_budget()
        client = AlpacaDataClient(feed="iex", budget=coord, credentials_resolver=lambda: ("a", "b"),
                                  rss_bytes_fn=lambda: 0)
        with (self.root / "loop.lock").open("a") as writer:
            def transport(*args):
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
                raise TimeoutError
            with patch("equity_swing.data_adapter.time.time", return_value=self.a.timestamp()), \
                    patch("equity_swing.alpaca_client._default_http_transport", transport):
                self.assertFalse(coord.acquire(live_timeout=10)[0])
                with self.assertRaisesRegex(Unverified, "ALPACA_TRANSPORT_ERROR"):
                    client._get_json("/v2/stocks/bars", {})
            fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_active_optimizer_recent_requests_and_cooldown_block_before_credentials(self):
        coord = self._guarded_budget()
        client = AlpacaDataClient(feed="sip", budget=coord, credentials_resolver=lambda: self.fail("secret read"),
                                  rss_bytes_fn=lambda: 0)
        now = self.a.timestamp()
        with patch("equity_swing.data_adapter.time.time", return_value=now):
            with (self.root / "loop.lock").open("a") as writer:
                fcntl.flock(writer, fcntl.LOCK_EX)
                with self.assertRaisesRegex(Unverified, "OPTIMIZER_ACTIVE"):
                    client._get_json("/v2/stocks/bars", {})
            for ts, retry in ((now - 20, 0), (now - 600, now + 10)):
                with closing(sqlite3.connect(self.root / "loop.sqlite3")) as db:
                    db.execute("DELETE FROM requests")
                    db.execute("INSERT INTO requests VALUES(?,?)", (ts, retry))
                    db.commit()
                with self.assertRaisesRegex(Unverified, "OPTIMIZER_RECENT_OR_COOLDOWN"):
                    client._get_json("/v2/stocks/bars", {})
            with closing(sqlite3.connect(coord.db_path)) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM request_times").fetchone()[0], 0)

    def test_guarded_budget_requires_existing_optimizer_and_valid_window(self):
        coord = self._guarded_budget()
        with patch("equity_swing.data_adapter.time.time", return_value=(self.a + STEP).timestamp()-1):
            with coord.live_request(10) as status:
                self.assertEqual(status, (False, "ACCOUNT_BUDGET_UNVERIFIED"))
        with patch("equity_swing.data_adapter.time.time", return_value=self.a.timestamp()):
            with coord.live_request(10) as status:
                self.assertEqual(status, (True, "ACQUIRED"))
            coord.record_response(403)
            with coord.live_request(10) as status:
                self.assertEqual(status, (False, "HTTP_403_AUTH_HALT"))
        for name in ("loop.sqlite3", "loop.lock"):
            (self.root / name).unlink()
            with self.assertRaisesRegex(Unverified, "OPTIMIZER_UNVERIFIED"), coord.live_request(10):
                self.fail("missing optimizer")
            self.assertFalse((self.root / name).exists())
