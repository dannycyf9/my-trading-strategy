"""Regression tests for TD-017: four-engine capital, fee, contract cap, daily-loss, and version governance."""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import flow_paper
import flow_strategy
import gex_buyer_paper
import gex_buyer_strategy
import pulse_t3_paper
import strategy_eval_gate

ET = ZoneInfo("America/New_York")


class TestFlowGovernance(unittest.TestCase):
    def test_constants_and_eval_gate_aligned(self):
        self.assertEqual(flow_strategy.STRATEGY_VERSION, "flow-gex-ict-1.4")
        self.assertIn("flow-gex-ict-1.4", flow_strategy.KNOWN_STRATEGY_VERSIONS)
        self.assertEqual(flow_paper.SLEEVE_CAPITAL_MAIN_USD, 5000.0)
        self.assertEqual(flow_paper.RESERVE_CAPITAL_MAIN_USD, 1000.0)
        self.assertEqual(flow_paper.MAX_DEPLOYED_CAPITAL_MAIN_USD, 4000.0)
        self.assertEqual(strategy_eval_gate.LEDGER_SPECS["flow"]["capital_usd"], 5000.0)

    def test_unrealized_loss_reduces_capital_and_triggers_daily_halt(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = flow_paper.FlowBook(Path(tmp) / "flow.sqlite3")
            try:
                t0 = datetime(2026, 12, 24, 10, 30, tzinfo=ET)
                # Realized 0, unrealized -$500 halts entries
                reason = book.check_main_capacity(
                    "2026-12-24", "NVDA", "C", "NVDA261231C00110000",
                    proposed_cost_usd=500.0, now_et=t0, unrealized_pnl_usd=-500.0,
                )
                self.assertEqual(reason, "日内亏损达限（含浮亏）")
                # Realized 0, unrealized -$300 shrinks usable capital from $4,000 to $3,700
                reason2 = book.check_main_capacity(
                    "2026-12-24", "NVDA", "C", "NVDA261231C00110000",
                    proposed_cost_usd=3800.0, now_et=t0, unrealized_pnl_usd=-300.0,
                )
                self.assertEqual(reason2, "总资金占用达限")
                self.assertIsNone(
                    book.check_main_capacity(
                        "2026-12-24", "NVDA", "C", "NVDA261231C00110000",
                        proposed_cost_usd=3700.0, now_et=t0, unrealized_pnl_usd=-300.0,
                    )
                )
            finally:
                book.close()


class TestGexBuyerGovernance(unittest.TestCase):
    def test_version_fee_and_contract_cap(self):
        self.assertEqual(gex_buyer_strategy.STRATEGY_VERSION, "gex-buyer-1.2")
        self.assertEqual(gex_buyer_strategy.MAX_CONTRACTS_PER_TRADE, 3)
        self.assertEqual(gex_buyer_paper.FEE_PER_CONTRACT_SIDE_USD, 0.65)
        self.assertEqual(gex_buyer_paper.MAX_DEPLOYED_CAPITAL_USD, 4000.0)
        # Previously ask=0.25 ($25/contract) allowed up to 26-30 contracts!
        self.assertEqual(gex_buyer_strategy.contracts_for(0.25), 3)
        self.assertEqual(gex_buyer_strategy.contracts_for(2.10), 3)
        self.assertEqual(gex_buyer_strategy.contracts_for(6.00), 1)

    def test_day_pnl_uses_close_date_and_fails_closed_on_invalid_closed_at(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "gex.sqlite3"
            book = gex_buyer_paper.GexBuyerBook(db_path)
            try:
                # Insert a closed trade opened on 12/23, closed on 12/24
                with book.db:
                    book.db.execute(
                        """INSERT INTO positions (
                            id, session_date_et, status, ticker, direction, right,
                            structure_type, score, expiration, is_0dte, strike_usd,
                            contract_symbol, parity_symbol, initial_qty, remaining_qty,
                            entry_spot, entry_option_price, initial_stop_loss_spot,
                            stop_loss_spot, target_spot, opened_at, open_quote_at,
                            closed_at, realized_pnl_usd, fees_usd, strategy_version
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            "t1", "2026-12-23", "CLOSED", "NVDA", "BULLISH", "C",
                            "SPRINGBOARD", 80.0, "2026-12-24", 0, 140.0,
                            "NVDA261224C00140000", "NVDA261224P00140000", 1, 0,
                            140.0, 2.0, 138.0, 138.0, 145.0,
                            "2026-12-23T10:00:00-05:00", "2026-12-23T10:00:00-05:00",
                            "2026-12-24T10:00:00-05:00", -550.0, 1.30, None,
                        ),
                    )
                self.assertEqual(book.day_pnl("2026-12-23"), 0.0)
                self.assertEqual(book.day_pnl("2026-12-24"), -550.0)
                # Invalid closed_at fails closed (returns None)
                with book.db:
                    book.db.execute("UPDATE positions SET closed_at='not-a-timestamp' WHERE id='t1'")
                self.assertIsNone(book.day_pnl("2026-12-24"))
            finally:
                book.close()

    def test_legacy_migration_preserves_null_strategy_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "gex_legacy.sqlite3"
            with sqlite3.connect(db_path) as conn:
                conn.execute(
                    """CREATE TABLE positions (
                        id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                        ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
                        structure_type TEXT NOT NULL, score REAL NOT NULL, expiration TEXT NOT NULL,
                        is_0dte INTEGER NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
                        parity_symbol TEXT NOT NULL, initial_qty INTEGER NOT NULL, remaining_qty INTEGER NOT NULL,
                        entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
                        initial_stop_loss_spot REAL NOT NULL, stop_loss_spot REAL NOT NULL,
                        target_spot REAL NOT NULL, opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
                        peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
                        peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
                        trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
                        breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
                        partial_harvested INTEGER NOT NULL DEFAULT 0,
                        closed_at TEXT, close_quote_at TEXT, exit_option_price REAL,
                        realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0,
                        close_reason TEXT
                    )"""
                )
                conn.execute(
                    """INSERT INTO positions (
                        id, session_date_et, status, ticker, direction, right,
                        structure_type, score, expiration, is_0dte, strike_usd, contract_symbol,
                        parity_symbol, initial_qty, remaining_qty, entry_spot, entry_option_price,
                        initial_stop_loss_spot, stop_loss_spot, target_spot, opened_at, open_quote_at
                    ) VALUES ('old', '2026-12-20', 'CLOSED', 'SPY', 'BULLISH', 'C', 'SPRINGBOARD', 80,
                              '2026-12-20', 1, 600, 'SPY261220C00600000', 'SPY261220P00600000', 1, 0,
                              600, 2, 598, 598, 604, '2026-12-20T10:00:00-05:00', '2026-12-20T10:00:00-05:00')"""
                )
            book = gex_buyer_paper.GexBuyerBook(db_path)
            try:
                ver = book.db.execute("SELECT strategy_version FROM positions WHERE id='old'").fetchone()[0]
                self.assertIsNone(ver)
            finally:
                book.close()

    def test_capital_sleeve_blocks_over_4000(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = gex_buyer_paper.GexBuyerBook(Path(tmp) / "gex_cap.sqlite3")
            try:
                t0 = datetime(2026, 12, 24, 10, 30, tzinfo=ET)
                with book.db:
                    book.db.execute(
                        """INSERT INTO positions (
                            id, session_date_et, status, ticker, direction, right,
                            structure_type, score, expiration, is_0dte, strike_usd,
                            contract_symbol, parity_symbol, initial_qty, remaining_qty,
                            entry_spot, entry_option_price, initial_stop_loss_spot,
                            stop_loss_spot, target_spot, opened_at, open_quote_at, fees_usd
                        ) VALUES ('open1', '2026-12-24', 'OPEN', 'SPY', 'BULLISH', 'C', 'SPRINGBOARD', 80,
                                  '2026-12-24', 1, 600, 'SPY261224C00600000', 'SPY261224P00600000', 1, 1,
                                  600, 35.0, 598, 598, 605, ?, ?, 0.65)""",
                        (t0.isoformat(), t0.isoformat()),
                    )
                cand = gex_buyer_strategy.BuyerCandidate(
                    ticker="NVDA",
                    bucket_at=t0.isoformat(),
                    session_date_et="2026-12-24",
                    direction="BULLISH",
                    right="C",
                    structure_type="SPRINGBOARD",
                    score=85.0,
                    expiration="2026-12-24",
                    is_0dte=True,
                    spot_usd=140.0,
                    strike_usd=140.0,
                    contract_symbol="NVDA261224C00140000",
                    parity_symbol="NVDA261224P00140000",
                    stop_loss_spot=138.0,
                    target_spot=145.0,
                    regime="NEG_GAMMA",
                    node_growth="GROWING",
                    wall_migration="UP",
                    confluence=(),
                    conflict=(),
                    notes=("test",),
                )
                quote = {"contract_symbol": cand.contract_symbol, "bid_usd": 5.90, "ask_usd": 6.00, "quoted_at": t0.isoformat()}
                with self.assertRaisesRegex(gex_buyer_paper.BuyerBookError, "capital sleeve limit reached"):
                    book.open_from_candidate(cand, quote, t0)
            finally:
                book.close()


class TestPulseT3Governance(unittest.TestCase):
    def _sig(self, t: datetime, direction: str = "BULL", price: float = 6000.0) -> dict:
        return {"time": int(t.timestamp()), "tier": 3, "direction": direction, "price": price, "z_vwap": 0.1, "label": "test"}

    def _quote(self, bid: float, ask: float, t: datetime, sym: str = "SPXW261224C06000000") -> dict:
        return {"contract_symbol": sym, "bid_usd": bid, "ask_usd": ask, "quoted_at": t.isoformat()}

    def test_legacy_migration_and_new_strategy_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "t3.sqlite3"
            with sqlite3.connect(db_path) as conn:
                conn.execute(
                    """CREATE TABLE positions (
                        id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
                        ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
                        tier INTEGER NOT NULL, tags_label TEXT NOT NULL, z_vwap REAL NOT NULL DEFAULT 0.0,
                        expiration TEXT NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
                        quantity INTEGER NOT NULL, entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
                        opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
                        peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
                        peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
                        trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
                        breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
                        closed_at TEXT, close_quote_at TEXT, exit_spot REAL, exit_option_price REAL,
                        roi_pct REAL, realized_pnl_usd REAL NOT NULL DEFAULT 0.0,
                        fees_usd REAL NOT NULL DEFAULT 0.0, close_reason TEXT
                    )"""
                )
                conn.execute(
                    """INSERT INTO positions (
                        id, session_date_et, status, ticker, direction, right, tier, tags_label,
                        expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                        opened_at, open_quote_at, closed_at, realized_pnl_usd
                    ) VALUES ('old', '2026-12-20', 'CLOSED', 'SPX', 'BULL', 'C', 3, 'old',
                              '2026-12-20', 6000, 'SPXW261220C06000000', 1, 6000, 10,
                              '2026-12-20T10:00:00-05:00', '2026-12-20T10:00:00-05:00',
                              '2026-12-20T10:05:00-05:00', 10.0)"""
                )
            book = pulse_t3_paper.PulseT3Book(db_path)
            try:
                old_ver = book.db.execute("SELECT strategy_version FROM positions WHERE id='old'").fetchone()[0]
                self.assertIsNone(old_ver)
                t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
                opened = book.open_from_signal(self._sig(t0), self._quote(10.0, 10.4, t0), t0, session_date_et="2026-12-24")
                self.assertEqual(opened["strategy_version"], "pulse-t3-1.1")
                new_ver = book.db.execute("SELECT strategy_version FROM positions WHERE id=?", (opened["simulation_id"],)).fetchone()[0]
                self.assertEqual(new_ver, "pulse-t3-1.1")
            finally:
                book.close()

    def test_cooldown_daily_trades_daily_loss_and_capital_limits(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = pulse_t3_paper.PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                t0 = datetime(2026, 12, 24, 10, 0, tzinfo=ET)
                # Insert 1 recently closed small win -> cooldown blocks reopen inside 15m
                with book.db:
                    book.db.execute(
                        """INSERT INTO positions (
                            id, session_date_et, status, ticker, direction, right, tier, tags_label,
                            expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                            opened_at, open_quote_at, closed_at, realized_pnl_usd
                        ) VALUES ('c1', '2026-12-24', 'CLOSED', 'SPX', 'BULL', 'C', 3, 't',
                                  '2026-12-24', 6000, 'SPXW261224C06000000', 1, 6000, 10,
                                  '2026-12-24T09:45:00-05:00', '2026-12-24T09:45:00-05:00',
                                  '2026-12-24T09:55:00-05:00', 50.0)"""
                    )
                with self.assertRaisesRegex(pulse_t3_paper.PulseT3BookError, "post-close cooldown"):
                    book.open_from_signal(self._sig(t0), self._quote(10.0, 10.4, t0), t0, session_date_et="2026-12-24")

                # After 15m cooldown, 2 more closed trades hit MAX_DAILY_TRADES=3
                t_ok = datetime(2026, 12, 24, 10, 15, tzinfo=ET)
                with book.db:
                    book.db.execute(
                        """INSERT INTO positions (
                            id, session_date_et, status, ticker, direction, right, tier, tags_label,
                            expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                            opened_at, open_quote_at, closed_at, realized_pnl_usd
                        ) VALUES
                        ('c2', '2026-12-24', 'CLOSED', 'SPX', 'BULL', 'C', 3, 't',
                         '2026-12-24', 6000, 'SPXW261224C06000000', 1, 6000, 10,
                         '2026-12-24T09:46:00-05:00', '2026-12-24T09:46:00-05:00',
                         '2026-12-24T09:50:00-05:00', 20.0),
                        ('c3', '2026-12-24', 'CLOSED', 'SPX', 'BULL', 'C', 3, 't',
                         '2026-12-24', 6000, 'SPXW261224C06000000', 1, 6000, 10,
                         '2026-12-24T09:47:00-05:00', '2026-12-24T09:47:00-05:00',
                         '2026-12-24T09:51:00-05:00', 20.0)"""
                    )
                with self.assertRaisesRegex(pulse_t3_paper.PulseT3BookError, "max daily trades"):
                    book.open_from_signal(self._sig(t_ok), self._quote(10.0, 10.4, t_ok), t_ok, session_date_et="2026-12-24")

                # Daily loss limit blocks even with < 3 trades
                with book.db:
                    book.db.execute("DELETE FROM positions WHERE id IN ('c2', 'c3')")
                    book.db.execute("UPDATE positions SET realized_pnl_usd=-500.0 WHERE id='c1'")
                with self.assertRaisesRegex(pulse_t3_paper.PulseT3BookError, "daily realized loss gate reached"):
                    book.open_from_signal(self._sig(t_ok), self._quote(10.0, 10.4, t_ok), t_ok, session_date_et="2026-12-24")
            finally:
                book.close()


if __name__ == "__main__":
    unittest.main()
