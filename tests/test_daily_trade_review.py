"""Unit tests for Batch A/C read-only 4-ledger extraction, as-of masking & scheduling."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import fcntl
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from daily_trade_review import ReviewRunStore, TradeReviewError, execute_daily_review
from research_archive import AsyncArchiveTap, ResearchArchive
from trade_review_data import (
    collect_session_snapshot,
    default_cutoff_for_session,
    resolve_scheduled_session,
)
from trade_review_render import render_discord_preview_markdown, render_markdown

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _create_empty_books(state_dir: Path) -> None:
    # spx_vertical
    with closing(sqlite3.connect(state_dir / "shadow_book.sqlite3")) as db:
        db.execute("""CREATE TABLE positions (
            id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
            side TEXT NOT NULL DEFAULT 'PUT_CREDIT', short_symbol TEXT NOT NULL, long_symbol TEXT NOT NULL,
            short_strike REAL NOT NULL, long_strike REAL NOT NULL, credit_points REAL NOT NULL,
            width_points REAL NOT NULL, invalidation_spot REAL NOT NULL, opened_at TEXT NOT NULL,
            open_quote_at TEXT NOT NULL, closed_at TEXT, close_quote_at TEXT,
            debit_points REAL, realized_pnl_usd REAL, close_reason TEXT,
            trailing_armed INTEGER NOT NULL DEFAULT 0, fees_usd REAL NOT NULL DEFAULT 0.0,
            spot_breach_hits INTEGER NOT NULL DEFAULT 0, loss_breach_hits INTEGER NOT NULL DEFAULT 0,
            decision_cot_json TEXT, loss_reflection TEXT, last_mark_quote_key TEXT,
            last_mark_short_quote_at TEXT, last_mark_long_quote_at TEXT,
            last_mark_spot_at TEXT, last_seen_short_quote_at TEXT, last_seen_long_quote_at TEXT,
            exit_diagnostics_json TEXT)""")
        db.commit()
    # gex_buyer
    with closing(sqlite3.connect(state_dir / "gex_buyer_book.sqlite3")) as db:
        db.execute("""CREATE TABLE positions (
            id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
            ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
            structure_type TEXT NOT NULL, score REAL NOT NULL, expiration TEXT NOT NULL,
            is_0dte INTEGER NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
            parity_symbol TEXT NOT NULL, initial_qty INTEGER NOT NULL, remaining_qty INTEGER NOT NULL,
            entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL, initial_stop_loss_spot REAL NOT NULL,
            stop_loss_spot REAL NOT NULL, target_spot REAL NOT NULL, opened_at TEXT NOT NULL,
            open_quote_at TEXT NOT NULL, peak_spot REAL NOT NULL DEFAULT 0.0,
            peak_option_price REAL NOT NULL DEFAULT 0.0, peak_roi_pct REAL NOT NULL DEFAULT 0.0,
            soft_stop_level_pct REAL NOT NULL DEFAULT -22.0, trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
            breakeven_locked INTEGER NOT NULL DEFAULT 0, trailing_active INTEGER NOT NULL DEFAULT 0,
            partial_harvested INTEGER NOT NULL DEFAULT 0, stop_confirm_hits INTEGER NOT NULL DEFAULT 0,
            spot_stop_hits INTEGER NOT NULL DEFAULT 0, entry_atr_5m REAL NOT NULL DEFAULT 0.0,
            last_mark_quote_at TEXT, last_mark_spot_at TEXT, last_mark_option_price REAL,
            closed_at TEXT, close_quote_at TEXT, exit_option_price REAL,
            realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0, close_reason TEXT)""")
        db.commit()
    # pulse_t3
    with closing(sqlite3.connect(state_dir / "pulse_t3_book.sqlite3")) as db:
        db.execute("""CREATE TABLE positions (
            id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
            ticker TEXT NOT NULL, direction TEXT NOT NULL, right TEXT NOT NULL,
            tier INTEGER NOT NULL, tags_label TEXT NOT NULL, z_vwap REAL NOT NULL DEFAULT 0.0,
            expiration TEXT NOT NULL, strike_usd REAL NOT NULL, contract_symbol TEXT NOT NULL,
            quantity INTEGER NOT NULL, entry_spot REAL NOT NULL, entry_option_price REAL NOT NULL,
            opened_at TEXT NOT NULL, open_quote_at TEXT NOT NULL,
            peak_spot REAL NOT NULL DEFAULT 0.0, peak_option_price REAL NOT NULL DEFAULT 0.0,
            peak_roi_pct REAL NOT NULL DEFAULT 0.0, soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
            trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0, breakeven_locked INTEGER NOT NULL DEFAULT 0,
            trailing_active INTEGER NOT NULL DEFAULT 0, stop_loss_spot REAL NOT NULL DEFAULT 0.0,
            initial_stop_loss_spot REAL NOT NULL DEFAULT 0.0, entry_atr_5m REAL NOT NULL DEFAULT 0.0,
            stop_confirm_hits INTEGER NOT NULL DEFAULT 0, spot_stop_hits INTEGER NOT NULL DEFAULT 0,
            last_mark_quote_at TEXT, last_mark_spot_at TEXT, last_mark_option_price REAL,
            closed_at TEXT, close_quote_at TEXT, exit_spot REAL, exit_option_price REAL,
            roi_pct REAL, realized_pnl_usd REAL NOT NULL DEFAULT 0.0, fees_usd REAL NOT NULL DEFAULT 0.0,
            close_reason TEXT, decision_cot_json TEXT, loss_reflection TEXT)""")
        db.commit()
    # flow
    with closing(sqlite3.connect(state_dir / "flow_book.sqlite3")) as db:
        db.execute("""CREATE TABLE positions (
            position_id TEXT PRIMARY KEY, ledger TEXT NOT NULL, status TEXT NOT NULL,
            session_date_et TEXT NOT NULL, aggregate_id TEXT NOT NULL, ticker TEXT NOT NULL,
            contract_symbol TEXT NOT NULL, expiration TEXT NOT NULL, right TEXT NOT NULL,
            strike_usd REAL NOT NULL, dte_at_open INTEGER NOT NULL, flow_side TEXT NOT NULL,
            flow_premium_usd REAL NOT NULL, flow_avg_price_usd REAL NOT NULL, quantity INTEGER NOT NULL,
            entry_ask_usd REAL NOT NULL, entry_bid_usd REAL, peak_bid_usd REAL NOT NULL,
            stop_hits INTEGER NOT NULL DEFAULT 0, trailing_armed INTEGER NOT NULL DEFAULT 0,
            gex_ok INTEGER NOT NULL DEFAULT 0, gex_structure TEXT, gex_dom_sign TEXT,
            gex_dom_side TEXT, gex_path_density TEXT, gex_score INTEGER NOT NULL DEFAULT 0,
            gex_label TEXT, anchor_permission TEXT, anchor_room_pct REAL,
            f1_below_avg INTEGER, f1_gap_pct REAL, reject_reason TEXT, opened_at TEXT NOT NULL,
            open_quote_at TEXT, last_mark_quote_at TEXT, entry_fee_usd REAL NOT NULL DEFAULT 0.0,
            exit_fee_usd REAL NOT NULL DEFAULT 0.0, closed_at TEXT, close_quote_at TEXT,
            exit_bid_usd REAL, exit_reason TEXT, net_pnl_usd REAL NOT NULL DEFAULT 0.0,
            roi_pct REAL, has_sweep INTEGER NOT NULL DEFAULT 0, conviction_tier TEXT DEFAULT 'STANDARD',
            vol_oi_ratio REAL, strategy_version TEXT, session_entry_seq INTEGER,
            ict_enabled INTEGER NOT NULL DEFAULT 0)""")
        db.commit()


class DailyTradeReviewDataTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state_dir = self.root / "state"
        self.state_dir.mkdir()
        _create_empty_books(self.state_dir)

    def test_scheduled_session_regular_early_holiday_dst_and_lock(self):
        # Regular day before & after 16:20 ET
        d_reg = datetime(2026, 12, 14, 16, 19, tzinfo=ET)
        self.assertEqual(resolve_scheduled_session(d_reg, enabled_since="2026-12-14")["status"], "BEFORE_CUTOFF")
        d_reg_ok = datetime(2026, 12, 14, 16, 20, tzinfo=ET)
        self.assertEqual(resolve_scheduled_session(d_reg_ok, enabled_since="2026-12-14")["session_date_et"], "2026-12-14")

        # Early close (Christmas Eve 2026-12-24 -> 13:20 ET cutoff)
        d_early = datetime(2026, 12, 24, 13, 20, tzinfo=ET)
        res_e = resolve_scheduled_session(d_early, enabled_since="2026-12-14")
        self.assertEqual(res_e["status"], "READY")
        self.assertEqual(res_e["session_date_et"], "2026-12-24")
        self.assertEqual(default_cutoff_for_session("2026-12-24").astimezone(ET).strftime("%H:%M"), "13:20")

        # Holiday (2026-12-25) -> MARKET_CLOSED
        d_hol = datetime(2026, 12, 25, 16, 30, tzinfo=ET)
        self.assertEqual(resolve_scheduled_session(d_hol)["status"], "MARKET_CLOSED")

        # DST check (March 9, 2026 EDT is -04:00 -> 16:20 ET == 20:20 UTC)
        self.assertEqual(default_cutoff_for_session("2026-03-09").isoformat(), "2026-03-09T20:20:00+00:00")

        # Exclusive lock conflict -> ALREADY_RUNNING
        lock_p = self.state_dir / "daily_trade_review.lock"
        with lock_p.open("w") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            res = execute_daily_review(
                session_date_et="2026-12-14",
                as_of="2026-12-14T16:20:00-05:00",
                state_dir=self.state_dir,
                out_dir=self.root / "out",
                runs_db=self.root / "runs.sqlite3",
                lock_path=lock_p,
            )
            self.assertEqual(res["status"], "ALREADY_RUNNING")
            self.assertEqual(res["exit_code"], 1)

    def test_cohorts_dedup_as_of_masking_f1_exclusion_and_gex_partial(self):
        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        t_close = datetime(2026, 12, 14, 12, 0, tzinfo=ET)
        t_after_cutoff = datetime(2026, 12, 14, 16, 25, tzinfo=ET)

        # Duplicate native_id "sim-dup-1" across two DIFFERENT engines -> no collision!
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd, decision_cot_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "sim-dup-1", sess, "CLOSED", "CALL_CREDIT", "SPXW_C1", "SPXW_C2",
                    7080.0, 7085.0, 1.30, 5.0, 7078.0, t_open.isoformat(), t_open.isoformat(),
                    t_close.isoformat(), t_close.isoformat(), 0.30, 96.0, "TAKE_PROFIT", 4.0,
                    json.dumps({"1_macro_sector": "现货 7064.70", "2_structure_trigger": "结构 D 触发"}),
                ),
            )
            db.commit()

        # Pulse: closed STRICTLY AFTER cutoff (16:25 ET) -> must be masked as OPEN_AS_OF_CUTOFF at 16:20 ET!
        with closing(sqlite3.connect(self.state_dir / "pulse_t3_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, tier, tags_label, z_vwap,
                    expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                    opened_at, open_quote_at, peak_spot, peak_option_price, peak_roi_pct,
                    trailing_stop_level_pct, closed_at, close_quote_at, exit_spot, exit_option_price,
                    realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "sim-dup-1", sess, "CLOSED", "SPX", "BEAR", "P", 3, "T3", -0.5,
                    sess, 7040.0, "SPXW261214P07040000", 1, 7040.0, 10.0,
                    t_open.isoformat(), t_open.isoformat(), 7045.0, 14.0, 40.0,
                    -999.0, t_after_cutoff.isoformat(), t_after_cutoff.isoformat(), 7035.0, 12.0,
                    198.0, 2.0, "EOD_FLATTEN",
                ),
            )
            db.commit()

        # Flow MAIN carryover from D-1 closed today + F1_SHADOW must be excluded
        with closing(sqlite3.connect(self.state_dir / "flow_book.sqlite3")) as db:
            yest = datetime(2026, 12, 11, 14, 0, tzinfo=ET)
            db.execute(
                """INSERT INTO positions (
                    position_id, ledger, status, session_date_et, aggregate_id, ticker, contract_symbol,
                    expiration, right, strike_usd, dte_at_open, flow_side, flow_premium_usd, flow_avg_price_usd,
                    quantity, entry_ask_usd, entry_bid_usd, peak_bid_usd, opened_at, open_quote_at,
                    entry_fee_usd, exit_fee_usd, closed_at, close_quote_at, exit_bid_usd, exit_reason,
                    net_pnl_usd, strategy_version, session_entry_seq, ict_enabled
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "FLOW-CARRY-1", "MAIN", "CLOSED", "2026-12-11", "agg-c1", "NVDA", "NVDA261218C00125000",
                    "2026-12-18", "C", 125.0, 7, "AA", 250000.0, 5.0, 2, 5.0, 4.9, 6.0,
                    yest.isoformat(), yest.isoformat(), 1.30, 1.30, t_close.isoformat(), t_close.isoformat(),
                    5.50, "EOD_FLATTEN", 97.40, "flow-gex-ict-1.2", 1, 0,
                ),
            )
            db.execute(
                """INSERT INTO positions (
                    position_id, ledger, status, session_date_et, aggregate_id, ticker, contract_symbol,
                    expiration, right, strike_usd, dte_at_open, flow_side, flow_premium_usd, flow_avg_price_usd,
                    quantity, entry_ask_usd, entry_bid_usd, peak_bid_usd, opened_at, open_quote_at,
                    entry_fee_usd, exit_fee_usd, closed_at, close_quote_at, exit_bid_usd, exit_reason,
                    net_pnl_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "F1-IGNORED", "F1_SHADOW", "CLOSED", sess, "agg-f1", "SPY", "SPY261218P00690000",
                    "2026-12-18", "P", 690.0, 4, "A", 300000.0, 4.0, 1, 4.0, 3.9, 4.0,
                    t_open.isoformat(), t_open.isoformat(), 0.65, 0.65, t_close.isoformat(), t_close.isoformat(),
                    2.00, "HARD_STOP_20PCT", -201.30,
                ),
            )
            db.commit()

        # GEX buyer partial scale-out (4 initial -> 2 scaled out -> 2 final) + archive audit
        with closing(sqlite3.connect(self.state_dir / "gex_buyer_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, structure_type, score,
                    expiration, is_0dte, strike_usd, contract_symbol, parity_symbol,
                    initial_qty, remaining_qty, entry_spot, entry_option_price, initial_stop_loss_spot,
                    stop_loss_spot, target_spot, opened_at, open_quote_at, peak_spot, peak_option_price,
                    peak_roi_pct, partial_harvested, closed_at, close_quote_at, exit_option_price,
                    realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "AAPL:bucket", sess, "CLOSED", "AAPL", "BULL", "C", "SPRING", 70.0,
                    sess, 1, 200.0, "AAPL261214C00200000", "AAPL261214P00200000",
                    4, 0, 199.0, 2.00, 197.0, 198.0, 202.0,
                    t_open.isoformat(), t_open.isoformat(), 202.0, 3.50, 75.0, 1,
                    t_close.isoformat(), t_close.isoformat(), 2.50, 299.68, 0.32, "TRAILING_STOP",
                ),
            )
            db.commit()

        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            t_scale = (t_open + timedelta(minutes=20)).astimezone(UTC).isoformat()
            arch.record_decision_audit(
                audit_id="gex_buyer_mark:test",
                engine="gex_buyer",
                session_date_et=sess,
                ticker="MULTI",
                decided_at_utc=t_scale,
                status="MARK_1M",
                payload={"shadow_events": [{"status": "SHADOW_SCALE_OUT", "simulation_id": "AAPL:bucket", "sold_qty": 2, "remaining_qty": 2, "exit_price": 3.00, "exit_spot": 201.0, "realized_pnl_usd": 199.84, "reason": "SCALE_OUT_50"}]},
            )

        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        res = execute_daily_review(
            session_date_et=sess,
            as_of="2026-12-14T16:20:00-05:00",
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            lock_path=self.state_dir / "daily_trade_review.lock",
            clock_utc=eod_clk,
        )
        rep = res["report"]
        # Opened today: spx(1) + pulse(1) + gex(1) = 3; Closed today: spx(1) + flow_carry(1) + gex(1) = 3
        self.assertEqual(rep["counts"]["opened_today"], 3)
        self.assertEqual(rep["counts"]["closed_today"], 3)
        self.assertEqual(rep["counts"]["open_as_of_cutoff"], 1)
        # Verify Pulse post-T close was strictly masked!
        pulse_t = next(t for t in rep["trades"] if t["engine"] == "pulse_t3")
        self.assertEqual(pulse_t["status_as_of"], "OPEN_AS_OF_CUTOFF")
        self.assertTrue(pulse_t["cohort_flags"]["as_of_masked"])
        self.assertIsNone(pulse_t["net_usd"])
        self.assertIsNone(pulse_t["exit"])
        self.assertEqual(pulse_t["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")
        # Verify F1 excluded and unique keys preserved across identical native IDs
        self.assertFalse(any(t["native_id"] == "F1-IGNORED" for t in rep["trades"]))
        # Verify GEX quantity conservation + exact reconciliation: 199.84 + (2.5-2.0)*200 - 0.16 = 299.68
        gex_t = next(t for t in rep["trades"] if t["engine"] == "gex_buyer")
        self.assertEqual(gex_t["reconciliation"]["status"], "RECONCILED")
        self.assertEqual(rep["totals"]["ledger_net_usd"], round(96.0 + 97.40 + 299.68, 2))
        self.assertEqual(rep["totals"]["verified_net_usd"], round(96.0 + 97.40 + 299.68, 2))

        # Intraday preview must forbid --send
        with self.assertRaisesRegex(TradeReviewError, "intraday"):
            execute_daily_review(
                session_date_et=sess,
                as_of="2026-12-14T15:00:00-05:00",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out",
                runs_db=self.root / "runs.sqlite3",
                lock_path=self.state_dir / "daily_trade_review.lock",
                clock_utc=eod_clk,
            )

    def test_missing_corrupt_reconciliation_fail_and_revision_hashing(self):
        # Delete pulse DB and corrupt gex DB; create reconciliation mismatch in spx_vertical
        (self.state_dir / "pulse_t3_book.sqlite3").unlink()
        (self.state_dir / "gex_buyer_book.sqlite3").write_bytes(b"not sqlite bytes")

        t0 = datetime(2026, 12, 14, 10, 30, tzinfo=ET)
        t1 = datetime(2026, 12, 14, 11, 30, tzinfo=ET)
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("bad-recon", "2026-12-14", "CLOSED", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0, 1.00, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 0.50, 999.0, "TP", 4.0),
            )
            db.commit()

        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        r1 = execute_daily_review(
            session_date_et="2026-12-14",
            as_of="2026-12-14T16:20:00-05:00",
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            lock_path=self.state_dir / "daily_trade_review.lock",
            clock_utc=eod_clk,
        )
        self.assertEqual(r1["status"], "PARTIAL")
        self.assertEqual(r1["report"]["engine_coverage"]["pulse_t3"]["status"], "MISSING_DB")
        self.assertEqual(r1["report"]["engine_coverage"]["gex_buyer"]["status"], "CORRUPT_DB")
        self.assertEqual(r1["report"]["totals"]["unreconciled_closed_count"], 1)
        self.assertIsNone(r1["report"]["totals"]["verified_net_usd"])
        self.assertIsNone(r1["report"]["totals"]["ledger_net_usd"])
        self.assertEqual(r1["report"]["totals"]["known_ledger_net_usd"], 999.0)
        self.assertEqual(r1["report"]["trades"][0]["reconciliation"]["status"], "RECONCILIATION_FAILED")

        # Repeat without changes or with --revise and unchanged input -> reuses r001 deterministically
        r_again = execute_daily_review(
            session_date_et="2026-12-14",
            as_of="2026-12-14T16:20:00-05:00",
            revise=True,
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            lock_path=self.state_dir / "daily_trade_review.lock",
            clock_utc=eod_clk,
        )
        self.assertTrue(r_again["reused_existing_run"])
        self.assertEqual(r_again["revision"], 1)

        # Mutate ledger and run with --revise -> creates r002; complete verified total stays None with 2 degraded engines, known verified is 46.0
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute("UPDATE positions SET realized_pnl_usd = 46.0 WHERE id = 'bad-recon'")
            db.commit()
        r2 = execute_daily_review(
            session_date_et="2026-12-14",
            as_of="2026-12-14T16:20:00-05:00",
            revise=True,
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            lock_path=self.state_dir / "daily_trade_review.lock",
            clock_utc=eod_clk,
        )
        self.assertEqual(r2["revision"], 2)
        self.assertIsNone(r2["report"]["totals"]["verified_net_usd"])
        self.assertEqual(r2["report"]["totals"]["known_verified_net_usd"], 46.0)

    def test_dtr01_send_guards_intraday_resume_and_early_close(self):
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        sent_titles: list[str] = []

        class _OkResp:
            def __init__(self, body: dict):
                self._b = json.dumps(body).encode("utf-8")
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def read(self):
                return self._b

        def opener_ok(req, timeout=20):
            sent_titles.append(json.loads(req.data.decode("utf-8"))["embeds"][0]["title"])
            return _OkResp({"id": f"m-{len(sent_titles)}"})

        midday_clk = lambda: datetime(2026, 12, 14, 13, 20, tzinfo=ET)
        eod_clk = lambda: datetime(2026, 12, 14, 16, 30, tzinfo=ET)

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            # 1) Regular day 13:20 ET, date without --as-of + send=True -> MUST block with 0 HTTP calls
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out1",
                    runs_db=self.root / "runs1.sqlite3",
                    discord_db=self.root / "disc1.sqlite3",
                    lock_path=self.state_dir / "lock1",
                    opener=opener_ok,
                    clock_utc=midday_clk,
                )
            self.assertEqual(len(sent_titles), 0)

            # 2) Future --as-of rejected; default intraday preview uses 13:20 ET
            with self.assertRaisesRegex(TradeReviewError, "cannot exceed current time"):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    as_of="2026-12-14T16:20:00-05:00",
                    send=False,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out1",
                    runs_db=self.root / "runs1.sqlite3",
                    lock_path=self.state_dir / "lock1",
                    clock_utc=midday_clk,
                )
            r_mid = execute_daily_review(
                session_date_et="2026-12-14",
                send=False,
                state_dir=self.state_dir,
                out_dir=self.root / "out1",
                runs_db=self.root / "runs1.sqlite3",
                lock_path=self.state_dir / "lock1",
                clock_utc=midday_clk,
            )
            self.assertTrue(r_mid["intraday_preview"])
            self.assertEqual(r_mid["report"]["cutoff_et_label"], "13:20 ET")

            # 3) Post-close resume+send cannot send that intraday preview (default OR explicit revision 1)!
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    resume=True,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out1",
                    runs_db=self.root / "runs1.sqlite3",
                    discord_db=self.root / "disc1.sqlite3",
                    lock_path=self.state_dir / "lock1",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    resume=True,
                    target_revision=1,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out1",
                    runs_db=self.root / "runs1.sqlite3",
                    discord_db=self.root / "disc1.sqlite3",
                    lock_path=self.state_dir / "lock1",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            self.assertEqual(len(sent_titles), 0)

            # 4) Early close (2026-12-24 -> 13:20 ET cutoff): 13:19 blocked, 13:20 allowed
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-24",
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out2",
                    runs_db=self.root / "runs2.sqlite3",
                    discord_db=self.root / "disc2.sqlite3",
                    lock_path=self.state_dir / "lock2",
                    opener=opener_ok,
                    clock_utc=lambda: datetime(2026, 12, 24, 13, 19, tzinfo=ET),
                )
            self.assertEqual(len(sent_titles), 0)
            r_xmas = execute_daily_review(
                session_date_et="2026-12-24",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out2",
                runs_db=self.root / "runs2.sqlite3",
                discord_db=self.root / "disc2.sqlite3",
                lock_path=self.state_dir / "lock2",
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 24, 13, 20, tzinfo=ET),
            )
            self.assertEqual(r_xmas["delivery"]["status"], "SENT")
            self.assertGreater(len(sent_titles), 0)

    def test_dtr02_open_and_post_cutoff_mutable_state_isolation(self):
        from flow_paper import FlowBook
        from flow_strategy import FlowConfig, classify_gex_3d, execution_gate, normalize_flow_trade
        from flow_monitor import run_flow_mark_cycle
        from tests.test_flow_engine import FakeFlowClient, _sample_flow_row, _sample_heatmap

        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 10, 35, tzinfo=ET)
        t_mark_early = datetime(2026, 12, 14, 10, 35, 1, tzinfo=ET)
        t_mark_future = datetime(2026, 12, 14, 10, 36, 0, tzinfo=ET)
        cfg = FlowConfig()
        hm = _sample_heatmap(t_open, spot=100.0, bucket_at=t_open - timedelta(minutes=10))
        gex = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=4, now_et=t_open, cfg=cfg, expected_ticker="NVDA", session_date_et=sess)

        with closing(FlowBook(self.state_dir / "flow_book.sqlite3")) as book:
            a1 = normalize_flow_trade(_sample_flow_row(t_open, aggregate_id="agg-open", contract_symbol="NVDA261218C00105000", avg_price_usd=10.0, premium_usd=250_000.0), t_open)
            g1 = execution_gate(a1, {"bid_usd": 9.9, "ask_usd": 10.0, "quoted_at": t_open.isoformat()}, t_open, cfg)
            p1 = book.open_position(ledger="MAIN", alert=a1, gate=g1, gex=gex, quantity=1, now_et=t_open)
            # Mark at 10:36 sets peak_bid_usd=12.0 and leaves position OPEN!
            run_flow_mark_cycle(
                FakeFlowClient([], {a1.contract_symbol: {"contract_symbol": a1.contract_symbol, "bid_usd": 12.0, "ask_usd": 12.1, "quoted_at": t_mark_future.isoformat()}}),
                book, cfg, t_mark_future,
            )

        # Pulse position closed AFTER cutoff (16:25 ET) with mutated stop fields
        with closing(sqlite3.connect(self.state_dir / "pulse_t3_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, tier, tags_label, z_vwap,
                    expiration, strike_usd, contract_symbol, quantity, entry_spot, entry_option_price,
                    opened_at, open_quote_at, peak_spot, peak_option_price, peak_roi_pct,
                    soft_stop_level_pct, trailing_stop_level_pct, stop_loss_spot, initial_stop_loss_spot,
                    closed_at, close_quote_at, exit_spot, exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("PULSE-FUT", sess, "CLOSED", "SPX", "BEAR", "P", 3, "T3", -0.5, sess, 7040.0,
                 "SPXW261214P07040000", 1, 7040.0, 10.0, t_open.isoformat(), t_open.isoformat(),
                 7048.0, 16.0, 60.0, -5.0, 10.0, 7030.0, 7045.0,
                 datetime(2026, 12, 14, 16, 25, tzinfo=ET).isoformat(),
                 datetime(2026, 12, 14, 16, 25, tzinfo=ET).isoformat(),
                 7035.0, 14.0, 398.0, 2.0, "EOD_FLATTEN"),
            )
            db.commit()

        mid_clk = lambda: t_mark_early
        r_a = execute_daily_review(
            session_date_et=sess,
            as_of=t_mark_early.isoformat(),
            state_dir=self.state_dir,
            out_dir=self.root / "out_d2",
            runs_db=self.root / "runs_d2.sqlite3",
            lock_path=self.state_dir / "lock_d2",
            clock_utc=mid_clk,
        )
        flow_t = next(t for t in r_a["report"]["trades"] if t["native_id"] == p1["position_id"])
        pulse_t = next(t for t in r_a["report"]["trades"] if t["native_id"] == "PULSE-FUT")
        # Future 10:36 peak=12.0 must NEVER leak into 10:35:01!
        self.assertIsNone(flow_t["path"]["peak_option_price"])
        self.assertEqual(flow_t["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")
        self.assertIsNone(pulse_t["path"]["peak_option_price"])
        self.assertIsNone(pulse_t["entry"]["risk_plan"].get("soft_stop_level_pct"))

        # Mutate future peak & soft_stop -> snapshot & input_hash must stay 100% invariant
        with closing(sqlite3.connect(self.state_dir / "flow_book.sqlite3")) as db:
            db.execute("UPDATE positions SET peak_bid_usd=30.0, trailing_armed=1, stop_hits=2 WHERE position_id=?", (p1["position_id"],))
            db.commit()
        with closing(sqlite3.connect(self.state_dir / "pulse_t3_book.sqlite3")) as db:
            db.execute("UPDATE positions SET peak_option_price=99.0, soft_stop_level_pct=-1.0, stop_loss_spot=7010.0 WHERE id='PULSE-FUT'")
            db.commit()
        r_b = execute_daily_review(
            session_date_et=sess,
            as_of=t_mark_early.isoformat(),
            revise=True,
            state_dir=self.state_dir,
            out_dir=self.root / "out_d2",
            runs_db=self.root / "runs_d2.sqlite3",
            lock_path=self.state_dir / "lock_d2",
            clock_utc=mid_clk,
        )
        self.assertTrue(r_b["reused_existing_run"])
        self.assertFalse(r_b["input_changed_hint"])

        # Add a causal archived mark <= 10:35:01 and a future mark at 10:36:00 -> reconstructs only causal 10:35:00 peak (10.5)
        from dataclasses import asdict
        from flow_strategy import STRATEGY_VERSION

        ts_early_obs = datetime(2026, 12, 14, 10, 35, 1, tzinfo=ET)
        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            with closing(AsyncArchiveTap(arch)) as tap:
                for ts, bid, prev_q in [
                    (ts_early_obs, 10.5, None),
                    (t_mark_future, 15.0, ts_early_obs.isoformat()),
                ]:
                    tap.tap_record(
                        record_key=f"flow_exit_observation:{p1['position_id']}:{ts.isoformat()}",
                        dataset="flow_exit_observation",
                        session_date_et=sess,
                        ticker=p1["contract_symbol"],
                        event_at_utc=ts.astimezone(UTC).isoformat(),
                        received_at_utc=ts.astimezone(UTC).isoformat(),
                        payload={
                            "position_id": p1["position_id"],
                            "contract_symbol": p1["contract_symbol"],
                            "previous_quote_at": prev_q,
                            "bid": bid,
                            "ask": bid + 0.1,
                            "baseline_reason": "HOLD",
                            "config": asdict(cfg),
                            "strategy": STRATEGY_VERSION,
                        },
                        metadata={"schema": 2},
                    )
        snap_rec = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=t_mark_early.astimezone(UTC))
        f_rec = next(t for t in snap_rec["trades"] if t["native_id"] == p1["position_id"])
        self.assertEqual(f_rec["path"]["peak_option_price"], 10.5)
        self.assertEqual(f_rec["path"]["state_source"], "ARCHIVED_MARK_RECONSTRUCTED")

    def test_dtr03_unknown_partial_and_healthy_empty_totals(self):
        from trade_investigation import investigate_session_snapshot
        from trade_review_render import build_discord_pages

        cutoff = default_cutoff_for_session("2026-12-14")
        # 1) All 4 DBs healthy and 0 trades -> totals MUST be 0.0
        snap_empty = collect_session_snapshot(state_dir=self.state_dir, session_date_et="2026-12-14", cutoff_utc=cutoff)
        rep_empty = investigate_session_snapshot(snap_empty, state_dir=self.state_dir)
        self.assertEqual(rep_empty["status"], "OK")
        self.assertEqual(rep_empty["totals"]["ledger_net_usd"], 0.0)
        self.assertEqual(rep_empty["totals"]["fees_usd"], 0.0)
        self.assertEqual(rep_empty["totals"]["gross_usd"], 0.0)

        # 2) Mixed closed trades where 1 lacks net/fees -> complete totals MUST be None, known subtotals shown
        t0 = datetime(2026, 12, 14, 10, 0, tzinfo=ET)
        t1 = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-OK", "2026-12-14", "CLOSED", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0, 1.0, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 0.0, 96.0, "TP", 4.0),
            )
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-MISSING", "2026-12-14", "CLOSED", "PUT_CREDIT", "S2", "L2", 7000.0, 6995.0, 1.0, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), None, None, "TP", 4.0),
            )
            db.commit()
        rep_mix = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et="2026-12-14", cutoff_utc=cutoff),
            state_dir=self.state_dir,
        )
        self.assertEqual(rep_mix["status"], "PARTIAL")
        self.assertIsNone(rep_mix["totals"]["ledger_net_usd"])
        self.assertEqual(rep_mix["totals"]["known_ledger_net_usd"], 96.0)
        self.assertEqual(rep_mix["totals"]["coverage"]["net_known"], 1)
        self.assertEqual(rep_mix["totals"]["coverage"]["closed_total"], 2)

        # 3) Missing 1 DB + 1 known closed trade -> complete totals None, known net populated
        (self.state_dir / "shadow_book.sqlite3").unlink()
        (self.state_dir / "gex_buyer_book.sqlite3").unlink()
        (self.state_dir / "pulse_t3_book.sqlite3").unlink()
        (self.state_dir / "flow_book.sqlite3").unlink()
        # 4) All 4 DBs missing -> PARTIAL & NO $0.00 anywhere in totals or Discord title!
        rep_all_miss = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et="2026-12-14", cutoff_utc=cutoff),
            state_dir=self.state_dir,
        )
        self.assertEqual(rep_all_miss["status"], "PARTIAL")
        self.assertIsNone(rep_all_miss["totals"]["ledger_net_usd"])
        self.assertIsNone(rep_all_miss["totals"]["verified_net_usd"])
        self.assertIsNone(rep_all_miss["totals"]["fees_usd"])
        self.assertIsNone(rep_all_miss["totals"]["gross_usd"])
        pages = build_discord_pages(rep_all_miss, report_id="2026-12-14-r001")
        p1_title = pages[0]["payload"]["embeds"][0]["title"]
        self.assertIn("未知", p1_title)
        self.assertNotIn("$0.00", p1_title)
        self.assertIn("完整汇总未知", render_markdown(rep_all_miss))

    def test_dtr05_schedule_activation_early_close_dual_wakeup_and_catchup(self):
        # 1) Monday 2026-12-14 13:20 ET WITHOUT enabled_since -> BEFORE_CUTOFF (NEVER Friday 2026-12-11!)
        mon_mid = datetime(2026, 12, 14, 13, 20, tzinfo=ET)
        res_no_en = resolve_scheduled_session(mon_mid, enabled_since=None)
        self.assertEqual(res_no_en["status"], "BEFORE_CUTOFF")
        self.assertEqual(res_no_en["session_date_et"], "2026-12-14")

        # 2) Early-close 2026-12-24 dual wakeup (13:20 ET sends once, 16:20 ET returns ALREADY_SENT)
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        calls: list[str] = []

        class _OkResp:
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def read(self): return b'{"id": "x"}'

        def opener_ok(req, timeout=20):
            calls.append(req.full_url)
            return _OkResp()

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            r_x1 = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-24",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_s",
                runs_db=self.root / "runs_s.sqlite3",
                discord_db=self.root / "disc_s.sqlite3",
                lock_path=self.state_dir / "lock_s",
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 24, 13, 20, tzinfo=ET),
            )
            self.assertEqual(r_x1["delivery"]["status"], "SENT")
            cnt_x1 = len(calls)

            r_x2 = execute_daily_review(
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_s",
                runs_db=self.root / "runs_s.sqlite3",
                discord_db=self.root / "disc_s.sqlite3",
                lock_path=self.state_dir / "lock_s",
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 24, 16, 20, tzinfo=ET),
            )
            self.assertEqual(r_x2["delivery"]["status"], "ALREADY_SENT")
            self.assertEqual(len(calls), cnt_x1)

            # 3) Delayed wakeup: Tuesday 10:00 ET catches up uncompleted Monday (>= enabled_since), never pre-activation Friday
            r_mon = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-14",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_c",
                runs_db=self.root / "runs_c.sqlite3",
                discord_db=self.root / "disc_c.sqlite3",
                lock_path=self.state_dir / "lock_c",
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 15, 10, 0, tzinfo=ET),
            )
            self.assertEqual(r_mon["session_date_et"], "2026-12-14")
            self.assertEqual(r_mon["delivery"]["status"], "SENT")
            # Next tick before Tuesday close does NOT catch up Friday 2026-12-11!
            r_tue_before = execute_daily_review(
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_c",
                runs_db=self.root / "runs_c.sqlite3",
                discord_db=self.root / "disc_c.sqlite3",
                lock_path=self.state_dir / "lock_c",
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 15, 10, 5, tzinfo=ET),
            )
            self.assertEqual(r_tue_before["status"], "BEFORE_CUTOFF")
            self.assertEqual(r_tue_before["session_date_et"], "2026-12-15")

    def test_dtr08_gex_quantity_conservation_and_batch_conflicts(self):
        from trade_investigation import investigate_session_snapshot
        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 10, 0, tzinfo=ET)
        t_close = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        with closing(sqlite3.connect(self.state_dir / "gex_buyer_book.sqlite3")) as db:
            # 1) Codex exact probe: CLOSED, initial=2, remaining=1, entry=1, exit=2, fee=0.16, pnl=199.84
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, structure_type, score,
                    expiration, is_0dte, strike_usd, contract_symbol, parity_symbol,
                    initial_qty, remaining_qty, entry_spot, entry_option_price, initial_stop_loss_spot,
                    stop_loss_spot, target_spot, opened_at, open_quote_at,
                    closed_at, close_quote_at, exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("GEX-REM1", sess, "CLOSED", "NVDA", "BULL", "C", "SPRING", 70.0, sess, 1, 100.0,
                 "NVDA261214C00100000", "NVDA261214P00100000", 2, 1, 100.0, 1.0, 98.0, 99.0, 102.0,
                 t_open.isoformat(), t_open.isoformat(), t_close.isoformat(), t_close.isoformat(), 2.0, 199.84, 0.16, "TARGET"),
            )
            # 2) Same price multi-batch scale-out with contradictory remaining_qty in event (initial=4, remaining=0, sold=2 but event says remaining=1!)
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, structure_type, score,
                    expiration, is_0dte, strike_usd, contract_symbol, parity_symbol,
                    initial_qty, remaining_qty, entry_spot, entry_option_price, initial_stop_loss_spot,
                    stop_loss_spot, target_spot, opened_at, open_quote_at, partial_harvested,
                    closed_at, close_quote_at, exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("GEX-BATCH-CONFLICT", sess, "CLOSED", "AAPL", "BULL", "C", "SPRING", 70.0, sess, 1, 200.0,
                 "AAPL261214C00200000", "AAPL261214P00200000", 4, 0, 200.0, 2.0, 198.0, 199.0, 202.0,
                 t_open.isoformat(), t_open.isoformat(), 1, t_close.isoformat(), t_close.isoformat(), 3.0, 399.68, 0.32, "TARGET"),
            )
            db.commit()
        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            arch.record_decision_audit(
                audit_id="gex_conflict:test",
                engine="gex_buyer",
                session_date_et=sess,
                ticker="MULTI",
                decided_at_utc=(t_open + timedelta(minutes=10)).astimezone(UTC).isoformat(),
                status="MARK_1M",
                payload={"shadow_events": [{"status": "SHADOW_SCALE_OUT", "simulation_id": "GEX-BATCH-CONFLICT", "sold_qty": 2, "remaining_qty": 1, "exit_price": 3.0, "realized_pnl_usd": 199.84, "reason": "SCALE_OUT_50"}]},
            )
        rep = investigate_session_snapshot(
            collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess)),
            state_dir=self.state_dir,
        )
        t1 = next(t for t in rep["trades"] if t["native_id"] == "GEX-REM1")
        t2 = next(t for t in rep["trades"] if t["native_id"] == "GEX-BATCH-CONFLICT")
        self.assertEqual(t1["reconciliation"]["status"], "QUANTITY_CONFLICT")
        self.assertEqual(t2["reconciliation"]["status"], "QUANTITY_CONFLICT")
        self.assertIsNone(rep["totals"]["verified_net_usd"])
        self.assertEqual(rep["totals"]["reconciled_closed_count"], 0)
        self.assertEqual(rep["totals"]["unreconciled_closed_count"], 2)

    def test_dtr11_spx_structured_spot_and_anchored_cot_parsing(self):
        from trade_review_data import cot_spot_from_spx
        from trade_review_render import _render_trade_card_field

        sess = "2026-12-14"
        t0 = datetime(2026, 12, 14, 11, 45, tzinfo=ET)
        t1 = datetime(2026, 12, 14, 12, 54, tzinfo=ET)
        # Check helper directly across 3 cases
        v1, s1 = cot_spot_from_spx({"1_macro_sector": "SPX 0DTE 10:00-12:30 ET 窗口｜现货 7064.70（高波动/双向冲突门控放行）"})
        self.assertEqual((v1, s1), (7064.70, "DECISION_COT_CONTEXT"))
        v2, s2 = cot_spot_from_spx({"1_macro_sector": "窗口 2026 基准 7080｜spot: 7064.70"})
        self.assertEqual((v2, s2), (7064.70, "DECISION_COT_CONTEXT"))
        v3, s3 = cot_spot_from_spx({"1_macro_sector": "SPX 0DTE 7080 窗口"})
        self.assertIsNone(v3)
        self.assertIsNone(s3)

        # End-to-end card rendering check
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd, decision_cot_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-COT", sess, "CLOSED", "CALL_CREDIT", "SC", "LC", 7080.0, 7085.0, 1.3, 5.0, 7078.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 0.3, 96.0, "TP", 4.0,
                 json.dumps({"1_macro_sector": "SPX 0DTE 10:00-12:30 ET 窗口｜现货 7064.70（高波动/双向冲突门控放行）", "2_structure_trigger": "结构 D"})),
            )
            db.commit()
        snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess))
        t = snap["trades"][0]
        self.assertEqual(t["entry"]["spot"], 7064.70)
        self.assertEqual(t["entry"]["spot_source"], "DECISION_COT_CONTEXT")
        self.assertIsNone(t["entry"]["spot_at"])
        _title, body = _render_trade_card_field(t)
        self.assertIn("7064.70（决策上下文现货，时间未知）", body)

    def test_r2_01_invalid_and_reversed_closed_at_never_hides_loss(self):
        from trade_investigation import investigate_session_snapshot
        from trade_review_render import _render_trade_card_field, build_discord_pages, render_markdown

        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        scenarios = [
            ("VALID", datetime(2026, 12, 14, 12, 0, tzinfo=ET).isoformat(), True, "CLOSED", "RECONCILED", -104.0, "OK"),
            ("NAIVE", "2026-12-14T12:00:00", False, "INVALID_CLOSED_AT", "INVALID_CLOSED_AT", None, "PARTIAL"),
            ("UNPARSEABLE", "not-a-timestamp", False, "INVALID_CLOSED_AT", "INVALID_CLOSED_AT", None, "PARTIAL"),
            ("REVERSED", datetime(2026, 12, 14, 9, 0, tzinfo=ET).isoformat(), False, "INVALID_CLOSED_ORDER", "INVALID_CLOSED_ORDER", None, "PARTIAL"),
        ]
        for label, closed_raw, exp_closed_today, exp_status_as_of, exp_recon, exp_total, exp_status in scenarios:
            with self.subTest(case=label):
                db_path = self.state_dir / "shadow_book.sqlite3"
                with closing(sqlite3.connect(db_path)) as db:
                    db.execute("DELETE FROM positions")
                    db.execute(
                        """INSERT INTO positions (
                            id, session_date_et, status, side, short_symbol, long_symbol,
                            short_strike, long_strike, credit_points, width_points, invalidation_spot,
                            opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                            realized_pnl_usd, close_reason, fees_usd
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (f"SPX-{label}", sess, "CLOSED", "PUT_CREDIT", "SPXW_S", "SPXW_L", 7000.0, 6995.0,
                         1.0, 5.0, 7002.0, t_open.isoformat(), t_open.isoformat(), closed_raw, t_open.isoformat(),
                         2.0, -104.0, "SL", 4.0),
                    )
                    db.commit()
                snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess))
                rep = investigate_session_snapshot(snap, state_dir=self.state_dir)
                t = next(item for item in rep["trades"] if item["native_id"] == f"SPX-{label}")
                self.assertEqual(t["cohort_flags"]["closed_today"], exp_closed_today)
                self.assertEqual(t["status_as_of"], exp_status_as_of)
                self.assertEqual(t["reconciliation"]["status"], exp_recon)
                self.assertEqual(rep["status"], exp_status)
                self.assertEqual(rep["totals"]["ledger_net_usd"], exp_total)
                if not exp_closed_today:
                    self.assertEqual(t["reconciliation"]["ledger_net_usd"], -104.0)
                    self.assertIsNone(t["net_usd"])
                    self.assertEqual(rep["counts"]["anomalous_trades"], 1)
                    self.assertEqual(rep["totals"]["coverage"]["anomalous_trades"], 1)
                    self.assertTrue(any(u["trade_key"] == t["trade_key"] and u["status_as_of"] == exp_status_as_of for u in rep["unresolved"]))
                    self.assertEqual(rep["by_engine"]["spx_vertical"]["anomalous_count"], 1)
                    _title, body = _render_trade_card_field(t)
                    self.assertIn("-104.00", body.replace("−$", "-"))
                    md = render_markdown(rep)
                    self.assertIn("未结持仓与异常告警", md)
                    self.assertIn("时间/数据异常", md)
                    pages = build_discord_pages(rep, report_id="2026-12-14-r001", revision=1, intraday_preview=False)
                    chunks = []
                    for p in pages:
                        ev = p.get("event") or {}
                        chunks.append(str(ev.get("embed_title") or ""))
                        for f in (ev.get("fields") or []):
                            chunks.append(str(f.get("name") or ""))
                            chunks.append(str(f.get("value") or ""))
                        emb = (p.get("payload") or {}).get("embeds", [{}])[0]
                        chunks.append(str(emb.get("description") or ""))
                        for f in (emb.get("fields") or []):
                            chunks.append(str(f.get("name") or ""))
                            chunks.append(str(f.get("value") or ""))
                    flat_text = "\n".join(chunks)
                    self.assertNotIn("0 笔，$0.00", flat_text)
                    self.assertIn(f"SPX-{label}", flat_text)
                else:
                    self.assertEqual(rep["counts"]["closed_today"], 1)

    def test_r2_02_flow_open_reconstruction_rejects_pre_entry_future_missing_ask_and_broken_chain(self):
        from dataclasses import asdict
        from flow_paper import FlowBook
        from flow_strategy import FlowConfig, STRATEGY_VERSION, classify_gex_3d, execution_gate, normalize_flow_trade
        from tests.test_flow_engine import _sample_flow_row, _sample_heatmap

        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 10, 35, 0, tzinfo=ET)
        cutoff = datetime(2026, 12, 14, 10, 37, 0, tzinfo=ET)
        cfg = FlowConfig()
        hm = _sample_heatmap(t_open, spot=100.0, bucket_at=t_open - timedelta(minutes=10))
        gex = classify_gex_3d(hm, right="C", strike=105.0, expiration="2026-12-18", dte=4, now_et=t_open, cfg=cfg, expected_ticker="NVDA", session_date_et=sess)

        with closing(FlowBook(self.state_dir / "flow_book.sqlite3")) as book:
            a1 = normalize_flow_trade(_sample_flow_row(t_open, aggregate_id="agg-r202", contract_symbol="NVDA261218C00105000", avg_price_usd=10.0, premium_usd=250_000.0), t_open)
            g1 = execution_gate(a1, {"bid_usd": 9.9, "ask_usd": 10.0, "quoted_at": t_open.isoformat()}, t_open, cfg)
            p1 = book.open_position(ledger="MAIN", alert=a1, gate=g1, gex=gex, quantity=1, now_et=t_open)

        def write_obs(frames: list[tuple[datetime, datetime, dict[str, Any]]]) -> None:
            arch_dir = self.state_dir / "research"
            if arch_dir.exists():
                import shutil
                shutil.rmtree(arch_dir)
            with closing(ResearchArchive(arch_dir)) as arch:
                with closing(AsyncArchiveTap(arch)) as tap:
                    for idx, (ev_dt, rx_dt, payload) in enumerate(frames):
                        tap.tap_record(
                            record_key=f"flow_exit_observation:{p1['position_id']}:{idx}",
                            dataset="flow_exit_observation",
                            session_date_et=sess,
                            ticker=p1["contract_symbol"],
                            event_at_utc=ev_dt.astimezone(UTC).isoformat(),
                            received_at_utc=rx_dt.astimezone(UTC).isoformat(),
                            payload=payload,
                            metadata={"schema": 2},
                        )

        base_payload = lambda prev_q, bid, ask=10.6: {
            "position_id": p1["position_id"],
            "contract_symbol": p1["contract_symbol"],
            "previous_quote_at": prev_q,
            "bid": bid,
            "ask": ask,
            "baseline_reason": "HOLD",
            "config": asdict(cfg),
            "strategy": STRATEGY_VERSION,
        }

        t1 = t_open + timedelta(seconds=30)
        t2 = t_open + timedelta(seconds=60)
        # 1) Pre-entry event_at (< opened_at) -> rejected -> remains UNVERIFIED_OPEN_MUTABLE / AS_OF_UNKNOWN
        write_obs([(t_open - timedelta(seconds=10), t1, base_payload(None, 10.8, 10.9))])
        snap1 = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff.astimezone(UTC))
        self.assertEqual(snap1["trades"][0]["path"]["state_source"], "UNVERIFIED_OPEN_MUTABLE")
        self.assertEqual(snap1["trades"][0]["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")
        self.assertIsNone(snap1["trades"][0]["path"]["peak_option_price"])

        # 2) Future quote (event_at > received_at) -> rejected
        write_obs([(t2 + timedelta(seconds=5), t2, base_payload(None, 10.9, 11.0))])
        snap2 = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff.astimezone(UTC))
        self.assertEqual(snap2["trades"][0]["path"]["state_source"], "UNVERIFIED_OPEN_MUTABLE")
        self.assertEqual(snap2["trades"][0]["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")

        # 3) Missing ask (None) -> rejected without substituting bid for ask
        write_obs([(t1, t1, base_payload(None, 10.9, None))])
        snap3 = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff.astimezone(UTC))
        self.assertEqual(snap3["trades"][0]["path"]["state_source"], "UNVERIFIED_OPEN_MUTABLE")
        self.assertEqual(snap3["trades"][0]["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")

        # 4) Broken previous_quote_at chain at frame 2 -> entire chain aborted
        write_obs([
            (t1, t1, base_payload(None, 10.5, 10.6)),
            (t2, t2, base_payload("2026-12-14T10:35:15-05:00", 11.2, 11.3)),
        ])
        snap4 = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff.astimezone(UTC))
        self.assertEqual(snap4["trades"][0]["path"]["state_source"], "UNVERIFIED_OPEN_MUTABLE")
        self.assertEqual(snap4["trades"][0]["path"]["trailing_stop_display"], "AS_OF_UNKNOWN")
        self.assertIsNone(snap4["trades"][0]["path"]["peak_option_price"])

        # 5) Valid causal 2-frame chain <= cutoff -> reconstructs exact causal peak 11.2
        write_obs([
            (t1, t1, base_payload(None, 10.5, 10.6)),
            (t2, t2, base_payload(t1.isoformat(), 11.2, 11.3)),
        ])
        snap5 = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=cutoff.astimezone(UTC))
        self.assertEqual(snap5["trades"][0]["path"]["state_source"], "ARCHIVED_MARK_RECONSTRUCTED")
        self.assertEqual(snap5["trades"][0]["path"]["peak_option_price"], 11.2)

    def test_r2_06_invalid_opened_at_does_not_crash_and_scopes_by_day(self):
        from trade_investigation import investigate_session_snapshot
        from trade_review_render import _render_trade_card_field, build_discord_pages, render_markdown

        sess = "2026-12-14"
        with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
            # Target-day broken opened_at (session_date_et matches)
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-BAD-OPEN-TODAY", sess, "OPEN", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0,
                 1.0, 5.0, 7002.0, "not-a-date", "not-a-date", None, None, None, -55.0, None, 2.0),
            )
            # Prior-day broken opened_at -> MUST NOT pollute 2026-12-14
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-BAD-OPEN-YESTERDAY", "2026-12-11", "OPEN", "PUT_CREDIT", "S2", "L2", 7000.0, 6995.0,
                 1.0, 5.0, 7002.0, "2026-12-11T10:00:00", "2026-12-11T10:00:00", None, None, None, -99.0, None, 2.0),
            )
            # Unattributable broken opened_at (both opened_at and session_date_et invalid)
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at, debit_points,
                    realized_pnl_usd, close_reason, fees_usd
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("SPX-UNATTRIBUTABLE", "bad-session", "OPEN", "PUT_CREDIT", "S3", "L3", 7000.0, 6995.0,
                 1.0, 5.0, 7002.0, "bad-open", "bad-open", None, None, None, -77.0, None, 2.0),
            )
            db.commit()

        snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess))
        rep = investigate_session_snapshot(snap, state_dir=self.state_dir)
        native_ids = [t["native_id"] for t in rep["trades"]]
        self.assertIn("SPX-BAD-OPEN-TODAY", native_ids)
        self.assertNotIn("SPX-BAD-OPEN-YESTERDAY", native_ids)
        self.assertNotIn("SPX-UNATTRIBUTABLE", native_ids)
        self.assertTrue(any("SPX-UNATTRIBUTABLE" in w for w in snap["warnings"]))
        t = next(item for item in rep["trades"] if item["native_id"] == "SPX-BAD-OPEN-TODAY")
        self.assertEqual(t["status_as_of"], "INVALID_OPENED_AT")
        self.assertEqual(t["reconciliation"]["status"], "INVALID_OPENED_AT")
        self.assertIsNone(rep["totals"]["ledger_net_usd"])
        self.assertEqual(rep["status"], "PARTIAL")
        _title, body = _render_trade_card_field(t)
        self.assertIn("SPX-BAD-OPEN-TODAY", _title)
        self.assertIn("-55.00", body.replace("−$", "-"))
        md = render_markdown(rep)
        pages = build_discord_pages(rep, report_id="2026-12-14-r001", revision=1, intraday_preview=False)
        self.assertGreater(len(pages), 0)
        self.assertIn("SPX-BAD-OPEN-TODAY", md)

    def test_r2_07_gex_non_numeric_quantities_return_quantity_conflict(self):
        from trade_investigation import investigate_session_snapshot

        sess = "2026-12-14"
        t_open = datetime(2026, 12, 14, 10, 0, tzinfo=ET)
        t_close = datetime(2026, 12, 14, 12, 0, tzinfo=ET)
        with closing(sqlite3.connect(self.state_dir / "gex_buyer_book.sqlite3")) as db:
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, structure_type, score,
                    expiration, is_0dte, strike_usd, contract_symbol, parity_symbol, initial_qty, remaining_qty,
                    entry_spot, entry_option_price, initial_stop_loss_spot, stop_loss_spot, target_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at,
                    exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("GEX-BAD-INIT", sess, "CLOSED", "NVDA", "BULL", "C", "SPRING", 70.0, sess, 1, 120.0,
                 "NVDA261214C00120000", "NVDA261214P00120000", "N/A", 0, 120.0, 2.0, 118.0, 117.0, 124.0,
                 t_open.isoformat(), t_open.isoformat(), t_close.isoformat(), t_close.isoformat(), 1.5, -50.16, 0.16, "SL"),
            )
            db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right, structure_type, score,
                    expiration, is_0dte, strike_usd, contract_symbol, parity_symbol, initial_qty, remaining_qty,
                    entry_spot, entry_option_price, initial_stop_loss_spot, stop_loss_spot, target_spot,
                    opened_at, open_quote_at, closed_at, close_quote_at,
                    exit_option_price, realized_pnl_usd, fees_usd, close_reason
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("GEX-FRAC-EVENT", sess, "CLOSED", "AAPL", "BULL", "C", "SPRING", 70.0, sess, 1, 200.0,
                 "AAPL261214C00200000", "AAPL261214P00200000", 2, 0, 200.0, 2.0, 198.0, 197.0, 204.0,
                 t_open.isoformat(), t_open.isoformat(), t_close.isoformat(), t_close.isoformat(), 1.5, -100.32, 0.32, "SL"),
            )
            db.commit()
        with closing(ResearchArchive(self.state_dir / "research")) as arch:
            arch.record_decision_audit(
                audit_id="gex_r2_07:bad_qty",
                engine="gex_buyer",
                session_date_et=sess,
                ticker="MULTI",
                decided_at_utc=(t_open + timedelta(minutes=10)).astimezone(UTC).isoformat(),
                status="MARK_1M",
                payload={"shadow_events": [{"status": "SHADOW_SCALE_OUT", "simulation_id": "GEX-FRAC-EVENT", "sold_qty": 1.5, "remaining_qty": 0.5, "exit_price": 2.0, "realized_pnl_usd": 0.0, "reason": "SCALE_OUT_50"}]},
            )

        snap = collect_session_snapshot(state_dir=self.state_dir, session_date_et=sess, cutoff_utc=default_cutoff_for_session(sess))
        rep = investigate_session_snapshot(snap, state_dir=self.state_dir)
        by_id = {t["native_id"]: t for t in rep["trades"]}
        self.assertEqual(by_id["GEX-BAD-INIT"]["reconciliation"]["status"], "QUANTITY_CONFLICT")
        self.assertEqual(by_id["GEX-FRAC-EVENT"]["reconciliation"]["status"], "QUANTITY_CONFLICT")
        self.assertIsNone(rep["totals"]["verified_net_usd"])
        self.assertEqual(rep["totals"]["reconciled_closed_count"], 0)


if __name__ == "__main__":
    unittest.main()
