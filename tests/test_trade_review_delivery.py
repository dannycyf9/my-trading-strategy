"""Unit tests for strict Discord routing, UTF-16 budget paging, idempotent state machine & recovery."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

import discord_notifier as dn
from daily_trade_review import ReviewRunStore, execute_daily_review
from tests.test_daily_trade_review import _create_empty_books
from trade_review_render import MAX_EMBED_UTF16, MAX_FIELD_UTF16, MAX_PAGE_FIELDS

ET = ZoneInfo("America/New_York")


class FakeResp:
    def __init__(self, body_obj: dict):
        self._raw = json.dumps(body_obj).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self._raw


class TradeReviewDeliveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state_dir = self.root / "state"
        self.state_dir.mkdir()
        _create_empty_books(self.state_dir)

    def test_strict_webhook_never_falls_back_to_spx(self):
        spx_only = {"DISCORD_SPX_WEBHOOK_URL": "https://discord.com/api/webhooks/111111/fake_spx_hook_token_12345"}
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", spx_only, clear=True):
            with self.assertRaisesRegex(dn.DeliveryError, "DISCORD_REPORT_WEBHOOK_URL"):
                dn.deliver_strict(
                    {"event_type": "report", "signal_id": "sig-1", "session_date_et": "2026-12-14", "reason": "test"},
                    channel="report",
                    db_path=str(self.root / "discord.sqlite3"),
                )

    def test_26_trades_with_emoji_and_long_chinese_stay_within_utf16_budget(self):
        # Populate 26 losing Flow trades -> tests chunking, astral emoji UTF-16 counting & multi-page packing
        t0 = datetime(2026, 12, 14, 10, 0, tzinfo=ET)
        t1 = datetime(2026, 12, 14, 11, 0, tzinfo=ET)
        with closing(sqlite3.connect(self.state_dir / "flow_book.sqlite3")) as db:
            for i in range(26):
                tk = f"TK{i:02d}"
                db.execute(
                    """INSERT INTO positions (
                        position_id, ledger, status, session_date_et, aggregate_id, ticker, contract_symbol,
                        expiration, right, strike_usd, dte_at_open, flow_side, flow_premium_usd, flow_avg_price_usd,
                        quantity, entry_ask_usd, entry_bid_usd, peak_bid_usd, opened_at, open_quote_at,
                        entry_fee_usd, exit_fee_usd, closed_at, close_quote_at, exit_bid_usd, exit_reason,
                        net_pnl_usd, gex_label, anchor_permission, strategy_version, session_entry_seq, ict_enabled
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        f"FLOW-{i:03d}", "MAIN", "CLOSED", "2026-12-14", f"agg-{i}", tk, f"{tk}261218C00100000",
                        "2026-12-18", "C", 100.0, 4, "AA", 250_000.0, 5.0, 1, 5.0, 4.9, 5.05,
                        t0.isoformat(), t0.isoformat(), 0.65, 0.65, t1.isoformat(), t1.isoformat(),
                        4.50, "HARD_STOP_20PCT", -51.30, "GEX 无序🚀超长描述" + "测试" * 40, "可执行",
                        "flow-gex-ict-1.2", i + 1, 0,
                    ),
                )
            db.commit()

        res = execute_daily_review(
            session_date_et="2026-12-14",
            as_of="2026-12-14T16:20:00-05:00",
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            lock_path=self.state_dir / "lock",
        )
        pages = res["pages"]
        self.assertGreaterEqual(len(pages), 4)
        for p in pages:
            self.assertLessEqual(p["fields_count"], MAX_PAGE_FIELDS)
            self.assertLessEqual(p["utf16_total"], MAX_EMBED_UTF16)
            dn.validate_embed_budget(p["payload"], max_fields=MAX_PAGE_FIELDS, max_field_value=MAX_FIELD_UTF16, max_embed_total=MAX_EMBED_UTF16)
            for f in p["payload"]["embeds"][0]["fields"]:
                self.assertFalse(f["inline"])
                self.assertLessEqual(dn.utf16_len(f["value"]), MAX_FIELD_UTF16)

    def test_delivery_429_uncertain_halt_and_resume_guards(self):
        # Create 2 closed trades -> multiple pages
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
                ("SPX-L1", "2026-12-14", "CLOSED", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0, 1.0, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 2.25, -129.0, "LOSS_LIMIT", 4.0),
            )
            db.commit()

        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        calls = []

        # Scenario: p1 succeeds, p2 returns 429 (Retry-After=2s) -> retry succeeds, then p3 returns timeout -> UNCERTAIN!
        def opener_seq(req, timeout=20):
            calls.append(json.loads(req.data.decode("utf-8"))["embeds"][0]["title"])
            n = len(calls)
            if n == 1:
                return FakeResp({"id": "msg-p1"})
            if n == 2:
                raise HTTPError(req.full_url, 429, "Too Many", {"Retry-After": "1"}, io.BytesIO(b'{"code": 0}'))
            if n == 3:
                return FakeResp({"id": "msg-p2"})
            raise TimeoutError("simulated socket hang on p3")

        sleeps = []
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            res = execute_daily_review(
                session_date_et="2026-12-14",
                as_of="2026-12-14T16:20:00-05:00",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out",
                runs_db=self.root / "runs.sqlite3",
                discord_db=self.root / "discord.sqlite3",
                lock_path=self.state_dir / "lock",
                opener=opener_seq,
                sleep_fn=lambda s: sleeps.append(s),
            )
        self.assertEqual(sleeps, [1.0])
        self.assertEqual(res["delivery"]["status"], "HALTED_UNCERTAIN")
        self.assertEqual(res["delivery"]["halted_at_page"], 3)

        # Resume WITHOUT --send must only preview remaining pages (0 network calls!)
        res_preview = execute_daily_review(
            session_date_et="2026-12-14",
            resume=True,
            send=False,
            state_dir=self.state_dir,
            out_dir=self.root / "out",
            runs_db=self.root / "runs.sqlite3",
            discord_db=self.root / "discord.sqlite3",
            lock_path=self.state_dir / "lock",
        )
        self.assertEqual(res_preview["status"], "RESUME_PREVIEW_ONLY")
        self.assertIn(3, res_preview["remaining_pages"])

        # Resume WITH --send must REFUSE blind retry of UNCERTAIN p3!
        calls_before = len(calls)
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            res_resume_send = execute_daily_review(
                session_date_et="2026-12-14",
                resume=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out",
                runs_db=self.root / "runs.sqlite3",
                discord_db=self.root / "discord.sqlite3",
                lock_path=self.state_dir / "lock",
                opener=opener_seq,
                clock_utc=lambda: datetime(2026, 12, 14, 16, 30, tzinfo=ET),
            )
        self.assertEqual(res_resume_send["delivery"]["status"], "HALTED_UNCERTAIN")
        self.assertEqual(len(calls), calls_before)

    def _insert_spx_trade(self, tid: str = "SPX-T1", pnl: float = 96.0) -> None:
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
                (tid, "2026-12-14", "CLOSED", "PUT_CREDIT", "S1", "L1", 7000.0, 6995.0, 1.0, 5.0, 7002.0,
                 t0.isoformat(), t0.isoformat(), t1.isoformat(), t1.isoformat(), 0.0 if pnl == 96.0 else 0.5,
                 pnl, "TP", 4.0),
            )
            db.commit()

    def test_dtr04_run_isolation_between_preview_official_and_revision(self):
        self._insert_spx_trade("SPX-1", 96.0)
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        calls: list[str] = []

        def opener_ok(req, timeout=20):
            calls.append(json.loads(req.data.decode("utf-8"))["embeds"][0]["title"])
            return FakeResp({"id": f"msg-{len(calls)}"})

        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            # Case A: Official r001 SENT -> intraday preview r002 -> scheduled send must NOT resend or generate r003
            r1 = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-14",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r1["revision"], 1)
            self.assertEqual(r1["delivery"]["status"], "SENT")
            calls_after_r1 = len(calls)

            r2_prev = execute_daily_review(
                session_date_et="2026-12-14",
                as_of="2026-12-14T11:30:00-05:00",
                send=False,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                clock_utc=eod_clk,
            )
            self.assertEqual(r2_prev["revision"], 2)
            self.assertTrue(r2_prev["intraday_preview"])

            r_sched_again = execute_daily_review(
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r_sched_again["delivery"]["status"], "ALREADY_SENT")
            self.assertEqual(r_sched_again["revision"], 1)
            self.assertEqual(len(calls), calls_after_r1)

            # Case C: Official r001 SENT -> revise preview draft r003 -> scheduled ignores draft; explicit --revision 3 sends!
            with closing(sqlite3.connect(self.state_dir / "shadow_book.sqlite3")) as db:
                db.execute("UPDATE positions SET debit_points=0.50, realized_pnl_usd=46.0 WHERE id='SPX-1'")
                db.commit()
            r3_draft = execute_daily_review(
                session_date_et="2026-12-14",
                revise=True,
                send=False,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                clock_utc=eod_clk,
            )
            self.assertEqual(r3_draft["revision"], 3)
            self.assertEqual(r3_draft["run_kind"], "revision")

            r_sched_ignores_draft = execute_daily_review(
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r_sched_ignores_draft["delivery"]["status"], "ALREADY_SENT")
            self.assertEqual(len(calls), calls_after_r1)

            r3_sent = execute_daily_review(
                session_date_et="2026-12-14",
                resume=True,
                target_revision=3,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_a",
                runs_db=self.root / "runs_a.sqlite3",
                discord_db=self.root / "discord_a.sqlite3",
                lock_path=self.state_dir / "lock_a",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r3_sent["revision"], 3)
            self.assertEqual(r3_sent["delivery"]["status"], "SENT")
            self.assertGreater(len(calls), calls_after_r1)

            # Case B: Missing DB PARTIAL preview r001 -> restore DBs -> scheduled sends newly frozen healthy r002
            tmp_hide = self.state_dir / "pulse_t3_book.sqlite3.bak"
            (self.state_dir / "pulse_t3_book.sqlite3").rename(tmp_hide)
            calls_b_before = len(calls)
            r_b1 = execute_daily_review(
                session_date_et="2026-12-14",
                send=False,
                state_dir=self.state_dir,
                out_dir=self.root / "out_b",
                runs_db=self.root / "runs_b.sqlite3",
                discord_db=self.root / "discord_b.sqlite3",
                lock_path=self.state_dir / "lock_b",
                clock_utc=eod_clk,
            )
            self.assertEqual(r_b1["status"], "PARTIAL")
            tmp_hide.rename(self.state_dir / "pulse_t3_book.sqlite3")
            r_b2 = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-14",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_b",
                runs_db=self.root / "runs_b.sqlite3",
                discord_db=self.root / "discord_b.sqlite3",
                lock_path=self.state_dir / "lock_b",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r_b2["status"], "OK")
            self.assertEqual(r_b2["revision"], 2)
            self.assertEqual(r_b2["delivery"]["status"], "SENT")
            self.assertGreater(len(calls), calls_b_before)

    def test_dtr10_frozen_page_hash_tamper_missing_duplicate_and_bad_num(self):
        from daily_trade_review import TradeReviewError
        self._insert_spx_trade("SPX-TAMPER", 96.0)
        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}

        r1 = execute_daily_review(
            session_date_et="2026-12-14",
            send=False,
            state_dir=self.state_dir,
            out_dir=self.root / "out_t",
            runs_db=self.root / "runs_t.sqlite3",
            discord_db=self.root / "discord_t.sqlite3",
            lock_path=self.state_dir / "lock_t",
            clock_utc=eod_clk,
        )
        pages_file = Path(r1["out_dir"]) / "pages.json"
        orig_raw = pages_file.read_text(encoding="utf-8")
        orig_pages = json.loads(orig_raw)
        calls: list[str] = []

        def opener_spy(req, timeout=20):
            calls.append(req.full_url)
            return FakeResp({"id": "should-never-happen"})

        tamper_cases = []
        # 1) Mutate event.embed_title while preserving payload & payload_hash
        p_title = json.loads(orig_raw)
        p_title[0]["event"]["embed_title"] = "TAMPERED TITLE"
        tamper_cases.append(("tampered_event_title", p_title))
        # 2) Delete last page
        tamper_cases.append(("missing_page", orig_pages[:-1]))
        # 3) Duplicate first page
        tamper_cases.append(("duplicate_page", [orig_pages[0], *orig_pages[:-1]]))
        # 4) Corrupt page_num
        p_badnum = json.loads(orig_raw)
        p_badnum[0]["page_num"] = 99
        tamper_cases.append(("bad_page_num", p_badnum))

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            for label, mutated in tamper_cases:
                with self.subTest(case=label):
                    pages_file.write_text(json.dumps(mutated, ensure_ascii=False), encoding="utf-8")
                    with self.assertRaises(TradeReviewError):
                        execute_daily_review(
                            session_date_et="2026-12-14",
                            resume=True,
                            send=True,
                            state_dir=self.state_dir,
                            out_dir=self.root / "out_t",
                            runs_db=self.root / "runs_t.sqlite3",
                            discord_db=self.root / "discord_t.sqlite3",
                            lock_path=self.state_dir / "lock_t",
                            opener=opener_spy,
                            clock_utc=eod_clk,
                        )
                    self.assertEqual(len(calls), 0)
                    with closing(ReviewRunStore(self.root / "runs_t.sqlite3")) as st:
                        run_row = st.latest_run("2026-12-14")
                        db_pages = st.get_pages(int(run_row["run_id"]))
                        self.assertTrue(all(dp["status"] == "PENDING" and dp["attempts"] == 0 for dp in db_pages))

    def test_r2_03_revise_cannot_send_without_explicit_resume_revision(self):
        from daily_trade_review import ReviewRunStore, TradeReviewError, execute_daily_review, main

        self._insert_spx_trade("SPX-R203", 96.0)
        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        sent_titles: list[str] = []

        def opener_ok(req, timeout=20):
            body = json.loads(req.data.decode("utf-8"))
            sent_titles.append(body["embeds"][0]["title"])
            return FakeResp({"id": f"msg-{len(sent_titles)}"})

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            # 1) Send official batch cleanly
            r1 = execute_daily_review(
                session_date_et="2026-12-14",
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r203",
                runs_db=self.root / "runs_r203.sqlite3",
                discord_db=self.root / "discord_r203.sqlite3",
                lock_path=self.state_dir / "lock_r203",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(r1["delivery"]["status"], "SENT")
            sent_after_official = len(sent_titles)

            # 2) CLI --revise --send MUST fail immediately with SystemExit(2)
            with self.assertRaises(SystemExit) as cm:
                main(["--date", "2026-12-14", "--revise", "--send"])
            self.assertEqual(cm.exception.code, 2)

            # 3) Python execute_daily_review(revise=True, send=True) MUST also fail with 0 Discord sends
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    revise=True,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out_r203",
                    runs_db=self.root / "runs_r203.sqlite3",
                    discord_db=self.root / "discord_r203.sqlite3",
                    lock_path=self.state_dir / "lock_r203",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            self.assertEqual(len(sent_titles), sent_after_official)

            # 4) Backfill new trade and generate offline revision draft (revision=2)
            self._insert_spx_trade("SPX-R203-FIX", -104.0)
            rev = execute_daily_review(
                session_date_et="2026-12-14",
                revise=True,
                send=False,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r203",
                runs_db=self.root / "runs_r203.sqlite3",
                discord_db=self.root / "discord_r203.sqlite3",
                lock_path=self.state_dir / "lock_r203",
                clock_utc=eod_clk,
            )
            self.assertEqual(rev["revision"], 2)
            self.assertEqual(rev["run_kind"], "revision")
            self.assertEqual(rev["delivery"]["status"], "PREVIEW_ONLY")

            # 5) Plain resume --send without --revision N skips revision draft (stays on official r1 ALREADY_SENT)
            with closing(ReviewRunStore(self.root / "runs_r203.sqlite3")) as st:
                row2_row = st.latest_run("2026-12-14", revision=2)
            from daily_trade_review import _validate_run_for_send
            with self.assertRaises(TradeReviewError):
                _validate_run_for_send(row2_row, eod_clk(), explicit_revision=None)
            with self.assertRaises(TradeReviewError):
                _validate_run_for_send(row2_row, eod_clk(), explicit_revision=1)
            res_plain_resume = execute_daily_review(
                session_date_et="2026-12-14",
                resume=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r203",
                runs_db=self.root / "runs_r203.sqlite3",
                discord_db=self.root / "discord_r203.sqlite3",
                lock_path=self.state_dir / "lock_r203",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(res_plain_resume["revision"], 1)
            self.assertEqual(res_plain_resume["delivery"]["status"], "ALREADY_SENT")
            self.assertEqual(len(sent_titles), sent_after_official)
            with closing(ReviewRunStore(self.root / "runs_r203.sqlite3")) as st:
                self.assertEqual(st.latest_run("2026-12-14", revision=2)["delivery_status"], "PENDING")

            # 6) Explicit resume --revision 2 --send MUST deliver cleanly
            sent_rev = execute_daily_review(
                session_date_et="2026-12-14",
                resume=True,
                target_revision=2,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r203",
                runs_db=self.root / "runs_r203.sqlite3",
                discord_db=self.root / "discord_r203.sqlite3",
                lock_path=self.state_dir / "lock_r203",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(sent_rev["delivery"]["status"], "SENT")
            self.assertGreater(len(sent_titles), sent_after_official)
            with closing(ReviewRunStore(self.root / "runs_r203.sqlite3")) as st:
                row2 = st.latest_run("2026-12-14")
                self.assertEqual(int(row2["revision"]), 2)
                self.assertEqual(row2["delivery_status"], "SENT")

    def test_r2_04_unattempted_old_official_preview_cannot_preempt_or_duplicate(self):
        from daily_trade_review import ReviewRunStore, TradeReviewError, execute_daily_review

        eod_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        sent_bodies: list[dict] = []

        def opener_ok(req, timeout=20):
            body = json.loads(req.data.decode("utf-8"))
            sent_bodies.append(body)
            return FakeResp({"id": f"msg-{len(sent_bodies)}"})

        # 1) Empty post-close official preview r001
        r1 = execute_daily_review(
            session_date_et="2026-12-14",
            send=False,
            state_dir=self.state_dir,
            out_dir=self.root / "out_r204",
            runs_db=self.root / "runs_r204.sqlite3",
            discord_db=self.root / "discord_r204.sqlite3",
            lock_path=self.state_dir / "lock_r204",
            clock_utc=eod_clk,
        )
        self.assertEqual(r1["revision"], 1)
        self.assertEqual(r1["run_kind"], "official")

        # 2) Backfill loss trade -> stale preview r001 cannot be resumed with changed live data
        self._insert_spx_trade("SPX-BACKFILL", -104.0)
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    resume=True,
                    target_revision=1,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out_r204",
                    runs_db=self.root / "runs_r204.sqlite3",
                    discord_db=self.root / "discord_r204.sqlite3",
                    lock_path=self.state_dir / "lock_r204",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            self.assertEqual(len(sent_bodies), 0)

        # 3) Re-run scheduled preview -> freezes newer official r002
        r2 = execute_daily_review(
            session_date_et="2026-12-14",
            scheduled=True,
            send=False,
            state_dir=self.state_dir,
            out_dir=self.root / "out_r204",
            runs_db=self.root / "runs_r204.sqlite3",
            discord_db=self.root / "discord_r204.sqlite3",
            lock_path=self.state_dir / "lock_r204",
            clock_utc=eod_clk,
        )
        self.assertEqual(r2["revision"], 2)
        self.assertEqual(r2["run_kind"], "official")

        # 4) Superseded unattempted preview r001 MUST still be rejected on resume --revision 1 --send
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    resume=True,
                    target_revision=1,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out_r204",
                    runs_db=self.root / "runs_r204.sqlite3",
                    discord_db=self.root / "discord_r204.sqlite3",
                    lock_path=self.state_dir / "lock_r204",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            self.assertEqual(len(sent_bodies), 0)

            # 5) Scheduled --send sends official r002 cleanly, and a second run sees ALREADY_SENT
            s1 = execute_daily_review(
                session_date_et="2026-12-14",
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r204",
                runs_db=self.root / "runs_r204.sqlite3",
                discord_db=self.root / "discord_r204.sqlite3",
                lock_path=self.state_dir / "lock_r204",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(s1["revision"], 2)
            self.assertEqual(s1["delivery"]["status"], "SENT")
            count_after = len(sent_bodies)
            self.assertGreater(count_after, 0)

            s2 = execute_daily_review(
                session_date_et="2026-12-14",
                scheduled=True,
                send=True,
                state_dir=self.state_dir,
                out_dir=self.root / "out_r204",
                runs_db=self.root / "runs_r204.sqlite3",
                discord_db=self.root / "discord_r204.sqlite3",
                lock_path=self.state_dir / "lock_r204",
                opener=opener_ok,
                clock_utc=eod_clk,
            )
            self.assertEqual(s2["delivery"]["status"], "ALREADY_SENT")
            self.assertEqual(len(sent_bodies), count_after)
            with self.assertRaises(TradeReviewError):
                execute_daily_review(
                    session_date_et="2026-12-14",
                    resume=True,
                    target_revision=1,
                    send=True,
                    state_dir=self.state_dir,
                    out_dir=self.root / "out_r204",
                    runs_db=self.root / "runs_r204.sqlite3",
                    discord_db=self.root / "discord_r204.sqlite3",
                    lock_path=self.state_dir / "lock_r204",
                    opener=opener_ok,
                    clock_utc=eod_clk,
                )
            self.assertEqual(len(sent_bodies), count_after)
            with closing(ReviewRunStore(self.root / "runs_r204.sqlite3")) as st:
                row1 = st.latest_run("2026-12-14", revision=1)
                self.assertEqual(row1["delivery_status"], "PENDING")
                self.assertTrue(all(p["attempts"] == 0 for p in st.get_pages(int(row1["run_id"]))))

    def test_r2_05_halted_prior_day_never_blocks_today_or_backlog(self):
        from daily_trade_review import ReviewRunStore, execute_daily_review

        report_env = {"DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/999999/fake_report_token_12345"}
        sent_by_call: list[str] = []

        def opener_ok(req, timeout=20):
            body = json.loads(req.data.decode("utf-8"))
            sent_by_call.append(body["embeds"][0]["title"])
            return FakeResp({"id": f"msg-{len(sent_by_call)}"})

        runs_db = self.root / "runs_r205.sqlite3"
        discord_db = self.root / "discord_r205.sqlite3"
        out_dir = self.root / "out_r205"
        lock_path = self.state_dir / "lock_r205"

        # Case A: Friday 2026-12-11 is HALTED_UNCERTAIN; Monday 2026-12-14 must NOT retry Friday or get blocked!
        fri_clk = lambda: datetime(2026, 12, 11, 16, 25, tzinfo=ET)
        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            # Force HALTED_UNCERTAIN on 2026-12-11 via 500 timeout failure
            fri_calls = 0

            def opener_500(req, timeout=20):
                nonlocal fri_calls
                fri_calls += 1
                raise HTTPError(req.full_url, 500, "Server Error", hdrs=None, fp=None)

            self._insert_spx_trade("SPX-FRI", 96.0)
            fri_res = execute_daily_review(
                session_date_et="2026-12-11",
                send=True,
                state_dir=self.state_dir,
                out_dir=out_dir,
                runs_db=runs_db,
                discord_db=discord_db,
                lock_path=lock_path,
                opener=opener_500,
                clock_utc=fri_clk,
                sleep_fn=lambda _s: None,
            )
            self.assertEqual(fri_res["delivery"]["status"], "HALTED_UNCERTAIN")

            # Monday 13:20 ET scheduled check -> BEFORE_CUTOFF with 0 calls, surfacing blocked_prior_sessions
            mon_pre = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-11",
                send=True,
                state_dir=self.state_dir,
                out_dir=out_dir,
                runs_db=runs_db,
                discord_db=discord_db,
                lock_path=lock_path,
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 14, 13, 20, tzinfo=ET),
            )
            self.assertEqual(mon_pre["status"], "BEFORE_CUTOFF")
            self.assertIn("2026-12-11", mon_pre["blocked_prior_sessions"])
            self.assertEqual(len(sent_by_call), 0)

            # Monday 16:25 ET scheduled run -> sends Monday cleanly without touching halted Friday
            mon_post = execute_daily_review(
                scheduled=True,
                enabled_since="2026-12-11",
                send=True,
                state_dir=self.state_dir,
                out_dir=out_dir,
                runs_db=runs_db,
                discord_db=discord_db,
                lock_path=lock_path,
                opener=opener_ok,
                clock_utc=lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET),
            )
            self.assertEqual(mon_post["session_date_et"], "2026-12-14")
            self.assertEqual(mon_post["delivery"]["status"], "SENT")
            self.assertIn("2026-12-11", mon_post["blocked_prior_sessions"])
            with closing(ReviewRunStore(runs_db)) as st:
                self.assertEqual(st.latest_run("2026-12-11")["delivery_status"], "HALTED_UNCERTAIN")

        # Case B: Post-holiday/missed-days backlog (2026-12-10, 2026-12-11 retryable) -> Monday runs first, then Thu, then Fri
        runs_db2 = self.root / "runs_r205_b.sqlite3"
        discord_db2 = self.root / "discord_r205_b.sqlite3"
        out_dir2 = self.root / "out_r205_b"
        sent2: list[str] = []

        def opener_ok2(req, timeout=20):
            sent2.append("ok")
            return FakeResp({"id": f"b-{len(sent2)}"})

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", report_env, clear=True):
            mon_clk = lambda: datetime(2026, 12, 14, 16, 25, tzinfo=ET)
            r_mon = execute_daily_review(
                scheduled=True, enabled_since="2026-12-10", send=True,
                state_dir=self.state_dir, out_dir=out_dir2, runs_db=runs_db2, discord_db=discord_db2,
                lock_path=lock_path, opener=opener_ok2, clock_utc=mon_clk,
            )
            r_thu = execute_daily_review(
                scheduled=True, enabled_since="2026-12-10", send=True,
                state_dir=self.state_dir, out_dir=out_dir2, runs_db=runs_db2, discord_db=discord_db2,
                lock_path=lock_path, opener=opener_ok2, clock_utc=mon_clk,
            )
            r_fri = execute_daily_review(
                scheduled=True, enabled_since="2026-12-10", send=True,
                state_dir=self.state_dir, out_dir=out_dir2, runs_db=runs_db2, discord_db=discord_db2,
                lock_path=lock_path, opener=opener_ok2, clock_utc=mon_clk,
            )
            r_done = execute_daily_review(
                scheduled=True, enabled_since="2026-12-10", send=True,
                state_dir=self.state_dir, out_dir=out_dir2, runs_db=runs_db2, discord_db=discord_db2,
                lock_path=lock_path, opener=opener_ok2, clock_utc=mon_clk,
            )
            self.assertEqual(r_mon["session_date_et"], "2026-12-14")
            self.assertFalse(r_mon["is_catchup"])
            self.assertEqual(r_thu["session_date_et"], "2026-12-10")
            self.assertTrue(r_thu["is_catchup"])
            self.assertEqual(r_fri["session_date_et"], "2026-12-11")
            self.assertTrue(r_fri["is_catchup"])
            self.assertEqual(r_done["delivery"]["status"], "ALREADY_SENT")

    def test_deliver_after_deliver_strict_four_columns(self):
        import discord_notifier as dn

        db_path = self.root / "shared_discord.sqlite3"
        env = {
            "DISCORD_REPORT_WEBHOOK_URL": "https://discord.com/api/webhooks/111111/test_report_tok_1234567890",
            "DISCORD_OPS_WEBHOOK_URL": "https://discord.com/api/webhooks/222222/test_ops_tok_1234567890",
        }
        calls: list[str] = []

        def fake_open(req, timeout=20):
            calls.append(req.full_url)
            return FakeResp({"id": f"msg-{len(calls)}"})

        with patch("secrets_loader.DEFAULT_ENV_PATH", self.root / "missing.env"), \
             patch("secrets_loader.read_keychain", return_value=None), \
             patch.dict("os.environ", env, clear=True):
            strict_res = dn.deliver_strict(
                {
                    "event_type": "report",
                    "session_date_et": "2026-12-16",
                    "signal_id": "strict-1",
                    "reason": "strict report schema check",
                },
                db_path=str(db_path),
                opener=fake_open,
                channel="report",
            )
            self.assertEqual(strict_res["status"], "sent")
            legacy_res = dn.deliver(
                {
                    "event_type": "ops",
                    "session_date_et": "2026-12-16",
                    "signal_id": "ops-startup-1",
                    "reason": "monitor startup ops notification",
                },
                db_path=str(db_path),
                opener=fake_open,
                channel="ops",
            )
            self.assertEqual(legacy_res, "sent")


if __name__ == "__main__":
    unittest.main()
