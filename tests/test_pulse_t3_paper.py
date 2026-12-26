import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

from pulse_t3_paper import (
    PulseT3Book,
    PulseT3BookError,
    format_summary_text,
    select_atm_spxw_contract,
)
from spx_pulse_desk import PulseDeskService, make_http_handler

ET = ZoneInfo("America/New_York")


class PulseT3PaperTests(unittest.TestCase):
    def setUp(self):
        self.t_entry = datetime(2026, 12, 3, 10, 45, 5, tzinfo=ET)

    def _quote(self, bid: float, ask: float, at: datetime) -> dict:
        return {
            "contract_symbol": "SPXW261203C07380000",
            "bid_usd": bid,
            "ask_usd": ask,
            "quoted_at": at.isoformat(),
        }

    def _signal(self, t_et: datetime, *, direction: str = "BULL", tier: int = 3, price: float = 7381.2) -> dict:
        return {
            "time": int(t_et.timestamp()) - (int(t_et.timestamp()) % 60),
            "ts_ms": (int(t_et.timestamp()) - (int(t_et.timestamp()) % 60)) * 1000,
            "et_time": t_et.strftime("%H:%M"),
            "direction": direction,
            "tier": tier,
            "tags": ["▲买卖翻多", "★Put空竭", "⚡中继点火"],
            "price": price,
            "z_vwap": 0.42,
            "label": "▲买卖翻多 · ★Put空竭 · ⚡中继点火",
        }

    def test_select_atm_spxw_contract_rounding(self):
        self.assertEqual(
            select_atm_spxw_contract(7381.2, "2026-12-03", "BULL"),
            ("SPXW261203C07380000", 7380.0, "C"),
        )
        self.assertEqual(
            select_atm_spxw_contract(7383.8, "2026-12-03", "BEAR"),
            ("SPXW261203P07385000", 7385.0, "P"),
        )
        with self.assertRaises(PulseT3BookError):
            select_atm_spxw_contract(-1.0, "2026-12-03", "BULL")

    def test_open_from_signal_gates_and_immediate_reentry(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                sig_t2 = self._signal(self.t_entry, tier=2)
                with self.assertRaisesRegex(PulseT3BookError, "T3\\+"):
                    book.open_from_signal(sig_t2, self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                early = datetime(2026, 12, 3, 9, 35, tzinfo=ET)
                with self.assertRaisesRegex(PulseT3BookError, "09:40-15:20 ET"):
                    book.open_from_signal(self._signal(early), self._quote(10.0, 10.4, early), early, session_date_et="2026-12-03")

                late = datetime(2026, 12, 3, 15, 25, tzinfo=ET)
                with self.assertRaisesRegex(PulseT3BookError, "09:40-15:20 ET"):
                    book.open_from_signal(self._signal(late), self._quote(10.0, 10.4, late), late, session_date_et="2026-12-03")

                # Spread > 10% rejected
                with self.assertRaisesRegex(PulseT3BookError, "cap"):
                    book.open_from_signal(self._signal(self.t_entry), self._quote(8.0, 9.5, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                # Valid T3+ opens 1 contract at ask
                opened = book.open_from_signal(self._signal(self.t_entry), self._quote(10.0, 10.5, self.t_entry), self.t_entry, session_date_et="2026-12-03")
                self.assertEqual(opened["status"], "SHADOW_OPEN")
                self.assertEqual(opened["quantity"], 1)
                self.assertEqual(opened["entry_price"], 10.5)
                self.assertEqual(opened["contract_symbol"], "SPXW261203C07380000")

                # Second concurrent position blocked
                t2 = self.t_entry + timedelta(minutes=2)
                with self.assertRaisesRegex(PulseT3BookError, "max concurrent"):
                    book.open_from_signal(self._signal(t2, direction="BEAR"), self._quote(10.0, 10.4, t2), t2, session_date_et="2026-12-03")

                # Close via -22% stop loss (2 consecutive ticks) -> immediate re-entry allowed
                t3 = self.t_entry + timedelta(minutes=3)
                hold_stop = book.mark_open_position(self._quote(7.8, 8.2, t3), 7376.0, t3)
                self.assertEqual(hold_stop["status"], "SHADOW_HOLD")
                self.assertEqual(hold_stop["stop_confirm_hits"], 1)
                t3b = self.t_entry + timedelta(minutes=4)
                closed = book.mark_open_position(self._quote(7.8, 8.2, t3b), 7376.0, t3b)
                self.assertEqual(closed["status"], "SHADOW_CLOSE")
                self.assertEqual(closed["reason"], "INITIAL_STOP_LOSS")
                self.assertEqual(closed["realized_pnl_usd"], round((7.8 - 10.5) * 100.0 - 2.0, 2))

                t4 = t3b + timedelta(minutes=16)
                reopened = book.open_from_signal(
                    self._signal(t4, direction="BEAR", tier=4, price=7374.0),
                    {"contract_symbol": "SPXW261203P07375000", "bid_usd": 11.0, "ask_usd": 11.4, "quoted_at": t4.isoformat()},
                    t4,
                    session_date_et="2026-12-03",
                )
                self.assertEqual(reopened["status"], "SHADOW_OPEN")
                self.assertEqual(reopened["direction"], "BEAR")
            finally:
                book.close()

    def test_gex_0dte_exit_mechanics_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                # 1) Trailing ratchet exit: open at $10.00 -> peak $13.00 (+30%) -> immediate 1-tick close at $11.50 (+15%)
                t0 = datetime(2026, 12, 3, 10, 0, tzinfo=ET)
                book.open_from_signal(self._signal(t0, tier=3), self._quote(9.6, 10.0, t0), t0, session_date_et="2026-12-03")
                t1 = t0 + timedelta(minutes=3)
                hold = book.mark_open_position(self._quote(13.0, 13.4, t1), 7390.0, t1)
                self.assertEqual(hold["status"], "SHADOW_HOLD")
                self.assertEqual(hold["peak_roi_pct"], 30.0)
                t2 = t0 + timedelta(minutes=5)
                trail_close = book.mark_open_position(self._quote(11.5, 11.9, t2), 7385.0, t2)
                self.assertEqual(trail_close["status"], "SHADOW_CLOSE")
                self.assertEqual(trail_close["reason"], "TRAILING_STOP")
                self.assertEqual(trail_close["realized_pnl_usd"], 148.0)

                # 2) +150% HARD_TP_CAP
                t3 = datetime(2026, 12, 3, 11, 0, tzinfo=ET)
                book.open_from_signal(self._signal(t3, tier=4), self._quote(9.6, 10.0, t3), t3, session_date_et="2026-12-03")
                t4 = t3 + timedelta(minutes=4)
                tp_close = book.mark_open_position(self._quote(25.0, 25.5, t4), 7415.0, t4)
                self.assertEqual(tp_close["reason"], "HARD_TP_CAP")

                # 3) 25m stagnation truncation + stale quote guard
                t5 = datetime(2026, 12, 3, 12, 0, tzinfo=ET)
                book.open_from_signal(self._signal(t5, tier=3), self._quote(9.6, 10.0, t5), t5, session_date_et="2026-12-03")
                t_stale = t5 + timedelta(minutes=10)
                urgent = book.mark_open_position(self._quote(9.8, 10.2, t5), 7380.0, t_stale)
                self.assertEqual(urgent["status"], "SHADOW_URGENT_REVIEW")
                self.assertIsNotNone(book.open_position())

                t_stag = t5 + timedelta(minutes=26)
                stag_hold = book.mark_open_position(self._quote(8.4, 8.8, t_stag), 7378.0, t_stag)
                self.assertEqual(stag_hold["status"], "SHADOW_HOLD")
                t_stag2 = t5 + timedelta(minutes=27)
                stag_close = book.mark_open_position(self._quote(8.4, 8.8, t_stag2), 7378.0, t_stag2)
                self.assertEqual(stag_close["reason"], "THETA_STAGNATION_TRUNCATE_25M")

                # 4) EOD 15:40 ET close (on next trading day to stay within MAX_DAILY_TRADES=3) and 12:40 ET on early close
                t6 = datetime(2026, 12, 4, 15, 10, tzinfo=ET)
                book.open_from_signal(
                    self._signal(t6, tier=3),
                    {"contract_symbol": "SPXW261204C07380000", "bid_usd": 9.6, "ask_usd": 10.0, "quoted_at": t6.isoformat()},
                    t6,
                    session_date_et="2026-12-04",
                )
                t_eod = datetime(2026, 12, 4, 15, 40, tzinfo=ET)
                eod_close = book.mark_open_position(
                    {"contract_symbol": "SPXW261204C07380000", "bid_usd": 10.2, "ask_usd": 10.5, "quoted_at": t_eod.isoformat()},
                    7382.0,
                    t_eod,
                )
                self.assertEqual(eod_close["reason"], "EOD_0DTE_CLOSE")

                early_day = datetime(2026, 12, 24, 12, 10, tzinfo=ET)
                book.open_from_signal(
                    self._signal(early_day, tier=3),
                    {"contract_symbol": "SPXW261224C07380000", "bid_usd": 9.6, "ask_usd": 10.0, "quoted_at": early_day.isoformat()},
                    early_day,
                    session_date_et="2026-12-24",
                )
                early_eod = datetime(2026, 12, 24, 12, 40, tzinfo=ET)
                early_close = book.mark_open_position(
                    {"contract_symbol": "SPXW261224C07380000", "bid_usd": 10.5, "ask_usd": 10.9, "quoted_at": early_eod.isoformat()},
                    7383.0,
                    early_eod,
                )
                self.assertEqual(early_close["reason"], "EOD_0DTE_CLOSE")

                s_day = book.summary("2026-12-03")
                self.assertEqual(s_day["closed_trades"], 3)
                self.assertEqual(s_day["wins"], 2)
                self.assertEqual(s_day["losses"], 1)
                self.assertEqual(s_day["win_rate_pct"], 66.67)
                self.assertEqual(s_day["by_tier"]["T3"]["trades"], 2)
                self.assertEqual(s_day["by_tier"]["T4"]["trades"], 1)
                txt = format_summary_text(s_day)
                self.assertIn("已平仓 3 笔", txt)
            finally:
                book.close()

    def test_pulse_desk_service_t3_end_to_end_and_http_summary(self):
        class FakeQuoteClient:
            def __init__(self) -> None:
                self.bids_by_call = [(10.0, 10.4), (7.6, 8.0)]
                self.idx = 0
                self.now_ref = datetime(2026, 12, 3, 10, 40, tzinfo=ET).astimezone(timezone.utc)

            def option_quotes(self, symbols: list[str]) -> dict:
                bid, ask = self.bids_by_call[min(self.idx, len(self.bids_by_call) - 1)]
                self.idx += 1
                return {
                    "_meta": {"stale": False},
                    "data": {
                        "quotes": [
                            {
                                "contract_symbol": symbols[0],
                                "bid_usd": bid,
                                "ask_usd": ask,
                                "quoted_at": self.now_ref.isoformat(),
                            }
                        ],
                        "unavailable": [],
                    },
                }

        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk.sqlite3",
                enable_discord=True,
                discord_min_tier=2,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3.sqlite3",
            )
            fake_client = FakeQuoteClient()
            svc.client = fake_client

            # Build 10 downtrend bars followed by strong BULL T3 reversal bar (flip + exhaust + ignition)
            base_et = datetime(2026, 12, 3, 10, 30, tzinfo=ET)
            base_sec = int(base_et.timestamp())
            bars = []
            orders = []
            for i in range(10):
                t = base_sec + i * 60
                px = 7400.0 - i * 2.0
                bars.append({"time": t, "open": px + 0.6, "high": px + 1.0, "low": px - 1.2, "close": px, "volume": 0.0})
                orders.append({"occurred_at": datetime.fromtimestamp(t, tz=timezone.utc).isoformat(), "right": "P", "side": "at_ask", "premium_usd": 500_000.0})

            try:
                with (
                    patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"),
                    patch("spx_pulse_desk.deliver_event", return_value="sent") as mock_deliver,
                ):
                    with svc._lock:
                        svc.session_date_et = "2026-12-03"
                        svc.bars_1m = list(bars)
                        svc.cached_flow_orders = list(orders)
                        svc.spot = bars[-1]["close"]
                    svc._seed_resonance_cursor()

                    # New bar 10 with large BULL flip + absorption + ignition -> T3+ BULL
                    t10 = base_sec + 10 * 60
                    svc.bars_1m.append({"time": t10, "open": 7380.0, "high": 7385.5, "low": 7376.0, "close": 7384.8, "volume": 0.0})
                    svc.cached_flow_orders.append({"occurred_at": datetime.fromtimestamp(t10 + 5, tz=timezone.utc).isoformat(), "right": "P", "side": "at_bid", "premium_usd": 450_000.0})
                    svc.cached_flow_orders.append({"occurred_at": datetime.fromtimestamp(t10 + 10, tz=timezone.utc).isoformat(), "right": "C", "side": "at_ask", "premium_usd": 900_000.0})
                    t_fire = datetime.fromtimestamp(t10 + 65, tz=timezone.utc)
                    svc.ingest_index_price("SPX", 7384.8, t_fire.isoformat(), now_utc=t_fire)
                    for k_s in (7375, 7380, 7385, 7390):
                        for r_s in ("C", "P"):
                            svc.ingest_option_quote({
                                "contract_symbol": f"SPXW261203{r_s}0{k_s}000",
                                "bid_usd": 10.0,
                                "ask_usd": 10.4,
                                "bid_size": 20,
                                "ask_size": 20,
                                "quoted_at": (t_fire - timedelta(seconds=2)).isoformat(),
                            })
                    fake_client.now_ref = t_fire
                    res1 = svc.step_5s_frame(t_fire)
                    self.assertEqual(len(res1["resonance_emitted"]), 1)
                    self.assertGreaterEqual(res1["resonance_emitted"][0]["tier"], 3)
                    self.assertIsNotNone(svc.t3_book.open_position())
                    # Signal card + shadow_open card both sent to pulse channel
                    self.assertEqual(mock_deliver.call_count, 2)
                    self.assertEqual(mock_deliver.call_args_list[1].args[0]["event_type"], "shadow_open")
                    self.assertEqual(mock_deliver.call_args_list[1].kwargs["channel"], "pulse")

                    # +60s & +120s marks hit -22% stop (2-tick confirmed) -> closes shadow position & delivers shadow_close
                    t_mark1 = t_fire + timedelta(seconds=60)
                    fake_client.now_ref = t_mark1
                    svc.step_5s_frame(t_mark1)
                    self.assertIsNotNone(svc.t3_book.open_position())

                    t_mark2 = t_fire + timedelta(seconds=120)
                    fake_client.now_ref = t_mark2
                    svc.step_5s_frame(t_mark2)
                    self.assertIsNone(svc.t3_book.open_position())
                    self.assertEqual(mock_deliver.call_count, 3)
                    self.assertEqual(mock_deliver.call_args_list[2].args[0]["event_type"], "shadow_close")
                    self.assertEqual(mock_deliver.call_args_list[2].kwargs["channel"], "pulse")

                    # HTTP GET /api/t3-shadow returns live summary (socket-free handler check)
                    cls = make_http_handler(svc)
                    h = object.__new__(cls)
                    h.path = "/api/t3-shadow"
                    h.request_version = "HTTP/1.1"
                    h.command = "GET"
                    h.wfile = io.BytesIO()
                    status_box = {"code": 0}
                    h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                    h.send_header = lambda k, v: None
                    h.end_headers = lambda: None
                    h.do_GET()
                    self.assertEqual(status_box["code"], 200)
                    st = json.loads(h.wfile.getvalue().decode("utf-8"))
                    self.assertTrue(st["enabled"])
                    self.assertEqual(st["today"]["closed_trades"], 1)
                    self.assertEqual(st["today"]["losses"], 1)

                    rep = svc.publish_t3_daily_report("2026-12-03")
                    self.assertEqual(rep, "sent")
                    self.assertEqual(mock_deliver.call_count, 4)
                    self.assertEqual(mock_deliver.call_args_list[3].args[0]["event_type"], "report")
                    self.assertEqual(mock_deliver.call_args_list[3].kwargs["channel"], "report")
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_q4_climax_lock_and_ny_lunch_chop_gates(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                sig_q4 = dict(self._signal(self.t_entry, tier=4), q4_climax_locked=True)
                with self.assertRaisesRegex(PulseT3BookError, "Q4 climax"):
                    book.open_from_signal(sig_q4, self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                t_lunch = datetime(2026, 12, 3, 12, 15, tzinfo=ET)
                sig_lunch_t3 = dict(self._signal(t_lunch, tier=3), ny_lunch_chop=True)
                with self.assertRaisesRegex(PulseT3BookError, "T4\\+"):
                    book.open_from_signal(sig_lunch_t3, self._quote(10.0, 10.4, t_lunch), t_lunch, session_date_et="2026-12-03")

                sig_lunch_t4 = dict(self._signal(t_lunch, tier=4), ny_lunch_chop=True)
                opened = book.open_from_signal(sig_lunch_t4, self._quote(10.0, 10.4, t_lunch), t_lunch, session_date_et="2026-12-03")
                self.assertEqual(opened["status"], "SHADOW_OPEN")
                self.assertEqual(opened["tier"], 4)
            finally:
                book.close()

    def test_pulse_desk_service_urgent_fault_routes_to_ops(self):
        class MissingQuoteClient:
            def option_quotes(self, symbols: list[str]) -> dict:
                return {"_meta": {"stale": False}, "data": {"quotes": [], "unavailable": symbols}}

        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk.sqlite3",
                enable_discord=True,
                discord_min_tier=2,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3.sqlite3",
            )
            svc.client = MissingQuoteClient()
            svc.spot = 7385.0
            try:
                svc.t3_book.open_from_signal(
                    self._signal(self.t_entry, tier=4),
                    self._quote(10.0, 10.4, self.t_entry),
                    self.t_entry,
                    session_date_et="2026-12-03",
                )
                with patch("spx_pulse_desk.deliver_event", return_value="sent") as mock_deliver:
                    ev = svc.maybe_mark_t3_shadow(self.t_entry + timedelta(minutes=2))
                self.assertIsNotNone(ev)
                self.assertEqual(ev["status"], "SHADOW_URGENT_REVIEW")
                mock_deliver.assert_called_once()
                self.assertEqual(mock_deliver.call_args.args[0]["event_type"], "fault")
                self.assertEqual(mock_deliver.call_args.kwargs["channel"], "ops")
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_vwap_band_and_max_ask_entry_gates(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                sig_chase = dict(self._signal(self.t_entry, tier=4), z_vwap=1.15)
                with self.assertRaisesRegex(PulseT3BookError, "z_vwap"):
                    book.open_from_signal(sig_chase, self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                sig_knife = dict(self._signal(self.t_entry, tier=4), z_vwap=-1.05)
                with self.assertRaisesRegex(PulseT3BookError, "z_vwap"):
                    book.open_from_signal(sig_knife, self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                sig_ok = dict(self._signal(self.t_entry, tier=4), z_vwap=0.95)
                with self.assertRaisesRegex(PulseT3BookError, "max risk cap"):
                    book.open_from_signal(sig_ok, self._quote(20.1, 20.5, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                opened = book.open_from_signal(sig_ok, self._quote(18.0, 18.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")
                self.assertEqual(opened["status"], "SHADOW_OPEN")
            finally:
                book.close()

    def test_ws_first_15s_mark_uses_zero_rest_and_falls_back_when_stale(self):
        class SpyQuoteClient:
            def __init__(self) -> None:
                self.calls = 0

            def option_quotes(self, symbols: list[str]) -> dict:
                self.calls += 1
                return {
                    "_meta": {"stale": False},
                    "data": {
                        "quotes": [{
                            "contract_symbol": symbols[0],
                            "bid_usd": 9.8,
                            "ask_usd": 10.2,
                            "quoted_at": (datetime(2026, 12, 3, 10, 46, tzinfo=ET)).isoformat(),
                        }],
                        "unavailable": [],
                    },
                }

        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3.sqlite3",
            )
            spy = SpyQuoteClient()
            svc.client = spy
            svc.session_date_et = "2026-12-03"
            svc.spot = 7385.0
            try:
                opened = svc.t3_book.open_from_signal(
                    self._signal(self.t_entry, tier=4),
                    self._quote(10.0, 10.4, self.t_entry),
                    self.t_entry,
                    session_date_et="2026-12-03",
                )
                sym = opened["contract_symbol"]
                t_ws = self.t_entry + timedelta(seconds=16)
                svc.ingest_option_quote({
                    "contract_symbol": sym,
                    "bid_usd": 10.8,
                    "ask_usd": 11.2,
                    "quoted_at": t_ws.isoformat(),
                })
                # Fresh WS quote -> 0 REST calls
                ev1 = svc.maybe_mark_t3_shadow(t_ws + timedelta(seconds=2))
                self.assertIsNotNone(ev1)
                self.assertEqual(ev1["status"], "SHADOW_HOLD")
                self.assertEqual(spy.calls, 0)

                # Within 15s throttle -> skipped (still 0 REST calls)
                self.assertIsNone(svc.maybe_mark_t3_shadow(t_ws + timedelta(seconds=10)))
                self.assertEqual(spy.calls, 0)

                # After 15s throttle when WS quote is stale (>25s old) -> falls back to REST
                t_stale_check = self.t_entry + timedelta(seconds=55)
                ev2 = svc.maybe_mark_t3_shadow(t_stale_check)
                self.assertIsNotNone(ev2)
                self.assertEqual(spy.calls, 1)
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_cot_loss_reflection_and_liq_red_card_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3.sqlite3")
            try:
                sig_liq = dict(self._signal(self.t_entry, tier=4), liq_withdrawal_shock=True)
                with self.assertRaisesRegex(PulseT3BookError, "Liq red card"):
                    book.open_from_signal(sig_liq, self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")

                opened = book.open_from_signal(self._signal(self.t_entry, tier=4), self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")
                self.assertIn("1_macro_sector", opened["decision_cot"])
                self.assertIn("4_invalidation_risk", opened["decision_cot"])

                # Trigger 2-tick INITIAL_STOP_LOSS -> generates loss_reflection
                t1 = self.t_entry + timedelta(minutes=2)
                book.mark_open_position(self._quote(7.5, 7.9, t1), 7370.0, t1)
                t2 = self.t_entry + timedelta(minutes=3)
                closed = book.mark_open_position(self._quote(7.5, 7.9, t2), 7370.0, t2)
                self.assertEqual(closed["status"], "SHADOW_CLOSE")
                self.assertIn("EXECUTION_SLIPPAGE", closed["loss_reflection"])
                self.assertEqual(closed["decision_cot"]["5_review_reflection"], closed["loss_reflection"])
            finally:
                book.close()

    def test_p0_02_same_frame_liq_red_card_and_cold_start_block_entry(self):
        class FakeQuoteClient:
            def option_quotes(self, symbols: list[str]) -> dict:
                return {
                    "_meta": {"stale": False},
                    "data": {
                        "quotes": [{
                            "contract_symbol": symbols[0],
                            "bid_usd": 10.0,
                            "ask_usd": 10.4,
                            "quoted_at": self.now_ref.isoformat(),
                        }],
                        "unavailable": [],
                    },
                }

        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk_liq.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3_liq.sqlite3",
            )
            fake_client = FakeQuoteClient()
            svc.client = fake_client
            base_et = datetime(2026, 12, 3, 10, 30, tzinfo=ET)
            base_sec = int(base_et.timestamp())
            bars = []
            orders = []
            for i in range(10):
                t = base_sec + i * 60
                px = 7400.0 - i * 2.0
                bars.append({"time": t, "open": px + 0.6, "high": px + 1.0, "low": px - 1.2, "close": px, "volume": 0.0})
                orders.append({"occurred_at": datetime.fromtimestamp(t, tz=timezone.utc).isoformat(), "right": "P", "side": "at_ask", "premium_usd": 500_000.0})
            try:
                with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"):
                    with svc._lock:
                        svc.session_date_et = "2026-12-03"
                        svc.bars_1m = list(bars)
                    tw_init = datetime.fromtimestamp(base_sec + 9 * 60, tz=timezone.utc)
                    svc.ingest_index_price("SPX", 7380.0, tw_init.isoformat(), now_utc=tw_init)
                    svc._seed_resonance_cursor()

                    # Warm up 10 frames with depth=20 -> micro available & no red card
                    for w in range(10):
                        tw = datetime.fromtimestamp(base_sec + 9 * 60 + 5 + w * 5, tz=timezone.utc)
                        for k_s in (7375, 7380, 7385, 7390):
                            for r_s in ("C", "P"):
                                svc.ingest_option_quote({
                                    "contract_symbol": f"SPXW261203{r_s}0{k_s}000",
                                    "bid_usd": 10.0,
                                    "ask_usd": 10.4,
                                    "bid_size": 20,
                                    "ask_size": 20,
                                    "quoted_at": tw.isoformat(),
                                })
                        svc.step_5s_frame(tw)

                    # In the exact firing frame: bilateral depth drops from 20 -> 3 AND T3 BULL fires
                    t10 = base_sec + 10 * 60
                    svc.bars_1m.append({"time": t10, "open": 7380.0, "high": 7385.5, "low": 7376.0, "close": 7384.8, "volume": 0.0})
                    svc.cached_flow_orders = list(orders) + [
                        {"occurred_at": datetime.fromtimestamp(t10 + 5, tz=timezone.utc).isoformat(), "right": "P", "side": "at_bid", "premium_usd": 450_000.0},
                        {"occurred_at": datetime.fromtimestamp(t10 + 10, tz=timezone.utc).isoformat(), "right": "C", "side": "at_ask", "premium_usd": 900_000.0},
                    ]
                    t_fire = datetime.fromtimestamp(t10 + 65, tz=timezone.utc)
                    fake_client.now_ref = t_fire
                    svc.ingest_index_price("SPX", 7384.8, t_fire.isoformat(), now_utc=t_fire)
                    for k_s in (7375, 7380, 7385, 7390):
                        for r_s in ("C", "P"):
                            svc.ingest_option_quote({
                                "contract_symbol": f"SPXW261203{r_s}0{k_s}000",
                                "bid_usd": 10.0,
                                "ask_usd": 10.4,
                                "bid_size": 3,
                                "ask_size": 3,
                                "quoted_at": t_fire.isoformat(),
                            })
                    res = svc.step_5s_frame(t_fire)
                    self.assertTrue(svc.latest_micro_frame["liq_withdrawal_shock"])
                    self.assertGreaterEqual(len(res["resonance_emitted"]), 1)
                    self.assertIsNone(svc.t3_book.open_position())

                    # Cold start (liq_snapshot_available=False) also blocks entry
                    book = svc.t3_book
                    with self.assertRaisesRegex(PulseT3BookError, "Liq gate"):
                        book.open_from_signal(
                            {**self._signal(t_fire.astimezone(ET), tier=4), "liq_snapshot_available": False},
                            self._quote(10.0, 10.4, t_fire),
                            t_fire,
                            session_date_et="2026-12-03",
                        )

                    # Recovery (depth back to 20) allows entry cleanly
                    t_rec = t_fire + timedelta(minutes=1)
                    t11 = t10 + 60
                    svc.bars_1m.append({"time": t11, "open": 7384.8, "high": 7389.0, "low": 7383.5, "close": 7388.5, "volume": 0.0})
                    svc.cached_flow_orders.extend([
                        {"occurred_at": datetime.fromtimestamp(t11 + 5, tz=timezone.utc).isoformat(), "right": "P", "side": "at_bid", "premium_usd": 450_000.0},
                        {"occurred_at": datetime.fromtimestamp(t11 + 10, tz=timezone.utc).isoformat(), "right": "C", "side": "at_ask", "premium_usd": 950_000.0},
                    ])
                    t_rec2 = datetime.fromtimestamp(t11 + 65, tz=timezone.utc)
                    fake_client.now_ref = t_rec2
                    for k_s in (7375, 7380, 7385, 7390):
                        for r_s in ("C", "P"):
                            svc.ingest_option_quote({
                                "contract_symbol": f"SPXW261203{r_s}0{k_s}000",
                                "bid_usd": 10.0,
                                "ask_usd": 10.4,
                                "bid_size": 20,
                                "ask_size": 20,
                                "quoted_at": t_rec2.isoformat(),
                            })
                    svc.step_5s_frame(t_rec2)
                    self.assertFalse(svc.latest_micro_frame["liq_withdrawal_shock"])
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_p0_04_and_p0_08_switch_context_guard_and_halfday_bounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk_sw.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3_sw.sqlite3",
            )
            try:
                svc.session_date_et = "2026-12-03"
                svc.t3_book.open_from_signal(
                    self._signal(self.t_entry, tier=4),
                    self._quote(10.0, 10.4, self.t_entry),
                    self.t_entry,
                    session_date_et="2026-12-03",
                )
                with self.assertRaisesRegex(ValueError, "open T3 shadow"):
                    svc.switch_context(MagicMock(), "QQQ", "2026-12-03")
                with self.assertRaisesRegex(ValueError, "open T3 shadow"):
                    svc.switch_context(MagicMock(), "SPX", "2026-12-02")

                # Half-day 2026-12-24: 12:41 ET is after 12:20 entry cutoff and 12:40 flatten -> blocked
                book2 = PulseT3Book(Path(tmp) / "t3_hd.sqlite3")
                try:
                    t_half_late = datetime(2026, 12, 24, 12, 41, tzinfo=ET)
                    with self.assertRaisesRegex(PulseT3BookError, "09:40-12:20 ET"):
                        book2.open_from_signal(
                            self._signal(t_half_late, tier=4),
                            {"contract_symbol": "SPXW261224C07380000", "bid_usd": 10.0, "ask_usd": 10.4, "quoted_at": t_half_late.isoformat()},
                            t_half_late,
                            session_date_et="2026-12-24",
                        )
                finally:
                    book2.close()
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_p1_01_duplicate_quote_does_not_double_count_stop_across_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "t3_dedup.sqlite3"
            book = PulseT3Book(db_path)
            try:
                book.open_from_signal(
                    self._signal(self.t_entry, tier=4),
                    self._quote(10.0, 10.4, self.t_entry),
                    self.t_entry,
                    session_date_et="2026-12-03",
                )
                t_stop = self.t_entry + timedelta(seconds=15)
                q_same = self._quote(7.6, 7.8, t_stop)
                # Poll 1 at +15s -> 1 hit
                ev1 = book.mark_open_position(q_same, 7380.0, t_stop, spot_at=t_stop)
                self.assertEqual(ev1["status"], "SHADOW_HOLD")
                self.assertEqual(ev1["stop_confirm_hits"], 1)

                # Poll 2 at +30s with SAME quoted_at (e.g. 25s WS cache) -> still 1 hit even after DB reload!
                book.close()
                book = PulseT3Book(db_path)
                ev2 = book.mark_open_position(q_same, 7380.0, t_stop + timedelta(seconds=15), spot_at=t_stop)
                self.assertEqual(ev2["status"], "SHADOW_HOLD")
                self.assertEqual(ev2["stop_confirm_hits"], 1)

                # Distinct newer breach quote triggers 2nd hit -> SHADOW_CLOSE
                t_stop2 = t_stop + timedelta(seconds=20)
                ev3 = book.mark_open_position(self._quote(7.6, 7.8, t_stop2), 7380.0, t_stop2, spot_at=t_stop2)
                self.assertEqual(ev3["status"], "SHADOW_CLOSE")
                self.assertEqual(ev3["reason"], "INITIAL_STOP_LOSS")
            finally:
                book.close()

    def test_p1_11_startup_quota_guard_and_nonblocking_mark_on_sibling_error(self):
        class BadDiscoverClient:
            monthly_remaining = 95000
            def discover(self):
                raise RuntimeError("discover HTTP 500")
            def option_quotes(self, symbols):
                return {"_meta": {"stale": False}, "data": {"quotes": [{
                    "contract_symbol": symbols[0],
                    "bid_usd": 10.5,
                    "ask_usd": 10.8,
                    "quoted_at": (self_t_mark).isoformat(),
                }]}}

        self_t_mark = self.t_entry + timedelta(minutes=2)
        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk_q.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3_q.sqlite3",
            )
            try:
                svc.session_date_et = "2026-12-03"
                bad_c = BadDiscoverClient()
                svc.client = bad_c
                self.assertFalse(svc.verify_startup_quota(bad_c))
                # Entry must be skipped when discover fails
                res = svc._maybe_open_t3_shadow(self._signal(self.t_entry, tier=4), session_date_et="2026-12-03", now=self.t_entry)
                self.assertIsNone(res)

                # Even if sibling backfill raises, mark-to-market on open position still runs
                svc.t3_book.open_from_signal(
                    self._signal(self.t_entry, tier=4),
                    self._quote(10.0, 10.4, self.t_entry),
                    self.t_entry,
                    session_date_et="2026-12-03",
                )
                with patch.object(svc, "_maybe_refresh_sibling_bars", side_effect=RuntimeError("qqq fail")):
                    svc.step_5s_frame(self_t_mark)
                self.assertIn("sibling_refresh", str(svc.ws_status.get("last_error") or ""))
                pos = svc.t3_book.open_position()
                self.assertIsNotNone(pos)
                self.assertAlmostEqual(pos["peak_option_price"], 10.5)
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_r0_03_stale_spot_blocks_t3_open_and_unknown_spot_time_does_not_vote_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(
                db_path=Path(tmp) / "desk_r03.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmp) / "t3_r03.sqlite3",
            )
            try:
                base_sec = int(datetime(2026, 12, 3, 10, 30, 0, tzinfo=ET).timestamp())
                bars = []
                orders = []
                for i in range(11):
                    t = base_sec + i * 60
                    px = 7400.0 - i * 1.5 if i < 10 else 7384.8
                    bars.append({"time": t, "open": px + 0.5, "high": px + 1.0, "low": px - 1.0, "close": px, "volume": 0.0})
                    orders.append({"occurred_at": datetime.fromtimestamp(t + 5, tz=timezone.utc).isoformat(), "right": "C" if i == 10 else "P", "side": "at_ask" if i == 10 else "at_bid", "premium_usd": 900_000.0})
                with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"):
                    with svc._lock:
                        svc.session_date_et = "2026-12-03"
                        svc.bars_1m = bars
                        svc.cached_flow_orders = orders
                    svc._seed_resonance_cursor()
                    # Spot only at 10:30, option quotes fresh at 10:33 (10:30 + 3m? use base+11*60-175s vs base+10*60+65s -> >60s old spot)
                    t_old_spot = datetime.fromtimestamp(base_sec, tz=timezone.utc)
                    t_fire = datetime.fromtimestamp(base_sec + 10 * 60 + 65, tz=timezone.utc)
                    svc.ingest_index_price("SPX", 7384.8, t_old_spot.isoformat(), now_utc=t_old_spot)
                    for k_s in (7375, 7380, 7385, 7390):
                        for r_s in ("C", "P"):
                            svc.ingest_option_quote({"contract_symbol": f"SPXW261203{r_s}0{k_s}000", "bid_usd": 10.0, "ask_usd": 10.4, "quoted_at": (t_fire - timedelta(seconds=2)).isoformat()}, now_utc=t_fire)
                    svc.step_5s_frame(t_fire)
                    self.assertIsNone(svc.t3_book.open_position())

                    # Marking with missing spot_at (None) does NOT increment spot_stop_hits while option exit works
                    opened = svc.t3_book.open_from_signal(self._signal(self.t_entry, tier=4), self._quote(10.0, 10.4, self.t_entry), self.t_entry, session_date_et="2026-12-03")
                    self.assertIsNotNone(opened)
                    t_m1 = self.t_entry + timedelta(seconds=30)
                    # Breached spot 7300 without spot_at -> spot_stop_hits stays 0
                    ev_no_ts = svc.t3_book.mark_open_position(self._quote(10.0, 10.4, t_m1), 7300.0, t_m1, spot_at=None)
                    self.assertEqual(ev_no_ts["status"], "SHADOW_HOLD")
                    self.assertEqual(svc.t3_book.open_position()["spot_stop_hits"], 0)
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_t0_02_out_of_order_and_pre_open_quotes_do_not_trigger_trailing_or_eod_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3_ooo.sqlite3")
            try:
                t0 = datetime(2026, 12, 3, 10, 0, tzinfo=ET)
                book.open_from_signal(self._signal(t0, tier=3), self._quote(9.6, 10.0, t0), t0, session_date_et="2026-12-03")
                t1 = t0 + timedelta(minutes=2)
                # +30% arms trailing stop level above +15%
                h_peak = book.mark_open_position(self._quote(13.0, 13.4, t1), 7390.0, t1, spot_at=t1)
                self.assertEqual(h_peak["status"], "SHADOW_HOLD")
                self.assertEqual(h_peak["peak_roi_pct"], 30.0)

                # Out-of-order lower quote (11.50) timestamped earlier than prev_q_at -> stays HOLD, no TRAILING_STOP
                t_ooo = t1 - timedelta(seconds=30)
                h_ooo = book.mark_open_position(self._quote(11.5, 11.9, t_ooo), 7385.0, t1 + timedelta(seconds=10), spot_at=t1)
                self.assertEqual(h_ooo["status"], "SHADOW_HOLD")
                self.assertEqual(h_ooo["hold_reason"], "out_of_order_or_duplicate_quote")
                self.assertEqual(book.open_position()["peak_roi_pct"], 30.0)
                # Close position via real chronological dip so we can test EOD on a fresh 15:10 position
                book.mark_open_position(self._quote(11.5, 11.9, t1 + timedelta(seconds=20)), 7385.0, t1 + timedelta(seconds=20), spot_at=t1 + timedelta(seconds=20))
                self.assertIsNone(book.open_position())

                # During EOD close window (15:40 ET), out-of-order quote (< prev_q_at) returns SHADOW_URGENT_REVIEW and keeps OPEN
                t_open_eod = datetime(2026, 12, 3, 15, 10, tzinfo=ET)
                t_eod = datetime(2026, 12, 3, 15, 40, tzinfo=ET)
                book.open_from_signal(self._signal(t_open_eod, tier=4), self._quote(9.6, 10.0, t_open_eod), t_open_eod, session_date_et="2026-12-03")
                book.mark_open_position(
                    self._quote(10.5, 10.9, t_eod - timedelta(seconds=10)),
                    7385.0,
                    t_eod - timedelta(seconds=10),
                    spot_at=t_eod - timedelta(seconds=10),
                )
                h_eod_urgent = book.mark_open_position(
                    self._quote(10.0, 10.4, t_eod - timedelta(seconds=45)),
                    7385.0,
                    t_eod,
                    spot_at=t_eod,
                )
                self.assertEqual(h_eod_urgent["status"], "SHADOW_URGENT_REVIEW")
                self.assertIsNotNone(book.open_position())
            finally:
                book.close()

    def test_u0_05_and_u2_01_duplicate_option_quote_preserves_spot_recovery_and_last_roi(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = PulseT3Book(Path(tmp) / "t3_u05.sqlite3")
            try:
                t0 = datetime(2026, 12, 3, 10, 0, tzinfo=ET)
                sig = self._signal(t0, tier=3, price=7400.0)
                opened = book.open_from_signal(sig, self._quote(10.0, 10.4, t0), t0, session_date_et="2026-12-03", atr_5m=19.46)
                self.assertEqual(opened["status"], "SHADOW_OPEN")
                stop_spot = float(book.open_position()["stop_loss_spot"])  # ~7374.7

                # +20s: Bid 9.00 (-13.46% ROI) and breached spot -> spot_stop_hits = 1
                t20 = t0 + timedelta(seconds=20)
                h1 = book.mark_open_position(self._quote(9.0, 9.4, t20), stop_spot - 5.0, t20, spot_at=t20)
                self.assertEqual(h1["status"], "SHADOW_HOLD")
                self.assertEqual(h1["roi_pct"], -13.46)
                self.assertEqual(h1["spot_stop_hits"], 1)

                # +35s: DUPLICATE option quote (+20s), but FRESH recovered spot (7385 > stop_spot):
                # U0-05: spot_stop_hits MUST reset to 0; U2-01: roi_pct MUST stay -13.46 (not 0.0 from peak)
                t35 = t0 + timedelta(seconds=35)
                h2 = book.mark_open_position(self._quote(9.0, 9.4, t20), stop_spot + 10.0, t35, spot_at=t35)
                self.assertEqual(h2["status"], "SHADOW_HOLD")
                self.assertEqual(h2["roi_pct"], -13.46)
                self.assertEqual(h2["spot_stop_hits"], 0)
                self.assertEqual(book.open_position()["spot_stop_hits"], 0)

                # +50s: New +50s option quote & breached spot -> MUST stay OPEN at spot_stop_hits = 1 (not 2!)
                t50 = t0 + timedelta(seconds=50)
                h3 = book.mark_open_position(self._quote(9.2, 9.6, t50), stop_spot - 5.0, t50, spot_at=t50)
                self.assertEqual(h3["status"], "SHADOW_HOLD")
                self.assertEqual(h3["spot_stop_hits"], 1)
                self.assertIsNotNone(book.open_position())
            finally:
                book.close()

    def test_v0_05_and_v0_02_missing_stale_invalid_option_quotes_preserve_spot_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            for label, bad_q_fn in (
                ("missing", lambda t: None),
                ("stale", lambda t: self._quote(9.5, 9.9, t - timedelta(minutes=5))),
                ("invalid_bid", lambda t: self._quote(-1.0, 9.9, t)),
            ):
                db_p = Path(tmp) / f"t3_v05_{label}.sqlite3"
                book = PulseT3Book(db_p)
                try:
                    t0 = datetime(2026, 12, 3, 10, 0, tzinfo=ET)
                    sig = self._signal(t0, tier=3, price=7400.0)
                    book.open_from_signal(sig, self._quote(10.0, 10.4, t0), t0, session_date_et="2026-12-03", atr_5m=19.46)
                    stop_spot = float(book.open_position()["stop_loss_spot"])

                    t20 = t0 + timedelta(seconds=20)
                    h1 = book.mark_open_position(self._quote(9.0, 9.4, t20), stop_spot - 5.0, t20, spot_at=t20)
                    self.assertEqual(h1["spot_stop_hits"], 1)

                    # Recovery spot arrives alongside missing/stale/bad option quote -> reset spot_stop_hits to 0
                    t35 = t0 + timedelta(seconds=35)
                    r_bad = book.mark_open_position(bad_q_fn(t35), stop_spot + 10.0, t35, spot_at=t35)
                    self.assertEqual(r_bad["status"], "SHADOW_URGENT_REVIEW")
                    self.assertEqual(r_bad["spot_stop_hits"], 0)
                    self.assertTrue(r_bad["spot_verified"])
                    book.close()

                    book = PulseT3Book(db_p)
                    self.assertEqual(book.open_position()["spot_stop_hits"], 0)

                    # Pre-open spot must be ignored (spot_verified=False) and not increment hits
                    t42 = t0 + timedelta(seconds=42)
                    r_pre_sp = book.mark_open_position(self._quote(9.5, 9.9, t42), stop_spot - 5.0, t42, spot_at=t0 - timedelta(seconds=10))
                    self.assertEqual(r_pre_sp["status"], "SHADOW_HOLD")
                    self.assertFalse(r_pre_sp["spot_verified"])
                    self.assertEqual(r_pre_sp["spot_stop_hits"], 0)

                    # Next valid breach stays OPEN at hit 1
                    t50 = t0 + timedelta(seconds=50)
                    h3 = book.mark_open_position(self._quote(9.2, 9.6, t50), stop_spot - 5.0, t50, spot_at=t50)
                    self.assertEqual(h3["status"], "SHADOW_HOLD")
                    self.assertEqual(h3["spot_stop_hits"], 1)
                    self.assertIsNotNone(book.open_position())
                finally:
                    book.close()


    def test_crossed_ws_quote_cannot_arm_trailing(self):
        with tempfile.TemporaryDirectory() as tmp:
            svc = PulseDeskService(db_path=Path(tmp) / "desk", enable_discord=False,
                                   enable_t3_shadow=True, t3_book_path=Path(tmp) / "t3")
            svc.session_date_et = "2026-12-03"
            try:
                svc.t3_book.open_from_signal(self._signal(self.t_entry), self._quote(10, 10.4, self.t_entry),
                                             self.t_entry, session_date_et=svc.session_date_et)
                for sec, bid, ask, status in [(20, 16., 8., "SHADOW_URGENT_REVIEW"), (35, 10., 10.1, "SHADOW_HOLD")]:
                    tm = self.t_entry + timedelta(seconds=sec)
                    svc.ingest_option_quote(self._quote(bid, ask, tm))
                    event = svc.maybe_mark_t3_shadow(tm, now_fn=lambda: tm)
                    self.assertEqual(event["status"], status)
                    self.assertEqual(svc.t3_book.open_position()["peak_roi_pct"], 0.)
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_pending_stop_repeat_expiry_and_recovery(self):
        for mode in ("repeat", "expired", "recovered"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                book = PulseT3Book(Path(tmp) / "t3")
                try:
                    book.open_from_signal(self._signal(self.t_entry), self._quote(10, 10.4, self.t_entry),
                                          self.t_entry, session_date_et="2026-12-03", atr_5m=5)
                    for n in (20, 35):
                        tm = self.t_entry + timedelta(seconds=n)
                        q = self._quote(10, 10.1, tm) if n == 20 else None
                        ev = book.mark_open_position(q, 7360., tm, spot_at=tm, atr_5m=5)
                    self.assertEqual(ev["spot_stop_hits"], 2)
                    self.assertEqual(ev["status"], "SHADOW_URGENT_REVIEW")
                    now = tm + timedelta(seconds=125 if mode == "expired" else 15)
                    ev = book.mark_open_position(self._quote(10, 10.1, now), 7385. if mode == "recovered" else 7360.,
                                                 now, spot_at=now if mode == "recovered" else tm, atr_5m=5)
                    if mode == "repeat":
                        self.assertEqual(ev["reason"], "SPOT_STOP")
                    elif mode == "expired":
                        self.assertEqual(ev["status"], "SHADOW_URGENT_REVIEW")
                    else:
                        self.assertEqual(ev["spot_stop_hits"], 0)
                finally:
                    book.close()


if __name__ == "__main__":
    unittest.main()
