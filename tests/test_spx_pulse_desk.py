"""Unit tests for nightwatch_stream.py and spx_pulse_desk.py."""

from __future__ import annotations

import io
import json
import struct
import tempfile
import unittest
import zlib
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

from nightwatch_stream import (
    NightwatchStreamManager,
    build_0dte_spxw_contracts,
    dealer_gex_live,
    decode_ws_stream_buffer,
)
from spx_pulse_desk import PulseDeskService, _latest_trading_date_et, aggregate_5m_candles, make_http_handler

ET = ZoneInfo("America/New_York")


def _pack_server_frame(opcode: int, payload: bytes, *, fin: bool = True, rsv1: bool = False) -> bytes:
    b1 = (0x80 if fin else 0x00) | (0x40 if rsv1 else 0x00) | (opcode & 0x0F)
    n = len(payload)
    hdr = bytearray([b1])
    if n < 126:
        hdr.append(n)
    elif n < 65536:
        hdr.append(126)
        hdr.extend(struct.pack("!H", n))
    else:
        hdr.append(127)
        hdr.extend(struct.pack("!Q", n))
    return bytes(hdr) + payload


class TestPulseDesk(unittest.TestCase):
    def test_1_deterministic_spxw_occ_builder(self) -> None:
        syms = build_0dte_spxw_contracts("2026-12-02", 7412.3, half_range_pts=10, step=5)
        self.assertIn("SPXW261202C07410000", syms)
        self.assertIn("SPXW261202P07410000", syms)
        self.assertIn("SPXW261202C07400000", syms)
        self.assertIn("SPXW261202P07420000", syms)
        self.assertEqual(len(syms), 10)  # 5 strikes * 2
        # ATM strike must appear first (ATM-outward priority for live WS quote slots)
        from nightwatch_stream import build_nearest_contracts

        self.assertEqual(syms[:2], ["SPXW261202C07410000", "SPXW261202P07410000"])
        _, spx_near = build_nearest_contracts("SPX", "2026-12-02", 7412.3)
        self.assertEqual(spx_near[:2], ["SPXW261202C07410000", "SPXW261202P07410000"])
        self.assertLessEqual(len(spx_near), 30)

    def test_2_ws_fragmented_permessage_deflate_decoder(self) -> None:
        raw_json = json.dumps({"channel": "flow", "data": {"ticker": "SPX", "premium_usd": 250000}}).encode("utf-8")
        comp = zlib.compressobj(level=6, method=zlib.DEFLATED, wbits=-zlib.MAX_WBITS)
        compressed = comp.compress(raw_json) + comp.flush(zlib.Z_SYNC_FLUSH)
        if compressed.endswith(b"\x00\x00\xff\xff"):
            compressed = compressed[:-4]
        half = len(compressed) // 2
        f1 = _pack_server_frame(0x1, compressed[:half], fin=False, rsv1=True)
        ping = _pack_server_frame(0x9, b"hb", fin=True, rsv1=False)
        f2 = _pack_server_frame(0x0, compressed[half:], fin=True, rsv1=False)

        buf = bytearray(f1 + ping + f2)
        state: dict = {}
        msgs = decode_ws_stream_buffer(buf, state)
        self.assertEqual(len(msgs), 2)
        self.assertEqual(msgs[0], (0x9, b"hb"))
        self.assertEqual(msgs[1][0], 0x1)
        self.assertEqual(json.loads(msgs[1][1].decode("utf-8"))["data"]["premium_usd"], 250000)
        self.assertEqual(len(buf), 0)

    def test_3_dealer_gex_live_etag_304_returns_none(self) -> None:
        def fake_opener(req, timeout=15):
            raise HTTPError(req.full_url, 304, "Not Modified", {"ETag": '"etag-v1"'}, None)

        body, etag, rem = dealer_gex_live("dummy-key", ticker="SPX", etag='"etag-v1"', opener=fake_opener)
        self.assertIsNone(body)
        self.assertEqual(etag, '"etag-v1"')
        self.assertIsNone(rem)

    def test_4_demo_replay_and_http_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            svc = PulseDeskService(db_path=Path(td) / "desk.sqlite3")
            try:
                demo = svc.run_demo_replay()
                self.assertEqual(demo["mode"], "DEMO")
                self.assertGreaterEqual(len(demo["bars_1m"]), 70)
                self.assertGreaterEqual(len(demo["bars_5m"]), 14)
                self.assertGreater(len(demo["pulse_markers"]), 0)
                self.assertGreater(len(demo["micro"]["signals"]), 0)
                self.assertEqual(len(aggregate_5m_candles(demo["bars_1m"])), len(demo["bars_5m"]))

                def _invoke(method: str, path: str) -> tuple[int, bytes]:
                    cls = make_http_handler(svc)
                    h = object.__new__(cls)
                    h.path = path
                    h.request_version = "HTTP/1.1"
                    h.command = method
                    h.wfile = io.BytesIO()
                    status_box = {"code": 0}
                    h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                    h.send_header = lambda k, v: None
                    h.end_headers = lambda: None
                    getattr(h, f"do_{method}")()
                    return status_box["code"], h.wfile.getvalue()

                code_ui, raw_ui = _invoke("GET", "/")
                self.assertEqual(code_ui, 200)
                self.assertIn("NIGHTWATCH DESK", raw_ui.decode("utf-8"))

                code_st, raw_st = _invoke("GET", "/api/state")
                self.assertEqual(code_st, 200)
                self.assertEqual(json.loads(raw_st.decode("utf-8"))["mode"], "DEMO")

                code_rs, raw_rs = _invoke("POST", "/api/demo/reset")
                self.assertEqual(code_rs, 200)
                rs = json.loads(raw_rs.decode("utf-8"))
                self.assertTrue(rs["ok"])
                self.assertEqual(rs["mode"], "LIVE")
            finally:
                svc.store.close()

    def test_5_ingest_spxw_and_reconstruct_cached_session_pulse(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            svc = PulseDeskService(db_path=Path(td) / "desk_rec.sqlite3")
            try:
                svc.session_date_et = "2026-12-02"
                svc.ingest_flow_trade({
                    "kind": "order",
                    "contract_symbol": "O:SPXW261202C07410000",
                    "side": "at_ask",
                    "premium_usd": 120_000.0,
                    "contracts": 40.0,
                    "has_sweep": True,
                    "occurred_at": "2026-12-02T15:00:00Z",
                })
                self.assertEqual(len(svc.recent_tape), 1)
                self.assertEqual(len(svc.pending_trades), 1)

                # Build 20 minutes of 1m bars + causal GEX + bull ignition sweeps at minutes 12..16
                t0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=ET).astimezone(timezone.utc)
                bars = []
                gex_hist = []
                flow_orders = []
                for m in range(20):
                    tm = t0 + timedelta(minutes=m)
                    px = 7400.0 + max(0, m - 10) * 0.9
                    bars.append({"time": int(tm.timestamp()), "open": px, "high": px + 0.5, "low": px - 0.3, "close": px + 0.4})
                    gex_hist.append({
                        "minute_at": tm.isoformat(),
                        "strikes": [{"strike_usd": 7405.0, "net_gex_usd": -100_000_000}],
                        "summary": {"total_gex_usd": -120_000_000, "king_strike_usd": 7405.0},
                    })
                    if 12 <= m <= 16:
                        for k in (7405, 7410, 7415):
                            flow_orders.append({
                                "aggregate_id": f"agg-{m}-{k}",
                                "kind": "order",
                                "contract_symbol": f"O:SPXW261202C0{k}000",
                                "side": "at_ask",
                                "premium_usd": 80_000.0,
                                "contracts": 110.0,
                                "has_sweep": True,
                                "occurred_at": (tm + timedelta(seconds=10)).isoformat(),
                            })

                svc.bars_1m = bars
                fake_client = MagicMock()
                fake_client.monthly_remaining = 90000
                fake_client.discover.return_value = {"data": {"quota": {"monthly_remaining": 90000}, "user": {"access_scope": ["data-api:read"]}}}
                fake_client.get.return_value = {"data": gex_hist, "_meta": {"next_cursor": None}}
                fake_client.flow_trades.return_value = {"data": flow_orders, "_meta": {"next_cursor": None}}

                summary = svc.reconstruct_real_session_pulse(fake_client, "2026-12-02")
                self.assertEqual(summary["pages_fetched"], 2)
                self.assertGreater(summary["markers_count"], 0)
                self.assertEqual(summary["markers"][0]["state"], "TREND_IGNITION")
                self.assertEqual(summary["markers"][0]["direction"], "BULL")

                # Second call uses SQLite cache -> 0 API calls!
                fake_client.get.reset_mock()
                fake_client.flow_trades.reset_mock()
                fake_client.discover.reset_mock()
                summary_cached = svc.reconstruct_real_session_pulse(fake_client, "2026-12-02")
                self.assertEqual(summary_cached["pages_fetched"], 0)
                self.assertEqual(summary_cached["markers_count"], summary["markers_count"])
                fake_client.get.assert_not_called()
                fake_client.flow_trades.assert_not_called()
                fake_client.discover.assert_not_called()
            finally:
                svc.store.close()

    def test_6_multi_ticker_context_1d_heatmap_and_volatility_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "desk_multi.sqlite3"
            svc = PulseDeskService(db_path=db_path)

            fake_client = MagicMock()
            fake_client._key = "test_key_never_used"
            fake_client.monthly_remaining = 98000

            opened = int(datetime(2026, 12, 2, 9, 30, tzinfo=ET).timestamp())
            svc.now_fn = lambda: datetime(2026, 12, 2, 10, 0, tzinfo=ET)
            svc.store.save_bars_1m("2026-12-02", [
                dict(time=opened + i * 60, open=146, high=149, low=145, close=147, volume=15000)
                for i in range(3)], ticker="NVDA")
            svc.store.save_bars_1d("NVDA", [
                dict(time=day, open=144, high=147, low=143, close=145, volume=100000)
                for day in ("2026-11-30", "2026-12-01", "2026-12-02")])
            fake_client.discover.return_value = {"data": {"quota": {"monthly_remaining": 98000}, "user": {"access_scope": ["data-api:read"]}}}
            fake_client.heatmap_live.return_value = {
                "data": {
                    "ticker": "NVDA",
                    "metric": "gex",
                    "expirations": ["2026-12-04", "2026-12-11"],
                    "strikes_usd": [[145.0, 148.0, 150.0], [145.0, 150.0]],
                    "net_usd": [[-1e6, 5e6, 8e6], [2e6, 3e6]],
                    "spot_usd": 148.5,
                }
            }

            def _fake_get(path: str) -> dict:
                if "/v1/flow/tickers/NVDA/bars" in path:
                    return {
                        "data": {
                            "bars": [
                                {"bucket_start_at": "2026-12-02T14:30:00Z", "call_premium_usd": 300000.0, "put_premium_usd": 100000.0},
                                {"bucket_start_at": "2026-12-02T14:31:00Z", "call_premium_usd": 450000.0, "put_premium_usd": 150000.0},
                            ]
                        }
                    }
                if "/v1/volatility/iv-rank/NVDA" in path:
                    return {"data": {"ticker": "NVDA", "iv_rank": 38.4, "iv_current": 0.42}, "_meta": {"notice": "prior close"}}
                if "/v1/volatility/term-structure/NVDA" in path:
                    return {"data": {"nodes": [{"expiration": "2026-12-04", "dte": 2, "iv": 0.45}, {"expiration": "2026-12-11", "dte": 9, "iv": 0.41}]}}
                if "/v1/volatility/stats/NVDA" in path:
                    return {"data": {"ticker": "NVDA", "iv_percentile": 44.0, "hv_20d": 0.36}}
                return {"data": {}}

            fake_client.get.side_effect = _fake_get
            svc.client = fake_client

            def _invoke(method: str, path: str, body: bytes | None = None) -> tuple[int, dict]:
                cls = make_http_handler(svc)
                h = object.__new__(cls)
                h.path = path
                h.request_version = "HTTP/1.1"
                h.command = method
                h.wfile = io.BytesIO()
                if body is not None:
                    h.headers = {"Content-Length": str(len(body))}
                    h.rfile = io.BytesIO(body)
                else:
                    h.headers = {}
                status_box = {"code": 0}
                h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                h.send_header = lambda k, v: None
                h.end_headers = lambda: None
                getattr(h, f"do_{method}")()
                raw = h.wfile.getvalue().split(b"\r\n\r\n", 1)[-1]
                return status_box["code"], json.loads(raw.decode("utf-8"))

            try:
                with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-02"), patch("spx_pulse_desk.dealer_gex_live", return_value=({"data": {"spot_usd": 148.5, "summary": {"total_gex_usd": 5e6, "king_strike_usd": 150.0, "gamma_flip_usd": 146.0}, "strikes": []}}, '"e1"', 98000)):
                    ctx_payload = json.dumps({"ticker": "NVDA", "session_date_et": "2026-12-02"}).encode("utf-8")
                    code, ctx_res = _invoke("POST", "/api/context", body=ctx_payload)
                self.assertEqual(code, 200)
                self.assertTrue(ctx_res["ok"])
                self.assertEqual(ctx_res["ticker"], "NVDA")
                self.assertEqual(ctx_res["bars_1m"], 3)
                fake_client.stock_bars.assert_not_called()

                _, state = _invoke("GET", "/api/state")
                self.assertEqual(state["ticker"], "NVDA")
                self.assertEqual(state["vwap"]["basis"], "VOLUME_VWAP")
                self.assertAlmostEqual(state["prev_close"], 145.0)
                self.assertEqual(len(state["bars_1d"]), 2)
                self.assertTrue(state["gex_diag"]["available"])
                self.assertEqual(len(state["flow_cum_1m"]), 2)

                code_hm, hm = _invoke("GET", "/api/heatmap?ticker=NVDA&metric=gex")
                self.assertEqual(code_hm, 200)
                self.assertTrue(hm["available"])
                self.assertEqual(hm["ticker"], "NVDA")

                code_vol, vol = _invoke("GET", "/api/volatility?ticker=NVDA")
                self.assertEqual(code_vol, 200)
                self.assertEqual(vol["iv_rank"]["iv_rank"], 38.4)
                self.assertEqual(len(vol["term_structure"]), 2)

                # Invalid ticker via /api/context -> 400 BAD_REQUEST
                bad_code, bad_res = _invoke("POST", "/api/context", body=b'{"ticker":"BAD-123"}')
                self.assertEqual(bad_code, 400)
                self.assertFalse(bad_res["ok"])
            finally:
                svc.store.close()

    def test_7_live_resonance_discord_delivery_and_backfill_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "desk_res_discord.sqlite3"
            svc = PulseDeskService(db_path=db_path, enable_discord=True, discord_min_tier=2)
            base_dt = datetime(2026, 12, 2, 10, 0, 0, tzinfo=ET).astimezone(timezone.utc)
            base_sec = int(base_dt.timestamp())

            # Build 10 prior down bars + 1 live completed bottom reversal bar (bar 10)
            bars = []
            orders = []
            for i in range(10):
                t = base_sec + i * 60
                px = 7402.0 - i * 1.6
                bars.append({"time": t, "open": px + 0.6, "high": px + 1.0, "low": px - 1.2, "close": px, "volume": 0.0})
                orders.append({"occurred_at": datetime.fromtimestamp(t, tz=timezone.utc).isoformat(), "right": "P", "side": "at_ask", "premium_usd": 450_000.0})

            try:
                with (
                    patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-02"),
                    patch("spx_pulse_desk.deliver_event", return_value="sent") as mock_deliver,
                ):
                    with svc._lock:
                        svc.session_date_et = "2026-12-02"
                        svc.bars_1m = list(bars)
                        svc.cached_flow_orders = list(orders)
                        svc.spot = bars[-1]["close"]
                    svc._seed_resonance_cursor()
                    # Seeding historical bars must never send Discord messages
                    mock_deliver.assert_not_called()

                    # New bar 10 arrives during minute 10; completes when minute 11 starts (base + 11*60 + 5s)
                    t10 = base_sec + 10 * 60
                    svc.bars_1m.append({"time": t10, "open": 7386.5, "high": 7390.5, "low": 7384.0, "close": 7390.0, "volume": 0.0})
                    svc.cached_flow_orders.append({"occurred_at": datetime.fromtimestamp(t10 + 5, tz=timezone.utc).isoformat(), "right": "P", "side": "at_bid", "premium_usd": 400_000.0})
                    svc.cached_flow_orders.append({"occurred_at": datetime.fromtimestamp(t10 + 10, tz=timezone.utc).isoformat(), "right": "C", "side": "at_ask", "premium_usd": 350_000.0})

                    res1 = svc.step_5s_frame(datetime.fromtimestamp(t10 + 65, tz=timezone.utc))
                    self.assertEqual(len(res1["resonance_emitted"]), 1)
                    self.assertEqual(mock_deliver.call_count, 1)
                    sent_payload = mock_deliver.call_args.args[0]
                    self.assertEqual(mock_deliver.call_args.kwargs["channel"], "pulse")
                    self.assertEqual(sent_payload["direction"], "BULL")
                    self.assertIn("T", sent_payload["score"])

                    from discord_notifier import build_payload
                    built_bull = build_payload(sent_payload)
                    self.assertEqual(built_bull["username"], "Nightwatch 多指标点火观察台")
                    self.assertEqual(built_bull["embeds"][0]["color"], 0x22C55E)
                    built_bear = build_payload({**sent_payload, "direction": "BEAR", "embed_color": None})
                    self.assertEqual(built_bear["username"], "Nightwatch 多指标点火观察台")
                    self.assertEqual(built_bear["embeds"][0]["color"], 0xEF4444)

                    # Re-evaluating 5s later for the same bar must NOT re-send
                    res2 = svc.step_5s_frame(datetime.fromtimestamp(t10 + 70, tz=timezone.utc))
                    self.assertEqual(res2["resonance_emitted"], [])
                    self.assertEqual(mock_deliver.call_count, 1)

                    # Setting min_tier=3 suppresses tier-2 signals cleanly
                    svc.discord_min_tier = 3
                    self.assertEqual(svc.discord_min_tier, 3)
            finally:
                svc.store.close()

    def test_8_ws_rows_batch_dispatch_and_premarket_session_date(self) -> None:
        # 09:26 ET on a trading day initializes to today's session; 08:30 ET rolls to prior trading day
        t_0926 = datetime(2026, 12, 3, 9, 26, 0, tzinfo=ET).astimezone(timezone.utc)
        t_0830 = datetime(2026, 12, 3, 8, 30, 0, tzinfo=ET).astimezone(timezone.utc)
        self.assertEqual(_latest_trading_date_et(t_0926), "2026-12-03")
        self.assertEqual(_latest_trading_date_et(t_0830), "2026-12-02")

        idx_seen = []
        q_seen = []
        f_seen = []
        mgr = NightwatchStreamManager(
            api_key="test_key_never_used",
            session_date_et="2026-12-03",
            on_index_price=lambda tk, px, ts: idx_seen.append((tk, px, ts)),
            on_option_quote=lambda row: q_seen.append(row),
            on_flow_trade=lambda row: f_seen.append(row),
        )

        # Nightwatch live `index-price` wraps rows with `index_points` + `as_of`
        mgr._dispatch_message("market", {
            "type": "data",
            "channel": "index-price",
            "rows": [{"ticker": "SPX", "as_of": "2026-12-03T14:55:40.000Z", "index_points": 7374.71}],
        }, received_at=datetime(2026, 12, 3, 14, 55, 41, tzinfo=timezone.utc))
        mgr._dispatch_message("market", {"channel": "stock-trades", "rows": [
            {"price_usd": 500, "ticker": "SPX"}, {"price_usd": 500}]})
        self.assertEqual(len(idx_seen), 1)
        self.assertEqual(idx_seen[0], ("SPX", 7374.71, "2026-12-03T14:55:40.000Z"))
        self.assertEqual(mgr._status["last_index_at"], "2026-12-03T14:55:40.000Z")

        # Nightwatch live `option-quotes` & `flow` wrap rows arrays
        mgr._dispatch_message("market", {
            "type": "data",
            "channel": "option-quotes",
            "rows": [
                {"contract_symbol": "SPXW261203C07375000", "bid_usd": 19.0, "ask_usd": 19.2},
                {"contract_symbol": "SPXW261203P07375000", "bid_usd": 18.0, "ask_usd": 18.2},
            ],
        })
        self.assertEqual(len(q_seen), 2)
        self.assertIsNotNone(mgr._status["last_quote_at"])

        mgr._dispatch_message("flow", {
            "type": "flow",
            "channel": "flow",
            "rows": [{"kind": "order", "contract_symbol": "O:SPXW261203C07375000", "premium_usd": 95000, "contracts": 50}],
        })
        self.assertEqual(len(f_seen), 1)
        self.assertIsNotNone(mgr._status["last_flow_at"])

    def test_9_historical_context_never_fetches_paid_bars_or_ticks(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "desk.sqlite3")
            self.addCleanup(svc.store.close)
            client = MagicMock()
            with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"):
                info = svc.backfill_session(client, "2026-12-02", "SPX")
            self.assertEqual(client.mock_calls, [])
            self.assertEqual(info["bars_loaded"], 0)
            self.assertIsNone(svc.spot)

    def test_10_qqq_sibling_ws_aggregation_avoids_rest_polling(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "qqq_ws.sqlite3")
            fake_client = MagicMock()
            fake_client.stock_bars.return_value = {
                "_meta": {"stale": False},
                "data": {"bars": [
                    {"bar_at": "2026-12-03T14:30:00Z", "open_usd": 520.0, "high_usd": 520.5, "low_usd": 519.8, "close_usd": 520.2, "volume_shares": 1000}
                ]},
            }
            svc.client = fake_client
            with svc._lock:
                svc.mode = "LIVE"
                svc.ticker = "SPX"
                svc.session_date_et = "2026-12-03"
                svc.bars_1m = [{"time": 1796308200, "open": 7370.0, "high": 7372.0, "low": 7369.0, "close": 7371.0, "volume": 0.0}]
            try:
                # Stream QQQ tick -> builds sibling_bars_1m without changing SPX spot
                t1 = datetime(2026, 12, 3, 14, 31, 15, tzinfo=timezone.utc)
                svc.ingest_index_price("QQQ", 521.4, t1.isoformat(), now_utc=t1)
                self.assertIsNone(svc.spot)
                self.assertEqual(len(svc.sibling_bars_1m), 1)
                self.assertEqual(svc.sibling_bars_1m[0]["close"], 521.4)

                self.assertTrue(svc._fresh_sibling_locked(t1))
                for age in (60, 200, 260):
                    now = t1 + timedelta(seconds=age)
                    svc._maybe_refresh_sibling_bars(now)
                    self.assertFalse(svc._fresh_sibling_locked(now))
                fake_client.stock_bars.assert_not_called()
                self.assertEqual(len(svc.sibling_bars_1m), 1)
                self.assertEqual(svc.store.load_bars_1m("2026-12-03", ticker="QQQ")[0]["close"], 521.4)
            finally:
                svc.store.close()

    def test_11_skew_history_persistence_and_nday_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "skew_hist.sqlite3")
            try:
                days = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07"]
                for i, d in enumerate(days):
                    svc.store.save_skew_minute(
                        ticker="SPX",
                        session_date_et=d,
                        et_minute="10:30",
                        point={
                            "spot": 7400.0,
                            "atm_iv": 0.16,
                            "iv25c": 0.15,
                            "iv25p": 0.18 + i * 0.002,
                            "rr25": -0.04 - i * 0.002,
                            "bfly25": 0.01,
                            "bs_cp_ema": 0.95,
                            "otm_call_liq": 1.2,
                            "otm_put_liq": 1.4,
                        },
                    )
                base = svc.store.get_skew_nday_baseline("SPX", "10:30", exclude_session="2026-12-08")
                self.assertEqual(base["nday_samples"], 5)
                self.assertAlmostEqual(base["rr25_mean"], -0.044, places=4)
                self.assertIsNotNone(base["rr25_sd"])
            finally:
                svc.store.close()

    def test_12_p0_03_ws_missing_ts_monotonic_bars_quotes_and_dst(self) -> None:
        idx_seen = []
        mgr = NightwatchStreamManager(
            api_key="test_key_never_used",
            session_date_et="2026-12-03",
            on_index_price=lambda tk, px, ts: idx_seen.append((tk, px, ts)),
            on_option_quote=lambda r: None,
            on_flow_trade=lambda r: None,
        )
        # Missing timestamp must NOT be filled with current wall-clock time
        mgr._dispatch_message("market", {
            "type": "data",
            "channel": "index-price",
            "rows": [{"ticker": "SPX", "index_points": 7374.0}],
        })
        self.assertEqual(idx_seen[0], ("SPX", 7374.0, None))
        self.assertIsNone(mgr._status["last_index_at"])

        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "mono.sqlite3")
            try:
                svc.session_date_et = "2026-12-03"
                # Reject missing, naive, cross-day, and future timestamps
                t_now = datetime(2026, 12, 3, 10, 45, 30, tzinfo=ET)
                svc.ingest_index_price("QQQ", 500.0, None, now_utc=t_now)
                svc.ingest_index_price("QQQ", 500.0, "2026-12-03T10:45:00", now_utc=t_now)
                svc.ingest_index_price("QQQ", 500.0, "2026-12-02T10:45:00-05:00", now_utc=t_now)
                svc.ingest_index_price("QQQ", 500.0, (t_now + timedelta(seconds=30)).isoformat(), now_utc=t_now)
                self.assertEqual(svc.sibling_bars_1m, [])

                # QQQ 10:45 at 500 followed by late 10:44 at 400 -> 10:45 bar stays 500!
                t_1045 = datetime(2026, 12, 3, 10, 45, 10, tzinfo=ET)
                t_1044 = datetime(2026, 12, 3, 10, 44, 50, tzinfo=ET)
                svc.ingest_index_price("QQQ", 500.0, t_1045.isoformat(), now_utc=t_1045)
                svc.ingest_index_price("QQQ", 400.0, t_1044.isoformat(), now_utc=t_1045 + timedelta(seconds=5))
                self.assertEqual(len(svc.sibling_bars_1m), 1)
                self.assertEqual(svc.sibling_bars_1m[0]["low"], 500.0)
                self.assertEqual(svc.sibling_bars_1m[0]["close"], 500.0)

                # Per-contract out-of-order quote must be rejected
                svc.ingest_option_quote({
                    "contract_symbol": "SPXW261203C07380000",
                    "bid_usd": 12.0,
                    "ask_usd": 12.4,
                    "quoted_at": t_1045.isoformat(),
                }, now_utc=t_1045)
                svc.ingest_option_quote({
                    "contract_symbol": "SPXW261203C07380000",
                    "bid_usd": 9.0,
                    "ask_usd": 9.4,
                    "quoted_at": t_1044.isoformat(),
                }, now_utc=t_1045 + timedelta(seconds=5))
                self.assertEqual(svc.quotes_by_symbol["SPXW261203C07380000"]["bid"], 12.0)

                # Stale quotes (>25s old) are excluded from micro frame -> available=False
                svc.spot = 7380.0
                res_stale = svc.step_5s_frame(t_1045 + timedelta(seconds=40))
                self.assertFalse(svc.latest_micro_frame["available"])
                self.assertIsNotNone(res_stale)

                # EDT timezone handling check (summer date 2026-07-15 UTC-4)
                svc.session_date_et = "2026-07-15"
                t_edt = datetime(2026, 7, 15, 10, 0, 0, tzinfo=ET)
                svc.ingest_index_price("SPX", 7450.0, t_edt.isoformat(), now_utc=t_edt)
                self.assertEqual(svc.spot, 7450.0)
            finally:
                svc.store.close()

    def test_13_nday_skew_baseline_exposed_retried_and_cleared_on_switch(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "skew_sync.sqlite3")
            try:
                svc.session_date_et = "2026-12-03"
                svc.ticker = "SPX"
                svc.spot = 7400.0
                # Seed 10:30 historical baseline from prior day
                svc.store.save_skew_minute(
                    ticker="SPX",
                    session_date_et="2026-12-02",
                    et_minute="10:30",
                    point={"rr25": -3.0, "atm_iv": 15.0},
                )
                t0 = datetime(2026, 12, 3, 10, 30, 5, tzinfo=ET)
                svc.ingest_index_price("SPX", 7400.0, t0.isoformat(), now_utc=t0)
                svc.ingest_option_quote({"contract_symbol": "SPXW261203C07400000", "bid_usd": 12.0, "ask_usd": 12.4, "iv": 0.14, "delta": 0.50, "quoted_at": t0.isoformat()}, now_utc=t0)
                svc.ingest_option_quote({"contract_symbol": "SPXW261203C07425000", "bid_usd": 4.0, "ask_usd": 4.3, "iv": 0.13, "delta": 0.25, "quoted_at": t0.isoformat()}, now_utc=t0)
                svc.ingest_option_quote({"contract_symbol": "SPXW261203P07375000", "bid_usd": 5.0, "ask_usd": 5.4, "iv": 0.16, "delta": -0.25, "quoted_at": t0.isoformat()}, now_utc=t0)

                orig_save = svc.store.save_skew_minute
                calls = {"n": 0}

                def flaky_save(**kwargs):
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise RuntimeError("transient sqlite lock")
                    return orig_save(**kwargs)

                with patch.object(svc.store, "save_skew_minute", side_effect=flaky_save):
                    svc.step_5s_frame(t0)
                    # Transient DB failure must NOT mark 10:30 as already saved
                    self.assertEqual(svc._last_skew_saved_minute, "")
                    self.assertIsNone(svc._nday_skew_baseline)

                    # Retry 5s later succeeds cleanly and exposes baseline in get_state()
                    t1 = t0 + timedelta(seconds=5)
                    svc.step_5s_frame(t1)
                    self.assertEqual(svc._last_skew_saved_minute, "10:30")
                    self.assertIsNotNone(svc._nday_skew_baseline)

                st = svc.get_state()
                self.assertIsNotNone(st["nday_skew_baseline"])
                self.assertEqual(st["nday_skew_baseline"], st["micro"].get("nday_skew_baseline"))

                # switch_context clears _nday_skew_baseline & _last_skew_saved_minute
                class DummyClient:
                    _key = "k"
                    _coordinator = None
                    def discover(self): return {"data": {"quota": {"monthly_remaining": 5000}, "user": {"access_scope": ["data-api:read"]}}}
                    def stock_bars(self, *a, **kw): return {"data": {"bars": []}}
                    def spx_index_ticks_window(self, *a, **kw): return []
                    def index_ohlc(self, *a, **kw): return {}
                    def option_flow_recent(self, *a, **kw): return {}
                with patch("spx_pulse_desk.dealer_gex_live", return_value=(None, None, None)):
                    svc.switch_context(DummyClient(), "QQQ", "2026-12-03")
                self.assertIsNone(svc._nday_skew_baseline)
                self.assertEqual(svc._last_skew_saved_minute, "")
                self.assertIsNone(svc.get_state()["nday_skew_baseline"])
            finally:
                svc.store.close()

    def test_14_r0_03_stale_spot_blocks_micro_and_r1_05_quota_and_scope(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "stale_spot.sqlite3")
            try:
                svc.session_date_et = "2026-12-03"
                svc.ticker = "SPX"
                t_1030 = datetime(2026, 12, 3, 10, 30, 0, tzinfo=ET)
                t_1033 = datetime(2026, 12, 3, 10, 33, 0, tzinfo=ET)

                # Spot updated at 10:30, option chain updates at 10:33 (>60s spot gap) -> micro must be unavailable
                svc.ingest_index_price("SPX", 7400.0, t_1030.isoformat(), now_utc=t_1030)
                svc.ingest_option_quote({"contract_symbol": "SPXW261203C07400000", "bid_usd": 12.0, "ask_usd": 12.4, "quoted_at": t_1033.isoformat()}, now_utc=t_1033)
                res_stale = svc.step_5s_frame(t_1033)
                self.assertTrue(res_stale["skipped"])
                self.assertFalse(svc.latest_micro_frame["available"])
                self.assertTrue(svc.latest_micro_frame.get("spot_stale"))

                # Fresh spot at 10:33 restores micro availability
                svc.ingest_index_price("SPX", 7401.0, t_1033.isoformat(), now_utc=t_1033)
                res_ok = svc.step_5s_frame(t_1033)
                self.assertFalse(res_ok.get("skipped", False))
                self.assertTrue(svc.latest_micro_frame["available"])

                # R1-05: 2999 blocked, missing access_scope blocked, 3000 with access_scope passes
                class _Client:
                    def __init__(self, payload):
                        self.payload = payload
                        self._key = "k"
                        self._coordinator = None
                        self.bar_calls = 0
                    def discover(self):
                        return self.payload
                    def stock_bars(self, *a, **kw):
                        self.bar_calls += 1
                        return {"data": {"bars": []}}
                c_low = _Client({"data": {"quota": {"monthly_remaining": 2999}, "user": {"access_scope": ["data-api:read"]}}})
                self.assertFalse(svc.verify_startup_quota(c_low))
                with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"):
                    bf_low = svc.backfill_session(c_low, session_date_et="2026-12-03", ticker="SPX")
                self.assertIn("below minimum 3000", str(bf_low.get("discover_error") or ""))
                self.assertEqual(c_low.bar_calls, 0)  # skipped non-essential backfill on failed preflight

                c_noscope = _Client({"data": {"quota": {"monthly_remaining": 5000}}})
                self.assertFalse(svc.verify_startup_quota(c_noscope))

                c_ok = _Client({"data": {"quota": {"monthly_remaining": 3000}, "user": {"access_scope": ["data-api:read"]}}})
                self.assertTrue(svc.verify_startup_quota(c_ok))
            finally:
                svc.store.close()

    def test_15_t0_03_and_t1_03_t3_gates_post_fetch_drift_bar_freshness_and_cooldown_skip(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(
                db_path=Path(tmpdir) / "t03.sqlite3",
                enable_discord=False,
                enable_t3_shadow=True,
                t3_book_path=Path(tmpdir) / "t3_t03.sqlite3",
            )
            try:
                t_open = datetime(2026, 12, 3, 15, 19, 55, tzinfo=ET).astimezone(timezone.utc)
                t_after_cutoff = datetime(2026, 12, 3, 15, 20, 5, tzinfo=ET).astimezone(timezone.utc)

                class _FakeCoord:
                    def __init__(self, rem=0.0):
                        self._rem = rem
                    def cooldown_remaining(self):
                        return self._rem

                class _Client:
                    def __init__(self, rem_quota=5000, cd=0.0):
                        self.monthly_remaining = rem_quota
                        self._coordinator = _FakeCoord(cd)
                        self.quote_calls = 0
                        self.bar_calls = 0
                    def option_quotes(self, symbols):
                        self.quote_calls += 1
                        return {"_meta": {"stale": False}, "data": {"quotes": [
                            {"contract_symbol": symbols[0], "bid_usd": 10.0, "ask_usd": 10.4, "quoted_at": t_open.isoformat()}
                        ], "unavailable": []}}
                    def stock_bars(self, *a, **kw):
                        self.bar_calls += 1
                        return {"data": {"bars": []}}

                sig = {
                    "time": int(t_open.timestamp()),
                    "ts_ms": int(t_open.timestamp() * 1000),
                    "price": 7380.0,
                    "direction": "BULL",
                    "tier": 4,
                    "z_vwap": 0.2,
                    "label": "T4",
                }
                # 1) Runtime quota < 3000 (even >= 1000) blocks T3 open
                svc.client = _Client(rem_quota=1500)
                svc.quota_remaining = 1500
                self.assertIsNone(svc._maybe_open_t3_shadow(sig, session_date_et="2026-12-03", now=t_open))

                # 2) Post-fetch now_fn drifting past 15:20 ET cutoff blocks T3 open
                svc.entries_allowed_by_quota = True
                svc.quota_remaining = 5000
                svc.startup_quota_error = None
                svc.client = _Client(rem_quota=5000)
                res_drift = svc._maybe_open_t3_shadow(
                    sig,
                    session_date_et="2026-12-03",
                    now=t_open,
                    now_fn=lambda: t_after_cutoff,
                )
                self.assertIsNone(res_drift)
                self.assertIsNone(svc.t3_book.open_position())

                # 3) Missing latest completed 1m bar (stale 2m-old bar) skips T3 open in live resonance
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
                    # Advance now by +125s from bars[-1] so cutoff_t > bars[-1]["time"]
                    t_stale_bar = datetime.fromtimestamp(base_sec + 10 * 60 + 125, tz=timezone.utc)
                    svc.ingest_index_price("SPX", 7384.8, t_stale_bar.isoformat(), now_utc=t_stale_bar)
                    svc.step_5s_frame(t_stale_bar)
                    self.assertIsNone(svc.t3_book.open_position())

                # 4) Active coordinator 429 cooldown skips QQQ sibling REST refresh
                c_cd = _Client(rem_quota=5000, cd=45.0)
                svc.client = c_cd
                svc._maybe_refresh_sibling_bars(t_stale_bar)
                self.assertEqual(c_cd.bar_calls, 0)
            finally:
                svc.t3_book.close()
                svc.store.close()

    def test_16_main_ops_startup_holiday_and_preflight_failure_notifications(self) -> None:
        import sys
        import spx_pulse_desk as desk

        def _run_main(argv: list[str], *, trading_day: bool, discover_error: str | None = None):
            sent: list[tuple[dict, str]] = []
            with tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                db_path = tmp_dir / "spx_pulse_desk.sqlite3"
                t3_db_path = tmp_dir / "pulse_t3_book.sqlite3"

                class _FakeClient:
                    def __init__(self) -> None:
                        self._key = "fake"
                        self.monthly_remaining = 63000

                class _FakeServer:
                    def __init__(self, *_a, **_kw) -> None:
                        pass

                    def serve_forever(self) -> None:
                        return None

                class _FakeWs:
                    def __init__(self, *_a, **_kw) -> None:
                        pass

                    def start(self) -> None:
                        return None

                    def stop(self) -> None:
                        return None

                def _fake_deliver(payload, *, db_path=None, channel=None, **_kw):
                    sent.append((payload, str(channel)))
                    return {"status": "sent"}

                backfill_res = {"ticker": "SPX", "session_date_et": "2026-12-14"}
                if discover_error:
                    backfill_res["discover_error"] = discover_error

                # A no-stream start walks earlier sessions. Keep the real calendar for that walk.
                calendar = desk.is_nyse_trading_day if "--no-stream" in argv else lambda _: trading_day
                with patch.object(sys, "argv", ["spx_pulse_desk.py", *argv]), \
                     patch("spx_pulse_desk.DEFAULT_DB_PATH", db_path), \
                     patch("spx_pulse_desk.DEFAULT_T3_DB_PATH", t3_db_path), \
                     patch("spx_pulse_desk._latest_trading_date_et", return_value=backfill_res["session_date_et"]), \
                     patch("spx_pulse_desk.is_nyse_trading_day", side_effect=calendar), \
                     patch("spx_pulse_desk.NightwatchClient", _FakeClient), \
                     patch("spx_pulse_desk.NightwatchStreamManager", _FakeWs), \
                     patch("spx_pulse_desk.ThreadingHTTPServer", _FakeServer), \
                     patch("spx_pulse_desk.ra.create_engine_archive_tap", return_value=(None, None)), \
                     patch.object(PulseDeskService, "backfill_session", return_value=backfill_res), \
                     patch("spx_pulse_desk.deliver_event", side_effect=_fake_deliver):
                    rc = desk.main()
            return rc, sent

        # 1) Normal live startup with --discord sends ops startup notification
        rc1, sent1 = _run_main(["--discord", "--t3-shadow", "--auto-exit-close"], trading_day=True)
        self.assertEqual(rc1, 0)
        self.assertEqual(len(sent1), 1)
        self.assertEqual(sent1[0][1], "ops")
        self.assertEqual(sent1[0][0]["event_type"], "ops")
        self.assertEqual(sent1[0][0]["signal_id"], "pulse-desk-startup")
        self.assertEqual(sent1[0][0]["quota_remaining"], 63000)
        self.assertIn("T3+影子单开启", sent1[0][0]["reason"])

        # 2) Holiday early exit with --auto-exit-close --discord sends ops market-closed notification
        rc2, sent2 = _run_main(["--discord", "--auto-exit-close"], trading_day=False)
        self.assertEqual(rc2, 0)
        self.assertEqual(len(sent2), 1)
        self.assertEqual(sent2[0][1], "ops")
        self.assertEqual(sent2[0][0]["event_type"], "ops")
        self.assertEqual(sent2[0][0]["signal_id"], "pulse-desk-market-closed")

        # 3) Preflight blocked sends fault on ops channel and skips ready notification
        rc3, sent3 = _run_main(["--discord"], trading_day=True, discover_error="discover HTTP 401")
        self.assertEqual(rc3, 0)
        self.assertEqual(len(sent3), 1)
        self.assertEqual(sent3[0][1], "ops")
        self.assertEqual(sent3[0][0]["event_type"], "fault")
        self.assertEqual(sent3[0][0]["signal_id"], "pulse-desk-startup-failure")
        self.assertIn("discover HTTP 401", sent3[0][0]["reason"])

        # 4) --no-stream sends zero ops startup notifications
        rc4, sent4 = _run_main(["--discord", "--no-stream"], trading_day=True)
        self.assertEqual(rc4, 0)
        self.assertEqual(sent4, [])

    def test_standby_after_close_handoff_dt_and_offline_startup(self) -> None:
        import spx_pulse_desk as desk

        # Weekday post-close -> next trading day 09:24 ET
        wed_post = datetime(2026, 12, 16, 16, 10, tzinfo=desk.ET)
        self.assertEqual(
            desk._next_standby_handoff_dt(wed_post),
            datetime(2026, 12, 17, 9, 24, tzinfo=desk.ET),
        )
        # Friday post-close -> skips weekend to Monday 09:24 ET
        fri_post = datetime(2026, 12, 18, 16, 10, tzinfo=desk.ET)
        self.assertEqual(
            desk._next_standby_handoff_dt(fri_post),
            datetime(2026, 12, 21, 9, 24, tzinfo=desk.ET),
        )
        # Holiday/Sunday morning -> Monday 09:24 ET
        sun_am = datetime(2026, 12, 27, 9, 0, tzinfo=desk.ET)
        self.assertEqual(
            desk._next_standby_handoff_dt(sun_am),
            datetime(2026, 12, 28, 9, 24, tzinfo=desk.ET),
        )

        # Holiday startup with --auto-exit-close --standby-after-close starts offline HTTP server (0 REST calls)
        captured_service = {}

        class _FakeServer:
            def __init__(self, addr, handler_cls):
                self.addr = addr
                self.handler_cls = handler_cls

            def serve_forever(self):
                return None

            def shutdown(self):
                return None

        def _fake_hydrate(self):
            captured_service["offline_mode"] = self.offline_mode
            captured_service["enable_discord"] = self.enable_discord
            captured_service["market_ws"] = self.ws_status.get("market_ws")
            return {"ticker": "SPX", "bars_loaded": 0}

        import contextlib

        today_et = datetime.now(desk.ET).date()
        with tempfile.TemporaryDirectory() as tmp, \
             contextlib.redirect_stdout(io.StringIO()), \
             patch("sys.argv", ["spx_pulse_desk.py", "--auto-exit-close", "--standby-after-close", "--discord"]), \
             patch("spx_pulse_desk.DEFAULT_DB_PATH", Path(tmp) / "spx_pulse_desk.sqlite3"), \
             patch("spx_pulse_desk.DEFAULT_T3_DB_PATH", Path(tmp) / "t3.sqlite3"), \
             patch("spx_pulse_desk.is_nyse_trading_day", side_effect=lambda d: d != today_et), \
             patch("spx_pulse_desk.NightwatchClient", side_effect=AssertionError("must not create REST client in standby")), \
             patch("spx_pulse_desk.ThreadingHTTPServer", _FakeServer), \
             patch("spx_pulse_desk.ra.create_engine_archive_tap", return_value=(None, None)), \
             patch("spx_pulse_desk.deliver_event"), \
             patch.object(PulseDeskService, "hydrate_local_session", _fake_hydrate):
            rc = desk.main()

        self.assertEqual(rc, 0)
        self.assertTrue(captured_service.get("offline_mode"))
        self.assertFalse(captured_service.get("enable_discord"))
        self.assertEqual(captured_service.get("market_ws"), "OFFLINE_STANDBY")

    def test_pre_open_overnight_restart_enters_standby_and_handoff_same_day(self) -> None:
        import contextlib
        import spx_pulse_desk as desk

        overnight_et = datetime(2026, 12, 29, 0, 50, tzinfo=desk.ET)  # 21:50 PST prior night
        self.assertEqual(
            desk._next_standby_handoff_dt(overnight_et),
            datetime(2026, 12, 29, 9, 24, tzinfo=desk.ET),
        )

        captured_service = {}
        out_buf = io.StringIO()

        class _FakeServer:
            def __init__(self, addr, handler_cls):
                pass

            def serve_forever(self):
                return None

            def shutdown(self):
                return None

        def _fake_hydrate(self):
            captured_service["offline_mode"] = self.offline_mode
            captured_service["enable_discord"] = self.enable_discord
            captured_service["market_ws"] = self.ws_status.get("market_ws")
            return {"ticker": "SPX", "bars_loaded": 0}

        class _FakeDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return overnight_et.astimezone(tz) if tz else overnight_et.replace(tzinfo=None)

        with tempfile.TemporaryDirectory() as tmp, \
             contextlib.redirect_stdout(out_buf), \
             patch("sys.argv", ["spx_pulse_desk.py", "--auto-exit-close", "--standby-after-close", "--discord"]), \
             patch("spx_pulse_desk.datetime", _FakeDatetime), \
             patch("spx_pulse_desk.DEFAULT_DB_PATH", Path(tmp) / "spx_pulse_desk.sqlite3"), \
             patch("spx_pulse_desk.DEFAULT_T3_DB_PATH", Path(tmp) / "t3.sqlite3"), \
             patch("spx_pulse_desk.is_nyse_trading_day", return_value=True), \
             patch("spx_pulse_desk.NightwatchClient", side_effect=AssertionError("must not create REST client in pre-open standby")), \
             patch("spx_pulse_desk.ThreadingHTTPServer", _FakeServer), \
             patch("spx_pulse_desk.ra.create_engine_archive_tap", return_value=(None, None)), \
             patch("spx_pulse_desk.deliver_event"), \
             patch.object(PulseDeskService, "hydrate_local_session", _fake_hydrate):
            rc = desk.main()

        self.assertEqual(rc, 0)
        self.assertTrue(captured_service.get("offline_mode"))
        self.assertFalse(captured_service.get("enable_discord"))
        self.assertEqual(captured_service.get("market_ws"), "OFFLINE_STANDBY")
        out_txt = out_buf.getvalue()
        self.assertIn("PRE_OPEN_STANDBY", out_txt)
        self.assertIn("2026-12-29T09:24:00-05:00", out_txt)

        # Normal 09:26 ET launchd startup must NOT enter standby (must attempt live backfill/ready path)
        market_open_pre = datetime(2026, 12, 29, 9, 26, tzinfo=desk.ET)

        class _FakeOpenDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return market_open_pre.astimezone(tz) if tz else market_open_pre.replace(tzinfo=None)

        sent_ops = []

        class _FakeClient:
            monthly_remaining = 50000
            _key = "fake"

        with tempfile.TemporaryDirectory() as tmp, \
             contextlib.redirect_stdout(io.StringIO()), \
             patch("sys.argv", ["spx_pulse_desk.py", "--auto-exit-close", "--standby-after-close", "--discord", "--no-radar"]), \
             patch("spx_pulse_desk.datetime", _FakeOpenDatetime), \
             patch("spx_pulse_desk.DEFAULT_DB_PATH", Path(tmp) / "spx_pulse_desk.sqlite3"), \
             patch("spx_pulse_desk.DEFAULT_T3_DB_PATH", Path(tmp) / "t3.sqlite3"), \
             patch("spx_pulse_desk.is_nyse_trading_day", return_value=True), \
             patch("spx_pulse_desk.NightwatchClient", _FakeClient), \
             patch("spx_pulse_desk.NightwatchStreamManager") as mock_ws, \
             patch("spx_pulse_desk.ThreadingHTTPServer", _FakeServer), \
             patch("spx_pulse_desk.ra.create_engine_archive_tap", return_value=(None, None)), \
             patch("spx_pulse_desk._safe_deliver_ops", side_effect=lambda payload, db_path: sent_ops.append(payload)), \
             patch.object(PulseDeskService, "backfill_session", return_value={"ticker": "SPX", "session_date_et": "2026-12-29"}):
            mock_ws.return_value.start.return_value = None
            mock_ws.return_value.stop.return_value = None
            rc2 = desk.main()

        self.assertEqual(rc2, 0)
        self.assertTrue(any(p.get("signal_id") == "pulse-desk-startup" for p in sent_ops), sent_ops)

    def test_hydrate_local_session_loads_bars_and_archived_gex_zero_api(self) -> None:
        import spx_pulse_desk as desk

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "spx_pulse_desk.sqlite3"
            arch_dir = root / "research"
            ds = "2026-12-16"
            open_dt = datetime(2026, 12, 16, 9, 30, tzinfo=desk.ET)
            now_dt = datetime(2026, 12, 16, 16, 10, tzinfo=desk.ET).astimezone(timezone.utc)

            service = PulseDeskService(db_path=db_path, now_fn=lambda: now_dt)
            service.forecast_root = arch_dir
            try:
                bars = []
                for m in range(15):
                    t_sec = int((open_dt + timedelta(minutes=m)).timestamp())
                    bars.append({
                        "time": t_sec,
                        "open": 6900.0 + m,
                        "high": 6901.0 + m,
                        "low": 6899.0 + m,
                        "close": 6900.5 + m,
                        "volume": 100.0,
                    })
                service.store.save_bars_1m(ds, bars, ticker="SPX")
                res_ts = int((open_dt + timedelta(minutes=10)).timestamp())
                service.store.save_event(
                    f"RES-SPX-{ds}-{res_ts}-BULL",
                    ds,
                    "RESONANCE",
                    res_ts * 1000,
                    {
                        "time": res_ts,
                        "ts_ms": res_ts * 1000,
                        "et_time": "09:40",
                        "direction": "BULL",
                        "tier": 3,
                        "tags": ["▲买卖翻多", "▲承接吸收", "⚡多头点火"],
                        "price": 6910.5,
                        "high": 6911.0,
                        "low": 6909.0,
                        "label": "▲买卖翻多 · ▲承接吸收 · ⚡多头点火",
                    },
                )
                service.store.save_event(
                    "pulse-test-1",
                    ds,
                    "PULSE",
                    res_ts * 1000,
                    {"event_id": "pulse-test-1", "ts_ms": res_ts * 1000, "direction": "BULL", "label": "⚡ 多头点火", "spot": 6910.5},
                )
                service.store.save_event(
                    f"micro-test-{res_ts * 1000}",
                    ds,
                    "MICRO",
                    res_ts * 1000,
                    {"id": "test_micro", "ts_ms": res_ts * 1000, "label": "微结构测试", "direction": "WATCH"},
                )
                arch = desk.ra.ResearchArchive(arch_dir)
                try:
                    arch.append_records([{
                        "record_key": f"pgl:{ds}:1600",
                        "dataset": "pulse_gex_live",
                        "ticker": "SPX",
                        "session_date_et": ds,
                        "event_at_utc": datetime(2026, 12, 16, 16, 0, tzinfo=desk.ET).astimezone(timezone.utc).isoformat(),
                        "received_at_utc": datetime(2026, 12, 16, 16, 0, 5, tzinfo=desk.ET).astimezone(timezone.utc).isoformat(),
                        "metadata": {"received_at_known": True},
                        "payload": {
                            "data": {
                                "ticker": "SPX",
                                "session_date_et": ds,
                                "snapshot_at": datetime(2026, 12, 16, 16, 0, tzinfo=desk.ET).astimezone(timezone.utc).isoformat(),
                                "spot_usd": 6914.5,
                                "strikes": [
                                    {"strike_usd": 6910, "net_gex_usd": -1_200_000.0},
                                    {"strike_usd": 6920, "net_gex_usd": 2_400_000.0},
                                ],
                            }
                        },
                    }])
                finally:
                    arch.close()

                info = service.hydrate_local_session(session_date_et=ds, ticker="SPX")
                self.assertEqual(info["bars_loaded"], 15)
                self.assertTrue(info["gex_loaded"])
                self.assertEqual(info["saved_resonance"], 1)
                self.assertEqual(info["saved_pulse"], 1)
                self.assertEqual(info["saved_micro"], 1)
                self.assertEqual(len(service.bars_1m), 15)
                self.assertAlmostEqual(service.spot, 6914.5)
                self.assertEqual(len(service.gex_live.get("strikes") or []), 2)
                st = service.get_state()
                self.assertEqual(len(st["resonance_signals"]), 1)
                self.assertEqual(st["resonance_signals"][0]["direction"], "BULL")
                self.assertEqual(len(st["pulse_markers"]), 1)
                self.assertEqual(len(st["micro"]["signals"]), 1)
                self.assertIn(f"SPX:{ds}:{res_ts}:BULL", service._notified_res_keys)
            finally:
                service.store.close()

    def test_afternoon_forecast_v2_uses_causal_archived_morning_5m_fallback(self) -> None:
        import spx_pulse_desk as desk

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "spx_pulse_desk.sqlite3"
            arch_dir = root / "research"
            ds = "2026-12-16"
            open_dt = datetime(2026, 12, 16, 9, 30, tzinfo=desk.ET)
            anchor_et = datetime(2026, 12, 16, 13, 5, tzinfo=desk.ET)
            now_dt = (anchor_et + timedelta(seconds=20)).astimezone(timezone.utc)

            captured_records = []

            class _FakeTap:
                def tap_record(self, **kwargs):
                    captured_records.append(kwargs)
                    return True

            # Archive the 09:35 5m bar causally in research archive (simulating live_monitor)
            arch = desk.ra.ResearchArchive(arch_dir)
            try:
                end_0935 = open_dt + timedelta(minutes=5)
                arch.append_records([{
                    "record_key": f"b5:{ds}:0935",
                    "dataset": "spx_bars_5m_live",
                    "ticker": "SPX",
                    "session_date_et": ds,
                    "event_at_utc": end_0935.astimezone(timezone.utc).isoformat(),
                    "received_at_utc": (end_0935 + timedelta(seconds=10)).astimezone(timezone.utc).isoformat(),
                    "metadata": {"received_at_known": True},
                    "payload": {
                        "ticker": "SPX",
                        "end_at": end_0935.isoformat(),
                        "open": 6900.0,
                        "high": 6903.0,
                        "low": 6898.0,
                        "close": 6902.0,
                    },
                }])
            finally:
                arch.close()

            service = PulseDeskService(db_path=db_path, now_fn=lambda: now_dt, archive_tap=_FakeTap())
            service.forecast_root = arch_dir
            service.session_date_et = ds
            try:
                # Pulse WS missed 09:30..09:33 (first 5m bucket incomplete), has all 1m bars from 09:35..13:04
                bars_1m = []
                for m in range(5, 215):
                    t_et = open_dt + timedelta(minutes=m)
                    px = 6902.0 + (m - 5) * 0.1
                    bars_1m.append({
                        "time": int(t_et.timestamp()),
                        "open": px - 0.1,
                        "high": px + 0.6,
                        "low": px - 0.5,
                        "close": px,
                        "volume": 50.0,
                    })
                service.bars_1m = bars_1m
                gex_snap = {
                    "data": {
                        "ticker": "SPX",
                        "session_date_et": ds,
                        "snapshot_at": anchor_et.astimezone(timezone.utc).isoformat(),
                        "spot_usd": 6922.0,
                        "strikes": [
                            {"strike_usd": 6915, "net_gex_usd": -2_000_000.0},
                            {"strike_usd": 6930, "net_gex_usd": 3_000_000.0},
                        ],
                    }
                }
                service._forecast_gex_ring.append((anchor_et, now_dt, gex_snap))
                service._maybe_capture_afternoon_forecast_v2(now_dt)
                self.assertEqual(len(captured_records), 1)
                self.assertEqual(captured_records[0]["dataset"], desk.spx_forecast_v2.VERSION)
                self.assertEqual(captured_records[0]["payload"]["anchor_hm"], "13:05")
                self.assertEqual(captured_records[0]["payload"]["status"], "OK")
            finally:
                service.store.close()

    def test_afternoon_forecast_v2_repairs_single_missing_1m_bar_and_caches_repair(self) -> None:
        import spx_pulse_desk as desk

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "spx_pulse_desk.sqlite3"
            arch_dir = root / "research"
            ds = "2026-12-16"
            open_dt = datetime(2026, 12, 16, 9, 30, tzinfo=desk.ET)
            anchor_1335 = datetime(2026, 12, 16, 13, 35, tzinfo=desk.ET)
            anchor_1340 = datetime(2026, 12, 16, 13, 40, tzinfo=desk.ET)
            now_box = {"dt": (anchor_1335 + timedelta(seconds=5)).astimezone(timezone.utc)}

            captured_records = []

            class _FakeTap:
                def tap_record(self, **kwargs):
                    captured_records.append(kwargs)
                    return True

            class _FakeClient:
                def __init__(self) -> None:
                    self.calls = 0

                def spx_five_minute_bars(self, session_date_et: str) -> dict:
                    self.calls += 1
                    raw_bars = []
                    for m in range(250):  # 09:30..13:39 ET
                        t_et = open_dt + timedelta(minutes=m)
                        px = 6900.0 + m * 0.1
                        raw_bars.append({
                            "bar_at": t_et.astimezone(timezone.utc).isoformat(),
                            "open_usd": px - 0.1,
                            "high_usd": px + 0.5,
                            "low_usd": px - 0.4,
                            "close_usd": px,
                        })
                    return {"data": {"interval": "1m", "bars": raw_bars}}

            service = PulseDeskService(db_path=db_path, now_fn=lambda: now_box["dt"], archive_tap=_FakeTap())
            service.forecast_root = arch_dir
            service.session_date_et = ds
            try:
                # 09:30..13:39 ET minus 13:31 ET (minute 241), reproducing the exact 13:30-13:35 gap
                bars_1m = []
                for m in range(250):
                    if m == 241:
                        continue
                    t_et = open_dt + timedelta(minutes=m)
                    px = 6900.0 + m * 0.1
                    bars_1m.append({
                        "time": int(t_et.timestamp()),
                        "open": px - 0.1,
                        "high": px + 0.5,
                        "low": px - 0.4,
                        "close": px,
                        "volume": 50.0,
                    })
                service.bars_1m = bars_1m
                gex_snap_1335 = {
                    "data": {
                        "ticker": "SPX",
                        "session_date_et": ds,
                        "snapshot_at": anchor_1335.astimezone(timezone.utc).isoformat(),
                        "spot_usd": 6924.0,
                        "strikes": [
                            {"strike_usd": 6915, "net_gex_usd": -2_000_000.0},
                            {"strike_usd": 6930, "net_gex_usd": 3_000_000.0},
                        ],
                    }
                }
                service._forecast_gex_ring.append((anchor_1335, now_box["dt"], gex_snap_1335))

                # Offline (client=None): must NOT fabricate missing 13:31 bar
                service._maybe_capture_afternoon_forecast_v2(now_box["dt"])
                self.assertEqual(len(captured_records), 0)

                # With fake client: fetches once at 13:35, captures 13:35 OK
                fake = _FakeClient()
                service.client = fake
                service._maybe_capture_afternoon_forecast_v2(now_box["dt"])
                self.assertEqual(fake.calls, 1)
                self.assertEqual(len(captured_records), 1)
                self.assertEqual(captured_records[0]["payload"]["anchor_hm"], "13:35")
                self.assertEqual(captured_records[0]["payload"]["status"], "OK")

                # At 13:40: reuses cached repair (0 extra REST calls), captures 13:40 OK
                now_box["dt"] = (anchor_1340 + timedelta(seconds=5)).astimezone(timezone.utc)
                gex_snap_1340 = {
                    "data": {
                        "ticker": "SPX",
                        "session_date_et": ds,
                        "snapshot_at": anchor_1340.astimezone(timezone.utc).isoformat(),
                        "spot_usd": 6925.0,
                        "strikes": [
                            {"strike_usd": 6915, "net_gex_usd": -2_100_000.0},
                            {"strike_usd": 6930, "net_gex_usd": 3_200_000.0},
                        ],
                    }
                }
                service._forecast_gex_ring.append((anchor_1340, now_box["dt"], gex_snap_1340))
                service._maybe_capture_afternoon_forecast_v2(now_box["dt"])
                self.assertEqual(fake.calls, 1)
                self.assertEqual(len(captured_records), 2)
                self.assertEqual(captured_records[1]["payload"]["anchor_hm"], "13:40")
                self.assertEqual(captured_records[1]["payload"]["status"], "OK")
            finally:
                service.store.close()

    def test_watchlist_includes_new_tickers_and_pinned_spx_ws_manager(self) -> None:
        import spx_pulse_desk as desk
        from nightwatch_stream import NightwatchStreamManager

        for sym in ("SPX", "SPY", "QQQ", "IWM", "NVDA", "TSLA", "AAPL", "MSFT", "META", "AMD", "GOOGL", "AMZN", "MU", "SNDK"):
            self.assertIn(sym, desk.WATCHLIST)
        self.assertEqual(len(desk.WATCHLIST), 14)

        mkt_sent: list[dict] = []
        flow_sent: list[dict] = []
        tail_events: list[dict] = []
        idx_calls: list[tuple[str, float, str]] = []
        flow_calls: list[dict] = []

        class _FakeWS:
            def __init__(self, sink: list[dict]) -> None:
                self.sink = sink

            def send_json(self, obj: dict) -> None:
                self.sink.append(obj)

        mgr = NightwatchStreamManager(
            api_key="k",
            session_date_et="2026-12-21",
            active_ticker="SPX",
            initial_spot=6950.0,
            on_index_price=lambda tk, px, ts: idx_calls.append((tk, px, ts)),
            on_option_quote=lambda *_a: None,
            on_flow_trade=lambda p: flow_calls.append(p),
            on_tail_event=lambda ev: tail_events.append(ev),
            watchlist=desk.WATCHLIST,
            keep_spx_pinned=True,
        )
        self.assertEqual(mgr.active_ticker, "SPX")
        for sym in ("GOOGL", "AMZN", "MU", "SNDK", "QQQ"):
            self.assertIn(sym, mgr._subscribed_stock_tickers)
            self.assertIn(sym, mgr._subscribed_flow_tickers)
        self.assertIn("SPX", mgr._subscribed_flow_tickers)
        self.assertIn("SPXW", mgr._subscribed_flow_tickers)

        mgr._market_ws = _FakeWS(mkt_sent)
        mgr._flow_ws = _FakeWS(flow_sent)
        mgr._subscribed_contracts = ["SPXW261221C06950000", "SPXW261221P06950000"]
        before_contracts = list(mgr._subscribed_contracts)

        # Switching to watchlist ticker GOOGL must NOT unsubscribe SPX or emit ticker_switch
        mgr.switch_ticker("GOOGL", "2026-12-21", 195.0)
        self.assertEqual(mkt_sent, [])
        self.assertEqual(flow_sent, [])
        self.assertEqual(tail_events, [])
        self.assertEqual(mgr.active_ticker, "SPX")
        self.assertEqual(mgr._subscribed_contracts, before_contracts)
        self.assertEqual(mgr._market_epoch, 0)
        self.assertEqual(mgr._flow_epoch, 0)

        # Switching to custom ticker PLTR sends additive subscribe only
        mgr.switch_ticker("PLTR", "2026-12-21", 75.0)
        self.assertEqual(len(mkt_sent), 1)
        self.assertEqual(mkt_sent[0]["type"], "subscribe")
        self.assertEqual(mkt_sent[0]["channel"], "stock-trades")
        self.assertEqual(mkt_sent[0]["tickers"], ["PLTR"])
        self.assertEqual(len(flow_sent), 1)
        self.assertEqual(flow_sent[0]["type"], "subscribe")
        self.assertEqual(flow_sent[0]["channel"], "flow")
        self.assertEqual(flow_sent[0]["tickers"], ["PLTR"])
        self.assertEqual(tail_events, [])

        # Dispatch non-SPX stock trade & flow: must reach on_index_price/on_flow_trade, NOT tail_cb
        now_iso = "2026-12-21T15:00:00+00:00"
        mgr._dispatch_message(
            "market",
            {"channel": "stock-trades", "data": {"ticker": "GOOGL", "price_usd": 196.25, "timestamp": now_iso}},
        )
        mgr._dispatch_message(
            "flow",
            {"channel": "flow", "data": {"ticker": "MU", "contract_symbol": "MU261225C00110000", "premium_usd": 120000}},
        )
        self.assertEqual(len(idx_calls), 1)
        self.assertEqual(idx_calls[0][0], "GOOGL")
        self.assertEqual(len(flow_calls), 1)
        self.assertEqual(tail_events, [])

        # Dispatch SPX index & SPXW flow: MUST reach tail_cb with active_ticker="SPX"
        mgr._dispatch_message(
            "market",
            {"channel": "index-price", "data": {"ticker": "SPX", "index_points": 6952.5, "as_of": now_iso}},
        )
        mgr._dispatch_message(
            "flow",
            {"channel": "flow", "data": {"ticker": "SPXW", "contract_symbol": "SPXW261221C06955000", "premium_usd": 200000}},
        )
        self.assertEqual(len(tail_events), 2)
        self.assertEqual(tail_events[0]["domain"], "index")
        self.assertEqual(tail_events[0]["active_ticker"], "SPX")
        self.assertEqual(tail_events[1]["domain"], "flow")
        self.assertEqual(tail_events[1]["active_ticker"], "SPX")

    def test_multi_ticker_live_background_and_offline_context_switch(self) -> None:
        import io
        import spx_pulse_desk as desk

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "desk_mt.sqlite3"
            sess = "2026-12-21"
            t0 = datetime(2026, 12, 21, 10, 30, 0, tzinfo=desk.ET)
            t1 = datetime(2026, 12, 21, 10, 31, 5, tzinfo=desk.ET)
            t1_bar = datetime(2026, 12, 21, 10, 31, 10, tzinfo=desk.ET)

            radar_events: list[dict] = []

            class _FakeRadar:
                day = sess

                def ingest(self, ev: dict) -> None:
                    radar_events.append(ev)

                def reset(self) -> None:
                    radar_events.append({"reset": True})

                latest = {"status": "OK"}

            class _FakeClient:
                _key = "k"
                _coordinator = None
                monthly_remaining = 50000

                def __init__(self) -> None:
                    self.stock_bars_called = 0

                def discover(self):
                    return {"data": {"quota": {"monthly_remaining": 50000}, "user": {"access_scope": ["data-api:read"]}}}

                def stock_bars(self, *a, **kw):
                    self.stock_bars_called += 1
                    raise AssertionError("stock_bars must not be called in live backfill")

                def index_price_now(self, *a, **kw):
                    return {"data": {}}

                def get(self, *a, **kw):
                    return {"data": {}}

            svc = PulseDeskService(db_path=db_path, now_fn=lambda: t1.astimezone(timezone.utc))
            svc.radar = _FakeRadar()
            svc.ws_manager = MagicMock(keep_spx_pinned=True)
            fake_client = _FakeClient()
            svc.client = fake_client
            try:
                with patch("spx_pulse_desk._latest_trading_date_et", return_value=sess), \
                     patch("spx_pulse_desk.dealer_gex_live", return_value=({"data": {"ticker": "SPX", "spot_usd": 6950.0, "summary": {"total_gex_usd": 1e6}, "strikes": []}}, '"e-spx"', 50000)), \
                     patch("spx_pulse_desk.flow_ticker_bars", return_value={"data": []}):
                    svc.session_date_et = sess
                    svc._live_session_date = sess
                    svc.ticker = "SPX"

                    # While viewing SPX, ingest ticks & flow for SPX + GOOGL, AMZN, MU, SNDK
                    svc.ingest_index_price("SPX", 6950.0, t0.isoformat(), now_utc=t0)
                    for tk, px, occ in (
                        ("GOOGL", 195.5, "GOOGL261225C00195000"),
                        ("AMZN", 225.0, "AMZN261225C00225000"),
                        ("MU", 108.2, "MU261225C00110000"),
                        ("SNDK", 42.1, "SNDK261225C00042000"),
                    ):
                        svc.ingest_index_price(tk, px, t0.isoformat(), now_utc=t0)
                        svc.ingest_flow_trade(
                            {
                                "aggregate_id": f"agg-{tk}-1",
                                "occurred_at": t0.isoformat(),
                                "contract_symbol": occ,
                                "side": "ASK",
                                "premium_usd": 75000.0,
                                "contracts": 100,
                            },
                            now_utc=t0,
                        )
                    # Persist completed 10:30 minute bars across all background tickers
                    svc._maybe_refresh_sibling_bars(t1)
                    for tk, expected_px in (("GOOGL", 195.5), ("AMZN", 225.0), ("MU", 108.2), ("SNDK", 42.1)):
                        saved = svc.store.load_bars_1m(sess, ticker=tk)
                        self.assertEqual(len(saved), 1, f"{tk} bar should be persisted")
                        self.assertAlmostEqual(saved[0]["close"], expected_px)

                    # Switch UI view to GOOGL: live bars & flow are immediately present, 0 REST stock_bars calls
                    st_goog = svc.switch_context(fake_client, "GOOGL", sess)
                    self.assertEqual(st_goog["ticker"], "GOOGL")
                    self.assertEqual(len(st_goog["bars_1m"]), 1)
                    self.assertAlmostEqual(st_goog["bars_1m"][0]["close"], 195.5)
                    self.assertEqual(len(st_goog["flow_bars_1m"]), 1)
                    self.assertEqual(fake_client.stock_bars_called, 0)
                    # Radar must NOT have been reset by ticker switch
                    self.assertFalse(any("reset" in ev for ev in radar_events))

                    # While viewing GOOGL, ingest SPX tick, SPXW option quotes, SPXW flow, and radar event
                    svc.ingest_index_price("SPX", 6955.0, t1_bar.isoformat(), now_utc=t1_bar)
                    svc.ingest_option_quote(
                        {"contract_symbol": "SPXW261221C06955000", "bid_usd": 12.0, "ask_usd": 12.4, "quoted_at": t1_bar.isoformat()},
                        now_utc=t1_bar,
                    )
                    svc.ingest_option_quote(
                        {"contract_symbol": "SPXW261221P06955000", "bid_usd": 11.6, "ask_usd": 12.0, "quoted_at": t1_bar.isoformat()},
                        now_utc=t1_bar,
                    )
                    svc.ingest_flow_trade(
                        {
                            "aggregate_id": "agg-spx-1",
                            "occurred_at": t1_bar.isoformat(),
                            "contract_symbol": "SPXW261221C06955000",
                            "side": "ASK",
                            "premium_usd": 150000.0,
                            "contracts": 120,
                        },
                        now_utc=t1_bar,
                    )
                    svc.tap_research({"domain": "index", "ticker": "SPX", "active_ticker": "SPX", "session_date_et": sess})
                    self.assertEqual(len(radar_events), 1)
                    self.assertEqual(radar_events[0]["ticker"], "SPX")

                    # SPX live ticker for Forecast V2 remains active even while UI is on GOOGL
                    live_fc = svc.get_forecast_v2_live_ticker()
                    self.assertIsNotNone(live_fc)
                    self.assertAlmostEqual(live_fc["spot"], 6955.0)

                    # /api/exit-pair serves fresh SPXW quotes even while UI is on GOOGL
                    cls = make_http_handler(svc)
                    h = object.__new__(cls)
                    h.path = "/api/exit-pair?symbol=SPXW261221C06955000&symbol=SPXW261221P06955000"
                    h.client_address = ("127.0.0.1", 12345)
                    h.request_version = "HTTP/1.1"
                    h.command = "GET"
                    h.headers = {}
                    h.wfile = io.BytesIO()
                    status_box = {"code": 0}
                    h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                    h.send_header = lambda k, v: None
                    h.end_headers = lambda: None
                    h.do_GET()
                    self.assertEqual(status_box["code"], 200)

                    # Switch back to SPX: both 10:30 and 10:31 bars + SPX flow are intact
                    st_spx = svc.switch_context(fake_client, "SPX", sess)
                    self.assertEqual(st_spx["ticker"], "SPX")
                    self.assertEqual(len(st_spx["bars_1m"]), 2)
                    self.assertAlmostEqual(st_spx["bars_1m"][-1]["close"], 6955.0)
                    self.assertEqual(len(st_spx["flow_bars_1m"]), 1)

                    # Offline mode (client=None): /api/context switches cleanly using local SQLite
                    svc.offline_mode = True
                    svc.client = None
                    h_off = object.__new__(cls)
                    body = json.dumps({"ticker": "MU", "session_date_et": sess}).encode("utf-8")
                    h_off.path = "/api/context"
                    h_off.client_address = ("127.0.0.1", 12345)
                    h_off.request_version = "HTTP/1.1"
                    h_off.command = "POST"
                    h_off.headers = {"Content-Length": str(len(body))}
                    h_off.rfile = io.BytesIO(body)
                    h_off.wfile = io.BytesIO()
                    off_code = {"code": 0}
                    h_off.send_response = lambda c, m=None: off_code.__setitem__("code", int(c))
                    h_off.send_header = lambda k, v: None
                    h_off.end_headers = lambda: None
                    h_off.do_POST()
                    self.assertEqual(off_code["code"], 200)
                    off_res = json.loads(h_off.wfile.getvalue().decode("utf-8"))
                    self.assertEqual(off_res["ticker"], "MU")
                    self.assertEqual(off_res["bars_1m"], 1)
            finally:
                svc.store.close()

    def test_17_stock_trades_traded_at_numeric_ts_and_drop_reasons(self) -> None:
        from spx_pulse_desk import _parse_ts

        sess = "2026-12-21"
        base_dt = datetime(2026, 12, 21, 10, 30, 0, tzinfo=ET).astimezone(timezone.utc)
        base_iso = base_dt.isoformat().replace("+00:00", "Z")
        base_sec = int(base_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "stk_ts.sqlite3")
            try:
                svc.session_date_et = sess
                svc._live_session_date = sess
                svc.mode = "LIVE"
                svc.ticker = "SPX"

                mgr = NightwatchStreamManager(
                    api_key="dummy",
                    session_date_et=sess,
                    active_ticker="SPX",
                    initial_spot=6950.0,
                    on_index_price=lambda tk, px, ts: svc.ingest_index_price(tk, px, ts, now_utc=base_dt + timedelta(seconds=1)),
                    on_option_quote=lambda _q: None,
                    on_flow_trade=lambda _f: None,
                    on_status=svc.update_ws_status,
                    watchlist=("SPX", "QQQ", "NVDA"),
                    keep_spx_pinned=True,
                )

                # 1) Live Nightwatch stock-trades schema uses `traded_at`
                mgr._dispatch_message(
                    "market",
                    {
                        "channel": "stock-trades",
                        "data": {
                            "ticker": "QQQ",
                            "price_usd": 676.15,
                            "size_shares": 100,
                            "condition": 115,
                            "traded_at": base_iso,
                        },
                    },
                )
                self.assertEqual(
                    mgr._status.get("stock_trade_keys"),
                    ["condition", "price_usd", "size_shares", "ticker", "traded_at"],
                )
                self.assertEqual(len(svc.sibling_bars_1m), 1)
                self.assertAlmostEqual(svc.sibling_bars_1m[0]["close"], 676.15)
                self.assertEqual(len(svc._live_states["QQQ"]["bars_1m"]), 1)
                self.assertIn("QQQ", svc._tick_latency_ms)

                # 2) Numeric epoch timestamps (s, ms, us, ns) as int & numeric str
                for raw_val in (
                    base_sec,
                    base_sec * 1000,
                    base_sec * 1_000_000,
                    base_sec * 1_000_000_000,
                    str(base_sec),
                    str(base_sec * 1000),
                    str(base_sec * 1_000_000),
                    str(base_sec * 1_000_000_000),
                ):
                    self.assertEqual(_parse_ts(raw_val), base_dt, f"Failed _parse_ts for {raw_val!r}")

                mgr._dispatch_message(
                    "market",
                    {
                        "channel": "stock-trades",
                        "data": {
                            "ticker": "NVDA",
                            "price_usd": 142.50,
                            "traded_at": base_sec * 1000,
                        },
                    },
                )
                self.assertEqual(len(svc._live_states["NVDA"]["bars_1m"]), 1)
                self.assertAlmostEqual(svc._live_states["NVDA"]["bars_1m"][0]["close"], 142.50)

                # 3) Rejected timestamps populate drop reason diagnostics without relaxing guards
                now_ref = base_dt + timedelta(seconds=1)
                svc.ingest_index_price("NVDA", 142.6, None, now_utc=now_ref)
                svc.ingest_index_price("NVDA", 142.6, "2026-12-21T10:30:00", now_utc=now_ref)
                midnight_ref = datetime(2026, 12, 21, 0, 0, 2, tzinfo=ET).astimezone(timezone.utc)
                svc.ingest_index_price("NVDA", 142.6, (midnight_ref - timedelta(seconds=5)).isoformat(), now_utc=midnight_ref)
                svc.ingest_index_price("NVDA", 142.6, (base_dt - timedelta(seconds=20)).isoformat(), now_utc=now_ref)
                svc.ingest_index_price("NVDA", 142.6, (base_dt + timedelta(seconds=20)).isoformat(), now_utc=now_ref)
                svc.ingest_index_price("NVDA", -1.0, base_iso, now_utc=now_ref)

                with patch("spx_pulse_desk.datetime") as mock_dt:
                    mock_dt.now.return_value = now_ref
                    mock_dt.side_effect = lambda *a, **kw: datetime(*a, **kw)
                    st = svc.get_state()
                bh = st["bar_health"]
                self.assertEqual(bh["dropped_tick_reasons"].get("missing_ts"), 2)
                self.assertEqual(bh["dropped_tick_reasons"].get("wrong_session"), 1)
                self.assertEqual(bh["dropped_tick_reasons"].get("stale_or_future"), 2)
                self.assertEqual(bh["dropped_tick_reasons"].get("invalid_price"), 1)
                self.assertEqual(bh["last_dropped_tick"]["ticker"], "NVDA")
                self.assertEqual(bh["last_dropped_tick"]["reason"], "invalid_price")
                self.assertEqual(st["ws_status"]["stock_trade_keys"], ["condition", "price_usd", "size_shares", "ticker", "traded_at"])
            finally:
                svc.store.close()

    def test_18_index_rejects_outer_ts_and_conflicting_fields_and_health_throttle_after_enqueue(self) -> None:
        sess = "2026-12-22"
        now_dt = datetime(2026, 12, 22, 15, 30, 0, tzinfo=timezone.utc)
        now_iso = now_dt.isoformat().replace("+00:00", "Z")
        stale_iso = (now_dt - timedelta(minutes=20)).isoformat().replace("+00:00", "Z")

        with tempfile.TemporaryDirectory() as tmpdir:
            svc = PulseDeskService(db_path=Path(tmpdir) / "idx_guard.sqlite3")
            try:
                svc.session_date_et = sess
                svc._live_session_date = sess
                svc.mode = "LIVE"
                svc.ticker = "SPX"
                svc.spot = 7000.0
                recentered: list[float] = []

                mgr = NightwatchStreamManager(
                    api_key="dummy",
                    session_date_et=sess,
                    active_ticker="SPX",
                    initial_spot=7000.0,
                    on_index_price=lambda tk, px, ts: svc.ingest_index_price(tk, px, ts, now_utc=now_dt),
                    on_option_quote=lambda _q: None,
                    on_flow_trade=lambda _f: None,
                    on_status=svc.update_ws_status,
                    watchlist=("SPX", "QQQ"),
                    keep_spx_pinned=True,
                )
                mgr.update_center_spot = lambda px: recentered.append(px)  # type: ignore[method-assign]

                with patch("nightwatch_stream.datetime") as mock_ns_dt:
                    mock_ns_dt.now.return_value = now_dt
                    mock_ns_dt.fromisoformat.side_effect = datetime.fromisoformat
                    mock_ns_dt.fromtimestamp.side_effect = datetime.fromtimestamp

                    # P1 #1 Case A: SPX with NO inner ts, only fresh outer msg["timestamp"]
                    mgr._dispatch_message(
                        "market",
                        {
                            "channel": "index-price",
                            "timestamp": now_iso,
                            "data": {"ticker": "SPX", "price_usd": 7100.0},
                        },
                    )
                    self.assertEqual(svc.spot, 7000.0)
                    self.assertEqual(recentered, [])
                    self.assertEqual(svc._dropped_tick_reasons.get("missing_ts"), 1)

                    # P1 #1 Case B: SPX with stale as_of (-20m) and fresh traded_at
                    mgr._dispatch_message(
                        "market",
                        {
                            "channel": "index-price",
                            "data": {"ticker": "SPX", "price_usd": 7200.0, "as_of": stale_iso, "traded_at": now_iso},
                        },
                    )
                    self.assertEqual(svc.spot, 7000.0)
                    self.assertEqual(recentered, [])
                    self.assertEqual(svc._dropped_tick_reasons.get("missing_ts"), 2)
                    self.assertEqual(mgr._status.get("conflicting_ts_count"), 1)

                    # P1 #1 Case C: SPX with valid inner as_of is accepted and recenters
                    mgr._dispatch_message(
                        "market",
                        {
                            "channel": "index-price",
                            "data": {"ticker": "SPX", "price_usd": 7015.5, "as_of": now_iso},
                        },
                    )
                    self.assertAlmostEqual(svc.spot, 7015.5)
                    self.assertEqual(recentered, [7015.5])

                    # P1 #1 Case D: stock-trades with conflicting traded_at vs as_of is rejected
                    mgr._dispatch_message(
                        "market",
                        {
                            "channel": "stock-trades",
                            "data": {"ticker": "QQQ", "price_usd": 650.0, "traded_at": now_iso, "as_of": stale_iso},
                        },
                    )
                    self.assertEqual(len(svc.sibling_bars_1m), 0)
                    self.assertEqual(mgr._status.get("conflicting_ts_count"), 2)

                # P2 #1: update_ws_status must NOT advance throttle window when enqueue returns False
                calls: list[str] = []
                fake_tap = MagicMock()
                fake_tap.tap_stream_health.side_effect = [False, True, True]
                svc.archive_tap = fake_tap
                svc.now_fn = lambda: now_dt
                status_disc = {"market_ws": "DISCONNECTED", "flow_ws": "CONNECTED", "active_ticker": "SPX", "last_error": "drop"}
                svc.update_ws_status(status_disc)
                svc.update_ws_status(status_disc)  # must retry immediately because first returned False
                svc.update_ws_status(status_disc)  # must be throttled now that second returned True
                self.assertEqual(fake_tap.tap_stream_health.call_count, 2)
                _ = calls
            finally:
                svc.store.close()

    def test_flow_overview_http_and_state_extensions(self) -> None:
        import json
        import threading
        from http.server import ThreadingHTTPServer
        from urllib.request import urlopen
        from spx_pulse_desk import make_http_handler

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "spx_pulse_desk.sqlite3"
            base_dt = datetime(2026, 12, 3, 9, 45, 0, tzinfo=ET)
            now_dt = (base_dt + timedelta(seconds=30)).astimezone(timezone.utc)
            svc = PulseDeskService(db_path=db_path, now_fn=lambda: now_dt)
            try:
                t_0930 = int(datetime(2026, 12, 3, 9, 30, 0, tzinfo=ET).timestamp())
                with svc._lock:
                    svc.mode = "LIVE"
                    svc.ticker = "SPX"
                    svc.session_date_et = "2026-12-03"
                    svc._manual_historical = False
                    svc.spot = 7421.04
                    svc._last_spot_ts = now_dt
                    svc.bars_1m = [
                        {"time": t_0930, "open": 7410.0, "high": 7425.0, "low": 7405.0, "close": 7420.0, "volume": 0.0},
                        {"time": t_0930 + 60, "open": 7420.0, "high": 7424.0, "low": 7418.0, "close": 7421.04, "volume": 0.0},
                    ]
                    svc.sibling_bars_1m = [
                        {"time": t_0930 + 60, "open": 635.0, "high": 637.0, "low": 634.5, "close": 636.57, "volume": 0.0},
                    ]
                    svc._last_sibling_ts = now_dt
                    svc.gex_live = {
                        "generated_at": now_dt.isoformat(),
                        "spot_usd": 7421.04,
                        "summary": {"total_gex_usd": 1e8, "king_strike_usd": 7420.0},
                        "strikes": [{"rank": 1, "strike_usd": 7420.0, "net_gex_usd": 1e8, "node_type": "king"}],
                    }
                    svc.cached_flow_orders = [
                        {"ts_utc": (base_dt + timedelta(seconds=5)).astimezone(timezone.utc).isoformat(), "contract_symbol": "SPXW261203C07420000", "right": "C", "strike": 7420.0, "side": "A", "premium_usd": 25_000.0, "contracts": 10, "has_sweep": True, "is_0dte": True},
                        {"ts_utc": (base_dt + timedelta(seconds=10)).astimezone(timezone.utc).isoformat(), "contract_symbol": "SPXW261203C07420000", "right": "C", "strike": 7420.0, "side": "AA", "premium_usd": 35_000.0, "contracts": 14, "has_sweep": True, "is_0dte": True},
                        {"ts_utc": (base_dt + timedelta(seconds=15)).astimezone(timezone.utc).isoformat(), "contract_symbol": "SPXW261203C07425000", "right": "C", "strike": 7425.0, "side": "A", "premium_usd": 20_000.0, "contracts": 8, "has_sweep": False, "is_0dte": True},
                        {"ts_utc": (base_dt + timedelta(seconds=20)).astimezone(timezone.utc).isoformat(), "contract_symbol": "SPXW261203P07415000", "right": "P", "strike": 7415.0, "side": "B", "premium_usd": 15_000.0, "contracts": 6, "has_sweep": False, "is_0dte": True},
                    ]
                with patch("spx_pulse_desk._latest_trading_date_et", return_value="2026-12-03"):
                    st = svc.get_state()
                    self.assertTrue(st["intraday_refs"]["available"])
                    self.assertAlmostEqual(st["intraday_refs"]["or30_high"], 7425.0)
                    self.assertAlmostEqual(st["intraday_refs"]["or30_low"], 7405.0)
                    hud_map = {r["ticker"]: r for r in st["watchlist_spots"]}
                    self.assertAlmostEqual(hud_map["SPX"]["price"], 7421.04)
                    self.assertAlmostEqual(hud_map["QQQ"]["price"], 636.57)
                    self.assertTrue(hud_map["QQQ"]["fresh"])
                    self.assertEqual(st["flow_badge"]["total_count_5m"], 4)
                    self.assertEqual(st["flow_badge"]["side_coverage"], "TWO_SIDED")
                    self.assertIsNotNone(st["gex_diag"]["snapshot_et"])

                    server = ThreadingHTTPServer(("127.0.0.1", 0), make_http_handler(svc))
                    port = server.server_address[1]
                    th = threading.Thread(target=server.serve_forever, daemon=True)
                    th.start()
                    try:
                        with urlopen(f"http://127.0.0.1:{port}/api/flow-overview?window=5m&min_prem=10000&only_sweep=1", timeout=5) as resp:
                            self.assertEqual(resp.status, 200)
                            payload = json.loads(resp.read().decode("utf-8"))
                        self.assertEqual(payload["filtered_count"], 2)
                        self.assertEqual(payload["side_coverage"], "TWO_SIDED")
                        self.assertEqual(payload["summary"]["call_count"], 2)
                    finally:
                        server.shutdown()
                        server.server_close()
                        th.join(timeout=2)
            finally:
                svc.store.close()

    def test_warm_volatility_once_lifecycle_guards_and_backoff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "desk_vol_warm.sqlite3"
            now = datetime(2026, 12, 3, 10, 0, 0, tzinfo=ET).astimezone(timezone.utc)
            svc = PulseDeskService(db_path=db_path, now_fn=lambda: now)
            try:
                svc.mode = "LIVE"
                svc.ticker = "SPX"
                svc.session_date_et = "2026-12-03"
                svc.offline_mode = False
                svc._manual_historical = False

                api = MagicMock()
                api.monthly_remaining = 10000
                calls: list[str] = []

                def _ok_get(path: str) -> dict:
                    calls.append(path)
                    if "iv-rank" in path:
                        return {"data": {"ticker": "SPX", "iv_rank": 35.0}}
                    if "term-structure" in path:
                        return {"data": {"nodes": [{"expiry": "2026-12-04", "implied_vol_pct": 0.22}]}}
                    if "stats" in path:
                        return {"data": {"iv_pct": 0.21, "rv_pct": 0.18}}
                    return {"data": None}

                api.get.side_effect = _ok_get

                # Guard checks: None client, offline_mode, non-LIVE, _manual_historical, low quota
                self.assertFalse(svc.warm_volatility_once(None))
                svc.offline_mode = True
                self.assertFalse(svc.warm_volatility_once(api))
                svc.offline_mode = False
                svc.mode = "DEMO"
                self.assertFalse(svc.warm_volatility_once(api))
                svc.mode = "LIVE"
                svc._manual_historical = True
                self.assertFalse(svc.warm_volatility_once(api))
                svc._manual_historical = False
                api.monthly_remaining = 500
                self.assertFalse(svc.warm_volatility_once(api))
                self.assertEqual(calls, [])

                # Initial LIVE warm-up populates cache
                api.monthly_remaining = 10000
                self.assertTrue(svc.warm_volatility_once(api))
                self.assertEqual(len(calls), 3)
                cached = svc.store.load_vol_cache("SPX", "2026-12-03")
                self.assertIsNotNone(cached)
                self.assertEqual(cached["iv_rank"]["iv_rank"], 35.0)
                self.assertFalse(cached["postmarket"])

                # Same session/phase repeat hits cache with 0 REST
                now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=ET).astimezone(timezone.utc)
                self.assertFalse(svc.warm_volatility_once(api))
                self.assertEqual(len(calls), 3)

                # Postmarket rollover warms once more, then hits cache
                now = datetime(2026, 12, 3, 16, 10, 0, tzinfo=ET).astimezone(timezone.utc)
                self.assertTrue(svc.warm_volatility_once(api))
                self.assertEqual(len(calls), 6)
                self.assertTrue(svc.store.load_vol_cache("SPX", "2026-12-03")["postmarket"])
                now = datetime(2026, 12, 3, 16, 30, 0, tzinfo=ET).astimezone(timezone.utc)
                self.assertFalse(svc.warm_volatility_once(api))
                self.assertEqual(len(calls), 6)

                # Next trading day rollover: all-empty failure does NOT poison cache & respects cooldown
                svc.session_date_et = "2026-12-04"
                now = datetime(2026, 12, 4, 9, 45, 0, tzinfo=ET).astimezone(timezone.utc)
                api.get.side_effect = lambda p: (_ for _ in ()).throw(RuntimeError("transient error"))
                self.assertFalse(svc.warm_volatility_once(api, retry_cooldown_sec=300.0))
                self.assertIsNone(svc.store.load_vol_cache("SPX", "2026-12-04"))

                # Within cooldown: 0 REST calls
                api.get.side_effect = _ok_get
                calls.clear()
                now = datetime(2026, 12, 4, 9, 46, 0, tzinfo=ET).astimezone(timezone.utc)
                self.assertFalse(svc.warm_volatility_once(api, retry_cooldown_sec=300.0))
                self.assertEqual(calls, [])

                # After cooldown passes: succeeds and caches
                now = datetime(2026, 12, 4, 9, 51, 0, tzinfo=ET).astimezone(timezone.utc)
                self.assertTrue(svc.warm_volatility_once(api, retry_cooldown_sec=300.0))
                self.assertEqual(len(calls), 3)
                self.assertIsNotNone(svc.store.load_vol_cache("SPX", "2026-12-04"))

                # Pre-existing poisoned all-empty cache row does not block refresh
                svc.store.save_vol_cache("SPX", "2026-12-07", {
                    "ticker": "SPX",
                    "iv_rank": None,
                    "stats": None,
                    "term_structure": [],
                    "received_at_utc": datetime(2026, 12, 7, 9, 40, 0, tzinfo=ET).astimezone(timezone.utc).isoformat(),
                    "postmarket": False,
                })
                svc.session_date_et = "2026-12-07"
                now = datetime(2026, 12, 7, 9, 45, 0, tzinfo=ET).astimezone(timezone.utc)
                calls.clear()
                self.assertTrue(svc.warm_volatility_once(api, retry_cooldown_sec=300.0))
                self.assertEqual(len(calls), 3)
                self.assertEqual(svc.store.load_vol_cache("SPX", "2026-12-07")["iv_rank"]["iv_rank"], 35.0)
            finally:
                svc.store.close()


if __name__ == "__main__":
    unittest.main()
