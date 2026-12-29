"""Offline mocked unit tests for EOD Watchlist & Tracked-Stock Diagnostic Card."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from fractions import Fraction as F
from pathlib import Path
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

from equity_swing.alpaca_client import DEFAULT_HEADROOM_PCT, AlpacaDataClient
from equity_swing.calendar import session_for, trading_days_between
from equity_swing.data import ET, Bar
from equity_swing.data_adapter import AlpacaBudgetCoordinator
from equity_swing.eod_watchlist import (
    DEFAULT_DISCLAIMER,
    build_eod_watchlist,
    diagnose_breakout,
    evaluate_macro,
    event_from_eod_watchlist,
    extract_risk_tag,
    render_eod_launchd_plist,
    resolve_default_target_date,
)
from equity_swing.notify import DISCORD_CHANNEL_LABEL, EquitySwingNotifier, build_discord_payload
from equity_swing.snapshot import Unverified
from equity_swing.universe import UniverseMember, load_universe

_MOCK_HOOK = "https://discord.com/api/webhooks/" + "888888888888888888/mock_eod_token"


def _bar_dict(dt_et: datetime, o: str, h: str, l: str, c: str, v: int) -> dict:
    return {
        "t": dt_et.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "o": o, "h": h, "l": l, "c": c, "v": v,
    }


def _ready_bo_days() -> tuple[Bar, ...]:
    # Based on the TC-30 golden breakout base (150 days, ADR ~4.19%, lengths=(6,9,10,11,12)).
    rows = []
    for i in range(1, 143):
        low = F(70) if i == 130 else F("96.5")
        rows.append(Bar(F(100), F("102.5"), low, F(100), 400_000))
    lows = [F(100), F(100), F(100), F("100.4"), F("100.4"), F("100.4"), F("100.8"), F("100.8")]
    for l in lows:
        rows.append(Bar(F(101), F("101.5"), l, F(101), 300_000))
    return tuple(rows)


class EodWatchlistTests(unittest.TestCase):
    def test_expanded_universe_is_clean_and_large(self) -> None:
        members, meta = load_universe()
        self.assertGreaterEqual(len(members), 100)
        syms = {m.symbol for m in members}
        self.assertNotIn("QQQ", syms)
        self.assertIn("PANW", syms)
        self.assertIn("WING", syms)
        self.assertIn("ENOV", syms)
        self.assertTrue(meta["survivorship_bias_disclosed"])
        self.assertFalse(meta["pit_verified"])

    def test_evaluate_macro_divergence_keeps_qqq_primary_gate(self) -> None:
        up = tuple(F(100 + i) for i in range(160))
        down = tuple(F(300 - i) for i in range(160))
        macro = evaluate_macro({"QQQ": up, "SPY": down, "IWM": down})
        self.assertEqual(macro["primary_regime"], "RISK_ON")
        self.assertTrue(macro["diverged"])
        self.assertIn("信号不一致", macro["summary_zh"])
        self.assertIn("SPY 10日线低于20日线", macro["summary_zh"])
        self.assertIn("仅诊断", macro["summary_zh"])

        unknown = evaluate_macro({"QQQ": (F(100),), "SPY": up, "IWM": up})
        self.assertEqual(unknown["primary_regime"], "UNKNOWN")

    def test_diagnose_breakout_all_buckets(self) -> None:
        ready = _ready_bo_days()
        adr_ready = sum((F(b.h, b.l) - 1 for b in ready[-20:]), F(0)) / 20
        d_ready = diagnose_breakout(ready, adr_ready)
        self.assertEqual(d_ready["status"], "READY_NEAR_PIVOT")
        self.assertEqual(d_ready["pivot"], F("102.5"))
        self.assertGreater(d_ready["dist_pct"], F(0))

        # Fresh breakout (just above 102.5 pivot, <= 5% above pivot and <= 1.5*ADR above SMA10).
        fresh = ready[:-1] + (Bar(F(101), F(104), F(101), F("103.5"), 600_000),)
        d_fresh = diagnose_breakout(fresh, adr_ready)
        self.assertEqual(d_fresh["status"], "BREAKOUT_FRESH")

        # Extended breakout (> 5% above pivot / far from SMA10).
        ext = ready[:-1] + (Bar(F(105), F(120), F(105), F(118), 900_000),)
        d_ext = diagnose_breakout(ext, adr_ready)
        self.assertEqual(d_ext["status"], "BREAKOUT_EXTENDED")

        # Deep pullback (> 25% off 20d high while keeping prior leg and SMA10 >= SMA20).
        dp = list(ready)
        for idx in range(-6, -1):
            dp[idx] = Bar(F(108), F(120), F(107), F(109), 400_000)
        dp[-1] = Bar(F(89), F(100), F(88), F(89), 500_000)  # 89 < 0.75 * 120 = 90 while SMA10 > SMA20
        d_dp = diagnose_breakout(tuple(dp), F(6, 100))
        self.assertEqual(d_dp["status"], "DEEP_PULLBACK")

        # No higher lows on last 10 days (same lows with higher volume so contraction fails).
        nhl = list(ready)
        for idx in range(-10, 0):
            nhl[idx] = Bar(F(101), F("101.5"), F(100), F(101), 500_000)
        d_nhl = diagnose_breakout(tuple(nhl), adr_ready)
        self.assertEqual(d_nhl["status"], "NO_HIGHER_LOWS")

        # Building base: ready lows/trend/leg intact, but volume expands (no dry-up).
        bb = list(ready)
        for idx in range(-5, 0):
            bb[idx] = Bar(F(101), F("101.5"), bb[idx].l, F(101), 700_000)
        d_bb = diagnose_breakout(tuple(bb), adr_ready)
        self.assertEqual(d_bb["status"], "BUILDING_BASE")

        # No prior leg (flat 150 days).
        flat = tuple(Bar(F(100), F(101), F(99), F(100), 500_000) for _ in range(150))
        self.assertEqual(diagnose_breakout(flat, F(2, 100))["status"], "NO_PRIOR_LEG")

        # Below trend (SMA10 < SMA20 with a prior leg).
        bt = list(ready)
        for idx in range(-10, 0):
            bt[idx] = Bar(F(95), F(96), F(94), F(95), 400_000)
        self.assertEqual(diagnose_breakout(tuple(bt), F(4, 100))["status"], "BELOW_TREND")

    def test_extract_risk_tag(self) -> None:
        self.assertEqual(extract_risk_tag(("Company receives buyout rumor from PE firm",)), "有收购/并购消息，注意核实")
        self.assertEqual(extract_risk_tag(("Announces $200M secondary offering",)), "有增发/财报事件，注意波动")
        self.assertIsNone(extract_risk_tag(("Analyst maintains neutral rating",)))
        self.assertIsNone(extract_risk_tag(()))

    def test_end_to_end_watchlist_card_and_launchd(self) -> None:
        target = date(2026, 12, 28)
        sessions = trading_days_between(target - timedelta(days=275), target)
        ready_bars = _ready_bo_days()
        # Pad/align to exact len(sessions)
        pad_n = len(sessions) - len(ready_bars)
        full_ready = (Bar(F(100), F("102.5"), F("96.5"), F(100), 400_000),) * max(0, pad_n) + ready_bars
        full_ready = full_ready[-len(sessions):]
        full_flat = (Bar(F(50), F(51), F(49), F(50), 500_000),) * len(sessions)
        full_ext = full_ready[:-1] + (Bar(F(105), F(120), F(105), F(118), 900_000),)

        seen_ends: list[str] = []

        def _tx(url: str, headers: dict, timeout_s: float):
            if "/v1beta1/news" in url:
                sym = parse_qs(urlparse(url).query)["symbols"][0]
                if sym == "EXT1":
                    return 200, {}, {"news": [{"headline": "EXT1 faces takeover rumor"}]}
                return 200, {}, {"news": []}
            qs = parse_qs(urlparse(url).query)
            seen_ends.append(qs["end"][0])
            syms = qs["symbols"][0].split(",")
            bars_out = {}
            for s in syms:
                if s == "QQQ":
                    series = [_bar_dict(ss.start, str(300 + i), str(302 + i), str(299 + i), str(301 + i), 1_000_000) for i, ss in enumerate(sessions)]
                elif s in ("SPY", "IWM"):
                    series = [_bar_dict(ss.start, str(500 - i), str(502 - i), str(499 - i), str(500 - i), 1_000_000) for i, ss in enumerate(sessions)]
                elif s == "RDY1":
                    series = [_bar_dict(ss.start, str(float(b.o)), str(float(b.h)), str(float(b.l)), str(float(b.c)), b.v) for ss, b in zip(sessions, full_ready)]
                elif s == "EXT1":
                    series = [_bar_dict(ss.start, str(float(b.o)), str(float(b.h)), str(float(b.l)), str(float(b.c)), b.v) for ss, b in zip(sessions, full_ext)]
                else:
                    series = [_bar_dict(ss.start, str(float(b.o)), str(float(b.h)), str(float(b.l)), str(float(b.c)), b.v) for ss, b in zip(sessions, full_flat)]
                bars_out[s] = series
            return 200, {}, {"bars": bars_out, "next_page_token": None}

        with tempfile.TemporaryDirectory() as tmp:
            st = Path(tmp) / "wl_state"
            client = AlpacaDataClient(
                feed="sip",
                budget=AlpacaBudgetCoordinator(st / "budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT),
                credentials_resolver=lambda: ("k", "s"),
                transport=_tx,
                rss_bytes_fn=lambda: 1024,
            )
            uni = (
                UniverseMember("US:NASDAQ:RDY1", "RDY1", "NASDAQ"),
                UniverseMember("US:NASDAQ:EXT1", "EXT1", "NASDAQ"),
                UniverseMember("US:NASDAQ:FLT1", "FLT1", "NASDAQ"),
            )
            target_close = session_for(target).close
            # SIP embargo guard rejects requests within 20m of session close with 0 HTTP calls.
            with self.assertRaisesRegex(Unverified, "SIP_EMBARGO_WINDOW"):
                build_eod_watchlist(
                    client,
                    target_date=target,
                    universe_members=uni,
                    universe_meta={"observed": 3, "evidence_level": "L1_CURATED_WATCHLIST"},
                    now_utc=target_close + timedelta(minutes=5),
                )
            self.assertEqual(seen_ends, [])

            report = build_eod_watchlist(
                client,
                target_date=target,
                universe_members=uni,
                universe_meta={"observed": 3, "evidence_level": "L1_CURATED_WATCHLIST"},
                tracked_symbols=("FLT1",),
                include_news=True,
                now_utc=target_close + timedelta(hours=2),
            )
            # end query param MUST equal session close in UTC (not 23:59:59 ET).
            self.assertEqual(seen_ends, [target_close.astimezone(timezone.utc).isoformat()])
            self.assertEqual(report["macro"]["primary_regime"], "RISK_ON")
            self.assertTrue(report["macro"]["diverged"])
            self.assertEqual(report["disclaimer"], DEFAULT_DISCLAIMER)
            self.assertEqual(report["nightwatch_quota_used"], 0)
            self.assertEqual(report["broker_orders_placed"], 0)
            self.assertEqual([x["symbol"] for x in report["near_breakout"]], ["RDY1"])
            self.assertEqual([x["symbol"] for x in report["broken_out"]], ["EXT1"])
            self.assertEqual(report["broken_out"][0]["risk_tag"], "有收购/并购消息，注意核实")
            self.assertIn("FLT1", report["tracked_groups"]["还没有前置主升段"])

            # Deliver through mocked #qullamaggie-setup notifier.
            sent = []
            notifier = EquitySwingNotifier(
                st / "discord.sqlite3",
                send_enabled=True,
                live_http=True,
                webhook_resolver=lambda _: _MOCK_HOOK,
                transport=lambda u, p, t: (sent.append(p) or (204, {})),
            )
            ev = event_from_eod_watchlist(report)
            payload = build_discord_payload(ev)
            self.assertIn(DISCORD_CHANNEL_LABEL, payload["embeds"][0]["footer"]["text"])
            res = notifier.dispatch(ev)
            self.assertEqual(res["status"], "SENT")
            self.assertEqual(len(sent), 1)
            field_names = [f["name"] for f in payload["embeds"][0]["fields"]]
            self.assertIn("🚀 已突破", field_names)
            self.assertIn("🎯 临近突破（现价 → 突破位）", field_names)
            self.assertIn("👀 我的跟踪", field_names)

        # Default date resolution & launchd preview.
        self.assertEqual(
            resolve_default_target_date(datetime(2026, 12, 28, 22, 0, tzinfo=timezone.utc), feed="sip"),
            date(2026, 12, 28),
        )
        plist = render_eod_launchd_plist(workdir=Path("/tmp/work"), feed="sip", with_send=True)
        self.assertIn("com.yifanchen.equity-swing-eod-watchlist", plist)
        self.assertIn("<integer>13</integer>", plist)
        self.assertIn("<integer>37</integer>", plist)
        self.assertIn("sip", plist)


if __name__ == "__main__":
    unittest.main()
