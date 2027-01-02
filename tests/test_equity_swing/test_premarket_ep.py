"""Offline mocked unit tests for doubled L1 universe and premarket EP scanner."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

from equity_swing.alpaca_client import DEFAULT_HEADROOM_PCT, AlpacaDataClient
from equity_swing.calendar import trading_days_between
from equity_swing.data import ET
from equity_swing.data_adapter import AlpacaBudgetCoordinator
from equity_swing.notify import DISCORD_CHANNEL_LABEL, EquitySwingNotifier, build_discord_payload
from equity_swing.premarket_ep import (
    PREMARKET_DISCLAIMER,
    build_premarket_ep,
    event_from_premarket_ep,
    render_premarket_launchd_plist,
)
from equity_swing.universe import DEFAULT_L1_MEMBERS, UniverseMember, load_universe

_MOCK_HOOK = "https://discord.com/api/webhooks/" + "777777777777777777/mock_premarket_token"


def _bar_dict(dt_et: datetime, o: str, h: str, l: str, c: str, v: int) -> dict:
    return {
        "t": dt_et.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "o": o, "h": h, "l": l, "c": c, "v": v,
    }


class PremarketEpTests(unittest.TestCase):
    def test_doubled_l1_universe_unique_and_clean(self) -> None:
        members, meta = load_universe()
        self.assertGreaterEqual(len(members), 220)
        self.assertEqual(len(members), len(DEFAULT_L1_MEMBERS))
        syms = [m.symbol for m in members]
        sec_ids = [m.security_id for m in members]
        self.assertEqual(len(syms), len(set(syms)))
        self.assertEqual(len(sec_ids), len(set(sec_ids)))
        self.assertNotIn("QQQ", syms)
        self.assertEqual(meta["excluded"], 0)
        self.assertTrue(meta["survivorship_bias_disclosed"])
        self.assertFalse(meta["pit_verified"])

    def test_non_trading_day_skips_with_zero_http_calls(self) -> None:
        called = [0]
        with tempfile.TemporaryDirectory() as tmp:
            client = AlpacaDataClient(
                feed="sip",
                budget=AlpacaBudgetCoordinator(Path(tmp) / "b.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT),
                credentials_resolver=lambda: ("k", "s"),
                transport=lambda u, h, t: (called.__setitem__(0, called[0] + 1) or (200, {}, {})),
                rss_bytes_fn=lambda: 1024,
            )
            out = build_premarket_ep(
                client,
                target_date=date(2025, 1, 9),  # Jimmy Carter Day of Mourning closure
                universe_members=(UniverseMember("US:NASDAQ:NVDA", "NVDA", "NASDAQ"),),
                universe_meta={"observed": 1},
            )
            self.assertEqual(out["status"], "NON_TRADING_DAY")
            self.assertEqual(called[0], 0)

    def test_premarket_ep_embargo_filtering_near_movers_and_card(self) -> None:
        target = date(2026, 12, 29)
        prior_sessions = trading_days_between(target - timedelta(days=275), target - timedelta(days=1))
        now_et = datetime.combine(target, time(8, 55), tzinfo=ET)
        now_utc = now_et.astimezone(timezone.utc)
        expected_pm_end = (now_et - timedelta(minutes=20)).astimezone(timezone.utc)  # 08:35 ET

        seen_pm_ends: list[str] = []

        def _make_tx(*, qqq_up: bool, include_ep: bool):
            def _tx(url: str, headers: dict, timeout_s: float):
                if "/v1beta1/news" in url:
                    sym = parse_qs(urlparse(url).query)["symbols"][0]
                    if sym == "EP1":
                        return 200, {}, {"news": [{"headline": "EP1 reports blowout earnings guidance",
                                                       "created_at": now_et.isoformat(), "symbols": ["EP1"]}]}
                    return 200, {}, {"news": []}
                qs = parse_qs(urlparse(url).query)
                tf = qs["timeframe"][0]
                syms = qs["symbols"][0].split(",")
                bars_out: dict[str, list[dict]] = {}
                if tf == "1Day":
                    for s in syms:
                        if s == "QQQ":
                            if qqq_up:
                                bars_out[s] = [_bar_dict(ss.start, str(300 + i), str(302 + i), str(299 + i), str(301 + i), 1_000_000) for i, ss in enumerate(prior_sessions)]
                            else:
                                bars_out[s] = [_bar_dict(ss.start, str(500 - i), str(502 - i), str(499 - i), str(500 - i), 1_000_000) for i, ss in enumerate(prior_sessions)]
                        elif s == "RUN1":
                            # Already ran +60% over last 63 days -> fails neglect gate.
                            rows = []
                            n = len(prior_sessions)
                            for i, ss in enumerate(prior_sessions):
                                c = 100.0 if i < n - 64 else 100.0 + (i - (n - 64))
                                rows.append(_bar_dict(ss.start, f"{c:.2f}", f"{c * 1.03:.2f}", f"{c * 0.97:.2f}", f"{c:.2f}", 1_000_000))
                            bars_out[s] = rows
                        else:
                            bars_out[s] = [_bar_dict(ss.start, "100", "103", "97.16", "100", 1_000_000) for ss in prior_sessions]
                else:
                    seen_pm_ends.append(qs["end"][0])
                    t_bar = datetime.combine(target, time(8, 25), tzinfo=ET)
                    for s in syms:
                        if s == "EP1" and include_ep:
                            bars_out[s] = [_bar_dict(t_bar, "111", "113", "110", "112", 500_000)]  # +12%
                        elif s == "RUN1":
                            prev_c = 100.0 + 63.0
                            p = prev_c * 1.20  # +20% gap but NOT neglected
                            bars_out[s] = [_bar_dict(t_bar, f"{p:.2f}", f"{p:.2f}", f"{p:.2f}", f"{p:.2f}", 500_000)]
                        elif s == "IONQ":
                            # +7.4% with ~$39M dollar vol -> near_mover
                            bars_out[s] = [_bar_dict(t_bar, "106", "108", "105", "107.40", 365_000)]
                        else:
                            bars_out[s] = []
                return 200, {}, {"bars": bars_out, "next_page_token": None}
            return _tx

        uni = (
            UniverseMember("US:NASDAQ:EP1", "EP1", "NASDAQ"),
            UniverseMember("US:NASDAQ:RUN1", "RUN1", "NASDAQ"),
            UniverseMember("US:NYSE:IONQ", "IONQ", "NYSE"),
        )

        with tempfile.TemporaryDirectory() as tmp:
            st = Path(tmp) / "pm_state"
            client = AlpacaDataClient(
                feed="sip",
                budget=AlpacaBudgetCoordinator(st / "b1.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT),
                credentials_resolver=lambda: ("k", "s"),
                transport=_make_tx(qqq_up=True, include_ep=True),
                rss_bytes_fn=lambda: 1024,
            )
            rep = build_premarket_ep(
                client, target_date=target, universe_members=uni,
                universe_meta={"observed": 3}, now_utc=now_utc,
            )
            self.assertEqual(seen_pm_ends, [expected_pm_end.isoformat()])
            self.assertEqual(rep["regime"], "RISK_ON")
            self.assertEqual(rep["min_gap_pct"], "10%")
            self.assertEqual(rep["data_as_of_et"], "08:35")
            self.assertEqual([c["symbol"] for c in rep["candidates"]], ["EP1"])
            self.assertEqual(rep["filtered_gap_reasons"]["NOT_NEGLECTED"], 1)
            self.assertEqual(rep["rejected"][0]["symbol"], "RUN1")
            fields = str(event_from_premarket_ep(rep).fields)
            self.assertIn("前期已大涨", fields)
            self.assertIn("有新闻线索", fields)
            self.assertIn("EP1 reports", fields)
            self.assertEqual([m["symbol"] for m in rep["near_movers"]], ["IONQ"])
            self.assertEqual(rep["near_movers"][0]["headline"], "原因未查清")
            self.assertEqual(rep["disclaimer"], PREMARKET_DISCLAIMER)

            # RISK_OFF raises threshold to 15% so +12% EP1 is NOT a candidate.
            client_off = AlpacaDataClient(
                feed="sip",
                budget=AlpacaBudgetCoordinator(st / "b2.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT),
                credentials_resolver=lambda: ("k", "s"),
                transport=_make_tx(qqq_up=False, include_ep=True),
                rss_bytes_fn=lambda: 1024,
            )
            rep_off = build_premarket_ep(
                client_off, target_date=target, universe_members=uni,
                universe_meta={"observed": 3}, now_utc=now_utc,
            )
            self.assertEqual(rep_off["regime"], "RISK_OFF")
            self.assertEqual(rep_off["min_gap_pct"], "15%")
            self.assertEqual(rep_off["candidates"], [])

            # Empty candidates card matches clean format & delivers via mocked notifier.
            sent = []
            notifier = EquitySwingNotifier(
                st / "discord.sqlite3", send_enabled=True, live_http=True,
                webhook_resolver=lambda _: _MOCK_HOOK,
                transport=lambda u, p, t: (sent.append(p) or (204, {})),
            )
            ev = event_from_premarket_ep(rep_off)
            payload = build_discord_payload(ev)
            self.assertIn("今天盘前没有合格的 EP 候选。", payload["embeds"][0]["description"])
            self.assertIn(DISCORD_CHANNEL_LABEL, payload["embeds"][0]["footer"]["text"])
            self.assertEqual(notifier.dispatch(ev)["status"], "SENT")
            self.assertEqual(len(sent), 1)

        plist = render_premarket_launchd_plist(workdir=Path("/tmp/work"), feed="sip", with_send=True)
        self.assertIn("com.yifanchen.equity-swing-premarket-ep", plist)
        self.assertIn("<integer>5</integer>", plist)
        self.assertIn("<integer>55</integer>", plist)
        self.assertIn("EnvironmentVariables", plist)


if __name__ == "__main__":
    unittest.main()
