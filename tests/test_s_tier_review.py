"""Offline fixtures for ADR-025. No operational accounts or market calls."""
import json
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import s_tier_review as s
import strategy_lab
import daily_rsi_review as daily

START = datetime(2026, 12, 18, 15, tzinfo=timezone.utc)
ROW = dict(entry_option_price=10, contract_symbol="XYZ", fees_usd=2, quantity=1,
           initial_qty=1, realized_pnl_usd=-202)


def quote(sec, bid, *, delay=0, version=1):
    stamp = START + timedelta(seconds=sec)
    return dict(version=version, ticker="XYZ", event_at_utc=stamp.isoformat(),
                received_at_utc=(stamp + timedelta(seconds=delay)).isoformat(),
                payload=dict(bid=bid, ask=bid + 0.1, quoted_at=stamp.isoformat()))


def replay(events, engine=s.PULSE):
    return s.replay(engine, ROW, START, START + timedelta(seconds=120), events)


class TierTests(unittest.TestCase):
    def test_score_and_structure_independent(self):
        squeeze = "SHORT_GAMMA_VACUUM_SQUEEZE"
        self.assertEqual(s.gex_arms(80, "META", 1, squeeze),
                         dict(A=True, B=True, C=False, D=False, E=False))
        self.assertTrue(s.gex_arms(80, "QQQ", 1, squeeze)["D"])
        self.assertTrue(s.gex_arms(80, "META", 0, squeeze)["E"])
        self.assertFalse(s.gex_arms(79.99, "META", 0, squeeze)["B"])
        with self.assertRaises(ValueError):
            s.gex_arms(float("nan"), "META", 1, squeeze)

    def test_direction_uses_only_entry_features(self):
        self.assertEqual(s.flow_arms("P", "无序"), dict(A=True, B=True, C=False, D=False))
        self.assertEqual(s.flow_arms("C", "无序"), dict(A=True, B=False, C=True, D=False))
        self.assertTrue(all(s.flow_arms("P", "悬崖").values()))
        with self.assertRaises(ValueError):
            s.flow_arms("C", None)

    def test_pulse_next_bid_only(self):
        events = [quote(1, 12), quote(2, 10.9), quote(3, 10.5)]
        result = replay(events)
        self.assertEqual(result["net_usd"], 48)
        self.assertEqual(result["delta_usd"], 250)
        self.assertEqual(result, replay(events + [quote(4, 80)]))
        self.assertEqual(replay(events[:2])["status"], "NO_NEXT_BID")
        self.assertEqual(replay(events[:2] + [quote(2, 10.9, delay=1, version=2)])["status"], "NO_NEXT_BID")

    def test_gex_stop_includes_winner_cost(self):
        result = s.replay(s.GEX, dict(ROW, realized_pnl_usd=100), START, START + timedelta(seconds=120),
                          [quote(5, 7.8), quote(60, 7)])
        self.assertEqual(result["delta_usd"], -402)
        self.assertEqual(result["delay_sec"], 55)

    def test_invalid_paths_never_scored(self):
        for items in ([], [quote(16, 12)], [quote(1, 12, delay=16)],
                      [quote(1, 12), quote(1, 11, version=2)],
                      [quote(1, 12), quote(2, 10), quote(121, 11)],
                      [quote(1, 12), quote(2, 10), dict(quote(3, 11), ticker="ABC")],
                      [quote(1, 12), quote(2, 10), quote(3, 11, delay=-1)]):
            self.assertNotIn("delta_usd", replay(items))

    def test_day_and_version_isolation(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "gex_buyer_book.sqlite3"
            db = sqlite3.connect(path)
            db.execute("""CREATE TABLE positions (id TEXT, status TEXT, session_date_et TEXT,
              ticker TEXT, initial_qty INTEGER, entry_option_price REAL, exit_option_price REAL,
              fees_usd REAL, realized_pnl_usd REAL, opened_at TEXT, closed_at TEXT,
              is_0dte INTEGER, expiration TEXT, score REAL, structure_type TEXT, close_reason TEXT)""")
            for d in ("2026-12-17", "2026-12-18", "2026-12-21"):
                db.execute("INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (d,"CLOSED",d,"META",1,10,8,2,-202,d+"T15:00:00Z",d+"T15:05:00Z",
                            1,d,81,"CLIFF_STRUCTURE","INITIAL_STOP_LOSS"))
            db.commit()
            db.close()
            r = s.build_report(root, "2026-12-18", now=START + timedelta(hours=4))
            self.assertFalse(r["promotion_ready"])
            self.assertEqual(r["sections"]["GEX/历史"]["groups"]["A"]["closed_trades"],1)
            self.assertEqual(r["sections"]["GEX/历史/unknown"], r["sections"]["GEX/历史"])
            self.assertIn(f"{s.GEX_VERSION} 暂无合格前向样本", s.render(r))
            self.assertEqual(r["excluded"]["gex/unverified_time"],1)
            self.assertEqual(len(r["exits"]),1)
            self.assertNotIn("delta_usd", r["exits"][0]["probe"])

    def test_gex_mixed_versions_reconcile_with_lab(self):
        day = "2026-12-18"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = sqlite3.connect(root / "gex_buyer_book.sqlite3")
            db.execute("""CREATE TABLE positions (id, status, session_date_et, ticker, initial_qty,
              entry_option_price, exit_option_price, fees_usd, realized_pnl_usd, opened_at, closed_at,
              is_0dte, expiration, score, structure_type, close_reason, open_quote_at, close_quote_at,
              strategy_version)""")
            for i, (version, score, zero, net) in enumerate([
                    (None, 70, 0, -20), ("gex-buyer-1.1", 90, 1, 10),
                    (s.GEX_VERSION, 90, 0, 30), (s.GEX_VERSION, 70, 0, -40)]):
                start, end = day+"T15:00:00Z", day+"T15:05:00Z"
                db.execute("INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (i,"CLOSED",day,"META",1,10,10+(net+2)/100,2,net,start,end,
                            zero,day if zero else "2026-12-21",score,"SHORT_GAMMA_VACUUM_SQUEEZE",
                            "TEST",start,end,version))
            db.commit()
            db.close()
            with patch.object(s, "archive_probe", return_value={"status":"MISSING"}):
                r = s.build_report(root, day, now=START + timedelta(hours=4))
            self.assertEqual(len(r["entries"]["GEX/前向"]), 4)
            self.assertEqual(len(r["exits"]), 4)
            self.assertNotIn("暂无合格前向样本", s.render(r))
            path = root/"rsi_reviews"/"s_tier"
            path.mkdir(parents=True)
            (path/f"{day}.json").write_text(json.dumps(r))
            with patch.object(strategy_lab, "render", return_value=""):
                strategy_lab.run(root,root,day,report=dict(warnings={},engines={},events=[]))
            lab = json.loads((path.parent/"strategy_lab"/f"{day}.web.json").read_text())
            for version, counts, nets in [
                    ("", [4,2,3,1,1], [-20,40,-30,30,30]),
                    ("/unknown", [1,0,1,0,0], [-20,0,-20,0,0]),
                    ("/gex-buyer-1.1", [1,1,0,0,0], [10,10,0,0,0]),
                    ("/"+s.GEX_VERSION, [2,1,2,1,1], [-10,30,-10,30,30])]:
                key = "GEX/前向"+version
                for arm, n, net in zip("ABCDE", counts, nets):
                    group = r["sections"][key]["groups"][arm]
                    actual = lab["comparisons"]["s_tier/"+key][arm]
                    self.assertEqual(actual, {k:group[k] for k in actual})
                    self.assertEqual(actual, dict(closed_trades=n, skipped=counts[0]-n,
                        total_net_pnl_usd=net, delta_vs_a_usd=net-nets[0], stressed_net_pnl_usd=net-10*n))

    def test_daily_failure_isolated(self):
        with TemporaryDirectory() as root, patch.object(s, "run", side_effect=OSError):
            report = daily.run_daily_rsi_review("2026-12-16", state_dir=root, hub_dir=root, merge_proposals=False)
            self.assertEqual(report["s_tier"]["status"], "UNAVAILABLE")
            self.assertTrue(Path(report["md_path"]).exists())
