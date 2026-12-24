"""Synthetic Flow MAIN books only. No market data or order path."""
import csv
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import daily_rsi_review as daily
import flow_entry_review as f
import flow_spread_review as spread

HISTORY = "2026-12-16"
FIRST = "2026-12-17"
NOW = datetime.fromisoformat("2027-04-01T23:59:00-04:00")


class FlowEntryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.hub = self.root / "hub"
        self.path = self.root / "flow_book.sqlite3"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.execute("""CREATE TABLE positions (
          position_id TEXT PRIMARY KEY, ledger TEXT, status TEXT, session_date_et TEXT,
          ticker TEXT, expiration TEXT, dte_at_open INTEGER, quantity INTEGER,
          opened_at TEXT, closed_at TEXT, open_quote_at TEXT, close_quote_at TEXT,
          entry_ask_usd REAL, exit_bid_usd REAL, entry_fee_usd REAL, exit_fee_usd REAL,
          net_pnl_usd REAL, strategy_version TEXT)""")

    def add(self, pid, day=FIRST, clock="09:40:00", dte=14, qty=1, bid=4, **changes):
        start = datetime.fromisoformat(day + "T" + clock).replace(tzinfo=f.ET)
        end = start + timedelta(minutes=5)
        row = dict(position_id=pid, ledger="MAIN", status="CLOSED", session_date_et=day,
                   ticker="XYZ", expiration=(start.date() + timedelta(days=dte)).isoformat(),
                   dte_at_open=dte, quantity=qty, opened_at=start.isoformat(), closed_at=end.isoformat(),
                   open_quote_at=start.isoformat(), close_quote_at=end.isoformat(),
                   entry_ask_usd=5, exit_bid_usd=bid, entry_fee_usd=0.65*qty, exit_fee_usd=0.65*qty,
                   net_pnl_usd=round((bid-5)*100*qty - 1.30*qty, 2), strategy_version=f.STRATEGY_VERSION)
        row.update(changes)
        self.db.execute("INSERT INTO positions VALUES (" + ",".join(":"+k for k in row) + ")", row)
        self.db.commit()

    def report(self, day=FIRST, now=NOW):
        return f.build_report(self.root, day, now=now)

    def forward(self):
        return self.report()["sections"]["forward/" + f.STRATEGY_VERSION]

    def test_boundaries_both_dst_offsets(self):
        for day, hour in (("2026-12-17", "14"), ("2027-03-15", "13")):
            early = datetime.fromisoformat(f"{day}T{hour}:44:59.999+00:00")
            late = early + timedelta(milliseconds=1)
            for n in (2, 14, 15, 45):
                self.assertEqual(f.decisions(early, n), dict(A=True, B=n>=15, C=n>=15, D=False))
                self.assertEqual(f.decisions(late, n), dict(A=True, B=True, C=n>=15, D=True))
            for n in (1, 46, 15.1):
                with self.assertRaises(ValueError):
                    f.decisions(late, n)
        with self.assertRaises(ValueError):
            f.decisions(datetime(2026, 12, 17, 9, 45), 3)

    def test_early_close_and_holidays(self):
        self.add("early", "2026-12-24", "09:44:59")
        self.add("late", "2026-12-24", "13:00:00")
        self.add("holiday", "2026-12-25")
        report = self.report("2026-12-25")
        self.assertEqual([t["position_id"] for t in report["trades"]], ["early"])
        self.assertEqual(report["excluded"]["invalid_session_or_order"], 2)

    def test_paired_fees_stress_missed_winners_and_curve(self):
        self.add("a", qty=2)
        self.add("b", clock="09:41:00", bid=6)
        self.add("c", clock="09:45:00", bid=7)
        self.add("d", clock="10:00:00", dte=15)
        sec = self.forward()
        a, b, c, d = sec["groups"].values()
        self.assertEqual(a["total_net_pnl_usd"], -6.50)
        self.assertEqual(a["total_fees_usd"], 6.50)
        self.assertEqual(a["max_drawdown_usd"], 202.60)
        self.assertEqual(a["stressed_net_pnl_usd"], -56.50)
        self.assertEqual(a["ex_top1_usd"], -205.20)
        self.assertEqual(a["ex_top2_usd"], -303.90)
        self.assertEqual(b["avoided_loss_usd"], 202.60)
        self.assertEqual(b["missed_profit_usd"], 98.70)
        self.assertEqual(b["delta_vs_a_usd"], 103.90)
        self.assertEqual(b["expectancy_usd"], 48.70)
        self.assertEqual(b["win_rate_pct"], 50)
        self.assertEqual(c["total_net_pnl_usd"], -101.30)
        self.assertEqual(c["profit_factor"], 0)
        self.assertEqual(d, b)
        self.assertEqual(sec["curve"][0]["B"]["delta_vs_a_usd"], 103.90)

    def test_no_samples_no_losses_and_all_filtered(self):
        self.assertEqual(self.report()["status"], "NO_SAMPLE")
        self.add("a", bid=6)
        sec = self.forward()
        self.assertIsNone(sec["groups"]["A"]["profit_factor"])
        self.assertEqual(sec["groups"]["B"]["kept_days"], 0)
        self.assertIsNone(sec["groups"]["B"]["expectancy_usd"])
        self.assertEqual(sec["curve"][0]["B"]["net_usd"], 0)
        self.add("b", day="2026-12-18", dte=15)
        curve = self.report("2026-12-18")["sections"]["forward/" + f.STRATEGY_VERSION]["curve"]
        self.assertEqual(curve[1]["A"]["cumulative_usd"], -2.60)
        self.assertEqual(curve[1]["B"]["cumulative_usd"], -101.30)

    def test_outcome_does_not_change_assignment(self):
        self.add("a", bid=0.01)
        self.add("b", bid=9999)
        a, b = self.report()["trades"]
        self.assertEqual(a["keep"], b["keep"])

    def test_future_mutation_and_close_cutoff(self):
        self.add("a", day=HISTORY, status="OPEN", closed_at=None)
        before = self.report(HISTORY)
        self.add("b", bid=10000)
        self.db.execute("UPDATE positions SET status='CLOSED', closed_at=?, net_pnl_usd=999 "
                        "WHERE position_id='a'", ("2026-12-17T05:00:00Z",))
        self.db.commit()
        self.assertEqual(before, self.report(HISTORY))
        self.assertEqual(before["excluded"], {"not_closed_as_of": 1})
        self.assertEqual(self.report(now=datetime.fromisoformat(FIRST+"T09:40:30-05:00"))["trades"], [])
        with self.assertRaises(ValueError):
            self.report("2027-04-02")

    def test_history_and_version_isolation(self):
        self.add("legacy", day=HISTORY, strategy_version=None, close_quote_at=None)
        self.add("later", day=HISTORY, closed_at=FIRST+"T10:00:00-05:00", close_quote_at=FIRST+"T10:00:00-05:00")
        self.add("current")
        self.add("other", strategy_version="flow-vNext")
        self.add("unknown", strategy_version=None)
        self.add("f1", ledger="F1_SHADOW")
        report = self.report()
        counts = {k: v["groups"]["A"]["closed_trades"] for k, v in report["sections"].items()}
        self.assertEqual(counts["history_all"], 2)
        self.assertEqual(counts["history_quote_checked"], 1)
        self.assertEqual(counts["history/" + f.LEGACY_STRATEGY_VERSION], 1)
        self.assertEqual(counts["forward/flow-vNext"], 1)
        self.assertEqual(counts["forward/" + f.STRATEGY_VERSION], 1)
        self.assertEqual(report["excluded"], {"missing_forward_version": 1})

    def test_quality_blocks(self):
        self.add("future", open_quote_at=FIRST+"T09:40:00.001-05:00")
        self.add("bad", opened_at="09:40")
        self.add("naive", closed_at=FIRST+"T09:42")
        self.add("mismatch", expiration=FIRST)
        self.add("old", dte=46)
        self.add("zero", qty=0)
        self.add("cost", net_pnl_usd=-100)
        self.add("fee", exit_fee_usd=None)
        self.add("stale", open_quote_at=FIRST+"T09:39:44-05:00")
        self.add("missing", close_quote_at=None)
        self.add("oldclose", close_quote_at=FIRST+"T09:42:59-05:00")
        self.add("exact", open_quote_at=FIRST+"T09:39:45-05:00", close_quote_at=FIRST+"T09:43:00-05:00")
        report = self.report()
        self.assertEqual([r["position_id"] for r in report["trades"]], ["exact"])
        self.assertEqual(len(report["excluded"]), 11)

    def test_milestones_never_promote(self):
        day = f.FORWARD
        for i in range(1, 61):
            while not f.is_nyse_trading_day(day):
                day += timedelta(days=1)
            self.add(str(i), day.isoformat(), bid=10)
            if i in (4, 5, 20, 60):
                r = self.report(day.isoformat())
                self.assertFalse(r["promotion_ready"])
                stage = r["sections"]["forward/" + f.STRATEGY_VERSION]["checkpoint"]
                self.assertEqual(stage, {4:"COLLECTING",5:"QUALITY",20:"INTERIM",60:"REVIEW_ONLY"}[i])
            day += timedelta(days=1)

    def test_repeatable_read_only_local_artifacts(self):
        self.add("one", day=HISTORY)
        original = self.path.read_bytes()
        with patch("socket.socket", side_effect=AssertionError("network forbidden")):
            md = f.write_report(self.report(HISTORY), self.hub)
            data = md.with_suffix(".json").read_bytes()
            f.write_report(self.report(HISTORY), self.hub)
            self.assertEqual(data, md.with_suffix(".json").read_bytes())
            with md.with_suffix(".csv").open() as fin:
                self.assertEqual(list(csv.DictReader(fin))[0]["B"], "SKIP")
            self.assertEqual(json.loads(data)["experiment"], f.EXPERIMENT)
        self.assertEqual(original, self.path.read_bytes())
        with self.assertRaises(sqlite3.OperationalError):
            f.build_report(self.root / "absent", HISTORY, now=NOW)
        self.assertFalse((self.root / "absent").exists())

    def spread_fields(self):
        with self.db:
            self.db.execute("ALTER TABLE positions ADD COLUMN entry_bid_usd REAL DEFAULT 4.9")
            self.db.execute("ALTER TABLE positions ADD COLUMN contract_symbol TEXT")
            self.db.execute("ALTER TABLE positions ADD COLUMN right TEXT DEFAULT 'C'")
            self.db.execute("ALTER TABLE positions ADD COLUMN strike_usd REAL DEFAULT 102")
            self.db.execute("UPDATE positions SET contract_symbol="
                            "ticker || substr(replace(expiration,'-',''),3) || 'C00102000'")
            self.db.execute("ALTER TABLE positions ADD COLUMN gex_structure TEXT DEFAULT '无序'")

    def test_midpoint_boundary_and_invalid_books(self):
        self.assertTrue(spread.classify(10.175,9.825,"跳板")["D"])
        self.assertFalse(spread.classify(10.1751,9.825,"悬崖")["B"])
        for a,b,g in ((5,5.1,"跳板"),(5,0,"无序"),(5,4.9,None),(5,float("nan"),"悬崖")):
            with self.assertRaises(ValueError):
                spread.classify(a,b,g)

    def test_spread_arms_and_cutoff(self):
        self.add("a",bid=6)
        self.add("b",clock="10:00:00")
        self.add("c",clock="11:00:00",bid=7)
        self.add("d",clock="12:00:00",bid=4)
        self.add("future",day="2026-12-18",status="OPEN",closed_at=None)
        self.spread_fields()
        with self.db:
            self.db.execute("UPDATE positions SET entry_bid_usd=4.5 WHERE position_id IN ('b','d')")
            self.db.execute("UPDATE positions SET gex_structure='跳板' WHERE position_id IN ('c','d')")
        original=self.path.read_bytes()
        with patch("socket.socket",side_effect=AssertionError("network forbidden")):
            r=spread.build_report(self.root,FIRST,now=NOW)
        self.assertEqual(original,self.path.read_bytes())
        self.assertFalse(r["promotion_ready"])
        self.assertEqual(r["status"],"EXPLORATORY")
        a,b,c,d=r["groups"].values()
        self.assertEqual([v["n"] for v in (a,b,c,d)],[4,2,2,1])
        self.assertEqual((a["net"],b["stress"],c["net"],d["net"]),(94.80,277.4,97.4,198.7))
        self.assertEqual(b["avoided_loss"],202.6)
        self.assertEqual(d["missed_profit"],98.7)
        self.assertEqual(d["comparison"]["base"],"B")
        self.assertIn("随机对照样本不足",spread.render(r))
        bad=spread.build_report(self.root,"2026-12-18",now=NOW)
        self.assertEqual(bad["blocked"],{"unsettled_or_invalid":1})
        self.assertNotIn("groups",bad)

    def test_spread_locked_skip_and_overnight_equity(self):
        self.add("a",qty=5,bid=4)
        self.add("b",clock="09:41:00",qty=3,bid=7)
        self.add("c",day="2026-12-18",qty=7,bid=6)
        self.spread_fields()
        with self.db:
            self.db.execute("UPDATE positions SET entry_bid_usd=4.5 WHERE position_id='a'")
        r=spread.build_report(self.root,"2026-12-18",now=NOW)
        self.assertEqual(r["limited"],{"capital":2})
        self.assertEqual(r["peak_reserved"],2503.25)
        self.assertEqual(r["groups"]["B"]["n"],0)
        self.assertEqual(r["groups"]["A"]["realized_daily_drawdown"],506.5)

    def test_reserve_boundary_and_independent_candidate_equity(self):
        start = datetime.fromisoformat(FIRST+"T09:40:00-05:00")
        def trade(key, minute, pnl, occupied, narrow):
            opened = start + timedelta(minutes=minute)
            return dict(id=key, opened=opened, closed=opened+timedelta(minutes=5),
                        occupied=occupied, risk=occupied-.65, session_date_et=FIRST,
                        quantity=1, pnl_usd=pnl, keep=dict(A=True, B=narrow))
        # Prior winner is skipped by B. Two concurrent positions close last.
        rows = [trade("1", 0, 100, 500, False), trade("2", 5, -2000, 2000, True),
                trade("3", 5, -2000, 2000, True)]
        def replay():
            return spread.compare_arms(rows, ("A","B"), "A", (("B","A"),))[0]
        self.assertEqual(replay()["invalid_paths"], [])
        self.assertEqual(replay()["peak_reserved"], 4000)
        rows[2]["pnl_usd"] = -2000.01
        self.assertEqual(replay()["invalid_paths"], ["B"])

    def test_overnight_reservation_and_daily_loss_on_exit_day(self):
        self.add("carry", qty=5, bid=4, closed_at="2026-12-18T09:45:00-05:00",
                 close_quote_at="2026-12-18T09:45:00-05:00")
        self.add("before", day="2026-12-18", clock="09:40:00", qty=3)
        self.add("at_exit", day="2026-12-18", clock="09:45:00", qty=3)
        self.spread_fields()
        result = spread.build_report(self.root, "2026-12-18", now=NOW)
        self.assertEqual(result["overnight"], 1)
        self.assertEqual(result["limited"], {"capital": 1, "daily_loss": 1})
        self.assertEqual(result["daily"]["2026-12-18"]["A"], -506.50)

    def test_spread_rejects_bad_evidence(self):
        self.add("a",strategy_version="unverified")
        self.add("b",open_quote_at=FIRST+"T09:40:01-05:00")
        self.add("c",net_pnl_usd=300)
        self.spread_fields()
        r=spread.build_report(self.root,FIRST,now=NOW)
        self.assertEqual(r["blocked"],dict(unverified_version=1,open_quote_future=1,net_mismatch=1))
        self.assertNotIn("groups",r)

    def test_daily_integration_and_isolation(self):
        self.add("one", day=HISTORY)
        def run():
            return daily.run_daily_rsi_review(HISTORY, state_dir=self.root, hub_dir=self.hub, merge_proposals=False)
        report = run()
        self.assertIn(f.EXPERIMENT, Path(report["md_path"]).read_text())
        self.assertNotIn("trades", report["flow_entry_abcd"])
        self.assertIn(spread.VERSION, Path(report["md_path"]).read_text())
        self.assertFalse(report["flow_spread"]["promotion_ready"])
        self.assertFalse((self.hub / "rsi_proposals.json").exists())
        with patch.object(f, "write_report", side_effect=OSError("unwritable")):
            failed = run()
        self.assertEqual(failed["engines"], report["engines"])
        self.assertEqual(failed["flow_entry_abcd"]["status"], "UNAVAILABLE")
        self.assertIn("实验不可用", Path(failed["md_path"]).read_text())


if __name__ == "__main__":
    unittest.main()
