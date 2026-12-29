"""Unit tests for zero-network causal offline evaluator (`ict_v23_eval.py`)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from zoneinfo import ZoneInfo

import ict_v23_eval as ev

ET = ZoneInfo("America/New_York")


def _et_epoch(day: str, hm: str) -> int:
    return int(datetime.fromisoformat(f"{day}T{hm}:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())


def _write_bar_json(state_dir: Path, ticker: str, day: str, bars: list[dict]) -> None:
    p = state_dir / "bar_history" / ticker / f"{day}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps({"ticker": ticker, "day": day, "bars": bars}), encoding="utf-8")


class TestIctV23Eval(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)

        # Build flow_book.sqlite3 with two MAIN trades: one at 09:35 (F3 locked, losing) and one at 10:05 (winning)
        flow_db = self.state / "flow_book.sqlite3"
        con = sqlite3.connect(flow_db)
        con.execute(
            """CREATE TABLE positions (
                position_id TEXT, ledger TEXT, status TEXT, session_date_et TEXT,
                ticker TEXT, right TEXT, quantity INTEGER, opened_at TEXT, closed_at TEXT,
                net_pnl_usd REAL, entry_fee_usd REAL, exit_fee_usd REAL, strategy_version TEXT
            )"""
        )
        t_0935 = datetime.fromisoformat("2026-12-28T09:35:30-05:00").astimezone(timezone.utc).isoformat()
        t_1005 = datetime.fromisoformat("2026-12-28T10:05:30-05:00").astimezone(timezone.utc).isoformat()
        t_1100 = datetime.fromisoformat("2026-12-28T11:00:00-05:00").astimezone(timezone.utc).isoformat()
        # Trade 1 (version 1.4, 09:35, loss -$100)
        con.execute(
            "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("F1", "MAIN", "CLOSED", "2026-12-28", "QQQ", "C", 1, t_0935, t_1100, -100.0, 0.65, 0.65, "flow-gex-ict-1.4"),
        )
        # Trade 2 (version 1.4, 10:05, win +$200)
        con.execute(
            "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("F2", "MAIN", "CLOSED", "2026-12-28", "QQQ", "C", 1, t_1005, t_1100, 200.0, 0.65, 0.65, "flow-gex-ict-1.4"),
        )
        # Trade 3 (version 1.2, missing bars -> isolated as missing)
        t_old = datetime.fromisoformat("2026-12-10T10:15:00-05:00").astimezone(timezone.utc).isoformat()
        con.execute(
            "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("F3", "MAIN", "CLOSED", "2026-12-10", "NVDA", "P", 1, t_old, t_old, -50.0, 0.65, 0.65, "flow-gex-ict-1.2"),
        )
        # Non-MAIN ledger row must be excluded
        con.execute(
            "INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("FS1", "F1_SHADOW", "CLOSED", "2026-12-28", "QQQ", "C", 1, t_0935, t_1100, -999.0, 0.65, 0.65, "flow-gex-ict-1.4"),
        )
        con.commit()
        con.close()

        # Write QQQ bars for 2026-12-28 (09:30..10:30 ET)
        base = _et_epoch("2026-12-28", "09:30")
        bars = [
            {
                "time": base + m * 60,
                "open": 500.0 + m * 0.2,
                "high": 500.5 + m * 0.2,
                "low": 499.8 + m * 0.2,
                "close": 500.3 + m * 0.2,
                "volume": 1000.0,
            }
            for m in range(60)
        ]
        _write_bar_json(self.state, "QQQ", "2026-12-28", bars)

    def test_causal_cutoff_version_isolation_and_delta_math(self) -> None:
        res = ev.run_evaluation(self.state)
        self.assertEqual(res["total_trades"], 3)  # F1_SHADOW excluded
        by_ver = {g["strategy_version"]: g for g in res["groups"]}
        self.assertIn("flow-gex-ict-1.4", by_ver)
        self.assertIn("flow-gex-ict-1.2", by_ver)

        g14 = by_ver["flow-gex-ict-1.4"]
        self.assertEqual(g14["total_trades"], 2)
        self.assertEqual(g14["covered_trades"], 2)
        f3 = g14["factors"]["F3_OP15_LATE1430_LOCK"]
        self.assertEqual(f3["filtered"], 1)
        self.assertEqual(f3["kept"], 1)
        self.assertAlmostEqual(f3["base_std"], 100.0)
        self.assertAlmostEqual(f3["filt_std"], 200.0)
        self.assertAlmostEqual(f3["delta_std"], 100.0)
        self.assertAlmostEqual(f3["avoided_loss"], 100.0)
        self.assertAlmostEqual(f3["missed_profit"], 0.0)
        self.assertIn("DIAGNOSTIC_ONLY", f3["gate"])

        g12 = by_ver["flow-gex-ict-1.2"]
        self.assertEqual(g12["missing_bar_trades"], 1)
        self.assertEqual(g12["factors"]["F1_ANCHOR_ORH_SHIELD"]["gate"], "NO_DATA")

    def test_strict_bar_end_cutoff_excludes_forming_minute(self) -> None:
        trades = ev.load_closed_trades(self.state)
        f1 = next(t for t in trades if t["trade_id"] == "F1")  # opened 09:35:30 ET
        store = ev.LocalBarStore(self.state)
        out = ev.evaluate_trade_factors(f1, store)
        # Only 09:30, 09:31, 09:32, 09:33, 09:34 complete by 09:35:30 ET => exactly 5 bars
        self.assertEqual(out["bars_used"], 5)
        self.assertTrue(out["covered"])

    def test_markdown_render_contains_headers(self) -> None:
        res = ev.run_evaluation(self.state)
        md = ev.render_markdown(res)
        self.assertIn("ICT-AIO v23.11 离线因果评估报告", md)
        self.assertIn("F1_ANCHOR_ORH_SHIELD", md)
        self.assertIn("flow-gex-ict-1.4", md)


if __name__ == "__main__":
    unittest.main()
