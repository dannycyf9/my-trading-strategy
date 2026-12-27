"""Offline evidence and cost attribution checks, synthetic positions only."""
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import gex_entry_review as gex
import trial_audit as audit


DAY = "2026-12-18"
CUTOFF = datetime.fromisoformat("2026-12-19T00:00:00-05:00")


def position(i, minute, net, **kwargs):
    row = dict(id=i, session_date_et=DAY, ticker="ABC", right="C", initial_qty=1, score=80,
               contract_symbol="ABC261218C00100000", expiration=DAY, strike_usd=100, is_0dte=1,
               opened_at=f"{DAY}T15:{minute:02}:00Z", closed_at=f"{DAY}T15:{minute:02}:30Z",
               status="CLOSED", partial_harvested=0, entry_option_price=1, fees_usd=.08,
               realized_pnl_usd=net)
    row.update(kwargs)
    row.setdefault("direction", "BULLISH" if row["right"] == "C" else "BEARISH")
    return row


class ResearchAudit(unittest.TestCase):
    def test_costs_time_and_order_before_filters(self):
        first = position(1, 29, -9.08, score=79)
        repeat = position(2, 30, 19.92, strategy_version="gex-buyer-1.1")
        put = position(3, 31, -20.32, initial_qty=4, fees_usd=.32,
                       right="P", contract_symbol="ABC261218P00100000")
        rows = gex.classify([repeat, put, first], CUTOFF)
        self.assertEqual([r["cell"] for r in rows], [
            "early/first/1-3/<80", "late/repeat/1-3/80+", "late/first/4+/80+"])
        self.assertEqual(rows[0]["version"], "unknown")
        groups = gex.summarize(rows)["groups"]
        self.assertEqual(groups["A"]["total_fees_usd"], 7.8)
        self.assertEqual(groups["A"]["total_net_pnl_usd"], -16.8)
        self.assertEqual(groups["A"]["stressed_net_pnl_usd"], -76.8)
        self.assertEqual(groups["skip_repeat"]["missed_profit_usd"], 18.7)
        self.assertEqual(groups["skip_repeat"]["delta_vs_a_usd"], -18.7)
        self.assertEqual(groups["qty_le_3"]["avoided_loss_usd"], 25.2)
        self.assertEqual(groups["before_1030"]["matched"]["status"], "INSUFFICIENT")
        self.assertEqual(groups["score_ge_80"]["closed_trades"], 2)

    def test_fail_closed(self):
        first = position(1, 20, 10)
        for bad in [dict(is_0dte=0), dict(score=float("nan")), dict(status="OPEN"),
                    dict(partial_harvested=1), dict(strike_usd=101), dict(direction="BEAR"),
                    dict(closed_at="2026-12-21T15:01:00Z"), dict(id=1),
                    dict(opened_at=first["opened_at"])]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                gex.classify([first, position(2, 21, -10, **bad)], CUTOFF)

    def test_flow_feature_boundary_and_identity(self):
        row = position(1, 20, -11, entry_ask_usd=2.035, entry_bid_usd=1.965, gex_structure="无序")
        self.assertEqual(audit.entry_features("flow", row), dict(narrow=True, ordered=False))
        with self.assertRaises(ValueError):
            audit.entry_features("flow", dict(row, strike_usd=100.01))

    def test_audit_retains_rejections_and_never_promotes(self):
        events = [dict(engine="gex_buyer", key=i, version="unknown") for i in (1, 2)]
        raw = {1:position(1, 20, -11), 2:position(2, 30, 10, score=None)}
        with tempfile.TemporaryDirectory() as tmp, patch.object(audit,"load_books",return_value=(events,raw)), \
                patch.object(audit.evaluator,"observation",side_effect=[ValueError("quote_evidence"),{}]):
            report = audit.audit(Path(tmp), DAY)
        self.assertFalse(report["promotion_ready"])
        self.assertEqual(report["engines"]["gex_buyer"]["versions"]["unknown"], dict(
            closed=2, quote_evidence=1, single_observation_ok=1, available_score=1,
            available_is_0dte=1, invalid_features=1))
