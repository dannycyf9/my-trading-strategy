"""Run with the existing flow-parquet-env interpreter. No live or account dependencies."""
import json
import tempfile
import unittest
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from tape_research.engine import A, Arm, Trade, entry, gate, quantity, select, simulate_symbol, trace
from tape_research.rules import ET, Quote, Signal, deadline, gex_state, hours, stamp


DAY = date(2026, 12, 16)
T = hours(DAY)[0] + 600
S = Signal("AAA270115C00100000", T-5, T, 200000, 100, 12, 11, "pass", "pass")


def q(t, p, size=100):
    return Quote(t, t, p, p, size, size)


def trade(s, t, end=None):
    sell = q(end, 3) if end else None
    return Trade(s, q(t, 2), 1, "trail" if sell else "gap", sell, 4, sell or q(t, 2), False)


class TapeRules(unittest.TestCase):
    def test_stamp_requires_timezone(self):
        with self.assertRaises(ValueError):
            stamp("2026-12-16T09:40:00")

    def test_premium_and_oi(self):
        self.assertEqual(gate(S, "L2"), "")
        self.assertEqual(gate(replace(S, premium=199999), "L1"), "premium")
        self.assertEqual(gate(replace(S, premium=150000), "A"), "")
        self.assertEqual(gate(replace(S, volume=11), "L1"), "ineligible")
        self.assertFalse(replace(S, seen=T+300).eligible())
        self.assertFalse(replace(S, event=T+1).eligible())

    def test_moneyness_and_dte(self):
        for side, lo, hi in [("C", 95, 110), ("P", 90, 105)]:
            for k in (lo-1, lo, hi, hi+1):
                sig = replace(S, symbol=f"AAA270115{side}{k*1000:08d}")
                self.assertEqual(sig.contract_ok(), lo <= k <= hi)
        self.assertFalse(replace(S, symbol="AAA270416C00100000").contract_ok())
        self.assertTrue(replace(S, symbol="AAA270415C00100000").contract_ok())
        self.assertFalse(replace(S, symbol="AAA261217C00100000").contract_ok())

    def test_heatmap_requires_complete_received_bucket(self):
        cell = {"strike_usd": 100, "net_dealer_gex_usd": -5, "expiration": "2027-01-15"}
        data = {"spot_usd": 99, "cells": [cell]}
        def state(start, recv):
            return gex_state(S, {"AAA": [(start, recv, data)]}, T)
        self.assertEqual(state(T-300, T), "pass")
        self.assertEqual(state(T-299, T), "unknown")
        self.assertEqual(state(T-300, T+0.1), "unknown")
        self.assertEqual(state(T-600, T), "unknown")
        cell["net_dealer_gex_usd"] = 5
        self.assertEqual(state(T-301, T), "fail")
        cell["strike_usd"] = 101
        self.assertEqual(state(T-301, T), "unknown")
        self.assertEqual(gate(replace(S, gex="unknown"), "L3"), "gex_unknown")

    def test_quantity(self):
        self.assertEqual(quantity(q(T, 4.08), Arm("L2")), 4)
        self.assertEqual(quantity(q(T, 39), Arm("L2")), 1)
        self.assertEqual(quantity(q(T, 2.025), Arm("L2")), 9)
        self.assertEqual(quantity(q(T, 2), Arm("L2", single=True)), 1)

    def test_timing(self):
        quotes = [q(T-1, 1), q(T, 2), Quote(T+1, T-1, 1, 2), q(T+2, 2), q(T+61, 3), q(T+305, 4)]
        self.assertEqual(entry(S, quotes, 0, True), (3, ""))
        self.assertEqual(entry(S, quotes, 60, True), (4, ""))
        self.assertEqual(entry(S, quotes, 300, True), (5, ""))
        self.assertEqual(entry(S, [q(T+61, 2)], 0, True)[1], "no_quote")
        self.assertEqual(entry(S, [Quote(T+1, T-16, 1, 2)], 0, False)[1], "no_quote")
        self.assertFalse(Quote(T, T+1, 2, 2).valid())
        self.assertFalse(Quote(T, T, 3, 2).valid())

    def test_layer_spread_depth(self):
        arms = [Arm("L1"), Arm("L2"), Arm("L3")]
        r = defaultdict(Counter)
        books = simulate_symbol([S], [Quote(T+1, T+1, 1.5, 2)], True, T+60, arms, r)
        self.assertEqual(len(books[arms[0]]), 1)
        self.assertEqual(r[arms[2]]["spread"], 1)
        simulate_symbol([S], [q(T+1, 2, 1)], True, T+60, arms, r)
        self.assertEqual(r[arms[1]]["depth"], 1)

    def test_exit_uses_bid_and_fees(self):
        arm = Arm("L2")
        quotes = [Quote(T+1,T+1, 9.5, 10.5), Quote(T+3,T+3, 7.4, 8.2)]
        t = simulate_symbol([S], quotes, True, T+10, [arm], defaultdict(Counter))[arm][0]
        self.assertEqual(t.reason, "stop")
        self.assertEqual(t.net, -622.6)
        self.assertEqual(t.stressed, -642.6)
        self.assertEqual(t.cost, 2101.3)

    def test_trailing(self):
        quotes = [q(T+i, p) for i, p in enumerate([10, 13, 13, 20, 18, 17, 16])]
        for trail, bid in [(10,18),(15,17),(20,16)]:
            reason, x, peak, *_ = trace(quotes, 0, T+10, T+600, trail, True)
            self.assertEqual((reason,x.bid,peak), ("trail",bid,20))
        self.assertEqual(trace(quotes[:3], 0, T+10, T+600, 20, True)[0], "sample_end")
        self.assertEqual(trace([q(T,10),q(T+1,14),q(T+2,12)],0,T+10,T+600,20,True)[0], "trail")

    def test_gap_does_not_invent_fill(self):
        path = [q(T, 5), q(T+121, 2)]
        self.assertEqual(trace(path,0,T+130,T+600,20,True)[:2], ("gap",None))
        why, sell, _, _, sparse = trace(path,0,T+130,T+600,20,False)
        self.assertEqual((why,sell.bid,sparse), ("stop",2,True))
        self.assertEqual(trace(path[:1],0,T+130,T+100,20,False)[:2], ("missing_exit",None))

    def test_overnight_gap_carry(self):
        op = hours(DAY+timedelta(days=1))[0]
        cl = hours(DAY)[1]
        quotes = [q(cl-61, 10), q(cl-1, 20), q(op+1, 12)]
        self.assertEqual(trace(quotes,0,op+10,op+600,20,True)[:3], ("trail",quotes[-1],20))
        missing = [quotes[0], q(op+86400, 3)]
        self.assertEqual(trace(missing,0,op+86401,op+90000,20,False)[0], "missing_session")

    def test_calendar(self):
        h = datetime.fromtimestamp(deadline(DAY, date(2027,1,15)), ET)
        self.assertEqual((h.day,h.hour,h.minute), (28,15,50))
        h = datetime.fromtimestamp(deadline(DAY, date(2026,12,28)), ET)
        self.assertEqual((h.day,h.hour,h.minute), (24,12,50))
        self.assertEqual(trace([q(T,1),q(T+2,1)],0,T+5,T+1,20,True)[0],"time")

    def test_no_duplicate_or_same_day_reentry(self):
        trades = [trade(S,T,T+2), trade(replace(S,seen=T+3), T+4)]
        self.assertEqual(len(select(trades, Arm("L2"), Counter())),1)
        tomorrow = replace(S, seen=T+86400, event=T+86399)
        trades.append(trade(tomorrow,T+86401))
        self.assertEqual(len(select(trades, Arm("L2"), Counter())),2)
        trades[0].sell = None
        self.assertEqual(len(select(trades, Arm("L2"), Counter())),1)

    def test_a_capacity(self):
        trades = [trade(replace(S,symbol=f"{ch}AA270115C00100000"),T+i)
                  for i,ch in enumerate("ABCDEF")]
        self.assertEqual(len(select(trades, A, Counter())),5)
        self.assertEqual(len(select(trades, Arm("L2"), Counter())),6)


try:
    import pyarrow as pa
except ImportError:
    pa = None


@unittest.skipUnless(pa, "use flow-parquet-env")
class ArchiveTests(unittest.TestCase):
    def test_bucket_boundaries_and_snapshot_integrity(self):
        import pyarrow.parquet as pq
        from tape_research.inputs import SCHEMA, digest
        from tape_research.prints import buckets, observations
        from tape_research.__main__ import replay
        from dataclasses import asdict
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            source = root / "sample.parquet"
            times = [datetime.fromtimestamp(T+offset,timezone.utc) for offset in (0.01,0.19,0.3,1.,2.,3.)]
            data = dict(contract_symbol=[S.symbol]*6, occurred_at=times, nbbo_ask_at=times, nbbo_bid_at=times,
                        price_usd=[2.,2.,2.,2.,2.,1.], premium_usd=[100000]*6,
                        expiration=[date(2027,1,15)]*6, session_volume=[20]*6, open_interest=[10]*6,
                        nbbo_bid_size=[50]*6, nbbo_ask_size=[50]*6, nbbo_bid_usd=[2.]*5+[1.],
                        nbbo_ask_usd=[2.]*5+[1.], underlying_price_usd=[100.]*6, canceled=[False]*6)
            pq.write_table(pa.table(data),source,row_group_size=1)
            sigs = list(buckets(source,DAY))
            self.assertEqual(len(sigs),1)
            self.assertEqual(sigs[0].seen, T+0.25)
            sf, qf = root/f"{DAY}.json",root/f"{DAY}.parquet"
            sf.write_text(json.dumps([asdict(sigs[0])]))
            observations(source,DAY,{S.symbol},qf,SCHEMA)
            manifest = dict(mode="expanded",end=str(DAY),days={str(DAY):{"quotes":6}},
                            files={x.name:digest(x) for x in (sf,qf)})
            (root/"manifest.json").write_text(json.dumps(manifest))
            replay(root,root/"audit")
            self.assertTrue((root/"audit"/"trades.csv").exists())
            sf.write_text("[]")
            with self.assertRaisesRegex(ValueError,"snapshot"):
                replay(root,root/"second")
