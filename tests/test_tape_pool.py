import json
import sqlite3
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from tape_research.pool import Pool, slots
from tape_research.pool_cost import horizon, estimate
from tape_research.pool_watch import Sidecar, extract, tick, utc
from tape_research.rules import Signal, Quote, hours, local

DAY=date(2026,12,14)
O=hours(DAY)[0]
SYM='QQQ270115P00677000'


def quote(t,mid=10,qty=10):
    return {SYM:('ws_option_quote',Quote(t-1,t-2,mid-.1,mid+.1,qty,qty))}


def event(sym=SYM):
    return Signal(sym,O+1,O+2,250000,680,301,300)


def admit(pool):
    pool.candidates(O+3,[('a',event())])
    pool.step(O+5,quote(O+5))


class PoolTests(unittest.TestCase):
    def setUp(self):
        self.p=Pool(':memory:')
        self.addCleanup(self.p.db.close)

    def test_entry_common_and_horizon(self):
        admit(self.p)
        self.assertEqual(len(self.p.report(O+5)['books']),4)
        self.assertEqual(len(self.p.targets(O+10)),1)
        self.assertEqual(horizon(DAY,SYM)[-1],date(2026,12,23))
        self.assertEqual(horizon(DAY,'QQQ261218P00677000')[-1],date(2026,12,18))
        self.assertEqual(len(list(slots(date(2026,12,24)))),210)

    def test_two_exits_and_post_exit_samples(self):
        p=self.p
        admit(p)
        for off,mid in [(15,20),(75,17.5),(135,15.5),(195,21)]:
            p.step(O+off,quote(O+off,mid),O+off)
        b={(r['trail'],r['pricing']):r for r in p.db.execute('select * from books')}
        self.assertEqual(b[10,'MID']['closed'],O+75)
        self.assertEqual(b[20,'ASK_BID']['closed'],O+135)
        self.assertEqual(b[10,'MID']['net'],1497.4)
        self.assertEqual(b[10,'ASK_BID']['net'],1457.4)
        self.assertEqual(p.report(O+200)['day_quality']['valid'],4)
        self.assertEqual(p.targets(O+200),[SYM])
        self.assertFalse(p.targets(hours(date(2026,12,24))[0]))

    def test_stale_future_and_short_depth(self):
        for q in (Quote(O+5,O+1,9.9,10.1),Quote(O+12,O+8,9,10),Quote(O+4,O+3,2,1)):
            self.p.candidates(O+3,[('a',event())])
            self.p.step(O+5,{SYM:('x',q)})
        self.assertFalse(self.p.active(O+5))
        self.p.step(O+6,quote(O+6,10,1))
        self.assertEqual(self.p.report(O+6)['candidates'],{'SMALL':1})

    def test_dedupe_and_reopen(self):
        with tempfile.TemporaryDirectory() as td:
            f=Path(td)/'x.db'
            p=Pool(f)
            admit(p)
            p.step(O+15,quote(O+15,20),O+15)
            p.db.close()
            p=Pool(f)
            try:
                p.candidates(O+16,[('a',event()),('b',event())])
                p.step(O+16,quote(O+16,1),O+15)
                p.step(O+75,quote(O+75,18),O+75)
                self.assertEqual(p.report(O+75)['candidates'],{'SELECTED':1,'DUPLICATE':1})
                self.assertEqual(p.db.execute('select count(*) from samples').fetchone()[0],3)
                self.assertEqual(p.db.execute("select count(*) from books where status='TRAIL'").fetchone()[0],2)
            finally:
                p.db.close()

    def test_skip_lost_round_and_overnight_peak(self):
        p=self.p
        admit(p)
        p.step(O+15,quote(O+15,20),O+15)
        p.step(O+135,{},O+135)
        self.assertEqual(p.report(O+135)['health']['urgent'],1)
        self.assertEqual(p.report(O+135)['day_quality']['offline'],1)
        t=hours(date(2026,12,15))[0]+15
        p.step(t,quote(t,15),t)
        self.assertEqual(p.db.execute("select count(*) from books where status='TRAIL'").fetchone()[0],4)

    def test_day_eight_time_exit(self):
        admit(self.p)
        t=hours(date(2026,12,23))[1]-585
        self.p.step(t,quote(t,10),t)
        self.assertEqual(self.p.db.execute("select count(*) from books where status='TIME'").fetchone()[0],4)

    def test_no_synthetic_missing_exit(self):
        admit(self.p)
        t=hours(date(2026,12,23))[1]
        self.p.expire(t)
        self.assertEqual(self.p.report(t)['unresolved'],4)
        self.assertEqual(self.p.db.execute('select count(net) from books').fetchone()[0],0)

    def test_local_only(self):
        class Reader:
            def signals(self,now):
                return [('a',event())]
            def quotes(self,now,targets):
                return quote(now)
        with patch('socket.socket.connect',side_effect=AssertionError):
            tick(self.p,Reader(),lambda:O+5)
            state=tick(self.p,Reader(),lambda:O+15)
        self.assertEqual(state['nightwatch_extra'],0)
        self.assertEqual(state['watching'],[SYM])

    def test_missing_source(self):
        class Reader:
            def signals(self,t): raise sqlite3.OperationalError()
        admit(self.p)
        state=tick(self.p,Reader(),lambda:O+15)
        self.assertEqual(state['health']['urgent'],1)
        self.assertEqual(state['error'],'OperationalError')

    def test_confirmed_stream_only(self):
        p=dict(contract_symbol=SYM,bid_usd=10,ask_usd=11,quoted_at=utc(O+3),confirmed=True,quote_mode='live')
        e=dict(dataset='ws_option_quote',payload=p,received_at_utc=utc(O+4))
        self.assertIsNotNone(extract(e,O+6)[2])
        for k,v in [('confirmed',False),('quote_mode','snapshot'),('quoted_at',utc(O-90))]:
            self.assertIsNone(extract({**e,'payload':{**p,k:v}},O+6)[2])

    def test_cost_one_subscription(self):
        row=list(estimate([(SYM,O),(SYM,O+10)],[],[DAY]))[0]
        self.assertEqual((row['active'],row['m1'],row['m5'],row['m15']),(1,390,78,26))

    def test_read_only_index(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            with sqlite3.connect(root/'index.sqlite3') as db:
                db.execute("CREATE TABLE dummy(x)")
            db.close()
            r=Sidecar(root)
            with self.assertRaises(sqlite3.OperationalError):
                r.db.execute('INSERT INTO dummy VALUES(1)')
            r.db.close()

    def test_after_close_unattended_slots(self):
        admit(self.p)
        close=hours(DAY)[1]
        self.p.finish(close+20)
        self.p.finish(close+22)
        self.assertEqual(self.p.report(close+22)['day_quality']['offline'],390)
        self.assertEqual(self.p.report(close+22)['unresolved'],0)

    def test_no_archive_evidence_is_distinct_from_quiet_market(self):
        from tape_research.pool_watch import source_health
        self.assertEqual(source_health(O+15,None),'NO_FLOW_EVIDENCE')
        self.assertEqual(source_health(O+15,O-5),'NO_FLOW_EVIDENCE')
        self.assertEqual(source_health(O+315,O+10),'STALE_FLOW')
        self.assertEqual(source_health(O+15,O+10),'RECENT_FLOW')
        self.assertEqual(source_health(O-5,None),'OUTSIDE_SESSION')

    def test_missing_signal_feed_does_not_block_held_exit(self):
        class Reader:
            last_flow=None
            def signals(self,t): return []
            def quotes(self,t,targets): return quote(t,7)
        admit(self.p)
        result=tick(self.p,Reader(),lambda:O+15)
        self.assertEqual(result['signal_source'],'NO_FLOW_EVIDENCE')
        self.assertTrue(all(b['closed']==1 for b in result['books']))
