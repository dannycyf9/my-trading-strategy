import unittest
from datetime import date, timedelta

from tape_research.carry import Path, sample, schedule, update
from tape_research.carry_data import supplemental
from tape_research.carry_replay import paired
from tape_research.engine import Trade
from tape_research.rules import Quote, hours, iso

DAY = date(2026,12,14)
NEXT = DAY+timedelta(days=1)
EXP = date(2027,1,15)
OPEN,CLOSE = hours(DAY)


def q(t,v):
    return Quote(t,t,v-.1,v+.1,10,10)


def replay(buy,observed,end=NEXT,expiry=EXP,trail=10):
    return Path(DAY,end,sample([('receipt',observed)],DAY,end)).trace(buy,expiry,trail)


class PublicCarry(unittest.TestCase):
    def test_peak_survives_close(self):
        op = hours(NEXT)[0]
        buy = q(CLOSE-121,10)
        result = replay(buy,[q(CLOSE-46,20),q(op+14,18)])
        self.assertEqual((result.reason,result.held,result.peak,result.sell.seen),('trail',2,20,op+15))
        wide = replay(buy,[q(CLOSE-46,20),q(op+14,18)],trail=20)
        self.assertIsNone(wide.sell)

    def test_exact_activation(self):
        self.assertEqual(update(10,10,12.9,13.1,10,False,False),(13,'trail'))
        self.assertEqual(update(10,10,14,14,10,False,False),(14,None))
        self.assertEqual(update(10,14,13,13,10,True,True),(14,'trail'))

    def test_trigger_order_and_zero_bid(self):
        self.assertEqual(update(10,20,6,6,10,True,True)[1],'stop')
        self.assertEqual(update(10,20,0,2,10,True,False)[1],None)
        self.assertEqual(update(10,20,0,2,10,True,True)[1],'stop')
        self.assertEqual(update(10,20,0,0,10,True,True)[1],None)

    def test_no_close_flatten(self):
        r = replay(q(OPEN,10),[q(CLOSE-1,10)],DAY)
        self.assertIsNone(r.sell)
        self.assertEqual(r.reason,'sample_end')

    def test_missing_session_resumes(self):
        end = NEXT+timedelta(days=1)
        r = replay(q(OPEN,10),[q(OPEN+14,20),q(hours(end)[0]+1,17)],end)
        self.assertEqual((r.held,r.missing_days,r.reason,r.peak),(3,1,'trail',20))
        self.assertGreater(r.longest_missed,390)

    def test_no_future_or_stale_quote(self):
        obs = sample([('receipt',[q(OPEN+16,5),q(OPEN+59,5)])],DAY,DAY)
        self.assertFalse(obs)
        obs = sample([('receipt',[q(OPEN+1,8),q(OPEN+15,9),q(OPEN+16,7)])],DAY,DAY)
        self.assertEqual(obs[0].q.mid,9)

    def test_fresh_at_eighth_session(self):
        eighth = date(2026,12,23)
        d7 = hours(date(2026,12,22))[1]
        d8 = hours(eighth)[1]
        r = replay(q(OPEN,10),[q(d7-585,10),q(d8-645,10),q(d8-585,10)],eighth)
        self.assertEqual((r.held,r.reason,r.sell.seen),(8,'time',d8-585))

    def test_expiration_and_halfday(self):
        short = date(2026,12,24)
        self.assertFalse(any(t.due_time for t in schedule(short,short)))
        self.assertEqual(replay(q(OPEN,10),[q(CLOSE-585,10)],DAY,NEXT).reason,'time')
        friday = date(2026,12,18)
        monday = date(2026,12,21)
        r = replay(q(OPEN,10),[q(hours(friday)[1]-585,10)],friday,monday)
        self.assertIsNone(r.sell)
        self.assertEqual(replay(q(OPEN,10),[],NEXT,NEXT).reason,'expired_no_exit')

    def test_vwap_not_used_as_quote(self):
        e = dict(dataset='flow_ws_revision',received_at_utc=iso(OPEN+1),
                 payload=dict(kind='order',occurred_at=iso(OPEN),bucket_end_at=iso(OPEN+2),
                              nbbo_bid_usd=2,nbbo_ask_usd=3,avg_fill_usd=9))
        p = supplemental(e,DAY)
        self.assertEqual((p.seen,p.mid),(OPEN+2,2.5))
        e['payload']['canceled'] = True
        self.assertIsNone(supplemental(e,DAY))

    def test_fees_both_ways(self):
        buy,sell = q(OPEN,10),q(OPEN+14,12)
        trade = Trade(None,buy,2,'trail',sell,15,sell,False)
        self.assertEqual(paired(trade),dict(mid_gross=400,mid_net=397.4,touch_gross=360,
                                             fees=2.6,spread=40,net=357.4))
        trade.sell = None
        self.assertIsNone(paired(trade)['net'])

class EvidenceChecks(unittest.TestCase):
    def test_intraday_holes_ignore_night(self):
        from tape_research.carry import holes, has_gap
        op = hours(NEXT)[0]
        gaps = holes([('receipt',[q(CLOSE-50,10),q(op+3,11)])],DAY,NEXT)
        self.assertFalse(has_gap(gaps,CLOSE-60,op+3))
        self.assertFalse(has_gap(gaps,op+3,op+123))
        self.assertTrue(has_gap(gaps,op+3,op+124))

    def test_future_observation_cannot_exit_before_window_end(self):
        op = hours(NEXT)[0]
        quotes = sample([('prints',[q(op+1,4)])],DAY,NEXT)
        o = Path(DAY,DAY,quotes).trace(q(CLOSE-120,10),EXP,10)
        self.assertEqual((o.reason,o.observed,o.peak),('sample_end',0,10))

    def test_different_exits_identical_entry(self):
        from tape_research.carry_replay import detail
        from tape_research.engine import A
        from tape_research.rules import Signal
        s = Signal('META270115C00710000',OPEN,OPEN,300000,700,500,100)
        buy=q(OPEN+301,10)
        o = replay(buy,[q(OPEN+314,14),q(OPEN+374,12)],DAY)
        t = Trade(s,buy,2,o.reason,o.sell,o.peak,o.last,False)
        r = detail('receipts',A,t,o)
        self.assertTrue(r['complete'])
        self.assertAlmostEqual(r['mid_net']-r['net'],r['spread'])
        self.assertFalse(detail('extended',A,t,o)['complete'])
