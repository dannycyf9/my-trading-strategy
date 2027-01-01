import unittest
from datetime import date
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

from nightwatch_client import NightwatchError
from tape_research.flow_replacement import Replacement, exclusive, LIMITS
from tape_research.pool import Pool
from tape_research.pool_watch import tick, utc
from tape_research.rules import hours, Quote

O, C = hours(date(2026,12,14))
SYM = 'QQQ270115P00677000'


class Feed:
    def __init__(self):
        self.now = O+30
        self.calls = []
        self.remaining = 10000
        self.scope = ['data-api:read']
        self.rows = [dict(occurred_at=utc(O+5), aggregate_id='x', contract_symbol=SYM,
                          leg_count=0, kind='order', side='AA', session_volume=200,
                          open_interest=110, contracts=300, premium_usd=250000,
                          underlying_price_usd=680)]
        self.mid = 10
        self.lag = .1
        self.failure = None

    def get(self, path, max_attempts, deadline_ts):
        assert max_attempts == 1 and self.now < deadline_ts
        self.calls.append(path)
        self.now += .5
        if path == '/v1/discover':
            return dict(data=dict(user=dict(access_scope=self.scope),
                                  quota=dict(monthly_remaining=self.remaining),
                                  capabilities_detail=[dict(command=k, available=True, weight=1)
                                                       for k in ('flow.trades','options.quotes')]))
        if self.failure:
            raise self.failure
        if path.startswith('/v1/flow/trades?'):
            return dict(data=dict(orders=self.rows))
        assert path.startswith('/v1/options/quotes?')
        syms = parse_qs(urlparse(path).query)['contracts'][0].split(',')
        return dict(data=dict(quotes=[dict(contract_symbol=s, bid_usd=self.mid-.1,
                       ask_usd=self.mid+.1, quoted_at=utc(self.now-self.lag)) for s in syms]))


class ReplacementTests(unittest.TestCase):
    def setUp(self):
        self.pool = Pool(':memory:')
        self.addCleanup(self.pool.db.close)
        self.feed = Feed()
        self.side = Mock()
        self.side.quotes.return_value = {}
        self.restart()

    def restart(self):
        self.r = Replacement(self.pool,self.side,lambda:self.feed.now,lambda **kw:self.feed)

    def run_at(self, t):
        self.feed.now = t
        return tick(self.pool,self.side,self.r.clock,self.r)

    def test_independent_feed_and_restart(self):
        state = self.run_at(O+30)
        self.assertEqual(state['mode'],'REPLACE_FLOW')
        self.assertEqual(state['watching'],[SYM])
        self.assertEqual(self.feed.calls[0],'/v1/discover')
        self.side.signals.assert_not_called()
        self.assertEqual(len(self.feed.calls),3)
        self.restart()
        self.run_at(O+40)
        self.assertEqual(len(self.feed.calls),3)
        for t,mid in [(75,20),(135,17.5),(195,15.5)]:
            self.feed.mid = mid
            state = self.run_at(O+t)
        self.assertEqual(state['reserved'],dict(scan=1,entry=1,mark=3))
        self.assertEqual([r['realized_net'] for r in state['books']],[1457.4,1497.4,1057.4,1097.4])
        self.assertEqual(self.pool.db.execute('select count(*) from signal_evidence').fetchone()[0],1)

    def test_cooldown_and_no_refund(self):
        self.feed.failure = NightwatchError('test',status_code=429,retry_after_seconds=120)
        state = self.run_at(O+30)
        self.assertEqual(state['error'],'REST_429')
        self.run_at(O+90)
        self.assertEqual(len(self.feed.calls),2)
        self.assertEqual(self.r.spent(O)['scan'],1)
        self.restart()
        self.run_at(O+35)
        self.assertEqual(len(self.feed.calls),2)

    def test_guard_permission_and_floor(self):
        self.feed.scope = []
        self.run_at(O+30)
        self.restart()
        self.feed.scope = ['data-api:read']
        self.feed.remaining = 3500
        self.run_at(O+90)
        self.assertEqual(self.feed.calls,['/v1/discover']*2)
        self.assertFalse(self.pool.active(O))

    def test_no_network_holiday_half_day_and_cutoff(self):
        for t in [O-1,C-570,C+30,hours(date(2026,12,24))[1]-570,
                  hours(date(2027,1,1))[0]+30]:
            self.run_at(t)
        self.assertFalse(self.feed.calls)
        self.run_at(C-630)
        self.assertEqual(len(self.feed.calls),2)

    def test_no_early_stale_or_repeated_entry_price(self):
        self.feed.lag=1
        self.run_at(O+30)
        self.run_at(O+40)
        self.assertFalse(self.pool.active(O))
        self.assertEqual(self.r.spent(O)['entry'],1)
        self.run_at(O+95)
        self.assertEqual(self.pool.report(O+95)['candidates'],{'NO_QUOTE':1})

    def test_valid_local_quote_avoids_charge(self):
        self.run_at(O+30)
        self.side.quotes.return_value={SYM:('local',Quote(O+74,O+73,6.9,7.1))}
        state = self.run_at(O+75)
        self.assertEqual(state['reserved']['mark'],0)
        self.assertTrue(all(b['closed']==1 for b in state['books']))

    def test_empty_vs_overflow_and_bust(self):
        original = self.feed.rows[0]
        self.feed.rows=[]
        self.assertEqual(self.run_at(O+30)['last_scan'],'EMPTY')
        self.feed.rows=[dict(original,occurred_at=utc(O+85))]*25
        self.assertEqual(self.run_at(O+90)['last_scan'],'PAGE_OVERFLOW')
        self.feed.rows=[original,dict(original,is_busted=True),dict(original,aggregate_id='y',leg_count=2)]
        self.run_at(O+150)
        self.assertFalse(self.pool.active(O))

    def test_full_day_bounds_and_rotation(self):
        self.feed.rows=[]
        for i in range(28):
            sym = f'QQQ270115P{670000+i*1000:08d}'
            self.pool.db.execute('INSERT INTO watches VALUES(?,?,?,?,?,?,?,?)',
                                 (sym,sym,'2026-12-14','2026-12-23',O,10,10.1,2))
        for minute in range(390):
            self.feed.now=O+minute*60+15
            self.r.quotes(self.feed.now,[],True)
            self.feed.now=O+minute*60+30
            self.r.signals(self.feed.now)
        self.assertEqual(self.r.spent(O),dict(scan=380,entry=0,mark=520))
        self.assertEqual(sum(LIMITS.values()),1000)
        self.assertEqual(self.pool.db.execute('select count(*) from rotations').fetchone()[0],28)
        self.assertEqual(self.r.spent(O+86400),dict(scan=0,entry=0,mark=0))

    def test_interlock(self):
        with patch('subprocess.run',return_value=Mock(returncode=0,stdout='')):
            with self.assertRaises(RuntimeError):
                exclusive()
