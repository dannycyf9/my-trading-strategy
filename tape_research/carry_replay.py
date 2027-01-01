"""Replay initial signal sets with public cross-session management and paired pricing."""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from strategy_eval_gate import evaluate_promotion_gate
from .__main__ import quote_groups, load_quotes, save_csv
from .carry import Path as PricePath, sample, schedule, holes
from .carry_data import name, cache, WORK, digest
from .engine import A, ARMS, Arm, Trade, entry, gate, quantity, select
from .rules import FEE, Signal, iso, hours

PRIMARY = Arm('L2')
MODES = ('receipts','supplemented','expanded','extended')


def read_csv(p):
    with p.open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def candidates(rows, quotes, strict, paths, rejected):
    """Preserve frozen signal times, eligibility and entry universe across exit-only tests."""
    outcomes = {}
    for s in rows:
        checks, prices = {}, {}
        for arm in ARMS:
            layer = arm.layer
            if layer not in checks:
                checks[layer] = gate(s, layer)
            why = checks[layer]
            if why:
                rejected[arm][why] += 1
                continue
            delay = 'A' if arm == A else arm.delay
            if delay not in prices:
                prices[delay] = entry(s, quotes, delay, strict)
            i, why = prices[delay]
            if why:
                rejected[arm][why] += 1
                continue
            buy = quotes[i]
            qty = quantity(buy, arm)
            if layer != 'L1' and buy.ask-buy.bid > (0.25 if arm == A else 0.10)*buy.mid+1e-9:
                why = 'spread'
            elif arm == A and not 0.05 <= buy.ask <= 36:
                why = 'cost'
            elif arm != A and buy.ask_size is not None and buy.ask_size < qty:
                why = 'depth'
            if why:
                rejected[arm][why] += 1
                continue
            for mode, path in paths.items():
                k = mode,i,arm.trail
                if k not in outcomes:
                    outcomes[k] = path.trace(buy, s.terms[1], arm.trail)
                o = outcomes[k]
                t = Trade(s, buy, qty, o.reason, o.sell, o.peak, o.last, o.rounds != o.observed)
                yield mode,arm,t,o


def paired(t):
    if not t.sell:
        return dict(mid_gross=None, mid_net=None, touch_gross=None, fees=None, spread=None, net=None)
    mid = round((t.sell.mid-t.buy.mid)*100*t.qty, 2)
    touch = round((t.sell.bid-t.buy.ask)*100*t.qty, 2)
    fees = round(2*FEE*t.qty,2)
    return dict(mid_gross=mid,mid_net=round(mid-fees,2),touch_gross=touch,fees=fees,
                spread=round(mid-touch,2),net=t.net)


def detail(mode, arm, t, o):
    q = t.sell
    sizes = (t.buy.ask_size, q.bid_size if q else None)
    depth = ('short' if any(x is not None and x<t.qty for x in sizes) else
             'unknown' if None in sizes else 'ok')
    entry_proxy = mode in ('expanded','extended')
    complete = bool(q and o.rounds == o.observed and not entry_proxy and not o.proxies
                    and not o.prints and depth == 'ok' and q.bid > 0)
    return dict(mode=mode,arm=arm.label,symbol=t.signal.symbol,signal_et=iso(t.signal.seen),
                buy_et=iso(t.buy.seen),buy_quote_et=iso(t.buy.at),qty=t.qty,ask=t.buy.ask,
                ask_size=sizes[0],entry_mid=t.buy.mid,peak_mid=o.peak,held_sessions=o.held,
                reason=o.reason,sell_et=iso(q.seen if q else None),exit_received_et=iso(o.exit_seen),
                last_observation_et=iso(o.last.seen),last_quote_et=iso(o.last.at),
                last_source=o.source,bid=q.bid if q else None,bid_size=sizes[1],
                exit_mid=q.mid if q else None,depth=depth,checks=o.rounds,observed=o.observed,
                missed=o.rounds-o.observed,max_missed=o.longest_missed,missing_days=o.missing_days,
                print_checks=o.prints,order_checks=o.proxies,gap120=o.gap120,complete=complete,**paired(t))


def totals(rows):
    closed = [x for x in rows if x['sell_et']]
    return {k:round(sum(x[k] for x in closed),2) if closed else None
            for k in ('mid_gross','mid_net','touch_gross','spread','fees','net')}


def summarize(mode,arm,book,rows):
    closed = [x for x in rows if x['sell_et']]
    overnight = [x for x in closed if x['held_sessions']>1]
    strict = [x for x in closed if x['complete']]
    liquid = [x for x in closed if x['depth']=='ok']
    used = peak = 0
    events = [(t.buy.seen,t.cost) for t in book]+[(t.sell.seen,-t.cost) for t in book if t.sell]
    for _, cost in sorted(events,key=lambda p:(p[0],-p[1])):
        used += cost
        peak = max(used,peak)
    trades = [dict(ledger='tape_research',closed_date_et=r['sell_et'][:10],
                   quantity=r['qty'],pnl_usd=r['net'],fees_usd=r['fees']) for r in closed]
    verdict = 'NO_CLOSED_TRADES'
    if trades:
        audit = evaluate_promotion_gate('tape_research',trades,capital_usd=peak,
                                        n_trials=(2+len(MODES))*len(ARMS))
        verdict = audit['verdict']
    realized = high = dd = 0
    for r in sorted(closed,key=lambda r:r['sell_et']):
        realized += r['net']
        high = max(high,realized)
        dd = max(dd,high-realized)
    return dict(mode=mode,arm=arm.label,entries=len(rows),closed=len(closed),pending=len(rows)-len(closed),
                **totals(rows),overnight=len(overnight),overnight_mid=totals(overnight)['mid_net'],
                overnight_net=totals(overnight)['net'],no_misses=sum(not x['missed'] for x in closed),
                no_gap120=sum(not x['gap120'] for x in closed),
                cross_no_gap120=sum(not x['gap120'] for x in overnight),complete=len(strict),complete_cross=sum(x['held_sessions']>1 for x in strict),
                complete_net=totals(strict)['net'],depth_ok=len(liquid),depth_ok_net=totals(liquid)['net'],
                short=sum(x['depth']=='short' for x in closed),peak_cost=round(peak,2),
                pending_cost=round(used,2),realized_dd=round(dd,2) if closed else None,
                stressed=round(sum(t.stressed for t in book if t.sell),2) if closed else None,
                stops=sum(x['reason']=='stop' for x in rows),trails=sum(x['reason']=='trail' for x in rows),
                timed=sum(x['reason']=='time' for x in rows),gate=verdict)


def daily(mode,arm,rows,days):
    mid = net = 0
    for ds in days:
        exits = [x for x in rows if x['sell_et'][:10]==ds]
        mid += sum(x['mid_net'] for x in exits)
        net += sum(x['net'] for x in exits)
        yield dict(mode=mode,arm=arm.label,day=ds,closed=len(exits),**totals(exits),
                   cumulative_mid=round(mid,2),cumulative_net=round(net,2))


def verify(base,sup,reference):
    m = json.loads((sup/'manifest.json').read_text())
    if digest(reference)!=m['reference']:
        raise ValueError('reference changed')
    for src,h in m['inputs'].items():
        if digest(base/src/'manifest.json')!=h:
            raise ValueError('base snapshot changed')
    for filename,h in m['files'].items():
        if not (sup/filename).resolve().is_relative_to(sup.resolve()) or digest(sup/filename)!=h:
            raise ValueError('supplement changed')
    return m


def replay(run,supplement,out,prior):
    base, sup = WORK/run, WORK/supplement
    reference = prior/'strict/matches.csv'
    m = verify(base,sup,reference)
    sources, signals, groups = {}, {}, {}
    for src in ('strict','expanded'):
        sources[src] = info = cache(base/src)
        signals[src] = defaultdict(list)
        for ds, meta in info['days'].items():
            if not meta.get('missing'):
                for row in json.loads((base/src/(ds+'.json')).read_text()):
                    s = Signal(**row)
                    signals[src][s.symbol].append(s)
        groups[src] = quote_groups(base/src,info)
    for src in ('extra','prints','orders'):
        info = {'days':{ds:{'quotes':v.get(src,0)} for ds,v in m['days'].items()}}
        groups[src] = quote_groups(sup/src,info)
    days = sorted(m['days'])
    start, last = map(date.fromisoformat,(days[0],days[-1]))
    early = date.fromisoformat(sources['expanded']['end'])
    ticks = schedule(start,last)
    prior_rows = [x for x in read_csv(prior/'strict/trades.csv') if x['arm']==PRIMARY.label]
    ref = read_csv(reference)
    wanted = {x['symbol'] for x in ref+prior_rows}
    admissions, outcomes = defaultdict(list), {}
    rejects = defaultdict(lambda: defaultdict(Counter))
    cover, recheck = [], []
    symbols = sorted(wanted | set(signals['strict']) | set(signals['expanded']))
    for sym in symbols:
        raw = {k:load_quotes(g.pop(sym,[]),k in ('extra','strict')) for k,g in groups.items()}
        direct = [('receipt',raw['strict']),('extra',raw['extra'])]
        streams = direct+[('prints',raw['prints']),('orders',raw['orders'])]
        direct_obs = sample(direct,start,last)
        mixed = sample(streams,start,last)
        if sym in wanted:
            for ds in days:
                op,cl = hours(date.fromisoformat(ds))
                info = dict(symbol=sym,day=ds)
                for k,qs in raw.items():
                    if k=='expanded':
                        continue
                    seen = [q.seen for q in qs if op<=q.seen<cl]
                    info[k] = len(seen)
                    info[k+'_last'] = iso(seen[-1] if seen else None)
                info['polls'] = sum(str(ticks[i].day)==ds for i in mixed)
                info['direct_polls'] = sum(str(ticks[i].day)==ds for i in direct_obs)
                cover.append(info)
        mixed_gaps = holes(streams,start,last)
        for src in signals:
            rows = signals[src].get(sym)
            if not rows:
                continue
            if src == 'strict':
                paths = dict(receipts=PricePath(start,last,direct_obs,holes(direct,start,last)),
                             supplemented=PricePath(start,last,mixed,mixed_gaps))
            else:
                paths = dict(expanded=PricePath(start,early,mixed,mixed_gaps),extended=PricePath(start,last,mixed,mixed_gaps))
            for mode,a,t,o in candidates(rows,raw[src],src=='strict',paths,rejects[src]):
                admissions[mode,a].append(t)
                outcomes[id(t)] = o
    out.mkdir(parents=True,exist_ok=False)
    stats, detail_rows, curves = [], [], []
    for mode in MODES:
        for a in ARMS:
            book = select(admissions[mode,a],a,Counter())
            rows = [detail(mode,a,t,outcomes[id(t)]) for t in book]
            stats.append(summarize(mode,a,book,rows))
            detail_rows.extend(rows)
            window = [d for d in days if mode!='expanded' or d<=str(early)]
            curves.extend(daily(mode,a,rows,window))
            if mode in ('receipts','supplemented') and a==PRIMARY:
                fixed = {(t.signal.symbol,iso(t.buy.seen)):t for t in admissions[mode,a]}
                for old in prior_rows:
                    t = fixed[old['symbol'],old['buy_et']]
                    assert int(old['qty'])==t.qty and float(old['ask'])==t.buy.ask
                    recheck.append(dict(previous=old['reason'],**detail(mode,a,t,outcomes[id(t)])))
            if a in (A,PRIMARY):
                print(mode,a.label,len(rows),stats[-1]['closed'],stats[-1]['net'],flush=True)
    for fname,data in [('summary',stats),('trades',detail_rows),('daily',curves),
                       ('coverage',cover),('original_entries',recheck)]:
        save_csv(out/(fname+'.csv'),data)
    m.update(rejects={src:{a.label:dict(r) for a,r in reasons.items()} for src,reasons in rejects.items()},
             supplement=supplement,previous=digest(prior/'strict/trades.csv'),
             code={p.name:digest(p) for p in Path(__file__).parent.glob('*.py')},
             results={p.name:digest(p) for p in out.glob('*.csv')})
    (out/'manifest.json').write_text(json.dumps(m,indent=2,sort_keys=True))


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    for k in ('run','supplement','report','prior'):
        p.add_argument('--'+k,type=name,required=True)
    a = p.parse_args()
    replay(a.run,a.supplement,Path('review')/a.report,Path('review')/a.prior)
