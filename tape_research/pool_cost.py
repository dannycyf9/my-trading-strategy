"""No API calls. Compute incremental full-pool and screening costs from frozen B-L2."""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from datetime import date, timedelta
from math import ceil
from pathlib import Path

from .engine import gate
from .rules import Signal, hours, local, sessions, stamp, terms


def horizon(day, symbol):
    expiry = terms(symbol)[1]
    return list(sessions(day, min(expiry,day+timedelta(days=24))))[:8]


def estimate(entries, candidates, days):
    starts, until = {}, {}
    for sym,when in sorted(entries,key=lambda x:x[1]):
        day = local(when).date()
        if day <= until.get(sym,date.min):
            continue
        span = horizon(day,sym)
        starts[day,sym] = when
        until[sym] = span[-1]
    for day in days:
        op,close = hours(day)
        active = {sym:ts for (d,sym),ts in starts.items() if day in horizon(d,sym)}
        pending = {s for s,t in candidates if local(t).date()==day and s not in active}
        slots = int((close-op)/60)
        cost = {i:sum(ceil((close-max(t,op))/(60*i)) for t in active.values()) for i in (1,5,15)}
        yield dict(day=str(day),new=sum(t>=op for t in active.values()),active=len(active),
                   minutes=slots,m1=cost[1],m5=cost[5],m15=cost[15],
                   full_day_m1=len(active)*slots,extra_distinct_checks=len(pending),
                   m1_with_checks=cost[1]+len(pending),
                   history_full_day=len(active)*ceil((slots+1)/5))


def run(out):
    root = Path('work/tape-research/dec31/strict')
    with Path('review/td032-carry-01/trades.csv').open(encoding='utf-8-sig') as f:
        entries = {(r['symbol'],stamp(r['buy_et'])) for r in csv.DictReader(f)
                   if r['mode']=='supplemented' and r['arm'] in
                   ('B-L2-0s-10pct-target','B-L2-0s-20pct-target')}
    days = [date.fromisoformat(ds) for ds in sorted(json.loads((root/'manifest.json').read_text())['days'])]
    signals = [Signal(**v) for day in days for v in json.loads((root/(str(day)+'.json')).read_text())]
    candidates = [(s.symbol,s.seen) for s in signals if not gate(s,'L2')]
    result = list(estimate(entries,candidates,days))
    out.mkdir(parents=True,exist_ok=True)
    with (out/'cost.csv').open('x',encoding='utf-8-sig',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=result[0])
        writer.writeheader()
        writer.writerows(result)
    for block in [result,result[7:],[r for r in result[7:] if r['minutes']==390]]:
        print(len(block),{k:round(sum(r[k] for r in block)/len(block),1) for k in result[0] if k!='day'})
    print('signals',len(candidates),'admitted',len(entries))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('out',type=Path)
    run(parser.parse_args().out)
