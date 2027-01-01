"""Local pool scheduler. Only --replace-flow enables the exclusive REST scanner."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import research_archive as archive
from flow_strategy import normalize_flow_trade
from market_calendar import is_nyse_trading_day
from .pool import Pool, usable
from .rules import Quote, Signal, hours, iso, local, stamp

ROOT=Path(__file__).resolve().parents[1]
RESEARCH=ROOT/'state/research'
HOME=ROOT/'work/tape-research/forward'
STREAMS=('flow_option_quote','ws_option_quote','gex_option_quote')


def utc(t):
    return datetime.fromtimestamp(t,timezone.utc).isoformat(timespec='microseconds')


def signal(e):
    p=e['payload']
    seen=stamp(e['received_at_utc'])
    f=normalize_flow_trade(p,local(seen))
    if not f or p.get('session_volume') is None or p.get('open_interest') is None:
        return None
    key=hashlib.sha256(f'{local(seen).date()}|{f.contract_symbol}|{f.aggregate_id}'.encode()).hexdigest()
    return key,Signal(f.contract_symbol,f.occurred_at_et.timestamp(),seen,f.premium_usd,
                      float(p.get('underlying_price_usd') or 0),int(p['session_volume']),int(p['open_interest']))


def extract(e,now):
    p=e['payload']
    sym=str(p.get('contract_symbol','')).split(':')[-1]
    source=e['dataset']
    seen=stamp(e['received_at_utc'])
    if source=='flow_entry_evidence':
        p=p.get('quote') or {}
    if (str(e.get('revision_type','')).upper().startswith('WITHDRAW') or p.get('is_busted')
            or p.get('stale') or p.get('confirmed') is False or
            (source=='ws_option_quote' and (p.get('confirmed') is not True or p.get('quote_mode')!='live'))):
        return sym,seen,None
    try:
        q=Quote(seen,stamp(p['quoted_at']),float(p['bid_usd']),float(p['ask_usd']),
                p.get('bid_size'),p.get('ask_size'))
        return sym,seen,q if usable(q,now) else None
    except (KeyError,TypeError,ValueError,OverflowError):
        return sym,seen,None


class Sidecar:
    def __init__(self,root=RESEARCH):
        self.root=root
        self.db=sqlite3.connect((root/'index.sqlite3').resolve().as_uri()+'?mode=ro',
                               uri=True,timeout=.1,isolation_level=None)
        self.db.execute('PRAGMA query_only=ON')
        self.db.execute('PRAGMA cache_size=-2048')
        self.seen=set()
        self.last_flow=None
        self.day=None

    def events(self,paths,wanted=None):
        for rel,fmt in paths:
            path=(self.root/rel).resolve()
            if not path.is_relative_to((self.root/'shards').resolve()):
                raise ValueError('invalid archive path')
            with archive._open_chunk_text_read(path,fmt) as f:
                for line in f:
                    if wanted and '"ticker":"SPXW' in line:
                        continue
                    yield json.loads(line)

    def signals(self,now):
        day=str(local(now).date())
        if self.day!=day:
            self.seen.clear()
            self.last_flow=None
            self.day=day
        rows=self.db.execute("""SELECT rel_path,storage_format FROM shards
             WHERE dataset='flow_trades_poll' AND session_date_et=?
             AND state IN ('COMPLETE','RECOVERED_COMPLETE') AND finalized_at_utc>=?
             AND finalized_at_utc<=?""",(day,utc(now-90),utc(now))).fetchall()
        result=[]
        for rel,fmt in rows:
            if rel in self.seen:
                continue
            for e in self.events([(rel,fmt)]):
                try:
                    self.last_flow=max(self.last_flow or 0,stamp(e['received_at_utc']))
                    pair=signal(e)
                except (KeyError,ValueError,TypeError,OverflowError):
                    continue
                if pair and pair[1].seen<=now:
                    result.append(pair)
            self.seen.add(rel)
        return result

    def quotes(self,now,symbols):
        if not symbols:
            return {}
        day=str(local(now).date())
        paths=set()
        wanted=set(symbols)
        for k in range(0,len(symbols),50):
            chunk=symbols[k:k+50]
            sql="""SELECT s.rel_path,s.storage_format FROM shard_tickers st
              INDEXED BY idx_shard_tickers_lookup
              JOIN shards s ON s.shard_id=st.shard_id
              WHERE st.dataset IN (?,?,?) AND st.session_date_et=?
              AND st.ticker IN ("""+','.join('?'*len(chunk))+""")
              AND st.max_received_at_utc>=? AND s.finalized_at_utc<=?
              AND s.state IN ('COMPLETE','RECOVERED_COMPLETE')"""
            paths.update(self.db.execute(sql,(*STREAMS,day,*chunk,utc(now-16),utc(now))).fetchall())
        paths.update(self.db.execute("""SELECT rel_path,storage_format FROM shards
             WHERE dataset IN ('flow_entry_evidence','gex_option_quote') AND session_date_et=?
             AND state IN ('COMPLETE','RECOVERED_COMPLETE') AND finalized_at_utc>=?
             AND finalized_at_utc<=? AND index_mode='record'""",(day,utc(now-16),utc(now))).fetchall())
        latest={}
        for e in self.events(sorted(paths),wanted):
            if e['dataset']=='ws_option_quote' and e.get('ticker') not in wanted:
                continue
            sym,ts,q=extract(e,now)
            if sym not in wanted or ts>now:
                continue
            prev=latest.get(sym)
            if prev is None or ts>prev[0]:
                latest[sym]=(ts,e['dataset'],q)
            elif ts==prev[0] and prev[2]!=q:
                latest[sym]=(ts,e['dataset'],None)
        return {sym:(src,q) for sym,(_,src,q) in latest.items() if q is not None}


def source_health(now,last_flow):
    """Absence of archived events cannot establish a successful zero-signal scan."""
    d=local(now).date()
    op,cl=hours(d)
    if not is_nyse_trading_day(d) or not op<=now<cl:
        return 'OUTSIDE_SESSION'
    if last_flow is None or not op<=last_flow<=now:
        return 'NO_FLOW_EVIDENCE'
    return 'RECENT_FLOW' if now-last_flow<=300 else 'STALE_FLOW'


def tick(pool,reader,clock=time.time,replacement=None):
    t=clock()
    day=local(t).date()
    op,cl=hours(day)
    if not is_nyse_trading_day(day) or not op<=t<cl:
        pool.expire(t)
        return
    slot=int(t//60)*60+15
    last=pool.db.execute("SELECT v FROM meta WHERE k='slot'").fetchone()
    due=t>=slot and (not last or last[0]<slot)
    error=''
    quotes={}
    try:
        source=replacement or reader
        signals=source.signals(t)
        pool.candidates(clock(),signals)
        targets=pool.targets(t) if due else [x[0] for x in pool.db.execute(
            "SELECT DISTINCT symbol FROM candidates WHERE status='WAIT'")]
        quotes=(replacement.quotes(clock(),targets,due) if replacement
                else reader.quotes(clock(),targets))
    except (OSError,sqlite3.Error,KeyError,ValueError,TypeError) as exc:
        error=type(exc).__name__
    now=clock()
    if now>=cl or now>=slot+60:
        return
    pool.step(now,quotes,slot if due else None,error)
    if due or error or (replacement and (replacement.entry_allowed or replacement.issue)):
        state=pool.report(now)
        state['last_flow_et']=iso(getattr(source,'last_flow',None))
        state['signal_source']=source_health(now,getattr(source,'last_flow',None))
        if replacement:
            replacement.describe(state,now)
        if error:
            state['error']=error
        return state


def publish(state):
    state.setdefault('signal_source',source_health(stamp(state['as_of']),None))
    tmp=HOME/'status.tmp'
    tmp.write_text(json.dumps(state,indent=2,ensure_ascii=False))
    tmp.replace(HOME/'status.json')
    if state.get('error') or (state.get('health') or {}).get('urgent') or state.get('unresolved'):
        print('URGENT_REVIEW',state['as_of'],state.get('error','QUOTE_GAP_OR_UNRESOLVED'),
              file=sys.stderr,flush=True)


def run(watch,replace_flow=False):
    os.umask(0o077)
    HOME.mkdir(exist_ok=True,parents=True)
    with (HOME/'collector.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        pool=Pool(HOME/'pool.sqlite3')
        reader=replacement=guard=alerts=None
        try:
            if replace_flow:
                from .flow_replacement import Replacement, exclusive
                try:
                    guard=exclusive()
                except (RuntimeError,OSError) as exc:
                    publish(dict(as_of=iso(time.time()),error='LEGACY_INTERLOCK',mode='BLOCKED'))
                    raise RuntimeError('Flow interlock unavailable') from exc
            while True:
                t=time.time()
                d=local(t).date()
                op,cl=hours(d)
                if not is_nyse_trading_day(d) or t>=cl or t<op-600:
                    pool.finish(t)
                    state=pool.report(t)
                    if replace_flow:
                        if replacement is None:
                            replacement=Replacement(pool,None)
                        replacement.describe(state,t)
                        state['signal_source']='OUTSIDE_SESSION'
                    publish(state)
                    return
                if t<op and watch:
                    time.sleep(min(15,op-t))
                    continue
                try:
                    if reader is None and replacement is None:
                        try:
                            reader=Sidecar()
                        except (OSError,sqlite3.Error):
                            if not replace_flow:
                                raise
                        if replace_flow:
                            replacement=Replacement(pool,reader)
                            if watch:
                                from .flow_discord import FlowAlerts
                                try:
                                    worker=FlowAlerts(HOME/'pool.sqlite3')
                                    worker.thread.start()
                                    alerts=worker
                                except RuntimeError:
                                    print("TAPE_FLOW WORKER_UNAVAILABLE",file=sys.stderr,flush=True)
                    result=tick(pool,reader,replacement=replacement)
                    if alerts:
                        alerts.wake.set()
                    if result:
                        publish(result)
                except (OSError,sqlite3.Error,ValueError) as exc:
                    publish(dict(as_of=iso(time.time()),error=type(exc).__name__))
                    if reader:
                        reader.db.close()
                    reader=replacement=None
                if not watch:
                    return
                time.sleep(max(.2,5-time.time()%5))
        finally:
            if alerts:
                alerts.close()
            if reader:
                reader.db.close()
            pool.db.close()
            if guard:
                guard.close()


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('action',choices=['once','watch','status'])
    p.add_argument('--replace-flow',action='store_true',help='replace retired Flow using capped REST during market hours')
    args=p.parse_args()
    if args.action=='status':
        f=HOME/'status.json'
        print(f.read_text() if f.exists() else 'NOT_STARTED')
    else:
        t=time.time()
        d=local(t).date()
        if args.action=='once' or (is_nyse_trading_day(d) and hours(d)[0]-600<=t<hours(d)[1]+300):
            run(args.action=='watch',args.replace_flow)
