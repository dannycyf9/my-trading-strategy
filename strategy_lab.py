"""Offline Strategy Research Lab V1. Reads existing evidence, cannot trade or fetch."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from itertools import combinations
import json
import math
from pathlib import Path
import sqlite3
from statistics import correlation

from bar_history import ET, session_bounds
from daily_trade_review import _atomic_write_text
import flow_o2_review
import lab_events as study
import lab_signals
from market_calendar import nyse_close_hm
import strategy_eval_gate as gate
import strategy_trials
from trade_review_data import ResearchIndexReader, parse_ts_strict

ROOT = Path(__file__).resolve().parent
ENGINES = tuple(gate.LEDGER_SPECS)
LABELS = dict(spx_vertical="SPX 价差", pulse_t3="Pulse T3", flow="Flow", gex_buyer="GEX 买方")
UTC = timezone.utc


def costs(engine, qty, pnl, fees, spxw=False):
    if type(qty) is not int or qty <= 0 or any(type(x) not in (int,float) or not math.isfinite(x)
                                              for x in (pnl, fees)) or fees < 0:
        raise ValueError("cost evidence")
    legs = 2 if engine == "spx_vertical" else 1
    contracts = qty * legs
    standard = round(pnl + fees - contracts * 2 * (1 if spxw or engine in ("spx_vertical","pulse_t3") else .65), 2)
    return dict(original=pnl, standard=standard, stress=round(standard-10*contracts, 2))


def trade_event(engine, row, cutoff):
    spec = gate.LEDGER_SPECS[engine]
    opened, closed = (parse_ts_strict(row[k]) for k in ("opened_at","closed_at"))
    if not closed or closed > cutoff:
        if closed:
            return
        raise ValueError("missing close")
    if not opened or opened > closed or opened.astimezone(ET).date().isoformat() != row["session_date_et"]:
        raise ValueError("invalid entry")
    session_bounds(row["session_date_et"])
    session_bounds(closed.astimezone(ET).date().isoformat())
    side = lab_signals.direction(row.get("side") or row.get("right") or row.get("direction"))
    if side is None:
        raise ValueError("unknown direction")
    ticker = row.get("ticker") or ("SPX" if engine in ("spx_vertical","pulse_t3") else None)
    if not ticker:
        raise ValueError("missing ticker")
    qty = 1 if engine=="spx_vertical" else row[spec["qty_expr"]]
    fees = row["entry_fee_usd"]+row["exit_fee_usd"] if engine=="flow" else row["fees_usd"]
    net = row[spec["pnl_col"]]
    money = costs(engine,qty,net,fees,str(row.get("contract_symbol","")).startswith("SPXW"))
    if engine=="spx_vertical":
        risk = row["width_points"]-row["credit_points"]
    else:
        risk = row["entry_ask_usd"] if engine=="flow" else row["entry_option_price"]
    if not math.isfinite(risk) or risk <= 0:
        raise ValueError("bad risk")
    return dict(engine=engine, key=engine+":"+str(row[spec["id_col"]]), ticker=ticker, sign=side,
                decision=opened.isoformat(), visible=None, day=row["session_date_et"], cohort="opened",
                version=row.get("strategy_version") or "unknown",
                structure=row.get("gex_structure") or row.get("structure_type") or row.get("side") or row.get("tier"),
                exit=closed.isoformat(), closed_day=closed.astimezone(ET).date().isoformat(),
                reason=row.get("exit_reason") or row.get("close_reason"), costs=money, qty=qty,
                risk=round(risk*100*qty,2), partial=bool(row.get("partial_harvested")),
                ict_enabled=bool(row.get("ict_enabled")))


def load_books(root, cutoff, warnings):
    events, raw = [], {}
    for eng, spec in gate.LEDGER_SPECS.items():
        db = root/Path(spec["db_path"]).name
        if not db.exists():
            warnings.append(f"{eng} 缺账本")
            continue
        try:
            with closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro", uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                for r in conn.execute("SELECT * FROM positions WHERE "+spec["where"]+" AND session_date_et<=?",
                                      (cutoff.astimezone(ET).date().isoformat(),)):
                    try:
                        row = dict(r)
                        item = trade_event(eng,row,cutoff)
                        if item:
                            events.append(item)
                            raw[item["key"]] = row
                    except (ValueError, KeyError, TypeError, OverflowError):
                        warnings.append(eng+" 交易证据不完整")
        except sqlite3.Error:
            warnings.append(eng+" 账本读取失败")
    return sorted(events,key=lambda x:(x["decision"],x["key"])), raw


def totals(group):
    return {k:round(sum(e["costs"][k] for e in group),2) if group else None
            for k in ("original","standard","stress")}


def portfolio(events):
    days = defaultdict(list)
    for e in events:
        days[e["closed_day"]].append(e)
    daily = {}
    curves = defaultdict(dict)
    for d, rows in sorted(days.items()):
        for eng in ENGINES:
            sub = [e for e in rows if e["engine"]==eng]
            if sub:
                curves[eng][d] = totals(sub)["original"]
        daily[d] = dict(**totals(rows), engines=len({e["engine"] for e in rows}),
                        max_risk=0, overlap_sec=0, delta=None, partial=any(e["partial"] for e in rows))
    # Split cross-session holdings at the RTH boundaries. Never net opposing shadow ledgers.
    for d, info in daily.items():
        lo, hi = session_bounds(d)
        points = []
        for e in events:
            a,b = max(datetime.fromisoformat(e["decision"]),lo), min(datetime.fromisoformat(e["exit"]),hi)
            if a < b:
                points.extend([(a,1,e),(b,-1,e)])
        active = {}
        last = lo
        for t, op, e in sorted(points,key=lambda x:(x[0],x[1])):
            if any(len({v["engine"] for v in active.values() if v["sign"]==s})>=2 for s in (-1,1)):
                info["overlap_sec"] += (t-last).total_seconds()
            if op == 1:
                active[e["key"]] = e
            else:
                active.pop(e["key"],None)
            info["max_risk"] = round(max(info["max_risk"], sum(v["risk"] for v in active.values())),2)
            last=t
        info["overlap_sec"] = round(info["overlap_sec"],1)
    pairs=[]
    for a,b in combinations(ENGINES,2):
        common=sorted(curves[a].keys() & curves[b].keys())
        series = [[curves[k][d] for d in common] for k in (a,b)]
        corr=round(correlation(*series),3) if len(common)>=5 and all(len(set(v))>1 for v in series) else None
        pairs.append(dict(a=a,b=b,n=len(common),correlation=corr))
    return dict(daily=daily, pairs=pairs)


def spx_budget(root, day):
    """Upper bound for first eligible spread each day. PIT inventory, not a fill model."""
    files = sorted(f for f in (root/"research").glob("spx_entry_screen_eval_*.json") if f.stem[-10:]<=day)
    index = root/"research/index.sqlite3"
    if not files or not index.exists():
        return []
    first={}
    for x in sorted(json.loads(files[-1].read_text())["passed_candidates"],key=lambda c:c["decision_now_utc"]):
        if x["session_date_et"] <= day:
            first.setdefault(x["session_date_et"],x)
    output=[dict(flat=t, sessions=0, marks=0, missing_bars=0, indexed_legs=0, missing_units=0)
            for t in ("13:00","14:30","15:30")]
    with closing(sqlite3.connect(index.resolve().as_uri()+"?mode=ro",uri=True)) as db:
        for d,x in first.items():
            entry=parse_ts_strict(x["decision_now_utc"])
            bars,legs=set(),set()
            for ds,sym,t in db.execute("SELECT dataset,ticker,event_at_utc FROM records WHERE dataset IN "
                    "('spx_bars_1m_history','spx_option_pit_quote') AND session_date_et=? AND version=1",(d,)):
                at=parse_ts_strict(t)
                if ds=="spx_bars_1m_history" and sym=="SPX":
                    bars.add(at+timedelta(minutes=1))
                elif ds=="spx_option_pit_quote":
                    legs.add((sym,at))
            for item in output:
                end = datetime.combine(date.fromisoformat(d),time.fromisoformat(item["flat"]),ET)
                if end >= session_bounds(d)[1]:
                    continue
                item["sessions"]+=1
                t=entry.replace(second=0,microsecond=0)+timedelta(minutes=1)
                while t<=end:
                    item["marks"]+=1
                    item["missing_bars"]+=int(t not in bars)
                    n=sum((x[k],t) in legs for k in ("short_symbol","long_symbol"))
                    item["indexed_legs"]+=n
                    item["missing_units"]+=2-n
                    t+=timedelta(minutes=1)
    return output


def summarize(rows):
    return {str(w):study.stats(rows,w) for w in study.WINDOWS}


def build(root, day, *, now=None):
    root=Path(root)
    d=date.fromisoformat(day)
    if d.isoformat()!=day:
        raise ValueError("ISO date required")
    cutoff=min(now or datetime.now(UTC), datetime.combine(d,time.max,ET)).astimezone(UTC)
    if d>cutoff.astimezone(ET).date():
        raise ValueError("future report")
    warnings=[]
    opened, raw=load_books(root,cutoff,warnings)
    try:
        funnel,rejected=lab_signals.scans(root,cutoff,ENGINES,warnings)
    except (OSError,ValueError,sqlite3.Error,KeyError,TypeError):
        warnings.append("决策记录不可用")
        funnel,rejected={k:Counter() for k in ENGINES},[]
    grids={}
    events=opened+rejected
    for e in events:
        key=(e["ticker"],e["day"])
        if key not in grids:
            try:
                grids[key]=study.minute_grid(root,*key,cutoff)
            except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
                grids[key]={}
                warnings.append("分钟缓存无效")
        grid=grids[key]
        study.measure(e,grid,cutoff)
        if "exit" in e:
            close=datetime.fromisoformat(e["exit"])
            e["post_exit_15m"]=study.path(grid,int(close.timestamp())//60*60+60,15,e["sign"])
    try:
        with closing(ResearchIndexReader(root/"research")) as reader:
            for e in opened:
                if e["engine"] in ("pulse_t3","gex_buyer") and e["closed_day"]==day:
                    row=raw[e["key"]]
                    e["post_bid"]=study.post_bid(reader,dict(row,engine=e["engine"]),datetime.fromisoformat(e["exit"]),cutoff)
    except (sqlite3.Error,KeyError,TypeError,ValueError,OSError):
        warnings.append("退出后报价证据不完整")
    engines={}
    for eng in ENGINES:
        rows=[e for e in opened if e["engine"]==eng]
        denied=[e for e in rejected if e["engine"]==eng]
        trials=strategy_trials.family(eng)
        groups=defaultdict(list)
        exits=defaultdict(list)
        for e in rows+denied:
            period="前向" if e["day"]>=study.FORWARD else "探索"
            groups["/".join([period,e["version"],e["cohort"]])].append(e)
        for e in rows:
            exits[e["reason"] or "unknown"].append(e)
        exit_stats={}
        for reason,sub in exits.items():
            after=[r["post_exit_15m"]["bp"] for r in sub if r["post_exit_15m"]]
            exit_stats[reason]=dict(n=len(sub),**totals(sub),post_n=len(after),
                                    post_bp=round(sum(after)/len(after),2) if after else None)
        engines[eng]=dict(label=LABELS[eng], trades=len(rows), days=len({e["closed_day"] for e in rows}),
            forward_days=len({e["closed_day"] for e in rows if e["day"]>=study.FORWARD}),
            registered=trials["count"], complete=trials["complete"],
            trials=max(trials["count"],gate.DEFAULT_PROMOTION_TRIALS), experiments=trials["experiments"],
            costs=totals(rows), funnel=dict(funnel[eng]), opened=summarize(rows),
            rejected=summarize(denied), all_signals=summarize(rows+denied),
            groups={k:summarize(v) for k,v in groups.items()}, exits=exit_stats,
            option_control=dict(status="INSUFFICIENT_CHAIN_AND_CAPITAL_PATH",eligible=0,total=len(rows)))
    try:
        budget=spx_budget(root,day)
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
        budget=[]
        warnings.append("SPX 预算证据缺失")
    try:
        o2=flow_o2_review.paired_report(root,cutoff.isoformat())
        coverage = Counter()
        for pair in o2.get("pairs", []):
            coverage.update(pair["ict_window_status"])
        o2={k:o2[k] for k in ("status","paired","closed_main","paired_delta_usd","excluded")}
        o2["ict_window_status"] = dict(coverage)
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
        o2=dict(status="UNAVAILABLE")
    flow=[e for e in opened if e["engine"]=="flow"]
    return dict(version="lab-v1",date_et=day,cutoff=cutoff.isoformat(),forward=study.FORWARD,engines=engines,
                portfolio=portfolio(opened), events=events, spx_budget=budget, warnings=dict(Counter(warnings)),
                o2=o2,ict_enabled=sum(e["ict_enabled"] for e in flow),flow_n=len(flow), promotion_ready=False)


def research_priorities(engines):
    """Rank data repair opportunities, not trading variants or expected returns."""
    gaps = []
    tasks = []
    for eng in engines.values():
        n = eng["opened"]["15"]["missing"].get("bar_gap", 0)
        if n:
            gaps.append((n, eng["label"]))
    for n, label in sorted(gaps, reverse=True):
        tasks.append(f"{label} · 核查 {n} 笔开仓后 15 分钟的缺失分钟线，区分采集缺口和数据源覆盖限制。")
    incomplete = [e["label"] for e in engines.values() if not e["complete"]]
    if incomplete:
        tasks.append("补核试验登记与冻结参数依据 · " + "、".join(incomplete))
    tasks.append("按版本积累前向样本，主账本与可核验样本外各至少 60 个交易日，再按成本后期望及完整门禁复核。")
    return tasks


def render(report):
    lines = [f"策略研究 · 截至 {report['date_et']} ET（累计，含探索样本）", "",
             "|引擎|15 分钟覆盖|匹配数|超额 bp|原账本 $|统一情景 $|压力 $|",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for e in report["engines"].values():
        v, c = e["opened"]["15"], e["costs"]
        delta = v["excess_bp"] if v["matched"] else "—"
        lines.append(f"|{e['label']}|{v['valid']}/{v['total']}|{v['matched']}|{delta}|"
                     f"{c['original']}|{c['standard']}|{c['stress']}|")
    lines.extend(["", "开仓时点代理信号。超额仅比较可匹配的标的走势，缺行情不填零。"
                  "缺完整候选链与资金路径，不估随机期权盈亏，不作晋级依据。"])
    lines.extend(["", "### 研究优先级（不自动改策略）", ""])
    lines.extend(f"{i}. {task}" for i,task in enumerate(report["priorities"],1))
    return "\n".join(lines)


def run(state_dir, hub_dir, day, *, report=None):
    report = build(state_dir, day) if report is None else dict(report, warnings=dict(report["warnings"]))
    report["priorities"] = research_priorities(report["engines"])
    base = Path(hub_dir)/"rsi_reviews"
    report["comparisons"] = {}
    for name in ("s_tier", "flow_entry_abcd"):
        try:
            src = json.loads((base/name/f"{day}.json").read_text())
            for section, data in src["sections"].items():
                report["comparisons"][name+"/"+section] = {
                    arm:{k:m.get(k) for k in ("closed_trades","skipped","total_net_pnl_usd",
                                               "delta_vs_a_usd","stressed_net_pnl_usd")}
                    for arm,m in data["groups"].items()}
        except (OSError,ValueError,KeyError,TypeError,AttributeError):
            report["warnings"][name+" 对照不完整"] = 1
    report["losses"] = [{k:e[k] for k in ("engine","day","ticker","reason","costs")}
                        | {"bp":e["windows"]["15"]["bp"]} for e in report["events"]
                        if "costs" in e and e["costs"]["original"]<0 and e["windows"]["15"].get("bp",0)>0]
    directory = base/"strategy_lab"
    directory.mkdir(parents=True,exist_ok=True)
    md = render(report)
    _atomic_write_text(directory/f"{day}.json",json.dumps(report,ensure_ascii=False,allow_nan=False))
    _atomic_write_text(directory/f"{day}.md",md+"\n")
    del report["events"]
    _atomic_write_text(directory/f"{day}.web.json",json.dumps(report,ensure_ascii=False,allow_nan=False))
    return dict(status="DIAGNOSTIC",markdown=md,promotion_ready=False)


def exit_coverage(state_dir, day, *, now=None):
    """Offline counts for fixed WS marks only. Never interpolate or infer an exit."""
    now = now or datetime.now(UTC)
    start, close = session_bounds(day)
    if now.utcoffset() is None or now < start:
        raise ValueError("invalid coverage cutoff")
    cutoff = min(close, now)
    warnings = []
    events, raw = load_books(state_dir, cutoff, warnings)
    counts = {engine: {str(n): Counter() for n in (1,5,15,30)} for engine in ("gex_buyer","pulse_t3")}
    with closing(ResearchIndexReader(state_dir/"research")) as reader:
        for e in events:
            engine = e["engine"]
            if engine not in counts or e["closed_day"] != day:
                continue
            row = dict(raw[e["key"]], engine=engine)
            for horizon, tally in counts[engine].items():
                if not row.get("contract_symbol") or e["day"] != day:
                    tally["unsupported"] += 1
                    continue
                mark = study.post_bid(reader, row, datetime.fromisoformat(e["exit"]), cutoff,
                                      minutes=int(horizon), ws=True)
                tally[mark["status"]] += 1
    return dict(date_et=day, cutoff=cutoff.isoformat(), dataset="ws_option_quote",
                minutes=counts, warnings=dict(Counter(warnings)), promotion_ready=False)


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date",required=True)
    parser.add_argument("--state-dir",type=Path,default=ROOT/"state")
    parser.add_argument("--hub-dir",type=Path,default=ROOT/"knowledge_hub")
    parser.add_argument("--exit-coverage",action="store_true",help="Only print GEX/T3 post-exit WS coverage JSON")
    args=parser.parse_args()
    if args.exit_coverage:
        print(json.dumps(exit_coverage(args.state_dir,args.date),ensure_ascii=False))
    else:
        print(run(args.state_dir,args.hub_dir,args.date)["markdown"])
