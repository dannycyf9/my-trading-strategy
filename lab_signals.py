"""Read-only signal funnels. Missing direction or visibility never becomes a priced event."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
import sqlite3

from bar_history import ET
from trade_review_data import parse_ts_strict


def direction(value):
    if value in ("PUT_CREDIT", "BULL", "BULLISH", "C"):
        return 1
    if value in ("CALL_CREDIT", "BEAR", "BEARISH", "P"):
        return -1
    return None


def reason(stage, raw):
    text = str(raw).lower()
    for name, matches in (
        ("点差", ("spread", "点差")),
        ("数据/报价", ("missing", "stale", "invalid", "unavailable", "缺失", "过期", "incomplete")),
        ("DTE", ("dte", "expir", "到期")),
        ("时段", ("window", "cutoff", "时段", "entry time")),
        ("评分", ("score", "tier", "评分")),
        ("结构", ("structure", "z_vwap", "anchor", "squeeze", "pullback", "liq", "q4")),
        ("资金/持仓", ("portfolio", "occupied", "capacity", "budget", "上限", "sizing", "f1_shadow")),
        ("配额", ("quota",)),
        ("执行/报价", ("quote", "bid", "ask", "execution", "报价")),
    ):
        if any(k in text for k in matches):
            return name
    return {"gex_gate":"结构", "entry_cutoff":"时段", "sizing":"资金/持仓",
            "portfolio_rejected":"资金/持仓", "execution_gate":"执行/报价",
            "hard_filter":"基础过滤", "f1_shadow_open":"资金/持仓"}.get(stage, "其他")


def scans(root, cutoff, engines, warnings):
    counts = {k: Counter() for k in engines}
    rejected = []
    seen = set()

    def add(engine, day, uid, ticker, sign, visible, decision, stage, why, structure, version):
        key = (engine, day, uid)
        if key in seen:
            return
        seen.add(key)
        c = counts[engine]
        c["检查"] += 1
        if stage == "filled":
            c["通过"] += 1
            return
        c["拒绝"] += 1
        label = reason(stage, why)
        c[label] += 1
        if sign is None:
            return
        c["有方向的拒绝"] += 1
        vis, dt = parse_ts_strict(visible), parse_ts_strict(decision)
        if not vis or not dt or vis > dt or dt > cutoff or dt.astimezone(ET).date().isoformat() != day:
            c["拒绝缺时间证据"] += 1
            return
        rejected.append(dict(key=f"{engine}:reject:{day}:{uid}", engine=engine, day=day, ticker=ticker,
                             sign=sign, visible=vis.isoformat(), decision=dt.isoformat(), version=version,
                             structure=structure, stage=label, cohort="rejected"))

    log = root.parent / "logs/flow_decisions.jsonl"
    day_limit = cutoff.astimezone(ET).date().isoformat()
    if log.exists():
        with log.open() as source:
            for line in source:
                try:
                    x = json.loads(line)
                    d = x["session_date_et"]
                    if d > day_limit or (parse_ts_strict(x.get("decided_at") or x["ts_et"]) or cutoff) > cutoff:
                        continue
                    add("flow", d, x["aggregate_id"], x["ticker"], direction(x["right"]) if x.get("side")=="A" else None,
                        x.get("first_visible_at"), x.get("decided_at"), x["stage"], x.get("reason",x["stage"]),
                        x.get("stage"), x.get("strategy_version") or "unknown")
                except (KeyError, TypeError, ValueError):
                    counts["flow"]["日志异常"] += 1
    else:
        warnings.append("缺 Flow 决策日志")
    index = root / "research/index.sqlite3"
    if not index.exists():
        warnings.append("缺研究索引")
        return counts, rejected
    with closing(sqlite3.connect(index.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        for uid, eng, day, stamp, status, payload in db.execute(
                "SELECT audit_id,engine,session_date_et,decided_at_utc,status,payload_json FROM decision_audit "
                "WHERE session_date_et<=? AND status IN ('T3_ENTRY_CHECK','NO_TRADE','RESEARCH_CANDIDATE','SCAN_5M','WAITING')",
                (day_limit,)):
            if eng not in counts or (parse_ts_strict(stamp) or cutoff) > cutoff:
                continue
            x = json.loads(payload)
            if eng == "spx_vertical":
                ok = status == "RESEARCH_CANDIDATE"
                add(eng,day,uid,"SPX",direction(x.get("side")),stamp,stamp,"filled" if ok else status,
                    "missing" if status=="WAITING" else x.get("reasons"), x.get("structures",[]),"unknown")
            elif eng == "pulse_t3":
                stage = x.get("stage")
                add(eng,day,uid,"SPX",direction(x.get("direction")),x.get("first_visible_at"),stamp,
                    stage if stage=="filled" else "skip",stage,"T"+str(x.get("tier")),"unknown")
            elif eng == "gex_buyer":
                candidates = {r["ticker"]:r for r in x.get("candidates", [])}
                opened = {r.get("ticker") for r in x.get("shadow_events", []) if r.get("status")=="SHADOW_OPEN"}
                skipped = {r.get("ticker"):r.get("reason") for r in x.get("shadow_events", []) if r.get("status")=="SHADOW_SKIPPED"}
                checks = x.get("entry_checks", {})
                errors = x.get("ticker_errors", {})
                counts[eng]["未记录原因"] += max(0,x.get("scanned_tickers",0)-len(set(checks)|set(candidates)))
                for tk in sorted(set(checks)|set(candidates)|set(errors)):
                    cx, cand = checks.get(tk,{}), candidates.get(tk,{})
                    why = "missing" if tk in errors else skipped.get(tk,"quote" if cand else cx.get("reasons"))
                    add(eng,day,uid+tk,tk,direction(cand.get("direction")),cx.get("visible"),x.get("decision_at"),
                        "filled" if tk in opened else "skip",why,cand.get("structure_type"),"unknown")
    return counts, rejected
