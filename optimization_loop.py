"""Local post-close optimizer. Bare command is offline and does not dispatch agents."""
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from bar_history import ET, session_bounds, is_nyse_trading_day
from daily_trade_review import _atomic_write_text
import discord_notifier
from flow_strategy import parse_ts_tz
import optimization_data as data
from optimization_eval import encode, fingerprint, observation, dates_after, project, evaluate, HORIZON, SLEEVE, RESERVE
import optimization_worker as worker
import strategy_lab as lab

ROOT = worker.ROOT
UTC = timezone.utc
LABELS = lab.LABELS


def connect(folder):
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    db=sqlite3.connect(folder/"loop.sqlite3",timeout=5)
    db.row_factory=sqlite3.Row
    db.executescript("""
    PRAGMA foreign_keys=ON;
    CREATE TABLE IF NOT EXISTS runs(day TEXT, stage TEXT, digest TEXT, report TEXT, stamp TEXT,
       PRIMARY KEY(day,stage,digest));
    CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, issue TEXT, engine TEXT, kind TEXT,
       priority INTEGER, day TEXT, inputs TEXT, base TEXT, status TEXT, result TEXT DEFAULT '{}',
       UNIQUE(issue,inputs,base));
    CREATE TABLE IF NOT EXISTS launches(task INTEGER PRIMARY KEY,week TEXT,lane TEXT,stamp TEXT);
    CREATE TABLE IF NOT EXISTS trials(version TEXT PRIMARY KEY,engine TEXT,frozen TEXT,params TEXT,
       task INTEGER UNIQUE REFERENCES tasks(id));
    CREATE TABLE IF NOT EXISTS sessions(task INTEGER,day TEXT,body TEXT,digest TEXT,PRIMARY KEY(task,day));
    CREATE TABLE IF NOT EXISTS notices(key TEXT PRIMARY KEY, day TEXT, body TEXT, status TEXT, retry REAL);
    CREATE TABLE IF NOT EXISTS decisions(task INTEGER,action TEXT,token TEXT,stamp TEXT,detail TEXT,
       PRIMARY KEY(task,action));
    """)
    return db


def opt(num):
    return f"OPT-{num:04d}"


def budget(db, now):
    d=now.astimezone(ET).date()
    week=str(d-timedelta(days=d.weekday()))
    counts=dict(db.execute("SELECT lane,count(*) FROM launches WHERE week=? GROUP BY lane",(week,)))
    return dict(week=week,weekday=counts.get("weekday",0),weekend=counts.get("weekend",0))


def reserve(db, task, now):
    with db:
        db.execute("BEGIN IMMEDIATE")
        b=budget(db,now)
        lane="weekend" if now.astimezone(ET).weekday()>=5 else "weekday"
        if b[lane]>=(1 if lane=="weekend" else 2):
            return False
        if not db.execute("UPDATE tasks SET status='RUNNING' WHERE id=? AND status='QUEUED'",(task,)).rowcount:
            return False
        db.execute("INSERT INTO launches VALUES(?,?,?,?)",(task,b["week"],lane,now.isoformat()))
        return True


def enqueue(db, day, eng, kind, priority, inputs, base):
    issue=kind+"/"+eng
    previous=db.execute("SELECT * FROM tasks WHERE issue=? ORDER BY id DESC LIMIT 1",(issue,)).fetchone()
    if previous and day<previous["day"]:
        return
    if previous and previous["status"] in ("RUNNING","FORWARD","REVIEW","APPROVED"):
        return
    if previous and previous["base"]==encode(base):
        if previous["status"]=="QUEUED":
            with db:
                db.execute("UPDATE OR IGNORE tasks SET day=?,priority=?,inputs=? WHERE id=?",
                           (day,priority,encode(inputs),previous["id"]))
            return
        old=json.loads(previous["inputs"])
        if previous["status"]!="QUEUED" and inputs["days"]<old["days"]+5 and inputs["missing"]<=old["missing"]:
            return
    with db:
        cur=db.execute("""INSERT OR IGNORE INTO tasks(issue,engine,kind,priority,day,inputs,base,status)
                        VALUES(?,?,?,?,?,?,?,'QUEUED')""",(issue,eng,kind,priority,day,encode(inputs),encode(base)))
        if cur.rowcount:
            db.execute("UPDATE tasks SET status='SUPERSEDED' WHERE issue=? AND status='QUEUED' AND id<>?",
                       (issue,cur.lastrowid))


def notice(db, key, day, body):
    db.execute("INSERT OR IGNORE INTO notices VALUES(?,?,?,'PENDING',0)",(key,day,body))


def finish(db,task,status,result,day):
    with db:
        db.execute("UPDATE tasks SET status=?,result=? WHERE id=?",(status,encode(result),task))
        if status=="REVIEW":
            notice(db,opt(task),day,f"{opt(task)} 验证通过，等待你在 Codex 复核并批准。详见本机自动优化中心。")


def save_run(db, day, stage, report, now):
    with db:
        db.execute("INSERT OR IGNORE INTO runs VALUES(?,?,?,?,?)",
                   (day,stage,fingerprint(report),encode(report),now.isoformat()))


def latest(db,day,stage):
    row=db.execute("SELECT report FROM runs WHERE day=? AND stage=? ORDER BY rowid DESC LIMIT 1",
                   (day,stage)).fetchone()
    return json.loads(row[0]) if row else {}


def flags(hub, day):
    try:
        d=json.loads((hub/"rsi_reviews"/f"{day}.json").read_text())
        if d.get("date_et")!=day:
            raise ValueError
        return [k for k in ("s_tier","flow_entry_abcd","strategy_lab")
                if not isinstance(d.get(k),dict) or not d[k] or d[k].get("status") in ("UNAVAILABLE","ERROR")]
    except (ValueError,AttributeError,OSError):
        return ["daily_rsi_review"]


def summarize_gaps(gaps):
    return dict(symbol_days=len(gaps["pairs"]),status=dict(Counter(p["status"] for p in gaps["pairs"])),
                recovered=sum(y["valid"] and not x["valid"] for p in gaps["pairs"]
                              for x,y in zip(p["before"],p["after"]) if x["width"]==15),
                excluded=gaps["excluded"],yhs_requests=0)


def plan(db, day, base, report, gaps, issues):
    if report["date_et"]!=day or report["version"]!="lab-v1":
        raise ValueError("wrong_report")
    digest=fingerprint(report["events"])
    with db:
        db.execute("""UPDATE tasks SET status='SUPERSEDED'
                      WHERE status='QUEUED' AND day<=? AND base<>?""",(day,encode(base)))
    summary=dict(base=base,day=day,gaps=summarize_gaps(gaps),issues=issues,
                 warnings=report["warnings"],engines={},evidence=digest)
    for eng,m in report["engines"].items():
        v=m["opened"]["15"]
        n=v["missing"].get("bar_gap",0)
        rows=[e for e in report["events"] if e["engine"]==eng and e["cohort"]=="opened"]
        inputs=dict(engine_version=rows[-1]["version"] if rows else "unknown",
                    cohort=fingerprint(rows),days=m["days"],missing=n,total=m["trades"],valid=v["valid"],paired_days=v["paired_days"],
                    training_start=min((r["day"] for r in rows),default=day),
                    matched=v["matched"],excess_bp=v["excess_bp"],ci95=v["ci95"],
                    stress=m["costs"]["stress"],forward_days=m["forward_days"])
        blocked=any(k.startswith(eng+" ") for k in report["warnings"])
        summary["engines"][eng]=dict(inputs,blocked=blocked)
        with db:
            db.execute("""UPDATE tasks SET status='SUPERSEDED' WHERE engine=? AND day<=?
                          AND status='QUEUED' AND (kind='repair' AND ?=0 OR kind='strategy' AND ?>0)""",
                       (eng,day,n,n))
        if blocked:
            continue
        if n:
            enqueue(db,day,eng,"repair",1000+min(999,n),dict(inputs,diagnostics=summary["gaps"]["status"]),base)
        if eng != "pulse_t3" and v["paired_days"]>=5 and m["days"]>=5 and not issues and not n:
            enqueue(db,day,eng,"strategy",min(999,v["paired_days"]),inputs,base)
    return summary


def develop(db, now, base, day, summary, state):
    pause=state/"optimization"/"PAUSE"
    if pause.exists():
        return "已暂停"
    if not worker.clean() or worker.baseline()!=base or summary.get("base")!=base:
        return "版本未冻结或工作区有改动"
    weekend=now.weekday()>=5
    queued=db.execute("""SELECT * FROM tasks WHERE status='QUEUED' AND base=?
                         ORDER BY priority DESC,id""",(encode(base),)).fetchall()
    for task in queued:
        engine=task["engine"]
        m=summary["engines"].get(engine,{})
        if not m or m["blocked"] or any(m[k]!=v for k,v in json.loads(task["inputs"]).items() if k in m):
            continue
        if task["kind"]=="repair" and json.loads(task["inputs"]).get("diagnostics")!=summary.get("gaps",{}).get("status"):
            continue
        if task["kind"]=="strategy" and (summary["issues"] or engine=="pulse_t3"):
            continue
        b=budget(db,now)
        if (b["weekend"]>=1 if weekend else b["weekday"]>=2):
            return "本时段预算已用完"
        cli,env=worker.preflight()
        if pause.exists():
            return "已暂停"
        num=task["id"]
        if not reserve(db,num,now):
            return "任务已领取"
        try:
            args=dict(kind=task["kind"],engine=engine,inputs=json.loads(task["inputs"]),weekend=weekend)
            if weekend:
                args["weekly"]=dict(engines=summary["engines"],gaps=summary["gaps"],
                                    evidence=summary["evidence"])
            if pause.exists():
                raise RuntimeError("paused")
            output=worker.invoke(args,cli,env,pause=pause)
            result=worker.validate(task["kind"],output)
            if worker.baseline()!=base or not worker.clean():
                raise ValueError("source_changed")
            status=result.pop("status")
            if status=="FORWARD":
                frozen=datetime.now(ET).date().isoformat()
                params=dict(rule=result["rule"],training_start=args["inputs"]["training_start"],
                            engine_version=args["inputs"]["engine_version"],
                            hypothesis_id=fingerprint(result["reason"]),metric="paired_daily_net_lower95_gt_zero",
                            cost="lab_standard_plus_10_per_leg",stop="fixed_endpoint_or_invalid_evidence",
                            sleeve=SLEEVE,reserve=RESERVE,control="same_day_count_qty_risk10",
                            evaluator="ADR-034",source=base["source"],horizon=HORIZON)
                with db:
                    db.execute("INSERT INTO trials VALUES(?,?,?,?,?)",(opt(num),engine,frozen,encode(params),num))
                    db.execute("UPDATE tasks SET result=? WHERE id=?",(encode(result),num))
                # Historical exploration only. Registration precedes inspection.
                events,_=lab.load_books(state,now,[])
                check=worker.predicate(result["rule"])
                history=[e for e in events if e["engine"]==engine]
                from optimization_eval import entry_inputs
                result["exploration"]=dict(total=len(history),kept=sum(check(entry_inputs(e)) for e in history))
                if params["engine_version"]=="unknown":
                    status="INSUFFICIENT"
                    result["reason"]+=" · 基线交易缺少引擎版本，仅作历史探索。"
                result["frozen"]=frozen
                result["end"]=dates_after(frozen)[-1]
            finish(db,num,status,result,day)
        except Exception as exc:
            code=str(exc) if re.fullmatch("[a-z_]{2,45}",str(exc)) else type(exc).__name__
            if code in ("unsafe_source","forbidden_reference","sensitive_or_oversize","source_changed","sandbox_probe_failed"):
                (state/"optimization"/"PAUSE").touch()
                with db:
                    notice(db,"isolation-"+opt(num),day,opt(num)+" 触发安全检查，自动研究已暂停。")
            finish(db,num,"BLOCKED",dict(reason=code+" · 任务未完成，保留调用记录，等待复核"),day)
        return opt(num)
    return "无新增合格任务"


def day_rows(state,engine,day,events,raw,cutoff):
    """Check the ledger directly so omissions and unsettled positions cannot count as zero."""
    spec=lab.gate.LEDGER_SPECS[engine]
    path=state/Path(spec["db_path"]).name
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True)) as source:
        scope=" AND ledger='MAIN'" if engine=="flow" else ""
        ids={engine+":"+str(row[0]) for row in source.execute(
            "SELECT "+spec["id_col"]+" FROM positions WHERE session_date_et=?"+scope,(day,))}
    selected=[e for e in events if e["engine"]==engine and e["day"]==day]
    if ids!={e["key"] for e in selected}:
        raise ValueError("unsettled_or_incomplete")
    if not selected:
        # The absence of ledger rows alone never proves a zero-trade session.
        start,end=session_bounds(day)
        buckets=set()
        with closing(lab.ResearchIndexReader(state/"research")) as reader:
            if reader.has_archive_gap_in_window(dataset="decision", session_date_et=day,
                    ticker="MULTI" if engine=="flow" else None,
                    start_utc=start,end_utc=end,cutoff_utc=cutoff) is not False:
                raise ValueError("decision_gap")
            audit_engine = "flow_monitor" if engine=="flow" else engine
            evidence=reader.conn.execute("""SELECT decided_at_utc,status,payload_json FROM decision_audit
                WHERE engine=? AND session_date_et=?""",(audit_engine,day))
            for stamp,status,payload in evidence:
                t=lab.parse_ts_strict(stamp)
                if not t or not start<=t<end or t>cutoff:
                    continue
                if engine=="flow":
                    if status!="FLOW_SCAN":
                        continue
                    scan=json.loads(payload)
                    if (not isinstance(scan,dict) or type(scan.get("opened_main")) is not int
                            or scan["opened_main"]!=0):
                        raise ValueError("unverified_zero")
                elif status not in ("NO_TRADE","SCAN_5M","T3_ENTRY_CHECK"):
                    continue
                buckets.add(int(t.timestamp())//300)
        if len(buckets)!=int((end-start).total_seconds())//300:
            raise ValueError("no_session_evidence")
    return sorted((observation(e,raw[e["key"]],cutoff) for e in selected),key=lambda r:r["id"])


def forward(db, folder, state, now, base, events, raw, summary):
    day=now.date().isoformat()
    jobs=db.execute("""SELECT trials.*,tasks.base,tasks.result FROM trials JOIN tasks ON tasks.id=trials.task
                       WHERE tasks.status='FORWARD'""").fetchall()
    for job in jobs:
        num,eng=job["task"],job["engine"]
        result=json.loads(job["result"])
        params=json.loads(job["params"])
        schedule=dates_after(job["frozen"])
        if day<=job["frozen"]:
            continue
        if params["source"]!=base["source"] or json.loads(job["base"])!=base or not worker.clean():
            finish(db,num,"STALE",dict(result,reason="版本变化，冻结实验停止"),day)
            continue
        sealed={}
        for row in db.execute("SELECT * FROM sessions WHERE task=? ORDER BY day",(num,)):
            body=json.loads(row["body"])
            if "error" not in body and fingerprint(body)==row["digest"]:
                sealed[row["day"]]=body
        failure="missing_or_invalid_session"
        if day in schedule and day not in sealed:
            try:
                if summary["engines"][eng]["blocked"]:
                    raise ValueError("ledger")
                prior = schedule[:schedule.index(day)]
                if any(d not in sealed for d in prior):
                    raise ValueError("missing_prior_equity")
                previous = sealed[prior[-1]] if prior else None
                rows=day_rows(state,eng,day,events,raw,now)
                if any(r["source_version"]!=params["engine_version"] for r in rows):
                    raise ValueError("version")
                body=dict(rows=rows,base=project(rows,"minute >= 0","control",params,eng,
                              equity=previous["base"]["ending_equity"] if previous else SLEEVE),
                          candidate=project(rows,params["rule"],opt(num),params,eng,
                              equity=previous["candidate"]["ending_equity"] if previous else SLEEVE))
            except (ValueError,KeyError,TypeError,sqlite3.Error,OverflowError) as exc:
                failure = str(exc) if re.fullmatch("[a-z_]{2,45}",str(exc)) else type(exc).__name__
                body=dict(error=failure)
            with db:
                inserted=db.execute("INSERT OR IGNORE INTO sessions VALUES(?,?,?,?)",(num,day,encode(body),fingerprint(body)))
            if inserted.rowcount and "error" not in body:
                sealed[day]=body
        result.update(observed=len(sealed),elapsed=sum(x<=day for x in schedule),
                      kept=sum(len(v["candidate"]["trades"]) for v in sealed.values()),
                      original=sum(len(v["rows"]) for v in sealed.values()),
                      candidate_days=sum(bool(v["candidate"]["trades"]) for v in sealed.values()))
        missing = next((d for d in schedule if d<=day and d not in sealed), None)
        if missing:
            # A missing immutable day cannot be replaced with a fresh starting balance.
            finish(db,num,"INSUFFICIENT",dict(result,reason=f"{missing} 无有效封存证据，停止结转 ({failure})"),day)
            continue
        if day<schedule[-1]:
            finish(db,num,"FORWARD",result,day)
            continue
        proof={d:v["rows"] for d,v in sealed.items()}
        if len(proof)==HORIZON:
            try:
                for d in schedule:
                    if day_rows(state,eng,d,events,raw,now)!=proof[d]:
                        raise ValueError("drift")
            except (TypeError,ValueError,KeyError,sqlite3.Error):
                finish(db,num,"INSUFFICIENT",dict(result,reason="原始证据与封存记录不符"),day)
                continue
        try:
            evaluation=evaluate(eng,opt(num),params,job["frozen"],proof,folder/"loop.sqlite3")
        except (ValueError,TypeError,KeyError,ArithmeticError):
            evaluation=dict(status="INSUFFICIENT",reason="评估输入不完整")
        finish(db,num,evaluation.pop("status"),dict(result,evaluation=evaluation,proof=fingerprint(proof)),day)


def approval_key(db,row):
    proof=[list(r) for r in db.execute("SELECT day,digest FROM sessions WHERE task=? ORDER BY day",(row["id"],))]
    trial=[list(r) for r in db.execute("SELECT * FROM trials WHERE task=?",(row["id"],))]
    return fingerprint([row["id"],row["base"],row["engine"],row["kind"],row["inputs"],
                        row["result"],proof,trial,"local-shadow"])


def _has_unclosed_or_unverified_positions(conn, *, allow_f1_expired=False):
    if not allow_f1_expired:
        return conn.execute(
            "SELECT 1 FROM positions WHERE status IS NULL OR status!='CLOSED' LIMIT 1"
        ).fetchone() is not None
    cols = {r[1] for r in conn.execute("PRAGMA table_info(positions)").fetchall()}
    if not {"ledger", "status", "closed_at", "exit_reason"}.issubset(cols):
        return conn.execute(
            "SELECT 1 FROM positions WHERE status IS NULL OR status!='CLOSED' LIMIT 1"
        ).fetchone() is not None
    rows = conn.execute(
        "SELECT ledger, status, closed_at, exit_reason FROM positions "
        "WHERE status IS NULL OR status!='CLOSED'"
    ).fetchall()
    for ledger, status, closed_at, exit_reason in rows:
        if (
            ledger != "F1_SHADOW"
            or status != "EXPIRED_NO_QUOTE"
            or not closed_at
            or parse_ts_tz(str(closed_at)) is None
            or not bool(str(exit_reason or "").strip())
        ):
            return True
    return False


def check_release_window(state, now):
    start = now.astimezone(ET)
    if is_nyse_trading_day(start.date()) and start<session_bounds(str(start.date()))[1]+timedelta(minutes=20):
        raise ValueError("outside_release_window")
    for name, spec in lab.gate.LEDGER_SPECS.items():
        path=state/Path(spec["db_path"]).name
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True)) as conn:
            if _has_unclosed_or_unverified_positions(conn, allow_f1_expired=(name == "flow")):
                raise ValueError("open_or_unverified_position")


def verify_strategy(db,folder,row,result,now):
    task=row["id"]
    trial=db.execute("SELECT * FROM trials WHERE task=?",(task,)).fetchone()
    if not trial or trial["version"]!=opt(task) or trial["engine"]!=row["engine"]:
        raise ValueError("unregistered")
    params=json.loads(trial["params"])
    if params["rule"]!=result["rule"] or params["source"]!=json.loads(row["base"])["source"]:
        raise ValueError("variant_changed")
    proof={d:json.loads(body)["rows"] for d,body in db.execute(
        "SELECT day,body FROM sessions WHERE task=?",(task,))}
    if fingerprint(proof)!=result["proof"] or len(proof)!=HORIZON:
        raise ValueError("evidence_changed")
    warnings=[]
    events,raw=lab.load_books(folder.parent,now,warnings)
    eng=row["engine"]
    if any(w.startswith(eng+" ") for w in warnings) or any(
            day_rows(folder.parent,eng,d,events,raw,now)!=rows for d,rows in proof.items()):
        raise ValueError("ledger_changed")
    checks=evaluate(eng,opt(task),params,trial["frozen"],proof,folder/"loop.sqlite3")
    if checks.pop("status")!="REVIEW" or encode(checks)!=encode(result["evaluation"]):
        raise ValueError("expired_evaluation")


def decide(db,folder,task,action,token,base,now):
    """Record explicit operator decisions, never execute repository or service mutations."""
    if not re.fullmatch("OPT-[0-9]{4,}",task):
        raise ValueError("bad_id")
    num=int(task[4:])
    row=db.execute("SELECT * FROM tasks WHERE id=?",(num,)).fetchone()
    if task!=opt(num) or not row or token!=approval_key(db,row):
        raise ValueError("evidence_changed")
    expected,status={"approve":("REVIEW","APPROVED"),"reject":("REVIEW","REJECTED"),
                     "deployed":("APPROVED","DEPLOYED"),"rollback":("DEPLOYED","ROLLED_BACK"),
                     "retire":("APPROVED","RETIRED")}[action]
    if row["status"]!=expected:
        raise ValueError("wrong_state")
    old=json.loads(row["base"])
    result=json.loads(row["result"])
    if action=="retire":
        approval=db.execute("SELECT token FROM decisions WHERE task=? AND action='approve'",(num,)).fetchone()
        if not approval or approval[0]!=token:
            raise ValueError("approval_changed")
    elif action!="reject":
        if not worker.clean() or (action=="approve" and base!=old):
            raise ValueError("baseline_changed")
        if action=="rollback" and base["source"]!=old["source"]:
            raise ValueError("restore_previous_version_first")
        if action in ("deployed","rollback"):
            check_release_window(folder.parent,now)
            approval=db.execute("SELECT token FROM decisions WHERE task=? AND action='approve'",(num,)).fetchone()
            if not approval or approval[0]!=token:
                raise ValueError("approval_changed")
        if action=="deployed":
            if row["kind"]=="strategy":
                verify_strategy(db,folder,row,result,now)
            if base["commit"]==old["commit"] or base["source"]==old["source"]:
                raise ValueError("no_release")
            if row["kind"]=="repair" and base["source"]!=result["release_source"]:
                raise ValueError("wrong_release")
            if row["kind"]=="strategy":
                import subprocess
                msg=subprocess.check_output(["git","log","-1","--format=%B"],cwd=ROOT,text=True)
                if task+" "+token not in msg:
                    raise ValueError("missing_approval_in_release")
        if any(fingerprint(json.loads(r["body"]))!=r["digest"] for r in db.execute(
            "SELECT * FROM sessions WHERE task=?",(num,))):
            raise ValueError("evidence_changed")
        if action=="approve":
            if row["kind"]=="repair":
                verified=worker.validate("repair",result["patch"])
                if verified["diff"]!=result["diff"] or verified["release_source"]!=result["release_source"]:
                    raise ValueError("patch_changed")
            else:
                verify_strategy(db,folder,row,result,now)
            _atomic_write_text(folder/task/"review.json",encode(dict(
                task=task,token=token,approved_base=old,change=result,
                rollback="暂停任务，保留账本与退出监控。核准后恢复基线源版本并复测。")))
    with db:
        db.execute("INSERT INTO decisions VALUES(?,?,?,?,?)",(num,action,token,now.isoformat(),encode(base)))
        db.execute("UPDATE tasks SET status=? WHERE id=?",(status,num))


def display(db,folder,now):
    tasks=[]
    latest_run=db.execute("SELECT report,stamp FROM runs WHERE stage='review' ORDER BY day DESC,rowid DESC LIMIT 1").fetchone()
    for row in db.execute("SELECT * FROM tasks WHERE status!='SUPERSEDED' ORDER BY priority DESC,id DESC"):
        r=json.loads(row["result"])
        item={k:row[k] for k in ("kind","engine","day","priority","status")}
        item.update(id=opt(row["id"]),base=json.loads(row["base"])["commit"],inputs=json.loads(row["inputs"]))
        for k in ("diff","test","reason","rule","observed","elapsed","kept","original","end","frozen",
                  "candidate_days","exploration","evaluation","pre_seconds","post_seconds"):
            if k in r:
                item[k]=r[k]
        if row["status"] in ("REVIEW","APPROVED","DEPLOYED"):
            item["token"]=approval_key(db,row)
        tasks.append(item)
    return dict(version=1,asof=now.isoformat(),budget=budget(db,now),tasks=tasks,
                next_check=next_check(now),
                installed=(Path.home()/"Library/LaunchAgents/com.mytradingstrategy.optimization.plist").is_file(),
                latest_session=recent(now),
                paused=(folder/"PAUSE").exists(),report=json.loads(latest_run["report"]) if latest_run else {},
                report_at=latest_run["stamp"] if latest_run else None,
                notices=dict(db.execute("SELECT status,count(*) FROM notices GROUP BY status")))


def weekly(db,now):
    b=budget(db,now)
    rows=db.execute("""SELECT id,engine,status FROM tasks LEFT JOIN launches ON id=task
        WHERE status!='SUPERSEDED' AND (week=? OR status IN ('FORWARD','REVIEW','APPROVED') OR day>=?) ORDER BY id""",
        (b["week"],b["week"])).fetchall()
    labels=dict(REVIEW="待批准",APPROVED="已批准",REJECTED="淘汰",FORWARD="验证中",BLOCKED="阻断",
                INSUFFICIENT="证据不足",QUEUED="等待",DEFERRED="暂缓",STALE="版本变化",RETIRED="已作废")
    lines=[f"本周 Codex 任务 {b['weekday']+b['weekend']}/3 · 工作日 {b['weekday']}/2 · 周末 {b['weekend']}/1"]
    for r in rows:
        line=f"{opt(r['id'])} · {LABELS[r['engine']]} · {labels.get(r['status'],r['status'])}"
        result=json.loads(db.execute("SELECT result FROM tasks WHERE id=?",(r["id"],)).fetchone()[0])
        if r["status"]=="FORWARD":
            line+=f" · 已封存 {result.get('observed',0)}/90 日"
        elif r["status"] in ("REJECTED","INSUFFICIENT"):
            checks=result.get("evaluation",{})
            line+=" · "+(checks.get("reason") or " ".join(k[:2] for k,v in checks.get("gates",{}).items() if not v)
                         or "证据或相对改善不足")
        lines.append(line)
    if not rows:
        lines.append("本周暂无新增合格任务，继续收集证据。")
    with db:
        notice(db,"weekly-"+b["week"],now.date().isoformat(),"\n".join(lines)[:820])


def send_pending(db,state,now):
    pause=state/"optimization"/"PAUSE"
    if pause.exists():
        return
    for r in db.execute("SELECT * FROM notices WHERE status='PENDING' AND retry<=? ORDER BY rowid LIMIT 5",
                        (now.timestamp(),)).fetchall():
        if r["key"].startswith("OPT-"):
            task=db.execute("SELECT status FROM tasks WHERE id=?",(int(r["key"][4:]),)).fetchone()
            if not task or task[0]!="REVIEW":
                with db:
                    db.execute("UPDATE notices SET status='OBSOLETE' WHERE key=?",(r["key"],))
                continue
        event=dict(event_type="report",session_date_et=r["day"],signal_id="optimization-"+r["key"],
                   embed_username="策略研究",embed_title="策略研究周报" if r["key"].startswith("weekly") else "策略研究提醒",
                   embed_fields=[dict(name=r["day"]+" ET",value=r["body"],inline=False)],
                   embed_footer="本地研究 · 仅在 Codex 对话中审批")
        try:
            if pause.exists():
                return
            reply=discord_notifier.deliver_strict(event,channel="report",db_path=str(state/"discord_events.sqlite3"))
        except Exception:
            return
        status=reply["status"]
        if status=="rate_limited":
            try:
                retry=max(60,float(reply["retry_after_raw"]))
            except (ValueError,TypeError,KeyError):
                retry=900
            with db:
                db.execute("UPDATE notices SET retry=? WHERE status='PENDING'",(time.time()+retry,))
            return
        with db:
            db.execute("UPDATE notices SET status=? WHERE key=?",(status,r["key"]))


def next_check(now):
    for offset in range(8):
        d=now.date()+timedelta(days=offset)
        slots=[]
        if d.weekday()==5:
            slots=[(10,0)]
        elif is_nyse_trading_day(d):
            slots=[(session_bounds(str(d))[1].hour,25),(20,30),(21,30)]
        for h,m in slots:
            when=datetime.combine(d,datetime.min.time(),ET).replace(hour=h,minute=m)
            if when>now:
                return when.isoformat()


def recent(now):
    d=now.date()
    while not is_nyse_trading_day(d) or now<session_bounds(str(d))[1]+timedelta(minutes=20):
        d-=timedelta(days=1)
    return str(d)


def cycle(db, state, hub, folder, now, args):
    if args.scheduled and (folder/"PAUSE").exists():
        return "已暂停"
    day=args.date or recent(now)
    if day>recent(now) or date.fromisoformat(day).isoformat()!=day:
        raise ValueError("unfinished_session")
    session_bounds(day)
    base=worker.baseline()
    today=now.date().isoformat()
    minute=now.hour*60+now.minute
    weekend=now.weekday()>=5
    current=today==day
    scheduled=args.scheduled
    if scheduled and weekend and (now.weekday()!=5 or minute<600):
        return "outside_schedule"
    catchup=scheduled and not current and not weekend
    if catchup and latest(db,day,"review"):
        return "outside_schedule"
    if scheduled:
        with db:
            db.execute("UPDATE tasks SET status='STALE' WHERE status='REVIEW' AND base<>?",(encode(base),))
            db.execute("UPDATE tasks SET status='BLOCKED',result=? WHERE status='RUNNING'",
                       (encode(dict(reason="上次进程中断，名额已保留")),))
    cutoff=min(now,datetime.combine(date.fromisoformat(day),datetime.max.time(),ET)).astimezone(UTC)
    warnings=[]
    events,raw=lab.load_books(state,cutoff,warnings)
    gaps=latest(db,day,"repair")
    deferred=any(p["status"] in ("minute_limit","daily_or_cooldown","HTTP_429","paused")
                 for p in gaps.get("pairs",[]))
    if not gaps or not scheduled or (args.free_data and current and (not gaps.get("enabled") or deferred)):
        feed=data.FreeFeed(db,now,pause=folder/"PAUSE",wait_for_slot=True) if args.free_data and current else None
        prior=gaps
        gaps=data.coverage(state,events,now,feed)
        if scheduled and prior:
            saved={(p["ticker"],p["day"]):p for p in prior["pairs"]}
            for pair in gaps["pairs"]:
                old=saved.get((pair["ticker"],pair["day"]))
                if old and [w["key"] for w in old["before"]]==[w["key"] for w in pair["before"]]:
                    pair["before"]=old["before"]
                saved[pair["ticker"],pair["day"]]=pair
            gaps["pairs"]=list(saved.values())
        gaps["enabled"]=bool(feed)
        save_run(db,day,"repair" if scheduled else "preview",gaps,now)
        if scheduled and (folder/"PAUSE").exists():
            return "已暂停"
        if feed and feed.block=="day_changed":
            return "outside_schedule"
    if scheduled and (warnings or gaps["excluded"].get("invalid_source") or any(
            p["status"] in ("HTTP_401","HTTP_403","credentials_missing") for p in gaps["pairs"])):
        with db:
            notice(db,"fault-"+day,day,"数据源或账本证据异常，相关研究已限制。请检查自动优化中心。")
    if scheduled and current and minute<1230:
        return "coverage"
    report=lab.build(state,day,now=now)
    issues=flags(hub,day)
    if scheduled and (current or catchup or issues):
        if issues:
            import s_tier_review, flow_entry_review
            issues=[]
            for name,build in (("s_tier",lambda:s_tier_review.run(state,hub,day)),
                               ("flow_entry_abcd",lambda:flow_entry_review.write_report(
                                   flow_entry_review.build_report(state,day,now=now),hub))):
                try:
                    build()
                except Exception:
                    issues.append(name)
        lab.run(state,hub,day,report=report)
    if scheduled:
        for name in ("s_tier","flow_entry_abcd","strategy_lab"):
            try:
                sub=json.loads((hub/"rsi_reviews"/name/(day+".json")).read_text())
                if sub.get("date_et")!=day or sub.get("status") in ("ERROR","UNAVAILABLE"):
                    raise ValueError
            except (OSError,ValueError,AttributeError):
                if name not in issues:
                    issues.append(name)
    if worker.baseline()!=base:
        raise ValueError("source_changed")
    if not scheduled and db.execute("SELECT 1 FROM runs WHERE stage='review' AND day>?",(day,)).fetchone():
        save_run(db,day,"historical",dict(base=base,evidence=fingerprint(report["events"])),now)
        return "historical"
    summary=plan(db,day,base,report,gaps,issues)
    save_run(db,day,"review",summary,now)
    if not scheduled:
        return "offline"
    if catchup:
        return "仅重建上个收盘日报"
    if current:
        forward(db,folder,state,now,base,events,raw,summary)
    outcome="本地检查完成"
    already=db.execute("SELECT 1 FROM launches WHERE substr(stamp,1,10)=?",(today,)).fetchone()
    if args.develop and not already and not (folder/"PAUSE").exists():
        try:
            outcome=develop(db,now,base,day,summary,state)
        except Exception as exc:
            outcome="预检阻断 · "+(str(exc) if re.fullmatch("[a-z_]{2,45}",str(exc)) else type(exc).__name__)
    if weekend:
        weekly(db,now)
    return outcome


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date")
    p.add_argument("--scheduled",action="store_true")
    p.add_argument("--free-data",action="store_true")
    p.add_argument("--develop",action="store_true")
    p.add_argument("--send",action="store_true")
    p.add_argument("--control",choices=("pause","resume","approve","reject","deployed","rollback","retire","status"))
    p.add_argument("--task")
    p.add_argument("--token")
    args=p.parse_args(argv)
    if (args.free_data or args.develop or args.send) and not args.scheduled:
        p.error("side effects require --scheduled")
    if args.scheduled and (args.date or args.control):
        p.error("scheduled operation only for current session")
    now=datetime.now(ET)
    state=ROOT/"state"
    folder=state/"optimization"
    folder.mkdir(mode=0o700,exist_ok=True,parents=True)
    os.umask(0o077)
    pause=folder/"PAUSE"
    if args.control=="pause":
        pause.touch()
    with (folder/"loop.lock").open("a") as lock,closing(connect(folder)) as db:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            if args.control!="pause":
                raise
            # The active writer sees PAUSE during throttling and owns view.json.
            print(encode(dict(outcome="pause",paused=True)))
            return 0
        outcome=args.control
        if args.control=="resume":
            pause.unlink(missing_ok=True)
        elif args.control in ("approve","reject","deployed","rollback","retire"):
            decide(db,folder,args.task or "",args.control,args.token,worker.baseline(),now)
        elif not args.control and (not pause.exists() or not args.scheduled):
            try:
                outcome=cycle(db,state,ROOT/"knowledge_hub",folder,now,args)
            except Exception as exc:
                with db:
                    if args.scheduled:
                        notice(db,"fault-"+str(now.date()),str(now.date()),"研究任务异常 · "+type(exc).__name__)
                outcome="failed:"+type(exc).__name__
            if args.send and not pause.exists():
                send_pending(db,state,now)
        view=display(db,folder,datetime.now(ET))
        view["outcome"]=outcome
        if args.scheduled and outcome not in ("outside_schedule",None):
            save_run(db,str(now.date()),"scheduler",dict(outcome=outcome,asof=now.isoformat()),now)
        _atomic_write_text(folder/"view.json",encode(view))
        print(encode(dict(day=view["report"].get("day"),tasks=len(view["tasks"]),outcome=outcome,
                          budget=view["budget"],paused=view["paused"])))
        return int(str(outcome).startswith("failed:"))


if __name__=="__main__":
    raise SystemExit(main())
