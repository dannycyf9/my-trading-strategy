"""All data synthetic. No provider, model, webhook or launchd calls."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request

import bar_history as bars
import manage_schedule
import optimization_data as data
import optimization_eval as ev
import optimization_loop as loop
import optimization_worker as worker
import strategy_trials as trials

DAY = "2026-12-18"
NOW = datetime.fromisoformat(DAY+"T20:30:00-05:00").astimezone(loop.ET)
BASE = {"commit":"abc","source":"123"}
ENGINE = "spx_vertical"


def proposal(**kwargs):
    return {**dict.fromkeys(worker.FIELDS,""), "summary":"模拟验证", **kwargs}


class Research(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.db = loop.connect(self.folder)
        self.addCleanup(self.db.close)

    def enqueue(self,engine=ENGINE,kind="repair"):
        loop.enqueue(self.db,DAY,engine,kind,1,dict(days=5,missing=1),BASE)
        return self.db.execute("SELECT max(id) FROM tasks").fetchone()[0]

    def test_cap_under_race_and_unknown_launch(self):
        tasks = [self.enqueue(e) for e in loop.LABELS]
        def reserve(task):
            with closing(loop.connect(self.folder)) as db:
                return loop.reserve(db,task,NOW)
        with ThreadPoolExecutor(max_workers=4) as executor:
            self.assertEqual(sum(executor.map(reserve,tasks)),2)
        self.assertEqual(loop.budget(self.db,NOW)["weekday"],2)
        weekend = NOW+timedelta(days=1)
        self.assertEqual(sum(loop.reserve(self.db,t,weekend) for t in tasks),1)
        self.assertEqual(loop.budget(self.db,NOW+timedelta(days=3))["weekday"],0)
        self.assertEqual(sum(loop.reserve(self.db,t,NOW+timedelta(days=3)) for t in tasks),1)

    def test_notices(self):
        loop.weekly(self.db,NOW)
        loop.weekly(self.db,NOW)
        with patch.object(loop.discord_notifier,"deliver_strict",return_value={"status":"uncertain"}) as f:
            loop.send_pending(self.db,self.folder,NOW)
            loop.send_pending(self.db,self.folder,NOW)
            self.assertEqual(f.call_count,1)
            self.assertEqual(f.call_args.kwargs["channel"],"report")
        self.assertEqual(self.db.execute("SELECT status FROM notices").fetchone()[0],"uncertain")

    def test_unconfigured_and_limited(self):
        loop.weekly(self.db,NOW)
        with patch.object(loop.discord_notifier,"deliver_strict",side_effect=[
                ValueError(),dict(status="rate_limited",retry_after_raw="900")]) as f:
            with patch.object(loop.time,"time",return_value=NOW.timestamp()):
                for i in range(3):
                    loop.send_pending(self.db,self.folder,NOW)
            self.assertEqual(f.call_count,2)
            self.assertEqual(self.db.execute("SELECT retry FROM notices").fetchone()[0],NOW.timestamp()+900)

    def test_schedule(self):
        plist = manage_schedule.build_plist_dict(self.folder,"python3",13,25,service="optimization")
        self.assertIn("--scheduled",plist["ProgramArguments"])
        self.assertIn(dict(Weekday=6,Hour=7,Minute=0),plist["StartCalendarInterval"])
        self.assertEqual(len(plist["StartCalendarInterval"]),21)
        self.assertNotEqual(loop.recent(NOW.replace(hour=16,minute=19)),DAY)
        self.assertEqual(loop.recent(NOW.replace(hour=16,minute=20)),DAY)

    def test_no_stale_or_duplicate_tasks(self):
        n=self.enqueue()
        self.enqueue()
        loop.enqueue(self.db,"2026-12-17",ENGINE,"repair",1,dict(days=6,missing=7),BASE)
        self.assertEqual(len(loop.display(self.db,self.folder,NOW)["tasks"]),1)
        loop.finish(self.db,n,"REVIEW",{"reason":"test"},DAY)
        token=loop.approval_key(self.db,self.db.execute("SELECT * FROM tasks").fetchone())
        def action(key,act="reject"):
            loop.decide(self.db,self.folder,"OPT-0001",act,key,BASE,NOW)
        with self.assertRaises(ValueError):
            action("stale")
        action(token)
        with self.assertRaises(ValueError):
            action(token)
        self.assertEqual(self.db.execute("SELECT status FROM tasks").fetchone()[0],"REJECTED")

    def test_bad_or_unavailable_worker_no_charge(self):
        self.enqueue()
        with patch.object(worker,"baseline",return_value=BASE), patch.object(worker,"clean",return_value=True), \
                patch.object(worker,"preflight",side_effect=RuntimeError),patch.object(worker,"invoke") as f:
            with self.assertRaises(RuntimeError):
                loop.develop(self.db,NOW,BASE,DAY,dict(base=BASE,engines={ENGINE:dict(blocked=False)}),self.folder)
            f.assert_not_called()
            self.assertEqual(loop.budget(self.db,NOW)["weekday"],0)

    def test_free_only(self):
        calls=[]
        def fake(req,timeout):
            calls.append(req.full_url)
            return BytesIO(b'{}')
        f=data.FreeFeed(self.db,NOW,fake)
        with self.assertRaises(data.Limit):
            f(Request("https://example.invalid/"),1)
        url="https://data.alpaca.markets/v2/stocks/bars?symbols=ABC"
        for i in range(5):
            f(Request(url),1)
        with self.assertRaises(data.Limit):
            f(Request(url),1)
        self.assertEqual(len(calls),5)
        with self.db:
            self.db.executemany("INSERT INTO requests VALUES(?,0,NULL,NULL,NULL,0)",[(DAY,)]*45)
        with self.assertRaisesRegex(data.Limit,"daily"):
            f(Request(url),1)

    def test_scheduled_feed_drains_daily_budget_and_resumes_oldest_first(self):
        now=NOW.replace(hour=16)
        clock=[now.timestamp()]
        calls=[]
        def sleep(seconds):
            self.assertFalse(self.db.in_transaction)
            clock[0]+=seconds
        def page(req,timeout):
            from urllib.parse import parse_qs, urlsplit
            q=parse_qs(urlsplit(req.full_url).query)
            ticker=q["symbols"][0]
            start=datetime.fromisoformat(q["start"][0])
            calls.append((clock[0],ticker))
            ticks=[dict(t=(start+timedelta(minutes=i)).isoformat(),o=3,h=4,l=2,c=3,v=2)
                   for i in range(61)]
            return BytesIO(ev.encode(dict(bars={ticker:ticks},next_page_token=None)).encode())
        events=[]
        for i in range(52):
            day=DAY if i<51 else "2026-12-17"
            ticker="A"+chr(65+i//26)+chr(65+i%26)
            events.append(dict(ticker=ticker,day=day,engine="flow",key=ticker,
                               decision=bars.session_bounds(day)[0].isoformat()))
        args=SimpleNamespace(date=None,scheduled=True,free_data=True,develop=False)
        def run(stamp):
            clock[0]=stamp.timestamp()
            self.assertEqual(loop.cycle(self.db,self.folder,self.folder/"hub",self.folder,stamp,args),"coverage")
            return loop.summarize_gaps(loop.latest(self.db,str(stamp.date()),"repair"))
        with patch.object(worker,"baseline",return_value=BASE), \
                patch.object(loop.lab,"load_books",return_value=(events,{})), \
                patch.object(data,"time",SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0],sleep=sleep)), \
                patch.object(data,"build_opener",return_value=SimpleNamespace(open=page)), \
                patch.object(bars,"get_secret",return_value="dummy"):
            report=run(now)
            self.assertEqual(report["status"],{"checked":50,"daily_or_cooldown":2})
            self.assertEqual(report["recovered"],50)
            self.assertEqual(calls[0][1],events[-1]["ticker"])
            self.assertEqual(calls[-1][0]-calls[0][0],540)
            self.assertTrue(all(calls[i][0]-calls[i-5][0]>=60 for i in range(5,len(calls))))
            self.assertEqual(run(now+timedelta(hours=1)),report)
            self.assertEqual(len(calls),50)
            self.assertEqual(run(now+timedelta(days=3))["recovered"],2)
            self.assertEqual(len({symbol for _,symbol in calls}),52)
            self.assertEqual(len(calls),52)

    def test_page_waits_for_rolling_slot_without_restarting_download(self):
        clock=[NOW.timestamp()]
        calls=[]
        def sleep(seconds):
            clock[0]+=seconds
        def page(req,timeout):
            calls.append((clock[0], "page_token=next" in req.full_url))
            return BytesIO(ev.encode(dict(bars={"ABC":[]},next_page_token="next" if len(calls)==1 else None)).encode())
        with patch.object(data,"time",SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0],sleep=sleep)), \
                patch.object(bars,"get_secret",return_value="dummy"):
            feed=data.FreeFeed(self.db,NOW,page,wait_for_slot=True)
            with self.db:
                self.db.executemany("INSERT INTO requests VALUES(?,?,NULL,NULL,NULL,0)",
                                    [(DAY,clock[0]-age) for age in (59.5,35,20,15)])
            self.assertEqual(bars.alpaca_minutes("ABC",DAY,NOW,opener=feed),[])
        self.assertEqual(calls,[(NOW.timestamp(),False),(NOW.timestamp()+0.5,True)])

    def test_wait_honors_pause_cooldown_day_change_and_deadline(self):
        pause=self.folder/"PAUSE"
        req=Request("https://data.alpaca.markets/v2/stocks/bars?symbols=ABC")
        clock=[NOW.timestamp()]
        def sleep(seconds):
            self.assertLessEqual(seconds,1)
            self.assertFalse(self.db.in_transaction)
            clock[0]+=seconds
            if cause=="paused":
                pause.touch()
            elif cause=="daily_or_cooldown":
                with self.db:
                    self.db.execute("UPDATE requests SET retry=?",(clock[0]+180,))
        with patch.object(data,"time",SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0],sleep=sleep)):
            for cause in ("paused","daily_or_cooldown","day_changed","minute_limit"):
                with self.subTest(cause=cause):
                    pause.unlink(missing_ok=True)
                    clock[0]=(NOW.replace(hour=23,minute=59,second=59) if cause=="day_changed" else NOW).timestamp()
                    feed=data.FreeFeed(self.db,NOW,self.fail,pause=pause,wait_for_slot=True)
                    if cause=="minute_limit":
                        feed.deadline=clock[0]+10
                    with self.db:
                        self.db.execute("DELETE FROM requests")
                        self.db.executemany("INSERT INTO requests VALUES(?,?,NULL,NULL,NULL,0)",[(DAY,clock[0])]*5)
                    with self.assertRaisesRegex(data.Limit,cause):
                        feed(req,1)
                    self.assertEqual(self.db.execute("SELECT count(*) FROM requests").fetchone()[0],5)

    def test_control_pause_signals_busy_writer(self):
        folder=self.folder/"state"/"optimization"
        folder.mkdir(parents=True)
        with (folder/"loop.lock").open("a") as lock,patch.object(loop,"ROOT",self.folder),patch("builtins.print"):
            loop.fcntl.flock(lock,loop.fcntl.LOCK_EX)
            self.assertEqual(loop.main(["--control","pause"]),0)
            self.assertTrue((folder/"PAUSE").exists())
            self.assertFalse((folder/"view.json").exists())

    def test_persistent_cooldown(self):
        def deny(req,timeout):
            raise HTTPError(req.full_url,429,"busy",{"Retry-After":"200"},BytesIO())
        req=Request("https://data.alpaca.markets/v2/stocks/bars?symbols=ABC")
        with self.assertRaises(HTTPError):
            data.FreeFeed(self.db,NOW,deny)(req,1)
        with self.assertRaises(data.Limit):
            data.FreeFeed(self.db,NOW,deny)(req,1)

    def test_scheduled_429_defers_then_resumes_unattempted_symbol(self):
        now=NOW.replace(hour=16)
        calls=[]
        def page(req,timeout):
            calls.append(req.full_url)
            if len(calls)==1:
                raise HTTPError(req.full_url,429,"busy",{"Retry-After":"200"},BytesIO())
            return BytesIO(b'{"bars":{"BBB":[]},"next_page_token":null}')
        args=SimpleNamespace(date=None,scheduled=True,free_data=True,develop=False)
        events=[dict(ticker=t,day=DAY,engine="flow",key=t,decision=bars.session_bounds(DAY)[0].isoformat())
                for t in ("AAA","BBB")]
        with patch.object(worker,"baseline",return_value=BASE), \
                patch.object(loop.lab,"load_books",return_value=(events,{})), \
                patch.object(data,"build_opener",return_value=SimpleNamespace(open=page)), \
                patch.object(bars,"get_secret",return_value="dummy"):
            for elapsed,expected in [(0,1),(199,1),(201,2)]:
                stamp=now+timedelta(seconds=elapsed)
                with patch.object(data.time,"time",return_value=stamp.timestamp()):
                    loop.cycle(self.db,self.folder,self.folder/"hub",self.folder,stamp,args)
                self.assertEqual(len(calls),expected)
            self.assertIn("symbols=BBB",calls[-1])
            self.assertEqual(loop.summarize_gaps(loop.latest(self.db,DAY,"repair"))["recovered"],0)

    def test_repair_and_no_lookahead(self):
        start=bars.session_bounds(DAY)[0]
        def fake(req,timeout):
            ticks=[dict(t=(start+timedelta(minutes=i)).isoformat(),o=3,h=4,l=2,c=3,v=2)
                   for i in range(20)]
            return BytesIO(ev.encode(dict(bars=dict(ABC=ticks),next_page_token=None)).encode())
        events=[dict(ticker=t,day=DAY,engine="flow",key=t,decision=start.isoformat()) for t in ("SPX","ABC")]
        feed=data.FreeFeed(self.db,NOW,fake)
        with patch.object(bars,"get_secret",return_value="dummy"):
            gaps=data.coverage(self.folder,events,NOW,feed)
            data.coverage(self.folder,events,NOW,feed)
        self.assertEqual(loop.summarize_gaps(gaps)["recovered"],1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM requests").fetchone()[0],1)
        self.assertEqual(data.coverage(self.folder,events,start)["excluded"]["not_mature"],8)
        self.assertFalse(bars.history_path(self.folder,"SPX",DAY).exists())

    def test_rules(self):
        for source in ("__import__('os')","minute.real > 0","pnl > 0","sign == True"):
            with self.assertRaises(ValueError):
                ev.predicate(source)
        cases="[[600,1,1,true],[800,-1,1,false]]"
        r=worker.validate("strategy",proposal(rule="minute < 720",cases=cases))
        self.assertEqual(r["status"],"FORWARD")
        with self.assertRaises(ValueError):
            worker.validate("strategy",proposal(rule="minute > 720",cases=cases))
        with self.assertRaises(ValueError):
            worker.validate("repair",proposal(target="strategy_eval_gate.py"))
        for script in ["import sys;sys.exit(0)","print('OK')","raise SystemExit(0)"]:
            with self.assertRaises(ValueError):
                worker.guard_delta("",script)

    @unittest.skipUnless(sys.platform=="darwin","kernel sandbox requires macOS")
    def test_clean_copy_real_reproduction(self):
        try:
            worker.probe(self.folder)
        except RuntimeError:
            self.skipTest("already sandboxed")
        before='        t = b.get("time")'
        change=proposal(target="bar_history.py",before=before,
                        after="        if not isinstance(b,dict): continue\n"+before,
                        test="""import bar_history
from datetime import datetime
try:
    result=bar_history.clean_minutes([None], '2026-12-18',datetime.now().astimezone())
except AttributeError:
    result=None
assert result==[]
""")
        original=worker.source_id()
        result=worker.validate("repair",change)
        self.assertEqual(result["status"],"REVIEW")
        self.assertNotEqual(result["release_source"],original)
        self.assertEqual(worker.source_id(),original)

    def sample(self):
        frozen="2025-12-31"
        params=dict(training_start="2025-10-01",rule="minute < 720",engine_version="A")
        n=self.enqueue(kind="strategy")
        with self.db:
            self.db.execute("INSERT INTO trials VALUES(?,?,?,?,?)",("OPT-0001",ENGINE,frozen,ev.encode(params),n))
        days={}
        for i,day in enumerate(ev.dates_after(frozen)):
            def item(hour,pnl):
                start=bars.session_bounds(day)[0].replace(hour=hour,minute=0)
                return dict(id=day+str(hour),session_date_et=day,ledger=ENGINE,risk=100,
                            source_version="A",pnl_usd=pnl,quantity=1,fees_usd=4,
                            opened_at=start.isoformat(),closed_at=(start+timedelta(minutes=22)).isoformat(),
                            inputs=dict(minute=hour*60,sign=1,quantity=1))
            days[day]=[item(10,90 if i%4 else -35),item(12,-40)]
        return frozen,params,days

    def test_matching_conditions_and_null(self):
        _,_,days=self.sample()
        rows=[r for pair in days.values() for r in pair]
        chosen={a["id"] for a,b in days.values()}
        def check():
            return ev.matched_control(rows,chosen,days)
        result=check()
        self.assertEqual(result["status"],"PASS")
        self.assertEqual(result["informative_days"],90)
        self.assertLessEqual(result["p_one_sided"],.05)
        for a,b in days.values():
            b.update(risk=110,pnl_usd=a["pnl_usd"])
        self.assertEqual(check()["p_one_sided"],1)
        self.assertEqual(check()["status"],"FAIL")
        for i,(a,b) in enumerate(days.values()):
            b.update(risk=110.01 if i%2 else 100,quantity=1 if i%2 else 2)
        result=check()
        self.assertEqual(result["status"],"INSUFFICIENT")
        self.assertEqual(result["informative_days"],0)
        self.assertIsNone(result["p_one_sided"])

    def test_standardize_reconciled_gex_fee_once(self):
        start=DAY+"T11:00:00-05:00"
        end=DAY+"T11:05:00-05:00"
        event=dict(engine="gex_buyer",day=DAY,closed_day=DAY,partial=False,sign=1,qty=2,
                   risk=200,version="A",key="g",decision=start,costs={"original":19.84})
        raw=dict(opened_at=start,open_quote_at=start,closed_at=end,close_quote_at=end)
        trade=dict(net_usd=19.84,costs=dict(fees_usd=.16),reconciliation=dict(status="RECONCILED"))
        with patch.object(ev,"_normalize_single_trade",return_value=(trade,None)):
            for sym,fee in (("XYZ",2.60),("SPXW261222P07305000",4)):
                row=ev.observation(event,dict(raw,contract_symbol=sym),NOW)
                self.assertEqual((row["ledger_net_usd"],row["ledger_fees_usd"]),(19.84,.16))
                self.assertEqual((row["pnl_usd"],row["fees_usd"]),(20-fee,fee))
                arm=ev.project([row],"minute >= 0","v",{},"gex_buyer")
                self.assertEqual(arm["stress"],-fee)
            event["costs"]["original"]=20
            with self.assertRaisesRegex(ValueError,"unverified_costs"):
                ev.observation(event,raw,NOW)

    def test_rolling_equity_and_reserved_skips(self):
        frozen,params,days=self.sample()
        first,second=list(days)[:2]
        a,b=days[first]
        self.assertEqual(ev.project([a,b],params["rule"],"opt",params,ENGINE)["ending_equity"],4965)
        with self.assertRaisesRegex(ValueError,"capital_path"):
            ev.project([dict(a,risk=3999,ledger="flow")],"minute > 0","v",{},"flow",equity=7000)
        with self.assertRaisesRegex(ValueError,"capital_path"):
            ev.project([dict(a,risk=3000,closed_at=b["closed_at"]),dict(b,risk=1000)],
                       "minute >= 720","v",{},ENGINE)
        days[second][0]["risk"]=3990
        result=ev.evaluate(ENGINE,"OPT-0001",params,frozen,days,self.folder/"loop.sqlite3")
        self.assertEqual((result["status"],result["day"]),("INSUFFICIENT",second))

    def test_pause_pulse_strategy_before_budget(self):
        self.enqueue("pulse_t3","strategy")
        summary=dict(base=BASE,issues=[],engines={"pulse_t3":dict(blocked=False)})
        with patch.object(worker,"clean",return_value=True),patch.object(worker,"baseline",return_value=BASE), \
                patch.object(worker,"preflight") as pre:
            self.assertEqual(loop.develop(self.db,NOW,BASE,DAY,summary,self.folder),"无新增合格任务")
            pre.assert_not_called()

    def test_frozen_full_gate(self):
        frozen,params,days=self.sample()
        def check():
            return ev.evaluate(ENGINE,"OPT-0001",params,frozen,days,self.folder/"loop.sqlite3")
        self.assertEqual(check()["status"],"INSUFFICIENT")
        doc=json.loads(trials.REGISTRY.read_text())
        doc["families"][ENGINE]=dict(complete=True,experiments=[])
        with patch.object(trials,"REGISTRY",self.folder/"r.json"):
            trials.REGISTRY.write_text(json.dumps(doc))
            result=check()
            self.assertEqual(result["status"],"REVIEW",result)
            self.assertTrue(all(result["gates"].values()))
            for a,b in days.values():
                b["risk"]=200
            self.assertEqual(check()["status"],"INSUFFICIENT")
            day=next(iter(days))
            days[day][0]["source_version"]="other"
            self.assertEqual(check()["status"],"INSUFFICIENT")
            del days[day]
            self.assertEqual(check()["status"],"INSUFFICIENT")

    def test_capital_time_and_identity(self):
        _,params,days=self.sample()
        rows=next(iter(days.values()))
        def run(r):
            return ev.project(r,params["rule"],"opt",params,ENGINE)
        for bad in [dict(risk=4001),dict(fees_usd=-1),dict(ledger="flow"),dict(quantity=0),
                    dict(closed_at=rows[0]["opened_at"])]:
            with self.assertRaises(ValueError):
                run([dict(rows[0],**bad)])
        with self.assertRaises(ValueError):
            run([rows[0]]*2)
        r=run(rows)
        rows[1]["pnl_usd"]=1e10
        self.assertEqual(run(rows),r)

    def test_approval_deployment_restore(self):
        state=self.folder/"state"
        state.mkdir()
        folder=state/"optimization"
        n=self.enqueue()
        release=dict(commit="def",source="new")
        result=dict(diff="single verified change",patch={},release_source="new")
        loop.finish(self.db,n,"REVIEW",result,DAY)
        row=self.db.execute("SELECT * FROM tasks").fetchone()
        token=loop.approval_key(self.db,row)
        def record(action,base=BASE):
            loop.decide(self.db,folder,loop.opt(n),action,token,base,NOW)
        for spec in loop.lab.gate.LEDGER_SPECS.values():
            path=state/Path(spec["db_path"]).name
            with closing(sqlite3.connect(path)) as conn:
                conn.execute("CREATE TABLE positions(status TEXT)")
        with patch.object(worker,"clean",return_value=True),patch.object(worker,"validate",return_value=result):
            with self.assertRaisesRegex(ValueError,"baseline"):
                record("approve",release)
            record("approve")
            self.assertTrue((folder/"OPT-0001/review.json").exists())
            with self.assertRaisesRegex(ValueError,"wrong_state"):
                record("approve")
            with self.assertRaisesRegex(ValueError,"wrong_release"):
                record("deployed",dict(commit="abc2",source="other"))
            with closing(sqlite3.connect(path)) as conn:
                with conn:
                    conn.execute("INSERT INTO positions VALUES('OPEN')")
                with self.assertRaisesRegex(ValueError,"position"):
                    record("deployed",release)
                with conn:
                    conn.execute("UPDATE positions SET status='CLOSED'")
            record("deployed",release)
            with self.assertRaisesRegex(ValueError,"restore"):
                record("rollback",release)
            record("rollback")
            self.assertEqual(self.db.execute("SELECT status FROM tasks").fetchone()[0],"ROLLED_BACK")

    def test_release_window_allows_verified_f1_expired_and_blocks_all_others(self):
        state=self.folder/"state_f1"
        state.mkdir()
        for name, spec in loop.lab.gate.LEDGER_SPECS.items():
            path=state/Path(spec["db_path"]).name
            with closing(sqlite3.connect(path)) as conn:
                if name=="flow":
                    conn.execute("CREATE TABLE positions(ledger TEXT, status TEXT, closed_at TEXT, exit_reason TEXT)")
                    conn.execute(
                        "INSERT INTO positions VALUES('F1_SHADOW','EXPIRED_NO_QUOTE','2026-12-24T12:40:31-05:00','EOD_NO_QUOTE_CLEANUP')"
                    )
                else:
                    conn.execute("CREATE TABLE positions(status TEXT)")
                    conn.execute("INSERT INTO positions VALUES('CLOSED')")
                conn.commit()
        sat=datetime(2026,12,26,10,0,tzinfo=loop.ET)
        # Verified F1_SHADOW EXPIRED_NO_QUOTE passes
        loop.check_release_window(state,sat)
        flow_db=state/"flow_book.sqlite3"
        bad_cases=(
            ("MAIN","EXPIRED_NO_QUOTE","2026-12-24T12:40:31-05:00","EOD_NO_QUOTE_CLEANUP"),
            ("F1_SHADOW","OPEN",None,None),
            ("F1_SHADOW","EXPIRED_NO_QUOTE",None,"EOD_NO_QUOTE_CLEANUP"),
            ("F1_SHADOW","EXPIRED_NO_QUOTE","not-a-timestamp","EOD_NO_QUOTE_CLEANUP"),
            ("F1_SHADOW","EXPIRED_NO_QUOTE","2026-12-24T12:40:31-05:00",""),
            ("F1_SHADOW",None,"2026-12-24T12:40:31-05:00","EOD_NO_QUOTE_CLEANUP"),
            ("F1_SHADOW","UNKNOWN","2026-12-24T12:40:31-05:00","EOD_NO_QUOTE_CLEANUP"),
        )
        for case in bad_cases:
            with self.subTest(case=case):
                with closing(sqlite3.connect(flow_db)) as conn:
                    with conn:
                        conn.execute("DELETE FROM positions")
                        conn.execute("INSERT INTO positions VALUES(?,?,?,?)",case)
                with self.assertRaisesRegex(ValueError,"open_or_unverified_position"):
                    loop.check_release_window(state,sat)
        # Restore valid flow_book and confirm non-flow non-CLOSED still blocks
        with closing(sqlite3.connect(flow_db)) as conn:
            with conn:
                conn.execute("DELETE FROM positions")
                conn.execute(
                    "INSERT INTO positions VALUES('F1_SHADOW','EXPIRED_NO_QUOTE','2026-12-24T12:40:31-05:00','EOD_NO_QUOTE_CLEANUP')"
                )
        with closing(sqlite3.connect(state/"gex_buyer_book.sqlite3")) as conn:
            with conn:
                conn.execute("INSERT INTO positions VALUES('EXPIRED_NO_QUOTE')")
        with self.assertRaisesRegex(ValueError,"open_or_unverified_position"):
            loop.check_release_window(state,sat)

    def test_retire_approved_task_preserves_audit_and_unblocks_enqueue(self):
        state=self.folder/"state_retire"
        state.mkdir()
        folder=state/"optimization"
        n=self.enqueue()
        moved=dict(commit="newsha",source="newsrc")
        result=dict(diff="single verified change",patch={},release_source="relsrc")
        loop.finish(self.db,n,"REVIEW",result,DAY)
        row=self.db.execute("SELECT * FROM tasks WHERE id=?",(n,)).fetchone()
        token=loop.approval_key(self.db,row)
        # Wrong state (REVIEW) rejected
        with self.assertRaisesRegex(ValueError,"wrong_state"):
            loop.decide(self.db,folder,loop.opt(n),"retire",token,moved,NOW)
        with patch.object(worker,"clean",return_value=True),patch.object(worker,"validate",return_value=result):
            loop.decide(self.db,folder,loop.opt(n),"approve",token,BASE,NOW)
        review_path=folder/loop.opt(n)/"review.json"
        self.assertTrue(review_path.exists())
        # Enqueue blocked while APPROVED
        loop.enqueue(self.db,"2026-12-24",ENGINE,"repair",10,dict(days=10,missing=0),moved)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0],1)
        # Wrong token rejected
        with self.assertRaisesRegex(ValueError,"evidence_changed"):
            loop.decide(self.db,folder,loop.opt(n),"retire","bad-token",moved,NOW)
        # Missing approve row rejected
        with self.db:
            self.db.execute("UPDATE decisions SET token='other' WHERE task=? AND action='approve'",(n,))
        with self.assertRaisesRegex(ValueError,"approval_changed"):
            loop.decide(self.db,folder,loop.opt(n),"retire",token,moved,NOW)
        with self.db:
            self.db.execute("UPDATE decisions SET token=? WHERE task=? AND action='approve'",(token,n))
        # Retire succeeds on moved baseline without touching check_release_window
        loop.decide(self.db,folder,loop.opt(n),"retire",token,moved,NOW)
        self.assertEqual(self.db.execute("SELECT status FROM tasks WHERE id=?",(n,)).fetchone()[0],"RETIRED")
        self.assertTrue(review_path.exists())
        actions=[r[0] for r in self.db.execute("SELECT action FROM decisions WHERE task=? ORDER BY stamp",(n,))]
        self.assertEqual(actions,["approve","retire"])
        retire_detail=json.loads(self.db.execute("SELECT detail FROM decisions WHERE task=? AND action='retire'",(n,)).fetchone()[0])
        self.assertEqual(retire_detail,moved)
        # Cannot retire twice
        with self.assertRaisesRegex(ValueError,"wrong_state"):
            loop.decide(self.db,folder,loop.opt(n),"retire",token,moved,NOW)
        # Now enqueue succeeds on moved baseline
        loop.enqueue(self.db,"2026-12-24",ENGINE,"repair",10,dict(days=10,missing=0),moved)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0],2)

    def test_worker_to_registered_rule_and_immutable_day(self):
        inputs=dict(days=5,missing=0,engine_version="A",training_start="2025-10-01")
        loop.enqueue(self.db,DAY,ENGINE,"strategy",2,inputs,BASE)
        answer=proposal(rule="minute < 720",cases="[[600,1,1,true],[800,1,1,false]]")
        summary=dict(base=BASE,issues=[],engines={ENGINE:dict(inputs,blocked=False)})
        with patch.object(worker,"clean",return_value=True),patch.object(worker,"baseline",return_value=BASE), \
                patch.object(worker,"preflight",return_value=("dummy",{})),patch.object(worker,"invoke",return_value=answer) as call:
            self.assertEqual(loop.develop(self.db,NOW,BASE,DAY,summary,self.folder),"OPT-0001")
            loop.develop(self.db,NOW,BASE,DAY,summary,self.folder)
            self.assertEqual(call.call_count,1)
            frozen=self.db.execute("SELECT frozen FROM trials").fetchone()[0]
            next_day=ev.dates_after(frozen)[0]
            end=bars.session_bounds(next_day)[1]+timedelta(hours=1)
            with patch.object(loop,"day_rows",side_effect=[[],[{}]]):
                loop.forward(self.db,self.folder,self.folder,end,BASE,[],{},summary)
                prior=self.db.execute("SELECT body FROM sessions").fetchone()[0]
                loop.forward(self.db,self.folder,self.folder,end,BASE,[],{},summary)
                self.assertEqual(prior,self.db.execute("SELECT body FROM sessions").fetchone()[0])
            loop.forward(self.db,self.folder,self.folder,end,dict(BASE,source="changed"),[],{},summary)
            self.assertEqual(self.db.execute("SELECT status FROM tasks").fetchone()[0],"STALE")

    def test_missing_day_ends_frozen_experiment(self):
        frozen,params,days=self.sample()
        params["source"]=BASE["source"]
        with self.db:
            self.db.execute("UPDATE trials SET params=?",(ev.encode(params),))
        loop.finish(self.db,1,"FORWARD",{},DAY)
        summary=dict(engines={ENGINE:dict(blocked=False)})
        with patch.object(worker,"clean",return_value=True),patch.object(loop,"day_rows") as get:
            loop.forward(self.db,self.folder,self.folder,bars.session_bounds(list(days)[1])[1],
                         BASE,[],{},summary)
            get.assert_not_called()
            row=self.db.execute("SELECT status,result FROM tasks").fetchone()
            self.assertEqual(row["status"],"INSUFFICIENT")
            self.assertIn(next(iter(days)),row["result"])

    def test_flow_zero_needs_complete_scans_and_no_audit_gap(self):
        import research_archive as archive
        with closing(sqlite3.connect(self.folder/"flow_book.sqlite3")) as conn:
            conn.execute("CREATE TABLE positions(position_id,session_date_et,ledger)")
        start,end=bars.session_bounds(DAY)
        def check():
            return loop.day_rows(self.folder,"flow",DAY,[],{},NOW)
        with closing(archive.ResearchArchive(self.folder/"research")) as arch:
            def record(t,n):
                stamp=t.astimezone(loop.UTC).isoformat()
                arch.record_decision_audit(audit_id=stamp,engine="flow_monitor",session_date_et=DAY,
                                           ticker="MULTI",decided_at_utc=stamp,status="FLOW_SCAN",
                                           payload=dict(opened_main=n))
            t=start+timedelta(minutes=5)
            while t<end:
                record(t,0)
                t+=timedelta(minutes=5)
            with self.assertRaisesRegex(ValueError,"no_session_evidence"):
                check()
            record(start,1)
            with self.assertRaisesRegex(ValueError,"unverified_zero"):
                check()
            record(start,0)
            self.assertEqual(check(),[])
            stamp=start.astimezone(loop.UTC).isoformat()
            arch.record_gap(gap_id="gap",dataset="decision",session_date_et=DAY,ticker="MULTI",
                            gap_kind="QUEUE_DROP",window_start_utc=stamp,window_end_utc=stamp,now=end)
            with self.assertRaisesRegex(ValueError,"decision_gap"):
                check()

    def test_dropped_ledger_loss_cannot_be_zero(self):
        path=self.folder/Path(loop.lab.gate.LEDGER_SPECS[ENGINE]["db_path"]).name
        with closing(sqlite3.connect(path)) as conn,conn:
            conn.execute("CREATE TABLE positions(id,session_date_et)")
            conn.execute("INSERT INTO positions VALUES(1,?)",(DAY,))
        with self.assertRaisesRegex(ValueError,"incomplete"):
            loop.day_rows(self.folder,ENGINE,DAY,[],{},NOW)

    def test_quote_and_cost_integrity(self):
        event=dict(engine=ENGINE,day=DAY,closed_day=DAY,partial=False)
        raw=dict(opened_at=DAY+"T11:00:00-05:00",closed_at=DAY+"T11:51:00-05:00")
        raw["close_quote_at"]=raw["closed_at"]
        for stamp in ("11:00:01","10:59:54"):
            with self.assertRaisesRegex(ValueError,"quote"):
                ev.observation(event,dict(raw,open_quote_at=DAY+"T"+stamp+"-05:00"),NOW)
        with patch.object(ev,"_normalize_single_trade",return_value=(None,"bad")):
            with self.assertRaisesRegex(ValueError,"cost"):
                ev.observation(event,dict(raw,open_quote_at=raw["opened_at"]),NOW)

    def test_scheduled_fallback_regenerates_local_only(self):
        state=self.folder/"state"
        state.mkdir()
        hub=self.folder/"hub"
        args=SimpleNamespace(date=None,scheduled=True,free_data=False,develop=False)
        with patch.object(worker,"baseline",return_value=BASE),patch.object(worker,"invoke") as invoke:
            for _ in range(2):
                self.assertEqual(loop.cycle(self.db,state,hub,self.folder,NOW,args),"本地检查完成")
            invoke.assert_not_called()
        self.assertTrue((hub/"rsi_reviews"/"strategy_lab"/(DAY+".web.json")).exists())
        self.assertEqual(self.db.execute("SELECT count(*) FROM notices").fetchone()[0],1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM runs WHERE stage='review'").fetchone()[0],1)

    def test_conflict_survives_multiple_repairs(self):
        stamp=int(bars.session_bounds(DAY)[0].timestamp())
        sample=dict(time=stamp,open=1,high=2,low=1,close=2)
        with patch.object(bars,"alpaca_minutes",return_value=[dict(sample,close=1)]):
            bars.repair(self.folder,"ABC",DAY,[sample],NOW,fetch=True)
            bars.repair(self.folder,"ABC",DAY,[sample],NOW,fetch=True)
        doc=json.loads(bars.history_path(self.folder,"ABC",DAY).read_text())
        self.assertEqual(len(doc["disputed"][str(stamp)]),2)
        self.assertNotIn(stamp,data.study.minute_grid(self.folder,"ABC",DAY,NOW))

    def test_readonly_local_endpoint(self):
        import junkman_web
        folder=self.folder/"state/optimization"
        folder.mkdir(parents=True)
        path=folder/"view.json"
        handler=junkman_web.make_handler(self.folder/"knowledge_hub")
        def get(url):
            h=object.__new__(handler)
            h.path=url
            out=[]
            h._send_json=lambda status,value:out.append((status,value))
            h.do_GET()
            return out[0]
        self.assertEqual(get("/api/optimization"),(200,{"tasks":[]}))
        path.write_text(ev.encode(dict(tasks=[dict(id="OPT-0001",status="QUEUED")])))
        self.assertEqual(get("/api/optimization/OPT-0001")[1]["status"],"QUEUED")
        self.assertEqual(get("/api/optimization/OPT-0002")[0],404)
        self.assertEqual(get("/api/optimization/../../other")[0],404)
        path.write_text("{")
        self.assertEqual(get("/api/optimization")[0],503)

    def test_no_bypass_or_escaped_sources(self):
        with self.assertRaises(ValueError):
            worker.safe("/Users/example/private")
        with self.assertRaises(ValueError):
            worker.safe("x"*64001)
        (self.folder/"strategy_trials.json").write_text("{}")
        (self.folder/"bad.py").symlink_to(self.folder/"strategy_trials.json")
        with self.assertRaises(ValueError):
            worker.source_id(self.folder)
        with patch.object(worker.shutil,"disk_usage") as space,patch.dict(worker.os.environ,{"CODEX_THREAD_ID":""}):
            space.return_value.free=0
            with self.assertRaisesRegex(RuntimeError,"low_disk"):
                worker.preflight()

    def test_repeated_weekly_notes_and_cutoff(self):
        self.assertEqual(loop.next_check(NOW.replace(minute=31))[11:16],"21:30")
        friday=NOW+timedelta(hours=2)
        self.assertEqual(loop.next_check(friday)[11:16],"10:00")
        self.assertEqual(loop.next_check(datetime(2026,12,24,11,tzinfo=loop.ET))[11:16],"13:25")
        with patch.object(loop.discord_notifier,"deliver_strict") as send:
            loop.weekly(self.db,NOW)
            send.return_value={"status":"sent","message_id":"123"}
            loop.send_pending(self.db,self.folder,NOW)
            event=send.call_args.args[0]
            loop.discord_notifier.validate_embed_budget(loop.discord_notifier.build_payload(event))
            loop.weekly(self.db,NOW)
            loop.send_pending(self.db,self.folder,NOW)
            send.assert_called_once()

    def test_interrupted_call_not_reissued(self):
        n=self.enqueue()
        loop.reserve(self.db,n,NOW)
        args=SimpleNamespace(date=None,scheduled=True,free_data=False,develop=True)
        with patch.object(worker,"baseline",return_value=BASE),patch.object(worker,"invoke") as invoke:
            loop.cycle(self.db,self.folder,self.folder/"hub",self.folder,NOW,args)
            invoke.assert_not_called()
        self.assertEqual(self.db.execute("SELECT status FROM tasks WHERE id=?",(n,)).fetchone()[0],"BLOCKED")
        self.assertEqual(loop.budget(self.db,NOW)["weekday"],1)

    def test_pause_stops_remaining_discord_messages(self):
        pause=self.folder/"optimization"/"PAUSE"
        pause.parent.mkdir()
        with self.db:
            loop.notice(self.db,"first",DAY,"one")
            loop.notice(self.db,"second",DAY,"two")
        def pause_during_delivery(*args,**kwargs):
            pause.touch()
            return {"status":"sent"}
        with patch.object(loop.discord_notifier,"deliver_strict",side_effect=pause_during_delivery) as send:
            loop.send_pending(self.db,self.folder,NOW)
            loop.send_pending(self.db,self.folder,NOW)
            send.assert_called_once()
        self.assertEqual(self.db.execute("SELECT status FROM notices WHERE key='second'").fetchone()[0],"PENDING")

    def test_pause_between_pages_and_before_model_process(self):
        pause=self.folder/"PAUSE"
        req=Request("https://data.alpaca.markets/v2/stocks/bars?symbols=ABC")
        def page(*args,**kwargs):
            pause.touch()
            return BytesIO(b"{}")
        feed=data.FreeFeed(self.db,NOW,page,pause=pause)
        feed(req,1)
        with self.assertRaisesRegex(data.Limit,"paused"):
            feed(req,1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM requests").fetchone()[0],1)
        with patch.object(worker,"execute") as execute,self.assertRaisesRegex(RuntimeError,"paused"):
            worker.invoke({"kind":"strategy"},"unused",{},pause=pause)
        execute.assert_not_called()

    def test_scheduled_pause_before_run_or_during_fault(self):
        folder=self.folder/"state"/"optimization"
        folder.mkdir(parents=True)
        flag=folder/"PAUSE"
        flag.touch()
        def fail(*args,**kwargs):
            flag.touch()
            raise RuntimeError("stop")
        args=["--scheduled","--send","--develop","--free-data"]
        with patch.object(loop,"ROOT",self.folder),patch.object(loop,"cycle",side_effect=fail) as cycle, \
                patch.object(loop,"send_pending") as send,patch("builtins.print"):
            self.assertEqual(loop.main(args),0)
            cycle.assert_not_called()
            flag.unlink()
            self.assertEqual(loop.main(args),1)
            send.assert_not_called()
