import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import lab_events as lab
import strategy_lab as report
import strategy_eval_gate as gate
import strategy_trials as trials


class ResearchTests(unittest.TestCase):
    def test_peak_min_uses_unrounded_move_and_first_exact_tie(self):
        first = dict(open=5000, close=5000, high=5001, low=4999)
        better = dict(first, high=5001.00001, low=4998.99999)
        for sign in (1, -1):
            with self.subTest(sign=sign):
                grid = {0: first, 60: better, 120: better}
                self.assertEqual(lab.path(grid, 0, 3, sign),
                                 dict(bp=0, points=0, mfe_bp=2, mae_bp=-2, peak_min=2))
                self.assertEqual(lab.path({0: first, 60: first}, 0, 2, sign)["peak_min"], 1)
                self.assertIsNone(lab.path({0: first, 120: better}, 0, 3, sign))

    def test_event(self):
        start,end=lab.session_bounds("2026-11-27")
        self.assertEqual(end.hour,13)
        t=int(start.timestamp())
        grid={t+i*60:dict(open=100,close=101,high=102,low=99) for i in range(210)}
        event=dict(decision=start.isoformat(),day="2026-11-27",sign=-1,key="x")
        lab.measure(event,grid,end)
        row=event["windows"]["15"]
        self.assertEqual((row["bp"],row["mfe_bp"],row["mae_bp"]),(-100,100,-200))
        self.assertNotIn("control_bp",event["windows"]["30"])
        grid[t+180*60]["close"]=1e6
        lab.measure(event,grid,end)
        self.assertEqual(row,event["windows"]["15"])
        del grid[t+60]
        lab.measure(event,grid,end)
        self.assertEqual(event["windows"]["5"]["missing"],"bar_gap")
        event["decision"]=(end-timedelta(minutes=5)).isoformat()
        lab.measure(event,grid,end)
        self.assertEqual(event["windows"]["5"]["missing"],"outside_session")

    def test_identical_returns_rank_at_midpoint(self):
        day = "2026-12-01"
        opening, close = lab.session_bounds(day)
        start = int(opening.timestamp())
        grid = {start + 60*i: dict(open=100, high=101, low=100, close=101) for i in range(45)}
        for sign in (1, -1):
            with self.subTest(sign=sign):
                event = dict(day=day, decision=opening.isoformat(), sign=sign, key="synthetic-tie")
                lab.measure(event, grid, close)
                for width in ("5", "15"):
                    row = event["windows"][width]
                    self.assertEqual(row["bp"], row["control_bp"])
                    self.assertEqual(row["excess_bp"], 0.0)
                    self.assertEqual(row["percentile"], 50.0)

    def test_costs(self):
        self.assertEqual(report.costs("spx_vertical",1,10,4)["stress"],-10)
        with self.assertRaises(ValueError):
            report.costs("flow",1,10,None)

    def test_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub=Path(tmp)
            report.run(hub,hub,"2026-12-17")
            view=json.loads(next(hub.rglob("*.web.json")).read_text())
            self.assertFalse(view["promotion_ready"])
            self.assertNotIn("events",view)
            self.assertIsNone(view["engines"]["flow"]["opened"]["15"]["mean_bp"])

    def test_gate(self):
        ledger="spx_vertical"
        doc=json.loads(trials.REGISTRY.read_text())
        doc["families"][ledger]=dict(complete=True,experiments=[dict(version="v",frozen="2025-12-01",
            hypothesis="test",evaluated=["A"],params={"A":{"x":1}})])
        d=date(2026,1,1)
        rows=[]
        while len(rows)<60:
            d+=timedelta(days=1)
            if gate.is_nyse_trading_day(d):
                rows.append(dict(session_date_et=str(d),id=str(len(rows)),ledger=ledger,
                    opened_at=f"{d}T10:00:00-05:00",closed_at=f"{d}T11:00:00-05:00",
                    quantity=1,fees_usd=4,pnl_usd=75 if len(rows)%4 else -35,
                    strategy_version="v",params_hash=trials.fingerprint({"x":1})))
        folds=[dict(train_start_date="2025-10-01",train_end_date="2025-11-30",
            test_start_date=rows[i]["session_date_et"],test_end_date=rows[i+19]["session_date_et"],
            strategy_version="v",params_id="f",selected_params={"x":1},test_trades=rows[i:i+20])
            for i in (0,20,40)]
        def check():
            return gate.evaluate_promotion_gate(ledger,rows,oos_fold_results=folds)
        self.assertNotEqual(check()["verdict"],"PROMOTE_READY")
        with tempfile.TemporaryDirectory() as tmp, patch.object(trials,"REGISTRY",Path(tmp)/"r.json"):
            trials.REGISTRY.write_text(json.dumps(doc))
            result=check()
            self.assertEqual(result["verdict"],"PROMOTE_READY",str(result)[:1100])
            folds[1]["test_trades"][0]=dict(rows[20],fees_usd=0)
            self.assertNotEqual(check()["verdict"],"PROMOTE_READY")
            folds[1]["test_trades"][0]=rows[20]
            folds[2]["train_end_date"]=folds[2]["test_start_date"]
            self.assertNotEqual(check()["verdict"],"PROMOTE_READY")

    def test_pulse_cached_candles(self):
        import shutil
        import subprocess
        if not shutil.which("node"):
            self.skipTest("node unavailable")
        html=(Path(__file__).resolve().parents[1] / "spx_pulse_ui.html").read_text()
        code=html[html.index("function cachedCandles"):html.index("function fmtUsd")]
        subprocess.run(["node","-e", "const localSessions=new Map();"+code+"""
            const assert=require("assert"), day="2026-12-18";
            const bars=["09:35","09:40","09:45"].map((h,i)=>({
              end_et:day+"T"+h+":00-05:00",end_hm:h,ohlc:[10,14+i,8,11+i]}));
            const end=Date.parse(bars[2].end_et)/1000;
            const p={day:{date:day,mode:"forward",close_hm:"16:00",bars},asof:bars[2].end_et};
            const opts={tf:"5m"};
            const state={session_date_et:day,ticker:"SPX",mode:"LIVE",bar_health:{missing_at_load:14},
              bars_1m:[{time:end-60}],bars_5m:[{time:end-300,open:99}],generated_at:p.asof};
            localSessions.set(day,p);
            assert.equal(getActiveCandles(state).length,3);
            assert.equal(getActiveCandles(state)[2].open,10);
            assert.equal(state.bars_5m[0].open,99);
            opts.tf="1m"; assert.strictEqual(getActiveCandles(state),state.bars_1m);
            opts.tf="15m"; assert.equal(getActiveCandles(state)[0].high,16);
            assert.equal(cachedCandles(p,day,900,end,end-1).length,0);
            assert.equal(cachedCandles(p,"2026-12-17",300,end,end).length,0);
            bars[1].ohlc=null;
            assert.equal(getActiveCandles(state).length,0);
            state.ticker="SPY"; opts.tf="5m";
            assert.strictEqual(getActiveCandles(state),state.bars_5m);
        """],check=True)

    def test_priorities_exclude_outside_session(self):
        def engine(label, n):
            return dict(label=label, complete=True, opened={"15":{"missing":{"bar_gap":n,"outside_session":50}}})
        tasks = report.research_priorities({"a":engine("first",0),"b":engine("second",2),"c":engine("third",4)})
        self.assertIn("third",tasks[0])
        self.assertIn("second",tasks[1])
        self.assertNotIn("first",str(tasks))

    def test_gap_after_summary_limit(self):
        import sqlite3
        from types import SimpleNamespace
        with sqlite3.connect(":memory:") as db:
            db.execute("create table archive_gaps(session_date_et,dataset,ticker,created_at_utc)")
            db.executemany("insert into archive_gaps values ('2026-12-18','gex_option_quote',?,'2026-12-18T14:30:00+00:00')",
                           [(str(n),) for n in range(30)])
            start,end=lab.session_bounds("2026-12-18")
            result=lab.post_bid(SimpleNamespace(conn=db),dict(engine="gex_buyer",contract_symbol="29"),start,end)
            self.assertEqual(result["status"],"archive_gap")
        db.close()
