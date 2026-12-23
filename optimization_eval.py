"""Frozen subset experiments. Retain original reservations even on skipped entries."""
import ast
from datetime import date, timedelta, datetime
import hashlib
import json
import math
import operator
import random
from collections import defaultdict
from itertools import combinations
from math import comb
from statistics import fmean

from bar_history import ET, is_nyse_trading_day, session_bounds
import strategy_eval_gate as gate
from trade_review_data import _normalize_single_trade, parse_ts_strict

FIELDS = {"minute", "sign", "quantity"}
OPS = {ast.Eq:operator.eq, ast.NotEq:operator.ne, ast.Gt:operator.gt, ast.GtE:operator.ge,
       ast.Lt:operator.lt, ast.LtE:operator.le}
HORIZON = 90
# Research scenario only. Never increase the deployment limits of a strategy.
SLEEVE = 5000
RESERVE = 1000
MAX_MATCHES = 10000
MIN_MATCH_DAYS = 10
CONTROL_DRAWS = 9999


def encode(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",",":"))


def fingerprint(obj):
    return hashlib.sha256(encode(obj).encode()).hexdigest()


def predicate(source):
    """Parse an entry-only Python expression. No eval, imports, attributes or calls."""
    if not isinstance(source,str) or not 0 < len(source) <= 160 or "#" in source:
        raise ValueError("invalid rule")
    node = ast.parse(source, mode="eval").body
    def compile_node(n):
        if isinstance(n,ast.BoolOp):
            tests = [compile_node(t) for t in n.values]
            combine = all if isinstance(n.op,ast.And) else any
            return lambda x: combine(t(x) for t in tests)
        if (not isinstance(n,ast.Compare) or len(n.ops)!=1 or type(n.ops[0]) not in OPS
                or not isinstance(n.left,ast.Name) or n.left.id not in FIELDS):
            raise ValueError("entry inputs only")
        v = ast.literal_eval(n.comparators[0])
        if type(v) is not int or abs(v)>1440:
            raise ValueError("invalid threshold")
        return lambda x: OPS[type(n.ops[0])](x[n.left.id],v)
    return compile_node(node)


def dates_after(frozen):
    day = date.fromisoformat(frozen)
    days = []
    while len(days)<HORIZON:
        day += timedelta(days=1)
        if is_nyse_trading_day(day):
            days.append(day.isoformat())
    return days


def entry_inputs(event):
    t = datetime.fromisoformat(event["decision"]).astimezone(ET)
    return dict(minute=t.hour*60+t.minute, sign=event["sign"], quantity=event["qty"])


def observation(event, raw, cutoff):
    """Read net only from reconciled historical fills. Unknowns invalidate the entire day."""
    eng = event["engine"]
    day = event["day"]
    if event["closed_day"] != day or event["partial"] or not cutoff.tzinfo:
        raise ValueError("unsupported_path")
    for action, quote in (("opened_at","open_quote_at"),("closed_at","close_quote_at")):
        stamp = parse_ts_strict(raw.get(quote))
        instant = parse_ts_strict(raw[action])
        if not stamp or not instant or instant>cutoff or not 0 <= (instant-stamp).total_seconds() <= 5:
            raise ValueError("quote_evidence")
    trade, error = _normalize_single_trade(eng,raw,session_date_et=day,cutoff_utc=cutoff,scale_out_events=[])
    if error or not trade or trade["reconciliation"]["status"]!="RECONCILED":
        raise ValueError("cost_evidence")
    if trade["net_usd"]!=event["costs"]["original"] or trade["costs"]["fees_usd"] is None:
        raise ValueError("unverified_costs")
    symbol = str(raw.get("contract_symbol") or "").strip().upper()
    if eng in ("flow", "gex_buyer") and not symbol:
        raise ValueError("missing_contract")
    # Reconcile the original ledger before substituting the Lab round-trip fee once.
    from strategy_lab import costs
    fees = trade["costs"]["fees_usd"]
    money = costs(eng, event["qty"], trade["net_usd"], fees, symbol.startswith("SPXW"))
    standard_fee = round(fees + trade["net_usd"] - money["standard"], 2)
    return dict(source_version=event["version"],id=event["key"],ledger=eng,session_date_et=day,opened_at=raw["opened_at"],
                closed_at=raw["closed_at"],fees_usd=standard_fee,ledger_fees_usd=fees,
                ledger_net_usd=trade["net_usd"],pnl_usd=money["standard"],quantity=event["qty"],inputs=entry_inputs(event),
                risk=event["risk"],origin=fingerprint(raw))


def project(rows, rule, version, params, engine, *, equity=SLEEVE):
    keep = predicate(rule)
    kept = []
    cap = min(SLEEVE, gate.LEDGER_SPECS[engine]["capital_usd"])
    if not math.isfinite(equity) or equity < RESERVE:
        raise ValueError("capital_path")
    reserved = {}
    out = []
    seen = set()
    stress = 20 if engine=="spx_vertical" else 10
    for r in rows:
        opened, closed = (parse_ts_strict(r[k]) for k in ("opened_at","closed_at"))
        if (r["ledger"]!=engine or not opened or not closed or opened>closed or r["id"] in seen
                or not math.isfinite(r["risk"]) or r["risk"]<=0):
            raise ValueError("inconsistent ledger")
        start, end = session_bounds(r["session_date_et"])
        if not start<=opened<=closed<=end or opened==closed:
            raise ValueError("outside_session")
        inputs = r["inputs"]
        et = opened.astimezone(ET)
        if (inputs["minute"]!=et.hour*60+et.minute or inputs["sign"] not in (-1,1)
                or type(r["quantity"]) is not int or r["quantity"]<1 or inputs["quantity"]!=r["quantity"]
                or not math.isfinite(r["pnl_usd"]) or not math.isfinite(r["fees_usd"]) or r["fees_usd"]<0):
            raise ValueError("invalid_inputs")
        seen.add(r["id"])
        out.extend([(opened,1,r),(closed,2 if closed==opened else 0,r)])
    for _,op,row in sorted(out,key=lambda item:(item[0], item[1])):
        if op==1:
            occupied = round(row["risk"] + row["fees_usd"]/2, 2)
            if sum(reserved.values())+occupied>min(equity, cap)-RESERVE+.001:
                raise ValueError("capital_path")
            reserved[row["id"]] = occupied
            if keep(row["inputs"]):
                kept.append(dict(row,strategy_version=version,params_hash=fingerprint(params)))
        else:
            reserved.pop(row["id"])
            if keep(row["inputs"]):
                equity = round(equity + row["pnl_usd"], 2)
                if equity < RESERVE:
                    raise ValueError("capital_path")
    kept.sort(key=lambda r:(parse_ts_strict(r["closed_at"]),r["id"]))
    net = round(sum(t["pnl_usd"] for t in kept),2)
    return dict(trades=kept,net=net,stress=round(net-stress*sum(t["quantity"] for t in kept),2),
                ending_equity=equity)


def interval(deltas):
    rng = random.Random(3201)
    n = len(deltas)
    means = []
    for _ in range(2000):
        seq = []
        while len(seq)<n:
            i = rng.randrange(n)
            seq.extend(deltas[(i+j)%n] for j in range(5))
        means.append(fmean(seq[:n]))
    means.sort()
    return [means[49], means[1949]]


def matched_control(rows, selected, days):
    """Exact daily subset means, conditioning on count, contracts and risk within 10%.

    The conditional control is a diagnostic of selection, not a simulated fill path.
    The observed allocation is included. No alternative means no evidence.
    """
    groups = defaultdict(list)
    for r in rows:
        groups[r["session_date_et"]].append(r)
    daily = []
    alternatives = []
    observed = 0
    for day in days:
        pool = groups[day]
        chosen = [r for r in pool if r["id"] in selected]
        k = len(chosen)
        if k == 0 or k == len(pool):
            daily.append(0.0)
            continue
        if comb(len(pool), k) > MAX_MATCHES:
            return dict(status="INSUFFICIENT", reason="匹配组合过多")
        def exposure(subset):
            return sum(r["quantity"] for r in subset), sum(round(r["risk"]*100) for r in subset)
        qty, risk = exposure(chosen)
        nets = []
        for subset in combinations(pool, k):
            q, amount = exposure(subset)
            if q == qty and 10*abs(amount-risk) <= risk:
                nets.append(sum(round(r["pnl_usd"]*100) for r in subset))
        actual = sum(round(r["pnl_usd"]*100) for r in chosen)
        if len(nets) > 1:
            alternatives.append(nets)
            observed += actual
        daily.append((actual-fmean(nets))/100)
    # Never infer an advantage from a handful of interchangeable sessions.
    enough = len(alternatives) >= MIN_MATCH_DAYS
    ci = interval(daily) if enough else None
    p = None
    if enough:
        # One-sided conditional randomization. Include ties and the observed draw.
        rng = random.Random(3401)
        hits = sum(sum(rng.choice(pool) for pool in alternatives) >= observed
                   for _ in range(CONTROL_DRAWS))
        p = (hits+1)/(CONTROL_DRAWS+1)
    return dict(status="INSUFFICIENT" if not enough else "PASS" if ci[0] > 0 and p <= .05 else "FAIL",
                informative_days=len(alternatives), p_one_sided=p, ci95=ci, excess_usd=round(sum(daily), 2),
                daily_excess_usd=round(fmean(daily), 4) if daily else None)


def evaluate(engine, version, params, frozen, observations, trials_db):
    """Called only once at the registered endpoint. Never import model-generated returns."""
    days = dates_after(frozen)
    if set(observations)!=set(days):
        return {"status":"INSUFFICIENT","reason":"缺少封存交易日"}
    versions={r["source_version"] for group in observations.values() for r in group}
    if len(versions)!=1 or "unknown" in versions or versions!={params.get("engine_version")}:
        return {"status":"INSUFFICIENT","reason":"缺少一致的引擎版本证据"}
    baseline, candidate, differences, stressed = [], [], [], []
    equity_a = equity_b = SLEEVE
    for day in days:
        rows = observations[day]
        if any(r["session_date_et"]!=day for r in rows):
            raise ValueError("wrong day")
        try:
            a = project(rows,"minute >= 0","control",params,engine,equity=equity_a)
            b = project(rows,params["rule"],version,params,engine,equity=equity_b)
        except ValueError as exc:
            if str(exc) != "capital_path":
                raise
            return dict(status="INSUFFICIENT", reason="资金路径超出研究上限", day=day)
        equity_a, equity_b = a["ending_equity"], b["ending_equity"]
        baseline.extend(a["trades"])
        candidate.extend(b["trades"])
        differences.append(round(b["net"]-a["net"],2))
        stressed.append(round(b["stress"]-a["stress"],2))
    folds = []
    for start in range(0,HORIZON,30):
        lo,hi = days[start],days[start+29]
        folds.append(dict(train_start_date=params["training_start"], train_end_date=frozen,
                          test_start_date=lo, test_end_date=hi, strategy_version=version,
                          params_id=version, selected_params=params,
                          test_trades=[r for r in candidate if lo<=r["session_date_et"]<=hi]))
    if len({r["id"] for r in baseline})!=len(baseline):
        raise ValueError("duplicate_id")
    control = matched_control(baseline, {r["id"] for r in candidate}, days)
    result = gate.evaluate_promotion_gate(engine,candidate,capital_usd=SLEEVE,
                                          oos_fold_results=folds, trials_db=trials_db,
                                          extra_slippage_per_contract_usd=20 if engine=="spx_vertical" else 10)
    def risk(rows):
        return gate.trade_tail_and_cost_metrics(rows,extra_slippage_per_contract_usd=20 if engine=="spx_vertical" else 10)
    a,b = risk(baseline),risk(candidate)
    ci = interval(differences)
    evidence = all(result["gates"][k] for k in ("G0_MIN_DAYS","G7_MAIN_PROVENANCE_AND_QUANTITY",
                                                 "G8_TRIAL_HISTORY","G9_FROZEN_COHORT"))
    improved = (ci[0]>0 and fmean(stressed)>0 and b["max_drawdown_usd"]<=a["max_drawdown_usd"]
                and (b["cvar_95_usd"] or 0)>=(a["cvar_95_usd"] or 0))
    evidence = evidence and control["status"] != "INSUFFICIENT"
    passed = (improved and control["status"] == "PASS" and result["verdict"]=="PROMOTE_READY"
              and all(result["gates"].values()))
    return dict(trials=result["trial_registry"],status="REVIEW" if passed else "REJECTED" if evidence else "INSUFFICIENT",
                baseline=a,candidate=b,matched_control=control,ci95=ci,delta=fmean(differences),stress_delta=fmean(stressed),
                gates=result["gates"],oos_error=(result.get("true_oos") or {}).get("error"),
                provenance=result.get("provenance_error"))
