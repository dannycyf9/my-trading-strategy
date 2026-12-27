"""TD-019. Offline trial and observation inventory, never a source of OOS rows."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path

from bar_history import ET, session_bounds
from flow_spread_review import _verified_contract, classify
from gex_entry_review import gex_features
import optimization_eval as evaluator
from strategy_lab import ENGINES, load_books
from strategy_trials import family


def entry_features(engine, row):
    """Inspect entry-only fields independently of P&L. No inferred Contour scores."""
    if engine == "flow":
        _verified_contract(row)
        flags = classify(row["entry_ask_usd"], row["entry_bid_usd"], row["gex_structure"])
        return dict(narrow=flags["B"], ordered=flags["C"])
    if engine == "gex_buyer":
        return gex_features(row)
    return {}


def audit(state, day):
    _, cutoff = session_bounds(day)
    if cutoff > datetime.now(ET):
        raise ValueError("use a completed session")
    warnings = []
    events, raw = load_books(state, cutoff, warnings)
    result = {}
    for engine in ENGINES:
        reg = family(engine, state/"optimization"/"loop.sqlite3")
        versions = defaultdict(Counter)
        for e in events:
            if e["engine"] != engine:
                continue
            counts = versions[e["version"]]
            counts["closed"] += 1
            row = raw[e["key"]]
            try:
                for name in entry_features(engine, row):
                    counts["available_"+name] += 1
            except (KeyError, TypeError, ValueError, OverflowError):
                counts["invalid_features"] += 1
            try:
                evaluator.observation(e, row, cutoff)
            except ValueError as exc:
                reason = str(exc)
                counts[reason if reason in ("unsupported_path", "cost_evidence", "quote_evidence",
                       "unverified_costs", "missing_contract") else "invalid_evidence"] += 1
            except (KeyError, TypeError, OverflowError):
                counts["invalid_evidence"] += 1
            else:
                counts["single_observation_ok"] += 1
        result[engine] = dict(registered=reg["count"], complete=reg["complete"],
                              frozen_parameter_sets=len(reg["frozen"]), versions=dict(versions))
    return dict(through_et=day, engines=result, warnings=dict(Counter(warnings)), promotion_ready=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--state-dir", type=Path, default=Path(__file__).resolve().parent/"state")
    args = parser.parse_args()
    print(json.dumps(audit(args.state_dir, args.date), ensure_ascii=False, indent=2, allow_nan=False))
