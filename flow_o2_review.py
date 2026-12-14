"""Offline, paired Flow MAIN exit experiment. No monitor imports this module."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3

from flow_paper import OPTION_FEE_PER_CONTRACT_SIDE
from flow_strategy import ET, FlowConfig, STRATEGY_VERSION, evaluate_flow_exit, parse_ts_tz
from research_archive import ResearchArchive

EXPERIMENT = "flow-main-o2-15-04-v1"
MAX_MARK_GAP_SEC = 90  # MAIN has a 1-minute clock. Reject missed cycles.
STRESS_USD_PER_CONTRACT = 10


def instant(raw):
    dt = parse_ts_tz(raw)
    if dt is None:
        raise ValueError("INVALID_TIMESTAMP")
    return dt.astimezone(timezone.utc)


def positive(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError("INVALID_PRICE_OR_QUANTITY")
    return value


def replay_pair(row, observations):
    """Both arms are identical until B exercises the extra exit. Keep following A."""
    if not observations:
        raise ValueError("NO_MARK_PATH")
    cfg = FlowConfig()
    expected = json.loads(json.dumps(asdict(cfg)))
    opened, closed = instant(row["opened_at"]), instant(row["closed_at"])
    if not 0 <= (opened - instant(row["open_quote_at"])).total_seconds() <= cfg.max_quote_age_sec:
        raise ValueError("INVALID_ENTRY_TIME")
    if not (opened.astimezone(ET).date().isoformat() == row["session_date_et"]
            == closed.astimezone(ET).date().isoformat()):
        raise ValueError("NOT_INTRADAY")
    qty = positive(row["quantity"])
    entry = positive(row["entry_ask_usd"])
    fee = round(qty * OPTION_FEE_PER_CONTRACT_SIDE, 2)
    if not isinstance(qty, int) or row["entry_fee_usd"] != fee or row["exit_fee_usd"] != fee:
        raise ValueError("COST_MISMATCH")
    state = dict(entry_ask_usd=entry, peak_bid_usd=entry, stop_hits=0, trailing_armed=False,
                 expiration=row["expiration"], session_date_et=row["session_date_et"])
    prev, last_check, a, b = None, opened, None, None
    wide = 0
    for env in sorted(observations, key=lambda e: instant(e["received_at_utc"])):
        data = env["payload"]
        checked, stamp = instant(env["received_at_utc"]), instant(env["event_at_utc"])
        if (env["metadata"].get("schema") != 1 or data["strategy"] != STRATEGY_VERSION
                or data["config"] != expected or data["position_id"] != row["position_id"]
                or data["contract_symbol"] != row["contract_symbol"]):
            raise ValueError("CONFIG_OR_ID_MISMATCH")
        prior = instant(data["previous_quote_at"]) if data["previous_quote_at"] is not None else None
        if (prior != prev or (prev and stamp <= prev) or stamp < opened or a is not None
                or checked > closed or not 0 < (checked - last_check).total_seconds() <= MAX_MARK_GAP_SEC
                or not 0 <= (checked - stamp).total_seconds() <= cfg.max_exit_quote_age_sec):
            raise ValueError("BROKEN_MARK_PATH")
        bid, ask = positive(data["bid"]), positive(data["ask"])
        if ask < bid:
            raise ValueError("INVERTED_QUOTE")
        decision = evaluate_flow_exit(state, bid, checked, cfg, ask_usd=ask)
        if data["baseline_reason"] != decision.reason:
            raise ValueError("BASELINE_DECISION_MISMATCH")
        prev, last_check = stamp, checked
        state.update(peak_bid_usd=decision.next_peak_bid_usd, stop_hits=decision.next_stop_hits,
                     trailing_armed=decision.next_trailing_armed)
        net = round((bid - entry) * 100 * qty - 2 * fee, 2)
        fill = dict(at=checked.isoformat(), bid=bid, net_usd=net,
                    stress_usd=round(net - STRESS_USD_PER_CONTRACT * qty, 2), reason=decision.reason)
        if decision.should_exit:
            a = fill
            b = b or a
        elif decision.reason == "HOLD_STOPS_ON_HOLD":
            wide += 1
        elif (b is None and state["peak_bid_usd"] >= round(entry * 1.15, 4)
              and bid <= round(entry * 1.04, 4)):
            b = dict(fill, reason="O2_PROTECTION")
    if (not a or last_check != closed or prev != instant(row["close_quote_at"])
            or prev != instant(row["last_mark_quote_at"]) or a["reason"] != row["exit_reason"]
            or a["bid"] != row["exit_bid_usd"] or a["net_usd"] != row["net_pnl_usd"]):
        raise ValueError("BASELINE_CLOSE_MISMATCH")
    return dict(position_id=row["position_id"], day=row["session_date_et"], marks=len(observations),
                wide_holds=wide, baseline=a, o2=b, delta_usd=round(b["net_usd"] - a["net_usd"], 2))


def paired_report(state_dir, as_of):
    """Use only closed MAIN rows and evidence visible as of the explicit cutoff."""
    cutoff = instant(as_of)
    root = Path(state_dir)
    with closing(sqlite3.connect((root / "flow_book.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = [dict(r) for r in db.execute(
            "SELECT * FROM positions WHERE ledger='MAIN' AND status='CLOSED' ORDER BY position_id"
        ) if instant(r["closed_at"]) <= cutoff]
    paths = defaultdict(list)
    if (root / "research/index.sqlite3").is_file():
        with closing(ResearchArchive(root / "research", read_only=True)) as archive:
            for env in archive.read_latest_records(dataset="flow_exit_observation", latest_only=False):
                if instant(env["received_at_utc"]) <= cutoff:
                    paths[env["payload"]["position_id"]].append(env)
    pairs, missing = [], Counter()
    daily = defaultdict(Counter)
    for row in rows:
        try:
            pair = replay_pair(row, paths[row["position_id"]])
        except (ValueError, TypeError, KeyError) as exc:
            missing[str(exc)] += 1
            continue
        pairs.append(pair)
        day = daily[pair["day"]]
        day["pairs"] += 1
        for arm in ("baseline", "o2"):
            for metric in ("net_usd", "stress_usd"):
                key = f"{arm}_{metric}"
                day[key] = round(day[key] + pair[arm][metric], 2)
        day["delta_usd"] = round(day["o2_net_usd"] - day["baseline_net_usd"], 2)
    return dict(experiment=EXPERIMENT, as_of_utc=cutoff.isoformat(), advisory_only=True,
                status="PARTIAL" if missing else ("PAIRED" if pairs else "NO_SAMPLE"),
                closed_main=len(rows), paired=len(pairs), excluded=missing, daily=daily, pairs=pairs,
                stress_extra_usd_per_contract=STRESS_USD_PER_CONTRACT,
                paired_delta_usd=round(sum(p["delta_usd"] for p in pairs), 2) if pairs else None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path("state"))
    parser.add_argument("--as-of", required=True, help="ISO-8601 with UTC offset")
    args = parser.parse_args()
    print(json.dumps(paired_report(args.state_dir, args.as_of), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
