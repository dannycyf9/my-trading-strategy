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
from flow_ict import apply_exhaustion
from flow_strategy import ET, FlowConfig, LEGACY_STRATEGY_VERSION, STRATEGY_VERSION, evaluate_flow_exit, parse_ts_tz
from research_archive import ResearchArchive

EXPERIMENT = "flow-main-o2-15-04-ict-v2"
LEGACY_EXPERIMENT = "flow-main-o2-15-04-v1"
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


def replay_pair(row, observations, *, legacy=False, target_version=None):
    """Both arms are identical until B exercises the extra exit. Keep following A."""
    if not observations:
        raise ValueError("NO_MARK_PATH")
    expected_version = target_version or (LEGACY_STRATEGY_VERSION if legacy else STRATEGY_VERSION)
    cfg = FlowConfig()
    expected = json.loads(json.dumps(asdict(cfg)))
    opened, closed = instant(row["opened_at"]), instant(row["closed_at"])
    if closed < opened:
        raise ValueError("INVALID_CLOSED_ORDER")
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
    shadow = None
    coverage = Counter()
    for env in sorted(observations, key=lambda e: instant(e["received_at_utc"])):
        data = env["payload"]
        checked, stamp = instant(env["received_at_utc"]), instant(env["event_at_utc"])
        if (env["metadata"].get("schema") != (1 if legacy else 2)
                or data["strategy"] != expected_version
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
        signal = None
        if not legacy:
            status = data["ict_window_status"]
            window = data["stock_window"]
            if (not isinstance(status, str) or not status
                    or data["ict_enabled"] is not (status != "DISABLED")
                    or (status == "READY") != (window is not None)
                    or (window is not None and not window)
                    or data["session_entry_seq"] != row["session_entry_seq"]):
                raise ValueError("ICT_CONTEXT_MISMATCH")
            coverage[status] += 1
            candidate = apply_exhaustion(decision, dict(row, last_mark_quote_at=data["previous_quote_at"]),
                                         window, checked, stamp, bid, ask, cfg)
            if candidate.should_exit and not decision.should_exit:
                signal = candidate.reason
            if data["ict_shadow_signal"] != signal:
                raise ValueError("ICT_SIGNAL_MISMATCH")
        if data["baseline_reason"] != decision.reason:
            raise ValueError("BASELINE_DECISION_MISMATCH")
        prev, last_check = stamp, checked
        state.update(peak_bid_usd=decision.next_peak_bid_usd, stop_hits=decision.next_stop_hits,
                     trailing_armed=decision.next_trailing_armed)
        net = round((bid - entry) * 100 * qty - 2 * fee, 2)
        fill = dict(at=checked.isoformat(), bid=bid, net_usd=net,
                    stress_usd=round(net - STRESS_USD_PER_CONTRACT * qty, 2), reason=decision.reason)
        if signal and shadow is None:
            shadow = dict(fill, reason=signal)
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
    seq = row.get("session_entry_seq")
    band = "UNKNOWN" if seq is None else ("FIRST_FIVE" if seq <= 5 else "ADDITIONAL")
    return dict(position_id=row["position_id"], day=row["session_date_et"], marks=len(observations),
                entry_band=band, ict_enabled_at_entry=bool(row.get("ict_enabled")),
                session_entry_seq=row.get("session_entry_seq"), ict_window_status=coverage,
                ict_shadow=shadow, ict_delta_usd=round(shadow["net_usd"] - a["net_usd"], 2) if shadow else None,
                wide_holds=wide, baseline=a, o2=b, delta_usd=round(b["net_usd"] - a["net_usd"], 2))


def _classify_archive_exception(exc: Exception) -> str:
    if isinstance(exc, sqlite3.Error):
        msg = str(exc).lower()
        if "no such table" in msg:
            return "MISSING_TABLE"
        if "locked" in msg or "busy" in msg:
            return "LOCK_TIMEOUT"
        if "not a database" in msg or "malformed" in msg or "corrupt" in msg:
            return "CORRUPT_DB"
        return "ARCHIVE_READ_ERROR"
    return "CORRUPT_SHARD"


def paired_report(
    state_dir,
    as_of,
    *,
    legacy=False,
    strategy_version=None,
    position_ids=None,
    session_date_et=None,
    include_per_position_excluded=False,
    archive_status=None,
):
    """Use only closed MAIN rows and evidence visible as of the explicit cutoff."""
    cutoff = instant(as_of)
    root = Path(state_dir)
    target = strategy_version or (LEGACY_STRATEGY_VERSION if legacy else STRATEGY_VERSION)
    want_ids = set(position_ids) if position_ids is not None else None
    rows, missing, skipped = [], Counter(), 0
    per_position_excluded: dict[str, str] = {}
    with closing(sqlite3.connect((root / "flow_book.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        for r in db.execute(
            "SELECT * FROM positions WHERE ledger='MAIN' AND status='CLOSED' ORDER BY position_id"
        ):
            row = dict(r)
            if want_ids is not None and row.get("position_id") not in want_ids:
                continue
            version = row.get("strategy_version") or LEGACY_STRATEGY_VERSION
            try:
                if instant(row["closed_at"]) > cutoff:
                    continue
            except (ValueError, TypeError, OverflowError):
                if version == target:
                    missing["INVALID_CLOSED_AT"] += 1
                    if row.get("position_id"):
                        per_position_excluded[str(row["position_id"])] = "INVALID_CLOSED_AT"
                continue
            if version != target:
                skipped += 1
                continue
            rows.append(row)
    selected = {r["position_id"] for r in rows}
    paths = defaultdict(list)
    invalid_paths = set()
    archive_error: str | None = None
    if archive_status is not None and archive_status not in ("OK", "MISSING_ARCHIVE"):
        archive_error = str(archive_status)
    elif (root / "research/index.sqlite3").is_file() and selected:
        query_sessions = [session_date_et] if session_date_et is not None else sorted({str(r["session_date_et"]) for r in rows if r.get("session_date_et")})
        try:
            with closing(ResearchArchive(root / "research", read_only=True)) as archive:
                envelopes = []
                if session_date_et is not None or want_ids is not None:
                    for sess in query_sessions:
                        envelopes.extend(archive.read_latest_records(dataset="flow_exit_observation", session_date_et=sess, latest_only=False))
                else:
                    envelopes = archive.read_latest_records(dataset="flow_exit_observation", latest_only=False)
                for env in envelopes:
                    payload = env.get("payload")
                    pid = payload.get("position_id") if isinstance(payload, dict) else None
                    if not isinstance(pid, str) or pid not in selected:
                        continue
                    try:
                        if instant(env.get("received_at_utc")) <= cutoff:
                            paths[pid].append(env)
                    except (ValueError, OverflowError):
                        invalid_paths.add(pid)
        except (sqlite3.Error, OSError, EOFError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            archive_error = _classify_archive_exception(exc)
    pairs = []
    daily = defaultdict(Counter)
    for row in rows:
        try:
            if archive_error is not None:
                raise ValueError(archive_error)
            if row["position_id"] in invalid_paths:
                raise ValueError("INVALID_OBSERVATION_TIME")
            pair = replay_pair(row, paths[row["position_id"]], legacy=legacy, target_version=target)
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
            reason_code = str(exc)
            missing[reason_code] += 1
            per_position_excluded[str(row["position_id"])] = reason_code
            continue
        pairs.append(pair)
        day = daily[pair["day"]]
        day["pairs"] += 1
        for arm in ("baseline", "o2"):
            for metric in ("net_usd", "stress_usd"):
                key = f"{arm}_{metric}"
                day[key] = round(day[key] + pair[arm][metric], 2)
        day["delta_usd"] = round(day["o2_net_usd"] - day["baseline_net_usd"], 2)
    out = dict(experiment=LEGACY_EXPERIMENT if legacy else EXPERIMENT, as_of_utc=cutoff.isoformat(), advisory_only=True,
               status="PARTIAL" if (missing or archive_error) else ("PAIRED" if pairs else "NO_SAMPLE"),
               strategy_version=target, other_version_skipped=skipped,
               closed_main=len(rows) + missing["INVALID_CLOSED_AT"], paired=len(pairs),
               excluded=missing, daily=daily, pairs=pairs,
               stress_extra_usd_per_contract=STRESS_USD_PER_CONTRACT,
               paired_delta_usd=round(sum(p["delta_usd"] for p in pairs), 2) if pairs else None)
    if archive_error is not None:
        out["archive_error"] = archive_error
    if include_per_position_excluded:
        out["per_position_excluded"] = per_position_excluded
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path("state"))
    parser.add_argument("--as-of", required=True, help="ISO-8601 with UTC offset")
    parser.add_argument("--legacy", action="store_true", help="replay only pre-ICT v1 observations")
    parser.add_argument("--strategy-version", default=None, help="explicit strategy version to replay (e.g. flow-gex-ict-1.2)")
    args = parser.parse_args()
    print(json.dumps(
        paired_report(args.state_dir, args.as_of, legacy=args.legacy, strategy_version=args.strategy_version),
        indent=2,
        allow_nan=False,
    ))


if __name__ == "__main__":
    main()
