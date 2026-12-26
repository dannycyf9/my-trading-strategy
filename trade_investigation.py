"""Causal per-trade timeline reconstruction, loss investigation & counterfactual evaluator."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import sqlite3
from typing import Any
from zoneinfo import ZoneInfo

import flow_o2_review as o2_rev
from trade_review_data import ResearchIndexReader, fmt_et_hms, parse_ts_strict, to_float

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _valid_pulse_quote(
    env: dict[str, Any],
    cutoff_utc: datetime,
    *,
    max_quote_age_sec: float = 15.0,
) -> tuple[bool, dict[str, Any] | None, str]:
    recv_dt = parse_ts_strict(env.get("received_at_utc"))
    payload = env.get("payload") if isinstance(env.get("payload"), dict) else {}
    q_dt = parse_ts_strict(payload.get("quoted_at") or env.get("event_at_utc"))
    if recv_dt is None or q_dt is None or recv_dt > cutoff_utc or q_dt > recv_dt:
        return False, None, "non_causal_or_missing_ts"
    if (recv_dt - q_dt).total_seconds() > max_quote_age_sec:
        return False, None, "stale_quote"
    bid_raw = payload.get("bid_usd") if payload.get("bid_usd") is not None else payload.get("bid")
    ask_raw = payload.get("ask_usd") if payload.get("ask_usd") is not None else payload.get("ask")
    bid = to_float(bid_raw)
    ask = to_float(ask_raw)
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return False, None, "non_positive_or_inverted"
    if payload.get("bid_size") is not None:
        bsize = to_float(payload.get("bid_size"))
        if bsize is None or bsize <= 0:
            return False, None, "zero_bid_size"
    mid = 0.5 * (bid + ask)
    spread_pct = (ask - bid) / mid if mid > 0 else 1.0
    if spread_pct > 0.15:
        return False, {"bid": bid, "ask": ask, "spread_pct": round(spread_pct, 4), "quoted_at_utc": q_dt.isoformat(), "received_at_utc": recv_dt.isoformat()}, "wide_spread"
    return True, {
        "record_key": env.get("record_key"),
        "quoted_at_utc": q_dt.isoformat(),
        "received_at_utc": recv_dt.isoformat(),
        "quoted_et": q_dt.astimezone(ET).strftime("%H:%M:%S.%f")[:-3],
        "received_et": recv_dt.astimezone(ET).strftime("%H:%M:%S.%f")[:-3],
        "bid": round(bid, 4),
        "ask": round(ask, 4),
        "spread_pct": round(spread_pct, 4),
    }, "ok"


def _run_flow_counterfactuals(
    state_dir: Path,
    trades: list[dict[str, Any]],
    session_date_et: str,
    cutoff_utc: datetime,
    *,
    archive_status: str | None = None,
) -> dict[str, Any]:
    """Run Flow O2 (+15%/+4%) & v2 ICT counterfactual evaluation grouped strictly by strategy_version."""
    closed_flow = [t for t in trades if t["engine"] == "flow" and t["status_as_of"] == "CLOSED"]
    if not closed_flow:
        return {"by_id": {}, "excluded_by_id": {}, "summary_by_version": {}, "warnings": []}

    by_ver_ids: dict[str, set[str]] = defaultdict(set)
    sessions_set = {session_date_et}
    for t in closed_flow:
        ver = str(t.get("strategy_version") or "flow-gex-1.0")
        by_ver_ids[ver].add(str(t["native_id"]))
        sd = t.get("raw_meta", {}).get("session_date_et")
        if sd:
            sessions_set.add(str(sd))

    sess_arg = session_date_et if len(sessions_set) == 1 else None
    by_id: dict[str, dict[str, Any]] = {}
    excluded_by_id: dict[str, str] = {}
    summary_by_version: dict[str, Any] = {}
    cf_warnings: list[str] = []

    flow_db = state_dir / "flow_book.sqlite3"
    if not flow_db.is_file():
        for t in closed_flow:
            excluded_by_id[t["native_id"]] = "MISSING_FLOW_DB"
        return {"by_id": by_id, "excluded_by_id": excluded_by_id, "summary_by_version": summary_by_version, "warnings": cf_warnings}

    for ver, pids in sorted(by_ver_ids.items()):
        is_legacy = ver == "flow-gex-1.0"
        try:
            rep = o2_rev.paired_report(
                state_dir,
                cutoff_utc.isoformat(),
                legacy=is_legacy,
                position_ids=pids,
                session_date_et=sess_arg,
                include_per_position_excluded=True,
                archive_status=archive_status,
            )
        except (sqlite3.Error, OSError, EOFError, ValueError) as exc:
            err_code = "ARCHIVE_READ_ERROR"
            for pid in pids:
                excluded_by_id[str(pid)] = err_code
            cf_warnings.append(f"Flow {ver} 反事实重放降级（{err_code}）：{str(exc)[:120]}")
            summary_by_version[ver] = {
                "experiment": o2_rev.LEGACY_EXPERIMENT if is_legacy else o2_rev.EXPERIMENT,
                "status": "PARTIAL",
                "archive_error": err_code,
                "eligible_closed": len(pids),
                "paired_count": 0,
                "winners_paired": 0,
                "losers_paired": 0,
                "o2_triggered_count": 0,
                "o2_winners_triggered": 0,
                "o2_losers_triggered": 0,
                "baseline_net_usd": None,
                "o2_net_usd": None,
                "o2_delta_usd": None,
                "stress_baseline_usd": None,
                "stress_o2_usd": None,
                "stress_delta_usd": None,
                "excluded_counts": {err_code: len(pids)},
                "ict_enabled_count": sum(1 for t in closed_flow if str(t.get("strategy_version") or "flow-gex-1.0") == ver and t.get("ict_enabled")),
                "ict_ready_count": 0,
                "ict_triggered_count": 0,
                "ict_no_valid_obs_count": 0,
                "ict_status_counts": {},
            }
            continue

        if rep.get("archive_error"):
            cf_warnings.append(f"Flow {ver} 反事实归档降级（{rep['archive_error']}），相关仓位已标为排除")

        ver_pairs = rep.get("pairs") or []
        per_excl = rep.get("per_position_excluded") or {}
        for p in ver_pairs:
            by_id[str(p["position_id"])] = {**p, "experiment": rep["experiment"], "strategy_version": ver}
        for pid, rsn in per_excl.items():
            excluded_by_id[str(pid)] = str(rsn)

        triggered_o2 = [p for p in ver_pairs if (p.get("o2") or {}).get("reason") == "O2_PROTECTION"]
        win_pairs = [p for p in ver_pairs if p["baseline"]["net_usd"] > 0]
        loss_pairs = [p for p in ver_pairs if p["baseline"]["net_usd"] < 0]
        ict_status_counts: Counter[str] = Counter()
        ict_ready_count = 0
        ict_no_valid_count = 0
        for p in ver_pairs:
            st_map = p.get("ict_window_status") or {}
            for k, v in st_map.items():
                ict_status_counts[str(k)] += int(v)
            if not is_legacy:
                if int(st_map.get("READY", 0)) > 0:
                    ict_ready_count += 1
                else:
                    ict_no_valid_count += 1
        summary_by_version[ver] = {
            "experiment": rep["experiment"],
            "status": rep["status"],
            "archive_error": rep.get("archive_error"),
            "eligible_closed": len(pids),
            "paired_count": len(ver_pairs),
            "winners_paired": len(win_pairs),
            "losers_paired": len(loss_pairs),
            "o2_triggered_count": len(triggered_o2),
            "o2_winners_triggered": sum(1 for p in triggered_o2 if p["baseline"]["net_usd"] > 0),
            "o2_losers_triggered": sum(1 for p in triggered_o2 if p["baseline"]["net_usd"] < 0),
            "baseline_net_usd": round(sum(p["baseline"]["net_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "o2_net_usd": round(sum(p["o2"]["net_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "o2_delta_usd": round(sum(p["delta_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "stress_baseline_usd": round(sum(p["baseline"]["stress_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "stress_o2_usd": round(sum(p["o2"]["stress_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "stress_delta_usd": round(sum(p["o2"]["stress_usd"] - p["baseline"]["stress_usd"] for p in ver_pairs), 2) if ver_pairs else None,
            "excluded_counts": dict(rep.get("excluded") or {}),
            "ict_enabled_count": sum(1 for t in closed_flow if str(t.get("strategy_version") or "flow-gex-1.0") == ver and t.get("ict_enabled")),
            "ict_ready_count": ict_ready_count,
            "ict_triggered_count": sum(1 for p in ver_pairs if p.get("ict_shadow") is not None),
            "ict_no_valid_obs_count": ict_no_valid_count,
            "ict_status_counts": dict(ict_status_counts),
        }

    return {"by_id": by_id, "excluded_by_id": excluded_by_id, "summary_by_version": summary_by_version, "warnings": cf_warnings}


def _inspect_pulse_archive(
    reader: ResearchIndexReader,
    trade: dict[str, Any],
    cutoff_utc: datetime,
    stream_anomalies: list[dict[str, Any]],
) -> dict[str, Any]:
    opened_utc = parse_ts_strict(trade["raw_meta"].get("opened_at_utc"))
    closed_utc = parse_ts_strict(trade["raw_meta"].get("closed_at_utc")) or cutoff_utc
    if opened_utc is None or reader.conn is None:
        return {"quotes": [], "ticks": [], "bad_quotes": 0, "anomalies": [], "entry_spot_obs": None, "exit_spot_obs": None}

    q_start = opened_utc - timedelta(seconds=60)
    q_end = min(cutoff_utc, closed_utc + timedelta(seconds=60))
    sym = trade["legs"][0]["symbol"] if trade["legs"] else ""
    sess = trade["raw_meta"].get("session_date_et") or parse_ts_strict(trade["entry"]["decided_at"]).astimezone(ET).date().isoformat()
    sess_list = sorted({sess, closed_utc.astimezone(ET).date().isoformat()})

    raw_quotes: list[dict[str, Any]] = []
    raw_ticks: list[dict[str, Any]] = []
    win_anoms: list[dict[str, Any]] = []
    edge_windows = [
        (opened_utc - timedelta(seconds=15), opened_utc + timedelta(seconds=15)),
        (closed_utc - timedelta(seconds=35), closed_utc + timedelta(seconds=15)),
    ]
    total_indexed_quotes = 0
    display_sampling_modes: list[str] = []
    hold_integrity_flags: list[str] = []
    bg_integrity_flags: list[str] = []
    from trade_review_data import envelope_coalescing_overlaps_window
    for sd in sess_list:
        if sym:
            qs, q_meta = reader.query_records_sampled(
                dataset="pulse_option_quote",
                session_date_et=sd,
                cutoff_utc=cutoff_utc,
                ticker=sym,
                start_utc=q_start,
                end_utc=q_end,
                max_shards_edge_sample=400,
                edge_windows_utc=edge_windows,
                interior_bucket_seconds=2,
            )
            raw_quotes.extend(qs)
            total_indexed_quotes += int(q_meta.get("total_indexed_rows") or len(qs))
            display_sampling_modes.append(str(q_meta.get("sampling_mode") or "FULL"))
            if hasattr(reader, "has_sampling_interval_in_window"):
                si_hold = reader.has_sampling_interval_in_window(
                    dataset="pulse_option_quote",
                    session_date_et=sd,
                    ticker=sym,
                    start_utc=opened_utc,
                    end_utc=closed_utc,
                    cutoff_utc=cutoff_utc,
                )
                if si_hold is None:
                    hold_integrity_flags.append("SAMPLING_CHECK_UNAVAILABLE")
                elif si_hold is True:
                    hold_integrity_flags.append("COALESCED_IN_HOLD")
                si_bg = reader.has_sampling_interval_in_window(
                    dataset="pulse_option_quote",
                    session_date_et=sd,
                    ticker=sym,
                    start_utc=q_start,
                    end_utc=q_end,
                    cutoff_utc=cutoff_utc,
                )
                if si_bg is None:
                    bg_integrity_flags.append("SAMPLING_CHECK_UNAVAILABLE")
                elif si_bg is True:
                    bg_integrity_flags.append("COALESCED_IN_BACKGROUND")
            if any(envelope_coalescing_overlaps_window(e, opened_utc, closed_utc) for e in qs):
                hold_integrity_flags.append("COALESCED_IN_HOLD")
            if any(envelope_coalescing_overlaps_window(e, q_start, q_end) for e in qs):
                bg_integrity_flags.append("COALESCED_IN_BACKGROUND")
        raw_ticks.extend(reader.query_records(dataset="pulse_index_tick", session_date_et=sd, cutoff_utc=cutoff_utc, ticker="SPX", start_utc=q_start, end_utc=q_end))
        win_anoms.extend(reader.query_stream_anomalies_window(session_date_et=sd, start_utc=q_start, end_utc=q_end, cutoff_utc=cutoff_utc))

    display_sampling = next((m for m in display_sampling_modes if m != "FULL"), "FULL")
    hold_integrity = (
        "SAMPLING_CHECK_UNAVAILABLE" if "SAMPLING_CHECK_UNAVAILABLE" in hold_integrity_flags
        else ("COALESCED_IN_HOLD" if "COALESCED_IN_HOLD" in hold_integrity_flags else "TICK_COMPLETE")
    )
    bg_integrity = (
        "SAMPLING_CHECK_UNAVAILABLE" if "SAMPLING_CHECK_UNAVAILABLE" in bg_integrity_flags
        else ("COALESCED_IN_BACKGROUND" if "COALESCED_IN_BACKGROUND" in bg_integrity_flags else "TICK_COMPLETE")
    )
    quote_sampling = hold_integrity if hold_integrity != "TICK_COMPLETE" else display_sampling
    if not win_anoms:
        for a in stream_anomalies:
            at = parse_ts_strict(a.get("recorded_at_utc"))
            if at and q_start <= at <= q_end:
                win_anoms.append(a)

    valid_quotes: list[dict[str, Any]] = []
    rejected_quotes = 0
    for env in raw_quotes:
        ok, item, _why = _valid_pulse_quote(env, cutoff_utc)
        if ok and item is not None:
            valid_quotes.append(item)
        else:
            rejected_quotes += 1

    ticks_clean: list[dict[str, Any]] = []
    for env in raw_ticks:
        recv = parse_ts_strict(env.get("received_at_utc"))
        payload = env.get("payload") if isinstance(env.get("payload"), dict) else {}
        ev = parse_ts_strict(payload.get("ts") or env.get("event_at_utc"))
        px = to_float(payload.get("price_usd") or payload.get("spot_usd") or payload.get("price"))
        if recv and ev and recv <= cutoff_utc and ev <= recv and px is not None and px > 0:
            ticks_clean.append({"ts_utc": ev.isoformat(), "received_utc": recv.isoformat(), "spot": px})

    return {
        "quotes": valid_quotes,
        "bad_quotes": rejected_quotes,
        "ticks": ticks_clean,
        "anomalies": win_anoms[:10],
        "quote_sampling": quote_sampling,
        "display_sampling_mode": display_sampling,
        "hold_window_integrity": hold_integrity,
        "background_window_integrity": bg_integrity,
        "total_indexed_quotes": total_indexed_quotes,
    }


def _analyze_pulse_timeline(
    trade: dict[str, Any],
    pulse_ev: dict[str, Any],
) -> dict[str, Any]:
    """Build dual-clock observations strictly within holding window [opened_at, closed_at] without fabricating fills."""
    all_quotes = pulse_ev["quotes"]
    entry_px = to_float(trade["entry"].get("option_or_spread_price"))
    exit_px = to_float((trade.get("exit") or {}).get("option_or_spread_price"))
    close_dt = parse_ts_strict(trade["raw_meta"].get("closed_at_utc"))
    opened_dt = parse_ts_strict(trade["raw_meta"].get("opened_at_utc"))
    soft_stop_pct = to_float(trade["entry"].get("risk_plan", {}).get("initial_soft_stop_pct")) or -22.0
    reason_up = str(((trade.get("exit") or {}).get("reason_code")) or "").upper()

    # Strictly filter holding-window quotes: opened_dt <= quoted_at <= received_at <= closed_dt
    hold_quotes: list[dict[str, Any]] = []
    if opened_dt is not None and close_dt is not None:
        for q in all_quotes:
            q_dt = parse_ts_strict(q["quoted_at_utc"])
            r_dt = parse_ts_strict(q["received_at_utc"])
            if q_dt is not None and r_dt is not None and opened_dt <= q_dt <= r_dt <= close_dt:
                hold_quotes.append(q)

    obs_peak_bid = max((q["bid"] for q in hold_quotes), default=None) if hold_quotes else None
    obs_min_bid = min((q["bid"] for q in hold_quotes), default=None) if hold_quotes else None
    stop_ref_px = round(entry_px * (1.0 + soft_stop_pct / 100.0), 4) if entry_px else None

    first_breach = None
    if stop_ref_px is not None:
        for q in hold_quotes:
            if q["bid"] <= stop_ref_px:
                first_breach = q
                break

    pre_exit_quotes = []
    if close_dt is not None:
        for q in hold_quotes:
            r_dt = parse_ts_strict(q["received_at_utc"])
            if r_dt is not None and 0 <= (close_dt - r_dt).total_seconds() <= 30.0:
                pre_exit_quotes.append(q)

    # Check if an earlier higher bid appeared near trailing exit strictly inside holding window
    earlier_higher_bid = None
    if exit_px is not None and close_dt is not None and ("TRAILING" in reason_up or "BREAKEVEN" in reason_up):
        cands = [q for q in pre_exit_quotes if q["bid"] > exit_px + 0.05]
        if cands:
            earlier_higher_bid = cands[0]

    return {
        "valid_quotes_count": len(hold_quotes),
        "background_quotes_count": len(all_quotes),
        "bad_or_wide_quotes_count": pulse_ev["bad_quotes"],
        "quote_sampling": pulse_ev.get("quote_sampling") or "FULL",
        "display_sampling_mode": pulse_ev.get("display_sampling_mode") or "FULL",
        "hold_window_integrity": pulse_ev.get("hold_window_integrity") or "TICK_COMPLETE",
        "background_window_integrity": pulse_ev.get("background_window_integrity") or "TICK_COMPLETE",
        "total_indexed_quotes": int(pulse_ev.get("total_indexed_quotes") or len(all_quotes)),
        "ticks_count": len(pulse_ev["ticks"]),
        "stream_anomalies_in_window": len(pulse_ev["anomalies"]),
        "observed_peak_bid": obs_peak_bid,
        "observed_min_bid": obs_min_bid,
        "stop_ref_px": stop_ref_px,
        "first_stop_breach_observed": first_breach,
        "earlier_higher_bid_observed": earlier_higher_bid,
        "pre_exit_quotes": pre_exit_quotes[-6:],
    }


def _spot_direction_evidence(trade: dict[str, Any]) -> tuple[str | None, str]:
    """Return ('ADVERSE'|'FAVORABLE'|'FLAT'|None, description) purely from recorded entry/exit spot."""
    en_s = to_float(trade["entry"].get("spot"))
    ex_s = to_float((trade.get("exit") or {}).get("spot"))
    if en_s is None or ex_s is None or en_s <= 0:
        return None, "缺少可对比的入场/出场现货点位"
    diff = round(ex_s - en_s, 2)
    pct = (ex_s / en_s - 1.0) * 100.0
    dir_u = str(trade.get("direction") or "").upper()
    is_bull = dir_u in ("BULL", "CALL", "C", "PUT_CREDIT")
    is_bear = dir_u in ("BEAR", "PUT", "P", "CALL_CREDIT")
    if abs(diff) < 0.05:
        return "FLAT", f"标的现货基本持平（{en_s:.2f} → {ex_s:.2f}，{diff:+.2f}）"
    if (is_bull and diff < 0) or (is_bear and diff > 0):
        return "ADVERSE", f"标的逆向移动 {abs(diff):.2f} 点（{en_s:.2f} → {ex_s:.2f}，{pct:+.2f}%）"
    if (is_bull and diff > 0) or (is_bear and diff < 0):
        return "FAVORABLE", f"标的顺向移动 {abs(diff):.2f} 点（{en_s:.2f} → {ex_s:.2f}，{pct:+.2f}%）"
    return None, f"现货变化 {en_s:.2f} → {ex_s:.2f}"


def _build_flow_o2_alternative(trade: dict[str, Any], flow_cf: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    nid = str(trade["native_id"])
    ver = str(trade.get("strategy_version") or "flow-gex-1.0")
    pair = flow_cf["by_id"].get(nid)
    excl = flow_cf["excluded_by_id"].get(nid)
    alts: list[dict[str, Any]] = []

    if pair is not None:
        o2 = pair["o2"]
        base = pair["baseline"]
        delta = round(float(o2["net_usd"]) - float(base["net_usd"]), 2)
        triggered = o2["reason"] == "O2_PROTECTION"
        alts.append({
            "rule_id": pair["experiment"],
            "rule_version": ver,
            "registered_at": "ADR-015 / ADR-017",
            "cutoff": trade["raw_meta"].get("closed_at_utc"),
            "baseline_reproduced": True,
            "triggered": triggered,
            "first_action_at": o2["at"],
            "quote_at": o2["at"],
            "price": o2["bid"],
            "qty": trade["quantity"],
            "net_usd": o2["net_usd"],
            "baseline_net_usd": base["net_usd"],
            "delta_usd": delta,
            "stress_net_usd": o2["stress_usd"],
            "stress_baseline_usd": base["stress_usd"],
            "status": "TRIGGERED" if triggered else "NO_TRIGGER",
            "excluded_reason": None,
            "evidence_refs": [f"flow_exit_observation:{nid}:{pair['marks']}marks"],
            "ict_window_status": dict(pair.get("ict_window_status") or {}) if ver != "flow-gex-1.0" else None,
            "ict_shadow": pair.get("ict_shadow") if ver != "flow-gex-1.0" else None,
            "ict_delta_usd": pair.get("ict_delta_usd") if ver != "flow-gex-1.0" else None,
        })
        if ver != "flow-gex-1.0":
            ict_cov = {str(k): int(v) for k, v in (pair.get("ict_window_status") or {}).items()}
            ready_n = int(ict_cov.get("READY", 0))
            sh = pair.get("ict_shadow")
            if sh is not None:
                ict_delta = pair.get("ict_delta_usd")
                alts.append({
                    "rule_id": "flow-ict-exhaustion-v2",
                    "rule_version": ver,
                    "registered_at": "ADR-015 / ADR-017",
                    "cutoff": trade["raw_meta"].get("closed_at_utc"),
                    "baseline_reproduced": True,
                    "triggered": True,
                    "ict_sampling_status": "READY_TRIGGERED",
                    "trigger_reason": sh.get("reason"),
                    "first_action_at": sh.get("at"),
                    "quote_at": sh.get("at"),
                    "price": sh.get("bid"),
                    "qty": trade["quantity"],
                    "net_usd": sh.get("net_usd"),
                    "baseline_net_usd": base["net_usd"],
                    "delta_usd": float(ict_delta) if ict_delta is not None else round(float(sh["net_usd"]) - float(base["net_usd"]), 2),
                    "stress_net_usd": sh.get("stress_usd"),
                    "stress_baseline_usd": base["stress_usd"],
                    "status": "TRIGGERED",
                    "excluded_reason": None,
                    "coverage": ict_cov,
                    "evidence_refs": [f"flow_exit_observation:{nid}:{pair['marks']}marks"],
                })
            elif ready_n > 0:
                alts.append({
                    "rule_id": "flow-ict-exhaustion-v2",
                    "rule_version": ver,
                    "registered_at": "ADR-015 / ADR-017",
                    "cutoff": trade["raw_meta"].get("closed_at_utc"),
                    "baseline_reproduced": True,
                    "triggered": False,
                    "ict_sampling_status": "READY_NO_SIGNAL",
                    "first_action_at": None,
                    "quote_at": None,
                    "price": None,
                    "qty": trade["quantity"],
                    "net_usd": base["net_usd"],
                    "baseline_net_usd": base["net_usd"],
                    "delta_usd": 0.0,
                    "stress_net_usd": base["stress_usd"],
                    "stress_baseline_usd": base["stress_usd"],
                    "status": "NO_TRIGGER",
                    "excluded_reason": None,
                    "coverage": ict_cov,
                    "evidence_refs": [f"flow_exit_observation:{nid}:{pair['marks']}marks"],
                })
            else:
                actionable = {k: v for k, v in ict_cov.items() if k not in ("NOT_ELIGIBLE", "PENDING", "EXPIRED")}
                pool = actionable or ict_cov
                dom_status = max(pool.items(), key=lambda kv: (kv[1], kv[0]))[0] if pool else "NO_READY_FRAMES"
                cov_desc = ", ".join(f"{k}:{v}" for k, v in sorted(ict_cov.items())) or "NO_READY_FRAMES"
                alts.append({
                    "rule_id": "flow-ict-exhaustion-v2",
                    "rule_version": ver,
                    "registered_at": "ADR-015 / ADR-017",
                    "cutoff": trade["raw_meta"].get("closed_at_utc"),
                    "baseline_reproduced": True,
                    "triggered": False,
                    "ict_sampling_status": dom_status,
                    "first_action_at": None,
                    "quote_at": None,
                    "price": None,
                    "qty": trade["quantity"],
                    "net_usd": None,
                    "baseline_net_usd": base["net_usd"],
                    "delta_usd": None,
                    "stress_net_usd": None,
                    "stress_baseline_usd": base["stress_usd"],
                    "status": "UNKNOWN_NO_VALID_OBSERVATION",
                    "excluded_reason": cov_desc,
                    "coverage": ict_cov,
                    "evidence_refs": [],
                })
    elif excl is not None:
        alts.append({
            "rule_id": o2_rev.LEGACY_EXPERIMENT if ver == "flow-gex-1.0" else o2_rev.EXPERIMENT,
            "rule_version": ver,
            "registered_at": "ADR-015 / ADR-017",
            "cutoff": trade["raw_meta"].get("closed_at_utc"),
            "baseline_reproduced": False,
            "triggered": False,
            "first_action_at": None,
            "quote_at": None,
            "price": None,
            "qty": trade["quantity"],
            "net_usd": None,
            "baseline_net_usd": trade.get("net_usd"),
            "delta_usd": None,
            "stress_net_usd": None,
            "status": "EXCLUDED",
            "excluded_reason": excl,
            "evidence_refs": [],
            "ict_window_status": None,
            "ict_shadow": None,
            "ict_delta_usd": None,
        })
    return alts, pair


def _investigate_trade(
    trade: dict[str, Any],
    *,
    flow_cf: dict[str, Any],
    pulse_obs: dict[str, Any] | None,
    stream_anomalies: list[dict[str, Any]],
    archive_gaps: list[dict[str, Any]],
) -> dict[str, Any]:
    """Produce structured Investigation for every trade (deep root-cause + avoidability on losses)."""
    engine = trade["engine"]
    net = trade.get("net_usd")
    gross = trade["costs"].get("gross_usd")
    fees = trade["costs"].get("fees_usd")
    exit_b = trade.get("exit") or {}
    exit_reason = str(exit_b.get("reason_code") or "")
    exit_up = exit_reason.upper()
    path = trade.get("path") or {}
    peak_roi = to_float(path.get("peak_roi_pct"))
    peak_opt = to_float(path.get("peak_option_price"))
    entry_px = to_float(trade["entry"].get("option_or_spread_price"))
    exit_px = to_float(exit_b.get("option_or_spread_price"))

    verified_facts: list[str] = []
    contributing: list[str] = []
    unknowns: list[str] = []
    alternatives: list[dict[str, Any]] = []
    evidence_grade = "C_LEDGER_ONLY"

    cost_only = bool(gross is not None and fees is not None and abs(gross) < 0.005 and fees > 0 and net is not None and net < 0)
    recon_status = trade["reconciliation"]["status"]

    if trade["entry"].get("option_or_spread_price") is not None:
        verified_facts.append(
            f"入场 {fmt_et_hms(trade['entry'].get('decided_at')) or 'N/A'} ET @ {trade['entry']['option_or_spread_price']}"
            + (f"（标的 {trade['entry']['spot']:.2f}）" if trade["entry"].get("spot") is not None else "（入场标的现货未记录）")
        )
    if exit_b:
        verified_facts.append(
            f"退出 {fmt_et_hms(exit_b.get('decided_at')) or 'N/A'} ET @ {exit_px}｜原策略退出原因：{exit_reason or 'UNKNOWN'}"
            + (f"（标的 {exit_b['spot']:.2f}）" if exit_b.get("spot") is not None else "")
        )
    if gross is not None and fees is not None and net is not None:
        verified_facts.append(f"账面毛损益 {gross:+.2f}，双边费用 {fees:.2f}，净损益 {net:+.2f}（对账状态：{recon_status}）")

    # Engine-specific timeline & counterfactual attachment
    pair_info = None
    if engine == "flow":
        alts, pair_info = _build_flow_o2_alternative(trade, flow_cf)
        alternatives.extend(alts)
        if pair_info is not None:
            evidence_grade = "A_REPRODUCED"
            verified_facts.append(f"O2 路径校验通过（{pair_info['marks']} 帧 1m 盯市；wide_holds={pair_info['wide_holds']}）")
        elif trade["status_as_of"] == "CLOSED":
            excl = flow_cf["excluded_by_id"].get(str(trade["native_id"]))
            unknowns.append(f"Flow 闭环路径未配对（{excl or 'NO_ARCHIVE'}）")
        ict_alt_pre = next((a for a in alts if a.get("rule_id") == "flow-ict-exhaustion-v2"), None)
        if trade.get("strategy_version") == "flow-gex-1.0":
            unknowns.append("旧版 Flow v1 未接入正股 ICT 观察，无法判断当时正股是否衰竭")
        elif ict_alt_pre is not None:
            if ict_alt_pre["status"] == "UNKNOWN_NO_VALID_OBSERVATION":
                unknowns.append(
                    f"ICT 正股窗口无有效观测（{ict_alt_pre.get('ict_sampling_status')}；{ict_alt_pre.get('excluded_reason')}），不推论正股衰竭"
                )
            elif ict_alt_pre["status"] == "EXCLUDED":
                unknowns.append(f"ICT 观察路径未配对（{ict_alt_pre.get('excluded_reason')}）")
        elif not trade.get("ict_enabled"):
            unknowns.append("当前会话未开启 --ict-shadow-rest，正股 ICT 窗口状态为 DISABLED")
        unknowns.append("缺少同步下单标的现货与期权 IV/Greeks 快照，暂不可分解 Delta/Vega/Theta 归因")

    elif engine == "pulse_t3" and pulse_obs is not None:
        pt = pulse_obs
        hold_integ = pt.get("hold_window_integrity") or "TICK_COMPLETE"
        disp_mode = pt.get("display_sampling_mode") or "FULL"
        is_hold_unverified = hold_integ != "TICK_COMPLETE"
        is_sampled = is_hold_unverified or (disp_mode != "FULL")
        if pt["valid_quotes_count"] > 0:
            evidence_grade = "B_PARTIAL_QUOTES"
            notes_parts: list[str] = []
            if hold_integ == "COALESCED_IN_HOLD":
                notes_parts.append("持仓窗口存在合流抑制，非逐笔完整")
            elif hold_integ == "SAMPLING_CHECK_UNAVAILABLE":
                notes_parts.append("持仓窗口采样完整性检查不可用")
            if disp_mode != "FULL":
                notes_parts.append(f"展示抽样={disp_mode}，索引共 {pt.get('total_indexed_quotes')} 条，边界全量+中段 2s 抽样")
            sample_note = f"（{'；'.join(notes_parts)}）" if notes_parts else ""
            verified_facts.append(
                f"持仓区间 [opened, closed] 内归档捕获 {pt['valid_quotes_count']} 条合法双边报价{sample_note}（点差<=15%/报价年龄<=15s；另有 {pt['bad_or_wide_quotes_count']} 条过滤），"
                f"持仓内观测最低/最高 Bid = {pt['observed_min_bid']} / {pt['observed_peak_bid']}（账本峰值价 {peak_opt}）"
            )
        elif pt.get("background_quotes_count", 0) > 0:
            unknowns.append("研究归档仅含持仓前后背景报价，持仓区间 [opened, closed] 内缺少有效 pulse_option_quote")
        else:
            unknowns.append("研究归档缺少持仓窗口内有效的 pulse_option_quote")
        if pt["first_stop_breach_observed"] is not None:
            fb = pt["first_stop_breach_observed"]
            prefix = "不完整/抽样观测（不代表逐笔首次）" if is_sampled else "市场观察：首个"
            verified_facts.append(
                f"{prefix} <= 初始止损参考价 ${pt['stop_ref_px']} 的双边报价出现于 {fb['received_et']} ET（Bid ${fb['bid']} / Ask ${fb['ask']}）"
            )
        if pt["earlier_higher_bid_observed"] is not None:
            eb = pt["earlier_higher_bid_observed"]
            prefix = "不完整/抽样观测（不代表逐笔首次）" if is_sampled else "市场观察"
            verified_facts.append(
                f"{prefix}：持仓内退出前约 <=30s 于 {eb['received_et']} ET 曾有更高双边报价 Bid ${eb['bid']} / Ask ${eb['ask']}"
            )
        unknowns.append("Pulse 档案未逐 tick 记录策略评估时刻（evaluated_at）、当时移动止盈线与确认计数，无法确认高/低高频报价是否已被策略检查消费")
        alternatives.append({
            "rule_id": "pulse-t3-timing-counterfactual",
            "rule_version": "pulse-t3",
            "registered_at": "ADR / ARCHITECTURE §4.1",
            "cutoff": trade["raw_meta"].get("closed_at_utc"),
            "baseline_reproduced": False,
            "triggered": False,
            "first_action_at": None,
            "quote_at": None,
            "price": None,
            "qty": trade["quantity"],
            "net_usd": None,
            "baseline_net_usd": net,
            "delta_usd": None,
            "stress_net_usd": None,
            "status": "INSUFFICIENT_EVIDENCE",
            "excluded_reason": "MISSING_EVALUATED_AT_AND_STATE_SNAPSHOT",
            "evidence_refs": [q["record_key"] for q in pt["pre_exit_quotes"][-3:] if q.get("record_key")],
        })

    elif engine == "spx_vertical":
        if trade["status_as_of"] == "CLOSED":
            evidence_grade = "B_PARTIAL_QUOTES" if recon_status == "RECONCILED" else "C_LEDGER_ONLY"
        if exit_b and exit_b.get("spot") is None:
            unknowns.append("SPX 平仓瞬间对应现货未在账本单独核实（仅记录了回购借方与信用收支）")

    elif engine == "gex_buyer":
        if recon_status == "PARTIAL_EVENTS_MISSING":
            unknowns.append("曾部分减仓但缺失完整 SHADOW_SCALE_OUT 审计事件，单批价格与时点待核")
        unknowns.append("缺少完整 1m 标的点位与 IV/Delta 时点序列")

    # Open or unresolved trades don't emit loss-cause conclusions
    if trade["status_as_of"] != "CLOSED":
        return {
            "is_loss": False,
            "verified_facts": verified_facts,
            "exit_mechanism": trade["status_as_of"],
            "loss_components": {"gross_usd": gross, "fees_usd": fees, "net_usd": net, "cost_only": False},
            "primary_candidate": "OPEN_OR_UNRESOLVED",
            "contributing_factors": [],
            "unknowns": unknowns,
            "evidence_grade": evidence_grade,
            "alternatives": alternatives,
            "avoidability": "未平仓/状态待核",
            "next_check": "核查实时监控状态与最新有效报价，不自动平仓。",
        }

    is_loss = net is not None and net < 0
    if not is_loss:
        return {
            "is_loss": False,
            "verified_facts": verified_facts,
            "exit_mechanism": exit_reason or "CLOSED",
            "loss_components": {"gross_usd": gross, "fees_usd": fees, "net_usd": net, "cost_only": False},
            "primary_candidate": "PROFITABLE_OR_BREAKEVEN",
            "contributing_factors": [],
            "unknowns": unknowns,
            "evidence_grade": evidence_grade,
            "alternatives": alternatives,
            "avoidability": "盈利单（仅统计对照覆盖与潜在受损）",
            "next_check": "继续纳入样本外对比，核查替代规则是否误伤该笔盈利。",
        }

    # --- Per-Loss Hierarchical Root Cause Classification ---
    spot_dir, spot_msg = _spot_direction_evidence(trade)
    if spot_dir is not None:
        verified_facts.append(spot_msg)

    primary = "UNVERIFIED"
    avoidability = "证据不足"
    next_check = "补充逐分钟报价与同步现货快照后再作对比。"

    # Check Flow O2 & ICT alternatives
    o2_alt = next((a for a in alternatives if a.get("rule_id") in (o2_rev.LEGACY_EXPERIMENT, o2_rev.EXPERIMENT)), None)
    ict_alt = next((a for a in alternatives if a.get("rule_id") == "flow-ict-exhaustion-v2"), None)

    if recon_status in ("RECONCILIATION_FAILED", "QUANTITY_CONFLICT"):
        primary = "DATA_FAULT"
        contributing.append(trade["reconciliation"]["reason"] or f"账本对账异常（{recon_status}）")
    elif cost_only:
        primary = "COST_ONLY"
        contributing.append(f"买卖价相等（毛盈亏 $0.00），净亏全部来自手续费 ${fees:.2f}")
        next_check = "检查入场 Ask 买入、平仓同价退出的频率与手续费拖累。"
    elif peak_roi is not None and peak_roi >= 10.0:
        if "TRAILING" in exit_up or "BREAKEVEN" in exit_up or "SPOT_PROFIT" in exit_up:
            primary = "PROFIT_GIVEBACK"
            contributing.append(f"账面峰值浮盈 +{peak_roi:.2f}%，触发 {exit_reason} 后回吐转亏")
        elif peak_roi >= 15.0 or (o2_alt and o2_alt.get("triggered")):
            primary = "PROFIT_GIVEBACK"
            contributing.append(f"账面最高浮盈 +{peak_roi:.2f}%，未触达原止盈线并回吐至净亏")

    if primary == "UNVERIFIED":
        if any(k in exit_up for k in ("URGENT", "DATA_FAILURE", "BAD_QUOTE", "NO_QUOTE")):
            primary = "DATA_FAULT"
        elif spot_dir == "ADVERSE" and any(k in exit_up for k in ("INITIAL_STOP", "HARD_STOP", "SPOT_STOP", "RATCHET_SOFT_STOP", "LOSS_LIMIT")):
            primary = "DIRECTION_WRONG"
            contributing.append(f"{spot_msg}；触发 {exit_reason}")
        elif spot_dir == "ADVERSE":
            primary = "DIRECTION_WRONG"
            contributing.append(spot_msg)
        elif engine == "pulse_t3" and to_float(trade["raw_meta"].get("z_vwap")) is not None and abs(float(trade["raw_meta"]["z_vwap"])) > 1.0:
            primary = "BAD_REGIME_ENTRY"
            contributing.append(f"入场 z_vwap={float(trade['raw_meta']['z_vwap']):+.2f}σ 偏离较大")
        elif engine == "flow":
            if peak_roi is not None and peak_roi <= 5.0:
                contributing.append(f"全持仓账面峰值仅 +{peak_roi:.2f}%，入场后未形成有效正波段")
                unknowns.append("缺正股同步走势，无法确认是否因标的逆向、IV 回落或时间衰减导致亏损")
            primary = "UNVERIFIED"

    # Evaluate Avoidability strictly across all reproducible alternatives (O2 & ICT independently)
    flow_rules = [a for a in (o2_alt, ict_alt) if a is not None]
    if flow_rules:
        trig_rules = [a for a in flow_rules if a["status"] == "TRIGGERED" and a.get("net_usd") is not None]
        replayed_rules = [a for a in flow_rules if a["status"] in ("TRIGGERED", "NO_TRIGGER")]
        if trig_rules:
            best = max(trig_rules, key=lambda a: float(a.get("delta_usd") if a.get("delta_usd") is not None else -1e12))
            best_net = float(best["net_usd"])
            best_delta = float(best.get("delta_usd") or 0.0)
            if best_net >= 0:
                avoidability = "替代规则可避免"
            elif best_delta > 0:
                avoidability = "替代规则可减亏"
            else:
                avoidability = "测试的规则无改善"
            next_check = (
                f"已重放 {best['rule_id']}（净差 {best_delta:+.2f}，加压 $10/张后 {best['stress_net_usd']:+.2f}）；"
                "需在含盈利单的全部样本上继续观察。"
            )
        elif replayed_rules:
            avoidability = "测试的规则无改善"
            if ict_alt is not None and ict_alt["status"] == "UNKNOWN_NO_VALID_OBSERVATION":
                next_check = (
                    f"O2 (+15%/+4%) 未触发；ICT 窗口无有效观测（{ict_alt.get('excluded_reason')}），"
                    "后续结合 GEX 路径与正股走势分层验证。"
                )
            elif ict_alt is not None and ict_alt["status"] == "NO_TRIGGER":
                next_check = "O2 (+15%/+4%) 与 ICT 衰竭规则均已重放且未触发，需另寻入场/止损假设验证。"
            else:
                next_check = "O2 (+15%/+4%) 在本路径未触发，后续结合 GEX 路径厚/薄与正股走势分层验证入场。"
        else:
            avoidability = "证据不足"
            excl_parts = [f"{a['rule_id']}:{a.get('excluded_reason')}" for a in flow_rules if a.get("excluded_reason")]
            next_check = f"补齐可重放闭环路径（{'; '.join(excl_parts) or 'NO_ARCHIVE'}）。"
    elif engine == "pulse_t3":
        avoidability = "证据不足"
        if pulse_obs and pulse_obs.get("earlier_higher_bid_observed"):
            next_check = "在 Pulse 档案中补齐逐 tick evaluated_at、保护线阈值与确认计数，验证高频候选窗是否可执行。"
        elif pulse_obs and pulse_obs.get("first_stop_breach_observed"):
            next_check = "在 Pulse 档案中记录每次 15s 盯市消费的报价与 2-tick 确认计数，核对信号触发到退出的实际延迟。"
        else:
            next_check = "补充 Pulse 持仓期间完整报价与策略状态快照。"

    return {
        "is_loss": True,
        "verified_facts": verified_facts,
        "exit_mechanism": exit_reason or "CLOSED",
        "loss_components": {"gross_usd": gross, "fees_usd": fees, "net_usd": net, "cost_only": cost_only},
        "primary_candidate": primary,
        "contributing_factors": contributing,
        "unknowns": unknowns,
        "evidence_grade": evidence_grade,
        "alternatives": alternatives,
        "avoidability": avoidability,
        "next_check": next_check,
    }


def investigate_session_snapshot(snapshot: dict[str, Any], *, state_dir: Path | str) -> dict[str, Any]:
    """Attach timelines, per-loss investigations & counterfactual coverage to normalized snapshot."""
    state_root = Path(state_dir)
    cutoff_utc = parse_ts_strict(snapshot["cutoff_utc"])
    assert cutoff_utc is not None
    session_date_et = snapshot["session_date_et"]
    trades = snapshot["trades"]
    arch_info = snapshot.get("research_archive") or {}
    arch_status = str(arch_info.get("status") or "OK")

    flow_cf = _run_flow_counterfactuals(
        state_root,
        trades,
        session_date_et,
        cutoff_utc,
        archive_status=arch_status,
    )

    reader = ResearchIndexReader(state_root / "research")
    pulse_timelines: dict[str, dict[str, Any]] = {}
    pulse_shard_errors: list[str] = []
    extra_warnings: list[str] = list(flow_cf.get("warnings") or [])
    try:
        for t in trades:
            if t["engine"] == "pulse_t3" and t["status_as_of"] == "CLOSED":
                try:
                    ev = _inspect_pulse_archive(reader, t, cutoff_utc, snapshot["stream_anomalies"])
                    pulse_timelines[t["trade_key"]] = _analyze_pulse_timeline(t, ev)
                except (sqlite3.Error, OSError, EOFError, ValueError) as exc:
                    extra_warnings.append(f"Pulse 报价归档读取降级（{t['native_id']}）：{str(exc)[:120]}")
        pulse_shard_errors = list(reader.shard_errors)
    finally:
        reader.close()

    enriched: list[dict[str, Any]] = []
    for t in trades:
        inv = _investigate_trade(
            t,
            flow_cf=flow_cf,
            pulse_obs=pulse_timelines.get(t["trade_key"]),
            stream_anomalies=snapshot["stream_anomalies"],
            archive_gaps=snapshot["archive_gaps"],
        )
        enriched.append({
            **t,
            "pulse_timeline": pulse_timelines.get(t["trade_key"]),
            "investigation": inv,
        })

    # Compute accurate dual counts and verified / ledger totals (ZERO double counting!)
    opened_today = [t for t in enriched if t["cohort_flags"]["opened_today"]]
    closed_today = [t for t in enriched if t["cohort_flags"]["closed_today"]]
    carryover_open = [t for t in enriched if t["cohort_flags"]["carryover_open"]]
    anomalous_trades = [t for t in enriched if t["status_as_of"] in ("INVALID_CLOSED_AT", "INVALID_CLOSED_ORDER", "INVALID_OPENED_AT", "DUPLICATE_KEY_CONFLICT")]
    unresolved = [t for t in enriched if t["status_as_of"] in ("OPEN", "OPEN_AS_OF_CUTOFF", "INVALID_CLOSED_AT", "INVALID_CLOSED_ORDER", "INVALID_OPENED_AT", "DUPLICATE_KEY_CONFLICT")]

    wins_today = [t for t in closed_today if t.get("net_usd") is not None and t["net_usd"] > 0]
    losses_today = [t for t in closed_today if t.get("net_usd") is not None and t["net_usd"] < 0]
    breakeven_today = [t for t in closed_today if t.get("net_usd") is not None and t["net_usd"] == 0]
    unknown_net_today = [t for t in closed_today if t.get("net_usd") is None]

    degraded_engines = [e for e, m in snapshot["engine_coverage"].items() if m["status"] != "OK"]
    all_dbs_ok = len(degraded_engines) == 0
    has_anomalies = bool(anomalous_trades)
    n_closed = len(closed_today)

    closed_known_net = [t for t in closed_today if t.get("net_usd") is not None]
    reconciled_closed = [t for t in closed_known_net if t["reconciliation"]["status"] == "RECONCILED"]
    unreconciled_closed = [t for t in closed_today if t["reconciliation"]["status"] != "RECONCILED"]
    fees_list = [float(t["costs"]["fees_usd"]) for t in closed_today if t["costs"].get("fees_usd") is not None]
    gross_list = [float(t["costs"]["gross_usd"]) for t in closed_today if t["costs"].get("gross_usd") is not None]

    clean_empty = all_dbs_ok and (not has_anomalies) and n_closed == 0
    known_net_sum = round(sum(float(t["net_usd"]) for t in closed_known_net), 2) if closed_known_net else (0.0 if clean_empty else None)
    known_fees_sum = round(sum(fees_list), 2) if fees_list else (0.0 if clean_empty else None)
    known_gross_sum = round(sum(gross_list), 2) if gross_list else (0.0 if clean_empty else None)
    known_verified_sum = round(sum(float(t["net_usd"]) for t in reconciled_closed), 2) if reconciled_closed else (0.0 if clean_empty else None)

    complete_ok = all_dbs_ok and (not has_anomalies)
    ledger_net_total = known_net_sum if (complete_ok and len(closed_known_net) == n_closed) else None
    fees_total = known_fees_sum if (complete_ok and len(fees_list) == n_closed) else None
    gross_total = known_gross_sum if (complete_ok and len(gross_list) == n_closed) else None
    verified_net_total = known_verified_sum if (complete_ok and len(reconciled_closed) == n_closed) else None

    by_engine: dict[str, dict[str, Any]] = {}
    for eng, meta in snapshot["engine_coverage"].items():
        e_opened = [t for t in opened_today if t["engine"] == eng]
        e_closed = [t for t in closed_today if t["engine"] == eng]
        e_anomalies = [t for t in anomalous_trades if t["engine"] == eng]
        e_wins = [t for t in e_closed if t.get("net_usd") is not None and t["net_usd"] > 0]
        e_losses = [t for t in e_closed if t.get("net_usd") is not None and t["net_usd"] < 0]
        e_even = [t for t in e_closed if t.get("net_usd") is not None and t["net_usd"] == 0]
        e_known = [t for t in e_closed if t.get("net_usd") is not None]
        e_open = [t for t in enriched if t["engine"] == eng and t["status_as_of"] in ("OPEN", "OPEN_AS_OF_CUTOFF")]
        e_clean_empty = meta["status"] == "OK" and (not e_anomalies) and not e_closed
        e_known_sum = round(sum(float(t["net_usd"]) for t in e_known), 2) if e_known else (0.0 if e_clean_empty else None)
        e_complete_net = e_known_sum if (meta["status"] == "OK" and (not e_anomalies) and len(e_known) == len(e_closed)) else None
        by_engine[eng] = {
            "label": meta["label"],
            "db_status": meta["status"],
            "monitoring_known": meta["monitoring_known"],
            "monitoring_note": meta["monitoring_note"],
            "opened_today": len(e_opened),
            "closed_today": len(e_closed),
            "open_as_of_cutoff": len(e_open),
            "anomalous_count": len(e_anomalies),
            "wins": len(e_wins),
            "losses": len(e_losses),
            "breakeven": len(e_even),
            "ledger_net_usd": e_complete_net,
            "known_ledger_net_usd": e_known_sum,
            "net_known_count": len(e_known),
            "reconciled_count": sum(1 for t in e_closed if t["reconciliation"]["status"] == "RECONCILED"),
        }

    all_warnings = list(snapshot["warnings"])
    for w in extra_warnings:
        if w not in all_warnings:
            all_warnings.append(w)
    if pulse_shard_errors and not arch_info.get("shard_errors_count"):
        all_warnings.append(f"研究归档分片损坏（{len(pulse_shard_errors)} 处）：{pulse_shard_errors[0]}")

    cf_partial = any(v.get("archive_error") for v in flow_cf["summary_by_version"].values())
    arch_degraded = arch_status not in ("OK", "MISSING_ARCHIVE") or int(arch_info.get("shard_errors_count") or 0) > 0 or bool(pulse_shard_errors) or cf_partial
    overall_status = "PARTIAL" if (degraded_engines or all_warnings or unreconciled_closed or unknown_net_today or arch_degraded or has_anomalies) else "OK"

    partial_notes: list[str] = []
    if degraded_engines:
        partial_notes.append(f"可读账本仅 {4 - len(degraded_engines)}/4 个引擎，完整合计未知")
    if has_anomalies:
        partial_notes.append(f"存在 {len(anomalous_trades)} 笔时间/顺序或主键异常仓位，完整总额置空且已剔除出已核验与反事实")
    if len(closed_known_net) < n_closed or len(fees_list) < n_closed or len(gross_list) < n_closed:
        partial_notes.append("部分已平仓位缺少净额/毛损益/费用字段，完整合计未知")
    if unreconciled_closed:
        partial_notes.append("部分仓位未通过公式/数量守恒复算，已从已核验合计剔除")

    # Prioritize losing trades: verifiable alternatives / largest losses first
    notable_losses = sorted(
        losses_today,
        key=lambda t: (
            0 if t["investigation"]["avoidability"] in ("替代规则可避免", "替代规则可减亏", "现行规则本应避免") else 1,
            float(t["net_usd"] or 0.0),
        ),
    )

    try:
        from lab_events import daily_line
        research_note = daily_line(closed_today, state_root, cutoff_utc) if closed_today else ""
    except Exception:
        research_note = "入场后走势暂不可查。"
    return {
        "research_note": research_note,
        "schema_version": 1,
        "session_date_et": session_date_et,
        "cutoff_utc": cutoff_utc.isoformat(),
        "cutoff_et_label": cutoff_utc.astimezone(ET).strftime("%H:%M ET"),
        "status": overall_status,
        "engine_coverage": snapshot["engine_coverage"],
        "research_archive": {
            **arch_info,
            "shard_errors_count": int(arch_info.get("shard_errors_count") or 0) + len(pulse_shard_errors),
        },
        "counts": {
            "opened_today": len(opened_today),
            "closed_today": len(closed_today),
            "carryover_open": len(carryover_open),
            "open_as_of_cutoff": sum(1 for t in enriched if t["status_as_of"] in ("OPEN", "OPEN_AS_OF_CUTOFF")),
            "anomalous_trades": len(anomalous_trades),
            "wins": len(wins_today),
            "losses": len(losses_today),
            "breakeven": len(breakeven_today),
            "unknown_net": len(unknown_net_today),
            "unresolved": len(unresolved),
        },
        "totals": {
            "gross_usd": gross_total,
            "fees_usd": fees_total,
            "ledger_net_usd": ledger_net_total,
            "verified_net_usd": verified_net_total,
            "known_gross_usd": known_gross_sum,
            "known_fees_usd": known_fees_sum,
            "known_ledger_net_usd": known_net_sum,
            "known_verified_net_usd": known_verified_sum,
            "reconciled_closed_count": len(reconciled_closed),
            "unreconciled_closed_count": len(unreconciled_closed),
            "coverage": {
                "engines_ok": 4 - len(degraded_engines),
                "engines_total": 4,
                "net_known": len(closed_known_net),
                "gross_known": len(gross_list),
                "fees_known": len(fees_list),
                "reconciled": len(reconciled_closed),
                "closed_total": n_closed,
                "anomalous_trades": len(anomalous_trades),
            },
            "partial_totals_note": "；".join(partial_notes) if partial_notes else None,
        },
        "by_engine": by_engine,
        "counterfactuals": {
            "flow_o2_by_version": flow_cf["summary_by_version"],
            "flow_excluded_by_id": flow_cf["excluded_by_id"],
        },
        "notable_loss_keys": [t["trade_key"] for t in notable_losses],
        "trades": enriched,
        "unresolved": [{"trade_key": t["trade_key"], "engine": t["engine"], "ticker": t["ticker"], "status_as_of": t["status_as_of"], "reason": t["reconciliation"].get("reason")} for t in unresolved],
        "warnings": all_warnings,
        "stream_anomalies_count": len(snapshot["stream_anomalies"]),
        "archive_gaps_count": len(snapshot["archive_gaps"]),
        "archive_gaps_sample_count": (snapshot.get("archive_gaps_summary") or {}).get("sample_count", len(snapshot["archive_gaps"])),
        "archive_gaps_confirmed_total": (snapshot.get("archive_gaps_summary") or {}).get("confirmed_total_gaps"),
        "archive_gaps_read_errors": (snapshot.get("archive_gaps_summary") or {}).get("chunk_read_errors", 0),
    }
