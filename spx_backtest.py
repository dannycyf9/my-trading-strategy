"""Offline causal two-pass SPX 0DTE credit-spread backtest & local 9-day equivalence verifier.

Phase C:
- Enforces complete isolation from live shadow ledgers (`state/shadow_book.sqlite3`,
  `state/flow_book.sqlite3`, `state/gex_buyer_book.sqlite3`, `state/pulse_t3_book.sqlite3`).
- Validates option chain completeness (`total_contracts`, `returned_contracts`,
  `quotes_truncated`, AND presence of target strikes — fails closed on partial chains).
- Strictly enforces UTC ordering, America/New_York ET trading day, DST, early-close
  half-days (`market_calendar.py`), completed bucket + `received_at_utc` causality,
  exact `-30m` Heatmap alignment, and 5-completed-1m-bar aggregation (or labeled
  `LOCAL_5M_CACHE`).
- Two-pass replay (`run_spx_pass1_signals` -> `run_spx_pass2_replay`) reuses existing
  `spx_vertical`, `market_monitor`, `spread_exit`, and `local_paper.ShadowBook`.
- Separates metrics cleanly by evidence tier (`A`, `B`, `C`), tags recomputations
  `CURRENT_VERSION_RECOMPUTE`, preserves `OPEN` positions on missing force-close quotes
  with `UNRESOLVED_OPEN_POSITION`, and verifies Pass 1 vs local 9-day observations.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import median
import time as wall_time
from typing import Any
import uuid
from zoneinfo import ZoneInfo

from local_paper import ShadowBook, ShadowError
import market_calendar as mcal
import market_monitor as mm
from spx_vertical import InvalidData, Verdict, compute_vertical_economics, evaluate, ts

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

VERSION_TAG_CURRENT = "CURRENT_VERSION_RECOMPUTE"

FORBIDDEN_LIVE_LEDGER_PATHS = (
    Path("state/shadow_book.sqlite3"),
    Path("state/flow_book.sqlite3"),
    Path("state/gex_buyer_book.sqlite3"),
    Path("state/pulse_t3_book.sqlite3"),
)

EVIDENCE_TIERS = (
    "A_LIVE_RECORDED",
    "B_PIT_RECONSTRUCTED",
    "C_MINUTE_OR_SIGNAL_ONLY",
)


class BacktestSafetyError(RuntimeError):
    """Raised when isolation, causality, or completeness safety checks fail."""


def validate_isolated_book_path(book_path: Path | str, *, root_dir: Path | str = Path(".")) -> Path:
    """Forbid reading/writing any live operational shadow ledger."""
    target = Path(book_path)
    resolved = target.resolve()
    ws = Path(root_dir).resolve()
    for rel in FORBIDDEN_LIVE_LEDGER_PATHS:
        live_candidates = {rel.resolve(), (ws / rel).resolve()}
        if resolved in live_candidates or resolved.name in {p.name for p in FORBIDDEN_LIVE_LEDGER_PATHS} and resolved.parent.name == "state":
            raise BacktestSafetyError(f"Refusing to touch live ledger path: {resolved}")
    return target


def _to_utc(dt: datetime | str) -> datetime:
    parsed = ts(dt) if isinstance(dt, str) else dt
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _session_flat_cutoff_utc(session_date_et: str) -> datetime:
    d = date.fromisoformat(session_date_et)
    fh, fm = mcal.spx_vertical_flat_by_hm(d)
    # Regular day flat-by is 13:00 ET; half-day early close uses market_calendar flat_by (12:45 ET) or close (13:00 ET)
    return datetime.combine(d, dtime(fh, fm), tzinfo=ET).astimezone(UTC)


def _session_close_utc(session_date_et: str) -> datetime:
    d = date.fromisoformat(session_date_et)
    ch, cm = mcal.nyse_close_hm(d)
    return datetime.combine(d, dtime(ch, cm), tzinfo=ET).astimezone(UTC)


def validate_option_chain_completeness(
    chain_payload: dict[str, Any],
    target_strikes: list[float] | tuple[float, ...],
) -> dict[str, Any]:
    """Fail-closed completeness validation for historical option chain responses.

    Checks `total_contracts` vs `returned_contracts`, `quotes_truncated`,
    `next_cursor`, and explicit presence of every `target_strike` — guarding against
    API truncation where `quotes_truncated=False` despite partial returns.
    """
    if not isinstance(chain_payload, dict):
        return {"complete": False, "reason": "INVALID_CHAIN_PAYLOAD", "missing_strikes": list(target_strikes)}

    data = chain_payload.get("data") if isinstance(chain_payload.get("data"), dict) else chain_payload
    meta = chain_payload.get("_meta") if isinstance(chain_payload.get("_meta"), dict) else {}

    rows: list[dict[str, Any]] = []
    for key in ("contracts", "quotes", "items", "chain", "rows"):
        val = data.get(key)
        if isinstance(val, list):
            rows = [r for r in val if isinstance(r, dict)]
            break

    returned_contracts = data.get("returned_contracts")
    if returned_contracts is None:
        returned_contracts = len({r.get("contract_symbol") or r.get("symbol") or idx for idx, r in enumerate(rows)})
    total_contracts = data.get("total_contracts")
    if total_contracts is None:
        total_contracts = meta.get("total_contracts")
    quotes_truncated = bool(data.get("quotes_truncated") or meta.get("quotes_truncated"))
    has_next = bool(data.get("next_cursor") or meta.get("next_cursor"))

    present_strikes: set[float] = set()
    for row in rows:
        if row.get("strike_usd") is not None:
            try:
                present_strikes.add(float(row["strike_usd"]))
            except (TypeError, ValueError):
                pass
        elif row.get("strike") is not None:
            try:
                present_strikes.add(float(row["strike"]))
            except (TypeError, ValueError):
                pass
    missing_strikes = [float(k) for k in target_strikes if float(k) not in present_strikes]

    if quotes_truncated:
        return {
            "complete": False,
            "reason": "QUOTES_TRUNCATED_FLAG",
            "total_contracts": total_contracts,
            "returned_contracts": returned_contracts,
            "missing_strikes": missing_strikes,
        }
    if total_contracts is not None and int(returned_contracts) < int(total_contracts):
        return {
            "complete": False,
            "reason": "PARTIAL_CHAIN_TOTAL_MISMATCH",
            "total_contracts": int(total_contracts),
            "returned_contracts": int(returned_contracts),
            "missing_strikes": missing_strikes,
        }
    if has_next:
        return {
            "complete": False,
            "reason": "UNPAGINATED_CHAIN_NEXT_CURSOR",
            "total_contracts": total_contracts,
            "returned_contracts": int(returned_contracts),
            "missing_strikes": missing_strikes,
        }
    if missing_strikes:
        return {
            "complete": False,
            "reason": "MISSING_TARGET_STRIKES",
            "total_contracts": total_contracts,
            "returned_contracts": int(returned_contracts),
            "missing_strikes": missing_strikes,
        }
    return {
        "complete": True,
        "reason": "OK",
        "total_contracts": total_contracts,
        "returned_contracts": int(returned_contracts),
        "missing_strikes": [],
    }


def snapshot_visible_at(snapshot_payload: dict[str, Any]) -> tuple[str, datetime, datetime]:
    """Return `(bucket_iso, bucket_start_utc, causal_visible_at_utc)` for a Heatmap payload.

    A 5m bucket starting at `T` (e.g. 09:30:00 ET) represents ticks through 09:34:59
    and is NOT completed until `T + 5m` (09:35:00 ET). If `received_at_utc` is later
    (e.g. 09:35:07 ET), causal visibility is delayed to `received_at_utc`.
    """
    data = snapshot_payload.get("data", snapshot_payload)
    if not isinstance(data, dict):
        raise BacktestSafetyError("snapshot lacks data object")
    raw_bucket = data.get("generated_at") or data.get("snapshot_bucket_at") or data.get("bucket_at")
    if not raw_bucket:
        raise BacktestSafetyError("snapshot lacks generated_at/bucket_at")
    bucket_start_utc = _to_utc(str(raw_bucket))
    bucket_complete_utc = bucket_start_utc + timedelta(minutes=5)
    arch_meta = snapshot_payload.get("_archive_metadata") if isinstance(snapshot_payload.get("_archive_metadata"), dict) else {}
    recv_known = arch_meta.get("received_at_known", True)
    raw_recv = snapshot_payload.get("received_at_utc") or data.get("received_at_utc")
    recv_utc = _to_utc(str(raw_recv)) if (raw_recv and recv_known) else bucket_complete_utc
    visible_utc = max(bucket_complete_utc, recv_utc)
    return bucket_start_utc.isoformat(), bucket_start_utc, visible_utc


def _unwrap_archived_snapshot(env: dict[str, Any]) -> dict[str, Any]:
    """Attach outer archive envelope latency metadata cleanly without mutating stored payload."""
    payload = dict(env.get("payload") or {})
    meta = dict(env.get("metadata") or {})
    payload["_archive_metadata"] = meta
    if env.get("received_at_utc") and meta.get("received_at_known", True):
        payload["received_at_utc"] = env["received_at_utc"]
    return payload


@dataclass
class OfflineQuoteStore:
    """In-memory deterministic PIT option quote store with strict causality & freshness."""

    quotes_by_symbol: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    coalesced_windows_by_symbol: dict[str, list[tuple[datetime, datetime, float]]] = field(default_factory=dict)
    archive_gaps_by_symbol: dict[str, list[tuple[datetime, datetime]]] = field(default_factory=dict)
    sampling_check_error: str | None = None

    def add_coalesced_window(
        self,
        *,
        contract_symbol: str,
        start_utc: str | datetime,
        end_utc: str | datetime,
        heartbeat_seconds: float = 1.0,
    ) -> None:
        sym = str(contract_symbol).strip().upper()
        self.coalesced_windows_by_symbol.setdefault(sym, []).append(
            (_to_utc(start_utc), _to_utc(end_utc), max(0.0, float(heartbeat_seconds)))
        )

    def add_archive_gap_window(
        self,
        *,
        contract_symbol: str,
        start_utc: str | datetime,
        end_utc: str | datetime,
    ) -> None:
        sym = str(contract_symbol or "*").strip().upper() or "*"
        self.archive_gaps_by_symbol.setdefault(sym, []).append(
            (_to_utc(start_utc), _to_utc(end_utc))
        )

    def add_quote(
        self,
        *,
        contract_symbol: str,
        quoted_at: str | datetime,
        bid_usd: float | None,
        ask_usd: float | None,
        received_at_utc: str | datetime | None = None,
        requested_at: datetime | None = None,
        is_post_close_continuation: bool = False,
        archive_completeness: str | None = None,
        coalesce_heartbeat_s: float = 0.0,
        source_dataset: str | None = None,
    ) -> None:
        q_dt = _to_utc(quoted_at)
        recv_dt = _to_utc(received_at_utc) if received_at_utc is not None else q_dt
        sym = str(contract_symbol).strip().upper()
        entry = {
            "contract_symbol": sym,
            "quoted_at": q_dt.isoformat(),
            "_quoted_dt": q_dt,
            "_requested_dt": requested_at,
            "_received_dt": recv_dt,
            "bid_usd": None if bid_usd is None else float(bid_usd),
            "ask_usd": None if ask_usd is None else float(ask_usd),
            "is_post_close_continuation": bool(is_post_close_continuation),
            "_archive_completeness": archive_completeness,
            "_coalesce_heartbeat_s": max(0.0, float(coalesce_heartbeat_s or 0.0)),
            "_source_dataset": source_dataset,
        }
        lst = self.quotes_by_symbol.setdefault(sym, [])
        lst.append(entry)
        lst.sort(key=lambda r: (r["_quoted_dt"], r["_received_dt"]))

    def lookup(
        self,
        symbols: list[str],
        as_of: datetime,
        *,
        max_age_seconds: float = 15.0,
        session_date_et: str | None = None,
    ) -> dict[str, Any]:
        as_of_utc = _to_utc(as_of)
        sd = session_date_et or as_of_utc.astimezone(ET).date().isoformat()
        close_utc = _session_close_utc(sd)
        if as_of_utc > close_utc:
            return {"data": {"unavailable": True, "reason": "POST_SESSION_CLOSE", "quotes": []}}
        if self.sampling_check_error:
            return {
                "data": {
                    "unavailable": True,
                    "reason": "ARCHIVE_INTEGRITY_CHECK_FAILED",
                    "detail": self.sampling_check_error,
                    "quotes": [],
                }
            }

        out_quotes: list[dict[str, Any]] = []
        coalesced_symbols: list[str] = []
        gap_symbols: list[str] = []
        for sym in symbols:
            sym_u = sym.upper()
            rows = self.quotes_by_symbol.get(sym_u, [])
            visible_rows = [
                row
                for row in rows
                if not row["is_post_close_continuation"]
                and row["_quoted_dt"] <= as_of_utc
                and row["_received_dt"] <= as_of_utc
                and row["_requested_dt"] in (None, as_of_utc)
                and row["_quoted_dt"].astimezone(ET).date().isoformat() == sd
            ]
            # Check archive gaps overlapping the freshness window.
            win_lo = as_of_utc - timedelta(seconds=max_age_seconds)
            sym_gaps = self.archive_gaps_by_symbol.get(sym_u, ()) + self.archive_gaps_by_symbol.get("*", ())
            ws_gap_hit = any(gs <= as_of_utc and ge >= win_lo for gs, ge in sym_gaps)

            def _coal_overlaps(lo_dt: datetime, hi_dt: datetime) -> bool:
                return any(
                    ws_s <= hi_dt and ws_e >= lo_dt
                    for ws_s, ws_e, _hb in self.coalesced_windows_by_symbol.get(sym_u, ())
                )

            if not visible_rows:
                if ws_gap_hit:
                    gap_symbols.append(sym_u)
                elif _coal_overlaps(win_lo, as_of_utc):
                    coalesced_symbols.append(sym_u)
                continue

            # R0-03 & R2-02: evaluate the ACTUAL selected latest state (never mask coalesced WS with older REST!).
            latest = visible_rows[-1]
            latest_ds = latest.get("_source_dataset")
            is_auth_source = latest_ds in ("spx_option_pit_quote", "spx_rest_quote", "spx_candidate_quote")
            if latest_ds == "ws_option_quote":
                # If coalescing overlaps [latest_quoted_dt, as_of_utc] (or latest itself is COALESCED), refuse.
                if latest.get("_archive_completeness") == "COALESCED" or _coal_overlaps(
                    latest["_quoted_dt"], as_of_utc
                ):
                    coalesced_symbols.append(sym_u)
                    continue
                if ws_gap_hit:
                    gap_symbols.append(sym_u)
                    continue
            elif not is_auth_source:
                if _coal_overlaps(win_lo, as_of_utc):
                    coalesced_symbols.append(sym_u)
                    continue

            if (as_of_utc - latest["_quoted_dt"]).total_seconds() > max_age_seconds:
                if not is_auth_source and _coal_overlaps(win_lo, as_of_utc):
                    coalesced_symbols.append(sym_u)
                elif not is_auth_source and ws_gap_hit:
                    gap_symbols.append(sym_u)
                continue
            bid = latest["bid_usd"]
            ask = latest["ask_usd"]
            if bid is None or ask is None:
                continue
            if not (math.isfinite(bid) and math.isfinite(ask)) or bid < 0 or ask < 0 or bid > ask:
                continue
            if bid == 0.0 and ask == 0.0:
                continue
            out_quotes.append(
                {
                    "contract_symbol": latest["contract_symbol"],
                    "quoted_at": latest["quoted_at"],
                    "bid_usd": bid,
                    "ask_usd": ask,
                }
            )
        if coalesced_symbols:
            return {
                "data": {
                    "unavailable": True,
                    "reason": "COALESCED_WS_QUOTES",
                    "coalesced_symbols": coalesced_symbols,
                    "quotes": out_quotes,
                }
            }
        if gap_symbols:
            return {
                "data": {
                    "unavailable": True,
                    "reason": "ARCHIVE_GAP",
                    "gap_symbols": gap_symbols,
                    "quotes": out_quotes,
                }
            }
        return {"data": {"quotes": out_quotes}}


class ReplayClock:
    """Mutable deterministic simulation clock shared with ShadowBook and ReplayQuoteClient."""

    def __init__(self, initial: datetime) -> None:
        self.now = _to_utc(initial)
        self.mono = 0.0

    def __call__(self) -> datetime:
        return self.now

    def time_sec(self) -> float:
        return self.now.timestamp()

    def mono_sec(self) -> float:
        return self.mono


class ReplayQuoteClient:
    """Offline-only NightwatchClient stand-in wired strictly to `OfflineQuoteStore`."""

    def __init__(self, quote_store: OfflineQuoteStore, clock: ReplayClock, *, session_date_et: str) -> None:
        self.quote_store = quote_store
        self.clock = clock
        self.session_date_et = session_date_et
        self._time = clock.time_sec
        self.calls: list[dict[str, Any]] = []

    def option_quotes(self, contracts: list[str], **kwargs: Any) -> dict[str, Any]:
        as_of = self.clock.now
        self.calls.append({"contracts": list(contracts), "as_of": as_of.isoformat()})
        return self.quote_store.lookup(contracts, as_of, session_date_et=self.session_date_et)


def build_causal_5m_bars(
    *,
    as_of: datetime,
    session_date_et: str,
    bars_1m: list[dict[str, Any]] | None = None,
    bars_5m_cache: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """Return causally completed 5m bars (`end_at <= as_of`) and source label."""
    as_of_utc = _to_utc(as_of)
    sd_date = date.fromisoformat(session_date_et)
    if bars_1m is not None:
        # Filter strictly completed 1m bars <= as_of
        completed_1m = [
            b for b in bars_1m
            if _to_utc(str(b["bar_at"])) + timedelta(minutes=1) <= as_of_utc
        ]
        if not completed_1m:
            return [], "AGGREGATED_1M_STRICT"
        bars = mm._aggregate_1m_to_5m(completed_1m, sd_date, as_of_utc)
        bars.sort(key=lambda b: _to_utc(str(b["end_at"])))
        return bars, "AGGREGATED_1M_STRICT"

    if bars_5m_cache is not None:
        bars = [
            dict(b)
            for b in bars_5m_cache
            if _to_utc(str(b["end_at"])) <= as_of_utc
            and (not b.get("received_at_utc") or _to_utc(b["received_at_utc"]) <= as_of_utc)
            and _to_utc(str(b["end_at"])).astimezone(ET).date().isoformat() == session_date_et
        ]
        bars.sort(key=lambda b: _to_utc(b.get("received_at_utc") or b["end_at"]))
        by_end = {_to_utc(b["end_at"]): b for b in bars}
        return [by_end[t] for t in sorted(by_end)], "LOCAL_5M_CACHE"

    raise BacktestSafetyError("Neither bars_1m nor bars_5m_cache provided")


def run_spx_pass1_signals(
    *,
    session_date_et: str,
    snapshots: list[dict[str, Any]],
    bars_1m: list[dict[str, Any]] | None = None,
    bars_5m_cache: list[dict[str, Any]] | None = None,
    evaluation_delay_seconds: int = 0,
    evidence_tier: str = "B_PIT_RECONSTRUCTED",
) -> dict[str, Any]:
    """Pass 1 (zero quote calls): non-quote signal gates + required contract specs."""
    d = date.fromisoformat(session_date_et)
    if not mcal.is_nyse_trading_day(d):
        return {
            "session_date_et": session_date_et,
            "version_tag": VERSION_TAG_CURRENT,
            "evidence_tier": evidence_tier,
            "bars_source_mode": "N/A",
            "signals": [],
            "required_quote_specs": [],
        }

    flat_utc = _session_flat_cutoff_utc(session_date_et)

    indexed: list[tuple[datetime, str, datetime, dict[str, Any]]] = []
    for raw in snapshots:
        b_iso, b_start, vis_utc = snapshot_visible_at(raw)
        b_et_date = b_start.astimezone(ET).date().isoformat()
        if b_et_date != session_date_et:
            continue
        if b_start >= flat_utc:
            continue
        indexed.append((b_start, b_iso, vis_utc, raw))

    indexed.sort(key=lambda item: (item[0], item[2]))
    by_bucket: dict[datetime, tuple[datetime, dict[str, Any]]] = {}

    signals: list[dict[str, Any]] = []
    quote_specs: list[dict[str, Any]] = []
    source_mode = "LOCAL_5M_CACHE" if bars_1m is None else "AGGREGATED_1M_STRICT"

    for b_start, b_iso, vis_utc, raw in indexed:
        by_bucket[b_start] = (vis_utc, raw)
        decision_now_utc = vis_utc + timedelta(seconds=max(0, int(evaluation_delay_seconds)))
        decision_now_et = decision_now_utc.astimezone(ET)

        # Causal guard: check if decision_now has actually reached causal visibility & prior -30m snapshot
        target_30m = b_start - timedelta(minutes=30)
        old_entry = by_bucket.get(target_30m)
        if old_entry is None or old_entry[0] > decision_now_utc:
            signals.append(
                {
                    "bucket_at": b_iso,
                    "visible_at_utc": vis_utc.isoformat(),
                    "decision_now_utc": decision_now_utc.isoformat(),
                    "status": "WAITING",
                    "reason": "need an observed snapshot from 30 minutes earlier",
                    "chosen_side": None,
                    "version_tag": VERSION_TAG_CURRENT,
                }
            )
            continue

        old_raw = old_entry[1]
        bucket_end_utc = b_start + timedelta(minutes=5)
        try:
            bars, source_mode = build_causal_5m_bars(
                as_of=decision_now_utc,
                session_date_et=session_date_et,
                bars_1m=bars_1m,
                bars_5m_cache=bars_5m_cache,
            )
            # Limit to bars ending <= bucket_end_utc for exact alignment with market_monitor
            aligned_bars = [b for b in bars if _to_utc(str(b["end_at"])) <= bucket_end_utc]
            mm._validate_spx_5m_bars(aligned_bars)
            if _to_utc(str(aligned_bars[-1]["end_at"])) != bucket_end_utc:
                raise mm.DataUnavailable("SPX bars and Heatmap bucket are not aligned")
        except (mm.DataUnavailable, BacktestSafetyError) as exc:
            signals.append(
                {
                    "bucket_at": b_iso,
                    "visible_at_utc": vis_utc.isoformat(),
                    "decision_now_utc": decision_now_utc.isoformat(),
                    "status": "DATA_UNAVAILABLE",
                    "reason": str(exc),
                    "chosen_side": None,
                    "version_tag": VERSION_TAG_CURRENT,
                }
            )
            continue

        spot = float(raw["data"]["spot_usd"])
        atr = median(b["high"] - b["low"] for b in aligned_bars[-min(14, len(aligned_bars)):])
        base_payload = {
            "bars": aligned_bars,
            "heatmap_30m_ago": old_raw,
            "heatmap_now": raw,
            "session_high_usd": max(b["high"] for b in aligned_bars),
            "session_low_usd": min(b["low"] for b in aligned_bars),
            "sleeve_equity_usd": 5000,
            "day_pnl_usd": 0,
        }
        first_put = evaluate({**base_payload, "side": "PUT_CREDIT"}, decision_now_et)
        first_call = evaluate({**base_payload, "side": "CALL_CREDIT"}, decision_now_et)

        merged_structures = list(dict.fromkeys(first_put.structures + first_call.structures))
        chosen_side: str | None = None
        if first_put.structures and first_put.reasons == ("'quote'",):
            chosen_side = "PUT_CREDIT"
        elif first_call.structures and first_call.reasons == ("'quote'",):
            chosen_side = "CALL_CREDIT"

        if chosen_side is None:
            signals.append(
                {
                    "bucket_at": b_iso,
                    "visible_at_utc": vis_utc.isoformat(),
                    "decision_now_utc": decision_now_utc.isoformat(),
                    "status": "NO_TRADE",
                    "spot_usd": spot,
                    "structures": merged_structures,
                    "reasons": list(first_put.reasons),
                    "chosen_side": None,
                    "version_tag": VERSION_TAG_CURRENT,
                }
            )
            continue

        right = "P" if chosen_side == "PUT_CREDIT" else "C"
        try:
            short_k, long_k, wall = mm.select_strikes(
                aligned_bars, spot, atr, chosen_side, heatmap_now=raw, session=session_date_et
            )
            short_sym = mm.osi_option(session_date_et, right, short_k)
            long_sym = mm.osi_option(session_date_et, right, long_k)
            inv_spot = mm.compute_invalidation_spot(aligned_bars, float(short_k), atr, chosen_side)
        except mm.DataUnavailable as exc:
            signals.append(
                {
                    "bucket_at": b_iso,
                    "visible_at_utc": vis_utc.isoformat(),
                    "decision_now_utc": decision_now_utc.isoformat(),
                    "status": "NO_TRADE",
                    "spot_usd": spot,
                    "structures": merged_structures,
                    "reasons": [str(exc)],
                    "chosen_side": chosen_side,
                    "version_tag": VERSION_TAG_CURRENT,
                }
            )
            continue

        sig_rec = {
            "bucket_at": b_iso,
            "visible_at_utc": vis_utc.isoformat(),
            "decision_now_utc": decision_now_utc.isoformat(),
            "status": "CANDIDATE_NEEDS_QUOTE",
            "spot_usd": spot,
            "atr": atr,
            "structures": merged_structures,
            "chosen_side": chosen_side,
            "short_strike": short_k,
            "long_strike": long_k,
            "defense_wall": wall,
            "short_symbol": short_sym,
            "long_symbol": long_sym,
            "invalidation_spot": inv_spot,
            "base_payload": base_payload,
            "version_tag": VERSION_TAG_CURRENT,
        }
        signals.append(sig_rec)
        quote_specs.append(
            {
                "bucket_at": b_iso,
                "decision_now_utc": decision_now_utc.isoformat(),
                "chosen_side": chosen_side,
                "short_symbol": short_sym,
                "long_symbol": long_sym,
                "short_strike": short_k,
                "long_strike": long_k,
            }
        )

    return {
        "session_date_et": session_date_et,
        "version_tag": VERSION_TAG_CURRENT,
        "evidence_tier": evidence_tier,
        "bars_source_mode": source_mode,
        "signals": signals,
        "required_quote_specs": quote_specs,
    }


def _open_shadow_count(book: ShadowBook) -> int:
    row = book.db.execute("SELECT COUNT(*) FROM positions WHERE status = 'OPEN'").fetchone()
    return int(row[0]) if row else 0


def _latest_open_position(book: ShadowBook) -> dict[str, Any] | None:
    row = book.db.execute("SELECT * FROM positions WHERE status = 'OPEN' LIMIT 1").fetchone()
    return dict(row) if row is not None else None


def run_spx_pass2_replay(
    *,
    pass1: dict[str, Any],
    quote_store: OfflineQuoteStore,
    spot_ticks_1m: list[dict[str, Any]],
    isolated_book_path: Path | str,
    delay_seconds: int = 0,
    stop_on_gap: bool = False,
    root_dir: Path | str = Path("."),
    evidence_tier: str = "B_PIT_RECONSTRUCTED",
) -> dict[str, Any]:
    """Pass 2 isolated causal shadow execution & 1m mark-to-market replay."""
    validate_isolated_book_path(isolated_book_path, root_dir=root_dir)
    session = str(pass1["session_date_et"])
    book = ShadowBook(Path(isolated_book_path))
    clock = ReplayClock(datetime.fromisoformat(f"{session}T09:30:00-05:00").astimezone(UTC))
    client = ReplayQuoteClient(quote_store, clock, session_date_et=session)

    # R0-02: Distinguish raw spot ticks (`at`) vs 1m bar close (`bar_at` visible at `bar_at + 1m`).
    spot_obs: list[tuple[datetime, datetime, float]] = []
    for item in spot_ticks_1m:
        if item.get("bar_at") is not None:
            p_raw = item.get("close") if item.get("close") is not None else item.get("close_usd")
            if p_raw is None:
                continue
            vis_t = _to_utc(str(item["bar_at"])) + timedelta(minutes=1)
            spot_at_t = vis_t
        elif item.get("end_at") is not None:
            p_raw = item.get("close") if item.get("close") is not None else item.get("close_usd")
            if p_raw is None:
                p_raw = item.get("spot_usd")
            if p_raw is None:
                continue
            vis_t = _to_utc(str(item["end_at"]))
            spot_at_t = vis_t
        else:
            t_raw = item.get("at")
            p_raw = item.get("spot_usd")
            if t_raw is None or p_raw is None:
                continue
            vis_t = _to_utc(str(t_raw))
            spot_at_t = vis_t
        if item.get("received_at_utc"):
            vis_t = max(vis_t, _to_utc(item["received_at_utc"]))
        if spot_at_t.astimezone(ET).date().isoformat() != session:
            continue
        spot_obs.append((vis_t, spot_at_t, float(p_raw)))
    spot_obs.sort(key=lambda pair: pair[0])

    flat_utc = _session_flat_cutoff_utc(session)
    d_sess = date.fromisoformat(session)
    timer_start_utc = datetime.combine(d_sess, dtime(9, 31), tzinfo=ET).astimezone(UTC)

    # Independent 1m strategy timer from 09:31 ET through flat_by ET (regular 13:00 / half-day early close)
    events: list[tuple[datetime, int, str, Any]] = []
    cur_t = timer_start_utc
    while cur_t <= flat_utc:
        events.append((cur_t, 0, "MARK", None))
        cur_t += timedelta(minutes=1)

    cand_signals = [s for s in pass1["signals"] if s["status"] == "CANDIDATE_NEEDS_QUOTE"]
    for sig in cand_signals:
        dec_raw = sig.get("decision_now_utc") or sig["visible_at_utc"]
        ev_t = _to_utc(str(dec_raw))
        if not sig.get("decision_now_utc"):
            ev_t += timedelta(seconds=max(0, int(delay_seconds)))
        events.append((ev_t, 1, "SIGNAL", sig))
    events.sort(key=lambda e: (e[0], e[1]))

    decisions: list[dict[str, Any]] = []
    incremental_quote_plan: list[dict[str, Any]] = []
    missing_spot_minutes: list[str] = []
    unresolved_open: list[dict[str, Any]] = []
    mtm_equity_points: list[dict[str, Any]] = []
    spot_idx = 0
    latest_spot: tuple[datetime, float] | None = None

    for ev_t, _, kind, payload in events:
        clock.now = ev_t
        clock.mono += 1.0
        ev_et = ev_t.astimezone(ET)

        while spot_idx < len(spot_obs) and spot_obs[spot_idx][0] <= ev_t:
            _, s_at, s_val = spot_obs[spot_idx]
            if latest_spot is None or latest_spot[0] <= s_at:
                latest_spot = (s_at, s_val)
            spot_idx += 1

        if kind == "MARK":
            spot_val: float | None = None
            spot_ts: datetime | None = None
            if latest_spot is not None and (ev_t - latest_spot[0]) <= timedelta(seconds=90):
                spot_ts, spot_val = latest_spot
            position = _latest_open_position(book)
            if position is not None and _to_utc(position["opened_at"]) < ev_t:
                if spot_val is None:
                    missing_spot_minutes.append(ev_t.isoformat())
                try:
                    res = book.evaluate_open(
                        client,
                        spot_val,
                        ev_et,
                        spot_at=spot_ts,
                        now_fn=lambda: ev_et,
                        retry_delay_sec=0.0,
                        sleep_fn=lambda _: None,
                        mono_fn=clock.mono_sec,
                    )
                    decisions.append({"at": ev_t.isoformat(), "type": "MARK", "spot_usd": spot_val, **res})
                    if ev_t >= flat_utc and _open_shadow_count(book):
                        open_pos = _latest_open_position(book)
                        unresolved_open.append(
                            {
                                "status": "UNRESOLVED_OPEN_POSITION",
                                "urgent_review": True,
                                "simulation_id": open_pos["id"] if open_pos else None,
                                "reason": res.get("reason") or "MISSING_FORCE_CLOSE_QUOTE",
                                "at": ev_t.isoformat(),
                            }
                        )
                except ShadowError as exc:
                    open_pos = _latest_open_position(book)
                    decisions.append(
                        {"at": ev_t.isoformat(), "type": "MARK_ERROR", "spot_usd": spot_val, "reason": str(exc)}
                    )
                    if open_pos is not None:
                        legs = [open_pos["short_symbol"], open_pos["long_symbol"]]
                        found = {q["contract_symbol"] for q in quote_store.lookup(legs, ev_t)["data"]["quotes"]}
                        incremental_quote_plan.append(
                            {
                                "simulation_id": open_pos["id"],
                                "missing_symbols": [sym for sym in legs if sym not in found],
                                "at_utc": ev_t.isoformat(),
                                "short_symbol": open_pos["short_symbol"],
                                "long_symbol": open_pos["long_symbol"],
                                "reason": f"EXIT_QUOTE_UNAVAILABLE:{str(exc)}",
                            }
                        )
                    if (ev_t >= flat_utc or stop_on_gap) and open_pos is not None:
                        unresolved_open.append(
                            {
                                "status": "UNRESOLVED_OPEN_POSITION",
                                "urgent_review": True,
                                "simulation_id": open_pos["id"],
                                "reason": str(exc),
                                "at": ev_t.isoformat(),
                            }
                        )
                    if stop_on_gap:
                        break
            if spot_val is not None:
                mtm_equity_points.append({"at": ev_t.isoformat(), "spot_usd": spot_val})
            continue

        # SIGNAL event
        sig = payload
        if _open_shadow_count(book) > 0:
            decisions.append(
                {
                    "at": ev_t.isoformat(),
                    "type": "SIGNAL_SKIPPED_POSITION_OPEN",
                    "bucket_at": sig["bucket_at"],
                }
            )
            continue

        # Fetch PIT quotes for the signal's exact contracts
        q_resp = client.option_quotes([sig["short_symbol"], sig["long_symbol"]])
        q_list = q_resp.get("data", {}).get("quotes", [])
        q_map = {q["contract_symbol"]: q for q in q_list}
        sq = q_map.get(sig["short_symbol"])
        lq = q_map.get(sig["long_symbol"])
        sq_dt = _to_utc(sq["quoted_at"]) if sq is not None else None
        lq_dt = _to_utc(lq["quoted_at"]) if lq is not None else None
        # R0-04: validate EACH leg independently inside [ev_t - 15s, ev_t] BEFORE min()
        leg_time_ok = (
            sq_dt is not None
            and lq_dt is not None
            and (ev_t - timedelta(seconds=15) <= sq_dt <= ev_t)
            and (ev_t - timedelta(seconds=15) <= lq_dt <= ev_t)
        )
        if not leg_time_ok or sq is None or lq is None or float(sq["bid_usd"]) <= 0 or float(lq["ask_usd"]) <= 0:
            incremental_quote_plan.append(
                {
                    "bucket_at": sig["bucket_at"],
                    "at_utc": ev_t.isoformat(),
                    "short_symbol": sig["short_symbol"],
                    "long_symbol": sig["long_symbol"],
                    "reason": "MISSING_OR_ZERO_ENTRY_QUOTE" if (sq is None or lq is None) else "LEG_QUOTE_STALE_OR_FUTURE",
                }
            )
            decisions.append(
                {
                    "at": ev_t.isoformat(),
                    "type": "SIGNAL_REJECTED_QUOTE",
                    "bucket_at": sig["bucket_at"],
                    "reason": "MISSING_OR_ZERO_ENTRY_QUOTE" if (sq is None or lq is None) else "LEG_QUOTE_STALE_OR_FUTURE",
                }
            )
            if stop_on_gap:
                break
            continue

        assert sq_dt is not None and lq_dt is not None
        quoted_at = min(sq_dt, lq_dt).isoformat()
        right = "P" if sig["chosen_side"] == "PUT_CREDIT" else "C"
        quote_dict = {
            "root": "SPXW",
            "right": right,
            "short_strike": sig["short_strike"],
            "long_strike": sig["long_strike"],
            "short_bid": float(sq["bid_usd"]),
            "short_ask": float(sq["ask_usd"]),
            "long_bid": float(lq["bid_usd"]),
            "long_ask": float(lq["ask_usd"]),
            "quoted_at": quoted_at,
            "short_quoted_at": sq["quoted_at"],
            "long_quoted_at": lq["quoted_at"],
        }
        eval_payload = {
            **sig["base_payload"],
            "side": sig["chosen_side"],
            "day_pnl_usd": book.day_pnl(session),
            "quote": quote_dict,
        }
        try:
            verdict = evaluate(eval_payload, ev_et)
        except InvalidData as exc:
            decisions.append(
                {
                    "at": ev_t.isoformat(),
                    "type": "SIGNAL_REJECTED_EVAL",
                    "bucket_at": sig["bucket_at"],
                    "reason": str(exc),
                }
            )
            continue

        if verdict.status not in ("CANDIDATE_PUT_CREDIT", "CANDIDATE_CALL_CREDIT"):
            decisions.append(
                {
                    "at": ev_t.isoformat(),
                    "type": "SIGNAL_NO_TRADE_POST_QUOTE",
                    "bucket_at": sig["bucket_at"],
                    "reasons": list(verdict.reasons),
                }
            )
            continue

        obs_for_book = {
            "bucket_at": sig["bucket_at"],
            "status": "RESEARCH_CANDIDATE",
            "new_observation": True,
            "side": sig["chosen_side"],
            "spot_usd": sig["spot_usd"],
            "structures": sig["structures"],
            "invalidation_spot": sig["invalidation_spot"],
            "quote": quote_dict,
        }
        try:
            opened = book.open_from_candidate(obs_for_book, ev_et)
            decisions.append({"at": ev_t.isoformat(), "type": "SHADOW_OPEN", **opened})
        except ShadowError as exc:
            decisions.append(
                {
                    "at": ev_t.isoformat(),
                    "type": "SHADOW_OPEN_BLOCKED",
                    "bucket_at": sig["bucket_at"],
                    "reason": str(exc),
                }
            )

    # Check if an open position remains at end of day without a force-close mark
    still_open = _latest_open_position(book)
    if still_open is not None and not unresolved_open:
        unresolved_open.append(
            {
                "status": "UNRESOLVED_OPEN_POSITION",
                "urgent_review": True,
                "simulation_id": still_open["id"],
                "reason": "END_OF_REPLAY_STILL_OPEN",
                "opened_at": still_open["opened_at"],
            }
        )

    summary = summarize_isolated_book(
        book,
        session_date_et=session,
        unresolved_open=unresolved_open,
        evidence_tier=evidence_tier,
    )
    book.close()
    return {
        "session_date_et": session,
        "version_tag": VERSION_TAG_CURRENT,
        "evidence_tier": evidence_tier,
        "delay_seconds": delay_seconds,
        "bars_source_mode": pass1["bars_source_mode"],
        "quote_calls_count": len(client.calls),
        "incremental_quote_plan": incremental_quote_plan,
        "missing_spot_minutes": missing_spot_minutes,
        "unresolved_open_positions": unresolved_open,
        "decisions": decisions,
        "summary": summary,
    }


def _classify_exit_bucket(reason: str | None) -> str:
    r = str(reason or "").upper()
    if r.startswith("TIME_EXIT_") or "TIME_FORCE_CLOSE" in r or "FORCE_CLOSE" in r:
        return "TIME_FORCE_CLOSE"
    if "SPOT_INVALIDATION" in r:
        return "SPOT_INVALIDATION"
    if "LOSS_LIMIT" in r or "STOP_LOSS" in r or "MAX_LOSS" in r:
        return "LOSS_LIMIT"
    if "TRAILING" in r or "RATCHET" in r:
        return "TRAILING_STOP"
    if "TAKE_PROFIT" in r or "TP" in r or "TARGET" in r or "PROFIT_LOCK" in r:
        return "TP_TARGET"
    return "OTHER_CLOSED"


def summarize_isolated_book(
    book: ShadowBook,
    *,
    session_date_et: str | None = None,
    unresolved_open: list[dict[str, Any]] | None = None,
    evidence_tier: str = "B_PIT_RECONSTRUCTED",
) -> dict[str, Any]:
    """Produce reconciled mutually-exclusive exit statistics scoped to session or full book."""
    if session_date_et is not None:
        closed_rows = book.db.execute(
            "SELECT * FROM positions WHERE status = 'CLOSED' AND session_date_et = ? ORDER BY closed_at ASC, id ASC",
            (session_date_et,),
        ).fetchall()
        open_rows = book.db.execute(
            "SELECT * FROM positions WHERE status = 'OPEN' AND session_date_et = ? ORDER BY opened_at ASC, id ASC",
            (session_date_et,),
        ).fetchall()
    else:
        closed_rows = book.db.execute(
            "SELECT * FROM positions WHERE status = 'CLOSED' ORDER BY closed_at ASC, id ASC"
        ).fetchall()
        open_rows = book.db.execute(
            "SELECT * FROM positions WHERE status = 'OPEN' ORDER BY opened_at ASC, id ASC"
        ).fetchall()

    exit_buckets = {
        "TP_TARGET": 0,
        "TRAILING_STOP": 0,
        "SPOT_INVALIDATION": 0,
        "LOSS_LIMIT": 0,
        "TIME_FORCE_CLOSE": 0,
        "OTHER_CLOSED": 0,
    }
    pnls: list[float] = []
    wins = 0
    breakevens = 0
    losses = 0
    gross_profit = 0.0
    gross_loss = 0.0
    cum = 0.0
    peak = 0.0
    max_dd = 0.0

    for row in closed_rows:
        net = round(float(row["realized_pnl_usd"] or 0.0), 4)
        pnls.append(net)
        if net > 0.0:
            wins += 1
            gross_profit += net
        elif net < 0.0:
            losses += 1
            gross_loss += abs(net)
        else:
            breakevens += 1
        bucket = _classify_exit_bucket(row["close_reason"])
        exit_buckets[bucket] += 1
        cum += net
        peak = max(peak, cum)
        max_dd = max(max_dd, peak - cum)

    n_closed = len(pnls)
    assert sum(exit_buckets.values()) == n_closed
    assert wins + breakevens + losses == n_closed

    cvar95 = None
    if pnls:
        sorted_pnls = sorted(pnls)
        tail_n = max(1, math.ceil(0.05 * len(sorted_pnls)))
        cvar95 = round(sum(sorted_pnls[:tail_n]) / tail_n, 2)

    pf = round(gross_profit / gross_loss, 4) if gross_loss > 0 else (None if gross_profit == 0 else float("inf"))
    return {
        "version_tag": VERSION_TAG_CURRENT,
        "evidence_tier": evidence_tier,
        "closed_count": n_closed,
        "open_count": len(open_rows),
        "unresolved_open_count": len(unresolved_open or []),
        "win_count": wins,
        "breakeven_count": breakevens,
        "loss_count": losses,
        "win_rate": round(wins / n_closed, 4) if n_closed > 0 else 0.0,
        "breakeven_rate": round(breakevens / n_closed, 4) if n_closed > 0 else 0.0,
        "exit_buckets": exit_buckets,
        "realized_pnl_usd": round(sum(pnls), 2),
        "expectancy_usd": round(sum(pnls) / n_closed, 2) if n_closed > 0 else 0.0,
        "profit_factor": pf,
        "max_drawdown_close_order_usd": round(max_dd, 2),
        "cvar95_usd": cvar95,
    }


def run_spx_backtest(
    *,
    sessions: dict[str, dict[str, Any]],
    isolated_book_path: Path | str,
    delay_seconds_list: tuple[int, ...] = (0,),
    root_dir: Path | str = Path("."),
    evidence_tier: str = "B_PIT_RECONSTRUCTED",
    run_id: str | None = None,
) -> dict[str, Any]:
    """Run offline two-pass replay inside an isolated `run_id` directory without overwriting existing DBs."""
    validate_isolated_book_path(isolated_book_path, root_dir=root_dir)
    base_path = Path(isolated_book_path)
    rid = run_id or f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    run_dir = base_path.parent / f"{base_path.stem}_run_{rid}"
    run_dir.mkdir(parents=True, exist_ok=True)
    by_delay: dict[str, Any] = {}
    for delay in delay_seconds_list:
        delay_db = run_dir / f"{base_path.stem}_d{delay}{base_path.suffix}"
        validate_isolated_book_path(delay_db, root_dir=root_dir)
        if delay_db.exists():
            raise BacktestSafetyError(f"Refusing to overwrite existing backtest DB: {delay_db}")

        session_results: dict[str, Any] = {}
        for sd in sorted(sessions):
            spec = sessions[sd]
            p1 = run_spx_pass1_signals(
                session_date_et=sd,
                snapshots=spec["snapshots"],
                bars_1m=spec.get("bars_1m"),
                bars_5m_cache=spec.get("bars_5m_cache"),
                evaluation_delay_seconds=delay,
                evidence_tier=evidence_tier,
            )
            p2 = run_spx_pass2_replay(
                pass1=p1,
                quote_store=spec["quote_store"],
                spot_ticks_1m=spec.get("spot_ticks_1m", []),
                isolated_book_path=delay_db,
                delay_seconds=delay,
                stop_on_gap=True,
                root_dir=root_dir,
                evidence_tier=evidence_tier,
            )
            session_results[sd] = {"pass1": p1, "pass2": p2}
            if p2["unresolved_open_positions"] or p2["incremental_quote_plan"]:
                break

        agg_book = ShadowBook(delay_db)
        try:
            agg_unresolved = [
                u for res in session_results.values() for u in res["pass2"]["unresolved_open_positions"]
            ]
            agg_summary = summarize_isolated_book(agg_book, unresolved_open=agg_unresolved, evidence_tier=evidence_tier)
        finally:
            agg_book.close()

        by_delay[f"delay_{delay}s"] = {
            "delay_seconds": delay,
            "evidence_tier": evidence_tier,
            "version_tag": VERSION_TAG_CURRENT,
            "sessions": session_results,
            "blocked_dates": sorted(set(sessions) - set(session_results)),
            "aggregate_summary": agg_summary,
        }

    return {
        "version_tag": VERSION_TAG_CURRENT,
        "evidence_tier": evidence_tier,
        "by_delay": by_delay,
    }


def compare_pass1_against_local_observations(
    root_dir: Path | str = Path("."),
    *,
    dates: list[str] | None = None,
) -> dict[str, Any]:
    """Read `state/market_monitor.sqlite3` strictly read-only and verify Pass 1 vs stored observations."""
    ws = Path(root_dir)
    mm_db = ws / "state/market_monitor.sqlite3"
    if not mm_db.is_file():
        return {"available": False, "reason": "MISSING_LOCAL_MM_DB", "days": {}}

    conn = sqlite3.connect(f"file:{mm_db.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        snaps_by_day: dict[str, list[dict[str, Any]]] = {}
        bars_by_day: dict[str, list[dict[str, Any]]] = {}
        obs_by_day: dict[str, dict[str, dict[str, Any]]] = {}

        for row in conn.execute("SELECT bucket_at, session_date_et, payload FROM snapshots ORDER BY bucket_at ASC"):
            sd = str(row["session_date_et"])
            if dates and sd not in dates:
                continue
            snaps_by_day.setdefault(sd, []).append(json.loads(row["payload"]))

        for row in conn.execute("SELECT session_date_et, end_at, open, high, low, close, source FROM bars_5m ORDER BY end_at ASC"):
            sd = str(row["session_date_et"])
            if dates and sd not in dates:
                continue
            bars_by_day.setdefault(sd, []).append(
                {
                    "end_at": str(row["end_at"]),
                    "open": float(row["open"]),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                    "source": str(row["source"]),
                }
            )

        for row in conn.execute("SELECT bucket_at, status, payload FROM observations ORDER BY bucket_at ASC"):
            b_dt = _to_utc(str(row["bucket_at"]))
            sd = b_dt.astimezone(ET).date().isoformat()
            if dates and sd not in dates:
                continue
            obs_by_day.setdefault(sd, {})[b_dt.isoformat()] = json.loads(row["payload"])
    finally:
        conn.close()

    days_out: dict[str, Any] = {}
    for sd in sorted(snaps_by_day):
        day_snaps = snaps_by_day.get(sd, [])
        day_bars = bars_by_day.get(sd, [])
        day_obs = obs_by_day.get(sd, {})

        if not day_bars:
            days_out[sd] = {
                "status": "SKIPPED_NO_BARS_5M",
                "snapshots": len(day_snaps),
                "bars_5m": 0,
                "stored_observations": len(day_obs),
                "matched_buckets": 0,
                "diffs": [],
            }
            continue

        p1 = run_spx_pass1_signals(
            session_date_et=sd,
            snapshots=day_snaps,
            bars_5m_cache=day_bars,
            evidence_tier="C_MINUTE_OR_SIGNAL_ONLY",
        )
        p1_by_bucket = {s["bucket_at"]: s for s in p1["signals"]}

        matched = 0
        diffs: list[dict[str, Any]] = []
        for b_iso, stored in sorted(day_obs.items()):
            recomp = p1_by_bucket.get(b_iso)
            stored_status = str(stored.get("status"))
            stored_side = stored.get("side")
            if recomp is None:
                diffs.append({"bucket_at": b_iso, "stored": stored_status, "recomputed": "MISSING"})
                continue
            # A RESEARCH_CANDIDATE in live observations corresponds to CANDIDATE_NEEDS_QUOTE pre-quote in Pass 1
            recomp_status = recomp["status"]
            ok = False
            if stored_status == "RESEARCH_CANDIDATE" and recomp_status == "CANDIDATE_NEEDS_QUOTE":
                ok = (stored_side is None or stored_side == recomp.get("chosen_side"))
            elif stored_status == "NO_TRADE" and recomp_status == "NO_TRADE":
                ok = True
            elif stored_status == "NO_TRADE" and recomp_status == "CANDIDATE_NEEDS_QUOTE":
                # Could differ if post-quote check failed (thin credit / wide spread) or historical code version differed
                ok = False
                diffs.append(
                    {
                        "bucket_at": b_iso,
                        "stored": stored_status,
                        "recomputed": recomp_status,
                        "chosen_side": recomp.get("chosen_side"),
                        "note": "stored NO_TRADE vs Pass1 CANDIDATE_NEEDS_QUOTE (post-quote filter or version diff)",
                    }
                )
                continue
            if ok:
                matched += 1
            else:
                diffs.append(
                    {
                        "bucket_at": b_iso,
                        "stored": stored_status,
                        "recomputed": recomp_status,
                        "chosen_side": recomp.get("chosen_side"),
                    }
                )

        pass1_candidates = [
            {
                "bucket_at": s["bucket_at"],
                "chosen_side": s.get("chosen_side"),
                "short_strike": s.get("short_strike"),
                "long_strike": s.get("long_strike"),
            }
            for s in p1["signals"]
            if s["status"] == "CANDIDATE_NEEDS_QUOTE"
        ]
        days_out[sd] = {
            "status": "VERIFIED",
            "version_tag": VERSION_TAG_CURRENT,
            "bars_source_mode": p1["bars_source_mode"],
            "bars_5m_non_invertible_to_1m": True,
            "snapshots": len(day_snaps),
            "bars_5m": len(day_bars),
            "stored_observations": len(day_obs),
            "matched_observations": matched,
            "diff_count": len(diffs),
            "diffs": diffs,
            "pass1_candidates": pass1_candidates,
        }

    return {
        "available": True,
        "version_tag": VERSION_TAG_CURRENT,
        "days": days_out,
    }


def normalize_history_heatmap_item(item: dict[str, Any], session_date_et: str) -> dict[str, Any] | None:
    """Convert `/v1/derived/heatmap/SPX/history` row into canonical `spx_vertical` snapshot payload."""
    if not isinstance(item, dict):
        return None
    minute_at = item.get("minute_at") or item.get("generated_at")
    spot_raw = item.get("spot_usd")
    if not minute_at or spot_raw is None or isinstance(spot_raw, bool):
        return None
    try:
        spot = float(spot_raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(spot) or spot <= 0:
        return None
    exp = str(item.get("expiration") or session_date_et)
    if exp != session_date_et or str(item.get("ticker") or "SPX").upper() != "SPX":
        return None
    cells_out: list[dict[str, Any]] = []
    for c in item.get("cells") or []:
        if not isinstance(c, dict):
            continue
        k_raw = c.get("strike_usd")
        g_raw = c.get("net_dealer_gex_usd")
        if isinstance(k_raw, bool) or isinstance(g_raw, bool) or k_raw is None or g_raw is None:
            continue
        try:
            k_f = float(k_raw)
            g_f = float(g_raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(k_f) and math.isfinite(g_f):
            cells_out.append(
                {
                    "expiration": str(c.get("expiration") or exp),
                    "strike_usd": k_f,
                    "net_dealer_gex_usd": g_f,
                }
            )
    return {
        "data": {
            "ticker": "SPX",
            "session_date_et": session_date_et,
            "generated_at": str(minute_at),
            "spot_usd": spot,
            "expirations": [exp],
            "cells": cells_out,
        }
    }


def _session_snapshots(local, history, ds):
    """Use the first observed live version per bucket. History only fills uncovered buckets."""
    snapshots = {}
    skipped = 0
    # Prefer actual receipt over a nominal legacy import of the same live bucket.
    for env in sorted(local, key=lambda r: (not (r.get("metadata") or {}).get("received_at_known", True),
                                           _to_utc(r["received_at_utc"]))):
        snap = _unwrap_archived_snapshot(env)
        snapshots.setdefault(snapshot_visible_at(snap)[0], snap)
    for env in history:
        snap = normalize_history_heatmap_item(env["payload"], ds)
        if snap is None:
            skipped += 1
            continue
        snap["_archive_metadata"] = {**(env.get("metadata") or {}), "received_at_known": False}
        snapshots.setdefault(snapshot_visible_at(snap)[0], snap)
    return list(snapshots.values()), skipped


def _expected_spx_window_buckets(session_date_et: str) -> list[str]:
    """Return expected 5m Heatmap bucket start UTC ISO timestamps `[09:30, flat_by)` per trading calendar."""
    d = date.fromisoformat(session_date_et)
    if not mcal.is_nyse_trading_day(d):
        return []
    fh, fm = mcal.spx_vertical_flat_by_hm(d)
    start_et = datetime.combine(d, dtime(9, 30), tzinfo=ET)
    flat_et = datetime.combine(d, dtime(fh, fm), tzinfo=ET)
    buckets: list[str] = []
    cur = start_et
    while cur < flat_et:
        buckets.append(cur.astimezone(UTC).isoformat())
        cur += timedelta(minutes=5)
    return buckets


def _format_et_time_param(dt_et: datetime) -> str:
    if dt_et.microsecond:
        return f"{dt_et:%H:%M:%S}.{dt_et.microsecond // 1000:03d}"
    return dt_et.strftime("%H:%M:%S")


def run_pass1_from_research_archive(
    research_dir: Path | str = Path("state/research"),
    *,
    start_date: str = "2026-08-31",
    end_date: str = "2026-12-11",
) -> dict[str, Any]:
    """Run offline Pass-1 causal signal evaluation with calendar set-diff integrity checks."""
    import research_archive as ra

    start_d = date.fromisoformat(start_date)
    end_d = date.fromisoformat(end_date)
    if end_d < start_d:
        raise ValueError("end_date must be >= start_date")

    arch = ra.ResearchArchive(research_dir)
    try:
        trading_days: list[str] = []
        cur = start_d
        while cur <= end_d:
            if mcal.is_nyse_trading_day(cur):
                trading_days.append(cur.isoformat())
            cur += timedelta(days=1)

        days_out: dict[str, Any] = {}
        all_candidates: list[dict[str, Any]] = []
        complete_days = 0
        gap_or_missing_days: list[str] = []
        put_total = 0
        call_total = 0
        local_9d_candidates = 0
        backfilled_candidates = 0

        for ds in trading_days:
            expected_buckets = _expected_spx_window_buckets(ds)
            expected_set = set(expected_buckets)

            local_snaps_env = arch.read_latest_records(dataset="spx_heatmap_5m", session_date_et=ds, ticker="SPX", latest_only=False)
            hist_snaps_env = arch.read_latest_records(dataset="spx_heatmap_5m_history", session_date_et=ds, ticker="SPX")
            bars_1m_env = arch.read_latest_records(dataset="spx_bars_1m_history", session_date_et=ds, ticker="SPX")
            bars_5m_live_env = arch.read_latest_records(dataset="spx_bars_5m_live", session_date_et=ds, ticker="SPX", latest_only=False)
            bars_5m_env = arch.read_latest_records(dataset="spx_bars_5m_local_cache", session_date_et=ds, ticker="SPX")

            source_origin = "LOCAL_9D_CACHE" if local_snaps_env else "BACKFILL_HISTORY"
            snapshots, skipped_null_spot = _session_snapshots(local_snaps_env, hist_snaps_env, ds)

            bars_1m = [env["payload"] for env in bars_1m_env] if bars_1m_env else None
            if bars_1m is None and bars_5m_live_env:
                bars_5m = [dict(env["payload"], received_at_utc=env["received_at_utc"]) for env in bars_5m_live_env if env.get("received_at_utc")]
            elif bars_1m is None and bars_5m_env:
                bars_5m = [env["payload"] for env in bars_5m_env]
            else:
                bars_5m = None

            # R0-01: calendar expected bucket set diff, duplicate & misaligned audit
            observed_list: list[str] = []
            # Corrections to one key are versions. Independent keys at one slot are duplicates.
            duplicate_buckets: list[str] = []
            for source in (local_snaps_env, hist_snaps_env):
                keys_by_time = {}
                for env in source:
                    keys_by_time.setdefault(env["event_at_utc"], set()).add(env["record_key"])
                duplicate_buckets.extend(t for t, keys in keys_by_time.items() if len(keys) > 1)
            misaligned_buckets: list[str] = []
            seen_obs: set[str] = set()
            for snap in snapshots:
                b_iso, b_start, _ = snapshot_visible_at(snap)
                b_et = b_start.astimezone(ET)
                if b_et.minute % 5 != 0 or b_et.second != 0 or b_et.microsecond:
                    misaligned_buckets.append(b_iso)
                if b_iso in seen_obs:
                    duplicate_buckets.append(b_iso)
                seen_obs.add(b_iso)
                observed_list.append(b_iso)
            missing_buckets = sorted(expected_set - seen_obs)

            if not snapshots or (bars_1m is None and bars_5m is None):
                gap_or_missing_days.append(ds)
                days_out[ds] = {
                    "status": "MISSING_DATA",
                    "source_origin": source_origin,
                    "expected_snapshots": len(expected_buckets),
                    "snapshots": len(snapshots),
                    "missing_buckets_count": len(missing_buckets),
                    "missing_buckets": missing_buckets,
                    "skipped_null_spot_snapshots": skipped_null_spot,
                    "duplicate_buckets_count": len(duplicate_buckets),
                    "misaligned_buckets_count": len(misaligned_buckets),
                    "bars_1m_count": len(bars_1m or []),
                    "bars_5m_cache_count": len(bars_5m or []),
                    "candidates_count": 0,
                }
                continue

            p1 = run_spx_pass1_signals(
                session_date_et=ds,
                snapshots=snapshots,
                bars_1m=bars_1m,
                bars_5m_cache=bars_5m,
                evidence_tier="B_PIT_RECONSTRUCTED" if bars_1m is not None else "C_MINUTE_OR_SIGNAL_ONLY",
            )
            cands = [s for s in p1["signals"] if s["status"] == "CANDIDATE_NEEDS_QUOTE"]
            unavail = [s for s in p1["signals"] if s["status"] == "DATA_UNAVAILABLE"]
            no_trade = [s for s in p1["signals"] if s["status"] == "NO_TRADE"]
            waiting = [s for s in p1["signals"] if s["status"] == "WAITING"]
            abnormal_waiting = [
                s["bucket_at"]
                for s in waiting
                if _to_utc(str(s["bucket_at"])).astimezone(ET).time() >= dtime(10, 0)
            ]

            d_put = sum(1 for c in cands if c.get("chosen_side") == "PUT_CREDIT")
            d_call = sum(1 for c in cands if c.get("chosen_side") == "CALL_CREDIT")
            put_total += d_put
            call_total += d_call
            if source_origin == "LOCAL_9D_CACHE":
                local_9d_candidates += len(cands)
            else:
                backfilled_candidates += len(cands)

            has_integrity_gap = bool(
                missing_buckets
                or duplicate_buckets
                or misaligned_buckets
                or skipped_null_spot > 0
                or unavail
                or abnormal_waiting
            )
            if has_integrity_gap:
                gap_or_missing_days.append(ds)
                day_status = "PARTIAL_OR_GAP"
            else:
                complete_days += 1
                day_status = "COMPLETE"

            slim_cands = [
                {
                    "session_date_et": ds,
                    "source_origin": source_origin,
                    "bucket_at": c["bucket_at"],
                    "decision_now_utc": c["decision_now_utc"],
                    "chosen_side": c["chosen_side"],
                    "short_strike": c["short_strike"],
                    "long_strike": c["long_strike"],
                    "short_symbol": c["short_symbol"],
                    "long_symbol": c["long_symbol"],
                    "spot_usd": c["spot_usd"],
                    "invalidation_spot": c["invalidation_spot"],
                    "structures": c["structures"],
                }
                for c in cands
            ]
            all_candidates.extend(slim_cands)

            days_out[ds] = {
                "status": day_status,
                "source_origin": source_origin,
                "bars_source_mode": p1["bars_source_mode"],
                "expected_snapshots": len(expected_buckets),
                "snapshots": len(snapshots),
                "missing_buckets_count": len(missing_buckets),
                "missing_buckets": missing_buckets,
                "duplicate_buckets_count": len(duplicate_buckets),
                "misaligned_buckets_count": len(misaligned_buckets),
                "skipped_null_spot_snapshots": skipped_null_spot,
                "abnormal_waiting_count": len(abnormal_waiting),
                "abnormal_waiting_buckets": abnormal_waiting,
                "bars_1m_count": len(bars_1m or []),
                "bars_5m_cache_count": len(bars_5m or []),
                "signals_total": len(p1["signals"]),
                "waiting": len(waiting),
                "no_trade": len(no_trade),
                "data_unavailable": len(unavail),
                "data_unavailable_reasons": sorted({str(u.get("reason") or "") for u in unavail})[:5],
                "candidates_count": len(cands),
                "put_candidates": d_put,
                "call_candidates": d_call,
                "candidates": slim_cands,
            }

        n_cand = len(all_candidates)
        unique_cand_days = sorted({c["session_date_et"] for c in all_candidates})
        return {
            "version_tag": VERSION_TAG_CURRENT,
            "research_dir": str(research_dir),
            "start_date": start_date,
            "end_date": end_date,
            "trading_days_total": len(trading_days),
            "complete_days": complete_days,
            "partial_or_gap_days_count": len(gap_or_missing_days),
            "partial_or_gap_days": gap_or_missing_days,
            "candidates_summary": {
                "total_candidates": n_cand,
                "unique_candidate_days_count": len(unique_cand_days),
                "unique_candidate_days": unique_cand_days,
                "put_credit": put_total,
                "call_credit": call_total,
                "from_local_9d_cache": local_9d_candidates,
                "from_backfilled_history": backfilled_candidates,
            },
            "pass2_pit_quote_cost_estimate": {
                "formula": "2 * (1 + m) units per spread candidate evaluated",
                "candidate_slots_to_screen_entry": n_cand,
                "entry_quote_screening_units": 2 * n_cand,
                "if_avg_20m_per_unique_day_trade": 42 * len(unique_cand_days),
                "if_avg_60m_per_unique_day_trade": 122 * len(unique_cand_days),
                "upper_bound_all_candidates_avg_20m": 42 * n_cand,
                "upper_bound_all_candidates_avg_60m": 122 * n_cand,
            },
            "candidates": all_candidates,
            "days": days_out,
        }
    finally:
        arch.close()


def parse_contract_at_time_quote(
    payload: dict[str, Any],
    *,
    expected_symbol: str | None = None,
    expected_requested_at: str | None = None,
) -> dict[str, Any] | None:
    """Parse `/v1/options/contract-at-time/{contract}` response with strict OCC, requested_at & quoted_at checks."""
    if not isinstance(payload, dict):
        return None
    meta = payload.get("_meta") or {}
    if not isinstance(meta, dict) or meta.get("stale"):
        return None
    data = payload.get("data", payload)
    if not isinstance(data, dict) or data.get("unavailable"):
        return None
    sym = str(data.get("contract_symbol") or data.get("symbol") or "").strip().upper()
    if expected_symbol is not None and sym != expected_symbol.strip().upper():
        return None
    # R0-04: require explicit quoted_at; never substitute `as_of` for missing quote time
    raw_qt = data.get("quoted_at")
    if not data.get("requested_at"):
        return None
    if expected_requested_at is not None:
        try:
            if _to_utc(str(data["requested_at"])) != _to_utc(expected_requested_at):
                return None
        except (InvalidData, TypeError, ValueError):
            return None
    bid_raw = data.get("bid_usd")
    ask_raw = data.get("ask_usd")
    if not sym or not raw_qt or bid_raw is None or ask_raw is None:
        return None
    if isinstance(bid_raw, bool) or isinstance(ask_raw, bool):
        return None
    try:
        q_dt = _to_utc(str(raw_qt))
        if not timedelta(0) <= _to_utc(str(data["requested_at"])) - q_dt <= timedelta(seconds=15):
            return None
        bid = float(bid_raw)
        ask = float(ask_raw)
    except (InvalidData, TypeError, ValueError):
        return None
    if not math.isfinite(bid) or not math.isfinite(ask) or bid < 0 or ask < 0 or bid > ask:
        return None
    if bid == 0.0 and ask == 0.0:
        return None
    return {
        "contract_symbol": sym,
        "quoted_at": q_dt.isoformat(),
        "requested_at": data.get("requested_at"),
        "bid_usd": bid,
        "ask_usd": ask,
        "traded_at": data.get("traded_at"),
        "last_usd": data.get("last_usd"),
    }


def evaluate_pass2_entry_screen(
    research_dir: Path | str = Path("state/research"),
    pass1_json_path: Path | str = Path("state/research/spx_pass1_73d_summary_2026-12-12.json"),
) -> dict[str, Any]:
    """Evaluate all Pass-1 candidate slots against archived PIT entry quotes."""
    import research_archive as ra

    p1_doc = json.loads(Path(pass1_json_path).read_text(encoding="utf-8"))
    candidates = list(p1_doc.get("candidates") or [])
    arch = ra.ResearchArchive(research_dir)
    try:
        # Store raw envelopes keyed by record_key so expected OCC & requested_at are verified per candidate
        raw_pit_by_key: dict[str, dict[str, Any]] = {}
        for env in arch.read_latest_records(dataset="spx_option_pit_quote"):
            raw_pit_by_key[str(env["record_key"])] = env["payload"]

        # Reconstruct Pass-1 base_payload per (session_date_et, bucket_at)
        cand_by_day: dict[str, list[dict[str, Any]]] = {}
        for c in candidates:
            cand_by_day.setdefault(str(c["session_date_et"]), []).append(c)

        base_by_bucket: dict[tuple[str, str], dict[str, Any]] = {}
        for ds in sorted(cand_by_day):
            local_snaps = arch.read_latest_records(dataset="spx_heatmap_5m", session_date_et=ds, ticker="SPX", latest_only=False)
            hist_snaps = arch.read_latest_records(dataset="spx_heatmap_5m_history", session_date_et=ds, ticker="SPX")
            bars_1m_env = arch.read_latest_records(dataset="spx_bars_1m_history", session_date_et=ds, ticker="SPX")
            bars_5m_live_env = arch.read_latest_records(dataset="spx_bars_5m_live", session_date_et=ds, ticker="SPX", latest_only=False)
            bars_5m_env = arch.read_latest_records(dataset="spx_bars_5m_local_cache", session_date_et=ds, ticker="SPX")
            snaps, _ = _session_snapshots(local_snaps, hist_snaps, ds)
            bars_1m = [env["payload"] for env in bars_1m_env] if bars_1m_env else None
            if bars_1m is None and bars_5m_live_env:
                bars_5m = [dict(env["payload"], received_at_utc=env["received_at_utc"]) for env in bars_5m_live_env if env.get("received_at_utc")]
            elif bars_1m is None and bars_5m_env:
                bars_5m = [env["payload"] for env in bars_5m_env]
            else:
                bars_5m = None
            p1_day = run_spx_pass1_signals(
                session_date_et=ds,
                snapshots=snaps,
                bars_1m=bars_1m,
                bars_5m_cache=bars_5m,
            )
            for sig in p1_day["signals"]:
                if sig["status"] == "CANDIDATE_NEEDS_QUOTE":
                    base_by_bucket[(ds, str(sig["bucket_at"]))] = sig

        evaluated: list[dict[str, Any]] = []
        passed_list: list[dict[str, Any]] = []
        reject_reasons: dict[str, int] = {}
        quotes_both_legs = 0
        passed_put = 0
        passed_call = 0

        for cand in candidates:
            ds = str(cand["session_date_et"])
            b_iso = str(cand["bucket_at"])
            dec_utc = _to_utc(str(cand["decision_now_utc"]))
            dec_et = dec_utc.astimezone(ET)
            time_et = _format_et_time_param(dec_et)
            s_sym = str(cand["short_symbol"]).upper()
            l_sym = str(cand["long_symbol"]).upper()
            s_key = f"spx_pit_entry:{ds}:{time_et}:{s_sym}"
            l_key = f"spx_pit_entry:{ds}:{time_et}:{l_sym}"

            raw_sq = raw_pit_by_key.get(s_key)
            raw_lq = raw_pit_by_key.get(l_key)
            sq = parse_contract_at_time_quote(raw_sq, expected_symbol=s_sym, expected_requested_at=dec_utc.isoformat()) if raw_sq else None
            lq = parse_contract_at_time_quote(raw_lq, expected_symbol=l_sym, expected_requested_at=dec_utc.isoformat()) if raw_lq else None
            if sq is None or lq is None:
                reason = "MISSING_ZERO_OR_MISMATCHED_LEG_QUOTE"
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason})
                continue

            # R0-04: validate EACH leg independently inside [dec_utc - 15s, dec_utc] BEFORE min()
            sq_dt = _to_utc(sq["quoted_at"])
            lq_dt = _to_utc(lq["quoted_at"])
            if not (
                (dec_utc - timedelta(seconds=15) <= sq_dt <= dec_utc)
                and (dec_utc - timedelta(seconds=15) <= lq_dt <= dec_utc)
            ):
                reason = "LEG_QUOTE_STALE_OR_FUTURE"
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason})
                continue

            quotes_both_legs += 1
            quoted_at = min(sq_dt, lq_dt).isoformat()
            right = "P" if cand["chosen_side"] == "PUT_CREDIT" else "C"
            q_dict = {
                "root": "SPXW",
                "right": right,
                "short_strike": float(cand["short_strike"]),
                "long_strike": float(cand["long_strike"]),
                "short_bid": float(sq["bid_usd"]),
                "short_ask": float(sq["ask_usd"]),
                "long_bid": float(lq["bid_usd"]),
                "long_ask": float(lq["ask_usd"]),
                "quoted_at": quoted_at,
                "short_quoted_at": sq["quoted_at"],
                "long_quoted_at": lq["quoted_at"],
            }
            sig_full = base_by_bucket.get((ds, b_iso))
            if sig_full is None:
                reason = "MISSING_BASE_PAYLOAD"
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason})
                continue

            # R0-04: cross-check recomputed strikes against input manifest
            if (
                str(sig_full.get("short_symbol")).upper() != s_sym
                or str(sig_full.get("long_symbol")).upper() != l_sym
            ):
                reason = "STRIKE_MISMATCH_WITH_PASS1"
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason, "quote": q_dict})
                continue

            eval_payload = {
                **sig_full["base_payload"],
                "side": cand["chosen_side"],
                "day_pnl_usd": 0.0,
                "quote": q_dict,
            }
            try:
                verdict = evaluate(eval_payload, dec_et)
            except InvalidData as exc:
                reason = str(exc)
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason, "quote": q_dict})
                continue

            if verdict.status not in ("CANDIDATE_PUT_CREDIT", "CANDIDATE_CALL_CREDIT"):
                reason = ", ".join(verdict.reasons) or verdict.status
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason, "quote": q_dict})
                continue

            width = abs(float(cand["short_strike"]) - float(cand["long_strike"]))
            econ = compute_vertical_economics(float(sq["bid_usd"]), float(lq["ask_usd"]), width)
            if econ["stressed_max_loss_usd"] > 500.0:
                reason = "STRESSED_MAX_LOSS_GT_500"
                reject_reasons[reason] = reject_reasons.get(reason, 0) + 1
                evaluated.append({**cand, "passed": False, "reject_reason": reason, "quote": q_dict, "economics": econ})
                continue

            if cand["chosen_side"] == "PUT_CREDIT":
                passed_put += 1
            else:
                passed_call += 1
            rec = {
                **cand,
                "passed": True,
                "verdict_status": verdict.status,
                "quote": q_dict,
                "economics": econ,
            }
            evaluated.append(rec)
            passed_list.append(rec)

        unique_passed_days = sorted({r["session_date_et"] for r in passed_list})
        avg_net_credit = (
            round(sum(r["economics"]["net_credit"] for r in passed_list) / len(passed_list), 4)
            if passed_list
            else 0.0
        )
        avg_stressed_loss = (
            round(sum(r["economics"]["stressed_max_loss_usd"] for r in passed_list) / len(passed_list), 2)
            if passed_list
            else 0.0
        )
        return {
            "version_tag": VERSION_TAG_CURRENT,
            "total_pass1_candidates": len(candidates),
            "quotes_available_both_legs": quotes_both_legs,
            "passed_entry_candidates": len(passed_list),
            "passed_put_credit": passed_put,
            "passed_call_credit": passed_call,
            "unique_passed_days_count": len(unique_passed_days),
            "unique_passed_days": unique_passed_days,
            "avg_net_credit_points": avg_net_credit,
            "avg_stressed_max_loss_usd": avg_stressed_loss,
            "rejection_reasons_breakdown": dict(sorted(reject_reasons.items(), key=lambda kv: -kv[1])),
            "pass2_exit_tracking_cost_estimate": {
                "formula": "2 * m units per opened trade (1m dual-leg PIT marks)",
                "one_trade_per_passed_day_m20": 40 * len(unique_passed_days),
                "one_trade_per_passed_day_m60": 120 * len(unique_passed_days),
                "all_passed_slots_m20": 40 * len(passed_list),
                "all_passed_slots_m60": 120 * len(passed_list),
            },
            "passed_candidates": passed_list,
            "evaluated": evaluated,
        }
    finally:
        arch.close()


def _trading_dates_in_range(start_date: str, end_date: str) -> list[date]:
    d_cur = date.fromisoformat(start_date)
    d_end = date.fromisoformat(end_date)
    if d_end < d_cur:
        raise ValueError("end_date must be >= start_date")
    days: list[date] = []
    while d_cur <= d_end:
        if mcal.is_nyse_trading_day(d_cur):
            days.append(d_cur)
        d_cur += timedelta(days=1)
    return days


def load_session_quotes(arch: Any, ds: str) -> OfflineQuoteStore:
    """PIT is evidence for one exact query. Live versions require receipt before use."""
    store = OfflineQuoteStore()
    # Older live monitors archived one validated SPXW spread rather than raw legs.
    for env in arch.read_latest_records(dataset="spx_candidate_quote", session_date_et=ds,
                                       ticker="SPX", latest_only=False):
        spread = env.get("payload")
        if (not isinstance(spread, dict) or spread.get("root") != "SPXW"
                or not (env.get("metadata") or {}).get("received_at_known")
                or not env.get("received_at_utc")):
            continue
        for leg in ("short", "long"):
            try:
                symbol = mm.osi_option(ds, spread["right"], float(spread[f"{leg}_strike"]))
                store.add_quote(contract_symbol=symbol, quoted_at=str(spread[f"{leg}_quoted_at"]),
                                received_at_utc=env["received_at_utc"], bid_usd=spread[f"{leg}_bid"],
                                ask_usd=spread[f"{leg}_ask"], source_dataset="spx_candidate_quote")
            except (KeyError, ValueError, TypeError, OverflowError, mm.DataUnavailable):
                continue
    # Load persisted coalescing intervals and WS archive gaps (fail-closed on query error when table exists).
    arch_conn = getattr(arch, "conn", None)
    arch_root = getattr(arch, "root_dir", None)
    if arch_conn is not None:
        try:
            tbls = {
                str(r[0]) for r in arch_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "archive_sampling_intervals" in tbls:
                for si_tk, si_s, si_e, si_hb in arch_conn.execute(
                    """SELECT ticker, window_start_utc, window_end_utc, heartbeat_seconds
                         FROM archive_sampling_intervals
                        WHERE session_date_et = ? AND dataset = 'ws_option_quote'""",
                    (ds,),
                ).fetchall():
                    store.add_coalesced_window(
                        contract_symbol=str(si_tk),
                        start_utc=str(si_s),
                        end_utc=str(si_e),
                        heartbeat_seconds=float(si_hb or 1.0),
                    )
            if "archive_gaps" in tbls:
                for g_tk, g_s, g_e in arch_conn.execute(
                    """SELECT ticker, window_start_utc, window_end_utc
                         FROM archive_gaps
                        WHERE session_date_et = ? AND dataset IN ('ws_option_quote', '*')""",
                    (ds,),
                ).fetchall():
                    if not g_s:
                        store.sampling_check_error = "archive_gap_missing_window_start_utc"
                        break
                    store.add_archive_gap_window(
                        contract_symbol=str(g_tk or "*"),
                        start_utc=str(g_s),
                        end_utc=str(g_e or g_s),
                    )
            if not store.sampling_check_error and "archive_gap_chunks" in tbls and arch_root is not None:
                import research_archive as _ra
                gap_root = (Path(arch_root).resolve() / "gap_chunks").resolve()
                gc_cols = {
                    str(r[1]) for r in arch_conn.execute("PRAGMA table_info(archive_gap_chunks)").fetchall()
                }
                sha_expr = "sha256" if "sha256" in gc_cols else "''"
                cnt_expr = "record_count" if "record_count" in gc_cols else "NULL"
                for rel_path, fmt, exp_sha, exp_cnt in arch_conn.execute(
                    f"""SELECT rel_path, COALESCE(storage_format, 'jsonl.zst'),
                               {sha_expr}, {cnt_expr}
                          FROM archive_gap_chunks
                         WHERE session_date_et = ? AND dataset IN ('ws_option_quote', '*')""",
                    (ds,),
                ).fetchall():
                    gp = (Path(arch_root).resolve() / str(rel_path)).resolve()
                    try:
                        in_gaps = gp.is_relative_to(gap_root)
                    except ValueError:
                        in_gaps = False
                    if not in_gaps or not gp.is_file():
                        store.sampling_check_error = f"missing_or_escaped_gap_chunk:{rel_path}"
                        break
                    sha_s = str(exp_sha or "").strip().lower()
                    if sha_s and (not _ra._HEX64_RE.fullmatch(sha_s) or _ra._file_sha256(gp) != sha_s):
                        store.sampling_check_error = f"gap_chunk_sha256_mismatch:{rel_path}"
                        break
                    if exp_cnt is not None and int(exp_cnt) < 0:
                        store.sampling_check_error = f"gap_chunk_negative_record_count:{rel_path}"
                        break
                    line_cnt = 0
                    with _ra._open_chunk_text_read(gp, str(fmt)) as fh:
                        for raw_line in fh:
                            s = raw_line.strip()
                            if not s:
                                continue
                            g = json.loads(s)
                            if not isinstance(g, dict):
                                store.sampling_check_error = f"gap_chunk_non_dict_line:{rel_path}"
                                break
                            line_cnt += 1
                            if g.get("dataset") in ("ws_option_quote", "*"):
                                if not g.get("window_start_utc"):
                                    store.sampling_check_error = f"gap_chunk_missing_window_start_utc:{rel_path}"
                                    break
                                store.add_archive_gap_window(
                                    contract_symbol=str(g.get("ticker") or "*"),
                                    start_utc=str(g["window_start_utc"]),
                                    end_utc=str(g.get("window_end_utc") or g["window_start_utc"]),
                                )
                    if store.sampling_check_error:
                        break
                    if exp_cnt is not None and line_cnt != int(exp_cnt):
                        store.sampling_check_error = f"gap_chunk_record_count_mismatch:{rel_path}"
                        break
        except Exception as exc:
            store.sampling_check_error = f"{type(exc).__name__}:{str(exc)[:120]}"
    for dataset in ("spx_option_pit_quote", "ws_option_quote", "spx_rest_quote"):
        pit = dataset == "spx_option_pit_quote"
        for env in arch.read_latest_records(dataset=dataset, session_date_et=ds, latest_only=pit):
            payload = env.get("payload") or {}
            env_meta = env.get("metadata") if isinstance(env.get("metadata"), dict) else {}
            data = payload.get("data", payload)
            sym = str(env.get("ticker") or "").upper()
            if not isinstance(data, dict) or not sym or not data.get("quoted_at"):
                continue
            if dataset == "ws_option_quote" and data.get("quote_mode") != "live":
                # A degraded update invalidates a prior good live state without implying a fill.
                data = dict(data, bid_usd=None, ask_usd=None)
            if pit:
                data = parse_contract_at_time_quote(payload, expected_symbol=sym,
                                                    expected_requested_at=env["event_at_utc"])
                if not data:
                    continue
                requested = _to_utc(data["requested_at"])
                received = requested
            else:
                requested = None
                received = env.get("received_at_utc")
                if not received or not env_meta.get("received_at_known", True) or str(data.get("contract_symbol") or "").upper() != sym:
                    continue
            try:
                bid, ask = data.get("bid_usd"), data.get("ask_usd")
                if isinstance(bid, bool) or isinstance(ask, bool):
                    raise ValueError("Boolean price")
                bid, ask = float(bid), float(ask)
            except (TypeError, ValueError, OverflowError):
                bid = ask = None
            try:
                if dataset == "ws_option_quote":
                    if env_meta.get("coalesced_prior_start_utc") and env_meta.get("coalesced_prior_end_utc"):
                        store.add_coalesced_window(
                            contract_symbol=sym,
                            start_utc=str(env_meta["coalesced_prior_start_utc"]),
                            end_utc=str(env_meta["coalesced_prior_end_utc"]),
                            heartbeat_seconds=float(env_meta.get("coalesce_heartbeat_s") or 1.0),
                        )
                    if env_meta.get("coalesced_prior_rx_start_utc") and env_meta.get("coalesced_prior_rx_end_utc"):
                        store.add_coalesced_window(
                            contract_symbol=sym,
                            start_utc=str(env_meta["coalesced_prior_rx_start_utc"]),
                            end_utc=str(env_meta["coalesced_prior_rx_end_utc"]),
                            heartbeat_seconds=float(env_meta.get("coalesce_heartbeat_s") or 1.0),
                        )
                store.add_quote(
                    contract_symbol=sym,
                    quoted_at=str(data["quoted_at"]),
                    bid_usd=bid,
                    ask_usd=ask,
                    received_at_utc=received,
                    requested_at=requested,
                    archive_completeness=env_meta.get("archive_completeness"),
                    coalesce_heartbeat_s=float(env_meta.get("coalesce_heartbeat_s") or 0.0),
                    source_dataset=dataset,
                )
            except (InvalidData, TypeError, ValueError):
                continue
    return store


def plan_exit_quote_backfill(
    research_dir: Path | str,
    entry_eval_json_path: Path | str,
    *,
    avg_hold_minutes: int = 20,
) -> dict[str, Any]:
    """Generate serialized, deduplicated PIT exit-quote plan starting at first eligible trade without 5m->1m splitting (R1-02)."""
    import research_archive as ra

    eval_doc = json.loads(Path(entry_eval_json_path).read_text(encoding="utf-8"))
    passed = list(eval_doc.get("passed_candidates") or [])
    if "passed_candidates" not in eval_doc:
        passed = [c for c in (eval_doc.get("evaluated") or []) if c.get("passed")]

    passed_by_day: dict[str, list[dict[str, Any]]] = {}
    for cand in passed:
        ds = str(cand.get("session_date_et") or "")
        if not ds and cand.get("decision_now_utc"):
            ds = _to_utc(str(cand["decision_now_utc"])).astimezone(ET).date().isoformat()
        if ds:
            passed_by_day.setdefault(ds, []).append(cand)
    for ds in passed_by_day:
        passed_by_day[ds].sort(key=lambda c: str(c.get("decision_now_utc") or ""))

    arch = ra.ResearchArchive(research_dir)
    try:
        refused_5m_to_1m_split_days: list[str] = []
        missing_spot_1m_days: list[str] = []
        eligible_day_plans: list[dict[str, Any]] = []
        planned_keys: set[tuple[str, str, str]] = set()
        reused_archived_quotes_count = 0
        exit_queries: list[dict[str, Any]] = []
        hold_m = max(1, int(avg_hold_minutes))

        for ds in sorted(passed_by_day):
            first_cand = passed_by_day[ds][0]
            bars_1m_env = arch.read_latest_records(dataset="spx_bars_1m_history", session_date_et=ds, ticker="SPX")
            if not bars_1m_env:
                missing_spot_1m_days.append(ds)
                has_5m = bool(
                    arch.read_latest_records(dataset="spx_bars_5m_live", session_date_et=ds, ticker="SPX", latest_only=False)
                    or arch.read_latest_records(dataset="spx_bars_5m_local_cache", session_date_et=ds, ticker="SPX")
                )
                if has_5m:
                    refused_5m_to_1m_split_days.append(ds)
                continue

            spot_vis_minutes: set[str] = set()
            for env in bars_1m_env:
                p = env.get("payload") or {}
                raw_t = p.get("bar_at") or env.get("event_at_utc")
                if raw_t:
                    spot_vis_minutes.add((_to_utc(str(raw_t)) + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M"))

            dec_utc = _to_utc(str(first_cand["decision_now_utc"]))
            flat_utc = _session_flat_cutoff_utc(ds)
            s_sym = str(first_cand["short_symbol"]).strip().upper()
            l_sym = str(first_cand["long_symbol"]).strip().upper()

            day_new_units = 0
            day_reused = 0
            day_missing_spot: list[str] = []
            max_mark_utc = min(flat_utc, dec_utc + timedelta(minutes=hold_m))
            store = load_session_quotes(arch, ds)
            cur_t = dec_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
            minutes_until_flat = max(0, math.ceil((flat_utc - dec_utc).total_seconds() / 60))

            while cur_t <= max_mark_utc:
                if cur_t.strftime("%Y-%m-%dT%H:%M") not in spot_vis_minutes:
                    day_missing_spot.append(cur_t.isoformat())
                t_et = _format_et_time_param(cur_t.astimezone(ET))
                found = {q["contract_symbol"] for q in store.lookup([s_sym, l_sym], cur_t)["data"]["quotes"]}
                for leg_role, sym in (("short", s_sym), ("long", l_sym)):
                    key = (ds, t_et, sym)
                    if sym in found:
                        reused_archived_quotes_count += 1
                        day_reused += 1
                        continue
                    if key in planned_keys:
                        continue
                    planned_keys.add(key)
                    day_new_units += 1
                    exit_queries.append(
                        {
                            "task_key": f"spx_pit_entry:{ds}:{t_et}:{sym}",
                            "purpose": "exit",
                            "session_date_et": ds,
                            "time_et": t_et,
                            "at_utc": cur_t.isoformat(),
                            "contract_symbol": sym,
                            "leg_role": leg_role,
                            "entry_bucket_at": first_cand.get("bucket_at"),
                        }
                    )
                cur_t += timedelta(minutes=1)

            eligible_day_plans.append(
                {
                    "session_date_et": ds,
                    "first_candidate_decision_utc": dec_utc.isoformat(),
                    "short_symbol": s_sym,
                    "long_symbol": l_sym,
                    "minutes_until_flat": minutes_until_flat,
                    "planned_hold_minutes": min(hold_m, minutes_until_flat),
                    "new_exit_units": day_new_units,
                    "reused_archived_quotes": day_reused,
                    "missing_spot_1m_in_hold_window": day_missing_spot,
                }
            )

        total_units = len(exit_queries)
        first_pilot = eligible_day_plans[0] if eligible_day_plans else None
        return {
            "action": "plan_exit_quote_backfill",
            "version_tag": VERSION_TAG_CURRENT,
            "network_calls_made": 0,
            "serialization_rule": "first_eligible_candidate_per_1m_day_single_spread_only",
            "avg_hold_minutes": hold_m,
            "passed_days_total": len(passed_by_day),
            "eligible_1m_days_count": len(eligible_day_plans),
            "missing_spot_1m_days": missing_spot_1m_days,
            "refused_5m_to_1m_split_days": refused_5m_to_1m_split_days,
            "reused_archived_quotes_count": reused_archived_quotes_count,
            "deduplicated_new_exit_units_total": total_units,
            "one_trade_pilot_units": first_pilot["new_exit_units"] if first_pilot else 0,
            "first_trade_pilot": first_pilot,
            "per_day_plans": eligible_day_plans,
            "exit_queries": exit_queries,
            "sample_exit_queries": exit_queries[:40],
        }
    finally:
        arch.close()


def run_replay_backtest_from_archive(
    research_dir: Path | str,
    *,
    start_date: str,
    end_date: str,
    out_dir: Path | str,
    run_id: str | None = None,
    delay_seconds_list: tuple[int, ...] = (0,),
    root_dir: Path | str = Path("."),
) -> dict[str, Any]:
    """Run closed-loop isolated Pass-1 + Pass-2 replay directly from archived market/quote data (zero network)."""
    import research_archive as ra

    days = _trading_dates_in_range(start_date, end_date)
    arch = ra.ResearchArchive(research_dir)
    try:
        sessions: dict[str, dict[str, Any]] = {}
        refused_5m_split_days: list[str] = []
        incomplete_days: list[str] = []
        for d in days:
            ds = d.isoformat()
            local_snaps = arch.read_latest_records(dataset="spx_heatmap_5m", session_date_et=ds, ticker="SPX", latest_only=False)
            hist_snaps = arch.read_latest_records(dataset="spx_heatmap_5m_history", session_date_et=ds, ticker="SPX")
            snapshots, _ = _session_snapshots(local_snaps, hist_snaps, ds)
            if not snapshots:
                incomplete_days.append(ds)
                continue
            ev_tier = "B_PIT_RECONSTRUCTED"

            bars_1m_env = arch.read_latest_records(dataset="spx_bars_1m_history", session_date_et=ds, ticker="SPX")
            bars_5m_live_env = arch.read_latest_records(dataset="spx_bars_5m_live", session_date_et=ds, ticker="SPX", latest_only=False)
            bars_5m_env = arch.read_latest_records(dataset="spx_bars_5m_local_cache", session_date_et=ds, ticker="SPX")
            live_spot_env = arch.read_latest_records(dataset="spx_spot_1m_live", session_date_et=ds, ticker="SPX", latest_only=False)

            bars_1m = [env["payload"] for env in bars_1m_env] if bars_1m_env else None
            if bars_1m is None and bars_5m_live_env:
                bars_5m = [dict(env["payload"], received_at_utc=env["received_at_utc"]) for env in bars_5m_live_env if env.get("received_at_utc")]
            elif bars_1m is None and bars_5m_env:
                bars_5m = [env["payload"] for env in bars_5m_env]
            else:
                bars_5m = None
            if bars_1m is None and bars_5m is not None and not live_spot_env:
                refused_5m_split_days.append(ds)
                continue
            if not bars_1m and not bars_5m:
                incomplete_days.append(ds)
                continue
            observed = {snapshot_visible_at(snap)[0] for snap in snapshots}
            if set(_expected_spx_window_buckets(ds)) - observed:
                incomplete_days.append(ds)

            spot_ticks_1m: list[dict[str, Any]] = []
            if bars_1m:
                spot_ticks_1m.extend(bars_1m)
            for env in live_spot_env:
                p = env.get("payload") or {}
                if p.get("spot_usd") is not None and p.get("spot_at") and env.get("received_at_utc"):
                    spot_ticks_1m.append({"at": p["spot_at"], "spot_usd": p["spot_usd"], "received_at_utc": env["received_at_utc"]})

            q_store = load_session_quotes(arch, ds)

            sessions[ds] = {
                "snapshots": snapshots,
                "bars_1m": bars_1m,
                "bars_5m_cache": bars_5m,
                "spot_ticks_1m": spot_ticks_1m,
                "quote_store": q_store,
                "evidence_tier": ev_tier,
            }
    finally:
        arch.close()

    if not sessions:
        return {
            "action": "run_replay_backtest_from_archive",
            "status": "PARTIAL" if refused_5m_split_days or incomplete_days else "NO_SESSIONS",
            "incomplete_days": incomplete_days,
            "start_date": start_date,
            "end_date": end_date,
            "network_calls_made": 0,
            "by_delay": {},
            "incremental_quote_plan": [],
            "missing_spot_minutes": [],
            "refused_5m_to_1m_split_days": refused_5m_split_days,
        }

    out_path = Path(out_dir)
    if not out_path.is_absolute():
        out_path = Path(root_dir) / out_path
    out_path.mkdir(parents=True, exist_ok=True)
    res = run_spx_backtest(
        sessions=sessions,
        isolated_book_path=out_path / "spx_replay_book.sqlite3",
        delay_seconds_list=delay_seconds_list,
        root_dir=root_dir,
        run_id=run_id,
    )
    inc_plan: list[dict[str, Any]] = []
    miss_spot: list[str] = []
    for d_info in res["by_delay"].values():
        for ds, s_res in d_info["sessions"].items():
            for q_item in s_res["pass2"]["incremental_quote_plan"]:
                inc_plan.append({"session_date_et": ds, "delay_seconds": d_info["delay_seconds"], **q_item})
            miss_spot.extend(s_res["pass2"]["missing_spot_minutes"])
    return {
        "action": "run_replay_backtest_from_archive",
        "incomplete_days": incomplete_days,
        "status": "PARTIAL" if (inc_plan or miss_spot or incomplete_days or refused_5m_split_days or len(sessions) != len(days)
                                or any(d["aggregate_summary"]["unresolved_open_count"] for d in res["by_delay"].values())) else "COMPLETED",
        "start_date": start_date,
        "end_date": end_date,
        "network_calls_made": 0,
        "sessions_count": len(sessions),
        "refused_5m_to_1m_split_days": refused_5m_split_days,
        "incremental_quote_plan": inc_plan,
        "missing_spot_minutes": miss_spot,
        **res,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline SPX Causal Two-Pass Backtest CLI (Phase C)")
    parser.add_argument("--root-dir", default=".", help="Workspace root directory")
    parser.add_argument("--research-dir", default="state/research", help="Research archive directory")
    parser.add_argument("--dates", default=None, help="Comma-separated YYYY-MM-DD dates")
    parser.add_argument("--start", default="2026-08-31", help="Start trading date YYYY-MM-DD")
    parser.add_argument("--end", default="2026-12-11", help="End trading date YYYY-MM-DD")
    parser.add_argument("--pass1-local-9d", action="store_true", help="Run Pass 1 signal check against read-only local observations")
    parser.add_argument("--pass1-archive", action="store_true", help="Run offline Pass 1 signals across archived days in state/research")
    parser.add_argument("--screen-entries", action="store_true", help="Evaluate archived Pass-1 candidates against PIT entry quotes")
    parser.add_argument("--plan-exit-quotes", action="store_true", help="Plan deduplicated serialized PIT exit quotes (zero network)")
    parser.add_argument("--replay-backtest", action="store_true", help="Run isolated closed-loop Pass-1 + Pass-2 replay from archive (zero network)")
    parser.add_argument("--pass1-json", default="state/research/spx_pass1_73d_summary_2026-12-12.json", help="Pass-1 summary JSON path")
    parser.add_argument("--entry-eval-json", default="state/research/spx_entry_screen_eval_2026-12-13.json", help="Entry screen evaluation JSON path")
    parser.add_argument("--avg-hold-minutes", type=int, default=20, help="Average hold minutes for exit quote planning (default 20)")
    parser.add_argument("--out-dir", default="state/backtest_runs", help="Isolated output directory root for --replay-backtest")
    parser.add_argument("--run-id", default=None, help="Explicit isolated run_id for --replay-backtest")
    parser.add_argument("--latency-profile", default="0", help="Comma-separated delay seconds for --replay-backtest (e.g. '0,3')")
    parser.add_argument("--report-json", default=None, help="Optional JSON report path")
    args = parser.parse_args(argv)

    dates = [d.strip() for d in args.dates.split(",") if d.strip()] if args.dates else None
    if args.pass1_local_9d:
        report = compare_pass1_against_local_observations(Path(args.root_dir), dates=dates)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    if args.pass1_archive:
        r_dir = Path(args.research_dir)
        if not r_dir.is_absolute():
            r_dir = Path(args.root_dir) / r_dir
        report = run_pass1_from_research_archive(r_dir, start_date=args.start, end_date=args.end)
        if args.report_json:
            p_out = Path(args.report_json)
            p_out.parent.mkdir(parents=True, exist_ok=True)
            p_out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        compact = {k: v for k, v in report.items() if k not in ("days", "candidates")}
        print(json.dumps(compact, ensure_ascii=False, indent=2))
        return 0
    if args.screen_entries:
        r_dir = Path(args.research_dir)
        if not r_dir.is_absolute():
            r_dir = Path(args.root_dir) / r_dir
        p1_path = Path(args.pass1_json)
        if not p1_path.is_absolute():
            p1_path = Path(args.root_dir) / p1_path
        report = evaluate_pass2_entry_screen(r_dir, p1_path)
        if args.report_json:
            p_out = Path(args.report_json)
            p_out.parent.mkdir(parents=True, exist_ok=True)
            p_out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        compact = {k: v for k, v in report.items() if k not in ("passed_candidates", "evaluated")}
        print(json.dumps(compact, ensure_ascii=False, indent=2))
        return 0
    if args.plan_exit_quotes:
        r_dir = Path(args.research_dir)
        if not r_dir.is_absolute():
            r_dir = Path(args.root_dir) / r_dir
        ev_path = Path(args.entry_eval_json)
        if not ev_path.is_absolute():
            ev_path = Path(args.root_dir) / ev_path
        report = plan_exit_quote_backfill(r_dir, ev_path, avg_hold_minutes=args.avg_hold_minutes)
        if args.report_json:
            p_out = Path(args.report_json)
            p_out.parent.mkdir(parents=True, exist_ok=True)
            p_out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        compact = {k: v for k, v in report.items() if k not in ("per_day_plans", "sample_exit_queries", "exit_queries")}
        print(json.dumps(compact, ensure_ascii=False, indent=2))
        return 0
    if args.replay_backtest:
        r_dir = Path(args.research_dir)
        if not r_dir.is_absolute():
            r_dir = Path(args.root_dir) / r_dir
        delays = tuple(int(x.strip()) for x in str(args.latency_profile).split(",") if x.strip()) or (0,)
        report = run_replay_backtest_from_archive(
            r_dir,
            start_date=args.start,
            end_date=args.end,
            out_dir=args.out_dir,
            run_id=args.run_id,
            delay_seconds_list=delays,
            root_dir=args.root_dir,
        )
        if args.report_json:
            p_out = Path(args.report_json)
            p_out.parent.mkdir(parents=True, exist_ok=True)
            p_out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        compact = {
            "action": report["action"],
            "status": report["status"],
            "sessions_count": report.get("sessions_count", 0),
            "incomplete_days": report.get("incomplete_days", []),
            "blocked_dates": {k: v["blocked_dates"] for k, v in report.get("by_delay", {}).items()},
            "refused_5m_to_1m_split_days": report.get("refused_5m_to_1m_split_days", []),
            "incremental_quote_plan_count": len(report.get("incremental_quote_plan") or []),
            "missing_spot_minutes_count": len(report.get("missing_spot_minutes") or []),
            "by_delay_aggregates": {
                k: v.get("aggregate_summary") for k, v in (report.get("by_delay") or {}).items()
            },
        }
        print(json.dumps(compact, ensure_ascii=False, indent=2))
        return 0

    parser.error("Specify --pass1-local-9d, --pass1-archive, --screen-entries, --plan-exit-quotes, or --replay-backtest")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
