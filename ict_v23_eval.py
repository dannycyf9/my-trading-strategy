#!/usr/bin/env python3
"""Zero-network, strictly causal offline evaluator for ICT-AIO v23.11 factors.

Reads the four local shadow ledgers strictly read-only (`?mode=ro`), reconstructs
only completed 1m bars visible strictly prior to each trade's entry timestamp
(`bar_time + 60 <= opened_at_utc`), and evaluates 5 isolated single-factor
filters per `(engine, strategy_version)`:

  1. F1_ANCHOR_ORH_SHIELD : opposing 09:45 dual-anchor (±2) OR short/bearish during 10:30 ORH shield
  2. F2_RANGE_CLIFF_WALL  : directional buyer entry into nearest wall/GEX wall with dist/im_use < 0.16
  3. F3_OP15_LATE1430_LOCK: regular entry during 09:30-09:45 ET or >= 14:30 ET
  4. F4_QT_NANO_TRAP      : R13 verdict in {TRAP_WASH, LATE_N4_CAUTION}
  5. F5_SIBLING_SOLO_HIGH : bearish SPX/Pulse entry within 10m of QQQ solo-high sweep

Never modifies any production ledger, cache, or strategy file. Zero outbound REST.
All historical outputs are simulated diagnostics, NOT validated improvements.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, time, timezone
import json
import math
from pathlib import Path
import sqlite3
import sys
from typing import Any
from zoneinfo import ZoneInfo

from desk_overlays import (
    compute_dual_index_opening_sweep,
    compute_qt_and_climax_state,
    compute_rth_regime_state,
    compute_vwap_bands,
)

ET = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parent
DEFAULT_STATE = ROOT / "state"

MIN_CAUSAL_BARS = 5
UNIFIED_FEE_PER_LEG_SIDE = 0.65
STRESS_SLIPPAGE_PER_CONTRACT_RT = 10.0
MIN_PROMOTION_DAYS = 90  # aligns with ADR-032 / ADR-034 gate

FACTORS: tuple[tuple[str, str], ...] = (
    ("F1_ANCHOR_ORH_SHIELD", "逆 09:45 双锚铁壁 或 10:30 ORH 护盾期内做空/卖Call"),
    ("F2_RANGE_CLIFF_WALL", "买方距最近主墙/GEX墙 < 0.16 * im_use（追墙禁区）"),
    ("F3_OP15_LATE1430_LOCK", "09:30–09:45 开盘乱流 或 >= 14:30 ET 常规新仓"),
    ("F4_QT_NANO_TRAP", "R13 判定 TRAP_WASH / LATE_N4_CAUTION"),
    ("F5_SIBLING_SOLO_HIGH", "QQQ 独扫高点 10 分钟内的 SPX/Pulse 空头单"),
)


def _ro_connect(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(str(path))
    return sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)


def _parse_ts_utc(raw: Any) -> datetime | None:
    if not raw or isinstance(raw, bool):
        return None
    s = str(raw).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _trade_direction(engine: str, side: str | None, direction: str | None, right: str | None) -> str:
    if engine == "spx_vertical":
        s = (side or "").strip().upper()
        if "PUT_CREDIT" in s:
            return "BULL"
        if "CALL_CREDIT" in s:
            return "BEAR"
    d = (direction or "").strip().upper()
    if d.startswith("BULL"):
        return "BULL"
    if d.startswith("BEAR"):
        return "BEAR"
    r = (right or "").strip().upper()
    if r == "C":
        return "BULL"
    if r == "P":
        return "BEAR"
    return "UNKNOWN"


def load_closed_trades(state_dir: Path) -> list[dict[str, Any]]:
    """Read closed trades strictly read-only from the 4 shadow books."""
    specs = (
        (
            "spx_vertical",
            "shadow_book.sqlite3",
            "SELECT id, session_date_et, 'SPX', side, NULL, NULL, 1, opened_at, closed_at, realized_pnl_usd, COALESCE(fees_usd, 0.0), strategy_version FROM positions WHERE status = 'CLOSED'",
            2,
        ),
        (
            "pulse_t3",
            "pulse_t3_book.sqlite3",
            "SELECT id, session_date_et, ticker, NULL, direction, right, COALESCE(quantity, 1), opened_at, closed_at, realized_pnl_usd, COALESCE(fees_usd, 0.0), strategy_version FROM positions WHERE status = 'CLOSED'",
            1,
        ),
        (
            "gex_buyer",
            "gex_buyer_book.sqlite3",
            "SELECT id, session_date_et, ticker, NULL, direction, right, COALESCE(initial_qty, 1), opened_at, closed_at, realized_pnl_usd, COALESCE(fees_usd, 0.0), strategy_version FROM positions WHERE status = 'CLOSED'",
            1,
        ),
        (
            "flow",
            "flow_book.sqlite3",
            "SELECT position_id, session_date_et, ticker, NULL, NULL, right, COALESCE(quantity, 1), opened_at, closed_at, net_pnl_usd, COALESCE(entry_fee_usd, 0.0) + COALESCE(exit_fee_usd, 0.0), strategy_version FROM positions WHERE status = 'CLOSED' AND ledger = 'MAIN'",
            1,
        ),
    )
    out: list[dict[str, Any]] = []
    for engine, fname, sql, legs in specs:
        p = state_dir / fname
        if not p.is_file():
            continue
        con = _ro_connect(p)
        try:
            for row in con.execute(sql).fetchall():
                tid, sess, tk, side, direction, right, qty, opened_raw, closed_raw, pnl, fees, ver = row
                if pnl is None or not math.isfinite(float(pnl)):
                    continue
                opened_dt = _parse_ts_utc(opened_raw)
                if opened_dt is None:
                    continue
                closed_dt = _parse_ts_utc(closed_raw)
                qty_i = max(1, int(qty or 1))
                raw_net = float(pnl)
                raw_fees = float(fees or 0.0)
                unified_fee = qty_i * legs * 2.0 * UNIFIED_FEE_PER_LEG_SIDE
                std_net = raw_net + raw_fees - unified_fee
                stress_net = std_net - qty_i * STRESS_SLIPPAGE_PER_CONTRACT_RT
                ver_str = str(ver).strip() if ver and str(ver).strip() else "UNKNOWN"
                tk_norm = str(tk or "SPX").strip().upper()
                if tk_norm == "SPXW":
                    tk_norm = "SPX"
                out.append({
                    "engine": engine,
                    "trade_id": str(tid),
                    "session_date_et": str(sess or opened_dt.astimezone(ET).date().isoformat()),
                    "ticker": tk_norm,
                    "direction": _trade_direction(engine, side, direction, right),
                    "is_buyer": engine in ("pulse_t3", "gex_buyer", "flow"),
                    "qty": qty_i,
                    "opened_at_utc": opened_dt,
                    "closed_at_utc": closed_dt,
                    "raw_net_pnl": raw_net,
                    "std_net_pnl": std_net,
                    "stress_net_pnl": stress_net,
                    "strategy_version": ver_str,
                })
        finally:
            con.close()
    out.sort(key=lambda r: (r["opened_at_utc"], r["engine"], r["trade_id"]))
    return out


class LocalBarStore:
    """Read-only loader for cached local 1m bars, prior 1d bars, and completed GEX snapshots."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self._bars_1m_cache: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self._bars_1d_cache: dict[str, list[dict[str, Any]]] = {}
        self._gex_day_cache: dict[tuple[str, str], list[tuple[datetime, dict[str, Any]]]] = {}
        self._desk_db = state_dir / "spx_pulse_desk.sqlite3"
        self._shared_hm_db = state_dir / "shared_heatmap_cache.sqlite3"
        self._gex_snap_db = state_dir / "gex_buyer_snapshots.sqlite3"

    def load_bars_1m(self, ticker: str, session_date_et: str) -> list[dict[str, Any]]:
        key = (ticker.upper(), session_date_et)
        if key in self._bars_1m_cache:
            return self._bars_1m_cache[key]

        bars: dict[int, dict[str, Any]] = {}
        # 1) Primary local bar_history JSON cache (zero network)
        bh_path = self.state_dir / "bar_history" / key[0] / f"{session_date_et}.json"
        if bh_path.is_file():
            try:
                payload = json.loads(bh_path.read_text(encoding="utf-8"))
                for row in payload.get("bars") or []:
                    t = int(row["time"])
                    bars[t] = {
                        "time": t,
                        "open": float(row["open"]),
                        "high": float(row["high"]),
                        "low": float(row["low"]),
                        "close": float(row["close"]),
                        "volume": float(row.get("volume") or 0.0),
                    }
            except (OSError, ValueError, KeyError, TypeError):
                pass

        # 2) Fallback / supplement from spx_pulse_desk.sqlite3 bars_1m_v2
        if not bars and self._desk_db.is_file():
            try:
                con = _ro_connect(self._desk_db)
                try:
                    rows = con.execute(
                        "SELECT time_sec, open, high, low, close, COALESCE(volume, 0.0) FROM bars_1m_v2 WHERE ticker=? AND session_date_et=? ORDER BY time_sec",
                        (key[0], session_date_et),
                    ).fetchall()
                    for t, op, hi, lo, cl, vol in rows:
                        ti = int(t)
                        bars[ti] = {
                            "time": ti,
                            "open": float(op),
                            "high": float(hi),
                            "low": float(lo),
                            "close": float(cl),
                            "volume": float(vol or 0.0),
                        }
                finally:
                    con.close()
            except sqlite3.Error:
                pass

        # 3) SPX fallback from spx_ws_minutes
        if not bars and key[0] == "SPX" and self._desk_db.is_file():
            try:
                start_dt = datetime.fromisoformat(f"{session_date_et}T00:00:00").replace(tzinfo=ET).astimezone(timezone.utc)
                end_dt = datetime.fromisoformat(f"{session_date_et}T23:59:59").replace(tzinfo=ET).astimezone(timezone.utc)
                con = _ro_connect(self._desk_db)
                try:
                    rows = con.execute(
                        "SELECT start_sec, open, high, low, close FROM spx_ws_minutes WHERE start_sec >= ? AND start_sec <= ? ORDER BY start_sec",
                        (int(start_dt.timestamp()), int(end_dt.timestamp())),
                    ).fetchall()
                    for t, op, hi, lo, cl in rows:
                        ti = int(t)
                        bars[ti] = {
                            "time": ti,
                            "open": float(op),
                            "high": float(hi),
                            "low": float(lo),
                            "close": float(cl),
                            "volume": 0.0,
                        }
                finally:
                    con.close()
            except (sqlite3.Error, ValueError):
                pass

        ordered = [bars[t] for t in sorted(bars)]
        self._bars_1m_cache[key] = ordered
        return ordered

    def load_bars_1d(self, ticker: str) -> list[dict[str, Any]]:
        tk = ticker.upper()
        if tk in self._bars_1d_cache:
            return self._bars_1d_cache[tk]

        by_day: dict[str, dict[str, Any]] = {}
        # 1) bars_1d_v2 in spx_pulse_desk.sqlite3
        if self._desk_db.is_file():
            try:
                con = _ro_connect(self._desk_db)
                try:
                    rows = con.execute(
                        "SELECT bar_date, open, high, low, close, COALESCE(volume, 0.0) FROM bars_1d_v2 WHERE ticker=? ORDER BY bar_date",
                        (tk,),
                    ).fetchall()
                    for d_str, op, hi, lo, cl, vol in rows:
                        by_day[str(d_str)] = {
                            "time": str(d_str),
                            "open": float(op),
                            "high": float(hi),
                            "low": float(lo),
                            "close": float(cl),
                            "volume": float(vol or 0.0),
                        }
                finally:
                    con.close()
            except sqlite3.Error:
                pass

        # 2) Synthesize missing prior day OHLC from local RTH bar_history JSON files
        tk_dir = self.state_dir / "bar_history" / tk
        if tk_dir.is_dir():
            for fp in sorted(tk_dir.glob("*.json")):
                d_str = fp.stem
                if d_str in by_day:
                    continue
                try:
                    payload = json.loads(fp.read_text(encoding="utf-8"))
                    rows = payload.get("bars") or []
                    if not rows:
                        continue
                    rth_start = int(datetime.fromisoformat(f"{d_str}T09:30:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
                    rth_end = int(datetime.fromisoformat(f"{d_str}T16:00:00").replace(tzinfo=ET).astimezone(timezone.utc).timestamp())
                    rth_rows = [r for r in rows if rth_start <= int(r["time"]) < rth_end]
                    use_rows = rth_rows if len(rth_rows) >= 30 else rows
                    by_day[d_str] = {
                        "time": d_str,
                        "open": float(use_rows[0]["open"]),
                        "high": max(float(r["high"]) for r in use_rows),
                        "low": min(float(r["low"]) for r in use_rows),
                        "close": float(use_rows[-1]["close"]),
                        "volume": sum(float(r.get("volume") or 0.0) for r in use_rows),
                    }
                except (OSError, ValueError, KeyError, TypeError):
                    continue

        ordered = [by_day[d] for d in sorted(by_day)]
        self._bars_1d_cache[tk] = ordered
        return ordered

    def latest_gex_walls_before(self, ticker: str, session_date_et: str, cutoff_utc: datetime) -> dict[str, Any] | None:
        key = (ticker.upper(), session_date_et)
        if key not in self._gex_day_cache:
            snaps: list[tuple[datetime, dict[str, Any]]] = []
            for db_path, sql in (
                (
                    self._shared_hm_db,
                    "SELECT bucket_at, payload_json FROM completed_snapshots WHERE ticker=? AND session_date_et=? ORDER BY bucket_at",
                ),
                (
                    self._gex_snap_db,
                    "SELECT bucket_at, payload FROM snapshots WHERE ticker=? AND session_date_et=? ORDER BY bucket_at",
                ),
            ):
                if not db_path.is_file():
                    continue
                try:
                    con = _ro_connect(db_path)
                    try:
                        for b_raw, p_raw in con.execute(sql, key).fetchall():
                            b_dt = _parse_ts_utc(b_raw)
                            if b_dt is None:
                                continue
                            payload = json.loads(p_raw)
                            data = payload.get("data") if isinstance(payload, dict) else None
                            if not isinstance(data, dict):
                                continue
                            summary = data.get("summary") or {}
                            cw = summary.get("call_wall_strike_usd")
                            pw = summary.get("put_wall_strike_usd")
                            if cw is None and pw is None:
                                cells = data.get("cells") or []
                                if cells and isinstance(cells, list):
                                    # Group net_usd by strike for 0DTE (or all visible cells if no 0DTE)
                                    same_day = [c for c in cells if isinstance(c, dict) and c.get("expiration") == session_date_et]
                                    use_cells = same_day if same_day else [c for c in cells if isinstance(c, dict)]
                                    by_k: dict[float, float] = defaultdict(float)
                                    for c in use_cells:
                                        try:
                                            sk = float(c.get("strike_usd"))
                                            nv = (
                                                c.get("net_usd")
                                                if c.get("net_usd") is not None
                                                else c.get("net_dealer_gex_usd")
                                                if c.get("net_dealer_gex_usd") is not None
                                                else c.get("net_gex_usd")
                                            )
                                            if nv is not None and math.isfinite(sk) and math.isfinite(float(nv)):
                                                by_k[sk] += float(nv)
                                        except (TypeError, ValueError):
                                            continue
                                    pos_k = [(k, v) for k, v in by_k.items() if v > 0]
                                    neg_k = [(k, v) for k, v in by_k.items() if v < 0]
                                    if pos_k:
                                        cw = max(pos_k, key=lambda kv: kv[1])[0]
                                    if neg_k:
                                        pw = min(neg_k, key=lambda kv: kv[1])[0]
                            if cw is None and pw is None:
                                strikes = data.get("strikes") or []
                                pos_s = [s for s in strikes if isinstance(s, dict) and float(s.get("net_gex_usd") or s.get("net_usd") or 0.0) > 0]
                                neg_s = [s for s in strikes if isinstance(s, dict) and float(s.get("net_gex_usd") or s.get("net_usd") or 0.0) < 0]
                                if pos_s:
                                    cw = max(pos_s, key=lambda s: float(s.get("net_gex_usd") or s.get("net_usd") or 0.0)).get("strike_usd")
                                if neg_s:
                                    pw = min(neg_s, key=lambda s: float(s.get("net_gex_usd") or s.get("net_usd") or 0.0)).get("strike_usd")
                            if cw is not None or pw is not None:
                                # Snapshot buckets are labeled with start time and available after 5m completion
                                snaps.append((b_dt, {"summary": {"call_wall_strike_usd": cw, "put_wall_strike_usd": pw}}))
                    finally:
                        con.close()
                except (sqlite3.Error, ValueError, TypeError):
                    continue
                if snaps:
                    break
            snaps.sort(key=lambda item: item[0])
            self._gex_day_cache[key] = snaps

        best: dict[str, Any] | None = None
        for b_dt, gex_obj in self._gex_day_cache[key]:
            # Strictly causal: 5m bucket completes at bucket_start + 5m
            if (b_dt.timestamp() + 300.0) <= cutoff_utc.timestamp():
                best = gex_obj
            else:
                break
        return best


def evaluate_trade_factors(
    trade: dict[str, Any],
    store: LocalBarStore,
) -> dict[str, Any]:
    """Strictly causal factor flags computed using ONLY completed bars <= opened_at_utc."""
    sess = trade["session_date_et"]
    tk = trade["ticker"]
    opened_dt = trade["opened_at_utc"]
    opened_epoch = opened_dt.timestamp()
    opened_et = opened_dt.astimezone(ET).time()

    all_bars = store.load_bars_1m(tk, sess)
    # Strictly completed 1m bars visible before entry (bar_start + 60 <= opened_at)
    causal_bars = [b for b in all_bars if (int(b["time"]) + 60) <= opened_epoch]

    flags: dict[str, bool | None] = {k: None for k, _ in FACTORS}
    # F3 only needs entry timestamp (always available)
    flags["F3_OP15_LATE1430_LOCK"] = bool(
        (time(9, 30) <= opened_et < time(9, 45)) or (opened_et >= time(14, 30))
    )

    if len(causal_bars) < MIN_CAUSAL_BARS:
        return {"covered": False, "reason": "MISSING_BAR_DATA", "bars_used": len(causal_bars), "flags": flags}

    is_idx = tk in ("SPX", "NDX", "RUT")
    is_nq = tk in ("QQQ", "NDX", "NQ")
    vwap = compute_vwap_bands(causal_bars, is_index=is_idx, session_date_et=sess, rth_only=True)
    bars_1d = [b for b in store.load_bars_1d(tk) if b["time"] < sess]
    gex_snap = store.latest_gex_walls_before(tk, sess, opened_dt)
    regime_pack = compute_rth_regime_state(
        causal_bars,
        vwap_series=vwap.get("series"),
        bars_1d=bars_1d,
        gex_live=gex_snap,
        session_date_et=sess,
        is_index=is_idx,
        is_nq_like=is_nq,
    )
    reg = regime_pack.get("latest")
    qt_pack = compute_qt_and_climax_state(causal_bars)
    qt = qt_pack.get("latest")

    direction = trade["direction"]
    if reg is not None and direction in ("BULL", "BEAR"):
        anc = reg.get("anc945")
        opposing_anc = (anc == 2 and direction == "BEAR") or (anc == -2 and direction == "BULL")
        orh_short = bool(reg.get("orh_shield_active") and direction == "BEAR")
        flags["F1_ANCHOR_ORH_SHIELD"] = bool(opposing_anc or orh_short)
    elif reg is not None:
        flags["F1_ANCHOR_ORH_SHIELD"] = False

    if reg is not None and trade["is_buyer"] and direction in ("BULL", "BEAR"):
        cz = reg.get("cliff_zone_up") if direction == "BULL" else reg.get("cliff_zone_dn")
        flags["F2_RANGE_CLIFF_WALL"] = (cz == "BLOCK") if cz != "UNKNOWN" else None
    elif reg is not None and not trade["is_buyer"]:
        flags["F2_RANGE_CLIFF_WALL"] = False

    if qt is not None:
        flags["F4_QT_NANO_TRAP"] = qt.get("r13_verdict") in ("TRAP_WASH", "LATE_N4_CAUTION")

    # F5: QQQ solo-high sweep within 10 minutes before bearish SPX/Pulse entry
    if tk == "SPX" and direction == "BEAR":
        sib_all = store.load_bars_1m("QQQ", sess)
        sib_causal = [b for b in sib_all if (int(b["time"]) + 60) <= opened_epoch]
        if len(sib_causal) >= MIN_CAUSAL_BARS:
            ds = compute_dual_index_opening_sweep(
                causal_bars,
                sib_causal,
                rth_regime_by_time=regime_pack.get("by_time"),
            )
            recent_trap = any(
                ev.get("sibling_solo_high_trap") and 0 <= (opened_epoch - (int(ev["time"]) + 60)) <= 600
                for ev in ds.get("events") or []
            )
            flags["F5_SIBLING_SOLO_HIGH"] = recent_trap
    elif tk != "SPX":
        flags["F5_SIBLING_SOLO_HIGH"] = False
    else:
        flags["F5_SIBLING_SOLO_HIGH"] = False

    return {
        "covered": True,
        "reason": "OK",
        "bars_used": len(causal_bars),
        "flags": flags,
        "gex_available": gex_snap is not None,
    }


def _max_drawdown(pnls: list[float]) -> float:
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for v in pnls:
        eq += v
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd
    return max_dd


def summarize_factor(rows: list[dict[str, Any]], factor_key: str) -> dict[str, Any]:
    eval_rows = [r for r in rows if r["eval"]["flags"].get(factor_key) is not None]
    if not eval_rows:
        return {
            "evaluable": 0,
            "filtered": 0,
            "kept": 0,
            "paired_days": 0,
            "total_days": 0,
            "base_std": 0.0,
            "filt_std": 0.0,
            "delta_std": 0.0,
            "base_stress": 0.0,
            "filt_stress": 0.0,
            "delta_stress": 0.0,
            "avoided_loss": 0.0,
            "missed_profit": 0.0,
            "dd_base": 0.0,
            "dd_filt": 0.0,
            "gate": "NO_DATA",
        }

    kept = [r for r in eval_rows if not r["eval"]["flags"][factor_key]]
    blocked = [r for r in eval_rows if r["eval"]["flags"][factor_key]]
    base_std_list = [r["trade"]["std_net_pnl"] for r in eval_rows]
    filt_std_list = [0.0 if r["eval"]["flags"][factor_key] else r["trade"]["std_net_pnl"] for r in eval_rows]
    base_stress_list = [r["trade"]["stress_net_pnl"] for r in eval_rows]
    filt_stress_list = [0.0 if r["eval"]["flags"][factor_key] else r["trade"]["stress_net_pnl"] for r in eval_rows]

    by_day_delta: dict[str, float] = defaultdict(float)
    all_days: set[str] = set()
    for r in eval_rows:
        d = r["trade"]["session_date_et"]
        all_days.add(d)
        if r["eval"]["flags"][factor_key]:
            by_day_delta[d] -= r["trade"]["std_net_pnl"]
    paired_days = sum(1 for d in by_day_delta.values() if abs(d) > 1e-9)

    avoided_loss = sum(-r["trade"]["std_net_pnl"] for r in blocked if r["trade"]["std_net_pnl"] < 0)
    missed_profit = sum(r["trade"]["std_net_pnl"] for r in blocked if r["trade"]["std_net_pnl"] > 0)

    base_std = sum(base_std_list)
    filt_std = sum(filt_std_list)
    base_stress = sum(base_stress_list)
    filt_stress = sum(filt_stress_list)
    delta_std = filt_std - base_std
    delta_stress = filt_stress - base_stress

    if len(all_days) < MIN_PROMOTION_DAYS:
        gate = f"DIAGNOSTIC_ONLY ({len(all_days)}/{MIN_PROMOTION_DAYS}d)"
    elif delta_std > 0 and delta_stress > 0:
        gate = "CANDIDATE_NEEDS_CPCV_DSR"
    else:
        gate = "NEGATIVE_OR_FLAT"

    return {
        "evaluable": len(eval_rows),
        "filtered": len(blocked),
        "kept": len(kept),
        "paired_days": paired_days,
        "total_days": len(all_days),
        "base_std": round(base_std, 2),
        "filt_std": round(filt_std, 2),
        "delta_std": round(delta_std, 2),
        "base_stress": round(base_stress, 2),
        "filt_stress": round(filt_stress, 2),
        "delta_stress": round(delta_stress, 2),
        "avoided_loss": round(avoided_loss, 2),
        "missed_profit": round(missed_profit, 2),
        "dd_base": round(_max_drawdown(base_std_list), 2),
        "dd_filt": round(_max_drawdown(filt_std_list), 2),
        "gate": gate,
    }


def run_evaluation(state_dir: Path) -> dict[str, Any]:
    trades = load_closed_trades(state_dir)
    store = LocalBarStore(state_dir)
    enriched: list[dict[str, Any]] = []
    for t in trades:
        ev = evaluate_trade_factors(t, store)
        enriched.append({"trade": t, "eval": ev})

    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in enriched:
        key = (row["trade"]["engine"], row["trade"]["strategy_version"])
        groups[key].append(row)

    report_groups: list[dict[str, Any]] = []
    for (engine, version) in sorted(groups):
        rows = groups[(engine, version)]
        covered = sum(1 for r in rows if r["eval"]["covered"])
        gex_cov = sum(1 for r in rows if r["eval"].get("gex_available"))
        factors_out = {fk: summarize_factor(rows, fk) for fk, _ in FACTORS}
        report_groups.append({
            "engine": engine,
            "strategy_version": version,
            "total_trades": len(rows),
            "covered_trades": covered,
            "missing_bar_trades": len(rows) - covered,
            "gex_covered_trades": gex_cov,
            "base_std_pnl_all": round(sum(r["trade"]["std_net_pnl"] for r in rows), 2),
            "base_stress_pnl_all": round(sum(r["trade"]["stress_net_pnl"] for r in rows), 2),
            "factors": factors_out,
        })

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_trades": len(enriched),
        "total_covered": sum(1 for r in enriched if r["eval"]["covered"]),
        "groups": report_groups,
    }


def render_markdown(res: dict[str, Any]) -> str:
    lines: list[str] = [
        "# ICT-AIO v23.11 离线因果评估报告（零联网 · 只读影子账本）",
        "",
        f"- **生成时间（UTC）**：`{res['generated_at_utc']}`",
        f"- **总闭环样本**：`{res['total_trades']}` 笔（有开仓前已完成 1m K 线覆盖：`{res['total_covered']}` 笔）",
        f"- **费用与压测口径**：统一标准费 `$0.65/腿·边`（单腿双边 `$1.30/张`，双腿垂直 `$2.60/张`）；压力滑点额外扣 `$10.00/张` 双边",
        f"- **因果边界**：仅使用 `bar_time + 60 <= opened_at_utc` 的本地已完成 K 线与 `bucket_start + 5m <= opened_at_utc` 的已完成 GEX 快照；缺失 K 线单列 `MISSING_BAR_DATA`，不补 `0`",
        f"- **晋级门禁**：当前样本均为**历史模拟诊断**（**已验证改善 = 0**）；任何因子须达到 `>= {MIN_PROMOTION_DAYS}` 交易日并通过 `strategy_eval_gate.py` 与人工审批后方可升版。",
        "",
        "## 1. 因子定义",
        "",
    ]
    for fk, desc in FACTORS:
        lines.append(f"- `{fk}`：{desc}")
    lines.append("")
    lines.append("## 2. 按引擎 × 策略版本单因子隔离对照")
    lines.append("")

    for g in res["groups"]:
        lines.append(f"### `{g['engine']}` · `{g['strategy_version']}`")
        lines.append(
            f"- 样本：`{g['total_trades']}` 笔（1m K线覆盖 `{g['covered_trades']}` / 缺失 `{g['missing_bar_trades']}`，GEX覆盖 `{g['gex_covered_trades']}`）；"
            f"全账统一净额 `${g['base_std_pnl_all']:+.2f}`，压力净额 `${g['base_stress_pnl_all']:+.2f}`"
        )
        lines.append("")
        lines.append("| 因子 | 可评/拦截/保留 | 变动日/总日 | 原净额 | 滤后净额 | 净差(标准) | 净差(压力) | 避损 | 错失盈利 | 最大回撤 原→滤 | 门禁结论 |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
        for fk, _ in FACTORS:
            s = g["factors"][fk]
            if s["evaluable"] == 0:
                lines.append(f"| `{fk}` | 0/0/0 | 0/0 | -- | -- | -- | -- | -- | -- | -- | `NO_DATA` |")
                continue
            lines.append(
                f"| `{fk}` | {s['evaluable']}/{s['filtered']}/{s['kept']} | {s['paired_days']}/{s['total_days']} "
                f"| ${s['base_std']:+.2f} | ${s['filt_std']:+.2f} | ${s['delta_std']:+.2f} | ${s['delta_stress']:+.2f} "
                f"| ${s['avoided_loss']:.2f} | ${s['missed_profit']:.2f} | ${s['dd_base']:.2f}→${s['dd_filt']:.2f} | `{s['gate']}` |"
            )
        lines.append("")

    lines.append("## 3. 限制与下一步")
    lines.append("")
    lines.append("- 本评估仅对既有模拟单做**事后删选诊断**（跳过不补位，未重放资金释放后的替代入场路径）。")
    lines.append(
        f"- 1m K线覆盖 `{res['total_covered']}/{res['total_trades']}` 笔；"
        "缺失历史 K 线或已完成 GEX 快照的样本均显式隔离为 `MISSING_BAR_DATA` / `UNKNOWN`，未做推测。"
    )
    lines.append("- 任何后续策略规则修改须先完成 `TD-016` / `TD-017` P0 复验与 `TD-019` 试验登记，再按独立版本与 ADR 推进。")
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Zero-network offline causal evaluator for ICT-AIO v23.11 factors")
    ap.add_argument("--state-dir", type=Path, default=DEFAULT_STATE, help="Read-only state directory")
    ap.add_argument("--output", type=Path, default=None, help="Optional Markdown report output path")
    ap.add_argument("--json-output", type=Path, default=None, help="Optional JSON report output path")
    args = ap.parse_args(argv)

    res = run_evaluation(args.state_dir)
    md = render_markdown(res)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(md, encoding="utf-8")
    if args.json_output is not None:
        args.json_output.parent.mkdir(parents=True, exist_ok=True)
        args.json_output.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Evaluated {res['total_trades']} closed trades ({res['total_covered']} covered) across {len(res['groups'])} engine/version groups.")
    for g in res["groups"]:
        print(f"  {g['engine']} [{g['strategy_version']}]: total={g['total_trades']} covered={g['covered_trades']} gex={g['gex_covered_trades']} std=${g['base_std_pnl_all']:+.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
