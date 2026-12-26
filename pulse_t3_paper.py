#!/usr/bin/env python3
"""Durable local shadow ledger for Pulse T3+ 0DTE ATM SPXW directional simulation.

Triggers on SPX T3+ multi-indicator resonance signals inside 09:40-15:20 ET, buys
1 ATM 0DTE SPXW Call/Put at the real NBBO ask, and manages exits using the
continuous GEX-0DTE option ratchet engine (evaluated at real bid). Never sends
broker orders.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
from dataclasses import replace
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from gex_buyer_strategy import (
    EW,
    ExitWeights,
    PositionState,
    evaluate_exit_tick,
    spot_stop_crossed,
    validated_mark_prices,
    format_occ_symbol,
    parse_ts,
)
from market_calendar import nyse_flat_by_hm, nyse_session_boundaries

ET = ZoneInfo("America/New_York")
DEFAULT_DB_PATH = Path("state/pulse_t3_book.sqlite3")
ENTRY_START_ET = time(9, 40)
ENTRY_END_ET = time(15, 20)
STRATEGY_VERSION = "pulse-t3-1.1"
FIXED_QTY = 1
MAX_CONCURRENT_POSITIONS = 1
SPXW_FEE_PER_CONTRACT_SIDE_USD = 1.00
SLEEVE_CAPITAL_USD = 5000.0
RESERVE_CAPITAL_USD = 1000.0
MAX_DEPLOYED_CAPITAL_USD = SLEEVE_CAPITAL_USD - RESERVE_CAPITAL_USD
DAILY_LOSS_LIMIT_USD = -500.0
MAX_DAILY_TRADES = 3
COOLDOWN_MINUTES = 15
MAX_OPEN_SPREAD_PCT = 0.10
MAX_ENTRY_ABS_Z_VWAP = 1.0
MAX_ENTRY_OPTION_ASK_USD = 20.0


def _closed_day(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        return parse_ts(str(raw)).astimezone(ET).date().isoformat()
    except (ValueError, TypeError, OverflowError):
        return None


class PulseT3BookError(ValueError):
    pass


def build_pulse_decision_cot(
    *,
    signal: dict[str, Any],
    ticker: str,
    direction: str,
    symbol: str,
    strike: float,
    ask: float,
    bid: float,
    spot: float,
    init_stop_spot: float,
    init_stop_roi_pct: float,
    hard_tp_roi_pct: float,
    review_reflection: str = "持仓观察中：待平仓后归因生成。",
) -> dict[str, str]:
    """Build standardized 5-step Chain-of-Thought (Junkman CoT schema)."""
    z_vwap = float(signal.get("z_vwap") or 0.0)
    tier = int(signal.get("tier") or 3)
    tags_label = str(signal.get("label") or "")
    right_cn = "Call" if direction == "BULL" else "Put"
    stop_spot_str = f"{init_stop_spot:.2f}" if init_stop_spot > 0 else "ATR待标定"
    return {
        "1_macro_sector": f"SPX 日内 0DTE｜VWAP z={z_vwap:+.2f}σ（防追/防接飞刀带 <=±1.0σ），双指/微结构流放行",
        "2_structure_trigger": f"T{tier} 共振点火（{direction}）· 信号={tags_label} · 触发现价 {spot:.2f}",
        "3_contract_leg": f"单腿买权 · 0DTE {symbol} ({strike:g} {right_cn}) @ Ask ${ask:.2f} (Bid ${bid:.2f})",
        "4_invalidation_risk": f"标的保护 {stop_spot_str} · 期权硬止损 {init_stop_roi_pct:+.0f}% · 封顶止盈 {hard_tp_roi_pct:+.0f}% · 单日单仓 1 张",
        "5_review_reflection": review_reflection,
    }


def build_pulse_loss_reflection(
    *,
    reason: str,
    roi_pct: float,
    peak_roi_pct: float,
    net_pnl_usd: float,
    z_vwap: float,
) -> str:
    """Generate structured post-close reflection & loss_reflection guardrail string."""
    r_up = str(reason or "").upper()
    if net_pnl_usd > 0.0:
        return f"顺势兑现盈利 ${net_pnl_usd:+.2f}（ROI {roi_pct:+.1f}% / 峰值 {peak_roi_pct:+.1f}%，{r_up}）；保留共振信号入场特征。"
    if peak_roi_pct >= 10.0 or "TRAILING" in r_up or "BREAKEVEN" in r_up:
        return f"亏损反思[PROFIT_GIVEBACK]：盘中曾达峰值 +{peak_roi_pct:.1f}%，但触发 {r_up} 后平在 {roi_pct:+.1f}%（${net_pnl_usd:+.2f}）；复盘核查追踪锁利与滑点耗时。"
    if roi_pct <= -25.0 and "STOP" in r_up:
        return f"亏损反思[EXECUTION_SLIPPAGE]：止损 {r_up} 实际滑移至 {roi_pct:+.1f}%（${net_pnl_usd:+.2f}）；复盘检查 15s WS 报价即时性与点差扩宽。"
    if abs(z_vwap) > 1.0 or "STAGNATION" in r_up or "DEAD_MOMENTUM" in r_up:
        return f"亏损反思[BAD_REGIME_ENTRY]：入场 z_vwap={z_vwap:+.2f}σ 或触发钝化拦截（{r_up}，${net_pnl_usd:+.2f}）；计入震荡/偏离门控复盘。"
    return f"亏损反思[DIRECTION_WRONG]：入场后标的走势与预期共振背离触发 {r_up}（ROI {roi_pct:+.1f}%，${net_pnl_usd:+.2f}）；复盘已计入方向命中率与权重校准。"


def select_atm_spxw_contract(
    spot_usd: float,
    session_date_et: str,
    direction: str,
) -> tuple[str, float, str]:
    """Choose the nearest 5-point ATM SPXW 0DTE Call (BULL) or Put (BEAR)."""
    if isinstance(spot_usd, bool) or not math.isfinite(spot_usd) or spot_usd <= 0:
        raise PulseT3BookError("invalid SPX spot price")
    clean_dir = str(direction or "").strip().upper()
    if clean_dir not in ("BULL", "BEAR"):
        raise PulseT3BookError("direction must be BULL or BEAR")
    strike = float(round(spot_usd / 5.0) * 5.0)
    right = "C" if clean_dir == "BULL" else "P"
    symbol = format_occ_symbol("SPX", session_date_et, right, strike)
    return symbol, strike, right


def validate_pulse_open_quote(
    quote: dict[str, Any] | None,
    now: datetime,
    *,
    max_spread_pct: float = MAX_OPEN_SPREAD_PCT,
) -> tuple[bool, str, dict[str, float | str] | None]:
    """Enforce fresh quote, bid > 0, ask >= bid, and spread <= max_spread_pct."""
    if not isinstance(quote, dict):
        return False, "missing option quote", None
    try:
        stamp = parse_ts(str(quote.get("quoted_at") or ""))
    except ValueError:
        return False, "quote missing valid quoted_at", None
    if not (now - timedelta(seconds=15) <= stamp <= now + timedelta(seconds=2)):
        return False, "option quote older than 15 seconds", None
    try:
        bid = float(quote["bid_usd"])
        ask = float(quote["ask_usd"])
    except (KeyError, TypeError, ValueError):
        return False, "invalid bid/ask quote", None
    if not (math.isfinite(bid) and math.isfinite(ask) and bid > 0 and ask >= bid):
        return False, "bid <= 0 or inverted quote", None
    mid = 0.5 * (bid + ask)
    spread_pct = (ask - bid) / mid if mid > 0 else 1.0
    if spread_pct > max_spread_pct:
        return False, f"spread {spread_pct:.1%} > {max_spread_pct:.0%} cap", None
    return True, "ok", {
        "bid_usd": bid,
        "ask_usd": ask,
        "mid_usd": round(mid, 4),
        "spread_pct": round(spread_pct, 4),
        "quoted_at": stamp.isoformat(),
    }


class PulseT3Book:
    def __init__(self, path: Path = DEFAULT_DB_PATH, exit_weights: ExitWeights = EW) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("closed_day_et", 1, _closed_day, deterministic=True)
        self.db.execute("PRAGMA busy_timeout = 5000")
        self.ew = exit_weights
        self.db.execute("""CREATE TABLE IF NOT EXISTS positions (
            id TEXT PRIMARY KEY,
            session_date_et TEXT NOT NULL,
            status TEXT NOT NULL,
            ticker TEXT NOT NULL,
            direction TEXT NOT NULL,
            right TEXT NOT NULL,
            tier INTEGER NOT NULL,
            tags_label TEXT NOT NULL,
            z_vwap REAL NOT NULL DEFAULT 0.0,
            expiration TEXT NOT NULL,
            strike_usd REAL NOT NULL,
            contract_symbol TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            entry_spot REAL NOT NULL,
            entry_option_price REAL NOT NULL,
            opened_at TEXT NOT NULL,
            open_quote_at TEXT NOT NULL,
            peak_spot REAL NOT NULL DEFAULT 0.0,
            peak_option_price REAL NOT NULL DEFAULT 0.0,
            peak_roi_pct REAL NOT NULL DEFAULT 0.0,
            soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
            trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
            breakeven_locked INTEGER NOT NULL DEFAULT 0,
            trailing_active INTEGER NOT NULL DEFAULT 0,
            stop_loss_spot REAL NOT NULL DEFAULT 0.0,
            initial_stop_loss_spot REAL NOT NULL DEFAULT 0.0,
            entry_atr_5m REAL NOT NULL DEFAULT 0.0,
            stop_confirm_hits INTEGER NOT NULL DEFAULT 0,
            spot_stop_hits INTEGER NOT NULL DEFAULT 0,
            last_mark_quote_at TEXT,
            last_mark_spot_at TEXT,
            last_mark_option_price REAL,
            closed_at TEXT,
            close_quote_at TEXT,
            exit_spot REAL,
            exit_option_price REAL,
            roi_pct REAL,
            realized_pnl_usd REAL NOT NULL DEFAULT 0.0,
            fees_usd REAL NOT NULL DEFAULT 0.0,
            close_reason TEXT,
            decision_cot_json TEXT,
            loss_reflection TEXT,
            strategy_version TEXT
        )""")
        cols = {row["name"] for row in self.db.execute("PRAGMA table_info(positions)").fetchall()}
        for col_def in (
            ("stop_loss_spot", "REAL NOT NULL DEFAULT 0.0"),
            ("initial_stop_loss_spot", "REAL NOT NULL DEFAULT 0.0"),
            ("entry_atr_5m", "REAL NOT NULL DEFAULT 0.0"),
            ("stop_confirm_hits", "INTEGER NOT NULL DEFAULT 0"),
            ("spot_stop_hits", "INTEGER NOT NULL DEFAULT 0"),
            ("decision_cot_json", "TEXT"),
            ("loss_reflection", "TEXT"),
            ("last_mark_quote_at", "TEXT"),
            ("last_mark_spot_at", "TEXT"),
            ("last_mark_option_price", "REAL"),
            ("strategy_version", "TEXT"),
        ):
            if col_def[0] not in cols:
                self.db.execute(f"ALTER TABLE positions ADD COLUMN {col_def[0]} {col_def[1]}")
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def day_pnl(self, session: str) -> float | None:
        """Attribute CLOSED realized PnL to closing ET day; fail closed on invalid closed_at."""
        row = self.db.execute(
            """SELECT COALESCE(SUM(CASE WHEN closed_day_et(closed_at) = ? THEN realized_pnl_usd ELSE 0 END), 0),
                      COUNT(*) - COUNT(closed_day_et(closed_at))
                 FROM positions WHERE status = 'CLOSED'""",
            (session,),
        ).fetchone()
        if int(row[1] or 0) > 0:
            return None
        return round(float(row[0] or 0.0), 2)

    def open_position(self) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM positions WHERE status = 'OPEN' ORDER BY opened_at ASC LIMIT 1"
        ).fetchone()
        return dict(row) if row is not None else None

    def open_from_signal(
        self,
        signal: dict[str, Any],
        quote: dict[str, Any] | None,
        now: datetime,
        *,
        session_date_et: str,
        ticker: str = "SPX",
        atr_5m: float = 0.0,
    ) -> dict[str, Any]:
        clean_ticker = str(ticker or "").strip().upper()
        if clean_ticker != "SPX":
            raise PulseT3BookError("only SPX signals are supported")
        tier = int(signal.get("tier") or 0)
        if tier < 3:
            raise PulseT3BookError("requires T3+ resonance signal")
        if signal.get("q4_climax_locked"):
            raise PulseT3BookError("Q4 climax anti-chase lock active")
        if signal.get("liq_withdrawal_shock"):
            raise PulseT3BookError("bilateral liquidity withdrawal shock active (Liq red card)")
        if signal.get("liq_snapshot_available") is False:
            raise PulseT3BookError("fresh liquidity snapshot unavailable (Liq gate)")
        if signal.get("ny_lunch_chop") and tier < 4:
            raise PulseT3BookError("NY lunch chop window (11:45-13:15 ET) requires T4+ conviction")
        direction = str(signal.get("direction") or "").strip().upper()
        if direction not in ("BULL", "BEAR"):
            raise PulseT3BookError("direction must be BULL or BEAR")

        now_et = now.astimezone(ET)
        clock = now_et.time()
        bounds = nyse_session_boundaries(
            now_et.date(),
            entry_end_default=(ENTRY_END_ET.hour, ENTRY_END_ET.minute),
            entry_lead_minutes=40,
            flat_default=(15, 40),
            flat_lead_minutes=20,
        )
        entry_end_hm = bounds["entry_end_hm"]
        entry_end_t = time(entry_end_hm[0], entry_end_hm[1])
        if clock < ENTRY_START_ET or clock > entry_end_t:
            raise PulseT3BookError(f"entry window is 09:40-{entry_end_t.strftime('%H:%M')} ET")

        spot = float(signal.get("price") or 0.0)
        z_vwap = float(signal.get("z_vwap") or 0.0)
        if abs(z_vwap) > MAX_ENTRY_ABS_Z_VWAP:
            raise PulseT3BookError(
                f"|z_vwap| {abs(z_vwap):.2f} exceeds {MAX_ENTRY_ABS_Z_VWAP:.1f} anti-chase/anti-knife-catch band"
            )
        symbol, strike, right = select_atm_spxw_contract(spot, session_date_et, direction)
        ok, why, clean_q = validate_pulse_open_quote(quote, now)
        if not ok or clean_q is None:
            raise PulseT3BookError(why)

        ask = float(clean_q["ask_usd"])
        if ask > MAX_ENTRY_OPTION_ASK_USD:
            raise PulseT3BookError(
                f"0DTE ATM ask ${ask:.2f} exceeds ${MAX_ENTRY_OPTION_ASK_USD:.2f} max risk cap"
            )
        bid = float(clean_q["bid_usd"])
        open_fee = round(FIXED_QTY * SPXW_FEE_PER_CONTRACT_SIDE_USD, 2)
        t_bar = int(signal["time"])
        sim_id = f"RES-{clean_ticker}-{session_date_et}-{t_bar}-{direction}"
        tags_label = str(signal.get("label") or "")

        clean_atr = float(atr_5m) if (atr_5m is not None and math.isfinite(float(atr_5m)) and float(atr_5m) > 0) else 0.0
        init_stop_spot = 0.0
        if clean_atr > 0 and spot > 0:
            init_stop_spot = (
                spot - self.ew.atr_initial_stop_mult * clean_atr
                if direction == "BULL"
                else spot + self.ew.atr_initial_stop_mult * clean_atr
            )
        cot = build_pulse_decision_cot(
            signal=signal,
            ticker=clean_ticker,
            direction=direction,
            symbol=symbol,
            strike=strike,
            ask=ask,
            bid=bid,
            spot=spot,
            init_stop_spot=init_stop_spot,
            init_stop_roi_pct=self.ew.initial_stop_loss_roi_pct,
            hard_tp_roi_pct=self.ew.hard_take_profit_roi_pct,
        )
        cot_json = json.dumps(cot, ensure_ascii=False)

        try:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM positions WHERE id = ?", (sim_id,)).fetchone():
                raise PulseT3BookError("signal already simulated")
            open_cnt = self.db.execute(
                "SELECT COUNT(*) FROM positions WHERE status = 'OPEN'"
            ).fetchone()[0]
            if int(open_cnt) >= MAX_CONCURRENT_POSITIONS:
                raise PulseT3BookError("max concurrent positions (1) reached")
            realized = self.day_pnl(session_date_et)
            if realized is None:
                raise PulseT3BookError("daily realized loss gate unavailable (invalid closed_at)")
            if realized <= DAILY_LOSS_LIMIT_USD:
                raise PulseT3BookError("daily realized loss gate reached")
            today_rows = self.db.execute(
                "SELECT status, closed_at FROM positions WHERE session_date_et = ?",
                (session_date_et,),
            ).fetchall()
            if len(today_rows) >= MAX_DAILY_TRADES:
                raise PulseT3BookError(f"max daily trades ({MAX_DAILY_TRADES}) reached")
            for tr in today_rows:
                if tr["status"] == "CLOSED" and tr["closed_at"]:
                    if now - parse_ts(tr["closed_at"]) < timedelta(minutes=COOLDOWN_MINUTES):
                        raise PulseT3BookError(f"in {COOLDOWN_MINUTES}m post-close cooldown")
            proposed_cost = round(ask * 100.0 * FIXED_QTY + open_fee, 2)
            capital_limit = max(0.0, round(MAX_DEPLOYED_CAPITAL_USD + min(0.0, realized), 2))
            if proposed_cost > capital_limit:
                raise PulseT3BookError("capital sleeve limit reached")

            self.db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right,
                    tier, tags_label, z_vwap, expiration, strike_usd,
                    contract_symbol, quantity, entry_spot, entry_option_price,
                    opened_at, open_quote_at, peak_spot, peak_option_price,
                    soft_stop_level_pct, stop_loss_spot, initial_stop_loss_spot,
                    entry_atr_5m, fees_usd, decision_cot_json, strategy_version
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    sim_id,
                    session_date_et,
                    "OPEN",
                    clean_ticker,
                    direction,
                    right,
                    tier,
                    tags_label,
                    z_vwap,
                    session_date_et,
                    strike,
                    symbol,
                    FIXED_QTY,
                    spot,
                    ask,
                    now.isoformat(),
                    str(clean_q["quoted_at"]),
                    spot,
                    ask,
                    self.ew.initial_stop_loss_roi_pct,
                    init_stop_spot,
                    init_stop_spot,
                    clean_atr,
                    open_fee,
                    cot_json,
                    STRATEGY_VERSION,
                ),
            )
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        return {
            "status": "SHADOW_OPEN",
            "simulation_id": sim_id,
            "session_date_et": session_date_et,
            "ticker": clean_ticker,
            "direction": direction,
            "right": right,
            "tier": tier,
            "tags_label": tags_label,
            "z_vwap": z_vwap,
            "expiration": session_date_et,
            "strike_usd": strike,
            "contract_symbol": symbol,
            "quantity": FIXED_QTY,
            "entry_price": ask,
            "bid_price": bid,
            "ask_price": ask,
            "entry_spot": spot,
            "open_fee_usd": open_fee,
            "opened_at_et": now_et.strftime("%H:%M"),
            "decision_cot": cot,
            "strategy_version": STRATEGY_VERSION,
            "note": "local hypothetical buy at real ask; no broker order",
        }

    def mark_open_position(
        self,
        quote: dict[str, Any] | None,
        current_spot: float | None,
        now: datetime,
        *,
        atr_5m: float = 0.0,
        spot_at: datetime | None = None,
    ) -> dict[str, Any] | None:
        row = self.open_position()
        if row is None:
            return None

        now_et = now.astimezone(ET)
        now_utc = now.astimezone(timezone.utc)
        sym = row["contract_symbol"]
        row_dict = dict(row)
        opened_utc = parse_ts(str(row["opened_at"])).astimezone(timezone.utc)
        open_q_utc = (
            parse_ts(str(row_dict["open_quote_at"])).astimezone(timezone.utc)
            if row_dict.get("open_quote_at")
            else opened_utc
        )
        prev_q_at: datetime | None = None
        if row_dict.get("last_mark_quote_at"):
            try:
                prev_q_at = parse_ts(str(row_dict["last_mark_quote_at"])).astimezone(timezone.utc)
            except ValueError:
                prev_q_at = None

        prev_s_at: datetime | None = None
        if row_dict.get("last_mark_spot_at"):
            try:
                prev_s_at = parse_ts(str(row_dict["last_mark_spot_at"])).astimezone(timezone.utc)
            except ValueError:
                prev_s_at = None

        spot_utc = spot_at.astimezone(timezone.utc) if isinstance(spot_at, datetime) and spot_at.tzinfo is not None else None
        spot_valid = (
            current_spot is not None
            and not isinstance(current_spot, bool)
            and math.isfinite(float(current_spot))
            and float(current_spot) > 0.0
            and spot_utc is not None
            and spot_utc.astimezone(ET).date() == now_et.date()
            and spot_utc <= now_utc + timedelta(seconds=5)
            and (now_utc - spot_utc).total_seconds() <= 120.0
            and spot_utc >= opened_utc
        )
        spot_advanced = spot_valid and (prev_s_at is None or spot_utc > prev_s_at)
        spot_clean: float | None = float(current_spot) if spot_advanced else None
        allow_spot_stop = spot_advanced
        next_s_iso = spot_utc.isoformat() if spot_advanced else row_dict.get("last_mark_spot_at")

        stop_loss_spot_val = float(row["stop_loss_spot"] or 0.0)
        dir_gex = "BULLISH" if row["direction"] == "BULL" else "BEARISH"

        def _persist_independent_spot() -> int:
            cur_hits = int(row["spot_stop_hits"] or 0)
            hit_now = spot_stop_crossed(dir_gex, stop_loss_spot_val, spot_clean)
            if spot_clean is not None and stop_loss_spot_val > 0 and spot_advanced:
                cur_hits = (cur_hits + 1) if hit_now else 0
            if cur_hits != int(row["spot_stop_hits"] or 0) or next_s_iso != row_dict.get("last_mark_spot_at"):
                self.db.execute(
                    "UPDATE positions SET spot_stop_hits=?, last_mark_spot_at=? WHERE id=? AND status='OPEN'",
                    (cur_hits, next_s_iso, row["id"]),
                )
                self.db.commit()
            return cur_hits

        if not isinstance(quote, dict):
            cur_spot_hits = _persist_independent_spot()
            return {
                "status": "SHADOW_URGENT_REVIEW",
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "contract_symbol": sym,
                "spot_stop_hits": cur_spot_hits,
                "spot_verified": spot_advanced,
                "reason": "missing closing bid quote",
            }
        try:
            q_stamp = parse_ts(str(quote.get("quoted_at") or ""))
            if (
                q_stamp.astimezone(ET).date() != now_et.date()
                or not (now - timedelta(seconds=120) <= q_stamp <= now + timedelta(seconds=5))
            ):
                raise PulseT3BookError("closing bid quote stale")
            bid, ask = validated_mark_prices(quote["bid_usd"], quote.get("ask_usd"))
        except (ValueError, KeyError, TypeError) as exc:
            cur_spot_hits = _persist_independent_spot()
            return {
                "status": "SHADOW_URGENT_REVIEW",
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "contract_symbol": sym,
                "spot_stop_hits": cur_spot_hits,
                "spot_verified": spot_advanced,
                "reason": str(exc),
            }
        pos = PositionState(
            position_id=row["id"],
            ticker=row["ticker"],
            direction=dir_gex,
            entry_spot=float(row["entry_spot"]),
            entry_option_price=float(row["entry_option_price"]),
            initial_stop_loss_spot=float(row["initial_stop_loss_spot"] or 0.0),
            stop_loss_spot=stop_loss_spot_val,
            target_spot=0.0,
            is_0dte=True,
            quantity=int(row["quantity"]),
            partial_harvested=False,
            peak_spot=float(row["peak_spot"]),
            peak_option_price=float(row["peak_option_price"]),
            peak_roi_pct=float(row["peak_roi_pct"]),
            soft_stop_level_pct=float(row["soft_stop_level_pct"]),
            trailing_stop_level_pct=float(row["trailing_stop_level_pct"]),
            breakeven_locked=bool(row["breakeven_locked"]),
            trailing_active=bool(row["trailing_active"]),
            stop_confirm_hits=int(row["stop_confirm_hits"] or 0),
            spot_stop_hits=int(row["spot_stop_hits"] or 0),
            entry_atr_5m=float(row["entry_atr_5m"] or 0.0),
        )
        q_utc = q_stamp.astimezone(timezone.utc)
        flat_hhmm = nyse_flat_by_hm(now_et.date(), default_hm=(15, 40), lead_minutes=20)
        is_eod_window = (now_et.hour, now_et.minute) >= flat_hhmm
        if q_utc < opened_utc or q_utc <= open_q_utc or (prev_q_at is not None and q_utc <= prev_q_at):
            cur_spot_hits = _persist_independent_spot()
            req_hits = max(1, int(self.ew.required_stop_confirm_ticks))
            if is_eod_window or cur_spot_hits >= req_hits:
                return {
                    "status": "SHADOW_URGENT_REVIEW",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "spot_stop_hits": cur_spot_hits,
                    "spot_verified": spot_advanced,
                    "reason": "out-of-order or duplicate closing bid quote during exit window",
                }
            entry_px = float(row["entry_option_price"])
            last_px_raw = row_dict.get("last_mark_option_price")
            hold_roi_pct = (
                round(((float(last_px_raw) - entry_px) / entry_px) * 100.0, 2)
                if (last_px_raw is not None and entry_px > 0)
                else None
            )
            return {
                "status": "SHADOW_HOLD",
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "contract_symbol": sym,
                "roi_pct": hold_roi_pct,
                "peak_roi_pct": float(row["peak_roi_pct"]),
                "trailing_stop_level_pct": float(row["trailing_stop_level_pct"]),
                "stop_loss_spot": float(row["stop_loss_spot"] or 0.0),
                "stop_confirm_hits": int(row["stop_confirm_hits"] or 0),
                "spot_stop_hits": cur_spot_hits,
                "hold_reason": "out_of_order_or_duplicate_quote",
                "spot_verified": spot_advanced,
            }

        pending_stop = pos.spot_stop_hits >= max(1, int(self.ew.required_stop_confirm_ticks)) and not spot_advanced
        if (pending_stop and spot_valid and spot_utc == prev_s_at
                and spot_stop_crossed(pos.direction, pos.stop_loss_spot, float(current_spot))):
            spot_clean = float(current_spot)
        allow_opt_stop = True
        next_q_iso = q_utc.isoformat()

        held_min = max(0.0, (now.astimezone(timezone.utc) - opened_utc).total_seconds() / 60.0)
        ew = replace(self.ew, eod_0dte_force_close_hhmm=flat_hhmm)
        action, reason, exit_px = evaluate_exit_tick(
            pos,
            current_spot=spot_clean,
            current_option_price=bid,
            held_minutes=held_min,
            current_et_hhmm=(now_et.hour, now_et.minute),
            w=ew,
            current_option_ask=ask,
            atr_5m=atr_5m if atr_5m > 0 else None,
            allow_option_stop_increment=allow_opt_stop,
            allow_spot_stop_increment=allow_spot_stop,
        )
        roi_pct = round(((exit_px - pos.entry_option_price) / pos.entry_option_price) * 100.0, 2)

        if action == "HOLD" or (pending_stop and action != "CLOSE_ALL"):
            self.db.execute(
                """UPDATE positions SET
                    peak_spot=?, peak_option_price=?, peak_roi_pct=?,
                    soft_stop_level_pct=?, trailing_stop_level_pct=?,
                    stop_loss_spot=?, initial_stop_loss_spot=?,
                    breakeven_locked=?, trailing_active=?,
                    stop_confirm_hits=?, spot_stop_hits=?,
                    last_mark_quote_at=?, last_mark_spot_at=?,
                    last_mark_option_price=?
                   WHERE id=? AND status='OPEN'""",
                (
                    pos.peak_spot,
                    pos.peak_option_price,
                    pos.peak_roi_pct,
                    pos.soft_stop_level_pct,
                    pos.trailing_stop_level_pct,
                    pos.stop_loss_spot,
                    pos.initial_stop_loss_spot,
                    int(pos.breakeven_locked),
                    int(pos.trailing_active),
                    int(pos.stop_confirm_hits),
                    int(pos.spot_stop_hits),
                    next_q_iso,
                    next_s_iso,
                    float(bid),
                    row["id"],
                ),
            )
            self.db.commit()
            return {
                "status": "SHADOW_URGENT_REVIEW" if pending_stop else "SHADOW_HOLD",
                **({"reason": "confirmed spot stop awaiting fresh evidence"} if pending_stop else {}),
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "contract_symbol": sym,
                "roi_pct": roi_pct,
                "peak_roi_pct": pos.peak_roi_pct,
                "trailing_stop_level_pct": pos.trailing_stop_level_pct,
                "stop_loss_spot": pos.stop_loss_spot,
                "stop_confirm_hits": pos.stop_confirm_hits,
                "spot_stop_hits": pos.spot_stop_hits,
                "hold_reason": reason,
                "bid_usd": bid,
                "ask_usd": ask,
                "spot_verified": spot_clean is not None,
            }

        qty = int(row["quantity"])
        close_fee = round(qty * SPXW_FEE_PER_CONTRACT_SIDE_USD, 2)
        round_trip_fee = round(qty * 2.0 * SPXW_FEE_PER_CONTRACT_SIDE_USD, 2)
        net_pnl = round((exit_px - pos.entry_option_price) * 100.0 * qty - round_trip_fee, 2)
        total_fees = round(float(row["fees_usd"]) + close_fee, 2)
        loss_refl = build_pulse_loss_reflection(
            reason=reason or "CLOSED",
            roi_pct=roi_pct,
            peak_roi_pct=pos.peak_roi_pct,
            net_pnl_usd=net_pnl,
            z_vwap=float(row["z_vwap"] or 0.0),
        )
        try:
            existing_cot = json.loads(row["decision_cot_json"]) if row["decision_cot_json"] else {}
        except Exception:
            existing_cot = {}
        if not isinstance(existing_cot, dict):
            existing_cot = {}
        existing_cot["5_review_reflection"] = loss_refl
        updated_cot_json = json.dumps(existing_cot, ensure_ascii=False)

        try:
            self.db.execute("BEGIN IMMEDIATE")
            updated = self.db.execute(
                """UPDATE positions SET
                    status='CLOSED',
                    peak_spot=?, peak_option_price=?, peak_roi_pct=?,
                    soft_stop_level_pct=?, trailing_stop_level_pct=?,
                    breakeven_locked=?, trailing_active=?,
                    closed_at=?, close_quote_at=?, exit_spot=?,
                    exit_option_price=?, roi_pct=?, realized_pnl_usd=?,
                    fees_usd=?, close_reason=?, decision_cot_json=?, loss_reflection=?
                   WHERE id=? AND status='OPEN'""",
                (
                    pos.peak_spot,
                    pos.peak_option_price,
                    pos.peak_roi_pct,
                    pos.soft_stop_level_pct,
                    pos.trailing_stop_level_pct,
                    int(pos.breakeven_locked),
                    int(pos.trailing_active),
                    now.isoformat(),
                    q_stamp.isoformat(),
                    spot_clean,
                    exit_px,
                    roi_pct,
                    net_pnl,
                    total_fees,
                    reason or "CLOSED",
                    updated_cot_json,
                    loss_refl,
                    row["id"],
                ),
            )
            if updated.rowcount != 1:
                raise PulseT3BookError("shadow position changed during close")
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        return {
            "status": "SHADOW_CLOSE",
            "simulation_id": row["id"],
            "session_date_et": row["session_date_et"],
            "ticker": row["ticker"],
            "direction": row["direction"],
            "right": row["right"],
            "tier": int(row["tier"]),
            "tags_label": row["tags_label"],
            "strike_usd": float(row["strike_usd"]),
            "contract_symbol": sym,
            "quantity": qty,
            "entry_price": pos.entry_option_price,
            "exit_price": exit_px,
            "entry_spot": pos.entry_spot,
            "exit_spot": spot_clean,
            "peak_roi_pct": pos.peak_roi_pct,
            "trailing_stop_level_pct": pos.trailing_stop_level_pct,
            "held_minutes": round(held_min),
            "opened_at_et": parse_ts(row["opened_at"]).astimezone(ET).strftime("%H:%M"),
            "closed_at_et": now_et.strftime("%H:%M"),
            "roi_pct": roi_pct,
            "realized_pnl_usd": net_pnl,
            "fees_usd": total_fees,
            "reason": reason or "CLOSED",
            "spot_verified": spot_clean is not None,
            "decision_cot": existing_cot,
            "loss_reflection": loss_refl if net_pnl <= 0 else "",
            "note": "local hypothetical close at real bid; no broker order",
        }

    def summary(self, session: str | None = None) -> dict[str, Any]:
        if session is not None:
            rows = [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM positions WHERE session_date_et = ? ORDER BY opened_at ASC",
                    (session,),
                ).fetchall()
            ]
        else:
            rows = [
                dict(r)
                for r in self.db.execute("SELECT * FROM positions ORDER BY opened_at ASC").fetchall()
            ]

        open_rows = [r for r in rows if r["status"] == "OPEN"]
        closed = [r for r in rows if r["status"] == "CLOSED"]
        closed.sort(key=lambda r: (r["closed_at"] or "", r["opened_at"] or ""))

        wins = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) > 0)
        losses = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) < 0)
        breakeven = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) == 0)
        closed_trades = len(closed)
        win_rate_pct = round(100.0 * wins / closed_trades, 2) if closed_trades > 0 else None

        cumulative = 0.0
        peak = 0.0
        max_drawdown = 0.0
        total_cost = 0.0
        rois: list[float] = []
        by_close_reason: dict[str, int] = {}
        by_direction: dict[str, dict[str, Any]] = {}
        by_tier: dict[str, dict[str, Any]] = {}

        for row in closed:
            pnl = float(row["realized_pnl_usd"] or 0.0)
            entry_cost = float(row["entry_option_price"] or 0.0) * 100.0 * int(row["quantity"] or 1)
            total_cost += entry_cost
            if row["roi_pct"] is not None:
                rois.append(float(row["roi_pct"]))
            cumulative += pnl
            if cumulative > peak:
                peak = cumulative
            max_drawdown = max(max_drawdown, peak - cumulative)

            reason = str(row["close_reason"] or "UNKNOWN")
            by_close_reason[reason] = by_close_reason.get(reason, 0) + 1

            dkey = str(row["direction"])
            dbkt = by_direction.setdefault(dkey, {"trades": 0, "wins": 0, "pnl_usd": 0.0})
            dbkt["trades"] += 1
            if pnl > 0:
                dbkt["wins"] += 1
            dbkt["pnl_usd"] = round(dbkt["pnl_usd"] + pnl, 2)

            tkey = f"T{int(row['tier'])}"
            tbkt = by_tier.setdefault(tkey, {"trades": 0, "wins": 0, "pnl_usd": 0.0})
            tbkt["trades"] += 1
            if pnl > 0:
                tbkt["wins"] += 1
            tbkt["pnl_usd"] = round(tbkt["pnl_usd"] + pnl, 2)

        avg_roi_pct = round(sum(rois) / len(rois), 2) if rois else None
        capital_return_pct = round(100.0 * cumulative / total_cost, 2) if total_cost > 0 else None
        total_fees = round(sum(float(r["fees_usd"] or 0.0) for r in rows), 2)

        return {
            "session_filter": session,
            "open_positions": len(open_rows),
            "closed_trades": closed_trades,
            "wins": wins,
            "losses": losses,
            "breakeven": breakeven,
            "win_rate_pct": win_rate_pct,
            "avg_roi_pct": avg_roi_pct,
            "total_cost_usd": round(total_cost, 2),
            "capital_return_pct": capital_return_pct,
            "realized_pnl_usd": round(cumulative, 2),
            "total_fees_usd": total_fees,
            "max_drawdown_usd": round(max_drawdown, 2),
            "by_direction": by_direction,
            "by_tier": by_tier,
            "by_close_reason": by_close_reason,
            "note": "local hypothetical fills at real Nightwatch NBBO; no broker orders",
        }


def format_summary_text(summary: dict[str, Any]) -> str:
    wr = f"{summary['win_rate_pct']:.1f}%" if summary.get("win_rate_pct") is not None else "N/A"
    avg_roi = f"{summary['avg_roi_pct']:+.2f}%" if summary.get("avg_roi_pct") is not None else "N/A"
    cap_ret = f"{summary['capital_return_pct']:+.2f}%" if summary.get("capital_return_pct") is not None else "N/A"
    return (
        f"已平仓 {summary['closed_trades']} 笔（胜 {summary['wins']} / 负 {summary['losses']} / 胜率 {wr}）｜"
        f"单笔均ROI {avg_roi}｜资金收益率 {cap_ret}｜"
        f"已实现净盈亏 ${summary['realized_pnl_usd']:+.2f}（含手续费 ${summary['total_fees_usd']:.2f}）｜"
        f"最大回撤 ${summary['max_drawdown_usd']:.2f}｜当前持仓 {summary['open_positions']}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect local Pulse T3+ 0DTE shadow ledger summary")
    parser.add_argument("--summary", action="store_true", help="Print local shadow performance summary")
    parser.add_argument("--session", help="Optional ET session date YYYY-MM-DD")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to SQLite shadow book")
    args = parser.parse_args()
    if not args.summary:
        parser.error("use --summary")
    book = PulseT3Book(Path(args.db))
    try:
        print(json.dumps(book.summary(args.session), ensure_ascii=False, indent=2))
    finally:
        book.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
