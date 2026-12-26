"""Durable local shadow ledger for GEX Heatmap 0DTE/1DTE directional buyer.

Records hypothetical option buys, partial scale-outs, and ratchet exits using
real Nightwatch option NBBO quotes (ask on open, bid on close). Never sends
broker orders.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from gex_buyer_strategy import (
    BuyerCandidate,
    EW,
    ExitWeights,
    PositionState,
    STRATEGY_VERSION,
    contracts_for,
    evaluate_exit_tick,
    spot_stop_crossed,
    validated_mark_prices,
    parity_spot_from_quotes,
    parse_ts,
    validate_buyer_quote,
)
from market_calendar import nyse_flat_by_hm

ET = ZoneInfo("America/New_York")
STATE = Path("state/gex_buyer_book.sqlite3")
FEE_PER_CONTRACT_SIDE_USD = 0.65
SLEEVE_CAPITAL_USD = 5000.0
RESERVE_CAPITAL_USD = 1000.0
MAX_DEPLOYED_CAPITAL_USD = SLEEVE_CAPITAL_USD - RESERVE_CAPITAL_USD
MAX_CONCURRENT_POSITIONS = 3
MAX_TRADES_PER_TICKER_DAY = 2
COOLDOWN_MINUTES = 30
DAILY_LOSS_LIMIT_USD = -500.0


def _closed_day(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        return parse_ts(str(raw)).astimezone(ET).date().isoformat()
    except (ValueError, TypeError, OverflowError):
        return None


class BuyerBookError(ValueError):
    pass


class GexBuyerBook:
    def __init__(self, path: Path = STATE, exit_weights: ExitWeights = EW):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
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
            structure_type TEXT NOT NULL,
            score REAL NOT NULL,
            expiration TEXT NOT NULL,
            is_0dte INTEGER NOT NULL,
            strike_usd REAL NOT NULL,
            contract_symbol TEXT NOT NULL,
            parity_symbol TEXT NOT NULL,
            initial_qty INTEGER NOT NULL,
            remaining_qty INTEGER NOT NULL,
            entry_spot REAL NOT NULL,
            entry_option_price REAL NOT NULL,
            initial_stop_loss_spot REAL NOT NULL,
            stop_loss_spot REAL NOT NULL,
            target_spot REAL NOT NULL,
            opened_at TEXT NOT NULL,
            open_quote_at TEXT NOT NULL,
            peak_spot REAL NOT NULL DEFAULT 0.0,
            peak_option_price REAL NOT NULL DEFAULT 0.0,
            peak_roi_pct REAL NOT NULL DEFAULT 0.0,
            soft_stop_level_pct REAL NOT NULL DEFAULT -22.0,
            trailing_stop_level_pct REAL NOT NULL DEFAULT -999.0,
            breakeven_locked INTEGER NOT NULL DEFAULT 0,
            trailing_active INTEGER NOT NULL DEFAULT 0,
            partial_harvested INTEGER NOT NULL DEFAULT 0,
            stop_confirm_hits INTEGER NOT NULL DEFAULT 0,
            spot_stop_hits INTEGER NOT NULL DEFAULT 0,
            entry_atr_5m REAL NOT NULL DEFAULT 0.0,
            last_mark_quote_at TEXT,
            last_mark_spot_at TEXT,
            last_mark_option_price REAL,
            closed_at TEXT,
            close_quote_at TEXT,
            exit_option_price REAL,
            realized_pnl_usd REAL NOT NULL DEFAULT 0.0,
            fees_usd REAL NOT NULL DEFAULT 0.0,
            close_reason TEXT,
            strategy_version TEXT
        )""")
        cols = {row["name"] for row in self.db.execute("PRAGMA table_info(positions)").fetchall()}
        if "stop_confirm_hits" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN stop_confirm_hits INTEGER NOT NULL DEFAULT 0")
        if "spot_stop_hits" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN spot_stop_hits INTEGER NOT NULL DEFAULT 0")
        if "entry_atr_5m" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN entry_atr_5m REAL NOT NULL DEFAULT 0.0")
        if "last_mark_quote_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_quote_at TEXT")
        if "last_mark_spot_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_spot_at TEXT")
        if "last_mark_option_price" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_option_price REAL")
        if "strategy_version" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN strategy_version TEXT")
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def open_positions(self) -> list[dict]:
        rows = self.db.execute(
            "SELECT * FROM positions WHERE status = 'OPEN' ORDER BY opened_at ASC"
        ).fetchall()
        return [dict(r) for r in rows]

    def day_pnl(self, session: str) -> float | None:
        """Attribute CLOSED realized PnL to closing ET day; fail closed on invalid closed_at."""
        closed_row = self.db.execute(
            """SELECT COALESCE(SUM(CASE WHEN closed_day_et(closed_at) = ? THEN realized_pnl_usd ELSE 0 END), 0),
                      COUNT(*) - COUNT(closed_day_et(closed_at))
                 FROM positions WHERE status = 'CLOSED'""",
            (session,),
        ).fetchone()
        if int(closed_row[1] or 0) > 0:
            return None
        partial_row = self.db.execute(
            """SELECT COALESCE(SUM(realized_pnl_usd), 0)
                 FROM positions WHERE status = 'OPEN' AND session_date_et = ?""",
            (session,),
        ).fetchone()
        return round(float(closed_row[0] or 0.0) + float(partial_row[0] or 0.0), 2)

    def deployed_capital(self) -> float:
        row = self.db.execute(
            "SELECT COALESCE(SUM(entry_option_price * 100.0 * remaining_qty + fees_usd), 0.0) "
            "FROM positions WHERE status = 'OPEN'"
        ).fetchone()
        return round(float(row[0] or 0.0), 2)

    def open_from_candidate(self, candidate: BuyerCandidate, quote: dict[str, Any], now: datetime) -> dict:
        ok, why, clean_q = validate_buyer_quote(quote, now)
        if not ok or clean_q is None:
            raise BuyerBookError(why)
        ask = float(clean_q["ask_usd"])
        qty = contracts_for(ask)
        open_fee = round(qty * FEE_PER_CONTRACT_SIDE_USD, 2)
        sim_id = f"{candidate.ticker}:{candidate.bucket_at}"
        session = candidate.session_date_et

        try:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM positions WHERE id = ?", (sim_id,)).fetchone():
                raise BuyerBookError("signal already simulated")
            open_rows = self.db.execute(
                "SELECT ticker FROM positions WHERE status = 'OPEN'"
            ).fetchall()
            if len(open_rows) >= MAX_CONCURRENT_POSITIONS:
                raise BuyerBookError(f"max concurrent positions ({MAX_CONCURRENT_POSITIONS}) reached")
            if any(r["ticker"] == candidate.ticker for r in open_rows):
                raise BuyerBookError(f"{candidate.ticker} already has open shadow position")
            realized = self.day_pnl(session)
            if realized is None:
                raise BuyerBookError("daily realized loss gate unavailable (invalid closed_at)")
            if realized <= DAILY_LOSS_LIMIT_USD:
                raise BuyerBookError("daily realized loss gate reached")
            proposed_cost = round(ask * 100.0 * qty + open_fee, 2)
            capital_limit = max(0.0, round(MAX_DEPLOYED_CAPITAL_USD + min(0.0, realized), 2))
            if round(self.deployed_capital() + proposed_cost, 2) > capital_limit:
                raise BuyerBookError("capital sleeve limit reached")
            today_rows = self.db.execute(
                "SELECT status, closed_at FROM positions WHERE session_date_et = ? AND ticker = ?",
                (session, candidate.ticker),
            ).fetchall()
            if len(today_rows) >= MAX_TRADES_PER_TICKER_DAY:
                raise BuyerBookError(f"{candidate.ticker} reached {MAX_TRADES_PER_TICKER_DAY} trades today")
            for row in today_rows:
                if row["status"] == "CLOSED" and row["closed_at"]:
                    if now - parse_ts(row["closed_at"]) < timedelta(minutes=COOLDOWN_MINUTES):
                        raise BuyerBookError(f"{candidate.ticker} in {COOLDOWN_MINUTES}m post-close cooldown")

            self.db.execute(
                """INSERT INTO positions (
                    id, session_date_et, status, ticker, direction, right,
                    structure_type, score, expiration, is_0dte, strike_usd,
                    contract_symbol, parity_symbol, initial_qty, remaining_qty,
                    entry_spot, entry_option_price, initial_stop_loss_spot,
                    stop_loss_spot, target_spot, opened_at, open_quote_at,
                    peak_spot, peak_option_price, soft_stop_level_pct, fees_usd,
                    strategy_version
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    sim_id, session, "OPEN", candidate.ticker, candidate.direction,
                    candidate.right, candidate.structure_type, candidate.score,
                    candidate.expiration, int(candidate.is_0dte), candidate.strike_usd,
                    candidate.contract_symbol, candidate.parity_symbol, qty, qty,
                    candidate.spot_usd, ask, candidate.stop_loss_spot,
                    candidate.stop_loss_spot, candidate.target_spot,
                    now.isoformat(), str(clean_q["quoted_at"]),
                    candidate.spot_usd, ask, self.ew.initial_stop_loss_roi_pct, open_fee,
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
            "ticker": candidate.ticker,
            "direction": candidate.direction,
            "structure_type": candidate.structure_type,
            "score": candidate.score,
            "expiration": candidate.expiration,
            "contract_symbol": candidate.contract_symbol,
            "strike_usd": candidate.strike_usd,
            "right": candidate.right,
            "quantity": qty,
            "entry_price": ask,
            "bid_price": float(clean_q["bid_usd"]),
            "ask_price": ask,
            "entry_spot": candidate.spot_usd,
            "stop_loss_spot": candidate.stop_loss_spot,
            "target_spot": candidate.target_spot,
            "open_fee_usd": open_fee,
            "opened_at_et": now.astimezone(ET).strftime("%H:%M"),
            "regime": candidate.regime,
            "node_growth": candidate.node_growth,
            "wall_migration": candidate.wall_migration,
            "is_0dte": candidate.is_0dte,
            "notes": candidate.notes,
            "strategy_version": STRATEGY_VERSION,
            "note": "local hypothetical buy at real ask; no broker order",
        }

    def mark_open_positions(
        self,
        quotes_by_symbol: dict[str, dict[str, Any]],
        fallback_spots: dict[str, float],
        now: datetime,
        *,
        fallback_spot_times: dict[str, datetime] | None = None,
    ) -> list[dict]:
        """Evaluate every open shadow position against fresh bid quotes & parity spot."""
        results: list[dict] = []
        now_et = now.astimezone(ET)
        now_utc = now.astimezone(timezone.utc)
        et_hhmm = (now_et.hour, now_et.minute)
        req_hits = max(1, int(self.ew.required_stop_confirm_ticks))
        for row in self.open_positions():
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

            q = quotes_by_symbol.get(sym)
            parity_q = quotes_by_symbol.get(row["parity_symbol"])
            call_q, put_q = (q, parity_q) if row["right"] == "C" else (parity_q, q)
            spot_raw: float | None = None
            spot_at: datetime | None = None
            spot_max_age_sec = 900.0
            if isinstance(call_q, dict) and isinstance(put_q, dict):
                parity_val = parity_spot_from_quotes(float(row["strike_usd"]), call_q, put_q, now)
                if parity_val is not None:
                    try:
                        spot_at = min(parse_ts(str(call_q["quoted_at"])), parse_ts(str(put_q["quoted_at"])))
                        spot_raw = parity_val
                        spot_max_age_sec = 120.0
                    except (KeyError, ValueError):
                        spot_raw = None
                        spot_at = None
            if spot_raw is None:
                fb = fallback_spots.get(row["ticker"])
                if fb is not None and not isinstance(fb, bool):
                    try:
                        fb_val = float(fb)
                        if math.isfinite(fb_val) and fb_val > 0.0:
                            spot_raw = fb_val
                            spot_at = fallback_spot_times.get(row["ticker"]) if fallback_spot_times else None
                            spot_max_age_sec = 900.0
                    except (TypeError, ValueError):
                        spot_raw = None

            spot_utc = spot_at.astimezone(timezone.utc) if isinstance(spot_at, datetime) and spot_at.tzinfo is not None else None
            spot_valid = (
                spot_raw is not None
                and not isinstance(spot_raw, bool)
                and math.isfinite(float(spot_raw))
                and float(spot_raw) > 0.0
                and spot_utc is not None
                and spot_utc.astimezone(ET).date() == now_et.date()
                and spot_utc <= now_utc + timedelta(seconds=5)
                and (now_utc - spot_utc).total_seconds() <= spot_max_age_sec
                and spot_utc >= opened_utc
            )
            spot_advanced = spot_valid and (prev_s_at is None or spot_utc > prev_s_at)
            effective_spot: float | None = float(spot_raw) if spot_advanced else None
            allow_spot_stop = spot_advanced
            next_s_iso = spot_utc.isoformat() if spot_advanced else row_dict.get("last_mark_spot_at")

            stop_loss_spot = float(row["stop_loss_spot"])
            target_spot = float(row["target_spot"])
            direction = str(row["direction"])

            def _persist_independent_spot() -> int:
                cur_hits = int(row["spot_stop_hits"] or 0)
                hit_now = spot_stop_crossed(direction, stop_loss_spot, effective_spot)
                if effective_spot is not None and stop_loss_spot > 0 and spot_advanced:
                    cur_hits = (cur_hits + 1) if hit_now else 0
                if cur_hits != int(row["spot_stop_hits"] or 0) or next_s_iso != row_dict.get("last_mark_spot_at"):
                    self.db.execute(
                        "UPDATE positions SET spot_stop_hits=?, last_mark_spot_at=? WHERE id=? AND status='OPEN'",
                        (cur_hits, next_s_iso, row["id"]),
                    )
                    self.db.commit()
                return cur_hits

            if not isinstance(q, dict):
                cur_spot_hits = _persist_independent_spot()
                results.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "spot_stop_hits": cur_spot_hits,
                    "spot_verified": spot_advanced,
                    "reason": "missing closing bid quote",
                })
                continue
            try:
                q_stamp = parse_ts(str(q.get("quoted_at", "")))
                if (
                    q_stamp.astimezone(ET).date() != now_et.date()
                    or not (now - timedelta(seconds=120) <= q_stamp <= now + timedelta(seconds=5))
                ):
                    raise BuyerBookError("closing bid quote stale")
                bid, ask = validated_mark_prices(q["bid_usd"], q.get("ask_usd"))
            except (ValueError, KeyError, TypeError) as exc:
                cur_spot_hits = _persist_independent_spot()
                results.append({
                    "status": "SHADOW_URGENT_REVIEW",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "spot_stop_hits": cur_spot_hits,
                    "spot_verified": spot_advanced,
                    "reason": str(exc),
                })
                continue
            q_utc = q_stamp.astimezone(timezone.utc)
            eod_flat_hm = nyse_flat_by_hm(
                now_et.date(),
                default_hm=self.ew.eod_0dte_force_close_hhmm,
                lead_minutes=20,
            )
            is_eod_window = bool(row["is_0dte"]) and et_hhmm >= eod_flat_hm
            if q_utc < opened_utc or q_utc <= open_q_utc or (prev_q_at is not None and q_utc <= prev_q_at):
                cur_spot_hits = _persist_independent_spot()
                target_hit = (
                    effective_spot is not None
                    and target_spot > 0
                    and spot_advanced
                    and ((direction == "BULLISH" and effective_spot >= target_spot) or (direction == "BEARISH" and effective_spot <= target_spot))
                )
                if is_eod_window or cur_spot_hits >= req_hits or target_hit:
                    results.append({
                        "status": "SHADOW_URGENT_REVIEW",
                        "simulation_id": row["id"],
                        "ticker": row["ticker"],
                        "contract_symbol": sym,
                        "spot_stop_hits": cur_spot_hits,
                        "spot_verified": spot_advanced,
                        "reason": "out-of-order or duplicate closing bid quote during exit window",
                    })
                    continue
                entry_px = float(row["entry_option_price"])
                last_px_raw = row_dict.get("last_mark_option_price")
                hold_roi_pct = (
                    round(((float(last_px_raw) - entry_px) / entry_px) * 100.0, 2)
                    if (last_px_raw is not None and entry_px > 0)
                    else None
                )
                results.append({
                    "status": "SHADOW_HOLD",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "remaining_qty": int(row["remaining_qty"]),
                    "roi_pct": hold_roi_pct,
                    "peak_roi_pct": float(row["peak_roi_pct"]),
                    "stop_confirm_hits": int(row["stop_confirm_hits"] or 0),
                    "spot_stop_hits": cur_spot_hits,
                    "hold_reason": "out_of_order_or_duplicate_quote",
                    "spot_verified": spot_advanced,
                })
                continue

            allow_opt_stop = True
            next_q_iso = q_utc.isoformat()

            pos = PositionState(
                position_id=row["id"],
                ticker=row["ticker"],
                direction=row["direction"],
                entry_spot=float(row["entry_spot"]),
                entry_option_price=float(row["entry_option_price"]),
                initial_stop_loss_spot=float(row["initial_stop_loss_spot"]),
                stop_loss_spot=float(row["stop_loss_spot"]),
                target_spot=float(row["target_spot"]),
                is_0dte=bool(row["is_0dte"]),
                quantity=int(row["remaining_qty"]),
                partial_harvested=bool(row["partial_harvested"]),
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
            # A confirmed stop survives an unavailable bid. A repeat may execute it,
            # but must never add a vote or update the peak from stale evidence.
            pending_stop = pos.spot_stop_hits >= req_hits and not spot_advanced
            if (pending_stop and spot_valid and spot_utc == prev_s_at
                    and spot_stop_crossed(pos.direction, pos.stop_loss_spot, float(spot_raw))):
                effective_spot = spot_raw
            held_min = max(0.0, (now - parse_ts(row["opened_at"])).total_seconds() / 60.0)
            action, reason, exit_px = evaluate_exit_tick(
                pos,
                current_spot=effective_spot,
                current_option_price=bid,
                held_minutes=held_min,
                current_et_hhmm=et_hhmm,
                w=self.ew,
                current_option_ask=ask,
                session_date=now_et.date(),
                allow_option_stop_increment=allow_opt_stop,
                allow_spot_stop_increment=allow_spot_stop,
            )
            roi_pct = round(((exit_px - pos.entry_option_price) / pos.entry_option_price) * 100.0, 2)

            if action == "HOLD" or (pending_stop and action != "CLOSE_ALL"):
                self.db.execute(
                    """UPDATE positions SET
                        peak_spot=?, peak_option_price=?, peak_roi_pct=?,
                        soft_stop_level_pct=?, trailing_stop_level_pct=?,
                        stop_loss_spot=?, breakeven_locked=?, trailing_active=?,
                        stop_confirm_hits=?, spot_stop_hits=?,
                        last_mark_quote_at=?, last_mark_spot_at=?,
                        last_mark_option_price=?
                       WHERE id=? AND status='OPEN'""",
                    (
                        pos.peak_spot, pos.peak_option_price, pos.peak_roi_pct,
                        pos.soft_stop_level_pct, pos.trailing_stop_level_pct,
                        pos.stop_loss_spot, int(pos.breakeven_locked), int(pos.trailing_active),
                        int(pos.stop_confirm_hits), int(pos.spot_stop_hits),
                        next_q_iso, next_s_iso, float(bid),
                        row["id"],
                    ),
                )
                self.db.commit()
                results.append({
                    "status": "SHADOW_URGENT_REVIEW" if pending_stop else "SHADOW_HOLD",
                    **({"reason": "confirmed spot stop awaiting fresh evidence"} if pending_stop else {}),
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "contract_symbol": sym,
                    "remaining_qty": pos.quantity,
                    "roi_pct": roi_pct,
                    "peak_roi_pct": pos.peak_roi_pct,
                    "stop_confirm_hits": pos.stop_confirm_hits,
                    "spot_stop_hits": pos.spot_stop_hits,
                    "hold_reason": reason,
                    "bid_usd": bid,
                    "ask_usd": ask,
                    "spot_verified": spot_advanced,
                })
                continue

            if action == "SCALE_OUT_50" and row["remaining_qty"] >= 2:
                sold_qty = max(1, int(row["remaining_qty"]) // 2)
                new_rem = int(row["remaining_qty"]) - sold_qty
                close_fee = round(sold_qty * FEE_PER_CONTRACT_SIDE_USD, 2)
                round_trip_fee = round(sold_qty * 2.0 * FEE_PER_CONTRACT_SIDE_USD, 2)
                part_pnl = round((exit_px - pos.entry_option_price) * 100.0 * sold_qty - round_trip_fee, 2)
                try:
                    self.db.execute("BEGIN IMMEDIATE")
                    self.db.execute(
                        """UPDATE positions SET
                            remaining_qty=?, partial_harvested=1,
                            peak_spot=?, peak_option_price=?, peak_roi_pct=?,
                            soft_stop_level_pct=?, trailing_stop_level_pct=?,
                            stop_loss_spot=?, breakeven_locked=?, trailing_active=?,
                            stop_confirm_hits=?, spot_stop_hits=?,
                            last_mark_quote_at=?, last_mark_spot_at=?,
                            last_mark_option_price=?,
                            realized_pnl_usd = realized_pnl_usd + ?,
                            fees_usd = fees_usd + ?
                           WHERE id=? AND status='OPEN'""",
                        (
                            new_rem, pos.peak_spot, pos.peak_option_price, pos.peak_roi_pct,
                            pos.soft_stop_level_pct, pos.trailing_stop_level_pct,
                            pos.stop_loss_spot, int(pos.breakeven_locked), int(pos.trailing_active),
                            int(pos.stop_confirm_hits), int(pos.spot_stop_hits),
                            next_q_iso, next_s_iso, float(bid),
                            part_pnl, close_fee, row["id"],
                        ),
                    )
                    self.db.commit()
                except Exception:
                    self.db.rollback()
                    raise
                opened_et = parse_ts(row["opened_at"]).astimezone(ET).strftime("%H:%M")
                closed_et = now.astimezone(ET).strftime("%H:%M")
                results.append({
                    "status": "SHADOW_SCALE_OUT",
                    "simulation_id": row["id"],
                    "ticker": row["ticker"],
                    "direction": row["direction"],
                    "structure_type": row["structure_type"],
                    "expiration": row["expiration"],
                    "contract_symbol": sym,
                    "strike_usd": float(row["strike_usd"]),
                    "right": row["right"],
                    "sold_qty": sold_qty,
                    "remaining_qty": new_rem,
                    "entry_price": pos.entry_option_price,
                    "exit_price": exit_px,
                    "entry_spot": pos.entry_spot,
                    "exit_spot": effective_spot,
                    "target_spot": pos.target_spot,
                    "peak_roi_pct": pos.peak_roi_pct,
                    "trailing_stop_level_pct": pos.trailing_stop_level_pct,
                    "held_minutes": round(held_min),
                    "opened_at_et": opened_et,
                    "closed_at_et": closed_et,
                    "roi_pct": roi_pct,
                    "realized_pnl_usd": part_pnl,
                    "reason": reason or "SCALE_OUT_50",
                    "spot_verified": spot_advanced,
                })
                continue

            # CLOSE_ALL (or SCALE_OUT_50 fallback if remaining_qty == 1)
            rem_qty = int(row["remaining_qty"])
            close_fee = round(rem_qty * FEE_PER_CONTRACT_SIDE_USD, 2)
            round_trip_fee = round(rem_qty * 2.0 * FEE_PER_CONTRACT_SIDE_USD, 2)
            final_part_pnl = round((exit_px - pos.entry_option_price) * 100.0 * rem_qty - round_trip_fee, 2)
            total_net_pnl = round(float(row["realized_pnl_usd"]) + final_part_pnl, 2)
            total_fees = round(float(row["fees_usd"]) + close_fee, 2)
            try:
                self.db.execute("BEGIN IMMEDIATE")
                updated = self.db.execute(
                    """UPDATE positions SET
                        status='CLOSED', remaining_qty=0,
                        peak_spot=?, peak_option_price=?, peak_roi_pct=?,
                        soft_stop_level_pct=?, trailing_stop_level_pct=?,
                        stop_loss_spot=?, breakeven_locked=?, trailing_active=?,
                        closed_at=?, close_quote_at=?, exit_option_price=?,
                        realized_pnl_usd=?, fees_usd=?, close_reason=?
                       WHERE id=? AND status='OPEN'""",
                    (
                        pos.peak_spot, pos.peak_option_price, pos.peak_roi_pct,
                        pos.soft_stop_level_pct, pos.trailing_stop_level_pct,
                        pos.stop_loss_spot, int(pos.breakeven_locked), int(pos.trailing_active),
                        now.isoformat(), q_stamp.isoformat(), exit_px,
                        total_net_pnl, total_fees, reason or "CLOSED", row["id"],
                    ),
                )
                if updated.rowcount != 1:
                    raise BuyerBookError("shadow position changed during close")
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
            opened_et = parse_ts(row["opened_at"]).astimezone(ET).strftime("%H:%M")
            closed_et = now.astimezone(ET).strftime("%H:%M")
            results.append({
                "status": "SHADOW_CLOSE",
                "simulation_id": row["id"],
                "ticker": row["ticker"],
                "direction": row["direction"],
                "structure_type": row["structure_type"],
                "expiration": row["expiration"],
                "contract_symbol": sym,
                "strike_usd": float(row["strike_usd"]),
                "right": row["right"],
                "quantity": int(row["initial_qty"]),
                "entry_price": pos.entry_option_price,
                "exit_price": exit_px,
                "entry_spot": pos.entry_spot,
                "exit_spot": effective_spot,
                "target_spot": pos.target_spot,
                "peak_roi_pct": pos.peak_roi_pct,
                "trailing_stop_level_pct": pos.trailing_stop_level_pct,
                "held_minutes": round(held_min),
                "opened_at_et": opened_et,
                "closed_at_et": closed_et,
                "roi_pct": roi_pct,
                "realized_pnl_usd": total_net_pnl,
                "fees_usd": total_fees,
                "reason": reason or "CLOSED",
                "spot_verified": effective_spot is not None,
                "note": "local hypothetical close at real bid; no broker order",
            })
        return results

    def summary(self, session: str | None = None) -> dict:
        if session is not None:
            rows = [dict(r) for r in self.db.execute(
                "SELECT * FROM positions WHERE session_date_et = ? ORDER BY opened_at ASC", (session,)
            ).fetchall()]
        else:
            rows = [dict(r) for r in self.db.execute(
                "SELECT * FROM positions ORDER BY opened_at ASC"
            ).fetchall()]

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
        by_close_reason: dict[str, int] = {}
        by_ticker: dict[str, dict[str, Any]] = {}
        for row in closed:
            pnl = float(row["realized_pnl_usd"] or 0.0)
            cumulative += pnl
            if cumulative > peak:
                peak = cumulative
            max_drawdown = max(max_drawdown, peak - cumulative)
            reason = str(row["close_reason"] or "UNKNOWN")
            by_close_reason[reason] = by_close_reason.get(reason, 0) + 1
            tk = str(row["ticker"])
            bucket = by_ticker.setdefault(tk, {"trades": 0, "pnl_usd": 0.0})
            bucket["trades"] += 1
            bucket["pnl_usd"] = round(bucket["pnl_usd"] + pnl, 2)

        total_fees = round(sum(float(r["fees_usd"] or 0.0) for r in rows), 2)
        return {
            "session_filter": session,
            "open_count": len(open_rows),
            "open_positions": [r["contract_symbol"] for r in open_rows],
            "closed_trades": closed_trades,
            "wins": wins,
            "losses": losses,
            "breakeven": breakeven,
            "win_rate_pct": win_rate_pct,
            "total_realized_pnl_usd": round(cumulative, 2),
            "total_fees_usd": total_fees,
            "max_drawdown_usd": round(max_drawdown, 2),
            "by_close_reason": by_close_reason,
            "by_ticker": by_ticker,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect GEX Buyer shadow simulation ledger")
    parser.add_argument("--summary", action="store_true", help="print JSON performance summary")
    parser.add_argument("--session", help="filter by ET session date YYYY-MM-DD")
    parser.add_argument("--db", default=str(STATE), help="path to GEX buyer SQLite database")
    args = parser.parse_args()
    if not args.summary:
        parser.error("--summary is required")
    book = GexBuyerBook(Path(args.db))
    try:
        print(json.dumps(book.summary(session=args.session), ensure_ascii=False, indent=2))
    finally:
        book.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
