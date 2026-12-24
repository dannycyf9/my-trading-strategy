"""Durable local shadow ledger. Records hypothetical fills; never calls a broker."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import inspect
import json
import math
import sqlite3
import time as wall_time
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from quote_health import validated_pair
from nightwatch_client import NightwatchError
from market_calendar import spx_vertical_flat_by_hm
from spread_exit import SpreadPosition, checked_close_debit, evaluate_exit, is_spot_invalidated
from spx_vertical import (
    CLOSE_SLIPPAGE_POINTS,
    InvalidData,
    OPEN_SLIPPAGE_POINTS,
    ROUND_TRIP_FEE_USD,
    STRATEGY_VERSION,
    compute_vertical_economics,
    ts,
    validate_vertical_open_quote,
)

STATE = Path("state/shadow_book.sqlite3")
SLIPPAGE_POINTS = 0.10  # conservative net spread price adjustment on each side
OPEN_FEE_USD = 2.0
CLOSE_FEE_USD = 2.0
ROUND_TRIP_FEE_USD = OPEN_FEE_USD + CLOSE_FEE_USD


class ShadowError(ValueError):
    pass


def build_vertical_decision_cot(
    *,
    observation: dict,
    side: str,
    short_symbol: str,
    long_symbol: str,
    short_strike: float,
    long_strike: float,
    credit: float,
    max_loss: float,
    invalidation_spot: float,
    review_reflection: str = "持仓观察中：待平仓后归因生成。",
) -> dict[str, str]:
    """Build standardized 5-step Chain-of-Thought for SPX vertical credit spreads."""
    structs = ", ".join(str(s) for s in (observation.get("structures") or [])) or "A-G"
    spot = observation.get("spot_usd")
    spot_str = f"{float(spot):.2f}" if spot is not None else "N/A"
    return {
        "1_macro_sector": f"SPX 0DTE 10:00-12:30 ET 窗口｜现货 {spot_str}（高波动/双向冲突门控放行）",
        "2_structure_trigger": f"结构 {structs} 触发 {side} · bucket {observation.get('bucket_at')}",
        "3_contract_leg": f"SPXW {side} 卖 {short_symbol}({short_strike:g}) / 买 {long_symbol}({long_strike:g}) · 净权利金 ${credit:.2f}",
        "4_invalidation_risk": f"现货失效 {invalidation_spot:.2f} · 最大风险 ${max_loss:.2f} · 50%锁利/+75%止盈 · 13:00 ET 强平",
        "5_review_reflection": review_reflection,
    }


def build_vertical_loss_reflection(
    *,
    reason: str,
    pnl_usd: float,
    credit_points: float,
    debit_points: float,
    side: str,
) -> str:
    r_up = str(reason or "").upper()
    if pnl_usd > 0.0:
        return f"顺势收租盈利 ${pnl_usd:+.2f}（净权利金 ${credit_points:.2f} → 平仓借方 ${debit_points:.2f}，{r_up}）。"
    if "TRAILING" in r_up:
        return f"亏损反思[PROFIT_GIVEBACK]：{side} 曾触发 +50% 锁利但回落平在 ${pnl_usd:+.2f}（{r_up}）。"
    if "LOSS_LIMIT" in r_up:
        return f"亏损反思[EXECUTION_SLIPPAGE]：{side} 触及净损失上限（平仓借方 ${debit_points:.2f}，${pnl_usd:+.2f}，{r_up}）。"
    return f"亏损反思[DIRECTION_WRONG]：{side} 现货击穿失效线或逆向走强（{r_up}，${pnl_usd:+.2f}）；计入结构缓冲与 12:00 ET 破前高复盘。"


class ShadowBook:
    def __init__(self, path: Path = STATE, *, ws_reader=None):
        self.ws_reader = ws_reader
        self.quote_source = None
        self.quote_age = None
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout = 5000")
        self.db.execute("""CREATE TABLE IF NOT EXISTS positions (
            id TEXT PRIMARY KEY, session_date_et TEXT NOT NULL, status TEXT NOT NULL,
            side TEXT NOT NULL DEFAULT 'PUT_CREDIT',
            short_symbol TEXT NOT NULL, long_symbol TEXT NOT NULL,
            short_strike REAL NOT NULL, long_strike REAL NOT NULL,
            credit_points REAL NOT NULL, width_points REAL NOT NULL,
            invalidation_spot REAL NOT NULL, opened_at TEXT NOT NULL,
            open_quote_at TEXT NOT NULL, closed_at TEXT, close_quote_at TEXT,
            debit_points REAL, realized_pnl_usd REAL, close_reason TEXT,
            trailing_armed INTEGER NOT NULL DEFAULT 0, fees_usd REAL NOT NULL DEFAULT 0.0,
            spot_breach_hits INTEGER NOT NULL DEFAULT 0, loss_breach_hits INTEGER NOT NULL DEFAULT 0,
            decision_cot_json TEXT, loss_reflection TEXT,
            last_mark_quote_key TEXT, last_mark_short_quote_at TEXT, last_mark_long_quote_at TEXT,
            last_mark_spot_at TEXT, last_seen_short_quote_at TEXT, last_seen_long_quote_at TEXT,
            exit_diagnostics_json TEXT,
            strategy_version TEXT)""")
        cols = {row["name"] for row in self.db.execute("PRAGMA table_info(positions)").fetchall()}
        if "side" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN side TEXT NOT NULL DEFAULT 'PUT_CREDIT'")
        if "trailing_armed" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN trailing_armed INTEGER NOT NULL DEFAULT 0")
        if "fees_usd" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN fees_usd REAL NOT NULL DEFAULT 0.0")
        if "spot_breach_hits" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN spot_breach_hits INTEGER NOT NULL DEFAULT 0")
        if "loss_breach_hits" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN loss_breach_hits INTEGER NOT NULL DEFAULT 0")
        if "decision_cot_json" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN decision_cot_json TEXT")
        if "loss_reflection" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN loss_reflection TEXT")
        if "last_mark_quote_key" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_quote_key TEXT")
        if "last_mark_short_quote_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_short_quote_at TEXT")
        if "last_mark_long_quote_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_long_quote_at TEXT")
        if "last_mark_spot_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_mark_spot_at TEXT")
        if "last_seen_short_quote_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_seen_short_quote_at TEXT")
        if "last_seen_long_quote_at" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN last_seen_long_quote_at TEXT")
        if "exit_diagnostics_json" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN exit_diagnostics_json TEXT")
        if "strategy_version" not in cols:
            self.db.execute("ALTER TABLE positions ADD COLUMN strategy_version TEXT")
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_open_shadow ON positions(status) WHERE status = 'OPEN'")
        self.db.commit()

    def close(self):
        self.db.close()

    def open_position(self) -> dict | None:
        row = self.db.execute("SELECT * FROM positions WHERE status = 'OPEN'").fetchone()
        return dict(row) if row else None

    def day_pnl(self, session: str) -> float:
        row = self.db.execute("SELECT COALESCE(SUM(realized_pnl_usd), 0) FROM positions "
                              "WHERE session_date_et = ? AND status = 'CLOSED'", (session,)).fetchone()
        return round(float(row[0]), 2)

    def open_from_candidate(self, observation: dict, now: datetime) -> dict:
        if observation.get("status") != "RESEARCH_CANDIDATE" or not observation.get("new_observation"):
            raise ShadowError("fresh research candidate required")
        side = str(observation.get("side", "PUT_CREDIT"))
        if side not in ("PUT_CREDIT", "CALL_CREDIT"):
            raise ShadowError("invalid spread side")
        q = observation["quote"]
        session = now.astimezone(ZoneInfo("America/New_York")).date().isoformat()
        try:
            vq = validate_vertical_open_quote(q, side, now, require_meta=False)
        except InvalidData as exc:
            msg = str(exc)
            if "older than 15 seconds" in msg or "in the future" in msg:
                raise ShadowError(f"opening quote stale: {msg}") from None
            raise ShadowError(f"opening quote invalid: {msg}") from None
        stamp = ts(q["quoted_at"])
        # The entry consumed both quotes. Older observations only carried their minimum.
        entry_legs = [ts(q.get(f"{leg}_quoted_at", q["quoted_at"])).astimezone(timezone.utc)
                      for leg in ("short", "long")]
        if min(entry_legs) != stamp or max(entry_legs) > now + timedelta(seconds=2):
            raise ShadowError("opening leg quote timestamps inconsistent")
        width = vq["width"]
        right = "P" if side == "PUT_CREDIT" else "C"
        econ = compute_vertical_economics(
            vq["short_bid"],
            vq["long_ask"],
            width,
            open_slippage=SLIPPAGE_POINTS,
            close_slippage=CLOSE_SLIPPAGE_POINTS,
            round_trip_fee_usd=ROUND_TRIP_FEE_USD,
        )
        credit = econ["net_credit"]
        if credit < 0.50 or not (0 < credit < width) or not math.isfinite(credit):
            raise ShadowError("shadow spread price invalid")
        max_loss = econ["theoretical_max_loss_usd"]
        stressed_loss = econ["stressed_max_loss_usd"]
        if stressed_loss > 500 or stressed_loss > 5000 - 1000:
            raise ShadowError("shadow risk sleeve exceeded")
        signal_id = str(observation["bucket_at"])
        short_symbol = _osi_option(session, right, float(q["short_strike"]))
        long_symbol = _osi_option(session, right, float(q["long_strike"]))
        cot = build_vertical_decision_cot(
            observation=observation,
            side=side,
            short_symbol=short_symbol,
            long_symbol=long_symbol,
            short_strike=float(q["short_strike"]),
            long_strike=float(q["long_strike"]),
            credit=credit,
            max_loss=max_loss,
            invalidation_spot=float(observation["invalidation_spot"]),
        )
        cot_json = json.dumps(cot, ensure_ascii=False)
        try:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM positions WHERE status = 'OPEN'").fetchone():
                raise ShadowError("one shadow position already open")
            if self.db.execute("SELECT 1 FROM positions WHERE id = ?", (signal_id,)).fetchone():
                raise ShadowError("signal already simulated")
            if self.day_pnl(session) <= -250:
                raise ShadowError("daily realized loss gate reached")
            closed_today = self.db.execute(
                "SELECT side, realized_pnl_usd, close_reason FROM positions WHERE session_date_et = ? AND status = 'CLOSED'",
                (session,),
            ).fetchall()
            if any(float(r["realized_pnl_usd"] or 0.0) < 0 and r["side"] != side for r in closed_today):
                raise ShadowError("same-day revenge reversal blocked after loss")
            if any(
                r["close_reason"] in ("SPOT_INVALIDATION", "LOSS_LIMIT_125_PER_CONTRACT", "LOSS_LIMIT_1X_CLEAN_MID")
                for r in closed_today
            ):
                raise ShadowError("same-day re-entry blocked after stop-out")
            if any(float(r["realized_pnl_usd"] or 0.0) < 0 for r in closed_today):
                raise ShadowError("same-day re-entry blocked after realized loss")
            self.db.execute("""INSERT INTO positions
                (id,session_date_et,status,side,short_symbol,long_symbol,short_strike,long_strike,
                 credit_points,width_points,invalidation_spot,opened_at,open_quote_at,trailing_armed,fees_usd,decision_cot_json,
                 last_mark_short_quote_at,last_mark_long_quote_at,last_seen_short_quote_at,last_seen_long_quote_at,
                 strategy_version)
                 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (signal_id, session, "OPEN", side, short_symbol, long_symbol,
                 float(q["short_strike"]), float(q["long_strike"]), credit, width,
                 float(observation["invalidation_spot"]), now.isoformat(), stamp.isoformat(), 0, OPEN_FEE_USD, cot_json,
                 entry_legs[0].isoformat(), entry_legs[1].isoformat(),
                 entry_legs[0].isoformat(), entry_legs[1].isoformat(),
                 STRATEGY_VERSION))
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return {"status": "SHADOW_OPEN", "simulation_id": signal_id,
                "side": side,
                "credit_points": credit, "max_loss_usd": max_loss,
                "open_fee_usd": OPEN_FEE_USD,
                "short_symbol": short_symbol, "long_symbol": long_symbol,
                "strategy_version": STRATEGY_VERSION,
                "short_strike": float(q["short_strike"]),
                "long_strike": float(q["long_strike"]),
                "invalidation_spot": float(observation["invalidation_spot"]),
                "expiration": session,
                "decision_cot": cot,
                "note": "local hypothetical fill; no Nightwatch or broker order"}

    @staticmethod
    def _read_exit_pair(client, position, now, now_fn, retry_delay_sec, sleep_fn, deadline_mono, mono_fn,
                        observed: dict[str, datetime], ages):
        """Collect independent leg times even when only one leg of a response is usable."""
        symbols = [position["short_symbol"], position["long_symbol"]]
        quotes: dict = {}
        oq_fn = client.option_quotes
        try:
            oq_params = inspect.signature(oq_fn).parameters
        except (TypeError, ValueError):
            oq_params = {}
        for attempt in range(2):
            if deadline_mono is not None and mono_fn() >= deadline_mono:
                raise ShadowError("closing quote deadline reached")
            try:
                kwargs: dict = {}
                if deadline_mono is not None and "deadline_ts" in oq_params:
                    rem_sec = deadline_mono - mono_fn()
                    if rem_sec <= 0.0:
                        raise ShadowError("closing quote deadline reached")
                    client_clock = getattr(client, "_time", wall_time.time)
                    kwargs["deadline_ts"] = float(client_clock()) + rem_sec
                if deadline_mono is not None and "max_attempts" in oq_params:
                    kwargs["max_attempts"] = 1
                response = oq_fn(symbols, **kwargs)
                if deadline_mono is not None and mono_fn() > deadline_mono:
                    raise ShadowError("closing quote response exceeded deadline")
                if (not isinstance(response, dict) or not isinstance(response.get("_meta", {}), dict)
                        or response.get("_meta", {}).get("stale")):
                    raise ShadowError("closing quote response stale")
                data = response.get("data")
                if not isinstance(data, dict) or not isinstance(data.get("quotes"), list):
                    raise ShadowError("closing quote unavailable")
                quotes = {q.get("contract_symbol"): q for q in data["quotes"] if isinstance(q, dict)}
                eval_now = now_fn() if now_fn is not None else now
                eval_utc = eval_now.astimezone(timezone.utc)
                valid = {}
                problem = "closing leg quote missing"
                for symbol, required in zip(symbols, ("ask_usd", "bid_usd")):
                    if symbol not in quotes:
                        continue
                    q = quotes[symbol]
                    try:
                        stamp = ts(q["quoted_at"]).astimezone(timezone.utc)
                        age = (eval_utc - stamp).total_seconds()
                        if age >= 0:
                            ages.append(age)
                        if not eval_utc - timedelta(seconds=15) <= stamp <= eval_utc:
                            problem = f"closing leg quote stale ({(eval_utc-stamp).total_seconds():.3f}s)"
                            continue
                        prices = {}
                        for key in ("bid_usd", "ask_usd"):
                            value = q.get(key)
                            if value is None and key != required:
                                continue
                            if isinstance(value, bool) or not math.isfinite(float(value)) or float(value) < 0:
                                raise ValueError("invalid price")
                            prices[key] = float(value)
                        if len(prices) == 2 and prices["bid_usd"] > prices["ask_usd"]:
                            problem = "inverted closing leg quote"
                            continue
                    except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
                        problem = "closing bid/ask or timestamp invalid"
                        continue
                    observed[symbol] = max(stamp, observed.get(symbol, stamp))
                    valid[symbol] = (stamp, prices)
                if data.get("unavailable") or set(symbols) != set(quotes):
                    raise ShadowError("closing quote unavailable" if data.get("unavailable") else "closing leg quote missing")
                if len(valid) == 2:
                    short_at, short = valid[symbols[0]]
                    long_at, long = valid[symbols[1]]
                    try:
                        if abs((short_at - long_at).total_seconds()) > 5:
                            raise ValueError("closing leg timestamp skew exceeds 5 seconds")
                        checked_close_debit(position["width_points"], short["ask_usd"], long["bid_usd"],
                                            short.get("bid_usd"), long.get("ask_usd"))
                    except ValueError as exc:
                        raise ShadowError(f"URGENT_MANUAL_REVIEW_BAD_QUOTE: {exc}") from exc
                break
            except ShadowError:
                if attempt == 0:
                    if deadline_mono is not None and (mono_fn() + max(0.0, retry_delay_sec)) >= deadline_mono:
                        raise
                    if retry_delay_sec > 0:
                        sleep_fn(retry_delay_sec)
                    continue
                raise
        if len(valid) != 2:
            raise ShadowError(problem)
        short_at, short = valid[symbols[0]]
        long_at, long = valid[symbols[1]]
        return (eval_now, (short_at, long_at), short["ask_usd"], long["bid_usd"],
                short.get("bid_usd"), long.get("ask_usd"))

    def evaluate_open(
        self,
        client,
        spot: float | None,
        now: datetime,
        *,
        spot_at: datetime | None = None,
        spot_max_age_sec: float = 120.0,
        now_fn: Callable[[], datetime] | None = None,
        retry_delay_sec: float = 1.5,
        sleep_fn: Callable[[float], None] = wall_time.sleep,
        deadline_mono: float | None = None,
        mono_fn: Callable[[], float] = wall_time.monotonic,
    ) -> dict:
        position = self.open_position()
        if position is None:
            return {"status": "NO_SHADOW_POSITION"}
        if spot is not None and (isinstance(spot, bool) or not math.isfinite(spot) or spot < 0):
            raise ShadowError("closing spot invalid")
        self.quote_source = None
        self.quote_age = None
        observed: dict[str, datetime] = {}
        quote_failure = None
        ages = []
        try:
            eval_now, stamps, short_ask, long_bid, short_bid, long_ask = self._read_exit_pair(
                client, position, now, now_fn, retry_delay_sec, sleep_fn, deadline_mono, mono_fn, observed, ages
            )
        except (NightwatchError, ValueError, KeyError, TypeError, OSError) as exc:
            # Even on a failed request an independent spot may reset a stale breach.
            quote_failure = exc
            eval_now = now_fn() if now_fn is not None else now
        self.quote_age = max(ages, default=None)
        if self.ws_reader is not None and (deadline_mono is None or deadline_mono - mono_fn() > .3):
            symbols = [position["short_symbol"], position["long_symbol"]]
            rows = self.ws_reader(symbols)
            eval_now = now_fn() if now_fn else now
            pair = validated_pair(rows, symbols, eval_now)
            if quote_failure is None and (eval_now - min(stamps)).total_seconds() > 15:
                quote_failure = ShadowError("closing leg quote stale after WS check")
            if pair:
                (sa, sb, ask), (la, bid, l_ask) = pair
                if quote_failure is None:
                    if ((sa == stamps[0] and ask != short_ask) or (la == stamps[1] and bid != long_bid)):
                        quote_failure = ShadowError("conflicting REST/WS closing prices at identical timestamp")
                elif not str(quote_failure).startswith("URGENT_MANUAL_REVIEW_BAD_QUOTE"):
                    try:
                        checked_close_debit(position["width_points"], ask, bid, sb, l_ask)
                    except ValueError:
                        pass
                    else:
                        stamps, short_ask, long_bid, short_bid, long_ask = (sa, la), ask, bid, sb, l_ask
                        for sym, stamp in zip(symbols, stamps):
                            observed[sym] = max(observed.get(sym, stamp), stamp)
                        quote_failure = None
                        self.quote_source = "WS"
        if quote_failure is None:
            self.quote_source = self.quote_source or "REST"
            self.quote_age = max(self.quote_age or 0, (eval_now - min(stamps)).total_seconds())
        eval_utc = eval_now.astimezone(timezone.utc)
        opened_utc = ts(str(position["opened_at"])).astimezone(timezone.utc)
        open_q_raw = position.get("open_quote_at") or position["opened_at"]
        open_q_utc = ts(str(open_q_raw)).astimezone(timezone.utc)

        prev_q_key = position.get("last_mark_quote_key")
        prev_sq_raw = position.get("last_mark_short_quote_at")
        prev_lq_raw = position.get("last_mark_long_quote_at")
        if (not prev_sq_raw or not prev_lq_raw) and prev_q_key and "|" in str(prev_q_key):
            p0, p1 = str(prev_q_key).split("|", 1)
            prev_sq_raw = prev_sq_raw or p0
            prev_lq_raw = prev_lq_raw or p1
        prev_sq_utc = ts(str(prev_sq_raw)).astimezone(timezone.utc) if prev_sq_raw else open_q_utc
        prev_lq_utc = ts(str(prev_lq_raw)).astimezone(timezone.utc) if prev_lq_raw else open_q_utc
        prev_seen_sq_raw = position.get("last_seen_short_quote_at")
        prev_seen_lq_raw = position.get("last_seen_long_quote_at")
        seen_sq = ts(prev_seen_sq_raw).astimezone(timezone.utc) if prev_seen_sq_raw else prev_sq_utc
        seen_lq = ts(prev_seen_lq_raw).astimezone(timezone.utc) if prev_seen_lq_raw else prev_lq_utc
        seen_sq = max(seen_sq, observed.get(position["short_symbol"], seen_sq))
        seen_lq = max(seen_lq, observed.get(position["long_symbol"], seen_lq))
        option_quotes_usable = False
        if quote_failure is None:
            short_q_utc, long_q_utc = stamps
            option_quotes_usable = (
                min(stamps) >= opened_utc
                and short_q_utc == seen_sq and long_q_utc == seen_lq
                and short_q_utc > prev_sq_utc and long_q_utc > prev_lq_utc
            )
        next_seen_sq_iso = seen_sq.isoformat()
        next_seen_lq_iso = seen_lq.isoformat()

        prev_s_raw = position.get("last_mark_spot_at")
        prev_s_utc: datetime | None = ts(str(prev_s_raw)).astimezone(timezone.utc) if prev_s_raw else None
        if spot is not None and spot_at is not None and spot_at.tzinfo is not None:
            spot_utc = spot_at.astimezone(timezone.utc)
            spot_fresh = (
                eval_utc - timedelta(seconds=spot_max_age_sec) <= spot_utc <= eval_utc
                and spot_utc >= opened_utc
                and spot_utc >= open_q_utc
            )
            allow_spot_inc = spot_fresh and (prev_s_utc is None or spot_utc > prev_s_utc)
            repeat_spot = spot_fresh and spot_utc == prev_s_utc
            next_s_iso = spot_utc.isoformat() if allow_spot_inc else prev_s_raw
        else:
            # Never borrow option quote timestamps for spot invalidation counting.
            allow_spot_inc = repeat_spot = False
            next_s_iso = prev_s_raw

        trailing_armed = bool(position["trailing_armed"])
        spot_breach_hits = int(position.get("spot_breach_hits") or 0)
        loss_breach_hits = int(position.get("loss_breach_hits") or 0)

        def _exec_with_deadline(fn):
            if deadline_mono is None:
                try:
                    return fn()
                except sqlite3.OperationalError as exc:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise ShadowError(f"shadow book sqlite error: {exc}") from exc
            rem_ms = int((deadline_mono - mono_fn()) * 1000.0)
            if rem_ms <= 0:
                raise ShadowError("closing commit exceeded deadline")
            try:
                self.db.execute(f"PRAGMA busy_timeout = {rem_ms}")
                return fn()
            except sqlite3.OperationalError as exc:
                if self.db.in_transaction:
                    self.db.rollback()
                raise ShadowError(f"shadow book sqlite error: {exc}") from exc
            finally:
                try:
                    self.db.execute("PRAGMA busy_timeout = 5000")
                except sqlite3.Error:
                    pass

        if not option_quotes_usable:
            inv_spot = float(position["invalidation_spot"])
            spot_crossed = (
                spot is not None
                and is_spot_invalidated(str(position["side"]), float(spot), inv_spot)
            )
            if spot is not None and allow_spot_inc:
                new_spot_hits = (spot_breach_hits + 1) if spot_crossed else 0
            else:
                new_spot_hits = spot_breach_hits
            if (
                new_spot_hits != spot_breach_hits
                or next_s_iso != prev_s_raw
                or next_seen_sq_iso != prev_seen_sq_raw
                or next_seen_lq_iso != prev_seen_lq_raw
            ):
                def _write_non_usable_hold():
                    self.db.execute("BEGIN IMMEDIATE")
                    if deadline_mono is not None and mono_fn() > deadline_mono:
                        raise ShadowError("closing commit exceeded deadline")
                    self.db.execute(
                        "UPDATE positions SET spot_breach_hits=?, last_mark_spot_at=?, last_seen_short_quote_at=?, last_seen_long_quote_at=? WHERE id=? AND status='OPEN'",
                        (int(new_spot_hits), next_s_iso, next_seen_sq_iso, next_seen_lq_iso, position["id"]),
                    )
                    if deadline_mono is not None and mono_fn() > deadline_mono:
                        raise ShadowError("closing commit exceeded deadline")
                    self.db.commit()
                try:
                    _exec_with_deadline(_write_non_usable_hold)
                except Exception:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
            if quote_failure is not None:
                raise quote_failure
            eval_et = eval_now.astimezone(ZoneInfo("America/New_York"))
            flat_h, flat_m = spx_vertical_flat_by_hm(eval_et.date())
            expired_now = eval_et.time() >= dt_time(flat_h, flat_m)
            if expired_now or new_spot_hits >= SpreadPosition.required_spot_breach_hits:
                raise ShadowError("closing leg quote pre-open, regressed, or duplicate")
            return {
                "status": "SHADOW_HOLD",
                "simulation_id": position["id"],
                "estimated_pnl_usd": None,
                "trailing_armed": trailing_armed,
                "spot_breach_hits": new_spot_hits,
                "loss_breach_hits": loss_breach_hits,
                "stops_on_hold": True,
                "spot_verified": spot is not None and allow_spot_inc,
                "hold_reason": "out_of_order_or_duplicate_quote",
            }
        next_sq_iso, next_lq_iso = next_seen_sq_iso, next_seen_lq_iso
        q_key = f"{next_sq_iso}|{next_lq_iso}"
        debit = checked_close_debit(position["width_points"], short_ask, long_bid,
                                    short_bid, long_ask, SLIPPAGE_POINTS)
        spread = SpreadPosition(credit_usd=position["credit_points"],
                                width_points=position["width_points"], quantity=1,
                                side=position["side"], invalidation_spot=position["invalidation_spot"],
                                trailing_armed=trailing_armed,
                                spot_breach_hits=spot_breach_hits,
                                loss_breach_hits=loss_breach_hits)
        pending = spot_breach_hits >= spread.required_spot_breach_hits
        spot_usable = allow_spot_inc or (pending and repeat_spot)
        decision = evaluate_exit(spread, short_ask=short_ask, long_bid=long_bid, spot=spot if spot_usable else None,
                                 quote_age_seconds=max(0.0, (eval_utc - min(stamps)).total_seconds()), now=eval_now,
                                 round_trip_fee_usd=ROUND_TRIP_FEE_USD,
                                 short_bid=short_bid, long_ask=long_ask,
                                 slippage_points=SLIPPAGE_POINTS,
                                 allow_spot_increment=allow_spot_inc,
                                 allow_loss_increment=True)
        diag: dict = {}
        if position.get("exit_diagnostics_json"):
            try:
                loaded_diag = json.loads(position["exit_diagnostics_json"])
                if isinstance(loaded_diag, dict):
                    diag = loaded_diag
            except (TypeError, ValueError):
                diag = {}
        diag.update({
            "credit_points": float(position["credit_points"]),
            "executable_debit": debit,
            "short_ask": short_ask,
            "long_bid": long_bid,
            "short_bid": short_bid,
            "long_ask": long_ask,
            "clean_mid_debit": decision.clean_mid_debit,
            "loss_threshold": decision.loss_threshold,
            "fees_usd": ROUND_TRIP_FEE_USD,
        })
        if decision.loss_breach_hits == 0:
            for k in ("first_breach_clean_mid_debit", "first_breach_executable_debit", "first_breach_at"):
                diag.pop(k, None)
        elif decision.loss_breach_hits == 1 and "first_breach_clean_mid_debit" not in diag:
            diag["first_breach_clean_mid_debit"] = decision.clean_mid_debit
            diag["first_breach_executable_debit"] = debit
            diag["first_breach_at"] = min(stamps).isoformat()
        diag["last_exit_quote_source"] = self.quote_source
        diag_json = json.dumps(diag, ensure_ascii=False)
        if not decision.close:
            new_armed = trailing_armed or decision.arm_trailing
            new_hits = decision.spot_breach_hits
            new_loss_hits = decision.loss_breach_hits
            if (
                new_armed != trailing_armed
                or new_hits != spot_breach_hits
                or new_loss_hits != loss_breach_hits
                or q_key != prev_q_key
                or next_sq_iso != prev_sq_raw
                or next_lq_iso != prev_lq_raw
                or next_s_iso != prev_s_raw
                or next_seen_sq_iso != prev_seen_sq_raw
                or next_seen_lq_iso != prev_seen_lq_raw
            ):
                def _write_hold():
                    self.db.execute("BEGIN IMMEDIATE")
                    if deadline_mono is not None and mono_fn() > deadline_mono:
                        raise ShadowError("closing commit exceeded deadline")
                    self.db.execute(
                        """UPDATE positions SET trailing_armed=?, spot_breach_hits=?, loss_breach_hits=?,
                           last_mark_quote_key=?, last_mark_short_quote_at=?, last_mark_long_quote_at=?,
                           last_mark_spot_at=?, last_seen_short_quote_at=?, last_seen_long_quote_at=?,
                           exit_diagnostics_json=?
                           WHERE id=? AND status='OPEN'""",
                        (
                            int(new_armed), int(new_hits), int(new_loss_hits),
                            q_key, next_sq_iso, next_lq_iso, next_s_iso,
                            next_seen_sq_iso, next_seen_lq_iso, diag_json, position["id"],
                        ),
                    )
                    if deadline_mono is not None and mono_fn() > deadline_mono:
                        raise ShadowError("closing commit exceeded deadline")
                    self.db.commit()
                try:
                    _exec_with_deadline(_write_hold)
                except Exception:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
                trailing_armed = new_armed
            if new_hits >= spread.required_spot_breach_hits:
                raise ShadowError("confirmed spot invalidation awaiting fresh spot or executable quotes")
            return {"status": "SHADOW_HOLD", "simulation_id": position["id"],
                    "estimated_pnl_usd": decision.estimated_pnl_usd,
                    "trailing_armed": trailing_armed,
                    "spot_breach_hits": new_hits,
                    "loss_breach_hits": new_loss_hits,
                    "stops_on_hold": decision.stops_on_hold,
                    "spot_verified": spot_usable}
        if decision.estimated_pnl_usd is None:
            raise ShadowError(decision.reason)
        loss_refl = build_vertical_loss_reflection(
            reason=decision.reason,
            pnl_usd=float(decision.estimated_pnl_usd),
            credit_points=float(position["credit_points"]),
            debit_points=debit,
            side=position["side"],
        )
        try:
            existing_cot = json.loads(position["decision_cot_json"]) if position.get("decision_cot_json") else {}
        except Exception:
            existing_cot = {}
        if not isinstance(existing_cot, dict):
            existing_cot = {}
        existing_cot["5_review_reflection"] = loss_refl
        updated_cot_json = json.dumps(existing_cot, ensure_ascii=False)
        def _write_close():
            if deadline_mono is not None and mono_fn() > deadline_mono:
                raise ShadowError("closing commit exceeded deadline")
            self.db.execute("BEGIN IMMEDIATE")
            if deadline_mono is not None and mono_fn() > deadline_mono:
                raise ShadowError("closing commit exceeded deadline")
            updated = self.db.execute("""UPDATE positions SET status='CLOSED', closed_at=?,
                close_quote_at=?, debit_points=?, realized_pnl_usd=?, close_reason=?, fees_usd=?,
                decision_cot_json=?, loss_reflection=?, last_mark_quote_key=?,
                last_mark_short_quote_at=?, last_mark_long_quote_at=?,
                last_mark_spot_at=?, last_seen_short_quote_at=?, last_seen_long_quote_at=?,
                exit_diagnostics_json=?
                WHERE id=? AND status='OPEN'""",
                (eval_now.isoformat(), min(stamps).isoformat(), debit,
                 decision.estimated_pnl_usd, decision.reason, ROUND_TRIP_FEE_USD,
                 updated_cot_json, loss_refl, q_key, next_sq_iso, next_lq_iso,
                 next_s_iso, next_seen_sq_iso, next_seen_lq_iso, diag_json, position["id"]))
            if updated.rowcount != 1:
                raise ShadowError("shadow position changed during close")
            if deadline_mono is not None and mono_fn() > deadline_mono:
                raise ShadowError("closing commit exceeded deadline")
            self.db.commit()

        try:
            _exec_with_deadline(_write_close)
        except Exception:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        return {"status": "SHADOW_CLOSE", "simulation_id": position["id"],
                "side": position["side"],
                "debit_points": debit, "realized_pnl_usd": decision.estimated_pnl_usd,
                "fees_usd": ROUND_TRIP_FEE_USD,
                "close_short_only": decision.close_short_only,
                "spot_verified": spot_usable,
                "short_strike": position["short_strike"],
                "long_strike": position["long_strike"],
                "short_symbol": position["short_symbol"],
                "long_symbol": position["long_symbol"],
                "reason": decision.reason,
                "decision_cot": existing_cot,
                "loss_reflection": loss_refl if float(decision.estimated_pnl_usd) <= 0 else "",
                "note": "local hypothetical fill; no Nightwatch or broker order"}

    def summary(self, session: str | None = None) -> dict:
        if session is not None:
            rows = [dict(r) for r in self.db.execute(
                "SELECT * FROM positions WHERE session_date_et = ? ORDER BY opened_at ASC",
                (session,),
            ).fetchall()]
        else:
            rows = [dict(r) for r in self.db.execute(
                "SELECT * FROM positions ORDER BY opened_at ASC"
            ).fetchall()]

        open_rows = [r for r in rows if r["status"] == "OPEN"]
        open_position = open_rows[0] if open_rows else None

        closed = [r for r in rows if r["status"] == "CLOSED"]
        closed.sort(key=lambda r: (r["closed_at"] or "", r["opened_at"] or ""))

        wins = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) > 0)
        losses = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) < 0)
        breakeven = sum(1 for r in closed if float(r["realized_pnl_usd"] or 0.0) == 0)
        closed_trades = len(closed)
        win_rate_pct = round(100 * wins / closed_trades, 2) if closed_trades > 0 else None

        cumulative = 0.0
        peak = 0.0
        max_drawdown = 0.0
        by_close_reason: dict[str, int] = {}
        for row in closed:
            pnl = float(row["realized_pnl_usd"] or 0.0)
            cumulative += pnl
            if cumulative > peak:
                peak = cumulative
            drawdown = peak - cumulative
            if drawdown > max_drawdown:
                max_drawdown = drawdown
            reason = str(row["close_reason"] or "UNKNOWN")
            by_close_reason[reason] = by_close_reason.get(reason, 0) + 1

        total_fees_usd = round(sum(float(r["fees_usd"] or 0.0) for r in closed), 2)
        return {
            "session_filter": session,
            "open_position": open_position,
            "closed_trades": closed_trades,
            "wins": wins,
            "losses": losses,
            "breakeven": breakeven,
            "win_rate_pct": win_rate_pct,
            "total_realized_pnl_usd": round(cumulative, 2),
            "total_fees_usd": total_fees_usd,
            "max_drawdown_usd": round(max_drawdown, 2),
            "by_close_reason": by_close_reason,
        }


def _osi_option(session: str, right: str, strike: float) -> str:
    if right not in ("P", "C"):
        raise ShadowError("option right must be P or C")
    if strike <= 0 or strike * 1000 != round(strike * 1000):
        raise ShadowError("invalid strike")
    return f"SPXW{session[2:4]}{session[5:7]}{session[8:10]}{right}{round(strike * 1000):08d}"


def _osi_put(session: str, strike: float) -> str:
    return _osi_option(session, "P", strike)


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect local shadow simulation ledger")
    parser.add_argument("--summary", action="store_true", help="print JSON performance summary")
    parser.add_argument("--session", help="filter by ET session date YYYY-MM-DD")
    parser.add_argument("--db", default=str(STATE), help="path to shadow SQLite database")
    args = parser.parse_args()
    if not args.summary:
        parser.error("--summary is required")
    book = ShadowBook(Path(args.db))
    try:
        print(json.dumps(book.summary(session=args.session), ensure_ascii=False, indent=2))
    finally:
        book.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
