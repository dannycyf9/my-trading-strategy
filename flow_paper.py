"""Durable local shadow ledger (MAIN + F1_SHADOW) for Flow x GEX Attribution.

Stores hypothetical Flow option buys (always filled at live ask) and F1
capacity-rejected shadow trades in `state/flow_book.sqlite3`, plus decision
attribution rows in `logs/flow_decisions.jsonl`. Never submits broker orders.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import statistics
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from flow_strategy import (ExecutionGateResult, FlowAlert, Gex3DResult, LEGACY_STRATEGY_VERSION,
                           STRATEGY_VERSION, classify_flow_conviction, parse_ts_tz)

ET = ZoneInfo("America/New_York")
DEFAULT_DB = Path("state/flow_book.sqlite3")
DEFAULT_DECISION_LOG = Path("logs/flow_decisions.jsonl")
OPTION_FEE_PER_CONTRACT_SIDE = 0.65
MAX_OPEN_MAIN = 5
MAX_DAILY_MAIN = 10
ICT_COOLDOWN = timedelta(minutes=20)
ICT_DAILY_UNITS = 50
ICT_REQUEST_UNITS = 25  # 500 records at the local estimate of 20 per unit
MAX_OPEN_F1_SHADOW = 15
SLEEVE_CAPITAL_MAIN_USD = 5000.0
RESERVE_CAPITAL_MAIN_USD = 1000.0
MAX_DEPLOYED_CAPITAL_MAIN_USD = SLEEVE_CAPITAL_MAIN_USD - RESERVE_CAPITAL_MAIN_USD
DAILY_LOSS_LIMIT_USD = -500.0
F1_CAPACITY_REASONS = ("持仓已满", "同标的同方向已有仓")


class FlowBookError(ValueError):
    pass


def _closed_day(raw: str) -> str | None:
    stamp = parse_ts_tz(raw)
    try:
        return stamp.astimezone(ET).date().isoformat() if stamp else None
    except OverflowError:
        return None


class FlowBook:
    def __init__(self, path: Path = DEFAULT_DB, *, ict_enabled: bool = False):
        self.ict_enabled = ict_enabled
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("closed_day_et", 1, _closed_day, deterministic=True)
        self.db.execute("PRAGMA busy_timeout = 5000")
        self.db.execute("""CREATE TABLE IF NOT EXISTS positions (
            position_id TEXT PRIMARY KEY,
            ledger TEXT NOT NULL,
            status TEXT NOT NULL,
            session_date_et TEXT NOT NULL,
            aggregate_id TEXT NOT NULL,
            ticker TEXT NOT NULL,
            contract_symbol TEXT NOT NULL,
            expiration TEXT NOT NULL,
            right TEXT NOT NULL,
            strike_usd REAL NOT NULL,
            dte_at_open INTEGER NOT NULL,
            flow_side TEXT NOT NULL,
            flow_premium_usd REAL NOT NULL,
            flow_avg_price_usd REAL NOT NULL,
            quantity INTEGER NOT NULL,
            entry_ask_usd REAL NOT NULL,
            entry_bid_usd REAL,
            peak_bid_usd REAL NOT NULL,
            stop_hits INTEGER NOT NULL DEFAULT 0,
            trailing_armed INTEGER NOT NULL DEFAULT 0,
            gex_ok INTEGER NOT NULL DEFAULT 0,
            gex_structure TEXT,
            gex_dom_sign TEXT,
            gex_dom_side TEXT,
            gex_path_density TEXT,
            gex_score INTEGER NOT NULL DEFAULT 0,
            gex_label TEXT,
            anchor_permission TEXT,
            anchor_room_pct REAL,
            f1_below_avg INTEGER,
            f1_gap_pct REAL,
            reject_reason TEXT,
            opened_at TEXT NOT NULL,
            open_quote_at TEXT,
            last_mark_quote_at TEXT,
            entry_fee_usd REAL NOT NULL DEFAULT 0.0,
            exit_fee_usd REAL NOT NULL DEFAULT 0.0,
            closed_at TEXT,
            close_quote_at TEXT,
            exit_bid_usd REAL,
            exit_reason TEXT,
            net_pnl_usd REAL NOT NULL DEFAULT 0.0,
            roi_pct REAL,
            has_sweep INTEGER NOT NULL DEFAULT 0,
            conviction_tier TEXT DEFAULT 'STANDARD',
            vol_oi_ratio REAL
        )""")
        cols = {row["name"] for row in self.db.execute("PRAGMA table_info(positions)").fetchall()}
        for col_def in (
            ("has_sweep", "INTEGER NOT NULL DEFAULT 0"),
            ("conviction_tier", "TEXT DEFAULT 'STANDARD'"),
            ("vol_oi_ratio", "REAL"),
            ("close_quote_at", "TEXT"),
            ("last_mark_quote_at", "TEXT"),
            ("strategy_version", "TEXT"),
            ("session_entry_seq", "INTEGER"),
            ("ict_enabled", "INTEGER NOT NULL DEFAULT 0"),
        ):
            if col_def[0] not in cols:
                self.db.execute(f"ALTER TABLE positions ADD COLUMN {col_def[0]} {col_def[1]}")
        self.db.execute("""CREATE TABLE IF NOT EXISTS ict_reservations (
            day TEXT NOT NULL, window_end TEXT NOT NULL, ticker TEXT NOT NULL, units INTEGER NOT NULL,
            PRIMARY KEY(day, ticker))""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS seen_aggregates (
            aggregate_id TEXT PRIMARY KEY,
            session_date_et TEXT NOT NULL,
            first_seen_at TEXT NOT NULL
        )""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )""")
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def sampled_ict(self, day: str, ticker: str) -> bool:
        return self.db.execute(
            "SELECT 1 FROM ict_reservations WHERE day=? AND ticker=?", (day, ticker)
        ).fetchone() is not None

    def reserve_ict(self, end: datetime, ticker: str) -> bool:
        """Debit before I/O, including timeouts and crashes. One atomic SQLite statement."""
        end = end.astimezone(ET)
        day = end.date().isoformat()
        try:
            self.db.execute("BEGIN IMMEDIATE")
            cur = self.db.execute(
                """INSERT OR IGNORE INTO ict_reservations(day, window_end, ticker, units)
                   SELECT ?, ?, ?, ? WHERE
                   (SELECT COALESCE(SUM(units), 0) FROM ict_reservations WHERE day=?) + ? <= ?
                   AND NOT EXISTS (SELECT 1 FROM meta WHERE key=?)
                   AND NOT EXISTS (SELECT 1 FROM ict_reservations WHERE day=? AND ticker=?)""",
                (day, end.isoformat(), ticker, ICT_REQUEST_UNITS, day, ICT_REQUEST_UNITS,
                 ICT_DAILY_UNITS, "ict_pause:" + day, day, ticker))
            self.db.commit()
            return cur.rowcount == 1
        except Exception:
            self.db.rollback()
            raise

    def main_entries(self, day: str) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM positions WHERE ledger='MAIN' AND session_date_et=?", (day,)
        ).fetchone()[0]

    def is_seen(self, aggregate_id: str) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM seen_aggregates WHERE aggregate_id = ?", (aggregate_id,)
        ).fetchone()
        return row is not None

    def mark_seen(self, aggregate_id: str, session_date_et: str, now_iso: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO seen_aggregates VALUES (?, ?, ?)",
            (aggregate_id, session_date_et, now_iso),
        )
        self.db.commit()

    def get_meta(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return str(row["value"]) if row else None

    def set_meta(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        self.db.commit()

    def open_positions(self, ledger: str | None = None) -> list[dict[str, Any]]:
        if ledger:
            rows = self.db.execute(
                "SELECT * FROM positions WHERE status = 'OPEN' AND ledger = ? ORDER BY opened_at ASC",
                (ledger,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM positions WHERE status = 'OPEN' ORDER BY opened_at ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def daily_realized_pnl(self, session_date_et: str, ledger: str = "MAIN") -> float | None:
        # A delayed exit consumes the closing session's budget. An undated loss
        # cannot safely be assigned to any session, so pause entries only.
        row = self.db.execute(
            """SELECT SUM(CASE WHEN closed_day_et(closed_at) = ? THEN net_pnl_usd ELSE 0 END),
                      COUNT(*) - COUNT(closed_day_et(closed_at))
                 FROM positions WHERE ledger = ? AND status = 'CLOSED'""",
            (session_date_et, ledger),
        ).fetchone()
        return None if row[1] else round(float(row[0] or 0), 2)

    def deployed_capital_main(self) -> float:
        row = self.db.execute(
            "SELECT COALESCE(SUM(entry_ask_usd * 100.0 * quantity + entry_fee_usd), 0.0) "
            "FROM positions WHERE status = 'OPEN' AND ledger = 'MAIN'"
        ).fetchone()
        return round(float(row[0]), 2)

    def check_main_capacity(
        self,
        session_date_et: str,
        ticker: str,
        right: str,
        contract_symbol: str,
        *,
        proposed_cost_usd: float = 0.0,
        now_et: datetime | None = None,
        unrealized_pnl_usd: float = 0.0,
    ) -> str | None:
        realized = self.daily_realized_pnl(session_date_et)
        if realized is None:
            return "平仓时间异常，暂停开仓"
        if realized <= DAILY_LOSS_LIMIT_USD:
            return "日内亏损达限"
        unrealized_loss = min(0.0, float(unrealized_pnl_usd or 0.0))
        if realized + unrealized_loss <= DAILY_LOSS_LIMIT_USD:
            return "日内亏损达限（含浮亏）"
        if self.main_entries(session_date_et) >= MAX_DAILY_MAIN:
            return "实验日开仓达限"
        exits = self.db.execute(
            """SELECT closed_at FROM positions WHERE ledger='MAIN' AND status='CLOSED'
               AND ticker=? AND right=? AND substr(exit_reason,1,4)='ICT_' AND closed_day_et(closed_at)=?""",
            (ticker, right, session_date_et))
        for exit_row in exits:
            if now_et is None or now_et < parse_ts_tz(exit_row[0]) + ICT_COOLDOWN:
                return "ICT 同向冷却"
        dup = self.db.execute(
            "SELECT 1 FROM positions WHERE session_date_et = ? AND ledger = 'MAIN' AND contract_symbol = ?",
            (session_date_et, contract_symbol),
        ).fetchone()
        if dup is not None:
            return "同合约今日已做过"
        open_main = self.open_positions("MAIN")
        if len(open_main) >= MAX_OPEN_MAIN:
            return "持仓已满"
        if any(r["ticker"] == ticker and r["right"] == right for r in open_main):
            return "同标的同方向已有仓"
        capital_limit = max(0.0, round(MAX_DEPLOYED_CAPITAL_MAIN_USD + min(0.0, realized) + unrealized_loss, 2))
        if round(self.deployed_capital_main() + float(proposed_cost_usd or 0.0), 2) > capital_limit:
            return "总资金占用达限"
        return None

    def check_f1_capacity(self, session_date_et: str, contract_symbol: str) -> str | None:
        open_f1 = self.db.execute(
            "SELECT COUNT(*) FROM positions WHERE status = 'OPEN' AND ledger = 'F1_SHADOW'"
        ).fetchone()[0]
        if int(open_f1) >= MAX_OPEN_F1_SHADOW:
            return "F1_SHADOW capacity limit reached"
        dup_f1 = self.db.execute(
            "SELECT 1 FROM positions WHERE ledger = 'F1_SHADOW' AND contract_symbol = ? "
            "AND (status = 'OPEN' OR session_date_et = ?)",
            (contract_symbol, session_date_et),
        ).fetchone()
        if dup_f1 is not None:
            return "duplicate F1_SHADOW contract"
        return None

    def can_accept_any_new_position(self, session_date_et: str) -> bool:
        realized = self.daily_realized_pnl(session_date_et)
        if realized is None or realized <= DAILY_LOSS_LIMIT_USD or self.main_entries(session_date_et) >= MAX_DAILY_MAIN:
            return False
        if len(self.open_positions("MAIN")) < MAX_OPEN_MAIN:
            return True
        open_f1 = self.db.execute(
            "SELECT COUNT(*) FROM positions WHERE status = 'OPEN' AND ledger = 'F1_SHADOW'"
        ).fetchone()[0]
        return int(open_f1) < MAX_OPEN_F1_SHADOW

    def open_position(
        self,
        *,
        ledger: str,
        alert: FlowAlert,
        gate: ExecutionGateResult,
        gex: Gex3DResult,
        quantity: int,
        now_et: datetime,
        reject_reason: str | None = None,
        unrealized_pnl_usd: float = 0.0,
    ) -> dict[str, Any]:
        if ledger not in ("MAIN", "F1_SHADOW"):
            raise FlowBookError(f"invalid ledger: {ledger}")
        if not gate.ok or gate.fill_ask_usd is None or gate.fill_ask_usd <= 0:
            raise FlowBookError("execution gate not satisfied")

        qty = 1 if ledger == "F1_SHADOW" else int(quantity)
        if qty <= 0:
            raise FlowBookError("quantity must be positive")

        et = now_et.astimezone(ET)
        session = et.date().isoformat()
        prefix = "FLOW" if ledger == "MAIN" else "F1"
        day_compact = session.replace("-", "")
        entry_fee = round(qty * OPTION_FEE_PER_CONTRACT_SIDE, 2)

        try:
            self.db.execute("BEGIN IMMEDIATE")
            if ledger == "MAIN":
                proposed_cost = round(float(gate.fill_ask_usd) * 100.0 * qty + entry_fee, 2)
                main_why = self.check_main_capacity(
                    session,
                    alert.ticker,
                    alert.right,
                    alert.contract_symbol,
                    proposed_cost_usd=proposed_cost,
                    now_et=et,
                    unrealized_pnl_usd=unrealized_pnl_usd,
                )
                if main_why is not None:
                    raise FlowBookError(main_why)
            elif ledger == "F1_SHADOW":
                open_f1 = self.db.execute(
                    "SELECT COUNT(*) FROM positions WHERE status = 'OPEN' AND ledger = 'F1_SHADOW'"
                ).fetchone()[0]
                if int(open_f1) >= MAX_OPEN_F1_SHADOW:
                    raise FlowBookError("F1_SHADOW capacity limit reached")
                dup_f1 = self.db.execute(
                    "SELECT 1 FROM positions WHERE ledger = 'F1_SHADOW' AND contract_symbol = ? "
                    "AND (status = 'OPEN' OR session_date_et = ?)",
                    (alert.contract_symbol, session),
                ).fetchone()
                if dup_f1 is not None:
                    raise FlowBookError("duplicate F1_SHADOW contract")

            seq = int(
                self.db.execute(
                    "SELECT COUNT(*) FROM positions WHERE ledger = ? AND session_date_et = ?",
                    (ledger, session),
                ).fetchone()[0]
            ) + 1
            pos_id = f"{prefix}-{day_compact}-{seq:03d}"
            while self.db.execute(
                "SELECT 1 FROM positions WHERE position_id = ?", (pos_id,)
            ).fetchone():
                seq += 1
                pos_id = f"{prefix}-{day_compact}-{seq:03d}"

            conv = classify_flow_conviction(alert)
            self.db.execute(
                """INSERT INTO positions (
                    position_id, ledger, status, session_date_et, aggregate_id,
                    ticker, contract_symbol, expiration, right, strike_usd, dte_at_open,
                    flow_side, flow_premium_usd, flow_avg_price_usd, quantity,
                    entry_ask_usd, entry_bid_usd, peak_bid_usd, stop_hits, trailing_armed,
                    gex_ok, gex_structure, gex_dom_sign, gex_dom_side, gex_path_density,
                    gex_score, gex_label, anchor_permission, anchor_room_pct,
                    f1_below_avg, f1_gap_pct, reject_reason, opened_at, open_quote_at, entry_fee_usd,
                    has_sweep, conviction_tier, vol_oi_ratio, strategy_version, session_entry_seq, ict_enabled
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    pos_id, ledger, "OPEN", session, alert.aggregate_id,
                    alert.ticker, alert.contract_symbol, alert.expiration, alert.right,
                    alert.strike_usd, alert.dte, alert.side, alert.premium_usd,
                    alert.avg_price_usd, qty, gate.fill_ask_usd, gate.bid_usd,
                    gate.fill_ask_usd, 0, 0,
                    int(gex.ok), gex.structure, gex.dom_sign, gex.dom_side,
                    gex.path_density_label, gex.score, gex.label, gex.anchor_permission,
                    gex.anchor_room_pct,
                    None if gate.f1_below_avg is None else int(gate.f1_below_avg),
                    gate.f1_gap_pct, reject_reason, et.isoformat(), gate.quoted_at, entry_fee,
                    int(alert.has_sweep), conv["conviction_tier"], conv["vol_oi_ratio"],
                    STRATEGY_VERSION, seq, int(ledger == "MAIN" and self.ict_enabled),
                ),
            )
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        row = self.db.execute(
            "SELECT * FROM positions WHERE position_id = ?", (pos_id,)
        ).fetchone()
        return dict(row)

    def update_mark(
        self,
        position_id: str,
        *,
        peak_bid_usd: float,
        stop_hits: int,
        trailing_armed: bool,
        last_mark_quote_at: str | None = None,
    ) -> None:
        if last_mark_quote_at is not None:
            self.db.execute(
                """UPDATE positions
                   SET peak_bid_usd = ?, stop_hits = ?, trailing_armed = ?, last_mark_quote_at = ?
                   WHERE position_id = ? AND status = 'OPEN'""",
                (round(peak_bid_usd, 4), int(stop_hits), int(trailing_armed), last_mark_quote_at, position_id),
            )
        else:
            self.db.execute(
                """UPDATE positions
                   SET peak_bid_usd = ?, stop_hits = ?, trailing_armed = ?
                   WHERE position_id = ? AND status = 'OPEN'""",
                (round(peak_bid_usd, 4), int(stop_hits), int(trailing_armed), position_id),
            )
        self.db.commit()

    def close_position(
        self,
        position_id: str,
        *,
        exit_bid_usd: float,
        exit_reason: str,
        now_et: datetime,
        close_quote_at: str | None = None,
    ) -> dict[str, Any]:
        et = now_et.astimezone(ET)
        try:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute(
                "SELECT * FROM positions WHERE position_id = ? AND status = 'OPEN'",
                (position_id,),
            ).fetchone()
            if row is None:
                raise FlowBookError(f"open position not found: {position_id}")
            qty = int(row["quantity"])
            entry_ask = float(row["entry_ask_usd"])
            entry_fee = float(row["entry_fee_usd"])
            exit_fee = round(qty * OPTION_FEE_PER_CONTRACT_SIDE, 2)
            gross_pnl = (float(exit_bid_usd) - entry_ask) * 100.0 * qty
            net_pnl = round(gross_pnl - entry_fee - exit_fee, 2)
            roi_pct = round(((float(exit_bid_usd) - entry_ask) / entry_ask) * 100.0, 2)

            self.db.execute(
                """UPDATE positions SET
                    status = 'CLOSED', closed_at = ?, close_quote_at = ?, exit_bid_usd = ?,
                    exit_reason = ?, exit_fee_usd = ?, net_pnl_usd = ?, roi_pct = ?
                   WHERE position_id = ?""",
                (
                    et.isoformat(), close_quote_at, round(float(exit_bid_usd), 4), exit_reason,
                    exit_fee, net_pnl, roi_pct, position_id,
                ),
            )
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        closed = self.db.execute(
            "SELECT * FROM positions WHERE position_id = ?", (position_id,)
        ).fetchone()
        return dict(closed)

    def expire_unquoted_f1_shadow(
        self,
        *,
        now_et: datetime,
        reason: str = "EOD_NO_QUOTE_CLEANUP",
    ) -> int:
        """Close remaining unquoted F1_SHADOW rows without fabricating fill prices."""
        et = now_et.astimezone(ET)
        with self.db:
            cur = self.db.execute(
                """UPDATE positions
                   SET status = 'EXPIRED_NO_QUOTE',
                       closed_at = ?,
                       exit_reason = ?
                   WHERE ledger = 'F1_SHADOW' AND status = 'OPEN'""",
                (et.isoformat(), reason),
            )
        return int(cur.rowcount)

    def _ledger_summary(self, ledger: str, session_date_et: str | None, version: str | None) -> dict[str, Any]:
        params: list[Any] = [ledger]
        where_version = ""
        if version:
            where_version = " AND COALESCE(strategy_version, ?) = ?"
            params.extend((LEGACY_STRATEGY_VERSION, version))
        where_session = ""
        if session_date_et:
            where_session = " AND session_date_et <= ?"
            params.append(session_date_et)

        open_count = int(
            self.db.execute(
                f"SELECT COUNT(*) FROM positions WHERE ledger = ? AND status = 'OPEN'{where_version}{where_session}",
                params,
            ).fetchone()[0]
        )
        closed_rows = self.db.execute(
            f"SELECT net_pnl_usd, roi_pct, entry_fee_usd, exit_fee_usd, f1_below_avg, conviction_tier "
            f"FROM positions WHERE ledger = ? AND status = 'CLOSED'{where_version}"
            + (" AND closed_day_et(closed_at) = ?" if session_date_et else "")
            + " ORDER BY julianday(closed_at), position_id",
            params,
        ).fetchall()

        closed_count = len(closed_rows)
        wins = sum(1 for r in closed_rows if float(r["net_pnl_usd"]) > 0)
        losses = sum(1 for r in closed_rows if float(r["net_pnl_usd"]) < 0)
        win_rate = round((wins / closed_count) * 100.0, 1) if closed_count else None
        net_pnl = round(sum(float(r["net_pnl_usd"]) for r in closed_rows), 2)
        fees = round(sum(float(r["entry_fee_usd"]) + float(r["exit_fee_usd"]) for r in closed_rows), 2)

        peak = 0.0
        eq = 0.0
        max_dd = 0.0
        by_conviction: dict[str, dict[str, Any]] = {}
        for r in closed_rows:
            eq += float(r["net_pnl_usd"])
            peak = max(peak, eq)
            max_dd = max(max_dd, peak - eq)
            ct = str(r["conviction_tier"] or "STANDARD")
            cb = by_conviction.setdefault(ct, {"n": 0, "wins": 0, "net_pnl_usd": 0.0})
            cb["n"] += 1
            if float(r["net_pnl_usd"]) > 0:
                cb["wins"] += 1
            cb["net_pnl_usd"] = round(cb["net_pnl_usd"] + float(r["net_pnl_usd"]), 2)

        f1_stats: dict[str, dict[str, Any]] = {}
        for label, flag in (("true", 1), ("false", 0)):
            subset = [r for r in closed_rows if r["f1_below_avg"] == flag and r["roi_pct"] is not None]
            if subset:
                f1_wins = sum(1 for r in subset if float(r["net_pnl_usd"]) > 0)
                f1_stats[label] = {
                    "n": len(subset),
                    "win_rate_pct": round((f1_wins / len(subset)) * 100.0, 1),
                    "mean_roi_pct": round(statistics.mean(float(r["roi_pct"]) for r in subset), 2),
                }
            else:
                f1_stats[label] = {"n": 0, "win_rate_pct": None, "mean_roi_pct": None}

        return {
            "open_count": open_count,
            "closed_count": closed_count,
            "wins": wins,
            "losses": losses,
            "win_rate_pct": win_rate,
            "net_pnl_usd": net_pnl,
            "total_fees_usd": fees,
            "max_drawdown_usd": round(max_dd, 2),
            "f1_below_avg_stats": f1_stats,
            "by_conviction_tier": by_conviction,
        }

    def summary(self, session_date_et: str | None = None, *, version: str | None = None) -> dict[str, Any]:
        return {
            "session_date_et": session_date_et,
            "strategy_version": version or "ALL",
            "main": self._ledger_summary("MAIN", session_date_et, version),
            "f1_shadow": self._ledger_summary("F1_SHADOW", session_date_et, version),
        }


def append_decision_log(record: dict[str, Any], path: Path = DEFAULT_DECISION_LOG) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(dict(record, decided_at=datetime.now(ET).isoformat()), ensure_ascii=False) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Flow x GEX shadow ledger summary")
    parser.add_argument("--summary", action="store_true", help="print JSON ledger summary")
    parser.add_argument("--cleanup-f1", action="store_true", help="expire lingering open F1_SHADOW rows without fabricating fills")
    parser.add_argument("--session", help="filter by ET session YYYY-MM-DD")
    parser.add_argument("--db", default=str(DEFAULT_DB), help="SQLite ledger path")
    args = parser.parse_args()

    book = FlowBook(Path(args.db))
    try:
        if args.cleanup_f1:
            cleaned = book.expire_unquoted_f1_shadow(now_et=datetime.now(ET))
            print(json.dumps({"expired_f1_shadow": cleaned, **book.summary(session_date_et=args.session)}, ensure_ascii=False, indent=2))
        elif args.summary or True:
            print(json.dumps(book.summary(session_date_et=args.session), ensure_ascii=False, indent=2))
    finally:
        book.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
