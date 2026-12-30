"""TD-031 Phase 4 persistent shadow ledger & monitor wired to `#qullamaggie-setup`.

Design invariants:
- Strictly read-only Alpaca Market Data (`data.alpaca.markets`); zero broker orders.
- Zero Nightwatch imports and zero Nightwatch quota usage.
- Single-writer `WriterLock` prevents `--once` / `--watch` concurrent duplicate opens.
- Exact `Fraction` accounting persisted via `journal.save_portfolio_step`.
- Delayed feed (`LABEL_ONLY_TTL_EXPIRED`) blocks new shadow entries while preserving
  existing position stop protection.
- Strategy cards stay in `#qullamaggie-setup`. Watch health uses the dedicated ops channel.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, replace
from datetime import date, datetime, time, timedelta, timezone
from fractions import Fraction as F
from hashlib import sha256
import json
from pathlib import Path
import plistlib
import signal
import sqlite3
import sys
import time as time_mod

from .alpaca_client import (
    DEFAULT_HEADROOM_PCT,
    AlpacaDataClient,
    configure_rotating_logger,
)
from .calendar import CALENDAR_SHA256, is_trading_day, session_for, trading_days_between
from .data import ET, LAG, STEP, Bar, Session
from .data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from .engine import Portfolio
from .execution import Costs
from .fees import SCENARIO_US_EQUITY_REG_2026
from .intraday_watchlist import IntradayWatch
from .journal import (
    WriterLock,
    initialize_portfolio,
    restore_latest_portfolio,
    save_portfolio_step,
)
from .moomoo_client import MoomooDataClient
from .notify import (
    EquitySwingNotifier,
    NotificationEvent,
    _default_webhook_resolver,
    event_from_daily_row,
    event_from_long_signal,
    event_from_portfolio_event,
)
from .ops import WatchOps
from .portfolio import Print
from .short_obs import VWAPBar
from .snapshot import Revision, Source, Split, Unverified, aware
from .strategy import (
    confirmation,
    ep_confirmation,
    lengths,
    merge_long_signals,
    qualified,
    rank_pool,
    regime,
)
from .universe import BENCHMARK_SYMBOL, ORIGINAL_L1_MEMBERS, UniverseMember, load_universe

DEFAULT_STATE_DIR = Path("state/equity_swing")
DEFAULT_RUN_ID = "td031-phase4-shadow-v1"
SCHEMA_SHORT_OBS = "equity-swing-short-obs-v1"
PREMARKET_CACHE_SCHEMA = "equity-swing-premarket-cache-v2"


def _enc_f(val: F | int) -> str:
    frac = F(val)
    return f"{frac.numerator}/{frac.denominator}"


def _dec_f(raw: str | int) -> F:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return F(raw)
    if isinstance(raw, str) and "/" in raw:
        n, d = raw.split("/", 1)
        return F(int(n), int(d))
    return F(raw)


def _enc_bar(b: Bar) -> list:
    return [_enc_f(b.o), _enc_f(b.h), _enc_f(b.l), _enc_f(b.c), int(b.v)]


def _dec_bar(row: list) -> Bar:
    return Bar(_dec_f(row[0]), _dec_f(row[1]), _dec_f(row[2]), _dec_f(row[3]), int(row[4]))


def _enc_source(src: Source) -> dict:
    return {
        "snapshot": src.snapshot,
        "security": src.security,
        "symbol": src.symbol,
        "frame": src.frame,
        "feed": src.feed,
        "session": src.session,
        "filtering": src.filtering,
        "basis": src.basis,
        "factors": src.factors,
    }


def _universe_fingerprint(universe: tuple[UniverseMember, ...]) -> str:
    rows = [[m.security_id, m.symbol, m.exchange, m.kind] for m in universe]
    return sha256(json.dumps(rows, separators=(",", ":")).encode("utf-8")).hexdigest()


def _config_digest(universe, feed_label):
    return _digest({
        "version": "td031-shadow-v2", "calendar": CALENDAR_SHA256, "feed": feed_label,
        "universe": _universe_fingerprint(universe),
    })


def _ledger_universe(state_dir, run_id, feed, universe, meta):
    """Only recognize the exact original built-in portfolio. Never update its digest."""
    path = state_dir / "portfolio.sqlite3"
    if run_id == DEFAULT_RUN_ID and meta["source"] == "builtin-l1-v1" and path.is_file():
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='portfolio_checkpoint'").fetchone():
                return universe, meta
            if not db.execute("SELECT 1 FROM portfolio_checkpoint WHERE run_id=? LIMIT 1", (run_id,)).fetchone():
                return universe, meta
            raw = restore_latest_portfolio(db, run_id)
        original = tuple(m for m in universe if (m.symbol, m.exchange) in ORIGINAL_L1_MEMBERS)
        if raw and raw["config_digest"] == _config_digest(original, feed.upper()):
            return original, dict(meta, source="builtin-l1-original", observed=len(original), classified=len(original))
    return universe, meta


def _digest(data: dict) -> str:
    return sha256(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def benchmark_closes(client, dates, closes):
    """Pin the QQQ seed to the first complete 159-day window for this feed/store."""
    recent = dates[-159:]
    if len(recent) < 159 or any(day not in closes for day in recent):
        return ()
    store = client.snapshot_store
    if store is None:  # single-snapshot offline fixtures
        return tuple(closes[d] for d in recent)
    name = f"benchmark/{CALENDAR_SHA256}-{client.feed_label}.json"
    with WriterLock(store.root / (name + ".lock")):
        history = {}
        if (store.root / name).exists():
            saved = store.read_json(name)
            if saved["digest"] != _digest(saved["closes"]):
                raise Unverified("DAMAGED_BENCHMARK")
            history = {date.fromisoformat(k): _dec_f(v) for k, v in saved["closes"].items()}
        start = min(history) if history else recent[0]
        if dates[-1] < start:
            return ()
        window = [s.start.date() for s in trading_days_between(start, dates[-1])]
        if len(window) < 159:
            return ()
        for day in window:
            if day in closes:
                if day in history and history[day] != closes[day]:
                    return ()  # conflicting revision
                history[day] = closes[day]
            elif day >= dates[0] or day not in history:
                return ()
        encoded = {d.isoformat(): _enc_f(c) for d, c in history.items()}
        store.write_json(name, {"closes": encoded, "digest": _digest(encoded)})
        return tuple(history[d] for d in window)


def _enc_premarket_cache(premarket: dict, universe_fp: str) -> dict:
    data = {
        "calendar": CALENDAR_SHA256,
        "schema": PREMARKET_CACHE_SCHEMA,
        "universe_fingerprint": universe_fp,
        "snapshot_id": premarket["snapshot_id"],
        "day": premarket["day"],
        "feed": premarket["feed"],
        "regime": premarket["regime"],
        "population": premarket["population"],
        "ranks": {k: list(v) for k, v in premarket["ranks"].items()},
        "bo_candidates": list(premarket["bo_candidates"]),
        "ep_pool": list(premarket["ep_pool"]),
        "lengths_by_sec": {k: list(v) for k, v in premarket["lengths_by_sec"].items()},
        "days_by_sec": {k: [_enc_bar(b) for b in v] for k, v in premarket["days_by_sec"].items()},
        "reg_days_by_sec": {k: [_enc_bar(b) for b in v] for k, v in premarket["reg_days_by_sec"].items()},
        "adr_by_sec": {k: _enc_f(v) for k, v in premarket["adr_by_sec"].items()},
        "profiles_by_sec": {k: [list(day_p) for day_p in v] for k, v in premarket["profiles_by_sec"].items()},
        "prior_closes_by_sec": {k: [_enc_f(c) for c in v] for k, v in premarket["prior_closes_by_sec"].items()},
        "sources": {k: _enc_source(v) for k, v in premarket["sources"].items()},
        "funnel": dict(premarket["funnel"]),
    }
    return {**data, "digest": _digest(data)}


def _dec_premarket_cache(raw: dict) -> dict:
    return {
        "snapshot_id": raw["snapshot_id"],
        "day": raw["day"],
        "feed": raw["feed"],
        "regime": raw["regime"],
        "population": int(raw["population"]),
        "ranks": {k: tuple(v) for k, v in raw["ranks"].items()},
        "bo_candidates": tuple(raw["bo_candidates"]),
        "ep_pool": tuple(raw["ep_pool"]),
        "lengths_by_sec": {k: tuple(v) for k, v in raw["lengths_by_sec"].items()},
        "days_by_sec": {k: tuple(_dec_bar(b) for b in v) for k, v in raw["days_by_sec"].items()},
        "reg_days_by_sec": {k: tuple(_dec_bar(b) for b in v) for k, v in raw["reg_days_by_sec"].items()},
        "adr_by_sec": {k: _dec_f(v) for k, v in raw["adr_by_sec"].items()},
        "profiles_by_sec": {k: tuple(tuple(int(x) for x in day_p) for day_p in v) for k, v in raw["profiles_by_sec"].items()},
        "prior_closes_by_sec": {k: tuple(_dec_f(c) for c in v) for k, v in raw["prior_closes_by_sec"].items()},
        "sources": {k: Source(**v) for k, v in raw["sources"].items()},
        "funnel": dict(raw["funnel"]),
        "cache_hit": True,
    }


def seconds_until_next_bar_check(session: Session, now: datetime) -> float:
    """Compute sleep seconds aligned to the next completed 5Min bar (+ LAG + 1s buffer)."""
    now_et = aware(now).astimezone(ET)
    first_check = session.start + STEP + LAG + timedelta(seconds=1)
    close_check = session.close + LAG + timedelta(seconds=1)
    if now_et < first_check:
        target = first_check
    elif now_et >= close_check:
        return 1.0
    else:
        elapsed = now_et - (session.start + LAG + timedelta(seconds=1))
        next_idx = int(elapsed // STEP) + 1
        target = session.start + next_idx * STEP + LAG + timedelta(seconds=1)
        if target > close_check:
            target = close_check
    return max(1.0, min(300.0, (target - now_et).total_seconds()))


def render_launchd_plist(
    *,
    workdir: Path,
    feed: str = "iex",
    state_dir: Path = DEFAULT_STATE_DIR,
    with_send: bool = False,
    account_budget_db: Path | None = None,
) -> str:
    """Render a read-only macOS LaunchAgent plist preview (never installs or loads it)."""
    work = Path(workdir).resolve()
    st = Path(state_dir)
    if not st.is_absolute():
        st = work / st
    logs_dir = st / "logs"
    prog = [
        sys.executable,
        "-B",
        "-m",
        "equity_swing.live_monitor",
        "--watch",
        "--feed",
        feed,
        "--state-dir",
        str(st),
        "--discord",
    ]
    if account_budget_db is not None:
        prog.extend(("--account-budget-db", str(account_budget_db.resolve())))
    if with_send:
        prog.append("--send")
    # 06:25 local PT == 09:25 ET (Mon-Fri).
    intervals = [{"Weekday": wd, "Hour": 6, "Minute": 25} for wd in (1, 2, 3, 4, 5)]
    spec = {
        "Label": "com.yifanchen.equity-swing-monitor",
        "WorkingDirectory": str(work),
        "ProgramArguments": prog,
        "StartCalendarInterval": intervals,
        "StandardOutPath": str(logs_dir / "launchd.stdout.log"),
        "StandardErrorPath": str(logs_dir / "launchd.stderr.log"),
        "RunAtLoad": False,
        "ProcessType": "Background",
    }
    return plistlib.dumps(spec, sort_keys=True).decode("utf-8")


def _row_to_bar(row: dict) -> Bar:
    return Bar(F(row["o"]), F(row["h"]), F(row["l"]), F(row["c"]), int(row["v"]))


def _row_to_vwap_bar(row: dict) -> VWAPBar:
    vw = F(row["vw"]) if row.get("vw") is not None else None
    return VWAPBar(F(row["o"]), F(row["h"]), F(row["l"]), F(row["c"]), int(row["v"]), vw)


def _source_for(snapshot_id: str, member: UniverseMember, feed_label: str) -> Source:
    return Source(
        snapshot=snapshot_id,
        security=member.security_id,
        symbol=member.symbol,
        frame="5Min",
        feed=feed_label,
        session="RTH",
        filtering="moomoo-raw-end-v1" if feed_label == "MOOMOO" else "alpaca-raw-v1",
        basis="RAW",
        factors="raw-unadjusted-v1",
    )


def _contiguous_prefix(bars_by_ts: dict[datetime, dict], start: datetime, end_inclusive: datetime) -> list[dict]:
    out: list[dict] = []
    cur = start
    while cur <= end_inclusive:
        row = bars_by_ts.get(cur)
        if row is None:
            return []
        out.append(row)
        cur += STEP
    return out


class EquitySwingMonitor:
    """Persistent single-writer Phase 4 shadow monitor for Qullamaggie setups."""

    def __init__(
        self,
        *,
        state_dir: Path | str = DEFAULT_STATE_DIR,
        run_id: str = DEFAULT_RUN_ID,
        feed: str = "iex",
        client: AlpacaDataClient | MoomooDataClient | None = None,
        universe: tuple[UniverseMember, ...] = (),
        universe_meta: dict | None = None,
        notifier: EquitySwingNotifier | None = None,
        costs: Costs = Costs(bps=5),
        fee_schedule=SCENARIO_US_EQUITY_REG_2026,
        with_short_obs: bool = False,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.run_id = run_id
        self.feed = str(feed).strip().lower()
        self.feed_label = self.feed.upper()
        if isinstance(client, MoomooDataClient) and self.feed_label != client.feed_label:
            raise Unverified("MOOMOO_FEED_MISMATCH")
        self.client = client
        self.universe = tuple(universe)
        self.universe_meta = dict(universe_meta or {})
        self.costs = costs
        self.fee_schedule = fee_schedule
        self.with_short_obs = bool(with_short_obs)
        self.now_fn = now_fn

        self.portfolio_db = self.state_dir / "portfolio.sqlite3"
        self.lock_path = self.state_dir / "portfolio.lock"
        self.short_obs_db = self.state_dir / "short_obs.sqlite3"
        self.discord_db = self.state_dir / "discord.sqlite3"
        self.budget_db = self.state_dir / "alpaca_budget.sqlite3"
        self.snapshots_dir = self.state_dir / "snapshots"
        self.log_path = self.state_dir / "logs" / "equity_swing.log"

        self._notifier = notifier
        self.config_digest = _config_digest(self.universe, self.feed_label)
        self._member_by_sec = {m.security_id: m for m in self.universe}
        self._sym_by_sec = {m.security_id: m.symbol for m in self.universe}

    @property
    def notifier(self):
        if self._notifier is None:
            self._notifier = EquitySwingNotifier(self.discord_db, send_enabled=False)
        return self._notifier

    def _session_evidence(self, session: Session, now: datetime) -> tuple[set[str], set[str], tuple[Split, ...]]:
        """Operator attestations only. Never infer splits or normal opens from OHLCV."""
        day = session.start.date()
        path = self.state_dir / "evidence" / f"{day}-{self.feed}.json"
        if not path.is_file():
            return set(), set(), ()
        data = json.loads(path.read_text(encoding="utf-8"))
        if (data["day"] != day.isoformat() or data["feed"] != self.feed_label
                or date.fromisoformat(data["from"]) > day - timedelta(days=275)
                or not session.start - timedelta(days=1) <= aware(datetime.fromisoformat(data["known_at"])) <= now
                or not isinstance(data["unchanged"], list)
                or any(not isinstance(sec, str) for sec in data["unchanged"])
                or not isinstance(data["normal_open_at"], dict)):
            raise Unverified("INVALID_SESSION_EVIDENCE")
        normal = {sec for sec, stamp in data["normal_open_at"].items()
                  if aware(datetime.fromisoformat(stamp)) == session.start <= now}
        unchanged = set(data["unchanged"])
        actions = {}
        for row in data.get("splits", []):
            if not isinstance(row["ratio"], str):
                raise Unverified("INEXACT_SPLIT_RATIO")
            action = Split(row["security"], row["action_id"], date.fromisoformat(row["effective"]),
                           aware(datetime.fromisoformat(row["known"])), F(row["ratio"]), row["version"])
            if (not action.action_id or action.security in unchanged or action.security not in self._member_by_sec
                    or action.version != "raw-unadjusted-v1" or action.ratio <= 0
                    or not is_trading_day(action.effective) or action.effective > day
                    or action.known > session_for(action.effective).start
                    or action.known > datetime.fromisoformat(data["known_at"])
                    or action.action_id in actions):
                raise Unverified("INVALID_SPLIT_EVIDENCE")
            actions[action.action_id] = action
        return unchanged, normal, tuple(actions.values())

    @staticmethod
    def _exit_closes(day, sec, history, actions):
        # RAW prior closes are not comparable across a split until rebased.
        prior = history[-19:]
        if not actions or not prior:
            return prior
        sessions = trading_days_between(day - timedelta(days=60), day - timedelta(days=1))[-len(prior):]
        result = []
        for session, close in zip(sessions, prior, strict=True):
            for action in actions:
                if action.security == sec and session.start.date() < action.effective:
                    close /= action.ratio
            result.append(close)
        return tuple(result)

    def _connect_portfolio(self) -> sqlite3.Connection:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.portfolio_db, timeout=5.0, isolation_level=None)
        initialize_portfolio(conn)
        return conn

    def _load_or_init_portfolio(self, conn: sqlite3.Connection) -> Portfolio:
        raw = restore_latest_portfolio(conn, self.run_id)
        if raw is not None:
            port = Portfolio.from_dict(raw)
            if (port.config_digest != self.config_digest or port.feed != self.feed_label or port.costs != self.costs
                    or port.fee_schedule != self.fee_schedule):
                raise Unverified("RUN_CONFIG_MISMATCH")
            return port
        return Portfolio(
            run_id=self.run_id,
            costs=self.costs,
            fee_schedule=self.fee_schedule,
            feed=self.feed_label,
            config_digest=self.config_digest,
        )

    def _delivery_mode(self):
        if not self.notifier.send_enabled:
            return "disabled"
        return "live" if self.notifier.live_http else "dry"

    def _save_portfolio(self, conn, port, step_kind, messages=()) -> bool:
        mode = self._delivery_mode()
        outbox = [(mode, msg.dedup_key, asdict(msg), expiry.isoformat() if expiry else None)
                  for msg, expiry in messages]
        return save_portfolio_step(conn, port.run_id, port.step_seq, step_kind, port.to_dict(), outbox=outbox)

    def _drain_outbox(self, now: datetime) -> list[dict]:
        """Send only the current mode's messages, outside the portfolio writer lock."""
        mode = self._delivery_mode()
        results = []
        with closing(sqlite3.connect(self.portfolio_db, isolation_level=None)) as conn:
            rows = conn.execute(
                "SELECT event_key,payload,expires FROM portfolio_outbox WHERE run_id=? AND mode=? ORDER BY rowid",
                (self.run_id, mode),
            ).fetchall()
            for key, body, expiry in rows:
                current = max(now, aware(self.now_fn())) if self.now_fn else now
                event = NotificationEvent(**json.loads(body))
                if event.run_id != self.run_id or event.dedup_key != key:
                    raise ValueError("invalid notification identity")
                if expiry and current >= datetime.fromisoformat(expiry):
                    result = {"status": "EXPIRED", "dedup_key": key, "sent": False}
                else:
                    result = self.notifier.dispatch(event)
                results.append(result)
                if result.get("previous_status", result["status"]) in ("RATE_LIMITED", "MISSING_WEBHOOK", "INVALID_WEBHOOK_URL"):
                    continue
                conn.execute("DELETE FROM portfolio_outbox WHERE run_id=? AND mode=? AND event_key=?",
                             (self.run_id, mode, key))
        return results

    def _queue_new_events(
        self,
        port: Portfolio,
        start_idx: int,
        messages: list,
    ) -> None:
        for ev in port.events[start_idx:]:
            sec = ev.get("security", "")
            pos = port.positions.get(sec)
            setup = pos.setup if pos is not None else None
            msg = event_from_portfolio_event(
                self.run_id,
                port.ledger,
                ev,
                symbol=self._sym_by_sec.get(sec),
                setup=setup,
            )
            if msg is not None:
                messages.append((msg, None))

    def _missing_mark_fault(self, day: date, missing_secs: list[str], bar_start: datetime) -> NotificationEvent:
        syms = ",".join(self._sym_by_sec.get(s, s) for s in sorted(missing_secs))
        ev = NotificationEvent(
            run_id=self.run_id,
            ledger="qstock_long",
            event_id=f"missing-bar:{day.isoformat()}:{bar_start.isoformat()}:{syms}",
            event_type="fault",
            channel="equity_swing",
            summary=f"持仓标的 {syms} 缺少 {bar_start.isoformat()} 已完成 5Min K 线，账本已锁定并保留资金，需人工核查。",
            title=f"⚠️ 持仓缺柱锁账｜{syms}",
            fields=(
                ("交易日", day.isoformat(), True),
                ("缺失柱起点", bar_start.isoformat(), True),
                ("标的", syms, True),
            ),
            footer="故障告警｜需人工核查",
        )
        return ev

    def prepare_premarket(self, session: Session, *, now: datetime, use_cache: bool = True) -> dict:
        if self.client is None:
            raise Unverified("ALPACA_CLIENT_REQUIRED")
        aware(now)
        today = session.start.date()
        universe_fp = _universe_fingerprint(self.universe)
        cache_rel = f"premarket/cache-{today.isoformat()}-{self.feed}.json"
        if use_cache and self.client.snapshot_store is not None:
            cache_path = self.client.snapshot_store.root / cache_rel
            if cache_path.is_file():
                try:
                    cached = self.client.snapshot_store.read_json(cache_rel)
                    if (
                        cached.pop("digest", None) == _digest(cached)
                        and cached.get("calendar") == CALENDAR_SHA256
                        and cached.get("schema") == PREMARKET_CACHE_SCHEMA
                        and cached.get("day") == today.isoformat()
                        and cached.get("feed") == self.feed_label
                        and cached.get("universe_fingerprint") == universe_fp
                    ):
                        return _dec_premarket_cache(cached)
                except (OSError, ValueError, KeyError, TypeError):
                    pass

        lookback_start = today - timedelta(days=275)
        prev_day = today - timedelta(days=1)
        prior_sessions = trading_days_between(lookback_start, prev_day)
        if not prior_sessions:
            raise Unverified("EMPTY_PRIOR_CALENDAR")
        prior_dates = [s.start.date() for s in prior_sessions]
        regular_sessions = [s for s in prior_sessions if not s.half][-20:]

        all_syms = [BENCHMARK_SYMBOL] + [m.symbol for m in self.universe]
        daily_start = datetime.combine(prior_dates[0], time(0, 0), tzinfo=ET)
        daily_end = prior_sessions[-1].close
        daily_raw = self.client.fetch_bars(
            all_syms,
            timeframe="1Day",
            start=daily_start,
            end=daily_end,
            expected_feed=self.feed_label,
        )

        # Strictly prior dates only — never leak current session T into pre-market indicators.
        qqq_by_day = {
            r["t"].astimezone(ET).date(): r
            for r in daily_raw.get(BENCHMARK_SYMBOL, [])
            if r["t"].astimezone(ET).date() < today
        }
        qqq_closes = benchmark_closes(self.client, prior_dates, {d: F(r["c"]) for d, r in qqq_by_day.items()})
        regime_name = regime(qqq_closes)

        days_by_sec: dict[str, tuple[Bar, ...]] = {}
        reg_days_by_sec: dict[str, tuple[Bar, ...]] = {}
        adr_by_sec: dict[str, F] = {}
        prior_closes_by_sec: dict[str, tuple[F, ...]] = {}
        history_complete = 0
        liquidity_eligible = 0
        qualified_pool: dict[str, tuple[Bar, ...]] = {}
        reg_dates = [s.start.date() for s in regular_sessions]

        for member in self.universe:
            by_day = {
                r["t"].astimezone(ET).date(): r
                for r in daily_raw.get(member.symbol, [])
                if r["t"].astimezone(ET).date() < today
            }
            if all(d in by_day for d in prior_dates[-19:]):
                prior_closes_by_sec[member.security_id] = tuple(F(by_day[d]["c"]) for d in prior_dates[-19:])
            ordered = tuple(_row_to_bar(by_day[d]) for d in prior_dates[-150:] if d in by_day)
            if len(ordered) < 150 or len(reg_dates) != 20 or not all(d in by_day for d in reg_dates):
                continue
            history_complete += 1
            reg_bars = tuple(_row_to_bar(by_day[d]) for d in reg_dates)
            adr = qualified(ordered, regular=reg_bars)
            if adr is None:
                continue
            liquidity_eligible += 1
            sec = member.security_id
            days_by_sec[sec] = ordered
            reg_days_by_sec[sec] = reg_bars
            adr_by_sec[sec] = adr
            prior_closes_by_sec[sec] = tuple(b.c for b in ordered)
            qualified_pool[sec] = ordered

        # Build exact 78-slot volume profiles for the 20 regular sessions `W` (BO pace).
        profiles_by_sec: dict[str, tuple[tuple[int, ...], ...]] = {}
        if qualified_pool and len(regular_sessions) == 20:
            qual_syms = [self._member_by_sec[sec].symbol for sec in sorted(qualified_pool)]
            w_start = regular_sessions[0].start
            w_end = regular_sessions[-1].close
            hist_5m = self.client.fetch_bars(
                qual_syms,
                timeframe="5Min",
                start=w_start,
                end=w_end,
                expected_feed=self.feed_label,
            )
            for sec in sorted(qualified_pool):
                sym = self._member_by_sec[sec].symbol
                by_ts = {r["t"].astimezone(ET): r for r in hist_5m.get(sym, [])}
                day_profiles: list[tuple[int, ...]] = []
                complete = True
                for rs in regular_sessions:
                    slot_vols = []
                    for idx in range(78):
                        row = by_ts.get(rs.start + idx * STEP)
                        if row is None:
                            complete = False
                            break
                        slot_vols.append(int(row["v"]))
                    if not complete:
                        break
                    day_profiles.append(tuple(slot_vols))
                if complete and len(day_profiles) == 20:
                    profiles_by_sec[sec] = tuple(day_profiles)

        ranks = rank_pool(qualified_pool) if qualified_pool else {}
        lengths_by_sec: dict[str, tuple[int, ...]] = {}
        bo_candidates: list[str] = []
        for sec in sorted(ranks):
            if sec not in profiles_by_sec:
                continue
            cands = lengths(days_by_sec[sec], adr_by_sec[sec], regular=reg_days_by_sec[sec])
            if cands:
                lengths_by_sec[sec] = cands
                bo_candidates.append(sec)

        snapshot_id = f"{self.feed_label}-{today.isoformat()}"
        sources = {
            m.security_id: _source_for(snapshot_id, m, self.feed_label)
            for m in self.universe
        }
        funnel = {
            "observed": self.universe_meta.get("observed", len(self.universe)),
            "classified": len(self.universe),
            "history_complete": history_complete,
            "liquidity_eligible": liquidity_eligible,
            "vol_gate_computable": len(profiles_by_sec),
            "bo_candidates": len(bo_candidates),
            "ep_pool": len(qualified_pool),
        }
        premarket = {
            "snapshot_id": snapshot_id,
            "day": today.isoformat(),
            "feed": self.feed_label,
            "regime": regime_name,
            "population": len(qualified_pool),
            "ranks": ranks,
            "bo_candidates": tuple(bo_candidates),
            "ep_pool": tuple(sorted(qualified_pool)),
            "lengths_by_sec": lengths_by_sec,
            "days_by_sec": days_by_sec,
            "reg_days_by_sec": reg_days_by_sec,
            "adr_by_sec": adr_by_sec,
            "profiles_by_sec": profiles_by_sec,
            "prior_closes_by_sec": prior_closes_by_sec,
            "sources": sources,
            "funnel": funnel,
            "cache_hit": False,
        }
        if self.client.snapshot_store is not None:
            self.client.snapshot_store.write_json(
                f"premarket/{today.isoformat()}-{self.feed}.json",
                {
                    "snapshot_id": snapshot_id,
                    "day": today.isoformat(),
                    "feed": self.feed_label,
                    "regime": regime_name,
                    "population": len(qualified_pool),
                    "bo_candidates": list(bo_candidates),
                    "ep_pool_count": len(qualified_pool),
                    "funnel": funnel,
                    "universe_meta": self.universe_meta,
                },
            )
            self.client.snapshot_store.write_json(
                cache_rel,
                _enc_premarket_cache(premarket, universe_fp),
            )
        return premarket

    def _record_failure(self, conn, session: Session, exc: Exception) -> None:
        # Never include transport exceptions, credentials or raw payloads in alerts.
        print(f"URGENT equity_swing {session.start.date()} {type(exc).__name__}: verify ledger and held positions", file=sys.stderr)
        raw = restore_latest_portfolio(conn, self.run_id)
        if raw is None:
            return
        port = Portfolio.from_dict(raw)
        if not (port.positions or port.reservations):
            return
        if not port.unknown_mark_lock or port.reservations:
            port.unknown_mark_lock = True
            port.reservations.clear()
            port.step_seq += 1
            alert = NotificationEvent(
                self.run_id, port.ledger, f"data-fault:{session.start.date()}:{port.step_seq}",
                "fault", "equity_swing", "数据或股本证据异常。已锁账并撤销待开，请立即核对持仓与资金。",
                title="持仓数据故障",
            )
            self._save_portfolio(conn, port, "DATA_FAULT", [(alert, None)])

    def run_cycle(self, session: Session, premarket: dict, *, now: datetime) -> dict:
        if self.feed == "moomoo" or isinstance(self.client, MoomooDataClient):
            raise Unverified("MOOMOO_DIAGNOSTICS_ONLY")
        if self.client is None:
            raise Unverified("ALPACA_CLIENT_REQUIRED")
        aware(now)
        try:
            with WriterLock(self.lock_path):
                with closing(self._connect_portfolio()) as conn:
                    try:
                        result = self._run_cycle_locked(conn, session, premarket, now=now)
                    except Exception as exc:
                        self._record_failure(conn, session, exc)
                        raise
        except BlockingIOError:
            return {
                "status": "WRITER_LOCK_HELD",
                "skipped": True,
                "nightwatch_quota_used": 0,
                "broker_orders_placed": 0,
            }

        except Exception:
            if self.portfolio_db.exists():
                self._drain_outbox(now)
            raise
        result["notifications"] = self._drain_outbox(now)
        return result

    def _run_cycle_locked(
        self,
        conn: sqlite3.Connection,
        session: Session,
        premarket: dict,
        *,
        now: datetime,
    ) -> dict:
        port = self._load_or_init_portfolio(conn)
        day = session.start.date()
        signals_emitted: list[str] = []

        snapshot = f"{self.feed_label}-{day.isoformat()}"
        if (premarket["day"] != day.isoformat() or premarket["feed"] != self.feed_label
                or premarket["snapshot_id"] != snapshot or self.client.feed_label != self.feed_label):
            raise Unverified("SESSION_SOURCE_MISMATCH")
        sources: dict[str, Source] = premarket["sources"]
        if now < session.start:
            return {"status": "WAITING_FOR_OPEN", "day": day.isoformat(), "positions": sorted(port.positions),
                    "reservations": sorted(port.reservations), "entry_locked": port.is_entry_locked(),
                    "nightwatch_quota_used": 0, "broker_orders_placed": 0}
        verified, normal, actions = self._session_evidence(session, now)
        split_ids = {a.security for a in actions}
        by_id = {a.action_id: a for a in actions}
        for aid, existing in port.applied_actions.items():
            if (existing["security"] in port.positions
                    and date.fromisoformat(existing["effective"]) >= day - timedelta(days=275)):
                record = by_id.get(aid)
                if (record is None or record.security != existing["security"]
                        or record.effective.isoformat() != existing["effective"]
                        or record.known != datetime.fromisoformat(existing["known"])
                        or record.ratio != F(existing["ratio"]) or record.version != existing["version"]):
                    raise Unverified("CHANGED_SPLIT_CHAIN")
        for action in actions:
            pos = port.positions.get(action.security)
            if (pos and action.effective > pos.opened_day and action.action_id not in port.applied_actions
                    and (action.effective != day or port.current_day == day)):
                raise Unverified("LATE_SPLIT_EVIDENCE")
        for sec, src in sources.items():
            if sec not in self._member_by_sec or src != _source_for(snapshot, self._member_by_sec[sec], self.feed_label):
                raise Unverified("BAD_SOURCE")
        for sec, pos in port.positions.items():
            if (sec not in verified | split_ids or replace(pos.source, snapshot=snapshot) != sources.get(sec)
                    or (port.current_day == day and pos.source != sources[sec])):
                raise Unverified("HELD_BASIS_UNVERIFIED")
        if port.current_day != day:
            port.start_session(session, actions)
            for sec, pos in port.positions.items():
                pos.source = sources[sec]
            self._save_portfolio(conn, port, "START_SESSION")
        for sec, res in port.reservations.items():
            if sec not in verified or sources.get(sec) != res.source or (res.intent.setup == "EP" and sec not in normal):
                raise Unverified("RESERVATION_EVIDENCE_CHANGED")
        allow_entry = self.feed == "iex" and premarket["regime"] in ("RISK_ON", "RISK_OFF")
        # An unverified peer can change the rank of every other name.
        rank_verified = set(premarket["ep_pool"]).issubset(verified)
        bo_cands = premarket["bo_candidates"] if allow_entry and rank_verified and premarket["regime"] == "RISK_ON" else ()
        ep_pool = sorted(normal.intersection(verified, premarket["ep_pool"])) if allow_entry else ()
        active_secs = sorted(set(port.positions) | set(port.reservations) | set(bo_cands) | set(ep_pool))
        active_syms = [self._sym_by_sec[s] for s in active_secs if s in self._sym_by_sec]

        bars_by_sym, ttl_by_sym = self.client.fetch_intraday_5min(
            active_syms, session, as_of=now
        )
        bars_by_sec_ts: dict[str, dict[datetime, dict]] = {}
        for sec in active_secs:
            sym = self._sym_by_sec.get(sec)
            if sym is None:
                continue
            bars_by_sec_ts[sec] = {
                r["t"].astimezone(ET): r for r in bars_by_sym.get(sym, [])
            }

        # First-seen bars are immutable within a run. A revised opening volume
        # cannot retroactively qualify an earlier signal.
        received = max(now, aware(self.now_fn())) if self.now_fn else now
        conn.execute("""CREATE TABLE IF NOT EXISTS observed_bars (
            run_id TEXT, security TEXT, slot TEXT, received TEXT, digest TEXT,
            PRIMARY KEY(run_id, security, slot))""")
        conn.execute("BEGIN IMMEDIATE")
        try:
            for sec, tape in bars_by_sec_ts.items():
                for ts, row in tape.items():
                    key = (self.run_id, sec, ts.isoformat())
                    digest = _digest({"bar": _enc_bar(_row_to_bar(row)), "vw": str(row.get("vw"))})
                    cur = conn.execute("INSERT OR IGNORE INTO observed_bars VALUES (?,?,?,?,?)",
                                       (*key, received.isoformat(), digest))
                    if cur.rowcount == 0:
                        prior, = conn.execute("SELECT digest FROM observed_bars WHERE run_id=? AND security=? AND slot=?",
                                              key).fetchone()
                        if digest != prior:
                            raise Unverified("INTRADAY_BAR_REVISION")

            conn.commit()
        except BaseException:
            conn.rollback()
            raise

        # Walk the session grid, including timestamps absent from every response.
        # Each open and its protective bar commit together, even with no buy queue.
        expected_last_start = None
        bs = session.start
        while bs + STEP <= session.close and bs + STEP + LAG <= now:
            expected_last_start = bs
            slot = bs
            bs += STEP
            if port.last_market_at is not None and bs <= port.last_market_at:
                continue
            due = {sec for sec, r in port.reservations.items() if r.intent.slot == slot}
            if not port.positions and not due:
                continue
            prev_n = len(port.events)
            missing = sorted(sec for sec in port.positions if slot not in bars_by_sec_ts.get(sec, {}))
            if missing:
                port.unknown_mark_lock = True
                port.reservations.clear()
                due.clear()
            trim = any(p.pending_cap_trim and (not p.cap_trim_earliest_slot or p.cap_trim_earliest_slot <= slot)
                       for p in port.positions.values())
            if slot == session.start or due or trim:
                prints = {
                    sec: Print(sources[sec], slot, F(bars_by_sec_ts[sec][slot]["o"]))
                    for sec in set(port.positions) | due if slot in bars_by_sec_ts.get(sec, {})
                }
                port.execute_slot(session, slot, prints)
            tapes = {
                sec: (Revision(sources[sec], slot, bs + LAG, _row_to_bar(bars_by_sec_ts[sec][slot])),)
                for sec in port.positions if slot in bars_by_sec_ts.get(sec, {})
            }
            port.settle_bar(session, slot, tapes, bs + LAG)
            messages = []
            if missing:
                print(f"URGENT missing held bar {slot.isoformat()}", file=sys.stderr)
                messages.append((self._missing_mark_fault(day, missing, slot), None))
            self._queue_new_events(port, prev_n, messages)
            self._save_portfolio(conn, port, "SETTLE_BAR", messages)

        # 3. Signal generation on latest completed bar (strictly blocked on TTL expiry or lock).
        if expected_last_start is not None and not port.is_entry_locked():
            decision_at = expected_last_start + STEP + LAG
            bo_signals: dict = {}
            ep_signals: dict = {}

            for sec in bo_cands:
                sym = self._sym_by_sec[sec]
                if ttl_by_sym.get(sym) != "ELIGIBLE":
                    continue
                seq = _contiguous_prefix(bars_by_sec_ts.get(sec, {}), session.start, expected_last_start)
                if len(seq) < 2:
                    continue
                visible = tuple(_row_to_bar(r) for r in seq)
                sig = confirmation(
                    session,
                    premarket["days_by_sec"][sec],
                    premarket["profiles_by_sec"][sec],
                    visible,
                    premarket["adr_by_sec"][sec],
                    premarket["lengths_by_sec"][sec],
                )
                if sig is not None and sig.decision == decision_at:
                    bo_signals[sec] = sig

            for sec in ep_pool:
                sym = self._sym_by_sec[sec]
                if ttl_by_sym.get(sym) != "ELIGIBLE":
                    continue
                seq = _contiguous_prefix(bars_by_sec_ts.get(sec, {}), session.start, expected_last_start)
                if len(seq) < 4:
                    continue
                visible = tuple(_row_to_vwap_bar(r) for r in seq)
                sig = ep_confirmation(
                    session,
                    premarket["days_by_sec"][sec],
                    premarket["reg_days_by_sec"][sec],
                    visible,
                    premarket["adr_by_sec"][sec],
                    premarket["regime"],
                    normal_open_verified=sec in normal,
                )
                if sig is not None and sig.decision == decision_at:
                    ep_signals[sec] = sig

            merged = merge_long_signals(bo_signals, ep_signals)
            actual = max(received, aware(self.now_fn())) if self.now_fn else received
            merged = {
                sec: replace(intent, decision=actual)
                for sec, intent in merged.items()
                if actual < intent.slot <= expected_last_start + 2 * STEP
                and sec not in port.reservations and sec not in port.positions
            }
            if merged:
                selection = {
                    "regime": premarket["regime"],
                    "signals": merged,
                    "sources": {sec: sources[sec] for sec in merged},
                    "ranks": premarket["ranks"],
                    "population": premarket["population"],
                }
                before = port.step_seq
                results = port.reserve_slot(selection, actual)
                messages = []
                for result in results:
                    if result["status"] != "RESERVED":
                        continue
                    sec = result["security"]
                    ev = event_from_long_signal(self.run_id, sec, self._sym_by_sec[sec], merged[sec])
                    messages.append((ev, merged[sec].slot))
                    signals_emitted.append(sec)
                if port.step_seq != before:
                    self._save_portfolio(conn, port, "RESERVE_SLOT", messages)

        # 4. EOD close marking & daily summary card.
        already_marked = any(d["day"] == day for d in port.daily)
        if now >= session.close + LAG and not already_marked:
            last_bar_start = session.close - STEP
            close_marks: dict[str, F | None] = {}
            sma10_by_sec: dict[str, F | None] = {}
            sma20_by_sec: dict[str, F | None] = {}
            for sec in sorted(port.positions):
                row = bars_by_sec_ts.get(sec, {}).get(last_bar_start)
                if row is None:
                    close_marks[sec] = None
                    sma10_by_sec[sec] = None
                    sma20_by_sec[sec] = None
                else:
                    c = F(row["c"])
                    close_marks[sec] = c
                    prior = self._exit_closes(day, sec, premarket["prior_closes_by_sec"].get(sec, ()), actions)
                    sma10_by_sec[sec] = (sum(prior[-9:], c) / 10) if len(prior) >= 9 else None
                    sma20_by_sec[sec] = (sum(prior[-19:], c) / 20) if len(prior) >= 19 else None
            row_daily = port.mark_close(session, close_marks, sma10_by_sec, sma20_by_sec=sma20_by_sec)
            daily_ev = event_from_daily_row(
                self.run_id, port.ledger, row_daily, open_count=len(port.positions)
            )
            self._save_portfolio(conn, port, "MARK_CLOSE", [(daily_ev, None)])

        eq = port.equity(now)
        return {
            "status": "HELD_DATA_LOCK" if port.unknown_mark_lock else "OK",
            "verified_securities": len(verified),
            "normal_opens": len(normal),
            "pool_basis": len(verified.intersection(premarket["ep_pool"])),
            "pool_normal": len(normal.intersection(premarket["ep_pool"])),
            "entry_locked": port.is_entry_locked(),
            "stale_symbols": sum(ttl_by_sym.get(sym) != "ELIGIBLE" for sym in active_syms)
                             if expected_last_start is not None else 0,
            "feed": self.feed_label,
            "regime": premarket["regime"],
            "day": day.isoformat(),
            "cash": str(float(port.cash)),
            "equity": None if eq is None else str(float(eq)),
            "positions": sorted(port.positions),
            "reservations": sorted(port.reservations),
            "locks": {
                "daily_loss_locked": port.daily_loss_locked,
                "unknown_mark_lock": port.unknown_mark_lock,
                "cap_breach_unresolved": port.cap_breach_unresolved,
            },
            "signals_emitted": signals_emitted,
            "nightwatch_quota_used": 0,
            "broker_orders_placed": 0,
        }

    def status_report(self) -> dict:
        """Read-only persisted state summary (zero network calls, zero mutations)."""
        portfolio_info: dict = {"exists": False}
        if self.portfolio_db.exists():
            uri = self.portfolio_db.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as conn:
                raw = restore_latest_portfolio(conn, self.run_id)
                if raw is not None:
                    port = Portfolio.from_dict(raw)
                    portfolio_info = {
                        "exists": True,
                        "run_id": port.run_id,
                        "step_seq": port.step_seq,
                        "current_day": None if port.current_day is None else port.current_day.isoformat(),
                        "cash": str(float(port.cash)),
                        "positions": sorted(port.positions),
                        "closed_trades": len(port.closed_positions),
                        "daily_rows": len(port.daily),
                        "locks": {
                            "daily_loss_locked": port.daily_loss_locked,
                            "unknown_mark_lock": port.unknown_mark_lock,
                            "cap_breach_unresolved": port.cap_breach_unresolved,
                        },
                    }
        budget_info: dict = {"exists": False}
        if self.budget_db.exists():
            uri = self.budget_db.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as db:
                db.row_factory = sqlite3.Row
                row = db.execute("SELECT global_halt_reason, cooldown_until FROM budget_state WHERE id=1").fetchone()
                budget_info = {"exists": True, **dict(row), "effective_rpm": int(200 * (1 - DEFAULT_HEADROOM_PCT))}
        return {
            "state_dir": str(self.state_dir),
            "run_id": self.run_id,
            "feed": self.feed_label,
            "portfolio": portfolio_info,
            "budget": budget_info,
            "nightwatch_quota_used": 0,
            "broker_orders_placed": 0,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="TD-031 Phase 4 read-only Alpaca shadow monitor")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--probe", action="store_true", help="Read-only Alpaca feed permission probe (QQQ)")
    mode.add_argument("--once", action="store_true", help="Run one premarket + intraday cycle")
    mode.add_argument("--watch", action="store_true", help="Poll completed 5Min bars until session close")
    mode.add_argument("--eod", action="store_true", help="Run one post-close marking cycle")
    mode.add_argument("--status", action="store_true", help="Print read-only local state summary")
    mode.add_argument("--clear-halt", action="store_true", help="Explicitly clear Alpaca budget halt/cooldown")
    mode.add_argument("--print-launchd", action="store_true", help="Print macOS LaunchAgent plist preview (read-only)")

    parser.add_argument("--feed", choices=("iex", "sip"), default="iex")
    parser.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    parser.add_argument("--run-id", default=DEFAULT_RUN_ID)
    parser.add_argument("--universe-file", default=None)
    parser.add_argument("--iex-watchlist", action="store_true", help="Opt in to the separate IEX observation cards")
    parser.add_argument("--track", default="", help="Extra IEX observation symbols (implies --iex-watchlist)")
    parser.add_argument("--date", default=None, help="Target ET trading date YYYY-MM-DD")
    parser.add_argument("--discord", action="store_true", help="Enable setup cards and --watch ops notices")
    parser.add_argument("--send", action="store_true", help="Send live HTTPS cards (requires --discord)")
    parser.add_argument("--with-short-obs", action="store_true", help="Reserve isolated short_obs DB path")
    parser.add_argument("--refresh-premarket", action="store_true", help="Ignore same-day premarket cache and re-fetch")
    parser.add_argument("--max-cycles", type=int, default=0, help="Optional loop limit for --watch")
    parser.add_argument("--account-budget-db", type=Path, help="Shared Alpaca account budget SQLite path")
    parser.add_argument("--env-file", default=None)
    args = parser.parse_args(argv)

    if (args.iex_watchlist or args.track) and (not args.watch or args.feed != "iex"):
        parser.error("--iex-watchlist and --track require --watch --feed iex")
    if args.send and not args.discord:
        parser.error("--send requires --discord")

    day = None
    ops = None
    if args.watch or args.once or args.eod:
        day = date.fromisoformat(args.date) if args.date else datetime.now(ET).date()
    if args.watch and args.discord:
        ops = WatchOps(day, args.feed, send=args.send)
    try:
        if day and not is_trading_day(day):
            if ops:
                ops.closed()
            print(json.dumps({"status": "NON_TRADING_DAY", "date": day.isoformat(), "nightwatch_quota_used": 0}))
            return 0
        return _run(args, day, ops)
    except Exception as exc:
        if ops:
            ops.failure(exc)
        raise


def _observe_watchlist(watch, session, now, pre, result, ops):
    # Portfolio protection always runs first. Keep observations alive on ledger-only blocks.
    if result["status"] == "RETRYABLE_BLOCK":
        code = result["error"]
        if code not in {"RUN_CONFIG_MISMATCH", "NON_CONTIGUOUS_SESSION", "MISSING_PRIOR_CLOSE"}:
            return
        status = f"影子账本受阻 · {code} · 仅观察"
    elif result["status"] == "OK":
        status = (f"影子池 {pre['funnel']['classified']} · 股本核实 {result['pool_basis']}/{len(pre['ep_pool'])}"
                  f" · 正常开盘 {result['pool_normal']} · 严格突破候选 {len(pre['bo_candidates'])}")
        if result["entry_locked"]:
            status += " · 已锁账"
    else:
        return
    try:
        scan = watch.scan(session, now, pre, status, lambda: datetime.now(timezone.utc))
        if scan:
            result["watchlist"] = scan
            print(json.dumps({"watchlist": scan}), flush=True)
            if scan["status"] not in {"SENT", "RECORDED_DRY_RUN", "DISABLED", "DUPLICATE_SUPPRESSED"}:
                raise Unverified("WATCHLIST_DELIVERY_UNCONFIRMED")
    except Exception as exc:
        print("equity_swing WATCHLIST_UNAVAILABLE", file=sys.stderr, flush=True)
        if ops:
            ops.watchlist_failure(exc)


def _run(args, target_date: date | None, ops: WatchOps | None) -> int:
    state_dir = Path(args.state_dir)
    budget_path = args.account_budget_db or state_dir / "alpaca_budget.sqlite3"
    if args.print_launchd:
        print(
            render_launchd_plist(
                workdir=Path.cwd(),
                feed=args.feed,
                state_dir=state_dir,
                with_send=args.send,
                account_budget_db=args.account_budget_db,
            ),
            end="",
        )
        return 0
    if args.clear_halt:
        budget = AlpacaBudgetCoordinator(budget_path, headroom_pct=DEFAULT_HEADROOM_PCT)
        print(json.dumps({"status": "HALT_CLEARED", "budget": budget.clear_halt()}, ensure_ascii=False, indent=2))
        return 0
    if args.status:
        mon = EquitySwingMonitor(state_dir=state_dir, run_id=args.run_id, feed=args.feed)
        mon.budget_db = budget_path
        print(json.dumps(mon.status_report(), ensure_ascii=False, indent=2))
        return 0

    budget = AlpacaBudgetCoordinator(budget_path, headroom_pct=DEFAULT_HEADROOM_PCT)
    store = SnapshotStore(state_dir / "snapshots")
    logger = configure_rotating_logger(state_dir / "logs" / "equity_swing.log")
    env_path = Path(args.env_file) if args.env_file else None
    client = AlpacaDataClient(
        feed=args.feed,
        budget=budget,
        snapshot_store=store,
        logger=logger,
        env_path=env_path,
    )

    if args.probe:
        print(json.dumps(client.probe_permissions(), ensure_ascii=False, indent=2))
        return 0

    session = session_for(target_date)
    universe, meta = load_universe(args.universe_file)
    notifier = EquitySwingNotifier(
        state_dir / "discord.sqlite3",
        send_enabled=args.discord,
        live_http=args.send,
        webhook_resolver=(lambda k: _default_webhook_resolver(k, env_path)) if args.send else None,
    )
    watch = None
    if args.iex_watchlist or args.track:
        track = {t.strip().upper() for t in args.track.split(",") if t.strip()} - {"QQQ", "SPY"}
        watch = IntradayWatch(client, notifier, [m.symbol for m in universe], track)
    universe, meta = _ledger_universe(state_dir, args.run_id, args.feed, universe, meta)
    mon = EquitySwingMonitor(
        state_dir=state_dir,
        run_id=args.run_id,
        feed=args.feed,
        client=client,
        universe=universe,
        universe_meta=meta,
        notifier=notifier,
        with_short_obs=args.with_short_obs,
        now_fn=lambda: datetime.now(timezone.utc),
    )
    now = datetime.now(timezone.utc)
    try:
        premarket = mon.prepare_premarket(session, now=now, use_cache=not args.refresh_premarket)
    except Exception as exc:
        try:
            with WriterLock(mon.lock_path), closing(mon._connect_portfolio()) as conn:
                mon._record_failure(conn, session, exc)
            mon._drain_outbox(now)
        finally:
            if ops:
                ops.failure(exc)
        return 1

    if args.once or args.eod:
        result = mon.run_cycle(session, premarket, now=datetime.now(timezone.utc))
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(result["status"] not in ("OK", "WAITING_FOR_OPEN"))

    stop_requested = False

    def _request_stop(signum, frame) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    cycles = 0
    last_out: dict = {}
    while not stop_requested:
        now = datetime.now(timezone.utc)
        try:
            last_out = mon.run_cycle(session, premarket, now=now)
        except Unverified as exc:
            msg = str(exc)
            if "HTTP_401" in msg or "HTTP_403" in msg or "AUTH_HALT" in msg:
                last_out = {"status": "AUTH_HALT", "error": msg, "nightwatch_quota_used": 0, "broker_orders_placed": 0}
                if ops:
                    ops.failure(exc)
                break
            last_out = {"status": "RETRYABLE_BLOCK", "error": msg, "nightwatch_quota_used": 0, "broker_orders_placed": 0}
            if ops:
                ops.failure(exc, retrying=True)
        else:
            if ops:
                try:
                    ops.observe(premarket, last_out, lambda: mon._session_evidence(session, now)[0])
                except Exception:
                    print("equity_swing ops STATUS_UNAVAILABLE", file=sys.stderr, flush=True)
        if watch and not stop_requested and last_out["status"] != "WRITER_LOCK_HELD":
            _observe_watchlist(watch, session, now, premarket, last_out, ops)
        cycles += 1
        if stop_requested or now >= session.close + LAG or (args.max_cycles > 0 and cycles >= args.max_cycles):
            break
        remaining = seconds_until_next_bar_check(session, datetime.now(timezone.utc))
        while remaining > 0 and not stop_requested:
            chunk = min(1.0, remaining)
            time_mod.sleep(chunk)
            remaining -= chunk
    if stop_requested and last_out:
        last_out["stopped_by_signal"] = True
    print(json.dumps(last_out, ensure_ascii=False, indent=2))
    return int(last_out.get("status") not in ("OK", "WAITING_FOR_OPEN"))


if __name__ == "__main__":
    raise SystemExit(main())
