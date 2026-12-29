"""TD-031 Phase 4 persistent shadow ledger & monitor wired to `#qullamaggie-setup`.

Design invariants:
- Strictly read-only Alpaca Market Data (`data.alpaca.markets`); zero broker orders.
- Zero Nightwatch imports and zero Nightwatch quota usage.
- Single-writer `WriterLock` prevents `--once` / `--watch` concurrent duplicate opens.
- Exact `Fraction` accounting persisted via `journal.save_portfolio_step`.
- Delayed feed (`LABEL_ONLY_TTL_EXPIRED`) blocks new shadow entries while preserving
  existing position stop protection.
- Dedicated `#qullamaggie-setup` Discord notifier with SQLite dedup; never falls back to SPX.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import closing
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
from .calendar import is_trading_day, session_for, trading_days_between
from .data import ET, LAG, STEP, Bar, Session
from .data_adapter import AlpacaBudgetCoordinator, SnapshotStore
from .engine import Portfolio
from .execution import Costs
from .fees import SCENARIO_US_EQUITY_REG_2026
from .journal import (
    WriterLock,
    initialize_portfolio,
    restore_latest_portfolio,
    save_portfolio_step,
)
from .notify import (
    EquitySwingNotifier,
    NotificationEvent,
    _default_webhook_resolver,
    event_from_daily_row,
    event_from_long_signal,
    event_from_portfolio_event,
)
from .portfolio import Print
from .short_obs import VWAPBar
from .snapshot import Revision, Source, Unverified, aware
from .strategy import (
    confirmation,
    ep_confirmation,
    lengths,
    merge_long_signals,
    qualified,
    rank_pool,
    regime,
)
from .universe import BENCHMARK_SYMBOL, UniverseMember, load_universe

DEFAULT_STATE_DIR = Path("state/equity_swing")
DEFAULT_RUN_ID = "td031-phase4-shadow-v1"
SCHEMA_SHORT_OBS = "equity-swing-short-obs-v1"
PREMARKET_CACHE_SCHEMA = "equity-swing-premarket-cache-v1"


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


def _enc_premarket_cache(premarket: dict, universe_fp: str) -> dict:
    return {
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
    with_send: bool = True,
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
        filtering="alpaca-raw-v1",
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
        client: AlpacaDataClient | None = None,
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
        self.client = client
        self.universe = tuple(universe)
        self.universe_meta = dict(universe_meta or {})
        self.costs = costs
        self.fee_schedule = fee_schedule
        self.with_short_obs = bool(with_short_obs)
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))

        self.portfolio_db = self.state_dir / "portfolio.sqlite3"
        self.lock_path = self.state_dir / "portfolio.lock"
        self.short_obs_db = self.state_dir / "short_obs.sqlite3"
        self.discord_db = self.state_dir / "discord.sqlite3"
        self.budget_db = self.state_dir / "alpaca_budget.sqlite3"
        self.snapshots_dir = self.state_dir / "snapshots"
        self.log_path = self.state_dir / "logs" / "equity_swing.log"

        self.notifier = notifier or EquitySwingNotifier(self.discord_db, send_enabled=False)
        self._member_by_sec = {m.security_id: m for m in self.universe}
        self._sym_by_sec = {m.security_id: m.symbol for m in self.universe}

    def _connect_portfolio(self) -> sqlite3.Connection:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.portfolio_db, timeout=5.0, isolation_level=None)
        initialize_portfolio(conn)
        return conn

    def _load_or_init_portfolio(self, conn: sqlite3.Connection) -> Portfolio:
        raw = restore_latest_portfolio(conn, self.run_id)
        if raw is not None:
            return Portfolio.from_dict(raw)
        return Portfolio(
            run_id=self.run_id,
            costs=self.costs,
            fee_schedule=self.fee_schedule,
        )

    def _save_portfolio(self, conn: sqlite3.Connection, port: Portfolio, step_kind: str) -> bool:
        return save_portfolio_step(conn, port.run_id, port.step_seq, step_kind, port.to_dict())

    def _emit_new_events(
        self,
        port: Portfolio,
        start_idx: int,
        emitted: list[dict],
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
                emitted.append(self.notifier.dispatch(msg))

    def _emit_missing_mark_fault(self, day: date, missing_secs: list[str], bar_start: datetime, emitted: list[dict]) -> None:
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
        emitted.append(self.notifier.dispatch(ev))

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
                        cached.get("schema") == PREMARKET_CACHE_SCHEMA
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
        qqq_closes = tuple(
            F(qqq_by_day[d]["c"]) for d in prior_dates if d in qqq_by_day
        )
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
            ordered = tuple(_row_to_bar(by_day[d]) for d in prior_dates if d in by_day)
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

    def run_cycle(self, session: Session, premarket: dict, *, now: datetime) -> dict:
        if self.client is None:
            raise Unverified("ALPACA_CLIENT_REQUIRED")
        aware(now)
        try:
            with WriterLock(self.lock_path):
                with closing(self._connect_portfolio()) as conn:
                    return self._run_cycle_locked(conn, session, premarket, now=now)
        except BlockingIOError:
            return {
                "status": "WRITER_LOCK_HELD",
                "skipped": True,
                "nightwatch_quota_used": 0,
                "broker_orders_placed": 0,
            }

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
        emitted: list[dict] = []
        signals_emitted: list[str] = []

        if port.current_day != day:
            port.start_session(session)
            self._save_portfolio(conn, port, "START_SESSION")

        sources: dict[str, Source] = premarket["sources"]
        bo_cands: tuple[str, ...] = premarket["bo_candidates"]
        ep_pool: tuple[str, ...] = premarket["ep_pool"]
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

        # 1. Execute any due reservations whose slot bar is now visible.
        due_slots = sorted({
            r.intent.slot for r in port.reservations.values()
            if r.intent.slot <= now and session.start <= r.intent.slot < session.close
        })
        for slot in due_slots:
            if port.last_market_at is not None and slot < port.last_market_at:
                continue
            # Require completed slot bar (opening print verified) before executing.
            prints: dict[str, Print] = {}
            for sec in sorted(set(port.positions) | {k for k, r in port.reservations.items() if r.intent.slot == slot}):
                row = bars_by_sec_ts.get(sec, {}).get(slot)
                if row is not None:
                    prints[sec] = Print(sources[sec], slot, F(row["o"]))
            if not prints and now < slot + STEP + LAG:
                continue
            prev_n = len(port.events)
            port.execute_slot(session, slot, prints)
            self._save_portfolio(conn, port, "EXECUTE_SLOT")
            self._emit_new_events(port, prev_n, emitted)

        # 2. Chronologically settle completed 5Min bars for held positions.
        all_bar_starts = sorted({
            ts for sec in port.positions for ts in bars_by_sec_ts.get(sec, {})
        })
        # Also detect missing latest completed bar for open positions.
        expected_last_start = None
        if now >= session.start + STEP + LAG:
            capped = min(now - LAG, session.close)
            k = int((capped - session.start) // STEP)
            if k >= 1:
                expected_last_start = session.start + (k - 1) * STEP
        if port.positions and expected_last_start is not None and expected_last_start not in all_bar_starts:
            all_bar_starts.append(expected_last_start)
            all_bar_starts.sort()

        for bs in all_bar_starts:
            bar_end = bs + STEP
            as_of = bar_end + LAG
            if port.last_market_at is not None and bar_end <= port.last_market_at:
                continue
            if as_of > now or not port.positions:
                continue
            tapes: dict[str, tuple[Revision, ...]] = {}
            missing_secs: list[str] = []
            for sec in sorted(port.positions):
                row = bars_by_sec_ts.get(sec, {}).get(bs)
                if row is None:
                    tapes[sec] = ()
                    missing_secs.append(sec)
                else:
                    tapes[sec] = (Revision(sources[sec], bs, as_of, _row_to_bar(row)),)
            prev_n = len(port.events)
            port.settle_bar(session, bs, tapes, as_of)
            self._save_portfolio(conn, port, "SETTLE_BAR")
            self._emit_new_events(port, prev_n, emitted)
            if missing_secs:
                self._emit_missing_mark_fault(day, missing_secs, bs, emitted)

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
                    normal_open_verified=True,
                )
                if sig is not None and sig.decision == decision_at:
                    ep_signals[sec] = sig

            merged = merge_long_signals(bo_signals, ep_signals)
            if merged:
                for sec, intent in sorted(merged.items()):
                    ev = event_from_long_signal(
                        self.run_id, sec, self._sym_by_sec.get(sec, sec), intent
                    )
                    emitted.append(self.notifier.dispatch(ev))
                    signals_emitted.append(sec)
                selection = {
                    "regime": premarket["regime"],
                    "signals": merged,
                    "sources": {sec: sources[sec] for sec in merged},
                    "ranks": premarket["ranks"],
                    "population": premarket["population"],
                }
                try:
                    port.reserve_slot(selection, decision_at)
                    self._save_portfolio(conn, port, "RESERVE_SLOT")
                except Unverified:
                    pass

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
                    prior = premarket["prior_closes_by_sec"].get(sec, ())
                    sma10_by_sec[sec] = (sum(prior[-9:], c) / 10) if len(prior) >= 9 else None
                    sma20_by_sec[sec] = (sum(prior[-19:], c) / 20) if len(prior) >= 19 else None
            row_daily = port.mark_close(session, close_marks, sma10_by_sec, sma20_by_sec=sma20_by_sec)
            self._save_portfolio(conn, port, "MARK_CLOSE")
            daily_ev = event_from_daily_row(
                self.run_id, port.ledger, row_daily, open_count=len(port.positions)
            )
            emitted.append(self.notifier.dispatch(daily_ev))

        eq = port.equity(now)
        return {
            "status": "OK",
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
            "notifications": emitted,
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
            budget = AlpacaBudgetCoordinator(self.budget_db, headroom_pct=DEFAULT_HEADROOM_PCT)
            budget_info = {"exists": True, **budget.state()}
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
    parser.add_argument("--date", default=None, help="Target ET trading date YYYY-MM-DD")
    parser.add_argument("--discord", action="store_true", help="Enable #qullamaggie-setup notifier")
    parser.add_argument("--send", action="store_true", help="Send live HTTPS cards (requires --discord)")
    parser.add_argument("--with-short-obs", action="store_true", help="Reserve isolated short_obs DB path")
    parser.add_argument("--refresh-premarket", action="store_true", help="Ignore same-day premarket cache and re-fetch")
    parser.add_argument("--max-cycles", type=int, default=0, help="Optional loop limit for --watch")
    parser.add_argument("--env-file", default=None)
    args = parser.parse_args(argv)

    if args.send and not args.discord:
        parser.error("--send requires --discord")

    state_dir = Path(args.state_dir)
    if args.print_launchd:
        print(
            render_launchd_plist(
                workdir=Path.cwd(),
                feed=args.feed,
                state_dir=state_dir,
                with_send=bool(args.send or not args.discord),
            ),
            end="",
        )
        return 0
    if args.clear_halt:
        budget = AlpacaBudgetCoordinator(state_dir / "alpaca_budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT)
        print(json.dumps({"status": "HALT_CLEARED", "budget": budget.clear_halt()}, ensure_ascii=False, indent=2))
        return 0
    if args.status:
        mon = EquitySwingMonitor(state_dir=state_dir, run_id=args.run_id, feed=args.feed)
        print(json.dumps(mon.status_report(), ensure_ascii=False, indent=2))
        return 0

    budget = AlpacaBudgetCoordinator(state_dir / "alpaca_budget.sqlite3", headroom_pct=DEFAULT_HEADROOM_PCT)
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

    target_date = date.fromisoformat(args.date) if args.date else datetime.now(ET).date()
    if not is_trading_day(target_date):
        print(json.dumps({"status": "NON_TRADING_DAY", "date": target_date.isoformat(), "nightwatch_quota_used": 0}))
        return 0
    session = session_for(target_date)
    universe, meta = load_universe(args.universe_file)
    notifier = EquitySwingNotifier(
        state_dir / "discord.sqlite3",
        send_enabled=args.discord,
        live_http=args.send,
        webhook_resolver=(lambda k: _default_webhook_resolver(k, env_path)) if args.send else None,
    )
    mon = EquitySwingMonitor(
        state_dir=state_dir,
        run_id=args.run_id,
        feed=args.feed,
        client=client,
        universe=universe,
        universe_meta=meta,
        notifier=notifier,
        with_short_obs=args.with_short_obs,
    )
    now = datetime.now(timezone.utc)
    premarket = mon.prepare_premarket(session, now=now, use_cache=not args.refresh_premarket)

    if args.once or args.eod:
        print(json.dumps(mon.run_cycle(session, premarket, now=now), ensure_ascii=False, indent=2))
        return 0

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
                break
            last_out = {"status": "RETRYABLE_BLOCK", "error": msg, "nightwatch_quota_used": 0, "broker_orders_placed": 0}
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
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
