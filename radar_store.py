"""Single passive Radar writer, independent read-only as-of snapshots."""

from __future__ import annotations

import json
import math
import sqlite3
import threading
import uuid
from collections import deque
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

from spx_radar import (
    DEFAULT,
    ET,
    FIXED,
    ROLLING,
    UTC,
    et_minute,
    events,
    evidence,
    normal,
    position,
    surface,
    utc,
    version,
)

DB_NAME = "spx_radar.sqlite3"
DEFAULT_DB = Path("state/research") / DB_NAME


def encode(obj):
    return json.dumps(obj, allow_nan=False, separators=(",", ":"))


def writer(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=1, check_same_thread=False)
    db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS anchors(
          day TEXT, mode TEXT, scheduled REAL, av REAL, data TEXT,
          PRIMARY KEY(day,mode,scheduled));
        CREATE TABLE IF NOT EXISTS ticks(
          day TEXT, av REAL, ts REAL, px REAL, rx REAL, epoch TEXT);
        CREATE INDEX IF NOT EXISTS ticks_av ON ticks(day,av);
        CREATE INDEX IF NOT EXISTS ticks_ts ON ticks(day,ts);
        CREATE TABLE IF NOT EXISTS bars(
          day TEXT, av REAL, t REAL, h REAL, l REAL, c REAL, epoch TEXT,
          PRIMARY KEY(day,t));
        CREATE TABLE IF NOT EXISTS frames(
          day TEXT, av REAL, data TEXT, PRIMARY KEY(day,av));
        CREATE TABLE IF NOT EXISTS gaps(day TEXT, av REAL, reason TEXT);
    """)
    return db


def save(db, row):
    db.execute(
        "INSERT OR IGNORE INTO anchors VALUES (?,?,?,?,?)",
        (
            row["session_date"],
            row["mode"],
            utc(row["scheduled_at"]).timestamp(),
            utc(row["available_at"]).timestamp(),
            encode(row),
        ),
    )


def manual(path, now):
    day = now.astimezone(ET).date().isoformat()
    if not normal(day) or not et_minute(day, 570) <= now < et_minute(day, 960):
        raise ValueError("regular session required")
    with closing(sqlite3.connect(str(Path(path).resolve().as_uri()) + "?mode=rw", uri=True)) as db, db:
        row = db.execute(
            "SELECT av,data FROM frames WHERE day=? AND av<=? ORDER BY av DESC LIMIT 1",
            (day, now.timestamp()),
        ).fetchone()
        if (
            not row
            or now.timestamp() - row[0] > 2
            or not row[1]
            or db.execute(
                "SELECT 1 FROM gaps WHERE day=? AND av BETWEEN ? AND ?", (day, row[0], now.timestamp())
            ).fetchone()
        ):
            raise ValueError("no fresh live frame")
        frame = json.loads(row[1])
        if any((now - utc(e["ts"])).total_seconds() > frame["policy"]["max_age"] for e in frame["evidence"]):
            raise ValueError("expired input")
        result = version("manual", now, now, frame)
        save(db, result)
        return result


def series(db, day, until):
    ticks = db.execute(
        "SELECT av,ts,px FROM ticks WHERE day=? AND av<=? ORDER BY av,rowid", (day, until)
    ).fetchall()
    bars = db.execute(
        "SELECT av,t,h,l,c,epoch FROM bars WHERE day=? AND av<=? ORDER BY t", (day, until)
    ).fetchall()
    return ticks, bars


def load_versions(db, day, until):
    return [
        json.loads(r[0])
        for r in db.execute(
            "SELECT data FROM anchors WHERE day=? AND av<=? ORDER BY scheduled,mode", (day, until)
        )
    ]


def select(rows, mode, day, at):
    """A missing midday band cannot relabel the morning version. Never roll forward an old slot."""
    if mode == "manual":
        return next((x for x in reversed(rows) if x["mode"] == mode), None)
    for minute in reversed(FIXED if mode == "fixed" else ROLLING):
        ts = et_minute(day, minute)
        if ts > at:
            continue
        row = next((r for r in rows if r["mode"] == mode and r["scheduled_at"] == ts.isoformat()), None)
        if row and row["quality"] == "OK":
            return row
        if mode == "rolling":
            break
    return None


def snapshot(db, day, at, *, detail=True):
    if not normal(day):
        return {"status": "UNAVAILABLE", "reason": "NON_REGULAR_SESSION", "session_date": day}
    session_end = et_minute(day, 960)
    closed = at >= session_end
    at = min(at, session_end + timedelta(seconds=5))
    until = at.timestamp()
    rows = load_versions(db, day, until)
    tick = db.execute(
        "SELECT ts,px,av FROM ticks WHERE day=? AND av<=? ORDER BY av DESC,rowid DESC LIMIT 1", (day, until)
    ).fetchone()
    gap = db.execute("SELECT max(av) FROM gaps WHERE day=? AND av<=?", (day, until)).fetchone()[0]
    fresh = tick and 0 <= until - tick[0] <= DEFAULT.max_age and (not gap or gap < tick[2])
    frame = db.execute(
        "SELECT av,data FROM frames WHERE day=? AND av<=? ORDER BY av DESC LIMIT 1", (day, until)
    ).fetchone()
    out = {
        "symbol": "SPX",
        "session_date": day,
        "as_of": at.isoformat(),
        "spot": tick[1] if fresh else None,
        "spot_ts": datetime.fromtimestamp(tick[0], UTC).isoformat() if fresh else None,
        "live_straddle": None,
        "status": "UNAVAILABLE",
        "reason": "NO_ACTIVE_ANCHOR",
    }
    if detail:
        out["versions"] = rows
    if not closed and fresh and frame and frame[1] and until - frame[0] <= 2 and (not gap or frame[0] > gap):
        f = json.loads(frame[1])
        if all((at - utc(e["ts"])).total_seconds() <= DEFAULT.max_age for e in f["evidence"]):
            out["live_straddle"] = {k: f[k] for k in ("strike", "straddle_mid", "iv_ts", "expiry")}
    fixed = select(rows, "fixed", day, at)
    out["midday_missing"] = at >= et_minute(day, 720) and (
        not fixed or utc(fixed["scheduled_at"]) != et_minute(day, 720)
    )
    for mode in ("fixed", "rolling", "manual"):
        row = select(rows, mode, day, at)
        out[mode] = None
        if not row:
            continue
        start = utc(row["available_at"]).timestamp()
        # Only the first observed touch per side and completed bars are needed.
        touches = []
        for op, edge in ((">=", row["upper"]), ("<=", row["lower"])):
            hit = db.execute(
                f"SELECT av,ts,px FROM ticks WHERE day=? AND av BETWEEN ? AND ? AND ts>=? AND px{op}? ORDER BY av LIMIT 1",
                (day, start, until, start, edge),
            ).fetchone()
            if hit:
                touches.append(hit)
        bars = db.execute(
            "SELECT av,t,h,l,c,epoch FROM bars WHERE day=? AND t>=? AND av<=? ORDER BY t", (day, start, until)
        ).fetchall()
        evs = events(row, touches, bars)
        view = {k: v for k, v in row.items() if k != "evidence"}
        last_complete = min(math.floor((until - 2) / 60) * 60, session_end.timestamp()) - 60
        pair_ready = (
            len(bars) >= 2
            and bars[-1][1] == last_complete
            and bars[-2][1] == last_complete - 60
            and bars[-1][5] == bars[-2][5]
        )
        breakout = "UNKNOWN"
        if pair_ready:
            closes = [b[4] for b in bars[-2:]]
            breakout = (
                "UPPER"
                if min(closes) > row["upper"]
                else "LOWER"
                if max(closes) < row["lower"]
                else "NOT_CONFIRMED"
            )
        view.update(
            position=position(row, tick[1]) if fresh else None,
            events=evs,
            breakout=breakout,
            verified_minutes=len(bars),
            last_verified_start=(datetime.fromtimestamp(bars[-1][1], UTC).isoformat() if bars else None),
        )
        out[mode] = view
    if fixed or out["rolling"] or out["manual"]:
        out.update(
            status="CLOSED" if closed else "OK" if fresh else "STALE",
            reason=None if fresh else "NO_FRESH_SPX",
        )
    out["quality"] = {k: ("AVAILABLE" if out[k] else "MISSING") for k in ("fixed", "rolling", "manual")}
    if out["midday_missing"] and fixed:
        out["quality"]["fixed"] = "MORNING_FALLBACK"
    return out


def read(path, day, at, *, detail=True):
    at = utc(at)
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=0.1)) as db:
            db.execute("BEGIN")
            return snapshot(db, day, at, detail=detail)
    except (sqlite3.Error, OSError, ValueError, KeyError, TypeError):
        return {"status": "UNAVAILABLE", "reason": "ARCHIVE_UNAVAILABLE", "session_date": day}


class RadarWorker:
    """WS tap swaps latest values under a short lock. Only the worker solves IV and writes SQLite."""

    def __init__(self, path, day, *, clock=lambda: datetime.now(UTC), policy=DEFAULT, start=True):
        self.day, self.clock, self.policy = day, clock, policy
        self.open = et_minute(day, 570)
        self.close_at = et_minute(day, 960)
        self.regular = normal(day)
        self.db = writer(path)
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.run = uuid.uuid4().hex
        self.generation = 0
        self.epoch = None
        self.spot = None
        self.quotes = {}
        self.pending = deque()
        self.gaps = []
        self.due = []
        self.slots = deque((et_minute(day, m), m) for m in ROLLING)
        self.started = self.clock()
        if self.db.execute("SELECT 1 FROM ticks WHERE day=? LIMIT 1", (day,)).fetchone():
            self.gaps.append((self.started.timestamp(), "WRITER_RESTART"))
        self.next_bar = max(self.open.timestamp(), int(self.started.timestamp() // 60) * 60)
        self.last_frame = 0
        self.latest = {"status": "UNAVAILABLE", "reason": "WARMING_UP"}
        self.thread = threading.Thread(target=self._loop, daemon=True, name="radar-writer")
        if start:
            self.thread.start()

    def _cut(self, now):
        # Called both on arrival and on timer. A post-cut update can never replace evidence.
        while self.slots and self.slots[0][0] <= now:
            t, m = self.slots.popleft()
            self.due.append((t, m, self.spot, self.quotes.copy()))

    def _clear(self, now, why):
        self.generation += 1
        self.epoch = None
        self.spot = None
        self.quotes.clear()
        self.gaps.append((now.timestamp(), why))
        self.latest = {"status": "UNAVAILABLE", "reason": why}

    def reset(self):
        with self.lock:
            now = self.clock()
            self._cut(now)
            self._clear(now, "CONTEXT")

    def ingest(self, ev):
        dom = ev.get("domain")
        if (
            not self.regular
            or dom not in ("control", "index", "option_quote")
            or ev.get("stream_kind") == "flow"
            or (dom == "index" and ev.get("ticker") != "SPX")
        ):
            return
        with self.lock:
            now = self.clock()
            if not self.open <= now < self.close_at + timedelta(seconds=2):
                return
            self._cut(now)
            if dom == "control":
                if ev.get("event_kind") == "sub_ack":
                    if ev.get("epoch") == self.epoch:
                        for sym in ev.get("accepted", []):
                            self.quotes.pop(str(sym).upper().split(":")[-1], None)
                else:
                    self._clear(now, ev.get("event_kind", "CONTROL"))
                    self.epoch = ev.get("epoch", ev.get("market_epoch"))
                return
            if ev.get("active_ticker") != "SPX" or ev.get("session_date_et") != self.day:
                return
            if self.epoch is None:
                self.epoch = ev.get("epoch")
            if self.epoch is None or ev.get("epoch") != self.epoch:
                return
            if dom == "option_quote":
                key = str(ev.get("symbol") or "").upper().split(":")[-1]
                if key.startswith("SPXW"):
                    if key not in self.quotes and len(self.quotes) >= 512:
                        self._clear(now, "QUOTE_CAP")
                        return
                    self.quotes[key] = dict(ev, seen_at=now)
                return
            if self.spot:
                try:
                    if utc(ev["raw_ts"]) < utc(self.spot["raw_ts"]):
                        self.gaps.append((now.timestamp(), "LATE_INDEX"))
                        return
                except (ValueError, KeyError):
                    pass
            self.spot = dict(ev, seen_at=now)
            if len(self.pending) >= 4096:
                self.pending.clear()
                self._clear(now, "OVERFLOW")
                return
            self.pending.append((self.spot, f"{self.run}:{self.generation}"))

    def _compute(self, idx, quotes, at):
        if not idx:
            return None, "NO_SPX"
        try:
            return surface(idx, quotes, at, self.policy), None
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            return None, str(exc)[:80]

    def _bars(self, now):
        stamp = now.timestamp()
        while self.next_bar + 62 <= stamp and self.next_bar < self.close_at.timestamp():
            t = self.next_bar
            rows = self.db.execute(
                "SELECT ts,px,rx,epoch FROM ticks WHERE day=? AND ts>=? AND ts<? ORDER BY ts,rowid",
                (self.day, t, t + 60),
            ).fetchall()
            if (
                len({int(r[0]) for r in rows}) == 60
                and len({r[3] for r in rows}) == 1
                and max(r[2] - r[0] for r in rows) <= 2
                and not self.db.execute(
                    "SELECT 1 FROM gaps WHERE day=? AND av>=? AND av<?", (self.day, t, t + 60)
                ).fetchone()
            ):
                prices = [r[1] for r in rows]
                self.db.execute(
                    "INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?)",
                    (self.day, stamp, t, max(prices), min(prices), prices[-1], rows[-1][3]),
                )
            self.next_bar += 60

    def step(self):
        if not self.regular:
            self.latest = {"status": "UNAVAILABLE", "reason": "NON_REGULAR_SESSION"}
            return
        with self.lock:
            now = self.clock()
            self._cut(now)
            generation = self.generation
            idx, quotes = self.spot, self.quotes.copy()
            batch, self.pending = self.pending, deque()
            due, self.due = self.due, []
            gaps, self.gaps = self.gaps, []
        with self.db:
            for t, m, spot, book in due:
                f, why = (
                    self._compute(spot, book, t)
                    if self.started <= t and now - t <= timedelta(seconds=3)
                    else (None, "MISSED_WINDOW")
                )
                av = self.clock()
                if av > t + timedelta(seconds=3):
                    f, why = None, "MISSED_WINDOW"
                for mode in ("fixed", "rolling") if m in FIXED else ("rolling",):
                    save(self.db, version(mode, t, av, f, why))
            stamp = now.timestamp()
            for ev, epoch in batch:
                try:
                    r = evidence(ev, ev["seen_at"], self.policy)
                except (ValueError, KeyError, TypeError):
                    gaps.append((stamp, "INVALID_INDEX"))
                    continue
                self.db.execute(
                    "INSERT INTO ticks VALUES (?,?,?,?,?,?)",
                    (
                        self.day,
                        stamp,
                        utc(r["ts"]).timestamp(),
                        r["price"],
                        utc(r["received_at"]).timestamp(),
                        epoch,
                    ),
                )
            self.db.executemany("INSERT INTO gaps VALUES (?,?,?)", [(self.day, *g) for g in gaps])
            if gaps:
                self.last_frame = 0
            self._bars(now)
            refresh = stamp - self.last_frame >= 1
            if refresh and self.open <= now < self.close_at:
                frame, _ = self._compute(idx, quotes, now)
                self.db.execute(
                    "INSERT OR IGNORE INTO frames VALUES (?,?,?)",
                    (self.day, self.clock().timestamp(), encode(frame) if frame else None),
                )
        if refresh:
            latest = snapshot(self.db, self.day, self.clock(), detail=False)
            with self.lock:
                if generation == self.generation:
                    self.latest = latest
                    self.last_frame = stamp

    def _loop(self):
        while not self.stop.is_set():
            try:
                self.step()
            except Exception as exc:  # noqa: BLE001 - isolate a passive worker from Pulse
                self.latest = {"status": "UNAVAILABLE", "reason": type(exc).__name__}
                self.reset()
            self.stop.wait(0.5)

    def close(self):
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout=3)
        if not self.thread.is_alive():
            self.db.close()
