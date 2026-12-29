"""Offline data validation, feed homogeneity, atomic snapshot store, and Alpaca budget coordinator.

Zero network imports, zero API calls, zero secret reads.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import fcntl
from fractions import Fraction as F
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time

from .snapshot import Unverified, aware

MIN_FREE_DISK_BYTES = 20 * 1024**3  # 20 GiB
_DERIVED_MARKERS = ("SCALED", "DERIVED", "PROXY", "SPY_TO_SPX")


def _parse_exact_positive(raw, field_name: str) -> F:
    if isinstance(raw, bool) or raw is None:
        raise Unverified(f"INVALID_{field_name.upper()}")
    try:
        val = F(str(raw))
    except Exception as exc:
        raise Unverified(f"INVALID_{field_name.upper()}") from exc
    if val <= 0:
        raise Unverified(f"NONPOSITIVE_{field_name.upper()}")
    return val


def _parse_aware_ts(raw: str) -> datetime:
    if not isinstance(raw, str) or not raw:
        raise Unverified("MISSING_TIMESTAMP")
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise Unverified("INVALID_TIMESTAMP") from exc
    return aware(dt)


def parse_alpaca_bars_pages(pages, *, expected_feed: str) -> list[dict]:
    """Validate and merge paginated bar responses (offline).

    - Stops cleanly at next_page_token is None.
    - Rejects cyclic/duplicate pagination tokens.
    - Never defaults missing volume to 0.
    - Rejects duplicate timestamps with differing OHLC OR volume (TC-09).
    """
    if not expected_feed or not isinstance(expected_feed, str):
        raise Unverified("MISSING_FEED")
    assert_homogeneous_feed([expected_feed])
    complete = False
    seen_tokens: set[str] = set()
    by_ts: dict[datetime, dict] = {}
    ordered_ts: list[datetime] = []

    for page in pages:
        if complete:
            raise Unverified("EXTRA_PAGE")
        if not isinstance(page, dict) or "bars" not in page:
            raise Unverified("MALFORMED_PAGE")
        assert_homogeneous_feed([expected_feed, page.get("feed")])
        bars = page["bars"]
        if not isinstance(bars, list):
            raise Unverified("MALFORMED_BARS")
        for row in bars:
            if not isinstance(row, dict):
                raise Unverified("MALFORMED_BAR")
            assert_homogeneous_feed([expected_feed, row.get("feed")])
            ts = _parse_aware_ts(row.get("t"))
            v = row.get("v")
            if type(v) is not int or v < 0:
                raise Unverified("INVALID_OR_MISSING_VOLUME")
            o = _parse_exact_positive(row.get("o"), "open")
            h = _parse_exact_positive(row.get("h"), "high")
            l = _parse_exact_positive(row.get("l"), "low")
            c = _parse_exact_positive(row.get("c"), "close")
            if not (l <= min(o, c) <= max(o, c) <= h):
                raise Unverified("INCONSISTENT_OHLC")
            vw = None
            if row.get("vw") is not None:
                vw = _parse_exact_positive(row.get("vw"), "vwap")
            norm = {"t": ts, "o": o, "h": h, "l": l, "c": c, "v": v, "vw": vw, "feed": expected_feed}
            if ts in by_ts:
                if by_ts[ts] != norm:
                    raise Unverified("DUPLICATE_TIMESTAMP_CONFLICT")
            else:
                by_ts[ts] = norm
                ordered_ts.append(ts)

        token = page.get("next_page_token")
        if token is None:
            complete = True
            continue
        if not isinstance(token, str) or not token:
            raise Unverified("INVALID_PAGE_TOKEN")
        if token in seen_tokens:
            raise Unverified("PAGINATION_CYCLE")
        seen_tokens.add(token)

    if not complete:
        raise Unverified("PAGINATION_TRUNCATED")
    return [by_ts[ts] for ts in sorted(ordered_ts)]


def assert_homogeneous_feed(feeds, *, allow_derived: bool = False) -> str:
    """Reject mixed IEX/SIP feeds and derived/scaled feeds (TC-06, TC-07)."""
    items = [str(f).strip().upper() for f in feeds if f is not None and str(f).strip()]
    if not items:
        raise Unverified("EMPTY_FEED")
    unique = set(items)
    if len(unique) > 1:
        raise Unverified(f"MIXED_FEED:{','.join(sorted(unique))}")
    feed = next(iter(unique))
    if not allow_derived and any(marker in feed for marker in _DERIVED_MARKERS):
        raise Unverified(f"DERIVED_FEED_DISALLOWED:{feed}")
    return feed


def check_delayed_feed_ttl(
    event_at: datetime,
    decision_at: datetime,
    *,
    max_age_s: int = 300,
) -> str:
    """Enforce TTL for delayed feeds (TC-08): >300s is LABEL_ONLY_TTL_EXPIRED."""
    aware(event_at)
    aware(decision_at)
    if decision_at < event_at:
        raise Unverified("FUTURE_TIMESTAMP")
    age = (decision_at - event_at).total_seconds()
    return "LABEL_ONLY_TTL_EXPIRED" if age > max_age_s else "ELIGIBLE"


class SnapshotStore:
    """Atomic local snapshot writer with 20 GiB free-disk guard (TC-43)."""

    def __init__(self, root: Path | str, *, min_free_bytes: int = MIN_FREE_DISK_BYTES) -> None:
        self.root = Path(root)
        self.min_free_bytes = int(min_free_bytes)

    def _check_disk(self, required: int = 0) -> None:
        probe = self.root if self.root.exists() else self.root.parent
        while not probe.exists() and probe != probe.parent:
            probe = probe.parent
        free = shutil.disk_usage(probe).free
        if free - required < self.min_free_bytes:
            raise Unverified(f"LOW_DISK_SPACE:{free}<{self.min_free_bytes}")

    def write_json(self, rel_path: str, payload: dict) -> Path:
        target = self.root / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + f".tmp.{os.getpid()}")
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        self._check_disk(len(data))
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
        return target

    def read_json(self, rel_path: str) -> dict:
        target = self.root / rel_path
        return json.loads(target.read_text(encoding="utf-8"))


def parse_retry_after(value: str | int | None, now_epoch: float) -> float | None:
    """Parse HTTP Retry-After (integer seconds or HTTP-date) to cooldown epoch."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        secs = int(text)
        return now_epoch + max(0, secs)
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(now_epoch, dt.timestamp())
    except (TypeError, ValueError):
        return None


class AlpacaBudgetCoordinator:
    """Offline cross-process rate/error budget coordinator (flock + SQLite BEGIN IMMEDIATE)."""

    def __init__(
        self,
        db_path: Path | str,
        *,
        rpm_limit: int = 200,
        headroom_pct: float = 0.30,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.lock_path = self.db_path.with_suffix(self.db_path.suffix + ".lock")
        if rpm_limit <= 0 or not (0.0 <= headroom_pct < 1.0):
            raise ValueError("invalid rpm_limit or headroom_pct")
        self.rpm_limit = int(rpm_limit)
        self.headroom_pct = float(headroom_pct)
        self.effective_rpm = max(1, int(self.rpm_limit * (1.0 - self.headroom_pct)))
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with open(self.lock_path, "a+") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                with closing(self._connect()) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(
                        """CREATE TABLE IF NOT EXISTS budget_state (
                            id INTEGER PRIMARY KEY CHECK (id = 1),
                            global_halt_reason TEXT,
                            cooldown_until REAL NOT NULL DEFAULT 0
                        )"""
                    )
                    conn.execute("CREATE TABLE IF NOT EXISTS request_times (ts REAL NOT NULL)")
                    conn.execute(
                        "INSERT OR IGNORE INTO budget_state (id, global_halt_reason, cooldown_until) VALUES (1, NULL, 0)"
                    )
                    conn.execute("COMMIT")
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def state(self) -> dict:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT global_halt_reason, cooldown_until FROM budget_state WHERE id = 1").fetchone()
            return {
                "global_halt_reason": row["global_halt_reason"],
                "cooldown_until": float(row["cooldown_until"]),
                "effective_rpm": self.effective_rpm,
            }

    def clear_halt(self) -> dict:
        """Explicit operator recovery: clear global_halt_reason and cooldown_until."""
        with open(self.lock_path, "a+") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                with closing(self._connect()) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(
                        "UPDATE budget_state SET global_halt_reason = NULL, cooldown_until = 0 WHERE id = 1"
                    )
                    conn.execute("COMMIT")
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        return self.state()

    @contextmanager
    def live_request(self, timeout: float):
        """Keep the optional optimizer interlock through HTTP completion, not just reservation."""
        path = self.db_path.with_suffix(".access.json")
        try:
            proof = json.loads(path.read_text(encoding="utf-8"))
            guarded = proof["mode"] == "optimizer_exclusive_window"
        except (OSError, ValueError, TypeError, KeyError):
            raise Unverified("BUDGET_BLOCKED:ACCOUNT_BUDGET_UNVERIFIED") from None
        if not guarded:
            yield self.acquire(live_timeout=timeout)
            return

        # The pinned optimization loop owns LOCK_EX for its whole run. Never create
        # a missing lock or database: a new inode would give false exclusivity.
        try:
            directory = Path(proof["optimizer_dir"]).resolve(strict=True)
            if str(directory) != proof["optimizer_dir"]:
                raise ValueError("noncanonical optimizer path")
            lock = (directory / "loop.lock").open("rb")
        except (OSError, ValueError, TypeError, KeyError, RuntimeError):
            raise Unverified("BUDGET_BLOCKED:OPTIMIZER_UNVERIFIED") from None
        with lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Unverified("BUDGET_BLOCKED:OPTIMIZER_ACTIVE") from None
            try:
                uri = (directory / "loop.sqlite3").as_uri() + "?mode=ro"
                with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
                    db.execute("PRAGMA trusted_schema=OFF")
                    now = time.time()
                    busy = db.execute(
                        "SELECT 1 FROM requests WHERE at IS NULL OR at >= ? OR retry > ? LIMIT 1",
                        (now - 60, now),
                    ).fetchone()
            except sqlite3.Error:
                raise Unverified("BUDGET_BLOCKED:OPTIMIZER_UNVERIFIED") from None
            if busy:
                raise Unverified("BUDGET_BLOCKED:OPTIMIZER_RECENT_OR_COOLDOWN")
            yield self._acquire(live_timeout=timeout, guarded_dir=str(directory))

    def _access_valid(self, now: float, timeout: float, guarded_dir: str | None = None) -> bool:
        # Local operator evidence, not an inference from a historical HTTP success.
        try:
            path = self.db_path.with_suffix(".access.json")
            proof = json.loads(path.read_text(encoding="utf-8"))
            start = aware(datetime.fromisoformat(proof["start"])).timestamp()
            end = aware(datetime.fromisoformat(proof["end"])).timestamp()
            if guarded_dir is None:
                valid_mode = proof["mode"] in ("all_clients_shared", "exclusive_window")
            else:
                valid_mode = (proof["mode"] == "optimizer_exclusive_window"
                              and proof["optimizer_dir"] == guarded_dir)
            return (proof["database"] == str(self.db_path.resolve())
                    and valid_mode
                    and proof["prior_requests_drained"] is True
                    and type(proof["rpm"]) is int and 0 < proof["rpm"] <= 200
                    and self.effective_rpm * 10 <= proof["rpm"] * 7
                    and start <= now < now + timeout <= end)
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return False

    def acquire(self, *, now_epoch: float | None = None, live_timeout: float | None = None) -> tuple[bool, str]:
        return self._acquire(now_epoch=now_epoch, live_timeout=live_timeout)

    def _acquire(self, *, now_epoch: float | None = None, live_timeout: float | None = None,
                 guarded_dir: str | None = None) -> tuple[bool, str]:
        with open(self.lock_path, "a+") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                with closing(self._connect()) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    now = time.time() if now_epoch is None or live_timeout is not None else float(now_epoch)
                    if live_timeout is not None and not self._access_valid(now, live_timeout, guarded_dir):
                        conn.rollback()
                        return False, "ACCOUNT_BUDGET_UNVERIFIED"
                    row = conn.execute(
                        "SELECT global_halt_reason, cooldown_until FROM budget_state WHERE id = 1"
                    ).fetchone()
                    if row["global_halt_reason"]:
                        conn.execute("ROLLBACK")
                        return False, str(row["global_halt_reason"])
                    if now < float(row["cooldown_until"]):
                        conn.execute("ROLLBACK")
                        return False, "COOLDOWN_ACTIVE"
                    conn.execute("DELETE FROM request_times WHERE ts <= ?", (now - 60,))
                    used, last = conn.execute("SELECT COUNT(*), MAX(ts) FROM request_times").fetchone()
                    if last is not None and last > now:
                        conn.execute("ROLLBACK")
                        return False, "BUDGET_CLOCK_REGRESSION"
                    if used >= self.effective_rpm:
                        conn.execute("ROLLBACK")
                        return False, "RPM_BUDGET_EXHAUSTED"
                    conn.execute("INSERT INTO request_times VALUES (?)", (now,))
                    conn.execute("COMMIT")
                    return True, "ACQUIRED"
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def record_response(
        self,
        status_code: int,
        retry_after: str | int | None = None,
        *,
        now_epoch: float | None = None,
    ) -> str:
        now = time.time() if now_epoch is None else float(now_epoch)
        with open(self.lock_path, "a+") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                with closing(self._connect()) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    if status_code in (401, 403):
                        reason = f"HTTP_{status_code}_AUTH_HALT"
                        conn.execute(
                            "UPDATE budget_state SET global_halt_reason = ? WHERE id = 1", (reason,)
                        )
                        conn.execute("COMMIT")
                        return reason
                    if status_code == 429:
                        until = parse_retry_after(retry_after, now)
                        if until is None:
                            reason = "HTTP_429_MISSING_RETRY_AFTER"
                            conn.execute(
                                "UPDATE budget_state SET global_halt_reason = ? WHERE id = 1", (reason,)
                            )
                            conn.execute("COMMIT")
                            return reason
                        conn.execute(
                            "UPDATE budget_state SET cooldown_until = MAX(cooldown_until, ?) WHERE id = 1",
                            (until,),
                        )
                        conn.execute("COMMIT")
                        return "COOLDOWN_SET"
                    conn.execute("COMMIT")
                    return "OK"
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
