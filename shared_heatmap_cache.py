"""Unified local SQLite cache for Nightwatch Heatmap snapshots and live matrices.

Eliminates duplicate REST calls across the 4 live processes (`market_monitor`,
`gex_buyer_monitor`, `flow_monitor`, `spx_pulse_desk` UI) while keeping completed
5-minute bucket causality strictly enforced and `/snapshot` data isolated from
`/live` data.
"""

from __future__ import annotations

import contextlib
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
UTC = timezone.utc

DEFAULT_SHARED_CACHE_DB = Path(__file__).resolve().parent / "state" / "shared_heatmap_cache.sqlite3"


def _parse_iso_dt(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt


def latest_completed_5m_bucket(now: datetime) -> datetime:
    """Return the latest 5m bucket start whose [bucket, bucket+5m) window is complete."""
    utc_now = now.astimezone(UTC)
    floored = utc_now.replace(minute=(utc_now.minute // 5) * 5, second=0, microsecond=0)
    return floored - timedelta(minutes=5)


def _open_rw(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=10.0)
    conn.execute("PRAGMA busy_timeout=5000")
    try:
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0] or "").lower()
        if mode != "wal":
            conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.Error:
        pass
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS completed_snapshots (
            ticker TEXT NOT NULL,
            bucket_at TEXT NOT NULL,
            session_date_et TEXT NOT NULL,
            fetched_at_utc TEXT NOT NULL,
            source TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (ticker, bucket_at)
        );
        CREATE INDEX IF NOT EXISTS idx_completed_lookup
            ON completed_snapshots (ticker, session_date_et, bucket_at DESC);

        CREATE TABLE IF NOT EXISTS live_matrices (
            ticker TEXT NOT NULL,
            metric TEXT NOT NULL,
            session_date_et TEXT NOT NULL,
            fetched_at_utc TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (ticker, metric, session_date_et)
        );
        """
    )
    return conn


def _open_ro(db_path: Path) -> sqlite3.Connection | None:
    if not db_path.is_file():
        return None
    try:
        conn = sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True, timeout=5.0)
        conn.execute("PRAGMA busy_timeout=3000")
        return conn
    except sqlite3.Error:
        return None


def validate_completed_snapshot(
    ticker: str,
    payload: Any,
    now: datetime,
    *,
    session_date_et: str | None = None,
    max_age_sec: float | None = 360.0,
) -> tuple[bool, datetime | None, str | None]:
    """Validate strict 5m completed-bucket causality and freshness."""
    if not isinstance(payload, dict):
        return False, None, "not a dict"
    meta = payload.get("_meta")
    if isinstance(meta, dict) and meta.get("stale"):
        return False, None, "stale metadata"
    data = payload.get("data")
    if not isinstance(data, dict):
        return False, None, "missing data"
    tk = str(data.get("ticker") or "").strip().upper()
    if tk != str(ticker).strip().upper():
        return False, None, "ticker mismatch"
    bucket_dt = _parse_iso_dt(data.get("bucket_at") or data.get("generated_at"))
    if bucket_dt is None:
        return False, None, "missing timestamp"
    sess_from_ts = bucket_dt.astimezone(ET).date().isoformat()
    sess_val = str(data.get("session_date_et") or "").strip()
    if sess_val and sess_val != sess_from_ts:
        return False, None, "session_date mismatch"
    if session_date_et is not None and sess_from_ts != session_date_et:
        return False, None, "session mismatch"
    bucket_end = bucket_dt.astimezone(UTC) + timedelta(minutes=5)
    now_utc = now.astimezone(UTC)
    if bucket_end > now_utc:
        return False, None, "future or incomplete bucket"
    if max_age_sec is not None and (now_utc - bucket_end).total_seconds() > max_age_sec:
        return False, None, "stale bucket"
    cells = data.get("cells")
    if not isinstance(cells, list) or not cells:
        return False, None, "empty cells"
    return True, bucket_dt.astimezone(UTC), None


def put_completed_snapshot(
    ticker: str,
    payload: dict[str, Any],
    now: datetime,
    *,
    source: str,
    db_path: Path = DEFAULT_SHARED_CACHE_DB,
) -> bool:
    """Persist an immutable completed 5m heatmap snapshot into the shared cache."""
    ok, bucket_dt, _why = validate_completed_snapshot(ticker, payload, now, max_age_sec=None)
    if not ok or bucket_dt is None:
        return False
    tk = str(ticker).strip().upper()
    bucket_iso = bucket_dt.isoformat()
    sess = bucket_dt.astimezone(ET).date().isoformat()
    fetched_iso = now.astimezone(UTC).isoformat()
    try:
        with contextlib.closing(_open_rw(Path(db_path))) as conn:
            row = conn.execute(
                "SELECT payload_json FROM completed_snapshots WHERE ticker = ? AND bucket_at = ?",
                (tk, bucket_iso),
            ).fetchone()
            if row is not None:
                try:
                    prior = json.loads(row[0])
                except ValueError:
                    prior = None
                if isinstance(prior, dict) and prior.get("data") != payload.get("data"):
                    return False
                return True
            with conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO completed_snapshots (
                        ticker, bucket_at, session_date_et, fetched_at_utc, source, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (tk, bucket_iso, sess, fetched_iso, str(source), json.dumps(payload)),
                )
        return True
    except (sqlite3.Error, OSError, TypeError, ValueError):
        return False


def read_completed_snapshot_for_bucket(
    ticker: str,
    bucket_at: datetime,
    now: datetime,
    *,
    db_path: Path = DEFAULT_SHARED_CACHE_DB,
    exclude_source: str | None = None,
    max_age_sec: float | None = 360.0,
) -> dict[str, Any] | None:
    """Look up an exact completed 5m snapshot bucket stored by another process."""
    tk = str(ticker).strip().upper()
    target_iso = bucket_at.astimezone(UTC).isoformat()
    conn = _open_ro(Path(db_path))
    if conn is None:
        return None
    try:
        with contextlib.closing(conn):
            row = conn.execute(
                "SELECT source, payload_json FROM completed_snapshots WHERE ticker = ? AND bucket_at = ?",
                (tk, target_iso),
            ).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    src, raw_json = str(row[0]), row[1]
    if exclude_source is not None and src == exclude_source:
        return None
    try:
        payload = json.loads(raw_json)
    except ValueError:
        return None
    ok, _bdt, _why = validate_completed_snapshot(tk, payload, now, max_age_sec=max_age_sec)
    return payload if ok else None


def read_latest_completed_snapshot(
    ticker: str,
    session_date_et: str,
    now: datetime,
    *,
    max_age_sec: float | None = 360.0,
    shared_db: Path = DEFAULT_SHARED_CACHE_DB,
    gex_db: Path | None = None,
    mm_db: Path | None = None,
    exclude_source: str | None = None,
) -> tuple[dict[str, Any], str, str] | None:
    """Return the freshest valid completed 5m snapshot across local SQLite stores."""
    tk = str(ticker).strip().upper()
    best: tuple[datetime, dict[str, Any], str, str] | None = None

    def _consider(raw_json: str, origin: str) -> None:
        nonlocal best
        try:
            payload = json.loads(raw_json)
        except ValueError:
            return
        ok, bdt, _why = validate_completed_snapshot(
            tk,
            payload,
            now,
            session_date_et=session_date_et,
            max_age_sec=max_age_sec,
        )
        if not ok or bdt is None:
            return
        if best is None or bdt > best[0]:
            best = (bdt, payload, bdt.isoformat(), origin)

    s_conn = _open_ro(Path(shared_db))
    if s_conn is not None:
        try:
            with contextlib.closing(s_conn):
                rows = s_conn.execute(
                    "SELECT source, payload_json FROM completed_snapshots "
                    "WHERE ticker = ? AND session_date_et = ? ORDER BY bucket_at DESC LIMIT 8",
                    (tk, session_date_et),
                ).fetchall()
            for src, raw_json in rows:
                if exclude_source is not None and str(src) == exclude_source:
                    continue
                _consider(str(raw_json), f"shared:{src}")
        except sqlite3.Error:
            pass

    if tk == "SPX" and mm_db is not None:
        m_conn = _open_ro(Path(mm_db))
        if m_conn is not None:
            try:
                with contextlib.closing(m_conn):
                    rows = m_conn.execute(
                        "SELECT payload FROM snapshots WHERE session_date_et = ? ORDER BY bucket_at DESC LIMIT 8",
                        (session_date_et,),
                    ).fetchall()
                for (raw_json,) in rows:
                    _consider(str(raw_json), "market_monitor")
            except sqlite3.Error:
                pass

    if gex_db is not None:
        g_conn = _open_ro(Path(gex_db))
        if g_conn is not None:
            try:
                with contextlib.closing(g_conn):
                    rows = g_conn.execute(
                        "SELECT payload FROM snapshots WHERE ticker = ? AND session_date_et = ? "
                        "ORDER BY bucket_at DESC LIMIT 8",
                        (tk, session_date_et),
                    ).fetchall()
                for (raw_json,) in rows:
                    _consider(str(raw_json), "gex_buyer")
            except sqlite3.Error:
                pass

    if best is None:
        return None
    return best[1], best[2], best[3]


def put_live_matrix(
    ticker: str,
    metric: str,
    session_date_et: str,
    data: dict[str, Any],
    now: datetime,
    *,
    db_path: Path = DEFAULT_SHARED_CACHE_DB,
) -> bool:
    """Persist a `/live` ragged GEX/VEX matrix separately from completed 5m snapshots."""
    if not isinstance(data, dict) or not data.get("expirations"):
        return False
    tk = str(ticker).strip().upper()
    m = "vex" if str(metric).strip().lower() == "vex" else "gex"
    fetched_iso = now.astimezone(UTC).isoformat()
    try:
        with contextlib.closing(_open_rw(Path(db_path))) as conn, conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO live_matrices (
                    ticker, metric, session_date_et, fetched_at_utc, payload_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (tk, m, str(session_date_et), fetched_iso, json.dumps(data)),
            )
        return True
    except (sqlite3.Error, OSError, TypeError, ValueError):
        return False


def read_live_matrix(
    ticker: str,
    metric: str,
    session_date_et: str,
    now: datetime,
    *,
    max_age_sec: float | None = 300.0,
    db_path: Path = DEFAULT_SHARED_CACHE_DB,
) -> dict[str, Any] | None:
    """Read cached `/live` ragged matrix if still within TTL."""
    tk = str(ticker).strip().upper()
    m = "vex" if str(metric).strip().lower() == "vex" else "gex"
    conn = _open_ro(Path(db_path))
    if conn is None:
        return None
    try:
        with contextlib.closing(conn):
            row = conn.execute(
                "SELECT fetched_at_utc, payload_json FROM live_matrices "
                "WHERE ticker = ? AND metric = ? AND session_date_et = ?",
                (tk, m, str(session_date_et)),
            ).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    fetched_dt = _parse_iso_dt(row[0])
    if fetched_dt is None:
        return None
    age = (now.astimezone(UTC) - fetched_dt.astimezone(UTC)).total_seconds()
    if age < -5.0 or (max_age_sec is not None and age > max_age_sec):
        return None
    try:
        data = json.loads(row[1])
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def snapshot_payload_to_heatmap_data(payload: dict[str, Any]) -> dict[str, Any]:
    """Convert a completed `/snapshot` payload into `format_heatmap_grid()` ragged matrix format."""
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        return {}
    cells = data.get("cells")
    if not isinstance(cells, list) or not cells:
        return {}

    by_exp: dict[str, list[tuple[float, float]]] = {}
    for cell in cells:
        if not isinstance(cell, dict):
            continue
        exp = str(cell.get("expiration") or "").strip()
        k_raw = cell.get("strike_usd")
        v_raw = cell.get("net_dealer_gex_usd")
        if v_raw is None:
            v_raw = cell.get("net_usd") if cell.get("net_usd") is not None else cell.get("net_gex_usd")
        if not exp or k_raw is None or v_raw is None:
            continue
        try:
            k_f = float(k_raw)
            v_f = float(v_raw)
        except (TypeError, ValueError):
            continue
        by_exp.setdefault(exp, []).append((k_f, v_f))

    if not by_exp:
        return {}

    ordered_exps = [str(e) for e in (data.get("expirations") or []) if str(e) in by_exp]
    for exp in sorted(by_exp):
        if exp not in ordered_exps:
            ordered_exps.append(exp)

    strikes_usd: list[list[float]] = []
    net_usd: list[list[float]] = []
    for exp in ordered_exps:
        pairs = sorted(by_exp[exp], key=lambda item: item[0])
        strikes_usd.append([p[0] for p in pairs])
        net_usd.append([p[1] for p in pairs])

    return {
        "ticker": data.get("ticker"),
        "metric": "gex",
        "session_date_et": data.get("session_date_et"),
        "spot_usd": data.get("spot_usd"),
        "generated_at": data.get("bucket_at") or data.get("generated_at"),
        "expirations": ordered_exps,
        "strikes_usd": strikes_usd,
        "net_usd": net_usd,
    }
