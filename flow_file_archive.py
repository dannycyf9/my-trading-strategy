"""Local-only Nightwatch daily Parquet catalog and retrospective trade reader."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from typing import Iterator
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
DEFAULT_ROOT = Path("state/research")
TABLE = """
CREATE TABLE IF NOT EXISTS flow_files (
    session_date_et TEXT PRIMARY KEY, rel_path TEXT NOT NULL UNIQUE,
    version TEXT NOT NULL, sha256 TEXT NOT NULL, byte_size INTEGER NOT NULL,
    record_count INTEGER NOT NULL, min_event_at_utc TEXT NOT NULL,
    max_event_at_utc TEXT NOT NULL, verified_at_utc TEXT NOT NULL,
    file_identity TEXT NOT NULL
)"""


def _utc(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("explicit timezone required")
    return value.astimezone(timezone.utc)


def _file(root: Path, day: str) -> Path:
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("expected YYYY-MM-DD")
    folder = root / "flow_files"
    if folder.is_symlink():
        raise ValueError("unexpected symlink")
    return folder / (day + ".parquet")


def _identity(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing or unsafe file")
    s = path.stat()
    return f"{s.st_dev}:{s.st_ino}:{s.st_size}:{s.st_mtime_ns}:{s.st_ctime_ns}"


def _receipt(path: Path) -> tuple[dict, str]:
    side = path.with_suffix(".json")
    _identity(side)
    data = json.loads(side.read_bytes())
    if (not isinstance(data, dict) or data.get("state") != "verified"
            or data.get("date") != path.stem
            or not re.fullmatch(r"v[1-9][0-9]*-[0-9a-f]{64}", str(data.get("version")))
            or not re.fullmatch(r"[0-9a-f]{64}", str(data.get("sha256")))
            or any(type(data.get(k)) is not int or data[k] <= 0 for k in ("bytes", "rows"))
            or data["bytes"] != path.stat().st_size):
        raise ValueError("invalid or incomplete receipt")
    verified = _utc(datetime.fromisoformat(data["verified"]))
    if verified > datetime.now(timezone.utc):
        raise ValueError("future receipt")
    return data, verified.isoformat()


def _metadata(path: Path, rec: dict, verified: str) -> tuple[str, str]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != rec["sha256"]:
            raise ValueError("SHA-256 mismatch")
        stream.seek(0)
        with pq.ParquetFile(stream) as f:
            schema = f.schema_arrow
            if (len(set(schema.names)) != len(schema.names)
                    or not {"ticker", "contract_symbol", "occurred_at", "canceled",
                            "contracts", "price_usd"} <= set(schema.names)
                    or schema.field("occurred_at").type != pa.timestamp("us", tz="UTC")
                    or any(not pa.types.is_string(schema.field(k).type)
                           for k in ("ticker", "contract_symbol"))
                    or f.metadata.num_rows != rec["rows"]):
                raise ValueError("unexpected columns or row count")
            groups = [f.metadata.row_group(i) for i in range(f.num_row_groups)]
            idx = schema.get_field_index("occurred_at")
            stats = [g.column(idx).statistics for g in groups]
            if (sum(g.num_rows for g in groups) != rec["rows"]
                    or any(not s or not s.has_min_max or s.null_count != 0 for s in stats)):
                raise ValueError("invalid row group metadata")
            first, last = min(s.min for s in stats), max(s.max for s in stats)
            if (any(t.astimezone(ET).date().isoformat() != path.stem for t in (first, last))
                    or last > datetime.fromisoformat(verified)):
                raise ValueError("unexpected session or verification time")
            return first.isoformat(), last.isoformat()


def _match(row: sqlite3.Row, path: Path, rec: dict, verified: str) -> bool:
    return (row["rel_path"] == "flow_files/" + path.name
            and row["version"] == rec["version"] and row["sha256"] == rec["sha256"]
            and row["record_count"] == rec["rows"] and row["byte_size"] == rec["bytes"]
            and row["verified_at_utc"] == verified)


def check_current(root: Path, row: sqlite3.Row) -> Path:
    """Cheap read-only freshness check against the last hash-verified file."""
    path = _file(root, row["session_date_et"])
    rec, verified = _receipt(path)
    if not _match(row, path, rec, verified) or row["file_identity"] != _identity(path):
        raise ValueError("stale Flow file, revalidate before reading")
    return path


def _register(db: sqlite3.Connection, root: Path, day: str) -> str:
    path = _file(root, day)
    identity = _identity(path)
    rec, verified = _receipt(path)
    sql = "SELECT * FROM flow_files WHERE session_date_et=?"
    row = db.execute(sql, (day,)).fetchone()
    if row:
        if not _match(row, path, rec, verified):
            raise ValueError("conflicting version or receipt")
        if row["file_identity"] == identity:
            return "unchanged"
    # Hash and validate outside the write transaction, including during live capture.
    first, last = _metadata(path, rec, verified)
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(sql, (day,)).fetchone()
        if identity != _identity(path) or (rec, verified) != _receipt(path):
            raise ValueError("file changed during verification")
        if row:
            if not _match(row, path, rec, verified):
                raise ValueError("conflicting concurrent registration")
            db.execute("UPDATE flow_files SET file_identity=? WHERE session_date_et=?", (identity, day))
        else:
            db.execute("""INSERT INTO flow_files
                (session_date_et,rel_path,version,sha256,byte_size,record_count,
                 min_event_at_utc,max_event_at_utc,verified_at_utc,file_identity)
                VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (day, "flow_files/" + path.name, rec["version"], rec["sha256"],
                 rec["bytes"], rec["rows"], first, last, verified, identity))
    return "registered"


def sync(root: Path = DEFAULT_ROOT, day: str | None = None) -> dict:
    """Register complete downloads only. Never migrate the live archive or fetch data."""
    result = {"registered": [], "unchanged": [], "errors": {}}
    with closing(sqlite3.connect((root / "index.sqlite3").resolve().as_uri() + "?mode=rw",
                                 uri=True, timeout=15)) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='shards'").fetchone():
            raise ValueError("expected existing research archive")
        db.execute(TABLE)
        if day is None:
            days = {p.stem for p in (root / "flow_files").glob("*.parquet")}
            days.update(r[0] for r in db.execute("SELECT session_date_et FROM flow_files"))
        else:
            days = {day}
        for session in sorted(days):
            try:
                status = _register(db, root, session)
            except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
                result["errors"][session] = type(exc).__name__
            else:
                result[status].append(session)
    return result


def iter_trades(db: sqlite3.Connection, root: Path, session_date_et: str, *,
                ticker: str | None = None, contract_symbol: str | None = None,
                start_utc: datetime | None = None, end_utc: datetime | None = None,
                cutoff_utc: datetime | None = None) -> Iterator[dict]:
    """Stream retrospective trades in source order. The event interval is [start, end)."""
    row = db.execute("SELECT * FROM flow_files WHERE session_date_et=?", (session_date_et,)).fetchone()
    if not row:
        raise LookupError("no indexed Flow file for this session")
    path = check_current(root, row)
    available = datetime.fromisoformat(row["verified_at_utc"])
    if cutoff_utc is not None and _utc(cutoff_utc) < available:
        raise ValueError("Flow file was unavailable at cutoff")
    start = _utc(start_utc) if start_utc is not None else None
    end = _utc(end_utc) if end_utc is not None else None
    if start and end and start >= end:
        raise ValueError("empty or reversed interval")

    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    with pq.ParquetFile(path) as f:
        if row["file_identity"] != _identity(path):
            raise ValueError("Flow file changed while opening")
        idx = f.schema_arrow.get_field_index("occurred_at")
        for i in range(f.num_row_groups):
            stats = f.metadata.row_group(i).column(idx).statistics
            if (start and stats.max < start) or (end and stats.min >= end):
                continue
            for batch in f.iter_batches(row_groups=[i], batch_size=16384):
                for name, op, value in (("ticker", pc.equal, ticker),
                                        ("contract_symbol", pc.equal, contract_symbol),
                                        ("occurred_at", pc.greater_equal, start),
                                        ("occurred_at", pc.less, end)):
                    if value is not None:
                        batch = batch.filter(op(batch.column(name), value))
                for trade in batch.to_pylist():
                    trade.update(research_only_no_early_entry=True, verified_at_utc=available)
                    yield trade


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--research-dir", type=Path, default=DEFAULT_ROOT)
    parser.add_argument("--day", help="one ET session, YYYY-MM-DD (default: reconcile all)")
    args = parser.parse_args()
    result = sync(args.research_dir, args.day)
    print(json.dumps({**result, "unchanged": len(result["unchanged"])}))
    return int(bool(result["errors"]))


if __name__ == "__main__":
    raise SystemExit(main())
