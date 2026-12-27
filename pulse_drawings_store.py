"""Local Pulse annotations. No trading tables or connections are shared."""
from __future__ import annotations

from contextlib import closing, contextmanager
import json
import math
from pathlib import Path
import re
import sqlite3

DEFAULT_PATH = Path(__file__).resolve().parent / "state" / "pulse_workspace.sqlite3"
KINDS = (
    "horizontal_line", "trend_line", "ray", "rectangle", "vertical_line",
    "price_range", "text_note", "fib_retracement", "ohlc_snap_anchor",
)
FIB_LEVELS = (0, 0.236, 0.382, 0.5, 0.618, 0.786, 1)
DRAWING_LIMIT = 16 * 1024
LAYOUT_LIMIT = 256 * 1024


def validate_ticker(ticker):
    if not isinstance(ticker, str) or not re.fullmatch(r"[A-Z]{1,6}", ticker):
        raise ValueError("ticker must be 1-6 uppercase letters")
    return ticker


def _device(value):
    if value not in ("desktop", "mobile"):
        raise ValueError("invalid device_kind")
    return value


def _text(value, field, limit=256):
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\0" in value:
        raise ValueError(f"invalid {field}")
    _check_content(value)
    value.encode("utf-8")
    return value


def _check_content(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or re.fullmatch(
                r"(?i)api[_-]?key|authorization|password|secret|access_token|webhook_url|account_number|execution_logs?",
                key,
            ):
                raise ValueError("invalid or sensitive field")
            _check_content(key)
            _check_content(item)
    elif isinstance(value, list):
        for item in value:
            _check_content(item)
    elif isinstance(value, str) and re.search(
        r"(?i)<\s*[/!a-z?]|javascript\s*:|discord(?:app)?\.com/api/webhooks/|bearer\s+\S+", value
    ):
        raise ValueError("HTML and credentials are not allowed")


def _encode(obj, limit):
    if not isinstance(obj, dict):
        raise ValueError("expected a JSON object")
    _check_content(obj)
    raw = json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(raw.encode("utf-8")) > limit:
        raise ValueError(f"JSON exceeds {limit} bytes")
    return raw


class PulseDrawingsStore:
    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)

    @contextmanager
    def _write(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS drawings(
                ticker TEXT NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL,
                payload TEXT NOT NULL, PRIMARY KEY(ticker,id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS workspaces(
                id TEXT PRIMARY KEY, name TEXT NOT NULL, device_kind TEXT NOT NULL,
                layout TEXT NOT NULL)""")
            yield db

    def _list(self, sql, value, field):
        if not self.path.is_file():
            return []
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            return [{**row, field: json.loads(row[field])} for row in db.execute(sql, (value,))]

    def list_drawings(self, ticker):
        return self._list("SELECT * FROM drawings WHERE ticker=? ORDER BY id", validate_ticker(ticker), "payload")

    def put_drawing(self, item):
        key = _text(item.get("id"), "id")
        ticker = validate_ticker(item.get("ticker"))
        kind = item.get("kind")
        if kind not in KINDS:
            raise ValueError("invalid drawing kind")
        payload = item.get("payload")
        if kind == "fib_retracement" and isinstance(payload, dict):
            payload = {"levels": list(FIB_LEVELS), **payload}
            levels = payload["levels"]
            if not isinstance(levels, list) or not levels or not all(
                type(n) in (float, int) and math.isfinite(n) for n in levels
            ):
                raise ValueError("invalid fib levels")
        raw = _encode(payload, DRAWING_LIMIT)
        with self._write() as db:
            db.execute("INSERT OR REPLACE INTO drawings VALUES(?,?,?,?)", (ticker, key, kind, raw))
        return dict(id=key, ticker=ticker, kind=kind, payload=payload)

    def delete_drawing(self, ticker, id):
        args = validate_ticker(ticker), _text(id, "id")
        with self._write() as db:
            return bool(db.execute("DELETE FROM drawings WHERE ticker=? AND id=?", args).rowcount)

    def list_workspaces(self, device_kind):
        return self._list("SELECT * FROM workspaces WHERE device_kind=? ORDER BY id", _device(device_kind), "layout")

    def put_workspace(self, item):
        key = _text(item.get("id"), "id")
        name = _text(item.get("name"), "name")
        device = _device(item.get("device_kind"))
        raw = _encode(item.get("layout"), LAYOUT_LIMIT)
        with self._write() as db:
            db.execute("INSERT OR REPLACE INTO workspaces VALUES(?,?,?,?)", (key, name, device, raw))
        return dict(id=key, name=name, device_kind=device, layout=item["layout"])

    def delete_workspace(self, id):
        key = _text(id, "id")
        with self._write() as db:
            return bool(db.execute("DELETE FROM workspaces WHERE id=?", (key,)).rowcount)
