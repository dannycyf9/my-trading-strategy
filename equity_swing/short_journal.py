"""Offline event replay for the two independent short observation paths."""
from __future__ import annotations

from contextlib import closing
from dataclasses import fields
from datetime import date, datetime
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from .calendar import CALENDAR_SHA256
from .data import Bar, ET, Session
from .execution import Costs
from .journal import canonical
from .short_obs import ShortIntent, ShortObservationBook, VWAPBar, SHORT_LEDGER
from .snapshot import Revision, Source, Unverified, aware

_TYPES = {cls.__name__: cls for cls in (ShortIntent, VWAPBar, Bar, Session, Revision, Source)}
_PATHS = ("conservative", "alternate")
_METHODS = ("enter", "settle_bar", "accrue_overnight_borrow")


def _pack(value):
    if type(value) in (str, int, bool, type(None)):
        return value
    if type(value) is Fraction:
        return ["fraction", str(value)]
    if type(value) is datetime:
        return ["timestamp", aware(value).astimezone(ET).isoformat()]
    if type(value) is date:
        return ["date", value.isoformat()]
    if type(value) in _TYPES.values():
        return [type(value).__name__, [_pack(getattr(value, f.name)) for f in fields(value)]]
    if type(value) is dict and all(type(k) is str for k in value):
        return ["dict", {k: _pack(v) for k, v in value.items()}]
    if type(value) in (list, tuple, set, frozenset):
        items = sorted(value) if isinstance(value, (set, frozenset)) else value
        return ["tuple", [_pack(v) for v in items]]
    raise ValueError("unsupported short replay input")


def _unpack(value):
    if type(value) in (str, int, bool, type(None)):
        return value
    kind, payload = value
    if kind == "timestamp":
        return aware(datetime.fromisoformat(payload)).astimezone(ET)
    if kind == "date":
        return date.fromisoformat(payload)
    if kind == "fraction":
        return Fraction(payload)
    if kind == "dict":
        return {k: _unpack(v) for k, v in payload.items()}
    if kind == "tuple":
        return tuple(_unpack(v) for v in payload)
    return _TYPES[kind](*(_unpack(v) for v in payload))


class ShortReplay:
    """Each command commits the two paths together. Reopen by replaying verified inputs."""

    def __init__(self, path: Path, run_id: str, costs: Costs):
        self.path = Path(path)
        self.run_id = run_id
        self.costs = costs
        if self.path.name != "short_obs.sqlite3":
            raise ValueError("dedicated short_obs.sqlite3 required")
        self.config = canonical([SHORT_LEDGER, "v1", run_id, costs.bps, str(costs.fee_per_share), CALENDAR_SHA256])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if tables - {"short_command", "short_head"}:
                raise ValueError("foreign ledger")
            db.execute("""CREATE TABLE IF NOT EXISTS short_command (
                run TEXT, seq INTEGER, key TEXT, body TEXT, digest TEXT,
                PRIMARY KEY(run,seq), UNIQUE(run,key))""")
            db.execute("""CREATE TABLE IF NOT EXISTS short_head (
                run TEXT PRIMARY KEY, config TEXT, seq INTEGER, digest TEXT)""")
            if not db.execute("SELECT 1 FROM short_head WHERE run=?", (run_id,)).fetchone():
                db.execute("INSERT INTO short_head VALUES(?,?,0,'')", (run_id, self.config))
            self._restore(db)

    def _restore(self, db):
        self.books = {path: ShortObservationBook(self.run_id, self.costs, path=path) for path in _PATHS}
        self.seq, self.digest = 0, ""
        for seq, key, body, digest in db.execute(
                "SELECT seq,key,body,digest FROM short_command WHERE run=? ORDER BY seq", (self.run_id,)):
            if seq != self.seq + 1 or self._hash(key, body) != digest:
                raise ValueError("damaged short replay")
            self._apply(body)
            self.seq, self.digest = seq, digest
        self._verify_head(db)

    def _verify_head(self, db):
        head = db.execute("SELECT config,seq,digest FROM short_head WHERE run=?", (self.run_id,)).fetchone()
        if head != (self.config, self.seq, self.digest):
            raise ValueError("stale or damaged short head")

    def _hash(self, key, body):
        return sha256(canonical([self.config, self.digest, self.seq + 1, key, body]).encode()).hexdigest()

    def _apply(self, body):
        method, args, kwargs = _unpack(json.loads(body))
        if method == "borrow_blocked":
            for book in self.books.values():
                book.borrow_blocked = True
            return
        if method not in _METHODS:
            raise ValueError("unsupported observation command")
        for book in self.books.values():
            getattr(book, method)(*args, **kwargs)

    def record(self, key: str, method: str, *args, **kwargs) -> bool:
        if not key or not isinstance(key, str) or key.startswith("fault/") or method not in _METHODS:
            raise ValueError("command key required")
        body = canonical(_pack((method, args, kwargs)))
        with closing(sqlite3.connect(self.path)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                self._verify_head(db)
                prior = db.execute("SELECT body FROM short_command WHERE run=? AND key=?",
                                   (self.run_id, key)).fetchone()
                if prior:
                    if prior != (body,):
                        raise Unverified("CONFLICTING_SHORT_RETRY")
                    db.rollback()
                    return False
                fault = None
                try:
                    self._apply(body)
                except Unverified as exc:
                    if str(exc) not in ("MISSING_BORROW_MARK", "MISSING_SHORT_SMA10"):
                        raise
                    # Roll back both paths in memory, then persist only a safety lock.
                    self._restore(db)
                    key = f"fault/{self.seq + 1}"
                    body = canonical(_pack(("borrow_blocked", (), {})))
                    self._apply(body)
                    fault = exc
                digest = self._hash(key, body)
                db.execute("INSERT INTO short_command VALUES(?,?,?,?,?)",
                           (self.run_id, self.seq + 1, key, body, digest))
                db.execute("UPDATE short_head SET seq=?,digest=? WHERE run=?",
                           (self.seq + 1, digest, self.run_id))
                db.commit()
                self.seq += 1
                self.digest = digest
                if fault is not None:
                    raise fault
                return True
            except BaseException:
                db.rollback()
                self._restore(db)
                raise
