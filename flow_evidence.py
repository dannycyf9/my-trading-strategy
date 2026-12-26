"""Passive Flow inputs. The monitor only enqueues data it has already consumed."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import sys
import zlib

import research_archive as ra
from flow_strategy import parse_ts_tz

IDENTITY = ("position_id", "ledger", "aggregate_id", "strategy_version",
            "contract_symbol", "ticker", "quantity", "session_date_et")


def utc_now():
    return datetime.now(timezone.utc)


def _utc(value):
    stamp = parse_ts_tz(value)
    if stamp is None:
        raise ValueError("invalid_evidence_time")
    return stamp.astimezone(timezone.utc)


def _payload_bucket_at(payload):
    data = payload.get("data", payload)
    if not isinstance(data, dict):
        raise ValueError("heatmap_invalid_payload")
    raw = data.get("bucket_at")
    if raw is None:
        raw = data.get("generated_at")
    if raw is None:
        raise ValueError("heatmap_missing_bucket_at")
    return _utc(raw).isoformat()


def _snapshot_key(ticker, ref):
    # Bind the particular Flow acquisition, including independent reads of a revised bucket.
    return f"flow_heatmap_5m:{ticker}:{ref['bucket_at']}:{ref['received_at_utc']}:{ref['snapshot_hash']}"


def snapshot(tap, ticker, session, payload, receipt, decision):
    """Cache hits retain the original Flow receipt, never the start of a scan."""
    if tap is None or not payload or not receipt:
        return None
    try:
        source, received, memory = receipt
        source = source.strip().lower()
        bucket = _payload_bucket_at(payload)
        ref = dict(bucket_at=bucket, snapshot_hash=ra._content_hash(payload), source=source,
                   received_at_utc=received.isoformat(), memory_hit=memory,
                   gex_decided_at_utc=decision.isoformat())
        key = _snapshot_key(ticker, ref)
        # Re-offering an identical receipt is idempotent and can heal a dropped enqueue.
        queued = tap.tap_record(record_key=key, dataset="flow_heatmap_5m",
                                session_date_et=session, ticker=ticker, event_at_utc=bucket,
                                received_at_utc=ref["received_at_utc"], payload=payload,
                                metadata={"source": source, "schema": 1})
        return dict(ref, record_key=key, queued=bool(queued))
    except Exception as exc:
        # An observation failure must never affect execution or trigger a refetch.
        print(
            json.dumps(
                {
                    "status": "FLOW_EVIDENCE_SNAPSHOT_ERROR",
                    "ticker": str(ticker),
                    "error": f"{type(exc).__name__}: {exc}",
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return None


def trade(tap, row, leg, quotes, ref=None):
    """Link a committed simulated fill to its exact source quote, without changing the book."""
    if tap is None:
        return False
    try:
        symbol = row["contract_symbol"]
        quote = quotes[symbol]
        receipt = quotes.receipts[symbol]
        at = _utc(row["opened_at" if leg == "entry" else "closed_at"])
        data = {k: row[k] for k in IDENTITY}
        data.update(schema=1, decision_at_utc=at.isoformat(),
                    quote_received_at_utc=receipt.isoformat(),
                    quote={k: quote.get(k) for k in ("contract_symbol", "quoted_at", "bid_usd", "ask_usd")})
        if leg == "entry":
            data["snapshot"] = ref
        dataset = f"flow_{leg}_evidence"
        return bool(tap.tap_record(
            dataset=dataset, record_key=f"{dataset}:{row['position_id']}", ticker=row["ticker"],
            session_date_et=at.astimezone(ra.ET).date().isoformat(),
            event_at_utc=at.isoformat(), received_at_utc=at.isoformat(),
            payload=data, metadata={"source": "flow_monitor", "schema": 1}))
    except Exception:
        return False


def skipped_scan(tap, at, reason):
    """A scheduling observation can explain a gap but cannot prove a completed scan."""
    stamp = at.astimezone(timezone.utc).isoformat()
    try:
        return tap.tap_decision(audit_id=f"flow_skipped:{stamp}", engine="flow_monitor",
                                session_date_et=at.date().isoformat(), ticker="MULTI",
                                decided_at_utc=stamp, status="FLOW_SCAN_SKIPPED", payload={"reason": reason})
    except Exception:
        return False


class Reader:
    """Read only the referenced Tier 2 versions. Never substitute the latest cache value."""

    def __init__(self, db, root, cutoff, decision_log=None):
        self.db, self.root, self.cutoff = db, Path(root).resolve(), cutoff
        self.expected = set()
        # The existing local decision log is an independent witness even if the
        # archive index or an entire scan was lost. Never use it to reconstruct prices.
        if decision_log and decision_log.is_file():
            with decision_log.open("rb") as stream:
                for line in stream:
                    if b'"entry_evidence_queued"' not in line:
                        continue
                    decision = json.loads(line)
                    if _utc(decision["entry_decision_at_utc"]) <= cutoff:
                        self.expected.add(decision["position_id"])
        self.has_scans = db is not None and bool(db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_audit'").fetchone())
        if self.has_scans:
            for stamp, raw in db.execute(
                    "SELECT decided_at_utc,payload_json FROM decision_audit WHERE engine='flow_monitor' "
                    "AND status='FLOW_SCAN' AND session_date_et<=? AND payload_json LIKE '%flow_evidence_ids%'",
                    (cutoff.astimezone(ra.ET).date().isoformat(),)):
                if _utc(stamp) <= cutoff:
                    ids = json.loads(raw)["flow_evidence_ids"]
                    if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids):
                        raise ValueError("invalid_scan_ids")
                    self.expected.update(ids)

    def coverage(self, day):
        """Report actual scan coverage. Never synthesize scans or certify a zero day."""
        from bar_history import session_bounds
        from trade_review_data import ResearchIndexReader

        try:
            start, end = session_bounds(day)
        except ValueError:
            return {"status": "NON_TRADING_DAY"}
        expected = int((end - start).total_seconds()) // 300
        if not self.has_scans:
            return dict(status="UNAVAILABLE", expected=expected)
        seen, skipped = set(), Counter()
        try:
            for stamp, status, payload in self.db.execute(
                    "SELECT decided_at_utc,status,payload_json FROM decision_audit WHERE engine='flow_monitor' "
                    "AND session_date_et=? AND status IN ('FLOW_SCAN','FLOW_SCAN_SKIPPED')", (day,)):
                at = _utc(stamp)
                if start <= at < end and at <= self.cutoff:
                    if status == "FLOW_SCAN":
                        seen.add(int(at.timestamp()) // 300)
                    else:
                        skipped[json.loads(payload)["reason"]] += 1
            with closing(ResearchIndexReader(self.root)) as reader:
                gap = reader.has_archive_gap_in_window(
                    dataset="decision", ticker="MULTI", session_date_et=day,
                    start_utc=start, end_utc=end, cutoff_utc=self.cutoff)
                lost = reader.has_archive_gap_in_window(
                    dataset="flow_heatmap_5m", datasets=("flow_heatmap_5m", "flow_entry_evidence", "flow_exit_evidence"),
                    session_date_et=day, start_utc=start, end_utc=end, cutoff_utc=self.cutoff)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
            return dict(status="UNAVAILABLE", expected=expected)
        complete = len(seen) == expected and self.cutoff >= end and gap is False and lost is False
        return dict(status="COVERED" if complete else "INCOMPLETE", observed=len(seen), expected=expected,
                    decision_gap=gap, evidence_gap=lost, skipped_cycles=dict(skipped))

    def _record(self, key, dataset, *, cutoff=None):
        if self.db is None:
            return None
        cutoff = self.cutoff if cutoff is None else min(self.cutoff, cutoff)
        # Legacy indexes may contain only GEX receipts. No inference for a broken explicit link.
        hits = self.db.execute("SELECT received_at_utc FROM records WHERE record_key=?", (key,)).fetchall()
        if not any(_utc(r[0]) <= cutoff for r in hits):
            return None
        rows = self.db.execute(
            "SELECT r.*,s.rel_path,s.sha256,s.state,s.storage_format FROM records r LEFT JOIN shards s "
            "ON r.shard_id=s.shard_id WHERE r.record_key=?", (key,))
        versions = [r for r in rows if _utc(r["received_at_utc"]) <= cutoff]
        if len(versions) != 1 or versions[0]["version"] != 1:
            raise ValueError("flow_evidence_revision")
        row = versions[0]
        path = (self.root / row["rel_path"]).resolve()
        if (row["state"] != "COMPLETE" or row["dataset"] != dataset or row["line_index"] < 0
                or not path.is_relative_to(self.root / "shards") or ra._file_sha256(path) != row["sha256"]):
            raise ValueError("flow_evidence_shard_invalid")
        env = ra.read_chunk_envelopes(path, storage_format=row["storage_format"])[row["line_index"]]
        if (any(env[k] != row[k] for k in ("record_uid", "record_key", "version", "content_hash",
                                          "dataset", "ticker", "session_date_et", "received_at_utc", "event_at_utc"))
                or not isinstance(env["payload"], dict) or ra._content_hash(env["payload"]) != row["content_hash"]):
            raise ValueError("flow_evidence_hash_mismatch")
        return env

    def _leg(self, row, leg):
        dataset = f"flow_{leg}_evidence"
        env = self._record(f"{dataset}:{row['position_id']}", dataset)
        if env is None:
            return None
        data = env["payload"]
        entry = leg == "entry"
        at = _utc(row["opened_at" if entry else "closed_at"])
        quoted = _utc(row["open_quote_at" if entry else "close_quote_at"])
        quote = data["quote"]
        received = _utc(data["quote_received_at_utc"])
        if (data["schema"] != 1 or env["metadata"] != {"source": "flow_monitor", "schema": 1}
                or env["ticker"] != row["ticker"]
                or env["session_date_et"] != at.astimezone(ra.ET).date().isoformat()
                or any(data[k] != row[k] for k in IDENTITY)
                or _utc(env["received_at_utc"]) != at or _utc(env["event_at_utc"]) != at
                or _utc(data["decision_at_utc"]) != at or _utc(quote["quoted_at"]) != quoted
                or quote["contract_symbol"].strip().upper().removeprefix("O:") != row["contract_symbol"]
                or round(float(quote["bid_usd"]), 4) != row["entry_bid_usd" if entry else "exit_bid_usd"]
                or (entry and round(float(quote["ask_usd"]), 4) != row["entry_ask_usd"])):
            raise ValueError("flow_evidence_trade_mismatch")
        if not quoted <= received <= at:
            raise ValueError(f"{leg}_quote_receipt_order")
        return data

    def resolve(self, row):
        try:
            data = self._leg(row, "entry")
            if data is None:
                if row["position_id"] in self.expected or self._record(
                        f"flow_exit_evidence:{row['position_id']}", "flow_exit_evidence") is not None:
                    raise ValueError("flow_entry_evidence_missing")
                return None
            ref = data["snapshot"]
            if not ref:
                raise ValueError("flow_snapshot_link_missing")
            key = _snapshot_key(row["ticker"], ref)
            env = self._record(key, "flow_heatmap_5m")
            if env is None:
                raise ValueError("flow_snapshot_missing")
            if (ref["record_key"] != key or env["content_hash"] != ref["snapshot_hash"]
                    or env["event_at_utc"] != ref["bucket_at"] or env["ticker"] != row["ticker"]
                    or env["session_date_et"] != row["session_date_et"]
                    or env["received_at_utc"] != ref["received_at_utc"]
                    or env["metadata"] != {"source": ref["source"], "schema": 1}):
                raise ValueError("flow_snapshot_link_mismatch")
            if not (_utc(ref["received_at_utc"]) <= _utc(ref["gex_decided_at_utc"])
                    <= _utc(data["quote_received_at_utc"]) <= _utc(row["opened_at"])):
                raise ValueError("flow_snapshot_receipt_order")
            if self._leg(row, "exit") is None:
                raise ValueError("flow_exit_evidence_missing")
            return env["payload"], ref
        except (OSError, EOFError, zlib.error, ra.ResearchArchiveError, sqlite3.Error, TypeError,
                AttributeError, KeyError, IndexError, json.JSONDecodeError) as exc:
            raise ValueError("flow_evidence_unreadable") from exc
