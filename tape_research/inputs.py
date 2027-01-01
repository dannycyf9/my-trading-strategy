"""Read verified local files only. Build a separate, content-checked replay snapshot."""
from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import asdict, replace
from datetime import date, datetime, time, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from flow_file_archive import check_current
from flow_strategy import normalize_flow_trade
from trade_review_data import ResearchIndexReader
from .rules import Quote, Signal, hours, sessions, stamp, local, gex_state

ROOT = Path("state/research")
WORK = Path("work/tape-research")
SCHEMA = pa.schema([("symbol", pa.string()), ("seen", pa.float64()), ("at", pa.float64()),
                    ("bid", pa.float64()), ("ask", pa.float64()),
                    ("bid_size", pa.int64()), ("ask_size", pa.int64())])


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def records(reader, name, day):
    rows = reader.query_records(dataset=name, session_date_et=day.isoformat(),
                                cutoff_utc=datetime.combine(day, time.max, timezone.utc),
                                latest_only=False, include_withdrawn=True)
    if reader.shard_errors:
        raise ValueError(f"incomplete archive: {name} {day}")
    reader._shard_cache.clear()
    return sorted(rows, key=lambda e: stamp(e["received_at_utc"]))


def snapshots(reader, day):
    result = defaultdict(list)
    for src in ("gex_heatmap_5m", "flow_heatmap_5m"):
        for e in records(reader, src, day):
            p = e["payload"]
            data = p.get("data", p)
            if (not data or p.get("_meta", {}).get("stale")
                    or data.get("session_date_et") != day.isoformat()):
                continue
            t = stamp(data.get("bucket_at") or data.get("generated_at"))
            result[data["ticker"]].append((t, stamp(e["received_at_utc"]), data))
    return result


def poll_signals(rows):
    seen = set()
    for e in rows:
        p = e["payload"]
        recv = stamp(e["received_at_utc"])
        f = normalize_flow_trade(p, local(recv))
        if not f or f.aggregate_id in seen:
            continue
        seen.add(f.aggregate_id)
        if p.get("session_volume") is None or p.get("open_interest") is None:
            continue
        s = Signal(f.contract_symbol, f.occurred_at_et.timestamp(), recv, f.premium_usd,
                   float(p.get("underlying_price_usd") or 0),
                   int(p["session_volume"]), int(p["open_interest"]))
        if s.eligible():
            yield s


def websocket(reader, day, wanted):
    # The same chunk can contain thousands of SPX ticks. Read each relevant shard once.
    import research_archive as ra
    db = reader.conn
    sql = """SELECT st.ticker, s.rel_path, s.storage_format FROM shard_tickers st
             JOIN shards s ON st.shard_id=s.shard_id
             WHERE st.dataset='ws_option_quote' AND st.session_date_et=?
             AND st.ticker NOT LIKE 'SPX%' AND s.state IN ('COMPLETE','RECOVERED_COMPLETE')"""
    paths = {(p, fmt) for sym, p, fmt in db.execute(sql, (day.isoformat(),)) if sym in wanted}
    for rel, fmt in sorted(paths):
        full = reader.root_dir / rel
        if fmt in ("jsonl.zst", "jsonl.gz"):
            with ra._open_chunk_text_read(full, fmt) as f:
                for line in f:
                    if '"ticker":"SPXW' in line:
                        continue
                    e = json.loads(line)
                    if e["ticker"] in wanted:
                        yield e
        else:
            for e in ra.read_chunk_envelopes(full, fmt):
                if e["ticker"] in wanted:
                    yield e


def strict_quotes(reader, day, wanted, counts):
    op, cl = hours(day)
    for name in ("flow_entry_evidence", "flow_option_quote", "gex_option_quote", "ws_option_quote"):
        rows = websocket(reader, day, wanted) if name == "ws_option_quote" else records(reader, name, day)
        for e in rows:
            p = e["payload"]
            if name == "flow_entry_evidence":
                p = p["quote"]
            sym = str(p.get("contract_symbol", "")).split(":")[-1]
            if sym not in wanted or p.get("confirmed") is False:
                continue
            try:
                q = Quote(stamp(e["received_at_utc"]), stamp(p["quoted_at"]),
                          float(p["bid_usd"]), float(p["ask_usd"]), p.get("bid_size"), p.get("ask_size"))
            except (ValueError, TypeError, KeyError):
                counts["bad_quote"] += 1
                continue
            if op <= q.at <= q.seen < cl and q.valid():
                counts[name] += 1
                yield (sym, *q)


def write_quotes(path, rows):
    with pq.ParquetWriter(path, SCHEMA, compression="zstd") as writer:
        batch = []
        for row in rows:
            batch.append(row)
            if len(batch) >= 65536:
                writer.write_table(pa.Table.from_arrays(list(zip(*batch)), schema=SCHEMA))
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_arrays(list(zip(*batch)), schema=SCHEMA))


def decorate(signals, maps):
    for s in signals:
        yield replace(s, gex=gex_state(s, maps, s.seen),
                      gex_a=gex_state(s, maps, max(s.event + 300, s.seen)))


def prepare(mode, start, end, folder):
    reader = ResearchIndexReader(ROOT)
    if reader.status != "OK":
        raise ValueError(reader.status)
    folder.mkdir(parents=True, exist_ok=False)
    wanted = set()
    manifest = {"mode": mode, "start": str(start), "end": str(end), "days": {}, "files": {}}
    try:
        for day in sessions(start, end):
            ds = day.isoformat()
            counts = Counter()
            if mode == "strict":
                rows = records(reader, "flow_trades_poll", day)
                counts["poll"] = len(rows)
                signals = list(poll_signals(rows))
            else:
                from .prints import buckets, observations
                row = reader.conn.execute("SELECT * FROM flow_files WHERE session_date_et=?", (ds,)).fetchone()
                if row is None:
                    manifest["days"][ds] = {"missing": True}
                    continue
                file = check_current(ROOT, row)
                counts["source_rows"] = row["record_count"]
                counts["source_sha256"] = row["sha256"]
                signals = list(buckets(file, day))
            maps = snapshots(reader, day)
            signals = sorted(decorate(signals, maps), key=lambda s: (s.seen, s.symbol, s.event))
            counts["signals"] = len(signals)
            counts["snapshots"] = sum(map(len, maps.values()))
            wanted.update(s.symbol for s in signals)
            sf, qf = folder / (ds + ".json"), folder / (ds + ".parquet")
            sf.write_text(json.dumps([asdict(s) for s in signals], allow_nan=False))
            if mode == "strict":
                write_quotes(qf, strict_quotes(reader, day, wanted, counts))
            else:
                observations(file, day, wanted, qf, SCHEMA)
                check_current(ROOT, row)
            counts["quotes"] = pq.ParquetFile(qf).metadata.num_rows
            for f in (sf, qf):
                manifest["files"][f.name] = digest(f)
            manifest["days"][ds] = dict(counts)
            print(mode, ds, counts["signals"], counts["quotes"], flush=True)
        (folder / "manifest.json").write_text(json.dumps(manifest, indent=2))
    finally:
        reader.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["strict", "expanded"])
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--run", required=True)
    a = parser.parse_args()
    if not a.run.replace("-", "").isalnum() or a.start > a.end:
        parser.error("use a new alphanumeric run name and ordered dates")
    prepare(a.mode, a.start, a.end, WORK / a.run / a.mode)
