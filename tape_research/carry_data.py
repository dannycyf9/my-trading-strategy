"""Read-only local supplement for exit paths. No vendor or broker connections."""
from __future__ import annotations

import argparse
import csv
import json
import re
from collections import Counter
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import research_archive as archive
from flow_file_archive import check_current
from trade_review_data import ResearchIndexReader
from .inputs import WORK, ROOT, SCHEMA, digest, strict_quotes, write_quotes
from .prints import observations
from .rules import Quote, hours, stamp

SOURCES = ("flow_ws_revision", "flow_trades_poll", "flow_exit_evidence", "flow_exit_observation")
CONTRACT = re.compile(r'"contract_symbol"\s*:\s*"(?:O:)?([^"]+)"')


def cache(folder):
    m = json.loads((folder / 'manifest.json').read_text())
    for name, sha in m['files'].items():
        if Path(name).name != name or digest(folder/name) != sha:
            raise ValueError(f'Changed input {name}')
    return m


def supplemental(e, day):
    """Aggregated order NBBO lacks side timestamps. Keep separate from direct evidence."""
    p = e['payload']
    if e.get('revision_type') in ('withdraw', 'withdrawal') or p.get('withdrawn') or p.get('canceled'):
        return None
    seen = stamp(e['received_at_utc'])
    if e['dataset'] == 'flow_exit_observation':
        at = stamp(e['event_at_utc'])
        bid, ask = p.get('bid'), p.get('ask')
    elif e['dataset'] == 'flow_exit_evidence':
        q = p.get('quote') or {}
        if not q.get('quoted_at'):
            return None
        at = stamp(q['quoted_at'])
        bid, ask = q.get('bid_usd'), q.get('ask_usd')
    else:
        if p.get('kind') != 'order' or not p.get('occurred_at'):
            return None
        at = stamp(p['occurred_at'])
        if p.get('bucket_end_at'):
            seen = max(seen, stamp(p['bucket_end_at']))
        bid, ask = p.get('nbbo_bid_usd'), p.get('nbbo_ask_usd')
    if bid is None or ask is None:
        return None
    q = Quote(seen, at, float(bid), float(ask))
    op, cl = hours(day)
    if op <= at <= seen < cl and q.valid():
        return q


def scan(reader, day, wanted, kinds, counts):
    sql = """SELECT dataset,rel_path,storage_format FROM shards WHERE session_date_et=?
             AND dataset IN (?,?) AND state IN ('COMPLETE','RECOVERED_COMPLETE')"""
    for src, path, fmt in reader.conn.execute(sql, (day.isoformat(), *kinds)):
        with archive._open_chunk_text_read(ROOT/path, fmt) as stream:
            for line in stream:
                counts[src+'_rows'] += 1
                match = CONTRACT.search(line)
                if not match or match[1] not in wanted:
                    continue
                e = json.loads(line)
                sym = str(e['payload'].get('contract_symbol') or '').split(':')[-1]
                if sym not in wanted:
                    continue
                q = supplemental(e, day)
                if q:
                    counts[src+'_valid'] += 1
                    yield (sym, *q)


def prepare(run, out, reference):
    base = WORK / run
    m = {s: cache(base/s) for s in ('strict', 'expanded')}
    with reference.open(encoding='utf-8-sig') as f:
        reported = {row['symbol'] for row in csv.DictReader(f)}
    result = dict(run=run, reference=digest(reference), inputs={
        s:digest(base/s/'manifest.json') for s in m}, days={}, files={})
    out.mkdir(parents=True, exist_ok=False)
    for kind in ('prints','extra','orders'):
        (out/kind).mkdir()
    reader = ResearchIndexReader(ROOT)
    if reader.status != 'OK':
        raise ValueError(reader.status)
    wanted = set(reported)
    tracked = set()
    try:
        for ds in m['strict']['days']:
            day = date.fromisoformat(ds)
            for src in m:
                file = base/src/(ds+'.json')
                if file.name in m[src]['files']:
                    symbols = {r['symbol'] for r in json.loads(file.read_text())}
                    wanted.update(symbols)
                    if src == 'strict':
                        tracked.update(symbols)
            counts = Counter()
            row = reader.conn.execute("SELECT * FROM flow_files WHERE session_date_et=?", (ds,)).fetchone()
            if row:
                source = check_current(ROOT, row)
                if digest(source) != row['sha256']:
                    raise ValueError('archive hash mismatch')
                counts['print_rows'] = row['record_count']
                counts['sha256'] = row['sha256']
                observations(source, day, wanted, out/'prints'/(ds+'.parquet'), SCHEMA)
                check_current(ROOT, row)

            def extra():
                yield from strict_quotes(reader, day, wanted - tracked, counts)
                yield from scan(reader, day, wanted, SOURCES[2:], counts)

            write_quotes(out/'extra'/(ds+'.parquet'), extra())
            write_quotes(out/'orders'/(ds+'.parquet'), scan(reader, day, wanted, SOURCES[:2], counts))
            for path in sorted(out.glob('*/'+ds+'.parquet')):
                counts[path.parent.name] = pq.ParquetFile(path).metadata.num_rows
                result['files'][path.relative_to(out).as_posix()] = digest(path)
            result['days'][ds] = dict(counts)
            print(ds, counts['prints'], counts['extra'], counts['orders'], flush=True)
        (out/'manifest.json').write_text(json.dumps(result, indent=2, sort_keys=True))
    finally:
        reader.close()


def name(s):
    if not s.replace('-','').isalnum():
        raise argparse.ArgumentTypeError('use a new short name')
    return s


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--run', type=name, required=True)
    p.add_argument('--out', type=name, required=True)
    p.add_argument('--reference', type=Path, required=True)
    args = p.parse_args()
    prepare(args.run, WORK/args.out, args.reference)
