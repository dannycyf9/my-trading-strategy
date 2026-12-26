"""Offline SPX sensitivity study. Archived WS coverage is not proof of a full tape."""
from collections import Counter, deque
import gzip
import json
import math
from pathlib import Path

from bar_history import session_bounds
from flow_revisions import aggregate_key, revision_rank
from flow_strategy import parse_occ_symbol
from spx_flow_pulse import calculate_flow_pulse, _aggregate_band_metrics
from trade_review_data import parse_ts_strict

STREAMS = ("pulse_index_tick", "pulse_gex_live", "flow_ws_revision")


def archive_rows(root, day, counts):
    """Read finalized SPX partition files (published index chunks or legacy .jsonl.gz). Never collapse later revisions."""
    import sqlite3
    import research_archive as ra

    prefix = ("SPXW" + day[2:].replace("-", "")).encode()
    idx_path = Path(root) / "research" / "index.sqlite3"
    indexed_datasets: set[str] = set()
    index_present = idx_path.is_file()
    if index_present:
        try:
            conn = sqlite3.connect(f"{idx_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
            try:
                tbls = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                if "shards" not in tbls:
                    counts["unreadable"] += 1
                    return
                cols = {str(c[1]) for c in conn.execute("PRAGMA table_info(shards)").fetchall()}
                has_mode = "index_mode" in cols
                has_st = "shard_tickers" in tbls
                for dataset in STREAMS:
                    if has_mode and has_st:
                        rows = conn.execute(
                            """
                            SELECT DISTINCT s.rel_path, COALESCE(s.storage_format, 'jsonl.gz') AS storage_format,
                                   COALESCE(s.index_mode, 'record') AS index_mode
                              FROM shards s
                              LEFT JOIN shard_tickers st ON st.shard_id = s.shard_id
                             WHERE s.dataset = ? AND s.session_date_et = ?
                               AND s.state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                               AND (s.ticker = 'SPX' OR st.ticker = 'SPX')
                             ORDER BY s.min_event_at_utc ASC, s.shard_id ASC
                            """,
                            (dataset, day),
                        ).fetchall()
                    else:
                        rows = conn.execute(
                            """
                            SELECT rel_path, 'jsonl.gz' AS storage_format, 'record' AS index_mode
                              FROM shards
                             WHERE dataset = ? AND session_date_et = ? AND ticker = 'SPX'
                               AND state IN ('COMPLETE', 'RECOVERED_COMPLETE')
                             ORDER BY min_event_at_utc ASC, shard_id ASC
                            """,
                            (dataset, day),
                        ).fetchall()
                    if rows:
                        indexed_datasets.add(dataset)
                    for rel_path, storage_fmt, index_mode in rows:
                        file_path = Path(root) / "research" / str(rel_path)
                        try:
                            if index_mode == "chunk" or storage_fmt != "jsonl.gz":
                                envs = ra.read_chunk_envelopes(file_path, str(storage_fmt), ticker="SPX")
                                for row in envs:
                                    if row.get("session_date_et") == day and row.get("ticker") == "SPX" and row.get("dataset") == dataset:
                                        yield row
                            else:
                                with gzip.open(file_path, "rb") as fh:
                                    lines = fh.readlines()
                                for line in lines:
                                    if dataset == "flow_ws_revision" and prefix not in line and not any(
                                        token in line for token in (b'"bust"', b'"cancel', b'"is_busted":true', b'WITHDRAWN')
                                    ):
                                        continue
                                    row = json.loads(line)
                                    if row["session_date_et"] == day and row["ticker"] == "SPX" and row["dataset"] == dataset:
                                        yield row
                        except (OSError, EOFError, ValueError, KeyError, ra.ResearchArchiveError):
                            counts["unreadable"] += 1
            finally:
                conn.close()
        except sqlite3.Error:
            counts["unreadable"] += 1
            return

    for dataset in STREAMS:
        if dataset in indexed_datasets:
            continue
        folder = Path(root) / "research" / "shards" / dataset / day / "SPX"
        for file in folder.glob("*.jsonl.gz"):
            try:
                with gzip.open(file, "rb") as fh:
                    lines = fh.readlines()
                for line in lines:
                    if dataset == "flow_ws_revision" and prefix not in line and not any(
                        token in line for token in (b'"bust"', b'"cancel', b'"is_busted":true', b'WITHDRAWN')
                    ):
                        continue
                    row = json.loads(line)
                    if row["session_date_et"] == day and row["ticker"] == "SPX" and row["dataset"] == dataset:
                        yield row
            except (OSError, EOFError, ValueError, KeyError):
                counts["unreadable"] += 1


def visible_rows(rows, day, counts):
    opening, close = session_bounds(day)
    ordered = []
    for row in rows:
        payload = row["payload"]
        if not isinstance(payload, dict):
            counts["invalid_payload"] += 1
            continue
        recv = parse_ts_strict(row.get("received_at_utc"))
        event = parse_ts_strict(row.get("event_at_utc"))
        available = parse_ts_strict(payload.get("available_at")) if "available_at" in payload else recv
        if not recv or not event or not available or not opening <= event <= recv < close or available > recv:
            counts["invalid_time"] += 1
            continue
        name = row["dataset"]
        if name == "flow_ws_revision":
            action = trade_revision(payload, day, recv)
            if not action:
                continue
            value = action
        elif name == "pulse_index_tick":
            try:
                price = float(payload.get("price") or 0)
            except (ValueError, TypeError):
                counts["invalid_payload"] += 1
                continue
            if not math.isfinite(price) or price <= 0 or (recv-event).total_seconds() > 15:
                continue
            value = (event.timestamp(), price)
        elif name == "pulse_gex_live":
            data = payload.get("data") or {}
            source = parse_ts_strict(data.get("snapshot_at"))
            try:
                net = float((data.get("summary") or {})["total_gex_usd"])
                nodes = [float(s["strike_usd"]) for s in (data.get("strikes") or [])[:3] if s.get("strike_usd")]
            except (ValueError, TypeError, KeyError):
                counts["invalid_payload"] += 1
                continue
            if (not source or not opening <= source <= recv or data.get("ticker") != "SPX"
                    or not math.isfinite(net) or not nodes or not all(0 < x < math.inf for x in nodes)):
                continue
            value = (source.timestamp(), net, nodes)
        else:
            continue
        counts[name] += 1
        ordered.append((recv.timestamp(), name, row.get("record_key", ""), int(row.get("version", 0)), value))
    ordered.sort(key=lambda item: item[:4])
    return ordered


def trade_revision(payload, day, recv):
    key = aggregate_key(payload)
    rank = revision_rank(payload)
    if not key:
        return None
    if rank[2] or payload.get("revision_status") == "WITHDRAWN":
        return key, rank, None
    if payload.get("kind") != "order":
        return None
    symbol = payload.get("contract_symbol") or payload.get("option_symbol")
    try:
        ticker, expiry, right, strike = parse_occ_symbol(symbol)
        premium = float(payload.get("premium_usd") or 0)
        size = float(payload.get("contracts") or 0)
    except (TypeError, ValueError):
        return None
    stamp = parse_ts_strict(payload.get("occurred_at"))
    if (ticker != "SPXW" or expiry != day or not stamp or stamp > recv or not 0 < premium < math.inf
            or not 0 < size < math.inf or (recv-stamp).total_seconds() > 600):
        return None
    return key, rank, dict(ts_utc=stamp.timestamp(), right=right, strike=strike, side=payload.get("side"),
                           contracts=size, premium_usd=premium, contract_symbol=symbol,
                           has_sweep=bool(payload.get("has_sweep")))


def archive_gaps(root, day):
    """Read overlapping gap windows for ignition replay datasets strictly read-only."""
    import sqlite3
    import research_archive as ra

    idx_path = Path(root) / "research" / "index.sqlite3"
    if not idx_path.is_file():
        return []
    out = []
    ds_scope = ("flow_ws_revision", "pulse_index_tick", "pulse_gex_live", "*")
    ph = ",".join("?" for _ in ds_scope)
    try:
        conn = sqlite3.connect(f"{idx_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
        try:
            tbls = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "archive_gaps" in tbls:
                for ds, ws, we in conn.execute(
                    f"""SELECT dataset, window_start_utc, window_end_utc
                          FROM archive_gaps
                         WHERE session_date_et = ? AND dataset IN ({ph})""",
                    (day, *ds_scope),
                ).fetchall():
                    s_dt = parse_ts_strict(ws)
                    e_dt = parse_ts_strict(we) if we else s_dt
                    if s_dt is None or e_dt is None:
                        return [("__CHECK_ERROR__", float("-inf"), float("inf"))]
                    out.append((str(ds), s_dt.timestamp(), e_dt.timestamp()))
            if "archive_gap_chunks" in tbls:
                for rel_path, fmt in conn.execute(
                    f"""SELECT rel_path, COALESCE(storage_format, 'jsonl.zst')
                          FROM archive_gap_chunks
                         WHERE session_date_et = ? AND dataset IN ({ph})""",
                    (day, *ds_scope),
                ).fetchall():
                    gp = Path(root) / "research" / str(rel_path)
                    if not gp.is_file():
                        return [("__CHECK_ERROR__", float("-inf"), float("inf"))]
                    with ra._open_chunk_text_read(gp, str(fmt)) as fh:
                        for raw_line in fh:
                            line = raw_line.strip()
                            if not line:
                                continue
                            g = json.loads(line)
                            if not isinstance(g, dict):
                                return [("__CHECK_ERROR__", float("-inf"), float("inf"))]
                            ds = str(g.get("dataset") or "")
                            if ds not in ds_scope:
                                continue
                            s_dt = parse_ts_strict(g.get("window_start_utc"))
                            e_dt = parse_ts_strict(g.get("window_end_utc")) if g.get("window_end_utc") else s_dt
                            if s_dt is None or e_dt is None:
                                return [("__CHECK_ERROR__", float("-inf"), float("inf"))]
                            out.append((ds, s_dt.timestamp(), e_dt.timestamp()))
        finally:
            conn.close()
    except (sqlite3.Error, OSError, EOFError, ValueError, ra.ResearchArchiveError):
        return [("__CHECK_ERROR__", float("-inf"), float("inf"))]
    return out


def frames(rows, day, counts, *, gaps=()):
    """Thirty-second decisions, frozen minute closes, no interpolation across missing ticks."""
    opening, close = session_bounds(day)
    index = 0
    latest = gex = None
    ranks, trades, closes = {}, {}, {}
    history = deque()
    for t in range(int(opening.timestamp()), int(close.timestamp()), 30):
        while index < len(rows) and rows[index][0] <= t:
            _, name, _, _, value = rows[index]
            index += 1
            if name == "pulse_index_tick":
                if not latest or value[0] >= latest[0]:
                    latest = value
                end = int(value[0]) // 60 * 60 + 60
                if end >= t and value[0] >= end - 15 and value[0] >= closes.get(end, (0,))[0]:
                    closes[end] = value
            elif name == "pulse_gex_live":
                gex = value
            else:
                key, rank, trade = value
                prior = ranks.get(key)
                if prior and (rank < prior or (rank == prior and (rank[1] >= 0 or rank[2]))):
                    continue
                ranks[key] = rank
                if trade is None:
                    trades.pop(key, None)
                else:
                    trades[key] = trade
        trades = {k: v for k, v in trades.items() if v["ts_utc"] >= t-600}
        while history and history[0]["ts_sec"] <= t-2100:
            history.popleft()
        if gaps:
            hit_ds = None
            for g_ds, g_s, g_e in gaps:
                if g_ds == "__CHECK_ERROR__":
                    hit_ds = "check_error"
                    break
                # pulse_index_tick feeds both 6-min closes and the 35-min (2100s) history anchor (R2-06).
                if g_ds in ("pulse_index_tick", "*"):
                    win_lo = t - 2100
                elif g_ds == "flow_ws_revision":
                    win_lo = t - 600
                else:
                    win_lo = t - 300
                if g_s <= t and g_e >= win_lo:
                    hit_ds = g_ds
                    break
            if hit_ds is not None:
                counts["archive_gap"] += 1
                counts[f"gap_{hit_ds}"] += 1
                continue
        if not latest or t - latest[0] > 15:
            counts["spot_gap"] += 1
            continue
        history.append(dict(ts_sec=t, spot=latest[1]))
        if not gex or t - gex[0] > 300:
            counts["gex_gap"] += 1
            continue
        if not trades or max(v["ts_utc"] for v in trades.values()) < t-60:
            counts["flow_gap"] += 1
            continue
        end = t // 60 * 60
        if not all(end-60*i in closes for i in range(6)) or t - opening.timestamp() < 600:
            counts["anchor_gap_or_warmup"] += 1
            continue
        move = closes[end][1] - closes[end-300][1]
        orders = [dict(v, near_wall=any(abs(node-v["strike"]) <= 5 for node in gex[2])) for v in trades.values()]
        metrics = _aggregate_band_metrics([dict(ts_sec=t, trades=orders)], t, latest[1])
        # Wing telemetry is not used for any of the four gates.
        metrics = {k: v for k, v in metrics.items() if not k.startswith("wing_")}
        counts["paired_frames"] += 1
        yield dict(t=t, spot=latest[1], anchor=history[0]["spot"], move=move,
                   spots=[g for g in history if g["ts_sec"] >= t-300],
                   net_gex=gex[1], nodes=gex[2], metrics=metrics)


def candidates(frame):
    gens = list(frame["spots"])
    gens[-1] = dict(gens[-1], metrics=frame["metrics"])
    for name, fixed, full in (("buffer_full", False, True), ("five_full", True, True),
                              ("buffer_sampled", False, False), ("five_sampled", True, False)):
        analytics = dict(ticker="SPX", anchor_spot=frame["anchor"], net_gex=frame["net_gex"],
                         top3_nodes=frame["nodes"], full_tape_active=full)
        if fixed:
            analytics["spot_move_window"] = frame["move"]
        yield name, calculate_flow_pulse(gens, analytics)


def replay(root, day):
    counts = Counter()
    rows = visible_rows(archive_rows(root, day, counts), day, counts)
    gaps = archive_gaps(root, day)
    events, seen = [], set()
    for frame in frames(rows, day, counts, gaps=gaps):
        for name, pulse in candidates(frame):
            if pulse["state"] != "TREND_IGNITION":
                continue
            key = name, pulse["direction"], frame["t"] // 300
            if key not in seen:
                seen.add(key)
                events.append((name, frame["t"], pulse["direction"]))
    return dict(counts=dict(counts), events=events)
