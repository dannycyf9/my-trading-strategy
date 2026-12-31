"""Per-request Pulse projections over existing local data. No feed or context writes."""
from __future__ import annotations

from collections import OrderedDict
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass
from datetime import date as Date, datetime, timedelta, timezone
import json
import math
import queue
import sqlite3
import threading
import time
from zoneinfo import ZoneInfo

import bar_history as bh
import desk_overlays as overlays
from flow_revisions import is_busted
from market_calendar import is_nyse_trading_day
from pulse_drawings_store import validate_ticker
import radar_store
import research_archive as ra
import shared_heatmap_cache as shc
from spx_microstructure import SAFETY_CODE, SAFETY_TEXT
from tail_engine import parse_ts_utc

ET = ZoneInfo("America/New_York")
UTC = timezone.utc
_RECEIPTS = ("available_at", "available_at_utc", "published_at", "published_at_utc", "seen_at",
             "received_at", "received_at_utc", "fetched_at", "fetched_at_utc", "supplier_visible_at")
_VOL_RECEIPT_KEYS = ("received_at_utc", "received_at", "fetched_at_utc", "fetched_at")
_BUCKETS = ("bucket_start", "bucket_start_at", "bucket_at")


def capabilities(address, *, remote_drawings=False, remote_workspaces=False, remote_context=False):
    local = address in ("127.0.0.1", "::1")
    writable = remote_drawings or remote_workspaces or remote_context
    return {
        "device_scope": "desktop_local" if local else "remote_writable" if writable else "remote_readonly",
        "can_write_drawings": local or remote_drawings,
        "can_write_workspaces": local or remote_workspaces,
        "can_mutate_context": local or remote_context,
    }


def _iso(dt):
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z") if dt else None


def _stamp(row, keys):
    return next((parse_ts_utc(row[k]) for k in keys if k in row), None)


@dataclass(frozen=True)
class _Query:
    ticker: str
    day: str
    now: datetime
    cutoff: datetime
    replay: bool
    historical: bool

    def matches(self, row):
        return (row.get("ticker", self.ticker) == self.ticker
                and row.get("session_date_et", self.day) == self.day)

    def contains(self, dt):
        return dt is not None and dt <= self.cutoff and dt.astimezone(ET).date().isoformat() == self.day

    def visible(self, *rows, require=False):
        found = False
        for row in rows:
            for key in (*_RECEIPTS, "revision_at"):
                if key in row:
                    dt = parse_ts_utc(row[key])
                    if dt is None or dt > self.cutoff:
                        return False
                    if key in _RECEIPTS:
                        found = True
        return found or not require

    def snapshot_time(self, row, *metadata):
        if not self.matches(row):
            return None
        bucket = any(k in row for k in _BUCKETS)
        stamp = _stamp(row, (*_BUCKETS, "snapshot_at", "minute_at", "as_of", "generated_at"))
        if not self.contains(stamp):
            return None
        end = stamp + timedelta(seconds=300 if bucket else 60 if "minute_at" in row else 0)
        if end > self.cutoff or not self.visible(row, *metadata, require=self.replay):
            return None
        for key in (*_BUCKETS, "bucket_end", "bucket_end_at", "generated_at", "snapshot_at", "as_of"):
            if key in row:
                dt = parse_ts_utc(row[key])
                if dt is None or dt > self.cutoff or (key in _BUCKETS and dt != stamp):
                    return None
        return stamp

    def panel(self, stamp, fresh=60, stale=180):
        if stamp is None:
            return {"as_of": None, "status": "MISSING"}
        age = (self.cutoff - stamp).total_seconds()
        status = "HISTORICAL" if self.historical else "STALE" if age > stale else "DELAYED" if age > fresh else "LIVE"
        return {"as_of": _iso(stamp), "status": status}

    def base(self):
        return dict(ticker=self.ticker, session_date_et=self.day, is_historical=self.historical,
                    mode="HISTORICAL" if self.historical else "LIVE", causal_cutoff_iso=_iso(self.cutoff))


def _event_time(row):
    ms = row.get("ts_ms")
    if type(ms) is int and 0 < ms < 253402300799000:
        return datetime.fromtimestamp(ms / 1000, UTC)
    return None


def _orders(q, rows):
    out = []
    for row in rows:
        if is_busted(row) or row.get("revision_status") == "WITHDRAWN":
            continue
        stamp = _stamp(row, ("ts_utc", "occurred_at", "occurredAt", "timestamp"))
        if not q.contains(stamp) or not q.visible(row, require=q.replay):
            continue
        if not q.matches(row) and not (q.ticker == "SPX" and row.get("ticker") == "SPXW"
                                       and row.get("session_date_et", q.day) == q.day):
            continue
        order = overlays.normalize_flow_order(row, default_ticker=q.ticker, session_date_et=q.day)
        if order:
            out.append(order)
    return sorted(out, key=lambda o: o["ts_sec"])


def _minutes(q, rows):
    for row in rows:
        t = row.get("time")
        if type(t) is not int or t % 60 or t <= 0 or t > q.cutoff.timestamp():
            continue
        if (q.historical and t + 60 > q.cutoff.timestamp()) or not q.matches(row) or not q.visible(row):
            continue
        if any(k in row for k in _BUCKETS) and not q.snapshot_time(row):
            continue
        if q.contains(datetime.fromtimestamp(t, UTC)):
            yield row


def _flow(q, raw, orders):
    # In replay the live aggregate may already include later arrivals/revisions.
    if q.replay or not raw:
        by_minute = {}
        for order in orders:
            t = int(order["ts_sec"]) // 60 * 60
            if q.historical and t + 60 > q.cutoff.timestamp():
                continue
            bar = by_minute.setdefault(t, dict(time=t, call_premium_usd=0., put_premium_usd=0.))
            key = "call_premium_usd" if order["right"] == "C" else "put_premium_usd"
            bar[key] += order["premium_usd"]
        if q.replay:
            for row in _minutes(q, raw):
                if q.visible(row, require=True):
                    by_minute[row["time"]] = row
        return [by_minute[t] for t in sorted(by_minute)]
    return list(_minutes(q, raw))


def _overview(q, orders, spot, gex, **filters):
    return overlays.compute_flow_overview(
        orders, ticker=q.ticker, session_date_et=q.day, spot=spot, gex_live=gex, now_utc=q.cutoff,
        anchor_mode="LIVE_CLOCK" if q.replay else "LAST_ORDER" if q.historical else "AUTO", **filters,
    )


def _badge(q, orders, spot, gex):
    if not orders:
        return None
    overview = _overview(q, orders, spot, gex)
    return dict(rev=f"{len(orders)}:{orders[-1]['ts_utc']}:{q.ticker}:{q.day}",
                order_count=len(orders), call_pct_5m=overview["summary"]["call_pct"],
                total_count_5m=overview["summary"]["total_count"],
                side_coverage=overview["side_coverage"], streak=overview["streak"])


def _gex_diag(gex, spot):
    if gex and (gex.get("summary") or {}).get("total_gex_usd") is not None:
        return overlays.compute_gex_diagnostics(gex, spot)
    return None


class PulseViewHub:
    _GEX_ARCHIVE_CACHE_MAX = 8

    def __init__(self, service):
        self.service = service
        self._gex_archive_lock = threading.Lock()
        self._gex_archive_cache: OrderedDict[tuple[str, str, str], tuple[tuple[int, str, int], list[dict]]] = OrderedDict()

    def _read_gex_archive_cached(self, root, ticker: str, day: str) -> list[dict]:
        idx_path = root / "index.sqlite3"
        fp = None
        try:
            with closing(_readonly(idx_path)) as db:
                row_s = db.execute(
                    "SELECT COUNT(*), COALESCE(MAX(shard_id), '') FROM shards "
                    "WHERE dataset='pulse_gex_live' AND session_date_et=? "
                    "AND state IN ('COMPLETE', 'RECOVERED_COMPLETE')",
                    (day,),
                ).fetchone()
                row_r = db.execute(
                    "SELECT COUNT(*) FROM records "
                    "WHERE dataset='pulse_gex_live' AND session_date_et=? AND ticker=?",
                    (day, ticker.upper()),
                ).fetchone()
                fp = (int(row_s[0]), str(row_s[1]), int(row_r[0]))
        except sqlite3.Error:
            fp = None

        cache_key = (str(root.resolve()), ticker.upper(), day)
        if fp is not None:
            with self._gex_archive_lock:
                hit = self._gex_archive_cache.get(cache_key)
                if hit is not None and hit[0] == fp:
                    self._gex_archive_cache.move_to_end(cache_key)
                    return hit[1]

        with closing(ra.ResearchArchive(root, read_only=True)) as archive:
            records = archive.read_latest_records(
                dataset="pulse_gex_live",
                ticker=ticker,
                session_date_et=day,
                latest_only=False,
            )

        if fp is not None:
            with self._gex_archive_lock:
                self._gex_archive_cache[cache_key] = (fp, records)
                self._gex_archive_cache.move_to_end(cache_key)
                while len(self._gex_archive_cache) > self._GEX_ARCHIVE_CACHE_MAX:
                    self._gex_archive_cache.popitem(last=False)
        return records

    def _query(self, ticker, day, as_of, tf="1m"):
        validate_ticker(ticker)
        if tf not in ("1m", "5m", "15m", "1d"):
            raise ValueError("invalid tf")
        if not isinstance(day, str) or Date.fromisoformat(day).isoformat() != day:
            raise ValueError("invalid date")
        svc = self.service
        now = (svc.now_fn() if svc.now_fn else datetime.now(UTC)).astimezone(UTC)
        cutoff = parse_ts_utc(as_of) if as_of is not None else now
        if cutoff is None or cutoff > now:
            raise ValueError("as_of must include timezone and cannot be in the future")
        historical = (as_of is not None or day != now.astimezone(ET).date().isoformat()
                      or not is_nyse_trading_day(Date.fromisoformat(day))
                      or bool(getattr(svc, "offline_mode", False)))
        return _Query(ticker, day, now, cutoff, as_of is not None, historical)

    def _capture(self, q, *, details=False):
        """Copy mutable bars under the frame lock. Do all SQLite and overlay work outside."""
        s = self.service
        with s._lock:
            active = s.mode == "LIVE" and (s.ticker, s.session_date_et) == (q.ticker, q.day)
            slot = s._live_states.get(q.ticker, {})
            if s.mode != "LIVE" or slot.get("session_date_et") != q.day:
                slot = {}
            if active:
                orders = s._active_flow_orders_locked()
                bars, flow, gex = s.bars_1m, s.flow_bars_1m, s.gex_live
                spot, stamp = s.spot, s._last_spot_ts
            else:
                orders = slot.get("cached_flow_orders") or [
                    tr for gen in slot.get("generations", []) for tr in gen.get("trades", [])]
                bars, flow, gex = slot.get("bars_1m", []), slot.get("flow_bars_1m", []), slot.get("gex_live")
                spot, stamp = slot.get("spot"), slot.get("last_spot_ts")
            mem = dict(bars=[dict(b) for b in bars], flow=[dict(b) for b in flow],
                       orders=list(orders), gex=deepcopy(gex), spot=None, tick=None,
                       ws={}, quota=None, radar=None, ignitions=[], watch=[], pulse=None, micro=None, sibling=[])
            if q.ticker == "SPX" and s.enable_ignition and s.ignition and s.ignition.day == q.day:
                mem["ignitions"] = list(s.ignition.events)
            if q.historical:
                return mem
            if q.contains(stamp):
                mem.update(spot=spot, tick=stamp)
            mem["ws"] = {k: s.ws_status[k] for k in (
                "market_ws", "flow_ws", "contracts_count", "last_index_at", "last_quote_at", "last_flow_at"
            ) if k in s.ws_status}
            mem["ws"]["active_ticker"] = q.ticker
            mem["quota"] = s.quota_remaining
            if q.ticker == "SPX" and s.radar and s.radar.day == q.day:
                mem["radar"] = deepcopy(s.radar.latest)
            if details:
                mem["pulse"] = deepcopy(s.latest_pulse if active else slot.get("latest_pulse"))
                if q.ticker == "SPX":
                    mem["sibling"] = [dict(b) for b in s._fresh_sibling_locked(q.now)]
                engine = s.micro if active else s._spx_bg_micro if q.ticker == "SPX" else None
                if engine:
                    mem["micro"] = deepcopy(engine.snapshot())
                if not s._manual_historical and s.session_date_et == q.day:
                    mem["watch"] = [dict(r, active=r["ticker"] == q.ticker)
                                    for r in s._get_watchlist_spots_locked(q.now)]
                if mem["spot"] and not any(r["active"] for r in mem["watch"]):
                    age = (q.now - mem["tick"]).total_seconds()
                    mem["watch"].append(dict(ticker=q.ticker, active=True, price=mem["spot"],
                                             age_sec=age, fresh=age <= 60))
            return mem

    def _gex(self, q, mem):
        candidates = []

        def consider(row, *metadata):
            if row and (stamp := q.snapshot_time(row, *metadata)):
                candidates.append((stamp, row))

        consider(mem["gex"])
        if q.historical or not candidates:
            for row in self.service.store.load_hist_gex_1m(q.day, ticker=q.ticker):
                consider(row)
            root = self.service.forecast_root
            if q.ticker == "SPX" and (root / "index.sqlite3").is_file():
                records = self._read_gex_archive_cached(root, q.ticker, q.day)
                for record in records:
                    if q.replay and (record.get("metadata") or {}).get("received_at_known") is False:
                        continue
                    body = record["payload"]
                    data = body.get("data", body)
                    if isinstance(data, dict) and q.contains(parse_ts_utc(record["event_at_utc"])):
                        consider(data, record, body)
        return max(candidates, key=lambda pair: pair[0], default=(None, None))

    def _radar(self, q, mem):
        if q.ticker != "SPX":
            return None, None
        report = mem["radar"]
        if q.historical or not report:
            path = self.service.forecast_root / radar_store.DB_NAME
            if path.is_file():
                report = radar_store.read(path, q.day, q.cutoff, detail=False)
        if (not report or report.get("status") == "UNAVAILABLE" or not q.matches(report)
                or report.get("session_date", q.day) != q.day or not q.visible(report)):
            return None, None
        stamp = parse_ts_utc(report.get("as_of"))
        return (stamp, report) if q.contains(stamp) else (None, None)

    def _events(self, q, kind, extra=()):
        rows = self.service.store.load_events(q.day, kind=kind, ticker=q.ticker)
        seen = {}
        for row in [*rows, *extra]:
            stamp = _event_time(row)
            if not q.contains(stamp) or not q.matches(row) or not q.visible(row):
                continue
            if kind == "IGNITION" and row.get("level") == 0:
                continue
            if kind == "RESONANCE" and row.get("time", 0) + 60 > q.cutoff.timestamp():
                continue
            seen[(row["ts_ms"], row.get("event_id") or row.get("id") or row.get("direction"))] = row
        return sorted(seen.values(), key=lambda row: row["ts_ms"])

    def _market(self, q, mem):
        store = self.service.store
        bars = self.service._merge_bars_1m(store.load_bars_1m(q.day, ticker=q.ticker), mem["bars"])
        bars = [b for b in _minutes(q, bars) if bh.valid_bar(b)][-390:]
        spot = mem["spot"] or (bars[-1]["close"] if bars else None)
        orders = _orders(q, mem["orders"])
        if not orders:
            orders = _orders(q, store.load_hist_flow_orders(q.day, ticker=q.ticker))
        gex_at, gex = self._gex(q, mem)
        return bars, spot, orders, gex_at, gex

    def build_flow_overview(self, ticker, date, as_of=None, *, window="5m", min_prem=10000.,
                            right_filter="ALL", direction="ALL", only_0dte=False, only_sweep=False):
        q = self._query(ticker, date, as_of)
        if not math.isfinite(min_prem) or min_prem < 0:
            raise ValueError("invalid min_prem")
        mem = self._capture(q)
        _, spot, orders, _, gex = self._market(q, mem)
        result = _overview(q, orders, spot, gex, window=window, min_prem=min_prem, right_filter=right_filter,
                           direction=direction, only_0dte=only_0dte, only_sweep=only_sweep)
        last = parse_ts_utc(orders[-1]["ts_utc"]) if orders else None
        result.update(q.base(), ws_flow_status=mem["ws"].get("flow_ws"), available=bool(orders),
                      status=q.panel(last)["status"])
        return result

    def build_view(self, ticker, date, tf, as_of=None):
        q = self._query(ticker, date, as_of, tf)
        mem = self._capture(q, details=True)
        bars, spot, orders, gex_at, gex = self._market(q, mem)
        daily = {}
        # The legacy active daily list may still belong to the previous symbol during a switch.
        for b in self.service.store.load_bars_1d(ticker):
            day = b["time"]
            if (day <= date and bh.valid_bar(b) and is_nyse_trading_day(Date.fromisoformat(day))
                    and bh.session_bounds(day)[1] <= q.cutoff and q.visible(b)):
                daily[day] = b
        days = [daily[d] for d in sorted(daily)[-120:]]
        prior = [b for b in days if b["time"] < date]
        prev = None
        if prior:
            previous = Date.fromisoformat(date) - timedelta(days=1)
            while not is_nyse_trading_day(previous):
                previous -= timedelta(days=1)
            if prior[-1]["time"] == previous.isoformat():
                prev = prior[-1]["close"]
        flow = _flow(q, mem["flow"], orders)
        cum = overlays.compute_cumulative_flow(flow)
        radar_at, radar = self._radar(q, mem)
        ignitions = None
        if ticker == "SPX" and is_nyse_trading_day(Date.fromisoformat(date)):
            ignitions = self._events(q, "IGNITION", mem["ignitions"]) or None
        markers = self._events(q, "PULSE")
        micro = mem["micro"]
        if q.historical:
            signals = self._events(q, "MICRO")
            micro = {"signals": signals, "series": [], "latest": None} if signals else None
        sibling = mem["sibling"]
        if ticker == "SPX" and q.historical and bars:
            sibling = self.service.store.load_bars_1m(date, ticker="QQQ")
        sibling = list(_minutes(q, sibling))
        vwap = (
            overlays.compute_vwap_bands(
                bars, flow, is_index=ticker == "SPX", session_date_et=date, rth_only=True
            )
            if bars
            else None
        )
        rth_regime_pack = (
            overlays.compute_rth_regime_state(
                bars,
                vwap_series=(vwap or {}).get("series"),
                bars_1d=prior,
                gex_live=gex,
                session_date_et=date,
                is_index=ticker == "SPX",
                is_nq_like=ticker in ("QQQ", "NDX", "NQ"),
            )
            if bars
            else None
        )
        smt = (
            overlays.compute_cross_index_smt(
                bars,
                sibling,
                rth_regime_by_time=(rth_regime_pack or {}).get("by_time"),
            )
            if bars and sibling
            else None
        )

        def candles(step):
            return [b for b in overlays.aggregate_candles(bars, step)
                    if not q.historical or b["time"] + step <= q.cutoff.timestamp()]

        five, fifteen = candles(300), candles(900)

        def last_time(rows, step=60):
            if rows:
                return datetime.fromtimestamp(rows[-1]["time"] + (step if q.historical else 0), UTC)

        bar_at = mem["tick"] or last_time(bars)
        if tf == "1d":
            bar_at = bh.session_bounds(days[-1]["time"])[1] if days else None
        elif q.historical and tf != "1m":
            bar_at = last_time(five, 300) if tf == "5m" else last_time(fifteen, 900)
        flow_at = max(filter(None, (last_time(flow), parse_ts_utc(orders[-1]["ts_utc"]) if orders else None)),
                      default=None)
        panels = dict(bars=q.panel(bar_at), flow=q.panel(flow_at), gex=q.panel(gex_at, 60, 360),
                      radar=q.panel(radar_at, 2, 3), forecast=q.panel(None),
                      ignition=q.panel(_event_time(ignitions[-1]) if ignitions else None))
        if radar and radar.get("status") == "STALE" and not q.historical:
            panels["radar"]["status"] = "STALE"

        return dict(
            **q.base(), tf=tf, panel_timestamps=panels, generated_at=_iso(q.now),
            watchlist=list(self.service.watchlist), watchlist_spots=mem["watch"], is_spx=ticker == "SPX",
            spot=spot, prev_close=prev, vix=None, ws_status=mem["ws"], quota_remaining=mem["quota"],
            bars_1m=bars, bars_5m=five, bars_15m=fifteen, bars_1d=days, bar_health=None,
            flow_bars_1m=flow, flow_cum_1m=cum["bars"], flow_summary=cum["summary"] if flow else None,
            flow_badge=_badge(q, orders, spot, gex), recent_tape=orders[-40:][::-1],
            gex_live=gex, gex_diag=_gex_diag(gex, spot), radar=radar, forecast=None,
            vwap=vwap,
            ict=overlays.compute_ict_overlays(bars, prev_close=prev, session_date_et=date) if bars else None,
            intraday_refs=overlays.compute_intraday_refs(bars, session_date_et=date) if bars else None,
            qt_context=overlays.compute_qt_and_climax_state(bars).get("latest") if bars else None,
            rth_regime=rth_regime_pack["latest"] if rth_regime_pack else None,
            sh2_events=rth_regime_pack["sh2_events"] if rth_regime_pack else [],
            cross_index_smt={k: smt[k] for k in ("latest", "events")} if smt else None,
            dual_sweep=smt["dual_sweep"] if smt else None, nday_skew_baseline=None,
            pulse=mem["pulse"] or (markers[-1] if markers else None), pulse_markers=markers,
            pulse_logs=markers[-80:][::-1], ignitions=ignitions, micro=micro,
            resonance_signals=self._events(q, "RESONANCE"), safety=SAFETY_TEXT, safety_code=SAFETY_CODE,
        )

    def get_heatmap_readonly(self, ticker, date, metric, as_of=None):
        q = self._query(ticker, date, as_of)
        if metric not in ("gex", "vex"):
            raise ValueError("invalid metric")
        base = dict(ticker=ticker, metric=metric, session_date_et=date, causal_cutoff_iso=_iso(q.cutoff))
        with self.service._lock:
            cached = self.service._heatmap_cache.get((ticker, metric, date))
            grid = deepcopy(cached[1]) if cached else None
        # The legacy monotonic TTL is not evidence of publication in a replay.
        if (grid and grid.get("available") and q.matches(grid) and grid.get("metric", metric) == metric
                and q.visible(grid, require=q.replay)):
            stamp = q.snapshot_time(grid)
            if stamp or (not q.replay and not any(grid.get(k) for k in (*_BUCKETS, "generated_at"))):
                return {**grid, **base, "source": grid.get("source", "local_cache"), "bucket_at": _iso(stamp)}

        state = self.service.store.path.parent
        shared = state / "shared_heatmap_cache.sqlite3"
        best = None
        if metric == "gex":
            # Legacy readers only inspect the last eight buckets and discard fetched_at_utc.
            sources = [
                (shared, "SELECT payload_json,fetched_at_utc FROM completed_snapshots "
                 "WHERE ticker=? AND session_date_et=? ORDER BY bucket_at DESC", (ticker, date)),
                (state / "gex_buyer_snapshots.sqlite3", "SELECT payload,NULL FROM snapshots "
                 "WHERE ticker=? AND session_date_et=? ORDER BY bucket_at DESC", (ticker, date)),
            ]
            if ticker == "SPX":
                sources.append((state / "market_monitor.sqlite3", "SELECT payload,NULL FROM snapshots "
                                "WHERE session_date_et=? ORDER BY bucket_at DESC", (date,)))
            for path, sql, args in sources:
                if not path.is_file():
                    continue
                with closing(_readonly(path)) as db:
                    for raw, fetched in db.execute(sql, args):
                        payload = json.loads(raw)
                        ok, bucket, _ = shc.validate_completed_snapshot(
                            ticker, payload, q.cutoff, session_date_et=date, max_age_sec=None)
                        if not ok:
                            continue
                        if best and bucket <= best[0]:
                            break
                        data = payload["data"]
                        meta = payload.get("_meta") or {}
                        receipt = {"fetched_at_utc": fetched} if fetched is not None else {}
                        if not q.snapshot_time(dict(data, bucket_at=_iso(bucket)), payload, meta, receipt):
                            continue
                        grid = overlays.format_heatmap_grid(shc.snapshot_payload_to_heatmap_data(payload), None)
                        if grid["available"]:
                            best = bucket, grid, path.stem
                            break
        if best:
            bucket, grid, source = best
            return {**grid, **base, "bucket_at": _iso(bucket), "source": "local_cache", "cache_origin": source}
        if shared.is_file():
            with closing(_readonly(shared)) as db:
                row = db.execute("SELECT payload_json,fetched_at_utc FROM live_matrices "
                                 "WHERE ticker=? AND metric=? AND session_date_et=?", (ticker, metric, date)).fetchone()
            if row:
                data, fetched = json.loads(row[0]), parse_ts_utc(row[1])
                if (q.contains(fetched) and q.matches(data) and data.get("metric", metric) == metric
                        and q.visible(data)):
                    stamp = q.snapshot_time({"as_of": row[1], **data}, {"fetched_at_utc": row[1]})
                    grid = overlays.format_heatmap_grid(data, None)
                    if stamp and grid["available"]:
                        return {**grid, **base, "bucket_at": _iso(stamp), "source": "local_live_cache"}
        return dict(**base, available=False, source="historical_missing", expirations=[], rows=[])

    def get_volatility_readonly(self, ticker, date, as_of=None):
        q = self._query(ticker, date, as_of)
        base = dict(
            ticker=ticker,
            session_date_et=date,
            causal_cutoff_iso=_iso(q.cutoff),
            safety=SAFETY_TEXT,
            safety_code=SAFETY_CODE,
        )
        cached = self.service.store.load_vol_cache(ticker, date)
        if isinstance(cached, dict) and q.matches(cached):
            has_payload = (
                cached.get("iv_rank") is not None
                or cached.get("stats") is not None
                or bool(cached.get("term_structure"))
            )
            receipts = []
            valid_receipts = True
            for key in _VOL_RECEIPT_KEYS:
                if key in cached:
                    dt = parse_ts_utc(cached[key])
                    if not q.contains(dt):
                        valid_receipts = False
                        break
                    receipts.append(dt)
            if has_payload and valid_receipts and receipts and q.visible(cached, require=False):
                stamp = receipts[0]
                return {
                    **base,
                    "available": True,
                    "status": "HISTORICAL" if q.historical else "LIVE",
                    "as_of": _iso(stamp),
                    "source": "local_vol_cache",
                    "iv_rank": cached.get("iv_rank"),
                    "stats": cached.get("stats"),
                    "term_structure": cached.get("term_structure") or [],
                    "notices": list(cached.get("notices") or []),
                }
        return {
            **base,
            "available": False,
            "status": "MISSING",
            "as_of": None,
            "source": "historical_missing",
            "iv_rank": None,
            "stats": None,
            "term_structure": [],
            "notices": ["当前截止时刻无因果可见的本地波动率缓存（0 外部 REST，缺失 ≠ 0）"],
        }

    def stream_topic(self, ticker, date, tf, throttle_ms=250, *, as_of=None):
        """Sample the requested slot once per interval, independently of the legacy SSE broadcast.

        A slow socket pauses only this iterator. A bounded batch holds the latest value per
        panel. Ignition transitions are appended individually, never coalesced away.
        """
        interval = min(2000, max(100, int(throttle_ms))) / 1000
        pending = queue.Queue(maxsize=32)
        view = self.build_view(ticker, date, tf, as_of)
        topic = dict(ticker=ticker, session_date_et=date)
        panels = deepcopy(view["panel_timestamps"])
        series = view["bars_" + tf]
        last = series[-1] if series else None
        last_ms = (view["ignitions"] or [{}])[-1].get("ts_ms", 0)
        last_flow = view["flow_bars_1m"]
        last_order = (view["recent_tape"] or [None])[0]
        order_count = (view["flow_badge"] or {}).get("order_count", 0)
        try:
            yield "snapshot", dict(view)
            while True:
                time.sleep(interval)
                q = self._query(ticker, date, as_of, tf)
                if not q.historical:
                    mem = self._capture(q)
                    bars = mem["bars"]
                    if bars and tf != "1d":
                        step = {"1m": 60, "5m": 300, "15m": 900}[tf]
                        tail = list(_minutes(q, bars[-(step // 60):]))
                        bar = overlays.aggregate_candles(tail, step)[-1] if tail else None
                        if (bar and bh.valid_bar(bar) and (not last or bar["time"] >= last["time"])
                                and (bar != last or (mem["spot"] or bar["close"]) != view["spot"])):
                            last = bar
                            view["spot"] = mem["spot"] or bar["close"]
                            panels["bars"] = q.panel(mem["tick"] or datetime.fromtimestamp(bar["time"], UTC))
                            pending.put_nowait(("bar_tick", dict(**topic, tf=tf, bar=bar, spot=view["spot"],
                                                                 generated_at=_iso(q.now))))
                    gex = mem["gex"]
                    # An empty live slot can coexist with an archived initial snapshot.
                    # Keep that data dated and let its status age until a live update.
                    if gex and gex != view["gex_live"]:
                        stamp = q.snapshot_time(gex) if gex else None
                        if not stamp:
                            gex = None
                        if gex != view["gex_live"]:
                            view["gex_live"] = gex
                            panels["gex"] = q.panel(stamp, 60, 360)
                            pending.put_nowait(("gex_patch", dict(**topic, gex_live=gex,
                                gex_diag=_gex_diag(gex, view["spot"]), as_of=_iso(stamp))))
                    raw = mem["orders"]
                    latest = (_orders(q, raw[-1:]) or [None])[-1]
                    if (mem["flow"] or raw) and (
                            mem["flow"] != last_flow or latest != last_order or len(raw) != order_count):
                        orders = _orders(q, raw)
                        last_flow, last_order, order_count = mem["flow"], latest, len(raw)
                        flow = _flow(q, last_flow, orders)
                        cum = overlays.compute_cumulative_flow(flow)
                        before = view["flow_cum_1m"]
                        start = next((i for i, pair in enumerate(zip(before, cum["bars"])) if pair[0] != pair[1]),
                                     min(len(before), len(cum["bars"])))
                        view["flow_cum_1m"] = cum["bars"]
                        stamp = (parse_ts_utc(orders[-1]["ts_utc"]) if orders else
                                 datetime.fromtimestamp(flow[-1]["time"], UTC) if flow else None)
                        panels["flow"] = q.panel(stamp)
                        pending.put_nowait(("flow_patch", dict(
                            **topic, flow_cum_1m_tail=cum["bars"][start:], flow_summary=cum["summary"] if flow else None,
                            flow_badge=_badge(q, orders, view["spot"], view["gex_live"]))))
                    if mem["radar"] and mem["radar"] != view["radar"]:
                        stamp, report = self._radar(q, mem)
                        if report != view["radar"]:
                            view["radar"] = report
                            panels["radar"] = q.panel(stamp, 2, 3)
                            pending.put_nowait(("radar_patch", dict(session_date_et=date, radar=report, as_of=_iso(stamp))))
                    for event in mem["ignitions"]:
                        stamp = _event_time(event)
                        if (q.contains(stamp) and q.matches(event) and q.visible(event)
                                and event["ts_ms"] > last_ms and event.get("level") != 0):
                            last_ms = event["ts_ms"]
                            panels["ignition"] = q.panel(stamp)
                            pending.put_nowait(("ignition_event", dict(**topic, event=event)))
                            if pending.full():
                                yield pending.get_nowait()
                    view.update(ws_status=mem["ws"], quota_remaining=mem["quota"])
                    for name, old in panels.items():
                        limits = {"radar": (2, 3), "gex": (60, 360)}.get(name, (60, 180))
                        panels[name] = q.panel(parse_ts_utc(old["as_of"]), *limits)
                    if (view["radar"] or {}).get("status") == "STALE":
                        panels["radar"]["status"] = "STALE"
                if pending.full():
                    yield pending.get_nowait()
                pending.put_nowait(("status_patch", dict(ws_status=view["ws_status"],
                    quota_remaining=view["quota_remaining"], panel_timestamps=deepcopy(panels), generated_at=_iso(q.now))))
                while not pending.empty():
                    yield pending.get_nowait()
        finally:
            while not pending.empty():
                pending.get_nowait()


def _readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.5)
