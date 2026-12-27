"""ADR-025: offline paired entry comparisons and causal, quote-only exit probes."""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import flow_entry_review as entry
from daily_trade_review import _atomic_write_text
from flow_strategy import ET
from gex_buyer_strategy import EW, STRATEGY_VERSION as GEX_VERSION, compute_continuous_option_ratchet, is_index
from trade_investigation import _valid_pulse_quote
from trade_review_data import ResearchIndexReader, parse_ts_strict

FORWARD = "2026-12-18"
GEX = "gex_buyer"
PULSE = "pulse_t3"
UTC = timezone.utc


def gex_arms(score, ticker, zero, structure):
    if (not isinstance(score, (int, float)) or not 0 <= score <= 100 or zero not in (0, 1)
            or not ticker or not structure):
        raise ValueError("missing classification")
    high = score >= 80
    safe = not (zero and not is_index(ticker) and structure == "SHORT_GAMMA_VACUUM_SQUEEZE")
    return dict(A=True, B=high, C=safe, D=high and safe, E=high and not zero)


def flow_arms(right, structure):
    if right not in ("C", "P") or structure not in ("跳板", "悬崖", "无序"):
        raise ValueError("unknown direction or structure")
    known = structure != "无序"
    return dict(A=True, B=known or right != "C", C=known or right != "P", D=known)


def replay(engine, row, opened, closed, events):
    """Test an overlay only until the observed exit. Never use the eventual peak to trigger."""
    pulse = engine == PULSE
    entry_px = row["entry_option_price"]
    qty = row["quantity" if pulse else "initial_qty"]
    previous = last_source = opened
    trigger = None
    previous_prices = None
    peak = 0.0
    floor = -999.0
    for env in sorted(events, key=lambda e: parse_ts_strict(e.get("received_at_utc")) or opened):
        payload = env.get("payload") or {}
        rx = parse_ts_strict(env.get("received_at_utc"))
        if rx and (rx <= opened or rx >= closed):
            continue
        from trade_review_data import envelope_coalescing_overlaps_window
        if envelope_coalescing_overlaps_window(env, opened, closed):
            return {"status": "COALESCED_STREAM"}
        if env.get("ticker") != row["contract_symbol"] or payload.get("symbol", env["ticker"]) != env["ticker"]:
            return {"status": "WRONG_CONTRACT"}
        if payload.get("is_busted") or str(payload.get("revision_status") or "").upper() == "WITHDRAWN":
            return {"status": "REVISION"}
        if not pulse and not payload.get("quoted_at"):
            return {"status": "MISSING_SOURCE_TIME"}
        ok, quote, reason = _valid_pulse_quote(env, closed)
        if not ok:
            return {"status": reason}
        src = parse_ts_strict(quote["quoted_at_utc"])
        received = parse_ts_strict(quote["received_at_utc"])
        if src <= opened:
            continue
        if payload.get("available_at") and parse_ts_strict(payload["available_at"]) != received:
            return {"status": "AMBIGUOUS_AVAILABILITY"}
        prices = (quote["bid"], quote["ask"])
        if src == last_source and prices == previous_prices:
            continue  # same bid/ask retransmitted; never counts as a new tick
        if env.get("version", 1) != 1:
            return {"status": "REVISION"}
        previous_prices = prices
        if src <= last_source or received <= previous:
            return {"status": "NON_ADVANCING"}
        if (received - previous).total_seconds() > (15 if pulse else 90):
            return {"status": "GAP"}
        previous, last_source = received, src
        bid = quote["bid"]
        if trigger:
            if src <= trigger:
                continue
            net = round((bid - entry_px) * 100 * qty - row["fees_usd"], 2)
            return dict(status="PAIRED", trigger=trigger.isoformat(), floor_pct=floor,
                        delay_sec=round((received-trigger).total_seconds(), 3),
                        received_at=received.isoformat(), bid=bid, net_usd=net,
                        delta_usd=round(net - row["realized_pnl_usd"], 2))
        roi = (bid / entry_px - 1) * 100
        peak = max(peak, roi)
        if pulse:
            floor = max(floor, compute_continuous_option_ratchet(peak)[1])
        else:
            floor = EW.initial_stop_loss_roi_pct
        if floor > -900 and roi <= floor + 1e-9:
            trigger = received
    if trigger:
        return {"status": "NO_NEXT_BID", "trigger": trigger.isoformat()}
    if previous == opened or (closed - previous).total_seconds() > (15 if pulse else 90):
        return {"status": "INSUFFICIENT_QUOTES"}
    return {"status": "NO_TRIGGER"}


def archive_probe(root, engine, row, opened, closed):
    if not row.get("contract_symbol"):
        return {"status": "MISSING_SYMBOL"}
    if row.get("partial_harvested") or opened.astimezone(ET).date() != closed.astimezone(ET).date():
        return {"status": "UNSUPPORTED_PATH"}
    reason = entry._quote_flags(row, opened, closed)
    if reason:
        return {"status": reason[0]}
    qty = row["quantity" if engine == PULSE else "initial_qty"]
    expected = round((row["exit_option_price"] - row["entry_option_price"]) * 100 * qty - row["fees_usd"], 2)
    if expected != row["realized_pnl_usd"]:
        return {"status": "NET_MISMATCH"}
    dataset = "pulse_option_quote" if engine == PULSE else "gex_option_quote"
    day = row["session_date_et"]
    with closing(ResearchIndexReader(root / "research")) as reader:
        if reader.conn is None:
            return {"status": reader.status}
        window = dict(session_date_et=day, start_utc=opened, end_utc=closed, cutoff_utc=closed)
        if engine == PULSE and reader.query_stream_anomalies_window(**window):
            return {"status": "STREAM_GAP"}
        try:
            gap_hit = reader.has_archive_gap_in_window(
                dataset=dataset,
                session_date_et=day,
                ticker=row["contract_symbol"],
                start_utc=opened,
                end_utc=closed,
                cutoff_utc=closed,
                include_post_cutoff_audit=True,
            )
        except TypeError:
            gap_hit = reader.has_archive_gap_in_window(
                dataset=dataset,
                session_date_et=day,
                ticker=row["contract_symbol"],
                start_utc=opened,
                end_utc=closed,
                cutoff_utc=closed,
            )
        if gap_hit is None:
            return {"status": "GAP_CHECK_UNAVAILABLE"}
        if gap_hit:
            return {"status": "ARCHIVE_GAP"}
        if hasattr(reader, "has_sampling_interval_in_window"):
            sampled = reader.has_sampling_interval_in_window(
                dataset=dataset,
                session_date_et=day,
                ticker=row["contract_symbol"],
                start_utc=opened,
                end_utc=closed,
                cutoff_utc=closed,
            )
            if sampled is None:
                return {"status": "SAMPLING_CHECK_UNAVAILABLE"}
            if sampled is True:
                return {"status": "COALESCED_STREAM"}
        # Dense WS archives must never use the sampled timeline intended for the UI.
        events = []
        start = opened
        while start < closed:
            end = min(closed, start + timedelta(seconds=30))
            chunk, meta = reader.query_records_sampled(
                dataset=dataset, ticker=row["contract_symbol"], latest_only=False,
                include_withdrawn=True,
                session_date_et=day, cutoff_utc=closed, start_utc=start, end_utc=end)
            reader._shard_cache.clear()  # release other symbols between windows
            if reader.shard_errors or len(chunk) != meta["total_indexed_rows"]:
                return {"status": "INCOMPLETE"}
            events.extend(chunk)
            start = end + timedelta(microseconds=1)
        result = replay(engine, row, opened, closed, events)
        if engine == PULSE and result["status"] == "REVISION":
            # First-publication path is diagnostic only. Never credit a fill or P&L.
            first = [e for e in events if e.get("version", 1) == 1]
            diag = replay(engine, row, opened, closed, first)
            result["first_print_trigger"] = diag.get("trigger")
            result["first_print_quality"] = "TRIGGER_ONLY" if diag.get("trigger") else diag["status"]
        return result


def buyer_rows(root, engine, day, cutoff, excluded, exits):
    path = root / (engine + "_book.sqlite3")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("SELECT * FROM positions WHERE status='CLOSED' ORDER BY closed_at,id").fetchall()
    for raw in rows:
        r = dict(raw)
        opened, closed = map(parse_ts_strict, (r["opened_at"], r["closed_at"]))
        if closed and closed >= cutoff:
            continue
        if not opened or not closed or closed < opened or opened.astimezone(ET).date().isoformat() != r["session_date_et"]:
            excluded[engine + "/invalid_time"] += 1
            continue
        close_day = closed.astimezone(ET).date().isoformat()
        qty = r["quantity" if engine == PULSE else "initial_qty"]
        if (type(qty) is not int or qty <= 0 or not all(isinstance(r[k], (float, int)) and math.isfinite(r[k])
                for k in ("fees_usd", "realized_pnl_usd", "entry_option_price", "exit_option_price"))
                or r["entry_option_price"] <= 0 or r["exit_option_price"] < 0 or r["fees_usd"] < 0):
            excluded[engine + "/invalid_amount"] += 1
            continue
        base = dict(position_id=r["id"], ticker=r["ticker"], quantity=qty, close_day=close_day,
                    fees_usd=r["fees_usd"], pnl_usd=r["realized_pnl_usd"], opened_at_et=opened.astimezone(ET).isoformat(),
                    closed_at_et=closed.astimezone(ET).isoformat())
        if close_day == day:
            try:
                probe = archive_probe(root, engine, r, opened, closed)
            except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, OverflowError):
                probe = {"status": "ARCHIVE_ERROR"}
            level = None
            if engine == PULSE and r["close_reason"] == "TRAILING_STOP":
                level = r.get("trailing_stop_level_pct")
            elif engine == GEX and r["close_reason"] in ("INITIAL_STOP_LOSS", "RATCHET_SOFT_STOP"):
                level = r.get("soft_stop_level_pct")
            roi = (r["exit_option_price"] / r["entry_option_price"] - 1) * 100
            gap = round(level - roi, 2) if isinstance(level, (int, float)) and -100 < level < 1000 else None
            exits.append(dict(**base, engine=engine, reason=r["close_reason"], exit_roi_pct=round(roi, 2),
                              floor_gap_pp=gap, probe=probe))
        if engine == GEX:
            try:
                zero = r["is_0dte"]
                if (date.fromisoformat(r["expiration"]) - opened.astimezone(ET).date()).days < 0 or (
                        zero != int(r["expiration"] == r["session_date_et"])):
                    raise ValueError
                keep = gex_arms(r["score"], r["ticker"], zero, r["structure_type"])
            except (TypeError, ValueError):
                excluded["gex/invalid_features"] += 1
                continue
            if r["session_date_et"] >= FORWARD and entry._quote_flags(r, opened, closed):
                excluded["gex/unverified_time"] += 1
                continue
            version = r.get("strategy_version")
            yield dict(**base, keep=keep, score=r["score"], zero=zero, structure=r["structure_type"],
                       strategy_version=version if isinstance(version, str) and version.strip() else "unknown")


def build_report(state_dir, day, *, now=None):
    root = Path(state_dir)
    now = now or datetime.now(UTC)
    target = date.fromisoformat(day)
    if now.utcoffset() is None or day != target.isoformat() or target > now.astimezone(ET).date():
        raise ValueError("expected non-future ET date")
    until = datetime.combine(target + timedelta(days=1), time.min, entry.ET)
    cutoff = min(now, until).astimezone(UTC)
    grouped, excluded, exits = defaultdict(list), Counter(), []
    for engine in (GEX, PULSE):
        try:
            for r in buyer_rows(root, engine, day, cutoff, excluded, exits):
                period = "前向" if r["opened_at_et"][:10] >= FORWARD else "历史"
                grouped["GEX/" + period].append(r)
        except (OSError, sqlite3.Error, KeyError) as exc:
            excluded[engine + "/" + type(exc).__name__] += 1
    try:
        flow, missing = entry._read(root / "flow_book.sqlite3", until, now)
        excluded.update({"flow/" + k: v for k, v in missing.items()})
        for r in flow:
            try:
                r["keep"] = flow_arms(r["right"], r["gex_structure"])
            except ValueError:
                excluded["flow/unknown_structure"] += 1
                continue
            period = "前向" if r["opened_at_et"][:10] >= FORWARD else "历史"
            grouped[f"Flow/{period}/{r['strategy_version']}"].append(r)
    except (OSError, sqlite3.Error, KeyError) as exc:
        excluded["flow/" + type(exc).__name__] += 1
    sections = {}
    for key, rows in grouped.items():
        rows.sort(key=lambda r: (r["closed_at_et"], r["position_id"]))
        sections[key] = entry.compare_entries(rows, tuple(rows[0]["keep"]))
        if key.startswith("GEX/"):
            # Keep one entry per trade. Only the summary gets an additional version split.
            versions = defaultdict(list)
            for row in rows:
                versions[row["strategy_version"]].append(row)
            for version, subset in versions.items():
                sections[f"{key}/{version}"] = entry.compare_entries(subset, tuple(subset[0]["keep"]))
        if key.startswith("Flow/"):
            breakdown = {}
            for structure in ("无序", "跳板", "悬崖"):
                for right in ("C", "P"):
                    pnls = [r["pnl_usd"] for r in rows
                            if r["gex_structure"] == structure and r["right"] == right]
                    if pnls:
                        breakdown[structure + (" Call" if right == "C" else " Put")] = {
                            "n": len(pnls), "losses": sum(v < 0 for v in pnls), "net_usd": round(sum(pnls), 2)}
            sections[key]["directions"] = breakdown
    return dict(date_et=day, experiment="s-tier-v1", forward_from_et=FORWARD, promotion_ready=False,
                gex_version=GEX_VERSION, sections=sections, excluded=dict(excluded), entries=dict(grouped), exits=exits)


def render(report, brief=False):
    lines = [
        f"RSI S 级研究 · {report['date_et']} ET · 仅本地观察",
        "",
        "A 保留原样。GEX B 要求评分 ≥80，C 跳过个股 0DTE 真空挤压，D 同时满足 B/C，E 要求评分 ≥80 且非当日到期。",
        "GEX 分期总计仅供对账，版本分别比较，unknown 为版本缺失。金额沿用原账费用。",
        "Flow B 跳过无序 Call，C 跳过无序 Put，D 跳过全部无序。按版本分组，未知结构排除。",
        f"自 {FORWARD} 开仓起单列前向。只对已实现交易做删选，不模拟补位。金额 USD，压力每张另扣 $10。",
    ]
    version = report.get("gex_version")
    if version and f"GEX/前向/{version}" not in report["sections"]:
        lines.append(f"GEX {version} 暂无合格前向样本。")
    for key, sec in sorted(report["sections"].items()):
        lines += ["", f"### {key} · {sec['paired_days']} 个配对日", "", *entry.entry_table(sec)]
        if "directions" in sec:
            lines += ["", "入场结构分组（亏损笔数 / 总笔数及净额）", ""]
            for label, item in sec["directions"].items():
                lines.append(f"- {label}  {item['losses']}/{item['n']} · ${item['net_usd']:+,.2f}")
    lines += ["", "### 当日退出检查", "",
              "Pulse 逐笔锁利和 GEX 初始止损只观察下一笔合格 Bid。线差为原止损线减实际退出 ROI，不能直接解释为滑点。"]
    for engine in (PULSE, GEX):
        rows = [e for e in report["exits"] if e["engine"] == engine]
        pairs = [e["probe"] for e in rows if e["probe"]["status"] == "PAIRED"]
        delta = f"${sum(p['delta_usd'] for p in pairs):+.2f}" if pairs else "无可评分样本"
        reasons = Counter(e["probe"]["status"] for e in rows)
        lines += ["", f"**{engine}**  配对 {len(pairs)}/{len(rows)} · 净差 {delta}",
                  "、".join(f"{k} × {n}" for k, n in reasons.items())]
        for e in rows:
            gap = e["floor_gap_pp"]
            if brief and gap is None:
                continue
            extra = ""
            if "first_print_quality" in e["probe"]:
                at = parse_ts_strict(e["probe"]["first_print_trigger"])
                extra = (" · 首版试算触发 " + at.astimezone(ET).strftime("%H:%M:%S") + " ET（不计收益）"
                         if at else " · 首版试算 " + e["probe"]["first_print_quality"])
            if e["probe"]["status"] == "PAIRED":
                extra = f" · 下一报价间隔 {e['probe']['delay_sec']}s · 差额 ${e['probe']['delta_usd']:+.2f}"
            lines.append(f"- {e['ticker']} {e['opened_at_et'][11:19]} · {e['reason']} · "
                         f"净额 ${e['pnl_usd']:+.2f} · 线差 {entry._num(gap)} pp · {e['probe']['status']}{extra}")
    lines.extend(["", "排除或不可用  " + ("、".join(f"{k} × {v}" for k, v in report["excluded"].items()) or "无")])
    return "\n".join(lines) + "\n"


def run(state_dir, hub_dir, day):
    report = build_report(state_dir, day)
    folder = Path(hub_dir) / "rsi_reviews" / "s_tier"
    data = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False)
    _atomic_write_text(folder / (day + ".json"), data + "\n")
    _atomic_write_text(folder / (day + ".md"), "# " + render(report))
    return {"experiment": "s-tier-v1", "promotion_ready": False, "markdown": render(report, brief=True),
            "excluded": report["excluded"]}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--date", default=datetime.now(ET).date().isoformat())
    cli.add_argument("--state-dir", type=Path, default=entry.ROOT / "state")
    cli.add_argument("--hub-dir", type=Path, default=entry.ROOT / "knowledge_hub")
    args = cli.parse_args()
    print(run(args.state_dir, args.hub_dir, args.date)["markdown"])
