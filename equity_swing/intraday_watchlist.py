"""Read-only IEX observations. No portfolio inputs, intents or order paths."""
from __future__ import annotations

from datetime import datetime, time, timedelta
from fractions import Fraction as F

from .calendar import trading_days_between
from .data import Bar, ET, LAG, STEP
from .journal import WriterLock
from .notify import NotificationEvent
from .snapshot import Unverified, aware
from .strategy import lengths, pace, rank_pool, regime


def observation_slot(session, now: datetime) -> datetime | None:
    """09:50 ET, then every 45 minutes. Do not replay old alerts on restart."""
    elapsed = aware(now) - LAG - session.start
    bars = elapsed // STEP
    end = session.start + bars * STEP
    if bars >= 4 and (bars - 4) % 9 == 0 and end < session.close and now < end + STEP:
        return end
    return None


def _bar(r):
    return Bar(F(r["o"]), F(r["h"]), F(r["l"]), F(r["c"]), int(r["v"]))


def daily_level(days, window, tracked):
    adr = sum(b.h / b.l - 1 for b in window) / 20
    bases = lengths(days, adr, regular=window) if adr else ()
    base = bases[-1] if bases else 0
    return dict(prev=days[-1].c, pivot=max(b.h for b in days[-(base or 20):]), base=base,
                high42=max(b.h for b in days[-42:]), adr=adr,
                adv=F(sum(b.v for b in window), 20), tracked=tracked)


def prepare_levels(client, session, symbols, tracked):
    day = session.start.date()
    prior = trading_days_between(day - timedelta(days=275), day - timedelta(days=1))
    dates = [s.start.date() for s in prior]
    regular = [s.start.date() for s in prior if not s.half][-20:]
    raw = client.fetch_bars(sorted(set(symbols) | {"QQQ", "SPY"}), timeframe="1Day",
                            start=datetime.combine(dates[0], time(), tzinfo=ET),
                            end=prior[-1].close, expected_feed="IEX")
    levels, indices, pool = {}, {}, {}
    market = "UNKNOWN"
    for sym, rows in raw.items():
        daily = {r["t"].astimezone(ET).date(): r for r in rows}
        if dates[-1] not in daily:
            continue
        prev = F(daily[dates[-1]]["c"])
        if sym in ("QQQ", "SPY"):
            indices[sym] = prev
            if sym == "QQQ":
                market = regime(tuple(F(daily[d]["c"]) if d in daily else None for d in dates[-159:]))
            continue
        if len(dates) < 63 or not all(d in daily for d in dates[-63:] + regular):
            continue
        days = tuple(_bar(daily[d]) for d in dates[-63:])
        window = tuple(_bar(daily[d]) for d in regular)
        if len(dates) >= 127 and all(d in daily for d in dates[-127:]):
            pool[sym] = tuple(_bar(daily[d]) for d in dates[-127:-63]) + days
        levels[sym] = daily_level(days, window, sym in tracked)
    for sym, ranks in rank_pool(pool).items():
        levels[sym]["ranks"] = ranks
    return levels, indices, market


def empty_groups():
    return {k: [] for k in ("new", "held", "lost", "partial", "incomplete", "near", "highs", "tracked")}


def analyze(session, end, baseline, symbols, bars, profiles, first):
    levels, indices, market = baseline
    times = [session.start + i * STEP for i in range((end - session.start) // STEP)]
    groups = empty_groups()
    missing, gaps, changes = [], [], {}
    for sym in sorted(set(levels) | set(indices)):
        by_time = {r["t"]: r for r in bars.get(sym, ())}
        if times[-1] not in by_time:
            if sym in levels:
                missing.append(sym)
            continue
        price = F(by_time[times[-1]]["c"])
        if sym in indices:
            changes[sym] = float(price / indices[sym] - 1)
            continue
        ref = levels[sym]
        complete = all(t in by_time for t in times)
        ratio = width = None
        approx = False
        reasons = []
        if complete:
            rows = [by_time[t] for t in times]
            volume = sum(r["v"] for r in rows)
            width = price / min(F(r["l"]) for r in rows) - 1
            profile = profiles.get(sym)
            if profile:
                ratio = pace(profile, [_bar(r) for r in rows])
            elif ref["adv"] and not session.half:
                ratio = F(volume * 78, len(times)) / ref["adv"]
                approx = True
        else:
            gaps.append(sym)
            reasons.append("缺柱")
        group_observation(groups, first, sym, ref, price, ratio, width, approx, reasons)
    sort_groups(groups)
    return dict(day=end.date().isoformat(), as_of=end.strftime("%H:%M"), feed="IEX", regime=market,
                indices=changes, scanned=len(symbols), leaders=sum("ranks" in r for r in levels.values()),
                platforms=sum(bool(r["base"]) for r in levels.values()),
                no_history=sorted(set(symbols) - levels.keys()), missing=missing, gaps=gaps, groups=groups)


def group_observation(groups, first, sym, ref, price, ratio, width, approx, reasons):
    change = price / ref["prev"] - 1
    previous = first["breakout"].get(sym)
    pivot = F(previous["pivot"]) if previous else ref["pivot"]
    adr = ref["adr"]
    if not ref["base"]:
        reasons.append("无合格平台")
    if change <= 0:
        reasons.append("日涨幅≤0")
    if ratio is None or ratio < F(3, 2):
        reasons.append("量比未知" if ratio is None else "量比<1.5")
    if width is not None and width > adr:
        reasons.append("离低点超ADR")
    row = dict(symbol=sym, price=float(price), change=float(change), pivot=float(pivot),
               distance=float(price / pivot - 1), adr=float(adr), base=previous["base"] if previous else ref["base"],
               high42=float(ref["high42"]), ranks=ref.get("ranks"), tracked=ref["tracked"], reasons=reasons,
               width=None if width is None else float(width), estimated=approx,
               ratio=None if ratio is None else float(ratio))
    if previous:
        row["first"] = previous
        groups["held" if price > pivot else "lost"].append(row)
    elif price > pivot:
        if ratio is None:
            groups["incomplete"].append(row)
        else:
            groups["partial" if reasons else "new"].append(row)
    elif ref["base"] and pivot / price - 1 <= adr:
        groups["near"].append(row)
    elif ref["tracked"]:
        groups["tracked"].append(row)
    if price > ref["high42"]:
        groups["highs"].append({**row, "first": first["high"].get(sym)})


def sort_groups(groups):
    for key, rows in groups.items():
        rows.sort(key=lambda r: (bool(r.get("first")), not r["tracked"], not r["ranks"],
                                 -r["distance"] if key == "near" else -r["change"], r["symbol"]))


def _line(row, group):
    sym = row["symbol"] + ("★" if row["tracked"] else "") + ("↑" if row["ranks"] else "")
    price = f"**{sym}** {row['price']:.2f} {row['change']:+.1%}"
    ratio = ("≈" if row["estimated"] else "") + (f"{row['ratio']:.1f}×" if row["ratio"] is not None else "—")
    width = "—" if row["width"] is None else f"{row['width']:.1%}"
    if group == "highs":
        return f"{price} · 前高 {row['high42']:.2f} · 量{ratio} · " + (
            f"首见 {row['first']['time']}" if row["first"] else "新")
    level = f"{row['base']}日平台" if row["base"] else "20日高"
    note = "、".join(row["reasons"]) if group in ("partial", "incomplete", "tracked") else ""
    if row.get("first"):
        note = f"首见 {row['first']['time']} @ {row['first']['price']:.2f}"
    return (f"{price} · {level} {row['pivot']:.2f} ({row['distance']:+.1%}) · 量{ratio} "
            f"· 离低{width} / ADR {row['adr']:.1%} {note}").strip()


def event_from_intraday(report):
    groups = report["groups"]
    labels = {"new": "首次突破 · 量比≥1.5", "lost": "已跌回平台位或以下", "held": "此前突破 · 仍在上方",
              "partial": "越过参考位 · 条件不足", "incomplete": "越过参考位 · 量能无法核实",
              "near": "临近平台位", "highs": "池内 42 日新高", "tracked": "跟踪股"}
    changes = report["indices"]
    indices = " · ".join(f"{s} {changes[s]:+.1%}" if s in changes else f"{s} 缺报价" for s in ("QQQ", "SPY"))
    highs = groups["highs"]
    feed = report["feed"]
    if feed == "IEX":
        quality = (f"历史不足 {len(report['no_history'])} · 缺最新柱 {len(report['missing'])}"
                   f" · 盘中缺柱 {len(report['gaps'])}")
    else:
        quality = f"日线不足 {len(report['no_history'])} · 快照缺失或不可比 {len(report['missing'])}"
    summary = [
        f"观察池 {report['scanned']} · 平台 {report['platforms']} · 领涨 {report['leaders']} · 42 日新高 {len(highs)}（新增 {sum(not r['first'] for r in highs)}）",
        f"昨收 QQQ {report['regime']} · {indices}",
        quality,
        report["monitor"],
    ]
    if report.get("sectors"):
        summary.append("新高集中行业 · " + "、".join(f"{s[:28]} {n}" for s, n in report["sectors"][:3]))
    if report["missing"]:
        summary.append(("缺报价 " if feed == "IEX" else "不可比 ") + " ".join(report["missing"][:10])
                       + (" 等" if len(report["missing"]) > 10 else ""))
    comparable = report["scanned"] - len(report["no_history"]) - len(report["missing"])
    if not comparable:
        summary.append("无可比较报价，本轮无法判断。")
    elif feed == "IEX":
        summary.append(f"价格可比 {comparable} · 开盘至今连续 {comparable - len(report['gaps'])}")
    fields = []
    remaining = 4600
    for key, label in labels.items():
        rows = groups[key]
        if rows:
            limit = 10 if key in ("new", "highs") else 5
            lines = [_line(r, key) for r in rows[:limit]]
            allowance = min(960, remaining - (len(labels) - len(fields) - 1) * 220)
            while lines and len("\n".join(lines)) > allowance:
                lines.pop()
            if len(rows) > len(lines):
                lines.append(f"另 {len(rows) - len(lines)} 只见本地快照")
            remaining -= len("\n".join(lines))
            fields.append((f"{label} · {len(rows)}", "\n".join(lines), False))
    headline = f"新突破 {len(groups['new'])}" if comparable else "报价不足"
    source = ("IEX 局部成交 · 量比对比20日同时段" if feed == "IEX" else f"{feed} · 快照累计量")
    return NotificationEvent(
        "intraday", "qstock_watchlist", f"{report['day']}:{feed}:{report['as_of']}", "daily_summary",
        "equity_swing", "\n".join(summary),
        title=f"🔎 {report['day'][5:]} {report['as_of']} ET · 盘中扫描 · {headline}",
        fields=tuple(fields), color=0x16A34A if groups["new"] else 0x64748B,
        footer=f"{source} · ★跟踪 ↑池内领涨 · ≈按全天均量线性估算 · 未核实股本 · 仅观察，非交易信号")


class IntradayWatch:
    def __init__(self, client, notifier, symbols, tracked=()):
        self.client, self.notifier = client, notifier
        self.symbols = sorted(set(symbols) | set(tracked))
        self.tracked = set(tracked)
        self.baseline = None
        self.day = None

    def scan(self, session, now, pre, monitor, clock):
        end = observation_slot(session, now)
        if end is None or self.client.feed_label != "IEX":
            return None
        if pre["feed"] != "IEX" or pre["day"] != end.date().isoformat():
            raise Unverified("SESSION_SOURCE_MISMATCH")
        store = self.client.snapshot_store
        mode = "live" if self.notifier.send_enabled and self.notifier.live_http else "preview"
        root = f"intraday/{end.date()}-iex-{mode}"
        with WriterLock(store.root / (root + ".lock")):
            state = root + "/latest.json"
            prior = store.read_json(state) if (store.root / state).exists() else {}
            if prior.get("as_of", "") >= end.strftime("%H:%M"):
                return None
            if self.day != end.date():
                self.baseline = prepare_levels(self.client, session, self.symbols, self.tracked)
                self.day = end.date()
            bars, _ = self.client.fetch_intraday_5min(self.symbols + ["QQQ", "SPY"], session, as_of=now)
            first = prior.get("first", {"breakout": {}, "high": {}})
            profiles = {pre["sources"][k].symbol: v for k, v in pre["profiles_by_sec"].items()}
            report = analyze(session, end, self.baseline, self.symbols, bars, profiles, first)
            report["monitor"] = monitor
            received = aware(clock())
            report["received_at"] = received.isoformat()
            if received >= end + STEP:
                raise Unverified("STALE_WATCHLIST")
            for group, kind in (("new", "breakout"), ("highs", "high")):
                for row in report["groups"][group]:
                    observation = dict(time=report["as_of"], price=row["price"])
                    if kind == "breakout":
                        observation.update(pivot=str(self.baseline[0][row["symbol"]]["pivot"]), base=row["base"])
                    first[kind].setdefault(row["symbol"], observation)
            # Persist first observations before delivery. They describe sightings, never receipts.
            store.write_json(f"{root}/{end:%H%M}.json", report)
            store.write_json(state, {"as_of": report["as_of"], "first": first})
            result = self.notifier.dispatch(event_from_intraday(report))
            delivery = result.get("previous_status", result["status"])
            return dict(as_of=report["as_of"], status=delivery, new=len(report["groups"]["new"]),
                        highs=len(report["groups"]["highs"]), missing=len(report["missing"]))
