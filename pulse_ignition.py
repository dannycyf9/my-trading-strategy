"""SPX-only observation stages. Never feed these events back into resonance or T3."""
from datetime import datetime

from bar_history import ET, session_bounds, valid_bar

LABELS = ("结束", "👀 预热点火", "⚡ 确认点火", "🔥 强势点火")


def atr14(bars):
    """Same Wilder smoothing as desk_overlays. Require a contiguous warmup after a gap."""
    previous = None
    length = 0
    value = 0.0
    for bar in bars:
        if not valid_bar(bar):
            previous = None
            length = 0
            continue
        high, low = bar["high"], bar["low"]
        if previous is None or bar["time"] != previous["time"] + 60:
            value, length = high - low, 1
        else:
            tr = max(high-low, abs(high-previous["close"]), abs(low-previous["close"]))
            value = (13 * value + tr) / 14
            length += 1
        previous = bar
    return value if length >= 14 and value > 0 else None


def stage(pulse, micro_ok, minute_side=None):
    """Return only positive evidence. Suppressed watches and reversals never become preheats."""
    state, side = pulse.get("state"), pulse.get("direction")
    if state == "TREND_IGNITION":
        conflict = pulse.get("resonance_tier") == "CAUTION_CONFLICT"
        alignment = (pulse.get("resonance_detail") or {}).get("alignment")
        if conflict or alignment == "opposed":
            return 2, side, "顺势条件达标 · ⚠ 冲突谨慎"
        if micro_ok and alignment == "aligned":
            return 3, side, "顺势条件达标 · 已验证同向微结构"
        return 2, side, "顺势条件达标"
    if state not in ("TREND_WATCH", "NEUTRAL") or pulse.get("counter_trend") or pulse.get("reason_tag"):
        return 0, None, ""
    sign = 1 if side == "BULL" else -1
    if state == "TREND_WATCH" and pulse["fast_net_60s"] * sign > 0 and pulse["spot_move_window"] * sign > 0:
        return 1, side, "短期资金流与价格同向"
    if minute_side and (state == "NEUTRAL" or side == minute_side):
        return 1, minute_side, "已收盘分钟净流与实体同向"
    return 0, None, ""


class Ignition:
    """Persist only transitions, including explicit ends. Silence and outages are not ends."""

    def __init__(self, store, day):
        self.day = day
        self.start, self.close = session_bounds(day)
        self.store = store
        saved = store.load_events(day, kind="IGNITION", ticker="SPX")
        self.events = [item for item in saved if item["level"]]
        self.active = saved[-1] if saved and saved[-1]["level"] else None
        self.last_ms = saved[-1]["ts_ms"] if saved else 0
        self.quiet_ms = None

    def observe(self, now, pulse, micro_ok, minute_side, bars):
        ms = int(now.timestamp() * 1000)
        if (not self.start <= now < self.close or ms <= self.last_ms or pulse.get("ts_ms") != ms
                or pulse.get("direction") not in ("BULL", "BEAR") or pulse.get("state") == "WARMING"):
            return None
        level, side, reason = stage(pulse, micro_ok, minute_side)
        last = self.active
        if ms - self.last_ms > 15000:
            self.quiet_ms = None
        self.last_ms = ms
        if not level:
            if not last:
                return None
            self.quiet_ms = self.quiet_ms or ms
            if pulse.get("state") != "REVERSAL_CONFIRMED" and ms - self.quiet_ms < 60000:
                return None
            side = last["direction"]
        else:
            self.quiet_ms = None
            if last and last["direction"] != side:
                last = None
            if last and level <= last["level"]:
                return None

        first = last["first_ms"] if last else ms
        wave = f"IGN-SPX-{self.day}-{side}-{first}"
        eid = f"{wave}-{level}"
        alignment = (pulse.get("resonance_detail") or {}).get("alignment") if micro_ok else None
        event = dict(event_id=eid, wave=wave, first_ms=first, ts_ms=ms, level=level,
                     previous=last["level"] if last else 0,
                     first_level=last.get("first_level", last["previous"] or last["level"]) if last else level,
                     session_date_et=self.day, ticker="SPX",
                     et_time=now.astimezone(ET).strftime("%H:%M:%S"), direction=side,
                     spot=pulse["spot"], label=LABELS[level], reason=reason,
                     atr=atr14(bars), alignment=alignment)
        self.store.save_event(eid, self.day, "IGNITION", ms, event)
        self.active = event if level else None
        if level:
            self.events.append(event)
            return event
        return None


def message(event):
    side = "多头" if event["direction"] == "BULL" else "空头"
    first = datetime.fromtimestamp(event["first_ms"]/1000, ET).strftime("%H:%M:%S")
    previous = event["previous"]
    labels = [label.removesuffix("点火") for label in LABELS]
    current = labels[event["level"]]
    note = f"{labels[previous]} → {current}" if previous else f"首次出现 · {current}"
    first_stage = labels[event.get("first_level", previous or event["level"])].split()[-1]
    fields = [
        dict(name="现价 · 时间", value=f"{event['spot']:.2f} ｜ {event['et_time']} ET"),
        dict(name=f"首次{first_stage}", value=f"{first} ET", inline=True),
        dict(name="阶段变化", value=note, inline=True),
        dict(name="触发依据", value=event["reason"]),
    ]
    return dict(event_type="signal", signal_id=event["event_id"], ticker="SPX",
                session_date_et=event["session_date_et"], direction=event["direction"],
                data_at=datetime.fromtimestamp(event["ts_ms"]/1000, ET).isoformat(),
                title_prefix="V2 点火 · SPX", embed_title=f"【V2 点火】{current.split()[0]} SPX {side} · {current.split()[-1]}",
                embed_fields=fields, embed_color=0x22C55E if event["direction"] == "BULL" else 0xEF4444,
                score=f"{note}｜首次 {first} ET｜SPX {event['spot']:.2f}",
                reason=f"{event['reason']}｜仅供观察，未下单")
