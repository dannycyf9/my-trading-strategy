"""Watch-session exit quote diagnostics. No external requests or order path."""
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException
import json
import math
from urllib.parse import urlencode
from zoneinfo import ZoneInfo
from spx_vertical import ts

ET = ZoneInfo("America/New_York")


def pulse_pair(symbols):
    conn = HTTPConnection("127.0.0.1", 8765, timeout=0.25)
    try:
        conn.request("GET", "/api/exit-pair?" + urlencode({"symbol": symbols}, doseq=True))
        response = conn.getresponse()
        if response.status == 200:
            return json.loads(response.read(4096))
    except (ValueError, HTTPException, OSError):
        pass
    finally:
        conn.close()


def validated_pair(rows, symbols, now):
    if not isinstance(rows, list) or len(rows) != 2:
        return None
    try:
        pair = []
        for sym, row in zip(symbols, rows):
            stamp, seen = (ts(row[k]).astimezone(timezone.utc)
                           for k in ("quoted_at", "received_at"))
            bid, ask = row["bid"], row["ask"]
            if (row["symbol"] != sym or not sym.startswith("SPXW" + now.astimezone(ET).strftime("%y%m%d"))
                    or not stamp <= seen <= now or (now - stamp).total_seconds() > 15
                    or not all(type(x) in (int, float) and math.isfinite(x) for x in (bid, ask))
                    or not 0 < bid <= ask):
                return None
            pair.append((stamp, bid, ask))
        if abs((pair[0][0] - pair[1][0]).total_seconds()) <= 5:
            return pair
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return None


class QuoteHealth:
    def __init__(self, engine):
        self.engine = engine
        self.pending = {}
        self.samples = self.misses = self.seconds = self.backups = 0
        self.affected = set()
        self.max_age = 0.

    def observe(self, key, now, problem=None, *, age=None, backup=False, immediate=False):
        self.samples += 1
        self.backups += int(backup)
        if age is not None:
            self.max_age = max(self.max_age, age)
        if problem:
            self.misses += 1
            self.affected.add(key)
            start, count, notified = self.pending.get(key, (now, 0, False))
            notify = immediate or count >= 1
            self.pending[key] = start, count + 1, notify or notified
            if notified or not notify:
                return
            title = "🔴 持仓报价异常"
            reason = f"{problem}。无法可靠评估退出，请人工核查。"
        else:
            if key not in self.pending:
                return
            start, count, notified = self.pending.pop(key)
            self.seconds += max(0, (now - start).total_seconds())
            if not notified:
                return
            title = "🟢 持仓报价恢复"
            reason = "新鲜报价已重新评估，缺失期间未补造成交。"
        return {"event_type": "fault" if problem else "ops",
                "session_date_et": now.astimezone(ET).date().isoformat(),
                "signal_id": f"{self.engine}-{key}-{start.isoformat()}",
                "embed_title": f"{title}｜{self.engine}",
                "embed_color": 0xEF4444 if problem else 0x22C55E,
                "reason": f"{key} · 距首次异常 {max(0,(now-start).total_seconds()):.0f} 秒 · {reason}"}

    def summary(self):
        return (f"\n持仓报价（本次运行）检查 {self.samples} 次，异常 {self.misses} 次，涉及 {len(self.affected)} 仓，"
                f"已恢复累计 {self.seconds:.0f} 仓秒，未恢复 {len(self.pending)} 仓，"
                f"最大观测延迟 {self.max_age:.2f}s，WS 接管 {self.backups} 次")


class WideSpreadHoldTracker:
    """Emit throttled alerts when option stops remain held due to wide spreads."""

    def __init__(
        self,
        engine: str,
        *,
        consecutive_threshold: int = 2,
        repeat_interval_seconds: float = 300.0,
    ) -> None:
        self.engine = engine
        self.consecutive_threshold = max(1, int(consecutive_threshold))
        self.repeat_interval_seconds = max(1.0, float(repeat_interval_seconds))
        self._state: dict[str, dict] = {}

    def observe(
        self,
        key: str,
        now: datetime,
        *,
        is_wide_hold: bool,
        ticker: str,
        contract: str,
        bid: float | None = None,
        ask: float | None = None,
        roi_pct: float | None = None,
    ) -> dict | None:
        session = now.astimezone(ET).date().isoformat()
        if not is_wide_hold:
            prev = self._state.pop(key, None)
            if not prev or not prev["ever_notified"]:
                return None
            elapsed = max(0.0, (now - prev["first_at"]).total_seconds())
            return {
                "event_type": "ops",
                "session_date_et": session,
                "signal_id": f"{self.engine}-wide-hold-clear-{key}-{int(now.timestamp())}",
                "ticker": ticker,
                "contract": contract,
                "embed_title": f"🟢 宽价差挂起恢复｜{self.engine}",
                "embed_color": 0x22C55E,
                "reason": (
                    f"{contract} · 宽价差止损挂起已解除（持续 {elapsed:.0f} 秒，累计 {prev['count']} 次），"
                    "期权止损恢复正常评估。"
                ),
            }

        entry = self._state.get(key)
        if entry is None:
            entry = {
                "first_at": now,
                "count": 0,
                "last_notified_at": None,
                "ever_notified": False,
            }
            self._state[key] = entry
        entry["count"] += 1
        if entry["count"] < self.consecutive_threshold:
            return None
        last_sent = entry["last_notified_at"]
        if last_sent is not None and (now - last_sent).total_seconds() < self.repeat_interval_seconds:
            return None

        spread_txt = "未知"
        if (
            bid is not None
            and ask is not None
            and not isinstance(bid, bool)
            and not isinstance(ask, bool)
            and math.isfinite(float(bid))
            and math.isfinite(float(ask))
            and float(bid) > 0
            and float(ask) >= float(bid)
        ):
            b, a = float(bid), float(ask)
            mid = 0.5 * (b + a)
            pct = ((a - b) / mid * 100.0) if mid > 0 else 0.0
            spread_txt = f"Bid ${b:.2f} / Ask ${a:.2f}（价差 {pct:.1f}%）"
        roi_txt = (
            f"，ROI {float(roi_pct):+.1f}%"
            if roi_pct is not None and not isinstance(roi_pct, bool) and math.isfinite(float(roi_pct))
            else ""
        )
        elapsed = max(0.0, (now - entry["first_at"]).total_seconds())
        bucket = int(now.timestamp()) // int(self.repeat_interval_seconds)
        return {
            "event_type": "fault",
            "session_date_et": session,
            "signal_id": f"{self.engine}-wide-hold-{key}-{bucket}",
            "ticker": ticker,
            "contract": contract,
            "embed_title": f"⚠️ 宽价差止损挂起｜{self.engine}",
            "embed_color": 0xF59E0B,
            "reason": (
                f"{contract} · 连续 {entry['count']} 次宽价差挂起（持续 {elapsed:.0f} 秒），"
                f"{spread_txt}{roi_txt}。"
                "期权价格止损暂挂起（时间退出与现货止损仍有效），请人工核查。"
            ),
        }

    def mark_notified(self, key: str, now: datetime) -> None:
        entry = self._state.get(key)
        if entry is not None:
            entry["last_notified_at"] = now
            entry["ever_notified"] = True

    def clear(self, key: str) -> None:
        self._state.pop(key, None)
