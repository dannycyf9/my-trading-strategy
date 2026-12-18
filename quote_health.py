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
