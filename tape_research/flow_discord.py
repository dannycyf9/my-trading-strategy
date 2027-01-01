"""Opt-in Flow notifications for committed Tape observations. No market or order access."""
from __future__ import annotations

import argparse
import math
import os
import sqlite3
import sys
import threading
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from discord_notifier import DeliveryError, _strict_webhook_url, deliver_strict
from nightwatch_client import parse_retry_after_seconds
from .rules import local, terms

ROOT = Path(__file__).resolve().parents[1]
SWITCH = ROOT / "state/tape_flow.enabled"
DELIVERIES = ROOT / "state/discord_events.sqlite3"
TTL = 90
REASONS = {"STOP": "硬止损", "TRAIL": "追踪止盈", "TIME": "到期时间退出"}


def enabled_since(path):
    try:
        value = float(path.read_text())
        return value if math.isfinite(value) and value > 0 else None
    except (OSError, ValueError):
        return None


def configure(action, path=SWITCH, *, send=False):
    if action == "enable":
        if not send:
            raise ValueError("enable requires --send")
        _strict_webhook_url("flow")
        path.parent.mkdir(parents=True, exist_ok=True)
        if enabled_since(path) is None:
            tmp = path.with_suffix(".tmp")
            tmp.write_text(str(time.time()))
            tmp.replace(path)
    elif action == "disable":
        path.unlink(missing_ok=True)
    return enabled_since(path)


def recent(pool, start, now):
    # Materialize a short read-only snapshot. Never hold the pool lock during HTTP.
    cutoff = max(start, now-TTL)
    with closing(sqlite3.connect(pool.resolve().as_uri()+"?mode=ro", uri=True, timeout=.2)) as db:
        db.row_factory = sqlite3.Row
        return db.execute("""
            SELECT w.id,w.symbol,w.qty,w.opened,b.entry,b.exit,b.net,b.status,b.depth,
                   s.checked,s.quoted,s.source,s.quality,s.bid,s.ask,e.premium
              FROM watches w JOIN books b USING(id)
              JOIN signal_evidence e USING(id) JOIN samples s USING(id)
             WHERE b.trail=20 AND b.pricing='ASK_BID'
               AND (w.opened>=? OR b.closed>=?) AND s.checked>=? AND s.checked<=?
               AND ((s.quality='ENTRY' AND s.slot=-1 AND s.checked=w.opened AND b.status='OPEN')
                 OR (s.quality='OK' AND s.checked=b.closed AND b.status IN ('STOP','TRAIL','TIME')))
             ORDER BY s.checked,w.id""", (cutoff, cutoff, cutoff, now)).fetchall()


def event(row):
    ticker, expiry, right, strike = terms(row["symbol"])
    close = row["quality"] == "OK"
    when = local(row["checked"])
    title = "模拟退出" if close else "模拟入场"
    side = "CALL" if right == "C" else "PUT"
    fields = [
        ("合约", f'`{row["symbol"]}` · {expiry} 到期'),
        ("信号时间 ET", when.strftime("%m-%d %H:%M:%S")),
        ("大单权利金", f'${row["premium"]:,.0f}'),
        ("模拟张数", str(row["qty"])),
        ("入场 Ask", f'${row["entry"]:.2f}'),
    ]
    if close:
        fields += [("退出 Bid", f'${row["exit"]:.2f}'), ("退出原因", REASONS[row["status"]]),
                   ("扣费后模拟净损益", f'USD {row["net"]:+,.2f}')]
    else:
        fields += [("入场中价", f'${(row["bid"]+row["ask"])/2:.2f}'),
                   ("退出规则", "中价止损 −22% · +30% 启动追踪 · 回撤 20%")]
    depth = {"ok": "已核验", "unknown": "未知", "short": "不足"}.get(row["depth"], "未知")
    fields.append(("报价证据", f'{local(row["quoted"]):%H:%M:%S} ET · {row["source"]} · 盘口量{depth}'))
    return dict(event_type="shadow_close" if close else "shadow_open",
                signal_id="tape-bl2-20-"+row["id"], session_date_et=str(when.date()),
                title_prefix="Tape B-L2", embed_username="Tape 跨日大单",
                embed_title=f"{title} · {ticker} {strike:g} {side} · Tape B-L2",
                embed_fields=[dict(name=k, value=v, inline=k not in ("合约", "退出规则", "报价证据"))
                              for k, v in fields],
                embed_footer="本地模拟 · 未下单 · Ask 买 / Bid 卖 · 每边每张 $0.65 · 仅供研究",
                realized_pnl_usd=row["net"] if close else None)


class FlowAlerts:
    """One background reader per exclusive replacement watcher, outside the collection path."""
    def __init__(self, pool, switch=SWITCH, deliveries=DELIVERIES, clock=time.time):
        self.pool, self.switch, self.deliveries = pool, switch, deliveries
        self.clock = clock
        self.done = {}
        self.retry_at = 0
        self.stop = threading.Event()
        self.wake = threading.Event()
        self.thread = threading.Thread(target=self._run, name="tape-flow-discord", daemon=True)

    def poll(self):
        now = self.clock()
        start = enabled_since(self.switch)
        if start is None or now < self.retry_at:
            return
        self.done = {k: t for k, t in self.done.items() if t > now}
        for row in recent(self.pool, start, now):
            key = row["id"], row["quality"]
            deadline = row["checked"] + TTL
            if key in self.done or deadline <= self.clock():
                continue
            if self.stop.is_set() or enabled_since(self.switch) != start:
                return
            result = deliver_strict(event(row), channel="flow", db_path=str(self.deliveries),
                                    expires_at=datetime.fromtimestamp(deadline, timezone.utc),
                                    now_fn=lambda: datetime.fromtimestamp(self.clock(), timezone.utc))
            status = result["status"]
            if status == "rate_limited":
                self.retry_at = self.clock()+parse_retry_after_seconds(result.get("retry_after_raw"))
            else:
                self.done[key] = deadline
            print("TAPE_FLOW", status, row["quality"], file=sys.stderr, flush=True)
            if status == "rate_limited":
                return

    def _run(self):
        while not self.stop.is_set():
            try:
                self.poll()
            except (DeliveryError, OSError, sqlite3.Error, ValueError, TypeError) as exc:
                print("TAPE_FLOW", type(exc).__name__, file=sys.stderr, flush=True)
                self.retry_at = self.clock()+10
            self.wake.wait(5)
            self.wake.clear()

    def close(self):
        self.stop.set()
        self.wake.set()
        self.thread.join(timeout=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("enable", "disable", "status"))
    parser.add_argument("--send", action="store_true", help="Allow future Tape alerts to the dedicated Flow channel")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        since = configure(args.action, send=args.send)
    except (ValueError, DeliveryError) as exc:
        parser.error(str(exc))
    print(f"FLOW_ENABLED {local(since).isoformat()}" if since else "FLOW_DISABLED")


if __name__ == "__main__":
    main()
