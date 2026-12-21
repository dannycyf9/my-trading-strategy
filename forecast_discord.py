"""Publish each live SPX forecast once, independently of the chart and trading loops."""
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import subprocess
import threading

import discord_notifier as discord
import spx_forecast_v2 as v2

LABELS = {"up":"🟢 上涨", "range":"🟡 震荡", "down":"🔴 下跌"}


def current_frame(rows, now):
    ds = now.astimezone(v2.ET).date().isoformat()
    close = v2.session_close_dt(ds)
    for row in rows:
        if row.get("version") != 1 or row.get("ticker") != "SPX":
            continue
        checked = v2.validated_forward_frame(row, now)
        if not checked:
            continue
        day, f, anchor, _ = checked
        try:
            if (day != ds or not anchor <= now < anchor + v2.STEP
                    or anchor not in v2.anchor_schedule(ds)
                    or v2.ts(row["event_at_utc"]) != anchor
                    or v2.ts(f["horizon_end_et"]) != close
                    or f["horizon_end_hm"] != close.strftime("%H:%M")
                    or f["horizon_steps"] != v2.build_horizon_steps(anchor, close)
                    or any(t is None or t <= 0 for p in f["paths"] for t in p["targets"])
                    or abs(sum(p["weight"] for p in f["paths"])-1) > .00002):
                continue
        except v2.ROW_ERRORS:
            continue
        return f


def card(f):
    paths = {p["id"]:p for p in f["paths"]}
    top = max(paths, key=lambda k:paths[k]["weight"])
    lines = []
    for k, label in LABELS.items():
        target = paths[k]["targets"][-1]
        lines.append(f"{label}　**{target:,.2f}**　{paths[k]['weight']:.1%}　({target-f['price']:+.2f} 点)")
    note = " · 30 分钟 GEX 对照不足" if f.get("gex_30m_degraded") else ""
    return dict(event_type="signal", signal_id="SPX-V2-"+f["anchor_hm"].replace(":",""),
                session_date_et=f["date"], embed_username="Pulse 观察台",
                embed_title=f"SPX · {f['anchor_hm']} ET 基准 {f['price']:,.2f} ｜ {LABELS[top]}权重最高",
                embed_fields=[dict(name=f"{f['horizon_end_hm']} ET 收盘情景 · 点位 / 权重 / 变化",
                                   value="\n".join(lines),inline=False)],
                embed_footer=f"{f['date']} · 情景权重未经概率校准 · 仅观察{note}")


def chart(f):
    try:
        result = subprocess.run(["/usr/bin/swift",str(Path(__file__).with_name("forecast_chart.swift"))],
                                input=json.dumps(f).encode(),capture_output=True,timeout=20,check=True,
                                env={"PATH":"/usr/bin:/bin:/usr/sbin:/sbin","HOME":str(Path.home())})
        if result.stdout.startswith(b"\x89PNG\r\n\x1a\n") and len(result.stdout)<=2_000_000:
            return result.stdout
    except (OSError,subprocess.SubprocessError):
        pass
    return None


def publish(f, db, clock):
    event = card(f)
    png = chart(f)
    until = v2.ts(f["anchor_et"])+v2.STEP
    result = discord.deliver_strict(event,channel="pulse",db_path=str(db),chart_png=png,
                                    expires_at=until,now_fn=clock)
    if png and result.get("http_status") in (400,403,413):
        png = None
        result = discord.deliver_strict(event,channel="pulse",db_path=str(db),expires_at=until,now_fn=clock)
    print("SPX forecast",f["anchor_hm"],result["status"],"PNG" if png else "text",flush=True)
    return result


def watch(root, db, stop):
    def clock():
        return datetime.now(v2.UTC)
    ds = clock().astimezone(v2.ET).date().isoformat()
    slots = v2.anchor_schedule(ds)
    if not slots:
        return
    sent = set()
    while not stop.is_set() and (now:=clock()) < slots[-1]+v2.STEP:
        slot = now.astimezone(v2.ET).replace(minute=now.minute//5*5,second=0,microsecond=0)
        delay = 5
        if slot in slots and slot not in sent:
            try:
                with closing(v2.ResearchArchive(root,read_only=True)) as archive:
                    rows = v2.originals(archive,v2.VERSION,ds)
                frame = current_frame(rows,now)
                if frame and not stop.is_set():
                    result = publish(frame,db,clock)
                    if result["status"] == "rate_limited":
                        delay = max(5,float(result.get("retry_after_raw") or 60))
                    else:
                        sent.add(slot)
            except Exception as exc:
                print("SPX forecast unavailable",type(exc).__name__,flush=True)
                delay = 30
        stop.wait(delay)


if __name__ == "__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--send",action="store_true",required=True)
    parser.parse_args()
    watch(v2.DEFAULT_RESEARCH_DIR,v2.DEFAULT_PULSE_DB.parent/"discord_events.sqlite3",threading.Event())
