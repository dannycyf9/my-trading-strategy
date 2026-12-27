"""Manage macOS launchd + caffeinate schedule for unattended SPX monitoring.

Runs `market_monitor.py --watch --shadow --discord` every weekday morning
(default 09:20 ET converted to local system time, e.g. 06:20 AM Pacific).
Never stores secrets in the LaunchAgent plist; `secrets_loader` reads `.env`
(chmod 600) or macOS Keychain at runtime.
"""

from __future__ import annotations

import argparse
import json
import os
import plistlib
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

LABEL = "com.mytradingstrategy.spx-monitor"
ET = ZoneInfo("America/New_York")
REPO_DIR = Path(__file__).resolve().parent
SERVICES = {
    "flow-files": {
        "label": "com.mytradingstrategy.flow-files",
        "script": "flow_file_archive.py",
        "watch_dir": "state/research/flow_files",
    },
    "spx": {
        "label": "com.mytradingstrategy.spx-monitor",
        "script": "market_monitor.py",
        "et_hour": 9,
        "et_minute": 20,
        "stdout": "spx_monitor.stdout.log",
        "stderr": "spx_monitor.stderr.log",
    },
    "gex-buyer": {
        "label": "com.mytradingstrategy.gex-buyer",
        "script": "gex_buyer_monitor.py",
        "et_hour": 9,
        "et_minute": 22,
        "stdout": "gex_buyer.stdout.log",
        "stderr": "gex_buyer.stderr.log",
    },
    "flow": {
        "label": "com.mytradingstrategy.flow-engine",
        "script": "flow_monitor.py",
        "et_hour": 9,
        "et_minute": 24,
        "stdout": "flow_engine.stdout.log",
        "stderr": "flow_engine.stderr.log",
    },
    "pulse": {
        "label": "com.mytradingstrategy.pulse-desk",
        "script": "spx_pulse_desk.py",
        "args": ["--host", "127.0.0.1", "--port", "8765", "--discord", "--discord-min-tier", "2", "--t3-shadow", "--auto-exit-close"],
        "et_hour": 9,
        "et_minute": 26,
        "stdout": "pulse_desk.stdout.log",
        "stderr": "pulse_desk.stderr.log",
    },
    "optimization": {
        "label": "com.mytradingstrategy.optimization",
        "script": "optimization_loop.py",
        "args": ["--scheduled","--free-data","--develop","--send"],
        "et_hour": 16, "et_minute": 25,
        "et_times": [(13,25),(16,25),(20,30),(21,30)],
        "stdout": "optimization.stdout.log", "stderr": "optimization.stderr.log",
    },
    "distiller": {
        "label": "com.mytradingstrategy.junkman-distiller",
        "script": "junkman_distiller.py",
        "args": ["--mode", "auto", "--distill-today", "--skip-if-empty", "--run-rsi-review", "--export-site", "knowledge_hub/exports/share_managed", "--auto-deploy"],
        "et_hour": 20,
        "et_minute": 0,
        "everyday": True,
        "stdout": "junkman_distiller.stdout.log",
        "stderr": "junkman_distiller.stderr.log",
    },
    "trade-review": {
        "label": "com.mytradingstrategy.daily-trade-review",
        "script": "daily_trade_review.py",
        "args": ["--scheduled", "--send"],
        "et_hour": 16,
        "et_minute": 20,
        "et_times": ((13, 20), (16, 20)),
        "stdout": "daily_trade_review.stdout.log",
        "stderr": "daily_trade_review.stderr.log",
    },
    "discord-relay": {
        "label": "com.mytradingstrategy.discord-relay",
        "script": "discord_relay_extension/local_receiver.py",
        "args": ["--host", "127.0.0.1", "--port", "8787", "--path", "/discord-message"],
        "keep_alive": True,
        "stdout": "discord_relay.stdout.log",
        "stderr": "discord_relay.stderr.log",
    },
}


def plist_path(service: str = "spx") -> Path:
    label = SERVICES[service]["label"]
    return Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"


def default_local_start_hm(now: datetime | None = None, service: str = "spx") -> tuple[int, int]:
    spec = SERVICES[service]
    if spec.get("keep_alive") or spec.get("watch_dir"):
        return 0, 0
    local_tz = (now or datetime.now().astimezone()).tzinfo
    today_et = (now.astimezone(ET) if now else datetime.now(ET)).date()
    target_et = datetime(
        today_et.year, today_et.month, today_et.day, spec["et_hour"], spec["et_minute"], tzinfo=ET
    )
    target_local = target_et.astimezone(local_tz)
    return target_local.hour, target_local.minute


def build_plist_dict(
    repo_dir: Path,
    python_bin: str,
    hour: int,
    minute: int,
    service: str = "spx",
    enabled_since: str | None = None,
    with_tail_observe: bool = False,
    with_tail_discord: bool = False,
    with_tail_reversals: bool = False,
) -> dict:
    if service not in SERVICES:
        raise ValueError(f"unknown service: {service}")
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError("hour must be 0..23 and minute must be 0..59")
    spec = SERVICES[service]
    if spec.get("watch_dir"):
        return {
            "Label": spec["label"],
            "ProgramArguments": [python_bin, "-B", str(repo_dir / spec["script"])],
            "WorkingDirectory": str(repo_dir),
            "WatchPaths": [str(repo_dir / spec["watch_dir"])],
            "RunAtLoad": True,
            "StartInterval": 3600,
            "ThrottleInterval": 15,
            "ProcessType": "Background",
            "StandardOutPath": str(repo_dir / "logs/flow_files.stdout.log"),
            "StandardErrorPath": str(repo_dir / "logs/flow_files.stderr.log"),
        }
    if spec.get("keep_alive"):
        return {
            "Label": spec["label"],
            "ProgramArguments": [
                python_bin,
                str(repo_dir / spec["script"]),
                *spec.get("args", []),
            ],
            "WorkingDirectory": str(repo_dir),
            "RunAtLoad": True,
            "KeepAlive": True,
            "ThrottleInterval": 10,
            "StandardOutPath": str(repo_dir / "logs" / spec["stdout"]),
            "StandardErrorPath": str(repo_dir / "logs" / spec["stderr"]),
            "EnvironmentVariables": {
                "PYTHONUNBUFFERED": "1",
                "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
            },
        }
    et_times = spec.get("et_times")
    if et_times:
        delta_min = (hour * 60 + minute) - (int(spec["et_hour"]) * 60 + int(spec["et_minute"]))
        local_slots = [
            (((int(eh) * 60 + int(em) + delta_min) % 1440) // 60, ((int(eh) * 60 + int(em) + delta_min) % 1440) % 60)
            for eh, em in et_times
        ]
        calendar_interval = [
            {"Weekday": day, "Hour": lh, "Minute": lm}
            for lh, lm in local_slots
            for day in range(1, 6)
        ]
    else:
        calendar_interval = (
            {"Hour": hour, "Minute": minute}
            if spec.get("everyday")
            else [{"Weekday": day, "Hour": hour, "Minute": minute} for day in range(1, 6)]
        )
    if service == "optimization":
        calendar_interval.append({"Weekday": 6,"Hour": ((600+delta_min)%1440)//60,
                                  "Minute": (600+delta_min)%60})
    prog_args = [
        "/usr/bin/caffeinate",
        "-ims",
        python_bin,
        str(repo_dir / spec["script"]),
        *spec.get("args", ["--watch", "--shadow", "--discord"]),
    ]
    if service == "trade-review":
        eff_enabled = enabled_since or datetime.now(ET).date().isoformat()
        date.fromisoformat(eff_enabled)
        prog_args.extend(["--enabled-since", eff_enabled])
    if service == "pulse" and (with_tail_observe or with_tail_discord or with_tail_reversals):
        prog_args.append("--tail-observe")
        if with_tail_discord or with_tail_reversals:
            prog_args.append("--tail-discord")
        if with_tail_reversals:
            prog_args.append("--tail-discord-reversals")
    return {
        "Label": spec["label"],
        "ProgramArguments": prog_args,
        "WorkingDirectory": str(repo_dir),
        "StartCalendarInterval": calendar_interval,
        "StandardOutPath": str(repo_dir / "logs" / spec["stdout"]),
        "StandardErrorPath": str(repo_dir / "logs" / spec["stderr"]),
        "EnvironmentVariables": {
            "PYTHONUNBUFFERED": "1",
            "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
        },
    }


def _launchctl_domain() -> str:
    return f"gui/{os.getuid()}"


def _run_launchctl(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["launchctl", *args], capture_output=True, text=True, timeout=10)


def main() -> int:
    parser = argparse.ArgumentParser(description="Manage macOS LaunchAgent for trading monitors")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--preview", action="store_true", help="print generated XML plist without installing")
    group.add_argument("--install", action="store_true", help="write LaunchAgent plist and bootstrap via launchctl")
    group.add_argument("--uninstall", action="store_true", help="bootout and remove LaunchAgent plist")
    group.add_argument("--status", action="store_true", help="check plist existence and launchctl status")
    parser.add_argument("--service", choices=tuple(SERVICES.keys()), default="spx",
                        help="which monitor LaunchAgent to manage (default: spx)")
    parser.add_argument("--hour", type=int, help="override local start hour (0-23)")
    parser.add_argument("--minute", type=int, help="override local start minute (0-59)")
    parser.add_argument("--enabled-since", help="earliest YYYY-MM-DD eligible for trade-review catch-up (default: today ET)")
    parser.add_argument("--with-tail-observe", action="store_true", help="for --service pulse, append --tail-observe")
    parser.add_argument("--with-tail-discord", action="store_true", help="for --service pulse, append --tail-observe --tail-discord")
    parser.add_argument("--with-tail-reversals", action="store_true", help="for --service pulse, also append --tail-discord-reversals")
    args = parser.parse_args()

    label = SERVICES[args.service]["label"]
    default_h, default_m = default_local_start_hm(service=args.service)
    hour = default_h if args.hour is None else args.hour
    minute = default_m if args.minute is None else args.minute
    target_plist = plist_path(args.service)

    if args.preview:
        payload = build_plist_dict(
            REPO_DIR, sys.executable, hour, minute, service=args.service,
            enabled_since=args.enabled_since,
            with_tail_observe=bool(args.with_tail_observe),
            with_tail_discord=bool(args.with_tail_discord),
            with_tail_reversals=bool(args.with_tail_reversals),
        )
        print(plistlib.dumps(payload).decode("utf-8"), end="")
        return 0

    if args.status:
        loaded = False
        if sys.platform == "darwin":
            proc = _run_launchctl(["print", f"{_launchctl_domain()}/{label}"])
            loaded = proc.returncode == 0
        print(json.dumps({
            "service": args.service,
            "label": label,
            "plist_path": str(target_plist),
            "plist_exists": target_plist.exists(),
            "loaded": loaded,
        }, ensure_ascii=False, indent=2))
        return 0

    if sys.platform != "darwin":
        print(json.dumps({"status": "UNSUPPORTED", "reason": "launchd requires macOS"}, ensure_ascii=False), file=sys.stderr)
        return 2

    domain = _launchctl_domain()
    if args.uninstall:
        _run_launchctl(["bootout", f"{domain}/{label}"])
        removed = False
        if target_plist.exists():
            target_plist.unlink()
            removed = True
        print(json.dumps({
            "status": "UNINSTALLED",
            "service": args.service,
            "label": label,
            "plist_removed": removed,
        }, ensure_ascii=False, indent=2))
        return 0

    # --install
    if args.service == "flow-files":
        try:
            import pyarrow.parquet
        except ImportError:
            parser.error("use the Flow Parquet Python environment for --install")
        (REPO_DIR / SERVICES[args.service]["watch_dir"]).mkdir(parents=True, exist_ok=True)
    (REPO_DIR / "logs").mkdir(parents=True, exist_ok=True)
    target_plist.parent.mkdir(parents=True, exist_ok=True)
    payload = build_plist_dict(
        REPO_DIR, sys.executable, hour, minute, service=args.service,
        enabled_since=args.enabled_since,
        with_tail_observe=bool(args.with_tail_observe),
        with_tail_discord=bool(args.with_tail_discord),
        with_tail_reversals=bool(args.with_tail_reversals),
    )
    target_plist.write_bytes(plistlib.dumps(payload))

    _run_launchctl(["bootout", f"{domain}/{label}"])
    boot = _run_launchctl(["bootstrap", domain, str(target_plist)])
    if boot.returncode != 0:
        print(json.dumps({
            "status": "INSTALL_FAILED",
            "reason": (boot.stderr or boot.stdout or "launchctl bootstrap failed").strip()[:200],
        }, ensure_ascii=False), file=sys.stderr)
        return 2

    summary = {
        "status": "INSTALLED",
        "service": args.service,
        "label": label,
        "plist_path": str(target_plist),
        "note": "Keep Mac mini AC sleep disabled: System Settings -> Energy -> Prevent automatic sleeping when display is off",
    }
    if SERVICES[args.service].get("watch_dir"):
        summary["mode"] = "watch_directory"
    elif SERVICES[args.service].get("keep_alive"):
        summary["mode"] = "keep_alive"
    else:
        summary["local_start_time"] = f"{hour:02d}:{minute:02d}"
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
