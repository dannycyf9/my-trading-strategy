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
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

LABEL = "com.mytradingstrategy.spx-monitor"
ET = ZoneInfo("America/New_York")
REPO_DIR = Path(__file__).resolve().parent


def plist_path() -> Path:
    return Path.home() / "Library" / "LaunchAgents" / f"{LABEL}.plist"


def default_local_start_hm(now: datetime | None = None) -> tuple[int, int]:
    local_tz = (now or datetime.now().astimezone()).tzinfo
    today_et = (now.astimezone(ET) if now else datetime.now(ET)).date()
    target_et = datetime(today_et.year, today_et.month, today_et.day, 9, 20, tzinfo=ET)
    target_local = target_et.astimezone(local_tz)
    return target_local.hour, target_local.minute


def build_plist_dict(repo_dir: Path, python_bin: str, hour: int, minute: int) -> dict:
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError("hour must be 0..23 and minute must be 0..59")
    return {
        "Label": LABEL,
        "ProgramArguments": [
            "/usr/bin/caffeinate",
            "-ims",
            python_bin,
            str(repo_dir / "market_monitor.py"),
            "--watch",
            "--shadow",
            "--discord",
        ],
        "WorkingDirectory": str(repo_dir),
        "StartCalendarInterval": [
            {"Weekday": day, "Hour": hour, "Minute": minute}
            for day in range(1, 6)
        ],
        "StandardOutPath": str(repo_dir / "logs" / "spx_monitor.stdout.log"),
        "StandardErrorPath": str(repo_dir / "logs" / "spx_monitor.stderr.log"),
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
    parser = argparse.ArgumentParser(description="Manage macOS LaunchAgent for SPX monitor")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--preview", action="store_true", help="print generated XML plist without installing")
    group.add_argument("--install", action="store_true", help="write LaunchAgent plist and bootstrap via launchctl")
    group.add_argument("--uninstall", action="store_true", help="bootout and remove LaunchAgent plist")
    group.add_argument("--status", action="store_true", help="check plist existence and launchctl status")
    parser.add_argument("--hour", type=int, help="override local start hour (0-23)")
    parser.add_argument("--minute", type=int, help="override local start minute (0-59)")
    args = parser.parse_args()

    default_h, default_m = default_local_start_hm()
    hour = default_h if args.hour is None else args.hour
    minute = default_m if args.minute is None else args.minute
    target_plist = plist_path()

    if args.preview:
        payload = build_plist_dict(REPO_DIR, sys.executable, hour, minute)
        print(plistlib.dumps(payload).decode("utf-8"), end="")
        return 0

    if args.status:
        loaded = False
        if sys.platform == "darwin":
            proc = _run_launchctl(["print", f"{_launchctl_domain()}/{LABEL}"])
            loaded = proc.returncode == 0
        print(json.dumps({
            "label": LABEL,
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
        _run_launchctl(["bootout", f"{domain}/{LABEL}"])
        removed = False
        if target_plist.exists():
            target_plist.unlink()
            removed = True
        print(json.dumps({
            "status": "UNINSTALLED",
            "label": LABEL,
            "plist_removed": removed,
        }, ensure_ascii=False, indent=2))
        return 0

    # --install
    (REPO_DIR / "logs").mkdir(parents=True, exist_ok=True)
    target_plist.parent.mkdir(parents=True, exist_ok=True)
    payload = build_plist_dict(REPO_DIR, sys.executable, hour, minute)
    target_plist.write_bytes(plistlib.dumps(payload))

    _run_launchctl(["bootout", f"{domain}/{LABEL}"])
    boot = _run_launchctl(["bootstrap", domain, str(target_plist)])
    if boot.returncode != 0:
        print(json.dumps({
            "status": "INSTALL_FAILED",
            "reason": (boot.stderr or boot.stdout or "launchctl bootstrap failed").strip()[:200],
        }, ensure_ascii=False), file=sys.stderr)
        return 2

    print(json.dumps({
        "status": "INSTALLED",
        "label": LABEL,
        "plist_path": str(target_plist),
        "local_start_time": f"{hour:02d}:{minute:02d}",
        "note": "Keep Mac mini AC sleep disabled: System Settings -> Energy -> Prevent automatic sleeping when display is off",
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
