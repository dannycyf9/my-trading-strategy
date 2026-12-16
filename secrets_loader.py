"""Local secret loader for Nightwatch and Discord credentials.

Resolution order (highest priority first):
1. Process environment variables (`os.environ`)
2. macOS Keychain (`security find-generic-password`, darwin only)
3. Gitignored local `.env` file with strict `0600` permissions

Secrets are never printed, logged, or committed to Git.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

SERVICE_NAME = "my-trading-strategy"
DEFAULT_ENV_PATH = Path(__file__).resolve().parent / ".env"
MANAGED_KEYS = (
    "YEHANGSHE_API_KEY",
    "APCA_API_KEY_ID",
    "APCA_API_SECRET_KEY",
    "DISCORD_SPX_WEBHOOK_URL",
    "DISCORD_OPS_WEBHOOK_URL",
    "DISCORD_REPORT_WEBHOOK_URL",
    "DISCORD_PREMARKET_WEBHOOK_URL",
    "DISCORD_GEX_BUYER_WEBHOOK_URL",
    "DISCORD_FLOW_WEBHOOK_URL",
    "DISCORD_PULSE_WEBHOOK_URL",
    "DISCORD_TAIL_WEBHOOK_URL",
    "GEMINI_API_KEY",
    "OPENAI_API_KEY",
)
_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class SecretError(RuntimeError):
    pass


def _validate_key(name: str) -> None:
    if not isinstance(name, str) or not _KEY_RE.fullmatch(name):
        raise SecretError("invalid secret key name")


def _validate_value(value: str, *, allow_spaces: bool = False) -> str:
    if not isinstance(value, str) or not value:
        raise SecretError("secret value must be a non-empty string")
    for ch in value:
        code = ord(ch)
        if code < 32 or code == 127:
            raise SecretError("secret value contains control characters")
        if not allow_spaces and (ch.isspace() or ch in ('"', "'", "\\")):
            raise SecretError("secret value contains unsafe whitespace or quote characters")
    return value


def parse_dotenv(text: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if not _KEY_RE.fullmatch(key):
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        if val:
            parsed[key] = val
    return parsed


def read_dotenv(path: Path | None = None) -> dict[str, str]:
    path = DEFAULT_ENV_PATH if path is None else path
    if not path.exists():
        return {}
    if os.name == "posix":
        mode = stat.S_IMODE(path.stat().st_mode)
        if (mode & 0o077) != 0:
            raise SecretError(f"{path.name} permissions too open; run: chmod 600 {path}")
    return parse_dotenv(path.read_text(encoding="utf-8"))


def read_keychain(name: str, service: str = SERVICE_NAME) -> str | None:
    if sys.platform != "darwin":
        return None
    try:
        proc = subprocess.run(
            ["security", "find-generic-password", "-s", service, "-a", name, "-w"],
            capture_output=True,
            text=True,
            timeout=3,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return None
    if proc.returncode != 0:
        return None
    val = proc.stdout.strip()
    return val or None


def get_secret(
    name: str,
    *,
    env_path: Path | None = None,
    allow_keychain: bool = True,
    allow_dotenv: bool = True,
) -> str | None:
    env_val = (os.environ.get(name) or "").strip()
    if env_val:
        return env_val
    if allow_keychain:
        kc_val = read_keychain(name)
        if kc_val:
            return kc_val
    if allow_dotenv:
        dot_val = (read_dotenv(env_path).get(name) or "").strip()
        if dot_val:
            return dot_val
    return None


def secret_source(
    name: str,
    *,
    env_path: Path | None = None,
    allow_keychain: bool = True,
    allow_dotenv: bool = True,
) -> str | None:
    if (os.environ.get(name) or "").strip():
        return "env"
    if allow_keychain and read_keychain(name):
        return "keychain"
    if allow_dotenv and (read_dotenv(env_path).get(name) or "").strip():
        return "dotenv"
    return None


def write_dotenv(updates: dict[str, str], path: Path | None = None) -> None:
    path = DEFAULT_ENV_PATH if path is None else path
    clean_updates: dict[str, str] = {}
    for k, v in updates.items():
        _validate_key(k)
        clean_updates[k] = _validate_value(v, allow_spaces=False)

    existing: dict[str, str] = {}
    if path.exists():
        existing = parse_dotenv(path.read_text(encoding="utf-8"))
    merged = {**existing, **clean_updates}

    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# Local trading credentials (chmod 600, gitignored)"]
    for k, v in merged.items():
        lines.append(f"{k}={v}")
    content = "\n".join(lines) + "\n"

    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.close(fd)
        fd2 = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd2, content.encode("utf-8"))
        finally:
            os.close(fd2)
        if os.name == "posix":
            os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
        if os.name == "posix":
            os.chmod(path, 0o600)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def write_keychain(name: str, value: str, service: str = SERVICE_NAME) -> None:
    if sys.platform != "darwin":
        raise SecretError("macOS Keychain backend is only supported on darwin")
    _validate_key(name)
    _validate_value(service, allow_spaces=False)
    clean_val = _validate_value(value, allow_spaces=False)
    cmd_line = f'add-generic-password -U -s {service} -a {name} -w "{clean_val}"\n'
    try:
        proc = subprocess.run(
            ["security", "-i"],
            input=cmd_line,
            text=True,
            capture_output=True,
            timeout=5,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        raise SecretError(f"Keychain write failed: {exc}") from None
    if proc.returncode != 0:
        raise SecretError("macOS Keychain rejected secret update")


def _status_report(env_path: Path | None = None) -> dict[str, str]:
    report: dict[str, str] = {}
    for key in MANAGED_KEYS:
        try:
            src = secret_source(key, env_path=env_path)
            report[key] = f"SET ({src})" if src else "MISSING"
        except SecretError as exc:
            report[key] = f"ERROR ({exc})"
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Configure or inspect local trading credentials")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--setup", action="store_true", help="interactively save credentials (hidden input)")
    group.add_argument("--check", action="store_true", help="show credential availability and source without values")
    parser.add_argument(
        "--backend",
        choices=("dotenv", "keychain"),
        default="dotenv",
        help="storage backend for --setup (default: dotenv chmod 600)",
    )
    args = parser.parse_args()

    if args.check:
        print(json.dumps(_status_report(), ensure_ascii=False, indent=2))
        return 0

    updates: dict[str, str] = {}
    status_map = _status_report()
    try:
        for key in MANAGED_KEYS:
            current_status = status_map.get(key, "MISSING")
            val = getpass.getpass(f"{key} [{current_status}] (hidden, press Enter to keep/skip): ").strip()
            if val:
                updates[key] = val
    except EOFError:
        print("Hidden input unavailable; run --setup in an interactive Terminal.", file=sys.stderr)
        return 2

    if not updates:
        print(json.dumps({"status": "UNCHANGED", "keys": _status_report()}, ensure_ascii=False, indent=2))
        return 0

    try:
        if args.backend == "keychain":
            for k, v in updates.items():
                write_keychain(k, v)
        else:
            write_dotenv(updates)
    except SecretError as exc:
        print(json.dumps({"status": "FAILED", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2

    print(json.dumps({"status": "SAVED", "backend": args.backend, "keys": _status_report()}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
