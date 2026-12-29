"""Isolated Discord delivery adapter for TD-031 (`#qullamaggie-setup`, TC-41).

- Hard-disabled by default (`send_enabled=False` -> `"DISABLED"`).
- Strict channel whitelist: ONLY `"equity_swing"` -> `"DISCORD_EQUITY_SWING_WEBHOOK_URL"`.
  NEVER falls back to `"spx"` or any existing channel/webhook.
- Blocks `"filled"` / `"exit_fill"` events without a non-empty `broker_order_id`.
- Dedicated SQLite dedup keyed by `run_id:ledger:event_id:event_type` so multiple
  partial exits on the same trade/session never collide.
- Opt-in live HTTPS delivery requires BOTH `send_enabled=True` AND `live_http=True`
  (CLI requires explicit `--send`). Redirects are blocked and uncertain network
  errors remain in the dedup table as `UNCERTAIN` to prevent double posting.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from fractions import Fraction as F
import getpass
import json
import math
import time
from pathlib import Path
import re
import sqlite3
import sys
import urllib.error
import urllib.request

CHANNEL_WEBHOOK_ENV = {
    "equity_swing": "DISCORD_EQUITY_SWING_WEBHOOK_URL",
}
DISCORD_CHANNEL_LABEL = "#qullamaggie-setup"
WEBHOOK_RE = re.compile(r"https://discord\.com/api/webhooks/[0-9]+/[A-Za-z0-9_-]+\Z")
DEFAULT_NOTIFY_DB = Path("state/equity_swing_discord.sqlite3")
_FILL_EVENT_TYPES = frozenset({"filled", "exit_fill"})


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _fmt_price(val: object) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, F):
        dec = Decimal(val.numerator) / Decimal(val.denominator)
        return f"${dec:.2f}"
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return f"${float(val):.2f}"
    return str(val)


def _fmt_signed_usd(val: object) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, F):
        dec = Decimal(val.numerator) / Decimal(val.denominator)
    elif isinstance(val, (int, float)) and not isinstance(val, bool):
        dec = Decimal(str(val))
    else:
        return str(val)
    sign = "+" if dec >= 0 else "-"
    return f"{sign}${abs(dec):,.2f}"


def _fmt_pct(val: object) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, F):
        dec = (Decimal(val.numerator) / Decimal(val.denominator)) * Decimal(100)
        return f"{dec:.2f}%"
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return f"{float(val) * 100:.2f}%"
    return str(val)


def _fmt_dt(val: object) -> str:
    if isinstance(val, datetime):
        return val.isoformat()
    return str(val)


def _safe_username(raw: str) -> str:
    cleaned = re.sub(r"(?i)(discord|clyde)", "策略", raw).strip()
    return (cleaned or "Qullamaggie 正股模拟盘")[:80]


def _default_env_path(explicit: Path | str | None = None) -> Path | None:
    if explicit is not None:
        return Path(explicit)
    module_root = Path(__file__).resolve().parent.parent
    candidates = [Path.cwd() / ".env", module_root / ".env"]
    if module_root.parent.name == "work":
        candidates.append(module_root.parent.parent / ".env")
    for cand in candidates:
        if cand.exists():
            return cand
    if module_root.parent.name == "work":
        return module_root.parent.parent / ".env"
    return module_root / ".env"


def _parse_retry_after_seconds(raw: str | None) -> int | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        return max(0, int(text))
    except ValueError:
        pass
    try:
        secs = math.ceil(float(text))
        return max(0, secs)
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = math.ceil((dt - datetime.now(timezone.utc)).total_seconds())
        return max(0, delta)
    except (TypeError, ValueError):
        return None


def _default_webhook_resolver(env_key: str, env_path: Path | None = None) -> str | None:
    if env_key != "DISCORD_EQUITY_SWING_WEBHOOK_URL":
        raise ValueError(f"DISALLOWED_ENV_KEY:{env_key}")
    from secrets_loader import get_secret
    return get_secret(env_key, env_path=_default_env_path(env_path))


def _default_http_transport(url: str, payload: dict, timeout_s: float) -> tuple[int, dict[str, str]]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "User-Agent": "equity-swing-notifier/1.0",
        },
    )
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(req, timeout=timeout_s) as resp:
            status = int(resp.getcode() or 0)
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return status, headers
    except urllib.error.HTTPError as exc:
        headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else ())}
        status = int(exc.code)
        exc.close()
        return status, headers


@dataclass(frozen=True)
class NotificationEvent:
    run_id: str
    ledger: str
    event_id: str
    event_type: str
    channel: str
    summary: str
    broker_order_id: str | None = None
    title: str = ""
    fields: tuple[tuple[str, str, bool], ...] = ()
    footer: str = ""
    color: int | None = None
    synthetic: bool = False

    @property
    def dedup_key(self) -> str:
        return f"{self.run_id}:{self.ledger}:{self.event_id}:{self.event_type}"


def _default_color(event: NotificationEvent) -> int:
    if isinstance(event.color, int) and not isinstance(event.color, bool):
        return event.color
    if event.event_type in ("fault",):
        return 0xEF4444
    if event.event_type in ("shadow_open", "filled"):
        return 0x22C55E
    if event.event_type in ("shadow_close", "exit_fill"):
        return 0x3B82F6
    if event.event_type == "signal":
        return 0xF59E0B
    if event.event_type == "daily_summary":
        return 0x6366F1
    return 0x64748B


def _default_badge(event: NotificationEvent) -> str:
    if event.event_type in ("shadow_open", "shadow_close"):
        badge = "本地模拟｜非券商订单"
    elif event.event_type in ("signal", "exit_signal"):
        badge = "仅研究信号｜未下单"
    elif event.event_type in _FILL_EVENT_TYPES:
        badge = "券商确认成交"
    elif event.event_type == "connection_test":
        badge = "连接测试｜无交易"
    elif event.event_type == "fault":
        badge = "故障告警｜需人工核查"
    else:
        badge = "研究摘要｜非交易建议"
    if event.synthetic:
        badge = f"【合成演练】{badge}"
    return badge


def build_discord_payload(event: NotificationEvent) -> dict:
    """Build a Discord Rich Embed payload respecting API limits and truthful badges."""
    if event.event_type in _FILL_EVENT_TYPES and not (event.broker_order_id and event.broker_order_id.strip()):
        raise ValueError("FILL_REQUIRES_BROKER_ORDER_ID")
    badge = _default_badge(event)
    raw_title = event.title.strip() if event.title else f"TD-031 {event.event_type}"
    if event.synthetic and "【合成演练】" not in raw_title:
        raw_title = f"【合成演练】{raw_title}"
    title = raw_title[:256]

    embed_fields: list[dict] = []
    for name, value, inline in event.fields:
        clean_name = str(name).strip()[:256]
        clean_val = str(value).strip()[:1024]
        if clean_name and clean_val:
            embed_fields.append({"name": clean_name, "value": clean_val, "inline": bool(inline)})
        if len(embed_fields) >= 25:
            break

    footer_base = event.footer.strip() if event.footer else badge
    if DISCORD_CHANNEL_LABEL not in footer_base:
        footer_base = f"{footer_base} · {DISCORD_CHANNEL_LABEL}"
    if event.synthetic and "【合成演练】" not in footer_base:
        footer_base = f"【合成演练】{footer_base}"
    footer_text = f"{footer_base} · {event.dedup_key}"[:2048]

    embed: dict = {
        "title": title,
        "description": str(event.summary).strip()[:4096],
        "color": _default_color(event),
        "footer": {"text": footer_text},
    }
    if embed_fields:
        embed["fields"] = embed_fields

    return {
        "username": _safe_username("Qullamaggie 正股模拟盘"),
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def event_from_long_signal(
    run_id: str,
    security: str,
    symbol: str,
    intent,
    *,
    synthetic: bool = False,
) -> NotificationEvent:
    setup = getattr(intent, "setup", "BREAKOUT")
    tags = ",".join(getattr(intent, "tags", (setup,)))
    fields: list[tuple[str, str, bool]] = [
        ("标的", f"{symbol} ({security})", True),
        ("Setup / 标签", f"{setup} [{tags}]", True),
        ("决策时间", _fmt_dt(intent.decision), True),
        ("可执行槽", _fmt_dt(intent.slot), True),
        ("参考价", _fmt_price(intent.ref), True),
        ("初始止损", _fmt_price(intent.stop), True),
        ("单笔风险上限", _fmt_pct(getattr(intent, "risk_pct", F(3, 400))), True),
        ("退出均线", f"SMA{getattr(intent, 'exit_sma_len', 10)}", True),
    ]
    if setup == "EP":
        fields.append(("跳空幅度", _fmt_pct(getattr(intent, "gap_pct", F(0))), True))
        fields.append(("开盘量比", f"{float(getattr(intent, 'open_vol_ratio', F(0))):.2f}x", True))
        fields.append(("新闻状态", str(getattr(intent, "news_status", "MISSING")), True))
    else:
        fields.append(("量能Pace", f"{float(intent.pace):.2f}x", True))
        fields.append(("枢轴价", _fmt_price(intent.pivot), True))
    event_id = f"{security}:{_fmt_dt(intent.decision)}:signal"
    return NotificationEvent(
        run_id=run_id,
        ledger="qstock_long",
        event_id=event_id,
        event_type="signal",
        channel="equity_swing",
        summary=f"{symbol} 触发 {setup} 仅研究信号｜未下单（参考 {_fmt_price(intent.ref)}，止损 {_fmt_price(intent.stop)}）。",
        title=f"📣 {symbol} {setup} 候选信号｜仅研究未下单",
        fields=tuple(fields),
        footer="仅研究信号｜未下单",
        synthetic=synthetic,
    )


def event_from_short_signal(
    run_id: str,
    security: str,
    symbol: str,
    intent,
    *,
    synthetic: bool = False,
) -> NotificationEvent:
    tags = ",".join(getattr(intent, "tags", (intent.trigger,)))
    fields: list[tuple[str, str, bool]] = [
        ("标的", f"{symbol} ({security})", True),
        ("模式", "PARABOLIC_SHORT 仅观察", True),
        ("触发 / 标签", f"{intent.trigger} [{tags}]", True),
        ("决策时间", _fmt_dt(intent.decision), True),
        ("可执行槽", _fmt_dt(intent.slot), True),
        ("参考价", _fmt_price(intent.ref), True),
        ("HOD", _fmt_price(intent.hod), True),
        ("VWAP", _fmt_price(intent.vwap_signal) if intent.vwap_signal is not None else "N/A", True),
        ("前日 SMA10", _fmt_price(intent.prev_sma10), True),
        ("市场状态", str(intent.regime_name), True),
    ]
    event_id = f"{security}:{_fmt_dt(intent.decision)}:short_signal"
    return NotificationEvent(
        run_id=run_id,
        ledger="qstock_short_obs",
        event_id=event_id,
        event_type="signal",
        channel="equity_swing",
        summary=f"{symbol} 触发 PARABOLIC_SHORT 仅观察信号｜独立观察账本，不占用多头资金，未下单。",
        title=f"👀 {symbol} PARABOLIC_SHORT 仅观察｜未下单",
        fields=tuple(fields),
        footer="仅研究信号｜未下单 · PARABOLIC_SHORT 仅观察",
        synthetic=synthetic,
    )


def event_from_portfolio_event(
    run_id: str,
    ledger: str,
    ev: dict,
    *,
    symbol: str | None = None,
    setup: str | None = None,
    synthetic: bool = False,
) -> NotificationEvent | None:
    reason = str(ev.get("reason", ""))
    if reason == "REBASE":
        return None
    sec = str(ev.get("security", ""))
    disp = symbol or sec
    eid = str(ev.get("event_id") or f"{ev.get('trade_id', sec)}#{ev.get('seq', 0)}")
    is_open = reason == "OPEN"
    event_type = "shadow_open" if is_open else "shadow_close"
    fields: list[tuple[str, str, bool]] = [
        ("标的", f"{disp} ({sec})" if symbol else sec, True),
        ("账本", ledger, True),
        ("原因", reason, True),
        ("数量", str(abs(int(ev.get("qty", 0)))), True),
        ("成交价", _fmt_price(ev.get("price")), True),
        ("费用", _fmt_price(ev.get("fee")), True),
        ("剩余股数", str(ev.get("remaining", 0)), True),
        ("时间", _fmt_dt(ev.get("at")), True),
    ]
    if setup:
        fields.insert(2, ("Setup", setup, True))
    if not is_open:
        fields.append(("净盈亏", _fmt_signed_usd(ev.get("net_pnl")), True))
    title = (
        f"🟢 {disp} 本地模拟开仓｜{reason}"
        if is_open
        else f"🔵 {disp} 本地模拟平仓｜{reason} ({_fmt_signed_usd(ev.get('net_pnl'))})"
    )
    summary = (
        f"{disp} 本地模拟{'开仓' if is_open else '平仓'}（假设成交，非券商订单）。"
    )
    return NotificationEvent(
        run_id=run_id,
        ledger=ledger,
        event_id=eid,
        event_type=event_type,
        channel="equity_swing",
        summary=summary,
        title=title,
        fields=tuple(fields),
        footer="本地模拟｜非券商订单",
        synthetic=synthetic,
    )


def event_from_short_event(
    run_id: str,
    ledger: str,
    ev: dict,
    *,
    symbol: str | None = None,
    synthetic: bool = False,
) -> NotificationEvent | None:
    reason = str(ev.get("reason", ""))
    if reason == "BORROW_FEE":
        return None
    sec = str(ev.get("security", ""))
    disp = symbol or sec
    is_open = reason.startswith("SHORT_OPEN")
    event_type = "shadow_open" if is_open else "shadow_close"
    eid = str(ev.get("event_id") or f"{ev.get('trade_id', sec)}:{reason}:{_fmt_dt(ev.get('at'))}")
    fields: list[tuple[str, str, bool]] = [
        ("标的", f"{disp} ({sec})" if symbol else sec, True),
        ("模式", "PARABOLIC_SHORT 仅观察", True),
        ("账本", ledger, True),
        ("原因", reason, True),
        ("数量", str(abs(int(ev.get("qty", 0)))), True),
        ("成交价", _fmt_price(ev.get("price")), True),
        ("费用", _fmt_price(ev.get("fee")), True),
        ("剩余股数", str(ev.get("remaining", 0)), True),
        ("时间", _fmt_dt(ev.get("at")), True),
    ]
    if not is_open:
        fields.append(("净盈亏", _fmt_signed_usd(ev.get("net_pnl")), True))
    title = (
        f"🟣 {disp} PARABOLIC_SHORT 仅观察开仓｜{reason}"
        if is_open
        else f"🔵 {disp} PARABOLIC_SHORT 仅观察回补｜{reason} ({_fmt_signed_usd(ev.get('net_pnl'))})"
    )
    summary = (
        f"{disp} PARABOLIC_SHORT 仅观察{'模拟卖空' if is_open else '模拟回补'}（独立观察账本，非券商订单）。"
    )
    return NotificationEvent(
        run_id=run_id,
        ledger=ledger,
        event_id=eid,
        event_type=event_type,
        channel="equity_swing",
        summary=summary,
        title=title,
        fields=tuple(fields),
        footer="本地模拟｜非券商订单 · PARABOLIC_SHORT 仅观察",
        synthetic=synthetic,
    )


def event_from_daily_row(
    run_id: str,
    ledger: str,
    row: dict,
    *,
    open_count: int = 0,
    synthetic: bool = False,
) -> NotificationEvent:
    day = row["day"].isoformat() if hasattr(row.get("day"), "isoformat") else str(row.get("day", ""))
    status = str(row.get("status", "UNKNOWN"))
    is_fault = status in ("UNKNOWN_MARK", "CAP_BREACH_UNRESOLVED")
    event_type = "fault" if is_fault else "daily_summary"
    fields: list[tuple[str, str, bool]] = [
        ("交易日", day, True),
        ("状态", status, True),
        ("持仓数", str(open_count), True),
        ("现金", _fmt_price(row.get("cash")), True),
        ("未结算", _fmt_price(row.get("unsettled")), True),
        ("权益", _fmt_price(row.get("equity")), True),
        ("当日变动", _fmt_signed_usd(row.get("delta")), True),
    ]
    title = (
        f"⚠️ {ledger} 日终异常｜{status} ({day})"
        if is_fault
        else f"📊 {ledger} 日终汇总｜{day} ({_fmt_signed_usd(row.get('delta'))})"
    )
    summary = (
        f"账本 {ledger} 在 {day} 出现 {status}，需人工核查，禁止自动补填或解锁。"
        if is_fault
        else f"账本 {ledger} 在 {day} 收盘核对完成（状态：{status}）。"
    )
    return NotificationEvent(
        run_id=run_id,
        ledger=ledger,
        event_id=f"daily:{day}:{status}",
        event_type=event_type,
        channel="equity_swing",
        summary=summary,
        title=title,
        fields=tuple(fields),
        footer="故障告警｜需人工核查" if is_fault else "本地模拟｜非券商订单",
        synthetic=synthetic,
    )


class EquitySwingNotifier:
    """Isolated notification gate with strict channel, dedup, and opt-in live HTTPS delivery."""

    def __init__(
        self,
        db_path: Path | str,
        *,
        send_enabled: bool = False,
        live_http: bool = False,
        webhook_resolver: Callable[[str], str | None] | None = None,
        transport: Callable[[str, dict, float], tuple[int, dict[str, str]]] | None = None,
        timeout_s: float = 10.0,
    ) -> None:
        self.db_path = Path(db_path)
        self.send_enabled = bool(send_enabled)
        self.live_http = bool(live_http)
        self._webhook_resolver = webhook_resolver
        self._transport = transport
        self.timeout_s = float(timeout_s)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """CREATE TABLE IF NOT EXISTS equity_swing_notifications (
                    dedup_key TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    ledger TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    broker_order_id TEXT,
                    status TEXT NOT NULL DEFAULT 'RECORDED_DRY_RUN',
                    http_status INTEGER,
                    retry_after_s INTEGER
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS equity_swing_dry_run_log (
                    dedup_key TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    ledger TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    broker_order_id TEXT
                )"""
            )
            existing_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(equity_swing_notifications)").fetchall()
            }
            if "status" not in existing_cols:
                conn.execute(
                    "ALTER TABLE equity_swing_notifications "
                    "ADD COLUMN status TEXT NOT NULL DEFAULT 'RECORDED_DRY_RUN'"
                )
            if "http_status" not in existing_cols:
                conn.execute("ALTER TABLE equity_swing_notifications ADD COLUMN http_status INTEGER")
            if "retry_at" not in existing_cols:
                conn.execute("ALTER TABLE equity_swing_notifications ADD COLUMN retry_at REAL")
            if "retry_after_s" not in existing_cols:
                conn.execute("ALTER TABLE equity_swing_notifications ADD COLUMN retry_after_s INTEGER")
            conn.execute("COMMIT")

    def resolve_env_key(self, channel: str) -> str:
        if channel not in CHANNEL_WEBHOOK_ENV:
            raise ValueError(f"DISALLOWED_CHANNEL:{channel}")
        return CHANNEL_WEBHOOK_ENV[channel]

    def _update_status(
        self,
        dedup_key: str,
        status: str,
        *,
        http_status: int | None = None,
        retry_after_s: int | None = None,
    ) -> None:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE equity_swing_notifications "
                "SET status = ?, http_status = ?, retry_after_s = ?, retry_at = ? "
                "WHERE dedup_key = ?",
                (status, http_status, retry_after_s, None if retry_after_s is None else time.time() + retry_after_s, dedup_key),
            )
            conn.execute("COMMIT")

    def dispatch(self, event: NotificationEvent) -> dict:
        env_key = self.resolve_env_key(event.channel)
        if not event.run_id or not event.ledger or not event.event_id or not event.event_type:
            raise ValueError("INCOMPLETE_EVENT_KEY")
        if event.event_type in _FILL_EVENT_TYPES and not (event.broker_order_id and event.broker_order_id.strip()):
            raise ValueError("FILL_REQUIRES_BROKER_ORDER_ID")

        if not self.send_enabled:
            return {
                "status": "DISABLED",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }

        if not self.live_http:
            with closing(self._connect()) as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "INSERT OR IGNORE INTO equity_swing_dry_run_log "
                    "(dedup_key, run_id, ledger, event_id, event_type, channel, summary, broker_order_id) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        event.dedup_key,
                        event.run_id,
                        event.ledger,
                        event.event_id,
                        event.event_type,
                        event.channel,
                        event.summary,
                        event.broker_order_id,
                    ),
                )
                inserted = cur.rowcount == 1
                conn.execute("COMMIT")

            if not inserted:
                return {
                    "status": "DUPLICATE_SUPPRESSED",
                    "dedup_key": event.dedup_key,
                    "webhook_env_key": env_key,
                    "sent": False,
                }
            return {
                "status": "RECORDED_DRY_RUN",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }

        # Live opt-in delivery: resolve webhook strictly for DISCORD_EQUITY_SWING_WEBHOOK_URL.
        resolver = self._webhook_resolver or _default_webhook_resolver
        webhook_url = resolver(env_key)
        if not webhook_url or not str(webhook_url).strip():
            return {
                "status": "MISSING_WEBHOOK",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }
        webhook_url = str(webhook_url).strip()
        if not WEBHOOK_RE.fullmatch(webhook_url):
            return {
                "status": "INVALID_WEBHOOK_URL",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }

        payload = build_discord_payload(event)
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT status, retry_at FROM equity_swing_notifications WHERE dedup_key = ?",
                (event.dedup_key,),
            ).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO equity_swing_notifications "
                    "(dedup_key, run_id, ledger, event_id, event_type, channel, summary, broker_order_id, status) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')",
                    (
                        event.dedup_key,
                        event.run_id,
                        event.ledger,
                        event.event_id,
                        event.event_type,
                        event.channel,
                        event.summary,
                        event.broker_order_id,
                    ),
                )
                proceed = True
            elif (existing["status"] == "RECORDED_DRY_RUN" or (
                    existing["status"] == "RATE_LIMITED" and existing["retry_at"] is not None
                    and time.time() >= existing["retry_at"])):
                # Upgrade legacy pre-separation dry-run row so real --send is never blocked.
                conn.execute(
                    "UPDATE equity_swing_notifications "
                    "SET status = 'PENDING', http_status = NULL, retry_after_s = NULL, retry_at = NULL "
                    "WHERE dedup_key = ?",
                    (event.dedup_key,),
                )
                proceed = True
            else:
                proceed = False
            conn.execute("COMMIT" if proceed else "ROLLBACK")

        if not proceed:
            return {
                "status": "DUPLICATE_SUPPRESSED",
                "previous_status": existing["status"],
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }

        transport = self._transport or _default_http_transport
        try:
            code, headers = transport(webhook_url, payload, self.timeout_s)
        except (TimeoutError, urllib.error.URLError, OSError):
            self._update_status(event.dedup_key, "UNCERTAIN")
            return {
                "status": "UNCERTAIN",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "sent": False,
            }

        lower_headers = {str(k).lower(): str(v) for k, v in (headers or {}).items()}
        if 200 <= code < 300:
            self._update_status(event.dedup_key, "SENT", http_status=code)
            return {
                "status": "SENT",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "http_status": code,
                "sent": True,
            }
        if code == 429:
            ra = _parse_retry_after_seconds(lower_headers.get("retry-after"))
            self._update_status(event.dedup_key, "RATE_LIMITED", http_status=429, retry_after_s=ra)
            return {
                "status": "RATE_LIMITED",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "http_status": 429,
                "retry_after_s": ra,
                "sent": False,
            }
        if 400 <= code < 500:
            self._update_status(event.dedup_key, "FAILED_HTTP", http_status=code)
            return {
                "status": "FAILED_HTTP",
                "dedup_key": event.dedup_key,
                "webhook_env_key": env_key,
                "http_status": code,
                "sent": False,
            }
        self._update_status(event.dedup_key, "UNCERTAIN", http_status=code)
        return {
            "status": "UNCERTAIN",
            "dedup_key": event.dedup_key,
            "webhook_env_key": env_key,
            "http_status": code,
            "sent": False,
        }


def _build_test_event() -> NotificationEvent:
    now_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return NotificationEvent(
        run_id="equity-swing-conn-test",
        ledger="qstock_long",
        event_id=f"conn-test-{now_tag}",
        event_type="connection_test",
        channel="equity_swing",
        summary=(
            f"这是发往 {DISCORD_CHANNEL_LABEL} 的 TD-031 通道连通测试卡片。"
            "未发生任何真实或券商模拟下单。"
        ),
        title=f"🔔 连通测试｜{DISCORD_CHANNEL_LABEL}（无交易）",
        fields=(
            ("频道", DISCORD_CHANNEL_LABEL, True),
            ("环境变量", "DISCORD_EQUITY_SWING_WEBHOOK_URL", True),
            ("模式", "TD-031 隔离研究通知", True),
            ("回退策略", "禁止回退 DISCORD_SPX_WEBHOOK_URL", True),
        ),
        footer="连接测试｜无交易",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="TD-031 #qullamaggie-setup Discord notifier CLI")
    parser.add_argument("--check", action="store_true", help="Check webhook configuration status without printing secrets")
    parser.add_argument("--setup", action="store_true", help="Interactively save DISCORD_EQUITY_SWING_WEBHOOK_URL to .env")
    parser.add_argument("--test-discord", action="store_true", help="Preview or send a no-trade connection test card")
    parser.add_argument("--send", action="store_true", help="Enable live HTTPS delivery (only with --test-discord)")
    parser.add_argument("--db", default=str(DEFAULT_NOTIFY_DB), help="SQLite dedup DB path")
    parser.add_argument("--env-file", default=None, help="Explicit .env file path")
    args = parser.parse_args(argv)

    env_path = _default_env_path(args.env_file)
    if args.check:
        from secrets_loader import secret_source
        src = secret_source("DISCORD_EQUITY_SWING_WEBHOOK_URL", env_path=env_path)
        print(json.dumps({
            "channel": DISCORD_CHANNEL_LABEL,
            "env_key": "DISCORD_EQUITY_SWING_WEBHOOK_URL",
            "status": f"SET ({src})" if src else "MISSING",
            "fallback_to_spx": False,
        }, ensure_ascii=False, indent=2))
        return 0

    if args.setup:
        from secrets_loader import write_dotenv
        raw = getpass.getpass(f"Enter Webhook URL for {DISCORD_CHANNEL_LABEL} (hidden): ").strip()
        if not WEBHOOK_RE.fullmatch(raw):
            print(json.dumps({"status": "INVALID_WEBHOOK_URL"}, ensure_ascii=False), file=sys.stderr)
            return 2
        write_dotenv({"DISCORD_EQUITY_SWING_WEBHOOK_URL": raw}, path=env_path)
        print(json.dumps({
            "status": "SAVED",
            "channel": DISCORD_CHANNEL_LABEL,
            "env_key": "DISCORD_EQUITY_SWING_WEBHOOK_URL",
            "env_file": str(env_path),
            "fallback_to_spx": False,
        }, ensure_ascii=False, indent=2))
        return 0

    if args.test_discord:
        event = _build_test_event()
        if not args.send:
            print(json.dumps({
                "status": "DRY_RUN_PREVIEW",
                "channel": DISCORD_CHANNEL_LABEL,
                "webhook_env_key": "DISCORD_EQUITY_SWING_WEBHOOK_URL",
                "sent": False,
                "payload": build_discord_payload(event),
            }, ensure_ascii=False, indent=2))
            return 0
        notifier = EquitySwingNotifier(
            args.db,
            send_enabled=True,
            live_http=True,
            webhook_resolver=lambda k: _default_webhook_resolver(k, env_path),
        )
        result = notifier.dispatch(event)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["status"] == "SENT" else 2

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
