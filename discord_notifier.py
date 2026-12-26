"""Discord delivery for SPX strategy events; no secret is stored in this repo.

Use DISCORD_SPX_WEBHOOK_URL in the process environment. Sending requires the
explicit CLI --send flag. Network failures are treated as uncertain delivery
and are not blindly retried.
"""

from __future__ import annotations

import argparse
import contextlib
from collections.abc import Callable
import getpass
import json
import os
import re
import sqlite3
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from secrets_loader import SecretError, get_secret


ALLOWED_EVENTS = {
    "connection_test": "连接测试｜无交易",
    "plan": "盘前计划",
    "signal": "候选信号｜未下单",
    "shadow_open": "本地模拟开仓｜假设成交，非平台订单",
    "shadow_close": "本地模拟平仓｜假设成交，非平台订单",
    "submitted": "订单已提交｜待成交",
    "filled": "券商确认成交",
    "exit_signal": "退出信号｜待执行",
    "exit_fill": "券商确认平仓",
    "fault": "数据或执行故障",
    "ops": "系统运维｜状态通知",
    "report": "盘后报告",
    "tail_card": "尾盘观察｜仅研究非交易",
    "tail_reversal": "尾盘反转观察｜仅研究非交易",
    "tail_report": "尾盘复盘报告｜仅研究非交易",
}
CHANNEL_ENV_VARS = {
    "spx": ("DISCORD_SPX_WEBHOOK_URL",),
    "ops": ("DISCORD_OPS_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "report": ("DISCORD_REPORT_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "premarket": ("DISCORD_PREMARKET_WEBHOOK_URL", "DISCORD_REPORT_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "gex_buyer": ("DISCORD_GEX_BUYER_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "flow": ("DISCORD_FLOW_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "pulse": ("DISCORD_PULSE_WEBHOOK_URL", "DISCORD_SPX_WEBHOOK_URL"),
    "tail": ("DISCORD_TAIL_WEBHOOK_URL",),
}
WEBHOOK_RE = re.compile(r"https://discord\.com/api/webhooks/[0-9]+/[A-Za-z0-9_-]+\Z")


def default_channel_for_event(event_type: str) -> str:
    if event_type in ("tail_card", "tail_reversal", "tail_report"):
        return "tail"
    if event_type in ("fault", "ops"):
        return "ops"
    if event_type == "report":
        return "report"
    if event_type == "plan":
        return "premarket"
    return "spx"


class DeliveryError(RuntimeError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _open_no_redirect(request, timeout):
    return urllib.request.build_opener(_NoRedirect).open(request, timeout=timeout)


def _discord_error_code(error: urllib.error.HTTPError) -> int | None:
    try:
        data = json.loads(error.read(4096).decode("utf-8"))
        code = data.get("code")
        return code if isinstance(code, int) else None
    except (ValueError, UnicodeError, AttributeError):
        return None
    finally:
        error.close()


def build_message(event: dict) -> str:
    kind = event.get("event_type")
    if kind not in ALLOWED_EVENTS:
        raise ValueError("unknown event_type")
    signal_id = str(event.get("signal_id", ""))
    session_date = str(event.get("session_date_et", ""))
    if not signal_id or not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", session_date):
        raise ValueError("signal_id and session_date_et required")
    if kind in ("filled", "exit_fill") and not event.get("broker_order_id"):
        raise ValueError("broker_order_id required for claimed fills")
    title = str(event.get("title_prefix") or "SPX 研究策略")
    lines = [f"【{title}｜{ALLOWED_EVENTS[kind]}】",
             f"交易日（ET）：{session_date}", f"信号 ID：{signal_id}"]
    for key, label in (
        ("strategy_version", "版本"), ("data_at", "数据时间"),
        ("ticker", "标的"), ("structure", "结构原型"), ("score", "综合评分"),
        ("direction", "方向"), ("expiration", "到期日"),
        ("contract", "合约"),
        ("short_leg", "短腿"), ("long_leg", "长腿"),
        ("quantity", "组数"),
        ("entry_price", "模拟入场价"), ("exit_price", "模拟出场价"),
        ("roi_pct", "收益率%"),
        ("target_spot", "目标现货价"), ("stop_spot", "现货止损价"),
        ("credit_usd", "净权利金/股"),
        ("debit_usd", "回购价/股"), ("max_loss_usd", "最大理论亏损"),
        ("realized_pnl_usd", "本地模拟盈亏/美元"),
        ("invalidation_spot", "现货失效价"), ("reason", "原因"),
        ("quota_remaining", "剩余配额"),
        ("session_summary", "当日汇总"),
        ("cumulative_summary", "累计汇总"),
        ("broker_order_id", "券商订单 ID"),
        ("ledger", "账本"),
        ("notional_usd", "大单金额"),
        ("gex_label", "GEX三维标签"),
        ("anchor_state", "ANCHOR归因"),
        ("f1_tag", "F1价差标签"),
    ):
        value = event.get(key)
        if value is not None:
            lines.append(f"{label}：{value}")
    message = "\n".join(lines)
    if len(message) > 2000:
        raise ValueError("Discord message exceeds 2000 characters")
    return message


def _parse_number(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val)
    cleaned = str(val).strip().replace(",", "").replace("$", "").replace("USD", "").strip()
    try:
        return float(cleaned)
    except ValueError:
        return None


def _fmt_signed_usd(val: object) -> str | None:
    num = _parse_number(val)
    if num is None:
        return None
    sign = "+" if num >= 0 else "-"
    return f"{sign}${abs(num):,.2f}"


def _sanitize_embed_fields(raw_fields: list[dict]) -> list[dict]:
    clean: list[dict] = []
    for item in raw_fields:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name", "")).strip()
        value = str(item.get("value", "")).strip()
        if not name or not value:
            continue
        clean.append({
            "name": name[:256],
            "value": value[:1024],
            "inline": bool(item.get("inline", True)),
        })
        if len(clean) >= 25:
            break
    return clean


def _default_embed_color(kind: str, event: dict) -> int:
    explicit = event.get("embed_color")
    if isinstance(explicit, int) and not isinstance(explicit, bool):
        return explicit
    pnl = _parse_number(event.get("realized_pnl_usd"))
    if kind in ("shadow_close", "exit_fill"):
        return 0xEF4444 if (pnl is not None and pnl < 0) else 0x22C55E
    if kind == "signal":
        direction = str(event.get("direction") or "").strip().upper()
        return 0xEF4444 if direction in ("BEAR", "PUT", "SHORT") else 0x22C55E
    if kind in ("shadow_open", "filled"):
        return 0x22C55E
    if kind == "exit_signal":
        return 0xF59E0B
    if kind == "fault":
        return 0xEF4444
    if kind == "report" or kind == "tail_report":
        return 0x3B82F6
    if kind in ("tail_card", "tail_reversal"):
        direction = str(event.get("direction") or "").strip().upper()
        if direction in ("BEAR", "PUT", "SHORT", "A"):
            return 0xEF4444
        if direction in ("BULL", "CALL", "LONG", "V"):
            return 0x22C55E
        return 0x64748B
    return 0x6366F1


def _default_username(kind: str, title_prefix: str, event: dict) -> str:
    explicit = event.get("embed_username")
    if explicit:
        candidate = str(explicit).strip()
    elif kind in ("ops", "fault"):
        candidate = f"{title_prefix} · 系统监控"
    elif "GEX" in title_prefix:
        candidate = "GEX 方向买方模拟盘"
    elif "Flow" in title_prefix:
        candidate = "Flow 异动归因模拟盘"
    elif "共振" in title_prefix or "点火" in title_prefix:
        candidate = "Nightwatch 多指标点火观察台"
    elif "SPX" in title_prefix:
        candidate = "SPX 0DTE 垂直研究模拟盘"
    else:
        candidate = f"{title_prefix} 模拟盘"
    # Discord webhook API forbids "discord" or "clyde" anywhere in username.
    cleaned = re.sub(r"(?i)(discord|clyde)", "策略", candidate).strip()
    return (cleaned or "交易信号助手")[:80]


def _default_embed_title(kind: str, title_prefix: str, session_date: str, event: dict) -> str:
    explicit = event.get("embed_title")
    if explicit:
        return str(explicit).strip()[:256]
    ticker = str(event.get("ticker") or "").strip()
    pnl = _parse_number(event.get("realized_pnl_usd"))
    pnl_str = _fmt_signed_usd(pnl) if pnl is not None else None
    roi = event.get("roi_pct")
    head_ticker = f"{ticker} " if ticker else ""

    if kind == "shadow_open":
        return f"🟢 开仓 {head_ticker}｜{title_prefix}".strip()[:256]
    if kind == "shadow_close":
        icon = "❌" if (pnl is not None and pnl < 0) else "✅"
        tail = ""
        if pnl_str is not None and roi is not None:
            tail = f"｜{pnl_str} ({roi})"
        elif pnl_str is not None:
            tail = f"｜{pnl_str}"
        elif roi is not None:
            tail = f"｜{roi}"
        return f"{icon} 平仓 {head_ticker}{title_prefix}{tail}".strip()[:256]
    if kind == "exit_signal":
        return f"🟡 减半止盈 {head_ticker}｜{title_prefix}".strip()[:256]
    if kind == "signal":
        return f"📣 研究候选｜{title_prefix}"[:256]
    if kind == "fault":
        suffix = f" · {ticker}" if ticker else ""
        return f"⚠️ 故障告警｜{title_prefix}{suffix}"[:256]
    if kind == "report":
        return f"📊 收盘复盘｜{title_prefix}（{session_date}）"[:256]
    if kind == "ops":
        return f"⚙️ 系统状态｜{title_prefix}"[:256]
    if kind == "plan":
        return f"🗓️ 盘前计划｜{title_prefix}（{session_date}）"[:256]
    if kind == "connection_test":
        return f"🔔 连通测试｜{title_prefix}"[:256]
    if kind == "filled":
        return f"✅ 券商确认成交｜{head_ticker}{title_prefix}".strip()[:256]
    if kind == "exit_fill":
        icon = "❌" if (pnl is not None and pnl < 0) else "✅"
        return f"{icon} 券商确认平仓｜{head_ticker}{title_prefix}".strip()[:256]
    return f"【{title_prefix}｜{ALLOWED_EVENTS[kind]}】"[:256]


def build_payload(event: dict) -> dict:
    """Validate event via build_message() and build a Discord Rich Embed webhook payload."""
    build_message(event)
    kind = str(event["event_type"])
    signal_id = str(event["signal_id"])
    session_date = str(event["session_date_et"])
    title_prefix = str(event.get("title_prefix") or "SPX 研究策略")

    raw_fields = event.get("embed_fields")
    if isinstance(raw_fields, list):
        fields = _sanitize_embed_fields(raw_fields)
    else:
        auto_fields: list[dict] = []
        inline_specs = (
            ("ticker", "标的"), ("structure", "结构原型"), ("score", "综合评分"),
            ("direction", "方向"), ("ledger", "账本"), ("expiration", "到期日"),
            ("contract", "合约"), ("short_leg", "短腿"), ("long_leg", "长腿"),
            ("quantity", "组数"), ("entry_price", "模拟入场价"), ("exit_price", "模拟出场价"),
            ("roi_pct", "收益率"), ("realized_pnl_usd", "本地净盈亏"),
            ("target_spot", "目标现货价"), ("stop_spot", "现货止损价"),
            ("credit_usd", "净权利金/股"), ("debit_usd", "回购价/股"),
            ("max_loss_usd", "最大理论亏损"), ("invalidation_spot", "现货失效价"),
            ("notional_usd", "大单金额"), ("gex_label", "GEX 三维归因"),
            ("anchor_state", "ANCHOR 空间"), ("f1_tag", "F1 价差标签"),
            ("quota_remaining", "剩余配额"), ("broker_order_id", "券商订单 ID"),
            ("data_at", "数据时间"),
        )
        for key, label in inline_specs:
            val = event.get(key)
            if val is None or str(val).strip() == "":
                continue
            if key == "contract":
                text_val = f"`{val}`"
            elif key == "realized_pnl_usd":
                text_val = _fmt_signed_usd(val) or str(val)
            else:
                text_val = str(val)
            auto_fields.append({"name": label, "value": text_val, "inline": True})

        for key, label in (
            ("session_summary", "当日汇总"),
            ("cumulative_summary", "累计汇总"),
            ("reason", "说明 / 原因"),
        ):
            val = event.get(key)
            if val is not None and str(val).strip() != "":
                auto_fields.append({"name": label, "value": str(val), "inline": False})
        fields = _sanitize_embed_fields(auto_fields)

    explicit_footer = event.get("embed_footer")
    if explicit_footer:
        footer_text = str(explicit_footer).strip()[:2048]
    else:
        if kind in ("shadow_open", "shadow_close"):
            badge = "本地模拟盘（假设成交，非券商订单）"
        elif kind == "signal":
            badge = "研究候选（未下单）"
        elif kind in ("filled", "exit_fill"):
            badge = f"券商订单 #{event['broker_order_id']}"
        else:
            badge = ALLOWED_EVENTS[kind]
        footer_text = f"{signal_id} · 交易日 {session_date} · {badge}"[:2048]

    embed: dict = {
        "title": _default_embed_title(kind, title_prefix, session_date, event),
        "color": _default_embed_color(kind, event),
        "fields": fields,
        "footer": {"text": footer_text},
    }
    return {
        "username": _default_username(kind, title_prefix, event),
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def _strict_webhook_url(channel: str = "report") -> str:
    """Resolve ONLY the channel's dedicated webhook variable with zero fallback."""
    env_vars = CHANNEL_ENV_VARS.get(channel)
    if not env_vars:
        raise DeliveryError("unknown Discord channel")
    primary_var = env_vars[0]
    try:
        url = get_secret(primary_var) or ""
    except SecretError as exc:
        raise DeliveryError(str(exc)) from None
    if not url or not WEBHOOK_RE.fullmatch(url):
        raise DeliveryError(f"{primary_var} is missing or invalid")
    return url


def utf16_len(text: str) -> int:
    return len(str(text or "").encode("utf-16-le")) // 2


def validate_embed_budget(
    payload: dict,
    *,
    max_fields: int = 12,
    max_field_value: int = 900,
    max_embed_total: int = 4800,
) -> dict[str, int]:
    """Ensure a Discord webhook payload stays strictly within safe mobile & API budgets."""
    if payload.get("allowed_mentions") != {"parse": []}:
        raise ValueError("allowed_mentions must disable all parses")
    embeds = payload.get("embeds")
    if not isinstance(embeds, list) or not embeds:
        raise ValueError("payload must include embeds")
    max_used = 0
    for emb in embeds:
        fields = emb.get("fields") or []
        if len(fields) > max_fields:
            raise ValueError(f"embed exceeds max_fields ({len(fields)} > {max_fields})")
        total = utf16_len(emb.get("title") or "") + utf16_len(emb.get("description") or "")
        footer = emb.get("footer") or {}
        total += utf16_len(footer.get("text") or "")
        for fld in fields:
            fname = str(fld.get("name") or "")
            fval = str(fld.get("value") or "")
            if utf16_len(fname) > 256:
                raise ValueError("field name exceeds 256 UTF-16 units")
            if utf16_len(fval) > max_field_value:
                raise ValueError(f"field '{fname}' exceeds {max_field_value} UTF-16 units")
            total += utf16_len(fname) + utf16_len(fval)
        if total > max_embed_total:
            raise ValueError(f"embed total UTF-16 length {total} exceeds {max_embed_total}")
        max_used = max(max_used, total)
    return {"utf16_total": max_used, "fields_count": len(embeds[0].get("fields") or [])}


def deliver_strict(
    event: dict,
    *,
    db_path: str = "state/discord_events.sqlite3",
    opener=_open_no_redirect,
    chart_png: bytes | None = None,
    expires_at: datetime | None = None,
    channel: str = "report",
    now_fn: Callable[[], datetime] | None = None,
) -> dict[str, object]:
    """Strictly route to dedicated channel webhook and return structured delivery status + message_id."""
    payload = build_payload(event)
    validate_embed_budget(payload)
    if chart_png is not None and (channel != "pulse" or not chart_png.startswith(b"\x89PNG\r\n\x1a\n")
                                  or len(chart_png)>2_000_000):
        raise DeliveryError("invalid Pulse chart")
    expired_payload = None
    if channel == "tail" and "candidate_valid_until_utc" in event:
        try:
            deadline = datetime.fromisoformat(event["candidate_valid_until_utc"])
            if deadline.tzinfo is None:
                raise ValueError
            expired_payload = build_payload({**event, **event["expired_view"]})
            validate_embed_budget(expired_payload)
        except (KeyError, TypeError, ValueError) as exc:
            raise DeliveryError("Invalid tail candidate expiry or fallback") from exc
    url = _strict_webhook_url(channel)
    key = f"{event['session_date_et']}:{event['signal_id']}:{event['event_type']}"
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(path, timeout=5.0)) as conn, conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS deliveries "
            "(event_key TEXT PRIMARY KEY, status TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
        cols = {r[1] for r in conn.execute("PRAGMA table_info(deliveries)").fetchall()}
        if "message_id" not in cols:
            conn.execute("ALTER TABLE deliveries ADD COLUMN message_id TEXT")
        conn.row_factory = sqlite3.Row
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        prior = conn.execute(
            "SELECT status, message_id FROM deliveries WHERE event_key = ?", (key,)
        ).fetchone()
        if prior:
            p_status = str(prior["status"])
            if p_status == "sent":
                return {"status": "already_sent", "event_key": key, "message_id": prior["message_id"]}
            if not p_status.startswith("rejected_"):
                return {
                    "status": "uncertain",
                    "event_key": key,
                    "message_id": prior["message_id"],
                    "reason": f"prior delivery state is {p_status}; inspect Discord before retry",
                }
            conn.execute(
                "UPDATE deliveries SET status = 'sending', updated_at = ? WHERE event_key = ?",
                (datetime.now(timezone.utc).isoformat(), key),
            )
        else:
            conn.execute(
                "INSERT INTO deliveries (event_key, status, updated_at) VALUES (?, 'sending', ?)",
                (key, datetime.now(timezone.utc).isoformat()),
            )
        conn.commit()

        # Waiting on SQLite or the secret store can outlive a short-lived quote.
        if expired_payload is not None and (now_fn() if now_fn else datetime.now(timezone.utc)) > deadline:
            payload = expired_payload
        if expires_at is not None and (now_fn or (lambda: datetime.now(timezone.utc)))() >= expires_at:
            conn.execute("UPDATE deliveries SET status='expired' WHERE event_key=?", (key,))
            return {"status": "expired", "event_key": key}
        content_type = "application/json"
        if chart_png is not None:
            import uuid
            boundary = uuid.uuid4().hex
            content_type = "multipart/form-data; boundary=" + boundary
            payload["attachments"] = [{"id": 0, "filename": "spx.png"}]
            payload["embeds"][0]["image"] = {"url": "attachment://spx.png"}
            body = (f'--{boundary}\r\nContent-Disposition: form-data; name="payload_json"\r\n'
                    'Content-Type: application/json\r\n\r\n' + json.dumps(payload, ensure_ascii=False) +
                    f'\r\n--{boundary}\r\nContent-Disposition: form-data; name="files[0]"; filename="spx.png"\r\n'
                    'Content-Type: image/png\r\n\r\n').encode() + chart_png + f"\r\n--{boundary}--\r\n".encode()
        else:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            url + "?wait=true",
            data=body,
            headers={
                "Content-Type": content_type,
                "User-Agent": "DiscordBot (https://github.com/dannycyf9/my-trading-strategy, 0.3)",
            },
            method="POST",
        )
        try:
            with opener(request, timeout=20) as response:
                reply = json.load(response)
            msg_id = str(reply.get("id") or "").strip() if isinstance(reply, dict) else ""
            if not msg_id:
                return {"status": "uncertain", "event_key": key, "reason": "Discord response lacks message ID"}
        except urllib.error.HTTPError as exc:
            headers = exc.headers
            retry_after = headers.get("Retry-After") if headers else None
            code = _discord_error_code(exc)
            if 400 <= exc.code < 500:
                conn.execute(
                    "UPDATE deliveries SET status = ?, updated_at = ? WHERE event_key = ?",
                    (f"rejected_{exc.code}", datetime.now(timezone.utc).isoformat(), key),
                )
                conn.commit()
                if exc.code == 429:
                    return {
                        "status": "rate_limited",
                        "http_status": 429,
                        "retry_after_raw": retry_after,
                        "discord_code": code,
                        "event_key": key,
                    }
                return {
                    "status": "rejected_4xx",
                    "http_status": exc.code,
                    "discord_code": code,
                    "event_key": key,
                }
            return {
                "status": "uncertain",
                "http_status": exc.code,
                "discord_code": code,
                "event_key": key,
            }
        except (urllib.error.URLError, TimeoutError, ValueError, OSError):
            return {"status": "uncertain", "event_key": key, "reason": "network timeout or parse error"}

        conn.execute(
            "UPDATE deliveries SET status = 'sent', message_id = ?, updated_at = ? WHERE event_key = ?",
            (msg_id, datetime.now(timezone.utc).isoformat(), key),
        )
        conn.commit()
    return {"status": "sent", "event_key": key, "message_id": msg_id}


def _webhook_url(channel: str = "spx", *, strict: bool = False) -> str:
    env_vars = CHANNEL_ENV_VARS.get(channel)
    if not env_vars:
        raise DeliveryError("unknown Discord channel")
    candidates = env_vars[:1] if (strict or channel == "tail") else env_vars
    for idx, var_name in enumerate(candidates):
        try:
            url = get_secret(var_name) or ""
        except SecretError as exc:
            raise DeliveryError(str(exc)) from None
        if url:
            if not WEBHOOK_RE.fullmatch(url):
                raise DeliveryError(f"{var_name} is invalid")
            if idx > 0:
                print(
                    f"[discord_notifier] channel={channel} missing {env_vars[0]}; falling back to {var_name}",
                    file=sys.stderr,
                )
            return url
    raise DeliveryError(f"{env_vars[0]} is missing or invalid")


def deliver(event: dict, *, db_path: str = "state/discord_events.sqlite3",
            opener=_open_no_redirect, channel: str | None = None,
            strict_channel: bool = False) -> str:
    payload = build_payload(event)
    resolved_channel = channel or default_channel_for_event(event["event_type"])
    url = _webhook_url(resolved_channel, strict=strict_channel)
    key = f"{event['session_date_et']}:{event['signal_id']}:{event['event_type']}"
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(path, timeout=5.0)) as conn, conn:
        conn.execute("CREATE TABLE IF NOT EXISTS deliveries "
                     "(event_key TEXT PRIMARY KEY, status TEXT NOT NULL, updated_at TEXT NOT NULL)")
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        prior = conn.execute("SELECT status FROM deliveries WHERE event_key = ?", (key,)).fetchone()
        if prior and not prior[0].startswith("rejected_"):
            # 'sending' may mean the prior request reached Discord before a crash.
            return "already_recorded_or_uncertain"
        if prior:
            conn.execute("UPDATE deliveries SET status = 'sending', updated_at = ? WHERE event_key = ?",
                         (datetime.now(timezone.utc).isoformat(), key))
        else:
            conn.execute("INSERT INTO deliveries (event_key, status, updated_at) VALUES (?, 'sending', ?)",
                         (key, datetime.now(timezone.utc).isoformat()))
        conn.commit()
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(url + "?wait=true", data=body,
                                         headers={"Content-Type": "application/json",
                                                  "User-Agent": "DiscordBot (https://github.com/dannycyf9/my-trading-strategy, 0.3)"},
                                         method="POST")
        try:
            with opener(request, timeout=20) as response:
                reply = json.load(response)
            if not reply.get("id"):
                raise DeliveryError("Discord response lacks message ID; delivery uncertain")
        except urllib.error.HTTPError as exc:
            code = _discord_error_code(exc)
            # Explicit client rejection means no message was accepted. Reuse this
            # event key only after an operator deliberately runs the command again.
            if 400 <= exc.code < 500:
                conn.execute("UPDATE deliveries SET status = ?, updated_at = ? WHERE event_key = ?",
                             (f"rejected_{exc.code}", datetime.now(timezone.utc).isoformat(), key))
                conn.commit()
            if exc.code == 429:
                raise DeliveryError("Discord rate-limited; respect Retry-After: " +
                                    str(exc.headers.get("Retry-After", "unknown"))) from None
            suffix = f" (Discord code {code})" if code is not None else " (no Discord JSON code)"
            if 400 <= exc.code < 500:
                raise DeliveryError(f"Discord HTTP {exc.code}{suffix}; request rejected") from None
            raise DeliveryError(f"Discord HTTP {exc.code}{suffix}; delivery uncertain") from None
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            raise DeliveryError("Discord delivery uncertain; inspect channel before retrying") from None
        conn.execute("UPDATE deliveries SET status = 'sent', updated_at = ? WHERE event_key = ?",
                     (datetime.now(timezone.utc).isoformat(), key))
        conn.commit()
    return "sent"


def main() -> int:
    parser = argparse.ArgumentParser(description="Send or preview one SPX strategy event")
    parser.add_argument("event_json", nargs="?", help="UTF-8 JSON event file")
    parser.add_argument("--send", action="store_true", help="actually send to Discord")
    parser.add_argument("--test-connection", action="store_true",
                        help="prompt for webhook invisibly and send one no-trade test")
    parser.add_argument("--test-all-channels", action="store_true",
                        help="test every configured Discord channel webhook")
    args = parser.parse_args()
    try:
        if args.test_all_channels:
            if args.event_json:
                raise ValueError("event_json is not used with --test-all-channels")
            today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
            results: dict[str, str] = {}
            any_failed = False
            for ch in CHANNEL_ENV_VARS:
                primary_var = CHANNEL_ENV_VARS[ch][0]
                if not get_secret(primary_var):
                    results[ch] = "SKIPPED (not configured)"
                    continue
                event = {"event_type": "connection_test", "signal_id": f"connection-test-{ch}",
                         "session_date_et": today, "reason": f"频道连通测试（{ch}）；无交易、无订单"}
                try:
                    results[ch] = deliver(event, channel=ch)
                except (DeliveryError, ValueError) as exc:
                    results[ch] = f"FAILED ({exc})"
                    any_failed = True
            print(json.dumps(results, ensure_ascii=False, indent=2))
            return 1 if any_failed else 0
        if args.test_connection:
            if args.event_json:
                raise ValueError("event_json is not used with --test-connection")
            if not get_secret("DISCORD_SPX_WEBHOOK_URL"):
                os.environ["DISCORD_SPX_WEBHOOK_URL"] = getpass.getpass("Discord Webhook URL (hidden): ")
            today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
            event = {"event_type": "connection_test", "signal_id": "connection-test",
                     "session_date_et": today, "reason": "连接测试；无交易、无订单"}
            print(deliver(event))
            return 0
        if not args.event_json:
            raise ValueError("event_json is required unless --test-connection is used")
        with open(args.event_json, encoding="utf-8") as handle:
            event = json.load(handle)
        if args.send:
            print(deliver(event))
        else:
            print(build_message(event))
    except EOFError:
        print("Hidden input unavailable; run --test-connection in an interactive Terminal.",
              file=sys.stderr)
        return 1
    except (ValueError, DeliveryError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
