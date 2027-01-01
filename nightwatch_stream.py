"""Zero-dependency Nightwatch Pro+ WebSocket stream & ETag REST client.

Connects to `wss://stream.yehangshe.com/v1/stream` and
`wss://stream.yehangshe.com/v1/flow/stream` via `POST /v1/stream/token`
(weight-0, zero monthly REST quota) using RFC 6455 with `dataplus-v1` and
`permessage-deflate`. Also provides ETag-conditional GEX polling (`304` = 0 quota)
and deterministic `SPXW` 0DTE OCC symbol construction.
"""

from __future__ import annotations

from collections import deque
import base64
import json
import logging
import math
import os
import re
import socket
import ssl
import struct
import threading
import time
import zlib
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

from market_calendar import is_nyse_trading_day, nyse_close_hm
from nightwatch_client import (
    DEFAULT_TELEMETRY_PATH,
    NightwatchClient,
    NightwatchError,
    _safe_int_header,
    append_rest_telemetry,
    parse_retry_after_seconds,
)
import research_archive as ra
from secrets_loader import get_secret

DAILY_EXPIRY_TICKERS = frozenset({"SPX", "SPY", "QQQ", "IWM"})

API_BASE = "https://api.yehangshe.com"


def build_0dte_spxw_contracts(
    session_date_et: str,
    center_spot: float,
    *,
    half_range_pts: int = 75,
    step: int = 5,
) -> list[str]:
    """Deterministically build SPXW 0DTE OCC symbols around `center_spot`."""
    d = date.fromisoformat(session_date_et)
    yymmdd = d.strftime("%y%m%d")
    if step <= 0:
        raise ValueError("step must be positive")
    anchor = int(round(float(center_spot) / step) * step)
    lo = max(step, anchor - abs(int(half_range_pts)))
    hi = anchor + abs(int(half_range_pts))
    strikes = sorted(range(lo, hi + 1, step), key=lambda k: (abs(k - anchor), -k))
    contracts: list[str] = []
    for k in strikes:
        k_str = f"{k * 1000:08d}"
        contracts.append(f"SPXW{yymmdd}C{k_str}")
        contracts.append(f"SPXW{yymmdd}P{k_str}")
    return contracts


def nearest_option_expiration(session_date_et: str, ticker: str) -> str:
    """Return nearest option expiration YYYY-MM-DD (0DTE for major indices/ETFs, nearest Friday for equities)."""
    tk = str(ticker or "SPX").strip().upper()
    d = date.fromisoformat(session_date_et)
    if tk in DAILY_EXPIRY_TICKERS:
        return d.isoformat()
    # Weekly Friday expiry (or Thursday if Friday is a market holiday)
    days_to_fri = (4 - d.weekday()) % 7
    exp = d + timedelta(days=days_to_fri)
    while not is_nyse_trading_day(exp) and exp > d:
        exp = exp - timedelta(days=1)
    return exp.isoformat()


def build_nearest_contracts(
    ticker: str,
    session_date_et: str,
    center_spot: float,
) -> tuple[str, list[str]]:
    """Build deterministic near-the-money OCC contracts for `ticker`."""
    tk = str(ticker or "SPX").strip().upper()
    exp = nearest_option_expiration(session_date_et, tk)
    if tk == "SPX":
        # Keep SPX dashboard chain within Nightwatch's live WS slot budget (~50 total with pinned positions)
        # while prioritizing ATM outward so Radar & microstructure skew always receive quote_mode="live".
        return exp, build_0dte_spxw_contracts(exp, center_spot, half_range_pts=35, step=5)
    yymmdd = date.fromisoformat(exp).strftime("%y%m%d")
    step = 1 if center_spot < 250 else (5 if center_spot >= 600 else 2)
    half = max(6 * step, min(20 * step, int(round((center_spot * 0.04) / step) * step)))
    anchor = max(step, int(round(float(center_spot) / step) * step))
    lo = max(step, anchor - half)
    hi = anchor + half
    contracts: list[str] = []
    for k in range(lo, hi + 1, step):
        k_str = f"{k * 1000:08d}"
        contracts.append(f"{tk}{yymmdd}C{k_str}")
        contracts.append(f"{tk}{yymmdd}P{k_str}")
    return exp, contracts[:50]


def volatility_bundle(
    client: NightwatchClient,
    ticker: str = "SPX",
    *,
    low_freq_cache: Any = None,
    as_of_utc: datetime | str | None = None,
    session_date_et: str | None = None,
) -> dict[str, Any]:
    """Fetch IV Rank, Term Structure, and Vol Stats for `ticker` with optional causal low-freq cache."""
    tk = NightwatchClient._validate_ticker(str(ticker or "SPX").strip().upper())
    out: dict[str, Any] = {
        "ticker": tk,
        "iv_rank": None,
        "term_structure": [],
        "stats": None,
        "notices": [],
        "low_freq_cache_hits": [],
    }
    if low_freq_cache is not None and as_of_utc is not None:
        try:
            cached_ivr = low_freq_cache.get_visible(
                ticker=tk, field_group="iv_rank", as_of_utc=as_of_utc, session_date_et=session_date_et)
        except Exception:
            cached_ivr = None
            out["notices"].append("IV rank cache read unavailable")
        if cached_ivr is not None and session_date_et:
            from zoneinfo import ZoneInfo
            as_of = as_of_utc if isinstance(as_of_utc, datetime) else _parse_iso_dt_opt(as_of_utc)
            if as_of:
                local = as_of.astimezone(ZoneInfo("America/New_York"))
                post = (local.hour, local.minute) >= nyse_close_hm(local.date())
                if (cached_ivr["effective_date_et"] != session_date_et
                        or post != (cached_ivr["release_phase"] == "POSTMARKET")):
                    cached_ivr = None
        if cached_ivr is not None:
            out["iv_rank"] = cached_ivr.get("payload")
            out["low_freq_cache_hits"].append("iv_rank")

    for key_name, path in (
        ("iv_rank", f"/v1/volatility/iv-rank/{quote(tk)}"),
        ("term_structure", f"/v1/volatility/term-structure/{quote(tk)}"),
        ("stats", f"/v1/volatility/stats/{quote(tk)}"),
    ):
        if key_name == "iv_rank" and "iv_rank" in out["low_freq_cache_hits"]:
            continue
        try:
            resp = client.get(path)
            if isinstance(resp, dict):
                notice = (resp.get("_meta") or {}).get("notice") if isinstance(resp.get("_meta"), dict) else None
                if notice:
                    out["notices"].append(str(notice))
                data = resp.get("data")
                if key_name == "term_structure":
                    if isinstance(data, dict):
                        pts = data.get("nodes") or data.get("term_structure") or data.get("expirations") or []
                        out["term_structure"] = pts if isinstance(pts, list) else []
                    elif isinstance(data, list):
                        out["term_structure"] = data
                else:
                    out[key_name] = data
        except Exception as exc:
            out["notices"].append(f"{key_name}: {str(exc)[:100]}")
    return out


def stream_token(
    api_key: str | None = None,
    *,
    opener=urlopen,
    coordinator=None,
    telemetry_path: Path | str | None = None,
    telemetry_source: str = "pulse_desk",
) -> dict[str, Any]:
    """Exchange API key for a 10-minute Nightwatch WS token (weight-0, 0 quota)."""
    key = api_key or get_secret("YEHANGSHE_API_KEY")
    if coordinator is not None:
        coordinator.acquire(is_snapshot=False)
    t_path = Path(telemetry_path) if telemetry_path is not None else (DEFAULT_TELEMETRY_PATH if opener is urlopen else None)
    t0 = time.time()
    req = Request(
        API_BASE + "/v1/stream/token",
        method="POST",
        data=b"",
        headers={
            "Authorization": "Bearer " + key,
            "Accept": "application/json",
        },
    )
    try:
        with opener(req, timeout=15) as resp:
            status = int(getattr(resp, "status", 200))
            body = json.load(resp)
            append_rest_telemetry(
                t_path,
                engine=telemetry_source,
                endpoint="/v1/stream/token",
                status_code=status,
                quota_cost=0,
                latency_ms=(time.time() - t0) * 1000.0,
            )
    except HTTPError as exc:
        lat_ms = (time.time() - t0) * 1000.0
        try:
            code = exc.code
            if code == 429:
                wait = parse_retry_after_seconds(exc.headers.get("Retry-After") if exc.headers else None)
                append_rest_telemetry(
                    t_path,
                    engine=telemetry_source,
                    endpoint="/v1/stream/token",
                    status_code=429,
                    retry_after_sec=wait,
                    latency_ms=lat_ms,
                    error_code="RATE_LIMITED",
                )
                if coordinator is not None:
                    coordinator.record_rate_limit(wait)
                raise NightwatchError(
                    f"Nightwatch stream token rate limited (retry_after={int(round(wait))}s)",
                    retry_after_seconds=wait,
                ) from None
            append_rest_telemetry(
                t_path,
                engine=telemetry_source,
                endpoint="/v1/stream/token",
                status_code=code,
                latency_ms=lat_ms,
                error_code=f"HTTP_{code}",
            )
            raise NightwatchError(f"Nightwatch stream token HTTP {code}") from None
        finally:
            exc.close()
    except (URLError, TimeoutError, ValueError) as exc:
        append_rest_telemetry(
            t_path,
            engine=telemetry_source,
            endpoint="/v1/stream/token",
            status_code=None,
            latency_ms=(time.time() - t0) * 1000.0,
            error_code=type(exc).__name__,
        )
        raise NightwatchError(f"Nightwatch stream token error: {exc}") from None
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, dict) or not data.get("token") or not data.get("url"):
        raise NightwatchError("Nightwatch stream token response invalid")
    return data


def dealer_gex_live(
    api_key: str | None = None,
    *,
    ticker: str = "SPX",
    etag: str | None = None,
    opener=urlopen,
    coordinator=None,
    telemetry_path: Path | str | None = None,
    telemetry_source: str = "pulse_desk",
) -> tuple[dict[str, Any] | None, str | None, int | None]:
    """Fetch `/v1/derived/dealer-gex/{ticker}/live` with ETag (`304` -> None, 0 quota)."""
    if not re.fullmatch(r"[A-Z]{1,5}", ticker):
        raise ValueError("invalid ticker")
    key = api_key or get_secret("YEHANGSHE_API_KEY")
    if coordinator is not None:
        coordinator.acquire(is_snapshot=False)
    t_path = Path(telemetry_path) if telemetry_path is not None else (DEFAULT_TELEMETRY_PATH if opener is urlopen else None)
    t0 = time.time()
    endpoint = f"/v1/derived/dealer-gex/{quote(ticker)}/live"
    headers = {
        "Authorization": "Bearer " + key,
        "Accept": "application/json",
    }
    if etag:
        headers["If-None-Match"] = etag
    req = Request(API_BASE + endpoint, headers=headers)
    try:
        with opener(req, timeout=15) as resp:
            status = int(getattr(resp, "status", 200))
            new_etag = resp.headers.get("ETag") or etag
            rem_hdr = resp.headers.get("X-Quota-Remaining") if getattr(resp, "headers", None) else None
            cost_hdr = resp.headers.get("X-Quota-Cost") if getattr(resp, "headers", None) else None
            rem = _safe_int_header(rem_hdr)
            cost = _safe_int_header(cost_hdr)
            append_rest_telemetry(
                t_path,
                engine=telemetry_source,
                endpoint=endpoint,
                status_code=status,
                quota_remaining=rem,
                quota_cost=cost,
                latency_ms=(time.time() - t0) * 1000.0,
            )
            body = json.load(resp)
            return body, new_etag, rem
    except HTTPError as exc:
        lat_ms = (time.time() - t0) * 1000.0
        try:
            if exc.code == 304:
                new_etag = exc.headers.get("ETag") or etag
                append_rest_telemetry(
                    t_path,
                    engine=telemetry_source,
                    endpoint=endpoint,
                    status_code=304,
                    quota_cost=0,
                    latency_ms=lat_ms,
                )
                return None, new_etag, None
            if exc.code == 429:
                wait = parse_retry_after_seconds(exc.headers.get("Retry-After") if exc.headers else None)
                append_rest_telemetry(
                    t_path,
                    engine=telemetry_source,
                    endpoint=endpoint,
                    status_code=429,
                    retry_after_sec=wait,
                    latency_ms=lat_ms,
                    error_code="RATE_LIMITED",
                )
                if coordinator is not None:
                    coordinator.record_rate_limit(wait)
                raise NightwatchError(
                    f"Nightwatch GEX live rate limited (retry_after={int(round(wait))}s)",
                    retry_after_seconds=wait,
                ) from None
            append_rest_telemetry(
                t_path,
                engine=telemetry_source,
                endpoint=endpoint,
                status_code=exc.code,
                latency_ms=lat_ms,
                error_code=f"HTTP_{exc.code}",
            )
            raise NightwatchError(f"Nightwatch GEX live HTTP {exc.code}") from None
        finally:
            exc.close()
    except (URLError, TimeoutError, ValueError) as exc:
        append_rest_telemetry(
            t_path,
            engine=telemetry_source,
            endpoint=endpoint,
            status_code=None,
            latency_ms=(time.time() - t0) * 1000.0,
            error_code=type(exc).__name__,
        )
        raise NightwatchError(f"Nightwatch GEX live error: {exc}") from None


def flow_ticker_bars(
    client: NightwatchClient,
    *,
    ticker: str = "SPX",
    session_date: str | None = None,
) -> dict[str, Any]:
    """Fetch 1-minute Call/Put Flow premium bars for `ticker`."""
    NightwatchClient._validate_ticker(ticker)
    suffix = ("?" + urlencode({"session_date": session_date})) if session_date else ""
    return client.get(f"/v1/flow/tickers/{quote(ticker)}/bars{suffix}")


class WebSocketClosed(EOFError):
    pass


def _encode_client_frame(opcode: int, payload: bytes) -> bytes:
    mask = os.urandom(4)
    hdr = bytearray([0x80 | (opcode & 0x0F)])
    n = len(payload)
    if n < 126:
        hdr.append(0x80 | n)
    elif n < 65536:
        hdr.append(0x80 | 126)
        hdr.extend(struct.pack("!H", n))
    else:
        hdr.append(0x80 | 127)
        hdr.extend(struct.pack("!Q", n))
    hdr.extend(mask)
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return bytes(hdr) + masked


def decode_ws_stream_buffer(buf: bytearray, state: dict[str, Any]) -> list[tuple[int, bytes]]:
    """Decode complete RFC 6455 messages from `buf`, handling fragmentation & RSV1 deflate.

    `state` maintains across calls:
      - `fragments`: list[bytes]
      - `frag_opcode`: int | None
      - `frag_compressed`: bool
    """
    out: list[tuple[int, bytes]] = []
    fragments: list[bytes] = state.setdefault("fragments", [])

    while len(buf) >= 2:
        b1, b2 = buf[0], buf[1]
        fin = bool(b1 & 0x80)
        rsv1 = bool(b1 & 0x40)
        opcode = b1 & 0x0F
        masked = bool(b2 & 0x80)
        ln = b2 & 0x7F
        pos = 2
        if ln == 126:
            if len(buf) < 4:
                break
            ln = struct.unpack("!H", buf[2:4])[0]
            pos = 4
        elif ln == 127:
            if len(buf) < 10:
                break
            ln = struct.unpack("!Q", buf[2:10])[0]
            pos = 10
        mask_len = 4 if masked else 0
        if len(buf) < pos + mask_len + ln:
            break

        if masked:
            mask_key = bytes(buf[pos:pos + 4])
            raw_pl = bytes(buf[pos + 4:pos + 4 + ln])
            payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(raw_pl))
        else:
            payload = bytes(buf[pos + mask_len:pos + mask_len + ln])
        del buf[:pos + mask_len + ln]

        # Control frames (0x8..0xF) may interleave fragmented data frames per RFC 6455
        if opcode >= 0x8:
            if rsv1 and payload:
                try:
                    dec = zlib.decompressobj(-zlib.MAX_WBITS)
                    payload = dec.decompress(payload + b"\x00\x00\xff\xff") + dec.flush()
                except zlib.error:
                    pass
            out.append((opcode, payload))
            continue

        if opcode != 0:
            fragments.clear()
            state["frag_opcode"] = opcode
            state["frag_compressed"] = rsv1
            fragments.append(payload)
        else:
            fragments.append(payload)

        if fin and fragments:
            msg_op = state.get("frag_opcode") or 0x1
            msg_comp = bool(state.get("frag_compressed"))
            assembled = b"".join(fragments)
            fragments.clear()
            state["frag_opcode"] = None
            state["frag_compressed"] = False
            if msg_comp and assembled:
                dec = zlib.decompressobj(-zlib.MAX_WBITS)
                assembled = dec.decompress(assembled + b"\x00\x00\xff\xff") + dec.flush()
            out.append((msg_op, assembled))

    return out


class SimpleWebSocketClient:
    """Minimal stdlib RFC 6455 WebSocket client with `permessage-deflate`."""

    def __init__(self, url: str, protocols: list[str], *, connect_timeout: float = 10.0) -> None:
        self.url = url
        self.protocols = protocols
        self.connect_timeout = connect_timeout
        self._sock: ssl.SSLSocket | socket.socket | None = None
        self._send_lock = threading.Lock()
        self._buf = bytearray()
        self.raw_wire_bytes_in = 0
        self.last_wire_mono = self.message_received_mono = 0.0
        self._ready: deque[tuple[int, bytes, datetime, float]] = deque()
        self.message_received_at: datetime | None = None
        self.text_decoded = self.text_delivered = self.batched_extra = 0
        self._dec_state: dict[str, Any] = {}
        self.negotiated_protocol: str | None = None
        self.deflate_enabled = False

    def connect(self) -> None:
        self.text_decoded = self.text_delivered = self.batched_extra = 0
        self._ready.clear()
        self._dec_state.clear()
        self.message_received_at = None
        u = urlparse(self.url)
        host = u.hostname or ""
        port = u.port or (443 if u.scheme == "wss" else 80)
        path = u.path or "/"
        if u.query:
            path += "?" + u.query

        raw_sock = socket.create_connection((host, port), timeout=self.connect_timeout)
        if u.scheme == "wss":
            ctx = ssl.create_default_context()
            sock: ssl.SSLSocket | socket.socket = ctx.wrap_socket(raw_sock, server_hostname=host)
        else:
            sock = raw_sock
        self._sock = sock

        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        proto_hdr = ", ".join(self.protocols)
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {ws_key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"Sec-WebSocket-Protocol: {proto_hdr}\r\n"
            f"Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover; server_no_context_takeover\r\n\r\n"
        )
        sock.sendall(req.encode("utf-8"))
        sock.settimeout(self.connect_timeout)

        raw = bytearray()
        while b"\r\n\r\n" not in raw:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocket handshake closed prematurely")
            self.raw_wire_bytes_in += len(chunk)
            raw.extend(chunk)
        idx = raw.find(b"\r\n\r\n")
        head = bytes(raw[:idx]).decode("utf-8", errors="replace")
        self._buf = bytearray(raw[idx + 4:])
        lines = head.splitlines()
        if not lines or "101" not in lines[0]:
            status = lines[0] if lines else "empty"
            raise ConnectionError(f"WebSocket handshake rejected: {status}")
        for ln in lines[1:]:
            low = ln.lower()
            if low.startswith("sec-websocket-protocol:"):
                self.negotiated_protocol = ln.split(":", 1)[1].strip()
            elif low.startswith("sec-websocket-extensions:") and "permessage-deflate" in low:
                self.deflate_enabled = True

    def send_json(self, obj: dict[str, Any]) -> None:
        self._send_raw(0x1, json.dumps(obj, ensure_ascii=False).encode("utf-8"))

    def send_ping(self, payload: bytes = b"ka") -> None:
        self._send_raw(0x9, payload)

    def send_pong(self, payload: bytes = b"") -> None:
        self._send_raw(0xA, payload)

    def _send_raw(self, opcode: int, payload: bytes) -> None:
        sock = self._sock
        if sock is None:
            raise ConnectionError("WebSocket is not connected")
        frame = _encode_client_frame(opcode, payload)
        with self._send_lock:
            sock.sendall(frame)

    def recv_message(self, timeout: float = 30.0) -> dict[str, Any] | str | None:
        """Read until one complete JSON/text message arrives, answering pings automatically."""
        sock = self._sock
        if sock is None:
            raise ConnectionError("WebSocket is not connected")
        sock.settimeout(timeout)
        while True:
            if not self._ready:
                received = datetime.now(timezone.utc)
                for op, payload in decode_ws_stream_buffer(self._buf, self._dec_state):
                    if op == 0x9:
                        self.send_pong(payload)
                    elif op in (0x1, 0x8):
                        if op == 0x1 and payload:
                            self.text_decoded += 1
                            if self._ready:
                                self.batched_extra += 1
                        self._ready.append((op, payload, received, time.monotonic()))
                        if op == 0x8:
                            break
            if self._ready:
                op, payload, self.message_received_at, self.message_received_mono = self._ready.popleft()
                if op == 0x8:
                    code = int.from_bytes(payload[:2], "big") if len(payload) >= 2 else 1005
                    try:
                        self._send_raw(0x8, payload[:2] if len(payload) >= 2 else b"")
                    except OSError:
                        pass
                    raise WebSocketClosed(f"server sent close frame (code={code})")
                txt = payload.decode("utf-8", errors="replace")
                if not txt:
                    continue
                self.text_delivered += 1
                try:
                    return json.loads(txt)
                except ValueError:
                    return txt
            chunk = sock.recv(16384)
            if not chunk:
                raise WebSocketClosed("socket EOF")
            self.raw_wire_bytes_in += len(chunk)
            self.last_wire_mono = time.monotonic()
            self._buf.extend(chunk)

    def close(self) -> None:
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.sendall(_encode_client_frame(0x8, b""))
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass


@dataclass(frozen=True)
class _DispatchSnapshot:
    archive_only: frozenset[str]
    protected: frozenset[str]
    confirmed: frozenset[str]
    market_epoch: int
    session_date_et: str


@dataclass
class NightwatchStreamManager:
    """Manages persistent `url` (index/quotes) and `flow_url` (SPX flow) WS streams."""

    api_key: str
    session_date_et: str
    on_index_price: Callable[[str, float, str], None]
    on_option_quote: Callable[[dict[str, Any]], None]
    on_flow_trade: Callable[[dict[str, Any]], None]
    on_status: Callable[[dict[str, Any]], None] | None = None
    active_ticker: str = "SPX"
    initial_spot: float = 7400.0
    half_range_pts: int = 75
    coordinator: Any = None
    archive_tap: Any = None
    position_contracts: Callable[[], set[str]] | None = None
    on_tail_event: Callable[[dict[str, Any]], None] | None = None
    watchlist: tuple[str, ...] = ()
    keep_spx_pinned: bool = False
    exit_contracts: Callable[[], set[str]] | None = None
    quote_archive_heartbeat_seconds: float = 1.0
    position_refresh_interval_seconds: float = 1.0
    tape_ws: bool = False
    _research: Any = field(default=None, init=False)
    _owners: dict[str, set[str]] = field(default_factory=dict, init=False)
    _pending_unsub: set[str] = field(default_factory=set, init=False)
    _dashboard_contracts: tuple[str, ...] = field(default=(), init=False)
    _quote_archive_filter: Any = field(default=None, init=False)
    _exit_watch: set[str] = field(default_factory=set, init=False)
    _archive_only: frozenset[str] = field(default_factory=frozenset, init=False)
    _position_pins: set[str] = field(default_factory=set, init=False)
    _immediate_protected: dict[str, float] = field(default_factory=dict, init=False)
    _confirmed: set[str] = field(default_factory=set, init=False)
    _confirmed_snapshot: frozenset[str] = field(default_factory=frozenset, init=False)
    _dispatch_snapshot: _DispatchSnapshot = field(
        default_factory=lambda: _DispatchSnapshot(frozenset(), frozenset(), frozenset(), 0, ""),
        init=False,
    )
    _market_epoch: int = field(default=0, init=False)
    _flow_epoch: int = field(default=0, init=False)
    _pending: dict[str, tuple[str, list[str]]] = field(default_factory=dict, init=False)
    _request_number: int = field(default=0, init=False)

    _stop: threading.Event = field(default_factory=threading.Event, init=False)
    _token_lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    _token_cache: dict[str, Any] | None = field(default=None, init=False)
    _token_exp_ts: float = field(default=0.0, init=False)
    _market_ws: SimpleWebSocketClient | None = field(default=None, init=False)
    _flow_ws: SimpleWebSocketClient | None = field(default=None, init=False)
    _center_spot: float = field(default=7400.0, init=False)
    _subscribed_contracts: list[str] = field(default_factory=list, init=False)
    _protected_contracts: set[str] = field(default_factory=set, init=False)
    _sub_lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    _disconnect_started_utc: dict[str, str] = field(default_factory=dict, init=False)
    _subscribed_price_ticker: str = field(default="SPX", init=False)
    _subscribed_sibling_tickers: list[str] = field(default_factory=list, init=False)
    _subscribed_flow_tickers: list[str] = field(default_factory=lambda: ["SPX", "SPXW"], init=False)
    _spx_center_spot: float = field(default=7400.0, init=False)
    _view_ticker: str = field(default="SPX", init=False)
    _subscribed_stock_tickers: list[str] = field(default_factory=list, init=False)
    _threads: list[threading.Thread] = field(default_factory=list, init=False)
    _status: dict[str, Any] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        if self.tape_ws:
            from tape_research.ws_bridge import Publisher, ResearchSubscriptions
            self._research = ResearchSubscriptions(Publisher())
        self.active_ticker = str(self.active_ticker or "SPX").strip().upper()
        self.watchlist = tuple(dict.fromkeys(str(t).strip().upper() for t in self.watchlist if str(t).strip()))
        self._view_ticker = self.active_ticker
        self._quote_archive_filter = ra.OptionQuoteArchiveFilter(heartbeat_seconds=self.quote_archive_heartbeat_seconds)
        self._publish_dispatch_snapshot_locked()
        self._center_spot = self.initial_spot
        self._spx_center_spot = self.initial_spot if self.active_ticker == "SPX" else 7400.0
        if self.keep_spx_pinned:
            # Keep active_ticker pinned to "SPX" so tail/radar evidence always carries active_ticker="SPX".
            self.active_ticker = "SPX"
            stock_list = [t for t in self.watchlist if t not in ("SPX", "VIX")]
            if "QQQ" not in stock_list:
                stock_list.append("QQQ")
            if self._view_ticker not in ("SPX", "VIX") and self._view_ticker not in stock_list:
                stock_list.append(self._view_ticker)
            self._subscribed_price_ticker = "SPX"
            self._subscribed_stock_tickers = stock_list
            self._subscribed_sibling_tickers = list(stock_list)
            self._subscribed_flow_tickers = list(dict.fromkeys(["SPX", "SPXW", *stock_list]))
        else:
            self._subscribed_price_ticker = self.active_ticker
            self._subscribed_flow_tickers = ["SPX", "SPXW"] if self.active_ticker == "SPX" else [self.active_ticker]
        self._status = {
            "market_ws": "INIT",
            "flow_ws": "INIT",
            "active_ticker": self._view_ticker if self.keep_spx_pinned else self.active_ticker,
            "contracts_count": 0,
            "last_index_at": None,
            "last_quote_at": None,
            "last_flow_at": None,
            "last_error": None,
        }

    def start(self) -> None:
        self._stop.clear()
        if self._research:
            self._research.publisher.start()
        t_mkt = threading.Thread(target=self._run_loop, args=("market",), name="nw-ws-market", daemon=True)
        t_flow = threading.Thread(target=self._run_loop, args=("flow",), name="nw-ws-flow", daemon=True)
        self._threads = [t_mkt, t_flow]
        t_mkt.start()
        t_flow.start()

    def stop(self) -> None:
        self._stop.set()
        for ws in (self._market_ws, self._flow_ws):
            if ws is not None:
                ws.close()
        for t in self._threads:
            t.join(timeout=2.0)
        if self._research:
            self._research.publisher.close()

    def _publish_dispatch_snapshot_locked(self) -> frozenset[str]:
        """Publish one immutable snapshot for dispatch threads. Must hold `_sub_lock` (or `__post_init__`)."""
        now_mono = time.monotonic()
        if self._immediate_protected:
            self._immediate_protected = {
                sym: exp for sym, exp in self._immediate_protected.items() if exp > now_mono
            }
        confirmed = frozenset(self._confirmed)
        self._confirmed_snapshot = confirmed
        protected = frozenset(
            self._position_pins
            | self._protected_contracts
            | self._exit_watch
            | self._archive_only
            | set(self._immediate_protected.keys())
        )
        self._dispatch_snapshot = _DispatchSnapshot(
            archive_only=self._archive_only,
            protected=protected,
            confirmed=confirmed,
            market_epoch=self._market_epoch,
            session_date_et=self.session_date_et,
        )
        return protected

    @property
    def archive_protected_contracts(self) -> frozenset[str]:
        return self._dispatch_snapshot.protected

    @property
    def market_epoch(self) -> int:
        return self._dispatch_snapshot.market_epoch

    def protect_contracts_immediately(
        self,
        contracts: Iterable[str],
        *,
        ttl_seconds: float = 60.0,
    ) -> frozenset[str]:
        """Synchronously protect contracts before async position refresh completes."""
        cleaned = [str(c or "").strip().upper() for c in contracts if str(c or "").strip()]
        if not cleaned:
            return self._dispatch_snapshot.protected
        expiry = time.monotonic() + max(1.0, float(ttl_seconds))
        with self._sub_lock:
            for sym in cleaned:
                cur = self._immediate_protected.get(sym, 0.0)
                if expiry > cur:
                    self._immediate_protected[sym] = expiry
            protected_snap = self._publish_dispatch_snapshot_locked()
            push_prot = getattr(self.archive_tap, "set_protected_contracts", None)
            if callable(push_prot):
                push_prot(protected_snap)
        return protected_snap

    def _merged_contracts(self, dashboard_contracts: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for sym in [*sorted(self._position_pins), *sorted(self._protected_contracts), *dashboard_contracts]:
            norm = str(sym or "").strip().upper()
            if norm and norm not in seen:
                seen.add(norm)
                out.append(norm)
        return out[:200]

    def _sync_contracts(self, ws, raw_contracts):
        """Called under _sub_lock. Separate sent subscriptions from server confirmation."""
        self._dashboard_contracts = tuple(raw_contracts)
        target = self._merged_contracts(self._dashboard_contracts)
        if self.exit_contracts is not None:
            # Leave every normal subscription in place. Suppress late frames even after expiry.
            extra = sorted(self._exit_watch.difference(target))[:max(0, min(10, 50-len(target)))]
            self._archive_only = self._archive_only.union(extra).difference(target)
            target.extend(extra)
        old = set(self._subscribed_contracts)
        base = set(target)
        r = self._research
        now = time.monotonic()
        if r:
            choices, room = r.plan(ws, base, old, self._pending_unsub, now)
        retained = (old - base) & r.active if r else set()
        if retained:
            self._confirmed.difference_update(retained)
            for rid, (action, waiting) in list(self._pending.items()):
                remaining = [s for s in waiting if s not in retained]
                if remaining:
                    self._pending[rid] = (action, remaining)
                else:
                    del self._pending[rid]
        for op, symbols in (("unsubscribe", sorted(old - base - retained)),
                            ("subscribe", [s for s in target if s not in old])):
            for offset in range(0, len(symbols), 50):
                chunk = symbols[offset:offset+50]
                self._request_number += 1
                rid = f"opt-{self._request_number}"
                try:
                    ws.send_json({"type": op, "id": rid, "channel": "option-quotes", "contracts": chunk})
                except Exception:
                    ws.close()
                    raise
                # A re-centre can supersede a partially acknowledged request.
                changed = set(chunk)
                for previous, (action, waiting) in list(self._pending.items()):
                    remaining = [sym for sym in waiting if sym not in changed]
                    if remaining:
                        self._pending[previous] = (action, remaining)
                    else:
                        del self._pending[previous]
                if op == "unsubscribe":
                    self._pending_unsub.update(changed)
                else:
                    self._pending_unsub.difference_update(changed)
                self._confirmed.difference_update(changed)
                self._publish_dispatch_snapshot_locked()
                self._pending[rid] = (op, chunk)
                self._record_ws_control(op, {"id": rid, "contracts": chunk})
        self._subscribed_contracts = target
        if r:
            if not old and base:
                r.deadline = time.monotonic() + 3
            r.extend(ws, base, choices, room, base <= self._confirmed, now, self._pending_unsub)
        self._publish_owners()
        protected_snap = self._publish_dispatch_snapshot_locked()
        push_prot = getattr(self.archive_tap, "set_protected_contracts", None)
        if callable(push_prot):
            push_prot(protected_snap)
        return self._update_status_locked(
            contracts_count=len(target),
            confirmed_contracts_count=len(self._confirmed),
            exit_watch_count=len(self._archive_only.intersection(target)),
            protected_count=len(protected_snap),
        )

    def _publish_owners(self):
        owners = {s: {"baseline"} for s in self._subscribed_contracts}
        if self._research:
            for s in self._research.active:
                owners.setdefault(s, set()).add("research")
        self._owners = owners
        if self._research:
            self._archive_only = self._archive_only.difference(self._research.route[2])

    def _research_tick(self, ws, now):
        # Reconcile the lease without invoking any baseline callbacks or archive hooks.
        with self._sub_lock:
            r = self._research
            base = set(self._subscribed_contracts)
            choices, room = r.plan(ws, base, base, self._pending_unsub, now)
            r.extend(ws, base, choices, room, base <= self._confirmed, now, self._pending_unsub)
            self._publish_owners()
            if now >= r.next_beat and r.generation:
                r.next_beat = now + 2
                r.emit("HEARTBEAT", ws.last_wire_mono)

    def refresh_position_contracts(self, *, reconnect=False):
        if self.position_contracts is None:
            return
        try:
            current = self.position_contracts()
        except Exception as exc:
            self._set_status(last_error=f"Position subscriptions retained ({type(exc).__name__})")
            return
        watch: set[str] | None = None
        if self.exit_contracts is not None and self.archive_tap is not None:
            try:
                watch = set(self.exit_contracts())
            except Exception as exc:
                self._set_status(last_error=f"Exit observation unavailable ({type(exc).__name__})")
                watch = None
        status_snap: dict[str, Any] | None = None
        with self._sub_lock:
            new_watch = self._exit_watch if watch is None else watch
            # Clear expired immediate protections once they are reflected or expired
            if self._position_pins == current and self._exit_watch == new_watch and not self._immediate_protected:
                return
            self._position_pins = set(current)
            self._exit_watch = set(new_watch)
            protected_snap = self._publish_dispatch_snapshot_locked()
            protect = getattr(self.archive_tap, "set_position_contracts", None)
            if protect is not None:
                protect(current)
            push_prot = getattr(self.archive_tap, "set_protected_contracts", None)
            if callable(push_prot):
                push_prot(protected_snap)
            if self._market_ws is not None and not reconnect:
                _, raw = build_nearest_contracts(self.active_ticker, self.session_date_et, self._center_spot)
                status_snap = self._sync_contracts(self._market_ws, raw)
        if status_snap is not None:
            self._notify_status(status_snap)

    def _record_ws_control(self, event_kind: str, payload: dict[str, Any]) -> None:
        if self.archive_tap is None:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        self.archive_tap.tap_record(
            record_key=f"ws_control_event:{event_kind}:{now_iso}:{payload.get('id') or payload.get('channel') or ''}",
            dataset="ws_control_event",
            session_date_et=self.session_date_et,
            ticker=self.active_ticker,
            event_at_utc=now_iso,
            received_at_utc=now_iso,
            payload={"event_kind": event_kind, **payload},
            metadata={"source": "nightwatch_stream.control"},
        )

    def pin_strategy_contracts(self, contracts: Iterable[str]) -> list[str]:
        """Protect strategy/open/candidate OCC contracts across ticker switches & spot re-centering."""
        cleaned = [str(c or "").strip().upper() for c in contracts if str(c or "").strip()]
        status_snap: dict[str, Any] | None = None
        with self._sub_lock:
            for c in cleaned:
                self._protected_contracts.add(c)
            protected_snap = self._publish_dispatch_snapshot_locked()
            push_prot = getattr(self.archive_tap, "set_protected_contracts", None)
            if callable(push_prot):
                push_prot(protected_snap)
            if self._market_ws is not None:
                status_snap = self._sync_contracts(self._market_ws, self._dashboard_contracts)
            else:
                status_snap = self._update_status_locked(protected_count=len(protected_snap))
            res = sorted(self._protected_contracts)
        if status_snap is not None:
            self._notify_status(status_snap)
        return res

    def unpin_strategy_contracts(self, contracts: Iterable[str]) -> list[str]:
        cleaned = {str(c or "").strip().upper() for c in contracts if str(c or "").strip()}
        status_snap: dict[str, Any] | None = None
        with self._sub_lock:
            self._protected_contracts.difference_update(cleaned)
            protected_snap = self._publish_dispatch_snapshot_locked()
            push_prot = getattr(self.archive_tap, "set_protected_contracts", None)
            if callable(push_prot):
                push_prot(protected_snap)
            if self._market_ws is not None:
                _, raw = build_nearest_contracts(self.active_ticker, self.session_date_et, self._center_spot)
                status_snap = self._sync_contracts(self._market_ws, raw)
            res = sorted(self._protected_contracts)
        if status_snap is not None:
            self._notify_status(status_snap)
        return res

    def _emit_tail_event(self, event: dict[str, Any]) -> None:
        cb = self.on_tail_event
        if cb is None:
            return
        try:
            cb(event)
        except Exception:
            pass

    def switch_ticker(self, ticker: str, session_date_et: str, center_spot: float) -> None:
        """Dynamically switch WS price, quote, and flow subscriptions while protecting strategy contracts."""
        tk = str(ticker or "SPX").strip().upper()
        if self.keep_spx_pinned:
            self._view_ticker = tk
            day_changed = session_date_et != self.session_date_et
            if day_changed:
                self.session_date_et = session_date_et
                if tk == "SPX" and center_spot > 0:
                    self._spx_center_spot = float(center_spot)
                mkt_ws = self._market_ws
                if mkt_ws is not None:
                    try:
                        _, raw_contracts = build_nearest_contracts("SPX", self.session_date_et, self._spx_center_spot)
                        with self._sub_lock:
                            self._sync_contracts(mkt_ws, raw_contracts)
                    except Exception:
                        pass
            if tk not in ("SPX", "VIX"):
                if tk not in self._subscribed_stock_tickers:
                    self._subscribed_stock_tickers.append(tk)
                    self._subscribed_sibling_tickers = list(self._subscribed_stock_tickers)
                    mkt_ws = self._market_ws
                    if mkt_ws is not None:
                        try:
                            mkt_ws.send_json({"type": "subscribe", "id": f"stk-add-{tk}", "channel": "stock-trades", "tickers": [tk]})
                        except Exception:
                            pass
                if tk not in self._subscribed_flow_tickers:
                    self._subscribed_flow_tickers.append(tk)
                    flow_ws = self._flow_ws
                    if flow_ws is not None:
                        try:
                            flow_ws.send_json({"type": "subscribe", "id": f"flow-add-{tk}", "channel": "flow", "tickers": [tk]})
                        except Exception:
                            pass
            self._set_status(
                active_ticker=tk,
                pinned_spx=True,
                watched_tickers_count=len(self._subscribed_stock_tickers) + 1,
            )
            return

        self.active_ticker = tk
        self.session_date_et = session_date_et
        if center_spot > 0:
            self._center_spot = float(center_spot)
        self._market_epoch += 1
        if self._research:
            self._research.epoch = self._market_epoch
            self._research.emit("GAP", ["TICKER_SWITCH", []])
        self._flow_epoch += 1
        self._emit_tail_event({
            "domain": "control",
            "event_kind": "ticker_switch",
            "active_ticker": tk,
            "session_date_et": session_date_et,
            "market_epoch": self._market_epoch,
            "flow_epoch": self._flow_epoch,
            "received_at": datetime.now(timezone.utc),
        })

        mkt_ws = self._market_ws
        if mkt_ws is not None:
            try:
                old_tk = self._subscribed_price_ticker
                if old_tk != tk:
                    if old_tk == "SPX":
                        mkt_ws.send_json({"type": "unsubscribe", "id": "uidx", "channel": "index-price", "tickers": ["SPX"]})
                    else:
                        mkt_ws.send_json({"type": "unsubscribe", "id": "ustk", "channel": "stock-trades", "tickers": [old_tk]})
                    unsub_sib = [s for s in self._subscribed_sibling_tickers if s != tk]
                    if unsub_sib:
                        mkt_ws.send_json({"type": "unsubscribe", "id": "ustk-sib", "channel": "stock-trades", "tickers": unsub_sib})
                        self._subscribed_sibling_tickers = []
                    if tk == "SPX":
                        mkt_ws.send_json({"type": "subscribe", "id": "idx-1", "channel": "index-price", "tickers": ["SPX", "VIX"]})
                        if "QQQ" not in self._subscribed_sibling_tickers:
                            mkt_ws.send_json({"type": "subscribe", "id": "stk-sib", "channel": "stock-trades", "tickers": ["QQQ"]})
                            self._subscribed_sibling_tickers = ["QQQ"]
                    else:
                        mkt_ws.send_json({"type": "subscribe", "id": "stk-1", "channel": "stock-trades", "tickers": [tk]})
                        self._subscribed_sibling_tickers = []
                    self._subscribed_price_ticker = tk

                _, raw_contracts = build_nearest_contracts(tk, session_date_et, self._center_spot)
                with self._sub_lock:
                    self._sync_contracts(mkt_ws, raw_contracts)
                self._set_status(active_ticker=tk)
            except Exception:
                pass

        flow_ws = self._flow_ws
        if flow_ws is not None:
            try:
                want_flow = ["SPX", "SPXW"] if tk == "SPX" else [tk]
                if want_flow != self._subscribed_flow_tickers:
                    flow_ws.send_json({"type": "unsubscribe", "id": "uflow", "channel": "flow", "tickers": self._subscribed_flow_tickers})
                    flow_ws.send_json({"type": "subscribe", "id": "flow-1", "channel": "flow", "tickers": want_flow})
                    self._subscribed_flow_tickers = want_flow
            except Exception:
                pass

    def update_center_spot(self, spot: float) -> None:
        """Re-center subscribed contracts when underlying moves >= 0.25% (or >=15pt for SPX), preserving pinned contracts."""
        if self.keep_spx_pinned:
            if spot <= 0 or abs(spot - self._spx_center_spot) < 15.0:
                return
            self._spx_center_spot = spot
            ws = self._market_ws
            if ws is None:
                return
            _, raw_contracts = build_nearest_contracts("SPX", self.session_date_et, spot)
            status_snap: dict[str, Any] | None = None
            err_snap: dict[str, Any] | None = None
            with self._sub_lock:
                try:
                    status_snap = self._sync_contracts(ws, raw_contracts)
                except Exception:
                    err_snap = self._update_status_locked(last_error="Option subscription refresh failed")
            if status_snap is not None:
                self._notify_status(status_snap)
            if err_snap is not None:
                self._notify_status(err_snap)
            return
        thresh = 15.0 if self.active_ticker == "SPX" else max(0.5, self._center_spot * 0.005)
        if spot <= 0 or abs(spot - self._center_spot) < thresh:
            return
        self._center_spot = spot
        ws = self._market_ws
        if ws is None:
            return
        _, raw_contracts = build_nearest_contracts(self.active_ticker, self.session_date_et, spot)
        status_snap2: dict[str, Any] | None = None
        err_snap2: dict[str, Any] | None = None
        with self._sub_lock:
            try:
                status_snap2 = self._sync_contracts(ws, raw_contracts)
            except Exception:
                err_snap2 = self._update_status_locked(last_error="Option subscription refresh failed")
        if status_snap2 is not None:
            self._notify_status(status_snap2)
        if err_snap2 is not None:
            self._notify_status(err_snap2)

    def _get_fresh_token(self) -> dict[str, Any]:
        with self._token_lock:
            now = time.time()
            if self._token_cache is not None and (self._token_exp_ts - now) > 90.0:
                return self._token_cache
            tok = stream_token(self.api_key, coordinator=self.coordinator)
            exp_raw = tok.get("expires_at")
            exp_ts = now + 540.0
            if exp_raw:
                try:
                    exp_ts = datetime.fromisoformat(str(exp_raw).replace("Z", "+00:00")).timestamp()
                except ValueError:
                    pass
            self._token_cache = tok
            self._token_exp_ts = exp_ts
            return tok

    def _update_status_locked(self, **updates: Any) -> dict[str, Any]:
        self._status.update(updates)
        return dict(self._status)

    def _notify_status(self, snapshot: dict[str, Any]) -> None:
        if self.on_status is not None:
            try:
                self.on_status(snapshot)
            except Exception:
                pass

    def _set_status(self, **updates: Any) -> None:
        self._notify_status(self._update_status_locked(**updates))

    def _run_loop(self, kind: str) -> None:
        backoff = 2.0
        while not self._stop.is_set():
            ws: SimpleWebSocketClient | None = None
            try:
                tok_data = self._get_fresh_token()
                ws_url = tok_data["url"] if kind == "market" else tok_data.get("flow_url", tok_data["url"])
                ws = SimpleWebSocketClient(ws_url, ["dataplus-v1", str(tok_data["token"])])
                ws.connect()
                backoff = 2.0
                if kind == "market":
                    self.refresh_position_contracts(reconnect=True)
                    with self._sub_lock:
                        self._subscribed_contracts = []
                        self._confirmed.clear()
                        self._confirmed_snapshot = frozenset()
                        self._pending.clear()
                        self._market_ws = ws
                        self._market_epoch += 1
                        mkt_ep = self._market_epoch
                        self._pending_unsub.clear()
                        self._owners.clear()
                        if self._research:
                            self._research.reset(mkt_ep)
                    self._emit_tail_event({
                        "domain": "control",
                        "event_kind": "connected",
                        "stream_kind": "market",
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "epoch": mkt_ep,
                        "received_at": datetime.now(timezone.utc),
                    })
                    refresh_at = time.monotonic() + 5
                    self._set_status(
                        market_ws="CONNECTED",
                        active_ticker=self._view_ticker if self.keep_spx_pinned else self.active_ticker,
                        last_error=None,
                    )
                    if self.keep_spx_pinned:
                        ws.send_json({
                            "type": "subscribe",
                            "id": "idx-1",
                            "channel": "index-price",
                            "tickers": ["SPX", "VIX"],
                        })
                        stock_list = list(self._subscribed_stock_tickers)
                        if self._view_ticker not in ("SPX", "VIX") and self._view_ticker not in stock_list:
                            stock_list.append(self._view_ticker)
                            self._subscribed_stock_tickers = stock_list
                        for offset in range(0, len(stock_list), 50):
                            chunk = stock_list[offset:offset + 50]
                            sub_id = "stk-all" if offset == 0 else f"stk-all-{offset}"
                            ws.send_json({
                                "type": "subscribe",
                                "id": sub_id,
                                "channel": "stock-trades",
                                "tickers": chunk,
                            })
                        self._subscribed_price_ticker = "SPX"
                        self._subscribed_sibling_tickers = list(stock_list)
                        self._set_status(pinned_spx=True, watched_tickers_count=len(stock_list) + 1)
                        _, raw_contracts = build_nearest_contracts(
                            "SPX", self.session_date_et, self._spx_center_spot,
                        )
                    elif self.active_ticker == "SPX":
                        ws.send_json({
                            "type": "subscribe",
                            "id": "idx-1",
                            "channel": "index-price",
                            "tickers": ["SPX", "VIX"],
                        })
                        ws.send_json({
                            "type": "subscribe",
                            "id": "stk-sib",
                            "channel": "stock-trades",
                            "tickers": ["QQQ"],
                        })
                        self._subscribed_sibling_tickers = ["QQQ"]
                        self._subscribed_price_ticker = self.active_ticker
                        _, raw_contracts = build_nearest_contracts(
                            self.active_ticker, self.session_date_et, self._center_spot,
                        )
                    else:
                        self._subscribed_sibling_tickers = []
                        ws.send_json({
                            "type": "subscribe",
                            "id": "idx-1",
                            "channel": "index-price",
                            "tickers": ["VIX"],
                        })
                        ws.send_json({
                            "type": "subscribe",
                            "id": "stk-1",
                            "channel": "stock-trades",
                            "tickers": [self.active_ticker],
                        })
                        self._subscribed_price_ticker = self.active_ticker
                        _, raw_contracts = build_nearest_contracts(
                            self.active_ticker, self.session_date_et, self._center_spot,
                        )
                    with self._sub_lock:
                        self._sync_contracts(ws, raw_contracts)
                    if kind in self._disconnect_started_utc:
                        gap_start = self._disconnect_started_utc.pop(kind)
                        gap_end = datetime.now(timezone.utc).isoformat()
                        if self.archive_tap is not None:
                            self._record_ws_control("reconnect_recovered", {"kind": kind, "gap_start_utc": gap_start, "gap_end_utc": gap_end})
                            arch = getattr(self.archive_tap, "archive", None)
                            if arch is not None:
                                try:
                                    arch.record_gap(
                                        gap_id=f"ws_disconnect:{kind}:{gap_start}",
                                        session_date_et=self.session_date_et,
                                        dataset="ws_option_quote",
                                        ticker=self.active_ticker,
                                        gap_kind="WS_DISCONNECT",
                                        window_start_utc=gap_start,
                                        window_end_utc=gap_end,
                                        status="OPEN",
                                        notes=f"{kind} WS disconnected then reconnected",
                                    )
                                except Exception:
                                    pass
                else:
                    self._flow_ws = ws
                    self._flow_epoch += 1
                    self._emit_tail_event({
                        "domain": "control",
                        "event_kind": "connected",
                        "stream_kind": "flow",
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "epoch": self._flow_epoch,
                        "received_at": datetime.now(timezone.utc),
                    })
                    self._set_status(flow_ws="CONNECTED", last_error=None)
                    if self.keep_spx_pinned:
                        want_flow = list(dict.fromkeys(["SPX", "SPXW", *self._subscribed_stock_tickers]))
                        if self._view_ticker not in ("SPX", "VIX") and self._view_ticker not in want_flow:
                            want_flow.append(self._view_ticker)
                        self._subscribed_flow_tickers = want_flow
                        for offset in range(0, len(want_flow), 50):
                            chunk = want_flow[offset:offset + 50]
                            sub_id = "flow-1" if offset == 0 else f"flow-1-{offset}"
                            ws.send_json({
                                "type": "subscribe",
                                "id": sub_id,
                                "channel": "flow",
                                "tickers": chunk,
                            })
                    else:
                        want_flow = ["SPX", "SPXW"] if self.active_ticker == "SPX" else [self.active_ticker]
                        self._subscribed_flow_tickers = want_flow
                        ws.send_json({
                            "type": "subscribe",
                            "id": "flow-1",
                            "channel": "flow",
                            "tickers": want_flow,
                        })

                last_ping = time.monotonic()
                next_research = next_stats = last_ping
                peak_dispatch_ms = 0.0
                while not self._stop.is_set():
                    if time.time() >= self._token_exp_ts - 45.0:
                        break  # preemptively rotate token cleanly
                    if kind == "market" and time.monotonic() >= refresh_at:
                        self.refresh_position_contracts()
                        refresh_at = time.monotonic() + max(0.5, float(self.position_refresh_interval_seconds))
                    if kind == "market" and self._research and time.monotonic() >= next_research:
                        self._research_tick(ws, time.monotonic())
                        next_research = time.monotonic() + .25
                    if time.monotonic() - last_ping >= 20.0:
                        ws.send_ping()
                        last_ping = time.monotonic()
                    try:
                        msg = ws.recv_message(timeout=(1.0 if self._research else 5.0) if kind == "market" else 20.0)
                    except (TimeoutError, socket.timeout):
                        continue
                    if not isinstance(msg, dict):
                        continue
                    started = time.monotonic()
                    self._dispatch_message(kind, msg, received_at=ws.message_received_at)
                    elapsed = time.monotonic() - started
                    peak_dispatch_ms = max(peak_dispatch_ms, elapsed * 1000)
                    if started >= next_stats:
                        self._set_status(**{f"{kind}_receive": {
                            "raw_wire_bytes_in": ws.raw_wire_bytes_in,
                            "text_decoded": ws.text_decoded, "text_delivered": ws.text_delivered,
                            "batched_extra": ws.batched_extra, "peak_dispatch_ms": round(peak_dispatch_ms, 2),
                        }})
                        next_stats = started + 1
            except Exception as exc:
                self._disconnect_started_utc.setdefault(kind, datetime.now(timezone.utc).isoformat())
                self._set_status(**{f"{kind}_ws": "RECONNECTING", "last_error": str(exc)[:160]})
                if self.archive_tap is not None:
                    self._record_ws_control("disconnect", {"kind": kind, "error": str(exc)[:160]})
            finally:
                if kind == "market" and self._research:
                    self._research.emit("GAP", ["DISCONNECT", []])
                if ws is not None:
                    logging.getLogger(__name__).info("%s raw_wire_bytes_in=%s", kind, ws.raw_wire_bytes_in)
                    ws.close()
                if kind == "market":
                    with self._sub_lock:
                        self._market_ws = None
                        self._confirmed.clear()
                        self._pending.clear()
                        self._subscribed_contracts = []
                        self._market_epoch += 1
                        mkt_ep = self._market_epoch
                        self._pending_unsub.clear()
                        self._owners.clear()
                        if self._research:
                            self._research.reset(mkt_ep)
                        self._publish_dispatch_snapshot_locked()
                    self._quote_archive_filter.reset(reason="market_disconnect")
                    self._emit_tail_event({
                        "domain": "control",
                        "event_kind": "disconnected",
                        "stream_kind": "market",
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "epoch": mkt_ep,
                        "received_at": datetime.now(timezone.utc),
                    })
                    self._set_status(confirmed_contracts_count=0, contracts_count=0)
                else:
                    self._flow_ws = None
                    self._flow_epoch += 1
                    self._emit_tail_event({
                        "domain": "control",
                        "event_kind": "disconnected",
                        "stream_kind": "flow",
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "epoch": self._flow_epoch,
                        "received_at": datetime.now(timezone.utc),
                    })
            if self._stop.wait(timeout=backoff):
                break
            backoff = min(30.0, backoff * 1.6)

    def _dispatch_message(self, kind: str, msg: dict[str, Any], *, received_at: datetime | None = None) -> None:
        mtype = str(msg.get("type") or "").lower()
        ch = str(msg.get("channel") or "").lower()
        r = self._research if kind == "market" else None
        rid = str(msg.get("id"))
        if rid.startswith("res-opt-") and mtype in (
                "subscribed", "unsubscribed", "subscribe_rejected", "unsubscribe_rejected", "error"):
            if not r:
                return
            with self._sub_lock:
                r.ack(msg)
                r.publish(set(self._subscribed_contracts))
                self._publish_owners()
            return
        if r and mtype in ("subscribed", "unsubscribed", "subscribe_rejected", "unsubscribe_rejected", "error"):
            names = msg.get("contracts") or msg.get("contract_symbol") or msg.get("contract")
            if isinstance(names, str):
                names = [names]
            if isinstance(names, list) and names:
                isolated = [s for s in names if isinstance(s, str) and s in r.route[2]]
                if isolated:
                    r.emit("GAP", ["UNMATCHED_CONTROL", isolated])
                    others = [s for s in names if isinstance(s, str) and s not in isolated]
                    if not others:
                        return
                    msg = dict(msg, contracts=others)
        if mtype in ("subscribe_rejected", "unsubscribe_rejected"):
            if kind == "market":
                with self._sub_lock:
                    pending = self._pending.get(rid)
                    if pending:
                        names = msg.get("contracts") or pending[1]
                        if isinstance(names, str):
                            names = [names]
                        if not isinstance(names, list):
                            return
                        rejected = set(pending[1]).intersection(s for s in names if isinstance(s, str))
                        remaining = [s for s in pending[1] if s not in rejected]
                        if remaining:
                            self._pending[rid] = (pending[0], remaining)
                        else:
                            del self._pending[rid]
                        if r and rejected & r.active:
                            r.emit("GAP", [mtype, sorted(rejected & r.active)])
            return
        if mtype == "ping":
            ws = self._market_ws if kind == "market" else self._flow_ws
            if ws is not None:
                try:
                    ws.send_json({"type": "pong"})
                except Exception:
                    pass
            return
        if mtype == "error":
            err = msg.get("message") or msg.get("error") or msg.get("code") or "ws_error"
            self._set_status(last_error=f"{kind} WS: {str(err)[:120]}")
            if kind == "market" and str(msg.get("id")) in self._pending:
                raise ConnectionError("Option subscription rejected")
            return
        if mtype in ("hello", "subscribed", "unsubscribed", "pong"):
            ack_event: dict[str, Any] | None = None
            status_snap: dict[str, Any] | None = None
            if kind == "market" and mtype in ("subscribed", "unsubscribed"):
                with self._sub_lock:
                    rid = str(msg.get("id"))
                    pending = self._pending.get(rid)
                    if pending and mtype == pending[0] + "d":
                        # Nightwatch may acknowledge one contract per message under
                        # the same request ID. Only retire the acknowledged subset.
                        ack = msg.get("contracts", pending[1])
                        if isinstance(ack, str):
                            ack = [ack]
                        accepted = set(pending[1]).intersection(ack if isinstance(ack, list) else ())
                        if not accepted:
                            return
                        remaining = [s for s in pending[1] if s not in accepted]
                        if remaining:
                            self._pending[rid] = (pending[0], remaining)
                        else:
                            del self._pending[rid]
                        if mtype == "subscribed":
                            self._confirmed.update(accepted.intersection(self._subscribed_contracts))
                            if r and msg.get("contracts"):
                                r.baseline_ack(accepted, msg)
                                r.publish(set(self._subscribed_contracts))
                        else:
                            self._pending_unsub.difference_update(accepted)
                            self._confirmed.difference_update(accepted)
                        self._publish_dispatch_snapshot_locked()
                        status_snap = self._update_status_locked(confirmed_contracts_count=len(self._confirmed))
                        ack_event = {
                            "domain": "control",
                            "event_kind": "sub_ack",
                            "ack_type": mtype,
                            "accepted": sorted(accepted),
                            "confirmed": sorted(self._confirmed_snapshot),
                            "active_ticker": self.active_ticker,
                            "session_date_et": self.session_date_et,
                            "epoch": self._market_epoch,
                            "received_at": received_at or datetime.now(timezone.utc),
                        }
            # Invoke status & tail callbacks strictly outside _sub_lock to prevent deadlocks.
            if status_snap is not None:
                self._notify_status(status_snap)
            if ack_event is not None:
                self._emit_tail_event(ack_event)
            if mtype in ("subscribed", "unsubscribed") and self.archive_tap is not None:
                self._record_ws_control(
                    f"{mtype}_ack",
                    {
                        "kind": kind,
                        "id": msg.get("id"),
                        "channel": msg.get("channel"),
                        "contracts": msg.get("contracts") or msg.get("tickers"),
                    },
                )
            return

        if isinstance(msg.get("rows"), list):
            rows = msg["rows"]
        elif isinstance(msg.get("data"), list):
            rows = msg["data"]
        elif isinstance(msg.get("data"), dict):
            rows = [msg["data"]]
        else:
            rows = [msg]

        received_at = received_at or datetime.now(timezone.utc)
        now_iso = received_at.isoformat()
        latest_idx_ts: str | None = None
        saw_quote = False
        saw_flow = False
        tail_cb = self.on_tail_event
        outer_mode = msg.get("mode")
        snap = self._dispatch_snapshot
        cur_mkt_epoch = snap.market_epoch
        cur_flow_epoch = self._flow_epoch
        cur_confirmed = snap.confirmed
        snap_archive_only = snap.archive_only
        snap_protected = snap.protected
        snap_session_date = snap.session_date_et or self.session_date_et

        if r and ch in ("option-quotes", ""):
            mono = getattr(self._market_ws, "message_received_mono", 0)
            if not isinstance(mono, (int, float)) or not mono:
                mono = time.monotonic()
            rows = r.copy_rows(rows, msg, received_at, mono, cur_mkt_epoch)
        for payload in rows:
            if not isinstance(payload, dict):
                continue
            raw_p = None
            for k in ("index_points", "price_usd", "price", "value", "last_usd"):
                if payload.get(k) is not None:
                    raw_p = payload[k]
                    break

            if ch in ("index-price", "stock-trades") or (kind == "market" and payload.get("ticker") and raw_p is not None and not payload.get("contract_symbol")):
                # Multiple subscriptions share this socket. Never relabel an anonymous trade as SPX.
                tk = str(payload.get("ticker") or "").strip().upper()
                if not tk or (ch == "stock-trades" and tk in ("SPX", "VIX")):
                    continue
                if ch == "stock-trades" and "stock_trade_keys" not in self._status:
                    self._set_status(stock_trade_keys=sorted(payload.keys()))
                eff_ch = ch or "index-price"
                ts_val, at, ts_err = _extract_price_event_ts(eff_ch, payload)
                if ts_err == "conflicting_ts":
                    self._set_status(conflicting_ts_count=int(self._status.get("conflicting_ts_count") or 0) + 1)
                emit_tail = tail_cb is not None and (not self.keep_spx_pinned or (tk == "SPX" and eff_ch == "index-price"))
                if emit_tail:
                    self._emit_tail_event({
                        "domain": "index",
                        "channel": eff_ch,
                        "ticker": tk,
                        "raw_price": raw_p,
                        "raw_ts": ts_val,
                        "outer_mode": outer_mode,
                        "outer_quote_mode": msg.get("quote_mode"),
                        "inner_mode": payload.get("mode"),
                        "inner_quote_mode": payload.get("quote_mode"),
                        "supplier_visible_at": payload.get("available_at"),
                        "revision_at": payload.get("revised_at") or payload.get("revision_at"),
                        "withdrawn": bool(payload.get("is_busted") or payload.get("revision_status") == "WITHDRAWN"),
                        "epoch": cur_mkt_epoch,
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "received_at": received_at,
                    })
                try:
                    px = float(raw_p)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(px) and px > 0 and not isinstance(raw_p, bool):
                    last = _parse_iso_dt_opt(latest_idx_ts or self._status.get("last_index_at"))
                    recenter_tk = "SPX" if self.keep_spx_pinned else self.active_ticker
                    if (tk == recenter_tk and ts_err is None and at is not None and (last is None or at >= last)
                            and 0 <= (received_at - at).total_seconds() <= 15):
                        self.update_center_spot(px)
                        latest_idx_ts = ts_val if isinstance(ts_val, str) else at.isoformat()
                    self.on_index_price(tk, px, ts_val if ts_err is None else None)
            elif ch == "option-quotes" or (kind == "market" and (payload.get("contract_symbol") or payload.get("bid_usd") is not None)):
                sym = str(payload.get("contract_symbol") or payload.get("symbol") or "").strip().upper()
                archive_only = sym in snap_archive_only
                if tail_cb is not None and not archive_only:
                    self._emit_tail_event({
                        "domain": "option_quote",
                        "channel": ch or "option-quotes",
                        "symbol": sym,
                        "bid": payload.get("bid_usd") if payload.get("bid_usd") is not None else payload.get("bid"),
                        "ask": payload.get("ask_usd") if payload.get("ask_usd") is not None else payload.get("ask"),
                        "bid_size": payload.get("bid_size"),
                        "ask_size": payload.get("ask_size"),
                        "raw_ts": payload.get("quoted_at") if payload.get("quoted_at") is not None else (payload.get("as_of") or payload.get("timestamp")),
                        "supplier_visible_at": payload.get("available_at"),
                        "revision_at": payload.get("revised_at") or payload.get("revision_at"),
                        "withdrawn": bool(payload.get("is_busted") or payload.get("revision_status") == "WITHDRAWN"),
                        "outer_mode": outer_mode,
                        "outer_quote_mode": msg.get("quote_mode"),
                        "inner_mode": payload.get("mode"),
                        "inner_quote_mode": payload.get("quote_mode"),
                        "confirmed": sym in cur_confirmed,
                        "epoch": cur_mkt_epoch,
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "received_at": received_at,
                    })
                if self.archive_tap is not None:
                    q_ts = str(payload.get("quoted_at") or "")
                    q_mode = str(payload.get("quote_mode") or payload.get("mode") or msg.get("mode") or "unknown").strip().lower()
                    q_dt = _parse_iso_dt_opt(q_ts)
                    if not sym or q_dt is None:
                        note_anom = getattr(self.archive_tap, "note_quote_quality_anomaly", None)
                        if callable(note_anom):
                            note_anom(
                                dataset="ws_option_quote",
                                session_date_et=snap_session_date,
                                ticker=sym or "UNKNOWN",
                                gap_kind="INVALID_QUOTE_SKIPPED",
                                event_at_utc=now_iso,
                                received_at_utc=now_iso,
                                note="missing_symbol_or_quoted_at",
                            )
                    else:
                        bid_v = payload.get("bid_usd") if payload.get("bid_usd") is not None else payload.get("bid")
                        ask_v = payload.get("ask_usd") if payload.get("ask_usd") is not None else payload.get("ask")
                        state_sig = (
                            q_mode,
                            sym in cur_confirmed,
                            payload.get("is_busted"),
                            payload.get("revision_status"),
                            payload.get("revision_at"),
                            payload.get("revised_at"),
                            payload.get("available_at"),
                        )
                        tap_prot_raw = getattr(self.archive_tap, "protected_contracts", None)
                        if not isinstance(tap_prot_raw, (set, frozenset, list, tuple)):
                            tap_prot_raw = getattr(self.archive_tap, "position_contracts", frozenset())
                        tap_prot = tap_prot_raw if isinstance(tap_prot_raw, (set, frozenset, list, tuple)) else frozenset()
                        bypass = bool(archive_only) or (sym in snap_protected) or (sym in tap_prot)
                        decision = self._quote_archive_filter.evaluate(
                            dataset="ws_option_quote",
                            symbol=sym,
                            bid=bid_v,
                            ask=ask_v,
                            bid_size=payload.get("bid_size"),
                            ask_size=payload.get("ask_size"),
                            state_sig=state_sig,
                            event_dt=q_dt,
                            received_dt=received_at,
                            epoch=(snap_session_date, cur_mkt_epoch),
                            bypass=bypass,
                        )
                        if decision["archive"]:
                            if bypass and decision.get("transition_from_coalesced"):
                                close_ep = getattr(self.archive_tap, "close_coalesced_episode", None)
                                if callable(close_ep):
                                    close_ep("ws_option_quote", snap_session_date, sym)
                            q_ev_utc = q_dt.astimezone(timezone.utc).isoformat()
                            meta: dict[str, Any] = {
                                "source": "nightwatch_stream.ws_option_quote",
                                "quote_mode": q_mode,
                                "archive_completeness": decision["completeness"],
                                "coalescing_policy": decision["coalescing_policy"],
                                "archive_protected": bool(bypass),
                            }
                            if decision["completeness"] == "COALESCED":
                                meta["coalesce_heartbeat_s"] = decision["heartbeat_seconds"]
                            if decision.get("coalesced_prior_count"):
                                meta["coalesced_prior_count"] = decision["coalesced_prior_count"]
                                meta["coalesced_prior_start_utc"] = decision["coalesced_prior_start_utc"]
                                meta["coalesced_prior_end_utc"] = decision["coalesced_prior_end_utc"]
                                if decision.get("coalesced_prior_rx_start_utc"):
                                    meta["coalesced_prior_rx_start_utc"] = decision["coalesced_prior_rx_start_utc"]
                                    meta["coalesced_prior_rx_end_utc"] = decision["coalesced_prior_rx_end_utc"]
                            if archive_only:
                                meta["exit_observation"] = True
                            self.archive_tap.tap_record(
                                record_key=f"ws_option_quote:{sym}:{q_ev_utc}:{now_iso}",
                                dataset="ws_option_quote",
                                session_date_et=snap_session_date,
                                ticker=sym,
                                event_at_utc=q_ev_utc,
                                received_at_utc=now_iso,
                                payload={
                                    "contract_symbol": sym,
                                    "bid_usd": bid_v,
                                    "ask_usd": ask_v,
                                    "bid_size": payload.get("bid_size"),
                                    "ask_size": payload.get("ask_size"),
                                    "quoted_at": q_ev_utc,
                                    "received_at_utc": now_iso,
                                    "quote_mode": q_mode,
                                    "confirmed": sym in cur_confirmed,
                                    **{k: payload[k] for k in ("available_at", "revision_at", "revised_at", "is_busted", "revision_status")
                                       if payload.get(k) is not None},
                                },
                                metadata=meta,
                            )
                        else:
                            note_coal = getattr(self.archive_tap, "note_coalesced_quote", None)
                            if callable(note_coal):
                                note_coal(
                                    dataset="ws_option_quote",
                                    session_date_et=snap_session_date,
                                    ticker=sym,
                                    event_at_utc=q_dt.astimezone(timezone.utc).isoformat(),
                                    received_at_utc=now_iso,
                                    heartbeat_seconds=decision["heartbeat_seconds"],
                                )
                if not archive_only:
                    saw_quote = True
                    self.on_option_quote(payload)
            elif ch == "flow" or kind == "flow" or payload.get("contract_symbol"):
                saw_flow = True
                flow_tk = str(payload.get("ticker") or "").strip().upper()
                flow_sym = str(payload.get("contract_symbol") or payload.get("option_symbol") or "").strip().upper()
                is_spx_flow = flow_tk in ("SPX", "SPXW") or flow_sym.startswith("SPX")
                if tail_cb is not None and (not self.keep_spx_pinned or is_spx_flow):
                    self._emit_tail_event({
                        "domain": "flow",
                        "channel": ch or "flow",
                        "aggregate_id": payload.get("aggregate_id"),
                        "id": payload.get("id"),
                        "trade_id": payload.get("trade_id"),
                        "contract_symbol": payload.get("contract_symbol") or payload.get("option_symbol"),
                        "option_symbol": payload.get("option_symbol"),
                        "ticker": payload.get("ticker"),
                        "occurred_at": payload.get("occurred_at"),
                        "occurredAt": payload.get("occurredAt"),
                        "timestamp": payload.get("timestamp"),
                        "available_at": payload.get("available_at"),
                        "revision_seq": payload.get("revision_seq"),
                        "revisionSeq": payload.get("revisionSeq"),
                        "revision": payload.get("revision"),
                        "version": payload.get("version"),
                        "seq": payload.get("seq"),
                        "status": payload.get("status"),
                        "revision_status": payload.get("revision_status"),
                        "is_busted": payload.get("is_busted"),
                        "isBusted": payload.get("isBusted"),
                        "is_cancelled": payload.get("is_cancelled"),
                        "cancelled": payload.get("cancelled"),
                        "canceled": payload.get("canceled"),
                        "kind": payload.get("kind"),
                        "side": payload.get("side"),
                        "has_sweep": payload.get("has_sweep"),
                        "premium_usd": payload.get("premium_usd"),
                        "contracts": payload.get("contracts"),
                        "size": payload.get("size"),
                        "outer_mode": outer_mode,
                        "outer_quote_mode": msg.get("quote_mode"),
                        "inner_mode": payload.get("mode"),
                        "inner_quote_mode": payload.get("quote_mode"),
                        "epoch": cur_flow_epoch,
                        "active_ticker": self.active_ticker,
                        "session_date_et": self.session_date_et,
                        "received_at": received_at,
                    })
                self.on_flow_trade(payload)

        status_updates: dict[str, Any] = {}
        if latest_idx_ts is not None:
            status_updates["last_index_at"] = latest_idx_ts
        if saw_quote:
            status_updates["last_quote_at"] = now_iso
        if saw_flow:
            status_updates["last_flow_at"] = now_iso
        if status_updates:
            self._set_status(**status_updates)


def _epoch_to_dt_utc(val: float) -> datetime | None:
    if not math.isfinite(val) or val <= 0:
        return None
    if val > 1e17:
        val /= 1e9
    elif val > 1e14:
        val /= 1e6
    elif val > 1e11:
        val /= 1e3
    try:
        return datetime.fromtimestamp(val, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _extract_price_event_ts(channel: str, payload: dict[str, Any]) -> tuple[Any, datetime | None, str | None]:
    """Extract and validate an in-payload event timestamp separated by channel.

    Never falls back to outer message envelope timestamps, and rejects conflicting
    timestamp fields within the same payload (> 1.0s apart or unparseable).
    """
    if channel == "stock-trades":
        primary_keys = ("traded_at", "as_of", "timestamp", "occurred_at", "trade_time", "ts", "at", "t")
        conflict_keys: tuple[str, ...] = ()
    else:
        primary_keys = ("as_of", "timestamp", "occurred_at", "ts")
        conflict_keys = ("traded_at", "trade_time")

    primary_present: list[tuple[str, Any]] = []
    for k in primary_keys:
        val = payload.get(k)
        if val not in (None, ""):
            primary_present.append((k, val))
    if not primary_present:
        return None, None, "missing_ts"

    parsed_dts: list[datetime] = []
    first_raw: Any = None
    first_dt: datetime | None = None
    for idx, (_k, raw) in enumerate(primary_present):
        dt = _parse_iso_dt_opt(raw)
        if dt is None:
            return None, None, "conflicting_ts" if idx > 0 else "missing_ts"
        parsed_dts.append(dt)
        if idx == 0:
            first_raw = (
                raw
                if (isinstance(raw, (int, float)) and not isinstance(raw, bool))
                else str(raw).strip()
            )
            first_dt = dt

    for k in conflict_keys:
        val = payload.get(k)
        if val not in (None, ""):
            dt = _parse_iso_dt_opt(val)
            if dt is None:
                return None, None, "conflicting_ts"
            parsed_dts.append(dt)

    if len(parsed_dts) > 1:
        ref = parsed_dts[0]
        for other in parsed_dts[1:]:
            if abs((other - ref).total_seconds()) > 1.0:
                return None, None, "conflicting_ts"

    return first_raw, first_dt, None


def _parse_iso_dt_opt(raw: Any) -> datetime | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return _epoch_to_dt_utc(float(raw))
    if not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return _epoch_to_dt_utc(float(s))
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    return None if dt.tzinfo is None else dt.astimezone(timezone.utc)


def compute_ws_dual_leg_freshness(
    records: Iterable[dict[str, Any]],
    decision_slots: Iterable[dict[str, Any]],
    *,
    max_age_sec: float = 15.0,
) -> dict[str, Any]:
    """Measure dual-leg WS 15s freshness savings vs REST PIT quote queries (`2 units` per fresh slot)."""
    by_sym: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        p = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
        if not isinstance(p, dict):
            continue
        sym = str(p.get("contract_symbol") or rec.get("ticker") or "").strip().upper()
        q_dt = _parse_iso_dt_opt(p.get("quoted_at"))
        r_dt = _parse_iso_dt_opt(rec.get("received_at_utc") or p.get("received_at_utc"))
        if not sym or q_dt is None or r_dt is None:
            continue
        mode = str(p.get("quote_mode") or p.get("mode") or "unknown").strip().lower()
        try:
            bid, ask = float(p["bid_usd"]), float(p["ask_usd"])
            valid = (0 < bid <= ask and math.isfinite(ask) and not isinstance(p["bid_usd"], bool)
                     and not isinstance(p["ask_usd"], bool))
        except (KeyError, ValueError, TypeError):
            valid = False
        by_sym.setdefault(sym, []).append({"q_dt": q_dt, "r_dt": r_dt, "mode": mode, "valid": valid})
    for sym in by_sym:
        by_sym[sym].sort(key=lambda item: (item["q_dt"], item["r_dt"]))

    total = 0
    fresh_both = 0
    uncovered = 0
    snapshot_degraded = 0
    live_valid = 0
    for slot in decision_slots:
        dec_dt = _parse_iso_dt_opt(slot.get("decision_now_utc"))
        s_sym = str(slot.get("short_symbol") or "").strip().upper()
        l_sym = str(slot.get("long_symbol") or "").strip().upper()
        if dec_dt is None or not s_sym or not l_sym:
            continue
        total += 1
        leg_modes: list[str] = []
        ok_both = True
        for sym in (s_sym, l_sym):
            cands = [
                item for item in by_sym.get(sym, [])
                if item["r_dt"] is not None and item["r_dt"] <= dec_dt and 0.0 <= (dec_dt - item["q_dt"]).total_seconds() <= max_age_sec
            ]
            if not cands or not cands[-1]["valid"]:
                ok_both = False
                break
            leg_modes.append(cands[-1]["mode"])
        if ok_both:
            fresh_both += 1
            if all(m == "live" for m in leg_modes):
                live_valid += 1
            if any(m == "snapshot" for m in leg_modes):
                snapshot_degraded += 1
        else:
            uncovered += 1

    return {
        "decision_slots_total": total,
        "dual_leg_fresh_slots": fresh_both,
        "uncovered_slots": uncovered,
        "snapshot_degraded_slots": snapshot_degraded,
        "dual_leg_fresh_ratio": round(fresh_both / total, 4) if total > 0 else 0.0,
        "live_valid_slots": live_valid,
        "estimated_rest_units_saved": live_valid * 2,
    }
