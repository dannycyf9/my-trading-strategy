"""Read-only Alpaca Market Data REST client for TD-031 Phase 4 (V2.1 §1, §2.2, §4).

Enforces strict safety guards:
- GET requests ONLY against `https://data.alpaca.markets` market-data prefixes.
  Any trading/order host (e.g. `paper-api.alpaca.markets`, `api.alpaca.markets`)
  or non-GET method raises `Unverified("DISALLOWED_ALPACA_ENDPOINT")`.
- Homogeneous feed enforcement (never mixes IEX and SIP, never scales/derives).
- 50-symbol batch limit, 30% RPM headroom budget coordinator, RSS >= 1 GiB halt,
  atomic pagination + duplicate-ts/volume conflict checks via `parse_alpaca_bars_pages`.
- Rotating file log (10 MiB x 5); never logs API keys or secrets.
- Zero Nightwatch quota usage; zero broker order paths.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
from decimal import Decimal
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import resource
import sys
import urllib.error
from urllib.parse import urlencode, urlparse
import urllib.request

from .data import ET, LAG, STEP, Session
from .data_adapter import (
    AlpacaBudgetCoordinator,
    SnapshotStore,
    assert_homogeneous_feed,
    check_delayed_feed_ttl,
    parse_alpaca_bars_pages,
)
from .notify import _default_env_path
from .snapshot import Unverified, aware

ALPACA_DATA_BASE = "https://data.alpaca.markets"
ALPACA_DATA_HOST = "data.alpaca.markets"
ALLOWED_PATHS = (
    "/v2/stocks/bars",
    "/v2/stocks/snapshots",
    "/v1/corporate-actions",
    "/v1beta1/news",
)
ALLOWED_FEEDS = frozenset({"iex", "sip"})
ALLOWED_TIMEFRAMES = frozenset({"1Day", "5Min"})
MAX_BATCH_SYMBOLS = 50
MAX_MULTIDAY_5MIN_SYMBOLS = 5
MAX_RSS_BYTES = 1024**3  # 1 GiB
DEFAULT_HEADROOM_PCT = 0.30  # V2.1 §1: reserve >= 30% headroom
LOG_MAX_BYTES = 10 * 1024 * 1024  # 10 MiB
LOG_BACKUP_COUNT = 5


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def configure_rotating_logger(
    log_path: Path | str,
    name: str = "equity_swing.phase4",
) -> logging.Logger:
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    target = str(path.resolve())
    if not any(
        isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", None) == target
        for h in logger.handlers
    ):
        handler = RotatingFileHandler(
            target,
            maxBytes=LOG_MAX_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)
    return logger


def current_rss_bytes() -> int:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return int(rss if sys.platform == "darwin" else rss * 1024)


def validate_readonly_url(url: str, method: str = "GET") -> None:
    if str(method).upper() != "GET":
        raise Unverified("DISALLOWED_ALPACA_ENDPOINT:NON_GET")
    parsed = urlparse(url)
    if parsed.scheme.lower() != "https" or parsed.netloc.lower() != ALPACA_DATA_HOST:
        raise Unverified(f"DISALLOWED_ALPACA_ENDPOINT:{parsed.netloc}")
    if parsed.path not in ALLOWED_PATHS or parsed.params or parsed.fragment:
        raise Unverified(f"DISALLOWED_ALPACA_ENDPOINT:{parsed.path}")


def _default_credentials_resolver(env_path: Path | None = None) -> tuple[str, str]:
    from secrets_loader import get_secret

    resolved_env = _default_env_path(env_path)
    key = get_secret("APCA_API_KEY_ID", env_path=resolved_env)
    secret = get_secret("APCA_API_SECRET_KEY", env_path=resolved_env)
    if not key or not secret:
        raise Unverified("MISSING_ALPACA_CREDENTIALS")
    return key, secret


def _default_http_transport(
    url: str,
    headers: dict[str, str],
    timeout_s: float,
) -> tuple[int, dict[str, str], dict]:
    req = urllib.request.Request(url, headers=headers, method="GET")
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(req, timeout=timeout_s) as resp:
            status = int(resp.getcode() or 0)
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            raw = resp.read(16 * 1024**2 + 1)
            if len(raw) > 16 * 1024**2:
                raise Unverified("RESPONSE_TOO_LARGE")
            payload = json.loads(raw, parse_float=Decimal) if raw else {}
            return status, resp_headers, payload
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else ())}
        status = int(exc.code)
        try:
            raw = exc.read(4096).decode("utf-8", errors="ignore")
            payload = json.loads(raw) if raw.startswith("{") else {}
        except ValueError:
            payload = {}
        finally:
            exc.close()
        return status, resp_headers, payload


class AlpacaDataClient:
    """Strictly read-only, homogeneous-feed Alpaca Market Data client."""

    def __init__(
        self,
        *,
        feed: str = "iex",
        budget: AlpacaBudgetCoordinator,
        snapshot_store: SnapshotStore | None = None,
        credentials_resolver: Callable[[], tuple[str, str]] | None = None,
        transport: Callable[[str, dict[str, str], float], tuple[int, dict[str, str], dict]] | None = None,
        rss_bytes_fn: Callable[[], int] | None = None,
        timeout_s: float = 10.0,
        max_pages_per_batch: int = 20,
        logger: logging.Logger | None = None,
        env_path: Path | None = None,
    ) -> None:
        norm_feed = str(feed).strip().lower()
        if norm_feed not in ALLOWED_FEEDS:
            raise Unverified(f"UNSUPPORTED_ALPACA_FEED:{feed}")
        self.feed = norm_feed
        self.feed_label = assert_homogeneous_feed([norm_feed.upper()])
        self.budget = budget
        self.snapshot_store = snapshot_store
        self._credentials_resolver = credentials_resolver
        self._transport = transport
        self._rss_bytes_fn = rss_bytes_fn
        self.timeout_s = float(timeout_s)
        self.max_pages_per_batch = int(max_pages_per_batch)
        self.logger = logger
        self._env_path = env_path

    def _log(self, msg: str) -> None:
        if self.logger is not None:
            self.logger.info(msg)

    def _check_rss(self) -> None:
        fn = self._rss_bytes_fn or current_rss_bytes
        rss = int(fn())
        if rss >= MAX_RSS_BYTES:
            raise Unverified(f"RSS_LIMIT_EXCEEDED:{rss}>={MAX_RSS_BYTES}")

    def _auth_headers(self) -> dict[str, str]:
        if self._credentials_resolver is not None:
            key, secret = self._credentials_resolver()
        else:
            key, secret = _default_credentials_resolver(self._env_path)
        if not key or not secret:
            raise Unverified("MISSING_ALPACA_CREDENTIALS")
        return {
            "APCA-API-KEY-ID": str(key),
            "APCA-API-SECRET-KEY": str(secret),
            "Accept": "application/json",
            "User-Agent": "equity-swing-phase4/1.0",
        }

    def _get_json(
        self,
        path: str,
        params: dict,
        *,
        now_epoch: float | None = None,
    ) -> dict:
        self._check_rss()
        url = f"{ALPACA_DATA_BASE}{path}?{urlencode(params)}"
        validate_readonly_url(url, "GET")

        if self._transport is None:
            now_epoch = None
            slot = self.budget.live_request(self.timeout_s)
        else:
            slot = nullcontext(self.budget.acquire(now_epoch=now_epoch))
        with slot as (ok, reason):
            if not ok:
                self._log(f"budget_blocked path={path} reason={reason}")
                raise Unverified(f"BUDGET_BLOCKED:{reason}")

            headers = self._auth_headers()
            transport = _default_http_transport if self._transport is None else self._transport
            try:
                status, resp_headers, payload = transport(url, headers, self.timeout_s)
            except (TimeoutError, urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
                self._log(f"transport_error path={path} err={type(exc).__name__}")
                raise Unverified(f"ALPACA_TRANSPORT_ERROR:{type(exc).__name__}") from exc

            lower_headers = {str(k).lower(): str(v) for k, v in (resp_headers or {}).items()}
            self.budget.record_response(status, lower_headers.get("retry-after"), now_epoch=now_epoch)
        self._log(f"get path={path} feed={self.feed} status={status}")

        if status in (401, 403):
            raise Unverified(f"HTTP_{status}_AUTH_HALT")
        if status == 429:
            raise Unverified("HTTP_429_RATE_LIMITED")
        if status != 200:
            raise Unverified(f"HTTP_{status}_ERROR")
        self._check_rss()
        if not isinstance(payload, dict):
            raise Unverified("MALFORMED_ALPACA_RESPONSE")
        return payload

    def fetch_bars(
        self,
        symbols: list[str] | tuple[str, ...],
        *,
        timeframe: str,
        start: datetime,
        end: datetime,
        expected_feed: str | None = None,
        now_epoch: float | None = None,
    ) -> dict[str, list[dict]]:
        if timeframe not in ALLOWED_TIMEFRAMES:
            raise Unverified(f"UNSUPPORTED_TIMEFRAME:{timeframe}")
        aware(start)
        aware(end)
        if end < start:
            raise Unverified("INVALID_TIME_RANGE")
        if expected_feed is not None:
            assert_homogeneous_feed([self.feed_label, expected_feed])

        unique_syms = sorted({str(s).strip().upper() for s in symbols if str(s).strip()})
        if not unique_syms:
            return {}

        out: dict[str, list[dict]] = {}
        # Multi-day 5m profiles can exceed 20 pages across a large universe.
        # Split before paging, preserving both the per-batch cap and cursor checks.
        multi_day = start.astimezone(ET).date() != end.astimezone(ET).date()
        size = MAX_MULTIDAY_5MIN_SYMBOLS if timeframe == "5Min" and multi_day else MAX_BATCH_SYMBOLS
        for i in range(0, len(unique_syms), size):
            chunk = unique_syms[i : i + size]
            per_sym_pages: dict[str, list[dict]] = {sym: [] for sym in chunk}
            token: str | None = None
            seen_tokens: set[str] = set()
            finished = False

            for _ in range(self.max_pages_per_batch):
                params = {
                    "symbols": ",".join(chunk),
                    "timeframe": timeframe,
                    "feed": self.feed,
                    "adjustment": "raw",
                    "start": start.astimezone(timezone.utc).isoformat(),
                    "end": end.astimezone(timezone.utc).isoformat(),
                    "limit": 10000,
                }
                if token is not None:
                    params["page_token"] = token
                data = self._get_json("/v2/stocks/bars", params, now_epoch=now_epoch)
                assert_homogeneous_feed([self.feed_label, data.get("feed")])
                bars_map = data.get("bars")
                if bars_map is None:
                    bars_map = {}
                if not isinstance(bars_map, dict):
                    raise Unverified("MALFORMED_BARS_MAP")
                next_token = data.get("next_page_token")
                if next_token is not None:
                    if not isinstance(next_token, str) or not next_token:
                        raise Unverified("INVALID_PAGE_TOKEN")
                    if next_token in seen_tokens:
                        raise Unverified("PAGINATION_CYCLE")
                    seen_tokens.add(next_token)

                for sym in chunk:
                    sym_rows = bars_map.get(sym) or []
                    per_sym_pages[sym].append({"bars": sym_rows, "next_page_token": next_token})

                if next_token is None:
                    finished = True
                    break
                token = next_token

            if not finished:
                raise Unverified("PAGINATION_TRUNCATED")

            for sym in chunk:
                out[sym] = parse_alpaca_bars_pages(per_sym_pages[sym], expected_feed=self.feed_label)

        return out

    def fetch_intraday_5min(
        self,
        symbols: list[str] | tuple[str, ...],
        session: Session,
        *,
        as_of: datetime,
        now_epoch: float | None = None,
    ) -> tuple[dict[str, list[dict]], dict[str, str]]:
        """Fetch completed intraday 5Min bars strictly <= as_of with delayed-TTL tags."""
        aware(as_of)
        end = min(session.close, as_of)
        if end <= session.start:
            return {s: [] for s in symbols}, {s: "NO_COMPLETED_BARS" for s in symbols}

        raw_map = self.fetch_bars(
            symbols,
            timeframe="5Min",
            start=session.start,
            end=end,
            expected_feed=self.feed_label,
            now_epoch=now_epoch,
        )
        bars_by_sym: dict[str, list[dict]] = {}
        ttl_by_sym: dict[str, str] = {}
        for sym, rows in raw_map.items():
            completed = [
                b for b in rows
                if session.start <= b["t"] < session.close
                and (b["t"] - session.start) % STEP == timedelta(0)
                and b["t"] + STEP + LAG <= as_of
            ]
            bars_by_sym[sym] = completed
            if not completed:
                ttl_by_sym[sym] = "NO_COMPLETED_BARS"
            else:
                latest_end = completed[-1]["t"] + STEP
                ttl_by_sym[sym] = check_delayed_feed_ttl(latest_end, as_of, max_age_s=300)
        return bars_by_sym, ttl_by_sym

    def fetch_ep_news(self, symbols, *, start: datetime, end: datetime):
        """Bounded first page with attribution and publication times. Preserve errors."""
        data = self._get_json("/v1beta1/news", {
            "symbols": ",".join(sorted(set(symbols))),
            "start": aware(start).astimezone(timezone.utc).isoformat(),
            "end": aware(end).astimezone(timezone.utc).isoformat(),
            "sort": "desc", "limit": 50,
        })
        if not isinstance(data.get("news"), list):
            raise Unverified("MALFORMED_EP_NEWS")
        return data["news"], bool(data.get("next_page_token"))

    def fetch_news_headlines(
        self,
        symbol: str,
        *,
        start: datetime,
        end: datetime,
        limit: int = 5,
        now_epoch: float | None = None,
    ) -> tuple[str, ...]:
        """Audit-only EP headline lookup. Failures degrade to empty tuple (MISSING)."""
        try:
            data = self._get_json(
                "/v1beta1/news",
                {
                    "symbols": str(symbol).upper(),
                    "start": aware(start).astimezone(timezone.utc).isoformat(),
                    "end": aware(end).astimezone(timezone.utc).isoformat(),
                    "limit": max(1, min(int(limit), 50)),
                },
                now_epoch=now_epoch,
            )
            items = data.get("news") or []
            return tuple(
                str(item.get("headline", "")).strip()
                for item in items
                if isinstance(item, dict) and str(item.get("headline", "")).strip()
            )
        except Unverified:
            return ()

    def probe_permissions(self, *, now_epoch: float | None = None) -> dict:
        """Historical samples only. Same budget, cooldown and auth halt as all GETs."""
        now_utc = datetime.now(timezone.utc) if now_epoch is None else datetime.fromtimestamp(now_epoch, tz=timezone.utc)
        start = (now_utc - timedelta(days=7)).isoformat()
        end = (now_utc - timedelta(minutes=20)).isoformat()

        results: dict[str, dict] = {}
        for probe_feed in ("iex", "sip"):
            try:
                payload = self._get_json("/v2/stocks/bars", {
                    "symbols": "QQQ", "timeframe": "1Day", "feed": probe_feed,
                    "adjustment": "raw", "start": start, "end": end, "limit": 1,
                }, now_epoch=now_epoch)
                assert_homogeneous_feed([probe_feed, payload.get("feed")])
                rows = (payload.get("bars") or {}).get("QQQ", [])
                sample = parse_alpaca_bars_pages([{"bars": rows}], expected_feed=probe_feed.upper())
                results[probe_feed] = {"http_status": 200, "accessible": bool(sample), "sample_bars": len(sample)}
            except Unverified as exc:
                results[probe_feed] = {"http_status": None, "accessible": False, "error": str(exc)}

        recommended = "sip" if results["sip"]["accessible"] else ("iex" if results["iex"]["accessible"] else None)
        return {
            "nightwatch_quota_used": 0,
            "broker_endpoints_touched": 0,
            "iex": results["iex"],
            "sip": results["sip"],
            "recommended_free_feed": recommended,
        }
