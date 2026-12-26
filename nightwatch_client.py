"""Read-only Nightwatch REST client; environment-based credentials only."""

import fcntl
import json
import os
import re
import sys
import tempfile
import threading
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from secrets_loader import SecretError, get_secret

DEFAULT_RATE_LIMIT_PATH = Path(__file__).resolve().parent / "state" / "nightwatch_rate_limit.json"
DEFAULT_TELEMETRY_PATH = Path(__file__).resolve().parent / "logs" / "nightwatch_rest_telemetry.jsonl"


def _safe_int_header(raw: str | None) -> int | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        return None


def append_rest_telemetry(
    path: Path | str | None,
    *,
    engine: str,
    endpoint: str,
    status_code: int | None,
    quota_remaining: int | None = None,
    quota_cost: int | None = None,
    retry_after_sec: float | None = None,
    latency_ms: float | None = None,
    error_code: str = "",
    now_ts: float | None = None,
) -> None:
    """Append one secret-free JSONL telemetry row; never raise into caller."""
    if path is None:
        return
    try:
        ts = float(now_ts) if now_ts is not None else time.time()
        dt_utc = datetime.fromtimestamp(ts, tz=timezone.utc)
        rec = {
            "ts_utc": dt_utc.isoformat(),
            "session_date_et": dt_utc.astimezone(ZoneInfo("America/New_York")).date().isoformat(),
            "pid": os.getpid(),
            "engine": str(engine or "unknown")[:64],
            "endpoint": str(endpoint or "").split("?", 1)[0][:160],
            "status_code": status_code,
            "quota_remaining": quota_remaining,
            "quota_cost": quota_cost,
            "retry_after_sec": round(float(retry_after_sec), 2) if retry_after_sec is not None else None,
            "latency_ms": round(float(latency_ms), 1) if latency_ms is not None else None,
            "error_code": str(error_code or "")[:64],
        }
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
    except Exception:
        pass


def parse_retry_after_seconds(
    header_val: str | None,
    *,
    default: float = 5.0,
    now_ts: float | None = None,
) -> float:
    """Parse HTTP Retry-After (seconds or HTTP-date) without truncating long cooldowns."""
    raw = str(header_val or "").strip()
    if not raw:
        return max(1.0, float(default))
    try:
        return max(1.0, float(raw))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now = float(now_ts) if now_ts is not None else time.time()
        return max(1.0, dt.timestamp() - now)
    except (TypeError, ValueError, OverflowError):
        return max(1.0, float(default))


class RateLimitCoordinator:
    """Cross-process Nightwatch RPM (<60 RPM), snapshot (>=1s), and 429 cooldown coordinator."""

    def __init__(
        self,
        path: Path | str = DEFAULT_RATE_LIMIT_PATH,
        *,
        max_rpm: int = 55,
        min_snapshot_interval_sec: float = 1.05,
        min_interval_sec: float = 0.25,
        time_fn=time.time,
        sleep_fn=time.sleep,
    ):
        self.path = Path(path)
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")
        self.max_rpm = max(1, int(max_rpm))
        self.min_snapshot_interval_sec = max(1.0, float(min_snapshot_interval_sec))
        self.min_interval_sec = max(0.0, float(min_interval_sec))
        self._time = time_fn
        self._sleep = sleep_fn

    @contextmanager
    def _locked(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fh = self.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()

    def _read_state(self) -> dict:
        if not self.path.exists():
            return {"req_timestamps": [], "last_snapshot_at": 0.0, "last_request_at": 0.0, "cooldown_until": 0.0}
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
        except (OSError, json.JSONDecodeError):
            pass
        return {"req_timestamps": [], "last_snapshot_at": 0.0, "last_request_at": 0.0, "cooldown_until": 0.0}

    def _write_state(self, state: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", suffix=".tmp", dir=str(self.path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(state))
                fh.flush()
            os.replace(tmp_path, self.path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    def _try_acquire_once(self, *, is_snapshot: bool) -> float:
        with self._locked():
            now = float(self._time())
            state = self._read_state()
            req_ts = sorted(
                float(t)
                for t in (state.get("req_timestamps") or [])
                if isinstance(t, (int, float)) and (now - 60.0) < float(t) <= (now + 5.0)
            )
            last_snap = float(state.get("last_snapshot_at") or 0.0)
            last_req = float(state.get("last_request_at") or 0.0)
            cooldown = float(state.get("cooldown_until") or 0.0)

            waits = [0.0]
            if cooldown > now:
                waits.append(cooldown - now)
            if is_snapshot and last_snap > 0.0 and (last_snap + self.min_snapshot_interval_sec) > now:
                waits.append((last_snap + self.min_snapshot_interval_sec) - now)
            if last_req > 0.0 and (last_req + self.min_interval_sec) > now:
                waits.append((last_req + self.min_interval_sec) - now)
            if len(req_ts) >= self.max_rpm:
                waits.append((req_ts[-self.max_rpm] + 60.0) - now)

            wait = max(waits)
            if wait > 1e-6:
                return wait

            req_ts.append(now)
            state["req_timestamps"] = req_ts
            state["last_request_at"] = now
            if is_snapshot:
                state["last_snapshot_at"] = now
            state["cooldown_until"] = cooldown if cooldown > now else 0.0
            self._write_state(state)
            return 0.0

    def cooldown_remaining(self) -> float:
        now = float(self._time())
        state = self._read_state()
        cooldown = float(state.get("cooldown_until") or 0.0)
        return max(0.0, cooldown - now)

    def acquire(self, *, is_snapshot: bool = False, deadline_ts: float | None = None) -> None:
        for _ in range(240):
            wait = self._try_acquire_once(is_snapshot=is_snapshot)
            if wait <= 0.0:
                return
            if deadline_ts is not None:
                rem = float(deadline_ts) - float(self._time())
                if rem <= 0.0 or wait > rem:
                    raise NightwatchError("Nightwatch rate-limit wait would exceed deadline")
            self._sleep(wait)
        raise NightwatchError("Nightwatch rate-limit coordinator wait timeout")

    def record_rate_limit(self, retry_after_sec: float) -> float:
        wait = max(1.0, float(retry_after_sec))
        with self._locked():
            now = float(self._time())
            state = self._read_state()
            cur = float(state.get("cooldown_until") or 0.0)
            state["cooldown_until"] = max(cur, now + wait)
            self._write_state(state)
        return wait


class NightwatchError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        retry_after_seconds: float | None = None,
        status_code: int | None = None,
        error_code: str = "",
        earliest_date: str | None = None,
    ):
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds
        self.status_code = status_code
        self.error_code = error_code
        self.earliest_date = earliest_date


class NightwatchClient:
    def __init__(
        self,
        key: str | None = None,
        opener=urlopen,
        *,
        min_interval_seconds: float = 1.2,
        coordinator: RateLimitCoordinator | None = None,
        rate_limit_path: Path | str | None = None,
        max_in_flight: int | None = None,
        telemetry_path: Path | str | None = None,
        telemetry_source: str | None = None,
        time_fn=time.time,
        sleep_fn=time.sleep,
    ):
        if key:
            self._key = key
        else:
            try:
                self._key = get_secret("YEHANGSHE_API_KEY")
            except SecretError as exc:
                raise NightwatchError(str(exc)) from None
        if not self._key:
            raise NightwatchError("YEHANGSHE_API_KEY is not set")
        self._opener = opener
        self._min_interval = max(0.0, float(min_interval_seconds))
        self._time = time_fn
        self._sleep = sleep_fn
        self._last_request = 0.0
        self.monthly_remaining = None
        self._in_flight_sem = (
            threading.BoundedSemaphore(max(1, int(max_in_flight)))
            if max_in_flight is not None
            else None
        )
        if coordinator is not None:
            self._coordinator: RateLimitCoordinator | None = coordinator
        elif rate_limit_path is not None:
            self._coordinator = RateLimitCoordinator(
                rate_limit_path,
                min_interval_sec=self._min_interval,
                time_fn=time_fn,
                sleep_fn=sleep_fn,
            )
        elif opener is urlopen:
            self._coordinator = RateLimitCoordinator(
                DEFAULT_RATE_LIMIT_PATH,
                min_interval_sec=self._min_interval,
                time_fn=time_fn,
                sleep_fn=sleep_fn,
            )
        else:
            self._coordinator = None
        self._telemetry_source = (telemetry_source or Path(sys.argv[0]).stem or "unknown")[:64]
        if telemetry_path is not None:
            self._telemetry_path: Path | None = Path(telemetry_path)
        elif opener is urlopen:
            self._telemetry_path = DEFAULT_TELEMETRY_PATH
        else:
            self._telemetry_path = None

    def get(self, path: str, max_attempts: int = 4, *, deadline_ts: float | None = None) -> dict:
        if not path.startswith("/v1/"):
            raise ValueError("unexpected API path")
        is_snapshot = "/snapshot" in path
        for attempt in range(max_attempts):
            if deadline_ts is not None and float(self._time()) >= float(deadline_ts):
                raise NightwatchError("Nightwatch request deadline reached")
            # Account is shared; enforce shared RPM, snapshot (>=1s), and 429 cooldowns.
            if self._coordinator is not None:
                self._coordinator.acquire(is_snapshot=is_snapshot, deadline_ts=deadline_ts)
            else:
                now_t = float(self._time())
                delay = self._min_interval - (now_t - self._last_request)
                if delay > 0 and self._last_request > 0.0:
                    if deadline_ts is not None and delay > (float(deadline_ts) - now_t):
                        raise NightwatchError("Nightwatch min-interval wait would exceed deadline")
                    self._sleep(delay)
                self._last_request = float(self._time())
            req_timeout = 15
            if deadline_ts is not None:
                rem = float(deadline_ts) - float(self._time())
                if rem <= 0.0:
                    raise NightwatchError("Nightwatch request deadline reached")
                req_timeout = max(0.5, min(15.0, rem))
            req = Request("https://api.yehangshe.com" + path,
                          headers={"Authorization": "Bearer " + self._key,
                                   "Accept": "application/json"})
            attempt_t0 = float(self._time())
            try:
                sem_ctx = self._in_flight_sem if self._in_flight_sem is not None else nullcontext()
                with sem_ctx:
                    with self._opener(req, timeout=req_timeout) as response:
                        body = json.load(response)
                        resp_status = int(getattr(response, "status", 200))
                        rem_hdr = response.headers.get("X-Quota-Remaining") if getattr(response, "headers", None) else None
                        cost_hdr = response.headers.get("X-Quota-Cost") if getattr(response, "headers", None) else None
                        parsed_rem = _safe_int_header(rem_hdr)
                        parsed_cost = _safe_int_header(cost_hdr)
                        if parsed_rem is not None:
                            self.monthly_remaining = parsed_rem
                        if path == "/v1/discover":
                            self.monthly_remaining = body.get("data", {}).get("quota", {}).get("monthly_remaining")
                        append_rest_telemetry(
                            self._telemetry_path,
                            engine=self._telemetry_source,
                            endpoint=path,
                            status_code=resp_status,
                            quota_remaining=self.monthly_remaining if path == "/v1/discover" else parsed_rem,
                            quota_cost=parsed_cost,
                            latency_ms=(float(self._time()) - attempt_t0) * 1000.0,
                            now_ts=float(self._time()),
                        )
                        if deadline_ts is not None and float(self._time()) > float(deadline_ts):
                            raise NightwatchError("Nightwatch response exceeded deadline")
                        if resp_status == 202:
                            if attempt + 1 < max_attempts:
                                wait = max(1.0, min(30.0, float(body.get("_meta", {}).get("retry_after_seconds", 5))))
                                if deadline_ts is not None and (float(self._time()) + wait) >= float(deadline_ts):
                                    raise NightwatchError(
                                        "Nightwatch 202 retry would exceed deadline",
                                        retry_after_seconds=wait,
                                        status_code=202,
                                        error_code="PROCESSING",
                                    )
                                self._sleep(wait)
                                continue
                            raise NightwatchError(
                                "Nightwatch data still materializing",
                                status_code=202,
                                error_code="PROCESSING",
                            )
                        return body
            except HTTPError as exc:
                lat_ms = (float(self._time()) - attempt_t0) * 1000.0
                try:
                    body = None
                    if exc.code == 503:
                        wait = 5.0
                        code503 = ""
                        try:
                            body = json.load(exc)
                            err503 = body.get("error", {}) if isinstance(body, dict) else {}
                            raw_wait = err503.get("retry_after_seconds", 5) if isinstance(err503, dict) else 5
                            wait = float(raw_wait)
                            code503 = str(err503.get("code", "")).strip() if isinstance(err503, dict) else ""
                        except (ValueError, TypeError, AttributeError):
                            wait = 5.0
                        append_rest_telemetry(
                            self._telemetry_path,
                            engine=self._telemetry_source,
                            endpoint=path,
                            status_code=503,
                            retry_after_sec=wait,
                            latency_ms=lat_ms,
                            error_code=code503 or "SERVICE_UNAVAILABLE",
                            now_ts=float(self._time()),
                        )
                        if wait > 60.0:
                            raise NightwatchError(
                                f"Nightwatch read model unavailable (retry_after={int(wait)}s)",
                                retry_after_seconds=wait,
                                status_code=503,
                                error_code=code503 or "SERVICE_UNAVAILABLE",
                            ) from None
                        if attempt + 1 < max_attempts:
                            sleep_sec = max(1.0, min(30.0, wait))
                            if deadline_ts is not None and (float(self._time()) + sleep_sec) >= float(deadline_ts):
                                raise NightwatchError(
                                    "Nightwatch 503 retry would exceed deadline",
                                    retry_after_seconds=wait,
                                    status_code=503,
                                    error_code=code503 or "SERVICE_UNAVAILABLE",
                                ) from None
                            self._sleep(sleep_sec)
                            continue
                        raise NightwatchError(
                            "Nightwatch read model unavailable",
                            retry_after_seconds=wait,
                            status_code=503,
                            error_code=code503 or "SERVICE_UNAVAILABLE",
                        ) from None
                    if exc.code == 429:
                        try:
                            body = json.load(exc)
                            exhausted = body.get("error", {}).get("code") == "QUOTA_EXHAUSTED"
                        except (ValueError, AttributeError):
                            exhausted = False
                        if exhausted:
                            append_rest_telemetry(
                                self._telemetry_path,
                                engine=self._telemetry_source,
                                endpoint=path,
                                status_code=429,
                                latency_ms=lat_ms,
                                error_code="QUOTA_EXHAUSTED",
                                now_ts=float(self._time()),
                            )
                            raise NightwatchError(
                                "monthly quota exhausted",
                                status_code=429,
                                error_code="QUOTA_EXHAUSTED",
                            ) from None
                        wait = parse_retry_after_seconds(
                            exc.headers.get("Retry-After") if exc.headers else None,
                            now_ts=float(self._time()),
                        )
                        append_rest_telemetry(
                            self._telemetry_path,
                            engine=self._telemetry_source,
                            endpoint=path,
                            status_code=429,
                            retry_after_sec=wait,
                            latency_ms=lat_ms,
                            error_code="RATE_LIMITED",
                            now_ts=float(self._time()),
                        )
                        if self._coordinator is not None:
                            self._coordinator.record_rate_limit(wait)
                        if wait > 90.0:
                            raise NightwatchError(
                                f"Nightwatch rate limited (retry_after={int(round(wait))}s)",
                                retry_after_seconds=wait,
                                status_code=429,
                                error_code="RATE_LIMITED",
                            ) from None
                        if attempt + 1 < max_attempts:
                            if deadline_ts is not None and (float(self._time()) + wait) >= float(deadline_ts):
                                raise NightwatchError(
                                    f"Nightwatch rate limited (retry_after={int(round(wait))}s)",
                                    retry_after_seconds=wait,
                                    status_code=429,
                                    error_code="RATE_LIMITED",
                                ) from None
                            self._sleep(wait)
                            continue
                        raise NightwatchError(
                            f"Nightwatch rate limited (retry_after={int(round(wait))}s)",
                            retry_after_seconds=wait,
                            status_code=429,
                            error_code="RATE_LIMITED",
                        ) from None
                    if body is None and exc.code not in (503, 429):
                        try:
                            body = json.load(exc)
                        except (ValueError, AttributeError):
                            body = None
                    err = body.get("error") if isinstance(body, dict) else None
                    code = str(err.get("code", "")).strip() if isinstance(err, dict) else ""
                    msg = str(err.get("message", "")).strip()[:120] if isinstance(err, dict) else ""
                    earliest = None
                    if isinstance(err, dict) and err.get("earliest_date"):
                        earliest = str(err["earliest_date"]).strip()
                    elif isinstance(body, dict) and body.get("earliest_date"):
                        earliest = str(body["earliest_date"]).strip()
                    elif msg:
                        m_dt = re.search(r"\b(20\d{2}-\d{2}-\d{2})\b", msg)
                        if m_dt:
                            earliest = m_dt.group(1)
                    append_rest_telemetry(
                        self._telemetry_path,
                        engine=self._telemetry_source,
                        endpoint=path,
                        status_code=exc.code,
                        latency_ms=lat_ms,
                        error_code=code or f"HTTP_{exc.code}",
                        now_ts=float(self._time()),
                    )
                    if code or msg:
                        detail = f" ({code})" if code else ""
                        suffix = f": {msg}" if msg else ""
                        raise NightwatchError(
                            f"Nightwatch HTTP {exc.code}{detail}{suffix}",
                            status_code=exc.code,
                            error_code=code,
                            earliest_date=earliest,
                        ) from None
                    raise NightwatchError(f"Nightwatch HTTP {exc.code}", status_code=exc.code) from None
                finally:
                    exc.close()
            except (URLError, TimeoutError):
                append_rest_telemetry(
                    self._telemetry_path,
                    engine=self._telemetry_source,
                    endpoint=path,
                    status_code=None,
                    latency_ms=(float(self._time()) - attempt_t0) * 1000.0,
                    error_code="NETWORK_ERROR",
                    now_ts=float(self._time()),
                )
                raise NightwatchError("Nightwatch network error") from None
        raise NightwatchError("Nightwatch retry limit reached")

    @staticmethod
    def _validate_ticker(ticker: str) -> str:
        if not isinstance(ticker, str) or not ticker.isalnum() or not (1 <= len(ticker) <= 12):
            raise ValueError("ticker must be 1-12 alphanumeric characters")
        return ticker

    @staticmethod
    def _query_suffix(params: dict | None) -> str:
        if not params:
            return ""
        clean = {k: v for k, v in params.items() if v is not None}
        return ("?" + urlencode(clean)) if clean else ""

    def discover(self) -> dict:
        return self.get("/v1/discover")

    def openapi(self) -> dict:
        return self.get("/v1/openapi.json")

    def heatmap_snapshot(self, ticker: str = "SPX") -> dict:
        if ticker != "SPX":
            raise ValueError("this strategy requires SPX")
        return self.get("/v1/derived/heatmap/" + quote(ticker) + "/snapshot")

    def heatmap_snapshot_for(self, ticker: str) -> dict:
        self._validate_ticker(ticker)
        return self.get("/v1/derived/heatmap/" + quote(ticker) + "/snapshot")

    def heatmap_live(self, ticker: str = "SPX", metric: str = "gex") -> dict:
        self._validate_ticker(ticker)
        if metric not in ("gex", "vex"):
            raise ValueError("metric must be 'gex' or 'vex'")
        return self.get("/v1/derived/heatmap/" + quote(ticker) + "/live?" + urlencode({"metric": metric}))

    def spx_five_minute_bars(self, session_date_et: str | None = None) -> dict:
        day = session_date_et or datetime.now(ZoneInfo("America/New_York")).date().isoformat()
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", day):
            raise ValueError("session_date_et must be YYYY-MM-DD")
        params: dict[str, str] = {"interval": "1m", "from": day, "to": day, "limit": "500"}
        first = self.stock_bars("SPX", params)
        data = first.get("data") if isinstance(first, dict) else None
        if not isinstance(data, dict) or not isinstance(data.get("bars"), list):
            return first
        bars = list(data["bars"])
        total_raw = data.get("total_bars")
        total = int(total_raw) if isinstance(total_raw, (int, float)) and not isinstance(total_raw, bool) else None
        cursor = data.get("next_cursor") or (
            first.get("_meta", {}).get("next_cursor") if isinstance(first.get("_meta"), dict) else None
        )
        pages = 1
        while cursor and pages < 3 and (total is None or len(bars) < total):
            page = self.stock_bars("SPX", {**params, "cursor": str(cursor)})
            pdata = page.get("data") if isinstance(page, dict) else None
            if not isinstance(pdata, dict) or not isinstance(pdata.get("bars"), list) or not pdata["bars"]:
                break
            bars.extend(pdata["bars"])
            pages += 1
            cursor = pdata.get("next_cursor") or (
                page.get("_meta", {}).get("next_cursor") if isinstance(page.get("_meta"), dict) else None
            )
        merged_data = dict(data)
        merged_data["bars"] = bars
        merged = dict(first)
        merged["data"] = merged_data
        return merged

    def index_ohlc(self, ticker: str = "SPX") -> dict:
        self._validate_ticker(ticker)
        return self.get("/v1/stocks/index-ohlc/" + quote(ticker))

    def index_price_now(self, ticker: str = "SPX", *, max_attempts: int = 4, deadline_ts: float | None = None) -> dict:
        self._validate_ticker(ticker)
        return self.get(
            "/v1/stocks/index-price-now/" + quote(ticker),
            max_attempts=max_attempts,
            deadline_ts=deadline_ts,
        )

    def index_price_ticks(self, ticker: str = "SPX", params: dict | None = None) -> dict:
        self._validate_ticker(ticker)
        return self.get("/v1/stocks/index-price-ticks/" + quote(ticker) + self._query_suffix(params))

    def spx_index_ticks_window(
        self,
        session_date_et: str,
        start_time_et: str,
        end_time_et: str,
        *,
        limit: int = 500,
    ) -> list[dict]:
        """Fetch raw SPX 1-second index ticks inside one intraday ET window."""
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", session_date_et):
            raise ValueError("session_date_et must be YYYY-MM-DD")
        time_re = re.compile(r"^\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?\Z")
        if not time_re.fullmatch(start_time_et) or not time_re.fullmatch(end_time_et):
            raise ValueError("start_time_et/end_time_et must be HH:MM:SS[.sss]")
        lim = int(limit)
        if not 1 <= lim <= 500:
            raise ValueError("limit must be 1..500")

        base_params: dict[str, str] = {
            "date": session_date_et,
            "start_time": start_time_et,
            "end_time": end_time_et,
            "limit": str(lim),
        }
        first = self.index_price_ticks("SPX", base_params)
        if not isinstance(first, dict) or (isinstance(first.get("_meta"), dict) and first["_meta"].get("stale")):
            raise NightwatchError("SPX index ticks response stale or invalid")
        data = first.get("data")
        if not isinstance(data, dict) or data.get("ticker") != "SPX" or not isinstance(data.get("ticks"), list):
            raise NightwatchError("SPX index ticks response shape unverified")

        ticks = list(data["ticks"])
        cursor = (
            (first.get("_meta") or {}).get("next_cursor")
            if isinstance(first.get("_meta"), dict)
            else None
        ) or data.get("next_cursor")
        pages = 1
        while cursor and pages < 4:
            page = self.index_price_ticks("SPX", {**base_params, "cursor": str(cursor)})
            if not isinstance(page, dict) or (isinstance(page.get("_meta"), dict) and page["_meta"].get("stale")):
                raise NightwatchError("SPX index ticks page stale or invalid")
            pdata = page.get("data")
            if not isinstance(pdata, dict) or pdata.get("ticker") != "SPX" or not isinstance(pdata.get("ticks"), list):
                raise NightwatchError("SPX index ticks page shape unverified")
            if not pdata["ticks"]:
                break
            ticks.extend(pdata["ticks"])
            pages += 1
            cursor = (
                (page.get("_meta") or {}).get("next_cursor")
                if isinstance(page.get("_meta"), dict)
                else None
            ) or pdata.get("next_cursor")
        return ticks

    def stock_bars(self, ticker: str, params: dict | None = None, *,
                   max_attempts: int = 4, deadline_ts: float | None = None) -> dict:
        self._validate_ticker(ticker)
        return self.get("/v1/stocks/bars/" + quote(ticker) + self._query_suffix(params),
                        max_attempts=max_attempts, deadline_ts=deadline_ts)

    def option_quotes(self, contracts: list[str], *, max_attempts: int = 4, deadline_ts: float | None = None) -> dict:
        if not contracts or len(contracts) > 50:
            raise ValueError("request 1-50 option contracts")
        if any(not c.startswith("SPXW") or not c.isalnum() for c in contracts):
            raise ValueError("only SPXW option contracts are accepted")
        response = self.get(
            "/v1/options/quotes?" + urlencode({"contracts": ",".join(contracts)}),
            max_attempts=max_attempts,
            deadline_ts=deadline_ts,
        )

        tap = getattr(self, "archive_tap", None)
        if tap is not None:
            received = datetime.now(timezone.utc)
            try:
                data = response.get("data") or {}
                if not data.get("unavailable") and not (response.get("_meta") or {}).get("stale"):
                    for row in data.get("quotes") or []:
                        symbol = row.get("contract_symbol")
                        if symbol not in contracts or not row.get("quoted_at"):
                            continue
                        tap.tap_record(
                            record_key=f"spx_rest_quote:{symbol}:{received.isoformat()}",
                            dataset="spx_rest_quote", ticker=symbol,
                            session_date_et=received.astimezone(ZoneInfo("America/New_York")).date().isoformat(),
                            event_at_utc=row["quoted_at"], received_at_utc=received.isoformat(),
                            payload={k: row.get(k) for k in ("contract_symbol", "quoted_at", "bid_usd",
                                                            "ask_usd", "bid_size", "ask_size")})
            except Exception:
                # A diagnostic sink must never prevent access to a risk-monitoring quote.
                import logging
                logging.getLogger(__name__).warning("SPX quote archive unavailable")
        return response

    def option_quotes_batch(self, contracts: list[str]) -> dict:
        if not contracts or len(contracts) > 50:
            raise ValueError("request 1-50 option contracts")
        occ_re = re.compile(r"^[A-Z]{1,6}[0-9]{6}[CP][0-9]{8}\Z")
        if any(not isinstance(c, str) or not occ_re.fullmatch(c) for c in contracts):
            raise ValueError("invalid OCC option contract symbol")
        return self.get("/v1/options/quotes?" + urlencode({"contracts": ",".join(contracts)}))

    def flow_trades(self, params: dict | None = None) -> dict:
        clean = {k: v for k, v in (params or {}).items() if v is not None}
        if "limit" in clean:
            limit = int(clean["limit"])
            if not 1 <= limit <= 25:
                raise ValueError("flow_trades limit must be 1..25")
        return self.get("/v1/flow/trades" + self._query_suffix(clean))

    @staticmethod
    def _validate_contract(contract: str) -> str:
        clean = str(contract or "").strip()
        if not clean or not re.fullmatch(r"[A-Za-z0-9_.\-:]{4,40}", clean):
            raise ValueError("contract must be valid OSI/symbol identifier")
        return clean

    def heatmap_history(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/derived/heatmap/{quote(ticker)}/history{self._query_suffix(params)}")

    def heatmap_history_1m(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/derived/heatmap/{quote(ticker)}/history-1m{self._query_suffix(params)}")

    def dealer_gex_history(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/derived/dealer-gex/{quote(ticker)}/history{self._query_suffix(params)}")

    def dealer_gex_history_1m(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/derived/dealer-gex/{quote(ticker)}/history-1m{self._query_suffix(params)}")

    def option_contracts_on_date(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/options/contracts-on-date/{quote(ticker)}{self._query_suffix(params)}")

    def option_contract_at_time(self, contract: str, params: dict | None = None) -> dict:
        contract = self._validate_contract(contract)
        return self.get(f"/v1/options/contract-at-time/{quote(contract)}{self._query_suffix(params)}")

    def option_contract_quote_history(self, contract: str, params: dict | None = None) -> dict:
        contract = self._validate_contract(contract)
        return self.get(f"/v1/options/contract-quote-history/{quote(contract)}{self._query_suffix(params)}")

    def option_chain_history(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/options/chain-history/{quote(ticker)}{self._query_suffix(params)}")

    def option_chain_greeks_history(self, ticker: str, params: dict | None = None) -> dict:
        ticker = self._validate_ticker(ticker)
        return self.get(f"/v1/options/chain-greeks-history/{quote(ticker)}{self._query_suffix(params)}")
