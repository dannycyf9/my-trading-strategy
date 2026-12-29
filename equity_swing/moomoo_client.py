"""TD-031 read-only, five-symbol Moomoo pilot. Importing this module needs no SDK."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta
from fractions import Fraction
from pathlib import Path
import threading
import time

from .calendar import session_for
from .data import Bar, ET, LAG, STEP
from .data_adapter import check_delayed_feed_ttl
from .journal import WriterLock
from .snapshot import Unverified, aware

PILOT = ("QQQ", "SPY", "IWM", "AAPL", "NVDA")


def _symbols(symbols):
    names = sorted(set(symbols))
    if not set(names).issubset(PILOT):
        raise Unverified("OUTSIDE_MOOMOO_PILOT")
    return names


def _checked(result, operation):
    if result[0] != 0:
        raise Unverified(f"MOOMOO_{operation}_DENIED_OR_FAILED")
    return result[1]


def _stamp(value):
    try:
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ET)
    except (ValueError, TypeError) as exc:
        raise Unverified("MOOMOO_BAD_TIMESTAMP") from exc


@contextmanager
def local_quotes():
    """One short-lived quote connection. Never touches another client's subscriptions."""
    import moomoo as sdk

    with WriterLock(Path("state/equity_swing/moomoo/probe.lock")):
        q = sdk.OpenQuoteContext(host="127.0.0.1", port=11111, ai_type=1)
        try:
            if not _checked(q.get_global_state(), "LOGIN").get("qot_logined"):
                raise Unverified("MOOMOO_NOT_LOGGED_IN")
            yield q, sdk
        finally:
            q.close()


def quota(q):
    used, free, _ = _checked(q.get_history_kl_quota(get_detail=True), "HISTORY_QUOTA")
    sub = _checked(q.query_subscription(is_all_conn=True), "SUB_QUOTA")
    return {"history": (used, free), "subscriptions": (sub["total_used"], sub["remain"])}


def _reserve(capacity, count):
    used, free = capacity
    if min(used, free) < 0 or (free - count) * 10 < 3 * (used + free):
        raise Unverified("MOOMOO_QUOTA_RESERVE")


def observe_rollover(q, sdk, boundary):
    """Observe callback timestamps only. Push prices may use a different adjustment."""
    available = quota(q)
    _reserve(available["subscriptions"], len(PILOT))
    _reserve(available["history"], len(PILOT))  # same-session comparison after the rollover
    codes = ["US." + s for s in PILOT]
    counts = dict.fromkeys(codes, 0)
    first_next = {}
    seen_before = set()
    lock = threading.Lock()
    ready = threading.Event()

    class Handler(sdk.CurKlineHandlerBase):
        def on_recv_rsp(self, rsp):
            ret, df = super().on_recv_rsp(rsp)
            received = datetime.now(ET)
            if ret == 0:
                with lock:
                    for row in df.itertuples():
                        if row.code not in counts or row.k_type != sdk.KLType.K_5M:
                            continue
                        end = _stamp(row.time_key)
                        if end == boundary and received < boundary:
                            seen_before.add(row.code)
                        if end == boundary + STEP and received >= boundary:
                            first_next.setdefault(row.code, (received - boundary).total_seconds())
                        counts[row.code] += 1
                    if len(first_next) == len(codes):
                        ready.set()
            return ret, df

    q.set_handler(Handler())
    _checked(q.subscribe(codes, [sdk.SubType.K_5M], is_first_push=False,
                         subscribe_push=True, session=sdk.Session.RTH), "SUBSCRIBE")
    ready.wait(max(0, (boundary - datetime.now(ET)).total_seconds() + 15))
    with lock:
        return {code: {"updates": counts[code], "before": code in seen_before,
                       "next_bar_seconds": first_next.get(code)} for code in codes}


def _normalize(row, symbol, frame, received_at):
    """OpenD labels US 5m by end time. TD-031 uses start time and whole shares."""
    if row.get("code") != "US." + symbol:
        raise Unverified("MOOMOO_WRONG_SECURITY")
    try:
        stamp = _stamp(row["time_key"])
        session = session_for(stamp.date())
        if frame == "5Min":
            start, end = stamp - STEP, stamp
            if start < session.start or end > session.close or (start - session.start) % STEP:
                raise Unverified("MOOMOO_BAD_RTH_SLOT")
        else:
            if stamp != stamp.replace(hour=0, minute=0, second=0):
                raise Unverified("MOOMOO_BAD_DAILY_STAMP")
            start, end = stamp, session.close
        shares = Fraction(str(row["volume"]))
        if shares < 0:
            raise Unverified("MOOMOO_BAD_SHARE_VOLUME")
        # Keep SDK precision for auditing. Existing Bar accepts only whole shares.
        bar = Bar(*(Fraction(str(row[k])) for k in ("open", "high", "low", "close")), int(shares))
    except Unverified:
        raise
    except (KeyError, ValueError, TypeError, ZeroDivisionError) as exc:
        raise Unverified("MOOMOO_MALFORMED_BAR") from exc
    return dict(t=start, end=end, received_at=received_at, feed="MOOMOO", vw=None,
                o=bar.o, h=bar.h, l=bar.l, c=bar.c, v=bar.v, volume_shares=shares)


def _merge(rows, bar):
    prior = rows.get(bar["t"])
    if prior is not None:
        if any(prior[k] != bar[k] for k in ("o", "h", "l", "c", "volume_shares")):
            raise Unverified("MOOMOO_CONFLICTING_REVISION")
        return
    rows[bar["t"]] = bar


class MoomooDataClient:
    """Data-only adapter for diagnostics. No implicit cache or fallback feed."""

    feed = "moomoo"
    feed_label = "MOOMOO"
    snapshot_store = None

    def __init__(self, q, sdk, *, clock=lambda: datetime.now(ET)):
        self.q = q
        self.sdk = sdk
        self.clock = clock
        self._next_request = 0.0

    def _history(self, symbol, frame, start, end):
        code = "US." + symbol
        kind = self.sdk.KLType.K_DAY if frame == "1Day" else self.sdk.KLType.K_5M
        cursor = None
        seen = set()
        rows = {}
        for _ in range(32):
            delay = self._next_request - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self._next_request = time.monotonic() + 0.8
            result = self.q.request_history_kline(
                code, start=start.date().isoformat(), end=end.date().isoformat(),
                ktype=kind, autype=self.sdk.AuType.NONE, session=self.sdk.Session.RTH,
                extended_time=False, max_count=1000, page_req_key=cursor)
            received = self.clock()
            page = _checked(result, "HISTORY")
            for row in page.to_dict("records"):
                bar = _normalize(row, symbol, frame, received)
                if not start.date() <= bar["t"].date() <= end.date():
                    raise Unverified("MOOMOO_OUTSIDE_REQUEST")
                if start <= bar["t"] and bar["end"] <= end and bar["end"] + LAG <= received:
                    _merge(rows, bar)
            cursor = result[2]
            if cursor is None:
                return [rows[key] for key in sorted(rows)]
            if not isinstance(cursor, (str, bytes)) or not cursor or cursor in seen:
                raise Unverified("MOOMOO_INVALID_CURSOR")
            seen.add(cursor)
        raise Unverified("MOOMOO_PAGE_LIMIT")

    def fetch_bars(self, symbols, *, timeframe, start, end, expected_feed=None):
        if timeframe not in ("1Day", "5Min") or expected_feed not in (None, self.feed_label):
            raise Unverified("MOOMOO_BAD_FRAME_OR_FEED")
        start, end = aware(start).astimezone(ET), aware(end).astimezone(ET)
        if end < start or end > self.clock() or end - start > timedelta(days=300):
            raise Unverified("MOOMOO_BAD_RANGE")
        names = _symbols(symbols)
        if not names:
            return {}
        _reserve(quota(self.q)["history"], len(names))
        return {sym: self._history(sym, timeframe, start, end) for sym in names}

    def fetch_intraday_5min(self, symbols, session, *, as_of):
        """Read the explicitly subscribed raw cache. Fail on a gap in the RTH prefix."""
        names = _symbols(symbols)
        as_of = aware(as_of).astimezone(ET)
        if session != session_for(as_of.date()) or as_of > self.clock():
            raise Unverified("MOOMOO_INVALID_AS_OF")
        cutoff = min(as_of - LAG, session.close)
        count = max(0, (cutoff - session.start) // STEP)
        expected = [session.start + n * STEP for n in range(count)]
        result, tags = {}, {}
        for sym in names:
            if not count:
                result[sym], tags[sym] = [], "NO_COMPLETED_BARS"
                continue
            df = _checked(self.q.get_cur_kline(
                "US." + sym, 80, ktype=self.sdk.KLType.K_5M, autype=self.sdk.AuType.NONE), "CURRENT")
            received = self.clock()
            rows = {}
            for row in df.to_dict("records"):
                stamp = _stamp(row.get("time_key"))
                if stamp.date() < session.start.date() or cutoff < stamp <= session.close:
                    continue
                bar = _normalize(row, sym, "5Min", received)
                _merge(rows, bar)
            if sorted(rows) != expected:
                raise Unverified(f"MOOMOO_INCOMPLETE_PREFIX:{sym}")
            result[sym] = [rows[t] for t in expected]
            tags[sym] = check_delayed_feed_ttl(expected[-1] + STEP, received)
        return result, tags
