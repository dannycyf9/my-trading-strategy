"""Read-only Moomoo market discovery. Separate from the five-symbol ledger pilot."""
from __future__ import annotations

from datetime import datetime
from fractions import Fraction as F
import json
import math
import re
import time
from urllib import error, request

from .data import ET
from .moomoo_client import _checked, _reserve, quota
from .snapshot import Unverified

WINDOWS = (21, 63, 126)
PAGE = 200
BATCH = 400


def ticker(code):
    if not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,14}", code):
        raise Unverified("INVALID_US_SYMBOL")
    return code


def _number(x):
    if x is None or isinstance(x, bool):
        raise Unverified("INVALID_SCREEN_VALUE")
    value = float(x)
    if not math.isfinite(value):
        raise Unverified("INVALID_SCREEN_VALUE")
    return value


def screen(client, *, diagnostic=False, tracked=(), ep_members=None):
    """Top 6% independently in each horizon. Never pad the list to a target size."""
    rows, totals, cursors = {}, [], set()
    cursor, duplicates, excluded = None, 0, 0
    for page in range(1, 51):
        batch, total, following = client.page(cursor)
        if not batch or total <= 0:
            raise Unverified("EMPTY_SCREEN_PAGE")
        totals.append(total)
        for sym, price, turnover, moves, industry in batch:
            if not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,14}", sym):
                excluded += 1
                continue
            if sym in rows:
                duplicates += 1
                continue
            if _number(price) < 3 or _number(turnover) < 200_000_000:
                raise Unverified("SCREEN_UNIT_OR_FILTER_MISMATCH")
            rows[sym] = dict(moves=[None if x is None else _number(x) for x in moves],
                             industry=industry, ranks={})
        if following is None:
            break
        if following in cursors or following in ("", 0):
            raise Unverified("SCREEN_CURSOR_CYCLE")
        cursors.add(following)
        cursor = following
    else:
        raise Unverified("SCREEN_TRUNCATED")
    complete = not duplicates and not excluded and min(totals) == max(totals) == len(rows)
    if not diagnostic and not complete:
        raise Unverified("INCOMPLETE_SCREEN")
    listed = client.listed(set(rows) | set(tracked))
    if set(tracked) - listed:
        raise Unverified("UNSUPPORTED_TRACKED_SECURITY")
    allowed = set(rows) & listed
    filtered = len(rows) - len(allowed)
    rows = {s: r for s, r in rows.items() if s in allowed}
    ranked = {}
    for i, n in enumerate(WINDOWS):
        eligible = [s for s, r in rows.items() if r["moves"][i] is not None]
        ranked[str(n)] = len(eligible)
        eligible.sort(key=lambda s: (-rows[s]["moves"][i], s))
        for rank, sym in enumerate(eligible[:math.ceil(len(eligible) * .06)], 1):
            rows[sym]["ranks"][str(n)] = rank
    leaders = {k: v for k, v in rows.items() if v["ranks"] and k not in {"QQQ", "SPY"}}
    if not leaders or not all(ranked.values()):
        raise Unverified("MISSING_SCREEN_RANKS")
    stats = dict(pages=page, scanned=len(rows)+filtered, filtered=filtered, eligible=len(rows), reported=[min(totals), max(totals)], complete=complete,
                 duplicates=duplicates, excluded=excluded, ranked=ranked, leaders=len(leaders))
    if ep_members is not None and complete and not diagnostic:
        # EP needs the liquid population BEFORE any leader ranking cut.
        stats["excluded_indices"] = sorted(rows.keys() & {"QQQ", "SPY"})
        names = getattr(client, "names", {})
        for sym, row in rows.items():
            if sym not in {"QQQ", "SPY"}:
                ep_members[sym] = dict(industry=row["industry"] or "",
                                       names=sorted(names.get(sym, ())) if isinstance(names, dict) else [])
    return leaders, stats


def snapshots(client, symbols):
    names = sorted({ticker(s) for s in symbols})
    out = {}
    for i in range(0, len(names), BATCH):
        if i:
            time.sleep(.8)
        chunk = names[i:i+BATCH]
        for row in client.snapshots(chunk):
            code = row["code"]
            if code[:3] != "US." or code[3:] not in chunk or code[3:] in out:
                raise Unverified("SNAPSHOT_SYMBOL_CONFLICT")
            out[code[3:]] = row
    return out


def fresh(rows, session, now):
    """Require a same-session regular trade, complete OHLCV, and at most 300s lag."""
    valid = {}
    for sym, row in rows.items():
        try:
            stamp = datetime.strptime(row["update_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=ET)
            price, prev, low, high, vol = (F(str(row[k])) for k in
                ("last_price", "prev_close_price", "low_price", "high_price", "volume"))
            if (row["suspension"] is not False or not session.start <= stamp <= min(session.close, now)
                    or (now - stamp).total_seconds() > 300 or not 0 < low <= price <= high
                    or prev <= 0 or vol <= 0):
                continue
        except (KeyError, ValueError, TypeError, ZeroDivisionError):
            continue
        valid[sym] = dict(time=stamp, price=price, prev=prev, low=low, volume=vol)
    return valid


class OpenDMarket:
    feed = "MOOMOO_OPEND"

    def __init__(self, q, sdk):
        self.q, self.sdk = q, sdk
        self.names = {}

    def listed(self, symbols):
        frame = _checked(self.q.get_stock_basicinfo(self.sdk.Market.US, self.sdk.SecurityType.STOCK), "BASIC")
        listed = set()
        for r in frame.itertuples():
            if (r.code.startswith("US.") and r.code[3:] in symbols and r.stock_type == "STOCK"
                    and r.delisting is False and r.exchange_type in ("US_NASDAQ", "US_NYSE", "US_AMEX")):
                listed.add(r.code[3:])
                if isinstance(getattr(r, "name", None), str) and r.name.strip():
                    self.names.setdefault(r.code[3:], set()).add(r.name.strip())
        return listed

    def page(self, offset):
        if offset:
            time.sleep(3.2)
        req = self.sdk.StockScreenRequest()
        req.page_from = offset or 0
        req.page_count = PAGE
        req.add_simple_field(field=1, values=[2])
        req.add_simple_property(name=2201, lower=3.)
        req.add_cumulative_property(name=3105, days=20, lower=200_000_000.)
        req.add_retrieve_basic(name=1101)
        req.add_retrieve_basic(name=1102)
        req.add_retrieve_basic(name=1103)
        req.add_retrieve_simple(name=2201)
        req.add_retrieve_cumulative(name=3105, days=20)
        for n in WINDOWS:
            req.add_retrieve_cumulative(name=3102, days=n)
        req.set_sort(direction=2, property_type="simple", property_params={"name": 2301})
        last, total, rows = _checked(self.q.get_stock_screen(req), "SCREEN")
        batch = []
        for row in rows:
            props = {(v["property"]["name"], v["property"].get("days")):
                     v.get("sval", v.get("dval", v.get("ival"))) for v in row["results"]}
            name = props.get((1102, None))
            if isinstance(name, str) and name.strip():
                self.names.setdefault(props[1101, None], set()).add(name.strip())
            batch.append((props[1101, None], props[2201, None], props[3105, 20],
                          [props.get((3102, n)) for n in WINDOWS], props.get((1103, None))))
        return batch, total, None if last else (offset or 0) + len(rows)

    def snapshots(self, symbols):
        table = _checked(self.q.get_market_snapshot(["US." + s for s in symbols]), "SNAPSHOT")
        return table.to_dict("records")

    def daily(self, symbols):
        """Dedicated quote connection only. Release our K_DAY batches before proceeding."""
        pending = list(symbols)
        while pending:
            used, free = quota(self.q)["subscriptions"]
            size = min(60, len(pending), free - math.ceil((used + free) * .3))
            if size <= 0:
                raise Unverified("MOOMOO_QUOTA_RESERVE")
            _reserve((used, free), size)
            codes = ["US." + ticker(s) for s in pending[:size]]
            types = [self.sdk.SubType.K_DAY]
            _checked(self.q.subscribe(codes, types, is_first_push=False, subscribe_push=False), "DAILY_SUB")
            release = time.monotonic() + 61
            for code in codes:
                frame = _checked(self.q.get_cur_kline(code, 210, ktype=self.sdk.KLType.K_DAY,
                                                       autype=self.sdk.AuType.NONE), "DAILY")
                yield code[3:], frame.to_dict("records")
                time.sleep(0.45)
            time.sleep(max(0., release - time.monotonic()))
            _checked(self.q.unsubscribe(codes, types), "DAILY_RELEASE")
            pending = pending[size:]


class _NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class WebMarket:
    """Optional Web API using a local quote:read OAuth token, never a trading endpoint."""
    feed = "MOOMOO_WEB"

    def __init__(self):
        from secrets_loader import get_secret
        self._token = get_secret("MOOMOO_ACCESS_TOKEN")
        if not self._token:
            raise Unverified("MOOMOO_WEB_TOKEN_MISSING")
        self._next = 0.

    def _fetch(self, path, body=None):
        if not ((body is not None and path in {"stock-screen", "stock-quote"}) or
                (body is None and re.fullmatch(r"US\.[A-Z][A-Z0-9.-]{0,14}/cur-kline", path))):
            raise Unverified("MOOMOO_READ_ONLY")
        url = "https://webapi.moomoo.com/api/v1.0/quote/" + path
        if body is None:
            url += "?num=210&ktype=2&autype=0"
        req = request.Request(url, data=json.dumps(body).encode() if body is not None else None,
                              headers={"Authorization": "Bearer " + self._token, "Content-Type": "application/json"})
        time.sleep(max(0., self._next - time.monotonic()))
        self._next = time.monotonic() + 3.2
        try:
            with request.build_opener(_NoRedirect()).open(req, timeout=12) as response:
                payload = json.load(response)
        except error.HTTPError as exc:
            raise Unverified(f"MOOMOO_HTTP_{exc.code}") from None
        except (OSError, ValueError):
            raise Unverified("MOOMOO_WEB_TRANSPORT") from None
        code = payload.get("ret_code", payload.get("code"))
        if type(code) is not int or code != 0:
            raise Unverified("MOOMOO_WEB_LIMIT" if code in (-11, -12) else "MOOMOO_WEB_DENIED")
        return payload

    def listed(self, symbols):
        # Web screener coverage is separate, never infer OpenD exchange membership.
        return symbols

    def page(self, cursor):
        body = dict(limit=PAGE, screen_queries=[
            {"simple_field_query": {"simple_field": 1, "screen_value_list": [2]}},
            {"simple_property_query": {"property": {"name": 2201}, "lower": {"value": 3000, "includes": True}}},
            {"cumulative_property_query": {"property": {"name": 3105, "days": 20},
                                           "lower": {"value": 200_000_000_000, "includes": True}}}],
            retrieve_queries=[{"simple_property": {"name": 2201}},
                              {"cumulative_property": {"name": 3105, "days": 20}},
                              *[{"cumulative_property": {"name": 3102, "days": n}} for n in WINDOWS]],
            sort={"direction": 2, "simple_property": {"name": 2301}})
        if cursor is not None:
            body["next_key"] = cursor
        result = self._fetch("stock-screen", body)
        page = result["pagination"]
        batch = []
        for item in result["data"]["items"]:
            if not item["code"].startswith("US."):
                raise Unverified("NON_US_SCREEN")
            props = {}
            for value in item["results"]:
                entry = value.get("simple_property_result") or value["cumulative_property_result"]
                prop = entry["property"]
                if "ival" in entry["res"]:
                    props[prop["name"], prop.get("days")] = _number(entry["value"])
            batch.append((item["code"][3:], props[2201, None]/1000, props[3105, 20]/1000,
                          [props[3102, n]/100000 if (3102, n) in props else None for n in WINDOWS], None))
        if type(page["has_more"]) is not bool or (page["has_more"] and not page.get("next_key")):
            raise Unverified("SCREEN_CURSOR_MISSING")
        return batch, page["total"], page["next_key"] if page["has_more"] else None

    def snapshots(self, symbols):
        payload = self._fetch("stock-quote", {"code_list": ["US." + s for s in symbols]})
        for row in payload["data"]["quote_list"]:
            stamp = datetime.fromtimestamp(row["data_time"]/1000, ET)
            yield dict(row, update_time=stamp.strftime("%Y-%m-%d %H:%M:%S"))

    def daily(self, symbols):
        for sym in symbols:
            data = self._fetch("US." + ticker(sym) + "/cur-kline")["data"]
            rows = []
            for row in data["kline_list"]:
                stamp = datetime.strptime(str(row["date"]), "%Y%m%d")
                rows.append(dict(code=row["code"], time_key=str(stamp), volume=row["volume"],
                                 **{k: row[k+"_price"] for k in ("open", "high", "low", "close")}))
            yield sym, rows
