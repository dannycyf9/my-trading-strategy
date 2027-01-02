"""Premarket-only attribution. News never changes price, eligibility or order."""
from collections import defaultdict
from datetime import datetime, timezone
import re

from .eod_watchlist import extract_risk_tag
from .snapshot import Unverified

NOISE = re.compile(
    r"除[权息]|(?:内部人|高管|董事).*(?:减持|卖出|抛售)|行情播报|股价异动|美股异动|涨跌榜|盘前涨幅榜|"
    r"\b(?:ex[- ]dividend|insider (?:sales?|selling|sells)|(?:director|officer|ceo|cfo)\b.{0,40}\bsells|"
    r"stock market movers|premarket movers|top (?:gainers|losers)|stocks to watch)\b", re.I)
PRICE = re.compile(
    r"涨|跌|拉升|跳水|[+\-]\d+(?:\.\d+)?%|\b(?:trading (?:higher|lower)|shares? (?:rise|fall|jump|drop|surge|slide)s?"
    r"|(?:up|down|gains?|rises?|falls?|jumps?|surges?|drops?|slides?) (?:over )?\d+(?:\.\d+)?%|hits? .*high)", re.I)
CAUSE = re.compile(r"财报|订单|获批|关税|收购|宣布|由于|因|"
                   r"\b(?:after|following|amid|earnings|guidance|approval|tariffs?|deal|acquisition)\b", re.I)
ALIASES = {"Copper": ("铜",), "Gold": ("黄金",), "Silver": ("白银",),
           "Semiconductors": ("半导体", "semiconductor"), "Biotechnology": ("生物科技", "biotech"),
           "Uranium": ("铀",), "Steel": ("钢铁",), "Aluminum": ("铝",)}


def _phrase(text, name):
    return re.search(r"(?<![A-Za-z0-9])" + re.escape(name) + r"(?![A-Za-z0-9])", text, re.I)


def mentions(title, sym, names):
    token = re.escape(sym)
    if re.search(rf"(?:[$＄]{token}(?![A-Za-z0-9]|\.[A-Z])|[（(]{token}[）)]|(?<![A-Za-z0-9]){token}\.US(?![A-Za-z0-9]))", title):
        return True
    for name in names:
        name = name.strip()
        if len(name) > 2 or re.search("[一-鿿]", name):
            if name.upper() != sym and _phrase(title, name):
                return True
    # Short tickers collide with corporate suffixes. HBM is also a memory technology.
    return (len(sym) >= 3 and sym != "HBM"
            and bool(re.search(rf"(?<![A-Za-z0-9]){token}(?![A-Za-z0-9])", title)))


def sector_match(title, industry):
    return any(_phrase(title, term) for term in (industry, *ALIASES.get(industry, ())))


def articles(rows, start, end):
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("headline"), str):
            continue
        title = " ".join(row["headline"].split())
        tags = row.get("symbols", [])
        if not title or not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
            continue
        try:
            created = datetime.fromisoformat(row["created_at"].replace("Z", "+00:00"))
            updated = datetime.fromisoformat(row.get("updated_at", row["created_at"]).replace("Z", "+00:00"))
            if not start <= created <= updated <= end:
                continue
        except (AttributeError, KeyError, TypeError, ValueError):
            continue
        if NOISE.search(title) or (PRICE.search(title) and not CAUSE.search(title)):
            continue
        yield dict(title=title, created_at=created.isoformat(), updated_at=updated.isoformat(),
                   symbols=sorted({s.upper() for s in tags}))


def _attach(item, article, status, fetched_at):
    item.update(has_headline=True, news_status=status, headline=article["title"][:120],
                news_evidence=dict(article, fetched_at=fetched_at))


def enrich(client, candidates, rejected, near, members, start, end):
    counts = dict(companies=0, sectors=0, errors=0, direct=0, contextual=0, truncated=0)

    def lookup(syms):
        try:
            rows, more = client.fetch_ep_news(syms, start=start, end=end)
        except Unverified:
            counts["errors"] += 1
            return None
        counts["truncated"] += int(more)
        return rows, more, datetime.now(timezone.utc).isoformat()

    for item in (candidates + rejected[:3] + near[:3])[:8]:
        sym = item["symbol"]
        counts["companies"] += 1
        result = lookup([sym])
        if result is None:
            item.update(news_status="ERROR")
            continue
        rows, more, fetched = result
        names = members.get(sym, {}).get("names", ())
        hits = [a for a in articles(rows, start, end)
                if (not a["symbols"] or sym in a["symbols"]) and mentions(a["title"], sym, names)]
        item.update(news_truncated=more, news_status="FILTERED" if rows else "EMPTY", has_headline=False)
        if hits:
            _attach(item, hits[0], "DIRECT", fetched)
            item["risk_tag"] = extract_risk_tag([a["title"] for a in hits])
            counts["direct"] += 1

    groups = defaultdict(list)
    for item in candidates + rejected:
        industry = item["industry"].strip()
        if industry and industry.upper() not in {"UNKNOWN", "OTHER", "N/A", "-", "NONE", "NAN", "未知", "其他"}:
            groups[industry].append(item)
    for industry, group in groups.items():
        peers = sorted({r["symbol"] for r in group})
        missing = [r for r in group if r.get("news_status") in ("EMPTY", "FILTERED")]
        if len(peers) < 3 or not missing or counts["sectors"] >= 4:
            continue
        counts["sectors"] += 1
        result = lookup(peers)
        for item in missing:
            item.update(sector_peers=peers, sector_status="ERROR" if result is None else "NO_MATCH")
        if result is None:
            continue
        rows, more, fetched = result
        for article in articles(rows, start, end):
            tagged = sorted(set(peers).intersection(article["symbols"]))
            if tagged and sector_match(article["title"], industry):
                for item in missing:
                    item.update(sector_status="MATCH", sector_tagged=tagged, sector_truncated=more,
                                company_status=item["news_status"])
                    _attach(item, article, "SECTOR", fetched)
                    counts["contextual"] += 1
                break
    return counts
