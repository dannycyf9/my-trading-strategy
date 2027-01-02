"""Previous-session EP membership only. All quote/volume evidence comes from SIP."""
import re
from datetime import datetime, time, timedelta

from .calendar import is_trading_day, session_for, trading_days_between
from .data import ET
from .live_monitor import _digest
from .moomoo_market import OpenDMarket, ticker
from .snapshot import Unverified

VERSION = "ep-liquid-v1"


def window(now):
    """Allow a prospective first freeze on a weekend, never backdate a scan."""
    today = now.astimezone(ET).date()
    target = today
    if is_trading_day(today) and now >= session_for(today).close + timedelta(minutes=20):
        target += timedelta(days=1)
    while not is_trading_day(target):
        target += timedelta(days=1)
    prior = trading_days_between(target-timedelta(days=14), target-timedelta(days=1))[-1]
    if not prior.close + timedelta(minutes=20) <= now < datetime.combine(target, time(4), ET):
        raise Unverified("OUTSIDE_EP_FREEZE_WINDOW")
    return prior.start.date(), target


def path(day):
    return f"{OpenDMarket.feed}/ep-universe-{day}.json"


def _complete(stats, members):
    indices = stats.get("excluded_indices", [])
    return (stats["complete"] is True and isinstance(members, dict) and bool(members)
            and indices == sorted(set(indices) & {"QQQ", "SPY"})
            and stats["eligible"] == len(members) + len(indices))


def freeze(store, members, stats, started, ready):
    prior, day = window(started)
    if ready < started or window(ready) != (prior, day):
        raise Unverified("EP_FREEZE_CROSSED_WINDOW")
    if (store.root / path(day)).exists():
        raise Unverified("EP_ALREADY_FROZEN")
    if not _complete(stats, members):
        raise Unverified("INCOMPLETE_EP_UNIVERSE")
    doc = dict(version=VERSION, feed=OpenDMarket.feed, prior=str(prior), target=str(day),
               started_at=started.isoformat(), ready_at=ready.isoformat(), screen=stats, members=members)
    store.write_json(path(day), dict(doc, digest=_digest(doc)))
    return dict(path=path(day), count=len(members), target=str(day))


def load(store, day, now):
    try:
        doc = store.read_json(path(day))
        digest = doc.pop("digest")
        members = doc["members"]
        started, ready = (datetime.fromisoformat(doc[k]) for k in ("started_at", "ready_at"))
        if not started.tzinfo or not ready.tzinfo:
            raise ValueError
        prior, target = window(started)
        stats = doc["screen"]
        if (digest != _digest(doc) or doc["version"] != VERSION or doc["feed"] != OpenDMarket.feed
                or target != day or doc["target"] != str(day) or doc["prior"] != str(prior)
                or window(ready) != (prior, target) or not started <= ready <= now
                or not _complete(stats, members)):
            raise ValueError
        for sym, row in members.items():
            if (ticker(sym) in {"QQQ", "SPY"} or not isinstance(row["industry"], str)
                    or not isinstance(row["names"], list) or not all(isinstance(n, str) for n in row["names"])):
                raise ValueError
    except FileNotFoundError:
        return {}, {"status": "MISSING"}
    except (OSError, KeyError, ValueError, TypeError, AttributeError, Unverified):
        return {}, {"status": "INVALID"}
    # OpenD can classify preferred shares as STOCK. Preserve ordinary share classes (BRK.B).
    common = {s: row for s, row in members.items() if ".PR" not in s
              and not re.search(r"\b(PFD|PREF|PREFERRED|PRF)\b", " ".join(row["names"]), re.I)}
    return common, dict(status="READY", prior=str(prior), ready_at=ready.isoformat(), digest=digest,
                        excluded_preferred=len(members)-len(common))
