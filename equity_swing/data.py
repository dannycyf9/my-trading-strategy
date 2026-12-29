"""Validated synthetic fixtures. Session ordinals here are not an exchange calendar."""
from dataclasses import dataclass
from datetime import datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
STEP = timedelta(minutes=5)
LAG = timedelta(seconds=5)
DEMO = Path(__file__).with_name("fixtures") / "tc30.json"


def price(x):
    if type(x) not in (int, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", str(x)):
        raise ValueError("price must be a positive decimal string or integer")
    result = F(x)
    if result <= 0:
        raise ValueError("nonpositive price")
    return result


@dataclass(frozen=True)
class Bar:
    o: F
    h: F
    l: F
    c: F
    v: int

    def __post_init__(self):
        if type(self.v) is not int or self.v < 0:
            raise ValueError("invalid or missing share volume")
        if not all(type(x) in (F, int) for x in (self.o, self.h, self.l, self.c)):
            raise ValueError("use exact prices")
        if not 0 < self.l <= min(self.o, self.c) <= max(self.o, self.c) <= self.h:
            raise ValueError("inconsistent OHLC")

    @classmethod
    def parse(cls, row):
        if not isinstance(row, list) or len(row) != 5:
            raise ValueError("expected OHLCV")
        return cls(*map(price, row[:4]), row[4])


@dataclass(frozen=True)
class Session:
    start: datetime
    half: bool = False

    def __post_init__(self):
        if (self.start.tzinfo != ET or self.start.weekday() >= 5
                or self.start.time().isoformat() != "09:30:00"):
            raise ValueError("expected a synthetic weekday session starting at 09:30 ET")

    @property
    def close(self):
        return self.start.replace(hour=13 if self.half else 16, minute=0)

    def slot_after(self, end, decision):
        if (end <= self.start or end > self.close or (end - self.start) % STEP
                or decision < end + LAG):
            raise ValueError("invalid or unavailable signal bar")
        slot = self.start + ((decision - self.start) // STEP + 1) * STEP
        return slot if slot <= min(end + STEP, self.close - 6 * STEP) else None


@dataclass(frozen=True)
class Sample:
    history: tuple[Bar, ...]
    qqq: tuple[F, ...]
    volume_profiles: tuple[tuple[int, ...], ...]
    session: Session
    bars: tuple[Bar, ...]
    next_at: datetime
    next_price: F
    digest: str


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def load_sample(path=DEMO):
    doc = json.loads(Path(path).read_text(), object_pairs_hook=_unique)
    if (doc["kind"] != "SYNTHETIC_ONLY" or doc["test"] != "TC-30"
            or doc["session_order"] != "oldest_first_regular_sessions"
            or doc["initial_cash"] != 25000 or doc["fees"] != 0):
        raise ValueError("only the synthetic TC-30 schema is supported")
    # Expected outcomes are test oracles, never strategy inputs.
    doc.pop("expected", None)
    digest = sha256(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    history = tuple(map(Bar.parse, doc["stock_daily_ohlcv"]))
    qqq = tuple(map(price, doc["qqq_closes"]))
    first = doc["historical_first_two_5min_volumes"]["first_two"]
    if len(first) != 2 or any(type(v) is not int or v < 0 for v in first):
        raise ValueError("invalid volume history")
    profiles = []
    for day in history[-20:]:
        base, extra = divmod(day.v - sum(first), 76)
        if base < 0:
            raise ValueError("volume exceeds daily total")
        profiles.append(tuple(first) + (base + 1,) * extra + (base,) * (76 - extra))
    session = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
    bars = tuple(map(Bar.parse, doc["target_5min_ohlcv"]))
    times = [(session.start + i * STEP).strftime("%H:%M") for i in range(len(bars))]
    if not 2 <= len(bars) < 78 or times != doc["target_slot_times_et"]:
        raise ValueError("missing or misaligned five-minute bar")
    next_at = session.start + len(bars) * STEP
    last = doc["next_open_only"]
    if next_at.strftime("%H:%M") != last["time_et"]:
        raise ValueError("cannot skip missing execution slot")
    return Sample(history, qqq, tuple(profiles), session, bars, next_at,
                  price(last["price"]), digest)
