"""Point-in-time controls for synthetic, explicitly dated BO inputs."""
from dataclasses import dataclass
from datetime import datetime, date
from fractions import Fraction as F

from .data import Bar, LAG, STEP, Session
from .strategy import confirmation, lengths, qualified, rank_pool, regime


class Unverified(ValueError):
    """Missing or contradictory evidence. Never infer a zero or another feed."""


def aware(stamp):
    if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
        raise Unverified("MISSING_TIMEZONE")
    return stamp


@dataclass(frozen=True)
class Schedule:
    prior: tuple[Session, ...]
    today: Session

    def __post_init__(self):
        starts = [s.start for s in (*self.prior, self.today)]
        if len(self.prior) < 159 or starts != sorted(set(starts)):
            raise Unverified("BAD_CALENDAR")

    @property
    def regular(self):
        return tuple(i for i, s in enumerate(self.prior) if not s.half)[-20:]


@dataclass(frozen=True)
class Source:
    snapshot: str
    security: str
    symbol: str
    frame: str
    feed: str = "SYNTHETIC_SIP"
    session: str = "RTH"
    filtering: str = "fixture-v1"
    basis: str = "RAW"
    factors: str = "fixture-actions-v1"


@dataclass(frozen=True)
class Member:
    security: str
    symbol: str
    known: datetime
    listed: date
    exchange: str = "NASDAQ"
    kind: str = "COMMON_STOCK"
    removed: date | None = None


@dataclass(frozen=True)
class Split:
    security: str
    action_id: str
    effective: date
    known: datetime
    ratio: F
    version: str = "fixture-actions-v1"


@dataclass(frozen=True)
class Daily:
    day: date
    bar: Bar
    available: datetime
    # Present on the 20 preselected regular sessions. Never infer missing volume.
    profile: tuple[int, ...] | None = None


@dataclass(frozen=True)
class Revision:
    source: Source
    start: datetime
    seen: datetime
    bar: Bar


@dataclass(frozen=True)
class History:
    member: Member
    daily_source: Source
    profile_source: Source
    frozen: tuple[Daily, ...]
    actions: tuple[Split, ...] = ()


@dataclass(frozen=True)
class Prepared:
    source: Source
    days: tuple[Bar, ...]
    regular: tuple[Bar, ...]
    profiles: tuple[tuple[int, ...], ...]
    adr: F


def share_count(quantity, ratio):
    scaled = quantity * ratio
    if type(quantity) is not int or quantity < 0 or scaled % 1:
        raise Unverified("NON_INTEGER_VOLUME")
    return int(scaled)


def action_chain(history, schedule):
    """Use only the action records known at the synthetic opening boundary."""
    boundary = schedule.today.start
    by_id = {}
    for a in history.actions:
        if aware(a.known) > boundary or a.effective > boundary.date():
            continue
        if (not a.action_id or a.security != history.member.security
                or a.version != history.daily_source.factors
                or type(a.ratio) not in (int, F) or a.ratio <= 0
                or by_id.setdefault(a.action_id, a) != a):
            raise Unverified("CONFLICTING_ACTION")
        if a.known > boundary.replace(year=a.effective.year, month=a.effective.month,
                                      day=a.effective.day):
            raise Unverified("LATE_ACTION")
    return sorted(by_id.values(), key=lambda a: (a.effective, a.action_id))


def prepare(history, schedule, snapshot):
    member = history.member
    start = schedule.today.start
    d = schedule.prior[-1].start.date()
    if (not snapshot or not member.security or not member.symbol
            or aware(member.known) > start or member.listed > d
            or (member.removed is not None and member.removed <= start.date())
            or member.kind != "COMMON_STOCK" or member.exchange not in {"NYSE", "NASDAQ", "AMEX"}):
        raise Unverified("INELIGIBLE_MEMBER")
    daily = Source(snapshot, member.security, member.symbol, "1Day")
    intraday = Source(snapshot, member.security, member.symbol, "5Min")
    if history.daily_source != daily or history.profile_source != intraday:
        raise Unverified("SOURCE_MISMATCH")
    sessions = schedule.prior[-150:]
    if (len(history.frozen) != 150 or member.listed > sessions[0].start.date()
            or len(schedule.regular) != 20 or schedule.regular[0] < len(schedule.prior) - 150):
        raise Unverified("INSUFFICIENT_HISTORY")
    actions = action_chain(history, schedule)
    window = {schedule.prior[i].start.date() for i in schedule.regular}
    days, regular, profiles = [], [], []
    for session, row in zip(sessions, history.frozen):
        if (row.day != session.start.date()
                or not session.close + LAG <= aware(row.available) <= start):
            raise Unverified("HISTORY_GAP_OR_DELAY")
        ratio = F(1)
        for action in actions:
            if row.day < action.effective:
                ratio *= action.ratio
        raw = row.bar
        bar = Bar(raw.o / ratio, raw.h / ratio, raw.l / ratio, raw.c / ratio,
                  share_count(raw.v, ratio))
        days.append(bar)
        if row.day in window:
            if row.profile is None or len(row.profile) != 78:
                raise Unverified("MISSING_PROFILE")
            profile = tuple(share_count(x, ratio) for x in row.profile)
            if sum(profile) != bar.v:
                raise Unverified("VOLUME_MISMATCH")
            regular.append(bar)
            profiles.append(profile)
    adr = qualified(days, regular=regular, qualification_price=history.frozen[-1].bar.c)
    if adr is None:
        raise Unverified("QUALIFICATION")
    return Prepared(intraday, tuple(days), tuple(regular), tuple(profiles), adr)


def visible_bars(source, session, revisions, decision):
    """Resolve each bucket as-of one decision. Never borrow a future correction."""
    end = aware(decision) - LAG
    if not session.start < end <= session.close or (end - session.start) % STEP:
        raise Unverified("BAD_DECISION_SLOT")
    versions = {}
    for row in revisions:
        if aware(row.seen) > decision:
            continue
        if row.source != source:
            raise Unverified("SOURCE_MISMATCH")
        if (aware(row.start) < session.start or (row.start - session.start) % STEP
                or row.seen < row.start + STEP + LAG):
            raise Unverified("IMPOSSIBLE_TIME")
        bucket = versions.setdefault(row.start, {})
        if bucket.setdefault(row.seen, row.bar) != row.bar:
            raise Unverified("REVISION_CONFLICT")
    result = []
    for i in range((end - session.start) // STEP):
        bucket = versions.get(session.start + i * STEP)
        if not bucket:
            raise Unverified("MISSING_BAR")
        result.append(bucket[max(bucket)])
    return tuple(result)


@dataclass(frozen=True)
class Benchmark:
    source: Source
    rows: tuple[Daily, ...]

    def check(self, schedule, snapshot):
        if self.source != Source(snapshot, "QQQ", "QQQ", "1Day"):
            raise Unverified("BENCHMARK_SOURCE")
        if len(self.rows) != len(schedule.prior):
            raise Unverified("BENCHMARK_HISTORY")
        for day, row in zip(schedule.prior, self.rows):
            if (day.start.date() != row.day
                    or not day.close + LAG <= aware(row.available) <= schedule.today.start):
                raise Unverified("BENCHMARK_HISTORY")
        return regime(tuple(row.bar.c for row in self.rows))


def select(histories, schedule, snapshot, benchmark, tapes, decision):
    """Freeze the denominator before looking at any intraday bar."""
    market = benchmark.check(schedule, snapshot)
    pool, excluded = {}, {}
    seen = set()
    late = set()
    for history in histories:
        key = history.member.security
        if not key or key in seen:
            raise Unverified("AMBIGUOUS_SECURITY")
        seen.add(key)
        try:
            pool[key] = prepare(history, schedule, snapshot)
            if any(schedule.today.start < a.known <= decision
                   and a.effective <= schedule.today.start.date() for a in history.actions):
                late.add(key)
        except Unverified as err:
            excluded[key] = str(err)
    ranks = rank_pool({k: p.days for k, p in pool.items()})
    signals = {}
    for key in sorted(ranks):
        if key in late:
            excluded[key] = "LATE_ACTION"
            continue
        prepared = pool[key]
        valid = lengths(prepared.days, prepared.adr, regular=prepared.regular)
        if not valid:
            continue
        try:
            bars = visible_bars(prepared.source, schedule.today, tapes.get(key, ()), decision)
        except Unverified as err:
            excluded[key] = str(err)
            continue
        intent = confirmation(schedule.today, prepared.days, prepared.profiles,
                              bars, prepared.adr, valid)
        if intent:
            signals[key] = intent
    return dict(regime=market, population=len(pool), ranks=ranks,
                excluded=excluded, signals=signals,
                sources={k: pool[k].source for k in signals})
