"""Run the isolated BO fixture. This module never opens an account or a state DB."""
import argparse
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import json

from .data import Bar, DEMO, ET, STEP, Session, load_sample
from .execution import Book, Costs
from .strategy import regime, signal

VERSION = "bo-fixture-0.1"
SCENARIOS = ("entry", "hold-and-gap", "stop", "missing-mark")


def follow(book, sample, intent, scenario):
    """Explicit mock tape after the TC-30 opening print, never used to select a signal."""
    closes = [b.c for b in sample.history[-9:]]
    for index, (day, opening, closing) in enumerate((
            (sample.session.start, sample.next_price, F(104)),
            (datetime(2026, 12, 29, 9, 30, tzinfo=ET), F(104), F(106)),
            (datetime(2026, 12, 30, 9, 30, tzinfo=ET), F(106), F(108)),
            (datetime(2026, 12, 31, 9, 30, tzinfo=ET), F(108), F(110)),
            (datetime(2027, 1, 4, 9, 30, tzinfo=ET), F(111), F(111)),
            (datetime(2027, 1, 5, 9, 30, tzinfo=ET), F(98), F(98)))):
        session = Session(day)
        start = day if index else intent.slot
        if not index and start != sample.next_at:
            raise ValueError("extension requires the TC-30 entry slot")
        if index:
            book.opening(day, opening)
        # The extension uses flat intraday bars except the prescribed low and final close.
        while start < session.close and book.qty:
            if scenario == "missing-mark" and start + STEP == session.close:
                book.mark(session, None)
                return
            final = closing if start + STEP == session.close else opening
            low = F(99) if scenario == "stop" else min(opening, final)
            book.protect(start, Bar(opening, max(opening, final), low, final, 10000))
            start += STEP
        closes.append(closing)
        book.mark(session, closing, sum(closes[-10:]) / 10)
        if not book.qty or book.locked:
            return


def source_id():
    root = Path(__file__).parent
    digest = sha256()
    for name in sorted(p.name for p in root.glob("*.py")):
        digest.update(name.encode() + b"\0" + (root / name).read_bytes())
    return digest.hexdigest()


def replay(sample, scenario):
    if scenario not in SCENARIOS:
        raise ValueError("unknown scenario")
    intent = signal(sample)
    result = dict(mode="SYNTHETIC_ONLY", evaluation="DIAGNOSTIC_ONLY",
                  version=VERSION, source_sha256=source_id(), input_sha256=sample.digest,
                  scenario=scenario,
                  regime=regime(sample.qqq), runs=[])
    if intent is None:
        result["status"] = "NO_SIGNAL"
        return result
    result["signal"] = vars(intent)
    offset = (intent.slot - sample.session.start) // STEP
    if offset < len(sample.bars):
        ref = sample.bars[offset].o
    elif intent.slot == sample.next_at:
        ref = sample.next_price
    else:
        result["status"] = "SKIP_UNVERIFIABLE"
        return result
    result["status"] = "SIGNAL"
    for bps in (5, 15):
        key = (VERSION, result["source_sha256"], sample.digest, scenario, str(bps))
        run_id = sha256("|".join(key).encode()).hexdigest()
        book = Book(Costs(bps))
        filled = book.enter(intent, intent.slot, ref)
        if filled and scenario != "entry":
            follow(book, sample, intent, scenario)
        result["runs"].append(dict(
            run_id=run_id, bps=bps, locked=book.locked,
            position=book.position() if filled else dict(status="REJECTED"),
            events=book.events, daily=book.daily))
    return result


def render(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, F):
        return format(Decimal(value.numerator) / value.denominator, "f")
    raise TypeError(type(value).__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="entry")
    args = parser.parse_args()
    print(json.dumps(replay(load_sample(DEMO), args.scenario), indent=2, default=render))


if __name__ == "__main__":
    main()
