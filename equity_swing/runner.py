"""Full multi-setup offline TD-031 runner (BREAKOUT + EP + isolated PARABOLIC_SHORT).

Outputs SYNTHETIC_ONLY / DIAGNOSTIC_ONLY JSON summary with V2.1 §2.2 funnel counters.
Zero Nightwatch quota, zero Alpaca calls, zero broker order paths, zero secret reads.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
from fractions import Fraction as F
import json

from .data import ET, LAG, STEP, Bar, Session, load_sample
from .engine import Portfolio
from .eval_gate import evaluate_equity_run
from .execution import Costs
from .fees import SCENARIO_US_EQUITY_REG_2026
from .portfolio import Print
from .short_obs import (
    VWAPBar,
    parabolic_short_confirmation,
    short_tail_stress_report,
)
from .short_journal import ShortReplay
from .snapshot import Revision, Source
from .strategy import confirmation, ep_confirmation, lengths, merge_long_signals, qualified, rank_pool


@dataclass
class FunnelCounters:
    """V2.1 §2.2 causal funnel counters."""

    observed: int = 0
    classified: int = 0
    history_complete: int = 0
    liquidity_eligible: int = 0
    vol_gate_computable: int = 0
    executable: int = 0
    closed: int = 0


def _make_source(sec: str, sym: str) -> Source:
    return Source(
        snapshot="runner-snap-v1",
        security=sec,
        symbol=sym,
        frame="5Min",
        feed="SYNTHETIC_SIP",
    )


def _short_history(count: int = 155) -> tuple[Bar, ...]:
    """Synthetic parabolic daily history passing parabolic_prescreen even at ADR=10%."""
    rows = [Bar(F(40), F(41), F(39), F(40), 1_000_000) for _ in range(count - 11)]
    closes = [F(40), F(41), F(42), F(43), F(44), F(45), F(46), F(48), F(54), F(62), F(72)]
    for c in closes:
        rows.append(Bar(c - F(1), c + F(2), c - F(2), c, 2_000_000))
    return tuple(rows)


def demo() -> dict:
    funnel = FunnelCounters()
    s1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
    t0950 = s1.start.replace(hour=9, minute=50)
    d0950 = t0950 + LAG
    t0955 = s1.start.replace(hour=9, minute=55)

    # 1. Long BREAKOUT signal + EP signal (with same-symbol collision resolved by merge_long_signals).
    src_bo = _make_source("SEC_BO", "BO1")
    src_ep = _make_source("SEC_EP", "EP1")
    sample = load_sample()
    bo_days, ep_days = list(sample.history), list(sample.history)
    # Different names win 126-, 63- and 21-day momentum in this fixture.
    bo_days[-127] = Bar(40, 41, 39, 40, 1_000_000)
    ep_days[-64] = Bar(80, 81, 79, 80, 1_000_000)
    short_days = list(_short_history())
    short_days[-64] = Bar(65, 66, 64, 65, 1_000_000)
    histories = {"SEC_BO": bo_days, "SEC_EP": ep_days, "SEC_SH": short_days}
    funnel.observed = len(histories)
    members = {s: days for s, days in histories.items() if days and len(days) >= 150}
    funnel.classified = len(histories)  # explicitly classified synthetic common stocks
    funnel.history_complete = len(members)
    pool = {s: days for s, days in members.items() if qualified(days) is not None}
    funnel.liquidity_eligible = len(pool)
    ranks = rank_pool(pool)
    ep_regular = ep_days[-20:]
    ep_bars = [
        VWAPBar(F(112), F(114), F(110), F(113), 300_000, F(112)),
        VWAPBar(F(113), F(113), F(111), F(112), 250_000, F(112)),
        VWAPBar(F(112), F(114), F(111), F(113), 250_000, F(113)),  # 3-bar vol = 800k / 1M = 0.80 >= 0.75
        VWAPBar(F(113), F(116), F(113), F(115), 200_000, F(114)),  # crosses ORH=114
    ]
    ep_intent = ep_confirmation(
        s1, ep_days, ep_regular, ep_bars, qualified(ep_days), "RISK_ON",
        normal_open_verified=True,
        news_headlines=("SYNTHETIC_EARNINGS_BEAT",),
    )
    assert ep_intent is not None
    bo_visible = (*sample.bars[:1], *(Bar(101, 102, 100, 101, 15000) for _ in range(2)),
                  Bar(101, 104, 100, 103, 15000))
    bo_map = {}
    for key, bars in (("SEC_BO", bo_visible), ("SEC_EP", ep_bars)):
        if key in ranks:
            days = pool[key]
            adr = qualified(days)
            intent = confirmation(s1, days, sample.volume_profiles, bars, adr, lengths(days, adr))
            if intent is not None:
                bo_map[key] = intent
    assert set(bo_map) == {"SEC_BO", "SEC_EP"}
    funnel.vol_gate_computable = sum(s in pool for s in bo_map)
    ep_map = {"SEC_EP": ep_intent}
    merged = merge_long_signals(bo_map, ep_map)

    def _run_long(bps: int) -> tuple[Portfolio, list[dict]]:
        port = Portfolio(
            run_id=f"runner-demo-v1-{bps}bps",
            costs=Costs(bps=bps, fee_per_share=F(0)),
            fee_schedule=SCENARIO_US_EQUITY_REG_2026,
        )
        port.start_session(s1)
        selection = {
            "regime": "RISK_ON",
            "signals": merged,
            "sources": {"SEC_BO": src_bo, "SEC_EP": src_ep},
            "ranks": ranks,
            "population": len(pool),
        }
        port.reserve_slot(selection, d0950)
        outcomes = port.execute_slot(
            s1,
            t0955,
            {
                "SEC_BO": Print(src_bo, t0955, F(103)),
                "SEC_EP": Print(src_ep, t0955, F(115)),
            },
        )
        slot = t0955
        while slot < s1.close:
            visible = slot + STEP + LAG
            ep_open = 115 if slot == t0955 else 116
            port.settle_bar(s1, slot, {
                "SEC_BO": (Revision(src_bo, slot, visible, Bar(103, 104, 102, 103, 100_000)),),
                "SEC_EP": (Revision(src_ep, slot, visible, Bar(ep_open, 117, 114, 116, 120_000)),),
            }, visible)
            slot += STEP
        port.mark_close(s1, {"SEC_BO": F(103), "SEC_EP": F(116)},
                        {"SEC_BO": F(101)}, sma20_by_sec={"SEC_EP": F(100)})
        return port, outcomes

    long_port, exec_out = _run_long(5)
    long_stress, _ = _run_long(15)
    funnel.executable += sum(1 for r in exec_out if r.get("status") == "FILLED")

    long_gate = evaluate_equity_run(
        long_port,
        long_stress,
        evidence_level="SYNTHETIC_ONLY",
        protocol_approved=False,
    )

    # 2. Physically isolated PARABOLIC_SHORT observation book.
    short_bars = [
        VWAPBar(F(72), F(74), F(71), F(72), 500_000, F(72)),
        VWAPBar(F(72), F(72), F(69), F(70), 600_000, F(70)),  # breaks ORL=71
    ]
    short_intent = parabolic_short_confirmation(
        s1, short_days, short_bars, qualified(short_days), "RISK_ON", "SEC_SH",
    )
    assert short_intent is not None
    funnel.vol_gate_computable += int("SEC_SH" in pool and all(b.vw and b.v for b in short_bars))
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "short_obs.sqlite3"
        replay = ShortReplay(path, "runner-demo-v1", Costs(5))
        replay.record("entry", "enter", short_intent, short_intent.slot, F(70), locate_available=True)
        funnel.executable += int("SEC_SH" in replay.books["conservative"].positions)
        slot = short_intent.slot
        while slot < s1.close:
            bar = Bar(70, 73, 66, 68, 400_000) if slot == short_intent.slot else Bar(68, 69, 67, 68, 100_000)
            replay.record(slot.isoformat(), "settle_bar", s1, slot, {"SEC_SH": bar}, slot + STEP + LAG)
            slot += STEP
        restored = ShortReplay(path, "runner-demo-v1", Costs(5))
        isolated = path.is_file() and restored.books == replay.books
        short_book = restored.books["conservative"]
        alternate = restored.books["alternate"]
    funnel.closed = len(long_port.closed_positions) + len(short_book.closed_positions)

    return {
        "kind": "SYNTHETIC_ONLY",
        "status": "DIAGNOSTIC_ONLY",
        "promotable": False,
        "nightwatch_quota_used": 0,
        "broker_orders_placed": 0,
        "funnel": asdict(funnel),
        "long": {
            "ledger": long_port.ledger,
            "positions": sorted(long_port.positions),
            "ep_tags": list(merged["SEC_EP"].tags),
            "cash": str(float(long_port.cash)),
            "equity": str(float(long_port.equity(s1.close))),
            "gate_verdict": long_gate["verdict"],
            "promote_ready": long_gate["verdict"] == "PROMOTE_READY",
        },
        "short_observation": {
            "ledger": short_book.ledger,
            "physically_isolated": isolated and short_book.ledger != long_port.ledger,
            "alternate_equity": str(alternate.equity()),
            "alternate_minus_primary": str(alternate.equity() - short_book.equity()),
            "verified_commands": restored.seq,
            "positions": sorted(short_book.positions),
            "cash": str(float(short_book.cash)),
            "equity": str(float(short_book.equity())),
            "stress_report": short_tail_stress_report(),
        },
    }


def main() -> int:
    print(json.dumps(demo(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
