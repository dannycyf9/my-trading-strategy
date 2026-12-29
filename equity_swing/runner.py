"""Full multi-setup offline TD-031 runner (BREAKOUT + EP + isolated PARABOLIC_SHORT).

Outputs SYNTHETIC_ONLY / DIAGNOSTIC_ONLY JSON summary with V2.1 §2.2 funnel counters.
Zero Nightwatch quota, zero Alpaca calls, zero broker order paths, zero secret reads.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime
from fractions import Fraction as F
import json

from .data import ET, LAG, STEP, Bar, Session
from .engine import Portfolio
from .eval_gate import evaluate_equity_run
from .execution import Costs
from .fees import SCENARIO_US_EQUITY_REG_2026
from .portfolio import Print
from .short_obs import (
    ShortObservationBook,
    VWAPBar,
    parabolic_short_confirmation,
    short_tail_stress_report,
)
from .snapshot import Revision, Source
from .strategy import Intent, ep_confirmation, merge_long_signals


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


def _ep_history(base_close: F, count: int = 70) -> tuple[Bar, ...]:
    """Synthetic flat/mildly drifting daily history that satisfies EP neglect gates."""
    return tuple(
        Bar(base_close, base_close + F(1), base_close - F(1), base_close, 1_000_000)
        for _ in range(count)
    )


def _short_history(count: int = 155) -> tuple[Bar, ...]:
    """Synthetic parabolic daily history passing parabolic_prescreen even at ADR=10%."""
    rows = [Bar(F(40), F(41), F(39), F(40), 1_000_000) for _ in range(count - 11)]
    closes = [F(40), F(41), F(42), F(43), F(44), F(45), F(46), F(48), F(54), F(62), F(72)]
    for c in closes:
        rows.append(Bar(c - F(1), c + F(1), c - F(1), c, 2_000_000))
    return tuple(rows)


def demo() -> dict:
    funnel = FunnelCounters(observed=3, classified=3, history_complete=3, liquidity_eligible=3)
    s1 = Session(datetime(2026, 12, 28, 9, 30, tzinfo=ET))
    t0950 = s1.start.replace(hour=9, minute=50)
    d0950 = t0950 + LAG
    t0955 = s1.start.replace(hour=9, minute=55)

    # 1. Long BREAKOUT signal + EP signal (with same-symbol collision resolved by merge_long_signals).
    src_bo = _make_source("SEC_BO", "BO1")
    src_ep = _make_source("SEC_EP", "EP1")
    bo_intent = Intent(
        decision=d0950,
        slot=t0955,
        ref=F(50),
        stop=F(48),
        adr=F(6, 100),
        pivot=F(49),
        pace=F(2),
        lengths=(10,),
    )
    ep_days = _ep_history(F(100))
    ep_regular = ep_days[-20:]
    ep_bars = [
        VWAPBar(F(112), F(114), F(110), F(113), 300_000, F(112)),
        VWAPBar(F(113), F(113), F(111), F(112), 250_000, F(112)),
        VWAPBar(F(112), F(114), F(111), F(113), 250_000, F(113)),  # 3-bar vol = 800k / 1M = 0.80 >= 0.75
        VWAPBar(F(113), F(116), F(113), F(115), 200_000, F(114)),  # crosses ORH=114
    ]
    ep_intent = ep_confirmation(
        s1, ep_days, ep_regular, ep_bars, F(6, 100), "RISK_ON",
        normal_open_verified=True,
        news_headlines=("SYNTHETIC_EARNINGS_BEAT",),
    )
    assert ep_intent is not None
    funnel.vol_gate_computable = 3

    bo_map = {"SEC_BO": bo_intent, "SEC_EP": bo_intent}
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
            "ranks": {"SEC_BO": (1, 2, 3), "SEC_EP": (2, 3, 4)},
            "population": 100,
        }
        port.reserve_slot(selection, d0950)
        outcomes = port.execute_slot(
            s1,
            t0955,
            {
                "SEC_BO": Print(src_bo, t0955, F(50)),
                "SEC_EP": Print(src_ep, t0955, F(115)),
            },
        )
        t1000 = s1.start.replace(hour=10, minute=0)
        port.settle_bar(
            s1,
            t0955,
            {
                "SEC_BO": (Revision(src_bo, t0955, t1000 + LAG, Bar(F(50), F(51), F(49), F(50), 100_000)),),
                "SEC_EP": (Revision(src_ep, t0955, t1000 + LAG, Bar(F(115), F(117), F(114), F(116), 120_000)),),
            },
            t1000 + LAG,
        )
        port.mark_close(
            s1,
            {"SEC_BO": F(50), "SEC_EP": F(116)},
            {"SEC_BO": F(48)},
            sma20_by_sec={"SEC_EP": F(100)},
        )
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
    short_days = _short_history()
    short_bars = [
        VWAPBar(F(72), F(74), F(71), F(72), 500_000, F(72)),
        VWAPBar(F(72), F(72), F(69), F(70), 600_000, F(70)),  # breaks ORL=71
    ]
    short_intent = parabolic_short_confirmation(
        s1, short_days, short_bars, F(8, 100), "RISK_ON", "SEC_SH",
    )
    assert short_intent is not None
    short_book = ShortObservationBook(run_id="runner-demo-v1", costs=Costs(bps=5))
    short_filled = short_book.enter(short_intent, short_intent.slot, F(70), locate_available=True)
    if short_filled:
        funnel.executable += 1
    short_book.settle_bar(
        s1,
        short_intent.slot,
        {"SEC_SH": VWAPBar(F(70), F(70), F(67), F(68), 400_000, F(68))},
        short_intent.slot + STEP + LAG,
    )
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
            "physically_isolated": short_book.ledger != long_port.ledger,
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
