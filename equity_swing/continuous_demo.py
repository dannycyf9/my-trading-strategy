"""End-to-end 5-session continuous synthetic BREAKOUT demo (Stages 2 & 3).

Exercises:
- Verified NYSE calendar dates (2026-12-28..2027-01-04)
- Multi-slot causal cash settlement (unsettled stop proceeds blocked at 10:05:00,
  settled at 10:05:05, usable at 10:10:00; rejected intent never retried)
- Pre-open 2:1 corporate split rebase
- UNKNOWN_MARK close lock + explicit reconcile_unknown_mark()
- Late-day >30% overnight cap trim at 15:55:00 (post-publication slot)
- Day-3 SCALE_DAY3 and SMA10 full exit
- Both 5 bps (std) and 15 bps (stress) with SCENARIO_US_EQUITY_REG_2026 fees
- Mid-run SQLite checkpoint restore equivalence
- Independent equity eval_gate evaluation (SYNTHETIC_ONLY / never PROMOTE_READY)
"""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta
from fractions import Fraction as F
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from . import calendar as eq_cal
from . import journal
from .backtest import render, source_id
from .data import Bar, LAG, STEP
from .engine import Portfolio
from .eval_gate import evaluate_equity_run
from .execution import Costs
from .fees import SCENARIO_US_EQUITY_REG_2026
from .portfolio import Print
from .snapshot import Revision, Source, Split
from .strategy import Intent
from .trials import TrialRegistry


def _src(sec: str) -> Source:
    return Source("SYNTH-CONTINUOUS-1", sec, sec, "5Min")


def _intent(decision: datetime, slot: datetime, ref, stop, adr=F("0.10"), pace=F("2")) -> Intent:
    return Intent(decision=decision, slot=slot, ref=F(ref), stop=F(stop), adr=F(adr), pivot=F(ref) - 1, pace=F(pace), lengths=(10,))


def _sel(sigs: dict[str, Intent], ranks: dict[str, tuple[int, int, int]]) -> dict:
    return {
        "regime": "RISK_ON",
        "population": 100,
        "ranks": ranks,
        "signals": sigs,
        "sources": {k: _src(k) for k in sigs},
    }


def _rev(sec: str, bar_start: datetime, o, h, l, c, v: int = 10000) -> Revision:
    return Revision(_src(sec), bar_start, bar_start + STEP + LAG, Bar(F(o), F(h), F(l), F(c), v))


def _execute_scenario(bps: int, *, db=None, stop_after_day2: bool = False) -> Portfolio:
    sessions = eq_cal.trading_days_between(date(2026, 12, 28), date(2027, 1, 4))
    d1, d2, d3, d4, d5 = sessions
    run_id = f"synth-cont-{bps}bps"
    pf = Portfolio(run_id, Costs(bps), fee_schedule=SCENARIO_US_EQUITY_REG_2026)

    def _save(kind: str) -> None:
        if db is not None:
            journal.save_portfolio_step(db, pf.run_id, pf.step_seq, kind, pf.to_dict())

    # Day 1: 5 entries at 09:45; A1 stops in [10:00, 10:05); B rejected @ 10:00; D fills @ 10:10
    pf.start_session(d1)
    _save("d1_start")
    t0945 = d1.start + 3 * STEP
    t0955 = d1.start + 5 * STEP
    t1000 = d1.start + 6 * STEP
    t1005 = d1.start + 7 * STEP
    t1010 = d1.start + 8 * STEP
    dec1 = t0945 - STEP + LAG
    sigs1 = {f"A{i}": _intent(dec1, t0945, 100, 99) for i in range(1, 6)}
    ranks1 = {f"A{i}": (i, i, i) for i in range(1, 6)}
    pf.reserve_slot(_sel(sigs1, ranks1), dec1)
    _save("d1_res_0945")
    pf.execute_slot(d1, t0945, {f"A{i}": Print(_src(f"A{i}"), t0945, F(100)) for i in range(1, 6)})
    _save("d1_open_0945")
    for bs in (t0945, d1.start + 4 * STEP):
        pf.settle_bar(d1, bs, {f"A{i}": (_rev(f"A{i}", bs, 100, 100, 100, 100),) for i in range(1, 6)}, bs + STEP + LAG)
        _save(f"d1_bar_{bs.strftime('%H%M')}")

    # B rejected due to exhausted cash at 09:55:05
    dec_b = t0955 + LAG
    pf.reserve_slot(_sel({"B": _intent(dec_b, t1000, 100, 99)}, {"B": (1, 1, 1)}), dec_b)
    pf.execute_slot(d1, t1000, {})
    pf.settle_bar(d1, t0955, {f"A{i}": (_rev(f"A{i}", t0955, 100, 100, 100, 100),) for i in range(1, 6)}, t1000 + LAG)

    # C rejected at 10:00:05; A1 stops inside [10:00, 10:05) -> unsettled until 10:05:05
    dec_c = t1000 + LAG
    pf.reserve_slot(_sel({"C": _intent(dec_c, t1005, 100, 99)}, {"C": (1, 1, 1)}), dec_c)
    pf.execute_slot(d1, t1005, {})
    pf.settle_bar(d1, t1000, {f"A{i}": (_rev(f"A{i}", t1000, 100, 100, 99 if i == 1 else 100, 100),) for i in range(1, 6)}, t1005 + LAG)
    _save("d1_bar_1000_stop")

    # D fills at 10:10 using A1's settled cash
    dec_d = t1005 + LAG
    pf.reserve_slot(_sel({"D": _intent(dec_d, t1010, 100, 99)}, {"D": (1, 1, 1)}), dec_d)
    pf.execute_slot(d1, t1010, {"D": Print(_src("D"), t1010, F(100))})
    _save("d1_open_1010")
    pf.mark_close(d1, {k: F(102) for k in pf.positions}, {k: F(95) for k in pf.positions})
    _save("d1_close")

    # Day 2: 2:1 split rebase on A2 before open
    split_a2 = Split("A2", "a2-2for1", d2.start.date(), d2.start - timedelta(hours=1), F(2))
    pf.start_session(d2, (split_a2,))
    _save("d2_start")
    d2_prices = {k: F(51) if k == "A2" else F(104) for k in pf.positions}
    pf.execute_slot(d2, d2.start, {k: Print(_src(k), d2.start, v) for k, v in d2_prices.items()})
    pf.mark_close(d2, {k: F(53) if k == "A2" else F(106) for k in pf.positions}, {k: F(48) if k == "A2" else F(95) for k in pf.positions})
    _save("d2_close")

    if stop_after_day2:
        return pf

    # Day 3: Missing close mark on A3 -> UNKNOWN_MARK -> explicit reconcile
    return _continue_from_day3(pf, d3, d4, d5, save=_save)


def _continue_from_day3(pf: Portfolio, d3, d4, d5, save) -> Portfolio:
    pf.start_session(d3)
    save("d3_start")
    d3_open = {k: F(53) if k == "A2" else F(106) for k in pf.positions}
    pf.execute_slot(d3, d3.start, {k: Print(_src(k), d3.start, v) for k, v in d3_open.items()})
    d3_close = {k: (None if k == "A3" else (F(54) if k == "A2" else F(108))) for k in pf.positions}
    d3_sma = {k: F(48) if k == "A2" else F(95) for k in pf.positions}
    pf.mark_close(d3, d3_close, d3_sma)
    save("d3_unknown_mark")
    d3_rec = {k: F(54) if k == "A2" else F(108) for k in pf.positions}
    pf.reconcile_unknown_mark(d3, d3_rec, d3_sma)
    save("d3_reconciled")

    # Day 4: hold_days==3 triggers SCALE_DAY3; A4 surges >30% at 15:45-15:50 -> trims at 15:55
    pf.start_session(d4)
    save("d4_start")
    d4_open = {k: F(54) if k == "A2" else F(108) for k in pf.positions}
    pf.execute_slot(d4, d4.start, {k: Print(_src(k), d4.start, v) for k, v in d4_open.items()})
    bs_1545 = d4.close - 3 * STEP
    bs_1550 = d4.close - 2 * STEP
    t1555 = d4.close - STEP
    pf.settle_bar(
        d4,
        bs_1545,
        {k: (_rev(k, bs_1545, 210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110)),) for k in pf.positions},
        bs_1545 + STEP + LAG,
    )
    pf.settle_bar(
        d4,
        bs_1550,
        {k: (_rev(k, bs_1550, 210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110),
                  210 if k == "A4" else (55 if k == "A2" else 110)),) for k in pf.positions},
        bs_1550 + STEP + LAG,
    )
    pf.execute_slot(d4, t1555, {k: Print(_src(k), t1555, F(210) if k == "A4" else (F(55) if k == "A2" else F(110))) for k in pf.positions})
    save("d4_trim_1555")
    d4_close = {k: F(210) if k == "A4" else (F(55) if k == "A2" else F(110)) for k in pf.positions}
    d4_sma = {k: F(48) if k == "A2" else F(95) for k in pf.positions}
    pf.mark_close(d4, d4_close, d4_sma)
    save("d4_close")

    # Day 5: SCALE_DAY3 executes at open, then close below SMA10 schedules exit; manual close summary
    pf.start_session(d5)
    save("d5_start")
    d5_open = {k: F(210) if k == "A4" else (F(55) if k == "A2" else F(110)) for k in pf.positions}
    pf.execute_slot(d5, d5.start, {k: Print(_src(k), d5.start, v) for k, v in d5_open.items()})
    pf.mark_close(d5, d5_open, {k: F(50) if k == "A2" else F(100) for k in pf.positions})
    save("d5_close")
    return pf


def demo() -> dict:
    sessions = eq_cal.trading_days_between(date(2026, 12, 28), date(2027, 1, 4))
    _, _, d3, d4, d5 = sessions
    reg = TrialRegistry.load().family_summary("qullamaggie_stock")

    std_full = _execute_scenario(5)
    stress_full = _execute_scenario(15)

    # Verify mid-run SQLite checkpoint recovery equivalence on the 5 bps path.
    with TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "continuous.sqlite3"
        with closing(sqlite3.connect(db_path)) as db:
            journal.initialize_portfolio(db)
            _execute_scenario(5, db=db, stop_after_day2=True)
        with closing(sqlite3.connect(db_path)) as db:
            raw = journal.restore_latest_portfolio(db, std_full.run_id)
            if raw is None:
                raise RuntimeError("failed to restore mid-run checkpoint")
            resumed = Portfolio.from_dict(raw)
            _continue_from_day3(
                resumed, d3, d4, d5,
                save=lambda kind: journal.save_portfolio_step(db, resumed.run_id, resumed.step_seq, kind, resumed.to_dict()),
            )
            restart_equivalent = (resumed.to_dict() == std_full.to_dict())

    evaluation = evaluate_equity_run(
        std_full,
        stress_full,
        trials_count=reg["effective_trials"],
        trials_complete=reg["complete"],
        protocol_approved=False,
        evidence_level="SYNTHETIC_ONLY",
    )
    return {
        "mode": "SYNTHETIC_ONLY",
        "source_sha256": source_id(),
        "calendar_version": eq_cal.CALENDAR_VERSION,
        "calendar_sha256": eq_cal.CALENDAR_SHA256,
        "fee_schedule_id": SCENARIO_US_EQUITY_REG_2026.profile_id,
        "fee_schedule_label": SCENARIO_US_EQUITY_REG_2026.label,
        "trial_registry": reg,
        "restart_equivalent": restart_equivalent,
        "evaluation": evaluation,
    }


if __name__ == "__main__":
    print(json.dumps(demo(), indent=2, default=render))
