"""Equity-specific offline evaluation adapter for TD-031 (V2.1 §7 & Appendix E).

Explicitly NEVER calls `strategy_eval_gate.evaluate_promotion_gate` (which clamps
extra_slippage_per_contract_usd >= $10/unit for option contracts and would falsely
deduct $1,000 on 100-share stock positions). Reuses ONLY pure return-series math
functions (`compute_moments`, `deflated_sharpe_ratio`, `cpcv_contiguous_oos`).
"""
from __future__ import annotations

from decimal import Decimal
from fractions import Fraction as F
import math
import re
from typing import Any

from strategy_eval_gate import (
    compute_moments,
    cpcv_contiguous_oos,
    deflated_sharpe_ratio,
)

from .engine import Portfolio
from .journal import verify_portfolio_payload
from .trials import TrialRegistry
from .calendar import trading_days_between

CANONICAL_TRADE_ID_RE = re.compile(r"^qstock:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")


def _f_to_float(val: F | int | None) -> float | None:
    if val is None:
        return None
    frac = F(val)
    return float(Decimal(frac.numerator) / Decimal(frac.denominator))


def _f_to_str(val: F | int | None) -> str | None:
    if val is None:
        return None
    frac = F(val)
    return format(Decimal(frac.numerator) / Decimal(frac.denominator), "f")


def _cvar_95(values: list[F]) -> F | None:
    if not values:
        return None
    ordered = sorted(values)
    tail_k = max(1, int(math.ceil(0.05 * len(ordered))))
    return sum(ordered[:tail_k], F(0)) / tail_k


def _max_drawdown_usd(deltas: list[F]) -> F:
    eq = F(0)
    peak = F(0)
    max_dd = F(0)
    for d in deltas:
        eq += d
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd
    return max_dd


def _stop_2022_check(daily: list[dict]) -> dict[str, Any]:
    """V2.1 Appendix B: 2022 peak-to-trough drawdown >= 20% stop-line check.

    Uses cumulative equity peak starting from the last valid pre-2022 close (or
    first 2022 close if no pre-2022 close exists). Returns NA if 2022 is absent.
    """
    from datetime import date
    has_2022 = any(d["day"].year == 2022 for d in daily)
    if not has_2022:
        return {"applicable": False, "triggered": None, "max_dd_pct": None, "reason": "NO_2022_COVERAGE"}
    if any(d["equity"] is None for d in daily if d["day"].year <= 2022):
        return {"applicable": True, "triggered": None, "max_dd_pct": None, "reason": "UNKNOWN_MARK_IN_WINDOW"}

    pre_2022 = [d for d in daily if d["day"].year < 2022]
    expected = [s.start.date() for s in trading_days_between(date(2021, 12, 31), date(2022, 12, 31))]
    observed = [r["day"] for r in daily if expected[0] <= r["day"] <= expected[-1]]
    complete = observed == expected
    peak = F(pre_2022[-1]["equity"]) if pre_2022 else None
    max_dd_pct = F(0)
    for d in daily:
        if d["day"].year != 2022:
            continue
        eq = F(d["equity"])
        if peak is None or eq > peak:
            peak = eq
        if peak > 0:
            dd = (peak - eq) / peak
            if dd > max_dd_pct:
                max_dd_pct = dd
    triggered = max_dd_pct >= F(1, 5)
    return {
        "applicable": True,
        "triggered": triggered if triggered or complete else None,
        "max_dd_pct": _f_to_str(max_dd_pct),
        "reason": "OK" if complete else "INCOMPLETE_2022",
    }


def _summarize_portfolio(pf: Portfolio, eff_trials: int) -> dict[str, Any]:
    # Validate canonical trade IDs (no aliases, no duplicates).
    seen_ids: set[str] = set()
    for c in pf.closed_positions:
        tid = c["trade_id"]
        if not isinstance(tid, str) or not CANONICAL_TRADE_ID_RE.fullmatch(tid):
            raise ValueError(f"non-canonical trade_id: {tid!r}")
        if tid in seen_ids:
            raise ValueError(f"duplicate trade_id: {tid!r}")
        seen_ids.add(tid)

    # View A: Closed position metrics
    pnls = [F(c["realized_net"]) for c in pf.closed_positions]
    gross_win = sum((p for p in pnls if p > 0), F(0))
    gross_loss = sum((-p for p in pnls if p < 0), F(0))
    if gross_loss > 0:
        pf_exact: F | None = gross_win / gross_loss
        pf_display: float | None = round(float(pf_exact), 4)
    elif gross_win > 0:
        pf_exact = None
        pf_display = 999.0
    elif pnls:
        pf_exact = F(0)
        pf_display = 0.0
    else:
        pf_exact = None
        pf_display = None

    wins = sum(1 for p in pnls if p > 0)
    realized_total = sum(pnls, F(0)) + sum((p.realized_net for p in pf.positions.values()), F(0))
    total_fees = sum((F(c["total_fees"]) for c in pf.closed_positions), F(0)) + sum(
        (p.open_fee_total + p.total_exit_fees for p in pf.positions.values()), F(0)
    )
    trade_cvar = _cvar_95(pnls)
    sorted_desc = sorted(pnls, reverse=True)
    ex_top1 = sum(sorted_desc[1:], F(0)) if len(sorted_desc) >= 2 else None
    ex_top3 = sum(sorted_desc[3:], F(0)) if len(sorted_desc) >= 4 else None

    # Open position MTM (never drop open winners/losers!)
    has_unknown_mark = pf.unknown_mark_lock or any(p.mark is None for p in pf.positions.values()) or any(
        d["status"] == "UNKNOWN_MARK" for d in pf.daily
    )
    unrealized_total: F | None = None
    total_nav_change: F | None = None
    if not has_unknown_mark:
        unrealized_total = sum(
            (p.qty * (p.mark - p.basis) - p.open_fee_remaining for p in pf.positions.values()),
            F(0),
        )
        total_nav_change = realized_total + unrealized_total

    # View C: Daily equity path metrics
    closed_days = sorted({c["closed_date_et"] for c in pf.closed_positions})
    valid_daily = [d for d in pf.daily if d["delta"] is not None and d["ret_fixed_base"] is not None]
    path_ok = bool(valid_daily) and len(valid_daily) == len(pf.daily)
    if path_ok:
        dates = [d["day"] for d in valid_daily]
        path_ok = dates == [s.start.date() for s in trading_days_between(dates[0], dates[-1])]
        opening = pf.initial_cash
        for row in valid_daily:
            if (row.get("prev_close_equity") != opening or row.get("equity") is None
                    or row["equity"] != opening + row["delta"]
                    or row["ret_fixed_base"] != F(row["delta"]) / pf.initial_cash
                    or row.get("mv") is None
                    or row["equity"] != row["cash"] + row["unsettled"] + row["mv"]):
                path_ok = False
                break
            opening = row["equity"]
    deltas = [F(d["delta"]) for d in valid_daily]
    rets_float = [_f_to_float(d["ret_fixed_base"]) for d in valid_daily]
    daily_cvar = _cvar_95(deltas)
    daily_max_dd = _max_drawdown_usd(deltas) if valid_daily else F(0)
    if not path_ok:
        rets_float = []
    dsr_stats = deflated_sharpe_ratio(rets_float, n_trials=eff_trials)
    block_stats = cpcv_contiguous_oos(rets_float)

    # No position summary can stand in for the underlying signed cash events.
    opened = {e["trade_id"] for e in pf.events if e.get("reason") == "OPEN"}
    evidence_ok = (opened == seen_ids | {p.trade_id for p in pf.positions.values()}
                   and len(opened) == sum(e.get("reason") == "OPEN" for e in pf.events))
    try:
        verify_portfolio_payload(pf.to_dict())
    except (ValueError, ArithmeticError, KeyError, TypeError):
        evidence_ok = False
    # Conservation check across View A / B / C
    cash_ok = (pf.cash + pf.unsettled_total() == pf.initial_cash + sum((e["cash_delta"] for e in pf.events), F(0)))
    daily_sum_ok = (not has_unknown_mark and valid_daily and sum(deltas, F(0)) == total_nav_change) or (
        not valid_daily and len(pf.events) == 0
    )

    return {
        "run_id": pf.run_id,
        "bps": pf.costs.bps,
        "fee_schedule_id": None if pf.fee_schedule is None else pf.fee_schedule.profile_id,
        "closed_trades": len(pf.closed_positions),
        "win_rate_pct": round(100.0 * wins / len(pnls), 2) if pnls else None,
        "profit_factor": pf_display,
        "profit_factor_exact": None if pf_exact is None else f"{pf_exact.numerator}/{pf_exact.denominator}",
        "realized_net_pnl_usd": _f_to_str(realized_total),
        "total_fees_usd": _f_to_str(total_fees),
        "ex_top1_closed_net_usd": _f_to_str(ex_top1),
        "ex_top3_closed_net_usd": _f_to_str(ex_top3),
        "trade_cvar_95_usd": _f_to_str(trade_cvar),
        "open_positions_count": len(pf.positions),
        "unrealized_pnl_usd": _f_to_str(unrealized_total),
        "total_nav_change_usd": _f_to_str(total_nav_change),
        "has_unknown_mark": has_unknown_mark,
        "valid_closed_days": len(closed_days),
        "observed_trading_days": len(valid_daily),
        "daily_max_drawdown_usd": _f_to_str(daily_max_dd),
        "daily_cvar_95_usd": _f_to_str(daily_cvar),
        "daily_stats": dsr_stats,
        "block_stability": block_stats,
        "stop_2022": _stop_2022_check(pf.daily),
        "conservation": {
            "cash_ok": cash_ok,
            "daily_sum_ok": daily_sum_ok,
            "three_view_ok": bool(path_ok and evidence_ok and cash_ok and daily_sum_ok and not has_unknown_mark),
        },
        "_pnls": pnls,
        "_pf_exact": pf_exact,
        "_pf_display": pf_display,
        "_realized_total": realized_total,
        "_total_nav_change": total_nav_change,
        "_trade_cvar": trade_cvar,
        "_daily_cvar": daily_cvar,
    }


def evaluate_equity_run(
    portfolio_std: Portfolio,
    portfolio_stress: Portfolio,
    *,
    trials_count: int = 4,
    manual_floor: int = 4,
    trials_complete: bool = False,
    protocol_approved: bool = False,
    evidence_level: str = "SYNTHETIC_ONLY",
) -> dict[str, Any]:
    """Diagnostic only. Caller flags cannot supply OOS, registry or approval evidence."""
    registry = TrialRegistry.load().family_summary("qullamaggie_stock", manual_floor=manual_floor)
    eff_trials = max(registry["effective_trials"], int(trials_count))
    std = _summarize_portfolio(portfolio_std, eff_trials)
    stress = _summarize_portfolio(portfolio_stress, eff_trials)

    cap = F(portfolio_std.initial_cash)
    cvar_limit = cap * F(15, 100)  # $3,750 on $25,000

    std_pf_ok = (std["_pf_exact"] is not None and std["_pf_exact"] >= F(5, 4)) or (
        std["_pf_display"] == 999.0 and std["closed_trades"] > 0
    )
    paired = (portfolio_std.run_id != portfolio_stress.run_id
              and (std["bps"], stress["bps"]) == (5, 15)
              and portfolio_std.initial_cash == portfolio_stress.initial_cash == 25000
              and [d["day"] for d in portfolio_std.daily] == [d["day"] for d in portfolio_stress.daily])
    g1_ok = (
        paired and not std["has_unknown_mark"]
        and not stress["has_unknown_mark"]
        and std["_total_nav_change"] is not None
        and stress["_total_nav_change"] is not None
        and std["_total_nav_change"] > 0
        and stress["_total_nav_change"] > 0
    )
    g5_ok = all(
        bucket["_trade_cvar"] is not None and bucket["_daily_cvar"] is not None
        and abs(bucket["_trade_cvar"]) <= cvar_limit and abs(bucket["_daily_cvar"]) <= cvar_limit
        for bucket in (std, stress)
    )
    dsr_val = float(std["daily_stats"]["dsr"])
    med_sr = std["block_stability"]["median_oos_sharpe_annual"]
    pos_ratio = std["block_stability"]["positive_oos_ratio"]

    gates = {
        "G0_MIN_CLOSED_DAYS": all(b["valid_closed_days"] >= 60 and b["conservation"]["three_view_ok"]
                                  for b in (std, stress)),
        "G1_POSITIVE_STD_AND_STRESS": g1_ok,
        "G2_PROFIT_FACTOR": bool(std_pf_ok),
        "G3_DSR": dsr_val >= 0.85,
        "G4_BLOCK_STABILITY": bool(
            med_sr is not None and float(med_sr) > 0.0 and pos_ratio is not None and float(pos_ratio) >= 0.60
        ),
        "G5_TAIL_CVAR_BOTH": bool(g5_ok),
        "G6_TRUE_OOS_CROSS_FOLD_PROTOCOL": False,
        "G7_THREE_VIEW_CONSERVATION": bool(std["conservation"]["three_view_ok"] and stress["conservation"]["three_view_ok"]),
        "G8_TRIAL_HISTORY": False,
        "G9_FROZEN_FORWARD_COHORT": False,
    }

    stops = [b["stop_2022"] for b in (std, stress)]
    if any(x["triggered"] for x in stops):
        verdict = "STOP_2022_DRAWDOWN"
    elif not gates["G0_MIN_CLOSED_DAYS"] or any(x["triggered"] is None for x in stops):
        verdict = "INSUFFICIENT_SAMPLE"
    elif not (
        gates["G1_POSITIVE_STD_AND_STRESS"]
        and gates["G2_PROFIT_FACTOR"]
        and gates["G3_DSR"]
        and gates["G4_BLOCK_STABILITY"]
        and gates["G5_TAIL_CVAR_BOTH"]
        and gates["G7_THREE_VIEW_CONSERVATION"]
    ):
        verdict = "REJECT_OVERFIT_OR_NEGATIVE"
    else:
        verdict = "DIAGNOSTIC_ONLY"

    for bucket in (std, stress):
        for k in list(bucket):
            if k.startswith("_"):
                del bucket[k]

    return {
        "mode": evidence_level,
        "verdict": verdict,
        "effective_trials": eff_trials,
        "registry": registry,
        "protocol_approved": False,
        "gates": gates,
        "standard": std,
        "stress": stress,
    }
