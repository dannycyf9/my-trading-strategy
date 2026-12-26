#!/usr/bin/env python3
"""Offline anti-overfitting & promotion gate evaluator for local shadow ledgers.

Implements Doc 07 + Doc 09 statistical validation over trading-day granularity:
  - Strict daily PnL aggregation (true statistical sample size is days, not frames)
  - Autocorrelation-adjusted effective sample size T_eff
  - Non-normal Probabilistic Sharpe Ratio (PSR) & Deflated Sharpe Ratio (DSR)
  - Contiguous-block Purged / Embargoed CPCV OOS validation
  - Uncapped-loss tail CVaR_95 and conservative stressed execution slippage check

Read-only offline diagnostics; never submits broker orders.
"""

from __future__ import annotations

import argparse
import strategy_trials
from market_calendar import is_nyse_trading_day
import itertools
import json
import math
import sqlite3
import statistics
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

EULER_GAMMA = 0.5772156649015329
STANDARD_NORM_Z = 1.6448536269514722  # Phi^{-1}(0.95) for MinTRL
DEFAULT_PROMOTION_TRIALS = 4


LEDGER_SPECS: dict[str, dict[str, Any]] = {
    "spx_vertical": {
        "db_path": "state/shadow_book.sqlite3",
        "capital_usd": 5000.0,
        "id_col": "id",
        "pnl_col": "realized_pnl_usd",
        "fee_expr": "fees_usd",
        "where": "status = 'CLOSED'",
        "qty_expr": "1",
    },
    "gex_buyer": {
        "db_path": "state/gex_buyer_book.sqlite3",
        "capital_usd": 5000.0,
        "id_col": "id",
        "pnl_col": "realized_pnl_usd",
        "fee_expr": "fees_usd",
        "where": "status = 'CLOSED'",
        "qty_expr": "initial_qty",
    },
    "flow": {
        "db_path": "state/flow_book.sqlite3",
        "capital_usd": 5000.0,
        "id_col": "position_id",
        "pnl_col": "net_pnl_usd",
        "fee_expr": "entry_fee_usd + exit_fee_usd",
        "where": "status = 'CLOSED' AND ledger = 'MAIN'",
        "qty_expr": "quantity",
    },
    "pulse_t3": {
        "db_path": "state/pulse_t3_book.sqlite3",
        "capital_usd": 5000.0,
        "id_col": "id",
        "pnl_col": "realized_pnl_usd",
        "fee_expr": "fees_usd",
        "where": "status = 'CLOSED'",
        "qty_expr": "quantity",
    },
}


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_ppf(p: float) -> float:
    """Acklam's inverse standard normal CDF (p in (0, 1))."""
    if not (0.0 < p < 1.0):
        raise ValueError("p must be in (0, 1)")
    a = (
        -3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
        1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00,
    )
    b = (
        -5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
        6.680131188771972e01, -1.328068155288572e01,
    )
    c = (
        -7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
        -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00,
    )
    d = (
        7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e00,
        3.754408661907416e00,
    )
    plow, phigh = 0.02425, 1.0 - 0.02425
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
            (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
        )
    if p <= phigh:
        q = p - 0.5
        r = q * q
        return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q / (
            ((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0
        )
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
        (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
    )


def parse_ts_tz_strict(raw: Any) -> datetime:
    """Parse an ISO-8601 timestamp string and require an explicit timezone."""
    s = str(raw or "").strip()
    if not s:
        raise ValueError("missing timestamp")
    norm = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    dt = datetime.fromisoformat(norm)
    if dt.tzinfo is None:
        raise ValueError(f"naive timestamp without timezone: {s!r}")
    return dt


def load_ledger_trades(
    ledger_name: str,
    db_path: Path | None = None,
    *,
    as_of_date_et: str | None = None,
) -> list[dict[str, Any]]:
    """Read closed shadow trades from SQLite without mutating state."""
    if ledger_name not in LEDGER_SPECS:
        raise ValueError(f"unknown ledger: {ledger_name}")
    spec = LEDGER_SPECS[ledger_name]
    path = Path(db_path) if db_path is not None else Path(spec["db_path"])
    if not path.exists():
        return []
    cutoff_et: datetime | None = None
    if as_of_date_et is not None:
        d = date.fromisoformat(str(as_of_date_et).strip())
        cutoff_et = datetime(d.year, d.month, d.day, tzinfo=ET) + timedelta(days=1)

    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(positions)").fetchall()}
        if not cols:
            return []
        if "closed_at" not in cols:
            raise ValueError(f"positions table missing closed_at column in {ledger_name}")
        order_col = "closed_at"
        qty_expr = spec["qty_expr"]
        if qty_expr not in cols:
            # Only SPX vertical and Pulse have an invariant one-contract quantity.
            qty_expr = "1" if ledger_name in ("spx_vertical", "pulse_t3") else "NULL"
        id_col = spec["id_col"] if spec["id_col"] in cols else "rowid"
        provenance = ", ".join(c if c in cols else f"NULL AS {c}"
                               for c in ("opened_at", "strategy_version", "params_hash"))
        query = (
            f"SELECT {id_col} AS pk_id, session_date_et, closed_at, {spec['pnl_col']} AS pnl_usd, "
            f"{spec['fee_expr']} AS fees_usd, {qty_expr} AS qty, {provenance} "
            f"FROM positions WHERE {spec['where']} "
            f"ORDER BY closed_at ASC"
        )
        rows = conn.execute(query).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                closed_dt = parse_ts_tz_strict(r["closed_at"])
            except ValueError as exc:
                raise ValueError(f"closed trade missing timezone-aware closed_at in {ledger_name}: {exc}") from None
            closed_et = closed_dt.astimezone(ET)
            if cutoff_et is not None and closed_et >= cutoff_et:
                continue
            if r["pnl_usd"] is None or not math.isfinite(float(r["pnl_usd"])):
                raise ValueError("missing or invalid realized PnL")
            pk_val = str(r["pk_id"])
            out.append({
                "opened_at": r["opened_at"], "strategy_version": r["strategy_version"],
                "params_hash": r["params_hash"],
                "ledger": ledger_name,
                "trade_id": f"{ledger_name}:{pk_val}",
                "session_date_et": str(r["session_date_et"]),
                "closed_at": closed_et.isoformat(),
                "closed_date_et": closed_et.date().isoformat(),
                "pnl_usd": float(r["pnl_usd"]),
                "fees_usd": float(r["fees_usd"]) if r["fees_usd"] is not None else None,
                "quantity": r["qty"],
            })
        out.sort(key=lambda tr: (tr["closed_at"], tr["session_date_et"]))
        return out
    finally:
        conn.close()


def aggregate_daily_pnl(
    trades: list[dict[str, Any]],
    capital_usd: float = 5000.0,
) -> list[tuple[str, float, float]]:
    """Aggregate trade PnLs strictly into chronological realized trading-day returns."""
    if capital_usd <= 0:
        raise ValueError("capital_usd must be positive")
    by_day: dict[str, float] = {}
    for tr in trades:
        day = str(tr.get("closed_date_et") or tr["session_date_et"])
        by_day[day] = by_day.get(day, 0.0) + float(tr["pnl_usd"])
    return [
        (day, round(pnl, 4), pnl / float(capital_usd))
        for day, pnl in sorted(by_day.items(), key=lambda kv: kv[0])
    ]


def compute_moments(returns: list[float]) -> dict[str, float]:
    """Compute sample Sharpe, skewness, excess kurtosis, lag-1 autocorr, and T_eff."""
    n = len(returns)
    if n == 0:
        return {
            "t_days": 0,
            "t_eff": 0.0,
            "mean_ret": 0.0,
            "std_ret": 0.0,
            "sr_daily": 0.0,
            "sr_annual": 0.0,
            "skew": 0.0,
            "excess_kurtosis": 0.0,
            "rho1": 0.0,
        }
    mean_r = statistics.mean(returns)
    if n < 2:
        return {
            "t_days": n,
            "t_eff": float(n),
            "mean_ret": mean_r,
            "std_ret": 0.0,
            "sr_daily": 0.0,
            "sr_annual": 0.0,
            "skew": 0.0,
            "excess_kurtosis": 0.0,
            "rho1": 0.0,
        }
    var_pop = sum((x - mean_r) ** 2 for x in returns) / n
    sd_pop = math.sqrt(var_pop)
    sd_sample = statistics.stdev(returns)
    sr_daily = (mean_r / sd_sample) if sd_sample > 1e-12 else 0.0
    sr_annual = sr_daily * math.sqrt(252.0)

    if sd_pop > 1e-12:
        m3 = sum(((x - mean_r) / sd_pop) ** 3 for x in returns) / n
        m4 = sum(((x - mean_r) / sd_pop) ** 4 for x in returns) / n
        skew = m3
        excess_kurt = m4 - 3.0
    else:
        skew = 0.0
        excess_kurt = 0.0

    rho1 = 0.0
    if n >= 3 and var_pop > 1e-12:
        r0 = returns[:-1]
        r1 = returns[1:]
        m0 = statistics.mean(r0)
        m1 = statistics.mean(r1)
        cov = sum((a - m0) * (b - m1) for a, b in zip(r0, r1))
        d0 = sum((a - m0) ** 2 for a in r0)
        d1 = sum((b - m1) ** 2 for b in r1)
        denom = math.sqrt(d0 * d1)
        if denom > 1e-12:
            rho1 = max(-0.80, min(0.80, cov / denom))

    rho_adj = max(0.0, rho1)
    t_eff = max(2.0, float(n) * (1.0 - rho_adj) / (1.0 + rho_adj))
    return {
        "t_days": n,
        "t_eff": round(t_eff, 2),
        "mean_ret": round(mean_r, 6),
        "std_ret": round(sd_sample, 6),
        "sr_daily": round(sr_daily, 4),
        "sr_annual": round(sr_annual, 3),
        "skew": round(skew, 4),
        "excess_kurtosis": round(excess_kurt, 4),
        "rho1": round(rho1, 4),
    }


def expected_max_sharpe(n_trials: int, std_sr_null: float) -> float:
    """Bailey & Lopez de Prado (2014) expected maximum Sharpe under null trials."""
    if n_trials <= 1 or std_sr_null <= 0:
        return 0.0
    z1 = _norm_ppf(1.0 - 1.0 / float(n_trials))
    z2 = _norm_ppf(1.0 - 1.0 / (float(n_trials) * math.e))
    return std_sr_null * ((1.0 - EULER_GAMMA) * z1 + EULER_GAMMA * z2)


def probabilistic_sharpe_ratio(
    sr: float,
    sr_benchmark: float,
    t_eff: float,
    skew: float,
    excess_kurtosis: float,
) -> float:
    """Non-normal PSR = Phi((SR - SR0) / SE_SR)."""
    if t_eff <= 1.0:
        return 0.5
    inner = 1.0 - skew * sr + ((excess_kurtosis + 2.0) / 4.0) * (sr ** 2)
    inner = max(0.05, inner)
    se = math.sqrt(inner / (t_eff - 1.0))
    if se <= 1e-12:
        return 1.0 if sr > sr_benchmark else 0.0
    return _norm_cdf((sr - sr_benchmark) / se)


def deflated_sharpe_ratio(returns: list[float], n_trials: int = 1) -> dict[str, Any]:
    """Compute PSR (vs 0) and DSR (vs expected max null Sharpe across n_trials)."""
    mom = compute_moments(returns)
    t_days = int(mom["t_days"])
    t_eff = float(mom["t_eff"])
    sr_daily = float(mom["sr_daily"])
    skew = float(mom["skew"])
    ex_kurt = float(mom["excess_kurtosis"])

    # Theoretical null variance of per-day Sharpe estimates ~ 1 / T_eff
    std_null = math.sqrt(1.0 / max(t_eff - 1.0, 1.0)) if t_eff > 1.0 else 0.0
    sr_bench = expected_max_sharpe(max(1, int(n_trials)), std_null)

    psr = probabilistic_sharpe_ratio(sr_daily, 0.0, t_eff, skew, ex_kurt)
    dsr = probabilistic_sharpe_ratio(sr_daily, sr_bench, t_eff, skew, ex_kurt)

    if sr_daily > 1e-6:
        penalty = max(0.05, 1.0 - skew * sr_daily + ((ex_kurt + 2.0) / 4.0) * (sr_daily ** 2))
        min_trl = round(1.0 + penalty * ((STANDARD_NORM_Z / sr_daily) ** 2), 1)
    else:
        min_trl = None

    return {
        **mom,
        "n_trials": max(1, int(n_trials)),
        "sr_benchmark_daily": round(sr_bench, 4),
        "psr": round(psr, 4),
        "dsr": round(dsr, 4),
        "min_trl_days": min_trl,
    }


def cpcv_contiguous_oos(
    returns: list[float],
    n_blocks: int = 6,
    k_test: int = 2,
    embargo_days: int = 1,
) -> dict[str, Any]:
    """Contiguous-block stability check over a fixed return stream (diagnostic only, not true parameter OOS)."""
    t_days = len(returns)
    if t_days < n_blocks * 2 or n_blocks <= k_test or k_test < 1:
        return {
            "mode": "FIXED_CURVE_BLOCK_STABILITY",
            "n_splits": 0,
            "median_oos_sharpe_annual": None,
            "positive_oos_ratio": None,
            "pbo_proxy": None,
        }
    block_size = t_days // n_blocks
    blocks = []
    for i in range(n_blocks):
        s = i * block_size
        e = (i + 1) * block_size if i < n_blocks - 1 else t_days
        blocks.append((s, e))

    oos_sharpes: list[float] = []
    for test_idx in itertools.combinations(range(n_blocks), k_test):
        test_set = set(test_idx)
        oos_rets: list[float] = []
        # Strictly evaluate non-overlapping purged OOS returns on held-out contiguous blocks
        for bi in test_idx:
            s, e = blocks[bi]
            # Embargo leading boundary days when preceded by an in-sample block
            lead = embargo_days if (bi > 0 and (bi - 1) not in test_set) else 0
            seg = returns[min(e, s + lead):e]
            oos_rets.extend(seg)
        if len(oos_rets) < 2:
            continue
        sd = statistics.stdev(oos_rets)
        sr_ann = (statistics.mean(oos_rets) / sd) * math.sqrt(252.0) if sd > 1e-12 else 0.0
        oos_sharpes.append(sr_ann)

    if not oos_sharpes:
        return {
            "mode": "FIXED_CURVE_BLOCK_STABILITY",
            "n_splits": 0,
            "median_oos_sharpe_annual": None,
            "positive_oos_ratio": None,
            "pbo_proxy": None,
        }
    pos_ratio = sum(1 for s in oos_sharpes if s > 0.0) / len(oos_sharpes)
    return {
        "mode": "FIXED_CURVE_BLOCK_STABILITY",
        "n_splits": len(oos_sharpes),
        "median_oos_sharpe_annual": round(statistics.median(oos_sharpes), 3),
        "positive_oos_ratio": round(pos_ratio, 4),
        "pbo_proxy": round(1.0 - pos_ratio, 4),
    }


def _parse_iso_date(raw: Any) -> date | None:
    s = str(raw or "").strip()
    if not s:
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def _ledger_declaration(record: dict[str, Any]) -> str | None:
    labels = {str(record[k]).strip().lower() for k in ("ledger", "engine")
              if record.get(k) is not None and str(record[k]).strip()}
    if len(labels) > 1:
        raise ValueError("ledger_engine_mismatch")
    return next(iter(labels), None)


def _trade_quantity(trade: dict[str, Any], ledger: str | None) -> int | None:
    qty = trade.get("quantity")
    if qty is None:
        return 1 if ledger in ("spx_vertical", "pulse_t3") else None
    if isinstance(qty, str) and qty.isascii() and qty.isdecimal() and len(qty) <= 18:
        qty = int(qty)
    if isinstance(qty, float) and qty.is_integer():
        qty = int(qty)
    if type(qty) is not int or not 1 <= qty <= 2**63 - 1:
        raise ValueError("invalid_quantity")
    return qty


def _normalize_time_key(ledger: str | None, raw_pk: str) -> str:
    # Preserve opaque IDs. Only the two bucket-keyed ledgers encode an instant.
    if ledger == "gex_buyer":
        ticker, sep, stamp = raw_pk.partition(":")
        if not sep or not ticker:
            return raw_pk
        prefix = ticker + sep
    elif ledger == "spx_vertical":
        prefix, stamp = "", raw_pk
    else:
        return raw_pk
    try:
        moment = parse_ts_tz_strict(stamp)
    except (ValueError, OverflowError):
        return raw_pk
    return prefix + moment.astimezone(timezone.utc).isoformat()


def _canonical_trade_identity(
    trade: dict[str, Any],
    *,
    expected_ledger: str | None = None,
    fold_ledger: str | None = None,
) -> tuple[tuple[str, str] | None, str | None, bool, bool]:
    """Normalize (ledger, raw_pk) provenance, stripping only one known ledger prefix."""
    tid_raw = trade.get("trade_id") if trade.get("trade_id") is not None else trade.get("id")
    if tid_raw is None or isinstance(tid_raw, bool) or not str(tid_raw).strip():
        return None, "missing_trade_id", True, False
    if not isinstance(tid_raw, (str, int)):
        return None, "invalid_trade_id", False, False
    tid = str(tid_raw).strip()

    pfx_ledger: str | None = None
    raw_pk = tid
    if ":" in tid:
        cand_pfx, rest = tid.split(":", 1)
        norm_pfx = cand_pfx.strip().lower()
        if norm_pfx in LEDGER_SPECS:
            pfx_ledger = norm_pfx
            raw_pk = rest.strip()
            if not raw_pk or (":" in raw_pk and raw_pk.split(":", 1)[0].strip().lower() in LEDGER_SPECS):
                return None, "invalid_trade_id_prefix", False, False

    try:
        t_ledger = _ledger_declaration(trade)
    except ValueError:
        return None, "trade_ledger_engine_mismatch", False, False
    exp_l = str(expected_ledger).strip().lower() if (expected_ledger and str(expected_ledger).strip()) else None
    fld_l = str(fold_ledger).strip().lower() if (fold_ledger and str(fold_ledger).strip()) else None

    if pfx_ledger and t_ledger and pfx_ledger != t_ledger:
        return None, "trade_ledger_prefix_mismatch", False, False
    if pfx_ledger and fld_l and pfx_ledger != fld_l:
        return None, "trade_ledger_fold_mismatch", False, False
    if t_ledger and fld_l and t_ledger != fld_l:
        return None, "trade_ledger_fold_mismatch", False, False

    resolved_ledger = t_ledger or pfx_ledger or fld_l
    if exp_l is not None and resolved_ledger is not None and resolved_ledger != exp_l:
        return None, "trade_ledger_mismatch", False, False

    unverified = (exp_l is not None and resolved_ledger is None)
    canon_key = (resolved_ledger or exp_l or "", _normalize_time_key(resolved_ledger or exp_l, raw_pk))
    return canon_key, None, False, unverified


def evaluate_walkforward_folds(
    folds: list[dict[str, Any]],
    *,
    capital_usd: float = 5000.0,
    min_folds: int = 3,
    min_positive_ratio: float = 0.60,
    extra_slippage_per_contract_usd: float = 10.0,
    selection_rationale: str | None = None,
    expected_ledger: str | None = None,
    top_ledger: str | None = None,
) -> dict[str, Any]:
    """Validate genuine train->test walk-forward OOS folds with causal dates, frozen version, and trade costs."""
    def _fail(reason: str, summaries: list[dict[str, Any]] | None = None, *, diagnostic_only: bool = False) -> dict[str, Any]:
        return {
            "mode": "TRUE_WALKFORWARD_OOS",
            "n_folds": len(folds) if isinstance(folds, list) else 0,
            "min_folds_required": int(min_folds),
            "median_oos_sharpe_annual": None,
            "positive_fold_ratio": 0.0,
            "pooled_oos": None,
            "passed": False,
            "diagnostic_only": diagnostic_only,
            "error": reason,
            "folds": summaries or [],
        }

    if not isinstance(folds, list) or len(folds) < min_folds:
        return _fail("insufficient_folds")

    exp_l = str(expected_ledger).strip().lower() if (expected_ledger and str(expected_ledger).strip()) else None
    top_l = str(top_ledger).strip().lower() if (top_ledger and str(top_ledger).strip()) else None
    if exp_l is not None and top_l is not None and top_l != exp_l:
        return _fail("oos_ledger_mismatch")

    fold_summaries: list[dict[str, Any]] = []
    sharpes: list[float] = []
    pos_count = 0
    seen_test_dates: set[str] = set()
    seen_test_intervals: list[tuple[date, date]] = []
    seen_trade_ids: set[tuple[str, str]] = set()
    pooled_trades: list[dict[str, Any]] = []
    cohort_versions: set[str] = set()
    params_by_id: dict[str, str] = {}
    cohort_param_configs: set[tuple[str, str]] = set()
    cohort_rationales: list[str] = []
    top_rationale = str(selection_rationale or "").strip()
    has_unverified_ledger = False

    evidence_errors = []
    for idx, fold in enumerate(folds):
        if not isinstance(fold, dict):
            return _fail(f"fold_{idx + 1}_not_dict", fold_summaries)

        tr_s = _parse_iso_date(fold.get("train_start_date"))
        tr_e = _parse_iso_date(fold.get("train_end_date"))
        te_s = _parse_iso_date(fold.get("test_start_date"))
        te_e = _parse_iso_date(fold.get("test_end_date"))
        if not (tr_s and tr_e and te_s and te_e and tr_s <= tr_e < te_s <= te_e):
            return _fail(f"fold_{idx + 1}_invalid_or_leaky_train_test_dates", fold_summaries)

        for prev_s, prev_e in seen_test_intervals:
            if not (te_e < prev_s or te_s > prev_e):
                return _fail(f"fold_{idx + 1}_overlapping_test_windows", fold_summaries)
        seen_test_intervals.append((te_s, te_e))

        strat_ver = str(fold.get("strategy_version") or "").strip()
        params_id = str(fold.get("params_id") or "").strip()
        sel_params = fold.get("selected_params")
        fold_rationale = str(fold.get("selection_rationale") or top_rationale).strip()
        has_sel_params = isinstance(sel_params, dict) and len(sel_params) > 0
        if not strat_ver or (not params_id and not has_sel_params):
            return _fail(f"fold_{idx + 1}_missing_strategy_version_or_params_id", fold_summaries)
        canon_params = json.dumps(sel_params, sort_keys=True, ensure_ascii=False) if has_sel_params else ""
        if params_id and has_sel_params:
            prev_canon = params_by_id.get(params_id)
            if prev_canon is not None and prev_canon != canon_params:
                return _fail("conflicting_selected_params_for_params_id", fold_summaries)
            params_by_id[params_id] = canon_params
        cohort_versions.add(strat_ver)
        cohort_param_configs.add((params_id or "custom", canon_params))
        cohort_rationales.append(fold_rationale)

        try:
            fold_l = _ledger_declaration(fold) or top_l
        except ValueError:
            return _fail(f"fold_{idx + 1}_ledger_engine_mismatch", fold_summaries)
        if exp_l is not None and fold_l is not None and fold_l != exp_l:
            return _fail(f"fold_{idx + 1}_ledger_mismatch", fold_summaries)
        if top_l is not None and fold_l is not None and fold_l != top_l:
            return _fail(f"fold_{idx + 1}_ledger_mismatch", fold_summaries)

        t_trades = fold.get("test_trades")
        if not isinstance(t_trades, list) or not t_trades:
            return _fail(f"fold_{idx + 1}_test_trades_with_costs_required", fold_summaries)

        fold_dates: set[str] = set()
        clean_fold_trades: list[dict[str, Any]] = []
        for t in t_trades:
            if not isinstance(t, dict):
                return _fail(f"fold_{idx + 1}_invalid_trade_record", fold_summaries)
            canon_key, id_err, id_diag_only, id_unverified = _canonical_trade_identity(
                t, expected_ledger=exp_l, fold_ledger=fold_l
            )
            if id_err is not None or canon_key is None:
                return _fail(f"fold_{idx + 1}_{id_err or 'missing_trade_id'}", fold_summaries, diagnostic_only=id_diag_only)
            if id_unverified:
                has_unverified_ledger = True
            if canon_key in seen_trade_ids:
                return _fail(f"fold_{idx + 1}_duplicate_trade_id", fold_summaries)
            seen_trade_ids.add(canon_key)

            closed_at_raw = t.get("closed_at")
            closed_date_raw = t.get("closed_date_et")
            open_date = _parse_iso_date(t.get("session_date_et"))
            if closed_at_raw is None or not str(closed_at_raw).strip():
                return _fail(f"fold_{idx + 1}_missing_closed_at", fold_summaries, diagnostic_only=True)
            try:
                c_et = parse_ts_tz_strict(closed_at_raw).astimezone(ET)
            except ValueError:
                return _fail(f"fold_{idx + 1}_invalid_closed_at", fold_summaries)
            realized_d = c_et.date()
            if closed_date_raw is not None and str(closed_date_raw).strip():
                cd_explicit = _parse_iso_date(closed_date_raw)
                if cd_explicit is None or cd_explicit != realized_d:
                    return _fail(f"fold_{idx + 1}_closed_date_et_mismatch", fold_summaries)

            if not (te_s <= realized_d <= te_e):
                return _fail(f"fold_{idx + 1}_trade_outside_test_window", fold_summaries)
            if open_date is not None and realized_d < open_date:
                return _fail(f"fold_{idx + 1}_trade_closed_before_open", fold_summaries)

            if open_date is None:
                evidence_errors.append("missing_session_date")
            elif open_date < te_s:
                return _fail(f"fold_{idx+1}_entry_before_test_window", fold_summaries)
            if not is_nyse_trading_day(realized_d):
                evidence_errors.append("non_trading_day")
            pnl_raw = t.get("pnl_usd")
            fee_raw = t.get("fees_usd")
            try:
                qty = _trade_quantity(t, canon_key[0])
                if qty is None:
                    return _fail(f"fold_{idx + 1}_missing_quantity", fold_summaries, diagnostic_only=True)
                valid_cost = (
                    not isinstance(pnl_raw, bool) and math.isfinite(float(pnl_raw))
                    and not isinstance(fee_raw, bool) and math.isfinite(float(fee_raw))
                    and float(fee_raw) >= 0.0
                )
            except (TypeError, ValueError, OverflowError):
                valid_cost = False
            if not valid_cost:
                return _fail(f"fold_{idx + 1}_trade_missing_explicit_cost_or_invalid_numbers", fold_summaries)
            rd_iso = realized_d.isoformat()
            fold_dates.add(rd_iso)
            clean_fold_trades.append({**t, "closed_date_et": rd_iso, "quantity": qty})

        if fold_dates & seen_test_dates:
            return _fail(f"fold_{idx + 1}_overlapping_test_dates", fold_summaries)
        seen_test_dates.update(fold_dates)
        pooled_trades.extend(clean_fold_trades)

        daily = aggregate_daily_pnl(clean_fold_trades, capital_usd=capital_usd)
        rets = [r for _, _, r in daily]
        if len(rets) < 2:
            return _fail(f"fold_{idx + 1}_insufficient_test_days", fold_summaries)

        tail = trade_tail_and_cost_metrics(
            clean_fold_trades, extra_slippage_per_contract_usd=extra_slippage_per_contract_usd
        )
        mom = compute_moments(rets)
        sr_ann = float(mom["sr_annual"])
        net_pnl = float(tail["total_net_pnl_usd"])
        stressed_pnl = float(tail["stressed_net_pnl_usd"])

        fold_ok = sr_ann > 0.0 and net_pnl > 0.0 and stressed_pnl > 0.0
        sharpes.append(sr_ann)
        if fold_ok:
            pos_count += 1
        if len(fold_dates) < 10:
            evidence_errors.append("fold_under_10_days")
        fold_summaries.append({
            "days": len(fold_dates),
            "fold": fold.get("fold", idx + 1),
            "strategy_version": strat_ver,
            "params_id": params_id or "custom",
            "selection_rationale": fold_rationale or None,
            "train_window": f"{tr_s.isoformat()}..{tr_e.isoformat()}",
            "test_window": f"{te_s.isoformat()}..{te_e.isoformat()}",
            "valid": True,
            "oos_sharpe_annual": round(sr_ann, 3),
            "oos_net_pnl_usd": round(net_pnl, 2),
            "oos_fees_usd": round(float(tail["total_fees_usd"]), 2),
            "oos_stressed_pnl_usd": round(stressed_pnl, 2),
            "passed": fold_ok,
        })

    if len(cohort_versions) > 1:
        return _fail("mixed_strategy_version_in_cohort", fold_summaries)
    if len(cohort_param_configs) > 1 and not all(cohort_rationales):
        return _fail("mixed_params_id_without_selection_rationale", fold_summaries)

    pooled_tail = trade_tail_and_cost_metrics(
        pooled_trades, extra_slippage_per_contract_usd=extra_slippage_per_contract_usd
    )
    med_sr = round(statistics.median(sharpes), 3) if sharpes else None
    pos_ratio = round(pos_count / len(folds), 4) if folds else 0.0
    pooled_ok = (
        float(pooled_tail["total_net_pnl_usd"]) > 0.0
        and float(pooled_tail["stressed_net_pnl_usd"]) > 0.0
    )
    passed = (
        len(folds) >= min_folds
        and len(sharpes) == len(folds)
        and med_sr is not None
        and med_sr > 0.0
        and pos_ratio >= min_positive_ratio
        and pooled_ok
    )
    if passed and has_unverified_ledger:
        return _fail("unverified_trade_ledger", fold_summaries, diagnostic_only=True)
    if len(seen_test_dates) < 60 or len(folds) < 3:
        evidence_errors.append("insufficient_oos_days_or_folds")
    short = bool(evidence_errors)
    return {
        "error": evidence_errors[0] if short else None,
        "diagnostic_only": short and passed,
        "days": len(seen_test_dates),
        "t_eff": compute_moments([r for _, _, r in aggregate_daily_pnl(pooled_trades, capital_usd)])["t_eff"],
        "mode": "TRUE_WALKFORWARD_OOS",
        "n_folds": len(folds),
        "min_folds_required": int(min_folds),
        "median_oos_sharpe_annual": med_sr,
        "positive_fold_ratio": pos_ratio,
        "pooled_oos": pooled_tail,
        "passed": passed and not short,
        "folds": fold_summaries,
    }


def trade_tail_and_cost_metrics(
    trades: list[dict[str, Any]],
    extra_slippage_per_contract_usd: float = 10.0,
) -> dict[str, Any]:
    """Compute Profit Factor, CVaR_95, Max Drawdown, and stressed-cost Net PnL (never capping losses)."""
    n = len(trades)
    if n == 0:
        return {
            "closed_trades": 0,
            "win_rate_pct": None,
            "profit_factor": None,
            "total_net_pnl_usd": 0.0,
            "total_fees_usd": 0.0,
            "max_drawdown_usd": 0.0,
            "cvar_95_usd": None,
            "worst_trade_usd": None,
            "stressed_net_pnl_usd": 0.0,
        }
    pnls = [float(t["pnl_usd"]) for t in trades]
    fees = sum(float(t.get("fees_usd") or 0.0) for t in trades)
    try:
        qtys = [_trade_quantity(t, _ledger_declaration(t)) for t in trades]
    except ValueError:
        qtys = [None]

    wins = sum(1 for p in pnls if p > 0)
    gross_win = sum(p for p in pnls if p > 0)
    gross_loss = sum(-p for p in pnls if p < 0)
    if gross_loss > 0:
        pf: float | None = round(gross_win / gross_loss, 3)
    elif gross_win > 0:
        pf = 999.0
    else:
        pf = 0.0

    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for p in pnls:
        eq += p
        peak = max(peak, eq)
        max_dd = max(max_dd, peak - eq)

    sorted_pnls = sorted(pnls)
    tail_k = max(1, int(math.ceil(0.05 * n)))
    cvar_95 = statistics.mean(sorted_pnls[:tail_k])
    stressed_pnl = None if None in qtys else sum(
        p - extra_slippage_per_contract_usd * q for p, q in zip(pnls, qtys)
    )

    return {
        "closed_trades": n,
        "win_rate_pct": round(100.0 * wins / n, 2),
        "profit_factor": pf,
        "total_net_pnl_usd": round(sum(pnls), 2),
        "total_fees_usd": round(fees, 2),
        "max_drawdown_usd": round(max_dd, 2),
        "cvar_95_usd": round(cvar_95, 2),
        "worst_trade_usd": round(sorted_pnls[0], 2),
        "stressed_net_pnl_usd": round(stressed_pnl, 2) if stressed_pnl is not None else None,
    }


def _check_frozen_cohort(ledger, trades, folds, registry):
    """Require the complete held-out subset of one independently loaded ledger."""
    def evidence(t):
        key, error, _, unknown = _canonical_trade_identity(t, expected_ledger=ledger)
        if error or unknown:
            raise ValueError("identity")
        opened = parse_ts_tz_strict(t["opened_at"]).astimezone(ET)
        closed = parse_ts_tz_strict(t["closed_at"]).astimezone(ET)
        if (opened > closed or opened.date().isoformat() != t["session_date_et"]
                or not is_nyse_trading_day(opened.date()) or not is_nyse_trading_day(closed.date())
                or t.get("closed_date_et", closed.date().isoformat()) != closed.date().isoformat()):
            raise ValueError("timestamps")
        if not math.isfinite(float(t["fees_usd"])) or float(t["fees_usd"]) < 0:
            raise ValueError("fees")
        return key, (opened, closed, float(t["pnl_usd"]), float(t["fees_usd"]),
                     _trade_quantity(t, ledger), t["strategy_version"], t["params_hash"])

    try:
        main = dict(evidence(t) for t in trades)
        if len(main) != len(trades):
            return "duplicate_main_identity"
        cohort = {row[-2:] for row in main.values()}
        if len(cohort) != 1:
            return "mixed_main_versions_or_parameters"
        spec = next(iter(cohort))
        freeze = registry["frozen"].get(spec)
        if not freeze or any(r[0].date() <= freeze for r in main.values()):
            return "unregistered_or_pre_freeze"
        for f in folds:
            params = strategy_trials.fingerprint(f["selected_params"])
            if (f["strategy_version"], params) != spec:
                return "wrong_frozen_cohort"
            lo, hi = (date.fromisoformat(f[k]) for k in ("test_start_date", "test_end_date"))
            expected = {k: v for k, v in main.items() if lo <= v[1].date() <= hi}
            if dict(evidence(t) for t in f["test_trades"]) != expected:
                return "incomplete_or_mismatched_oos"
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return "unverified_provenance"
    return None


def evaluate_promotion_gate(
    ledger_name: str,
    trades: list[dict[str, Any]],
    *,
    capital_usd: float = 5000.0,
    n_trials: int = DEFAULT_PROMOTION_TRIALS,
    min_days: int = 60,
    extra_slippage_per_contract_usd: float = 10.0,
    oos_fold_results: dict[str, Any] | list[dict[str, Any]] | None = None,
    trials_db: Path | None = None,
) -> dict[str, Any]:
    """Run offline diagnostic audit plus strict true-OOS promotion gate (Doc 07 + Doc 09)."""
    registry = strategy_trials.family(ledger_name, trials_db)
    eff_trials = max(DEFAULT_PROMOTION_TRIALS, registry["count"], int(n_trials))
    min_days = max(60, min_days)
    extra_slippage_per_contract_usd = max(10.0, extra_slippage_per_contract_usd)
    main_error = None
    main_unverified = False
    normalized_trades = []
    for trade in trades:
        try:
            source = _ledger_declaration(trade)
            if trade.get("trade_id") is not None or trade.get("id") is not None:
                key, error, _, unverified = _canonical_trade_identity(trade, expected_ledger=ledger_name)
                if error:
                    raise ValueError(error)
                source = key[0] if not unverified else None
            if source is not None and source != ledger_name:
                raise ValueError("ledger_mismatch")
            qty = _trade_quantity(trade, ledger_name)
            main_unverified |= source is None or qty is None
            normalized_trades.append({**trade, "quantity": qty})
        except ValueError as exc:
            main_error = f"main_{exc}"
            break
    if main_error is None:
        trades = normalized_trades
    daily = aggregate_daily_pnl(trades, capital_usd=capital_usd)
    returns = [r for _, _, r in daily]
    dsr_stats = deflated_sharpe_ratio(returns, n_trials=eff_trials)
    cpcv_stats = cpcv_contiguous_oos(returns)
    tail_stats = trade_tail_and_cost_metrics(
        trades, extra_slippage_per_contract_usd=extra_slippage_per_contract_usd
    )

    if oos_fold_results is None:
        oos_eval: dict[str, Any] | None = None
    elif isinstance(oos_fold_results, list):
        oos_eval = evaluate_walkforward_folds(
            oos_fold_results,
            capital_usd=capital_usd,
            extra_slippage_per_contract_usd=extra_slippage_per_contract_usd,
            expected_ledger=ledger_name,
        )
    elif isinstance(oos_fold_results, dict) and isinstance(oos_fold_results.get("folds"), list):
        try:
            top_l = _ledger_declaration(oos_fold_results)
        except ValueError:
            oos_eval = {"mode": "TRUE_WALKFORWARD_OOS", "passed": False, "error": "oos_ledger_engine_mismatch"}
        else:
            oos_eval = evaluate_walkforward_folds(
                oos_fold_results["folds"],
                capital_usd=capital_usd,
                extra_slippage_per_contract_usd=extra_slippage_per_contract_usd,
                selection_rationale=oos_fold_results.get("selection_rationale"),
                expected_ledger=ledger_name,
                top_ledger=top_l,
            )
    else:
        oos_eval = {"mode": "UNVERIFIED_SUMMARY", "passed": False, "error": "verifiable_walkforward_folds_required"}

    t_days = int(dsr_stats["t_days"])
    pf = tail_stats["profit_factor"]
    cvar = tail_stats["cvar_95_usd"]
    med_oos = cpcv_stats["median_oos_sharpe_annual"]

    provenance_error = "no_verified_folds"
    if oos_eval and oos_eval.get("passed"):
        folds = oos_fold_results if isinstance(oos_fold_results, list) else oos_fold_results["folds"]
        provenance_error = _check_frozen_cohort(ledger_name, trades, folds, registry)
    gates = {
        "G8_TRIAL_HISTORY": registry["complete"],
        "G9_FROZEN_COHORT": provenance_error is None,
        "G0_MIN_DAYS": t_days >= min_days,
        "G1_POSITIVE_NET_AND_STRESSED": (
            tail_stats["total_net_pnl_usd"] > 0.0 and tail_stats["stressed_net_pnl_usd"] is not None
            and tail_stats["stressed_net_pnl_usd"] > 0.0
        ),
        "G2_PROFIT_FACTOR": pf is not None and pf >= 1.25,
        "G3_DSR": float(dsr_stats["dsr"]) >= 0.85,
        "G4_BLOCK_STABILITY": med_oos is not None and float(med_oos) > 0.0 and float(cpcv_stats["positive_oos_ratio"] or 0.0) >= 0.60,
        "G5_TAIL_CVAR": cvar is not None and abs(float(cvar)) <= 0.15 * float(capital_usd),
        "G7_MAIN_PROVENANCE_AND_QUANTITY": main_error is None and not main_unverified,
        "G6_TRUE_OOS_EVIDENCE": bool(oos_eval and oos_eval.get("mode") == "TRUE_WALKFORWARD_OOS" and oos_eval.get("passed") is True),
    }

    diag_ok = (
        gates["G0_MIN_DAYS"]
        and gates["G1_POSITIVE_NET_AND_STRESSED"]
        and gates["G2_PROFIT_FACTOR"]
        and gates["G3_DSR"]
        and gates["G4_BLOCK_STABILITY"]
        and gates["G5_TAIL_CVAR"]
    )
    if main_error:
        verdict = "REJECT_OVERFIT_OR_NEGATIVE"
    elif not gates["G0_MIN_DAYS"]:
        verdict = "INSUFFICIENT_SAMPLE"
    elif (tail_stats["stressed_net_pnl_usd"] is None
          and tail_stats["total_net_pnl_usd"] > 0
          and (oos_eval is None or oos_eval.get("passed") or oos_eval.get("diagnostic_only"))):
        verdict = "DIAGNOSTIC_ONLY_NO_OOS_PROOF"
    elif not diag_ok:
        verdict = "REJECT_OVERFIT_OR_NEGATIVE"
    elif gates["G6_TRUE_OOS_EVIDENCE"] and gates["G7_MAIN_PROVENANCE_AND_QUANTITY"]:
        verdict = ("PROMOTE_READY" if gates["G8_TRIAL_HISTORY"] and not provenance_error
                   else "DIAGNOSTIC_ONLY_NO_OOS_PROOF")
    elif oos_eval is None or oos_eval.get("mode") == "UNVERIFIED_SUMMARY" or oos_eval.get("diagnostic_only") or (main_unverified and oos_eval.get("passed")):
        verdict = "DIAGNOSTIC_ONLY_NO_OOS_PROOF"
    else:
        verdict = "REJECT_OVERFIT_OR_NEGATIVE"

    return {
        "ledger": ledger_name,
        "verdict": verdict,
        "trial_registry": {"count": registry["count"], "complete": registry["complete"]},
        "provenance_error": provenance_error,
        "main_input_error": main_error or ("unverified_ledger_or_quantity" if main_unverified else None),
        "capital_usd": float(capital_usd),
        "min_days_required": int(min_days),
        "gates": gates,
        "daily_stats": dsr_stats,
        "cpcv_oos": cpcv_stats,
        "block_stability": cpcv_stats,
        "true_oos": oos_eval,
        "trade_tail_and_cost": tail_stats,
    }


def _format_report(results: list[dict[str, Any]]) -> str:
    lines = ["=== Offline Anti-Overfitting & Promotion Gate Report (Doc 07 + Doc 09) ==="]
    for res in results:
        ds = res["daily_stats"]
        tc = res["trade_tail_and_cost"]
        cp = res.get("block_stability") or res["cpcv_oos"]
        lines.append(
            f"\n[{res['ledger']}] verdict={res['verdict']} "
            f"(days={ds['t_days']}/{res['min_days_required']}, t_eff={ds['t_eff']}, "
            f"trades={tc['closed_trades']}, trials={ds['n_trials']})"
        )
        if not res["trial_registry"]["complete"]:
            lines.append("  Trial history incomplete; diagnostic only.")
        stressed = tc["stressed_net_pnl_usd"]
        stress_text = f"${stressed:+.2f}" if stressed is not None else "unverified"
        lines.append(
            f"  PnL=${tc['total_net_pnl_usd']:+.2f} | StressedPnL={stress_text} | "
            f"Fees=${tc['total_fees_usd']:.2f} | PF={tc['profit_factor']} | MaxDD=${tc['max_drawdown_usd']:.2f} | "
            f"CVaR95={tc['cvar_95_usd']}"
        )
        lines.append(
            f"  SR_ann={ds['sr_annual']} | Skew={ds['skew']} | ExKurt={ds['excess_kurtosis']} | "
            f"PSR={ds['psr']} | DSR={ds['dsr']} | MinTRL_days={ds['min_trl_days']}"
        )
        lines.append(
            f"  BlockStability(splits={cp['n_splits']}): med_SR={cp['median_oos_sharpe_annual']} | "
            f"pos_ratio={cp['positive_oos_ratio']} | PBO_proxy={cp['pbo_proxy']}"
        )
        failed = [k for k, ok in res["gates"].items() if not ok]
        lines.append(f"  Failed gates: {', '.join(failed) if failed else 'NONE'}")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline anti-overfitting & DSR promotion gate evaluator")
    parser.add_argument("--ledger", choices=sorted(LEDGER_SPECS), help="single shadow ledger to audit")
    parser.add_argument("--all", action="store_true", help="audit all four shadow ledgers")
    parser.add_argument("--oos", type=Path, help="Walk-forward evidence JSON for one ledger")
    parser.add_argument("--db", help="override SQLite DB path when auditing a single --ledger")
    parser.add_argument("--trials", type=int, default=DEFAULT_PROMOTION_TRIALS, help="independent parameter trials tested (N)")
    parser.add_argument("--min-days", type=int, default=60, help="minimum trading days required")
    parser.add_argument("--extra-slippage", type=float, default=10.0, help="stressed slippage USD per contract")
    parser.add_argument("--json", action="store_true", help="output JSON instead of text report")
    args = parser.parse_args()

    if not args.all and not args.ledger:
        parser.error("specify --all or --ledger <name>")

    if args.all and args.oos:
        parser.error("--oos requires a single ledger")
    targets = sorted(LEDGER_SPECS) if args.all else [args.ledger]
    results = []
    for name in targets:
        spec = LEDGER_SPECS[name]
        db_override = Path(args.db) if (args.db and not args.all) else None
        trades = load_ledger_trades(name, db_path=db_override)
        results.append(
            evaluate_promotion_gate(
                name,
                trades,
                capital_usd=float(spec["capital_usd"]),
                n_trials=max(1, int(args.trials)),
                oos_fold_results=json.loads(args.oos.read_text()) if args.oos else None,
                min_days=max(2, int(args.min_days)),
                extra_slippage_per_contract_usd=max(0.0, float(args.extra_slippage)),
            )
        )

    if args.json:
        print(json.dumps(results if len(results) > 1 else results[0], ensure_ascii=False, indent=2))
    else:
        print(_format_report(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
