"""Independent trial registry for TD-031 equity research (isolated from root registry).

Implements V2.1 §7 canonical rational SHA-256 trial keys, duplicate-key rejection,
permanent retention of failed/abandoned variants, and conservative n_trials flooring.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction as F
from hashlib import sha256
import json
import re
from datetime import datetime, timedelta
import math
from pathlib import Path
from typing import Any

DEFAULT_REGISTRY_PATH = Path(__file__).with_name("trials.json")

REQUIRED_SPEC_KEYS = frozenset({
    "family",
    "strategy_version",
    "setups",
    "params",
    "universe_protocol",
    "execution_mode",
    "cost_model",
})
COUNTED_STATUSES = frozenset({"EVALUATED", "FAILED", "ABANDONED", "FROZEN"})
ALL_STATUSES = COUNTED_STATUSES | frozenset({"HYPOTHESIS"})


def _reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise ValueError(f"duplicate JSON key: {k!r}")
        out[k] = v
    return out


def _normalize_value(value: Any) -> Any:
    if isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+(?:/[0-9]+|[.][0-9]+)?", value):
        value = F(value)
    if isinstance(value, Decimal):
        value = F(value)
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        frac = F(value)
        return f"{frac.numerator}/{frac.denominator}"
    if isinstance(value, F):
        return f"{value.numerator}/{value.denominator}"
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"non-finite float in trial spec: {value!r}")
        frac = F(Decimal(str(value)))
        return f"{frac.numerator}/{frac.denominator}"
    if isinstance(value, (list, tuple)):
        return [_normalize_value(v) for v in value]
    if isinstance(value, (set, frozenset)):
        normed = [_normalize_value(v) for v in value]
        return sorted(normed, key=lambda x: json.dumps(x, sort_keys=True, separators=(",", ":")))
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k in sorted(value):
            if not isinstance(k, str):
                raise ValueError("trial spec dict keys must be strings")
            out[k] = _normalize_value(value[k])
        return out
    raise ValueError(f"unsupported value type in trial spec: {type(value).__name__}")


_FIELDS = {
    "params": set("""adr_min rs_top_pct prior_swing_min consol_min_days consol_max_days
        sma10_dist_max_adr pivot_pullback_max hl_segments contraction_days contraction_adr_ratio
        vol_pace_min stop_dist_max_adr risk_pct single_cap_pct overnight_cap_breach_pct
        overnight_cap_trim_target_pct daily_loss_lock_usd capital_usd scale_day exit_sma_len
        gap_pct open_vol_ratio neglect_r20 neglect_r63 risk_off_pct cutoff_minutes
        borrow_rate max_positions gross_cap_pct max_hold_days""".split()),
    "universe_protocol": set("""min_price min_price_usd min_dollar_vol_20 min_adr_pct_20
        min_warmup_days qqq_ema_warmup_days feed""".split()),
    "cost_model": {"std_bps", "stress_bps", "bps", "fee_profile_id", "fee_per_share"},
}


def _validated_fields(name, values):
    if not isinstance(values, dict) or not values or values.keys() - _FIELDS[name]:
        raise ValueError(f"invalid or unknown fields in {name}")
    result = {}
    for key, value in values.items():
        if key in ("feed", "fee_profile_id"):
            if not isinstance(value, str) or not value or value != value.strip():
                raise ValueError("invalid protocol identifier")
            result[key] = value
            continue
        if type(value) not in (str, float, int, Decimal, F):
            raise ValueError("numeric trial field required")
        normalized = _normalize_value(value)
        if not re.fullmatch(r"-?[0-9]+/[1-9][0-9]*", normalized):
            raise ValueError("invalid numeric trial field")
        result[key] = normalized
    return result


def canonical_trial_key(spec: dict[str, Any]) -> str:
    """Compute SHA-256 hex digest over normalized canonical trial specification."""
    if not isinstance(spec, dict):
        raise ValueError("trial spec must be a dict")
    keys = set(spec.keys())
    if keys != REQUIRED_SPEC_KEYS:
        missing = sorted(REQUIRED_SPEC_KEYS - keys)
        extra = sorted(keys - REQUIRED_SPEC_KEYS)
        raise ValueError(f"invalid trial spec keys: missing={missing} extra={extra}")
    setups = spec["setups"]
    if not isinstance(setups, (list, tuple, set, frozenset)) or not setups:
        raise ValueError("setups must be a non-empty collection")
    if any(not isinstance(s, str) or not s for s in setups):
        raise ValueError("setup names must be non-empty strings")
    if not isinstance(spec["params"], dict) or not spec["params"]:
        raise ValueError("params must be a non-empty dict")

    if any(not isinstance(spec[k], str) or not spec[k].strip()
           for k in ("family", "strategy_version", "execution_mode")):
        raise ValueError("invalid trial identity")
    normalized = {
        "family": str(spec["family"]),
        "strategy_version": str(spec["strategy_version"]),
        "setups": sorted(set(setups)),
        "params": _validated_fields("params", spec["params"]),
        "universe_protocol": _validated_fields("universe_protocol", spec["universe_protocol"]),
        "execution_mode": str(spec["execution_mode"]),
        "cost_model": _validated_fields("cost_model", spec["cost_model"]),
    }
    raw = json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class TrialRegistry:
    path: Path
    doc: dict[str, Any]

    @classmethod
    def load(cls, path: Path | str = DEFAULT_REGISTRY_PATH) -> "TrialRegistry":
        p = Path(path)
        doc = json.loads(p.read_text(encoding="utf-8"), object_pairs_hook=_reject_duplicates, parse_float=Decimal)
        if doc.get("schema") != 1 or not isinstance(doc.get("families"), dict):
            raise ValueError("invalid equity trial registry schema")
        return cls(p, doc)

    def family_summary(self, family: str, *, manual_floor: int = 4) -> dict[str, Any]:
        row = self.doc["families"].get(family)
        if not isinstance(row, dict):
            return {
                "family": family,
                "distinct_count": 0,
                "hypothesis_count": 0,
                "effective_trials": max(4, int(manual_floor)),
                "complete": False,
                "status_counts": {},
                "trial_keys": [],
            }
        complete = row.get("complete") is True
        entries = row.get("entries", [])
        if not isinstance(entries, list):
            raise ValueError("entries must be a list")
        counted_keys: set[str] = set()
        hypothesis_keys: set[str] = set()
        status_counts: dict[str, int] = {}
        for entry in entries:
            if not isinstance(entry, dict):
                raise ValueError("trial entry must be a dict")
            status = entry.get("status")
            if status not in ALL_STATUSES:
                raise ValueError(f"unknown trial status: {status!r}")
            spec = entry.get("spec")
            tkey = canonical_trial_key(spec)
            if spec["family"] != family:
                raise ValueError("trial family mismatch")
            if status == "FROZEN" and entry.get("frozen_at_utc"):
                stamp = datetime.fromisoformat(entry["frozen_at_utc"])
                if stamp.utcoffset() != timedelta(0):
                    raise ValueError("expected UTC freeze timestamp")
            if entry.get("trial_key") is not None and entry["trial_key"] != tkey:
                raise ValueError("trial_key mismatch with spec")
            status_counts[status] = status_counts.get(status, 0) + 1
            if status in COUNTED_STATUSES:
                counted_keys.add(tkey)
                if status == "FROZEN" and not entry.get("frozen_at_utc"):
                    complete = False
            else:
                hypothesis_keys.add(tkey)

        distinct = len(counted_keys)
        eff = max(4, distinct, int(manual_floor))
        return {
            "family": family,
            "distinct_count": distinct,
            "hypothesis_count": len(hypothesis_keys - counted_keys),
            "effective_trials": eff,
            "complete": bool(complete and distinct > 0),
            "status_counts": dict(sorted(status_counts.items())),
            "trial_keys": sorted(counted_keys),
        }
