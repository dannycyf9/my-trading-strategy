"""Offline, read-only Flow MAIN comparison of Nightwatch Contour v0.1.0 features.

Never imported by live monitors. Makes zero network calls and never modifies
ledgers or strategy parameters. Stage 1 diagnostic only; promotion_ready=False.

Part 1 adapts the pure static heatmap rules from Nightwatch-GEX/nightwatch-contour
v0.1.0 (Copyright 2026 Nightwatch Labs, LLC, licensed under Apache-2.0):
https://github.com/Nightwatch-GEX/nightwatch-contour
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import median
from typing import Any, Literal

import flow_entry_review as entry
import flow_evidence
import flow_spread_review as spread
from flow_strategy import FlowConfig, KNOWN_STRATEGY_VERSIONS, classify_gex_3d, validate_completed_heatmap_payload
from optimization_eval import RESERVE, SLEEVE
from research_archive import _content_hash

VERSION = "flow-contour-v2.2"
CACHE_SOURCES = frozenset({"gex_buyer", "flow_monitor", "pulse_ui", "spx_monitor"})
ARMS = {
    "A0": "原入场",
    "B": "价差 ≤3.5%",
    "C1": "Contour 去减分",
    "C2": "Contour 去阻滞",
    "BC2": "价差＋去阻滞",
}
STRESS_USD_PER_CONTRACT = 10

# ---------------------------------------------------------------------------
# Part 1: Offline adaptation of Nightwatch-GEX/nightwatch-contour v0.1.0 (Apache-2.0)
# ---------------------------------------------------------------------------

MATERIAL = 0.25
STRONG = 0.50
BAND_PCT = 0.05
MIN_RUN = 3

Cells = dict[tuple[float, date], float]


@dataclass(frozen=True)
class StrikeRow:
    strike: float
    net_gex: float
    strength: float


@dataclass(frozen=True)
class Level:
    strike: float
    net_gex: float
    position: str


@dataclass(frozen=True)
class KeyLevels:
    dominant_wall: Level | None
    peak_positive_gex: Level | None


@dataclass(frozen=True)
class Formation:
    name: str
    position: str | None = None
    also_present: tuple[str, ...] = ()


@dataclass(frozen=True)
class PathAnalysis:
    path_gex: float
    mirror_gex: float
    strike_count: int
    mirror_strike_count: int

    @property
    def thick(self) -> bool | None:
        if not self.strike_count or not self.mirror_strike_count:
            return None
        return self.path_gex > self.mirror_gex


@dataclass(frozen=True)
class HeatmapAnalysis:
    ticker: str | None
    session_date_et: str
    spot: float
    generated_at: str | None
    skipped_cells: int
    formation: str
    formation_position: str | None
    also_present: tuple[str, ...]
    key_levels: KeyLevels
    direction: str | None
    strike: float | None
    expiration: str | None
    path: PathAnalysis | None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if self.path is not None:
            data["path"]["thick"] = self.path.thick
        return data


@dataclass(frozen=True)
class StructuralScore:
    score: Literal[-1, 0, 1]
    reasons: tuple[str, ...] = ()

    @property
    def status(self) -> str:
        return {-1: "penalty", 0: "neutral", 1: "boost"}[self.score]

    def __str__(self) -> str:
        points = f"{self.score:+d}" if self.score else "0"
        return f"{points}  {self.status.upper()}"

    def to_dict(self) -> dict[str, Any]:
        return {"status": self.status, "score": self.score, "reasons": list(self.reasons)}


def _aggregate(cells: Cells, after: date | None = None) -> dict[float, float]:
    totals: dict[float, float] = defaultdict(float)
    for (strike, expiration), net in cells.items():
        if after is None or expiration > after:
            totals[strike] += net
            if not math.isfinite(totals[strike]):
                raise ValueError("invalid_strike_sum")
    return dict(totals)


def build_strike_profile(cells: Cells) -> list[StrikeRow]:
    """Sum across all expirations, including same-day contracts, before normalizing."""
    totals = _aggregate(cells)
    peak = max(map(abs, totals.values()), default=0)
    return [
        StrikeRow(strike, net, abs(net) / peak if peak else 0.0)
        for strike, net in sorted(totals.items())
    ]


def infer_strike_spacing(profile: list[StrikeRow]) -> float:
    gaps = Counter(round(b.strike - a.strike, 4) for a, b in zip(profile, profile[1:]))
    gaps.pop(0, None)
    return gaps.most_common(1)[0][0] if gaps else 0.0


def identify_key_levels(cells: Cells, session: date, spot: float) -> KeyLevels:
    """Rank signed sums by strike, excluding expirations on or before the session."""
    totals = _aggregate(cells, after=session)
    if not any(totals.values()):
        return KeyLevels(None, None)

    def level(strike: float) -> Level:
        position = "above" if strike > spot else "below" if strike < spot else "at_spot"
        return Level(strike, totals[strike], position)

    dominant = max(totals, key=lambda k: (abs(totals[k]), -k))
    positive = max(totals, key=lambda k: (totals[k], -k))
    return KeyLevels(level(dominant), level(positive) if totals[positive] > 0 else None)


def _speed_bump(band: list[StrikeRow], spot: float, spacing: float) -> str | None:
    runs: list[list[float]] = []
    run: list[float] = []
    for row in band:
        if row.net_gex <= 0 or row.strength < MATERIAL:
            run = []
            continue
        if not run or row.strike - run[-1] > spacing * (1 + 1e-9):
            run = []
            runs.append(run)
        run.append(row.strike)

    def priority(r: list[float]) -> tuple[bool, int, float]:
        distance = max(r[0] - spot, spot - r[-1], 0.0)
        return distance > 0, -len(r), distance

    best = min((r for r in runs if len(r) >= MIN_RUN), key=priority, default=None)
    if not best:
        return None
    if best[0] <= spot <= best[-1]:
        return "contains_spot"
    return "above" if best[0] > spot else "below"


def _range_bound(band: list[StrikeRow], spot: float) -> bool:
    def strongest(rows: Any) -> StrikeRow | None:
        return max(rows, key=lambda r: (r.strength, -abs(r.strike - spot)), default=None)

    low = strongest(r for r in band if r.strike < spot)
    high = strongest(r for r in band if r.strike > spot)
    if not low or not high or min(low.strength, high.strength) < STRONG:
        return False
    return all(row.strength < MATERIAL for row in band if low.strike < row.strike < high.strike)


def classify_formation(profile: list[StrikeRow], spot: float) -> Formation:
    """Select a primary pattern and report other matches in detector order."""
    band = [r for r in profile if spot * (1 - BAND_PCT) <= r.strike <= spot * (1 + BAND_PCT)]
    if not band:
        return Formation("out_of_band")

    bump = _speed_bump(band, spot, infer_strike_spacing(profile))
    above = max((r.strength for r in band if r.strike > spot and r.net_gex > 0), default=0)
    below = max((r.strength for r in band if r.strike < spot and r.net_gex > 0), default=0)

    matches: list[tuple[int, str, str | None]] = []
    if bump:
        matches.append((1 if bump == "contains_spot" else 4, "speed_bump", bump))
    if _range_bound(band, spot):
        matches.append((2, "range_bound", None))
    if above >= STRONG and below < MATERIAL:
        matches.append((3, "cliff", "above"))
    elif below >= STRONG and above < MATERIAL:
        matches.append((3, "springboard", "below"))

    if not matches:
        return Formation("unstructured")
    _, primary, position = min(matches)
    others = tuple(name for _, name, _ in matches if name != primary)
    return Formation(primary, position, others)


def analyze_path(
    cells: Cells, session: date, spot: float, direction: str, strike: float, expiration: date
) -> PathAnalysis | None:
    """Compare signed sums in equal-width windows. Spot belongs to the mirror."""
    width = abs(strike - spot)
    path = mirror = 0.0
    strikes: set[float] = set()
    mirrors: set[float] = set()
    has_expiration = False
    for (k, exp), net in cells.items():
        if not session < exp <= expiration:
            continue
        has_expiration = True
        if direction == "call":
            on_path = spot < k <= strike
            on_mirror = spot - width <= k <= spot
        else:
            on_path = strike <= k < spot
            on_mirror = spot <= k <= spot + width
        if on_path:
            path += net
            strikes.add(k)
        elif on_mirror:
            mirror += net
            mirrors.add(k)
    if not has_expiration:
        return None
    # A sum over an empty Top-node window cannot establish relative thickness.
    if not math.isfinite(path) or not math.isfinite(mirror):
        raise ValueError("invalid_path_sum")
    return PathAnalysis(path, mirror, len(strikes), len(mirrors))


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value))
    except ValueError as exc:
        raise ValueError("Expected a date in YYYY-MM-DD format.") from exc


def _read_cells(rows: Any) -> tuple[Cells, int]:
    if not isinstance(rows, list):
        raise ValueError("Expected a list of heatmap cells.")
    cells: Cells = {}
    skipped = 0
    for row in rows:
        if not isinstance(row, dict):
            skipped += 1
            continue
        strike = _number(row.get("strike_usd"))
        net = _number(row.get("net_dealer_gex_usd"))
        try:
            expiration = _date(row.get("expiration"))
        except ValueError:
            skipped += 1
            continue
        if strike is None or strike <= 0 or net is None:
            skipped += 1
            continue
        if (strike, expiration) in cells:
            raise ValueError("duplicate_cell")
        cells[strike, expiration] = net
    if not cells:
        raise ValueError("The snapshot contains no valid cells.")
    return cells, skipped


def analyze_heatmap(
    snapshot: dict[str, Any],
    *,
    direction: str | None = None,
    strike: float | None = None,
    expiration: str | date | None = None,
) -> HeatmapAnalysis:
    """Describe a grid, optionally measuring the path of one call or put."""
    if not isinstance(snapshot, dict):
        raise ValueError("Expected a snapshot object.")
    data = snapshot.get("data", snapshot)
    if not isinstance(data, dict):
        raise ValueError("Missing snapshot data.")
    spot = _number(data.get("spot_usd"))
    if spot is None or spot <= 0:
        raise ValueError("spot_usd must be a positive finite number.")
    session = _date(data.get("session_date_et"))
    cells, skipped = _read_cells(data.get("cells"))
    if skipped or any(exp < session for _, exp in cells):
        raise ValueError("invalid_snapshot_cells")
    profile = build_strike_profile(cells)
    formation = classify_formation(profile, spot)
    levels = identify_key_levels(cells, session, spot)

    path = expiry = None
    norm_dir: str | None = None
    norm_strike: float | None = None
    if any(x is not None for x in (direction, strike, expiration)):
        if not isinstance(direction, str) or direction.strip().lower() not in ("call", "put"):
            raise ValueError("Provide direction (call or put), strike and expiration together.")
        norm_dir = direction.strip().lower()
        norm_strike = _number(strike)
        if norm_strike is None or norm_strike <= 0:
            raise ValueError("Contract strike must be a positive finite number.")
        expiry = _date(expiration)
        if expiry < session:
            raise ValueError("Contract expiration precedes the snapshot session.")
        path = analyze_path(cells, session, spot, norm_dir, norm_strike, expiry)

    generated = data.get("generated_at")
    if not isinstance(generated, str):
        generated = None
    ticker = data.get("ticker")
    return HeatmapAnalysis(
        ticker=ticker if isinstance(ticker, str) else None,
        session_date_et=session.isoformat(),
        spot=spot,
        generated_at=generated,
        skipped_cells=skipped,
        formation=formation.name,
        formation_position=formation.position,
        also_present=formation.also_present,
        key_levels=levels,
        direction=norm_dir,
        strike=norm_strike,
        expiration=expiry.isoformat() if expiry else None,
        path=path,
    )


def assess_structure(result: HeatmapAnalysis) -> StructuralScore | None:
    """Return one score per contract, or None if the required observations are missing."""
    if result.direction is None:
        return None

    formation = result.formation
    wall = result.key_levels.dominant_wall
    negative_below = wall is not None and wall.net_gex < 0 and wall.strike <= result.spot
    reasons: list[str] = []

    if result.direction == "call":
        path = result.path
        if path is None or path.thick is None:
            return None
        if path.thick:
            if formation == "cliff":
                reasons.append("cliff")
            if negative_below:
                reasons.append("negative_wall_at_or_below_spot")
            if reasons:
                return StructuralScore(-1, ("thick_path", *reasons))
        else:
            peak = result.key_levels.peak_positive_gex
            if formation == "springboard" and peak and peak.position == "above":
                return StructuralScore(1, ("springboard", "peak_positive_gex_above_spot", "thin_path"))
    else:
        if formation == "speed_bump":
            reasons.append("speed_bump")
        if wall and wall.net_gex > 0 and wall.strike > result.spot:
            reasons.append("positive_wall_above_spot")
        if reasons:
            return StructuralScore(-1, tuple(reasons))
        if wall is None:
            return None
        if formation != "out_of_band" and negative_below:
            return StructuralScore(1, ("no_primary_speed_bump", "negative_wall_at_or_below_spot"))

    return None if formation == "out_of_band" else StructuralScore(0)


# ---------------------------------------------------------------------------
# Part 2: Historical inference and parity verification
# ---------------------------------------------------------------------------


def _utc(raw: Any) -> datetime | None:
    dt = entry._instant(raw)
    return dt.astimezone(timezone.utc) if dt is not None else None


def _parity_match(gex: Any, raw: dict[str, Any]) -> bool:
    if not gex.ok or raw.get("gex_ok") != 1 or "anchor_room_pct" not in raw:
        return False
    got = (
        gex.structure,
        gex.dom_sign,
        gex.dom_side,
        gex.path_density_label,
        gex.score,
        gex.anchor_permission,
    )
    expected = (
        raw.get("gex_structure"),
        raw.get("gex_dom_sign"),
        raw.get("gex_dom_side"),
        raw.get("gex_path_density"),
        raw.get("gex_score"),
        raw.get("anchor_permission"),
    )
    if got != expected:
        return False
    a = gex.anchor_room_pct
    b = raw.get("anchor_room_pct")
    if a is None or b is None:
        return a is None and b is None
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) for v in (a, b)):
        return False
    return abs(float(a) - float(b)) <= 1e-6


def _archive_evidence(archive, ticker, bucket, payload, opened_utc):
    """A matching receipt proves availability to the archivist, not use by Flow."""
    if archive is None:
        return "no_index"
    key = f"gex_heatmap_5m:{ticker}:{bucket.isoformat()}"
    versions = archive.execute(
        "SELECT content_hash, received_at_utc FROM records "
        "WHERE record_key=? AND dataset='gex_heatmap_5m'", (key,)
    ).fetchall()
    if not versions:
        return "missing"
    digest = _content_hash(payload)
    visible = set()
    late_match = False
    for checksum, stamp in versions:
        received = _utc(stamp)
        if not checksum or received is None or received < bucket + timedelta(minutes=5):
            raise ValueError("invalid_archive_receipt")
        if received <= opened_utc:
            visible.add(checksum)
        elif checksum == digest:
            late_match = True
    # Without a decision-bound version we cannot resolve multiple visible contents.
    # Revisions received after entry cannot invalidate a previously visible match.
    if len(visible) > 1:
        return "revision_conflict"
    if visible:
        return "received" if digest in visible else "different_content"
    return "late" if late_match else "missing"


def _path_reason(a: HeatmapAnalysis) -> str:
    if a.path is None:
        return "no_eligible_expiry"
    if a.strike == a.spot:
        return "zero_width"
    if _moneyness(a) == "ITM":
        return "itm"
    if not a.path.strike_count:
        return "no_observed_path_strike"
    if not a.path.mirror_strike_count:
        return "no_observed_mirror_strike"
    return "observed"


def _moneyness(a: HeatmapAnalysis) -> str:
    if a.spot == a.strike:
        return "ATM"
    return "ITM" if (a.strike < a.spot) == (a.direction == "call") else "OTM"


def _classification(a, score):
    # Compare every discrete feature used for allocation or descriptive slicing.
    return (a.formation, a.formation_position, a.also_present, _path_bucket(a),
            _path_reason(a), _moneyness(a), _dominant_wall_bucket(a), score)


def _resolve_causal_snapshot(cache_db, raw, opened_et, cfg, archive=None, audit=None, reader=None):
    """Use the exact archived input when bound. Only legacy rows use cache inference."""
    opened_utc = opened_et.astimezone(timezone.utc)
    ticker = str(raw.get("ticker") or "").strip().upper()
    session = raw["session_date_et"]
    right = str(raw.get("right") or "").strip().upper()
    direction = _direction(right)
    strike = _number(raw.get("strike_usd"))
    if not ticker or strike is None or strike <= 0:
        raise ValueError("invalid_contract_fields")
    if raw.get("gex_ok") != 1:
        raise ValueError("invalid_ledger_gex")

    bound = reader.resolve(raw) if reader else None
    if bound:
        payload, ref = bound
        source = ref["source"]
        origin = source.removeprefix("shared:")
        if (origin not in CACHE_SOURCES | {"market_monitor"}
                or (origin in {"spx_monitor", "market_monitor"} and ticker != "SPX")):
            raise ValueError("unknown_snapshot_source")
        bucket = _utc(ref["bucket_at"])
        received = _utc(ref["received_at_utc"])
        ok, _, ts = validate_completed_heatmap_payload(
            payload, expected_ticker=ticker, session_date_et=session,
            now_et=received, max_lag_min=cfg.max_heatmap_lag_min)
        if (not ok or _utc(ts) != bucket or bucket.minute % 5 or bucket.second or bucket.microsecond
                or opened_utc - bucket > timedelta(minutes=cfg.max_heatmap_lag_min)):
            raise ValueError("invalid_bound_snapshot")
        if audit is not None:
            audit[source, "bound"] += 1
        gex = classify_gex_3d(payload, right=right, strike=strike, expiration=raw["expiration"],
                              dte=raw["dte_at_open"], now_et=opened_et, cfg=cfg,
                              expected_ticker=ticker, session_date_et=session)
        if not _parity_match(gex, raw):
            raise ValueError("snapshot_parity_mismatch")
        # Flow accepts a payload without a session label when its explicit bucket
        # proves the ET date. Supply that verified day to Contour on a copy only.
        data = payload.get("data", payload)
        if "session_date_et" not in data:
            payload = {"data": dict(data, session_date_et=session)}
        analysis = analyze_heatmap(payload, direction=direction, strike=strike, expiration=raw["expiration"])
        return analysis, assess_structure(analysis), dict(
            bucket_at=ref["bucket_at"], source=source, archive_evidence="bound",
            cache_lag_fallback=False, candidate_count=1, match_count=1)

    if cache_db is None:
        raise ValueError("snapshot_cache_missing")
    candidates = []
    for c in cache_db.execute(
        "SELECT bucket_at, fetched_at_utc, source, payload_json FROM completed_snapshots "
        "WHERE session_date_et=? AND ticker=?", (session, ticker)
    ):
        bucket = _utc(c["bucket_at"])
        if bucket is None:
            raise ValueError("invalid_cache_bucket")
        if not timedelta(minutes=5) <= opened_utc - bucket <= timedelta(minutes=cfg.max_heatmap_lag_min):
            continue
        fetched = _utc(c["fetched_at_utc"])
        if fetched is None or fetched < bucket + timedelta(minutes=5):
            raise ValueError("invalid_cache_time")
        if fetched > opened_utc:
            continue
        if bucket.minute % 5 or bucket.second or bucket.microsecond:
            raise ValueError("unaligned_cache_bucket")
        candidates.append((bucket, c))

    matches = []
    late = unverified = 0
    for idx, (bucket, c) in enumerate(sorted(candidates, key=lambda item: item[0], reverse=True)):
        try:
            payload = json.loads(c["payload_json"])
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid_snapshot_json") from exc
        ok, _, ts = validate_completed_heatmap_payload(
            payload, expected_ticker=ticker, session_date_et=session,
            now_et=opened_et, max_lag_min=cfg.max_heatmap_lag_min,
        )
        if not ok or _utc(ts) != bucket:
            raise ValueError("invalid_snapshot_metadata")
        data = payload.get("data", payload)
        if data.get("generated_at") and _utc(data["generated_at"]) > _utc(c["fetched_at_utc"]):
            raise ValueError("snapshot_generated_after_cache_time")
        source = str(c["source"] or "").strip().lower()
        if not source:
            raise ValueError("missing_snapshot_source")
        if source not in CACHE_SOURCES or (source == "spx_monitor" and ticker != "SPX"):
            raise ValueError("unknown_snapshot_source")
        evidence = _archive_evidence(archive, ticker, bucket, payload, opened_utc)
        if audit is not None:
            audit[source, evidence] += 1
        if evidence == "revision_conflict":
            raise ValueError("snapshot_revision_conflict")
        # The archive is produced by gex_buyer. A later copy from that engine
        # cannot establish when an independent Flow REST response was visible.
        if source == "gex_buyer":
            if evidence == "late":
                late += 1
                continue
            if evidence == "different_content":
                raise ValueError("snapshot_hash_mismatch")
            if evidence != "received":
                unverified += 1
                continue
        analysis = analyze_heatmap(payload, direction=direction, strike=strike,
                                   expiration=raw["expiration"])
        gex = classify_gex_3d(
            payload, right=right, strike=strike, expiration=raw["expiration"],
            dte=raw["dte_at_open"], now_et=opened_et, cfg=cfg,
            expected_ticker=ticker, session_date_et=session,
        )
        if not _parity_match(gex, raw):
            continue
        score = assess_structure(analysis)
        matches.append((analysis, score, dict(
            bucket_at=bucket.isoformat(), source=source, archive_evidence=evidence,
            cache_lag_fallback=idx > 0, candidate_count=len(candidates),
        )))

    if not matches:
        if late:
            raise ValueError("snapshot_late_receipt")
        if unverified:
            raise ValueError("snapshot_gex_receipt_missing")
        raise ValueError("snapshot_parity_mismatch" if candidates else "snapshot_missing")
    if len({_classification(a, score) for a, score, _ in matches}) > 1:
        raise ValueError("snapshot_ambiguous_features")
    analysis, score, meta = matches[0]
    meta.update(match_count=len(matches))
    return analysis, score, meta


# ---------------------------------------------------------------------------
# Part 3: Exploratory arms, capital-path replay, controls, and slices
# ---------------------------------------------------------------------------


def _direction(right: str) -> str:
    if right == "C":
        return "call"
    if right == "P":
        return "put"
    raise ValueError("invalid_right")


def _dominant_wall_bucket(analysis: HeatmapAnalysis) -> str:
    wall = analysis.key_levels.dominant_wall
    if wall is None or wall.net_gex == 0:
        return "none"
    sign = "pos" if wall.net_gex > 0 else "neg"
    side = "above" if wall.position == "above" else "below_or_at"
    return f"{sign}_{side}"


def _path_bucket(analysis: HeatmapAnalysis) -> str:
    if analysis.path is None or analysis.path.thick is None:
        return "none"
    return "thick" if analysis.path.thick else "thin"


def _score_bucket(score_obj: StructuralScore | None) -> str:
    if score_obj is None:
        return "none"
    return f"{score_obj.score:+d}" if score_obj.score else "0"


def classify_arms(
    ask: float,
    bid: float,
    analysis: HeatmapAnalysis,
    score_obj: StructuralScore | None,
) -> dict[str, bool]:
    """Entry-only arm classification. No outcome or exit data is used."""
    narrow = spread.is_narrow(ask, bid)
    c1 = score_obj is None or score_obj.score != -1
    thick_call = analysis.direction == "call" and _path_bucket(analysis) == "thick"
    c2 = analysis.formation != "speed_bump" and not thick_call
    return {
        "A0": True,
        "B": narrow,
        "C1": c1,
        "C2": c2,
        "BC2": narrow and c2,
    }


def _row(raw, cutoff, cache_db, cfg, archive=None, audit=None, reader=None):
    row = spread.review_row(raw, cutoff)
    evidence = Counter()
    try:
        a, score, meta = _resolve_causal_snapshot(cache_db, raw, row["opened"], cfg, archive, evidence, reader)
    finally:
        if audit is not None:
            audit.update(evidence)
    meta["candidate_evidence"] = evidence
    ask, bid = raw["entry_ask_usd"], raw["entry_bid_usd"]
    row.update(
        keep=classify_arms(ask, bid, a, score),
        direction=a.direction, dte=raw["dte_at_open"], moneyness=_moneyness(a),
        spread_pct=200 * ((ask - bid) / (ask + bid)),
        legacy_gex_structure=raw["gex_structure"], contour_formation=a.formation,
        contour_score=score.score if score is not None else None,
        contour_score_bucket=_score_bucket(score), path_bucket=_path_bucket(a),
        path_reason=_path_reason(a), dominant_wall_bucket=_dominant_wall_bucket(a),
        snapshot=meta,
    )
    return row


def _quality(rows, audit=None):
    snapshots = [r["snapshot"] for r in rows]
    bound = sum(s["archive_evidence"] == "bound" for s in snapshots)
    unconfirmed = Counter(s["source"] for s in snapshots if s["archive_evidence"] not in ("received", "bound"))
    # Ledger-level candidate counts include failed rows. In the accepted subset
    # only count rejections encountered while resolving those accepted entries.
    candidates = defaultdict(dict)
    if audit is None:
        audit = Counter()
        for snapshot in snapshots:
            audit.update(snapshot["candidate_evidence"])
    for (source, evidence), count in audit.items():
        candidates[source][evidence] = count
    return dict(
        checked=len(rows), over_5s=sum(r["slow"] for r in rows),
        overnight=sum(r["opened"].date() != r["closed"].date() for r in rows),
        cache_lag_fallback=sum(s["cache_lag_fallback"] for s in snapshots),
        snapshot_audit=dict(
            binding="inferred" if not bound else "exact" if bound == len(rows) else "mixed",
            exact=bound, inferred=len(rows) - bound,
            candidate_counts=dict(Counter(str(s["candidate_count"]) for s in snapshots)),
            match_counts=dict(Counter(str(s["match_count"]) for s in snapshots)),
            multiple_matches=sum(s["match_count"] > 1 for s in snapshots),
            late_rejected=audit["gex_buyer", "late"],
            candidate_evidence_by_source=dict(candidates),
            archive_evidence=dict(Counter(s["archive_evidence"] for s in snapshots)),
            unconfirmed=sum(unconfirmed.values()), unconfirmed_by_source=dict(unconfirmed),
        ),
    )


def _profile(rows):
    return dict(
        **_summarize_bucket(rows),
        moneyness=dict(Counter(r["moneyness"] for r in rows)),
        median_dte=median(r["dte"] for r in rows) if rows else None,
        median_spread_pct=round(median(r["spread_pct"] for r in rows), 3) if rows else None,
        risk_usd=round(sum(r["risk"] for r in rows), 2),
    )


def _summarize_bucket(items: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(items)
    qty = sum(r["quantity"] for r in items)
    net = round(sum(r["pnl_usd"] for r in items), 2)
    stress = round(net - STRESS_USD_PER_CONTRACT * qty, 2)
    wins = sum(1 for r in items if r["pnl_usd"] > 0)
    return {
        "n": n,
        "contracts": qty,
        "net": net,
        "stress": stress,
        "avg_net": round(net / n, 2) if n else None,
        "win_rate": round(wins / n * 100, 1) if n else None,
    }


def _build_slices(items: list[dict[str, Any]]) -> dict[str, Any]:
    score_order = ("+1", "0", "-1", "none")
    by_score = {
        k: _summarize_bucket([r for r in items if r["contour_score_bucket"] == k])
        for k in score_order
    }

    form_order = ("speed_bump", "range_bound", "cliff", "springboard", "unstructured", "out_of_band")
    by_formation = {
        k: _summarize_bucket([r for r in items if r["contour_formation"] == k])
        for k in form_order
    }

    crosstab: dict[str, dict[str, dict[str, Any]]] = {}
    for form in form_order:
        f_items = [r for r in items if r["contour_formation"] == form]
        if not f_items:
            continue
        inner: dict[str, dict[str, Any]] = {}
        for legacy in sorted({str(r["legacy_gex_structure"]) for r in f_items}):
            sub = [r for r in f_items if str(r["legacy_gex_structure"]) == legacy]
            s = _summarize_bucket(sub)
            inner[legacy] = {"n": s["n"], "net": s["net"], "stress": s["stress"]}
        crosstab[form] = inner

    path_order = ("thick", "thin", "none")
    by_path = {}
    for pk in path_order:
        sub = [r for r in items if r["path_bucket"] == pk]
        entry_dict = _summarize_bucket(sub)
        entry_dict["call"] = _summarize_bucket([r for r in sub if r["direction"] == "call"])
        entry_dict["put"] = _summarize_bucket([r for r in sub if r["direction"] == "put"])
        by_path[pk] = entry_dict

    wall_order = ("pos_above", "pos_below_or_at", "neg_above", "neg_below_or_at", "none")
    by_wall = {
        k: _summarize_bucket([r for r in items if r["dominant_wall_bucket"] == k])
        for k in wall_order
    }

    return {
        "by_contour_score": by_score,
        "by_formation": by_formation,
        "formation_crosstab": crosstab,
        "by_path_thickness": by_path,
        "by_dominant_wall": by_wall,
        "path_coverage": dict(Counter(r["path_reason"] for r in items)),
        "confounders": {
            "scored": _profile([r for r in items if r["contour_score"] is not None]),
            "scored_kept_c1": _profile([r for r in items if r["contour_score"] in (0, 1)]),
            "penalty": _profile([r for r in items if r["contour_score"] == -1]),
            "unscored": _profile([r for r in items if r["contour_score"] is None]),
            "unscored_narrow": _profile([r for r in items if r["contour_score"] is None and r["keep"]["B"]]),
            "unscored_wide": _profile([r for r in items if r["contour_score"] is None and not r["keep"]["B"]]),
            "no_path": _profile([r for r in items if r["path_bucket"] == "none"]),
        },
    }


def compare(rows, day=None):
    comparisons = (("B", "A0"), ("C1", "A0"), ("C2", "A0"), ("BC2", "B"))
    result, accepted = spread.compare_arms(rows, ARMS, "A0", comparisons)
    groups = result["groups"]
    for arm, group in groups.items():
        group.update(
            vs_a0=round(group["net"] - groups["A0"]["net"], 2),
            stress_vs_a0=round(group["stress"] - groups["A0"]["stress"], 2),
            unscored_count=sum(r["keep"][arm] and r["contour_score"] is None for r in accepted),
        )
    result.update(accepted_count=len(accepted), accepted_quality=_quality(accepted),
                  slices=_build_slices(accepted))
    if day:
        result["today"] = {
            arm: dict(opened=sum(r["session_date_et"] == day and r["keep"][arm] for r in accepted),
                      closed=_summarize_bucket([r for r in accepted if r["keep"][arm]
                                               and r["closed"].date().isoformat() == day]))
            for arm in ARMS
        }
    return result


def _read_ledger(flow_db, ledger, cache_db, archive, cutoff, cfg, reader=None, *, target_version=None):
    target_ver = target_version or entry.STRATEGY_VERSION
    rows, blocked, seen = [], Counter(), set()
    other_versions = Counter()
    other_spans = []
    audit = Counter()
    outside = 0
    start = datetime.combine(entry.FORWARD, time.min, entry.ET)
    for record in flow_db.execute("SELECT * FROM positions WHERE ledger=?", (ledger,)):
        raw = dict(record)
        opened = entry._instant(raw["opened_at"])
        if opened and opened > cutoff:
            continue
        closed = entry._instant(raw["closed_at"])
        if opened and opened < start:
            outside += 1
            if ledger == "MAIN" and cutoff >= start and (not closed or closed >= start):
                blocked["carry_in"] += 1
            continue
        try:
            ver = raw.get("strategy_version")
            if ver != target_ver:
                if ver in KNOWN_STRATEGY_VERSIONS:
                    other_versions[ver] += 1
                    other_spans.append((opened, closed, raw.get("status")))
                    continue
                raise ValueError("unverified_version")
            if not opened or not closed or closed > cutoff:
                raise ValueError("unsettled_or_invalid")
            if ledger == "F1_SHADOW" and raw["status"] != "CLOSED":
                raise ValueError(f"status_{raw['status']}")
            if raw["position_id"] in seen:
                raise ValueError("duplicate_position")
            seen.add(raw["position_id"])
            rows.append(_row(raw, cutoff, cache_db, cfg, archive, audit, reader))
        except ValueError as exc:
            blocked[str(exc)] += 1
        except (OverflowError, RecursionError):
            blocked["invalid_data"] += 1
    if ledger == "MAIN" and rows and other_spans:
        min_target_open = min(r["opened"] for r in rows)
        for o_opened, o_closed, o_status in other_spans:
            if (o_status != "CLOSED" or o_closed is None or o_closed > cutoff
                    or o_closed >= min_target_open or (o_opened is not None and o_opened >= min_target_open)):
                blocked["prior_version_carry_in"] += 1
    return rows, dict(blocked), outside, audit, dict(other_versions)


def _shadow_report(flow_db, cache_db, archive, cutoff, cfg, reader=None, *, target_version=None):
    try:
        rows, blocked, _, audit, other_versions = _read_ledger(
            flow_db, "F1_SHADOW", cache_db, archive, cutoff, cfg, reader, target_version=target_version
        )
    except (sqlite3.Error, KeyError):
        rows, blocked, audit, other_versions = [], {"shadow_read_error": 1}, Counter(), {}
    return dict(
        ledger="F1_SHADOW", status="DESCRIPTIVE" if rows else "INSUFFICIENT",
        note="仅列通过校验的副表记录，无资金重放，不与 MAIN 混算，不用于晋级",
        blocked=blocked, other_versions=other_versions, **_quality(rows, audit), total=_summarize_bucket(rows),
        slices=_build_slices(rows) if rows else None,
    )


def _open_readonly(stack, path):
    db = stack.enter_context(closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)))
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    return db


def build_report(state_dir: Path | str, date_et: str, *, now: datetime | None = None,
                 include_f1_shadow: bool = False, strategy_version: str | None = None) -> dict[str, Any]:
    target_ver = strategy_version or entry.STRATEGY_VERSION
    day = date.fromisoformat(date_et)
    now = now or datetime.now(entry.ET)
    if now.utcoffset() is None or day > now.astimezone(entry.ET).date() or day.isoformat() != date_et:
        raise ValueError("invalid cutoff")
    until = datetime.combine(day + timedelta(days=1), time.min, entry.ET)
    cutoff = min(now, until - timedelta(microseconds=1))
    root = Path(state_dir)
    flow_path = root / "flow_book.sqlite3"
    cache_path = root / "shared_heatmap_cache.sqlite3"
    archive_path = root / "research" / "index.sqlite3"
    report = dict(
        experiment=VERSION, date_et=date_et, strategy_version=target_ver,
        promotion_ready=False, status="INSUFFICIENT", blocked={}, other_versions={}, from_et=entry.FORWARD.isoformat(),
        before_window=0, archive_index_present=archive_path.is_file(), **_quality([]),
    )
    if not flow_path.is_file():
        report["blocked"] = {"flow_book_missing" if cache_path.is_file() else "snapshot_cache_missing": 1}
        return report

    cfg = FlowConfig()
    try:
        with ExitStack() as stack:
            flow_db = _open_readonly(stack, flow_path)
            cache_db = _open_readonly(stack, cache_path) if cache_path.is_file() else None
            archive = _open_readonly(stack, archive_path) if report["archive_index_present"] else None
            log = root.parent / "logs/flow_decisions.jsonl" if root.name == "state" else None
            reader = flow_evidence.Reader(archive, archive_path.parent, cutoff, log)
            report["scan_coverage"] = reader.coverage(date_et)
            rows, blocked, outside, audit, other_versions = _read_ledger(
                flow_db, "MAIN", cache_db, archive, cutoff, cfg, reader, target_version=target_ver
            )
            report["other_versions"] = other_versions
            report["today_quality"] = _quality([r for r in rows if r["session_date_et"] == date_et])
            if include_f1_shadow:
                report["f1_shadow_diagnostic"] = _shadow_report(
                    flow_db, cache_db, archive, cutoff, cfg, reader, target_version=target_ver
                )
    except (sqlite3.Error, OSError, KeyError, TypeError, ValueError):
        report["blocked"] = {"database_or_schema_error": 1}
        return report
    report.update(blocked=blocked, before_window=outside, **_quality(rows, audit))
    if rows and not blocked:
        result = compare(rows, date_et)
        if result["invalid_paths"]:
            report["invalid_paths"] = result["invalid_paths"]
        elif result["entry_days"]:
            report.update(result, status="EXPLORATORY")
    return report


def _fmt_bucket_table(title: str, buckets: dict[str, dict[str, Any]]) -> list[str]:
    lines = [
        "",
        f"### {title}",
        "| 分组 | 笔数 | 张数 | 标准净额 | 压力净额 | 单笔均值 | 胜率 |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for k, v in buckets.items():
        avg = f"{v['avg_net']:+.2f}" if v["avg_net"] is not None else "—"
        wr = f"{v['win_rate']:.1f}%" if v["win_rate"] is not None else "—"
        lines.append(
            f"| {k} | {v['n']} | {v['contracts']} | {v['net']:+.2f} | {v['stress']:+.2f} | {avg} | {wr} |"
        )
    return lines


def _confounder_table(slices):
    labels = {
        "scored": "有评分", "scored_kept_c1": "有评分且 C1 保留", "penalty": "减分",
        "unscored": "无评分", "unscored_narrow": "无评分且窄价差",
        "unscored_wide": "无评分且宽价差", "no_path": "厚薄未知",
    }
    lines = [
        "", "### C1 与路径混杂诊断（子集有重叠）",
        "| 分组 | 笔数 | 张数 | ITM/ATM/OTM | DTE 中位 | 价差中位 | 标准净额 | 压力净额 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, v in slices["confounders"].items():
        counts = "/".join(str(v["moneyness"].get(k, 0)) for k in ("ITM", "ATM", "OTM"))
        dte = v["median_dte"] if v["n"] else "—"
        pct = f"{v['median_spread_pct']:.3f}%" if v["n"] else "—"
        lines.append(f"| {labels[key]} | {v['n']} | {v['contracts']} | {counts} | "
                     f"{dte} | {pct} | {v['net']:+.2f} | {v['stress']:+.2f} |")
    return lines


def _quality_text(label, quality):
    audit = quality["snapshot_audit"]
    gex = audit["candidate_evidence_by_source"].get("gex_buyer", {})
    return (
        f"{label} {quality['checked']} 笔，报价 >5s {quality['over_5s']} 笔，跨日 {quality['overnight']} 笔。"
        f"精确绑定 {audit['exact']} 笔，推断 {audit['inferred']} 笔，回退 {quality['cache_lag_fallback']} 笔，多解同分类 {audit['multiple_matches']} 笔，"
        f"排除 GEX 候选中晚到 {audit['late_rejected']} 次、无索引 {gex.get('no_index', 0)} 次、"
        f"缺接收凭证 {gex.get('missing', 0)} 次。"
        f"选中快照缺少开仓前同内容归档 {audit['unconfirmed']} 笔，按来源 {audit['unconfirmed_by_source']}。"
    )


def render(report: dict[str, Any]) -> str:
    lines = [
        f"{VERSION} · {report['strategy_version']} · 仅 Stage 1 历史诊断，不参与晋级（promotion_ready=False）。",
        f"窗口自 {report['from_et']} ET 至 {report['date_et']} ET。研究本金 ${SLEEVE:,}，保留 ${RESERVE:,}。"
        + _quality_text("MAIN 核验", report),
        "精确绑定要求开平仓报价凭证及原始快照可恢复。历史缓存推断不能证明实际输入。Stage 2 未启动。",
    ]
    if report.get("other_versions"):
        lines.append(f"已按版本隔离其余已知版本记录：{report['other_versions']}（不混入当前版本统计）。")
    if "today_quality" in report:
        lines.append(_quality_text("当日 MAIN 开仓核验", report["today_quality"]))
    scans = report.get("scan_coverage", {})
    if "expected" in scans:
        lines.append(f"当日真实 FLOW_SCAN 覆盖 {scans.get('observed', '未知')}/{scans['expected']} 个五分钟桶，"
                     f"{scans['status']}。扫描覆盖不能单独证明零交易日。")
        if scans.get("skipped_cycles"):
            lines.append(f"另记未轮询周期（按次数）{scans['skipped_cycles']}。")
    if not report["archive_index_present"]:
        lines.append("缺少归档索引，所有 gex_buyer 候选均排除。")
    if report["status"] != "EXPLORATORY":
        lines.append(
            f"证据不足，暂不比较。阻断 {report['blocked']}，资金路径异常 {report.get('invalid_paths', [])}。"
        )
        if "f1_shadow_diagnostic" in report:
            lines.append(_quality_text("F1_SHADOW 核验", report["f1_shadow_diagnostic"]))
        return "\n\n".join(lines)

    lines.extend(["", "### 当日入选开仓与平仓贡献（美元）",
                  "| 组别 | 新开 | 平仓 | 已实现净额 | 压力净额 |", "|---|---:|---:|---:|---:|"])
    for arm, stats in report["today"].items():
        closed = stats["closed"]
        lines.append(f"| {arm} | {stats['opened']} | {closed['n']} | {closed['net']:+.2f} | {closed['stress']:+.2f} |")

    lines.extend(
        [
            "",
            f"基线因资金/槽位/日损限制跳过 {sum(report['limited'].values())} 笔，保留 {report['accepted_count']} 笔（{report['entry_days']} 个入场日），"
            f"峰值占用 ${report['peak_reserved']:,.2f}。零交易基准为 0。",
            _quality_text("MAIN 入选", report["accepted_quality"]),
            "",
            "| 组别 | 笔数 | 张数 | 无评分 | 标准净额 | 压力净额 | 较 A0 | 压力较 A0 | 少亏 | 错过盈利 | 日终回撤 |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for arm, label in ARMS.items():
        g = report["groups"][arm]
        lines.append(
            f"| {arm} {label} | {g['n']} | {g['contracts']} | {g['unscored_count']} | "
            f"{g['net']:+.2f} | {g['stress']:+.2f} | {g['vs_a0']:+.2f} | {g['stress_vs_a0']:+.2f} | "
            f"{g['avoided_loss']:.2f} | {g['missed_profit']:.2f} | {g['realized_daily_drawdown']:.2f} |"
        )

    lines.append("")
    lines.append("### 匹配随机对照（ADR-034，同日同笔数同张数 ±10% 风险）")
    for arm in ("B", "C1", "C2", "BC2"):
        c = report["groups"][arm]["comparison"]
        m = c["matched"]
        if m["status"] == "INSUFFICIENT":
            extra = m.get("reason", "随机对照样本不足")
            if m.get("informative_days") == 0:
                extra = "无替代组合，无法识别筛选能力。匹配超额按约定记零，p 值与区间不可估计"
            elif "excess_usd" in m:
                extra += f"，匹配累计超额 {m['excess_usd']:+.2f}，p 值与区间不可估计"
        else:
            lo, hi = m["ci95"]
            extra = (
                f"累计超额 {m['excess_usd']:+.2f}，单侧 p={m['p_one_sided']:.4f}，"
                f"95% CI [{lo:.2f}, {hi:.2f}]，{m['status']}"
            )
        lines.append(
            f"- {arm} 对 {c['base']}：标准净差 {c['net_delta']:+.2f}，压力净差 {c['stress_delta']:+.2f}，"
            f"可替换 {m.get('informative_days', '未知')} 日，{extra}。"
        )

    sl = report["slices"]
    lines.append(f"路径观测情况 {sl['path_coverage']}。目标或镜像无节点时厚薄未知。")
    lines.extend(_confounder_table(sl))
    lines.extend(_fmt_bucket_table("Contour 评分切片（MAIN accepted）", sl["by_contour_score"]))
    lines.extend(_fmt_bucket_table("Contour 五形态切片（MAIN accepted）", sl["by_formation"]))

    lines.extend(["", "### 形态交叉列联表（Contour × 原 gex_structure）"])
    for form, inner in sl["formation_crosstab"].items():
        parts = [f"{lg}: n={v['n']}, net={v['net']:+.2f}, stress={v['stress']:+.2f}" for lg, v in inner.items()]
        lines.append(f"- {form} → " + " | ".join(parts))

    lines.extend(_fmt_bucket_table("镜像路径厚薄切片（MAIN accepted）", sl["by_path_thickness"]))
    lines.append("  - Call/Put 细分：")
    for pk in ("thick", "thin", "none"):
        pd = sl["by_path_thickness"][pk]
        lines.append(
            f"    - {pk}: Call n={pd['call']['n']} ({pd['call']['net']:+.2f}) | "
            f"Put n={pd['put']['n']} ({pd['put']['net']:+.2f})"
        )
    lines.extend(_fmt_bucket_table("主导墙切片（排除 0DTE）", sl["by_dominant_wall"]))

    f1 = report.get("f1_shadow_diagnostic")
    if f1:
        lines.extend(
            [
                "",
                f"### F1_SHADOW 副表诊断（{f1['status']}，阻断 {f1['blocked']}）",
                f1["note"],
                _quality_text("F1 核验", f1),
                f"总计：n={f1['total']['n']}, 张数={f1['total']['contracts']}, 标准净额={f1['total']['net']:+.2f}, 压力净额={f1['total']['stress']:+.2f}",
            ]
        )
        if f1["slices"]:
            lines.append(f"路径观测情况 {f1['slices']['path_coverage']}。")
            lines.extend(_confounder_table(f1["slices"]))
            lines.extend(_fmt_bucket_table("F1_SHADOW · Contour 评分", f1["slices"]["by_contour_score"]))
            lines.extend(_fmt_bucket_table("F1_SHADOW · Contour 形态", f1["slices"]["by_formation"]))
            lines.extend(_fmt_bucket_table("F1_SHADOW · 镜像路径厚薄", f1["slices"]["by_path_thickness"]))

    return "\n".join(lines)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--date", required=True, help="US Eastern cutoff date (YYYY-MM-DD)")
    cli.add_argument("--state-dir", type=Path, default=entry.ROOT / "state")
    cli.add_argument("--json", action="store_true")
    cli.add_argument("--include-f1-shadow", action="store_true")
    cli.add_argument("--strategy-version", default=None)
    args = cli.parse_args()
    out = build_report(
        args.state_dir,
        args.date,
        include_f1_shadow=args.include_f1_shadow,
        strategy_version=args.strategy_version,
    )
    print(json.dumps(out, ensure_ascii=False, allow_nan=False) if args.json else render(out))
