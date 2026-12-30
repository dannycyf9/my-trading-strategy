"""Frozen L1 common-stock watchlist loader for TD-031 Phase 4 (V2.1 §2.2).

Enforces strict asset-class and exchange filtering:
- Allows only NYSE, NASDAQ, AMEX common stocks (`kind == "COMMON_STOCK"`).
- Excludes benchmark `QQQ` (never tradable) and all ETFs, ETNs, ADRs, REITs,
  SPACs, preferred shares, warrants, units, funds, OTC, and unknown kinds.
- Always discloses L1 survivorship bias (`pit_verified=False`).
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path

ALLOWED_EXCHANGES = frozenset({"NYSE", "NASDAQ", "AMEX"})
BENCHMARK_SYMBOL = "QQQ"

ORIGINAL_L1_MEMBERS: tuple[tuple[str, str], ...] = (
    ("NVDA", "NASDAQ"),
    ("AAPL", "NASDAQ"),
    ("MSFT", "NASDAQ"),
    ("AMZN", "NASDAQ"),
    ("META", "NASDAQ"),
    ("GOOGL", "NASDAQ"),
    ("TSLA", "NASDAQ"),
    ("AMD", "NASDAQ"),
    ("AVGO", "NASDAQ"),
    ("PLTR", "NASDAQ"),
    ("NFLX", "NASDAQ"),
    ("CRWD", "NASDAQ"),
    ("PANW", "NASDAQ"),
    ("ANET", "NYSE"),
    ("APP", "NASDAQ"),
    ("SMCI", "NASDAQ"),
    ("MRVL", "NASDAQ"),
    ("MU", "NASDAQ"),
    ("ARM", "NASDAQ"),
    ("COIN", "NASDAQ"),
    ("HOOD", "NASDAQ"),
    ("MSTR", "NASDAQ"),
    ("SHOP", "NYSE"),
    ("SNOW", "NYSE"),
    ("DDOG", "NASDAQ"),
    ("NET", "NYSE"),
    ("ZS", "NASDAQ"),
    ("NOW", "NYSE"),
    ("CRM", "NYSE"),
    ("UBER", "NYSE"),
    ("DASH", "NASDAQ"),
    ("SPOT", "NYSE"),
    ("MELI", "NASDAQ"),
    ("AXON", "NASDAQ"),
    ("VRT", "NYSE"),
    ("CEG", "NASDAQ"),
    ("VST", "NYSE"),
    ("GEV", "NYSE"),
    ("RKLB", "NASDAQ"),
    ("ASTS", "NASDAQ"),
    # Expanded mid-cap & growth momentum leaders (US NYSE/NASDAQ common stocks)
    ("WING", "NASDAQ"),
    ("ANF", "NYSE"),
    ("QLYS", "NASDAQ"),
    ("ENOV", "NYSE"),
    ("AMPL", "NASDAQ"),
    ("RBLX", "NYSE"),
    ("LSCC", "NASDAQ"),
    ("FROG", "NASDAQ"),
    ("S", "NYSE"),
    ("TTD", "NASDAQ"),
    ("DUOL", "NASDAQ"),
    ("CAVA", "NYSE"),
    ("ELF", "NYSE"),
    ("DECK", "NYSE"),
    ("HIMS", "NYSE"),
    ("SOFI", "NASDAQ"),
    ("AFRM", "NASDAQ"),
    ("UPST", "NASDAQ"),
    ("IOT", "NYSE"),
    ("GTLB", "NASDAQ"),
    ("ESTC", "NYSE"),
    ("MDB", "NASDAQ"),
    ("CFLT", "NASDAQ"),
    ("DT", "NYSE"),
    ("OKTA", "NASDAQ"),
    ("DOCN", "NYSE"),
    ("BILL", "NYSE"),
    ("TOST", "NYSE"),
    ("BROS", "NYSE"),
    ("SHAK", "NYSE"),
    ("SFM", "NASDAQ"),
    ("FIX", "NYSE"),
    ("EME", "NYSE"),
    ("MOD", "NYSE"),
    ("POWL", "NASDAQ"),
    ("COHR", "NYSE"),
    ("LITE", "NASDAQ"),
    ("ALAB", "NASDAQ"),
    ("RDDT", "NYSE"),
    ("TEM", "NASDAQ"),
    ("IONQ", "NYSE"),
    ("LUNR", "NASDAQ"),
    ("OKLO", "NYSE"),
    ("SMR", "NYSE"),
    ("MP", "NYSE"),
    ("CRDO", "NASDAQ"),
    ("NTNX", "NASDAQ"),
    ("HUBS", "NYSE"),
    ("TEAM", "NASDAQ"),
    ("WDAY", "NASDAQ"),
    ("VEEV", "NYSE"),
    ("TWLO", "NYSE"),
    ("ROKU", "NASDAQ"),
    ("PINS", "NYSE"),
    ("DKNG", "NASDAQ"),
    ("ABNB", "NASDAQ"),
    ("LULU", "NASDAQ"),
    ("CROX", "NASDAQ"),
    ("WSM", "NYSE"),
    ("BOOT", "NYSE"),
    ("TMDX", "NASDAQ"),
    ("PODD", "NASDAQ"),
    ("DXCM", "NASDAQ"),
    ("ISRG", "NASDAQ"),
    ("FSLR", "NASDAQ"),
    ("KTOS", "NASDAQ"),
    ("AVAV", "NASDAQ"),
    ("LLY", "NYSE"),
    ("VRTX", "NASDAQ"),
    ("REGN", "NASDAQ"),
)

DEFAULT_L1_MEMBERS = ORIGINAL_L1_MEMBERS + (
    # Second wave: +110 liquid US NYSE/NASDAQ common stocks (total 220)
    ("KLAC", "NASDAQ"),
    ("LRCX", "NASDAQ"),
    ("AMAT", "NASDAQ"),
    ("TXN", "NASDAQ"),
    ("QCOM", "NASDAQ"),
    ("INTC", "NASDAQ"),
    ("ON", "NASDAQ"),
    ("MPWR", "NASDAQ"),
    ("MCHP", "NASDAQ"),
    ("SWKS", "NASDAQ"),
    ("ENTG", "NASDAQ"),
    ("TER", "NASDAQ"),
    ("WDC", "NASDAQ"),
    ("STX", "NASDAQ"),
    ("PSTG", "NYSE"),
    ("NTAP", "NASDAQ"),
    ("DELL", "NYSE"),
    ("HPE", "NYSE"),
    ("CIEN", "NYSE"),
    ("KEYS", "NYSE"),
    ("FTNT", "NASDAQ"),
    ("GEN", "NASDAQ"),
    ("TENB", "NASDAQ"),
    ("VRNS", "NASDAQ"),
    ("ORCL", "NYSE"),
    ("ADBE", "NASDAQ"),
    ("INTU", "NASDAQ"),
    ("ADSK", "NASDAQ"),
    ("SNPS", "NASDAQ"),
    ("CDNS", "NASDAQ"),
    ("PTC", "NASDAQ"),
    ("TYL", "NYSE"),
    ("PAYC", "NYSE"),
    ("PCTY", "NASDAQ"),
    ("FICO", "NYSE"),
    ("MANH", "NASDAQ"),
    ("BSY", "NASDAQ"),
    ("GWRE", "NYSE"),
    ("PCOR", "NYSE"),
    ("PATH", "NYSE"),
    ("ASAN", "NYSE"),
    ("AI", "NYSE"),
    ("SOUN", "NASDAQ"),
    ("BBAI", "NYSE"),
    ("CLSK", "NASDAQ"),
    ("MARA", "NASDAQ"),
    ("RIOT", "NASDAQ"),
    ("WULF", "NASDAQ"),
    ("CIFR", "NASDAQ"),
    ("APLD", "NASDAQ"),
    ("XYZ", "NYSE"),
    ("PYPL", "NASDAQ"),
    ("V", "NYSE"),
    ("MA", "NYSE"),
    ("AXP", "NYSE"),
    ("GS", "NYSE"),
    ("MS", "NYSE"),
    ("JPM", "NYSE"),
    ("SCHW", "NYSE"),
    ("IBKR", "NASDAQ"),
    ("LPLA", "NASDAQ"),
    ("FOUR", "NYSE"),
    ("FLYW", "NASDAQ"),
    ("LC", "NYSE"),
    ("ENVA", "NYSE"),
    ("LMND", "NYSE"),
    ("ROOT", "NASDAQ"),
    ("AMGN", "NASDAQ"),
    ("GILD", "NASDAQ"),
    ("BIIB", "NASDAQ"),
    ("MRNA", "NASDAQ"),
    ("ALNY", "NASDAQ"),
    ("EXAS", "NASDAQ"),
    ("NTRA", "NASDAQ"),
    ("PCVX", "NASDAQ"),
    ("INSM", "NASDAQ"),
    ("KRYS", "NASDAQ"),
    ("SRPT", "NASDAQ"),
    ("NBIX", "NASDAQ"),
    ("UTHR", "NASDAQ"),
    ("RARE", "NASDAQ"),
    ("FOLD", "NASDAQ"),
    ("MEDP", "NASDAQ"),
    ("IDXX", "NASDAQ"),
    ("ALGN", "NASDAQ"),
    ("EW", "NYSE"),
    ("BSX", "NYSE"),
    ("SYK", "NYSE"),
    ("HCA", "NYSE"),
    ("DOCS", "NYSE"),
    ("OSCR", "NYSE"),
    ("COST", "NASDAQ"),
    ("WMT", "NASDAQ"),
    ("CMG", "NYSE"),
    ("TXRH", "NASDAQ"),
    ("CVNA", "NYSE"),
    ("RCL", "NYSE"),
    ("BKNG", "NASDAQ"),
    ("EXPE", "NASDAQ"),
    ("LMT", "NYSE"),
    ("RTX", "NYSE"),
    ("TDG", "NYSE"),
    ("HWM", "NYSE"),
    ("JOBY", "NYSE"),
    ("CAT", "NYSE"),
    ("ETN", "NYSE"),
    ("PWR", "NYSE"),
    ("TT", "NYSE"),
    ("URI", "NYSE"),
    ("ODFL", "NASDAQ"),
)


@dataclass(frozen=True)
class UniverseMember:
    security_id: str
    symbol: str
    exchange: str
    kind: str = "COMMON_STOCK"


def _make_security_id(symbol: str, exchange: str) -> str:
    return f"US:{exchange}:{symbol}"


def load_universe(path: Path | str | None = None) -> tuple[tuple[UniverseMember, ...], dict]:
    """Load and validate an L1 common-stock watchlist with full exclusion accounting."""
    if path is None:
        raw_items: list = [
            {
                "security_id": _make_security_id(sym, exch),
                "symbol": sym,
                "exchange": exch,
                "kind": "COMMON_STOCK",
            }
            for sym, exch in DEFAULT_L1_MEMBERS
        ]
        source = "builtin-l1-v1"
        kind_assumed = False
    else:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, list):
            raise ValueError("universe JSON must be a list")
        raw_items = data
        source = f"file:{Path(path).name}"
        kind_assumed = any(isinstance(item, str) for item in raw_items)

    observed = len(raw_items)
    reasons: dict[str, int] = {}
    accepted: dict[str, UniverseMember] = {}

    def _exclude(reason: str) -> None:
        reasons[reason] = reasons.get(reason, 0) + 1

    for item in raw_items:
        if isinstance(item, str):
            _exclude("UNKNOWN_CLASSIFICATION")
            continue
        elif isinstance(item, dict):
            sym = str(item.get("symbol", "")).strip().upper()
            exch = str(item.get("exchange", "")).strip().upper()
            kind = str(item.get("kind", "UNKNOWN")).strip().upper()
            sec_id = str(item.get("security_id") or _make_security_id(sym, exch)).strip()
        else:
            _exclude("MALFORMED_ENTRY")
            continue

        if not sym:
            _exclude("EMPTY_SYMBOL")
            continue
        if sym == BENCHMARK_SYMBOL:
            _exclude("BENCHMARK_ONLY")
            continue
        if kind != "COMMON_STOCK":
            _exclude(f"DISALLOWED_KIND:{kind}")
            continue
        if exch not in ALLOWED_EXCHANGES:
            _exclude(f"DISALLOWED_EXCHANGE:{exch or 'EMPTY'}")
            continue
        if sec_id in accepted:
            _exclude("DUPLICATE_SECURITY_ID")
            continue
        if any(m.symbol == sym for m in accepted.values()):
            raise ValueError("ambiguous symbol mapping")
        accepted[sec_id] = UniverseMember(
            security_id=sec_id,
            symbol=sym,
            exchange=exch,
            kind=kind,
        )

    members = tuple(accepted[k] for k in sorted(accepted))
    excluded = observed - len(members)
    meta = {
        "evidence_level": "L1_CURATED_WATCHLIST",
        "survivorship_bias_disclosed": True,
        "pit_verified": False,
        "source": source,
        "kind_assumed": kind_assumed,
        "observed": observed,
        "classified": len(members),
        "excluded": excluded,
        "exclusion_reasons": dict(sorted(reasons.items())),
    }
    return members, meta
