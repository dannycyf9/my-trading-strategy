"""Read-only Nightwatch preflight and Discord My Trading Signal connection check.

No secrets are stored or printed. Safe to run in a local terminal with
YEHANGSHE_API_KEY and DISCORD_SPX_WEBHOOK_URL in environment or via --prompt.
"""

from __future__ import annotations

import argparse
import getpass
import json
import math
import os
import sys
from datetime import datetime, timezone
from typing import Any

from discord_notifier import DeliveryError, deliver
from market_monitor import DataUnavailable, ET, normalize_bars, osi_put, snapshot_bucket
from nightwatch_client import NightwatchClient, NightwatchError
from secrets_loader import SecretError, get_secret

TIME_FIELD_CANDIDATES = (
    "start_at",
    "end_at",
    "timestamp",
    "time",
    "t",
    "ts",
    "date",
    "datetime",
    "bar_time",
)


def _extract_capabilities(data: dict[str, Any]) -> list[str]:
    raw = data.get("capabilities")
    if raw is None:
        raw = data.get("domains")
    if raw is None:
        raw = data.get("endpoints")
    items: list[str] = []
    if isinstance(raw, dict):
        items = [str(k) for k in sorted(raw.keys())]
    elif isinstance(raw, list):
        for entry in raw:
            if isinstance(entry, str):
                items.append(entry)
            elif isinstance(entry, dict):
                val = entry.get("name") or entry.get("id") or entry.get("path")
                if val is not None:
                    items.append(str(val))
    return items


def summarize_discover(response: dict[str, Any]) -> dict[str, Any]:
    data = response.get("data", {}) if isinstance(response, dict) else {}
    if not isinstance(data, dict):
        data = {}
    user = data.get("user", {})
    if not isinstance(user, dict):
        user = {}
    quota = data.get("quota", {})
    if not isinstance(quota, dict):
        quota = {}

    tier = user.get("tier") or data.get("tier")
    raw_scope = user.get("access_scope")
    access_scope = [str(s) for s in raw_scope] if isinstance(raw_scope, list) else []

    all_caps = _extract_capabilities(data)
    has_data_api_read = "data-api:read" in access_scope
    has_derived_read = ("derived:read" in access_scope) or any(
        c.startswith("derived.") for c in all_caps
    )

    monthly_limit = quota.get("monthly_limit")
    monthly_remaining = quota.get("monthly_remaining")
    valid_remaining = isinstance(monthly_remaining, int) and not isinstance(monthly_remaining, bool)

    ready_for_monitor = has_data_api_read and valid_remaining and monthly_remaining >= 10

    trading_capabilities = sorted(
        c
        for c in all_caps
        if c.startswith(("derived.", "options.", "stocks.", "flow.", "darkpool.", "market."))
    )
    cap_set = set(all_caps)
    pro_plus_flags = {
        "dealer_heatmap_live": "derived.dealer_heatmap_live" in cap_set,
        "dealer_heatmap_history_1m": "derived.dealer_heatmap_history_1m" in cap_set,
        "dealer_gex_live": "derived.dealer_gex_live" in cap_set,
        "flow_v3": "flow.flow_v3" in cap_set,
        "darkpool_volume_price_levels": "darkpool.darkpool_volume_price_levels" in cap_set,
        "economic_calendar": "market.market_economic_calendar" in cap_set,
    }

    return {
        "tier": tier,
        "access_scope": access_scope,
        "has_data_api_read": has_data_api_read,
        "has_derived_read": has_derived_read,
        "monthly_limit": monthly_limit,
        "monthly_remaining": monthly_remaining,
        "total_capabilities": len(all_caps),
        "pro_plus_flags": pro_plus_flags,
        "trading_capabilities": trading_capabilities,
        "ready_for_monitor": ready_for_monitor,
    }


def inspect_heatmap_schema(response: dict[str, Any], now: datetime) -> dict[str, Any]:
    meta = response.get("_meta", {}) if isinstance(response, dict) else {}
    stale = meta.get("stale") if isinstance(meta, dict) else None
    data = response.get("data") if isinstance(response, dict) else None
    data_dict = data if isinstance(data, dict) else {}

    expirations_raw = data_dict.get("expirations")
    expirations = list(expirations_raw[:5]) if isinstance(expirations_raw, list) else []

    cells_raw = data_dict.get("cells")
    cells = cells_raw if isinstance(cells_raw, list) else []
    today_et = now.astimezone(ET).date().isoformat()
    zero_dte_cell_count = sum(
        1 for c in cells if isinstance(c, dict) and c.get("expiration") == today_et
    )
    sample_cell_keys = (
        sorted(str(k) for k in cells[0].keys())
        if cells and isinstance(cells[0], dict)
        else []
    )

    bucket_valid = False
    bucket_at: str | None = None
    bucket_error: str | None = None
    try:
        bucket_at = snapshot_bucket(response, now)
        bucket_valid = True
    except (DataUnavailable, KeyError, TypeError, ValueError) as exc:
        bucket_error = str(exc)

    return {
        "stale": stale,
        "data_keys": sorted(str(k) for k in data_dict.keys()),
        "ticker": data_dict.get("ticker"),
        "generated_at": data_dict.get("generated_at"),
        "session_date_et": data_dict.get("session_date_et"),
        "spot_usd": data_dict.get("spot_usd"),
        "expirations": expirations,
        "cell_count": len(cells),
        "zero_dte_cell_count": zero_dte_cell_count,
        "sample_cell_keys": sample_cell_keys,
        "bucket_valid": bucket_valid,
        "bucket_at": bucket_at,
        "bucket_error": bucket_error,
    }


def inspect_live_heatmap_schema(response: dict[str, Any]) -> dict[str, Any]:
    meta = response.get("_meta", {}) if isinstance(response, dict) else {}
    stale = meta.get("stale") if isinstance(meta, dict) else None
    data = response.get("data") if isinstance(response, dict) else None
    data_dict = data if isinstance(data, dict) else {}

    expirations_raw = data_dict.get("expirations")
    expirations = list(expirations_raw[:5]) if isinstance(expirations_raw, list) else []

    strikes_raw = data_dict.get("strikes_usd")
    if not isinstance(strikes_raw, list):
        strikes_raw = data_dict.get("strikes")
    strike_count = len(strikes_raw) if isinstance(strikes_raw, list) else None

    matrix_keys = sorted(
        str(k)
        for k, v in data_dict.items()
        if isinstance(v, (list, dict))
    )

    return {
        "stale": stale,
        "data_keys": sorted(str(k) for k in data_dict.keys()),
        "ticker": data_dict.get("ticker"),
        "metric": data_dict.get("metric"),
        "spot_usd": data_dict.get("spot_usd"),
        "expirations": expirations,
        "strike_count": strike_count,
        "matrix_keys": matrix_keys,
    }


def _extract_scalar_time_fields(row: Any) -> dict[str, Any]:
    if not isinstance(row, dict):
        return {}
    out: dict[str, Any] = {}
    for key in TIME_FIELD_CANDIDATES:
        if key in row:
            val = row[key]
            if val is None or isinstance(val, (str, int, float, bool)):
                out[key] = val
    return out


def inspect_ohlc_schema(response: dict[str, Any], now: datetime) -> dict[str, Any]:
    meta = response.get("_meta", {}) if isinstance(response, dict) else {}
    stale = meta.get("stale") if isinstance(meta, dict) else None
    data = response.get("data") if isinstance(response, dict) else None
    data_type = type(data).__name__
    data_keys = sorted(str(k) for k in data.keys()) if isinstance(data, dict) else []

    container_key: str | None = None
    rows: list[Any] = []
    if isinstance(data, list):
        container_key = "root_list"
        rows = data
    elif isinstance(data, dict):
        for candidate in ("bars", "candles"):
            if isinstance(data.get(candidate), list):
                container_key = candidate
                rows = data[candidate]
                break
        if container_key is None:
            for k, v in data.items():
                if isinstance(v, list):
                    container_key = str(k)
                    rows = v
                    break

    sample_first_keys = (
        sorted(str(k) for k in rows[0].keys())
        if rows and isinstance(rows[0], dict)
        else []
    )
    sample_first_time_fields = _extract_scalar_time_fields(rows[0]) if rows else {}
    sample_last_time_fields = _extract_scalar_time_fields(rows[-1]) if rows else {}

    normalize_bars_ok = False
    normalized_count = 0
    normalize_bars_error: str | None = None
    try:
        normalized = normalize_bars(response, now)
        normalize_bars_ok = True
        normalized_count = len(normalized)
    except (DataUnavailable, KeyError, TypeError, ValueError) as exc:
        normalize_bars_error = str(exc)

    return {
        "stale": stale,
        "data_type": data_type,
        "data_keys": data_keys,
        "container_key": container_key,
        "row_count": len(rows),
        "sample_first_keys": sample_first_keys,
        "sample_first_time_fields": sample_first_time_fields,
        "sample_last_time_fields": sample_last_time_fields,
        "normalize_bars_ok": normalize_bars_ok,
        "normalized_count": normalized_count,
        "normalize_bars_error": normalize_bars_error,
    }


def inspect_option_quote(client: NightwatchClient, expiration: str, spot_usd: float) -> dict[str, Any]:
    strike = math.floor(spot_usd / 5) * 5 - 5
    if strike <= 0:
        strike = 5.0
    symbol = osi_put(expiration, strike)
    response = client.option_quotes([symbol])
    meta = response.get("_meta", {}) if isinstance(response, dict) else {}
    stale = meta.get("stale") if isinstance(meta, dict) else None
    data = response.get("data") if isinstance(response, dict) else None
    data_dict = data if isinstance(data, dict) else {}

    quotes_raw = data_dict.get("quotes")
    quotes = [q for q in quotes_raw if isinstance(q, dict)] if isinstance(quotes_raw, list) else []
    unavailable = data_dict.get("unavailable")
    first = quotes[0] if quotes else {}

    return {
        "symbol": symbol,
        "stale": stale,
        "quote_count": len(quotes),
        "unavailable": unavailable,
        "sample_quote_keys": sorted(str(k) for k in first.keys()),
        "quoted_at": first.get("quoted_at"),
        "bid_usd": first.get("bid_usd"),
        "ask_usd": first.get("ask_usd"),
    }


def inspect_openapi_stock_paths(openapi_doc: dict[str, Any]) -> dict[str, Any]:
    paths = openapi_doc.get("paths") if isinstance(openapi_doc, dict) else None
    if not isinstance(paths, dict):
        return {}
    exact = {
        "/v1/stocks/index-ohlc/{ticker}",
        "/v1/stocks/index-price-now/{ticker}",
        "/v1/stocks/index-price-ticks/{ticker}",
        "/v1/stocks/bars/{ticker}",
        "/v1/stocks/ohlc/{ticker}",
    }
    selected: dict[str, Any] = {}
    for path, item in sorted(paths.items()):
        if not isinstance(path, str) or not isinstance(item, dict):
            continue
        if path not in exact and not (path.startswith("/v1/stocks/") and ("index" in path or "bar" in path)):
            continue
        get_op = item.get("get")
        if not isinstance(get_op, dict):
            continue
        params_out = []
        for p in get_op.get("parameters", []) if isinstance(get_op.get("parameters"), list) else []:
            if not isinstance(p, dict):
                continue
            schema = p.get("schema") if isinstance(p.get("schema"), dict) else {}
            entry: dict[str, Any] = {
                "name": p.get("name"),
                "in": p.get("in"),
                "required": bool(p.get("required", False)),
            }
            if "type" in schema:
                entry["type"] = schema["type"]
            if "format" in schema:
                entry["format"] = schema["format"]
            if "enum" in schema:
                entry["enum"] = schema["enum"]
            if p.get("description") is not None:
                entry["description"] = str(p["description"])[:80]
            params_out.append(entry)
        selected[path] = {
            "operationId": get_op.get("operationId"),
            "summary": get_op.get("summary"),
            "parameters": params_out,
        }
    return selected


def _scalar_fields(mapping: Any, limit: int = 10) -> dict[str, Any]:
    if not isinstance(mapping, dict):
        return {}
    out: dict[str, Any] = {}
    for k in sorted(str(key) for key in mapping.keys()):
        v = mapping[k]
        if v is None or isinstance(v, (str, int, float, bool)):
            out[k] = v
            if len(out) >= limit:
                break
    return out


def inspect_generic_payload(response: dict[str, Any]) -> dict[str, Any]:
    meta = response.get("_meta", {}) if isinstance(response, dict) else {}
    stale = meta.get("stale") if isinstance(meta, dict) else None
    data = response.get("data") if isinstance(response, dict) else None
    data_type = type(data).__name__
    data_keys = sorted(str(k) for k in data.keys()) if isinstance(data, dict) else []

    list_key: str | None = None
    rows: list[Any] = []
    if isinstance(data, list):
        list_key = "root_list"
        rows = data
    elif isinstance(data, dict):
        for k, v in data.items():
            if isinstance(v, list):
                list_key = str(k)
                rows = v
                break

    sample_first_keys = (
        sorted(str(k) for k in rows[0].keys())
        if rows and isinstance(rows[0], dict)
        else []
    )
    if rows:
        sample_first_row = _scalar_fields(rows[0])
        sample_last_row = _scalar_fields(rows[-1])
    elif isinstance(data, dict):
        sample_first_row = _scalar_fields(data)
        sample_last_row = {}
    else:
        sample_first_row = {}
        sample_last_row = {}

    return {
        "stale": stale,
        "data_type": data_type,
        "data_keys": data_keys,
        "list_key": list_key,
        "row_count": len(rows),
        "sample_first_keys": sample_first_keys,
        "sample_first_row": sample_first_row,
        "sample_last_row": sample_last_row,
    }


def _session_date_from_index_ohlc(index_ohlc_probe: dict[str, Any], now: datetime) -> str:
    bar_at = (
        index_ohlc_probe.get("sample_first_row", {}).get("bar_at")
        if isinstance(index_ohlc_probe, dict)
        else None
    )
    if isinstance(bar_at, str) and bar_at:
        try:
            parsed = datetime.fromisoformat(bar_at.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=ET)
            return parsed.astimezone(ET).date().isoformat()
        except ValueError:
            pass
    return now.astimezone(ET).date().isoformat()


def run_preflight(
    client: NightwatchClient | None,
    now: datetime,
    *,
    probe_spx: bool = False,
    probe_quote: bool = False,
    probe_live_matrix: bool = False,
    probe_spx_price: bool = False,
    spx_price_date: str | None = None,
    test_discord: bool = False,
    discord_deliver=deliver,
) -> dict[str, Any]:
    report: dict[str, Any] = {
        "checked_at_et": now.astimezone(ET).isoformat(),
    }

    if client is not None:
        discover_raw = client.discover()
        discover_summary = summarize_discover(discover_raw)
        report["discover"] = discover_summary

        if (probe_spx or probe_quote) and discover_summary["ready_for_monitor"]:
            heatmap_probe: dict[str, Any]
            try:
                heatmap_raw = client.heatmap_snapshot("SPX")
                heatmap_probe = inspect_heatmap_schema(heatmap_raw, now)
            except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                heatmap_probe = {"error": str(exc)}
            report["heatmap_probe"] = heatmap_probe

            if (
                probe_live_matrix
                and discover_summary["pro_plus_flags"]["dealer_heatmap_live"]
                and hasattr(client, "heatmap_live")
            ):
                try:
                    live_raw = client.heatmap_live("SPX", metric="gex")
                    report["heatmap_live_probe"] = inspect_live_heatmap_schema(live_raw)
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["heatmap_live_probe"] = {"error": str(exc)}

            try:
                ohlc_raw = client.spx_five_minute_bars()
                ohlc_probe = inspect_ohlc_schema(ohlc_raw, now)
            except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                ohlc_probe = {"error": str(exc)}
            report["ohlc_probe"] = ohlc_probe

            if probe_quote and "error" not in heatmap_probe:
                spot_raw = heatmap_probe.get("spot_usd")
                expirations = heatmap_probe.get("expirations") or []
                try:
                    spot_val = float(spot_raw)
                except (TypeError, ValueError):
                    spot_val = float("nan")
                if math.isfinite(spot_val) and spot_val > 0 and expirations:
                    today_et = now.astimezone(ET).date().isoformat()
                    expiry = today_et if today_et in expirations else str(expirations[0])
                    try:
                        report["quote_probe"] = inspect_option_quote(client, expiry, spot_val)
                    except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                        report["quote_probe"] = {"error": str(exc)}

        if probe_spx_price and discover_summary["ready_for_monitor"]:
            if hasattr(client, "openapi"):
                try:
                    report["openapi_spx_price_endpoints"] = inspect_openapi_stock_paths(client.openapi())
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["openapi_spx_price_endpoints"] = {"error": str(exc)}
            if hasattr(client, "index_ohlc"):
                try:
                    report["index_ohlc_probe"] = inspect_generic_payload(client.index_ohlc("SPX"))
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["index_ohlc_probe"] = {"error": str(exc)}
            if hasattr(client, "index_price_now"):
                try:
                    report["index_price_now_probe"] = inspect_generic_payload(client.index_price_now("SPX"))
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["index_price_now_probe"] = {"error": str(exc)}
            session_date = spx_price_date or _session_date_from_index_ohlc(
                report.get("index_ohlc_probe", {}), now
            )
            year, month, day = map(int, session_date.split("-"))
            from_iso = datetime(year, month, day, 9, 30, tzinfo=ET).isoformat()
            to_iso = datetime(year, month, day, 10, 0, tzinfo=ET).isoformat()

            if hasattr(client, "index_price_ticks"):
                try:
                    ticks_raw = client.index_price_ticks(
                        "SPX",
                        {
                            "date": session_date,
                            "start_time": "09:30:00",
                            "end_time": "09:35:00",
                            "limit": "5",
                        },
                    )
                    report["index_price_ticks_probe"] = inspect_generic_payload(ticks_raw)
                except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["index_price_ticks_probe"] = {"error": str(exc)}
            if hasattr(client, "stock_bars"):
                try:
                    bars_raw = client.stock_bars(
                        "SPX",
                        {"interval": "1m", "from": from_iso, "to": to_iso, "limit": "5"},
                    )
                    bars_probe = inspect_generic_payload(bars_raw)
                    bars_probe["params_format"] = "iso_datetime"
                    report["stock_bars_spx_probe"] = bars_probe
                except NightwatchError as exc:
                    if "HTTP 400" in str(exc):
                        try:
                            bars_raw = client.stock_bars(
                                "SPX",
                                {
                                    "interval": "1m",
                                    "from": session_date,
                                    "to": session_date,
                                    "limit": "5",
                                },
                            )
                            bars_probe = inspect_generic_payload(bars_raw)
                            bars_probe["params_format"] = "date_only"
                            report["stock_bars_spx_probe"] = bars_probe
                        except (NightwatchError, DataUnavailable, KeyError, TypeError, ValueError) as exc2:
                            report["stock_bars_spx_probe"] = {
                                "error": str(exc),
                                "fallback_error": str(exc2),
                            }
                    else:
                        report["stock_bars_spx_probe"] = {"error": str(exc)}
                except (DataUnavailable, KeyError, TypeError, ValueError) as exc:
                    report["stock_bars_spx_probe"] = {"error": str(exc)}

    if test_discord:
        event = {
            "event_type": "connection_test",
            "signal_id": "preflight-connection-test",
            "session_date_et": now.astimezone(ET).date().isoformat(),
            "reason": "Preflight 连接测试（My Trading Signal）；无交易、无订单",
        }
        try:
            delivery_status = discord_deliver(event)
            report["discord_test"] = {"status": delivery_status}
        except (DeliveryError, ValueError) as exc:
            report["discord_test"] = {"status": "FAILED", "error": str(exc)}

    return report


def _prompt_missing_secrets(*, need_nightwatch: bool, need_discord: bool) -> None:
    if need_nightwatch and not get_secret("YEHANGSHE_API_KEY"):
        val = getpass.getpass("Nightwatch API Key (YEHANGSHE_API_KEY, hidden): ").strip()
        if val:
            os.environ["YEHANGSHE_API_KEY"] = val
    if need_discord and not get_secret("DISCORD_SPX_WEBHOOK_URL"):
        val = getpass.getpass("Discord Webhook URL (DISCORD_SPX_WEBHOOK_URL, hidden): ").strip()
        if val:
            os.environ["DISCORD_SPX_WEBHOOK_URL"] = val


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read-only Nightwatch preflight and Discord My Trading Signal check"
    )
    parser.add_argument("--probe-spx", action="store_true", help="inspect SPX heatmap and 5m OHLC schema")
    parser.add_argument("--probe-quote", action="store_true", help="also inspect one SPXW option quote schema")
    parser.add_argument("--probe-live-matrix", action="store_true", help="explicitly probe 10-unit heatmap/live matrix")
    parser.add_argument("--probe-spx-price", action="store_true", help="inspect free openapi stock/index paths and SPX index price endpoints")
    parser.add_argument("--date", help="optional ET session date YYYY-MM-DD for --probe-spx-price")
    parser.add_argument("--test-discord", action="store_true", help="send connection_test to Discord")
    parser.add_argument("--discord-only", action="store_true", help="skip Nightwatch checks and test Discord only")
    parser.add_argument("--prompt", action="store_true", help="prompt invisibly for missing env vars in Terminal")
    args = parser.parse_args()

    need_nightwatch = not args.discord_only
    need_discord = args.test_discord or args.discord_only

    try:
        if args.prompt:
            _prompt_missing_secrets(need_nightwatch=need_nightwatch, need_discord=need_discord)
        client = NightwatchClient() if need_nightwatch else None
        now = datetime.now(timezone.utc)
        report = run_preflight(
            client,
            now,
            probe_spx=args.probe_spx,
            probe_quote=args.probe_quote,
            probe_live_matrix=args.probe_live_matrix,
            probe_spx_price=args.probe_spx_price,
            spx_price_date=args.date,
            test_discord=need_discord,
        )
    except EOFError:
        print("Hidden input unavailable; run --prompt in an interactive Terminal.", file=sys.stderr)
        return 2
    except (NightwatchError, DataUnavailable, SecretError, ValueError) as exc:
        print(json.dumps({"status": "PREFLIGHT_FAILED", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2

    print(json.dumps(report, ensure_ascii=False, indent=2))
    if "discord_test" in report and report["discord_test"].get("status") == "FAILED":
        return 2
    if "discover" in report and not report["discover"].get("ready_for_monitor"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
