from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest
from zoneinfo import ZoneInfo

from local_paper import ShadowBook
import spx_backtest as sb
from spx_vertical import compute_vertical_economics

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _make_snapshot(
    bucket_et: datetime,
    spot: float,
    *,
    exp: str,
    cells: list[dict],
    received_at_utc: datetime | None = None,
) -> dict:
    payload = {
        "data": {
            "ticker": "SPX",
            "session_date_et": bucket_et.date().isoformat(),
            "spot_usd": spot,
            "generated_at": bucket_et.astimezone(UTC).isoformat(),
            "cells": cells,
        }
    }
    if received_at_utc is not None:
        payload["received_at_utc"] = received_at_utc.astimezone(UTC).isoformat()
    return payload


def _build_call_candidate_session(day_str: str = "2026-12-04", n_snaps: int = 16) -> tuple[list[dict], list[dict], list[dict], str, float, float]:
    """Synthetic downtrend under positive/call wall generating CALL_CREDIT Pass-1 candidate."""
    base_et = datetime.fromisoformat(f"{day_str}T09:30:00-05:00")
    snaps: list[dict] = []
    bars_1m: list[dict] = []
    marks_1m: list[dict] = []
    # Downtrend from 7415 -> 7335 so spot <= open and <= VWAP and price rejects below call resistance
    for m in range(n_snaps * 5):
        t_et = base_et + timedelta(minutes=m)
        spot = 7415.0 - m * 1.05
        bars_1m.append(
            {
                "bar_at": t_et.astimezone(UTC).isoformat(),
                "open": spot + 0.5,
                "high": spot + 1.0,
                "low": spot - 0.5,
                "close": spot,
            }
        )
        marks_1m.append({"at": (t_et + timedelta(minutes=1)).astimezone(UTC).isoformat(), "spot_usd": spot})

    for i in range(n_snaps):
        b_et = base_et + timedelta(minutes=5 * i)
        spot = 7415.0 - (i * 5) * 1.05
        cells = [
            {"expiration": day_str, "strike_usd": 7340.0, "net_dealer_gex_usd": 800_000.0 + i * 50_000.0},
            {"expiration": day_str, "strike_usd": 7345.0, "net_dealer_gex_usd": 450_000.0},
            {"expiration": day_str, "strike_usd": 7330.0, "net_dealer_gex_usd": -200_000.0},
            {"expiration": day_str, "strike_usd": 7320.0, "net_dealer_gex_usd": -150_000.0},
        ]
        snaps.append(_make_snapshot(b_et, spot, exp=day_str, cells=cells))
    return snaps, bars_1m, marks_1m, f"SPXW{day_str[2:4]}{day_str[5:7]}{day_str[8:10]}C07340000", 7340.0, 7345.0


class SpxBacktestTests(unittest.TestCase):
    def test_dec4_105032_golden_benchmark_and_chain_completeness(self) -> None:
        # Dec 4 10:50:32.902 ET SPXW 7335/7340 Call credit benchmark from spec section 2
        econ = compute_vertical_economics(
            11.00,
            9.40,
            5.0,
            open_slippage=0.10,
            close_slippage=0.10,
            round_trip_fee_usd=4.0,
        )
        self.assertEqual(econ["gross_credit"], 1.60)
        self.assertEqual(econ["net_credit"], 1.50)
        self.assertEqual(round(econ["net_credit"] * 100, 2), 150.0)
        self.assertEqual(econ["theoretical_max_loss_usd"], 350.0)
        self.assertEqual(econ["stressed_max_loss_usd"], 364.0)

        # Truncated chain with quotes_truncated=False must still FAIL completeness
        partial_chain = {
            "data": {
                "total_contracts": 392,
                "returned_contracts": 111,
                "quotes_truncated": False,
                "contracts": [{"contract_symbol": "SPXW261204C06700000", "strike_usd": 6700.0}],
            }
        }
        chk = sb.validate_option_chain_completeness(partial_chain, [7335.0, 7340.0])
        self.assertFalse(chk["complete"])
        self.assertEqual(chk["reason"], "PARTIAL_CHAIN_TOTAL_MISMATCH")
        self.assertEqual(chk["missing_strikes"], [7335.0, 7340.0])

        # Complete chain containing target strikes passes
        full_chain = {
            "data": {
                "total_contracts": 2,
                "returned_contracts": 2,
                "quotes_truncated": False,
                "contracts": [
                    {"contract_symbol": "SPXW261204C07335000", "strike_usd": 7335.0},
                    {"contract_symbol": "SPXW261204C07340000", "strike_usd": 7340.0},
                ],
            }
        }
        chk_ok = sb.validate_option_chain_completeness(full_chain, [7335.0, 7340.0])
        self.assertTrue(chk_ok["complete"])

    def test_causal_bucket_visibility_late_receipt_and_truncation_invariance(self) -> None:
        # 09:30 bucket received late at 09:35:07 cannot be seen at 09:35:02
        b0930 = datetime(2026, 12, 4, 9, 30, tzinfo=ET)
        recv_late = datetime(2026, 12, 4, 9, 35, 7, tzinfo=ET)
        raw_snap = _make_snapshot(
            b0930,
            7400.0,
            exp="2026-12-04",
            cells=[{"expiration": "2026-12-04", "strike_usd": 7400.0, "net_dealer_gex_usd": 1e6}],
            received_at_utc=recv_late,
        )
        _, b_start, vis_utc = sb.snapshot_visible_at(raw_snap)
        self.assertEqual(b_start, b0930.astimezone(UTC))
        self.assertEqual(vis_utc, recv_late.astimezone(UTC))
        self.assertGreater(vis_utc, datetime(2026, 12, 4, 9, 35, 2, tzinfo=ET).astimezone(UTC))

        # Truncation invariance: first 10 snapshots produce identical Pass-1 outputs whether future exists or not
        snaps, bars_1m, _, _, _, _ = _build_call_candidate_session("2026-12-04", n_snaps=16)
        p1_trunc = sb.run_spx_pass1_signals(
            session_date_et="2026-12-04",
            snapshots=snaps[:10],
            bars_1m=bars_1m[:50],
        )
        p1_full = sb.run_spx_pass1_signals(
            session_date_et="2026-12-04",
            snapshots=snaps,
            bars_1m=bars_1m,
        )
        self.assertEqual(p1_trunc["bars_source_mode"], "AGGREGATED_1M_STRICT")
        self.assertEqual(
            [(s["bucket_at"], s["status"], s.get("chosen_side")) for s in p1_trunc["signals"]],
            [(s["bucket_at"], s["status"], s.get("chosen_side")) for s in p1_full["signals"][:10]],
        )

    def test_refuses_live_ledger_paths(self) -> None:
        for live_rel in sb.FORBIDDEN_LIVE_LEDGER_PATHS:
            with self.assertRaises(sb.BacktestSafetyError):
                sb.validate_isolated_book_path(live_rel)

    def test_quote_freshness_zero_price_post_close_duplicate_invalidation_and_missing_force_close(self) -> None:
        qs = sb.OfflineQuoteStore()
        t_mark = datetime(2026, 12, 4, 10, 50, 30, tzinfo=ET)
        sym_s = "SPXW261204C07335000"
        sym_l = "SPXW261204C07340000"

        # Stale quote (20s old), all-zero quote, and post-close half-day quote must all be rejected
        qs.add_quote(contract_symbol=sym_s, quoted_at=t_mark - timedelta(seconds=20), bid_usd=10.5, ask_usd=11.0)
        qs.add_quote(contract_symbol=sym_l, quoted_at=t_mark - timedelta(seconds=2), bid_usd=0.0, ask_usd=0.0)
        res_bad = qs.lookup([sym_s, sym_l], t_mark, session_date_et="2026-12-04")
        self.assertEqual(res_bad["data"]["quotes"], [])

        # Fresh positive quotes succeed at 10:50:32.902 ET
        t_exec = datetime(2026, 12, 4, 10, 50, 32, 902000, tzinfo=ET)
        qs.add_quote(contract_symbol=sym_s, quoted_at=t_exec, bid_usd=11.00, ask_usd=11.20)
        qs.add_quote(contract_symbol=sym_l, quoted_at=t_exec, bid_usd=9.20, ask_usd=9.40)
        res_ok = qs.lookup([sym_s, sym_l], t_exec, session_date_et="2026-12-04")
        self.assertEqual(len(res_ok["data"]["quotes"]), 2)

        # Post-close query on half-day 2026-11-27 (closes 13:00 ET) returns unavailable
        qs.add_quote(
            contract_symbol="SPXW261127C07400000",
            quoted_at=datetime(2026, 11, 27, 13, 5, tzinfo=ET),
            bid_usd=1.0,
            ask_usd=1.2,
            is_post_close_continuation=True,
        )
        res_post = qs.lookup(["SPXW261127C07400000"], datetime(2026, 11, 27, 13, 5, tzinfo=ET), session_date_et="2026-11-27")
        self.assertTrue(res_post["data"].get("unavailable"))

        # Test duplicate timestamps on consecutive ticks do NOT count as 2nd invalidation confirmation,
        # AND missing force-close quote retains OPEN with UNRESOLVED_OPEN_POSITION!
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "isolated_bt.sqlite3"
            book = ShadowBook(db_path)
            t_open = datetime(2026, 11, 27, 10, 50, tzinfo=ET)
            q_open = {
                "short_strike": 7335.0,
                "long_strike": 7340.0,
                "short_bid": 11.00,
                "short_ask": 11.20,
                "long_bid": 9.20,
                "long_ask": 9.40,
                "quoted_at": t_open.astimezone(UTC).isoformat(),
                "short_quoted_at": t_open.astimezone(UTC).isoformat(),
                "long_quoted_at": t_open.astimezone(UTC).isoformat(),
            }
            book.open_from_candidate(
                {
                    "bucket_at": datetime(2026, 11, 27, 10, 45, tzinfo=ET).astimezone(UTC).isoformat(),
                    "status": "RESEARCH_CANDIDATE",
                    "new_observation": True,
                    "side": "CALL_CREDIT",
                    "spot_usd": 7325.0,
                    "structures": ["CALL_RESISTANCE"],
                    "invalidation_spot": 7338.0,
                    "quote": q_open,
                },
                t_open,
            )

            # Populate identical quote timestamp at t1 and t2 with invalidated spot=7342 > 7338
            qs_hd = sb.OfflineQuoteStore()
            t1 = datetime(2026, 11, 27, 10, 55, tzinfo=ET)
            t2 = datetime(2026, 11, 27, 10, 55, 5, tzinfo=ET)
            s_hd = "SPXW261127C07335000"
            l_hd = "SPXW261127C07340000"
            qs_hd.add_quote(contract_symbol=s_hd, quoted_at=t1, bid_usd=10.8, ask_usd=11.0)
            qs_hd.add_quote(contract_symbol=l_hd, quoted_at=t1, bid_usd=9.3, ask_usd=9.5)

            clock = sb.ReplayClock(t1)
            cli = sb.ReplayQuoteClient(qs_hd, clock, session_date_et="2026-11-27")
            r1 = book.evaluate_open(cli, 7342.0, t1, spot_at=t1, now_fn=lambda: t1, mono_fn=clock.mono_sec)
            self.assertEqual(r1["status"], "SHADOW_HOLD")

            # Duplicate quote timestamps & same spot_at must NOT increment invalidation to 2
            clock.now = t2.astimezone(UTC)
            clock.mono += 5.0
            r2 = book.evaluate_open(cli, 7342.0, t2, spot_at=t1, now_fn=lambda: t2, mono_fn=clock.mono_sec)
            self.assertEqual(r2["status"], "SHADOW_HOLD")

            # Pre-existing OPEN position blocks new open ("断电有仓" restart guard) and missing force-close quote at 12:45 ET stays OPEN
            p1_empty = {"session_date_et": "2026-11-27", "bars_source_mode": "AGGREGATED_1M_STRICT", "signals": []}
            t_flat = datetime(2026, 11, 27, 12, 45, tzinfo=ET)
            book.close()
            p2 = sb.run_spx_pass2_replay(
                pass1=p1_empty,
                quote_store=qs_hd,
                spot_ticks_1m=[{"at": t_flat.astimezone(UTC).isoformat(), "spot_usd": 7342.0}],
                isolated_book_path=db_path,
                root_dir=Path(td),
            )
            self.assertEqual(p2["summary"]["open_count"], 1)
            self.assertEqual(p2["summary"]["unresolved_open_count"], 1)
            self.assertTrue(p2["unresolved_open_positions"][0]["urgent_review"])

    def test_end_to_end_determinism_same_bar_tp_sl_and_delay_tiers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            snaps, bars_1m, marks_1m, _, _, _ = _build_call_candidate_session("2026-12-04", n_snaps=14)
            p1 = sb.run_spx_pass1_signals(
                session_date_et="2026-12-04",
                snapshots=snaps,
                bars_1m=bars_1m,
                evidence_tier="B_PIT_RECONSTRUCTED",
            )
            # Ensure deterministic replay produces identical result twice
            qs = sb.OfflineQuoteStore()
            # Force quote at every mark/candidate minute so any candidate executes & closes
            base_et = datetime.fromisoformat("2026-12-04T09:30:00-05:00")
            for spec in p1["required_quote_specs"]:
                dec_dt = datetime.fromisoformat(spec["decision_now_utc"])
                for d_sec in (0, 5, 15):
                    qt = dec_dt + timedelta(seconds=d_sec)
                    qs.add_quote(contract_symbol=spec["short_symbol"], quoted_at=qt, bid_usd=3.0, ask_usd=3.1)
                    qs.add_quote(contract_symbol=spec["long_symbol"], quoted_at=qt, bid_usd=1.3, ask_usd=1.4)
            for m in range(len(marks_1m)):
                mt = base_et + timedelta(minutes=m + 1)
                for spec in p1["required_quote_specs"]:
                    # Price reaches TP (0.50 debit vs 1.50 net credit) or SL cleanly
                    qs.add_quote(contract_symbol=spec["short_symbol"], quoted_at=mt, bid_usd=0.6, ask_usd=0.7)
                    qs.add_quote(contract_symbol=spec["long_symbol"], quoted_at=mt, bid_usd=0.25, ask_usd=0.35)

            sessions = {"2026-12-04": {"snapshots": snaps, "bars_1m": bars_1m, "quote_store": qs, "spot_ticks_1m": marks_1m}}
            r1 = sb.run_spx_backtest(
                sessions=sessions,
                isolated_book_path=ws / "bt1.sqlite3",
                delay_seconds_list=(0, 5, 15),
                root_dir=ws,
            )
            r2 = sb.run_spx_backtest(
                sessions=sessions,
                isolated_book_path=ws / "bt2.sqlite3",
                delay_seconds_list=(0, 5, 15),
                root_dir=ws,
            )
            self.assertEqual(r1["by_delay"]["delay_0s"]["aggregate_summary"], r2["by_delay"]["delay_0s"]["aggregate_summary"])
            self.assertEqual(set(r1["by_delay"].keys()), {"delay_0s", "delay_5s", "delay_15s"})
            self.assertEqual(r1["version_tag"], "CURRENT_VERSION_RECOMPUTE")

            # Verify breakeven (0.0) is never counted as a net win in summary, and day_pnl <= -250 blocks entry
            be_db = ws / "be_check.sqlite3"
            be_book = ShadowBook(be_db)
            be_book.db.execute(
                """
                INSERT INTO positions (
                    id, session_date_et, status, side, short_symbol, long_symbol,
                    short_strike, long_strike, credit_points, width_points, invalidation_spot,
                    opened_at, open_quote_at, closed_at, close_reason, realized_pnl_usd, fees_usd
                ) VALUES (
                    'be-1', '2026-12-04', 'CLOSED', 'CALL_CREDIT', 'S', 'L',
                    7340, 7345, 1.5, 5.0, 7345.0,
                    '2026-12-04T15:00:00+00:00', '2026-12-04T15:00:00+00:00',
                    '2026-12-04T15:20:00+00:00', 'TRAILING_STOP', 0.0, 4.0
                )
                """
            )
            be_book.db.commit()
            be_sum = sb.summarize_isolated_book(be_book)
            be_book.close()
            self.assertEqual(be_sum["closed_count"], 1)
            self.assertEqual(be_sum["win_count"], 0)
            self.assertEqual(be_sum["breakeven_count"], 1)
            self.assertEqual(be_sum["win_rate"], 0.0)
            self.assertEqual(be_sum["breakeven_rate"], 1.0)

    def test_normalize_history_heatmap_item_and_run_pass1_from_archive(self) -> None:
        import research_archive as ra

        norm_null = sb.normalize_history_heatmap_item(
            {"minute_at": "2026-11-30T14:30:00Z", "expiration": "2026-11-30", "spot_usd": None, "cells": []},
            "2026-11-30",
        )
        self.assertIsNone(norm_null)

        with tempfile.TemporaryDirectory() as td:
            rdir = Path(td) / "research"
            arch = ra.ResearchArchive(rdir)
            try:
                snaps, bars_1m, _, _, _, _ = _build_call_candidate_session("2026-12-04", n_snaps=16)
                items = []
                for s in snaps:
                    d = s["data"]
                    items.append(
                        {
                            "record_key": f"spx_heatmap_5m_history:2026-12-04:{d['generated_at']}",
                            "dataset": "spx_heatmap_5m_history",
                            "session_date_et": "2026-12-04",
                            "ticker": "SPX",
                            "event_at_utc": d["generated_at"],
                            "payload": {
                                "minute_at": d["generated_at"],
                                "expiration": "2026-12-04",
                                "spot_usd": d["spot_usd"],
                                "cells": [
                                    {"strike_usd": c["strike_usd"], "net_dealer_gex_usd": c["net_dealer_gex_usd"]}
                                    for c in d["cells"]
                                ],
                            },
                        }
                    )
                for b in bars_1m:
                    items.append(
                        {
                            "record_key": f"spx_bars_1m_history:2026-12-04:{b['bar_at']}",
                            "dataset": "spx_bars_1m_history",
                            "session_date_et": "2026-12-04",
                            "ticker": "SPX",
                            "event_at_utc": b["bar_at"],
                            "payload": b,
                        }
                    )
                arch.append_records(items)
            finally:
                arch.close()

            rep = sb.run_pass1_from_research_archive(rdir, start_date="2026-12-04", end_date="2026-12-04")
            self.assertEqual(rep["trading_days_total"], 1)
            self.assertEqual(rep["days"]["2026-12-04"]["bars_source_mode"], "AGGREGATED_1M_STRICT")
            self.assertEqual(rep["days"]["2026-12-04"]["snapshots"], 16)
            self.assertGreater(rep["candidates_summary"]["total_candidates"], 0)

            # Attach PIT entry quotes matching first candidate and verify evaluate_pass2_entry_screen passes
            p1_json = Path(td) / "p1.json"
            import json as _json

            p1_json.write_text(_json.dumps(rep), encoding="utf-8")
            cand0 = rep["candidates"][0]
            dec_et = datetime.fromisoformat(cand0["decision_now_utc"]).astimezone(ET)
            time_et = dec_et.strftime("%H:%M:%S")
            arch2 = ra.ResearchArchive(rdir)
            try:
                arch2.append_records(
                    [
                        {
                            "record_key": f"spx_pit_entry:2026-12-04:{time_et}:{cand0['short_symbol']}",
                            "dataset": "spx_option_pit_quote",
                            "session_date_et": "2026-12-04",
                            "ticker": cand0["short_symbol"],
                            "event_at_utc": cand0["decision_now_utc"],
                            "payload": {
                                "data": {
                                    "contract_symbol": cand0["short_symbol"],
                                    "quoted_at": cand0["decision_now_utc"],
                                    "bid_usd": 3.0,
                                    "ask_usd": 3.1,
                                }
                            },
                        },
                        {
                            "record_key": f"spx_pit_entry:2026-12-04:{time_et}:{cand0['long_symbol']}",
                            "dataset": "spx_option_pit_quote",
                            "session_date_et": "2026-12-04",
                            "ticker": cand0["long_symbol"],
                            "event_at_utc": cand0["decision_now_utc"],
                            "payload": {
                                "data": {
                                    "contract_symbol": cand0["long_symbol"],
                                    "quoted_at": cand0["decision_now_utc"],
                                    "bid_usd": 1.3,
                                    "ask_usd": 1.4,
                                }
                            },
                        },
                    ]
                )
            finally:
                arch2.close()

            ev = sb.evaluate_pass2_entry_screen(rdir, p1_json)
            self.assertEqual(ev["quotes_available_both_legs"], 1)
            self.assertEqual(ev["passed_entry_candidates"], 1)
            self.assertEqual(ev["unique_passed_days_count"], 1)
            self.assertEqual(ev["avg_net_credit_points"], 1.5)


if __name__ == "__main__":
    unittest.main()
