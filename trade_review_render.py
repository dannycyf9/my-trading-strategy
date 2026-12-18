"""Deterministic Markdown & UTF-16 budget-safe Discord page renderer for daily trade reviews."""

from __future__ import annotations

from datetime import datetime
import json
import re
from typing import Any

from discord_notifier import build_payload, utf16_len, validate_embed_budget
from trade_review_data import content_sha256, fmt_et_hms, parse_ts_strict

SECRET_PATTERNS = (
    re.compile(r"https://discord\.com/api/webhooks/[0-9]+/[A-Za-z0-9_-]{20,}"),
    re.compile(r"\bnw_[A-Za-z0-9_-]{12,}\b"),
    re.compile(r"\bAIza[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"YEHANGSHE_API_KEY\s*=\s*\S+"),
)

MAX_PAGE_FIELDS = 12
MAX_FIELD_UTF16 = 900
MAX_EMBED_UTF16 = 4800


def assert_no_secrets(text: str) -> str:
    for pat in SECRET_PATTERNS:
        if pat.search(text):
            raise ValueError("rendered output matched potential secret pattern")
    return text


def fmt_signed_usd(val: float | None) -> str:
    if val is None:
        return "未知"
    if abs(val) < 0.005:
        return "$0.00"
    sign = "+" if val > 0 else "−"
    return f"{sign}${abs(val):,.2f}"


def fmt_usd(val: float | None) -> str:
    if val is None:
        return "未知"
    return f"${val:,.2f}"


def fmt_spot(val: float | None) -> str:
    if val is None:
        return "未记录"
    return f"{val:.2f}"


def _short_trade_label(trade: dict[str, Any]) -> str:
    eng = trade["engine"]
    ticker = trade.get("ticker") or ""
    legs = trade.get("legs") or []
    if eng == "spx_vertical" and len(legs) == 2:
        s0, s1 = legs[0].get("strike"), legs[1].get("strike")
        side = str(trade.get("direction") or "")
        tag = "C" if "CALL" in side else ("P" if "PUT" in side else "")
        return f"SPX 卖{s0:g}{tag}/买{s1:g}{tag} ×{trade.get('quantity') or 1}"
    if legs:
        leg = legs[0]
        strike = leg.get("strike")
        right = leg.get("right") or ""
        exp = str(leg.get("expiration") or "")
        exp_short = exp[5:].replace("-", "/") if len(exp) == 10 else exp
        if strike is not None:
            return f"{ticker} {exp_short} {strike:g}{right} ×{trade.get('quantity') or 1}".strip()
    return f"{ticker} ×{trade.get('quantity') or 1}".strip()


def _split_text_utf16(text: str, max_units: int = MAX_FIELD_UTF16) -> list[str]:
    """Split text cleanly at newline or word boundaries keeping every chunk <= max_units UTF-16."""
    clean = str(text or "").strip()
    if not clean:
        return []
    if utf16_len(clean) <= max_units:
        return [clean]
    chunks: list[str] = []
    cur_lines: list[str] = []
    for line in clean.splitlines():
        cand = "\n".join([*cur_lines, line]) if cur_lines else line
        if utf16_len(cand) <= max_units:
            cur_lines.append(line)
            continue
        if cur_lines:
            chunks.append("\n".join(cur_lines))
            cur_lines = []
        if utf16_len(line) <= max_units:
            cur_lines = [line]
        else:
            # Hard-split long single line without exceeding UTF-16 limit or breaking surrogate pairs
            buf = ""
            for ch in line:
                if utf16_len(buf + ch) > max_units:
                    chunks.append(buf)
                    buf = ch
                else:
                    buf += ch
            if buf:
                cur_lines = [buf]
    if cur_lines:
        chunks.append("\n".join(cur_lines))
    return chunks


def _chunk_field_parts(name: str, body: str, trade_id: str | None = None) -> list[dict[str, Any]]:
    """Split an oversized field body into labeled continuation fields without silent truncation."""
    parts = _split_text_utf16(body, MAX_FIELD_UTF16)
    if len(parts) <= 1:
        return [{"name": name[:256], "value": parts[0] if parts else "（空）", "inline": False}]
    out: list[dict[str, Any]] = []
    total = len(parts)
    prefix = f"[{trade_id}] " if trade_id and trade_id not in name else ""
    for idx, part in enumerate(parts, 1):
        suffix = f"（续 {idx}/{total}）" if idx > 1 else f"（{idx}/{total}）"
        fname = f"{prefix}{name} {suffix}".strip()[:256]
        out.append({"name": fname, "value": part, "inline": False})
    return out


def _render_summary_fields(report: dict[str, Any]) -> list[dict[str, Any]]:
    counts = report["counts"]
    totals = report["totals"]
    fields: list[dict[str, Any]] = []

    if report["unresolved"] or report["warnings"] or report["status"] != "OK":
        alert_lines: list[str] = []
        for u in report["unresolved"][:5]:
            alert_lines.append(f"• 未结/待核 {u['trade_key']} ({u['status_as_of']})：{u.get('reason') or '需人工确认'}")
        for w in report["warnings"][:4]:
            alert_lines.append(f"• {w}")
        if report["stream_anomalies_count"]:
            alert_lines.append(f"• 流健康非 CONNECTED 记录：{report['stream_anomalies_count']} 条")
        if alert_lines:
            fields.extend(_chunk_field_parts("⚠️ 未结持仓与异常告警", "\n".join(alert_lines)))

    cov = totals.get("coverage") or {
        "engines_ok": sum(1 for b in report["by_engine"].values() if b.get("db_status") == "OK"),
        "engines_total": len(report["by_engine"]),
        "net_known": counts["closed_today"] - counts["unknown_net"],
        "gross_known": counts["closed_today"],
        "fees_known": counts["closed_today"],
        "reconciled": totals.get("reconciled_closed_count", 0),
        "closed_total": counts["closed_today"],
    }
    if totals["ledger_net_usd"] is not None and totals["gross_usd"] is not None and totals["fees_usd"] is not None:
        money_line = (
            f"账面毛损益 {fmt_signed_usd(totals['gross_usd'])}，费用 {fmt_usd(totals['fees_usd'])}，"
            f"全平净额 {fmt_signed_usd(totals['ledger_net_usd'])}"
            + (f"（已核验 {totals['reconciled_closed_count']} 笔净额 {fmt_signed_usd(totals.get('known_verified_net_usd'))}）"
               if totals["unreconciled_closed_count"] else "")
            + "。"
        )
    else:
        sub_parts: list[str] = []
        if totals.get("known_gross_usd") is not None:
            sub_parts.append(f"已知毛损益 {fmt_signed_usd(totals['known_gross_usd'])} ({cov['gross_known']}/{cov['closed_total']})")
        if totals.get("known_fees_usd") is not None:
            sub_parts.append(f"已知费用 {fmt_usd(totals['known_fees_usd'])} ({cov['fees_known']}/{cov['closed_total']})")
        if totals.get("known_ledger_net_usd") is not None:
            sub_parts.append(f"已知净额小计 {fmt_signed_usd(totals['known_ledger_net_usd'])} ({cov['net_known']}/{cov['closed_total']})")
        sub_txt = "；".join(sub_parts) if sub_parts else "无可用已知金额小计"
        money_line = (
            f"完整汇总未知（可读引擎 {cov['engines_ok']}/{cov['engines_total']}，"
            f"净额覆盖 {cov['net_known']}/{cov['closed_total']}、毛额 {cov['gross_known']}/{cov['closed_total']}、费用 {cov['fees_known']}/{cov['closed_total']}）；"
            f"{sub_txt}。"
        )
    overview = (
        f"今日开仓 {counts['opened_today']} 笔，今日全平 {counts['closed_today']} 笔"
        f"（{counts['wins']} 盈 / {counts['losses']} 亏 / {counts['breakeven']} 平"
        + (f" / {counts['unknown_net']} 缺净额" if counts["unknown_net"] else "")
        + f"），截至 {report['cutoff_et_label']} 未平 {counts['open_as_of_cutoff']} 笔（跨日未平 {counts['carryover_open']} 笔）。\n"
        + money_line
    )
    fields.extend(_chunk_field_parts("总览口径（本地影子模拟·含费用）", overview))

    eng_lines: list[str] = []
    for eng, b in report["by_engine"].items():
        if b["db_status"] != "OK":
            eng_lines.append(f"• **{b['label']}**：读取异常（{b['db_status']}），完整净额未知（不计为零交易）")
            continue
        if b["opened_today"] == 0 and b["closed_today"] == 0 and b["open_as_of_cutoff"] == 0 and b.get("anomalous_count", 0) == 0:
            note = b["monitoring_note"] or "无开仓记录"
            eng_lines.append(f"• **{b['label']}**：开0 / 平0｜$0.00（{note}）")
        else:
            if b["ledger_net_usd"] is not None:
                net_seg = f"净额 {fmt_signed_usd(b['ledger_net_usd'])}"
            elif b.get("known_ledger_net_usd") is not None:
                anom_note = f"·含异常 {b['anomalous_count']}" if b.get("anomalous_count") else ""
                net_seg = f"净额未知（已知小计 {fmt_signed_usd(b['known_ledger_net_usd'])}，{b.get('net_known_count', 0)}/{b['closed_today']}{anom_note}）"
            else:
                anom_note = f"·含异常 {b['anomalous_count']}" if b.get("anomalous_count") else ""
                net_seg = f"净额未知（{b.get('net_known_count', 0)}/{b['closed_today']}{anom_note}）"
            eng_lines.append(
                f"• **{b['label']}**：开 {b['opened_today']} / 全平 {b['closed_today']}"
                f"（{b['wins']}盈 {b['losses']}亏）｜{net_seg}"
                + (f"｜在途 {b['open_as_of_cutoff']}" if b["open_as_of_cutoff"] else "")
                + (f"｜异常 {b['anomalous_count']}" if b.get("anomalous_count") else "")
            )
    fields.extend(_chunk_field_parts("分引擎明细（四账本隔离·不含F1）", "\n".join(eng_lines)))

    # Top notable losses
    trade_by_key = {t["trade_key"]: t for t in report["trades"]}
    hl_lines: list[str] = []
    for key in report["notable_loss_keys"][:3]:
        t = trade_by_key.get(key)
        if not t:
            continue
        inv = t["investigation"]
        alts = [a for a in inv["alternatives"] if a.get("status") == "TRIGGERED" and a.get("delta_usd") is not None]
        alt_txt = f"可重放 {alts[0]['rule_id']} 差额 {fmt_signed_usd(alts[0]['delta_usd'])}" if alts else inv["avoidability"]
        hl_lines.append(
            f"• **{t['native_id']} ({_short_trade_label(t)})** {fmt_signed_usd(t['net_usd'])}｜{inv['primary_candidate']}｜{alt_txt}"
        )
    if hl_lines:
        fields.extend(_chunk_field_parts("重点亏损追查", "\n".join(hl_lines)))

    # Counterfactual & investigation coverage
    cov_lines = [f"亏损调查覆盖：{counts['losses']}/{counts['losses']} 笔净亏损已逐笔归因。"]
    flow_vers = report["counterfactuals"].get("flow_o2_by_version") or {}
    for ver, fs in flow_vers.items():
        excl_str = ", ".join(f"{k}:{v}" for k, v in (fs.get("excluded_counts") or {}).items()) or "无"
        cov_lines.append(
            f"• Flow {ver} O2 对照：合格 {fs['eligible_closed']} 笔中配对 {fs['paired_count']} 笔"
            f"（赢{fs['winners_paired']}/亏{fs['losers_paired']}），触发 {fs['o2_triggered_count']} 笔"
            f"（赢触发{fs['o2_winners_triggered']}/亏触发{fs['o2_losers_triggered']}），"
            f"基线 {fmt_signed_usd(fs['baseline_net_usd'])} → O2 {fmt_signed_usd(fs['o2_net_usd'])}"
            f"（差 {fmt_signed_usd(fs['o2_delta_usd'])}，排除：{excl_str}）。"
        )
        if ver != "flow-gex-1.0":
            st_cnts = fs.get("ict_status_counts") or {}
            st_desc = ", ".join(f"{k}:{v}" for k, v in sorted(st_cnts.items())) or "无帧"
            cov_lines.append(
                f"• Flow {ver} ICT 观察：有效就绪 {fs.get('ict_ready_count', 0)} 笔 / 触发 {fs.get('ict_triggered_count', 0)} 笔 / "
                f"无有效观测 {fs.get('ict_no_valid_obs_count', 0)} 笔（帧状态：{st_desc}）。"
            )
    if report.get("research_note"):
        cov_lines.append(report["research_note"])
    fields.extend(_chunk_field_parts("调查与反事实覆盖", "\n".join(cov_lines)))
    return fields


def _render_trade_card_field(trade: dict[str, Any]) -> tuple[str, str]:
    eng_lbl = trade.get("engine_label") or str(trade.get("engine") or "UNKNOWN")
    short = _short_trade_label(trade)
    status = trade["status_as_of"]
    net_lbl = fmt_signed_usd(trade["net_usd"]) if status == "CLOSED" else f"[{status}]"
    title = f"[{trade['native_id']}] {eng_lbl} · {short} ｜ {net_lbl}"

    en = trade.get("entry") or {}
    ex = trade.get("exit")
    in_t = fmt_et_hms(en.get("decided_at")) or "N/A"
    in_qt = fmt_et_hms(en.get("quote_at")) or "N/A"
    in_px = en.get("option_or_spread_price")
    in_px_s = f"{in_px:.2f}" if in_px is not None else "未知"

    spot_val = en.get("spot")
    if spot_val is not None and en.get("spot_source") == "DECISION_COT_CONTEXT":
        in_spot_str = f"{fmt_spot(spot_val)}（决策上下文现货，时间未知）"
    else:
        in_spot_str = fmt_spot(spot_val)

    lines = [
        f"入场：{in_t} ET（报价 {in_qt}）@ {in_px_s} ({en.get('price_basis') or ''})｜入场现货：{in_spot_str}",
        f"入场依据：{en.get('reason_text') or en.get('reason_code') or '未记录'}",
    ]
    if en.get("gate_facts"):
        lines.append("门禁记录：" + "；".join(str(g) for g in en["gate_facts"][:3]))

    path_blk = trade.get("path") or {}
    if ex is not None:
        out_t = fmt_et_hms(ex.get("decided_at")) or "N/A"
        out_qt = fmt_et_hms(ex.get("quote_at")) or "N/A"
        out_px = ex.get("option_or_spread_price")
        out_px_s = f"{out_px:.2f}" if out_px is not None else "未知"
        roi_s = f"{trade['roi_pct']:+.2f}%" if trade.get("roi_pct") is not None else "N/A"
        lines.append(
            f"退出：{out_t} ET（报价 {out_qt}）@ {out_px_s}｜出场现货：{fmt_spot(ex.get('spot'))}｜ROI {roi_s}"
        )
        lines.append(
            f"退出原因：{ex.get('reason_code') or 'UNKNOWN'}｜峰值价/ROI：{path_blk.get('peak_option_price')}/{path_blk.get('peak_roi_pct')}%｜费用 {fmt_usd((trade.get('costs') or {}).get('fees_usd'))}"
        )
    elif status in ("INVALID_CLOSED_AT", "INVALID_CLOSED_ORDER", "INVALID_OPENED_AT", "DUPLICATE_KEY_CONFLICT"):
        recon = trade.get("reconciliation") or {}
        raw_net_s = fmt_signed_usd(recon.get("ledger_net_usd")) if recon.get("ledger_net_usd") is not None else "未知"
        lines.append(
            f"状态：{status}（{recon.get('reason') or '时间/结构异常，未计入正常合计'}）｜原账面净额：{raw_net_s}"
        )
    else:
        lines.append(f"状态：{status}（截至 {fmt_et_hms(en.get('decided_at'))} 后仍未全平）｜追踪线：{path_blk.get('trailing_stop_display')}")

    if trade.get("reductions"):
        r_str = "；".join(
            f"{r['event_date_et']} 减{r['sold_qty']}@{r['exit_price']} ({fmt_signed_usd(r.get('net_pnl_usd'))})"
            for r in trade["reductions"]
        )
        lines.append(f"分批减仓：{r_str}")

    if trade["reconciliation"]["status"] != "RECONCILED" and status == "CLOSED":
        lines.append(f"对账提示：{trade['reconciliation']['status']} — {trade['reconciliation'].get('reason')}")
    return title, "\n".join(lines)


def _render_loss_card_field(trade: dict[str, Any]) -> tuple[str, str]:
    inv = trade["investigation"]
    short = _short_trade_label(trade)
    title = f"亏损追查 [{trade['native_id']}] {short} ｜ {fmt_signed_usd(trade['net_usd'])}"
    lines = [
        f"归因分级：{inv['primary_candidate']}（证据等级 {inv['evidence_grade']}）｜可避免性：**{inv['avoidability']}**",
        "已核事实：" + "；".join(inv["verified_facts"][:3]),
    ]
    if inv["contributing_factors"]:
        lines.append("直接原因：" + "；".join(inv["contributing_factors"][:2]))
    for alt in inv["alternatives"]:
        rule_id = alt["rule_id"]
        if rule_id == "flow-ict-exhaustion-v2":
            samp = alt.get("ict_sampling_status") or alt["status"]
            if alt["status"] == "TRIGGERED":
                lines.append(
                    f"ICT 观察 (`{rule_id}`, 采样 `{samp}` / {alt.get('trigger_reason') or 'EXHAUSTION'} @ {fmt_et_hms(alt.get('first_action_at'))} ET / {alt.get('price')})："
                    f"模拟净额 {fmt_signed_usd(alt.get('net_usd'))} vs 基线 {fmt_signed_usd(alt.get('baseline_net_usd'))}"
                    f"（差额 {fmt_signed_usd(alt.get('delta_usd'))}；加压后 {fmt_signed_usd(alt.get('stress_net_usd'))}）"
                )
            elif alt["status"] == "NO_TRIGGER":
                lines.append(f"ICT 观察 (`{rule_id}`, 采样 `{samp}`)：有效无信号，未触发提前退出（差额 $0.00）。")
            elif alt["status"] == "UNKNOWN_NO_VALID_OBSERVATION":
                lines.append(f"ICT 观察 (`{rule_id}`, 采样 `{samp}`)：未知（{alt.get('excluded_reason')}，无有效正股衰竭采样）。")
            else:
                lines.append(f"ICT 观察 (`{rule_id}`, 采样 `{samp}`)：{alt['status']}（{alt.get('excluded_reason')}）")
            continue
        if alt["status"] == "TRIGGERED":
            lines.append(
                f"替代规则 `{rule_id}`（触发于 {fmt_et_hms(alt['first_action_at'])} ET @ {alt['price']}）："
                f"模拟净额 {fmt_signed_usd(alt['net_usd'])} vs 基线 {fmt_signed_usd(alt['baseline_net_usd'])} "
                f"（差额 {fmt_signed_usd(alt['delta_usd'])}；加压后 {fmt_signed_usd(alt['stress_net_usd'])}）"
            )
        elif alt["status"] == "NO_TRIGGER":
            lines.append(f"替代规则 `{rule_id}`：未触发，结果与基线相同。")
        else:
            lines.append(f"替代规则 `{rule_id}`：{alt['status']}（{alt.get('excluded_reason')}）")
    if inv["unknowns"]:
        lines.append("未知/缺口：" + "；".join(inv["unknowns"][:2]))
    lines.append(f"下一步核验：{inv['next_check']}")
    return title, "\n".join(lines)


def _pack_fields_into_pages(fields: list[dict[str, Any]], *, page_kind_title: str, title_prefix: str, session_date_et: str, footer_meta: str, first_signal_id_base: str) -> list[dict[str, Any]]:
    """Pack inline=False fields greedily while preserving trade boundaries and strict UTF-16 budgets."""
    pages: list[dict[str, Any]] = []
    cur: list[dict[str, Any]] = []

    def _fits(cand_fields: list[dict[str, Any]]) -> bool:
        if len(cand_fields) > MAX_PAGE_FIELDS:
            return False
        total = utf16_len(f"{title_prefix} · {page_kind_title} (99/99)") + utf16_len(footer_meta)
        for f in cand_fields:
            total += utf16_len(f["name"]) + utf16_len(f["value"])
        return total <= MAX_EMBED_UTF16

    for fld in fields:
        if not cur:
            cur.append(fld)
            continue
        if _fits([*cur, fld]):
            cur.append(fld)
        else:
            pages.append({"kind_title": page_kind_title, "fields": cur})
            cur = [fld]
    if cur:
        pages.append({"kind_title": page_kind_title, "fields": cur})
    return pages


def build_discord_pages(
    report: dict[str, Any],
    *,
    report_id: str,
    revision: int = 1,
    intraday_preview: bool = False,
) -> list[dict[str, Any]]:
    """Build deterministic, budget-validated Discord Rich Embed pages from frozen review report."""
    session = report["session_date_et"]
    ver_tag = f"r{revision:03d}"
    totals = report["totals"]
    if totals["ledger_net_usd"] is not None:
        summary_kind_title = f"收盘汇总｜净额 {fmt_signed_usd(totals['ledger_net_usd'])}"
    elif totals.get("known_ledger_net_usd") is not None:
        summary_kind_title = f"收盘汇总｜完整净额未知（已知小计 {fmt_signed_usd(totals['known_ledger_net_usd'])}）"
    else:
        summary_kind_title = "收盘汇总｜净额未知（缺库/缺字段）"
    rev_badge = f" · 更正 {ver_tag}" if revision > 1 else ""
    intraday_badge = " · [盘中预览禁发]" if intraday_preview else ""
    partial_badge = " · [PARTIAL]" if report["status"] == "PARTIAL" else ""
    base_prefix = f"四引擎盘后复盘（{session}{rev_badge}{intraday_badge}{partial_badge}）"
    footer_meta = f"交易日 {session} · {ver_tag} · 本地影子模拟（无券商订单）"

    raw_pages: list[dict[str, Any]] = []
    summary_fields = _render_summary_fields(report)
    raw_pages.extend(
        _pack_fields_into_pages(
            summary_fields,
            page_kind_title=summary_kind_title,
            title_prefix=base_prefix,
            session_date_et=session,
            footer_meta=footer_meta,
            first_signal_id_base=report_id,
        )
    )

    trade_fields: list[dict[str, Any]] = []
    for t in report["trades"]:
        name, body = _render_trade_card_field(t)
        trade_fields.extend(_chunk_field_parts(name, body, t["native_id"]))
    if trade_fields:
        trade_fields.append({"name": "账本边界说明", "value": "仅统计四引擎主/影子账本，已排除 Flow F1_SHADOW 容量拒单对照与研究未入场信号。", "inline": False})
        raw_pages.extend(
            _pack_fields_into_pages(
                trade_fields,
                page_kind_title="逐笔开平仓（ET）",
                title_prefix=base_prefix,
                session_date_et=session,
                footer_meta=footer_meta,
                first_signal_id_base=report_id,
            )
        )

    trade_by_key = {t["trade_key"]: t for t in report["trades"]}
    loss_fields: list[dict[str, Any]] = []
    for key in report["notable_loss_keys"]:
        t = trade_by_key.get(key)
        if not t:
            continue
        name, body = _render_loss_card_field(t)
        loss_fields.extend(_chunk_field_parts(name, body, t["native_id"]))
    if loss_fields:
        raw_pages.extend(
            _pack_fields_into_pages(
                loss_fields,
                page_kind_title="逐笔亏损调查",
                title_prefix=base_prefix,
                session_date_et=session,
                footer_meta=footer_meta,
                first_signal_id_base=report_id,
            )
        )

    total_pages = len(raw_pages)
    rendered_pages: list[dict[str, Any]] = []
    for idx, page in enumerate(raw_pages, 1):
        sig_id = f"trade-review-{report_id}-p{idx:03d}"
        embed_title = f"📊 {idx}/{total_pages} · {session} {page['kind_title']}{rev_badge}{intraday_badge}{partial_badge}"[:256]
        embed_footer = f"{idx}/{total_pages} · {footer_meta} · {sig_id}"[:2048]
        event = {
            "event_type": "report",
            "title_prefix": "四引擎盘后逐笔复盘",
            "strategy_version": f"trade-review-{ver_tag}",
            "signal_id": sig_id,
            "session_date_et": session,
            "embed_title": embed_title,
            "embed_fields": page["fields"],
            "embed_footer": embed_footer,
            "reason": f"第 {idx}/{total_pages} 页：{page['kind_title']}",
        }
        payload = build_payload(event)
        budget = validate_embed_budget(payload, max_fields=MAX_PAGE_FIELDS, max_field_value=MAX_FIELD_UTF16, max_embed_total=MAX_EMBED_UTF16)
        assert_no_secrets(json.dumps(payload, ensure_ascii=False))
        rendered_pages.append({
            "page_num": idx,
            "total_pages": total_pages,
            "signal_id": sig_id,
            "kind_title": page["kind_title"],
            "utf16_total": budget["utf16_total"],
            "fields_count": budget["fields_count"],
            "payload_hash": content_sha256(payload),
            "event": event,
            "payload": payload,
        })
    return rendered_pages


def render_markdown(report: dict[str, Any], *, revision: int = 1, intraday_preview: bool = False) -> str:
    """Render full deterministic Chinese Markdown review report from frozen JSON."""
    session = report["session_date_et"]
    counts = report["counts"]
    totals = report["totals"]
    cov = totals.get("coverage") or {
        "engines_ok": sum(1 for b in report["by_engine"].values() if b.get("db_status") == "OK"),
        "engines_total": len(report["by_engine"]),
        "net_known": counts["closed_today"] - counts["unknown_net"],
        "gross_known": counts["closed_today"],
        "fees_known": counts["closed_today"],
        "reconciled": totals.get("reconciled_closed_count", 0),
        "closed_total": counts["closed_today"],
    }
    if totals["ledger_net_usd"] is not None and totals["gross_usd"] is not None and totals["fees_usd"] is not None:
        summary_line = (
            f"- 账面汇总：毛损益 **{fmt_signed_usd(totals['gross_usd'])}**｜费用 **{fmt_usd(totals['fees_usd'])}**｜全平净额 **{fmt_signed_usd(totals['ledger_net_usd'])}**"
            + (f"｜已核验净额 **{fmt_signed_usd(totals.get('known_verified_net_usd'))}**" if totals["unreconciled_closed_count"] else "")
        )
    else:
        summary_line = (
            f"- 账面汇总：**完整汇总未知**（可读引擎 {cov['engines_ok']}/{cov['engines_total']}，净额覆盖 {cov['net_known']}/{cov['closed_total']}、"
            f"毛额 {cov['gross_known']}/{cov['closed_total']}、费用 {cov['fees_known']}/{cov['closed_total']}）｜"
            f"已知毛损益 {fmt_signed_usd(totals.get('known_gross_usd'))}｜已知费用 {fmt_usd(totals.get('known_fees_usd'))}｜"
            f"已知净额小计 {fmt_signed_usd(totals.get('known_ledger_net_usd'))}"
        )
    lines = [
        f"# 四引擎盘后逐笔复盘（{session} · r{revision:03d}）",
        "",
        f"- 截至时间（ET）：`{report['cutoff_et_label']}` (`{report['cutoff_utc']}`)",
        f"- 报告状态：`{report['status']}`" + (" · **[盘中预览·禁止发送]**" if intraday_preview else ""),
        f"- 交易口径：今日开仓 **{counts['opened_today']}** 笔｜今日全平 **{counts['closed_today']}** 笔（{counts['wins']} 盈 / {counts['losses']} 亏 / {counts['breakeven']} 平）｜未平 **{counts['open_as_of_cutoff']}** 笔（跨日 {counts['carryover_open']} 笔）",
        summary_line,
        "",
    ]
    if report.get("research_note"):
        lines.extend([report["research_note"], ""])
    if report["unresolved"] or report["warnings"]:
        lines.extend(["## 0. 未结持仓与异常告警", ""])
        for u in report["unresolved"]:
            lines.append(f"- `{u['trade_key']}` ({u['status_as_of']})：{u.get('reason') or '需人工确认'}")
        for w in report["warnings"]:
            lines.append(f"- {w}")
        lines.append("")

    lines.extend([
        "## 1. 分引擎汇总",
        "",
        "| 引擎 | 库状态 | 今日开仓 | 今日全平 | 盈 / 亏 | 在途 | 全平净额 | 扫描/监控覆盖 |",
        "|---|---|---:|---:|---:|---:|---:|---|",
    ])
    for eng, b in report["by_engine"].items():
        wl = f"{b['wins']} / {b['losses']}" if b["db_status"] == "OK" else "N/A"
        if b["db_status"] != "OK":
            net_s = f"未知 ({b['db_status']})"
        elif b["ledger_net_usd"] is not None:
            net_s = fmt_signed_usd(b["ledger_net_usd"])
        elif b.get("known_ledger_net_usd") is not None:
            anom_note = f"，含异常 {b['anomalous_count']}" if b.get("anomalous_count") else ""
            net_s = f"未知（已知 {fmt_signed_usd(b['known_ledger_net_usd'])}，{b.get('net_known_count', 0)}/{b['closed_today']}{anom_note}）"
        elif b.get("anomalous_count"):
            net_s = f"未知（含 {b['anomalous_count']} 笔时间/数据异常）"
        else:
            net_s = "未知"
        lines.append(
            f"| {b['label']} | `{b['db_status']}` | {b['opened_today']} | {b['closed_today']} | {wl} | {b['open_as_of_cutoff']} | {net_s} | {b['monitoring_note']} |"
        )
    lines.append("")

    lines.extend(["## 2. 逐笔开平仓时间线", ""])
    if not report["trades"]:
        lines.append("当日无符合条件的开仓、平仓或跨日持仓记录。")
    else:
        for t in report["trades"]:
            name, body = _render_trade_card_field(t)
            lines.append(f"### {name}")
            lines.append("")
            for b_line in body.splitlines():
                lines.append(f"- {b_line}")
            lines.append("")

    lines.extend(["## 3. 逐笔亏损调查与反事实对照", ""])
    trade_by_key = {t["trade_key"]: t for t in report["trades"]}
    if not report["notable_loss_keys"]:
        lines.append("当日无已全平净亏损交易。")
    else:
        for key in report["notable_loss_keys"]:
            t = trade_by_key[key]
            name, body = _render_loss_card_field(t)
            lines.append(f"### {name}")
            lines.append("")
            for b_line in body.splitlines():
                lines.append(f"- {b_line}")
            lines.append("")

    flow_vers = report["counterfactuals"].get("flow_o2_by_version") or {}
    if flow_vers:
        lines.extend(["## 4. Flow 反事实对照汇总（含全部合格盈利单与亏损单）", ""])
        for ver, fs in flow_vers.items():
            lines.append(
                f"- `{ver}` ({fs['experiment']})：状态 `{fs['status']}`｜合格 {fs['eligible_closed']} 笔，"
                f"配对 {fs['paired_count']} 笔（赢 {fs['winners_paired']} / 亏 {fs['losers_paired']}），"
                f"触发 O2 {fs['o2_triggered_count']} 笔（赢触发 {fs['o2_winners_triggered']} / 亏触发 {fs['o2_losers_triggered']}），"
                f"基线 {fmt_signed_usd(fs['baseline_net_usd'])} vs O2 {fmt_signed_usd(fs['o2_net_usd'])}"
                f"（净差 {fmt_signed_usd(fs['o2_delta_usd'])}；加压 $10/张：{fmt_signed_usd(fs['stress_baseline_usd'])} vs {fmt_signed_usd(fs['stress_o2_usd'])}）。"
            )
            if ver != "flow-gex-1.0":
                st_cnts = fs.get("ict_status_counts") or {}
                st_desc = ", ".join(f"{k}:{v}" for k, v in sorted(st_cnts.items())) or "无帧"
                lines.append(
                    f"  - ICT 观察汇总：有效就绪 {fs.get('ict_ready_count', 0)} 笔 / 触发 {fs.get('ict_triggered_count', 0)} 笔 / "
                    f"无有效观测 {fs.get('ict_no_valid_obs_count', 0)} 笔（帧状态：{st_desc}）。"
                )
        lines.append("")

    lines.append("本地影子模拟 · 无券商订单 · 单日复盘不自动修改策略或风控参数。")
    return assert_no_secrets("\n".join(lines) + "\n")


def render_discord_preview_markdown(pages: list[dict[str, Any]], report: dict[str, Any]) -> str:
    """Render readable local preview of all paginated Discord embeds."""
    lines = [
        f"# Discord 盘后复盘分页预览（{report['session_date_et']} · 共 {len(pages)} 页）",
        "",
        "仅本地预览，未向 Discord 发送任何消息。",
        "",
    ]
    for p in pages:
        emb = p["payload"]["embeds"][0]
        lines.append(f"## {emb['title']}")
        lines.append("")
        lines.append(f"- `signal_id`: `{p['signal_id']}` · `utf16_total`: {p['utf16_total']}/{MAX_EMBED_UTF16} · `fields`: {p['fields_count']}/{MAX_PAGE_FIELDS}")
        lines.append("")
        for fld in emb["fields"]:
            lines.append(f"**{fld['name']}**")
            lines.append("")
            lines.append(fld["value"])
            lines.append("")
        lines.append(f"> {emb['footer']['text']}")
        lines.append("")
        lines.append("---")
        lines.append("")
    return assert_no_secrets("\n".join(lines))
