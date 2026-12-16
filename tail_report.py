"""Pure local Markdown & JSON renderer for Stage-A SPX tail observer previews and quality reports."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import tempfile
from typing import Any
from zoneinfo import ZoneInfo

from tail_engine import PREVIEW_CHECKPOINTS, VERSION

ET = ZoneInfo("America/New_York")


def _fmt_et(iso_ts: str | None) -> str:
    if not iso_ts:
        return "N/A"
    try:
        dt = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        return dt.astimezone(ET).strftime("%H:%M:%S.%f")[:-3] + " ET"
    except ValueError:
        return str(iso_ts)


def _fmt_num(val: float | int | None, digits: int = 2, signed: bool = False) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, int) and digits == 0:
        return f"{val:+d}" if signed else f"{val}"
    return (f"{float(val):+.{digits}f}" if signed else f"{float(val):.{digits}f}")


def render_checkpoint_card(snap: dict[str, Any]) -> str:
    """Render one read-only local preview card (Stage A observability format)."""
    sess = snap["session_date_et"]
    label_et = snap["label_et"]
    status = snap["status"]
    cid = snap["checkpoint_id"]
    origin = snap.get("replay_origin")
    origin_tag = (
        f" · [{origin}]"
        if origin in ("RECONSTRUCTED_NO_LIVE_SNAPSHOT", "LIVE_DIGEST_MISMATCH")
        else ""
    )
    lines = [
        f"### SPX 尾盘观察｜{label_et}｜{status}{origin_tag}",
        f"- 日期与档型：`{sess}` · `mode={snap['mode']}` · `checkpoint={cid}` · `version={snap['version']}`",
        (
            f"- 时钟审计：计划 `{_fmt_et(snap.get('scheduled_at_utc'))}` · "
            f"数据截点 `{_fmt_et(snap.get('data_cutoff_utc') or snap.get('input_cutoff_utc'))}` · "
            f"冻结 `{_fmt_et(snap.get('frozen_at_utc') or snap.get('issued_at_utc'))}` · "
            f"持久化 `{_fmt_et(snap.get('persisted_at_utc'))}`（偏移 `{snap.get('scheduled_to_issued_ms')} ms`）"
        ),
    ]
    if snap.get("unavailable_reasons"):
        lines.append(f"- 质量/缺口说明：`{', '.join(snap['unavailable_reasons'])}`")

    for mk, m in (snap.get("minutes") or {}).items():
        obs = m.get("observed") or {}
        if obs.get("tick_count", 0) > 0:
            lines.append(
                f"- 分钟窗 `{mk}`（`{m['window_start_et']}–{m['window_end_et']} ET`，**{m['quality_class']}**）："
                f"样本 O/H/L/C `{_fmt_num(obs['sample_open'])} / {_fmt_num(obs['sample_high'])} / {_fmt_num(obs['sample_low'])} / {_fmt_num(obs['sample_close'])}`，"
                f"Δ `{_fmt_num(obs['delta_pts'], 2, signed=True)}`，振幅 `{_fmt_num(obs['range_pts'])}`，"
                f"实体 `{_fmt_num(obs['body_pct'])}%`（`{obs['body_pct_int']}%`），翻面 `{obs['flips']}`；"
                f"源秒 `{obs['distinct_source_seconds']}/60`（{obs['tick_count']} 点），最大间隙 `{obs['max_gap_sec']}s`，最大接收延迟 `{obs['max_delay_ms']} ms`"
            )
        else:
            lines.append(
                f"- 分钟窗 `{mk}`（`{m['window_start_et']}–{m['window_end_et']} ET`，**{m['quality_class']}**）："
                f"0 点（`{', '.join(m.get('unavailable_reasons') or ['NO_TICKS'])}`）"
            )

    extra = snap.get("extra_obs") or {}
    if "first_tick_55" in extra:
        ft = extra["first_tick_55"]
        if ft:
            lines.append(
                f"- 55 分首笔观测：`{_fmt_num(ft['price'])}` @ `{_fmt_et(ft['event_at_utc'])}`"
                f"（接收延迟 `{ft.get('src_to_rx_ms', ft.get('delay_ms'))} ms` · 可用延迟 `{ft.get('rx_to_avail_ms', 'N/A')} ms`，非官方开盘价）"
            )
        else:
            lines.append("- 55 分首笔观测：缺失（[T, T+3s) 内无合格原生 SPX 点）")
    if "last_visible_spx" in extra:
        lv = extra["last_visible_spx"]
        if lv and lv.get("verified") and lv.get("price") is not None:
            lines.append(f"- {lv['label']}：`{_fmt_num(lv['price'])}` @ `{_fmt_et(lv['event_at_utc'])}`")
        elif lv and lv.get("raw_price") is not None:
            lines.append(
                f"- 收盘原始尾值（未验证）：`{_fmt_num(lv['raw_price'])}` @ `{_fmt_et(lv.get('event_at_utc'))}`"
                f"（`{lv.get('label', 'UNVERIFIED_RAW_TAIL_SPX')}`：`{lv.get('reason')}`）"
            )
        else:
            lines.append(f"- 收盘尾值：`PENDING`（`{(lv or {}).get('reason') or 'NO_VALID_TAIL_SPX'}`）")

    sp_blk = snap.get("straddle_space") or {}
    sp = sp_blk.get("space")
    if sp_blk.get("status") == "OK" and sp is not None:
        lines.append(
            f"- 同步跨式空间（最近 SPXW `{sp['strike']:g}`，距现货 `{sp['distance_pts']}` pt，两腿差 `{sp['leg_diff_ms']} ms`）："
            f"`W = {sp['straddle_width_w']:.2f}`（Call mid `{sp['call_mid']:.2f}` + Put mid `{sp['put_mid']:.2f}`）→ "
            f"参考带 **`{sp['lower_bound']:.2f} .. {sp['upper_bound']:.2f}`**（{sp['scale_note']}）"
        )
        lines.append(
            f"  - 报价时间戳：`{sp['call_symbol']}` `{_fmt_et(sp['call_quoted_at_utc'])}` · `{sp['put_symbol']}` `{_fmt_et(sp['put_quoted_at_utc'])}`"
        )
    else:
        otm_c = len(sp_blk.get("otm_calls") or [])
        otm_p = len(sp_blk.get("otm_puts") or [])
        lines.append(
            f"- 同步跨式空间：`空缺`（`{sp_blk.get('reason') or 'UNAVAILABLE'}`｜"
            f"最近见 Call={bool(sp_blk.get('near_call'))}, Put={bool(sp_blk.get('near_put'))}｜"
            f"{sp_blk.get('otm_visibility_note', '可见合约（未证明相邻档完整）')} C={otm_c}/P={otm_p}）"
        )

    fl = snap.get("flow_health") or {}
    lines.append(
        f"- Flow / GEX 域健康：`Flow {fl.get('status', 'UNKNOWN')}`"
        f"（截止有效 SPXW `{fl.get('active_orders_count', 0)}` 笔，Call `${fl.get('call_premium_usd', 0):,.0f}` / Put `${fl.get('put_premium_usd', 0):,.0f}`，"
        f"未知撤销 `{fl.get('unattributable_cancels', 0)}`）；"
        f"`GEX {snap.get('gex_health', {}).get('status', 'UNVERIFIED')}`"
    )
    lines.append(
        f"- 摘要与声明：digest `{str(snap.get('input_digest_sha256') or '')[:12]}` · "
        f"持久化水线 `{json.dumps(snap.get('persisted_watermarks') or snap.get('domain_watermarks') or {}, sort_keys=True)}` · {snap.get('disclaimer')}"
    )
    return "\n".join(lines)


def render_quality_report(
    session_date_et: str,
    *,
    mode: str,
    accounting: dict[str, dict[str, Any]],
    latencies: dict[str, dict[str, Any]],
    gaps: list[dict[str, Any]],
    checkpoints: list[dict[str, Any]],
    runtime_stats: dict[str, Any],
    accounting_status: str = "VERIFIED",
    live_match_summary: dict[str, Any] | None = None,
) -> str:
    """Render full Stage-A sampling quality, accounting conservation, latency, and gap report."""
    lines = [
        f"# SPX 尾盘观察 Stage A 质量与回放报告（{session_date_et} · `{mode}`）",
        "",
        f"- 版本：`{VERSION}`",
        f"- 峰值内存 RSS：`{runtime_stats.get('peak_rss_mb', 'N/A')} MB`｜库体积（含 WAL）：`{runtime_stats.get('db_size_bytes', 'N/A')} bytes`",
        f"- 计数证据状态：`{accounting_status}`",
    ]
    if live_match_summary:
        lines.append(
            f"- 实盘冻结一致性：应有 `{live_match_summary.get('expected_checkpoints', 0)}` 个 · "
            f"已冻结 `{live_match_summary.get('live_frozen_count', 0)}` · "
            f"匹配 `{live_match_summary.get('matched_count', 0)}` · "
            f"失配 `{live_match_summary.get('mismatched_count', 0)}` · "
            f"错窗 `{live_match_summary.get('missed_count', 0)}` · "
            f"缺失 `{live_match_summary.get('missing_live_count', 0)}` · "
            f"全量通过 `{bool(live_match_summary.get('all_expected_matched'))}`"
        )
    lines.extend([
        "",
        "## 1. 分域计数守恒核对（`received = rejected + coalesced + dropped + pending + persisted`）",
        "",
        "| 域 | received | rejected | coalesced | dropped | pending | persisted | 守恒校验 |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ])
    for dom in ("index", "option_quote", "flow", "control"):
        row = accounting.get(dom) or {}
        row_status = str(row.get("status") or accounting_status)
        if row_status == "UNKNOWN":
            lines.append(f"| `{dom}` | UNKNOWN | UNKNOWN | UNKNOWN | UNKNOWN | UNKNOWN | UNKNOWN | UNKNOWN |")
            continue
        rec = int(row.get("received", 0))
        rej = int(row.get("rejected", 0))
        coa = int(row.get("coalesced", 0))
        drp = int(row.get("dropped", 0))
        pnd = int(row.get("pending", 0))
        prs = int(row.get("persisted", 0))
        ok = (row_status == "VERIFIED") and (pnd == 0) and (rec == (rej + coa + drp + pnd + prs))
        lines.append(f"| `{dom}` | {rec} | {rej} | {coa} | {drp} | {pnd} | {prs} | {'PASS' if ok else 'MISMATCH'} |")

    lines.extend([
        "",
        "## 2. 分域与检查点时延分布（ms）",
        "",
        "| 指标 | 总样本 | p50 | p95 | max | 覆盖时段 / 运行批次 |",
        "|---|---:|---:|---:|---:|---|",
    ])
    for metric_name, stat in sorted(latencies.items()):
        w_s = f"{_fmt_et(stat.get('window_start_utc'))}..{_fmt_et(stat.get('window_end_utc'))}"
        runs = ",".join(stat.get("run_ids") or ([stat["run_id"]] if stat.get("run_id") else []))
        trunc = "（直方图全量聚合）" if stat.get("truncated") else ""
        lines.append(
            f"| `{metric_name}` | {stat.get('total_count', stat.get('count', 0))} | {stat.get('p50', 'N/A')} | "
            f"{stat.get('p95', 'N/A')} | {stat.get('max', 'N/A')} | `{w_s}` {runs}{trunc} |"
        )

    lines.extend([
        "",
        "## 3. 检查点质量覆盖汇总",
        "",
        "| 检查点 | 时间(ET) | 来源 | 状态 | 分钟分级 | 跨式空间 | Flow 状态 | digest |",
        "|---|---|---|---|---|---|---|---|",
    ])
    for cp in checkpoints:
        m_items = list((cp.get("minutes") or {}).values())
        m_cls = m_items[0]["quality_class"] if m_items else "N/A"
        sp_st = (cp.get("straddle_space") or {}).get("status", "N/A")
        fl_st = (cp.get("flow_health") or {}).get("status", "N/A")
        dig = str(cp.get("input_digest_sha256") or "")[:10]
        origin_raw = cp.get("replay_origin")
        if origin_raw in ("LIVE_DIGEST_MATCHED", "MATCHED_LIVE_SNAPSHOT"):
            orig = "LIVE_MATCH"
        elif origin_raw == "LIVE_DIGEST_MISMATCH":
            orig = "LIVE_MISMATCH"
        elif origin_raw == "RECONSTRUCTED_NO_LIVE_SNAPSHOT":
            orig = "RECONSTRUCTED"
        else:
            orig = cp.get("mode", "N/A")
        lines.append(f"| `{cp['checkpoint_id']}` | {cp['label_et']} | `{orig}` | `{cp['status']}` | `{m_cls}` | `{sp_st}` | `{fl_st}` | `{dig}` |")

    lines.extend(["", "## 4. 独立故障与缺口记录", ""])
    if not gaps:
        lines.append("- 本次无记录到的队列丢弃、断连或写盘降级缺口。")
    else:
        for g in gaps[:50]:
            src_u = " [源时间未知]" if g.get("source_ts_unknown") else ""
            lines.append(
                f"- `[{g.get('domain')}]` `{g.get('gap_kind')}`{src_u} (lost={g.get('lost_count', 0)}, {g.get('window_start_utc')} .. {g.get('window_end_utc')}): {g.get('notes')}"
            )

    lines.extend(["", "## 5. 默认三张本地预览卡（15:51 / 15:55 / 16:01 或半日市等价点）", ""])
    preview_cps = [cp for cp in checkpoints if cp["checkpoint_id"] in PREVIEW_CHECKPOINTS]
    for cp in preview_cps:
        lines.append(render_checkpoint_card(cp))
        lines.append("")
    return "\n".join(lines)


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def write_local_preview_bundle(
    out_dir: Path,
    *,
    session_date_et: str,
    mode: str,
    checkpoints: list[dict[str, Any]],
    report_payload: dict[str, Any],
    report_md: str,
) -> dict[str, Any]:
    """Persist deterministic Stage-A preview cards and quality report uniquely keyed by artifact ID."""
    root = Path(out_dir) / session_date_et
    cards_dir = root / "cards"
    written: list[str] = []

    preview_blocks: list[str] = [f"# SPX 尾盘观察 · 三卡本地预览（{session_date_et} · `{mode}`）\n"]
    for cp in checkpoints:
        cid = cp["checkpoint_id"]
        art_key = f"{session_date_et}_{VERSION}_{mode}_{cp['event_type']}_{cid}"
        md_txt = render_checkpoint_card(cp) + "\n"
        c_json = cards_dir / f"{art_key}.json"
        c_md = cards_dir / f"{art_key}.md"
        _atomic_write_text(c_json, json.dumps(cp, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
        _atomic_write_text(c_md, md_txt)
        written.extend([str(c_json), str(c_md)])
        if cid in PREVIEW_CHECKPOINTS:
            preview_blocks.append(md_txt)

    p3_path = root / f"preview_3cards_{VERSION}_{mode}.md"
    r_md_path = root / f"quality_report_{VERSION}_{mode}.md"
    r_json_path = root / f"quality_report_{VERSION}_{mode}.json"
    _atomic_write_text(p3_path, "\n".join(preview_blocks))
    _atomic_write_text(r_md_path, report_md)
    _atomic_write_text(r_json_path, json.dumps(report_payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    written.extend([str(p3_path), str(r_md_path), str(r_json_path)])
    return {
        "out_dir": str(root),
        "preview_3cards_md": str(p3_path),
        "quality_report_md": str(r_md_path),
        "quality_report_json": str(r_json_path),
        "files_count": len(written),
    }
