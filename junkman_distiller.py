#!/usr/bin/env python3
"""Dual-mode Junkman knowledge distiller, archive seeder, RSI tracker, and static site exporter."""

from __future__ import annotations

import argparse
import base64
import fcntl
import getpass
import hashlib
import json
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

import secrets_loader

ET = ZoneInfo("America/New_York")
REPO_ROOT = Path(__file__).resolve().parent
DEFAULT_HUB_DIR = REPO_ROOT / "knowledge_hub"
DEFAULT_ARCHIVE_DIR = REPO_ROOT / "research_archive"
DEFAULT_UI_TEMPLATE = REPO_ROOT / "junkman_web_ui.html"

VALID_EVIDENCE_TIERS = ("图文已确认", "文字证据", "待图验证", "研究假设")
LEGACY_RSI_STATUSES = ("CANDIDATE", "WATCHING", "IMPLEMENTED", "REJECTED")
RSI_LIFECYCLE_STAGES = (
    "OBSERVED",
    "HYPOTHESIS",
    "BACKTEST_CHECK",
    "HUMAN_APPROVED",
    "DEPLOYED",
    "POST_MONITOR",
    "REJECTED",
)
LEGACY_TO_LIFECYCLE_STAGE: dict[str, str] = {
    "CANDIDATE": "HYPOTHESIS",
    "WATCHING": "BACKTEST_CHECK",
    "IMPLEMENTED": "DEPLOYED",
    "REJECTED": "REJECTED",
}
RSI_STAGE_ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "OBSERVED": {"OBSERVED", "HYPOTHESIS", "REJECTED"},
    "HYPOTHESIS": {"HYPOTHESIS", "BACKTEST_CHECK", "REJECTED"},
    "BACKTEST_CHECK": {"BACKTEST_CHECK", "HUMAN_APPROVED", "HYPOTHESIS", "REJECTED"},
    "HUMAN_APPROVED": {"HUMAN_APPROVED", "DEPLOYED", "BACKTEST_CHECK", "REJECTED"},
    "DEPLOYED": {"DEPLOYED", "POST_MONITOR", "BACKTEST_CHECK", "REJECTED"},
    "POST_MONITOR": {"POST_MONITOR", "DEPLOYED", "REJECTED"},
    "REJECTED": {"REJECTED", "OBSERVED", "HYPOTHESIS"},
}
VALID_RSI_STATUSES = (
    "CANDIDATE",
    "WATCHING",
    "IMPLEMENTED",
    "REJECTED",
    "OBSERVED",
    "HYPOTHESIS",
    "BACKTEST_CHECK",
    "HUMAN_APPROVED",
    "DEPLOYED",
    "POST_MONITOR",
)
_EVIDENCE_TIER_RANK = {"研究假设": 1, "待图验证": 2, "文字证据": 3, "图文已确认": 4}

MAX_IMAGES_PER_PROMPT = 8
MAX_IMAGE_BYTES = 4 * 1024 * 1024

_CF_PROJECT_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,57}$")
_CF_BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]{1,64}$")
_PAGES_DEV_URL_RE = re.compile(r"https://[A-Za-z0-9._-]+\.pages\.dev")

ENGINE_CAPABILITY_SUMMARY = """
现有 4 套实盘研究/影子模拟引擎现状（生成 RSI 提案时避免重复已落地功能，优先提出差异化增量或参数优化）：
1. spx_vertical.py / market_monitor.py (SPX 0DTE 双向垂直价差卖方)
   - 已落地：A–G 双向对称结构、高波动 ATR/Spot>=0.28% 或 VIX1D>=25 禁开、外侧35%箱体防逆势、30m正GEX墙体持续性检验、50%激活/+25%锁利/+75%止盈棘轮、宽点差 Stops-on-Hold、Clean-Mid 止损与 13:00 ET 强平。
2. gex_buyer_strategy.py / gex_buyer_monitor.py (15只核心标的 GEX 0DTE/1DTE 买方)
   - 已落地：3层评分>=55、SHORT_GAMMA_AVALANCHE 紫→黄真空瀑布识别、10:30 ET 负GEX增仓极性分水岭、-22% 2-tick 硬止损 + 宽点差 Stops-on-Hold + +150% 标的端 ATR/Delta 自适应吊灯、0DTE 15:40 ET 强平。
3. flow_strategy.py / flow_monitor.py (Flow 异常大单 × GEX 归因)
   - 已落地：OPRA 绑股多腿/对倒条件码过滤、ISO_OPENING/SWEEP/LOB_OPENING 确信度分级、非对称大紫规则（ABOVE_BROKEN_PW / ABOVE_SQUEEZE_TRAP）、2–45 DTE、Ask入场/Bid出场、-20% 硬止损/+50% 回吐20pp移动止盈。
4. desk_overlays.py / spx_pulse_desk.py / pulse_t3_paper.py (多标的脉冲微结构观察台 & T3+ 0DTE 影子)
   - 已落地：买卖翻多空、承接吸收、4门0DTE点火、SPX×QQQ 跨指数 SMT 背离、开盘池双扫顺势/单扫反转、Dual-CISD 防假突破、Daye QT 序列与 Q4 衰竭防追锁、U型 Variance Clock + 25Δ Skew 微结构预警、09:30 1st P.FVG / IFVG / 15:30 MOC 海龟汤。
""".strip()

_TICKER_PATTERNS = (
    "SPX", "SPXW", "SPY", "QQQ", "NQ", "ES", "YM", "RTY", "IWM",
    "NVDA", "TSLA", "AAPL", "MSFT", "META", "AMD", "PLTR", "MU", "DELL", "HPE", "VIX", "VIX1D",
)

_CATEGORY_KEYWORDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("GEX与紫墙", ("gex", "紫", "黄线", "pw", "cw", "anchor", "gamma", "墙", "吸铁", "瀑布", "正gamma", "负gamma")),
    ("开盘与双指微结构", ("开盘", "9:30", "9:45", "9:50", "10:20", "双指", "双扫", "单扫", "smt", "es", "nq", "vwap", "moc", "15:30", "qt", "q4")),
    ("SMC与ICT", ("fvg", "ifvg", "ob", "cisd", "liquidity", "流动性", "bsl", "ssl", "macro", "sweep", "失衡", "回收", "假突破")),
    ("OPRA期权流与Skew", ("flow", "大单", "opra", "ask", "bid", "sweep", "iso", "skew", "iv", "dte", "put", "call", "oi", "vol")),
    ("动态出场与风控", ("止损", "止盈", "tp1", "tp2", "回吐", "点差", "spread", "风控", "仓位", "强平", "保本", "作废", "回撤")),
    ("盘前准备", ("盘前", "easy mode", "m7", "亚盘", "欧盘", "pdh", "pdl", "watchlist", "跳空", "缺口")),
)


class DistillationError(RuntimeError):
    """Raised when LLM distillation or external JSON application fails."""


def _scrub_secret(text: str, secret: str | None) -> str:
    if not secret:
        return text
    return text.replace(secret, "***REDACTED***")


def _slug_id(prefix: str, text: str) -> str:
    digest = hashlib.sha1(text.encode("utf-8")).hexdigest()[:10]
    return f"{prefix}-{digest}"


def _et_today() -> str:
    return datetime.now(ET).date().isoformat()


def _format_et_hhmm(raw_ts: str) -> str:
    s = str(raw_ts or "").strip()
    if not s:
        return "--:--"
    try:
        norm = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(norm)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(ET).strftime("%H:%M")
    except ValueError:
        return "--:--"


def list_raw_dates(hub_dir: Path | str = DEFAULT_HUB_DIR) -> list[str]:
    raw_dir = Path(hub_dir) / "raw"
    if not raw_dir.exists():
        return []
    dates: list[str] = []
    for p in raw_dir.glob("*.jsonl"):
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", p.stem):
            dates.append(p.stem)
    return sorted(dates, reverse=True)


def load_raw_messages(hub_dir: Path | str, date_et: str) -> list[dict[str, Any]]:
    raw_file = Path(hub_dir) / "raw" / f"{date_et}.jsonl"
    if not raw_file.exists():
        return []
    dedup: dict[str, dict[str, Any]] = {}
    for idx, line in enumerate(raw_file.read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        mid = str(row.get("message_id") or "").strip() or f"row-{idx}"
        dedup[mid] = row
    rows = list(dedup.values())
    rows.sort(key=lambda r: (str(r.get("timestamp") or ""), str(r.get("message_id") or "")))
    return rows


def _read_attachment_excerpts(hub: Path, msg: dict[str, Any], max_chars: int = 6000) -> list[tuple[str, str]]:
    excerpts: list[tuple[str, str]] = []
    for rel in msg.get("local_attachments") or []:
        if not isinstance(rel, str) or not rel.strip():
            continue
        candidate = (hub / rel).resolve()
        try:
            candidate.relative_to(hub.resolve())
        except ValueError:
            continue
        if not candidate.exists() or not candidate.is_file():
            continue
        if candidate.suffix.lower() not in (".md", ".markdown", ".txt", ".json", ".csv", ".log", ".yaml", ".yml"):
            continue
        try:
            text = candidate.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            continue
        if text:
            if len(text) > max_chars:
                text = text[:max_chars].rstrip() + "\n...(已截断，完整内容见本地附件)"
            excerpts.append((rel, text))
    return excerpts


def build_daily_bundle(
    hub_dir: Path | str,
    date_et: str,
    messages: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    hub = Path(hub_dir)
    msgs = load_raw_messages(hub, date_et) if messages is None else list(messages)
    bundles_dir = hub / "bundles"
    bundles_dir.mkdir(parents=True, exist_ok=True)

    image_paths: list[str] = []
    transcript_lines: list[str] = []
    compact_msgs: list[dict[str, Any]] = []
    for msg in msgs:
        hhmm = _format_et_hhmm(str(msg.get("timestamp") or ""))
        author = str(msg.get("author") or "junk_man").strip()
        uid = str(msg.get("author_id") or "").strip()
        ch = str(msg.get("channel_name") or msg.get("channel_id") or "").strip()
        body = str(msg.get("text") or msg.get("content") or "").strip()
        loc_imgs = [str(x) for x in (msg.get("local_images") or []) if isinstance(x, str) and x.strip()]
        abs_imgs = [str((hub / rel).resolve()) for rel in loc_imgs]
        image_paths.extend(abs_imgs)
        att_excerpts = _read_attachment_excerpts(hub, msg)

        header = f"- [{hhmm} ET] #{ch} | {author}" + (f" (uid={uid})" if uid else "") + f" | id={msg.get('message_id', '')}"
        transcript_lines.append(header)
        if body:
            transcript_lines.append(f"  {body}")
        for ap in abs_imgs:
            transcript_lines.append(f"  [本地截图]: {ap}")
        for rel_att, att_text in att_excerpts:
            transcript_lines.append(f"  [本地文档附件 {rel_att}]:\n{att_text}")
        compact_msgs.append({
            "message_id": msg.get("message_id", ""),
            "timestamp": msg.get("timestamp", ""),
            "et_hhmm": hhmm,
            "channel_name": ch,
            "author": author,
            "author_id": uid,
            "text": body,
            "local_images": loc_imgs,
            "abs_images": abs_imgs,
            "local_attachments": [str(x) for x in (msg.get("local_attachments") or []) if isinstance(x, str) and x.strip()],
        })

    bundle_json_path = bundles_dir / f"{date_et}_bundle.json"
    bundle_md_path = bundles_dir / f"{date_et}_bundle.md"

    bundle_payload = {
        "date_et": date_et,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "message_count": len(compact_msgs),
        "image_count": len(image_paths),
        "messages": compact_msgs,
        "abs_image_paths": image_paths,
        "apply_command": f"python3 junkman_distiller.py --apply-distillation {bundles_dir / f'{date_et}_antigravity.json'}",
    }
    bundle_json_path.write_text(json.dumps(bundle_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    md_sections = [
        f"# junk_man 每日离线蒸馏数据包｜{date_et} (ET)",
        "",
        f"- 原始消息数：`{len(compact_msgs)}`",
        f"- 本地截图数：`{len(image_paths)}`",
        f"- 回写命令：`{bundle_payload['apply_command']}`",
        "",
        "## 现有 4 套量化引擎底座（RSI 对比基线）",
        ENGINE_CAPABILITY_SUMMARY,
        "",
        "## 当日原始发言与本地截图路径",
        *(transcript_lines if transcript_lines else ["（当日暂无已采集的 junk_man 原文消息）"]),
        "",
        "## 给 Antigravity / 人工蒸馏的输出 JSON 规范",
        "请阅读以上全部文字与 `[本地截图]`，输出严格 JSON（包含 `title`, `one_line_summary`, `knowledge_points`, `ticker_rules`, `self_check_questions`, `rsi_proposals`, `data_notes`），然后用 `--apply-distillation` 回写。",
    ]
    bundle_md_path.write_text("\n".join(md_sections) + "\n", encoding="utf-8")
    return {
        "bundle_json": str(bundle_json_path),
        "bundle_md": str(bundle_md_path),
        "message_count": len(compact_msgs),
        "image_count": len(image_paths),
    }


def _normalize_evidence_tier(raw: str) -> str:
    val = str(raw or "").strip()
    if val in VALID_EVIDENCE_TIERS:
        return val
    if "图" in val and "确认" in val:
        return "图文已确认"
    if "假设" in val:
        return "研究假设"
    if "待" in val or "图" in val:
        return "待图验证"
    return "文字证据"


def _normalize_rsi_status(raw: str) -> str:
    val = str(raw or "").strip().upper()
    if val in VALID_RSI_STATUSES:
        return val
    return "CANDIDATE"


def _to_lifecycle_stage(raw: str) -> str:
    val = str(raw or "").strip().upper()
    if val in LEGACY_TO_LIFECYCLE_STAGE:
        return LEGACY_TO_LIFECYCLE_STAGE[val]
    if val in RSI_LIFECYCLE_STAGES:
        return val
    return "HYPOTHESIS"


def _normalize_rsi_fp_text(text: Any) -> str:
    s = str(text or "").strip().lower()
    s = re.sub(r"[\[【(（]\s*(?:事前|事后|盘前|盘后|修订|更新|v\d+(?:\.\d+)?)\s*[\]】)）]", "", s)
    s = re.sub(r"（实测累计[^）]*）", "", s)
    s = re.sub(r"已在\s*\d+\s*个交易日累计发生\s*\d+\s*笔[^。；;\n]*", "", s)
    s = re.sub(r"\s*(?:当日|事前)\s*junkman\s*交叉印证：.*$", "", s)
    s = re.sub(r"\s*事后复盘参考：.*$", "", s)
    s = re.sub(r"[（(]\s*(?:修改|修订|补充|备注)[^)）]*[)）]", "", s)
    # Collapse whitespace & non-semantic separators only; preserve +/- signs, <>= comparators, %, digits, units
    s = re.sub(r"[\s\u3000·•|,，。；;:：_]+", "", s)
    return s


def _proposal_content_fingerprint(item: dict[str, Any]) -> str:
    """Hash stable hypothesis semantics (stripping revision/pre-post/counter noise) to dedup versions."""
    parts = [
        str(item.get("engine") or "").strip().upper(),
        _normalize_rsi_fp_text(item.get("title") or ""),
        str(item.get("target_file") or "").strip().lower(),
        _normalize_rsi_fp_text(item.get("hypothesis") or ""),
        _normalize_rsi_fp_text(item.get("suggested_change") or ""),
    ]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


def _clamp_new_proposal_stage(raw_status: str, raw_stage: str, *, allow_initial_status: bool) -> tuple[str, str]:
    st_in = _normalize_rsi_status(raw_status or "CANDIDATE")
    lg_in = _to_lifecycle_stage(raw_stage or st_in)
    if allow_initial_status:
        return st_in, lg_in
    # Untrusted imports / new proposals can never bypass human review to HUMAN_APPROVED/DEPLOYED/POST_MONITOR
    if lg_in in ("OBSERVED", "HYPOTHESIS", "BACKTEST_CHECK") and st_in in ("OBSERVED", "HYPOTHESIS", "CANDIDATE", "WATCHING", "BACKTEST_CHECK"):
        return st_in, lg_in
    return "CANDIDATE", "HYPOTHESIS"


def normalize_distilled_record(
    raw_obj: dict[str, Any],
    *,
    date_et: str,
    mode: str,
    raw_message_count: int = 0,
    image_count: int = 0,
    bundle_path: str = "",
) -> dict[str, Any]:
    obj = raw_obj if isinstance(raw_obj, dict) else {}
    kps_out: list[dict[str, Any]] = []
    for idx, kp in enumerate(obj.get("knowledge_points") or []):
        if not isinstance(kp, dict):
            continue
        title = str(kp.get("title") or f"知识点 {idx + 1}").strip()
        summary = str(kp.get("summary") or kp.get("content") or "").strip()
        if not title and not summary:
            continue
        quotes_out: list[dict[str, Any]] = []
        for q in kp.get("raw_quotes") or []:
            if isinstance(q, dict):
                qtext = str(q.get("text") or "").strip()
                if qtext:
                    raw_ts = str(q.get("timestamp") or q.get("created_at") or q.get("ts") or "").strip()
                    q_hhmm = str(q.get("et_hhmm") or "").strip()
                    q_date = str(q.get("date_et") or "").strip()
                    if raw_ts:
                        try:
                            ts_s = raw_ts[:-1] + "+00:00" if raw_ts.endswith("Z") else raw_ts
                            dt_q = datetime.fromisoformat(ts_s)
                            if dt_q.tzinfo is not None:
                                dt_et = dt_q.astimezone(ET)
                                if not re.fullmatch(r"\d{2}:\d{2}", q_hhmm):
                                    q_hhmm = dt_et.strftime("%H:%M")
                                if not q_date:
                                    q_date = dt_et.date().isoformat()
                        except ValueError:
                            pass
                    if not q_hhmm:
                        q_hhmm = "--:--"
                    q_rec: dict[str, Any] = {
                        "et_hhmm": q_hhmm,
                        "text": qtext,
                        "message_id": str(q.get("message_id") or "").strip(),
                    }
                    if raw_ts:
                        q_rec["timestamp"] = raw_ts
                    if q_date:
                        q_rec["date_et"] = q_date
                    q_imgs = [str(x).strip() for x in (q.get("local_images") or []) if str(x).strip()]
                    if q_imgs:
                        q_rec["local_images"] = q_imgs
                    quotes_out.append(q_rec)
            elif isinstance(q, str) and q.strip():
                quotes_out.append({"et_hhmm": "--:--", "text": q.strip(), "message_id": ""})
        kp_rec: dict[str, Any] = {
            "id": str(kp.get("id") or f"{date_et}-kp-{idx + 1}").strip(),
            "title": title,
            "category": str(kp.get("category") or "综合观察").strip(),
            "tickers": [str(t).strip().upper() for t in (kp.get("tickers") or []) if str(t).strip()],
            "tags": [str(t).strip() for t in (kp.get("tags") or []) if str(t).strip()],
            "evidence_tier": _normalize_evidence_tier(str(kp.get("evidence_tier") or "文字证据")),
            "summary": summary,
            "when_to_use": str(kp.get("when_to_use") or "待补充触发条件").strip(),
            "invalidation": str(kp.get("invalidation") or "待补充失效边界").strip(),
            "case_example": str(kp.get("case_example") or "").strip(),
            "raw_quotes": quotes_out,
            "local_images": [str(x).strip() for x in (kp.get("local_images") or []) if str(x).strip()],
        }
        if str(kp.get("et_hhmm") or "").strip():
            kp_rec["et_hhmm"] = str(kp.get("et_hhmm")).strip()
        if str(kp.get("timestamp") or "").strip():
            kp_rec["timestamp"] = str(kp.get("timestamp")).strip()
        if str(kp.get("date_et") or "").strip():
            kp_rec["date_et"] = str(kp.get("date_et")).strip()
        kps_out.append(kp_rec)

    ticker_rules: list[dict[str, str]] = []
    for tr in obj.get("ticker_rules") or []:
        if isinstance(tr, dict):
            tk = str(tr.get("ticker") or "").strip().upper()
            cond = str(tr.get("condition") or tr.get("rule") or "").strip()
            if tk or cond:
                ticker_rules.append({"ticker": tk or "MARKET", "condition": cond})

    self_checks: list[dict[str, str]] = []
    for sq in obj.get("self_check_questions") or []:
        if isinstance(sq, dict):
            q_s = str(sq.get("question") or "").strip()
            h_s = str(sq.get("hint") or sq.get("answer") or "").strip()
            if q_s:
                self_checks.append({"question": q_s, "hint": h_s})

    rsi_out: list[dict[str, Any]] = []
    for idx, rp in enumerate(obj.get("rsi_proposals") or []):
        if not isinstance(rp, dict):
            continue
        r_title = str(rp.get("title") or "").strip()
        if not r_title:
            continue
        engine = str(rp.get("engine") or "ALL").strip()
        r_id = str(rp.get("id") or _slug_id("rsi", f"{date_et}:{engine}:{r_title}")).strip()
        imp_st, imp_lg = _clamp_new_proposal_stage(
            str(rp.get("status") or "CANDIDATE"),
            str(rp.get("lifecycle_stage") or rp.get("status") or "CANDIDATE"),
            allow_initial_status=False,
        )
        if imp_lg not in ("OBSERVED", "HYPOTHESIS"):
            imp_st, imp_lg = "CANDIDATE", "HYPOTHESIS"
        rsi_out.append({
            "id": r_id,
            "source_date": date_et,
            "engine": engine,
            "target_file": str(rp.get("target_file") or "").strip(),
            "title": r_title,
            "coverage": str(rp.get("coverage") or "NEW_GAP").strip(),
            "hypothesis": str(rp.get("hypothesis") or "").strip(),
            "suggested_change": str(rp.get("suggested_change") or "").strip(),
            "verification_plan": str(
                rp.get("verification_plan") or "先跑通 unittest + strategy_eval_gate.py 样本外晋级门禁"
            ).strip(),
            "evidence_tier": _normalize_evidence_tier(str(rp.get("evidence_tier") or "研究假设")),
            "status": imp_st,
            "lifecycle_stage": imp_lg,
            "note": str(rp.get("note") or "").strip(),
        })

    stats_raw = obj.get("stats") if isinstance(obj.get("stats"), dict) else {}
    return {
        "date_et": date_et,
        "title": str(obj.get("title") or f"{date_et}｜junk_man 盘中复盘与体系蒸馏").strip(),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "author_filter": "junk_man",
        "stats": {
            "raw_messages": int(stats_raw.get("raw_messages") or raw_message_count),
            "images": int(stats_raw.get("images") or image_count),
            "knowledge_points": len(kps_out),
            "rsi_proposals": len(rsi_out),
        },
        "one_line_summary": str(obj.get("one_line_summary") or "暂无一句话总结。").strip(),
        "knowledge_points": kps_out,
        "ticker_rules": ticker_rules,
        "self_check_questions": self_checks,
        "rsi_proposals": rsi_out,
        "data_notes": str(obj.get("data_notes") or "").strip(),
        "bundle_path": bundle_path,
    }


def _detect_tickers(text: str) -> list[str]:
    upper = text.upper()
    found = [tk for tk in _TICKER_PATTERNS if re.search(rf"(?<![A-Z0-9]){re.escape(tk)}(?![A-Z0-9])", upper)]
    return found or ["GENERAL"]


def _detect_category(text: str) -> str:
    low = text.lower()
    best_cat = "综合盘面洞察"
    best_hits = 0
    for cat, words in _CATEGORY_KEYWORDS:
        hits = sum(1 for w in words if w in low)
        if hits > best_hits:
            best_hits = hits
            best_cat = cat
    return best_cat


def distill_offline_baseline(
    hub_dir: Path | str,
    date_et: str,
    messages: list[dict[str, Any]],
) -> dict[str, Any]:
    bundle = build_daily_bundle(hub_dir, date_et, messages)
    if not messages:
        return normalize_distilled_record(
            {
                "title": f"{date_et}｜当日暂无已捕获的 junk_man 发言",
                "one_line_summary": "当日原始归档文件为空，请确认 Chrome 搬运插件与 local_receiver.py 运行状态。",
                "knowledge_points": [],
                "data_notes": f"未检测到 knowledge_hub/raw/{date_et}.jsonl 记录。",
            },
            date_et=date_et,
            mode="offline_baseline",
            raw_message_count=0,
            image_count=0,
            bundle_path=bundle["bundle_md"],
        )

    grouped: dict[str, list[dict[str, Any]]] = {}
    all_tickers: set[str] = set()
    total_imgs = 0
    for msg in messages:
        text = str(msg.get("text") or msg.get("content") or "").strip()
        att_excerpts = _read_attachment_excerpts(Path(hub_dir), msg, max_chars=2500)
        full_text = text + ("\n" + "\n".join(ex for _, ex in att_excerpts) if att_excerpts else "")
        loc_imgs = [str(x) for x in (msg.get("local_images") or []) if isinstance(x, str) and x.strip()]
        total_imgs += len(loc_imgs)
        cat = _detect_category(full_text)
        grouped.setdefault(cat, []).append(msg)
        for tk in _detect_tickers(full_text):
            if tk != "GENERAL":
                all_tickers.add(tk)

    kps: list[dict[str, Any]] = []
    for idx, (cat, grp) in enumerate(grouped.items(), start=1):
        quotes: list[dict[str, str]] = []
        imgs: list[str] = []
        cat_tickers: set[str] = set()
        snippets: list[str] = []
        for m in grp:
            txt = str(m.get("text") or m.get("content") or "").strip()
            att_excerpts = _read_attachment_excerpts(Path(hub_dir), m, max_chars=1200)
            hhmm = _format_et_hhmm(str(m.get("timestamp") or ""))
            if txt:
                quotes.append({"et_hhmm": hhmm, "text": txt, "message_id": str(m.get("message_id") or "")})
                if len(snippets) < 3:
                    snippets.append(f"[{hhmm}] {txt[:120]}")
            for rel_att, att_text in att_excerpts:
                if len(snippets) < 3:
                    snippets.append(f"[{hhmm}] 附件 {Path(rel_att).name}: {att_text[:120]}")
            for im in m.get("local_images") or []:
                if isinstance(im, str) and im.strip():
                    imgs.append(im.strip())
            for tk in _detect_tickers(txt + "\n" + "\n".join(ex for _, ex in att_excerpts)):
                if tk != "GENERAL":
                    cat_tickers.add(tk)
        tier = "图文已确认" if imgs and quotes else ("待图验证" if imgs else "文字证据")
        kps.append({
            "id": f"{date_et}-offline-{idx}",
            "title": f"{cat}（{len(grp)} 条发言初筛）",
            "category": cat,
            "tickers": sorted(cat_tickers) or ["SPX/大盘"],
            "tags": [cat, "离线规则初筛"],
            "evidence_tier": tier,
            "summary": "；".join(snippets) if snippets else f"共收录 {len(imgs)} 张图表附件，等待多模态精细蒸馏。",
            "when_to_use": "离线基线自动归纳：适合先定位时段与主题，建议结合截图或运行 Gemini/Antigravity 二次精炼入场触发条件。",
            "invalidation": "需人工或 LLM 结合对应截图确认明确失效点位/时间边界。",
            "case_example": f"涉及标的：{', '.join(sorted(cat_tickers) or ['大盘'])}；原文 {len(quotes)} 条、截图 {len(imgs)} 张。",
            "raw_quotes": quotes,
            "local_images": imgs,
        })

    top_cats = "、".join(list(grouped.keys())[:3])
    summary = (
        f"离线基线共整理 junk_man 当日 {len(messages)} 条消息、{total_imgs} 张截图，"
        f"主要聚焦于 {top_cats}（涉及标的：{', '.join(sorted(all_tickers) or ['综合'])}）。"
        f"已生成数据包 {bundle['bundle_md']} 供 Antigravity 深度看图精炼。"
    )
    return normalize_distilled_record(
        {
            "title": f"{date_et}｜{top_cats}（离线基线待精炼）",
            "one_line_summary": summary,
            "knowledge_points": kps,
            "ticker_rules": [
                {"ticker": tk, "condition": f"当日共有多条提及 {tk} 的原话或图表，待看图精炼具体阈值。"}
                for tk in sorted(all_tickers)[:6]
            ],
            "self_check_questions": [
                {
                    "question": f"{date_et} 的核心主线 ({top_cats}) 对应哪些具体开盘/收盘时间窗与失效边界？",
                    "hint": "对照当日原话与本地截图检查 09:30–10:30 / 15:15–15:45 及 GEX 墙位置。",
                }
            ],
            "rsi_proposals": [],
            "data_notes": f"当前为离线零费用规则基线（offline_baseline）。完整多模态精炼包：{bundle['bundle_md']}",
        },
        date_et=date_et,
        mode="offline_baseline",
        raw_message_count=len(messages),
        image_count=total_imgs,
        bundle_path=bundle["bundle_md"],
    )


def _build_llm_prompt_text(
    date_et: str,
    messages: list[dict[str, Any]],
    attached_rel_paths: list[str],
    hub_dir: Path | None = None,
) -> str:
    lines: list[str] = []
    for msg in messages:
        hhmm = _format_et_hhmm(str(msg.get("timestamp") or ""))
        author = str(msg.get("author") or "junk_man").strip()
        ch = str(msg.get("channel_name") or msg.get("channel_id") or "").strip()
        body = str(msg.get("text") or msg.get("content") or "").strip()
        imgs = [str(x) for x in (msg.get("local_images") or []) if isinstance(x, str) and x.strip()]
        att_excerpts = _read_attachment_excerpts(hub_dir, msg) if hub_dir is not None else []
        lines.append(f"[{hhmm} ET] #{ch} | {author} | id={msg.get('message_id', '')}")
        if body:
            lines.append(f"  正文: {body}")
        if imgs:
            lines.append(f"  截图: {', '.join(imgs)}")
        for rel_att, att_text in att_excerpts:
            lines.append(f"  [附件 {rel_att} 节选]:\n{att_text}")

    return (
        f"你是专业的衍生品量化研究员与交易系统架构师。请阅读以下 {date_et} (美东时间) Discord 交易员 junk_man 的发言与附图，"
        f"把内容蒸馏成结构化学习笔记 + 对我现有 4 套交易引擎的 RSI（递归自我优化）改进提案。\n\n"
        f"{ENGINE_CAPABILITY_SUMMARY}\n\n"
        f"证据分级严格限定为这 4 项之一：图文已确认、文字证据、待图验证、研究假设。\n"
        f"如果同时附带截图，请把截图中看到的 K 线形态、GEX 紫/黄墙、Pulse 信号结合原话写清楚，并在对应 knowledge_point 的 local_images 中引用上述路径：{attached_rel_paths}。\n"
        f"只输出严格合法的 JSON 对象（不要加多余解释），结构如下：\n"
        "{\n"
        '  "title": "YYYY-MM-DD｜当天核心主题",\n'
        '  "one_line_summary": "一句话核心复盘",\n'
        '  "knowledge_points": [\n'
        '    {\n'
        '      "title": "规则或洞察标题",\n'
        '      "category": "GEX与紫墙 | 开盘与双指微结构 | SMC与ICT | OPRA期权流与Skew | 动态出场与风控 | 盘前准备",\n'
        '      "tickers": ["SPX"],\n'
        '      "tags": ["日内", "GEX"],\n'
        '      "evidence_tier": "图文已确认",\n'
        '      "summary": "核心结论精炼",\n'
        '      "when_to_use": "明确触发环境与条件",\n'
        '      "invalidation": "明确失效条件或反例限制",\n'
        '      "case_example": "当日点位/案例",\n'
        '      "raw_quotes": [{"et_hhmm": "09:48", "text": "老师原话", "message_id": "..."}],\n'
        '      "local_images": ["raw/images/..."]\n'
        "    }\n"
        "  ],\n"
        '  "ticker_rules": [{"ticker": "SPX", "condition": "..."}],\n'
        '  "self_check_questions": [{"question": "自测提问", "hint": "答案与思路提示"}],\n'
        '  "rsi_proposals": [\n'
        "    {\n"
        '      "engine": "SPX_VERTICAL | GEX_BUYER | FLOW | PULSE",\n'
        '      "target_file": "如 spx_vertical.py",\n'
        '      "title": "具体可验证的引擎优化提案",\n'
        '      "coverage": "NEW_GAP | PARAM_TUNE | ALREADY_COVERED",\n'
        '      "hypothesis": "为什么该改进能提升风险收益",\n'
        '      "suggested_change": "具体实现或参数变更建议",\n'
        '      "verification_plan": "如何用历史测试与 strategy_eval_gate.py 验证",\n'
        '      "evidence_tier": "研究假设"\n'
        "    }\n"
        "  ],\n"
        '  "data_notes": "数据缺口或补充说明"\n'
        "}\n\n"
        f"=== 当日 junk_man 原始发言记录 ({date_et}) ===\n"
        + ("\n".join(lines) if lines else "(无正文，仅截图)")
    )


def _collect_image_blobs(hub_dir: Path, messages: list[dict[str, Any]]) -> list[tuple[str, str, bytes]]:
    collected: list[tuple[str, str, bytes]] = []
    seen_rel: set[str] = set()
    for msg in messages:
        for rel in msg.get("local_images") or []:
            if not isinstance(rel, str) or not rel.strip() or rel in seen_rel:
                continue
            seen_rel.add(rel)
            candidate = (hub_dir / rel).resolve()
            try:
                candidate.relative_to(hub_dir.resolve())
            except ValueError:
                continue
            if not candidate.exists() or not candidate.is_file():
                continue
            blob = candidate.read_bytes()
            if not blob or len(blob) > MAX_IMAGE_BYTES:
                continue
            mime, _ = mimetypes.guess_type(str(candidate))
            collected.append((rel, mime or "image/png", blob))
            if len(collected) >= MAX_IMAGES_PER_PROMPT:
                return collected
    return collected


def _parse_json_from_llm(raw_text: str) -> dict[str, Any]:
    cleaned = raw_text.strip()
    fence = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned, re.DOTALL)
    if fence:
        cleaned = fence.group(1).strip()
    elif not cleaned.startswith("{"):
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end > start:
            cleaned = cleaned[start : end + 1]
    try:
        parsed = json.loads(cleaned)
    except json.JSONDecodeError as exc:
        raise DistillationError(f"LLM 返回内容不是有效 JSON: {exc.msg}") from None
    if not isinstance(parsed, dict):
        raise DistillationError("LLM 返回 JSON 根节点必须是对象")
    return parsed


def distill_with_gemini(
    date_et: str,
    messages: list[dict[str, Any]],
    hub_dir: Path | str,
    *,
    api_key: str,
    model: str = "gemini-2.5-flash",
    opener: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    if not api_key or not api_key.strip():
        raise DistillationError("缺少 GEMINI_API_KEY")
    hub = Path(hub_dir)
    bundle = build_daily_bundle(hub, date_et, messages)
    images = _collect_image_blobs(hub, messages)
    prompt_text = _build_llm_prompt_text(date_et, messages, [rel for rel, _, _ in images], hub_dir=hub)

    parts: list[dict[str, Any]] = [{"text": prompt_text}]
    for _, mime, blob in images:
        parts.append({
            "inline_data": {
                "mime_type": mime,
                "data": base64.b64encode(blob).decode("ascii"),
            }
        })

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    body = {
        "contents": [{"role": "user", "parts": parts}],
        "generationConfig": {
            "temperature": 0.2,
            "responseMimeType": "application/json",
        },
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "x-goog-api-key": api_key.strip(),
        },
        method="POST",
    )
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(req, timeout=60) as resp:
            resp_obj = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        with exc:
            detail = exc.read().decode("utf-8", errors="replace")[:240]
        raise DistillationError(_scrub_secret(f"Gemini API HTTP {exc.code}: {detail}", api_key)) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise DistillationError(_scrub_secret(f"Gemini API 网络错误: {exc}", api_key)) from None

    try:
        text = resp_obj["candidates"][0]["content"]["parts"][0]["text"]
    except (KeyError, IndexError, TypeError):
        raise DistillationError("Gemini API 返回结构缺少 candidates text") from None

    parsed = _parse_json_from_llm(str(text))
    total_imgs = sum(len(m.get("local_images") or []) for m in messages)
    return normalize_distilled_record(
        parsed,
        date_et=date_et,
        mode=f"gemini:{model}",
        raw_message_count=len(messages),
        image_count=total_imgs,
        bundle_path=bundle["bundle_md"],
    )


def distill_with_openai(
    date_et: str,
    messages: list[dict[str, Any]],
    hub_dir: Path | str,
    *,
    api_key: str,
    model: str = "gpt-4o-mini",
    base_url: str = "https://api.openai.com/v1",
    opener: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    if not api_key or not api_key.strip():
        raise DistillationError("缺少 OPENAI_API_KEY")
    hub = Path(hub_dir)
    bundle = build_daily_bundle(hub, date_et, messages)
    images = _collect_image_blobs(hub, messages)
    prompt_text = _build_llm_prompt_text(date_et, messages, [rel for rel, _, _ in images], hub_dir=hub)

    content_blocks: list[dict[str, Any]] = [{"type": "text", "text": prompt_text}]
    for _, mime, blob in images:
        b64 = base64.b64encode(blob).decode("ascii")
        content_blocks.append({
            "type": "image_url",
            "image_url": {"url": f"data:{mime};base64,{b64}", "detail": "high"},
        })

    endpoint = base_url.rstrip("/") + "/chat/completions"
    body = {
        "model": model,
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
        "messages": [{"role": "user", "content": content_blocks}],
    }
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "Authorization": f"Bearer {api_key.strip()}",
        },
        method="POST",
    )
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(req, timeout=60) as resp:
            resp_obj = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        with exc:
            detail = exc.read().decode("utf-8", errors="replace")[:240]
        raise DistillationError(_scrub_secret(f"OpenAI API HTTP {exc.code}: {detail}", api_key)) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise DistillationError(_scrub_secret(f"OpenAI API 网络错误: {exc}", api_key)) from None

    try:
        text = resp_obj["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        raise DistillationError("OpenAI API 返回结构缺少 choices message content") from None

    parsed = _parse_json_from_llm(str(text))
    total_imgs = sum(len(m.get("local_images") or []) for m in messages)
    return normalize_distilled_record(
        parsed,
        date_et=date_et,
        mode=f"openai:{model}",
        raw_message_count=len(messages),
        image_count=total_imgs,
        bundle_path=bundle["bundle_md"],
    )


def _read_json_list(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return [x for x in data if isinstance(x, dict)] if isinstance(data, list) else []
    except (OSError, json.JSONDecodeError):
        return []


def _read_rsi_proposals_strict(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DistillationError(f"RSI 提案账本损坏或不可读，拒绝覆盖: {path} ({exc})") from exc
    if not isinstance(data, list):
        raise DistillationError(f"RSI 提案账本格式非法（非 JSON 数组），拒绝覆盖: {path}")
    for idx, x in enumerate(data):
        if not isinstance(x, dict):
            raise DistillationError(
                f"RSI 提案账本第 {idx} 项格式非法（期望对象，实际 {type(x).__name__}），拒绝覆盖: {path}"
            )
        if not (str(x.get("title") or "").strip() or str(x.get("id") or "").strip()):
            raise DistillationError(f"RSI 提案账本第 {idx} 项缺少 id/title，拒绝覆盖: {path}")
    return data


@contextmanager
def _rsi_lock(hub: Path):
    hub.mkdir(parents=True, exist_ok=True)
    lock_path = hub / "rsi_proposals.json.lock"
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def _write_json(path: Path, obj: Any, *, backup: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(obj, ensure_ascii=False, indent=2) + "\n"
    if backup and path.exists():
        bak_path = path.with_suffix(path.suffix + ".bak")
        bak_path.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def merge_rsi_proposals(
    hub_dir: Path | str,
    new_proposals: list[dict[str, Any]],
    *,
    allow_initial_status: bool = False,
) -> list[dict[str, Any]]:
    hub = Path(hub_dir)
    rsi_path = hub / "rsi_proposals.json"
    with _rsi_lock(hub):
        existing = _read_rsi_proposals_strict(rsi_path)

        by_id: dict[str, dict[str, Any]] = {}
        by_rc_key: dict[str, dict[str, Any]] = {}
        by_key: dict[tuple[str, str], dict[str, Any]] = {}
        by_fp: dict[str, dict[str, Any]] = {}
        ordered: list[dict[str, Any]] = []
        for item in existing:
            item.setdefault(
                "lifecycle_stage",
                _to_lifecycle_stage(str(item.get("lifecycle_stage") or item.get("status") or "CANDIDATE")),
            )
            fp_existing = _proposal_content_fingerprint(item)
            item["content_fingerprint"] = fp_existing
            rid = str(item.get("id") or "").strip()
            rc_key = str(item.get("root_cause_key") or "").strip().lower()
            k = (str(item.get("engine") or "").upper(), str(item.get("title") or "").strip().lower())
            if rid:
                by_id[rid] = item
            if rc_key:
                by_rc_key[rc_key] = item
            if k[1]:
                by_key[k] = item
            if fp_existing:
                by_fp.setdefault(fp_existing, item)
            ordered.append(item)

        now_iso = datetime.now(timezone.utc).isoformat()
        for np in new_proposals:
            if not isinstance(np, dict):
                continue
            rid = str(np.get("id") or "").strip()
            rc_key = str(np.get("root_cause_key") or "").strip().lower()
            k = (str(np.get("engine") or "").upper(), str(np.get("title") or "").strip().lower())
            new_fp = _proposal_content_fingerprint(np)
            match = (
                by_id.get(rid)
                or (by_rc_key.get(rc_key) if rc_key else None)
                or by_key.get(k)
                or by_fp.get(new_fp)
            )
            should_fork_new = False
            if match is not None:
                cur_stage = _to_lifecycle_stage(str(match.get("lifecycle_stage") or match.get("status") or "HYPOTHESIS"))
                old_fp = str(match.get("content_fingerprint") or _proposal_content_fingerprint(match))
                cur_id = str(match.get("id") or "").strip()
                has_curated_body = bool(str(match.get("hypothesis") or "").strip() or str(match.get("suggested_change") or "").strip())
                diff_id_on_curated = bool(
                    rid
                    and cur_id
                    and rid != cur_id
                    and new_fp != old_fp
                    and cur_stage in ("BACKTEST_CHECK", "HUMAN_APPROVED", "DEPLOYED", "POST_MONITOR", "REJECTED")
                )
                substantive_change_post_approval = (
                    cur_stage in ("HUMAN_APPROVED", "DEPLOYED", "POST_MONITOR", "REJECTED")
                    and has_curated_body
                    and new_fp != old_fp
                )
                substantive_change_in_backtest = (
                    cur_stage == "BACKTEST_CHECK"
                    and bool(str(match.get("suggested_change") or "").strip())
                    and bool(str(np.get("suggested_change") or "").strip())
                    and new_fp != old_fp
                )
                if diff_id_on_curated or substantive_change_post_approval or substantive_change_in_backtest:
                    existing_rev = by_fp.get(new_fp)
                    if existing_rev is not None and existing_rev is not match:
                        match = existing_rev
                        cur_stage = _to_lifecycle_stage(str(match.get("lifecycle_stage") or match.get("status") or "HYPOTHESIS"))
                        should_fork_new = False
                    else:
                        should_fork_new = True
                if should_fork_new:
                    pass
                elif cur_stage in ("HUMAN_APPROVED", "DEPLOYED", "POST_MONITOR"):
                    # Approved/deployed versions stay frozen; only update stats, observation date & upgrade tier
                    if np.get("as_of_date_et"):
                        match["as_of_date_et"] = np["as_of_date_et"]
                    if isinstance(np.get("stats"), dict):
                        match["stats"] = dict(np["stats"])
                    new_tier = str(np.get("evidence_tier") or "").strip()
                    if new_tier and _EVIDENCE_TIER_RANK.get(new_tier, 0) > _EVIDENCE_TIER_RANK.get(str(match.get("evidence_tier") or ""), 0):
                        match["evidence_tier"] = new_tier
                    match["updated_at"] = now_iso
                else:
                    # Pre-approval hypothesis/backtest same-version refresh
                    for fld in ("hypothesis", "suggested_change", "verification_plan", "target_file", "coverage", "as_of_date_et", "root_cause_key"):
                        if np.get(fld):
                            match[fld] = np[fld]
                    match["content_fingerprint"] = _proposal_content_fingerprint(match)
                    if isinstance(np.get("stats"), dict):
                        match["stats"] = dict(np["stats"])
                    new_tier = str(np.get("evidence_tier") or "").strip()
                    if new_tier and _EVIDENCE_TIER_RANK.get(new_tier, 0) > _EVIDENCE_TIER_RANK.get(str(match.get("evidence_tier") or ""), 0):
                        match["evidence_tier"] = new_tier
                    match["updated_at"] = now_iso

            if match is None or should_fork_new:
                clean = dict(np)
                norm_st, norm_stage = _clamp_new_proposal_stage(
                    str(clean.get("status") or "CANDIDATE"),
                    str(clean.get("lifecycle_stage") or clean.get("status") or "CANDIDATE"),
                    allow_initial_status=allow_initial_status,
                )
                if should_fork_new and match is not None:
                    norm_st, norm_stage = "CANDIDATE", "HYPOTHESIS"
                    base_id = rid or str(match.get("id") or "rsi-prop").strip()
                    if not base_id or base_id in by_id:
                        base_id = f"{(rid or str(match.get('id') or 'rsi-prop').strip())}-{new_fp[:6]}"
                    suffix = 2
                    cand_id = base_id
                    while cand_id in by_id:
                        cand_id = f"{base_id}-{suffix}"
                        suffix += 1
                    clean["id"] = cand_id
                    clean["supersedes_id"] = str(match.get("id") or "")
                clean["status"] = norm_st
                clean["lifecycle_stage"] = norm_stage
                clean["content_fingerprint"] = _proposal_content_fingerprint(clean)
                clean["approval_history"] = list(clean.get("approval_history") or []) if allow_initial_status else []
                clean.setdefault("note", "")
                clean.setdefault("updated_at", now_iso)
                ordered.append(clean)
                new_rid = str(clean.get("id") or "").strip()
                if new_rid:
                    by_id[new_rid] = clean
                if rc_key and not should_fork_new:
                    by_rc_key[rc_key] = clean
                if k[1] and not should_fork_new:
                    by_key[k] = clean
                by_fp.setdefault(clean["content_fingerprint"], clean)
                if not should_fork_new:
                    by_fp.setdefault(clean["content_fingerprint"], clean)

        _write_json(rsi_path, ordered, backup=True)
        return ordered


def update_rsi_proposal_status(
    hub_dir: Path | str,
    proposal_id: str,
    status: str,
    note: str = "",
    *,
    approver: str = "",
    gate_verdict: str = "",
) -> dict[str, Any]:
    norm_status = str(status or "").strip().upper()
    if norm_status not in VALID_RSI_STATUSES:
        raise ValueError(f"无效状态 {status!r}，必须为 {VALID_RSI_STATUSES}")
    next_stage = _to_lifecycle_stage(norm_status)
    hub = Path(hub_dir)
    rsi_path = hub / "rsi_proposals.json"
    with _rsi_lock(hub):
        items = _read_rsi_proposals_strict(rsi_path)
        for item in items:
            if str(item.get("id") or "").strip() == proposal_id:
                cur_stage = _to_lifecycle_stage(str(item.get("lifecycle_stage") or item.get("status") or "HYPOTHESIS"))
                allowed = RSI_STAGE_ALLOWED_TRANSITIONS.get(cur_stage, set())
                if next_stage not in allowed:
                    raise ValueError(
                        f"禁止跳过生命周期阶段从 {cur_stage} 直接迁移到 {next_stage}（允许: {sorted(allowed)}）"
                    )
                now_iso = datetime.now(timezone.utc).isoformat()
                item["status"] = norm_status
                item["lifecycle_stage"] = next_stage
                fp_now = _proposal_content_fingerprint(item)
                item["content_fingerprint"] = fp_now
                if next_stage in ("HUMAN_APPROVED", "DEPLOYED", "POST_MONITOR"):
                    item["approved_fingerprint"] = fp_now
                if note is not None:
                    item["note"] = str(note).strip()
                item["updated_at"] = now_iso
                hist = item.setdefault("approval_history", [])
                if isinstance(hist, list):
                    hist.append({
                        "ts": now_iso,
                        "from_stage": cur_stage,
                        "to_stage": next_stage,
                        "status": norm_status,
                        "content_fingerprint": fp_now,
                        "note": str(note or "").strip(),
                        "approver": str(approver or "").strip(),
                        "gate_verdict": str(gate_verdict or "").strip(),
                    })
                _write_json(rsi_path, items, backup=True)
                return item
    raise KeyError(f"未找到 RSI 提案 id={proposal_id}")


def save_distilled_record(hub_dir: Path | str, record: dict[str, Any]) -> Path:
    hub = Path(hub_dir)
    date_et = str(record.get("date_et") or _et_today())
    out_path = hub / "distilled" / f"{date_et}.json"
    _write_json(out_path, record)
    if record.get("rsi_proposals"):
        merge_rsi_proposals(hub, list(record["rsi_proposals"]))
    return out_path


def distill_day(
    hub_dir: Path | str,
    date_et: str,
    *,
    mode: str = "auto",
    gemini_model: str | None = None,
    openai_model: str | None = None,
    openai_base_url: str | None = None,
    opener: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    hub = Path(hub_dir)
    messages = load_raw_messages(hub, date_et)
    norm_mode = (mode or "auto").strip().lower()

    if norm_mode == "offline":
        rec = distill_offline_baseline(hub, date_et, messages)
    elif norm_mode == "gemini":
        g_key = secrets_loader.get_secret("GEMINI_API_KEY") or ""
        rec = distill_with_gemini(
            date_et,
            messages,
            hub,
            api_key=g_key,
            model=gemini_model or "gemini-2.5-flash",
            opener=opener,
        )
    elif norm_mode == "openai":
        o_key = secrets_loader.get_secret("OPENAI_API_KEY") or ""
        rec = distill_with_openai(
            date_et,
            messages,
            hub,
            api_key=o_key,
            model=openai_model or "gpt-4o-mini",
            base_url=openai_base_url or "https://api.openai.com/v1",
            opener=opener,
        )
    elif norm_mode == "auto":
        g_key = secrets_loader.get_secret("GEMINI_API_KEY")
        o_key = secrets_loader.get_secret("OPENAI_API_KEY")
        if g_key and messages:
            rec = distill_with_gemini(
                date_et,
                messages,
                hub,
                api_key=g_key,
                model=gemini_model or "gemini-2.5-flash",
                opener=opener,
            )
        elif o_key and messages:
            rec = distill_with_openai(
                date_et,
                messages,
                hub,
                api_key=o_key,
                model=openai_model or "gpt-4o-mini",
                base_url=openai_base_url or "https://api.openai.com/v1",
                opener=opener,
            )
        else:
            rec = distill_offline_baseline(hub, date_et, messages)
    else:
        raise ValueError(f"不支持的蒸馏模式: {mode!r}")

    save_distilled_record(hub, rec)
    return rec


def apply_distillation_file(hub_dir: Path | str, json_path: Path | str) -> dict[str, Any]:
    hub = Path(hub_dir)
    src = Path(json_path)
    if not src.exists():
        raise DistillationError(f"找不到输入文件: {src}")
    try:
        raw = json.loads(src.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DistillationError(f"无法解析蒸馏 JSON: {exc}") from None
    if not isinstance(raw, dict):
        raise DistillationError("蒸馏 JSON 根节点必须是对象")

    date_et = str(raw.get("date_et") or "").strip()
    if not date_et:
        m = re.search(r"(\d{4}-\d{2}-\d{2})", src.name)
        date_et = m.group(1) if m else _et_today()
    raw_msgs = load_raw_messages(hub, date_et)
    total_imgs = sum(len(m.get("local_images") or []) for m in raw_msgs)
    bundle_md = str(hub / "bundles" / f"{date_et}_bundle.md")
    rec = normalize_distilled_record(
        raw,
        date_et=date_et,
        mode=str(raw.get("mode") or "antigravity_applied"),
        raw_message_count=len(raw_msgs),
        image_count=total_imgs,
        bundle_path=bundle_md if Path(bundle_md).exists() else "",
    )
    save_distilled_record(hub, rec)
    return rec


def _initial_playbook_data(archive_dir: Path) -> dict[str, Any]:
    archived_docs = 0
    if archive_dir.exists():
        archived_docs = len([
            p for p in archive_dir.rglob("*")
            if p.is_file() and p.suffix.lower() in (".md", ".txt", ".pdf")
            and "prior_prompts" not in str(p) and p.name != "INDEX.md"
        ])
    return {
        "title": "junk_man 交易体系与 RSI 实战手册",
        "subtitle": "融合盘前准备、GEX/大紫结构、开盘双指微结构、OPRA 期权流与动态出场的本地蒸馏底座",
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "archived_doc_count": archived_docs,
        "pipeline_steps": [
            {"step": "1. 盘前筛选", "detail": "扫描高波动/Easy Mode 标的，标注 PDH/PDL、亚/欧盘高低点与关键 0DTE GEX 墙"},
            {"step": "2. 开盘辨势", "detail": "观察 09:30–10:20 ET 5m N 形结构、ES×NQ 双指双扫顺势 vs 单扫诱多，确认是否 Easy Trend Day"},
            {"step": "3. 关键结构确认", "detail": "等待实体突破/拒绝 + FVG/IFVG/OB 50% C.E 回踩，优先顺着 正GEX 墙/大紫磁吸方向"},
            {"step": "4. 期权流与 Skew 验证", "detail": "结合 OPRA 单腿主动 Ask Sweep 与 U 型 Variance Clock 下的 25Δ Skew 倾斜度过滤噪音"},
            {"step": "5. 分批与动态棘轮", "detail": "TP1 保本 + ATR/Delta 自适应吊灯追踪 + 宽点差 Stops-on-Hold 暂停止损"},
            {"step": "6. 收盘 RSI 归因", "detail": "收盘后按证据分级复盘当日原话与截图，把可量化规则送入 4 引擎样本外晋级门禁"},
        ],
        "evidence_taxonomy": [
            {"tier": "图文已确认", "color": "emerald", "desc": "同时具备带时间戳老师原话与对应盘面截图交叉验证"},
            {"tier": "文字证据", "color": "blue", "desc": "有明确文字原话或体系研究文档支撑，逻辑自洽，待实盘图解补全"},
            {"tier": "待图验证", "color": "amber", "desc": "捕获到盘面截图或碎片观点，尚需补充失效边界与开平仓细节"},
            {"tier": "研究假设", "color": "purple", "desc": "从群内灵感归纳的潜在 RSI 优化方向，必须经过样本外回测后再入引擎"},
        ],
        "premarket_checklist": [
            {"id": "chk-1", "title": "1. GEX & 大紫/正负墙标注", "detail": "核对当日 SPX 0DTE CW/PW、大紫节点位置与昨日 30m 演变（区分跳板 vs 破位上方压制）"},
            {"id": "chk-2", "title": "2. 多时段流动性水平", "detail": "在图表标出 PDH/PDL、Midnight Open、Asia/London High & Low 及隔夜跳空 NDOG/NWOG"},
            {"id": "chk-3", "title": "3. 宏观日程 & 高波锁", "detail": "确认 CPI/FOMC/重要财报时间窗；若开盘 SPX 5m ATR/Spot ≥ 0.28% 或 VIX1D ≥ 25，卖方自动停手"},
            {"id": "chk-4", "title": "4. 开盘 9:30–10:15 节奏", "detail": "先看 09:30 1st P.FVG 与 SPX×QQQ 是否双扫同向，拒绝在单指假突破与每小时 Q4 末端追单"},
        ],
        "chapters": [
            {
                "id": "ch-premarket",
                "title": "一、盘前准备与 Easy Mode 选股",
                "tags": ["盘前", "GEX", "选股"],
                "bullets": [
                    "大盘先定环境：若净正 GEX 占优且波动率收敛，优先结构买方/顺墙卖方；若跌破关键负 GEX（紫→黄过渡）则严防瀑布加速。",
                    "SPX 点位按 5 的倍数观察实体突破与收回，不以 SPY 替代估算 SPX 绝对 GEX 水平。",
                    "个股侧重高流动 M7 与近期高换手大单标的（如 NVDA/TSLA/AMD/MU/PLTR），避开宽点差陷阱。",
                ],
            },
            {
                "id": "ch-opening",
                "title": "二、开盘微结构：双指协同、Macro 与 Daye QT",
                "tags": ["开盘", "SMT", "QT"],
                "bullets": [
                    "09:30–10:20 ET 重点观察 09:30 1st P.FVG 与 9:50 Macro 窗口：实体有效突破并回踩 50% C.E 不破为真突破确认。",
                    "双指双扫同向（DUAL_SWEEP_CONT）优先顺势；仅单指扫流动性不跟随（SINGLE_SWEEP_REVERSAL）叠加 4 分钟 Dual-CISD 高度警惕反转。",
                    "结合 Daye QT 季度序列与每小时 Q4 末端衰竭锁（q4_climax_locked），不在小时末端极值区逆向/追高。",
                ],
            },
            {
                "id": "ch-purple-gex",
                "title": "三、Heatmap 大紫墙与做市商对冲动力学",
                "tags": ["Heatmap", "大紫", "做市商"],
                "bullets": [
                    "下方强正/大紫节点常形成磁吸与回补支撑（+2 加权）；上方已被实体跌破的大紫阻力（ABOVE_BROKEN_PW）严禁无脑追 Call。",
                    "正负 GEX 墙体须做 30 分钟持续性检验（公共 Heatmap 仅含 Top 节点，缺失格视为未知而非 0）。",
                    "10:30 ET 是 0DTE 负 GEX 增仓极性分水岭：负 Gamma 真空区若叠加放量下跌，严格按瀑布模型防护。",
                ],
            },
            {
                "id": "ch-opra-skew",
                "title": "四、OPRA 异常期权流与日内 Skew 领先信号",
                "tags": ["OPRA", "Flow", "Skew"],
                "bullets": [
                    "清洗 OPRA 条件码：过滤绑股/多腿对倒（k/n-s/c/d/h/P/QCC），分级识别 ISO_OPENING / SWEEP / LOB_OPENING。",
                    "在 U 型日内波动率时钟（Variance Clock）下观察 25Δ Put 偏度急陡预警与 25Δ Call 偏度倒挂追价信号。",
                    "大单归因优先短中期 2–45 DTE 高动量合约（现已在 flow_strategy.py 将 max_dte 收紧至 45 天）。",
                ],
            },
            {
                "id": "ch-exits-risk",
                "title": "五、盘中动态出场、点差保护与防过拟合门禁",
                "tags": ["动态出场", "Stops-on-Hold", "风控"],
                "bullets": [
                    "期权端统一遵循 Ask 入场、Bid 出场 + 保守佣金滑点建模；宽点差 (>15%) 触发 Stops-on-Hold 防止被做市商宽报价洗出。",
                    "买方引入标的端 ATR / Delta 自适应吊灯与时间钝化截断；0DTE 于 15:40 ET 前避开 MOC 跳空风险。",
                    "任何由群内思路转化而来的 RSI 参数修改，必须经 unittest 全部通过 + strategy_eval_gate.py 样本外（DSR/CPCV/CVaR95）检验。",
                ],
            },
            {
                "id": "ch-moc",
                "title": "六、尾盘 15:30 预谋与 MOC 流动性猎杀",
                "tags": ["尾盘", "15:30", "MOC"],
                "bullets": [
                    "15:15–15:45 ET 观察 15:30 预谋波（CM-1）与 MOC 海龟汤猎杀（CM-3），结合 CBP/SRP 前兆评分识别尾盘扫流动性反转。",
                    "尾盘极高 Gamma 环境下绝不新开 0DTE 裸买方追尾行情（脉冲观察台 15:20 ET 后停开 T3 影子单）。",
                ],
            },
        ],
    }


def _initial_seed_records(archive_dir: Path) -> list[dict[str, Any]]:
    rec_1204 = normalize_distilled_record(
        {
            "title": "2026-12-04｜OPRA 知情流过滤、0DTE 做市商动力学与动态出场 9 篇研报归档",
            "one_line_summary": "汇总 junk_man 分享的 9 份期权量化研究报告，系统确立 OPRA 条件码清洗、U 型方差时钟 Skew、宽点差 Stops-on-Hold 与 45 天内短周期流核心框架。",
            "knowledge_points": [
                {
                    "id": "seed-2026-12-04-kp-1",
                    "title": "OPRA 逐笔条件码前置清洗与确信度分层",
                    "category": "OPRA期权流与Skew",
                    "tickers": ["SPY", "QQQ", "NVDA", "SPXW"],
                    "tags": ["OPRA", "UOA", "Flow"],
                    "evidence_tier": "文字证据",
                    "summary": "未剔除绑股/多腿/跨式对倒条件码（k/n-s/c/d/h/P/QCC）的大单雷达会掺杂大量机构对冲噪声；须保留 Ask/AA 主动单腿并划分 ISO_OPENING / SWEEP / LOB_OPENING 等级。",
                    "when_to_use": "监控 Flow 异常大单（单笔 >= $200k、均价 >= $2.00）时作入场前置过滤。",
                    "invalidation": "当标的所在合约买卖价差 > 10% 或报价陈旧（> 15s）时直接拒单，不追高。",
                    "case_example": "已在 flow_strategy.py 落地前置条件码清洗与 ASK_EXECUTION_GATE。",
                    "raw_quotes": [{"et_hhmm": "15:25", "text": "OPRA 原始逐笔流中的交易条件码（Message Type）决定了信号纯度的底层上限。", "message_id": "archive-2026-12-04-04"}],
                    "local_images": [],
                },
                {
                    "id": "seed-2026-12-04-kp-2",
                    "title": "U 型方差时钟 Skew 与 0DTE 盘中动态出场（Stops-on-Hold + ATR 吊灯）",
                    "category": "动态出场与风控",
                    "tickers": ["SPX", "SPXW"],
                    "tags": ["Variance Clock", "Skew", "动态出场"],
                    "evidence_tier": "文字证据",
                    "summary": "日内波动率并非按物理时间均匀分布，应映射为 U 型方差时钟 + 60 秒平值奇点下限；宽点差瞬时拉伸时启用 Stops-on-Hold，避免被假点差击穿止损。",
                    "when_to_use": "在 0DTE 买方/脉冲观察台评估期权偏度与持仓追踪止盈止损时启用。",
                    "invalidation": "盘中突发流动性真空且标的端突破 1.3×ATR_5m 结构失效线并连续 2-tick 确认时立即离场。",
                    "case_example": "已落地于 spx_microstructure.py 与 gex_buyer_strategy.py / pulse_t3_paper.py。",
                    "raw_quotes": [{"et_hhmm": "16:29", "text": "将底层度量从自然物理时钟与孤立合约反推重构为方差时钟（Variance Clock）与 25Δ Skew 微结构引擎。", "message_id": "archive-2026-12-04-06"}],
                    "local_images": [],
                },
            ],
            "ticker_rules": [
                {"ticker": "SPXW", "condition": "0DTE 15:40 ET（半日市 12:40 ET）强平，避开 MOC 尾盘做市商再平衡跳空。"},
                {"ticker": "FLOW", "condition": "收紧异常大单研究池至 2–45 DTE（已落实 FlowConfig.max_dte = 45），剔除长期 LEAPS。"},
            ],
            "self_check_questions": [
                {"question": "为什么宽点差（>15%）瞬间需要用 Stops-on-Hold 而不是立刻市价砍单？", "hint": "做市商在短暂波动时会拉宽报价点差导致 Bid 虚低，暂停期权端止损并保留标的端结构失效保护可减少假甩下车。"},
            ],
            "rsi_proposals": [],
            "data_notes": f"来源：本地归档目录 {archive_dir.name}/junkman_docs_2026-12-04/（9 份深度研报）。",
        },
        date_et="2026-12-04",
        mode="archive_seed",
        raw_message_count=9,
        image_count=0,
    )

    rec_1206 = normalize_distilled_record(
        {
            "title": "2026-12-06｜ES/NQ 双指开盘扫池、ICT 十大模型、MOC 猎杀与大紫实战手册",
            "one_line_summary": "整合 5 篇 ES/NQ ICT 与 Purple Heatmap 手册，建立开盘双扫顺势/单扫反转、09:30 1st P.FVG、15:30 MOC 猎杀及非对称大紫压制规则。",
            "knowledge_points": [
                {
                    "id": "seed-2026-12-06-kp-1",
                    "title": "开盘池双指双扫同向（DUAL_SWEEP_CONT）vs 单扫反转（SINGLE_SWEEP_REVERSAL）",
                    "category": "开盘与双指微结构",
                    "tickers": ["SPX", "ES", "NQ", "QQQ"],
                    "tags": ["双扫", "SMT", "Dual-CISD"],
                    "evidence_tier": "文字证据",
                    "summary": "开盘 09:30–11:30 ET 若主盘与对照指数双双扫破盘前/隔夜同一侧极值并收回确认，高概率走顺势延续；若仅单指猎杀而另一指未跟随，结合 4 分钟 Dual-CISD 高度警惕假突破反转。",
                    "when_to_use": "在 spx_pulse_desk 观察台盘初评估 T3+ 强共振开仓前作方向门控。",
                    "invalidation": "午盘 11:45–13:15 ET 震荡窗提高至 T4+ 门槛，且小时 Q4 末端衰竭锁激活时禁追。",
                    "case_example": "已在 desk_overlays.py 实现 compute_dual_index_opening_sweep 与 Q4 防追锁。",
                    "raw_quotes": [],
                    "local_images": [],
                },
                {
                    "id": "seed-2026-12-06-kp-2",
                    "title": "Heatmap 非对称大紫规则（下方吸铁 vs 上方破位压制 ABOVE_BROKEN_PW）",
                    "category": "GEX与紫墙",
                    "tickers": ["SPX", "SPY", "QQQ", "NVDA"],
                    "tags": ["Heatmap", "大紫", "非对称"],
                    "evidence_tier": "文字证据",
                    "summary": "大紫并非无脑利多：当现货已实体跌破上方巨量紫墙时，大紫由支撑转化为强压制（ABOVE_BROKEN_PW）与逼空/多头陷阱区，必须区别于下方紫→黄吸铁回补结构。",
                    "when_to_use": "评估 Flow 大单 Call 顺势归因与 SPX 0DTE 卖方选腿避让时生效。",
                    "invalidation": "当现货重新实体站回紫墙上方且净 GEX 持续 30 分钟转正后，破位压制标签解除。",
                    "case_example": "已在 flow_strategy.py 落地非对称大紫归因标签。",
                    "raw_quotes": [],
                    "local_images": [],
                },
            ],
            "ticker_rules": [
                {"ticker": "SPX/ES/NQ", "condition": "15:15–15:45 ET 尾盘注意 CM-1 预谋与 CM-3 MOC 海龟汤扫流动性反转。"},
            ],
            "self_check_questions": [
                {"question": "上方出现巨大紫色 GEX 墙体时，什么情况下应该当心买 Call 被埋？", "hint": "现货位于已跌破的大紫下方（ABOVE_BROKEN_PW）时，做市商负 Gamma 对冲容易构成反弹强阻而不是无脑向上吸铁。"},
            ],
            "rsi_proposals": [],
            "data_notes": f"来源：本地归档目录 {archive_dir.name}/junkman_ict_and_purple_2026-12-06/（5 份专题手册）。",
        },
        date_et="2026-12-06",
        mode="archive_seed",
        raw_message_count=5,
        image_count=0,
    )
    return [rec_1204, rec_1206]


def _initial_rsi_proposals() -> list[dict[str, Any]]:
    return [
        {
            "id": "rsi-seed-flow-dte45",
            "source_date": "2026-12-10",
            "engine": "FLOW",
            "target_file": "flow_strategy.py",
            "title": "Flow 异常大单聚焦 2–45 DTE 短中期动量腿（剔除长线 LEAPS）",
            "coverage": "ALREADY_COVERED",
            "hypothesis": "几百天到期的 LEAPS 大单多为机构底仓配置或波动率对冲，不适用日内收盘强平与 -20% 短线止损逻辑。",
            "suggested_change": "已将 FlowConfig.max_dte 从 120 收紧至 45（commit b0b3279）。",
            "verification_plan": "tests/test_flow_engine.py 边界测试已全部通过。",
            "evidence_tier": "图文已确认",
            "status": "IMPLEMENTED",
            "note": "已在 main 分支 b0b3279 落地并完成 137 项单测验证。",
        },
        {
            "id": "rsi-seed-pulse-dualsweep",
            "source_date": "2026-12-06",
            "engine": "PULSE",
            "target_file": "desk_overlays.py",
            "title": "开盘池 ES×NQ 双扫同向 / 单扫反转 + Daye QT Q4 防追锁",
            "coverage": "ALREADY_COVERED",
            "hypothesis": "过滤单指诱多假突破与每小时 Q4 末端衰竭期追单，降低脉冲观察台 T3+ 误触发率。",
            "suggested_change": "compute_dual_index_opening_sweep 与 q4_climax_locked 已合并入 desk_overlays.py。",
            "verification_plan": "tests/test_desk_overlays.py 与 tests/test_pulse_t3_paper.py 已覆盖。",
            "evidence_tier": "文字证据",
            "status": "IMPLEMENTED",
            "note": "已在 commit 0aab54e 落地。",
        },
        {
            "id": "rsi-cand-spx-5pt-snap",
            "source_date": "2026-12-06",
            "engine": "SPX_VERTICAL",
            "target_file": "spx_vertical.py",
            "title": "SPX 5 倍数关键心理整百/半百关口实体站稳检验",
            "coverage": "NEW_GAP",
            "hypothesis": "飞书与日常复盘指出 SPX 以 5 点步长作做市商集中对冲锚点，短腿设在 5 点整关口外侧且要求 5m 收盘实体确认可进一步降低毛刺止损。",
            "suggested_change": "在 spx_vertical.py 增加 5m 收盘实体与最近 5 点关口距离评分，若刚好贴着整点大墙内侧则自动外移 5 点保护。",
            "verification_plan": "先在 tests/test_strategy.py 增加 5 点边界回归测试，并用 strategy_eval_gate.py 检查样本外 DSR/CVaR95。",
            "evidence_tier": "研究假设",
            "status": "CANDIDATE",
            "note": "待收集更多每日实盘原话与截图确认阈值。",
        },
        {
            "id": "rsi-cand-flow-m7-mwf",
            "source_date": "2026-12-06",
            "engine": "GEX_BUYER",
            "target_file": "gex_buyer_strategy.py",
            "title": "M7 权重股周一周三周五（0DTE/到期密集日）动量权重微调",
            "coverage": "PARAM_TUNE",
            "hypothesis": "大盘到期密度（SPX/QQQ 日内与 M7 到期集中窗）在周一/三/五放大开盘 GEX 墙突破的跟风弹性，而周二/四容易回落震荡。",
            "suggested_change": "针对周二/周四非强趋势盘适度提高入场评分门槛 +5 分（如 55 → 60），观察假突破胜率变化。",
            "verification_plan": "积累至少 20 个交易日影子账本后用 strategy_eval_gate.py 检验。",
            "evidence_tier": "研究假设",
            "status": "WATCHING",
            "note": "观察中，先累积足够样本避免小样本过拟合。",
        },
    ]


def seed_knowledge_hub(
    hub_dir: Path | str = DEFAULT_HUB_DIR,
    research_archive_dir: Path | str | None = None,
) -> dict[str, Any]:
    hub = Path(hub_dir)
    archive = DEFAULT_ARCHIVE_DIR if research_archive_dir is None else Path(research_archive_dir)
    (hub / "raw").mkdir(parents=True, exist_ok=True)
    (hub / "distilled").mkdir(parents=True, exist_ok=True)
    (hub / "bundles").mkdir(parents=True, exist_ok=True)

    playbook = _initial_playbook_data(archive)
    _write_json(hub / "playbook.json", playbook)

    seeded_dates: list[str] = []
    for rec in _initial_seed_records(archive):
        out_path = hub / "distilled" / f"{rec['date_et']}.json"
        if not out_path.exists():
            _write_json(out_path, rec)
            seeded_dates.append(rec["date_et"])

    merge_rsi_proposals(hub, _initial_rsi_proposals(), allow_initial_status=True)
    return {
        "hub_dir": str(hub),
        "archived_docs_indexed": playbook["archived_doc_count"],
        "seeded_dates": seeded_dates,
        "rsi_count": len(_read_json_list(hub / "rsi_proposals.json")),
    }


def _normalize_snapshot_profile(profile: str) -> str:
    val = (profile or "local").strip().lower()
    if val in ("share", "public", "friends"):
        return "share"
    if val == "local":
        return "local"
    raise ValueError(f"不支持的 profile: {profile!r}")


ALLOWED_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}


def _has_valid_image_magic_bytes(path: Path) -> bool:
    ext = path.suffix.lower()
    if ext not in ALLOWED_IMAGE_EXTS:
        return False
    try:
        with path.open("rb") as fh:
            head = fh.read(16)
    except OSError:
        return False
    if ext == ".png":
        return head.startswith(b"\x89PNG\r\n\x1a\n")
    if ext in (".jpg", ".jpeg"):
        return head.startswith(b"\xff\xd8\xff")
    if ext == ".gif":
        return head.startswith((b"GIF87a", b"GIF89a"))
    if ext == ".webp":
        return len(head) >= 12 and head[:4] == b"RIFF" and head[8:12] == b"WEBP"
    return False


def resolve_safe_image_path(hub_dir: Path | str, rel_path: str) -> Path | None:
    """Resolve an image path strictly inside <hub_dir>/raw/images/ and verify image magic bytes."""
    hub = Path(hub_dir)
    images_root = (hub / "raw" / "images").resolve()
    raw_clean = urllib.parse.unquote(str(rel_path or "")).lstrip("/").replace("\\", "/")
    if not raw_clean or ".." in Path(raw_clean).parts:
        return None
    if raw_clean.startswith("raw/images/"):
        sub_rel = raw_clean[len("raw/images/") :]
    elif raw_clean.startswith("images/"):
        sub_rel = raw_clean[len("images/") :]
    else:
        sub_rel = raw_clean
    if not sub_rel or ".." in Path(sub_rel).parts:
        return None
    candidate = (images_root / sub_rel).resolve()
    try:
        candidate.relative_to(images_root)
    except ValueError:
        return None
    if candidate.suffix.lower() not in ALLOWED_IMAGE_EXTS:
        return None
    if not candidate.exists() or not candidate.is_file():
        return None
    if not _has_valid_image_magic_bytes(candidate):
        return None
    return candidate


def _sanitize_record_for_profile(
    rec: dict[str, Any],
    *,
    profile: str,
    asset_map: dict[str, str] | None = None,
    hub_dir: Path | str | None = None,
) -> dict[str, Any]:
    copy_rec = json.loads(json.dumps(rec))
    date_et = str(copy_rec.get("date_et") or "unknown")
    if profile == "share":
        copy_rec.pop("bundle_path", None)
        dn = str(copy_rec.get("data_notes") or "")
        if "knowledge_hub/" in dn or "/Users/" in dn:
            copy_rec["data_notes"] = "已按分享视图导出（含只读学习笔记、图解与 RSI 看板），本地绝对路径已剥离。"
        for kp in copy_rec.get("knowledge_points") or []:
            if not isinstance(kp, dict):
                continue
            for rq in kp.get("raw_quotes") or []:
                if isinstance(rq, dict):
                    rq.pop("local_images", None)
            mapped_imgs: list[str] = []
            for rel in kp.get("local_images") or []:
                rel_s = str(rel).strip()
                if not rel_s:
                    continue
                if hub_dir is not None and resolve_safe_image_path(hub_dir, rel_s) is None:
                    continue
                flat = f"assets/{date_et}_{Path(rel_s).name}"
                if asset_map is not None:
                    asset_map[rel_s] = flat
                mapped_imgs.append(flat)
            kp["local_images"] = mapped_imgs
        if isinstance(copy_rec.get("rsi_proposals"), list):
            copy_rec["rsi_proposals"] = [
                _sanitize_rsi_proposal_for_share(p)
                for p in copy_rec["rsi_proposals"]
                if isinstance(p, dict)
            ]
    return copy_rec


_SHARE_RSI_ALLOWED_FIELDS = (
    "id",
    "date_et",
    "as_of_date_et",
    "source_date",
    "engine",
    "target_file",
    "title",
    "coverage",
    "status",
    "lifecycle_stage",
    "evidence_tier",
    "hypothesis",
    "suggested_change",
    "verification_plan",
    "source",
    "updated_at",
)


def _scrub_share_rsi_text(text: Any) -> str:
    s = str(text or "").strip()
    if not s:
        return ""
    # Strip parenthesized private performance / PnL / dollar clauses
    s = re.sub(
        r"[（(][^()（）]*(?:\$|US\$|USD|美元|美金|盈亏|净赚|净亏|胜率|权益|回撤|实测累计|合计影响|净影响)[^()（）]*[）)]",
        "",
        s,
        flags=re.IGNORECASE,
    )
    # Strip inline private PnL, win-rate, equity, and drawdown metric clauses (handles USD 812.25, -$320.50, 953.21 美元)
    s = re.sub(
        r"[，,；;]?\s*(?:实测|累计|合计|总|净|账户|组合)?(?:盈亏|亏损|净赚|净亏|收益|净收益|回撤|权益|胜率|win[\s_-]*rate|pnl|equity)[:：\s=]*"
        r"(?:(?:[+-]?\s*(?:USD|US\$|\$)\s*[+-]?\s*\d[\d,]*(?:\.\d+)?)|(?:[+-]?\s*\d[\d,]*(?:\.\d+)?\s*(?:%|USD|美元|美金|元)?))"
        r"[^。；;\n]*",
        "",
        s,
        flags=re.IGNORECASE,
    )
    # Strip any remaining signed/unsigned currency amounts (prefix USD/US$/$ or suffix USD/美元/美金), including CJK-adjacent
    s = re.sub(
        r"(?:[+-]?\s*(?:USD|US\$|\$)\s*[+-]?\s*\d[\d,]*(?:\.\d+)?|[+-]?\d[\d,]*(?:\.\d+)?\s*(?:USD|美元|美金))",
        "[脱敏金额]",
        s,
        flags=re.IGNORECASE,
    )
    s = re.sub(r"(\[脱敏金额\]\s*){2,}", "[脱敏金额]", s)
    s = re.sub(r"\s{2,}", " ", s).strip()
    return s


def _sanitize_rsi_proposal_for_share(item: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in _SHARE_RSI_ALLOWED_FIELDS:
        if key not in item or item[key] is None:
            continue
        val = item[key]
        if key in ("title", "hypothesis", "suggested_change", "verification_plan") or (
            key == "source" and isinstance(val, str)
        ):
            out[key] = _scrub_share_rsi_text(val)
        else:
            out[key] = val
    return out


def load_hub_snapshot(
    hub_dir: Path | str = DEFAULT_HUB_DIR,
    *,
    profile: str = "local",
    asset_map: dict[str, str] | None = None,
) -> dict[str, Any]:
    norm_profile = _normalize_snapshot_profile(profile)
    hub = Path(hub_dir)
    playbook_path = hub / "playbook.json"
    if playbook_path.exists():
        try:
            playbook = json.loads(playbook_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            playbook = _initial_playbook_data(DEFAULT_ARCHIVE_DIR)
    else:
        playbook = _initial_playbook_data(DEFAULT_ARCHIVE_DIR)

    distilled_dir = hub / "distilled"
    daily_records: list[dict[str, Any]] = []
    if distilled_dir.exists():
        for p in sorted(distilled_dir.glob("*.json"), reverse=True):
            try:
                rec = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if isinstance(rec, dict):
                daily_records.append(
                    _sanitize_record_for_profile(
                        rec,
                        profile=norm_profile,
                        asset_map=asset_map,
                        hub_dir=hub,
                    )
                )

    raw_dates = list_raw_dates(hub)
    rsi_list = _read_json_list(hub / "rsi_proposals.json")
    if norm_profile != "local":
        rsi_list = [_sanitize_rsi_proposal_for_share(x) for x in rsi_list if isinstance(x, dict)]
    if norm_profile == "local":
        g_set = bool(secrets_loader.get_secret("GEMINI_API_KEY"))
        o_set = bool(secrets_loader.get_secret("OPENAI_API_KEY"))
        llm_ready = {
            "gemini": g_set,
            "openai": o_set,
            "active_auto": "gemini" if g_set else ("openai" if o_set else "offline"),
        }
    else:
        raw_dates = []
        llm_ready = None

    snapshot: dict[str, Any] = {
        "meta": {
            "profile": norm_profile,
            "author_scope": "junk_man",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "daily_count": len(daily_records),
            "raw_day_count": len(raw_dates),
            "rsi_count": len(rsi_list),
        },
        "playbook": playbook,
        "daily_records": daily_records,
        "rsi_proposals": rsi_list,
    }
    if norm_profile == "local":
        snapshot["raw_dates"] = raw_dates
        snapshot["llm_ready"] = llm_ready
        snapshot["deploy_config"] = load_hub_config(hub)
    return snapshot


def load_hub_config(hub_dir: Path | str = DEFAULT_HUB_DIR) -> dict[str, Any]:
    cfg_path = Path(hub_dir) / "config.json"
    defaults: dict[str, Any] = {
        "cf_project_name": "",
        "cf_branch": "main",
        "auto_deploy": False,
        "with_password_gate": False,
        "last_deployed_url": "",
        "last_deployed_at": "",
    }
    if not cfg_path.exists():
        return defaults
    try:
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return defaults
    if not isinstance(loaded, dict):
        return defaults
    out = dict(defaults)
    for k in defaults:
        if k in loaded and loaded[k] is not None:
            out[k] = loaded[k]
    return out


def save_hub_config(hub_dir: Path | str, updates: dict[str, Any]) -> dict[str, Any]:
    hub = Path(hub_dir)
    cfg = load_hub_config(hub)
    if "cf_project_name" in updates:
        proj = str(updates.get("cf_project_name") or "").strip().lower()
        if proj and not _CF_PROJECT_RE.fullmatch(proj):
            raise ValueError("Cloudflare Pages 项目名仅允许小写字母、数字和连字符（1–58 位）")
        cfg["cf_project_name"] = proj
    if "cf_branch" in updates:
        br = str(updates.get("cf_branch") or "main").strip() or "main"
        if not _CF_BRANCH_RE.fullmatch(br):
            raise ValueError("Cloudflare Pages 分支名格式无效")
        cfg["cf_branch"] = br
    for bkey in ("auto_deploy", "with_password_gate"):
        if bkey in updates:
            cfg[bkey] = bool(updates[bkey])
    for skey in ("last_deployed_url", "last_deployed_at"):
        if skey in updates and updates[skey] is not None:
            cfg[skey] = str(updates[skey]).strip()
    _write_json(hub / "config.json", cfg)
    return cfg


def find_wrangler_bin(override: str | None = None) -> str:
    candidates = [
        override,
        shutil.which("wrangler"),
        "/opt/homebrew/bin/wrangler",
        "/usr/local/bin/wrangler",
    ]
    for cand in candidates:
        if cand and Path(cand).exists():
            return str(cand)
    raise DistillationError("未找到 wrangler 命令，请先安装：brew install node && npm install -g wrangler")


def deploy_to_cloudflare_pages(
    export_dir: Path | str,
    *,
    project_name: str,
    branch: str = "main",
    hub_dir: Path | str | None = None,
    wrangler_bin: str | None = None,
    runner: Callable[..., Any] | None = None,
    require_password_gate: bool = True,
) -> dict[str, Any]:
    proj = str(project_name or "").strip().lower()
    if not proj or not _CF_PROJECT_RE.fullmatch(proj):
        raise ValueError("Cloudflare Pages 项目名不能为空，且仅允许小写字母、数字和连字符")
    br = str(branch or "main").strip() or "main"
    if not _CF_BRANCH_RE.fullmatch(br):
        raise ValueError("Cloudflare Pages 分支名格式无效")

    dest = Path(export_dir)
    if not dest.exists() or not (dest / "index.html").exists():
        raise DistillationError(f"导出目录缺少 index.html: {dest}")
    if require_password_gate:
        mw_file = dest / "functions" / "_middleware.js"
        if not mw_file.exists():
            raise DistillationError(f"已启用密码门禁，但导出目录缺少 functions/_middleware.js: {dest}")
        try:
            mw_text = mw_file.read_text(encoding="utf-8")
        except OSError as exc:
            raise DistillationError(f"无法读取 functions/_middleware.js: {exc}") from None
        if mw_text != _CLOUDFLARE_MIDDLEWARE_JS:
            raise DistillationError(f"已启用密码门禁，但 functions/_middleware.js 内容不完整或已被篡改: {mw_file}")

    bin_path = find_wrangler_bin(wrangler_bin)
    cmd = [
        bin_path,
        "pages",
        "deploy",
        str(dest),
        "--project-name",
        proj,
        "--branch",
        br,
        "--commit-dirty=true",
    ]
    env = dict(os.environ)
    env["WRANGLER_HIDE_BANNER"] = "true"
    env["WRANGLER_SEND_METRICS"] = "false"

    run_fn = subprocess.run if runner is None else runner
    try:
        proc = run_fn(cmd, capture_output=True, text=True, timeout=120, env=env)
    except subprocess.TimeoutExpired:
        raise DistillationError("Wrangler 部署超时（120s）") from None
    except OSError as exc:
        raise DistillationError(f"无法启动 wrangler: {exc}") from None

    combined = f"{proc.stdout or ''}\n{proc.stderr or ''}".strip()
    low_out = combined.lower()
    if proc.returncode != 0 and ("non-interactive" in low_out or "does not exist" in low_out or "project not found" in low_out):
        create_cmd = [bin_path, "pages", "project", "create", proj, "--production-branch", br]
        try:
            create_proc = run_fn(create_cmd, capture_output=True, text=True, timeout=60, env=env)
        except subprocess.TimeoutExpired:
            raise DistillationError("Wrangler 自动创建项目超时（60s）") from None
        except OSError as exc:
            raise DistillationError(f"无法启动 wrangler 创建项目: {exc}") from None
        create_out = f"{create_proc.stdout or ''}\n{create_proc.stderr or ''}".strip()
        if create_proc.returncode == 0 or "already exists" in create_out.lower():
            try:
                proc = run_fn(cmd, capture_output=True, text=True, timeout=120, env=env)
            except subprocess.TimeoutExpired:
                raise DistillationError("Wrangler 重试部署超时（120s）") from None
            except OSError as exc:
                raise DistillationError(f"无法启动 wrangler: {exc}") from None
            combined = f"{proc.stdout or ''}\n{proc.stderr or ''}".strip()
            low_out = combined.lower()

    if proc.returncode != 0:
        tail = "\n".join(combined.splitlines()[-8:])[:450]
        if "login" in low_out or "auth" in low_out or "token" in low_out:
            raise DistillationError(f"Wrangler 尚未登录或鉴权失效，请先在本机终端执行 `wrangler login`。\n{tail}")
        if "non-interactive" in low_out:
            raise DistillationError(
                f"Wrangler 需要交互确认（可能存在多个 Cloudflare 账号或需手动首次建项目）：请先运行 `wrangler whoami` 或 `wrangler pages project create {proj} --production-branch {br}`。\n{tail}"
            )
        raise DistillationError(f"Wrangler 部署失败 (exit={proc.returncode}):\n{tail}")

    urls = _PAGES_DEV_URL_RE.findall(combined)
    prod_url = f"https://{proj}.pages.dev"
    preview_url = urls[-1] if urls else prod_url
    deployed_url = prod_url if br == "main" else preview_url
    deployed_at = datetime.now(timezone.utc).isoformat()

    if hub_dir is not None:
        save_hub_config(
            hub_dir,
            {
                "cf_project_name": proj,
                "cf_branch": br,
                "last_deployed_url": deployed_url,
                "last_deployed_at": deployed_at,
            },
        )

    return {
        "project_name": proj,
        "branch": br,
        "url": deployed_url,
        "deployment_url": preview_url,
        "deployed_at": deployed_at,
    }


_CLOUDFLARE_MIDDLEWARE_JS = """// Cloudflare Pages Functions server-side password gate for Friends Knowledge Hub.
// Configure SITE_PASSWORD in Cloudflare Pages -> Settings -> Environment Variables (Production & Preview).

const COOKIE_NAME = "jm_hub_session";
const TOKEN_TTL_SEC = 7 * 24 * 3600;

async function hmacSign(secret, payloadText) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const sig = await crypto.subtle.sign("HMAC", key, enc.encode(payloadText));
  return Array.from(new Uint8Array(sig))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

function timingSafeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function parseCookies(header) {
  const out = {};
  if (!header) return out;
  for (const part of header.split(";")) {
    const idx = part.indexOf("=");
    if (idx > 0) {
      out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim());
    }
  }
  return out;
}

function renderLoginPage(errorMsg = "") {
  const errHtml = errorMsg ? `<p style="color:#f87171;font-size:13px;margin:8px 0 0">${errorMsg}</p>` : "";
  return `<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Junkman 笔记 · 好友访问验证</title>
<style>
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#0b1020;color:#e5e7eb;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
  .box{width:min(360px,90vw);padding:28px;border-radius:14px;background:#131a2e;border:1px solid #26314d;box-shadow:0 20px 50px rgba(0,0,0,.45)}
  h1{font-size:18px;margin:0 0 8px}
  p{font-size:13px;color:#94a3b8;margin:0 0 18px;line-height:1.5}
  input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:8px;border:1px solid #334155;background:#0b1020;color:#fff;font-size:14px}
  button{margin-top:12px;width:100%;padding:10px;border:0;border-radius:8px;background:#2563eb;color:#fff;font-weight:600;cursor:pointer}
</style></head>
<body><form class="box" method="POST" action="/__hub_auth">
  <h1>Junkman 学习复盘库</h1>
  <p>此分享链接为群友/好友私密视图，请输入访问口令。</p>
  <input type="password" name="password" placeholder="输入访问口令" autofocus required />
  <button type="submit">验证进入</button>${errHtml}
</form></body></html>`;
}

export async function onRequest(context) {
  const { request, env, next } = context;
  const sitePassword = String(env.SITE_PASSWORD || "");
  if (!sitePassword) {
    return new Response("Server gate active: SITE_PASSWORD env var is not configured.", { status: 503 });
  }
  const url = new URL(request.url);
  if (url.pathname === "/__hub_auth" && request.method === "POST") {
    const form = await request.formData();
    const submitted = String(form.get("password") || "");
    if (!timingSafeEqual(submitted, sitePassword)) {
      return new Response(renderLoginPage("口令不正确，请重试"), {
        status: 401,
        headers: { "Content-Type": "text/html; charset=utf-8" },
      });
    }
    const exp = Math.floor(Date.now() / 1000) + TOKEN_TTL_SEC;
    const sig = await hmacSign(sitePassword, String(exp));
    return new Response(null, {
      status: 302,
      headers: {
        Location: "/",
        "Set-Cookie": `${COOKIE_NAME}=${exp}.${sig}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${TOKEN_TTL_SEC}`,
      },
    });
  }

  const cookies = parseCookies(request.headers.get("Cookie"));
  const rawToken = cookies[COOKIE_NAME] || "";
  const [expStr, sigHex] = rawToken.split(".");
  const expNum = Number(expStr || "0");
  if (expNum > Math.floor(Date.now() / 1000) && sigHex) {
    const expectedSig = await hmacSign(sitePassword, String(expNum));
    if (timingSafeEqual(sigHex, expectedSig)) {
      return next();
    }
  }
  return new Response(renderLoginPage(), {
    status: 401,
    headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" },
  });
}
"""


def _render_share_deploy_guide(out_dir: Path, with_password_gate: bool) -> str:
    gate_note = (
        "当前已启用服务端密码门 `functions/_middleware.js`（必须在 Cloudflare 配置 `SITE_PASSWORD`，否则返回 503）。"
        if with_password_gate
        else "当前为免密码门直连静态站（可直接 `wrangler pages deploy` 分享给朋友；如需口令门，可导出时加 `--with-password-gate` 或开启 Cloudflare Access 邮箱白名单）。"
    )
    pwd_cmd = (
        '\n# 3. 设置服务端访问口令（因启用了 --with-password-gate，必须配置）\n'
        'wrangler pages secret put SITE_PASSWORD --project-name junkman-study-share\n'
        if with_password_gate
        else ""
    )
    display_dir = f"./{out_dir.name}" if out_dir.is_absolute() else str(out_dir)
    return f"""# 部署到 Cloudflare Pages（统一分享版 · 含只读 RSI 看板）

此导出目录包含 `junk_man` 体系手册、每日蒸馏复盘（含原话与本地打包图解）以及**只读版 RSI 引擎优化看板**；已剥离你的全部本机绝对路径、API 状态与所有写入/修改按钮。

{gate_note}

## 方式一：Wrangler 命令行一键发布（推荐，无需把原文上传到 GitHub）

```bash
# 1. 安装并登录 Cloudflare Wrangler（首次）
npm install -g wrangler
wrangler login

# 2. 部署静态站到 Cloudflare Pages（首次会自动创建项目）
wrangler pages deploy "{display_dir}" --project-name junkman-study-share
{pwd_cmd}```

## 方式二：Cloudflare Zero Trust Access（按好友邮箱白名单登录，50 人内免费）

1. 先按上方 `wrangler pages deploy` 部署到 Cloudflare Pages（若不需要密码门则不加 `--with-password-gate`）。
2. 在 Cloudflare 控制台 → **Zero Trust → Access → Applications → Add an application (Self-hosted)**。
3. 填入你的 `*.pages.dev` 域名，在 Policy 中添加好友邮箱列表，好友通过一次性邮箱验证码即可登录。
"""


EXPORT_MARKER_FILE = ".junkman_share_export.json"
EXPORT_MARKER_MANAGED_BY = "junkman_distiller.export_static_site"
EXPORT_MARKER_PROFILE = "share"
DEFAULT_SHARE_EXPORT_SUBDIR = Path("exports") / "share_managed"
_LEGACY_SHARE_TOP_ENTRIES = frozenset({"index.html", "data.json", "DEPLOY_CLOUDFLARE.md", "assets", "functions"})


def _read_valid_export_marker(dest: Path) -> bool:
    if dest.is_symlink() or not dest.is_dir():
        return False
    marker = dest / EXPORT_MARKER_FILE
    if marker.is_symlink() or not marker.is_file():
        return False
    try:
        parsed = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return False
    return (
        isinstance(parsed, dict)
        and parsed.get("managed_by") == EXPORT_MARKER_MANAGED_BY
        and parsed.get("profile") == EXPORT_MARKER_PROFILE
    )


def _is_pure_legacy_share_dir(dest: Path) -> bool:
    if dest.is_symlink() or not dest.is_dir():
        return False
    if (dest / EXPORT_MARKER_FILE).exists() or (dest / EXPORT_MARKER_FILE).is_symlink():
        return False
    if not (dest / "index.html").is_file() or not (dest / "data.json").is_file():
        return False
    entries = list(dest.iterdir())
    return all(e.name in _LEGACY_SHARE_TOP_ENTRIES for e in entries)


def _validate_export_target_base(hub: Path, dest: Path) -> None:
    if dest.is_symlink():
        raise DistillationError(f"拒绝导出到符号链接路径: {dest}")
    hub_res = hub.resolve()
    dest_res = dest.resolve()
    if dest_res == Path("/").resolve() or dest_res == Path.home().resolve():
        raise DistillationError(f"拒绝导出到根目录或用户主目录: {dest}")
    if dest_res == hub_res or dest_res in hub_res.parents:
        raise DistillationError(f"拒绝导出到知识库根目录或其父目录: {dest}")
    for protected in ("raw", "distilled", "bundles", "rsi_reviews", "cache"):
        prot_res = (hub_res / protected).resolve()
        if dest_res == prot_res or prot_res in dest_res.parents:
            raise DistillationError(f"拒绝导出到知识库受保护子目录 {protected}: {dest}")


def _validate_safe_export_dest(hub: Path, dest: Path) -> None:
    _validate_export_target_base(hub, dest)
    if dest.exists():
        if not dest.is_dir():
            raise DistillationError(f"导出目标存在且不是目录: {dest}")
        has_entries = any(dest.iterdir())
        if has_entries and not _read_valid_export_marker(dest):
            if _is_pure_legacy_share_dir(dest):
                raise DistillationError(
                    f"目标目录为缺少导出标记 {EXPORT_MARKER_FILE} 的旧版分享目录，拒绝覆盖删除；"
                    f"请改用专用目录 knowledge_hub/{DEFAULT_SHARE_EXPORT_SUBDIR} 或显式使用 --upgrade-legacy-export 保留备份升级: {dest}"
                )
            raise DistillationError(
                f"目标目录非空且导出标记文件 {EXPORT_MARKER_FILE} 缺失、损坏或归属无效（或混有无关文件），拒绝覆盖以免误删文件: {dest}"
            )


def upgrade_legacy_share_export(
    hub_dir: Path | str,
    legacy_dir: Path | str,
    *,
    with_password_gate: bool = True,
    ui_template_path: Path | str | None = None,
) -> dict[str, Any]:
    """Upgrade a pure pre-marker share export directory without losing old files."""
    if not with_password_gate:
        raise DistillationError("升级分享目录必须保留密码门")
    hub = Path(hub_dir)
    dest = Path(legacy_dir)
    _validate_export_target_base(hub, dest)
    if _read_valid_export_marker(dest):
        return {
            "upgraded": False,
            **export_static_site(
                hub,
                dest,
                profile="share",
                with_password_gate=with_password_gate,
                ui_template_path=ui_template_path,
            ),
        }
    if not _is_pure_legacy_share_dir(dest):
        raise DistillationError(
            f"目录不是纯净的旧版分享导出（含无关文件、符号链接或损坏标记），拒绝升级以免误删文件: {dest}"
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    fresh_dir = Path(tempfile.mkdtemp(prefix=f".{dest.name}.upgrade_fresh.", dir=str(dest.parent)))
    backup_dir = dest.parent / f"{dest.name}.legacy_backup.{int(datetime.now(timezone.utc).timestamp() * 1000)}_{os.getpid()}"
    try:
        fresh_dir.rmdir()
        exp = export_static_site(
            hub,
            fresh_dir,
            profile="share",
            with_password_gate=with_password_gate,
            ui_template_path=ui_template_path,
        )
        # The guide and receipt must refer to the destination after the atomic swap.
        (fresh_dir / "DEPLOY_CLOUDFLARE.md").write_text(
            _render_share_deploy_guide(dest, with_password_gate=True), encoding="utf-8"
        )
        if not _read_valid_export_marker(fresh_dir):
            raise DistillationError("新版升级目录缺少有效导出标记")
        for req_name in ("index.html", "data.json", "DEPLOY_CLOUDFLARE.md"):
            fp = fresh_dir / req_name
            if not fp.is_file():
                raise DistillationError(f"新版升级目录缺少 {req_name}")
            txt = fp.read_text(encoding="utf-8")
            if "/Users/" in txt or "raw/images/" in txt:
                raise DistillationError(f"新版升级目录 {req_name} 仍含本地路径，中止切换")
        if with_password_gate:
            mw = fresh_dir / "functions" / "_middleware.js"
            if not mw.is_file() or mw.read_text(encoding="utf-8") != _CLOUDFLARE_MIDDLEWARE_JS:
                raise DistillationError("新版升级目录密码门中间件校验失败")

        dest.rename(backup_dir)
        try:
            fresh_dir.rename(dest)
        except Exception as exc:
            try:
                if backup_dir.exists() and not dest.exists():
                    backup_dir.rename(dest)
            except OSError as rb_exc:
                raise DistillationError(
                    f"旧版分享升级切换与自动回滚均失败，旧版完整保留于 {backup_dir} ({rb_exc})"
                ) from exc
            raise
    except Exception:
        if fresh_dir.exists():
            shutil.rmtree(fresh_dir, ignore_errors=True)
        raise

    return {
        "upgraded": True,
        "verified": True,
        "legacy_backup_dir": str(backup_dir),
        **exp,
        "out_dir": str(dest),
        "index_html": str(dest / "index.html"),
        "extras": [str(dest / Path(path).relative_to(fresh_dir)) for path in exp["extras"]],
    }


def export_static_site(
    hub_dir: Path | str,
    out_dir: Path | str,
    *,
    profile: str = "share",
    with_password_gate: bool = False,
    ui_template_path: Path | str | None = None,
) -> dict[str, Any]:
    norm_profile = _normalize_snapshot_profile(profile)
    if norm_profile != "share":
        raise ValueError("静态导出仅支持分享视图 'share'")
    hub = Path(hub_dir)
    dest = Path(out_dir)
    _validate_safe_export_dest(hub, dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tpl = DEFAULT_UI_TEMPLATE if ui_template_path is None else Path(ui_template_path)
    if not tpl.exists():
        raise FileNotFoundError(f"找不到网页模板: {tpl}")

    asset_map: dict[str, str] = {}
    snapshot = load_hub_snapshot(hub, profile="share", asset_map=asset_map)

    staging = Path(tempfile.mkdtemp(prefix=f".{dest.name}.staging.", dir=str(dest.parent)))
    old_backup: Path | None = None
    swapped = False
    try:
        assets_copied = 0
        assets_dir = staging / "assets"
        if asset_map:
            assets_dir.mkdir(parents=True, exist_ok=True)
            for src_rel, flat_rel in asset_map.items():
                src_file = resolve_safe_image_path(hub, src_rel)
                if src_file is None:
                    continue
                shutil.copy2(src_file, staging / flat_rel)
                assets_copied += 1

        data_json = json.dumps(snapshot, ensure_ascii=False, indent=2)
        (staging / "data.json").write_text(data_json + "\n", encoding="utf-8")

        # Escape '<' as '\u003c' so embedded JSON can never prematurely close <script>.
        safe_bootstrap = json.dumps(snapshot, ensure_ascii=False).replace("<", "\\u003c")
        html_tpl = tpl.read_text(encoding="utf-8")
        bootstrap_tag = f"<script>window.__HUB_BOOTSTRAP__ = {safe_bootstrap};</script>"
        if "<!-- __HUB_BOOTSTRAP_PLACEHOLDER__ -->" in html_tpl:
            rendered_html = html_tpl.replace("<!-- __HUB_BOOTSTRAP_PLACEHOLDER__ -->", bootstrap_tag, 1)
        else:
            rendered_html = html_tpl.replace("</head>", f"{bootstrap_tag}\n</head>", 1)
        (staging / "index.html").write_text(rendered_html, encoding="utf-8")

        extras: list[str] = [str(dest / "DEPLOY_CLOUDFLARE.md")]
        if with_password_gate:
            fn_dir = staging / "functions"
            fn_dir.mkdir(parents=True, exist_ok=True)
            (fn_dir / "_middleware.js").write_text(_CLOUDFLARE_MIDDLEWARE_JS, encoding="utf-8")
            extras.append(str(dest / "functions" / "_middleware.js"))
        (staging / "DEPLOY_CLOUDFLARE.md").write_text(
            _render_share_deploy_guide(dest, with_password_gate=with_password_gate),
            encoding="utf-8",
        )
        (staging / EXPORT_MARKER_FILE).write_text(
            json.dumps(
                {"managed_by": EXPORT_MARKER_MANAGED_BY, "profile": EXPORT_MARKER_PROFILE},
                ensure_ascii=False,
            ) + "\n",
            encoding="utf-8",
        )

        if dest.exists():
            old_backup = dest.parent / f".{dest.name}.old.{os.getpid()}.{int(datetime.now(timezone.utc).timestamp() * 1000)}"
            dest.rename(old_backup)
        staging.rename(dest)
        if not (dest / "index.html").is_file() or not (dest / "data.json").is_file():
            raise DistillationError("导出目录切换后缺少关键静态产物")
        swapped = True
    except Exception as exc:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
        if not swapped and old_backup is not None and old_backup.exists() and not dest.exists():
            try:
                old_backup.rename(dest)
            except OSError as rb_exc:
                raise DistillationError(
                    f"导出目录替换失败且自动回滚失败，原目录完整保留于备份路径: {old_backup} ({rb_exc})"
                ) from exc
        raise
    finally:
        if swapped and old_backup is not None and old_backup.exists():
            shutil.rmtree(old_backup, ignore_errors=True)

    return {
        "profile": "share",
        "with_password_gate": with_password_gate,
        "out_dir": str(dest),
        "index_html": str(dest / "index.html"),
        "daily_count": len(snapshot["daily_records"]),
        "rsi_count": len(snapshot["rsi_proposals"]),
        "assets_copied": assets_copied,
        "extras": extras,
    }


def _setup_llm_key_interactive(provider: str) -> int:
    key_name = "GEMINI_API_KEY" if provider == "gemini" else "OPENAI_API_KEY"
    print(f"请输入你的 {key_name}（输入过程隐藏，将安全写入 0600 权限的 {secrets_loader.DEFAULT_ENV_PATH}）：")
    val = getpass.getpass(f"{key_name}: ").strip()
    if not val:
        print("输入为空，已取消。", file=sys.stderr)
        return 1
    secrets_loader.write_dotenv({key_name: val})
    print(f"已安全保存 {key_name} 到 {secrets_loader.DEFAULT_ENV_PATH}（chmod 600，Git 已忽略）。")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Dual-mode Junkman knowledge distiller & static exporter")
    parser.add_argument("--hub-dir", default=str(DEFAULT_HUB_DIR), help="Knowledge hub directory (default: knowledge_hub)")
    parser.add_argument("--date", default="", help="US Eastern trading date YYYY-MM-DD (default: today ET)")
    parser.add_argument("--mode", choices=("auto", "gemini", "openai", "offline"), default="auto", help="Distillation engine mode")
    parser.add_argument("--seed-archive", action="store_true", help="Initialize/update playbook & archive seed records from research_archive/")
    parser.add_argument("--apply-distillation", default="", help="Apply external/Antigravity distilled JSON file into knowledge_hub")
    parser.add_argument("--export-site", default="", help="Export unified read-only share static site directory for Cloudflare Pages")
    parser.add_argument("--upgrade-legacy-export", action="store_true", help="Non-destructively upgrade a legacy pre-marker share export directory while keeping a backup")
    parser.add_argument("--profile", choices=("share", "public", "friends"), default="share", help=argparse.SUPPRESS)
    parser.add_argument("--with-password-gate", action="store_true", help="Include Cloudflare Pages Functions server-side SITE_PASSWORD gate")
    parser.add_argument("--deploy-cf-project", default="", help="Deploy exported share site to this Cloudflare Pages project via wrangler")
    parser.add_argument("--cf-branch", default="main", help="Cloudflare Pages branch name (default: main)")
    parser.add_argument("--auto-deploy", action="store_true", help="Automatically deploy to configured cf_project_name in knowledge_hub/config.json")
    parser.add_argument("--distill-today", action="store_true", help="Explicitly distill today's ET raw messages even when --export-site is also specified")
    parser.add_argument("--skip-if-empty", action="store_true", help="Skip distilling/export/deploy cleanly when raw messages for date_et are empty")
    parser.add_argument("--setup-llm-key", choices=("gemini", "openai"), default="", help="Store GEMINI_API_KEY or OPENAI_API_KEY safely in 0600 .env")
    parser.add_argument("--notify-discord", action="store_true", help="Send a concise distillation summary to DISCORD_REPORT_WEBHOOK_URL if configured")
    parser.add_argument("--run-rsi-review", action="store_true", help="Also run zero-API post-close ledger RSI review (daily_rsi_review.py)")
    args = parser.parse_args()

    if args.setup_llm_key:
        return _setup_llm_key_interactive(args.setup_llm_key)

    hub = Path(args.hub_dir).expanduser()
    target_date = args.date or _et_today()
    raw_empty = not load_raw_messages(hub, target_date)

    if args.seed_archive:
        res = seed_knowledge_hub(hub)
        print(json.dumps({"action": "seed_archive", **res}, ensure_ascii=False, indent=2))

    if args.apply_distillation:
        rec = apply_distillation_file(hub, Path(args.apply_distillation).expanduser())
        print(json.dumps({
            "action": "apply_distillation",
            "date_et": rec["date_et"],
            "mode": rec["mode"],
            "knowledge_points": rec["stats"]["knowledge_points"],
            "rsi_proposals": rec["stats"]["rsi_proposals"],
        }, ensure_ascii=False, indent=2))
    elif args.date or args.distill_today or args.skip_if_empty or not (args.seed_archive or args.export_site or args.deploy_cf_project or args.run_rsi_review):
        if args.skip_if_empty and raw_empty and not args.run_rsi_review:
            print(json.dumps({"action": "distill_day", "date_et": target_date, "status": "skipped_empty"}, ensure_ascii=False, indent=2))
            return 0
        if not (args.skip_if_empty and raw_empty):
            rec = distill_day(hub, target_date, mode=args.mode)
            print(json.dumps({
                "action": "distill_day",
                "date_et": rec["date_et"],
                "mode": rec["mode"],
                "raw_messages": rec["stats"]["raw_messages"],
                "knowledge_points": rec["stats"]["knowledge_points"],
                "rsi_proposals": rec["stats"]["rsi_proposals"],
                "bundle_path": rec.get("bundle_path", ""),
            }, ensure_ascii=False, indent=2))
            if args.notify_discord:
                webhook = secrets_loader.get_secret("DISCORD_REPORT_WEBHOOK_URL") or secrets_loader.get_secret("DISCORD_SPX_WEBHOOK_URL")
                if webhook:
                    msg = (
                        f"[Junkman 每日蒸馏] {rec['date_et']} ({rec['mode']})\n"
                        f"原文 {rec['stats']['raw_messages']} 条 · 截图 {rec['stats']['images']} 张 · "
                        f"知识点 {rec['stats']['knowledge_points']} 条 · RSI提案 {rec['stats']['rsi_proposals']} 条\n"
                        f"{rec['one_line_summary']}"
                    )
                    req = urllib.request.Request(
                        webhook,
                        data=json.dumps({"content": msg[:1900], "allowed_mentions": {"parse": []}}).encode("utf-8"),
                        headers={"Content-Type": "application/json; charset=utf-8"},
                        method="POST",
                    )
                    try:
                        urllib.request.urlopen(req, timeout=10).close()
                    except Exception as exc:
                        print(f"[警告] Discord 通知失败: {exc}", file=sys.stderr)

    if args.run_rsi_review:
        import daily_rsi_review

        rsi_res = daily_rsi_review.run_daily_rsi_review(target_date, hub_dir=hub)
        print(json.dumps({
            "action": "daily_rsi_review",
            "date_et": rsi_res["date_et"],
            "day_trades_count": rsi_res["day_trades_count"],
            "loss_reflections": len(rsi_res["daily_loss_reflections"]),
            "auto_proposals": len(rsi_res["auto_proposals"]),
            "md_path": rsi_res["md_path"],
        }, ensure_ascii=False, indent=2))
        if args.skip_if_empty and raw_empty and int(rsi_res.get("day_trades_count") or 0) == 0:
            print(json.dumps({"action": "distill_day", "date_et": target_date, "status": "skipped_empty"}, ensure_ascii=False, indent=2))
            return 0

    cfg = load_hub_config(hub)
    deploy_requested = bool(args.deploy_cf_project or args.auto_deploy)
    effective_password_gate = bool(
        deploy_requested or args.upgrade_legacy_export or args.with_password_gate or cfg.get("with_password_gate")
    )

    exported_dir: Path | None = None
    if args.export_site:
        exported_dir = Path(args.export_site).expanduser()
        # Previously installed LaunchAgents embed the old relative path in their plist.
        # Redirect only that default unattended invocation. Never move a user's old site.
        if (args.auto_deploy and args.distill_today and args.run_rsi_review
                and not args.upgrade_legacy_export
                and exported_dir == Path("knowledge_hub/exports/share")):
            exported_dir = hub / DEFAULT_SHARE_EXPORT_SUBDIR
        if args.upgrade_legacy_export and _is_pure_legacy_share_dir(exported_dir):
            exp = upgrade_legacy_share_export(
                hub,
                exported_dir,
                with_password_gate=effective_password_gate,
            )
        else:
            exp = export_static_site(
                hub,
                exported_dir,
                profile=args.profile,
                with_password_gate=effective_password_gate,
            )
        print(json.dumps({"action": "export_site", **exp}, ensure_ascii=False, indent=2))

    target_proj = args.deploy_cf_project.strip().lower()
    if target_proj:
        cfg = save_hub_config(
            hub,
            {
                "cf_project_name": target_proj,
                "cf_branch": args.cf_branch,
                "auto_deploy": True,
                "with_password_gate": effective_password_gate,
            },
        )
    elif args.auto_deploy:
        target_proj = str(cfg.get("cf_project_name") or "").strip().lower()

    if args.deploy_cf_project or args.auto_deploy:
        if not target_proj:
            print(json.dumps({"action": "deploy_cloudflare", "status": "skipped_not_configured"}, ensure_ascii=False, indent=2))
        else:
            if exported_dir is None:
                exported_dir = hub / DEFAULT_SHARE_EXPORT_SUBDIR
                exp = export_static_site(
                    hub,
                    exported_dir,
                    profile="share",
                    with_password_gate=effective_password_gate,
                )
                print(json.dumps({"action": "export_site", **exp}, ensure_ascii=False, indent=2))
            dep = deploy_to_cloudflare_pages(
                exported_dir,
                project_name=target_proj,
                branch=args.cf_branch or str(cfg.get("cf_branch") or "main"),
                hub_dir=hub,
                require_password_gate=effective_password_gate,
            )
            print(json.dumps({"action": "deploy_cloudflare", **dep}, ensure_ascii=False, indent=2))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
