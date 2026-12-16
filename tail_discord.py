"""Durable Discord outbox and delivery builders strictly routed to the `tail` channel.

Zero automatic retry on uncertain network errors; respects HTTP 429 `Retry-After`;
never sends from replay/preview/evaluate modes; expires stale intraday cards safely.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

from discord_notifier import (
    DeliveryError,
    build_payload,
    deliver_strict,
    validate_embed_budget,
)

ET = ZoneInfo("America/New_York")
UTC = timezone.utc


def _fmt_et(iso_ts: str | None) -> str:
    if not iso_ts:
        return "N/A"
    try:
        dt = datetime.fromisoformat(str(iso_ts).replace("Z", "+00:00"))
        return dt.astimezone(ET).strftime("%H:%M:%S ET")
    except ValueError:
        return str(iso_ts)


def _dir_cn(d: str | None) -> str:
    if d == "BULL":
        return "偏多 (BULL)"
    if d == "BEAR":
        return "偏空 (BEAR)"
    if d == "NEUTRAL":
        return "中性 (NEUTRAL)"
    return "未知 / 弃判"


def _fmt_num(val: Any, digits: int = 2, signed: bool = False) -> str:
    if val is None or isinstance(val, bool):
        return "N/A"
    return f"{float(val):+.{digits}f}" if signed else f"{float(val):.{digits}f}"


def build_tail_checkpoint_event(snap: dict[str, Any]) -> dict[str, Any]:
    """Build a Discord embed payload dictionary for one frozen Stage A+B+C checkpoint card."""
    sess = str(snap["session_date_et"])
    cid = str(snap["checkpoint_id"])
    label_et = str(snap["label_et"])
    status = str(snap["status"])
    ver = str(snap.get("version") or "tail")

    sb = snap.get("stage_b") or {}
    bl = sb.get("baseline") or {}
    sc = snap.get("stage_c") or {}
    sp_blk = snap.get("straddle_space") or {}
    sp = sp_blk.get("space")
    fl = snap.get("flow_health") or {}
    gx = snap.get("gex_health") or {}
    extra = snap.get("extra_obs") or {}

    minutes = snap.get("minutes") or {}
    m_line = "无分钟窗口"
    if minutes:
        mk, m = next(iter(minutes.items()))
        obs = m.get("observed") or {}
        if obs.get("tick_count", 0) > 0:
            m_line = (
                f"`{mk}` **{m['quality_class']}**\n"
                f"O/H/L/C `{_fmt_num(obs['sample_open'])} / {_fmt_num(obs['sample_high'])} / {_fmt_num(obs['sample_low'])} / {_fmt_num(obs['sample_close'])}`\n"
                f"Δ `{_fmt_num(obs['delta_pts'], 2, signed=True)}` · 实体 `{_fmt_num(obs['body_pct'])}%` · "
                f"源秒 `{obs['distinct_source_seconds']}/60` · 延迟 `{obs['max_delay_ms']}ms`"
            )
        else:
            m_line = f"`{mk}` **{m['quality_class']}** (0 点: `{', '.join(m.get('unavailable_reasons') or ['NO_TICKS'])}`)"

    stage_b_lines = []
    if cid != "CP_61":
        stage_b_lines.append(f"分钟基准：**{_dir_cn(bl.get('direction'))}**（`{bl.get('status')}`）")
        if bl.get("status") != "OK" and bl.get("observed_hint"):
            stage_b_lines.append(f"未认证参考倾向：`{bl['observed_hint']}`（不计入基准）")
    comp = sb.get("comparison")
    if comp:
        stage_b_lines.append(f"对比 `{comp['pair']}`：`{comp['label']}`")
    hyp = sb.get("period_55_hypothesis")
    if hyp:
        stage_b_lines.append(f"55 分延续假设：`{hyp['verdict']}`")
    lv = extra.get("last_visible_spx")
    if lv:
        if lv.get("verified"):
            stage_b_lines.append(f"最后可见 SPX：`{_fmt_num(lv.get('price'))}` @ `{_fmt_et(lv.get('event_at_utc'))}`")
        else:
            stage_b_lines.append(f"收盘尾值：`{lv.get('label', 'PENDING')}`（`{lv.get('reason')}`）")
    recon = sb.get("close_reconciliation") or {}
    if recon.get("status") == "OK":
        hits = sum(1 for r in (recon.get("checkpoints") or {}).values() if r.get("hit") is True)
        denom = sum(1 for r in (recon.get("checkpoints") or {}).values() if r.get("hit") is not None)
        stage_b_lines.append(f"收盘对账命中：`{hits}/{denom}`")

    if sp_blk.get("status") == "OK" and sp is not None:
        straddle_txt = (
            f"SPXW `{sp['strike']:g}` · W=`{sp['straddle_width_w']:.2f}`\n"
            f"带 `{sp['lower_bound']:.2f} .. {sp['upper_bound']:.2f}` (leg diff `{sp['leg_diff_ms']}ms`)"
        )
    else:
        straddle_txt = f"`空缺` ({sp_blk.get('reason') or 'UNAVAILABLE'})"

    if sc.get("status") == "OK":
        vote_txt = (
            f"Call `{sc['call_score']}` vs Put `{sc['put_score']}` · 差 `{sc['spread']}` (门槛 `{sc['threshold']}`)\n"
            f"结论：`{sc['verdict']}` · `-Gamma` 强化 `{sc['negative_gamma_amplifier']}`"
        )
    else:
        vote_txt = f"`未集齐` ({', '.join(sc.get('missing_components') or ['MISSING'])})"

    flow_txt = (
        f"Flow `{fl.get('status', 'UNKNOWN')}` (Call `${fl.get('call_premium_usd', 0):,.0f}` / Put `${fl.get('put_premium_usd', 0):,.0f}`)\n"
        f"GEX `{gx.get('status', 'UNVERIFIED')}`"
    )

    fields = [
        {"name": "时钟与冻结", "value": f"计划 `{_fmt_et(snap.get('scheduled_at_utc'))}` · 冻结 `{_fmt_et(snap.get('frozen_at_utc'))}` ({snap.get('scheduled_to_issued_ms')}ms)", "inline": False},
        {"name": "分钟质量与采样", "value": m_line[:900], "inline": False},
        {"name": "Stage B 结构基线", "value": ("\n".join(stage_b_lines) or "无")[:900], "inline": False},
        {"name": "同步跨式空间", "value": straddle_txt[:900], "inline": True},
        {"name": "Stage C 独立票表", "value": vote_txt[:900], "inline": True},
        {"name": "Flow / GEX 域健康", "value": flow_txt[:900], "inline": False},
    ]

    ev_dir = bl.get("direction") or ("BEAR" if sc.get("verdict") == "PUT_BIAS_RESEARCH_ONLY" else ("BULL" if sc.get("verdict") == "CALL_BIAS_RESEARCH_ONLY" else None))
    event = {
        "event_type": "tail_card",
        "title_prefix": "SPX 尾盘观察",
        "session_date_et": sess,
        "signal_id": f"tail-{sess}-{cid}-{ver}",
        "strategy_version": ver,
        "direction": ev_dir,
        "embed_username": "SPX 尾盘观察 Bot",
        "embed_title": f"🔎 SPX 尾盘观察｜{label_et}｜{status}",
        "embed_description": "仅观察研究，无下单信号或期权收益承诺。",
        "embed_fields": fields,
        "embed_footer": f"{ver} · {cid} · {sess} · 无自动交易",
    }
    validate_embed_budget(build_payload(event))
    return event


def build_tail_reversal_event(rev: dict[str, Any]) -> dict[str, Any]:
    """Build Discord embed event for one Section 7.1 intraday A/V reversal candidate or invalidation."""
    sess = str(rev["session_date_et"])
    eid = str(rev["event_id"])
    kind = str(rev["event_kind"])
    d = str(rev["direction"])
    is_inv = kind == "REVERSAL_INVALIDATED"
    title = (
        f"⚠️ 尾盘反转失效｜{d} 形（{rev.get('breach_price')} 突破拐点）"
        if is_inv
        else f"🌀 尾盘 {d} 形反转结构观察（{'偏空 A' if d == 'A' else '偏多 V'}）"
    )
    if is_inv:
        fields = [
            {"name": "原拐点与突破", "value": f"拐点 `{rev['pivot_price']}` @ `{_fmt_et(rev['pivot_at_utc'])}`\n突破价 `{rev['breach_price']}` @ `{_fmt_et(rev['invalidated_at_utc'])}`", "inline": False},
        ]
    else:
        fields = [
            {"name": "几何尺度", "value": f"起点 `{rev['origin_price']}` → 拐点 `{rev['pivot_price']}` → 触发 `{rev['trigger_price']}`\n幅度 `{rev['amplitude_pts']}pt` · 回撤 `{rev['pullback_pts']}pt` (`{round(float(rev['retrace_ratio'])*100, 1)}%`)", "inline": False},
            {"name": "时间窗口", "value": f"前段 `{rev['front_sec']}s` · 后段 `{rev['back_sec']}s` · 延迟 `{rev['src_delay_ms']}ms`", "inline": True},
            {"name": "独立 Flow / 报价", "value": f"Flow：`{rev.get('flow_alignment', 'UNKNOWN')}` · 报价：`{rev.get('quote_evaluability', 'UNKNOWN')}`", "inline": True},
        ]
    ev = {
        "event_type": "tail_reversal",
        "title_prefix": "SPX 尾盘反转观察",
        "session_date_et": sess,
        "signal_id": f"tail-rev-{eid}",
        "strategy_version": str(rev.get("version") or "tail_b1"),
        "direction": d,
        "embed_username": "SPX 尾盘观察 Bot",
        "embed_title": title[:256],
        "embed_description": "15:30–15:50 ET 本地路径实验，不覆盖整点定时基准，不含订单与盈亏。",
        "embed_fields": fields,
        "embed_footer": f"{rev.get('version', 'tail_b1')} · {eid} · 仅研究观察",
    }
    validate_embed_budget(build_payload(ev))
    return ev


def build_tail_summary_event(summary: dict[str, Any]) -> dict[str, Any]:
    """Build Discord embed event for post-close daily Stage A+B+C summary."""
    sess = str(summary["session_date_et"])
    ver = str(summary.get("version") or "tail")
    cps = summary.get("checkpoints") or []
    verified_cnt = sum(
        1 for c in cps
        if c.get("checkpoint_id") != "CP_61"
        and any(m.get("verified_minute") for m in (c.get("minutes") or {}).values())
    )
    missed_cnt = sum(1 for c in cps if c.get("status") == "MISSED")
    revs = summary.get("reversals") or []
    rev_cands = sum(1 for r in revs if r.get("event_kind") == "REVERSAL_CANDIDATE")
    rev_inv = sum(1 for r in revs if r.get("event_kind") == "REVERSAL_INVALIDATED")
    acc_status = str(summary.get("accounting_status") or "UNKNOWN")

    cp_lines = []
    for c in cps:
        cid = c["checkpoint_id"]
        sb = c.get("stage_b") or {}
        bl = sb.get("baseline") or {}
        sc = c.get("stage_c") or {}
        d_txt = bl.get("direction") or ("MISSED" if c.get("status") == "MISSED" else "UNAVAIL")
        v_txt = f"{sc.get('call_score')}/{sc.get('put_score')}" if sc.get("status") == "OK" else "-"
        cp_lines.append(f"`{c['label_et']}` `{c['status']}` · B=`{d_txt}` · C=`{v_txt}`")

    fields = [
        {"name": "运行质量核对", "value": f"检查点 `{len(cps)}/8` · 错窗 `{missed_cnt}` · 认证分钟 `{verified_cnt}` · 计数 `{acc_status}`", "inline": False},
        {"name": "盘中反转实验 (7.1)", "value": f"A/V 候选 `{rev_cands}` 次 · 失效 `{rev_inv}` 次", "inline": False},
        {"name": "分点明细", "value": ("\n".join(cp_lines) or "无")[:900], "inline": False},
    ]
    ev = {
        "event_type": "tail_report",
        "title_prefix": "SPX 尾盘收盘复盘",
        "session_date_et": sess,
        "signal_id": f"tail-summary-{sess}-{ver}",
        "strategy_version": ver,
        "embed_username": "SPX 尾盘观察 Bot",
        "embed_title": f"📊 SPX 尾盘观察日终汇总｜{sess}",
        "embed_description": "纯研究质量与对照复盘，无真实或模拟交易账本记录。",
        "embed_fields": fields,
        "embed_footer": f"{ver} · {sess} · 仅研究观察",
    }
    validate_embed_budget(build_payload(ev))
    return ev


def enqueue_tail_outbox_conn(
    conn: sqlite3.Connection,
    *,
    outbox_id: str,
    run_id: str,
    session_date_et: str,
    event_kind: str,
    event_payload: dict[str, Any],
    created_at_utc: datetime,
    expires_at_utc: datetime,
) -> bool:
    """Insert an outbox row transactionally using caller's already-open SQLite transaction."""
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO tail_outbox (
            outbox_id, run_id, session_date_et, event_kind,
            payload_json, status, attempts, created_at_utc, expires_at_utc, updated_at_utc
        ) VALUES (?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?)
        """,
        (
            outbox_id,
            run_id,
            session_date_et,
            event_kind,
            json.dumps(event_payload, ensure_ascii=False, allow_nan=False),
            created_at_utc.astimezone(UTC).isoformat(),
            expires_at_utc.astimezone(UTC).isoformat(),
            created_at_utc.astimezone(UTC).isoformat(),
        ),
    )
    return cur.rowcount == 1


class TailDiscordDispatcher:
    """Isolated background sender polling `tail_outbox` strictly to Discord `tail` channel."""

    def __init__(
        self,
        *,
        db_path: Path | str,
        discord_db_path: Path | str = "state/discord_events.sqlite3",
        now_fn: Callable[[], datetime] | None = None,
        opener=None,
        poll_interval_sec: float = 0.2,
        busy_timeout_ms: int = 1500,
    ) -> None:
        self.db_path = Path(db_path)
        self.discord_db_path = str(discord_db_path)
        self.now_fn = now_fn or (lambda: datetime.now(UTC))
        self.opener = opener
        self.poll_interval_sec = max(0.05, float(poll_interval_sec))
        self.busy_timeout_ms = int(busy_timeout_ms)

        self._stop = threading.Event()
        self._wake = threading.Event()
        self._drain_lock = threading.Lock()
        self._thread = threading.Thread(target=self._run_loop, name="tail-discord-dispatch", daemon=True)

    def start(self) -> None:
        if not self._thread.is_alive():
            self._thread.start()

    def wake(self) -> None:
        self._wake.set()

    def stop(self, timeout_sec: float = 3.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread.is_alive():
            self._thread.join(timeout=timeout_sec)

    def drain_once(self) -> int:
        """Process currently eligible outbox items once (used both in worker loop & synchronous tests)."""
        with self._drain_lock:
            return self._drain_once_locked()

    def _drain_once_locked(self) -> int:
        conn = sqlite3.connect(str(self.db_path), timeout=self.busy_timeout_ms / 1000.0)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms};")
        processed = 0
        try:
            now_dt = self.now_fn().astimezone(UTC)
            rows = conn.execute(
                """
                SELECT outbox_id, event_kind, payload_json, status, attempts, expires_at_utc, next_retry_at_utc
                FROM tail_outbox
                WHERE status IN ('PENDING', 'RETRY_WAIT')
                ORDER BY created_at_utc ASC, outbox_id ASC
                LIMIT 20
                """
            ).fetchall()

            for r in rows:
                oid = str(r["outbox_id"])
                exp_dt = datetime.fromisoformat(str(r["expires_at_utc"]).replace("Z", "+00:00")).astimezone(UTC)
                if now_dt > exp_dt:
                    with conn:
                        conn.execute(
                            "UPDATE tail_outbox SET status='EXPIRED_SKIPPED', last_error='expired before send', updated_at_utc=? WHERE outbox_id=?",
                            (now_dt.isoformat(), oid),
                        )
                    processed += 1
                    continue
                nr_raw = r["next_retry_at_utc"]
                if r["status"] == "RETRY_WAIT" and nr_raw:
                    nr_dt = datetime.fromisoformat(str(nr_raw).replace("Z", "+00:00")).astimezone(UTC)
                    if now_dt < nr_dt:
                        continue

                ev = json.loads(str(r["payload_json"]))
                attempts = int(r["attempts"] or 0) + 1
                try:
                    kwargs: dict[str, Any] = {"db_path": self.discord_db_path, "channel": "tail"}
                    if self.opener is not None:
                        kwargs["opener"] = self.opener
                    res = deliver_strict(ev, **kwargs)
                except DeliveryError as exc:
                    with conn:
                        conn.execute(
                            "UPDATE tail_outbox SET status='FAILED_CONFIG', attempts=?, last_error=?, updated_at_utc=? WHERE outbox_id=?",
                            (attempts, str(exc)[:200], now_dt.isoformat(), oid),
                        )
                    processed += 1
                    continue

                st = str(res.get("status") or "")
                if st in ("sent", "already_sent"):
                    with conn:
                        conn.execute(
                            "UPDATE tail_outbox SET status='SENT', attempts=?, message_id=?, last_error=NULL, updated_at_utc=? WHERE outbox_id=?",
                            (attempts, res.get("message_id"), now_dt.isoformat(), oid),
                        )
                elif st == "rate_limited":
                    ra_raw = res.get("retry_after_raw")
                    try:
                        wait_s = max(1.0, float(ra_raw)) if ra_raw is not None else 5.0
                    except (TypeError, ValueError):
                        wait_s = 5.0
                    next_dt = now_dt + timedelta(seconds=wait_s)
                    if next_dt > exp_dt:
                        with conn:
                            conn.execute(
                                "UPDATE tail_outbox SET status='EXPIRED_SKIPPED', attempts=?, last_error='429 retry window exceeds expiry', updated_at_utc=? WHERE outbox_id=?",
                                (attempts, now_dt.isoformat(), oid),
                            )
                    else:
                        with conn:
                            conn.execute(
                                "UPDATE tail_outbox SET status='RETRY_WAIT', attempts=?, next_retry_at_utc=?, last_error='HTTP 429', updated_at_utc=? WHERE outbox_id=?",
                                (attempts, next_dt.isoformat(), now_dt.isoformat(), oid),
                            )
                elif st == "rejected_4xx":
                    with conn:
                        conn.execute(
                            "UPDATE tail_outbox SET status='REJECTED_4XX', attempts=?, last_error=?, updated_at_utc=? WHERE outbox_id=?",
                            (attempts, f"HTTP {res.get('http_status')} code={res.get('discord_code')}", now_dt.isoformat(), oid),
                        )
                else:
                    # Network timeout or uncertain HTTP status: NEVER blind-retry across network
                    with conn:
                        conn.execute(
                            "UPDATE tail_outbox SET status='UNCERTAIN', attempts=?, last_error=?, updated_at_utc=? WHERE outbox_id=?",
                            (attempts, str(res.get("reason") or f"HTTP {res.get('http_status')}")[:200], now_dt.isoformat(), oid),
                        )
                processed += 1
        finally:
            conn.close()
        return processed

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                n = self.drain_once()
                if n > 0:
                    continue
            except Exception:
                pass
            self._wake.wait(timeout=self.poll_interval_sec)
            self._wake.clear()
