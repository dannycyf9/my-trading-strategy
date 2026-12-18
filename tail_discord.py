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

from flow_strategy import parse_occ_symbol
from tail_engine import ALL_CHECKPOINTS, minute_grade, MAX_QUOTE_AGE_SEC, finite_float, parse_ts_utc
from tail_stage_bc import VOTE_SPREAD_THRESHOLD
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


def _field(name: str, value: str) -> dict[str, Any]:
    return {"name": name, "value": value, "inline": False}


_GRADES = {"A": "🟢 A 完整", "B": "🟡 B 仅参考", "C": "🔴 C 不可用"}
_DIRECTIONS = {"BULL": "偏多", "BEAR": "偏空", "NEUTRAL": "震荡"}


def _minute_view(snap: dict) -> tuple[str, int, str, str]:
    grade, reason = minute_grade(snap)
    obs = next(iter((snap.get("minutes") or {}).values()), {}).get("observed") or {}
    secs = obs.get("distinct_source_seconds") or 0
    if snap.get("status") == "MISSED" or not isinstance(secs, int) or not 0 <= secs <= 60:
        secs = 0
    bl = (snap.get("stage_b") or {}).get("baseline") or {}
    direction = None
    if grade == "A" and bl.get("status") == "OK":
        direction = bl.get("direction")
    elif grade == "B":
        direction = bl.get("observed_hint")
    bias = _DIRECTIONS.get(direction, "")
    text = _GRADES[grade]
    if bias:
        text += f" · {bias}"
    delta = finite_float(obs.get("delta_pts"))
    if grade != "C" and delta is not None:
        text += f" {delta:+.2f} 点"
    text += f" · {secs}/60 秒"
    if grade != "A":
        text += f" · {reason}"
    return grade, secs, bias, text


def _lottery(snap: dict, m: dict) -> tuple[dict | None, str]:
    """Read only the frozen checkpoint. Never reconstruct missing legs or use a later price."""
    cid = snap["checkpoint_id"]
    if cid not in ("CP_51", "CP_55") or snap["status"] == "MISSED":
        return None, "未在指定窗口完成观察。"
    obs = m.get("observed") or {}
    grade, reason = minute_grade(snap)
    if grade == "B":
        return None, "方向仅供参考，只有 A 级分钟可筛选合约。"
    if grade != "A":
        return None, reason + "，跳过合约筛选。"
    sb = snap.get("stage_b") or {}
    bl = sb.get("baseline") or {}
    direction = bl.get("direction")
    if snap["status"] != "STAGE_A_OBSERVED" or bl.get("status") != "OK":
        return None, "缺少有效的实时点位或采集异常，无法确认方向。"
    if direction not in ("BULL", "BEAR"):
        return None, "上一分钟多空拉锯，没有清晰方向。"
    if cid == "CP_51" and (sb.get("comparison") or {}).get("label") == "CONFLICT":
        return None, "相邻两分钟方向相反，暂不追涨杀跌。"
    if cid == "CP_55" and (sb.get("period_55_hypothesis") or {}).get("verdict") != direction + "_CONTINUATION_OBSERVED":
        return None, "前一段走势没有得到突破和新一分钟首笔点位的共同确认。"

    bull = direction == "BULL"
    side, sign = ("Call", 1) if bull else ("Put", -1)
    sc = snap.get("stage_c") or {}
    support = [label for key, label in (("flow_vote", "期权成交"), ("gex_key_level_vote", "做市商关键位"))
               if sign * (sc.get(key) or 0) > 0]
    if (not support or sc.get("status") != "OK" or sc.get("verdict") != side.upper() + "_BIAS_RESEARCH_ONLY"
            or (sc.get("spread") or 0) < VOTE_SPREAD_THRESHOLD):
        return None, "期权成交和做市商关键位对这个方向的支持不足。"

    book = snap.get("straddle_space") or {}
    space = book.get("space") or {}
    if book.get("status") != "OK" or not space:
        return None, "缺少同步的平值看涨和看跌报价，无法核实期权价格。"
    options = book.get("otm_calls" if bull else "otm_puts") or []
    if not options:
        return None, "没有通过时效和价差检查的同向虚值合约。"
    leg = options[0]  # The engine sorts qualified visible strikes by distance.
    bad = "合约、点位或报价未通过校验。"
    try:
        root, expiry, right, strike = parse_occ_symbol(leg.get("symbol"))
    except ValueError:
        return None, bad
    spot = finite_float(book.get("spot_usd"), positive=True)
    bid = finite_float(leg.get("bid"), positive=True)
    ask = finite_float(leg.get("ask"), positive=True)
    if (root != "SPXW" or expiry != snap["session_date_et"] or right != side[0] or right != leg.get("right")
            or strike != leg.get("strike") or not spot or sign * (strike - spot) <= 0
            or not bid or not ask or ask < bid or ask - bid > max(0.30, 0.20 * bid)):
        return None, bad

    freeze = parse_ts_utc(snap.get("frozen_at_utc"))
    quoted = parse_ts_utc(leg.get("quoted_at_utc"))
    received = parse_ts_utc(leg.get("received_at_utc"))
    available = parse_ts_utc(leg.get("available_at_utc"))
    times = [quoted, parse_ts_utc(book.get("spot_ts_utc")), parse_ts_utc(space.get("call_quoted_at_utc")),
             parse_ts_utc(space.get("put_quoted_at_utc"))]
    if (not all(times) or not freeze or not received or not available or not quoted <= received <= available <= freeze
            or max(times) > freeze or freeze.astimezone(ET).date().isoformat() != expiry):
        return None, bad
    deadline = min(times) + timedelta(seconds=MAX_QUOTE_AGE_SEC)
    if deadline < freeze:
        return None, "点位或报价已过期。"

    midpoint = (obs["sample_open"] + obs["sample_close"]) / 2
    if sign * (spot - midpoint) <= 0:
        return None, "SPX 已回到上一分钟实体中点或反向越过中点。"
    breakeven = strike + sign * ask
    needed = round(sign * (breakeven - spot), 4)
    if needed > obs["range_pts"]:
        return None, f"最近可见虚值合约到期回本还需走 {needed:.2f} 点，超过上一分钟振幅 {obs['range_pts']:.2f} 点。"
    return dict(direction=direction, side=side, strike=strike, spot=spot, ask=ask, bid=bid,
                quoted=quoted, deadline=deadline, midpoint=midpoint, needed=needed, breakeven=breakeven,
                support="、".join(support)), ""


def _close_text(snap: dict) -> str:
    lv = (snap.get("extra_obs") or {}).get("last_visible_spx") or {}
    if not lv.get("verified"):
        return "缺少可核实的收盘前 SPX 点位，暂不计算命中率。"
    text = f"最后可见 SPX {lv['price']:,.2f}（{_fmt_et(lv['event_at_utc'])}），仅用于方向核对。"
    recon = (snap.get("stage_b") or {}).get("close_reconciliation") or {}
    hits = [r["hit"] for r in (recon.get("checkpoints") or {}).values() if r.get("hit") is not None]
    if recon.get("status") == "OK" and hits:
        text += f"\n方向吻合 {sum(hits)}/{len(hits)} 次，不代表期权盈利。"
    return text


def build_tail_checkpoint_event(snap: dict[str, Any]) -> dict[str, Any]:
    sess, cid, label = snap["session_date_et"], snap["checkpoint_id"], snap["label_et"]
    ver = str(snap.get("version") or "tail")
    event = {
        "event_type": "tail_card", "title_prefix": "SPX 尾盘观察", "session_date_et": sess,
        "signal_id": f"tail-{sess}-{cid}-{ver}", "strategy_version": ver, "direction": None,
        "embed_username": "SPX 尾盘观察 Bot", "embed_footer": f"{sess} · 仅研究观察 · 未下单",
    }
    if cid == "CP_61":
        event.update(embed_title=f"🏁 {label}｜SPX 收盘核对", embed_fields=[_field("收盘前最后点位", _close_text(snap))])
    else:
        m = (snap.get("minutes") or {}).get("m50" if cid == "CP_51" else "m54") or {}
        grade, _, _, text = _minute_view(snap)
        obs = m.get("observed") or {}
        if grade != "C":
            text += (f"\nSPX {obs['sample_open']:,.2f} → {obs['sample_close']:,.2f}"
                     f" · 振幅 {obs['range_pts']:.2f} 点")
        move = _field("上一分钟怎么走", text)
        pick, reason = _lottery(snap, m)
        wait = f"⚪ {label}｜SPX 观望 · 不选彩票"
        if not pick:
            issues = snap.get("unavailable_reasons") or []
            if "NO_QUALIFIED_FIRST_TICK_IN_3S_WINDOW" in issues:
                reason += "新一分钟开头 3 秒内也没有合格点位。"
            if "UNCONFIRMED" in str((snap.get("straddle_space") or {}).get("reason")):
                reason += "平值合约订阅尚未确认。"
            event.update(embed_title=wait, embed_fields=[_field("为什么跳过", reason), move])
        else:
            bull = pick["direction"] == "BULL"
            bias, verb, cancel = ("偏多", "涨", "回落至") if bull else ("偏空", "跌", "反弹至")
            deadline_et = pick["deadline"].astimezone(ET).strftime("%H:%M:%S.%f")[:-3]
            phase = "前一段走势延续，" if cid == "CP_55" else ""
            title = f"{label}｜{bias} · 尾盘彩票候选 SPXW {pick['strike']:g} {pick['side']}"
            fields = [
                _field("今日到期 · 最近可见虚值档",
                       f"买盘 ${pick['bid']:.2f} / 卖盘 ${pick['ask']:.2f}（{_fmt_et(pick['quoted'].isoformat())}）\n"
                       f"按卖价估算，每张权利金 ${pick['ask'] * 100:,.2f}，可能全部损失。"),
                _field("为什么看这张", f"{phase}{pick['support']}也{bias}。SPX 现报 {pick['spot']:,.2f}，"
                       f"到期需再{verb} {pick['needed']:.2f} 点至 {pick['breakeven']:,.2f} 才回本（未计费），所需幅度不超过上一分钟振幅。"),
                move,
                _field("什么时候放弃", f"SPX {cancel} {pick['midpoint']:,.2f} 即放弃。快照有效至 {deadline_et} ET，过时不追。振幅不保证重现。"),
            ]
            event.update(embed_title=title, embed_fields=fields, direction=pick["direction"],
                         candidate_valid_until_utc=pick["deadline"].isoformat(),
                         expired_view=dict(embed_title=wait, direction=None,
                                           embed_fields=[_field("为什么跳过", "发送前点位或报价已过期，不追单。"), move]))
    validate_embed_budget(build_payload(event))
    return event


def build_tail_reversal_event(rev: dict[str, Any]) -> dict[str, Any]:
    """Build Discord embed event for one Section 7.1 intraday A/V reversal candidate or invalidation."""
    sess = str(rev["session_date_et"])
    eid = str(rev["event_id"])
    kind = str(rev["event_kind"])
    d = str(rev["direction"])
    is_inv = kind == "REVERSAL_INVALIDATED"
    move = "冲高回落" if d == "A" else "探底回升"
    if is_inv:
        title = f"⚠️ SPX {move}已失效"
        fields = [_field("为什么失效", f"SPX 在 {_fmt_et(rev['invalidated_at_utc'])} 到达 {rev['breach_price']}，"
                         f"重新越过此前拐点 {rev['pivot_price']}。")]
    else:
        title = f"🌀 SPX {move} · 观察反转"
        flow = {"ALIGNED": "同向", "CONFLICT": "方向相反"}.get(rev.get("flow_alignment"), "尚未确认")
        quote = "有可用记录" if rev.get("quote_evaluability") == "OK" else "缺少可用记录"
        fields = [
            _field("刚刚发生了什么", f"SPX 从 {rev['origin_price']} 走到 {rev['pivot_price']}，"
                   f"随后反向走了 {rev['pullback_pts']} 点至 {rev['trigger_price']}。"),
            _field("还有哪些证据", f"期权资金流{flow}，报价{quote}。仅观察形态，不选合约。"),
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
        "embed_footer": f"{sess} · 仅研究观察 · 未下单",
    }
    validate_embed_budget(build_payload(ev))
    return ev


def build_tail_summary_event(summary: dict[str, Any]) -> dict[str, Any]:
    """Build Discord embed event for post-close daily Stage A+B+C summary."""
    sess = str(summary["session_date_et"])
    ver = str(summary.get("version") or "tail")
    cps = summary.get("checkpoints") or []
    by_id = {c["checkpoint_id"]: c for c in cps if c["checkpoint_id"] in ALL_CHECKPOINTS}
    missed_cnt = sum(c.get("status") == "MISSED" for c in by_id.values())
    revs = summary.get("reversals") or []
    rev_cands = sum(1 for r in revs if r.get("event_kind") == "REVERSAL_CANDIDATE")
    rev_inv = sum(1 for r in revs if r.get("event_kind") == "REVERSAL_INVALIDATED")
    counts = dict.fromkeys("ABC", 0)
    covered = 0
    sections = []
    recap = []
    for title, ids in (("第一段", ALL_CHECKPOINTS[:3]), ("第二段", ALL_CHECKPOINTS[3:-1])):
        lines, biases = [], []
        for cid in ids:
            c = by_id.get(cid)
            if not c:
                continue
            grade, secs, bias, text = _minute_view(c)
            counts[grade] += 1
            covered += secs
            lines.append(f"**{c['label_et']}** · {text}")
            if bias and (not biases or biases[-1] != bias):
                biases.append(bias)
        if lines:
            sections.append(_field(title + " · 上一分钟观察", "\n".join(lines)))
            recap.append(title + (" → ".join(biases) if biases else "无可用方向"))

    fields = [
        _field("数据健康", f"记录 {len(by_id)}/8 个时点，错过 {missed_cnt} 个窗口。"
               f"采样覆盖 {covered}/420 秒（{covered/420:.2%}）\n"
               f"A 完整 {counts['A']} · B 仅参考 {counts['B']} · C 不可用 {counts['C']}"),
        *sections,
        _field("走势回顾（含 B 级参考）", "，".join(recap) or "暂无盘中记录"),
        _field("尾盘反转观察", f"发现 {rev_cands} 次，后续失效 {rev_inv} 次。"),
    ]
    ev = {
        "event_type": "tail_report",
        "title_prefix": "SPX 尾盘收盘复盘",
        "session_date_et": sess,
        "signal_id": f"tail-summary-{sess}-{ver}",
        "strategy_version": ver,
        "embed_username": "SPX 尾盘观察 Bot",
        "embed_title": f"📊 SPX 尾盘观察日终汇总｜{sess}",
        "embed_description": "时间为判定时点，方向描述此前一分钟。仅 A 级计入正式方向统计，B 级不选合约。",
        "embed_fields": fields,
        "embed_footer": f"{sess} · 方向观察，不计期权盈亏",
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
                now_dt = self.now_fn().astimezone(UTC)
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
                    if "candidate_valid_until_utc" in ev:
                        kwargs["now_fn"] = self.now_fn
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
                    next_dt = self.now_fn().astimezone(UTC) + timedelta(seconds=wait_s)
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


def add_radar_context(card, report, issued_at):
    """Only annotate the frozen observation. No vote, expiry or direction changes."""
    if not report or report.get("status") != "OK" or report["session_date"] != card["session_date_et"]:
        return
    band = report["fixed"]
    if not band or not (0 <= (issued_at-parse_ts_utc(report["as_of"])).total_seconds() <= 3
                        and 0 <= (issued_at-parse_ts_utc(report["spot_ts"])).total_seconds() <= 2):
        return
    pos = band["position"]
    field = _field(f"Radar 全日参考带 · {_fmt_et(band['scheduled_at'])}",
                   f"{band['lower']:,.2f} – {band['upper']:,.2f} · 已走半幅的 {pos['used_pct']:.0f}%"
                   f"（{_fmt_et(report['spot_ts'])}）。仅作位置参考。")
    updated = {**card, "embed_fields": [*card["embed_fields"], field]}
    validate_embed_budget(build_payload(updated))
    card.update(updated)
