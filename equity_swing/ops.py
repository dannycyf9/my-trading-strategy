"""Health cards for the scheduled shadow monitor. No trading events or webhook fallback."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date
import json
import sys

from discord_notifier import deliver

from .snapshot import Unverified


def _failure_reason(exc: Exception) -> str:
    # Never forward exception text, transport payloads, filesystem paths or credentials.
    if isinstance(exc, ValueError) and str(exc) in {
        "fee schedule digest mismatch", "damaged checkpoint", "checkpoint identity mismatch",
        "unsupported portfolio schema",
    }:
        return "模拟账本检查点或费用表校验失败，请核对备份与运行版本"
    if isinstance(exc, Unverified):
        code = str(exc).removeprefix("BUDGET_BLOCKED:").split(":", 1)[0]
        reasons = {
            "ACCOUNT_BUDGET_UNVERIFIED": "账户额度或独占窗口未核实",
            "OPTIMIZER_ACTIVE": "优化器正在运行",
            "OPTIMIZER_RECENT_OR_COOLDOWN": "优化器近期有请求或处于冷却期",
            "OPTIMIZER_UNVERIFIED": "无法核实优化器状态",
            "HTTP_401_AUTH_HALT": "行情认证失败",
            "HTTP_403_AUTH_HALT": "行情权限不足",
            "HTTP_429_RATE_LIMITED": "行情请求被限流",
            "HTTP_429_MISSING_RETRY_AFTER": "限流后未收到重试时间，行情已暂停",
            "COOLDOWN_ACTIVE": "行情请求处于冷却期",
            "RPM_BUDGET_EXHAUSTED": "每分钟行情额度已用完",
            "MISSING_ALPACA_CREDENTIALS": "缺少 Alpaca 凭证",
            "ALPACA_TRANSPORT_ERROR": "行情连接失败",
            "PAGINATION_TRUNCATED": "历史行情分页未完成",
            "NON_CONTIGUOUS_SESSION": "模拟账本缺交易日，禁止跳日或补记无交易",
            "MISSING_PRIOR_CLOSE": "模拟账本缺上日结算",
            "MISSING_PREVIOUS_CLOSE": "缺上一交易日的 Moomoo 名单，暂停盘中选股",
            "INVALID_FROZEN_CLOSE": "Moomoo 盘后名单未通过校验",
            "MOOMOO_NOT_LOGGED_IN": "请检查本机 OpenD 行情登录",
            "INCOMPLETE_SCREEN": "筛选分页不完整，未冻结名单",
            "MOOMOO_QUOTA_RESERVE": "可用日线订阅不足，保留额度余量",
            "STALE_MARKET_BENCHMARK": "QQQ 或 SPY 缺失、异常或过期",
            "STALE_MARKET_SCAN": "快照超时，本轮不发选股卡",
            "STALE_WATCHLIST": "盘中扫描超时，已跳过旧行情",
            "WATCHLIST_DELIVERY_UNCONFIRMED": "盘中观察卡未确认送达",
            "RUN_CONFIG_MISMATCH": "账本与运行配置不符",
            "INVALID_SESSION_EVIDENCE": "当日证明无效",
            "HELD_BASIS_UNVERIFIED": "持仓股本口径未核实",
            "CALENDAR_OUT_OF_RANGE": "超出已核实的交易日历",
        }
        if code in reasons:
            return f"{reasons[code]}（{code}）"
    return "预检或运行异常，请检查本机日志和模拟账本"


class WatchOps:
    def __init__(self, day: date, feed: str, *, send: bool):
        self.day = day.isoformat()
        self.feed = feed.upper()
        self.send = send
        self.started = False
        self.reported: set[str] = set()

    def _emit(self, key: str, title: str, reason: str, color: int, *, fault: bool = False):
        if key in self.reported:
            return
        self.reported.add(key)
        event = {
            "event_type": "fault" if fault else "ops",
            "signal_id": f"td031-watch-{self.feed}-{key}",
            "session_date_et": self.day,
            "title_prefix": "Qullamaggie",
            "embed_title": f"{title}｜Qullamaggie · {self.feed}",
            "embed_color": color,
            "embed_footer": f"{self.day} ET · 正股研究 · 本地模拟",
            "reason": reason,
        }
        try:
            if self.send:
                status = deliver(event, channel="ops", strict_channel=True)
                print(f"equity_swing ops {key} {status}", file=sys.stderr, flush=True)
            else:
                print(json.dumps({"ops_preview": event}, ensure_ascii=False), flush=True)
        except Exception:
            # A broken webhook must never stop position protection or leak the URL.
            print(f"equity_swing ops {key} DELIVERY_UNCONFIRMED", file=sys.stderr, flush=True)

    def closed(self):
        self._emit("closed", "⚪ 美股休市", "今日跳过盘前扫描和盘中监控。", 0x94A3B8)

    def failure(self, exc: Exception, *, retrying: bool = False):
        if retrying:
            self._emit("blocked", "🟡 监控受阻", _failure_reason(exc) + "。等待下一轮，请立即核对持仓。", 0xF59E0B)
            return
        title = "🔴 监控异常退出" if self.started else "🔴 启动失败"
        self._emit("stopped" if self.started else "failed", title,
                   _failure_reason(exc) + "。监控已停止，请立即核对持仓。", 0xEF4444, fault=True)

    def watchlist_failure(self, exc: Exception, *, prepare: bool = False):
        key, title = ("prepare", "🔴 盘后名单生成异常") if prepare else ("watchlist", "🟡 盘中选股卡异常")
        self._emit(key, title, _failure_reason(exc), 0xF59E0B, fault=True)

    def observe(self, pre: dict, result: dict, read_basis: Callable[[], set[str]]):
        """Only a completed portfolio cycle can confirm startup, including before the bell."""
        if result["status"] == "WRITER_LOCK_HELD":
            self._emit("busy", "🟡 监控受阻", "模拟账本正被占用，跳过本轮。请核对监控进程。", 0xF59E0B)
            return
        waiting = result["status"] == "WAITING_FOR_OPEN"
        if waiting and self.started:
            return
        funnel = pre["funnel"]
        total, history = funnel["classified"], funnel["history_complete"]
        pool, profiles = funnel["ep_pool"], funnel["vol_gate_computable"]
        if waiting:
            try:
                basis = len(set(pre["ep_pool"]).intersection(read_basis()))
            except Exception:
                basis = None
        else:
            basis = result["pool_basis"]
        issues = {}
        if result["entry_locked"]:
            issues["lock"] = "模拟账本已锁，禁止新开，请立即核对持仓"
        if pre["cache_hit"]:
            issues["cache"] = "本次启动未重新验证 Alpaca 连接"
        if self.feed != "IEX" or pre["regime"] not in ("RISK_ON", "RISK_OFF"):
            issues["regime"] = "行情源或市场状态不满足新开条件"
        if not total or history < total or profiles < pool:
            issues["history"] = "历史行情覆盖不全，仅评估资料齐全的标的"
        if basis is None or basis < pool:
            issues["basis"] = "股本证明不足，突破排名受阻，未核实标的禁止新开"
        if not waiting and result["pool_normal"] < pool:
            issues["opening"] = "正常开盘证明不足，未核实标的禁止 EP 新开"
        if result.get("stale_symbols"):
            issues["stale"] = "盘中行情缺失或过期，受影响标的禁止新开"

        # One initial summary, then only previously unseen problems (e.g. after the bell).
        new = [k for k in issues if k not in self.reported]
        if self.started and not new:
            return
        source = "当日缓存" if pre["cache_hit"] else "盘前取数成功"
        opening = "待开盘核实" if waiting else f"{result['pool_normal']}/{pool}"
        lines = [
            f"Alpaca {source} · 股票池 {total} · 日线 {history}/{total} · 量能 {profiles}/{pool}",
            f"模拟账本已读取 · 持仓 {len(result['positions'])} · 预留 {len(result['reservations'])}",
            f"候选池股本 {basis if basis is not None else '待核实'}/{pool} · 正常开盘 {opening}",
            *issues.values(),
        ]
        if not self.started:
            key = "limited" if issues else "ready"
            title = "🟡 已启动 · 降级运行" if issues else "🟢 启动成功"
        else:
            key, title = "alert-" + new[0], "🟡 降级运行"
        self._emit(key, title, "\n".join(lines), 0xF59E0B if issues else 0x22C55E)
        self.reported.update(issues)
        self.started = True
