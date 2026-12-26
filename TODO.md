# 项目待办

最近终审合并于 **2026-12-25 ET**，代码基线 `9581e75`。本清单由 [原 TODO 独立审计](TODO_AUDIT.md) 与 Codex 交叉复审（本地忽略 `review/todo-audit-codex-response-2026-12-25.md`）合并而成，终审差异与裁决见本地 `review/todo-audit-final-2026-12-25.md`。

> **授权与证据边界**：列入本清单**不代表**已获开发、部署、删除归档、修改风控、付费订阅或策略晋级授权。截至 `2026-12-24` 收盘，四本独立影子账本累计 `233` 笔已平仓交易净额 `-$9,979.28`（统一费用 `-$10,285.50`、Lab 压力 `-$15,325.50`，`0/4` 通过正式门禁）。所有历史盈亏均属**历史模拟结果**，**已验证改善当前为 0**。

---

## 首页速览 · Top 5、近期到期与关键阻断

**下次从哪里开始（无历史上下文亦可直接接手）**：
1. **周评后续**（TD-015）待授权后人工结案仍绑定旧基线的 `OPT-0026`，再核对 GEX 修复任务能否入队。
2. **立即排期（待用户逐项授权）**：按以下 **Top 5** 顺序推进——先保磁盘与证据链，再修风控/告警与 Flow 凭证，同时从首个可用交易日起启动 `TD-007` 被动 REST 计量，最后解除优化审批与评估阻断。
3. **当前已验证分布（共 30 项）**：`P0: 6` · `P1: 9` · `P2: 6` · `P3: 4` · `冻结/硬冻结: 5`（下一未用编号 `TD-031`）。

### 当前 Top 5

| 顺序 | 编号 | 事项 | 性质 | 核心理由 |
|---:|---|---|---|---|
| 1 | **TD-016** | 归档存储容量预警、吞吐基准与无损恢复验证 | 已确认工程缺陷 | `state/research/` 已达 `77 GiB`（版本库 `36 GiB` + 分片 `35 GiB`），磁盘可用仅 `236–265 GiB`，按 `28–31 GiB/完整日` 外推约 `7.6–8.5` 个交易日耗尽（早于 `1/18`）。 |
| 2 | **TD-017、TD-018** | 四引擎资金/费用/日损/版本治理与静默挂起告警 | 已确认工程缺陷 | Flow 实际预算 `$7,500`（18 个开仓日全超 `$5,000`）；GEX 费率 `$0.04/边` 且无张数上限（最高 30 张）；Pulse 缺版本列与日损/冷却锁；宽点差挂起缺专门告警且 Pulse 先节流后发信吞错。 |
| 3 | **TD-002** | 修复 Flow 快照引用失效与 ADR-037 版本阻断 | 已确认工程缺陷 | `flow_evidence.py:43` 硬编码 `data["bucket_at"]` 并吞错，导致 12/24 全部 495 条缓存载荷与 21 笔入场 `snapshot=None`；`1.3` 升级后 `35` 笔旧版 `1.2` 阻断第七/八节整表比较。 |
| 4 | **TD-007** | `2027-01-18` 订阅切分决策包（含 ADR-037 REST 实测） | 待核实决策（含工程计量） | 本地日历 `12/25` 后至 `1/18` 前仅余 `14` 个交易日（末日 `1/15`）。需实测四引擎消耗、RPM、429 与权限限制，决策留 Pro 季付还是升 Pro+（**条件触发 TD-003**）。 |
| 5 | **TD-015** | 解除 `OPT-0026` 旧审批死锁与 F1 终态误阻断 | 已确认工程缺陷 | `optimization_loop.py:363-372` 因 `72` 条 `F1_SHADOW EXPIRED_NO_QUOTE` 阻断所有部署/回滚登记；`OPT-0026` 滞留 `APPROVED` 阻断后续 `repair/gex_buyer` 入队。 |

### 近期到期事项

- **2026-12-28 13:55 PST** · **TD-020** 已安排首轮盘后补数只读核验。
- **新版首个有合格平仓样本的日报** · **TD-005 / TD-002** 核对 Flow 1.4 的窄价差标签、入场凭证、A/B/K/M 各组笔数、跳过原因与扣费净差。无合格样本时保留待验状态。**TD-030** 单独核对 GEX 1.2 分组。
- **修复 TD-002 后首个有 Flow 入场交易日收盘** · **TD-002**：检查 `flow_heatmap_5m` 分片、精确绑定与扫描覆盖。
- **2027-01-15 ET 前（`1/18` 切分前最后交易日）** · **TD-007**：交付 Pro vs Pro+ 决策资料包。

### 关键阻断链

- **TD-016**（归档容量与队列吞吐验证）→ 阻断安全扩开 **TD-006**（`--observe-exits` 额外订阅采集）。
- **TD-002**（Flow 字段与版本分层修复）→ 阻断每日 Flow 价差/Contour 比较及 **TD-013**（Stage 2）。
- **TD-017 + TD-019**（资金费用对齐 + `G8` 试验登记与评估器扩展）→ 阻断 **TD-005** 正式冻结与**一切策略晋级**。
- **TD-015**（F1 终态检查与旧批准结案）→ 阻断未来 `repair/gex_buyer` 入队及一切部署/回滚登记。
- **TD-007**（`1/18` 订阅决策）→ 决定 **TD-003**（Pro+ `null` 兼容）是否升 P0 及 **TD-014**（Pulse 最终去留）。
- **至少 1 套引擎扣费+压测后正期望且过正式门禁** → 硬阻断 **TD-027**（实盘/券商执行接入）。

---

## 需要用户拍板的事项（未授权前全部保持现状）

1. **TD-016 · 归档存储方案**：分别批准 ① 设计与副本验证（停冗余还是保留双流、版本库如何治理）；② 正式迁移；③ 旧版本库或旧分片清理。**合并本清单不包含迁移或删除授权。**
2. **TD-017 / TD-018 · 风控与记账策略变更**：确认 Flow 压回 `$5,000`（`$4,000` 可用）、GEX 手续费口径（`$0.65/边`）/绝对张数上限/平仓日日损、Pulse 补齐日损/冷却/`strategy_version`、宽点差挂起告警与频道防误回退（变更须升版本并保留旧账）。
3. **TD-007 / TD-003 · `2027-01-18` 订阅付款**：基于 `1/15` 前证据包，拍板继续 Pro 季付还是升 Pro+（建议默认留 Pro，除非基础刚需优化后仍超限或专属策略证明扣压成本正期望与增量收益）。
4. **TD-025 · 四项独立运维减负开关**（逐项独立决策）：① 关闭 `optimization.plist` 的 `--develop`（保留 `--free-data`，切勿用整机 `PAUSE`）；② 关闭 Tail Discord 通知；③ 停止 Tail 数据采集；④ 重复 RSI 提案合并归档。
5. **TD-019 · 统计协议与提前淘汰**：是否立项单时点（如第 20 日）只杀不升的 Stage-1 无效终止 ADR，以及低频策略延长固定观察窗口（保持 `G0` 与 `G8` 红线不放宽）。
6. **TD-006 / TD-024 · 采集与有限 API 消耗**：是否将 `--observe-exits` 接入 Pulse 定时任务；SPX 73 日回测是花 `10u` 补洞 + `40u` 单笔试点、继续评估 `1,957u` 全量，还是归档冻结。
7. **TD-027 / TD-028 · 硬冻结确认**：维持券商执行路径硬冻结与 Flow ICT 额外计费 `--ict-shadow-rest` 冻结。

---

## 运行、数据与工程治理（P0 / P1 / P2）

| 编号 | 优先级 · 状态 · 性质 | 事项 | 依赖关系 | 第一步与验收条件 | 证据来源 |
|---|---|---|---|---|---|
| **TD-030** | P1 · 待评审 · 已确认统计口径缺口 | GEX 每日 A–E 入场对照按策略版本分组 | TD-017 后先分版，再用于 TD-004 | 截至 12/24，前向 A 组 18 笔中 16 笔缺版本、2 笔属 1.1。当前仅按开仓日期分期。保留原总计供对账，另按版本分列 A–E，缺版本单列且不回填。用混合版本测试核对各组保留、跳过、净额及相对 A 净差，确认日报与 Lab 一致，1.2 无样本时不得引用旧版表现。 | `s_tier_review.py` 的 `buyer_rows` / `build_report`、`strategy_lab.py`、本地 `s_tier/2026-12-24.md` |
| **TD-016** | P0 · 进行中（代码已推 `77de11a` 且 `work/optimization-release` 已对齐，待 `12/28` 实盘验收与清理授权） · 已确认工程缺陷 | 归档存储容量预警、非持仓合流、磁盘熔断与安全清理 | 清理旧库需单独授权 | **已落地 ADR-038/039/040**（提交 `77de11a`）：全量 `658/658` 通过，三向同负载基准降量 `87.81%`/`87.72%`。**2026-12-25 PST 读取端先行对齐完成**：已备份 `loop.sqlite3`/`view.json`（`work/optimization-backups/9581e75-before-77de11a-20261225/`），将 `work/optimization-release` 从 `9581e75` 切至 `77de11a`（`clean=True`、DB SHA-256 与 `WAL=0B` 不变）；Python 3.14 定向 `108/108`、旧库只读冒烟与 8 个入口 `--help` 全部通过。实盘前基线：`disk_free_gib=271.6`、`research_totals_gib=75.783`。**下一步**：**`12/28` 首个完整交易日盘后**运行只读 `--storage-report` 并核对当日 `shards`/`session_versions`/`QUEUE_DROP`/`archive_sampling_intervals`/`stream_health`；历史 `35.77 GiB`（`12/22..24`）仍待流式等价核对与用户单独授权。 | `research_archive.py`、`nightwatch_stream.py`、`spx_pulse_desk.py`、`compact_research_archive.py`、`tests/test_td016_remediation.py`、`TRADING_SYSTEM_DESIGN.md` ADR-040 |
| **TD-017** | P0 · 已完成（ADR-041，自 `12/28` 新版本前向生效） · 已确认工程缺陷 | 四引擎资金、费用、数量、日损与版本治理 | 无（旧账只读保留不倒填） | **2026-12-25 PST 已完成**：① Flow 升 `flow-gex-ict-1.4`，预算压回 `$5,000`（`$1,000` 储备 / `$4,000` 可用），同步 `strategy_eval_gate.py:57` 为 `5000.0`，`check_main_capacity` 支持浮亏扣减与熔断；② GEX 升 `gex-buyer-1.2`，费率统一 `$0.65/边`、单笔上限 `MAX_CONTRACTS_PER_TRADE=3`、`day_pnl` 改按 `closed_day_et(closed_at)`（损坏 fail-closed）并补 `$4,000` 上限；③ Pulse T3 升 `pulse-t3-1.1`，幂等新增 `strategy_version` 列（旧行留 `NULL`）、补 `day_pnl`/`-$500` 日损/`MAX_DAILY_TRADES=3`/`COOLDOWN_MINUTES=15`/`$4,000` 上限；④ ADR-041 文档化组合级总风险/总日损熔断设计（TD-027 实盘前硬前置）。新增 `tests/test_td017_governance.py` 及相关定向 `90/90` 通过。 | `flow_paper.py`、`flow_strategy.py`、`strategy_eval_gate.py`、`gex_buyer_strategy.py`、`gex_buyer_paper.py`、`pulse_t3_paper.py`、`spx_pulse_desk.py`、`tests/test_td017_governance.py`、`TRADING_SYSTEM_DESIGN.md` ADR-041 |
| **TD-018** | P0 · 已完成（待下个交易日盘中验证） · 已确认工程缺陷 | 宽价差止损挂起告警、Pulse 紧急投递修复与频道路由 | 无 | **2026-12-25 PST 已修复**：`quote_health.py` 新增 `WideSpreadHoldTracker`（连续 2 次触发、仅在投递成功后节流、解除发恢复通知，明确说明时间退出与现货止损仍有效）并接入 Flow/GEX/Pulse 三买方监控；`spx_pulse_desk.py` 将 `_last_t3_urgent_at` 移至 `deliver_event` 成功后并移除静默 `except Exception: pass`；`discord_notifier.py` `deliver()` 补 `BEGIN IMMEDIATE` 与 `strict_channel=True`（默认回退打 `stderr` 告警，`tail` 仍禁回退）。回归测试 `tests/test_td018_alerts.py` 及全量单测通过。 | `quote_health.py`、`flow_monitor.py`、`gex_buyer_monitor.py`、`gex_buyer_paper.py`、`pulse_t3_paper.py`、`spx_pulse_desk.py`、`discord_notifier.py`、`tests/test_td018_alerts.py` |
| **TD-002** | P0 · 进行中（代码已修，待 `12/28` 首个有 Flow 入场交易日验收） · 已确认工程缺陷 | Flow 快照引用修复、ADR-037 版本隔离与决策凭证验收 | 待下个有入场交易日收盘核对 | **2026-12-25 PST 代码已修复**：① `flow_evidence.py` 新增 `_payload_bucket_at`（支持 `data.bucket_at` 回退 `data.generated_at`，两者均缺时显式打 `FLOW_EVIDENCE_SNAPSHOT_ERROR` 而不推断），`Reader._record` 显式透传 `s.storage_format`；② `flow_strategy.py` 新增 `KNOWN_STRATEGY_VERSIONS`，`flow_spread_review.py`/`flow_contour_review.py`/`flow_o2_review.py` 支持 `--strategy-version` 隔离核验（已知旧版本无重叠记入 `other_versions`，重叠标 `prior_version_carry_in`，未知版本仍 `unverified_version` 阻断）。回归测试通过。**下一步**：`12/28` 首个有入场交易日盘后核对 `flow_heatmap_5m` 分片、`snapshot_audit.exact` 与 `scan_coverage`。 | `flow_evidence.py`、`flow_strategy.py`、`flow_spread_review.py`、`flow_contour_review.py`、`flow_o2_review.py`、`tests/test_flow_evidence.py` |
| **TD-007** | P0 · 进行中（计量与决策包工具已落地，待 `12/28–1/15` 实测刷新） · 待核实决策 | `2027-01-18` Pro vs Pro+ 决策包与 ADR-037 REST 计量 | `2026-12-28` 起被动采集、`2027-01-15` 前拍板 | **2026-12-25 PST 工具与基线已落地**：① `nightwatch_client.py` 与 `nightwatch_stream.py`（`stream_token`/`dealer_gex_live`）接入无密钥被动遥测 `logs/nightwatch_rest_telemetry.jsonl`（安全解析非整数 `X-Quota-Remaining`，单测不落盘）；② 新增只读 `rest_quota_report.py` 分离 `[实测]`/`[估算]`/`[缺测]`，已生成基线包 `review/td-007-pro-vs-pro-plus-decision-package-2026-12-25.md`（历史单引擎 `spx_monitor` 启动余量去重后 `12/23` 用 `7,220u`、`12/24` 半日用 `7,428u`，`429` 提及 `74` 次，距 `1/18` 余 `14` 交易日；商业条款与 ADR-037+ 全日分引擎 units 仍 `[缺测]`）。**下一步**：`12/28` 起累积实测后每周及 `1/15` 前重跑 `rest_quota_report.py` 交付最终拍板包（默认建议 Pro 季付）。 | `nightwatch_client.py`、`nightwatch_stream.py`、`rest_quota_report.py`、`tests/test_rest_quota_report.py`、`review/td-007-pro-vs-pro-plus-decision-package-2026-12-25.md` |
| **TD-015** | P0 · 已完成（代码已修，周评已核对，待授权后人工执行 `OPT-0026` `retire`） · 已确认工程缺陷 | 解除 `OPT-0026` 旧审批死锁与 `F1 EXPIRED_NO_QUOTE` 阻断 | 旧审批结案需授权（TD-001 已核对） | **2026-12-25 PST 代码已修复**：① `optimization_loop.py` `_has_unclosed_or_unverified_positions()` 仅对 `flow_book` 中满足 `ledger='F1_SHADOW' AND status='EXPIRED_NO_QUOTE' AND valid closed_at AND non-empty exit_reason` 的已结束副账放行（其余任何非 `CLOSED`/`NULL`/缺字段/非 `flow` 库一律 fail-closed 阻断）；实盘只读核验 `check_release_window` 通过（`72` 条均符合）；② 新增显式 `--control retire`（`APPROVED → RETIRED`），保留原 `approve` 审计与 `review.json`、不伪造部署、解除 `enqueue()` 阻塞；③ `junkman_web_ui.html` 补 `RETIRED`（已作废）归档展示。新增单测通过。**下一步**：`12/26` 周评后按核实指纹执行 `OPT-0026` `--control retire` 结案（本轮未修改实时 `loop.sqlite3`）。 | `optimization_loop.py`、`junkman_web_ui.html`、`tests/test_optimization.py` |
| **TD-019** | P1 · 待评审 · 历史遗留任务 | 核账 `strategy_trials.json` `G8`、评估器扩展与提前淘汰论证 | 依赖 TD-017 资金口径 | 第一步：核对四家族历史试验并补记 ADR-034/035/037（**严禁直接改 `complete: true`**）。同步规划 `optimization_eval.py` 扩展（现仅支持 `minute/sign/quantity`，且单笔跨日/部分平仓/>5s 报价/`$4k` 冲突会中止整轮）与低频策略更长固定窗口论证。红线：保持 `G0`、`G8` 与 `ADR-032/034` 终审；若设计提前淘汰，须预注册**唯一检查时点**、只杀不升、离线验证误杀率/功效并写 ADR。 | `strategy_trials.json`、`strategy_eval_gate.py:201,917`、`optimization_eval.py:18,73,106`、`optimization_loop.py:297` |
| **TD-003** | P1（切换前升 P0） · 受阻 · 已确认工程缺陷 | Pro+ 不限额 `null` 兼容与运行期未知余额防护 | 受 **TD-007** 决定是否升级门控 | 官方语义待联网核实。除原 4 处（`market_monitor.py:46`、`spx_pulse_desk.py:853`、`preflight_check.py:78`、`research_backfill.py:936`）外，须覆盖 `nightwatch_client.py:291` 响应头裸 `int()`、`flow_monitor.py:144` ICT 永锁 `QUOTA_GUARD`、补录多处 `int()`，以及运行期 REST 允许 `None` 的分支（`market_monitor.py:1477`、`flow_monitor.py:1519`、`gex_buyer_monitor.py:803`；注：Pulse `L3032` 仍保留整数锁）。验收：离线样例覆盖明确授权不限额、有限余额不足、缺字段/未知与权限不足四类，未知时禁止新仓。 | `market_monitor.py:46,1477`、`flow_monitor.py:144,1519`、`gex_buyer_monitor.py:803`、`nightwatch_client.py:291`、`spx_pulse_desk.py:853,3032`、`preflight_check.py:78`、`research_backfill.py:97,936` |
| **TD-006** | P1 · 待核查 · 历史遗留任务 | 退出后报价覆盖核查与 `--observe-exits` 接线评估 | 扩采强依赖 **TD-016** 与用户授权 | 第一步：先用 `strategy_lab.py --exit-coverage` 核对 GEX、Pulse 现有平仓后 1/5/15/30 分钟有效 Bid 覆盖（区分未订阅、丢失、收盘截断）。`--observe-exits` 已在 `spx_pulse_desk.py:4173` 实现但未配入 `manage_schedule.py` 与本机 `pulse-desk.plist`。验收：明确现有覆盖缺口，在 `TD-016` 稳态后再决定是否授权接入额外订阅或 5m REST 补采。 | `strategy_lab.py`、`spx_pulse_desk.py:4173,4293`、`gex_buyer_monitor.py:365`、`nightwatch_stream.py:645` |
| **TD-020** | P1 · 进行中（手工补录完成，待自动调度验收） · 已确认工程缺陷 | 改善 Alpaca 补录 `minute_limit` 吞吐与公平排队 | 12/28 盘后首轮调度 | ADR-042，已部署 `74bc16f`。12/26 按用户指定手动补齐 47/47 笔 Flow，43 次请求，滚动 60 秒峰值 5，无冲突。重算 15 分钟覆盖 56/103 → 103/103。12/28 13:55 PST 单次只读核验自动调度，新增恢复量排除周六手工补录。 | `optimization_data.py`、`optimization_loop.py`、本地 `review/td-020-flow-backfill-2026-12-26.md` |
| **TD-021** | P1 · 待评审 · 历史遗留任务 | 闭环四项历史代码审查与实测签收缺口 | `TD-022`（若用 CLI 送审） | 逐项核对原审查编号与当前 `9581e75` 部署：① 升级后复审 `139ea51`（`HANDOFF.md:63` 仍待复审）；② `daily-trade-review` R2 后 `2d1e4b0`；③ `market-data` `ef66646`（缺独立审查与盘中命中/延迟实测）；④ `spx-tail-observer` R3 `d35e241`（已有报告及修复记录，补齐 Stage A 验收或随 `TD-025` 冻结）。另核 `quote-health` / `tail-quality`。验收：逐项补签收或书面标冻结，无悬空待办。 | `HANDOFF.md:63`、`review/daily-trade-review/`、`review/market-data/`、`review/spx-tail-observer/` |
| **TD-012** | P2 · 待评审 · 历史遗留任务 | Junkman 蒸馏管道清点、缺失日与错误目标路径治理 | 无 | 12/13–24 有记录的 10 日均走 `offline_baseline`（未查服务环境变量，不推断密钥缺失根因），`12/22–23` 无本地原文；`daily_rsi_review.py:854` 拼出不存在的 `flow.py`/`gex_buyer.py`；`rsi_proposals.json` 存 3 组旧指纹与 `-v1` 并存项（审批阶段不一，**保留原记录合并索引**）及 2 项已含部分实现的 Pulse 提案。验收：清点离线模式原因、修目标路径、补显式降级提示；是否配模型属可选决策（离线包亦可人工精炼）。 | `junkman_distiller.py:1162`、`daily_rsi_review.py:854`、`knowledge_hub/distilled/`、`knowledge_hub/rsi_proposals.json` |
| **TD-022** | P2 · 待实施 · 已确认工程缺陷 | 最小扩展 `agent_review.py` 白名单支持 `tests/` 与扩展目录 | 无 | `agent_review.py:39,137-144` 仅允许根目录单层 `.py/.md/.html` 和项目技能路径，拒审 `tests/*.py`、`*.cjs` 与 `discord_relay_extension/`。验收：最小扩展正则白名单，补敏感路径拒绝与真实 `dry-run` 预览回归测试（保留隐私隔离）。 | `agent_review.py:39,137`、`review/review-hardening/` |
| **TD-023** | P2 · 待评审 · 历史遗留任务 | 已过观察门槛被动模块质量体检（Radar/Tail/Skew/Forecast/Ignition） | 无（0 API 离线） | 现状：Radar 5 日实测共同有效日 `0/5`；Tail 7 运行日/6 日有检查点、`CP_55` 仅 `1` 次 `STAGE_A_OBSERVED`；`skew_history` 9 日 `2,960` 条（过 5 日激活门未评）；Forecast V1 8 日、V2 7 日 `369` 帧未前向评分；Ignition 4 日（差 1 日满 5 日）。验收：逐项输出质量体检表并裁决“修复继续 / 离线保留 / 停采冻结”。 | `radar_review.py:110`、`state/spx_pulse_desk.sqlite3`、`state/research/spx_radar.sqlite3`、`state/research/spx_tail_observer.sqlite3` |
| **TD-024** | P2 · 待评审 · 历史遗留任务 | SPX 73 日因果回测预算拆分与卖方赔率诊断决策 | 联网补数需用户授权 | 区分三层预算：① `2026-10-01` 缺口补洞估计 `10u`；② 首笔试点 `40u`；③ 50 个有 1m 路径的候选日全量退出估算 `1,957u`（另 6 日缺 1m 线，未联网重估）。**切勿将 `50u` 误写为全量回测成本。** 验收：拍板跑试点评估 `TRAILING_PROFIT_LOCK_25_PERCENT` 锁利赔率倒挂，或正式归档 `spx_backtest.py`。 | `TRADING_SYSTEM_DESIGN.md:211`、`state/research/spx_exit_quote_plan_2026-12-13.json`、`spread_exit.py:194` |
| **TD-025** | P2 · 待评审 · 独立建议 | 系统减负与开关拆解（开发开销 / 补录 / Tail 通知 / 采集） | 须用户逐项拍板 | 四项**独立决策**：① `optimization_loop.py:640` 可拆分关闭 `--develop`、保留 `--free-data`（勿用整机 `PAUSE`；注：44 次运行仅 2 次开发启动）；② 关 Tail Discord 通知；③ 停 Tail 数据采集（会中断检查点，禁止执行尾盘彩票 ≠ 禁止观察）；④ 合并重复提案索引（保留旧记录）。另确认 `junkman_web.py` 是否有常驻需求与 `discord_relay` 端口冲突排查。 | `manage_schedule.py:61`、`optimization_loop.py:640`、`TRADING_SYSTEM_DESIGN.md` ADR-020/021、`logs/discord_relay.stderr.log` |

---

## 研究候选（P1 / P3，均属尚未验证的研究假设）

统一研究纪律：按版本、同资金（`$5,000` 本金含 `$1,000` 储备）、同风险比较配对日净收益，计入标准成本、压力滑点、错失盈利与回撤；缺证据明确标注；允许得出否定结论，无须晋级。

| 编号 | 优先级 · 状态 · 性质 | 要验证的问题 | 依赖关系 | 第一步与验收条件 | 证据来源 |
|---|---|---|---|---|---|
| **TD-005** | P1 · 进行中（价差及 Put 方向观察已接入） · 研究假设 | Flow MAIN 窄价差（`<=3.5%`）主实验、Put 市场方向与反向互斥增量 | 正式冻结依赖 **TD-017、TD-019**；监控依赖 **TD-002** | ADR-043。MAIN 记录窄价差标签，RSI 第九节分离 B 价差、K 证据覆盖与 M 市场方向。1.2 版 19 笔可负担基线中 B 留 13 笔，净差 +$1,085.80，压力净额 −$4.10，仅 1 个可替换日。窄价差 Put 中 4 笔开盘过早，另 2 笔 SPY 未上涨。1.3 仅 1 个交易日，1.4 暂无样本。原账警示（未重放全期资金路径）为 103 笔中宽于 `3.5%`（36 笔）原账 `-$4,166.76`；窄价差 67 笔合计 `+$545.76` 主要集中于**未记录版本旧样本**（`NULL`: 36 笔 `+$1,028.76`；`1.2`: 27 笔 `-$484.00`；`1.3`: 4 笔 `+$1.00`，有版本合计 `-$483.00`）。10 笔反向重叠 `-$1,899.12` 中 8 笔在 `09:45` 前、7 笔与窄价差交集（减亏不可相加）。**下一步**核对 1.4 凭证和双向覆盖，按 TD-019 核账，反向互斥假设另行评审。 | `flow_entry_quality.py`、`flow_spread_review.py`、`review/td-005-flow-entry-quality-2026-12-26.md` |
| **TD-004** | P1 · 待评审 · 研究假设 | GEX 同日同标的同向再入、时段、数量与评分联合拆解 | 费用对齐参考 **TD-017** | **存在强混杂**：62 笔中 `<10:30` 20 笔 `+$468.60`，`>=10:30` 42 笔 `-$3,213.88`（首笔 27 笔 `-$1,879.96`，同向再入 15 笔 `-$1,333.92`）；`qty>=4` 合计 `-$2,066.92`；去再入后 47 笔原账仍亏 `-$1,411.36`（统一费用 `-$1,615.10`）。注：Lab 时点差异——20:00 日报 `27/62, -38.686bp`，21:30 后 Lab `31/62, -47.762bp`（标的 `+2.403bp` vs 随机 `+50.165bp`，CI `[-76.313, -17.320]`）。第一步：先分离成本、时间、数量、评分和再入，控制混杂并单列错失盈利，再固定入场研究退出。 | `gex_buyer_paper.py`、`lab_events.py:60`、`knowledge_hub/rsi_reviews/strategy_lab/2026-12-24.md` |
| **TD-011** | P1 · 待评审 · 研究假设 | 异常流与 GEX 1/3 分钟衰减诊断 + 退出凸性连续 Bid 核查 | 全样本精度受益于 **TD-020** | 第一步：在 `lab_events.py` 评估补 1/3 分钟标的收益窗口的价值（按时段、Gamma 环境及尾盘×Gamma 分拆，标的与期权收益分开报）。同步核查 Pulse 9 日约 `2.03` 亿行 `pulse_option_quote` 逐合约连续性，未证实连续 Bid 路径前不将 MFE 当作成交（注：`c83003d` 后 12 笔 Pulse 缺版本字段，归属与退出优势待验证）。 | `lab_events.py`、`gex_buyer_strategy.py:151,536`、`state/research/index.sqlite3` |
| **TD-008** | P3 · 待评审 · 研究假设 | 主动买 Call 与主动卖 Put 双侧方向确认 | 等待同标的双侧与可见时间覆盖 | 已核实 `flow_trades_poll`（6,057 条）因请求侧默认筛选 `A/AA` 仅含 `at_ask`/`above_ask`（Bid 为 `0`）；`flow_ws_revision`（14.67M 条）含 Bid/Ask 但仅覆盖 SPX/流订阅，不能替代个股历史。覆盖到位前暂缓。 | `flow_monitor.py:394`、`flow_strategy.py`、`state/research/index.sqlite3` |
| **TD-009** | P3 · 待评审 · 研究假设 | 触墙后的拒绝、站稳、回踩和假突破区分 | 多日因果证据到位后 | `12/24 QQQ` 仅作单日回放例，避免单日过拟合；结合 `desk_overlays.py` 与 Contour 标出当时可见墙与确认时刻，验证无未来 K 线。 | `desk_overlays.py`、`TODO.md` 原稿 |
| **TD-010** | P3 · 待评审 · 研究假设 | 慢行情中选 ATM 能否改善 Flow 期权净收益 | 限 Flow；须有同到期同步合格 ATM 报价 | Pulse T3 已买 ATM，GEX Buyer 已限 `<=0.5%` OTM，本项仅限 Flow；固定信号、资金与退出，分开报告方向、合约与退出影响。 | `pulse_t3_paper.py:114`、`gex_buyer_strategy.py:1357` |
| **TD-026** | P3 · 待评审 · 研究假设 | Junkman 与历史 ICT 回测备选假设池 | P0/P1 主线稳定后再单选 1 项初筛 | 保留未复核来源供后续查阅（**未复核结果一律标待核实**）：① 尾盘 Put-Ask 对冲陷阱与 Put-Wall 意图流确认；② `12:00 ET` 破前高分水岭 + `15m` 平顶 + HTF CISD；③ 跨指巨量正 Gamma 否决；④ 等距伪墙安慰剂与 `<$75k` 小单簇；⑤ 历史 Artifact `ict_factor_backtest_72d.md` 中 `AM_1ST_1M_IFVG_INV × NEG_GEX` 与 `AMT_BOX_JUDAS` 护栏。 | `knowledge_hub/distilled/2026-12-11..12.json`、`knowledge_hub/bundles/`、历史 `ict_factor_backtest_72d.md` |

---

## 冻结与硬冻结项（不算活跃工作）

| 编号 | 状态 | 事项 | 解锁 / 复核条件 |
|---|---|---|---|
| **TD-013** | 冻结 | Flow Contour Stage 2 | 须先完成 **TD-002**（可恢复证据与版本隔离）、**TD-019**（正式评估器特征支持与试验登记）及单独审批冻结。Stage 1 仅被动观察。 |
| **TD-014** | 冻结 | Pulse T3 新策略开发 | 按 ADR-034 暂停新策略开发；**安全、版本、数据诊断与告警修补单列于 TD-017、TD-018、TD-011**。最终去留挂接 **TD-007**（`1/18` 决策）。 |
| **TD-027** | 硬冻结 | 实盘 / 券商模拟执行接入 | 至少 1 套引擎扣费+压测后正期望且通过正式门禁，并完成仓库硬前置（持久状态机、幂等对账、原子多腿价差单、`broker_order_id` 确认、断线恢复、真实预览测试、组合级熔断）及明确授权。 |
| **TD-028** | 冻结 | Flow ICT 额外计费采样（`--ict-shadow-rest`） | `FIC-R2-01/02` 代码缺陷已修，仍待核实夜航社分钟线真实计费权重、盘前截断、预算与明确授权（NVDA ISO 曾报 HTTP 400）。 |
| **TD-029** | 建议冻结 | Forecast V1 / V2 新功能扩建 | 等待 **TD-023** 前向质量裁决（已移除无效的排名 UI 误报）。 |

---

## 跨会话维护

- `HANDOFF.md` 放最近交接与验证证据，`TRADING_SYSTEM_DESIGN.md` 放长期架构决策与 ADR，本文件放跨会话共享待办；自动任务以优化中心 `OPT` 记录为准，这里只跟踪需人工跟进的事项。
- 固定编号 `TD-001`–`TD-030`，新增取下一未用号（`TD-031` 起），**已完成编号永不复用**。状态统一使用：`待评审` / `待实施` / `进行中` / `受阻` / `到期核查` / `冻结` / `硬冻结` / `已完成`。
- 开始实施前写明负责智能体与日期，完成后移至下方并附日期、结论与证据链接。严禁写入密钥、Webhook、私聊原文或敏感交易日志。`review/` 为本地忽略目录，关键结论与验收标准须在本页自包含。
- 多智能体可按同一基线只读评审，由一位汇总更新；只要求 review 时保持只读。

**可直接复制的评审指令**

> 只读复审 TODO.md，对照 HANDOFF.md、最近提交和可用的本地证据。标出已完成、过期、重复、遗漏和受阻项。按收益影响、风险、证据质量和工作量推荐接下来三件事，给出编号、理由、第一步与验收条件。列出与当前排序的分歧。不要修改文件或启动服务。

---

## 最近完成与已归档事实

- **2026-12-26 · TD-001（P2）已完成**。09:49 PST 在独立部署 `6cd2f64` 手动补跑本地周评。`state/optimization/loop.sqlite3` 和 `view.json` 确认 OPT-0025、0028 已被替代，0027 过期，0026 仍绑定旧审批（转 TD-015）。Pulse 策略未入队。11:16 单独补跑研发，OPT-0030 隔离回归通过，2,370 条事件回放结果无变化，仍待审批。0029 仍排队。未验证正常定时唤起或投递。
- **2026-12-25（归档确认）** · `tests/test_research_archive_compaction.py:1255` 已于 `a03632f` 固定写入时间并修复。
- **2026-12-25（归档确认）** · `flow-ict-exit` R2 两项代码缺陷（`FIC-R2-01/02`）已修复，仅剩计费门禁转 **TD-028**。
- **2026-12-25（误报移除）** · `spx_forecast_ui.html:933-943` 已使用 `trigRank`，移除原排名 UI 误报。
- **2026-12-25（排序退场）** · Flow `09:45` 独立时间过滤（`flow-entry-abcd-v1` D 臂）退出近期研发排序，保留历史对照（**注**：未显著不等于已证明绝对无效）。
- **未标完成提示**：`OPT-0026`（代码虽已于 `1ad13cf`/`93417d6` 合入，但在优化库仍为 `APPROVED` 且存在阻断）留在 **TD-015**；4 项未闭环代码审查留在 **TD-021**。
