# 项目待办

最近终审合并于 **2026-12-25 ET**，代码基线 `9581e75`。本清单由 [原 TODO 独立审计](TODO_AUDIT.md) 与 Codex 交叉复审（本地忽略 `review/todo-audit-codex-response-2026-12-25.md`）合并而成，终审差异与裁决见本地 `review/todo-audit-final-2026-12-25.md`。

> **授权与证据边界**：列入本清单**不代表**已获开发、部署、删除归档、修改风控、付费订阅或策略晋级授权。截至 `2026-12-24` 收盘，四本独立影子账本累计 `233` 笔已平仓交易净额 `-$9,979.28`（统一费用 `-$10,285.50`、Lab 压力 `-$15,325.50`，`0/4` 通过正式门禁）。所有历史盈亏均属**历史模拟结果**，**已验证改善当前为 0**。

---

2026-12-26 PST · Codex 接手 TD-015、TD-019、TD-030、TD-004、TD-006、TD-023。限旧审批结案、本地研究与验收，不变更策略、部署或采集开关。

2026-12-28 PST · Codex 提前执行盘后验收。模拟 6 笔全平，净额 −$1,099.10，未验证策略改善。[验收报告](review/td-first-day-acceptance-2026-12-28.md) 记录两项 P0 阻塞，原 14:30 单次任务已暂停。

2026-12-28 PST · Codex 接手 TD-016 队列修复与离线复验。保留原始缺口，不清库、不扩采。

## 首页速览 · 2026-12-28 PST 更新

### 当前 Top 5

| 优先顺序 | 编号 | 下一步 |
|---:|---|---|
| 1 | TD-016 | 队列修复离线通过，待下一完整交易日核对慢写、峰值内存、队列丢失及持仓期保护。勿扩采或清理。 |
| 2 | TD-017、TD-018 | Flow 监控漏传浮动盈亏，须核验同轮开仓、过期报价与入账复检。告警仍待触发。 |
| 3 | TD-002、TD-005、TD-030 | Flow 凭证 4/4，扫描全日 59/78、允许时段 59/59。继续积累双向样本，GEX 1.2 等首笔核账。 |
| 4 | TD-007 | 12/28 遥测余量差 8,072 点。12/31 17:30 PST 单次补录保留至少 3,000 点，核对新增回执与 `flow_files` 索引并单列费用。1/15 前重跑订阅决策包。 |
| 5 | TD-019 | 追溯缺失冻结参数与失败试验，在独立前向前验证决策特征和正式评估器。保持 G8 阻断。 |

TD-015 已结案。TD-004/006/019/023/030 核验明细见本地 `review/td-research-audit-2026-12-26.md`。当前 32 个编号，下一未用号 TD-033。

### 近期到期事项

- **TD-026** 受 TD-016、017 阻塞。主线复验通过后再独立修复扫位 CISD 回标，测试通过再做 Fractal Phase-0A/B 离线诊断。在线接入未授权。
- **TD-018、TD-030** 首次有挂起／恢复或 GEX 1.2 合格平仓样本时分别核对投递和分组。
- **2027-01-15 ET 前（`1/18` 切分前最后交易日）** · **TD-007**：交付 Pro vs Pro+ 决策资料包。

### 关键阻断链

- **TD-016**（归档容量与队列吞吐验证）→ 阻断安全扩开 **TD-006**（`--observe-exits` 额外订阅采集）。
- **TD-002** 已核对 Flow 1.4 精确绑定，允许按已验凭证做 Stage 1 诊断。全日覆盖仍不完整，**TD-013**（Stage 2）继续冻结。
- **TD-019**（`G8` 试验登记与评估器扩展）→ 阻断 **TD-005** 正式冻结与**一切策略晋级**。
- **TD-007**（`1/18` 订阅决策）→ 决定 **TD-003**（Pro+ `null` 兼容）是否升 P0 及 **TD-014**（Pulse 最终去留）。
- **至少 1 套引擎扣费+压测后正期望且过正式门禁** → 硬阻断 **TD-027**（实盘/券商执行接入）。

---

## 需要用户拍板的事项（未授权前全部保持现状）

1. **TD-016 · 历史归档清理**：容量修复已落地，旧库与旧分片清理仍须等价校验与单独授权。
2. **TD-007 / TD-003 · `2027-01-18` 订阅付款**：基于 `1/15` 前证据包，拍板继续 Pro 季付还是升 Pro+（建议默认留 Pro，除非基础刚需优化后仍超限或专属策略证明扣压成本正期望与增量收益）。
3. **TD-025 · 四项独立运维减负开关**（逐项独立决策）：① 关闭 `optimization.plist` 的 `--develop`（保留 `--free-data`，切勿用整机 `PAUSE`）；② 关闭 Tail Discord 通知；③ 停止 Tail 数据采集；④ 重复 RSI 提案合并归档。
4. **TD-019 · 统计协议与提前淘汰**：是否立项单时点（如第 20 日）只杀不升的 Stage-1 无效终止 ADR，以及低频策略延长固定观察窗口（保持 `G0` 与 `G8` 红线不放宽）。
5. **TD-006 / TD-024 · 采集与有限 API 消耗**：是否将 `--observe-exits` 接入 Pulse 定时任务；SPX 73 日回测是花 `10u` 补洞 + `40u` 单笔试点、继续评估 `1,957u` 全量，还是归档冻结。
6. **TD-027 / TD-028 · 硬冻结确认**：维持券商执行路径硬冻结与 Flow ICT 额外计费 `--ict-shadow-rest` 冻结。

---

## TD-032 · 跨日期权大单复刻与独立观察 · 进行中

2027-01-01 PST · Codex 已完成 ADR-061 及 Flow 通知接线，待 Antigravity 独立验收。[本机完整报告](review/td032-pulse-ws/antigravity-acceptance.md)。以 `dae6abd` 为起点，在 Python 3.14 与 PyArrow 环境运行 `python -B -m unittest tests.test_td032_ws tests.test_tape_flow_discord`（25 + 8 项）及 `python -B -m unittest discover -s tests -t .`（1,013 项通过）。仅用临时账本和模拟投递。

- 逐项给出通过或阻断及复现证据。核对 ① 研究独占项不触及主订阅确认、归档、回调与健康状态 ② 退订待确认仍计容量、重连基线先发、背压可恢复且持仓标复核 ③ 无变化续持须有持续健康证据，槽位不读未来，六套状态分离 ④ 正常日 15:50:15 起判定并包含 16:00:00，半日到期未决，双定价每边每张 $0.65 ⑤ 源龄闭区间 [-1,15] 秒，单调时钟零容忍，同批逐行、严格盘口与重启去重。
- 另验 Flow 专用通道，仅推现行 B-L2 模拟入场和 20% 组退出。缺专用配置、超时、限流、重复、过期、10% 或 WS 样本不得误投。WS 默认关，本机仅通知开关开启。线上负载、首条真实送达和净期望尚未验证，不作为本轮离线通过条件或晋级依据。

2026-12-31 PST · 已用 B-L2 跨日模拟接替旧 Flow 日内策略，历史保留。见 [Antigravity 评审稿](review/td032-flow-switch/design-review.md)、ADR-060。休市调度和 177 项测试通过。1/4 ET 核实替换任务独立扫描、真实报价覆盖、1,000 点预留边界和其他引擎用量。1/13 核验四账和漏轮。旧 TD-017 未修复，策略晋级仍冻结。

2026-12-31 已完成[首轮](review/td032-2026-12-31/report.md)及[第二轮](review/td032-carry-01/report.md)跨日复刻和同单双定价。首轮 52 笔原入场补行情后能模拟 17 笔跨日退出，均存在超过 120 秒的盘中缺口。224 组均未晋级。保持参数冻结，下一步补足 12/28–31 及后续交易日连续双边报价和盘口量，复核 QQQ 677P、GOOGL 297.5P 与前向样本。见 ADR-057、058。

---

## TD-031 · 独立正股研究 · 进行中

2027-01-02 PST · [盘前 EP 扩池与新闻归属](review/td-031-equity-swing/ep-dynamic-2027-01-02.md)已实现，见 ADR-062。1/4 名单合并后 2,334 只，含原池 220 只。正股 179 项及全仓 1,024 项通过。下一步核验 1/4 08:55 ET 实际可比覆盖、候选、新闻标签、限额及送达，盘后检查下一交易日名单。

2026-12-30 · [盘中切换 OpenD](review/td-031-equity-swing/moomoo-cutover-2026-12-30.md)与 ADR-056。已安装并核验窗口外正常退出，168 项正股测试通过。下一步核对 16:35 ET 首份名单和 12/31 09:51 ET 首卡实收。保留 12/30 影子账本缺口，单独处理连续性。

2026-12-30 · [动态观察池验证](review/td-031-equity-swing/moomoo-dynamic-2026-12-30.md)与 ADR-055。OpenD 盘中分页 2,492 只，合并三期前 6% 得 296 只。原池 220 只对照，OpenD 有效快照 212，IEX 最新完成柱 187。165 项正股测试通过。Web 缺本地授权，使用 OpenD。

2026-12-30 · [观察卡修复](review/td-031-equity-swing/qullamaggie-watch-2026-12-30.md)与 ADR-054。原 110 只账本精确匹配，220 只观察池独立。14:20 ET 只读扫描 182 只价格可比，8 只创 42 日新高。152 项正股测试通过，未重启或发送。下次启动核验盘前、09:50 ET 观察卡与账本缺日告警。保留 12/30 监控缺口，另审空仓日结连续性和每日证明。

2026-12-29 · 盘前启动、降级、失败和休市卡已接入系统监控频道。140 项正股测试及 2 项共享通知测试通过。下次 06:25 PT 启动时核对实际送达，开盘后核对证明状态。见本机 `review/td-031-equity-swing/ops-notifications-2026-12-29.md`。

2026-12-29 · Alpaca 监控已恢复，见主仓 `review/td-031-equity-swing/alpaca-recovery-2026-12-29.md`。旧空仓账本迁移后连续到今日，两个任务使用 main 与同一原状态目录。130 项正股测试通过。待验今日盘后任务、逐票股本与正常开盘证据。不得把未核实样本计为正常无信号日。

2026-12-29 · TD-031 已并入 `main`，后续在主线维护。Moomoo 只读接入第 1–2 步完成，见 ADR-052 和主仓 `review/td-031-equity-swing/moomoo-phase1-2-2026-12-29.md`。五票历史常规五分钟柱 7,800/7,800，11:20 ET 同源复查 110/110 量价一致。正股测试 126 项通过。未切换监控。后续另审多日量能、拆股、断线和突破判断，现有额度无法覆盖全池。

隔离分支基线 `f9a5a69`。交叉评审代码修复与离线验证完成，见 ADR-050/051。110 项正股、124 项旧引擎与优化器回归通过。已验证原版合成账本迁移、独立空头持久化和双路径重放。待 TD-016/017 证据和后续独立评审，再核实真实股本、数据权限、账户预算及旧账本副本。不得把本次代码发布当作部署、正式历史评估或晋级许可。

## 运行、数据与工程治理（P0 / P1 / P2）

| 编号 | 优先级 · 状态 · 性质 | 事项 | 依赖关系 | 第一步与验收条件 | 证据来源 |
|---|---|---|---|---|---|
| **TD-016** | P0 · 到期核查（12/28 已修，待完整日复验） · 已确认工程缺陷 | 归档存储容量预警、非持仓合流、磁盘熔断与安全清理 | 清理旧库需单独授权 | **已落地 ADR-038/039/040**（提交 `77de11a`）：全量 `658/658` 通过，三向同负载基准降量 `87.81%`/`87.72%`。**2026-12-25 PST 读取端先行对齐完成**：已备份 `loop.sqlite3`/`view.json`（`work/optimization-backups/9581e75-before-77de11a-20261225/`），将 `work/optimization-release` 从 `9581e75` 切至 `77de11a`（`clean=True`、DB SHA-256 与 `WAL=0B` 不变）；Python 3.14 定向 `108/108`、旧库只读冒烟与 8 个入口 `--help` 全部通过。实盘前基线：`disk_free_gib=271.6`、`research_totals_gib=75.783`。**12/28** 分片校验 109,985/109,985，明表 QUEUE_DROP 3,389 段、404,896 条次（双流未去重），压缩缺口 0。SPX 持仓期间 88 条指数 tick 及双腿报价缺失。**ADR-046** 合流结束改为一次性刷盘，修正关闭竞态，Pulse 普通队列上限 163,840。相同 6,000 条由 442 减至 6 个分片，三组停写压测均零丢弃。[本地修复报告](review/td016-queue-fix-2026-12-28.md)。待新进程完整日无 QUEUE_DROP / WRITE_FAILED，持仓期双流与指数无缺口后复核。历史 `35.77 GiB`（`12/22..24`）仍待流式等价核对与用户单独授权。 | `research_archive.py`、`nightwatch_stream.py`、`spx_pulse_desk.py`、`compact_research_archive.py`、`tests/test_td016_remediation.py`、`TRADING_SYSTEM_DESIGN.md` ADR-040 |
| **TD-017** | P0 · 进行中（12/28 Flow 浮亏未接入） · 已确认工程缺陷 | 四引擎资金、费用、数量、日损与版本治理 | 无（旧账只读保留不倒填） | **2026-12-25 PST 已完成**：① Flow 升 `flow-gex-ict-1.4`，预算压回 `$5,000`（`$1,000` 储备 / `$4,000` 可用），同步 `strategy_eval_gate.py:57` 为 `5000.0`，`check_main_capacity` 支持浮亏扣减与熔断；② GEX 升 `gex-buyer-1.2`，费率统一 `$0.65/边`、单笔上限 `MAX_CONTRACTS_PER_TRADE=3`、`day_pnl` 改按 `closed_day_et(closed_at)`（损坏 fail-closed）并补 `$4,000` 上限；③ Pulse T3 升 `pulse-t3-1.1`，幂等新增 `strategy_version` 列（旧行留 `NULL`）、补 `day_pnl`/`-$500` 日损/`MAX_DAILY_TRADES=3`/`COOLDOWN_MINUTES=15`/`$4,000` 上限；④ ADR-041 文档化组合级总风险/总日损熔断设计（TD-027 实盘前硬前置）。新增 `tests/test_td017_governance.py` 及相关定向 `90/90` 通过。**12/28 重开**：`flow_monitor.py:585,719,724` 均省略浮动盈亏。内存复现末笔默认放行，假设浮亏 $190 时应拦截占用，$235 时应停开。未证明当日误开。下一步验证实时估值、缺失停开及入账一致性。 | `flow_paper.py`、`flow_strategy.py`、`strategy_eval_gate.py`、`gex_buyer_strategy.py`、`gex_buyer_paper.py`、`pulse_t3_paper.py`、`spx_pulse_desk.py`、`tests/test_td017_governance.py`、`TRADING_SYSTEM_DESIGN.md` ADR-041 |
| **TD-018** | P0 · 到期核查（12/28 Flow 731 次盯市无挂起，投递与恢复仍待触发） · 已确认工程缺陷 | 宽价差止损挂起告警、Pulse 紧急投递修复与频道路由 | 无 | **2026-12-25 PST 已修复**：`quote_health.py` 新增 `WideSpreadHoldTracker`（连续 2 次触发、仅在投递成功后节流、解除发恢复通知，明确说明时间退出与现货止损仍有效）并接入 Flow/GEX/Pulse 三买方监控；`spx_pulse_desk.py` 将 `_last_t3_urgent_at` 移至 `deliver_event` 成功后并移除静默 `except Exception: pass`；`discord_notifier.py` `deliver()` 补 `BEGIN IMMEDIATE` 与 `strict_channel=True`（默认回退打 `stderr` 告警，`tail` 仍禁回退）。回归测试 `tests/test_td018_alerts.py` 及全量单测通过。 | `quote_health.py`、`flow_monitor.py`、`gex_buyer_monitor.py`、`gex_buyer_paper.py`、`pulse_t3_paper.py`、`spx_pulse_desk.py`、`discord_notifier.py`、`tests/test_td018_alerts.py` |
| **TD-002** | P0 · 进行中（12/28 精确绑定通过，全日覆盖 INCOMPLETE） · 已确认工程缺陷 | Flow 快照引用修复、ADR-037 版本隔离与决策凭证验收 | 按扫描时段与全日分别核对 | **2026-12-25 PST 代码已修复**：① `flow_evidence.py` 新增 `_payload_bucket_at`（支持 `data.bucket_at` 回退 `data.generated_at`，两者均缺时显式打 `FLOW_EVIDENCE_SNAPSHOT_ERROR` 而不推断），`Reader._record` 显式透传 `s.storage_format`；② `flow_strategy.py` 新增 `KNOWN_STRATEGY_VERSIONS`，`flow_spread_review.py`/`flow_contour_review.py`/`flow_o2_review.py` 支持 `--strategy-version` 隔离核验（已知旧版本无重叠记入 `other_versions`，重叠标 `prior_version_carry_in`，未知版本仍 `unverified_version` 阻断）。回归测试通过。**12/28** 86 个分片，MAIN 4/4、F1 3/3 精确绑定，全日 59/78，09:35–14:30 ET 入场时段 59/59。继续按两种口径报告，禁止据此认证全日无交易。 | `flow_evidence.py`、`flow_strategy.py`、`flow_spread_review.py`、`flow_contour_review.py`、`flow_o2_review.py`、`tests/test_flow_evidence.py` |
| **TD-007** | P0 · 进行中（计量与决策包工具已落地，待 `12/28–1/15` 实测刷新） · 待核实决策 | `2027-01-18` Pro vs Pro+ 决策包与 ADR-037 REST 计量 | `2026-12-28` 起被动采集、`2027-01-15` 前拍板 | **2026-12-25 PST 工具与基线已落地**：① `nightwatch_client.py` 与 `nightwatch_stream.py`（`stream_token`/`dealer_gex_live`）接入无密钥被动遥测 `logs/nightwatch_rest_telemetry.jsonl`（安全解析非整数 `X-Quota-Remaining`，单测不落盘）；② 新增只读 `rest_quota_report.py` 分离 `[实测]`/`[估算]`/`[缺测]`，已生成基线包 `review/td-007-pro-vs-pro-plus-decision-package-2026-12-25.md`（以 `spx_monitor` 相邻开盘余量差归属前一交易日，`12/22` 用 `7,220u`、`12/23` 用 `7,428u`，`12/24` 开盘至 `12/26` 晚领取前用 `3,751u`，`429` 提及 `74` 次，距 `1/18` 余 `14` 交易日；商业条款与 ADR-037+ 全日分引擎 units 仍 `[缺测]`）。**下一步**：分列 `12/26` 一次性逐笔归档 `research_flat_files` 的 28,000 点（见本地 `review/td-007-2026-12-nightwatch.md`），`12/28` 3,268 次请求、峰值 27 RPM、无 429，余量差 8,072 点，分接口费用仍缺测。每周及 `1/15` 前重跑 `rest_quota_report.py` 交付最终拍板包（默认建议 Pro 季付）。 | `nightwatch_client.py`、`nightwatch_stream.py`、`rest_quota_report.py`、`tests/test_rest_quota_report.py`、`review/td-007-pro-vs-pro-plus-decision-package-2026-12-25.md` |
| **TD-019** | P1 · 进行中 | 历史试验与评估器核账 | 旧参数与冻结证据缺失 | 12/26 补核 ADR-034/035/037/041。Flow/GEX/SPX/Pulse 登记 18/11/2/4，四家族可验证冻结参数集均为 0。233 笔中 50 笔带版本且通过单笔核验。保持 complete=false。下一步追溯原始冻结与失败记录，验证 Flow 决策绑定和评估器特征白名单。延长低频窗口及提前淘汰须另审。 | `trial_audit.py`、`strategy_trials.json`、ADR-044 |
| **TD-003** | P1（切换前升 P0） · 受阻 · 已确认工程缺陷 | Pro+ 不限额 `null` 兼容与运行期未知余额防护 | 受 **TD-007** 决定是否升级门控 | 官方语义待联网核实。除原 4 处（`market_monitor.py:46`、`spx_pulse_desk.py:853`、`preflight_check.py:78`、`research_backfill.py:936`）外，须覆盖 `nightwatch_client.py:291` 响应头裸 `int()`、`flow_monitor.py:144` ICT 永锁 `QUOTA_GUARD`、补录多处 `int()`，以及运行期 REST 允许 `None` 的分支（`market_monitor.py:1477`、`flow_monitor.py:1519`、`gex_buyer_monitor.py:803`；注：Pulse `L3032` 仍保留整数锁）。验收：离线样例覆盖明确授权不限额、有限余额不足、缺字段/未知与权限不足四类，未知时禁止新仓。 | `market_monitor.py:46,1477`、`flow_monitor.py:144,1519`、`gex_buyer_monitor.py:803`、`nightwatch_client.py:291`、`spx_pulse_desk.py:853,3032`、`preflight_check.py:78`、`research_backfill.py:97,936` |
| **TD-006** | P1 · 受阻（覆盖核查完成） | 平仓后 WS Bid | TD-016 与扩采授权 | 12/26 核对 +1/5/15/30 分钟，每个时点 GEX 0/62、Pulse 0/57 合格，收盘截断 0。+15 分钟分别缺心跳 35/45、缺 Bid 27/1、流异常 0/2、归档缺口 0/9。另查最后控制事件有退订确认 14/1，与缺失项重叠。待容量验收后再决定是否接入 `--observe-exits`。 | `strategy_lab.py --exit-coverage`、`ws_control_event` |
| **TD-021** | P1 · 待评审 · 历史遗留任务 | 闭环四项历史代码审查与实测签收缺口 | `TD-022`（若用 CLI 送审） | 逐项核对原审查编号与当前 `9581e75` 部署：① 升级后复审 `139ea51`（`HANDOFF.md:63` 仍待复审）；② `daily-trade-review` R2 后 `2d1e4b0`；③ `market-data` `ef66646`（缺独立审查与盘中命中/延迟实测）；④ `spx-tail-observer` R3 `d35e241`（已有报告及修复记录，补齐 Stage A 验收或随 `TD-025` 冻结）。另核 `quote-health` / `tail-quality`。验收：逐项补签收或书面标冻结，无悬空待办。 | `HANDOFF.md:63`、`review/daily-trade-review/`、`review/market-data/`、`review/spx-tail-observer/` |
| **TD-012** | P2 · 待评审 · 历史遗留任务 | Junkman 蒸馏管道清点、缺失日与错误目标路径治理 | 无 | 12/13–24 有记录的 10 日均走 `offline_baseline`（未查服务环境变量，不推断密钥缺失根因），`12/22–23` 无本地原文；`daily_rsi_review.py:854` 拼出不存在的 `flow.py`/`gex_buyer.py`；`rsi_proposals.json` 存 3 组旧指纹与 `-v1` 并存项（审批阶段不一，**保留原记录合并索引**）及 2 项已含部分实现的 Pulse 提案。验收：清点离线模式原因、修目标路径、补显式降级提示；是否配模型属可选决策（离线包亦可人工精炼）。 | `junkman_distiller.py:1162`、`daily_rsi_review.py:854`、`knowledge_hub/distilled/`、`knowledge_hub/rsi_proposals.json` |
| **TD-022** | P2 · 待实施 · 已确认工程缺陷 | 最小扩展 `agent_review.py` 白名单支持 `tests/` 与扩展目录 | 无 | `agent_review.py:39,137-144` 仅允许根目录单层 `.py/.md/.html` 和项目技能路径，拒审 `tests/*.py`、`*.cjs` 与 `discord_relay_extension/`。验收：最小扩展正则白名单，补敏感路径拒绝与真实 `dry-run` 预览回归测试（保留隐私隔离）。 | `agent_review.py:39,137`、`review/review-hardening/` |
| **TD-023** | P2 · 进行中 | 被动模块质量 | Ignition 差 1 日 | 12/26 Radar 共同有效 0/5，优先修输入；Tail CP_55 仅 1/6 完整，保留观察；Skew 1,005 分钟有同分钟历史 ≥5 日，保留基线。Forecast V1 8 日首选 MAE 28.56 vs 平价 27.69，V2 7 日 369 帧、15/30/60 分钟均落后平价，建议暂停扩建并核对收盘标签。Ignition 4 日 179 条事件，第 5 日复查。未停采。 | `radar_review.py`、`spx_forecast*.py`、`ignition_study.py`、本地 SQLite |
| **TD-024** | P2 · 待评审 · 历史遗留任务 | SPX 73 日因果回测预算拆分与卖方赔率诊断决策 | 联网补数需用户授权 | 区分三层预算：① `2026-10-01` 缺口补洞估计 `10u`；② 首笔试点 `40u`；③ 50 个有 1m 路径的候选日全量退出估算 `1,957u`（另 6 日缺 1m 线，未联网重估）。**切勿将 `50u` 误写为全量回测成本。** 验收：拍板跑试点评估 `TRAILING_PROFIT_LOCK_25_PERCENT` 锁利赔率倒挂，或正式归档 `spx_backtest.py`。 | `TRADING_SYSTEM_DESIGN.md:211`、`state/research/spx_exit_quote_plan_2026-12-13.json`、`spread_exit.py:194` |
| **TD-025** | P2 · 待评审 · 独立建议 | 系统减负与开关拆解（开发开销 / 补录 / Tail 通知 / 采集） | 须用户逐项拍板 | 四项**独立决策**：① `optimization_loop.py:640` 可拆分关闭 `--develop`、保留 `--free-data`（勿用整机 `PAUSE`；注：44 次运行仅 2 次开发启动）；② 关 Tail Discord 通知；③ 停 Tail 数据采集（会中断检查点，禁止执行尾盘彩票 ≠ 禁止观察）；④ 合并重复提案索引（保留旧记录）。另确认 `junkman_web.py` 是否有常驻需求与 `discord_relay` 端口冲突排查。 | `manage_schedule.py:61`、`optimization_loop.py:640`、`TRADING_SYSTEM_DESIGN.md` ADR-020/021、`logs/discord_relay.stderr.log` |

---

## 研究候选（P1 / P3，均属尚未验证的研究假设）

统一研究纪律：按版本、同资金（`$5,000` 本金含 `$1,000` 储备）、同风险比较配对日净收益，计入标准成本、压力滑点、错失盈利与回撤；缺证据明确标注；允许得出否定结论，无须晋级。

| 编号 | 优先级 · 状态 · 性质 | 要验证的问题 | 依赖关系 | 第一步与验收条件 | 证据来源 |
|---|---|---|---|---|---|
| **TD-005** | P1 · 进行中（价差及 Put 方向观察已接入） · 研究假设 | Flow MAIN 窄价差（`<=3.5%`）主实验、Put 市场方向与反向互斥增量 | 正式冻结依赖 **TD-017、TD-019**；监控依赖 **TD-002** | ADR-043。MAIN 记录窄价差标签，RSI 第九节分离 B 价差、K 证据覆盖与 M 市场方向。1.2 版 19 笔可负担基线中 B 留 13 笔，净差 +$1,085.80，压力净额 −$4.10，仅 1 个可替换日。窄价差 Put 中 4 笔开盘过早，另 2 笔 SPY 未上涨。1.3 仅 1 个交易日。12/28 首日 1.4 的 A/B/K/M 各 4/3/2/0 笔，净额 −$768.10/−$496.80/−$231.60/$0，缺双向样本。原账警示（未重放全期资金路径）为 103 笔中宽于 `3.5%`（36 笔）原账 `-$4,166.76`；窄价差 67 笔合计 `+$545.76` 主要集中于**未记录版本旧样本**（`NULL`: 36 笔 `+$1,028.76`；`1.2`: 27 笔 `-$484.00`；`1.3`: 4 笔 `+$1.00`，有版本合计 `-$483.00`）。10 笔反向重叠 `-$1,899.12` 中 8 笔在 `09:45` 前、7 笔与窄价差交集（减亏不可相加）。**下一步**继续积累 1.4 双向覆盖，按 TD-019 核账，反向互斥假设另行评审。 | `flow_entry_quality.py`、`flow_spread_review.py`、`review/td-005-flow-entry-quality-2026-12-26.md` |
| **TD-004** | P1 · 进行中（历史拆解已完成） | GEX 时段、再入、数量和评分 | 待 1.2 样本 | 12/26 原账 62 笔统一费用 −$3,008.80，排除 15 笔再入仍 −$1,615.10。再入全在 10:30 ET 后，晚段首笔也亏 $2,016.60。早段标准 +$401.50、压力 −$148.50。四项匹配均不足 10 个可替代日。下一步按 1.2 单列积累，固定入场后再研究退出。 | `gex_entry_review.py`、ADR-044 |
| **TD-011** | P1 · 待评审 · 研究假设 | 异常流与 GEX 1/3 分钟衰减诊断 + 退出凸性连续 Bid 核查 | 全样本精度受益于 **TD-020** | 第一步：在 `lab_events.py` 评估补 1/3 分钟标的收益窗口的价值（按时段、Gamma 环境及尾盘×Gamma 分拆，标的与期权收益分开报）。同步核查 Pulse 9 日约 `2.03` 亿行 `pulse_option_quote` 逐合约连续性，未证实连续 Bid 路径前不将 MFE 当作成交（注：`c83003d` 后 12 笔 Pulse 缺版本字段，归属与退出优势待验证）。 | `lab_events.py`、`gex_buyer_strategy.py:151,536`、`state/research/index.sqlite3` |
| **TD-008** | P3 · 待评审 · 研究假设 | 主动买 Call 与主动卖 Put 双侧方向确认 | 等待同标的双侧与可见时间覆盖 | 已核实 `flow_trades_poll`（6,057 条）因请求侧默认筛选 `A/AA` 仅含 `at_ask`/`above_ask`（Bid 为 `0`）；`flow_ws_revision`（14.67M 条）含 Bid/Ask 但仅覆盖 SPX/流订阅，不能替代个股历史。覆盖到位前暂缓。 | `flow_monitor.py:394`、`flow_strategy.py`、`state/research/index.sqlite3` |
| **TD-009** | P3 · 待评审 · 研究假设 | 触墙后的拒绝、站稳、回踩和假突破区分 | 多日因果证据到位后 | `12/24 QQQ` 仅作单日回放例，避免单日过拟合；结合 `desk_overlays.py` 与 Contour 标出当时可见墙与确认时刻，验证无未来 K 线。 | `desk_overlays.py`、`TODO.md` 原稿 |
| **TD-010** | P3 · 待评审 · 研究假设 | 慢行情中选 ATM 能否改善 Flow 期权净收益 | 限 Flow；须有同到期同步合格 ATM 报价 | Pulse T3 已买 ATM，GEX Buyer 已限 `<=0.5%` OTM，本项仅限 Flow；固定信号、资金与退出，分开报告方向、合约与退出影响。 | `pulse_t3_paper.py:114`、`gex_buyer_strategy.py:1357` |
| **TD-026** | P3 · 受阻（Fractal 等 TD-016、017 复验） · 研究假设 | Junkman 与历史 ICT 回测备选假设池 | P0/P1 主线稳定后再单选 1 项初筛 | 保留未复核来源供后续查阅（**未复核结果一律标待核实**）：① 尾盘 Put-Ask 对冲陷阱与 Put-Wall 意图流确认；② `12:00 ET` 破前高分水岭 + `15m` 平顶 + HTF CISD；③ 跨指巨量正 Gamma 否决；④ 等距伪墙安慰剂与 `<$75k` 小单簇；⑤ 历史 Artifact `ict_factor_backtest_72d.md` 中 `AM_1ST_1M_IFVG_INV × NEG_GEX` 与 `AMT_BOX_JUDAS` 护栏；⑥ SPX 1m 价格 10m OLS 斜率与 SPX 原生期权主动净流 10m 斜率的过去 20 日同 15m 桶严格因果百分位差（>=30pp + 中轴/极值吸收）+ VWAP 方向半空间 + 1–3 根收盘 K 线结构/VWAP 缓冲确认 + 最小标的波动空间门槛（不采用 SPY CLV 代理与现货 2R 假设，仅以本地零成本归档的 SPX 1m K 线、原生期权流与真实 Bid/Ask 扣 $0.65/边 费用及压力滑点离线验证，须过 strategy_eval_gate.py）；⑦ **ICT-AIO v23.11 五单因子零联网离线初筛（已完成首轮只读诊断，239/239 笔 1m 覆盖、159/239 笔 GEX 覆盖，详见本地 [review/ict-v23-offline-eval-2026-12-28.md](review/ict-v23-offline-eval-2026-12-28.md) 与 `ADR-047`，全部 `DIAGNOSTIC_ONLY <= 15/90d` 未改线上规则）**：`F2_RANGE_CLIFF_WALL` 在 `gex_buyer`（`UNKNOWN` +`$1,612.00`/压测+`$2,012.00`）与 `flow`（`UNKNOWN`/`1.2`/`1.4` 均正差）表现一致但在 `pulse_t3` 为负（`-$342.20`）；`F1_ANCHOR_ORH_SHIELD` 在 `pulse_t3`/`gex_buyer`/`flow 1.2–1.4` 正差而在 `spx_vertical` `UNKNOWN` 为负（`-$182.20`）；`F3`/`F4` 在 `flow` 过筛比例过高；`F5` 0 次触发。待 `TD-016`/`017`/`019` 闭环后，仅按独立引擎与版本单独复验。 | `knowledge_hub/distilled/2026-12-11..12.json`、`knowledge_hub/bundles/`、历史 `ict_factor_backtest_72d.md`、`spx_cvd_v2.pine` 方法论拆解（外部脚本，未入库）、`ict_v23_eval.py`、`review/ict-v23-offline-eval-2026-12-28.md` |

---

## 冻结与硬冻结项（不算活跃工作）

| 编号 | 状态 | 事项 | 解锁 / 复核条件 |
|---|---|---|---|
| **TD-013** | 冻结 | Flow Contour Stage 2 | 须先完成 **TD-002**（可恢复证据与版本隔离）、**TD-019**（正式评估器特征支持与试验登记）及单独审批冻结。Stage 1 仅被动观察。 |
| **TD-014** | 冻结 | Pulse T3 新策略开发 | 按 ADR-034 暂停新策略开发；**安全、版本、数据诊断与告警修补单列于 TD-017、TD-018、TD-011**。最终去留挂接 **TD-007**（`1/18` 决策）。 |
| **TD-027** | 硬冻结 | 实盘 / 券商模拟执行接入 | 至少 1 套引擎扣费+压测后正期望且通过正式门禁，并完成仓库硬前置（持久状态机、幂等对账、原子多腿价差单、`broker_order_id` 确认、断线恢复、真实预览测试、组合级熔断）及明确授权。 |
| **TD-028** | 冻结 | Flow ICT 额外计费采样（`--ict-shadow-rest`） | `FIC-R2-01/02` 代码缺陷已修，仍待核实夜航社分钟线真实计费权重、盘前截断、预算与明确授权（NVDA ISO 曾报 HTTP 400）。 |
| **TD-029** | 建议冻结 | Forecast V1 / V2 新功能扩建 | **TD-023** 前向误差高于价格不变基线，建议继续冻结扩建，先核对收盘标签。 |

---

## 跨会话维护

- `HANDOFF.md` 放最近交接与验证证据，`TRADING_SYSTEM_DESIGN.md` 放长期架构决策与 ADR，本文件放跨会话共享待办；自动任务以优化中心 `OPT` 记录为准，这里只跟踪需人工跟进的事项。
- 固定编号 `TD-001`–`TD-032`，新增取下一未用号（`TD-033` 起），**已完成编号永不复用**。状态统一使用：`待评审` / `待实施` / `进行中` / `受阻` / `到期核查` / `冻结` / `硬冻结` / `已完成`。
- 开始实施前写明负责智能体与日期，完成后移至下方并附日期、结论与证据链接。严禁写入密钥、Webhook、私聊原文或敏感交易日志。`review/` 为本地忽略目录，关键结论与验收标准须在本页自包含。
- 多智能体可按同一基线只读评审，由一位汇总更新；只要求 review 时保持只读。

**可直接复制的评审指令**

> 只读复审 TODO.md，对照 HANDOFF.md、最近提交和可用的本地证据。标出已完成、过期、重复、遗漏和受阻项。按收益影响、风险、证据质量和工作量推荐接下来三件事，给出编号、理由、第一步与验收条件。列出与当前排序的分歧。不要修改文件或启动服务。

---

## 最近完成与已归档事实

- **2026-12-28 · OPT-0031 本地修复完成**。Codex 已登记 APPROVED，修正 Lab 峰值分钟舍入误判。65 项相关测试通过，3,320 个事件复算一致。独立实例仍为 `74bc16f`。若另获发布授权，按原基线核对单文件补丁与发布指纹。[复验报告](review/opt-0031-2026-12-28.md)。

- **2026-12-28 · TD-020 首轮自动调度验收完成**。ADR-042，独立实例 `74bc16f` 检查 32/32 组合，Alpaca 27 次、峰值 5/60 秒。15 分钟 25/57 → 56/57，新增 GEX 27、Flow 4，不含 12/26 手工 47 笔。224 个窗口复算一致。12/10 SPX 仍缺 1 个 15 分钟窗口，保留缺失标记。[验收报告](review/td-first-day-acceptance-2026-12-28.md)。

- **2026-12-26 · TD-015 已完成**。独立实例 `74bc16f` 核对原基线与审批后执行 OPT-0026 retire。任务 RETIRED，原审核文件字节不变，approve 与 retire 均保留，quick_check 正常。数据库内存副本验证 GEX 修复可入队，未向实际队列新增任务。
- **2026-12-26 · TD-030 已完成**。每日 GEX A–E 与 Lab 分版本，保留总计与 unknown。截至 12/24 前向 A 组 18 笔中 16 笔无版本、2 笔 1.1，12/28 仍无 1.2 合格样本，待有样本后对账。混合版本核账见 `tests/test_s_tier_review.py`、ADR-044。
- **2026-12-27 · Pulse Desktop M4 已关闭（`CLOSED`）**。完成 R1–R5 最终整改（波动率仅认本地接收时间白名单、GEX LIVE 缓存失效与时间戳对齐、画线防抖/失败隔离/重试/回滚、Forecast 同日及 `issued` 校验、GlobalReplayBar 可信上界）。隔离六组 Python **`94/94 OK`**、8 阶段真实 v2 HTTP 浏览器 E2E 与双壳 Mock 回归全绿（0 外网/0 出站 REST/0 旧 `/api/volatility`/0 HTTP `400`），冻结模块未改。详见本地 `review/pulse-desktop-m4-antigravity-closure.md`。
- **2026-12-27 · Pulse Desktop M5 正式验收通过（`PASSED`）**。新增双端点（`127.0.0.1` + 模拟远端 `192.0.2.42`）验收套件 `tests/test_pulse_m5_acceptance.cjs`，7/7 门禁全绿（T3 409 免疫、`$14.8M` Flow 多周期/拖拽/`1080×800` `0.00px` 对齐、`tick p95=0.30ms`、`multi_ticker` 隔离与 `linkGroup` 同步、工作区保存恢复、手机 `390×844` `head=73px / chartH=707px` 只读 `403` 与 `throttle_ms=800`、断流告警、124 包 `0` AGPL/GPL 与 `0` CDN），隔离六组 Python **`94/94 OK`**。详见本地 `review/pulse-desktop-m5-acceptance-report.md`。
- **2026-12-27 · Pulse Desktop M6 已完成（`Pulse Desktop.app` + ADR-045）**。安装 Homebrew Rust `1.101.0` 与 Tauri 2，交付 `pulse-desktop/src-tauri/`（严格回环 CSP、最小能力权限、多屏 `popout_*` 独立窗口与 `window_bounds.json` 位置记忆）、前端 `runtime.ts` / `PopoutShell.tsx` / 快捷键、后端 `_allowed_local_origin()` 回环 CORS 与 `_get_workspace()` 懒初始化兼容修复。`cargo test` **5/5**、`tauri:build`（`9.91 MiB` arm64 `.app`）、隔离全量 Python **`742/742 OK (skipped=3)`**、M5 **7/7** 与真实 v2 E2E **8/8** 全绿，`137` npm 包 + `380` Rust crates 零 AGPL/GPL-only，`secret_hits=0`。详见本地 `review/pulse-desktop-m6-antigravity-report.md`。未 commit/push。
- **2026-12-26 · TD-001（P2）已完成**。09:49 PST 在独立部署 `6cd2f64` 手动补跑本地周评。`state/optimization/loop.sqlite3` 和 `view.json` 确认 OPT-0025、0028 已被替代，0027 过期，0026 当时绑定旧审批（后由 TD-015 结案）。Pulse 策略未入队。11:16 单独补跑研发，OPT-0030 隔离回归通过，2,370 条事件回放结果无变化，仍待审批。0029 仍排队。未验证正常定时唤起或投递。
- **2026-12-25（归档确认）** · `tests/test_research_archive_compaction.py:1255` 已于 `a03632f` 固定写入时间并修复。
- **2026-12-25（归档确认）** · `flow-ict-exit` R2 两项代码缺陷（`FIC-R2-01/02`）已修复，仅剩计费门禁转 **TD-028**。
- **2026-12-25（误报移除）** · `spx_forecast_ui.html:933-943` 已使用 `trigRank`，移除原排名 UI 误报。
- **2026-12-25（排序退场）** · Flow `09:45` 独立时间过滤（`flow-entry-abcd-v1` D 臂）退出近期研发排序，保留历史对照（**注**：未显著不等于已证明绝对无效）。
