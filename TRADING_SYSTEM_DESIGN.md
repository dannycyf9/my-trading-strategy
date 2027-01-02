# 交易系统架构设计、每日 RSI 方法论与跨会话记忆档案

> **定位**：本仓库的核心设计蓝图、正数学期望门禁规范、Junkman 系统逆向拆解路线图，以及跨会话结构化记忆与决策日志（ADR）。
> **安全边界**：本项目当前仅用于本地只读研究与本地影子模拟账本（`state/*.sqlite3`），不连接真实券商下单。严禁在本文件写入任何 API Key、Webhook、账号、资金明细或含敏感凭证的日志。

---

## 1. 北极星指标与正数学期望门禁（Expectancy First）

单笔交易不可能 100% 盈利，一个合格交易系统的核心判据不是“单日盈亏”，而是**在扣除保守手续费与真实滑点后具备统计显著的正数学期望**：

$$E = p \cdot \overline{W} - (1 - p) \cdot \overline{L} > 0$$

其中 $p$ 为胜率，$\overline{W}$ 为扣除费用与滑点后的平均净盈利，$\overline{L}$ 为平均净亏损绝对值。

### 每日与每周复盘的首要目标

在既定资金和风险上限内，优先提高扣除手续费与滑点后可持续的净收益。胜率、信号准确率和工程进度只作诊断。影子账本盈亏、研究假设和通过样本外验证的增量分开报告。

- **每日**先按引擎列出当日已实现模拟净盈亏，找出主要盈利来源和损失来源。优先复核影响金额大的入场、退出、利润回吐及执行成本。浮盈峰值不能直接计作可追回收益。
- **每周**先看各引擎本周模拟净盈亏。对有可比证据的候选，在相同资金、风险和完整交易日窗口下比较相对基线的日均净收益增量，计入核实的零交易日，同时查看压力成本、最大回撤与尾部损失。少做交易时也要计入错过的盈利。证据不足时说明缺口，周度观察不替代 ADR-032 的固定评估。

### 1.1 核心评估维度（每日、每周复盘与晋级必看）

| 指标 | 定义与合格目标 | 对应的代码/工具 |
|---|---|---|
| **单笔净期望 $E$** | 扣费与滑点后 $E > 0$（理想目标 $\ge +0.15\overline{L}$） | `state/*.sqlite3` 日终聚合 |
| **盈亏因子 $\text{PF}$** | $\text{PF} = \frac{\sum W}{\sum \lvert L \rvert} \ge 1.25$ | `daily_rsi_review.py`（规划） |
| **MFE / MAE 利润留存率** | 已浮盈（如峰值 $\ge +10\%$）却最终亏平的比例应持续下降 | `peak_roi_pct` vs 实际 `roi_pct` |
| **止损穿仓滑移** | 实际出场 ROI 与预设止损线的偏离均值（压缩至 $\le 3\text{pp}$） | 15s WS 优先盯市 + 1-tick 锁利 |
| **日级非过拟合门禁** | 真实样本自由度为**交易日数** $T_{\text{eff}}$，而非 K 线帧数；需过 $\text{PSR} / \text{DSR}$、分段 Purged CPCV 样本外检验与尾部 $\text{CVaR}_{95}$ | [`strategy_eval_gate.py`](strategy_eval_gate.py) |
| **压力测试滑点** | 模拟盘假设成交之上额外加扣双边压力滑点后，期待仍为正 | [`strategy_eval_gate.py`](strategy_eval_gate.py) |

### 1.2 2026-12-11 基准快照（改造前真实影子账本基线）

用于衡量后续每日 RSI 改进是否真正有效（数据来自截至 2026-12-11 收盘的本地只读 SQLite 账本）：

| 引擎 | 账本文件 | 样本笔数 | 胜率 | 累计净盈亏（含费） | 盈亏比 | 基线核心病灶 |
|---|---|---:|---:|---:|---:|---|
| **SPX 垂直价差** | `state/shadow_book.sqlite3` | 4 | 50.0% | `-$86.00` | `0.61x` | `0.25×ATR` 失效缓冲偏紧，12/04 未触短腿即被扫损（已微调至 `1.25×ATR` 选腿 + `0.50×ATR` 失效缓冲） |
| **Pulse T3+** | `state/pulse_t3_book.sqlite3` | 45 | 31.1% | `-$3,210.00` | `1.46x` | 60s 轮询 + `TRAILING_STOP` 2-tick 拖延导致 8 笔盈利单拖亏 `-$786`；早盘 `Ask >= $20` 亏损 `-$3,338`；偏离 VWAP 追单/接刀大亏（已改造 WS 15s + 1-tick + 门控） |
| **GEX 买方** | `state/gex_buyer_book.sqlite3` | 30 | 40.0% | `-$991.56` | `0.80x` | 5 笔 `TRAILING_STOP` 被 2-tick 拖亏 `-$379`；0DTE 个股与 `score < 80` 胜率低（`0DTE` 30% vs `1DTE+` 60%） |
| **Flow 主账本** | `state/flow_book.sqlite3` | 45 | 33.3% | `-$1,702.80` | `1.48x` | 每日 `09:35 ET` 数分钟内打满 5 个名额；`+50%` 才武装移动止盈导致 16 笔 `+15%~+50%` 浮盈回吐；`0-14 DTE` 拖累 |

---

## 2. 每日闭环 RSI（递归自我优化）方法论

核心原则：**“多做『如果 $\rightarrow$ 就』，而不是『怎么 $\rightarrow$ 又』；先靠数据与样本外纪律验证正期望，再改代码，绝不拍脑袋。”**

每日美东收盘后（配合 `20:00 ET` 的 `junkman_distiller.py` 定时任务），执行以下四阶段闭环：

```text
[1] 盘后账本量化体检 ──▶ [2] Junkman 图文交叉归因 ──▶ [3] 自动提案与样本门禁 ──▶ [4] 人工确认上线 & 跟踪回滚
 (state/*.sqlite3)       (distilled/YYYY-MM-DD.json)    (rsi_proposals.json)      (Git commit + 5~10日观察)
```

### 阶段一：每日账本自动量化体检
1. 汇总当日及累计成交：净期望 $E$、$\text{PF}$、胜率、盈亏比、MFE 留存率、滑点与费用占比。
2. 对每一笔**亏损单**或**大幅回吐单**（如 `peak_roi_pct >= +10%` 但最终净亏），强制归类到 5 个标准化 `loss_reflection` 根因标签之一：
   - `EXECUTION_SLIPPAGE`：止损线已触发，因轮询慢或点差跳空导致实际出场远差于规则价；
   - `PROFIT_GIVEBACK`：曾达到保护阈值或显著浮盈，因止盈规则太迟/确认延迟吐回成亏损；
   - `BAD_REGIME_ENTRY`：入场时段、IV 成本、VWAP 偏离或波动率环境本就处于负期望禁区；
   - `DIRECTION_WRONG`：执行与环境均无硬伤，纯粹信号判断错误（衡量信号真实 Alpha 的基准）；
   - `DATA_FAULT`：报价缺失、时间戳过期或上游中断导致的异常/紧急复核。
3. 为每笔模拟单记录标准化的 **5 步决策思维链（CoT）** 与反思字段（见第 3 节）。

### 阶段二：结合 Junkman 发言与截图交叉归因
将当日实际亏损单/踏空大行情单，与 `knowledge_hub/distilled/YYYY-MM-DD.json`（含多模态截图解析，如 GEX 紫/黄墙、15m 平顶排队 K、HTF CISD、12:00 ET 破前高、Skew 三轴格局）按时间轴交叉比对：
- 亏损单当时是否撞上了 Junkman 明确警示的**结构反例**（如 12:00 未破前高却追多、上破 Call Wall 立刻被拒却死扛、把尾盘 Put-Ask 对冲流误判成看空、在 Put Wall 无意图流支持下裸接飞刀）？
- 哪些结构是咱们现有代码尚未观测到的盲区（`NEW_GAP`）？

### 阶段三：自动生成提案与防过拟合纪律（反微调护栏）
**禁止根据 1–2 天的个别止损就盲目修改参数！** 仅当满足以下三条件之一时，才允许向 `knowledge_hub/rsi_proposals.json` 写入或升级提案状态：
1. **明确工程/执行缺陷**：直接暴露轮询延迟、配额泄漏或滑点穿仓 Bug（如 60s + 2-tick 拖亏移动止盈）；
2. **跨日高频共性归因**：同一类 `loss_reflection` 根因在至少 `>= 3–5` 笔交易且跨多日重复出现，或分桶样本呈现明显单调性差异；
3. **跨样本实证规则 + 本地回放可证**：Junkman 给出的量化规律具有明确因果机制（如 `1DTE->0DTE` `intent_imbal` 与两大纠偏），且能在本地历史数据（`market_monitor.sqlite3` / `spx_pulse_desk.sqlite3` / `gex_buyer_snapshots.sqlite3`）复现或验证。

### 阶段四：6 阶段安全晋级与回滚漏斗（Human-in-the-Loop）

| 状态 | 含义与准入条件 |
|---|---|
| `OBSERVED` | 仅记录当日现象或 Junkman 单日观点，不动参数 |
| `HYPOTHESIS` | 形成「如果 [条件] $\rightarrow$ 就 [动作]」的可证伪假设，写明预期改善指标与失效边界 |
| `BACKTEST_CHECK` | 通过单测与历史数据/回放检验（样本量足够时过 `strategy_eval_gate.py` 的 DSR/CPCV/压力滑点门禁） |
| `HUMAN_APPROVED` | 由用户审阅提案、收益风险权衡与代码改动后确认实施 |
| `DEPLOYED` | 代码合入并部署运行；在本文档 Section 5 记录 ADR 变更与基线对照锚点 |
| `POST_MONITOR` | 上线后持续跟踪 **5–10 个交易日**的增量净期望；若新版本期待劣于上线前或引入新回撤，立即回滚或修正 |

---

## 3. Junkman 系统逆向拆解与「可复制 vs 边界」路线图

基于截至 `2026-12-11` 已归档的 Junkman 文字、策略代码/研究报告截图（如 `1581092342579069120_0.png`、`1581094336106471576_0.png`、`1581094909224685650_0.png`、`1581045962175152140_0.png`、`1581076050723602482_0.png`）与蒸馏记录，对其系统做可复制性拆解：

| Junkman 系统模块 | 观察到的核心机制与界面要素 | 我们现有能力基础 | 可复制性 & 优先级 |
|---|---|---|---|
| **1. 模拟账本 5 步思维链（CoT）与 `loss_reflection`** | 每笔开平仓固定记录 `1.宏观与板块 -> 2.结构触发 -> 3.合约与腿型 -> 4.失效与风控 -> 5.复盘与反思` + 红色 `loss_reflection` 护栏提示 | 已有 `local_paper.py`、`pulse_t3_paper.py`、`gex_buyer_paper.py`、`flow_paper.py` | **100% 可立即可复现（P0）**<br>直接喂给每日 RSI 复盘脚本做自动化根因聚类 |
| **2. SPX 0DTE Skew 三轴罗盘 & Ep.4 回踩门铃状态机** | 左侧 3D 波动率微笑 + 中间 0D Call/Put 相对 N 日均值偏移（`±1σ/±2σ` 极贵回落拐点）+ 右侧重定价脉冲 & 主动净流；顶部三大总览罗盘：**① Tilt 定价偏见**、**② Flex 曲率与成交确认**（仅看主动买入净流）、**③ Liq 双边流动性撤单红牌**（如 C -80% / P -87% 双边撤单警报禁止逆势接飞刀）；以及 **Ep.4 五步回踩状态机**：`IDLE -> 1.铃触位 -> 2.Txn定边 -> 3.等回踩 -> 4.READY`（不追脉冲等回踩） | 已有 `spx_microstructure.py`、WS `option-quotes` 与 `flow` 流 | **高可复制性（P0–P1）**<br>• `Liq` 双边买一/卖一挂单量骤降红牌、**Ep.4 回踩门铃状态机**可立刻开发；<br>• `±1σ/±2σ` 历史 N 日 Skew 均值带需从现在起每天落盘积累 15–30 天本地基线 |
| **3. ICT/SMC 多周期触发与盘中分水岭** | ① `15m` 连续平顶排队 K + 跨指 SMT 单扫诱导 $\rightarrow$ `1m` 见 `M5/M15 HTF CISD Confirm` 反转；<br>② **中午 12:00 ET 破前高分水岭**（破前高延续强势；未破围绕 VWAP/上半区震荡，适合卖方或回撤）；<br>③ 上破 Call Wall 未被立刻砸回 $\rightarrow$ 慢爬楼梯 | 已有 `desk_overlays.py`（含 HTF CISD、双指 SMT、Dual-CISD）及 `spx_vertical.py` | **100% 可复现（P1）**<br>可直接加入 `15m 平顶排队 + HTF CISD` 与 `12:00 ET 破前高` 状态标签，辅助 Pulse 顺势与 SPX 垂直选边 |
| **4. 1DTE $\rightarrow$ 0DTE 尾盘意图流 & 两大反例护栏** | `n=548` 实证方法论：**① Put-Ask 陷阱纠偏**：`15:00–16:00 Put Ask >= 0.60` 裸空胜率仅 `38.1%`（机构对冲盘），必须叠加 `Spot < Zero Gamma (-GEX)` + `Close < VWAP` + 指数协同；<br>**② Put Wall 接飞刀纠偏**：仅守住 Put Wall 裸多胜率仅 `31.0%`，叠加 `intent_imbal >= +0.15` 后升至 `75.0%`；<br>**③ 周四 $\rightarrow$ 周五科技 1DTE->0DTE** + VIX `16–22%` 黄金带 | 已有 Nightwatch `flow_trades`、`heatmap_snapshot` 与 `gex_buyer` 框架 | **可复现（P1）**<br>先将两大纠偏直接转化为规则护栏，并用本地样本持续积累验证 |
| **5. 盘前 GEX 作战卡与 5 维雷达** | 34–35 标的盘前 GEX 墙与 1DTE IV 分类 + 5 维实时雷达/埋伏计划/隔夜波段 | 已有 `gex_buyer_monitor.py`（15 标的）与 `flow_monitor.py` | **部分可复现（P2）**<br>全市场 35 标的盘前扫描会显著增耗 REST 配额；建议聚焦 SPX + 核心指数优先 |
| **6. 15:59 秒级尾盘彩票** | 最后 1 分钟 `$0.05–$0.10` 极限低价挂单 + IB 盘口微操提前挂止盈 | 本项目无实盘券商 L2 毫秒级通道 | **不予自动复制（禁止）**<br>纯依赖真实低延迟挂撤单与手工盘口微操，影子模拟无意义且极易失真 |

---

## 4. 三层跨会话记忆与跟踪体系（Memory Architecture）

单纯靠一个越来越长的 Markdown 文件既容易过时，也容易与代码/账本脱节。本仓库采用**三层分工记忆机制**，兼顾“新对话不失忆”、“规则可审计”、“每天自动更新”：

1. **第一层 · 对话启动自动装载入口：[`AGENTS.md`](AGENTS.md)**
   - **作用**：每次启动新对话都会被助手自动强制读取的最高优先级规则文件。
   - **职责**：约束助手在设计策略、盘后复盘或提出 RSI 改动前，**必须先读取本文件 `TRADING_SYSTEM_DESIGN.md`**，并在每次策略/风控架构变更后同步追加 ADR 记录。
2. **第二层 · 活的系统设计蓝图与架构决策日志（Git 追踪）：`TRADING_SYSTEM_DESIGN.md`（本文件）**
   - **作用**：沉淀正期望门禁、RSI 方法论、Junkman 系统拆解映射、历史基线数据、以及不可再犯的“反例护栏 + ADR 变更历史”。
   - **原则**：只写结构化结论、规则边界与不含任何凭证的基线指标，随代码一起提交 Git，永不丢失。
3. **第三层 · 每日动态数据与提案状态机（本地归档 + 网页看板，`knowledge_hub/`）**
   - `knowledge_hub/distilled/YYYY-MM-DD.json`：每日 Junkman 发言 + 截图多模态蒸馏。
   - `knowledge_hub/rsi_proposals.json`：所有 RSI 改进提案的生命周期状态机（`OBSERVED` / `HYPOTHESIS` / `BACKTEST_CHECK` / `HUMAN_APPROVED` / `DEPLOYED` / `REJECTED`）。
   - `knowledge_hub/rsi_reviews/YYYY-MM-DD.md` & `.json`（后续接入）：每日盘后由脚本自动结合 `state/*.sqlite3` 交易复盘 + 当日 Junkman 蒸馏生成的复盘报告，并同步推送至 Cloudflare Pages 学习与 RSI 看板。

---

## 5. 系统架构变更与反例护栏日志（ADR Changelog）

### 2026-12-11 · Commit `c83003d`（Pulse 省流提频与退出升级 + SPX 垂直缓冲微调）
- **背景与复盘发现**：
  - 全天配额实测日耗 `~7,236 units`（12/10 `77,927 ->` 12/11 `70,691`），其中 Pulse 每 60s 全量拉取当天 `QQQ 1m` K 线约占 `~4,000 units/天`。
  - Pulse（45 笔 31.1% WR，`-$3,210`）与 GEX 买方（30 笔 40.0% WR，`-$992`）在 `60s` 轮询下套用 `TRAILING_STOP` 2-tick 确认，导致大量盈利单被 2 分钟延迟拖成亏损（Pulse 8 笔拖亏 `-$786`，GEX 5 笔拖亏 `-$379`），硬止损滑穿至 `-29%~-57%`。
  - Pulse 早盘 `Ask >= $20` 合约亏 `-$3,338`；偏离 VWAP `|z_vwap| > 0.8` 追单/逆势摸顶大亏；近 VWAP（`|z| <= 0.8`）净赚 `+$862`。
  - SPX 垂直价差 12/04 交易因 `0.25×ATR` 失效缓冲过窄，现货最高仅 `7334.93`（未触 `7335` 短腿）却提前止损 `-$114`。
- **已落地变更**：
  1. `nightwatch_stream.py` + `spx_pulse_desk.py`：观察 `SPX` 时由 WS `stock-trades` 实时拼装 `QQQ 1m` K线（盘中 0 REST 配额）；`maybe_mark_t3_shadow` 提频至 `15s` 并优先使用 WS `quotes_by_symbol`（`<= 25s` 0 REST 配额）。
  2. `gex_buyer_strategy.py`：`ExitWeights.trailing_stop_confirm_ticks = 1`，`TRAILING_STOP` / `BREAKEVEN_STOP` 改为 **1-tick 立即锁利**（保留 `INITIAL_STOP_LOSS` 2-tick 防毛刺）。
  3. `pulse_t3_paper.py`：新增 `MAX_ENTRY_ABS_Z_VWAP = 1.0` 与 `MAX_ENTRY_OPTION_ASK_USD = 20.0` 门控。
  4. `market_monitor.py`：SPX 垂直价差 `select_strikes` 至少距现价 `1.25×ATR`，`compute_invalidation_spot` 缓冲由 `0.25×ATR` 放宽至 `0.50×ATR`。
- **后续观察窗口（POST_MONITOR）**：接下来 **5–10 个交易日**对比验证：日耗是否降至 `~500–750 units`（SPX + Pulse 两套）及 Pulse `TRAILING_STOP` 亏损单与总期望是否显著转正。

### 2026-12-12 · 每日闭环 RSI 复盘引擎与 Junkman 核心实战模块复制落地
- **背景与目标**：在确定「正数学期望 $E > 0$ 为唯一准绳」与三层跨会话记忆体系后，正式落地离线闭环复盘引擎与 Junkman 高 ROI 微结构/反思模块。
- **已落地变更**：
  1. `daily_rsi_review.py` + `junkman_distiller.py --run-rsi-review` + `manage_schedule.py`：每日 `20:00 ET` 自动对 4 本本地影子账本做 0 API 消耗 Expectancy 体检、5 类 `loss_reflection` 归因、与 Junkman 当日图文交叉比对，并受「累计 `>=3 笔且跨 >=2 日` 或 `>=5 笔`」防过拟合门禁约束生成 `rsi_reviews/YYYY-MM-DD.md/.json` 与 `rsi_proposals.json`。
  2. `pulse_t3_paper.py` & `local_paper.py`：数据库兼容升级增加 `decision_cot_json` 与 `loss_reflection`，开平仓均生成标准化 **5 步决策思维链（CoT）** 与平仓结构化反思；`PulseT3Book` 新增 `liq_withdrawal_shock`（`Liq` 双边撤单红牌）拒单保护。
  3. `spx_microstructure.py`：新增 `Liq` 双边近 ATM 深度骤降 `>= 65%` 撤单冲击红牌（`liq_bilateral_withdrawal_shock`）及因果 **Ep.4 五步回踩门铃状态机**（`IDLE -> 1_RING_TOUCH -> 2_TXN_SIDE -> 3_WAIT_PULLBACK -> 4_READY`），严格不追脉冲等回踩。
  4. `spx_pulse_desk.py`：`DeskStore` 新增 `skew_history` 表，每分钟 0 API 成本落盘 SPX 0DTE Skew 基线并计算同分钟 N 日均值/`rr25_nday_z`（满 5 天自动激活）。
- **后续观察窗口（POST_MONITOR）**：未来 15–30 个交易日自然积累 `skew_history` N 日带，并跟踪每日 `rsi_reviews/*.md` 中 Pulse 与 SPX 垂直价差期望变化。

### 2026-12-12 · 全仓库 26 项审计缺陷闭环修复（因果性、风控门禁、统计防过拟合与跨进程弹性）
- **背景与已确认策略约束**：基于深度代码审计对全仓 4 套引擎及离线 RSI 工具链完成 26 项正确性与风控修复（不改动已冻结的策略 Alpha 阈值），并明确两项产品策略边界：**（1）外部分享站保留脱敏版只读 RSI 看板（剥离私人 `note`/`stats`/美元盈亏，并强制校验 `functions/_middleware.js` 密码门）；（2）四套引擎保持彼此资金独立的本地影子账本（`spx_vertical`/`pulse_t3`/`gex_buyer` 各 `$5,000`，`flow` MAIN `$7,500`）**。
- **已落地变更**：
  1. **严格时间因果与数据完整性（P0-01..P0-08）**：`market_calendar.py` 统一 NYSE 常规与半日市界限；WS 缺时间戳不再回退墙上时钟，条线/报价强校验严格递增与新鲜度；`micro.update` 先于 T3 共振评估且红牌/冷启动禁开 T3；`flow_strategy.py` 校验 `Heatmap` 完成状态与非对称结构门禁、分离盯市/平仓报价年龄；`gex_buyer_strategy.py` 默认开启 Heatmap `bucket_at + 5m <= now` 严格因果且禁止按未验证 `"NEW"` 状态绕过增长检验。
  2. **可执行报价与独立账户风控（P0-09..P0-10, P1-01..P1-05, P1-10..P1-12）**：SPX 垂直价差开仓前校验未交叉合法双腿报价、`net_credit >= $0.50`、最大亏损 `<= $500`，日内任意实亏 `< $0` 后全面锁定同日再入场；所有引擎持久化盯市行情时间戳按时间戳去重防重复计数止损确认；Flow 移动止盈先于硬止损评估、`round(..., 4)` 并行事务级 `$7,500` 资金占用校验；SPX 收盘优先平仓与有界重试（失败保留 OPEN + 紧急 `fault` 告警 + exit code 2）；Pulse 接入启动 `/v1/discover` 配额预检与持仓盯市错误隔离。
  3. **统计门禁、离线归因与跨进程弹性（P1-06..P1-09, P2-01..P2-04）**：`strategy_eval_gate.py` 统一默认 `DEFAULT_PROMOTION_TRIALS = 4`，区分固定曲线块稳定性（`FIXED_CURVE_BLOCK_STABILITY`）与真样本外 Walk-Forward（`evaluate_walkforward_folds` + `DIAGNOSTIC_ONLY_NO_OOS_PROOF`），并严格按 `closed_at < 次日 00:00 ET` 截止；`daily_rsi_review.py` 分化卖方/买方止损滑移归因、收紧 Junkman 词边界匹配并诚实标注证据等级；`nightwatch_client.py` + `nightwatch_stream.py` 新增跨进程 `fcntl.flock` `RateLimitCoordinator`（55 RPM / 快照 ≥1.05s / 完整 429 `Retry-After`）；`junkman_distiller.py` 引入稳定根因 ID、JSON 损坏阻断、原子备份写与 6 阶段生命周期状态机；`spx_pulse_desk.py` 暴露并重试同步 `nday_skew_baseline` 且在上下文切换时清零。

### 2026-12-12 · 二轮复审 16 项边界深度加固（`review-2026-12-12-145911-8012107.md`）
- **背景与复盘结论**：二轮独立复审验证出 12 项部分修复与 3 项新增边界条件（包括嵌套分享字段漏脱敏、Flow 倒序报价误触追踪止盈、SPX 现货单路断流及 GEX 权重字段修改偏离参数冻结）；本轮在不改变任何既有 Alpha 阈值的前提下完成全部 16 项（`R0-01..07`、`R1-01..06`、`R2-01..03`）闭环修补。
- **已落地变更**：
  1. **分享站零泄漏与强制密码门（R0-04, R0-05, R1-06, R2-02）**：`junkman_distiller.py` 同步对 `daily_records[].rsi_proposals[]` 执行白名单脱敏与文本金额擦除；`junkman_web.py` 与 CLI 发布入口缺省保留/强制启用 `with_password_gate=True` 且未写配置前先拒绝对外未受保护部署；`_read_rsi_proposals_strict` 精确报出损坏数组元素索引；导入提案强制进入 `HYPOTHESIS/OBSERVED`，已批准/部署版本的实质变更自动分叉新候选而不继承旧审批；`gex_buyer_strategy.py` 恢复冻结常量 `weight_node_new = +8.0`（保留注释说明未见节点统一映射 `"UNKNOWN"` 零加分，未变更实际信号权重）。
  2. **实时行情时间因果、半日市与限流协同（R0-01..03, R0-06..07, R1-01, R1-05, R2-01）**：Flow `validate_completed_heatmap_payload` 强制存在有效 `bucket_at` 且禁止未来 `generated_at`；`flow_monitor.py` 丢弃早于入场或早于已处理时间戳的倒序报价（EOD 仍独立触发告警），并在取价完成后以 `quote_now` 二次复核 cutoff/hard_filter/Heatmap；`spx_pulse_desk.py` 强制核对 `self._last_spot_ts` 鲜度与权限/3000 配额阈值，将 `poll_gex_once` 拆入独立 30s 后台线程防止限流拖累 15s WS 盯仓，并将 `stream_token` 接入共享 `RateLimitCoordinator`；SPX 垂直价差联动 `market_calendar.py` 半日市 `12:10 / 12:40 ET`、唤醒优先检查强平与双腿/现货时间戳去重。
  3. **真实样本外晋级与精准归因（R1-02..R1-04）**：`strategy_eval_gate.py` 拒绝布尔摘要或仅含收益数组的假 OOS，强制校验证明含不重叠测试日期、训练前序边界、策略版本号与逐笔费用/滑点的 `test_trades`；`daily_rsi_review.py` 复用 `min(2*credit, credit+1.25)` 真实止损线并区分事前提示/事后复盘，仅当引用本地实际存在的图片文件且为事前规则时才允许升为 `图文已确认`。

### 2026-12-12 · 三轮复审 15 项时序单调、预算控制与统计纯度闭环加固（`review-2026-12-12-151959-bef05c6.md`）
- **背景与复盘结论**：三轮独立对抗复审重点核查时间乱序、跨线程阻塞与汇总层统计学陷阱（辛普森悖论、非互斥测试窗、带符号金额脱敏漏网与非图文混淆），在**保持所有策略 Alpha 参数与四引擎独立账本架构完全冻结不变**的前提下，分三批闭环修复全部 15 项（`T0-01..06`、`T1-01..06`、`T2-01..03`）。
- **已落地变更**：
  1. **UTC 时间单调与实时入退场物理防线（T0-01..T0-04, T1-03..T1-04, T2-02）**：`local_paper.py` 规范化双腿与现货时间戳为 `timezone.utc`，要求双腿单调前进且严禁 `spot_at=None` 借用期权戳推进 `spot_breach_hits`，并在回落清零时清除 `first_breach_*` 诊断；`pulse_t3_paper.py` 与 `gex_buyer_paper.py` 在 `evaluate_exit_tick` 前拦截 `q_stamp < opened_at` 或 `<= prev_q_at` 的乱序/重复行情（EOD 返回 `SHADOW_URGENT_REVIEW` 而非误触止损）；`flow_strategy.py` 校对 Heatmap 显式 `session_date_et` 与 `bucket_at` 一致性；`spx_pulse_desk.py` 统一启动/运行期 `PULSE_MIN_QUOTA_REMAINING = 3000` 阈值、收紧 1m K 线鲜度为最新已完结柱（`bars_done[-1]["time"] >= cutoff_t`）、取价后用 `now_fn` 二次重检入场窗与鲜度、预检失败拦截非必要流式/重构任务并独立 5s `_bg_t3_mark_loop` 线程（429 冷却跳过 sibling 回补）；`nightwatch_client.py` + `market_monitor.py` 贯穿 `deadline_ts` 预算并优先直接拉双腿强平、统一 3 条 `--watch` 末轮退出至 `_finalize_session_end_exit`。
  2. **分享站零泄漏、资产原子发布与版本去重（T0-05..T0-06, T2-01, T2-03）**：`junkman_distiller.py` 与 `junkman_web.py` 共享按真实图片魔数头与根路径约束的 `resolve_safe_image_path`；`export_static_site` 切换干净临时目录原子替换并清除失效资源；`_scrub_share_rsi_text` 全面抹除正负货币、`USD/美元`、权益/胜率指标；`deploy_to_cloudflare_pages` 核对 `functions/_middleware.js` 与完整模板一致后才允许发布；`merge_rsi_proposals` 通过规范化正文指纹复用已存在修订（剥离 `[事前/事后]` 注释，消除重复 `-2/-3` 分叉）。
  3. **真实 OOS 聚合检验与归因严谨化（T1-01..T1-02, T1-05..T1-06）**：`strategy_eval_gate.py` 强制全折互不重叠测试区间、实际 `closed_at` 落于测试窗内、统一版本/参数及 `selection_rationale` 溯源，并校验去重聚合 OOS 净期望与压力滑点后期望均严格 `> 0`（阻断辛普森悖论）；`daily_rsi_review.py` 准确分离 `LOSS_LIMIT_125_PER_CONTRACT` 与 clean-mid 止损容差，将 `UNVERIFIED` 样本从 `loss_buckets` 剥离单列统计，并按单条引文完整 ET 时间戳与 `resolve_safe_image_path` 严格区分盘前/盘后/同分未知及真实图片证据。

### 2026-12-12 · 四轮复审 12 项高危边界加固与统计完整性收敛（`review-2026-12-12-155044-3b31c9c.md`）
- **背景与复盘结论**：四轮独立对抗复审重点检查导出目录破坏性覆盖、前置 `USD`/中文后缀金额漏脱敏、盘前/乱序期权报价仍触发盯盘退出、GEX 半仓分批退出丢弃时间戳、重复报价吞掉现货更新与 HOLD ROI 错用峰值价，以及样本外门禁 `trade_id`/`closed_at`/`selected_params` 和 `LOSS_LIMIT_125` 归因一致性。在**保持全部策略 Alpha 参数与四本独立账本架构完全冻结不变**的前提下，分三批闭环修复全部 12 项（`U0-01..05`、`U1-01..06`、`U2-01`）。
- **已落地变更**：
  1. **Batch A（Commit `e48245a` — 蒸馏、导出与图文归因，`U0-01..02, U1-05..06`）**：`junkman_distiller.py` 为分享导出目录强制绑定 `.junkman_share_export.json` 标记与破坏性路径白名单校验并在回滚失败时保留旧备份；`_scrub_share_rsi_text` 同时擦除前置（`USD 812.25`/`US$`）与中文后缀（`美元`/`美金`/`USD`）盈亏金额；`_normalize_rsi_fp_text` 保留正负号、比较符与单位防正负相反阈值错并；`normalize_distilled_record` 与 `daily_rsi_review.py` 完整保存引文级 `timestamp`/`et_hhmm`/`local_images`，对缺时间戳引文严格判为 `UNKNOWN_TIME` 而不借用同条早期引文时间。
  2. **Batch B（Commit `2db21a1` — 实时盯盘时序解耦与截止预算，`U0-03..05, U1-03, U2-01`）**：`local_paper.py` 在退出评估前强制要求两腿期权均推进且不早于开仓，乱序/重复期权拦截一切期权侧追踪武装与退出同时允许独立新鲜 `spot` 推进 `spot_breach_hits`（EOD/确认失效返回 `SHADOW_URGENT_REVIEW`）；`nightwatch_client.py` + `local_paper.py` + `market_monitor.py` 在 HTTP `json.load` 后与 SQLite `BEGIN IMMEDIATE` 写入前二次复核 `deadline_ts`；`gex_buyer_paper.py` 与 `pulse_t3_paper.py` 持久化 `last_mark_option_price`，`SCALE_OUT_50` 事务落盘全部盯市确认计数与引号/现货时间戳，并在重复期权报价触发 HOLD 时用 `last_mark_option_price` 而非 `peak_option_price` 计算 `roi_pct`、同时照常推进独立现货确认与复核。
  3. **Batch C（指标审计与归因一致性，`U1-01..02, U1-04` + 文档）**：`strategy_eval_gate.py` 从账本主键导出唯一 `ledger:trade_id` 并拦截跨折/折内重复、强制校验每笔 OOS 交易具备 `trade_id` 与严格时区化 `closed_at`（缺失仅降级 `DIAGNOSTIC_ONLY_NO_OOS_PROOF`）、并验证同一 `params_id` 下规范化 `selected_params` 完全一致且拒绝任意漂移；`daily_rsi_review.py` 统一无论是否附带 `exit_diagnostics` 均按可执行借方阈值精确校验 `LOSS_LIMIT_125_PER_CONTRACT`（不叠加幽灵 `+0.10`）。

### 2026-12-12 · 五轮复审 13 项跨模块边界、导出归属与晋级归属审计修复（`review-2026-12-12-160756-70d0e43.md`）
- **背景与复盘结论**：五轮独立复审验证第四轮 12 项原始反例全部通过（6 项直接关闭），同时暴露出 13 项相邻边界问题（GEX 同桶完成时间与扫描时间不一致导致双计、不合格现货触发 `STRUCTURE_TARGET`、SPX 单腿推进与触线等号不一致、Pulse/GEX 缺报吞掉现货恢复、分享包残留引文图片路径与弱校验导出标记、旧无标记目录兼容性，以及 OOS 带冒号主键重复逃逸、跨账本 OOS 混用、SQLite 锁超时晚提交、同 KP 事后图片误升与分钟精度 ISO 误判）。在**保持全部策略 Alpha 参数、四本独立账本与资金上限（SPX/Pulse/GEX 各 `$5,000`、Flow MAIN `$7,500`）、脱敏只读 RSI 看板及分享密码门完全冻结不变**的前提下，分三批闭环修复全部 13 项（`V0-01..07`、`V1-01..05`、`V2-01`）。
- **已落地变更**：
  1. **Batch A（Commit `68d6789` — 实盘盯市口径与 SQLite 锁预算，`V0-01..05, V1-03`）**：`gex_buyer_monitor.py` 为扫描与缓存统一引入 `completed_bucket_end(bucket_at + 5m)` 防止同一快照触发两次确认；`gex_buyer_paper.py` 与 `pulse_t3_paper.py` 将现货来源/当日/鲜度/单调核验前置并统一过滤（不合格现货无法触发 `STRUCTURE_TARGET`、`peak_spot` 或 `spot_verified`），且在缺失/过期/非法期权报价分支返回 `SHADOW_URGENT_REVIEW` 前照常落盘独立新鲜现货恢复计数；`spread_exit.py` + `local_paper.py` 共享含等号的 `is_spot_invalidated`、增加 `last_seen_short/long_quote_at` 要求双腿较已消费完整组合严格推进而不阻塞交替到达的恢复组合，并对 SQLite `busy_timeout` 与写锁提交实施逐段 `deadline_mono` 预算控制并在 `market_monitor.py` 捕获锁忙错误收敛至 `UNRESOLVED_OPEN_POSITION`。
  2. **Batch B（Commit `0788516` — 分享产物清洁与非破坏升级，`V0-06, V0-07, V2-01`）**：`junkman_distiller.py` 在分享输出中剔除 `raw_quotes[].local_images` 与绝对部署目录字符串；为 `.junkman_share_export.json` 校验 `managed_by`/`profile` 归属并拦截损坏 JSON、外源标记与符号链接；新增非破坏性的 `upgrade_legacy_share_export`（先在新临时目录导出并验证脱敏与 `_middleware.js`，保留带时间戳 `*.legacy_backup.*` 目录不删除后原子切换），并将默认托管目录在 `junkman_web.py`/`manage_schedule.py`/`junkman_distiller.py` 切至 `knowledge_hub/exports/share_managed`，保持工作区既有 `knowledge_hub/exports/share` 完整不动。
  3. **Batch C（指标规范化、时间精度与文档，`V1-01..02, V1-04..05`）**：`strategy_eval_gate.py` 仅剥离一次匹配已知账本前缀以保留主键内部冒号，统一 `(ledger, raw_pk)` 唯一身份去重，并校验目标账本 provenance（冲突直接拒收 `REJECT_OVERFIT_OR_NEGATIVE`，无归属仅降级 `DIAGNOSTIC_ONLY_NO_OOS_PROOF`）；`daily_rsi_review.py` 在 `_parse_et_datetime_and_precision` 按原文秒位正则区分分钟级 ISO（同分判 `UNKNOWN_TIME`），并在 `_kp_has_verified_pretrade_image` 逐条绑定引文时刻与直属图片，杜绝事后引文截图污染事前提案升级。

### 2026-12-12 · 第六轮复审后的行情故障处理与离线验收

- **依据**　`review-2026-12-12-163639-1808fe0.md`。本轮保持 Alpha 参数、四本独立影子账本、资金上限以及费用和滑点假设不变。
- **交易事件**　SPX 分开保存开仓消耗的腿时间与之后独立观察到的最大时间。完整组合须严格前进。现货处理独立于期权请求成败，包括 GEX 批量请求失败。Pulse 与 GEX 对倒挂报价先拒绝，再等待有效报价，避免虚假峰值改变追踪。
- **已确认止损**　沿用 SQLite 中的确认次数和现货时间。报价缺失时不计假设成交，重复现货不再投票。合格报价恢复后，若同一现货证据仍有效且处于止损线外或线上，可据此退出。无有效证据继续复核，新鲜恢复则清零。独立价格和时间退出保持原规则。
- **统计证据**　主样本和 Walk-Forward 折均校验来源，禁止同层互相矛盾的账本声明和重复前缀，时间型交易主键统一到 UTC。多张引擎缺失初始数量时不得以一张估算压力收益来晋级。SQLite 到 RSI 的时间转换保留分钟或秒精度，引文匹配按引擎、交易 ID 和知识点联合去重。
- **运行兼容**　旧版定时参数在脚本内转到新托管目录。显式升级旧分享站保留密码门、可恢复的备份和最终路径。无需改动已安装任务。

### 已知不可再犯的反例护栏（Anti-Patterns）
1. **切勿在高频价格触发后叠加长周期多帧确认用于移动止盈**：60s 轮询 + 2-tick 确认等于强迫盈利单倒亏。
2. **切勿按固定名额在 `09:35 ET` 无节流秒光日内预算**：开盘 5 分钟隔夜积压噪音会把 Flow 全天 5 个名额全部浪费在低质量合约上。
3. **切勿把单边 Put-Ask 放量或纯 Put Wall 触及直接当开仓信号**：必须交叉验证 `-GEX` / `VWAP` / 正向意图流 `intent_imbal`。
4. **切勿全量轮询历史 REST 接口充当盘中更新**：所有盘中高频更新优先复用 0 配额 WebSocket，REST 仅用于启动一次性回补与断流兜底。

### 2026-12-12 · Phase A/B/C 离线研究归档、配额预算门控与 SPX 两遍因果回测底座
- **背景与冻结声明**：依据 `review/gemini-backtest-implementation-2026-12-12.md` 与 `review/nightwatch-api-check-2026-12-12.md` 实施离线研究底座。本轮**严守现有策略 Alpha 参数、四本独立影子账本（SPX/GEX/Pulse 各 `$5,000`、Flow MAIN `$7,500`）、单组一手与 `-$250` 日亏锁、脱敏 RSI 分享站与密码门完全冻结不变**，且未执行任何历史批量联网下载。
- **已落地变更**：
  1. **Phase A（Commit `3b10911` — `research_archive.py` & `test_research_archive.py`）**：建立 `state/research/` 分区压缩 JSONL + SQLite `index.sqlite3` 元数据仓库；实现 `.tmp` + `fsync` + `os.replace` 原子写与 `recover_orphans()` 恢复、内容哈希幂等去重与 `REVISION` 版本追加、非阻塞有界队列 `AsyncArchiveTap` 并按 `archive_tap=None` 可选旁路接入 `market_monitor.run_once` / `gex_buyer_monitor.run_scan_cycle` / `flow_monitor.run_flow_scan_cycle` / `spx_pulse_desk.PulseDeskService`；完成严格 `?mode=ro` 本地 9 日盘点与幂等导入，显式标出 `BARS_5M_NON_INVERTIBLE_TO_1M` 与 `PENDING_5_TRADING_DAYS_FORWARD_CHECK`。
  2. **Phase B（Commit `c09820d` — `nightwatch_client.py`, `research_backfill.py` & `test_research_backfill.py`）**：结构化扩展 `NightwatchError`（`status_code`/`error_code`/`earliest_date`）与历史 REST 接口封装及 `max_in_flight` 并发约束；实现零联网 `--dry-run` 回补预算与配额测算（给出 `1,984` / `2,551` / `4,351` SPX Pass-1 互斥方案、Pass-2 `2*(1+m)` 时点报价矩阵、Flow 串行上限 `5,000` 与禁用全矩阵 `history-1m`）；实现 `--execute` 硬门槛、`discover()` 预检/定期核账与断点续传状态机，以及记录 `first_seen_at_utc` / `threshold_crossed_at_utc` / `poll_visible_at_utc` 与 `research_only_no_early_entry` 的版本化 `FlowVersionStore`。
  3. **Phase C（`spx_backtest.py` & `test_spx_backtest.py`）**：落地显式禁用全部在线/影子账本路径的 SPX 两遍离线因果回放（Pass-1 非报价选腿 + Pass-2 `OfflineQuoteStore`/`ReplayQuoteClient` 独立盯市与退出）；强制校验全链完整度（识别 `quotes_truncated=False` 下的残链）、`max(bucket_at+5m, received_at_utc)` 可见性、`-30m` 精准对齐、15s 报价鲜度/零价/收盘后拒收与重复戳不加倍现货失效计数；分 A/B/C 证据层级统计、保留 `UNRESOLVED_OPEN_POSITION` 紧急复核并标记 `CURRENT_VERSION_RECOMPUTE`，完成本地 9 日只读 `observations` 的 Pass-1 一致性对照验证。
- **待审批动作（GATE）**：已导出离线 Dry-Run 额度预估报告 `state/research/dry_run_quota_plan_2026-12-12.md/.json`，需等待用户明确批准后方可执行任何 `--execute` 历史数据下载。

### 2026-12-13 · ADR-013：研究归档与 SPX 回测 14 项复审问题闭环修复及 Junkman 采集优化（`review-2026-12-13-0022-087a1e1.md`）
- **背景与冻结声明**：针对 `review/review-2026-12-13-0022-087a1e1.md` 指出的全部 14 项问题（`R0-01..06`、`R1-01..05`、`R2-01..03`）及 Junkman 数据采集优化建议分批修复落地。本轮严格保留已有历史下载数据，未扩大批量退出取价下载，并**严守所有策略 Alpha 参数、风控阈值、四本独立影子账本（SPX/GEX/Pulse `$5,000`、Flow MAIN `$7,500`）与脱敏 RSI 分享站及密码门完全冻结不变**。
- **已落地变更**：
  1. **P0 因果与报价防线（`R0-01..06`）**：`spx_backtest.py` 按交易日历预期时间窗做集合差检出缺口（`2026-10-01` 准确标为 `PARTIAL_OR_GAP` 缺 `[09:30, 10:00 ET)` 6 桶）并经 `plan_gap_repair_tasks` 生成独立 `10 units` 补洞任务；`run_spx_pass2_replay` 区分 `bar_at + 1m` 收盘可见性与独立 `09:31..flat_by` 1m 定时器（缺现货仍触发期权平仓检查）且离线回放传零延迟 `retry_delay_sec=0.0`；`OfflineQuoteStore.lookup` 先定最新可见态再校验鲜度/买卖价（零价/倒挂不回退旧价）；`parse_contract_at_time_quote` + `research_backfill._format_et_time_param` 保留毫秒、强校验 OCC/`requested_at`/`quoted_at` 且入场双腿独立 15s 校验与选腿一致性复核；`market_monitor.py` / `research_archive.py` / `spx_backtest.py` 全链路保留响应用时 `received_at_utc` 与 `received_at_known` 并可读 `spx_bars_5m_live`；`FlowVersionStore.visible_signals_at` 先求 `MAX(version)` 再过滤阈值与默认排除 `research_only_no_early_entry=1`。
  2. **P1 实收启动、原子预算与权限防线（`R1-01..05`）**：四引擎正式 `main()` 默认开启非阻塞 `create_engine_archive_tap`（`--no-research-archive` 可退出）含盯市周期与队列满 `archive_gaps` 落库且零额外 API 调用；`BackfillCheckpointStore` 实现 SQLite `BEGIN IMMEDIATE` 原子预留/确认/释放/`PENDING_RECONCILE` 恢复；`BackfillRunner` 增加 `/v1/discover` `capabilities_detail` 逐端点预检（`BackfillPermissionError`）、`403 PAUSED_PERMISSION_403` 暂停重跑（`--retry-paused-permission`）与 `404` 降级 `PARTIAL`；`summarize_isolated_book` 按 `session_date_et` 分区且准确映射 `TIME_EXIT_*` 为 `TIME_FORCE_CLOSE`；`spx_backtest.py` 接入串行退出补价清单 `--plan-exit-quotes`（拒把 5m 拆成假 1m）与隔离闭环回放 `--replay-backtest`；`research_backfill.py` 接入 `--execute-flow-history`。
  3. **P2 健壮性与 Junkman 数据采集优化（`R2-01..03` + Junkman #1/#3/#4）**：`plan_backfill` 只读扫描 `state/research/index.sqlite3` 分片文件存在性与已完成页并默认未知余额为 `UNKNOWN_REQUIRES_DISCOVER`；`ResearchArchive` 启用跨进程 `fcntl` 分片锁与写租约避免 `recover_orphans` 误隔离并发写分片；`run_spx_backtest` 使用独立 `run_id` 目录默认拒绝覆盖；`nightwatch_stream.py` 新增 `pin_strategy_contracts` 锁定策略合约、WS `quote_mode`/断线缺口持久化与 `compute_ws_dual_leg_freshness`，`research_archive.LowFreqMetadataCache` 按盘前/盘后隔离低频字段（防盘后泄露盘中），`simulate_peripheral_tiered_sampling` 提供仅针对外围池（`SPX` 与持仓除外）的 10m/15m 离线降频评估。
- **零联网重算结果与预算现状（2026-12-13）**：`spx_integrity_report_2026-12-13.json` 确认 `73` 交易日中 `72` 日完整、`1` 日部分缺失（`2026-10-01` 缺 6 桶，`10 units` 可补齐），`231` 候选（136 Put / 95 Call）分布于 `56` 日且 `231/231` 过筛；`spx_exit_quote_plan_2026-12-13.json` 覆盖 `50` 个有 1m K 线日（显式拒拆 `6` 个仅 5m 日），去重后单持仓串行试算需 `1,957` 退出 units（首笔试点 `2026-08-31` 20m 持有仅 `40` units）；`next_stage_quota_plan_2026-12-13.json` 基于 `67,732` 余额测得研究净空间 `29,552`、`SPX` 试点已用 `2,446`（余 `554`），当前归档增量缺口仅 `10 units`。

### 2026-12-13 · ADR-014 · 归档时点、未决持仓与按需补采

依据 `review/review-2026-12-13-093847-acd5489.md`。保留策略 Alpha、资金上限、四本独立影子账本、原有退出与费用规则。以下约束适用于研究数据与回放。

1. **行情证据**。事后 PIT 响应按请求时点精确匹配，仅在 0 至 15 秒鲜度内使用。下载时间留作审计。实收行情同时受原始时间与接收时间约束。历史重建不能晋升为实收证据。入场决策延迟只计算一次。
2. **连续回放**。分钟定时器从开仓后的下一整分钟检查。该路径首个缺价会暂停并保留风险敞口，禁止跨日继续盯旧 0DTE。成功强平与未决持仓互斥。5m 缓存不拆分成分钟线。候选筛选、成本情景估计和实际模拟结果分别报告。
3. **配额与恢复**。Heatmap 缺口按日历、连续时间窗及参数单独领取。退出补价每次重放，只查询第一个实际阻塞时点缺的腿，入场与退出共用相同时点合约的领取键。SQLite 同事务领取与预留，同事务确认与保存页进度。传输结果不明保留预留，缺少可核验证据时暂停。未知权限或余额不发付费请求。
4. **在线旁路**。SPX 逐腿保存 REST 盘口，复用现有 WS 保护持仓并区分订阅回执。异步归档故障降级，恢复后记录缺口。Flow 缺少可信事件时间的记录隔离，未知首次可见时间不得回填为成交时间。
5. **验收范围**。通过离线测试与历史副本核对后仍须做在线前向对照。未完成的回放不可作为扣费后期望值或 `strategy_eval_gate.py` 放行证据。ADR-013 中的余额、退出预算和可补性均为当时的估计。

### 2026-12-13 · ADR-015 · SPX 组合报价、Flow 修订与离线退出对照

采纳 Junkman V4 中可独立验证的部分。四本影子账、资金上限、费用、Alpha 和晋级条件维持原值。没有新增订阅、自动补采、自动调仓或订单通道。

1. **SPX 信用价差。** 两腿入场与退出时间差分别限 2 秒、5 秒，历史回放仍逐腿禁止未来报价。旧式单一时间戳只沿用原兼容路径。原始平仓借方须在零至宽度加 0.05 点之间，边界包含，滑点另计。0.05 是本地复核容差。超宽可能是实际流动性风险，保留异常值、持仓和独立现货检查，不截断损失。重取失败要求人工复核。到时退出可使用有效的零长腿 Bid。
2. **Flow 修订。** 区分本地版本号和上游修订号，先按可见时刻选有效版本，再过滤金额。撤单扣回一次，低序号不能复活旧贡献。缺序号的普通记录按可见顺序处理，缺序号的撤销优先。历史补采持续隔离。WS 只撤回当前会话能定位的贡献，不改既往快照或影子成交。市场环境和拆单统计仅供观察，未知值不投票。
3. **预登记实验 flow-main-o2-15-04-v1。** 只增加峰值 +15% 后的 +4% 退出保护。A 按当前默认配置，B 在 A 尚未退出且允许触发时按当时 Bid 退出。两组入场、数量、成本相同，保持原有宽点差暂停和强平优先级。以 MAIN 的实际盯市链为准，90 秒为一分钟盯市的研究容差。核验完整链及 A 的每次判断、结束时点、价格、原因、净损益。按日比较净收益差、两组每张额外扣 10 美元后的结果，列出排除样本。相同额外费用会在配对差额中抵消。仅衡量固定入场的退出效果，资金再利用需另做独立路径模拟。
4. **影子健康观察。** 按美东复盘日结束与当前时刻的较早者减 5 分钟取已平样本。最近 10 笔中至少 5 笔，PF 低于 0.60 标 RED，低于 0.85 或胜率低于 35% 标 WATCH。当前没有经验证的右偏策略豁免。告警或升级后至少 8 笔新样本，在新样本最近至多 10 笔中 PF 至少 1.30 且胜率至少 52% 才记录恢复。无亏有盈视为无穷，盈亏皆零的 PF 未定义。窗口和告警单列，不调整风险或触发提案。
5. **晋级。** 历史峰值只参与假设形成。独立前向样本、至少 60 个有已实现损益的交易日、扣费后正期望、压力测试以及原有 strategy_eval_gate.py 全部关卡仍需验证。研究输出不能据此自动晋级。

### 2026-12-13 · ADR-016 · SPX 上午三路径预测（研究观察 V1）

1. **范围与隔离**。参考多路径图的展示方式，独立定义可复现的启发式规则。仅观察 SPX，不引入 SPY、缺失的成交量、全链敞口、Flow 或推测的期权成交。四套策略、风控、资金、账本和通知不读取预测。监控复用归档队列，预测异常不得阻断原逻辑。
2. **信息截点**。美东交易日 10:05，使用从 09:30 起七根完整五分钟 SPX OHLC 和 09:30、10:00 起始的两桶已完成 SPX 热图。仅看当天到期可见节点，缺格未知。历史以首版重建，真实延迟未知的历史桶在桶末才可见。盘中仅在 [10:05, 10:08) 且已拿到热图和行情时生成，以日期和版本作为归档键。前向只读首版及真实收到的已结束标签，禁止事后回填预测。两组分别汇总。
3. **冻结规则**。以最后收盘为锚，七根收盘算术均值为均值基准，七根高低差中位数为单位 U。可见节点净 GEX 除以绝对值之和为 D。用收盘相对均值和首开偏移确定方向分，D 加其半小时变化的四分之一影响扩展与震荡排序。上下路径按 ±[0.7, 1.35, 1.05, 1.85, 2.25] U 取值。震荡路径参考锚点一 U 内绝对 GEX 最大节点，无则参考均值，中心偏移截在 ±0.8 U。排序权重未经校准。半 U 上下界用于收盘情景切换提示，回放期间原始排序、目标与边界不变。换公式或调参必须另起版本并保留原记录。
4. **评分**。10:30、11:00、11:30、12:00、12:30 ET 计算五个收盘价相对目标的 MAE，缺任一点不纳入整日评分。首选覆盖定义为首选 MAE ≤ U。任一路覆盖取三条中最小 MAE ≤ U。首选最接近含并列。逐根跟踪按检查点间线性插值单独计算。等权逐日比较价格不变、开盘均值两个基准。SPX 缺可靠成交量，不显示 VWAP 或概率校准结论。
5. **后续验证**。历史重建属于开发样本。前向先观察五个有效交易日的采集质量，再以 20–30 个有效日作初步误差诊断，保留缺失记录与版本边界。上述观察期不替代独立样本、扣费后正期望及 `strategy_eval_gate.py`。路径覆盖率不能用于推断交易胜率。

### 2026-12-14 · ADR-017 · Flow MAIN 正股衰竭影子观察与日内资金复用（FIC-01 至 FIC-07 修订）

1. **实验边界**。`flow-gex-ict-1.2` 取代未上线的 1.1 方案。只在 Flow MAIN 本地做对照，F1 不参加。选择记录 `ict_shadow_signal`，保留至原始退出为止的同一合约报价链，既不提前平 MAIN，也不另开报价订阅。牺牲提前释放资金的效果，换取同入场、同数量、同成本的前向比较。此阶段无法推断再投资收益，不连接券商。
2. **资本和换手**。MAIN 每个 ET 日最多 10 笔，同时 5 仓。扣除当日已实现净亏损后的资金上限为 `max(0, 7500 + min(0, realized))`，总占用含入场费。跨版本、跨日延迟退出按 `closed_at` 转 ET 归属，净损益 ≤ −$500 或平仓时间无效时暂停新仓。风险门禁在开仓事务中重验。若实际退出原因以 `ICT_` 开头，同日同标的同向冷却 20 分钟，单纯打标不冷却。保留原单笔预算、入场质量、去重、同向互斥、截止时刻和 F1 规则。日损门禁不计持仓浮亏，不保证最终日亏上界。
3. **信号**。取本标的当日 RTH 内 25 根连续、完整、无重复的 1m OHLC，按 ET 整五分钟聚合 A–E，D、E 均从开仓后开始。M 为 C 收盘价的 0.20% 与五根高低差中位数的较大值。窗口总跨度及反转推进均须 ≥ M。Call 的 SWEEP 要求 D 高点超过 A–C 最高点至少 0.1M，收回该点下方，E 收阴且收破 D 低点，推进为 D 高点减 E 收盘。STRUCTURE 要求 A、B、C 收盘递增，B、C 收阳，D、E 收阴，C、D、E 收盘递减，E 收破 B 和 C 的最低点，推进为 C 收盘减 E 收盘。Put 镜像。上述幅度仅为预先冻结的降噪假设。
4. **时效和执行**。只用窗口结束 ≤ 数据接收 < 期权报价 ≤ 决策时间 ≤ 窗口结束 + 120 秒的首个有效盯市时点。宽点差暂停、原有强平、到期、时间、移动和双确认止损优先。假设退出须有双边报价且相对中价价差 ≤ 15%，成交按 Bid，佣金每张每边 $0.65。未确认信号不跨窗口沿用。仅发生故障的持仓跳过采样，观察失败不影响原有退出。
5. **数据和预算**。2026-12-14 一次授权探针，NVDA 2026-12-11 09:20–09:40 ET、limit 20 返回 HTTP 400 VALIDATION_ERROR，要求 from 为 YYYY-MM-DD。两次 discover 余额差为 0，未核实盘前覆盖和成功请求权重。默认禁用正股 REST。显式 `--ict-shadow-rest` 需 watch 和研究归档，仅为首次符合条件的标的抽样一页当日数据，每标的每 ET 日最多一次。常规盯市和扫描优先，最早 09:55 ET，下一次盯市赶不上信号时限则跳过。共用 8 秒取数预算。按每页上限 500 根、每 20 根 1 unit 的本地估算，SQLite 以 ET 日和标的为唯一键在请求前原子预扣 25，失败不退。每日最多 50 个预算单位、2 次尝试，重启或缺响应头不重置。余额需在预扣后仍 ≥ 15,000。游标、总数大于返回量、整页缺目标窗口、日期越界、400 或 422 均触发当日暂停，不追页。404 仅屏蔽该标的，账户错误与 429 停止本轮，复用共享冷却。此方案偏向早盘仓位，观察不能外推为全日表现。
6. **版本和取证**。positions 新增 `strategy_version`、`session_entry_seq`、`ict_enabled`，旧记录保留原值，缺版本按 v1 处理。schema 2 的 `flow_exit_observation` 记录当轮开关、序号、窗口、接收时刻、状态和影子信号。DISABLED、NO_PERMISSION、QUOTA_GUARD、NOT_ELIGIBLE、UNAVAILABLE、URGENT_BLOCKED 分别标记停用、无权限、额度阻断、时间不足、取数故障和持仓异常。另区分 PENDING、SCHEDULE_BLOCKED、ALREADY_SAMPLED、TRUNCATED、WINDOW_REJECTED、UNSUPPORTED、EXPIRED、READY。缺窗不能视为负信号。
7. **评估**。O2 的 `flow-main-o2-15-04-ict-v2` 与 ADR-015 的 v1 分开重演。O2 单独估计 +15%/+4% 保护的差异。另按第一笔可执行 ICT 信号计算与原基线的净差，断链或原平仓无法重现则剔除，按数据覆盖、启用状态、前五笔与新增笔数分层。未来资金复用需独立逐时模拟。至少 60 个有已实现损益的独立前向交易日、扣费后正期望、压力情景及 `strategy_eval_gate.py` 全部门禁仍是晋级前提。

### 2026-12-14 · ADR-018 · 盘中原生行情复用与历史价格补缺分离

- 目标为减少历史价格 REST 支出，保护正在盯市的四本独立影子账本。SPX Heatmap 仍限原生 SPX。策略 Alpha、仓位上限、手续费与退出规则保持不变。
- Pulse 的原生 SPX WS 采样在 5 秒循环中落盘，行情回调不等待外部数据源。监控只接受决策前已落盘、开盘至截止连续、每分钟覆盖 60 个不同秒且最大延迟不超过 2 秒的同日原生数据，桶结束后最多 60 秒内复用。按整段选择来源。每秒有样本不保证涵盖全部逐笔，记录来源以便比较。覆盖不足走原实时接口，无法确认有效行情时阻止新仓并保留持仓告警。
- Pulse 现货新入场和微结构使用 15 秒鲜度，入场最近 7 根已完成分钟线需连续，持仓标的检查沿用原有独立限制。QQQ 断流不触发 REST 价格补缺。真实命中率、延迟分位数和费用节约须按实际运行核对。
- 单独历史价格视图使用原始缓存优先、可选盘后 Alpaca SIP 的规则，拒绝未来分钟、冲突覆盖和代理指数。外部迟到修复不改变当时已见数据。Pass-1 只验证本地原生价格归档，缺失保持部分覆盖。新增来源不提供自动策略晋级依据。

### 2026-12-15 · ADR-019 · SPX 盘中滚动路径预测 V2（严格因果滚动重锚与 60fps 交互回放）

- **范围与隔离**：独立研究/观察版本 `spx_forecast_v2`（`spx_forecast_v2.py`），完整保留 `V1`（`ADR-016`、`spx_forecast.py`、`GET /api/forecast` 及 `state/research/spx_forecast_v1.*`）不变。零策略/账本/风控/券商/Discord 耦合；零新增 Nightwatch REST/WS 请求；严格只用 `SPX` 0DTE Heatmap 与已完成 `SPX` 5m K 线（禁 `SPY` 折算或伪造 VWAP，缺失格记未知）。
- **锚点窗口与半日市截断**：默认美东 `10:05–12:25 ET` 每 5 分钟一帧（`ANCHOR_START_HM=(10,5)`、`ANCHOR_END_HM=(12,25)`，按 `market_calendar.nyse_close_hm(d)` 自动截断 `< 收盘时刻`），`GRACE = 3m`；归档键 `spx_forecast_v2:{ds}:{HHMM}`，读取侧仅采纳 `version == 1`。单帧缺桶/迟到/乱序/退化仅将当帧标 `status="SKIPPED"` 及 `unavailable_reason`，绝不顺延旧热图或借用未来 K 线。
- **冻结特征、路径与通道公式（运行回放前冻结，严禁事后调参）**：
  1. `unit`：截至锚点 `t_k` 最近至多 14 根（至少 7 根）已完成 5m K 线高低差中位数（`unit > 0`）；`intraday_mean`：当日 `09:30 ET` 起至 `t_k` 所有已完成 5m K 线收盘算术均值。
  2. 可见 GEX：`balance`（`D`）为 `t_k - 5m` 桶可见 0DTE 节点净值除以绝对值总和；`change`（`ΔD`）为与 `t_k - 35m` 共有节点平衡变化，当两侧共有绝对 GEX 覆盖率最小值 `< 0.80` 时置 `change = 0.0` 且标 `gex_30m_degraded = true`。
  3. 排序倾向：`drift_mean = (price - intraday_mean) / unit`，`open_drift = (price - open_0930) / (4*unit)`，`recent_3 = (price - close[-4]) / (2*unit)`；`bias = clamp(-1, 1, 0.55*drift_mean + 0.25*open_drift + 0.35*recent_3)`，`rotation = balance + (0 if gex_30m_degraded else 0.25*change)`。
  4. `pivot`：距离 `price` `1.5*unit` 内绝对 GEX 最大可见节点（等值取较低行权价），无则 `intraday_mean`；`pull = clamp(-0.8, 0.8, (pivot - price) / unit)`。
  5. 原始权重（单路下限 `>= 0.05` 后归一化为总和 `1.0`，非概率校准）：`up = 1.0 + 0.55*bias - 0.20*rotation`、`range = 1.40 - 0.55*|bias| + 0.35*rotation`、`down = 1.0 - 0.55*bias - 0.20*rotation`。
  6. 前瞻步长与置信通道：`HORIZON_STEPS = (1, 2, 3, 6, 9, 12)`（`+5m/+10m/+15m/+30m/+45m/+60m`，超当日收盘置 `null`）；`vol_scale = clamp(0.75, 1.25, 1.0 - 0.20*balance)`；`up` 偏移 `(0.28, 0.52, 0.72, 1.20, 1.55, 1.90) * vol_scale`（`down` 取负），`range` 偏移 `(0.30*pull, 0.55*pull+0.14, 0.75*pull-0.16, 0.90*pull+0.18, 0.95*pull-0.12, pull)`；半宽 `hw(h) = unit * 0.42 * sqrt(h / 3.0) * vol_scale`（`band_low = target - hw`、`band_high = target + hw`）；`reference_box` 标 `"kind": "OBSERVATION_ONLY"`。
- **防作弊评分口径**：`replay` 与 `forward` 严格分离；对 `SCORE_HORIZONS = (3, 6, 12)`（`+15m / +30m / +60m`）分别仅在对应目标 K 线真实完成可见时配对计分（Top MAE、Any MAE、Band 命中率、方向命中率），并输出 `flip_rate` 与 2 帧内回翻 `whipsaw_count`；同样本对比 `flat`、`intraday_mean` 与重叠时段（`10:05–12:30 ET`）的 `v1_fixed` 基线，明确声明不可用于实盘策略晋级。
- **R2 修订（延伸至收盘动态推演与全天覆盖，冻结后运行回放）**：
  1. **锚点窗口与区间划分**：`ANCHOR_START_HM = (10, 5)`，按可用完整实盘/归档覆盖自动选择终止线：`FULL_DAY_1600`（实盘日及具备下午 SPX K 线与 `pulse_gex_live` 覆盖日：`10:05–15:55 ET` 共 71 帧，下午被动复用零配额 `pulse_gex_live` `snapshot_at <= anchor_et`）、`HALF_DAY_1300`（半日市：`10:05–12:55 ET`）或 `MORNING_ARCHIVE_1300`（`08/31–12/11` 仅含上午归档日：`10:05–12:55 ET` 共 35 帧）；所有帧从当前锚点 `t_k` 严格向当日 `horizon_end_et` 延伸（不再固定截断 +60m）。
  2. **动态延伸至收盘的 $\sqrt{\tau}$ 偏移与渐进结构波**：令 `rem_steps = (horizon_end_et - t_k) // 5m`（`>= 1`），`horizon_steps` 由 `[s for s in (1,2,3,6,9,12) if s <= rem_steps]` 并入每 30m 节点 `(18, 24, ... < rem_steps)` 并在 `rem_steps` 收口；对每步 `s` 令 `frac = s / rem_steps`、`tau_h = s / 12.0`、`amp(s) = 1.90 * sqrt(tau_h) * vol_scale`、`wave(frac) = 0.10 * sin(2*pi*frac) * (1 - 0.35*frac)`（`rem_steps >= 6` 时启用，否则为 `0`），`up` 取 `+amp*(1-wave)`、`down` 取负、`range` 取 `pull*(1 - exp(-s/4.0)) + (0.18*sin(2.5*pi*frac)*(1-0.5*frac) if rem_steps >= 4 else 0)`，半宽 `hw(s) = unit * 0.42 * sqrt(s / 3.0) * vol_scale`。
  3. **全天评分补充**：除 `+15m / +30m / +60m` 外新增 `"close"` 维度（直接检验每帧末尾延伸至 `horizon_end_et` 收盘目标的 MAE vs `flat` 与 `intraday_mean`）。

### 2026-12-15 · ADR-020 · SPX 尾盘观察研究 A 阶段（独立采样、质量核验与离线确定性回放）

- **ADR 编号说明**：`ADR-019` 保留给已暂停的 `SPX Forecast V2`；本决策记录 SPX 尾盘观察研究旁路首期（A 阶段）。
- **边界与零新增消费**：默认关闭（需于 LIVE Pulse 显式传入 `--tail-observe`）。严禁修改四套策略 Alpha/风控/仓位/账本、原有通知路由、分享站、`spx_forecast` 与 Pulse 正式 UI。不创建 Nightwatch 客户端，新增 REST 请求、WS 连接与订阅变更均为 0；禁从 `SPY`/`QQQ`/`ES` 折算 SPX，禁把收盘前价格反应宣称为官方交易所 MOC 失衡。
- **独立隔离通道与 T0-01..04 数据约束**：
  1. 在 `nightwatch_stream.py` 原始分发点保留极轻只读旁路 `on_tail_event`，不阻塞主锁与 WS 收包线程，完全不与 `AsyncArchiveTap` 或高频期权队列共享容量；分指数+控制（4096）、SPXW 报价（2048，同批按合约覆盖最新有效与最新无效状态且禁止回退旧值）、Flow 修订（2048）三路独立有界队列，队满/异常仅降级对应域并记录 `QUEUE_DROP` 与精确计账守恒（`received = rejected + coalesced + dropped + pending + persisted`）。
  2. 独立持久化至 `state/research/spx_tail_observer.sqlite3`（WAL、`busy_timeout=1500`、批写与留存上限），记录连接/切标/切历史模式代次 `connection_epoch`，保留外层与内层 `quote_mode`、合约确认状态、`event_at <= received_at <= available_at` 及 `supplier_visible_at`；Flow 忽略外层 `ticker='SPX'` 索引标签，严格校验 `SPXW` 当日 PM 到期、显式 `occurred_at` 与截止时刻撤销重建。
  3. 分钟三层分离展示：`OBSERVED_ONLY`（样本 OHLC、独立源秒数、最大间隙、最大延迟与翻面次数）、`VERIFIED_MINUTE`（须满 60 个不同源秒、`max_delay <= 2000ms`、单连接代次且无重叠缺口/丢包）及 `UNAVAILABLE`（绝不填成中性）；`15:51:00` 不混入 `[15:50, 15:51)`，`15:55` 首笔独立采自 `[T, T+3s)`、`delay <= 2s` 合格首点，`16:01` 对账标注“最后可见 SPX”。
- **独立调度与离线复现**：独立单写入者与事件时钟严格按 `[T, T+3s)` 签发冻结（`max_seq` 与 `issued_at` 截断批抽排、超时取消标志 `cancel_ev` 与真实冻结时刻越窗 `MISSED` 核验；`CP_50` 统一严格 `available_at < T` / `supplier_visible_at < T` 对齐参考指数、`FlowStateReducer` `_pre50` 影子与预备 Flow 缺口，同时保留独立标明 `observation_at_utc` 与 `spot_cutoff_utc` 的签发时跨式报价；写库前通过 `dep_ctrl_seq` 维持单通道因果隔离与控制失败整段依赖回滚；同日进程重启从 SQLite 全量水合 Flow/指数/缺口/已签发快照与持久化水线并落盘不可变 `PROCESS_RESTART` / `PROCESS_CRASH_RESTART` 缺口；`domain_gaps` 仅追加不可变分段（`INSERT OR IGNORE`），严禁 `ON CONFLICT DO UPDATE` 改写历史窗口；`freeze_to_persist_ms` 在 SQLite 提交落盘后由单调钟实测且不入摘要）；近价不跨档跨式对选定 ATM 双腿逐一强制缺口后重清验证（无关合约刷新不可解除缺口）；离线 `--replay` 在同一只读事务内按域流式合并有序游标并严格区分 `LIVE_DIGEST_MATCHED` / `LIVE_DIGEST_MISMATCH` / `RECONSTRUCTED_NO_LIVE_SNAPSHOT`、单次每域 `VERIFIED` / `UNKNOWN` / `MISMATCH` 守恒及 `missed_count`，旧 `index.sqlite3` `--diagnose-archive` 严格限定当日 `SPXW{YYMMDD}*` 合约前缀检索并对超量缺口截断如实输出 `UNKNOWN_HIGH_VOLUME`（`None`）。B/C 阶段方向基准、Flow 增强与可控 Discord 推送须待 A 阶段至少 5 个交易日纯运行质量核验后再另行立项审批。
- **A 阶段三轮复审补充**。同一时钟刻度内可能先冻结再收到行情。回放同时受可用时间、每域已提交序号和冻结时已知缺口分段约束。旧快照没有缺口清单时沿用时间筛选。冻结直接调用和调度调用均用写线程的时钟复核窗口。指数和 Flow 拒绝显式非实时模式，撤销不能使用未来事件时间。报价恢复按合约源时间核验，分钟延迟门槛在显示舍入前判断。Flow 断连不清行情订阅，旧连接 ACK 不得重建确认。跨日先结清上一运行再写新会话，离线逐运行、逐域核对已落盘行数。以上仅修正采样和验收，保留既有研究阈值与五日观察要求。

### 2026-12-15 · ADR-021 · SPX 尾盘观察 B 阶段（方向基准与 A/V 实验）与 C 阶段（独立票表与无回退 Discord 投递）

- **定位与严格边界**：在完整保留 A 阶段全部因果、隔离开关（`--tail-observe` / `--tail-discord` 默认关闭）及零改动四策略账本/Forecast/Share 的前提下，推进纯研究方向评估与独立 Discord「尾盘bot」推送；**零新增 Nightwatch REST 请求、零新增 WS 连接或订阅、零模拟/实盘下单**。
- **B 阶段纯计算与盘中实验（`tail_stage_bc.py`）**：
  1. **分钟基准与 `T1-02` 无泄漏配对增量**：仅当 `verified_minute == True` 时按 `|C-O|/(H-L) >= 0.5`（零振幅记 `NEUTRAL`）赋予 `BULL` / `BEAR` / `NEUTRAL` 基准，未认证分钟一律保留 `UNAVAILABLE`（`observed_hint` 单列展示，绝不混淆）；`CP_55` 时段假设严格要求 `CP_51` 有效、完整 `m54` 越过 `m50` 极值及 `first_tick_55` 严格超越 `m54` 实体中点；`CP_56` 独立验证完整 `m55` 而不覆写 `CP_55`；`CP_61` 仅对有效最后可见 SPX 做方向标签对账；`evaluate_multi_day_sessions` (`--evaluate`) 对 `50→51` 与 `51→55` 仅取共同有效日并以**后次签发同一参考价**对比共同终值，杜绝等待期间行情误算作复核增量。
  2. **盘中 `[C-30m, C-10m)` A/V 反转观察实验**：`AVReversalTracker` 严格执行 150s 回看、至少 6 独立源时刻、跨度 ≥75s、前段 ≥15s、回撤 ≥max(3pt, 上冲×50%)、拐点在首次满意时刻冻结并用 `(日期, 版本, 方向, 拐点)` 去重、断连/换代/重连清空窗口；重越拐点仅追加 `REVERSAL_INVALIDATED` 事件不删历史，跨 15:50 ET 只跟踪失效，绝不覆盖定时检查点；支持离线 `+1m / +3m / +5m` Flow 同向增量（`evaluate_av_flow_increment`）与同源连续报价路径多规则退出对照（`compare_option_exit_rules`，含 `sell1_keep2`/`sell2_keep1` 取整与缺报价 `UNEVALUATED`）。
- **C 阶段冻结独立票表与无回退 Discord 投递（`tail_discord.py` / `discord_notifier.py` / `spx_pulse_desk.py`）**：
  1. **被动 GEX 旁路与冻结票表 (`tail_votes_c1`)**：`spx_pulse_desk.py` 仅在 `SPX` 已有周期收到新鲜 `dealer_gex_live` 数据时无阻塞送入 `ingest_gex_snapshot`（HTTP 304 与缺 `generated_at_utc` 均拒）；`CP_50` 严格校验 `available_at < T`；独立票 `structure_vote`（±30）、`flow_vote`（±25，须 `$50k` 且占比 ≥60%）、`gex_key_level_vote`（±20）与 `negative_gamma_amplifier`（±10，**仅在基础方向非零时强化，绝不单独发起方向**）缺关键组件保留 `None`（`UNAVAILABLE_INCOMPLETE_VOTES`），净差门槛 `21`。
  2. **严格无回退「尾盘bot」路由与事务 Outbox**：`discord_notifier.py` 注册 `tail -> ("DISCORD_TAIL_WEBHOOK_URL",)` 单元素元组（绝不回退 `DISCORD_SPX_WEBHOOK_URL`）与 `tail_card` / `tail_reversal` / `tail_report` 类型；实盘冻结 `CP_51 / CP_55 / CP_61`（与可选 `--tail-discord-reversals` / 收盘总结 `--auto-exit-close`）在同一 SQLite 事务写入 `tail_outbox`，由独立后台线程 `TailDiscordDispatcher` 遵循过窗过期丢弃（`EXPIRED_SKIPPED`）、`HTTP 429 Retry-After` 退避及超时置 `UNCERTAIN`（防跨网盲目重发）；回放/评估路径零发送。

### 2026-12-16 · ADR-022 · SPX 尾盘接收完整性与波动筛选观察卡

- **采样**。同一次接收的完整 WS 文本按序交付，保留该批接收时间，及时回复 Ping，繁忙连接也发心跳。按请求号与合约集合累计分批确认，撤订或重订使旧确认失效。尾盘队列按控制及冻结边界、连接代次、合约合并等候中的最新状态，无效更新覆盖旧有效值。真实丢弃仍记录缺口。尾盘库默认容量保护阈值从 256 MiB 提至 4 GiB，沿用 14 日清理窗口，超限按原有降级路径处理，保留期内不拆删行情与检查点。已有稀疏数据不插值、不补造秒线。
- **仅展示候选**。只读冻结快照，沿用 ADR-020/021 的完整分钟、独立票表与已确认实时报价，不改变原有基准、四策略参数、资金或推送节奏。仅检查收盘前 9 分钟和 5 分钟。要求完整分钟（60 个不同源秒、单代次、无缺口、延迟最多 2 秒）、基准有方向、独立评分同向且分差至少 21，期权成交或 GEX 关键位至少一项同向。首个检查点若与上一分钟基准冲突则放弃。后一个还要求前段有效、突破极值及首笔延续成立。收盘后不推荐合约。
- **预先固定的波动筛选**。平值跨式须同步合格，方向向上取最近可见合格虚值 Call，向下取 Put，仅限当日 SPXW，不假定相邻档完整，不越级追更远档。设方向符号为 d（多 +1，空 −1），现货 S、行权价 K、卖价 A。未计费到期回本点为 K + d×A。仅当 |K−S| + A ≤ 刚结束的完整分钟高低差且 d×(S−分钟开收均值) > 0 时展示。权利金按卖价乘 [Cboe SPXW 合约乘数 100](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications/) 估算，可能全部损失。收回实体中点则放弃。所用 SPX、平值两腿和候选报价最早源时刻加 2 秒为截止，实际发送前含 429 重试过时改发观望，保留原去重键。仅提供快照，不持续监控其后价格或自动撤回消息。
- **验证边界**。振幅用于比较回本距离，不估计胜率。此规则未经样本外盈利验证，不能把方向吻合当作期权收益。后续须按原始可见性、成交成本、完整报价路径与反事实对照走评估门。无新增 REST、订阅、实盘或模拟成交。

### 2026-12-16 · ADR-023 · SPX Radar 冻结波动带与只读影子评估

- **用途**。只读，不参与开平仓、仓位或晋级。复用 Pulse 原生实时 SPX 和已确认 SPXW 当日 PM 双边报价。09:35 与 12:00 ET 固定，另存 09:35、10:00 至 15:30 每半小时滚动版，手动版独立。正常日按 ET 日历，早收日跳过，盘前缺恒定七日 IV 暂不生成。默认不加 REST、WS 或订阅。切标、缺包、错过窗口不补造。固定午间失败沿用带早盘标签的有效版本，滚动不沿用过档版本。
- **先验参数 radar_v1**。原始事件、接收、可见时刻均不得穿越锚点。现货、报价年龄 ≤60s，源时差 ≤15s，平值两腿同步差 ≤2s，点差 ≤max(0.30, 20%×bid)，最近可见共同 K 距离 ≤5 点，期权平价推导 F=K+Cmid−Pmid，|F−S|≤25。按较新一腿时刻复用 Pulse U 型期限和 Black-76，取同 K 双腿 IV 中位数，核验反价。以同一剩余方差转换 σ=iv_raw×√(τ_raw/τ_clock)，τ_clock=(0.78m/390+0.045)/252，m 为余下分钟。ACT/365F 使用 m/(365×1440)，相同时钟不重复换算。B=Aσ√(2/π)/√252，全日半宽不二次衰减。实际跨式中价和另列。禁止将旧 skew_history 分钟值当成实时锚点。
- **事件**。从实际发布后、同档内的实测价格判触轨。连续两根完整分钟同侧收在轨外才确认突破，60 个源秒、最大延迟 2 秒、同连接、无缺口。缺采记未知。入轨后的首次完整分钟收回仅作研究。按版本与实际可见时间回放，不覆盖首版。
- **评估**。收盘标签为合格 15:59 分钟收盘代理，滚动仅用 15:30 版本。共同有效日与锚点、固定 ±0.5% 基线比较，最近边界为事后统计。Vertical 检查短腿到对应轨距离和不利突破，T3 对照方向侧已触及或越轨的追价过滤、持仓同侧触轨后首个完整分钟收回的退出。仅在当时真实可见且完整报价证据下按下一笔 Bid 减 0.05 点、原始入场及双边费用核算。GEX/Flow 仅市场背景。5/20/60 有效日检查质量、描述、复核，任何变更仍须独立样本外评估及 strategy_eval_gate。

### 2026-12-17 ET · ADR-024 · Flow 开仓时间与 DTE 配对过滤（flow-entry-abcd-v1）

- **冻结假设**。2026-12-16 ET 及以前为探索样本，2026-12-17 ET 开仓起为前向观察。只读 Flow MAIN，按开仓时刻（America/New_York）和开仓自然日 DTE 分组。A 保留 2–45 天，B 仅过滤 09:45 前的 2–14 天，C 全天只留 15–45 天，D 全天限 09:45 起开仓。09:45:00 整属于后一段。不加节流或调整权重。
- **对照**。只做原账本已实现交易删选，保留原数量、进出价及双边费用。跳过的交易收益为零，不推断释放资金能否补位或改变后续风控。按平仓 ET 日配对，对照日全过滤记零，期望和胜率仅以保留笔数为分母。按平仓时序算已实现回撤，额外压力每张 $10，另列去掉最大一笔、两笔盈利后净额。按版本隔离，历史混合只作复现。
- **数据与晋级**。开平仓时间、DTE、数量、净额须可核对。历史账本缺报价时间或时间错位时标注取证不足，单列严格子集。前向仅采纳显式版本、开平仓报价不晚于决策且分别不超过 15/120 秒的记录。历史仓延迟退出不转入前向。按版本累计 5/20/60 个独立有效平仓日检查质量、观察与评估。仅研究，不自动晋级。需另行验证资金复用及真实 Walk-Forward 样本外、成本压力和 strategy_eval_gate 全部门禁，人工批准后才能改 MAIN。零新增网络请求，无新账本或调度。

### 2026-12-18 ET · ADR-025 · S 级剩余四项只读对照（s-tier-v1）

- 12 月 18 日 ET 起按开仓日分前向，之前仅探索。沿用 ADR-024 的原交易配对、费用与压力口径。GEX 买方 A 原样，B 评分 ≥80，C 排除个股当日到期真空挤压，D 同时满足 B/C，E 评分 ≥80 且至少 1 DTE。指数沿用引擎分类。Flow MAIN 按策略版本分开，在 2–45 DTE 内比较 A 原样、B 跳过无序 Call、C 跳过无序 Put、D 跳过全部无序。未知结构单列，方向只取入场权利类型，亏损标签不参与筛选。
- 平仓日收集全部盈亏单的报价证据。Pulse 由入场 Ask 和入场后每笔可见 Bid 单向更新现有连续锁利线，首次跌至有效锁利线观察退出。GEX 以现有初始权利金止损线的首次触发做独立对照。只统计同日、未分批、有完整入场后至模拟退出前证据的路径，下一笔不同源时间且在触发可见后生成的有效 Bid 扣原双边费用，须早于原退出。源至接收 ≤15 秒，价差 ≤15%，接收间隔 Pulse ≤15 秒、GEX ≤90 秒。断档、缺证据、倒序、修订不推算收益。同源同价去重，Pulse 修订路径另列首版触发诊断，不计盈亏。另记原止损线与退出价偏离，不能归因于执行滑点。
- 每日仅回放目标日退出，避免重复扫描历史高频归档。入场对照累计分期。所有结果禁止自动晋级，不写交易账本，不调行情接口，不改变原退出。资金复用、逐时路径与 60 日真实样本外门禁需另验。

### 2026-12-18 ET · ADR-026 · 持仓报价校验与故障恢复

- SPX 影子价差原轮询时刻优先使用 REST。仅从本机 Pulse 读取实时当日 SPXW 完整双腿，源时刻 ≤ 接收时刻 ≤ 决策时刻，源龄 ≤15 秒，腿差 ≤5 秒，双边正数且未倒挂。相同源时刻的可执行价格冲突时阻断。WS 接管仍需通过原价差、单腿单调、开仓时间、退出及事务截止检查。禁止拼腿与未来报价。不增加上游请求或新增订阅。
- Flow MAIN 仅对 (0,250ms] 的时间超前做一次有界等候，重新读取时钟，不人为平移时间戳。混合批次先列 MAIN，盘中缺失重试仅限 MAIN，收盘保留全量缺失重试。原始接收时间和评估时间分开。F1 可能减少有效样本，版本前后覆盖率分开看。
- 故障及恢复按持仓在进程内跟踪，告警与退出解耦。相同上游可能同时停更或补发旧包，恢复以新鲜可评估报价为准。保留原止盈止损、成本、资金与订单边界。后续按前向覆盖率及成本后收益复核，不据单日回放晋级。

### 2026-12-18 ET · ADR-027 · 尾盘分钟展示分级

- 从冻结检查点只读派生等级，不写回基准、方向、证据摘要或历史账本。沿用 ADR-022 的 A 级完整分钟（60 源秒、最大延迟 ≤2 秒、单代次、无断档）。A 仍须通过原有全部合约条件。
- B 仅适用于因缺秒或延迟而未认证的观测分钟，至少 57 个不同源秒，最大间隔 ≤2 秒，最大接收延迟 ≤5 秒，首尾秒均有有效点位，单代次、无采集断档。仅显示原 observed_hint。其余为 C，Discord 不显示方向。B/C 均不晋级、不选合约，不改变任何独立反转或收益统计。
- 日终仅统计七个盘中观察窗，按第一段三个、第二段四个依次列出。覆盖率为源秒总数除以 420，收盘核对单列。历史预览用于验证展示，不据此调参。

### 2026-12-18 ET · ADR-028 · Strategy Research Lab V1 冻结

- 12/21 ET 开仓起为新研究前向观察，按版本及证据来源区分，之前仅探索。ADR-024/025 原分界不动。四引擎、F1 隔离、交易参数与实际记账不变。Hypothesis 为每个引擎开仓信号相对匹配时点的日均方向调整收益增量大于零。主窗口 15 分钟，5/30/60 为诊断。
- 决策后的下一完整 RTH 分钟开盘至第 h 分钟收盘。方向取 Call/Put 买方和 Put/Call 贷方各 +1/−1。对照在同日、同标的、同方向、同半小时开始，排除与真实路径相交的窗口。固定种子有放回 500 次，按交易日等权，对有配对的日差做日级 bootstrap。30/60 分钟无法在同半小时找到不相交起点，保留事件描述，不放宽对照。当前缓存 K 线只作事后标签，禁止作为当时信号输入或替代期权收益。未取得完整合约、报价和资金路径时不报告随机期权收益。
- 标准成本为每张每边个股/ETF $0.65、SPXW $1，价差两腿，另按每张每腿压力 $10，保留历史净额。组合按已平仓可核验持仓区间、方向及入场成本/价差风险观察，不净额抵销，不参与开平仓。
- 晋级需主账本和可追溯样本外分别至少 60 个交易日，至少三段且每段至少 10 日，开平都在测试窗；逐笔身份、净额、成本、版本、冻结参数和训练/测试日期核验。按引擎选型族对已评估变体去重，人工值只能提高试验数。历史遗漏、归属不明只允许诊断。所有结果仍需人工批准。

### 2026-12-18 ET · ADR-029 · SPX 点火观察与触发规则隔离

- 目标是保留早期提示，并能区分反向、无延续与先启动后衰竭。原正式四门评分、反转、共振 tier、Discord 共振游标、T3 影子策略和风险约束保持不变。独立的 `IGNITION` 事件只用于观察、展示和可选通知，不回流为独立投票。
- 预热采用正常观察加顺向净流与价格，或最新已完成分钟的订单净流与实体。确认跟随现有顺势状态。强势还需可用、已验证的同向微结构并排除冲突。缺证据不补造强势。每波使用标的、交易日、方向和首次时间标识，持久化升级与明确结束。新提醒按等级去重，独立线程严格投递到 Pulse 通道，默认关闭。
- 评价版本 `spx-ignition-v1`。交易日内从下一完整分钟开盘起按方向换算。主窗口 15 分钟，5、30 分钟仅观察。记 T 为固定下限和 1m ATR14 乘数的较大值。达到 T 且期末 ≥0.5T 为有效，触达后低于 0.5T 为衰竭，未触达且期末 ≤−T 为反向，其余为无延续。假点火率按反向和无延续之和计算，衰竭与缺样本另列。旧缓存只能用于事后诊断。新事件保存当时 ATR。
- 研究先冻结时间分界、门槛、变体和原始覆盖。30 秒决策的同输入对照包含缓冲区与最近 5 分钟已完成收盘位移、全量与采样参数四种组合。流覆盖未知，不能用评分配置反推数据完整性。可见性不足或仅一天可配对不得替换正式规则。先验研究建议为有效信号保留率至少 90%、同方向配对确认延迟中位数不超过 30 秒，并要求按日配对的假点火率差值 95% 区间上界小于零。以上仅作后续独立验证条件，现有数据全部用于探索。
- 策略晋级仍须遵守 ADR-028 的独立账本、成本、压力滑点、真实样本外数据和人工批准要求。方向标签不推导盈亏。回退时加 `--no-ignition` 并移除 `--ignition-discord`，保留原始事件和去重状态。

### 2026-12-18 ET · ADR-030 · SPX 点火观察默认开启

图表和本地记录默认开启，推送仍须单独选择。三级演示仅在浏览器中生成示意标记，独立于事件库、通知和 T3。

### 2026-12-18 ET · ADR-031 · 三级提醒跟随 Pulse 通知总开关

实时 --discord 默认包含三级点火，允许独立关闭。无流和演示模式保持静默。强势仅说明同向微结构证据，未设为交易触发条件。

### 2026-12-19 ET · ADR-032 · 自动优化闭环

- 独立本地研究任务只读四引擎，正式参数、信号、风控、账本、部署和分享站不由研究队列写入。盘后只补原生本地数据和免费权限内的 Alpaca 个股及 ETF 分钟线，禁止新增夜航社请求。补录只作为事后标签。
- 美东每周工作日最多 2 次 Codex 开发启动，周末最多 1 次。固定输入指纹、单写入者、保留失败变体。模型仅输出受约束的候选和测试，受信任的本地评估器独立执行，不能把模型自述当成通过。
- 首个收益实验类型是对原引擎已接受交易做入场过滤。每笔被略过的资金继续为基线保留，不替补新仓。两臂共享原引擎的成本、开平和风控路径。无法证明完整路径时只给描述性结果，不推导其他退出价格。独立前向记录从冻结后下一交易日开始，使用同一引擎版本的已封存输入，不回填过去。参数、评估器或正式版本改变须重新登记。
- 首次正式评估固定在冻结后第 90 个交易日收盘，连续三段各 30 个交易日。执行 ADR-028 所有门禁，候选每段至少 10 个有效平仓日，总计至少 60 日。基准和候选须有相同完整观察窗口。共同合格日含核实的零交易日，比较成本后与压力后日均增量。使用固定种子、连续 5 日循环分块、2000 次重采样，95% 区间下界须大于零，压力增量为正，最大回撤和尾部亏损不得恶化。证据不足不得晋级，正式评估不按日重复试到通过。
- 工程候选要求可复现、基线失败且修复通过、隔离回归验证和人工差异复核。通过后只提交审批。批准绑定编号、精确基线、变更和证据。正式合并、部署与回滚由人工在 Codex 对话中按授权执行。

### 2026-12-21 ET · ADR-033 · 两层无损研究归档、分块索引与严格缺口/断线语义

- **背景**：2026-12-14 至 12-21 的 6 个交易日内，旧版 `state/research/` 因逐合约微碎片（4,173 万 `.jsonl.gz` 文件、57.5% 仅 1 条记录、APFS 4KB 块放大）、逐条写入 `records` 4 索引（8,512 万行）、`QUEUE_DROP` 死循环（1.01 亿行 `archive_gaps`）与 `stream_health` 刷屏（116 万行）膨胀至约 280 GB（`index.sqlite3` 148 GB + `shards/` ~133 GB），导致磁盘告警。
- **架构决策（采纳 Codex 独立评审 `review/storage-optimization-codex-review-2026-12-21.md`）**：
  1. **保留全部逻辑来源独立与完整修订链**：禁止在未证明逐事件等价前合并 `pulse_option_quote` 与 `ws_option_quote` 或停写 `pulse_flow_ws`。所有高频行保留原始 `record_uid`、`record_key`、`version`、`revision_type`、`content_hash`、`event_at_utc`、`received_at_utc`、`metadata`、`payload` 及并列顺序。
  2. **双层存储**：高频流（`HIGH_FREQ_STREAM_DATASETS`）写入 Tier 1 无损分块（默认 Python 3.14 内置 `compression.zstd` `.jsonl.zst`，兼容可选 `parquet` 与旧 `jsonl.gz`），仅在 `shards`（`index_mode='chunk'`、`storage_format`、`min/max_received_at_utc`）和 `shard_tickers`（精确合约级时间边界与计数）维护索引，零逐条写入 `records`；版本链由按日 `session_versions/<date>.sqlite3`（`flock` + WAL + `last_shard_rowid` 崩溃追平）保障跨批次、重启、多进程单调一致。低频数据集保持 Tier 2 `records` + `shards` 不变。
  3. **缺口与连接健康加固**：`record_gap()` 增加显式 `lost_count`、窗口双向扩展（`MIN`/`MAX`）与累加语义，保留逐合约粒度；新增无损压缩 `archive_gap_chunks`（不桥接同分钟离散缺口）与无截断窗口重叠查询 `ResearchIndexReader.has_archive_gap_in_window()`（失败返回 `None` 强制 fail-closed）；`spx_pulse_desk.update_ws_status()` 改为状态变化立即记录 + 稳态 60 秒心跳；`query_stream_anomalies_window()` 增加窗口前最近状态继承（严格受 `cutoff_utc` 约束）。
  4. **异步缓冲与恢复**：`AsyncArchiveTap` 对高频批启用 `flush_interval_seconds=5.0` / `flush_batch_size=10000`（`flush()`/`close()` 立即唤醒，Tier 2 与状态事件立即刷盘）；`recover_orphans()` 按格式识别 `.tmp` 并校验恢复 `index_mode='chunk'` 分片；`ZstdError` 统一封装为 `ResearchArchiveError`。
  5. **迁移与部署红线**：当前磁盘余量不足（~3.5 GiB），禁止盘中删档或无恢复副本先删后验。须先释放非归档空间或挂载外置备份盘，并**先升级共享 `state/` 的独立部署实例（如 `work/optimization-release/`）**再切换主库。历史存量通过 `compact_research_archive.py --pilot-day` + `--verify-parity` 逐事件校验通过后再切换，旧文件标记 `SUPERSEDED` 延后清理。

### 2026-12-23 ET · ADR-034 · 资金路径、匹配随机对照与退出证据

- **目的**　在负期望基线上分离缩量减亏和筛选能力。只调整离线研究、自动研究任务筛选及归档。模拟账本、策略参数、订单权限和实盘额度不变。暂缓 Pulse T3 新策略开发，保留数据修复、观察与既有冻结记录。
- **资金与成本**　冻结实验先核对原账，留存原始净额与费用。按 Lab 标准重算，每腿每张每边 $0.65，SPXW、Vertical 与 Pulse 每边 $1，压力另扣每腿每张 $10。两臂各从 $5,000 开始，可用上限为 $5,000 与本臂当前权益较小者再减 $1,000。入场预留风险和开仓费，跳过仍锁定名额至原退出。净损益在平仓后入账并跨日结转。沿用 ADR-032 的同日、完整平仓和 0–5 秒报价要求，封存日缺失或不可行即停止并标证据不足，不能重置账户或择日补齐。Flow 零交易日要求每个五分钟桶有 flow_monitor 的 FLOW_SCAN，所有扫描 opened_main 为零且无对应的决策归档缺口。
- **正式门禁**　保留 ADR-032 固定 90 交易日、G0–G9、配对和尾部要求。对每天基线组合枚举同笔数、同总张数且入场风险总额相差不超过候选 10% 的子集，含原组合，不匹配持仓时长。单日枚举量超过 10,000 或有替代组合的入场日不足 10 天视为证据不足。日超额为候选减合格子集均值，无替代日为零。日均超额的五日循环分块 95% 区间下界须大于零。按天独立均匀抽取合格组合，固定种子 3401 共 9,999 轮，单侧 p = (累计净额不低于候选的次数 + 1) / 10,000，要求 ≤0.05。此项只作额外否决，不能代替跨日可交易路径、试验数校正或样本外验证。
- **Flow 探索**　沿用 ADR-024 的 2026-12-17 ET 起点，已观察窗口仅作回顾。限制当前版本 MAIN。基线按时序先剔除无法承担的入场，遵守原持仓数与日损限制，允许已核验的跨日持仓。主比较为中点相对价差 ≤3.5% 对基线，次比较为窄价差内排除无序，另列单独结构组及零交易。沿用 ADR-024 报价质量标准并披露超过 5 秒笔数。遇到跨窗口持仓、缺字段、异常报价、版本漂移、未结清或资金路径失效时阻断解释。禁止据此晋级。
- **证据采集**　保留 ADR-033 的双流版本链与 FIFO 顺序，额外有界容量优先保护持仓报价及决策、健康记录。可选退出观察仅用剩余 WS 名额，按当日 GEX 与 Pulse 已平仓合约恢复，止于平仓后 30 分 15 秒或收盘。仅额外订阅的报价不进入信号回调。离线检查固定时点后 15 秒内的第一条可见报价，须有心跳、确认、实时双边价格及时间证据，遇到缺口、修订或延迟不计有效。观察价不能视为成交或退出收益。

### 2026-12-24 ET · ADR-035 · Flow 离线观察的快照证据与储备检查

- 价差和 Contour 探索共用 `flow_spread_review.review_row` 与 `compare_arms`。每臂在每次平仓结算后复查 $1,000 储备，跌破即标记路径失效，包括最后一次退出。线上风险参数和冻结评估器不变。
- `flow-contour-v2` 仅供 Stage 1 观察。目标和镜像两侧均有观测行权价才判厚薄，空区间不触发厚路径 Call 过滤。无评分在 C1 保留，单列实值程度、价差和 DTE。F1 逐笔执行相同基础校验，独立描述，不参与资金重放。
- 缓存时间与七字段一致仅能支持推断匹配。核验本地同内容归档，排除已知晚到的 GEX 候选，披露未确认及同分类多解，分类冲突阻断解释。正式前向使用前须另行绑定决策快照身份、真实接收与决策时间，补齐可恢复归档和受信任评估器支持。保留 ADR-032、034 全部门禁，不追认历史数据。
- v2.1 收紧离线证据要求。价差、Contour MAIN 和 F1 均核对 OCC 合约身份及正平仓 Bid。缓存来源规范化后按白名单校验。`gex_buyer` 候选须有不晚于开仓的同内容接收凭证，缺索引或缺记录时排除。开仓时同桶存在不同归档内容即阻断该笔。独立来源缺凭证仅作未确认观察。候选核验次数含阻断交易，与成功选桶、资金入选笔数分列。

### 2026-12-24 ET · ADR-036 · 每日 Contour 观察与 Flow 决策凭证

- 现有 RSI 流程在生成提案后调用 Stage 1，结果只进入本地按日 Markdown 和 JSON。逐日区分开仓、平仓贡献、主账与副表。异常隔离，不改变主流程、候选、风控、费用或资金路径。
- Flow 复用现有请求和异步 FIFO，原始快照、入场和退出凭证使用独立的低频归档数据集，沿用持仓证据预留容量。按标的、桶、Flow 实际取得时间及内容指纹标识一次快照。内存复用同一凭证。交易凭证按账本仓位 ID 关联快照、版本、合约及原报价，分开保存交易所报价、批次接收、GEX 判断及账本决策时间。不新增行情读取、重试或等待。归档失败只影响研究证据。
- 只读验证分片完整性、版本、原始载荷、时序及账本一致性。已有绑定痕迹时禁止回退到历史推断。旧样本继续单列。保留 ADR-032 至 ADR-035 的前向要求。实际轮询和未轮询周期分开归档，缺失桶不造证，不自动确认零交易日。当前未启动 Stage 2，未登记或冻结任何试验。

### 2026-12-24 ET · ADR-037 · REST 引擎轮询提速与小版本分群

- **背景**：月末 API 额度充足，用户要求提高 REST 引擎的数据采集与持仓盯盘频率。保持 `Pulse T3`/WS、`order` 边界、风控上限、费用口径和历史数据只读语义不变。
- **轮询频率变更**：
  1. **Flow (`flow_monitor.py`)**：空仓每 `60s`（1 分钟）轮询 `/v1/flow/trades`；持仓每 `30s` 盯盘退出并维持每 `60s` 轮询 `/v1/flow/trades`（`last_flow_scan_at` 节流 `>=55s`）。`IctStockFeed.refresh` 同步按 `30s` 计算下次盯盘时刻。
  2. **GEX Buyer (`gex_buyer_monitor.py`)**：空仓保持 5 分钟已完成 Heatmap 桶扫描；持仓切至每 `30s`（`:25`/`:55`，对齐 `09:35:25 ET`）盯盘退出，且仅在 `due.minute % 5 == 0 and due.second == 25` 槽位执行 5 分钟扫描（避免 `:55` 重复扫描）。
  3. **SPX Vertical (`market_monitor.py`)**：空仓保持 5 分钟已完成 Heatmap 桶扫描；持仓切至每 `30s`（`:25`/`:55`）盯盘退出，且仅在 `due.minute % 5 == 0 and due.second == 25` 槽位执行 5 分钟完整评估。保持 `MARK_1M` / `MARK_1M_SPOT_DEGRADED` 审计状态字符串兼容下游解析。
- **确认窗口与小版本分群**：三套引擎均保留 `confirm_ticks = 2` 不变（确认窗口由约 2 分钟缩至约 1 分钟），为防止混入旧频率样本，分别升小版本：`flow-gex-ict-1.3`（原 `flow-gex-ict-1.2`）、`gex-buyer-1.1`、`spx-vertical-2.4`。`gex_buyer_paper.py` 与 `local_paper.py` 新增幂等 `strategy_version TEXT` 列，仅写入新开仓记录，**不倒填历史 NULL 行**。
- **边界**：不改动 `spx_pulse_desk.py` / `nightwatch_stream.py`，不新增自动下单路径，不改变现有 ADR-032 至 ADR-036 的门禁与样本外要求。

### 2026-12-25 ET · ADR-038 · 归档存储复发根因与分层止血（TD-016）

- **复发根因（12/21 迁移后至 12/24 从 `11.5 GiB` 再次膨至 `77 GiB`）**：
  1. **12/21 仅完成历史迁移，未削减实时写入量**：`12/22–23` 每日约 `1.6 亿` 条高频记录（较 `12/21` `890 万` 条激增约 `18 倍`），主要来自 `ws_option_quote`（~`80M/日`）与 `pulse_option_quote`（~`77M/日`）双流全量记录亚秒级 `bid_size`/`ask_size` 抖动（12/24 20 分片实测仅 `10.6%–11.2%` 为价格/状态变更，近 `90%` 为同价挂单量微抖）。
  2. **同价挂单量抖动引发 `42%–46%` 的真实 `version > 1`**：因此既不能关闭版本查重，也不能直接删除活跃日 `session_versions/`，反而使 `session_versions/<day>.sqlite3` 每日膨至 `16 GiB`，拖慢单写入线程并引发每日 `33–46M` 次 `QUEUE_DROP`。
  3. **缺少自动容量护栏、存储诊断与已结清版本库安全清理 CLI**，且 `compact_research_archive.py` 源分片读取缺 SHA-256 校验。
- **已落地变更（不删任何现有历史数据、不合并逻辑来源、不改交易/风控/通知逻辑）**：
  1. **非持仓期权报价归档合流 (`OptionQuoteArchiveFilter`)**：仅作用于归档写入旁路（实时策略回调 `on_option_quote`、微结构与尾盘观察保持 100% 原始逐笔）。非持仓/非锁定/非退出观察合约对**亚秒级同价同状态仅挂单量变化**按 `1.0s` 心跳合流（预期降量约 `87%`）；所有价格变化、状态/模式/确认/撤销变化、缺失或乱序时间戳及心跳均原样落盘。**所有持仓、锁定保护及退出观察合约 100% 旁路直写（保留全部盘口量修订）**。
  2. **运行时磁盘空间熔断 (`DISK_GUARD`)**：`AsyncArchiveTap` 新增默认 `min_free_gib=20.0`（回升至 `25.0 GiB` 解除）周期性检测；触阈时仅暂停非持仓高频大流并记录 `DISK_GUARD` 缺口，**始终保护全部 Tier-2 决策/证据数据与持仓报价**。默认 `create_engine_archive_tap` 队列与批刷容量提升至 `32768 / 25000`。
  3. **存储体检与安全清理 CLI**：`research_archive.py` 新增只读 `--storage-report` 与默认 dry-run 的 `--prune-session-versions --before YYYY-MM-DD [--apply]`（强制拦截活跃 tap marker、存在 `WRITING` 分片及 SHA-256 校验失败的交易日；已结清日清理后若遇迟到修订，自动从完整分片无损重建版本链）。
  4. **源分片完整性校验**：`compact_research_archive._read_single_shard` 在索引含 `sha256` 时执行校验，损坏即 fail-closed 抛 `ResearchArchiveError`。
- **边界与待办**：本变更未删除任何本机既有分片或 `session_versions/` 文件，未切换 `work/optimization-release` 或重启在线服务。后续须在下次交易日观察实盘单日增量与 `QUEUE_DROP`，并在用户单独授权后对历史已结清 `session_versions/` 执行 `--apply` 清理。

### 2026-12-25 ET · ADR-039 · TD-016 二次独立审查修复（合流完整性标识、统一保护快照、故障隔离与清理互斥）

- **背景**：Codex 对 `91ce5bc`（ADR-038）出具 `CHANGES_REQUESTED`（6 项 P1、5 项 P2），指出未标记 1s 合流会误导严格逐笔读取器、保护集合在双流与熔断间不一致、过滤器存在乱序/布尔值/空量/边界缺陷、`prune_closed_session_versions` 存在索引缺行/空哈希/未结清日期放行旁路、`compact_live_day` 与版本重建绕过源分片 SHA-256、延迟刷盘缺口可能逃逸 `cutoff_utc`。经独立复核全部 11 项均确认成立（另发现 4 项新问题 `NEW-01..04`）。
- **核心架构变更（保留 ADR-038 历史，不改策略/风控/账本，不删生产数据）**：
  1. **显式合流元数据与严格读取器 fail-closed**：新增索引表 `archive_sampling_intervals` 记录非保护合约的亚秒合流窗口（数据集、交易日、合约、心跳、起止时间、首次/末次观测、抑制计数），并在归档信封 `metadata` 标注 `archive_completeness`（`TICK_COMPLETE` / `COALESCED`）及 `coalesced_prior_*`。`ResearchIndexReader.has_sampling_interval_in_window()` 与 `s_tier_review.py`、`radar_review.py`、`lab_events.py`、`spx_backtest.py`、`trade_investigation.py` 对重叠合流窗口或 `COALESCED` 记录一律显式 fail-closed（`COALESCED_STREAM` / `COALESCED_WS_QUOTES` / `None`），禁止将其当作完整逐笔证据产出虚假成交或收益。
  2. **过滤器加固 (`OptionQuoteArchiveFilter`)**：分离 `last_seen_dt` 与 `last_passed_dt`（捕获 `0ms,800ms,500ms` 隐藏乱序）；引入 `_classify_quote_price` / `_classify_size_boundary`（杜绝 Python `1.0 == True`、`None` 与 `0.0` 混淆、NaN/倒挂/零量边界被合流）；跟踪 `last_was_bypass` 并在 `bypass=True→False`、`epoch` 变化与 `reset()` 时重置基线；改用 `OrderedDict` 实现有界 LRU + TTL 淘汰；WS/Pulse 对无法进入过滤器的异常/乱序报价写入显式质量记录（`INVALID_QUOTE_SKIPPED` / `OUT_OF_ORDER_QUOTE_SKIPPED`）。
  3. **统一不可变保护快照与开平仓瞬时保护**：`NightwatchStreamManager` 在 `_sub_lock` 内发布不可变 `_DispatchSnapshot`（覆盖 `position_pins | protected_contracts | exit_watch | archive_only | immediate_protected`），`sub_ack` 回调移出锁外防止死锁，`exit_contracts()` 失败时保留既有 `_exit_watch`；Pulse `t3_book` 在开仓前与平仓时调用 `protect_contracts_immediately` 封堵 0–5s 刷新窗口；`_ArchiveQueue` 与 `DISK_GUARD` 统一识别 `protected` 与 `exit_observation=True`，并保持 `archive_only` 严格不进入实时策略与尾盘回调。
  4. **DISK_GUARD 可靠性、首现时间与 Tier-2 隔离**：`_enqueue()` 先更新活跃 marker 再执行熔断；`disk_usage` `OSError` 增加指数退避、告警与冷启动/连续 3 次失败 fail-safe 保护；`archive_gaps` 新增 `first_observed_utc` 列与跨刷盘活跃 episode 合并（`record_gaps_batch` 单事务落盘），`has_archive_gap_in_window(..., include_post_cutoff_audit=...)` 捕获延迟刷盘与事后核验缺口；`AsyncArchiveTap._run()` 将 Tier-2 与 Tier-1 按分区隔离，防止单分区 `ENOSPC` 阻断决策证据落盘；`DISK_GUARD` 放行 Flow `WITHDRAWN`/`is_busted`，`ignition_replay.py` 对重叠 `flow_ws_revision`/`pulse_index_tick`/`pulse_gex_live` 缺口 fail-closed。
  5. **清理与压缩端到端完整性及统一日锁**：新增共享校验器 `verify_and_read_shard()` 强制校验路径 containment、64 位十六进制 SHA-256 与 `record_count`，统一接入 `compact_research_archive._read_single_shard`、`compact_live_day` 与 `_sync_session_versions_locked` 未同步分片重建（热路径已同步分片仅做 `is_file()` 检查，不重复全量哈希）。新增 `locks/day_maint_<day>.lock` 统一互斥 `compact_live_day` 与 `prune_closed_session_versions`。`prune_closed_session_versions` 统一 dry-run/apply 资格判定，新增 `--dates` 明确白名单，严禁 `--apply --no-verify-shards`，拦截缺失/自动新建空索引、空/缺行索引、空 SHA-256、未结清日期（`day >= today_et`）、`WRITING`、`ACTIVE`/`CLOSE_TIMEOUT`/未恢复死亡/损坏 marker 与无替代 `SUPERSEDED`，删除采用 `.pruning/` 暂存 + `fsync` + `unlink` 可恢复流程。
- **边界与发布顺序**：仍保持未提交本地 diff 待 Codex 第二轮独立复审。发布须按「先升级读取器 → 再启用新写入 → 维持 `work/optimization-release` 独立评估基线可控升级 → 单独审批历史 `session_versions/` 清理（必须使用 `--dates 2026-12-22,2026-12-23,2026-12-24`）」顺序执行。

### 2026-12-25 ET · ADR-040 · TD-016 第三轮终审闭环修复（R2-01..10 与对抗复审 3 项 P1 收口）

- **背景**：Codex 第二轮独立复审（`review/td-016-storage-fix-codex-r2-review-2026-12-25.md`）对 ADR-039 提出 10 项问题（`R2-01..10`），主要涉及受保护撤销报价产生虚假模拟净额、回测混源绕过与损坏采样表 fail-open、零抑制误标 `COALESCED` 与入场前采样污染持仓、行情回调内同步写 SQLite、`flush()` 虚假成功、暂存清理越过白名单与日锁、以及无等价替代 `SUPERSEDED`/未同步重建空 SHA。随后内部对抗审查再检出 3 项边界 P1（超过 `max_equivalence_keys` 放行删除、`archive_gap_chunks` 空 SHA/非 dict 行、回测加载缺口块缺少 containment/SHA/计数校验），已一并修复。
- **关键变更（保留 ADR-038/039 历史，不改策略 Alpha、资金、风控、账本或订单路径）**：
  1. **撤销与混源完整性（`R2-01`、`R2-02`）**：Pulse 归档 payload 与实时 `quotes_by_symbol` 解耦，完整保留 `confirmed`/`is_busted`/`revision_status`/`revision_at`/`revised_at`/`available_at`/`quote_mode`；`s_tier_review.archive_probe` 与 `radar_review.quote_exit` 均传 `include_withdrawn=True`，先选首笔再拒绝撤销（绝不跳向后续更优报价）；`spx_backtest.OfflineQuoteStore.lookup()` 严格校验**实际选中的 `latest` 来源**（拒绝旧 REST 掩盖合流 WS），加载 `archive_sampling_intervals`、`archive_gaps` 与 `archive_gap_chunks`（含 containment/SHA-256/`record_count`/非 dict/缺失 `window_start_utc` fail-closed 设为 `ARCHIVE_INTEGRITY_CHECK_FAILED`）。
  2. **分离采样策略与实际抑制（`R2-03`、`R2-04`）**：`OptionQuoteArchiveFilter` 返回 `coalescing_policy`（`EXEMPT_PROTECTED`/`COALESCE_ELIGIBLE`）与 `archive_completeness`（仅当 `prior_count > 0` 才标 `COALESCED`），并同时记录事件时间与接收时间抑制区间；共享 `trade_review_data.envelope_coalescing_overlaps_window()` 避免入场前采样污染持仓内完整证据；`trade_investigation.py` 拆离 `hold_window_integrity`、`background_window_integrity` 与 `display_sampling_mode`（不再把未知/合流窗口叙述为逐笔“首个”）。
  3. **非阻塞异步关闭、队列与恢复（`R2-05`、`R2-06`、`R2-10`）**：`close_coalesced_episode()` 改为内存队列异步刷盘（零行情线程 SQLite 阻塞）；元数据透传 `archive_protected`；WS `on_status` 回调移至 `_sub_lock` 外（含 `update_center_spot`）；`_ArchiveQueue` 为 Flow `WITHDRAWN`/`is_busted` 开放预留容量；`_active_producers` 统一停收屏障；`_normalize_utc_iso()` 统一 UTC 写入规范；`flush()` 在丢弃或采样未落盘时返回 `False`；死亡 `ACTIVE` marker 保守扩展尾窗并记录 `marker_error_count`；`ignition_replay` 缺失 gap chunk/坏时间戳 fail-closed 并将 `pulse_index_tick` 缺口依赖窗扩至 `2100s`；TTL 改为读取前先过期，Pulse 数量转整前校验有限性，并将 WS `market_epoch` 纳入 Pulse 过滤 `epoch`。
  4. **清理等价性、迁移校验与按日暂存恢复（`R2-07`、`R2-08`、`R2-09`）**：新增 `shard_replacements` 表记录 `compact_live_day` 压缩替代血缘；`prune_closed_session_versions` 对 `SUPERSEDED` 强制沿 `shard_replacements` 全分支核验有效替代、强制校验每分片 `record_count >= 0` 与全键等价性，**超过 `max_equivalence_keys=250_000` 一律 fail-closed 阻断（`equivalence_check_exceeded_limit`）**；未同步版本重建默认强制 SHA-256（`allow_unverified_legacy_shards=False`）；`compact_live_day` 单分片也强校 SHA-256 且全数据集先行暂存、单事务发布（任意失败回滚全部暂存）；`_copy_tier2_dataset_indexed` 与 `_iter_source_gaps_for_day`（拒绝空 SHA、负计数、非 dict 行）及 `verify_parity`（含 `first_observed_utc` 与 `archive_sampling_intervals` 双向对账）补齐完整性闭环；移除全局 `.pruning/` 清扫，改为按授权日期 `.pruning/<day>/manifest.json` 恢复与拒绝符号链接，空 `--dates` 直接抛错（绝不退化为 `--before`）。
- **验证边界与限制**：已通过全部离线回归测试与三向同负载基准；**仍未验证**完整实盘交易日峰值增量/队列丢包、真实断电/`ENOSPC` 及 `2026-12-22..24` 生产规模（`35.77 GiB`）副本重建等价性。历史三日清理与 `work/optimization-release`（保持 `9581e75`）升级仍须单独审批。

### 2026-12-25 ET · ADR-041 · 四引擎资金/费用/数量/日损/版本统一治理与证据/告警闭环（TD-002 / TD-018 / TD-017）

- **背景**：截至 `2026-12-24` 收盘，四本独立影子账本累计暴露以下工程与风控不一致：① Flow `shared_heatmap_cache` 实盘载荷仅含 `data.generated_at` 无 `data.bucket_at`，致 `flow_evidence.py` 全部返回 `None`；② ADR-037 升至 `1.3` 后旧版 `1.2` 阻断整表对比；③ 宽价差 `HOLD_STOPS_ON_HOLD` 挂起缺少专门告警，且 Pulse 紧急告警先节流后发信并吞错；④ Flow 实际预算 `$7,500` 超 `$5,000` 风险槽、GEX 手续费仅 `$0.04/边` 且缺单笔绝对张数上限（历史曾达 `30` 张）、GEX `day_pnl` 按开仓日统计、Pulse T3 缺 `strategy_version` 列及日损/日笔数/冷却护栏。
- **第一批工程修复（提交 `01ce32f`）**：
  1. **TD-002**：`flow_evidence._payload_bucket_at` 按 `flow_strategy.py` 一致语义支持 `data.bucket_at` 缺省回退 `data.generated_at`（均缺失时显式记 `FLOW_EVIDENCE_SNAPSHOT_ERROR` 而不推断）；`Reader._record` 显式透传 `s.storage_format`；`flow_spread_review.py`/`flow_contour_review.py`/`flow_o2_review.py` 支持 `--strategy-version` 按 `KNOWN_STRATEGY_VERSIONS` 隔离核验（无重叠旧版记 `other_versions`，重叠标 `prior_version_carry_in`，未知版本仍 `unverified_version` 阻断）。
  2. **TD-018**：`quote_health.WideSpreadHoldTracker`（连续 2 次触发、仅投递成功后节流、解除发恢复通知，明确说明时间退出与现货止损仍有效）接入 Flow/GEX/Pulse；`spx_pulse_desk.py` 将 `_last_t3_urgent_at` 移至 `deliver_event` 成功后并消除静默 `except Exception: pass`；`discord_notifier.deliver()` 补 `BEGIN IMMEDIATE`、`strict_channel=True` 与默认回退 `stderr` 告警（`tail` 仍禁回退）。
- **第二批资金/费用/风控/版本治理（TD-017，历史旧账一律只读保留不倒填）**：
  1. **Flow (`flow-gex-ict-1.4`)**：预算压回 `SLEEVE_CAPITAL_MAIN_USD=5000` / `RESERVE_CAPITAL_MAIN_USD=1000` / `MAX_DEPLOYED_CAPITAL_MAIN_USD=4000`，同步 `strategy_eval_gate.LEDGER_SPECS["flow"]["capital_usd"]=5000.0`；`check_main_capacity` 支持 `unrealized_pnl_usd` 扣减可用额度并在 `realized + min(0, unrealized) <= -$500` 时停开新仓。
  2. **GEX Buyer (`gex-buyer-1.2`)**：手续费由 `$0.04/边` 统一为 `$0.65/边`（与 Lab 对齐）；`contracts_for()` 增加绝对上限 `MAX_CONTRACTS_PER_TRADE=3`；`day_pnl()` 改为按 `closed_day_et(closed_at)` 归属平仓 ET 日（`CLOSED` 行 `closed_at` 非法时返回 `None` fail-closed），并新增 `$4,000` 可用 / `$5,000` 本金上限校验。
  3. **Pulse T3 (`pulse-t3-1.1`)**：账本幂等新增 `strategy_version TEXT` 列（历史行留 `NULL` 不倒填），补齐 `day_pnl()`（按平仓日、`closed_at` 非法 fail-closed）、`DAILY_LOSS_LIMIT_USD=-500`、`MAX_DAILY_TRADES=3`、`COOLDOWN_MINUTES=15` 及 `$4,000` 可用 / `$5,000` 本金上限校验；T3 开仓 Discord 通知透传 `strategy_version`。
- **组合级总风险与总日损熔断设计（TD-027 实盘/券商接入前硬前置）**：
  - 当前四本影子账本独立运行仅用于研究归因；在接入任何统一券商账户之前，**必须**实现单账户级组合风控协调器：① 跨全部引擎共享单一 `$5,000` 总本金（`$1,000` 强制现金储备，全组合同时占用 ≤ `$4,000`）；② 跨全部引擎合并计算 `combined_realized_today + combined_unrealized_loss` ≤ `-$500` 即触发全局停开新仓熔断（已有仓位保留退出监控）；③ 跨引擎去重与相关性敞口上限（禁止同方向叠加多套 SPX/指数期权同时满仓）。
- **验证与边界**：所有新版本均从下一交易日（`2026-12-28`）前向生效，严禁将 `flow-gex-ict-1.4` / `gex-buyer-1.2` / `pulse-t3-1.1` 与旧版本混算或倒填历史盈亏；本批变更不新增自动下单路径，不影响 ADR-032/034/040 的反过拟合与归档完整性门禁。

### 2026-12-26 ET · ADR-042 · 盘后免费行情补录节流与续跑（TD-020）

- **背景**　12/24 盘后四次调度累计检查 25/90 个标的交易日组合，65 个仍为 `minute_limit`。Flow 开仓后 15 分钟行情缺失的 47 笔均在这批限流记录内，供应商能否提供完整行情仍待验证。
- **决策**　沿用 ADR-032 的独立研究实例、单写入者及持久化请求记录。未尝试的组合按交易日从早到晚排队，其他组合按上次尝试时间轮转。每页先在短事务中核对全局冷却、美东日 50 次及滚动 60 秒 5 次上限并预占。分钟额度不足时释放数据库写锁，等最早空位再重新核对，保留当前分页位置。等待期间每秒检查暂停，补数启动 10 分钟后不再等待。服务端限流、当日额度用尽、暂停或跨美东日均不在本轮继续取数。保留每组合每日一次尝试、最多五页、冲突排除及完整响应才写历史视图的限制。
- **验证口径**　分别核对已检查组合数和实际恢复的完整 15 分钟窗口数。仅用已保存的 Alpaca 分钟线离线回放 60 个组合、78 笔开仓，模拟首轮检查从 5 提至 50 个，恢复窗口从 7 提至 66 个，模拟等待 540 秒。样本仅覆盖过去已取到行情的组合，不能外推剩余缺口恢复率。只影响事后标签，不改变实时行情、信号、账本、风控或晋级门禁。

### 2026-12-26 ET · ADR-043 · Flow 入场价差与 Put 市场方向分项观察（TD-005）

- **目标**　检验窄价差能否改善成本后收益，并在窄价差内单独检验 Put 避开入场前 SPY 上涨的增量。持仓期间的市场涨跌只能事后归因。旧样本已观察，不据此调参。
- **输入**　MAIN 开仓后写本地 `narrow_spread_shadow`，沿用 ADR-034 未舍入的中点相对价差 ≤3.5%。不增加行情请求，原 10% 入场上限、仓位、退出、风控和 1.4 交易版本不变。每日 RSI 第九节分版本复用可负担基线，当前 1.4 必须核对 ADR-036 开平仓和快照凭证。旧版按历史账本单列，不转作前向样本。
- **因果时钟**　按开仓时点确定最近已完成的 SPY 五分钟桶，要求同一常规时段连续四个桶，检查原生 `gex_heatmap_5m` 的来源、唯一版本、内容指纹和实际接收时间。比较首尾 `spot_usd`，相隔 15 分钟。最早 09:50 ET 可用。迟到、冲突、缺失和归档缺口均未知，不回退到旧桶、事后分钟线或持仓走势。此为对当时可见记录的离线核验，不宣称原引擎使用过这一特征。
- **对照**　A 原基线，B 仅窄价差，K 在 B 内剔除无法观察市场方向的 Put，M 在 K 内剔除 SPY 上涨的 Put。Call 在 B/K/M 一致。B 对 A 衡量价差，K 对 B 单列开盘时间和数据可用性，M 对 K 才衡量市场方向。Put 增量的随机对照仅在 Put 内匹配。各组沿用原持仓时段、日损与跨日权益，跳过不补位，报告压力成本、回撤、避损及错过盈利。证据缺失或市场单边不下方向结论。
- **门禁**　`strategy_trials.json` 追加未冻结的 B、K、M 历史试验，保持 `complete=false`。第九节仅本地诊断，禁止自动晋级。保留 ADR-032、034 的固定样本外周期、同风险配对及 G0–G9 全部门禁。TD-005 反向互斥另行评估。

### 2026-12-26 ET · ADR-044 · GEX 入场分版与离线试验核账（TD-030、004、019）

- S 级日报按开仓日分期后再按原始 GEX 版本分 A–E。总计供历史对账，缺版本归 unknown，交易明细只存一次。Lab 从相同 sections 读取分组。保留 ADR-025 的原账费用和时间证据要求。
- GEX 全账归因独立使用 Lab 标准和压力成本。先按原开仓时间判定同日同标的同向再入，再按版本、10:30 ET、原张数 1–3/4+ 与评分 80 交叉分层。只删选原单，比较避损、错失盈利、日均净差、回撤与 ADR-034 同风险匹配。历史已观察，未重放账户，不能用于晋级或推算缩仓成交。
- 试验登记按已查看的变体去重补记，未验证版本留空，禁止回填冻结参数。单笔核验按原 observation 统计失败原因，入场特征可用性单列。跨日、部分平仓、超时、决策绑定与整日资金路径的正式要求不变。保留 ADR-032/034 固定 90 日、G0–G9 和人工审批，未启用提前淘汰或扩大自动候选白名单。

### 2026-12-27 PST · ADR-045 · Pulse Desktop v2 多窗格终端、统一因果回放与 Tauri 2 原生 macOS 壳（M0–M6）

- **背景**　旧版单页监控台 `spx_pulse_ui.html` 在非零 Flow 场景下存在时间轴/价格轴偏移、跨日热力图缓存串日与无统一 `as_of` 回放边界等隐患，且无法在不干扰桌面主上下文的情况下支持多显示器与手机只读看盘。
- **架构决策**　保留旧 `/` 与 `/forecast` 零停机回退，新增独立前端 `pulse-desktop/`（React 19 + Lightweight Charts 5.4 Apache-2.0 + Dockview 4.13 MIT + Zustand 5，0 AGPL/GPL 依赖）及 Tauri 2 原生 macOS 壳（`src-tauri/`），通过本地托管与严格回环只读契约 `docs/pulse_v2_api_contract.md` 对接后端：
  - **后端只读多上下文中枢 (`pulse_view_hub.py`)**：`/api/v2/view`、`stream`、`flow-overview`、`heatmap`、`volatility`（严格本地接收时间白名单 `_VOL_RECEIPT_KEYS`）、`capabilities` 与独立工作区存储 `pulse_drawings_store.py`（`state/pulse_workspace.sqlite3`，WAL + `BEGIN IMMEDIATE`）。零额外 Nightwatch REST，不调用 `switch_context()` 或 `_poll_single_gex()`，不受 T3 持仓 HTTP `409` 阻塞。
  - **统一因果回放与缺失诚实**：所有面板共用规范化 `as_of` 截止时刻；`bucket_start` 标注的 5m 快照仅在 `bucket_end <= as_of` 且发布/接收凭证 `<= as_of` 时可见；缺失格统一显示 `--`/`MISSING`，禁止补 `0` 或自动回退 Mock；真实模式禁止访问旧 `/api/volatility`。
  - **原生图层与画线（D1）**：4 个 LWC 5.4 `IPanePrimitive`（Radar、ICT、三级点火气泡、9 类交互画线含 7 档 `fib_retracement`），通过 `ResizeObserver(panes()[0].getHTMLElement())` 实时对齐 `GexPriceRail`（实测误差 `0.00px`）；`useDrawingController` 按 `(ticker, id)` 串行化写入并隔离失败、支持重试与回滚。
  - **安全与权限边界（D2 / D3）**：远程/手机端默认 `remote_readonly`（写接口 `403`，`throttle_ms=800`）；Tauri 2 强制严格 CSP（`connect-src 'self' http://127.0.0.1:* http://localhost:*`，`withGlobalTauri: false`），后端 `_allowed_local_origin()` 仅放行回环对端的 `tauri://localhost` 与 `127.0.0.1`/`localhost` 源；独立副屏窗口（`popout_*`）严格校验面板白名单与标的代码，并持久化窗口位置/尺寸。
- **冻结边界**　本架构仅服务只读研究观察与展示，不触碰 `pulse_t3_paper.py`（`TD-014`）、`spx_forecast_v2.py`（`TD-029`）与券商执行路径（`TD-027`）。不产生任何新增实盘或自动下单路径。

### 2026-12-28 PST · ADR-046 · Pulse 高频归档批写与积压保护（TD-016）

- 12/28 已落盘分片校验通过，但持仓期间存在队列丢失。保护切换复用了显式刷盘信号，普通工作线程不会复位，导致持续碎片化。写批还出现数十秒停顿，其底层原因尚未确认。
- 合流结束在采样锁下发出单次请求，写线程取走区间时同时复位，独立于显式 flush 和停机。关停与入队共用接收锁，终止标记排在已接收数据之后，空闲刷盘时也须检查排队尾批。
- 按 12/28 最高约 13.35 万条的停写压力场景，Pulse 普通 FIFO 上限由 32,768 提至 163,840，沿用持仓和控制预留，其他引擎不变。积压会占用更多内存，超限仍记缺口。保留版本、落盘、校验、采样及回放规则。批写达到 5 秒时输出慢写统计。
- 本机三组模拟停写零丢弃。不能恢复旧行情，亦不代表完整交易日已通过。下一完整日核查归档缺口、心跳、保护边界、峰值内存与慢写。不改变交易、风险、订阅或审批。

### 2026-12-28 PST · ADR-047 · ICT-AIO v23.11 共享因果结构内核、Pulse Desktop v2 战术面板与零联网离线评估（TD-026）

- **背景**　Junkman 发布的 `ICT-AIO v23.11`（TradingView `indicator()` 主图指标脚本）在现有 `0aab54e` 基础上新增 `09:30 RTH VWAP`、`09:45` 双锚铁壁、`10:30 ORH 护盾`、`imUse` 波幅墙距悬崖、反相节拍浅回踩二破、`Nano Q (N1–N4)` 与 `R13` 评级、非对称 `NQ/QQQ 独扫高点慎空` 及 AMT 紧凑价值箱体。脚本内声称的胜率/PF 均属未核实 ES/NQ 期货外部口径，不得未经验证直上期权引擎。
- **架构与边界决策（保持所有线上策略/风控/账本完全冻结）**：
  1. **只读共享因果内核 (`desk_overlays.py`)**：严格纯标准库、前缀因果不变、零外部 REST、缺失返回 `None`。SPX 绝不借用 SPY 成交量（仍用 `FLOW_VWAP`/`TWAP`，仅补 `09:30 ET` RTH 重置）。新增 `compute_rth_regime_state()`（融合 GEX Call/Put Wall 与 `PDH`/`PDL`/`Pre-NY` 计算 Range Cliff），向后兼容扩展 `compute_qt_and_climax_state()`、`compute_dual_index_opening_sweep()` 与 `compute_ict_overlays()`（FVG `fill_pct`、5m AMT 价值箱体、已完成 `M5`/`M15` 渐进 `CISD`）。
  2. **剔除项（不照搬）**：`15:50–15:58 MOC` 快打（0DTE 点差与强平/禁尾盘彩票红线）、现货 `Auto RR` 盈亏框（期权非线性定价不适用现货 R 倍数）、四指数/隔夜 CME 拉取（控配额 `TD-007`）、右侧高周期 PO3 迷你 K 线簇（防挤压 `GexPriceRail` `0.00px` 对齐区）。
  3. **Pulse Desktop v2 只读透传与主图/HUD**：`pulse_view_hub.py` 与 `spx_pulse_desk.py` 向后兼容透传 `rth_regime`、`sh2_events` 及增强后的 `ict`/`qt_context`/`dual_sweep`；升级 `IctOverlayPrimitive`（Canvas2D 绘制分层 `09:30 1st FVG`/`iFVG`/CE/百分比、AMT 箱体/Judas/突破回收、多周期 CISD）与 `CoreChartPane`（`OR15 H` 护盾线、跨指扫池/二破标记）；新增左下角可折叠 6 行只读 `TacticalHudOverlay`（桌面默认展开、手机默认折叠）。
  4. **零联网离线因果评估基线 (`ict_v23_eval.py`)**：只读读取 4 本影子账本（`239/239` 笔 1m 完成 K 线覆盖、`159/239` 笔已完成 GEX 快照覆盖），严格按 `bar_time + 60 <= opened_at_utc` 截断并统一 `$0.65/腿·边` 与 `$10/张` 双边压力滑点。首轮诊断结果（本地 `review/ict-v23-offline-eval-2026-12-28.md`）显示各因子在买/卖方引擎间存在显著异质性且样本均不足 `90` 日（`DIAGNOSTIC_ONLY <= 15/90d`）：**已验证改善 = 0**，暂不改动 `spx_vertical.py` / `flow_strategy.py` / `gex_buyer_strategy.py` / `pulse_t3_paper.py`。
- **后续门槛**　待 `TD-016` / `TD-017` P0 复验与 `TD-019` 试验登记闭环后，方可针对 `F2_RANGE_CLIFF_WALL`（`gex_buyer` / `flow`）或 `F1_ANCHOR_ORH_SHIELD`（`pulse_t3` / `gex_buyer` / `flow`）等单一引擎因子立项独立小版本与正式 `strategy_eval_gate.py` 样本外验证。

> 合并编号说明　主线 ADR-047 保留给 TD-026。TD-031 在旧分支中的 ADR-047 至 ADR-051 依次对应下文 ADR-048 至 ADR-052。

### 2026-12-28 PST · ADR-048 · TD-031 独立正股合成回放原型

- 用户要求先推送其他改动再继续正股引擎开发。从 `d507295` 隔离开发，仅验证合成 BO 的时间顺序、信号和会计。保留 V2.1 的正式阶段条件，不代表 TD-016/017 验收、参数冻结或实数研究获批。
- TC-30 固定普通交易日序列，以精确分数比较。信号柱结束加五秒后才可见，严格后续首槽入场。用收柱预留数量，撮合只减不增。标准、压力各自重算，独立运行身份包含源码、夹具、费用档和场景。整笔、分段及权益在内存对账。拆股费用按当前股数分配，缺标价保留资金。
- 不接根账本、根试验族、调度器、外发或下单。合成场景只做工程验算，不能据此统计策略期望。正式研究需独立数据证据、事件持久化、多票组合约束与完整验收。股票前向协议仍待另批，现有 G0–G9、ADR-032/034/044 不变。

### 2026-12-28 PST · ADR-049 · TD-031 合成截面、单槽资金和检查点

- 独立工作树中的 BO 合成篮子按开盘已知分类和原始资格价固定分母，按日历预选 20 个普通日，拆股同时换算量价。仅在本次决策时可见的版本中选择最新柱。缺量、异源、迟到行动与冲突拒绝对应路径。QQQ 异常阻断整个截面。
- 同一撮合槽按最佳 RS 名次占比、量比和证券 ID 处理。先预留，再检查实际开盘价，只减不增。首柱内触损回款最早于完整柱可见时确认。持仓缺标价留股锁账。仅支持空仓起步、一个槽、一个保护柱，不能外推跨日资金表现。
- 临时 SQLite 中事件和检查点同事务写入。同运行、同阶段重试仅接受相同内容，并核对事件顺序、现金和持仓。仅覆盖零规费合成回放检查，不承担实际账本恢复、策略试验或部署职能。不改变四引擎与历史晋级协议。

### 2026-12-28 PST · ADR-050 · TD-031 资金时序、恢复与证据约束

- 正股研究保持独立。资金迁移时间单调，先处理历史持仓保护柱，再处理目标槽。开盘退场与压仓独立调度。未核实股本或持仓缺价时锁账，保留人工核对路径。整批换基先验证再生效。继续保留分批退出共用交易 ID、按剩余费用分摊和固定本金日收益。
- 检查点绑定费用摘要和运行配置，事件逐腿复算。沿用原型确定性 UUID5 做重试身份，和设计稿 UUID4 的分歧仍待正式协议确认。待发通知同事务保存，按模式离锁投递。真实公司行动、股本和正常开盘信息没有自动接入，暂用本地人工证据控制影子准入。
- 2022 停止线优先于其他诊断，历史不全不能通过。正式样本外证据和试验登记未经独立核实，股票门控永久禁止本版本输出晋级。不改变四套期权引擎、优化器、TD-016/017 顺序和风险预算。测试通过仅证明指定离线反例的处理结果。

### 2026-12-28 PST · ADR-051 · TD-031 独立空头重放和影子数据准入

- `ShortReplay` 保存可重放输入，按同一命令推进两个独立资金情景。触发顺序已知时遵循原始时序，未知时分别核算原止损优先和有利触发优先的可行路径。借费逐自然日舍入，计入下一交易日。未证实停牌的缺价持续锁账。空头始终只作观察，不能进入多头晋级统计。
- 旧版收盘账本只从已核实摘要的独立副本导入新文件。检查点与原事件、日表、行动逐项比对，拒绝缺日、未决和同名覆盖。已核实的持仓拆股链可以在开盘前原子换基，退出均线按相同股本口径换算。新开继续要求已核实的同基历史。
- 两个行情 CLI 可以共享同一账户预算库，每次真实 GET 都要求有效窗口和已清空在途的证明。根优化器仍独立。未接入共享预算的调用者存在时，只有可证明的独占时窗才符合条件。本次离线验证不授予线上权限。
- 日表分列实现、浮动、费用和两种收益率。评估器读取独立试验登记，外部参数只能调高试验数。无真实试验或前向改善结论。TD-016/017 及原引擎保持原优先级。

### 2026-12-29 PST · ADR-052 · TD-031 Moomoo 数据源隔离验收

- 限 QQQ、SPY、IWM、AAPL、NVDA 做只读行情验证。复用正股程序的盘前与盘后数据入口，独立标记 `MOOMOO` 和 `moomoo-raw-end-v1`。保留原有 Alpaca 默认值。五票观察不能代替全池排名，禁止跨源补柱，Moomoo 不能进入账本循环。
- 美东常规时段未复权五分钟柱以结束标签减五分钟取得起点。推送仅用于测量换柱，按收柱后至少五秒再读取未复权数据，记录实际接收时间。不把新柱首推当成上一根最终确认。历史复查只统计差异。SDK 小数股量单列，现有整股输入逐柱向下取整，量能差异未验证前仅作诊断。缺原生 VWAP 保留未知。
- 试验不改变信号、资金、交易成本、通知和晋级规则。放大样本前另审公司行动、缺柱、量价口径、预算及可见时点。当前试验未生成可用于策略评估的绩效。

### 2026-12-29 PST · ADR-053 · TD-031 共享账户下的行情互斥与恢复

- 监控和盘后任务共用正股预算与原有状态。固定版本优化器继续使用原账。确认只存在这组调用方并清空在途请求后，新增限时的 `optimizer_exclusive_window` 模式。每次真实 GET 在优化器排他锁对应的共享锁内核实最近请求和冷却，按正股滚动预算预占并记录响应。原有缺证、401/403、429、30% 余量保护继续生效。
- 跨日五分钟历史按五票分批，单日与日线仍按五十票分批。分页截断、重复游标、数据冲突继续拒收。缺柱不补零。账本只在停写、保存原件与独立验证后切换，迁移不重发消息。未改变入场、资金、策略评估或 Moomoo 的诊断边界。

### 2026-12-30 PST · ADR-054 · TD-031 观察池与影子账本分离

- 内置扩池曾导致旧账本拒绝启动。默认运行仅在原池指纹完全匹配时复用原始 110 只的评估范围，仍逐项校验现有配置。220 只观察及额外跟踪股独立取数，不改变影子排名、持仓保护、证据、资金、成本或交易准入。缺日仍阻断账本，单独标记观察结果。
- 盘前用延迟 SIP 已收柱和真实前一交易日收盘对照，区分新闻线索与未核实催化剂。盘中使用同源 IEX 已收柱，平台、池内相对强度、42 日高和量比用于观察。独立保存首次所见的时间、价位和平台。缺最新柱不取旧值，日内缺柱不推算累计量。线性量比估算只允许展示。禁止将观察记录当作信号、成交或业绩样本。
- 观察使用原预算锁和通知开关，沿用用户原有调度。未改变交易策略，不主张收益改善。任何准入变更另需完整的同源证据、成本后配对样本和反过拟合门禁。

### 2026-12-30 PST · ADR-055 · TD-031 独立动态观察池与 Moomoo 批量快照

- ADR-052 原五票历史诊断和账本边界保留。新增独立的只读市场观察。OpenD 使用美股筛选器和证券主表剔除场外、不支持的类别与退市代码。Web API 仅允许行情接口，使用独立 OAuth 授权、名单与快照。不得跨源填补缺口。两者都没有逐票股本和完整历史时点成分证明。
- 只在收盘 20 分钟后按当时筛选结果冻结次日观察。价格至少 3 美元，近 20 个交易日成交额累计至少 2 亿美元，取 21、63、126 日各期涨幅前 6% 的并集。可追加跟踪股。分页不全、缺上一交易日快照、摘要不符或基准过旧时拒绝发布相应结果。盘中即时排名只能诊断，不能回填昨日名单。
- OpenD 日线以独立连接分批临时订阅，保留至少 30% 总额度，仅释放本批。批量快照单独检查交易日、时间戳、停牌状态、量价和昨收一致性。快照量比为线性估计，缺同日完整五分钟柱的股票也可以展示经核实的快照，但不能据此断言完整分时路径或成交。未接入影子执行或策略门禁。实测覆盖改善不构成收益改善。任何交易用途仍须验证公司行动、量价口径和成本后预期并独立通过评估。

### 2026-12-30 PST · ADR-056 · TD-031 盘中观察切换至 OpenD

- 盘中观察由独立的 OpenD 定时任务负责。IEX 观察卡改为显式启用，原 IEX 持仓保护、盘前与盘后 SIP 任务维持原职责。保留现有通知开关和去重库，观察失败单独通知系统频道，不自动切源。
- 启用日先生成盘后名单，下一交易日才允许盘中观察。遇到 OpenD 筛选分页重复或缺项时丢弃整轮，间隔 10 秒重新筛选一次，复核仍不完整则停止。不得拼接两次排名或用盘中数据回填昨收。
- 本次仅调整观察与通知，不修改交易准入、仓位、资金或风控。原账本缺日继续阻断，观察样本不得当作策略收益或用来绕过成本后评估门禁。

### 2026-12-31 PST · ADR-057 · TD-032 独立跨日大单回放

- 为核验公开跟单代码与两日模拟清单的差异，新增离线 `tape_research/`。只读既有归档，缓存和结果分别落在 `work/tape-research/`、`review/`。不接交易、通知、调度或优化器。研究不设 $5,000 总额上限，现有风控和账本不变。
- A 近似公开规则。B 依次检验大单、合约和价差、已完成且已收到的 GEX 快照。B 主参数为尽快跟单、约 $1,800 取整至少一张、按中价跌 22% 止损、涨 30% 启动保护、峰值回撤 20%。对照 1/5 分钟延迟、10%/15% 回撤和单张。两版均在含开仓日第八个交易日或到期前一交易日的较早者收盘前十分钟触发时间退出。该日历适配与原代码有差别。
- 严格模式要求实际接收时刻且不跨长缺口。扩展模式仅按已完成成交桶及后续可见报价推演，保留稀疏标记。均按 Ask 买、Bid 卖并扣费。未结不释放占用，不补造退出，不以中价毛利或已平曲线代替净值。
- 冻结首轮 112 组。独立记录 `strategy_eval_gate` 诊断，不计入现有账本或正式试验注册表。严格主组没有可验证的跨日退出，扩展主组成本后为负。未满足完整报价、独立样本外、试验溯源与正期望要求，不晋级。详见[报告](review/td032-2026-12-31/report.md)。

### 2026-12-31 PST · ADR-058 · TD-032 跨日退出与历史行情覆盖分开验证

- 仅在独立离线回放中实现公开版 `Tape.manage` 的判断顺序、当轮更新并比较峰值、隔夜继承与最终轮处理。缺行情跳过当轮，后续可恢复，期间继续占用仓位。时间条件使用含开仓日第 8 个交易日或到期前 1 个自然日开始的 15:50 ET，不再沿用首轮的半日市提前触发。样本尾和到期缺报价均不补造平仓。
- 保留冻结信号和首轮入场对照。直接报价、成交附带 NBBO、大单附带无独立报价时刻的参考值分层记录。按可见时刻取样。120 秒缺口、遗漏检查轮数、整日缺失、可见挂单数量独立披露。中价和 Ask 买 Bid 卖使用同一数量、时点和费用，模拟结果不可作为成交凭证。
- 不接入现有系统。首轮与本轮合计 336 组用于门禁试验数下限，不能补足独立样本外或试验注册历史。继续冻结。[第二轮研究](review/td032-carry-01/report.md)保留首轮 52 笔逐笔核对。

### 2026-12-31 PST · ADR-059 · TD-032 零新增请求的跨日观察池

- 用户选择独立本地旁路。只读已完成归档，独立进程、文件锁、SQLite、日志与休市保护。拒绝第二条 Nightwatch 行情连接、额外订阅、REST 兜底和任何券商订单路径。不给现有采集链增加回调或写入负担。共用磁盘可能有少量读负载。
- 复用监控口径 B-L2，按完整 OCC 去重。观察期限含入场日 8 个交易日，最迟合约到期。两个追踪组共用入场、峰值输入与样本时钟，各按中价和 Ask/Bid 记两本，均扣每张每边 $0.65。只在研究库内沿用不设资金总上限的规则。到期或观察结束缺价记未决。提前退出不终止报价采样。
- 缺价跳过，不补造。断档、离线、缺少盘口量、未决必须独立核查。保留首轮信号过滤和公开时间触发规则，半日市无 15:50 时刻。零新增调用牺牲覆盖，观察结果不能绕过成本后期望、样本外或晋级门禁。详见[上线核验](review/td032-pool/report.md)。

### 2026-12-31 PST · ADR-060 · TD-032 跨日模拟接替旧 Flow

- 原 Flow 同时承担筛选和数据生产，单停调度会切断 ADR-059 旁路的主要来源。按用户替换策略的要求，退役旧日内 MAIN 与 F1 自动任务，保留旧库和源文件。独立采集池显式启用 `--replace-flow`，在旧服务禁用且取得旧锁后接手大单和期权报价。未启用参数时仍为本地模式。禁止新旧并行。其他引擎、订阅、账户风险、通知及复盘读取路径保持原状。
- 固定 B-L2 推测选单和 ADR-059 的四账。为包含尾盘信号，延长扫描至收盘前 10 分钟。限额模式按 ET 日最多预留 380 点扫描、100 点入场、520 点观察。发请求前持久化，失败不退。复用账户限速与 discover，余额保护线 3,500。该工程上限依据原任务历史负载设定，无法证明全账户费用恒定。
- 低频取样可能错过峰值和退出，观察仓位与旧日报、策略晋级隔离。先验收独立采集、费用与缺口，再按同一完整入场集合检验成本后差异和样本外门禁。详见[评审稿](review/td032-flow-switch/design-review.md)。

### 2027-01-01 PST · ADR-061 · TD-032 Pulse 低优先级分流与三种退出频率

- 保留 ADR-060 四账和独立采集。Pulse 默认关闭 `--tape-ws`。启用时只有本机消费进程续租的名单可参与。优先保留基线所有者、原仪表盘及保护集合。研究独占请求使用独立 ID、确认、模式和退订会计，未确认释放继续占位。上限 32，预留 20。重连先发基线，确认或短窗口后分批发研究请求。研究侧拒绝与背压不触发主连接重启。
- 名单与报价分开传递。后台读取完整名单，收包线程校验源龄并非阻塞入队，发送线程经私有 UDS 传递。消费端只读 B-L2 候选，按 60 秒窗口、价差与数量规则用 WS 独立入场，无 REST 补价。八日观察期或到期为止，单组平仓不终止其他组或采样。时间戳以接收、可见、决策的本机单调因果序为准，跨机源龄限定在闭区间 [-1,15] 秒。顺序键为连接代次、批次、行号，允许同一时刻多行。
- 60 秒用 ET 每分钟第 15 秒，30 秒加第 45 秒。只采计划时刻已可见的最新合格双边价。已逐约确认且 live、同代、近 25 秒有收包或 pong、期间连续时，可用 `NO_CHANGE_CARRY` 续持并记录源龄。断连、降级、超时、丢帧或换代清除缓存，保留独立峰值，标记持仓复核。逐事件只对新报价计算。日内不回填，隔夜不续价。
- 按入场、频率、回撤档独立更新状态。复用 `carry.update` 的舍入与止损、追踪、时间退出优先级。首次恰好触及 +30% 的零回撤追踪退出单列。含入场第八交易日或到期剩余至多一自然日，从正常日 15:50:15 起判定，定时以计划槽位为准，含 16:00:00，逐事件无额外合成报价。半日市到期缺时点记未决。各轮均要求 0 < Bid ≤ Ask，包括公开实现允许零 Bid 的最终轮。
- 两档回撤分别为 10% 与 20%，每档同一触发同时记 MID 与 Ask 买 Bid 卖，每边每张 $0.65。事件游标、六套独立状态及对应双定价退出同事务提交。仅作 `UNCONSTRAINED_RESEARCH_ONLY` 诊断。离线用例仅验证机制，真实净期望、样本外、滑点和晋级仍受 `strategy_eval_gate.py` 约束。跨重启流量熔断、延迟压力和删失边界报表后续另验。

### 2027-01-02 PST · ADR-062 · TD-031 盘前 EP 扩池与新闻归属

- 固定 220 只会漏掉未进入观察池的行业共振。保留固定池及显式跟踪股作同轮对照。OpenD 收盘筛选只提供下一交易日成员、名称和行业，保存前 6% 截断前的完整流动性池。冻结窗口从上次收盘后 20 分钟到目标日 04:00 ET 前，记录真实生成时间及摘要，拒绝覆盖、跨窗或不完整的名单。明确的优先股标记只用于扩池排除。该名单有筛选偏差，不能倒填历史或作为股本证明。
- 08:55 ET 扫描沿用延迟 SIP。新增股分两步查证，先看昨收和已完成盘前柱，达到近门槛下限 5% 再查长历史。两次昨收不一致则排除。固定池先独立获取，扩池分页或权限失败须显示降级。对照指标为两部分各自的可比数、跳空数及合格候选数。沿用共享预算、20 分钟延迟和原 QQQ、流动性、前期涨幅门槛。
- 新闻从上一交易日收盘截至决策查询上界，发布时间或修订时间越界均排除。个股标题须归属可辨、标签无冲突并通过噪声过滤。至少三只同业跳空达标后才允许补查，行业标题和同组文章标签须同时命中。行业线索仅给已查且无独立消息者，保留关联代码、时间、截页和失败信息。有限的名称及行业词表会漏报，标题无法证实直接受益。
- 新闻分组仅用于观察卡。盘中 OpenD 排名、盘后摘要、IEX 影子账本及交易准入均不变。合成案例只验证工程行为。未经独立样本、扣费评估与 `strategy_eval_gate.py` 不得推断收益改善。
