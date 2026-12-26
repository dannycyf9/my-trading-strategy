# 全系统独立 TODO 遗漏审查报告（Backlog Audit）

- **审查日期**：2026-12-25 ET
- **代码基线**：`9581e75`（对比 Codex 创建的根目录 [TODO.md](TODO.md) 原始版本，本审查**未修改** `TODO.md` 及任何代码、配置、账本或服务）
- **审查范围**：[AGENTS.md](AGENTS.md)、[TODO.md](TODO.md)、[HANDOFF.md](HANDOFF.md)、[TRADING_SYSTEM_DESIGN.md](TRADING_SYSTEM_DESIGN.md)（含全部 ADR-013 至 ADR-037）、[README.md](README.md)、`review/` 历史审查与交接记录、`git` 提交历史与工作区变更、`knowledge_hub/`（蒸馏 JSON、bundles、每日 RSI 复盘、提案库）、`state/optimization/` 自动优化中心状态与 `loop.sqlite3`、四本影子账本与归档库（只读 `?mode=ro`）、`launchctl` 调度状态，以及可访问的历史 Antigravity Artifacts（`ict_factor_backtest_72d.md`）。
- **最高准则**：在既定风险约束（单策略风险资金上限 `$5,000`、保留 `$1,000` 储备、禁止摊平/反手报复）下，优先提高扣除手续费和滑点后的**可持续实际净盈利能力**。
- **证据声明**：本文所有账本盈亏均来自**本地影子模拟账本**（无券商实盘成交），历史分组与回测均属**已观察探索或研究诊断**，严禁当作已经验证的未来收益。

---

## 执行摘要

### 核心结论

1. **存在严重 P0 优先级倒挂**：Codex 在 `TODO.md` 中将 1 行四舍五入周评检查（`TD-001`）、已暂停推进的 Flow Contour Stage 1 取证（`TD-002`）、尚未拍板升级前的 Pro+ 兼容（`TD-003`）与 09:45 后仅 2 笔样本的反向重叠（`TD-005`）列为 P0，却**遗漏了三个迫在眉睫的运行/业务危机**：
   - **归档存储爆炸（~28–31 GiB/完整交易日）**：`state/research/` 在 2.5 个交易日内从 `11.5 GiB` 暴涨至 `77 GiB`，磁盘可用从 `340 GiB` 跌至 `265 GiB`；按当前增速将在 **约 8–9 个完整交易日（2027 年 1 月初，早于 1/18 订阅切分）打满磁盘**。
   - **`2027-01-18` Nightwatch Pro vs Pro+ 付费生死线（仅剩约 14–15 个交易日）**：`TODO.md` 没有任何关于订阅决策、ADR-037 提速后是否撞穿 Pro `100k units/月` 配额、以及 Pulse WS vs Pro 15s REST 不可替代性否证的交付物。
   - **Flow 决策凭证 100% 静默丢失与每日 RSI 第七/八节永久阻断**：实盘 Nightwatch Heatmap 载荷无 `bucket_at` 键，[flow_evidence.py](flow_evidence.py#L43) 硬编码 `data["bucket_at"]` 并用 `except Exception: return None` 静默吞错（导致 12/24 `flow_heatmap_5m` 为 `0` 分片、全部 6 笔 MAIN + 15 笔 F1 均无快照）；同时 ADR-037 升至 `flow-gex-ict-1.3` 后，[flow_spread_review.py](flow_spread_review.py#L204) 与 [flow_contour_review.py](flow_contour_review.py#L883) 因 35 笔旧版 `1.2` 样本永久触发 `阻断 {'unverified_version': 35}`。
2. **最大盈利杠杆缺失**：四本影子账本截至 2026-12-24 收盘累计 **`-$9,979.28`**（Lab 标准化压力后 **`-$15,325.50`**），`0/4` 过门禁。其中全仓库样本最快、机制最硬的杠杆——**Flow MAIN 入场价差 `<= 3.5%`（`+$545.76` vs `>3.5%` 亏 `-$4,166.76`）+ `$5,000` 压舱**——未列入 `TODO.md` 研究候选；而 `TD-004`、`TD-005` 则分别存在强混杂与定性偏差。
3. **重“功能扩建与子集删选”、轻“风控修复、退出凸性与减负”**：系统已膨胀至约 `92,173` LOC（69 个根 `.py` = `58,975`、3 个 `.html` = `6,372`、47 个测试 = `26,826`）和 `8` 个已安装 LaunchAgent。多处已开发功能未真正接线验收（`--observe-exits` 未配入 plist、`junkman_distiller.py` 连续 10 天静默回退 `offline_baseline`、`OPT-0026` 滞留 `APPROVED` 阻断未来 `repair/gex_buyer` 入队、`agent_review.py` 正则拒绝 `tests/*.py`）。
4. **评估与晋级管线结构性死锁**：[strategy_trials.json](strategy_trials.json) 四家族均 `"complete": false`（`G8_TRIAL_HISTORY` 永久拦截晋级）；[optimization_eval.py](optimization_eval.py) 存在 `$4,000` vs Flow `$7,500` 冲突、`FIELDS` 无法表达特征过滤、单笔超 5s/跨日/部分平仓作废整日、以及 `G0 >= 60` 对低频策略构成死锁等问题，且缺 Stage-1 快速证伪（Futility Stopping）。

### 四视角独立审查摘要

| 审查视角 | 核心发现 | 关键共识 / 张力 |
|---|---|---|
| **量化研究员** | 四引擎各自盈利阻断明确：Flow 宽价差失血（`>3.5%` 亏 `-$4,166.76`）；GEX 15m 标的超额显著为负 **`-47.76 bp`**（CI `[-76.31, -17.32]`）且 `>=10:30` 首笔同样大亏 `-$1,879.96`、`qty>=4` 占 75.3% 亏损；SPX Vertical 赔率倒挂（`+$57` vs `-$108`）；Pulse `c83003d` 后 12 笔仅亏 `-$204`（58.3% WR），共享 `ExitWeights` 移动锁利把买方右尾截断。 | **共识**：先修 `flow_evidence.py:43`、版本分层、`optimization_eval.py` 与 Flow 价差主实验。<br>**张力（Pulse）**：产品/风控倾向暂停实盘研发并拒绝为 Pulse 升 Pro+；量化建议保留**零成本离线**共享 `ExitWeights` 凸性研究（既有 9 日 `2.03` 亿行报价）。 |
| **风控负责人** | 检出多项未入 `TODO.md` 的硬伤：无组合级总风控阀（16 日峰值同时风险 `$10,096`、单向 `$7,440`、MDD `$9,236.58`）；Flow `$7,500` 违规（16/16 天超 `$5,000`）；GEX `$0.04/边` 16.25× 漏记手续费、无张数上限（达 30 张）、`day_pnl` 按开仓日漏计 1DTE 当日亏；Pulse 无日损锁/冷却/版本字段；三买方引擎宽点差 `HOLD_STOPS_ON_HOLD` 静默暂停止损无告警；Pro+ `null` 遗漏 3 处崩溃/永久锁死/Fail-Open 隐患；4 项历史审查未闭环。 | 强调所有资金、费用、版本、静默止损告警与 `G8` 死锁修复必须先于任何策略放量；实盘券商接入维持硬冻结。 |
| **系统架构师** | 实测 `state/research/` `77 GiB`（`session_versions/` `36 GiB`、`shards/` `35 GiB`、`index.sqlite3` `3.0 GiB`、`gap_chunks/` `2.1 GiB`），根因是 100% 重复双写 + 无冲突微秒键全量写 `WITHOUT ROWID` `key_versions` 引发 `33–45M QUEUE_DROP/日`；定位 `flow_evidence.py:43` `KeyError('bucket_at')`、`optimization_data.py:44` `minute_limit` 自限流（65/90 阻塞）、`OPT-0026` 阻塞 `repair/gex_buyer`、`agent_review.py:39` 拒审 `tests/*.py`、`--observe-exits` 未接线。 | 优先止血磁盘与修复证据链路，避免在损坏/阻塞的管道上持续采集与自动跑任务。 |
| **产品负责人** | `92k LOC`、`8` 个 LaunchAgent、`15+` 辅助研究/UI 子系统围着 4 个负期望模拟引擎空转。必须在 `2027-01-18` 前拍板 Pro vs Pro+（默认留 Pro 季付 `$220/季`）；建议停用 `--tail-observe --tail-discord`、暂停 `--develop` 自动编码、归档僵尸子系统、清理 `rsi_proposals.json` 脏数据，把带宽聚焦 Flow MAIN 与 GEX Buyer。 | 主张“做减法”：停止新增低 ROI 旁路研究（如 `TD-009` 单日案例），聚焦能最快证伪/证实正期望的两套 Pro 原生引擎。 |

### 四引擎当前盈利能力、风控与执行诊断矩阵（截至 2026-12-24 收盘，本地影子模拟）

| 引擎（账本） | 累计笔数 / 天数 | 胜率 / 模拟净额 / PF | 压力净额（Lab） | 15m 标的超额 (CI95) | 核心盈利阻断 | 核心风控 / 记账 / 执行缺口 |
|---|---:|---:|---:|---|---|---|
| **SPX Vertical**（`shadow_book.sqlite3`） | 11 / 11d（均 `ver=NULL`） | 54.5% / `-$199.00` / 0.63 | `-$419.00` | `-1.59 bp` (10/11, `[-15.48, +12.90]`) | 赔率倒挂：6 赢均 `+$56.83` vs 5 亏均 `-$108.00`（4 笔 `SPOT_INVALIDATION` 均 `-$131.50`）；`TRAILING_PROFIT_LOCK_25_PERCENT` 在 `$24` 摩擦下锁成 `+$6/+$26`；频率极低（~0.6 笔/日）。 | 73 日回测已铺好底（仅差 `10u` 补洞 + 退出试点）却闲置未决；历史 `NULL` 版本不可晋级。 |
| **Pulse T3+**（`pulse_t3_book.sqlite3`） | 57 / 11d（`c83003d` 后 12 笔） | 36.8% / `-$3,414.00` / 0.66（`c83003d` 后：58.3% / `-$204.00`） | `-$3,984.00` | **`+1.21 bp`** (57/57, `[-4.73, +7.46]`) | `c83003d` 前占 94% 亏损（`-$3,210`）；之后 10/12 笔被 `ExitWeights`（`+10%` 武装 `+3%` 1-tick）截断在 `-12.1%~+11.6%`（3 笔 15s 跳穿转亏），0/12 触 `+30%`。 | **无 `strategy_version` 列**；无 `DAILY_LOSS_LIMIT_USD`；无日最大笔数/冷却；单笔高达 `$2,000`（旧版 `$2,820`）；`atr_5m==0` 无现货止损兜底；紧急告警预节流吞错；重度依赖 Pro+ WS。 |
| **GEX Buyer**（`gex_buyer_book.sqlite3`） | 62 / 16d（60 `NULL`, 2 `1.1`） | 40.3% / `-$2,745.28` / 0.43 | `-$5,168.80`（std `-$3,008.80`） | **`-47.76 bp`** (31/62, **`[-76.31, -17.32]`** 显著负) | `<10:30` 为 `+$468.60` (65% WR, `n=20`)，`>=10:30` 崩塌为 `-$3,213.88` (28.6% WR, `n=42`，其中首笔也亏 `-$1,879.96`)；`initial_qty>=4` 亏 `-$2,066.92`（75.3% 总亏）；`0/62` 分批止盈，`W/|L|=0.68`。 | `$0.04/边` 16.25× 漏记费用（差 `$263.52`）；`min_ask=0.05` 无张数上限（达 30 张）；`day_pnl` 按开仓日漏计 1DTE 当日亏；宽点差静默暂停止损无告警；缺 5 步 CoT/`loss_reflection`。 |
| **Flow MAIN**（`flow_book.sqlite3`） | 103 / 18d（50 `NULL`, 47 `1.2`, 6 `1.3`） | 35.9% / `-$3,621.00` / 0.75 | `-$5,753.70` | `-1.56 bp` (56/103, `[-24.81, +25.26]`) | `spread <= 3.5%` 为正（`n=67, +$545.76`），**`>3.5%` 亏 `-$4,166.76`**；反向重叠 `n=10, -$1,899.12`（7/10 在窄价差内亏 `-$1,032.98`）；`+50%` 才武装移动止盈导致 `+15%~+49%` 大量回吐（`-$2,200.48`）。 | `$7,500` 上限违背 `$5,000` 规则（16/16 天越界，峰值 `$7,427`）；`-$500` 日损不计浮亏；允许同标的反向双买；12/24 决策快照 100% 丢失；日报第七/八节被 `1.3` 升级永久阻断；缺 CoT/`loss_reflection`。 |
| **合计（MAIN）** | **233 笔** | **`-$9,979.28`** | **`-$15,325.50`** | `0/4` 通过正式晋级门禁 | — | 无组合级总风险/总日损熔断（16 日峰值 `$10,096`、单向 `$7,440`、`gex`×`flow` `r=+0.453`）；`F1_SHADOW` 另计 272 平仓 `-$13,556.28` + 72 无报价。 |

### 无法访问或不可核验的信息边界

以下信息本次审查**无法访问或未执行外部核验**，结论中已避免猜测：
1. **Codex 私有对话历史与推理过程**：仅以仓库内 `TODO.md`、`HANDOFF.md`、`review/` 文件与 Git 提交为据。
2. **早期无 `.md` Artifact 留存的历史 Antigravity 会话**：本机 brain 目录仅检索到 1 份持久 Artifact（`b31471dd-c402-4261-9397-f473dc618b53/ict_factor_backtest_72d.md`）。
3. **缺失的原始群聊记录**：`knowledge_hub/raw/` 中缺失 `2026-12-22.jsonl` 与 `2026-12-23.jsonl`（因 `com.mytradingstrategy.discord-relay` 常驻守护 12/23 晚才安装）。
4. **真实券商成交与执行质量**：模拟账本仅用 Ask 进 / Bid 出与固定费率假设，无法验证限价挂单排队、部分成交、极端跳空与撤单滑点。
5. **实盘账户当前配额与官方切分条款原文**：本次严格不调用任何付费/外部 API，未实时拉取 `/v1/discover`；`2027-01-18` 定价表与 `flow-files` 计费原文需在付款前核对官方最终公告。

---

## A. 遗漏的待办项目（`AUD-001` 至 `AUD-020`）

> 类别标签说明：`【已确认的工程缺陷】`、`【历史遗留任务】`、`【尚未验证的研究假设】`、`【独立提出的新建议】`。

### AUD-001 · 研究归档存储爆炸（~28–31 GiB/日）与双写/队列拥塞治理
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P0**
- **来源证据**：`du -sh state/research` 实测 `77 GiB`（12/21 为 `11.5 GiB`）：`session_versions/` `36 GiB`（`2026-12-22.sqlite3` 16G、`2026-12-23.sqlite3` 16G、半日市 `2026-12-24.sqlite3` 2.8G）、`shards/` `35 GiB`（`pulse_option_quote` 17G + `ws_option_quote` 16G = 33G、`flow_ws_revision` 2.5G、`pulse_flow_ws` 392M）、`index.sqlite3` `3.0 GiB`（12/21 仅 969M；`shards` 201,694、`shard_tickers` 3,630,372、`archive_gaps` 604,092）、`gap_chunks/` `2.1 GiB`；`df -h .` 仅余 `265 GiB`（较 12/21 `340 GiB` 在 2.5 个交易日蒸发 `75 GiB`）；[nightwatch_stream.py](nightwatch_stream.py#L1277-L1301) 与 [spx_pulse_desk.py](spx_pulse_desk.py#L2174-L2183)、[L2242-L2248](spx_pulse_desk.py#L2242-L2248)、[L2371-L2379](spx_pulse_desk.py#L2371-L2379) 100% 重复双写；[research_archive.py](research_archive.py#L1110-L1240) 对 ~1.6 亿条永不冲突的微秒唯一键逐条读写 `WITHOUT ROWID` `key_versions` B-tree；12/22 丢包 `45.5M`（含 `decision` 3、`pulse_gex_live` 120、`spx_forecast_v2` 10、`stream_health` 14,528）、12/23 丢包 `33.4M`、12/24 记录 `UNCLEAN_SHUTDOWN`（`pid=17513`）；另含未清理的 `state/.pack-1221/`（1.0G）、`spx_tail_observer.sqlite3`（768M，[tail_observer.py](tail_observer.py#L537) 只删不 `VACUUM`）、`gex_buyer_snapshots.sqlite3`（323M）、`shared_heatmap_cache.sqlite3`（124M）、`spx_radar.sqlite3`（123M）；以及 [storage-optimization-codex-v2-2026-12-21.md](review/storage-optimization-codex-v2-2026-12-21.md) 遗留的 [compact_research_archive.py](compact_research_archive.py#L302) 全日内存加载与源分片 SHA-256 缺检问题。
- **当前状态**：活跃恶性膨胀中，无任何自动留存或清理机制。
- **为什么值得做**：按 ~28–31 GiB/完整交易日估算，**8–9 个完整交易日内（早于 `2027-01-18`）将打满磁盘**，直接拖垮全部 8 个常驻服务和影子账本写入；且 `AsyncArchiveTap` 阻塞导致关键决策与连接健康记录静默丢失。
- **预期收益或解决的问题**：消除盘满宕机风险、压降单日归档至 `< 1–2 GB`、清零核心决策与持仓报价 `QUEUE_DROP`、保障后续回放证据完整。
- **实施难度**：中（2–3 天，含回归测试与升级 `work/optimization-release` 遵守 ADR-033 顺序）。
- **前置依赖**：无（需用户批准变更存储规则与清理策略）。
- **验收标准**：① 消除 `ws_option_quote`/`pulse_option_quote` 与 `flow_ws_revision`/`pulse_flow_ws` 冗余双写（或仅归档持仓/观察合约，更新 ADR-033）；② append-only 唯一微秒键高频流跳过 `key_versions` B-tree 查重；③ 建立已结清 `session_versions/*.sqlite3` 收盘清理、旧分片 TTL 与辅助 SQLite 定期修剪/`VACUUM`；④ 修复 `compact_research_archive.py` 流式读取与 SHA-256 校验；⑤ 连续 3 个完整交易日单日增量 `< 2 GB`、关键/持仓 `QUEUE_DROP == 0` 且无 `UNCLEAN_SHUTDOWN`。

### AUD-002 · 修复 `flow_evidence.py:43` `KeyError('bucket_at')` 静默吞错导致 Flow 决策快照 100% 丢失
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P0**
- **来源证据**：[flow_evidence.py](flow_evidence.py#L43) 硬编码 `data["bucket_at"]` 且 [L54-L56](flow_evidence.py#L54-L56) `except Exception: return None` 静默吞错；实盘 Nightwatch 载荷（已核验 `shared_heatmap_cache.sqlite3` 与 `gex_buyer_snapshots.sqlite3`）只有 `generated_at` **没有 `bucket_at`**（[flow_strategy.py](flow_strategy.py#L436-L439) 做了回退）；`state/research/index.sqlite3` 实测 `flow_heatmap_5m` 为 **`0` 分片**，12/24 全部 6 笔 MAIN 与 15 笔 F1 `flow_entry_evidence` 均为 `snapshot: None`（`flow_snapshot_link_missing: 6`）；[tests/test_flow_evidence.py](tests/test_flow_evidence.py#L39) 合成夹具人造了 `bucket_at` 漏测；另 [flow_evidence.py](flow_evidence.py#L148) 缺传 `storage_format`。
- **当前状态**：活跃故障（100% 触发），直接导致 ADR-036 与 `TD-002` 失效。
- **为什么值得做**：不修此 Bug，每多等一个交易日就多损失一天的精确绑定证据，`TD-002` 永远验收不过。
- **预期收益或解决的问题**：恢复 Flow 每笔开平仓的精确快照凭证归档，消除静默失败盲区。
- **实施难度**：低（< 0.5 天）。
- **前置依赖**：无。
- **验收标准**：① 改用 `data.get("bucket_at") or data.get("generated_at")`；② 异常记录计数/告警而非静默 `return None`；③ 读取路径传递 `storage_format`；④ 增补无 `bucket_at` 真实载荷回归测试；⑤ 下个有 Flow 入场交易日 `flow_heatmap_5m` 分片 `> 0` 且 `flow_snapshot_link_missing == 0`。

### AUD-003 · 修复 ADR-037 升级 `flow-gex-ict-1.3` 后每日 RSI 第七/八节与 `flow_o2_review.py` 永久阻断
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P0**
- **来源证据**：提交 `9581e75`（ADR-037）将 `flow_strategy.py:32` 升为 `flow-gex-ict-1.3`；[2026-12-24.md](knowledge_hub/rsi_reviews/2026-12-24.md) 第七、八节均报 `证据不足，暂不比较。阻断 {'unverified_version': 35}`；[flow_spread_review.py](flow_spread_review.py#L194-L222) 与 [flow_contour_review.py](flow_contour_review.py#L869-L955) 从硬编码 `2026-12-17` 扫全部 MAIN 并把 `1.2` 的 35 笔判为 `unverified_version` 后阻断整份报告；[flow_o2_review.py](flow_o2_review.py#L67) 同样跳过 47 笔 `1.2` 交易。
- **当前状态**：活跃回归故障，未来每个交易日都会继续阻断。
- **为什么值得做**：Flow 是当前最核心的盈利研究引擎；升级轮询频率后直接弄瞎了每天自动监控 `flow_spread`（价差 <=3.5%）与 `flow_contour` 的仪表盘。
- **预期收益或解决的问题**：恢复每日 Flow 价差、Contour 与 O2 报告，且保持不同版本严格隔离不混算。
- **实施难度**：低（0.5–1 天）。
- **前置依赖**：无。
- **验收标准**：三份报告工具均改为按 `strategy_version` 分层汇总（对齐 `flow_entry_review.py` 与 `s_tier_review.py` 口径）并支持 `--version`；离线复跑 `2026-12-24` 不再因旧版 `1.2` 阻断 `1.3` 或整表；相关单测全部通过。

### AUD-004 · `2027-01-18` Nightwatch Pro vs Pro+ 付费切分决策包（含 Pulse WS vs Pro 15s REST 否证）
- **类别**：`【独立提出的新建议】`
- **建议优先级**：**P0**
- **来源证据**：[nightwatch-pro-plus-gemini-review-2026-12-22.md](review/nightwatch-pro-plus-gemini-review-2026-12-22.md) 与 [response-2026-12-22.md](review/nightwatch-pro-plus-gemini-review-response-2026-12-22.md)；距 `2027-01-18` 切分仅剩约 `14–15` 个交易日；Pro 季付 `$220/季`（`$880/年`）vs Pro+ 月付 `$179/月` / 年付 `$1,599/年`（同周期增量 `$719–$800/年` ≈ `$3.17/交易日`，占 `$5,000` 单引擎袖口 `14%–16%/年`）；ADR-037 提速后四引擎 REST 月耗尚未核账（提速前已约 `3,000–8,000 units/日`）；官方 `dealer-gex/live` 与 `heatmap/live` 均属 Pro+ 权限（[spx_pulse_desk.py](spx_pulse_desk.py#L1466)）。
- **当前状态**：未启动，`TODO.md` 完全缺失该截止日期。
- **为什么值得做**：这是一笔直接影响净收益门槛的硬固定成本决策，错过 1/18 前的限免对照窗口将丧失零成本实测 Pulse WS 不可替代性的机会。
- **预期收益或解决的问题**：避免在四引擎全亏状态下盲目支付 `$719–$800/年` 沉没订阅费，同时确保留 Pro 时核心 REST 引擎不会撞穿 `100k units/月`。
- **实施难度**：中（2 天搭影子对照与计量脚本 + 10 个交易日采集）。
- **前置依赖**：整合升级后的 `TD-007`（ADR-037 分引擎 REST 计量）。
- **验收标准**：于 `2027-01-14` 前产出书面决策包：① 四引擎 ADR-037 实测日/月 units 账单；② >=10 个交易日 Pulse WS vs Pro 15s REST 降频影子对照结果；③ 明确 Go/No-Go：默认留 Pro 季付，除非优化 304/缓存后刚需月耗仍硬超 `90k` 或 Pro+ 专属臂扣压成本净期望 `>0` 且日均增量 `> $5–$6/日`。

### AUD-005 · 四引擎核心风控、资金上限与费用记账硬伤修复
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P0**
- **来源证据**：
  - **Flow**：[flow_paper.py](flow_paper.py#L26-L32) 允许 `MAX_OPEN_MAIN=5`、`$7,500` 上限（16/16 天突破 `AGENTS.md` 规定的 `$5,000` 袖口，峰值 `$7,427`）；[strategy_eval_gate.py](strategy_eval_gate.py#L57) 亦硬编码 `7500.0` 放大 `G5_TAIL_CVAR` 容限；`flow_paper.py:229-233` `-$500` 日损不计持仓浮亏；`flow_paper.py:252` 允许同标的反向双买（Call+Put）。
  - **GEX Buyer**：[gex_buyer_paper.py](gex_buyer_paper.py#L35-L39) `FEE_PER_CONTRACT_SIDE_USD=0.04`（`$0.08 RT` vs 标准 `$1.30 RT`，16.25× 漏记，累计少记 `$263.52`）；[gex_buyer_strategy.py](gex_buyer_strategy.py#L1442)、[L1478-L1484](gex_buyer_strategy.py#L1478-L1484) `min_ask_usd=0.05` 无张数上限（历史达 30 张，`qty>=4` 贡献 `75.3%` 总亏损 `-$2,066.92`）；[gex_buyer_paper.py](gex_buyer_paper.py#L114-L119) `day_pnl` 按 `session_date_et`（开仓日）而非平仓日统计，1DTE 当日平仓亏不触发当日 `-$500` 熔断。
  - **Pulse T3**：[pulse_t3_paper.py](pulse_t3_paper.py#L39-L43)、[L134-L195](pulse_t3_paper.py#L134-L195) 零 `DAILY_LOSS_LIMIT_USD`、零日最大笔数/冷却、单笔 Ask 上限 `$20`（`$2,000` = 40% 袖口）、且**完全缺少 `strategy_version` 字段**（全部落入 `unknown`）。
  - **组合层**：四账本完全隔离，无跨引擎总风险/总日损熔断（16 日实测峰值同时风险 `$10,096`、单向 `$7,440`、单日最差 `-$2,354.62`、MDD `$9,236.58`、`gex`×`flow` `r=+0.453`）。
- **当前状态**：全部未修复、未入 `TODO.md`。
- **为什么值得做**：风控规则与真实账本/评估口径严重脱节，直接导致失真盈亏、隐性尾部放大及正式评估因资金违规反复中断。
- **预期收益或解决的问题**：消除虚高模拟盈亏、堵住低价大张数与无熔断爆仓口子、统一四引擎可比风险与版本边界。
- **实施难度**：中（2–3 天，变更均需升策略版本号并保留历史记录不倒填，且写 ADR）。
- **前置依赖**：用户批准具体资金/张数上限调整方案。
- **验收标准**：① Flow 压入 `$5,000`（`$4,000` 可用）并对齐 `strategy_eval_gate.py`；② GEX 手续费修正为 `$0.65/边`、增加张数硬上限、`day_pnl` 改为平仓 ET 日口径；③ Pulse T3 增加 `strategy_version`、日损锁与防复仇冷却；④ 书面完成组合级熔断规范设计（实盘前必建）。

### AUD-006 · Flow MAIN 主盈利冻结实验：入场价差 `<= 3.5%` + `$5,000` 约束 + 反向互斥正交对照
- **类别**：`【尚未验证的研究假设】`
- **建议优先级**：**P0**
- **来源证据**：只读复算 `state/flow_book.sqlite3` 全量 103 笔 MAIN：`spread <= 3.5%` 为正（`n=67, 43.3% WR, +$545.76`），`3.5–7%` 亏 `-$2,475.36`（`n=28`），`>7%` 亏 `-$1,691.40`（`n=8`），合计 **`>3.5%` 亏 `-$4,166.76`（超总亏损 100%）**；[four-engine-profitability-gemini-review-response-2026-12-22.md](review/four-engine-profitability-gemini-review-response-2026-12-22.md) 2×2 交叉表证实“无序结构”亏损的 `88.5%` 与宽价差强混杂；7/10 笔反向重叠落在 `<=3.5%` 内（`-$1,032.98`）。
- **当前状态**：`TODO.md` 完全缺失该主假设（仅保留了 `TD-002` Contour 和 `TD-005` 重叠）。
- **为什么值得做**：Flow 样本速度最快（18d 103 笔）、纯 Pro REST 零 Pro+ 依赖、宽价差跨越摩擦是全系统最大可量化失血源。
- **预期收益或解决的问题**：直接攻击 `-$4,166.76` 的点差摩擦与逆向选择失血，同时拆解“价差 vs 反向互斥 vs 结构”的真实独立增量。
- **实施难度**：中（2–3 天冻结评估配置与正交对照臂）。
- **前置依赖**：`AUD-003`（日报分层）、`AUD-005`（`$5,000` 资金约束）、`AUD-007`（评估器特征扩展与匹配对照）。
- **验收标准**：正式冻结 A（`$5,000` 基线）、B（`spread <= 3.5%`）、C（`B` + 反向互斥 `TD-005`）、D（`B` + 非无序）四臂并行前向观察；强制过 ADR-034 匹配随机跳过检验与 Stage-1（15–20 交易日）无效终止门；压力净期望为负或置换 `p > 0.30` 则立即终止。

### AUD-007 · 解除 `strategy_trials.json` `G8` 永久死锁与 `optimization_eval.py` 评估器结构性缺陷
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P0**
- **来源证据**：[strategy_trials.json](strategy_trials.json) 四家族全部 `"complete": false` 且缺 ADR-034/035/037 与新版本登记，导致 [strategy_eval_gate.py](strategy_eval_gate.py#L927-L961) `G8_TRIAL_HISTORY` 永久阻断 `PROMOTE_READY`；[optimization_eval.py](optimization_eval.py#L17) `FIELDS={"minute","sign","quantity"}` 无法表达 `spread_pct`/`gex_structure`/`score`/`is_0dte`/Contour；[L67-L78](optimization_eval.py#L67-L78) 单笔超 5s 报价/跨日/部分平仓即作废整日；[L105-L127](optimization_eval.py#L105-L127) `$4,000` 上限与 Flow `$7,500` 冲突中止 90 日队列；[L211](optimization_eval.py#L211) 版本号微调即重置 90 日钟；[strategy_eval_gate.py](strategy_eval_gate.py#L929) `G0 >= 60` 对 SPX Vertical（90 日期望 ~56 日）与严过滤 GEX（~45 日）构成死锁，且缺 Stage-1 快速证伪（Futility Stopping）。
- **当前状态**：`strategy_lab.md` 第 4 条持续提醒未补核，`TODO.md` 未收录。
- **为什么值得做**：不解开这把锁，**哪怕某个策略真能稳定赚钱，也永远拿不到 `PROMOTE_READY`**；同时坏假设被迫拖满 90 个交易日（约 4.3 个月）。
- **预期收益或解决的问题**：建立可运行、可证伪、防多次窥视的晋级评估闭环（Stage-1 15–20 日快杀、Stage-3 不放宽防过拟合终审）。
- **实施难度**：中–高（3–4 天 + ADR 修订）。
- **前置依赖**：`AUD-005` 资金口径确认。
- **验收标准**：① `strategy_trials.json` 完成历史核账与截点闭环（或明确新纪元）；② `optimization_eval.py` 支持白名单特征、按数据源分级报价鲜度、跨日/部分平仓标注而非整日作废；③ 写入 ADR 修订 `G0` 低频口径并引入单向 Stage-1 无效终止门；④ 回归单测通过。

### AUD-008 · 解除 `OPT-0026` 长期滞留 `APPROVED` 导致的 `repair/gex_buyer` 入队永久死锁
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P1**
- **来源证据**：`state/optimization/loop.sqlite3` 中 `OPT-0026` 绑定旧基线 `139ea51` 仍为 `APPROVED`（其修复已在 `1ad13cf`/`93417d6` 合入主干，`work/optimization-release` 已升级至 `9581e75`）；[optimization_loop.py](optimization_loop.py#L426-L427) 校验 `base["source"] != result["release_source"]` 导致永远报 `wrong_release` 无法转 `DEPLOYED`；周评过期逻辑仅标 `REVIEW`（不标 `APPROVED`）为 `STALE`；[optimization_loop.py](optimization_loop.py#L73-L82) `enqueue()` 遇 `APPROVED` 直接 `return`，永久阻断未来所有 `repair/gex_buyer` 任务。
- **当前状态**：已确认潜伏，12/26 周评后仍会维持 `APPROVED`。
- **为什么值得做**：消除自动优化中心针对 `gex_buyer` 修复任务的静默瘫痪。
- **预期收益或解决的问题**：正确结案历史审批任务，恢复队列健康与状态可信度。
- **实施难度**：低（0.5 天）。
- **前置依赖**：`TD-001`（12/26 首次周评核对）。
- **验收标准**：增加受审计的人工结案/跨基线 `SUPERSEDED` 命令与单测，将已合入主干的 `OPT-0026` 正确关闭（顺带清理重复的 `OPT-0027`），确认 `repair/gex_buyer` 可重新正常入队。

### AUD-009 · 修复 Alpaca 免费分钟线补录 `minute_limit` 自限流 Bug（65/90 标的日卡死）
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P1**
- **来源证据**：`state/optimization/view.json` 显示 `gaps.status = {checked: 25, minute_limit: 65}`，造成 Flow `47/103`、GEX `31/62` 笔缺 15m 标的 K 线；[optimization_data.py](optimization_data.py#L44-L45) 与 [L122-L134](optimization_data.py#L122-L134) 在无等待同步循环里触发 `>=5 req/60s` 后直接置 `feed.block = "minute_limit"` 中止整轮剩余全部任务（虽日预算允许 50 次/日，实际每轮只跑 5 个）。
- **当前状态**：活跃数据缺口，持续拖低研究覆盖率。
- **为什么值得做**：零 API 成本即可补齐近半数 Flow/GEX 的 15m 标的收益标签，直接提高 `strategy_lab.py` 和 `TD-011` 统计效力。
- **预期收益或解决的问题**：1–2 个交易日内清空 65 个积压标的日，而非拖延数周。
- **实施难度**：低（0.5 天）。
- **前置依赖**：无。
- **验收标准**：在请求间按 60s 窗口做节流等待（或按 Alpaca 免费限额合理调整分钟上限，仍严守 50/日与暂停文件检查）；重跑后 Flow/GEX 15m 覆盖率显著上升且单测通过。

### AUD-010 · 将 `--observe-exits` 接入 `manage_schedule.py` 并部署至 `pulse-desk.plist`（解锁 `TD-006`）
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P1**
- **来源证据**：ADR-034 在 [spx_pulse_desk.py](spx_pulse_desk.py#L4173) 实现了 `--observe-exits`（平仓后保留 WS 报价 30m15s），但 `manage_schedule.py` 无对应参数，`~/Library/LaunchAgents/com.mytradingstrategy.pulse-desk.plist`（12/15 安装）未启用；同时 [gex_buyer_monitor.py](gex_buyer_monitor.py#L365-L377) 与 [nightwatch_stream.py](nightwatch_stream.py#L645-L653) 仍平仓即停采/退订。
- **当前状态**：已开发未部署，`TD-006` 处于空转前置缺失状态。
- **为什么值得做**：不补平仓后 30m 连续报价，就永远无法科学评估 GEX/Pulse 早退、延后退出或移动锁利放宽。
- **预期收益或解决的问题**：以极低/零额外配额获取未来平仓样本的 `+1/+5/+15/+30m` 真实 Bid 证据。
- **实施难度**：低（0.5 天）。
- **前置依赖**：**强依赖 `AUD-001`**（须先解决归档双写与队列拥塞，避免额外订阅加剧丢包）。
- **验收标准**：决策采用 Pulse `--observe-exits` 或 GEX/Flow 平仓后 5m 间隔 REST 补采（~3u/笔）；接线后连续 3–5 日采集并用 `strategy_lab.py --exit-coverage` 核验有效覆盖 `>= 90%`。

### AUD-011 · GEX Buyer & Pulse T3 共享 `ExitWeights` 买方凸性修复离线研究 + GEX `-47.8bp` 负超额归因
- **类别**：`【尚未验证的研究假设】`
- **建议优先级**：**P1**
- **来源证据**：[gex_buyer_strategy.py](gex_buyer_strategy.py#L151-L165)、[L536-L547](gex_buyer_strategy.py#L536-L547)（两引擎共用）在 `+10%` MFE 即武装 `trailing_stop = +3% + 0.65*(peak-10%)`（1-tick 确认）；实测 GEX `0/62` 分批止盈、`W/|L|=0.68`（28 笔移动止盈均峰 `+20.6%` 均净仅 `+$34.83`）；Pulse `c83003d` 后 10/12 笔被移动止盈截断在 `-12.1%~+11.6%`（0/12 触 `+30%`）；同时 GEX `<10:30 ET` `+$468.60 (65% WR)` vs `>=10:30 ET` `-$3,213.88 (28.6% WR)`（首笔也亏 `-$1,879.96`），15m 标的超额 `-47.76 bp`。本地已归档 9 日 `2.03` 亿行 `pulse_option_quote` 与 `gex_option_quote`。
- **当前状态**：已具备 0 API 消耗离线因果回放条件，但受 `TD-014` 一刀切暂停影响未启动。
- **为什么值得做**：期权买方必须靠右尾正偏态盈利，当前移动棘轮疑似在系统性摧毁两套引擎的凸性；同时必须查明 GEX `-47.76 bp` 是追高衰竭还是信号完全反向。
- **预期收益或解决的问题**：判断两套引擎究竟是“退出改好就能救活”，还是“底层信号本就应淘汰/反转”。
- **实施难度**：中（2–3 天离线回放脚本）。
- **前置依赖**：无（纯离线只读现有归档；可与 `TD-004`、`TD-011` 合并分析）。
- **验收标准**：严格因果回放多档锁利武装线（如 `+20%/+25%/+30%`）在扣标准费与压测下的净期望、`W/|L|` 与回撤；产出 1m/3m/5m/15m 衰减曲线拆解 GEX `<10:30`、`qty<=2` 与再入效应（并输出否定/肯定结论）。

### AUD-012 · 四项历史代码审查收尾与盘中验收闭环
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P1**
- **来源证据**：
  1. [post-upgrade-codex-review-2026-12-21.md](review/post-upgrade-codex-review-2026-12-21.md) & `response-2026-12-21.md`：提交 `139ea51` 已上线 `work/optimization-release`，[HANDOFF.md](HANDOFF.md#L62) 仍标“待复审”，无 R2 闭环报告；
  2. [daily-trade-review/report-r2.md](review/daily-trade-review/report-r2.md) & `HANDOFF.md`：提交 `2d1e4b0` 已修 R2，未执行 R3 独立复审；
  3. [spx-tail-observer/report-R3.md](review/spx-tail-observer/report-R3.md) & `HANDOFF.md`：`d35e241` 未记录 Antigravity R3 签收，Stage A 5 日质量关未关即合并了 B/C；
  4. [market-data/HANDOFF.md](review/market-data/HANDOFF.md)：提交 `ef66646`（Alpaca 补缺、WS 鲜度、SPX 1m 复用）**从未经过任何独立审查**，盘中命中率与延迟无验收记录；另含 `review/quote-health/`、`review/tail-quality/` 盘后实测未签收。
- **当前状态**：均处于“已合入生产运行但审查/验收未签收”的悬空状态。
- **为什么值得做**：消除高风险基础模块（时间校验、归档退出、复盘对账、多源行情复用）的盲区。
- **预期收益或解决的问题**：确保已部署代码经过完整独立复核并关闭历史债。
- **实施难度**：低–中（1–2 天只读复审，可并行）。
- **前置依赖**：`AUD-014`（如使用 `agent_review.py` CLI）。
- **验收标准**：对 `139ea51`、`ef66646`、`2d1e4b0` 完成独立复核与签收记录；`quote-health`/`tail-quality` 补验收（若 Tail 按 `AUD-015` 停用则直接标冻结归档）。

### AUD-013 · `HOLD_STOPS_ON_HOLD` 静默暂停止损缺告警、Pulse 告警预节流吞错与 Discord 渠道误回退
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P1**
- **来源证据**：[flow_strategy.py](flow_strategy.py#L84)、[gex_buyer_strategy.py](gex_buyer_strategy.py#L179)、[flow_monitor.py](flow_monitor.py#L1006-L1029)、[gex_buyer_monitor.py](gex_buyer_monitor.py#L831-L850)、[spx_pulse_desk.py](spx_pulse_desk.py#L3235-L3256) 在宽点差 `>15%` 挂起止损时**零运维告警**（仅 `market_monitor.py:1571` 上报 `QuoteHealth`）；[pulse_t3_paper.py](pulse_t3_paper.py#L293-L301) 在 `atr_5m==0` 时 `stop_loss_spot==0` 无现货止损兜底；`spx_pulse_desk.py:3239-3255` 在 `deliver_event` 成功前即更新 `_last_t3_urgent_at` 且 `except Exception: pass` 吞错；[discord_notifier.py](discord_notifier.py#L45-L54) 与 [L550-L563](discord_notifier.py#L550-L563) 除 `tail` 外全部频道缺配时静默回退到 `DISCORD_SPX_WEBHOOK_URL`，且 `deliver()` 缺 `BEGIN IMMEDIATE`。
- **当前状态**：活跃风险隐患，未入 `TODO.md`。
- **为什么值得做**：流动性抽干/暴跌瞬间正是止损最关键的时刻，静默挂起 + 吞告警会导致仓位裸奔。
- **预期收益或解决的问题**：确保任何异常挂起止损或投递故障能及时触达操作员，防止运维信息污染主交易频道。
- **实施难度**：低（1 天）。
- **前置依赖**：无。
- **验收标准**：三买方引擎连续 `HOLD_STOPS_ON_HOLD` 接入 `ops`/`fault` 告警；Pulse 仅在投递成功后更新节流时间；`ops`/`report` 等关键频道关闭静默回退或显式告警；单测覆盖。

### AUD-014 · 修复 `agent_review.py:39` `ALLOWED` 正则拒绝 `tests/*.py` 与子目录
- **类别**：`【已确认的工程缺陷】`
- **建议优先级**：**P1**
- **来源证据**：[agent_review.py](agent_review.py#L39) `ALLOWED` 仅允许根目录单层 `.py/.md/.html`，而提交 `df7c03d` 已将 47 个测试迁入 `tests/`，中继代码位于 `discord_relay_extension/`，导致任何带测试或中继改动的提交在 `agent_review.py:137` 被阻断；另 [review-hardening/r01-9d70579832/report.md](review/review-hardening/r01-9d70579832/report.md) 记录真实 `--send` CLI 路径仅用替身测试。
- **当前状态**：跨智能体审查工具链部分瘫痪。
- **为什么值得做**：恢复 Antigravity → Codex 独立审查闭环（直接支撑 `AUD-012` 与后续所有修复送审）。
- **预期收益或解决的问题**：解除提交送审阻断，保持双智能体协作工具可用。
- **实施难度**：极低（1–2 小时）。
- **前置依赖**：无。
- **验收标准**：更新 `ALLOWED` 白名单支持 `tests/*.{py,cjs}` 与 `discord_relay_extension/` 受控文件；补安全与路径回归测试；运行一次真实 dry-run 核验包含测试文件的提交可通过预览。

### AUD-015 · 系统减负与噪音清理：停用低 ROI 实时旁路、暂停 `--develop` 并清理 `rsi_proposals.json`
- **类别**：`【独立提出的新建议】`
- **建议优先级**：**P1**
- **来源证据**：当前仓库 `~92k` LOC / `8` 个 LaunchAgent，而 4 引擎全亏 `-$9,979.28`：① `pulse-desk.plist` 仍在实时跑 `--tail-observe --tail-discord`（`768 MB` DB + 实时告警，但 [TRADING_SYSTEM_DESIGN.md](TRADING_SYSTEM_DESIGN.md) 第 3 节明令禁止 15:59 尾盘彩票实盘执行）；② `optimization.plist` 开启 `--develop` 每周最多 3 次 Codex 启动，28 任务/44 运行仅交付 1 行 `round(..., 4)` 修复；③ `knowledge_hub/rsi_proposals.json` 含 3 组重复项（`-430e4b`/`-77804d`/`-8fb42b` vs `-v1`）、2 项已部署却仍标 `CANDIDATE` 的 `c83003d` Pulse 项，且 [daily_rsi_review.py](daily_rsi_review.py#L857) 拼出不存在的 `gex_buyer.py`/`flow.py` 路径；④ [knowledge_hub/config.json](knowledge_hub/config.json) 显示 `"with_password_gate": false` 配置漂移（与代码强校验口径不一致，易误导）。
- **当前状态**：高噪音、高维护税持续运行中。
- **为什么值得做**：资源有限时，做减法与修 Bug 同等重要；停掉零盈利路径的旁路可立刻释放存储、告警注意力与 Codex 额度。
- **预期收益或解决的问题**：降低运维复杂度、消除假提案污染与配置误导、把注意力聚焦到核心盈利问题。
- **实施难度**：低（0.5–1 天）。
- **前置依赖**：用户明确授权修改 LaunchAgent 与配置。
- **验收标准**：① 移除 `pulse-desk.plist` 的 `--tail-observe --tail-discord`；② `optimization.plist` 保留 `--free-data`、暂停 `--develop` 直到主实验稳定；③ 修复 `daily_rsi_review.py:857` 并去重更新 `rsi_proposals.json`；④ 对齐 `knowledge_hub/config.json` 与 CF 分享站密码门事实。

### AUD-016 · SPX Vertical 73 日因果回测试点决策与卖方赔率失衡诊断（`spx_backtest.py`）
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P2**
- **来源证据**：ADR-013/014 已完成 64d 历史归档（`spx_bars_1m_history`、`spx_heatmap_5m_history`）+ `462` 条 `spx_option_pit_quote` 入场报价（56 个候选日）；`state/research/spx_exit_quote_plan_2026-12-13.json` 显示仅缺 `10 units` 补洞（`2026-10-01`）+ `40 units` 首笔试点（50 日全量 `1,957 units`）。现行实盘仅 `0.6 笔/日`（11d 11 笔），且 [spread_exit.py](spread_exit.py#L194-L209) `TRAILING_PROFIT_LOCK_25_PERCENT` 导致平均赢 `+$56.83` vs 输 `-$108.00`。
- **当前状态**：沉没工程已就绪，自 12/13 搁置至今，`TODO.md` 未收录。
- **为什么值得做**：不利用既有 56 天归档做退出回放，实盘按 0.6 笔/日需等待 100+ 交易日才能验证卖方赔率失衡。
- **预期收益或解决的问题**：仅花 50 Pro units 即可明确 `spx_backtest.py` 是否有价值继续推进，或果断归档。
- **实施难度**：低（试点本身 0.5 天；全量跑完需授权 1,957 units）。
- **前置依赖**：用户授权花费 50 Pro units（或在确认月余量充足后执行）。
- **验收标准**：二选一明确拍板：① 执行 `10u` 补洞 + `40u` 退出试点并决定是否扩展至 20–50 日检验去/放宽 25% 锁利；② 正式标注归档冻结 `spx_backtest.py`。

### AUD-017 · 已过观察门槛的被动研究模块质量体检与去留裁决（Radar / Tail / Skew / Forecast / Ignition）
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P2**
- **来源证据**：只读实测显示多项旁路已越过 ADR 5 日检查点却无人复核且**质量告急**：
  - **SPX Radar**（5d `12/17–23`，`128 MB`）：`radar_review.py` 返回 `NO_COMMON_SAMPLE`（`0/5` 共同有效日，因 `non-live or missing quote mode` / `MISSED_WINDOW` / `stale`）；
  - **SPX Tail**（6d `12/16–24`，`768 MB`）：几乎全部检查点未达 60 源秒认证（仅 1/6 日 `CP_55=STAGE_A_OBSERVED`）；
  - **`skew_history`**（`spx_pulse_desk.sqlite3` 已满 **9 天** `12/14–24` 2,960 行，跨过 5 日激活门槛，从未评估 `rr25_nday_z` / `Liq` / `Ep.4`）；
  - **Forecast V1（8d）& V2（7d，369 帧）**：均已跨过 ADR-016 5 日检查点未评分，且 `spx_forecast_ui.html:521` 留有 `RANK_LETTER[trigId]` Bug；
  - **Ignition**（4d，313 事件，差 1 天满 5d）。
- **当前状态**：长期“只采不评”，持续消耗磁盘与维护注意力。
- **为什么值得做**：避免把磁盘和注意力浪费在连基础数据质量门槛都过不了的观察模块上。
- **预期收益或解决的问题**：一次性用 0 API 消耗体检所有被动旁路，保留真有信号价值的（如 `skew_history`），停用/冻结失效项。
- **实施难度**：低（1 天离线体检）。
- **前置依赖**：无。
- **验收标准**：输出 5 模块一页式体检表，对每项明确给出“修复继续 / 离线保留 / 停采冻结”裁决。

### AUD-018 · 补录 Junkman 高实证假设与本地 74 日因果回测发现至研究队列
- **类别**：`【尚未验证的研究假设】`
- **建议优先级**：**P2**
- **来源证据**：
  1. [knowledge_hub/distilled/2026-12-11.json](knowledge_hub/distilled/2026-12-11.json) & `rsi_proposals.json`：`n=548` 实证 **14:45–16:00 ET Put-Ask 对冲陷阱**（裸空 WR `38.1%`，需 `-GEX`+`<VWAP`）与 **Put-Wall 接飞刀护栏**（裸多 `31.0%` vs 叠 `intent_imbal >= +0.15` `75.0%`）；
  2. `distilled/2026-12-11.json` + `bundles/2026-12-24_bundle.json`：`12:00 ET` 破前高分水岭 + `15m` 平顶 + HTF CISD；
  3. `bundles/2026-12-18_bundle.json`：跨指数（`SPY+QQQ+SPX`）巨量正 Gamma“泥潭”方向买方否决（直指 GEX `-47.8bp`）；
  4. `distilled/2026-12-12.json`：等距伪墙安慰剂对照 + `<$75k` 小单扫单簇（`flow_ws_revision` 可先测 SPX）；
  5. 历史 Artifact `ict_factor_backtest_72d.md`（本地历史研究记录）（74 天零 API SPX 因果回测）：`AM_1ST_1M_IFVG_INV × NEG_GEX`（13d, `+12.80pt`, `PF=3.64/net2=2.88`）与显著负期望反例护栏 `AMT_BOX_JUDAS`（`t_day=-2.78`, `16.7% WR`, `-6.16pt`）。
- **当前状态**：散落在旧蒸馏 JSON、bundle 与历史 Artifact 中，`TODO.md` 完全未提及。
- **为什么值得做**：避免已有高投入研究成果跨会话流失，尤其 `跨指正 Gamma 否决` 与 `AMT_BOX_JUDAS` 反例护栏可能解释现有买方引擎亏损。
- **预期收益或解决的问题**：提供下一阶段经因果初筛的高质量备选假设池（不与 P0/P1 主线抢带宽）。
- **实施难度**：中（视具体假设，每项 1–2 天离线初筛）。
- **前置依赖**：先完成 P0/P1 止血与 `AUD-006`、`AUD-011` 主实验。
- **验收标准**：在 `TODO.md` 挂入低优先待选池；每次只挑 1 项做严格因果离线初筛与安慰剂对照，禁止同时堆砌多项调参。

### AUD-019 · Junkman 知识蒸馏与运维基础设施缺口治理
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P2**
- **来源证据**：① `GEMINI_API_KEY` 与 `OPENAI_API_KEY` 均未配置，[junkman_distiller.py](junkman_distiller.py#L1185-L1208) 连续 **10 个记录日（12/13–12/24）静默回退 `offline_baseline`**（零看图蒸馏、零告警），且 `12/22–23` 原始群聊因 `discord-relay` 12/23 晚才装常驻而永久缺失；② `logs/discord_relay.stderr.log` 记录过 `8787` 端口 `Address already in use` 冲突；③ `junkman_web.py`（8788）无 LaunchAgent 且当前未运行；④ `rsi-2026-12-11-shadow-cot-reflection` 仅在 SPX/Pulse 落地，`gex_buyer_paper.py` 与 `flow_paper.py` 缺 5 步 CoT/`loss_reflection`；⑤ `tests/test_spx_radar_ui.cjs` 缺 Playwright/`CHART_JS` 且截图写入仓库 `review/spx-radar/`，`test_ignition_ui.cjs` 未集成进统一测试命令。
- **当前状态**：多处低烈度运维债悬空。
- **为什么值得做**：明确工具定位，避免“以为每天在自动看图蒸馏，实际已空转 10 天”的假安全感。
- **预期收益或解决的问题**：要么恢复真实多模态蒸馏与可观察告警，要么果断简化为按需手动工具。
- **实施难度**：低（1 天）。
- **前置依赖**：无。
- **验收标准**：① 明确是否配置 LLM Key，若无 Key 须在日志/UI 显式标 `LLM_UNCONFIGURED`；② 决定是否为 `junkman_web.py` 添加 LaunchAgent 并确保 `discord-relay` 无双实例端口冲突；③ 将 `test_spx_radar_ui.cjs` 输出改到临时目录；④ 排期决定是否补齐 Flow/GEX 的 CoT 字段。

### AUD-020 · 实盘/券商模拟执行前置工程与 Flow ICT 实时计费门禁（硬冻结）
- **类别**：`【历史遗留任务】`
- **建议优先级**：**P3（硬冻结门禁）**
- **来源证据**：[AGENTS.md](AGENTS.md) 与 [README.md](README.md) 规定的实盘六大前置（持久状态机、幂等对账、原子多腿价差单、成交确认 `broker_order_id`、断线恢复、真实券商预览集成测试）；[flow-ict-exit/HANDOFF.md](review/flow-ict-exit/HANDOFF.md) 遗留 `UNVERIFIED_LIVE_BILLING_AND_PREMARKET`（NVDA 分钟 ISO 报 HTTP 400、成功计费权重未核实）。
- **当前状态**：正确保持未开工，但未在 `TODO.md` 显式写明解锁门槛。
- **为什么值得做**：防止后续会话在 4 引擎仍为负期望时提前写券商对接代码或误开 `--ict-shadow-rest`。
- **预期收益或解决的问题**：严守安全红线，杜绝过早工程投入。
- **实施难度**：高（仅在解锁后评估）。
- **前置依赖**：**至少 1 套引擎实现扣费+压测后正期望，并通过 Stage-2/3 正式样本外门禁及人工审批**。
- **验收标准**：在 `TODO.md` 长期保留为硬冻结条目，未达成前置条件前禁止实施。

---

## B. 现有 `TODO.md` 需要修改的项目（逐条复核 `TD-001` 至 `TD-014`）

| 编号 | 原优先级 · 状态 | 建议变更 | 修改理由与具体证据 |
|---|---|---|---|
| **TD-001** | P0 · 等周评 | **降级 → P2**，补充 `AUD-008` 关联 | `OPT-0026`/`0027` 是同一行 `round(..., 4)` 修复，`OPT-0025` 是 1 根缺 bar 修复，`OPT-0028` 属于已暂停的 Pulse。仅需 12/26 周评后 5 分钟例行核对，不配占 P0；且需补注 `OPT-0026` 会在 `9581e75` 上因 `wrong_release` 死锁（见 `AUD-008`）。 |
| **TD-002** | P0 · 等盘中证据 | **降级 → P2**，前置挂接 `AUD-002`/`003` | 不修 `flow_evidence.py:43`（`KeyError('bucket_at')`）和 `flow_contour_review.py:883`（`unverified_version: 35`），下个交易日必然复现 100% 缺快照 + 整表阻断；且 Contour Stage 1 本身很弱（`C2=-$153.20`、`BC2 vs B` 0 可替换日），Stage 2 已暂停。 |
| **TD-003** | P0 · 切换前核查 | **调整 → P1（受 `AUD-004` 门控）+ 扩充 3 处遗漏漏洞** | ① 默认建议 1/18 留 Pro，未定升级前不宜列 P0；② 原描述漏掉 3 处致命点：[nightwatch_client.py](nightwatch_client.py#L291-L294) 非整数 header 裸 `int()` 崩溃、[flow_monitor.py](flow_monitor.py#L144-L145) `not client.monthly_remaining` 永久锁死 `QUOTA_GUARD`、[research_backfill.py](research_backfill.py#L1846) 多处裸 `int()`，以及四引擎运行期 `monthly_remaining is None` **失效开放（Fail-Open）** 风险（`market_monitor.py:1477`、`gex_buyer_monitor.py:803`、`flow_monitor.py:1519`、`spx_pulse_desk.py:3032`），须引入经 `/v1/discover` 认证的显式 `quota_unlimited: bool`。 |
| **TD-004** | P0 · 待评审 | **调整 → P1，去混杂并合并至 GEX 综合治理** | 实测 15 笔再入确亏 `-$1,333.92`（13/15 亏），但 `>=10:30` **首笔也亏 `-$1,879.96`**（`n=27`）、`qty>=4` 亏 `-$2,066.92`（75.3% 总亏），15m 超额 `-47.76 bp`。单独禁再入仍亏 `-$1,411`（标准费 `-$1,675`）。须与 `AUD-005`（费用/张数封顶）及 `AUD-011`（`<10:30` + 凸性）联合检验。 |
| **TD-005** | P0 · 待评审 | **降级 → P2，改写为风控卫生规则** | 10 笔确亏 `-$1,899.12`，但 **8/10 在 09:45 前**（仅 2 笔 `-$352.40` 在 09:45 后），且同标的同刻买 Call+Put 付双倍价差本就是风控/逻辑卫生缺陷。不应排在 `spread <= 3.5%`（`+$546` vs `-$4,167`）之前当 P0 独立研究；直接并入 `AUD-006` 作互斥护栏。 |
| **TD-006** | P1 · 待核查 | **保留 P1，标注被 `AUD-010` 阻塞** | `--observe-exits` 尚未接入 `manage_schedule.py` 与 `pulse-desk.plist`，现在跑 `--exit-coverage` 只会重复得到 0% 覆盖。 |
| **TD-007** | P1 · 待核查 | **升级 → P0（并入 `AUD-004`）** | ADR-037 提速后是否撞穿 Pro `100k units/月` 直接决定 `2027-01-18` 能否留在 Pro，属于最高优先级业务审计。 |
| **TD-008** | P1 · 待评审 | **降级 → P3，拆分数据源现实** | 实测 `flow_trades_poll` 只存 `at_ask`（33/33），个股/ETF Flow 无法历史回放双侧确认；仅 `flow_ws_revision`（SPX，`14.6M` 行）保留全方向。 |
| **TD-009** | P1 · 待评审 | **取消 / 延后 → P3** | 12/24 QQQ 单日 `n=1` 案例研究，高过拟合风险、违背反单日拟合纪律，且依赖暂停中的 Contour。 |
| **TD-010** | P1 · 待评审 | **降级 → P2/P3，缩小范围** | Pulse T3 已买 ATM（`pulse_t3_paper.py:114`），GEX Buyer 已限 `<=0.5%` OTM（`gex_buyer_strategy.py:1357`），仅 Flow 买 OTM 且缺历史同步 ATM 报价。 |
| **TD-011** | P2 · 待评审 | **升级 → P1，扩至 GEX + 尾盘×Gamma** | 0 API 消耗、极低成本，直接检验 Flow 逆向选择（1–3m 延迟入场）与 GEX `-47.76 bp` 衰减形态；补上 Junkman 12/24 `[18:38]` 尾盘×Gamma 切片。 |
| **TD-012** | P1 · 待评审 | **降级 → P2，重写目标** | 12/13–12/24 连续 10 天全跑 `offline_baseline` 零读图且缺 12/22–23 原文，抽查初筛文本收益低；应转向治理蒸馏管道本身（`AUD-019`）。 |
| **TD-013** | 暂停 · Stage 2 | **保持暂停，补全前置** | 除 `TD-002` 外还须补 `AUD-002`/`AUD-003`/`AUD-007`；且 Stage 1 证据弱于 `AUD-006`（`spread <= 3.5%`）。 |
| **TD-014** | 暂停 · Pulse T3 | **保持实盘开发暂停，补例外与 1/18 触发** | 允许两项例外：① 立即修 P0 风控缺口与 `strategy_version`（`AUD-005`）；② 允许 0 API 消耗离线共享 `ExitWeights` 凸性研究（`AUD-011`）。明确挂接 `2027-01-18` 去留裁决（`AUD-004`）。 |

---

## C. 已完成、重复或建议取消/冻结的项目

### 1. 已完成但状态未同步/未结案
- **`OPT-0026`**（`lab_events.py` 分位数 4 位小数平局修复）：代码已于 `1ad13cf` + `93417d6` 合入主干，仍滞留 `APPROVED` 并阻塞队列（见 `AUD-008`）。
- **`tests/test_research_archive_compaction.py:1255`**：12/22 HANDOFF 记录的失败项已在 `a03632f` 修复固定写入时间。
- **`flow-ict-exit` R2 审查缺陷（`FIC-R2-01` / `FIC-R2-02`）**：已在 HEAD 修复（仅剩真实计费权重/盘前覆盖门禁，见 `AUD-020`）。
- **`rsi_proposals.json` 已部署项**：`rsi-auto-pulse_t3-execution_slippage-14338e`、`rsi-auto-pulse_t3-bad_regime_entry-879866` 已在 `c83003d` 上线，仍错误标为 `CANDIDATE`。

### 2. 重复项
- **`OPT-0027`（`REVIEW`）与 `OPT-0026`（`APPROVED`）**：修复完全相同的 `lab_events.py` 平局精度 Bug。
- **`rsi_proposals.json` 3 组重复提案**：`-430e4b` / `-77804d` / `-8fb42b` 分别与对应 `-v1` 重复。
- **Flow 4 份每日重叠报告**：`flow_entry_review`（含已被证伪的 09:45 臂）、`s_tier_review`、`flow_spread_review`、`flow_contour_review` 口径分散重叠，建议收敛。

### 3. 建议取消、停用或正式冻结的低 ROI 项
- **`TD-009`（12/24 QQQ 单日触墙案例）**：建议取消/冰封至 P3（单日 `n=1` 过拟合风险高）。
- **Flow `09:45` 时间过滤独立推进（`flow-entry-abcd-v1` D 臂）**：已被 12/22 独立等暴露置换检验彻底证伪（前向超额 `-$2.09`, `p=0.498`；历史质检 `-$50.65`, `p=0.567`），建议退出候选池。
- **SPX Tail Observer 线上实时运行与推送（`--tail-observe --tail-discord`）**：建议从 `pulse-desk.plist` 移除并冻结（设计文档禁止 15:59 彩票实盘、6 日几乎无认证分钟、占 768 MB 存储）。
- **SPX Forecast V1 / V2 新开发** & **Flow ICT Shadow（`--ict-shadow-rest`）**：显式列入冻结归档区，避免跨会话误重启。
- **自动优化中心 `--develop` 自主调用 Codex 编码**：在核心数据/策略稳定前建议暂停（保留 `--free-data` 免费补数），避免继续把额度耗在 1 行舍入琐事上。

---

## D. 存在依赖关系或暂时被阻断的项目

```mermaid
flowchart TD
    AUD001["AUD-001 存储爆炸与双写止血 (P0)"] --> AUD010["AUD-010 接线 --observe-exits (P1)"]
    AUD010 --> TD006["TD-006 退出后报价覆盖验收 (P1)"]
    TD006 --> EXIT_LIVE["在线退出策略改进验证"]

    AUD002["AUD-002 flow_evidence KeyError 修复 (P0)"] --> TD002["TD-002 Contour 凭证验收 (P2)"]
    AUD003["AUD-003 Flow 1.3 版本分层修复 (P0)"] --> TD002
    AUD003 --> AUD006["AUD-006 Flow 价差<=3.5% 主实验 (P0)"]

    AUD005["AUD-005 四引擎风控/费用/版本修复 (P0)"] --> AUD007["AUD-007 解除 G8 死锁与评估器缺陷 (P0)"]
    AUD005 --> AUD006
    AUD007 --> AUD006
    AUD007 --> TD013["TD-013 Contour Stage 2 (暂停)"]

    TD007["TD-007 ADR-037 REST 额度审计 (P0)"] --> AUD004["AUD-004 2027-01-18 Pro/Pro+ 决策包 (P0)"]
    AUD004 --> TD003["TD-003 Pro+ null 6处兼容 (P1)"]
    AUD004 --> TD014["TD-014 Pulse T3 最终去留"]

    AUD008["AUD-008 OPT-0026 死锁清理 (P1)"] --> GEX_REPAIR["未来 repair/gex_buyer 任务入队"]
    AUD009["AUD-009 Alpaca minute_limit 修复 (P1)"] --> LAB15["Flow/GEX 15m 覆盖与 TD-011 精度"]
    AUD014["AUD-014 agent_review 允许 tests/ (P1)"] --> AUD012["AUD-012 4项历史审查闭环 (P1)"]

    AUD006 --> LIVE_GATE["至少 1 引擎扣费+压测正期望且过 Stage 2/3"]
    AUD007 --> LIVE_GATE
    LIVE_GATE --> AUD020["AUD-020 实盘/券商接入 (P3 冻结)"]
```

| 被阻断项 | 阻断原因 / 前置依赖 | 当前影响 |
|---|---|---|
| `TD-006`（退出覆盖） | 被 `AUD-010`（未接线）阻断，而 `AUD-010` 被 `AUD-001`（存储与队列拥塞）阻断 | 无法评估 GEX/Pulse 早退与延后退出 |
| `TD-002`（Contour 凭证）与每日 Flow 第七/八节 | 被 `AUD-002`（100% 丢快照）+ `AUD-003`（`unverified_version: 35`）双阻断 | 每日复盘无法比较价差与 Contour，下一交易日必复现 |
| `AUD-006`、`TD-013` 及**一切正式晋级** | 被 `AUD-005`（`$5k` vs `$7.5k`、缺版本）+ `AUD-007`（`G8` 死锁与 `optimization_eval.py` 缺陷）阻断 | 无法启动正式 90 日/Stage-2，也无法拿到 `PROMOTE_READY` |
| `TD-003` 与 `TD-014` 去留 | 依赖 `AUD-004`（整合 `TD-007` 的 1/18 决策包） | 未定是否升级 Pro+ 前做兼容属于盲目排序 |
| 未来 `repair/gex_buyer` 自动任务 | 被 `AUD-008`（`OPT-0026` 滞留 `APPROVED`）阻断 | GEX 自动修复入队瘫痪 |
| Flow/GEX 全样本 15m 覆盖与 `TD-011` 精度 | 被 `AUD-009`（Alpaca `minute_limit` 自限流）阻断 | 47/103 Flow 与 31/62 GEX 缺 15m 标签 |
| `AUD-020`（实盘券商接入 / `--ict-shadow-rest`） | 被“至少 1 引擎过扣费+压测正期望及 Stage 2/3”硬阻断 | 保持严格原型只读/模拟边界 |

---

## E. 独立推荐的 Top 10 优先级

按 **“生存风险（爆盘/截点） → 已确认阻断性故障 → 对扣费后可持续净盈利的边际影响”** 排序：

1. **`AUD-001`（P0）**：止血 `77 GiB`（~28–31 GiB/日）归档存储爆炸、双写与 `QUEUE_DROP`（8–9 交易日爆盘红线）。
2. **`AUD-002` + `AUD-003`（P0）**：修 `flow_evidence.py:43` `KeyError('bucket_at')` 与 ADR-037 致每日 Flow 第七/八节永久阻断。
3. **`AUD-004` + `TD-007`（P0）**：启动 `2027-01-18` Nightwatch Pro vs Pro+ 决策包（ADR-037 分引擎 REST 实测 + Pulse WS vs Pro 15s REST 否证）。
4. **`AUD-005`（P0）**：修复四引擎风控与记账硬伤（Flow `$5,000` 压舱、GEX 真实费率/张数封顶/平仓日日损、Pulse 日损锁与 `strategy_version`）。
5. **`AUD-007`（P0）**：打通统计评估与晋级底座（`strategy_trials.json` `G8` 闭环、`optimization_eval.py` 扩展、低频 `G0` 修订 + Stage-1 无效终止门）。
6. **`AUD-006`（P0）**：立项并冻结 Flow MAIN 主盈利实验（`entry_spread <= 3.5%` + `$5,000` 资金约束 + 反向互斥 `TD-005` 正交对照）。
7. **`AUD-011` + `TD-004` + `TD-011`（P1）**：GEX/Pulse 共享 `ExitWeights` 买方凸性离线回放（利用既有 9 日 `2.03` 亿行归档，0 API 消耗）+ 1m/3m 衰减曲线 + GEX `<10:30` / 再入 / 张数联合诊治。
8. **`AUD-009` + `AUD-008` + `AUD-015`（P1）**：疏通运维与减负（修 Alpaca `minute_limit`、解 `OPT-0026` 死锁、停用 Tail 实时推送与 `--develop` 噪音、清理 `rsi_proposals.json`）。
9. **`AUD-010` + `TD-006` + `AUD-013`（P1）**：安全启用退出后 30m 报价观察并验收覆盖率，补齐静默暂停止损告警、Pulse 告警节流 Bug 与 Discord 频道防误回退。
10. **`AUD-012` + `AUD-014` + `AUD-016`（P1/P2）**：修复 `agent_review.py` 测试路径白名单、闭环 4 项历史未签收代码审查，并对 SPX 73 日回测 50u 试点做 Go/Archive 拍板。

---

## F. 未来 1 周、2 周、1 个月的建议路线图

### 第 1 周（2026-12-26 – 2027-01-01）· 止血与修路
- **12/26 周评后**：花 5 分钟完成 `TD-001` 核对，并立即执行 `AUD-008` 解除 `OPT-0026` 死锁。
- **P0 工程止血**：落地 `AUD-001`（停冗余双写 + 微秒键跳过 `key_versions` + 清理旧 `session_versions` + 辅助库留存/VACUUM）、`AUD-002`（`flow_evidence.py:43`）、`AUD-003`（Flow 第七/八节与 O2 按版本分层）。
- **工具疏通与减负**：修 `AUD-009`（Alpaca `minute_limit` 节流，清空 65 个积压标的日）与 `AUD-014`（`agent_review.py` 白名单）；经用户批准执行 `AUD-015`（停用 `--tail-observe --tail-discord`、关 `--develop` 留 `--free-data`、修 `daily_rsi_review.py:857` 并清理 `rsi_proposals.json`）。
- **启动 1/18 采集**：开始记录 `TD-007` ADR-037 分引擎 REST 日耗，并搭建 `AUD-004` Pulse WS vs Pro 15s REST 并行影子对照。

### 第 2 周（2027-01-02 – 2027-01-11）· 风控校正、退出诊断与拍板前取证
- **风控与告警加固**：经批准落地 `AUD-005`（Flow `$5,000` 压舱、GEX 真实费用/张数上限/平仓日日损、Pulse 日损锁与 `strategy_version`）和 `AUD-013`（宽点差静默止损告警、Pulse 告警节流、Discord 渠道防护）。
- **退出证据上线**：在 `AUD-001` 验证连续 3 日磁盘稳定且核心零丢包后，启用 `AUD-010`（`--observe-exits` 或 GEX/Flow 5m 延后 REST 补采）开始积累 `TD-006`。
- **零成本离线量化攻坚**：跑完 `AUD-011` + `TD-011` + `TD-004`（GEX/Pulse 共享 `ExitWeights` 凸性回放、1m/3m 衰减曲线、GEX `<10:30` / 再入 / 张数拆解）以及 `AUD-017`（Radar/Tail/Skew/Forecast/Ignition 一次性质量体检）。
- **晋级管线解死锁**：完成 `AUD-007`（`strategy_trials.json` 闭环、`optimization_eval.py` 扩展、低频 `G0` 与 Stage-1 Futility Gate ADR）。

### 第 3–4 周 / 1 个月内（2027-01-12 – 2027-01-25）· 1/18 拍板与正式前向起跑
- **2027-01-14 前**：提交 `AUD-004` 决策包，拍板 1/18 留在 Pro 季付还是升 Pro+；**仅在决定升级时**执行完整 6 处 `TD-003` 改造，否则冻结 Pulse WS / 降级 Pro 方案。
- **冻结主盈利前向实验**：正式冻结并启动 `AUD-006`（Flow `spread <= 3.5%` + `$5,000` + 反向互斥正交对照）及经离线初筛通过的 GEX 改进臂（若 `AUD-011` 未通过则明确停改或重审底层信号）。
- **审查与历史债收尾**：闭环 `AUD-012`（复审 `139ea51`、`ef66646`、`2d1e4b0`）、拍板 `AUD-016`（SPX 73 日回测 50u 试点或归档）与 `AUD-019`（Junkman 蒸馏自动化或精简）。
- **月底检视**：按 Stage-1 无效终止纪律检视首批前向数据，果断淘汰负期望假设，严禁提前放宽实盘门禁。

---

## G. 与 Codex 当前判断存在分歧的地方及理由

| 议题 | Codex（`TODO.md`）判断 | 本审查独立判断 | 分歧理由与证据 |
|---|---|---|---|
| **1. 什么是真正的 P0？** | P0 为 `TD-001`（Optimizer 周评）、`TD-002`（Contour 凭证）、`TD-003`（Pro+ null）、`TD-004`（GEX 再入）、`TD-005`（Flow 重叠）。 | P0 必须是 `AUD-001`（77G 爆盘）、`AUD-002/003`（Flow 证据与日报已坏）、`AUD-004+TD-007`（1/18 付费生死线）、`AUD-005`（风控费用硬伤）、`AUD-007`（评估死锁）、`AUD-006`（Flow 价差主杠杆）。 | Codex 漏掉了会直接打爆磁盘、错过付费截止日与弄瞎日报的急性问题，却把 1 行四舍五入检查和已暂停子系统的取证放在 P0。 |
| **2. Flow 第一优先该研究什么？** | 关注 Contour（`TD-002/013`）与 10 笔反向重叠（`TD-005`）。 | 第一优先必须是 **`entry_spread <= 3.5%` + `$5,000` 压舱**（`AUD-006`），`TD-005` 作互斥护栏并入，Contour 留 Stage 1 被动观察。 | 全量 103 笔中 `spread > 3.5%` 亏 **`-$4,166.76`**（超总亏 100%），而 Contour `C2` 修正后为 `-$153.20`、`BC2 vs B` 0 可替换日，差距悬殊。 |
| **3. `TD-004` / `TD-005` 的混杂与定性** | 视作独立的 P0 研究课题。 | `TD-004` 必须与 `<10:30`、张数上限联合拆解；`TD-005` 应改为风控卫生护栏并降级至 P2。 | GEX `>=10:30` 首笔也亏 `-$1,879.96`、`qty>=4` 占 75.3% 总亏；Flow 反向重叠 8/10 在 09:45 前，本质是不该同时买双向付双倍价差。 |
| **4. 工程缺陷与“未上线验收”混同研究** | 将 `TD-006`、`TD-012` 当普通核查/评审写，未追踪底层接线与配置缺失。 | 必须先把工程前置修通再验收：`--observe-exits` 未配进 plist；蒸馏连续 10 天 `offline_baseline` 且缺 2 日原文。 | 在未启用采集、未配 LLM Key、日报被 `unverified_version` 阻断的情况下做核查，只会反复得到空结果或假结论。 |
| **5. Pulse T3 是否一刀切暂停（`TD-014`）** | 仅说按 ADR-034 暂停新策略开发。 | 同意暂停实盘开发与拒绝为 Pulse 盲目升 Pro+；但**不应阻断**① 立即修复 P0 风控与 `strategy_version` 缺口；② 零 API 消耗离线回放共享 `ExitWeights` 凸性（`AUD-011`）。 | `c83003d` 后 12 笔仅亏 `-$204`（58.3% WR），且 15m 超额 `+1.21 bp` 是四引擎唯一正值；共享退出函数同时决定 GEX Buyer 生死，9 日 `2.03` 亿行归档已躺在本地。 |
| **6. `TD-003` / `007` / `008` / `009` / `010` / `011` 排序与范围** | `TD-003` P0（4 文件）、`TD-007` P1、`TD-008/009/010` P1、`TD-011` P2。 | `TD-007` 升 P0；`TD-003` 改 P1（受 1/18 门控）并补齐 3 处遗漏漏洞（含 Fail-Open）；`TD-011` 升 P1；`TD-008/009/010` 降级或取消。 | 依据数据源事实（`flow_trades_poll` 无双侧、Pulse/GEX 已接近 ATM）与对净收益/生死线的真实杠杆重排。 |
| **7. 加法膨胀 vs 减法聚焦** | 在 92k LOC、8 个常驻服务、4 引擎全亏下，未提出任何停用/减负项，又新增 7 项研究。 | 明确推进系统减负（停用 Tail 实时推送、暂停 `--develop`、冻结僵尸子系统、清理 `rsi_proposals.json` 重复项）。 | 工程带宽和存储都是稀缺资源；只有砍掉零盈利路径的噪音，才能集中火力打穿 1–2 个扣费后正期望引擎。 |
