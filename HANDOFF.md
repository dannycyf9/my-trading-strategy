跨会话任务和下一步见 [TODO.md](TODO.md)。本页保留交接证据。

## 2027-01-01 PST · TD-032 等待 Antigravity 离线验收

- [本机验收报告](review/td032-pulse-ws/antigravity-acceptance.md) · ADR-061。基线 `dae6abd`，全仓 Python 1,013 项通过。重点核对 `nightwatch_stream.py` 和 `tape_research/ws_*.py` 的控制面隔离、退订待确认、换代、时序与 12 组独立状态。WS 默认关闭，未部署，禁止为验收重启 Pulse 或启动第二个采集器。
- 本机原 `watch --replace-flow` 下次自然启动加载 `tape_research/flow_discord.py`。仅 B-L2 模拟入场和 20% 组退出推至 Flow，开关在本机启用，克隆默认关闭。离线验收只用模拟投递，首条真实送达待核实。

- [Antigravity 评审稿](review/td032-flow-switch/design-review.md) · ADR-060。旧 flow-engine 无 OPEN，已禁用并卸载，历史保留。原 tape-pool-local 已以 `watch --replace-flow` 加载，休市退出 0。四账无仓，Pulse 进程不变。52 项跨日与 125 项旧 Flow 测试通过。不要重装旧服务或并行开第二个采集器。
- 2027-01-04 ET 先核 `work/tape-research/forward/status.json` 和独立库 requests、报价覆盖、共享限速与预留。上限每日 380 + 100 + 520，名义 17–21 分钟一轮，缺口不能算完整复刻。1/13 核第八交易日未决与双定价差额。无下单、无晋级。旧复盘仍读旧库。

## 2027-01-02 PST · TD-031 盘前 EP 扩池与催化剂归属

- [实施和验收报告](review/td-031-equity-swing/ep-dynamic-2027-01-02.md) · ADR-062。已为 1/4 ET 冻结 OpenD 名单。剔除优先股后与原池合并 2,334 只，新增 2,114。全仓 1,024 项通过。1/4 08:55 ET 核验 `premarket_ep/2027-01-04-sip.json` 的动态池状态、两池可比和候选数、新闻归属及卡片实收。16:35 ET 查下一日冻结文件。仅名单来自实际筛选，盘前行情和新闻仍待前向核验。
- [盘中切换记录](review/td-031-equity-swing/moomoo-cutover-2026-12-30.md) · ADR-054–056。保持 OpenD 登录及 README 隔离依赖。盘中前 6% 与盘前池分开，不用诊断排名补昨收。
- 四项任务从 main 读代码，共用 `work/equity-swing-dev/state/equity_swing`。SIP 盘前和盘后任务及 IEX 影子监控独立，勿重复启动、开启第二套 IEX 观察卡或另建账。保留 `recovery-20261229/` 和原预算锁，优化器互斥授权止于 2028-01-01 00:00 ET，调用方变更须复核。见[恢复记录](review/td-031-equity-swing/alpaca-recovery-2026-12-29.md)。
- 扩池后旧进程因 RUN_CONFIG_MISMATCH 受阻。原 110 只账本空仓，无预留，最后日结 12/29。保留 12/30 缺口，禁止推断无交易。另审日结连续性、股本和开盘证据。TD-016/017 限制不变。

## 2026-12-28 PST · OPT-0031 已批准，主工作区已修复

- [复验报告](review/opt-0031-2026-12-28.md)。`lab_events.path` 按未舍入价差取首次峰值。65 项相关测试分环境通过，3,320 个历史事件窗口复算一致。无交易规则变动。
- `work/optimization-release` 仍为 `74bc16f`，状态 APPROVED。若另获发布授权，应以原基线仅应用获批补丁并核对 `release_source`。主工作区包含新增测试与其他开发改动，整体指纹不匹配，不可直接登记部署。

## 2026-12-28 PST · TD-016 本地修复，完整日复验与 TD-017 待办

- [Codex 验收报告](review/td-first-day-acceptance-2026-12-28.md)。6 笔模拟全平 −$1,099.10。已提前执行，14:30 单次任务已暂停，勿重跑。12/31 补录未变。
- TD-016 的 109,985 个分片大小与 SHA-256 全通过，但 QUEUE_DROP 累计 404,896 条次，持仓期 SPX 指数 tick 缺 88 条。原缺口保留。勿清理、扩采或认定逐笔完整。
- [队列修复报告](review/td016-queue-fix-2026-12-28.md)。`research_archive.py` 解除了合流结束后持续刷盘，修复关停尾批竞态，Pulse 普通队列 163,840。三组模拟停写零丢弃，最大 133,496 条，749 项测试分环境通过。未重启、未部署。下次从工作树启动后核对完整日 QUEUE_DROP、持仓缺口、慢写日志和内存。
- TD-017 重开。`flow_monitor.py:585,719,724` 未传浮动盈亏，账本默认 0。下一步验证新鲜估值、同轮多单、缺失停开与事务复检。无证据证明今日误开。两项 P0 通过前停止扫位 CISD 与 TD-026 Phase-0A/B。续办范围见 `review/fractal-ultra-pro-spx-codex-cross-review-2026-12-27.md` 第 5 节。
- TD-002/005 精确绑定 MAIN 4/4、F1 3/3，扫描 59/78（入场时段 59/59），A/B/K/M 为 4/3/2/0。TD-018、030 无触发样本。TD-007 首日余量差 8,072 点，12/26 归档费用另计。TD-020 首轮通过，224 个窗口复算一致，15 分钟新增 31 个，今日 6/6，OPT-0030 已 STALE。

## 2026-12-27 PST · Pulse Desktop M0–M6 全部完成（含 Tauri 2 原生 macOS `.app` 与 ADR-045）

- **M6 已完成**（未 commit/push，基线 `main@ae3cfd3`，详情见 [M6 交付报告](review/pulse-desktop-m6-antigravity-report.md) 与 `TRADING_SYSTEM_DESIGN.md ADR-045`）：
  - 工具链：Homebrew `rustc 1.101.0` / `cargo 1.101.0`、`@tauri-apps/api` + `@tauri-apps/cli`。
  - 原生壳 [pulse-desktop/src-tauri/](pulse-desktop/src-tauri/)：严格 CSP（仅 `http://127.0.0.1:*` / `http://localhost:*`，`withGlobalTauri: false`）、最小能力权限、多屏独立副屏弹窗（白名单校验 + `window_bounds.json` 位置记忆）、本地生成 `.icns` 图标。产物：`pulse-desktop/src-tauri/target/release/bundle/macos/Pulse Desktop.app`（`9.91 MiB` arm64，已 `.gitignore`）。
  - 前端扩展：[runtime.ts](pulse-desktop/src/api/runtime.ts)（浏览器同源、Tauri 仅回环）、[PopoutShell.tsx](pulse-desktop/src/layout/PopoutShell.tsx)、[DesktopWorkspace.tsx](pulse-desktop/src/layout/DesktopWorkspace.tsx)（「预测副屏 / 大单副屏」按钮与 `1–4` / `r` / `Shift+R` / `Cmd+S` 快捷键）。
  - 后端加固：[spx_pulse_desk.py](spx_pulse_desk.py) `_allowed_local_origin()` 严格回环 CORS（缺失 `client_address` fail-closed，拒绝外域与远端 `OPTIONS -> 403`）；`_get_workspace()` 懒初始化修复了既有 3 项 mock service 单测兼容性。
- **全量验证（全绿）**：`cargo test` **5/5**；`tauri:build` **PASS**（`34.50s`）；`typecheck && build` **PASS**（`554ms`）；隔离全量 Python **`742/742 OK`（`skipped=3`，`23.692s`）**；`test_pulse_m5_acceptance.cjs` **7/7**（`0.00px` 对齐、`tick p95=0.10ms`）；`test_pulse_desktop_v2_e2e.cjs` **8/8**；Mock 双壳与旧 UI 全绿；**137 npm 包 + 380 Rust crates 零 AGPL/GPL-only**、**`secret_hits=0`**、`git diff --check` 通过；冻结模块哈希未变。
- **使用方式**：先起 `python3 -B spx_pulse_desk.py --host 127.0.0.1 --port 8765`（休市加 `--no-stream --no-research-archive --no-radar`），再执行 `open "pulse-desktop/src-tauri/target/release/bundle/macos/Pulse Desktop.app"`（或继续用浏览器 `/app/` 与手机端）。
- **下一步**：如需提交推送本次 M6 改动，或让 Codex 按 [M6 终审任务单](review/pulse-desktop-codex-m6-final-review-task.md) 做只读终审，请用户确认。

## 2026-12-26 PST · TD-007 夜航社逐笔归档

- `state/research/flow_files/` 的 12/16–24 七份 Parquet 已登记至 `index.sqlite3.flow_files`，76,780,917 行，4.979 GiB。只增独立表，未迁移旧归档。用 `work/flow-parquet-env/bin/python` 和 `ResearchIndexReader.iter_flow_trades` 事后查询。容量报告无漏登、失效或缺失。七日 SPX 首分钟与原文件一致，相关 119 测试通过。
- 本机 `flow-files` LaunchAgent 已安装，目录变动触发验证成功，另有每小时补查。新增下载须原子发布文件及 verified 回执。月底脚本逐份同步，已更新自动任务解释器和脚本校验值。离线模拟验证入库和防重复，未新增扣点。
- 12/26 晚余额 81,601 → 53,601。一次性 `research_flat_files` 28,000 点未计入旧分页补录表，评估盘中消耗时须单列。详见本地 `review/td-007-2026-12-nightwatch.md`。12/28 起核对全日遥测，下一次联网先重新 discover。
- 已按用户授权安排本机 12/31 17:30 PST 单次补录，脚本 `work/nightwatch-monthend-202612/close31.py`。限当晚 20:30 PST 前领取，可超过原研究预算，至少保留 3,000 点。优先 12/28–31 已发布缺口。离线预算、窗口及跳过已有日期检查通过。待以新增回执核账，勿重复启动。

## 2026-12-26 PST · TD-015 结案与研究核账（ADR-044）

- `work/optimization-release` 仍为 `74bc16f`。核实旧基线后 OPT-0026 已 RETIRED，审批文件未变，双审计与 quick_check 正常。内存副本可重新排队，未改变其他任务、部署或采集配置。
- TD-030 日报与 Lab 已按版本分 GEX A–E，等 1.2 样本验收。TD-004 `gex_entry_review.py` 历史 62 笔标准 −$3,008.80，四项过滤压力后仍负，均无充分匹配日。TD-019 `trial_audit.py` 核对 233 笔，仅 50 笔有版本且通过单笔检查。四家族 G8 均缺完整冻结记录，继续阻断晋级。
- TD-006 四个时点均无合格平仓后 WS Bid，等待 TD-016 稳态与授权。TD-023 观察模块质量表见本地 `review/td-research-audit-2026-12-26.md`，Ignition 待第 5 日复查。12/28 验收顺序见 TODO 首页。全量 Python 704 项，702 项直接通过，macOS 隔离与回环 HTTP 两项单独通过。Pulse UI 原改动保留，Node 四项通过。

## 2026-12-26 PST · TD-005 入场质量研究已接线

- ADR-043。主工作区新增 `flow_entry_quality.py`、MAIN 价差观察标签与每日 RSI 第九节。原交易规则未改。全量 695 项（694 通过，1 项 macOS 隔离单独通过），历史 1.2 / 1.3 版 A、B 与原价差报告一致。后续登记以 TD-019 为准。
- 1.2 窄价差净差 +$1,085.80，但压力净额 −$4.10。额外 +$738.20 来自剔除 4 笔过早的 Put，未证实 SPY 方向优势。见本地 `review/td-005-flow-entry-quality-2026-12-26.md`。1.4 首批结果见页首。盘中与日报读取主工作区，独立优化实例仍为 `74bc16f`，暂不晋级。
- 四引擎对照范围见 README。TD-030 已分版，GEX 前向 A 组截至 12/24 包含 16 笔无版本与 2 笔 1.1。1.2 须独立核验。

## 2026-12-26 PST · TD-020 手工补齐 Flow 47 笔

- `optimization_data.py`、`optimization_loop.py` 按 ADR-042 实现分钟限额等待、暂停与分批续跑。全量 688 项，687 通过，沙箱内跳过的 macOS 隔离测试单独通过。历史缓存离线回放首轮检查 5/60 → 50/60，恢复 15 分钟窗口 7 → 66，模拟等待 540 秒。周末自动调度仍不联网补数。
- `work/optimization-release` 已从 `6cd2f64` 升至 `74bc16f` 并恢复，21 个调度槽保留。备份在 `work/optimization-backups/6cd2f64-before-74bc16f-20261226/`。已核对部署指纹，实例定向测试 5/5 通过，`loop.sqlite3` 与 OPT-0026 审批文件字节不变。OPT-0030 未批准，下一次有效调度会按基线变化转为 STALE。
- 12/26 17:07–17:15 ET 经用户指定手动补录。按升级前备份库 12/24 最后一轮 repair 的 Flow 47 笔缺口匹配，43 个组合共 43 次 Alpaca 请求，滚动 60 秒峰值 5，零冲突。去重 649 根原生分钟线，内存重算开仓后 15 分钟覆盖 56/103 → 103/103。补录仅作事后标签，原日报和账本未改。核验见本地 `review/td-020-flow-backfill-2026-12-26.md`。

## 2026-12-26 PST · TD-001 周评核对完成

- 07:00 漏跑，09:49 在 `work/optimization-release`（基线 `6cd2f64`）补跑周评。11:16 经授权单独运行 `--scheduled --develop`。临时 launchd 作业重复唤起一次，仅多做本地检查，已注销。核对 `state/optimization/loop.sqlite3` 的 launches 当日仅 1 次，周末 1/1，全周 3/3，quick_check 正常。原调度未改，早先周报（研发前快照）和 OPT-0030 提醒均 PENDING。
- OPT-0030（Flow）→ REVIEW。候选修正 `lab_events.py` 峰值分钟舍入误判，合成数据复现，隔离回归通过。对照原研究指纹回放 2,370 条事件、另查 SPX 37,564 个有效窗口均无变化。未批准或部署。0029（SPX）仍排队，Pulse 策略排队数为 0。
- OPT-0025、0028 → SUPERSEDED，0027 → STALE。0026 旧审批已由 TD-015 结案。

## 2026-12-25 PST · TD-007 被动 REST 遥测与决策包工具落地

- `nightwatch_client.py` 与 `nightwatch_stream.py`（`stream_token`/`dealer_gex_live`）接入无密钥被动遥测 `logs/nightwatch_rest_telemetry.jsonl`（安全解析 `X-Quota-Remaining`/`X-Quota-Cost`，仅记无参数路径、状态码、耗时与错误码，单测自定义 `opener` 不落盘）。
- 新增只读 `rest_quota_report.py` 分离 `[实测]`/`[估算]`/`[缺测]`，已生成基线包 `review/td-007-pro-vs-pro-plus-decision-package-2026-12-25.md`（本地忽略）。`12/28` 起累积 ADR-037+ 全日实测，于 `2027-01-15` 前重跑拍板 Pro vs Pro+。

## 2026-12-25 PST · 第二批治理完成（TD-017，ADR-041）

- **已统一口径（旧账只读保留不倒填，自 `2026-12-28` 新版本前向生效）**：① Flow `flow-gex-ict-1.4`（`$5,000` 本金含 `$1,000` 储备 / `$4,000` 可用，同步 `strategy_eval_gate.py` 并支持浮亏扣减与熔断）；② GEX `gex-buyer-1.2`（`$0.65/边`、`MAX_CONTRACTS_PER_TRADE=3`、`day_pnl` 按 `closed_day_et(closed_at)` 损坏 fail-closed、`$4,000` 可用上限）；③ Pulse T3 `pulse-t3-1.1`（幂等补 `strategy_version` 列留旧 `NULL`、补 `day_pnl` / `-$500` / 3 笔日限 / 15m 冷却 / `$4,000` 上限）；④ ADR-041 文档化组合级单账户熔断前置要求。
- **验证**：`test_flow_ict.py`、`test_flow_engine.py`、`test_gex_buyer.py`、`test_pulse_t3_paper.py`、`test_td017_governance.py` **`90/90`** 通过（此前全量 `677` 项仅此 5 处预期旧常量测试失败，修正后全绿）。

## 2026-12-25 PST · 第一批修复完成（TD-002 + TD-018）

- **TD-002**：`flow_evidence.py` 兼容 `data.generated_at` 回退并在均缺失时显式报错（禁推断）、`Reader._record` 透传 `storage_format`；`flow_spread_review.py` / `flow_contour_review.py` / `flow_o2_review.py` 支持 `--strategy-version` 按 `KNOWN_STRATEGY_VERSIONS` 隔离核验（旧版重叠报 `prior_version_carry_in`，未知版本仍 `unverified_version`）。
- **TD-018**：`quote_health.py` 新增 `WideSpreadHoldTracker`（连续 2 次宽价差挂起发 `ops` 告警、仅成功投递后节流、解除发恢复通知），已接入 Flow / GEX Buyer / Pulse T3；`spx_pulse_desk.py` 修复 `_last_t3_urgent_at` 先节流后发信并消除静默 `except Exception: pass`；`discord_notifier.py` `deliver()` 增加 `BEGIN IMMEDIATE`、`strict_channel=True` 与回退 `stderr` 告警。
- **验证**：全量 Python 3.14 测试 `669` 项通过（首跑 668/669，唯一失败为新增测试夹具日期 `2026-12-22` 晚于 `cutoff=2026-12-17`，修正夹具后 `test_flow_evidence.py` `19/19` 通过）。未修改任何生产账本或重启服务。

## 2026-12-25 PST · TD-016 线路 A 发布准备（`work/optimization-release` 升级 `77de11a` 与实盘验收基线）

- **读取端先行对齐**：确认无交易/优化进程运行且 `state/research/index.sqlite3-wal` 为 `0B` 后，备份 `loop.sqlite3` 与 `view.json` 至本机 `work/optimization-backups/9581e75-before-77de11a-20261225/`（目录 `700`、文件 `600`），将 `work/optimization-release` 从 `9581e75` 切换至 `77de11a`（detached HEAD）。软链（`.env`、`knowledge_hub`、`logs`、`state`）完好，`/opt/homebrew/opt/python@3.14/bin/python3.14 -B` 核验 `optimization_worker.clean() == True`、`source=f9ccf3b5a6854cf373162453be84184fbad64d0097acd567f8be55926b890297`。升级前后 `loop.sqlite3`（`a5b055cb…`）与 `view.json`（`2c15e7e2…`）SHA-256 逐字节一致，`index.sqlite3-wal` 仍为 `0B`，旧库未自动迁移新表。
- **Python 3.14 验证**：在 `work/optimization-release` 用 LaunchAgent 解释器跑通 5 组定向测试（`test_optimization.py`、`test_strategy_lab.py`、`test_td016_remediation.py`、`test_research_replay_safety.py`、`test_research_archive_compaction.py`）**`108/108`**（`4.343s`）；只读冒烟验证旧版 `state/research/index.sqlite3`（缺 `archive_sampling_intervals`）通过（`ResearchIndexReader.status=OK`、`query_stream_anomalies_window=1`、`has_archive_gap_in_window=True`、`has_sampling_interval_in_window=False`、`strategy_lab.build('2026-12-24')` `events=2072`、`optimization_data.coverage` 正常）；主仓 8 个 LaunchAgent 入口脚本 `py_compile` 与 `--help` 全部通过。
- **实盘前存储基线（2026-12-25 22:13 PST）**：`disk_free_gib=271.6`（`disk_total_gib=460.43`），`research_totals_gib=75.783`（`shards=34.993`、`session_versions=35.77`、`index_sqlite3=2.958`、`gap_chunks=2.062`）。
- 12/28 首日核查见页首。历史 `35.77 GiB`（`2026-12-22..24`）**未删未改**，仍待队列复验、磁盘流式等价核对和用户单独授权。

## 2026-12-25 ET · TD-016 第三轮终审闭环修复（ADR-040，已准备提交推送）

- **闭环范围**：基于 Codex R2（`review/td-016-storage-fix-codex-r2-review-2026-12-25.md`）完整修复 `R2-01..10`，并经独立对抗审查子代理检出后再修复 3 项边界 P1（超过 `max_equivalence_keys=250_000` fail-closed、`archive_gap_chunks` 空 SHA/负计数/非 dict 行拒收、`spx_backtest.load_session_quotes` 缺口块 containment/SHA/计数强检），详情见 `review/td-016-storage-fix-antigravity-final-review.md`。
- **核心验证**：全量 `python3 -B -m unittest discover -s tests` 通过 **`658/658`**（含 `tests/test_td016_remediation.py` 全部回归）。三向同负载离线基准（`2026-12-24` 12 分片，WAL=0B + 5,000 条真实信封）降量维持 `87.81%`/`87.72%`（零抑制仍标 `TICK_COMPLETE`：`2,626/7,052` 与 `2,558/6,639`），输入吞吐 `26,240`/`26,237 rec/s`、实际落盘吞吐 `4,010`/`4,082 rec/s`，总存储较未过滤降 `-55.0%`/`-54.3%`，持仓保留 `100%`。
- **安全边界与下一步**：**未改动/删除任何真实 `state/` 数据，未重启服务，`work/optimization-release` 保持 `9581e75`**。后续实盘部署严格按「先升级读取器 → 再启用新写入 → 独立评估升级 `work/optimization-release` → 单独授权三日白名单 `--dates 2026-12-22,2026-12-23,2026-12-24` 清理」执行。

## 2026-12-25 ET · TD-016 二次独立审查修复（ADR-039，本地未提交待 Codex 复审）

- **结论**：独立复核 Codex 对 `91ce5bc`（ADR-038）的全部 11 项发现（6 P1 + 5 P2）均为 `CONFIRMED`，另新发现 4 项（`NEW-01..04`）。已全部完成本地代码修复、测试、离线基准与文档更新，详细报告见 `review/td-016-storage-fix-antigravity-remediation.md`。
- **核心修复**：① `archive_sampling_intervals` + 信封 `archive_completeness`，严格读取器（S-tier/Radar/Lab/Backtest/Investigation）遇合流一律 fail-closed；② 过滤器分离 `last_seen_dt`/`last_passed_dt`、防 `1.0==True`/`None`vs`0.0`/NaN/零量边界、`bypass True→False` 重置、LRU/TTL、`epoch`/`reset`、WS/Pulse 异常跳过写显式质量记录；③ `_DispatchSnapshot` 统一不可变保护集合、`sub_ack` 锁外回调、`exit_contracts` 失败保留旧集合、Pulse 开平仓前瞬时保护；④ `DISK_GUARD` 先写 marker 再熔断、`OSError` 退避+cold-start/连续3次 fail-safe、统一保护 `exit_observation=True` 与 Flow `WITHDRAWN`、`first_observed_utc`+episode 合并+`record_gaps_batch`、Tier-2/Tier-1 隔离、`ignition_replay` 遇缺口 fail-closed；⑤ `verify_and_read_shard()` 覆盖压缩/迁移/未同步版本重建（热路径不重哈希），`day_maint_<day>.lock` 统一互斥，清理新增 `--dates` 白名单、禁 `--apply --no-verify-shards`、拦截缺失/空索引/空 SHA/未结清日/坏 marker/无替代 `SUPERSEDED`、`.pruning/` 暂存删除。
- **验证**：全量 `python3 -B -m unittest discover -s tests` 通过 **`650/650`**（`21.536s`，含新增 `tests/test_td016_remediation.py`）。四组对照全部复现并修复（S-tier 保护态 `$88` / 合流态 `COALESCED_STREAM`；Radar 拒绝伪 `+$193`；Lab 重叠退出观察 `observed Bid 10` / 合流态 `coalesced_stream`；Backtest 返回 `COALESCED_WS_QUOTES`）。12/24 12 分片离线基准降量保持 `87.81%`/`87.72%`，5,000 条真实信封写入吞吐 **`9,849 → 32,011 rec/s`（`3.25×`）** / **`9,780 → 32,242 rec/s`（`3.30×`）**，分片字节 `-84.1%`，版本库字节 `-77.5%`/`-74.3%`，持仓保留 `100%`。
- **边界与下一步**：**未提交、未推送、未删除生产数据、未重启服务、`work/optimization-release` 保持 `9581e75`**。等待 Codex 二轮独立复审后，按「读取器先上线 → 新写入 → 单独评估升级独立优化实例 → `--dates 2026-12-22,2026-12-23,2026-12-24` 授权清理」顺序推进。

## 2026-12-25 ET · TD-016 归档存储复发根因与分层修复（ADR-038）

- **复发根因**：12/21 迁移仅压缩了历史存量（当时 `11.5 GiB`），未削减实时写入量；12/22–23 高频记录较 12/21 激增约 `18` 倍（`ws_option_quote` ~`80M/日`、`pulse_option_quote` ~`77M/日`），且 12/24 20 分片抽样显示仅 `10.6%–11.2%` 为价格/状态变化，近 `90%` 为亚秒级同价挂单量微抖，却触发 `42%–46%` 的 `version > 1` 写入，使 `session_versions/` 每日膨至 `16 GiB` 并造成每日 `33–46M` 次 `QUEUE_DROP`。
- **已落地变更**：`research_archive.py` 新增 `OptionQuoteArchiveFilter`（非持仓同价同态亚秒挂单量按 `1.0s` 心跳合流，持仓/锁定/退出观察 100% 原始直写，实盘回调不变）、`AsyncArchiveTap` `DISK_GUARD`（`<20 GiB` 仅暂停非持仓大流保 Tier-2 与持仓报价，默认队列/批刷提至 `32768/25000`）、只读 `--storage-report` 与默认 dry-run `--prune-session-versions`（强检活跃 marker、`WRITING` 分片与 SHA-256）；`nightwatch_stream.py` 与 `spx_pulse_desk.py` 接线合流过滤（兼容 `Mock` tap）；`compact_research_archive.py` 补源分片 SHA-256 校验。
- **验证**：全量 `python3 -B -m unittest discover` 通过 **`632` 项**（含新增 4 项 `TestStorageGuardAndPruning`）。本机只读诊断：`disk_free_gib=232.87`、`state/research/` 小计 `75.783 GiB`（`shards` `34.993`、`session_versions` `35.77`、`index_sqlite3` `2.958`、`gap_chunks` `2.062`）；`--prune-session-versions --before 2026-12-25 --no-verify-shards` dry-run 报告可回收 `35.77 GiB`（12/22 `16.48 GiB`、12/23 `16.47 GiB`、12/24 `2.83 GiB`，`blocked=[]`）。
- **边界与下一步**：**未删除任何本机归档/版本库文件**，未改策略/风控/账本，未重启或切换 `work/optimization-release`（仍为 `9581e75`）。下次交易日观察单日增量与 `QUEUE_DROP`；实际清理须另获用户授权并带默认 SHA-256 校验执行。

## 2026-12-25 ET · 独立自动优化服务已升级

- `work/optimization-release` 从 `139ea51` 切到 `9581e75`，已恢复调度。ADR-034 资金约束、匹配对照、Pulse T3 新策略及排队策略开发暂停均已验证。628 项测试通过，含单独复跑的 macOS 隔离测试。暂停时实际唤起 LaunchAgent 正常退出，21 个时段与新版一致。未改交易进程、账本或风控，未启动 Stage 2。
- 升级前后优化库逐项相同，28 个任务、44 条运行历史、审批和预算全部保留。备份在本机 `work/optimization-backups/139ea51-before-9581e75-20261225/`。实际周评见 TD-001。

## 2026-12-24 ET · Flow Contour 每日观察和被动归档

- ADR-036。现有 20:00 ET 每日 RSI 写入 `flow_contour` 和第八节，含 F1。Flow 通过 `flow_evidence.py` 与现有异步归档保存实际快照、开平仓报价和决策凭证。没有新增行情请求、改动策略或风控、重启或切换部署。625 项回归通过，含单独复跑的 macOS 隔离测试。
- 12/23 禁网复盘与 v2.1 五臂逐日、F1 对账一致。历史 19 笔入选中 9 笔无同期归档，实际扫描覆盖 29/78 桶。下一次正常运行后检查 `today_quality.snapshot_audit.exact`、`scan_coverage`、缺凭证及报价时序阻断。未轮询不能证明零交易。Stage 2 未启动，仍需实际盘中证据、正式评估器支持和另行审批冻结。

## 2026-12-23 ET · 盈利研究第一批（ADR-034，代码已推送）

- `optimization_eval.py`、`optimization_loop.py` 统一研究手续费、$5,000 本金含 $1,000 储备、跨日结转、同日匹配随机对照和 Flow 零交易日审计。保持 90 日门禁，新版本暂停 Pulse 策略开发。未切换独立服务，原账与策略不变。
- `flow_spread_review.py` 接入每日 RSI。12/17–22 已见样本 27 笔，资金排除 11 笔。B 对 A 只有 1 个可替换入场日，禁止据此晋级。严格冻结评估仍会阻断跨日、超时和超额原路径。
- 归档增加 FIFO 预留容量，合成阻塞时决策落盘 0/16 → 16/16，普通报价仍丢 512/1024。保留两条逻辑流。可选 `--observe-exits` 未开启。12/22 `strategy_lab.py --exit-coverage` 的 6 笔 × 4 个时点无合格 WS Bid。下一步按 ADR-033 处理部署前置条件并验证盘中证据，再做退出否证、四引擎 REST 计量和 Pulse 降频对照。
- 临时副本 581 项通过，隔离复现测试另跑通过，共 582 项。已固定旧归档缺口测试的模拟写入时间，未更改正式回放截止规则。14 个源码与测试文件已扫描，GitHub main 核实为 `a03632f`。按要求仅推送代码，相关文档保留在本地。
- 12/24 ET 半日市预检通过。四个 launchd 作业均指向主工作区，09:20 起每隔 2 分钟启动一个，四本模拟账本 quick_check 通过且无未平仓。经授权只查了一次 discover，启动权限和额度门禁通过，未拉行情、发通知、切换服务或重启。开盘前仍须重新核实当时权限与行情，特别是 Pulse WS。独立优化服务仍用 `139ea51`，新门禁和暂停新 Pulse 研发尚未在该服务生效。

## 2026-12-22 ET · 复盘数据覆盖核查

- Pro+ 切换前需检查不限额账户兼容性。按夜航社官方配额文档合成月额度字段均为 null 的 discover 响应，离线复现 `market_monitor.assert_discover`（SPX、Flow、GEX 共用）和 `PulseDeskService.verify_startup_quota` 拒绝启动校验。后续需区分已明确授权不限额、余额不足和字段异常，覆盖 preflight、补录预算和启动回归，保留权限与速率保护。未改运行代码。

- 离线核对 `knowledge_hub/rsi_reviews/strategy_lab/2026-12-22.json`，12/18、21、22 开仓的 37 笔均有 15 分钟标的路径。12/21–22 的 GEX 和 Pulse 平仓样本中，`lab_events.post_bid` 返回 10/10 missing_bid，无法据此估计延后退出收益。
- `state/research/index.sqlite3` 中 12/22 的 pulse_option_quote 记录 22,234,281 次 QUEUE_DROP 消息损失，不能推断实时策略漏信号率。下一步核查 `research_archive.py` 写入吞吐，优先验证持仓合约及退出后 5/15/30 分钟报价连续性，再评估是否需加订阅。

# SPX 点火观察 · 2026-12-18 ET

- 已实现独立三级观察、UI、可选 Pulse 通知和离线诊断。入口见 README「SPX 三级点火观察与离线诊断」，设计见 ADR-029。原正式触发及 T3 行为保留，图表和本地记录默认开启，实时 --discord 默认包含三级点火，--no-ignition-discord 可关闭。已打开离线三级点火演示，未发送消息或下单。
- 本机报告在 `outputs/ignition-2026-12-18/report.md` 与 `study.json`（忽略目录）。12 日旧记录、5 日归档对照中仅 1 日可配对。历史同向微结构子集未显示稳定优势。Pulse T3 晋级检查样本不足。
- 验证通过 89 项相关单测、Node 界面逻辑检查及 git diff --check。未做真实频道或实时行情验证。原有预测和通知改动仍在工作区。
- 下一步积累带首次可见时间的独立样本。用 `ignition_study.py` 复核覆盖、提前量、漏报与延迟，再评估窗口方案。

## 测试目录整理

- Python 和 Node 测试已迁入 tests/，命令见 README.md。根目录运行 python3 -B -m unittest discover 通过 514 项。Node 语法和 browser_fixture 导入通过，待有 Playwright 和 CHART_JS 时运行浏览器回归。

## 2026-12-19 · 策略研究页

已刷新 12/18 报告并验证 http://127.0.0.1:8788/#lab 。旧 8788 服务已换为本次登录的 launchctl 临时任务 com.mytradingstrategy.junkman-web-local。每日 distiller 已启用 --run-rsi-review。lab_events.py 精确查合约缺口，strategy_lab.py 与本地页面新增研究优先级，17 项研究及复盘测试通过。下一步核查 Flow、GEX 分钟行情覆盖。未授权自动晋级，未改交易逻辑。

## 2026-12-19 · 自动优化中心（ADR-032）

- 已实现盘后缺口与免费补录、研究队列与周预算、隔离候选、冻结配对验证、只读看板和专用通知、人工审批与回滚登记。入口为 optimization_loop.py，详见 README「自动优化中心」。8788 本地页面已刷新。
- 12/18 离线复查保留 4 项。Flow 7/78、GEX 1/46、SPX 7/8 优先查数据，Pulse 55/55 仅可探索。老账缺策略版本，四组历史试验登记未补齐，均不能晋级。不要倒填历史版本或复用未核实的零交易日。
- 一次性副本全量 539 项通过，含 23 项闭环测试、实际 macOS 隔离复现及审批回滚演练。修正 Pulse 启动测试在周末误用模拟日历的问题。浏览器 1440/390 像素与空态、故障、过期、详情通过。未调用真实开发模型、Alpaca、Nightwatch 或发送 Discord。
- 用户已批准研究系统上线。研究系统已本地提交 0fd1f86、50a5f20，独立运行目录 work/optimization-release/ 固定至 50a5f20，复用主目录 state、knowledge_hub、logs 与本地密钥文件。仅用该目录维护实例。主目录已有 Pulse 推送改动保持未提交。未推送 GitHub。
- 2026-12-19 用户再次确认启用免费补数、每周最多 3 次自主开发及 report 专用通知。修复版 50a5f20 已增加每页请求、模型启动和每条消息前的暂停检查，独立发布版全量 539 项通过。com.mytradingstrategy.optimization 已安装并加载，暂停试启动退出码 0、无 stderr，随后解除暂停。已核验 21 个调度槽和 8788 本地 API 的 installed=true、paused=false。首个正常收盘检查 12/21 16:25 ET。已准备 4 项，开发 0/3，无待发消息。尚未实测真实外部调用。
- 下一步在首轮收盘任务后核对 state/optimization/view.json、专用通知回执和日志。在 work/optimization-release/ 使用 python3 -B optimization_loop.py --control pause 或 resume 控制服务。策略升级须单独批准。

## 2026-12-21 · 存储优化 v2 迁移与发布目录升级

- **迁移与清理完成**：`state/research` 已切换至 v2 分块格式（约 11.5 GiB，`index.sqlite3` `quick_check=ok`，21,515 个分片/分块含 85,772,708 条记录、低频 `records` 48,615 条、3,430 个 `archive_gap_chunks` 含 101,366,298 条缺口）。421/421 批旧分片清理已完成，当前磁盘可用 `340 GiB`（23% 已用）。本地核验与恢复凭证完整保留在 `state/.pack-1221/`（`index.verified.sqlite3.zst`、`verified.json`、`recovery_ok.json`、`compare_all.json`、`maps/` 842 项、`proofs/` 759 项），无外置全量备份。详见 `review/storage-optimization-codex-v2-2026-12-21.md`。
- **本地提交与独立实例升级**：已完成两笔本地提交（均未推送 GitHub）：`9c8cb24`（v2 存储优化，16 文件，含 `spx_pulse_desk.py` 的 2 处 `stream_health` 节流修改）与 `92c1d3f`（WS `stock-trades` 的 `traded_at`/数值时间戳解析与丢弃原因诊断，3 文件）。独立实例 `work/optimization-release/` 已同步切换至 `92c1d3f`，符号链接完好，`optimization_worker.clean() == True`。
- **验证结果**：隔离临时副本 `9c8cb24` 全量单测 `561` 项通过（skipped=1），`node tests/test_ignition_ui.cjs` 8/8 通过，`test_spx_radar_ui.cjs` 语法通过（缺 Playwright）。主目录合并工作区全量单测 `562` 项通过（skipped=1），`tests/test_spx_pulse_desk.py` 21/21 通过。从 `work/optimization-release/` 对实时 v2 `state/research/` 执行只读端到端核验通过：`2026-12-18` / `2026-12-21` 全部 7 类高频 `.jsonl.zst` 分块、低频 `records`、`bar_history.spx_archive_minutes`、`has_archive_gap_in_window`（压缩缺口返回 `True`）、`query_stream_anomalies_window`、`strategy_lab.build`（928 事件）、`optimization_data.coverage`（feed=None，101 对）均正常；主目录只读核验 `tail_observer.diagnose_legacy_archive`、`s_tier_review.build_report`、`radar_review.review`、`flow_o2_review.paired_report`、`ignition_replay.archive_rows`、`spx_forecast.payload`、`spx_forecast_v2.payload` 及 9 个核心模块 `py_compile` / 6 个 CLI `--help` 均通过。只读核验未创建 `session_versions/`，未改动 `loop.sqlite3`（0 trials / 0 launches / 4 QUEUED）。
- **服务恢复状态**：收盘后已重新加载全部 5 个此前卸载的 LaunchAgent，目前 7 个服务（`pulse-desk`、`gex-buyer`、`flow-engine`、`spx-monitor`、`daily-trade-review`、`junkman-distiller`、`optimization`）全部在 `launchctl list` 就绪；`work/optimization-release/` 已执行 `--control resume`，`state/optimization/PAUSE` 已移除（`paused: false`）。
- **Codex 升级后复审修复（待复审）**：针对 `review/post-upgrade-codex-review-2026-12-21.md` 的全部 3 项 P1 + 3 项 P2（含 `ignition_replay.py`）已完成修复与回归测试（详见 `review/post-upgrade-codex-review-response-2026-12-21.md`）：
  1. P1 #1 `nightwatch_stream.py`：按频道分开解析时间戳（禁用外层 `msg` 兜底，SPX 禁用 `traded_at` 主源并检测字段冲突），与重定心和回调共用同一校验结果。
  2. P1 #2 `research_archive.py` + `flow_monitor.py` / `market_monitor.py` / `gex_buyer_monitor.py` / `spx_pulse_desk.py`：新增 `GracefulShutdown` + `SIGTERM`/`SIGINT` 优雅退出、`AsyncArchiveTap` 活动会话标记、`close()` 先停收后排空与超时报错、以及启动/`recover_orphans()` 回收死亡标记为 `UNCLEAN_SHUTDOWN` 缺口。
  3. P1 #3 `research_archive.py` + `trade_review_data.py`：已同步及读取路径遇缺失 `COMPLETE` 分块均 fail-closed 抛 `ResearchArchiveError`；`query_records_sampled` 改为先按键选最新可见版本再过滤 `WITHDRAWN`/撤销（新增 `include_withdrawn=False`）。
  4. P2 #1–#3 + `ignition_replay.py`：`update_ws_status` 成功入队后再节流；`query_stream_anomalies_window` 遇 DB 错误返回 `STREAM_HEALTH_UNKNOWN` 且覆盖窗口首/中/尾心跳缺口；`query_archive_gaps` 分离 `sample_count` 与 `confirmed_total_gaps`、显式记录损坏/缺失块、达上限早停（`2026-12-18` `10.36s→0.02s`，`2026-12-21` `8.18s→0.00s`）；`_note_loss` 改为 5s 窗口离散聚合（溢出标 `conservative_span=1`）；`ignition_replay.archive_rows` 索引存在但异常时不再回退旧分片。
- **待关注**：下次开盘后观察 v2 高频写入在真实盘中高峰的吞吐与延迟，以及通用压缩 CLI 全日验收的内存占用风险。
- **升级后复审**见 `review/post-upgrade-codex-review-2026-12-21.md`。临时环境已复现 SPX 行内时间缺失或冲突仍能重新定心、SIGTERM 丢失已入队数据、最新块缺失时回退旧版本。优先修复 `nightwatch_stream.py` 的指数时间校验，再补归档退出和缺块测试。四进程新日写入及两日盘后快照与调查通过。本轮仅审查，未改运行代码或服务。
