# SPX 0DTE 垂直价差研究原型

当前代码**只输出候选信号和退出判断，不会连接 Robinhood 下单**。尚未完成真实行情与订单接口验收，也没有可证明的胜率或日收益。`$100–200/天`不是系统保证或仓位目标。系统架构蓝图、正数学期望门禁、每日闭环 RSI 方法论、Junkman 拆解路线图及架构变更记录见 [TRADING_SYSTEM_DESIGN.md](TRADING_SYSTEM_DESIGN.md)。

## 跨日期权大单离线研究 · TD-032

下列 `tape_research/` 离线回放命令只读本地归档，用已有 PyArrow 环境运行。A 近似公开规则，B 用三层筛选对照跟单延迟、回撤和张数。取消资金总额限制仅用于此研究，不读写交易账本、不联网、不发通知。结果见本机[报告](review/td032-2026-12-31/report.md)和[交互图](review/td032-2026-12-31/curves.html)。未结仓位不计为零收益，曲线仅统计已平仓。

```bash
P=work/flow-parquet-env/bin/python
"$P" -B -m unittest discover -s tests -p 'test_tape_research.py'
# 新建输入时使用未占用的 run 名。已有 dec31 缓存可跳过两条 inputs 命令。
"$P" -B -m tape_research.inputs strict --start 2026-12-14 --end 2026-12-31 --run dec31
"$P" -B -m tape_research.inputs expanded --start 2026-12-16 --end 2026-12-24 --run dec31
# 每次复算指定新的输出目录名。reference 只用于事后比对。
REPORT=td032-replay-01
for MODE in strict expanded; do
  "$P" -B -m tape_research "$MODE" --run dec31 --report "$REPORT" --reference review/vince-options-audit-2026-12-31.md
done
"$P" -B -m tape_research.chart "$REPORT"
```

### TD-032 第二轮 · 跨日退出和双定价

[本机报告](review/td032-carry-01/report.md) · [双定价曲线](review/td032-carry-01/pricing.html)。离线使用首轮冻结信号和本地研究归档。公开版 A 与 B 的 10% / 15% / 20% 对照都按轮次继承峰值，缺报价保留仓位，缺口和盘口深度另列。两本模拟账采用同一入场和退出，每张往返均扣 $1.30。只计算可观察退出，不代表实际成交或完整净值。

```bash
P=work/flow-parquet-env/bin/python
"$P" -B -m unittest discover -s tests -p 'test_tape*.py'
# 复用 carry01 缓存时跳过这一条。重建时改用未占用的 --out，并同步修改下面的 --supplement。
"$P" -B -m tape_research.carry_data --run dec31 --out carry01 --reference review/td032-2026-12-31/strict/matches.csv
REPORT=td032-carry-replay-01
"$P" -B -m tape_research.carry_replay --run dec31 --supplement carry01 --prior td032-2026-12-31 --report "$REPORT"
"$P" -B -m tape_research.carry_chart "$REPORT"
```

新报告目录保留逐笔时刻、价格、来源、缺口、原入场对照与 SHA-256。输入包含 `work/tape-research/dec31`、首轮报告、只读 `state/research`。不接入监控、下单、通知和调度。对新增历史日期必须创建新的输入快照，不能覆盖已冻结的首轮文件。

### TD-032 · Flow 跨日模拟已替换本机旧日内策略

原 `com.mytradingstrategy.flow-engine` 已禁用并卸载，保留原 plist、历史账本与代码。唯一替换任务是 `com.yifanchen.tape-pool-local`，已加载 `watch --replace-flow`。它检查旧任务禁用状态，持有旧引擎锁和采集锁。没有 `--replace-flow` 参数的 watch 仍只读本地，旧服务停用后纯本地模式会缺少信号。详见 [Design Review](review/td032-flow-switch/design-review.md)。

登录且电脑唤醒后每 300 秒检查时段，交易日 09:20 ET 起待机。开盘后每分钟第 30 秒起扫描 Nightwatch 大单至收盘前 10 分钟，第 15 秒起检查持仓。优先复用本地已完成分片中的有效报价，再限额轮询。共享原账户限速，discover 校验权限和余额，主动请求预留后至少保留 3,500 点。每日扫描最多 380 点、入场 100 点、观察 520 点。分钟检查不保证分钟覆盖。该任务不增加 WS 连接或券商订单。可单独启用下方 Flow 频道通知，日报和优化器仍使用旧库。

采用 B-L2 监控信号。每个 OCC 合约在观察期内只入池一次。含开仓日跟踪至第 8 个交易日或到期日，先平仓仍继续采样。10% 和 20% 峰值回撤各比较中价与 Ask 买 Bid 卖，同一报价和张数，往返每张 $1.30。四本均属研究模拟，不计入任何现有账户。未观测的峰值无法事后还原。只有正常采到的时段可以比较，缺价、程序离线和期满未决必须单列。

```bash
P=work/flow-parquet-env/bin/python
"$P" -B -m tape_research.pool_watch status
"$P" -B -m unittest discover -s tests -p 'test_tape*.py'
"$P" -B -m tape_research.pool_cost review/td032-pool-cost-recheck
launchctl print "gui/$(id -u)/com.yifanchen.tape-pool-local"
```

状态快照、独立 SQLite、运行日志和调度配置副本在 `work/tape-research/forward/`。核对 `as_of`、`mode`、`signal_source`、`last_scan`、`reserved` 和 `day_quality`，缺失或未决见 `health.log`。账本明细在 `books`，按 id 联结 `watches` 和 `samples`。非交易时段调度进程正常退出。不得将演示或历史回放写进该目录。

### TD-032 · Tape 信号推送到 Flow 频道

仅 `watch --replace-flow` 加载通知线程。它在采集提交后只读本地账本，向 `DISCORD_FLOW_WEBHOOK_URL` 专用频道发送 B-L2 模拟入场和 20% 回撤组的模拟退出。退出包括硬止损、追踪止盈与时间退出。按 Ask 买、Bid 卖展示一份扣费后净损益。每笔入场与退出各一条，不推未入选候选、缺价、未决、10% 对照、MID 副本或 12 组 WS 实验。所有消息注明本地模拟、未下单。

开关保存在本机忽略文件 `state/tape_flow.enabled`，新环境默认关闭。启用命令仅校验专用配置和写入生效时间，不发送测试卡。现有调度下次自然启动即可加载，无需额外启动采集器。

```bash
P=work/flow-parquet-env/bin/python
"$P" -B -m tape_research.flow_discord enable --send
"$P" -B -m tape_research.flow_discord status
# 仅关闭 Tape 通知，保留原采集和去重记录
"$P" -B -m tape_research.flow_discord disable
"$P" -B -m unittest tests.test_tape_flow_discord
```

启用前的事件、已退出仓位的旧入场及超过 90 秒的事件均不补发。复用 `discord_notifier.deliver_strict` 与 `state/discord_events.sqlite3` 跨重启去重。缺少 Flow 专用配置时禁止回退其他频道。429 按 Retry-After 等候，在有效期内重试。超时或结果不明时先人工核对频道。日志可查 `TAPE_FLOW` 状态，停用不会撤回已在发送的请求。

### TD-032 · 可选 Pulse WS 退出实验（默认关闭，ADR-061）

仅用于 Paper Trade 模拟诊断。现行 `--replace-flow` 继续独立运行四账。在另行安排的 Pulse 正常启动时，给**原命令**追加 `--tape-ws`，保留原参数和工作目录。不要再起第二个 Pulse 或 Flow。仅加开关不会主动扩订，需在同一仓库根目录另开终端运行消费进程。

```bash
P=work/flow-parquet-env/bin/python
"$P" -B -m tape_research.ws_consumer watch
```

在另一终端查询和回退。

```bash
work/flow-parquet-env/bin/python -B -m tape_research.ws_consumer status
work/flow-parquet-env/bin/python -B -m tape_research.ws_consumer stop
```

也可在前台按 Ctrl-C。退出后撤销名单，卡死后租约最长 5 秒失效，Pulse 在后续同步中仅退研究独占项。无需重启 Pulse。下次正常启动可去掉 `--tape-ws`。研究订阅最多额外 32 张，给基线留 20 张。每次重连先发基线，确认后或 3 秒后每批至多 8 张。查看 WS 接收状态和连接结束日志中的 `raw_wire_bytes_in`，计数按连接，暂无线量自动熔断。

消费端仅以 `mode=ro` 读取 `forward/pool.sqlite3` 的 B-L2 候选 ID、合约和信号时刻。首条符合条件的 WS 盘口决定入场与数量。没有 REST 入场价、补价或旧仓回填，实验和四账可能选中不同样本。独立库 `work/tape-research/ws/experiment.sqlite3` 中，`events` 保存有序报价，`checks` 区分新价、无变化续持与缺口，`gaps` 留原因，`entries.review=1` 提示需要复核。查询 `results` 逐笔核对 12 组，`summary` 按组统计费用后净额与 `zero_drawdown`。未平或未决净额为 NULL。

美东每分钟第 15 秒、每分钟第 15 和 45 秒、逐事件三种频率，各用 10% 和 20% 两档独立追踪，分别按 MID 和 ASK_BID 计价。正常日到期条件从 15:50:15 起生效，含 16:00:00，逐事件只处理真实新报价。半日市到期无 15:50 时记未决。所有轮次均要求正 Bid，区别于公开 `tape_live.py` 允许零 Bid 的最终轮。每张每边 $0.65。研究标记 `UNCONSTRAINED_RESEARCH_ONLY`，不得据此下单或绕过 `strategy_eval_gate.py`。

```bash
work/flow-parquet-env/bin/python -B -m unittest tests.test_td032_ws
```

## 独立正股研究原型 · TD-031

正股模块 `equity_swing/` 随 `main` 维护，在仓库根目录运行。以下离线命令使用标准库、合成数据和临时 SQLite。Phase 4 的行情与通知命令另见下文。当前版本仅供研究，禁止自动下单或正式晋级。

```sh
python3 -B -m equity_swing.backtest
python3 -B -m equity_swing.backtest --scenario hold-and-gap
python3 -B -m equity_swing.backtest --scenario stop
python3 -B -m equity_swing.backtest --scenario missing-mark
python3 -B -m equity_swing.basket_demo
python3 -B -m unittest discover -s tests/test_equity_swing -t .
```

默认 `entry` 停在第一个可执行开盘价，不生成日终估值。其余场景分别续接预设的分批退出与隔夜跳空、入场柱止损、收盘标价缺失。查看 `runs` 中独立的 5 / 15 bps 单边成本情景、`position`、`events` 和 `daily`。价格与损益以十进制字符串显示，柱内退出只记录可确认入账时间和触发区间起点。零规费、虚拟本金 25,000 美元仅用于夹具。无真实证券池、真实账户收益或晋级结论。正式历史研究仍受 TD-016/017 和输入审查约束。

多票命令 `equity_swing.basket_demo` 复现一个开盘后撮合槽和首根保护柱。123 个合成代码中 121 个参与排名，7 个入选，6 笔模拟入场、1 笔止损。每个成本档查看 `orders` 的预留与拒绝原因、`opening_cash` 的撮合后余额、`events` 的现金变动及 `verified_event_count` 的重开复核条数。原始行情与拆股全部虚构，不代表真实成分、成交能力或组合业绩。日历是测试用时间轴，不支持导入正式历史数据。

Stage 2 新增模块（仅离线合成验证，零网络/零实盘）：`equity_swing/calendar.py`（冻结 NYSE 2019–2027 交易日与半日市，修正 `2021-12-31` 开市与 `2025-01-09` 休市，支持基准日历交叉核验）、`equity_swing/engine.py`（连续多票/多槽/跨日 `Portfolio` 引擎：因果结算 `unsettled_credits`、精确有理数三视图、`-$750` 日损锁、跨日持久 `UNKNOWN_MARK` 锁、尾盘 `>30%` 压仓至 `<=28%`、原子换基与无损序列化）、`equity_swing/journal.py` 扩展（`WriterLock` 非阻塞写锁与 `save_portfolio_step`/`restore_latest_portfolio` 全状态事务检查点），并修复 `strategy.signal` 与 `portfolio.reserve` 在 `RISK_OFF` 下阻止 `BREAKOUT` 新开的门控。

Stage 3 新增模块（仅离线合成验证，零网络/零实盘）：`equity_swing/fees.py`（显式生效区间规费表 `SCENARIO_US_EQUITY_REG_2026` 与 `SYNTHETIC_ZERO_FEES`，缺口/重叠 fail-closed）、`equity_swing/trials.py` 与 `equity_swing/trials.json`（独立于根登记的规范有理数 SHA-256 试验键与 `n_trials` 计数）、`equity_swing/eval_gate.py`（独立股票评估适配器，禁止调用期权 `$10/unit` 硬钳的 `evaluate_promotion_gate`，仅复用纯数学函数，2022 年回撤达到 20% 即停止，缺全年或上年末覆盖时不放行。G6、G8、G9 维持关闭，任何调用参数都不能产生 `PROMOTE_READY`）以及端到端 5 日连续演练命令 `python3 -B -m equity_swing.continuous_demo`。

Stage 4 新增模块（仅离线合成验证，零网络/零实盘/零密钥读取）：`equity_swing/strategy.py`、`execution.py`、`portfolio.py`、`engine.py` 扩展 Setup 2（`EP` 跳空放量代理：`RISK_OFF` 允许且风险上限严格收紧为 `0.25%` 即 `1/3`、`11:00 ET` 截止、固定 3 根开盘量窗口 `[09:30, 09:45)`、`SMA20` 退出、同票冲突 `merge_long_signals` 保留 `EP` 并合并标签、优先于 `BREAKOUT` 排队）；`equity_swing/short_obs.py`（独立的 `PARABOLIC_SHORT` 观察账本 `qstock_short_obs`，含原生 VWAP、确定性柱内顺序与 `sub_bars` 细化、隔夜借券费与 5 日强平、5 类尾部逼空压力报告且不截断亏损）；`equity_swing/data_adapter.py`（分页/冲突校验、同源 feed 与延迟 TTL 守卫、`20 GiB` 原子快照存储、跨进程 `flock` + SQLite 限流与 `401/403/429` 冷却协调器）；`equity_swing/notify.py`（专属 `#qullamaggie-setup` 通知适配器：默认硬关闭、仅白名单 `equity_swing` -> `DISCORD_EQUITY_SWING_WEBHOOK_URL` 且严禁回退 `spx`、强制 `broker_order_id`、独立 SQLite 去重键与 `UNCERTAIN` 防重发、含信号/模拟开平仓/日终卡片构建器与 opt-in HTTPS 投递）；以及多策略离线汇总入口 `python3 -B -m equity_swing.runner`。

`#qullamaggie-setup` 专属 Webhook 配置与连通测试（切勿把 Webhook URL 粘贴进聊天或提交到 Git）：

```sh
python3 -B -m equity_swing.notify --check
python3 -B -m equity_swing.notify --setup
python3 -B -m equity_swing.notify --test-discord         # 仅预览 JSON，不联网
python3 -B -m equity_swing.notify --test-discord --send  # 显式发送无交易测试卡到 #qullamaggie-setup
```

### Moomoo 行情验证（TD-031 接入第 1–2 步）

独立于下方的 Alpaca 监控。先在本机登录 OpenD，保持默认回环端口 11111。当前 Mac 的隔离环境已装 `moomoo-api==10.14.7408`。在仓库根目录使用下列命令。离线测试无需安装 SDK。

```sh
python3 -B -m unittest tests.test_equity_swing.test_moomoo_client
~/.codex/venvs/moomoo/bin/python -B -m equity_swing.moomoo_probe --history
~/.codex/venvs/moomoo/bin/python -B -m equity_swing.moomoo_probe --live
```

- `--history` 仅查 QQQ、SPY、IWM、AAPL、NVDA。核对截至上一交易日的最近 159 个日线日期、20 个完整交易日各 78 个五分钟时段。盘前和盘后模块从同一内存快照读取 AAPL、NVDA 和相应基准。小池仅验输入，关闭新闻。
- `--live` 在美东常规交易时段运行，需至少一次非收盘换柱。订阅五只标的的五分钟推送，到下个换柱点后等待至少 5 秒，读取未复权已收柱，与当日历史逐根核对。预计最多约 6 分钟。两种参数可合用，都会查询历史数据。两类配额分别预留 30%，检查失败即停。退出只关闭本次连接。详见 [Moomoo 行情额度](https://openapi.moomoo.com/moomoo-api-doc/en/intro/authority.html)。
- 结果在标准输出，`before` 和 `before_disconnect` 各项按已用、剩余排列。后者在断开前采样。新柱首推相对边界的秒数为 `next_bar_seconds`，与读取上一根已收柱的 `read_seconds` 分列。检查 `ohlc_diffs`、`volume_diffs` 和缺口，差异不覆盖首次观测。结果仅为 `DIAGNOSTIC_ONLY`。
- `moomoo_client.py` 将美东五分钟结束标签转成起点，保留结束和实际接收时间。保留 SDK 返回的小数股量 `volume_shares`，只在现有整股字段 `v` 向下取整。原生柱 VWAP 缺失时保留空值。只用独立锁 `state/equity_swing/moomoo/probe.lock`，不写行情、持仓或通知账本。未启用 `live_monitor --feed moomoo`，禁止用此数据运行交易循环。

### Moomoo 动态领涨股观察（TD-031，独立只读）

`equity_swing/moomoo_market.py` 和 `equity_swing/moomoo_watch.py` 提供独立观察入口。本机盘中观察卡由 OpenD 提供，Alpaca 继续负责盘前 EP、盘后摘要和独立的 IEX 影子账本。保留上面的五票历史接口限制。此处仅使用筛选、基础资料、快照及近期日线。默认不发送 Discord，不自动安装任务。

本机专用 SDK 10.14.7408 的选股器使用 Protobuf 6。已将 6.33.6 放在忽略目录，未改动共享 SDK 环境。新环境需要先安装 SDK，并执行下面的依赖命令一次。OpenD 需在本机 11111 端口登录行情。

```sh
MOOPY="$HOME/.codex/venvs/moomoo/bin/python"
DEPS="$PWD/state/equity_swing/moomoo/screen_deps"
# 仅首次、隔离目录不存在时执行
test -d "$DEPS/google/protobuf" || "$MOOPY" -m pip install --only-binary=:all: --no-deps --target "$DEPS" protobuf==6.33.6
PYTHONPATH="$DEPS" "$MOOPY" -B -m equity_swing.moomoo_watch --probe
PYTHONPATH="$DEPS" "$MOOPY" -B -m equity_swing.moomoo_watch --prepare --track NET,PANW
PYTHONPATH="$DEPS" "$MOOPY" -B -m equity_swing.moomoo_watch --scan
PYTHONPATH="$DEPS" "$MOOPY" -B -m equity_swing.moomoo_watch --print-launchd
```

这些命令分时运行。所有阶段使用同一 `--state-dir`，独立默认位置为 `state/equity_swing/snapshots/moomoo-watch/`。与现有五票探针互斥。不要同时运行多个账户行情任务抢占订阅。

- `--probe` 仅常规时段。即时分页并比较动态池与固定 220 只的快照覆盖，单列 QQQ、SPY。页间总数变化、重复和不支持的代码会使 `complete=false`。诊断不冻结名单。
- `--prepare` 仅交易日收盘 20 分钟后至 ET 午夜。价格至少 3 美元，20 日累计成交额至少 2 亿美元。OpenD 仅留 NASDAQ、NYSE、AMEX 的 STOCK 类型，剔除退市、非股票或场外代码。没有逐票股本和资产分类证明。按 21、63、126 日涨幅各取前 6% 并集，可用 `--track` 额外关注。分页须完整，原始日线按交易日核对，缺资料的股票单列。OpenD 分页重复或总数不一致时丢弃该轮，等 10 秒后从头重试一次，仍不完整则告警并停止。每源每天只冻结一次。
- 盘后 OpenD `--prepare` 和定时任务同时留下下一交易日盘前 EP 流动性池。沿用同一次分页，保存领涨排名截取前的代码、名称和行业。它与盘中前 6% 名单分别冻结，没有新增日线订阅。需要首次补建时，可在上一交易日收盘后 20 分钟至目标交易日 04:00 ET 前（含周末）运行下方 `--prepare-ep`，只筛选和读取基础资料。按实际时间记录，不覆盖已有文件。
- OpenD 按可用额度每批最多临时订阅 60 个 K_DAY，至少保留总额度 30%，每票取最近 210 根未复权日线，等满 61 秒后仅释放本连接这批订阅。异常退出关闭专用连接，自动退订可能需等待。无历史 K 线请求。300 个标的约需 6 分钟。
- `--scan` 从 09:50 ET 每 45 分钟一个窗口，等待至少 5 秒，迟到 5 分钟跳过。只认上一交易日同源已校验名单，每批最多 400 个代码。常规时段的快照须五分钟内更新、量价有效、未停牌，昨收与冻结价差超过 0.01 美元时排除，基准缺失整轮停止。使用日内累计量和低点，量比按全天均量线性估算，半日市不估。与 IEX 的完整柱统计分开，禁止补柱。首次记录、分组和快照时间保存在本地。单次 `--scan --discord` 仅预演，额外显式指定 `--send` 才外发。
- `--print-launchd` 只输出太平洋时区 Mac 的模板，默认不发送。生成时可指定 `--state-dir`、`--first-close YYYY-MM-DD`（首次收盘前跳过）和 `--discord --send`（沿用选股频道，异常走系统频道）。`--scheduled` 在各时点后 1 分钟扫描，16:35 ET 生成盘后名单。休市和窗口外跳过。
- 本机已启用 `com.yifanchen.equity-swing-moomoo-observe`，沿用下方原状态目录。首次收盘为 2026-12-30，次交易日 09:51 ET 起每 45 分钟发送，正常日最后一轮 15:51 ET。需用户登录、Mac 唤醒且 OpenD 行情可用。用 `launchctl print "gui/$(id -u)/com.yifanchen.equity-swing-moomoo-observe"` 和状态目录下的 `moomoo-watch.{stdout,stderr}.log` 检查运行情况。
- 可选 `--source web` 使用项目密钥加载器中的 `MOOMOO_ACCESS_TOKEN`（OAuth `quote:read`）。不读取朋友的凭证，不会回退 OpenD。Web 使用独立筛选范围，未套用 OpenD 交易所列表，未完成真实授权测试。认证、限频或数据错误停止本轮。详见 [Web 筛选](https://open.moomoo.com/api/quote/screening-and-ranks/stock-screen)、[批量报价](https://open.moomoo.com/api/quote/realtime/stock-quote) 和 [OpenD 快照](https://openapi.moomoo.com/moomoo-api-doc/en/quote/get-market-snapshot.html)。
- 离线测试 `python3 -B -m unittest tests.test_equity_swing.test_moomoo_watch`。

### Alpaca 影子监控

本机盘前、盘中、盘后三项定时任务从主仓运行，继续共用原目录 `work/equity-swing-dev/state/equity_swing`。不要删除该目录或另起同日监控。下方通用示例默认使用当前工作目录下的状态，检查本机现有账本请在主仓运行以下只读命令。

```sh
python3 -B -m equity_swing.live_monitor --status --feed iex --state-dir "$PWD/work/equity-swing-dev/state/equity_swing"
```

**Qullamaggie 盘前状态通知**（`equity_swing/ops.py`）。本机周一至周五 06:25 PT 的 `--watch --discord --send` 任务使用系统专用 `DISCORD_OPS_WEBHOOK_URL`（`#系统监控与报错`），缺失时不回退。沿用其他引擎的 `discord_notifier` 和主仓 `state/discord_events.sqlite3`，按美东日期、行情源和通知类型去重。原选股、模拟事件、持仓告警和盘后卡仍走 `#qullamaggie-setup`。

- 🟢 首轮盘前取数、模拟账本检查通过后报告启动和覆盖数。正常开盘证明等到开盘后核实。🟡 历史覆盖不足、仅使用缓存、股本证明不足、账本锁定等会标为降级。开盘后新发现的证据缺失、行情过期等另报。同一问题不逐轮重复。启动成功不保证允许新开。
- 🔴 启动失败或监控异常退出，即使空仓也尝试告警。可重试的阻断单独提示。⚪ 休市直接通知并退出。通知仅在程序运行后可用。未收到通知时核对 launchd 和本机日志，投递不确定时勿盲目重发。
- 仅 `--discord` 不加 `--send` 时，系统卡只预览。离线示例 `python3 -B -m equity_swing.live_monitor --watch --discord --date 2026-12-25` 走休市路径，不请求行情。测试 `python3 -B -m unittest tests.test_equity_swing.test_ops`。

**盘前 EP 候选卡片**（`equity_swing/premarket_ep.py`）。08:55 ET 的 SIP 任务把固定 220 只及跟踪股与 `snapshots/moomoo-watch/MOOMOO_OPEND/ep-universe-YYYY-MM-DD.json` 合并去重，新增股标「＋」。剔除明确标记的优先股，仍无法证明所有证券均为普通股。核对交易日、完成时间、总数及摘要。名单缺失、无效或扩池行情批次失败时，卡片注明 `MISSING`、`INVALID` 或 `FETCH_FAILED`，保留固定池结果。IEX、自选 `--universe-file` 及 `--fixed-only` 跳过扩池。

- 价格及成交量全用同源未复权数据。SIP 截至当前时间减 20 分钟，只读已经结束的五分钟柱。新增股先查昨收与盘前柱，最新涨幅至少 5% 再补长历史并复核昨收。缺昨收、无柱或末柱结束比截点落后超过五分钟均单列。QQQ 风险开启时跳空门槛 10%，关闭时 15%，未知时不出候选。原流动性、历史和前期涨幅要求不变。固定与新增分别计可比、跳空、候选数。沿用 Alpaca 共享预算与互斥锁。
- 从上一交易日收盘查到扫描启动时刻，最迟 09:25 ET。行情和新闻分列时间。按候选、剔除前三、近门槛前三的顺序共查最多 8 只，另查最多 4 个行业，每次取最新一页 50 条，标出失败和有后页。仅接受时间有效、标题有公司名或代码且文章标签无矛盾的个股消息。短码及 HBM 需明确代码标记或公司名，过滤纯行情、除息和内部人卖股等。无结果、被过滤、未查询和查询失败分别记录。
- 同行业至少 3 只达到当日跳空门槛（含后续被剔除者），才用同行代码联合查新闻。标题须提及行业且文章标签至少关联一只同组股。行业背景仅补给个股查询成功且没有可信标题的成员，保留直接消息和失败状态。卡片分列个股、行业、未知、剔除及接近门槛。标题不证明因果，不影响入选。三组量价列表均空时仅列盘前成交额前三，按每柱收盘价乘成交量估算。
- 仅观察，快照在 `<state-dir>/snapshots/premarket_ep/`，不写影子账本。`--no-news` 跳过新闻，`--fixed-only` 输出独立 `-fixed.json`，可随 `--print-launchd` 生成固定池模板。离线测试 `python3 -B -m unittest tests.test_equity_swing.test_ep_dynamic tests.test_equity_swing.test_premarket_ep`。

```sh
# 沿用上文 MOOPY、DEPS，两个任务须使用同一状态目录。仅在名单缺失且窗口开放时补建。
PYTHONPATH="$DEPS" "$MOOPY" -B -m equity_swing.moomoo_watch --prepare-ep --state-dir "$PWD/work/equity-swing-dev/state/equity_swing"
python3 -B -m equity_swing.premarket_ep --feed sip --fixed-only
python3 -B -m equity_swing.premarket_ep --feed sip --discord
python3 -B -m equity_swing.premarket_ep --feed sip --discord --send
python3 -B -m equity_swing.premarket_ep --print-launchd --feed sip --discord --send  # 周一至周五 05:55 PT (08:55 ET)
```

**可选 IEX 盘中观察卡**（`equity_swing/intraday_watchlist.py`）。仅当 `live_monitor --watch --feed iex` 附加 `--iex-watchlist` 或 `--track` 时，在执行持仓保护后检查扫描时点。本机未开启此选项，避免与 OpenD 重复发卡。09:50 ET 起每 45 分钟一次，正常日最后一轮 15:50，半日市在收盘前截止。无新突破也报告覆盖和卡点。沿用 `--discord --send` 才实际发送，勿重复启动现有任务。可在该命令上附加 `--track PANW,NET`，仅标星或追加观察股。没有额外常驻进程。

- 池内观察使用上一交易日及之前的 IEX 日线。↑ 表示近 21、63、126 个交易日任一涨幅在可排名池前 5%。有平台用最长合格平台高，其他股票只标 20 日高。最新收柱超过此前 42 日高单列，可能与平台分组重叠。QQQ 昨收状态与 QQQ、SPY 当日变动分列。
- 首次突破展示要求五分钟收盘在平台上方、当日上涨、量比 ≥1.5、离日低不超过 20 日平均日内振幅（ADR）。首次记录时间、价格与平台，后续分仍在上方与已跌回。量比优先用过去 20 个完整常规日同时段，缺轮廓时正常交易日用均量按已过时长线性估算并标 ≈，开盘时误差可能较大。当天缺柱不推算累计量或日低，缺最新柱不用旧价。IEX 仅覆盖局部成交。卡片为观察分组，未验证公司行动，不产生交易意图。
- 本地全量分组与首次记录在 `<state-dir>/snapshots/intraday/YYYY-MM-DD-iex-{preview,live}/`。首次记录表示扫描见到，投递结果另查通知库。按时点去重，超时不补发。卡片异常走系统频道。测试用 `python3 -B -m unittest discover -s tests/test_equity_swing -t .`。
- 内置观察池 220 只。仅当默认运行的现有影子账本指纹精确匹配原始 110 只时，沿用原池进行影子评估。自定义池、费用、行情源和账本校验不放宽。缺日、缺上日结算或配置不符时单列账本受阻，允许独立观察，严禁跳日、清库重开或记为无交易样本。

日线与单日五分钟线每批最多 50 票，跨美东日期的五分钟线每批最多 5 票。各批独立追踪游标，达到默认 20 页仍有续页就拒绝该次结果。离线回归可运行 `python3 -B -m unittest tests.test_equity_swing.test_recovery tests.test_equity_swing.test_phase4_live_monitor`。

Phase 4 新增模块（仅离线/本地影子模拟盘研究，零夜航社配额、零券商下单路径）：`equity_swing/alpaca_client.py`（严格只读 `data.alpaca.markets` GET 客户端、禁交易端点、同源 `iex`/`sip` 校验、50 票分批、`30%` 限流余量、`1 GiB` RSS 守卫与 `10 MiB × 5` 轮转日志）、`equity_swing/universe.py`（冻结 L1 普通股名单与资产分类过滤，显式披露幸存者偏差与 `pit_verified=false`）、`equity_swing/live_monitor.py`（单写者 `WriterLock` + SQLite 持久化影子账本与盘中/盘后监控，默认关闭外发，显式 `--discord --send` 才推送至 `#qullamaggie-setup`；dry-run 独立记录至 `equity_swing_dry_run_log` 不占用真实 `--send` 去重键，当日盘前 5Min 轮廓精确缓存秒启，`--watch` 对齐 5Min 边界并支持优雅退出与限流退避；延迟 feed `LABEL_ONLY_TTL_EXPIRED` 禁新开，持仓缺柱立即锁账并推故障告警）。遵循仓库 `AGENTS.md` 与 `TD-027` 硬冻结边界，未接入 Alpaca Paper Trade 或实盘下单 API。

```sh
python3 -B -m equity_swing.live_monitor --probe
python3 -B -m equity_swing.live_monitor --status --state-dir state/equity_swing
python3 -B -m equity_swing.live_monitor --once --feed iex --discord
python3 -B -m equity_swing.live_monitor --once --feed iex --discord --refresh-premarket
python3 -B -m equity_swing.live_monitor --watch --feed iex --discord --send
python3 -B -m equity_swing.live_monitor --print-launchd --feed iex --discord --send
```

#### 影子模拟的证据和恢复要求

- `--status` 只读。两种 `--print-launchd` 模板默认不带 `--send`。探测和行情共用本地预算库，默认滚动 60 秒最多 140 次。401/403 触发停机，包括探测返回的 403。历史探测成功不能证明实时权限。
- 真实 GET 逐页检查本地账户预算凭据。缺证、超期或窗口不足以覆盖超时，均在读取凭证前拒绝。监控与 EOD 可用 `--account-budget-db` 指定同一预算库，默认使用 `<state-dir>/alpaca_budget.sqlite3`。同目录的同名 `.access.json` 文件（默认为 `alpaca_budget.access.json`）须由操作员核实，含 `database` 绝对规范路径、整数 `rpm`、含时区的 ISO 时间 `start` 和 `end`、确认在途清零的 `prior_requests_drained=true`。只有所有客户端共用同一预算库时才能选 `all_clients_shared`。已核实独占时段可用 `exclusive_window`。代码不自动生成授权文件。
- 本机另有固定版本优化器使用独立计数，采用 `mode=optimizer_exclusive_window`。必须核实其他调用方已排除，指定实际优化器状态目录的规范绝对路径 `optimizer_dir`。逐页读取凭证前，尝试对已有 `loop.lock` 加共享锁，核查 `loop.sqlite3` 中最近 60 秒无请求且没有未到期冷却，再复查授权与正股预算。保持锁至 HTTP 完成或异常退出。锁忙、证据不全或超期时禁止请求。两侧的锁不替代账户独占确认。引入其他设备、外部脚本、手动补数或更换优化器时，应先停用当前授权并重新核查。
- 每日从 `<state-dir>/evidence/YYYY-MM-DD-iex.json` 读取人工核实的证据。日期使用美东交易日。下例展示字段格式，禁止用示例代替核实。时间必须含时区。`from` 覆盖至少此前 275 个自然日，`known_at` 在开盘前 24 小时至本次观察时点之间。`unchanged` 只列已核实区间股本口径一致的证券 ID。`normal_open_at` 只列已核实正常开盘的证券及 09:30 ET 时点。证据需要在当天各次运行时可读。
- 缺证时相应股票禁止新开。EP 另需正常开盘证明。持仓换基不明、持仓缺柱或取数故障时锁账并撤销待开，操作员需立即核对持仓、缺失区间和资金。禁止删除状态或另起运行绕过锁。没有自动公司行动源。持仓可用人工核实的完整 `splits` 列表换基。每项须有 `security`、唯一 `action_id`、交易日 `effective`、含时区的已知时点 `known`、精确比例字符串 `ratio`（新股数/旧股数）及 `version=raw-unadjusted-v1`。该证券不得同时列入 `unchanged`。每个后续交易日继续提供覆盖期内的完整链。开盘后才知、零股、换基链改变均拒绝。持仓退出均线统一换基，涉及拆股的证券暂停新开，排名池证据不全时暂停 BO。SIP 在在线监控中禁新开，EOD 的 SIP 截止为收盘且收盘后至少 20 分钟才可查询。
- 旧检查点缺少运行身份或费用摘要时拒绝自动续跑。先在离线副本核对旧仓、资金、事件与费用，未完成迁移不得直接切换。有快照库时 QQQ 首次连续 159 个交易日固定种子，之后延续。日线冲突或缺日使门控失效。盘中同一证券同一时间的已见柱出现冲突会阻断处理。已有预留按严格后续槽模拟，过期信号不追补。
- 账本和待发通知同事务落库，按关闭、预演和外发三种模式隔离。显式 429 且有有效 Retry-After 时，冷却到期后由同模式后续周期重试。过期入场提示丢弃。未确认送达的事件请人工对账。空头观察需要显式借券情景，仅接受可核验的同源五根 1Min 修订细化父柱。

```json
{
  "day": "2026-12-28",
  "feed": "IEX",
  "from": "2026-03-01",
  "known_at": "2026-12-28T09:30:00-05:00",
  "unchanged": ["US:NASDAQ:EXAMPLE"],
  "normal_open_at": {"US:NASDAQ:EXAMPLE": "2026-12-28T09:30:00-05:00"}
}
```

#### 离线恢复与验证

`python3 -B -m equity_swing.runner` 从合成数据计算候选、排名和入场，逐柱保护至收盘。空头通过 `short_journal.ShortReplay` 在临时独立 `short_obs.sqlite3` 中记录输入和摘要，重启重放保守与对照路径并分别计算资金。两条路径仅用于诊断。借券费跨日须提供完整收盘价及更新后的 SMA10，停牌复牌要另附证据。在线 `--with-short-obs` 仍只预留路径。

旧版账本只可从独立、无 WAL 的一致备份迁移。例如下列命令只接受已核实的旧版收盘账、费表和名单，另建文件，不安装到监控目录。自定义名单须同时传入 `--universe-file`。无法核实来源、持仓或时序时保持停用。

```sh
python3 -B -m equity_swing.migrate_legacy "$OFFLINE_COPY" "$NEW_COPY" --sha256 "$VERIFIED_SHA256" --run-id "$RUN_ID" --feed iex
```

新日表保存实现毛利、浮盈变化、实付费用、借费、其他现金变动和固定本金及复利收益。旧日表按原始字段保留。历史成交身份使用原型的确定性 UUID5，正式身份协议待评审。

盘后标签只用于观察。“已突破”没有验证完整的盘中开盘区间和量能条件，“临近突破”也不保证进入相对强度排名。

盘后选股与跟踪股诊断卡片（`equity_swing/eod_watchlist.py`）：`universe.py` 已扩展至 220 只高流动性 NYSE/NASDAQ 普通股；盘后默认用同源 `sip` 1Day 拉取全池并输出 `QQQ` 主门控 + `SPY/IWM` 诊断对照、「已突破（含涨远提示与可选新闻/并购标签）」「临近突破（现价 → 突破位 +X%）」「我的跟踪（按卡点自动分组）」卡片至 `#qullamaggie-setup`。

```sh
python3 -B -m equity_swing.eod_watchlist --feed sip --track PANW,SHOP,RBLX --discord
python3 -B -m equity_swing.eod_watchlist --feed sip --track PANW,SHOP,RBLX --discord --send
python3 -B -m equity_swing.eod_watchlist --print-launchd --feed sip --discord --send  # 周一至周五 13:37 PT (16:37 ET)
```

## Antigravity 与 Codex 协作

Codex 的每份报告都保存在本仓库的 `review/` 目录下，Antigravity 直接从该目录读取完整报告。该目录由 Git 忽略，报告仅保存在本地。

跨会话规划先看 [项目待办 TODO.md](TODO.md)，其中有任务编号、优先级、验收条件和可复制的只读评审指令。再用 [HANDOFF.md](HANDOFF.md) 核对最近交接。多个智能体可分别评审同一版清单，由一位汇总更新。

用 Antigravity 打开本仓库根目录，检查项目级 `.agents/skills/` 中的五个 Skill。若当前会话还未发现它们，重新打开项目或新建会话。默认由 Antigravity 实现、Codex 独立审查，同一任务只保留一位代码写入者。没有后台轮询、自动推送或自动修复循环。

| 在 Antigravity 中输入 | 作用 |
|---|---|
| `/align 复述这次修改的目标和边界` | 开发前确定目标、不改项和验收条件 |
| `/sharpen 把这个想法整理成可以验证的需求` | 只改写需求，保留用户决定项 |
| `/handoff 为 flow-o2 建立交接单，记录任务开始前的 HEAD` | 在本地 `review/flow-o2/` 创建或更新任务资料，支持中途换手 |
| `/ask-codex 独立审查 flow-o2 的已提交改动，只审一次` | 预览范围并按本次授权调用一次独立 Codex CLI |
| `/ketchup 汇总 flow-o2 的版本、证据、未结问题和下一步` | 只读恢复上下文，核对报告是否过期 |

**第一次使用**。开发开始前用 `/handoff` 固定任务起点。已有改动时要指定实际起始提交。实现者在获得授权后提交本地改动，填写交接单的验收条件、测试命令和结果。工作区要干净，未跟踪的根目录 `.DS_Store` 除外。用户明确要求送审后才使用 `/ask-codex`。如果 Codex 接管了实现，改由 Antigravity 复核，记录双方参与范围。

脚本也可以从项目根手动使用。以下为两个不同时点的示例，初始化和预览都不调用模型。

```sh
# 开发前，只初始化一次
python3 -B agent_review.py flow-o2 --init "$(git rev-parse HEAD)" --owner antigravity

# 完成开发、提交并填写 review/flow-o2/HANDOFF.md 后
python3 -B agent_review.py flow-o2 --head "$(git rev-parse HEAD)"
```

正式送审只在确认范围和用户授权后，在预览命令末追加 `--send`。复审两步都追加 `--previous 上轮完整SHA`，并在交接单中保留上轮编号和反例。初始 BASE 不变。每轮独立保存 `review/<任务>/rNN-<短SHA>/scope.json`、`status` 和有效的 `report.md`。作者回复写到同目录 `response.md`。若版本变化、模型失败、必需证据缺失或输出不合规，不能视为通过。只有报告与当前任务和完整提交一致才可引用。代码审查、策略晋级和发布授权分别判断。

**判定规则**。无发现才可给 `PASS`，仅有 P2 时为 `PASS_WITH_NOTES`，含 P0 或 P1 时为 `CHANGES_REQUESTED`。关键证据不足时可单列 `BLOCKED`。结论与问题列表矛盾会阻断本轮，不生成有效报告。轮次按现存最大编号加一。CLI 调用失败时查看当轮的 `diagnostic.txt`，其中只记录分类提示及可用的退出码，不保存原始错误输出。分类仅供排查，不自动重试。

**数据范围与费用**。脚本从 Git 对象导出暂存于临时目录的已提交源码快照，含根目录 Python、Markdown、HTML、.gitignore 和作为普通文本的项目技能，以及指定版本的代码差异。只发送交接单隐私分隔符前的文字。不会复制工作区的 .env、行情分片、账本或本地归档。内置检查覆盖常见 Nightwatch 密钥前缀及无引号的环境变量赋值等部分格式，送审前仍需核对全部快照及差异。审查进程通过 [Codex 配置项](https://developers.openai.com/codex/config-reference/) `web_search="disabled"` 关闭网页搜索。CLI 只读沙箱不承诺隔离所有本机读取。仅对可信项目使用。需要已登录的 Codex CLI，正式调用仍需连接模型服务并使用额度，最长等待 15 分钟。运行 `python3 -B -m unittest tests.test_agent_review` 可离线检查协作流程。

## 多引擎架构总览（盘中 Nightwatch 优先｜历史 K 线独立补缺）

四本本地模拟账本分别记录 SPX Vertical、GEX Buyer、Flow MAIN 和 Pulse T3。前三个引擎由独立的 `LaunchAgent` 错峰启动，Pulse T3 由观察台的 `--t3-shadow` 开关启用。四者均使用 Python 3 标准库。

| 引擎 | 盘中额外模拟 | 每日 RSI 的规则对照 |
|---|---|---|
| Flow | `F1_SHADOW` 单列因满仓或同标的同向已有仓而拒绝的信号 | MAIN 按时段、到期日、结构、价差、Contour 和 Put 入场前 SPY 走势等分别回放 |
| GEX Buyer | 无额外账本 | A–E 入场筛选与初始止损退出回放。入场按历史、前向分期并按版本拆分，缺失版本单列（TD-030） |
| Pulse T3 | 无额外账本 | 保留逐笔移动锁利退出检查，新策略开发暂停（TD-014） |
| SPX Vertical | 无额外账本 | 暂无每日入场或退出规则配对，强平时间研究仅检查数据覆盖 |

四个引擎还会在 Strategy Lab 用同一标的、同日同半小时内不重叠的随机窗口对照标的走势。该指标不衡量期权净收益。日报沿用已有样本，缺少交易或有效报价时可能没有新增配对。

1. **引擎 1 · SPX 0DTE 垂直价差卖方 (`market_monitor.py`)** — `09:20 ET`（`06:20 AM PT`）启动
   - 仅使用 `SPX` Heatmap + 5 分钟 K 线（`spx-vertical-2.4`），10:00–12:30 ET 入场、13:00 ET 强平（短腿至少距现价 `1.25 × ATR`、失效价按近两根极值外扩 `0.50 × ATR`）；空仓保持 5 分钟已完成桶扫描，持仓自动切至每 30 秒盯盘退出（新开仓写入 `strategy_version`，历史 NULL 不倒填），推送至 `#spx日内垂直交易`。
2. **引擎 2 · GEX 0DTE/1DTE 方向买方 (`gex_buyer_monitor.py`)** — `09:22 ET`（`06:22 AM PT`）启动
   - 扫描 15 只高流动性核心标的（`gex-buyer-1.2`，ADR-041 由 `1.1` 升级：手续费统一 `$0.65/张/边`、单笔绝对上限 `MAX_CONTRACTS_PER_TRADE=3`、`day_pnl` 按平仓 ET 日统计并强制 `$5,000` 本金含 `$1,000` 储备即 `$4,000` 可用上限；空仓保持 5 分钟 Heatmap 快照扫描，持仓切至每 30 秒批量报价与 Parity 现货盯盘，2-tick 确认窗口约 1 分钟；新开仓写入 `strategy_version`，历史 NULL 不倒填），3 层评分≥55（含 **`SHORT_GAMMA_AVALANCHE` 下行紫→黄真空瀑布**与 **`10:30 ET` 负 GEX 增仓极性分水岭**防御），-22%/+150% 双轨棘轮管理（**2 次连续确认 + 宽点差 >15% `Stops-on-Hold` 暂停止损 + 标的端 ATR / Delta 自适应吊灯追踪**；扫描与盯市统一按 Heatmap 桶完成时刻 `bucket_at + 5m` 校验防同一快照重复计入止损；对现货来源、当日有效性、鲜度与单调推进执行统一校验，不合格现货不参与结构目标/峰值更新或 `spot_verified`；`SCALE_OUT_50` 半仓分批退出事务持久化确认计数与时间戳；遇重复/乱序/缺失/坏报价时拦截期权端止损追踪同时先推进独立新鲜现货恢复或确认并保留原 `last_mark_option_price` HOLD ROI），`15:40 ET` 强平 0DTE（避开 MOC 尾盘跳空），推送至 `#gex-0dte方向买方`。
3. **原引擎 3 · Flow 异常大单 × GEX 归因 (`flow_monitor.py`)** — 本机已停用。以下保留原策略说明供历史复核。
   - 空仓每 1 分钟轮询 `/v1/flow/trades`，持仓每 30 秒盯盘退出并每 1 分钟轮询 `/v1/flow/trades`（单腿 Ask/AA ≥ \$20 万、均价 ≥ \$2.00、2–45 DTE、告警年龄 ≤ 5 分钟），**前置过滤 OPRA 绑股多腿/对倒条件码**（`k/n-s/c/d/h/P/QCC`）并划分 **`ISO_OPENING / SWEEP / LOB_OPENING / AUCTION_SMALL / STANDARD`** 确信度层级；**优先复用引擎 2 已缓存的 5 分钟 Heatmap 快照**降低配额消耗；叠加 GEX 三维结构标签、ANCHOR 空间余量、**非对称大紫规则**（区分下方紫→黄吸铁 `+2`、上方破位大紫 `ABOVE_BROKEN_PW` 禁追 Call 扣分与 `ABOVE_SQUEEZE_TRAP` 逼空警示）与执行价差/追高门禁（Ask 入场）。
   - 同时维护 `MAIN`（**事务级 `$5,000` 本金含 `$1,000` 储备 / `$4,000` 可用资金上限 + 严格 Heatmap 完整性 / `ABOVE_BROKEN_PW` / ANCHOR 空间门禁**）与 `F1_SHADOW` 容量拒单对照账本（`state/flow_book.sqlite3` + `logs/flow_decisions.jsonl`），按 `$0.65/张/边` 保守佣金建模；盯市与可执行退出报价鲜度分离（安静持仓 `<= 1800s`、退出强平 `<= 120s` 且按行情时间戳去重防重复计入止损确认），按实时 Bid 执行 `-20%` 双确认硬止损（2-tick 确认约 1 分钟；宽点差 >15% 触发 `Stops-on-Hold` 暂停止损，连续 2 次推送 `#系统监控与报错` 告警）、`+50%` 回吐 `20pp`（底线 `+30%`）优先于未武装硬止损触发移动止盈（百分比严格 `round(..., 4)`）及 NYSE 常规/半日市收盘强平（`15:40` / `12:40 ET`），缺失合约报价自动退避 `1.0s` 重试一次且连续 2 分钟缺失再推送 Discord 故障告警，推送至 `#flow异常大单归因`。
   - **Flow MAIN 实验版 `flow-gex-ict-1.4`**（ADR-041 由 `flow-gex-ict-1.3` 升级，统一 `$5,000` 本金含 `$1,000` 储备 / `$4,000` 可用上限，并支持浮亏同步扣减可用额度与触发日损熔断）每个美东交易日可开 10 笔，同时最多 5 仓。同日同合约不重开，同标的同方向不叠仓。$4,000 可用占用上限扣除当日已实现与未实现净亏损，盈利不扩容，含入场手续费。按实际平仓 ET 日期统计，净损益 ≤ −$500 或平仓时间损坏时停开新仓。已有仓位仍可能继续亏损。实际 `ICT_` 平仓后同标的同方向冷却 20 分钟。常规日 14:30 ET、半日市 11:30 ET 截止。F1 仍最多 15 仓。
   - **ICT 仅作影子对照**。默认 `--watch`、`--once` 及兼容选项 `--no-ict-exit` 均不拉取新增正股 K 线。只有显式添加 `--ict-shadow-rest` 且使用 `--watch` 并保留研究归档时才尝试采样。现有定时任务未启用，成功取数的计费权重仍待核验。以连续 25 根完整正股分钟线检查扫高失败或两根反向收盘破位，Put 镜像。窗口结束后只在 120 秒内观察收到数据后的新鲜双边报价，价差 ≤ 15%。触发时记录假设退出 Bid，MAIN 继续盯市至原规则退出，不释放资金或启动冷却。
   - **采样预算**。NVDA 的分钟 ISO 查询返回 HTTP 400，要求 `from` 为 `YYYY-MM-DD`。显式启用时仅作一次性抽样。每个标的每日最多请求一页当日数据，最多 500 根，全天所有持仓合计最多 2 次。若发现分页或截断即暂停当天该项采样，不追页。按本地每 20 根 1 unit 估算，每次原子预扣 25，独立日预算上限 50（失败不退、重启不重置）。仅在 discover 授权且预留后月余量仍至少 15,000 时请求。成功请求权重、盘前覆盖尚未核实。启动看 `ict_mode`、`ict_permitted`、`daily_loss_blocked`，盯市看 `ict_windows` 和 `ict_shadow_signals`。极少量观察有选择偏差，不能当作连续覆盖。详见 ADR-017。
4. **组件 4 · Nightwatch 多标的脉冲与微结构观察台 (`spx_pulse_desk.py`)** — 可定时或手动启动（默认 `http://127.0.0.1:8765`，严格只读 `仅观察 · 非交易建议`）
   - 基于 Nightwatch Pro+ WebSocket 流（`nightwatch_stream.py`）+ REST 回补搭建的本地网页监控台（`spx_pulse_ui.html`），支持自选股/自定义代码切换（`SPX`、`SPY`、`QQQ`、`IWM`、`NVDA`、`TSLA`、`AAPL`、`MSFT`、`META`、`AMD`、`GOOGL`、`AMZN`、`MU`、`SNDK` 等）、暗色弹窗月历选日与 `1m / 5m / 15m / 1D` 多周期K线。实时启动时默认开启**多标的常驻 WS 订阅**（`keep_spx_pinned=True`）：`market` 与 `flow` 连接同时订阅全部自选标的并按标的独立聚合/落盘 1m K 线与大单流，`option-quotes`、Radar、尾盘观察、SPX 微结构、Forecast V2、T3 与 `/api/exit-pair` 始终锁定 `SPX` 后台持续运行；前端切到任意个股或自定义代码（自动增量订阅 `stock-trades` + `flow`）均不暂停 SPX 采集。
   - **因果多指标共振引擎 (`desk_overlays.py`)**：严格 `<= t` 零未来函数，融合 **买卖翻多/空**、**承接吸收/派发压制**、**Put空竭/Call多竭**、**4门0DTE点火/中继**（`spx_flow_pulse.py`，含非 SPX 点数自适应缩放及 VWAP `±1.25σ` 防追高门控）、**`SPX × QQQ` 实时跨指数 SMT 背离、开盘池双扫顺势 (`DUAL_SWEEP_CONT`) / 单扫反转 (`SINGLE_SWEEP_REVERSAL`) 与 4 分钟 `Dual-CISD` 防单指假突破门控**（`compute_cross_index_smt` / `compute_dual_index_opening_sweep`，单指陷阱或逆双扫触发升档限制 ≤ T2）、**Daye QT 季度序列 (`3-6-9` / `T90mO`) 与每小时 Q4 末端衰竭防追锁 (`q4_climax_locked`)** 与 **L1/Flex盘口微结构**（`spx_microstructure.py`：采用 **U 型日内波动率时钟 Variance Clock** + 60 秒平值奇点下限，新增 **25Δ Put 偏度急陡预警 `skew_steepening_bear`**、**25Δ Call 偏度倒挂追价 `call_skew_inversion_bull`**、**`Liq` 双边撤单红牌 `liq_bilateral_withdrawal_shock`**、**Ep.4 五步回踩门铃状态机 `ep4_pullback_ready_bull/bear`** 与 1m `skew_history` N 日基线持久化），在图上渲染纵深共振光柱、带箭头指向引线的堆叠胶囊标签及 `共振(≥2) / 强共振(≥3) / 全部原始` 过滤切换。
   - **Pulse T3+ 0DTE 本地影子模拟 (`pulse_t3_paper.py` / `--t3-shadow`)**：美东 `09:40–15:20 ET` 内监测到 `SPX` 出现 **T3+** 强共振（需满足 `|z_vwap| ≤ 1.0`、期权入场 `Ask ≤ $20`、未命中 `Q4` 衰竭禁追锁与 `Liq` 双边撤单红牌、最新完成 1m K 线不滞后且取价后仍处于入场窗及运行期 `>= 3,000` 配额守卫；`11:45–13:15 ET` 午间震荡窗要求 `T4+` 确信度）且当前空仓时，自动在本地 `state/pulse_t3_book.sqlite3` 模拟买入 1 张平值 0DTE `SPXW` Call/Put（实时 Ask 入场、Bid 出场、往返 `$2` 手续费，盯市前先执行 UTC 严格单调报价戳检查防乱序/重复报价误触移动止损，同步记录 **5 步决策思维链 CoT** 与平仓 **`loss_reflection`** 护栏），沿用升级后的 GEX 0DTE 退出引擎（独立 5s T3 盯市线程、QQQ 对照仅用新鲜 WS、`15s` WS 实时报价优先盯市 + `TRAILING_STOP` / `BREAKEVEN_STOP` 1-tick 立即锁利 + `1.3 × ATR_5m` 标端初始保护 + Delta 自适应吊灯 + `-22%` 2-tick 确认硬止损 + 宽点差 >15% `Stops-on-Hold` + `25m` 钝化截断 + `15:40 ET` / 半日市 `12:40 ET` 强平），启动 `/v1/discover` 预检失败时跳过 `--reconstruct`/WS/GEX 后台拉取，并通过 `GET /api/t3-shadow` 与 `pulse_t3_paper.py --summary` 查看胜率与资金收益率，将开平仓信号推送至 `#pulse观察台`（`pulse`）、收盘汇总统一推送至每日复盘频道（`report`）、启动就绪/休市通知及预检/盯市异常故障告警推送至系统运维频道（`ops`）（**严格本地模拟，不发送券商订单**）。
   - **SPX 尾盘观察（Stage A+B+C 独立旁路：`tail_observer.py`、`tail_engine.py`、`tail_stage_bc.py`、`tail_report.py`、`tail_discord.py`）**默认关闭。仅在已启用实时流的 Pulse 中显式指定 `--tail-observe` 才采样（`--tail-discord` / `--tail-discord-reversals` 启用专属推送）。复用现有 WS 与既有 `SPX` `dealer_gex_live` 轮询，额外 REST、连接和订阅均为 0。独立写入 `state/research/spx_tail_observer.sqlite3`，不参与四策略账本与买卖交易。
     - Stage A：收盘前 35 分钟至收盘后 5 分钟记录行情，控制事件全天保留；八个检查点按 `[T, T+3s)` 冻结、`15:50` 严格 `< T`；同日重启水合已落库证据；离线 `--replay` 在同一只读快照中核对水线、缺口分段及实际行数。详见 `ADR-020`。
     - Stage B & C：对 `VERIFIED_MINUTE` 计算预设方向基准（未认证一律 `UNAVAILABLE`）、`CP_55` 延续假设、收盘最后可见 SPX 对账与 `[C-30m, C-10m)` `AVReversalTracker` 盘中反转实验；提供 `--evaluate` 多日 `T1-02` 无泄漏配对增量对照；以被动 GEX 旁路计算冻结独立票表 `tail_votes_c1`（±30/±25/±20，负 Gamma 仅强化非零方向，分差 ≥21），并通过事务型 `tail_outbox` 严格无回退推送至 `DISCORD_TAIL_WEBHOOK_URL`（过窗跳过、遵循 429、超时置 `UNCERTAIN`）。详见 `ADR-021`。
     - **Discord 尾盘彩票观察**（ADR-022）沿用同一开关和频道。正常交易日 15:51 和 15:55 ET 各一张卡，半日市随收盘提前。先给观望原因或一张当日 SPXW 研究候选，再列实际采样、报价、每张权利金、到期回本点与失效时间。只有完整分钟、方向获独立证据支持、同步平值报价及同向虚值报价均合格，并且到期回本距离不超过上分钟振幅时才列合约。15:55 还要确认前一段走势延续。有效期取所用点位与报价中最早时间加 2 秒，发出前若过期改发观望。Discord 传输也可能延迟，过时请忽略。16:01 ET 只核对最后可见点位，进程收盘退出时汇总采样。不会下单或写入影子账本。
     - **尾盘数据分级（ADR-027）**。盘中卡、日终 Discord 和离线质量表共用冻结快照。A 为严格完整分钟，只有 A 可进入原有合约筛选。B 要求至少 57/60 秒、首秒和末秒都有点位、最大间隔 ≤2 秒、最大接收延迟 ≤5 秒、单一连接且无采集断档。B 仅展示参考方向，不计正式方向统计。C 显示缺口原因，不展示方向。日终按两个时段汇总，时间标签指判定时刻，涨跌点数来自此前一分钟。覆盖率分母是七个预定分钟共 420 秒，不含收盘核对。沿用现有推送开关和时间。
     - **排查漏采**。Pulse 的 `ws_status.market_receive` / `flow_receive` 按连接统计已解码与已交付的非空文本、同批额外消息数和峰值分发耗时。两计数的瞬时差可包含排队中的文本。尾盘报价在同合约、同代次、同控制/冻结区段内合并等待中的更新，保留最新无效状态。看 `domain_counters` 时区分主动合并和容量丢弃。尾盘 SQLite 沿用 14 个自然日清理窗口，默认容量保护阈值调整为 4 GiB（含 WAL 等），不再单独删除留存期内的原始行情。
   - **每日闭环 RSI 复盘 (`daily_rsi_review.py`)**：0 API 消耗离线严格按成交平仓日（`closed_at < 次日 00:00 ET`）读取 4 本独立本地影子账本（同步记录 SPX 垂直价差 5 步 CoT 与引擎分化的 `loss_reflection` 归因，统一无论是否附带诊断 JSON 均以可执行借方阈值精确判定 `LOSS_LIMIT_125_PER_CONTRACT` 与 clean-mid 止损，缺证据样本独立归入 `unverified_losses` 且不污染 `loss_buckets`），计算 Expectancy 与 Profit Factor、打标 5 类根因并与当日 Junkman 蒸馏笔记按引文级完整 ET 时间戳（严格保留原始秒级精度，分钟级 ISO 如 `09:50-05:00` 同分钟均判为 `UNKNOWN_TIME`；禁止把无时间戳引文借给早期引文时间，且图片必须直属 `PRE_TRADE` 引文或全 KP 均为事前并通过魔数校验才可升级为 `图文已确认`）做严格交叉归因，受多日重复初筛阈值与真实 Walk-Forward 样本外晋级门禁约束输出 `knowledge_hub/rsi_reviews/YYYY-MM-DD.md` 与稳定根因 ID 的 `rsi_proposals.json`（历史日回放默认隔离不污染提案账本，已接入 `20:00 ET` 定时蒸馏任务 `--run-rsi-review`）。
   - **每日盘后逐笔复盘与分页投递 (`daily_trade_review.py` / `trade_review_data.py` / `trade_investigation.py` / `trade_review_render.py`)**：0 API 消耗离线按 `mode=ro` 读取四本独立本地账本与 `state/research/index.sqlite3`，默认截止 `收盘 + 20 分钟`（常规 `16:20 ET`、半日市 `13:20 ET`；盘中预览强制截断为当前时钟且禁止 `--send`、续传与未来 `--as-of`），区分**今日开仓 / 今日全平 / 跨日未平**并按十进制逐笔与数量守恒对账（对 `OPEN` 及截止后平仓遮蔽未来可变字段并用全量 O2 协议帧校验因果重算 Flow 在途状态、缺库/字段不全或非法/倒序 `opened_at`/`closed_at` 隔离入异常卡片且完整总额显式为未知并单独列已知小计而非 `$0.00`、优先结构化现货并严限带“现货”标签的旧 CoT 上下文且时间标未知、GEX 严格按整数校验分批/终平数量守恒，研究索引/分片损坏优雅降级 `PARTIAL`；排除 Flow `F1_SHADOW`、按版本独立重放 Flow O2 与 `flow-ict-exhaustion-v2` 观察状态），为每笔净亏损独立重建时间线（严格限定持仓窗口 `[opened, closed]` 与 15s 鲜度，抽样时严守“样本中首次观察”与 `证据不足`），输出 `state/trade_reviews/YYYY-MM-DD/rNNN/` 冻结文件与 `state/trade_review_runs.sqlite3` 隔离批次（严格区分 `preview` / `official` / `revision`，每日仅允许一个 `official` 批次进入投递且 `--revise` 仅生成草稿不可连带 `--send`，陈旧或已被取代未投递 `official` 预览禁止续发，前置 `HALTED_UNCERTAIN`/`HALTED_4XX` 阻塞日隔离上浮至 `blocked_prior_sessions`）；显式传入 `--send`（或 `--resume --send` / 修订批次须 `--resume --revision N --send`）才在校验当前时钟 ≥ 收盘+20m、未发送草稿 `input_hash` 一致性及全批冻结页 SHA-256 哈希后按严格无回退路由（仅 `DISCORD_REPORT_WEBHOOK_URL`）按序分页推送至 `#每日复盘与样本外`。
   - **全景叠加指标与右/底部面板**：VWAP `±1σ / ±2σ`（个股成交量加权、SPX 期权流加权或 TWAP，绝不以 SPY 替代 SPX）、**`SMA9 / EMA20` 与 `OR30`（09:30–10:00 ET 高低/中点）+ 动态日内高低中点**独立开关、**右上角多标的新鲜报价 HUD**（仅展示内存已有实时报价，绝不跨标的换算）、GEX 磁吸/三维墙体诊断、主图右侧价格轴对齐 GEX/VEX 分布侧栏（支持开屏自动零额外 REST 复用本地 5m 共享快照、未命中时 1-unit `/snapshot` 写回共享缓存、强正/负节点黄/紫极值高亮、GEX 快照 ET 时间戳角标、多到期矩阵与 VEX 持久化，`/api/heatmap`）、**右侧全高双标签栏 `大单全景 | 结构与脉冲`**（默认展示「大单全景」，通过零新增 API 消耗的 `GET /api/flow-overview` 实时汇总内存大单流：窗口/门槛/C+P/方向/0DTE/Sweep 本地筛选、明确标注 `双边 WS / 仅 Ask 侧` 方向覆盖、Call/Put 红绿占比条、平值附近成交方向方块带（实心=主动买）与连续同向主动买横幅、按行权价聚合的 Call/Put 蝴蝶梯形图（黄/紫极值高亮 + 现价虚线 + `👑 King / CW / PW` 标记））、底部波动率/IV Rank 与期限结构（`/api/volatility`）、完整 **RTH 全时段 ICT Macro 窗口（含 `09:30 1st P.FVG` / 因果 `IFVG` 反转、`CISD` + `50% C.E` 识别、`15:30 预谋 CM-1` / `MOC 海龟汤 CM-3` 与 `CBP/SRP` 前兆评分）**、因果 ICT 结构（`IBH/IBL`、`Gap Mid`、`FVG` 失衡区回补追踪、`BSL/SSL` 扫流动性），支持 `state/spx_pulse_desk.sqlite3` 本地缓存免配额快速复盘与 `--reconstruct` 当日历史点火还原。回归测试含 `node tests/test_ignition_ui.cjs` 与 `node tests/test_pulse_flow_ui.cjs`。
   - **四引擎共享本地 Heatmap 缓存 (`shared_heatmap_cache.py` → `state/shared_heatmap_cache.sqlite3`)**：在 `market_monitor.py`、`gex_buyer_monitor.py`、`flow_monitor.py` 与 `spx_pulse_desk.py`（含 Web UI）之间实现 5m 已完成快照双向写穿与只读互用，严格隔离 `/snapshot` 已完成桶与 `/live` 矩阵并校验完成因果性（禁止未来或未完成桶）；同日同一标的同 5m 桶任一引擎或 UI 拉取一次后，其余所有组件零额外 REST 配额直接复用本地缓存。

```bash
# 管理无人值守 LaunchAgent（--service spx | gex-buyer | flow | pulse | distiller | trade-review | discord-relay）
# 旧 Flow 日内服务已停，不纳入批量安装。flow-files 是独立的本地索引任务。
python3 manage_schedule.py --service pulse --install
python3 manage_schedule.py --service distiller --install
python3 manage_schedule.py --service discord-relay --install   # 常驻 KeepAlive 守护（127.0.0.1:8787 Discord 转发与 knowledge_hub/raw/ 归档）
python3 manage_schedule.py --service trade-review --preview   # 预览盘后逐笔复盘定时配置（13:20 & 16:20 ET，自动附带 --enabled-since 当日 ET 防补发启用前日期）
python3 manage_schedule.py --service trade-review --enabled-since 2026-12-14 --preview
python3 manage_schedule.py --service pulse --status
python3 flow_paper.py --summary
python3 gex_buyer_paper.py --summary
python3 pulse_t3_paper.py --summary
python3 daily_rsi_review.py --date 2026-12-11   # 离线每日闭环 RSI 复盘（0 API 消耗）
python3 daily_trade_review.py --date 2026-12-14 --as-of 2026-12-14T16:20:00-05:00 --preview   # 离线盘后逐笔复盘预览（默认不发 Discord）
python3 daily_trade_review.py --date 2026-12-14 --resume --revision 2 --send   # 显式指定更正版本续发（普通 --scheduled 仅发送 official 批次）
python3 -B tail_observer.py --diagnose-archive 2026-12-15   # 按索引前缀只读诊断旧归档与 QUEUE_DROP（UNVERIFIED）
python3 -B tail_observer.py --replay 2026-12-15   # 0 配额离线确定性回放并渲染三张尾盘本地预览卡与质量报告
python3 -B tail_observer.py --evaluate 2026-12-15   # 0 配额离线多日覆盖率与 50->51 / 51->55 配对增量报告
python3 secrets_loader.py --setup   # 交互式录入 DISCORD_TAIL_WEBHOOK_URL（已有项直接回车保留）
python3 -B tail_observer.py --test-discord --send   # 显式发送一条无交易测试卡到「尾盘bot」频道
python3 manage_schedule.py --service pulse --with-tail-observe --with-tail-discord --install   # 升级 Pulse 定时任务开启尾盘采样与推送
python3 strategy_eval_gate.py --all --trials 4   # 离线防过拟合晋级门禁（DSR / CPCV / CVaR95 / 压力滑点）

# 手动启动本地多标的 Nightwatch 只读观察台（访问 http://127.0.0.1:8765，可选 --discord 与 --t3-shadow）
python3 spx_pulse_desk.py --host 127.0.0.1 --port 8765 --discord --discord-min-tier 2 --t3-shadow
# 可选：加 --reconstruct 从 Nightwatch 回拉当日 0DTE 流水重构历史共振与点火
python3 spx_pulse_desk.py --host 127.0.0.1 --port 8765 --reconstruct
```

四套本地组件共享跨进程 Nightwatch 限流协调器（`state/nightwatch_rate_limit.json` 文件锁：全账户 60s 内 ≤55 RPM、Heatmap `/snapshot` ≥1.05s 间隔、429 `Retry-After` 完整跨进程冷却不截断）、被动无密钥 REST 遥测（`logs/nightwatch_rest_telemetry.jsonl`，覆盖 `NightwatchClient` 与 `stream_token`/`dealer_gex_live`，仅记端点路径、状态码、耗时与配额头）与月度配额保护（`/v1/discover` 启动预检 + `< 15,000` 预警、`< 3,000` 暂停开新仓），4 本本地影子账本彼此资金隔离（`spx_vertical` / `pulse_t3` / `gex_buyer` / `flow` MAIN 均已按 ADR-041 统一为 `$5,000` 本金含 `$1,000` 储备、`$4,000` 可用；`pulse-t3-1.1` 新增 `strategy_version`、日损 `-$500`、日上限 3 笔与 15m 冷却）。可随时用只读脚本生成 `TD-007` Pro vs Pro+ 配额决策包：

```bash
python3 -B rest_quota_report.py --as-of 2026-12-25
python3 -B rest_quota_report.py --as-of 2026-12-25 --json
```

## SPX Radar 日内参考带（ADR-023，研究观察）

正常交易日启动实时 Pulse 时自动采集到 `state/research/spx_radar.sqlite3`（自定义 `--research-archive-dir` 时跟随归档目录）。`--no-radar` 可单独关闭。Demo、无流、禁用研究归档均不开采集。复用原生 SPX 和已确认的同日 SPXW 报价，无新增订阅、REST、订单或第五本账本。需要 Pulse 在锚点前持续订阅 SPX。查看其他标的、断线、数据过期、休市或提前收盘都可能没有区间，系统不会自动补拉。

- 09:35 和 12:00 ET 分别冻结全日尺度的参考半幅。午间缺失时保留早盘原标签。滚动带从 09:35 开始，10:00 至 15:30 每半小时换档。启动错过窗口不会补写。手动版单独保存。盘前带等待可靠的非临期 IV 和正式收盘数据。
- `GET /api/radar` 返回当天最新可知状态。历史例子为 `/api/radar?date=2026-12-15&as_of=2026-12-15T17:04:02Z`。日期为 ET，时刻必须含时区，二者同时给出时必须同日。仅给日期则截至当日收盘后 5 秒或当前时刻中较早者。只读接口不发起行情请求。Pulse 的 `/api/state` 与 SSE 的 `radar` 为实时 SPX 缓存摘要，历史和演示模式不混入实时值。
- Pulse 的 SPX 分钟图默认显示 **Radar**。工具栏可独立开关。紫色实线标示上下轨，虚线为锚点。可切换固定、滚动和手动版本。点「详情」查看实际生效时间、锚定与当前跨式中价、触轨、确认突破和收回时间。手机初次打开默认收起 GEX 侧栏，可单独开启。
- 移动十字线按对应 K 线的起始时刻回看 Radar，移出恢复最新摘要。只回溯 Radar，其他 Pulse 面板保持原口径。回看只查询本地归档，不会触发行情请求。断线或摘要过期隐藏现价定位，已冻结的收盘版本标注为历史。切换非 SPX、日线或演示时隐藏图层。
- `fixed`、`rolling`、`manual` 各有独立 `version_id` 和 `available_at`。历史游标应按可见时间查询。位置和占用率可越界。全日半幅 `halfwidth` 与最新同步跨式中价和 `live_straddle.straddle_mid` 分开显示。上轨和下轨均不代表固定概率、方向或到期回本价。触轨只代表观察到，突破需要连续两根同代次完整分钟。缺少完整分钟时 `breakout=UNKNOWN`。尾盘专属 Discord 已启用时仅在点位新鲜的 15:51 / 15:55 卡片追加位置说明，不参与投票。
- 以下命令只用标准库。演示使用临时数据库。仅 `--manual` 需要当前实时采集且写独立版本。CSV 必须使用新路径。日期范围含首尾，常规日需等到 16:20 ET 后。空样本和缺报价不算策略胜负。

```bash
python3 -B radar_review.py --demo
python3 -B radar_review.py --manual
python3 -B radar_review.py --as-of 2026-12-17T17:15:00Z
python3 -B radar_review.py --from-date 2026-12-17 --to-date 2026-12-18 --shadows --csv /tmp/radar-days.csv
python3 -B -m unittest tests.test_spx_radar
```

可选浏览器回归需本机 Node、Playwright、Chromium 和 Lightweight Charts 4.2.1 standalone 文件。运行 `CHART_JS=/path/to/lightweight-charts.standalone.production.js node tests/test_spx_radar_ui.cjs`，可用 `CHROME_PATH` 指定 Chrome。浏览器请求全部由本地夹具响应，合成截图写到 `review/spx-radar/`。Pulse 前端已改为本地托管 `static/vendor/lightweight-charts-4.2.1.standalone.production.js`（附 `LICENSE`、`NOTICE` 与 `SHA256SUMS.txt`）并在页脚保留 TradingView 署名链接；历史模式查看热力图禁止触发付费 REST，切换上下文遇 T3 持仓 HTTP `409` 时前端显式提示而不清图（见 `tests/test_pulse_safety_m0.py` 与 `docs/pulse_v2_api_contract.md`）。

**新版多窗口桌面/移动端前端与 Tauri 2 原生 macOS 壳 (`pulse-desktop/`, M0–M6 · ADR-045)**：基于 React 19 + Lightweight Charts 5.4（Apache-2.0）+ Dockview 4.13（MIT）+ Zustand 5 + Tauri 2（MIT/Apache-2.0），桌面端支持三种预设布局（`SPX 盘中主力`、`多标的联动`、`复盘+预测并排`）、多屏独立副屏弹窗（`?popout=<panel>` / Tauri 原生窗口位置记忆）、快捷键（`1–4` 切周期、`r`/`0` 重置、`Shift+R` 开关回放、`Cmd/Ctrl+S` 保存布局）、工作区布局持久化、4 个原生 `IPanePrimitive` 图层（含 `BSL扫高`/`SSL扫低` 与 `IBH`/`IBL`/缺口中轴）、独立 `V1共振` / `V2点火` / `原始Pulse` 开关、9 种画线工具（含 7 档斐波那契回撤、串行持久化与失败重试/回滚）、统一因果回放条及只读 `GET /api/v2/volatility` 波动率接口（严格校验本地接收时间白名单、拒收全空错误缓存、零外呼、严禁真实模式混入 Mock 或调用旧 `/api/volatility`；`spx_pulse_desk.py` 在 LIVE 后台循环中按交易日/盘中与盘后阶段自动带配额与 300s 失败退避预热本地 `vol_cache` 且不写入全空失败行，前端波动率面板支持手动刷新、LIVE `MISSING` 15s 重读以及 Nightwatch 小数波动率 `iv_pct`/`rv_pct`/`expiry` 与 `implied_vol_pct` 格式化展示；旧版 `/` 与 `/forecast` 页面兼容保留）；窄屏（`<= 767px`）或 `?view=mobile` 自动切换紧凑只读移动壳（底部 4 Tab：`看盘 / 大单 / GEX / SPX 预测`，权限受 `/api/v2/capabilities` 控制，断流置顶人工核查条）。`spx_pulse_desk.py --remote-v2-only` 自动识别 `Tailscale-User-Login` / `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头，将远程与 Tailscale Serve 访问强制降级为 `remote_readonly` 并仅放行只读 `/app/`、`/api/v2/*`、`/api/forecast/v2` 与 `/api/radar`（拦截旧版及 `POST` 路由）；`--standby-after-close` 配合 `--auto-exit-close` 在收盘 5 分钟后、休市日或交易日盘前 `00:00–09:24 ET` 重启时自动断开 WS/轮询并转入零配额离线只读待机（次交易日或当日 `09:24 ET` 自动退出移交 `launchd` 早盘启动；进程内跨日切日也会补发 `pulse-desk-startup` 就绪通知并由本地去重表防重复），桌面工具栏内置历史日期选择器与「最新」按钮；午盘 Forecast V2 采集在本地 1m WS 偶发缺根且研究归档无兜底时，采用低频缓存（≥60s 冷却、日上限 10 次）的严格因果 `spx_five_minute_bars` 补齐缺失已完成 5m 桶，离线模式零外呼、绝不伪造。本地构建、原生 macOS `.app` 打包与回归：

```bash
npm --prefix pulse-desktop run typecheck && npm --prefix pulse-desktop run build
cargo test --manifest-path pulse-desktop/src-tauri/Cargo.toml
npm --prefix pulse-desktop run tauri:build   # 产物：pulse-desktop/src-tauri/target/release/bundle/macos/Pulse Desktop.app
node tests/test_pulse_desktop_ui.cjs
node tests/test_pulse_desktop_v2_e2e.cjs
node tests/test_pulse_m5_acceptance.cjs
```

`--shadows` 只读四本账本和研究索引，默认 `--state-dir state`，可用 `--db` 指定 Radar 库。逐档 CSV 区分事件与收盘评分。采用通过质量校验的 15:59 分钟收盘代理，按共同有效日对照开盘后固定带、午间固定带、15:30 滚动带、锚点和固定 ±0.5% 基线，另列月份及午间 IV 分组。最近边界是事后选取。Vertical 短腿轨内、T3 同向已到轨分别模拟跳过，忽略释放资金后的替代交易。T3 同侧触轨收回的提前退出仅统计有可验证报价的配对，按原平仓顺序统计已实现回撤。GEX、Flow 和 Forecast V2 仅作背景对照。该报告不能直接晋级或改变开平仓。

## 历史 K 线与实时行情

历史价格补缺在 `bar_history.py` 中执行，夜航社 REST 消耗为 0。默认只读本地 Pulse 缓存和原生 SPX 分钟归档。SPX Pass-1 只向夜航社请求 Heatmap 并做权限、余额核对。缺分钟线时显示 `LOCAL_GAPS`，不得拿 SPY 替代 SPX 或把 5 分钟线拆成 1 分钟。

```bash
python3 -B bar_history.py --ticker SPX --date 2026-12-14
python3 -B bar_history.py --ticker QQQ --date 2026-12-14
# 仅在需要免费个股或 ETF 补缺时设置 APCA_API_KEY_ID 和 APCA_API_SECRET_KEY，其他项回车保留
python3 secrets_loader.py --setup
python3 -B bar_history.py --ticker QQQ --date 2026-12-14 --alpaca
```

- `--alpaca` 仅在常规或半日交易结束 20 分钟后、存在缺口时请求单个美股或 ETF 的未复权 SIP。最多 5 页，403、429、超时或分页异常不回退到夜航社。没有自动定时下载。参考 [Alpaca 数据权限](https://docs.alpaca.markets/docs/market-data-faq) 和 [历史 K 线接口](https://docs.alpaca.markets/reference/stockbars)。
- 输出的 `missing` 和 `conflicts` 使用分钟起始 Unix 秒。仅统计已收完的常规时段分钟，退出码 2 表示有缺口或输入错误。新取到的数据分源记录于 `state/bar_history/<ticker>/<日期>.json`，旧值优先，价格冲突留待核查。Pulse 查看早于当前会话的日期时读取补缺结果。延迟数据禁止进入盘中决策、实时模拟成交和策略晋级。日线沿用本地缓存，上一交易日缺日线时只从完整的本地分钟序列合成。
- Pulse 的 `/api/state` 提供 `bar_health`，包含加载时缺口、最近接收延迟毫秒、QQQ 鲜度和拒绝计数。WS 指数与正股 tick 的接收延迟须在 0 至 15 秒之间。QQQ 停更时跳过该对照，保留持仓盯市。SPX 监控读取同目录 `spx_pulse_desk.sqlite3` 的专用秒覆盖表，要求从开盘到当前已结束桶每分钟 60 个不同秒、每条延迟最多 2 秒、写入不晚于判断。未命中时仍使用原实时价格路径。
- 以上零额度范围只含历史价格补缺。实时风控、Heatmap、期权报价、Flow、GEX、显式 `--reconstruct` 和接口探针仍可能用额度。运行中的进程在下次启动时加载改动。测试见 `tests/test_bar_history.py`、`tests/test_spx_pulse_desk.py` 与 `tests/test_research_backfill.py`。

## 策略版本 2.3（SPX 0DTE 双向垂直价差）

- 只研究 `SPX` 的当日到期 `SPXW`，常规市美东 `10:00–12:30 ET` 入场、`13:00 ET` 强平，NYSE 半日市自动收紧为 **`10:00–12:10 ET` 入场、`12:40 ET` 强平**（`spx_vertical_entry_cutoff_hm` / `spx_vertical_flat_by_hm`，至少需要 6 根已完成 5 分钟 K 线）；内置 NYSE 交易日、法定假日与半日市日历（`market_calendar.py`，休市日自动退出，收盘前优先完成持仓退场及有界超时重试，失败时保留 OPEN 并推送 `fault` 紧急告警及非零退出码）。
- **双向对称结构（A–G）+ 分层环境门禁**：
  - 看涨结构（`PUT_CREDIT`）：`A–E` 顺势/重心结构需满足现价站在开盘价与日内均价代理（VWAP proxy）上方；若通过**正 Gamma 墙体防守/均值回归结构**（`G` 支撑防守或净 GEX ≥ 0 下的 `F` 正节点收回），不再硬卡开盘价/VWAP proxy。**`G` 墙体须通过 30 分钟持续性检验（较 30 分钟前未衰减 >35%，或净 GEX ≥ 25% 下占全盘 ≥ 25%）**。同时均需满足无负 Gamma 急跌加速、5 分钟回踩/支撑或节点收回确认，短腿在回踩低点与 1×5 分钟波幅以下；选腿若命中强负 GEX 节点（占比 ≥ 15%）自动外移 5 点避让，并记录正 GEX 防守墙。
  - 看跌结构（`CALL_CREDIT`）：对称看跌 `A–E` 需位于开盘价与 VWAP proxy 下方；正 Gamma 下的 `F_bear / G_bear` 阻力防守同样豁免开盘价/VWAP proxy 限制并受同款墙体持续性检验，均需满足无负 Gamma 逼空加速、5 分钟反抽受阻或节点跌破收回确认，短腿在反抽高点与 1×5 分钟波幅以上；同理避让强负 GEX 节点。
  - **高波动扩展与外侧 35% 吸收保护**：当日内 5 分钟 `ATR / Spot ≥ 0.28%` 或输入 `VIX1D ≥ 25` 时自动暂停新开卖方信用价差；若最近 3 根 K 线稳守近期 6 根盘整箱体外侧 35%（且未破 `50% C.E` 中轴），暂停逆势卖出看跌/看涨信用价差。
- 5 分钟波幅按参考图定义为最近最多 14 根 5 分钟 K 线高低差的**中位数**，不是 Wilder ATR。
- Heatmap 的占比按当前可见的 0DTE Top 节点绝对 GEX 作分母，30 分钟变化只对两次快照共有节点计算。共同节点覆盖任意一次快照绝对 GEX 不到 80% 时，自动跳过依赖 30 分钟变化的结构（`A/C/D/E`），仅允许仅依赖当前快照的结构（`B/F/G`）继续参与评估。这个测量仍受 Top 截断偏差影响，不能当作全市场占比。
- 正负 GEX 是对冲方式估计，不单独决定价格方向。`A–G` 是未验证的研究假设。
- 初始实盘设计上限：每次一组 5/10 点价差，整个策略同时只允许一组；净 credit 须 ≥ `$0.50` 且买卖摩擦可控，单组最大理论亏损不超过 `$500`，账户内至少保留 `$1,000` 的策略专用现金。日内亏损达到 `$250` 停止新仓；**同日止损或亏损后硬锁定禁止反手开反向 Spread 与同日再入场**（不补仓、不滚仓、不反手追损）。
- 卖方价差使用实际可执行报价计算：开仓净 credit = 短腿 bid − 长腿 ask；平仓净 debit = 短腿 ask − 长腿 bid。双腿时间戳与现货时间戳均统一规范化为 UTC 独立单调校验（要求短长两腿相对上次已消费完整组合均严格推进且分开记录单腿最高已见戳防交替更新死等；拦截盘前/倒序/单腿推进报价的一切期权侧追踪武装与 TP/止损退出并在完整组合恢复时清零计数与 `first_breach_*`，同时在期权不可用时仍允许独立新鲜现货按含等号边界更新 `spot_breach_hits` 并触发紧急复核；禁用期权时间戳代偿现货），收盘末轮强平优先在有界截止时刻（`deadline_ts`）内直接查询双腿报价、以剩余预算限制 SQLite `busy_timeout` 并在获取写锁后与 `commit` 前二次复核截止时刻（超预算回滚并发 `UNRESOLVED_OPEN_POSITION`），所有唤醒出口统一收敛至收盘记录与通知流程。退出规则含 **+50% 激活追踪棘轮 → 回撤至 +25% 锁利（`TRAILING_PROFIT_LOCK_25_PERCENT`）或 +75% 止盈（`TAKE_PROFIT_75_PERCENT_CREDIT`，若长腿 bid = `$0.00` 则标记 `close_short_only` 单平空头腿）**、**宽点差 `Stops-on-Hold` 暂停止损**（短腿 bid=0 或相对价差 >15% / 组合点差比 >35% 时挂起期权端止损）、**Clean-Mid 净止损 `min(1.0× credit, $125)`（`LOSS_LIMIT_1X_CLEAN_MID`，需连续 2 轮询确认）**、现货结构失效（最近两根 5m K 线极值叠加 `0.25 × ATR` 缓冲且限于短腿内侧 `2` 点、需连续 **2 分钟** 确认，过滤单根毛刺）或 `13:00 ET` 强平。持仓期间自动切换 **1 分钟** 盯盘，且在现货端点短暂不可用时仍继续用新鲜双腿期权报价执行止盈/止损/时间平仓兜底。滑点与跳价可能使实际亏损超过预设线。

### 影子仓位的数据故障处理

- SPX Vertical 的 `--watch --shadow` 在原持仓轮询中读取本机 Pulse 的 `127.0.0.1:8765/api/exit-pair`（两个重复的 `symbol` 参数）。Pulse 须在 LIVE、SPX、当日模式且覆盖两腿。REST 为主，同一时刻平仓价冲突阻断，缺失或过期时允许完整 WS 双腿接管。Pulse 未运行、切标、历史或演示模式时仍可使用合格 REST。两路共享夜航社上游，均失效时等待下一轮，不补造成交。
- Flow MAIN 报价超前不超过 250ms 时，单轮最多等待一次并按真实时钟复核。盘中混合批次将原缺失重试留给 MAIN，F1 独有缺失等下一轮。最后强平轮仍重试全部缺失合约。
- 启用 `--discord` 后，SPX 和 Flow MAIN 持续异常一般从第二轮起在系统监控频道合并通知，重新取得可用报价后发恢复通知。已有收盘报告附本次进程的检查量、异常次数、受影响仓数、恢复耗时、未恢复仓数、最大观测延迟和 WS 接管次数。恢复耗时按每仓首次异常到恢复检查的间隔累加，并非逐秒测得的断网时长。进程重启后重新统计。

- SPX 按开仓时的短腿和长腿时间分别记录。即使另一腿缺失、过期或倒序，有效腿的最新时间仍会保存。两腿都超过上次已用组合、且均未倒退时才允许按新组合退出。
- SPX、GEX 和 Pulse 在期权请求失败时继续处理独立、有效的现货。新现货恢复会清零确认次数。若止损已经确认，恢复报价时仍须有有效的越线证据，重复时间不增加票数。证据缺失或过期则继续紧急复核，独立的期权退出和到期强平仍可使用合格报价。
- GEX 和 Pulse 拒绝倒挂报价，避免错误高点启动追踪。合法宽点差仍按原来的 Stops-on-Hold 规则处理。

## 5. Junkman 知识蒸馏站与 RSI 演进台 (`junkman_distiller.py` / `junkman_web.py`)

仅收录 `junk_man` 的盘中发言与永久本地截图（全部数据存放于 `.gitignore` 的 `knowledge_hub/`，绝不提交群聊原文或私有截图），支持 **API 多模态自动蒸馏 + 零费用离线包由 Antigravity 蒸馏** 双模式，并提供本地三栏学习站 + 可编辑 **6 阶段生命周期（`OBSERVED -> HYPOTHESIS -> BACKTEST_CHECK -> HUMAN_APPROVED -> DEPLOYED -> POST_MONITOR`，规范化内容指纹保留正负号、比较符与单位以区分相反阈值并防 `[事前/事后]` 注释或同修订多次导入产生重复 `-2/-3` 候选）** RSI 引擎看板（`fcntl.flock` 并发锁 + 原子备份写入 + 非法数组元素/损坏 JSON 阻断），以及一键导出给朋友的**统一只读分享版**（默认由脚本与 Web 托管导出至 `knowledge_hub/exports/share_managed`，保留既有无标记旧目录不破坏；强校验 `.junkman_share_export.json` 的 `managed_by`/`profile` 归属且拒绝损坏/外源/符号链接目录，升级纯旧目录可用 `--upgrade-legacy-export` 保留完整备份后迁移；分享产物清理引文 `raw_quotes[].local_images` 与绝对部署路径，顶层及 `daily_records[].rsi_proposals[]` 均深度擦除前后置正负美元/USD/美金/胜率与权益字段；分享发布强制启用并校验 `functions/_middleware.js` 完整模板内容后方可执行 Cloudflare Pages 部署）：

```bash
# 1. 初始化专题体系底座（从 research_archive/ 导入）并导出统一分享站
python3 junkman_distiller.py --seed-archive --export-site knowledge_hub/exports/share_managed
python3 junkman_distiller.py --export-site knowledge_hub/exports/share --upgrade-legacy-export  # 无损升级旧版目录（保留 legacy_backup）

# 2. 本地启动私密学习库 & 可编辑 RSI 引擎看板（http://127.0.0.1:8788）
python3 junkman_web.py --seed-if-empty

# 3. 可选：安全配置 Gemini / OpenAI API Key 实现盘后自动看图蒸馏（无 Key 时自动走离线基线并生成 bundles/）
python3 junkman_distiller.py --setup-llm-key gemini
python3 junkman_distiller.py --date 2026-12-10 --mode auto
python3 manage_schedule.py --service distiller --install   # 每日 20:00 ET (17:00 PT) 自动蒸馏并更新分享站（无新消息自动跳过）

# 4. Antigravity 离线精炼结果回写 & 一键导出并同步到 Cloudflare Pages（含只读 RSI 看板）
python3 junkman_distiller.py --apply-distillation knowledge_hub/bundles/2026-12-10_antigravity.json --auto-deploy
python3 junkman_distiller.py --export-site knowledge_hub/exports/share_managed --deploy-cf-project junkman-study-share
```

旧版蒸馏 LaunchAgent 若仍使用默认的 `knowledge_hub/exports/share`，脚本会在原有的自动蒸馏、复盘和发布参数组合下改用 `share_managed`，旧目录保持原样。手动升级始终生成并核验密码门，回执和部署指南指向最终目录。

## 运行测试

```bash
# 运行全部单元测试（含策略、GEX买方、Flow归因、脉冲/微结构、Pulse T3+、Junkman蒸馏/RSI台、报价重试/告警防抖与防过拟合晋级门禁）
# 从仓库根目录运行 tests/ 下的全部 Python 测试
python3 -m unittest discover -v

# 单跑 SPX 尾盘观察，使用临时 SQLite 和模拟时钟
python3 -B -m unittest -v tests.test_tail_observer tests.test_tail_stage_bc tests.test_tail_delivery

# 离线查看 4 套影子账本的日频 DSR / 固定曲线块稳定性 / CVaR95 诊断（必须提供归属目标账本的可验证 provenance、规范化 `(ledger, raw_pk)` 唯一身份、强制时区化平仓戳 closed_at、互不重叠测试区间、统一版本与选参 selected_params 溯源、逐笔成本及聚合 OOS 正净/压力期望的 Walk-Forward 样本外记录才可晋级 PROMOTE_READY）
python3 strategy_eval_gate.py --all --trials 4

# 单跑核心垂直价差研究测试与夹具评估
python3 -m unittest -v tests.test_strategy
python3 spx_vertical.py /path/to/fixture.json
```

`fixture.json` 包含 `bars`（至少 6 根、每根含 `end_at/open/high/low/close`）、`session_high_usd`（当日真实最高价）、`heatmap_30m_ago`、`heatmap_now`、`side`、`quote`、`sleeve_equity_usd`、`day_pnl_usd`。快照使用 Nightwatch `GET /v1/derived/heatmap/SPX/snapshot` 格式。测试文件 `fixture()` 是最小完整样例。所有时间必须有时区。

`nightwatch_client.py` 是只读 REST 客户端，用 `YEHANGSHE_API_KEY` 环境变量鉴权，支持 `discover`、Heatmap snapshot、SPX 5 分钟 K 线和 SPXW 批量报价；处理 202、429、503 的有限退避。仓库不保存 Key。当前桌面运行环境没有该变量，尚未完成实测连通和配额读取。

### 离线验收的数据要求

主样本和样本外各层的 `ledger`、`engine`、交易 ID 账本前缀必须相符。SPX 和 GEX 的时间型主键按同一 UTC 时刻去重。GEX 和 Flow 必须提供真实开仓张数，GEX 分批平仓使用初始数量。数量不明时压力收益显示 `unverified`，没有晋级资格。固定单张的 SPX 和 Pulse 可从策略约束推导数量。RSI 按引擎区分不同账本的同名交易，从 SQLite 加载时保留开仓时间的原始精度，同一分钟缺秒的证据记为 `UNKNOWN_TIME`。

## 定时取数与本地模拟

`market_monitor.py` 在运行时先调用免费 `GET /v1/discover` 检查权限和当月剩余额度（`< 15,000` 发出预警，`< 3,000` 自动暂停开新仓并仅保留持仓止损监控）。`--watch` 从美东 `9:35` 起在每个已完成的五分钟桶后读取一次 **SPX** Heatmap；相隔 30 分钟的快照保存在被 Git 忽略的 `state/market_monitor.sqlite3`。空仓时每 5 分钟评估一次，持有影子仓位时自动切至每 30 秒（`:25`/`:55`）盯盘退出；只有结构、时间和回踩条件都通过时，才查询 5 点宽价差的两腿报价。程序在美东 `13:00` 结束并自动发送收盘汇总。当前规则至少需要 6 根已完成 5 分钟 K 线（`10:00 ET` 即可开始评估，入场窗为 `10:00–12:30 ET`）。

```bash
# 在同一终端安全设置 YEHANGSHE_API_KEY 环境变量后：
python3 market_monitor.py --once
python3 market_monitor.py --watch
# 已安全设置 DISCORD_SPX_WEBHOOK_URL 时，可选择发送研究候选：
python3 market_monitor.py --watch --discord
```

输出 `WAITING` 表示尚无 30 分钟前的本次会话快照；`NO_TRADE` 表示规则不满足；`RESEARCH_CANDIDATE` 只表示研究候选，含两腿指示性报价和理论最大亏损，**不代表账户状态已核对、订单已提交或已成交**。`DATA_FAILURE` 时不能开新仓，任何已持仓必须立即人工核查。程序需要在交易日由操作者启动并保持运行；目前没有安装每天自动启动的系统任务。

Nightwatch 公共 REST/OpenAPI 当前没有模拟账户下单、订单状态或持仓查询接口。因此本程序**不会提交 Nightwatch 模拟单**，也无法自动管理网页里已有的仓位。不能用网页账户的现金余额代替策略专用 $5,000 风险额度。SPX 盘中优先检查 Pulse 的原生 SPX 秒覆盖，未命中时实时价格接口为 `GET /v1/stocks/bars/SPX?interval=1m&from=YYYY-MM-DD&to=YYYY-MM-DD&limit=500`：按 `bar_at`（1 分钟 UTC 开始时间）与 `open_usd/high_usd/low_usd/close_usd` 严格因果聚合为完整 5 分钟 K 线（任一分钟缺失或未完成均安全返回 `DATA_FAILURE`）。不能从缺席的 Top 节点或模糊时间戳推断数据。

### 本地影子模拟（需显式开启）

```bash
python3 market_monitor.py --watch --shadow
# 已在进程环境安全设置 Webhook 时，另加 --discord 发送研究信号和本地模拟记录
```

`--shadow` 用 Nightwatch 已完成的 SPX Heatmap、5 分钟价格和 SPXW 两腿报价，在被 Git 忽略的 `state/shadow_book.sqlite3` 中记录**本地假设成交**。它不连接 Nightwatch 网页模拟账户、Robinhood 或其他券商；网页里不会出现订单。开仓按短腿 bid 减长腿 ask，再扣 0.10 点模拟滑点并记 `$2` 开仓手续费；平仓按短腿 ask 减长腿 bid，再加 0.10 点模拟滑点并按来回 `$4`（`$2` 开 + `$2` 平）计入 Robinhood SPXW 估算手续费。这些是研究用的假设价格，不是实际成交证明，也不代表真实订单拒绝或极端流动性风险。每次只开一组 5 点宽价差，最大理论亏损不超过 `$500`，并保留 `$1,000` 的 `$5,000` 策略额度；日内**已实现**净亏损达到 `$250` 停止新仓。已开仓按每 30 秒盯盘两腿报价（若遇到瞬时不可用/缺腿先退避 `1.5s` 重试一次），按 `spread_exit.py` 的失效价、`$125` 止损、+50% 激活/+25% 锁利/+75% 止盈棘轮与 `13:00 ET` 时间规则记录模拟退出（`trailing_armed` 状态持久化）。数据持续缺失或报价过期时，仓位留在账本并输出 `SHADOW_URGENT_REVIEW`（连续 2 分钟异常推送 Discord 告警），需要人工核查。

Discord 消息中的 `shadow_open`、`shadow_close` 明确标记为“本地模拟、假设成交”，不使用券商成交事件类型。模拟账本只供分析，不能用来衡量真实执行质量。运行前仍需用真实授权数据验证 Nightwatch 返回字段；没有设置 `YEHANGSHE_API_KEY` 时，程序在启动校验处停止。

## Discord 通知

`discord_notifier.py` 支持多频道路由（未单独配置时自动回退到 `DISCORD_SPX_WEBHOOK_URL` 并在 `stderr` 记录显式告警；`deliver(..., strict_channel=True)` 与 `tail` 频道严禁回退，且 `deliver()` 内已使用 `BEGIN IMMEDIATE` 防并发重复投递）：

- `DISCORD_SPX_WEBHOOK_URL`：`#spx日内垂直交易`（`signal` / `shadow_open` / `shadow_close`）
- `DISCORD_OPS_WEBHOOK_URL`：`#系统监控与报错`（`ops` 启动/休市通知、`fault` 报错告警）
- `DISCORD_REPORT_WEBHOOK_URL`：`#每日复盘与样本外`（`report` 13:00 ET 收盘汇总）
- `DISCORD_PREMARKET_WEBHOOK_URL`：`#盘前计划与经济日历`（`plan`）
- `DISCORD_GEX_BUYER_WEBHOOK_URL`：`#gex-0dte方向买方`
- `DISCORD_FLOW_WEBHOOK_URL`：`#flow异常大单归因`
- `DISCORD_PULSE_WEBHOOK_URL`：`#pulse观察台`（`pulse` 路由，未配置时回退至 `DISCORD_SPX_WEBHOOK_URL`）

输入 JSON 事件的 `event_type` 支持 `plan`、`signal`、`submitted`、`filled`、`exit_signal`、`exit_fill`、`fault`、`ops`、`report`；每条需要 `session_date_et` 和 `signal_id`。`filled` 与 `exit_fill` 还必须提供 `broker_order_id`，以免把信号写成成交。

```bash
python3 discord_notifier.py /path/to/event.json            # 只预览消息
python3 discord_notifier.py /path/to/event.json --send     # 实际发送
python3 discord_notifier.py --test-connection              # 在本机终端隐藏粘贴 Webhook，发送一条无交易测试
python3 discord_notifier.py --test-all-channels            # 逐一测试已配置的所有频道 Webhook
```

实际发送前，在运行该命令的进程环境中安全设置 `DISCORD_SPX_WEBHOOK_URL`；不要把完整 URL 放入命令历史、仓库或日志。通知状态保存在被 Git 忽略的 `state/discord_events.sqlite3`，同一交易日、信号 ID、事件类型最多自动发送一次。超时会标记为“发送结果不确定”，需要先检查 Discord 频道，再人工决定是否重发。Discord 429 按返回的 `Retry-After` 等待后，由上层调度器重试。当前没有后台调度器，因此不会自动监控或自动发布交易信号。

若 Discord 明确返回 4xx，状态会记录为 `rejected_状态码`，再次手动运行测试可重试；网络超时或 5xx 仍视为结果不确定。错误输出只显示 HTTP 状态与 Discord 数字错误码，不显示 Webhook 或原始响应。Discord `40333` 通常指 Cloudflare 拒绝请求；`50001` 为缺少访问权限；`50027` 为无效 Webhook token。先依据错误码处理，再重试，避免反复触发无效请求限制。

### Mac mini 无人值守自动盯盘（`launchd` + `caffeinate`）

在美西时区睡觉期间，可安装系统级 `LaunchAgent`，每个工作日自动按美东开盘前（`09:20–09:26 ET`，美西 `06:20–06:26 AM`）唤醒运行各引擎，支持节假日自动退出与盘后自动收尾，日志保存在被 Git 忽略的 `logs/` 目录：

```bash
python3 manage_schedule.py --preview                 # 预览生成的 launchd XML plist（不含任何密钥）
python3 manage_schedule.py --service pulse --preview # 预览 Pulse 观察台（09:26 ET 自启 + ≥2柱共振推Discord + 收盘后5分钟自动退出）
python3 manage_schedule.py --service pulse --install
python3 manage_schedule.py --service distiller --install # 安装并启用观察台工作日自动任务
python3 manage_schedule.py --service discord-relay --install # 安装 24/7 KeepAlive Discord 本地接收转发常驻守护（127.0.0.1:8787）
python3 manage_schedule.py --status                  # 查看运行与加载状态
python3 manage_schedule.py --uninstall               # 停用并移除自动任务
```

> 建议同时在 Mac mini 的「系统设置 → 能源」开启 **“显示器关闭时防止自动进入睡眠”**（并确保在 `.env` 已通过 `python3 secrets_loader.py --setup` 保存凭证）。

## 启动前自检与影子账本汇总

### 一次配置、自动读取凭证（免每次复制粘贴）

程序按 `环境变量` → `macOS Keychain` → `被 Git 忽略且权限为 0600 的本地 .env` 顺序自动读取 `YEHANGSHE_API_KEY` 与 `DISCORD_SPX_WEBHOOK_URL`。在终端执行一次隐藏配置后，后续运行 `preflight_check.py` 或无人值守实时盯盘（`caffeinate -i python3 market_monitor.py --watch --shadow --discord` / `launchd`）都会自动读取，无需再手动粘贴密钥：

```bash
# 方式 A（推荐，适合常驻与 launchd 无人值守）：写入被 Git 忽略的 0600 本地 .env
python3 secrets_loader.py --setup

# 方式 B：写入 macOS 系统钥匙串（Keychain）
python3 secrets_loader.py --setup --backend keychain

# 检查凭证来源（只打印状态与来源，不打印密钥本身）
python3 secrets_loader.py --check
```

`preflight_check.py` 用于在不运行策略循环的前提下，只读检查 Nightwatch 账户权限与月度配额、校验 SPX Heatmap/K 线/SPXW 报价响应字段，以及测试 Discord `My Trading Signal` 频道 Webhook 连通性。**请仅通过上述本地安全方式或环境变量提供凭证，切勿将密钥粘贴到聊天窗口、写入代码或提交到 Git。**

```bash
# 1) 仅检查 /v1/discover 订阅权限与配额（不消耗月度额度），隐藏输入 Key：
python3 preflight_check.py --prompt

# 2) 检查 discover + SPX Heatmap / 5m OHLC 字段结构 + 1 次 SPXW 报价 + Discord 连通测试：
python3 preflight_check.py --prompt --probe-spx --probe-quote --test-discord

# 3) 仅测试 Discord My Trading Signal Webhook：
python3 preflight_check.py --prompt --discord-only
```

`local_paper.py --summary` 用于统计本地影子账本（`state/shadow_book.sqlite3`）中的胜率、已实现盈亏、最大回撤及平仓原因分布：

```bash
python3 local_paper.py --summary
python3 local_paper.py --summary --session 2026-11-11
```

## SPX 路径预测与逐根回放（研究版 V1）

从 Pulse 顶栏进入 **SPX 路径预测**，或打开本机 `http://127.0.0.1:8765/forecast`。页面通过 `GET /api/forecast` 只读访问研究目录，每分钟刷新。Pulse 其他标的切换、演示及分享站与此页无关。

```bash
# 已有 SPX 研究归档时，离线生成或刷新历史回放及可直接打开的单文件页面
python3 -B spx_forecast.py
# 仅验证预测模块
python3 -B -m unittest tests.test_spx_forecast
```

- 默认输出 `state/research/spx_forecast_v1.json` 与 `state/research/spx_forecast_v1.html`。HTML 内嵌本地研究数据，打开不联网，重新导出才更新。自定义路径时，传入 `--research-dir` 与两个服务的 `--research-archive-dir` 保持一致。
- **历史回放**只取已过去的交易日。按分钟历史或本地五分钟缓存重建，缺少真实接收时刻的热图按桶结束时可见。10:05 ET 固定价格锚点，有可靠接收时间时按两桶热图和开盘 K 线全部可见的时间重建，10:08 ET 及以后才齐全则跳过。后续缺口只影响对应五分钟桶，缺任一评分点时保留预测但不计入整日评分。
- **回放操作**支持按日期选日、点击回放/单步微调（支持倍速与 `Space`/`←`/`→`/`[`/`]` 快捷键）或拖动滑杆逐根揭示实际 K 线，点击情景胶囊可单独聚焦路径。隐藏实际走势或未到 `12:30 ET` 时锁定整日评分；隐藏状态下导航、单步、播放与快捷键均保持隐藏，仅在用户手动勾选「实际走势」后恢复揭示。历史数据包含全天回放窗口的标签，遮蔽仅作用于页面展示，结果属于事后诊断。
- **容错**按条跳过字段损坏的前向预测和标签，不使用后续修订替换首版。缺少页面模板时 `/forecast` 返回 404。导出前检查模板中恰有一个 `/*OFFLINE*/null`，模板缺失或注入点数量错误时保留旧导出。
- **前向记录**依赖新版 `market_monitor.py --watch` 正常运行并启用研究归档，从开盘开始观察。沿用已有数据和异步队列，不增加 API 请求。10:05 至 10:08 ET 前满足条件时记录原始预测，缺开盘桶、缺 K 线或超时则跳过。按首次归档版本只读展示，后续修订不能替换原预测。按已收盘且已收到的五分钟 K 线更新跟踪，五个检查点齐全后读取时自动算分。监控未运行、使用 `--no-research-archive` 或归档丢包时可能缺日。仅打开 Pulse 或导出历史不会补造前向记录。
- 三条路径显示相对权重、触发和失效价、12:30 目标、最贴近路径和实际偏差。A 为初始首选。权重未经概率校准。查看平均绝对误差（MAE，SPX 点数）和两条简单基准，评分定义见 ADR-016。独立观察，不影响信号、仓位、账本或策略晋级。

### 盘中滚动路径预测与 60fps 交互画布（研究版 V2 · ADR-019）

- 新增独立引擎 [spx_forecast_v2.py](spx_forecast_v2.py)（完整保留 `spx_forecast.py` V1 不变）：每帧自当前锚点动态延伸至当日收盘终点（`10:05–15:55 ET` 全天实盘共 71 帧延伸至 `16:00`；半日市与 `08/31–12/11` 仅含上午历史归档的交易日 `10:05–12:55 ET` 共 35 帧延伸至 `13:00`；30 分钟共有 GEX 覆盖 `< 80%` 自动降级置零 `ΔD`，缺桶或迟到仅标单帧 `SKIPPED`）。
- 零额外 Nightwatch API：`market_monitor.py`（上午）与 `spx_pulse_desk.py`（下午被动复用 `pulse_gex_live` + WS 1m K 线，早盘 WS 若短暂缺分钟自动回退只读因果归档 `spx_bars_5m_live` 补齐缺失 5m 桶）已接入每个 5 分钟健康桶的被动 `capture_frame`；Pulse 离线启动 `--no-stream` 同样零联网自动加载本地当日 1m/1D K 线与归档 GEX；只读接口 `GET /api/forecast/v2`（可选 `?mode=...&date=...&full=1`）在前向模式下会按严格因果合并本地已完成 Pulse 5m 实际 K 线，并在 `LIVE` 模式下零配额叠加正在形成的 5m 实盘 K 线与 WS 现货点位（`10s` 轮询 + `/api/stream` 增量补丁）。
- [spx_forecast_ui.html](spx_forecast_ui.html) 升级为 HiDPI 60fps `<canvas>` 渲染与 25 点平滑形变动效，预测路径始终贴合至右端收盘线，遇到缺失帧回退展示旧帧时严格钉死在真实签发锚点 K 线并标出锚点虚线（不随播放头悬空漂移），支持按住图表左右直接拖动回放、底部变向节点跳转、V2/V1 模型切换与 `V1 基准` 同屏对比；按 `+15m / +30m / +60m / 收盘目标` 分别输出首选/任一路 MAE、通道命中率、方向命中率、`flip_rate`、`whipsaw_count` 及与 `Flat`、`Intraday Mean`、`V1 锁死`（同重叠区间）的严格配对对照。

```bash
python3 -B spx_forecast_v2.py   # 0 API 消耗离线生成 V2 历史滚动回放 json + 单文件交互 HTML
python3 -B -m unittest -v tests.test_spx_forecast_v2 tests.test_spx_forecast
```

## 夜航社全市场期权逐笔文件

`flow_file_archive.py` 将 `state/research/flow_files/YYYY-MM-DD.parquet` 的元数据登记在现有 `index.sqlite3` 的 `flow_files` 表。原生 Parquet 保留 Zstd 压缩、重复成交和撤单，按美东交易日一份，不复制到事件分片。首次安装在已有研究归档的项目根目录执行以下命令。独立 Python 环境仅供逐笔归档和查询使用。

```bash
python3 -m venv work/flow-parquet-env
work/flow-parquet-env/bin/python -m pip install --only-binary=:all: pyarrow==27.0.0
work/flow-parquet-env/bin/python -B flow_file_archive.py
work/flow-parquet-env/bin/python -B manage_schedule.py --service flow-files --install
python3 -B manage_schedule.py --service flow-files --status
python3 -B research_archive.py --storage-report
work/flow-parquet-env/bin/python -B -m unittest tests.test_flow_file_archive
```

macOS 本机登录后，`flow-files` 在加载、目录变动和每小时补查时运行。仅做本地登记，不联网领取文件。下载器应先写 `.part`，校验后原子发布 Parquet 和同名 `.json` 回执。回执须含 `state=verified`、`date`、`version`、`sha256`、`bytes`、`rows` 和带时区的 `verified`。下载器也可在每份完成后调用 `flow_file_archive.sync(day=day)`，检查返回的 `errors`。首次或文件变动时复核哈希、行组、字段及美东日期，未变文件跳过。版本冲突、回执不全或校验失败时保留原文件，查看 `logs/flow_files.*.log` 并核实来源。恢复正确的文件和回执后自动重查，单日手工复核可加 `--day YYYY-MM-DD`。容量报告的 `flow_files` 分列索引行数、漏登、缺失和失效文件，目录容量计入研究总量。可用 `python3 -B manage_schedule.py --service flow-files --uninstall` 停止自动登记。

使用上述独立环境，通过 `ResearchIndexReader.iter_flow_trades` 按源顺序分批读取。可选 `ticker`、`contract_symbol` 精确匹配，成交时间区间左闭右开。示例读取 SPX 开盘第一分钟。

```python
from contextlib import closing
from datetime import datetime
from pathlib import Path
from trade_review_data import ResearchIndexReader

with closing(ResearchIndexReader(Path("state/research"))) as reader:
    trades = reader.iter_flow_trades(
        "2026-12-24", ticker="SPX",
        start_utc=datetime.fromisoformat("2026-12-24T14:30:00Z"),
        end_utc=datetime.fromisoformat("2026-12-24T14:31:00Z"),
    )
    print(sum(1 for trade in trades))
```

默认仅供事后研究，每行标记 `research_only_no_early_entry=True` 和文件验收时间 `verified_at_utc`。按历史时点查询必须传带时区的 `cutoff_utc`，早于文件验收即拒绝。成交时间不能证明盘中可见性，文件不进入实时信号或持仓报价路径。

## 离线研究归档、额度预估与 SPX 因果回放（Phase A–C & 复审加固）

在不改动任何现有策略 Alpha 参数、四本独立影子账本、风控上限、脱敏分享站及自动调度路径的前提下，提供以下零副作用离线研究模块与实盘默认旁路归档：

- `research_archive.py` + `tests/test_research_archive.py`（Phase A）+ `compact_research_archive.py` + `tests/test_research_archive_compaction.py` + `tests/test_td016_remediation.py`（两层无损分块归档与合流完整性防护，见 ADR-033 / ADR-038 / ADR-039 / ADR-040）：四引擎（`market_monitor.py`、`gex_buyer_monitor.py`、`flow_monitor.py`、`spx_pulse_desk.py`）常规启动**默认开启**非阻塞旁路归档（可通过 `--no-research-archive` 关闭或 `--research-archive-dir` 指定目录）。高频流按逻辑来源独立写入 **Tier 1 无损分块**（默认 `jsonl.zst`），仅在 `shards`、`shard_tickers`、`archive_sampling_intervals` 与 `shard_replacements` 建块级/合约级/合流区间/替代血缘索引（不逐条写入 `records` 表），并通过按日 `session_versions/*.sqlite3` 维护单调版本链。非保护期权报价按 `1.0s` 心跳合流亚秒同价挂单量抖动，区分 `coalescing_policy` 与实际抑制后的 `archive_completeness`（仅发生抑制才标 `COALESCED`），持仓/锁定/退出观察/刚开仓合约绕过合流，异步关闭合流区间。队列溢出和断流仍会产生缺口；严格读取器对重叠合流、撤销与缺口均 fail-closed（`s_tier_review`、`radar_review`、`lab_events`、`spx_backtest`、`ignition_replay`），`trade_investigation` 独立区分持仓内/背景/展示抽样。`AsyncArchiveTap` 内置 `DISK_GUARD`（退避与 fail-safe）、UTC 规范化、真实 `flush()` 状态、`_active_producers` 停收屏障、Flow `WITHDRAWN` 预留容量与 Tier-2/Tier-1 隔离。`--prune-session-versions` 支持明确 `--dates` 白名单（禁空值退化）、统一 dry-run/apply 与日锁互斥、`--apply` 强制 SHA-256/`record_count`/`shard_replacements`/全键等价性核验（超 `250_000` 键 fail-closed），并采用按日 `.pruning/<day>/manifest.json` 恢复。
- **Pulse 写入队列（TD-016 / ADR-046）**。合约转入保护时只请求一次刷盘，随后恢复常规批写（高频流最多 25,000 条或等候约 5 秒，决策及状态事件可提前结束批次）。Pulse 普通队列上限 163,840 条，其他引擎 32,768 条，另有保护与控制预留。按需占用内存。单批写入耗时达到 5 秒时，标准错误输出 `ARCHIVE_SLOW_WRITE`，包含最慢高频流、写入耗时、队列当前及峰值深度与累计丢弃。盘后同时查当日 `archive_gaps` 和 `archive_gap_chunks`，有缺口的时段不得用于完整逐笔回放。定向回归可运行 `python3 -B -m unittest tests.test_td016_remediation.TestArchiveBurstHandling`。
- `compact_research_archive.py`：提供只读源库隔离试点压缩（`--pilot-day` + `--min-free-gib` 磁盘守卫 + 断点续跑 `compaction_manifest.json` + Tier-2/gap chunk 强校验）、逐事件/缺口（含 `first_observed_utc`）/采样区间双向一致性校验（`--verify-parity`）与日终原子发布压缩（`--compact-day`，单分片亦强校 SHA-256，全数据集暂存后单事务发布并写 `shard_replacements` 血缘，旧分片标 `SUPERSEDED` 不自动删除）。
- `nightwatch_stream.py`：新增 `pin_strategy_contracts` / `unpin_strategy_contracts` 在看板切换或中心点迁移时锁定保护策略必需合约不被退订，持久化 WS 报价（含 `quote_mode` `live`/`snapshot` 与订阅确认/断线缺口）与 `compute_ws_dual_leg_freshness` 15 秒双腿鲜度统计，并在 `volatility_bundle` 支持可选 `low_freq_cache` 因果复用。
- `research_backfill.py` + `tests/test_research_backfill.py`（Phase B）：支持读取既有归档与完成页检查点的零联网 `--dry-run` 增量测算（未传 `--monthly-remaining` 时显式标记 `UNKNOWN_REQUIRES_DISCOVER`）、基于预期窗口集合差的 `plan_gap_repair_tasks` 缺口补洞任务、SQLite `BEGIN IMMEDIATE` 原子预算预留与 `PENDING_RECONCILE` 核账恢复、`/v1/discover` `capabilities_detail` 逐端点预检与 `403 PAUSED_PERMISSION_403` 可恢复重跑（`--retry-paused-permission`）、串行 Flow 历史回补入口 `--execute-flow-history`（强制 `research_only_no_early_entry=True`）、`FlowVersionStore` 先取可见最新版本再筛阈值，以及 Junkman 建议的 `simulate_peripheral_tiered_sampling` 外围观察池 10m/15m 离线降频模拟（`SPX` 与持仓除外）。
- `spx_backtest.py` + `tests/test_spx_backtest.py`（Phase C）：离线两遍式（Pass 1 信号与选腿 → Pass 2 精确时点报价 + 独立 1 分钟盯市与 `spread_exit.py` 强平映射）SPX 0DTE 因果回测引擎；支持按交易日历预期窗口精确识别缺失桶/异常 `WAITING`、`bar_at + 1m` 严格可见性与无现货时仍触发期权退出检查、最新状态优先报价校验（绝不回退旧好价）、逐腿独立 15s 鲜度/OCC/毫秒时间戳与重算选腿校验、按独立 `run_id` 目录隔离的 `--replay-backtest`，以及基于单持仓串行约束且严禁 5m 拆假 1m 的 `--plan-exit-quotes` 增量退出补价清单。

```bash
# 1) 只读盘点本地 9 日状态与缺口（不改写源库、0 API 消耗）
python3 research_archive.py --inventory --dates 2026-12-01,2026-12-04,2026-12-09
python3 research_archive.py --inventory

# 1b) 存储容量体检与已结清 session_versions 安全清理（默认只读 dry-run；--apply 强制 SHA-256 校验，推荐 --dates 白名单）
python3 -B research_archive.py --storage-report
python3 -B research_archive.py --prune-session-versions --dates 2026-12-22,2026-12-23,2026-12-24
python3 -B research_archive.py --prune-session-versions --before 2026-12-25

# 2) 生成零联网 Dry-Run 历史回补与增量补洞预估报告（未传 --monthly-remaining 输出 UNKNOWN_REQUIRES_DISCOVER）
python3 research_backfill.py --dry-run --start 2026-08-31 --end 2026-12-11 \
  --report-md state/research/next_stage_quota_plan_2026-12-13.md \
  --report-json state/research/next_stage_quota_plan_2026-12-13.json

# 3) 对本地只读 9 日库运行 Pass-1 信号复算与一致性比对
python3 spx_backtest.py --pass1-local-9d

# 4) 零联网 Pass-1 完整性检查、入场筛选评估、串行退出补价清单与隔离闭环回放
python3 spx_backtest.py --pass1-archive --start 2026-08-31 --end 2026-12-11 \
  --report-json state/research/spx_integrity_report_2026-12-13.json
python3 spx_backtest.py --screen-entries \
  --pass1-json state/research/spx_integrity_report_2026-12-13.json \
  --report-json state/research/spx_entry_screen_eval_2026-12-13.json
python3 spx_backtest.py --plan-exit-quotes \
  --entry-eval-json state/research/spx_entry_screen_eval_2026-12-13.json \
  --report-json state/research/spx_exit_quote_plan_2026-12-13.json
python3 spx_backtest.py --replay-backtest --start 2026-08-31 --end 2026-08-31 \
  --out-dir state/backtest_runs --latency-profile 0,3 \
  --report-json state/research/spx_replay_sample.json

# 5) 以下命令会联网并可能扣额。按需单独运行，每次只选一种任务
# 只查给定区间内缺失的 Heatmap 桶，完成后再次检查覆盖
python3 research_backfill.py --execute --execute-spx-gap-repair --start 2026-10-01 --end 2026-10-01
# 重建 0 秒路径，只补第一处已开仓的退出缺价，最多两腿
python3 research_backfill.py --execute --execute-spx-exit-step --start 2026-08-31 --end 2026-08-31
# 下列是较大范围的初次下载示例
python3 research_backfill.py --execute --execute-spx-pass1 --start 2026-08-31 --end 2026-12-11 \
  --report-json state/research/spx_pass1_backfill_run_2026-12-12.json
python3 research_backfill.py --execute --execute-flow-history --start 2026-10-02 --end 2026-12-11 \
  --report-json state/research/flow_backfill_run.json

# 6) 运行全量回归测试，包含 tests/test_research_replay_safety.py
/opt/homebrew/opt/python@3.14/bin/python3.14 -B -m unittest discover -v
```

### 如何读回放与补采结果

- 历史时点报价只对同一 OCC 和精确的 `requested_at` 有效。两腿各自的报价年龄须在 0 到 15 秒之间。下载时间保留供核账。实时 REST 和 WS 还要求已经收到数据，WS 只有明确的 `live` 报价可抵扣。延迟在决策时只加一次。
- `--plan-exit-quotes` 的 `exit_queries` 是每天首个过筛候选按假设持有时长生成的预算明细。实际补价由 `--execute-spx-exit-step` 在本地重算首个阻塞点。每次执行后重新回放，提前平仓后不会继续为原持仓取价。没有可补退出时返回 `NO_ACTIONABLE_EXIT`，请结合 `first_gap` 和 `replay_status` 判断是否缺入场数据。
- 结果为 `PARTIAL` 时，查看 `incremental_quote_plan`、`blocked_dates`、`incomplete_days` 和 `refused_5m_to_1m_split_days`。未决持仓会冻结该延迟路径。只有 5m 的日期可进行信号研究，不能拆成 1m 盯市。预览在 `replay_only_missing_1m_dates` 列出缺口，`replay_only_1m_units` 为 0。入场筛选数与部分回放均不能用于策略晋级。
- 每个付费任务先验证 `/v1/discover` 权限与余额。任务已被领取会暂停，超时或落盘失败的预留保留待核账。重启时可根据归档中的精确 PIT 响应恢复检查点。无法确认的请求须先核对服务端用量和分片，避免手动删除检查点重跑。分页达到本轮上限可从游标续跑。Flow 按 ET 交易日查询，异常时间原文进入 `flow_quarantine`，历史结果只用于研究。
- Pulse 已有的行情连接每约 5 秒只读检查四本本地持仓，优先保留持仓合约。已发送订阅与已确认订阅分开计数。IV Rank 只复用当日当前阶段已可见的数据。SPX REST 在取价处逐腿归档。归档初始化失败会告警并停用旁路，写入失败的时间窗在进程存活且存储恢复后写入 `archive_gaps`。

## Flow 开仓过滤实验（Stage 1 · ADR-024）

本地 20:00 ET 的每日 RSI 复盘自动附带四组对照摘要，独立结果写在 `knowledge_hub/rsi_reviews/flow_entry_abcd/YYYY-MM-DD.{md,json,csv}`。可单独生成，不更新提案状态，不发 Discord，不进入分享站。

```bash
python3 -B flow_entry_review.py --date 2026-12-16
python3 -B -m unittest tests.test_flow_entry_review tests.test_daily_rsi_review
```

- `--date` 默认今天 ET，拒绝未来日期。当日只统计运行时已经平仓的交易。可指定 `--state-dir` 和 `--hub-dir`。重复运行替换同日实验文件。CSV 每笔列出 A–D 的 KEEP / SKIP，JSON 的 `sections.*.curve` 包含每天的净额、相对 A 差额和累计净额。
- 只读 Flow MAIN，A 保留 2–45 DTE，B 仅跳过 09:45 ET 前的 2–14 DTE，C 全日仅保留 15–45 DTE，D 跳过所有 09:45 前的交易。取实际开仓时刻，09:45 整允许入场。用原数量与进出价核对双边费用后净额，跳过记零，不模拟替代交易、资金复用或后续风控路径。单笔期望按保留笔数统计，回撤按平仓顺序，压力每张另扣 $10。此实验与 Flow O2 退出实验独立。
- 2026-12-16 ET 以前（含当天）为历史探索，显示混合样本、按版本拆分和报价时间核验子集。旧账本缺版本归旧版。2026-12-17 ET 起按开仓日进入前向观察，版本间独立。前向排除缺版本、报价缺时戳、晚于决策或开平仓报价分别超过 15/120 秒的记录。报告列出原因，未平仓不计损益。
- 按各版本 A 组有效平仓日计数，5 天查质量、20 天中期观察、60 天可复核。所有结果仅供研究，仍需验证资金复用和真实样本外表现，经完整晋级门禁与人工批准后才可修改主策略。实验不发起网络请求，失败时复盘标注不可用。

## RSI S 级研究（ADR-025）

本地 Junkman RSI 看板可按 `COMPLETE` 筛选备注以 `[COMPLETE]` 开头的研究实现。绿色标记与策略晋级阶段分开统计，仍需回测和人工批准。

默认随每日 RSI 本地复盘运行。单独执行 `python3 -B s_tier_review.py --date 2026-12-17` 可复核指定日期。可指定 `--state-dir` 和 `--hub-dir`。结果位于 `knowledge_hub/rsi_reviews/s_tier/YYYY-MM-DD.{md,json}`。不新增网络请求、定时器、订单或 Discord 通知。运行 `python3 -B -m unittest tests.test_s_tier_review tests.test_flow_entry_review tests.test_daily_rsi_review` 验证。

- GEX 比较评分 ≥80、过滤个股 0DTE 真空挤压、两项合并、评分 ≥80 且 1DTE+。Flow 按入场 GEX 结构与 Call/Put 拆分，独立比较跳过无序 Call、无序 Put 和两者。统计包含盈利单，未知结构排除。A–D 标签仅在各自实验内有效。累计结果按 2026-12-18 ET 开仓界线区分历史与前向，GEX 与 Flow 均按版本分组。GEX 原总计仅供对账，缺版本单列 unknown，原始 entries 仍只保存一份。日报与 Lab 的 comparisons 按相同分组保留笔数、跳过、原账净额、相对 A 净差和压力净额。只做成交过滤，不模拟补位。
- TD-004 全账归因可运行 `python3 -B gex_entry_review.py --date 2026-12-24`。按同日同标的同向首笔或再入、10:30 ET 前后、1–3 或更多张、评分 80 分层，输出分版本交叉表和同风险匹配诊断。使用 Lab 标准费用，压力每张另扣 $10。与有报价时间门槛的 S 级日报分开。遇未结、跨日、分批或无法核对合约的路径中止。未重放资金约束，不代表新版收益。
- 退出检查仅覆盖指定平仓日。Pulse 以可见 Bid 重建连续移动锁利线，GEX 观察首次跌到初始止损线。须在原退出前收到触发后新生成的合格双边报价，按下一 Bid 扣原费用。GEX 使用既有轮询数据，下一报价可能已相隔一分钟以上。单列线差和间隔，不推断必然成交或可节省金额。报价修订、断档、超时及不完整路径不评分。同源时刻相同价去重，Pulse 修订路径仅另列首版触发诊断。缺归档仍可做账本统计。
- 实验仅用于本地研究，不能改变 MAIN、锁利线、止损确认次数或自动晋级。真实变更仍需独立验证资金路径与成本后样本外表现。

## Flow 价差、Contour 对照与平仓后报价覆盖（ADR-034 至 ADR-036）

以下命令只读本地账本和归档，输出到终端。报告不生成交易建议或晋级申请。

```bash
python3 -B flow_spread_review.py --date 2026-12-22
python3 -B flow_spread_review.py --date 2026-12-22 --json
python3 -B flow_spread_review.py --date 2026-12-22 --strategy-version flow-gex-ict-1.2
python3 -B flow_entry_quality.py --date 2026-12-23 --strategy-version flow-gex-ict-1.2
python3 -B flow_entry_quality.py --date 2026-12-24 --strategy-version flow-gex-ict-1.3 --json
python3 -B -m unittest tests.test_flow_entry_quality tests.test_flow_evidence
python3 -B flow_contour_review.py --date 2026-12-23 --include-f1-shadow
python3 -B flow_contour_review.py --date 2026-12-23 --strategy-version flow-gex-ict-1.2 --include-f1-shadow
python3 -B flow_contour_review.py --date 2026-12-23 --json
python3 -B strategy_lab.py --date 2026-12-22 --exit-coverage
python3 -B -m unittest tests.test_flow_evidence tests.test_daily_rsi_review tests.test_flow_contour_review tests.test_flow_entry_review tests.test_flow_engine tests.test_flow_ict tests.test_optimization tests.test_research_archive tests.test_research_replay_safety tests.test_strategy_lab
```

- **每日自动复盘**。现有 20:00 ET 的 `--run-rsi-review` 任务将 `flow-contour-v2.2` 写入本机 `knowledge_hub/rsi_reviews/YYYY-MM-DD.md` 第八节及同名 JSON 的 `flow_contour`。默认包含独立 F1 副表、五臂累计结果、当日入选开仓笔数及按平仓日计算的净额和压力净额。组件异常只标记本节 `UNAVAILABLE`。不新增定时任务、行情请求或通知，不写提案，不进入分享站。
- `flow_contour_review.py` 只做 Stage 1 历史诊断，固定 `promotion_ready=False`。沿用 2026-12-17 ET 起的 Flow MAIN 账本和价差报告的可负担基线。两报告共用开平仓校验与资金重放。OCC 合约代码须与标的、到期日、方向和行权价一致，平仓 Bid 须为正。每次平仓后各臂权益低于 $1,000 即判路径无效。仅在 `status=EXPLORATORY` 时解读历史模拟结果。
- **新记录的精确绑定**。启用现有研究归档时，`flow_monitor.py` 通过 `flow_evidence.py` 被动保存实际取得的完整 Heatmap（`flow_heatmap_5m`）和 MAIN、F1 的开平仓凭证（`flow_entry_evidence`、`flow_exit_evidence`）。快照时间优先取 `data.bucket_at`，缺省回退 `data.generated_at`（与 `flow_strategy.py` 一致，两者均缺时显式记录 `FLOW_EVIDENCE_SNAPSHOT_ERROR` 而不推断），读取分片时显式透传 `storage_format`。记录来源、桶起点、内容指纹、Flow 首次取得该份快照的时间、GEX 判断时间、合约、报价时间、各批次接收时间和账本决策时间。`flow_spread_review.py`、`flow_contour_review.py` 与 `flow_o2_review.py` 支持 `--strategy-version` 按版本隔离核验，已知旧版本无重叠时计入 `other_versions`（重叠或未知版本仍 fail-closed 阻断）。
- 复盘核对只读索引、完整分片、内容指纹、唯一版本、七字段、账本和时间顺序。标准工作区还读取 `logs/flow_decisions.jsonl` 判断是否应有凭证。扫描审计、决策日志或出场凭证显示应有绑定时，缺失、冲突、损坏、未来报价或报价晚于接收时间均阻断该笔，禁止改选缓存。MAIN 阻断时不输出五臂比较，F1 逐笔剔除。JSON 的 `snapshot_audit.exact`、`inferred` 及 `today_quality` 分列精确绑定、历史推断和当日核验。
- **历史推断**。旧记录只读 `state/shared_heatmap_cache.sqlite3`，校验已闭合桶、缓存时间、来源和原 GEX 七字段。缓存时间可能是扫描开始时间。`gex_buyer` 候选必须在 `state/research/index.sqlite3` 中有不晚于开仓的同桶同内容接收凭证。无索引、缺凭证或晚到均排除该候选。若没有合格匹配，MAIN 停止比较，F1 剔除该笔。未知来源、同桶在开仓时已有多种归档内容、匹配桶分类冲突均阻断该笔。
- `scan_coverage` 统计正常交易时段真实 `FLOW_SCAN` 覆盖的五分钟桶及决策、凭证归档缺口。`FLOW_SCAN_SKIPPED` 仅解释因轮询节奏、配额、容量和截止时间跳过的周期，不抵扣缺桶。缺桶不补调 API，不把无交易行当作已验证的零交易日。Stage 2 未启动，历史结果不回填。
- 独立来源如 `flow_monitor` 缺开仓前同内容归档时仍可作未确认观察，不能证明实际决策输入。JSON 的 `archive_index_present` 标识索引是否存在。`snapshot_audit.candidate_evidence_by_source` 按来源统计已核验的候选次数，包含被阻断交易。`unconfirmed_by_source` 按选中快照统计未确认笔数。`accepted_quality` 仅统计入选池。
- 本地规则参考 `nightwatch-contour v0.1.0`（Apache-2.0），对 Top 节点缺失作保守处理。A0 保留基线，B 要求中点相对价差 ≤3.5%，C1 仅排除明确 −1，C2 排除主形态 `speed_bump` 和厚路径 Call，BC2 同时要求 B 与 C2。目标或镜像区间缺节点时厚薄未知，不能据此过滤 Call。报告另列无评分、实值程度、DTE、价差及匹配对照。零可替换日无法识别筛选能力。
- `--include-f1-shadow` 单列通过同等基础校验的 F1 描述性样本、阻断原因、慢报价及跨日数，不参与 MAIN 重放。2026-12-17 至 23 日五日复跑中，v2 修正 3 笔实值 Call 误排后，C2 标准净额由 +$287.20 改为 −$153.20，压力净额由 +$27.20 改为 −$493.20。v2.1 相对 v2 五臂金额和逐日结果不变。19 笔入选中 9 笔为未确认的 Flow 快照，所有匹配检验均证据不足。Stage 2 未启动。

- 每日 RSI 报告新增 `flow_spread`。从 2026-12-17 ET 起重放 Flow MAIN 当前版本已记录的入场。按开平仓时间结转标准费用后净值，研究本金 $5,000，保留 $1,000。A 为可负担基线，B 要求入场价差除以中点 ≤3.5%，C 排除无序，D 同时满足两项。各组共用基线名额至原平仓时刻。主看 B 对 A，结构增量看 D 对 B。另列少亏、错过盈利、每张再扣 $10 的压力结果及日终已实现回撤。跨日或报价超过 5 秒的笔数单列。缺失、未结清、版本不一致或资金路径异常时不下结论。该窗口已经看过，只供探索。
- **入场质量观察（ADR-043）**。MAIN 开仓后的本地决策日志用 `narrow_spread_shadow` 标记是否满足 3.5% 价差要求。报价无效时标为 `null`。原入场上限仍为 10%，不影响模拟仓、退出或通知。每日 RSI 第九节及 JSON `flow_entry_quality` 复用 A/B，对当前版本还要求原始开平仓和快照凭证。用已收盘的美东交易日运行 CLI，历史版本要明确指定。
- **分开看市场数据与市场方向**。K 在 B 内仅保留有完整 SPY 证据的 Put，并保留 B 的全部 Call。M 在 K 内排除入场前 SPY 上涨的 Put。仅使用当时已收到的连续四个同日 SPY 五分钟快照，比较首尾现价，最早 09:50 ET 才有可能满足。报告分列开盘过早及其他缺证。K 相对 B 的差额来自覆盖限制，M 相对 K 才衡量方向过滤。市场记录不完整或缺少双向样本时不下结论。无新增 API 调用，不使用事后补录的分钟线。
- `--exit-coverage` 按平仓日汇总 GEX 买方与 Pulse T3 在 +1/+5/+15/+30 分钟后 15 秒内的 WS Bid 证据。只核对时点覆盖，不推算成交。分开记录收盘截断、报价缺失、缺口、断线、撤回或未确认等状态。
- `spx_pulse_desk.py --observe-exits` 是可选的在线采集开关，默认关闭。仅在已有行情流与归档时读取当日两本模拟账本，按实际平仓时间保留至 +30 分 15 秒或收盘。先满足原有订阅，在前 50 个名额内最多再用 10 个。仅额外订阅的报价写入 `ws_option_quote`，不进入策略与尾部观察回调，不加 REST 请求。断线、槽位不足及队列饱和仍可能缺数据。
- 归档 FIFO 在普通容量之外为持仓及关键行情另留 1/8，为审计决策与连接健康再留 1/16，每层至少 16 条。保留原始流、派生流与丢包记录。启用部署顺序仍按 ADR-033。

## Junkman V4 研究与组合报价校验

默认沿用现有订阅与归档配置。SPX、Flow 的报价与修订校验随进程生效。以下研究命令均离线运行，O2 与环境标签只向标准输出写 JSON。每日复盘会写入指定目录。

```bash
python3 flow_o2_review.py --state-dir state --as-of 2026-12-11T16:15:00-05:00 --legacy
python3 flow_o2_review.py --state-dir state --as-of 2026-12-14T16:15:00-05:00
python3 flow_o2_review.py --state-dir state --as-of 2026-12-24T16:15:00-05:00 --strategy-version flow-gex-ict-1.2
python3 flow_context.py --root-dir state/research --ticker NVDA --as-of 2026-12-11T14:00:00-05:00
python3 daily_rsi_review.py --date 2026-12-11 --hub-dir state/research/health_preview --no-merge
python3 -B -m unittest tests.test_local_paper tests.test_flow_engine tests.test_flow_ict tests.test_flow_research tests.test_research_replay_safety
```

**SPX 报价。** 开仓两腿时间差最多 2 秒，平仓最多 5 秒。平仓先检查短腿 Ask 减长腿 Bid，再计滑点。负值或高于宽度超过 0.05 点时重取一次，仍无法核实则保留敞口并要求紧急复核。长腿零 Bid 保留短腿成本。回放中两腿都在但组合异常时无可自动补采的缺腿。

**Flow 数据。** REST 轮询保留已返回页面中的旧时间修订，原过滤条件和分页上限不变。Pulse 在同一订阅会话内修正已识别的 WS 贡献，已输出的历史决策不改写。离线按接收时间、事件时间及可选的 `available_at` 判断可见性，同一聚合按上游 `revision_seq` 取有效版本。无序号撤销保守停用该 ID。源端过滤掉的撤销无法推断。

**O2 对照。** `flow_o2_review.py` 读取 Flow MAIN 日内已平记录和 `state/research` 中逐次 `flow_exit_observation`。沿用默认归档即可积累，关闭归档或未重启旧进程时不会产生新记录。默认 v2 按持仓创建版本筛选，旧版 v1（含未迁移账本）用 `--legacy`。其他版本仅计 `other_version_skipped`，目标版本损坏的平仓时间计 `INVALID_CLOSED_AT`。日报只汇总当前版本，`--summary` 显示全部版本，风控始终跨版本。每笔输出开仓序号、前五笔或新增笔数分组、窗口状态计数。若有衰竭信号，独立重算首次假设退出及其相对原基线的 `ict_delta_usd`，无信号时为空。A 重演对应版本的退出，B 仅在有效 Bid 峰值达到 +15% 后增加 +4% 保护，按实际观察到的 Bid 计算。两组都扣往返费，压力情景每张另扣 10 美元。两组固定同一批入场，不模拟早退释放资金后的再入场。漏帧、间隔超过 90 秒、单边或倒挂报价、参数不符、A 无法复现原平仓等均排除并报告 `PARTIAL`。无配对时差额为 `null`。旧账本峰值不足以还原路径。

**市场环境。** `flow_context.py` 读取当日 `flow_trades_poll` 和 `flow_ws_revision`。按 OCC 汇总可见 Ask 子集，至少 3 笔、350 张并维持 5 秒才标为 `OBSERVED_5S`。该标签只反映已收记录，无法验证两次轮询之间的变化。未检查完整 M3 资格。现有源不能证明双边覆盖，默认 NADP 为 `UNKNOWN`。

可选 `--snapshot 文件.json` 提供外部同一时点的观察值。必填 `ticker`、带时区的 `as_of` 和 `received_at`，可见且不超过 5 分钟才使用。各项可独立缺省。

- `stocks` 按代码映射到 `chg_pct`、`vwap_dev_pct`（均为百分点）、`money_flow_ratio` 与 `dollar_vol`。要求目标所属的 `flow_context.SECTORS` 全部成分齐全。
- `ict` 接受 `BULL / BEAR / NEUTRAL`，`macro` 接受 `RISK_ON_TREND / RISK_OFF_SELL / MACRO_DIVERGENCE_CAUTION / INDEX_PIN_STOCK_ROTATION`。两项沿用外部判断。
- 只有外部数据确证 15 分钟双边完整并声明 `two_sided_complete_15m=true` 时才传入 `flow` 数组。元素含 `received_at_utc` 及 `payload`，后者包含聚合 ID、发生时刻、OCC、成交方向、张数、美元权利金及可用的修订字段。按 Call 主买减主卖，再减 Put 主买减主卖，计算 NADP。不要为筛选后的大单流声明全量覆盖。

**健康观察。** 每日复盘新增 `engines.<引擎>.shadow_health`，按独立账本及结构、方向分组。Markdown 分列显示近期窗口与持续告警。Flow 排除 F1。观察项不控制交易、不合并为调参提案。具体门槛见 [ADR-015](TRADING_SYSTEM_DESIGN.md)。

## 实盘启动门槛

1. 在实际运行器验收 SPX 0DTE Heatmap 的有效到期、时间戳与 SPX 5 分钟 K 线数据源。
2. 验证 Nightwatch Key 的 `derived:read` 报价权限；历史先回放，随后至少一个观察期只发信号。数据 API 未公开 Nightwatch 模拟下单接口。
3. 验证 Robinhood 可交易账户、组合单预览、开平仓订单回报、未成交订单查询和紧急平仓。订单应提交完整价差，不单腿平仓。
4. 验证持久运行器、断线报警、Discord 消息去重、仓位与日亏损持久化。没有这些条件，不能无人值守自动开仓。

本仓库不包含 Key、Webhook 或账户数据。克隆仓库的人必须自行配置凭证及交易权限；克隆代码本身不会授权下单。

## 参考

- [Nightwatch Heatmap API](https://docs.yehangshe.com/api/dealer-heatmap-snapshot)
- [Nightwatch options 报价与权限](https://docs.yehangshe.com/api/domains/options)
- [Nightwatch 配额与限速](https://docs.yehangshe.com/api/quota-and-rate-limits)
- [Robinhood 价差平仓说明](https://robinhood.com/us/en/support/articles/advanced-options-strategies/)

### Pulse 早盘缺口与本地缓存

盘中启动若缺少 SPX 早盘分钟线，打开 [5 分钟视图](http://127.0.0.1:8765/?tf=5m) 或切换 5m / 15m。浏览器按交易日读取一次本机 Forecast V2 forward 的已完成真实 OHLC，按结束时间对齐至柱首。仅补实时分钟序列开始前的价格，跨越接入点的残缺五分钟柱以完整缓存为准。15m 需要连续三根。不会拆分伪造 1m、回填资金流、重算历史信号、写入账本或额外请求行情。刷新可重读缓存。历史调试实例请使用独立端口，避免占用定时任务的 8765。

### Strategy Research Lab V1（ADR-028）

```sh
python3 -B strategy_lab.py --date 2026-12-17
python3 -B junkman_web.py --port 8788
python3 -B strategy_eval_gate.py --all
python3 -B -m unittest tests.test_strategy_lab tests.test_strategy_eval_gate
```

每日 RSI 复盘在原有对照实验后生成累计报告。研究优先级按 15 分钟窗口缺失分钟线的笔数降序列出，再提示登记与前向验证任务。此排序不代表策略收益或晋级许可。单跑 CLI 只读本机 state 数据，默认输出至 knowledge_hub/rsi_reviews/strategy_lab/ 下的日期 JSON、Markdown 与精简 web.json。[Junkman 本机「策略研究」](http://127.0.0.1:8788/#lab) 通过 GET /api/strategy-lab 读取最近日期的摘要，分享站不提供此数据。升级后若接口返回 404，请重启本地 junkman_web.py 服务。原有日终交易复盘的 Discord 摘要仅增加当日平仓中入场后 15 分钟方向覆盖，沿用原有发送开关。无需手动发送。

- 四本账独立。开仓代理仅含已平仓且证据完整的记录，未通过检查的候选须有方向和可核验时间才能进入事件统计。漏斗通过数不等于成交。2026-12-21 ET 开仓起单列前向观察，旧版或缺版本不自动晋级。收盘后补录的数据只作事后标签。
- 5/15/30/60 分钟标的收益、最大有利/不利波动与峰值时间详见逐事件 JSON。`lab_events.path` 按未舍入的有利价差确定 `peak_min`，从窗口第 1 分钟起算，真实并列取首次。基点值仍保留四位小数。15 分钟为主，按日等权，同日同半小时不重叠对照抽样 500 次，30/60 分钟仅描述。退出后标的 15 分钟走势、报告日 Pulse/GEX 退出后 5 分钟附近 Bid 仅作观察。缺完整合约链和资金路径时不提供随机期权收益。SPX 三种强平时刻只估索引缺口，不回补、不计算假设成交。
- 计算分位数时，事件和对照的收益都按基点保留四位小数，平局计半票。所有对照收益都与事件相同时，分位数为 50%。对照均值和超额收益仍使用未取整的对照样本计算。
- 成本情景与组合风险定义见 ADR-028。组合只覆盖可核验已平仓区间，不能代替实时敞口或净 Delta。历史 A/B、S 级、O2、ICT 统计不改变交易规则。
- TD-019 用 `python3 -B trial_audit.py --date 2026-12-24` 核对当前试验登记、冻结参数集和截至指定交易日收盘的分版本单笔证据。价差、结构、评分和 0DTE 的字段可用数独立统计，不代表原始决策已绑定。仅输出汇总 JSON。两个核账命令均支持 `--state-dir`，只读本地资料。运行 `python3 -B -m unittest tests.test_research_audit tests.test_s_tier_review tests.test_strategy_lab` 验证。
- strategy_trials.json 按引擎登记已查看结果的变体。--trials 只能提高默认值和登记数的较大者。历史未补齐、缺版本或参数指纹均阻断晋级。单账本用 --oos 提供 folds，主账本及样本外各需至少 60 个交易日，至少三段各 10 日，逐笔与冻结版本、参数和原账本核对。不得给旧记录事后补造出处。

### Pulse 观察台 · SPX 路径预测推送

正式 Pulse 开启 `--discord`、实时流和研究归档时，独立线程只读当日 V2 新帧。只向 `DISCORD_PULSE_WEBHOOK_URL` 发送，不回退其他频道，不受共振等级过滤。正常交易日 10:05–15:55 ET 最多 71 次，半日市截至 12:55。每个五分钟时点最多一条，上午与下午均读取已归档的有效首版。下一时间窗开始后旧帧过期，不补发历史，不发缺数据帧。无新增行情请求。

卡片展示该帧基准价、三条路径各自的收盘目标、相对基准变化和归一化模型权重。权重未经概率校准。macOS 使用 Swift / AppKit 将同一帧的预测节点绘成 PNG，不截取整个桌面；无渲染能力时保留文字。发送去重复用 state/discord_events.sqlite3，回执不确定时不自动重发。

已运行的旧版 Pulse 如需盘中无重启接入，可从仓库根目录临时运行 `python3 -B forecast_discord.py --send` 至当日收盘。下次正式 Pulse 启动由内置线程接管。离线测试用 `python3 -B -m unittest tests.test_forecast_discord tests.test_spx_forecast_v2`。

### SPX 三级点火观察与离线诊断

Discord 用 **【V1 共振】** 标记多指标共振，展示 T 级、星数、共振条件、VWAP 和 GEX。旧点火条件用 ◇。**【V2 点火】** 用 👀 预热、⚡ 确认、🔥 强势区分阶段，列出首次时间、实际升级路径和触发依据。直接跳级不补造中间阶段。两者均为多头绿、空头红，T3 与强势分别表示不同条件。

SPX 三级点火图表和本地记录默认开启。工具栏「三级点火演示」可逐级播放模拟信号，仅在浏览器展示，价格不足 25 根连续分钟线时使用标注的模拟价格。实时启动带 `--discord` 时默认推送预热、确认、强势三级点火，现有 Pulse 定时任务已带此开关。只使用 `DISCORD_PULSE_WEBHOOK_URL`，不受共振筛选 `--discord-min-tier` 限制。用 `--no-ignition-discord` 单独关闭点火推送，或用 `--ignition-discord` 单独开启。无流和演示模式不发送点火提醒。用 `--no-ignition` 同时关闭观察及其推送，保留事件库与去重库。T3 影子策略和交易逻辑不变。

| 图表与 Discord | 触发条件 |
|---|---|
| 👀 预热点火 | 正常顺势观察且短期净流与价格同向，或刚收盘的分钟订单净流和实体达到原图表条件。防追高、破位不足和反转分开处理。 |
| ⚡ 确认点火 | 现有 `TREND_IGNITION` 成立。冲突时保留谨慎标记。 |
| 🔥 强势点火 | 正式点火、当前微结构可用、已有 10 分钟回看中有已验证同向证据且无冲突。等级表示证据组合，胜率提升尚待验证。 |

`pulse_ignition.py` 记录同一波行情各级首次可见时间。直接跳级只发当前最高级，同级反复出现不重发。反向新信号、确认反转或连续 60 秒有效帧无点火条件可结束上一波。超过 15 秒的断流不累计静默时间。SPX 现货、已完成分钟线、实时订单和 GEX 缺失或过期时暂停新提醒。仅观察台当前交易日实时信号进入发送队列，历史、演示和无流模式不推送。发送结果不明确时不自动重发。

启用后，图表直接以带方向的 V2 胶囊（`👀 多头预热` / `⚡ 空头确认` / `🔥 多头强势`，不带时间戳）和细虚线箭头指向对应 K 线，并与 V1 共振标签及扫流动性标记统一避让防重叠。缩放过密时优先保留高等级及最新信号，其余回落为方向箭头。右侧列表仍保留各级精确时间、方向、原因和定位入口，原图表共振标签改用「◇」区分。只回看实际保存过的 `IGNITION` 事件，不倒填旧信号。既有 Pulse 共振通知如同时打开，仍会独立发送。

离线检查示例（全程读取本地数据，输出 JSON 到标准输出）：

```sh
python3 -B ignition_study.py --start 2026-12-03 --split 2026-12-14 --end 2026-12-18 --floor 5 --factor 2
python3 -B -m unittest tests.test_pulse_ignition tests.test_desk_overlays tests.test_spx_flow_pulse tests.test_spx_microstructure tests.test_spx_pulse_desk tests.test_pulse_t3_paper tests.test_strategy_lab tests.test_strategy_eval_gate
node tests/test_ignition_ui.cjs
```

重复附加 `--replay-day YYYY-MM-DD` 可由 `ignition_replay.py` 逐日读取本地 SPX 原始归档，比较缓冲区与固定 5 分钟价格位移、全量与采样评分参数的四种组合。大型归档耗时较长。`--root` 默认为 `state`。缺失的原始帧不以收盘后补录 K 线替代。旧图表只知道分钟标签，旧 Pulse 按原观察台标的归属规则推断，历史微结构匹配只作关联分析。只有新记录能计算预热至确认的实际间隔。

以信号后下一完整分钟开盘为起点。15 分钟最大顺向波动达到 `T = max(floor, factor × 1m ATR14)` 后，期末保留至少 0.5T 算有效，否则为衰竭。未达 T 且期末反向至少 T 算反向，剩余为无延续。后两类计入假点火。5 和 30 分钟为辅助窗口。缺少 ATR、分钟数据或剩余交易时间时单列。示例参数仅作诊断，结果不作为期权净收益或策略晋级依据。

## 自动优化中心（ADR-032）

在本机 [Junkman → 策略研究](http://127.0.0.1:8788/#lab) 查看研究队列、前向验证、待审、归档和上线记录。网页及 `GET /api/optimization`、`GET /api/optimization/OPT-0001` 只读。页面展示上次批次的状态，需刷新查看新结果。分享站不包含任务数据。仅在 Codex 对话里明确批准具体 OPT 编号后才允许人工提取候选。收益实验没有下单、改正式参数、自动合并或重启服务的权限。

### 离线检查和运行控制

上线实例使用 `work/optimization-release/` 独立 Git 工作树，固定到经审查的提交。主目录的开发改动不会自动发布。该实例通过本地链接复用主目录的 `state/`、`knowledge_hub/`、`logs/` 和受保护的 `.env`，不要在已连接数据的实例内跑全量测试。维护时先用 `cd work/optimization-release` 进入该工作树，再运行下列命令。审批和检查也须在运行版本执行，避免把开发版的证据混入队列。升级时先暂停，核准并测试新提交后再切换研究实例和检查调度。保持研究工作树干净。

离线检查只写本机研究状态。默认取最近完成收盘且已过去 20 分钟的交易日，指定过去日期不会倒退当前看板。已有每日蒸馏和复盘任务保持独立。

```sh
python3 -B optimization_loop.py --date 2026-12-18
python3 -B optimization_loop.py --control status
python3 -B manage_schedule.py --service optimization --preview
python3 -B manage_schedule.py --service optimization --status
python3 -B -m unittest tests.test_optimization tests.test_strategy_lab tests.test_bar_history
```

只有在**研究服务上线另获批准后**才执行 `python3 -B manage_schedule.py --service optimization --install`。安装会注册本机 LaunchAgent，自动传入 `--scheduled --free-data --develop --send`，允许免费历史补数、受限 Codex 调用和专用频道通知。安装前先确认已冻结 Git 基准、现有 Alpaca 免费权限、Codex 登录、隔离能力和 `DISCORD_REPORT_WEBHOOK_URL`。不传这些开关的手工检查不消耗外部额度。

- `python3 -B optimization_loop.py --control pause` 写入暂停标志。每页补数、开发进程启动和每条 Discord 推送前再次检查暂停标志。暂停期间待发通知留队，已发出的请求不能撤回，已预占的开发名额保留。暂停时仍可手工做离线检查。修复并确认后用 `--control resume` 恢复。永久停用通过 `python3 -B manage_schedule.py --service optimization --uninstall`，保留本地记录。
- 本机状态在 `state/optimization/`。保留 `loop.sqlite3` 的预算、试验登记、封存日、通知和审批，以及 `state/discord_events.sqlite3` 的回执。不要通过清库重试。检查 `logs/optimization.stderr.log` 和只读快照 `view.json`。异常中断后已预占的开发名额继续保留。
- 美东交易日 13:25（半日市）、16:25、20:30、21:30 有调度槽。正常日午后第一个槽只可补检上次漏掉的本地报告。收盘至少 20 分钟后检查缺口。晚间核验当天 RSI 报告，缺失时调用本地 S 级、Flow ABCD 和研究报告生成器，不调用蒸馏模型。周六 10:00 做周评。机器休眠错过的前向证据不能追认。按机器本地时区生成启动时间，跨时区后需要重新预览配置。
- 工作日合计最多 2 次、周末 1 次，每天至多一次自主开发，按 ET 周一重置。只有合格的新证据才启动。模型只接收受限源文件和结构化摘要。代码版本变化、脏工作区、缺少 macOS 沙箱或登录失败时不派发。模型输出、测试和补丁均需独立校验。隔离回归不运行浏览器，正式升级前需另跑完整测试。
- Discord 只使用 report 专用频道，发送每周汇总、数据或安全故障和待审通知。无频道时留队。限流等待后再检查，回执不明要人工核对，禁止盲重发。

### 证据与决策

1. `optimization_data.py` 检查开仓后 5、15、30、60 分钟的原生行情。仅当日盘后定时任务带 `--free-data` 时，才用现有 Alpaca 历史 SIP 权限补个股及 ETF。SPX 只查本地原生归档，不调用夜航社或用 SPY 替代。历史视图保留冲突，补录只作事后标签。
   - 按标的和交易日排队。未尝试的缺口优先，先补较早交易日，再按上次尝试时间从早到晚轮转。同一组合当天只尝试一次。分页计入单并发、滚动 60 秒最多 5 请求、美东日最多 50 请求、每组合最多 5 页的限制。
   - 触及本地分钟限额会等待空位并续取当前页，等待时每秒检查 `PAUSE`。从本轮补数开始最多给节流等待留 10 分钟，50 个单页请求通常需要约 9 分钟。暂停命令可在补数持锁时写入标志，运行中的任务负责刷新看板。
   - 达到日限额或遇到服务端冷却就停止本轮远程补数。429 的 `Retry-After` 跨进程保留，后续调度重新检查额度和冷却；跨美东日停止旧轮。周末周评不会联网补数。核对 `state/optimization/view.json` 中的 `report.gaps` 时，`status.checked` 统计已检查的标的交易日组合，`recovered` 只统计从缺失变为完整的 15 分钟窗口。详见 ADR-042。
2. `optimization_loop.py` 优先研究数据问题。普通缺档不证明程序有错。工程候选由 `optimization_worker.py` 在一次性副本先复现，再验证修复与回归。只接受指定研究文件的局部改动。涉及交易行为的修改必须另走策略实验。没有足够证据时可暂缓。
3. 策略候选先追加本地登记，合并 `strategy_trials.json` 计算试验数。首版仅允许按入场分钟、方向、数量过滤既有入场。两臂分别记账，跳过的交易仍占用原风险额度，不补新仓。未知版本只做历史探索。缺少同时点报价、资金路径、可复核费用、交易日证明或有跨日及部分平仓时不得据此晋级。详见 `optimization_eval.py` 和 ADR-032、034。Pulse T3 暂停新策略任务及排队中的策略开发，保留数据修复与已冻结实验的证据核验。
4. 冻结后固定 90 个交易日，三段各 30 日。候选和可核实样本外各至少 60 个有效交易日，每段至少 10 日。原账对账后统一双边手续费，单引擎按 $5,000 上限、$1,000 储备跨日结转。完整 G0–G9、配对增量、压力、回撤、尾部及同日匹配随机对照均通过后才待审。历史试验登记不完整时继续阻断。不得把方向统计、工程验收或一次历史回放当成盈利证明。
5. 对话示例为「复核 OPT-0001，批准该版本用于本地影子研究」。由操作员比对详情页与代码后，使用 `optimization_loop.py --control approve --task OPT-0001 --token <审批指纹>` 登记决定，拒绝用 `reject`。指纹只绑定证据，不代表授权。批准生成本机 `state/optimization/OPT-0001/review.json`。上线前另行审批变更范围，验证干净副本、完整测试、敏感信息、持仓和回滚预演。合并、推送、切换、重启均不随批准自动执行。
6. `deployed` 与 `rollback` 仅在人工实际完成相应操作后登记，使用同一编号和指纹。要求盘后、无未结持仓、干净源版本（仅 `flow_book` 中带合法 `closed_at` 与非空 `exit_reason` 的 `F1_SHADOW EXPIRED_NO_QUOTE` 终态放行，其余非 `CLOSED` 一律阻断）。工程发布必须与获批源文件指纹相同，策略发布提交说明须含 `OPT-编号 审批指纹`，另需独立核对实际实现。对因基线升级已过期的 `APPROVED` 审批单，使用 `optimization_loop.py --control retire --task OPT-XXXX --token <审批指纹>` 保留原审批记录并置为 `RETIRED`（不伪造部署）。发现数据污染、重复执行或权限异常先暂停研究并保持旧仓退出监控，经授权恢复基线、复测后登记回滚。

## ICT-AIO v23.11 因果结构内核、离线评估与 Pulse Desktop v2 战术面板

- **共享因果内核 (`desk_overlays.py`)**：
  - `compute_vwap_bands(..., session_date_et=..., rth_only=True)`：在当日 `09:30 ET` 重置累计（SPX 仍严格使用 `FLOW_VWAP`/`TWAP`，绝不借用 SPY 成交量）。
  - `compute_rth_regime_state(...)`：严格因果输出 `OR15`、`09:45` 双锚态（`anc945`）、`10:30 ORH 护盾`、预期日波幅 `im_use`、融合 GEX Call/Put Wall 的墙距悬崖（`cliff_zone_up`/`dn`: `BLOCK` / `SCALP_15M` / `SWING_60M`）、反相节拍浅回踩二破（`sh2_events`）与时段门禁徽标。
  - `compute_qt_and_climax_state(...)`：扩展第 4 层 Nano Q（`5.625m` `N1–N4`）、`R13` 节拍评级（`TRAP_WASH` / `GOLD_S` / `LATE_N4_CAUTION` / `NEUTRAL_A`）与变盘倒计时。
  - `compute_dual_index_opening_sweep(...)`：新增非对称 `sibling_solo_high_trap`（QQQ 独扫高点慎空）与 `orh_shield_suppressed` 联动字段。
  - `compute_ict_overlays(...)`：FVG 新增实时实体回补率 `fill_pct`，并增加已完成 `5m` AMT 紧凑价值箱体（`amt_boxes`：`[VAL..VAH]` / `POC` / `Judas` / 突破与假破回收）及已完成 `M5`/`M15` 渐进 `CISD` 线段（`cisds`）。
- **Pulse Desktop v2 可视化 (`pulse-desktop/`)**：主图原生 Canvas2D `IctOverlayPrimitive` 渲染分层 `09:30 1st FVG` / `iFVG` / CE 中轴 / 填充度 `%`、AMT 箱体、多周期 `CISD`；`CoreChartPane` 叠加 `09:30 O` / `OR15 H (护盾)` / `OR15 L` 与跨指扫池 / 二破标记；新增左下角可折叠 **6 行只读战术面板 `TacticalHudOverlay`**（桌面默认展开、手机默认折叠，`箱体` 与 `HUD` 均可独立开关）。
- **零联网离线评估 (`ict_v23_eval.py`)**：只读读取 4 本影子账本（`?mode=ro`），仅切片 `bar_time + 60 <= opened_at_utc` 的已完成 1m K 线与已完成 GEX 快照，按 `engine × strategy_version` 隔离评估 5 个单因子（标准费 `$0.65/腿·边` + `$10/张` 双边压力滑点）。**不会修改任何策略决策或生产账本**：
  ```sh
  python3 -B ict_v23_eval.py --output review/ict-v23-offline-eval-2026-12-28.md
  python3 -B -m unittest tests/test_desk_overlays.py tests/test_ict_v23_eval.py tests/test_pulse_view_hub.py
  ```
