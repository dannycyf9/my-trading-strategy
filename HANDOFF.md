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
