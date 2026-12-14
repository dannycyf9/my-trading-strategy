---
name: ask-codex
description: 仅当用户明确要求 Antigravity 调用 Codex 对 my-trading-strategy 的指定本地提交独立审查或复审时使用。普通修改、后台检查、Codex 本身和审查子任务禁止转调。
---

你是 Antigravity 的主责开发者。按用户授权送审一个固定版本。没有明确送审请求时只解释流程。若当前运行在 Codex 中，禁止再调用 Codex CLI。用户直接要求 Codex 审查时，由当前会话按项目要求独立只读审查。

1. 先读 AGENTS.md、TRADING_SYSTEM_DESIGN.md、README.md 与 review/TASK/HANDOFF.md、task.json。没有交接单时先按 handoff 约定建单。核对唯一作者、原始 BASE、验收标准、明确授权轮数。Codex 已参与实现的范围不得由其独立签字。暂停该任务写入，确认 HEAD 对应本轮所有改动，不为送审擅自提交。
2. 审查前核查会送出的完整源码、差异与交接单上半部分。脚本只筛查部分常见密钥格式。排除凭证、账户、聊天原文、数据库和日志，无法确认范围就停止。不要执行不可信代码。作者先在隔离副本运行已授权的离线测试，记录命令、结果及缺口。把结果与模型意见分开。
3. 在项目根运行以下预览命令。将 TASK 替换为本轮任务名，HEAD_SHA 替换为 git rev-parse HEAD 得到的完整 SHA。复审两条命令都加 --previous PRIOR_SHA，并在交接单上半部保留上轮问题编号和反例。初始 BASE 不能随修复轮次改变。

```sh
python3 -B agent_review.py TASK --head HEAD_SHA
```

4. 预览范围正确、用户已明确要求本次送审、有剩余轮次时，执行一次下列命令。该步骤会使用 Codex 模型额度。

```sh
python3 -B agent_review.py TASK --head HEAD_SHA --send
```

5. 只接受脚本本轮新生成的 review/TASK/rNN-短SHA/report.md。核对 scope.json、status、当前 HEAD 和测试证据。若有失败、超时、版本漂移或额度不足，记录阻断并停止，不自动重试、不降低权限限制或伪造验收。原始报告不改动。将回复写入同目录 response.md，按编号列出确认、异议、最小反例与修复提交。争议用相同输入复现。
6. 只有用户已明确要求修复才能继续实现，只有授权的复审轮次才可再次调用。报告通过不等于允许改策略、发布、付费补采或交易。最后汇报代码验收、数据覆盖、策略晋级三个独立结论及待决定事项。
