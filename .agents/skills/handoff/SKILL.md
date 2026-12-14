---
name: handoff
description: 当用户在 Antigravity 和 Codex 之间交接本项目、暂停工作、换手编程或保存任务进度时使用。只维护本地交接资料，不自动发起审查。
---

先看 git status、当前分支和完整 HEAD。读取 review 下与任务匹配的 task.json、HANDOFF.md 和最近按轮次编号的 scope.json、status、report.md、response.md。任务名用小写字母、数字、短横线或下划线。多个可能任务无法区分时询问是哪一个，不合并不同任务。

新任务从项目根执行下列命令，替换任务名、起始完整 SHA 和实际实现者。实现者取 antigravity 或 codex。开发未开始时可取当前 HEAD；改动已经存在时须找到真实起点，不猜 HEAD 的父提交。

```sh
python3 -B agent_review.py TASK --init BASE --owner antigravity
```

已有任务直接更新 review/TASK/HANDOFF.md，保留原 BASE 和轮次。上半部只写目标、不可改项、验收、最小反例、测试命令与结果、复审旧编号及状态。替换全部待填项。保留唯一的 HTML 隐私分隔注释。下半部写更新时间、分支与完整 HEAD、当前唯一写入者、参与实现的双方、未提交文件、剩余风险、下一步和用户明确授权的轮次。不存凭证、原始账本、群聊或敏感日志。

接手前核对状态和交接单，先确认原写入端已停止。若状态不一致，先盘点差异，不能覆盖本地修改。只有用户要求换手才转移写权限。Codex 参与实现后将 task.json 的 author 标记为 codex，保留原 BASE，由 Antigravity 独立复核；双方都参与时说明各自范围，不宣称独立。未明确允许时不调用其他模型、不提交、不推送。最后给出交接文件位置和下一步。
