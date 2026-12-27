# Agent operating rules for this repository

- This is a research prototype. Do not place live or paper orders based solely on its current output. No automated order path exists yet.
- Never embed or commit Nightwatch keys, Discord webhooks, Robinhood credentials, account numbers, or execution logs with sensitive data. Read secrets from environment or an approved secret manager.
- Nightwatch REST base: `https://api.yehangshe.com`. Call `GET /v1/discover` before a live data session and verify permissions and `quota.monthly_remaining`. Do not infer a live quota from prior reports.
- Use `SPX` Heatmap data for SPX analysis; never scale SPY data into SPX. Public Heatmap contains Top nodes, not a full strike grid. A missing cell is unknown, not zero.
- Nightwatch snapshot buckets are labeled with their beginning and only available after completion. Do not use future data in replay. Snapshot reads no faster than once per second; respect account-wide 60 RPM, quota weights, and 429 `Retry-After`.
- Price bars, option quotes, and orders need explicit timestamps. Stale or incomplete inputs mean no new trade. Any already open position requires urgent operator attention when data fails.
- Strategy risk sleeve is $5,000 maximum with a $1,000 reserve. Initial design is at most one spread at a time and one contract. No averaging down, same-day revenge reversal, or guaranteed daily profit target.
- `spx_vertical.py` is a signal evaluator and `spread_exit.py` is an exit decision function. Neither is a broker executor. Before adding live execution, implement durable state, idempotent order reconciliation, full spread orders, fill confirmation, disconnect recovery, and integration tests with real broker previews.
- Publish source only after secret scan. Cloning this repository never grants API or brokerage credentials.
- Discord delivery is opt-in through `DISCORD_SPX_WEBHOOK_URL` and `discord_notifier.py --send`. Never label a signal as a fill without a broker order ID. Keep the ignored `state/discord_events.sqlite3` when running to prevent duplicate messages.
- On any code, CLI, endpoint, UI, or workflow update, review `README.md` and update it in the same change whenever user-facing behavior, commands, modules, or tests change.
- Read `TRADING_SYSTEM_DESIGN.md` before performing strategy design, post-trade review, or RSI optimization. Evaluate changes by positive after-cost expectancy and `strategy_eval_gate.py` anti-overfitting gates (never single-day curve fitting), and append an ADR entry to `TRADING_SYSTEM_DESIGN.md` whenever strategy, risk, or RSI architecture changes.
- Daily and weekly reviews prioritize improving sustainable net P&L after fees and slippage within existing risk limits. Lead daily reviews with profit and loss attribution and weekly reviews with paired net P&L changes versus the baseline. Treat win rate, signal accuracy and engineering progress as diagnostics. Separate simulated results, hypotheses and validated improvements.

## Token and context efficiency

- Keep simple tasks simple. Reuse existing utilities, tests, and patterns. Avoid unrelated refactors, formatting, speculation, and new dependencies unless needed.
- Search first. Read relevant sections only. Expand scope when needed for correctness. Skip full scans, generated files, dependencies, caches, datasets, and logs unless necessary.
- Reuse verified findings within a session. Inspect diffs and changed ranges instead of rereading or retransmitting unchanged content. Filter large outputs locally to counts, summaries, and relevant excerpts.
- Run targeted tests first, expanding with risk. Reuse valid results for unchanged inputs. Use subagents or parallel investigations only for clear benefit.
- For optimization tasks, benchmark representative workloads before and after. Eliminate repeated work and data transfer, check for regressions, and stop when gains become marginal.
- Once adequately verified, stop. Report changes, checks, and open issues briefly without repeating written code.
- Token efficiency must never override trading safety, security, data integrity, or required validation.

## Multi-agent collaboration and handoff

- Treat the repository as the shared source of truth across agents and sessions.
- Save every Codex report in this repository's `review/` directory so Antigravity can read it there. Verify the full report is on disk and link to that copy in the reply.
- At the start of a task, check git status, relevant recent commits, and HANDOFF.md if it exists.
- Check TODO.md for related open items and reuse their IDs. When authorized work changes a task's status or leaves a follow-up, update the relevant item with evidence and the next step. Keep review-only requests read-only unless the user asks for edits. A listed task is not authorization to execute it.
- Do not assume access to another agent's conversation history or reasoning.
- Preserve existing uncommitted changes. Never overwrite, revert, or discard another agent's work without explicit approval.
- If unexpected changes overlap with the current task, inspect them before editing and report conflicts when necessary.
- Do not repeat completed investigations or tests unless relevant code, data, or assumptions have changed.
- Verify previous findings against the current repository state before relying on them.
- Update HANDOFF.md when leaving unfinished work, discovering important blockers, or completing a milestone that another agent may continue.
- Keep HANDOFF.md concise and current. Replace obsolete status instead of accumulating a session transcript.
- Record relevant file paths, decisions, validation results, unresolved issues, and the next actionable step.
- Never include secrets, credentials, sensitive execution logs, or raw API responses in handoff notes.
- Do not commit, push, switch branches, or perform destructive git operations unless authorized by the user.
- Keep permanent architecture decisions in the existing design documentation and ADRs, not in HANDOFF.md.
