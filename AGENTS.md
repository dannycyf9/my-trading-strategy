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

## Token and context efficiency

- Prefer the smallest correct implementation that satisfies the task.
- Use targeted searches before reading files. Read only relevant files and sections; expand scope when correctness requires it.
- Avoid repeated reads of unchanged files and documents within the same session.
- Do not scan the entire repository unless necessary.
- Avoid reading generated artifacts, dependency directories, caches, large datasets, and historical logs unless directly relevant.
- Limit command output to relevant results. Filter large logs and API responses before inspecting them.
- Reuse existing utilities, abstractions, tests, and established project patterns.
- Avoid unrelated refactoring, formatting changes, speculative improvements, and unnecessary dependencies.
- Skip elaborate planning for straightforward tasks.
- Run targeted tests first. Expand validation according to the risk and scope of the change.
- Avoid redundant test runs when the relevant code and configuration have not changed.
- Use subagents and parallel investigations only when they provide clear value.
- Keep final responses concise: changes, validation results, and remaining issues. Do not reproduce code already written to files.
- Stop when the requested task is complete and adequately verified.
- Token efficiency must never override trading safety, security, data integrity, or required validation.

## Multi-agent collaboration and handoff

- Treat the repository as the shared source of truth across agents and sessions.
- At the start of a task, check git status, relevant recent commits, and HANDOFF.md if it exists.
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