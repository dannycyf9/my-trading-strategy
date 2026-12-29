# Pulse v2 API 契约（M0 冻结版）

2026-12-27 · 服务端基线 `spx_pulse_desk.py` · 供 **M1（Codex 后端）** 与 **M2–M5（Antigravity 前端）** 并行开发遵循。

## 0. 已锁定边界（D1 / D2 / D3）

- **D1（画线工具集合）**：首版固定 9 类画线工具（含 **斐波那契回撤** `fib_retracement`，默认水平 `[0, 0.236, 0.382, 0.5, 0.618, 0.786, 1]`）。
- **D2（桌面壳时机）**：M0–M5 仅依赖 Python + Node/Vite/LWC 5.4/Dockview；通过验收后再安装 Rust 工具链推进 M6（Tauri 2）。
- **D3（手机/远程权限边界）**：远程/手机客户端默认**纯只读看盘**，通过 `GET /api/v2/capabilities` 动态暴露细粒度能力开关，后续可无重构开放画线回写。
- **安全与因果红线**：
  - 无自动下单、无密钥下发；SPX 仅使用 SPX 数据（严禁缩放 SPY 替代）。
  - **缺失值 `!= 0`**：未采集/缺档返回 `null` 或 `status: "MISSING"`。
  - **严格因果**：所有 `bucket_start` 标注的 5m 快照仅当 `bucket_end <= as_of` 且可用时刻 `<= as_of` 时可见。
  - **零额外配额**：`/api/v2/*` 均为只读本地视图，**严禁**触发 `switch_context()`、`_poll_single_gex()` 或任何付费 Nightwatch REST。
  - **并行回退**：旧 `/` 与 `/forecast` 继续保留，新前端构建产物挂载于 `/app/`（`pulse-desktop/dist/`）。

---

## 1. 通用查询参数与错误码

| 参数 | 格式 / 取值 | 说明 |
|---|---|---|
| `ticker` | `^[A-Z]{1,6}$` | 必填或默认 `SPX`，仅允许大写字母代码 |
| `date` | `YYYY-MM-DD` | 美东交易日 `session_date_et` |
| `tf` | `1m \| 5m \| 15m \| 1d` | 图表周期 |
| `as_of` | 时区感知 ISO-8601（可选） | 统一因果回放截止时刻；传入即进入严格因果截断模式，不允许大于当前系统时间 |
| `throttle_ms` | 整数 `100..2000` | SSE 补丁合并间隔（桌面默认 `250`，手机默认 `800`） |

通用错误响应：`{ "ok": false, "error": "<readable message>", "code": "<MACHINE_CODE>" }`

| HTTP 状态码 | 触发场景 |
|---:|---|
| `400` | 非法 `ticker`、`date`、`tf`、`as_of`（未来时刻或无时区）、非法 JSON/载荷超限 |
| `403` | 远程/只读客户端调用被能力位禁止的写接口（如 `can_write_drawings == false`） |
| `404` | 请求的资源 ID 或静态文件不存在 |
| `409` | 仅适用于旧版全局写入 `POST /api/context`（存在未平仓 T3 模拟持仓）；**`/api/v2/*` 只读接口永远不受 409 阻塞** |
| `503` | 底层本地归档暂不可用 |

---

## 2. `GET /api/v2/capabilities`

返回当前请求来源的能力声明。前端按返回布尔值动态显隐写操作控件（画线工具栏 / 工作区保存等）。

```json
{
  "device_scope": "desktop_local",
  "can_write_drawings": true,
  "can_write_workspaces": true,
  "can_mutate_context": true
}
```

- `device_scope`: `"desktop_local" | "remote_readonly" | "remote_writable"`
- 本机 `127.0.0.1` / `::1` 默认 `desktop_local`（`true / true / true`）。
- 非回环地址（手机浏览器经内网/Tailscale 访问）默认 `remote_readonly`（**全 `false`**）。

---

## 3. `GET /api/v2/view`

`GET /api/v2/view?ticker=SPX&date=2026-12-15&tf=1m&as_of=2026-12-15T16:30:00Z`

- **完全只读、无副作用**：绝不调用 `service.switch_context()`，在 T3 模拟持仓存在期间仍返回 `200`。
- 返回与原 `/api/state` 兼容的字段集合，并强制附加以下元信息：

```json
{
  "mode": "LIVE",
  "ticker": "SPX",
  "session_date_et": "2026-12-15",
  "is_historical": false,
  "causal_cutoff_iso": "2026-12-15T16:30:00Z",
  "panel_timestamps": {
    "bars":      { "as_of": "2026-12-15T16:30:00Z", "status": "LIVE" },
    "flow":      { "as_of": "2026-12-15T16:29:58Z", "status": "LIVE" },
    "gex":       { "as_of": "2026-12-15T16:25:00Z", "status": "DELAYED" },
    "radar":     { "as_of": "2026-12-15T16:30:00Z", "status": "LIVE" },
    "ignition":  { "as_of": "2026-12-15T16:30:00Z", "status": "LIVE" },
    "forecast":  { "as_of": null, "status": "MISSING" }
  },
  "bars_1m": [],
  "bars_5m": [],
  "bars_15m": [],
  "bars_1d": [],
  "flow_cum_1m": [],
  "flow_summary": {},
  "flow_badge": {},
  "gex_live": {},
  "gex_diag": {},
  "vwap": {},
  "ict": {},
  "intraday_refs": {},
  "pulse": {},
  "ignitions": null,
  "resonance_signals": [],
  "micro": {},
  "radar": null,
  "watchlist_spots": [],
  "ws_status": {},
  "quota_remaining": null,
  "safety": "仅本地观察，非交易建议",
  "generated_at": "2026-12-15T16:30:01Z"
}
```

- `panel_timestamps.<panel>.status` 取值：`"LIVE" | "DELAYED" | "HISTORICAL" | "STALE" | "MISSING"`。
- 当传入 `as_of`（统一因果回放模式）时：
  - `bars`、`flow_cum_1m`、`ignitions`、`radar`、`gex` 全部按同一 `as_of` 因果截断；
  - 缺失面板必须返回 `status: "MISSING"` 与 `null`/空数组，禁止用最新值回填历史。
- **可选只读结构字段（向后兼容扩展）**：
  - `vwap.anchor`: `"RTH_0930" | "PREMARKET_ONLY" | "ALL_BARS" | "NONE"`（SPX 仍仅用 `FLOW_VWAP`/`TWAP`，绝不借用 SPY 成交量）。
  - `ict.fvgs[].fill_pct`: 实体回补比例 `[0.0, 1.0]`；`ict.amt_boxes[]`: 因果 5m AMT 紧凑价值箱体（`vah`/`val`/`poc`/`judas_hi`/`judas_lo`/`status`/`reclaimed`）；`ict.cisds[]`: 已完成 `M5`/`M15` 渐进 CISD 线段（已失效极值自动剔除）。
  - `qt_context`: 在原有 3 层 QT 基础上新增 `nano_q` (`1..4`, `5.625m`)、`is_na369`、`qt_full_code`、`r13_verdict` (`TRAP_WASH | GOLD_S | LATE_N4_CAUTION | NEUTRAL_A`)、`r13_label`、`next_inflection_min`、`next_inflection_label`。
  - `dual_sweep.events[]`: 新增 `sibling_solo_high_trap`（QQQ 独扫高点慎空）、`orh_shield_suppressed`、`label`。
  - `rth_regime`: `open_930`/`or15_high`/`or15_low`/`or15_complete`/`anc945`/`orh_shield_active`/`im_use`/`im_source`/`up_wall_*`/`dn_wall_*`/`cliff_zone_up`/`cliff_zone_dn`/`is_op15_lock`/`is_late_lock_1430`/`regime_badge`；`sh2_events[]`: 反相节拍浅回踩二破事件。

---

## 4. `GET /api/v2/stream`（SSE）

`GET /api/v2/stream?ticker=SPX&date=2026-12-15&tf=1m&throttle_ms=250`

- 每个连接使用独立有界队列，按 `throttle_ms` 合并高频补丁，禁止共享广播导致单连接慢消费拖垮其他端。
- 事件名约定：

| 事件名 | 载荷摘要 | 前端处理策略 |
|---|---|---|
| `snapshot` | 同 `/api/v2/view` | 首次连接或重连时全量初始化 |
| `bar_tick` | `{ ticker, session_date_et, tf, bar, spot, generated_at }` | 增量 `series.update()`，不触发全量重算 |
| `flow_patch` | `{ ticker, session_date_et, flow_cum_1m_tail, flow_summary, flow_badge }` | 仅更新 Pane 1 与大单徽标 |
| `gex_patch` | `{ ticker, session_date_et, gex_live, gex_diag, as_of }` | 仅更新价位线与 `GexPriceRail` |
| `ignition_event` | `{ ticker, session_date_et, event }` | 追加点火列表并触发可选提示音 |
| `radar_patch` | `{ session_date_et, radar, as_of }` | 仅更新 Radar 面板与 `RadarBandPrimitive` |
| `status_patch` | `{ ws_status, quota_remaining, panel_timestamps, generated_at }` | 更新顶部连接/新鲜度与异常告警 |

---

## 5. `GET /api/v2/flow-overview`

`GET /api/v2/flow-overview?ticker=SPX&date=2026-12-15&window=5m&min_prem=10000&right=ALL&direction=ALL&only_0dte=0&only_sweep=0&as_of=<ISO8601|null>`

- 结构与现行 `/api/flow-overview` 兼容，新增 `session_date_et` 与 `causal_cutoff_iso`。
- 0 外部 REST；传入 `as_of` 时仅纳入发生且可见时间 `<= as_of` 的大单。

---

## 6. `GET /api/v2/heatmap`

`GET /api/v2/heatmap?ticker=SPX&date=2026-12-15&metric=gex&as_of=<ISO8601|null>`

- 缓存键必须包含 `(ticker, metric, date)`（前端缓存键还须包含规范化 `as_of` / `LIVE`）。
- **v2 端点永远只读本地缓存/归档，0 外部 REST**：
  - 所有返回路径（命中与未命中）**必须**回显与 `/api/v2/view`、`flow-overview` 一致的 UTC `causal_cutoff_iso` 字段（与快照自身的 `bucket_at` 独立区分）。
  - 命中：返回标准矩阵（缺失单元 `net_usd: null`），附 `session_date_et`、`causal_cutoff_iso`、`source`、`bucket_at`、`available: true`。
  - 未命中：返回 `{ "available": false, "source": "historical_missing", "ticker": ..., "metric": ..., "session_date_et": ..., "causal_cutoff_iso": ..., "expirations": [], "rows": [] }`。

## 6b. `GET /api/v2/volatility`

`GET /api/v2/volatility?ticker=SPX&date=2026-12-15&as_of=<ISO8601|null>`

- **永远只读本地 `vol_cache`，0 外部 REST**：严禁实例化 `NightwatchClient` 或调用 `volatility_bundle()`。
- **本地接收时间戳白名单**：仅接受 `received_at_utc`、`received_at`、`fetched_at_utc`、`fetched_at` 作为本地接收凭证，**严禁**以 `published_at`、`available_at`、`supplier_visible_at` 等外部发布字段替代或掩盖接收时间缺失、跨日或晚于截止。
- 缓存中所有存在的本地接收字段均须为带时区合法时间、`<= as_of` 且美东日期等于 `date`；其他附加时间字段（如 `published_at` / `available_at` / `revision_at`）若存在亦须 `<= as_of`；同时校验内嵌 `ticker` 与 `session_date_et` 与查询参数一致（若字段存在）。
- 缺失或不合规时返回 `{ "available": false, "status": "MISSING", "as_of": null, "causal_cutoff_iso": ..., "iv_rank": null, "stats": null, "term_structure": [] }`。
- 命中且因果可见时返回 `{ "available": true, "status": "LIVE" | "HISTORICAL", "as_of": <实际本地接收时间>, "causal_cutoff_iso": ..., "source": "local_vol_cache", "iv_rank": ..., "stats": ..., "term_structure": [...] }`。

## 6c. Forecast 严格因果消费规则（`TD-029` 冻结后端不变）

- 统一因果回放模式下，前端消费 `/api/forecast/v2` 时必须校验 `as_of` 的美东日期等于当前会话 `date`，且 `day.date`、帧 `date`（若有）、`anchor_et`、柱 `end_et`/`end_hm` 均落在同一美东交易日且 `<= as_of`；不匹配时直接显示 `MISSING`，禁止跨日展示。
- `status: "OK"` 的有效预测帧必须具备合法 `issued` 发布时间且 `<= as_of`（同美东交易日）；缺少发布凭证的 `OK` 帧不得进入严格因果回放。`status: "SKIPPED"` 缺帧时隙保留并安全展示原因。

---

## 7. `GET / PUT / DELETE /api/v2/drawings`

独立 SQLite：`state/pulse_workspace.sqlite3`（WAL 模式 + `BEGIN IMMEDIATE`）。

- **允许的 9 种 `kind`（D1）**：
  1. `horizontal_line`
  2. `trend_line`
  3. `ray`
  4. `rectangle`
  5. `vertical_line`
  6. `price_range`（价格/百分比测距）
  7. `text_note`
  8. `fib_retracement`（默认 `levels: [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1]`）
  9. `ohlc_snap_anchor`（辅助/锚点标记，或仅由前端磁吸开关控制）
- `GET /api/v2/drawings?ticker=SPX` → `{ "ticker": "SPX", "drawings": [...] }`
- `PUT /api/v2/drawings`（需 `can_write_drawings == true`，否则 `403`）：
  ```json
  {
    "id": "drw_01",
    "ticker": "SPX",
    "kind": "fib_retracement",
    "payload": {
      "points": [{ "time": 1797345000, "price": 6920.0 }, { "time": 1797348600, "price": 6980.0 }],
      "levels": [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1],
      "hidden_levels": [],
      "color": "#60a5fa",
      "label": "早盘回撤"
    }
  }
  ```
- `DELETE /api/v2/drawings?id=drw_01&ticker=SPX`（需 `can_write_drawings == true`，否则 `403`）
- 校验：单条 `payload` JSON 序列化后 `<= 16 KiB`；禁止写入敏感日志或任意 HTML。

---

## 8. `GET / PUT / DELETE /api/v2/workspaces`

- `GET /api/v2/workspaces?device_kind=desktop` → `{ "device_kind": "desktop", "workspaces": [...] }`
- `PUT /api/v2/workspaces`（需 `can_write_workspaces == true`，否则 `403`）：
  ```json
  {
    "id": "ws_spx_main",
    "name": "SPX 盘中主力",
    "device_kind": "desktop",
    "layout": { "...Dockview serialized layout JSON..." }
  }
  ```
- `DELETE /api/v2/workspaces?id=ws_spx_main`（需 `can_write_workspaces == true`，否则 `403`）
- 校验：单条 `layout` JSON `<= 256 KiB`；`device_kind` 仅允许 `"desktop" | "mobile"`。

---

## 9. 静态资源挂载

| 路径 | 目录 | 用途 |
|---|---|---|
| `/` | `spx_pulse_ui.html` | 旧版回退入口（M0 已去 CDN、修 409/热力图隔离/署名） |
| `/forecast` | `spx_forecast_ui.html` | 旧版预测页回退入口 |
| `/static/vendor/*` | `static/vendor/` | 本地托管第三方 JS 与 LICENSE/NOTICE（防路径穿越） |
| `/app/` 与 `/app/*` | `pulse-desktop/dist/` | 新版 Pulse 桌面/移动双壳前端（M1 挂载，M2+ 构建） |
