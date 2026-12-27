#!/usr/bin/env node
/**
 * Permanent real v2 HTTP browser E2E suite for pulse-desktop (M4 final closure).
 * Spawns an isolated Python HTTP server backed by temporary SQLite, synthetic fixtures,
 * and the real built pulse-desktop/dist/ on /app/ (NO ?mock=1).
 *
 * Covers ALL M4 closure gates (R1-R5 + original causal checks):
 *   - Phase 1: Late cutoff 15:05:11Z (values, timestamps, R4 cross-day & missing-issued rejected, SKIPPED safe)
 *   - Phase 2: Rewind 15:04:59Z (all 4 endpoints re-fetch, all panels cleared, missing != 0)
 *   - Phase 3: Real HTTP 503 AND HTTP 404 fault injection (no stale retention, no Mock fallback)
 *   - Phase 4: R5 zero-bar replay, +1m/+5m forward stepping, serverNow ceiling disables forward buttons (0 HTTP 400)
 *   - Phase 5: R2 coldMissing -> firstLive -> Replay -> secondLive -> LIVE cache invalidation & matching timestamp
 *   - Phase 6: Out-of-order A1 -> B -> A2 (late A1 never overwrites A2 in GEX or Flow)
 *   - Phase 7: R3 REAL React useDrawingController hook races:
 *       7a. Create -> mutate twice -> delete within 50ms (<180ms debounce): 0 error banner (no 404 false alarm), 0 rows
 *       7b. Delayed in-flight PUT (250ms) + concurrent DELETE: drains in order, 0 rows (no resurrection)
 *       7c. Delete A -> fail undo(A) with 503 -> create B (succeeds!) -> A's error NOT masked by B -> online auto-retry -> reload matches server
 *   - Phase 8: Hygiene: 0 page errors, 0 external requests, 0 outbound Nightwatch REST, 0 legacy /api/volatility calls, 0 HTTP 400
 */
'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const CHROME_PATH = process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const REPO_ROOT = path.resolve(__dirname, '..');
const DIST_DIR = path.join(REPO_ROOT, 'pulse-desktop', 'dist');

const PY_SERVER_SCRIPT = `
import json, shutil, sys, tempfile, time
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from unittest.mock import Mock, patch

REPO = Path(sys.argv[1]).resolve()
DIST = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(REPO))

import shared_heatmap_cache as shc
import spx_pulse_desk as desk

DAY = "2026-12-15"
START = datetime(2026, 12, 15, 15, 0, 0, tzinfo=timezone.utc)  # 10:00:00 ET
NOW = START + timedelta(hours=1)  # 11:00:00 ET = 16:00:00Z

def stamp(sec):
    return (START + timedelta(seconds=sec)).isoformat().replace("+00:00", "Z")

tmp = tempfile.TemporaryDirectory(prefix="pulse-v2-e2e-")
root = Path(tmp.name)
service = desk.PulseDeskService(db_path=root / "desk.sqlite3", now_fn=lambda: NOW)
service.forecast_root = root / "research"
service.session_date_et = service._live_session_date = DAY
client = service.client = Mock(monthly_remaining=50000)
client.heatmap_snapshot_for.return_value = {}
client.heatmap_live.return_value = {}

# Seed replay dataset
service.gex_live = dict(
    ticker="SPX", bucket_start=stamp(0), available_at=stamp(310),
    summary={"total_gex_usd": 700, "king_strike_usd": 6900, "call_wall_strike_usd": 6910, "put_wall_strike_usd": 6890},
    strikes=[{"strike_usd": 6900, "net_gex_usd": 700, "node_type": "king"}],
)
service.store.save_bars_1m(DAY, [
    dict(time=int(START.timestamp()) + 60 * i, open=6900+i, high=6901+i, low=6899+i, close=6900+i)
    for i in range(7)
])
service.store.save_hist_flow_orders(DAY, [
    dict(aggregate_id=str(occ), occurred_at=stamp(occ), received_at=stamp(rec),
         premium_usd=prem, contracts=5, side="ASK", contract_symbol="SPXW261215C06950000")
    for occ, rec, prem in ((30, 310, 12000), (60, 311, 24000), (330, 331, 48000))
])
for offset in (310, 311):
    ms = int(START.timestamp() + offset) * 1000
    service.store.save_event(str(ms), DAY, "IGNITION", ms, dict(
        event_id=str(ms), ts_ms=ms, level=2, ticker="SPX",
        direction="BULL", label="点火", et_time="10:05 ET", reason="e2e", spot=6904.0,
    ))
service.store.save_vol_cache("SPX", DAY, dict(
    ticker="SPX",
    received_at_utc=stamp(310),
    iv_rank={"iv_rank": 44.5},
    stats={"iv30_pct": 16.1, "rv20": 13.4},
    term_structure=[{"tenor": "0DTE", "iv_pct": 17.5}, {"tenor": "30D", "iv_pct": 16.1}],
    notices=[],
))
shared_db = root / "shared_heatmap_cache.sqlite3"
for offset in (0, 300):
    data = dict(ticker="SPX", bucket_at=stamp(offset), spot_usd=6904,
                cells=[dict(expiration=DAY, strike_usd=6900, net_usd=700+offset),
                       dict(expiration="2026-12-16", strike_usd=6910, net_usd=-90)])
    shc.put_completed_snapshot("SPX", {"data": data}, START + timedelta(seconds=offset+310), source="m4_e2e", db_path=shared_db)

# Forecast stub includes: valid 10:05 frame, SKIPPED 10:10 frame, cross-day 12-14 frame, OK frame missing issued, extreme future bar
FORECAST_STUB = {
    "available": True,
    "forward_dates": [DAY],
    "replay_dates": [DAY],
    "selected_mode": "forward",
    "selected_date": DAY,
    "day": {
        "date": DAY,
        "mode": "forward",
        "horizon_end_hm": "16:00",
        "bars": [
            {"end_hm": "10:00", "ohlc": [6900, 6902, 6899, 6901]},
            {"end_hm": "10:05", "ohlc": [6901, 6906, 6900, 6905]},
            {"end_hm": "10:15", "ohlc": [6905, 9999, 6904, 6908]},
        ],
        "frames": [
            {
                "anchor_hm": "10:01",
                "anchor_et": "2026-12-14T15:01:00Z",
                "issued": "2026-12-14T15:02:00Z",
                "status": "OK",
                "price": 6800.0, "intraday_mean": 6800.0, "unit": 5.0, "balance": 0.9, "change": 0.5,
                "gex_30m_degraded": False, "dominant_id": "UP", "flipped_from": "DOWN", "pivot": 6800.0,
                "reference_box": {"lower": 6790.0, "upper": 6810.0},
                "paths": [{"id": "UP", "weight": 0.9, "targets": [6820.0]}], "nodes": [[6800, 500]],
            },
            {
                "anchor_hm": "10:02",
                "anchor_et": stamp(120),
                "issued": None,
                "status": "OK",
                "price": 6902.0, "intraday_mean": 6902.0, "unit": 5.0, "balance": 0.2, "change": 0.1,
                "gex_30m_degraded": False, "dominant_id": "DOWN", "flipped_from": "UP", "pivot": 6902.0,
                "reference_box": {"lower": 6895.0, "upper": 6910.0},
                "paths": [{"id": "DOWN", "weight": 0.8, "targets": [6890.0]}], "nodes": [[6900, -500]],
            },
            {
                "anchor_hm": "10:05",
                "anchor_et": stamp(300),
                "issued": stamp(310),
                "status": "OK",
                "price": 6905.0,
                "intraday_mean": 6902.5,
                "unit": 6.5,
                "balance": 0.35,
                "change": 0.08,
                "gex_30m_degraded": False,
                "dominant_id": "UP",
                "flipped_from": "RANGE",
                "pivot": 6902.0,
                "horizon_end_hm": "16:00",
                "wall_above": [6910, 200000],
                "wall_below": [6890, -150000],
                "reference_box": {"lower": 6898.0, "upper": 6912.0},
                "paths": [{"id": "UP", "weight": 0.6, "targets": [6908.0, 6910.0]}],
                "nodes": [[6900, 700]],
            },
            {
                "anchor_hm": "10:10",
                "anchor_et": stamp(600),
                "issued": stamp(311),
                "status": "SKIPPED",
                "unavailable_reason": "insufficient_gex_nodes",
                "price": None, "intraday_mean": None, "unit": None, "balance": None, "change": None,
                "gex_30m_degraded": None, "dominant_id": None, "flipped_from": None, "pivot": None,
                "reference_box": None, "nodes": [], "paths": [],
            },
        ],
        "telemetry": {"valid_frames": 3, "total_slots": 4, "flip_count": 99, "whipsaw_count": 0},
    },
}

state = {
    "counts": {},
    "status_400_count": 0,
    "fault_code": 0,  # 0=off, 503, or 404
    "live_heatmap_mode": "default",  # default | cold_missing | first_live | second_live
    "delay_as_of": None,
    "delay_sec": 0.0,
    "drawing_put_delay_sec": 0.0,
    "drawing_fail_ids": [],
    "drawing_put_log": [],
    "drawing_delete_log": [],
}
BaseHandler = desk.make_http_handler(service)

def make_live_hm(source, bucket_iso, net_val):
    return {
        "available": True, "source": source, "ticker": "SPX", "metric": "gex",
        "session_date_et": DAY, "causal_cutoff_iso": NOW.isoformat().replace("+00:00", "Z"),
        "bucket_at": bucket_iso, "spot_usd": 6904, "expirations": [DAY],
        "rows": [{"strike": 6900, "cells": [{"net_usd": net_val, "intensity": 0.8, "is_king": True}]}],
    }

class TestHandler(BaseHandler):
    def log_message(self, *args):
        pass

    def _send_json(self, code, payload):
        if int(code) == 400:
            state["status_400_count"] += 1
        return super()._send_json(code, payload)

    def _inc(self, path):
        state["counts"][path] = state["counts"].get(path, 0) + 1

    def do_PUT(self):
        parsed = urlparse(self.path)
        self._inc(f"PUT {parsed.path}")
        if parsed.path == "/api/v2/drawings":
            clen = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(clen) if clen > 0 else b"{}"
            body = json.loads(raw.decode("utf-8"))
            did = body.get("id", "")
            state["drawing_put_log"].append({"id": did, "t": time.time()})
            if state["drawing_put_delay_sec"] > 0:
                time.sleep(state["drawing_put_delay_sec"])
            if did in state["drawing_fail_ids"]:
                return self._send_json(503, {"ok": False, "code": "DRAWING_FAULT", "error": f"injected fail for {did}"})
            # Re-feed body into rfile for BaseHandler.do_PUT
            import io
            self.rfile = io.BytesIO(raw)
            self.headers.replace_header("Content-Length", str(len(raw)))
        return super().do_PUT()

    def do_DELETE(self):
        parsed = urlparse(self.path)
        self._inc(f"DELETE {parsed.path}")
        if parsed.path == "/api/v2/drawings":
            qs = parse_qs(parsed.query or "")
            did = (qs.get("id") or [""])[0]
            state["drawing_delete_log"].append({"id": did, "t": time.time()})
        return super().do_DELETE()

    def do_GET(self):
        parsed = urlparse(self.path)
        self._inc(parsed.path)
        if parsed.path == "/__test/metrics":
            return self._send_json(200, {
                "counts": state["counts"],
                "status_400_count": state["status_400_count"],
                "outbound_calls": len(client.mock_calls),
                "drawing_put_log": state["drawing_put_log"],
                "drawing_delete_log": state["drawing_delete_log"],
            })
        if parsed.path == "/__test/config":
            qs = parse_qs(parsed.query or "", keep_blank_values=True)
            if "fault" in qs:
                state["fault_code"] = int(qs["fault"][0])
            if "live_hm" in qs:
                state["live_heatmap_mode"] = qs["live_hm"][0]
            if "delay_as_of" in qs:
                state["delay_as_of"] = qs["delay_as_of"][0] or None
            if "delay_sec" in qs:
                state["delay_sec"] = float(qs["delay_sec"][0])
            if "drawing_put_delay" in qs:
                state["drawing_put_delay_sec"] = float(qs["drawing_put_delay"][0])
            if "drawing_fail_ids" in qs:
                raw_ids = qs["drawing_fail_ids"][0]
                state["drawing_fail_ids"] = [x for x in raw_ids.split(",") if x]
            if "clear_drawing_logs" in qs:
                state["drawing_put_log"].clear()
                state["drawing_delete_log"].clear()
            return self._send_json(200, {"ok": True})
        qs = parse_qs(parsed.query or "")
        as_of_q = (qs.get("as_of") or [None])[0]
        if state["delay_as_of"] and as_of_q == state["delay_as_of"] and parsed.path in ("/api/v2/heatmap", "/api/v2/flow-overview"):
            time.sleep(state["delay_sec"])
        if state["fault_code"] and (parsed.path.startswith("/api/v2/") or parsed.path == "/api/forecast/v2"):
            if parsed.path not in ("/api/v2/capabilities", "/api/v2/drawings", "/api/v2/workspaces"):
                code = state["fault_code"]
                return self._send_json(code, {"ok": False, "code": f"INJECTED_{code}", "error": f"injected {code}"})
        if parsed.path == "/api/v2/heatmap" and not as_of_q:
            lm = state["live_heatmap_mode"]
            if lm == "cold_missing":
                return self._send_json(200, {
                    "available": False, "source": "cold_missing", "ticker": "SPX", "metric": "gex",
                    "session_date_et": DAY, "causal_cutoff_iso": NOW.isoformat().replace("+00:00", "Z"),
                    "expirations": [], "rows": [],
                })
            if lm == "first_live":
                return self._send_json(200, make_live_hm("firstLive", stamp(600), 700))
            if lm == "second_live":
                return self._send_json(200, make_live_hm("secondLive", stamp(900), 888))
        if parsed.path == "/api/forecast/v2":
            return self._send_json(200, FORECAST_STUB)
        return super().do_GET()

dist_copy = shutil.copytree(DIST, root / "dist")
with patch.object(desk, "APP_DIST_DIR", dist_copy), \\
     patch.object(desk, "NightwatchClient", side_effect=AssertionError("unexpected REST client")):
    server = ThreadingHTTPServer(("127.0.0.1", 0), TestHandler)
    port = server.server_address[1]
    print(f"READY:{port}", flush=True)
    try:
        server.serve_forever(poll_interval=0.05)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        service.store.close()
        tmp.cleanup()
`;

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

async function startPythonServer() {
  const proc = spawn('python3', ['-B', '-c', PY_SERVER_SCRIPT, REPO_ROOT, DIST_DIR], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  proc.stderr.on('data', (c) => { stderr += c.toString(); });
  const port = await new Promise((resolve, reject) => {
    let buf = '';
    const timer = setTimeout(() => reject(new Error(`Python server timeout. stderr=${stderr}`)), 15000);
    proc.stdout.on('data', (chunk) => {
      buf += chunk.toString();
      const m = buf.match(/READY:(\d+)/);
      if (m) { clearTimeout(timer); resolve(Number(m[1])); }
    });
    proc.once('exit', (code) => { clearTimeout(timer); reject(new Error(`Python server exited ${code}: ${stderr}`)); });
  });
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    async stop() {
      try { proc.kill('SIGTERM'); } catch {}
      await new Promise((r) => { const t = setTimeout(r, 1500); proc.once('exit', () => { clearTimeout(t); r(); }); });
    },
  };
}

async function launchChrome() {
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pulse-v2-cdp-'));
  const proc = spawn(
    CHROME_PATH,
    [
      '--headless=new', '--disable-gpu', '--no-sandbox', '--no-first-run',
      '--no-default-browser-check', '--disable-background-networking', '--disable-extensions',
      `--user-data-dir=${userDataDir}`, '--remote-debugging-port=0', 'about:blank',
    ],
    { stdio: ['ignore', 'ignore', 'pipe'] }
  );
  const wsUrl = await new Promise((resolve, reject) => {
    let buf = '';
    const t = setTimeout(() => reject(new Error('Chrome WS timeout')), 15000);
    proc.stderr.on('data', (c) => {
      buf += c.toString();
      const m = buf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) { clearTimeout(t); resolve(m[1]); }
    });
    proc.once('exit', (code) => { clearTimeout(t); reject(new Error(`Chrome exited ${code}`)); });
  });
  const debugBase = wsUrl.replace(/^ws:/, 'http:').replace(/\/devtools\/browser\/.*$/, '');
  return {
    debugBase,
    async close() {
      try { proc.kill('SIGTERM'); } catch {}
      await new Promise((r) => { const t = setTimeout(r, 1200); proc.once('exit', () => { clearTimeout(t); r(); }); });
      await sleep(200);
      try { fs.rmSync(userDataDir, { recursive: true, force: true }); } catch {}
    },
  };
}

class CdpClient {
  constructor(wsUrl) {
    this.wsUrl = wsUrl; this.seq = 0; this.pending = new Map(); this.listeners = new Map();
  }
  async connect() {
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(this.wsUrl);
      this.ws = ws;
      ws.addEventListener('open', resolve, { once: true });
      ws.addEventListener('error', (ev) => reject(ev.error || new Error('WS error')), { once: true });
      ws.addEventListener('message', (ev) => {
        const msg = JSON.parse(String(ev.data));
        if (msg.id && this.pending.has(msg.id)) {
          const { resolve: res, reject: rej } = this.pending.get(msg.id);
          this.pending.delete(msg.id);
          if (msg.error) rej(new Error(msg.error.message || JSON.stringify(msg.error)));
          else res(msg.result);
        } else if (msg.method && this.listeners.has(msg.method)) {
          for (const fn of this.listeners.get(msg.method)) fn(msg.params || {});
        }
      });
    });
  }
  on(method, fn) {
    if (!this.listeners.has(method)) this.listeners.set(method, []);
    this.listeners.get(method).push(fn);
  }
  send(method, params = {}) {
    const id = ++this.seq;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }
  async eval(expression) {
    const res = await this.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (res.exceptionDetails) throw new Error(`JS exception: ${JSON.stringify(res.exceptionDetails)}`);
    return res.result ? res.result.value : undefined;
  }
  async waitFor(expression, timeoutMs = 10000, label = expression) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      if (await this.eval(expression)) return true;
      await sleep(80);
    }
    throw new Error(`Timed out waiting for: ${label}`);
  }
  close() { try { this.ws?.close(); } catch {} }
}

async function cfg(baseUrl, params) {
  const qs = new URLSearchParams(params).toString();
  await fetch(`${baseUrl}/__test/config?${qs}`);
}
async function getMetrics(baseUrl) {
  return (await fetch(`${baseUrl}/__test/metrics`)).json();
}
function pass(name, detail) {
  console.log(`PASS [${name}] ${detail}`);
}

async function main() {
  if (!fs.existsSync(path.join(DIST_DIR, 'index.html'))) {
    throw new Error('pulse-desktop/dist/index.html missing. Run build first.');
  }
  const py = await startPythonServer();
  const chrome = await launchChrome();
  const target = await (await fetch(`${chrome.debugBase}/json/new?about:blank`, { method: 'PUT' })).json();
  const cdp = new CdpClient(target.webSocketDebuggerUrl);
  const consoleErrors = [];
  const pageErrors = [];
  const externalRequests = [];

  try {
    await cdp.connect();
    cdp.on('Runtime.consoleAPICalled', (p) => {
      if (p.type === 'error') consoleErrors.push((p.args || []).map((a) => a.value ?? a.description ?? '').join(' '));
    });
    cdp.on('Runtime.exceptionThrown', (p) => {
      pageErrors.push(p.exceptionDetails?.text || JSON.stringify(p.exceptionDetails));
    });
    cdp.on('Network.requestWillBeSent', (p) => {
      const u = p.request?.url || '';
      if (/^https?:\/\//.test(u) && !u.startsWith('http://127.0.0.1:') && !u.startsWith('http://localhost:')) {
        externalRequests.push(u);
      }
    });

    await cdp.send('Page.enable');
    await cdp.send('Runtime.enable');
    await cdp.send('Network.enable');
    await cdp.send('Emulation.setDeviceMetricsOverride', { width: 1480, height: 900, deviceScaleFactor: 1, mobile: false });

    // Start in coldMissing LIVE mode to prove R2 recovery later
    await cfg(py.baseUrl, { live_hm: 'cold_missing' });
    await cdp.send('Page.navigate', { url: `${py.baseUrl}/app/` });
    await cdp.waitFor(
      `Boolean(document.querySelector('[data-testid="desktop-workspace"]') && window.__PULSE_DEBUG__?.getHandle?.())`,
      12000,
      'real v2 desktop workspace ready'
    );
    await cdp.waitFor(
      `document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source') === 'cold_missing'`,
      5000,
      'initial cold_missing loaded'
    );

    // Phase 1: Late cutoff 15:05:11Z + R4 Forecast strict checks
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:11Z')`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:05:11Z' &&
       document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-cutoff') === '2026-12-15T15:05:11Z' &&
       document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-available') === 'true'`,
      10000,
      'phase1 loaded at 15:05:11Z'
    );
    const p1 = await cdp.eval(`({
      srcPill: document.querySelector('[data-testid="desktop-source-pill"]')?.textContent?.trim() || '',
      spotTxt: document.querySelector('.pd-pane-spot')?.textContent?.trim() || '',
      flowTxt: document.querySelector('[data-testid="flow-overview-panel"]')?.textContent || '',
      gexBucket: document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-bucket'),
    })`);
    assert.ok(p1.srcPill.includes('API v2 · 历史'));
    assert.equal(p1.spotTxt, '6904.00');
    assert.ok(p1.flowTxt.includes('2 笔') && (p1.flowTxt.includes('36K') || p1.flowTxt.includes('36.0K')));
    assert.equal(p1.gexBucket, '2026-12-15T15:00:00Z');

    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('ignition')`);
    await cdp.waitFor(`document.querySelectorAll('[data-testid="ignition-list"] button').length === 2`, 5000, '2 ignitions');

    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('vol')`);
    await cdp.waitFor(`document.querySelector('[data-testid="vol-status-badge"]')?.textContent?.trim() === 'HISTORICAL'`, 5000, 'vol HISTORICAL');
    assert.ok((await cdp.eval(`document.querySelector('[data-testid="vol-iv-rank"]')?.textContent || ''`)).includes('44.5'));

    // R4 Forecast: cross-day 12-14 frame & issued=null OK frame MUST be excluded (only 10:05 valid -> flip_count=1, no slider!)
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('forecast')`);
    await cdp.waitFor(`document.querySelector('[data-testid="forecast-status-badge"]')?.textContent?.trim() === 'CAUSAL'`, 5000, 'forecast CAUSAL');
    const fc1 = await cdp.eval(`({
      flip: document.querySelector('[data-testid="spx-forecast-panel"]')?.getAttribute('data-flip-count'),
      hasSlider: Boolean(document.querySelector('[data-testid="forecast-frame-slider"]')),
    })`);
    assert.equal(fc1.flip, '1', `expected flip_count=1 (cross-day + missing-issued excluded), got ${fc1.flip}`);
    assert.equal(fc1.hasSlider, false, 'only 1 valid visible frame should exist at 15:05:11Z');

    // SKIPPED renders safely at 15:10:00Z
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:10:00Z')`);
    await cdp.waitFor(`Boolean(document.querySelector('[data-testid="forecast-skipped-card"]'))`, 5000, 'SKIPPED card at 15:10:00Z');

    // Cross-day global cutoff (2026-12-14 past valid UTC vs activeDate 2026-12-15) -> Forecast MISSING (0 HTTP 400!)
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-14T15:10:00Z')`);
    await cdp.waitFor(`document.querySelector('[data-testid="forecast-status-badge"]')?.textContent?.trim() === 'MISSING'`, 5000, 'cross-day forecast MISSING');

    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:11Z')`);
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('flow')`);
    await cdp.waitFor(`document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:05:11Z'`, 5000, 'back to 15:05:11Z');
    const m1 = await getMetrics(py.baseUrl);
    pass('phase1_late_cutoff_and_r4', 'spot=6904 flow=2/$36K vol=44.5 fcFlip=1 crossDay/nullIssued rejected SKIPPED safe');

    // Phase 2: Rewind BEFORE publication (15:04:59Z)
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:04:59Z')`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:04:59Z' &&
       document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-available') === 'false'`,
      10000,
      'phase2 rewind cleared'
    );
    const p2 = await cdp.eval(`({
      spot: document.querySelector('.pd-pane-spot')?.textContent?.trim(),
      ratioBars: document.querySelectorAll('[data-testid="flow-ratio-box"] .fo-ratio-call').length,
      flowTxt: document.querySelector('[data-testid="flow-overview-panel"]')?.textContent || '',
      gexSrc: document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source'),
    })`);
    assert.equal(p2.spot, '6903.00');
    assert.equal(p2.ratioBars, 0);
    assert.equal(p2.flowTxt.includes('36K'), false);
    assert.equal(p2.gexSrc, 'historical_missing');
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('ignition')`);
    await cdp.waitFor(`document.querySelectorAll('[data-testid="ignition-list"] button').length === 0`, 5000, '0 ignitions');
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('vol')`);
    await cdp.waitFor(`document.querySelector('[data-testid="vol-status-badge"]')?.textContent?.trim() === 'MISSING'`, 5000, 'vol MISSING');
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('forecast')`);
    await cdp.waitFor(`document.querySelector('[data-testid="forecast-status-badge"]')?.textContent?.trim() === 'MISSING'`, 5000, 'fc MISSING');
    const m2 = await getMetrics(py.baseUrl);
    for (const ep of ['/api/v2/view', '/api/v2/heatmap', '/api/v2/flow-overview', '/api/v2/volatility']) {
      assert.ok((m2.counts[ep] || 0) > (m1.counts[ep] || 0), `${ep} must re-fetch on rewind`);
    }
    pass('phase2_rewind_before_pub', 'all 4 endpoints re-fetched; all panels cleared; missing != 0');

    // Phase 3: Real HTTP 503 AND HTTP 404 fault injection (no stale retention, no Mock fallback)
    for (const [code, ts] of [[503, '2026-12-15T15:05:05Z'], [404, '2026-12-15T15:05:06Z']]) {
      await cfg(py.baseUrl, { fault: String(code) });
      await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('${ts}')`);
      await cdp.waitFor(
        `Boolean(document.querySelector('[data-testid="pane-error-banner"]')) &&
         document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source') === 'error' &&
         document.querySelector('[data-testid="forecast-status-badge"]')?.textContent?.trim() === 'ERROR'`,
        8000,
        `fault ${code} error state`
      );
      const pill = await cdp.eval(`document.querySelector('[data-testid="desktop-source-pill"]')?.textContent?.trim() || ''`);
      assert.equal(pill.includes('MOCK'), false, `HTTP ${code} must NOT fallback to Mock`);
    }
    await cfg(py.baseUrl, { fault: '0' });
    pass('phase3_fault_503_and_404', 'both HTTP 503 and 404 cleared stale snapshots with zero Mock fallback');

    // Phase 4: R5 zero-bar replay stepping & serverNow ceiling disable (16:00:00Z)
    await cdp.eval(`window.__PULSE_DEBUG__.setRightTab('flow')`);
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:00:00Z')`);
    await cdp.waitFor(`document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:00:00Z'`, 5000, 'zero-bar cutoff 15:00:00Z');
    await cdp.eval(`document.querySelector('[data-testid="replay-step-p1"]').click()`);
    await cdp.waitFor(`document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:01:00Z'`, 5000, '+1m -> 15:01:00Z');
    await cdp.eval(`document.querySelector('[data-testid="replay-step-p5"]').click()`);
    await cdp.waitFor(`document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:06:00Z'`, 5000, '+5m -> 15:06:00Z');
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T16:00:00Z')`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="replay-step-p1"]').disabled &&
       document.querySelector('[data-testid="replay-step-p5"]').disabled`,
      5000,
      'forward buttons disabled at serverNow 16:00:00Z'
    );
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:10Z')`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff') === '2026-12-15T15:05:10Z' &&
       document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-available') === 'true'`,
      8000,
      'recovered 15:05:10Z'
    );
    pass('phase4_r5_zero_bar_and_ceiling', '0-bar +1m/+5m monotonic; disabled at serverNow=16:00:00Z; recovered 15:05:10Z');

    // Phase 5: R2 LIVE -> Replay -> LIVE invalidation & coldMissing recovery
    await cfg(py.baseUrl, { live_hm: 'first_live' });
    await cdp.eval(`window.__PULSE_DEBUG__.exitReplay()`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source') === 'firstLive'`,
      8000,
      'R2 coldMissing recovered to firstLive'
    );
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:04:59Z')`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source') === 'historical_missing'`,
      8000,
      'R2 entered replay'
    );
    await cfg(py.baseUrl, { live_hm: 'second_live' });
    await cdp.eval(`window.__PULSE_DEBUG__.exitReplay()`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-source') === 'secondLive' &&
       document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-bucket') === '2026-12-15T15:15:00Z'`,
      8000,
      'R2 Replay->LIVE invalidated old firstLive and fetched secondLive'
    );
    const r2StatusTxt = await cdp.eval(`document.querySelector('[data-testid="gex-rail-status"]')?.textContent || ''`);
    assert.ok(r2StatusTxt.includes('secondLive') && r2StatusTxt.includes('10:15'), `R2 status mismatch: ${r2StatusTxt}`);
    pass('phase5_r2_live_cache_invalidation', `coldMissing->firstLive->Replay->secondLive (${r2StatusTxt.split('\\n')[0]})`);

    // Phase 6: Out-of-order A1 -> B -> A2 (late A1 must NOT overwrite A2)
    await cfg(py.baseUrl, { delay_as_of: '2026-12-15T15:05:10Z', delay_sec: '0.45' });
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:10Z')`);
    await sleep(60);
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:04:59Z')`);
    await sleep(60);
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:11Z')`);
    await sleep(650); // ensure delayed A1 has arrived and been discarded
    const ooo = await cdp.eval(`({
      flowCutoff: document.querySelector('[data-testid="flow-overview-panel"]')?.getAttribute('data-cutoff'),
      gexCutoff: document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-cutoff'),
    })`);
    await cfg(py.baseUrl, { delay_as_of: '', delay_sec: '0' });
    assert.equal(ooo.flowCutoff, '2026-12-15T15:05:11Z');
    assert.equal(ooo.gexCutoff, '2026-12-15T15:05:11Z');
    pass('phase6_out_of_order_aba', 'late A1 discarded; Flow & GEX retained A2=15:05:11Z');

    // Phase 7: R3 REAL React useDrawingController hook races
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T15:05:11Z')`);
    await sleep(120);
    await cfg(py.baseUrl, { clear_drawing_logs: '1', drawing_put_delay: '0', drawing_fail_ids: '' });

    // 7a: Create -> mutate twice -> delete within 50ms (<180ms debounce): NO 404 false alarm, 0 rows
    const c7a = await cdp.eval(`(async () => {
      const dbg = window.__PULSE_DEBUG__;
      const rec = dbg.addDemoFib();
      dbg.updateDrawingPoints(rec.id, [{ time: 1797346800, price: 6900 }, { time: 1797346860, price: 6908 }], true);
      dbg.updateDrawingPoints(rec.id, [{ time: 1797346800, price: 6901 }, { time: 1797346920, price: 6912 }], true);
      await new Promise(r => setTimeout(r, 40));
      dbg.removeDrawingById(rec.id);
      await new Promise(r => setTimeout(r, 320));
      const banner = document.querySelector('[data-testid="drawing-error-banner"]')?.textContent || null;
      const srv = await (await fetch('/api/v2/drawings?ticker=SPX')).json();
      return { id: rec.id, banner, srvCount: srv.drawings.length };
    })()`);
    assert.equal(c7a.banner, null, `7a fast delete must NOT show error banner: ${c7a.banner}`);
    assert.equal(c7a.srvCount, 0);

    // 7b: Delayed in-flight PUT (250ms) + concurrent DELETE -> drains in order, 0 rows (no resurrection)
    await cfg(py.baseUrl, { drawing_put_delay: '0.25' });
    const c7b = await cdp.eval(`(async () => {
      const dbg = window.__PULSE_DEBUG__;
      const rec = dbg.addDemoFib();
      await new Promise(r => setTimeout(r, 240)); // PUT now in flight (takes 250ms)
      dbg.removeDrawingById(rec.id);
      await new Promise(r => setTimeout(r, 550));
      const srv = await (await fetch('/api/v2/drawings?ticker=SPX')).json();
      return { srvCount: srv.drawings.length, localCount: dbg.getDrawings().length };
    })()`);
    await cfg(py.baseUrl, { drawing_put_delay: '0' });
    assert.equal(c7b.srvCount, 0, '7b concurrent delete after in-flight PUT must leave 0 rows');
    assert.equal(c7b.localCount, 0);

    // 7c: Persist A -> delete A -> fail undo(A) with 503 -> create B (succeeds!) -> A error NOT masked by B -> online auto-retry -> reload matches!
    const aId = await cdp.eval(`(async () => {
      const rec = window.__PULSE_DEBUG__.addDemoFib();
      await new Promise(r => setTimeout(r, 320));
      return rec.id;
    })()`);
    let srvA = await (await fetch(`${py.baseUrl}/api/v2/drawings?ticker=SPX`)).json();
    assert.equal(srvA.drawings.length, 1, 'A must be persisted before delete');
    await cdp.eval(`(async () => {
      window.__PULSE_DEBUG__.removeDrawingById('${aId}');
      await new Promise(r => setTimeout(r, 220));
    })()`);
    await cfg(py.baseUrl, { drawing_fail_ids: aId });
    const c7cFail = await cdp.eval(`(async () => {
      const dbg = window.__PULSE_DEBUG__;
      dbg.undoDrawing(); // re-PUTs A -> 503
      await new Promise(r => setTimeout(r, 220));
      const bRec = dbg.addDemoFib(); // PUTs B -> 200 OK
      await new Promise(r => setTimeout(r, 320));
      const banner = document.querySelector('[data-testid="drawing-error-banner"]')?.textContent || '';
      const failed = dbg.getFailedDrawingOps().map(f => f.id);
      return { bId: bRec.id, banner, failed };
    })()`);
    assert.ok(c7cFail.failed.includes(aId), `A failure must remain after B succeeds! failed=${c7cFail.failed}`);
    assert.ok(c7cFail.banner.includes(aId), `banner must still show A: ${c7cFail.banner}`);

    // Now clear fault and dispatch online -> auto-retry persists A, error clears, reload matches both A & B
    await cfg(py.baseUrl, { drawing_fail_ids: '' });
    await cdp.eval(`window.dispatchEvent(new Event('online'))`);
    await cdp.waitFor(
      `!document.querySelector('[data-testid="drawing-error-banner"]') && window.__PULSE_DEBUG__.getFailedDrawingOps().length === 0`,
      5000,
      'R3 online auto-retry cleared failedOps'
    );
    const srvBoth = await (await fetch(`${py.baseUrl}/api/v2/drawings?ticker=SPX`)).json();
    const srvIds = srvBoth.drawings.map((d) => d.id).sort();
    assert.deepEqual(srvIds, [aId, c7cFail.bId].sort(), `server must hold both A and B after recovery: ${srvIds}`);

    // Reload page and confirm drawings reload identically
    await cdp.send('Page.navigate', { url: `${py.baseUrl}/app/` });
    await cdp.waitFor(
      `window.__PULSE_DEBUG__?.getDrawings?.().length === 2`,
      10000,
      'reloaded drawings match server'
    );
    pass('phase7_r3_drawing_hook_races', 'fast delete 0 false 404; in-flight PUT+DELETE=0; B did not mask A error; online retry & reload matched (2/2)');

    // Phase 8: Hygiene + zero legacy /api/volatility + zero HTTP 400 + zero outbound Nightwatch REST
    const mFinal = await getMetrics(py.baseUrl);
    assert.equal(mFinal.outbound_calls, 0, `unexpected outbound Nightwatch REST calls: ${mFinal.outbound_calls}`);
    assert.equal(mFinal.counts['/api/volatility'] || 0, 0, `legacy /api/volatility called ${mFinal.counts['/api/volatility']} times!`);
    assert.equal(mFinal.status_400_count, 0, `unexpected HTTP 400 count: ${mFinal.status_400_count}`);
    const unexpectedConsole = consoleErrors.filter((e) => !e.includes('503') && !e.includes('404'));
    assert.equal(unexpectedConsole.length, 0, `unexpected console errors: ${unexpectedConsole.join(' | ')}`);
    assert.equal(pageErrors.length, 0, `page errors: ${pageErrors.join(' | ')}`);
    assert.equal(externalRequests.length, 0, `external requests: ${externalRequests.join(' | ')}`);
    pass('phase8_hygiene', `0 page errors, 0 external reqs, 0 outbound REST, 0 /api/volatility, 0 HTTP 400, v2_vol=${mFinal.counts['/api/v2/volatility'] || 0}`);

    console.log('\nALL REAL V2 HTTP BROWSER E2E CHECKS (R1-R5) PASSED.');
  } finally {
    cdp.close();
    await fetch(`${chrome.debugBase}/json/close/${target.id}`, { method: 'PUT' }).catch(() => {});
    await chrome.close();
    await py.stop();
  }
}

main().catch((err) => {
  console.error('FAIL:', err && err.stack ? err.stack : err);
  process.exit(1);
});
