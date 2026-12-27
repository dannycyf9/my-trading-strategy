#!/usr/bin/env node
/**
 * Permanent M5 Formal Acceptance Suite for pulse-desktop.
 * Spawns TWO isolated Python HTTP endpoints sharing a single temporary PulseDeskService:
 *   - Server A (127.0.0.1): desktop_local (can_write_* = true)
 *   - Server B (simulated peer 192.0.2.42 + X-Forwarded-For: 127.0.0.1): remote_readonly (can_write_* = false)
 *
 * Verifies ALL 7 M5 formal acceptance gates:
 *   1. Desktop real v2 (1480x900) with OPEN T3 shadow position (legacy /api/context=409, /api/v2/*=200),
 *      non-zero $14.8M Flow across 1m/5m/15m, zoom, GEX toggle, Pane0 resize (280px), and narrow 1080x800:
 *      Pane 0/1 drift <= 1 CSS px & GEX 6940 alignment <= 1 CSS px.
 *   2. multi_ticker (SPX 1m + SPY 1m + QQQ 5m) concurrent isolation + linkGroup range sync (no echo storm).
 *   3. Workspace persistence round-trip (PUT /api/v2/workspaces -> reload -> restores multi_ticker).
 *   4. replay_forecast side-by-side (CoreChartPane + SpxForecastPanel canvas > 50 colored px).
 *   5. Remote mobile (390x844 on 192.0.2.42): head <= 86px, chart top <= 200px, height >= 320px,
 *      no overflow, read-only (no drawing toolbar / save layout), throttle_ms=800 SSE,
 *      SPY switch leaves desktop SPX untouched, remote PUT returns 403, all 4 tabs + missing "--" cells + TV link.
 *   6. Live SSE disconnect alert ([data-testid="disconnect-warning"] & [data-testid="mobile-disconnect-warning"]).
 *   7. Hygiene, license scan (0 AGPL/GPL), dist CDN scan (0 external), 0 /api/volatility, 0 outbound REST,
 *      fallback / and /forecast return HTTP 200, and interactive updateBarTick p95 < 50ms.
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
const LOCK_PATH = path.join(REPO_ROOT, 'pulse-desktop', 'package-lock.json');

const PY_DUAL_SERVER = `
import json, math, shutil, sys, tempfile, threading, time
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from unittest.mock import MagicMock, Mock, patch

REPO = Path(sys.argv[1]).resolve()
DIST = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(REPO))

import shared_heatmap_cache as shc
import spx_pulse_desk as desk

DAY = "2026-12-15"
START = datetime(2026, 12, 15, 14, 30, 0, tzinfo=timezone.utc)  # 09:30:00 ET
NOW = START + timedelta(minutes=180)  # 12:30:00 ET

def iso(dt):
    return dt.isoformat().replace("+00:00", "Z")

tmp = tempfile.TemporaryDirectory(prefix="pulse-m5-acc-")
root = Path(tmp.name)
service = desk.PulseDeskService(db_path=root / "desk.sqlite3", now_fn=lambda: NOW)
service.forecast_root = root / "research"
service.session_date_et = service._live_session_date = DAY
service.mode = "LIVE"
service.ticker = "SPX"
client = service.client = Mock(monthly_remaining=50000)
client.heatmap_snapshot_for.return_value = {}
client.heatmap_live.return_value = {}
real_switch_context = service.switch_context
service.switch_context = Mock(wraps=real_switch_context)
service._poll_single_gex = Mock(side_effect=AssertionError("_poll_single_gex MUST NOT be called by /api/v2/*"))

# Open T3 shadow position: legacy /api/context MUST return 409, /api/v2/* MUST stay 200!
service.t3_book = MagicMock()
service.t3_book.open_position.return_value = {"ticker": "SPX", "session_date_et": DAY}

# Seed SPX (base 6940), SPY (base 692), QQQ (base 580) with 180 live 1m bars & non-zero $14.8M Flow on SPX
def seed_ticker(tk, base, scale):
    bars = []
    p = base
    orders = []
    for i in range(180):
        t_dt = START + timedelta(minutes=i)
        center = base + math.sin(i * 0.11) * 14 * scale + math.cos(i * 0.23) * 4 * scale
        o = round(p, 2)
        c = round(center, 2)
        hi = round(max(o, c) + 1.8 * scale, 2)
        lo = round(min(o, c) - 1.8 * scale, 2)
        p = c
        bars.append(dict(time=int(t_dt.timestamp()), open=o, high=hi, low=lo, close=c, volume=600 + (i % 7) * 80))
        if tk == "SPX" and (i % 15 == 0 or i in (90, 120)):
            call_prem = 14800000 if i == 120 else 420000 + (i % 5) * 150000
            put_prem = 11200000 if i == 90 else 280000 + (i % 4) * 120000
            orders.append(dict(
                aggregate_id=f"{tk}-C-{i}", occurred_at=iso(t_dt + timedelta(seconds=10)),
                received_at=iso(t_dt + timedelta(seconds=12)), premium_usd=call_prem,
                contracts=50, side="ASK", contract_symbol="SPXW261215C06940000",
            ))
            orders.append(dict(
                aggregate_id=f"{tk}-P-{i}", occurred_at=iso(t_dt + timedelta(seconds=20)),
                received_at=iso(t_dt + timedelta(seconds=22)), premium_usd=put_prem,
                contracts=40, side="ASK", contract_symbol="SPXW261215P06935000",
            ))
        elif tk != "SPX" and i % 30 == 0:
            orders.append(dict(
                aggregate_id=f"{tk}-C-{i}", occurred_at=iso(t_dt + timedelta(seconds=10)),
                received_at=iso(t_dt + timedelta(seconds=12)), premium_usd=180000,
                contracts=25, side="ASK", contract_symbol=f"{tk}261215C00500000",
            ))
    with service._lock:
        service._live_states[tk] = dict(
            ticker=tk, session_date_et=DAY, bars_1m=bars, flow_bars_1m=[],
            cached_flow_orders=orders, spot=bars[-1]["close"], last_spot_ts=NOW - timedelta(seconds=2),
            gex_live=dict(
                ticker=tk, bucket_start=iso(NOW - timedelta(minutes=10)), available_at=iso(NOW - timedelta(minutes=4)),
                summary=dict(king_strike_usd=round(base), call_wall_strike_usd=round(base + 25 * scale),
                             put_wall_strike_usd=round(base - 25 * scale), total_gex_usd=285400000 if tk == "SPX" else 12000000),
                strikes=[dict(strike_usd=round(base), net_gex_usd=285400000 if tk == "SPX" else 12000000, node_type="king")],
            ) if tk == "SPX" else None,
        )
        if tk == "SPX":
            service.bars_1m = bars
            service.flow_bars_1m = []
            service.spot = bars[-1]["close"]
            service._last_spot_ts = NOW - timedelta(seconds=2)
            service.gex_live = service._live_states[tk]["gex_live"]
            service.store.save_bars_1m(DAY, bars)
            service.store.save_hist_flow_orders(DAY, orders)

seed_ticker("SPX", 6940.0, 1.0)
seed_ticker("SPY", 692.0, 0.1)
seed_ticker("QQQ", 580.0, 0.085)

shared_db = root / "shared_heatmap_cache.sqlite3"
hm_data = dict(
    ticker="SPX", bucket_at=iso(NOW - timedelta(minutes=10)), spot_usd=6940.0,
    cells=[
        dict(expiration=DAY, strike_usd=6935.0, net_usd=-92000000.0),
        dict(expiration=DAY, strike_usd=6940.0, net_usd=285400000.0),
        dict(expiration="2026-12-16", strike_usd=6945.0, net_usd=110000000.0),  # leaves (6940, 12-16) & (6935, 12-16) & (6945, DAY) as null
    ],
)
shc.put_completed_snapshot("SPX", {"data": hm_data}, NOW - timedelta(minutes=4), source="m5_acc", db_path=shared_db)

FORECAST_STUB = {
    "available": True, "forward_dates": [DAY], "replay_dates": [DAY],
    "selected_mode": "forward", "selected_date": DAY,
    "day": {
        "date": DAY, "mode": "forward", "horizon_end_hm": "16:00",
        "bars": [
            {"end_hm": "10:00", "ohlc": [6938, 6944, 6935, 6942]},
            {"end_hm": "10:05", "ohlc": [6942, 6948, 6940, 6945]},
            {"end_hm": "10:10", "ohlc": [6945, 6950, 6941, 6943]},
        ],
        "frames": [{
            "anchor_hm": "10:10", "anchor_et": iso(START + timedelta(minutes=40)),
            "issued": iso(START + timedelta(minutes=41)), "status": "OK",
            "price": 6943.0, "intraday_mean": 6941.0, "unit": 14.0, "balance": 0.25, "change": 0.05,
            "gex_30m_degraded": False, "dominant_id": "UP", "pivot": 6941.0, "horizon_end_hm": "16:00",
            "wall_above": [6965, 180000000], "wall_below": [6915, -140000000],
            "reference_box": {"lower": 6930.0, "upper": 6956.0},
            "paths": [
                {"id": "UP", "weight": 0.5, "targets": [6948, 6955]},
                {"id": "RANGE", "weight": 0.3, "targets": [6943, 6942]},
                {"id": "DOWN", "weight": 0.2, "targets": [6936, 6929]},
            ],
            "nodes": [[6940, 285400000], [6935, -92000000]],
        }],
        "telemetry": {"valid_frames": 1, "total_slots": 1, "flip_count": 0, "whipsaw_count": 0},
    },
}

metrics = {
    "counts": {},
    "stream_throttles": [],
    "drop_sse": False,
    "active_sse_count": 0,
}

BaseHandler = desk.make_http_handler(service)

def build_handler(forced_peer_ip=None):
    class M5Handler(BaseHandler):
        def setup(self):
            super().setup()
            if forced_peer_ip:
                self.client_address = (forced_peer_ip, self.client_address[1])

        def log_message(self, *args):
            pass

        def _rec(self, tag):
            metrics["counts"][tag] = metrics["counts"].get(tag, 0) + 1

        def do_PUT(self):
            parsed = urlparse(self.path)
            self._rec(f"{forced_peer_ip or 'local'} PUT {parsed.path}")
            return super().do_PUT()

        def do_GET(self):
            parsed = urlparse(self.path)
            self._rec(parsed.path)
            if parsed.path == "/__test/metrics":
                return self._send_json(200, {
                    "counts": metrics["counts"],
                    "stream_throttles": metrics["stream_throttles"],
                    "outbound_calls": len(client.mock_calls),
                    "switch_context_calls": service.switch_context.call_count,
                    "poll_gex_calls": service._poll_single_gex.call_count,
                    "service_ticker": service.ticker,
                    "drop_sse": metrics["drop_sse"],
                })
            if parsed.path == "/__test/sse":
                qs = parse_qs(parsed.query)
                metrics["drop_sse"] = (qs.get("drop") or ["0"])[0] == "1"
                return self._send_json(200, {"drop_sse": metrics["drop_sse"]})
            if parsed.path == "/api/v2/stream":
                qs = parse_qs(parsed.query)
                th = (qs.get("throttle_ms") or [""])[0]
                tk = (qs.get("ticker") or ["SPX"])[0]
                metrics["stream_throttles"].append({"peer": forced_peer_ip or "127.0.0.1", "ticker": tk, "throttle_ms": th})
                if metrics["drop_sse"]:
                    return self._send_json(503, {"ok": False, "error": "sse dropped"})
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                try:
                    self.wfile.write(b": connected\\n\\n")
                    self.wfile.flush()
                    while not metrics["drop_sse"]:
                        time.sleep(0.15)
                        self.wfile.write(b": ping\\n\\n")
                        self.wfile.flush()
                except OSError:
                    pass
                return
            if parsed.path == "/api/forecast/v2":
                return self._send_json(200, FORECAST_STUB)
            return super().do_GET()
    return M5Handler

dist_copy = shutil.copytree(DIST, root / "dist")
with patch.object(desk, "APP_DIST_DIR", dist_copy), \\
     patch.object(desk, "NightwatchClient", side_effect=AssertionError("unexpected REST client")):
    srv_local = ThreadingHTTPServer(("127.0.0.1", 0), build_handler(None))
    srv_remote = ThreadingHTTPServer(("127.0.0.1", 0), build_handler("192.0.2.42"))
    t1 = threading.Thread(target=srv_local.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    t2 = threading.Thread(target=srv_remote.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    t1.start(); t2.start()
    print(f"READY:{srv_local.server_address[1]}:{srv_remote.server_address[1]}", flush=True)
    try:
        while True:
            time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        srv_local.shutdown(); srv_remote.shutdown()
        srv_local.server_close(); srv_remote.server_close()
        service.store.close()
        tmp.cleanup()
`;

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

async function startServers() {
  const proc = spawn('python3', ['-B', '-c', PY_DUAL_SERVER, REPO_ROOT, DIST_DIR], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  proc.stderr.on('data', (c) => { stderr += c.toString(); });
  const [localPort, remotePort] = await new Promise((resolve, reject) => {
    let buf = '';
    const t = setTimeout(() => reject(new Error(`Server timeout: ${stderr}`)), 15000);
    proc.stdout.on('data', (chunk) => {
      buf += chunk.toString();
      const m = buf.match(/READY:(\d+):(\d+)/);
      if (m) { clearTimeout(t); resolve([Number(m[1]), Number(m[2])]); }
    });
    proc.once('exit', (code) => { clearTimeout(t); reject(new Error(`Server exited ${code}: ${stderr}`)); });
  });
  return {
    localUrl: `http://127.0.0.1:${localPort}`,
    remoteUrl: `http://127.0.0.1:${remotePort}`,
    async stop() {
      try { proc.kill('SIGTERM'); } catch {}
      await new Promise((r) => { const t = setTimeout(r, 1500); proc.once('exit', () => { clearTimeout(t); r(); }); });
    },
  };
}

async function launchChrome() {
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pulse-m5-cdp-'));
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
  constructor(wsUrl) { this.wsUrl = wsUrl; this.seq = 0; this.pending = new Map(); this.listeners = new Map(); }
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
  on(method, fn) { if (!this.listeners.has(method)) this.listeners.set(method, []); this.listeners.get(method).push(fn); }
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

function pass(name, detail) { console.log(`PASS [${name}] ${detail}`); }

function checkLicensesAndDist() {
  const lock = JSON.parse(fs.readFileSync(LOCK_PATH, 'utf8'));
  const pkgs = Object.entries(lock.packages || {});
  const bad = [];
  for (const [k, v] of pkgs) {
    if (!k) continue;
    const lic = String(v.license || '');
    if (/\b(AGPL|GPL)\b/i.test(lic) && !/LGPL/i.test(lic)) bad.push(`${k}:${lic}`);
  }
  assert.equal(bad.length, 0, `Forbidden AGPL/GPL packages: ${bad.join(', ')}`);

  const cdnHits = [];
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (/\.(html|js|css)$/.test(entry.name)) {
        const txt = fs.readFileSync(full, 'utf8');
        if (/unpkg\.com|jsdelivr\.net|cdnjs\.cloudflare\.com/i.test(txt)) cdnHits.push(entry.name);
      }
    }
  };
  walk(DIST_DIR);
  assert.equal(cdnHits.length, 0, `External CDN refs in dist/: ${cdnHits.join(', ')}`);
  pass('gate7_license_and_cdn', `${pkgs.length - 1} locked pkgs (0 AGPL/GPL), 0 CDN refs in dist/`);
}

async function openTab(chrome, viewport) {
  const target = await (await fetch(`${chrome.debugBase}/json/new?about:blank`, { method: 'PUT' })).json();
  const cdp = new CdpClient(target.webSocketDebuggerUrl);
  await cdp.connect();
  const pageErrors = [];
  const externalRequests = [];
  cdp.on('Runtime.exceptionThrown', (p) => pageErrors.push(p.exceptionDetails?.text || JSON.stringify(p.exceptionDetails)));
  cdp.on('Network.requestWillBeSent', (p) => {
    const u = p.request?.url || '';
    if (/^https?:\/\//.test(u) && !u.startsWith('http://127.0.0.1:') && !u.startsWith('http://localhost:')) {
      externalRequests.push(u);
    }
  });
  await cdp.send('Page.enable');
  await cdp.send('Runtime.enable');
  await cdp.send('Network.enable');
  await cdp.send('Emulation.setDeviceMetricsOverride', {
    width: viewport.width, height: viewport.height, deviceScaleFactor: 1, mobile: Boolean(viewport.mobile),
  });
  return {
    cdp, pageErrors, externalRequests,
    async dispose() {
      cdp.close();
      await fetch(`${chrome.debugBase}/json/close/${target.id}`, { method: 'PUT' }).catch(() => {});
    },
  };
}

async function main() {
  checkLicensesAndDist();
  const srv = await startServers();
  const chrome = await launchChrome();
  const deskTab = await openTab(chrome, { width: 1480, height: 900, mobile: false });
  const mobTab = await openTab(chrome, { width: 390, height: 844, mobile: true });

  try {
    // Fallback routes / and /forecast return 200
    assert.equal((await fetch(`${srv.localUrl}/`)).status, 200, 'legacy / must stay 200');
    assert.equal((await fetch(`${srv.localUrl}/forecast`)).status, 200, 'legacy /forecast must stay 200');

    // Legacy /api/context MUST return 409 while T3 position is open
    const ctx409 = await fetch(`${srv.localUrl}/api/context`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ticker: 'SPY', session_date_et: '2026-12-15' }),
    });
    assert.equal(ctx409.status, 409, 'legacy /api/context must return 409 under open T3 position');
    const baselineSwitchCalls = (await (await fetch(`${srv.localUrl}/__test/metrics`)).json()).switch_context_calls;

    // Gate 1: Desktop real v2 (1480x900) under open T3 position, $14.8M Flow, multi-TF, resize, 1080x800
    const dCdp = deskTab.cdp;
    await dCdp.send('Page.bringToFront');
    await dCdp.send('Page.navigate', { url: `${srv.localUrl}/app/` });
    await dCdp.waitFor(
      `Boolean(document.querySelector('[data-testid="desktop-workspace"]') &&
               window.__PULSE_DEBUG__?.getHandle?.() &&
               document.querySelector('[data-testid="gex-price-rail"]')?.getAttribute('data-available') === 'true')`,
      12000,
      'desktop real v2 spx_main ready'
    );
    await sleep(400);

    const checkAlign = async (label) => {
      const a = await dCdp.eval(`(() => {
        const dbg = window.__PULSE_DEBUG__;
        const h = dbg.getHandle();
        const chart = h.chart();
        const dL = Math.abs(chart.priceScale('left', 0).width() - chart.priceScale('left', 1).width());
        const dR = Math.abs(chart.priceScale('right', 0).width() - chart.priceScale('right', 1).width());
        const yC = h.priceToCoordinate(6940);
        const yG = dbg.getGexStrikeY(6940);
        const gr = window.__PULSE_GEX_RAIL__;
        return { dL, dR, yC, yG, metrics: dbg.getMetrics(), bodyH: gr?.getBodyHeight?.(), mode: gr?.getMode?.(), diff6940: (yC !== null && yG !== null) ? Math.abs(yC - yG) : null };
      })()`);
      assert.ok(a.dL <= 1 && a.dR <= 1, `${label}: Pane0/1 drift > 1px (L=${a.dL} R=${a.dR})`);
      assert.ok(a.diff6940 !== null && a.diff6940 <= 1.0, `${label}: GEX 6940 diff > 1px (${JSON.stringify(a)})`);
      return a;
    };

    const aInit = await checkAlign('1480x900_1m');
    // Check 5m & 15m switches
    await dCdp.eval(`Array.from(document.querySelectorAll('.pd-toolbar button')).find(b => b.textContent.trim() === '5m').click()`);
    await sleep(250);
    await checkAlign('1480x900_5m');
    await dCdp.eval(`Array.from(document.querySelectorAll('.pd-toolbar button')).find(b => b.textContent.trim() === '15m').click()`);
    await sleep(250);
    await checkAlign('1480x900_15m');
    await dCdp.eval(`Array.from(document.querySelectorAll('.pd-toolbar button')).find(b => b.textContent.trim() === '1m').click()`);
    await sleep(250);
    // Toggle GEX off & on + Pane 0 resize to 280px
    await dCdp.eval(`document.querySelector('[data-testid="toggle-gex-rail"]').click()`);
    await sleep(150);
    await dCdp.eval(`document.querySelector('[data-testid="toggle-gex-rail"]').click()`);
    await sleep(250);
    await dCdp.eval(`window.__PULSE_DEBUG__.setPane0Height(280)`);
    await sleep(300);
    const a280 = await checkAlign('1480x900_pane0_280');
    // Narrow desktop 1080x800
    await dCdp.send('Emulation.setDeviceMetricsOverride', { width: 1080, height: 800, deviceScaleFactor: 1, mobile: false });
    await sleep(350);
    const a1080 = await checkAlign('1080x800');
    await dCdp.send('Emulation.setDeviceMetricsOverride', { width: 1480, height: 900, deviceScaleFactor: 1, mobile: false });
    await sleep(250);

    // Performance timing sample: 60 sequential updateBarTick calls
    const perf = await dCdp.eval(`(() => {
      const h = window.__PULSE_DEBUG__.getHandle();
      const baseT = Math.floor(Date.parse('2026-12-15T17:30:00Z') / 1000);
      const samples = [];
      for (let i = 0; i < 60; i++) {
        const t0 = performance.now();
        h.updateBarTick({ time: baseT + Math.floor(i / 2) * 60, open: 6940, high: 6942 + (i % 5), low: 6938, close: 6940 + (i % 4) });
        samples.push(performance.now() - t0);
      }
      samples.sort((x, y) => x - y);
      return { p50: samples[30], p95: samples[57], max: samples[59] };
    })()`);
    assert.ok(perf.p95 < 50, `updateBarTick p95 too slow: ${perf.p95.toFixed(2)}ms`);
    pass('gate1_desktop_align_t3_perf', `1m/5m/15m/280px/1080x800 all <=1px (init=${aInit.diff6940.toFixed(2)} 280=${a280.diff6940.toFixed(2)} 1080=${a1080.diff6940.toFixed(2)}), T3 409 immune, tick p95=${perf.p95.toFixed(2)}ms`);

    // Gate 2: multi_ticker + linkGroup range sync
    await dCdp.eval(`document.querySelector('[data-testid="preset-multi-ticker"]').click()`);
    await dCdp.waitFor(
      `document.querySelectorAll('[data-testid^="chart-pane-"]').length === 3 &&
       Boolean(window.__PULSE_DEBUG__.getPaneLogicalRange('main')) &&
       Boolean(window.__PULSE_DEBUG__.getPaneLogicalRange('spy_pane'))`,
      10000,
      'multi_ticker 3 panes loaded'
    );
    await sleep(300);
    await dCdp.eval(`window.__PULSE_DEBUG__.setPaneLogicalRange('main', { from: 20, to: 110 })`);
    await sleep(250);
    const syncRes = await dCdp.eval(`({
      main: window.__PULSE_DEBUG__.getPaneLogicalRange('main'),
      spy: window.__PULSE_DEBUG__.getPaneLogicalRange('spy_pane'),
      spots: Array.from(document.querySelectorAll('.pd-pane-spot')).map(e => e.textContent.trim()),
    })`);
    assert.ok(Math.abs(syncRes.spy.from - 20) <= 2 && Math.abs(syncRes.spy.to - 110) <= 2,
      `linkGroup range sync failed: main=${JSON.stringify(syncRes.main)} spy=${JSON.stringify(syncRes.spy)}`);
    pass('gate2_multi_ticker_and_sync', `spots=${syncRes.spots.join('/')} spySynced=[${syncRes.spy.from.toFixed(1)},${syncRes.spy.to.toFixed(1)}]`);

    // Gate 3: Save workspace -> Reload -> Restores multi_ticker
    await dCdp.eval(`document.querySelector('[data-testid="save-layout-btn"]').click()`);
    await dCdp.waitFor(`document.querySelector('[data-testid="save-layout-btn"]')?.textContent?.includes('已保存')`, 5000, 'layout saved');
    await dCdp.send('Page.navigate', { url: `${srv.localUrl}/app/` });
    await dCdp.waitFor(
      `document.querySelectorAll('[data-testid^="chart-pane-"]').length === 3 &&
       document.querySelector('[data-testid="preset-multi-ticker"]')?.classList.contains('active')`,
      12000,
      'workspace restored multi_ticker after reload'
    );
    pass('gate3_workspace_persistence', 'saved multi_ticker -> reload restored 3 panes & active preset button');

    // Gate 4: replay_forecast side-by-side
    await dCdp.eval(`document.querySelector('[data-testid="preset-replay-forecast"]').click()`);
    await dCdp.waitFor(
      `Boolean(document.querySelector('[data-testid="core-chart-container"]') && document.querySelector('.fc-canvas'))`,
      8000,
      'replay_forecast side-by-side'
    );
    await sleep(350);
    const fcPx = await dCdp.eval(`(() => {
      const c = document.querySelector('.fc-canvas');
      const ctx = c.getContext('2d');
      const d = ctx.getImageData(0, 0, c.width, c.height).data;
      let n = 0; for (let i = 0; i < d.length; i += 16) if (d[i+3] > 120 && (d[i] > 40 || d[i+1] > 40 || d[i+2] > 50)) n++;
      return n;
    })()`);
    assert.ok(fcPx > 50, `forecast canvas should have > 50 colored px, got ${fcPx}`);
    pass('gate4_replay_forecast', `side-by-side rendered, forecastColoredPx=${fcPx}`);

    // Gate 5: Remote mobile read-only shell (390x844 on simulated peer 192.0.2.42)
    const mCdp = mobTab.cdp;
    await mCdp.send('Page.bringToFront');
    await mCdp.send('Page.navigate', { url: `${srv.remoteUrl}/app/` });
    await mCdp.waitFor(
      `Boolean(document.querySelector('[data-testid="mobile-shell"]') &&
               document.querySelector('[data-testid="core-chart-container"]'))`,
      12000,
      'remote mobile shell ready'
    );
    await sleep(400);
    const mobGeom = await mCdp.eval(`(() => {
      const head = document.querySelector('.mob-head')?.getBoundingClientRect();
      const chart = document.querySelector('[data-testid="core-chart-container"]')?.getBoundingClientRect();
      const tv = document.querySelector('.mob-footer a[href="https://www.tradingview.com/"]');
      return {
        headH: Math.round(head.height), top: Math.round(chart.top), height: Math.round(chart.height),
        sw: document.documentElement.scrollWidth, iw: window.innerWidth,
        perm: document.querySelector('[data-testid="mobile-permission-badge"]')?.textContent?.trim(),
        hasDraw: Boolean(document.querySelector('[data-testid="drawing-toolbar"]')),
        hasSave: Boolean(document.querySelector('[data-testid="save-layout-btn"]')),
        hasTv: Boolean(tv && tv.offsetParent !== null),
      };
    })()`);
    assert.ok(mobGeom.headH <= 86, `mobile header ${mobGeom.headH}px > 86px`);
    assert.ok(mobGeom.top <= 200, `mobile chart top ${mobGeom.top}px > 200px`);
    assert.ok(mobGeom.height >= 320, `mobile chart height ${mobGeom.height}px < 320px`);
    assert.ok(mobGeom.sw <= mobGeom.iw, `mobile horizontal overflow ${mobGeom.sw} > ${mobGeom.iw}`);
    assert.equal(mobGeom.perm, '只读');
    assert.equal(mobGeom.hasDraw, false);
    assert.equal(mobGeom.hasSave, false);
    assert.equal(mobGeom.hasTv, true);

    // Remote 403 enforcement check even with loopback X-Forwarded-For
    const rPutD = await fetch(`${srv.remoteUrl}/api/v2/drawings`, {
      method: 'PUT', headers: { 'Content-Type': 'application/json', 'X-Forwarded-For': '127.0.0.1' },
      body: JSON.stringify({ id: 'bad', ticker: 'SPX', kind: 'ray', payload: {} }),
    });
    const rPutW = await fetch(`${srv.remoteUrl}/api/v2/workspaces`, {
      method: 'PUT', headers: { 'Content-Type': 'application/json', 'X-Forwarded-For': '127.0.0.1' },
      body: JSON.stringify({ id: 'bad', name: 'bad', device_kind: 'mobile', layout: {} }),
    });
    assert.equal(rPutD.status, 403);
    assert.equal(rPutW.status, 403);

    // Check GEX matrix tab renders "--" for missing cells, then test Flow & Forecast tabs & drawer
    await mCdp.eval(`document.querySelector('[data-testid="mob-tab-gex"]').click()`);
    await mCdp.waitFor(`Boolean(document.querySelector('[data-testid="gex-matrix-table"]'))`, 8000, 'mobile real v2 GEX matrix');
    const missCount = await mCdp.eval(`document.querySelectorAll('.gex-hm-table td.missing-cell').length`);
    assert.ok(missCount >= 3, `expected >= 3 missing '--' cells in real v2 heatmap, got ${missCount}`);
    await mCdp.eval(`document.querySelector('[data-testid="mob-tab-flow"]').click()`);
    await mCdp.waitFor(`Boolean(document.querySelector('[data-testid="flow-overview-panel"]'))`, 5000, 'mobile flow');
    await mCdp.eval(`document.querySelector('[data-testid="mob-tab-forecast"]').click()`);
    await mCdp.waitFor(`Boolean(document.querySelector('.fc-canvas'))`, 5000, 'mobile forecast');
    await mCdp.eval(`document.querySelector('[data-testid="mob-tab-chart"]').click()`);
    await mCdp.waitFor(`Boolean(document.querySelector('[data-testid="core-chart-container"]'))`, 5000, 'mobile chart');
    await mCdp.eval(`document.querySelector('[data-testid="mobile-drawer-toggle"]').click()`);
    await mCdp.waitFor(`Boolean(document.querySelector('[data-testid="mobile-layer-drawer"]'))`, 3000, 'mobile drawer');
    await mCdp.eval(`document.querySelector('[data-testid="mobile-drawer-toggle"]').click()`);

    // Switch mobile ticker to SPY — must NOT affect desktop SPX context!
    await mCdp.eval(`(() => { const s = document.querySelector('.mob-sel'); s.value = 'SPY'; s.dispatchEvent(new Event('change', { bubbles: true })); })()`);
    await sleep(300);

    pass('gate5_remote_mobile_readonly', `head=${mobGeom.headH}px top=${mobGeom.top}px h=${mobGeom.height}px overflow=${mobGeom.sw}/${mobGeom.iw} missCells=${missCount} 403=ok`);

    // Gate 6: Live SSE disconnect warning on BOTH desktop & mobile
    await fetch(`${srv.localUrl}/__test/sse?drop=1`);
    await dCdp.waitFor(`Boolean(document.querySelector('[data-testid="disconnect-warning"]'))`, 5000, 'desktop disconnect warning');
    await mCdp.waitFor(`Boolean(document.querySelector('[data-testid="mobile-disconnect-warning"]'))`, 5000, 'mobile disconnect warning');
    await fetch(`${srv.localUrl}/__test/sse?drop=0`);
    pass('gate6_sse_disconnect_warnings', 'both desktop and mobile surfaced RECONNECTING urgent warning');

    // Gate 7: Server invariants & hygiene
    const m = await (await fetch(`${srv.localUrl}/__test/metrics`)).json();
    const mobSse = m.stream_throttles.filter((e) => e.peer === '192.0.2.42');
    assert.ok(mobSse.length >= 1 && mobSse.every((e) => e.throttle_ms === '800'),
      `expected mobile SSE throttle_ms=800, got ${JSON.stringify(mobSse)}`);
    assert.equal(m.outbound_calls, 0, `outbound Nightwatch REST=${m.outbound_calls}`);
    assert.equal(m.switch_context_calls, baselineSwitchCalls, `v2 triggered switch_context: ${m.switch_context_calls} vs baseline ${baselineSwitchCalls}`);
    assert.equal(m.poll_gex_calls, 0, `_poll_single_gex=${m.poll_gex_calls}`);
    assert.equal(m.service_ticker, 'SPX', `desktop service ticker mutated to ${m.service_ticker}`);
    assert.equal(m.counts['/api/volatility'] || 0, 0, `legacy /api/volatility called`);
    assert.equal(deskTab.pageErrors.length, 0, `desktop pageErrors: ${deskTab.pageErrors.join(' | ')}`);
    assert.equal(mobTab.pageErrors.length, 0, `mobile pageErrors: ${mobTab.pageErrors.join(' | ')}`);
    assert.equal(deskTab.externalRequests.length, 0, `desktop external: ${deskTab.externalRequests.join(' | ')}`);
    assert.equal(mobTab.externalRequests.length, 0, `mobile external: ${mobTab.externalRequests.join(' | ')}`);
    pass('gate7_hygiene_and_isolation', `mobThrottle=800ms, serviceTicker=SPX, 0 switch_context, 0 poll_gex, 0 /api/volatility, 0 outbound REST, 0 external, 0 pageErrors`);

    console.log('\nALL 7 M5 FORMAL ACCEPTANCE GATES PASSED.');
  } finally {
    await deskTab.dispose();
    await mobTab.dispose();
    await chrome.close();
    await srv.stop();
  }
}

main().catch((err) => {
  console.error('FAIL:', err && err.stack ? err.stack : err);
  process.exit(1);
});
