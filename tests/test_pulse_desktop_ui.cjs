#!/usr/bin/env node
/**
 * Permanent offline Chrome CDP regression suite for pulse-desktop (M5).
 * Serves pulse-desktop/dist/ locally with ?mock=1 and verifies:
 *   1. Desktop 1480x900 (spx_main): 0 errors, 0 external requests, Pane0/1 0.00px drift,
 *      GEX 6940 alignment <= 1px before & after setPane0Height(280), 7-level Fib,
 *      unified as_of replay sync, TradingView attribution link.
 *   2. Desktop multi_ticker: >= 3 simultaneous chart panes (SPX, SPY, QQQ).
 *   3. Desktop replay_forecast: CoreChartPane and SpxForecastPanel canvas visible simultaneously.
 *   4. Mobile 390x844: auto-switches to mobile-shell, chart top <= 200px, height >= 320px,
 *      no horizontal overflow, 4 tabs work, drawing toolbar hidden (D3 read-only),
 *      TradingView attribution link visible.
 */
'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');

const CHROME_PATH = process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const DIST_DIR = path.resolve(__dirname, '..', 'pulse-desktop', 'dist');

const MIME_MAP = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.woff2': 'font/woff2',
  '.txt': 'text/plain; charset=utf-8',
};

function startStaticServer(rootDir) {
  return new Promise((resolve, reject) => {
    const server = http.createServer((req, res) => {
      const reqUrl = (req.url || '/').split('?')[0];
      let rel = reqUrl === '/' ? 'index.html' : reqUrl.replace(/^\/+/, '');
      const fullPath = path.resolve(rootDir, rel);
      if (!fullPath.startsWith(rootDir + path.sep) && fullPath !== path.join(rootDir, 'index.html')) {
        res.writeHead(403);
        res.end('Forbidden');
        return;
      }
      if (fs.existsSync(fullPath) && fs.statSync(fullPath).isFile()) {
        const ext = path.extname(fullPath).toLowerCase();
        res.writeHead(200, { 'Content-Type': MIME_MAP[ext] || 'application/octet-stream', 'Cache-Control': 'no-store' });
        fs.createReadStream(fullPath).pipe(res);
      } else {
        const indexPath = path.join(rootDir, 'index.html');
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
        fs.createReadStream(indexPath).pipe(res);
      }
    });
    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      resolve({ server, port: addr.port, baseUrl: `http://127.0.0.1:${addr.port}` });
    });
  });
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function launchChrome() {
  if (!fs.existsSync(CHROME_PATH)) {
    throw new Error(`Chrome binary not found at ${CHROME_PATH}`);
  }
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pulse-cdp-'));
  const proc = spawn(
    CHROME_PATH,
    [
      '--headless=new',
      '--disable-gpu',
      '--no-sandbox',
      '--no-first-run',
      '--no-default-browser-check',
      '--disable-background-networking',
      '--disable-extensions',
      `--user-data-dir=${userDataDir}`,
      '--remote-debugging-port=0',
      'about:blank',
    ],
    { stdio: ['ignore', 'ignore', 'pipe'] }
  );

  const wsUrl = await new Promise((resolve, reject) => {
    let buf = '';
    const timer = setTimeout(() => reject(new Error('Timed out waiting for Chrome DevTools WS URL')), 15000);
    proc.stderr.on('data', (chunk) => {
      buf += chunk.toString();
      const m = buf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) {
        clearTimeout(timer);
        resolve(m[1]);
      }
    });
    proc.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`Chrome exited early with code ${code}: ${buf}`));
    });
  });

  const debugBase = wsUrl.replace(/^ws:/, 'http:').replace(/\/devtools\/browser\/.*$/, '');
  return {
    proc,
    userDataDir,
    debugBase,
    async close() {
      try {
        proc.kill('SIGTERM');
      } catch {
        // ignore
      }
      await new Promise((resolve) => {
        const t = setTimeout(resolve, 1200);
        proc.once('exit', () => {
          clearTimeout(t);
          resolve();
        });
      });
      await sleep(200);
      try {
        fs.rmSync(userDataDir, { recursive: true, force: true });
      } catch {
        // ignore cleanup race
      }
    },
  };
}

class CdpClient {
  constructor(wsUrl) {
    this.wsUrl = wsUrl;
    this.seq = 0;
    this.pending = new Map();
    this.listeners = new Map();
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
    const res = await this.send('Runtime.evaluate', {
      expression,
      returnByValue: true,
      awaitPromise: true,
    });
    if (res.exceptionDetails) {
      throw new Error(`JS exception: ${JSON.stringify(res.exceptionDetails)}`);
    }
    return res.result ? res.result.value : undefined;
  }

  async waitFor(expression, timeoutMs = 10000, label = expression) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const val = await this.eval(expression);
      if (val) return val;
      await sleep(120);
    }
    throw new Error(`Timed out waiting for: ${label}`);
  }

  close() {
    try {
      this.ws?.close();
    } catch {
      // ignore
    }
  }
}

async function openPage(debugBase, url, viewport) {
  const res = await fetch(`${debugBase}/json/new?about:blank`, { method: 'PUT' });
  const target = await res.json();
  const cdp = new CdpClient(target.webSocketDebuggerUrl);
  await cdp.connect();

  const consoleErrors = [];
  const pageErrors = [];
  const externalRequests = [];

  cdp.on('Runtime.consoleAPICalled', (p) => {
    if (p.type === 'error') {
      consoleErrors.push((p.args || []).map((a) => a.value ?? a.description ?? '').join(' '));
    }
  });
  cdp.on('Runtime.exceptionThrown', (p) => {
    pageErrors.push(p.exceptionDetails?.text || JSON.stringify(p.exceptionDetails));
  });
  cdp.on('Network.requestWillBeSent', (p) => {
    const reqUrl = p.request?.url || '';
    if (/^https?:\/\//.test(reqUrl) && !reqUrl.startsWith('http://127.0.0.1:') && !reqUrl.startsWith('http://localhost:')) {
      externalRequests.push(reqUrl);
    }
  });

  await cdp.send('Page.enable');
  await cdp.send('Runtime.enable');
  await cdp.send('Network.enable');
  await cdp.send('Emulation.setDeviceMetricsOverride', {
    width: viewport.width,
    height: viewport.height,
    deviceScaleFactor: 1,
    mobile: Boolean(viewport.mobile),
  });
  await cdp.send('Page.navigate', { url });
  await sleep(300);

  return {
    cdp,
    consoleErrors,
    pageErrors,
    externalRequests,
    async dispose() {
      cdp.close();
      await fetch(`${debugBase}/json/close/${target.id}`, { method: 'PUT' }).catch(() => {});
    },
  };
}

function logPass(name, detail) {
  console.log(`PASS [${name}] ${detail}`);
}

async function runDesktopSuites(debugBase, baseUrl) {
  const sess = await openPage(debugBase, `${baseUrl}/?mock=1`, { width: 1480, height: 900, mobile: false });
  try {
    const { cdp } = sess;

    await cdp.waitFor(
      `Boolean(document.querySelector('[data-testid="desktop-workspace"]') && window.__PULSE_DEBUG__?.getHandle?.() && window.__PULSE_DEBUG__?.getMetrics?.())`,
      12000,
      'desktop workspace ready'
    );
    await sleep(500);

    // Suite 1: spx_main
    const s1 = await cdp.eval(`(() => {
      const dbg = window.__PULSE_DEBUG__;
      const h = dbg.getHandle();
      const chart = h.chart();
      const p0Left = chart.priceScale('left', 0).width();
      const p1Left = chart.priceScale('left', 1).width();
      const p0Right = chart.priceScale('right', 0).width();
      const p1Right = chart.priceScale('right', 1).width();
      const driftLeft = Math.abs(p0Left - p1Left);
      const driftRight = Math.abs(p0Right - p1Right);
      const y6940Chart = h.priceToCoordinate(6940);
      const y6940Rail = dbg.getGexStrikeY(6940);
      const tvLink = document.querySelector('a[href="https://www.tradingview.com/"]');
      const hasFlowPanel = Boolean(document.querySelector('[data-testid="flow-overview-panel"]'));
      const metrics = dbg.getMetrics();
      const panelIds = dbg.getDockPanelIds();
      return {
        shellMode: dbg.getShellMode(),
        driftLeft,
        driftRight,
        y6940Chart,
        y6940Rail,
        diff6940Init: y6940Chart !== null && y6940Rail !== null ? Math.abs(y6940Chart - y6940Rail) : null,
        hasTvLink: Boolean(tvLink && tvLink.offsetParent !== null),
        hasFlowPanel,
        metrics,
        panelIds,
      };
    })()`);

    assert.equal(s1.shellMode, 'desktop', 'expected desktop shell mode');
    assert.ok(s1.driftLeft <= 0.01 && s1.driftRight <= 0.01, `Pane0/1 drift too high: L=${s1.driftLeft} R=${s1.driftRight}`);
    assert.ok(s1.diff6940Init !== null && s1.diff6940Init <= 1.0, `GEX 6940 initial diff > 1px: ${s1.diff6940Init}`);
    assert.equal(s1.hasTvLink, true, 'TradingView attribution link must be visible');
    assert.equal(s1.hasFlowPanel, true, 'FlowOverviewPanel should be active in spx_main');
    assert.ok(s1.panelIds.includes('chart_main') && s1.panelIds.includes('panel_flow'), `unexpected panels: ${s1.panelIds}`);
    logPass('desktop_spx_main', `drift=L${s1.driftLeft}/R${s1.driftRight}px diff6940=${s1.diff6940Init.toFixed(2)}px panels=${s1.panelIds.length}`);

    // Resize Pane 0 to 280px and verify AR-03 ResizeObserver + GEX 6940 stays aligned <= 1px
    await cdp.eval(`window.__PULSE_DEBUG__.setPane0Height(280)`);
    await sleep(350);
    const afterResize = await cdp.eval(`(() => {
      const dbg = window.__PULSE_DEBUG__;
      const m = dbg.getMetrics();
      const yC = dbg.getHandle().priceToCoordinate(6940);
      const yR = dbg.getGexStrikeY(6940);
      return { height: m?.height ?? null, diff: yC !== null && yR !== null ? Math.abs(yC - yR) : null };
    })()`);
    assert.ok(afterResize.height !== null && Math.abs(afterResize.height - 280) <= 4, `Pane0 did not track 280px: ${afterResize.height}`);
    assert.ok(afterResize.diff !== null && afterResize.diff <= 1.0, `GEX 6940 diff after resize > 1px: ${afterResize.diff}`);
    logPass('desktop_pane0_resize', `height=${afterResize.height}px diff6940=${afterResize.diff.toFixed(2)}px`);

    // 7-level Fibonacci check
    const fib = await cdp.eval(`(() => {
      const rec = window.__PULSE_DEBUG__.addDemoFib();
      const levels = rec?.payload?.levels || [];
      return { count: window.__PULSE_DEBUG__.getDrawings().length, kind: rec?.kind, levels };
    })()`);
    assert.equal(fib.kind, 'fib_retracement', 'expected fib_retracement');
    assert.equal(fib.levels.length, 7, `expected 7 fib levels, got ${fib.levels.length}`);
    await sleep(120);
    const hasFibBar = await cdp.eval(`Boolean(document.querySelector('[data-testid="fib-config-bar"]'))`);
    assert.equal(hasFibBar, true, 'fib-config-bar should appear when fib is selected');
    logPass('desktop_fib_7_levels', `levels=${JSON.stringify(fib.levels)} configBar=true`);

    // Unified replay sync check
    await cdp.eval(`window.__PULSE_DEBUG__.enterReplayAt('2026-12-15T16:30:00Z')`);
    await sleep(250);
    const replayBadge = await cdp.eval(`document.querySelector('[data-testid="replay-mode-badge"]')?.textContent || ''`);
    assert.ok(replayBadge.includes('统一因果回放') && replayBadge.includes('11:30'), `unexpected replay badge: ${replayBadge}`);
    await cdp.eval(`window.__PULSE_DEBUG__.exitReplay()`);
    await sleep(150);
    logPass('desktop_replay_sync', `badge="${replayBadge}"`);

    // Suite 2: multi_ticker (>= 3 simultaneous chart panes)
    await cdp.eval(`window.__PULSE_DEBUG__.applyPreset('multi_ticker')`);
    await cdp.waitFor(
      `document.querySelectorAll('[data-testid^="chart-pane-"]').length >= 3`,
      8000,
      'multi_ticker 3 chart panes'
    );
    await sleep(400);
    const multi = await cdp.eval(`(() => {
      const panes = Array.from(document.querySelectorAll('[data-testid^="chart-pane-"]')).map(el => el.getAttribute('data-testid'));
      const canvases = document.querySelectorAll('[data-testid="core-chart-container"] canvas').length;
      return { panes, canvases, panelIds: window.__PULSE_DEBUG__.getDockPanelIds() };
    })()`);
    assert.ok(multi.panes.length >= 3, `expected >= 3 chart panes, got ${multi.panes.length}`);
    assert.ok(multi.canvases >= 3, `expected >= 3 chart canvases, got ${multi.canvases}`);
    logPass('desktop_multi_ticker', `panes=${multi.panes.join(',')} canvases=${multi.canvases}`);

    // Suite 3: replay_forecast (CoreChartPane + SpxForecastPanel canvas visible simultaneously)
    await cdp.eval(`window.__PULSE_DEBUG__.applyPreset('replay_forecast')`);
    await cdp.waitFor(
      `Boolean(document.querySelector('[data-testid="core-chart-container"]') && document.querySelector('.fc-canvas'))`,
      8000,
      'replay_forecast chart + forecast canvas'
    );
    await sleep(500);
    const rf = await cdp.eval(`(() => {
      const chartEl = document.querySelector('[data-testid="core-chart-container"]');
      const fcCanvas = document.querySelector('.fc-canvas');
      if (!chartEl || !fcCanvas) return { ok: false };
      const ctx = fcCanvas.getContext('2d');
      let colored = 0;
      if (ctx) {
        const img = ctx.getImageData(0, 0, fcCanvas.width, fcCanvas.height).data;
        for (let i = 0; i < img.length; i += 16) {
          const r = img[i], g = img[i+1], b = img[i+2], a = img[i+3];
          if (a > 120 && (r > 40 || g > 40 || b > 50)) colored++;
        }
      }
      const cr = chartEl.getBoundingClientRect();
      const fr = fcCanvas.getBoundingClientRect();
      return { ok: true, chartW: cr.width, chartH: cr.height, fcW: fr.width, fcH: fr.height, colored };
    })()`);
    assert.equal(rf.ok, true, 'both chart and forecast must be mounted');
    assert.ok(rf.chartW > 200 && rf.chartH > 200, `chart too small: ${rf.chartW}x${rf.chartH}`);
    assert.ok(rf.colored > 50, `forecast canvas should have > 50 colored pixels, got ${rf.colored}`);
    logPass('desktop_replay_forecast', `chart=${Math.round(rf.chartW)}x${Math.round(rf.chartH)} fcColored=${rf.colored}`);

    assert.equal(sess.consoleErrors.length, 0, `desktop console errors: ${sess.consoleErrors.join(' | ')}`);
    assert.equal(sess.pageErrors.length, 0, `desktop page errors: ${sess.pageErrors.join(' | ')}`);
    assert.equal(sess.externalRequests.length, 0, `desktop external requests: ${sess.externalRequests.join(' | ')}`);
    logPass('desktop_hygiene', '0 console errors, 0 page errors, 0 external requests');
  } finally {
    await sess.dispose();
  }
}

async function runMobileSuite(debugBase, baseUrl) {
  const sess = await openPage(debugBase, `${baseUrl}/?mock=1`, { width: 390, height: 844, mobile: true });
  try {
    const { cdp } = sess;
    await cdp.waitFor(
      `Boolean(document.querySelector('[data-testid="mobile-shell"]') && document.querySelector('[data-testid="core-chart-container"]'))`,
      12000,
      'mobile shell ready'
    );
    await sleep(450);

    const geom = await cdp.eval(`(() => {
      const chart = document.querySelector('[data-testid="core-chart-container"]');
      const r = chart.getBoundingClientRect();
      const head = document.querySelector('.mob-head')?.getBoundingClientRect();
      const tvLink = document.querySelector('.mob-footer a[href="https://www.tradingview.com/"]');
      return {
        shellMode: window.__PULSE_DEBUG__?.getShellMode?.() ?? null,
        chartTop: Math.round(r.top),
        chartHeight: Math.round(r.height),
        headHeight: head ? Math.round(head.height) : null,
        scrollWidth: document.documentElement.scrollWidth,
        innerWidth: window.innerWidth,
        hasDrawToolbar: Boolean(document.querySelector('[data-testid="drawing-toolbar"]')),
        permText: document.querySelector('[data-testid="mobile-permission-badge"]')?.textContent?.trim() || '',
        hasTvLink: Boolean(tvLink && tvLink.offsetParent !== null),
      };
    })()`);

    assert.equal(geom.shellMode, 'mobile', 'expected mobile shell mode');
    assert.ok(geom.chartTop <= 200, `mobile chart top ${geom.chartTop}px > 200px`);
    assert.ok(geom.chartHeight >= 320, `mobile chart height ${geom.chartHeight}px < 320px`);
    assert.ok(geom.scrollWidth <= geom.innerWidth, `horizontal overflow: scrollWidth=${geom.scrollWidth} > innerWidth=${geom.innerWidth}`);
    assert.equal(geom.hasDrawToolbar, false, 'drawing toolbar must be hidden on mobile read-only mode (D3)');
    assert.equal(geom.permText, '只读', `expected 只读 badge, got ${geom.permText}`);
    assert.equal(geom.hasTvLink, true, 'TradingView attribution link must be visible on mobile');
    logPass('mobile_chart_geometry', `head=${geom.headHeight}px top=${geom.chartTop}px height=${geom.chartHeight}px overflow=${geom.scrollWidth}/${geom.innerWidth} readOnly=true`);

    // Layer drawer toggle check
    await cdp.eval(`document.querySelector('[data-testid="mobile-drawer-toggle"]').click()`);
    await cdp.waitFor(`Boolean(document.querySelector('[data-testid="mobile-layer-drawer"]'))`, 3000, 'mobile drawer open');
    await cdp.eval(`document.querySelector('[data-testid="mobile-drawer-toggle"]').click()`);
    logPass('mobile_layer_drawer', 'toggle open/close ok');

    // Switch through all 4 bottom tabs
    await cdp.eval(`document.querySelector('[data-testid="mob-tab-flow"]').click()`);
    await cdp.waitFor(`Boolean(document.querySelector('[data-testid="flow-overview-panel"]'))`, 5000, 'mobile flow tab');
    await cdp.eval(`document.querySelector('[data-testid="mob-tab-gex"]').click()`);
    await cdp.waitFor(`Boolean(document.querySelector('[data-testid="gex-price-rail"]'))`, 5000, 'mobile gex tab');
    await cdp.eval(`document.querySelector('[data-testid="mob-tab-forecast"]').click()`);
    await cdp.waitFor(`Boolean(document.querySelector('.fc-canvas'))`, 5000, 'mobile forecast tab');
    await cdp.eval(`document.querySelector('[data-testid="mob-tab-chart"]').click()`);
    await cdp.waitFor(`Boolean(document.querySelector('[data-testid="core-chart-container"]'))`, 5000, 'mobile back to chart tab');
    logPass('mobile_4_tabs', 'chart -> flow -> gex -> forecast -> chart ok');

    assert.equal(sess.consoleErrors.length, 0, `mobile console errors: ${sess.consoleErrors.join(' | ')}`);
    assert.equal(sess.pageErrors.length, 0, `mobile page errors: ${sess.pageErrors.join(' | ')}`);
    assert.equal(sess.externalRequests.length, 0, `mobile external requests: ${sess.externalRequests.join(' | ')}`);
    logPass('mobile_hygiene', '0 console errors, 0 page errors, 0 external requests');
  } finally {
    await sess.dispose();
  }
}

async function main() {
  if (!fs.existsSync(path.join(DIST_DIR, 'index.html'))) {
    throw new Error(`Missing built frontend at ${DIST_DIR}/index.html. Run npm --prefix pulse-desktop run build first.`);
  }
  const { server, baseUrl } = await startStaticServer(DIST_DIR);
  const chrome = await launchChrome();
  try {
    await runDesktopSuites(chrome.debugBase, baseUrl);
    await runMobileSuite(chrome.debugBase, baseUrl);
    console.log('\nALL M5 PULSE DESKTOP & MOBILE CDP CHECKS PASSED.');
  } finally {
    await chrome.close();
    server.close();
  }
}

main().catch((err) => {
  console.error('FAIL:', err && err.stack ? err.stack : err);
  process.exit(1);
});
