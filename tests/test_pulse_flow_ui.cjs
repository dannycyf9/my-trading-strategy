// Zero-dependency Node regression tests for 大单全景 right-sidebar rendering,
// SMA9/EMA20 helpers, and sidebar tab toggling in spx_pulse_ui.html.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const path = require('node:path');

const htmlPath = path.join(__dirname, '..', 'spx_pulse_ui.html');
const html = fs.readFileSync(htmlPath, 'utf8');
const scriptMatch = html.match(/<script>([\s\S]*?)<\/script>/);
assert.ok(scriptMatch, 'Inline <script> not found in spx_pulse_ui.html');
const scriptSrc = scriptMatch[1];

function createSandbox() {
  const elements = new Map();
  const storage = new Map();
  const makeEl = (id) => {
    const classes = new Set();
    const attrs = new Map();
    return {
      id,
      hidden: false,
      innerHTML: '',
      textContent: '',
      value: '',
      checked: false,
      style: {},
      dataset: {},
      className: '',
      classList: {
        add: (...cs) => cs.forEach((c) => classes.add(c)),
        remove: (...cs) => cs.forEach((c) => classes.delete(c)),
        toggle: (c, force) => {
          if (force === undefined) {
            if (classes.has(c)) classes.delete(c);
            else classes.add(c);
          } else if (force) classes.add(c);
          else classes.delete(c);
        },
        contains: (c) => classes.has(c),
      },
      setAttribute: (k, v) => attrs.set(k, String(v)),
      getAttribute: (k) => attrs.get(k),
      addEventListener() {},
      removeEventListener() {},
      appendChild() {},
      querySelector: () => null,
      getBoundingClientRect: () => ({ left: 0, top: 0, width: 380, height: 600 }),
    };
  };
  const getEl = (id) => {
    if (!elements.has(id)) elements.set(id, makeEl(id));
    return elements.get(id);
  };

  const sandbox = {
    console,
    Math,
    Date,
    Intl,
    URLSearchParams,
    Map,
    Set,
    Array,
    Object,
    Number,
    String,
    Boolean,
    JSON,
    location: { search: '' },
    localStorage: {
      getItem: (k) => (storage.has(k) ? storage.get(k) : null),
      setItem: (k, v) => storage.set(k, String(v)),
    },
    window: {
      devicePixelRatio: 1,
      matchMedia: () => ({ matches: false }),
      addEventListener() {},
      dispatchEvent() {},
    },
    document: {
      getElementById: getEl,
      querySelector: () => null,
      addEventListener() {},
      createElement: (tag) => makeEl(tag),
    },
    fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve({}) }),
    setTimeout: () => 0,
    clearTimeout: () => {},
    requestAnimationFrame: () => 0,
    cancelAnimationFrame: () => {},
    AbortController: typeof AbortController !== 'undefined' ? AbortController : class { constructor() { this.signal = { aborted: false }; } abort() { this.signal.aborted = true; } },
  };
  vm.createContext(sandbox);
  vm.runInContext(scriptSrc, sandbox);
  return { sandbox, getEl, storage };
}

// 1. SMA9 & EMA20 pure calculation
{
  const { sandbox } = createSandbox();
  const candles = Array.from({ length: 22 }, (_, i) => ({ time: 1700000000 + i * 60, close: 100 + i }));
  const sma = sandbox.computeSmaSeries(candles, 9);
  assert.equal(sma.length, 22);
  assert.equal(sma[7].value, undefined);
  assert.equal(sma[8].value, 104); // avg(100..108) = 104
  assert.equal(sma[21].value, 117); // avg(113..121) = 117

  const ema = sandbox.computeEmaSeries(candles, 20);
  assert.equal(ema.length, 22);
  assert.equal(ema[18].value, undefined);
  assert.equal(ema[19].value, 109.5); // seed avg(100..119) = 109.5
  const k = 2 / 21;
  const expected20 = 120 * k + 109.5 * (1 - k);
  assert.ok(Math.abs(ema[20].value - expected20) < 0.001, `ema[20]=${ema[20].value}`);
  console.log('1. computeSmaSeries & computeEmaSeries PASS');
}

// 2. renderFlowOverview ratio bar, ATM chips, streak banner, ladder peak highlights & spot line
{
  const { sandbox, getEl } = createSandbox();
  sandbox.renderFlowOverview({
    ticker: 'SPX',
    window_anchor_mode: 'LIVE_CLOCK',
    window_anchor_et: '09:43:23 ET',
    side_coverage: 'TWO_SIDED',
    atm_band_pts: 22.3,
    filtered_count: 4,
    raw_count: 10,
    spot: 7421.04,
    max_call_usd: 2_390_000,
    max_put_usd: 411_800,
    summary: {
      call_usd: 3_000_000,
      call_count: 12,
      put_usd: 530_000,
      put_count: 3,
      call_pct: 85.0,
      put_pct: 15.0,
    },
    atm_tape: [
      { et_time: '09:43:23', strike: 7425, right: 'C', side: 'A', side_cls: 'BUY', premium_usd: 30000, contracts: 10, has_sweep: true },
      { et_time: '09:43:21', strike: 7420, right: 'P', side: 'AA', side_cls: 'BUY', premium_usd: 20000, contracts: 8, has_sweep: false },
      { et_time: '09:43:19', strike: 7420, right: 'C', side: 'B', side_cls: 'SELL', premium_usd: 15000, contracts: 5, has_sweep: false },
      { et_time: '09:43:15', strike: 7415, right: 'P', side: 'MID', side_cls: 'MID', premium_usd: 12000, contracts: 4, has_sweep: false },
    ],
    streak: {
      active: true,
      right: 'C',
      count: 5,
      strikes: ['7405C', '7410C', '7415C', '7420C', '7425C'],
      total_usd: 89_800,
      latest_et: '09:43:23',
    },
    strikes: [
      { strike: 7425, call_usd: 941_700, call_contracts: 1694, put_usd: 253_700, put_contracts: 183, is_max_call: false, is_max_put: false, gex_tags: ['CW'] },
      { strike: 7420, call_usd: 2_390_000, call_contracts: 3031, put_usd: 359_400, put_contracts: 340, is_max_call: true, is_max_put: false, gex_tags: ['KING'] },
      { strike: 7415, call_usd: 1_910_000, call_contracts: 1919, put_usd: 411_800, put_contracts: 450, is_max_call: false, is_max_put: true, gex_tags: ['PW'] },
    ],
    total_strikes: 3,
  });

  assert.equal(getEl('foCovPill').textContent, '双边 WS');
  assert.equal(getEl('foRatioCallBar').style.width, '85%');
  assert.equal(getEl('foRatioPutBar').style.width, '15%');
  assert.ok(getEl('foRatioCallText').textContent.includes('85%'));
  assert.ok(getEl('foRatioPutText').textContent.includes('15%'));

  const atmHtml = getEl('foAtmGrid').innerHTML;
  assert.ok(atmHtml.includes('fo-chip buy-c'), 'expected solid green Call chip');
  assert.ok(atmHtml.includes('fo-chip buy-p'), 'expected solid red Put chip');
  assert.ok(atmHtml.includes('fo-chip other-c'), 'expected hollow Call chip');
  assert.ok(atmHtml.includes('fo-chip other-p'), 'expected hollow Put chip');

  assert.equal(getEl('foStreakBanner').hidden, false);
  assert.ok(getEl('foStreakBanner').textContent.includes('连续 5 笔买入 Call ▲'));
  assert.ok(getEl('foStreakBanner').textContent.includes('7405C'));

  const ladHtml = getEl('foLadder').innerHTML;
  assert.ok(ladHtml.includes('fo-bar-call is-max'), 'expected peak Call yellow highlight');
  assert.ok(ladHtml.includes('fo-bar-put is-max'), 'expected peak Put purple highlight');
  assert.ok(ladHtml.includes('👑') && ladHtml.includes('CW') && ladHtml.includes('PW'), 'expected GEX wall tags');
  const idx7425 = ladHtml.indexOf('<span>7425</span>');
  const idxSpot = ladHtml.indexOf('7421.04');
  const idx7420 = ladHtml.indexOf('<span>7420</span>');
  assert.ok(idx7425 < idxSpot && idxSpot < idx7420, 'spot dashed divider must sit between 7425 and 7420');
  console.log('2. renderFlowOverview PASS');
}

// 3. escHtml XSS safety & ASK_ONLY coverage badge
{
  const { sandbox, getEl } = createSandbox();
  assert.equal(sandbox.escHtml('<script>"x"</script>'), '&lt;script&gt;&quot;x&quot;&lt;/script&gt;');
  sandbox.renderFlowOverview({
    ticker: 'SPX',
    window_anchor_mode: 'LAST_ORDER',
    window_anchor_et: '15:59:00 ET',
    side_coverage: 'ASK_ONLY',
    filtered_count: 0,
    raw_count: 0,
    summary: { call_pct: null, put_pct: null },
    atm_tape: [],
    streak: { active: false },
    strikes: [],
    total_strikes: 0,
  });
  assert.equal(getEl('foCovPill').textContent, '仅 Ask 侧');
  assert.ok(getEl('foCovPill').className.includes('warn'));
  assert.equal(getEl('foStreakBanner').hidden, true);
  console.log('3. escHtml & ASK_ONLY badge PASS');
}

// 4. Sidebar tab switching & persistence
{
  const { sandbox, getEl, storage } = createSandbox();
  sandbox.setSidebarTab('desk');
  assert.equal(getEl('sideTabDesk').classList.contains('active'), true);
  assert.equal(getEl('sidePaneDesk').classList.contains('active'), true);
  assert.equal(getEl('sideTabFlow').classList.contains('active'), false);
  assert.equal(storage.get('nw_side_tab'), 'desk');

  sandbox.setSidebarTab('flow');
  assert.equal(getEl('sideTabFlow').classList.contains('active'), true);
  assert.equal(getEl('sidePaneFlow').classList.contains('active'), true);
  assert.equal(storage.get('nw_side_tab'), 'flow');
  console.log('4. setSidebarTab PASS');
}

// 5. postContext handles HTTP 409 visibly without wiping chart or calling /api/state
(async () => {
  const { sandbox, getEl } = createSandbox();
  let stateCalls = 0;
  sandbox.renderState({
    mode: 'LIVE',
    ticker: 'SPX',
    session_date_et: '2026-12-28',
    bars_1m: [],
    bars_5m: [],
    bars_15m: [],
    bars_1d: [],
  });
  sandbox.fetch = async (url) => {
    if (String(url).startsWith('/api/context')) {
      return {
        ok: false,
        status: 409,
        json: async () => ({ ok: false, error: 'cannot switch ticker or session_date_et while an open T3 shadow position exists' }),
      };
    }
    if (String(url).startsWith('/api/state')) {
      stateCalls += 1;
      return { ok: true, json: async () => ({}) };
    }
    return { ok: true, json: async () => ({}) };
  };
  getEl('datePickerLabel').textContent = '2026-12-24 加载中...';
  const result = await sandbox.postContext('NVDA', '2026-12-24');
  assert.equal(result.ok, false);
  assert.equal(result.status, 409);
  assert.equal(stateCalls, 0, 'must not fetch /api/state on rejected switch');
  assert.equal(getEl('ctxAlertBanner').hidden, false);
  assert.ok(getEl('ctxAlertText').textContent.includes('409'));
  assert.equal(getEl('datePickerLabel').textContent, '2026-12-28');
  sandbox.clearContextAlert();
  assert.equal(getEl('ctxAlertBanner').hidden, true);
  console.log('5. postContext 409 alert PASS');

  // 6. heatmapCacheKey isolates same ticker & metric across dates
  const k1 = sandbox.heatmapCacheKey('SPX', 'gex', '2026-12-28');
  const k2 = sandbox.heatmapCacheKey('SPX', 'gex', '2026-12-24');
  assert.notEqual(k1, k2);
  console.log('6. heatmapCacheKey date isolation PASS');

  // 7. Local vendored LWC script & TradingView attribution link present
  assert.ok(html.includes('/static/vendor/lightweight-charts-4.2.1.standalone.production.js'));
  assert.ok(!html.includes('unpkg.com/lightweight-charts'));
  assert.ok(html.includes('https://www.tradingview.com/'));
  console.log('7. local LWC vendor & attribution PASS');
})().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
