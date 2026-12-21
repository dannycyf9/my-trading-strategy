// Offline Node regression tests for V2 ignition & V1 resonance chart rendering in spx_pulse_ui.html.
// Zero external dependencies; executes the real inline <script> in a mock Canvas2D sandbox.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const path = require('node:path');

const htmlPath = path.join(__dirname, '..', 'spx_pulse_ui.html');
const html = fs.readFileSync(htmlPath, 'utf8');
const scriptMatch = html.match(/<script>([\s\S]*?)<\/script>/);
assert.ok(scriptMatch, 'Inline <script> not found in spx_pulse_ui.html');
const scriptSrc = scriptMatch[1];

function createMockCtx() {
  const ops = {
    rects: [],
    texts: [],
    stems: [],
    arrows: [],
    stripes: [],
    dashesSeen: [],
  };
  let curPath = [];
  let pendingRect = null;
  let lineDash = [];
  let fillStyle = '#000';
  let strokeStyle = '#000';
  let lineWidth = 1;
  let font = '';
  let textAlign = 'left';
  let textBaseline = 'alphabetic';
  const stack = [];
  let clipDepth = 0;

  const ctx = {
    ops,
    get fillStyle() { return fillStyle; },
    set fillStyle(v) { fillStyle = v; },
    get strokeStyle() { return strokeStyle; },
    set strokeStyle(v) { strokeStyle = v; },
    get lineWidth() { return lineWidth; },
    set lineWidth(v) { lineWidth = v; },
    get font() { return font; },
    set font(v) { font = v; },
    get textAlign() { return textAlign; },
    set textAlign(v) { textAlign = v; },
    get textBaseline() { return textBaseline; },
    set textBaseline(v) { textBaseline = v; },
    setTransform() {},
    clearRect() {},
    save() {
      stack.push({ fillStyle, strokeStyle, lineWidth, font, textAlign, textBaseline, lineDash: [...lineDash], clipDepth });
    },
    restore() {
      const s = stack.pop();
      if (!s) return;
      ({ fillStyle, strokeStyle, lineWidth, font, textAlign, textBaseline, clipDepth } = s);
      lineDash = s.lineDash;
    },
    clip() { clipDepth += 1; },
    beginPath() { curPath = []; pendingRect = null; },
    closePath() { curPath.push({ op: 'close' }); },
    rect(x, y, w, h) {
      pendingRect = { left: x, top: y, right: x + w, bottom: y + h, width: w, height: h };
      curPath.push({ op: 'rect', x, y, w, h });
    },
    roundRect(x, y, w, h) {
      pendingRect = { left: x, top: y, right: x + w, bottom: y + h, width: w, height: h };
      curPath.push({ op: 'roundRect', x, y, w, h });
    },
    moveTo(x, y) { curPath.push({ op: 'moveTo', x, y }); },
    lineTo(x, y) { curPath.push({ op: 'lineTo', x, y }); },
    setLineDash(arr) {
      lineDash = [...arr];
      if (arr.length) ops.dashesSeen.push([...arr]);
    },
    getLineDash() { return [...lineDash]; },
    fillRect(x, y, w, h) {
      if (clipDepth > 1 && w === 3) {
        ops.stripes.push({ left: x, top: y, right: x + w, bottom: y + h, color: fillStyle });
      }
    },
    strokeRect() {},
    fill() {
      if (pendingRect && curPath.some((p) => p.op === 'roundRect')) {
        ops.rects.push({ ...pendingRect, fill: fillStyle });
        return;
      }
      const moves = curPath.filter((p) => p.op === 'moveTo' || p.op === 'lineTo');
      if (moves.length === 3 && curPath.some((p) => p.op === 'close')) {
        ops.arrows.push({ tipX: moves[0].x, tipY: moves[0].y, pts: moves, color: fillStyle });
      }
    },
    stroke() {
      if (curPath.some((p) => p.op === 'moveTo') && curPath.some((p) => p.op === 'lineTo')) {
        const m = curPath.find((p) => p.op === 'moveTo');
        const l = curPath.find((p) => p.op === 'lineTo');
        ops.stems.push({ x1: m.x, y1: m.y, x2: l.x, y2: l.y, dash: [...lineDash], lineWidth, color: strokeStyle });
      }
    },
    measureText(text) {
      let width = 0;
      for (const ch of String(text)) {
        width += ch.charCodeAt(0) > 127 ? 10 : 6;
      }
      return { width };
    },
    fillText(text, x, y) {
      ops.texts.push({ text: String(text), x, y, color: fillStyle, align: textAlign });
    },
  };
  return ctx;
}

function createSandbox({ plotW = 900, plotH = 420, barWidth = 14, priceToY } = {}) {
  const ctx = createMockCtx();
  const elements = new Map();
  const getEl = (id) => {
    if (!elements.has(id)) {
      elements.set(id, {
        id,
        width: 0,
        height: 0,
        clientWidth: plotW + 68,
        clientHeight: plotH + 26,
        style: {},
        dataset: {},
        hidden: false,
        textContent: '',
        innerHTML: '',
        className: '',
        classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
        addEventListener() {},
        getContext() { return ctx; },
        replaceChildren() {},
        append() {},
        setAttribute() {},
      });
    }
    return elements.get(id);
  };

  let timeOrigin = 0;
  const ts = {
    height: () => 26,
    timeToCoordinate: (t) => 120 + ((t - timeOrigin) / 60) * barWidth,
  };
  const candleSeries = {
    priceToCoordinate: (p) => priceToY ? priceToY(p) : 210 - (p - 7330) * 8,
  };
  const mainChart = {
    timeScale: () => ts,
    priceScale: () => ({ width: () => 68 }),
  };

  const sandbox = {
    console,
    Math,
    Date,
    Map,
    Set,
    Array,
    Object,
    Number,
    String,
    Boolean,
    JSON,
    URLSearchParams,
    isFinite,
    setTimeout,
    clearTimeout,
    requestAnimationFrame: (fn) => { fn(); return 1; },
    cancelAnimationFrame() {},
    location: { search: '' },
    window: { devicePixelRatio: 1, addEventListener() {}, matchMedia: () => ({ matches: false }), dispatchEvent() {} },
    document: {
      getElementById: getEl,
      querySelector: () => getEl('leftCol'),
      createElement: () => getEl('tmp'),
      addEventListener() {},
    },
    EventSource: class { addEventListener() {} },
    fetch: async () => ({ json: async () => ({}) }),
    ResizeObserver: class { observe() {} },
  };
  vm.createContext(sandbox);
  vm.runInContext(scriptSrc, sandbox, { filename: 'spx_pulse_ui.html' });

  const configure = ({ state, origin, tf = '1m', showText = true, showIct = true, resMode = 'res2', foldSame = true }) => {
    timeOrigin = origin;
    ctx.ops.rects.length = 0;
    ctx.ops.texts.length = 0;
    ctx.ops.stems.length = 0;
    ctx.ops.arrows.length = 0;
    ctx.ops.stripes.length = 0;
    ctx.ops.dashesSeen.length = 0;
    sandbox.__cfg = { state, mainChart, candleSeries, tf, showText, showIct, resMode, foldSame };
    vm.runInContext(`
      lastState = __cfg.state;
      mainChart = __cfg.mainChart;
      candleSeries = __cfg.candleSeries;
      opts.tf = __cfg.tf;
      opts.showText = __cfg.showText;
      opts.showIct = __cfg.showIct;
      opts.resMode = __cfg.resMode;
      opts.foldSame = __cfg.foldSame;
      opts.showRadar = false;
      drawRadar = () => {};
    `, sandbox);
  };

  return { sandbox, ctx, configure };
}

function makeBars(origin, count, basePrice = 7330) {
  return Array.from({ length: count }, (_, i) => ({
    time: origin + i * 60,
    open: basePrice,
    high: basePrice + 2,
    low: basePrice - 2,
    close: basePrice + 0.5,
  }));
}

function assertNoOverlaps(rects, label) {
  for (let i = 0; i < rects.length; i++) {
    for (let j = i + 1; j < rects.length; j++) {
      const a = rects[i];
      const b = rects[j];
      const overlaps = !(a.right <= b.left || b.right <= a.left || a.bottom <= b.top || b.bottom <= a.top);
      assert.equal(overlaps, false, `${label}: rect #${i} ${JSON.stringify(a)} overlaps rect #${j} ${JSON.stringify(b)}`);
    }
  }
}

const ORIGIN = Math.floor(Date.UTC(2026, 11, 18, 16, 30, 0) / 1000);
const TIMESTAMP_RE = /\d{1,2}:\d{2}(:\d{2})?/;

// Scenario 1: ignitionBadgeMeta for all 6 (level 1/2/3 x BULL/BEAR)
{
  const { sandbox } = createSandbox();
  for (const level of [1, 2, 3]) {
    const bull = sandbox.ignitionBadgeMeta({ level, direction: 'BULL' });
    const bear = sandbox.ignitionBadgeMeta({ level, direction: 'BEAR' });
    assert.match(bull.text, /多头/);
    assert.match(bear.text, /空头/);
    assert.doesNotMatch(bull.text, TIMESTAMP_RE);
    assert.doesNotMatch(bear.text, TIMESTAMP_RE);
    assert.notEqual(bull.border, bear.border, `Level ${level} border must differ for BULL vs BEAR`);
    assert.notEqual(bull.arrow, bear.arrow, `Level ${level} arrow must differ for BULL vs BEAR`);
    if (level !== 2) {
      assert.notEqual(bull.bg, bear.bg, `Level ${level} bg must differ for BULL vs BEAR`);
    }
    if (level !== 3) {
      assert.notEqual(bull.stripe, bear.stripe, `Level ${level} stripe must differ for BULL vs BEAR`);
      assert.notEqual(bull.fg, bear.fg, `Level ${level} fg must differ for BULL vs BEAR`);
    }
    if (level === 1) {
      assert.match(bull.text, /^👀 多头预热$/);
      assert.match(bear.text, /^👀 空头预热$/);
    } else if (level === 2) {
      assert.match(bull.text, /^⚡ 多头确认$/);
      assert.match(bear.text, /^⚡ 空头确认$/);
    } else {
      assert.match(bull.text, /^🔥 多头强势$/);
      assert.match(bear.text, /^🔥 空头强势$/);
    }
  }
  console.log('1. ignitionBadgeMeta PASS');
}

// Scenario 2: buildMarkers removes V2 ignitions, keeps pulse dedup in all mode and ICT sweeps
{
  const { sandbox, configure } = createSandbox();
  const t1 = ORIGIN + 5 * 60;
  const state = {
    ignitions: [
      { event_id: 'w1-1', wave: 'w1', ts_ms: t1 * 1000, level: 2, direction: 'BEAR', label: '⚡ 确认点火', et_time: '11:35:00' },
    ],
    pulse_markers: [
      { ts_ms: t1 * 1000, state: 'TREND_IGNITION', direction: 'BEAR', label: '⚡ 空头点火' },
      { ts_ms: (t1 + 120) * 1000, state: 'TREND_IGNITION', direction: 'BULL', label: '⚡ 多头点火' },
    ],
    ict: {
      sweeps: [{ time: t1, kind: 'SSL_SWEEP', label: 'SSL扫低', price: 7328 }],
    },
    micro: { signals: [] },
  };
  configure({ state, origin: ORIGIN, resMode: 'all' });
  const markers = sandbox.buildMarkers(state);
  assert.equal(markers.some((m) => /确认点火|空头预热|多头预热|11:35:00/.test(m.text || '')), false);
  assert.equal(markers.some((m) => m.text === '⚡ 空头点火'), false, 'Matching TREND_IGNITION must remain deduped');
  assert.equal(markers.some((m) => m.text === '⚡ 多头点火'), true, 'Non-matching TREND_IGNITION must remain');
  assert.equal(markers.some((m) => m.text === 'SSL扫低'), true, 'ICT sweep marker must remain');
  console.log('2. buildMarkers PASS');
}

// Scenario 3: Screenshot 1 (V1 BEAR + V2 BEAR on same candle + 3 closely spaced V2 BEAR preheats + SSL sweep)
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 16 });
  const bars = makeBars(ORIGIN, 30, 7330);
  const t0 = ORIGIN + 8 * 60;
  const state = {
    bars_1m: bars,
    resonance_signals: [
      { time: t0, direction: 'BEAR', tier: 2, price: 7330, tags: ['▼买卖翻空', '◇空头共振'] },
    ],
    ignitions: [
      { event_id: 'b-same-2', wave: 'b0', ts_ms: t0 * 1000, level: 2, direction: 'BEAR', spot: 7332, et_time: '11:38:02' },
      { event_id: 'b-p1', wave: 'b1', ts_ms: (t0 + 2 * 60) * 1000, level: 1, direction: 'BEAR', spot: 7332, et_time: '11:47:19' },
      { event_id: 'b-p2', wave: 'b2', ts_ms: (t0 + 4 * 60) * 1000, level: 1, direction: 'BEAR', spot: 7332, et_time: '11:50:34' },
      { event_id: 'b-p3', wave: 'b3', ts_ms: (t0 + 7 * 60) * 1000, level: 1, direction: 'BEAR', spot: 7332, et_time: '11:52:34' },
    ],
    ict: { sweeps: [{ time: t0 + 3 * 60, kind: 'SSL_SWEEP', label: 'SSL扫低', price: 7328 }] },
  };
  configure({ state, origin: ORIGIN, resMode: 'res2', showText: true, showIct: true });
  sandbox.drawIctCanvas();

  const v1Top = Math.min(...ctx.ops.rects.slice(0, 2).map((r) => r.top));
  const v1Box = { left: ctx.ops.rects[0].left, right: ctx.ops.rects[0].right, top: v1Top, bottom: Math.max(...ctx.ops.rects.slice(0, 2).map((r) => r.bottom)) };
  const v2Boxes = ctx.ops.rects.slice(2);
  assert.equal(v2Boxes.length, 4, 'Expected all 4 V2 BEAR badges placed');
  assertNoOverlaps([v1Box, ...v2Boxes], 'Scenario 3 BEAR');

  const highY = 210 - (7332 - 7330) * 8;
  for (const r of v2Boxes) {
    assert.ok(r.bottom < highY, `BEAR pill bottom ${r.bottom} must be above candle highY ${highY}`);
  }
  const v2Texts = ctx.ops.texts.filter((t) => /预热|确认|强势/.test(t.text));
  assert.equal(v2Texts.length, 4);
  for (const t of v2Texts) {
    assert.match(t.text, /空头/);
    assert.doesNotMatch(t.text, TIMESTAMP_RE);
  }
  // Every V2 badge draws a dashed stem + arrowhead pointing at its bar x and candle highY - 4
  const expectedXs = [t0, t0 + 120, t0 + 240, t0 + 420].map((t) => 120 + ((t - ORIGIN) / 60) * 16);
  for (const ex of expectedXs) {
    assert.ok(ctx.ops.stems.some((s) => Math.abs(s.x2 - ex) < 0.01 && s.dash.length === 2), `Missing dashed stem at x=${ex}`);
    assert.ok(ctx.ops.arrows.some((a) => Math.abs(a.tipX - ex) < 0.01 && Math.abs(a.tipY - (highY - 4)) < 0.01), `Missing arrowhead at x=${ex}`);
  }
  // All dashed stems reset properly
  assert.equal(ctx.getLineDash().length, 0);
  console.log('3. Screenshot 1 BEAR collision-free PASS');
}

// Scenario 4: Screenshot 2 (V1 BULL + V2 BULL on same candle + nearby V2 BULL preheat/confirm + BSL sweep)
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 16 });
  const bars = makeBars(ORIGIN, 30, 7330);
  const t0 = ORIGIN + 10 * 60;
  const state = {
    bars_1m: bars,
    resonance_signals: [
      { time: t0, direction: 'BULL', tier: 2, price: 7330, tags: ['▲买卖翻多', '◇中继共振'] },
    ],
    ignitions: [
      { event_id: 'u-p0', wave: 'u0', ts_ms: (t0 - 120) * 1000, level: 1, direction: 'BULL', spot: 7328, et_time: '12:29:43' },
      { event_id: 'u-same-3', wave: 'u1', ts_ms: t0 * 1000, level: 3, direction: 'BULL', spot: 7328, et_time: '12:32:32' },
      { event_id: 'u-c2', wave: 'u2', ts_ms: (t0 + 180) * 1000, level: 2, direction: 'BULL', spot: 7328, et_time: '12:34:01' },
    ],
    ict: { sweeps: [{ time: t0 - 60, kind: 'BSL_SWEEP', label: 'BSL扫高', price: 7332 }] },
  };
  configure({ state, origin: ORIGIN, resMode: 'res2', showText: true, showIct: true });
  sandbox.drawIctCanvas();

  const v1Box = { left: ctx.ops.rects[0].left, right: ctx.ops.rects[0].right, top: Math.min(...ctx.ops.rects.slice(0, 2).map((r) => r.top)), bottom: Math.max(...ctx.ops.rects.slice(0, 2).map((r) => r.bottom)) };
  const v2Boxes = ctx.ops.rects.slice(2);
  assert.equal(v2Boxes.length, 3, 'Expected all 3 V2 BULL badges placed');
  assertNoOverlaps([v1Box, ...v2Boxes], 'Scenario 4 BULL');

  const lowY = 210 - (7328 - 7330) * 8;
  for (const r of v2Boxes) {
    assert.ok(r.top > lowY, `BULL pill top ${r.top} must be below candle lowY ${lowY}`);
  }
  const v2Texts = ctx.ops.texts.filter((t) => /预热|确认|强势/.test(t.text));
  assert.equal(v2Texts.length, 3);
  for (const t of v2Texts) {
    assert.match(t.text, /多头/);
    assert.doesNotMatch(t.text, TIMESTAMP_RE);
  }
  const expectedXs = [t0 - 120, t0, t0 + 180].map((t) => 120 + ((t - ORIGIN) / 60) * 16);
  for (const ex of expectedXs) {
    assert.ok(ctx.ops.arrows.some((a) => Math.abs(a.tipX - ex) < 0.01 && Math.abs(a.tipY - (lowY + 4)) < 0.01), `Missing BULL arrowhead at x=${ex}`);
  }
  console.log('4. Screenshot 2 BULL collision-free PASS');
}

// Scenario 5: showText = false draws zero pill texts but keeps V2 directional arrowheads
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 16 });
  const bars = makeBars(ORIGIN, 20, 7330);
  const state = {
    bars_1m: bars,
    resonance_signals: [{ time: ORIGIN + 120, direction: 'BULL', tier: 2, price: 7330, tags: ['▲买卖翻多'] }],
    ignitions: [
      { event_id: 'a1', wave: 'a1', ts_ms: (ORIGIN + 180) * 1000, level: 1, direction: 'BULL', spot: 7328 },
      { event_id: 'a2', wave: 'a2', ts_ms: (ORIGIN + 300) * 1000, level: 2, direction: 'BEAR', spot: 7332 },
    ],
  };
  configure({ state, origin: ORIGIN, showText: false });
  sandbox.drawIctCanvas();
  assert.equal(ctx.ops.texts.length, 0);
  assert.equal(ctx.ops.rects.length, 0);
  assert.equal(ctx.ops.stems.length, 0);
  assert.equal(ctx.ops.arrows.length, 2);
  console.log('5. showText=false arrowhead-only PASS');
}

// Scenario 6: resMode = 'all' still renders V2 canvas badges cleanly without V1 pills
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 16 });
  const bars = makeBars(ORIGIN, 20, 7330);
  const state = {
    bars_1m: bars,
    resonance_signals: [{ time: ORIGIN + 120, direction: 'BULL', tier: 3, price: 7330, tags: ['▲买卖翻多'] }],
    ignitions: [
      { event_id: 'm1', wave: 'm1', ts_ms: (ORIGIN + 120) * 1000, level: 2, direction: 'BULL', spot: 7328 },
      { event_id: 'm2', wave: 'm2', ts_ms: (ORIGIN + 180) * 1000, level: 1, direction: 'BULL', spot: 7328 },
    ],
  };
  configure({ state, origin: ORIGIN, resMode: 'all', showText: true });
  sandbox.drawIctCanvas();
  assert.equal(ctx.ops.rects.length, 2);
  assertNoOverlaps(ctx.ops.rects, 'Scenario 6 resMode=all');
  assert.equal(ctx.ops.texts.every((t) => /多头/.test(t.text)), true);
  console.log('6. resMode=all V2 rendering PASS');
}

// Scenario 7: Extreme zoom-out crowd (12 V2 signals packed within ~60px)
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 5 });
  const bars = makeBars(ORIGIN, 25, 7330);
  const ignitions = Array.from({ length: 12 }, (_, i) => ({
    event_id: `c-${i}`,
    wave: `cw-${i}`,
    ts_ms: (ORIGIN + i * 60) * 1000,
    level: i === 10 ? 3 : (i >= 7 ? 2 : 1),
    direction: 'BEAR',
    spot: 7332,
  }));
  configure({ state: { bars_1m: bars, ignitions }, origin: ORIGIN, showText: true });
  sandbox.drawIctCanvas();
  assert.ok(ctx.ops.rects.length > 0 && ctx.ops.rects.length < 12, `Expected overflow fallback, got ${ctx.ops.rects.length} pills`);
  assertNoOverlaps(ctx.ops.rects, 'Scenario 7 crowd');
  for (const r of ctx.ops.rects) {
    assert.ok(r.top >= 0 && r.bottom <= 420, `Rect clipped out of plotH: ${JSON.stringify(r)}`);
  }
  assert.equal(ctx.ops.arrows.length, 12, 'All 12 signals should still render directional arrowheads');
  assert.equal(ctx.ops.texts[0].text, '🔥 空头强势', 'Highest-level signal must win');
  console.log('7. Extreme zoom-out crowd fallback PASS');
}

// Scenario 8: 5m bucket dedup (same dir keeps highest level; opposite dirs both render) and 1d draws nothing
{
  const { sandbox, ctx, configure } = createSandbox({ plotW: 900, plotH: 420, barWidth: 20 });
  const bucketStart = ORIGIN - (ORIGIN % 300);
  const bars5m = [
    { time: bucketStart, open: 7330, high: 7333, low: 7327, close: 7331 },
  ];
  const state = {
    bars_1m: bars5m,
    bars_5m: bars5m,
    ignitions: [
      { event_id: 'f1', wave: 'fw1', ts_ms: (bucketStart + 60) * 1000, level: 1, direction: 'BULL', spot: 7328 },
      { event_id: 'f2', wave: 'fw2', ts_ms: (bucketStart + 120) * 1000, level: 3, direction: 'BULL', spot: 7328 },
      { event_id: 'f3', wave: 'fw3', ts_ms: (bucketStart + 180) * 1000, level: 2, direction: 'BEAR', spot: 7332 },
    ],
  };
  configure({ state, origin: bucketStart, tf: '5m', showText: true });
  sandbox.drawIctCanvas();
  const labels5m = ctx.ops.texts.map((t) => t.text).sort();
  assert.deepEqual(labels5m, ['⚡ 空头确认', '🔥 多头强势']);
  assertNoOverlaps(ctx.ops.rects, 'Scenario 8 5m');

  configure({ state, origin: bucketStart, tf: '1d', showText: true });
  sandbox.drawIctCanvas();
  assert.equal(ctx.ops.rects.length, 0);
  assert.equal(ctx.ops.arrows.length, 0);
  console.log('8. 5m bucket dedup & 1d noop PASS');
}
