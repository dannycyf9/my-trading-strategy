// Optional offline UI regression. No Pulse server, CDN access or market credentials.
const fs = require('node:fs');
const assert = require('node:assert/strict');
const {execFileSync} = require('node:child_process');
const {chromium} = require('playwright');

const chart = fs.readFileSync(process.env.CHART_JS);
const html = fs.readFileSync('spx_pulse_ui.html', 'utf8');
const {state, latest, snapshots} = JSON.parse(execFileSync('python3', [
  '-B', '-c', 'from tests.test_spx_radar import browser_fixture; print(browser_fixture())'
]));
const out = 'review/spx-radar';
fs.mkdirSync(out, {recursive:true});

async function check(browser, name, width, height) {
  const mobile = name === 'mobile';
  const page = await browser.newPage({viewport:{width,height}, isMobile:mobile, hasTouch:mobile});
  const errors = [];
  page.setDefaultTimeout(5000);
  page.on('pageerror', e => errors.push(e.message));
  await page.addInitScript(() => { window.EventSource = class { addEventListener() {} }; });
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.hostname === 'unpkg.com' || url.pathname.startsWith('/static/vendor/lightweight-charts')) return route.fulfill({contentType:'text/javascript', body:chart});
    if (url.pathname === '/') return route.fulfill({contentType:'text/html', body:html});
    if (url.pathname === '/api/state') return route.fulfill({json:state});
    if (url.pathname === '/api/radar') {
      const at = url.searchParams.get('as_of');
      return route.fulfill({json:at ? snapshots[Date.parse(at)/1000] || {} : latest});
    }
    return route.fulfill({json:{}});
  });
  await page.goto('http://radar.test/');
  await page.waitForSelector('#radGauge:visible');
  await page.locator('#radMore').click();
  await page.waitForTimeout(350);
  await page.screenshot({path:out+'/'+name+'.png'});
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert.equal(await page.evaluate(() => radar.segments.length), 2);
  assert.match(await page.getAttribute('#radGauge','title'), /12:04:02/);

  if (!mobile) {
    const coords = await page.evaluate(() => {
      const box = radEl('mainChartBox').getBoundingClientRect();
      const t = Date.parse('2026-12-15T17:02:00Z')/1000;
      return [box.x + mainChart.timeScale().timeToCoordinate(t), box.y + 130];
    });
    await page.mouse.move(...coords);
    await page.waitForFunction(() => radar.past);
    assert.match(await page.innerText('#radEvents'), /触及/);
    assert.doesNotMatch(await page.innerText('#radEvents'), /收回|突破/);
    assert.match(await page.innerText('#radStatus'), /分钟证据不足/);
    await page.mouse.move(3,5);
    await page.waitForFunction(() => radar.cursor === null);
  }
  await page.evaluate(() => radarCursor(Date.parse('2026-12-15T16:20:00Z')/1000));
  await page.waitForFunction(() => radar.past);
  assert.equal(await page.evaluate(() => radar.segments.length), 1);
  assert.match(await page.innerText('#radSource'), /09:35/);
  await page.evaluate(() => radarCursor(null));
  await page.locator('[data-band=manual]').click();
  assert.equal(await page.isVisible('#radGauge'), false);
  await page.locator('[data-band=rolling]').click();
  assert.equal(await page.evaluate(() => radar.segments.length), 6);
  await page.locator('#btnRadar').click();
  assert.equal(await page.isVisible('#radarPanel'), false);
  await page.locator('#btnRadar').click();
  await page.waitForSelector('#radGauge:visible');
  await page.locator('[data-band=fixed]').click();
  await page.evaluate(() => {
    Object.assign(radar.latest.fixed.position, {used_pct:130, position_pct:115, side:'UPPER'});
    renderRadar();
  });
  assert.match(await page.innerText('#radStatus'), /130.00%/);
  assert.equal(await page.evaluate(() => radEl('radDot').style.left), '100%');
  await page.evaluate(() => {
    radar.latest.status = 'STALE';
    renderRadar();
  });
  assert.equal(await page.isVisible('#radDot'), false);
  await page.evaluate(() => {
    radarCursor(1797351900);
    renderState({...lastState,ticker:'NVDA'});
  });
  await page.waitForTimeout(250);
  assert.equal(await page.isVisible('#radarPanel'), false);
  assert.equal(await page.evaluate(() => radar.segments.length), 0);

  await page.evaluate(st => renderState(st), state);
  await page.waitForFunction(() => radar.latest);
  await page.evaluate(() => {
    const live = {...radar.latest, as_of:new Date().toISOString()};
    renderState({...lastState, is_historical:false, radar:live});
  });
  await page.waitForSelector('#radDot:visible');
  await page.evaluate(() => { radar.latest.as_of = new Date(Date.now()-10000).toISOString(); });
  await page.waitForFunction(() => radEl('radDot').hidden);
  assert.match(await page.innerText('#radStatus'), /行情过期/);
  await page.evaluate(() => {
    radar.latest.rolling.scheduled_at = new Date(Date.now()-3600000).toISOString();
    radar.latest.midday_missing = true;
  });
  await page.locator('[data-band=rolling]').click();
  assert.equal(await page.isVisible('#radGauge'), false);
  await page.locator('[data-band=fixed]').click();
  assert.match(await page.innerText('#radSource'), /午间缺档/);
  await page.evaluate(() => renderState({...lastState,radar:{...radar.latest,status:'CLOSED'}}));
  assert.match(await page.innerText('#radClock'), /历史/);
  await page.evaluate(() => renderState({...lastState,radar:null}));
  assert.match(await page.innerText('#radClock'), /历史/);
  for (const tf of ['5m','15m','1d']) await page.locator('#tf'+tf).click();
  assert.equal(await page.isVisible('#radarPanel'), false);
  await page.locator('#tf1m').click();
  await page.evaluate(() => renderState({...lastState,mode:'DEMO'}));
  assert.equal(await page.isVisible('#btnRadar'), false);
  assert.deepEqual(errors, []);
  await page.close();
  console.log(name, width, height, 'PASS');
}

(async () => {
  const browser = await chromium.launch({executablePath:process.env.CHROME_PATH, headless:true});
  try {
    await check(browser, 'desktop', 1480, 900);
    await check(browser, 'mobile', 390, 844);
  } finally {
    await browser.close();
  }
})().catch(e => { console.error(e); process.exitCode = 1; });
