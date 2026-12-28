import { useEffect, useState } from 'react';
import { isMockRequested } from '../api/client';
import { GexPriceRail } from '../components/gex/GexPriceRail';
import {
  ChartWorkspacePane,
  PULSE_TICKERS,
  PULSE_TIMEFRAMES,
  TICKER_PATTERN,
} from '../panels/ChartWorkspacePane';
import { FlowOverviewPanel } from '../panels/FlowOverviewPanel';
import { SpxForecastPanel } from '../panels/SpxForecastPanel';
import { usePulseStore } from '../store/pulseStore';
import { syncBus } from '../store/syncBus';
import type { Timeframe } from '../types/pulse';

type MobileTab = 'chart' | 'flow' | 'gex' | 'forecast';

const MOBILE_PANE_ID = 'mobile_main';

export interface MobileShellProps {
  onSwitchView?: (mode: 'desktop' | 'mobile') => void;
}

export function MobileShell({ onSwitchView }: MobileShellProps = {}) {
  const [tab, setTab] = useState<MobileTab>('chart');
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [tickerQuery, setTickerQuery] = useState('');
  const [tickerInvalid, setTickerInvalid] = useState(false);

  const capabilities = usePulseStore((s) => s.capabilities);
  const pane = usePulseStore((s) => s.panesById[MOBILE_PANE_ID]);
  const ensurePane = usePulseStore((s) => s.ensurePane);
  const setPaneContext = usePulseStore((s) => s.setPaneContext);
  const toggleOverlay = usePulseStore((s) => s.toggleOverlay);

  useEffect(() => {
    ensurePane(MOBILE_PANE_ID, {
      ticker: 'SPX',
      date: isMockRequested() ? '2026-12-15' : '',
      tf: '1m',
    });
  }, [ensurePane]);

  useEffect(() => {
    window.__PULSE_DEBUG__ = {
      getHandle: () => syncBus.getPaneHandle(MOBILE_PANE_ID),
      getMetrics: () => syncBus.getPaneHandle(MOBILE_PANE_ID)?.getPane0Metrics() ?? null,
      setPane0Height: (px: number) => syncBus.getPaneHandle(MOBILE_PANE_ID)?.setPane0Height(px),
      getGexStrikeY: () => null,
      addDemoFib: () => null,
      getDrawings: () => [],
      setGexMode: () => {},
      setGexOpen: () => {},
      setRightTab: (t) => {
        if (t === 'flow') setTab('flow');
        else if (t === 'forecast') setTab('forecast');
      },
      enterReplayAt: (iso) => setPaneContext(MOBILE_PANE_ID, { asOf: iso }),
      exitReplay: () => setPaneContext(MOBILE_PANE_ID, { asOf: null }),
      getShellMode: () => 'mobile',
    };
    return () => {
      delete window.__PULSE_DEBUG__;
    };
  }, [setPaneContext]);

  const ticker = pane?.ticker ?? 'SPX';
  const availableTickers = Array.from(
    new Set([...(pane?.data?.watchlist ?? []), ...PULSE_TICKERS, ticker])
  );
  const submitTickerSearch = (rawValue: string) => {
    const normalized = rawValue.trim().toUpperCase();
    if (!normalized) {
      setTickerInvalid(false);
      return;
    }
    if (!TICKER_PATTERN.test(normalized)) {
      setTickerInvalid(true);
      return;
    }
    setTickerInvalid(false);
    setTickerQuery('');
    if (normalized !== ticker) {
      setPaneContext(MOBILE_PANE_ID, { ticker: normalized });
    }
  };
  const date = pane?.date ?? '';
  const tf: Timeframe = pane?.tf ?? '1m';
  const spot = pane?.data?.spot ?? null;
  const barsStatus = pane?.data?.panel_timestamps?.bars?.status;
  let sourceLabel = '...';
  let sourceCls = '';
  if (pane?.dataSource === 'mock') {
    sourceLabel = 'MOCK';
    sourceCls = 'warn';
  } else if (pane?.lastError) {
    sourceLabel = 'ERR';
    sourceCls = 'err';
  } else if (pane?.asOf) {
    sourceLabel = 'REPLAY';
    sourceCls = 'warn';
  } else if (pane?.data?.is_historical || pane?.data?.mode === 'HISTORICAL') {
    sourceLabel = 'HIST';
    sourceCls = '';
  } else if (pane?.dataSource === 'v2' && pane.streamStatus === 'OPEN' && barsStatus === 'LIVE') {
    sourceLabel = 'LIVE';
    sourceCls = 'ok';
  } else if (pane?.dataSource === 'v2') {
    sourceLabel = barsStatus ?? 'v2';
    sourceCls = barsStatus === 'STALE' ? 'err' : 'warn';
  }
  const readOnly = !capabilities.can_write_drawings;

  return (
    <div className="mob-app" data-testid="mobile-shell">
      <header className="mob-head">
        <div className="mob-head-row">
          <div className="mob-head-left">
            <select
              className="mob-sel"
              aria-label="选择标的"
              value={ticker}
              onChange={(e) => setPaneContext(MOBILE_PANE_ID, { ticker: e.target.value })}
            >
              {availableTickers.map((tk) => (
                <option key={tk} value={tk}>
                  {tk}
                </option>
              ))}
            </select>
            <form
              className="pd-ticker-form"
              onSubmit={(e) => {
                e.preventDefault();
                submitTickerSearch(tickerQuery);
              }}
            >
              <input
                type="text"
                className={`mob-ticker-search${tickerInvalid ? ' is-invalid' : ''}`}
                list="mob-ticker-list"
                placeholder="搜代码"
                aria-label="搜索标的"
                data-testid="mobile-ticker-search-input"
                maxLength={8}
                autoComplete="off"
                spellCheck={false}
                value={tickerQuery}
                onChange={(e) => {
                  const next = e.target.value.toUpperCase();
                  setTickerQuery(next);
                  if (tickerInvalid) setTickerInvalid(false);
                  if (availableTickers.includes(next) && TICKER_PATTERN.test(next) && next !== ticker) {
                    const inputType = (e.nativeEvent as InputEvent | undefined)?.inputType;
                    if (!inputType || inputType === 'insertReplacementText') {
                      submitTickerSearch(next);
                    }
                  }
                }}
              />
              <datalist id="mob-ticker-list">
                {availableTickers.map((tk) => (
                  <option key={tk} value={tk} />
                ))}
              </datalist>
            </form>
            <span className="mob-spot">{spot != null ? spot.toFixed(2) : '--'}</span>
          </div>
          <div className="mob-head-right">
            <span className={`pd-pill ${sourceCls}`} data-testid="mobile-source-pill">
              {sourceLabel}
            </span>
            {onSwitchView && (
              <button
                type="button"
                className="pd-btn"
                data-testid="mobile-switch-desktop"
                onClick={() => onSwitchView('desktop')}
              >
                桌面
              </button>
            )}
            <button
              type="button"
              className={`mob-more-btn${drawerOpen ? ' active' : ''}`}
              aria-label="图层设置"
              data-testid="mobile-drawer-toggle"
              onClick={() => setDrawerOpen((v) => !v)}
            >
              ⋯
            </button>
          </div>
        </div>

        <div className="mob-head-row">
          <div className="mob-tf-row">
            {PULSE_TIMEFRAMES.map((t) => (
              <button
                key={t}
                type="button"
                className={`mob-tf-btn${tf === t ? ' active' : ''}`}
                onClick={() => setPaneContext(MOBILE_PANE_ID, { tf: t })}
              >
                {t}
              </button>
            ))}
          </div>
          <div className="mob-date-group">
            <input
              type="date"
              className="mob-date-picker"
              aria-label="选择交易日"
              data-testid="mobile-date-picker"
              value={date}
              onChange={(e) => {
                const next = e.target.value;
                if (/^\d{4}-\d{2}-\d{2}$/.test(next)) {
                  setPaneContext(MOBILE_PANE_ID, { date: next, autoFollowDate: false });
                }
              }}
            />
            {pane && !pane.autoFollowDate && (
              <button
                type="button"
                className="mob-tf-btn"
                data-testid="mobile-date-latest"
                onClick={() => setPaneContext(MOBILE_PANE_ID, { date: '', autoFollowDate: true })}
              >
                最新
              </button>
            )}
          </div>
          <span className="pd-pill" data-testid="mobile-permission-badge">
            {readOnly ? '只读' : '可写'}
          </span>
        </div>
      </header>

      {pane?.streamStatus === 'RECONNECTING' && (
        <div
          className="pd-error"
          role="alert"
          data-testid="mobile-disconnect-warning"
          style={{ padding: '4px 10px', fontSize: 10 }}
        >
          断流重连中 · 持仓请人工核查
        </div>
      )}

      <main className="mob-body">
        {tab === 'chart' && (
          <ChartWorkspacePane
            paneId={MOBILE_PANE_ID}
            initialTicker={ticker}
            initialDate={date || undefined}
            initialTf={tf}
            linkGroup="MOBILE"
            throttleMs={800}
            compactHeader={true}
            showGexDefault={false}
            readOnlyMode={readOnly}
            drawerOpen={drawerOpen}
            onDrawerClose={() => setDrawerOpen(false)}
          />
        )}

        {tab === 'flow' && (
          <div className="mob-panel-scroll">
            <FlowOverviewPanel
              ticker={ticker}
              date={date}
              asOf={pane?.asOf ?? null}
              refreshToken={pane?.flowRev ?? 0}
            />
          </div>
        )}

        {tab === 'gex' && (
          <div className="mob-panel-scroll mob-gex-wrap">
            <GexPriceRail
              ticker={ticker}
              date={date}
              tf={tf}
              spot={spot}
              gexLive={pane?.data?.gex_live}
              gexDiag={pane?.data?.gex_diag}
              asOf={pane?.asOf ?? null}
              pane0Metrics={null}
              gexFullRange={false}
              customPriceRange={null}
              invalidateToken={0}
              refreshToken={pane?.gexRev ?? 0}
              priceToCoordinate={() => null}
              coordinateToPrice={() => null}
              onToggleFullRange={() => toggleOverlay(MOBILE_PANE_ID, 'gexFullRange')}
              onCustomPriceRangeChange={() => {}}
              forcedMode="table"
            />
          </div>
        )}

        {tab === 'forecast' && (
          <div className="mob-panel-scroll">
            <SpxForecastPanel activeDate={date} asOf={pane?.asOf ?? null} />
          </div>
        )}
      </main>

      <nav className="mob-nav" aria-label="移动端主导航">
        {(
          [
            ['chart', '看盘'],
            ['flow', '大单'],
            ['gex', 'GEX'],
            ['forecast', 'SPX 预测'],
          ] as const
        ).map(([id, label]) => (
          <button
            key={id}
            type="button"
            className={`mob-nav-btn${tab === id ? ' active' : ''}`}
            data-testid={`mob-tab-${id}`}
            onClick={() => {
              setTab(id);
              setDrawerOpen(false);
            }}
          >
            {label}
          </button>
        ))}
      </nav>

      <footer className="mob-footer">
        Charts powered by{' '}
        <a href="https://www.tradingview.com/" target="_blank" rel="noopener noreferrer">
          TradingView Lightweight Charts
        </a>{' '}
        5.4
      </footer>
    </div>
  );
}
