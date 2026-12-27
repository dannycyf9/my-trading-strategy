import { useEffect } from 'react';
import { isMockRequested } from '../api/client';
import type { PopoutPanelKind } from '../api/runtime';
import { ChartWorkspacePane } from '../panels/ChartWorkspacePane';
import { FlowOverviewPanel } from '../panels/FlowOverviewPanel';
import { IgnitionDeskPanel } from '../panels/IgnitionDeskPanel';
import { SpxForecastPanel } from '../panels/SpxForecastPanel';
import { VolatilityPanel } from '../panels/VolatilityPanel';
import { usePulseStore } from '../store/pulseStore';
import { syncBus } from '../store/syncBus';

const PANEL_TITLES: Record<PopoutPanelKind, string> = {
  chart: '独立图表副屏',
  flow: '大单全景副屏',
  ignition: '点火与结构副屏',
  forecast: 'SPX 预测副屏',
  volatility: '波动率副屏',
};

export interface PopoutShellProps {
  panel: PopoutPanelKind;
  ticker: string;
  date: string;
  asOf: string | null;
}

export function PopoutShell({ panel, ticker, date, asOf }: PopoutShellProps) {
  const paneId = `popout_${panel}`;
  const pane = usePulseStore((s) => s.panesById[paneId]);
  const ensurePane = usePulseStore((s) => s.ensurePane);
  const fetchPaneView = usePulseStore((s) => s.fetchPaneView);

  useEffect(() => {
    const resolvedDate = date || (isMockRequested() ? '2026-12-15' : '');
    ensurePane(paneId, {
      ticker,
      date: resolvedDate,
      tf: '1m',
      asOf,
      autoFollowDate: !asOf,
    });
  }, [ensurePane, paneId, ticker, date, asOf]);

  useEffect(() => {
    if (panel === 'ignition' && pane) {
      void fetchPaneView(paneId);
    }
  }, [panel, pane?.ticker, pane?.date, pane?.asOf, paneId, fetchPaneView]);

  const activeDate = pane?.date || date || '';

  return (
    <div className="pd-app" data-testid={`popout-shell-${panel}`}>
      <header className="pd-topbar">
        <div className="pd-group">
          <span className="pd-logo">{PANEL_TITLES[panel]}</span>
          <span className="pd-pill">{ticker}</span>
          <span className="pd-pill">{activeDate || '当日会话'}</span>
          {asOf && <span className="pd-pill warn">回放 {asOf}</span>}
        </div>
        <div className="pd-group">
          <span className="pd-pill">独立副屏 · 只读观察</span>
        </div>
      </header>

      <main className="pd-stage" style={{ flexDirection: 'column', overflow: 'hidden' }}>
        {panel === 'chart' && (
          <ChartWorkspacePane
            paneId={paneId}
            initialTicker={ticker}
            initialDate={activeDate || undefined}
            initialTf="1m"
            linkGroup="POPOUT"
            showGexDefault={true}
            readOnlyMode={false}
            globalAsOf={asOf}
          />
        )}
        {panel === 'flow' && (
          <FlowOverviewPanel ticker={ticker} date={activeDate} asOf={asOf} />
        )}
        {panel === 'ignition' && (
          <IgnitionDeskPanel
            data={pane?.data ?? null}
            onJumpToTime={(sec) => syncBus.emitJumpToTime('POPOUT', sec)}
          />
        )}
        {panel === 'forecast' && (
          <SpxForecastPanel activeDate={activeDate} asOf={asOf} />
        )}
        {panel === 'volatility' && (
          <VolatilityPanel ticker={ticker} date={activeDate} asOf={asOf} />
        )}
      </main>

      <footer className="pd-footer">
        <span>Nightwatch Pulse · 仅本地观察，非交易建议</span>
        <span>
          Charts powered by{' '}
          <a href="https://www.tradingview.com/" target="_blank" rel="noopener noreferrer">
            TradingView Lightweight Charts
          </a>{' '}
          5.4 (Apache-2.0)
        </span>
      </footer>
    </div>
  );
}
