import {
  DockviewReact,
  type DockviewApi,
  type DockviewReadyEvent,
  type IDockviewPanelProps,
} from 'dockview';
import 'dockview/dist/styles/dockview.css';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type MutableRefObject,
} from 'react';
import { getWorkspaces, isMockRequested, normalizeAsOf, putWorkspace } from '../api/client';
import { openPopoutPanel } from '../api/runtime';
import type { CoreChartHandle } from '../charts/CoreChartPane';
import { GlobalReplayBar } from '../components/GlobalReplayBar';
import {
  ChartWorkspacePane,
  type ActivePaneBridge,
} from '../panels/ChartWorkspacePane';
import { FlowOverviewPanel } from '../panels/FlowOverviewPanel';
import { IgnitionDeskPanel } from '../panels/IgnitionDeskPanel';
import { SpxForecastPanel } from '../panels/SpxForecastPanel';
import { VolatilityPanel } from '../panels/VolatilityPanel';
import { usePulseStore } from '../store/pulseStore';
import { syncBus } from '../store/syncBus';
import type { DrawingRecord, PulseViewResponse, Timeframe } from '../types/pulse';
import { formatCompactUsd } from '../utils/indicators';

export type WorkspacePresetId = 'spx_main' | 'multi_ticker' | 'replay_forecast';

interface WorkspaceCtxValue {
  activeTicker: string;
  activeDate: string;
  activeFlowRev: number;
  activeData: PulseViewResponse | null;
  globalAsOf: string | null;
  canWriteDrawings: boolean;
  mainBridgeRef: MutableRefObject<ActivePaneBridge | null>;
  onRadarCursorTimeChange: (sec: number | null) => void;
}

const WorkspaceContext = createContext<WorkspaceCtxValue | null>(null);

function useWsCtx(): WorkspaceCtxValue {
  const ctx = useContext(WorkspaceContext);
  if (!ctx) throw new Error('WorkspaceContext missing');
  return ctx;
}

function DockChartPanel({
  params,
}: IDockviewPanelProps<{
  paneId: string;
  initialTicker?: string;
  initialDate?: string;
  initialTf?: Timeframe;
  linkGroup?: string;
  showGexDefault?: boolean;
}>) {
  const ctx = useWsCtx();
  const paneId = params?.paneId ?? 'main';
  return (
    <ChartWorkspacePane
      paneId={paneId}
      initialTicker={params?.initialTicker ?? 'SPX'}
      initialDate={params?.initialDate}
      initialTf={params?.initialTf ?? '1m'}
      linkGroup={params?.linkGroup ?? 'A'}
      showGexDefault={params?.showGexDefault ?? paneId === 'main'}
      readOnlyMode={false}
      globalAsOf={ctx.globalAsOf}
      bridgeRef={paneId === 'main' ? ctx.mainBridgeRef : undefined}
      onRadarCursorTimeChange={paneId === 'main' ? ctx.onRadarCursorTimeChange : undefined}
    />
  );
}

function DockFlowPanel() {
  const ctx = useWsCtx();
  return (
    <FlowOverviewPanel
      ticker={ctx.activeTicker}
      date={ctx.activeDate}
      asOf={ctx.globalAsOf}
      refreshToken={ctx.activeFlowRev}
    />
  );
}

function DockIgnitionPanel() {
  const ctx = useWsCtx();
  return (
    <IgnitionDeskPanel
      data={ctx.activeData}
      onJumpToTime={(sec) => syncBus.emitJumpToTime('A', sec)}
    />
  );
}

function DockForecastPanel() {
  const ctx = useWsCtx();
  return <SpxForecastPanel activeDate={ctx.activeDate} asOf={ctx.globalAsOf} />;
}

function DockVolatilityPanel() {
  const ctx = useWsCtx();
  return <VolatilityPanel ticker={ctx.activeTicker} date={ctx.activeDate} asOf={ctx.globalAsOf} />;
}

const DOCK_COMPONENTS = {
  chart: DockChartPanel,
  flow: DockFlowPanel,
  ignition: DockIgnitionPanel,
  forecast: DockForecastPanel,
  volatility: DockVolatilityPanel,
};

function applyLayoutPreset(api: DockviewApi, preset: WorkspacePresetId): void {
  api.clear();
  const defaultDate = isMockRequested() ? '2026-12-15' : undefined;
  if (preset === 'spx_main') {
    const main = api.addPanel({
      id: 'chart_main',
      component: 'chart',
      title: 'SPX 1m 主图',
      params: {
        paneId: 'main',
        initialTicker: 'SPX',
        initialDate: defaultDate,
        initialTf: '1m',
        linkGroup: 'A',
        showGexDefault: true,
      },
    });
    const flow = api.addPanel({
      id: 'panel_flow',
      component: 'flow',
      title: '大单全景',
      initialWidth: 360,
      position: { referencePanel: main, direction: 'right' },
    });
    api.addPanel({
      id: 'panel_ignition',
      component: 'ignition',
      title: '点火与结构',
      inactive: true,
      position: { referencePanel: flow, direction: 'within' },
    });
    api.addPanel({
      id: 'panel_forecast',
      component: 'forecast',
      title: 'SPX 预测',
      inactive: true,
      position: { referencePanel: flow, direction: 'within' },
    });
    api.addPanel({
      id: 'panel_volatility',
      component: 'volatility',
      title: '波动率',
      inactive: true,
      position: { referencePanel: flow, direction: 'within' },
    });
    flow.api.setActive();
    return;
  }

  if (preset === 'multi_ticker') {
    const spx = api.addPanel({
      id: 'chart_main',
      component: 'chart',
      title: 'SPX 1m',
      params: {
        paneId: 'main',
        initialTicker: 'SPX',
        initialDate: defaultDate,
        initialTf: '1m',
        linkGroup: 'A',
        showGexDefault: false,
      },
    });
    const spy = api.addPanel({
      id: 'chart_spy',
      component: 'chart',
      title: 'SPY 1m',
      position: { referencePanel: spx, direction: 'right' },
      params: {
        paneId: 'spy_pane',
        initialTicker: 'SPY',
        initialDate: defaultDate,
        initialTf: '1m',
        linkGroup: 'A',
        showGexDefault: false,
      },
    });
    api.addPanel({
      id: 'chart_qqq',
      component: 'chart',
      title: 'QQQ 5m',
      position: { referencePanel: spx, direction: 'below' },
      params: {
        paneId: 'qqq_pane',
        initialTicker: 'QQQ',
        initialDate: defaultDate,
        initialTf: '5m',
        linkGroup: 'A',
        showGexDefault: false,
      },
    });
    const flow = api.addPanel({
      id: 'panel_flow',
      component: 'flow',
      title: '大单全景',
      position: { referencePanel: spy, direction: 'below' },
    });
    api.addPanel({
      id: 'panel_ignition',
      component: 'ignition',
      title: '点火与结构',
      inactive: true,
      position: { referencePanel: flow, direction: 'within' },
    });
    flow.api.setActive();
    return;
  }

  // replay_forecast
  const main = api.addPanel({
    id: 'chart_main',
    component: 'chart',
    title: 'SPX 1m 复盘',
    params: {
      paneId: 'main',
      initialTicker: 'SPX',
      initialDate: defaultDate,
      initialTf: '1m',
      linkGroup: 'A',
      showGexDefault: false,
    },
  });
  const fc = api.addPanel({
    id: 'panel_forecast',
    component: 'forecast',
    title: 'SPX 预测',
    initialWidth: 380,
    position: { referencePanel: main, direction: 'right' },
  });
  const flow = api.addPanel({
    id: 'panel_flow',
    component: 'flow',
    title: '大单全景',
    initialWidth: 340,
    position: { referencePanel: fc, direction: 'right' },
  });
  api.addPanel({
    id: 'panel_ignition',
    component: 'ignition',
    title: '点火与结构',
    inactive: true,
    position: { referencePanel: flow, direction: 'within' },
  });
  flow.api.setActive();
}

export interface DesktopWorkspaceProps {
  onSwitchView?: (mode: 'desktop' | 'mobile') => void;
}

declare global {
  interface Window {
    __PULSE_M2_DEBUG__?: {
      getHandle: () => CoreChartHandle | null;
      getMetrics: () => ReturnType<CoreChartHandle['getPane0Metrics']>;
      setPane0Height: (px: number) => void;
    };
    __PULSE_DEBUG__?: {
      getHandle: () => CoreChartHandle | null;
      getMetrics: () => ReturnType<CoreChartHandle['getPane0Metrics']>;
      setPane0Height: (px: number) => void;
      getGexStrikeY: (strike: number) => number | null;
      addDemoFib: () => DrawingRecord | null;
      getDrawings: () => DrawingRecord[];
      updateDrawingPoints?: (id: string, points: Array<{ time: number; price: number }>, persist?: boolean) => void;
      removeDrawingById?: (id: string) => void;
      undoDrawing?: () => void;
      redoDrawing?: () => void;
      retryDrawingSync?: () => Promise<void>;
      rollbackDrawings?: () => Promise<void>;
      getFailedDrawingOps?: () => Array<{ id: string; op: string; error: string }>;
      setGexMode: (mode: 'bars' | 'table') => void;
      setGexOpen: (open: boolean) => void;
      setRightTab: (tab: 'flow' | 'ignition' | 'forecast' | 'vol') => void;
      enterReplayAt: (iso: string) => void;
      exitReplay: () => void;
      applyPreset?: (id: WorkspacePresetId) => void;
      getDockPanelIds?: () => string[];
      getShellMode?: () => 'desktop' | 'mobile';
      getPaneLogicalRange?: (paneId: string) => { from: number; to: number } | null;
      setPaneLogicalRange?: (paneId: string, range: { from: number; to: number }) => void;
    };
  }
}

export function DesktopWorkspace({ onSwitchView }: DesktopWorkspaceProps) {
  const dockApiRef = useRef<DockviewApi | null>(null);
  const mainBridgeRef = useRef<ActivePaneBridge | null>(null);
  const [activePreset, setActivePreset] = useState<WorkspacePresetId>('spx_main');
  const [globalAsOf, setGlobalAsOfState] = useState<string | null>(null);
  const [radarCursorTime, setRadarCursorTime] = useState<number | null>(null);
  const [saveNotice, setSaveNotice] = useState<string | null>(null);

  const capabilities = usePulseStore((s) => s.capabilities);
  const mainPane = usePulseStore((s) => s.panesById.main);
  const setAllPanesAsOf = usePulseStore((s) => s.setAllPanesAsOf);
  const setPaneContext = usePulseStore((s) => s.setPaneContext);

  const setGlobalAsOf = useCallback(
    (iso: string | null) => {
      const norm = normalizeAsOf(iso);
      setAllPanesAsOf(norm); // Synchronously purge stale pane snapshots BEFORE next render
      setGlobalAsOfState(norm);
    },
    [setAllPanesAsOf]
  );

  const applyPreset = useCallback((preset: WorkspacePresetId) => {
    setActivePreset(preset);
    if (dockApiRef.current) applyLayoutPreset(dockApiRef.current, preset);
  }, []);

  const handleReady = useCallback((event: DockviewReadyEvent) => {
    dockApiRef.current = event.api;
    if (isMockRequested()) {
      applyLayoutPreset(event.api, 'spx_main');
      return;
    }
    getWorkspaces('desktop')
      .then((res) => {
        const saved = res.workspaces?.find((w) => w.id === 'desktop_default');
        if (saved?.layout && Object.keys(saved.layout).length > 0) {
          try {
            event.api.fromJSON(saved.layout as unknown as Parameters<DockviewApi['fromJSON']>[0]);
            const ids = new Set(event.api.panels.map((p) => p.id));
            if (ids.has('chart_spy')) setActivePreset('multi_ticker');
            else if (ids.has('panel_forecast') && !ids.has('panel_volatility')) setActivePreset('replay_forecast');
            else setActivePreset('spx_main');
            return;
          } catch {
            // Fall back to default preset if serialized layout is incompatible.
          }
        }
        applyLayoutPreset(event.api, 'spx_main');
      })
      .catch(() => {
        applyLayoutPreset(event.api, 'spx_main');
      });
  }, []);

  const handleSaveLayout = useCallback(async () => {
    const api = dockApiRef.current;
    if (!api || !capabilities.can_write_workspaces) return;
    try {
      await putWorkspace({
        id: 'desktop_default',
        name: 'Desktop Default',
        device_kind: 'desktop',
        layout: api.toJSON() as unknown as Record<string, unknown>,
      });
      setSaveNotice('已保存');
      window.setTimeout(() => setSaveNotice(null), 1800);
    } catch {
      setSaveNotice('保存失败');
      window.setTimeout(() => setSaveNotice(null), 2200);
    }
  }, [capabilities.can_write_workspaces]);

  const activeTicker = mainPane?.ticker ?? 'SPX';
  const activeDate = mainPane?.date ?? (isMockRequested() ? '2026-12-15' : '');

  // M6 native desktop keyboard shortcuts (ignored while typing in form controls)
  useEffect(() => {
    const onKeyDown = (ev: KeyboardEvent) => {
      const target = ev.target as HTMLElement | null;
      const tag = target?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || target?.isContentEditable) return;

      if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === 's') {
        if (capabilities.can_write_workspaces) {
          ev.preventDefault();
          void handleSaveLayout();
        }
        return;
      }
      if (ev.metaKey || ev.ctrlKey || ev.altKey) return;

      if (ev.key === '1') setPaneContext('main', { tf: '1m' });
      else if (ev.key === '2') setPaneContext('main', { tf: '5m' });
      else if (ev.key === '3') setPaneContext('main', { tf: '15m' });
      else if (ev.key === '4') setPaneContext('main', { tf: '1d' });
      else if (ev.key === 'r' || ev.key === '0') {
        syncBus.getPaneHandle('main')?.resetViewport();
      } else if (ev.key === 'R' && ev.shiftKey) {
        if (globalAsOf) {
          setGlobalAsOf(null);
        } else {
          const bars = mainPane?.data?.bars_1m ?? [];
          const last = bars.length ? bars[bars.length - 1] : null;
          if (last && typeof last.time === 'number') {
            const start = Math.max(Number(bars[0].time), last.time + 60 - 1800);
            setGlobalAsOf(new Date(start * 1000).toISOString().replace('.000Z', 'Z'));
          }
        }
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [capabilities.can_write_workspaces, handleSaveLayout, setPaneContext, globalAsOf, setGlobalAsOf, mainPane?.data?.bars_1m]);

  const wsCtx = useMemo<WorkspaceCtxValue>(
    () => ({
      activeTicker,
      activeDate,
      activeFlowRev: mainPane?.flowRev ?? 0,
      activeData: mainPane?.data ?? null,
      globalAsOf,
      canWriteDrawings: capabilities.can_write_drawings,
      mainBridgeRef,
      onRadarCursorTimeChange: setRadarCursorTime,
    }),
    [activeTicker, activeDate, mainPane?.flowRev, mainPane?.data, globalAsOf, capabilities.can_write_drawings]
  );

  // Preserve M2/M3/M4 debug hooks and extend with M5 Dockview helpers
  useEffect(() => {
    const baseDebug = {
      getHandle: () => syncBus.getPaneHandle('main') ?? mainBridgeRef.current?.getHandle() ?? null,
      getMetrics: () =>
        (syncBus.getPaneHandle('main') ?? mainBridgeRef.current?.getHandle())?.getPane0Metrics() ?? null,
      setPane0Height: (px: number) => {
        (syncBus.getPaneHandle('main') ?? mainBridgeRef.current?.getHandle())?.setPane0Height(px);
      },
    };
    window.__PULSE_M2_DEBUG__ = baseDebug;
    window.__PULSE_DEBUG__ = {
      ...baseDebug,
      getGexStrikeY: (strike: number) => {
        const gex = (window as unknown as Record<string, { getStrikeRenderedY?: (s: number) => number | null }>).__PULSE_GEX_RAIL__;
        return gex?.getStrikeRenderedY?.(strike) ?? null;
      },
      addDemoFib: () => mainBridgeRef.current?.addDemoFib() ?? null,
      getDrawings: () => mainBridgeRef.current?.getDrawings() ?? [],
      updateDrawingPoints: (id, pts, persist = true) => mainBridgeRef.current?.updateDrawingPoints(id, pts, persist),
      removeDrawingById: (id) => mainBridgeRef.current?.removeDrawingById(id),
      undoDrawing: () => mainBridgeRef.current?.undoDrawing(),
      redoDrawing: () => mainBridgeRef.current?.redoDrawing(),
      retryDrawingSync: () => mainBridgeRef.current?.retryDrawingSync() ?? Promise.resolve(),
      rollbackDrawings: () => mainBridgeRef.current?.rollbackDrawings() ?? Promise.resolve(),
      getFailedDrawingOps: () => mainBridgeRef.current?.getFailedDrawingOps() ?? [],
      setGexMode: (mode: 'bars' | 'table') => mainBridgeRef.current?.setGexMode(mode),
      setGexOpen: (open: boolean) => mainBridgeRef.current?.setGexOpen(open),
      setRightTab: (tab: 'flow' | 'ignition' | 'forecast' | 'vol') => {
        const api = dockApiRef.current;
        if (!api) return;
        const idMap: Record<typeof tab, [string, string, string]> = {
          flow: ['panel_flow', 'flow', '大单全景'],
          ignition: ['panel_ignition', 'ignition', '点火与结构'],
          forecast: ['panel_forecast', 'forecast', 'SPX 预测'],
          vol: ['panel_volatility', 'volatility', '波动率'],
        };
        const [id, comp, title] = idMap[tab];
        const existing = api.getPanel(id);
        if (existing) {
          existing.api.setActive();
        } else {
          const created = api.addPanel({ id, component: comp, title });
          created.api.setActive();
        }
      },
      enterReplayAt: (iso: string) => setGlobalAsOf(iso),
      exitReplay: () => setGlobalAsOf(null),
      applyPreset,
      getDockPanelIds: () => dockApiRef.current?.panels.map((p) => p.id) ?? [],
      getShellMode: () => 'desktop',
      getPaneLogicalRange: (paneId: string) =>
        syncBus.getPaneHandle(paneId)?.chart()?.timeScale().getVisibleLogicalRange() ?? null,
      setPaneLogicalRange: (paneId: string, range: { from: number; to: number }) =>
        syncBus
          .getPaneHandle(paneId)
          ?.setVisibleLogicalRange(range as unknown as Parameters<CoreChartHandle['setVisibleLogicalRange']>[0]),
    };
    return () => {
      delete window.__PULSE_M2_DEBUG__;
      delete window.__PULSE_DEBUG__;
    };
  }, [applyPreset, setGlobalAsOf]);

  const sourceLabel =
    mainPane?.dataSource === 'mock'
      ? 'MOCK 合成'
      : mainPane?.dataSource === 'v2'
        ? mainPane.data?.is_historical
          ? 'API v2 · 历史'
          : 'API v2'
        : mainPane?.lastError
          ? 'API 异常'
          : '载入中';
  const sourceCls =
    mainPane?.dataSource === 'mock'
      ? 'warn'
      : mainPane?.lastError
        ? 'err'
        : mainPane?.dataSource === 'v2'
          ? mainPane.data?.is_historical
            ? ''
            : 'ok'
          : '';
  const streamStatus = mainPane?.streamStatus ?? 'CLOSED';
  const fs = mainPane?.data?.flow_summary;

  return (
    <WorkspaceContext.Provider value={wsCtx}>
      <div className="pd-app" data-testid="desktop-workspace">
        <header className="pd-topbar">
          <div className="pd-group">
            <span className="pd-logo">PULSE DESKTOP · M5</span>
            <button
              type="button"
              className={`pd-btn${activePreset === 'spx_main' ? ' active' : ''}`}
              data-testid="preset-spx-main"
              onClick={() => applyPreset('spx_main')}
            >
              SPX 盘中主力
            </button>
            <button
              type="button"
              className={`pd-btn${activePreset === 'multi_ticker' ? ' active' : ''}`}
              data-testid="preset-multi-ticker"
              onClick={() => applyPreset('multi_ticker')}
            >
              多标的联动
            </button>
            <button
              type="button"
              className={`pd-btn${activePreset === 'replay_forecast' ? ' active' : ''}`}
              data-testid="preset-replay-forecast"
              onClick={() => applyPreset('replay_forecast')}
            >
              复盘+预测并排
            </button>
            {capabilities.can_write_workspaces && (
              <button
                type="button"
                className="pd-btn"
                data-testid="save-layout-btn"
                onClick={() => void handleSaveLayout()}
              >
                {saveNotice ?? '保存布局'}
              </button>
            )}
            <button
              type="button"
              className="pd-btn"
              data-testid="popout-forecast-btn"
              title="在新窗口打开 SPX 预测（多屏）"
              onClick={() =>
                void openPopoutPanel({
                  panel: 'forecast',
                  title: 'SPX 预测 · 副屏',
                  ticker: activeTicker,
                  date: activeDate,
                  asOf: globalAsOf,
                })
              }
            >
              预测副屏
            </button>
            <button
              type="button"
              className="pd-btn"
              data-testid="popout-flow-btn"
              title="在新窗口打开大单全景（多屏）"
              onClick={() =>
                void openPopoutPanel({
                  panel: 'flow',
                  title: `${activeTicker} 大单全景 · 副屏`,
                  ticker: activeTicker,
                  date: activeDate,
                  asOf: globalAsOf,
                })
              }
            >
              大单副屏
            </button>
          </div>

          <div className="pd-group">
            <span className={`pd-pill ${sourceCls}`} data-testid="desktop-source-pill">
              {sourceLabel}
            </span>
            <span className={`pd-pill ${streamStatus === 'OPEN' ? 'ok' : streamStatus === 'RECONNECTING' ? 'err' : ''}`}>
              SSE: {streamStatus}
            </span>
            <span className="pd-pill">
              权限: {capabilities.device_scope === 'desktop_local' ? '本地可写' : isMockRequested() ? '模拟可写' : '只读'}
            </span>
            {fs && (
              <span className="pd-pill">
                Call {formatCompactUsd(fs.total_call_usd, false)} · Put {formatCompactUsd(fs.total_put_usd, false)}
              </span>
            )}
            {onSwitchView && (
              <button type="button" className="pd-btn" onClick={() => onSwitchView('mobile')}>
                手机视图
              </button>
            )}
          </div>
        </header>

        <GlobalReplayBar
          sessionKey={`${activeTicker}|${activeDate}`}
          sessionDateEt={activeDate}
          bars1m={mainPane?.data?.bars_1m ?? []}
          asOf={globalAsOf}
          radarCursorTime={radarCursorTime}
          panelTimestamps={mainPane?.data?.panel_timestamps}
          streamStatus={streamStatus}
          isHistorical={mainPane?.data?.is_historical}
          mode={mainPane?.data?.mode}
          dataSource={mainPane?.dataSource}
          causalCutoffIso={mainPane?.data?.causal_cutoff_iso}
          serverNowIso={mainPane?.data?.generated_at}
          onSetAsOf={setGlobalAsOf}
        />

        <div className="pd-dock-wrap">
          <DockviewReact
            className="dockview-theme-dark pulse-dockview"
            components={DOCK_COMPONENTS}
            onReady={handleReady}
          />
        </div>

        <footer className="pd-footer">
          <span>Nightwatch Pulse · 仅本地观察，非交易建议 · {activeDate || '--'}</span>
          <span>
            Charts powered by{' '}
            <a href="https://www.tradingview.com/" target="_blank" rel="noopener noreferrer">
              TradingView Lightweight Charts
            </a>{' '}
            5.4 (Apache-2.0)
          </span>
        </footer>
      </div>
    </WorkspaceContext.Provider>
  );
}
