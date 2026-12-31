import type { AutoscaleInfo, LogicalRange } from 'lightweight-charts';
import { useCallback, useEffect, useRef, useState, type MutableRefObject } from 'react';
import { getRadarHistory, isMockRequested } from '../api/client';
import { pulseStreamManager } from '../api/stream';
import { CoreChartPane, type CoreChartHandle } from '../charts/CoreChartPane';
import { GexPriceRail, type GexRailRow } from '../components/gex/GexPriceRail';
import { TacticalHudOverlay } from '../components/TacticalHudOverlay';
import { useDrawingController, type ActiveTool, type FailedDrawingOp } from '../hooks/useDrawingController';
import {
  getDrawingPoints,
  requiredPointsForKind,
  type DrawingPayload,
  type DrawingPoint,
} from '../primitives/DrawingToolsPrimitive';
import { usePulseStore } from '../store/pulseStore';
import { syncBus } from '../store/syncBus';
import {
  DEFAULT_FIB_LEVELS,
  type BooleanOverlayKey,
  type DrawingRecord,
  type Timeframe,
} from '../types/pulse';

export const PULSE_TICKERS = [
  'SPX',
  'SPY',
  'QQQ',
  'IWM',
  'NVDA',
  'TSLA',
  'AAPL',
  'MSFT',
  'META',
  'AMD',
  'GOOGL',
  'AMZN',
  'MU',
  'SNDK',
] as const;
export const TICKER_PATTERN = /^[A-Z]{1,6}$/;
export const PULSE_TIMEFRAMES: Timeframe[] = ['1m', '5m', '15m', '1d'];

const TOOL_BUTTONS: Array<{ id: ActiveTool; label: string; title: string }> = [
  { id: 'select', label: '指针', title: '选择/拖动锚点 (Esc)' },
  { id: 'horizontal_line', label: '水平', title: '水平价位线' },
  { id: 'trend_line', label: '趋势', title: '趋势线' },
  { id: 'ray', label: '射线', title: '射线' },
  { id: 'rectangle', label: '矩形', title: '区域矩形' },
  { id: 'vertical_line', label: '竖线', title: '垂直时间线' },
  { id: 'price_range', label: '测距', title: '价格/百分比测距尺' },
  { id: 'fib_retracement', label: 'Fib', title: '斐波那契回撤 (0..1)' },
  { id: 'text_note', label: '文字', title: '文字标注' },
  { id: 'ohlc_snap_anchor', label: '锚点', title: 'OHLC 磁吸锚点' },
];

export interface ActivePaneBridge {
  getHandle: () => CoreChartHandle | null;
  getDrawings: () => DrawingRecord[];
  addDemoFib: () => DrawingRecord | null;
  updateDrawingPoints: (id: string, points: DrawingPoint[], persist?: boolean) => void;
  removeDrawingById: (id: string) => void;
  undoDrawing: () => void;
  redoDrawing: () => void;
  retryDrawingSync: () => Promise<void>;
  rollbackDrawings: () => Promise<void>;
  getFailedDrawingOps: () => FailedDrawingOp[];
  setGexMode: (mode: 'bars' | 'table') => void;
  setGexOpen: (open: boolean) => void;
}

export interface ChartWorkspacePaneProps {
  paneId: string;
  initialTicker?: string;
  initialDate?: string;
  initialTf?: Timeframe;
  linkGroup?: string;
  throttleMs?: number;
  compactHeader?: boolean;
  showGexDefault?: boolean;
  readOnlyMode?: boolean;
  globalAsOf?: string | null;
  drawerOpen?: boolean;
  onDrawerClose?: () => void;
  onRadarCursorTimeChange?: (sec: number | null) => void;
  bridgeRef?: MutableRefObject<ActivePaneBridge | null>;
}

export function ChartWorkspacePane({
  paneId,
  initialTicker = 'SPX',
  initialDate,
  initialTf = '1m',
  linkGroup = 'A',
  throttleMs = 250,
  compactHeader = false,
  showGexDefault = true,
  readOnlyMode = false,
  globalAsOf = null,
  drawerOpen = false,
  onDrawerClose,
  onRadarCursorTimeChange,
  bridgeRef,
}: ChartWorkspacePaneProps) {
  const resolvedInitialDate = initialDate ?? (isMockRequested() ? '2026-12-15' : '');
  const chartRef = useRef<CoreChartHandle | null>(null);
  const hadCustomPriceRangeRef = useRef(false);
  const [showGexRail, setShowGexRail] = useState(showGexDefault);
  const [gexMode, setGexMode] = useState<'bars' | 'table'>('bars');
  const [gexRows, setGexRows] = useState<GexRailRow[]>([]);
  const [customPriceRange, setCustomPriceRange] = useState<{ minValue: number; maxValue: number } | null>(null);
  const [invalidateToken, setInvalidateToken] = useState(0);
  const [radarMode, setRadarMode] = useState<'fixed' | 'rolling' | 'manual'>('fixed');
  const [radarCursorTime, setRadarCursorTime] = useState<number | null>(null);
  const [tickerQuery, setTickerQuery] = useState('');
  const [tickerInvalid, setTickerInvalid] = useState(false);

  const dragStateRef = useRef<{ id: string; handleIndex: number } | null>(null);
  const draftStartRef = useRef<DrawingPoint | null>(null);
  const applyingRemoteRangeRef = useRef(false);
  const lastTickBarTimeRef = useRef<string | number | null>(null);
  const overlayRefreshTimerRef = useRef<number | null>(null);

  const {
    capabilities,
    capabilitiesLoaded,
    panesById,
    ensurePane,
    setPaneContext,
    toggleOverlay,
    cycleResMinTier,
    refreshPaneDerivedOverlays,
    mergeRadarHistory,
    setPane0Metrics,
    setStreamStatus,
    fetchPaneView,
    applySnapshot,
    applyBarTick,
    applyFlowPatch,
    applyGexPatch,
    applyIgnitionEvent,
    applyRadarPatch,
    applyStatusPatch,
  } = usePulseStore();

  useEffect(() => {
    ensurePane(paneId, { ticker: initialTicker, date: resolvedInitialDate, tf: initialTf, asOf: globalAsOf });
  }, [ensurePane, paneId, initialTicker, resolvedInitialDate, initialTf, globalAsOf]);

  const pane = panesById[paneId];

  const availableTickers = Array.from(
    new Set([
      ...(pane?.data?.watchlist ?? []),
      ...PULSE_TICKERS,
      ...(pane?.ticker ? [pane.ticker] : []),
    ])
  );

  const submitTickerSearch = useCallback(
    (rawValue: string) => {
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
      if (normalized !== pane?.ticker) {
        setPaneContext(paneId, { ticker: normalized });
      }
    },
    [pane?.ticker, paneId, setPaneContext]
  );

  // Sync unified workspace replay cutoff into this pane
  useEffect(() => {
    if (!pane) return;
    if ((pane.asOf ?? null) !== (globalAsOf ?? null)) {
      setPaneContext(paneId, { asOf: globalAsOf ?? null });
    }
  }, [globalAsOf, pane, paneId, setPaneContext]);

  const drawCtrl = useDrawingController({
    ticker: pane?.ticker ?? initialTicker,
    canWrite: !readOnlyMode && capabilities.can_write_drawings,
    allowMockWrite: !readOnlyMode,
    backendOnline: capabilitiesLoaded,
  });

  useEffect(() => {
    if (!pane) return;
    setCustomPriceRange(null);
    setRadarCursorTime(null);
    void fetchPaneView(paneId);
  }, [pane?.ticker, pane?.date, pane?.tf, pane?.asOf, paneId, fetchPaneView]);

  // Register handle + subscribe to linkGroup range sync and jumpToTime
  useEffect(() => {
    const unsubRange = syncBus.onRange(linkGroup, (ev) => {
      if (ev.sourcePaneId === paneId || !ev.range) return;
      const handle = chartRef.current;
      if (!handle) return;
      applyingRemoteRangeRef.current = true;
      handle.setVisibleLogicalRange(ev.range);
      requestAnimationFrame(() => {
        applyingRemoteRangeRef.current = false;
      });
    });
    const unsubJump = syncBus.onJumpToTime(linkGroup, (unixSec) => {
      chartRef.current?.jumpToTime(unixSec);
    });
    return () => {
      unsubRange();
      unsubJump();
      syncBus.registerPaneHandle(paneId, null);
    };
  }, [linkGroup, paneId]);

  // Connect multiplexed SSE only when running against live v2 backend (not mock / replay / historical)
  useEffect(() => {
    lastTickBarTimeRef.current = null;
    if (overlayRefreshTimerRef.current !== null) {
      window.clearTimeout(overlayRefreshTimerRef.current);
      overlayRefreshTimerRef.current = null;
    }
    if (!pane || pane.dataSource !== 'v2' || pane.asOf || pane.data?.is_historical) return;
    const unsub = pulseStreamManager.subscribe(
      { ticker: pane.ticker, date: pane.date, tf: pane.tf, throttleMs },
      {
        onState: (st) => setStreamStatus(paneId, st),
        onSnapshot: (snap) => applySnapshot(paneId, snap, 'v2'),
        onBarTick: (ev) => {
          applyBarTick(paneId, ev);
          if (ev.tf === pane.tf) {
            chartRef.current?.updateBarTick(ev.bar);
            // When a new candle opens, refresh derived overlays (V1 resonance / VWAP / OR30 / ICT / pulse_markers)
            if (lastTickBarTimeRef.current !== null && ev.bar.time !== lastTickBarTimeRef.current) {
              if (overlayRefreshTimerRef.current !== null) {
                window.clearTimeout(overlayRefreshTimerRef.current);
              }
              overlayRefreshTimerRef.current = window.setTimeout(() => {
                overlayRefreshTimerRef.current = null;
                void refreshPaneDerivedOverlays(paneId);
              }, 2000);
            }
            lastTickBarTimeRef.current = ev.bar.time;
          }
        },
        onFlowPatch: (ev) => applyFlowPatch(paneId, ev),
        onGexPatch: (ev) => applyGexPatch(paneId, ev),
        onIgnitionEvent: (ev) => applyIgnitionEvent(paneId, ev),
        onRadarPatch: (ev) => applyRadarPatch(paneId, ev),
        onStatusPatch: (ev) => applyStatusPatch(paneId, ev),
      }
    );
    return () => {
      if (overlayRefreshTimerRef.current !== null) {
        window.clearTimeout(overlayRefreshTimerRef.current);
        overlayRefreshTimerRef.current = null;
      }
      unsub();
    };
  }, [
    pane?.ticker,
    pane?.date,
    pane?.tf,
    pane?.asOf,
    pane?.dataSource,
    pane?.data?.is_historical,
    paneId,
    throttleMs,
    setStreamStatus,
    applySnapshot,
    applyBarTick,
    applyFlowPatch,
    applyGexPatch,
    applyIgnitionEvent,
    applyRadarPatch,
    applyStatusPatch,
    refreshPaneDerivedOverlays,
  ]);

  // Fetch full 30-minute Radar rolling staircase history from /api/radar (read-only local archive)
  useEffect(() => {
    if (
      !pane ||
      pane.ticker !== 'SPX' ||
      pane.dataSource !== 'v2' ||
      !pane.data ||
      pane.lastError ||
      !pane.date ||
      pane.tf === '1d' ||
      !pane.overlayOpts.showRadar
    ) {
      return;
    }
    const controller = new AbortController();
    void getRadarHistory({ date: pane.date, asOf: pane.asOf, signal: controller.signal }).then(
      (report) => {
        if (!controller.signal.aborted && report) {
          mergeRadarHistory(paneId, report);
        }
      }
    );
    return () => controller.abort();
  }, [
    paneId,
    pane?.ticker,
    pane?.date,
    pane?.asOf,
    pane?.tf,
    pane?.dataSource,
    Boolean(pane?.data),
    pane?.lastError,
    pane?.overlayOpts.showRadar,
    mergeRadarHistory,
  ]);

  // Rescale Y-axis immediately when switching Radar mode (fixed <-> rolling)
  useEffect(() => {
    chartRef.current?.refreshPriceScale();
  }, [radarMode]);

  // Disable chart pan-drag while placing/dragging a drawing tool
  useEffect(() => {
    chartRef.current?.setScrollEnabled(drawCtrl.activeTool === 'select' && !dragStateRef.current);
  }, [drawCtrl.activeTool]);

  // Custom autoscale provider: manual GEX drag/zoom -> Radar band -> gexFullRange
  const customAutoscaleProvider = useCallback(
    (original: () => AutoscaleInfo | null): AutoscaleInfo | null => {
      if (customPriceRange && customPriceRange.maxValue > customPriceRange.minValue) {
        return {
          priceRange: { minValue: customPriceRange.minValue, maxValue: customPriceRange.maxValue },
          margins: { above: 0, below: 0 },
        };
      }
      const res = original();
      if (!res?.priceRange || !pane || pane.tf === '1d') return res;
      let minV = res.priceRange.minValue;
      let maxV = res.priceRange.maxValue;
      if (pane.overlayOpts.showRadar && pane.data?.radar) {
        const rv = pane.data.radar[radarMode];
        if (rv && rv.quality === 'OK') {
          minV = Math.min(minV, rv.lower);
          maxV = Math.max(maxV, rv.upper);
        }
      }
      if (showGexRail && pane.overlayOpts.gexFullRange) {
        for (const r of gexRows) {
          if (Number.isFinite(r.strike)) {
            minV = Math.min(minV, r.strike);
            maxV = Math.max(maxV, r.strike);
          }
        }
        const gs = pane.data?.gex_live?.summary;
        for (const px of [gs?.king_strike_usd, gs?.call_wall_strike_usd, gs?.put_wall_strike_usd, gs?.gamma_flip_usd]) {
          if (typeof px === 'number' && Number.isFinite(px)) {
            minV = Math.min(minV, px);
            maxV = Math.max(maxV, px);
          }
        }
        const pad = Math.max(2, (maxV - minV) * 0.04);
        return { priceRange: { minValue: minV - pad, maxValue: maxV + pad }, margins: { above: 0, below: 0 } };
      }
      return { priceRange: { minValue: minV, maxValue: maxV }, margins: { above: 0.08, below: 0.08 } };
    },
    [customPriceRange, pane, radarMode, showGexRail, gexRows]
  );

  useEffect(() => {
    if (customPriceRange) {
      hadCustomPriceRangeRef.current = true;
      chartRef.current?.setPriceVisibleRange(customPriceRange);
      setInvalidateToken((t) => t + 1);
    } else if (hadCustomPriceRangeRef.current) {
      hadCustomPriceRangeRef.current = false;
      chartRef.current?.setPriceVisibleRange(null);
      setInvalidateToken((t) => t + 1);
    }
  }, [customPriceRange]);

  useEffect(() => {
    if (!customPriceRange) {
      chartRef.current?.refreshPriceScale(true);
    }
    setInvalidateToken((t) => t + 1);
  }, [pane?.overlayOpts.gexFullRange, pane?.overlayOpts.showRadar, showGexRail]);

  useEffect(() => {
    if (!customPriceRange) {
      chartRef.current?.refreshPriceScale(false);
    }
    setInvalidateToken((t) => t + 1);
  }, [gexRows]);

  // Expose pane bridge for parent debug/inspection hooks
  useEffect(() => {
    if (!bridgeRef) return;
    bridgeRef.current = {
      getHandle: () => chartRef.current,
      getDrawings: () => drawCtrl.drawings,
      addDemoFib: () => {
        const bars = pane?.data?.bars_1m ?? [];
        if (bars.length < 2) return null;
        const b1 = bars[0];
        const b2 = bars[Math.min(bars.length - 1, Math.max(1, Math.min(130, bars.length - 1)))];
        return drawCtrl.addDrawing('fib_retracement', [
          { time: Number(b1.time), price: b1.low },
          { time: Number(b2.time), price: b2.high },
        ]);
      },
      updateDrawingPoints: (id, pts, persist = true) => drawCtrl.updateDrawingPoints(id, pts, persist),
      removeDrawingById: (id) => drawCtrl.removeDrawingById(id),
      undoDrawing: () => drawCtrl.undo(),
      redoDrawing: () => drawCtrl.redo(),
      retryDrawingSync: () => drawCtrl.retryFailedOps(),
      rollbackDrawings: () => drawCtrl.rollbackToServer(),
      getFailedDrawingOps: () => drawCtrl.failedOps,
      setGexMode: (m: 'bars' | 'table') => setGexMode(m),
      setGexOpen: (open: boolean) => setShowGexRail(open),
    };
  });

  const handleVisibleLogicalRangeChange = useCallback(
    (range: LogicalRange | null) => {
      if (applyingRemoteRangeRef.current || !range) return;
      syncBus.emitRange(linkGroup, paneId, range);
    },
    [linkGroup, paneId]
  );

  const handlePlotPointerDown = useCallback(
    (ev: { x: number; y: number; button: number }) => {
      if (ev.button !== 0 || !pane || pane.tf === '1d') return;
      const handle = chartRef.current;
      if (!handle) return;

      if (drawCtrl.activeTool === 'select') {
        const hit = handle.hitTestDrawing(ev.x, ev.y);
        if (hit) {
          drawCtrl.setSelectedId(hit.id);
          if (hit.handleIndex !== null && drawCtrl.editable) {
            dragStateRef.current = { id: hit.id, handleIndex: hit.handleIndex };
            handle.setScrollEnabled(false);
          }
        } else {
          drawCtrl.setSelectedId(null);
        }
        return;
      }

      if (!drawCtrl.editable) return;
      const pt = handle.pointFromPlotCoords(ev.x, ev.y, drawCtrl.magnetEnabled);
      if (!pt) return;

      if (requiredPointsForKind(drawCtrl.activeTool) === 1) {
        let label: string | undefined;
        if (drawCtrl.activeTool === 'text_note') {
          const input = window.prompt('输入标注文字（不支持 HTML 标签）：', '关键位');
          if (input === null) return;
          label = input;
        }
        drawCtrl.addDrawing(drawCtrl.activeTool, [pt], label ? { label } : undefined);
        drawCtrl.setActiveTool('select');
        return;
      }

      if (!draftStartRef.current) {
        draftStartRef.current = pt;
        drawCtrl.setDraft({
          id: '__draft__',
          ticker: pane.ticker,
          kind: drawCtrl.activeTool,
          payload: { points: [pt, pt], levels: [...DEFAULT_FIB_LEVELS], color: '#60a5fa' },
        });
      } else {
        drawCtrl.addDrawing(drawCtrl.activeTool, [draftStartRef.current, pt]);
        draftStartRef.current = null;
        drawCtrl.setDraft(null);
        drawCtrl.setActiveTool('select');
      }
    },
    [pane, drawCtrl]
  );

  const handlePlotPointerMove = useCallback(
    (ev: { x: number; y: number; buttons: number }) => {
      const handle = chartRef.current;
      if (!handle) return;

      if (dragStateRef.current) {
        const pt = handle.pointFromPlotCoords(ev.x, ev.y, drawCtrl.magnetEnabled);
        if (!pt) return;
        const target = drawCtrl.drawings.find((d) => d.id === dragStateRef.current?.id);
        if (!target) return;
        const nextPts = getDrawingPoints(target).slice();
        nextPts[dragStateRef.current.handleIndex] = pt;
        drawCtrl.updateDrawingPoints(target.id, nextPts, false);
        return;
      }

      if (draftStartRef.current && drawCtrl.activeTool !== 'select') {
        const pt = handle.pointFromPlotCoords(ev.x, ev.y, drawCtrl.magnetEnabled);
        if (!pt || !pane) return;
        drawCtrl.setDraft({
          id: '__draft__',
          ticker: pane.ticker,
          kind: drawCtrl.activeTool,
          payload: { points: [draftStartRef.current, pt], levels: [...DEFAULT_FIB_LEVELS], color: '#60a5fa' },
        });
        return;
      }

      if (drawCtrl.activeTool === 'select' && ev.buttons === 0) {
        const hit = handle.hitTestDrawing(ev.x, ev.y);
        drawCtrl.setHoveredId(hit?.id ?? null);
      }
    },
    [drawCtrl, pane]
  );

  const handlePlotPointerUp = useCallback(() => {
    if (!dragStateRef.current) return;
    const { id } = dragStateRef.current;
    dragStateRef.current = null;
    chartRef.current?.setScrollEnabled(true);
    const target = drawCtrl.drawings.find((d) => d.id === id);
    if (target) drawCtrl.updateDrawingPoints(id, getDrawingPoints(target), true);
  }, [drawCtrl]);

  if (!pane) return null;

  const overlayButtons: Array<{ key: BooleanOverlayKey; label: string }> = [
    { key: 'showVwap', label: 'VWAP' },
    { key: 'showMa', label: '均线9/20' },
    { key: 'showOr30', label: 'OR30' },
    { key: 'showMagnet', label: 'GEX线' },
    { key: 'showRadar', label: 'Radar' },
    { key: 'showIct', label: 'ICT' },
    { key: 'showAmtBoxes', label: '箱体' },
    { key: 'showHud', label: 'HUD' },
    { key: 'showIgnition', label: 'V2点火' },
    { key: 'showPulseMarkers', label: '原始Pulse' },
    { key: 'showFlowPane', label: 'Flow' },
    { key: 'showMicroPane', label: 'Micro' },
    { key: 'showText', label: '标签' },
  ];

  const selectedFib = drawCtrl.selectedDrawing?.kind === 'fib_retracement' ? drawCtrl.selectedDrawing : null;
  const selectedFibPayload = (selectedFib?.payload ?? {}) as DrawingPayload;
  const selectedFibHidden = new Set(selectedFibPayload.hidden_levels ?? []);

  return (
    <div className={`pd-pane-root${compactHeader ? ' is-compact' : ''}`} data-testid={`chart-pane-${paneId}`}>
      {!compactHeader && (
        <div className="pd-toolbar">
          <div className="pd-group">
            <select
              className="pd-sel-mini"
              aria-label="选择标的"
              value={pane.ticker}
              onChange={(e) => setPaneContext(paneId, { ticker: e.target.value })}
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
                className={`pd-ticker-search${tickerInvalid ? ' is-invalid' : ''}`}
                list={`ticker-list-${paneId}`}
                placeholder="搜代码…"
                aria-label="搜索标的"
                data-testid="ticker-search-input"
                maxLength={8}
                autoComplete="off"
                spellCheck={false}
                value={tickerQuery}
                onChange={(e) => {
                  const next = e.target.value.toUpperCase();
                  setTickerQuery(next);
                  if (tickerInvalid) setTickerInvalid(false);
                  if (availableTickers.includes(next) && TICKER_PATTERN.test(next) && next !== pane.ticker) {
                    const inputType = (e.nativeEvent as InputEvent | undefined)?.inputType;
                    if (!inputType || inputType === 'insertReplacementText') {
                      submitTickerSearch(next);
                    }
                  }
                }}
                onKeyDown={(e) => {
                  if (e.key === 'Escape') {
                    setTickerQuery('');
                    setTickerInvalid(false);
                    (e.currentTarget as HTMLInputElement).blur();
                  }
                }}
              />
              <datalist id={`ticker-list-${paneId}`}>
                {availableTickers.map((tk) => (
                  <option key={tk} value={tk} />
                ))}
              </datalist>
            </form>
            <input
              type="date"
              className="pd-date-picker"
              aria-label="选择交易日"
              data-testid="pane-date-picker"
              value={pane.date}
              disabled={Boolean(globalAsOf)}
              onChange={(e) => {
                const next = e.target.value;
                if (/^\d{4}-\d{2}-\d{2}$/.test(next)) {
                  setPaneContext(paneId, { date: next, autoFollowDate: false });
                }
              }}
            />
            {!pane.autoFollowDate && !globalAsOf && (
              <button
                type="button"
                className="pd-btn"
                data-testid="pane-date-latest"
                onClick={() => setPaneContext(paneId, { date: '', autoFollowDate: true })}
              >
                最新
              </button>
            )}
            <span className="pd-pane-spot">
              {pane.data?.spot != null ? pane.data.spot.toFixed(2) : '--'}
            </span>
            {PULSE_TIMEFRAMES.map((tf) => (
              <button
                key={tf}
                type="button"
                className={`pd-btn${pane.tf === tf ? ' active' : ''}`}
                onClick={() => setPaneContext(paneId, { tf })}
              >
                {tf}
              </button>
            ))}
            <button
              type="button"
              className="pd-btn"
              onClick={() => {
                setCustomPriceRange(null);
                chartRef.current?.setPriceVisibleRange(null);
                chartRef.current?.resetViewport();
                setInvalidateToken((t) => t + 1);
              }}
            >
              重置
            </button>
            {pane.overlayOpts.showRadar && pane.ticker === 'SPX' && pane.tf !== '1d' && (
              <>
                <button
                  type="button"
                  className={`pd-btn${radarMode === 'fixed' ? ' active' : ''}`}
                  onClick={() => setRadarMode('fixed')}
                >
                  固定带
                </button>
                <button
                  type="button"
                  className={`pd-btn${radarMode === 'rolling' ? ' active' : ''}`}
                  onClick={() => setRadarMode('rolling')}
                >
                  滚动带
                </button>
              </>
            )}
          </div>

          <div className="pd-group">
            {overlayButtons.map((b) => (
              <button
                key={b.key}
                type="button"
                className={`pd-btn${pane.overlayOpts[b.key] ? ' active' : ''}`}
                onClick={() => toggleOverlay(paneId, b.key)}
              >
                {pane.overlayOpts[b.key] ? '☑' : '☐'} {b.label}
              </button>
            ))}
            <button
              type="button"
              className={`pd-btn${pane.overlayOpts.resMinTier > 0 ? ' active' : ''}`}
              data-testid="toggle-res-tier"
              title="切换 V1 多指标共振过滤级别 (≥2 → ≥3 → 关)"
              onClick={() => cycleResMinTier(paneId)}
            >
              {pane.overlayOpts.resMinTier === 2
                ? '☑ V1共振≥2'
                : pane.overlayOpts.resMinTier === 3
                  ? '☑ V1共振≥3'
                  : '☐ V1共振'}
            </button>
            <button
              type="button"
              className={`pd-btn${showGexRail ? ' active' : ''}`}
              data-testid="toggle-gex-rail"
              onClick={() => setShowGexRail((v) => !v)}
            >
              {showGexRail ? '☑' : '☐'} GEX侧栏
            </button>
          </div>
        </div>
      )}

      {compactHeader && drawerOpen && (
        <div className="mob-drawer" data-testid="mobile-layer-drawer">
          <div className="mob-drawer-head">
            <span>图层与视图（默认只读）</span>
            <button type="button" className="pd-btn" onClick={onDrawerClose}>
              收起
            </button>
          </div>
          <div className="mob-drawer-grid">
            {overlayButtons.map((b) => (
              <button
                key={b.key}
                type="button"
                className={`pd-btn${pane.overlayOpts[b.key] ? ' active' : ''}`}
                onClick={() => toggleOverlay(paneId, b.key)}
              >
                {pane.overlayOpts[b.key] ? '☑' : '☐'} {b.label}
              </button>
            ))}
            <button
              type="button"
              className={`pd-btn${pane.overlayOpts.resMinTier > 0 ? ' active' : ''}`}
              onClick={() => cycleResMinTier(paneId)}
            >
              {pane.overlayOpts.resMinTier === 2
                ? '☑ V1共振≥2'
                : pane.overlayOpts.resMinTier === 3
                  ? '☑ V1共振≥3'
                  : '☐ V1共振'}
            </button>
            <button
              type="button"
              className="pd-btn"
              onClick={() => {
                setCustomPriceRange(null);
                chartRef.current?.setPriceVisibleRange(null);
                chartRef.current?.resetViewport();
                setInvalidateToken((t) => t + 1);
                onDrawerClose?.();
              }}
            >
              重置视图
            </button>
          </div>
        </div>
      )}

      {selectedFib && drawCtrl.editable && (
        <div className="pd-fib-bar" data-testid="fib-config-bar">
          <span>斐波那契水平：</span>
          {(selectedFibPayload.levels?.length ? selectedFibPayload.levels : [...DEFAULT_FIB_LEVELS]).map((lv) => {
            const on = !selectedFibHidden.has(lv);
            return (
              <button
                key={lv}
                type="button"
                className={`rail-btn${on ? ' active' : ''}`}
                onClick={() => drawCtrl.toggleFibLevel(selectedFib.id, lv)}
              >
                {lv}
              </button>
            );
          })}
        </div>
      )}

      {pane.lastError && (
        <div className="pd-error" role="alert" data-testid="pane-error-banner">
          数据读取异常：{pane.lastError}（已清空旧快照，请勿据此操作）
        </div>
      )}

      {drawCtrl.writeError && (
        <div className="pd-error" role="alert" data-testid="drawing-error-banner">
          <span>{drawCtrl.writeError}</span>
          {drawCtrl.failedOps.length > 0 && (
            <button
              type="button"
              className="rail-btn"
              data-testid="drawing-retry-btn"
              style={{ marginLeft: 8 }}
              onClick={() => void drawCtrl.retryFailedOps()}
            >
              重试同步
            </button>
          )}
          <button
            type="button"
            className="rail-btn"
            data-testid="drawing-rollback-btn"
            style={{ marginLeft: 6 }}
            onClick={() => void drawCtrl.rollbackToServer()}
          >
            回滚服务端
          </button>
        </div>
      )}

      <div className="pd-pane-stage">
        {!compactHeader && drawCtrl.editable && (
          <nav className="pd-draw-bar" aria-label="画线工具栏" data-testid="drawing-toolbar">
            {TOOL_BUTTONS.map((tool) => (
              <button
                key={tool.id}
                type="button"
                className={`pd-tool-btn${drawCtrl.activeTool === tool.id ? ' active' : ''}`}
                title={tool.title}
                onClick={() => {
                  draftStartRef.current = null;
                  drawCtrl.setDraft(null);
                  drawCtrl.setActiveTool(tool.id);
                }}
              >
                {tool.label}
              </button>
            ))}
            <div className="pd-draw-sep" />
            <button
              type="button"
              className={`pd-tool-btn${drawCtrl.magnetEnabled ? ' active' : ''}`}
              title="OHLC 磁吸开关"
              onClick={() => drawCtrl.setMagnetEnabled((v) => !v)}
            >
              磁吸
            </button>
            <button type="button" className="pd-tool-btn" title="撤销" disabled={!drawCtrl.canUndo} onClick={drawCtrl.undo}>
              撤销
            </button>
            <button type="button" className="pd-tool-btn" title="重做" disabled={!drawCtrl.canRedo} onClick={drawCtrl.redo}>
              重做
            </button>
            <button
              type="button"
              className="pd-tool-btn"
              title="删除选中画线"
              disabled={!drawCtrl.selectedId}
              onClick={drawCtrl.removeSelected}
            >
              删除
            </button>
          </nav>
        )}

        <div className={`pd-chart-wrap${pane.loading && pane.data ? ' is-reloading' : ''}`}>
          {pane.loading && pane.data && (
            <div className="pd-reloading-badge" aria-live="polite">
              回放更新中…
            </div>
          )}
          <CoreChartPane
            ref={(inst) => {
              chartRef.current = inst;
              syncBus.registerPaneHandle(paneId, inst);
            }}
            data={pane.data}
            tf={pane.tf}
            overlayOpts={pane.overlayOpts}
            radarMode={radarMode}
            radarCursorTime={radarCursorTime}
            drawings={drawCtrl.drawings}
            draftDrawing={drawCtrl.draft}
            selectedDrawingId={drawCtrl.selectedId}
            hoveredDrawingId={drawCtrl.hoveredId}
            customAutoscaleProvider={customAutoscaleProvider}
            onPane0MetricsChange={(metrics) => {
              setPane0Metrics(paneId, metrics);
              setInvalidateToken((t) => t + 1);
            }}
            onPriceScaleInvalidated={() => setInvalidateToken((t) => t + 1)}
            onVisibleLogicalRangeChange={handleVisibleLogicalRangeChange}
            onCrosshairMove={(ev) => {
              const nextSec = pane.ticker === 'SPX' && typeof ev.time === 'number' ? ev.time : null;
              setRadarCursorTime(nextSec);
              onRadarCursorTimeChange?.(nextSec);
            }}
            onPlotPointerDown={handlePlotPointerDown}
            onPlotPointerMove={handlePlotPointerMove}
            onPlotPointerUp={handlePlotPointerUp}
          />
          <TacticalHudOverlay
            data={pane.data}
            visible={pane.overlayOpts.showHud && pane.tf !== '1d'}
            defaultCollapsed={compactHeader}
          />
        </div>

        {showGexRail && (
          <GexPriceRail
            ticker={pane.ticker}
            date={pane.date}
            tf={pane.tf}
            spot={pane.data?.spot ?? null}
            gexLive={pane.data?.gex_live}
            gexDiag={pane.data?.gex_diag}
            asOf={pane.asOf}
            pane0Metrics={pane.pane0Metrics}
            gexFullRange={pane.overlayOpts.gexFullRange}
            customPriceRange={customPriceRange}
            invalidateToken={invalidateToken}
            refreshToken={pane.gexRev}
            priceToCoordinate={(p) => chartRef.current?.priceToCoordinate(p) ?? null}
            coordinateToPrice={(y) => chartRef.current?.coordinateToPrice(y) ?? null}
            getPriceVisibleRange={() => chartRef.current?.getPriceVisibleRange() ?? null}
            onToggleFullRange={() => {
              setCustomPriceRange(null);
              toggleOverlay(paneId, 'gexFullRange');
            }}
            onCustomPriceRangeChange={setCustomPriceRange}
            onRowsChange={setGexRows}
            forcedMode={gexMode}
            onModeChange={setGexMode}
          />
        )}
      </div>
    </div>
  );
}
