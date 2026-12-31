import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  LineStyle,
  createChart,
  createSeriesMarkers,
  type AutoscaleInfo,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type IPaneApi,
  type IPriceLine,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type LineData,
  type LogicalRange,
  type SeriesMarker,
  type Time,
} from 'lightweight-charts';
import { forwardRef, useEffect, useImperativeHandle, useRef } from 'react';
import {
  DrawingToolsPrimitive,
  type DrawingPoint,
} from '../primitives/DrawingToolsPrimitive';
import { IctOverlayPrimitive } from '../primitives/IctOverlayPrimitive';
import { IgnitionCalloutPrimitive } from '../primitives/IgnitionCalloutPrimitive';
import { RadarBandPrimitive } from '../primitives/RadarBandPrimitive';
import type {
  CandleBar,
  DrawingRecord,
  OverlayOptions,
  Pane0Metrics,
  PulseViewResponse,
  Timeframe,
} from '../types/pulse';
import { computeEmaSeries, computeSmaSeries, formatCompactFlowAxis, formatEtTime } from '../utils/indicators';

export interface CoreChartReadyContext {
  chart: IChartApi;
  candleSeries: ISeriesApi<'Candlestick', Time>;
  pane0: IPaneApi<Time>;
}

export interface CoreChartHandle {
  chart: () => IChartApi | null;
  candleSeries: () => ISeriesApi<'Candlestick', Time> | null;
  updateBarTick: (bar: CandleBar) => void;
  setVisibleLogicalRange: (range: LogicalRange) => void;
  jumpToTime: (unixSec: number) => void;
  resetViewport: () => void;
  priceToCoordinate: (price: number) => number | null;
  coordinateToPrice: (y: number) => number | null;
  timeToCoordinate: (time: number | string) => number | null;
  setPane0Height: (px: number) => void;
  getPane0Metrics: () => Pane0Metrics | null;
  refreshPriceScale: (forceAutoScale?: boolean) => void;
  getPriceVisibleRange: () => { minValue: number; maxValue: number } | null;
  setPriceVisibleRange: (range: { minValue: number; maxValue: number } | null) => void;
  hitTestDrawing: (x: number, y: number) => { id: string; handleIndex: number | null } | null;
  pointFromPlotCoords: (x: number, y: number, snap?: boolean) => DrawingPoint | null;
  setScrollEnabled: (enabled: boolean) => void;
}

export interface CoreChartPaneProps {
  data: PulseViewResponse | null;
  tf: Timeframe;
  overlayOpts: OverlayOptions;
  radarMode?: 'fixed' | 'rolling' | 'manual';
  radarCursorTime?: number | null;
  drawings?: readonly DrawingRecord[];
  draftDrawing?: DrawingRecord | null;
  selectedDrawingId?: string | null;
  hoveredDrawingId?: string | null;
  customAutoscaleProvider?: (original: () => AutoscaleInfo | null) => AutoscaleInfo | null;
  onChartReady?: (ctx: CoreChartReadyContext) => void;
  onPane0MetricsChange?: (metrics: Pane0Metrics) => void;
  onPriceScaleInvalidated?: () => void;
  onCrosshairMove?: (ev: { time: number | string | null; price: number | null; paneIndex: number | null }) => void;
  onVisibleLogicalRangeChange?: (range: LogicalRange | null) => void;
  onPlotPointerDown?: (ev: { x: number; y: number; button: number; shiftKey: boolean }) => void;
  onPlotPointerMove?: (ev: { x: number; y: number; buttons: number }) => void;
  onPlotPointerUp?: () => void;
}

function getActiveBars(data: PulseViewResponse | null, tf: Timeframe): CandleBar[] {
  if (!data) return [];
  if (tf === '1d') return data.bars_1d ?? [];
  if (tf === '15m') return data.bars_15m ?? [];
  if (tf === '5m') return data.bars_5m ?? [];
  return data.bars_1m ?? [];
}

function toLineData(points: Array<{ time: number | string; value?: number }>): Array<LineData<Time> | { time: Time }> {
  return points.map((p) =>
    p.value !== undefined && Number.isFinite(p.value)
      ? { time: p.time as Time, value: p.value }
      : { time: p.time as Time }
  );
}

export const CoreChartPane = forwardRef<CoreChartHandle, CoreChartPaneProps>(function CoreChartPane(
  {
    data,
    tf,
    overlayOpts,
    radarMode = 'fixed',
    radarCursorTime = null,
    drawings = [],
    draftDrawing = null,
    selectedDrawingId = null,
    hoveredDrawingId = null,
    customAutoscaleProvider,
    onChartReady,
    onPane0MetricsChange,
    onPriceScaleInvalidated,
    onCrosshairMove,
    onVisibleLogicalRangeChange,
    onPlotPointerDown,
    onPlotPointerMove,
    onPlotPointerUp,
  },
  ref
) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candleRef = useRef<ISeriesApi<'Candlestick', Time> | null>(null);
  const markersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const priceLinesRef = useRef<IPriceLine[]>([]);
  const seriesRef = useRef<{
    vwap?: ISeriesApi<'Line', Time>;
    vwapUp1?: ISeriesApi<'Line', Time>;
    vwapDn1?: ISeriesApi<'Line', Time>;
    vwapUp2?: ISeriesApi<'Line', Time>;
    vwapDn2?: ISeriesApi<'Line', Time>;
    sma9?: ISeriesApi<'Line', Time>;
    ema20?: ISeriesApi<'Line', Time>;
    sessMid?: ISeriesApi<'Line', Time>;
    flowCall?: ISeriesApi<'Histogram', Time>;
    flowPut?: ISeriesApi<'Histogram', Time>;
    flowCum?: ISeriesApi<'Line', Time>;
    microZ?: ISeriesApi<'Line', Time>;
  }>({});
  const pane0ObserverRef = useRef<ResizeObserver | null>(null);
  const metricsRef = useRef<Pane0Metrics | null>(null);
  const lastContextKeyRef = useRef<string>('');
  const prevBarsMetaRef = useRef<{ contextKey: string; count: number; firstTime: number | string | null; lastTime: number | string | null }>({
    contextKey: '',
    count: 0,
    firstTime: null,
    lastTime: null,
  });
  const autoscaleFnRef = useRef(customAutoscaleProvider);
  autoscaleFnRef.current = customAutoscaleProvider;

  const radarPrimRef = useRef<RadarBandPrimitive | null>(null);
  const ictPrimRef = useRef<IctOverlayPrimitive | null>(null);
  const ignPrimRef = useRef<IgnitionCalloutPrimitive | null>(null);
  const drawPrimRef = useRef<DrawingToolsPrimitive | null>(null);
  const activeBarsRef = useRef<CandleBar[]>([]);

  const cbCrosshairRef = useRef(onCrosshairMove);
  cbCrosshairRef.current = onCrosshairMove;
  const cbRangeRef = useRef(onVisibleLogicalRangeChange);
  cbRangeRef.current = onVisibleLogicalRangeChange;
  const cbMetricsRef = useRef(onPane0MetricsChange);
  cbMetricsRef.current = onPane0MetricsChange;
  const cbReadyRef = useRef(onChartReady);
  cbReadyRef.current = onChartReady;
  const cbInvalidateRef = useRef(onPriceScaleInvalidated);
  cbInvalidateRef.current = onPriceScaleInvalidated;

  const emitPane0Metrics = () => {
    const chart = chartRef.current;
    if (!chart) return;
    const panes = chart.panes();
    const p0 = panes[0];
    if (!p0) return;
    const size = chart.paneSize(0);
    const metrics: Pane0Metrics = {
      width: Math.round(size.width),
      height: Math.round(p0.getHeight()),
      plotLeftOffset: Math.round(chart.priceScale('left', 0).width()),
      rightScaleWidth: Math.round(chart.priceScale('right', 0).width()),
      timeScaleHeight: Math.round(chart.timeScale().height()),
    };
    metricsRef.current = metrics;
    cbMetricsRef.current?.(metrics);
    cbInvalidateRef.current?.();
  };

  useImperativeHandle(ref, () => ({
    chart: () => chartRef.current,
    candleSeries: () => candleRef.current,
    updateBarTick: (bar) => {
      candleRef.current?.update({
        time: bar.time as Time,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
      });
    },
    setVisibleLogicalRange: (range) => {
      chartRef.current?.timeScale().setVisibleLogicalRange(range);
    },
    jumpToTime: (unixSec) => {
      if (tf === '1d') return;
      chartRef.current?.timeScale().setVisibleRange({
        from: (unixSec - 900) as Time,
        to: (unixSec + 600) as Time,
      });
    },
    resetViewport: () => {
      chartRef.current?.priceScale('right', 0).setAutoScale(true);
      chartRef.current?.timeScale().fitContent();
    },
    priceToCoordinate: (price) => candleRef.current?.priceToCoordinate(price) ?? null,
    coordinateToPrice: (y) => candleRef.current?.coordinateToPrice(y) ?? null,
    timeToCoordinate: (time) => chartRef.current?.timeScale().timeToCoordinate(time as Time) ?? null,
    setPane0Height: (px) => {
      const p0 = chartRef.current?.panes()[0];
      if (!p0) return;
      p0.setHeight(px);
      requestAnimationFrame(() => {
        emitPane0Metrics();
        cbInvalidateRef.current?.();
      });
    },
    getPane0Metrics: () => metricsRef.current,
    refreshPriceScale: (forceAutoScale = false) => {
      const ps = chartRef.current?.priceScale('right', 0);
      const isAuto = ps?.options().autoScale ?? true;
      if (forceAutoScale) {
        ps?.setAutoScale(true);
      }
      if (forceAutoScale || isAuto) {
        candleRef.current?.applyOptions({
          autoscaleInfoProvider: (original: () => AutoscaleInfo | null) =>
            autoscaleFnRef.current ? autoscaleFnRef.current(original) : original(),
        });
      }
      requestAnimationFrame(() => cbInvalidateRef.current?.());
    },
    getPriceVisibleRange: () => {
      const vr = chartRef.current?.priceScale('right', 0).getVisibleRange();
      if (!vr || !Number.isFinite(vr.from) || !Number.isFinite(vr.to) || vr.to <= vr.from) return null;
      return { minValue: vr.from, maxValue: vr.to };
    },
    setPriceVisibleRange: (range) => {
      const ps = chartRef.current?.priceScale('right', 0);
      if (!ps) return;
      if (range && Number.isFinite(range.minValue) && Number.isFinite(range.maxValue) && range.maxValue > range.minValue) {
        ps.setVisibleRange({ from: range.minValue, to: range.maxValue });
      } else {
        ps.setAutoScale(true);
        candleRef.current?.applyOptions({
          autoscaleInfoProvider: (original: () => AutoscaleInfo | null) =>
            autoscaleFnRef.current ? autoscaleFnRef.current(original) : original(),
        });
      }
      requestAnimationFrame(() => cbInvalidateRef.current?.());
    },
    hitTestDrawing: (x, y) => drawPrimRef.current?.hitTestDrawing(x, y) ?? null,
    pointFromPlotCoords: (x, y, snap = false) => {
      if (snap) {
        const snapped = drawPrimRef.current?.snapToOhlc(x, y, activeBarsRef.current);
        if (snapped) return snapped;
      }
      const chart = chartRef.current;
      const series = candleRef.current;
      if (!chart || !series) return null;
      const t = chart.timeScale().coordinateToTime(x);
      const p = series.coordinateToPrice(y);
      if (typeof t !== 'number' || p === null || !Number.isFinite(p)) return null;
      return { time: t, price: Number(p.toFixed(2)) };
    },
    setScrollEnabled: (enabled) => {
      chartRef.current?.applyOptions({
        handleScroll: { pressedMouseMove: enabled },
      });
    },
  }));

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const chart = createChart(el, {
      width: Math.max(200, el.clientWidth),
      height: Math.max(240, el.clientHeight),
      layout: {
        background: { type: ColorType.Solid, color: '#080d16' },
        textColor: '#94a3b8',
        attributionLogo: false, // Equivalent visible attribution & link live in app footer
        panes: {
          enableResize: true,
          separatorColor: '#1d2a42',
          separatorHoverColor: '#3b82f6',
        },
      },
      grid: {
        vertLines: { color: '#111a2b' },
        horzLines: { color: '#111a2b' },
      },
      timeScale: {
        timeVisible: true,
        secondsVisible: false,
        borderColor: '#1d2a42',
        tickMarkFormatter: (t: Time) => formatEtTime(t as number | string, false),
      },
      localization: {
        timeFormatter: (t: Time) => formatEtTime(t as number | string, true),
      },
      leftPriceScale: { visible: false },
      rightPriceScale: { borderColor: '#1d2a42', minimumWidth: 74 },
      crosshair: { mode: CrosshairMode.Normal },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: '#10b981',
      downColor: '#ef4444',
      borderVisible: false,
      wickUpColor: '#10b981',
      wickDownColor: '#ef4444',
      autoscaleInfoProvider: (original: () => AutoscaleInfo | null) =>
        autoscaleFnRef.current ? autoscaleFnRef.current(original) : original(),
    });
    const markers = createSeriesMarkers(candleSeries, []);

    const vwap = chart.addSeries(LineSeries, { color: '#22d3ee', lineWidth: 2, priceLineVisible: false, lastValueVisible: false });
    const vwapUp1 = chart.addSeries(LineSeries, { color: 'rgba(34,211,238,0.45)', lineWidth: 1, lineStyle: LineStyle.Dashed, priceLineVisible: false, lastValueVisible: false });
    const vwapDn1 = chart.addSeries(LineSeries, { color: 'rgba(34,211,238,0.45)', lineWidth: 1, lineStyle: LineStyle.Dashed, priceLineVisible: false, lastValueVisible: false });
    const vwapUp2 = chart.addSeries(LineSeries, { color: 'rgba(129,140,248,0.40)', lineWidth: 1, lineStyle: LineStyle.Dotted, priceLineVisible: false, lastValueVisible: false });
    const vwapDn2 = chart.addSeries(LineSeries, { color: 'rgba(129,140,248,0.40)', lineWidth: 1, lineStyle: LineStyle.Dotted, priceLineVisible: false, lastValueVisible: false });
    const sma9 = chart.addSeries(LineSeries, { color: '#facc15', lineWidth: 1, priceLineVisible: false, lastValueVisible: false });
    const ema20 = chart.addSeries(LineSeries, { color: '#38bdf8', lineWidth: 1, priceLineVisible: false, lastValueVisible: false });
    const sessMid = chart.addSeries(LineSeries, { color: 'rgba(226,232,240,0.62)', lineWidth: 1, lineStyle: LineStyle.Dotted, priceLineVisible: false, lastValueVisible: false });

    // Pane 1: Option Flow Call/Put on compact right scale + cumulative net C-P on overlay scale (keeps leftPriceScale hidden!).
    const flowCall = chart.addSeries(
      HistogramSeries,
      {
        color: 'rgba(16,185,129,0.78)',
        priceFormat: { type: 'custom', formatter: formatCompactFlowAxis, minMove: 1 },
      },
      1
    );
    const flowPut = chart.addSeries(
      HistogramSeries,
      {
        color: 'rgba(239,68,68,0.78)',
        priceFormat: { type: 'custom', formatter: formatCompactFlowAxis, minMove: 1 },
      },
      1
    );
    const flowCum = chart.addSeries(
      LineSeries,
      {
        color: '#3b82f6',
        lineWidth: 2,
        priceScaleId: 'cum_overlay',
        priceLineVisible: false,
        lastValueVisible: false,
      },
      1
    );
    chart.priceScale('cum_overlay', 1).applyOptions({ scaleMargins: { top: 0.12, bottom: 0.12 } });
    chart.priceScale('right', 1).applyOptions({ minimumWidth: 74, borderColor: '#1d2a42' });

    // Pane 2: Optional Microstructure z60 (created lazily visible/hidden via setVisible)
    const microZ = chart.addSeries(
      LineSeries,
      { color: '#f59e0b', lineWidth: 2, title: 'z60', priceLineVisible: false },
      2
    );

    const panes = chart.panes();
    panes[0]?.setStretchFactor(3);
    panes[1]?.setStretchFactor(1);
    panes[2]?.setStretchFactor(0.8);
    panes[2]?.setVisible(false);

    // Attach 4 native M3 IPanePrimitives onto Pane 0
    const radarPrim = new RadarBandPrimitive();
    const ictPrim = new IctOverlayPrimitive();
    const ignPrim = new IgnitionCalloutPrimitive();
    const drawPrim = new DrawingToolsPrimitive();
    radarPrim.bindSeries(candleSeries);
    ictPrim.bindSeries(candleSeries);
    ignPrim.bindSeries(candleSeries);
    drawPrim.bindSeries(candleSeries);
    panes[0]?.attachPrimitive(radarPrim);
    panes[0]?.attachPrimitive(ictPrim);
    panes[0]?.attachPrimitive(ignPrim);
    panes[0]?.attachPrimitive(drawPrim);
    radarPrimRef.current = radarPrim;
    ictPrimRef.current = ictPrim;
    ignPrimRef.current = ignPrim;
    drawPrimRef.current = drawPrim;

    chartRef.current = chart;
    candleRef.current = candleSeries;
    markersRef.current = markers;
    seriesRef.current = { vwap, vwapUp1, vwapDn1, vwapUp2, vwapDn2, sma9, ema20, sessMid, flowCall, flowPut, flowCum, microZ };

    // AR-03 Guardrail: Observe Pane 0 HTMLElement directly because LWC 5.4 pane separator drags
    // do not emit timeScale logical/time/size events.
    const pane0El = panes[0]?.getHTMLElement();
    if (pane0El && typeof ResizeObserver !== 'undefined') {
      const p0Obs = new ResizeObserver(() => emitPane0Metrics());
      p0Obs.observe(pane0El);
      pane0ObserverRef.current = p0Obs;
    }

    const containerObs = new ResizeObserver(() => {
      if (!containerRef.current || !chartRef.current) return;
      chartRef.current.resize(
        Math.max(200, containerRef.current.clientWidth),
        Math.max(240, containerRef.current.clientHeight)
      );
      emitPane0Metrics();
    });
    containerObs.observe(el);

    chart.subscribeCrosshairMove((param) => {
      const price = param.seriesData?.get(candleSeries) as CandlestickData<Time> | undefined;
      cbCrosshairRef.current?.({
        time: (param.time ?? null) as number | string | null,
        price: price?.close ?? null,
        paneIndex: param.paneIndex ?? null,
      });
    });

    chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      cbRangeRef.current?.(range);
      cbInvalidateRef.current?.();
    });

    if (panes[0]) {
      cbReadyRef.current?.({ chart, candleSeries, pane0: panes[0] });
    }
    requestAnimationFrame(emitPane0Metrics);

    return () => {
      pane0ObserverRef.current?.disconnect();
      pane0ObserverRef.current = null;
      containerObs.disconnect();
      if (panes[0]) {
        panes[0].detachPrimitive(radarPrim);
        panes[0].detachPrimitive(ictPrim);
        panes[0].detachPrimitive(ignPrim);
        panes[0].detachPrimitive(drawPrim);
      }
      radarPrimRef.current = null;
      ictPrimRef.current = null;
      ignPrimRef.current = null;
      drawPrimRef.current = null;
      markers.detach();
      chart.remove();
      chartRef.current = null;
      candleRef.current = null;
      markersRef.current = null;
      priceLinesRef.current = [];
      seriesRef.current = {};
    };
  }, []);

  // Sync pane visibility with overlayOpts
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const panes = chart.panes();
    const showFlow = overlayOpts.showFlowPane && tf !== '1d';
    const showMicro = overlayOpts.showMicroPane && tf !== '1d';
    panes[1]?.setVisible(showFlow);
    panes[2]?.setVisible(showMicro);
    requestAnimationFrame(emitPane0Metrics);
  }, [overlayOpts.showFlowPane, overlayOpts.showMicroPane, tf]);

  // Populate series data & markers
  useEffect(() => {
    const chart = chartRef.current;
    const candleSeries = candleRef.current;
    const s = seriesRef.current;
    if (!chart || !candleSeries) return;

    const bars = getActiveBars(data, tf);
    activeBarsRef.current = bars;
    const contextKey = data ? `${data.ticker}|${data.session_date_et}|${tf}` : '';
    const isContextSwitch = contextKey !== '' && contextKey !== lastContextKeyRef.current;
    const prevMeta = prevBarsMetaRef.current;
    const prevLogical = !isContextSwitch ? chart.timeScale().getVisibleLogicalRange() : null;
    const wasAtRightEdge =
      prevLogical !== null && prevMeta.count > 0 && prevLogical.to >= prevMeta.count - 1.5;

    const candleData: CandlestickData<Time>[] = bars.map((b) => ({
      time: b.time as Time,
      open: b.open,
      high: b.high,
      low: b.low,
      close: b.close,
    }));
    candleSeries.setData(candleData);

    // Markers (v5 API)
    const nextMarkers: SeriesMarker<Time>[] = [];
    if (data && tf !== '1d') {
      const markerStep = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
      if (overlayOpts.showPulseMarkers) {
        const ignList = overlayOpts.showIgnition ? (data.ignitions ?? null) : null;
        for (const m of data.pulse_markers ?? []) {
          if (
            ignList &&
            m.state === 'TREND_IGNITION' &&
            ignList.some((e) => e.ts_ms === m.ts_ms && (Number(e.level) || 0) >= 2)
          ) {
            continue;
          }
          const rawSec = Math.floor(m.ts_ms / 1000);
          const bt = rawSec - (rawSec % markerStep);
          const bull = m.direction === 'BULL';
          nextMarkers.push({
            time: bt as Time,
            position: bull ? 'belowBar' : 'aboveBar',
            color: bull ? '#10b981' : '#ef4444',
            shape: bull ? 'arrowUp' : 'arrowDown',
            text: overlayOpts.showText ? m.label : '',
          });
        }
      }
      if (overlayOpts.showIct) {
        for (const sw of data.ict?.sweeps ?? []) {
          const isBull = sw.kind === 'SSL_SWEEP';
          nextMarkers.push({
            time: (sw.time - (sw.time % markerStep)) as Time,
            position: isBull ? 'belowBar' : 'aboveBar',
            color: '#a78bfa',
            shape: 'circle',
            text: overlayOpts.showText ? sw.label : '',
            size: 1,
          });
        }
        for (const ds of data.dual_sweep?.events ?? []) {
          const isBull = ds.direction === 'BULL';
          const col = ds.sibling_solo_high_trap
            ? '#f59e0b'
            : ds.kind === 'DUAL_SWEEP_CONT'
              ? '#0284c7'
              : '#dc2626';
          nextMarkers.push({
            time: (ds.time - (ds.time % markerStep)) as Time,
            position: isBull ? 'belowBar' : 'aboveBar',
            color: col,
            shape: ds.kind === 'DUAL_SWEEP_CONT' ? 'square' : 'circle',
            text: overlayOpts.showText ? (ds.label ?? (isBull ? '双扫▲' : '双扫▼')) : '',
            size: 1,
          });
        }
        for (const sh of data.sh2_events ?? []) {
          const isBull = sh.direction === 'BULL';
          nextMarkers.push({
            time: (sh.time - (sh.time % markerStep)) as Time,
            position: isBull ? 'belowBar' : 'aboveBar',
            color: isBull ? '#22c55e' : '#ef4444',
            shape: isBull ? 'arrowUp' : 'arrowDown',
            text: overlayOpts.showText ? sh.label : '',
            size: 1,
          });
        }
      }
      nextMarkers.sort((a, b) => Number(a.time) - Number(b.time));
    }
    markersRef.current?.setMarkers(nextMarkers);

    // Price lines (GEX / OR30 / IB)
    for (const pl of priceLinesRef.current) candleSeries.removePriceLine(pl);
    priceLinesRef.current = [];
    const addLine = (price: number | null | undefined, title: string, color: string, lineWidth: 1 | 2 = 1, lineStyle = LineStyle.Dashed) => {
      if (typeof price !== 'number' || !Number.isFinite(price)) return;
      priceLinesRef.current.push(
        candleSeries.createPriceLine({ price, color, lineWidth, lineStyle, axisLabelVisible: true, title })
      );
    };
    if (data && tf !== '1d') {
      if (overlayOpts.showMagnet) {
        const gs = data.gex_live?.summary;
        addLine(gs?.king_strike_usd, 'King', '#facc15', 2, LineStyle.Solid);
        addLine(gs?.gamma_flip_usd, 'Flip', '#f59e0b', 1, LineStyle.Dashed);
        addLine(gs?.call_wall_strike_usd, 'CW', '#ef4444', 1, LineStyle.Dashed);
        addLine(gs?.put_wall_strike_usd, 'PW', '#10b981', 1, LineStyle.Dashed);
      }
      if (overlayOpts.showIct && data.ict) {
        addLine(data.ict.ibh, 'IBH', '#60a5fa', 1, LineStyle.Dotted);
        addLine(data.ict.ibl, 'IBL', '#60a5fa', 1, LineStyle.Dotted);
        addLine(data.ict.gap_mid, '开盘缺口中轴', '#c084fc', 1, LineStyle.Dashed);
      }
      if (overlayOpts.showOr30) {
        const refs = data.intraday_refs;
        addLine(refs?.or30_high, 'OR30 H', '#2dd4bf', 1, LineStyle.Solid);
        addLine(refs?.or30_low, 'OR30 L', '#fb7185', 1, LineStyle.Solid);
        addLine(refs?.or30_mid, 'OR30 Mid', '#94a3b8', 1, LineStyle.Dotted);
      }
      if ((overlayOpts.showOr30 || overlayOpts.showIct) && data.rth_regime) {
        const reg = data.rth_regime;
        addLine(reg.open_930, '09:30 O', '#d97706', 1, LineStyle.Dotted);
        const shielded = Boolean(reg.orh_shield_active);
        addLine(
          reg.or15_high,
          shielded ? 'OR15 H (护盾)' : 'OR15 H',
          shielded ? '#10b981' : '#38bdf8',
          shielded ? 2 : 1,
          shielded ? LineStyle.Solid : LineStyle.Dotted
        );
        addLine(reg.or15_low, 'OR15 L', '#f472b6', 1, LineStyle.Dotted);
      }
    }

    // Technical overlays
    const step = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
    if (data && tf !== '1d' && overlayOpts.showVwap && data.vwap?.series?.length) {
      const vMap = new Map(data.vwap.series.map((v) => [v.time - (v.time % step), v]));
      s.vwap?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? vMap.get(b.time)?.vwap : undefined }))));
      s.vwapUp1?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? vMap.get(b.time)?.upper1 : undefined }))));
      s.vwapDn1?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? vMap.get(b.time)?.lower1 : undefined }))));
      s.vwapUp2?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? (vMap.get(b.time)?.upper2 ?? undefined) : undefined }))));
      s.vwapDn2?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? (vMap.get(b.time)?.lower2 ?? undefined) : undefined }))));
    } else {
      s.vwap?.setData([]);
      s.vwapUp1?.setData([]);
      s.vwapDn1?.setData([]);
      s.vwapUp2?.setData([]);
      s.vwapDn2?.setData([]);
    }

    if (overlayOpts.showMa && bars.length) {
      s.sma9?.setData(toLineData(computeSmaSeries(bars, 9)));
      s.ema20?.setData(toLineData(computeEmaSeries(bars, 20)));
    } else {
      s.sma9?.setData([]);
      s.ema20?.setData([]);
    }

    if (data && tf !== '1d' && overlayOpts.showOr30 && data.intraday_refs?.session_mid_series?.length) {
      const mMap = new Map(data.intraday_refs.session_mid_series.map((pt) => [pt.time - (pt.time % step), pt.value]));
      s.sessMid?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? mMap.get(b.time) : undefined }))));
    } else {
      s.sessMid?.setData([]);
    }

    // Pane 1 Flow series (bucketed to active tf; STRICT: missing minute emits whitespace, never 0 or forward-fill)
    if (data && tf !== '1d' && bars.length) {
      const fMap = new Map<number, { call: number; put: number; cum: number }>();
      for (const f of data.flow_cum_1m ?? []) {
        const bt = f.time - (f.time % step);
        const prev = fMap.get(bt) ?? { call: 0, put: 0, cum: f.cum_net_cp };
        prev.call += f.call_premium_usd;
        prev.put += f.put_premium_usd;
        prev.cum = f.cum_net_cp;
        fMap.set(bt, prev);
      }
      const callData: Array<HistogramData<Time> | { time: Time }> = [];
      const putData: Array<HistogramData<Time> | { time: Time }> = [];
      const cumData: Array<LineData<Time> | { time: Time }> = [];
      for (const b of bars) {
        if (typeof b.time !== 'number') continue;
        const entry = fMap.get(b.time);
        if (entry) {
          callData.push({ time: b.time as Time, value: entry.call });
          putData.push({ time: b.time as Time, value: -entry.put });
          cumData.push({ time: b.time as Time, value: entry.cum });
        } else {
          callData.push({ time: b.time as Time });
          putData.push({ time: b.time as Time });
          cumData.push({ time: b.time as Time });
        }
      }
      s.flowCall?.setData(callData);
      s.flowPut?.setData(putData);
      s.flowCum?.setData(cumData);
    } else {
      s.flowCall?.setData([]);
      s.flowPut?.setData([]);
      s.flowCum?.setData([]);
    }

    // Pane 2 Microstructure z60
    if (data && tf !== '1d' && data.micro?.series?.length) {
      const zMap = new Map<number, number>();
      for (const pt of data.micro.series) {
        if (pt.bs_cp_z60 == null) continue;
        const sec = Math.floor(pt.ts_ms / 1000);
        zMap.set(sec - (sec % step), pt.bs_cp_z60);
      }
      s.microZ?.setData(toLineData(bars.map((b) => ({ time: b.time, value: typeof b.time === 'number' ? zMap.get(b.time) : undefined }))));
    } else {
      s.microZ?.setData([]);
    }

    if (isContextSwitch && bars.length) {
      lastContextKeyRef.current = contextKey;
      chart.timeScale().fitContent();
    } else if (
      !isContextSwitch &&
      prevLogical !== null &&
      bars.length > 0 &&
      prevMeta.contextKey === contextKey
    ) {
      const addedRight =
        bars[0]?.time === prevMeta.firstTime && bars.length > prevMeta.count
          ? bars.length - prevMeta.count
          : 0;
      const target =
        addedRight > 0 && wasAtRightEdge
          ? { from: prevLogical.from + addedRight, to: prevLogical.to + addedRight }
          : { from: prevLogical.from, to: prevLogical.to };
      const curLogical = chart.timeScale().getVisibleLogicalRange();
      if (
        !curLogical ||
        Math.abs(curLogical.from - target.from) > 1e-4 ||
        Math.abs(curLogical.to - target.to) > 1e-4
      ) {
        chart.timeScale().setVisibleLogicalRange(target);
      }
    }
    prevBarsMetaRef.current = {
      contextKey,
      count: bars.length,
      firstTime: bars[0]?.time ?? null,
      lastTime: bars.length ? bars[bars.length - 1].time : null,
    };
    radarPrimRef.current?.setState({
      enabled: overlayOpts.showRadar,
      tf,
      mode: radarMode,
      radar: data?.radar ?? null,
      cursorTimeSec: radarCursorTime,
      candles: bars,
    });
    ictPrimRef.current?.setState({
      enabled: overlayOpts.showIct,
      showAmtBoxes: overlayOpts.showAmtBoxes,
      showText: overlayOpts.showText,
      tf,
      ict: data?.ict ?? null,
    });
    ignPrimRef.current?.setState({
      tf,
      candles: bars,
      ict: data?.ict ?? null,
      resonanceSignals: overlayOpts.resMinTier === 0 ? [] : (data?.resonance_signals ?? []),
      ignitions: overlayOpts.showIgnition ? (data?.ignitions ?? null) : null,
      showText: overlayOpts.showText,
      showIct: overlayOpts.showIct,
      foldSame: true,
      minTier: overlayOpts.resMinTier || 2,
    });
    emitPane0Metrics();
    requestAnimationFrame(() => {
      emitPane0Metrics();
      cbInvalidateRef.current?.();
    });
  }, [data, tf, overlayOpts, radarMode, radarCursorTime]);

  useEffect(() => {
    drawPrimRef.current?.setState({
      drawings,
      draft: draftDrawing,
      selectedId: selectedDrawingId,
      hoveredId: hoveredDrawingId,
    });
  }, [drawings, draftDrawing, selectedDrawingId, hoveredDrawingId]);

  return (
    <div
      ref={containerRef}
      data-testid="core-chart-container"
      style={{ position: 'relative', width: '100%', height: '100%', minHeight: 240 }}
      onPointerDown={(ev) => {
        const r = ev.currentTarget.getBoundingClientRect();
        onPlotPointerDown?.({ x: ev.clientX - r.left, y: ev.clientY - r.top, button: ev.button, shiftKey: ev.shiftKey });
      }}
      onPointerMove={(ev) => {
        const r = ev.currentTarget.getBoundingClientRect();
        onPlotPointerMove?.({ x: ev.clientX - r.left, y: ev.clientY - r.top, buttons: ev.buttons });
        if (ev.buttons > 0) cbInvalidateRef.current?.();
      }}
      onPointerUp={() => {
        onPlotPointerUp?.();
        cbInvalidateRef.current?.();
      }}
      onWheel={() => requestAnimationFrame(() => cbInvalidateRef.current?.())}
    />
  );
});
