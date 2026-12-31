import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { getHeatmapReadonly, isMockRequested, normalizeAsOf } from '../../api/client';
import { buildMockHeatmap } from '../../fixtures/mockFixture';
import type { GexDiag, GexLive, HeatmapResponse, Pane0Metrics, Timeframe } from '../../types/pulse';
import { formatCompactUsd, formatEtTime } from '../../utils/indicators';
import { GexMatrixTable } from './GexMatrixTable';

const MAX_REPLAY_HEATMAP_CACHE = 48;
const LIVE_HEATMAP_TTL_MS = 15_000;
const LIVE_HEATMAP_POLL_MS = 30_000;

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

export interface GexRailRow {
  strike: number;
  val: number;
  isKing: boolean;
  nodeType?: string;
}

export interface GexPriceRailProps {
  ticker: string;
  date: string;
  tf: Timeframe;
  spot: number | null;
  gexLive?: GexLive;
  gexDiag?: GexDiag;
  asOf?: string | null;
  pane0Metrics: Pane0Metrics | null;
  gexFullRange: boolean;
  customPriceRange: { minValue: number; maxValue: number } | null;
  invalidateToken: number;
  refreshToken?: number;
  priceToCoordinate: (price: number) => number | null;
  coordinateToPrice: (y: number) => number | null;
  getPriceVisibleRange?: () => { minValue: number; maxValue: number } | null;
  onToggleFullRange: () => void;
  onCustomPriceRangeChange: (next: { minValue: number; maxValue: number } | null) => void;
  onRowsChange?: (rows: GexRailRow[]) => void;
  forcedMode?: 'bars' | 'table';
  onModeChange?: (mode: 'bars' | 'table') => void;
}

export function GexPriceRail({
  ticker,
  date,
  tf,
  spot,
  gexLive,
  gexDiag,
  asOf,
  pane0Metrics,
  gexFullRange,
  customPriceRange,
  invalidateToken,
  refreshToken = 0,
  priceToCoordinate,
  coordinateToPrice,
  getPriceVisibleRange,
  onToggleFullRange,
  onCustomPriceRangeChange,
  onRowsChange,
  forcedMode,
  onModeChange,
}: GexPriceRailProps) {
  const [metric, setMetric] = useState<'gex' | 'vex'>('gex');
  const [innerMode, setInnerMode] = useState<'bars' | 'table'>('bars');
  const mode = forcedMode ?? innerMode;
  const setMode = (m: 'bars' | 'table') => {
    setInnerMode(m);
    onModeChange?.(m);
  };

  // Separate replay LRU cache (48 entries, immutable cutoffs) from LIVE cache (short TTL, never caches available:false).
  const replayCacheRef = useRef<Map<string, HeatmapResponse>>(new Map());
  const liveCacheRef = useRef<{ key: string; data: HeatmapResponse; fetchedAt: number } | null>(null);
  const prevContextKeyRef = useRef<string>('');
  const prevAsOfRef = useRef<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);
  const reqSeqRef = useRef(0);
  const [livePollTick, setLivePollTick] = useState(0);

  const normAsOf = normalizeAsOf(asOf);
  const isReplay = normAsOf !== null;
  const sessionMetricKey = `${ticker}|${date}|${metric}`;
  const cacheKey = `${sessionMetricKey}|${normAsOf ?? 'LIVE'}`;
  const [heatmapState, setHeatmapState] = useState<{
    sessionMetricKey: string;
    key: string;
    data: HeatmapResponse | null;
    error: string | null;
    loading: boolean;
  }>({ sessionMetricKey, key: cacheKey, data: null, error: null, loading: false });
  const [hoverStrike, setHoverStrike] = useState<number | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const renderedItemsRef = useRef<Array<GexRailRow & { y: number; barH: number }>>([]);
  const dragRef = useRef<{ startY: number; startTop: number; startBot: number; plotH: number } | null>(null);
  const lastRowsSigRef = useRef<string>('');
  const wheelHandlerRef = useRef<(ev: WheelEvent) => void>(() => {});

  const mockMode = isMockRequested();

  // Keep displaying previous same-(ticker, date, metric) snapshot while fetching new asOf; drop on ticker/date/metric switch or error.
  const activeHeatmap =
    heatmapState.sessionMetricKey === sessionMetricKey && !heatmapState.error
      ? heatmapState.data
      : null;
  const fetchError = heatmapState.sessionMetricKey === sessionMetricKey ? heatmapState.error : null;
  const loading = heatmapState.sessionMetricKey === sessionMetricKey ? heatmapState.loading : Boolean(date);

  const replayCacheSet = (key: string, val: HeatmapResponse) => {
    const map = replayCacheRef.current;
    if (map.has(key)) map.delete(key);
    map.set(key, val);
    while (map.size > MAX_REPLAY_HEATMAP_CACHE) {
      const oldest = map.keys().next().value;
      if (oldest === undefined) break;
      map.delete(oldest);
    }
  };

  // Gentle background polling in LIVE non-mock mode so coldMissing recovers & matrices stay current.
  useEffect(() => {
    if (mockMode || isReplay || !date) return;
    const id = window.setInterval(() => {
      setLivePollTick((t) => t + 1);
    }, LIVE_HEATMAP_POLL_MS);
    return () => window.clearInterval(id);
  }, [mockMode, isReplay, date]);

  // Fetch read-only heatmap strictly keyed by (ticker, date, metric, normalized asOf) — 0 paid REST.
  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    const seq = ++reqSeqRef.current;

    const returnedToLive = prevAsOfRef.current !== null && !isReplay;
    const contextChanged = prevContextKeyRef.current !== cacheKey;
    prevAsOfRef.current = normAsOf;
    prevContextKeyRef.current = cacheKey;

    if (!date) {
      setHeatmapState({ sessionMetricKey, key: cacheKey, data: null, error: null, loading: false });
      return;
    }

    if (mockMode) {
      const mock = buildMockHeatmap(ticker, date, metric, normAsOf);
      if (isReplay) replayCacheSet(cacheKey, mock);
      else liveCacheRef.current = { key: cacheKey, data: mock, fetchedAt: Date.now() };
      setHeatmapState({ sessionMetricKey, key: cacheKey, data: mock, error: null, loading: false });
      return;
    }

    if (isReplay) {
      const cached = replayCacheRef.current.get(cacheKey);
      if (cached && normalizeAsOf(cached.causal_cutoff_iso) === normAsOf) {
        replayCacheSet(cacheKey, cached); // refresh LRU order
        setHeatmapState({ sessionMetricKey, key: cacheKey, data: cached, error: null, loading: false });
        return;
      }
    } else {
      // On Replay -> LIVE transition, NEVER reuse old LIVE cache — always revalidate!
      if (returnedToLive) {
        liveCacheRef.current = null;
      }
      const liveEntry = liveCacheRef.current;
      const isFreshAvailable =
        !returnedToLive &&
        !contextChanged &&
        liveEntry &&
        liveEntry.key === cacheKey &&
        liveEntry.data.available &&
        Date.now() - liveEntry.fetchedAt < LIVE_HEATMAP_TTL_MS &&
        livePollTick === 0 &&
        refreshToken === 0;
      if (isFreshAvailable) {
        setHeatmapState({ sessionMetricKey, key: cacheKey, data: liveEntry.data, error: null, loading: false });
        return;
      }
    }

    // Keep previous same-(ticker, date, metric) snapshot while fetching new asOf; drop on ticker/date/metric switch or error.
    setHeatmapState((prev) => ({
      sessionMetricKey,
      key: cacheKey,
      data: prev.sessionMetricKey === sessionMetricKey && !prev.error ? prev.data : null,
      error: null,
      loading: true,
    }));
    const controller = new AbortController();
    abortRef.current = controller;

    getHeatmapReadonly({ ticker, date, metric, asOf: normAsOf, signal: controller.signal })
      .then((res) => {
        if (reqSeqRef.current !== seq) return;
        if (normAsOf && normalizeAsOf(res.causal_cutoff_iso) !== normAsOf) {
          throw new Error(`热力图截止不匹配: expected ${normAsOf}, got ${res.causal_cutoff_iso ?? 'missing'}`);
        }
        if (res.ticker && res.ticker !== ticker) {
          throw new Error(`热力图标的不匹配: expected ${ticker}, got ${res.ticker}`);
        }
        if (isReplay) {
          replayCacheSet(cacheKey, res);
        } else if (res.available) {
          liveCacheRef.current = { key: cacheKey, data: res, fetchedAt: Date.now() };
        } else {
          // NEVER cache available:false in LIVE mode so subsequent data recovers immediately.
          if (liveCacheRef.current?.key === cacheKey) liveCacheRef.current = null;
        }
        setHeatmapState({ sessionMetricKey, key: cacheKey, data: res, error: null, loading: false });
      })
      .catch((err) => {
        if (isAbortError(err) || reqSeqRef.current !== seq) return;
        const msg = err instanceof Error ? err.message : String(err);
        if (!isReplay && liveCacheRef.current?.key === cacheKey) liveCacheRef.current = null;
        setHeatmapState({ sessionMetricKey, key: cacheKey, data: null, error: msg, loading: false });
      });

    return () => {
      controller.abort();
    };
  }, [sessionMetricKey, cacheKey, ticker, date, metric, normAsOf, isReplay, mockMode, refreshToken, livePollTick]);

  const rows: GexRailRow[] = useMemo(() => {
    if (fetchError) return [];
    if (activeHeatmap?.available && activeHeatmap.rows.length) {
      const out: GexRailRow[] = [];
      for (const r of activeHeatmap.rows) {
        const chosen = r.cells.find((c) => c && c.net_usd !== null && Number.isFinite(Number(c.net_usd)));
        if (!chosen || chosen.net_usd === null) continue;
        out.push({
          strike: Number(r.strike),
          val: Number(chosen.net_usd),
          isKing: r.cells.some((c) => c?.is_king),
        });
      }
      return out;
    }
    if (activeHeatmap && !activeHeatmap.available) return [];
    if (metric === 'gex' && gexLive?.strikes?.length) {
      return gexLive.strikes
        .filter((s) => Number.isFinite(s.strike_usd) && Number.isFinite(s.net_gex_usd))
        .map((s) => ({
          strike: Number(s.strike_usd),
          val: Number(s.net_gex_usd),
          isKing: s.node_type === 'king',
          nodeType: s.node_type,
        }));
    }
    return [];
  }, [activeHeatmap, fetchError, loading, metric, gexLive]);

  useEffect(() => {
    const sig = rows.map((r) => `${r.strike}:${Math.round(r.val)}`).join('|');
    if (sig === lastRowsSigRef.current) return;
    lastRowsSigRef.current = sig;
    onRowsChange?.(rows);
  }, [rows, onRowsChange]);

  // Body height matches Pane 0 height strictly pixel-for-pixel via ResizeObserver metrics.
  const bodyHeight = Math.max(120, pane0Metrics?.height ?? 360);

  const drawRail = useCallback(() => {
    const canvas = canvasRef.current;
    if (!canvas || mode !== 'bars') return;
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth || 236;
    const h = bodyHeight;
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
      canvas.style.height = `${h}px`;
    }
    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);

    if (tf === '1d') {
      renderedItemsRef.current = [];
      ctx.fillStyle = '#64748b';
      ctx.font = '11px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText('日线无价格轴对齐', w / 2, h / 2);
      return;
    }
    if (!rows.length) {
      renderedItemsRef.current = [];
      ctx.fillStyle = fetchError ? '#f87171' : '#64748b';
      ctx.font = '11px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText(
        loading ? '加载中...' : fetchError ? `加载失败` : `暂无 ${metric.toUpperCase()} 档位`,
        w / 2,
        h / 2
      );
      return;
    }

    const barLeft = 8;
    const barRight = Math.max(86, w - 102);
    const zeroX = barLeft + (barRight - barLeft) * 0.5;
    const halfTrack = Math.max(24, (barRight - barLeft) * 0.5 - 3);

    // Zero axis
    ctx.strokeStyle = '#1e293b';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(zeroX, 0);
    ctx.lineTo(zeroX, h);
    ctx.stroke();

    // Reference hairlines aligned to main chart price scale
    const gs = gexLive?.summary ?? {};
    const refs = [
      { px: spot, col: 'rgba(34,211,238,0.72)', dash: [3, 3], tag: 'Spot' },
      { px: gs.gamma_flip_usd, col: 'rgba(245,158,11,0.52)', dash: [2, 3], tag: 'Flip' },
      { px: gs.call_wall_strike_usd, col: 'rgba(239,68,68,0.45)', dash: [2, 3], tag: 'CW' },
      { px: gs.put_wall_strike_usd, col: 'rgba(16,185,129,0.45)', dash: [2, 3], tag: 'PW' },
    ];
    ctx.font = '9px ui-monospace, Menlo, monospace';
    ctx.textBaseline = 'bottom';
    ctx.textAlign = 'left';
    for (const ref of refs) {
      if (typeof ref.px !== 'number' || !Number.isFinite(ref.px)) continue;
      const ry = priceToCoordinate(ref.px);
      if (ry === null || ry < 4 || ry > h - 4) continue;
      ctx.save();
      ctx.strokeStyle = ref.col;
      ctx.setLineDash(ref.dash);
      ctx.beginPath();
      ctx.moveTo(0, ry);
      ctx.lineTo(barRight, ry);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = ref.col;
      ctx.fillText(ref.tag, 2, ry - 1);
      ctx.restore();
    }

    const mapped: Array<GexRailRow & { y: number }> = [];
    for (const r of rows) {
      const y = priceToCoordinate(r.strike);
      if (y === null || y < 4 || y > h - 4) continue;
      mapped.push({ ...r, y });
    }
    mapped.sort((a, b) => a.y - b.y);

    let minGap = 18;
    for (let i = 1; i < mapped.length; i++) {
      const g = mapped[i].y - mapped[i - 1].y;
      if (g > 1 && g < minGap) minGap = g;
    }
    const barH = Math.max(4, Math.min(13, Math.floor(minGap * 0.72)));
    const maxAbs = Math.max(...rows.map((r) => Math.abs(r.val)), 1);

    const rendered: Array<GexRailRow & { y: number; barH: number }> = [];
    for (const item of mapped) {
      const ratio = Math.min(1, Math.abs(item.val) / maxAbs);
      const len = Math.max(4, Math.round(ratio * halfTrack));
      const isPos = item.val >= 0;
      const isHov = hoverStrike === item.strike;
      const bx = isPos ? zeroX : zeroX - len;
      const by = Math.round(item.y - barH / 2);

      if (isHov) {
        ctx.fillStyle = 'rgba(148,163,184,0.14)';
        ctx.fillRect(0, item.y - Math.max(7, barH / 2 + 2), w, Math.max(14, barH + 4));
      }
      if (isPos && (item.isKing || ratio >= 0.7)) {
        ctx.fillStyle = isHov ? 'rgba(250,204,21,0.98)' : 'rgba(250,204,21,0.86)';
        ctx.strokeStyle = '#fde047';
      } else if (!isPos && ratio >= 0.7) {
        ctx.fillStyle = isHov ? 'rgba(232,121,249,0.96)' : 'rgba(232,121,249,0.80)';
        ctx.strokeStyle = '#f0abfc';
      } else {
        ctx.fillStyle = isPos ? 'rgba(16,185,129,0.78)' : 'rgba(239,68,68,0.78)';
        ctx.strokeStyle = isPos ? '#34d399' : '#f87171';
      }
      ctx.fillRect(bx, by, len, barH);
      ctx.lineWidth = item.isKing || isHov ? 1.4 : 0.75;
      ctx.strokeRect(bx, by, len, barH);
      rendered.push({ ...item, barH });
    }
    renderedItemsRef.current = rendered;

    // Non-overlapping labels on right column
    const labelPriority = [...rendered].sort((a, b) => {
      if ((hoverStrike === a.strike) !== (hoverStrike === b.strike)) return hoverStrike === a.strike ? -1 : 1;
      if (a.isKing !== b.isKing) return a.isKing ? -1 : 1;
      return Math.abs(b.val) - Math.abs(a.val);
    });
    const usedYs: number[] = [];
    ctx.font = '10px ui-monospace, Menlo, monospace';
    ctx.textBaseline = 'middle';
    for (const item of labelPriority) {
      if (item.y < 8 || item.y > h - 8) continue;
      if (usedYs.some((py) => Math.abs(py - item.y) < 13)) continue;
      usedYs.push(item.y);
      ctx.textAlign = 'left';
      ctx.fillStyle = item.isKing ? '#fde047' : '#cbd5e1';
      ctx.fillText(`${item.isKing ? '👑' : ''}${item.strike}`, barRight + 4, item.y);
      ctx.textAlign = 'right';
      ctx.fillStyle = item.val >= 0 ? '#34d399' : '#f87171';
      ctx.fillText(formatCompactUsd(item.val), w - 4, item.y);
    }
  }, [mode, bodyHeight, tf, rows, loading, metric, gexLive, spot, hoverStrike, priceToCoordinate]);

  useEffect(() => {
    const raf = requestAnimationFrame(drawRail);
    return () => cancelAnimationFrame(raf);
  }, [drawRail, invalidateToken]);

  // Expose read-only strike coordinate lookup for automated M3 verification
  useEffect(() => {
    const win = window as unknown as Record<string, unknown>;
    win.__PULSE_GEX_RAIL__ = {
      getStrikeRenderedY: (strike: number) => {
        const hit = renderedItemsRef.current.find((it) => Number(it.strike) === Number(strike));
        return hit ? hit.y : null;
      },
      getBodyHeight: () => bodyHeight,
      getMode: () => mode,
      setMode,
    };
  });

  wheelHandlerRef.current = (ev: WheelEvent) => {
    if (tf === '1d' || mode !== 'bars' || ev.deltaY === 0) return;
    const canvas = canvasRef.current;
    if (!canvas) return;
    const vr = getPriceVisibleRange?.() ?? null;
    const topPrice = vr ? vr.maxValue : coordinateToPrice(0);
    const botPrice = vr ? vr.minValue : coordinateToPrice(bodyHeight);
    if (topPrice === null || botPrice === null || topPrice <= botPrice) return;
    ev.preventDefault();
    const span = topPrice - botPrice;
    const rect = canvas.getBoundingClientRect();
    const cursorPx = ev.clientY - rect.top;
    const rawAnchor = coordinateToPrice(cursorPx);
    const anchor =
      rawAnchor !== null && Number.isFinite(rawAnchor)
        ? Math.max(botPrice, Math.min(topPrice, rawAnchor))
        : (topPrice + botPrice) / 2;
    const ratio = Math.max(0, Math.min(1, (topPrice - anchor) / span));
    const step = Math.abs(ev.deltaY) < 12 ? 1.04 : 1.15;
    const factor = ev.deltaY > 0 ? step : 1 / step;
    const newSpan = Math.max(Math.max(1, anchor * 0.0005), Math.min(Math.max(50, anchor * 0.35), span * factor));
    onCustomPriceRangeChange({ minValue: anchor - (1 - ratio) * newSpan, maxValue: anchor + ratio * newSpan });
  };

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas || mode !== 'bars') return;
    const onNativeWheel = (ev: WheelEvent) => wheelHandlerRef.current(ev);
    canvas.addEventListener('wheel', onNativeWheel, { passive: false });
    return () => {
      canvas.removeEventListener('wheel', onNativeWheel);
    };
  }, [mode]);

  const handlePointerDown = (ev: React.PointerEvent<HTMLCanvasElement>) => {
    if (ev.button !== 0 || tf === '1d' || mode !== 'bars') return;
    const vr = getPriceVisibleRange?.() ?? null;
    const topPrice = vr ? vr.maxValue : coordinateToPrice(0);
    const botPrice = vr ? vr.minValue : coordinateToPrice(bodyHeight);
    if (topPrice === null || botPrice === null || topPrice <= botPrice) return;
    const yTop = vr ? priceToCoordinate(topPrice) : 0;
    const yBot = vr ? priceToCoordinate(botPrice) : bodyHeight;
    const plotH = yTop !== null && yBot !== null && yBot > yTop ? yBot - yTop : bodyHeight;
    dragRef.current = { startY: ev.clientY, startTop: topPrice, startBot: botPrice, plotH };
    ev.currentTarget.setPointerCapture(ev.pointerId);
  };

  const handlePointerMove = (ev: React.PointerEvent<HTMLCanvasElement>) => {
    if (dragRef.current) {
      const dy = ev.clientY - dragRef.current.startY;
      const span = dragRef.current.startTop - dragRef.current.startBot;
      const delta = (dy / Math.max(40, dragRef.current.plotH)) * span;
      onCustomPriceRangeChange({
        minValue: dragRef.current.startBot + delta,
        maxValue: dragRef.current.startTop + delta,
      });
      return;
    }
    const rect = ev.currentTarget.getBoundingClientRect();
    const my = ev.clientY - rect.top;
    let nearest: number | null = null;
    let best = 10;
    for (const it of renderedItemsRef.current) {
      const d = Math.abs(it.y - my);
      if (d < best) {
        best = d;
        nearest = it.strike;
      }
    }
    setHoverStrike(nearest);
  };

  const handlePointerUp = (ev: React.PointerEvent<HTMLCanvasElement>) => {
    if (!dragRef.current) return;
    try {
      ev.currentTarget.releasePointerCapture(ev.pointerId);
    } catch {
      // ignore
    }
    dragRef.current = null;
  };

  const hoveredItem = hoverStrike !== null ? renderedItemsRef.current.find((r) => r.strike === hoverStrike) : null;

  return (
    <aside
      className="gex-rail"
      data-testid="gex-price-rail"
      data-source={fetchError ? 'error' : loading ? 'loading' : (activeHeatmap?.source ?? 'none')}
      data-cutoff={activeHeatmap?.causal_cutoff_iso ?? ''}
      data-bucket={activeHeatmap?.bucket_at ?? ''}
      data-available={activeHeatmap?.available ? 'true' : 'false'}
    >
      <div className="gex-rail-head">
        <span className="gex-rail-title">0DTE {metric.toUpperCase()}</span>
        <div className="gex-rail-actions">
          <button type="button" className={`rail-btn${metric === 'gex' ? ' active' : ''}`} onClick={() => setMetric('gex')}>
            GEX
          </button>
          <button type="button" className={`rail-btn${metric === 'vex' ? ' active' : ''}`} onClick={() => setMetric('vex')}>
            VEX
          </button>
          <button type="button" className={`rail-btn${gexFullRange ? ' active' : ''}`} onClick={onToggleFullRange}>
            全档
          </button>
          <button
            type="button"
            className={`rail-btn${mode === 'table' ? ' active' : ''}`}
            data-testid="gex-mode-toggle"
            onClick={() => setMode(mode === 'bars' ? 'table' : 'bars')}
          >
            {mode === 'table' ? '对齐' : '矩阵'}
          </button>
        </div>
      </div>

      {mode === 'bars' ? (
        <div className="gex-rail-align-box" style={{ height: bodyHeight }}>
          <canvas
            ref={canvasRef}
            className="gex-rail-canvas"
            data-testid="gex-rail-canvas"
            onPointerDown={handlePointerDown}
            onPointerMove={handlePointerMove}
            onPointerUp={handlePointerUp}
            onPointerCancel={handlePointerUp}
            onPointerLeave={() => setHoverStrike(null)}
            onDoubleClick={() => onCustomPriceRangeChange(null)}
          />
          {hoveredItem && (
            <div className="gex-rail-tip" style={{ top: Math.max(4, Math.min(bodyHeight - 48, hoveredItem.y + 8)) }}>
              <strong>
                {hoveredItem.isKing ? '👑 ' : ''}
                {hoveredItem.strike}
              </strong>{' '}
              · {formatCompactUsd(hoveredItem.val)}
            </div>
          )}
        </div>
      ) : (
        <div className="gex-rail-matrix-box">
          <GexMatrixTable heatmap={activeHeatmap} loading={loading} />
        </div>
      )}

      <div className="gex-rail-meta" data-testid="gex-rail-status">
        <div>
          {fetchError
            ? `加载失败：${fetchError}`
            : activeHeatmap?.available && activeHeatmap.bucket_at
              ? `${formatEtTime(Math.floor(Date.parse(activeHeatmap.bucket_at) / 1000), true)} · ${activeHeatmap.source ?? 'local_cache'}`
              : activeHeatmap && !activeHeatmap.available
                ? `来源: ${activeHeatmap.source ?? 'historical_missing'}`
                : gexDiag?.snapshot_et ?? '本地缓存'}
        </div>
        <div className="gex-warn">空缺 ≠ 零 · 仅本地只读</div>
        <div>{customPriceRange ? '手动 Y 轴 · 双击重置' : '与主图 Pane0 精确对齐'}</div>
      </div>
    </aside>
  );
}
