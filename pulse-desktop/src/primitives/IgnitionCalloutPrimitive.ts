import type {
  IChartApiBase,
  IPanePrimitive,
  IPanePrimitivePaneView,
  IPrimitivePaneRenderer,
  ISeriesApi,
  PaneAttachedParameter,
  PrimitivePaneViewZOrder,
  Time,
} from 'lightweight-charts';
import type { CandleBar, IctPayload, IgnitionEvent, ResonanceSignal, Timeframe } from '../types/pulse';

export interface OccupiedRect {
  left: number;
  right: number;
  top: number;
  bottom: number;
}

export interface BadgeMeta {
  text: string;
  bg: string;
  border: string;
  dash: number[];
  lineW: number;
  stripe: string;
  fg: string;
  arrow: string;
}

export function ignitionBadgeMeta(e: IgnitionEvent): BadgeMeta {
  const isBull = e.direction === 'BULL';
  const dirCn = isBull ? '多头' : '空头';
  const lv = Number(e.level) || 0;
  let text = `${e.label || '点火'}·${isBull ? '多' : '空'}`;
  if (lv === 1) text = `👀 ${dirCn}预热`;
  else if (lv === 2) text = `⚡ ${dirCn}确认`;
  else if (lv === 3) text = `🔥 ${dirCn}强势`;

  if (lv === 1) {
    return isBull
      ? { text, bg: 'rgba(6, 42, 36, 0.90)', border: 'rgba(52, 211, 153, 0.80)', dash: [3, 2], lineW: 1, stripe: '#34d399', fg: '#a7f3d0', arrow: 'rgba(52, 211, 153, 0.80)' }
      : { text, bg: 'rgba(56, 16, 26, 0.90)', border: 'rgba(251, 113, 133, 0.80)', dash: [3, 2], lineW: 1, stripe: '#fb7185', fg: '#fecdd3', arrow: 'rgba(251, 113, 133, 0.80)' };
  }
  if (lv === 3) {
    return isBull
      ? { text, bg: 'rgba(5, 102, 74, 0.96)', border: '#a7f3d0', dash: [], lineW: 1.6, stripe: '#fbbf24', fg: '#ffffff', arrow: '#34d399' }
      : { text, bg: 'rgba(159, 18, 57, 0.96)', border: '#fecdd3', dash: [], lineW: 1.6, stripe: '#fbbf24', fg: '#ffffff', arrow: '#fb7185' };
  }
  return isBull
    ? { text, bg: 'rgba(11, 20, 35, 0.95)', border: '#34d399', dash: [], lineW: 1.5, stripe: '#34d399', fg: '#ecfdf5', arrow: 'rgba(52, 211, 153, 0.92)' }
    : { text, bg: 'rgba(11, 20, 35, 0.95)', border: '#fb7185', dash: [], lineW: 1.5, stripe: '#fb7185', fg: '#fff1f2', arrow: 'rgba(251, 113, 133, 0.92)' };
}

export function rectsOverlap(a: OccupiedRect, b: OccupiedRect, padX = 5, padY = 4): boolean {
  return !(
    a.right + padX <= b.left ||
    b.right + padX <= a.left ||
    a.bottom + padY <= b.top ||
    b.bottom + padY <= a.top
  );
}

export function findNonOverlappingY(
  pxLeft: number,
  pillW: number,
  boxH: number,
  anchorY: number,
  isBull: boolean,
  plotH: number,
  occupiedRects: readonly OccupiedRect[],
  standoff = 22,
  maxTravel = 210
): number | null {
  let topY = isBull ? anchorY + standoff : anchorY - standoff - boxH;
  const minY = 6;
  const maxY = plotH - 6 - boxH;
  if (maxY < minY) return null;
  topY = Math.max(minY, Math.min(maxY, topY));

  for (let iter = 0; iter < 20; iter++) {
    if (topY < minY || topY > maxY) return null;
    if (isBull ? topY < anchorY + 4 : topY + boxH > anchorY - 4) return null;
    const travel = isBull ? topY - anchorY : anchorY - (topY + boxH);
    if (travel > maxTravel) return null;

    const cand: OccupiedRect = { left: pxLeft, right: pxLeft + pillW, top: topY, bottom: topY + boxH };
    const hits = occupiedRects.filter((r) => rectsOverlap(cand, r, 5, 4));
    if (!hits.length) return topY;

    topY = isBull ? Math.max(...hits.map((r) => r.bottom)) + 4 : Math.min(...hits.map((r) => r.top)) - 4 - boxH;
  }
  return null;
}

function drawCalloutPointer(
  ctx: CanvasRenderingContext2D,
  anchorX: number,
  stemX: number,
  edgeY: number,
  tipY: number,
  isBull: boolean,
  color: string,
  drawStem: boolean
): void {
  ctx.save();
  ctx.strokeStyle = color;
  ctx.fillStyle = color;
  ctx.lineWidth = 1.2;
  if (drawStem) {
    ctx.beginPath();
    ctx.moveTo(stemX, edgeY);
    ctx.lineTo(anchorX, tipY);
    ctx.stroke();
  }
  ctx.beginPath();
  if (isBull) {
    ctx.moveTo(anchorX, tipY);
    ctx.lineTo(anchorX - 3.5, tipY + 6);
    ctx.lineTo(anchorX + 3.5, tipY + 6);
  } else {
    ctx.moveTo(anchorX, tipY);
    ctx.lineTo(anchorX - 3.5, tipY - 6);
    ctx.lineTo(anchorX + 3.5, tipY - 6);
  }
  ctx.closePath();
  ctx.fill();
  ctx.restore();
}

interface IgnitionPrimitiveData {
  tf: Timeframe;
  candles: readonly CandleBar[];
  ict: IctPayload | null;
  resonanceSignals: readonly ResonanceSignal[];
  ignitions: readonly IgnitionEvent[] | null;
  showText: boolean;
  showIct: boolean;
  foldSame: boolean;
  minTier: number;
}

export class IgnitionCalloutPrimitive implements IPanePrimitive<Time> {
  private chart: IChartApiBase<Time> | null = null;
  private series: ISeriesApi<'Candlestick', Time> | null = null;
  private requestUpdateCb: (() => void) | null = null;
  private state: IgnitionPrimitiveData = {
    tf: '1m',
    candles: [],
    ict: null,
    resonanceSignals: [],
    ignitions: null,
    showText: true,
    showIct: true,
    foldSame: true,
    minTier: 2,
  };

  private readonly view: IPanePrimitivePaneView = {
    zOrder: (): PrimitivePaneViewZOrder => 'top',
    renderer: (): IPrimitivePaneRenderer => ({
      draw: (target) => {
        target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
          this.draw(ctx, mediaSize.width, mediaSize.height);
        });
      },
    }),
  };
  private readonly views: readonly IPanePrimitivePaneView[] = [this.view];

  attached(param: PaneAttachedParameter<Time>): void {
    this.chart = param.chart;
    this.requestUpdateCb = param.requestUpdate;
  }

  detached(): void {
    this.chart = null;
    this.series = null;
    this.requestUpdateCb = null;
  }

  bindSeries(series: ISeriesApi<'Candlestick', Time> | null): void {
    this.series = series;
  }

  setState(next: IgnitionPrimitiveData): void {
    this.state = next;
    this.requestUpdateCb?.();
  }

  updateAllViews(): void {}

  paneViews(): readonly IPanePrimitivePaneView[] {
    return this.views;
  }

  private draw(ctx: CanvasRenderingContext2D, plotW: number, plotH: number): void {
    const { tf, candles, ict, resonanceSignals, ignitions, showText, showIct, foldSame, minTier } = this.state;
    if (tf === '1d' || !this.chart || !this.series || !candles.length) return;

    const ts = this.chart.timeScale();
    const step = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
    const snap = (sec: number) => sec - (sec % step);
    const barByTime = new Map<number, CandleBar>();
    for (const c of candles) if (typeof c.time === 'number') barByTime.set(c.time, c);
    const barSpacing = Math.max(4, Math.min(16, ts.options().barSpacing || 8));

    const occupiedRects: OccupiedRect[] = [];
    if (showIct && showText && ict?.sweeps) {
      for (const sw of ict.sweeps) {
        const bt = snap(sw.time);
        const sx = ts.timeToCoordinate(bt as Time);
        if (sx === null || sx < 6 || sx > plotW - 6) continue;
        const bar = barByTime.get(bt);
        const isBullSw = sw.kind === 'SSL_SWEEP';
        const price = bar ? (isBullSw ? bar.low : bar.high) : sw.price;
        if (price == null) continue;
        const sy = this.series.priceToCoordinate(price);
        if (sy === null) continue;
        occupiedRects.push(
          isBullSw
            ? { left: sx - 26, right: sx + 26, top: sy + 4, bottom: sy + 34 }
            : { left: sx - 26, right: sx + 26, top: sy - 34, bottom: sy - 4 }
        );
      }
    }

    ctx.save();
    // Phase 1: V1 resonance columns & stacked pill layout
    const v1DrawList: Array<{
      x: number;
      isBull: boolean;
      tags: string[];
      pxLeft: number;
      topY: number;
      pillW: number;
      pillH: number;
      pillGap: number;
      tipY: number;
      edgeY: number;
      stemX: number;
      pointerCol: string;
    }> = [];

    const byBucket = new Map<number, ResonanceSignal & { bt: number }>();
    for (const r of resonanceSignals) {
      if ((r.tier || 0) < minTier) continue;
      const bt = snap(r.time);
      const prev = byBucket.get(bt);
      if (!prev || r.tier > prev.tier) byBucket.set(bt, { ...r, bt });
    }
    const resItems = Array.from(byBucket.values())
      .map((it) => {
        const rawX = ts.timeToCoordinate(it.bt as Time);
        return rawX === null ? null : { ...it, x: Number(rawX) };
      })
      .filter((it): it is ResonanceSignal & { bt: number; x: number } => it !== null && it.x >= 6 && it.x <= plotW - 6)
      .sort((a, b) => b.tier - a.tier || a.bt - b.bt);

    const placedTopXs: number[] = [];
    const placedBotXs: number[] = [];
    for (const it of resItems) {
      const isBull = it.direction === 'BULL';
      const lane = isBull ? placedBotXs : placedTopXs;
      if (lane.some((px) => Math.abs(px - it.x) < 74)) continue;
      const bar = barByTime.get(it.bt);
      const price = bar ? (isBull ? bar.low : bar.high) : (isBull ? it.low : it.high) ?? it.price;
      if (price == null) continue;
      const anchorY = this.series.priceToCoordinate(price);
      if (anchorY === null) continue;
      lane.push(it.x);

      const strong = it.tier >= 3;
      const colW = Math.max(barSpacing * (strong ? 1.35 : 0.9), strong ? 8 : 5);
      ctx.fillStyle = isBull
        ? (strong ? 'rgba(16, 185, 129, 0.15)' : 'rgba(16, 185, 129, 0.09)')
        : (strong ? 'rgba(239, 68, 68, 0.15)' : 'rgba(239, 68, 68, 0.09)');
      ctx.fillRect(it.x - colW / 2, 0, colW, plotH);

      if (showText) {
        const tags = (it.tags ?? []).slice(0, 3).map((tg) =>
          ignitions ? tg.replace(/⚡(中继|多头|空头)点火/g, '◇$1共振') : tg
        );
        if (!tags.length) continue;
        const pillH = 16;
        const pillGap = 2;
        const stackH = tags.length * pillH + (tags.length - 1) * pillGap;
        ctx.font = 'bold 10px -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif';
        const maxTw = Math.max(...tags.map((tg) => ctx.measureText(tg).width));
        const pillW = Math.max(58, Math.ceil(maxTw + 12));
        const pxLeft = Math.max(4, Math.min(plotW - pillW - 4, it.x - pillW / 2));
        const clampedAnchor = Math.max(4, Math.min(plotH - 4, anchorY));
        const topY =
          findNonOverlappingY(pxLeft, pillW, stackH, clampedAnchor, isBull, plotH, occupiedRects, 26, Math.min(210, plotH * 0.55)) ??
          Math.max(6, Math.min(plotH - 6 - stackH, isBull ? clampedAnchor + 26 : clampedAnchor - 26 - stackH));
        occupiedRects.push({ left: pxLeft, right: pxLeft + pillW, top: topY, bottom: topY + stackH });
        v1DrawList.push({
          x: it.x,
          isBull,
          tags,
          pxLeft,
          topY,
          pillW,
          pillH,
          pillGap,
          tipY: isBull ? clampedAnchor + 4 : clampedAnchor - 4,
          edgeY: isBull ? topY : topY + stackH,
          stemX: Math.max(pxLeft + 6, Math.min(pxLeft + pillW - 6, it.x)),
          pointerCol: isBull ? 'rgba(45, 212, 191, 0.85)' : 'rgba(248, 113, 113, 0.85)',
        });
      }
    }

    // Phase 2: V2 3-tier ignition signals
    const v2DrawList: Array<{
      x: number;
      isBull: boolean;
      meta: BadgeMeta;
      tipY: number;
      pill: { pxLeft: number; topY: number; pillW: number; pillH: number; edgeY: number; stemX: number } | null;
    }> = [];

    if (ignitions?.length) {
      const folded = new Map<string, IgnitionEvent>();
      for (const e of ignitions) {
        const key = foldSame ? e.wave : e.event_id;
        const prev = folded.get(key);
        if (!prev || e.level > prev.level || (e.level === prev.level && e.ts_ms >= prev.ts_ms)) {
          folded.set(key, e);
        }
      }
      const byBucketDir = new Map<string, IgnitionEvent & { bt: number }>();
      for (const e of folded.values()) {
        const bt = snap(Math.floor(e.ts_ms / 1000));
        const key = `${bt}:${e.direction}`;
        const prev = byBucketDir.get(key);
        if (!prev || e.level > prev.level || (e.level === prev.level && e.ts_ms >= prev.ts_ms)) {
          byBucketDir.set(key, { ...e, bt });
        }
      }

      const v2Items = Array.from(byBucketDir.values())
        .map((it) => {
          const isBull = it.direction === 'BULL';
          const x = ts.timeToCoordinate(it.bt as Time);
          if (x === null || x < 6 || x > plotW - 6) return null;
          const bar = barByTime.get(it.bt);
          const price = bar ? (isBull ? bar.low : bar.high) : it.spot;
          const anchorY = this.series?.priceToCoordinate(price) ?? null;
          if (anchorY === null) return null;
          return { ...it, isBull, x, anchorY };
        })
        .filter((x): x is NonNullable<typeof x> => x !== null)
        .sort((a, b) => b.level - a.level || b.ts_ms - a.ts_ms);

      ctx.font = 'bold 10px -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif';
      const maxTravelV2 = Math.min(210, plotH * 0.55);
      for (const it of v2Items) {
        const meta = ignitionBadgeMeta(it);
        const clampedAnchor = Math.max(4, Math.min(plotH - 4, it.anchorY));
        const tipY = it.isBull ? clampedAnchor + 4 : clampedAnchor - 4;
        if (!showText) {
          v2DrawList.push({ x: it.x, isBull: it.isBull, meta, tipY, pill: null });
          continue;
        }
        const pillH = 18;
        const pillW = Math.max(66, Math.ceil(ctx.measureText(meta.text).width + 16));
        const pxLeft = Math.max(4, Math.min(plotW - pillW - 4, it.x - pillW / 2));
        const topY = findNonOverlappingY(pxLeft, pillW, pillH, clampedAnchor, it.isBull, plotH, occupiedRects, 22, maxTravelV2);
        if (topY === null) {
          v2DrawList.push({ x: it.x, isBull: it.isBull, meta, tipY, pill: null });
          continue;
        }
        occupiedRects.push({ left: pxLeft, right: pxLeft + pillW, top: topY, bottom: topY + pillH });
        v2DrawList.push({
          x: it.x,
          isBull: it.isBull,
          meta,
          tipY,
          pill: {
            pxLeft,
            topY,
            pillW,
            pillH,
            edgeY: it.isBull ? topY : topY + pillH,
            stemX: Math.max(pxLeft + 6, Math.min(pxLeft + pillW - 6, it.x)),
          },
        });
      }
    }

    // Phase 3: Pointers under pills
    for (const d of v1DrawList) drawCalloutPointer(ctx, d.x, d.stemX, d.edgeY, d.tipY, d.isBull, d.pointerCol, true);
    for (const d of v2DrawList) {
      if (d.pill) drawCalloutPointer(ctx, d.x, d.pill.stemX, d.pill.edgeY, d.tipY, d.isBull, d.meta.arrow, true);
      else drawCalloutPointer(ctx, d.x, d.x, d.tipY, d.tipY, d.isBull, d.meta.arrow, false);
    }

    // Phase 4: Pills on top
    ctx.font = 'bold 10px -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';

    for (const d of v1DrawList) {
      for (let k = 0; k < d.tags.length; k++) {
        const py = d.topY + k * (d.pillH + d.pillGap);
        ctx.fillStyle = d.isBull ? 'rgba(13, 110, 95, 0.94)' : 'rgba(153, 27, 27, 0.94)';
        ctx.strokeStyle = d.isBull ? 'rgba(45, 212, 191, 0.85)' : 'rgba(248, 113, 113, 0.85)';
        ctx.lineWidth = 1;
        ctx.setLineDash([]);
        ctx.beginPath();
        ctx.roundRect(d.pxLeft, py, d.pillW, d.pillH, 4);
        ctx.fill();
        ctx.stroke();
        ctx.fillStyle = '#f8fafc';
        ctx.fillText(d.tags[k], d.pxLeft + d.pillW / 2, py + d.pillH / 2 + 0.5);
      }
    }

    for (const d of v2DrawList) {
      if (!d.pill) continue;
      const { pxLeft, topY, pillW, pillH } = d.pill;
      const { meta } = d;
      ctx.save();
      ctx.beginPath();
      ctx.roundRect(pxLeft, topY, pillW, pillH, 4);
      ctx.fillStyle = meta.bg;
      ctx.fill();
      ctx.save();
      ctx.clip();
      ctx.fillStyle = meta.stripe;
      ctx.fillRect(pxLeft, topY, 3, pillH);
      ctx.restore();
      ctx.strokeStyle = meta.border;
      ctx.lineWidth = meta.lineW;
      ctx.setLineDash(meta.dash);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = meta.fg;
      ctx.fillText(meta.text, pxLeft + pillW / 2 + 1.5, topY + pillH / 2 + 0.5);
      ctx.restore();
    }
    ctx.restore();
  }
}
