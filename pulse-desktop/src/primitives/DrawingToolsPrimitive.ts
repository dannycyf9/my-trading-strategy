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
import { DEFAULT_FIB_LEVELS, type CandleBar, type DrawingKind, type DrawingRecord } from '../types/pulse';

export interface DrawingPoint {
  time: number;
  price: number;
}

export interface DrawingPayload {
  points?: DrawingPoint[];
  color?: string;
  label?: string;
  levels?: number[];
  hidden_levels?: number[];
}

export function getDrawingPoints(record: DrawingRecord): DrawingPoint[] {
  const p = record.payload as DrawingPayload;
  return Array.isArray(p?.points)
    ? p.points.filter((pt) => pt && Number.isFinite(pt.time) && Number.isFinite(pt.price))
    : [];
}

export function requiredPointsForKind(kind: DrawingKind): number {
  if (kind === 'horizontal_line' || kind === 'vertical_line' || kind === 'text_note' || kind === 'ohlc_snap_anchor') {
    return 1;
  }
  return 2;
}

const FIB_COLORS: Record<string, string> = {
  '0': '#94a3b8',
  '0.236': '#f87171',
  '0.382': '#fbbf24',
  '0.5': '#34d399',
  '0.618': '#22d3ee',
  '0.786': '#60a5fa',
  '1': '#a78bfa',
};

function distToSegment(px: number, py: number, x1: number, y1: number, x2: number, y2: number): number {
  const dx = x2 - x1;
  const dy = y2 - y1;
  const lenSq = dx * dx + dy * dy;
  if (lenSq < 1e-6) return Math.hypot(px - x1, py - y1);
  const t = Math.max(0, Math.min(1, ((px - x1) * dx + (py - y1) * dy) / lenSq));
  return Math.hypot(px - (x1 + t * dx), py - (y1 + t * dy));
}

export interface DrawingPrimitiveState {
  drawings: readonly DrawingRecord[];
  draft: DrawingRecord | null;
  selectedId: string | null;
  hoveredId: string | null;
}

export class DrawingToolsPrimitive implements IPanePrimitive<Time> {
  private chart: IChartApiBase<Time> | null = null;
  private series: ISeriesApi<'Candlestick', Time> | null = null;
  private requestUpdateCb: (() => void) | null = null;
  private state: DrawingPrimitiveState = {
    drawings: [],
    draft: null,
    selectedId: null,
    hoveredId: null,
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

  setState(next: DrawingPrimitiveState): void {
    this.state = next;
    this.requestUpdateCb?.();
  }

  updateAllViews(): void {}

  paneViews(): readonly IPanePrimitivePaneView[] {
    return this.views;
  }

  snapToOhlc(x: number, y: number, candles: readonly CandleBar[], thresholdPx = 16): DrawingPoint | null {
    if (!this.chart || !this.series || !candles.length) return null;
    const tRaw = this.chart.timeScale().coordinateToTime(x);
    if (typeof tRaw !== 'number') return null;
    let nearest: CandleBar | null = null;
    let bestDt = Infinity;
    for (const b of candles) {
      if (typeof b.time !== 'number') continue;
      const dt = Math.abs(b.time - tRaw);
      if (dt < bestDt) {
        bestDt = dt;
        nearest = b;
      }
    }
    if (!nearest || typeof nearest.time !== 'number') return null;
    const candidates = [nearest.open, nearest.high, nearest.low, nearest.close];
    let bestPrice: number | null = null;
    let bestDy = thresholdPx;
    for (const price of candidates) {
      const py = this.series.priceToCoordinate(price);
      if (py === null) continue;
      const dy = Math.abs(py - y);
      if (dy < bestDy) {
        bestDy = dy;
        bestPrice = price;
      }
    }
    return bestPrice === null ? null : { time: nearest.time, price: bestPrice };
  }

  hitTestDrawing(x: number, y: number, tolPx = 8): { id: string; handleIndex: number | null } | null {
    if (!this.chart || !this.series) return null;
    const ts = this.chart.timeScale();
    for (let i = this.state.drawings.length - 1; i >= 0; i--) {
      const d = this.state.drawings[i];
      const pts = getDrawingPoints(d);
      const pxPts = pts.map((pt) => ({
        x: ts.timeToCoordinate(pt.time as Time),
        y: this.series?.priceToCoordinate(pt.price) ?? null,
      }));
      // Check anchor handles first
      for (let h = 0; h < pxPts.length; h++) {
        const hp = pxPts[h];
        if (hp.x !== null && hp.y !== null && Math.hypot(x - hp.x, y - hp.y) <= tolPx + 2) {
          return { id: d.id, handleIndex: h };
        }
      }
      if (d.kind === 'horizontal_line' && pxPts[0]?.y != null && Math.abs(y - pxPts[0].y) <= tolPx) {
        return { id: d.id, handleIndex: null };
      }
      if (d.kind === 'vertical_line' && pxPts[0]?.x != null && Math.abs(x - pxPts[0].x) <= tolPx) {
        return { id: d.id, handleIndex: null };
      }
      if ((d.kind === 'text_note' || d.kind === 'ohlc_snap_anchor') && pxPts[0]?.x != null && pxPts[0]?.y != null) {
        if (Math.hypot(x - pxPts[0].x, y - pxPts[0].y) <= tolPx + 14) return { id: d.id, handleIndex: null };
      }
      if (pxPts.length >= 2 && pxPts[0].x !== null && pxPts[0].y !== null && pxPts[1].x !== null && pxPts[1].y !== null) {
        const x1 = pxPts[0].x;
        const y1 = pxPts[0].y;
        const x2 = pxPts[1].x;
        const y2 = pxPts[1].y;
        if (d.kind === 'trend_line' && distToSegment(x, y, x1, y1, x2, y2) <= tolPx) {
          return { id: d.id, handleIndex: null };
        }
        if (d.kind === 'ray') {
          const dx = x2 - x1;
          const dy = y2 - y1;
          const extX = dx === 0 ? x1 : x1 + dx * 20;
          const extY = dx === 0 ? y1 + Math.sign(dy || 1) * 4000 : y1 + dy * 20;
          if (distToSegment(x, y, x1, y1, extX, extY) <= tolPx) return { id: d.id, handleIndex: null };
        }
        if (d.kind === 'rectangle' || d.kind === 'price_range' || d.kind === 'fib_retracement') {
          const lx = Math.min(x1, x2);
          const rx = Math.max(x1, x2);
          const ty = Math.min(y1, y2);
          const by = Math.max(y1, y2);
          if (x >= lx - tolPx && x <= rx + tolPx && y >= ty - tolPx && y <= by + tolPx) {
            return { id: d.id, handleIndex: null };
          }
        }
      }
    }
    return null;
  }

  private draw(ctx: CanvasRenderingContext2D, width: number, height: number): void {
    if (!this.chart || !this.series) return;
    const all = this.state.draft ? [...this.state.drawings, this.state.draft] : this.state.drawings;
    if (!all.length) return;

    const ts = this.chart.timeScale();
    ctx.save();
    for (const d of all) {
      const pts = getDrawingPoints(d);
      if (!pts.length) continue;
      const p = (d.payload ?? {}) as DrawingPayload;
      const color = p.color ?? '#60a5fa';
      const isSelected = d.id === this.state.selectedId || d.id === this.state.draft?.id;
      const isHovered = d.id === this.state.hoveredId;
      const x1 = ts.timeToCoordinate(pts[0].time as Time);
      const y1 = this.series.priceToCoordinate(pts[0].price);

      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = isSelected ? 2 : isHovered ? 1.6 : 1.25;
      ctx.setLineDash([]);

      if (d.kind === 'horizontal_line' && y1 !== null) {
        ctx.setLineDash([6, 4]);
        ctx.beginPath();
        ctx.moveTo(0, y1);
        ctx.lineTo(width, y1);
        ctx.stroke();
        ctx.setLineDash([]);
        const lbl = p.label ? `${p.label} ${pts[0].price.toFixed(2)}` : pts[0].price.toFixed(2);
        ctx.font = '600 10px -apple-system, sans-serif';
        const tw = ctx.measureText(lbl).width + 10;
        ctx.fillStyle = 'rgba(15, 23, 42, 0.9)';
        ctx.fillRect(8, y1 - 16, tw, 15);
        ctx.fillStyle = color;
        ctx.fillText(lbl, 13, y1 - 5);
      } else if (d.kind === 'vertical_line' && x1 !== null) {
        ctx.setLineDash([5, 4]);
        ctx.beginPath();
        ctx.moveTo(x1, 0);
        ctx.lineTo(x1, height);
        ctx.stroke();
        ctx.setLineDash([]);
      } else if (d.kind === 'text_note' && x1 !== null && y1 !== null) {
        const text = p.label || '标注';
        ctx.font = '600 11px -apple-system, sans-serif';
        const tw = ctx.measureText(text).width + 12;
        ctx.fillStyle = 'rgba(15, 23, 42, 0.92)';
        ctx.strokeStyle = color;
        ctx.beginPath();
        ctx.roundRect(x1 - tw / 2, y1 - 22, tw, 18, 4);
        ctx.fill();
        ctx.stroke();
        ctx.fillStyle = '#f8fafc';
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(text, x1, y1 - 13);
        ctx.textAlign = 'left';
        ctx.textBaseline = 'alphabetic';
      } else if (d.kind === 'ohlc_snap_anchor' && x1 !== null && y1 !== null) {
        ctx.beginPath();
        ctx.arc(x1, y1, 5, 0, Math.PI * 2);
        ctx.fillStyle = '#facc15';
        ctx.fill();
        ctx.strokeStyle = '#0f172a';
        ctx.stroke();
      } else if (pts.length >= 2 && x1 !== null && y1 !== null) {
        const x2 = ts.timeToCoordinate(pts[1].time as Time);
        const y2 = this.series.priceToCoordinate(pts[1].price);
        if (x2 === null || y2 === null) continue;

        if (d.kind === 'trend_line') {
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(x2, y2);
          ctx.stroke();
        } else if (d.kind === 'ray') {
          const dx = x2 - x1;
          const dy = y2 - y1;
          const extX = dx === 0 ? x1 : x1 + dx * Math.max(10, width / Math.max(1, Math.abs(dx)));
          const extY = dx === 0 ? (dy >= 0 ? height : 0) : y1 + (dy / dx) * (extX - x1);
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(extX, extY);
          ctx.stroke();
        } else if (d.kind === 'rectangle') {
          const lx = Math.min(x1, x2);
          const ty = Math.min(y1, y2);
          ctx.fillStyle = 'rgba(96, 165, 250, 0.14)';
          ctx.fillRect(lx, ty, Math.abs(x2 - x1), Math.abs(y2 - y1));
          ctx.strokeRect(lx, ty, Math.abs(x2 - x1), Math.abs(y2 - y1));
        } else if (d.kind === 'price_range') {
          const lx = Math.min(x1, x2);
          const ty = Math.min(y1, y2);
          const diff = pts[1].price - pts[0].price;
          const pct = pts[0].price !== 0 ? (diff / pts[0].price) * 100 : 0;
          const bull = diff >= 0;
          const fill = bull ? 'rgba(16, 185, 129, 0.14)' : 'rgba(239, 68, 68, 0.14)';
          const stroke = bull ? '#34d399' : '#f87171';
          ctx.fillStyle = fill;
          ctx.strokeStyle = stroke;
          ctx.fillRect(lx, ty, Math.abs(x2 - x1), Math.abs(y2 - y1));
          ctx.strokeRect(lx, ty, Math.abs(x2 - x1), Math.abs(y2 - y1));
          const lbl = `${diff >= 0 ? '+' : ''}${diff.toFixed(2)} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)`;
          ctx.font = '600 11px -apple-system, sans-serif';
          const tw = ctx.measureText(lbl).width + 12;
          const midX = (x1 + x2) / 2;
          const midY = (y1 + y2) / 2;
          ctx.fillStyle = 'rgba(15, 23, 42, 0.92)';
          ctx.fillRect(midX - tw / 2, midY - 9, tw, 18);
          ctx.fillStyle = stroke;
          ctx.textAlign = 'center';
          ctx.textBaseline = 'middle';
          ctx.fillText(lbl, midX, midY);
          ctx.textAlign = 'left';
          ctx.textBaseline = 'alphabetic';
        } else if (d.kind === 'fib_retracement') {
          const levels = (p.levels?.length ? p.levels : [...DEFAULT_FIB_LEVELS]).slice().sort((a, b) => a - b);
          const hidden = new Set(p.hidden_levels ?? []);
          const lx = Math.min(x1, x2);
          const rx = Math.max(lx + 40, Math.max(x1, x2));
          const span = pts[1].price - pts[0].price;
          const visibleLevels = levels.filter((lv) => !hidden.has(lv));

          for (let li = 0; li < visibleLevels.length; li++) {
            const lv = visibleLevels[li];
            const price = pts[1].price - span * lv;
            const py = this.series.priceToCoordinate(price);
            if (py === null) continue;
            const col = FIB_COLORS[String(lv)] ?? '#93c5fd';

            if (li + 1 < visibleLevels.length) {
              const nextPrice = pts[1].price - span * visibleLevels[li + 1];
              const nextY = this.series.priceToCoordinate(nextPrice);
              if (nextY !== null) {
                ctx.fillStyle = li % 2 === 0 ? 'rgba(59, 130, 246, 0.08)' : 'rgba(16, 185, 129, 0.06)';
                ctx.fillRect(lx, Math.min(py, nextY), rx - lx, Math.abs(nextY - py));
              }
            }

            ctx.strokeStyle = col;
            ctx.lineWidth = lv === 0.5 || lv === 0.618 ? 1.5 : 1;
            ctx.setLineDash(lv === 0 || lv === 1 ? [] : [4, 3]);
            ctx.beginPath();
            ctx.moveTo(lx, py);
            ctx.lineTo(rx, py);
            ctx.stroke();
            ctx.setLineDash([]);

            ctx.font = '600 10px -apple-system, sans-serif';
            ctx.fillStyle = col;
            ctx.fillText(`${(lv * 100).toFixed(lv === 0 || lv === 0.5 || lv === 1 ? 0 : 1)}%  ${price.toFixed(2)}`, lx + 4, py - 3);
          }

          // Connecting diagonal anchor line
          ctx.strokeStyle = 'rgba(148, 163, 184, 0.55)';
          ctx.lineWidth = 1;
          ctx.setLineDash([2, 3]);
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(x2, y2);
          ctx.stroke();
          ctx.setLineDash([]);
        }
      }

      // Draw anchor handles when selected or hovered
      if (isSelected || isHovered) {
        for (const pt of pts) {
          const hx = ts.timeToCoordinate(pt.time as Time);
          const hy = this.series.priceToCoordinate(pt.price);
          if (hx === null || hy === null) continue;
          ctx.beginPath();
          ctx.arc(hx, hy, 4.5, 0, Math.PI * 2);
          ctx.fillStyle = '#0f172a';
          ctx.fill();
          ctx.strokeStyle = '#f8fafc';
          ctx.lineWidth = 1.5;
          ctx.stroke();
        }
      }
    }
    ctx.restore();
  }
}
