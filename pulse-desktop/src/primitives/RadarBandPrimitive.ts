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
import type { CandleBar, RadarReport, RadarVersion, Timeframe } from '../types/pulse';

interface RadarPrimitiveData {
  enabled: boolean;
  tf: Timeframe;
  mode: 'fixed' | 'rolling' | 'manual';
  radar: RadarReport | null;
  cursorTimeSec: number | null;
  candles: readonly CandleBar[];
}

function isVersionVisible(v: RadarVersion | null | undefined, limitMs: number, day: string): v is RadarVersion {
  if (!v) return false;
  if (v.quality !== 'OK' || v.symbol !== 'SPX' || v.session_date !== day) return false;
  const availMs = Date.parse(v.available_at);
  return Number.isFinite(availMs) && availMs <= limitMs && Number.isFinite(v.lower) && Number.isFinite(v.upper) && v.lower < v.anchor_spot && v.anchor_spot < v.upper;
}

function rollingEndMs(v: RadarVersion): number {
  const step = 30 * 60 * 1000;
  return (Math.floor(Date.parse(v.scheduled_at) / step) + 1) * step;
}

export class RadarBandPrimitive implements IPanePrimitive<Time> {
  private chart: IChartApiBase<Time> | null = null;
  private series: ISeriesApi<'Candlestick', Time> | null = null;
  private requestUpdateCb: (() => void) | null = null;
  private state: RadarPrimitiveData = {
    enabled: true,
    tf: '1m',
    mode: 'fixed',
    radar: null,
    cursorTimeSec: null,
    candles: [],
  };

  private readonly view: IPanePrimitivePaneView = {
    zOrder: (): PrimitivePaneViewZOrder => 'bottom',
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

  setState(next: RadarPrimitiveData): void {
    this.state = next;
    this.requestUpdateCb?.();
  }

  updateAllViews(): void {
    // Coordinates are computed freshly against the live timeScale/priceScale in draw().
  }

  paneViews(): readonly IPanePrimitivePaneView[] {
    return this.views;
  }

  private draw(ctx: CanvasRenderingContext2D, width: number, height: number): void {
    const { enabled, tf, mode, radar, cursorTimeSec, candles } = this.state;
    if (!enabled || tf === '1d' || !radar || !this.chart || !this.series || !candles.length) return;
    if (radar.symbol !== 'SPX') return;

    const baseLimitMs = Date.parse(radar.as_of);
    if (!Number.isFinite(baseLimitMs)) return;
    const limitMs = cursorTimeSec !== null ? Math.min(baseLimitMs, cursorTimeSec * 1000) : baseLimitMs;

    const pool = [...(radar.versions ?? [])];
    if (radar.fixed) pool.push(radar.fixed);
    if (radar.rolling) pool.push(radar.rolling);
    if (radar.manual) pool.push(radar.manual);

    const seen = new Set<string>();
    const segments = pool
      .filter((v) => {
        if (!v || seen.has(v.version_id) || v.mode !== mode) return false;
        if (!isVersionVisible(v, limitMs, radar.session_date)) return false;
        seen.add(v.version_id);
        return true;
      })
      .sort((a, b) => Date.parse(a.available_at) - Date.parse(b.available_at));

    if (!segments.length) return;

    const ts = this.chart.timeScale();
    const step = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
    const spacing = ts.options().barSpacing || 8;
    const activeId = segments[segments.length - 1].version_id;

    // Interpolate inside a candle so publication time is never rounded back to bar open.
    const xAt = (ms: number): number => {
      const t = ms / 1000;
      const bar = candles.find((b) => typeof b.time === 'number' && b.time + step > t);
      if (!bar || typeof bar.time !== 'number') return width;
      const x = ts.timeToCoordinate(bar.time as Time);
      return x === null ? width : x + (Math.max(0, t - bar.time) / step) * spacing;
    };

    ctx.save();
    segments.forEach((v, i) => {
      const start = Math.max(0, xAt(Date.parse(v.available_at)));
      let end = cursorTimeSec === null ? Infinity : cursorTimeSec * 1000;
      const next = segments[i + 1];
      if (next) end = Math.min(end, Date.parse(next.available_at));
      if (v.mode === 'rolling') end = Math.min(end, rollingEndMs(v));
      const right = Math.min(width, xAt(end));
      if (right <= start) return;

      const active = v.version_id === activeId;
      const levels = [v.upper, v.anchor_spot, v.lower];
      const rawYs = levels.map((p) => this.series?.priceToCoordinate(p) ?? null);
      if (rawYs.some((y) => y === null || !Number.isFinite(y))) return;
      const ys = rawYs.map((y) => Number(y));

      ctx.fillStyle = active ? 'rgba(160,132,244,0.085)' : 'rgba(160,132,244,0.04)';
      ctx.fillRect(start, ys[0], right - start, ys[2] - ys[0]);

      ys.forEach((y, j) => {
        ctx.setLineDash(j === 1 ? [5, 4] : []);
        ctx.strokeStyle = active ? '#b79afa' : '#796a9d';
        ctx.lineWidth = active ? 1.1 : 0.8;
        ctx.beginPath();
        ctx.moveTo(start, y);
        ctx.lineTo(right, y);
        ctx.stroke();

        if (!active || y < 0 || y > height || (j === 1 && Math.abs(ys[0] - ys[1]) < 17)) return;
        const label = `${['STR+', '锚', 'STR−'][j]}${width > 460 ? `  ${levels[j].toFixed(2)}` : ''}`;
        ctx.font = '600 11px -apple-system, sans-serif';
        ctx.textBaseline = 'middle';
        const w = Math.ceil(ctx.measureText(label).width) + 10;
        if (right - start < w) return;
        const center = Math.min(height - 9, Math.max(9, y));
        ctx.fillStyle = '#342b53';
        ctx.fillRect(right - w, center - 8, w, 16);
        ctx.fillStyle = '#e1d5ff';
        ctx.fillText(label, right - w + 5, center);
      });
    });
    ctx.restore();
  }
}
