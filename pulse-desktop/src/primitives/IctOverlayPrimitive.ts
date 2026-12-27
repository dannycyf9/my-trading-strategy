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
import type { IctPayload, Timeframe } from '../types/pulse';

interface IctPrimitiveData {
  enabled: boolean;
  tf: Timeframe;
  ict: IctPayload | null;
}

export class IctOverlayPrimitive implements IPanePrimitive<Time> {
  private chart: IChartApiBase<Time> | null = null;
  private series: ISeriesApi<'Candlestick', Time> | null = null;
  private requestUpdateCb: (() => void) | null = null;
  private state: IctPrimitiveData = { enabled: true, tf: '1m', ict: null };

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

  setState(next: IctPrimitiveData): void {
    this.state = next;
    this.requestUpdateCb?.();
  }

  updateAllViews(): void {}

  paneViews(): readonly IPanePrimitivePaneView[] {
    return this.views;
  }

  private draw(ctx: CanvasRenderingContext2D, plotW: number, plotH: number): void {
    const { enabled, tf, ict } = this.state;
    if (!enabled || tf === '1d' || !ict || !this.chart || !this.series) return;

    const ts = this.chart.timeScale();
    const step = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
    const snap = (sec: number) => (sec - (sec % step)) as Time;

    ctx.save();
    for (const s of ict.sessions ?? []) {
      const x1 = ts.timeToCoordinate(snap(s.start));
      const x2 = ts.timeToCoordinate(snap(s.end));
      if (x1 === null && x2 === null) continue;
      const lx = x1 === null ? 0 : Math.max(0, x1);
      const rx = x2 === null ? plotW : Math.min(plotW, x2);
      if (rx <= lx) continue;
      ctx.fillStyle = s.color ?? 'rgba(59, 130, 246, 0.08)';
      ctx.fillRect(lx, 0, rx - lx, plotH);
      ctx.fillStyle = 'rgba(148, 163, 184, 0.62)';
      ctx.font = '10px -apple-system, sans-serif';
      ctx.fillText(s.name, lx + 4, plotH - 6);
    }

    for (const f of ict.fvgs ?? []) {
      const x1 = ts.timeToCoordinate(snap(f.start_time));
      const x2 = ts.timeToCoordinate(snap(f.end_time));
      const y1 = this.series.priceToCoordinate(f.top);
      const y2 = this.series.priceToCoordinate(f.bottom);
      if (y1 === null || y2 === null || (x1 === null && x2 === null)) continue;
      const lx = x1 === null ? 0 : Math.max(0, x1);
      const rx = x2 === null ? plotW : Math.min(plotW, x2);
      if (rx <= lx) continue;
      const topY = Math.min(y1, y2);
      const heightY = Math.max(2, Math.abs(y2 - y1));
      const isBull = f.kind === 'BULL_FVG';
      const alpha = f.mitigated ? 0.07 : 0.16;
      ctx.fillStyle = isBull ? `rgba(16, 185, 129, ${alpha})` : `rgba(239, 68, 68, ${alpha})`;
      ctx.fillRect(lx, topY, rx - lx, heightY);
      ctx.strokeStyle = isBull ? 'rgba(16, 185, 129, 0.45)' : 'rgba(239, 68, 68, 0.45)';
      ctx.lineWidth = 0.8;
      ctx.strokeRect(lx, topY, rx - lx, heightY);
    }
    ctx.restore();
  }
}
