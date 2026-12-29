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
  showAmtBoxes: boolean;
  showText: boolean;
  tf: Timeframe;
  ict: IctPayload | null;
}

export class IctOverlayPrimitive implements IPanePrimitive<Time> {
  private chart: IChartApiBase<Time> | null = null;
  private series: ISeriesApi<'Candlestick', Time> | null = null;
  private requestUpdateCb: (() => void) | null = null;
  private state: IctPrimitiveData = { enabled: true, showAmtBoxes: true, showText: true, tf: '1m', ict: null };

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
    const { enabled, showAmtBoxes, showText, tf, ict } = this.state;
    if (tf === '1d' || !ict || !this.chart || !this.series) return;
    if (!enabled && !showAmtBoxes) return;

    const ts = this.chart.timeScale();
    const step = tf === '15m' ? 900 : tf === '5m' ? 300 : 60;
    const snap = (sec: number) => (sec - (sec % step)) as Time;

    ctx.save();
    if (enabled) {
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

      // 2) FVG / 09:30 1st FVG / iFVG + CE 50% dotted midline + fill %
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
        const isFirst = Boolean(f.is_first_p_fvg);
        const isInv = Boolean(f.inverted);
        const alpha = f.mitigated && !isInv ? 0.06 : isFirst ? 0.17 : isInv ? 0.14 : 0.15;

        let fillCol: string;
        let strokeCol: string;
        if (isFirst) {
          if (isInv) {
            const bullInv = f.inverted_kind === 'BULL_IFVG';
            fillCol = bullInv ? `rgba(5, 150, 105, ${alpha})` : `rgba(190, 18, 60, ${alpha})`;
            strokeCol = bullInv ? 'rgba(16, 185, 129, 0.85)' : 'rgba(244, 63, 94, 0.85)';
          } else {
            fillCol = `rgba(219, 39, 119, ${alpha})`;
            strokeCol = 'rgba(244, 114, 182, 0.85)';
          }
        } else if (isInv) {
          fillCol = `rgba(168, 85, 247, ${alpha})`;
          strokeCol = 'rgba(192, 132, 252, 0.72)';
        } else {
          fillCol = isBull ? `rgba(16, 185, 129, ${alpha})` : `rgba(239, 68, 68, ${alpha})`;
          strokeCol = isBull ? 'rgba(16, 185, 129, 0.50)' : 'rgba(239, 68, 68, 0.50)';
        }

        ctx.fillStyle = fillCol;
        ctx.fillRect(lx, topY, rx - lx, heightY);
        ctx.strokeStyle = strokeCol;
        ctx.lineWidth = isFirst ? 1.2 : 0.8;
        ctx.setLineDash(isFirst || isInv ? [4, 3] : []);
        ctx.strokeRect(lx, topY, rx - lx, heightY);
        ctx.setLineDash([]);

        // CE 50% dotted midline on unmitigated, first, or inverted gaps
        const ce = f.ce_level ?? 0.5 * (f.top + f.bottom);
        const yCe = this.series.priceToCoordinate(ce);
        if (yCe !== null && (!f.mitigated || isFirst || isInv)) {
          ctx.beginPath();
          ctx.strokeStyle = strokeCol;
          ctx.lineWidth = 0.8;
          ctx.setLineDash([2, 3]);
          ctx.moveTo(lx, yCe);
          ctx.lineTo(rx, yCe);
          ctx.stroke();
          ctx.setLineDash([]);
        }

        if (showText && rx - lx >= 28 && heightY >= 8) {
          const pct = typeof f.fill_pct === 'number' ? Math.round(f.fill_pct * 100) : 0;
          const lbl = isFirst
            ? isInv
              ? '⚡1st iFVG'
              : '★09:30 1st'
            : isInv
              ? 'iFVG'
              : pct > 0 && !f.mitigated
                ? `FVG ${pct}%`
                : 'FVG';
          ctx.fillStyle = strokeCol;
          ctx.font = isFirst ? 'bold 9.5px -apple-system, sans-serif' : '9px -apple-system, sans-serif';
          ctx.fillText(lbl, Math.min(rx - 2, lx + 4), topY + Math.min(heightY - 2, 10));
        }
      }

      // 3) Multi-TF Progressive CISD horizontal segments (M5 / M15)
      for (const cs of ict.cisds ?? []) {
        if (cs.invalidated) continue;
        const x1 = ts.timeToCoordinate(snap(cs.orig_time));
        const x2 = ts.timeToCoordinate(snap(cs.end_time));
        const y = this.series.priceToCoordinate(cs.price);
        if (y === null || (x1 === null && x2 === null)) continue;
        const lx = x1 === null ? 0 : Math.max(0, x1);
        const rx = x2 === null ? plotW : Math.min(plotW, x2);
        if (rx <= lx + 2) continue;
        const isBull = cs.direction === 'BULL';
        const isM15 = cs.tf === 'M15';
        const col = isBull ? 'rgba(59, 130, 246, 0.90)' : 'rgba(244, 63, 94, 0.90)';
        ctx.beginPath();
        ctx.strokeStyle = col;
        ctx.lineWidth = isM15 ? 2 : 1.1;
        ctx.setLineDash(isM15 ? [] : [4, 2]);
        ctx.moveTo(lx, y);
        ctx.lineTo(rx, y);
        ctx.stroke();
        ctx.setLineDash([]);
        if (showText) {
          ctx.fillStyle = col;
          ctx.font = isM15 ? 'bold 9.5px -apple-system, sans-serif' : '9px -apple-system, sans-serif';
          ctx.fillText(`CISD ${cs.tf}${isBull ? '▲' : '▼'}`, Math.min(plotW - 58, rx + 3), y + 3);
        }
      }
    }

    // 4) AMT Compact Value Area Boxes ([VAL..VAH], POC, Judas wicks, Break/Reclaim)
    if (showAmtBoxes) {
      for (const bx of ict.amt_boxes ?? []) {
        const x1 = ts.timeToCoordinate(snap(bx.start_time));
        const x2 = ts.timeToCoordinate(snap(bx.end_time));
        const yT = this.series.priceToCoordinate(bx.vah);
        const yB = this.series.priceToCoordinate(bx.val);
        if (yT === null || yB === null || (x1 === null && x2 === null)) continue;
        const lx = x1 === null ? 0 : Math.max(0, x1);
        const rx = x2 === null ? plotW : Math.min(plotW, x2);
        if (rx <= lx + 2) continue;
        const topY = Math.min(yT, yB);
        const hY = Math.max(3, Math.abs(yB - yT));
        const isActive = bx.status === 'ACTIVE';
        const isBullBrk = bx.status === 'BREAK_BULL';
        const bdCol = isActive
          ? 'rgba(245, 158, 11, 0.78)'
          : isBullBrk
            ? 'rgba(16, 185, 129, 0.75)'
            : 'rgba(239, 68, 68, 0.75)';
        ctx.fillStyle = isActive ? 'rgba(245, 158, 11, 0.09)' : 'rgba(148, 163, 184, 0.05)';
        ctx.fillRect(lx, topY, rx - lx, hY);
        ctx.strokeStyle = bdCol;
        ctx.lineWidth = isActive ? 1.1 : 0.9;
        ctx.setLineDash(isActive ? [] : [4, 3]);
        ctx.strokeRect(lx, topY, rx - lx, hY);
        ctx.setLineDash([]);

        const yPoc = this.series.priceToCoordinate(bx.poc);
        if (yPoc !== null) {
          ctx.beginPath();
          ctx.strokeStyle = 'rgba(245, 158, 11, 0.55)';
          ctx.lineWidth = 0.8;
          ctx.setLineDash([2, 3]);
          ctx.moveTo(lx, yPoc);
          ctx.lineTo(rx, yPoc);
          ctx.stroke();
          ctx.setLineDash([]);
        }

        if (showText) {
          ctx.font = 'bold 9px -apple-system, sans-serif';
          ctx.fillStyle = bdCol;
          const statusLbl = isActive
            ? bx.reclaimed
              ? '箱体·假破回收'
              : 'AMT箱体'
            : isBullBrk
              ? '突破▲'
              : '突破▼';
          ctx.fillText(statusLbl, lx + 3, Math.max(10, topY - 3));
          if (bx.judas_hi) {
            const jx = ts.timeToCoordinate(snap(bx.judas_hi.time));
            const jy = this.series.priceToCoordinate(bx.judas_hi.price);
            if (jx !== null && jy !== null && jx >= 4 && jx <= plotW - 36) {
              ctx.fillStyle = 'rgba(220, 38, 38, 0.92)';
              ctx.fillText('诱导▼', jx - 10, Math.max(10, jy - 4));
            }
          }
          if (bx.judas_lo) {
            const jx = ts.timeToCoordinate(snap(bx.judas_lo.time));
            const jy = this.series.priceToCoordinate(bx.judas_lo.price);
            if (jx !== null && jy !== null && jx >= 4 && jx <= plotW - 36) {
              ctx.fillStyle = 'rgba(16, 185, 129, 0.92)';
              ctx.fillText('诱导▲', jx - 10, Math.min(plotH - 4, jy + 11));
            }
          }
        }
      }
    }
    ctx.restore();
  }
}
