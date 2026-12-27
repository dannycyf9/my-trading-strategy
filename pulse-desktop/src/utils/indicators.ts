import type { CandleBar } from '../types/pulse';

const etHmFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

export function formatEtTime(t: number | string, includeEt = false): string {
  if (typeof t === 'string') return t;
  const s = etHmFormatter.format(new Date(t * 1000));
  return includeEt ? `${s} ET` : s;
}

export function formatCompactUsd(v: number | null | undefined, signed = true): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return '--';
  const abs = Math.abs(v);
  const sign = signed ? (v < 0 ? '-' : '+') : (v < 0 ? '-' : '');
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(abs >= 1e5 ? 0 : 1)}K`;
  return `${sign}$${abs.toFixed(0)}`;
}

// Compact axis formatter (<= 7 chars) so Pane 1 right scale width never balloons on $15M+ prints.
export function formatCompactFlowAxis(v: number): string {
  if (!Number.isFinite(v)) return '';
  if (v === 0) return '0';
  const abs = Math.abs(v);
  const sign = v < 0 ? '-' : '';
  if (abs >= 1e9) return `${sign}${(abs / 1e9).toFixed(1)}B`;
  if (abs >= 1e6) return `${sign}${(abs / 1e6).toFixed(abs >= 1e7 ? 1 : 1)}M`;
  if (abs >= 1e3) return `${sign}${Math.round(abs / 1e3)}K`;
  return `${sign}${Math.round(abs)}`;
}

export interface LinePoint {
  time: number | string;
  value?: number;
}

export function computeSmaSeries(candles: readonly CandleBar[], period: number): LinePoint[] {
  if (!candles.length || period < 1) return [];
  const win: number[] = [];
  let sum = 0;
  return candles.map((c) => {
    const cl = Number(c.close);
    if (!Number.isFinite(cl)) return { time: c.time };
    win.push(cl);
    sum += cl;
    if (win.length > period) sum -= win.shift() ?? 0;
    if (win.length < period) return { time: c.time };
    return { time: c.time, value: Number((sum / period).toFixed(4)) };
  });
}

export function computeEmaSeries(candles: readonly CandleBar[], period: number): LinePoint[] {
  if (!candles.length || period < 1) return [];
  const k = 2 / (period + 1);
  let ema: number | null = null;
  let seedSum = 0;
  let seedCount = 0;
  return candles.map((c) => {
    const cl = Number(c.close);
    if (!Number.isFinite(cl)) return { time: c.time };
    if (ema === null) {
      seedSum += cl;
      seedCount += 1;
      if (seedCount < period) return { time: c.time };
      ema = seedSum / period;
      return { time: c.time, value: Number(ema.toFixed(4)) };
    }
    ema = cl * k + ema * (1 - k);
    return { time: c.time, value: Number(ema.toFixed(4)) };
  });
}

export function aggregateBars(bars1m: readonly CandleBar[], stepSec: number): CandleBar[] {
  const buckets = new Map<number, CandleBar>();
  for (const b of bars1m) {
    if (typeof b.time !== 'number') continue;
    const t = b.time - (b.time % stepSec);
    const prev = buckets.get(t);
    if (!prev) {
      buckets.set(t, { time: t, open: b.open, high: b.high, low: b.low, close: b.close, volume: b.volume ?? 0 });
    } else {
      prev.high = Math.max(prev.high, b.high);
      prev.low = Math.min(prev.low, b.low);
      prev.close = b.close;
      prev.volume = (prev.volume ?? 0) + (b.volume ?? 0);
    }
  }
  return Array.from(buckets.values()).sort((a, b) => Number(a.time) - Number(b.time));
}
