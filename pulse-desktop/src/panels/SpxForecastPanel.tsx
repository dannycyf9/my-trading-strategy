import { useEffect, useMemo, useRef, useState, type PointerEvent as ReactPointerEvent } from 'react';
import { getForecastV2, normalizeAsOf } from '../api/client';
import type { ForecastV2Bar, ForecastV2Frame, ForecastV2Path, ForecastV2Response } from '../types/pulse';
import { formatCompactUsd } from '../utils/indicators';

export interface SpxForecastPanelProps {
  activeDate?: string;
  asOf?: string | null;
}

const PATH_COLOR: Record<string, string> = {
  UP: '#34d399',
  RANGE: '#f59e0b',
  DOWN: '#fb7185',
};

const PATH_NAME: Record<string, string> = {
  UP: '偏强上行',
  RANGE: '区间震荡',
  DOWN: '偏弱下行',
};

const RANK_LETTERS = ['A', 'B', 'C'] as const;

function pathColor(id: string): string {
  return PATH_COLOR[id.toUpperCase()] ?? '#60a5fa';
}

function pathName(id: string): string {
  return PATH_NAME[id.toUpperCase()] ?? id;
}

function signedFmt(v: number, digits = 1): string {
  return `${v >= 0 ? '+' : ''}${v.toFixed(digits)}`;
}

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

function hmToMinutes(hm: string | undefined | null): number | null {
  if (!hm) return null;
  const m = String(hm).match(/^(\d{1,2}):(\d{2})/);
  if (!m) return null;
  const hh = Number(m[1]);
  const mm = Number(m[2]);
  if (!Number.isFinite(hh) || !Number.isFinite(mm) || hh < 0 || hh > 23 || mm < 0 || mm > 59) return null;
  return hh * 60 + mm;
}

function minutesToHm(totalMin: number): string {
  const clamped = ((Math.round(totalMin) % 1440) + 1440) % 1440;
  const hh = Math.floor(clamped / 60);
  const mm = clamped % 60;
  return `${String(hh).padStart(2, '0')}:${String(mm).padStart(2, '0')}`;
}

function getEtOffsetMinutes(dateStr: string, hh: number, mm: number): number {
  const probeUtc = Date.UTC(
    Number(dateStr.slice(0, 4)),
    Number(dateStr.slice(5, 7)) - 1,
    Number(dateStr.slice(8, 10)),
    hh + 5,
    mm
  );
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    timeZoneName: 'shortOffset',
  }).formatToParts(new Date(probeUtc));
  const tzPart = parts.find((p) => p.type === 'timeZoneName')?.value ?? 'GMT-5';
  const m = tzPart.match(/GMT([+-])(\d{1,2})(?::(\d{2}))?/);
  if (!m) return -300;
  const sign = m[1] === '-' ? -1 : 1;
  return sign * (Number(m[2]) * 60 + Number(m[3] ?? '0'));
}

function parseEtDateHmToUtcMs(dateStr: string, hm: string | undefined | null): number | null {
  if (!dateStr || !/^\d{4}-\d{2}-\d{2}$/.test(dateStr) || !hm) return null;
  const m = String(hm).match(/^(\d{2}):(\d{2})/);
  if (!m) return null;
  const hh = Number(m[1]);
  const mm = Number(m[2]);
  if (!Number.isFinite(hh) || !Number.isFinite(mm)) return null;
  const offsetMin = getEtOffsetMinutes(dateStr, hh, mm);
  return (
    Date.UTC(
      Number(dateStr.slice(0, 4)),
      Number(dateStr.slice(5, 7)) - 1,
      Number(dateStr.slice(8, 10)),
      hh,
      mm
    ) -
    offsetMin * 60_000
  );
}

const etDateFormatter = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'America/New_York',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
});

function utcMsToEtDateStr(ms: number): string {
  return etDateFormatter.format(new Date(ms));
}

function parseFrameAnchorMs(dateStr: string, frame: ForecastV2Frame): number | null {
  if (frame.anchor_et) {
    const ms = Date.parse(frame.anchor_et);
    if (Number.isFinite(ms)) return ms;
  }
  return parseEtDateHmToUtcMs(dateStr, frame.anchor_hm);
}

function isOkFrame(frame: ForecastV2Frame | null): frame is ForecastV2Frame & {
  price: number;
  unit: number;
  intraday_mean: number;
  balance: number;
  change: number;
  reference_box: { lower: number; upper: number };
} {
  if (!frame) return false;
  if (frame.status && frame.status !== 'OK') return false;
  return (
    typeof frame.price === 'number' &&
    Number.isFinite(frame.price) &&
    typeof frame.unit === 'number' &&
    Number.isFinite(frame.unit) &&
    typeof frame.intraday_mean === 'number' &&
    Number.isFinite(frame.intraday_mean) &&
    typeof frame.balance === 'number' &&
    Number.isFinite(frame.balance) &&
    typeof frame.change === 'number' &&
    Number.isFinite(frame.change) &&
    Boolean(
      frame.reference_box &&
        typeof frame.reference_box.lower === 'number' &&
        Number.isFinite(frame.reference_box.lower) &&
        typeof frame.reference_box.upper === 'number' &&
        Number.isFinite(frame.reference_box.upper)
    )
  );
}

function drawSmoothCurve(ctx: CanvasRenderingContext2D, pts: Array<[number, number]>) {
  if (pts.length < 2) return;
  ctx.moveTo(pts[0][0], pts[0][1]);
  if (pts.length === 2) {
    ctx.lineTo(pts[1][0], pts[1][1]);
    return;
  }
  for (let i = 0; i < pts.length - 1; i++) {
    const p0 = pts[Math.max(0, i - 1)];
    const p1 = pts[i];
    const p2 = pts[i + 1];
    const p3 = pts[Math.min(pts.length - 1, i + 2)];
    const cp1x = p1[0] + (p2[0] - p0[0]) / 6;
    const cp1y = p1[1] + (p2[1] - p0[1]) / 6;
    const cp2x = p2[0] - (p3[0] - p1[0]) / 6;
    const cp2y = p2[1] - (p3[1] - p1[1]) / 6;
    ctx.bezierCurveTo(cp1x, cp1y, cp2x, cp2y, p2[0], p2[1]);
  }
}

function buildSlotLabels(
  firstBarHm: string | undefined,
  horizonEndHm: string | undefined,
  barCount: number,
  minSlotsForFrame: number
): string[] {
  const startMin = hmToMinutes(firstBarHm) ?? 9 * 60 + 35; // 09:35 ET first completed 5m bar
  const endMin = hmToMinutes(horizonEndHm) ?? 16 * 60;
  const horizonCount = endMin >= startMin ? Math.floor((endMin - startMin) / 5) + 1 : 0;
  const totalSlots = Math.min(120, Math.max(barCount, horizonCount, minSlotsForFrame, 24));
  const labels: string[] = [];
  for (let i = 0; i < totalSlots; i++) {
    labels.push(minutesToHm(startMin + i * 5));
  }
  return labels;
}

function pickCheckpointIndices(steps: number[], len: number): number[] {
  if (len <= 0) return [];
  if (len <= 4) return Array.from({ length: len }, (_, i) => i);
  const picked = new Set<number>();
  const wantedSteps = [3, 6, 12]; // +15m, +30m, +60m
  for (const ws of wantedSteps) {
    const exact = steps.indexOf(ws);
    if (exact >= 0 && exact < len) picked.add(exact);
  }
  if (picked.size < 2) {
    picked.add(Math.floor((len - 1) * 0.25));
    picked.add(Math.floor((len - 1) * 0.5));
    picked.add(Math.floor((len - 1) * 0.75));
  }
  picked.add(len - 1);
  return Array.from(picked).sort((a, b) => a - b).slice(0, 6);
}

function interpolateSeriesAtSlot(
  startSlot: number,
  startVal: number,
  steps: number[],
  values: Array<number | null> | undefined,
  targetSlot: number
): number | null {
  if (!values?.length || targetSlot < startSlot) return null;
  if (targetSlot === startSlot) return startVal;
  let prevS = startSlot;
  let prevV = startVal;
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (typeof v !== 'number' || !Number.isFinite(v)) continue;
    const step = typeof steps[i] === 'number' && Number.isFinite(steps[i]) ? steps[i] : i + 1;
    const s = startSlot + step;
    if (s === targetSlot) return v;
    if (s > targetSlot) {
      const ratio = s > prevS ? (targetSlot - prevS) / (s - prevS) : 1;
      return prevV + (v - prevV) * ratio;
    }
    prevS = s;
    prevV = v;
  }
  return null;
}

function getLayoutMetrics(w: number, h: number) {
  const wide = w >= 620;
  const gexW = wide ? 96 : 58;
  const axisW = wide ? 54 : 44;
  const left = wide ? 12 : 8;
  const right = w - axisW - gexW - (wide ? 12 : 8);
  const top = 28;
  const bottom = h - 26;
  const plotW = Math.max(60, right - left);
  const plotH = Math.max(60, bottom - top);
  return { wide, gexW, axisW, left, right, top, bottom, plotW, plotH };
}

function resolveAnchorIdx(visibleBars: ForecastV2Bar[], anchorHm: string): number {
  const exact = visibleBars.findIndex((b) => b.end_hm === anchorHm);
  if (exact >= 0) return exact;
  for (let i = visibleBars.length - 1; i >= 0; i--) {
    if (visibleBars[i].end_hm <= anchorHm) return i;
  }
  return -1;
}

function resolveHorizonSteps(frame: ForecastV2Frame): number[] {
  if (Array.isArray(frame.horizon_steps) && frame.horizon_steps.length > 0) {
    return frame.horizon_steps;
  }
  const maxLen = Math.max(0, ...(frame.paths ?? []).map((p) => p.targets?.length ?? 0));
  return Array.from({ length: maxLen }, (_, i) => i + 1);
}

function lastFiniteTarget(path: ForecastV2Path): number | null {
  const arr = path.targets ?? [];
  for (let i = arr.length - 1; i >= 0; i--) {
    const v = arr[i];
    if (typeof v === 'number' && Number.isFinite(v)) return v;
  }
  return null;
}

export function SpxForecastPanel({ activeDate = '', asOf = null }: SpxForecastPanelProps) {
  const [mode, setMode] = useState<'forward' | 'replay'>('forward');
  const [manualDate, setManualDate] = useState<string | null>(null);
  const [frameIdx, setFrameIdx] = useState(0);
  const [focusIdx, setFocusIdx] = useState<number | null>(null);
  const [showBand, setShowBand] = useState(true);
  const [showBox, setShowBox] = useState(true);
  const [canvasWidth, setCanvasWidth] = useState(336);
  const [hoverSlot, setHoverSlot] = useState<number | null>(null);

  const normAsOf = normalizeAsOf(asOf);
  const isGlobalReplay = normAsOf !== null;
  const effectiveDate = isGlobalReplay ? activeDate : (manualDate ?? (activeDate || null));
  const sessionKey = `${mode}|${effectiveDate ?? ''}`;
  const reqKey = `${sessionKey}|${normAsOf ?? 'LIVE'}`;

  const [state, setState] = useState<{
    sessionKey: string;
    key: string;
    resp: ForecastV2Response | null;
    error: string | null;
    loading: boolean;
  }>({ sessionKey, key: reqKey, resp: null, error: null, loading: false });

  const reqSeqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const wrapRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  useEffect(() => {
    const el = wrapRef.current;
    if (!el) return;
    const syncWidth = () => {
      const next = Math.max(240, Math.round(el.clientWidth || 336));
      setCanvasWidth((prev) => (prev === next ? prev : next));
    };
    syncWidth();
    if (typeof ResizeObserver === 'undefined') return;
    const obs = new ResizeObserver(syncWidth);
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    const seq = ++reqSeqRef.current;

    if (isGlobalReplay && !effectiveDate) {
      setState({ sessionKey, key: reqKey, resp: null, error: null, loading: false });
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;
    setState((prev) => ({
      sessionKey,
      key: reqKey,
      resp: prev.sessionKey === sessionKey && !prev.error ? prev.resp : null,
      error: null,
      loading: true,
    }));

    getForecastV2({ mode, date: effectiveDate, signal: controller.signal })
      .then((r) => {
        if (reqSeqRef.current !== seq) return;
        setState({ sessionKey, key: reqKey, resp: r, error: null, loading: false });
        const frames = (r.day?.frames ?? []).filter((f): f is ForecastV2Frame => f !== null);
        setFrameIdx(Math.max(0, frames.length - 1));
        setFocusIdx(null);
        setHoverSlot(null);
      })
      .catch((err) => {
        if (isAbortError(err) || reqSeqRef.current !== seq) return;
        setState({
          sessionKey,
          key: reqKey,
          resp: null,
          error: err instanceof Error ? err.message : String(err),
          loading: false,
        });
      });

    return () => {
      controller.abort();
    };
  }, [sessionKey, reqKey, mode, effectiveDate, isGlobalReplay]);

  const resp = state.sessionKey === sessionKey && !state.error ? state.resp : null;
  const error = state.sessionKey === sessionKey ? state.error : null;
  const loading = state.sessionKey === sessionKey ? state.loading : false;

  const dates = mode === 'forward' ? (resp?.forward_dates ?? []) : (resp?.replay_dates ?? []);
  const rawDay = resp?.day ?? null;
  const cutoffMs = normAsOf ? Date.parse(normAsOf) : null;
  const validCutoffMs = cutoffMs !== null && Number.isFinite(cutoffMs) ? cutoffMs : null;
  const cutoffEtDate = validCutoffMs !== null ? utcMsToEtDateStr(validCutoffMs) : null;
  // R4 cross-day rule: in strict causal replay, cutoff ET date AND day.date MUST equal activeDate.
  const dateMismatch = Boolean(
    isGlobalReplay &&
      effectiveDate &&
      ((rawDay && rawDay.date !== effectiveDate) || (cutoffEtDate && cutoffEtDate !== effectiveDate))
  );
  const day = dateMismatch ? null : rawDay;

  const visibleFrames = useMemo(() => {
    if (!day) return [] as ForecastV2Frame[];
    const all = (day.frames ?? []).filter((f): f is ForecastV2Frame => f !== null);
    if (validCutoffMs === null) return all;
    return all.filter((f) => {
      if (f.date && f.date !== day.date) return false;
      const anchorMs = parseFrameAnchorMs(day.date, f);
      if (anchorMs === null || anchorMs > validCutoffMs) return false;
      if (utcMsToEtDateStr(anchorMs) !== day.date) return false;
      const isOk = !f.status || f.status === 'OK';
      if (isOk) {
        // R4: OK frames in strict causal replay MUST carry a valid same-day issued timestamp <= cutoff.
        if (typeof f.issued !== 'string' || !f.issued.trim()) return false;
        const issuedMs = Date.parse(f.issued);
        if (!Number.isFinite(issuedMs) || issuedMs > validCutoffMs) return false;
        if (utcMsToEtDateStr(issuedMs) !== day.date) return false;
      } else if (f.issued) {
        const issuedMs = Date.parse(f.issued);
        if (!Number.isFinite(issuedMs) || issuedMs > validCutoffMs) return false;
        if (utcMsToEtDateStr(issuedMs) !== day.date) return false;
      }
      return true;
    });
  }, [day, validCutoffMs]);

  const clampedIdx = Math.min(frameIdx, Math.max(0, visibleFrames.length - 1));
  const frame = visibleFrames[clampedIdx] ?? null;
  const frameOk = isOkFrame(frame);

  // Strictly causal bars: same ET date, end_time <= cutoffMs AND <= selected frame anchor_hm (no future bar leakage!).
  const visibleBars = useMemo(() => {
    if (!day) return [] as ForecastV2Bar[];
    const bars = day.bars ?? [];
    const frameAnchorMs = frame ? parseFrameAnchorMs(day.date, frame) : null;
    const limitMs =
      validCutoffMs !== null
        ? frameAnchorMs !== null
          ? Math.min(validCutoffMs, frameAnchorMs)
          : validCutoffMs
        : frameAnchorMs;
    if (limitMs === null) return bars;
    return bars.filter((b) => {
      const bMs = b.end_et ? Date.parse(b.end_et) : parseEtDateHmToUtcMs(day.date, b.end_hm);
      return (
        bMs !== null &&
        Number.isFinite(bMs) &&
        bMs <= limitMs &&
        utcMsToEtDateStr(bMs) === day.date
      );
    });
  }, [day, frame, validCutoffMs]);

  // Causal flip count computed strictly from visible OK frames up to selected frame (NEVER day.telemetry.flip_count).
  const causalFlipCount = useMemo(() => {
    let count = 0;
    for (let i = 0; i <= clampedIdx && i < visibleFrames.length; i++) {
      const f = visibleFrames[i];
      if (f && (!f.status || f.status === 'OK') && f.flipped_from) count++;
    }
    return count;
  }, [visibleFrames, clampedIdx]);

  const timeline = useMemo(() => {
    if (!day || !frame) {
      return { anchorIdx: -1, horizonSteps: [] as number[], slotLabels: [] as string[], horizonEndHm: '16:00' };
    }
    const anchorIdx = resolveAnchorIdx(visibleBars, frame.anchor_hm);
    const horizonSteps = resolveHorizonSteps(frame);
    const maxStep = horizonSteps.length ? Math.max(...horizonSteps) : 0;
    const horizonEndHm = frame.horizon_end_hm ?? day.horizon_end_hm ?? '16:00';
    const minSlotsForFrame = anchorIdx >= 0 ? anchorIdx + maxStep + 1 : maxStep + 1;
    const slotLabels = buildSlotLabels(day.bars?.[0]?.end_hm, horizonEndHm, day.bars?.length ?? 0, minSlotsForFrame);
    return { anchorIdx, horizonSteps, slotLabels, horizonEndHm };
  }, [day, frame, visibleBars]);

  const statusBadge = error
    ? 'ERROR'
    : loading
      ? 'LOADING'
      : !day || !frame
        ? 'MISSING'
        : frameOk
          ? isGlobalReplay
            ? 'CAUSAL'
            : 'OK'
          : 'SKIPPED';

  const canvasHeight = canvasWidth >= 620 ? 360 : 255;
  const isWide = canvasWidth >= 620;

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const dpr = Math.min(2.5, window.devicePixelRatio || 1);
    const w = canvasWidth;
    const h = canvasHeight;
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
      canvas.style.height = `${h}px`;
    }
    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    ctx.fillStyle = '#080d16';
    ctx.fillRect(0, 0, w, h);

    if (!day || !frame) {
      ctx.fillStyle = '#64748b';
      ctx.font = '11.5px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText(
        error
          ? '预测数据加载失败'
          : isGlobalReplay
            ? '当前截止时刻无因果可见预测帧 (MISSING)'
            : '暂无路径预测帧数据 (MISSING)',
        w / 2,
        h / 2
      );
      return;
    }

    const { wide, gexW, axisW, left, right, top, bottom, plotW, plotH } = getLayoutMetrics(w, h);
    const { anchorIdx, horizonSteps, slotLabels, horizonEndHm } = timeline;
    const totalSlots = Math.max(slotLabels.length, 24);
    const slotX = (i: number) => left + (Math.max(0, Math.min(totalSlots - 1, i)) / Math.max(1, totalSlots - 1)) * plotW;

    // Collect Y-axis bounds STRICTLY from causally visible bars and active OK frame
    // (Do NOT include distant frame.nodes strikes that blow up the price scale.)
    const allPrices: number[] = [];
    for (let i = 0; i <= Math.min(anchorIdx, visibleBars.length - 1); i++) {
      const ohlc = visibleBars[i]?.ohlc;
      if (ohlc) allPrices.push(ohlc[1], ohlc[2]);
    }
    if (frameOk) {
      allPrices.push(frame.reference_box.lower, frame.reference_box.upper, frame.price);
      for (const p of frame.paths ?? []) {
        for (const t of p.targets ?? []) if (typeof t === 'number' && Number.isFinite(t)) allPrices.push(t);
        if (showBand) {
          for (const b of p.band_low ?? []) if (typeof b === 'number' && Number.isFinite(b)) allPrices.push(b);
          for (const b of p.band_high ?? []) if (typeof b === 'number' && Number.isFinite(b)) allPrices.push(b);
        }
      }
    }

    if (!allPrices.length) {
      ctx.fillStyle = '#fbbf24';
      ctx.font = '11.5px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText(
        frame.status === 'SKIPPED'
          ? `SKIPPED: ${frame.unavailable_reason ?? '缺帧'}`
          : '当前锚点无可用价格样本',
        w / 2,
        h / 2
      );
      return;
    }

    const rawMin = Math.min(...allPrices);
    const rawMax = Math.max(...allPrices);
    const rawSpan = Math.max(2, rawMax - rawMin);
    const pad = Math.max(1.5, rawSpan * 0.09);
    const minP = rawMin - pad;
    const maxP = rawMax + pad;
    const span = Math.max(1, maxP - minP);
    const toY = (p: number) => bottom - ((p - minP) / span) * plotH;

    // Causal cutoff coordinates
    const safeAnchorIdx = Math.max(0, anchorIdx);
    const cutX = anchorIdx >= 0 ? slotX(safeAnchorIdx) : left;

    // Phase backgrounds
    ctx.fillStyle = 'rgba(13, 21, 34, 0.72)';
    ctx.fillRect(left, top, Math.max(0, cutX - left), plotH);
    ctx.fillStyle = 'rgba(59, 130, 246, 0.065)';
    ctx.fillRect(cutX, top, Math.max(0, right - cutX), plotH);

    // Horizontal price grid & nice rounded ticks
    const tickStep =
      [1, 2, 5, 10, 15, 20, 25, 50, 100, 200].find((n) => n >= span / (wide ? 7 : 5)) ?? Math.ceil(span / 6);
    ctx.font = `500 ${wide ? 10.5 : 10}px ui-monospace, Menlo, monospace`;
    ctx.textAlign = 'left';
    for (let p = Math.ceil(minP / tickStep) * tickStep; p <= maxP; p += tickStep) {
      const py = toY(p);
      if (py < top + 8 || py > bottom - 8) continue;
      ctx.strokeStyle = '#162235';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(left, py);
      ctx.lineTo(right, py);
      ctx.stroke();
      ctx.fillStyle = '#7f96b3';
      ctx.fillText(p.toFixed(0), right + 6, py + 3.5);
    }

    // Vertical ET time grid & bottom labels
    const gridStep = totalSlots > 48 ? 12 : 6; // 60m for full day, 30m for half day
    const labelStride = wide ? gridStep : totalSlots > 48 ? 18 : 12;
    const idx1005 = slotLabels.indexOf('10:05');
    ctx.textAlign = 'center';
    for (let si = 0; si < totalSlots; si += gridStep) {
      const sx = slotX(si);
      const is1005 = si === idx1005;
      ctx.strokeStyle = is1005 ? 'rgba(147, 197, 253, 0.35)' : '#1a273b';
      ctx.lineWidth = is1005 ? 1.1 : 1;
      ctx.setLineDash(is1005 ? [4, 3] : [2, 4]);
      ctx.beginPath();
      ctx.moveTo(sx, top);
      ctx.lineTo(sx, bottom);
      ctx.stroke();
      ctx.setLineDash([]);
      if (si % labelStride === 0 || (si === idx1005 && wide)) {
        const clampedX = Math.max(left + 16, Math.min(right - 16, sx));
        ctx.fillStyle = is1005 ? '#cbd5e1' : '#7f96b3';
        ctx.font = `${is1005 ? 600 : 500} ${wide ? 10 : 9.5}px ui-monospace, Menlo, monospace`;
        ctx.fillText(slotLabels[si] ?? '', clampedX, bottom + 15);
      }
    }
    // Always draw terminal horizon_end_hm label if not overlapping the last grid label
    const endIdx = totalSlots - 1;
    if (endIdx > 0 && endIdx % labelStride !== 0) {
      const endLbl = slotLabels[endIdx] ?? horizonEndHm;
      const ex = slotX(endIdx);
      ctx.fillStyle = '#93c5fd';
      ctx.font = `600 ${wide ? 10 : 9.5}px ui-monospace, Menlo, monospace`;
      ctx.textAlign = 'right';
      ctx.fillText(endLbl, Math.min(right, ex + 2), bottom + 15);
    }

    // Subtle date watermark at bottom-right under the GEX column
    ctx.fillStyle = '#475569';
    ctx.font = '500 9.5px ui-monospace, Menlo, monospace';
    ctx.textAlign = 'right';
    ctx.fillText(`${day.date} ET`, w - 6, bottom + 15);

    // Header phase captions (explicitly reset textAlign = 'left' so never clipped)
    ctx.font = `600 ${wide ? 10.5 : 9.5}px ui-monospace, Menlo, monospace`;
    ctx.textAlign = 'left';
    if (cutX - left > 64) {
      ctx.fillStyle = '#94a3b8';
      ctx.fillText(wide ? '已发生 5m (因果已知)' : '因果已知 5m', left + 4, 17);
    }
    if (right - cutX > 64) {
      ctx.fillStyle = '#93c5fd';
      const headTxt = wide ? `推演 → ${horizonEndHm} ET` : `→ ${horizonEndHm}`;
      ctx.textAlign = 'right';
      ctx.fillText(headTxt, right - 4, 17);
    }

    // Clip plot area for walls, bars, reference box, curves & bands
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, plotW, plotH);
    ctx.clip();

    // Wall dashed horizontal reference lines (strictly when inside [minP, maxP])
    if (frameOk && wide) {
      const drawWall = (wall: [number, number] | null | undefined, label: string) => {
        if (!wall || !Number.isFinite(wall[0])) return;
        const wy = toY(wall[0]);
        if (wy < top + 6 || wy > bottom - 6) return;
        const wCol = wall[1] >= 0 ? '#34d399' : '#fb7185';
        ctx.strokeStyle = `${wCol}66`;
        ctx.lineWidth = 1;
        ctx.setLineDash([6, 4]);
        ctx.beginPath();
        ctx.moveTo(left, wy);
        ctx.lineTo(right, wy);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.font = '600 9.5px ui-monospace, Menlo, monospace';
        ctx.textAlign = 'left';
        ctx.fillStyle = wCol;
        ctx.fillText(`${label} ${wall[0]} · ${formatCompactUsd(wall[1], false)}`, left + 4, wy - 4);
      };
      drawWall(frame.wall_above, '上墙');
      drawWall(frame.wall_below, '下墙');
    }

    // Causal 5m candlesticks (strictly up to anchorIdx)
    const barStepPx = plotW / Math.max(1, totalSlots - 1);
    const candleHalf = Math.max(1.6, Math.min(4.2, barStepPx * 0.34));
    for (let i = 0; i <= Math.min(anchorIdx, visibleBars.length - 1); i++) {
      const ohlc = visibleBars[i]?.ohlc;
      if (!ohlc) continue;
      const [o, hi, lo, c] = ohlc;
      const cx = slotX(i);
      const col = c >= o ? '#10b981' : '#ef4444';
      ctx.strokeStyle = col;
      ctx.lineWidth = 1.2;
      ctx.fillStyle = col;
      ctx.beginPath();
      ctx.moveTo(cx, toY(hi));
      ctx.lineTo(cx, toY(lo));
      ctx.stroke();
      const yO = toY(o);
      const yC = toY(c);
      ctx.fillRect(cx - candleHalf, Math.min(yO, yC), candleHalf * 2, Math.max(1.5, Math.abs(yC - yO)));
    }

    if (frameOk) {
      // Reference box
      if (showBox) {
        const boxTop = toY(frame.reference_box.upper);
        const boxBot = toY(frame.reference_box.lower);
        const boxCol = pathColor(frame.dominant_id ?? 'RANGE');
        ctx.fillStyle = `${boxCol}14`;
        ctx.strokeStyle = `${boxCol}66`;
        ctx.lineWidth = 1;
        ctx.setLineDash([4, 4]);
        ctx.fillRect(cutX, Math.min(boxTop, boxBot), Math.max(0, right - cutX), Math.max(2, Math.abs(boxBot - boxTop)));
        ctx.strokeRect(cutX, Math.min(boxTop, boxBot), Math.max(0, right - cutX), Math.max(2, Math.abs(boxBot - boxTop)));
        ctx.setLineDash([]);
      }

      const paths = frame.paths ?? [];
      const drawOrder = paths
        .map((_, idx) => idx)
        .sort((a, b) => (a === focusIdx ? 1 : 0) - (b === focusIdx ? 1 : 0));

      const endTags: Array<{
        idx: number;
        col: string;
        endVal: number;
        ptX: number;
        rawY: number;
        tagY: number;
        dimmed: boolean;
      }> = [];

      for (const j of drawOrder) {
        const path = paths[j];
        if (!path) continue;
        const col = pathColor(path.id);
        const dimmed = focusIdx !== null && focusIdx !== j;
        const focused = focusIdx === j || (focusIdx === null && j === 0);

        const pts: Array<[number, number]> = [[cutX, toY(frame.price)]];
        const upperPts: Array<[number, number]> = [[cutX, toY(frame.price)]];
        const lowerPts: Array<[number, number]> = [[cutX, toY(frame.price)]];

        let lastVal: number | null = null;
        (path.targets ?? []).forEach((tgt, idx) => {
          if (typeof tgt !== 'number' || !Number.isFinite(tgt)) return;
          const step = typeof horizonSteps[idx] === 'number' && Number.isFinite(horizonSteps[idx]) ? horizonSteps[idx] : idx + 1;
          const slot = Math.min(totalSlots - 1, safeAnchorIdx + step);
          const px = slotX(slot);
          pts.push([px, toY(tgt)]);
          lastVal = tgt;
          const loB = path.band_low?.[idx];
          const hiB = path.band_high?.[idx];
          if (typeof loB === 'number' && Number.isFinite(loB) && typeof hiB === 'number' && Number.isFinite(hiB)) {
            lowerPts.push([px, toY(loB)]);
            upperPts.push([px, toY(hiB)]);
          }
        });

        // Confidence band polygon for focused (or primary A) path
        if (showBand && focused && upperPts.length >= 2 && lowerPts.length === upperPts.length) {
          const grad = ctx.createLinearGradient(cutX, 0, pts[pts.length - 1][0], 0);
          grad.addColorStop(0, `${col}36`);
          grad.addColorStop(1, `${col}12`);
          ctx.fillStyle = grad;
          ctx.beginPath();
          drawSmoothCurve(ctx, upperPts);
          for (let k = lowerPts.length - 1; k >= 0; k--) {
            ctx.lineTo(lowerPts[k][0], lowerPts[k][1]);
          }
          ctx.closePath();
          ctx.fill();
        }

        // Smooth Catmull-Rom curve
        ctx.save();
        ctx.globalAlpha = dimmed ? 0.22 : focused ? 0.98 : 0.78;
        ctx.strokeStyle = col;
        ctx.lineWidth = focused ? 2.4 : j === 1 ? 1.6 : 1.4;
        if (focused) {
          ctx.shadowColor = col;
          ctx.shadowBlur = 8;
        }
        ctx.setLineDash(j === 0 ? [] : j === 1 ? [6, 3] : [3, 3]);
        ctx.beginPath();
        drawSmoothCurve(ctx, pts);
        ctx.stroke();
        ctx.restore();

        // Milestone dots (quarter, half, three-quarter, end)
        if (!dimmed && pts.length > 1) {
          const milestones = new Set([
            Math.max(1, Math.floor((pts.length - 1) * 0.25)),
            Math.max(1, Math.floor((pts.length - 1) * 0.5)),
            Math.max(1, Math.floor((pts.length - 1) * 0.75)),
            pts.length - 1,
          ]);
          for (const mi of milestones) {
            const mp = pts[mi];
            if (!mp) continue;
            ctx.fillStyle = '#080d16';
            ctx.strokeStyle = col;
            ctx.lineWidth = 1.5;
            ctx.beginPath();
            ctx.arc(mp[0], mp[1], mi === pts.length - 1 ? 3.5 : 2.3, 0, Math.PI * 2);
            ctx.fill();
            ctx.stroke();
          }
        }

        if (lastVal !== null && pts.length > 1) {
          const endPt = pts[pts.length - 1];
          // Subtle horizontal guide line from terminal dot to right price axis
          if (!dimmed) {
            ctx.save();
            ctx.strokeStyle = `${col}55`;
            ctx.lineWidth = 1;
            ctx.setLineDash([2, 3]);
            ctx.beginPath();
            ctx.moveTo(endPt[0], endPt[1]);
            ctx.lineTo(right, endPt[1]);
            ctx.stroke();
            ctx.restore();
          }
          endTags.push({
            idx: j,
            col,
            endVal: lastVal,
            ptX: endPt[0],
            rawY: endPt[1],
            tagY: endPt[1],
            dimmed,
          });
        }
      }

      // Collision-avoided endpoint landing pills inside plot right edge
      endTags.sort((a, b) => a.rawY - b.rawY);
      const pillH = 17;
      for (let i = 1; i < endTags.length; i++) {
        if (endTags[i].tagY - endTags[i - 1].tagY < pillH + 2) {
          endTags[i].tagY = endTags[i - 1].tagY + pillH + 2;
        }
      }
      for (let i = endTags.length - 1; i >= 0; i--) {
        if (endTags[i].tagY > bottom - pillH / 2 - 2) endTags[i].tagY = bottom - pillH / 2 - 2;
        if (i > 0 && endTags[i].tagY - endTags[i - 1].tagY < pillH + 2) {
          endTags[i - 1].tagY = endTags[i].tagY - (pillH + 2);
        }
        if (endTags[i].tagY < top + pillH / 2 + 2) endTags[i].tagY = top + pillH / 2 + 2;
      }

      ctx.font = `700 ${wide ? 10 : 9.5}px ui-monospace, Menlo, monospace`;
      ctx.textAlign = 'left';
      for (const tg of endTags) {
        const letter = RANK_LETTERS[tg.idx] ?? String(tg.idx + 1);
        const delta = tg.endVal - frame.price;
        const txt = wide ? `${letter} ${tg.endVal.toFixed(1)} (${signedFmt(delta, 1)})` : `${letter} ${Math.round(tg.endVal)}`;
        const tw = Math.ceil(ctx.measureText(txt).width) + 10;
        const tx = Math.max(cutX + 4, right - tw - 4);
        ctx.save();
        ctx.globalAlpha = tg.dimmed ? 0.3 : 1;
        ctx.fillStyle = 'rgba(11, 20, 34, 0.94)';
        ctx.strokeStyle = tg.col;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.roundRect(tx, tg.tagY - pillH / 2, tw, pillH, 4);
        ctx.fill();
        ctx.stroke();
        ctx.fillStyle = '#f8fafc';
        ctx.fillText(txt, tx + 5, tg.tagY + 3.5);
        ctx.restore();
      }
    } else {
      ctx.fillStyle = '#fbbf24';
      ctx.font = '11.5px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText(`SKIPPED: ${frame.unavailable_reason ?? '数据不足'}`, (cutX + right) / 2, (top + bottom) / 2);
    }

    // Hover crosshair inside plot area
    if (hoverSlot !== null && hoverSlot >= 0 && hoverSlot < totalSlots) {
      const hx = slotX(hoverSlot);
      ctx.strokeStyle = 'rgba(203, 213, 225, 0.45)';
      ctx.lineWidth = 1;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(hx, top);
      ctx.lineTo(hx, bottom);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    ctx.restore();

    // Right-side 0DTE GEX bars (strictly clipped to strikes inside [minP, maxP])
    if (frameOk && frame.nodes?.length) {
      const gexLeft = right + axisW + 6;
      const gexMid = gexLeft + gexW / 2;
      const inRangeNodes = frame.nodes.filter(([strike]) => Number.isFinite(strike) && strike >= minP && strike <= maxP);
      const maxAbs = Math.max(...inRangeNodes.map((n) => Math.abs(n[1])), 1);

      ctx.strokeStyle = '#1e293b';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(gexMid, top);
      ctx.lineTo(gexMid, bottom);
      ctx.stroke();

      ctx.fillStyle = '#64748b';
      ctx.font = '600 9px ui-monospace, Menlo, monospace';
      ctx.textAlign = 'center';
      ctx.fillText('0DTE GEX', gexMid, 17);

      for (const [strike, gexVal] of inRangeNodes) {
        const gy = toY(strike);
        const len = Math.max(3, (Math.abs(gexVal) / maxAbs) * (gexW / 2 - 4));
        ctx.fillStyle = gexVal >= 0 ? 'rgba(16, 185, 129, 0.78)' : 'rgba(239, 68, 68, 0.78)';
        ctx.fillRect(gexVal >= 0 ? gexMid : gexMid - len, gy - 3, len, 6);
      }
    }

    // Causal cutoff divider & top blue anchor time pill
    ctx.strokeStyle = 'rgba(147, 197, 253, 0.75)';
    ctx.lineWidth = 1.4;
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(cutX, top);
    ctx.lineTo(cutX, bottom);
    ctx.stroke();
    ctx.setLineDash([]);

    if (frameOk) {
      const ay = Math.max(top + 8, Math.min(bottom - 8, toY(frame.price)));
      ctx.fillStyle = '#ffffff';
      ctx.strokeStyle = pathColor(frame.dominant_id ?? 'UP');
      ctx.lineWidth = 2.2;
      ctx.beginPath();
      ctx.arc(cutX, ay, 4, 0, Math.PI * 2);
      ctx.fill();
      ctx.stroke();

      // Right-axis anchor price badge
      ctx.fillStyle = '#183354';
      ctx.strokeStyle = '#60a5fa';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.roundRect(right + 2, ay - 8.5, axisW - 4, 17, 4);
      ctx.fill();
      ctx.stroke();
      ctx.fillStyle = '#f0f7ff';
      ctx.font = `700 ${wide ? 10 : 9.5}px ui-monospace, Menlo, monospace`;
      ctx.textAlign = 'left';
      ctx.fillText(frame.price.toFixed(1), right + 5, ay + 3.5);
    }

    // Top anchor time pill
    const aLbl = `${frame.anchor_hm} ET`;
    ctx.font = '700 9.5px ui-monospace, Menlo, monospace';
    const aw = Math.ceil(ctx.measureText(aLbl).width) + 10;
    const ax = Math.max(left, Math.min(right - aw, cutX - aw / 2));
    ctx.fillStyle = '#162d4a';
    ctx.strokeStyle = '#60a5fa';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.roundRect(ax, top + 3, aw, 16, 4);
    ctx.fill();
    ctx.stroke();
    ctx.fillStyle = '#dbeafe';
    ctx.textAlign = 'center';
    ctx.fillText(aLbl, ax + aw / 2, top + 14);
  }, [day, frame, frameOk, visibleBars, error, isGlobalReplay, canvasWidth, canvasHeight, timeline, focusIdx, showBand, showBox, hoverSlot]);

  const handlePointerMove = (e: ReactPointerEvent<HTMLCanvasElement>) => {
    if (!day || !frame || !timeline.slotLabels.length) {
      if (hoverSlot !== null) setHoverSlot(null);
      return;
    }
    const rect = e.currentTarget.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const { left, right, plotW } = getLayoutMetrics(canvasWidth, canvasHeight);
    if (x < left - 4 || x > right + 4) {
      if (hoverSlot !== null) setHoverSlot(null);
      return;
    }
    const ratio = Math.max(0, Math.min(1, (x - left) / plotW));
    const idx = Math.round(ratio * Math.max(1, timeline.slotLabels.length - 1));
    if (idx !== hoverSlot) setHoverSlot(idx);
  };

  // Build strictly causal hover tooltip content
  const tooltipData = useMemo(() => {
    if (hoverSlot === null || !day || !frame) return null;
    const { anchorIdx, horizonSteps, slotLabels } = timeline;
    const hm = slotLabels[hoverSlot] ?? '';
    const { left, plotW } = getLayoutMetrics(canvasWidth, canvasHeight);
    const hx = left + (hoverSlot / Math.max(1, slotLabels.length - 1)) * plotW;
    const placeRight = hx < left + plotW * 0.6;
    const style = placeRight ? { left: Math.round(hx + 10) } : { left: Math.max(6, Math.round(hx - 178)) };

    // Strictly causal: only inspect visibleBars when hoverSlot <= anchorIdx
    if (hoverSlot <= anchorIdx) {
      const bar = visibleBars[hoverSlot];
      if (!bar?.ohlc) return null;
      return { hm, kind: 'bar' as const, ohlc: bar.ohlc, style };
    }
    if (!frameOk) return null;
    const safeAnchor = Math.max(0, anchorIdx);
    const rows = (frame.paths ?? [])
      .map((p, idx) => {
        const val = interpolateSeriesAtSlot(safeAnchor, frame.price, horizonSteps, p.targets, hoverSlot);
        if (val === null) return null;
        return {
          letter: RANK_LETTERS[idx] ?? String(idx + 1),
          name: pathName(p.id),
          col: pathColor(p.id),
          val,
          delta: val - frame.price,
        };
      })
      .filter((r): r is NonNullable<typeof r> => r !== null);
    if (!rows.length) return null;
    const bandPathIdx = focusIdx !== null ? focusIdx : 0;
    const bp = frame.paths?.[bandPathIdx];
    const loB = bp?.band_low ? interpolateSeriesAtSlot(safeAnchor, frame.price, horizonSteps, bp.band_low, hoverSlot) : null;
    const hiB = bp?.band_high ? interpolateSeriesAtSlot(safeAnchor, frame.price, horizonSteps, bp.band_high, hoverSlot) : null;
    return { hm, kind: 'forecast' as const, rows, loB, hiB, style };
  }, [hoverSlot, day, frame, frameOk, timeline, visibleBars, canvasWidth, canvasHeight, focusIdx]);

  const checkpointIndices = useMemo(() => {
    if (!frame || !frameOk) return [] as number[];
    const maxLen = Math.max(0, ...(frame.paths ?? []).map((p) => p.targets?.length ?? 0));
    return pickCheckpointIndices(timeline.horizonSteps, maxLen);
  }, [frame, frameOk, timeline.horizonSteps]);

  const checkpointHm = (cpIdx: number): string => {
    if (cpIdx === (frame?.paths?.[0]?.targets?.length ?? 0) - 1) return timeline.horizonEndHm;
    const step = timeline.horizonSteps[cpIdx] ?? cpIdx + 1;
    const anchorMin = hmToMinutes(frame?.anchor_hm);
    if (anchorMin === null) return `+${step * 5}m`;
    return minutesToHm(anchorMin + step * 5);
  };

  return (
    <div
      className="pd-panel-body"
      data-testid="spx-forecast-panel"
      data-status={statusBadge}
      data-flip-count={String(causalFlipCount)}
    >
      <div className="fc-head">
        <div className="pd-group">
          <button type="button" className={`rail-btn${mode === 'forward' ? ' active' : ''}`} onClick={() => setMode('forward')}>
            前向
          </button>
          <button type="button" className={`rail-btn${mode === 'replay' ? ' active' : ''}`} onClick={() => setMode('replay')}>
            回放
          </button>
          {!isGlobalReplay && dates.length > 0 && (
            <select
              className="fo-sel"
              value={effectiveDate ?? dates[dates.length - 1]}
              onChange={(e) => setManualDate(e.target.value)}
            >
              {dates.map((d) => (
                <option key={d} value={d}>
                  {d}
                </option>
              ))}
            </select>
          )}
        </div>
        <div className="pd-group">
          <span
            className={`pd-pill ${statusBadge === 'OK' || statusBadge === 'CAUSAL' ? '' : 'err'}`}
            data-testid="forecast-status-badge"
          >
            {statusBadge}
          </span>
          <span className="pd-pill warn">TD-029 冻结</span>
        </div>
      </div>

      {error && (
        <div className="pd-error" data-testid="forecast-error">
          预测数据读取失败：{error}
        </div>
      )}

      <div ref={wrapRef} className="fc-wrap">
        <canvas
          ref={canvasRef}
          className="fc-canvas"
          data-testid="spx-forecast-canvas"
          onPointerMove={handlePointerMove}
          onPointerLeave={() => setHoverSlot(null)}
        />
        {tooltipData && (
          <div className="fc-tooltip" style={tooltipData.style}>
            <div className="fc-tooltip-hd">{tooltipData.hm} ET · {tooltipData.kind === 'bar' ? '实际 5m' : '推演点位'}</div>
            {tooltipData.kind === 'bar' ? (
              <>
                <div className="fc-tooltip-row">
                  <span>O / H</span>
                  <b>{tooltipData.ohlc[0].toFixed(2)} / {tooltipData.ohlc[1].toFixed(2)}</b>
                </div>
                <div className="fc-tooltip-row">
                  <span>L / C</span>
                  <b>{tooltipData.ohlc[2].toFixed(2)} / {tooltipData.ohlc[3].toFixed(2)}</b>
                </div>
              </>
            ) : (
              <>
                {tooltipData.rows.map((r) => (
                  <div key={r.letter} className="fc-tooltip-row">
                    <span style={{ color: r.col }}>{r.letter} {r.name}</span>
                    <b>{r.val.toFixed(1)} ({signedFmt(r.delta, 1)})</b>
                  </div>
                ))}
                {tooltipData.loB !== null && tooltipData.hiB !== null && (
                  <div className="fc-tooltip-row">
                    <span className="c-muted">置信带</span>
                    <b>{tooltipData.loB.toFixed(1)}–{tooltipData.hiB.toFixed(1)}</b>
                  </div>
                )}
              </>
            )}
          </div>
        )}
      </div>

      {(visibleFrames.length > 0 || frameOk) && (
        <div className="fc-transport">
          {visibleFrames.length > 1 && (
            <>
              <button
                type="button"
                className="rail-btn"
                disabled={clampedIdx <= 0}
                onClick={() => setFrameIdx(Math.max(0, clampedIdx - 1))}
                aria-label="上一预测帧"
              >
                ‹ 5m
              </button>
              <button
                type="button"
                className="rail-btn"
                disabled={clampedIdx >= visibleFrames.length - 1}
                onClick={() => setFrameIdx(Math.min(visibleFrames.length - 1, clampedIdx + 1))}
                aria-label="下一预测帧"
              >
                5m ›
              </button>
            </>
          )}
          {frame && <span className="fc-anchor-pill">{frame.anchor_hm} ET</span>}
          {visibleFrames.length > 1 && (
            <input
              type="range"
              className="fc-transport-slider"
              data-testid="forecast-frame-slider"
              min={0}
              max={visibleFrames.length - 1}
              value={clampedIdx}
              onChange={(e) => setFrameIdx(Number(e.target.value))}
            />
          )}
          <button
            type="button"
            className={`rail-btn${showBand ? ' active' : ''}`}
            onClick={() => setShowBand((v) => !v)}
          >
            置信带
          </button>
          <button
            type="button"
            className={`rail-btn${showBox ? ' active' : ''}`}
            onClick={() => setShowBox((v) => !v)}
          >
            参考框
          </button>
        </div>
      )}

      {frame && !frameOk && (
        <div className="dk-card" data-testid="forecast-skipped-card">
          <div className="dk-head">
            <span>锚点 {frame.anchor_hm} ET · SKIPPED</span>
            <span className="c-muted" data-testid="forecast-flip-count">
              翻转 {causalFlipCount}
            </span>
          </div>
          <div className="dk-note">{frame.unavailable_reason ?? '该时隙预测帧不可用（缺失 ≠ 0）'}</div>
        </div>
      )}

      {frame && frameOk && (
        <>
          <div className={`fc-kpi-grid${isWide ? ' is-wide' : ''}`}>
            <div className="fc-kpi">
              <small>均价基准</small>
              <b>{frame.intraday_mean.toFixed(1)}</b>
            </div>
            <div className="fc-kpi">
              <small>滚动振幅 U</small>
              <b>{frame.unit.toFixed(1)}</b>
            </div>
            <div className="fc-kpi">
              <small>GEX 倾向 D</small>
              <b className={frame.balance >= 0 ? 'c-bull' : 'c-bear'}>{(frame.balance * 100).toFixed(0)}%</b>
            </div>
            <div className="fc-kpi">
              <small>30m ΔD</small>
              <b>{frame.gex_30m_degraded ? '降级' : `${(frame.change * 100).toFixed(1)}pp`}</b>
            </div>
          </div>

          <div className="fc-meta-strip">
            <span>
              锚点 {frame.anchor_hm} ET ({frame.price.toFixed(2)}) · 推演至 {timeline.horizonEndHm} ET
            </span>
            <span>
              上/下强墙:{' '}
              {frame.wall_above ? `${frame.wall_above[0]} (${formatCompactUsd(frame.wall_above[1], false)})` : '--'} /{' '}
              {frame.wall_below ? `${frame.wall_below[0]} (${formatCompactUsd(frame.wall_below[1], false)})` : '--'}
            </span>
            <span data-testid="forecast-flip-count">翻转 {causalFlipCount}</span>
          </div>

          <div className={`fc-cards${isWide ? ' is-wide' : ''}`}>
            {(frame.paths ?? []).map((p, idx) => {
              const col = pathColor(p.id);
              const letter = RANK_LETTERS[idx] ?? String(idx + 1);
              const lastTgt = lastFiniteTarget(p);
              const delta = lastTgt !== null ? lastTgt - frame.price : null;
              const isFocused = focusIdx === idx;
              const isDim = focusIdx !== null && focusIdx !== idx;
              return (
                <button
                  key={p.id}
                  type="button"
                  className={`fc-card${isFocused ? ' active' : ''}${isDim ? ' dim' : ''}`}
                  style={{ '--fc-c': col } as Record<string, string>}
                  onClick={() => setFocusIdx((prev) => (prev === idx ? null : idx))}
                >
                  <div className="fc-card-head">
                    <span className="fc-card-title">
                      <span className="fc-rank">{letter}</span>
                      <span>{pathName(p.id)}</span>
                    </span>
                    <span className="fc-card-wt">{Math.round(p.weight * 100)}%</span>
                  </div>
                  <div className="fc-card-target">
                    <span>{timeline.horizonEndHm} 目标</span>
                    <b>
                      {lastTgt !== null ? lastTgt.toFixed(2) : '--'}
                      {delta !== null ? ` (${signedFmt(delta, 1)})` : ''}
                    </b>
                  </div>
                  {checkpointIndices.length > 0 && (
                    <div className="fc-cp-strip">
                      {checkpointIndices.map((ci) => {
                        const val = p.targets?.[ci];
                        return (
                          <div key={ci} className="fc-cp-cell">
                            <span>{checkpointHm(ci)}</span>
                            <b>{typeof val === 'number' && Number.isFinite(val) ? val.toFixed(1) : '--'}</b>
                          </div>
                        );
                      })}
                    </div>
                  )}
                </button>
              );
            })}
          </div>
        </>
      )}
    </div>
  );
}
