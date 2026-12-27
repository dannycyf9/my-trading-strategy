import { useEffect, useMemo, useRef, useState } from 'react';
import { getForecastV2, normalizeAsOf } from '../api/client';
import type { ForecastV2Bar, ForecastV2Frame, ForecastV2Response } from '../types/pulse';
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

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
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

export function SpxForecastPanel({ activeDate = '', asOf = null }: SpxForecastPanelProps) {
  const [mode, setMode] = useState<'forward' | 'replay'>('forward');
  const [manualDate, setManualDate] = useState<string | null>(null);
  const [frameIdx, setFrameIdx] = useState(0);

  const normAsOf = normalizeAsOf(asOf);
  const isGlobalReplay = normAsOf !== null;
  const effectiveDate = isGlobalReplay ? activeDate : (manualDate ?? (activeDate || null));
  const reqKey = `${mode}|${effectiveDate ?? ''}|${normAsOf ?? 'LIVE'}`;

  const [state, setState] = useState<{
    key: string;
    resp: ForecastV2Response | null;
    error: string | null;
    loading: boolean;
  }>({ key: reqKey, resp: null, error: null, loading: false });

  const reqSeqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    const seq = ++reqSeqRef.current;

    if (isGlobalReplay && !effectiveDate) {
      setState({ key: reqKey, resp: null, error: null, loading: false });
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;
    setState({ key: reqKey, resp: null, error: null, loading: true });

    getForecastV2({ mode, date: effectiveDate, signal: controller.signal })
      .then((r) => {
        if (reqSeqRef.current !== seq) return;
        setState({ key: reqKey, resp: r, error: null, loading: false });
        const frames = (r.day?.frames ?? []).filter((f): f is ForecastV2Frame => f !== null);
        setFrameIdx(Math.max(0, frames.length - 1));
      })
      .catch((err) => {
        if (isAbortError(err) || reqSeqRef.current !== seq) return;
        setState({
          key: reqKey,
          resp: null,
          error: err instanceof Error ? err.message : String(err),
          loading: false,
        });
      });

    return () => {
      controller.abort();
    };
  }, [reqKey, mode, effectiveDate, isGlobalReplay]);

  const resp = state.key === reqKey ? state.resp : null;
  const error = state.key === reqKey ? state.error : null;
  const loading = state.key === reqKey ? state.loading : false;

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

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth || 336;
    const h = 230;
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
      ctx.font = '11px -apple-system, sans-serif';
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

    const gexW = 68;
    const axisW = 46;
    const left = 8;
    const right = w - axisW - gexW - 8;
    const top = 26;
    const bottom = h - 22;
    const plotW = Math.max(60, right - left);
    const plotH = Math.max(60, bottom - top);

    const totalSlots = Math.max(day.bars?.length ?? 0, visibleBars.length, 24);
    // Exact anchor lookup within visibleBars; fallback to last bar <= anchor_hm; NEVER force index 1!
    let anchorIdx = visibleBars.findIndex((b) => b.end_hm === frame.anchor_hm);
    if (anchorIdx === -1) {
      for (let i = visibleBars.length - 1; i >= 0; i--) {
        if (visibleBars[i].end_hm <= frame.anchor_hm) {
          anchorIdx = i;
          break;
        }
      }
    }
    const slotX = (i: number) => left + (Math.max(0, i) / Math.max(1, totalSlots - 1)) * plotW;

    // Collect Y-axis bounds STRICTLY from causally visible bars and active OK frame
    const allPrices: number[] = [];
    for (let i = 0; i <= Math.min(anchorIdx, visibleBars.length - 1); i++) {
      const ohlc = visibleBars[i]?.ohlc;
      if (ohlc) allPrices.push(ohlc[1], ohlc[2]);
    }
    if (frameOk) {
      allPrices.push(frame.reference_box.lower, frame.reference_box.upper, frame.price);
      for (const p of frame.paths ?? []) {
        for (const t of p.targets ?? []) if (typeof t === 'number' && Number.isFinite(t)) allPrices.push(t);
      }
      for (const [k] of frame.nodes ?? []) if (Number.isFinite(k)) allPrices.push(k);
    }

    if (!allPrices.length) {
      ctx.fillStyle = '#fbbf24';
      ctx.font = '11px -apple-system, sans-serif';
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

    const minP = Math.min(...allPrices) - 2;
    const maxP = Math.max(...allPrices) + 2;
    const span = Math.max(1, maxP - minP);
    const toY = (p: number) => bottom - ((p - minP) / span) * plotH;

    // Causal cutoff divider
    const cutX = anchorIdx >= 0 ? slotX(Math.min(anchorIdx, totalSlots - 1)) : left;
    ctx.fillStyle = 'rgba(59, 130, 246, 0.06)';
    ctx.fillRect(cutX, top, right - cutX, plotH);
    ctx.strokeStyle = 'rgba(148, 163, 184, 0.55)';
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(cutX, top);
    ctx.lineTo(cutX, bottom);
    ctx.stroke();
    ctx.setLineDash([]);

    ctx.font = '10px ui-monospace, Menlo, monospace';
    ctx.fillStyle = '#94a3b8';
    ctx.fillText('已发生 5m (因果已知)', left + 2, 16);
    ctx.fillStyle = '#93c5fd';
    ctx.fillText(`推演 → ${frame.horizon_end_hm ?? '16:00'}`, Math.min(right - 74, cutX + 4), 16);

    // Causal 5m candlesticks (strictly up to anchorIdx)
    for (let i = 0; i <= Math.min(anchorIdx, visibleBars.length - 1); i++) {
      const ohlc = visibleBars[i]?.ohlc;
      if (!ohlc) continue;
      const [o, hi, lo, c] = ohlc;
      const cx = slotX(i);
      const col = c >= o ? '#10b981' : '#ef4444';
      ctx.strokeStyle = col;
      ctx.fillStyle = col;
      ctx.beginPath();
      ctx.moveTo(cx, toY(hi));
      ctx.lineTo(cx, toY(lo));
      ctx.stroke();
      const yO = toY(o);
      const yC = toY(c);
      ctx.fillRect(cx - 2, Math.min(yO, yC), 4, Math.max(1.5, Math.abs(yC - yO)));
    }

    if (frameOk) {
      // Reference box
      const boxTop = toY(frame.reference_box.upper);
      const boxBot = toY(frame.reference_box.lower);
      ctx.fillStyle = 'rgba(245, 158, 11, 0.08)';
      ctx.strokeStyle = 'rgba(245, 158, 11, 0.45)';
      ctx.fillRect(cutX, boxTop, right - cutX, Math.max(2, boxBot - boxTop));
      ctx.strokeRect(cutX, boxTop, right - cutX, Math.max(2, boxBot - boxTop));

      // 3 Forecast paths (A / B / C)
      (frame.paths ?? []).forEach((path, j) => {
        const col = PATH_COLOR[path.id] ?? '#60a5fa';
        ctx.save();
        ctx.strokeStyle = col;
        ctx.lineWidth = j === 0 ? 2 : 1.4;
        ctx.setLineDash(j === 0 ? [] : j === 1 ? [5, 3] : [2, 3]);
        ctx.beginPath();
        ctx.moveTo(cutX, toY(frame.price));
        (path.targets ?? []).forEach((tgt, idx) => {
          if (typeof tgt !== 'number' || !Number.isFinite(tgt)) return;
          const slot = Math.min(totalSlots - 1, Math.max(0, anchorIdx) + idx + 1);
          ctx.lineTo(slotX(slot), toY(tgt));
        });
        ctx.stroke();
        ctx.restore();
      });

      // Right-side 0DTE GEX strike bars
      const gexLeft = right + axisW + 4;
      const gexMid = gexLeft + gexW / 2;
      const maxAbs = Math.max(...(frame.nodes ?? []).map((n) => Math.abs(n[1])), 1);
      ctx.strokeStyle = '#1e293b';
      ctx.beginPath();
      ctx.moveTo(gexMid, top);
      ctx.lineTo(gexMid, bottom);
      ctx.stroke();
      for (const [strike, gexVal] of frame.nodes ?? []) {
        const gy = toY(strike);
        const len = Math.max(3, (Math.abs(gexVal) / maxAbs) * (gexW / 2 - 4));
        ctx.fillStyle = gexVal >= 0 ? 'rgba(16,185,129,0.78)' : 'rgba(239,68,68,0.78)';
        ctx.fillRect(gexVal >= 0 ? gexMid : gexMid - len, gy - 3, len, 6);
      }
    } else {
      ctx.fillStyle = '#fbbf24';
      ctx.font = '11px -apple-system, sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText(`SKIPPED: ${frame.unavailable_reason ?? '数据不足'}`, (cutX + right) / 2, (top + bottom) / 2);
    }

    // Right price ticks
    ctx.fillStyle = '#94a3b8';
    ctx.textAlign = 'left';
    for (let s = 0; s <= 4; s++) {
      const p = minP + (span * s) / 4;
      ctx.fillText(p.toFixed(0), right + 4, toY(p) + 3);
    }

    ctx.fillStyle = '#64748b';
    ctx.textAlign = 'center';
    ctx.fillText(day.date, w / 2, h - 6);
  }, [day, frame, frameOk, visibleBars, error, isGlobalReplay]);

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

      <canvas ref={canvasRef} className="fc-canvas" data-testid="spx-forecast-canvas" />

      {visibleFrames.length > 1 && (
        <input
          type="range"
          data-testid="forecast-frame-slider"
          min={0}
          max={visibleFrames.length - 1}
          value={clampedIdx}
          onChange={(e) => setFrameIdx(Number(e.target.value))}
          style={{ width: '100%' }}
        />
      )}

      {frame && !frameOk && (
        <div className="dk-card" data-testid="forecast-skipped-card">
          <div className="dk-head">
            <span>锚点 {frame.anchor_hm} ET · SKIPPED</span>
            <span className="c-muted">翻转 {causalFlipCount}</span>
          </div>
          <div className="dk-note">{frame.unavailable_reason ?? '该时隙预测帧不可用（缺失 ≠ 0）'}</div>
        </div>
      )}

      {frame && frameOk && (
        <>
          <div className="fc-kpi-grid">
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

          <div className="dk-card">
            <div className="dk-head">
              <span>路径推演（锚点 {frame.anchor_hm} ET）</span>
              <span className="c-muted" data-testid="forecast-flip-count">
                翻转 {causalFlipCount}
              </span>
            </div>
            {(frame.paths ?? []).map((p, idx) => {
              const lastTgt = p.targets?.length ? p.targets[p.targets.length - 1] : null;
              return (
                <div key={p.id} className="dk-kv">
                  <span style={{ color: PATH_COLOR[p.id] ?? '#93c5fd' }}>
                    {['A', 'B', 'C'][idx] ?? idx + 1} · {PATH_NAME[p.id] ?? p.id} ({Math.round(p.weight * 100)}%)
                  </span>
                  <span>目标 {typeof lastTgt === 'number' && Number.isFinite(lastTgt) ? lastTgt.toFixed(2) : '--'}</span>
                </div>
              );
            })}
            <div className="dk-kv">
              <span>上 / 下强墙</span>
              <span>
                {frame.wall_above ? `${frame.wall_above[0]} (${formatCompactUsd(frame.wall_above[1], false)})` : '--'} /{' '}
                {frame.wall_below ? `${frame.wall_below[0]} (${formatCompactUsd(frame.wall_below[1], false)})` : '--'}
              </span>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
