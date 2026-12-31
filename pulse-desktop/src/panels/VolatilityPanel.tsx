import { useEffect, useRef, useState } from 'react';
import { getVolatility, normalizeAsOf } from '../api/client';
import type { VolatilityResponse } from '../types/pulse';

export interface VolatilityPanelProps {
  ticker: string;
  date: string;
  asOf?: string | null;
  refreshToken?: number;
}

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

function normalizeVolPct(raw: unknown): number | null {
  if (raw === null || raw === undefined || typeof raw === 'boolean') return null;
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) return null;
  return n <= 3 ? n * 100 : n;
}

export function VolatilityPanel({ ticker, date, asOf, refreshToken = 0 }: VolatilityPanelProps) {
  const normAsOf = normalizeAsOf(asOf);
  const [manualRev, setManualRev] = useState(0);
  const sessionKey = `${ticker}|${date}`;
  const key = `${sessionKey}|${normAsOf ?? 'LIVE'}`;
  const [state, setState] = useState<{
    sessionKey: string;
    key: string;
    data: VolatilityResponse | null;
    error: string | null;
    loading: boolean;
  }>({ sessionKey, key, data: null, error: null, loading: false });
  const reqSeqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    const seq = ++reqSeqRef.current;

    if (!date) {
      setState({ sessionKey, key, data: null, error: null, loading: false });
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;
    setState((prev) => ({
      sessionKey,
      key,
      data: prev.sessionKey === sessionKey && !prev.error ? prev.data : null,
      error: null,
      loading: true,
    }));

    getVolatility({ ticker, date, asOf: normAsOf, signal: controller.signal })
      .then((res) => {
        if (reqSeqRef.current !== seq) return;
        if (normAsOf && normalizeAsOf(res.causal_cutoff_iso) !== normAsOf) {
          throw new Error(`波动率截止不匹配: expected ${normAsOf}, got ${res.causal_cutoff_iso ?? 'missing'}`);
        }
        setState({ sessionKey, key, data: res, error: null, loading: false });
      })
      .catch((err) => {
        if (isAbortError(err) || reqSeqRef.current !== seq) return;
        setState({
          sessionKey,
          key,
          data: null,
          error: err instanceof Error ? err.message : String(err),
          loading: false,
        });
      });

    return () => {
      controller.abort();
    };
  }, [sessionKey, key, ticker, date, normAsOf, refreshToken, manualRev]);

  const data = state.sessionKey === sessionKey && !state.error ? state.data : null;
  const error = state.sessionKey === sessionKey ? state.error : null;
  const loading = state.sessionKey === sessionKey ? state.loading : Boolean(date);
  const available = Boolean(data && data.available !== false && data.status !== 'MISSING' && !error);
  const statusLabel = error
    ? 'ERROR'
    : loading
      ? 'LOADING'
      : available
        ? (data?.status ?? 'HISTORICAL')
        : 'MISSING';
  const statusCls = statusLabel === 'LIVE' ? 'ok' : statusLabel === 'HISTORICAL' ? '' : 'err';

  // In LIVE mode only, auto-retry read-only /api/v2/volatility when local cache is still warming up.
  useEffect(() => {
    if (normAsOf || loading || error || !data || available || data.status !== 'MISSING') return;
    const timer = window.setTimeout(() => {
      setManualRev((v) => v + 1);
    }, 15_000);
    return () => window.clearTimeout(timer);
  }, [normAsOf, loading, error, data, available]);

  const rawIr = available && data?.iv_rank?.iv_rank != null ? Number(data.iv_rank.iv_rank) : null;
  const ir = rawIr !== null && Number.isFinite(rawIr) ? rawIr : null;
  const irPct = ir !== null ? Math.max(0, Math.min(100, ir)) : 0;

  const pts = available
    ? (data?.term_structure ?? [])
        .map((n, i) => {
          const val = normalizeVolPct(n.iv_pct ?? n.atm_iv_pct ?? n.iv ?? n.implied_vol_pct);
          return {
            lbl: String(n.expiry ?? n.expiration ?? n.tenor ?? (n.dte != null ? `${n.dte}D` : i)).slice(0, 10),
            val: val ?? NaN,
          };
        })
        .filter((p) => Number.isFinite(p.val) && p.val > 0)
    : [];

  const W = 320;
  const H = 120;
  const minV = pts.length ? Math.min(...pts.map((p) => p.val)) : 0;
  const maxV = pts.length ? Math.max(...pts.map((p) => p.val)) : 1;
  const span = Math.max(0.5, maxV - minV);
  const labelStride = coordsStride(pts.length);
  const coords = pts.map((p, idx) => ({
    ...p,
    x: 20 + (pts.length > 1 ? (idx / (pts.length - 1)) * (W - 40) : (W - 40) / 2),
    y: H - 24 - ((p.val - minV) / span) * (H - 40),
  }));

  const iv30 = available ? normalizeVolPct(data?.stats?.iv30_pct ?? data?.stats?.iv30 ?? data?.stats?.iv_pct) : null;
  const rv = available ? normalizeVolPct(data?.stats?.rv_pct ?? data?.stats?.rv20) : null;

  return (
    <div
      className="pd-panel-body"
      data-testid="volatility-panel"
      data-status={statusLabel}
      data-cutoff={data?.causal_cutoff_iso ?? ''}
      data-asof={data?.as_of ?? ''}
    >
      {error && (
        <div className="pd-error" data-testid="vol-error">
          波动率加载失败：{error}
        </div>
      )}
      <div className="dk-card">
        <div className="dk-head">
          <span>{ticker} IV Rank</span>
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
            <button
              type="button"
              className="pd-btn"
              style={{ padding: '1px 6px', fontSize: 10 }}
              disabled={loading || !date}
              onClick={() => setManualRev((v) => v + 1)}
              title="重新读取本地只读缓存（/api/v2/volatility）"
            >
              刷新
            </button>
            <span className={`pd-pill ${statusCls}`} data-testid="vol-status-badge">
              {statusLabel}
            </span>
          </span>
        </div>
        <div
          data-testid="vol-iv-rank"
          style={{
            fontSize: 24,
            fontWeight: 700,
            color: ir === null ? '#64748b' : ir >= 50 ? '#f59e0b' : '#34d399',
          }}
        >
          {ir !== null ? ir.toFixed(1) : '--'} <span className="c-muted" style={{ fontSize: 11 }}>/ 100</span>
        </div>
        <div className="dk-bar-bg" style={{ margin: '6px 0' }}>
          {ir !== null ? <div className="dk-bar-fill warn" style={{ width: `${irPct}%` }} /> : null}
        </div>
        <div className="dk-kv">
          <span>IV30 / RV</span>
          <span>
            {iv30 !== null ? `${iv30.toFixed(1)}%` : '--'} / {rv !== null ? `${rv.toFixed(1)}%` : '--'}
          </span>
        </div>
        <div className="dk-kv">
          <span>缓存时间</span>
          <span>{data?.as_of ?? '--'}</span>
        </div>
        {data?.notices?.length ? <div className="dk-note">{data.notices.join('；')}</div> : null}
      </div>

      <div className="dk-card">
        <div className="dk-head">
          <span>波动率期限结构（只读 v2）</span>
          <span className="c-muted">{pts.length} 点</span>
        </div>
        {coords.length >= 2 ? (
          <svg viewBox={`0 0 ${W} ${H}`} style={{ width: '100%', height: 130, display: 'block' }}>
            <polyline fill="none" stroke="#22d3ee" strokeWidth={2} points={coords.map((c) => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ')} />
            {coords.map((c, i) => (
              <g key={i}>
                <circle cx={c.x} cy={c.y} r={3} fill="#3b82f6">
                  <title>{`${c.lbl}: ${c.val.toFixed(1)}%`}</title>
                </circle>
                {(i % labelStride === 0 || i === coords.length - 1) && (
                  <text x={c.x} y={H - 6} fill="#8b9bb4" fontSize={9} textAnchor="middle">
                    {c.lbl}
                  </text>
                )}
              </g>
            ))}
          </svg>
        ) : (
          <div className="gex-empty" data-testid="vol-term-empty">
            {available ? '暂无期限结构曲线' : '当前截止时刻无因果可见的波动率数据（MISSING）'}
          </div>
        )}
      </div>
    </div>
  );
}

function coordsStride(len: number): number {
  return len > 6 ? Math.ceil(len / 5) : 1;
}
