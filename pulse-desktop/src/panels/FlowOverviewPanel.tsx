import { useEffect, useRef, useState } from 'react';
import { getFlowOverview, normalizeAsOf } from '../api/client';
import type { FlowOverviewResponse } from '../types/pulse';
import { formatCompactUsd } from '../utils/indicators';

export interface FlowOverviewPanelProps {
  ticker: string;
  date: string;
  asOf?: string | null;
  refreshToken?: number;
}

const COV_MAP: Record<string, [string, string]> = {
  TWO_SIDED: ['双边 WS', 'ok'],
  ASK_ONLY: ['仅 Ask 侧', 'warn'],
  PARTIAL: ['部分方向', 'warn'],
  EMPTY: ['无样本', ''],
};

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

export function FlowOverviewPanel({ ticker, date, asOf, refreshToken = 0 }: FlowOverviewPanelProps) {
  const [win, setWin] = useState('5m');
  const [minPrem, setMinPrem] = useState(10000);
  const [right, setRight] = useState('ALL');
  const [direction, setDirection] = useState('ALL');
  const [only0dte, setOnly0dte] = useState(false);
  const [onlySweep, setOnlySweep] = useState(false);

  const normAsOf = normalizeAsOf(asOf);
  const sessionKey = `${ticker}|${date}`;
  const contextKey = `${sessionKey}|${win}|${minPrem}|${right}|${direction}|${only0dte ? 1 : 0}|${onlySweep ? 1 : 0}|${normAsOf ?? 'LIVE'}`;
  const [state, setState] = useState<{
    sessionKey: string;
    key: string;
    data: FlowOverviewResponse | null;
    error: string | null;
    loading: boolean;
  }>({ sessionKey, key: contextKey, data: null, error: null, loading: false });

  const reqSeqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    const seq = ++reqSeqRef.current;

    if (!date) {
      setState({ sessionKey, key: contextKey, data: null, error: null, loading: false });
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;

    // Keep previous same-session snapshot while fetching new asOf/filter (no blank flash); drop on ticker/date switch or error.
    setState((prev) => ({
      sessionKey,
      key: contextKey,
      data: prev.sessionKey === sessionKey && !prev.error ? prev.data : null,
      error: null,
      loading: true,
    }));

    getFlowOverview({
      ticker,
      date,
      window: win,
      minPrem,
      right,
      direction,
      only0dte,
      onlySweep,
      asOf: normAsOf,
      signal: controller.signal,
    })
      .then((res) => {
        if (reqSeqRef.current !== seq) return;
        if (res.ticker !== ticker) {
          throw new Error(`大单标的不匹配: expected ${ticker}, got ${res.ticker}`);
        }
        if (normAsOf && normalizeAsOf(res.causal_cutoff_iso) !== normAsOf) {
          throw new Error(`大单截止不匹配: expected ${normAsOf}, got ${res.causal_cutoff_iso ?? 'missing'}`);
        }
        setState({ sessionKey, key: contextKey, data: res, error: null, loading: false });
      })
      .catch((err) => {
        if (isAbortError(err) || reqSeqRef.current !== seq) return;
        const msg = err instanceof Error ? err.message : String(err);
        // Never retain stale data on error.
        setState({ sessionKey, key: contextKey, data: null, error: msg, loading: false });
      });

    return () => {
      controller.abort();
    };
  }, [sessionKey, contextKey, ticker, date, win, minPrem, right, direction, only0dte, onlySweep, normAsOf, refreshToken]);

  const data = state.sessionKey === sessionKey && !state.error ? state.data : null;
  const error = state.sessionKey === sessionKey ? state.error : null;
  const loading = state.sessionKey === sessionKey ? state.loading : Boolean(date);

  const cov = data?.side_coverage ?? 'EMPTY';
  const [covText, covCls] = data ? (COV_MAP[cov] ?? [cov, '']) : [loading ? '加载中' : 'MISSING', ''];
  const sm = data?.summary ?? {};
  const callPct = typeof sm.call_pct === 'number' && Number.isFinite(sm.call_pct) ? sm.call_pct : null;
  const putPct = typeof sm.put_pct === 'number' && Number.isFinite(sm.put_pct) ? sm.put_pct : null;
  const hasCallUsd = typeof sm.call_usd === 'number' && Number.isFinite(sm.call_usd);
  const hasPutUsd = typeof sm.put_usd === 'number' && Number.isFinite(sm.put_usd);
  const maxCall = Math.max(data?.max_call_usd ?? 0, 1);
  const maxPut = Math.max(data?.max_put_usd ?? 0, 1);
  const hasRatio = Boolean(data && callPct !== null && putPct !== null);

  return (
    <div
      className="pd-panel-body"
      data-testid="flow-overview-panel"
      data-cutoff={data?.causal_cutoff_iso ?? ''}
      data-status={error ? 'ERROR' : !data ? (loading ? 'LOADING' : 'MISSING') : 'OK'}
    >
      <div className="fo-filters">
        <div className="fo-row-ctrl">
          <select className="fo-sel" value={win} onChange={(e) => setWin(e.target.value)}>
            <option value="5m">5 分钟</option>
            <option value="15m">15 分钟</option>
            <option value="30m">30 分钟</option>
            <option value="all">全日</option>
          </select>
          <select className="fo-sel" value={minPrem} onChange={(e) => setMinPrem(Number(e.target.value))}>
            <option value={0}>全部</option>
            <option value={10000}>≥ $10K</option>
            <option value={25000}>≥ $25K</option>
            <option value={50000}>≥ $50K</option>
            <option value={100000}>≥ $100K</option>
          </select>
          <label className="fo-chk">
            <input type="checkbox" checked={only0dte} onChange={(e) => setOnly0dte(e.target.checked)} />
            0DTE
          </label>
        </div>
        <div className="fo-row-ctrl">
          <select className="fo-sel" value={right} onChange={(e) => setRight(e.target.value)}>
            <option value="ALL">C + P</option>
            <option value="C">仅 Call</option>
            <option value="P">仅 Put</option>
          </select>
          <select className="fo-sel" value={direction} onChange={(e) => setDirection(e.target.value)}>
            <option value="ALL">全部方向</option>
            <option value="BUY">主动买</option>
            <option value="SELL">主动卖</option>
          </select>
          <label className="fo-chk">
            <input type="checkbox" checked={onlySweep} onChange={(e) => setOnlySweep(e.target.checked)} />
            Sweep
          </label>
        </div>
      </div>

      <div className="fo-status">
        <span data-testid="flow-cutoff-label">
          {ticker} · {data ? `${data.filtered_count ?? '--'} 笔` : '-- 笔'} ·{' '}
          {normAsOf ? `回放截止 ${data?.window_anchor_et ?? normAsOf}` : `窗口至 ${data?.window_anchor_et ?? '--'}`}
        </span>
        <span className={`pd-pill ${covCls}`}>{covText}</span>
      </div>

      {error && (
        <div className="pd-error" data-testid="flow-error">
          大单拉取失败：{error}
        </div>
      )}

      <div className="fo-ratio-box" data-testid="flow-ratio-box">
        <div className="fo-ratio-bar">
          {hasRatio ? (
            <>
              <div className="fo-ratio-call" style={{ width: `${callPct}%` }} />
              <div className="fo-ratio-put" style={{ width: `${putPct}%` }} />
            </>
          ) : null}
        </div>
        <div className="fo-ratio-txt">
          <span className="c-bull">
            {hasRatio && hasCallUsd
              ? `CALL ${formatCompactUsd(sm.call_usd, false)} · ${sm.call_count ?? '--'}笔 (${callPct!.toFixed(0)}%)`
              : 'CALL --'}
          </span>
          <span className="c-bear">
            {hasRatio && hasPutUsd
              ? `(${putPct!.toFixed(0)}%) PUT ${formatCompactUsd(sm.put_usd, false)}`
              : 'PUT --'}
          </span>
        </div>
      </div>

      {data?.streak?.active && (
        <div className={`fo-streak ${data.streak.right === 'C' ? 'call' : 'put'}`}>
          连续 {data.streak.count} 笔买入 {data.streak.right === 'C' ? 'Call ▲' : 'Put ▼'} ·{' '}
          {(data.streak.strikes ?? []).slice(0, 4).join(' ')} · {formatCompactUsd(data.streak.total_usd, false)}
        </div>
      )}

      <div className="fo-atm">
        <div className="fo-sub">平值附近成交方向 (最新在左，实心=主动买)</div>
        <div className="fo-chip-row">
          {(data?.atm_tape ?? []).length ? (
            data!.atm_tape!.map((ch, i) => {
              const cls =
                ch.side_cls === 'BUY'
                  ? ch.right === 'C'
                    ? 'buy-c'
                    : 'buy-p'
                  : ch.right === 'C'
                    ? 'other-c'
                    : 'other-p';
              return (
                <span
                  key={i}
                  className={`fo-chip ${cls}`}
                  title={`${ch.et_time ?? ''} ${ch.strike}${ch.right} ${ch.side ?? ''} ${formatCompactUsd(ch.premium_usd, false)}`}
                >
                  {ch.right}
                </span>
              );
            })
          ) : (
            <span className="c-muted">无样本</span>
          )}
        </div>
      </div>

      <div className="fo-ladder">
        {(data?.strikes ?? []).length ? (
          data!.strikes!.map((r) => {
            const cPct = r.call_usd > 0 ? Math.max(4, Math.round((r.call_usd / maxCall) * 100)) : 0;
            const pPct = r.put_usd > 0 ? Math.max(4, Math.round((r.put_usd / maxPut) * 100)) : 0;
            return (
              <div key={r.strike} className="fo-lad-row">
                <div className="fo-lad-call">
                  {r.call_usd > 0 && (
                    <>
                      <div className={`fo-bar-c${r.is_max_call ? ' max' : ''}`} style={{ width: `${cPct}%` }} />
                      <span className="fo-bar-txt">
                        {formatCompactUsd(r.call_usd, false)} · {r.call_contracts}
                      </span>
                    </>
                  )}
                </div>
                <div className="fo-lad-k">
                  {r.strike}
                  {(r.gex_tags ?? []).includes('KING') && ' 👑'}
                  {(r.gex_tags ?? []).includes('CW') && <em className="tag-cw">CW</em>}
                  {(r.gex_tags ?? []).includes('PW') && <em className="tag-pw">PW</em>}
                </div>
                <div className="fo-lad-put">
                  {r.put_usd > 0 && (
                    <>
                      <div className={`fo-bar-p${r.is_max_put ? ' max' : ''}`} style={{ width: `${pPct}%` }} />
                      <span className="fo-bar-txt">
                        {formatCompactUsd(r.put_usd, false)} · {r.put_contracts}
                      </span>
                    </>
                  )}
                </div>
              </div>
            );
          })
        ) : (
          <div className="gex-empty" data-testid="flow-empty">
            {error ? '加载失败，已清空旧大单数据' : '当前筛选条件下暂无大单分布（不将缺失视为 0）'}
          </div>
        )}
      </div>
    </div>
  );
}
