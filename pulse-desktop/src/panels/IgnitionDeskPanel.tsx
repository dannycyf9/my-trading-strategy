import { useState } from 'react';
import type { PulseViewResponse } from '../types/pulse';
import { formatCompactUsd } from '../utils/indicators';

export interface IgnitionDeskPanelProps {
  data: PulseViewResponse | null;
  onJumpToTime: (unixSec: number) => void;
}

export function IgnitionDeskPanel({ data, onJumpToTime }: IgnitionDeskPanelProps) {
  const [soundOn, setSoundOn] = useState(false);

  const ignitions = (data?.ignitions ?? []).slice().reverse();
  const pulse = (data?.pulse ?? {}) as {
    state?: string;
    direction?: string;
    lead_score?: number;
    lead_side?: string;
    margin?: number;
    fast_net_60s?: number | null;
    vol_accel?: number | null;
    reason_tag?: string;
    gates?: { lead?: { g1?: number | null; g2?: number | null; g3?: number | null; g4?: number | null } };
  };
  const lg = pulse.gates?.lead ?? {};
  const gex = data?.gex_live?.summary ?? {};
  const diag = data?.gex_diag ?? {};
  const ml = data?.micro?.latest ?? {};

  const gates: Array<[string, number | null, number]> = [
    ['G1 快流30s', typeof lg.g1 === 'number' && Number.isFinite(lg.g1) ? lg.g1 : null, 30],
    ['G2 拐点5m', typeof lg.g2 === 'number' && Number.isFinite(lg.g2) ? lg.g2 : null, 25],
    ['G3 宽带10m', typeof lg.g3 === 'number' && Number.isFinite(lg.g3) ? lg.g3 : null, 25],
    ['G4 结构/扫单', typeof lg.g4 === 'number' && Number.isFinite(lg.g4) ? lg.g4 : null, 20],
  ];

  const dirCls = pulse.direction === 'BULL' ? 'bull' : 'bear';
  const fastNetVal =
    typeof pulse.fast_net_60s === 'number' && Number.isFinite(pulse.fast_net_60s)
      ? pulse.fast_net_60s
      : null;
  const volAccelVal =
    typeof pulse.vol_accel === 'number' && Number.isFinite(pulse.vol_accel) ? pulse.vol_accel : null;

  return (
    <div className="pd-panel-body" data-testid="ignition-desk-panel">
      <div className="dk-card">
        <div className="dk-head">
          <span>三级点火观察（点击定位）</span>
          <button type="button" className={`rail-btn${soundOn ? ' active' : ''}`} onClick={() => setSoundOn((v) => !v)}>
            {soundOn ? '提示音开' : '静音'}
          </button>
        </div>
        <div className="dk-note">
          {pulse.reason_tag === 'overextended_call_chase_suppressed'
            ? '⚠ 涨幅过大，防追高'
            : pulse.reason_tag === 'positive_gamma_shallow_put_blocked'
              ? '⚠ 下跌破位不足'
              : '强势表示微结构同向，未验证胜率提升'}
        </div>
        <div className="dk-list" data-testid="ignition-list">
          {ignitions.length ? (
            ignitions.map((ev) => (
              <button
                key={ev.event_id}
                type="button"
                className={`dk-ev ${ev.direction === 'BULL' ? 'bull' : 'bear'}`}
                onClick={() => onJumpToTime(Math.floor(ev.ts_ms / 1000))}
              >
                <div>
                  <strong>
                    L{ev.level} {ev.label ?? '点火'} · {ev.direction === 'BULL' ? '多头' : ev.direction === 'BEAR' ? '空头' : '--'}
                  </strong>
                  <small>{ev.reason ?? ''}</small>
                </div>
                <div className="dk-ev-r">
                  <span>{ev.et_time ?? '--'}</span>
                  <span>{typeof ev.spot === 'number' && Number.isFinite(ev.spot) ? ev.spot.toFixed(2) : '--'}</span>
                </div>
              </button>
            ))
          ) : (
            <div className="gex-empty" data-testid="ignition-empty">
              {!data || data.ticker === 'SPX' ? '暂无已记录点火事件' : '仅 SPX 支持三级点火观察'}
            </div>
          )}
        </div>
      </div>

      <div className="dk-card">
        <div className="dk-head">
          <span>四门 100 分拆解</span>
          <span className="c-muted">
            {pulse.state ?? 'MISSING'} · 总{pulse.lead_score ?? '--'}
          </span>
        </div>
        {gates.map(([lbl, val, max]) => (
          <div key={lbl} className="dk-gate">
            <span>{lbl}</span>
            <div className="dk-bar-bg">
              {val !== null ? (
                <div className={`dk-bar-fill ${dirCls}`} style={{ width: `${Math.min(100, Math.max(0, Math.round((val / max) * 100)))}%` }} />
              ) : null}
            </div>
            <span>
              {val !== null ? val : '--'}/{max}
            </span>
          </div>
        ))}
        <div className="dk-kv">
          <span>60s 快流净额 / 加速</span>
          <span>
            {fastNetVal !== null ? formatCompactUsd(fastNetVal) : '--'} / {volAccelVal !== null ? `${volAccelVal.toFixed(2)}x` : '--'}
          </span>
        </div>
      </div>

      <div className="dk-card">
        <div className="dk-head">
          <span>GEX 磁吸结构与墙体</span>
          <span className="c-muted">{diag.regime ?? data?.gex_live?.state ?? '--'}</span>
        </div>
        <div className="dk-kv">
          <span>King 主磁吸</span>
          <span>{gex.king_strike_usd ?? '--'}</span>
        </div>
        <div className="dk-kv">
          <span>0-Gamma Flip</span>
          <span>{gex.gamma_flip_usd ?? '--'}</span>
        </div>
        <div className="dk-kv">
          <span>Call / Put Wall</span>
          <span>
            {gex.call_wall_strike_usd ?? '--'} / {gex.put_wall_strike_usd ?? '--'}
          </span>
        </div>
        <div className="dk-kv">
          <span>总净 GEX</span>
          <span>{formatCompactUsd(gex.total_gex_usd)}</span>
        </div>
        {diag.summary_cn && <div className="dk-note">{diag.summary_cn}</div>}
      </div>

      <div className="dk-card">
        <div className="dk-head">
          <span>盘口微结构状态</span>
          <span className="c-muted">{ml.status ?? '--'}</span>
        </div>
        <div className="dk-kv">
          <span>L1 深度</span>
          <span>{ml.available ? (ml.size_backed ? '有深度' : '无深度') : '--'}</span>
        </div>
        <div className="dk-kv">
          <span>bs_cp_z60</span>
          <span>{ml.bs_cp_z60 != null ? ml.bs_cp_z60.toFixed(2) : 'MISSING'}</span>
        </div>
        <div className="dk-kv">
          <span>Call / Put Flex</span>
          <span>
            {ml.call_flex_15d != null ? ml.call_flex_15d.toFixed(2) : '--'} / {ml.put_flex_15d != null ? ml.put_flex_15d.toFixed(2) : '--'}
          </span>
        </div>
      </div>
    </div>
  );
}
