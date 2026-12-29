import { useEffect, useState } from 'react';
import type { PulseViewResponse } from '../types/pulse';

export interface TacticalHudOverlayProps {
  data: PulseViewResponse | null;
  visible: boolean;
  defaultCollapsed?: boolean;
}

function cliffColorClass(zone: string | undefined): string {
  if (zone === 'BLOCK') return 'pd-hud-val-bad';
  if (zone === 'SCALP_15M') return 'pd-hud-val-warn';
  if (zone === 'SWING_60M') return 'pd-hud-val-good';
  return 'pd-hud-val-muted';
}

function formatWall(
  name: string | null | undefined,
  dist: number | null | undefined,
  ratio: number | null | undefined,
  arrow: string
): string {
  if (!name || dist == null || !Number.isFinite(dist)) return `${arrow}--`;
  const pct = ratio != null && Number.isFinite(ratio) ? ` (${Math.round(ratio * 100)}%)` : '';
  return `${arrow}${name} ${dist.toFixed(1)}${pct}`;
}

export function TacticalHudOverlay({
  data,
  visible,
  defaultCollapsed = false,
}: TacticalHudOverlayProps) {
  const [collapsed, setCollapsed] = useState(defaultCollapsed);

  useEffect(() => {
    setCollapsed(defaultCollapsed);
  }, [defaultCollapsed]);

  if (!visible || !data) return null;

  const reg = data.rth_regime ?? null;
  const qt = data.qt_context ?? null;
  const gexReg = data.gex_diag?.regime ?? null;
  const dsLatest = data.dual_sweep?.latest ?? null;
  const smtLatest = data.cross_index_smt?.latest ?? null;

  const ancText =
    reg?.anc945 === 2
      ? '铁壁▲'
      : reg?.anc945 === -2
        ? '铁壁▼'
        : reg?.anc945 === 0
          ? '中性'
          : '--';
  const vwapText = reg?.above_vwap === true ? 'VWAP▲' : reg?.above_vwap === false ? 'VWAP▼' : '--';
  const gexShort =
    gexReg === 'POSITIVE_GAMMA' ? '+GEX' : gexReg === 'NEGATIVE_GAMMA' ? '-GEX' : '--';
  const anchorClass =
    reg?.anc945 === 2
      ? 'pd-hud-val-good'
      : reg?.anc945 === -2
        ? 'pd-hud-val-bad'
        : 'pd-hud-val-muted';

  const regimeBadge = reg?.regime_badge ?? '--';
  const imUseText = reg?.im_use != null && Number.isFinite(reg.im_use) ? `波幅 ${reg.im_use.toFixed(1)}` : '波幅 --';
  const regimeClass =
    reg?.orh_shield_active
      ? 'pd-hud-val-good'
      : reg?.is_op15_lock || reg?.is_late_lock_1430 || reg?.ny_lunch_chop
        ? 'pd-hud-val-warn'
        : 'pd-hud-val-info';

  const dualText = dsLatest
    ? dsLatest.label ?? (dsLatest.direction === 'BULL' ? '双扫▲' : '双扫▼')
    : smtLatest?.smt_bull
      ? 'BULL SMT'
      : smtLatest?.smt_bear
        ? 'BEAR SMT'
        : '--';
  const dualClass = dsLatest?.sibling_solo_high_trap
    ? 'pd-hud-val-warn'
    : dsLatest?.direction === 'BULL' || smtLatest?.smt_bull
      ? 'pd-hud-val-good'
      : dsLatest?.direction === 'BEAR' || smtLatest?.smt_bear
        ? 'pd-hud-val-bad'
        : 'pd-hud-val-muted';

  const qtCode = qt?.qt_full_code
    ? `${qt.qt_full_code}${qt.is_369 || qt.is_na369 ? '⚡' : ''}`
    : qt?.qt_seq ?? '--';
  const r13Label = qt?.r13_label ?? '--';
  const r13Class =
    qt?.r13_verdict === 'GOLD_S'
      ? 'pd-hud-val-good'
      : qt?.r13_verdict === 'TRAP_WASH'
        ? 'pd-hud-val-bad'
        : qt?.r13_verdict === 'LATE_N4_CAUTION'
          ? 'pd-hud-val-warn'
          : 'pd-hud-val-info';

  const inflectText = qt?.next_inflection_label ?? '--';

  if (collapsed) {
    return (
      <div className="pd-hud pd-hud-collapsed" data-testid="tactical-hud">
        <button
          type="button"
          className="pd-hud-toggle"
          aria-label="展开战术HUD"
          onClick={() => setCollapsed(false)}
        >
          <span className={regimeClass}>{regimeBadge}</span>
          <span className="pd-hud-sep">·</span>
          <span>{qtCode}</span>
          <span className="pd-hud-plus">+</span>
        </button>
      </div>
    );
  }

  return (
    <div className="pd-hud" data-testid="tactical-hud">
      <div className="pd-hud-head">
        <span>ICT 战术面板 (只读)</span>
        <button
          type="button"
          className="pd-hud-close"
          aria-label="折叠战术HUD"
          onClick={() => setCollapsed(true)}
        >
          −
        </button>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">三锚偏置</span>
        <span className={anchorClass}>
          {ancText} · {vwapText} · {gexShort}
        </span>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">体制门禁</span>
        <span className={regimeClass}>
          {regimeBadge} · {imUseText}
        </span>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">墙距悬崖</span>
        <span className="pd-hud-walls">
          <span className={cliffColorClass(reg?.cliff_zone_up)}>
            {formatWall(reg?.up_wall_name, reg?.up_wall_dist, reg?.up_wall_ratio, '↑')}
          </span>{' '}
          <span className={cliffColorClass(reg?.cliff_zone_dn)}>
            {formatWall(reg?.dn_wall_name, reg?.dn_wall_dist, reg?.dn_wall_ratio, '↓')}
          </span>
        </span>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">跨指扫池</span>
        <span className={dualClass}>{dualText}</span>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">QT五层码</span>
        <span className={r13Class}>
          {qtCode} · {r13Label}
        </span>
      </div>
      <div className="pd-hud-row">
        <span className="pd-hud-key">变盘倒计时</span>
        <span className="pd-hud-val-info">{inflectText}</span>
      </div>
    </div>
  );
}
