import type {
  CandleBar,
  FlowCumBar,
  FlowOverviewResponse,
  ForecastV2Response,
  HeatmapResponse,
  MicroPoint,
  PulseViewResponse,
  RadarReport,
  VolatilityResponse,
  VwapSeriesPoint,
} from '../types/pulse';
import { aggregateBars } from '../utils/indicators';

// Deterministic offline fixture: 2026-12-15 09:30–12:29 ET (180 1m bars)
// Includes non-zero $120K–$14.8M Call/Put Flow to stress-test right-axis width alignment.
const START_UNIX_SEC = Math.floor(Date.parse('2026-12-15T09:30:00-05:00') / 1000);

const BASE_OFFSET: Record<string, number> = {
  SPX: 6940,
  SPY: 692,
  QQQ: 580,
  IWM: 242,
  NVDA: 148,
};

export function buildMockPulseView(
  ticker = 'SPX',
  date = '2026-12-15',
  asOf?: string | null
): PulseViewResponse {
  const tk = ticker.toUpperCase();
  const base = BASE_OFFSET[tk] ?? 100;
  const scale = tk === 'SPX' ? 1 : tk === 'SPY' ? 0.1 : tk === 'QQQ' ? 0.085 : 0.03;

  const bars1m: CandleBar[] = [];
  const flowCum1m: FlowCumBar[] = [];
  const vwapSeries: VwapSeriesPoint[] = [];
  const microSeries: MicroPoint[] = [];
  const midSeries: Array<{ time: number; value: number }> = [];

  let price = base;
  let cumFlow = 0;
  let pvSum = 0;
  let vSum = 0;
  let sessHi = -Infinity;
  let sessLo = Infinity;
  let totalCall = 0;
  let totalPut = 0;

  for (let i = 0; i < 180; i++) {
    const time = START_UNIX_SEC + i * 60;
    const drift = Math.sin(i * 0.085) * 2.1 + Math.cos(i * 0.23) * 1.15 + (i > 95 ? 0.35 : -0.1);
    const open = Number(price.toFixed(2));
    const close = Number((price + drift * scale).toFixed(2));
    const high = Number((Math.max(open, close) + (0.8 + (i % 4) * 0.55) * scale).toFixed(2));
    const low = Number((Math.min(open, close) - (0.7 + ((i + 2) % 4) * 0.5) * scale).toFixed(2));
    const volume = 500 + (i % 13) * 120;
    price = close;

    bars1m.push({ time, open, high, low, close, volume });
    sessHi = Math.max(sessHi, high);
    sessLo = Math.min(sessLo, low);
    midSeries.push({ time, value: Number(((sessHi + sessLo) / 2).toFixed(2)) });

    // Non-zero $120K..$14.8M prints (matching AR-02 stress fixture)
    const callPrem = Math.round(120_000 + (i % 17) * 780_000 + (i === 120 ? 14_800_000 : 0));
    const putPrem = Math.round(90_000 + ((i + 5) % 13) * 690_000 + (i === 90 ? 11_200_000 : 0));
    cumFlow += callPrem - putPrem;
    totalCall += callPrem;
    totalPut += putPrem;
    flowCum1m.push({ time, call_premium_usd: callPrem, put_premium_usd: putPrem, cum_net_cp: cumFlow });

    const typ = (high + low + close) / 3;
    const w = Math.max(1, (callPrem + putPrem) / 1e5);
    pvSum += typ * w;
    vSum += w;
    const vwap = pvSum / vSum;
    const sigma = (5.5 + i * 0.04) * scale;
    vwapSeries.push({
      time,
      vwap: Number(vwap.toFixed(2)),
      upper1: Number((vwap + sigma).toFixed(2)),
      lower1: Number((vwap - sigma).toFixed(2)),
      upper2: Number((vwap + sigma * 2).toFixed(2)),
      lower2: Number((vwap - sigma * 2).toFixed(2)),
    });

    microSeries.push({
      ts_ms: time * 1000,
      bs_cp_z60: i >= 20 ? Number((Math.sin(i * 0.14) * 2.1 + (i === 120 ? 2.8 : 0)).toFixed(2)) : null,
    });
  }

  const or30Bars = bars1m.slice(0, 30);
  const or30High = Math.max(...or30Bars.map((b) => b.high));
  const or30Low = Math.min(...or30Bars.map((b) => b.low));
  const spot = bars1m[bars1m.length - 1].close;
  const isoEnd = new Date((START_UNIX_SEC + 179 * 60) * 1000).toISOString();

  const bars1d: CandleBar[] = Array.from({ length: 40 }, (_, idx) => {
    const d = new Date(Date.parse(`${date}T12:00:00Z`) - (39 - idx) * 86400_000);
    const iso = d.toISOString().slice(0, 10);
    const c = Number((base - (39 - idx) * 1.4 * scale + Math.sin(idx * 0.4) * 18 * scale).toFixed(2));
    return {
      time: iso,
      open: Number((c - 4 * scale).toFixed(2)),
      high: Number((c + 9 * scale).toFixed(2)),
      low: Number((c - 10 * scale).toFixed(2)),
      close: c,
    };
  });

  const round5 = (x: number) => Math.round(x / (5 * scale)) * (5 * scale);
  const king = Number((round5(spot)).toFixed(2));
  const cw = Number((round5(spot + 25 * scale)).toFixed(2));
  const pw = Number((round5(spot - 25 * scale)).toFixed(2));
  const flip = Number((round5(spot - 5 * scale)).toFixed(2));

  const cutoffMs = asOf ? Date.parse(asOf) : null;
  const cutoffSec = cutoffMs !== null && Number.isFinite(cutoffMs) ? Math.floor(cutoffMs / 1000) : null;
  const filteredBars1m = cutoffSec !== null ? bars1m.filter((b) => typeof b.time === 'number' && b.time + 60 <= cutoffSec) : bars1m;
  const filteredFlow1m = cutoffSec !== null ? flowCum1m.filter((f) => f.time + 60 <= cutoffSec) : flowCum1m;
  const effectiveSpot = filteredBars1m.length ? filteredBars1m[filteredBars1m.length - 1].close : null;
  const effectiveIso = asOf ?? isoEnd;

  return {
    mode: asOf ? 'HISTORICAL' : 'LIVE',
    ticker: tk,
    watchlist: ['SPX', 'SPY', 'QQQ', 'IWM', 'NVDA', 'TSLA', 'AAPL', 'MSFT'],
    watchlist_spots: [
      { ticker: 'SPX', price: tk === 'SPX' ? (effectiveSpot ?? spot) : 6972.88, fresh: !asOf, age_sec: 1.2, active: tk === 'SPX' },
      { ticker: 'SPY', price: tk === 'SPY' ? (effectiveSpot ?? spot) : 695.4, fresh: !asOf, age_sec: 1.8, active: tk === 'SPY' },
      { ticker: 'QQQ', price: tk === 'QQQ' ? (effectiveSpot ?? spot) : 582.15, fresh: !asOf, age_sec: 2.1, active: tk === 'QQQ' },
    ],
    is_spx: tk === 'SPX',
    is_historical: Boolean(asOf),
    session_date_et: date,
    causal_cutoff_iso: effectiveIso,
    panel_timestamps: {
      bars: { as_of: filteredBars1m.length ? effectiveIso : null, status: filteredBars1m.length ? 'HISTORICAL' : 'MISSING' },
      flow: { as_of: filteredFlow1m.length ? effectiveIso : null, status: filteredFlow1m.length ? 'HISTORICAL' : 'MISSING' },
      gex: { as_of: effectiveIso, status: asOf ? 'HISTORICAL' : 'DELAYED' },
      radar: { as_of: tk === 'SPX' ? effectiveIso : null, status: tk === 'SPX' ? 'HISTORICAL' : 'MISSING' },
      ignition: { as_of: tk === 'SPX' ? effectiveIso : null, status: tk === 'SPX' ? 'HISTORICAL' : 'MISSING' },
    },
    spot: effectiveSpot,
    prev_close: Number((base - 8 * scale).toFixed(2)),
    vix: 15.37,
    quota_remaining: 53601,
    ws_status: { market_ws: 'MOCK', flow_ws: 'MOCK' },
    bars_1m: filteredBars1m,
    bars_5m: aggregateBars(filteredBars1m, 300),
    bars_15m: aggregateBars(filteredBars1m, 900),
    bars_1d: bars1d,
    flow_cum_1m: filteredFlow1m,
    flow_summary: filteredFlow1m.length
      ? {
          total_call_usd: totalCall,
          total_put_usd: totalPut,
          total_net_usd: totalCall - totalPut,
          pc_ratio: Number((totalPut / Math.max(1, totalCall)).toFixed(2)),
        }
      : undefined,
    flow_badge: {
      rev: `mock:${tk}:${date}:180`,
      order_count: 180,
      call_pct_5m: 62,
      total_count_5m: 18,
      side_coverage: 'TWO_SIDED',
    },
    gex_live: {
      state: 'POSITIVE_GAMMA',
      summary: {
        king_strike_usd: king,
        call_wall_strike_usd: cw,
        put_wall_strike_usd: pw,
        gamma_flip_usd: flip,
        total_gex_usd: 1_420_000_000,
      },
      strikes: [-20, -15, -10, -5, 0, 5, 10, 15, 20].map((d, idx) => ({
        rank: idx + 1,
        strike_usd: Number((king + d * scale).toFixed(2)),
        net_gex_usd: d === 0 ? 285_400_000 : (d > 0 ? 1 : -1) * (95_000_000 + idx * 24_000_000),
        node_type: d === 0 ? 'king' : '',
      })),
    },
    gex_diag: {
      regime: 'POSITIVE_GAMMA',
      snapshot_et: '12:25 ET · 合成夹具',
      summary_cn: '合成样本（非实时行情）：用于多窗格时间轴与 Y 轴对齐验证',
    },
    vwap: { label: '合成流加权', series: vwapSeries },
    intraday_refs: {
      or30_high: or30High,
      or30_low: or30Low,
      or30_mid: Number(((or30High + or30Low) / 2).toFixed(2)),
      session_mid_series: midSeries,
    },
    ict: {
      ibh: or30High,
      ibl: or30Low,
      gap_mid: Number((base - 4 * scale).toFixed(2)),
      sessions: [
        { name: 'SilverBullet', start: START_UNIX_SEC + 30 * 60, end: START_UNIX_SEC + 90 * 60, color: 'rgba(59,130,246,0.07)' },
        { name: 'Macro 2', start: START_UNIX_SEC + 110 * 60, end: START_UNIX_SEC + 135 * 60, color: 'rgba(168,85,247,0.07)' },
      ],
      fvgs: [
        {
          start_time: START_UNIX_SEC + 55 * 60,
          end_time: START_UNIX_SEC + 115 * 60,
          top: Number((bars1m[55].high + 2 * scale).toFixed(2)),
          bottom: Number((bars1m[55].low - 1.5 * scale).toFixed(2)),
          ce_level: Number((((bars1m[55].high + 2 * scale) + (bars1m[55].low - 1.5 * scale)) / 2).toFixed(2)),
          kind: 'BULL_FVG',
          is_first_p_fvg: true,
          mitigated: false,
          fill_pct: 0.25,
        },
        {
          start_time: START_UNIX_SEC + 125 * 60,
          end_time: START_UNIX_SEC + 165 * 60,
          top: Number((bars1m[125].high + 2.5 * scale).toFixed(2)),
          bottom: Number((bars1m[125].low - 0.5 * scale).toFixed(2)),
          kind: 'BEAR_FVG',
          mitigated: true,
          inverted: true,
          inverted_kind: 'BULL_IFVG',
          fill_pct: 1.0,
        },
      ],
      sweeps: [
        { time: START_UNIX_SEC + 62 * 60, price: bars1m[62].low, kind: 'SSL_SWEEP', label: 'SSL扫低' },
        { time: START_UNIX_SEC + 118 * 60, price: bars1m[118].high, kind: 'BSL_SWEEP', label: 'BSL扫高' },
      ],
      amt_boxes: [
        {
          start_time: START_UNIX_SEC + 35 * 60,
          end_time: START_UNIX_SEC + 95 * 60,
          vah: Number((base + 5 * scale).toFixed(2)),
          val: Number((base - 4 * scale).toFixed(2)),
          poc: Number((base + 0.5 * scale).toFixed(2)),
          status: 'ACTIVE',
          reclaimed: true,
          judas_hi: { time: START_UNIX_SEC + 70 * 60, price: Number((base + 7.5 * scale).toFixed(2)) },
          judas_lo: null,
          tf: 'M5',
        },
      ],
      cisds: [
        {
          tf: 'M15',
          direction: 'BULL',
          orig_time: START_UNIX_SEC + 45 * 60,
          break_time: START_UNIX_SEC + 75 * 60,
          end_time: START_UNIX_SEC + 110 * 60,
          price: Number((base + 1.5 * scale).toFixed(2)),
          extreme_price: Number((base - 6 * scale).toFixed(2)),
          invalidated: false,
        },
      ],
    },
    qt_context: {
      daily_q: 3,
      m90_q: 3,
      micro_q: 3,
      nano_q: 3,
      qt_seq: '3-3-3',
      qt_full_code: '3-3-3·N3',
      is_369: true,
      is_na369: true,
      r13_verdict: 'GOLD_S',
      r13_label: '🔥S级·黄金窗',
      next_inflection_min: 8,
      next_inflection_label: '约8m切M4变盘',
    },
    rth_regime: {
      open_930: Number(base.toFixed(2)),
      or15_high: or30High,
      or15_low: or30Low,
      or15_complete: true,
      anc945: 2,
      above_vwap: true,
      orh_broken_before_1030: true,
      orh_shield_active: true,
      im_use: Number((28 * scale).toFixed(2)),
      im_source: 'HIST_AND_OR15',
      up_wall_name: 'Call Wall',
      up_wall_price: Number((base + 20 * scale).toFixed(2)),
      up_wall_dist: Number((9.5 * scale).toFixed(2)),
      up_wall_ratio: 0.34,
      cliff_zone_up: 'SWING_60M',
      dn_wall_name: 'Put Wall',
      dn_wall_price: Number((base - 20 * scale).toFixed(2)),
      dn_wall_dist: Number((3.8 * scale).toFixed(2)),
      dn_wall_ratio: 0.14,
      cliff_zone_dn: 'BLOCK',
      regime_badge: '🛡️ORH护盾',
      is_op15_lock: false,
      is_late_lock_1430: false,
      ny_lunch_chop: false,
    },
    sh2_events: [],
    dual_sweep: {
      events: [
        {
          time: START_UNIX_SEC + 82 * 60,
          pool: 'OPEN_IB',
          side: 'HIGH',
          kind: 'SINGLE_SWEEP_REVERSAL',
          direction: 'BEAR',
          solo_sweeper: 'SIBLING',
          sibling_solo_high_trap: true,
          orh_shield_suppressed: true,
          label: '⚠QQQ独扫慎空',
        },
      ],
      latest: {
        time: START_UNIX_SEC + 82 * 60,
        pool: 'OPEN_IB',
        side: 'HIGH',
        kind: 'SINGLE_SWEEP_REVERSAL',
        direction: 'BEAR',
        solo_sweeper: 'SIBLING',
        sibling_solo_high_trap: true,
        orh_shield_suppressed: true,
        label: '⚠QQQ独扫慎空',
      },
    },
    radar: tk === 'SPX' ? buildMockRadar(date, base, isoEnd) : null,
    resonance_signals: [
      {
        time: START_UNIX_SEC + 88 * 60,
        ts_ms: (START_UNIX_SEC + 88 * 60) * 1000,
        tier: 2,
        direction: 'BEAR',
        label: '空头共振',
        tags: ['◇空头共振', 'VWAP下'],
        et_time: '10:58 ET',
        price: bars1m[88].high,
        high: bars1m[88].high,
        low: bars1m[88].low,
      },
      {
        time: START_UNIX_SEC + 120 * 60,
        ts_ms: (START_UNIX_SEC + 120 * 60) * 1000,
        tier: 3,
        direction: 'BULL',
        label: '强多共振',
        tags: ['◇多头共振', '大单加速', 'OR30突破'],
        et_time: '11:30 ET',
        price: bars1m[120].low,
        high: bars1m[120].high,
        low: bars1m[120].low,
      },
    ],
    pulse_markers: [
      { ts_ms: (START_UNIX_SEC + 90 * 60) * 1000, direction: 'BEAR', state: 'TREND_IGNITION', label: '空头脉冲' },
      { ts_ms: (START_UNIX_SEC + 120 * 60) * 1000, direction: 'BULL', state: 'TREND_IGNITION', label: '多头点火' },
    ],
    ignitions: tk === 'SPX'
      ? [
          {
            event_id: 'ign_mock_1',
            wave: 'w1',
            level: 1,
            ts_ms: (START_UNIX_SEC + 118 * 60) * 1000,
            direction: 'BULL',
            label: 'L1 预热',
            et_time: '11:28 ET',
            reason: '合成示例：快流预热',
            spot: bars1m[118].close,
          },
          {
            event_id: 'ign_mock_2',
            wave: 'w2',
            level: 2,
            ts_ms: (START_UNIX_SEC + 120 * 60) * 1000,
            direction: 'BULL',
            label: 'L2 确认',
            et_time: '11:30 ET',
            reason: '合成示例：大单突增 + 结构突破',
            spot: bars1m[120].close,
          },
          {
            event_id: 'ign_mock_3',
            wave: 'w3',
            level: 3,
            ts_ms: (START_UNIX_SEC + 121 * 60) * 1000,
            direction: 'BULL',
            label: 'L3 强势',
            et_time: '11:31 ET',
            reason: '合成示例：微结构同向确认',
            spot: bars1m[121].close,
          },
          {
            event_id: 'ign_mock_4',
            wave: 'w4',
            level: 2,
            ts_ms: (START_UNIX_SEC + 90 * 60) * 1000,
            direction: 'BEAR',
            label: 'L2 确认',
            et_time: '11:00 ET',
            reason: '合成示例：空头压制',
            spot: bars1m[90].close,
          },
        ]
      : null,
    micro: {
      latest: { available: true, status: 'MOCK', size_backed: true, bs_cp_z60: microSeries[179].bs_cp_z60 },
      series: microSeries,
      signals: [],
    },
    safety: '仅本地观察，非交易建议（合成夹具）',
    generated_at: isoEnd,
  };
}

function buildMockRadar(date: string, base: number, isoEnd: string): RadarReport {
  const fixedStart = new Date((START_UNIX_SEC + 5 * 60) * 1000).toISOString();
  const rolling2 = new Date((START_UNIX_SEC + 90 * 60) * 1000).toISOString();
  const fixedV = {
    version_id: `rad_fix_${date}_0935`,
    mode: 'fixed' as const,
    symbol: 'SPX',
    session_date: date,
    quality: 'OK',
    scheduled_at: fixedStart,
    available_at: fixedStart,
    iv_source: 'SYNTHETIC_DEMO',
    iv_clock: 0.1029,
    anchor_spot: Number(base.toFixed(2)),
    lower: Number((base - 24).toFixed(2)),
    upper: Number((base + 26).toFixed(2)),
    halfwidth: 25,
    width_pct: 0.72,
    straddle_mid: 24.8,
    breakout: 'NOT_CONFIRMED',
    position: { spot: base + 12, side: 'INSIDE', position_pct: 72, used_pct: 72, to_upper: 14, to_lower: 36 },
    events: [{ kind: 'TOUCH', side: 'UPPER', available_at: rolling2 }],
  };
  const rollV = {
    ...fixedV,
    version_id: `rad_roll_${date}_1100`,
    mode: 'rolling' as const,
    scheduled_at: rolling2,
    available_at: rolling2,
    anchor_spot: Number((base + 6).toFixed(2)),
    lower: Number((base - 14).toFixed(2)),
    upper: Number((base + 26).toFixed(2)),
  };
  return {
    symbol: 'SPX',
    session_date: date,
    as_of: isoEnd,
    status: 'CLOSED',
    fixed: fixedV,
    rolling: rollV,
    manual: null,
    versions: [fixedV, rollV],
  };
}

export function buildMockHeatmap(
  ticker = 'SPX',
  date = '2026-12-15',
  metric: 'gex' | 'vex' = 'gex',
  asOf?: string | null
): HeatmapResponse {
  const tk = ticker.toUpperCase();
  const base = BASE_OFFSET[tk] ?? 100;
  const step = tk === 'SPX' ? 5 : 1;
  const sign = metric === 'vex' ? -1 : 1;
  const exps = [date, '2026-12-16', '2026-12-18'];
  const strikes = [-20, -15, -10, -5, 0, 5, 10, 15, 20].map((d) => Math.round(base / step) * step + d * (step / 5));

  return {
    available: true,
    source: 'local_cache',
    ticker: tk,
    metric,
    session_date_et: date,
    causal_cutoff_iso: asOf ?? null,
    bucket_at: new Date((START_UNIX_SEC + 175 * 60) * 1000).toISOString(),
    spot_usd: base + step,
    expirations: exps,
    rows: strikes.map((strike, idx) => ({
      strike,
      cells: exps.map((_exp, ei) => {
        // Deliberately include null cells to verify missing != 0 rendering ("--")
        if ((idx + ei) % 5 === 1) return { net_usd: null, intensity: 0, is_king: false };
        const val = sign * (idx === 4 && ei === 0 ? 285_400_000 : ((idx - 3) * 42_000_000 + ei * 18_000_000));
        return {
          net_usd: val,
          intensity: Math.min(1, Math.abs(val) / 285_400_000),
          is_king: idx === 4 && ei === 0,
        };
      }),
    })),
  };
}

export function buildMockFlowOverview(
  ticker = 'SPX',
  date = '2026-12-15',
  asOf?: string | null
): FlowOverviewResponse {
  const tk = ticker.toUpperCase();
  const base = BASE_OFFSET[tk] ?? 100;
  const step = tk === 'SPX' ? 5 : 1;
  const anchorEt = asOf
    ? new Intl.DateTimeFormat('en-GB', {
        timeZone: 'America/New_York',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      }).format(new Date(asOf)) + ' ET'
    : '12:29:00 ET';
  const scale = asOf ? 0.65 : 1;
  const king = Math.round(base / step) * step;
  return {
    ticker: tk,
    session_date_et: date,
    causal_cutoff_iso: asOf ?? null,
    window_anchor_mode: asOf ? 'CAUSAL_REPLAY' : 'LIVE_CLOCK',
    window_anchor_et: anchorEt,
    side_coverage: 'TWO_SIDED',
    atm_band_pts: tk === 'SPX' ? 20 : 2,
    filtered_count: Math.round(28 * scale),
    raw_count: Math.round(64 * scale),
    spot: king + step * 0.4,
    max_call_usd: Math.round(2_480_000 * scale),
    max_put_usd: Math.round(1_240_000 * scale),
    summary: {
      call_usd: Math.round(5_820_000 * scale),
      call_count: Math.round(18 * scale),
      put_usd: Math.round(2_640_000 * scale),
      put_count: Math.round(10 * scale),
      call_pct: 68.8,
      put_pct: 31.2,
    },
    atm_tape: [
      { et_time: '12:28:14', strike: king + step, right: 'C', side: 'AA', side_cls: 'BUY', premium_usd: 420_000, contracts: 120, has_sweep: true },
      { et_time: '12:27:49', strike: king, right: 'C', side: 'A', side_cls: 'BUY', premium_usd: 310_000, contracts: 95, has_sweep: false },
      { et_time: '12:27:12', strike: king - step, right: 'P', side: 'A', side_cls: 'BUY', premium_usd: 185_000, contracts: 64, has_sweep: false },
      { et_time: '12:26:55', strike: king + step, right: 'C', side: 'B', side_cls: 'SELL', premium_usd: 140_000, contracts: 40, has_sweep: false },
      { et_time: '12:26:02', strike: king, right: 'P', side: 'MID', side_cls: 'MID', premium_usd: 95_000, contracts: 30, has_sweep: false },
    ],
    streak: {
      active: true,
      right: 'C',
      count: 4,
      strikes: [`${king}C`, `${king + step}C`],
      total_usd: Math.round(980_000 * scale),
      latest_et: anchorEt,
    },
    strikes: [
      { strike: king + step * 2, call_usd: Math.round(980_000 * scale), call_contracts: 420, put_usd: Math.round(190_000 * scale), put_contracts: 90, gex_tags: ['CW'] },
      { strike: king + step, call_usd: Math.round(2_480_000 * scale), call_contracts: 1120, put_usd: Math.round(420_000 * scale), put_contracts: 180, is_max_call: true },
      { strike: king, call_usd: Math.round(1_540_000 * scale), call_contracts: 680, put_usd: Math.round(790_000 * scale), put_contracts: 310, gex_tags: ['KING'] },
      { strike: king - step, call_usd: Math.round(820_000 * scale), call_contracts: 310, put_usd: Math.round(1_240_000 * scale), put_contracts: 540, is_max_put: true, gex_tags: ['PW'] },
    ],
    total_strikes: 4,
  };
}

export function buildMockForecastV2(date = '2026-12-15'): ForecastV2Response {
  const base = 6940;
  const bars = Array.from({ length: 30 }, (_, i) => {
    const mins = 9 * 60 + 35 + i * 5;
    const hh = String(Math.floor(mins / 60)).padStart(2, '0');
    const mm = String(mins % 60).padStart(2, '0');
    const o = base + Math.sin(i * 0.35) * 14 + i * 0.6;
    const c = o + Math.cos(i * 0.5) * 4.5;
    return {
      end_hm: `${hh}:${mm}`,
      ohlc: i <= 18 ? ([+o.toFixed(2), +(Math.max(o, c) + 3.2).toFixed(2), +(Math.min(o, c) - 2.8).toFixed(2), +c.toFixed(2)] as [number, number, number, number]) : null,
    };
  });
  const anchorPx = bars[18].ohlc ? bars[18].ohlc[3] : base + 12;
  const makeTargets = (slope: number) =>
    Array.from({ length: 11 }, (_, idx) => +(anchorPx + slope * (idx + 1) + Math.sin(idx * 0.6) * 2).toFixed(2));
  const frame = {
    anchor_hm: bars[18].end_hm,
    issued: `${date}T16:05:00Z`,
    price: anchorPx,
    intraday_mean: +(base + 5.4).toFixed(2),
    unit: 18.6,
    balance: 0.24,
    change: 0.06,
    gex_30m_degraded: false,
    dominant_id: 'UP',
    pivot: +(base + 6.0).toFixed(2),
    horizon_end_hm: '16:00',
    wall_above: [6975, 240_000_000] as [number, number],
    wall_below: [6920, -185_000_000] as [number, number],
    reference_box: { lower: +(anchorPx - 14).toFixed(2), upper: +(anchorPx + 22).toFixed(2) },
    paths: [
      { id: 'UP', weight: 0.48, targets: makeTargets(2.2) },
      { id: 'RANGE', weight: 0.34, targets: makeTargets(0.3) },
      { id: 'DOWN', weight: 0.18, targets: makeTargets(-1.9) },
    ],
    nodes: [
      [6975, 240_000_000],
      [6960, 145_000_000],
      [6950, 285_400_000],
      [6935, -90_000_000],
      [6920, -185_000_000],
    ] as Array<[number, number]>,
  };
  return {
    available: true,
    forward_dates: ['2026-12-12', '2026-12-15'],
    replay_dates: ['2026-12-12', '2026-12-15'],
    day: {
      date,
      mode: 'forward',
      session_scope: 'FULL_DAY_1600',
      horizon_end_hm: '16:00',
      bars,
      frames: [frame],
      telemetry: { valid_frames: 1, total_slots: 1, flip_count: 1, whipsaw_count: 0 },
    },
  };
}

export function buildMockVolatility(
  ticker = 'SPX',
  date = '2026-12-15',
  asOf?: string | null
): VolatilityResponse {
  return {
    available: true,
    status: 'HISTORICAL',
    ticker: ticker.toUpperCase(),
    session_date_et: date,
    causal_cutoff_iso: asOf ?? null,
    as_of: `${date}T17:29:00Z`,
    source: 'mock',
    iv_rank: { iv_rank: 42.5 },
    stats: { iv30_pct: 16.4, rv20: 13.8 },
    term_structure: [
      { tenor: '0DTE', iv_pct: 18.2 },
      { tenor: '7D', iv_pct: 15.9 },
      { tenor: '14D', iv_pct: 15.4 },
      { tenor: '30D', iv_pct: 16.4 },
      { tenor: '60D', iv_pct: 17.1 },
      { tenor: '90D', iv_pct: 17.6 },
    ],
    notices: ['合成波动率样本（非实时行情）'],
  };
}
