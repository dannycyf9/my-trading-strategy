// Strictly aligned with docs/pulse_v2_api_contract.md (M0 frozen edition).

export type Timeframe = '1m' | '5m' | '15m' | '1d';

export type PanelStatus = 'LIVE' | 'DELAYED' | 'HISTORICAL' | 'STALE' | 'MISSING';

export type DeviceScope = 'desktop_local' | 'remote_readonly' | 'remote_writable';

export interface PanelTimestamp {
  as_of: string | null;
  status: PanelStatus;
}

export interface Capabilities {
  device_scope: DeviceScope;
  can_write_drawings: boolean;
  can_write_workspaces: boolean;
  can_mutate_context: boolean;
}

export interface CandleBar {
  time: number | string; // Unix seconds for intraday, YYYY-MM-DD for 1d
  open: number;
  high: number;
  low: number;
  close: number;
  volume?: number;
  cacheOnly?: boolean;
}

export interface FlowCumBar {
  time: number;
  call_premium_usd: number;
  put_premium_usd: number;
  cum_net_cp: number;
}

export interface VwapSeriesPoint {
  time: number;
  vwap: number;
  upper1: number;
  lower1: number;
  upper2?: number | null;
  lower2?: number | null;
}

export interface VwapPayload {
  label?: string;
  series?: VwapSeriesPoint[];
}

export interface IctSession {
  name: string;
  start: number;
  end: number;
  color?: string;
}

export interface IctFvg {
  start_time: number;
  end_time: number;
  top: number;
  bottom: number;
  kind: 'BULL_FVG' | 'BEAR_FVG' | string;
  mitigated?: boolean;
}

export interface IctSweep {
  time: number;
  price?: number;
  kind: 'SSL_SWEEP' | 'BSL_SWEEP' | string;
  label: string;
}

export interface IctPayload {
  ibh?: number | null;
  ibl?: number | null;
  gap_mid?: number | null;
  sessions?: IctSession[];
  fvgs?: IctFvg[];
  sweeps?: IctSweep[];
}

export interface IntradayRefs {
  or30_high?: number | null;
  or30_low?: number | null;
  or30_mid?: number | null;
  session_mid_series?: Array<{ time: number; value: number }>;
}

export interface GexStrike {
  rank?: number;
  strike_usd: number;
  net_gex_usd: number;
  node_type?: string;
  dist_pct?: number;
}

export interface GexSummary {
  king_strike_usd?: number | null;
  gamma_flip_usd?: number | null;
  call_wall_strike_usd?: number | null;
  put_wall_strike_usd?: number | null;
  total_gex_usd?: number | null;
}

export interface GexLive {
  state?: string;
  summary?: GexSummary;
  strikes?: GexStrike[];
}

export interface GexDiag {
  regime?: string;
  spot_vs_flip_pct?: number | null;
  spot_vs_king_pct?: number | null;
  summary_cn?: string;
  snapshot_et?: string;
  top_strikes?: GexStrike[];
}

export interface RadarEvent {
  kind: 'TOUCH' | 'BREAK' | 'RETURN' | string;
  side: 'UPPER' | 'LOWER' | string;
  available_at: string;
}

export interface RadarVersion {
  version_id: string;
  mode: 'fixed' | 'rolling' | 'manual';
  symbol: string;
  session_date: string;
  quality: string;
  scheduled_at: string;
  available_at: string;
  iv_source: string;
  iv_clock: number;
  anchor_spot: number;
  lower: number;
  upper: number;
  halfwidth: number;
  width_pct: number;
  straddle_mid?: number;
  breakout?: string;
  position?: {
    spot: number;
    side: 'INSIDE' | 'UPPER' | 'LOWER' | string;
    position_pct: number;
    used_pct: number;
    to_upper: number;
    to_lower: number;
  } | null;
  events?: RadarEvent[];
}

export interface RadarReport {
  symbol: string;
  session_date: string;
  as_of: string;
  status: string;
  midday_missing?: boolean;
  fixed?: RadarVersion | null;
  rolling?: RadarVersion | null;
  manual?: RadarVersion | null;
  versions?: RadarVersion[];
}

export interface IgnitionEvent {
  event_id: string;
  wave: string;
  level: number;
  ts_ms: number;
  first_ms?: number;
  previous?: boolean;
  direction: 'BULL' | 'BEAR' | string;
  label: string;
  et_time: string;
  reason: string;
  spot: number;
}

export interface ResonanceSignal {
  time: number;
  ts_ms: number;
  tier: number;
  direction: 'BULL' | 'BEAR' | string;
  label: string;
  tags?: string[];
  et_time?: string;
  price?: number;
  high?: number;
  low?: number;
}

export interface MicroPoint {
  ts_ms: number;
  bs_cp_z60: number | null;
  otm_call_liq?: number | null;
  otm_put_liq?: number | null;
  bs_cp_ema?: number | null;
  bs_cp_base60?: number | null;
}

export interface MicroPayload {
  latest?: {
    available?: boolean;
    status?: string;
    size_backed?: boolean;
    bs_cp_z60?: number | null;
    call_flex_15d?: number | null;
    put_flex_15d?: number | null;
    otm_call_liq?: number | null;
    otm_put_liq?: number | null;
    res_atm_z?: number | null;
    res_rr25_z?: number | null;
  };
  series?: MicroPoint[];
  signals?: Array<{
    id: string;
    ts_ms: number;
    direction: string;
    short?: string;
    label?: string;
    verified?: boolean;
  }>;
}

export interface FlowSummary {
  total_call_usd?: number | null;
  total_put_usd?: number | null;
  total_net_usd?: number | null;
  pc_ratio?: number | null;
}

export interface FlowBadge {
  rev: string;
  order_count: number;
  call_pct_5m: number | null;
  total_count_5m: number;
  side_coverage?: string;
  streak?: {
    active: boolean;
    right?: 'C' | 'P';
    count?: number;
    strikes?: string[];
    total_usd?: number;
    latest_et?: string;
  };
}

export interface WatchlistSpot {
  ticker: string;
  price: number;
  fresh: boolean;
  age_sec: number | null;
  active: boolean;
}

export interface WsStatus {
  market_ws?: string;
  flow_ws?: string;
  last_error?: string;
}

export interface PulseViewResponse {
  mode: string;
  ticker: string;
  watchlist?: string[];
  watchlist_spots?: WatchlistSpot[];
  is_spx?: boolean;
  is_historical: boolean;
  session_date_et: string;
  causal_cutoff_iso?: string | null;
  panel_timestamps?: Record<string, PanelTimestamp>;
  spot: number | null;
  prev_close?: number | null;
  vix?: number | null;
  quota_remaining?: number | null;
  ws_status?: WsStatus;
  bars_1m: CandleBar[];
  bars_5m: CandleBar[];
  bars_15m: CandleBar[];
  bars_1d: CandleBar[];
  flow_cum_1m: FlowCumBar[];
  flow_summary?: FlowSummary;
  flow_badge?: FlowBadge | null;
  gex_live?: GexLive;
  gex_diag?: GexDiag;
  vwap?: VwapPayload;
  ict?: IctPayload;
  intraday_refs?: IntradayRefs;
  pulse?: Record<string, unknown>;
  ignitions?: IgnitionEvent[] | null;
  pulse_markers?: Array<{
    ts_ms: number;
    direction: string;
    state?: string;
    label: string;
  }>;
  resonance_signals?: ResonanceSignal[];
  micro?: MicroPayload;
  radar?: RadarReport | null;
  safety?: string;
  generated_at?: string;
}

export interface FlowOverviewResponse {
  ticker: string;
  session_date_et?: string;
  causal_cutoff_iso?: string | null;
  window_anchor_mode?: string;
  window_anchor_et?: string;
  side_coverage?: string;
  atm_band_pts?: number | null;
  filtered_count?: number;
  raw_count?: number;
  spot?: number | null;
  max_call_usd?: number;
  max_put_usd?: number;
  summary?: {
    call_usd?: number;
    call_count?: number;
    put_usd?: number;
    put_count?: number;
    call_pct?: number | null;
    put_pct?: number | null;
  };
  atm_tape?: Array<{
    et_time?: string;
    strike: number;
    right: 'C' | 'P';
    side?: string;
    side_cls?: string;
    premium_usd: number;
    contracts: number;
    has_sweep?: boolean;
  }>;
  streak?: FlowBadge['streak'];
  strikes?: Array<{
    strike: number;
    call_usd: number;
    call_contracts: number;
    put_usd: number;
    put_contracts: number;
    is_max_call?: boolean;
    is_max_put?: boolean;
    gex_tags?: string[];
  }>;
  total_strikes?: number;
}

export interface HeatmapResponse {
  available: boolean;
  source?: string;
  ticker?: string;
  metric?: 'gex' | 'vex';
  session_date_et?: string;
  causal_cutoff_iso?: string | null;
  bucket_at?: string | null;
  spot_usd?: number | null;
  expirations: string[];
  rows: Array<{
    strike: number;
    cells: Array<{ net_usd: number | null; intensity?: number; is_king?: boolean }>;
  }>;
  error?: string;
}

// D1: 9 locked drawing kinds (including fib_retracement)
export type DrawingKind =
  | 'horizontal_line'
  | 'trend_line'
  | 'ray'
  | 'rectangle'
  | 'vertical_line'
  | 'price_range'
  | 'text_note'
  | 'fib_retracement'
  | 'ohlc_snap_anchor';

export const DEFAULT_FIB_LEVELS = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1] as const;

export interface DrawingRecord {
  id: string;
  ticker: string;
  kind: DrawingKind;
  payload: Record<string, unknown>;
  updated_at?: string;
}

export interface WorkspaceRecord {
  id: string;
  name: string;
  device_kind: 'desktop' | 'mobile';
  layout: Record<string, unknown>;
  updated_at?: string;
}

export type StreamEventName =
  | 'snapshot'
  | 'bar_tick'
  | 'flow_patch'
  | 'gex_patch'
  | 'ignition_event'
  | 'radar_patch'
  | 'status_patch';

export interface BarTickPayload {
  ticker: string;
  session_date_et: string;
  tf: Timeframe;
  bar: CandleBar;
  spot?: number | null;
  generated_at?: string;
}

export interface FlowPatchPayload {
  ticker: string;
  session_date_et: string;
  flow_cum_1m_tail?: FlowCumBar[];
  flow_summary?: FlowSummary;
  flow_badge?: FlowBadge | null;
}

export interface GexPatchPayload {
  ticker: string;
  session_date_et: string;
  gex_live?: GexLive;
  gex_diag?: GexDiag;
  as_of?: string;
}

export interface IgnitionEventPayload {
  ticker: string;
  session_date_et: string;
  event: IgnitionEvent;
}

export interface RadarPatchPayload {
  session_date_et: string;
  radar: RadarReport | null;
  as_of?: string;
}

export interface StatusPatchPayload {
  ws_status?: WsStatus;
  quota_remaining?: number | null;
  panel_timestamps?: Record<string, PanelTimestamp>;
  generated_at?: string;
}

export interface Pane0Metrics {
  width: number;
  height: number;
  plotLeftOffset: number;
  rightScaleWidth: number;
  timeScaleHeight: number;
}

export interface OverlayOptions {
  showVwap: boolean;
  showMa: boolean;
  showOr30: boolean;
  showMagnet: boolean;
  showFlowPane: boolean;
  showMicroPane: boolean;
  showIct: boolean;
  showRadar: boolean;
  showText: boolean;
  showIgnition: boolean;
  showPulseMarkers: boolean;
  gexFullRange: boolean;
  resMinTier: 2 | 3 | 0;
}

export type BooleanOverlayKey = Exclude<keyof OverlayOptions, 'resMinTier'>;

export interface ForecastV2Path {
  id: 'UP' | 'RANGE' | 'DOWN' | string;
  weight: number;
  targets: Array<number | null>;
  band_low?: Array<number | null>;
  band_high?: Array<number | null>;
}

export interface ForecastV2Frame {
  date?: string;
  anchor_hm: string;
  anchor_et?: string;
  horizon_end_et?: string;
  horizon_steps?: number[];
  issued?: string | null;
  status?: string;
  price: number | null;
  intraday_mean: number | null;
  unit: number | null;
  balance: number | null;
  change: number | null;
  gex_30m_degraded?: boolean | null;
  dominant_id: string | null;
  flipped_from?: string | null;
  switch_reason?: string | null;
  pivot: number | null;
  horizon_end_hm?: string;
  wall_above?: [number, number] | null;
  wall_below?: [number, number] | null;
  reference_box: { lower: number; upper: number } | null;
  paths: ForecastV2Path[];
  nodes: Array<[number, number]>;
  unavailable_reason?: string | null;
}

export interface ForecastV2Bar {
  end_hm: string;
  end_et?: string;
  ohlc: [number, number, number, number] | null;
}

export interface ForecastV2Response {
  available?: boolean;
  forward_dates?: string[];
  replay_dates?: string[];
  day?: {
    date: string;
    mode?: string;
    session_scope?: string;
    horizon_end_hm?: string;
    bars: ForecastV2Bar[];
    frames: Array<ForecastV2Frame | null>;
    telemetry?: {
      valid_frames?: number;
      total_slots?: number;
      flip_count?: number;
      whipsaw_count?: number;
    };
  } | null;
  error?: string;
}

export interface VolatilityResponse {
  available?: boolean;
  status?: PanelStatus;
  ticker: string;
  session_date_et?: string;
  causal_cutoff_iso?: string | null;
  as_of?: string | null;
  source?: string;
  iv_rank?: { iv_rank?: number | null; [k: string]: unknown } | null;
  stats?: {
    iv30_pct?: number | null;
    iv30?: number | null;
    rv_pct?: number | null;
    rv20?: number | null;
    [k: string]: unknown;
  } | null;
  term_structure?: Array<{
    expiration?: string;
    tenor?: string;
    dte?: number | string;
    iv_pct?: number | null;
    atm_iv_pct?: number | null;
    iv?: number | null;
    implied_vol_pct?: number | null;
  }>;
  notices?: string[];
}
