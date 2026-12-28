import type {
  Capabilities,
  DrawingRecord,
  FlowOverviewResponse,
  ForecastV2Response,
  HeatmapResponse,
  PulseViewResponse,
  RadarReport,
  Timeframe,
  VolatilityResponse,
  WorkspaceRecord,
} from '../types/pulse';
import { apiUrl } from './runtime';
import {
  buildMockFlowOverview,
  buildMockForecastV2,
  buildMockPulseView,
  buildMockVolatility,
} from '../fixtures/mockFixture';

export class ApiError extends Error {
  status: number;
  code?: string;
  constructor(status: number, message: string, code?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

export const READONLY_CAPABILITIES: Capabilities = {
  device_scope: 'remote_readonly',
  can_write_drawings: false,
  can_write_workspaces: false,
  can_mutate_context: false,
};

export function isMockRequested(): boolean {
  if (typeof window === 'undefined') return false;
  return new URLSearchParams(window.location.search).get('mock') === '1';
}

export function normalizeAsOf(asOf?: string | null): string | null {
  if (!asOf || !asOf.trim()) return null;
  const trimmed = asOf.trim();
  const ms = Date.parse(trimmed);
  if (!Number.isFinite(ms)) return trimmed;
  return new Date(ms).toISOString().replace('.000Z', 'Z');
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(apiUrl(url), { cache: 'no-store', ...init });
  let body: unknown = null;
  try {
    body = await res.json();
  } catch {
    body = null;
  }
  if (!res.ok) {
    const errObj = body && typeof body === 'object' ? (body as { error?: string; code?: string }) : null;
    throw new ApiError(res.status, errObj?.error ?? `HTTP ${res.status}`, errObj?.code);
  }
  return body as T;
}

export async function fetchCapabilitiesStrict(): Promise<Capabilities> {
  if (isMockRequested()) return READONLY_CAPABILITIES;
  return fetchJson<Capabilities>('/api/v2/capabilities');
}

export async function getCapabilities(): Promise<Capabilities> {
  try {
    return await fetchCapabilitiesStrict();
  } catch {
    // Fail-closed: default to read-only if backend endpoint is unavailable.
    return READONLY_CAPABILITIES;
  }
}

export async function getPulseView(params: {
  ticker: string;
  date?: string;
  tf: Timeframe;
  asOf?: string | null;
  signal?: AbortSignal;
}): Promise<{ data: PulseViewResponse; source: 'v2' | 'mock' }> {
  const normAsOf = normalizeAsOf(params.asOf);
  if (isMockRequested()) {
    return {
      data: buildMockPulseView(params.ticker, params.date || '2026-12-15', normAsOf),
      source: 'mock',
    };
  }
  const qs = new URLSearchParams({
    ticker: params.ticker,
    tf: params.tf,
  });
  if (params.date) qs.set('date', params.date);
  if (normAsOf) qs.set('as_of', normAsOf);
  const data = await fetchJson<PulseViewResponse>(`/api/v2/view?${qs.toString()}`, {
    signal: params.signal,
  });
  return { data, source: 'v2' };
}

export async function getFlowOverview(params: {
  ticker: string;
  date?: string;
  window?: string;
  minPrem?: number;
  right?: string;
  direction?: string;
  only0dte?: boolean;
  onlySweep?: boolean;
  asOf?: string | null;
  signal?: AbortSignal;
}): Promise<FlowOverviewResponse> {
  const normAsOf = normalizeAsOf(params.asOf);
  if (isMockRequested()) {
    return buildMockFlowOverview(params.ticker, params.date || '2026-12-15', normAsOf);
  }
  const qs = new URLSearchParams({
    ticker: params.ticker,
    window: params.window ?? '5m',
    min_prem: String(params.minPrem ?? 10000),
    right: params.right ?? 'ALL',
    direction: params.direction ?? 'ALL',
    only_0dte: params.only0dte ? '1' : '0',
    only_sweep: params.onlySweep ? '1' : '0',
  });
  if (params.date) qs.set('date', params.date);
  if (normAsOf) qs.set('as_of', normAsOf);
  return fetchJson<FlowOverviewResponse>(`/api/v2/flow-overview?${qs.toString()}`, {
    signal: params.signal,
  });
}

export async function getForecastV2(params?: {
  date?: string | null;
  mode?: 'forward' | 'replay';
  signal?: AbortSignal;
}): Promise<ForecastV2Response> {
  if (isMockRequested()) {
    return buildMockForecastV2(params?.date ?? '2026-12-15');
  }
  const qs = new URLSearchParams();
  if (params?.mode) qs.set('mode', params.mode);
  if (params?.date) qs.set('date', params.date);
  return fetchJson<ForecastV2Response>(`/api/forecast/v2?${qs.toString()}`, {
    signal: params?.signal,
  });
}

export async function getVolatility(params: {
  ticker: string;
  date?: string;
  asOf?: string | null;
  signal?: AbortSignal;
}): Promise<VolatilityResponse> {
  const normAsOf = normalizeAsOf(params.asOf);
  if (isMockRequested()) {
    return buildMockVolatility(params.ticker, params.date || '2026-12-15', normAsOf);
  }
  const qs = new URLSearchParams({ ticker: params.ticker });
  if (params.date) qs.set('date', params.date);
  if (normAsOf) qs.set('as_of', normAsOf);
  // Strictly use read-only v2 endpoint — NEVER legacy /api/volatility
  return fetchJson<VolatilityResponse>(`/api/v2/volatility?${qs.toString()}`, {
    signal: params.signal,
  });
}

export async function getHeatmapReadonly(params: {
  ticker: string;
  date?: string;
  metric: 'gex' | 'vex';
  asOf?: string | null;
  signal?: AbortSignal;
}): Promise<HeatmapResponse> {
  const normAsOf = normalizeAsOf(params.asOf);
  const qs = new URLSearchParams({
    ticker: params.ticker,
    metric: params.metric,
  });
  if (params.date) qs.set('date', params.date);
  if (normAsOf) qs.set('as_of', normAsOf);
  return fetchJson<HeatmapResponse>(`/api/v2/heatmap?${qs.toString()}`, {
    signal: params.signal,
  });
}

export async function getDrawings(
  ticker: string,
  signal?: AbortSignal
): Promise<{ ticker: string; drawings: DrawingRecord[] }> {
  const qs = new URLSearchParams({ ticker });
  return fetchJson(`/api/v2/drawings?${qs.toString()}`, { signal });
}

export async function putDrawing(record: DrawingRecord): Promise<DrawingRecord> {
  return fetchJson('/api/v2/drawings', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(record),
  });
}

export async function deleteDrawing(id: string, ticker: string): Promise<void> {
  const qs = new URLSearchParams({ id, ticker });
  await fetchJson(`/api/v2/drawings?${qs.toString()}`, { method: 'DELETE' });
}

export async function getWorkspaces(
  deviceKind: 'desktop' | 'mobile'
): Promise<{ device_kind: string; workspaces: WorkspaceRecord[] }> {
  const qs = new URLSearchParams({ device_kind: deviceKind });
  return fetchJson(`/api/v2/workspaces?${qs.toString()}`);
}

export async function putWorkspace(record: WorkspaceRecord): Promise<WorkspaceRecord> {
  return fetchJson('/api/v2/workspaces', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(record),
  });
}

const etDateFmt = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'America/New_York',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
});

export async function getRadarHistory(params: {
  date: string;
  asOf?: string | null;
  signal?: AbortSignal;
}): Promise<RadarReport | null> {
  if (isMockRequested() || !/^\d{4}-\d{2}-\d{2}$/.test(params.date)) return null;
  const qs = new URLSearchParams({ date: params.date });
  const normAsOf = normalizeAsOf(params.asOf);
  if (normAsOf) {
    const ms = Date.parse(normAsOf);
    if (!Number.isFinite(ms)) return null;
    if (etDateFmt.format(new Date(ms)) !== params.date) return null;
    qs.set('as_of', normAsOf);
  }
  try {
    return await fetchJson<RadarReport>(`/api/radar?${qs.toString()}`, {
      signal: params.signal,
    });
  } catch {
    return null;
  }
}
