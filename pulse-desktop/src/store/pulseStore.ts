import { create } from 'zustand';
import {
  READONLY_CAPABILITIES,
  fetchCapabilitiesStrict,
  getPulseView,
  isMockRequested,
  normalizeAsOf,
} from '../api/client';
import type { StreamConnectionState } from '../api/stream';
import type {
  BarTickPayload,
  CandleBar,
  Capabilities,
  FlowPatchPayload,
  GexPatchPayload,
  IgnitionEventPayload,
  OverlayOptions,
  Pane0Metrics,
  PulseViewResponse,
  RadarPatchPayload,
  StatusPatchPayload,
  Timeframe,
} from '../types/pulse';

export interface PaneContextState {
  paneId: string;
  ticker: string;
  date: string;
  autoFollowDate: boolean;
  tf: Timeframe;
  asOf: string | null;
  data: PulseViewResponse | null;
  dataSource: 'v2' | 'mock' | null;
  dataContextKey: string | null;
  requestSeq: number;
  flowRev: number;
  gexRev: number;
  loading: boolean;
  streamStatus: StreamConnectionState;
  lastError: string | null;
  overlayOpts: OverlayOptions;
  pane0Metrics: Pane0Metrics | null;
}

export const DEFAULT_OVERLAY_OPTIONS: OverlayOptions = {
  showVwap: true,
  showMa: true,
  showOr30: true,
  showMagnet: true,
  showFlowPane: true,
  showMicroPane: false,
  showIct: true,
  showRadar: true,
  showText: true,
  gexFullRange: false,
};

export function makePaneContextKey(
  ticker: string,
  date: string,
  tf: Timeframe,
  asOf: string | null
): string {
  return `${ticker}|${date}|${tf}|${normalizeAsOf(asOf) ?? 'LIVE'}`;
}

const paneAbortControllers = new Map<string, AbortController>();
let sessionSyncInFlight = false;

function abortPaneFetch(paneId: string): void {
  const prev = paneAbortControllers.get(paneId);
  if (prev) {
    prev.abort();
    paneAbortControllers.delete(paneId);
  }
}

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

function mergeBar(bars: CandleBar[], next: CandleBar): CandleBar[] {
  if (!bars.length) return [next];
  const last = bars[bars.length - 1];
  if (last.time === next.time) {
    const copy = bars.slice();
    copy[copy.length - 1] = next;
    return copy;
  }
  if (String(next.time) > String(last.time)) {
    return [...bars, next];
  }
  const idx = bars.findIndex((b) => b.time === next.time);
  if (idx >= 0) {
    const copy = bars.slice();
    copy[idx] = next;
    return copy;
  }
  return bars;
}

function canAcceptRealtimePatch(
  cur: PaneContextState | undefined,
  ticker?: string,
  sessionDateEt?: string
): cur is PaneContextState {
  if (!cur) return false;
  if (cur.asOf !== null) return false;
  if (cur.dataSource === 'mock') return false;
  if (cur.data?.is_historical) return false;
  if (ticker !== undefined && cur.ticker !== ticker) return false;
  if (sessionDateEt !== undefined && cur.date !== '' && cur.date !== sessionDateEt) return false;
  return true;
}

interface PulseStoreState {
  capabilities: Capabilities;
  capabilitiesLoaded: boolean;
  panesById: Record<string, PaneContextState>;
  loadCapabilities: () => Promise<void>;
  syncLatestSession: () => Promise<void>;
  ensurePane: (
    paneId: string,
    seed?: Partial<Pick<PaneContextState, 'ticker' | 'date' | 'autoFollowDate' | 'tf' | 'asOf'>>
  ) => void;
  setPaneContext: (
    paneId: string,
    patch: Partial<Pick<PaneContextState, 'ticker' | 'date' | 'autoFollowDate' | 'tf' | 'asOf'>>
  ) => void;
  setAllPanesAsOf: (asOf: string | null) => void;
  toggleOverlay: (paneId: string, key: keyof OverlayOptions) => void;
  setPane0Metrics: (paneId: string, metrics: Pane0Metrics) => void;
  setStreamStatus: (paneId: string, status: StreamConnectionState) => void;
  fetchPaneView: (paneId: string) => Promise<void>;
  applySnapshot: (paneId: string, payload: PulseViewResponse, source?: 'v2' | 'mock') => void;
  applyBarTick: (paneId: string, payload: BarTickPayload) => void;
  applyFlowPatch: (paneId: string, payload: FlowPatchPayload) => void;
  applyGexPatch: (paneId: string, payload: GexPatchPayload) => void;
  applyIgnitionEvent: (paneId: string, payload: IgnitionEventPayload) => void;
  applyRadarPatch: (paneId: string, payload: RadarPatchPayload) => void;
  applyStatusPatch: (paneId: string, payload: StatusPatchPayload) => void;
}

export const usePulseStore = create<PulseStoreState>((set, get) => ({
  capabilities: READONLY_CAPABILITIES,
  capabilitiesLoaded: false,
  panesById: {},

  loadCapabilities: async () => {
    try {
      const caps = await fetchCapabilitiesStrict();
      set({ capabilities: caps, capabilitiesLoaded: true });
    } catch {
      set({ capabilities: READONLY_CAPABILITIES, capabilitiesLoaded: false });
    }
  },

  syncLatestSession: async () => {
    if (isMockRequested() || sessionSyncInFlight) return;
    const allPanes = Object.values(get().panesById);
    const candidates = allPanes.filter(
      (p) => p.asOf === null && (p.autoFollowDate || p.lastError !== null || !p.data)
    );
    if (!candidates.length && get().capabilitiesLoaded) return;

    sessionSyncInFlight = true;
    try {
      const probeTicker = candidates[0]?.ticker ?? 'SPX';
      const { data } = await getPulseView({ ticker: probeTicker, tf: '1d' });
      if (!get().capabilitiesLoaded) {
        void get().loadCapabilities();
      }
      const latestDate = data.session_date_et;
      const latestIsHistorical = Boolean(data.is_historical);
      const snapshot = get().panesById;
      for (const [id, p] of Object.entries(snapshot)) {
        if (p.asOf !== null) continue;
        if (p.autoFollowDate && latestDate && p.date !== latestDate) {
          abortPaneFetch(id);
          set((s) => {
            const cur = s.panesById[id];
            if (!cur || cur.asOf !== null || !cur.autoFollowDate) return s;
            return {
              panesById: {
                ...s.panesById,
                [id]: {
                  ...cur,
                  date: latestDate,
                  autoFollowDate: true,
                  data: null,
                  dataContextKey: null,
                  requestSeq: cur.requestSeq + 1,
                  lastError: null,
                  loading: false,
                },
              },
            };
          });
          void get().fetchPaneView(id);
        } else if (
          p.lastError !== null ||
          !p.data ||
          (p.data.is_historical && !latestIsHistorical)
        ) {
          void get().fetchPaneView(id);
        }
      }
    } catch {
      // Backend offline (e.g. after --auto-exit-close): keep existing view intact silently.
    } finally {
      sessionSyncInFlight = false;
    }
  },

  ensurePane: (paneId, seed) => {
    if (get().panesById[paneId]) return;
    const defaultDate = seed?.date ?? (isMockRequested() ? '2026-12-15' : '');
    const initAsOf = normalizeAsOf(seed?.asOf ?? null);
    const autoFollowDate = seed?.autoFollowDate ?? !seed?.date;
    set((s) => ({
      panesById: {
        ...s.panesById,
        [paneId]: {
          paneId,
          ticker: seed?.ticker ?? 'SPX',
          date: defaultDate,
          autoFollowDate,
          tf: seed?.tf ?? '1m',
          asOf: initAsOf,
          data: null,
          dataSource: null,
          dataContextKey: null,
          requestSeq: 0,
          flowRev: 0,
          gexRev: 0,
          loading: false,
          streamStatus: 'CLOSED',
          lastError: null,
          overlayOpts: { ...DEFAULT_OVERLAY_OPTIONS },
          pane0Metrics: null,
        },
      },
    }));
  },

  setPaneContext: (paneId, patch) => {
    const cur = get().panesById[paneId];
    if (!cur) return;
    const nextTicker = patch.ticker ?? cur.ticker;
    const nextDate = patch.date ?? cur.date;
    const nextAutoFollow =
      'date' in patch ? (patch.autoFollowDate ?? !patch.date) : cur.autoFollowDate;
    const nextTf = patch.tf ?? cur.tf;
    const nextAsOf = 'asOf' in patch ? normalizeAsOf(patch.asOf ?? null) : cur.asOf;
    const changed =
      nextTicker !== cur.ticker ||
      nextDate !== cur.date ||
      nextAutoFollow !== cur.autoFollowDate ||
      nextTf !== cur.tf ||
      nextAsOf !== cur.asOf;

    if (!changed) return;
    abortPaneFetch(paneId);

    set((s) => {
      const latest = s.panesById[paneId];
      if (!latest) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...latest,
            ticker: nextTicker,
            date: nextDate,
            autoFollowDate: nextAutoFollow,
            tf: nextTf,
            asOf: nextAsOf,
            data: null,
            dataContextKey: null,
            requestSeq: latest.requestSeq + 1,
            lastError: null,
            loading: false,
            streamStatus: nextAsOf !== null ? 'CLOSED' : latest.streamStatus,
          },
        },
      };
    });
  },

  setAllPanesAsOf: (asOf) => {
    const nextAsOf = normalizeAsOf(asOf);
    const panes = get().panesById;
    const nextMap: Record<string, PaneContextState> = {};
    let anyChanged = false;
    for (const [id, cur] of Object.entries(panes)) {
      if (cur.asOf === nextAsOf) {
        nextMap[id] = cur;
        continue;
      }
      anyChanged = true;
      abortPaneFetch(id);
      nextMap[id] = {
        ...cur,
        asOf: nextAsOf,
        data: null,
        dataContextKey: null,
        requestSeq: cur.requestSeq + 1,
        lastError: null,
        loading: false,
        streamStatus: nextAsOf !== null ? 'CLOSED' : cur.streamStatus,
      };
    }
    if (anyChanged) set({ panesById: nextMap });
  },

  toggleOverlay: (paneId, key) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!cur) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            overlayOpts: { ...cur.overlayOpts, [key]: !cur.overlayOpts[key] },
          },
        },
      };
    });
  },

  setPane0Metrics: (paneId, metrics) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!cur) return s;
      const prev = cur.pane0Metrics;
      if (
        prev &&
        prev.width === metrics.width &&
        prev.height === metrics.height &&
        prev.plotLeftOffset === metrics.plotLeftOffset &&
        prev.rightScaleWidth === metrics.rightScaleWidth &&
        prev.timeScaleHeight === metrics.timeScaleHeight
      ) {
        return s;
      }
      return {
        panesById: {
          ...s.panesById,
          [paneId]: { ...cur, pane0Metrics: metrics },
        },
      };
    });
  },

  setStreamStatus: (paneId, status) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!cur || cur.streamStatus === status) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: { ...cur, streamStatus: status },
        },
      };
    });
  },

  fetchPaneView: async (paneId) => {
    const cur = get().panesById[paneId];
    if (!cur) return;

    abortPaneFetch(paneId);
    const controller = new AbortController();
    paneAbortControllers.set(paneId, controller);

    const seq = cur.requestSeq + 1;
    const reqTicker = cur.ticker;
    const reqDate = cur.date;
    const reqTf = cur.tf;
    const reqAsOf = cur.asOf;

    set((s) => {
      const latest = s.panesById[paneId];
      if (!latest) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...latest,
            requestSeq: seq,
            loading: true,
            lastError: null,
          },
        },
      };
    });

    try {
      const { data, source } = await getPulseView({
        ticker: reqTicker,
        date: reqDate || undefined,
        tf: reqTf,
        asOf: reqAsOf,
        signal: controller.signal,
      });
      if (paneAbortControllers.get(paneId) === controller) {
        paneAbortControllers.delete(paneId);
      }
      const latest = get().panesById[paneId];
      if (!latest || latest.requestSeq !== seq) return;
      if (data.ticker !== reqTicker) {
        throw new Error(`响应标的不匹配: expected ${reqTicker}, got ${data.ticker}`);
      }
      if (reqDate && data.session_date_et && data.session_date_et !== reqDate) {
        throw new Error(`响应交易日不匹配: expected ${reqDate}, got ${data.session_date_et}`);
      }
      if (reqAsOf && normalizeAsOf(data.causal_cutoff_iso) !== reqAsOf) {
        throw new Error(
          `响应截止时刻不匹配: expected ${reqAsOf}, got ${data.causal_cutoff_iso ?? 'missing'}`
        );
      }
      const resolvedDate = reqDate || data.session_date_et;
      set((s) => {
        const curLatest = s.panesById[paneId];
        if (!curLatest || curLatest.requestSeq !== seq) return s;
        return {
          panesById: {
            ...s.panesById,
            [paneId]: {
              ...curLatest,
              date: resolvedDate,
              data,
              dataSource: source,
              dataContextKey: makePaneContextKey(reqTicker, resolvedDate, reqTf, reqAsOf),
              flowRev: curLatest.flowRev + 1,
              gexRev: curLatest.gexRev + 1,
              loading: false,
              streamStatus: source === 'mock' ? 'MOCK' : curLatest.streamStatus,
              lastError: null,
            },
          },
        };
      });
    } catch (err) {
      if (paneAbortControllers.get(paneId) === controller) {
        paneAbortControllers.delete(paneId);
      }
      if (isAbortError(err)) return;
      const msg = err instanceof Error ? err.message : String(err);
      set((s) => {
        const latest = s.panesById[paneId];
        if (!latest || latest.requestSeq !== seq) return s;
        return {
          panesById: {
            ...s.panesById,
            [paneId]: {
              ...latest,
              data: null,
              dataContextKey: null,
              loading: false,
              lastError: msg,
            },
          },
        };
      });
    }
  },

  applySnapshot: (paneId, payload, source = 'v2') => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!cur) return s;
      // Reject live SSE snapshots when in replay mode or context mismatch
      if (source === 'v2' && cur.asOf !== null) return s;
      if (payload.ticker !== cur.ticker) return s;
      if (cur.date && payload.session_date_et !== cur.date) return s;
      const resolvedDate = cur.date || payload.session_date_et;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            date: resolvedDate,
            data: payload,
            dataSource: source,
            dataContextKey: makePaneContextKey(cur.ticker, resolvedDate, cur.tf, cur.asOf),
            flowRev: cur.flowRev + 1,
            gexRev: cur.gexRev + 1,
            loading: false,
            lastError: null,
          },
        },
      };
    });
  },

  applyBarTick: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur, payload.ticker, payload.session_date_et) || !cur.data) return s;
      const d = cur.data;
      const next: PulseViewResponse = {
        ...d,
        spot: 'spot' in payload ? (payload.spot ?? null) : payload.bar.close,
        generated_at: payload.generated_at ?? d.generated_at,
        bars_1m: payload.tf === '1m' ? mergeBar(d.bars_1m, payload.bar) : d.bars_1m,
        bars_5m: payload.tf === '5m' ? mergeBar(d.bars_5m, payload.bar) : d.bars_5m,
        bars_15m: payload.tf === '15m' ? mergeBar(d.bars_15m, payload.bar) : d.bars_15m,
        bars_1d: payload.tf === '1d' ? mergeBar(d.bars_1d, payload.bar) : d.bars_1d,
      };
      return { panesById: { ...s.panesById, [paneId]: { ...cur, data: next } } };
    });
  },

  applyFlowPatch: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur, payload.ticker, payload.session_date_et) || !cur.data) return s;
      const d = cur.data;
      let flow = d.flow_cum_1m;
      if (payload.flow_cum_1m_tail?.length) {
        const byTime = new Map(flow.map((f) => [f.time, f]));
        for (const f of payload.flow_cum_1m_tail) byTime.set(f.time, f);
        flow = Array.from(byTime.values()).sort((a, b) => a.time - b.time);
      }
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            flowRev: cur.flowRev + 1,
            data: {
              ...d,
              flow_cum_1m: flow,
              flow_summary: 'flow_summary' in payload ? payload.flow_summary : d.flow_summary,
              flow_badge: 'flow_badge' in payload ? payload.flow_badge : d.flow_badge,
            },
          },
        },
      };
    });
  },

  applyGexPatch: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur, payload.ticker, payload.session_date_et) || !cur.data) return s;
      const d = cur.data;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            gexRev: cur.gexRev + 1,
            data: {
              ...d,
              gex_live: 'gex_live' in payload ? payload.gex_live : d.gex_live,
              gex_diag: 'gex_diag' in payload ? payload.gex_diag : d.gex_diag,
              panel_timestamps:
                'as_of' in payload
                  ? {
                      ...d.panel_timestamps,
                      gex: payload.as_of
                        ? { as_of: payload.as_of, status: 'LIVE' }
                        : { as_of: null, status: 'MISSING' },
                    }
                  : d.panel_timestamps,
            },
          },
        },
      };
    });
  },

  applyIgnitionEvent: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur, payload.ticker, payload.session_date_et) || !cur.data) return s;
      const existing = cur.data.ignitions ?? [];
      if (existing.some((e) => e.event_id === payload.event.event_id)) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            data: { ...cur.data, ignitions: [...existing, payload.event] },
          },
        },
      };
    });
  },

  applyRadarPatch: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur, undefined, payload.session_date_et) || !cur.data) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            data: {
              ...cur.data,
              radar: 'radar' in payload ? payload.radar : cur.data.radar,
              panel_timestamps:
                'as_of' in payload
                  ? {
                      ...cur.data.panel_timestamps,
                      radar: payload.as_of
                        ? { as_of: payload.as_of, status: 'LIVE' }
                        : { as_of: null, status: 'MISSING' },
                    }
                  : cur.data.panel_timestamps,
            },
          },
        },
      };
    });
  },

  applyStatusPatch: (paneId, payload) => {
    set((s) => {
      const cur = s.panesById[paneId];
      if (!canAcceptRealtimePatch(cur) || !cur.data) return s;
      return {
        panesById: {
          ...s.panesById,
          [paneId]: {
            ...cur,
            data: {
              ...cur.data,
              ws_status: 'ws_status' in payload ? payload.ws_status : cur.data.ws_status,
              quota_remaining:
                'quota_remaining' in payload ? payload.quota_remaining : cur.data.quota_remaining,
              panel_timestamps: payload.panel_timestamps
                ? { ...cur.data.panel_timestamps, ...payload.panel_timestamps }
                : cur.data.panel_timestamps,
              generated_at: payload.generated_at ?? cur.data.generated_at,
            },
          },
        },
      };
    });
  },
}));
