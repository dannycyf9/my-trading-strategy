import { apiUrl } from './runtime';
import type {
  BarTickPayload,
  FlowPatchPayload,
  GexPatchPayload,
  IgnitionEventPayload,
  PulseViewResponse,
  RadarPatchPayload,
  StatusPatchPayload,
  StreamEventName,
  Timeframe,
} from '../types/pulse';

export type StreamConnectionState = 'CONNECTING' | 'OPEN' | 'RECONNECTING' | 'CLOSED' | 'MOCK';

export interface StreamHandlers {
  onState?: (state: StreamConnectionState) => void;
  onSnapshot?: (payload: PulseViewResponse) => void;
  onBarTick?: (payload: BarTickPayload) => void;
  onFlowPatch?: (payload: FlowPatchPayload) => void;
  onGexPatch?: (payload: GexPatchPayload) => void;
  onIgnitionEvent?: (payload: IgnitionEventPayload) => void;
  onRadarPatch?: (payload: RadarPatchPayload) => void;
  onStatusPatch?: (payload: StatusPatchPayload) => void;
}

interface TopicEntry {
  key: string;
  es: EventSource | null;
  subscribers: Set<StreamHandlers>;
  retryCount: number;
  retryTimer: number | null;
  closed: boolean;
  url: string;
}

// Multiplexes EventSource connections per (ticker, date, tf, throttle_ms).
class PulseStreamManager {
  private topics = new Map<string, TopicEntry>();

  subscribe(
    params: { ticker: string; date: string; tf: Timeframe; throttleMs?: number },
    handlers: StreamHandlers
  ): () => void {
    const throttle = Math.min(2000, Math.max(100, params.throttleMs ?? 250));
    const key = `${params.ticker.toUpperCase()}|${params.date}|${params.tf}|${throttle}`;
    let entry = this.topics.get(key);
    if (!entry) {
      const qs = new URLSearchParams({
        ticker: params.ticker.toUpperCase(),
        date: params.date,
        tf: params.tf,
        throttle_ms: String(throttle),
      });
      entry = {
        key,
        es: null,
        subscribers: new Set(),
        retryCount: 0,
        retryTimer: null,
        closed: false,
        url: apiUrl(`/api/v2/stream?${qs.toString()}`),
      };
      this.topics.set(key, entry);
      this.open(entry);
    }
    entry.subscribers.add(handlers);
    return () => {
      const cur = this.topics.get(key);
      if (!cur) return;
      cur.subscribers.delete(handlers);
      if (cur.subscribers.size === 0) {
        cur.closed = true;
        if (cur.retryTimer !== null) window.clearTimeout(cur.retryTimer);
        cur.es?.close();
        this.topics.delete(key);
      }
    };
  }

  private emitState(entry: TopicEntry, state: StreamConnectionState): void {
    for (const sub of entry.subscribers) sub.onState?.(state);
  }

  private bind<T>(entry: TopicEntry, es: EventSource, event: StreamEventName, dispatch: (s: StreamHandlers, data: T) => void): void {
    es.addEventListener(event, (ev) => {
      let data: T;
      try {
        data = JSON.parse((ev as MessageEvent).data) as T;
      } catch {
        return;
      }
      for (const sub of entry.subscribers) dispatch(sub, data);
    });
  }

  private open(entry: TopicEntry): void {
    if (entry.closed || typeof EventSource === 'undefined') return;
    this.emitState(entry, entry.retryCount === 0 ? 'CONNECTING' : 'RECONNECTING');
    const es = new EventSource(entry.url);
    entry.es = es;

    es.onopen = () => {
      entry.retryCount = 0;
      this.emitState(entry, 'OPEN');
    };

    this.bind<PulseViewResponse>(entry, es, 'snapshot', (s, d) => s.onSnapshot?.(d));
    this.bind<BarTickPayload>(entry, es, 'bar_tick', (s, d) => s.onBarTick?.(d));
    this.bind<FlowPatchPayload>(entry, es, 'flow_patch', (s, d) => s.onFlowPatch?.(d));
    this.bind<GexPatchPayload>(entry, es, 'gex_patch', (s, d) => s.onGexPatch?.(d));
    this.bind<IgnitionEventPayload>(entry, es, 'ignition_event', (s, d) => s.onIgnitionEvent?.(d));
    this.bind<RadarPatchPayload>(entry, es, 'radar_patch', (s, d) => s.onRadarPatch?.(d));
    this.bind<StatusPatchPayload>(entry, es, 'status_patch', (s, d) => s.onStatusPatch?.(d));

    es.onerror = () => {
      es.close();
      if (entry.closed) return;
      this.emitState(entry, 'RECONNECTING');
      const delayMs = Math.min(15_000, 1000 * 2 ** Math.min(entry.retryCount, 4));
      entry.retryCount += 1;
      entry.retryTimer = window.setTimeout(() => this.open(entry), delayMs);
    };
  }
}

export const pulseStreamManager = new PulseStreamManager();
