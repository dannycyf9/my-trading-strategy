import { invoke } from '@tauri-apps/api/core';

export type PopoutPanelKind = 'chart' | 'flow' | 'ignition' | 'forecast' | 'volatility';

const LOOPBACK_API_RE = /^http:\/\/(?:127\.0\.0\.1|localhost):\d{2,5}$/;
const DEFAULT_TAURI_API_BASE = 'http://127.0.0.1:8765';
const STORAGE_KEY = 'pulse_local_api';

export function isTauriRuntime(): boolean {
  return typeof window !== 'undefined' && '__TAURI_INTERNALS__' in window;
}

function validateLoopbackBase(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim().replace(/\/+$/, '');
  return LOOPBACK_API_RE.test(trimmed) ? trimmed : null;
}

export function getApiBase(): string {
  if (typeof window === 'undefined' || !isTauriRuntime()) {
    // Standard browser mode stays strictly same-origin.
    return '';
  }
  const qsBase = validateLoopbackBase(new URLSearchParams(window.location.search).get('api'));
  if (qsBase) {
    try {
      window.localStorage.setItem(STORAGE_KEY, qsBase);
    } catch {
      // ignore storage failure
    }
    return qsBase;
  }
  try {
    const saved = validateLoopbackBase(window.localStorage.getItem(STORAGE_KEY));
    if (saved) return saved;
  } catch {
    // ignore storage failure
  }
  return DEFAULT_TAURI_API_BASE;
}

export function apiUrl(path: string): string {
  if (!path.startsWith('/')) return path;
  const base = getApiBase();
  return base ? `${base}${path}` : path;
}

export async function openPopoutPanel(opts: {
  panel: PopoutPanelKind;
  title: string;
  ticker: string;
  date: string;
  asOf: string | null;
}): Promise<void> {
  if (isTauriRuntime()) {
    await invoke('open_popout_window', {
      panel: opts.panel,
      title: opts.title,
      ticker: opts.ticker,
      date: opts.date || null,
      asOf: opts.asOf || null,
      apiBase: getApiBase(),
    });
    return;
  }
  const qs = new URLSearchParams({ popout: opts.panel, ticker: opts.ticker });
  if (opts.date) qs.set('date', opts.date);
  if (opts.asOf) qs.set('as_of', opts.asOf);
  window.open(
    `${window.location.pathname}?${qs.toString()}`,
    `pulse_popout_${opts.panel}`,
    'popup=yes,width=560,height=780,resizable=yes'
  );
}
