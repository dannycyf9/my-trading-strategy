import { useEffect, useState } from 'react';
import { isMockRequested, normalizeAsOf } from './api/client';
import type { PopoutPanelKind } from './api/runtime';
import { DesktopWorkspace } from './layout/DesktopWorkspace';
import { PopoutShell } from './layout/PopoutShell';
import { MobileShell } from './mobile/MobileShell';
import { usePulseStore } from './store/pulseStore';

const POPOUT_KINDS: readonly PopoutPanelKind[] = ['chart', 'flow', 'ignition', 'forecast', 'volatility'];

function getPopoutParams(): { panel: PopoutPanelKind; ticker: string; date: string; asOf: string | null } | null {
  if (typeof window === 'undefined') return null;
  const qs = new URLSearchParams(window.location.search);
  const rawPanel = qs.get('popout');
  if (!rawPanel || !POPOUT_KINDS.includes(rawPanel as PopoutPanelKind)) return null;
  const rawTicker = (qs.get('ticker') || 'SPX').toUpperCase();
  const ticker = /^[A-Z]{1,6}$/.test(rawTicker) ? rawTicker : 'SPX';
  const rawDate = qs.get('date') || '';
  const date = /^\d{4}-\d{2}-\d{2}$/.test(rawDate) ? rawDate : '';
  const asOf = normalizeAsOf(qs.get('as_of'));
  return { panel: rawPanel as PopoutPanelKind, ticker, date, asOf };
}

function getViewOverride(): 'mobile' | 'desktop' | null {
  if (typeof window === 'undefined') return null;
  const v = new URLSearchParams(window.location.search).get('view');
  if (v === 'mobile' || v === 'desktop') return v;
  return null;
}

export function App() {
  const loadCapabilities = usePulseStore((s) => s.loadCapabilities);
  const syncLatestSession = usePulseStore((s) => s.syncLatestSession);
  const [popout] = useState(() => getPopoutParams());
  const [override, setOverride] = useState<'mobile' | 'desktop' | null>(() => getViewOverride());
  const [isNarrow, setIsNarrow] = useState<boolean>(() =>
    typeof window !== 'undefined' ? window.matchMedia('(max-width: 767px)').matches : false
  );

  useEffect(() => {
    void loadCapabilities();
  }, [loadCapabilities]);

  // Always-on session watcher: silently probes the backend for day rollovers,
  // offline-to-online restarts (06:26 PT launchd), and HISTORICAL -> LIVE transitions.
  useEffect(() => {
    if (isMockRequested()) return;
    let lastWakeAt = Date.now();
    const wakeCheck = () => {
      const now = Date.now();
      if (now - lastWakeAt < 5_000) return;
      lastWakeAt = now;
      void syncLatestSession();
    };
    const timer = window.setInterval(() => {
      lastWakeAt = Date.now();
      void syncLatestSession();
    }, 30_000);
    const onVisibility = () => {
      if (document.visibilityState === 'visible') wakeCheck();
    };
    document.addEventListener('visibilitychange', onVisibility);
    window.addEventListener('focus', wakeCheck);
    window.addEventListener('online', wakeCheck);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisibility);
      window.removeEventListener('focus', wakeCheck);
      window.removeEventListener('online', wakeCheck);
    };
  }, [syncLatestSession]);

  useEffect(() => {
    const mq = window.matchMedia('(max-width: 767px)');
    const onChange = (ev: MediaQueryListEvent) => setIsNarrow(ev.matches);
    setIsNarrow(mq.matches);
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

  if (popout) {
    return (
      <PopoutShell
        panel={popout.panel}
        ticker={popout.ticker}
        date={popout.date}
        asOf={popout.asOf}
      />
    );
  }

  const mode: 'mobile' | 'desktop' = override ?? (isNarrow ? 'mobile' : 'desktop');

  if (mode === 'mobile') {
    return (
      <MobileShell
        onSwitchView={override === 'mobile' && !isNarrow ? (next) => setOverride(next) : undefined}
      />
    );
  }
  return <DesktopWorkspace onSwitchView={(next) => setOverride(next)} />;
}
