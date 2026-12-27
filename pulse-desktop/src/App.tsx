import { useEffect, useState } from 'react';
import { DesktopWorkspace } from './layout/DesktopWorkspace';
import { MobileShell } from './mobile/MobileShell';
import { usePulseStore } from './store/pulseStore';

function getViewOverride(): 'mobile' | 'desktop' | null {
  if (typeof window === 'undefined') return null;
  const v = new URLSearchParams(window.location.search).get('view');
  if (v === 'mobile' || v === 'desktop') return v;
  return null;
}

export function App() {
  const loadCapabilities = usePulseStore((s) => s.loadCapabilities);
  const [override, setOverride] = useState<'mobile' | 'desktop' | null>(() => getViewOverride());
  const [isNarrow, setIsNarrow] = useState<boolean>(() =>
    typeof window !== 'undefined' ? window.matchMedia('(max-width: 767px)').matches : false
  );

  useEffect(() => {
    void loadCapabilities();
  }, [loadCapabilities]);

  useEffect(() => {
    const mq = window.matchMedia('(max-width: 767px)');
    const onChange = (ev: MediaQueryListEvent) => setIsNarrow(ev.matches);
    setIsNarrow(mq.matches);
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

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
