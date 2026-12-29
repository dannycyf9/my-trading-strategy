import { useEffect, useRef, useState } from 'react';
import type { StreamConnectionState } from '../api/stream';
import type { CandleBar, PanelStatus, PanelTimestamp } from '../types/pulse';
import { formatEtTime } from '../utils/indicators';

export interface GlobalReplayBarProps {
  sessionKey: string;
  sessionDateEt?: string;
  bars1m: readonly CandleBar[];
  asOf: string | null;
  radarCursorTime: number | null;
  panelTimestamps?: Record<string, PanelTimestamp>;
  streamStatus: StreamConnectionState;
  isHistorical?: boolean;
  mode?: string;
  dataSource?: 'v2' | 'mock' | null;
  causalCutoffIso?: string | null;
  serverNowIso?: string | null;
  onSetAsOf: (iso: string | null) => void;
}

const STATUS_CLS: Record<PanelStatus, string> = {
  LIVE: 'ok',
  DELAYED: 'warn',
  HISTORICAL: '',
  STALE: 'err',
  MISSING: 'err',
};

const PANEL_NAMES: Record<string, string> = {
  bars: 'K线',
  flow: 'Flow',
  gex: 'GEX',
  radar: 'Radar',
  ignition: '点火',
  forecast: '预测',
};

function parseIsoSec(raw?: string | null): number | null {
  if (!raw) return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? Math.floor(ms / 1000) : null;
}

function getEtSessionOpenSec(dateStr?: string): number | null {
  if (!dateStr || !/^\d{4}-\d{2}-\d{2}$/.test(dateStr)) return null;
  const probeUtc = Date.UTC(
    Number(dateStr.slice(0, 4)),
    Number(dateStr.slice(5, 7)) - 1,
    Number(dateStr.slice(8, 10)),
    14,
    30
  );
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    timeZoneName: 'shortOffset',
  }).formatToParts(new Date(probeUtc));
  const tz = parts.find((p) => p.type === 'timeZoneName')?.value ?? 'GMT-5';
  const m = tz.match(/GMT([+-])(\d{1,2})(?::(\d{2}))?/);
  const offMin = m ? (m[1] === '-' ? -1 : 1) * (Number(m[2]) * 60 + Number(m[3] ?? '0')) : -300;
  return (
    Math.floor(
      (Date.UTC(
        Number(dateStr.slice(0, 4)),
        Number(dateStr.slice(5, 7)) - 1,
        Number(dateStr.slice(8, 10)),
        9,
        30
      ) -
        offMin * 60_000) /
        1000
    )
  );
}

export function GlobalReplayBar({
  sessionKey,
  sessionDateEt,
  bars1m,
  asOf,
  radarCursorTime,
  panelTimestamps,
  streamStatus,
  isHistorical = false,
  mode,
  dataSource,
  causalCutoffIso,
  serverNowIso,
  onSetAsOf,
}: GlobalReplayBarProps) {
  const boundsRef = useRef<{
    sessionKey: string;
    minSec: number | null;
    maxSec: number | null;
    serverNowSec: number | null;
  } | null>(null);

  const numericBars = bars1m.filter((b): b is CandleBar & { time: number } => typeof b.time === 'number');
  const firstSec = numericBars.length ? numericBars[0].time : null;
  // Bar label is bar start time; completed close is start + 60s.
  const lastCloseSec = numericBars.length ? numericBars[numericBars.length - 1].time + 60 : null;
  const asOfSec = parseIsoSec(asOf);
  const serverCutoffSec = parseIsoSec(causalCutoffIso);
  const serverNowSec = parseIsoSec(serverNowIso);
  const sessionOpenSec = getEtSessionOpenSec(sessionDateEt);

  // R5: Preserve untruncated credible bounds per session; NEVER invent asOfSec + 3600 past serverNow!
  if (!boundsRef.current || boundsRef.current.sessionKey !== sessionKey) {
    boundsRef.current = {
      sessionKey,
      minSec: firstSec ?? sessionOpenSec ?? asOfSec ?? serverCutoffSec,
      maxSec: null,
      serverNowSec: serverNowSec,
    };
  }
  const b = boundsRef.current;
  if (serverNowSec !== null) {
    b.serverNowSec = b.serverNowSec === null ? serverNowSec : Math.max(b.serverNowSec, serverNowSec);
  }
  if (firstSec !== null) {
    b.minSec = b.minSec === null ? firstSec : Math.min(b.minSec, firstSec);
  } else if (b.minSec === null && sessionOpenSec !== null) {
    b.minSec = sessionOpenSec;
  }
  for (const cand of [lastCloseSec, !asOf ? serverCutoffSec : null, b.serverNowSec]) {
    if (cand !== null) {
      b.maxSec = b.maxSec === null ? cand : Math.max(b.maxSec, cand);
    }
  }
  if (asOfSec !== null && b.minSec !== null && asOfSec < b.minSec) {
    b.minSec = asOfSec;
  }
  if (asOfSec !== null && b.maxSec !== null && asOfSec > b.maxSec) {
    // Only raise credibleMax up to serverNowSec when known; never exceed authoritative server clock.
    b.maxSec = b.serverNowSec !== null ? Math.min(asOfSec, b.serverNowSec) : asOfSec;
  } else if (b.maxSec === null && asOfSec !== null) {
    b.maxSec = b.serverNowSec !== null ? Math.min(asOfSec, b.serverNowSec) : asOfSec;
  }

  useEffect(() => {
    if (boundsRef.current && boundsRef.current.sessionKey !== sessionKey) {
      boundsRef.current = null;
    }
  }, [sessionKey]);

  const [dragSec, setDragSec] = useState<number | null>(null);
  const debounceTimerRef = useRef<number | null>(null);

  useEffect(() => {
    setDragSec(null);
    if (debounceTimerRef.current !== null) {
      window.clearTimeout(debounceTimerRef.current);
      debounceTimerRef.current = null;
    }
  }, [sessionKey, asOf]);

  useEffect(() => {
    return () => {
      if (debounceTimerRef.current !== null) {
        window.clearTimeout(debounceTimerRef.current);
        debounceTimerRef.current = null;
      }
    };
  }, []);

  const isReplay = Boolean(asOf);
  const isRadarHover = !isReplay && radarCursorTime !== null;
  const isDisconnected = streamStatus === 'RECONNECTING';

  const rangeMin = b.minSec ?? asOfSec;
  // Cap credibleMax at known serverNowSec so forward buttons NEVER trigger preventable HTTP 400!
  const rawMax = b.maxSec ?? lastCloseSec ?? asOfSec;
  const credibleMax =
    rawMax !== null && b.serverNowSec !== null ? Math.min(rawMax, b.serverNowSec) : rawMax;

  const displaySec = dragSec ?? asOfSec;
  const canStepBack = asOfSec !== null && rangeMin !== null && asOfSec > rangeMin;
  const canStepFwd = asOfSec !== null && credibleMax !== null && asOfSec < credibleMax;

  const clearDebounce = () => {
    if (debounceTimerRef.current !== null) {
      window.clearTimeout(debounceTimerRef.current);
      debounceTimerRef.current = null;
    }
  };

  const commitSec = (targetSec: number) => {
    clearDebounce();
    let next = targetSec;
    if (rangeMin !== null) next = Math.max(rangeMin, next);
    if (credibleMax !== null) next = Math.min(credibleMax, next);
    if (asOfSec !== null && next === asOfSec) return;
    onSetAsOf(new Date(next * 1000).toISOString().replace('.000Z', 'Z'));
  };

  const stepTo = (deltaSec: number) => {
    clearDebounce();
    setDragSec(null);
    const base = asOfSec ?? credibleMax;
    if (base === null) return;
    let next = base + deltaSec;
    if (rangeMin !== null) next = Math.max(rangeMin, next);
    if (credibleMax !== null) next = Math.min(credibleMax, next);
    if (deltaSec > 0 && next <= base) return;
    if (deltaSec < 0 && next >= base) return;
    onSetAsOf(new Date(next * 1000).toISOString().replace('.000Z', 'Z'));
  };

  const enterReplay = () => {
    clearDebounce();
    setDragSec(null);
    const anchorEnd = credibleMax ?? lastCloseSec;
    if (anchorEnd === null) return;
    const minVal = rangeMin ?? anchorEnd;
    const start = Math.max(minVal, anchorEnd - 1800);
    onSetAsOf(new Date(start * 1000).toISOString().replace('.000Z', 'Z'));
  };

  const barsStatus = panelTimestamps?.bars?.status;
  let modeBadge: { text: string; cls: string };
  if (isReplay) {
    modeBadge = {
      text: `统一因果回放 ${displaySec !== null ? formatEtTime(displaySec, true) : ''}`,
      cls: 'warn',
    };
  } else if (dataSource === 'mock') {
    modeBadge = { text: 'MOCK 合成基线', cls: 'warn' };
  } else if (isRadarHover) {
    modeBadge = {
      text: `仅 Radar 回看 ${formatEtTime(radarCursorTime!, true)} · 其余面板仍为最新`,
      cls: 'warn',
    };
  } else if (isHistorical || mode === 'HISTORICAL') {
    modeBadge = { text: 'HISTORICAL 历史', cls: '' };
  } else if (mode === 'LIVE' && streamStatus === 'OPEN' && barsStatus === 'LIVE') {
    modeBadge = { text: 'LIVE 实时', cls: 'ok' };
  } else if (dataSource === 'v2') {
    modeBadge = { text: `v2 已加载 · ${barsStatus ?? 'WAITING'}`, cls: barsStatus === 'STALE' ? 'err' : 'warn' };
  } else {
    modeBadge = { text: '加载中', cls: '' };
  }

  return (
    <div className="pd-replay-bar" data-testid="global-replay-bar">
      <div className="pd-group pd-replay-controls">
        <span className={`pd-pill ${modeBadge.cls}`} data-testid="replay-mode-badge">
          {modeBadge.text}
        </span>

        {!isReplay ? (
          <button
            type="button"
            className="pd-btn"
            data-testid="enter-replay-btn"
            disabled={credibleMax === null}
            onClick={enterReplay}
          >
            统一因果回放
          </button>
        ) : (
          <div className="pd-group pd-replay-scrub">
            <button
              type="button"
              className="pd-btn"
              data-testid="replay-step-m5"
              disabled={!canStepBack}
              onClick={() => stepTo(-300)}
            >
              -5m
            </button>
            <button
              type="button"
              className="pd-btn"
              data-testid="replay-step-m1"
              disabled={!canStepBack}
              onClick={() => stepTo(-60)}
            >
              -1m
            </button>
            {rangeMin !== null && credibleMax !== null && displaySec !== null && credibleMax > rangeMin && (
              <input
                type="range"
                className="pd-replay-slider"
                data-testid="replay-slider"
                min={rangeMin}
                max={credibleMax}
                step={60}
                value={Math.max(rangeMin, Math.min(credibleMax, displaySec))}
                onChange={(e) => {
                  const raw = Number(e.target.value);
                  const clamped = Math.max(rangeMin, Math.min(credibleMax, raw));
                  setDragSec(clamped);
                  clearDebounce();
                  debounceTimerRef.current = window.setTimeout(() => {
                    debounceTimerRef.current = null;
                    commitSec(clamped);
                  }, 180);
                }}
                onPointerUp={() => {
                  if (dragSec !== null) {
                    const target = dragSec;
                    setDragSec(null);
                    commitSec(target);
                  }
                }}
                onMouseUp={() => {
                  if (dragSec !== null) {
                    const target = dragSec;
                    setDragSec(null);
                    commitSec(target);
                  }
                }}
                onTouchEnd={() => {
                  if (dragSec !== null) {
                    const target = dragSec;
                    setDragSec(null);
                    commitSec(target);
                  }
                }}
                onKeyUp={() => {
                  if (dragSec !== null) {
                    const target = dragSec;
                    setDragSec(null);
                    commitSec(target);
                  }
                }}
              />
            )}
            <button
              type="button"
              className="pd-btn"
              data-testid="replay-step-p1"
              disabled={!canStepFwd}
              onClick={() => stepTo(60)}
            >
              +1m
            </button>
            <button
              type="button"
              className="pd-btn"
              data-testid="replay-step-p5"
              disabled={!canStepFwd}
              onClick={() => stepTo(300)}
            >
              +5m
            </button>
            <button
              type="button"
              className="pd-btn active"
              data-testid="exit-replay-btn"
              onClick={() => {
                clearDebounce();
                setDragSec(null);
                onSetAsOf(null);
              }}
            >
              切回实时
            </button>
          </div>
        )}
      </div>

      <div className="pd-group">
        {panelTimestamps &&
          Object.entries(panelTimestamps).map(([k, ts]) => {
            const label = PANEL_NAMES[k] ?? k;
            const timeStr = ts.as_of ? formatEtTime(Math.floor(Date.parse(ts.as_of) / 1000), false) : '--';
            return (
              <span key={k} className={`pd-pill ${STATUS_CLS[ts.status] ?? ''}`} data-testid={`panel-ts-${k}`}>
                {label} {timeStr} · {ts.status}
              </span>
            );
          })}
        {isDisconnected && (
          <span className="pd-pill err" data-testid="disconnect-warning">
            断流重连中 · 持仓请人工核查
          </span>
        )}
      </div>
    </div>
  );
}
