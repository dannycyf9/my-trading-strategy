import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ApiError, deleteDrawing, getDrawings, isMockRequested, putDrawing } from '../api/client';
import {
  DEFAULT_FIB_LEVELS,
  type DrawingKind,
  type DrawingRecord,
} from '../types/pulse';
import type { DrawingPayload, DrawingPoint } from '../primitives/DrawingToolsPrimitive';

export type ActiveTool = 'select' | DrawingKind;

export interface FailedDrawingOp {
  key: string;
  ticker: string;
  id: string;
  op: 'PUT' | 'DELETE';
  record?: DrawingRecord;
  error: string;
}

function sanitizeLabel(input: string): string {
  return input.replace(/[<>]/g, '').trim().slice(0, 120);
}

function makeId(): string {
  return `drw_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 7)}`;
}

function opKey(ticker: string, id: string): string {
  return `${ticker}|${id}`;
}

function isAbortError(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError');
}

export function useDrawingController(options: {
  ticker: string;
  canWrite: boolean;
  allowMockWrite?: boolean;
  backendOnline?: boolean;
}) {
  const { ticker, canWrite, allowMockWrite = true, backendOnline = false } = options;
  const mockMode = isMockRequested();
  const editable = canWrite || (mockMode && allowMockWrite);

  const [drawings, setDrawings] = useState<DrawingRecord[]>([]);
  const [draft, setDraft] = useState<DrawingRecord | null>(null);
  const [activeTool, setActiveTool] = useState<ActiveTool>('select');
  const [magnetEnabled, setMagnetEnabled] = useState(true);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [hoveredId, setHoveredId] = useState<string | null>(null);
  const [failedOps, setFailedOps] = useState<Record<string, FailedDrawingOp>>({});
  const [loadError, setLoadError] = useState<string | null>(null);
  const [past, setPast] = useState<DrawingRecord[][]>([]);
  const [future, setFuture] = useState<DrawingRecord[][]>([]);

  const saveTimersRef = useRef<Map<string, number>>(new Map());
  const opQueuesRef = useRef<Map<string, Promise<void>>>(new Map());
  // Tracks drawings that have been loaded from server OR whose PUT was actually dispatched on the wire.
  const serverKnownKeysRef = useRef<Set<string>>(new Set());
  const failedOpsRef = useRef<Record<string, FailedDrawingOp>>({});
  failedOpsRef.current = failedOps;

  const setKeyFailed = useCallback((entry: FailedDrawingOp) => {
    setFailedOps((prev) => ({ ...prev, [entry.key]: entry }));
  }, []);

  const clearKeyFailed = useCallback((key: string) => {
    setFailedOps((prev) => {
      if (!(key in prev)) return prev;
      const copy = { ...prev };
      delete copy[key];
      return copy;
    });
  }, []);

  const cancelPendingPut = useCallback((tk: string, id: string) => {
    const key = opKey(tk, id);
    const timer = saveTimersRef.current.get(key);
    if (timer !== undefined) {
      window.clearTimeout(timer);
      saveTimersRef.current.delete(key);
    }
  }, []);

  const enqueueOp = useCallback(
    (tk: string, id: string, op: 'PUT' | 'DELETE', record: DrawingRecord | undefined, task: () => Promise<void>) => {
      const key = opKey(tk, id);
      const prev = opQueuesRef.current.get(key) ?? Promise.resolve();
      const next = prev
        .catch(() => {})
        .then(task)
        .then(() => {
          // Strictly clear ONLY this (ticker, id) failure — never mask other unresolved IDs!
          clearKeyFailed(key);
        })
        .catch((err) => {
          const msg = err instanceof Error ? err.message : String(err);
          setKeyFailed({ key, ticker: tk, id, op, record, error: msg });
        });
      opQueuesRef.current.set(key, next);
      return next;
    },
    [clearKeyFailed, setKeyFailed]
  );

  const dispatchPut = useCallback(
    (rec: DrawingRecord) => {
      if (!canWrite || mockMode) return;
      const key = opKey(rec.ticker, rec.id);
      enqueueOp(rec.ticker, rec.id, 'PUT', rec, async () => {
        // Mark known before wire call so a concurrent delete while PUT is in flight queues a DELETE after it.
        serverKnownKeysRef.current.add(key);
        await putDrawing(rec);
      });
    },
    [canWrite, mockMode, enqueueOp]
  );

  const schedulePersistPut = useCallback(
    (rec: DrawingRecord) => {
      if (!canWrite || mockMode) return;
      const key = opKey(rec.ticker, rec.id);
      cancelPendingPut(rec.ticker, rec.id);
      const timerId = window.setTimeout(() => {
        saveTimersRef.current.delete(key);
        dispatchPut(rec);
      }, 180);
      saveTimersRef.current.set(key, timerId);
    },
    [canWrite, mockMode, cancelPendingPut, dispatchPut]
  );

  const schedulePersistDelete = useCallback(
    (tk: string, id: string) => {
      const key = opKey(tk, id);
      cancelPendingPut(tk, id);
      if (!canWrite || mockMode) return;
      // If the drawing was never loaded from server AND its debounced PUT never dispatched, skip wire DELETE (prevents 404 false alarm).
      if (!serverKnownKeysRef.current.has(key)) {
        clearKeyFailed(key);
        return;
      }
      enqueueOp(tk, id, 'DELETE', undefined, async () => {
        try {
          await deleteDrawing(id, tk);
          serverKnownKeysRef.current.delete(key);
        } catch (err) {
          if (err instanceof ApiError && err.status === 404) {
            // Confirmed absent on server: treat delete as converged, never raise false alarm.
            serverKnownKeysRef.current.delete(key);
            return;
          }
          throw err;
        }
      });
    },
    [canWrite, mockMode, cancelPendingPut, clearKeyFailed, enqueueOp]
  );

  const syncSnapshotDiff = useCallback(
    (prevList: DrawingRecord[], nextList: DrawingRecord[]) => {
      if (!canWrite || mockMode) return;
      const prevMap = new Map(prevList.map((d) => [d.id, d]));
      const nextMap = new Map(nextList.map((d) => [d.id, d]));
      for (const [id, oldRec] of prevMap) {
        if (!nextMap.has(id)) {
          schedulePersistDelete(oldRec.ticker, id);
        }
      }
      for (const [id, newRec] of nextMap) {
        const oldRec = prevMap.get(id);
        if (!oldRec || JSON.stringify(oldRec) !== JSON.stringify(newRec)) {
          cancelPendingPut(newRec.ticker, id);
          dispatchPut(newRec);
        }
      }
    },
    [canWrite, mockMode, schedulePersistDelete, cancelPendingPut, dispatchPut]
  );

  const retryFailedOps = useCallback(async () => {
    if (!canWrite || mockMode) return;
    const entries = Object.values(failedOpsRef.current).filter((e) => e.ticker === ticker);
    if (!entries.length) return;
    const waits: Promise<void>[] = [];
    for (const entry of entries) {
      if (entry.op === 'PUT' && entry.record) {
        const rec = entry.record;
        waits.push(
          enqueueOp(rec.ticker, rec.id, 'PUT', rec, async () => {
            serverKnownKeysRef.current.add(entry.key);
            await putDrawing(rec);
          })
        );
      } else if (entry.op === 'DELETE') {
        waits.push(
          enqueueOp(entry.ticker, entry.id, 'DELETE', undefined, async () => {
            try {
              await deleteDrawing(entry.id, entry.ticker);
              serverKnownKeysRef.current.delete(entry.key);
            } catch (err) {
              if (err instanceof ApiError && err.status === 404) {
                serverKnownKeysRef.current.delete(entry.key);
                return;
              }
              throw err;
            }
          })
        );
      }
    }
    await Promise.all(waits);
  }, [canWrite, mockMode, ticker, enqueueOp]);

  const rollbackToServer = useCallback(async () => {
    if (mockMode) return;
    // Cancel pending debounced PUTs for current ticker before pulling authoritative state.
    for (const [key, timer] of Array.from(saveTimersRef.current.entries())) {
      if (key.startsWith(`${ticker}|`)) {
        window.clearTimeout(timer);
        saveTimersRef.current.delete(key);
      }
    }
    try {
      const res = await getDrawings(ticker);
      const list = Array.isArray(res.drawings) ? res.drawings : [];
      for (const key of Array.from(serverKnownKeysRef.current)) {
        if (key.startsWith(`${ticker}|`)) serverKnownKeysRef.current.delete(key);
      }
      for (const d of list) serverKnownKeysRef.current.add(opKey(d.ticker || ticker, d.id));
      setDrawings(list);
      setSelectedId(null);
      setPast([]);
      setFuture([]);
      setLoadError(null);
      setFailedOps((prev) => {
        const next: Record<string, FailedDrawingOp> = {};
        for (const [k, v] of Object.entries(prev)) {
          if (v.ticker !== ticker) next[k] = v;
        }
        return next;
      });
    } catch (err) {
      setLoadError(`回滚读取失败: ${err instanceof Error ? err.message : String(err)}`);
    }
  }, [ticker, mockMode]);

  // Automatic retry when browser returns online
  useEffect(() => {
    const onOnline = () => {
      void retryFailedOps();
    };
    window.addEventListener('online', onOnline);
    return () => window.removeEventListener('online', onOnline);
  }, [retryFailedOps]);

  // Auto-clear drawing load error once backend comes back online (e.g. 06:26 PT launchd restart)
  useEffect(() => {
    if (backendOnline && loadError && !mockMode) {
      void rollbackToServer();
    }
  }, [backendOnline, loadError, mockMode, rollbackToServer]);

  // Load drawings when ticker changes
  useEffect(() => {
    setDraft(null);
    setSelectedId(null);
    setPast([]);
    setFuture([]);
    setLoadError(null);
    if (mockMode) {
      setDrawings([]);
      return;
    }
    const controller = new AbortController();
    getDrawings(ticker, controller.signal)
      .then((res) => {
        const list = Array.isArray(res.drawings) ? res.drawings : [];
        for (const key of Array.from(serverKnownKeysRef.current)) {
          if (key.startsWith(`${ticker}|`)) serverKnownKeysRef.current.delete(key);
        }
        for (const d of list) serverKnownKeysRef.current.add(opKey(d.ticker || ticker, d.id));
        setDrawings(list);
      })
      .catch((err) => {
        if (isAbortError(err)) return;
        setDrawings([]);
        setLoadError(`画线读取失败: ${err instanceof Error ? err.message : String(err)}`);
      });
    return () => {
      controller.abort();
    };
  }, [ticker, mockMode]);

  const commit = useCallback((next: DrawingRecord[]) => {
    setDrawings((prev) => {
      setPast((p) => [...p.slice(-39), prev]);
      setFuture([]);
      return next;
    });
  }, []);

  const addDrawing = useCallback(
    (kind: DrawingKind, points: DrawingPoint[], extra?: Partial<DrawingPayload>): DrawingRecord | null => {
      if (!editable || !points.length) return null;
      const payload: DrawingPayload = {
        points,
        color: kind === 'fib_retracement' ? '#60a5fa' : kind === 'price_range' ? '#34d399' : '#93c5fd',
        ...extra,
      };
      if (kind === 'fib_retracement') {
        payload.levels = payload.levels?.length ? payload.levels : [...DEFAULT_FIB_LEVELS];
        payload.hidden_levels = payload.hidden_levels ?? [];
      }
      if (payload.label) payload.label = sanitizeLabel(payload.label);
      const rec: DrawingRecord = {
        id: makeId(),
        ticker,
        kind,
        payload: payload as Record<string, unknown>,
      };
      commit([...drawings, rec]);
      setSelectedId(rec.id);
      schedulePersistPut(rec);
      return rec;
    },
    [editable, ticker, drawings, commit, schedulePersistPut]
  );

  const updateDrawingPoints = useCallback(
    (id: string, points: DrawingPoint[], persist = true) => {
      if (!editable) return;
      setDrawings((prev) =>
        prev.map((d) => {
          if (d.id !== id) return d;
          const updated: DrawingRecord = { ...d, payload: { ...d.payload, points } };
          if (persist) schedulePersistPut(updated);
          return updated;
        })
      );
    },
    [editable, schedulePersistPut]
  );

  const toggleFibLevel = useCallback(
    (id: string, level: number) => {
      if (!editable) return;
      setDrawings((prev) => {
        const next = prev.map((d) => {
          if (d.id !== id || d.kind !== 'fib_retracement') return d;
          const p = d.payload as DrawingPayload;
          const hidden = new Set(p.hidden_levels ?? []);
          if (hidden.has(level)) hidden.delete(level);
          else hidden.add(level);
          const updated: DrawingRecord = {
            ...d,
            payload: { ...d.payload, hidden_levels: Array.from(hidden).sort((a, b) => a - b) },
          };
          schedulePersistPut(updated);
          return updated;
        });
        setPast((h) => [...h.slice(-39), prev]);
        setFuture([]);
        return next;
      });
    },
    [editable, schedulePersistPut]
  );

  const removeDrawingById = useCallback(
    (targetId: string) => {
      if (!editable || !targetId) return;
      const target = drawings.find((d) => d.id === targetId);
      commit(drawings.filter((d) => d.id !== targetId));
      setSelectedId((cur) => (cur === targetId ? null : cur));
      schedulePersistDelete(target?.ticker ?? ticker, targetId);
    },
    [editable, drawings, commit, schedulePersistDelete, ticker]
  );

  const removeSelected = useCallback(() => {
    if (!selectedId) return;
    removeDrawingById(selectedId);
  }, [selectedId, removeDrawingById]);

  const undo = useCallback(() => {
    if (!editable || !past.length) return;
    const prev = past[past.length - 1];
    setPast((p) => p.slice(0, -1));
    setFuture((f) => [drawings, ...f.slice(0, 39)]);
    setDrawings(prev);
    syncSnapshotDiff(drawings, prev);
  }, [editable, past, drawings, syncSnapshotDiff]);

  const redo = useCallback(() => {
    if (!editable || !future.length) return;
    const next = future[0];
    setFuture((f) => f.slice(1));
    setPast((p) => [...p.slice(-39), drawings]);
    setDrawings(next);
    syncSnapshotDiff(drawings, next);
  }, [editable, future, drawings, syncSnapshotDiff]);

  // Keyboard shortcuts
  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      const tag = (ev.target as HTMLElement | null)?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (ev.key === 'Escape') {
        setDraft(null);
        setActiveTool('select');
        return;
      }
      if (!editable) return;
      if ((ev.key === 'Delete' || ev.key === 'Backspace') && selectedId) {
        ev.preventDefault();
        removeSelected();
      } else if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === 'z') {
        ev.preventDefault();
        if (ev.shiftKey) redo();
        else undo();
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [editable, selectedId, removeSelected, undo, redo]);

  useEffect(() => {
    return () => {
      for (const id of saveTimersRef.current.values()) window.clearTimeout(id);
      saveTimersRef.current.clear();
    };
  }, []);

  const selectedDrawing = drawings.find((d) => d.id === selectedId) ?? null;
  const failedOpsList = useMemo(
    () => Object.values(failedOps).filter((op) => op.ticker === ticker),
    [failedOps, ticker]
  );
  const writeError = useMemo(() => {
    if (loadError) return loadError;
    if (!failedOpsList.length) return null;
    const details = failedOpsList.map((e) => `${e.id}:${e.op}(${e.error})`).join('；');
    return `画线未同步 (${failedOpsList.length} 项): ${details}`;
  }, [loadError, failedOpsList]);

  return {
    drawings,
    draft,
    setDraft,
    activeTool,
    setActiveTool,
    magnetEnabled,
    setMagnetEnabled,
    selectedId,
    setSelectedId,
    selectedDrawing,
    hoveredId,
    setHoveredId,
    editable,
    writeError,
    failedOps: failedOpsList,
    retryFailedOps,
    rollbackToServer,
    canUndo: past.length > 0,
    canRedo: future.length > 0,
    addDrawing,
    updateDrawingPoints,
    toggleFibLevel,
    removeDrawingById,
    removeSelected,
    undo,
    redo,
  };
}
