import type { LogicalRange } from 'lightweight-charts';
import type { CoreChartHandle } from '../charts/CoreChartPane';

export interface RangeSyncEvent {
  sourcePaneId: string;
  range: LogicalRange | null;
}

type RangeListener = (ev: RangeSyncEvent) => void;
type JumpListener = (unixSec: number) => void;

class PulseSyncBus {
  private rangeListeners = new Map<string, Set<RangeListener>>();
  private jumpListeners = new Map<string, Set<JumpListener>>();
  private handles = new Map<string, CoreChartHandle>();

  emitRange(groupId: string, sourcePaneId: string, range: LogicalRange | null): void {
    const set = this.rangeListeners.get(groupId);
    if (!set || set.size === 0) return;
    const ev: RangeSyncEvent = { sourcePaneId, range };
    for (const fn of set) fn(ev);
  }

  onRange(groupId: string, listener: RangeListener): () => void {
    let set = this.rangeListeners.get(groupId);
    if (!set) {
      set = new Set();
      this.rangeListeners.set(groupId, set);
    }
    set.add(listener);
    return () => {
      set?.delete(listener);
      if (set && set.size === 0) this.rangeListeners.delete(groupId);
    };
  }

  emitJumpToTime(groupId: string, unixSec: number): void {
    const set = this.jumpListeners.get(groupId);
    if (!set || set.size === 0) return;
    for (const fn of set) fn(unixSec);
  }

  onJumpToTime(groupId: string, listener: JumpListener): () => void {
    let set = this.jumpListeners.get(groupId);
    if (!set) {
      set = new Set();
      this.jumpListeners.set(groupId, set);
    }
    set.add(listener);
    return () => {
      set?.delete(listener);
      if (set && set.size === 0) this.jumpListeners.delete(groupId);
    };
  }

  registerPaneHandle(paneId: string, handle: CoreChartHandle | null): void {
    if (handle) this.handles.set(paneId, handle);
    else this.handles.delete(paneId);
  }

  getPaneHandle(paneId: string): CoreChartHandle | null {
    return this.handles.get(paneId) ?? null;
  }

  getRegisteredPaneIds(): string[] {
    return Array.from(this.handles.keys());
  }
}

export const syncBus = new PulseSyncBus();
