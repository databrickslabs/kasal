import { create } from 'zustand';
import { Trace } from '../types/execution/trace';
import { createRunActions, createSetterActions, createTraceActions } from './runStatusActions';
import { listenForJobCreated } from './runStatusEvents';
import { startRunReconciliation } from './runStatusReconciliation';
import type { RunStatusState } from './runStatusTypes';

// Re-export Trace type to ensure consistency across the app
export type { Trace };
export type { RunStatusState, RunStatusUpdate } from './runStatusTypes';

export const useRunStatusStore = create<RunStatusState>((set, get) => {
  // Set up event listeners immediately
  // Note: Event listeners persist for the lifetime of the store (entire app lifecycle)
  listenForJobCreated(get);

  // ── Status reconciliation timer ──
  // Periodically checks any "running" jobs against the REST API to catch
  // cases where the SSE completion event was missed (network hiccup, proxy
  // buffer, reconnection gap). This is a safety net — SSE remains primary.
  startRunReconciliation(get);

  return {
    currentRun: null,
    isTracking: false,
    error: null,
    isLoading: false,
    runHistory: [],
    activeRuns: {},
    lastFetchTime: Date.now(),
    hasRunningJobs: false,
    processedCompletions: new Set<string>(),

    // SSE state (primary and only communication method)
    sseEnabled: true, // Always enabled - SSE is the only approach
    sseConnected: false,
    sseError: null,

    // Traces state
    traces: new Map<string, Trace[]>(),

    ...createSetterActions(set, get),
    ...createRunActions(set, get),
    ...createTraceActions(set, get),
  };
});
