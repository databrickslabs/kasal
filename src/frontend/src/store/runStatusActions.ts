import type { Trace } from '../types/execution/trace';
import { appendTraceBatch } from '../features/executions/trace/lib/traceIndex';
import { isActiveStatus, isStartedStatus } from './runStatusEvents';
import { createFetchInitialRunHistory } from './runStatusHistory';
import { applyRunStatusUpdate, historyWithRun, runWithStatus } from './runStatusUpdates';
import type { GetRunStatus, RunStatusState, SetRunStatus } from './runStatusTypes';

type Actions<K extends keyof RunStatusState> = Pick<RunStatusState, K>;

/** Plain setters for the run and SSE connection flags. */
export const createSetterActions = (
  set: SetRunStatus,
  get: GetRunStatus,
): Actions<'setCurrentRun' | 'setIsTracking' | 'setError' | 'setIsLoading' | 'setSSEConnected' | 'setSSEError'> => ({
  setCurrentRun: (run) => set({ currentRun: run }),
  setIsTracking: (isTracking) => set({ isTracking }),
  setError: (error) => set({ error }),
  setIsLoading: (isLoading) => set({ isLoading }),
  setSSEConnected: (connected) => {
    set({
      sseConnected: connected,
      // Clear error on connection, keep existing error on disconnect (will be set by SSEConnectionManager)
      sseError: connected ? null : get().sseError
    });
  },
  setSSEError: (error) => set({ sseError: error }),
});

/** Run history and the set of runs still in flight. */
export const createRunActions = (
  set: SetRunStatus,
  get: GetRunStatus,
): Actions<'addRun' | 'updateRunStatus' | 'addActiveRun' | 'removeActiveRun' | 'fetchInitialRunHistory' | 'clearRunHistory' | 'handleSSEUpdate'> => ({
  addRun: (run) => set((state) => ({
    // Filter out any existing run with the same job_id to avoid duplicates, and
    // add the new run at the beginning for visibility.
    runHistory: [run, ...state.runHistory.filter(r => r.job_id !== run.job_id)],
    hasRunningJobs: state.hasRunningJobs || isStartedStatus(run.status.toLowerCase())
  })),
  updateRunStatus: (jobId, status, error) => set((state) => {
    const currentRun = state.activeRuns[jobId];
    if (!currentRun) return state;
    const updatedRun = runWithStatus(currentRun, { jobId, status, error }, new Date().toISOString());
    return {
      activeRuns: { ...state.activeRuns, [jobId]: updatedRun },
      // Also update the run in runHistory if it exists
      runHistory: historyWithRun(state.runHistory, updatedRun),
      currentRun: state.currentRun?.job_id === jobId ? updatedRun : state.currentRun,
      hasRunningJobs: state.hasRunningJobs || isActiveStatus(status.toLowerCase())
    };
  }),
  addActiveRun: (run) => set((state) => ({
    activeRuns: { ...state.activeRuns, [run.job_id]: run }
  })),
  removeActiveRun: (jobId) => set((state) => {
    const remainingRuns = { ...state.activeRuns };
    delete remainingRuns[jobId];
    return {
      activeRuns: remainingRuns,
      currentRun: state.currentRun?.job_id === jobId ? null : state.currentRun
    };
  }),
  fetchInitialRunHistory: createFetchInitialRunHistory(set, get),
  clearRunHistory: () => set({
    runHistory: [],
    activeRuns: {},
    currentRun: null,
    processedCompletions: new Set(),
    error: null,
    isLoading: false,
    lastFetchTime: Date.now(),
    hasRunningJobs: false
  }),
  handleSSEUpdate: (data) => {
    const changes = applyRunStatusUpdate(get(), data);
    if (changes) set(changes);
  },
});

/**
 * Traces accumulated per job. Poll and SSE batches share an incremental
 * membership index; the array and outer Map are copied only once per batch to
 * preserve subscriptions.
 */
export const createTraceActions = (
  set: SetRunStatus,
  get: GetRunStatus,
): Actions<'addTrace' | 'addTraces' | 'setTracesForJob' | 'getTracesForJob' | 'clearTracesForJob'> => {
  const withJobTraces = (jobId: string, traces: Trace[] | null) => set((state) => {
    const newTraces = new Map(state.traces);
    if (traces) newTraces.set(jobId, traces);
    else newTraces.delete(jobId);
    return { traces: newTraces };
  });
  return {
    addTrace: (jobId, trace) => get().addTraces(jobId, [trace]),
    addTraces: (jobId, traces) => {
      if (traces.length === 0) return;
      set((state) => {
        const existing = state.traces.get(jobId) || [];
        const combined = appendTraceBatch(existing, traces);
        if (combined === existing) return state;
        const newTraces = new Map(state.traces);
        newTraces.set(jobId, combined);
        return { traces: newTraces };
      });
    },
    setTracesForJob: (jobId, traces) => withJobTraces(jobId, traces),
    getTracesForJob: (jobId) => get().traces.get(jobId) || [],
    clearTracesForJob: (jobId) => withJobTraces(jobId, null),
  };
};
