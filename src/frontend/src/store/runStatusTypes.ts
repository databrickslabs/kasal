import type { StoreApi } from 'zustand';
import type { ExtendedRun, RunResult } from '../types/execution/run';
import type { Trace } from '../types/execution/trace';

/**
 * One execution status update: an SSE `execution_update` frame, a REST poll
 * the trace poller republishes, or a reconciliation the store runs itself.
 */
export interface RunStatusUpdate {
  job_id?: string;
  status?: string;
  message?: string;
  error?: string;
  result?: RunResult;
  run_name?: string;
  execution_type?: string;
  group_id?: string;
  created_at?: string;
  updated_at?: string;
  completed_at?: string;
}

export interface RunStatusState {
  currentRun: ExtendedRun | null;
  isTracking: boolean;
  error: string | null;
  isLoading: boolean;
  runHistory: ExtendedRun[];
  activeRuns: Record<string, ExtendedRun>;
  lastFetchTime: number;
  hasRunningJobs: boolean;
  processedCompletions: Set<string>; // Track which jobs we've already sent completion events for

  // SSE state (primary and only communication method)
  sseEnabled: boolean; // Whether SSE is available (always true unless manually disabled)
  sseConnected: boolean; // Whether SSE is currently connected
  sseError: string | null; // Track SSE connection errors

  // Traces state - accumulates traces from SSE
  traces: Map<string, Trace[]>; // jobId -> traces array

  // Actions
  addRun: (run: ExtendedRun) => void;
  setCurrentRun: (run: ExtendedRun | null) => void;
  setIsTracking: (isTracking: boolean) => void;
  setError: (error: string | null) => void;
  setIsLoading: (isLoading: boolean) => void;
  updateRunStatus: (jobId: string, status: string, error?: string) => void;
  addActiveRun: (run: ExtendedRun) => void;
  removeActiveRun: (jobId: string) => void;
  fetchInitialRunHistory: () => Promise<void>; // One-time fetch on app load
  clearRunHistory: () => void;
  handleSSEUpdate: (data: RunStatusUpdate) => void; // Handle SSE events
  setSSEConnected: (connected: boolean) => void; // Update SSE connection state
  setSSEError: (error: string | null) => void; // Update SSE error state
  addTrace: (jobId: string, trace: Trace) => void; // Add trace from SSE
  addTraces: (jobId: string, traces: Trace[]) => void; // Batch add (one store update per poll tick)
  setTracesForJob: (jobId: string, traces: Trace[]) => void; // Set all traces for a job (initial load)
  getTracesForJob: (jobId: string) => Trace[]; // Get traces for a specific job
  clearTracesForJob: (jobId: string) => void; // Clear traces when job is removed
}

export type SetRunStatus = StoreApi<RunStatusState>['setState'];
export type GetRunStatus = StoreApi<RunStatusState>['getState'];
