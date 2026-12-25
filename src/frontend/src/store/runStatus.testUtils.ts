/**
 * Shared setup for the runStatus store tests.
 */
import { useRunStatusStore } from './runStatus';
import { Trace } from '../types/execution/trace';

/** Reset the store to a clean initial state before each test. */
export function resetRunStatusStore(): void {
  useRunStatusStore.setState({
    currentRun: null,
    isTracking: false,
    error: null,
    isLoading: false,
    runHistory: [],
    activeRuns: {},
    lastFetchTime: Date.now(),
    hasRunningJobs: false,
    processedCompletions: new Set<string>(),
    sseEnabled: true,
    sseConnected: false,
    sseError: null,
    traces: new Map<string, Trace[]>(),
  });
}
