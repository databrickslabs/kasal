import type { ExtendedRun, Run } from '../types/execution/run';
import { runService } from '../api/execution/ExecutionHistoryService';
import { getTabGroupId } from '../shared/api/tabGroup';
import { announceRunOutcome, isActiveStatus, isFinishedStatus, isStartedStatus } from './runStatusEvents';
import type { GetRunStatus, RunStatusState, SetRunStatus } from './runStatusTypes';

/** SECURITY: only runs that belong to the selected group. */
const inSelectedGroup = (selectedGroupId: string | null | undefined) => (run: Run): boolean =>
  Boolean(selectedGroupId && run.group_id && run.group_id === selectedGroupId);

/** Whether the store last saw this job running or queued. */
function wasStarted(state: RunStatusState, jobId: string): boolean {
  const currentActiveRun = state.activeRuns[jobId];
  // Also check runHistory for the previous status
  const previousRun = state.runHistory.find((r: ExtendedRun) => r.job_id === jobId);
  return isStartedStatus(currentActiveRun?.status) || isStartedStatus(previousRun?.status);
}

/**
 * A run the store last saw running that the database now reports completed or
 * failed: tell the app, once. Records the completion in `processed`.
 */
function announceFinishedSinceLastSeen(run: Run, state: RunStatusState, processed: Set<string>): void {
  if (!wasStarted(state, run.job_id)) return;
  const status = run.status.toLowerCase();
  if (!isFinishedStatus(status)) return;
  // Check if we've already processed this completion to avoid duplicate events
  const completionKey = `${run.job_id}-${status}`;
  if (processed.has(completionKey)) return;

  // Mark as processed before dispatching. Only ONE event, by status: the error
  // field is ignored when the status is completed.
  processed.add(completionKey);
  if (status === 'completed') {
    // List rows carry no result, and a listener (chat) finalizes
    // its answer from this one: fetch the run's full result first.
    void runService.withPayload(run).then((full) => {
      announceRunOutcome(run.job_id, 'completed', { result: full.result });
    });
  } else {
    announceRunOutcome(run.job_id, 'failed', { error: run.error });
  }
}

/**
 * Ensure status is properly set from the database: a completed or failed run
 * always has a completion time, and never one at or before its start.
 */
function withCompletionTime(run: Run): Run {
  if (!isFinishedStatus(run.status.toLowerCase())) return run;
  if (!run.completed_at) {
    return { ...run, completed_at: run.updated_at || new Date().toISOString() };
  }
  // If completed_at is equal to created_at, adjust it to ensure positive duration
  const createdTime = new Date(run.created_at).getTime();
  const completedTime = new Date(run.completed_at).getTime();
  if (completedTime <= createdTime) {
    // Add at least 1 second for duration
    return { ...run, completed_at: new Date(createdTime + 1000).toISOString() };
  }
  return run;
}

/**
 * Merge with existing store runs to preserve jobCreated placeholders that may
 * not be in the API response yet (timing edge case): ones still running,
 * queued or pending.
 */
function withLivePlaceholders(existingHistory: ExtendedRun[], apiRuns: Run[]): ExtendedRun[] {
  const apiJobIds = new Set(apiRuns.map(r => r.job_id));
  const placeholderRuns = existingHistory.filter(existing =>
    !apiJobIds.has(existing.job_id) && isActiveStatus(existing.status)
  );
  return [...placeholderRuns, ...apiRuns];
}

/** Only keep truly active runs (running, queued, or pending). */
function activeRunsOf(runs: ExtendedRun[]): Record<string, ExtendedRun> {
  const updatedActiveRuns: Record<string, ExtendedRun> = {};
  runs.forEach(run => {
    if (isActiveStatus(run.status.toLowerCase())) {
      updatedActiveRuns[run.job_id] = run;
    }
  });
  return updatedActiveRuns;
}

async function loadRunHistory(get: GetRunStatus): Promise<Partial<RunStatusState>> {
  // Invalidate cache to ensure we get fresh data from the API.
  // This is critical when called after creating a new execution,
  // otherwise the 5-second cache returns stale data that overwrites
  // the jobCreated placeholder and the new execution disappears.
  runService.invalidateRunsCache();
  const response = await runService.getRuns(50, 0);
  const securityFilteredRuns = response.runs.filter(inSelectedGroup(getTabGroupId()));

  const processedCompletions = new Set(get().processedCompletions);
  const processedRuns = securityFilteredRuns.map(run => {
    // Re-read per run: a completion listener may update the store.
    announceFinishedSinceLastSeen(run, get(), processedCompletions);
    return withCompletionTime(run);
  });

  const mergedRuns = withLivePlaceholders(get().runHistory, processedRuns);
  return {
    runHistory: mergedRuns,
    activeRuns: activeRunsOf(mergedRuns),
    isLoading: false,
    error: null,
    lastFetchTime: Date.now(),
    hasRunningJobs: mergedRuns.some(run => isActiveStatus(run.status.toLowerCase())),
    processedCompletions,
  };
}

/**
 * The one-time fetch on app initialization (and after a new execution is
 * created). After this, all updates come via SSE only.
 */
export const createFetchInitialRunHistory = (set: SetRunStatus, get: GetRunStatus) =>
  async (): Promise<void> => {
    set({ isLoading: true, error: null });
    try {
      set(await loadRunHistory(get));
    } catch (error) {
      // Capture and format the error message
      const errorMessage = error instanceof Error ? error.message : String(error);
      set({
        error: `Failed to fetch run history: ${errorMessage}`,
        isLoading: false
      });
    }
  };
