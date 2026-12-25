import type { ExtendedRun } from '../types/execution/run';
import { announceRunOutcome, isActiveStatus, isFinishedStatus, isTerminalStatus } from './runStatusEvents';
import type { RunStatusState, RunStatusUpdate } from './runStatusTypes';

type StatusUpdate = RunStatusUpdate & { job_id: string; status: string };

const namesJobAndStatus = (data: RunStatusUpdate): data is StatusUpdate =>
  Boolean(data.job_id && data.status);

/** The fields every status update reports, normalized once. */
function readUpdate(data: StatusUpdate) {
  return {
    jobId: data.job_id,
    status: data.status.toLowerCase(),
    message: data.message || data.error,
    result: data.result,
  };
}
type ReadUpdate = ReturnType<typeof readUpdate>;

function newRunFrom(data: StatusUpdate, { jobId, status, message, result }: ReadUpdate): ExtendedRun {
  return {
    id: jobId,
    job_id: jobId,
    status,
    run_name: data.run_name || `Run ${jobId.substring(0, 8)}`,
    execution_type: data.execution_type || 'crew',
    created_at: data.created_at || new Date().toISOString(),
    updated_at: data.updated_at || new Date().toISOString(),
    completed_at: data.completed_at,
    group_id: data.group_id,
    error: message,
    result,
    agents_yaml: '',
    tasks_yaml: '',
  };
}

/** Update the run in history, or add it to the beginning if not present. */
function historyWith(history: ExtendedRun[], data: StatusUpdate, update: ReadUpdate): ExtendedRun[] {
  const { jobId, status, message, result } = update;
  if (!history.some(run => run.job_id === jobId)) {
    return [newRunFrom(data, update), ...history];
  }
  return history.map(run => {
    if (run.job_id !== jobId) return run;
    return {
      ...run,
      status,
      // A later event that carries the real name upgrades a
      // placeholder ("Run <id>") created from a name-less event.
      run_name: data.run_name || run.run_name,
      error: message,
      result: result || run.result,
      updated_at: data.updated_at || new Date().toISOString(),
      completed_at: data.completed_at || run.completed_at
    };
  });
}

/** Track the run while it is in flight; drop it once it has ended. */
function activeRunsWith(
  activeRuns: Record<string, ExtendedRun>,
  data: StatusUpdate,
  { jobId, status, message, result }: ReadUpdate,
): Record<string, ExtendedRun> {
  const updatedActiveRuns = { ...activeRuns };
  if (!isActiveStatus(status)) {
    delete updatedActiveRuns[jobId];
    return updatedActiveRuns;
  }
  const known = activeRuns[jobId];
  updatedActiveRuns[jobId] = {
    ...known,
    job_id: jobId,
    id: jobId,
    status,
    error: message,
    result,
    updated_at: data.updated_at || new Date().toISOString(),
    created_at: known?.created_at || new Date().toISOString(),
    run_name: known?.run_name || `Run ${jobId}`,
    agents_yaml: known?.agents_yaml || '',
    tasks_yaml: known?.tasks_yaml || ''
  };
  return updatedActiveRuns;
}

/**
 * The store change one execution status update makes, or null when the update
 * names no job or status. Announces a run's outcome the first time it is seen.
 */
export function applyRunStatusUpdate(state: RunStatusState, data: RunStatusUpdate): Partial<RunStatusState> | null {
  if (!namesJobAndStatus(data)) return null;
  const update = readUpdate(data);
  const { jobId, status, message, result } = update;

  const activeRuns = activeRunsWith(state.activeRuns, data, update);
  const changes: Partial<RunStatusState> = {
    runHistory: historyWith(state.runHistory, data, update),
    activeRuns,
    hasRunningJobs: Object.keys(activeRuns).length > 0,
  };

  // Check if this is a completion event we haven't processed yet
  const completionKey = `${jobId}-${status}`;
  if (state.processedCompletions.has(completionKey) || !isTerminalStatus(status)) {
    return changes;
  }
  const processedCompletions = new Set(state.processedCompletions);
  processedCompletions.add(completionKey);
  announceRunOutcome(jobId, status, { result, error: message });
  return { ...changes, processedCompletions };
}

/**
 * An active run moved to `status` by hand (updateRunStatus). Completed and
 * failed runs get a completion time the first time they reach it.
 */
export function runWithStatus(
  run: ExtendedRun,
  change: { jobId: string; status: string; error?: string },
  now: string,
): ExtendedRun {
  const { jobId, status, error } = change;
  let completedAt = run.completed_at;
  if (isFinishedStatus(status.toLowerCase()) && !completedAt) {
    completedAt = now;
  }
  return {
    ...run,
    status,
    error,
    id: jobId,
    job_id: jobId,
    created_at: run.created_at || now,
    run_name: run.run_name || '',
    updated_at: now,
    completed_at: completedAt,
  };
}

/** Mirror a hand-set status onto the same run's history row. */
export function historyWithRun(history: ExtendedRun[], updated: ExtendedRun): ExtendedRun[] {
  return history.map(run =>
    run.job_id === updated.job_id ? {
      ...run,
      status: updated.status,
      error: updated.error,
      updated_at: updated.updated_at,
      completed_at: updated.completed_at || run.completed_at
    } : run
  );
}
