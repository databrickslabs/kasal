import type { ExtendedRun, RunResult } from '../types/execution/run';
import { getTabGroupId } from '../shared/api/tabGroup';
import type { GetRunStatus } from './runStatusTypes';

const ACTIVE_STATUSES = new Set(['running', 'queued', 'pending']);
const TERMINAL_STATUSES = new Set(['completed', 'failed', 'stopped', 'cancelled']);
const FINISHED_STATUSES = new Set(['completed', 'failed']);
const STARTED_STATUSES = new Set(['running', 'queued']);

const lower = (status: string | undefined | null) => status?.toLowerCase() ?? '';

/** Still in flight: running, queued or pending (any case). */
export const isActiveStatus = (status: string | undefined | null) => ACTIVE_STATUSES.has(lower(status));
/** Done for good, however it ended (any case). */
export const isTerminalStatus = (status: string | undefined | null) => TERMINAL_STATUSES.has(lower(status));
/** Ran to an end that carries a completion time: completed or failed (any case). */
export const isFinishedStatus = (status: string | undefined | null) => FINISHED_STATUSES.has(lower(status));
/** Running or queued (any case); `pending` does not count. */
export const isStartedStatus = (status: string | undefined | null) => STARTED_STATUSES.has(lower(status));

interface RunOutcome {
  result?: RunResult;
  error?: string;
}

type OutcomeEvent = (jobId: string, status: string, outcome: RunOutcome) => CustomEvent;

// A Map, not an object literal: a status like "constructor" must not resolve
// to an Object.prototype member.
const OUTCOME_EVENTS = new Map<string, OutcomeEvent>([
  ['completed', (jobId, _status, { result }) =>
    new CustomEvent('jobCompleted', { detail: { jobId, result } })],
  ['failed', (jobId, _status, { error }) =>
    new CustomEvent('jobFailed', { detail: { jobId, error: error || 'Job execution failed' } })],
  ['stopped', (jobId, status) => new CustomEvent('jobStopped', { detail: { jobId, status } })],
  ['cancelled', (jobId, status) => new CustomEvent('jobStopped', { detail: { jobId, status } })],
]);

/**
 * Tell the app how a run ended: `jobCompleted`, `jobFailed`, or `jobStopped`
 * for a stop or cancel. `status` must already be lower case; anything else is
 * not an outcome and dispatches nothing.
 */
export function announceRunOutcome(jobId: string, status: string, outcome: RunOutcome): void {
  const build = OUTCOME_EVENTS.get(status);
  if (build) window.dispatchEvent(build(jobId, status, outcome));
}

interface JobCreatedDetail {
  jobId?: string;
  jobName?: string;
  status?: string;
  groupId?: string;
}

function placeholderRun(jobId: string, detail: JobCreatedDetail, groupId: string): ExtendedRun {
  return {
    id: jobId,
    job_id: jobId,
    status: detail.status || 'running', // Use the provided status or default to running
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
    run_name: detail.jobName || `Run ${jobId}`,
    group_id: groupId,
    agents_yaml: '',
    tasks_yaml: ''
  };
}

/**
 * Show a run the moment it is created, before the backend lists it.
 *
 * Listens for the app-wide `jobCreated` event for the lifetime of the store
 * (the entire app). Returns the cleanup function.
 */
export function listenForJobCreated(get: GetRunStatus): () => void {
  const jobCreatedHandler = (event: CustomEvent<JobCreatedDetail | undefined>) => {
    const detail = event.detail || {};
    const { jobId, groupId } = detail;
    if (!jobId) return;
    // SECURITY FIX: Only add the run if it belongs to the current user's selected workspace
    const selectedGroupId = getTabGroupId();

    // If the event includes a groupId, check if it matches the selected workspace
    if (groupId && groupId !== selectedGroupId) {
      console.log(`[RunStatusStore] Ignoring jobCreated for different group: ${groupId} (selected: ${selectedGroupId})`);
      return;
    }

    // If no groupId in event, skip for safety (can't verify ownership)
    if (!groupId) {
      console.log(`[RunStatusStore] Ignoring jobCreated without groupId for security`);
      return;
    }

    // Add the placeholder run and start tracking it. SSE handles updates from
    // here — no polling needed.
    const newRun = placeholderRun(jobId, detail, groupId);
    const store = get();
    store.addRun(newRun);
    store.addActiveRun(newRun);
  };

  window.addEventListener('jobCreated', jobCreatedHandler as EventListener);
  return () => {
    window.removeEventListener('jobCreated', jobCreatedHandler as EventListener);
  };
}
