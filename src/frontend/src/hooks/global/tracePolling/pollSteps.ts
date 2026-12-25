/**
 * The store-facing steps of one poll tick. Each takes what the network
 * returned and publishes it the same way SSE would: through the run-status,
 * flow-execution and task-execution stores, and as window events.
 */
import { apiClient } from '../../../shared/api/client';
import { useRunStatusStore } from '../../../store/runStatus';
import { useFlowExecutionStore } from '../../../store/flowExecutionStore';
import { useTaskExecutionStore } from '../../../store/taskExecutionStore';
import type { Trace } from '../../../types/execution/trace';
import type { ExecutionStatusRow, ServerCrewNodeState, ServerTaskState } from './types';

/**
 * Hand a batch of traces to the store in ONE update (was: a Map copy per
 * trace), then dispatch each as a 'traceUpdate' for this job — the same event
 * SSE emits. Returns the advanced `since_id` cursor.
 */
export function publishTraceBatch(jobId: string, traces: Trace[], cursor: number): number {
  useRunStatusStore.getState().addTraces(jobId, traces);
  let next = cursor;
  for (const trace of traces) {
    window.dispatchEvent(new CustomEvent('traceUpdate', {
      detail: { jobId, trace }
    }));
    if (typeof trace?.id === 'number' && trace.id > next) {
      next = trace.id;
    }
  }
  return next;
}

/**
 * Publish the run's status the way an SSE status event would. Everything but
 * the result comes from the status probe; `row` supplies the result (the lean
 * probe on a live tick, the one full-row read at the end).
 */
export function publishRunStatus(
  jobId: string,
  execData: ExecutionStatusRow,
  row: ExecutionStatusRow = execData,
): void {
  useRunStatusStore.getState().handleSSEUpdate({
    job_id: jobId,
    status: execData.status,
    run_name: execData.run_name,
    error: execData.error,
    result: row.result,
    created_at: execData.created_at,
    updated_at: execData.updated_at,
    completed_at: execData.completed_at,
    group_id: execData.group_id,
    execution_type: execData.execution_type,
  });
}

/** True when the payload is a non-empty object map. */
function hasEntries<T>(payload: Record<string, T> | null | undefined): payload is Record<string, T> {
  return !!payload && typeof payload === 'object' && Object.keys(payload).length > 0;
}

/**
 * Merge the server's crew node states into the flow store (flow monitoring).
 * Only a status change replaces a crew's entry, and the store is written once,
 * only when something changed.
 */
export function applyCrewNodeStates(
  crewStates: Record<string, ServerCrewNodeState> | null | undefined,
): void {
  if (!hasEntries(crewStates)) return;
  const store = useFlowExecutionStore.getState();
  const newCrewNodeStates = new Map(store.crewNodeStates);
  let changed = false;

  for (const [crewName, serverState] of Object.entries(crewStates)) {
    const current = newCrewNodeStates.get(crewName);
    if (current && current.status === serverState.status) continue;
    newCrewNodeStates.set(crewName, {
      status: serverState.status,
      started_at: serverState.started_at,
      completed_at: serverState.completed_at,
      failed_at: serverState.failed_at,
      task_count: serverState.task_count,
      completed_count: serverState.completed_count,
    });
    changed = true;
  }

  if (changed) {
    useFlowExecutionStore.setState({ crewNodeStates: newCrewNodeStates });
    console.log('[TracePolling] Updated crew node states:', Object.keys(crewStates));
  }
}

/** Feed the task states (TaskNode visual indicators) through guarded transitions. */
function applyTaskStates(taskStates: Record<string, ServerTaskState>): void {
  const store = useTaskExecutionStore.getState();
  for (const [taskId, serverState] of Object.entries(taskStates)) {
    store.transition(taskId, serverState.status, {
      task_name: serverState.task_name || '',
      started_at: serverState.started_at,
      completed_at: serverState.completed_at,
      failed_at: serverState.failed_at,
    });
  }
  console.log('[TracePolling] Updated task states:', Object.keys(taskStates).length, 'tasks');
}

/** Read GET /traces/job/{id}/task-states and apply it. Non-fatal. */
export async function syncTaskStates(jobId: string, signal: AbortSignal): Promise<void> {
  try {
    const taskResp = await apiClient.get<Record<string, ServerTaskState> | null>(
      `/traces/job/${jobId}/task-states`,
      { signal },
    );
    if (signal.aborted) return;
    if (hasEntries(taskResp.data)) applyTaskStates(taskResp.data);
  } catch { /* non-fatal */ }
}

/** The HTTP status and message of a rejected status probe, when it has them. */
export function describeRejection(reason: unknown): { httpStatus?: unknown; message?: unknown } {
  if (typeof reason !== 'object' || reason === null) return {};
  const response = 'response' in reason ? reason.response : undefined;
  const httpStatus = typeof response === 'object' && response !== null && 'status' in response
    ? response.status
    : undefined;
  const message = 'message' in reason ? reason.message : undefined;
  return { httpStatus, message };
}
