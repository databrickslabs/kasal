import { runService } from '../api/execution/ExecutionHistoryService';
import { isTerminalStatus } from './runStatusEvents';
import type { GetRunStatus } from './runStatusTypes';

const RECONCILIATION_INTERVAL_MS = 10_000; // 10 seconds

/**
 * Check every "running" job against the REST API once, and publish the ones
 * the database already reports as ended.
 *
 * Catches the cases where the SSE completion event was missed (network
 * hiccup, proxy buffer, reconnection gap).
 */
export async function reconcileActiveRuns(get: GetRunStatus): Promise<void> {
  const state = get();
  for (const jobId of Object.keys(state.activeRuns)) {
    try {
      const run = await runService.getRunByJobId(jobId);
      if (!run) continue;

      const dbStatus = run.status?.toLowerCase();
      const localStatus = state.activeRuns[jobId]?.status?.toLowerCase();

      // If DB says terminal but local still says running, reconcile
      if (isTerminalStatus(dbStatus) && localStatus && !isTerminalStatus(localStatus)) {
        console.log(
          `[RunStatus] Reconciliation: job ${jobId} is ${dbStatus} in DB but ${localStatus} locally — syncing`
        );
        state.handleSSEUpdate({
          job_id: jobId,
          status: run.status,
          error: run.error,
          result: run.result,
          updated_at: run.updated_at,
          completed_at: run.completed_at,
          group_id: run.group_id,
        });
      }
    } catch {
      // Non-fatal — individual job check failed, continue with others
    }
  }
}

/**
 * The status reconciliation timer: a safety net that runs for the lifetime of
 * the store. SSE remains primary. Ticks never overlap, and a tick with no
 * active runs makes no request.
 */
export function startRunReconciliation(get: GetRunStatus, intervalMs = RECONCILIATION_INTERVAL_MS) {
  let reconciliationActive = false;
  return setInterval(async () => {
    if (reconciliationActive) return; // prevent overlapping calls
    if (Object.keys(get().activeRuns).length === 0) return;

    reconciliationActive = true;
    try {
      await reconcileActiveRuns(get);
    } finally {
      reconciliationActive = false;
    }
  }, intervalMs);
}
