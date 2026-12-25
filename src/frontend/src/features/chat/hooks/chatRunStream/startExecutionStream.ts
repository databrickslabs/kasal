/**
 * Hand a started job to the SSE + polling pipeline.
 */
import { useCallback } from 'react';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { getTabGroupId } from '../../../../shared/api/tabGroup';
import { useExecutionStore } from '../../store/executionStore';
import type { useExecutionStream } from '../useExecutionStream';
import { bindPendingActionsToRun, type PendingActionsRef } from './pendingActionsRow';
import type { RunStreamBook } from './runStreamBook';

export type ExecutionStream = ReturnType<typeof useExecutionStream>;

export interface StartStreamOptions {
  preservePreview?: boolean;
}

/** This job now owns the single live SSE stream; its trace de-dupe starts fresh. */
function attachLiveStream(book: RunStreamBook, executionStream: ExecutionStream, jobId: string): void {
  book.tracePills.clear();
  book.seenTraceIds.clear();
  book.sseJobId = jobId;
  executionStream.startStream(jobId);
}

/**
 * Announce the job so the globally-mounted useTracePolling
 * (SSEConnectionManager) starts its REST polling fallback for it. When the
 * Databricks Apps HTTP/2 proxy kills SSE, the poller delivers traces +
 * completion via 'traceUpdate'/'jobCompleted' window events (see
 * pollerEvents), so memory/Genie/tool traces still render.
 *
 * groupId is required: runStatus drops jobCreated events without it
 * (workspace-isolation check), and a dropped run never enters activeRuns — so
 * the 10s reconciliation loop can't finalize it if the poller is retargeted to
 * a newer job before the first status flip is observed.
 */
function announceJobCreated(jobId: string): void {
  window.dispatchEvent(new CustomEvent('jobCreated', {
    detail: { jobId, groupId: getTabGroupId() || undefined },
  }));
}

export function useStartExecutionStream(
  book: RunStreamBook,
  pendingActionsRef: PendingActionsRef,
  executionStream: ExecutionStream,
) {
  return useCallback(
    (jobId: string, sessionId?: string, opts?: StartStreamOptions) => {
      const origin = sessionId || useSessionStore.getState().currentSessionId;
      // Remember which session owns this job, so its traces/output are routed
      // back to it by job_id even if the user switches sessions mid-run.
      if (origin) book.jobOwners.set(jobId, origin);
      bindPendingActionsToRun(pendingActionsRef.current, jobId, origin);
      useExecutionStore.getState().startExecution(jobId, origin || undefined, opts);
      // Only seize the single live SSE stream when the run's OWNER is on screen.
      // A backgrounded run (a generation that finished for another session while
      // you're elsewhere) must not take over the viewed session's stream — its
      // traces/completion still arrive via the global poller (jobCreated below),
      // routed back by job owner.
      const viewingOwner = !origin || origin === useSessionStore.getState().currentSessionId;
      if (viewingOwner) attachLiveStream(book, executionStream, jobId);
      announceJobCreated(jobId);
    },
    // executionStream is a fresh object every render, so this callback already
    // changes every render; listing the (stable) pendingActionsRef prop does not
    // change when it is recreated.
    [book, executionStream, pendingActionsRef],
  );
}
