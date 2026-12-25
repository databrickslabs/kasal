/**
 * What the live SSE stream does with each event it delivers.
 *
 * Chunks and surface deltas route by the job id stamped on the event (parallel-
 * session safe), falling back to the stream this workspace opened. The SSE
 * onComplete/onError carry no job id of their own, so those use the job bound to
 * the live stream.
 */
import type { A2uiMessage } from '../../../../shared/a2ui/stream';
import type { ExecutionStatus } from '../../types/execution';
import type { RunOutcome } from '../../utils/runOutcome';
import { useExecutionStore } from '../../store/executionStore';
import { extractA2uiSurface, extractResultText } from '../../utils/resultExtraction';
import type { useExecutionStream } from '../useExecutionStream';
import { bumpPendingApproval } from './approvalCards';
import type { RunEventSinks } from './pollerEvents';
import type { RunStreamBook } from './runStreamBook';

type StreamCallbacks = Parameters<typeof useExecutionStream>[0];

export interface StreamSinks extends RunEventSinks {
  finishFromServer: (jobId: string) => Promise<RunOutcome>;
}

const eventJobId = (book: RunStreamBook, data: Record<string, unknown>) =>
  (data.job_id as string) || book.sseJobId;

export function runStreamCallbacks(book: RunStreamBook, sinks: StreamSinks): StreamCallbacks {
  return {
    onTrace: (msg, data) => {
      sinks.processTrace(msg, data);
      bumpPendingApproval((data?.job_id as string) || book.sseJobId || undefined);
    },
    onChunk: (chunk, data) => {
      const jobId = eventJobId(book, data);
      if (jobId) useExecutionStore.getState().appendStreamChunk(jobId, chunk);
    },
    onSurfaceDelta: (message, data) => {
      // A delta belongs to the run that emitted it, not to whichever run happens
      // to be in the foreground. The seq rides along so a reconnect's replay
      // cannot regress a surface this client has already built past.
      const jobId = eventJobId(book, data);
      if (!jobId) return;
      useExecutionStore
        .getState()
        .applySurfaceDelta(jobId, message as A2uiMessage, data.seq as number | undefined);
    },
    onStatusChange: (status) => {
      useExecutionStore.getState().updateExecutionStatus(status as ExecutionStatus);
    },
    onComplete: (data) => {
      // The event names its own job when it can; the stream's job is the fallback.
      const jobId = (data?.job_id as string) || (data?.execution_id as string) || book.sseJobId;
      sinks.completeExecutionOnce(jobId, extractResultText(data), extractA2uiSurface(data));
    },
    onError: (error) => {
      sinks.failExecutionOnce(book.sseJobId, error);
    },
    onTransportLost: () => {
      // The stream gave up; the run did not. Ask the server how it ended. If it
      // is still going (or the server is unreachable too) keep it tracked: the
      // REST poller and the reconciliation loop deliver its real ending.
      const jobId = book.sseJobId;
      if (!jobId || !useExecutionStore.getState().jobOwnerOf(jobId)) return;
      void sinks.finishFromServer(jobId).catch(() => undefined);
    },
  };
}
