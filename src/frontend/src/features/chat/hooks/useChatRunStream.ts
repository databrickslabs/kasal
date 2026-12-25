/**
 * The chat's side of a run's event stream.
 *
 * Owns the SSE wiring, the translation of trace events into chat messages, the
 * once-only completion/failure/approval handling, and the reconnect + dead-job
 * recovery that Databricks Apps (where SSE dies) depends on.
 *
 * Extracted from ChatWorkspace, where it was ~470 lines that the JSX never
 * touched — pure plumbing that only fed itself. It owns its bookkeeping (the
 * RunStreamBook) that no other part of the workspace reads, and subscribes to
 * the stores directly, so the whole surface is one param in and two values out.
 * Each step lives in chatRunStream/:
 *
 * - traceRendering / taskOutput: a trace event -> tool pill, task header, task body.
 * - runCompletion / pendingActionsRow: finish a run exactly once, then post its actions row.
 * - streamCallbacks: the live SSE stream's events.
 * - pollerEvents: the REST poller's window events (routed by job OWNER).
 * - approvalCards: inline hitl approval cards.
 * - startExecutionStream: hand a started job to SSE + the poller.
 * - reconnect: re-attach a still-running run after a refresh or session switch.
 *
 * `pendingActionsRef` is the one exception: it is WRITTEN by
 * handleStartGenerationStream, which has to stay in the component (useDispatcher
 * consumes it, and its body reads `dispatcher` back — a declaration cycle the
 * component documents), and READ here.
 */
import { useCallback, useEffect } from 'react';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { useExecutionStream } from './useExecutionStream';
import { stopAllGenerationStreams } from '../utils/generationStreamManager';
import { useHitlApprovalCards } from './chatRunStream/approvalCards';
import type { PendingActionsRef } from './chatRunStream/pendingActionsRow';
import { usePollerEvents } from './chatRunStream/pollerEvents';
import { useRunReconnect } from './chatRunStream/reconnect';
import { useRunCompletion } from './chatRunStream/runCompletion';
import { useRunStreamBook } from './chatRunStream/runStreamBook';
import { useStartExecutionStream } from './chatRunStream/startExecutionStream';
import { runStreamCallbacks } from './chatRunStream/streamCallbacks';
import { renderTrace } from './chatRunStream/traceRendering';

interface UseChatRunStreamArgs {
  /** Written by the generation stream in ChatWorkspace, drained here. */
  pendingActionsRef: PendingActionsRef;
}

export function useChatRunStream({ pendingActionsRef }: UseChatRunStreamArgs) {
  const currentSessionId = useSessionStore((s) => s.currentSessionId);
  const book = useRunStreamBook();

  const processTrace = useCallback(
    (message: string, data?: Record<string, unknown>) => renderTrace(book, message, data),
    [book],
  );
  const { completeExecutionOnce, failExecutionOnce, finishFromServer } =
    useRunCompletion(book, pendingActionsRef);

  const executionStream = useExecutionStream(
    runStreamCallbacks(book, { processTrace, completeExecutionOnce, failExecutionOnce, finishFromServer }),
  );
  usePollerEvents(book, { processTrace, completeExecutionOnce, failExecutionOnce });
  useHitlApprovalCards(book.seenApprovals);

  const handleStartExecutionStream = useStartExecutionStream(book, pendingActionsRef, executionStream);

  // Close any open generation streams when ChatMode is fully torn down. It's kept
  // mounted across app-mode switches (so streams survive those), so this fires
  // only on a real unmount (leaving the workspace) — not on mode toggles.
  useEffect(() => () => stopAllGenerationStreams(), []);

  useRunReconnect(currentSessionId, { book, handleStartExecutionStream, executionStream, finishFromServer });

  return { executionStream, handleStartExecutionStream };
}
