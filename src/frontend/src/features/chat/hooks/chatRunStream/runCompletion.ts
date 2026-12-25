/**
 * Finishing a run exactly once, however many transports report its ending.
 *
 * The live SSE stream, the REST poller's window events and the reconnect
 * backstop can all deliver the same completion. completeExecution /
 * failExecution are NOT idempotent — a double call double-posts the result and
 * to the wrong session — so every ending goes through finishOnce, keyed by the
 * completing job's id.
 */
import { useCallback } from 'react';
import type { Surface } from '../../../../shared/a2ui/index';
import { useExecutionStore } from '../../store/executionStore';
import { applyResultTransform, dropResultTransform } from '../../utils/resultTransforms';
import { fetchRunOutcome } from '../../utils/runOutcome';
import { postPendingActionsRow, type PendingActionsRef } from './pendingActionsRow';
import type { RunStreamBook } from './runStreamBook';

/**
 * Run `run` unless this job has already finished. Key by the COMPLETING job's
 * id (passed in), not the global slot's active job — with parallel sessions the
 * slot may hold a different (foreground) run, and keying off it would let a
 * backgrounded job slip the de-dupe or block the wrong one. A no-op guard when
 * there is no job id, so the callbacks still fire in isolation.
 */
function finishJobOnce(finishedJobs: Set<string>, jobId: string | undefined, run: () => void): void {
  if (jobId) {
    if (finishedJobs.has(jobId)) return;
    finishedJobs.add(jobId);
  }
  run();
}

/**
 * The crew subprocess announces a run TWICE on purpose: the plain answer the
 * moment the crew has it, then a second one carrying the A2UI surface, which
 * the parent can only compose after the subprocess exits (44s on one measured
 * deck). The first announcement finalizes the run; without this the second
 * would be discarded as a duplicate and the deck arrive as raw markdown. So a
 * LATE completion that brings a surface is not a duplicate — it is the half of
 * the answer that was not ready yet.
 */
export function isLateSurface(
  finishedJobs: ReadonlySet<string>,
  jobId: string | undefined,
  surface: Surface | null | undefined,
): boolean {
  return !!surface && !!jobId && finishedJobs.has(jobId);
}

/**
 * Hand the result to the store. A run that answered with a PIECE of what the
 * reader should see (a slide refine returns one <section>) becomes the whole
 * here — the run that started it registered how (utils/resultTransforms).
 * Applied once, before the store reads the text. The surface arg is threaded
 * only when a rich one was composed — a plain chat turn calls with the original
 * (text, jobId) shape.
 */
function completeRun(jobId: string | undefined, resultText: string, surface: Surface | null | undefined): void {
  const store = useExecutionStore.getState();
  const text = applyResultTransform(jobId, resultText);
  if (surface) store.completeExecution(text, jobId, surface);
  else store.completeExecution(text, jobId);
}

export function useRunCompletion(book: RunStreamBook, pendingActionsRef: PendingActionsRef) {
  const finishOnce = useCallback(
    (jobId: string | undefined, run: () => void) => finishJobOnce(book.finishedJobs, jobId, run),
    [book],
  );

  // pendingActionsRef is a prop rather than a local ref, so eslint wants it
  // listed. Ref identities are stable, so this does not change when the
  // callback is recreated.
  const postActionsRow = useCallback(
    (jobId?: string) => postPendingActionsRow(pendingActionsRef, jobId),
    [pendingActionsRef],
  );

  const completeExecutionOnce = useCallback((jobId: string | undefined, resultText: string, surface?: Surface | null) => {
    // See isLateSurface: a surface for a run that already finished completes it.
    if (surface && jobId && book.finishedJobs.has(jobId)) {
      // The text rides along: a flow's second announcement carries the answer
      // AND the surface composed from it, and they are different content.
      useExecutionStore.getState().attachSurface(jobId, surface, resultText);
      return;
    }
    finishOnce(jobId, () => {
      completeRun(jobId, resultText, surface);
      // Result is in — now surface the bookmark/feedback row beneath it.
      postActionsRow(jobId);
    });
  }, [book, finishOnce, postActionsRow]);

  const failExecutionOnce = useCallback((jobId: string | undefined, error: string) => {
    dropResultTransform(jobId);
    finishOnce(jobId, () => useExecutionStore.getState().failExecution(error, jobId));
  }, [finishOnce]);

  // Finish a run from its stored row (see utils/runOutcome). Resolves to the
  // outcome so the caller knows whether it is still running; a still-running
  // run is left to the REST poller that jobCreated armed.
  const finishFromServer = useCallback(async (jobId: string) => {
    const outcome = await fetchRunOutcome(jobId);
    if (outcome.kind === 'completed') completeExecutionOnce(jobId, outcome.text, outcome.surface);
    else if (outcome.kind === 'failed') failExecutionOnce(jobId, outcome.error);
    return outcome;
  }, [completeExecutionOnce, failExecutionOnce]);

  return { completeExecutionOnce, failExecutionOnce, finishFromServer };
}
