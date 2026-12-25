/**
 * REST polling fallback (Job-History style).
 *
 * The globally-mounted useTracePolling (SSEConnectionManager) polls /traces +
 * /executions for any job announced via the 'jobCreated' event (dispatched in
 * handleStartExecutionStream) and re-emits the results as window events.
 * ChatMode consumes them here so memory/Genie/tool traces + completion show up
 * even when the Databricks Apps HTTP/2 proxy kills the SSE stream.
 *
 * Every handler routes by the job's OWNER (jobOwnerOf), never by the single
 * live `activeExecution` slot: a backgrounded session's run must still render
 * and finalize — and land in ITS session — even though the slot holds a
 * different, foreground run. jobOwnerOf returns null once a job has finalized,
 * so this also drops late duplicates.
 */
import { useEffect } from 'react';
import type { Surface } from '../../../../shared/a2ui/index';
import { useExecutionStore } from '../../store/executionStore';
import { extractA2uiSurface, extractResultText } from '../../utils/resultExtraction';
import { bumpPendingApproval } from './approvalCards';
import { isLateSurface } from './runCompletion';
import type { RunStreamBook } from './runStreamBook';

/** What a run's events are delivered to. */
export interface RunEventSinks {
  processTrace: (message: string, data?: Record<string, unknown>) => void;
  completeExecutionOnce: (jobId: string | undefined, resultText: string, surface?: Surface | null) => void;
  failExecutionOnce: (jobId: string | undefined, error: string) => void;
}

interface PollerDetail {
  jobId?: string;
  trace?: Record<string, unknown>;
  result?: unknown;
  error?: unknown;
}

type PollerHandler = (detail: PollerDetail) => void;

const ownsJob = (jobId: string) => !!useExecutionStore.getState().jobOwnerOf(jobId);

/**
 * A backgrounded session's task output (which carries the rendered
 * deliverable) arrives here when SSE is dead (Databricks Apps) or after its
 * stream was closed by a newer run; gating on the live `activeExecution`
 * dropped it, so the preview was never stashed into its snapshot and vanished
 * on switch-back.
 */
function onTraceUpdate(sinks: RunEventSinks, { jobId, trace }: PollerDetail): void {
  if (!jobId || !trace || !ownsJob(jobId)) return;
  const msg =
    (trace.message as string) ||
    (trace.trace as string) ||
    JSON.stringify(trace);
  sinks.processTrace(msg, trace);
  bumpPendingApproval(jobId);
}

/**
 * jobOwnerOf returns null both for a job that has FINALIZED and for one this
 * workspace never tracked. Only the first can still take a surface: the crew
 * subprocess announces twice on purpose (plain text, then the composed
 * surface), and that second announcement must still land.
 *
 * The distinction matters. Letting an UNTRACKED job through would run
 * finishOnce — marking it finished — while completeExecution bails on the
 * missing owner without posting anything, so the real completion that followed
 * was then blocked as a duplicate and the answer vanished.
 */
function onJobCompleted(book: RunStreamBook, sinks: RunEventSinks, { jobId, result }: PollerDetail): void {
  if (!jobId) return;
  const surface = extractA2uiSurface({ result });
  if (!ownsJob(jobId) && !isLateSurface(book.finishedJobs, jobId, surface)) return;
  sinks.completeExecutionOnce(jobId, extractResultText({ result }), surface);
}

/**
 * The poller hit a definitive 404 loop: the job's row no longer exists for
 * this workspace (deleted, or a different group). Abandon it — drop the running
 * banner + the durable reconnect marker — so neither the poller nor a refresh
 * resurrects it. A no-op once the job is untracked (e.g. the reconnect backstop
 * already abandoned it). Deliberately posts NO chat message: the run isn't a
 * failure.
 */
function onJobNotFound(book: RunStreamBook, { jobId }: PollerDetail): void {
  if (!jobId || !ownsJob(jobId)) return;
  book.jobOwners.delete(jobId);
  useExecutionStore.getState().abandonExecution(jobId);
}

/** The poller's window events, by name. */
export function pollerEventHandlers(book: RunStreamBook, sinks: RunEventSinks): Record<string, PollerHandler> {
  return {
    traceUpdate: (detail) => onTraceUpdate(sinks, detail),
    jobCompleted: (detail) => onJobCompleted(book, sinks, detail),
    jobFailed: ({ jobId, error }) => {
      if (!jobId || !ownsJob(jobId)) return;
      sinks.failExecutionOnce(jobId, (error as string) || 'Execution failed');
    },
    jobStopped: ({ jobId }) => {
      if (!jobId || !ownsJob(jobId)) return;
      sinks.failExecutionOnce(jobId, 'Execution stopped');
    },
    jobNotFound: (detail) => onJobNotFound(book, detail),
  };
}

/** Listen for each named window event; returns the unsubscribe. */
export function listenToWindowEvents(handlers: Record<string, PollerHandler>): () => void {
  const listeners = Object.entries(handlers).map(([name, handle]) => {
    const listener = (e: Event) => handle((e as CustomEvent<PollerDetail | undefined>).detail || {});
    return [name, listener] as const;
  });
  listeners.forEach(([name, listener]) => window.addEventListener(name, listener));
  return () => listeners.forEach(([name, listener]) => window.removeEventListener(name, listener));
}

export function usePollerEvents(book: RunStreamBook, sinks: RunEventSinks): void {
  const { processTrace, completeExecutionOnce, failExecutionOnce } = sinks;
  useEffect(
    () => listenToWindowEvents(
      pollerEventHandlers(book, { processTrace, completeExecutionOnce, failExecutionOnce }),
    ),
    [book, processTrace, completeExecutionOnce, failExecutionOnce],
  );
}
