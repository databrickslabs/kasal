/**
 * Reconnect to a still-running crew after a page refresh or a session switch.
 *
 * The in-memory store is wiped on reload, so without this the Stop button (and
 * live updates) vanish even though the backend job is still running. The
 * running job is persisted per session in IndexedDB; when a session becomes
 * active we read it (async), re-attach the SSE stream + execution state, and
 * verify status. Attempted once per session activation (covers refresh on the
 * running session, and switching to it afterwards).
 */
import { useEffect } from 'react';
import type { Execution } from '../../types/execution';
import { getExecutionStatus } from '../../api/executions';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { clearActiveExecution, readActiveExecution } from '../../store/activeExecutionMarker';
import { conversationHasAnswer, TERMINAL_RUN_STATUSES, type RunOutcome } from '../../utils/runOutcome';
import type { RunStreamBook } from './runStreamBook';
import type { ExecutionStream, StartStreamOptions } from './startExecutionStream';

interface ReconnectDeps {
  book: RunStreamBook;
  handleStartExecutionStream: (jobId: string, sessionId?: string, opts?: StartStreamOptions) => void;
  executionStream: ExecutionStream;
  finishFromServer: (jobId: string) => Promise<RunOutcome>;
}

interface ReconnectAttempt extends ReconnectDeps {
  sid: string;
  /** The job the in-memory store already knows is running for this session. */
  known: string | undefined;
  isCancelled: () => boolean;
}

/**
 * Nothing to reconnect when an attempt for this session is already in flight,
 * when this session's run is already showing as active (snapshot restore
 * handled it), or when a DIFFERENT run holds the live slot (don't clobber it).
 */
function needsReconnect(book: RunStreamBook, sid: string): boolean {
  if (book.reconnecting === sid) return false;
  const st = useExecutionStore.getState();
  if (st.executionOwnerSessionId === sid && (st.isExecuting || st.isGenerating)) return false;
  return !st.activeExecution;
}

/**
 * Re-check after the async marker read: still on this session, still nothing
 * active, not already proven gone (the marker clear is async, so a stale re-read
 * could resurrect a dead job otherwise), and the effect was not torn down.
 */
function canReattach(attempt: ReconnectAttempt, jobId: string | null | undefined): jobId is string {
  if (!jobId || useSessionStore.getState().currentSessionId !== attempt.sid) return false;
  if (useExecutionStore.getState().activeExecution) return false;
  if (attempt.book.deadJobs.has(jobId)) return false;
  return !attempt.isCancelled();
}

/** Only a definitively-terminal status counts, and only for the job still in the live slot. */
function finishedWhileAway(exec: Execution | undefined, jobId: string): boolean {
  const status = String(exec?.status || '').toLowerCase();
  const finished = TERMINAL_RUN_STATUSES.includes(status);
  return finished && useExecutionStore.getState().activeExecution?.jobId === jobId;
}

/**
 * A crew composes its deck AFTER completing, so without a surface the replayed
 * stream stays open a while for it.
 */
function settleStream(executionStream: ExecutionStream, outcome: RunOutcome): void {
  if (outcome.kind === 'completed' && !outcome.surface) executionStream.awaitLateSurface();
  else if (outcome.kind !== 'running') executionStream.stopStream();
}

/**
 * Already answered (only the marker's DELETE was lost): drop the stale running
 * state so the Stop button doesn't linger. We finalized this job directly (it
 * was already done) — drop its owner mapping so a late poller event can't
 * re-post a completion, and drop the Zustand switch-back entry so we don't
 * re-detect a dead run.
 */
function dropStaleRunningState({ executionStream, sid }: ReconnectAttempt, jobId: string): void {
  executionStream.stopStream();
  useExecutionStore.setState({
    isExecuting: false,
    isLoading: false,
    activeExecution: null,
    executionOwnerSessionId: null,
  });
  clearActiveExecution(sid);
  useExecutionStore.getState().clearJobOwner(jobId);
  useExecutionStore.setState((s) => {
    if (!(sid in s.runningJobBySession)) return {};
    const next = { ...s.runningJobBySession };
    delete next[sid];
    return { runningJobBySession: next };
  });
}

/**
 * A 404 means the run no longer exists for this workspace (deleted, or it
 * belongs to a group you no longer have selected). Without this, the optimistic
 * running state + the IndexedDB reconnect marker persist, so the global poller
 * hammers /executions + /traces every 2s with 404s and the NEXT refresh
 * re-detects the dead job and resumes the storm. Treat it as terminal: stop the
 * stream and abandon the job (clears the marker + the running banner).
 */
function abandonMissingRun({ book, executionStream }: ReconnectAttempt, jobId: string): void {
  book.deadJobs.add(jobId);
  executionStream.stopStream();
  book.jobOwners.delete(jobId);
  useExecutionStore.getState().abandonExecution(jobId);
  // handleStartExecutionStream dispatched 'jobCreated', arming the global
  // poller's grace timer. Tell it to stand down now so it never starts
  // hammering this dead job (no residual 404 tail).
  window.dispatchEvent(new CustomEvent('jobNotFound', { detail: { jobId } }));
}

function isNotFound(err: unknown): boolean {
  return (err as { response?: { status?: number } })?.response?.status === 404;
}

export async function reconnectSession(attempt: ReconnectAttempt): Promise<void> {
  const { book, sid } = attempt;
  // The Zustand store first (survives session switches in memory), then the
  // IndexedDB marker (covers refresh, where the in-memory store was wiped).
  const jobId = attempt.known || (await readActiveExecution(sid));
  if (!canReattach(attempt, jobId)) {
    book.reconnecting = null;
    return;
  }
  // Restore the running state OPTIMISTICALLY so the Stop button reappears
  // immediately, and re-attach the SSE stream (its replay buffer + future
  // events drive live updates and completion). Deliberately NOT gated on a
  // status fetch — if that fetch failed or returned an unexpected shape, the
  // Stop button would vanish even though the crew is still running.
  attempt.handleStartExecutionStream(jobId, sid, { preservePreview: true });

  // Backstop: if the job had ALREADY finished before the refresh, finish it
  // here; anything else keeps the optimistic state for the SSE stream to resolve.
  try {
    const exec = await getExecutionStatus(jobId);
    if (!finishedWhileAway(exec, jobId)) return;
    book.deadJobs.add(jobId);
    // It ended while nobody was watching, so its answer may not be in the
    // conversation yet: post the stored one (once — finishOnce and the job
    // owner guard a replay or poller delivering it too).
    const answered = book.finishedJobs.has(jobId)
      || conversationHasAnswer(useSessionStore.getState().messages, jobId);
    if (answered) dropStaleRunningState(attempt, jobId);
    else settleStream(attempt.executionStream, await attempt.finishFromServer(jobId));
  } catch (err) {
    // Any error other than a 404 (offline / 5xx / transient) keeps the
    // optimistic state — the SSE stream / next poll stays the source of truth.
    if (isNotFound(err)) abandonMissingRun(attempt, jobId);
  } finally {
    // Allow a future switch-back to re-detect (the guard is per-attempt, not
    // once-ever) — this is what makes switching away and returning restore the
    // monitoring, like a refresh does.
    book.reconnecting = null;
  }
}

export function useRunReconnect(currentSessionId: string | null, deps: ReconnectDeps): void {
  const { book, handleStartExecutionStream, executionStream, finishFromServer } = deps;
  useEffect(() => {
    const sid = currentSessionId;
    if (!sid || !needsReconnect(book, sid)) return;
    const known = useExecutionStore.getState().runningJobBySession[sid];
    book.reconnecting = sid;
    // Cancelled on unmount so an in-flight reconnect never re-attaches after the
    // component is gone (also keeps tests isolated: a prior render's pending
    // async can't fire startExecution into the next test).
    let cancelled = false;
    void reconnectSession({
      book, sid, known, isCancelled: () => cancelled,
      handleStartExecutionStream, executionStream, finishFromServer,
    });
    return () => { cancelled = true; book.reconnecting = null; };
  }, [book, currentSessionId, handleStartExecutionStream, executionStream, finishFromServer]);
}
