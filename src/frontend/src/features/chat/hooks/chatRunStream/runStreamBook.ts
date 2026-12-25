/**
 * The bookkeeping a chat workspace keeps about the runs it is streaming.
 *
 * One mutable object per mounted workspace (see useRunStreamBook). Nothing
 * outside the run-stream hooks reads it, so it is plain data rather than store
 * state: every field is either a de-dupe set or a routing table.
 */
import { useRef } from 'react';
import type { ChatMessage } from '../../types/chat';
import { useSessionStore } from '../../../../app/sessions/sessionStore';

/** The chat pill a paired tool event renders into. */
export interface TracePill {
  messageId: string;
  /** True once the richer tool_result has been rendered into it. */
  resolved: boolean;
}

export interface RunStreamBook {
  /**
   * Collapse paired tool events (tool_usage + matching *_run) into a single
   * chat pill keyed by matchKey, regardless of which order they arrive in.
   */
  tracePills: Map<string, TracePill>;
  /**
   * Trace DB ids already rendered this run. The live SSE stream and the REST
   * polling fallback (Job-History style) can both deliver the same trace; this
   * guarantees each trace renders exactly once regardless of transport.
   */
  seenTraceIds: Set<number>;
  /**
   * jobId -> label of the last task header posted, so a trace redelivered by
   * the polling fallback does not post a duplicate header (or split the bubble).
   */
  taskHeaders: Map<string, string>;
  /**
   * Task names that already got a header, so task_completed renders only the
   * body instead of repeating the name it was announced under.
   */
  headedTasks: Set<string>;
  /**
   * jobId -> the session that STARTED that job. Every trace/output carries its
   * job_id, so we attribute it to the right session even when runs overlap or
   * the user switched away — instead of trusting the single global "current
   * owner" slot, which mis-routes one session's output into another.
   */
  jobOwners: Map<string, string>;
  /**
   * The job currently bound to the single live SSE stream (startStream
   * replaces, so only the latest foreground run streams here). The SSE
   * onComplete/onError carry no job id, so we stamp completion with this;
   * backgrounded runs finalize via the REST poller's window events, which DO
   * carry an explicit job id.
   */
  sseJobId: string | undefined;
  /**
   * De-dupe completion across the SSE path and the polling fallback so a run is
   * finished exactly once (completeExecution/failExecution are NOT idempotent —
   * a double call double-posts the result and to the wrong session). Keyed by
   * job id.
   */
  finishedJobs: Set<string>;
  /**
   * Approval ids that already got an inline card, so an SSE replay on
   * reconnect doesn't post the card twice.
   */
  seenApprovals: Set<string>;
  /**
   * In-flight guard so a re-render can't fire a duplicate reconnect for the
   * SAME session while its (async) marker read is pending. Unlike a once-ever
   * Set, this RESETS after each attempt, so switching BACK to a still-running
   * session re-detects and restores it — the bug where switch-away/return lost
   * the monitoring while a refresh (fresh component) brought it back.
   */
  reconnecting: string | null;
  /**
   * Job ids proven gone (a 404 during the reconnect backstop, or finalized as
   * already-finished). Without this the reconnect effect would re-attach the
   * SAME dead job on every re-render: handleStartExecutionStream re-persists the
   * IndexedDB marker, abandonExecution clears activeExecution (removing the
   * re-entry guard) and async-clears the marker — so a re-run that reads the
   * not-yet-cleared marker re-attaches → 404 → abandon → loop (tight render
   * loop, screen flicker, 404 storm). A dead job id never returns (UUIDs), so
   * we never clear it.
   */
  deadJobs: Set<string>;
}

export function createRunStreamBook(): RunStreamBook {
  return {
    tracePills: new Map(),
    seenTraceIds: new Set(),
    taskHeaders: new Map(),
    headedTasks: new Set(),
    jobOwners: new Map(),
    sseJobId: undefined,
    finishedJobs: new Set(),
    seenApprovals: new Set(),
    reconnecting: null,
    deadJobs: new Set(),
  };
}

/** The workspace's book: created once per mount, the same object every render. */
export function useRunStreamBook(): RunStreamBook {
  const ref = useRef<RunStreamBook | null>(null);
  if (ref.current === null) ref.current = createRunStreamBook();
  return ref.current;
}

/**
 * Post an assistant message to the session that owns the run, or to the
 * session on screen when no owner is known.
 */
export function postAssistantMessage(
  ownerSession: string | null | undefined,
  content: string,
  extra?: Partial<ChatMessage>,
): string {
  const sessionStore = useSessionStore.getState();
  return ownerSession
    ? sessionStore.addMessageToTargetSession(ownerSession, 'assistant', content, extra)
    : sessionStore.addMessage('assistant', content, extra);
}

/** Update a message in the owning session, or in the session on screen. */
export function updateAssistantMessage(
  ownerSession: string | null | undefined,
  messageId: string,
  updates: Partial<ChatMessage>,
): void {
  const sessionStore = useSessionStore.getState();
  if (ownerSession) sessionStore.updateMessageInTargetSession(ownerSession, messageId, updates);
  else sessionStore.updateMessage(messageId, updates);
}
