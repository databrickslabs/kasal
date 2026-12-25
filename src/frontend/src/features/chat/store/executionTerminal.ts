/**
 * Terminal paths for a run: completion, failure, and abandonment. Each one
 * finalizes the run's stream state, routes the outcome to the run's OWNER
 * session, and settles the live slot or the owner's backgrounded snapshot.
 *
 * Finalization is deliberately once-only: a tracked job finalizes exactly once,
 * and a duplicate terminal event (SSE + poller) is a no-op.
 */
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { saveSessionPreview } from '../persistence/sessionApi';
import { parsePreviewContent } from '../utils/preview';
import type { PreviewContent } from '../types/preview';
import type { Surface } from '../../../shared/a2ui/index';
import { clearActiveExecution } from './activeExecutionMarker';
import {
  finalizedJobs,
  forgetRunStreamState,
  jobOwners,
  lastStreamBubble,
  markRunFinalized,
  rememberFinalizedMessage,
  sessionSnapshots,
  streamBubbles,
  streamBuffers,
  streamingSurfaces,
  taskOutputMessages,
  textPainted,
} from './executionRunRegistry';
import { discardStreamPacing } from './executionStreamPacing';
import type { ExecutionGet, ExecutionSet, ExecutionState } from './executionStoreTypes';

/** The slice of a session message the fold scan reads. */
interface FoldableMessage {
  id: string;
  role: string;
  content?: string;
  resultType?: unknown;
}

// Bounded scan for the task-output line the final answer folds into. The limit
// is CANDIDATES (plain messages inspected), not raw list position: traces are
// also assistant messages, so a fixed window counted them and missed the line.
const FOLD_CANDIDATES = 6;
const FOLD_REACH = 300;

/**
 * The id of the plain task-output message the final answer supersedes, or null.
 * Matched by PREFIX (the intermediate may be capped, and may carry a
 * "**Task name** — " header), and only for a message of at least 40 chars so
 * short lines share no prefix by accident.
 */
function findTaskOutputToFold(messages: readonly FoldableMessage[], text: string): string | null {
  let considered = 0;
  for (
    let i = messages.length - 1;
    i >= 0 && i >= messages.length - FOLD_REACH && considered < FOLD_CANDIDATES;
    i -= 1
  ) {
    const message = messages[i];
    // Only a plain task-output line: a rich card carries its own meaning. Cards
    // and traces do NOT count towards the budget.
    if (message.role !== 'assistant' || message.resultType) continue;
    considered += 1;

    const body = (message.content || '')
      .replace(/^\*\*[^*]*\*\*\s+—\s+/, '')
      .replace(/…$/, '')
      .trim();
    if (body.length < 40) continue;
    if (!text.startsWith(body)) continue;
    return message.id;
  }
  return null;
}

/**
 * Fold the final answer into the intermediate message that already showed it,
 * so the same content does not print twice. Returns the id of the message it
 * folded into (the caller registers it), or null when there was nothing to fold.
 */
function supersedeTruncatedTail(sessionId: string | null, fullText: string): string | null {
  const text = (fullText || '').trim();
  if (!text) return null;
  const sessionStore = useSessionStore.getState();
  const messages = sessionStore.messages || [];
  const targetId = findTaskOutputToFold(messages, text);
  if (!targetId) return null;

  // `isStreaming: false` because the folded message is very often the LIVE
  // bubble, whose streamed text is a prefix of the final answer.
  const done = { content: text, isStreaming: false };
  if (sessionId) {
    sessionStore.updateMessageInTargetSession(sessionId, targetId, done);
  } else {
    sessionStore.updateMessage(targetId, done);
  }
  return targetId;
}

/** Drop a session's entry from the switch-back "running job" map. */
export function dropRunningJob(set: ExecutionSet, ownerSession: string): void {
  set((s) => {
    if (!(ownerSession in s.runningJobBySession)) return {};
    const next = { ...s.runningJobBySession };
    delete next[ownerSession];
    return { runningJobBySession: next };
  });
}

/** Everything the completion steps share, computed once from the terminal event. */
interface CompletionContext {
  jobId: string | undefined;
  ownerSession: string | null;
  /** Execution id + composed surface, stamped on the run's message. */
  runExtra: { executionId?: string; resultType?: string; resultData?: Surface } | undefined;
  streamBubbleId: string | undefined;
  bubbleCarriesSurface: boolean;
  readerSawText: boolean;
  isViewingOwner: boolean;
}

/** Preview-only completion: the answer is a previewable deliverable, no chat message. */
function placePreviewOnly(
  set: ExecutionSet,
  ctx: CompletionContext,
  preview: PreviewContent,
): void {
  const { ownerSession, streamBubbleId, isViewingOwner } = ctx;
  const sessionStore = useSessionStore.getState();
  // Only surface the preview pane if the user is currently viewing the session
  // that owns this execution — otherwise it would leak the owner session's HTML
  // into whatever session is on screen now.
  if (isViewingOwner) {
    set((s) => {
      const last = s.previewHistory[s.previewHistory.length - 1];
      const isDup = last && last.type === preview.type && last.data === preview.data;
      const previewHistory = isDup ? s.previewHistory : [...s.previewHistory, preview];
      return {
        previewContent: preview,
        previewOwnerSessionId: ownerSession,
        previewHistory,
        previewIndex: previewHistory.length - 1,
      };
    });
  }
  // Persist preview to IndexedDB so it survives page refreshes
  if (ownerSession) {
    saveSessionPreview(ownerSession, preview);
  }
  // No chat message on this path — just stop the bubble's typing state.
  if (streamBubbleId && ownerSession) {
    sessionStore.updateMessageInTargetSession(ownerSession, streamBubbleId, {
      isStreaming: false,
    });
  }
}

/**
 * Fold the run's text into the task-output message it superseded, if any.
 * Returns the folded message id, or null. Also clears the registered task-output
 * entry for the job, whichever way it resolves.
 */
function foldAnswerIntoTaskOutput(
  ctx: CompletionContext,
  resultText: string,
): string | null {
  const { jobId, ownerSession } = ctx;
  const registeredId = jobId ? taskOutputMessages.get(jobId) : undefined;
  if (jobId) taskOutputMessages.delete(jobId);

  if (resultText && registeredId) {
    // `isStreaming: false` on EVERY supersede path — the message the fold lands
    // on is frequently the live bubble itself.
    const done = { content: resultText, isStreaming: false };
    const sessionStore = useSessionStore.getState();
    if (ownerSession) {
      sessionStore.updateMessageInTargetSession(ownerSession, registeredId, done);
    } else {
      sessionStore.updateMessage(registeredId, done);
    }
    return registeredId;
  }
  return supersedeTruncatedTail(ownerSession, resultText);
}

/**
 * The folded message takes over the run's execution id and composed surface,
 * unless the live bubble already shows this run's streamed surface — then the
 * deck has a home and copying it here would render it twice.
 */
function carryRunExtraOntoFold(ctx: CompletionContext, foldedId: string): void {
  const { jobId, ownerSession, runExtra, bubbleCarriesSurface, streamBubbleId } = ctx;
  const sessionStore = useSessionStore.getState();
  const surfaceHasAHome = bubbleCarriesSurface && streamBubbleId;
  if (runExtra && !surfaceHasAHome) {
    if (ownerSession) {
      sessionStore.updateMessageInTargetSession(ownerSession, foldedId, runExtra);
    } else {
      sessionStore.updateMessage(foldedId, runExtra);
    }
  } else if (jobId && surfaceHasAHome && ownerSession) {
    // The execution id still belongs on the folded answer.
    sessionStore.updateMessageInTargetSession(ownerSession, foldedId, { executionId: jobId });
  }
}

/** Post or update the run's answer text as a chat message (non-preview completion). */
function placeAnswerText(
  ctx: CompletionContext,
  resultText: string,
  surface: Surface | undefined,
): void {
  const { jobId, ownerSession, runExtra, streamBubbleId, readerSawText } = ctx;
  // A composed surface is the canonical rendering of the answer, so the raw text
  // is dropped when one exists — but ONLY when the reader never saw that text.
  const body = surface && !readerSawText ? '' : resultText;
  const sessionStore = useSessionStore.getState();

  // The last task's output already printed this: fold into that message rather
  // than printing it a second time.
  const foldedId = foldAnswerIntoTaskOutput(ctx, resultText);
  if (foldedId) {
    // A bubble left open by an earlier task must still stop claiming to be typing.
    if (streamBubbleId && streamBubbleId !== foldedId && ownerSession) {
      sessionStore.updateMessageInTargetSession(ownerSession, streamBubbleId, {
        isStreaming: false,
      });
    }
    carryRunExtraOntoFold(ctx, foldedId);
    // Register the message we folded into, so a late surface attaches to it.
    rememberFinalizedMessage(jobId, ownerSession, foldedId);
  } else if (streamBubbleId && ownerSession) {
    // Finalize the live bubble in place — no flicker, no duplicate.
    sessionStore.updateMessageInTargetSession(ownerSession, streamBubbleId, {
      content: body,
      isStreaming: false,
      ...(runExtra ?? {}),
    });
    rememberFinalizedMessage(jobId, ownerSession, streamBubbleId);
  } else if (ownerSession) {
    const id = sessionStore.addMessageToTargetSession(ownerSession, 'assistant', body, runExtra);
    rememberFinalizedMessage(jobId, ownerSession, id);
  } else {
    const id = sessionStore.addMessage('assistant', body, runExtra);
    rememberFinalizedMessage(jobId, null, id);
  }
}

/**
 * Completion with NO terminal text: nothing is posted for it. The run is still
 * registered (no message id), so a surface composed afterwards posts its own
 * message — see attachLateSurface.
 */
function placeEmptyResult(ctx: CompletionContext): void {
  const { jobId, ownerSession, runExtra, streamBubbleId } = ctx;
  if (streamBubbleId && ownerSession) {
    // Streamed text exists but the terminal result is empty — keep the streamed
    // answer rather than replacing it with nothing.
    useSessionStore.getState().updateMessageInTargetSession(ownerSession, streamBubbleId, {
      isStreaming: false,
      ...(runExtra ?? {}),
    });
    rememberFinalizedMessage(jobId, ownerSession, streamBubbleId);
  } else {
    rememberFinalizedMessage(jobId, ownerSession, null);
  }
}

/** Settle the live slot when the viewed session owned the run. */
function settleViewedRun(
  set: ExecutionSet,
  ownerSession: string | null,
  activeExecution: ExecutionState['activeExecution'],
): void {
  set({
    activeExecution: activeExecution ? { ...activeExecution, status: 'completed' } : null,
    isExecuting: false,
    executionContext: null,
    isLoading: false,
    executionOwnerSessionId: null,
    // Keep the live feed so the finished preview can show the run timeline
    // collapsed above the result; just stop the elapsed timer.
    runStartedAt: null,
  });
  if (ownerSession) sessionSnapshots.delete(ownerSession);
}

/**
 * Finalize a backgrounded session's snapshot for switch-back. Preserves any
 * preview already parked by this run's task outputs, since the final result
 * often carries no preview of its own.
 */
function settleBackgroundedRun(
  set: ExecutionSet,
  ownerSession: string,
  preview: PreviewContent | null,
): void {
  const prevSnap = sessionSnapshots.get(ownerSession);
  const prevHistory = prevSnap?.previewHistory ?? [];
  let nextHistory = prevHistory;
  if (preview) {
    const last = prevHistory[prevHistory.length - 1];
    nextHistory = last && last.type === preview.type && last.data === preview.data
      ? prevHistory
      : [...prevHistory, preview];
  }
  const nextPreview = preview ?? prevSnap?.previewContent ?? null;
  sessionSnapshots.set(ownerSession, {
    activeExecution: null,
    isExecuting: false,
    isGenerating: false,
    isLoading: false,
    executionContext: null,
    previewContent: nextPreview,
    previewHistory: nextHistory,
    previewIndex: Math.max(0, nextHistory.length - 1),
  });
  // Only clear the live slot's owner if the job that finished is the one it
  // holds — a DIFFERENT (backgrounded) session finishing must not blank the
  // currently-viewed session's running banner.
  set((s) => (s.executionOwnerSessionId === ownerSession ? { executionOwnerSessionId: null } : {}));
}

/** What a terminal path needs to know about the run's live stream, read once. */
interface RunStreamState {
  readerSawText: boolean;
  streamBubbleId: string | undefined;
  bubbleCarriesSurface: boolean;
}

/**
 * Settle the run's stream state at its terminal event and release it.
 *
 * The order is load-bearing: the reader-saw-text flag is read BEFORE the pacing
 * flush (text still queued counts), and the bubble id AFTER it (the flush can open
 * the bubble). Then the per-run state is forgotten and the job marked finalized.
 */
function settleRunStream(jobId: string | undefined): RunStreamState {
  if (!jobId) {
    return { readerSawText: false, streamBubbleId: undefined, bubbleCarriesSurface: false };
  }
  const readerSawText = Boolean(textPainted.has(jobId) || streamBuffers.get(jobId));
  discardStreamPacing(jobId, true);
  // The live bubble, or the last one this job painted if a task boundary closed it.
  const streamBubbleId = streamBubbles.get(jobId) ?? lastStreamBubble.get(jobId);
  const bubbleCarriesSurface = Boolean(streamingSurfaces.get(jobId));
  forgetRunStreamState(jobId);
  // Terminal: a task_completed trace arriving after this is stale.
  markRunFinalized(jobId);
  return { readerSawText, streamBubbleId, bubbleCarriesSurface };
}

/** The run is over: drop its persisted reconnect marker and switch-back entry. */
function releaseRunOwner(set: ExecutionSet, ownerSession: string | null): void {
  if (!ownerSession) return;
  clearActiveExecution(ownerSession);
  dropRunningJob(set, ownerSession);
}

/** Route a terminal result to its message(s); returns the preview it parsed, if any. */
function routeRunOutcome(
  set: ExecutionSet,
  ctx: CompletionContext,
  resultText: string,
  surface: Surface | undefined,
): PreviewContent | null {
  if (!resultText) {
    placeEmptyResult(ctx);
    return null;
  }
  const preview = parsePreviewContent(resultText);
  // A composed A2UI surface is the canonical rich rendering and MUST render
  // inline on the message; never divert to the hidden preview pane when one exists.
  if (preview && !surface) {
    placePreviewOnly(set, ctx, preview);
  } else {
    placeAnswerText(ctx, resultText, surface);
  }
  return preview;
}

/**
 * Finalize a run with its terminal result. See the store's `completeExecution`
 * action for the routing and once-only contract.
 */
export function completeRun(
  set: ExecutionSet,
  get: ExecutionGet,
  resultText: string,
  jobId?: string,
  surface?: Surface,
): void {
  const state = get();
  // Route to the job's OWNER (parallel sessions), falling back to the single
  // live owner for the legacy no-jobId path.
  const ownerSession = (jobId ? jobOwners.get(jobId) : undefined) ?? state.executionOwnerSessionId;
  if (jobId) {
    if (!jobOwners.has(jobId)) return;
    jobOwners.delete(jobId);
  }
  const { readerSawText, streamBubbleId, bubbleCarriesSurface } = settleRunStream(jobId);
  const isViewingOwner = useSessionStore.getState().currentSessionId === ownerSession;
  // Anchor the run's message to its execution, and render a composed A2UI
  // surface inline on the message (the preview pane is opt-in).
  const runExtra =
    jobId || surface
      ? {
          ...(jobId ? { executionId: jobId } : {}),
          ...(surface ? { resultType: 'a2ui', resultData: surface } : {}),
        }
      : undefined;

  releaseRunOwner(set, ownerSession);

  const ctx: CompletionContext = {
    jobId,
    ownerSession,
    runExtra,
    streamBubbleId,
    bubbleCarriesSurface,
    readerSawText,
    isViewingOwner,
  };
  const preview = routeRunOutcome(set, ctx, resultText, surface);

  if (isViewingOwner) {
    settleViewedRun(set, ownerSession, state.activeExecution);
  } else if (ownerSession) {
    settleBackgroundedRun(set, ownerSession, preview);
  }
}

/** Post the failure as its own chat message, stamped with the run. */
function postRunFailure(ownerSession: string | null, jobId: string | undefined, error: string): void {
  const sessionStore = useSessionStore.getState();
  // Stamped with the run, so a reload can tell this run was already reported.
  const failExtra = jobId ? { executionId: jobId } : undefined;
  const failText = `Execution failed: ${error}`;
  if (ownerSession) {
    sessionStore.addMessageToTargetSession(ownerSession, 'assistant', failText, failExtra);
  } else {
    sessionStore.addMessage('assistant', failText, failExtra);
  }
}

/** Settle the live slot when the viewed session owned the failed run. */
function settleViewedFailure(
  set: ExecutionSet,
  ownerSession: string | null,
  activeExecution: ExecutionState['activeExecution'],
): void {
  set({
    activeExecution: activeExecution ? { ...activeExecution, status: 'failed' } : null,
    isExecuting: false,
    executionContext: null,
    isLoading: false,
    executionOwnerSessionId: null,
    runStartedAt: null,
  });
  if (ownerSession) sessionSnapshots.delete(ownerSession);
}

/**
 * Snapshot a backgrounded failed run. Keep any preview the run produced before
 * failing so switch-back still shows partial output rather than a blank pane.
 */
function settleBackgroundedFailure(set: ExecutionSet, ownerSession: string): void {
  const prevSnap = sessionSnapshots.get(ownerSession);
  sessionSnapshots.set(ownerSession, {
    activeExecution: null,
    isExecuting: false,
    isGenerating: false,
    isLoading: false,
    executionContext: null,
    previewContent: prevSnap?.previewContent ?? null,
    previewHistory: prevSnap?.previewHistory,
    previewIndex: prevSnap?.previewIndex,
  });
  // Only clear the live slot's owner if it belongs to the job that failed.
  set((s) => (s.executionOwnerSessionId === ownerSession ? { executionOwnerSessionId: null } : {}));
}

/**
 * Finalize a run as failed. Posts the failure as its own message and settles the
 * same way completion does. See the store's `failExecution` action.
 */
export function failRun(
  set: ExecutionSet,
  get: ExecutionGet,
  error: string,
  jobId?: string,
): void {
  const state = get();
  const ownerSession = (jobId ? jobOwners.get(jobId) : undefined) ?? state.executionOwnerSessionId;
  if (jobId) {
    if (!jobOwners.has(jobId)) return; // already finalized — no-op
    jobOwners.delete(jobId);
  }
  // Keep whatever streamed before the failure — it is often the only clue.
  const { streamBubbleId } = settleRunStream(jobId);
  const isViewingOwner = useSessionStore.getState().currentSessionId === ownerSession;
  // Stop the live bubble's typing state; the error posts as its own message.
  if (streamBubbleId && ownerSession) {
    useSessionStore.getState().updateMessageInTargetSession(ownerSession, streamBubbleId, {
      isStreaming: false,
    });
  }

  releaseRunOwner(set, ownerSession);
  postRunFailure(ownerSession, jobId, error);

  if (isViewingOwner) {
    settleViewedFailure(set, ownerSession, state.activeExecution);
  } else if (ownerSession) {
    settleBackgroundedFailure(set, ownerSession);
  }
}

/**
 * Abandon a tracked job whose execution row no longer exists. Posts NO chat
 * message: the run isn't a failure, it's just gone. See the store's
 * `abandonExecution` action.
 */
export function abandonRun(set: ExecutionSet, get: ExecutionGet, jobId: string): void {
  // Untracked or already finalized — a clean no-op.
  const ownerSession = jobOwners.get(jobId);
  if (!jobId || ownerSession === undefined) return;
  // Abandoned: the run is gone, so queued text has nowhere to land.
  discardStreamPacing(jobId, false);
  forgetRunStreamState(jobId);
  finalizedJobs.delete(jobId);
  jobOwners.delete(jobId);

  // Drop the durable reconnect marker + switch-back entry so neither a page
  // refresh nor a session switch re-detects and re-polls this dead job.
  clearActiveExecution(ownerSession);
  dropRunningJob(set, ownerSession);

  // Clear the running banner / Stop button. If the dead job holds the live
  // slot, reset it; otherwise scrub the backgrounded session's snapshot.
  const state = get();
  const ownsLiveSlot =
    state.executionOwnerSessionId === ownerSession ||
    state.activeExecution?.jobId === jobId;
  if (ownsLiveSlot) {
    set({
      activeExecution: null,
      isExecuting: false,
      isLoading: false,
      executionContext: null,
      executionOwnerSessionId: null,
      runStartedAt: null,
    });
    sessionSnapshots.delete(ownerSession);
    return;
  }
  const prevSnap = sessionSnapshots.get(ownerSession);
  if (prevSnap) {
    sessionSnapshots.set(ownerSession, {
      ...prevSnap,
      activeExecution: null,
      isExecuting: false,
      isGenerating: false,
      isLoading: false,
    });
  }
}
