/**
 * A2UI surface handling for a run: folding a streamed surface delta onto the
 * run's live bubble, and attaching a surface that arrives after the run already
 * finalized.
 */
import { applyA2uiMessage } from '../../../shared/a2ui/stream';
import type { A2uiMessage } from '../../../shared/a2ui/stream';
import type { Surface } from '../../../shared/a2ui/index';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import type { ExecutionGet, ExecutionSet } from './executionStoreTypes';
import {
  finalizedRunMessages,
  jobOwners,
  lastStreamBubble,
  lastSurfaceSeq,
  RETRACTABLE_SURFACE_KINDS,
  streamBubbles,
  streamBuffers,
  streamingSurfaces,
  surfaceLedRuns,
  textPainted,
} from './executionRunRegistry';
import { ensureStreamBubble } from './executionStreamPacing';

/** Replay guard: returns false for a delta already applied (reconnect replays). */
function acceptSurfaceSeq(jobId: string, seq: number | undefined): boolean {
  if (typeof seq !== 'number') return true;
  const seen = lastSurfaceSeq.get(jobId);
  if (seen !== undefined && seq <= seen) return false;
  lastSurfaceSeq.set(jobId, seq);
  return true;
}

/**
 * Decide whether a surface now LEADS the run (silencing the prose), or hands it
 * back to prose (a retraction). Only an instant surface that cannot be taken back
 * leads; a dashboard or document may be dropped to text, so its prose keeps
 * streaming underneath.
 */
function updateSurfaceLead(jobId: string, next: Surface | null, hadBubble: boolean): void {
  if (next && !hadBubble && !textPainted.has(jobId) && !streamBuffers.get(jobId)) {
    if (!RETRACTABLE_SURFACE_KINDS.has(next.surfaceKind)) {
      surfaceLedRuns.add(jobId);
    }
  }
  // A retraction hands the run back to prose — let the text through again.
  if (!next) surfaceLedRuns.delete(jobId);
}

/** Write the surface (or its retraction) onto the bubble, routed to the owner. */
function writeSurfaceToBubble(jobId: string, bubbleId: string, next: Surface | null): void {
  const sessionStore = useSessionStore.getState();
  const owner = jobOwners.get(jobId);
  // A retraction takes the surface off the bubble but leaves the TEXT: the
  // reader has been reading it the whole time.
  const update = next
    ? { resultType: 'a2ui', resultData: next }
    : { resultType: undefined, resultData: undefined };
  if (owner) sessionStore.updateMessageInTargetSession(owner, bubbleId, update);
  else sessionStore.updateMessage(bubbleId, update);
}

/**
 * The preview pane FOLLOWS a live surface it was opened from. Without this it
 * held a frozen click-time snapshot while the inline copy kept streaming.
 */
function syncPreviewPaneToSurface(
  set: ExecutionSet,
  get: ExecutionGet,
  bubbleId: string,
  next: Surface | null,
): void {
  const paneState = get();
  if (!paneState.previewPaneOpen || paneState.previewSourceMessageId !== bubbleId) return;
  if (!next) {
    get().clearPreview();
    return;
  }
  const data = JSON.stringify(next);
  set((st) => {
    const history = [...st.previewHistory];
    if (st.previewIndex >= 0 && st.previewIndex < history.length) {
      history[st.previewIndex] = { ...history[st.previewIndex], type: 'ui', data };
    }
    return {
      previewContent: { ...(st.previewContent ?? { type: 'ui' }), type: 'ui', data },
      previewHistory: history,
    };
  });
}

/**
 * Fold one streamed A2UI message into a run's surface and paint it onto the
 * run's live bubble (see the store's `applySurfaceDelta` action doc).
 */
export function applySurfaceDeltaToRun(
  set: ExecutionSet,
  get: ExecutionGet,
  jobId: string | undefined,
  message: A2uiMessage,
  seq?: number,
): void {
  if (!jobId || !message) return;
  // Replay-safe: the reconnect after a session switch re-sends every snapshot.
  if (!acceptSurfaceSeq(jobId, seq)) return;
  // No owner, no paint: opening a bubble for an unattributable run writes it into
  // whichever conversation happens to be on screen.
  if (!jobOwners.get(jobId)) return;
  const prev = streamingSurfaces.get(jobId) ?? null;
  const next = applyA2uiMessage(prev, message);
  if (next === prev) return; // a message the reducer could not use
  streamingSurfaces.set(jobId, next);

  // `streamBubbles` first, then `lastStreamBubble` — the same order completion
  // uses. Only OPEN a bubble for a surface that exists: a retraction with no
  // bubble has nothing to take back.
  const hadBubble = Boolean(streamBubbles.get(jobId) ?? lastStreamBubble.get(jobId));
  updateSurfaceLead(jobId, next, hadBubble);

  const bubbleId =
    streamBubbles.get(jobId) ??
    lastStreamBubble.get(jobId) ??
    (next ? ensureStreamBubble(jobId, '', { resultType: 'a2ui', resultData: next }) : undefined);
  if (!bubbleId) return;

  writeSurfaceToBubble(jobId, bubbleId, next);
  syncPreviewPaneToSurface(set, get, bubbleId, next);
}

/**
 * Attach a surface that arrived AFTER its run had already finalized. Returns true
 * when it landed. See the store's `attachSurface` action doc.
 */
export function attachLateSurface(
  jobId: string | undefined,
  surface: Surface,
  resultText?: string,
): boolean {
  if (!jobId || !surface) return false;
  const target = finalizedRunMessages.get(jobId);
  if (!target) return false;
  finalizedRunMessages.delete(jobId); // one late surface per run
  const sessionStore = useSessionStore.getState();

  // Nothing to update: the run finished with no readable text, so it posted no
  // message. The surface posts one now, and carries the run's answer text too
  // when one came with it.
  if (!target.messageId) {
    const extra = { executionId: jobId, resultType: 'a2ui', resultData: surface };
    const body = (resultText || '').trim();
    if (target.sessionId) {
      sessionStore.addMessageToTargetSession(target.sessionId, 'assistant', body, extra);
    } else {
      sessionStore.addMessage('assistant', body, extra);
    }
    return true;
  }

  // There IS text, and it stays: never take away something the reader has
  // already seen. The surface rides onto the existing message.
  const update = { resultType: 'a2ui', resultData: surface };
  if (target.sessionId) {
    sessionStore.updateMessageInTargetSession(target.sessionId, target.messageId, update);
  } else {
    sessionStore.updateMessage(target.messageId, update);
  }
  return true;
}
