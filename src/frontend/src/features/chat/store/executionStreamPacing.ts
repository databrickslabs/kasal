/**
 * Live token-stream painting for a run: the paced painter, the bubble it paints
 * into, and the flush/discard paths every terminal state goes through.
 *
 * Chunks used to be painted the instant an SSE frame arrived. The backend
 * coalesces tokens, so what reached the eye was a burst. Frames are buffered per
 * job and drained on a rAF tick at a fixed character budget, so text flows at a
 * readable, steady rate. The buffer only ever DELAYS text: nothing is dropped,
 * and every terminal path flushes what remains.
 */
import { useSessionStore } from '../../../app/sessions/sessionStore';
import {
  jobOwners,
  lastStreamBubble,
  streamBubbles,
  streamBubbleSeq,
  streamBuffers,
  streamTimers,
  textPainted,
} from './executionRunRegistry';

// ~55 chars per frame ≈ 3.3k/s at 60fps: faster than anyone reads, slow enough
// to look continuous. Tunable in one place if it feels off in the live app.
export const STREAM_CHARS_PER_TICK = 55;

/**
 * Create the bubble for a job's live output, with its first text (or card)
 * already in place.
 *
 * The bubble is CREATED WITH its first text, never empty-then-updated: addMessage
 * persists fire-and-forget, so an empty insert could land AFTER the update that
 * carried the content and overwrite the row with ''. A card rides along at
 * creation too, because the messages API rejects empty content.
 *
 * Shared by the two things that can be first: streamed TEXT, and a streamed
 * A2UI surface (the instant deck shell can arrive before any token).
 */
export function ensureStreamBubble(
  jobId: string,
  initialText = '',
  card?: { resultType: string; resultData: unknown },
): string {
  const existing = streamBubbles.get(jobId);
  if (existing) return existing;
  // Route by the job's OWNER, not by what is on screen, so a run that finishes
  // while the reader is elsewhere lands in its own conversation.
  const owner = jobOwners.get(jobId);
  // The id carries a sequence: a crew closes the bubble at each task boundary so
  // the NEXT task's tokens open a fresh one below its own header.
  const seq = (streamBubbleSeq.get(jobId) ?? 0) + 1;
  streamBubbleSeq.set(jobId, seq);
  const bubbleId = `stream-${jobId}-${seq}`;
  streamBubbles.set(jobId, bubbleId);
  lastStreamBubble.set(jobId, bubbleId);
  const extra = { id: bubbleId, isStreaming: true, ...(card ?? {}) };
  const sessionStore = useSessionStore.getState();
  if (owner) sessionStore.addMessageToTargetSession(owner, 'assistant', initialText, extra);
  else sessionStore.addMessage('assistant', initialText, extra);
  return bubbleId;
}

/** Paint `text` into this job's bubble, opening one if needed. */
export function paintStreamText(jobId: string, text: string): void {
  textPainted.add(jobId);
  const existing = streamBubbles.get(jobId);
  if (existing) {
    useSessionStore.getState().appendToMessage(existing, text);
    return;
  }
  ensureStreamBubble(jobId, text);
}

/** Drain a job's buffer into its bubble immediately (no pacing). */
export function flushStreamBuffer(jobId: string): void {
  const timer = streamTimers.get(jobId);
  if (timer !== undefined) {
    cancelAnimationFrame(timer);
    streamTimers.delete(jobId);
  }
  const pending = streamBuffers.get(jobId);
  streamBuffers.delete(jobId);
  if (pending) paintStreamText(jobId, pending);
}

/**
 * Stop pacing a job. `flush` paints whatever is still queued (terminal paths
 * that keep the bubble); otherwise the queue is dropped (the bubble is gone).
 */
export function discardStreamPacing(jobId: string, flush: boolean): void {
  if (flush) {
    flushStreamBuffer(jobId);
    streamBubbleSeq.delete(jobId);
    return;
  }
  const timer = streamTimers.get(jobId);
  if (timer !== undefined) cancelAnimationFrame(timer);
  streamTimers.delete(jobId);
  streamBuffers.delete(jobId);
  streamBubbleSeq.delete(jobId);
}

/** Take the next paced slice from `pending`, breaking on whitespace when one is near the budget. */
function nextPacedSlice(pending: string): number {
  // Break on whitespace when one is near the budget so words are not sliced
  // mid-token — a word appearing letter by letter reads as a glitch.
  let take = Math.min(STREAM_CHARS_PER_TICK, pending.length);
  if (take < pending.length) {
    const nextBreak = pending.slice(take, take + 20).search(/\s/);
    if (nextBreak >= 0) take += nextBreak + 1;
  }
  return take;
}

/**
 * Queue text for the paced painter. The bubble is opened lazily on the first
 * tick that actually has something to paint, so an empty bubble never appears
 * ahead of its content.
 */
export function enqueueStreamText(jobId: string, chunk: string): void {
  streamBuffers.set(jobId, (streamBuffers.get(jobId) ?? '') + chunk);
  if (streamTimers.has(jobId)) return;

  const tick = () => {
    streamTimers.delete(jobId);
    const pending = streamBuffers.get(jobId) ?? '';
    if (!pending) return;
    const take = nextPacedSlice(pending);
    paintStreamText(jobId, pending.slice(0, take));
    const rest = pending.slice(take);
    if (rest) {
      streamBuffers.set(jobId, rest);
      streamTimers.set(jobId, requestAnimationFrame(tick));
    } else {
      streamBuffers.delete(jobId);
    }
  };
  streamTimers.set(jobId, requestAnimationFrame(tick));
}
