/**
 * Module-level run registries for the chat execution store.
 *
 * Everything here lives OUTSIDE Zustand on purpose: it is routing and streaming
 * bookkeeping that never needs a re-render. The store creator in
 * `executionStore.ts` and the sibling `execution*.ts` modules share these maps,
 * so they live in exactly one place.
 */
import type { Surface } from '../../../shared/a2ui/index';
import type { SessionExecSnapshot } from './executionStoreTypes';

// Per-session snapshots stored outside Zustand to avoid re-renders
export const sessionSnapshots = new Map<string, SessionExecSnapshot>();

// jobId -> owning sessionId, for PARALLEL-SESSION completion routing. The store
// holds a single live "view" slot; this map lets a job that finishes while its
// session is backgrounded resolve its real owner (and land its result/preview
// in that session's snapshot) instead of being dropped or misrouted.
export const jobOwners = new Map<string, string>();

// jobId -> message id of the live token-streaming bubble (SSE `llm_chunk`).
// Same lifecycle discipline as jobOwners: entries die when the job finalizes.
export const streamBubbles = new Map<string, string>();

// The surface each run has streamed SO FAR, keyed by job. Held here rather than
// read back off the message because the reducer needs the previous surface to
// fold the next message into, and the message only carries the rendered result.
export const streamingSurfaces = new Map<string, Surface | null>();

// Runs whose TEXT was actually painted. Distinct from `streamBubbleSeq`, which
// used to stand in for it: a bubble is now also opened by a surface arriving
// first (the instant deck shell), so the sequence counter no longer answers
// "did the reader see prose?".
export const textPainted = new Set<string>();

// Runs a SURFACE led: it was on screen before a single token of prose. Only the
// instant deck shell can do that, which is exactly the case where the prose is
// source material rather than the deliverable.
export const surfaceLedRuns = new Set<string>();

// The highest delta sequence applied per run. Sequence numbers make a
// reconnect's snapshot replay idempotent: already-seen messages are skipped,
// new ones still apply.
export const lastSurfaceSeq = new Map<string, number>();

// Surface kinds the backend may still drop as prose-only (`GATED_SURFACE_KINDS`
// in services/a2ui/stream.py). A shell for one of these is provisional, so it
// never silences the answer's text.
export const RETRACTABLE_SURFACE_KINDS = new Set(['dashboard', 'document']);

// jobId -> the LAST bubble this job painted, kept across task boundaries.
// `streamBubbles` is emptied by closeStreamBubble at every boundary, so a run
// whose final task had already closed its bubble would otherwise post the answer
// as a NEW message underneath the streamed copy.
export const lastStreamBubble = new Map<string, string>();

// jobId -> how many bubbles this run has opened, so each task boundary can
// start a new one with a distinct message id.
export const streamBubbleSeq = new Map<string, number>();

// jobIds that reached a TERMINAL state (completed or failed). Bounded, and
// cleared on abandon. A `task_completed` trace arriving after the run finalized
// carries output the final answer has already superseded.
export const finalizedJobs = new Set<string>();
const MAX_FINALIZED_JOBS = 200;

export function markRunFinalized(jobId?: string): void {
  if (!jobId) return;
  finalizedJobs.add(jobId);
  while (finalizedJobs.size > MAX_FINALIZED_JOBS) {
    const oldest = finalizedJobs.values().next().value;
    if (oldest === undefined) break;
    finalizedJobs.delete(oldest);
  }
}

// jobId -> message id of the last TASK-OUTPUT line this run posted. The producer
// knows the id, so recording it turns "find the message that looks like this
// text" into "update this message", which cannot miss.
export const taskOutputMessages = new Map<string, string>();

/** Register the message holding a run's latest task output. */
export function rememberTaskOutputMessage(jobId: string, messageId: string): void {
  if (jobId && messageId) taskOutputMessages.set(jobId, messageId);
}

// jobId -> where this run's finished message landed, kept AFTER it finalizes.
// So a late surface (composed after the run finalized) knows where to land.
export const finalizedRunMessages = new Map<
  string,
  { sessionId: string | null; messageId: string | null }
>();
const MAX_FINALIZED_TRACKED = 32;

export function rememberFinalizedMessage(
  jobId: string | undefined,
  sessionId: string | null,
  messageId: string | null,
): void {
  if (!jobId) return;
  finalizedRunMessages.set(jobId, { sessionId, messageId });
  // Bounded: this store lives for the whole session and a surface that never
  // arrives must not accumulate.
  while (finalizedRunMessages.size > MAX_FINALIZED_TRACKED) {
    const oldest = finalizedRunMessages.keys().next().value;
    if (oldest === undefined) break;
    finalizedRunMessages.delete(oldest);
  }
}

// ── Stream pacing state ─────────────────────────────────────────────────────
// Frames are buffered per job and drained on a rAF tick (see executionStreamPacing).
export const streamBuffers = new Map<string, string>();
export const streamTimers = new Map<string, number>();

/**
 * Forget the per-run streaming state. Called on every terminal path and on
 * abandon/clear, so no stream bookkeeping outlives its run.
 */
export function forgetRunStreamState(jobId: string): void {
  streamBubbles.delete(jobId);
  lastStreamBubble.delete(jobId);
  streamingSurfaces.delete(jobId);
  textPainted.delete(jobId);
  surfaceLedRuns.delete(jobId);
  lastSurfaceSeq.delete(jobId);
}
