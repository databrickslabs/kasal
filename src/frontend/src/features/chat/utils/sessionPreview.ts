/**
 * Derive the chat preview pane's content on demand from each run's stored
 * execution result — the single source of truth — instead of a separately
 * persisted preview copy.
 *
 * Every run stamps its `executionId` onto its chat message (see
 * executionStore.completeExecution). Here we walk those runs' stored
 * `execution.result` for a renderable A2UI surface (toSurface — the same boundary
 * Job History's "Show Result" uses, which accepts the new {text,a2ui} envelope, a
 * bare surface, or an older legacy doc) and hand it to the preview pane — so the
 * deliverable survives navigating away mid-run, and the pane's Customize / Look /
 * refine / download behave exactly as they do for a freshly-streamed result.
 *
 * Only the LATEST run's surface is downloaded on restore. A surface is often a
 * megabyte or more, and a session holds one per run, so older runs enter the
 * history as a lazy reference (`pending`) that `resolvePendingPreview` loads
 * when the reader steps back to it.
 */
import { getExecution } from '../api/executions';
import { getFullSessionMessage } from '../persistence/sessionApi';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { toSurface } from './surfaceAdapter';
import type { ChatMessage } from '../types/chat';
import type { PreviewContent } from '../types/preview';
import type { Surface } from '../../../shared/a2ui/index';

// Page-session cache: executionId -> stored result (or null when missing).
// Results can be large, so switching sessions back and forth must not re-fetch.
const resultCache = new Map<string, unknown>();

/**
 * Concurrent callers share the in-flight request inside getExecution. Only a
 * settled answer is cached: a failed fetch is not remembered as "no result", so
 * the next derivation asks again.
 */
async function fetchResult(jobId: string): Promise<unknown> {
  if (resultCache.has(jobId)) return resultCache.get(jobId) ?? null;
  try {
    const exec = await getExecution(jobId);
    const result = (exec as { result?: unknown })?.result ?? null;
    resultCache.set(jobId, result);
    return result;
  } catch {
    return null; // best-effort — a missing/failed fetch just yields no preview
  }
}

/** One run (or one anchorless a2ui card) as it appears in the session. */
interface RunRef {
  executionId?: string;
  /** The message the preview round-trips a restyle to. */
  messageId: string;
  /** A surface already held on a message — no fetch needed. */
  local: Surface | null;
  /** A message of this run is an A2UI card, so the run has a deliverable. */
  hasCard: boolean;
  /** The card's surface was left out of the session list (see resultTruncated). */
  stubbed?: boolean;
}

const localSurface = (m: ChatMessage): Surface | null =>
  m.resultType === 'a2ui' && m.resultData != null ? toSurface(m.resultData) : null;

/** The session's runs in order; the first message per run anchors it. */
function collectRuns(messages: ChatMessage[]): RunRef[] {
  const byRun = new Map<string, RunRef>();
  const runs: RunRef[] = [];
  for (const m of messages) {
    // Prefer the surface persisted ON the message (`resultData` round-trips
    // through the session API and carries any user restyle `theme`) over the
    // pristine execution.result — otherwise a "Customize → Look" palette is
    // lost on every session switch. Gated on the a2ui card type so crew cards /
    // trace payloads are never mistaken for a deliverable.
    const local = localSurface(m);
    const isCard = m.resultType === 'a2ui';
    const stubbed = isCard && Boolean(m.resultTruncated) && m.resultData === undefined;
    if (!m.executionId) {
      // An a2ui card with NO run anchor: an envelope-clobbered row (an old
      // partial update stripped executionId). Its surface — including any
      // restyle theme — is still the deliverable; don't drop it.
      if (local || stubbed) runs.push({ messageId: m.id, local, hasCard: true, stubbed });
      continue;
    }
    const run = byRun.get(m.executionId);
    if (!run) {
      const ref: RunRef = { executionId: m.executionId, messageId: m.id, local, hasCard: isCard, stubbed };
      byRun.set(m.executionId, ref);
      runs.push(ref);
    } else if (isCard && !run.hasCard) {
      // The run's card arrived after its first message (a trace step, say):
      // the card is the message that holds — and persists — the surface.
      run.hasCard = true;
      run.messageId = m.id;
      run.stubbed = stubbed;
      if (!run.local) run.local = local;
    }
  }
  return runs;
}

const asPreview = (surface: Surface, messageId: string): PreviewContent => ({
  type: 'ui',
  data: JSON.stringify(surface),
  sourceMessageId: messageId,
});

/**
 * A stubbed card's surface, read with its message (so a restyle theme is kept).
 * The full message also replaces the stub in the chat, so its inline "Show"
 * needs no second read.
 */
async function fetchCardSurface(messageId: string): Promise<Surface | null> {
  try {
    const full = await getFullSessionMessage(messageId);
    useSessionStore.getState().hydrateMessage?.(full);
    return full.resultType === 'a2ui' && full.resultData != null ? toSurface(full.resultData) : null;
  } catch {
    return null; // fall back to the run's execution result
  }
}

async function resolveRun(run: RunRef): Promise<PreviewContent | null> {
  if (run.local) return asPreview(run.local, run.messageId);
  if (run.stubbed) {
    const surface = await fetchCardSurface(run.messageId);
    if (surface) return asPreview(surface, run.messageId);
  }
  if (!run.executionId) return null;
  const result = await fetchResult(run.executionId);
  const surface = result ? toSurface(result) : null;
  return surface ? asPreview(surface, run.messageId) : null;
}

/** A lazy history entry: what to load when the reader navigates to it. */
const pendingEntry = (run: RunRef): PreviewContent => ({
  type: 'ui',
  data: '',
  sourceMessageId: run.messageId,
  pending: {
    executionId: run.executionId,
    messageId: run.messageId,
    ...(run.stubbed ? { fromMessage: true } : {}),
  },
});

/**
 * Load a lazy history entry's surface. Returns null when the run has none or
 * the fetch failed; a failed fetch is not cached, so a later call retries.
 */
export async function resolvePendingPreview(entry: PreviewContent): Promise<PreviewContent | null> {
  const pending = entry.pending;
  if (!pending) return entry;
  return resolveRun({
    executionId: pending.executionId,
    messageId: pending.messageId,
    local: null,
    hasCard: true,
    stubbed: pending.fromMessage,
  });
}

/**
 * Build the preview history (and current = latest) for a session. The newest
 * run with a deliverable is resolved in full; older runs whose surface is not
 * already on a message become lazy entries, and older runs with no A2UI card
 * are left out (a run's card is what marks it as having a deliverable).
 */
export async function deriveSessionPreviews(
  messages: ChatMessage[],
): Promise<{ history: PreviewContent[]; current: PreviewContent | null }> {
  const runs = collectRuns(messages);
  // Walk back from the newest run to the first one that yields a surface —
  // usually the newest itself, so restore pays one full GET.
  let latest = -1;
  let current: PreviewContent | null = null;
  for (let i = runs.length - 1; i >= 0 && !current; i -= 1) {
    current = await resolveRun(runs[i]);
    if (current) latest = i;
  }
  if (!current) return { history: [], current: null };

  const history: PreviewContent[] = [];
  for (const run of runs.slice(0, latest)) {
    if (run.local) history.push(asPreview(run.local, run.messageId));
    else if (run.hasCard && (run.executionId || run.stubbed)) history.push(pendingEntry(run));
  }
  history.push(current);
  return { history, current };
}
