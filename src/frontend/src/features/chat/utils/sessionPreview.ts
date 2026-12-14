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
 */
import { getExecution } from '../api/executions';
import { toSurface } from './surfaceAdapter';
import type { ChatMessage } from '../types/chat';
import type { PreviewContent } from '../types/preview';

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


/**
 * Build the preview history (and current = latest) for a session by deriving
 * each run's deliverable from its execution result. Lazy: only fetches the runs
 * present in THESE messages, and only once (cached). Runs without an A2UI
 * deliverable are skipped.
 */
export async function deriveSessionPreviews(
  messages: ChatMessage[],
): Promise<{ history: PreviewContent[]; current: PreviewContent | null }> {
  // Prefetch every result this session will need IN PARALLEL. The single
  // sequential loop below used to await each run's full-result GET one at a
  // time — switching to a 5-run session paid 5 serial round-trips before the
  // preview appeared. Mirrors the loop's rules: only the FIRST message per
  // run counts, and a message-local surface makes the fetch unnecessary.
  const prefetchSeen = new Set<string>();
  const toFetch: string[] = [];
  for (const m of messages) {
    if (!m.executionId || prefetchSeen.has(m.executionId)) continue;
    prefetchSeen.add(m.executionId);
    const hasLocal = m.resultType === 'a2ui' && m.resultData != null && toSurface(m.resultData) != null;
    if (!hasLocal) toFetch.push(m.executionId);
  }
  // Keep each prefetched answer, including a failed (null) one, so the loop
  // below does not ask the same run a second time within this derivation.
  const prefetched = new Map<string, unknown>();
  await Promise.all(
    toFetch.map(async (jobId) => prefetched.set(jobId, await fetchResult(jobId))),
  );

  const seen = new Set<string>();
  const history: PreviewContent[] = [];
  for (const m of messages) {
    // Prefer the surface persisted ON the message (`resultData` round-trips
    // through the session API and carries any user restyle `theme`) over the
    // pristine execution.result — otherwise a "Customize → Look" palette is
    // lost on every session switch. Gated on the a2ui card type so crew cards /
    // trace payloads are never mistaken for a deliverable.
    const local = m.resultType === 'a2ui' && m.resultData != null ? toSurface(m.resultData) : null;
    if (m.executionId) {
      if (seen.has(m.executionId)) continue;
      seen.add(m.executionId);
      let surface = local;
      if (!surface) {
        const result = prefetched.has(m.executionId)
          ? prefetched.get(m.executionId)
          : await fetchResult(m.executionId);
        if (result) surface = toSurface(result);
      }
      if (surface) {
        history.push({ type: 'ui', data: JSON.stringify(surface), sourceMessageId: m.id });
      }
    } else if (local) {
      // An a2ui card with NO run anchor: an envelope-clobbered row (an old
      // partial update stripped executionId). Its surface — including any
      // restyle theme — is still the deliverable; don't drop it.
      history.push({ type: 'ui', data: JSON.stringify(local), sourceMessageId: m.id });
    }
  }

  return { history, current: history.length ? history[history.length - 1] : null };
}
