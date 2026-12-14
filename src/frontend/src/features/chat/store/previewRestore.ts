/**
 * Session-restore and lazy-load helpers for the chat preview pane's history.
 *
 * Kept beside executionStore (which owns the preview slot) so the store file
 * does not grow: restore derives the newest run's deliverable in full, and an
 * older run's entry is loaded here the first time the reader navigates to it.
 */
import type { PreviewContent } from '../types/preview';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { getSessionPreview, getSessionMessages } from '../persistence/sessionApi';
import { deriveSessionPreviews, resolvePendingPreview } from '../utils/sessionPreview';

/** The slice of the execution store these helpers read and write. */
export interface PreviewSlot {
  previewContent: PreviewContent | null;
  previewOwnerSessionId: string | null;
  previewHistory: PreviewContent[];
  previewIndex: number;
}
type SetSlot = (partial: Partial<PreviewSlot>) => void;
type GetSlot = () => PreviewSlot;

// Load a session's preview into the live slot when there's no in-memory
// snapshot. Single source of truth: derive each run's deliverable from its
// stored execution.result (survives navigating away mid-run), falling back to
// the legacy persisted preview copy for sessions whose runs predate executionId
// stamping. Shared by restoreSessionState and reopenPreview. No-ops if the user
// navigates away while the (cached) results are fetched.
export async function loadDerivedOrStoredPreview(sessionId: string, set: SetSlot): Promise<void> {
  const stillHere = () => useSessionStore.getState().currentSessionId === sessionId;
  let history: PreviewContent[] = [];
  try {
    // The session switch that triggers this restore has ALREADY loaded the
    // session's messages into the store — reuse them instead of re-downloading
    // the whole (surface-laden) message page a second time per switch.
    const sess = useSessionStore.getState();
    const loaded =
      sess.currentSessionId === sessionId && Array.isArray(sess.messages) && sess.messages.length > 0
        ? sess.messages
        : null;
    const msgs = loaded ?? (await getSessionMessages(sessionId));
    history = (await deriveSessionPreviews(msgs)).history;
  } catch {
    /* fall through to the legacy persisted preview */
  }
  if (!stillHere()) return;
  if (history.length) {
    set({
      previewContent: history[history.length - 1],
      previewOwnerSessionId: sessionId,
      previewHistory: history,
      previewIndex: history.length - 1,
    });
    return;
  }
  const stored = await getSessionPreview(sessionId);
  if (stored && stillHere()) {
    const content: PreviewContent = {
      type: stored.type as PreviewContent['type'],
      data: stored.data,
      title: stored.title,
    };
    set({
      previewContent: content,
      previewOwnerSessionId: sessionId,
      previewHistory: [content],
      previewIndex: 0,
    });
  }
}

/** Entries being loaded right now, so a repeated navigation does not re-fetch. */
const inFlight = new Set<PreviewContent>();

/** Swap `from` for `to` in the history, and in the live slot if it shows `from`. */
function replaceEntry(get: GetSlot, set: SetSlot, from: PreviewContent, to: PreviewContent): boolean {
  const s = get();
  const idx = s.previewHistory.indexOf(from);
  // The history was replaced meanwhile (session switch, new run): drop the answer.
  if (idx < 0) return false;
  const previewHistory = s.previewHistory.slice();
  previewHistory[idx] = to;
  set({ previewHistory, ...(s.previewContent === from ? { previewContent: to } : {}) });
  return true;
}

/**
 * Load a lazy (`pending`) history entry's surface, once. While it loads the pane
 * shows the entry's loading state; when it settles the entry is replaced in
 * place — by the surface, or by a `failed` copy that a later navigation retries.
 */
export function ensurePreviewLoaded(get: GetSlot, set: SetSlot, entry: PreviewContent | undefined): void {
  if (!entry?.pending || inFlight.has(entry)) return;
  let target = entry;
  if (entry.pending.failed) {
    // A retry: show the loading state again instead of the old error.
    target = { ...entry, pending: { ...entry.pending, failed: false } };
    if (!replaceEntry(get, set, entry, target)) return;
  }
  inFlight.add(target);
  void resolvePendingPreview(target)
    .catch(() => null)
    .then((loaded) => {
      const next = loaded ?? { ...target, pending: { ...target.pending!, failed: true } };
      replaceEntry(get, set, target, next);
    })
    .finally(() => inFlight.delete(target));
}
