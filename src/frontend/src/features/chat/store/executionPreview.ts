/**
 * Preview-pane actions of the chat execution store: the live preview slot, its
 * history, and the side pane's open/close/reopen state.
 */
import { saveSessionPreview } from '../persistence/sessionApi';
import { ensurePreviewLoaded, loadDerivedOrStoredPreview } from './previewRestore';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import type { PreviewContent } from '../types/preview';
import type { ExecutionActions, ExecutionGet, ExecutionSet, ExecutionState } from './executionStoreTypes';

export type PreviewActions = Pick<
  ExecutionActions,
  | 'setPreviewContent'
  | 'updatePreviewData'
  | 'navigatePreview'
  | 'openPreviewPane'
  | 'clearPreview'
  | 'reopenPreview'
>;

/** The index a history reopen should land on: the current one if valid, else the last. */
function reopenIndex(state: Pick<ExecutionState, 'previewIndex' | 'previewHistory'>): number {
  return state.previewIndex >= 0 && state.previewIndex < state.previewHistory.length
    ? state.previewIndex
    : state.previewHistory.length - 1;
}

/** Open the pane with no explicit content: on the current/last preview. */
function openPaneOnCurrent(
  s: ExecutionState,
  sourceId: string | null,
  sessionId: string | null,
): Partial<ExecutionState> {
  if (s.previewContent) return { previewPaneOpen: true, previewSourceMessageId: sourceId };
  if (s.previewHistory.length) {
    const idx = reopenIndex(s);
    return {
      previewPaneOpen: true,
      previewSourceMessageId: sourceId,
      previewContent: s.previewHistory[idx],
      previewIndex: idx,
      previewOwnerSessionId: sessionId,
    };
  }
  return { previewPaneOpen: true, previewSourceMessageId: sourceId };
}

/** Open the pane focused on a specific surface, appending it to history if new. */
function openPaneOnContent(
  s: ExecutionState,
  content: PreviewContent,
  sourceId: string | null,
  sessionId: string | null,
): Partial<ExecutionState> {
  let existingIdx = s.previewHistory.findIndex(
    (p) => p.type === content.type && p.data === content.data,
  );
  let previewHistory = s.previewHistory;
  // A lazy entry for the same card is filled with the surface in hand.
  const lazyIdx =
    existingIdx < 0 && sourceId
      ? s.previewHistory.findIndex((p) => p.pending && p.sourceMessageId === sourceId)
      : -1;
  if (lazyIdx >= 0) {
    previewHistory = s.previewHistory.slice();
    previewHistory[lazyIdx] = { ...content, sourceMessageId: sourceId! };
    existingIdx = lazyIdx;
  }
  if (existingIdx < 0) previewHistory = [...s.previewHistory, content];
  const previewIndex = existingIdx >= 0 ? existingIdx : previewHistory.length - 1;
  return {
    previewPaneOpen: true,
    previewSourceMessageId: sourceId,
    previewContent: previewHistory[previewIndex],
    previewOwnerSessionId: sessionId,
    previewHistory,
    previewIndex,
  };
}

/** Update the current preview's data in place (history slot and live slot), persisting it. */
function updatePreviewDataIn(s: ExecutionState, data: string): Partial<ExecutionState> {
  if (!s.previewContent) return {};
  const updated: PreviewContent = { ...s.previewContent, data };
  const previewHistory = s.previewHistory.slice();
  // Replace the entry the user is viewing, if it's a real history slot.
  if (previewHistory[s.previewIndex]) {
    previewHistory[s.previewIndex] = updated;
  }
  const owner = s.previewOwnerSessionId;
  if (owner) {
    void saveSessionPreview(owner, { type: updated.type, data: updated.data, title: updated.title });
  }
  persistRestyleOntoMessage(s, updated, owner);
  return { previewContent: updated, previewHistory };
}

/**
 * Round-trip a restyle to the owning MESSAGE's resultData, mirroring the inline
 * Look picker, so a pane Customize → Look survives a session switch.
 */
function persistRestyleOntoMessage(
  s: ExecutionState,
  updated: PreviewContent,
  owner: string | null,
): void {
  const msgId = updated.sourceMessageId ?? s.previewSourceMessageId;
  if (!msgId || updated.type !== 'ui' || !owner) return;
  try {
    const restyled = JSON.parse(updated.data);
    useSessionStore
      .getState()
      .updateMessageInTargetSession(owner, msgId, { resultData: restyled });
  } catch {
    /* non-JSON preview data — nothing to persist on the message */
  }
}

/** Reopen the pane from the held preview history, loading the entry if needed. */
function reopenFromHistory(
  set: ExecutionSet,
  get: ExecutionGet,
  sessionId: string,
): void {
  const s0 = get();
  const idx = reopenIndex(s0);
  set({
    previewContent: s0.previewHistory[idx],
    previewOwnerSessionId: sessionId,
    previewPaneOpen: true,
  });
  ensurePreviewLoaded(get, set, s0.previewHistory[idx]);
}

/** Setter for the live preview: stamps ownership and appends to the history. */
function setPreviewContentIn(s: ExecutionState, content: PreviewContent | null): Partial<ExecutionState> {
  if (!content) {
    return { previewContent: null, previewOwnerSessionId: null, previewPaneOpen: false };
  }
  const last = s.previewHistory[s.previewHistory.length - 1];
  const isDup = last && last.type === content.type && last.data === content.data;
  const previewHistory = isDup ? s.previewHistory : [...s.previewHistory, content];
  return {
    previewContent: content,
    previewOwnerSessionId: useSessionStore.getState().currentSessionId,
    previewHistory,
    previewIndex: previewHistory.length - 1,
  };
}

/** The preview-pane actions, bound to the store's set/get. */
export function createPreviewActions(set: ExecutionSet, get: ExecutionGet): PreviewActions {
  return {
    // Stamp the preview with the session currently being viewed so the pane can
    // gate rendering on ownership, and append it to the session's history.
    setPreviewContent: (content) => set((s) => setPreviewContentIn(s, content)),

    // Deterministically restyle the current artifact: swap its data in place.
    // No new history entry — a Look change edits the version you're viewing.
    updatePreviewData: (data) => set((s) => updatePreviewDataIn(s, data)),

    // Page back/forward through the captured task-output previews.
    navigatePreview: (index) => {
      const entry = get().previewHistory[index];
      if (!entry) return;
      set({ previewContent: entry, previewIndex: index });
      ensurePreviewLoaded(get, set, entry);
    },

    // Open the side pane, optionally focusing a specific surface.
    openPreviewPane: (content, sourceMessageId) =>
      set((s) => {
        const sessionId = useSessionStore.getState().currentSessionId;
        const sourceId = sourceMessageId ?? null;
        return content
          ? openPaneOnContent(s, content, sourceId, sessionId)
          : openPaneOnCurrent(s, sourceId, sessionId);
      }),

    // Close the pane only — keep the content so the user can reopen instantly.
    clearPreview: () => {
      set({ previewPaneOpen: false, chatCollapsed: false });
    },

    reopenPreview: () => {
      const sessionId = useSessionStore.getState().currentSessionId;
      if (!sessionId) return;
      const s0 = get();
      // Fast path: content is still held (we keep it on close) or in history.
      if (s0.previewContent) {
        set({ previewPaneOpen: true });
        return;
      }
      if (s0.previewHistory.length) {
        reopenFromHistory(set, get, sessionId);
        return;
      }
      // History was dropped (e.g. after a page reload): open the pane and derive
      // the content from each run's stored execution.result.
      set({ previewPaneOpen: true });
      void loadDerivedOrStoredPreview(sessionId, set);
    },
  };
}
