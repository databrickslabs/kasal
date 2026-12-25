/**
 * Session-aware state of the chat execution store: parking the outgoing session's
 * run and preview, restoring an incoming session's, and the switch-back queries.
 *
 * The store holds a single live execution/preview slot. These actions move a
 * session's share of that slot in and out of its per-session snapshot.
 */
import { loadDerivedOrStoredPreview } from './previewRestore';
import { sessionSnapshots } from './executionRunRegistry';
import type {
  ExecutionActions,
  ExecutionGet,
  ExecutionSet,
  SessionExecSnapshot,
} from './executionStoreTypes';

export type SessionStateActions = Pick<
  ExecutionActions,
  | 'saveSessionState'
  | 'restoreSessionState'
  | 'hasActiveExecution'
  | 'stashSessionPreview'
  | 'resetForSession'
>;

/** Restore a session whose snapshot is still a running (or generating) one. */
function restoreRunningSnapshot(set: ExecutionSet, sessionId: string, snap: SessionExecSnapshot): void {
  const previewHistory = snap.previewHistory ?? [];
  set({
    activeExecution: snap.activeExecution,
    isExecuting: snap.isExecuting,
    isGenerating: snap.isGenerating,
    isLoading: snap.isLoading,
    executionContext: snap.executionContext,
    previewContent: snap.previewContent,
    // The snapshot's preview (if any) belongs to this session.
    previewOwnerSessionId: snap.previewContent ? sessionId : null,
    previewHistory,
    previewIndex: snap.previewIndex ?? Math.max(0, previewHistory.length - 1),
    // Switching sessions closes the pane — the user re-opens it per session.
    previewPaneOpen: false,
    previewSourceMessageId: null,
    // Restoring a still-running snapshot makes THIS session the live slot owner.
    executionOwnerSessionId: sessionId,
  });
}

/** Restore a snapshot: a running one, or a completed one that may need its preview derived. */
function restoreSnapshot(
  set: ExecutionSet,
  sessionId: string,
  snap: SessionExecSnapshot,
): void {
  const previewHistory = snap.previewHistory ?? [];
  const restoringRun = snap.isExecuting || snap.isGenerating;
  if (restoringRun) {
    restoreRunningSnapshot(set, sessionId, snap);
  } else {
    set({
      activeExecution: snap.activeExecution,
      isExecuting: snap.isExecuting,
      isGenerating: snap.isGenerating,
      isLoading: snap.isLoading,
      executionContext: snap.executionContext,
      previewContent: snap.previewContent,
      previewOwnerSessionId: snap.previewContent ? sessionId : null,
      previewHistory,
      previewIndex: snap.previewIndex ?? Math.max(0, previewHistory.length - 1),
      previewPaneOpen: false,
      previewSourceMessageId: null,
    });
  }
  // A run that COMPLETED while this session was backgrounded finalizes its
  // snapshot with NO preview. Derive it from the run's stored execution.result.
  if (!snap.previewContent && !restoringRun) {
    void loadDerivedOrStoredPreview(sessionId, set);
  }
}

/** Reset the slot to an idle session and derive the deliverable from stored results. */
function restoreEmptySession(set: ExecutionSet, sessionId: string): void {
  set({
    activeExecution: null,
    isExecuting: false,
    isGenerating: false,
    isLoading: false,
    executionContext: null,
    previewContent: null,
    previewOwnerSessionId: null,
    previewHistory: [],
    previewIndex: 0,
    previewPaneOpen: false,
    previewSourceMessageId: null,
  });
  // Derive the deliverable from each run's stored execution.result, falling back
  // to the legacy persisted preview.
  void loadDerivedOrStoredPreview(sessionId, set);
}

/** Park a session's live run and preview into its snapshot (or drop it when idle). */
function saveSnapshot(get: ExecutionGet, sessionId: string): void {
  const state = get();
  // Only snapshot state that BELONGS to this session: scope each by its owner so
  // a session's snapshot only ever contains its own run + preview.
  const ownsExec = state.executionOwnerSessionId === sessionId;
  const ownsPreview = state.previewOwnerSessionId === sessionId;
  const isExecuting = ownsExec && state.isExecuting;
  const isGenerating = ownsExec && state.isGenerating;
  const previewContent = ownsPreview ? state.previewContent : null;
  if (!(isExecuting || isGenerating || previewContent)) {
    sessionSnapshots.delete(sessionId);
    return;
  }
  sessionSnapshots.set(sessionId, {
    activeExecution: ownsExec ? state.activeExecution : null,
    isExecuting,
    isGenerating,
    isLoading: ownsExec ? state.isLoading : false,
    executionContext: ownsExec ? state.executionContext : null,
    previewContent,
    previewHistory: ownsPreview ? state.previewHistory : [],
    previewIndex: ownsPreview ? state.previewIndex : 0,
  });
}

/** The session-state actions, bound to the store's set/get. */
export function createSessionStateActions(set: ExecutionSet, get: ExecutionGet): SessionStateActions {
  return {
    saveSessionState: (sessionId: string) => saveSnapshot(get, sessionId),

    restoreSessionState: (sessionId: string) => {
      // On a switch the caller first parks the OUTGOING session via saveSessionState,
      // so a still-running incumbent is safely in its own snapshot.
      const liveOwner = get().executionOwnerSessionId;
      // Already viewing the live slot's owner — its state is shown; nothing to do.
      if (liveOwner === sessionId) return;
      // A run owns the slot but was never parked. Don't clobber a live run.
      if (liveOwner && !sessionSnapshots.has(liveOwner)) return;
      const snap = sessionSnapshots.get(sessionId);
      if (snap) {
        restoreSnapshot(set, sessionId, snap);
      } else {
        restoreEmptySession(set, sessionId);
      }
    },

    hasActiveExecution: (sessionId: string) => {
      if (get().executionOwnerSessionId === sessionId) return true;
      // Only show the spinner if the snapshot indicates a running execution/generation.
      const snap = sessionSnapshots.get(sessionId);
      return !!(snap && (snap.isExecuting || snap.isGenerating));
    },

    stashSessionPreview: (sessionId: string, preview) => {
      const prev = sessionSnapshots.get(sessionId);
      const history = prev?.previewHistory ?? [];
      const last = history[history.length - 1];
      // Append unless it repeats the latest entry.
      const nextHistory = last && last.type === preview.type && last.data === preview.data
        ? history
        : [...history, preview];
      sessionSnapshots.set(sessionId, {
        // Preserve any in-flight run flags so the snapshot still restores the
        // running banner on switch-back; default to an idle shell if none yet.
        activeExecution: prev?.activeExecution ?? null,
        isExecuting: prev?.isExecuting ?? false,
        isGenerating: prev?.isGenerating ?? false,
        isLoading: prev?.isLoading ?? false,
        executionContext: prev?.executionContext ?? null,
        previewContent: preview,
        previewHistory: nextHistory,
        previewIndex: Math.max(0, nextHistory.length - 1),
      });
    },

    resetForSession: () => {
      set({
        activeExecution: null,
        isExecuting: false,
        isGenerating: false,
        isLoading: false,
        executionContext: null,
        previewContent: null,
        previewOwnerSessionId: null,
        previewHistory: [],
        previewIndex: 0,
      });
    },
  };
}
