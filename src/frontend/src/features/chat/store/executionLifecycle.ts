/**
 * Run and generation lifecycle actions of the chat execution store: starting a
 * run, the live stream entry points (chunks, bubble close, dedupe queries), and
 * the generation start/complete/fail lifecycle.
 */
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { persistActiveExecution } from './activeExecutionMarker';
import {
  finalizedJobs,
  forgetRunStreamState,
  jobOwners,
  sessionSnapshots,
  streamBubbles,
  streamBuffers,
  surfaceLedRuns,
} from './executionRunRegistry';
import { discardStreamPacing, enqueueStreamText, flushStreamBuffer } from './executionStreamPacing';
import type { ExecutionActions, ExecutionGet, ExecutionSet } from './executionStoreTypes';

export type LifecycleActions = Pick<
  ExecutionActions,
  | 'updateExecutionStatus'
  | 'startExecution'
  | 'appendStreamChunk'
  | 'closeStreamBubble'
  | 'hasStreamedTaskText'
  | 'isRunFinalized'
  | 'jobOwnerOf'
  | 'clearJobOwner'
  | 'startGeneration'
  | 'completeGeneration'
  | 'failGeneration'
>;

/** The viewed session owns the run: drive the live slot. */
function startViewedRun(
  set: ExecutionSet,
  get: ExecutionGet,
  jobId: string,
  owner: string | null,
  preserve: boolean | undefined,
): void {
  const s = get();
  set({
    executionOwnerSessionId: owner,
    isExecuting: true,
    isLoading: true,
    activeExecution: { jobId, status: 'running' },
    previewContent: preserve ? s.previewContent : null,
    previewOwnerSessionId: preserve ? s.previewOwnerSessionId : null,
    previewHistory: preserve ? s.previewHistory : [],
    previewIndex: preserve ? s.previewIndex : 0,
    // The pane NEVER opens (or stays open) on its own: a fresh run closes it —
    // opening is always the user's click; the preserve flow (refine) keeps it.
    previewPaneOpen: preserve ? s.previewPaneOpen : false,
    chatCollapsed: preserve ? s.chatCollapsed : false,
    runStartedAt: Date.now(),
  });
}

/**
 * A run started for a session that is NOT on screen. Park a RUNNING snapshot so
 * switching to that session restores its Stop button and tracker, and leave the
 * live slot (the viewed session) untouched.
 */
function startBackgroundRun(ownerSession: string, jobId: string, preserve: boolean | undefined): void {
  const prev = sessionSnapshots.get(ownerSession);
  sessionSnapshots.set(ownerSession, {
    activeExecution: { jobId, status: 'running' },
    isExecuting: true,
    isGenerating: false,
    isLoading: true,
    executionContext: prev?.executionContext ?? null,
    previewContent: preserve ? prev?.previewContent ?? null : null,
    previewHistory: preserve ? prev?.previewHistory ?? [] : [],
    previewIndex: preserve ? prev?.previewIndex ?? 0 : 0,
  });
}

/** Append a stream chunk to a job's live bubble, paced, when its owner is on screen. */
function appendChunkForOwner(jobId: string, chunk: string): void {
  const ownerSession = jobOwners.get(jobId);
  if (!ownerSession) return; // untracked or already finalized
  const sessionStore = useSessionStore.getState();
  // appendToMessage mutates the CURRENT session's message list, so only stream
  // while the owner session is on screen.
  if (sessionStore.currentSessionId !== ownerSession) return;
  // A surface got here first, so the prose is the deck's SOURCE, not the answer.
  if (surfaceLedRuns.has(jobId)) return;
  enqueueStreamText(jobId, chunk);
}

/** The run, generation and stream-entry actions, bound to the store's set/get. */
export function createLifecycleActions(set: ExecutionSet, get: ExecutionGet): LifecycleActions {
  return {
    startExecution: (jobId, sessionId, opts) => {
      const owner = sessionId || useSessionStore.getState().currentSessionId;
      // Remember which session owns this job so its completion routes correctly
      // even if the user switches away and another session's run takes the slot.
      if (owner) jobOwners.set(jobId, owner);
      // Persist so a page refresh can reconnect to this still-running job.
      if (owner) persistActiveExecution(owner, jobId);
      // Zustand source of truth for switch-back detection.
      if (owner) set((s) => ({ runningJobBySession: { ...s.runningJobBySession, [owner]: jobId } }));
      const preserve = opts?.preservePreview;
      const currentSessionId = useSessionStore.getState().currentSessionId;
      const isViewingOwner = !owner || owner === currentSessionId;
      if (isViewingOwner) {
        startViewedRun(set, get, jobId, owner, preserve);
      } else if (owner) {
        startBackgroundRun(owner, jobId, preserve);
      }
    },

    updateExecutionStatus: (status) => {
      set((s) => ({
        activeExecution: s.activeExecution ? { ...s.activeExecution, status } : null,
      }));
    },

    appendStreamChunk: (jobId, chunk) => {
      if (!jobId || !chunk) return;
      appendChunkForOwner(jobId, chunk);
    },

    closeStreamBubble: (jobId) => {
      if (!jobId) return;
      // Flush whatever is still buffered into the bubble before letting go of it.
      flushStreamBuffer(jobId);
      const bubbleId = streamBubbles.get(jobId);
      if (!bubbleId) return;
      streamBubbles.delete(jobId);
      // lastStreamBubble deliberately KEPT: completion folds the final answer
      // into this bubble, and a boundary close must not hide it.
      useSessionStore.getState().updateMessage(bubbleId, { isStreaming: false });
    },

    hasStreamedTaskText: (jobId) => {
      if (!jobId) return false;
      // Per-TASK, so it goes false again when a task boundary closes the bubble.
      return Boolean(streamBubbles.get(jobId) || streamBuffers.get(jobId));
    },

    isRunFinalized: (jobId) => Boolean(jobId) && finalizedJobs.has(jobId),

    // Which session a job belongs to, or null once it has finalized / was never tracked.
    jobOwnerOf: (jobId: string) => jobOwners.get(jobId) ?? null,

    clearJobOwner: (jobId: string) => {
      jobOwners.delete(jobId);
      discardStreamPacing(jobId, false);
      forgetRunStreamState(jobId);
    },

    // --- Generation lifecycle ---
    startGeneration: (sessionId) => {
      const owner = sessionId || useSessionStore.getState().currentSessionId;
      set({
        executionOwnerSessionId: owner,
        isGenerating: true,
        isLoading: true,
      });
    },

    completeGeneration: (ownerSessionId?: string) => {
      const state = get();
      // Route to the session that STARTED this generation, falling back to the live owner.
      const ownerSession = ownerSessionId ?? state.executionOwnerSessionId;
      const isViewingOwner = useSessionStore.getState().currentSessionId === ownerSession;

      if (isViewingOwner) {
        set({
          isGenerating: false,
          isLoading: false,
          executionOwnerSessionId: null,
        });
        if (ownerSession) sessionSnapshots.delete(ownerSession);
      } else if (ownerSession) {
        sessionSnapshots.set(ownerSession, {
          activeExecution: null,
          isExecuting: false,
          isGenerating: false,
          isLoading: false,
          executionContext: null,
          previewContent: null,
        });
        // Only release the live slot if THIS generation owns it.
        set((s) => (s.executionOwnerSessionId === ownerSession ? { executionOwnerSessionId: null } : {}));
      }
    },

    failGeneration: (error: string, ownerSessionId?: string) => {
      const state = get();
      const ownerSession = ownerSessionId ?? state.executionOwnerSessionId;
      const isViewingOwner = useSessionStore.getState().currentSessionId === ownerSession;
      const sessionStore = useSessionStore.getState();

      const failText = `Generation failed: ${error}`;
      if (ownerSession) {
        sessionStore.addMessageToTargetSession(ownerSession, 'assistant', failText);
      } else {
        sessionStore.addMessage('assistant', failText);
      }

      if (isViewingOwner) {
        set({
          isGenerating: false,
          isLoading: false,
          executionOwnerSessionId: null,
        });
        if (ownerSession) sessionSnapshots.delete(ownerSession);
      } else if (ownerSession) {
        sessionSnapshots.set(ownerSession, {
          activeExecution: null,
          isExecuting: false,
          isGenerating: false,
          isLoading: false,
          executionContext: null,
          previewContent: null,
        });
        set((s) => (s.executionOwnerSessionId === ownerSession ? { executionOwnerSessionId: null } : {}));
      }
    },
  };
}
