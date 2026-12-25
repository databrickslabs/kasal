/**
 * The chat execution store (`useExecutionStore`): the live execution and preview
 * slot, per-session snapshots, and the run/stream lifecycle.
 *
 * This file composes the store from the sibling `execution*.ts` modules; the
 * state shape lives in `executionStoreTypes.ts` and the module-level routing
 * registries in `executionRunRegistry.ts`. The public exports here are unchanged.
 */
import { create } from 'zustand';
import { persist } from 'zustand/middleware';
import type { ExecutionStore } from './executionStoreTypes';
import { createSettingsActions } from './executionSettingsActions';
import { createPreviewActions } from './executionPreview';
import { createLifecycleActions } from './executionLifecycle';
import { createSessionStateActions } from './executionSessionState';
import { applySurfaceDeltaToRun, attachLateSurface } from './executionSurface';
import { abandonRun, completeRun, failRun } from './executionTerminal';

export { rememberTaskOutputMessage } from './executionRunRegistry';

export const useExecutionStore = create<ExecutionStore>()(
  persist(
    (set, get) => ({
      // --- State ---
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
      chatCollapsed: false,
      executionOwnerSessionId: null,
      workspaceMemory: true,
      memoryEnabled: false,
      routedCapability: null,
      heldConversation: null,
      skipContinuation: false,
      preferExisting: false,
      selectedMcpServers: [],
      selectedAgentBricksEndpoints: [],
      selectedSkills: [],
      runStartedAt: null,
      runningJobBySession: {},
      // 'chat' by default so the run-activity stream shows inline in the chat and the
      // side preview pane stays closed until the user opens it (per-surface "expand").
      activityPlacement: 'chat',

      ...createSettingsActions(set),
      ...createPreviewActions(set, get),
      ...createLifecycleActions(set, get),
      ...createSessionStateActions(set, get),

      // --- Run completion and surfaces ---
      completeExecution: (resultText, jobId, surface) =>
        completeRun(set, get, resultText, jobId, surface),
      attachSurface: (jobId, surface, resultText) =>
        attachLateSurface(jobId, surface, resultText),
      applySurfaceDelta: (jobId, message, seq) =>
        applySurfaceDeltaToRun(set, get, jobId, message, seq),
      failExecution: (error, jobId) => failRun(set, get, error, jobId),
      abandonExecution: (jobId) => abandonRun(set, get, jobId),
    }),
    {
      name: 'kasal-chatmode-mcp-selection',
      // v1: the run-activity stream moved to the chat event box by default (the
      // preview pane is now opt-in). Reset any persisted 'preview' placement once
      // so existing browsers pick up the new default instead of keeping the old
      // value forever.
      // v2: the composer's memory pill now defaults to "Session memory"
      // (memoryEnabled=false) so a new chat doesn't pull in unrelated workspace
      // history unless the user opts in. Reset the persisted value once so existing
      // browsers pick up the new default instead of keeping the old "Workspace".
      version: 3,
      migrate: (persisted, version) => {
        if (version < 1 && persisted && typeof persisted === 'object') {
          (persisted as { activityPlacement?: string }).activityPlacement = 'chat';
        }
        if (version < 2 && persisted && typeof persisted === 'object') {
          (persisted as { memoryEnabled?: boolean }).memoryEnabled = false;
        }
        if (persisted && typeof persisted === 'object') {
          delete (persisted as { chatModeType?: unknown }).chatModeType;
        }
        return persisted as ExecutionStore;
      },
      // Persist ONLY stable USER PREFERENCES so a page refresh (or a switch to a
      // new chat) keeps them — the chat "+" picker selections (MCP servers /
      // Agent Bricks endpoints), the activity placement, and the memory mode
      // (workspace / session / no memory) chosen in the chat input. Users
      // complained when any of these reset. Everything else here is volatile,
      // per-run / per-session state (active execution, preview, transient feed)
      // that MUST NOT survive a reload: persisting it would resurrect a stale
      // "running" banner or a dead preview against a job that's long gone.
      partialize: (s) => ({
        selectedMcpServers: s.selectedMcpServers,
        selectedAgentBricksEndpoints: s.selectedAgentBricksEndpoints,
        selectedSkills: s.selectedSkills,
        activityPlacement: s.activityPlacement,
        workspaceMemory: s.workspaceMemory,
        memoryEnabled: s.memoryEnabled,
        preferExisting: s.preferExisting,
      }),
    },
  ),
);
