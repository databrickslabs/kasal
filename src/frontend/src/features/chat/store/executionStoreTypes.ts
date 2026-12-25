/**
 * Public shape of the chat execution store: the state slice, the action
 * signatures, and the combined `ExecutionStore` type. The implementation is
 * split across the sibling `execution*.ts` modules; `executionStore.ts` composes
 * them into `useExecutionStore`.
 */
import type { ExecutionContext, ExecutionStatus } from '../types/execution';
import type { PreviewContent } from '../types/preview';
import type { Surface } from '../../../shared/a2ui/index';
import type { A2uiMessage } from '../../../shared/a2ui/stream';

export interface SessionExecSnapshot {
  activeExecution: { jobId: string; status: ExecutionStatus } | null;
  isExecuting: boolean;
  isGenerating: boolean;
  isLoading: boolean;
  executionContext: ExecutionContext | null;
  previewContent: PreviewContent | null;
  previewHistory?: PreviewContent[];
  previewIndex?: number;
}

export interface ExecutionState {
  activeExecution: { jobId: string; status: ExecutionStatus } | null;
  isExecuting: boolean;
  isGenerating: boolean;
  isLoading: boolean;
  executionContext: ExecutionContext | null;
  previewContent: PreviewContent | null;
  /**
   * The session the currently-held `previewContent` belongs to. The preview
   * pane must only render when this matches the session being viewed —
   * otherwise a late SSE callback (or a re-render during a session switch) from
   * a job started in another session can surface that session's preview against
   * the one you switched to. Gating render on this is what isolates previews.
   */
  previewOwnerSessionId: string | null;
  /**
   * Every previewable task output produced by the current run, in order. The
   * preview pane shows `previewContent` (the item at `previewIndex`) and lets
   * the user page back/forward through earlier task outputs. Defaults to the
   * latest (the final task's output shows first).
   */
  previewHistory: PreviewContent[];
  previewIndex: number;
  /**
   * Whether the side preview pane is OPEN. Decoupled from `previewContent`: a
   * deliverable is still captured into `previewContent`/`previewHistory` while the
   * pane stays closed, so it renders inline in the chat by default and the user
   * opens the pane on demand (the per-surface "expand" control → `openPreviewPane`,
   * or the reopen pill → `reopenPreview`). Reset on session switch.
   */
  previewPaneOpen: boolean;
  /**
   * The chat message id whose surface is currently shown in the pane (set by the
   * per-surface "expand" control). The inline chat copy of THAT message hides
   * while the pane shows it, so a deliverable isn't visible in two places. null
   * when the pane was opened by something other than a surface expand.
   */
  previewSourceMessageId: string | null;
  chatCollapsed: boolean;
  executionOwnerSessionId: string | null;
  /**
   * "Workspace memory" recall scope for the next run. true (default) = recall
   * workspace-wide; false = restrict recall to this chat session only. Lives in
   * the store (not ChatInput local state) so the choice survives the
   * empty→conversation input swap and any remount — otherwise toggling
   * "Session only" silently reverts to workspace on the next message.
   */
  workspaceMemory: boolean;
  /**
   * Whether crews run WITH semantic memory. This is the flag the composer's
   * memory pill toggles: true = "Workspace memory" (semantic memory on), false
   * (default) = "Session memory" (semantic memory off; recall comes only from
   * this chat's history). Session-only is the default so a new chat doesn't pull
   * in unrelated workspace history unless the user opts in. Lives in the store
   * for the same persistence reason as ``workspaceMemory``.
   */
  memoryEnabled: boolean;
  /**
   * The published capability the CURRENT run was routed to, if any. Recorded so
   * the answer message can be persisted with it — the backend router reads it
   * back next turn to know a capability is mid-conversation. Cleared at the
   * start of every run, so a later un-routed run cannot inherit it.
   */
  routedCapability: string | null;
  setRoutedCapability: (name: string | null) => void;
  /**
   * The capability currently holding this conversation — set when a routed run
   * used one that holds conversations, cleared when the user leaves it or when
   * something else answers. Drives the "Continuing X" pill.
   */
  heldConversation: string | null;
  setHeldConversation: (name: string | null) => void;
  /**
   * True for exactly one turn after the user leaves a held conversation: the
   * next dispatch tells the router not to continue, and the router decides on
   * the message alone.
   */
  skipContinuation: boolean;
  setSkipContinuation: (skip: boolean) => void;
  /** Run a published capability instead of answering directly. */
  preferExisting: boolean;
  /**
   * MCP servers (Kasal server NAMES) selected via the chat input's "+" picker.
   * At execution time these are injected into every generated agent's
   * tool_configs.MCP_SERVERS so the crew gets the servers' tools. Lives in the
   * store for the same persistence reason as ``workspaceMemory``.
   */
  selectedMcpServers: string[];
  /**
   * Agent Bricks serving-endpoint names picked in the chat "+" menu. Each
   * equips the generated agents with the AgentBricksTool configured for that
   * endpoint (tool_configs.AgentBricksTool.endpointName). Stored for the same
   * persistence reason as ``selectedMcpServers``.
   */
  selectedAgentBricksEndpoints: string[];
  /**
   * Skill NAMES picked in the chat "+" menu. At execution time these are
   * attached to every generated agent (the kernel builder injects each skill's
   * <available_skills> block + load_skill/read_skill_file tools). Stored by name
   * (not id) — skills resolve per workspace, overrides preferred over builtins —
   * and persisted for the same reason as ``selectedMcpServers``.
   */
  selectedSkills: string[];
  /**
   * Epoch ms when the current execution started (or null when idle). Lives in
   * the store — not the skeleton's local state — so the "Running agent…" elapsed
   * timer reflects the true run duration and survives switching away and back.
   */
  runStartedAt: number | null;
  /**
   * In-flight job id per session id. The Zustand store is a singleton that
   * survives session switches (unlike the per-session snapshot, which the live
   * slot can lose), so this is the source of truth for "does this session have a
   * running job?" when you switch BACK to it — the switch handler reads it to
   * re-attach the run and bring the monitoring back. NOT persisted (a stale
   * reload must not resurrect a dead run — refresh reconnect uses the IndexedDB
   * marker instead); cleared when the run finalizes.
   */
  runningJobBySession: Record<string, string>;
  /**
   * Where the run-activity (the "thinking" stream) is shown: 'chat' (the default —
   * collapsed into the chat's "Working…" bar, expandable to the same stream) or
   * 'preview' (the right preview pane). Defaults to 'chat' so the preview pane stays
   * closed until the user opens it. A user preference — persisted like the other
   * chat toggles.
   */
  activityPlacement: 'preview' | 'chat';
}

export interface ExecutionActions {
  setIsLoading: (loading: boolean) => void;
  setExecutionContext: (ctx: ExecutionContext | null) => void;
  setPreviewContent: (content: PreviewContent | null) => void;
  /** Replace the CURRENT preview's data in place (no new history entry) and
   *  persist it. Used by the in-preview "Customize" panel for deterministic
   *  restyles, which edit the artifact you're viewing rather than appending a
   *  new version. */
  updatePreviewData: (data: string) => void;
  navigatePreview: (index: number) => void;
  /** Open the side preview pane, optionally focused on a specific surface (the
   *  per-surface "expand" control passes the clicked content; it's focused in
   *  history, appended if not already there). `sourceMessageId` is the chat
   *  message the surface came from, so its inline copy can hide while the pane
   *  shows it. With no argument, opens the pane on the current/last preview. */
  openPreviewPane: (content?: PreviewContent, sourceMessageId?: string) => void;
  setChatCollapsed: (collapsed: boolean) => void;
  toggleChatCollapsed: () => void;
  setWorkspaceMemory: (value: boolean) => void;
  setMemoryEnabled: (value: boolean) => void;
  setPreferExisting: (preferExisting: boolean) => void;
  toggleMcpServer: (name: string) => void;
  setSelectedMcpServers: (names: string[]) => void;
  toggleAgentBricksEndpoint: (name: string) => void;
  setSelectedAgentBricksEndpoints: (names: string[]) => void;
  toggleSkill: (name: string) => void;
  setSelectedSkills: (names: string[]) => void;
  setActivityPlacement: (placement: 'preview' | 'chat') => void;
  clearPreview: () => void;
  reopenPreview: () => void;

  // Execution lifecycle
  startExecution: (jobId: string, sessionId?: string, opts?: { preservePreview?: boolean }) => void;
  updateExecutionStatus: (status: ExecutionStatus) => void;
  /**
   * Append a token-stream chunk (SSE `llm_chunk`) to this job's live bubble,
   * creating the bubble on the first chunk. Display-only nicety: chunks are
   * dropped unless the user is viewing the job's owner session (appendToMessage
   * writes to the on-screen message list); the terminal message from
   * completeExecution is authoritative either way.
   */
  appendStreamChunk: (jobId: string, chunk: string) => void;
  /**
   * End the current streaming bubble at a task boundary, flushing any paced
   * text still queued. The next chunk opens a fresh bubble, so a multi-task
   * crew reads as header → tokens → header → tokens instead of one bubble with
   * every task's headers piled up after it.
   */
  closeStreamBubble: (jobId: string) => void;
  /**
   * Whether the CURRENT task's tokens are already on screen for this job —
   * an open stream bubble, or text still queued in the pacer for one.
   *
   * A crew announces each task's answer twice: live as ``llm_chunk`` tokens,
   * then again in the ``task_completed`` trace that carries the finished text.
   * While the subprocess event pipe was broken only the second ever arrived, so
   * rendering both looked correct. With streaming working, posting the trace
   * body too prints every answer twice.
   *
   * False when nothing streamed — streaming off, a model that cannot stream, or
   * the owner session off screen (``appendStreamChunk`` returns before opening a
   * bubble). In all of those the trace body is the ONLY copy and must still post.
   */
  hasStreamedTaskText: (jobId: string) => boolean;
  /**
   * Whether this run already reached a terminal state. A `task_completed` trace
   * that arrives afterwards carries output the final answer has superseded, so
   * rendering it prints the answer twice.
   */
  isRunFinalized: (jobId: string) => boolean;
  // jobId routes the completion to the session that OWNS that job, so a run
  // finishing in a backgrounded session (parallel sessions) lands in the right
  // place instead of the single global slot. Omitting it keeps the legacy
  // single-run behavior (route by the current live owner).
  completeExecution: (resultText: string, jobId?: string, surface?: Surface) => void;
  /**
   * Attach a surface that arrived AFTER its run had already finalized.
   * Returns true when it landed.
   *
   * The crew subprocess announces a run twice by design: the plain answer the
   * moment the crew has it, then a second one carrying the composed A2UI surface,
   * which the parent can only build after the subprocess exits. Composition
   * took 44s on one measured run — long after the UI had finalized on the first
   * announcement and dropped the second as a duplicate, which is why a
   * presentation arrived as raw markdown.
   *
   * Deliberately NOT "make completeExecution idempotent". Completion posts a
   * message, moves the preview, clears run state and fires the actions row; the
   * second announcement must do exactly ONE of those things — swap the text for
   * the surface. Anything else and a slow compose double-posts.
   */
  attachSurface: (
    jobId: string | undefined,
    surface: Surface,
    resultText?: string,
  ) => boolean;
  /**
   * Fold one streamed A2UI message into the surface being composed for a run.
   *
   * Composition is slow (a deck measured 140s+) and used to deliver nothing
   * until it was entirely done. The backend now ships each piece as it lands, and
   * this paints them onto the run's LIVE STREAM BUBBLE — the same message
   * `completeExecution` later folds the final answer into. That choice is what
   * keeps this from double-posting: when the finished surface arrives it
   * overwrites this message rather than adding a second one, so no extra
   * bookkeeping is needed on the completion path.
   *
   * A run with no stream bubble (nothing was typed in front of the reader) is
   * skipped: there is no message to paint on, and its surface still arrives whole
   * at completion exactly as before.
   */
  applySurfaceDelta: (
    jobId: string | undefined,
    message: A2uiMessage,
    seq?: number,
  ) => void;
  failExecution: (error: string, jobId?: string) => void;
  /** The session that started a still-tracked job (parallel-session routing). */
  jobOwnerOf: (jobId: string) => string | null;
  /** Drop a job's owner mapping (e.g. when a reconnect finalizes it directly). */
  clearJobOwner: (jobId: string) => void;
  /**
   * Abandon a tracked job whose execution row no longer exists for this
   * workspace (deleted, or it belongs to a group you no longer have selected).
   * Unlike failExecution this posts NO chat message — the run isn't a failure,
   * it's just gone — it only drops the running banner/Stop button AND the durable
   * IndexedDB reconnect marker, so the trace poller and the refresh-reconnect
   * stop resurrecting a dead job and looping 404s. Idempotent (no-op once the
   * job is untracked / already finalized).
   */
  abandonExecution: (jobId: string) => void;

  // Generation lifecycle
  startGeneration: (sessionId?: string) => void;
  completeGeneration: (ownerSessionId?: string) => void;
  failGeneration: (error: string, ownerSessionId?: string) => void;

  // Session-aware state management
  saveSessionState: (sessionId: string) => void;
  restoreSessionState: (sessionId: string) => void;
  hasActiveExecution: (sessionId: string) => boolean;
  /**
   * Park a preview into a BACKGROUNDED session's snapshot (and its history)
   * without touching the live slot. Task outputs of a run whose session isn't
   * on screen reach the UI this way, so the preview is there on switch-back.
   */
  stashSessionPreview: (sessionId: string, preview: PreviewContent) => void;

  // Reset
  resetForSession: () => void;
}

export type ExecutionStore = ExecutionState & ExecutionActions;

/** Zustand-compatible setter for the execution store (also used by helpers). */
export type ExecutionSet = (
  partial: Partial<ExecutionStore> | ((state: ExecutionStore) => Partial<ExecutionStore>),
) => void;

/** Zustand-compatible getter for the execution store. */
export type ExecutionGet = () => ExecutionStore;
