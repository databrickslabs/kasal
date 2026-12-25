/**
 * Shared harness for the ChatWorkspace component tests.
 *
 * Every ChatWorkspace test file mocks the same collaborators (stores, hooks,
 * API clients, the chat/preview panes). The mutable mock state lives in `h`,
 * and `mocks` holds one factory per mocked module. Each test file loads this
 * module through `vi.hoisted` and passes the factories to its own `vi.mock`
 * calls, so the mocks stay declared (and hoisted) in the file that uses them.
 */
import { act, fireEvent, screen } from '@testing-library/react';
import { vi } from 'vitest';
import { useUILayoutStore } from '../../store/uiLayout';
import { ChatContainerStub, PreviewPanelStub } from './ChatWorkspace.testStubs';

type Callback = (...a: unknown[]) => unknown;
type ToolLists = { agents?: { tools?: unknown[] }[]; tasks?: { tools?: unknown[] }[] };

function createSessionState() {
  return {
    sessions: [
      { id: 's1', title: 'One', updatedAt: new Date(), createdAt: new Date() },
      { id: 's2', title: 'Two', updatedAt: new Date(), createdAt: new Date() },
    ],
    currentSessionId: 's1' as string | null,
    messages: [] as unknown[],
    addMessage: vi.fn((..._a: unknown[]) => 'mid'),
    addMessageToTargetSession: vi.fn((..._a: unknown[]) => 'mid'),
    updateMessage: vi.fn(),
    updateMessageInTargetSession: vi.fn(),
    clearMessages: vi.fn(),
    init: vi.fn(async () => {}),
    reloadForGroup: vi.fn(async () => {}),
    switchSession: vi.fn(async () => {}),
    createNewSession: vi.fn(async () => 's-new'),
    ensureSession: vi.fn(async () => 's1'),
    saveUserMessage: vi.fn(async () => 'user-message'),
    startNewChat: vi.fn(),
    deleteSession: vi.fn(async () => {}),
    renameSession: vi.fn(async () => {}),
  };
}

/** Mirrors the real store: a job is "owned" while it matches the active execution. */
function ownerOfLiveJob(jobId: string): string | null {
  const ae = h.exec.activeExecution as { jobId?: string } | null;
  return ae && ae.jobId === jobId ? 'owner-session' : null;
}

function createPreviewState() {
  return {
    previewContent: null as unknown,
    previewOwnerSessionId: null as unknown,
    previewHistory: [] as unknown[],
    previewIndex: 0,
    previewPaneOpen: false,
    chatCollapsed: false,
    navigatePreview: vi.fn(),
    openPreviewPane: vi.fn(),
    updatePreviewData: vi.fn(),
    setPreviewContent: vi.fn(),
    stashSessionPreview: vi.fn(),
    reopenPreview: vi.fn(),
    clearPreview: vi.fn(),
    toggleChatCollapsed: vi.fn(),
  };
}

function createRunState() {
  return {
    isExecuting: false,
    isGenerating: false,
    isLoading: false,
    executionContext: null as unknown,
    executionOwnerSessionId: 's1' as string | null,
    activeExecution: null as unknown,
    selectedMcpServers: [] as string[],
    routedCapability: null,
    runStartedAt: null as number | null,
    runningJobBySession: {} as Record<string, string>,
    hasActiveExecution: vi.fn(() => false),
    // False = nothing streamed, so a task_completed trace still posts its body.
    // That is what these tests assert; when tokens HAVE streamed the body is
    // skipped as a duplicate (see useChatRunStream).
    hasStreamedTaskText: vi.fn(() => false),
    // False = the run is still live, so a task_completed trace still posts its
    // body. Once finalized the body is stale and is dropped (useChatRunStream).
    isRunFinalized: vi.fn(() => false),
    // A job is "owned"/tracked while it matches the active execution; returns
    // null otherwise (and after it finalizes).
    jobOwnerOf: vi.fn(ownerOfLiveJob),
  };
}

function createRunActions() {
  return {
    setIsLoading: vi.fn(),
    setExecutionContext: vi.fn(),
    // Records which published capability a routed run used, so the answer
    // message can carry it and the router can see it next turn.
    setRoutedCapability: vi.fn(),
    startExecution: vi.fn(),
    startGeneration: vi.fn(),
    completeExecution: vi.fn(),
    failExecution: vi.fn(),
    completeGeneration: vi.fn(),
    failGeneration: vi.fn(),
    clearJobOwner: vi.fn(),
    abandonExecution: vi.fn(),
    updateExecutionStatus: vi.fn(),
    saveSessionState: vi.fn(),
    restoreSessionState: vi.fn(),
    resetForSession: vi.fn(),
  };
}

function createAppState() {
  return {
    selectedModel: 'm1',
    sidebarOpen: true,
    toolNameMap: {} as Record<string, string>,
    savedCrews: [] as { id: string; name: string }[],
    savedFlows: [] as { id: string; name: string }[],
    init: vi.fn(),
    setTheme: vi.fn(),
    syncModelSelection: vi.fn(),
    loadTools: vi.fn(),
    loadCatalog: vi.fn(async () => {}),
    setSelectedModel: vi.fn(),
    setSidebarOpen: vi.fn(),
    catalogOpen: false,
    setCatalogOpen: vi.fn(),
  };
}

function createApiMocks() {
  return {
    createExecution: vi.fn(async (..._a: unknown[]): Promise<unknown> => ({ job_id: 'job-1' })),
    listExecutions: vi.fn(async (..._a: unknown[]): Promise<unknown> => []),
    stopExecution: vi.fn(async (..._a: unknown[]): Promise<unknown> => undefined),
    getExecutionStatus: vi.fn(async (..._a: unknown[]): Promise<unknown> => ({ status: 'running' })),
    getExecution: vi.fn(async (..._a: unknown[]): Promise<unknown> => ({ status: 'running' })),
    getJobTraces: vi.fn(async (..._a: unknown[]): Promise<unknown> => []),
    saveGeneratedCrew: vi.fn(async (..._a: unknown[]): Promise<unknown> => ({ id: 'crew-1', name: 'Saved Crew' })),
    saveSessionPreview: vi.fn((..._a: unknown[]): unknown => undefined),
    getSessionPreview: vi.fn(async (..._a: unknown[]): Promise<unknown> => null),
    setSessionRunningJob: vi.fn(async (..._a: unknown[]): Promise<unknown> => undefined),
    getSessionRunningJob: vi.fn(async (..._a: unknown[]): Promise<unknown> => null),
    clearSessionRunningJob: vi.fn(async (..._a: unknown[]): Promise<unknown> => undefined),
    parsePreview: vi.fn((..._a: unknown[]): unknown => null),
    detectVars: vi.fn((..._a: unknown[]): unknown[] => []),
  };
}

/** Shared, mutable mock state + captured callbacks for every mocked module. */
export const h = {
  session: createSessionState(),
  exec: { ...createPreviewState(), ...createRunState(), ...createRunActions() },
  models: { models: [{ key: 'm1', name: 'Model 1' }], ensureFresh: vi.fn(async () => {}) },
  app: createAppState(),
  theme: { isDarkMode: false },
  streamOpts: {} as Record<string, Callback>,
  genOpts: {} as Record<string, Callback>,
  dispatcherOpts: {} as Record<string, Callback>,
  dispatcherSend: vi.fn(async (..._a: unknown[]) => {}),
  setLastGenerated: vi.fn(),
  startStream: vi.fn((..._a: unknown[]) => {}),
  stopStream: vi.fn((..._a: unknown[]) => {}),
  streamApi: undefined as undefined | Record<string, Callback>,
  ...createApiMocks(),
};

/** A minimal zustand-style hook over a plain object (selector + get/setState). */
function storeHook(obj: Record<string, unknown>) {
  const hook = ((sel: (s: unknown) => unknown) => sel(obj)) as unknown as {
    (sel: (s: unknown) => unknown): unknown;
    getState: () => unknown;
    setState: (patch: unknown) => void;
  };
  hook.getState = () => obj;
  hook.setState = (patch: unknown) => {
    const next = typeof patch === 'function'
      ? (patch as (s: unknown) => Record<string, unknown>)(obj)
      : patch;
    Object.assign(obj, next as Record<string, unknown>);
  };
  return hook;
}

// Faithful-enough stand-in (the real impl is covered in crews.test.ts):
// true when any agent/task lists the GenieTool by name.
function usesGenieTool(data: ToolLists) {
  const items = [...(data?.agents ?? []), ...(data?.tasks ?? [])];
  return items.some((x) => Array.isArray(x?.tools) && x.tools.includes('GenieTool'));
}

// Faithful-enough stand-in: drops the 'GenieTool' name from tool lists.
function stripGenieTools(data: ToolLists) {
  const strip = <T extends { tools?: unknown[] }>(item: T) => ({
    ...item,
    tools: (item.tools ?? []).filter((t) => t !== 'GenieTool'),
  });
  return { ...data, agents: (data?.agents ?? []).map(strip), tasks: (data?.tasks ?? []).map(strip) };
}

class CrewNameConflictError extends Error {
  crewName: string;
  constructor(crewName: string) {
    super(`A crew named "${crewName}" already exists.`);
    this.name = 'CrewNameConflictError';
    this.crewName = crewName;
  }
}

function useDispatcherStub(opts: Record<string, Callback>) {
  Object.assign(h.dispatcherOpts, opts);
  return { sendMessage: h.dispatcherSend, setLastGenerated: h.setLastGenerated, isDispatching: { current: false } };
}

function useExecutionStreamStub(opts: Record<string, Callback>) {
  Object.assign(h.streamOpts, opts);
  // Return a STABLE object (like the real hook) so a consumer effect that
  // depends on `executionStream` doesn't re-run on every render — an unstable
  // object re-fired the reconnect effect and, across the reconnect tests,
  // double-counted startExecution.
  h.streamApi ??= {
    startStream: (...a: unknown[]) => h.startStream(...a),
    stopStream: (...a: unknown[]) => h.stopStream(...a),
    awaitLateSurface: () => {},
  };
  return h.streamApi;
}

/** Forwards every call of `name` to the matching mock on `h`. */
function forwardTo(names: (keyof typeof h)[]) {
  return Object.fromEntries(
    names.map((name) => [name, (...a: unknown[]) => (h[name] as Callback)(...a)]),
  );
}

/** One factory per mocked module; pass each to `vi.mock` in the test file. */
export const mocks = {
  sessionStore: () => ({ useSessionStore: storeHook(h.session) }),
  executionStore: () => ({
    useExecutionStore: storeHook(h.exec),
    // The run registers the message holding its task output so completion can
    // replace THAT message with the full answer (see executionStore).
    rememberTaskOutputMessage: vi.fn(),
  }),
  appStore: () => ({ useAppStore: storeHook(h.app) }),
  modelsStore: () => ({ useModelsStore: storeHook(h.models) }),
  themeStore: () => ({ useThemeStore: storeHook(h.theme) }),
  dispatcher: () => ({ useDispatcher: useDispatcherStub }),
  executionStream: () => ({ useExecutionStream: useExecutionStreamStub }),
  generationStreamManager: () => ({
    // Capture the per-call callbacks (the consumer passes them when it starts a
    // generation) into h.genOpts so tests can fire stream events on them, then
    // record the stream start like the old hook's startStream.
    startGenerationStream: (generationId: string, callbacks: Record<string, Callback>) => {
      Object.assign(h.genOpts, callbacks);
      h.startStream(generationId);
    },
    stopGenerationStream: (generationId: string) => h.stopStream(generationId),
    stopAllGenerationStreams: () => h.stopStream(),
  }),
  executionsApi: () => forwardTo([
    'createExecution', 'listExecutions', 'stopExecution', 'getExecutionStatus', 'getExecution', 'getJobTraces',
  ]),
  crewsApi: () => ({
    ...forwardTo(['saveGeneratedCrew']),
    CrewNameConflictError,
    usesGenieTool,
    stripGenieTools,
  }),
  sessionApi: () => forwardTo([
    'saveSessionPreview', 'getSessionPreview', 'setSessionRunningJob', 'getSessionRunningJob', 'clearSessionRunningJob',
  ]),
  previewPanel: () => ({ default: PreviewPanelStub }),
  preview: () => ({ parsePreviewContent: (...a: unknown[]) => h.parsePreview(...a) }),
  chatContainer: () => ({ default: ChatContainerStub }),
  // Default: no detected variables (dialog stays closed). Overridable per test.
  variableDetector: () => ({
    detectVariablesFromNodes: (...a: unknown[]) => h.detectVars(...a),
    detectVariablesFromGenerated: (...a: unknown[]) => h.detectVars(...a),
  }),
  crewConfigBuilder: () => ({
    buildCrewConfig: vi.fn(() => ({ cfg: 'crew' })),
    buildFlowConfig: vi.fn(() => ({ cfg: 'flow' })),
    buildCrewConfigFromGenerated: vi.fn(() => ({ cfg: 'gen' })),
  }),
};

function resetApiDefaults() {
  h.parsePreview.mockReturnValue(null);
  h.detectVars.mockReturnValue([]);
  h.createExecution.mockResolvedValue({ job_id: 'job-1' });
  h.getSessionPreview.mockResolvedValue(null);
  h.stopExecution.mockResolvedValue(undefined);
  h.listExecutions.mockResolvedValue([]);
  h.saveGeneratedCrew.mockResolvedValue({ id: 'crew-1', name: 'Saved Crew' });
}

function resetExecutionFlags() {
  h.exec.previewContent = null;
  h.exec.previewOwnerSessionId = null;
  h.exec.previewPaneOpen = false;
  h.exec.executionOwnerSessionId = 's1';
  // Reset shared execution flags so per-test toggles don't leak across tests.
  h.exec.isExecuting = false;
  h.exec.isGenerating = false;
  h.exec.isLoading = false;
  h.exec.chatCollapsed = false;
  h.exec.activeExecution = null;
  h.exec.selectedMcpServers = [];
  h.exec.hasActiveExecution = vi.fn(() => false);
  // Restore the default ownership mock each test (tracked iff it's the live
  // execution) so a test that overrides jobOwnerOf can't leak into later ones.
  h.exec.jobOwnerOf = vi.fn(ownerOfLiveJob);
}

function resetChatContainerInputs() {
  const g = globalThis as { __ccMsg?: string; __crewPlan?: unknown; __genData?: unknown; __refineMsg?: string };
  g.__ccMsg = 'hello world';
  delete g.__crewPlan;
  delete g.__genData;
  delete g.__refineMsg;
}

/** The per-test reset every ChatWorkspace component test runs first. */
export function resetChatWorkspaceHarness() {
  useUILayoutStore.setState({ appMode: 'chat', areFlowsVisible: false });
  vi.clearAllMocks();
  h.session.currentSessionId = 's1';
  h.session.messages = [];
  h.app.sidebarOpen = true;
  h.app.selectedModel = 'm1';
  h.theme.isDarkMode = false;
  resetApiDefaults();
  resetExecutionFlags();
  resetChatContainerInputs();
  Element.prototype.scrollIntoView = vi.fn();
}

/** Sends `msg` through the (stubbed) chat container's send button. */
export async function send(msg: string) {
  (globalThis as { __ccMsg?: string }).__ccMsg = msg;
  await act(async () => { fireEvent.click(screen.getByTestId('cc-send')); });
}

// The generation-stream manager exposes its callbacks per startGenerationStream
// call (not at render), so start a generation first to capture them into
// h.genOpts before firing stream events. Pass session='' to leave the
// generation UNregistered (to exercise the no-owner fallback).
export function startGen(generationId = 'gen-1', session = 's1') {
  act(() => { h.dispatcherOpts.onStartGenerationStream(generationId, session); });
}
