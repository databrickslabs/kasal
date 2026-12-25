/**
 * Module mocks shared by the WorkflowChat test files.
 *
 * Each file registers them with `vi.mock(path, async () => (await import(
 * './WorkflowChat.testMocks')).<factory>())`, so every file gets fresh mock
 * functions. This module must not import any module it mocks.
 */
import { vi } from 'vitest';

export const dispatcherServiceMock = () => ({
  default: {
    dispatch: vi.fn(),
  },
});

export const chatHistoryServiceMock = () => ({
  ChatHistoryService: {
    getOrCreateSession: vi.fn().mockResolvedValue({ session_id: 'test-session-123' }),
    saveMessage: vi.fn().mockResolvedValue(undefined),
    getMessages: vi.fn().mockResolvedValue([]),
    getSessions: vi.fn().mockResolvedValue([]),
    deleteSession: vi.fn().mockResolvedValue(undefined),
  },
});

// The builder's model list is the shared models store, loaded through this.
export const enabledModelsServiceMock = (original: object) => ({
  ...original,
  fetchEnabledModelRows: vi.fn().mockResolvedValue([{
    id: 1, key: 'test-model', name: 'test-model', provider: null, temperature: 0.7,
    context_window: 128000, max_output_tokens: 4096, extended_thinking: false,
    enabled: true, created_at: '', updated_at: '',
  }]),
});

export const traceServiceMock = () => ({
  default: {
    getTraces: vi.fn().mockResolvedValue([]),
    getTracesByJobId: vi.fn().mockResolvedValue([]),
  },
});

export const workflowStoreMock = () => ({
  useWorkflowStore: () => ({
    setNodes: vi.fn(),
    setEdges: vi.fn(),
  }),
});

export const crewExecutionStoreMock = () => ({
  useCrewExecutionStore: () => ({
    setInputMode: vi.fn(),
    inputMode: 'chat',
    setInputVariables: vi.fn(),
    executeCrew: vi.fn(),
    executeFlow: vi.fn(),
    processType: 'sequential',
    setProcessType: vi.fn(),
    managerLLM: '',
    setManagerLLM: vi.fn(),
    reasoningEnabled: false,
    setReasoningEnabled: vi.fn(),
    reasoningConfig: { reasoning_effort: 'low' },
    setReasoningConfig: vi.fn(),
  }),
});

export const chatMessagesStoreMock = () => {
  const storeState: {
    messagesBySession: Record<string, unknown[]>;
    setMessages: ReturnType<typeof vi.fn>;
    setCurrentSession: ReturnType<typeof vi.fn>;
  } = {
    messagesBySession: {},
    setMessages: vi.fn(),
    setCurrentSession: vi.fn(),
  };
  const hook = Object.assign(
    (selector?: (state: typeof storeState) => unknown) => {
      if (typeof selector === 'function') return selector(storeState);
      return storeState;
    },
    {
      // getState() returns the raw store state — used by the setMessages fix
      // to read the latest messages instead of a stale render-time snapshot.
      getState: () => storeState,
    },
  );
  return {
    useChatMessagesStore: hook,
    deduplicateMessages: (msgs: unknown[]) => msgs,
    // Export internal state handle for tests that need to mutate it
    __storeState: storeState,
  };
};

export const knowledgeConfigStoreMock = () => ({
  useKnowledgeConfigStore: () => ({
    isMemoryBackendConfigured: false,
    isKnowledgeSourceEnabled: false,
    checkConfiguration: vi.fn(),
  }),
});

export const uiLayoutMock = () => ({
  useUILayoutState: () => ({
    chatPanelVisible: true,
    chatPanelCollapsed: false,
    chatPanelWidth: 450,
  }),
  useUILayoutStore: Object.assign(() => ({ chatPanelSide: 'right', setChatPanelSide: vi.fn() }), { getState: () => ({ assistantDockHeight: 0, setAssistantDockHeight: vi.fn(), setFlowPanelTab: vi.fn(), setAssistantPanelVisible: vi.fn() }) }),
});

export const chatSessionValue = () => ({
  sessionId: 'test-session-123',
  setSessionId: vi.fn(),
  chatSessions: [],
  setChatSessions: vi.fn(),
  isLoadingSessions: false,
  currentSessionName: 'New Chat',
  setCurrentSessionName: vi.fn(),
  saveMessageToBackend: vi.fn().mockResolvedValue(undefined),
  loadChatSessions: vi.fn(),
  loadSessionMessages: vi.fn(),
  startNewChat: vi.fn(),
});

export const chatSessionMock = () => ({
  useChatSession: () => chatSessionValue(),
});

export const executionMonitoringMock = () => {
  // Mutable handle so tests can simulate a running execution.
  const execState: { executingJobId: string | null } = { executingJobId: null };
  return {
    useExecutionMonitoring: () => ({
      executingJobId: execState.executingJobId,
      setExecutingJobId: vi.fn(),
      lastExecutionJobId: null,
      setLastExecutionJobId: vi.fn(),
      executionStartTime: null,
      markPendingExecution: vi.fn(),
    }),
    __execState: execState,
  };
};

export const chatMessageItemMock = () => ({
  ChatMessageItem: ({ message }: { message: { content: string } }) => (
    <div data-testid="chat-message">{message.content}</div>
  ),
});

export const knowledgeFileUploadMock = () => ({
  KnowledgeFileUpload: () => <div data-testid="knowledge-upload">Upload</div>,
});

export const canvasLayoutManagerMock = () => ({
  CanvasLayoutManager: class MockCanvasLayoutManager {
    getAgentNodePosition = vi.fn().mockReturnValue({ x: 100, y: 100 });
    getTaskNodePosition = vi.fn().mockReturnValue({ x: 380, y: 100 });
    updateUIState = vi.fn();
    updateScreenDimensions = vi.fn();
    getLayoutDebugInfo = vi.fn().mockReturnValue({});
    constructor() {}
  },
});

export const flowServiceMock = () => ({ FlowService: { generateFlow: vi.fn() } });
