/**
 * Helpers shared by the WorkflowChat test files. Module mocks live in
 * WorkflowChat.testMocks.tsx; this module must not import WorkflowChat.
 */
import { afterEach, beforeEach, vi } from 'vitest';
import type { Edge, Node } from 'reactflow';

/** The props the tests render WorkflowChat with, with fresh callbacks. */
export const createChatProps = (overrides: { chatSessionId?: string } = {}) => ({
  onNodesGenerated: vi.fn(),
  onLoadingStateChange: vi.fn(),
  selectedModel: 'test-model',
  selectedTools: [],
  isVisible: true,
  setSelectedModel: vi.fn(),
  nodes: [] as Node[],
  edges: [] as Edge[],
  onExecuteCrew: vi.fn(),
  onToggleCollapse: vi.fn(),
  chatSessionId: 'test-session-123',
  onOpenLogs: vi.fn(),
  ...overrides,
});

/** An agent and a task: enough crew content to execute. */
export const crewNodes = (): Node[] => [
  { id: 'agent-1', type: 'agentNode', position: { x: 0, y: 0 }, data: {} },
  { id: 'task-1', type: 'taskNode', position: { x: 100, y: 0 }, data: {} },
];

/** Clear mocks before each test and restore real timers after it. */
export function setupChatLifecycle() {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.useRealTimers();
  });
}

/** The mocked chat-messages store's state (see chatMessagesStoreMock). */
export const getStore = async () =>
  (await import('./store/chatMessagesStore')) as unknown as {
    __storeState: { messagesBySession: Record<string, unknown[]> };
  };

/** The mocked execution monitor's state (see executionMonitoringMock). */
export const getExecState = async () =>
  (await import('./hooks/useExecutionMonitoring')) as unknown as {
    __execState: { executingJobId: string | null };
  };

/**
 * Pre-populate messages so the empty state (which contains command text like "/help")
 * does not render and conflict with slash menu assertions.
 * The useChatSession mock always returns sessionId 'test-session-123'.
 */
export function seedSlashSession() {
  beforeEach(async () => {
    vi.clearAllMocks();
    const { __storeState } = await getStore();
    __storeState.messagesBySession['test-session-123'] = [
      { id: 'msg-seed', type: 'assistant', content: 'Hello', timestamp: new Date().toISOString() },
    ];
  });

  afterEach(async () => {
    const { __storeState } = await getStore();
    delete __storeState.messagesBySession['test-session-123'];
  });
}

/** Reset the transcript and the running job after each run-activity test. */
export function setupRunActivityLifecycle() {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(async () => {
    (await getStore()).__storeState.messagesBySession = {};
    (await getExecState()).__execState.executingJobId = null;
  });
}
