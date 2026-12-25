/**
 * WorkflowChat's transcript: which run activity it shows, how it follows
 * streaming output, and the catalog action for restored conversations.
 */

import React from 'react';
import { act, render, screen, fireEvent, within } from '@testing-library/react';
import { vi, describe, it, expect, beforeEach, afterEach } from 'vitest';
import WorkflowChat from './WorkflowChat';
import { useBuilderCanvasStore } from '../../../app/sessions/builderCanvasStore';
import { useGroupStore } from '../../../store/groups';
import { usePermissionStore } from '../../../store/permissions';
import { createChatProps, getExecState, getStore, setupRunActivityLifecycle } from './WorkflowChat.testUtils';
vi.mock('../../chat/api/prompt', () => ({ improveChatPrompt: vi.fn() }));

// Mock DOM methods not implemented in jsdom
Element.prototype.scrollIntoView = vi.fn();

// Mock all dependencies (factories in WorkflowChat.testMocks.tsx)
vi.mock('../../../api/execution/DispatcherService', async () => (await import('./WorkflowChat.testMocks')).dispatcherServiceMock());
vi.mock('../../../api/chat/ChatHistoryService', async () => (await import('./WorkflowChat.testMocks')).chatHistoryServiceMock());
vi.mock('../../../api/config/EnabledModelsService', async (importOriginal) =>
  (await import('./WorkflowChat.testMocks')).enabledModelsServiceMock(await importOriginal<object>()));
vi.mock('../../../api/execution/TraceService', async () => (await import('./WorkflowChat.testMocks')).traceServiceMock());
vi.mock('../../../api/workflow/FlowService', async () => (await import('./WorkflowChat.testMocks')).flowServiceMock());
vi.mock('../../../store/workflow', async () => (await import('./WorkflowChat.testMocks')).workflowStoreMock());
vi.mock('../../../store/crewExecution', async () => (await import('./WorkflowChat.testMocks')).crewExecutionStoreMock());
vi.mock('./store/chatMessagesStore', async () => (await import('./WorkflowChat.testMocks')).chatMessagesStoreMock());
vi.mock('../../../store/knowledgeConfigStore', async () => (await import('./WorkflowChat.testMocks')).knowledgeConfigStoreMock());
vi.mock('../../../store/uiLayout', async () => (await import('./WorkflowChat.testMocks')).uiLayoutMock());
vi.mock('./hooks/useChatSession', async () => (await import('./WorkflowChat.testMocks')).chatSessionMock());
vi.mock('./hooks/useExecutionMonitoring', async () => (await import('./WorkflowChat.testMocks')).executionMonitoringMock());
vi.mock('./components/ChatMessageItem', async () => (await import('./WorkflowChat.testMocks')).chatMessageItemMock());
vi.mock('./KnowledgeFileUpload', async () => (await import('./WorkflowChat.testMocks')).knowledgeFileUploadMock());
vi.mock('../canvas/lib/CanvasLayoutManager', async () => (await import('./WorkflowChat.testMocks')).canvasLayoutManagerMock());

describe('Run activity rendering (removed from chat — lives in ShowTrace)', () => {
  const activityProps = createChatProps();
  setupRunActivityLifecycle();

  it('does not render trace messages — run activity lives in ShowTrace', async () => {
    (await getExecState()).__execState.executingJobId = 'job-1';
    (await getStore()).__storeState.messagesBySession['test-session-123'] = [
      { id: 'u1', type: 'user', content: 'run crew', timestamp: new Date() },
      { id: 't1', type: 'trace', content: 'step one', timestamp: new Date(), jobId: 'job-1' },
      { id: 't2', type: 'trace', content: 'step two', timestamp: new Date(), jobId: 'job-1' },
    ];

    render(<WorkflowChat {...activityProps} />);

    expect(screen.queryAllByTestId('grouped-trace-messages')).toHaveLength(0);
    expect(screen.queryByText('step one')).not.toBeInTheDocument();
    expect(screen.getByText('run crew')).toBeInTheDocument();
  });

  it('does not render historical trace messages either', async () => {
    (await getStore()).__storeState.messagesBySession['test-session-123'] = [
      { id: 't1', type: 'trace', content: 'old step', timestamp: new Date(), jobId: 'job-9' },
      { id: 'a1', type: 'assistant', content: 'final answer', timestamp: new Date() },
    ];

    render(<WorkflowChat {...activityProps} />);

    expect(screen.queryAllByTestId('grouped-trace-messages')).toHaveLength(0);
    expect(screen.queryByText('old step')).not.toBeInTheDocument();
    expect(screen.getByText('final answer')).toBeInTheDocument();
  });
});

describe('Run activity rendering — execution messages', () => {
  const activityProps = createChatProps();
  setupRunActivityLifecycle();

  it('shows no live activity placeholder while executing', async () => {
    (await getExecState()).__execState.executingJobId = 'job-1';
    (await getStore()).__storeState.messagesBySession['test-session-123'] = [
      { id: 'u1', type: 'user', content: 'run crew', timestamp: new Date() },
      { id: 'exec-pending-1', type: 'execution', content: '⏳ Preparing to execute crew...', timestamp: new Date() },
    ];

    render(<WorkflowChat {...activityProps} />);

    expect(screen.queryAllByTestId('grouped-trace-messages')).toHaveLength(0);
    expect(screen.queryByText(/Preparing to execute/)).not.toBeInTheDocument();
  });

  it('still filters execution start/complete noise messages', async () => {
    (await getStore()).__storeState.messagesBySession['test-session-123'] = [
      { id: 'e1', type: 'execution', content: '🚀 Started execution: foo', timestamp: new Date() },
      { id: 'e2', type: 'execution', content: '✅ Execution completed successfully', timestamp: new Date() },
      { id: 'a1', type: 'assistant', content: 'All done', timestamp: new Date() },
    ];

    render(<WorkflowChat {...activityProps} />);

    expect(screen.queryByText(/Started execution/)).not.toBeInTheDocument();
    expect(screen.queryByText(/completed successfully/)).not.toBeInTheDocument();
    expect(screen.getByText('All done')).toBeInTheDocument();
  });
});

it('holds the reading position during streaming and resumes following only at the bottom', async () => {
  const { __storeState: state } = await import('./store/chatMessagesStore') as unknown as {
    __storeState: { messagesBySession: Record<string, unknown[]> };
  };
  const props = { onNodesGenerated: vi.fn(), onLoadingStateChange: vi.fn() };
  const stream = (content: string) => { state.messagesBySession['test-session-123'] = [
    { id: 'stream', type: 'assistant', content, timestamp: new Date(), isIntermediate: true },
  ]; };
  stream('Earlier output');
  const { rerender } = render(<WorkflowChat {...props} />);
  const viewport = screen.getByTestId('builder-conversation-scroll');
  Object.defineProperties(viewport, { scrollHeight: { value: 2000, configurable: true }, clientHeight: { value: 500 } });
  stream('Earlier output plus tokens');
  rerender(<WorkflowChat {...props} />);
  expect(viewport.scrollTop).toBe(2000);
  fireEvent.wheel(viewport, { deltaY: -10 });
  viewport.scrollTop = 1490; // Even a small upward scroll must pause following.
  fireEvent.scroll(viewport);
  stream('More tokens arriving');
  rerender(<WorkflowChat {...props} />);
  expect(viewport.scrollTop).toBe(1490);
  viewport.scrollTop = 800;
  fireEvent.scroll(viewport);
  stream('Still producing output');
  rerender(<WorkflowChat {...props} />);
  expect(viewport.scrollTop).toBe(800);
  viewport.scrollTop = 1500;
  fireEvent.scroll(viewport);
  Object.defineProperty(viewport, 'scrollHeight', { value: 2200 });
  stream('Follow these new tokens');
  rerender(<WorkflowChat {...props} />);
  expect(viewport.scrollTop).toBe(2200);
  state.messagesBySession = {};
});

describe('Catalog actions for restored builder conversations', () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    useBuilderCanvasStore.setState({ canvases: [], activeCanvasId: null });
    useGroupStore.setState({ currentGroupId: 'catalog-test' });
    usePermissionStore.setState({ allowAgentBuilder: true, allowFlowBuilder: true, userRole: 'admin' });
    const { __storeState } = await import('./store/chatMessagesStore') as unknown as {
      __storeState: { messagesBySession: Record<string, unknown[]> };
    };
    __storeState.messagesBySession = {};
    const { __execState } = await import('./hooks/useExecutionMonitoring') as unknown as {
      __execState: { executingJobId: string | null };
    };
    __execState.executingJobId = null;
  });
  afterEach(() => useBuilderCanvasStore.setState({ canvases: [], activeCanvasId: null }));

  it.each([['crew', true], ['flow', true], ['crew', false], ['flow', false]] as const)('offers catalog saving in a loaded %s conversation without a generated-plan message (linked=%s)', async (builderMode, linked) => {
    const tabs = useBuilderCanvasStore.getState();
    const id = tabs.createCanvas('Loaded from history', builderMode);
    const nodes = [{ id: 'node', type: builderMode === 'flow' ? 'crewNode' : 'agentNode', position: { x: 0, y: 0 }, data: { label: 'Adapted' } }];
    if (builderMode === 'flow') {
      tabs.updateCanvasFlowNodes(id, nodes);
      if (linked) tabs.updateCanvasFlowInfo(id, 'catalog-42', 'Saved flow');
    } else {
      tabs.updateCanvasNodes(id, nodes);
      if (linked) tabs.updateCanvasCrewInfo(id, 'catalog-42', 'Saved crew');
    }
    useBuilderCanvasStore.setState(state => ({ canvases: state.canvases.map(canvas => ({ ...canvas, group_id: 'catalog-test', chatSessionId: 'test-session-123' })) }));
    render(<WorkflowChat builderMode={builderMode} chatSessionId="test-session-123" />);
    const conversation = within(screen.getByTestId('builder-conversation-scroll'));
    const label = linked ? 'Update catalog' : 'Save to catalog';
    expect(conversation.getByRole('button', { name: label })).toBeEnabled();
    const spy = vi.spyOn(window, 'dispatchEvent');
    fireEvent.click(conversation.getByRole('button', { name: label }));
    const kind = builderMode === 'flow' ? 'Flow' : 'Crew';
    const event = spy.mock.calls.map(([event]) => event).find(event => event.type === (linked ? `updateExisting${kind}` : `openSave${kind}Dialog`)) as CustomEvent;
    expect(event.detail).toMatchObject({ tabId: id, [builderMode === 'flow' ? 'flowId' : 'crewId']: linked ? 'catalog-42' : undefined });
    await act(async () => event.detail.onSaved({ name: 'Saved item' }));
    expect(conversation.getByRole('button', { name: 'Saved to catalog' })).toBeDisabled();
    spy.mockRestore();
  });

  it('does not offer to save a canvas belonging to another conversation', () => {
    const tabs = useBuilderCanvasStore.getState();
    const id = tabs.createCanvas('Other conversation', 'crew');
    tabs.updateCanvasNodes(id, [{ id: 'node', type: 'agentNode', position: { x: 0, y: 0 }, data: {} }]);
    useBuilderCanvasStore.setState(state => ({ canvases: state.canvases.map(canvas => ({ ...canvas, group_id: 'catalog-test', chatSessionId: 'another-session' })) }));
    render(<WorkflowChat chatSessionId="test-session-123" />);
    expect(screen.queryByRole('button', { name: /^(Save to catalog|Update catalog)$/ })).not.toBeInTheDocument();
  });
});
