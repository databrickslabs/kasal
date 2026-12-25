/**
 * WorkflowChat chat commands: executing crews and flows, input modes, message
 * dispatch, variable collection and the "/" command menu.
 */

import React from 'react';
import { act, render, screen, fireEvent, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { vi, describe, it, expect, beforeEach, afterEach, Mock } from 'vitest';
import { Node, Edge } from 'reactflow';
import WorkflowChat from './WorkflowChat';
import { createChatProps, crewNodes, seedSlashSession, setupChatLifecycle } from './WorkflowChat.testUtils';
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

describe('Execute Commands', () => {
  const defaultProps = createChatProps();
  setupChatLifecycle();

  it('handles execute crew command when crew content exists', async () => {
    const nodesWithCrew = crewNodes();

    const mockOnExecuteCrew = vi.fn();

    render(<WorkflowChat {...defaultProps} nodes={nodesWithCrew} onExecuteCrew={mockOnExecuteCrew} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'execute crew');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    await waitFor(() => {
      expect(mockOnExecuteCrew).toHaveBeenCalled();
    });
  });

  it('handles "ec" shortcut command', async () => {
    const nodesWithCrew = crewNodes();

    const mockOnExecuteCrew = vi.fn();

    render(<WorkflowChat {...defaultProps} nodes={nodesWithCrew} onExecuteCrew={mockOnExecuteCrew} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'ec');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    await waitFor(() => {
      expect(mockOnExecuteCrew).toHaveBeenCalled();
    });
  });

  it('handles "run" command', async () => {
    const nodesWithCrew = crewNodes();

    const mockOnExecuteCrew = vi.fn();

    render(<WorkflowChat {...defaultProps} nodes={nodesWithCrew} onExecuteCrew={mockOnExecuteCrew} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'run');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    await waitFor(() => {
      expect(mockOnExecuteCrew).toHaveBeenCalled();
    });
  });
});

describe('Input Mode Commands', () => {
  const defaultProps = createChatProps();
  setupChatLifecycle();

  it('handles input mode dialog command', async () => {
    render(<WorkflowChat {...defaultProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'input mode dialog');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    // The input should be cleared after processing
    await waitFor(() => {
      expect(input).toHaveValue('');
    });
  });

  it('handles input mode chat command', async () => {
    render(<WorkflowChat {...defaultProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'input mode chat');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    await waitFor(() => {
      expect(input).toHaveValue('');
    });
  });
});

describe('Message Dispatch', () => {
  const defaultProps = createChatProps();
  setupChatLifecycle();

  it('dispatches message to service when sending', async () => {
    const DispatcherService = await import('../../../api/execution/DispatcherService');
    (DispatcherService.default.dispatch as Mock).mockResolvedValue({
      dispatcher: { intent: 'generate_agent', confidence: 0.95 },
      generation_result: {
        name: 'Test Agent',
        role: 'Tester',
        goal: 'Test things',
        backstory: 'A test agent',
      },
    });

    render(<WorkflowChat {...defaultProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'Create an agent');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    await waitFor(() => {
      expect(DispatcherService.default.dispatch).toHaveBeenCalledWith({
        message: 'Create an agent',
        session_id: 'test-session-123',
        model: 'test-model',
        tools: [],
        mcp_servers: [],
      }, expect.any(Function), expect.any(AbortSignal));
    });
  });

  it('handles dispatch errors gracefully', async () => {
    const DispatcherService = await import('../../../api/execution/DispatcherService');
    (DispatcherService.default.dispatch as Mock).mockRejectedValue(new Error('Network error'));

    render(<WorkflowChat {...defaultProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, 'Create an agent');
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    // Should not throw and should clear loading state
    await waitFor(() => {
      expect(input).not.toBeDisabled();
    });
  });
});

describe('Variable Extraction', () => {
  // These tests verify the extractVariablesFromNodes behavior indirectly
  // by checking the variable collection flow

  const propsWithVariableNodes = {
    onNodesGenerated: vi.fn(),
    onLoadingStateChange: vi.fn(),
    selectedModel: 'test-model',
    selectedTools: [],
    isVisible: true,
    setSelectedModel: vi.fn(),
    nodes: [
      {
        id: 'agent-1',
        type: 'agentNode',
        position: { x: 0, y: 0 },
        data: {
          role: 'Analyst for {company}',
          goal: 'Analyze {topic}',
          backstory: 'Expert in {domain}',
        },
      },
      {
        id: 'task-1',
        type: 'taskNode',
        position: { x: 100, y: 0 },
        data: {
          description: 'Research {subject}',
          expected_output: 'Report on {topic}',
        },
      },
    ] as Node[],
    edges: [] as Edge[],
    onExecuteCrew: vi.fn(),
    onToggleCollapse: vi.fn(),
    chatSessionId: 'test-session-123',
    onOpenLogs: vi.fn(),
  };

  it('renders component with variable-containing nodes', () => {
    render(<WorkflowChat {...propsWithVariableNodes} />);

    expect(screen.getByText('Kasal')).toBeInTheDocument();
  });
});

describe('Slash Command Autocomplete Menu', () => {
  const slashProps = createChatProps({ chatSessionId: 'test-session-slash' });
  seedSlashSession();

  it('does not show slash menu initially', () => {
    render(<WorkflowChat {...slashProps} />);
    // The slash menu renders command text like "List all saved crews" as secondary text.
    // When the menu is hidden, these descriptions should not be in the document.
    expect(screen.queryByText('List all saved crews')).not.toBeInTheDocument();
  });

  it('shows slash menu when typing "/"', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/');

    expect(screen.getByText('List all saved crews')).toBeInTheDocument();
    expect(screen.getByText('Show all available commands')).toBeInTheDocument();
  });

  it('filters commands when typing "/list"', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/list');

    expect(screen.getByText('List all saved crews')).toBeInTheDocument();
    expect(screen.getByText('List all saved flows')).toBeInTheDocument();
    // /help and /run should not be visible
    expect(screen.queryByText('Show all available commands')).not.toBeInTheDocument();
    expect(screen.queryByText('Execute the current crew')).not.toBeInTheDocument();
  });

  it('hides slash menu when input does not start with "/"', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/');
    expect(screen.getByText('Show all available commands')).toBeInTheDocument();

    await userEvent.clear(input);
    await userEvent.type(input, 'hello');
    expect(screen.queryByText('Show all available commands')).not.toBeInTheDocument();
  });

  it('hides slash menu when no commands match', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/zzz');
    expect(screen.queryByText('Show all available commands')).not.toBeInTheDocument();
  });
});

describe('Slash Command Autocomplete Menu selection', () => {
  const slashProps = createChatProps({ chatSessionId: 'test-session-slash' });
  seedSlashSession();

  it('selects command on Enter and fills input', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/help');

    // Press Enter to select the first (only) match
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });

    // Input should be filled with the command + trailing space
    expect(input).toHaveValue('/help ');
    // Menu should be closed
    expect(screen.queryByText('Show all available commands')).not.toBeInTheDocument();
  });

  it('closes slash menu on Escape', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/');
    expect(screen.getByText('Show all available commands')).toBeInTheDocument();

    fireEvent.keyDown(input, { key: 'Escape', code: 'Escape' });
    expect(screen.queryByText('Show all available commands')).not.toBeInTheDocument();
  });
});

describe('Slash Command Autocomplete Menu navigation', () => {
  const slashProps = createChatProps({ chatSessionId: 'test-session-slash' });
  seedSlashSession();

  it('navigates with ArrowDown and ArrowUp', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/list');

    // Two items: /list crews (index 0, selected by default), /list flows (index 1)
    const items = screen.getAllByRole('button').filter(btn =>
      btn.textContent?.includes('/list')
    );

    expect(items[0]).toHaveClass('Mui-selected');

    // ArrowDown to select second item
    fireEvent.keyDown(input, { key: 'ArrowDown', code: 'ArrowDown' });

    const updatedItems = screen.getAllByRole('button').filter(btn =>
      btn.textContent?.includes('/list')
    );
    expect(updatedItems[1]).toHaveClass('Mui-selected');

    // ArrowUp to go back to first item
    fireEvent.keyDown(input, { key: 'ArrowUp', code: 'ArrowUp' });

    const finalItems = screen.getAllByRole('button').filter(btn =>
      btn.textContent?.includes('/list')
    );
    expect(finalItems[0]).toHaveClass('Mui-selected');
  });

  it('fills input when clicking a command in the menu', async () => {
    render(<WorkflowChat {...slashProps} />);

    const input = screen.getByPlaceholderText('Describe what you want to create...');
    await userEvent.type(input, '/help');

    // Use description text to find the menu item precisely
    const helpItem = screen.getByText('Show all available commands').closest('[role="button"]')!;
    fireEvent.mouseDown(helpItem);

    expect(input).toHaveValue('/help ');
  });
});

describe('Flow Builder conversation', () => {
  it('uses saved-crew flow generation and applies its draft instead of crew generation', async () => {
    const { FlowService } = await import('../../../api/workflow/FlowService');
    const draft = { name: 'Draft', message: 'Research then write', nodes: [{ id: 'flow-a', type: 'crewNode', position: { x: 0, y: 0 }, data: { crewId: 'saved-a' } }], edges: [], missing_capabilities: [] };
    vi.mocked(FlowService.generateFlow).mockResolvedValue(draft);
    const generated = vi.fn();
    render(<WorkflowChat builderMode="flow" nodes={draft.nodes} onFlowGenerated={generated} selectedModel="test-model" />);
    fireEvent.change(screen.getByRole('textbox', { name: 'Message Kasal' }), { target: { value: 'Research and write' } });
    fireEvent.click(screen.getByRole('button', { name: 'Send message' }));
    await waitFor(() => expect(generated).toHaveBeenCalledWith(draft));
    expect(FlowService.generateFlow).toHaveBeenCalledWith({ prompt: 'Research and write', model: 'test-model', currentCrewIds: ['saved-a'], signal: expect.any(AbortSignal), onStarted: expect.any(Function), sessionId: expect.any(String), mcpServers: [], tools: [] });
  });

  it('cancels generation when switching canvases and never applies the late result', async () => {
    const { FlowService } = await import('../../../api/workflow/FlowService');
    let finish!: (value: never) => void;
    vi.mocked(FlowService.generateFlow).mockImplementation(() => new Promise(resolve => { finish = resolve; }));
    const generated = vi.fn();
    const { rerender } = render(<WorkflowChat builderMode="flow" chatSessionId="first" onFlowGenerated={generated} />);
    fireEvent.change(screen.getByRole('textbox', { name: 'Message Kasal' }), { target: { value: 'Build a flow' } });
    fireEvent.click(screen.getByRole('button', { name: 'Send message' }));
    await waitFor(() => expect(finish).toBeDefined());
    const signal = vi.mocked(FlowService.generateFlow).mock.lastCall?.[0].signal;
    rerender(<WorkflowChat builderMode="flow" chatSessionId="second" onFlowGenerated={generated} />);
    expect(signal?.aborted).toBe(true);
    finish({ name: 'Late', nodes: [{ id: 'late' }], edges: [], message: 'Late', missing_capabilities: [] } as never);
    await waitFor(() => expect(generated).not.toHaveBeenCalled());
  });
});

describe('Stop execution through the canvas control', () => {
  beforeEach(() => { vi.clearAllMocks(); vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} }); });
  const props = { onNodesGenerated: vi.fn(), onLoadingStateChange: vi.fn(), layout: 'canvas' as const };
  const execState = async () => ((await import('./hooks/useExecutionMonitoring')) as unknown as {
    __execState: { executingJobId: string | null };
  }).__execState;

  afterEach(async () => {
    (await execState()).executingJobId = null;
    vi.restoreAllMocks(); vi.unstubAllGlobals();
  });

  it.each(['crew', 'flow'] as const)('stops the active %s run, preventing duplicate requests', async builderMode => {
    const { apiClient } = await import('../../../shared/api/client');
    let finish!: (value: unknown) => void;
    const post = vi.spyOn(apiClient, 'post').mockImplementation(() => new Promise(resolve => { finish = resolve; }));
    const stopped = vi.fn();
    window.addEventListener('jobStopped', stopped);
    (await execState()).executingJobId = 'job-stop';
    render(<><div id="builder-assistant-composer-host" /><WorkflowChat {...props} builderMode={builderMode} /></>);
    const { useBuilderExecutionControls } = await import('../../../store/builderExecutionControls');
    const stop = useBuilderExecutionControls.getState()[builderMode]!.stop;
    expect(screen.getByRole('button', { name: 'Send message' })).toBeDisabled();
    expect(screen.queryByRole('button', { name: 'Stop execution' })).not.toBeInTheDocument();
    act(() => { void stop(); void stop(); });
    expect(useBuilderExecutionControls.getState()[builderMode]?.stopping).toBe(true);
    expect(post).toHaveBeenCalledTimes(1);
    expect(post).toHaveBeenCalledWith('/executions/job-stop/stop', {
      stop_type: 'graceful', reason: 'Stopped by user', preserve_partial_results: true,
    });
    finish({ data: { status: 'STOPPED', partial_results: 'partial report' } });
    await waitFor(() => expect(stopped).toHaveBeenCalledOnce());
    expect(stopped.mock.calls[0][0].detail).toMatchObject({ jobId: 'job-stop', partialResults: 'partial report' });
    window.removeEventListener('jobStopped', stopped);
  });

  it('keeps the execution active and allows retry if stopping fails', async () => {
    const { apiClient } = await import('../../../shared/api/client');
    const { toast } = await import('react-hot-toast');
    vi.spyOn(apiClient, 'post').mockRejectedValue(new Error('Network unavailable'));
    const error = vi.spyOn(toast, 'error');
    (await execState()).executingJobId = 'job-retry';
    render(<WorkflowChat {...props} />);
    const { useBuilderExecutionControls } = await import('../../../store/builderExecutionControls');
    await act(() => useBuilderExecutionControls.getState().crew!.stop());
    await waitFor(() => expect(error).toHaveBeenCalledWith('Could not stop execution. Please try again.'));
    expect(useBuilderExecutionControls.getState().crew?.stopping).toBe(false);
    expect((await execState()).executingJobId).toBe('job-retry');
  });
});
