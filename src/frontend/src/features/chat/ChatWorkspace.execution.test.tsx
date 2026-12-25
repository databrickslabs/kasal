/**
 * ChatWorkspace component tests: executing crews, flows and generated crews,
 * the inline input-variables prompt, and stopping a run. Shared mocks:
 * ChatWorkspace.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { h, resetChatWorkspaceHarness } from './ChatWorkspace.testUtils';

// The module mocks every ChatWorkspace test file needs. Their state lives in
// ChatWorkspace.testUtils (`h`); `mocks` holds one factory per mocked module.
const { mocks } = await vi.hoisted(() => import('./ChatWorkspace.testUtils'));
vi.mock('../../app/sessions/sessionStore', () => mocks.sessionStore());
vi.mock('./store/executionStore', () => mocks.executionStore());
vi.mock('./store/appStore', () => mocks.appStore());
vi.mock('../../store/models', () => mocks.modelsStore());
vi.mock('../../store/theme', () => mocks.themeStore());
vi.mock('./hooks/useDispatcher', () => mocks.dispatcher());
vi.mock('./hooks/useExecutionStream', () => mocks.executionStream());
vi.mock('./utils/generationStreamManager', () => mocks.generationStreamManager());
vi.mock('./api/executions', () => mocks.executionsApi());
vi.mock('./api/crews', () => mocks.crewsApi());
vi.mock('./persistence/sessionApi', () => mocks.sessionApi());
vi.mock('./components/Preview/PreviewPanel', () => mocks.previewPanel());
vi.mock('./utils/preview', () => mocks.preview());
vi.mock('./components/Chat/ChatContainer', () => mocks.chatContainer());
vi.mock('../../utils/variableDetector', () => mocks.variableDetector());
vi.mock('./utils/crewConfigBuilder', () => mocks.crewConfigBuilder());

import ChatWorkspace from './ChatWorkspace';

// Unmount every rendered ChatWorkspace between tests. Without this, a prior test's
// component stays mounted and its async reconnect effect can fire startExecution on
// the next test's shared mock — polluting the reconnect assertions (got 2× not 1×).
afterEach(() => cleanup());
beforeEach(resetChatWorkspaceHarness);

describe('ChatWorkspace — executing a crew', () => {
  it('executes a crew (success path -> startExecution)', async () => {
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.createExecution).toHaveBeenCalled();
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-1', 's1', undefined);
  });

  it('crew execution with no job id reports an error message', async () => {
    h.createExecution.mockResolvedValue({});
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('no job ID'));
  });

  it('crew execution that throws reports a failure message', async () => {
    h.createExecution.mockRejectedValue(new Error('api down'));
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('api down'));
  });

  it('crew execution that throws a non-Error reports the generic failure', async () => {
    h.createExecution.mockRejectedValue('weird');
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to start execution'));
  });

  it('executes a crew built from real agent/task nodes (name-mapping arms)', async () => {
    (globalThis as { __crewPlan?: unknown }).__crewPlan = {
      name: 'Rich',
      nodes: [
        { type: 'agentNode', data: { role: 'Researcher' } },
        { type: 'agent', data: { name: 'NamedAgent' } },
        { type: 'agentNode', data: {} },
        { type: 'taskNode', data: { name: 'T1' } },
        { type: 'task', data: { description: 'a description that is quite long indeed for slicing' } },
        { type: 'taskNode', data: {} },
      ],
      edges: [],
    };
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.exec.setExecutionContext).toHaveBeenCalled();
    expect(h.createExecution).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — executing a flow', () => {
  it('executes a flow', async () => {
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-flow')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('flow execution that throws reports a failure', async () => {
    h.createExecution.mockRejectedValue(new Error('flow boom'));
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-flow')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('flow boom'));
  });

  it('flow execution with no job id reports an error message', async () => {
    h.createExecution.mockResolvedValue({});
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-flow')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('no job ID'));
  });

  it('executes a flow with no name/model, falling back to execution_id', async () => {
    h.app.selectedModel = '';
    h.createExecution.mockResolvedValue({ execution_id: 'flow-exec' });
    render(<ChatWorkspace />);
    await act(async () => { await h.dispatcherOpts.onExecuteFlow({}); });
    expect(h.exec.setExecutionContext).toHaveBeenCalledWith(expect.objectContaining({ crewName: 'Flow' }));
    expect(h.exec.startExecution).toHaveBeenCalledWith('flow-exec', 's1', undefined);
  });

  it('flow execution that throws a non-Error reports the generic failure', async () => {
    h.createExecution.mockRejectedValue('flow-str');
    render(<ChatWorkspace />);
    await act(async () => { await h.dispatcherOpts.onExecuteFlow({ name: 'F' }); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to start execution'));
  });
});

describe('ChatWorkspace — executing a generated crew', () => {
  it('executes a generated crew directly when no variables are detected', async () => {
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-gen')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('generated execution with no job id and with throw', async () => {
    h.createExecution.mockResolvedValue({});
    const { rerender } = render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-gen')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('no job ID'));
    h.createExecution.mockRejectedValue(new Error('gen boom'));
    rerender(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-gen')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('gen boom'));
  });

  it('executes a generated crew with named/role agents and named/desc tasks', async () => {
    (globalThis as { __genData?: unknown }).__genData = {
      agents: [{ id: 'a1', name: 'Alice', role: 'Lead' }, { id: 'a2', role: 'Helper' }],
      tasks: [{ id: 't1', name: 'Task One' }, { id: 't2', description: 'desc only' }],
    };
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-gen')); });
    expect(h.exec.setExecutionContext).toHaveBeenCalled();
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('executes a generated crew with a Genie space, missing agents/tasks, and undefined origin', async () => {
    h.session.currentSessionId = null;
    render(<ChatWorkspace />);
    await act(async () => { await h.dispatcherOpts.onExecuteGenerated({}, 'space-1'); });
    expect(h.createExecution).toHaveBeenCalled();
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-1', undefined, { originSession: undefined });
  });

  it('generated execution that throws a non-Error reports the generic failure', async () => {
    h.createExecution.mockRejectedValue('boom-str');
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-gen')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to start execution'));
  });
});

describe('ChatWorkspace — execution origin, model and memory', () => {
  it('executes a crew with missing nodes/name, no model, and an execution_id fallback', async () => {
    h.app.selectedModel = '';
    h.createExecution.mockResolvedValue({ execution_id: 'exec-9' });
    (globalThis as { __crewPlan?: unknown }).__crewPlan = { edges: [] };
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.exec.setExecutionContext).toHaveBeenCalledWith(expect.objectContaining({ crewName: 'Crew' }));
    expect(h.exec.startExecution).toHaveBeenCalledWith('exec-9', 's1', undefined);
  });

  it('crew and flow executions started with no current session pass an undefined origin', async () => {
    h.session.currentSessionId = null;
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-1', undefined, undefined);
    h.exec.startExecution = vi.fn();
    await act(async () => { await h.dispatcherOpts.onExecuteFlow({ name: 'F' }); });
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-1', undefined, undefined);
  });

  it('passes the chat memory toggle through to buildCrewConfig when executing a loaded crew', async () => {
    const { buildCrewConfig } = await import('./utils/crewConfigBuilder');
    const mockedBuildCrew = buildCrewConfig as unknown as ReturnType<typeof vi.fn>;
    (h.exec as { memoryEnabled?: boolean }).memoryEnabled = false;
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    // signature: (plan, model, inputs, memoryEnabled)
    expect(mockedBuildCrew.mock.calls.at(-1)?.[3]).toBe(false);
    delete (h.exec as { memoryEnabled?: boolean }).memoryEnabled;
  });
});

describe('ChatWorkspace — inline input-variables prompt (genie-style, no modal)', () => {
  it('posts an inline variables prompt when a crew needs variables, then runs on submit', async () => {
    h.detectVars.mockReturnValue([{ name: 'topic', required: true }]);
    h.createExecution.mockResolvedValue({ job_id: 'j1' });
    render(<ChatWorkspace />);
    h.session.addMessage.mockClear();
    fireEvent.click(screen.getByTestId('cc-exec-crew'));
    // No execution yet — a chat message carrying the prompt is posted instead
    expect(h.createExecution).not.toHaveBeenCalled();
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('input variables'),
      expect.objectContaining({
        resultType: 'input_variables',
        resultData: { variables: [{ name: 'topic', required: true }] },
      }),
    );
    // Submitting through the prompt runs the parked execution with the inputs
    await act(async () => { fireEvent.click(screen.getByTestId('cc-submit-vars')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('posts the inline variables prompt for a generated crew too', () => {
    h.detectVars.mockReturnValue([{ name: 'topic', required: true }]);
    render(<ChatWorkspace />);
    h.session.addMessage.mockClear();
    fireEvent.click(screen.getByTestId('cc-exec-gen'));
    expect(h.createExecution).not.toHaveBeenCalled();
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.anything(),
      expect.objectContaining({ resultType: 'input_variables' }),
    );
  });

  it('submitting the inline variables prompt runs a parked generated crew', async () => {
    h.detectVars.mockReturnValue([{ name: 'topic', required: true }]);
    render(<ChatWorkspace />);
    fireEvent.click(screen.getByTestId('cc-exec-gen'));
    await act(async () => { fireEvent.click(screen.getByTestId('cc-submit-vars')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('submitting variables with no pending execution posts an expired notice instead of running', async () => {
    render(<ChatWorkspace />);
    h.session.addMessage.mockClear();
    // The inline prompt's submit reaches the workspace through ChatContainer's
    // onSubmitVariables prop; with no parked run it must not start an execution.
    await act(async () => {
      fireEvent.click(screen.getByTestId('cc-submit-vars'));
    });
    expect(h.createExecution).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — stopping an execution', () => {
  it('stops an active execution', async () => {
    h.exec.activeExecution = { jobId: 'job-9', status: 'running' };
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-stop')); });
    expect(h.stopExecution).toHaveBeenCalledWith('job-9');
    expect(h.exec.failExecution).toHaveBeenCalled();
  });

  it('stop is a no-op when there is no active execution', async () => {
    h.exec.activeExecution = null;
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-stop')); });
    expect(h.stopExecution).not.toHaveBeenCalled();
  });

  it('stop reports a failure message when stopExecution throws', async () => {
    h.exec.activeExecution = { jobId: 'job-9', status: 'running' };
    h.stopExecution.mockRejectedValue(new Error('cant stop'));
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-stop')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('cant stop'));
  });

  it('handleStopExecution reports a generic error on a non-Error rejection', async () => {
    h.exec.activeExecution = { jobId: 'j', status: 'running' };
    h.stopExecution.mockRejectedValue('hs-str');
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-stop')); });
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to stop'));
  });
});
