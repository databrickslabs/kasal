/**
 * ChatWorkspace component tests: the crew-generation stream (plan, progress
 * traces, completion/failure), the crew actions row, and the dispatcher's
 * stream-start callbacks. Shared mocks: ChatWorkspace.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, render } from '@testing-library/react';
import { h, resetChatWorkspaceHarness, startGen } from './ChatWorkspace.testUtils';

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

describe('ChatWorkspace — generation lifecycle', () => {
  it('generation onComplete finalizes the plan; the backend runs it and execution_started observes the run', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => {
      h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1', role: 'r' }], tasks: [{ id: 't1' }] });
    });
    expect(h.exec.completeGeneration).toHaveBeenCalled();
    // The crew is generated AND run on the backend now — the frontend no longer
    // builds a config or calls createExecution on generation_complete.
    expect(h.createExecution).not.toHaveBeenCalled();
    expect(h.exec.startExecution).not.toHaveBeenCalled();

    // The backend folds the execution id into generation_complete; the frontend
    // just observes that run (sets context + attaches the execution stream).
    await act(async () => {
      h.genOpts.onExecutionStarted('gen-1', 'job-99');
    });
    expect(h.exec.setExecutionContext).toHaveBeenCalled();
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-99', 's1', undefined);
    expect(h.createExecution).not.toHaveBeenCalled();
  });

  it('generation onFailed marks the generation failed', () => {
    render(<ChatWorkspace />);
    startGen();
    act(() => h.genOpts.onFailed('gen-1', 'gen error'));
    // Routed to the generation's origin session (falls back to the live owner).
    expect(h.exec.failGeneration).toHaveBeenCalledWith('gen error', 's1');
  });

  it('generation onFailed routes to the generation origin captured at stream start', () => {
    render(<ChatWorkspace />);
    // Starting the generation stream records its origin session per generationId.
    act(() => { h.dispatcherOpts.onStartGenerationStream('gen-x', 's5'); });
    act(() => h.genOpts.onFailed('gen-x', 'boom'));
    expect(h.exec.failGeneration).toHaveBeenCalledWith('boom', 's5');
  });

  it('generation onFailed passes undefined when there is no owner at all', () => {
    h.exec.executionOwnerSessionId = null;
    render(<ChatWorkspace />);
    act(() => h.genOpts.onFailed('gen-1', 'boom'));
    expect(h.exec.failGeneration).toHaveBeenCalledWith('boom', undefined);
  });

  it('wires the generation no-op callbacks (onPlanReady/onAgentDetail/onTaskDetail)', () => {
    render(<ChatWorkspace />);
    act(() => {
      h.genOpts.onPlanReady();
      h.genOpts.onAgentDetail();
      h.genOpts.onTaskDetail();
    });
    expect(h.genOpts.onPlanReady).toBeTypeOf('function');
  });
});

// NOTE: the chat prompt is now grounded into task descriptions on the BACKEND
// (build_crew_config_from_generated, exercised in the backend suite) instead of
// by the frontend config builder, so there is no frontend grounding test here.
describe('ChatWorkspace — generation progress traces', () => {
  // Genie crews: the gate is gone (backend runs them; attach Genie via "+").
  it('does NOT post a Genie-space prompt or run a Genie crew on the frontend', async () => {
    render(<ChatWorkspace />);
    await act(async () => {
      h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1', tools: ['GenieTool'] }], tasks: [] });
    });
    // Generation finalizes; the backend owns tool wiring + execution now, so the
    // frontend neither posts the legacy Genie-space prompt nor runs the crew.
    expect(h.exec.completeGeneration).toHaveBeenCalled();
    expect(h.createExecution).not.toHaveBeenCalled();
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalledWith(
      's1',
      'assistant',
      '',
      expect.objectContaining({ resultType: 'genie_space_prompt' }),
    );
  });

  it('generation progress traces carry agent/task counts and route to the owner session', async () => {
    render(<ChatWorkspace />);
    await act(async () => { h.genOpts.onPlanReady('gen-1', { agents: [{}], tasks: [{}] }); });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalledWith(
      's1',
      'assistant',
      '',
      expect.objectContaining({
        resultType: 'trace',
        resultData: expect.objectContaining({ label: 'Crew planned', sublabel: '1 agent · 1 task' }),
      }),
    );
  });

  it('generation traces fall back to the current session when there is no owner', async () => {
    h.exec.executionOwnerSessionId = null;
    render(<ChatWorkspace />);
    // Capture the callbacks via a DIFFERENT generation so 'gen-1' stays
    // unregistered — with no owner, its traces fall back to addMessage.
    startGen('warmup');
    await act(async () => {
      h.genOpts.onPlanReady('gen-1', { agents: [{}, {}], tasks: [] });
      h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1', tools: ['GenieTool'] }], tasks: [] });
    });
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({
        resultType: 'trace',
        resultData: expect.objectContaining({ label: 'Crew planned', sublabel: '2 agents · 0 tasks' }),
      }),
    );
    // The legacy Genie-space prompt is gone — onComplete posts no such message.
    expect(h.session.addMessage).not.toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({ resultType: 'genie_space_prompt' }),
    );
  });
});

describe('ChatWorkspace — crew actions row', () => {
  it('the actions row posts to the owner session when one exists', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [], tasks: [] }); });
    h.exec.activeExecution = { jobId: 'job-act-1', status: 'running' };
    await act(async () => { h.streamOpts.onComplete({ result: 'final output' }); });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalledWith(
      's1',
      'assistant',
      '',
      expect.objectContaining({ resultType: 'crew_actions' }),
    );
  });

  it('the actions row appears only AFTER the result comes back, not at generation complete', async () => {
    h.exec.executionOwnerSessionId = null;
    render(<ChatWorkspace />);
    // Capture callbacks via a different generation so 'gen-1' stays unregistered
    // (no owner → the actions row posts via addMessage, not a target session).
    startGen('warmup');
    h.session.addMessage.mockClear();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [], tasks: [] }); });
    // Generation done, run still in flight → no actions row yet
    const typesAtGen = h.session.addMessage.mock.calls
      .map((c: unknown[]) => (c[2] as { resultType?: string } | undefined)?.resultType)
      .filter((t: string | undefined) => t !== 'trace');
    expect(typesAtGen).toEqual([]);
    expect(h.exec.completeGeneration).toHaveBeenCalled();

    // The run's result arrives → bookmark/feedback row posts beneath it
    h.exec.activeExecution = { jobId: 'job-done-1', status: 'running' };
    await act(async () => { h.streamOpts.onComplete({ result: 'final output' }); });
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({ resultType: 'crew_actions' }),
    );
  });

  it('the actions row carries the run executionId (for the memory-graph link)', async () => {
    h.exec.executionOwnerSessionId = null;
    render(<ChatWorkspace />);
    startGen('warmup');
    h.session.addMessage.mockClear();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [], tasks: [] }); });
    // Stream starts with this run's job id → it must anchor the actions row.
    await act(async () => { h.genOpts.onExecutionStarted('gen-1', 'job-graph-1'); });
    await act(async () => { h.streamOpts.onComplete({ result: 'final output' }); });
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({ resultType: 'crew_actions', executionId: 'job-graph-1' }),
    );
  });
});

describe('ChatWorkspace — dispatcher stream starts', () => {
  it('dispatcher option callbacks start the generation/execution streams', () => {
    render(<ChatWorkspace />);
    // these options are wired into useDispatcher; invoke them directly
    act(() => { h.dispatcherOpts.onStartGenerationStream('gen-1', 's1'); });
    act(() => { h.dispatcherOpts.onStartExecutionStream('job-x', 's1'); });
    expect(h.exec.startGeneration).toHaveBeenCalled();
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-x', 's1', undefined);
    expect(h.dispatcherOpts.getCurrentSessionId()).toBe('s1');
  });

  it('dispatcher stream starts fall back to the current session when no id passed', () => {
    render(<ChatWorkspace />);
    act(() => { h.dispatcherOpts.onStartGenerationStream('gen-2', ''); });
    act(() => { h.dispatcherOpts.onStartExecutionStream('job-y'); });
    expect(h.startStream).toHaveBeenCalled();
  });

  it('starts generation/execution streams with an undefined origin when there is no session at all', () => {
    h.session.currentSessionId = null;
    render(<ChatWorkspace />);
    act(() => { h.dispatcherOpts.onStartGenerationStream('g', ''); });
    act(() => { h.dispatcherOpts.onStartExecutionStream('j', ''); });
    expect(h.exec.startGeneration).toHaveBeenCalledWith(undefined);
    expect(h.exec.startExecution).toHaveBeenCalledWith('j', undefined, undefined);
  });

  it('posts agent/task detail cards (full descriptions) into the chat as a crew generates', () => {
    render(<ChatWorkspace />);
    act(() => { h.dispatcherOpts.onStartGenerationStream('gen-c', 's1'); });
    h.session.addMessageToTargetSession.mockClear();
    act(() => {
      h.genOpts.onAgentDetail('gen-c', { name: 'Researcher', role: 'Analyst', goal: 'Find news', backstory: 'Seasoned' });
      h.genOpts.onTaskDetail('gen-c', { name: 'Collect', description: 'Gather news', expected_output: 'A brief' });
    });
    const extras = h.session.addMessageToTargetSession.mock.calls.map((c) => c[3] as { resultType?: string });
    expect(extras.some((e) => e?.resultType === 'agent')).toBe(true);
    expect(extras.some((e) => e?.resultType === 'task')).toBe(true);
  });
});
