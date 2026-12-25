/**
 * A run that fails to start says so in the session that started it.
 *
 * The session is captured before `createExecution` is awaited, so a run whose
 * user switched sessions mid-request still streams into its own session. The
 * failure message did not: it went through `addMessage`, which writes to the
 * session on SCREEN, so "Execution failed: …" landed in whatever chat the user
 * had moved to.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';

const h = vi.hoisted(() => {
  const session = {
    currentSessionId: 'A' as string | null,
    messages: [] as unknown[],
    addMessage: vi.fn((..._a: unknown[]) => 'mid'),
    addMessageToTargetSession: vi.fn((..._a: unknown[]) => 'mid'),
  };
  const useSessionStore = Object.assign(
    (sel: (s: typeof session) => unknown) => sel(session),
    { getState: () => session },
  );
  return { session, useSessionStore, createExecution: vi.fn() };
});

vi.mock('../../../../app/sessions/sessionStore', () => ({ useSessionStore: h.useSessionStore }));
vi.mock('../../api/executions', () => ({ createExecution: h.createExecution }));

import { useChatExecutionActions } from '../useChatExecutionActions';
import { useExecutionStore } from '../../store/executionStore';
import type { PlanData } from '../useDispatcher';

const plan: PlanData = {
  name: 'Digest',
  nodes: [
    { id: 'agent-1', type: 'agentNode', data: { role: 'Writer', goal: 'Write', backstory: 'Writes' } },
    { id: 'task-1', type: 'taskNode', data: { description: 'Write the digest', expected_output: 'A digest' } },
  ],
  edges: [{ id: 'e1', source: 'agent-1', target: 'task-1' }],
};

/** createExecution that only settles when the test says so. */
function deferredExecution() {
  let reject: (e: unknown) => void = () => undefined;
  let resolve: (v: unknown) => void = () => undefined;
  h.createExecution.mockImplementation(() => new Promise((res, rej) => { resolve = res; reject = rej; }));
  return { reject: (e: unknown) => reject(e), resolve: (v: unknown) => resolve(v) };
}

beforeEach(() => {
  vi.clearAllMocks();
  h.session.currentSessionId = 'A';
});

describe('a run that fails to start', () => {
  it('reports the failure in the session that started it after a session switch', async () => {
    const pending = deferredExecution();
    const { result } = renderHook(() => useChatExecutionActions({ handleStartExecutionStream: vi.fn() }));

    let run: Promise<void> = Promise.resolve();
    act(() => { run = result.current.handleExecuteCrew(plan); });
    h.session.currentSessionId = 'B';
    await act(async () => { pending.reject(new Error('api down')); await run; });

    expect(h.session.addMessageToTargetSession).toHaveBeenCalledWith('A', 'assistant', 'Execution failed: api down');
    expect(h.session.addMessage).not.toHaveBeenCalled();
    expect(useExecutionStore.getState().isLoading).toBe(false);
    expect(useExecutionStore.getState().executionContext).toBeNull();
  });

  it('reports a missing job id in the session that started it after a session switch', async () => {
    const pending = deferredExecution();
    const { result } = renderHook(() => useChatExecutionActions({ handleStartExecutionStream: vi.fn() }));

    let run: Promise<void> = Promise.resolve();
    act(() => { run = result.current.handleExecuteCrew(plan); });
    h.session.currentSessionId = 'B';
    await act(async () => { pending.resolve({}); await run; });

    expect(h.session.addMessageToTargetSession).toHaveBeenCalledWith(
      'A', 'assistant', 'Execution started but no job ID was returned.');
    expect(h.session.addMessage).not.toHaveBeenCalled();
  });

  it('still posts to the open session when the user stayed on it', async () => {
    h.createExecution.mockRejectedValue('not an error');
    const { result } = renderHook(() => useChatExecutionActions({ handleStartExecutionStream: vi.fn() }));

    await act(async () => { await result.current.handleExecuteCrew(plan); });

    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', 'Execution failed: Failed to start execution');
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('hands a started job to the run stream with the session that started it', async () => {
    const pending = deferredExecution();
    const handleStartExecutionStream = vi.fn();
    const { result } = renderHook(() => useChatExecutionActions({ handleStartExecutionStream }));

    let run: Promise<void> = Promise.resolve();
    act(() => { run = result.current.handleExecuteCrew(plan); });
    h.session.currentSessionId = 'B';
    await act(async () => { pending.resolve({ job_id: 'job-9' }); await run; });

    expect(handleStartExecutionStream).toHaveBeenCalledWith('job-9', 'A');
    expect(useExecutionStore.getState().executionContext).toEqual({
      crewName: 'Digest',
      agents: [{ name: 'Writer' }],
      tasks: [{ name: 'Write the digest' }],
    });
  });
});
