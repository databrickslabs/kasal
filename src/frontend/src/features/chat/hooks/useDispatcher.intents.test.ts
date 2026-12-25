/**
 * useDispatcher tests: how each dispatcher intent becomes the assistant reply
 * (getAssistantResponse), generated-crew shapes (crewToGenerationData), and the
 * follow-ups an intent triggers — generation streams, execute_crew /
 * execute_flow timers and loaded crews/flows. Shared helpers:
 * useDispatcher.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useDispatcher } from './useDispatcher';
import type { DispatchResult } from '../types/dispatcher';
import {
  makeOptions,
  mockedDispatch,
  resetDispatcherTestState,
  result,
  runGen,
  runIntent,
} from './useDispatcher.testUtils';

vi.mock('../api/dispatcher', () => ({
  dispatch: vi.fn(),
}));

vi.mock('../utils/markdown', () => ({
  generateId: vi.fn(),
}));

beforeEach(resetDispatcherTestState);

afterEach(() => {
  vi.restoreAllMocks();
});

describe('useDispatcher — conversation and unknown intents', () => {
  it('unknown intent with message in generation_result returns the message', async () => {
    const opts = await runIntent('unknown', { message: 'custom msg' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('custom msg');
    expect(update.resultType).toBeUndefined();
  });

  it('conversation intent with message returns it', async () => {
    const opts = await runIntent('conversation', { message: 'hello back' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('hello back');
  });

  it('conversation intent without message returns the help fallback', async () => {
    const opts = await runIntent('conversation', null);
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toContain("I'm not sure what you want to do");
  });

  it('unknown intent with non-object generation_result returns fallback', async () => {
    const opts = await runIntent('unknown', 'just a string');
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toContain("I'm not sure what you want to do");
  });

  it('non-conversation intent with null generation_result returns generic could-not-generate', async () => {
    const opts = await runIntent('generate_crew', null);
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toContain('could not generate a result');
  });
});

describe('useDispatcher — generate_* intents', () => {
  it('generate_* streaming result returns progressive message', async () => {
    const opts = await runIntent('generate_crew', { type: 'streaming', generation_id: 'g1' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe(''); // status text removed — shown by the run-activity container
    expect(update.resultType).toBe('streaming');
  });

  it('generate_* non-streaming with agents and tasks builds full response', async () => {
    const genResult = {
      agents: [
        { name: 'Alice', role: 'Researcher' },
        { role: 'Writer' }, // no name -> uses role
        {}, // no name/role -> Agent N
      ],
      tasks: [
        { name: 'T1', description: 'a'.repeat(120) },
        {}, // Task N, no description
      ],
    };
    const opts = await runIntent('generate_agent', genResult);
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toContain('Crew generation complete!');
    expect(update.content).toContain('**Alice** (Researcher)');
    expect(update.content).toContain('**Writer**');
    expect(update.content).toContain('Agent 3');
    expect(update.content).toContain('Task: **T1**');
    expect(update.content).toContain('5. Task: **Task 2**');
    expect(update.resultType).toBe('generation_complete');
  });

  it('generate_* non-streaming with empty crew returns short complete message', async () => {
    const opts = await runIntent('generate_task', { agents: [], tasks: [] });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Crew generation complete!');
  });

  it('generate_plan non-streaming with non-object generation_result returns short complete', async () => {
    // generation_result is truthy but not object: crewToGenerationData returns empty.
    const opts = await runIntent('generate_plan', 42);
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Crew generation complete!');
  });
});

describe('useDispatcher — catalog_list / catalog_load intents', () => {
  it('catalog_list returns the list message', async () => {
    const opts = await runIntent('catalog_list', { type: 'catalog_list', plans: [], message: 'Found plans' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Found plans');
    expect(update.resultType).toBe('catalog_list');
  });

  it('catalog_load with catalog_list type + plans array returns message', async () => {
    const opts = await runIntent('catalog_load', { type: 'catalog_list', plans: [{ id: '1' }], message: 'Multiple' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Multiple');
    expect(update.resultType).toBe('catalog_list');
  });

  it('catalog_load with catalog_list type + plans array but no message uses default', async () => {
    const opts = await runIntent('catalog_load', { type: 'catalog_list', plans: [{ id: '1' }] });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Multiple matches found.');
  });

  it('catalog_load single load with message returns message', async () => {
    const opts = await runIntent('catalog_load', { type: 'catalog_load', message: 'Loaded it', plan: null });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Loaded it');
    expect(update.resultType).toBe('catalog_load');
  });

  it('catalog_load single load without message uses default', async () => {
    const opts = await runIntent('catalog_load', { type: 'catalog_load', plan: null });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Plan loaded.');
  });
});

describe('useDispatcher — flow_list / flow_load intents', () => {
  it('flow_list returns the flow list message', async () => {
    const opts = await runIntent('flow_list', { type: 'flow_list', flows: [], message: 'Flows here' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Flows here');
    expect(update.resultType).toBe('flow_list');
  });

  it('flow_load with flow_list type + flows array returns message', async () => {
    const opts = await runIntent('flow_load', { type: 'flow_list', flows: [{ id: '1' }], message: 'Many flows' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Many flows');
    expect(update.resultType).toBe('flow_list');
  });

  it('flow_load with flow_list type + flows array but no message uses default', async () => {
    const opts = await runIntent('flow_load', { type: 'flow_list', flows: [{ id: '1' }] });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Multiple flows found.');
  });

  it('flow_load single load with message returns message', async () => {
    const opts = await runIntent('flow_load', { type: 'flow_load', message: 'Flow loaded ok', flow: null });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Flow loaded ok');
    expect(update.resultType).toBe('flow_load');
  });

  it('flow_load single load without message uses default', async () => {
    const opts = await runIntent('flow_load', { type: 'flow_load', flow: null });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Flow loaded.');
  });
});

describe('useDispatcher — message-only intents', () => {
  it('configure_crew with string message returns it', async () => {
    const opts = await runIntent('configure_crew', { message: 'configured' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('configured');
    expect(update.resultType).toBeUndefined();
  });

  it('catalog_save with object message returns JSON stringified', async () => {
    const opts = await runIntent('catalog_save', { message: { a: 1 } });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe(JSON.stringify({ a: 1 }));
  });

  it('flow_save with no message returns processed default', async () => {
    const opts = await runIntent('flow_save', { somethingElse: true });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Your request has been processed.');
  });

  it('catalog_help returns help resultType and message', async () => {
    const opts = await runIntent('catalog_help', { message: 'help text' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('help text');
    expect(update.resultType).toBe('help');
  });

  it('catalog_schedule, catalog_delete, flow_delete return their message strings', async () => {
    for (const intent of ['catalog_schedule', 'catalog_delete', 'flow_delete'] as const) {
      const opts = await runIntent(intent, { message: `msg-${intent}` });
      const update = opts.updateMessageInTargetSession.mock.calls[0][2];
      expect(update.content).toBe(`msg-${intent}`);
    }
  });

  it('catalog_save resultType falls back to undefined (default branch)', async () => {
    const opts = await runIntent('catalog_save', { message: 'saved' });
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.resultType).toBeUndefined();
  });

  it('unrecognised intent (default switch branch) returns the generic processed message', async () => {
    // Craft an intent outside the known union with a truthy generation_result to
    // reach the default branch in getAssistantResponse.
    const opts = await runIntent(
      'some_future_intent' as DispatchResult['dispatcher']['intent'],
      { foo: 'bar' },
    );
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.content).toBe('Your request has been processed.');
    expect(update.resultType).toBeUndefined();
  });
});

describe('useDispatcher — crewToGenerationData array shapes', () => {
  it('arrays shape', async () => {
    const data = await runGen({ agents: [{ role: 'a' }], tasks: [{ name: 't' }] });
    expect(data.agents).toHaveLength(1);
    expect(data.tasks).toHaveLength(1);
  });

  it('arrays shape where only agents is an array (tasks not array)', async () => {
    const data = await runGen({ agents: [{ role: 'a' }], tasks: 'nope' });
    expect(data.agents).toHaveLength(1);
    expect(data.tasks).toHaveLength(0);
  });

  it('arrays shape where only tasks is an array (agents not array)', async () => {
    const data = await runGen({ agents: undefined, tasks: [{ name: 't' }] });
    expect(data.agents).toHaveLength(0);
    expect(data.tasks).toHaveLength(1);
  });
});

describe('useDispatcher — crewToGenerationData wrapped shapes', () => {
  it('nested wrapper (result key)', async () => {
    const data = await runGen({ result: { agents: [{ role: 'a' }], tasks: [] } });
    expect(data.agents).toHaveLength(1);
  });

  it('nested wrapper data key with non-object skipped, falls through', async () => {
    // data is an array (skipped by !Array.isArray guard), no other shape matches => empty
    const data = await runGen({ data: [1, 2, 3] });
    expect(data.agents).toHaveLength(0);
    expect(data.tasks).toHaveLength(0);
  });

  it('nested wrapper crew key that yields empty does not short-circuit', async () => {
    // crew is an object but produces empty -> loop continues, ends with empty
    const data = await runGen({ crew: { foo: 'bar' } });
    expect(data.agents).toHaveLength(0);
    expect(data.tasks).toHaveLength(0);
  });

  it('wrapped agent under agent key', async () => {
    const data = await runGen({ agent: { role: 'r' } });
    expect(data.agents).toHaveLength(1);
  });

  it('wrapped task under task key', async () => {
    const data = await runGen({ task: { name: 't' } });
    expect(data.tasks).toHaveLength(1);
  });
});

describe('useDispatcher — crewToGenerationData single and empty shapes', () => {
  it('single agent shape (role + goal)', async () => {
    const data = await runGen({ role: 'Researcher', goal: 'find', backstory: 'b' });
    expect(data.agents).toHaveLength(1);
    expect(data.tasks).toHaveLength(0);
  });

  it('single task shape (description + expected_output)', async () => {
    const data = await runGen({ description: 'd', expected_output: 'e' });
    expect(data.tasks).toHaveLength(1);
    expect(data.agents).toHaveLength(0);
  });

  it('empty object yields empty data', async () => {
    const data = await runGen({ notRelevant: true });
    expect(data.agents).toHaveLength(0);
    expect(data.tasks).toHaveLength(0);
  });

  it('null result yields empty data', async () => {
    // generation_result null -> resultType not generation_complete, but exercise via getAssistantResponse
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', null));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    // No generation_result so resultData stays null.
    const update = opts.updateMessageInTargetSession.mock.calls[0][2];
    expect(update.resultData).toBeNull();
  });
});

describe('useDispatcher — lastGenerated from a generation', () => {
  it('stores lastGenerated when generation produces agents/tasks (enables ec command)', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { agents: [{ role: 'a' }], tasks: [] }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    // Now 'ec' should be intercepted with the stored data.
    await act(async () => {
      await hook.current.sendMessage('ec');
    });
    expect(opts.onExecuteGenerated).toHaveBeenCalledWith({ agents: [{ role: 'a' }], tasks: [] });
  });

  it('does NOT store lastGenerated when generation is empty', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { agents: [], tasks: [] }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    mockedDispatch.mockResolvedValue(result('conversation', null));
    await act(async () => {
      await hook.current.sendMessage('ec');
    });
    // Not intercepted -> falls through to dispatch.
    expect(opts.onExecuteGenerated).not.toHaveBeenCalled();
  });
});

describe('useDispatcher — streaming start', () => {
  it('starts generation stream for streaming generate_crew result', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { type: 'streaming', generation_id: 'gen-99' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    expect(opts.onStartGenerationStream).toHaveBeenCalledWith('gen-99', 'session-1');
  });

  it('does not start generation stream when generate result is non-streaming', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { agents: [{ role: 'a' }], tasks: [] }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    expect(opts.onStartGenerationStream).not.toHaveBeenCalled();
  });

  it('passes empty session id when ensureSession yields none for streaming (defensive)', async () => {
    const opts = makeOptions({ ensureSession: vi.fn(async () => '') });
    mockedDispatch.mockResolvedValue(result('generate_plan', { type: 'streaming', generation_id: 'gen-x' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => {
      await hook.current.sendMessage('hi crew');
    });
    expect(opts.onStartGenerationStream).toHaveBeenCalledWith('gen-x', '');
  });
});

/** execute_crew / execute_flow schedule their callback on a timer. */
function withFakeTimersPerTest() {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });
}

describe('useDispatcher — execute_crew setTimeout branches', () => {
  withFakeTimersPerTest();

  it('execute_crew with plan calls onExecuteCrew after timeout', async () => {
    const opts = makeOptions();
    const plan = { id: 'p1', name: 'Plan', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(result('execute_crew', { plan, message: 'running' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });

    // Second arg undefined: this is a /run-style execute, not a routed one,
    // so there is no extracted-input or schema information to carry.
    expect(opts.onExecuteCrew).toHaveBeenCalledWith(plan, undefined);
  });

  it('execute_crew with no plan does not schedule callback', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('execute_crew', { message: 'no plan' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });

    expect(opts.onExecuteCrew).not.toHaveBeenCalled();
  });

  it('execute_crew with plan but no onExecuteCrew callback does nothing', async () => {
    const opts = makeOptions({ onExecuteCrew: undefined });
    const plan = { id: 'p1', name: 'Plan', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(result('execute_crew', { plan, message: 'running' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });
    // No throw; nothing scheduled.
    expect(true).toBe(true);
  });
});

describe('useDispatcher — execute_flow setTimeout branches', () => {
  withFakeTimersPerTest();

  it('execute_flow with flow calls onExecuteFlow after timeout', async () => {
    const opts = makeOptions();
    const flow = { id: 'f1', name: 'Flow', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(result('execute_flow', { flow, message: 'running flow' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });

    // Second arg undefined: /run-style, not routed — no extracted inputs or
    // schema to carry. Mirrors the execute_crew case above.
    expect(opts.onExecuteFlow).toHaveBeenCalledWith(flow, undefined);
  });

  it('execute_flow with no flow does not schedule callback', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('execute_flow', { message: 'no flow' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });

    expect(opts.onExecuteFlow).not.toHaveBeenCalled();
  });

  it('execute_flow with flow but no onExecuteFlow callback does nothing', async () => {
    const opts = makeOptions({ onExecuteFlow: undefined });
    const flow = { id: 'f1', name: 'Flow', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(result('execute_flow', { flow, message: 'running flow' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      const p = hook.current.sendMessage('hi crew');
      await vi.runAllTimersAsync();
      await p;
    });
    expect(true).toBe(true);
  });
});

describe('useDispatcher — crew loaded (pending run) branches', () => {
  it('catalog_load with a plan invokes onCrewLoaded with the plan and origin session', async () => {
    const onCrewLoaded = vi.fn();
    const opts = makeOptions({ onCrewLoaded });
    const plan = { id: 'p1', name: 'Loaded plan', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(
      result('catalog_load', { type: 'catalog_load', message: 'Plan loaded.', plan }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open crew x');
    });

    expect(onCrewLoaded).toHaveBeenCalledWith(plan, 'session-1');
  });

  it('catalog_load without a plan does not invoke onCrewLoaded', async () => {
    const onCrewLoaded = vi.fn();
    const opts = makeOptions({ onCrewLoaded });
    mockedDispatch.mockResolvedValue(
      result('catalog_load', { type: 'catalog_load', message: 'Plan loaded.', plan: null }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open crew x');
    });

    expect(onCrewLoaded).not.toHaveBeenCalled();
  });

  it('catalog_load with a plan but no onCrewLoaded callback does nothing', async () => {
    const opts = makeOptions({ onCrewLoaded: undefined });
    const plan = { id: 'p1', name: 'Loaded plan', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(
      result('catalog_load', { type: 'catalog_load', message: 'Plan loaded.', plan }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open crew x');
    });
    // No throw; nothing to assert beyond completion.
    expect(hook.current.isDispatching.current).toBe(false);
  });
});

describe('useDispatcher — flow loaded (pending run) branches', () => {
  it('flow_load with a flow invokes onFlowLoaded with the flow and origin session', async () => {
    const onFlowLoaded = vi.fn();
    const opts = makeOptions({ onFlowLoaded });
    const flow = { id: 'f1', name: 'Loaded flow', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(
      result('flow_load', { type: 'flow_load', message: 'Flow loaded.', flow }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open flow x');
    });

    expect(onFlowLoaded).toHaveBeenCalledWith(flow, 'session-1');
  });

  it('flow_load without a flow does not invoke onFlowLoaded', async () => {
    const onFlowLoaded = vi.fn();
    const opts = makeOptions({ onFlowLoaded });
    mockedDispatch.mockResolvedValue(
      result('flow_load', { type: 'flow_load', message: 'Flow loaded.', flow: null }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open flow x');
    });

    expect(onFlowLoaded).not.toHaveBeenCalled();
  });

  it('flow_load with a flow but no onFlowLoaded callback does nothing', async () => {
    const opts = makeOptions({ onFlowLoaded: undefined });
    const flow = { id: 'f1', name: 'Loaded flow', nodes: [], edges: [] };
    mockedDispatch.mockResolvedValue(
      result('flow_load', { type: 'flow_load', message: 'Flow loaded.', flow }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('open flow x');
    });
    expect(hook.current.isDispatching.current).toBe(false);
  });
});
