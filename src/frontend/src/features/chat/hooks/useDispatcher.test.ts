/**
 * useDispatcher tests: sending a message (save, session binding, re-entrancy),
 * the local "ec" intercept, prompt augmentation and run settings, session
 * targeting and errors. Intent handling lives in useDispatcher.intents.test.ts;
 * shared helpers are in useDispatcher.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useDispatcher } from './useDispatcher';
import { useChatEffortStore } from '../../../store/chatEffort';
import { useExecutionStore } from '../store/executionStore';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import type { DispatchResult, GenerationCompleteData } from '../types/dispatcher';
import {
  ASSISTANT_ID,
  RUN_SETTINGS,
  makeOptions,
  mockedDispatch,
  resetDispatcherTestState,
  result,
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

describe('useDispatcher — sending a message', () => {
  it('waits for the user message to be saved and forwards its exact ID', async () => {
    let saved!: (id: string) => void;
    const opts = makeOptions({ saveUserMessage: vi.fn(() => new Promise<string>(resolve => { saved = resolve; })) });
    mockedDispatch.mockResolvedValue(result('conversation', { message: 'Done' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));
    let sending!: Promise<void>;
    await act(async () => { sending = hook.current.sendMessage('Make the LLM slides nicer'); });
    expect(mockedDispatch).not.toHaveBeenCalled();
    await act(async () => { saved('redesign-user-message'); await sending; });
    expect(mockedDispatch.mock.calls[0][3]).toEqual(expect.objectContaining({
      session_id: 'session-1', user_message_id: 'redesign-user-message',
    }));
  });

  it('does not launch a run when saving the user message fails and allows retry', async () => {
    const save = vi.fn().mockRejectedValueOnce(new Error('Your message could not be saved')).mockResolvedValue('retry-message');
    const opts = makeOptions({ saveUserMessage: save });
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => { await hook.current.sendMessage('Make the LLM slides nicer'); });
    expect(mockedDispatch).not.toHaveBeenCalled();
    expect(opts.updateMessageInTargetSession).toHaveBeenCalledWith('session-1', ASSISTANT_ID,
      expect.objectContaining({ content: expect.stringContaining('could not be saved') }));
    mockedDispatch.mockResolvedValue(result('conversation', { message: 'Done' }));
    await act(async () => { await hook.current.sendMessage('Make the LLM slides nicer'); });
    expect(mockedDispatch).toHaveBeenCalledTimes(1);
  });

  it('a failed session create says so and does not block every later message', async () => {
    const ensure = vi.fn().mockRejectedValueOnce(new Error('Service unavailable')).mockResolvedValue('session-1');
    const opts = makeOptions({ ensureSession: ensure });
    mockedDispatch.mockResolvedValue(result('conversation', { message: 'Done' }));
    useSessionStore.setState({ currentSessionId: null, messages: [] });
    const { result: hook } = renderHook(() => useDispatcher(opts));
    await act(async () => { await hook.current.sendMessage('First question\nwith detail'); });
    expect(mockedDispatch).not.toHaveBeenCalled();
    // The typed text comes back to copy, and no session is created for the notice.
    expect(opts.addMessage).not.toHaveBeenCalled();
    const notice = useSessionStore.getState().messages.at(-1)?.content ?? '';
    expect(notice).toContain('could not be sent');
    expect(notice).toContain('> First question\n> with detail');
    expect(useSessionStore.getState().currentSessionId).toBeNull();
    await act(async () => { await hook.current.sendMessage('First question'); });
    expect(mockedDispatch).toHaveBeenCalledTimes(1);
    expect(hook.current.isDispatching.current).toBe(false);
  });
});

describe('useDispatcher — hook surface and re-entrancy', () => {
  it('exposes sendMessage, isDispatching ref, and setLastGenerated', () => {
    const { result: hook } = renderHook(() => useDispatcher(makeOptions()));
    expect(typeof hook.current.sendMessage).toBe('function');
    expect(hook.current.isDispatching).toHaveProperty('current', false);
    expect(typeof hook.current.setLastGenerated).toBe('function');
  });

  it('snapshots the selected Chat effort on each dispatch', async () => {
    const settings = { tier: 'high' as const, max_iter: 28, run_max_seconds: 900 };
    useChatEffortStore.setState({ settings });
    mockedDispatch.mockResolvedValue(result('conversation', null));
    const { result: hook } = renderHook(() => useDispatcher(makeOptions()));
    await act(async () => { await hook.current.sendMessage('Research this'); });
    expect(mockedDispatch.mock.calls[0][3].execution_effort).toEqual(settings);
  });

  it('re-entrancy guard: ignores a second call while dispatching', async () => {
    const opts = makeOptions();
    let resolveDispatch: (v: DispatchResult) => void = () => undefined;
    mockedDispatch.mockReturnValue(
      new Promise<DispatchResult>((res) => {
        resolveDispatch = res;
      }),
    );

    const { result: hook } = renderHook(() => useDispatcher(opts));

    let firstCall: Promise<void>;
    act(() => {
      firstCall = hook.current.sendMessage('hello there');
    });

    // Second call while the first is still in-flight is ignored.
    await act(async () => {
      await hook.current.sendMessage('second message');
    });

    expect(mockedDispatch).toHaveBeenCalledTimes(1);

    await act(async () => {
      resolveDispatch(result('conversation', null));
      await firstCall;
    });
  });
});

describe('useDispatcher — first-turn session binding (fresh chat, no current session yet)', () => {
  it('awaits ensureSession and registers the generation stream under the REAL id, not empty', async () => {
    // Regression: on a fresh chat the session is created lazily, so
    // getCurrentSessionId() is still null when the first prompt is sent (a
    // window that's ~zero locally but wide under Databricks Apps' remote
    // Postgres). The run must be registered under the id ensureSession
    // resolves — not '' — otherwise the completed result is owner-routed to
    // nowhere and the first prompt renders empty (second prompt works).
    const opts = makeOptions({
      getCurrentSessionId: vi.fn(() => null),
      ensureSession: vi.fn(async () => 'created-session'),
    });
    mockedDispatch.mockResolvedValue(
      result('generate_crew', { type: 'streaming', generation_id: 'g1' }),
    );
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('build me a crew');
    });

    expect(opts.ensureSession).toHaveBeenCalled();
    // The generation stream owner is the resolved session id, never ''.
    expect(opts.onStartGenerationStream).toHaveBeenCalledWith('g1', 'created-session');
    // And the run settings carry the real session id.
    expect(mockedDispatch).toHaveBeenCalledWith(
      expect.any(String),
      undefined,
      undefined,
      expect.objectContaining({ session_id: 'created-session' }),
      'build me a crew',
      expect.any(AbortSignal),
    );
  });
});

describe('useDispatcher — ec/execute crew local intercept', () => {
  it.each(['ec', 'execute crew', 'run crew', 'start crew', '  EC  '])(
    'intercepts %s when lastGenerated is set',
    async (cmd) => {
      const opts = makeOptions();
      const { result: hook } = renderHook(() => useDispatcher(opts));

      const data: GenerationCompleteData = { agents: [{ role: 'r' }], tasks: [] };
      act(() => {
        hook.current.setLastGenerated(data);
      });

      await act(async () => {
        await hook.current.sendMessage(cmd);
      });

      expect(opts.addMessage).toHaveBeenCalledWith('user', cmd);
      expect(opts.onExecuteGenerated).toHaveBeenCalledWith(data);
      expect(mockedDispatch).not.toHaveBeenCalled();
      expect(hook.current.isDispatching.current).toBe(false);
    },
  );

  it('does NOT intercept when lastGenerated is not set', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('conversation', null));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('ec');
    });

    // Falls through to normal dispatch path.
    expect(mockedDispatch).toHaveBeenCalledTimes(1);
    expect(opts.onExecuteGenerated).not.toHaveBeenCalled();
  });

  it('does NOT intercept when onExecuteGenerated is undefined', async () => {
    const opts = makeOptions({ onExecuteGenerated: undefined });
    mockedDispatch.mockResolvedValue(result('conversation', null));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    act(() => {
      hook.current.setLastGenerated({ agents: [{ role: 'r' }], tasks: [] });
    });

    await act(async () => {
      await hook.current.sendMessage('ec');
    });

    expect(mockedDispatch).toHaveBeenCalledTimes(1);
  });
});

describe('useDispatcher — prompt augmentation', () => {
  it('does NOT augment slash commands', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('catalog_help', { message: 'help' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('/help');
    });

    expect(mockedDispatch).toHaveBeenCalledWith('/help', undefined, undefined, RUN_SETTINGS, '/help', expect.any(AbortSignal));
  });

  it('does NOT augment messages already containing a crew hint', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { type: 'streaming', generation_id: 'g1' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('build me a crew', 'my-model');
    });

    expect(mockedDispatch).toHaveBeenCalledWith('build me a crew', 'my-model', undefined, RUN_SETTINGS, 'build me a crew', expect.any(AbortSignal));
  });

  it('does NOT augment in chat (light agent) mode — sends the literal message', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('conversation', null));
    // 'chat' is the default (reset in beforeEach); the prefix must be skipped.
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('do something cool');
    });

    expect(mockedDispatch).toHaveBeenCalledWith(
      'do something cool',
      undefined,
      undefined,
      RUN_SETTINGS,
      'do something cool',
      expect.any(AbortSignal),
    );
  });
});

describe('useDispatcher — prompt augmentation: hidden suffix and Agent Bricks', () => {
  it('appends the hidden dispatchSuffix to the payload but shows the clean message', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { type: 'streaming', generation_id: 'g1' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage(
        'build me a crew',
        'm',
        ['DatabricksKnowledgeSearchTool'],
        '\n\n[Knowledge files attached: a.txt.]',
      );
    });

    // The chat shows the clean message (no suffix, no attachments).
    expect(opts.saveUserMessage).toHaveBeenCalledWith('session-1', 'build me a crew', undefined);
    // The dispatch payload carries the suffix + the tool.
    expect(mockedDispatch).toHaveBeenCalledWith(
      'build me a crew\n\n[Knowledge files attached: a.txt.]',
      'm',
      ['DatabricksKnowledgeSearchTool'],
      RUN_SETTINGS,
      'build me a crew',
      expect.any(AbortSignal),
    );
  });

  it('forwards the selected Agent Bricks endpoints in the run settings', async () => {
    // The execution store's picked endpoints must ride along in the dispatch
    // run settings as agentbricks_endpoints so the backend equips the tool.
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('conversation', null));
    useExecutionStore.getState().setSelectedAgentBricksEndpoints(['ep-1']);
    const { result: hook } = renderHook(() => useDispatcher(opts));

    try {
      await act(async () => {
        await hook.current.sendMessage('do something cool');
      });

      expect(mockedDispatch).toHaveBeenCalledWith(
        'do something cool',
        undefined,
        undefined,
        { ...RUN_SETTINGS, agentbricks_endpoints: ['ep-1'] },
        'do something cool',
        expect.any(AbortSignal),
      );
    } finally {
      // Reset so the shared store doesn't leak into other tests.
      useExecutionStore.getState().setSelectedAgentBricksEndpoints([]);
    }
  });
});

describe('useDispatcher — prompt augmentation: attachments', () => {
  it('records attachment names on the displayed user message', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { type: 'streaming', generation_id: 'g1' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('build me a crew', 'm', undefined, undefined, ['a.txt', 'b.pdf']);
    });

    expect(opts.saveUserMessage).toHaveBeenCalledWith('session-1', 'build me a crew', {
      attachments: ['a.txt', 'b.pdf'],
    });
  });

  it('forwards attachment paths as knowledge_file_paths in the dispatch run settings', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('generate_crew', { type: 'streaming', generation_id: 'g1' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      // sendMessage(message, model, tools, dispatchSuffix, attachments, displayAs, knowledgeFilePaths)
      await hook.current.sendMessage(
        'summarize this', 'm', ['DatabricksKnowledgeSearchTool'], undefined,
        ['doc.pdf'], undefined, ['uploads/g/e/doc.pdf'],
      );
    });

    const runSettings = mockedDispatch.mock.calls[0][3];
    expect(runSettings.knowledge_file_paths).toEqual(['uploads/g/e/doc.pdf']);
  });
});

describe('useDispatcher — displayAs label', () => {
  it('shows the displayAs label as the user message instead of the raw message', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('catalog_load', { type: 'catalog_load', message: 'Plan loaded.', plan: null }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      // raw dispatch message is the command; the chat should show the friendly label.
      await hook.current.sendMessage('/crew open p1', undefined, undefined, undefined, undefined, 'Open crew: My Plan');
    });

    // The displayed user message uses displayAs, not the raw message.
    expect(opts.saveUserMessage).toHaveBeenCalledWith('session-1', 'Open crew: My Plan', undefined);
    // The raw message is still dispatched (slash command -> not augmented).
    expect(mockedDispatch).toHaveBeenCalledWith('/crew open p1', undefined, undefined, RUN_SETTINGS, '/crew open p1', expect.any(AbortSignal));
  });
});

describe('useDispatcher — session targeting', () => {
  it('uses updateMessage fallback when there is no origin session (defensive)', async () => {
    const opts = makeOptions({ ensureSession: vi.fn(async () => '') });
    mockedDispatch.mockResolvedValue(result('conversation', { message: 'hi' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('hello');
    });

    expect(opts.updateMessage).toHaveBeenCalledWith(ASSISTANT_ID, expect.objectContaining({ content: 'hi' }));
    expect(opts.updateMessageInTargetSession).not.toHaveBeenCalled();
  });

  it('uses targeted update when origin session exists', async () => {
    const opts = makeOptions();
    mockedDispatch.mockResolvedValue(result('conversation', { message: 'hi' }));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('hello');
    });

    expect(opts.updateMessageInTargetSession).toHaveBeenCalledWith(
      'session-1',
      ASSISTANT_ID,
      expect.objectContaining({ content: 'hi' }),
    );
    expect(opts.updateMessage).not.toHaveBeenCalled();
  });
});

describe('useDispatcher — error / catch path', () => {
  it('handles Error instance with targeted session update', async () => {
    const opts = makeOptions();
    mockedDispatch.mockRejectedValue(new Error('boom'));
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('hello');
    });

    expect(opts.updateMessageInTargetSession).toHaveBeenCalledWith(
      'session-1',
      ASSISTANT_ID,
      { content: 'Failed to process your request: boom', isStreaming: false },
    );
    expect(hook.current.isDispatching.current).toBe(false);
  });

  it('handles non-Error rejection with fallback message and no origin session', async () => {
    const opts = makeOptions({ ensureSession: vi.fn(async () => '') });
    mockedDispatch.mockRejectedValue('a string error');
    const { result: hook } = renderHook(() => useDispatcher(opts));

    await act(async () => {
      await hook.current.sendMessage('hello');
    });

    expect(opts.updateMessage).toHaveBeenCalledWith(ASSISTANT_ID, {
      content: 'Failed to process your request: Unknown error',
      isStreaming: false,
    });
  });
});

describe('useDispatcher — referential stability (perf W3.7)', () => {
  it('keeps a STABLE dispatcher identity + sendMessage across re-renders with fresh options', () => {
    // ChatWorkspace passes a NEW options literal every render; the returned
    // dispatcher (and sendMessage) must not churn, or ChatWorkspace.handleSend
    // → ChatContainer.handleCommand churn and the memoized ChatMessage bubbles
    // re-render on every tick.
    const { result: hook, rerender } = renderHook(() => useDispatcher(makeOptions()));
    const first = hook.current;
    const firstSend = hook.current.sendMessage;

    rerender();
    rerender();

    expect(hook.current).toBe(first);
    expect(hook.current.sendMessage).toBe(firstSend);
  });

  it('sendMessage still sees the LATEST options after a re-render', async () => {
    const firstEnsure = vi.fn(async () => 'session-A');
    const secondEnsure = vi.fn(async () => 'session-B');
    const { result: hook, rerender } = renderHook(
      ({ ensure }) => useDispatcher(makeOptions({ ensureSession: ensure })),
      { initialProps: { ensure: firstEnsure } },
    );

    rerender({ ensure: secondEnsure });
    await act(async () => {
      await hook.current.sendMessage('hi');
    });

    // The stable callback reads options from a ref → uses the newest ensureSession.
    expect(secondEnsure).toHaveBeenCalled();
    expect(firstEnsure).not.toHaveBeenCalled();
  });
});
