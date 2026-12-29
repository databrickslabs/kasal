/**
 * Unit tests for sessionStore: durable user turns, writes that survive a
 * transient failure, notices and list stubs of large results.
 */
import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import type { ChatMessage } from '../../features/chat/types/chat';

// --- Mock generateId ---
let idCounter = 0;
vi.mock('../../features/chat/utils/markdown', () => ({
  generateId: vi.fn(() => `gen-id-${++idCounter}`),
}));

// --- Mock sessionDb ---
vi.mock('../../features/chat/persistence/sessionApi', () => ({
  initDb: vi.fn(),
  assignUngroupedSessions: vi.fn(),
  createSession: vi.fn(),
  listSessions: vi.fn(),
  deleteSession: vi.fn(),
  renameSession: vi.fn(),
  getSessionMessages: vi.fn(),
  addMessageToSession: vi.fn(),
  updateMessageInSession: vi.fn(),
  resendMessageUpdate: vi.fn(async () => {}),
  clearSessionMessages: vi.fn(),
}));

import { useSessionStore, __clearRememberedExtras } from './sessionStore';
import * as db from '../../features/chat/persistence/sessionApi';
import { flush, makeMsg, resetStoreWithDefaults } from './sessionStore.testUtils';

beforeEach(() => {
  vi.clearAllMocks();
  idCounter = 0;
  resetStoreWithDefaults();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('durable user turns', () => {
  it('shows the turn immediately but waits for persistence in its original session', async () => {
    useSessionStore.setState({ currentSessionId: 's1' });
    let finish!: () => void;
    vi.mocked(db.addMessageToSession).mockImplementationOnce(() => new Promise<void>(resolve => { finish = resolve; }));
    let complete = false;
    const saved = useSessionStore.getState().saveUserMessage('s1', '/redesign LLM deck').then(id => { complete = true; return id; });
    expect(useSessionStore.getState().messages[0].content).toBe('/redesign LLM deck');
    await flush();
    expect(complete).toBe(false);
    useSessionStore.setState({ currentSessionId: 's2', messages: [] });
    finish();
    const id = await saved;
    expect(db.addMessageToSession).toHaveBeenCalledWith('s1', expect.objectContaining({ id, role: 'user', sessionId: 's1' }));
    expect(useSessionStore.getState().messages).toEqual([]);
  });

  it('rejects a failed save so the caller cannot dispatch an unsaved turn', async () => {
    useSessionStore.setState({ currentSessionId: 's1' });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce(new Error('offline'));
    await expect(useSessionStore.getState().saveUserMessage('s1', 'Improve the deck')).rejects.toThrow('could not be saved');
  });
});

describe('message writes survive a transient failure', () => {
  const unavailable = { response: { status: 503 } };
  const settleRetries = async () => {
    await flush();
    await vi.advanceTimersByTimeAsync(5_000);
    await flush();
  };
  beforeEach(() => {
    vi.useFakeTimers();
    __clearRememberedExtras();
    localStorage.setItem('selectedGroupId', 'ws-a');
  });

  it('retries a failed answer create with its newest content, pinned to its workspace', async () => {
    useSessionStore.setState({ currentSessionId: 'target', messages: [] });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce(unavailable);
    const id = useSessionStore.getState().addMessageToTargetSession('target', 'assistant', 'partial');
    // The answer is finalized in place while the create is failing.
    useSessionStore.setState((s) => ({ messages: s.messages.map((m) => (m.id === id ? { ...m, content: 'final answer' } : m)) }));
    await settleRetries();
    expect(db.addMessageToSession).toHaveBeenCalledTimes(2);
    expect(db.addMessageToSession).toHaveBeenLastCalledWith('target', expect.objectContaining({ id, content: 'final answer' }), 'ws-a');
  });

  it('drops the retry when the user has switched workspace since', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    useSessionStore.setState({ currentSessionId: 'target', messages: [] });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce(unavailable);
    vi.mocked(db.updateMessageInSession).mockRejectedValueOnce(unavailable);
    useSessionStore.getState().addMessageToTargetSession('target', 'assistant', 'answer');
    useSessionStore.getState().updateMessageInTargetSession('target', 'other-msg', { content: 'edit' });
    localStorage.setItem('selectedGroupId', 'ws-b');
    await settleRetries();
    expect(db.addMessageToSession).toHaveBeenCalledTimes(1);
    expect(db.resendMessageUpdate).not.toHaveBeenCalled();
    expect(logged).toHaveBeenCalledWith(expect.stringContaining('workspace changed'));
    logged.mockRestore();
  });

  it('retries addMessage into the session it was written to, not the one on screen later', async () => {
    useSessionStore.setState({ currentSessionId: 'origin', messages: [] });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce(unavailable);
    const id = useSessionStore.getState().addMessage('assistant', 'answer');
    useSessionStore.setState({ currentSessionId: 'elsewhere', messages: [] });
    await settleRetries();
    expect(db.addMessageToSession).toHaveBeenCalledTimes(2);
    expect(db.addMessageToSession).toHaveBeenLastCalledWith('origin', expect.objectContaining({ id, content: 'answer' }), 'ws-a');
  });

  it('retries a failed update with the message as it is now', async () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [makeMsg('m1', 'old')] });
    vi.mocked(db.updateMessageInSession).mockRejectedValueOnce(unavailable);
    useSessionStore.getState().updateMessage('m1', { content: 'first edit' });
    useSessionStore.setState((s) => ({ messages: s.messages.map((m) => ({ ...m, content: 'newest' })) }));
    await settleRetries();
    expect(db.resendMessageUpdate).toHaveBeenCalledTimes(1);
    expect(db.resendMessageUpdate).toHaveBeenCalledWith('m1', expect.objectContaining({ content: 'newest' }), 'ws-a');
  });

  it('retries the final update of a backgrounded answer from the remembered content', async () => {
    useSessionStore.setState({ currentSessionId: 'on-screen', messages: [] });
    vi.mocked(db.updateMessageInSession).mockRejectedValueOnce(unavailable);
    useSessionStore.getState().updateMessageInTargetSession('background', 'bg-answer', {
      content: 'The whole answer', executionId: 'run-9',
    });
    await settleRetries();
    expect(db.resendMessageUpdate).toHaveBeenCalledWith(
      'bg-answer', expect.objectContaining({ content: 'The whole answer', executionId: 'run-9' }), 'ws-a',
    );
  });

  it('treats a 409 on a create retry as saved (the first attempt reached the server)', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    useSessionStore.setState({ currentSessionId: 'target', messages: [] });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce(unavailable).mockRejectedValueOnce({ response: { status: 409 } });
    useSessionStore.getState().addMessageToTargetSession('target', 'assistant', 'answer');
    await settleRetries();
    expect(db.addMessageToSession).toHaveBeenCalledTimes(2);
    expect(logged).not.toHaveBeenCalled();
    logged.mockRestore();
  });

  it('does not re-send a saved message when only the follow-up rename failed', async () => {
    useSessionStore.setState({ currentSessionId: 'titled', messages: [] });
    vi.mocked(db.renameSession).mockRejectedValueOnce(unavailable);
    useSessionStore.getState().addMessage('user', 'first question here');
    await settleRetries();
    expect(db.renameSession).toHaveBeenCalledTimes(1);
    expect(db.addMessageToSession).toHaveBeenCalledTimes(1);
  });

  it('gives up on a real rejection without an unhandled error', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    useSessionStore.setState({ currentSessionId: 'target', messages: [] });
    vi.mocked(db.addMessageToSession).mockRejectedValueOnce({ response: { status: 422 } });
    useSessionStore.getState().addMessageToTargetSession('target', 'assistant', 'answer');
    await settleRetries();
    expect(db.addMessageToSession).toHaveBeenCalledTimes(1);
    expect(logged).toHaveBeenCalled();
    logged.mockRestore();
  });
});

describe('addNotice', () => {
  it('shows the notice without creating or writing a session', async () => {
    useSessionStore.setState({ currentSessionId: null, messages: [] });
    useSessionStore.getState().addNotice('Could not send');
    await flush();
    expect(useSessionStore.getState().messages.map((m) => m.content)).toEqual(['Could not send']);
    expect(useSessionStore.getState().currentSessionId).toBeNull();
    expect(db.createSession).not.toHaveBeenCalled();
    expect(db.addMessageToSession).not.toHaveBeenCalled();
  });
});

describe('list stubs of a large result', () => {
  const stub = (): ChatMessage => ({
    id: 'm1',
    role: 'assistant',
    content: '',
    timestamp: new Date('2020-01-01'),
    resultType: 'a2ui',
    executionId: 'job-1',
    resultTruncated: true,
    resultLength: 1_200_000,
  });

  beforeEach(() => {
    vi.clearAllMocks();
    __clearRememberedExtras();
  });

  it('hydrateMessage puts the full message in place of the stub, without a write', () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [stub()] });

    useSessionStore.getState().hydrateMessage({ ...stub(), resultData: { root: 'r' }, resultTruncated: undefined });

    const m = useSessionStore.getState().messages[0];
    expect(m.resultData).toEqual({ root: 'r' });
    expect(m.resultTruncated).toBeUndefined();
    expect(m.resultLength).toBeUndefined();
    expect(db.updateMessageInSession).not.toHaveBeenCalled();
  });

  it('hydrateMessage leaves a message alone that is no longer a stub', () => {
    const live = { ...stub(), resultTruncated: undefined, resultData: { root: 'restyled' } };
    useSessionStore.setState({ currentSessionId: 'sess', messages: [live] });
    useSessionStore.getState().hydrateMessage({ ...stub(), resultData: { root: 'stored' } });
    expect(useSessionStore.getState().messages[0].resultData).toEqual({ root: 'restyled' });
  });

  it('an update carrying a surface clears the stub flag in memory', () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [stub()] });
    useSessionStore.getState().updateMessage('m1', { resultData: { root: 'r' } });
    const m = useSessionStore.getState().messages[0];
    expect(m.resultTruncated).toBeUndefined();
    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', {
      resultData: { root: 'r' },
      resultType: 'a2ui',
      executionId: 'job-1',
    });
  });

  it('a stub stays a stub in the remembered envelope after the reader switches away', () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [stub()] });
    useSessionStore.getState().updateMessage('m1', { content: 'edited' });

    useSessionStore.setState({ currentSessionId: 'other', messages: [] });
    useSessionStore.getState().updateMessageInTargetSession('sess', 'm1', { content: 'later' });

    const last = (db.updateMessageInSession as ReturnType<typeof vi.fn>).mock.calls.at(-1)!;
    expect(last[2].resultTruncated).toBe(true);
    expect(last[2].resultData).toBeUndefined();
  });
});
