/**
 * Unit tests for sessionStore: adding, targeting, updating, appending and
 * clearing messages.
 */
import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import type { ChatSession } from '../../features/chat/types/chat';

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
import {
  ACTIVE_SESSION_KEY,
  flush,
  makeMsg,
  makeSession,
  resetStoreWithDefaults,
} from './sessionStore.testUtils';

beforeEach(() => {
  vi.clearAllMocks();
  idCounter = 0;
  resetStoreWithDefaults();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('addMessage', () => {
  it('adds message with generated id and persists to existing session, auto-titling', async () => {
    useSessionStore.setState({ currentSessionId: 'existing' });
    const allSessions = [makeSession('existing', 'Hello there')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(allSessions);

    const id = useSessionStore.getState().addMessage('user', 'Hello there friend');

    expect(id).toBe('gen-id-1');
    // in-memory message added synchronously
    const msgs = useSessionStore.getState().messages;
    expect(msgs).toHaveLength(1);
    expect(msgs[0]).toMatchObject({ id: 'gen-id-1', role: 'user', content: 'Hello there friend' });

    await flush();

    expect(db.addMessageToSession).toHaveBeenCalledWith(
      'existing',
      expect.objectContaining({ id: 'gen-id-1', sessionId: 'existing' }),
    );
    // auto-titled with first 40 chars
    expect(db.renameSession).toHaveBeenCalledWith('existing', 'Hello there friend');
    expect(useSessionStore.getState().sessions).toEqual(allSessions);
  });

  it('uses extra.id when provided and does not auto-title command messages', async () => {
    useSessionStore.setState({ currentSessionId: 'sess-cmd' });

    const id = useSessionStore.getState().addMessage('user', '/help me', { id: 'fixed-id' });

    expect(id).toBe('fixed-id');
    await flush();

    expect(db.addMessageToSession).toHaveBeenCalledWith(
      'sess-cmd',
      expect.objectContaining({ id: 'fixed-id', sessionId: 'sess-cmd' }),
    );
    // command message starting with '/' must not auto-title
    expect(db.renameSession).not.toHaveBeenCalled();
  });

  it('does not auto-title non-user roles', async () => {
    useSessionStore.setState({ currentSessionId: 'sess-asst' });

    useSessionStore.getState().addMessage('assistant', 'a reply');
    await flush();

    expect(db.addMessageToSession).toHaveBeenCalled();
    expect(db.renameSession).not.toHaveBeenCalled();
  });

  it('uses fallback "New Chat" title when trimmed content is empty', async () => {
    useSessionStore.setState({ currentSessionId: 'sess-empty' });

    useSessionStore.getState().addMessage('user', '   ');
    await flush();

    expect(db.renameSession).toHaveBeenCalledWith('sess-empty', 'New Chat');
  });

  it('does not auto-title twice for the same session', async () => {
    useSessionStore.setState({ currentSessionId: 'sess-twice' });

    useSessionStore.getState().addMessage('user', 'first message');
    await flush();
    expect(db.renameSession).toHaveBeenCalledTimes(1);

    (db.renameSession as ReturnType<typeof vi.fn>).mockClear();
    useSessionStore.getState().addMessage('user', 'second message');
    await flush();
    // already auto-titled -> no second rename
    expect(db.renameSession).not.toHaveBeenCalled();
  });

  it('creates a session on the fly when there is no current session', async () => {
    useSessionStore.setState({ currentSessionId: null });
    const created = makeSession('auto-created');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(created);
    const allSessions = [created];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(allSessions);

    useSessionStore.getState().addMessage('user', 'kick off a chat');
    await flush();

    expect(db.createSession).toHaveBeenCalledWith('New Chat', undefined);
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('auto-created');
    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBe('auto-created');
    expect(state.sessions).toEqual(allSessions);
    expect(db.addMessageToSession).toHaveBeenCalledWith(
      'auto-created',
      expect.objectContaining({ sessionId: 'auto-created' }),
    );
    expect(db.renameSession).toHaveBeenCalledWith('auto-created', 'kick off a chat');
  });

  it('creates only ONE session when two messages arrive before the create resolves (Bug 1: double session)', async () => {
    // Regression: on a fresh chat the dispatcher fires addMessage twice in the
    // same tick (user prompt + "Thinking..." placeholder). Under network latency
    // both ran ensureAndPersist, both read currentSessionId===null, and both
    // created a session — leaving an orphaned "New Chat". A controllable
    // createSession promise reproduces that latency window deterministically.
    useSessionStore.setState({ currentSessionId: null });
    let resolveCreate!: (s: ChatSession) => void;
    (db.createSession as ReturnType<typeof vi.fn>).mockReturnValue(
      new Promise<ChatSession>((res) => {
        resolveCreate = res;
      }),
    );
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('the-one')]);

    // Two messages back-to-back in the same tick, create still pending.
    useSessionStore.getState().addMessage('user', 'hello there');
    useSessionStore.getState().addMessage('assistant', 'Thinking...');
    await flush();

    // Both turns must share ONE in-flight create, not spawn two sessions.
    expect(db.createSession).toHaveBeenCalledTimes(1);

    // Resolve the create; both messages land in the same session.
    resolveCreate(makeSession('the-one'));
    await flush();

    expect(db.createSession).toHaveBeenCalledTimes(1);
    const targetedSessions = (db.addMessageToSession as ReturnType<typeof vi.fn>).mock.calls.map(
      (c) => c[0],
    );
    expect(targetedSessions).toEqual(['the-one', 'the-one']);
    expect(useSessionStore.getState().currentSessionId).toBe('the-one');
  });

  it('creates a fresh session again after a previous create settled', async () => {
    // The in-flight guard must release once settled so a later new chat can
    // create its own session (it must not be pinned to the previous one).
    useSessionStore.setState({ currentSessionId: null });
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValueOnce(makeSession('first'));
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('first')]);
    useSessionStore.getState().addMessage('user', 'first chat');
    await flush();
    expect(db.createSession).toHaveBeenCalledTimes(1);

    // Simulate starting a brand-new chat (fresh, no current session).
    useSessionStore.setState({ currentSessionId: null });
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValueOnce(makeSession('second'));
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('second')]);
    useSessionStore.getState().addMessage('user', 'second chat');
    await flush();

    expect(db.createSession).toHaveBeenCalledTimes(2);
    expect(useSessionStore.getState().currentSessionId).toBe('second');
  });
});

describe('addMessageToTargetSession', () => {
  it('updates in-memory state when viewing the target session and persists', () => {
    useSessionStore.setState({ currentSessionId: 'target', messages: [] });

    const id = useSessionStore
      .getState()
      .addMessageToTargetSession('target', 'assistant', 'live update');

    expect(id).toBe('gen-id-1');
    const msgs = useSessionStore.getState().messages;
    expect(msgs).toHaveLength(1);
    expect(msgs[0]).toMatchObject({ content: 'live update', role: 'assistant' });
    expect(db.addMessageToSession).toHaveBeenCalledWith(
      'target',
      expect.objectContaining({ id: 'gen-id-1', sessionId: 'target' }),
    );
  });

  it('does not update in-memory state when not viewing the target, but persists, honoring extra.id', () => {
    useSessionStore.setState({ currentSessionId: 'viewing', messages: [] });

    const id = useSessionStore
      .getState()
      .addMessageToTargetSession('other', 'user', 'bg msg', { id: 'ext-id' });

    expect(id).toBe('ext-id');
    expect(useSessionStore.getState().messages).toHaveLength(0);
    expect(db.addMessageToSession).toHaveBeenCalledWith(
      'other',
      expect.objectContaining({ id: 'ext-id', sessionId: 'other' }),
    );
  });
});

describe('updateMessage', () => {
  it('updates matching message in-memory and persists when a session is active', () => {
    useSessionStore.setState({
      currentSessionId: 'sess',
      messages: [makeMsg('m1', 'old'), makeMsg('m2', 'keep')],
    });

    useSessionStore.getState().updateMessage('m1', { content: 'new' });

    const msgs = useSessionStore.getState().messages;
    expect(msgs[0].content).toBe('new');
    expect(msgs[1].content).toBe('keep');
    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', { content: 'new' });
  });

  it('does not persist when there is no active session', () => {
    useSessionStore.setState({
      currentSessionId: null,
      messages: [makeMsg('m1', 'old')],
    });

    useSessionStore.getState().updateMessage('m1', { content: 'new' });

    expect(useSessionStore.getState().messages[0].content).toBe('new');
    expect(db.updateMessageInSession).not.toHaveBeenCalled();
  });
});

describe('updateMessage — persisted envelope stays complete (merge with existing)', () => {
  const cardMsg = () => ({
    ...makeMsg('m1', ''),
    resultType: 'a2ui',
    resultData: { surfaceKind: 'presentation', components: [] },
    executionId: 'job-1',
  } as ReturnType<typeof makeMsg>);

  it('a resultData-only update (deck restyle) keeps resultType + executionId in the PUT', () => {
    // Regression (HAR-confirmed): the backend PUT replaces generation_result
    // wholesale, so persisting only {resultData} stripped the a2ui type and the
    // run anchor — the presentation vanished from chat and the pane lost the
    // restyled copy after a session switch.
    useSessionStore.setState({ currentSessionId: 'sess', messages: [cardMsg()] });
    const restyled = { surfaceKind: 'presentation', components: [], theme: { accent: '#FF3621' } };

    useSessionStore.getState().updateMessage('m1', { resultData: restyled });

    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', {
      resultData: restyled,
      resultType: 'a2ui',
      executionId: 'job-1',
    });
  });

  it('updateMessageInTargetSession merges too when viewing the target session', () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [cardMsg()] });
    const restyled = { surfaceKind: 'presentation', components: [], theme: { accent: '#000000' } };

    useSessionStore.getState().updateMessageInTargetSession('sess', 'm1', { resultData: restyled });

    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', {
      resultData: restyled,
      resultType: 'a2ui',
      executionId: 'job-1',
    });
  });

  it('merges from the remembered envelope when the message is not in memory', () => {
    // The gap this used to leave: only the VIEWED session's messages are in
    // memory, so a run whose reader had switched away completed with an update
    // carrying content but no resultData — and the stored envelope was replaced,
    // erasing the composed surface for good. The cache is the merge source that
    // survives the switch.
    __clearRememberedExtras();
    useSessionStore.setState({ currentSessionId: 'sess', messages: [cardMsg()] });
    useSessionStore.getState().updateMessage('m1', { resultType: 'a2ui', resultData: { deck: 1 } });

    useSessionStore.setState({ currentSessionId: 'viewing', messages: [] });
    useSessionStore.getState().updateMessageInTargetSession('other', 'm1', { content: 'the answer' });

    expect(db.updateMessageInSession).toHaveBeenLastCalledWith('other', 'm1', {
      content: 'the answer',
      resultType: 'a2ui',
      resultData: { deck: 1 },
      executionId: 'job-1',
    });
  });

  it('passes updates through unchanged for a message it has never seen', () => {
    __clearRememberedExtras();
    useSessionStore.setState({ currentSessionId: 'viewing', messages: [] });

    useSessionStore
      .getState()
      .updateMessageInTargetSession('other', 'unknown-msg', { resultData: { x: 1 } });

    expect(db.updateMessageInSession).toHaveBeenCalledWith('other', 'unknown-msg', {
      resultData: { x: 1 },
    });
  });

  it('explicit update values win over the existing message fields', () => {
    useSessionStore.setState({ currentSessionId: 'sess', messages: [cardMsg()] });

    useSessionStore.getState().updateMessage('m1', { resultType: 'trace', resultData: { kind: 'tool_result', label: 'T' } });

    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', {
      resultType: 'trace',
      resultData: { kind: 'tool_result', label: 'T' },
      executionId: 'job-1',
    });
  });
});

describe('updateMessageInTargetSession', () => {
  it('updates in-memory when viewing the target and always persists', () => {
    useSessionStore.setState({
      currentSessionId: 'target',
      messages: [makeMsg('m1', 'old'), makeMsg('m2', 'keep')],
    });

    useSessionStore
      .getState()
      .updateMessageInTargetSession('target', 'm1', { content: 'updated' });

    const msgs = useSessionStore.getState().messages;
    expect(msgs[0].content).toBe('updated');
    expect(msgs[1].content).toBe('keep');
    expect(db.updateMessageInSession).toHaveBeenCalledWith('target', 'm1', {
      content: 'updated',
    });
  });

  it('does not touch in-memory when not viewing the target but still persists', () => {
    __clearRememberedExtras();
    useSessionStore.setState({
      currentSessionId: 'viewing',
      messages: [makeMsg('m1', 'old')],
    });

    useSessionStore
      .getState()
      .updateMessageInTargetSession('other', 'm1', { content: 'updated' });

    expect(useSessionStore.getState().messages[0].content).toBe('old');
    expect(db.updateMessageInSession).toHaveBeenCalledWith('other', 'm1', {
      content: 'updated',
    });
  });
});

describe('appendToMessage', () => {
  it('appends content and persists full content when session active and message found', () => {
    useSessionStore.setState({
      currentSessionId: 'sess',
      messages: [makeMsg('m1', 'Hello'), makeMsg('m2', 'World')],
    });

    useSessionStore.getState().appendToMessage('m1', ' there');

    const msgs = useSessionStore.getState().messages;
    expect(msgs[0].content).toBe('Hello there');
    expect(msgs[1].content).toBe('World');
    expect(db.updateMessageInSession).toHaveBeenCalledWith('sess', 'm1', {
      content: 'Hello there',
    }, true);
  });

  it('does not persist when there is no active session', () => {
    useSessionStore.setState({
      currentSessionId: null,
      messages: [makeMsg('m1', 'Hello')],
    });

    useSessionStore.getState().appendToMessage('m1', ' world');

    expect(useSessionStore.getState().messages[0].content).toBe('Hello world');
    expect(db.updateMessageInSession).not.toHaveBeenCalled();
  });

  it('does not persist when session active but message id not found', () => {
    useSessionStore.setState({
      currentSessionId: 'sess',
      messages: [makeMsg('m1', 'Hello')],
    });

    useSessionStore.getState().appendToMessage('missing', ' world');

    // unchanged content
    expect(useSessionStore.getState().messages[0].content).toBe('Hello');
    expect(db.updateMessageInSession).not.toHaveBeenCalled();
  });
});

describe('clearMessages', () => {
  it('clears in-memory messages and clears the active session in db', () => {
    useSessionStore.setState({
      currentSessionId: 'sess',
      messages: [makeMsg('m1')],
    });

    useSessionStore.getState().clearMessages();

    expect(useSessionStore.getState().messages).toEqual([]);
    expect(db.clearSessionMessages).toHaveBeenCalledWith('sess');
  });

  it('clears in-memory messages without db call when no active session', () => {
    useSessionStore.setState({
      currentSessionId: null,
      messages: [makeMsg('m1')],
    });

    useSessionStore.getState().clearMessages();

    expect(useSessionStore.getState().messages).toEqual([]);
    expect(db.clearSessionMessages).not.toHaveBeenCalled();
  });
});
