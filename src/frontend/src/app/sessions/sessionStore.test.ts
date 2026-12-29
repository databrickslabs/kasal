/**
 * Unit tests for sessionStore: session lifecycle (init, workspace reload, switch,
 * create, ensure, start, delete, rename), workspace scoping and navigation races.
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

import { useSessionStore } from './sessionStore';
import * as db from '../../features/chat/persistence/sessionApi';
import {
  ACTIVE_SESSION_KEY,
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

describe('init', () => {
  it('restores the last-active session on a full reload (refresh)', async () => {
    // A refresh must keep the user in the conversation they left — the session
    // recorded in ACTIVE_SESSION_KEY is reloaded with its messages.
    const sessions = [makeSession('s1'), makeSession('s2')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(sessions);
    const msgs = [{ id: 'm1', role: 'user', content: 'hi' }];
    (db.getSessionMessages as ReturnType<typeof vi.fn>).mockResolvedValue(msgs);
    localStorage.setItem(ACTIVE_SESSION_KEY, 's2');
    useSessionStore.setState({ hydrating: true }); // seeded from the persisted id

    await useSessionStore.getState().init();

    const state = useSessionStore.getState();
    expect(state.isDbReady).toBe(true);
    expect(state.sessions).toEqual(sessions);
    expect(state.currentSessionId).toBe('s2');
    expect(state.messages).toEqual(msgs);
    expect(db.getSessionMessages).toHaveBeenCalledWith('s2');
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('s2');
    // The greeting hold is released once restore completes.
    expect(state.hydrating).toBe(false);
  });

  it('lands on a fresh chat when the active session no longer belongs to the workspace', async () => {
    // Stale id (deleted, or from another group) → do not restore; clear it.
    const sessions = [makeSession('s1'), makeSession('s2')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(sessions);
    localStorage.setItem(ACTIVE_SESSION_KEY, 'gone');

    await useSessionStore.getState().init();

    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBeNull();
    expect(state.messages).toEqual([]);
    expect(db.getSessionMessages).not.toHaveBeenCalled();
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBeNull();
  });

  it('lands on a fresh chat when sessions exist but none was active', async () => {
    const sessions = [makeSession('recent'), makeSession('older')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(sessions);

    await useSessionStore.getState().init();

    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBeNull();
    expect(state.messages).toEqual([]);
    expect(state.sessions).toEqual(sessions);
  });

  it('does nothing extra when there are no sessions', async () => {
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);

    await useSessionStore.getState().init();

    const state = useSessionStore.getState();
    expect(state.isDbReady).toBe(true);
    expect(state.sessions).toEqual([]);
    expect(state.currentSessionId).toBeNull();
    expect(state.messages).toEqual([]);
    expect(db.getSessionMessages).not.toHaveBeenCalled();
  });
});

describe('reloadForGroup (workspace switch)', () => {
  it('lands on a fresh chat and clears the active session even if one is persisted', async () => {
    // Switching workspace must NOT carry over the other group's session — the
    // default (no restore) drops it; history stays in the rail.
    const sessions = [makeSession('s1'), makeSession('s2')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(sessions);
    localStorage.setItem(ACTIVE_SESSION_KEY, 's2');

    await useSessionStore.getState().reloadForGroup();

    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBeNull();
    expect(state.messages).toEqual([]);
    expect(state.sessions).toEqual(sessions);
    expect(db.getSessionMessages).not.toHaveBeenCalled();
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBeNull();
  });
});

describe('switchSession', () => {
  it('switches to a session and loads its messages', async () => {
    const msgs = [makeMsg('m1'), makeMsg('m2')];
    (db.getSessionMessages as ReturnType<typeof vi.fn>).mockResolvedValue(msgs);

    await useSessionStore.getState().switchSession('target');

    const state = useSessionStore.getState();
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('target');
    expect(state.currentSessionId).toBe('target');
    expect(state.messages).toEqual(msgs);
  });
});

describe('createNewSession', () => {
  it('creates a session, persists active id, and refreshes sessions', async () => {
    const newSession = makeSession('new-sess', 'New Chat');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(newSession);
    const allSessions = [newSession];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(allSessions);

    const returnedId = await useSessionStore.getState().createNewSession();

    expect(returnedId).toBe('new-sess');
    expect(db.createSession).toHaveBeenCalledWith('New Chat', undefined);
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('new-sess');
    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBe('new-sess');
    expect(state.messages).toEqual([]);
    expect(state.sessions).toEqual(allSessions);
  });
});

describe('ensureSession', () => {
  it('returns the current session id without creating when one exists', async () => {
    useSessionStore.setState({ currentSessionId: 'existing' });
    const id = await useSessionStore.getState().ensureSession();
    expect(id).toBe('existing');
    expect(db.createSession).not.toHaveBeenCalled();
  });

  it('lazily creates ONE session and sets currentSessionId when none exists', async () => {
    useSessionStore.setState({ currentSessionId: null });
    const newSession = makeSession('lazy-sess', 'New Chat');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(newSession);
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([newSession]);

    const id = await useSessionStore.getState().ensureSession();

    expect(id).toBe('lazy-sess');
    expect(useSessionStore.getState().currentSessionId).toBe('lazy-sess');
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('lazy-sess');
  });

  it('dedupes concurrent callers into a single session (no double create)', async () => {
    useSessionStore.setState({ currentSessionId: null });
    const newSession = makeSession('shared-sess', 'New Chat');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(newSession);
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([newSession]);

    const [a, b] = await Promise.all([
      useSessionStore.getState().ensureSession(),
      useSessionStore.getState().ensureSession(),
    ]);

    expect(a).toBe('shared-sess');
    expect(b).toBe('shared-sess');
    expect(db.createSession).toHaveBeenCalledTimes(1);
  });
});

describe('startNewChat', () => {
  it('resets to a blank chat WITHOUT persisting a session (lazy creation)', () => {
    useSessionStore.setState({
      currentSessionId: 'prev',
      messages: [makeMsg('m1')],
    });
    localStorage.setItem(ACTIVE_SESSION_KEY, 'prev');

    useSessionStore.getState().startNewChat();

    // No DB row created here — that happens lazily on the first message, so an
    // empty "New Chat" never appears in the Recent rail beside the button.
    expect(db.createSession).not.toHaveBeenCalled();
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBeNull();
    const state = useSessionStore.getState();
    expect(state.currentSessionId).toBeNull();
    expect(state.messages).toEqual([]);
  });
});

describe('deleteSession', () => {
  it('deletes a non-current session and only updates sessions list', async () => {
    useSessionStore.setState({ currentSessionId: 'current' });
    const remaining = [makeSession('current'), makeSession('other2')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(remaining);

    await useSessionStore.getState().deleteSession('some-other');

    expect(db.deleteSession).toHaveBeenCalledWith('some-other');
    const state = useSessionStore.getState();
    expect(state.sessions).toEqual(remaining);
    // current unchanged
    expect(state.currentSessionId).toBe('current');
  });

  it('deletes the current session and switches to the next remaining one', async () => {
    useSessionStore.setState({ currentSessionId: 'current' });
    const remaining = [makeSession('next'), makeSession('another')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(remaining);
    const msgs = [makeMsg('m1')];
    (db.getSessionMessages as ReturnType<typeof vi.fn>).mockResolvedValue(msgs);

    await useSessionStore.getState().deleteSession('current');

    expect(db.deleteSession).toHaveBeenCalledWith('current');
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('next');
    const state = useSessionStore.getState();
    expect(state.sessions).toEqual(remaining);
    expect(state.currentSessionId).toBe('next');
    expect(state.messages).toEqual(msgs);
  });

  it('deletes the last remaining current session and creates a fresh one', async () => {
    useSessionStore.setState({ currentSessionId: 'current' });
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);
    const created = makeSession('fresh', 'New Chat');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(created);

    await useSessionStore.getState().deleteSession('current');

    expect(db.createSession).toHaveBeenCalledWith('New Chat', undefined);
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('fresh');
    const state = useSessionStore.getState();
    expect(state.sessions).toEqual([created]);
    expect(state.currentSessionId).toBe('fresh');
    expect(state.messages).toEqual([]);
  });
});

describe('renameSession', () => {
  it('renames and refreshes sessions', async () => {
    const allSessions = [makeSession('s1', 'Renamed')];
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue(allSessions);

    await useSessionStore.getState().renameSession('s1', 'Renamed');

    expect(db.renameSession).toHaveBeenCalledWith('s1', 'Renamed');
    expect(useSessionStore.getState().sessions).toEqual(allSessions);
  });
});

describe('workspace scoping (per-group sessions)', () => {
  it('createNewSession tags the session with the current group', async () => {
    localStorage.setItem('selectedGroupId', 'group-x');
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(makeSession('s-x'));
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('s-x')]);
    await useSessionStore.getState().createNewSession();
    expect(db.createSession).toHaveBeenCalledWith('New Chat', 'group-x');
    expect(db.listSessions).toHaveBeenCalledWith('group-x');
  });

  it('reloadForGroup lists only the current group and lands on a fresh chat', async () => {
    localStorage.setItem('selectedGroupId', 'group-y');
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('y1'), makeSession('y2')]);
    await useSessionStore.getState().reloadForGroup();
    expect(db.listSessions).toHaveBeenCalledWith('group-y');
    const s = useSessionStore.getState();
    expect(s.sessions.map((x) => x.id)).toEqual(['y1', 'y2']);
    expect(s.currentSessionId).toBeNull();
  });

  it('reloadForGroup yields an empty state when the workspace has no sessions', async () => {
    localStorage.setItem('selectedGroupId', 'group-empty');
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);
    await useSessionStore.getState().reloadForGroup();
    const s = useSessionStore.getState();
    expect(s.currentSessionId).toBeNull();
    expect(s.messages).toEqual([]);
  });

  it('init adopts ungrouped sessions into the current workspace', async () => {
    localStorage.setItem('selectedGroupId', 'group-z');
    (db.initDb as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
    (db.assignUngroupedSessions as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);
    await useSessionStore.getState().init();
    expect(db.assignUngroupedSessions).toHaveBeenCalledWith('group-z');
  });

  it('init tolerates a failure while adopting ungrouped sessions', async () => {
    localStorage.setItem('selectedGroupId', 'group-z');
    (db.initDb as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
    (db.assignUngroupedSessions as ReturnType<typeof vi.fn>).mockRejectedValue(new Error('migrate fail'));
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);
    await expect(useSessionStore.getState().init()).resolves.toBeUndefined();
  });

  it('falls back to no group when reading selectedGroupId from localStorage throws', async () => {
    const orig = Storage.prototype.getItem;
    const spy = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(function (this: Storage, key: string) {
      if (key === 'selectedGroupId') throw new Error('storage blocked');
      return orig.call(this, key);
    });
    (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(makeSession('s-nogroup'));
    (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([makeSession('s-nogroup')]);
    await useSessionStore.getState().createNewSession();
    expect(db.createSession).toHaveBeenCalledWith('New Chat', undefined);
    spy.mockRestore();
  });
});

describe('session navigation races', () => {
  it('keeps the latest selection when an earlier request finishes later', async () => {
    let finishOld!: (messages: ChatMessage[]) => void;
    vi.mocked(db.getSessionMessages).mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve; }));
    const old = useSessionStore.getState().switchSession('old');
    vi.mocked(db.getSessionMessages).mockResolvedValueOnce([makeMsg('new-message')]);
    await useSessionStore.getState().switchSession('new');
    finishOld([makeMsg('old-message')]); await old;
    expect(useSessionStore.getState().currentSessionId).toBe('new');
    expect(useSessionStore.getState().messages[0].id).toBe('new-message');
    expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('new');
  });

  it('new chat is not overwritten by an in-flight session load', async () => {
    let finish!: (messages: ChatMessage[]) => void;
    vi.mocked(db.getSessionMessages).mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
    const pending = useSessionStore.getState().switchSession('old');
    useSessionStore.getState().startNewChat();
    finish([makeMsg('old-message')]); await pending;
    expect(useSessionStore.getState().currentSessionId).toBeNull();
    expect(useSessionStore.getState().messages).toEqual([]);
  });
});


it('retains the session list and saved selection when selected messages fail', async () => {
  localStorage.setItem('selectedGroupId', 'g');
  localStorage.setItem(ACTIVE_SESSION_KEY, 'broken');
  vi.mocked(db.listSessions).mockResolvedValue([makeSession('broken'), makeSession('other')]);
  vi.mocked(db.getSessionMessages).mockRejectedValueOnce(new Error('message read failed'));
  await expect(useSessionStore.getState().reloadForGroup(true)).rejects.toMatchObject({ stage: 'messages' });
  expect(useSessionStore.getState().sessions.map(s => s.id)).toEqual(['broken', 'other']);
  expect(localStorage.getItem(ACTIVE_SESSION_KEY)).toBe('broken');
  expect(db.deleteSession).not.toHaveBeenCalled();
});

