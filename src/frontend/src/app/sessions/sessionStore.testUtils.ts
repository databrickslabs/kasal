/**
 * Fixtures and helpers shared by the sessionStore test files.
 *
 * Each test file mocks markdown (generateId) and sessionApi itself; the store
 * and sessionApi imported here resolve to those mocks.
 */
import { vi } from 'vitest';
import type { ChatSession, ChatMessage } from '../../features/chat/types/chat';
import { useSessionStore } from './sessionStore';
import * as db from '../../features/chat/persistence/sessionApi';

export const ACTIVE_SESSION_KEY = 'kasal-chat-active-session';

export const makeSession = (id: string, title = 'Title'): ChatSession => ({
  id,
  title,
  createdAt: new Date('2020-01-01'),
  updatedAt: new Date('2020-01-01'),
});

export const makeMsg = (id: string, content = 'hello'): ChatMessage => ({
  id,
  role: 'user',
  content,
  timestamp: new Date('2020-01-01'),
});

// flush pending microtasks/promises (for fire-and-forget async work)
export const flush = async () => {
  // allow several microtask turns for chained awaits
  for (let i = 0; i < 5; i++) {
    await Promise.resolve();
  }
};

const resetState = () => {
  useSessionStore.setState({
    sessions: [],
    currentSessionId: null,
    messages: [],
    isDbReady: false,
    hydrating: false,
  });
};

/** Clears storage, resets the store and installs the default sessionApi results. */
export const resetStoreWithDefaults = () => {
  localStorage.clear();
  resetState();
  // sensible defaults
  (db.initDb as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue([]);
  (db.getSessionMessages as ReturnType<typeof vi.fn>).mockResolvedValue([]);
  (db.addMessageToSession as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.updateMessageInSession as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.clearSessionMessages as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.deleteSession as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.renameSession as ReturnType<typeof vi.fn>).mockResolvedValue(undefined);
  (db.createSession as ReturnType<typeof vi.fn>).mockResolvedValue(makeSession('created-1'));
};
