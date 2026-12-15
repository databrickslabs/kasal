import { create } from 'zustand';
import { SessionLoadError } from './sessionLoadError';
import { ChatMessage, ChatSession } from '../../features/chat/types/chat';
import { generateId } from '../../features/chat/utils/markdown';
// Sessions persist server-side (SQLite locally / Lakebase when active)
// through the /chat-history API instead of browser IndexedDB. The adapter
// retains the store's contract; previews and running-job markers also persist
// on the server. IndexedDB is read only for legacy-session migration.
import {
  initDb,
  assignUngroupedSessions as dbAssignUngroupedSessions,
  createSession as dbCreateSession,
  listSessions as dbListSessions,
  deleteSession as dbDeleteSession,
  renameSession as dbRenameSession,
  getSessionMessages,
  addMessageToSession,
  updateMessageInSession,
  resendMessageUpdate,
  clearSessionMessages,
} from '../../features/chat/persistence/sessionApi';
import { getTabGroupId } from '../../shared/api/tabGroup';

const ACTIVE_SESSION_KEY = 'kasal-chat-active-session';
let sessionNavigationVersion = 0;
let sessionListRequestVersion = 0;
export const cancelSessionNavigation = () => { sessionNavigationVersion += 1; };

/**
 * Complete a partial message update with the persisted-envelope fields from the
 * in-memory message before it is round-tripped to the server.
 *
 * The backend PUT REPLACES `generation_result` wholesale, so a partial update —
 * e.g. a deck restyle sending only `resultData` — used to clobber the
 * `__chatmode` envelope and strip `resultType`/`executionId`. The message then
 * stopped rendering as an A2UI card on reload AND lost its run anchor, so the
 * preview pane could no longer find the restyled copy (the "presentation
 * vanishes after a session switch" bug, confirmed in a deployed-app HAR).
 * When the message isn't in memory (updating a non-viewed session) there is
 * nothing to merge from; the updates go through unchanged.
 */
/**
 * The last envelope known for each message, by id.
 *
 * `mergePersistedExtras` can only merge from a message that is IN MEMORY, and
 * only the viewed session's messages are. That left the exact hole it was
 * written to close: a run whose reader has switched away completes, its final
 * update carries content but no `resultData`, and because there is nothing to
 * merge from, the stored envelope is REPLACED — the composed surface is gone
 * from storage for good. This cache is the merge source that survives the
 * switch, so a background completion can no longer erase a deliverable.
 */
const lastKnownExtras = new Map<string, Partial<ChatMessage>>();

/** Bounded: this store lives for the whole session, and a surface can be large. */
const MAX_REMEMBERED_EXTRAS = 400;

/** Drop the oldest entries once the cache is over its bound (insertion order). */
function trimRememberedExtras(): void {
  while (lastKnownExtras.size > MAX_REMEMBERED_EXTRAS) {
    const oldest = lastKnownExtras.keys().next().value;
    if (oldest === undefined) return;
    lastKnownExtras.delete(oldest);
  }
}

/**
 * The newest content known for each message, by id. Same reason as the envelope
 * cache: only the viewed session is in memory, and a retry of a backgrounded
 * run's final in-place update needs its content to re-send.
 */
const lastKnownContent = new Map<string, string>();

function rememberContent(id: string, content: string | undefined): void {
  if (content === undefined) return;
  lastKnownContent.delete(id); // re-insert so the bound evicts the stalest
  lastKnownContent.set(id, content);
  while (lastKnownContent.size > MAX_REMEMBERED_EXTRAS) {
    const oldest = lastKnownContent.keys().next().value;
    if (oldest === undefined) return;
    lastKnownContent.delete(oldest);
  }
}

/** Test seam: the caches are module state and would otherwise leak across tests. */
export function __clearRememberedExtras(): void {
  lastKnownExtras.clear();
  lastKnownContent.clear();
}

/** Remember any envelope fields an add/update carried. */
export function rememberExtras(id: string, msg: Partial<ChatMessage>): void {
  const keep: Partial<ChatMessage> = {};
  if (msg.resultType !== undefined) keep.resultType = msg.resultType;
  if (msg.resultData !== undefined) keep.resultData = msg.resultData;
  if (msg.attachments !== undefined) keep.attachments = msg.attachments;
  if (msg.executionId !== undefined) keep.executionId = msg.executionId;
  if (msg.usedWorkspaceMemory !== undefined) keep.usedWorkspaceMemory = msg.usedWorkspaceMemory;
  // A list stub is remembered as one, so a write made after the reader switched
  // away cannot erase the stored surface either (see updatePayload).
  if (msg.resultTruncated && msg.resultData === undefined) keep.resultTruncated = true;
  if (Object.keys(keep).length === 0) return;
  const next = { ...(lastKnownExtras.get(id) ?? {}), ...keep };
  if (msg.resultData !== undefined) delete next.resultTruncated;
  lastKnownExtras.set(id, next);
  trimRememberedExtras();
}

export function mergePersistedExtras(
  updates: Partial<ChatMessage>,
  existing?: ChatMessage,
  id?: string,
): Partial<ChatMessage> {
  // Prefer the in-memory message; fall back to the cache for a session that is
  // not on screen, which is the case this whole helper exists for.
  const source = (existing ?? (id ? lastKnownExtras.get(id) : undefined)) as
    | ChatMessage
    | undefined;
  if (id) rememberExtras(id, updates);
  const merged = _merge(updates, source);
  if (id) rememberExtras(id, merged);
  return merged;
}

/** Apply updates in memory; a new resultData replaces a list stub's flag. */
function withUpdates(m: ChatMessage, updates: Partial<ChatMessage>): ChatMessage {
  const next = { ...m, ...updates };
  if (updates.resultData !== undefined && m.resultTruncated) {
    delete next.resultTruncated;
    delete next.resultLength;
  }
  return next;
}

/**
 * Put a message fetched in full (GET /chat-history/messages/{id}) in place of
 * its list stub, in memory only: the stored row already is this message. A
 * message that was updated since it loaded (no longer a stub) is left alone.
 */
function hydrated(m: ChatMessage, full: ChatMessage): ChatMessage {
  if (!m.resultTruncated && !m.contentTruncated) return m;
  const next: ChatMessage = { ...m, ...(m.contentTruncated ? { content: full.content } : {}) };
  for (const key of ['resultType', 'resultData', 'fullContent'] as const) {
    if (full[key] !== undefined) (next as unknown as Record<string, unknown>)[key] = full[key];
  }
  delete next.resultTruncated;
  delete next.resultLength;
  delete next.contentTruncated;
  delete next.contentLength;
  return next;
}

function _merge(
  updates: Partial<ChatMessage>,
  existing?: ChatMessage,
): Partial<ChatMessage> {
  if (!existing) return updates;
  // A list stub (see ChatMessage.resultTruncated) has no surface to merge; the
  // flag travels instead, so updatePayload leaves the stored envelope alone.
  const stub = Boolean(existing.resultTruncated) && updates.resultData === undefined;
  return {
    ...updates,
    ...(stub ? { resultTruncated: true } : {}),
    ...(updates.resultType === undefined && existing.resultType !== undefined
      ? { resultType: existing.resultType }
      : {}),
    ...(!stub && updates.resultData === undefined && existing.resultData !== undefined
      ? { resultData: existing.resultData }
      : {}),
    ...(updates.attachments === undefined && existing.attachments !== undefined
      ? { attachments: existing.attachments }
      : {}),
    ...(updates.executionId === undefined && existing.executionId !== undefined
      ? { executionId: existing.executionId }
      : {}),
    ...(updates.usedWorkspaceMemory === undefined && existing.usedWorkspaceMemory !== undefined
      ? { usedWorkspaceMemory: existing.usedWorkspaceMemory }
      : {}),
  };
}

// ---------------------------------------------------------------------------
// Fire-and-forget message writes that survive a transient failure.
//
// An answer is on screen before it is stored, so these writes are not awaited.
// They used to be uncaught as well: a 503 while saving an assistant answer or
// its A2UI envelope lost it from the conversation (gone after a reload) with
// nothing but an unhandled rejection. A retry re-sends the NEWEST copy of the
// message, never the original payload: an update made in the meantime (or one
// that failed against a row whose create had failed) is carried along, and a
// late retry can never overwrite newer content with older.
//
// A retry is pinned to the workspace the write started in, and dropped if the
// user has switched workspace since: the shared client reads the group at
// request time, so it would otherwise file one workspace's message in another.
// ---------------------------------------------------------------------------

/** Backoff before each retry; two retries cover a restart or proxy blip. */
const WRITE_RETRY_DELAYS_MS = [1_000, 4_000];

const statusOf = (err: unknown) =>
  (err as { response?: { status?: number } } | undefined)?.response?.status;

/** No response at all, a 5xx, 408 or 429. A 4xx is a real rejection. */
function isTransientWriteError(err: unknown): boolean {
  const status = statusOf(err);
  return status === undefined || status >= 500 || status === 408 || status === 429;
}

/** A retry is handed the workspace it must land in. */
type DurableWrite = (attempt: number, groupId: string | undefined) => Promise<void> | null;

/**
 * Run `write`, retrying a transient failure. `write` returns null when there is
 * nothing safe to re-send. For a create, a 409 on a retry means the earlier
 * attempt did reach the server (only its response was lost): it is saved.
 */
function persistDurably(
  write: DurableWrite,
  label: string,
  opts: { create?: boolean } = {},
  attempt = 0,
  groupId = currentGroupId(),
): void {
  let pending: Promise<void> | null;
  try { pending = write(attempt, groupId); } catch (err) { pending = Promise.reject(err); }
  if (!pending) {
    if (attempt > 0) console.error(`[sessionStore] ${label} could not be saved`);
    return;
  }
  pending.catch((err: unknown) => {
    if (opts.create && attempt > 0 && statusOf(err) === 409) return;
    if (attempt >= WRITE_RETRY_DELAYS_MS.length || !isTransientWriteError(err)) {
      console.error(`[sessionStore] ${label} could not be saved`, err);
      return;
    }
    setTimeout(() => {
      if (currentGroupId() !== groupId) {
        console.error(`[sessionStore] ${label} not saved: the workspace changed before the retry`);
        return;
      }
      persistDurably(write, label, opts, attempt + 1, groupId);
    }, WRITE_RETRY_DELAYS_MS[attempt]);
  });
}

/** The in-memory copy of a message, when its session is the one on screen. */
function liveMessage(sessionId: string | null, id: string): ChatMessage | undefined {
  const state = useSessionStore.getState();
  return sessionId && state.currentSessionId === sessionId
    ? state.messages.find((m) => m.id === id)
    : undefined;
}

/** The newest known copy of a message, for re-sending its create. */
function newestCopy(message: ChatMessage, sessionId: string | null): ChatMessage {
  const content = lastKnownContent.get(message.id);
  return {
    ...message,
    ...(content === undefined ? {} : { content }),
    ...(lastKnownExtras.get(message.id) ?? {}),
    ...(liveMessage(sessionId, message.id) ?? {}),
  };
}

/**
 * Re-send an update as a full snapshot of the newest copy: the in-memory one
 * when its session is on screen, else the caches. Null when nothing is known.
 */
function snapshotUpdate(sessionId: string, id: string, groupId: string | undefined): Promise<void> | null {
  const live = liveMessage(sessionId, id);
  // A message loaded as a preview has only part of its body; re-sending that
  // would overwrite the stored text. Its content is left as it is.
  const content = live ? (live.contentTruncated ? undefined : live.content) : lastKnownContent.get(id);
  if (content === undefined) return null;
  return resendMessageUpdate(id, mergePersistedExtras({ content }, live, id), groupId);
}

// The selected workspace/group, mirrored to localStorage by the group store.
// Chat sessions are scoped to it so switching workspace shows only that
// workspace's chats.
const currentGroupId = (): string | undefined => {
  try {
    return getTabGroupId() || undefined;
  } catch {
    return undefined;
  }
};

interface SessionState {
  sessions: ChatSession[];
  currentSessionId: string | null;
  messages: ChatMessage[];
  isDbReady: boolean;
  /** True from mount until init() finishes WHEN a session is about to be
   *  restored (an active-session id is persisted). Lets the UI hold the
   *  "new chat" greeting so a refresh doesn't flash it before the restored
   *  conversation loads. False on a genuine fresh start (no session to wait for). */
  hydrating: boolean;
}

interface SessionActions {
  init: () => Promise<void>;
  /** Re-list sessions for the now-current workspace. On a full page reload
   *  (`restoreActiveSession`) the session the user left is restored; on a
   *  workspace switch we land on a fresh chat. */
  reloadForGroup: (restoreActiveSession?: boolean) => Promise<void>;
  switchSession: (sessionId: string) => Promise<void>;
  createNewSession: () => Promise<string>;
  /** Resolve the current session id, lazily creating ONE session if none exists
   *  yet (shared with addMessage's lazy create via `pendingSessionCreate`, so
   *  the first turn never spawns duplicates). Await this BEFORE capturing an
   *  origin session id for a run — otherwise, under remote-Postgres latency,
   *  `currentSessionId` is still null and the run gets registered under an empty
   *  owner, so its completed result never renders (the "first prompt empty" bug). */
  ensureSession: () => Promise<string>;
  /** Reset to a blank chat WITHOUT persisting a session. Matches the lazy-
   *  creation design: the row is created (and auto-titled) on the first
   *  message, so an empty "New Chat" never clutters the Recent rail. */
  startNewChat: () => void;
  deleteSession: (id: string) => Promise<void>;
  renameSession: (id: string, title: string) => Promise<void>;
  addMessage: (
    role: ChatMessage['role'],
    content: string,
    extra?: Partial<ChatMessage>,
  ) => string;
  /** Show an assistant notice on screen WITHOUT storing it — for a failure
   *  that left no conversation to store it in (addMessage would create one). */
  addNotice: (content: string) => void;
  /** Append a user turn and wait for its server row before starting a run. */
  saveUserMessage: (sessionId: string, content: string, extra?: Partial<ChatMessage>) => Promise<string>;
  addMessageToTargetSession: (
    targetSessionId: string,
    role: ChatMessage['role'],
    content: string,
    extra?: Partial<ChatMessage>,
  ) => string;
  updateMessage: (id: string, updates: Partial<ChatMessage>) => void;
  /** Swap a list stub for the full message read by id. In memory only. */
  hydrateMessage: (full: ChatMessage) => void;
  updateMessageInTargetSession: (
    targetSessionId: string,
    id: string,
    updates: Partial<ChatMessage>,
  ) => void;
  appendToMessage: (id: string, additionalContent: string) => void;
  /** Move a message to the end of the current session's list (display order
   *  only — e.g. keep an undecided approval line below the latest activity). */
  moveMessageToEnd: (id: string) => void;
  clearMessages: () => void;
}

type SessionStore = SessionState & SessionActions;

// Track which sessions have been auto-titled
const autoTitled = new Set<string>();

// Guards lazy session creation. On a fresh chat the first turn fires addMessage
// more than once in the same tick (the user prompt AND the "Thinking..."
// placeholder — see useDispatcher), each running an async ensureAndPersist that
// reads currentSessionId. That id stays null until a create's network POST
// returns, so without this guard every caller reads null and EACH creates a
// session — leaving an orphaned "New Chat" alongside the real one. The window
// only opens under network latency (Databricks Apps' remote Postgres); local
// dev's sub-millisecond DB hides it. Concurrent callers share this one promise.
let pendingSessionCreate: Promise<string> | null = null;

export const useSessionStore = create<SessionStore>((set, get) => ({
  // --- State ---
  sessions: [],
  currentSessionId: null,
  messages: [],
  isDbReady: false,
  // Seeded synchronously (before the first paint) from the persisted active
  // session: if one exists, init() is about to restore it, so hold the greeting.
  hydrating: typeof localStorage !== 'undefined' && !!localStorage.getItem(ACTIVE_SESSION_KEY),

  // --- Actions ---
  init: async () => {
    try {
      await initDb();
      set({ isDbReady: true });
      // One-time: adopt any pre-workspace-scoping (untagged) sessions into the
      // current workspace so strict filtering doesn't hide them. No-op once done.
      const gid = currentGroupId();
      if (gid) {
        try {
          await dbAssignUngroupedSessions(gid);
        } catch {
          /* non-fatal */
        }
      }
      // A full page load restores the session the user left (see reloadForGroup).
      await get().reloadForGroup(true);
    } finally {
      // Restore is done (or failed) — release the greeting hold either way.
      set({ hydrating: false });
    }
  },

  reloadForGroup: async (restoreActiveSession = false) => {
    const listVersion = ++sessionListRequestVersion;
    const version = ++sessionNavigationVersion;
    const group = currentGroupId();
    // Always re-list this workspace's sessions for the history rail.
    let allSessions: ChatSession[];
    try { allSessions = await dbListSessions(group); }
    catch (cause) { throw new SessionLoadError('list', cause); }
    if (group !== currentGroupId() || listVersion !== sessionListRequestVersion) return;
    // Publish the list independently of restoring the selected conversation.
    // A missing/corrupt conversation must not hide the other saved sessions.
    set({ sessions: allSessions });
    if (version !== sessionNavigationVersion) return;
    const activeId = localStorage.getItem(ACTIVE_SESSION_KEY);
    // On a full page reload (refresh), RESTORE the session the user left — so a
    // refresh keeps you in your conversation instead of bouncing to a new chat.
    // Only restore when that session still belongs to THIS workspace (a stale id
    // from another group / a deleted session falls through to a fresh chat).
    if (
      restoreActiveSession &&
      activeId &&
      allSessions.some((s) => s.id === activeId && (!s.mode || s.mode === 'chat'))
    ) {
      let msgs: ChatMessage[];
      try { msgs = await getSessionMessages(activeId); }
      catch (cause) { throw new SessionLoadError('messages', cause); }
      if (version !== sessionNavigationVersion || group !== currentGroupId()) return;
      set({ sessions: allSessions, currentSessionId: activeId, messages: msgs });
      return;
    }
    // Otherwise (workspace switch, or no/invalid active session) land on a FRESH
    // chat: a session is created lazily on the first message; previous chats stay
    // one click away in the rail.
    localStorage.removeItem(ACTIVE_SESSION_KEY);
    set({ sessions: allSessions, currentSessionId: null, messages: [] });
  },

  switchSession: async (sessionId: string) => {
    const version = ++sessionNavigationVersion;
    const group = currentGroupId();
    const msgs = await getSessionMessages(sessionId);
    if (version !== sessionNavigationVersion || group !== currentGroupId()) return;
    localStorage.setItem(ACTIVE_SESSION_KEY, sessionId);
    set({ currentSessionId: sessionId, messages: msgs });
  },

  createNewSession: async () => {
    const session = await dbCreateSession('New Chat', currentGroupId());
    localStorage.setItem(ACTIVE_SESSION_KEY, session.id);
    const allSessions = await dbListSessions(currentGroupId());
    set({
      currentSessionId: session.id,
      messages: [],
      sessions: allSessions,
    });
    return session.id;
  },

  ensureSession: async () => {
    const existing = get().currentSessionId;
    if (existing) return existing;
    // Reuse an in-flight create so callers in the same tick (the user message,
    // the "Thinking..." placeholder, AND the dispatcher's origin-id capture)
    // share ONE session instead of each spawning its own (the double-session
    // bug). Only one create is ever in flight; the guard blocks a second.
    if (!pendingSessionCreate) {
      const create = (async () => {
        const session = await dbCreateSession('New Chat', currentGroupId());
        localStorage.setItem(ACTIVE_SESSION_KEY, session.id);
        const allSessions = await dbListSessions(currentGroupId());
        set({ currentSessionId: session.id, sessions: allSessions });
        return session.id;
      })();
      pendingSessionCreate = create;
      void create.finally(() => {
        pendingSessionCreate = null;
      });
    }
    return pendingSessionCreate;
  },

  // Land on a blank chat WITHOUT persisting a row. The actual session is
  // created lazily (and auto-titled from the first prompt) by addMessage — the
  // same path reloadForGroup uses for a fresh chat. This is what the "New Chat"
  // button uses: eagerly creating here would drop an untitled "New Chat" into
  // the Recent rail next to the button (the duplicate users reported).
  startNewChat: () => {
    cancelSessionNavigation();
    localStorage.removeItem(ACTIVE_SESSION_KEY);
    set({ currentSessionId: null, messages: [] });
  },

  deleteSession: async (id: string) => {
    await dbDeleteSession(id);
    const remaining = await dbListSessions(currentGroupId());
    const state = get();

    if (id === state.currentSessionId) {
      const next = remaining.find(session => !session.mode || session.mode === 'chat');
      if (next) {
        localStorage.setItem(ACTIVE_SESSION_KEY, next.id);
        const msgs = await getSessionMessages(next.id);
        set({ sessions: remaining, currentSessionId: next.id, messages: msgs });
      } else {
        // No sessions left — create a new one
        const session = await dbCreateSession('New Chat', currentGroupId());
        localStorage.setItem(ACTIVE_SESSION_KEY, session.id);
        set({
          sessions: [...remaining, session],
          currentSessionId: session.id,
          messages: [],
        });
      }
    } else {
      set({ sessions: remaining });
    }
  },

  renameSession: async (id: string, title: string) => {
    await dbRenameSession(id, title);
    const allSessions = await dbListSessions(currentGroupId());
    set({ sessions: allSessions });
  },

  saveUserMessage: async (sessionId, content, extra) => {
    const id = extra?.id || generateId();
    const message: ChatMessage = { ...extra, id, role: 'user', content, timestamp: new Date(), sessionId };
    if (get().currentSessionId === sessionId) {
      set((state) => ({ messages: [...state.messages, message] }));
    }
    rememberExtras(id, message);
    try {
      await addMessageToSession(sessionId, message);
    } catch {
      throw new Error('Your message could not be saved. Please send it again before starting a run.');
    }
    if (!autoTitled.has(sessionId) && !content.startsWith('/')) {
      autoTitled.add(sessionId);
      // Title updates are cosmetic; the user turn is already durable.
      void dbRenameSession(sessionId, content.slice(0, 40).trim() || 'New Chat')
        .then(() => dbListSessions(currentGroupId()))
        .then((sessions) => set({ sessions }))
        .catch(() => autoTitled.delete(sessionId));
    }
    return id;
  },

  addMessage: (role, content, extra) => {
    const id = extra?.id || generateId();
    const message: ChatMessage = {
      id,
      role,
      content,
      timestamp: new Date(),
      ...extra,
    };
    // The session this message belongs to, fixed now: a retry must not land in
    // whichever session is on screen by then.
    let target = get().currentSessionId;
    set((state) => ({ messages: [...state.messages, message] }));
    rememberExtras(id, message);
    rememberContent(id, content);

    // Persist (fire-and-forget, retried on a transient failure)
    const ensureAndPersist = async (copy: ChatMessage, groupId?: string) => {
      const sessionId = target ?? (await get().ensureSession());
      target = sessionId;
      if (groupId) await addMessageToSession(sessionId, { ...copy, sessionId }, groupId);
      else await addMessageToSession(sessionId, { ...copy, sessionId });

      // Auto-title: first non-command user message becomes the session title.
      // Cosmetic, so it never fails the write: a failed rename used to re-send
      // a message that had already been saved.
      if (
        role === 'user' &&
        !autoTitled.has(sessionId) &&
        !content.startsWith('/')
      ) {
        autoTitled.add(sessionId);
        const title = content.slice(0, 40).trim() || 'New Chat';
        void dbRenameSession(sessionId, title)
          .then(() => dbListSessions(currentGroupId()))
          .then((sessions) => set({ sessions }))
          .catch(() => autoTitled.delete(sessionId));
      }
    };
    persistDurably(
      (attempt, groupId) => (attempt === 0
        ? ensureAndPersist(message)
        : ensureAndPersist(newestCopy(message, target), groupId)),
      `message ${id}`,
      { create: true },
    );

    return id;
  },

  addNotice: (content) => {
    const notice: ChatMessage = { id: generateId(), role: 'assistant', content, timestamp: new Date() };
    set((state) => ({ messages: [...state.messages, notice] }));
  },

  addMessageToTargetSession: (targetSessionId, role, content, extra) => {
    const id = extra?.id || generateId();
    const message: ChatMessage = {
      id,
      role,
      content,
      timestamp: new Date(),
      ...extra,
    };

    // Only update in-memory state if we're viewing that session
    const state = get();
    if (state.currentSessionId === targetSessionId) {
      set((s) => ({ messages: [...s.messages, message] }));
    }

    rememberExtras(id, message);
    rememberContent(id, content);
    // Always persist
    persistDurably(
      (attempt, groupId) => (attempt === 0
        ? addMessageToSession(targetSessionId, { ...message, sessionId: targetSessionId })
        : addMessageToSession(targetSessionId, { ...newestCopy(message, targetSessionId), sessionId: targetSessionId }, groupId)),
      `message ${id}`,
      { create: true },
    );

    return id;
  },

  updateMessage: (id, updates) => {
    const existing = get().messages.find((m) => m.id === id);
    set((state) => ({
      messages: state.messages.map((m) =>
        m.id === id ? withUpdates(m, updates) : m,
      ),
    }));
    const sessionId = get().currentSessionId;
    if (sessionId) {
      rememberContent(id, updates.content);
      const merged = mergePersistedExtras(updates, existing, id);
      persistDurably(
        (attempt, groupId) => (attempt === 0
          ? updateMessageInSession(sessionId, id, merged)
          : snapshotUpdate(sessionId, id, groupId)),
        `update of ${id}`,
      );
    }
  },

  hydrateMessage: (full) => {
    set((state) => ({
      messages: state.messages.map((m) => (m.id === full.id ? hydrated(m, full) : m)),
    }));
  },

  updateMessageInTargetSession: (targetSessionId, id, updates) => {
    const state = get();
    // Only the viewed session's messages are in memory — merge from them when
    // available so the persisted envelope stays complete (see helper).
    const existing =
      state.currentSessionId === targetSessionId
        ? state.messages.find((m) => m.id === id)
        : undefined;
    if (state.currentSessionId === targetSessionId) {
      set((s) => ({
        messages: s.messages.map((m) =>
          m.id === id ? withUpdates(m, updates) : m,
        ),
      }));
    }
    rememberContent(id, updates.content);
    const merged = mergePersistedExtras(updates, existing, id);
    persistDurably(
      (attempt, groupId) => (attempt === 0
        ? updateMessageInSession(targetSessionId, id, merged)
        : snapshotUpdate(targetSessionId, id, groupId)),
      `update of ${id}`,
    );
  },

  appendToMessage: (id, additionalContent) => {
    set((state) => {
      const updated = state.messages.map((m) =>
        m.id === id ? { ...m, content: m.content + additionalContent } : m,
      );
      // Render every frame, but persist only the newest pending snapshot.
      const sessionId = get().currentSessionId;
      if (sessionId) {
        const msg = updated.find((m) => m.id === id);
        if (msg) {
          rememberContent(id, msg.content);
          void updateMessageInSession(sessionId, id, { content: msg.content }, true)
            .catch(() => undefined);
        }
      }
      return { messages: updated };
    });
  },

  moveMessageToEnd: (id) => {
    set((state) => {
      const index = state.messages.findIndex((m) => m.id === id);
      if (index < 0 || index === state.messages.length - 1) return {};
      const messages = [...state.messages];
      const [message] = messages.splice(index, 1);
      messages.push(message);
      return { messages };
    });
  },

  clearMessages: () => {
    set({ messages: [] });
    const sessionId = get().currentSessionId;
    if (sessionId) {
      clearSessionMessages(sessionId);
    }
  },
}));
