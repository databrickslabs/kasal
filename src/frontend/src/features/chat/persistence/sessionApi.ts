/**
 * Server-side chat session storage for the chat-mode workspace.
 *
 * Drop-in replacement for the legacy IndexedDB adapter (legacySessionDb.ts): same function
 * contract, but sessions and messages persist through the backend
 * /chat-history API. The backend stores them via its smart-routed DB session,
 * so they land in SQLite during local dev and in Lakebase when a Lakebase
 * backend is active — and survive browser/profile changes.
 *
 * Previews and the running-job (refresh-reconnect) marker also live server-side
 * now (on the chat_sessions row). They used to sit in browser IndexedDB, which
 * meant they didn't follow the user across browsers AND silently broke once
 * sessions themselves moved to the server.
 */

import type { ChatMessage, ChatSession } from '../types/chat';
import { getClient } from '../api/client';
import { createMessageUpdateQueue } from './messageUpdates';
import {
  initDb as initLocalDb,
  listSessions as listLocalSessions,
  getSessionMessages as getLocalSessionMessages,
} from './legacySessionDb';

import { toSession, toMessage, packExtras } from './messageCodec';
import type { NamedSessionWire, MessageWire } from './messageCodec';
import { getTabGroupId } from '../../../shared/api/tabGroup';
import { LARGE_BODY_BYTES } from '../../../shared/ui/OversizedBody';

const BASE = '/chat-history';

// ---------------------------------------------------------------------------
// Server persistence adapter
// ---------------------------------------------------------------------------

export async function initDb(): Promise<void> {
  // Sessions live server-side; nothing to open. Kick off the one-time
  // IndexedDB migration in the background so old local chats show up.
  void migrateLocalSessionsToServer().catch(() => {
    /* best-effort; retried next init */
  });
}

/** Server sessions are always workspace-tagged — nothing to adopt. */
export async function assignUngroupedSessions(_groupId: string): Promise<void> {
  return;
}

export async function createSession(title: string, _groupId?: string): Promise<ChatSession> {
  const res = await getClient().post<NamedSessionWire>(`${BASE}/sessions`, { title });
  return toSession(res.data);
}

/** Group scoping is enforced by the backend from the request's group header.
 *
 * The endpoint pages at up to 100 sessions per request (server default is 50) —
 * asking for just the first page silently capped the history rail at the 50
 * most-recent sessions, so scrolling never reached the older ones. Walk the
 * pages until a short page says we have them all. The page cap is a runaway
 * guard, not a design limit (2,000 sessions is already beyond what a flat rail
 * can present).
 */
export async function listSessions(groupId?: string): Promise<ChatSession[]> {
  const scope = groupId ?? getTabGroupId() ?? '';
  const PER_PAGE = 100;
  const MAX_PAGES = 20;
  const all: NamedSessionWire[] = [];
  for (let page = 0; page < MAX_PAGES; page++) {
    const res = await getClient().get<NamedSessionWire[]>(
      `${BASE}/sessions/named`,
      { params: { page, per_page: PER_PAGE }, headers: { group_id: scope } },
    );
    const batch = res.data || [];
    all.push(...batch);
    if (batch.length < PER_PAGE) break;
  }
  return all.map(toSession);
}

export async function deleteSession(id: string): Promise<void> {
  await getClient().delete(`${BASE}/sessions/${id}`);
}

export async function renameSession(id: string, title: string): Promise<void> {
  await getClient().put(`${BASE}/sessions/${id}`, { title });
}

/** Backend caps per_page at 100 (chat_history router). */
const MESSAGES_PER_PAGE = 100;
/** Runaway-loop guard: 50 pages = 5000 messages, far beyond any real session. */
const MAX_MESSAGE_PAGES = 50;
/**
 * Characters of each message body a session list carries. A message can hold
 * megabytes; the full body is fetched by id when the reader asks for it.
 */
export const MESSAGE_PREVIEW_CHARS = 20000;
/**
 * A message's generation_result (its A2UI surface) over this size is left out
 * of a session list. It matches the size above which a surface is not drawn
 * until "Show" anyway, so the list stub costs the reader nothing.
 */
export const RESULT_PREVIEW_CHARS = LARGE_BODY_BYTES;

export async function getSessionMessages(sessionId: string): Promise<ChatMessage[]> {
  // Page through the whole session. A single page-0 fetch returned only the
  // OLDEST 100 rows (backend orders ascending), silently dropping the newest
  // turns of long sessions on reload.
  const all: MessageWire[] = [];
  for (let page = 0; page < MAX_MESSAGE_PAGES; page += 1) {
    const res = await getClient().get<{ messages: MessageWire[] }>(
      `${BASE}/sessions/${sessionId}/messages`,
      {
        params: {
          page,
          per_page: MESSAGES_PER_PAGE,
          preview_chars: MESSAGE_PREVIEW_CHARS,
          result_preview_chars: RESULT_PREVIEW_CHARS,
        },
      },
    );
    const batch = res.data?.messages || [];
    all.push(...batch);
    if (batch.length < MESSAGES_PER_PAGE) break;
  }
  return all.map(toMessage);
}

/** Full-message reads in flight, so the inline "Show" and the pane share one. */
const fullMessageReads = new Map<string, Promise<ChatMessage>>();

/** One message in full (its untruncated body and result), for a "Show" action. */
export function getFullSessionMessage(messageId: string): Promise<ChatMessage> {
  const inFlight = fullMessageReads.get(messageId);
  if (inFlight) return inFlight;
  const read = getClient()
    .get<MessageWire>(`${BASE}/messages/${encodeURIComponent(messageId)}`)
    .then((res) => toMessage(res.data))
    .finally(() => fullMessageReads.delete(messageId));
  fullMessageReads.set(messageId, read);
  return read;
}

// Card-only messages (crew cards, prompts) carry no text — the backend
// requires non-empty content, so they persist with this sentinel and it is
// stripped again on load.
const CARD_PLACEHOLDER = '[ui-card]';

// Per-message write ordering. The store persists fire-and-forget, and a trace
// pill's promoting PUT often fires milliseconds after its create POST (same
// poll batch) — unordered, the PUT can reach the backend before the create
// commits and 404 ("Chat message not found"). Chain each message's writes so
// an update never overtakes the create. A failed predecessor doesn't poison
// the chain (the follow-up still runs — it fails on its own terms if the row
// truly doesn't exist).
const messageWrites = new Map<string, Promise<void>>();

function chainMessageWrite(msgId: string, write: () => Promise<void>): Promise<void> {
  const prev = messageWrites.get(msgId) ?? Promise.resolve();
  const next = prev.catch(() => undefined).then(write);
  messageWrites.set(msgId, next);
  void next
    .catch(() => undefined)
    .then(() => {
      // Drop the entry once this write settles, unless a newer one chained on.
      if (messageWrites.get(msgId) === next) messageWrites.delete(msgId);
    });
  return next;
}

/**
 * A request pinned to one workspace. The shared client reads the group at
 * request time, so a write retried after a workspace switch would otherwise be
 * filed under the workspace the user switched to.
 */
const inGroup = (groupId?: string) => (groupId ? [{ headers: { group_id: groupId } }] as const : [] as const);

export async function addMessageToSession(
  sessionId: string,
  msg: ChatMessage,
  groupId?: string,
): Promise<void> {
  const hasCard = Boolean(msg.resultType || msg.resultData !== undefined);
  // A STREAMING placeholder has no text yet and must STILL be created: dispatch
  // rewrites this exact row in place ("Running **X**"), and a PUT against a row
  // that was never created is lost. Carrying the word "Thinking..." used to be
  // what made it persistable; the row now exists with empty content instead, so
  // nothing shows while it waits and nothing is left behind if it is orphaned.
  if (!msg.content && !hasCard && !msg.isStreaming) return; // nothing to persist
  await chainMessageWrite(msg.id, async () => {
    await getClient().post(`${BASE}/messages`, {
      id: msg.id,
      session_id: sessionId,
      message_type: msg.role,
      // CARD_PLACEHOLDER stands in for a CARD's missing text. A streaming
      // placeholder genuinely has none yet and must not be given any.
      content: msg.content || (hasCard ? CARD_PLACEHOLDER : ''),
      intent: msg.intent ?? null,
      generation_result: packExtras(msg) ?? null,
    }, ...inGroup(groupId));
  });
}

const messageUpdates = createMessageUpdateQueue((msgId, payload) =>
  chainMessageWrite(msgId, async () => {
    await getClient().put(`${BASE}/messages/${msgId}`, payload);
  }),
);

export async function updateMessageInSession(
  _sessionId: string,
  msgId: string,
  updates: Partial<ChatMessage>,
  defer = false,
): Promise<void> {
  const payload = updatePayload(updates);
  // isStreaming flips and other transient-only updates need no round trip
  if (Object.keys(payload).length === 0) return messageUpdates.flush(msgId);
  await messageUpdates.enqueue(msgId, payload, defer);
}

/**
 * Re-send a message update in one workspace, ordered after the message's other
 * writes. Used for a retry, which carries the full newest copy, so it does not
 * need the coalescing queue.
 */
export async function resendMessageUpdate(
  msgId: string,
  updates: Partial<ChatMessage>,
  groupId?: string,
): Promise<void> {
  const payload = updatePayload(updates);
  if (Object.keys(payload).length === 0) return;
  await chainMessageWrite(msgId, async () => {
    await getClient().put(`${BASE}/messages/${msgId}`, payload, ...inGroup(groupId));
  });
}

function updatePayload(updates: Partial<ChatMessage>): Record<string, unknown> {
  const payload: Record<string, unknown> = {};
  // `!== undefined`, not truthiness: CLEARING content is a real update. The
  // dispatcher posts a "Thinking..." placeholder and blanks it once the answer
  // arrives; with a truthy test that write was skipped, so the placeholder kept
  // its text in storage and a page refresh restored a stale "Thinking..." line
  // sitting above the finished answer forever. The same applies to a run whose
  // answer is carried by an A2UI surface, which also blanks the text.
  // A truncated preview is not the message: never write it back over the body.
  if (updates.content !== undefined && !updates.contentTruncated) payload.content = updates.content;
  if (updates.intent) payload.intent = updates.intent;
  // The backend REPLACES generation_result. A list stub lacks the surface, so
  // writing its envelope back would erase the stored one: only an update that
  // brings its own resultData may write the envelope of a stubbed message.
  const extras = packExtras(updates);
  const stubOnly = updates.resultTruncated && updates.resultData === undefined;
  if (extras && !stubOnly) payload.generation_result = extras;
  return payload;
}

/** Clearing keeps the session but drops its messages: delete + recreate id. */
export async function clearSessionMessages(sessionId: string): Promise<void> {
  // The delete endpoint removes messages AND the named-session row, so
  // recreate the row immediately with the same id to keep the session.
  const client = getClient();
  await client.delete(`${BASE}/sessions/${sessionId}`).catch(() => undefined);
  await client
    .post(`${BASE}/sessions`, { id: sessionId, title: 'New Chat' })
    .catch(() => undefined);
}

// ---------------------------------------------------------------------------
// Per-session preview (rendered A2UI deliverable). Server-side replacement for
// the IndexedDB 'previews' store. Reads are resilient (return undefined on any
// error) so a transient failure never blocks the chat; writes are best-effort.
// ---------------------------------------------------------------------------

export interface StoredPreview {
  sessionId: string;
  type: string;
  data: string;
  title?: string;
}

interface PreviewWire {
  type: string | null;
  data: string | null;
  title: string | null;
}

export async function saveSessionPreview(
  sessionId: string,
  preview: { type: string; data: string; title?: string },
): Promise<void> {
  try {
    await getClient().put(`${BASE}/sessions/${sessionId}/preview`, {
      type: preview.type,
      data: preview.data,
      title: preview.title ?? null,
    });
  } catch {
    /* best-effort persistence — never break the chat on a failed write */
  }
}

export async function getSessionPreview(
  sessionId: string,
): Promise<StoredPreview | undefined> {
  try {
    const res = await getClient().get<PreviewWire>(`${BASE}/sessions/${sessionId}/preview`);
    const w = res.data;
    if (!w || !w.data) return undefined; // no preview stored
    return {
      sessionId,
      type: w.type || 'ui',
      data: w.data,
      ...(w.title ? { title: w.title } : {}),
    };
  } catch {
    return undefined;
  }
}

export async function deleteSessionPreview(sessionId: string): Promise<void> {
  try {
    await getClient().delete(`${BASE}/sessions/${sessionId}/preview`);
  } catch {
    /* best-effort */
  }
}

// ---------------------------------------------------------------------------
// Per-session in-flight crew job marker (refresh reconnect). Server-side
// replacement for the IndexedDB marker.
// ---------------------------------------------------------------------------

export async function setSessionRunningJob(sessionId: string, jobId: string): Promise<void> {
  try {
    await getClient().put(`${BASE}/sessions/${sessionId}/running-job`, { job_id: jobId });
  } catch {
    /* best-effort — reconnect just won't happen if this write is lost */
  }
}

export async function getSessionRunningJob(sessionId: string): Promise<string | null> {
  try {
    const res = await getClient().get<{ job_id: string | null }>(
      `${BASE}/sessions/${sessionId}/running-job`,
    );
    return res.data?.job_id ?? null;
  } catch {
    return null;
  }
}

export async function clearSessionRunningJob(sessionId: string): Promise<void> {
  try {
    await getClient().delete(`${BASE}/sessions/${sessionId}/running-job`);
  } catch {
    /* best-effort */
  }
}

// ---------------------------------------------------------------------------
// One-time migration: move existing IndexedDB sessions to the server so chat
// history survives the storage switch. Per-session idempotent — each migrated
// session id is recorded locally and skipped on the next run.
// ---------------------------------------------------------------------------

const MIGRATED_KEY = 'kasal-chat-sessions-migrated-ids';

const migratedIds = (): Set<string> => {
  try {
    return new Set(JSON.parse(localStorage.getItem(MIGRATED_KEY) || '[]'));
  } catch {
    return new Set();
  }
};

const markMigrated = (ids: Set<string>): void => {
  try {
    localStorage.setItem(MIGRATED_KEY, JSON.stringify([...ids]));
  } catch {
    /* storage full/blocked — migration will re-check against the server */
  }
};

export async function migrateLocalSessionsToServer(): Promise<number> {
  await initLocalDb();
  const groupId = getTabGroupId() || undefined;
  // Only migrate sessions belonging to the CURRENT workspace (plus untagged
  // pre-scoping ones) — the server tags rows with the request's group header,
  // so migrating another workspace's sessions here would mis-tag them.
  const local = (await listLocalSessions()).filter(
    (s) => !s.groupId || !groupId || s.groupId === groupId,
  );
  if (local.length === 0) return 0;

  const done = migratedIds();
  // Sessions already on the server never need migrating (covers a wiped
  // localStorage flag and avoids id-conflict failures).
  try {
    (await listSessions()).forEach((s) => done.add(s.id));
  } catch {
    return 0; // server unreachable — retry next init
  }
  let migrated = 0;
  for (const session of local) {
    if (done.has(session.id)) continue;
    try {
      await getClient().post(`${BASE}/sessions`, {
        id: session.id,
        title: session.title || 'New Chat',
      });
      const messages = await getLocalSessionMessages(session.id);
      for (const msg of messages) {
        await addMessageToSession(session.id, msg);
      }
      done.add(session.id);
      markMigrated(done);
      migrated += 1;
    } catch {
      // Server may already have it (id conflict) or be unreachable —
      // mark id-conflicts as done on the next listSessions reconciliation.
      break;
    }
  }
  return migrated;
}
