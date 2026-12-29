// Chat sessions: their shape, local persistence and immutable updates.
import type { Surface } from '@/a2ui/types'

export interface Msg {
  role: 'user' | 'assistant'
  text: string
  a2ui?: Surface
  // Stable id so the out-of-band A2UI poll can patch THIS message when its surface
  // arrives, even if the user has sent more messages meanwhile.
  id?: string
}

export interface Session {
  id: string
  title: string
  messages: Msg[]
  createdAt: number
}

const STORAGE_KEY = 'kasal.sessions.v1'

export const newId = (): string =>
  typeof crypto.randomUUID === 'function'
    ? crypto.randomUUID()
    : `c-${Date.now()}-${Math.random().toString(16).slice(2)}`

export const newSession = (): Session => ({
  id: newId(),
  title: 'New chat',
  messages: [],
  createdAt: Date.now(),
})

export function loadSessions(): Session[] {
  try {
    const raw = localStorage.getItem(STORAGE_KEY)
    if (raw) {
      const parsed = JSON.parse(raw) as Session[]
      if (Array.isArray(parsed) && parsed.length) return parsed
    }
  } catch {
    /* ignore corrupt storage */
  }
  return [newSession()]
}

// Persist all sessions so reopening / refreshing keeps every conversation.
export function saveSessions(sessions: Session[]): void {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(sessions))
  } catch {
    /* ignore quota errors */
  }
}

export const updateSession = (
  sessions: Session[],
  id: string,
  updater: (s: Session) => Session,
): Session[] => sessions.map((s) => (s.id === id ? updater(s) : s))

export const appendMessage = (session: Session, msg: Msg): Session => ({
  ...session,
  messages: [...session.messages, msg],
})

// The user's first message names the session.
export const appendUserMessage = (session: Session, text: string): Session => ({
  ...appendMessage(session, { role: 'user', text }),
  title: session.messages.length === 0 ? text.slice(0, 48) : session.title,
})

export const attachSurface = (session: Session, msgId: string, surface: Surface): Session => ({
  ...session,
  messages: session.messages.map((m) => (m.id === msgId ? { ...m, a2ui: surface } : m)),
})

export const renamed = (session: Session, title: string): Session => ({
  ...session,
  title: title || session.title || 'New chat',
})
