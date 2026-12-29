// The chat's sessions and the turns running in them: send, stop, and attach
// each answer's out-of-band A2UI surface when it is composed.
import { useEffect, useRef, useState, type MutableRefObject } from 'react'
import { cancelTurn, fetchA2ui, sendMessage } from '@/api'
import type { Surface } from '@/a2ui/types'
import {
  appendMessage,
  appendUserMessage,
  attachSurface,
  loadSessions,
  newId,
  newSession,
  renamed,
  saveSessions,
  updateSession,
  type Session,
} from '@/lib/sessions'

type Patch = (id: string, updater: (s: Session) => Session) => void

// Sessions + which one is shown, persisted locally.
function useSessionList() {
  const [sessions, setSessions] = useState<Session[]>(loadSessions)
  const [activeId, setActiveId] = useState<string>(() => sessions[0].id)
  useEffect(() => {
    saveSessions(sessions)
  }, [sessions])
  const patch: Patch = (id, updater) => setSessions((prev) => updateSession(prev, id, updater))
  // New chat: keep ALL existing sessions, just add and switch to a fresh one.
  const newChat = () => {
    const s = newSession()
    setSessions((prev) => [s, ...prev])
    setActiveId(s.id)
  }
  const removeSession = (id: string) =>
    setSessions((prev) => {
      const next = prev.filter((s) => s.id !== id)
      if (next.length === 0) {
        const fresh = newSession()
        setActiveId(fresh.id)
        return [fresh]
      }
      if (id === activeId) setActiveId(next[0].id)
      return next
    })
  const renameSession = (id: string, title: string) => patch(id, (s) => renamed(s, title))
  return { sessions, activeId, setActiveId, patch, newChat, removeSession, renameSession }
}

// In-flight requests are tracked per session id (not a single global flag) so a
// turn still running in one chat never shows its "working…"/progress in another.
function usePending(): [Set<string>, (id: string, on: boolean) => void] {
  const [pending, setPending] = useState<Set<string>>(() => new Set())
  const setSessionPending = (id: string, on: boolean) =>
    setPending((prev) => {
      const next = new Set(prev)
      if (on) next.add(id)
      else next.delete(id)
      return next
    })
  return [pending, setSessionPending]
}

interface Turns {
  mode: string
  patch: Patch
  setSessionPending: (id: string, on: boolean) => void
  setError: (error: string | null) => void
  // Current session id, readable from async callbacks without stale closures.
  activeIdRef: MutableRefObject<string>
  // One AbortController per in-flight session, so Stop can abort the right turn.
  ctrls: Map<string, AbortController>
  // One AbortController per session's out-of-band A2UI poll, so a new turn (or
  // Stop) cancels the prior turn's poll — the surface always lands on its message.
  a2uiCtrls: Map<string, AbortController>
}

// Poll for a turn's out-of-band A2UI surface and hand it over when it is ready.
// Bounded so a never-arriving surface can't poll forever; stops on ready/none.
async function pollA2ui(convId: string, signal: AbortSignal, onSurface: (s: Surface) => void) {
  const deadline = Date.now() + 60_000
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 1200))
    if (signal.aborted) return
    const { status, surface } = await fetchA2ui(convId, signal)
    if (status === 'ready' && surface) {
      onSurface(surface)
      return
    }
    if (status === 'none') return // composed, but no rich surface for this turn
  }
}

// A fresh controller, replacing any prior poll for this session, keeps the
// surface bound to its message.
function watchSurface(turns: Turns, convId: string, msgId: string) {
  turns.a2uiCtrls.get(convId)?.abort()
  const pollCtrl = new AbortController()
  turns.a2uiCtrls.set(convId, pollCtrl)
  void pollA2ui(convId, pollCtrl.signal, (surface) =>
    turns.patch(convId, (s) => attachSurface(s, msgId, surface)),
  )
}

async function runTurn(turns: Turns, convId: string, q: string) {
  const ctrl = new AbortController()
  turns.ctrls.set(convId, ctrl)
  turns.setSessionPending(convId, true)
  try {
    const reply = await sendMessage(q, convId, ctrl.signal, turns.mode)
    const msgId = newId()
    turns.patch(convId, (s) =>
      appendMessage(s, { role: 'assistant', text: reply.text, a2ui: reply.a2ui, id: msgId }),
    )
    // The rich surface is composed out-of-band so this answer returns fast; poll
    // for it and attach it to the message when ready. (If an older server already
    // inlined it via reply.a2ui, skip the poll.)
    if (!reply.a2ui) watchSurface(turns, convId, msgId)
  } catch (e: any) {
    // A user-initiated Stop aborts the fetch — that's not an error to show.
    if (e?.name !== 'AbortError' && turns.activeIdRef.current === convId) {
      turns.setError(e?.message ?? String(e))
    }
  } finally {
    turns.ctrls.delete(convId)
    turns.setSessionPending(convId, false)
  }
}

// Stop a session's turn: abort the fetch (frees the UI immediately) and tell the
// backend to cancel the crew so it stops spending tokens.
function stopTurn(turns: Turns, id: string) {
  turns.ctrls.get(id)?.abort()
  turns.a2uiCtrls.get(id)?.abort() // also stop polling for this turn's surface
  cancelTurn(id)
}

export function useChat(mode: string) {
  const list = useSessionList()
  const [pending, setSessionPending] = usePending()
  const [error, setError] = useState<string | null>(null)
  const activeIdRef = useRef(list.activeId)
  const ctrls = useRef(new Map<string, AbortController>())
  const a2uiCtrls = useRef(new Map<string, AbortController>())
  // Switching sessions must not carry transient UI across screens: clear any
  // error banner (progress is reset by its poller when idle).
  useEffect(() => {
    activeIdRef.current = list.activeId
    setError(null)
  }, [list.activeId])
  const turns: Turns = {
    mode,
    patch: list.patch,
    setSessionPending,
    setError,
    activeIdRef,
    ctrls: ctrls.current,
    a2uiCtrls: a2uiCtrls.current,
  }
  // Starts a turn in the active session; false when there is nothing to send or
  // a turn is already running there.
  const submit = (text: string): boolean => {
    const q = text.trim()
    if (!q || pending.has(list.activeId)) return false
    setError(null)
    list.patch(list.activeId, (s) => appendUserMessage(s, q))
    void runTurn(turns, list.activeId, q)
    return true
  }
  const newChat = () => {
    list.newChat()
    setError(null)
  }
  return { ...list, pending, error, submit, newChat, stop: () => stopTurn(turns, list.activeId) }
}
