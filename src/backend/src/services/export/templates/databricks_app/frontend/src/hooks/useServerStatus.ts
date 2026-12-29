// What the agent server reports beside the answers: who is signed in, and what
// the running turn is doing.
import { useEffect, useState } from 'react'
import { fetchProgress } from '@/api'

// Signed-in user: Databricks injects identity via forwarded headers, which the
// backend surfaces at /me. Empty locally where there's no header (shown as "You").
export function useUserName(): string {
  const [userName, setUserName] = useState<string>('')
  useEffect(() => {
    let alive = true
    fetch('/me')
      .then((r) => (r.ok ? r.json() : null))
      .then((d) => alive && setUserName(d?.name || ''))
      .catch(() => {})
    return () => {
      alive = false
    }
  }, [])
  return userName
}

// While a turn is in flight, poll the agent's ephemeral progress so the user
// sees what's happening (current task / tool). Stops + resets when idle. Never
// persisted.
export function useTurnProgress(busy: boolean, sessionId: string): string | null {
  const [progress, setProgress] = useState<string | null>(null)
  useEffect(() => {
    if (!busy) {
      setProgress(null)
      return
    }
    let alive = true
    const ctrl = new AbortController()
    const tick = async () => {
      const s = await fetchProgress(sessionId, ctrl.signal)
      if (alive) setProgress(s)
    }
    tick()
    const id = setInterval(tick, 700)
    return () => {
      alive = false
      ctrl.abort()
      clearInterval(id)
    }
  }, [busy, sessionId])
  return progress
}
