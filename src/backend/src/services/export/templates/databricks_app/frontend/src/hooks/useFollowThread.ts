import { useEffect, useRef } from 'react'
import type { Msg } from '@/lib/sessions'

// Keep the thread scrolled to the newest message — but only while it is already
// at (or near) the bottom, so the user is never yanked back down while they read
// history. `follow()` re-arms it (the user just sent a message).
export function useFollowThread(messages: Msg[] | undefined, busy: boolean) {
  const threadRef = useRef<HTMLDivElement>(null)
  const atBottomRef = useRef(true)
  const onScroll = () => {
    const el = threadRef.current
    if (!el) return
    atBottomRef.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80
  }
  useEffect(() => {
    if (atBottomRef.current) {
      threadRef.current?.scrollTo({ top: threadRef.current.scrollHeight, behavior: 'smooth' })
    }
  }, [messages, busy])
  const follow = () => {
    atBottomRef.current = true
  }
  return { threadRef, onScroll, follow }
}
