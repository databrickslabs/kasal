import { useEffect, useLayoutEffect, useRef, type KeyboardEvent, type WheelEvent } from 'react';
import type { ChatMessage } from '../types';

/** Keys that move the reader up the conversation, which pauses following. */
const UPWARD_KEYS = ['ArrowUp', 'PageUp', 'Home'];

/**
 * Follows new output at the bottom of the conversation until the reader
 * scrolls up, and resumes only once they are back at the bottom.
 */
export function useMessageScroll(sessionId: string, layout: string, messages: ChatMessage[]) {
  const messagesContainerRef = useRef<HTMLDivElement>(null);
  const messagesContentRef = useRef<HTMLDivElement>(null);
  const isUserNearBottomRef = useRef(true);
  const previousScrollTopRef = useRef(0);
  const handleMessagesScroll = () => {
    const el = messagesContainerRef.current;
    if (!el) return;
    if (el.scrollTop < previousScrollTopRef.current - 1) isUserNearBottomRef.current = false;
    else if (el.scrollHeight - el.scrollTop - el.clientHeight <= 4) isUserNearBottomRef.current = true;
    previousScrollTopRef.current = el.scrollTop;
  };
  const handleMessagesWheel = (event: WheelEvent) => { if (event.deltaY < 0) isUserNearBottomRef.current = false; };
  const handleMessagesKeyDown = (event: KeyboardEvent) => { if (UPWARD_KEYS.includes(event.key)) isUserNearBottomRef.current = false; };

  const scrollToBottom = () => {
    const el = messagesContainerRef.current;
    if (!el || !isUserNearBottomRef.current) return;
    // Move only this viewport. Smooth animations restarted on each token keep
    // pulling the reader down even after they try to scroll up.
    el.scrollTop = el.scrollHeight;
    previousScrollTopRef.current = el.scrollTop;
  };

  useLayoutEffect(() => {
    isUserNearBottomRef.current = true;
    scrollToBottom();
  }, [sessionId]);

  useLayoutEffect(() => { scrollToBottom(); }, [messages]);

  useEffect(() => {
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(() => scrollToBottom());
    if (messagesContentRef.current) observer.observe(messagesContentRef.current);
    if (messagesContainerRef.current) observer.observe(messagesContainerRef.current);
    return () => observer.disconnect();
  }, [sessionId, layout]);

  return { messagesContainerRef, messagesContentRef, isUserNearBottomRef, handleMessagesScroll, handleMessagesWheel, handleMessagesKeyDown };
}

export type MessageScroll = ReturnType<typeof useMessageScroll>;
