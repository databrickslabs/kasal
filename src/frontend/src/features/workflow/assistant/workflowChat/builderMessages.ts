import type { Dispatch, SetStateAction } from 'react';
import type { ChatMessage } from '../types';

export type SetChatMessages = Dispatch<SetStateAction<ChatMessage[]>>;
export type SaveChatMessage = (message: ChatMessage) => Promise<void>;

/** What the user typed, as a transcript entry. */
export const userMessage = (content: string): ChatMessage => ({
  id: `msg-${Date.now()}`,
  type: 'user',
  content,
  timestamp: new Date(),
});

/** The assistant's answer to the message just sent; its id sorts after it. */
export const assistantReply = (content: string): ChatMessage => ({
  id: `msg-${Date.now() + 1}`,
  type: 'assistant',
  content,
  timestamp: new Date(),
});

/** The placeholder shown while a run is being prepared. */
export const pendingExecution = (content: string): ChatMessage => ({
  id: `exec-pending-${Date.now()}`,
  type: 'execution',
  content,
  timestamp: new Date(),
});

export function appendMessage(setMessages: SetChatMessages, message: ChatMessage) {
  setMessages(prev => [...prev, message]);
}

export function appendAndSave(setMessages: SetChatMessages, saveMessage: SaveChatMessage, message: ChatMessage) {
  setMessages(prev => [...prev, message]);
  saveMessage(message);
}
