/**
 * Builder transcript rows load as previews: a run's final result can carry
 * megabytes of answer text, and a session read used to ship all of it (2.7 MB
 * for two result rows on a deployed app). The list read cuts each body to
 * BUILDER_PREVIEW_CHARS; this module fetches one row in full on demand and
 * puts it back in the store, so "Show full result" and any edit that writes
 * the content back start from the whole body, never from the preview.
 */
import { ChatHistoryServiceEnhanced } from '../../../../api/chat/ChatHistoryServiceEnhanced';
import { useChatMessagesStore } from '../store/chatMessagesStore';
import type { ChatMessage } from '../types';

/** Characters of each message body a builder session read carries. */
export const BUILDER_PREVIEW_CHARS = 20000;

/** The store entry for a message id: its session and the message itself. */
function findMessage(messageId: string): { sessionId: string; message: ChatMessage } | null {
  const { messagesBySession } = useChatMessagesStore.getState();
  for (const [sessionId, messages] of Object.entries(messagesBySession)) {
    const message = messages.find(item => item.id === messageId);
    if (message) return { sessionId, message };
  }
  return null;
}

const fullReads = new Map<string, Promise<string>>();

/**
 * The whole content of a stored message. A message loaded whole resolves to
 * its content as is; a preview is fetched by id once (concurrent callers share
 * the read) and replaces the preview in the store.
 */
export function loadFullMessageContent(message: ChatMessage): Promise<string> {
  if (!message.contentTruncated) return Promise.resolve(message.content);
  const inFlight = fullReads.get(message.id);
  if (inFlight) return inFlight;
  const read = ChatHistoryServiceEnhanced.getMessage(message.backendId ?? message.id)
    .then(full => {
      const owner = findMessage(message.id);
      if (owner) {
        useChatMessagesStore.getState().updateMessage(owner.sessionId, message.id, {
          content: full.content,
          contentTruncated: false,
          contentLength: undefined,
        });
      }
      return full.content;
    })
    .finally(() => fullReads.delete(message.id));
  fullReads.set(message.id, read);
  return read;
}

/** True when the message in the store holds only a preview of its content. */
export function isPreviewOnly(messageId: string): boolean {
  return Boolean(findMessage(messageId)?.message.contentTruncated);
}
