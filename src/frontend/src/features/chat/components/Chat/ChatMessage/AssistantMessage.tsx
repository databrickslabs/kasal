import React from 'react';
import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import MessageBody from '../MessageBody';

interface AssistantMessageProps {
  message: ChatMessageType;
  /** The message's rich result card (already resolved by renderRichContent). */
  richContent: React.ReactNode;
}

export const AssistantMessage: React.FC<AssistantMessageProps> = ({ message, richContent }) => (
  <div className="mb-5 px-4">
    {/* Full column width — the run-activity card and the chat input span the
        whole column, and a surface (A2UI or HTML deck) capped at 85% beside
        them read as misaligned. Prose line length is bounded by the column
        itself, so no separate cap is needed. */}
    <div className="w-full">
      {/* Loading indicator */}
      {message.isStreaming && (
        <div className="flex items-center gap-1.5 mb-2 ml-1">
          <div
            className="w-1.5 h-1.5 rounded-full animate-bounce"
            style={{ backgroundColor: 'var(--accent)' }}
          />
          <div
            className="w-1.5 h-1.5 rounded-full animate-bounce"
            style={{ backgroundColor: 'var(--accent)', animationDelay: '0.15s' }}
          />
          <div
            className="w-1.5 h-1.5 rounded-full animate-bounce"
            style={{ backgroundColor: 'var(--accent)', animationDelay: '0.3s' }}
          />
        </div>
      )}

      {message.content && (
        <div className="text-[15px] leading-[1.7]" style={{ color: 'var(--text-primary)' }}>
          {/* A step's output is posted CAPPED, with the uncapped text carried
              alongside it as `fullContent`. It used to sit behind a "Show the
              full output" button; now the full text renders directly, so a
              verbose step is readable without a click. `content` is the capped
              preview and is only used when nothing longer exists. */}
          <MessageBody
            content={message.fullContent ?? message.content}
            streaming={Boolean(message.isStreaming)}
            messageId={message.id}
            truncated={message.contentTruncated}
            contentLength={message.contentLength}
          />
        </div>
      )}

      {richContent}
    </div>
  </div>
);
