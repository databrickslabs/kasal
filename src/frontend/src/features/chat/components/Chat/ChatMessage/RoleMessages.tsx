import React from 'react';
import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import AssetThumb from '../AssetThumb';

export const SystemMessage: React.FC<{ content: ChatMessageType['content'] }> = ({ content }) => (
  <div className="flex justify-center my-4">
    <span
      className="text-[11px] px-3 py-1.5 rounded-full font-medium"
      style={{
        color: 'var(--text-muted)',
        backgroundColor: 'var(--bg-secondary)',
      }}
    >
      {content}
    </span>
  </div>
);

export const UserMessage: React.FC<{ message: ChatMessageType }> = ({ message }) => {
  const attachments = message.attachments || [];
  const images = message.images || [];
  return (
    <div className="flex justify-end mb-5 px-4">
      <div className="max-w-[75%] flex flex-col items-end gap-1.5">
        {/* No bubble fill — the question sits on the stage like everything
            else; right-alignment alone marks it as the user's turn. */}
        <div className="px-5 py-3">
          <div className="text-[15px] leading-relaxed" style={{ color: 'var(--text-primary)' }}>
            {message.content}
          </div>
        </div>
        {images.length > 0 && (
          <div className="flex flex-wrap gap-1.5 justify-end" data-testid="message-images">
            {images.map((img) => (
              <AssetThumb key={img.id} id={img.id} name={img.name} size={72} />
            ))}
          </div>
        )}
        {attachments.length > 0 && (
          <div className="flex flex-wrap gap-1.5 justify-end">
            {attachments.map((name, i) => (
              <span
                key={`${name}-${i}`}
                className="inline-flex items-center gap-1 rounded-lg px-2 py-1 text-[11px] font-medium"
                style={{ backgroundColor: 'var(--bg-secondary)', color: 'var(--text-secondary)' }}
                title={name}
              >
                <svg className="w-3 h-3 flex-shrink-0" style={{ color: 'var(--accent)' }} fill="none" viewBox="0 0 24 24" stroke="currentColor" strokeWidth={1.7}>
                  <path strokeLinecap="round" strokeLinejoin="round" d="M19.5 14.25v-2.625a3.375 3.375 0 00-3.375-3.375h-1.5A1.125 1.125 0 0113.5 7.125v-1.5a3.375 3.375 0 00-3.375-3.375H8.25m2.25 0H5.625c-.621 0-1.125.504-1.125 1.125v17.25c0 .621.504 1.125 1.125 1.125h12.75c.621 0 1.125-.504 1.125-1.125V11.25a9 9 0 00-9-9z" />
                </svg>
                <span className="max-w-[160px] truncate">{name}</span>
              </span>
            ))}
          </div>
        )}
      </div>
    </div>
  );
};
