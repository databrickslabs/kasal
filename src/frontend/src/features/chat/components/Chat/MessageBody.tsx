import React, { useState } from 'react';
import MessageContent from './MessageContent';
import { getFullSessionMessage } from '../../persistence/sessionApi';
import OversizedBody from '../../../../shared/ui/OversizedBody';

interface MessageBodyProps {
  messageId: string;
  /** The text to show now: the full body, or a preview when truncated. */
  content: string;
  streaming: boolean;
  /** Set when the list carried only a preview of this message. */
  truncated?: boolean;
  /** Full body length in characters, when truncated. */
  contentLength?: number;
}

/**
 * A message body, with "Show full" for a list-loaded preview. The full text is
 * fetched by id only when the reader asks for it, so a long session opens with
 * previews and no body is downloaded just to be scrolled past.
 */
const MessageBody: React.FC<MessageBodyProps> = ({
  messageId,
  content,
  streaming,
  truncated,
  contentLength,
}) => {
  const [fullText, setFullText] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const showFull = async () => {
    setLoading(true);
    setError(null);
    try {
      const full = await getFullSessionMessage(messageId);
      // A step's uncapped text rides in fullContent; a stubbed list row lacks it.
      setFullText(full.fullContent ?? full.content);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not load the full message.');
    } finally {
      setLoading(false);
    }
  };

  const showing = fullText ?? content;
  const isPreview = Boolean(truncated) && fullText === null;

  return (
    <>
      <OversizedBody size={showing.length} label="This message">
        <MessageContent content={showing} streaming={streaming} messageId={messageId} />
      </OversizedBody>
      {isPreview && (
        <div className="mt-2 flex items-center gap-2 text-[12px]" style={{ color: 'var(--text-muted)' }}>
          <span>
            Showing a preview{contentLength ? ` of ${contentLength.toLocaleString()} characters` : ''}.
          </span>
          <button
            type="button"
            onClick={() => void showFull()}
            disabled={loading}
            className="underline cursor-pointer disabled:opacity-60"
            style={{ color: 'var(--accent)' }}
          >
            {loading ? 'Loading…' : 'Show full message'}
          </button>
          {error && <span role="alert" style={{ color: 'var(--danger, #d32f2f)' }}>{error}</span>}
        </div>
      )}
    </>
  );
};

export default MessageBody;
