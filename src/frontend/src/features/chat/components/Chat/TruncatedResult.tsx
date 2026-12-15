import React, { useState } from 'react';
import { getFullSessionMessage } from '../../persistence/sessionApi';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { formatSize } from '../../../../shared/ui/bodySize';

interface TruncatedResultProps {
  messageId: string;
  /** Full generation_result size in characters, when the list reported it. */
  size?: number;
  /** Called once the full message is in the store, so the caller draws it open. */
  onLoaded?: () => void;
}

/**
 * Stands in for a result the session list left out (a large A2UI surface or
 * card payload). "Show" reads the full message by id and puts it in place of
 * the stub, after which the message renders its result as usual.
 */
const TruncatedResult: React.FC<TruncatedResultProps> = ({ messageId, size, onLoaded }) => {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const show = async () => {
    setLoading(true);
    setError(null);
    try {
      const full = await getFullSessionMessage(messageId);
      onLoaded?.();
      useSessionStore.getState().hydrateMessage(full);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not load this result.');
      setLoading(false);
    }
  };

  return (
    <div className="mt-3 flex items-center gap-2 text-[13px] py-2" style={{ color: 'var(--text-muted)' }}>
      <span>
        This result{size ? ` is ${formatSize(size)} and` : ''} is not drawn until you open it.
      </span>
      <button
        type="button"
        onClick={() => void show()}
        disabled={loading}
        className="underline cursor-pointer disabled:opacity-60"
        style={{ color: 'var(--accent)' }}
      >
        {loading ? 'Loading…' : 'Show'}
      </button>
      {error && <span role="alert" style={{ color: 'var(--danger, #d32f2f)' }}>{error}</span>}
    </div>
  );
};

export default TruncatedResult;
