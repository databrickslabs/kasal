import React from 'react';
import { useExecutionStore } from '../../../store/executionStore';
import HeldConversationPill from '../HeldConversationPill';

/**
 * A capability that holds a conversation keeps the next turn even when the
 * message is a fragment. Shown, and leavable — stickiness the user cannot see
 * or refuse is indistinguishable from a bug. Nothing while none is held.
 */
export const HeldConversationRow: React.FC<{ onLeft: () => void }> = ({ onLeft }) => {
  const heldConversation = useExecutionStore((s) => s.heldConversation);
  if (!heldConversation) return null;
  const leave = () => {
    const store = useExecutionStore.getState();
    store.setHeldConversation(null);
    // The next turn goes to the router on its own words.
    store.setSkipContinuation(true);
    onLeft();
  };
  return (
    <div className="px-5 pt-3">
      <HeldConversationPill capability={heldConversation} onLeave={leave} />
    </div>
  );
};

/** While the previous message is still being sent: what happens to the draft, and a way out. */
export const SendingStatus: React.FC<{ hasDraft: boolean; onCancel?: () => void }> = ({ hasDraft, onCancel }) => (
  <div role="status" className="flex items-center gap-2 px-5 pb-1 text-xs" style={{ color: 'var(--text-muted)' }}>
    {hasDraft
      ? 'Still sending your last message. This one stays here until it has gone.'
      : 'Sending your last message…'}
    {onCancel && (
      <button type="button" onClick={onCancel} className="underline hover:opacity-80"
        title="Stop waiting for an answer to your last message">
        Cancel
      </button>
    )}
  </div>
);
