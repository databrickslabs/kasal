import { useMemo, useState } from 'react';
import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import { useExecutionStore } from '../../../store/executionStore';
import { bodyChars } from '../../../../../shared/ui/oversizedBodyUtils';
import type { MessageSurfaceState } from './types';

/**
 * Per-message surface state. `isOpenInPane` is ONE boolean selector scoped to this
 * message: subscribing every bubble to the raw previewPaneOpen/previewSourceMessageId
 * values re-rendered the whole transcript on every pane toggle.
 */
export function useMessageSurfaceState(message: ChatMessageType): MessageSurfaceState {
  const isOpenInPane = useExecutionStore(
    (s) => s.previewPaneOpen && s.previewSourceMessageId === message.id,
  );
  // A deliverable can be megabytes; it waits behind "Show" rather than mounting.
  const surfaceChars = useMemo(
    () => (message.resultType === 'a2ui' ? bodyChars(message.resultData) : 0),
    [message.resultType, message.resultData],
  );
  // A result the session list left out; once "Show" loaded it, draw it open.
  const [openedFull, setOpenedFull] = useState(false);
  return { isOpenInPane, surfaceChars, openedFull, setOpenedFull };
}
