import { useState } from 'react';
import type { GenerationCompleteData } from '../../../types/dispatcher';
import { useSessionStore } from '../../../../../app/sessions/sessionStore';

// Persist the Genie-space selection (+ whether the crew was already run) per
// generation_complete message, so the choice survives the card remounting when
// the run streams messages in / opens the preview pane (local useState alone
// resets, which looked like "I lost the space I selected" after running).
const genieSelectionStore = new Map<string, { spaceId: string; ran: boolean }>();

/**
 * Genie selection hydrates from (1) the in-memory store (survives remounts
 * within the session) then (2) the persisted message resultData (survives
 * session switches and reloads — stored server-side with the message).
 */
export function useGenieSelection(messageId: string, data: GenerationCompleteData) {
  const persisted = data as GenerationCompleteData & { genieSpaceId?: string; genieRan?: boolean };
  const [selectedSpaceId, setSelectedSpaceId] = useState(
    () => genieSelectionStore.get(messageId)?.spaceId ?? persisted.genieSpaceId ?? '',
  );
  const [ran, setRan] = useState(
    () => genieSelectionStore.get(messageId)?.ran ?? persisted.genieRan ?? false,
  );

  const persistGenie = (next: { spaceId?: string; ran?: boolean }) => {
    const prev = genieSelectionStore.get(messageId) ?? { spaceId: selectedSpaceId, ran };
    const merged = { ...prev, ...next };
    genieSelectionStore.set(messageId, merged);
    // Write through to the message itself (server-side) so the selection and
    // ran-state survive leaving the session. resultType must be re-sent: the
    // backend replaces generation_result wholesale on update.
    try {
      useSessionStore.getState().updateMessage(messageId, {
        resultType: 'generation_complete',
        resultData: { ...data, genieSpaceId: merged.spaceId, genieRan: merged.ran },
      });
    } catch {
      /* persistence is best-effort; the in-memory store still covers the session */
    }
  };

  return { selectedSpaceId, setSelectedSpaceId, ran, setRan, persistGenie };
}
