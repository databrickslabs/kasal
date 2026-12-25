/**
 * The bookmark/feedback actions row a generated crew parks until its run ends.
 *
 * `pendingActionsRef` is WRITTEN by handleStartGenerationStream, which stays in
 * ChatWorkspace (useDispatcher consumes it, and its body reads `dispatcher`
 * back — a declaration cycle the component documents), and READ here.
 */
import type React from 'react';
import type { ChatMessage } from '../../types/chat';
import type { GenerationCompleteData } from '../../types/dispatcher';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { generateId } from '../../utils/markdown';
import { pendingActionsBelongTo } from '../../utils/pendingActions';
import { postAssistantMessage } from './runStreamBook';

export interface PendingActions {
  data: GenerationCompleteData;
  ownerSession: string | null;
  /** The run this row is for. Set from generation_complete's execution_id
   *  when present, else bound when that session's run stream starts. */
  jobId?: string | null;
  mode?: string;
  usedWorkspaceMemory?: boolean;
  capability?: string;
}

export type PendingActionsRef = React.MutableRefObject<PendingActions | null>;

/**
 * A parked actions row that does not know its run yet (generate-only turns
 * carry no execution_id) belongs to the run its session starts now.
 */
export function bindPendingActionsToRun(
  pending: PendingActions | null,
  jobId: string,
  origin: string | null | undefined,
): void {
  if (!pending || pending.jobId) return;
  if (!pending.ownerSession || !origin || pending.ownerSession === origin) pending.jobId = jobId;
}

/**
 * Anchor the row to this run's execution id so the actions bar can offer a
 * "Memory graph" link scoped to exactly this run's memory, and carry the run's
 * answer mode so the bar can hide crew-catalog actions for plain 'chat' turns
 * (there is no crew worth cataloging).
 */
function pendingActionsRowExtra(pending: PendingActions, jobId: string | undefined): Partial<ChatMessage> {
  return {
    id: generateId(),
    resultType: 'crew_actions',
    // Carry the run's session so an answer-mode (chat) bar can distill a crew
    // from THIS conversation, even after the user switches sessions.
    resultData: {
      ...pending.data,
      chatModeType: pending.mode,
      sessionId: pending.ownerSession ?? useSessionStore.getState().currentSessionId,
    },
    executionId: jobId,
    // Per-run snapshot (captured at generation, not the live toggle) so the
    // "Memory graph" action only appears for runs that used workspace memory.
    usedWorkspaceMemory: pending.usedWorkspaceMemory,
    capability: pending.capability,
  };
}

/**
 * Post the parked row beneath its run's result — only for its own run: a
 * completion for ANOTHER job (the previous run of a re-sent question finishing
 * late, a stale poller event) must leave the row parked, or it lands under a
 * bubble that is still streaming.
 */
export function postPendingActionsRow(pendingActionsRef: PendingActionsRef, jobId?: string): void {
  const pending = pendingActionsRef.current;
  if (!pending) return;
  const owner = jobId ? useExecutionStore.getState().jobOwnerOf(jobId) : null;
  if (!pendingActionsBelongTo(pending, jobId, owner)) return;
  pendingActionsRef.current = null;
  postAssistantMessage(pending.ownerSession, '', pendingActionsRowExtra(pending, jobId));
}
