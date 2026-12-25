/**
 * Inline tool-approval cards.
 *
 * Chat never shows modal dialogs: an hitl_request for a job owned by a chat
 * session renders as an approval card in that session's conversation (the
 * global ToolApprovalListener skips chat-owned jobs).
 */
import { useEffect } from 'react';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';

/**
 * Keep an undecided approval line BELOW the latest activity row: when a new
 * trace lands for a job with a pending approval message, bump it to the end.
 */
export function bumpPendingApproval(jobId?: string): void {
  if (!jobId) return;
  const sessionStore = useSessionStore.getState();
  const pending = sessionStore.messages.find(
    (m) =>
      m.resultType === 'hitl_approval' &&
      !(m.resultData as { decided?: string } | undefined)?.decided &&
      (m.resultData as { job_id?: string } | undefined)?.job_id === jobId,
  );
  if (pending) sessionStore.moveMessageToEnd(pending.id);
}

/** Post the card for an hitl_request, once per approval id (an SSE replay on reconnect re-sends it). */
export function postApprovalCard(seenApprovals: Set<string>, detail: Record<string, unknown> | undefined): void {
  const jobId = detail?.job_id as string | undefined;
  const approvalId = detail?.approval_id;
  if (!jobId || approvalId === undefined || approvalId === null) return;
  const owner = useExecutionStore.getState().jobOwnerOf(jobId);
  if (!owner) return;
  const key = String(approvalId);
  if (seenApprovals.has(key)) return;
  seenApprovals.add(key);
  useSessionStore.getState().addMessageToTargetSession(owner, 'assistant', '', {
    id: `hitl-${key}`,
    resultType: 'hitl_approval',
    resultData: detail,
  });
}

export function useHitlApprovalCards(seenApprovals: Set<string>): void {
  useEffect(() => {
    const onHitlRequest = (e: Event) =>
      postApprovalCard(seenApprovals, (e as CustomEvent).detail as Record<string, unknown> | undefined);
    window.addEventListener('hitlRequest', onHitlRequest);
    return () => window.removeEventListener('hitlRequest', onHitlRequest);
  }, [seenApprovals]);
}
