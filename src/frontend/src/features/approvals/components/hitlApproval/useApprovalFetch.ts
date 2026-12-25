/** Fetching the pending HITL approval for an execution, with its output lazy-loaded. */
import React, { useCallback, useRef, useState } from 'react';
import { HITLService, type HITLApprovalResponse } from '../../../../api/execution/HITLService';
import { selectPendingApproval } from './hitlApprovalUtils';

type SetApproval = React.Dispatch<React.SetStateAction<HITLApprovalResponse | null>>;

/**
 * Lazy-load the full previous_crew_output on demand (it can be ~1 MB and would
 * make the gate slow to open if shipped in the status response).
 */
const loadFullOutput = (
  pending: HITLApprovalResponse,
  setApproval: SetApproval,
  setOutputLoading: (loading: boolean) => void,
) => {
  setOutputLoading(true);
  // 'ui' projection strips downstream-handoff arrays (~390 KB) the gate
  // doesn't render — the flow still injects the full blob downstream.
  HITLService.getApproval(pending.id, 'ui')
    .then((full) => {
      setApproval((prev) =>
        prev && prev.id === full.id
          ? { ...prev, previous_crew_output: full.previous_crew_output }
          : prev
      );

    })
    .catch(() => { /* leave output empty; gate still actionable */ })
    .finally(() => setOutputLoading(false));
};

interface ApprovalFetchOptions {
  executionId: string;
  approvalId?: number;
  onClose: () => void;
  onResolved?: () => void;
}

export const useApprovalFetch = ({ executionId, approvalId, onClose, onResolved }: ApprovalFetchOptions) => {
  const [approval, setApproval] = useState<HITLApprovalResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  // The status endpoint omits the (potentially ~1 MB) previous_crew_output; we
  // lazy-load it via getApproval(id) so the gate opens instantly.
  const [outputLoading, setOutputLoading] = useState(false);

  // Latest "gate already decided" handler, read without re-creating fetchApproval.
  const resolvedHandlerRef = useRef<() => void>(() => { /* replaced below */ });
  resolvedHandlerRef.current = onResolved ?? onClose;

  // Fetch approval for the execution
  const fetchApproval = useCallback(async () => {
    if (!executionId) return;

    setLoading(true);
    setError(null);

    try {
      const status = await HITLService.getExecutionHITLStatus(executionId);
      const pending = selectPendingApproval(status, approvalId);
      if (pending) {
        // Render the gate shell immediately (status omits the heavy output).
        setApproval(pending);
        if (pending.has_previous_crew_output && !pending.previous_crew_output) {
          loadFullOutput(pending, setApproval, setOutputLoading);
        }
      } else {
        // Already decided. This is the normal outcome after approving (and
        // after a stale badge click), NOT an error — dismiss instead of
        // showing a red panel the user has to escape from.
        setApproval(null);
        setError(null);
        resolvedHandlerRef.current();
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to fetch approval');
    } finally {
      setLoading(false);
    }
    // Deliberately keyed on executionId alone: parents pass inline arrows for
    // onClose, so putting the handlers in here would give fetchApproval a new
    // identity every render and the "fetch on open" effect would re-fire in a
    // loop. The ref above always holds the latest handler.
  }, [executionId, approvalId]);

  return { approval, loading, error, setError, outputLoading, fetchApproval };
};
