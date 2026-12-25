/** The approve / reject / save-and-approve actions of the HITL approval dialog. */
import { useState } from 'react';
import {
  HITLService,
  type HITLApprovalResponse,
  type HITLRejectionAction,
} from '../../../../api/execution/HITLService';
import { runService } from '../../../../api/execution/ExecutionHistoryService';
import { isUCMVResult, type UCMVResult } from '../../../executions/components/UCMVResultViewer';
import type { GenieSpaceConfig } from '../../../tools/components/configuration/GenieSpaceConfigSelector';

/**
 * If the previous crew output is a UCMV result, persist it to ucmv_yaml_edits
 * BEFORE approving so the UCMV Validator can find it in the next flow step.
 */
const persistUCMVOutput = async (approval: HITLApprovalResponse, editedUCMV: UCMVResult | null) => {
  if (!approval.previous_crew_output) return;
  try {
    const parsed = JSON.parse(approval.previous_crew_output);
    if (isUCMVResult(parsed)) {
      await runService.updateExecutionResult(
        approval.execution_id,
        (editedUCMV ?? parsed) as unknown as Record<string, unknown>
      );
    }
  } catch { /* not UCMV, skip */ }
};

export interface ApprovalActionInputs {
  approval: HITLApprovalResponse | null;
  comment: string;
  rejectionReason: string;
  rejectionAction: HITLRejectionAction;
  rejectReasonOptional: boolean;
  editedUCMV: UCMVResult | null;
  editedGenieConfig: GenieSpaceConfig | null;
  setError: (error: string | null) => void;
  onClose: () => void;
  onActionComplete?: (action: 'approve' | 'reject') => void;
}

export const useApprovalActions = (inputs: ApprovalActionInputs) => {
  const { approval, comment, editedUCMV, editedGenieConfig, setError, onClose, onActionComplete } = inputs;
  const [actionLoading, setActionLoading] = useState(false);

  /** Run one gate decision: spinner on, the steps, then complete-and-close or the error. */
  const decide = async (action: 'approve' | 'reject', steps: () => Promise<void>, failure: string) => {
    setActionLoading(true);
    try {
      await steps();
      onActionComplete?.(action);
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : failure);
    } finally {
      setActionLoading(false);
    }
  };

  // Handle approve action
  const handleApprove = async () => {
    /* v8 ignore next -- defensive: Approve is only shown when approval exists */
    if (!approval) return;
    await decide('approve', async () => {
      await persistUCMVOutput(approval, editedUCMV);
      await HITLService.approveGate(approval.id, {
        comment: comment || undefined,
      });
    }, 'Failed to approve');
  };

  // Handle reject action
  const handleReject = async () => {
    /* v8 ignore next -- defensive: Confirm Rejection is disabled until these hold */
    if (!approval || (!inputs.rejectionReason && !inputs.rejectReasonOptional)) return;
    await decide('reject', async () => {
      await HITLService.rejectGate(approval.id, {
        reason: inputs.rejectionReason || 'Denied',
        action: inputs.rejectionAction,
      });
    }, 'Failed to reject');
  };

  // Handle Save & Approve for edited Genie Space config
  const handleSaveAndApproveGenieConfig = async () => {
    if (!approval || !editedGenieConfig) return;
    await decide('approve', async () => {
      // Save edited Genie config to checkpoint_data.edited_config. The server
      // tags it with this approval, so only THIS gate hands it to the next crew.
      await runService.updateExecutionResult(approval.execution_id, editedGenieConfig as unknown as Record<string, unknown>);
      await HITLService.approveGate(approval.id, {
        comment: comment.trim() || 'Genie Space config reviewed and edited',
      });
    }, 'Failed to save and approve');
  };

  // Handle Save & Approve for edited UCMV output
  const handleSaveAndApproveUCMV = async () => {
    if (!approval || !editedUCMV) return;
    await decide('approve', async () => {
      // Save edited UCMV result to checkpoint_data.ucmv_yaml_edits; this run's
      // Metric View Validator reads it (no other run does).
      await runService.updateExecutionResult(approval.execution_id, editedUCMV as unknown as Record<string, unknown>);
      // Approve the gate
      await HITLService.approveGate(approval.id, {
        comment: comment.trim() || 'UCMV output reviewed and edited via UCMV Viewer',
      });
    }, 'Failed to save and approve');
  };

  return {
    actionLoading, handleApprove, handleReject, handleSaveAndApproveGenieConfig, handleSaveAndApproveUCMV,
  };
};
