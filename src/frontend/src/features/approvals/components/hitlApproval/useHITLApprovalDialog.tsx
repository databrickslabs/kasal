/** Everything the HITL approval dialog renders from: the approval, the form, the actions. */
import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { HITLRejectionAction, type HITLApprovalResponse } from '../../../../api/execution/HITLService';
import BIArtifactsView from '../../../executions/components/BIArtifactsView';
import { isUCMVResult, type UCMVResult } from '../../../executions/components/UCMVResultViewer';
import type { GenieSpaceConfig } from '../../../tools/components/configuration/GenieSpaceConfigSelector';
import { downloadExtractedConfigJson } from './hitlDownloads';
import { parsePreviousOutput } from './hitlApprovalUtils';
import PreviousOutputBody from './PreviousOutputBody';
import { useApprovalActions } from './useApprovalActions';
import { useApprovalFetch } from './useApprovalFetch';

export interface HITLApprovalDialogOptions {
  open: boolean;
  approvalId?: number;
  executionId: string;
  onClose: () => void;
  onActionComplete?: (action: 'approve' | 'reject') => void;
  onResolved?: () => void;
}

/** The reject step's fields, the inline comment and the edit drafts. */
const useApprovalForm = () => {
  // Only 'reject' has a second step now — approving commits on the first click,
  // so there is deliberately no 'approve' member to fall back into.
  const [actionType, setActionType] = useState<'reject' | null>(null);
  const [comment, setComment] = useState('');
  const [rejectionReason, setRejectionReason] = useState('');
  const [rejectionAction, setRejectionAction] = useState<HITLRejectionAction>(
    HITLRejectionAction.REJECT
  );
  const [outputFullScreen, setOutputFullScreen] = useState(false);

  // UCMV edit state
  const [editedUCMV, setEditedUCMV] = useState<UCMVResult | null>(null);
  const [editedGenieConfig, setEditedGenieConfig] = useState<GenieSpaceConfig | null>(null);

  // Reset form state
  const resetForm = useCallback(() => {
    setActionType(null);
    setComment('');
    setRejectionReason('');
    setRejectionAction(HITLRejectionAction.REJECT);
    setEditedUCMV(null);
  }, []);

  return {
    actionType, setActionType, comment, setComment, rejectionReason, setRejectionReason,
    rejectionAction, setRejectionAction, outputFullScreen, setOutputFullScreen,
    editedUCMV, setEditedUCMV, editedGenieConfig, setEditedGenieConfig, resetForm,
  };
};

type ApprovalForm = ReturnType<typeof useApprovalForm>;

/** The parsed previous output and the memoized panels rendered from it. */
const usePreviousOutput = (approval: HITLApprovalResponse | null, executionId: string, form: ApprovalForm) => {
  const { editedUCMV, editedGenieConfig, setEditedUCMV, setEditedGenieConfig } = form;

  // Parse the (potentially ~1 MB) previous_crew_output ONCE per output change.
  // This used to be JSON.parse'd inline several times inside renderContent, which
  // re-runs on every keystroke in the comment / rejection-reason fields — so each
  // character reparsed a ~1 MB blob multiple times AND re-rendered the heavy
  // UCMVResultViewer, making the fields unusable to type in. Memoized on the raw
  // string, keystrokes no longer touch it.
  const rawOutput = approval?.previous_crew_output;
  const parsedPreviousOutput = useMemo(() => parsePreviousOutput(rawOutput), [rawOutput]);

  // Memoized on executionId so typing in the comment / reason field does NOT
  // re-render this heavy fetch-backed panel (UCMV/config viewers) on every
  // keystroke — that made the comment box laggy.
  const biArtifactsNode = useMemo(
    () => (executionId ? <BIArtifactsView jobId={executionId} /> : null),
    [executionId],
  );

  const onDownloadExtracted = useCallback(async () => {
    if (!approval) return;
    await downloadExtractedConfigJson(approval.id);
  }, [approval]);

  // The rendered "Previous Crew Output" body, memoized so typing a comment does
  // NOT re-render the UCMVResultViewer / Genie config editor beneath it. Depends
  // only on the parsed output and the edit drafts — never on comment/reason.
  const previousOutputContent = useMemo<React.ReactNode>(() => (
    <PreviousOutputBody
      parsed={parsedPreviousOutput}
      rawOutput={rawOutput ?? ''}
      editedUCMV={editedUCMV}
      onUCMVChange={setEditedUCMV}
      editedGenieConfig={editedGenieConfig}
      onGenieConfigChange={setEditedGenieConfig}
      onDownloadExtracted={onDownloadExtracted}
    />
  ), [parsedPreviousOutput, editedUCMV, editedGenieConfig, rawOutput, onDownloadExtracted, setEditedUCMV, setEditedGenieConfig]);

  // Detect UCMV output to size dialog appropriately
  const hasUCMVOutput = useMemo(
    () => (parsedPreviousOutput ? isUCMVResult(parsedPreviousOutput) : false),
    [parsedPreviousOutput],
  );

  return { parsedPreviousOutput, biArtifactsNode, previousOutputContent, hasUCMVOutput };
};

export const useHITLApprovalDialog = (options: HITLApprovalDialogOptions) => {
  const { open, executionId, onClose } = options;
  const navigate = useNavigate();
  const fetched = useApprovalFetch(options);
  const { approval, fetchApproval } = fetched;
  const form = useApprovalForm();
  const { resetForm } = form;
  const previousOutput = usePreviousOutput(approval, executionId, form);

  // Tool-call gates: denying just lets the agent continue without the tool, so
  // a reason is optional context. For task_review (and flow gates) the reason
  // feeds back to the agent as the retry prompt, so it stays required.
  const requiresComment = approval?.gate_config?.require_comment === true;
  const rejectReasonOptional =
    (approval?.gate_config as { kind?: string } | undefined)?.kind === 'tool_call';

  const actions = useApprovalActions({ ...form, approval, rejectReasonOptional, setError: fetched.setError, onClose, onActionComplete: options.onActionComplete });
  const approvalDisabled = actions.actionLoading || fetched.outputLoading || approval?.is_expired || (requiresComment && !form.comment.trim());

  // Fetch on open
  useEffect(() => {
    if (open && executionId) {
      fetchApproval();
      resetForm();
    }
  }, [open, executionId, fetchApproval, resetForm]);

  return {
    ...fetched, ...form, ...actions, ...previousOutput, onClose, navigate,
    requiresComment, rejectReasonOptional, approvalDisabled,
  };
};

export type HITLApprovalViewModel = ReturnType<typeof useHITLApprovalDialog>;
