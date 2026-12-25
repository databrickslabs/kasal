import React from 'react';
import { Box, Button, CircularProgress } from '@mui/material';
import {
  Cancel as RejectIcon,
  CheckCircle as ApproveIcon,
  Refresh as RefreshIcon,
} from '@mui/icons-material';
import SaveIcon from '@mui/icons-material/Save';
import type { HITLApprovalViewModel } from './useHITLApprovalDialog';

interface PrimaryAction {
  label: string;
  icon: React.ReactNode;
  onClick: () => void;
}

/** Save the edited UCMV output, save the edited Genie config, or plain approve. */
const primaryActionOf = (vm: HITLApprovalViewModel): PrimaryAction => {
  if (vm.editedUCMV) {
    return { label: 'Save & Approve', icon: <SaveIcon />, onClick: vm.handleSaveAndApproveUCMV };
  }
  if (vm.editedGenieConfig) {
    return { label: 'Save Config & Approve', icon: <SaveIcon />, onClick: vm.handleSaveAndApproveGenieConfig };
  }
  return { label: 'Approve', icon: <ApproveIcon />, onClick: vm.handleApprove };
};

const RejectStepActions: React.FC<{ vm: HITLApprovalViewModel }> = ({ vm }) => (
  <>
    <Button onClick={() => vm.setActionType(null)} disabled={vm.actionLoading}>
      Back
    </Button>
    <Button
      variant="contained"
      color="error"
      onClick={vm.handleReject}
      disabled={vm.actionLoading || (!vm.rejectionReason && !vm.rejectReasonOptional)}
      startIcon={vm.actionLoading ? <CircularProgress size={16} /> : <RejectIcon />}
    >
      Confirm Rejection
    </Button>
  </>
);

/** Default: one row, one obvious primary action. */
const DecisionActions: React.FC<{ vm: HITLApprovalViewModel; expired: boolean | undefined }> = ({ vm, expired }) => {
  const primary = primaryActionOf(vm);
  return (
    <>
      <Button onClick={vm.onClose} color="inherit">
        Cancel
      </Button>
      <Box flexGrow={1} />
      <Button
        variant="outlined"
        color="error"
        startIcon={<RejectIcon />}
        onClick={() => vm.setActionType('reject')}
        disabled={vm.actionLoading || expired}
      >
        Reject
      </Button>
      <Button
        variant="contained"
        color="success"
        startIcon={vm.actionLoading ? <CircularProgress size={16} /> : primary.icon}
        onClick={primary.onClick}
        disabled={vm.approvalDisabled}
      >
        {primary.label}
      </Button>
    </>
  );
};

/** The dialog's action row for its current state. */
const ApprovalActions: React.FC<{ vm: HITLApprovalViewModel }> = ({ vm }) => {
  if (vm.loading || (!vm.approval && !vm.error)) {
    return (
      <Button onClick={vm.onClose}>Close</Button>
    );
  }

  if (!vm.approval) {
    return (
      <>
        <Button startIcon={<RefreshIcon />} onClick={vm.fetchApproval}>
          Refresh
        </Button>
        <Button onClick={vm.onClose}>Close</Button>
      </>
    );
  }

  if (vm.actionType === 'reject') {
    return <RejectStepActions vm={vm} />;
  }

  return <DecisionActions vm={vm} expired={vm.approval.is_expired} />;
};

export default ApprovalActions;
