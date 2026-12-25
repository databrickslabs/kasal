import React from 'react';
import {
  Alert,
  Box,
  Button,
  CircularProgress,
  FormControl,
  InputLabel,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import { HITLRejectionAction } from '../../../../api/execution/HITLService';
import ApprovalDetails from './ApprovalDetails';
import type { HITLApprovalViewModel } from './useHITLApprovalDialog';

const LoadingApproval: React.FC = () => (
  <Box display="flex" justifyContent="center" alignItems="center" p={4}>
    <CircularProgress size={32} />
    <Typography variant="body2" sx={{ ml: 2 }}>
      Loading approval details...
    </Typography>
  </Box>
);

/** The reject step: a reason (optional for tool calls) and reject-vs-retry. */
const RejectForm: React.FC<{ vm: HITLApprovalViewModel }> = ({ vm }) => (
  <Box>
    <Typography variant="body1" gutterBottom>
      {vm.rejectReasonOptional
        ? 'Optionally add a reason for rejection.'
        : 'Please provide a reason for rejection.'}
    </Typography>
    <TextField
      label="Rejection Reason"
      fullWidth
      required={!vm.rejectReasonOptional}
      multiline
      rows={3}
      value={vm.rejectionReason}
      onChange={(e) => vm.setRejectionReason(e.target.value)}
      placeholder="Enter reason for rejection..."
      sx={{ mt: 2, mb: 2 }}
    />
    <FormControl fullWidth>
      <InputLabel>Action</InputLabel>
      <Select
        value={vm.rejectionAction}
        label="Action"
        onChange={(e) => vm.setRejectionAction(e.target.value as HITLRejectionAction)}
      >
        <MenuItem value={HITLRejectionAction.REJECT}>
          Reject - Fail the flow execution
        </MenuItem>
        <MenuItem value={HITLRejectionAction.RETRY}>
          Retry - Re-run the previous crew
        </MenuItem>
      </Select>
    </FormControl>
    {vm.error && (
      <Alert severity="error" sx={{ mt: 2 }}>
        {vm.error}
      </Alert>
    )}
  </Box>
);

/** The dialog body: loading, a fetch error, the reject step, or the approval's details. */
const ApprovalContent: React.FC<{ vm: HITLApprovalViewModel }> = ({ vm }) => {
  if (vm.loading) {
    return <LoadingApproval />;
  }

  if (vm.error && !vm.approval) {
    return (
      <Alert
        severity="error"
        action={
          <Button color="inherit" size="small" onClick={vm.fetchApproval}>
            Retry
          </Button>
        }
      >
        {vm.error}
      </Alert>
    );
  }

  /* v8 ignore start -- defensive only: when there is no pending approval,
     fetchApproval also sets `error`, so the `error && !approval` branch above
     always renders first; this fallback is therefore unreachable in practice. */
  if (!vm.approval) {
    return (
      <Alert severity="info">
        No pending approval found for this execution.
      </Alert>
    );
  }
  /* v8 ignore stop */

  // NOTE: approving is deliberately ONE step. It used to open a second
  // "Approve Gate" dialog whose only job was to collect an optional comment,
  // so the common case — read the request, approve — cost two clicks and a
  // context switch. The comment now sits inline below (see the main view) and
  // Approve commits immediately. Rejecting KEEPS its second step: it is the
  // destructive branch, needs a reason, and offers reject-vs-retry.
  if (vm.actionType === 'reject') {
    return <RejectForm vm={vm} />;
  }

  // Default: show approval details
  return <ApprovalDetails vm={vm} approval={vm.approval} />;
};

export default ApprovalContent;
