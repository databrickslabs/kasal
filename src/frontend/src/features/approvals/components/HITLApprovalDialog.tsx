/**
 * HITL Approval Dialog Component
 *
 * A dialog that appears when clicking on an "Awaiting Approval" status badge.
 * Allows users to quickly approve or reject a pending HITL gate.
 */

import React from 'react';
import {
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Typography,
  Box,
  IconButton,
} from '@mui/material';
import {
  Close as CloseIcon,
  PanTool as ApprovalIcon,
} from '@mui/icons-material';
import ApprovalActions from './hitlApproval/ApprovalActions';
import ApprovalContent from './hitlApproval/ApprovalContent';
import { useHITLApprovalDialog } from './hitlApproval/useHITLApprovalDialog';

interface HITLApprovalDialogProps {
  /** Whether the dialog is open */
  open: boolean;
  embedded?: boolean;
  approvalId?: number;
  /** The execution ID to fetch approval for */
  executionId: string;
  /** Callback when dialog is closed */
  onClose: () => void;
  /** Callback when an approval action is completed */
  onActionComplete?: (action: 'approve' | 'reject') => void;
  /**
   * Called when the gate turns out to be already decided (nothing pending).
   * Defaults to closing the dialog: a resolved gate is the SUCCESS case — the
   * decision was made and the run moved on — so trapping the user behind a red
   * error panel is wrong. Parents that track gate state can use this to refresh.
   */
  onResolved?: () => void;
}

const embeddedSx = {
  height: '100%', width: '100%', minHeight: 0, display: 'flex', flexDirection: 'column', color: 'text.primary', bgcolor: 'transparent',
  '& .MuiButton-root': { textTransform: 'none', borderRadius: '12px', color: 'text.primary', borderColor: 'divider', boxShadow: 'none' },
  '& .MuiButton-contained': { bgcolor: 'action.selected', '&:hover': { bgcolor: 'action.hover' } },
};

/** The dialog's content and actions laid out inline (inside a panel), without the Dialog chrome. */
const EmbeddedApproval: React.FC<{ content: React.ReactNode; actions: React.ReactNode }> = ({ content, actions }) => (
  <Box sx={embeddedSx}>
    <Box sx={{ flex: 1, minHeight: 0, overflow: 'auto', p: 2.5 }}>{content}</Box>
    <Box sx={{ display: 'flex', justifyContent: 'flex-end', flexWrap: 'wrap', gap: 1, p: 2, pr: 7, pb: { xs: 8, sm: 2 }, flexShrink: 0 }}>{actions}</Box>
  </Box>
);

const ApprovalDialogTitle: React.FC<{ rejecting: boolean; onClose: () => void }> = ({ rejecting, onClose }) => (
  <DialogTitle
    sx={{
      display: 'flex',
      justifyContent: 'space-between',
      alignItems: 'center',
      gap: 1,
      py: 1.5,
    }}
  >
    <Box display="flex" alignItems="center" gap={1.25} minWidth={0}>
      <ApprovalIcon color={rejecting ? 'error' : 'warning'} />
      <Typography variant="h6" component="span" noWrap sx={{ fontWeight: 600 }}>
        {rejecting ? 'Reject Gate' : 'Human Approval Required'}
      </Typography>
    </Box>
    <IconButton size="small" onClick={onClose} aria-label="Close dialog">
      <CloseIcon />
    </IconButton>
  </DialogTitle>
);

const HITLApprovalDialog: React.FC<HITLApprovalDialogProps> = ({ embedded = false, ...options }) => {
  const vm = useHITLApprovalDialog(options);
  const content = <ApprovalContent vm={vm} />;
  const actions = <ApprovalActions vm={vm} />;

  if (embedded) return <EmbeddedApproval content={content} actions={actions} />;

  return (
    <Dialog
      open={options.open}
      onClose={options.onClose}
      maxWidth={vm.hasUCMVOutput ? 'lg' : 'sm'}
      fullWidth
      PaperProps={{
        sx: { minHeight: 300 },
      }}
    >
      <ApprovalDialogTitle rejecting={vm.actionType === 'reject'} onClose={options.onClose} />
      <DialogContent dividers>
        {content}
      </DialogContent>
      <DialogActions>
        {actions}
      </DialogActions>
    </Dialog>
  );
};

export default HITLApprovalDialog;
