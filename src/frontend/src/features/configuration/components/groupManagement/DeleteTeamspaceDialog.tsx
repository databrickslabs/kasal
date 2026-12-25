import React from 'react';
import { Alert, Avatar, Box, Button, Dialog, DialogActions, DialogContent, DialogContentText, DialogTitle, Typography } from '@mui/material';
import { Delete as DeleteIcon, Warning as WarningIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

/** Confirmation before deleting a teamspace. */
export function DeleteTeamspaceDialog({ state, actions }: TeamspaceScreenProps) {
  const { deleteDialogOpen, setDeleteDialogOpen, groupToDelete, loading } = state;
  const { handleDeleteGroup } = actions;
  return (
    <Dialog
      open={deleteDialogOpen}
      onClose={() => setDeleteDialogOpen(false)}
      maxWidth="sm"
      fullWidth
      PaperProps={{
        sx: { borderRadius: 2 }
      }}
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <Avatar sx={{ bgcolor: 'error.main' }}>
            <WarningIcon />
          </Avatar>
          <Box>
            <Typography variant="h6">Delete Group</Typography>
            <Typography variant="body2" color="text.secondary">
              This action cannot be undone
            </Typography>
          </Box>
        </Box>
      </DialogTitle>
      <DialogContent>
        <Alert severity="warning" sx={{ mb: 2 }}>
          <Typography variant="body2">
            <strong>Warning:</strong> Deleting this group will permanently remove all associated data and user access.
          </Typography>
        </Alert>
        <DialogContentText>
          Are you sure you want to delete the group <strong>&ldquo;{groupToDelete?.name}&rdquo;</strong>?
          {groupToDelete?.user_count && groupToDelete.user_count > 0 && (
            <>
              <br /><br />
              This group currently has <strong>{groupToDelete.user_count} user(s)</strong> assigned to it.
            </>
          )}
        </DialogContentText>
      </DialogContent>
      <DialogActions sx={{ p: 2.5, gap: 1 }}>
        <Button
          onClick={() => setDeleteDialogOpen(false)}
          variant="outlined"
          disabled={loading}
        >
          Cancel
        </Button>
        <Button
          onClick={handleDeleteGroup}
          variant="contained"
          color="error"
          disabled={loading}
          startIcon={loading ? undefined : <DeleteIcon />}
        >
          {loading ? 'Deleting...' : 'Delete Group'}
        </Button>
      </DialogActions>
    </Dialog>
  );
}
