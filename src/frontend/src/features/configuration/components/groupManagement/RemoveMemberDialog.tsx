import React from 'react';
import { Alert, Avatar, Box, Button, Dialog, DialogActions, DialogContent, DialogContentText, DialogTitle, Typography } from '@mui/material';
import { Person as PersonIcon, Warning as WarningIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

/** Confirmation before removing a member from the selected teamspace. */
export function RemoveMemberDialog({ state, actions }: TeamspaceScreenProps) {
  const { removeUserDialogOpen, setRemoveUserDialogOpen, userToRemove, selectedGroup, loading } = state;
  const { handleRemoveUser } = actions;
  return (
    <Dialog
      open={removeUserDialogOpen}
      onClose={() => setRemoveUserDialogOpen(false)}
      maxWidth="sm"
      fullWidth
      PaperProps={{
        sx: { borderRadius: 2 }
      }}
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <Avatar sx={{ bgcolor: 'warning.main' }}>
            <WarningIcon />
          </Avatar>
          <Box>
            <Typography variant="h6">Remove User from Group</Typography>
            <Typography variant="body2" color="text.secondary">
              This will revoke the user&apos;s access to this group
            </Typography>
          </Box>
        </Box>
      </DialogTitle>
      <DialogContent>
        <Alert severity="warning" sx={{ mb: 2 }}>
          <Typography variant="body2">
            <strong>Warning:</strong> Removing this user will immediately revoke their access to all data and workflows in this group.
          </Typography>
        </Alert>
        <DialogContentText>
          Are you sure you want to remove <strong>{userToRemove?.email}</strong> from the group <strong>&ldquo;{selectedGroup?.name}&rdquo;</strong>?
          <br /><br />
          They will no longer be able to access any data or workflows within this group.
        </DialogContentText>
      </DialogContent>
      <DialogActions sx={{ p: 2.5, gap: 1 }}>
        <Button
          onClick={() => setRemoveUserDialogOpen(false)}
          variant="outlined"
          disabled={loading}
        >
          Cancel
        </Button>
        <Button
          onClick={handleRemoveUser}
          variant="contained"
          color="warning"
          disabled={loading}
          startIcon={loading ? undefined : <PersonIcon />}
        >
          {loading ? 'Removing...' : 'Remove User'}
        </Button>
      </DialogActions>
    </Dialog>
  );
}
