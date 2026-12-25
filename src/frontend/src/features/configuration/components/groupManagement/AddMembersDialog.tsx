import React from 'react';
import { Avatar, Box, Button, Dialog, DialogActions, DialogTitle, Typography } from '@mui/material';
import { PersonAdd as PersonAddIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';
import { AddMembersFields } from './AddMembersFields';

/** Dialog to add one or more members by email with a shared role. */
export function AddMembersDialog({ state, actions }: TeamspaceScreenProps) {
  const {
    assignUserDialogOpen, setAssignUserDialogOpen, selectedGroup, loading,
    memberEmailsToAdd, invalidMemberEmail,
  } = state;
  const { handleAssignUser } = actions;
  return (
    <Dialog
      open={assignUserDialogOpen}
      onClose={() => setAssignUserDialogOpen(false)}
      maxWidth="md"
      fullWidth
      PaperProps={{
        sx: { borderRadius: 2 }
      }}
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <Avatar sx={{ bgcolor: 'secondary.main' }}>
            <PersonAddIcon />
          </Avatar>
          <Box>
            <Typography variant="h6">Add Members to {selectedGroup?.name}</Typography>
            <Typography variant="body2" color="text.secondary">
              Select multiple team members and set their permissions
            </Typography>
          </Box>
        </Box>
      </DialogTitle>
      <AddMembersFields state={state} />
      <DialogActions sx={{ p: 2.5, gap: 1 }}>
        <Button
          onClick={() => setAssignUserDialogOpen(false)}
          variant="outlined"
          disabled={loading}
        >
          Cancel
        </Button>
        <Button
          onClick={handleAssignUser}
          variant="contained"
          disabled={loading || !memberEmailsToAdd.length || invalidMemberEmail}
          startIcon={loading ? undefined : <PersonAddIcon />}
        >
          {loading ? 'Adding...' : `Add ${memberEmailsToAdd.length} Member${memberEmailsToAdd.length !== 1 ? 's' : ''}`}
        </Button>
      </DialogActions>
    </Dialog>
  );
}
