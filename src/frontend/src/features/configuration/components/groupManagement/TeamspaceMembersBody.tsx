import React from 'react';
import { Box, Button, Divider, List, Typography } from '@mui/material';
import { Person as PersonIcon, PersonAdd as PersonAddIcon } from '@mui/icons-material';
import type { Group } from '../../../../api/groups/GroupService';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';
import { TeamspaceMemberRow } from './TeamspaceMemberRow';

/** Group summary plus the member list (or the empty state) for the selected teamspace. */
export function TeamspaceMembersBody({ group, state, actions }: TeamspaceScreenProps & { group: Group }) {
  const { groupUsers, setAssignUserDialogOpen } = state;
  return (
    <Box>
      {/* Group Info */}
      <Box sx={{ p: 2, bgcolor: 'grey.50' }}>
        <Typography variant="subtitle2" color="primary" gutterBottom>
          Group Information
        </Typography>
        <Typography variant="body2" color="text.secondary">
          <strong>Total Users:</strong> {group.user_count || 0}
        </Typography>
      </Box>

      {/* Users List */}
      <List>
        {groupUsers.length === 0 ? (
          <Box sx={{ textAlign: 'center', py: 4 }}>
            <PersonIcon sx={{ fontSize: 48, color: 'text.secondary', mb: 1 }} />
            <Typography variant="body2" color="text.secondary" gutterBottom>
              No users in this group yet
            </Typography>
            <Button
              variant="outlined"
              size="small"
              startIcon={<PersonAddIcon />}
              onClick={() => setAssignUserDialogOpen(true)}
            >
              Add First User
            </Button>
          </Box>
        ) : (
          groupUsers.map((user, index) => (
            <React.Fragment key={user.id}>
              <TeamspaceMemberRow user={user} state={state} actions={actions} />
              {index < groupUsers.length - 1 && <Divider variant="inset" component="li" />}
            </React.Fragment>
          ))
        )}
      </List>
    </Box>
  );
}
