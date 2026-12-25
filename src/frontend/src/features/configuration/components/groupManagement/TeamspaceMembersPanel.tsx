import React from 'react';
import { Box, Button, Card, CardHeader, Divider, Typography } from '@mui/material';
import { Person as PersonIcon, PersonAdd as PersonAddIcon, Workspaces as WorkspacesIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';
import { TeamspaceMembersBody } from './TeamspaceMembersBody';

/** Right-hand panel: members of the selected teamspace, or a prompt to pick one. */
export function TeamspaceMembersPanel({ state, actions }: TeamspaceScreenProps) {
  const { selectedGroup, loading, setAssignUserDialogOpen } = state;
  return (
    <Card sx={{ height: 'fit-content', position: 'sticky', top: 16 }}>
      <CardHeader
        title={
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, minWidth: 0 }}>
            <PersonIcon />
            <Typography variant="h6" noWrap sx={{ minWidth: 0 }}>
              {selectedGroup ? `${selectedGroup.name} Members` : 'Select a Teamspace'}
            </Typography>
          </Box>
        }
        sx={{ '& .MuiCardHeader-content': { minWidth: 0 } }}
        action={
          selectedGroup && (
            <Button
              variant="contained"
              size="small"
              startIcon={<PersonAddIcon />}
              onClick={() => setAssignUserDialogOpen(true)}
              disabled={loading}
            >
              Add User
            </Button>
          )
        }
      />
      <Divider />

      {selectedGroup ? (
        <TeamspaceMembersBody group={selectedGroup} state={state} actions={actions} />
      ) : (
        <Box sx={{ textAlign: 'center', py: 6 }}>
          <WorkspacesIcon sx={{ fontSize: 64, color: 'text.secondary', mb: 2 }} />
          <Typography variant="h6" color="text.secondary" gutterBottom>
            Select a Teamspace
          </Typography>
          <Typography variant="body2" color="text.secondary">
            Click on a teamspace to view and manage team members
          </Typography>
        </Box>
      )}
    </Card>
  );
}
