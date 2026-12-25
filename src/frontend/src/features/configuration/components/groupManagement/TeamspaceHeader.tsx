import React from 'react';
import { Avatar, Box, Fab, LinearProgress, Typography, Zoom } from '@mui/material';
import { Add as AddIcon, Workspaces as WorkspacesIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

export function TeamspaceHeader({ state, actions }: TeamspaceScreenProps) {
  const { groups, totalUsers, loading } = state;
  const { openCreateDialog } = actions;
  return (
    <Box sx={{ mb: 4 }}>
      <Box sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', mb: 2 }}>
        <Box sx={{ display: 'flex', alignItems: 'center' }}>
          <Avatar sx={{ bgcolor: 'primary.main', mr: 2 }}>
            <WorkspacesIcon />
          </Avatar>
          <Box>
            <Typography variant="h5" fontWeight="600" color="text.primary">
              Teamspaces
            </Typography>
            <Typography variant="body2" color="text.secondary">
              Create teamspaces for collaboration • {groups.length} teamspaces • {totalUsers} members
            </Typography>
          </Box>
        </Box>
        <Zoom in={!loading}>
          <Fab
            color="primary"
            aria-label="Create teamspace"
            size="medium"
            onClick={openCreateDialog}
            disabled={loading}
            sx={{ boxShadow: 3 }}
          >
            <AddIcon />
          </Fab>
        </Zoom>
      </Box>

      {loading && <LinearProgress sx={{ mb: 2 }} />}
    </Box>
  );
}
