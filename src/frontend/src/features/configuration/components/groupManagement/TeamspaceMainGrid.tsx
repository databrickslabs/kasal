import React from 'react';
import { Grid } from '@mui/material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';
import { TeamspaceListPanel } from './TeamspaceListPanel';
import { TeamspaceMembersPanel } from './TeamspaceMembersPanel';

export function TeamspaceMainGrid({ state, actions }: TeamspaceScreenProps) {
  return (
    <Grid container spacing={3}>
      {/* Workspaces List */}
      <Grid item xs={12} lg={7}>
        <TeamspaceListPanel state={state} actions={actions} />
      </Grid>

      {/* Group Users Panel */}
      <Grid item xs={12} lg={5}>
        <TeamspaceMembersPanel state={state} actions={actions} />
      </Grid>
    </Grid>
  );
}
