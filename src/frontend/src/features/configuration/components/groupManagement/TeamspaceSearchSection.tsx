import React from 'react';
import { Alert, Card, CardContent, Grid, TextField, Typography } from '@mui/material';
import { Search as SearchIcon, Security as SecurityIcon } from '@mui/icons-material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

export function TeamspaceSearchSection({ state }: Pick<TeamspaceScreenProps, 'state'>) {
  const { searchTerm, setSearchTerm } = state;
  return (
    <>
      <Card sx={{ mb: 3 }}>
        <CardContent>
          <Grid container spacing={2} alignItems="center">
            <Grid item xs={12} md={6}>
              <TextField
                fullWidth
                size="small"
                placeholder="Search teamspaces by name..."
                value={searchTerm}
                onChange={(e) => setSearchTerm(e.target.value)}
                InputProps={{
                  startAdornment: <SearchIcon sx={{ mr: 1, color: 'text.secondary' }} />,
                }}
              />
            </Grid>
            <Grid item xs={12} md={6}>
              {/* View mode buttons removed - always show workspaces */}
            </Grid>
          </Grid>
        </CardContent>
      </Card>

      {/* Info Alert */}
      <Alert
        severity="info"
        icon={<SecurityIcon />}
        sx={{ mb: 3, borderRadius: 2 }}
      >
        <Typography variant="body2">
          <strong>Secure Teamspaces:</strong> Each teamspace provides isolated data and workflows.
          Users can belong to multiple teamspaces and switch between them easily.
        </Typography>
      </Alert>
    </>
  );
}
