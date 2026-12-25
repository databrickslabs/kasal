import React from 'react';
import { Avatar, Box, LinearProgress, Typography, CircularProgress } from '@mui/material';
import { Lock as LockIcon } from '@mui/icons-material';

/** Shown while the permission check is still running. */
export function PermissionsCheckingView() {
  return (
    <Box sx={{ p: 3, textAlign: 'center' }}>
      <LinearProgress sx={{ mb: 2 }} />
      <Typography color="text.secondary">Checking permissions...</Typography>
    </Box>
  );
}

/** Shown while the first teamspace load is in flight. */
export function TeamspaceLoadingView() {
  return (
    <Box sx={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: 200 }}>
      <CircularProgress />
      <Typography variant="body2" sx={{ ml: 2 }}>
        Loading teamspace management...
      </Typography>
    </Box>
  );
}

/** Shown to anyone who is neither a system admin nor a workspace admin. */
export function AccessDeniedView() {
  return (
    <Box sx={{ p: 3, textAlign: 'center' }}>
      <Avatar sx={{ bgcolor: 'error.light', mx: 'auto', mb: 2, width: 60, height: 60 }}>
        <LockIcon fontSize="large" />
      </Avatar>
      <Typography variant="h6" gutterBottom>Access Denied</Typography>
      <Typography variant="body2" color="text.secondary">
        You do not have permission to manage teamspaces.
      </Typography>
      <Typography variant="body2" color="text.secondary" sx={{ mt: 1 }}>
        Only administrators can manage teamspaces and team members.
      </Typography>
    </Box>
  );
}
