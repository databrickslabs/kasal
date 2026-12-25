import React from 'react';
import { Alert, Snackbar } from '@mui/material';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

/** Transient toast for the outcome of the last action. */
export function TeamspaceNotificationSnackbar({ state }: Pick<TeamspaceScreenProps, 'state'>) {
  const { notification, setNotification } = state;
  return (
    <Snackbar
      open={notification.open}
      autoHideDuration={6000}
      onClose={() => setNotification({ ...notification, open: false })}
    >
      <Alert
        onClose={() => setNotification({ ...notification, open: false })}
        severity={notification.severity}
        sx={{ width: '100%' }}
      >
        {notification.message}
      </Alert>
    </Snackbar>
  );
}
