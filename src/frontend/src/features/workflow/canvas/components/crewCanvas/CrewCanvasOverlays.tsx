import React from 'react';
import { Alert, Box, Button, Snackbar } from '@mui/material';
import type { CanvasErrorStore } from './hooks/useCanvasErrorGuards';
import type { SuccessNotice } from './hooks/useSuccessNotice';

/** The React Flow error banner, shown while the error store holds an error. */
export const CanvasErrorOverlay: React.FC<{ errorStore: CanvasErrorStore }> = ({ errorStore }) => {
  if (!errorStore.showError) return null;
  return (
    <Box
      sx={{
        position: 'absolute',
        top: '50%',
        left: '50%',
        transform: 'translate(-50%, -50%)',
        backgroundColor: 'rgba(255, 255, 255, 0.9)',
        padding: 2,
        borderRadius: 1,
        maxWidth: '80%',
        textAlign: 'center',
        zIndex: 1000,
        border: '1px solid #f44336',
        color: '#f44336'
      }}
    >
      <div>Error in ReactFlow component: {errorStore.errorMessage}</div>
      <Button onClick={() => errorStore.clearError()}>Dismiss</Button>
    </Box>
  );
};

/** Placeholder shown for the first frames, before React Flow mounts. */
export const CanvasLoading: React.FC<{ isDarkMode: boolean }> = ({ isDarkMode }) => (
  <Box
    sx={{
      display: 'flex',
      justifyContent: 'center',
      alignItems: 'center',
      height: '100%',
      color: isDarkMode ? '#fff' : '#333'
    }}
  >
    Loading...
  </Box>
);

/** Bottom-left success toast for canvas-wide actions. */
export const CanvasSuccessSnackbar: React.FC<{ notice: SuccessNotice }> = ({ notice }) => (
  <Snackbar
    open={notice.showSuccess}
    autoHideDuration={4000}
    onClose={() => notice.setShowSuccess(false)}
    anchorOrigin={{ vertical: 'bottom', horizontal: 'left' }}
  >
    <Alert onClose={() => notice.setShowSuccess(false)} severity="success" sx={{ width: '100%' }}>
      {notice.successMessage}
    </Alert>
  </Snackbar>
);
