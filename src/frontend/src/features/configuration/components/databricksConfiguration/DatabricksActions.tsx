import React from 'react';
import { Box, Alert, Button, Snackbar, CircularProgress } from '@mui/material';
import SaveIcon from '@mui/icons-material/Save';
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline';
import type { DatabricksConfigurationState } from './useDatabricksConfiguration';

/** Check Connection and Save, the connection result, and the save/error Snackbar. */
export const DatabricksActions: React.FC<{ state: DatabricksConfigurationState }> = ({ state }) => {
  const { t, config, loading, checkingConnection, connectionStatus, notification } = state;
  return (
    <>
      <Box sx={{
        display: 'flex',
        justifyContent: 'space-between',
        mt: 2,
        mb: 2
      }}>
        <Button
          variant="outlined"
          startIcon={checkingConnection ? <CircularProgress size={18} /> : null}
          onClick={state.handleCheckConnection}
          disabled={checkingConnection || !config.enabled}
          size="medium"
        >
          {checkingConnection ? t('common.checking') : t('configuration.databricks.checkConnection', { defaultValue: 'Check Connection' })}
        </Button>

        <Button
          variant="contained"
          startIcon={loading ? <CircularProgress size={18} /> : <SaveIcon fontSize="small" />}
          onClick={state.handleSaveConfig}
          disabled={loading}
          size="medium"
        >
          {loading ? t('common.loading') : t('common.save')}
        </Button>
      </Box>

      {connectionStatus && (
        <Alert
          severity={connectionStatus.connected ? "success" : "error"}
          sx={{ mb: 2 }}
          icon={connectionStatus.connected ? <CheckCircleOutlineIcon /> : undefined}
        >
          {connectionStatus.message}
        </Alert>
      )}

      <Snackbar
        open={notification.open}
        autoHideDuration={6000}
        onClose={state.handleCloseNotification}
        anchorOrigin={{ vertical: 'bottom', horizontal: 'center' }}
      >
        <Alert
          onClose={state.handleCloseNotification}
          severity={notification.severity}
          sx={{ width: '100%' }}
        >
          {notification.message}
        </Alert>
      </Snackbar>
    </>
  );
};
