import React from 'react';
import {
  Typography,
  Box,
  Alert,
  Button,
  CircularProgress,
  Grid,
  IconButton,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
} from '@mui/material';
import CloudIcon from '@mui/icons-material/Cloud';
import CloseIcon from '@mui/icons-material/Close';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import ErrorIcon from '@mui/icons-material/Error';
import { useTranslation } from 'react-i18next';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import type { ConnectionTestResult } from './mcpConfigModel';
import { connectionTestDisabled } from './mcpConfigModel';
import { AdvancedSettings, ServerConnectionFields } from './ServerEditFields';
import { useServerEditDialog } from './useServerEditDialog';

interface ServerEditDialogProps {
  open: boolean;
  onClose: () => void;
  server: MCPServerConfig | null;
  onSave: (server: MCPServerConfig) => void;
  isNew?: boolean;
}

const ServerEditTitle: React.FC<{ isNew: boolean; onClose: () => void }> = ({ isNew, onClose }) => {
  const { t } = useTranslation();
  return (
    <DialogTitle sx={{
      borderBottom: '1px solid',
      borderColor: 'divider',
      p: 3,
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'space-between'
    }}>
      <Box sx={{ display: 'flex', alignItems: 'center' }}>
        <CloudIcon sx={{ mr: 1.5, color: 'primary.main', fontSize: '1.5rem' }} />
        <Typography variant="h5">
          {isNew
            ? t('configuration.mcp.addServer', { defaultValue: 'Add MCP Server' })
            : t('configuration.mcp.editServer', { defaultValue: 'Edit MCP Server' })}
        </Typography>
      </Box>
      <IconButton onClick={onClose}>
        <CloseIcon />
      </IconButton>
    </DialogTitle>
  );
};

const ConnectionTestAlert: React.FC<{ result: ConnectionTestResult }> = ({ result }) => {
  if (!result.tested) return null;
  return (
    <Box sx={{ mt: 2 }}>
      <Alert
        severity={result.success ? 'success' : 'error'}
        icon={result.success ? <CheckCircleIcon /> : <ErrorIcon />}
      >
        {result.message}
      </Alert>
    </Box>
  );
};

interface ServerEditActionsProps {
  testDisabled: boolean;
  testing: boolean;
  onTest: () => void;
  onClose: () => void;
  onSave: () => void;
}

const ServerEditActions: React.FC<ServerEditActionsProps> = ({ testDisabled, testing, onTest, onClose, onSave }) => {
  const { t } = useTranslation();
  return (
    <DialogActions sx={{ p: 3, pt: 1, display: 'flex', justifyContent: 'space-between' }}>
      <Button
        onClick={onTest}
        disabled={testDisabled}
        startIcon={testing ? <CircularProgress size={16} /> : <CloudIcon />}
      >
        {testing
          ? t('configuration.mcp.testingConnection', { defaultValue: 'Testing...' })
          : t('configuration.mcp.testConnection', { defaultValue: 'Test Connection' })
        }
      </Button>
      <Box>
        <Button onClick={onClose} color="inherit" sx={{ mr: 1 }}>
          {t('common.cancel', { defaultValue: 'Cancel' })}
        </Button>
        <Button
          onClick={onSave}
          variant="contained"
          color="primary"
        >
          {t('common.save', { defaultValue: 'Save' })}
        </Button>
      </Box>
    </DialogActions>
  );
};

// Server edit dialog component
export const ServerEditDialog: React.FC<ServerEditDialogProps> = ({
  open,
  onClose,
  server,
  onSave,
  isNew = false
}) => {
  const dialog = useServerEditDialog(server, isNew, onSave, onClose);
  const { editedServer } = dialog;

  if (!editedServer) return null;

  return (
    <Dialog
      open={open}
      onClose={onClose}
      fullWidth
      maxWidth="md"
      PaperProps={{
        sx: {
          borderRadius: 2,
          boxShadow: '0 8px 32px rgba(0,0,0,0.12)'
        }
      }}
    >
      <ServerEditTitle isNew={isNew} onClose={onClose} />
      <DialogContent sx={{ p: 3 }}>
        <Grid container spacing={3} sx={{ mt: 0.5 }}>
          <ServerConnectionFields
            server={editedServer}
            onTextChange={dialog.handleTextChange}
            onSelectChange={dialog.handleSelectChange}
          />
          <AdvancedSettings server={editedServer} onSliderChange={dialog.handleSliderChange} />
        </Grid>

        {/* Connection Test Result */}
        <ConnectionTestAlert result={dialog.connectionTestResult} />
      </DialogContent>
      <ServerEditActions
        testDisabled={connectionTestDisabled(editedServer, dialog.testingConnection)}
        testing={dialog.testingConnection}
        onTest={dialog.handleTestConnection}
        onClose={onClose}
        onSave={dialog.handleSave}
      />
    </Dialog>
  );
};
