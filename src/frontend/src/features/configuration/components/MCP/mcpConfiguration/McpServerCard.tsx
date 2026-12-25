import React from 'react';
import {
  Typography,
  Box,
  Switch,
  FormControlLabel,
  IconButton,
  Paper,
  Chip,
} from '@mui/material';
import EditIcon from '@mui/icons-material/Edit';
import DeleteIcon from '@mui/icons-material/Delete';
import { useTranslation } from 'react-i18next';

import type { MCPServerConfig } from '../../../../../types/config/mcp';

export interface McpServerHandlers {
  onToggle: (server: MCPServerConfig) => (_event: React.ChangeEvent<HTMLInputElement>) => Promise<void>;
  onEdit: (server: MCPServerConfig) => void;
  onDelete: (serverId: string) => void;
}

interface McpServerCardProps extends McpServerHandlers {
  server: MCPServerConfig;
  isSystem: boolean;
}

/** The switch's caption: availability in the system view, on/off per workspace otherwise. */
const ServerStatusText: React.FC<{ isSystem: boolean; enabled: boolean }> = ({ isSystem, enabled }) => {
  const { t } = useTranslation();
  return (
    <>
      {isSystem
        ? (enabled
            ? t('configuration.mcp.available', { defaultValue: 'Available' })
            : t('configuration.mcp.unavailable', { defaultValue: 'Unavailable' }))
        : (enabled
            ? t('common.enabled', { defaultValue: 'Enabled' })
            : t('common.disabled', { defaultValue: 'Disabled' }))}
    </>
  );
};

const ServerTitle: React.FC<{ server: MCPServerConfig; isInheritedGlobal: boolean }> = ({
  server,
  isInheritedGlobal,
}) => {
  const { t } = useTranslation();
  return (
    <Box sx={{ display: 'flex', flexDirection: 'column' }}>
      <Box sx={{ display: 'flex', alignItems: 'center', mb: 0.5 }}>
        <Typography variant="subtitle1" fontWeight="medium">
          {server.name}
        </Typography>
        <Chip
          label="STREAMABLE"
          size="small"
          color="secondary"
          variant="outlined"
          sx={{ ml: 1.5, fontSize: '0.7rem', height: 20 }}
        />
        {isInheritedGlobal && (
          <Chip
            label={t('configuration.mcp.globalChip', { defaultValue: 'Global' })}
            size="small"
            color="primary"
            variant="outlined"
            sx={{ ml: 1, fontSize: '0.7rem', height: 20 }}
          />
        )}
      </Box>
      <Typography variant="body2" color="text.secondary">
        {server.server_url}
      </Typography>
    </Box>
  );
};

const ServerControls: React.FC<McpServerCardProps> = ({ server, isSystem, onToggle, onEdit, onDelete }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
    <Box sx={{ display: 'flex', alignItems: 'center', mr: 1 }}>
      <FormControlLabel
        control={
          <Switch
            size="small"
            checked={server.enabled}
            onChange={onToggle(server)}
          />
        }
        label={
          <Typography variant="caption" sx={{ fontSize: '0.75rem' }}>
            <ServerStatusText isSystem={isSystem} enabled={server.enabled} />
          </Typography>
        }
      />
    </Box>
    {/* Servers are edited/deleted only in MCP (Global). The
        workspace view just toggles them on/off per workspace. */}
    {isSystem && (
      <Box sx={{ display: 'flex', flexDirection: 'column' }}>
        <IconButton
          size="small"
          onClick={() => onEdit(server)}
        >
          <EditIcon fontSize="small" />
        </IconButton>
        <IconButton
          size="small"
          onClick={() => onDelete(server.id)}
        >
          <DeleteIcon fontSize="small" />
        </IconButton>
      </Box>
    )}
  </Box>
);

/** One registered server: name, URL, chips, its on/off switch and (system view) edit/delete. */
export const McpServerCard: React.FC<McpServerCardProps> = (props) => {
  const { server, isSystem } = props;
  // In the workspace view, a server with no group_id is an
  // INHERITED GLOBAL server: it can be enabled/disabled for this
  // workspace, but it's edited/deleted only in MCP (Global).
  const isInheritedGlobal = !isSystem && !server.group_id;
  return (
    <Paper
      variant="outlined"
      sx={{
        p: 2,
        borderRadius: 1.5,
        transition: 'all 0.2s',
        '&:hover': {
          boxShadow: '0 4px 12px rgba(0,0,0,0.08)',
          borderColor: 'primary.main'
        }
      }}
    >
      <Box sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <ServerTitle server={server} isInheritedGlobal={isInheritedGlobal} />
        <ServerControls {...props} />
      </Box>
    </Paper>
  );
};
