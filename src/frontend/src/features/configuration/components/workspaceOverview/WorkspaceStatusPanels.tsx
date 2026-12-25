/**
 * The configuration-status panels of the teamspace overview, one per
 * integration (Databricks, memory, volumes, knowledge, tools, MCP).
 */

import React from 'react';
import {
  Box,
  Typography,
  Paper,
  Grid,
  Chip,
  List,
  ListItem,
  ListItemText,
  ListItemIcon,
  Button,
} from '@mui/material';
import CloudIcon from '@mui/icons-material/Cloud';
// Brain, not a RAM chip — matches the Memory nav entry and the run table.
import MemoryIcon from '@mui/icons-material/Psychology';
import StorageIcon from '@mui/icons-material/Storage';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import WarningIcon from '@mui/icons-material/Warning';
import BuildIcon from '@mui/icons-material/Build';
import type { DatabricksConfig } from '../../../../api/databricks/DatabricksService';
import type { MemoryBackendConfig } from '../../../../types/config/memoryBackend';
import type { MLflowSettings } from '../../../../types/config/mlflow';
import { embeddedSurfaceSx, mlflowFlagText } from './workspaceOverviewModel';

const StatusIcon: React.FC<{ configured: boolean }> = ({ configured }) => {
  if (configured) {
    return <CheckCircleIcon color="success" fontSize="small" />;
  }
  return <WarningIcon color="warning" fontSize="small" />;
};

const StatusLabel: React.FC<{ configured: boolean }> = ({ configured }) =>
  configured ? (
    <Chip label="Configured" size="small" color="success" variant="outlined" />
  ) : (
    <Chip label="Not Configured" size="small" color="warning" variant="outlined" />
  );

/** A dense list row: status icon, label and value, plus an optional trailing badge. */
const StatusRow: React.FC<{
  configured: boolean;
  primary: string;
  secondary: string;
  children?: React.ReactNode;
}> = ({ configured, primary, secondary, children }) => (
  <ListItem>
    <ListItemIcon sx={{ minWidth: 36 }}>
      <StatusIcon configured={configured} />
    </ListItemIcon>
    <ListItemText primary={primary} secondary={secondary} />
    {children}
  </ListItem>
);

const NotConfigured: React.FC<{ children: React.ReactNode }> = ({ children }) => (
  <Typography variant="body2" color="text.secondary">
    {children}
  </Typography>
);

/** A half-width status card: icon, title and badge on top, the details below. */
const StatusPanel: React.FC<{
  icon: React.ElementType;
  title: string;
  badge: React.ReactNode;
  embedded: boolean;
  children: React.ReactNode;
}> = ({ icon: Icon, title, badge, embedded, children }) => (
  <Grid item xs={12} md={6}>
    <Paper sx={{ p: 2, height: '100%', boxSizing: 'border-box', ...embeddedSurfaceSx(embedded) }}>
      <Box sx={{ display: 'flex', alignItems: 'center', mb: 2 }}>
        <Icon sx={{ mr: 1, color: 'primary.main' }} />
        <Typography variant="subtitle1" sx={{ flexGrow: 1 }}>
          {title}
        </Typography>
        {badge}
      </Box>

      {children}
    </Paper>
  </Grid>
);

export const DatabricksPanel: React.FC<{
  config: DatabricksConfig | null;
  mlflowSettings: MLflowSettings | null;
  embedded: boolean;
}> = ({ config, mlflowSettings, embedded }) => (
  <StatusPanel icon={CloudIcon} title="Databricks Integration" badge={<StatusLabel configured={!!config} />} embedded={embedded}>
    {config ? (
      <List dense>
        <StatusRow configured={!!config.warehouse_id} primary="SQL Warehouse" secondary={config.warehouse_id || 'Not configured'} />
        <StatusRow configured={!!config.catalog} primary="Catalog" secondary={config.catalog || 'Not configured'} />
        <StatusRow configured={config.enabled} primary="Status" secondary={config.enabled ? 'Enabled' : 'Disabled'} />
        <StatusRow
          configured={!!mlflowSettings?.enabled}
          primary="MLflow Tracing"
          secondary={mlflowFlagText(mlflowSettings, 'enabled', 'Disabled')}
        />
        <StatusRow
          configured={!!mlflowSettings?.evaluation_enabled}
          primary="MLflow Evaluation"
          secondary={mlflowFlagText(mlflowSettings, 'evaluation_enabled', 'Disabled · opt-in')}
        />
      </List>
    ) : (
      <NotConfigured>Databricks is not configured for this teamspace</NotConfigured>
    )}
  </StatusPanel>
);

export const MemoryPanel: React.FC<{ config: MemoryBackendConfig | null; embedded: boolean }> = ({ config, embedded }) => (
  <StatusPanel icon={MemoryIcon} title="Memory" badge={<StatusLabel configured={!!config} />} embedded={embedded}>
    {config ? (
      <List dense>
        <StatusRow configured primary="Backend Type" secondary={config.backend_type || 'Default'} />
        <StatusRow configured={config.is_default || false} primary="Default Configuration" secondary={config.is_default ? 'Yes' : 'No'} />
        {config.backend_type === 'databricks' && (
          <StatusRow
            configured={!!config.databricks_config?.endpoint_name}
            primary="Vector Endpoint"
            secondary={config.databricks_config?.endpoint_name || 'Not configured'}
          />
        )}
      </List>
    ) : (
      <NotConfigured>Memory backend is not configured for this teamspace</NotConfigured>
    )}
  </StatusPanel>
);

export const VolumePanel: React.FC<{ config: DatabricksConfig | null; embedded: boolean }> = ({ config, embedded }) => (
  <StatusPanel icon={StorageIcon} title="Volume Storage" badge={<StatusLabel configured={config?.volume_enabled || false} />} embedded={embedded}>
    {config?.volume_enabled ? (
      <List dense>
        <StatusRow configured={!!config.volume_path} primary="Volume Path" secondary={config.volume_path || 'Not configured'} />
        <StatusRow configured primary="File Format" secondary={config.volume_file_format || 'json'} />
      </List>
    ) : (
      <NotConfigured>Volume storage is not configured for this teamspace</NotConfigured>
    )}
  </StatusPanel>
);

export const KnowledgePanel: React.FC<{ config: DatabricksConfig | null; embedded: boolean }> = ({ config, embedded }) => (
  <StatusPanel icon={StorageIcon} title="Knowledge Base" badge={<StatusLabel configured={config?.knowledge_volume_enabled || false} />} embedded={embedded}>
    {config?.knowledge_volume_enabled ? (
      <List dense>
        <StatusRow configured={!!config.knowledge_volume_path} primary="Knowledge Path" secondary={config.knowledge_volume_path || 'Not configured'} />
        <StatusRow configured primary="Chunk Size" secondary={`${config.knowledge_chunk_size || 1000} tokens`} />
      </List>
    ) : (
      <NotConfigured>Knowledge base is not configured for this teamspace</NotConfigured>
    )}
  </StatusPanel>
);

/** A named item enabled for the teamspace, either base or a teamspace override. */
interface EnabledItem {
  key: string;
  name: string;
  groupId?: string | null;
}

/** "N enabled" badge plus the list of enabled items (tools or MCP servers). */
export const EnabledItemsPanel: React.FC<{
  title: string;
  items: readonly EnabledItem[];
  emptyText: string;
  embedded: boolean;
  action?: React.ReactNode;
}> = ({ title, items, emptyText, embedded, action }) => (
  <StatusPanel
    icon={BuildIcon}
    title={title}
    embedded={embedded}
    badge={
      <>
        <Chip label={`${items.length} enabled`} size="small" color={items.length > 0 ? 'success' : 'warning'} variant="outlined" />
        {action}
      </>
    }
  >
    {items.length > 0 ? (
      <List dense>
        {items.map(item => (
          <StatusRow key={item.key} configured primary={item.name} secondary={item.groupId ? 'Teamspace override' : 'Base'}>
            {item.groupId && <Chip label="Teamspace" size="small" color="primary" variant="outlined" />}
          </StatusRow>
        ))}
      </List>
    ) : (
      <NotConfigured>{emptyText}</NotConfigured>
    )}
  </StatusPanel>
);

/** The MCP panel's "Configure" shortcut. */
export const ConfigureButton: React.FC<{ onClick: () => void }> = ({ onClick }) => (
  <Button size="small" sx={{ ml: 1 }} onClick={onClick}>
    Configure
  </Button>
);
