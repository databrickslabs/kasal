import React from 'react';
import { Box } from '@mui/material';

import {
  McpCatalogDialog,
  McpLoadErrorView,
  McpLoadingView,
  McpNotificationSnackbar,
  McpPageHeader,
  McpServersPanel,
} from './mcpConfiguration/McpConfigurationSections';
import { ServerEditDialog } from './mcpConfiguration/ServerEditDialog';
import { useMcpConfiguration } from './mcpConfiguration/useMcpConfiguration';

export { DEFAULT_MCP_CONFIG, DEFAULT_MCP_CONFIGURATION } from './mcpConfiguration/mcpConfigModel';
export type { MCPConfiguration } from './mcpConfiguration/mcpConfigModel';

// MCPConfiguration component doesn't need props currently

interface MCPConfigurationProps {
  /**
   * 'system'  → global admin view: lists base/global servers and toggles their
   *             availability to ALL workspaces (Configuration → System Admin).
   * 'workspace' (default) → per-workspace view: lists the workspace's effective
   *             servers and toggles them for THIS workspace (creating an override
   *             when disabling an inherited global server).
   */
  mode?: 'system' | 'workspace';
}

const MCPConfiguration: React.FC<MCPConfigurationProps> = ({ mode = 'workspace' }) => {
  const isSystem = mode === 'system';
  const state = useMcpConfiguration(isSystem);

  if (state.loading) {
    return <McpLoadingView />;
  }

  if (state.loadError) {
    return <McpLoadErrorView error={state.loadError} onRetry={state.loadMcpServers} />;
  }

  return (
    <Box>
      <McpPageHeader isSystem={isSystem} />

      <McpServersPanel
        isSystem={isSystem}
        servers={state.mcpConfig.servers}
        onToggle={state.handleServerToggle}
        onEdit={state.handleEditServer}
        onDelete={state.handleDeleteServer}
        addMenuAnchor={state.addMenuAnchor}
        setAddMenuAnchor={state.setAddMenuAnchor}
        setCatalogOpen={state.setCatalogOpen}
        onAddServer={state.handleAddServer}
      />

      {/* Databricks MCP catalog — SYSTEM (global) view only. */}
      {isSystem && (
        <McpCatalogDialog
          open={state.catalogOpen}
          onClose={() => state.setCatalogOpen(false)}
          servers={state.mcpConfig.servers}
          onChanged={() => state.loadMcpServers(true)}
        />
      )}


      {/* Server Edit Dialog */}
      <ServerEditDialog
        open={state.editDialogOpen}
        onClose={() => state.setEditDialogOpen(false)}
        server={state.currentServer}
        onSave={state.handleSaveServer}
        isNew={state.isNewServer}
      />

      {/* Notification */}
      <McpNotificationSnackbar notification={state.notification} onClose={state.closeNotification} />
    </Box>
  );
};

export default MCPConfiguration;
