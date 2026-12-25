/**
 * The MCP server list of the settings page: loading it, its load error, and the
 * page's notification snackbar.
 */

import React, { useEffect, useState } from 'react';

import { MCPService } from '../../../../../api/tools/MCPService';
import {
  type MCPConfiguration,
  type McpNotification,
  type McpSeverity,
  DEFAULT_MCP_CONFIGURATION,
  INITIAL_MCP_NOTIFICATION,
} from './mcpConfigModel';

type Setter<T> = React.Dispatch<React.SetStateAction<T>>;

interface LoadSetters {
  setMcpConfig: Setter<MCPConfiguration>;
  setLoading: Setter<boolean>;
  setLoadError: Setter<string | null>;
  setNotification: Setter<McpNotification>;
}

/**
 * `silent` re-syncs the server list WITHOUT flipping the loading state — used by
 * the Databricks catalog toggles so enabling a server updates in place instead of
 * reloading (flashing) the whole dialog.
 */
async function loadServers(isSystem: boolean, silent: boolean, setters: LoadSetters): Promise<void> {
  const { setMcpConfig, setLoading, setLoadError, setNotification } = setters;
  if (!silent) setLoading(true);
  setLoadError(null);
  try {
    const mcpService = MCPService.getInstance();
    // System view manages the base/global catalog; workspace view manages the
    // effective set (global servers + this workspace's own + overrides).
    const response = isSystem
      ? await mcpService.getBaseServers()
      : await mcpService.getMcpServers();

    // Update the mcpConfig with the servers from the API
    setMcpConfig(prevConfig => ({
      ...prevConfig,
      servers: response.servers || []
    }));

  } catch (error) {
    console.error('Error loading MCP servers:', error);
    const message = error instanceof Error ? error.message : 'Failed to load MCP servers';
    setLoadError(message);
    setNotification({
      open: true,
      message,
      severity: 'error',
    });
  } finally {
    if (!silent) setLoading(false);
  }
}

export interface McpServerList {
  mcpConfig: MCPConfiguration;
  loading: boolean;
  loadError: string | null;
  notification: McpNotification;
  loadMcpServers: (silent?: boolean) => Promise<void>;
  notify: (message: string, severity: McpSeverity) => void;
  closeNotification: () => void;
}

export function useMcpServerList(isSystem: boolean): McpServerList {
  const [mcpConfig, setMcpConfig] = useState<MCPConfiguration>(DEFAULT_MCP_CONFIGURATION);
  const [notification, setNotification] = useState(INITIAL_MCP_NOTIFICATION);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState<string | null>(null);

  const loadMcpServers = (silent = false) =>
    loadServers(isSystem, silent, { setMcpConfig, setLoading, setLoadError, setNotification });

  useEffect(() => {
    loadMcpServers();
  }, []);

  return {
    mcpConfig,
    loading,
    loadError,
    notification,
    loadMcpServers,
    notify: (message, severity) => setNotification({ open: true, message, severity }),
    closeNotification: () => setNotification(prev => ({ ...prev, open: false })),
  };
}
