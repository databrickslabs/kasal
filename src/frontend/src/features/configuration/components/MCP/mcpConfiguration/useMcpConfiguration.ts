/**
 * Page state of the MCP settings: the server list plus the add menu, the
 * Databricks catalog picker and the add/edit dialog, wired to the server
 * mutations in `mcpServerActions`.
 */

import React, { useState } from 'react';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import { DEFAULT_MCP_CONFIG } from './mcpConfigModel';
import {
  type McpActionContext,
  deleteServer,
  enableForWorkspace,
  openServerForEdit,
  saveServer,
  toggleServer,
} from './mcpServerActions';
import { type McpServerList, useMcpServerList } from './useMcpServerList';

export interface McpConfigurationState extends McpServerList {
  editDialogOpen: boolean;
  currentServer: MCPServerConfig | null;
  isNewServer: boolean;
  addMenuAnchor: null | HTMLElement;
  catalogOpen: boolean;
  setEditDialogOpen: (open: boolean) => void;
  setAddMenuAnchor: (anchor: null | HTMLElement) => void;
  setCatalogOpen: (open: boolean) => void;
  handleServerToggle: (server: MCPServerConfig) => (_event: React.ChangeEvent<HTMLInputElement>) => Promise<void>;
  handleEditServer: (server: MCPServerConfig) => Promise<void>;
  handleAddServer: () => void;
  handleDeleteServer: (serverId: string) => Promise<void>;
  handleSaveServer: (updatedServer: MCPServerConfig) => Promise<void>;
}

export function useMcpConfiguration(isSystem: boolean): McpConfigurationState {
  const list = useMcpServerList(isSystem);
  const [editDialogOpen, setEditDialogOpen] = useState(false);
  const [currentServer, setCurrentServer] = useState<MCPServerConfig | null>(null);
  const [isNewServer, setIsNewServer] = useState(false);
  // "Add Server" opens a small menu (Manual vs Databricks catalog). The catalog
  // is a lazy picker dialog, so the (potentially large) catalog is fetched only
  // when explicitly opened — never on every MCP (Global) page load.
  const [addMenuAnchor, setAddMenuAnchor] = useState<null | HTMLElement>(null);
  const [catalogOpen, setCatalogOpen] = useState(false);

  const ctx: McpActionContext = { isSystem, loadMcpServers: list.loadMcpServers, notify: list.notify };
  const openDialog = (server: MCPServerConfig, isNew: boolean) => {
    setCurrentServer(server);
    setIsNewServer(isNew);
    setEditDialogOpen(true);
  };

  const _handleEnableForWorkspace = (server: MCPServerConfig) => enableForWorkspace(server, ctx);

  return {
    ...list,
    editDialogOpen,
    currentServer,
    isNewServer,
    addMenuAnchor,
    catalogOpen,
    setEditDialogOpen,
    setAddMenuAnchor,
    setCatalogOpen,
    handleServerToggle: (server) => async (_event) => toggleServer(server, ctx),
    handleEditServer: (server) => openServerForEdit(server, ctx, (fullServer) => openDialog(fullServer, false)),
    handleAddServer: () => openDialog({
      ...DEFAULT_MCP_CONFIG,
      id: new Date().getTime().toString(),
      enabled: true,
      auth_type: 'api_key'  // Ensure default auth type is set
    }, true),
    handleDeleteServer: (serverId) => deleteServer(serverId, ctx),
    handleSaveServer: (updatedServer) => saveServer(updatedServer, isNewServer, ctx, () => setEditDialogOpen(false)),
  };
}
