/**
 * Server mutations of the MCP settings page. Each one calls MCPService, then
 * reloads the list and reports the outcome through the page's notification.
 */

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import { MCPService } from '../../../../../api/tools/MCPService';
import { type McpSeverity, errorMessage } from './mcpConfigModel';

export interface McpActionContext {
  isSystem: boolean;
  loadMcpServers: (silent?: boolean) => Promise<void>;
  notify: (message: string, severity: McpSeverity) => void;
}

export async function enableForWorkspace(server: MCPServerConfig, ctx: McpActionContext): Promise<void> {
  try {
    const mcpService = MCPService.getInstance();
    await mcpService.enableForWorkspace(server.id);
    ctx.notify('Enabled for this teamspace', 'success');
    await ctx.loadMcpServers();
  } catch (error) {
    ctx.notify(errorMessage(error, 'Failed to enable for this teamspace'), 'error');
  }
}

export async function toggleServer(server: MCPServerConfig, ctx: McpActionContext): Promise<void> {
  try {
    const mcpService = MCPService.getInstance();
    const desired = !server.enabled;
    if (ctx.isSystem) {
      // Global view: flip the base server's availability to all workspaces.
      await mcpService.setGlobalAvailability(server.id, desired);
    } else {
      // Workspace view: flip for THIS workspace (creates an override when
      // disabling an inherited global server; flips in place for own rows).
      await mcpService.setWorkspaceEnabled(server.id, desired);
    }

    // Reload servers to get updated state
    await ctx.loadMcpServers();

  } catch (error) {
    console.error(`Error toggling MCP server ${server.id}:`, error);
    ctx.notify(errorMessage(error, 'Failed to toggle server state'), 'error');
  }
}

/**
 * Fetch full server details. The key itself is never returned — only
 * whether one is stored; leaving the field blank keeps it.
 */
export async function openServerForEdit(
  server: MCPServerConfig,
  ctx: McpActionContext,
  onLoaded: (fullServer: MCPServerConfig) => void,
): Promise<void> {
  try {
    const mcpService = MCPService.getInstance();
    const fullServer = await mcpService.getMcpServer(server.id);

    if (fullServer) {
      onLoaded(fullServer);
    }
  } catch (error) {
    console.error('Error fetching server details for edit:', error);
    ctx.notify(errorMessage(error, 'Failed to load server details'), 'error');
  }
}

export async function deleteServer(serverId: string, ctx: McpActionContext): Promise<void> {
  try {
    const mcpService = MCPService.getInstance();
    await mcpService.deleteMcpServer(serverId);

    // Reload servers after successful deletion
    await ctx.loadMcpServers();

    ctx.notify('MCP Server deleted successfully', 'success');
  } catch (error) {
    console.error(`Error deleting MCP server ${serverId}:`, error);
    ctx.notify(errorMessage(error, 'Failed to delete MCP server'), 'error');
  }
}

/** Creates the server (global in the system view) or updates an existing one. */
function persistServer(server: MCPServerConfig, isNew: boolean, isSystem: boolean): Promise<unknown> {
  const mcpService = MCPService.getInstance();

  if (isNew) {
    // Create new server — base/global in system view, workspace-scoped otherwise.
    return isSystem ? mcpService.createGlobalServer(server) : mcpService.createMcpServer(server);
  }
  // Update existing server
  return mcpService.updateMcpServer(server.id, server);
}

/** Creates or updates the server, reloads the list, then calls `onSaved`. */
export async function saveServer(
  updatedServer: MCPServerConfig,
  isNew: boolean,
  ctx: McpActionContext,
  onSaved: () => void,
): Promise<void> {
  try {
    await persistServer(updatedServer, isNew, ctx.isSystem);

    // Reload servers after successful save
    await ctx.loadMcpServers();

    ctx.notify(`MCP Server ${isNew ? 'created' : 'updated'} successfully`, 'success');

    onSaved();
  } catch (error) {
    console.error('Error saving MCP server:', error);
    ctx.notify(errorMessage(error, 'Failed to save MCP server'), 'error');
  }
}
