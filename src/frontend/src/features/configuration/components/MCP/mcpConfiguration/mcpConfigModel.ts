/**
 * Defaults and pure rules of the MCP server settings page.
 */

import type { MCPServerConfig } from '../../../../../types/config/mcp';

export const DEFAULT_MCP_CONFIG: MCPServerConfig = {
  id: '',
  name: 'Default MCP Server',
  enabled: false,
  global_enabled: false,  // Default to not globally enabled
  server_url: '',
  api_key: '',
  server_type: 'streamable',  // Default to Streamable HTTP server type
  auth_type: 'api_key',  // Default to API key authentication
  timeout_seconds: 30,
  max_retries: 3,
  rate_limit: 60,
  command: '',
  args: [],
  additional_config: {},
  group_id: null,
};

// Define MCP configuration to store multiple servers
export interface MCPConfiguration {
  servers: MCPServerConfig[];
  global_enabled: boolean;
}

export const DEFAULT_MCP_CONFIGURATION: MCPConfiguration = {
  servers: [],
  global_enabled: false
};

export type McpSeverity = 'success' | 'error';

export interface McpNotification {
  message: string;
  open: boolean;
  severity: McpSeverity;
}

export const INITIAL_MCP_NOTIFICATION: McpNotification = {
  message: '',
  open: false,
  severity: 'success' as McpSeverity,
};

export interface ConnectionTestResult {
  tested: boolean;
  success: boolean;
  message: string;
}

export const UNTESTED_CONNECTION: ConnectionTestResult = { tested: false, success: false, message: '' };

export interface SliderMark {
  value: number;
  label: string;
}

/** Auth types that authenticate as the Databricks App and so need no API key. */
const DATABRICKS_APP_AUTH_TYPES = ['databricks_spn', 'databricks_obo'];

/** A streamable server that authenticates with its own API key. */
export function usesApiKey(server: MCPServerConfig): boolean {
  return server.server_type === 'streamable' && !DATABRICKS_APP_AUTH_TYPES.includes(server.auth_type || '');
}

/** "Test Connection" needs a URL, and a key when the server authenticates with one. */
export function connectionTestDisabled(server: MCPServerConfig, testing: boolean): boolean {
  return (
    testing ||
    !server.server_url?.trim() ||
    (usesApiKey(server) && !server.api_key?.trim())
  );
}

/** The payload "Save" hands on: a copy of the edited server. */
export function savePayload(
  editedServer: MCPServerConfig,
  isNew: boolean,
  originalApiKey: string,
): MCPServerConfig {
  // For existing servers, only include API key if it has been changed
  const serverToSave = { ...editedServer };

  if (!isNew && editedServer.api_key === originalApiKey) {
    // API key hasn't changed: send it blank so the backend keeps the stored key
    // (update_server only re-encrypts an api_key that is non-empty).
    serverToSave.api_key = '';
  }

  return serverToSave;
}

/** A copy of the servers sorted by name, leaving the stored list untouched. */
export function sortServersByName(servers: MCPServerConfig[]): MCPServerConfig[] {
  return servers
    .slice() // Create a copy of the array to avoid modifying the original
    .sort((a, b) => a.name.localeCompare(b.name)); // Sort by name alphabetically
}

/** The message of a thrown Error, or the fallback for anything else. */
export function errorMessage(error: unknown, fallback: string): string {
  return error instanceof Error ? error.message : fallback;
}

export const TIMEOUT_MARKS: SliderMark[] = [
  { value: 5, label: '5s' },
  { value: 30, label: '30s' },
  { value: 60, label: '60s' },
  { value: 120, label: '120s' },
];

export const MAX_RETRIES_MARKS: SliderMark[] = [
  { value: 0, label: '0' },
  { value: 3, label: '3' },
  { value: 5, label: '5' },
  { value: 10, label: '10' },
];

export const RATE_LIMIT_MARKS: SliderMark[] = [
  { value: 10, label: '10' },
  { value: 60, label: '60' },
  { value: 300, label: '300' },
  { value: 600, label: '600' },
];
