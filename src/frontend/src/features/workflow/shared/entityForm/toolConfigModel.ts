/**
 * Tool selection and `tool_configs` rules the agent and task forms share.
 *
 * Both forms keep a selection of catalogue tools plus a `tool_configs` record
 * keyed by tool title, and both rebuild that record the same way on save.
 */

/** A catalogue tool as the forms list it (agents carry string ids, tasks numeric ones). */
export interface FormTool {
  id?: string | number;
  title: string;
  description: string;
  enabled?: boolean;
}

export type ToolConfigs = Record<string, unknown>;

/** Whether a selected tool id refers to a catalogue tool. */
export type ToolMatcher = (tool: FormTool, toolId: string | number) => boolean;

/** By id alone: the agent form's rule. */
export const matchesToolId: ToolMatcher = (tool, toolId) => String(tool.id) === String(toolId);

/** By id in either form, or by title for selections saved by title: the task form's rule. */
export const matchesToolIdOrTitle: ToolMatcher = (tool, toolId) =>
  String(tool.id) === String(toolId) ||
  tool.id === Number(toolId) ||
  tool.title === toolId;

/** The catalogue tool a selected id refers to. */
export const findSelectedTool = <T extends FormTool>(
  tools: T[],
  toolId: string | number,
  matches: ToolMatcher = matchesToolId,
): T | undefined => tools.find(tool => matches(tool, toolId));

/** Whether the selection includes the tool with this title. */
export const hasSelectedTool = (
  selectedIds: ReadonlyArray<string | number>,
  tools: FormTool[],
  title: string,
  matches: ToolMatcher = matchesToolId,
): boolean => selectedIds.some(toolId => findSelectedTool(tools, toolId, matches)?.title === title);

export interface GenieSpace {
  id: string;
  name: string;
}

/** The Genie space a saved GenieTool config names, under either key spelling. */
export const genieSpaceFromToolConfigs = (toolConfigs: ToolConfigs): GenieSpace | null => {
  const genieConfig = toolConfigs.GenieTool as Record<string, unknown>;
  if (!genieConfig) return null;
  // Try both spaceId and space_id for compatibility
  const spaceId = genieConfig.spaceId || genieConfig.space_id;
  const spaceName = genieConfig.spaceName || genieConfig.space_name || spaceId; // Fallback to ID if name not stored
  if (spaceId && typeof spaceId === 'string') {
    return { id: spaceId, name: spaceName as string };
  }
  return null;
};

/** The MCP servers a saved config lists, or null when it names none. */
export const mcpServersFromToolConfigs = (toolConfigs: ToolConfigs): string[] | null => {
  if (!toolConfigs.MCP_SERVERS) return null;
  const mcpConfig = toolConfigs.MCP_SERVERS as Record<string, unknown>;
  if (Array.isArray(mcpConfig.servers)) return mcpConfig.servers;
  // Fallback for old format
  return Array.isArray(toolConfigs.MCP_SERVERS) ? toolConfigs.MCP_SERVERS : [];
};

/** A copy of the configs without `key`. */
export const withoutToolConfig = (configs: ToolConfigs, key: string): ToolConfigs => {
  const next = { ...configs };
  delete next[key];
  return next;
};

/** GenieTool's config: the selected space while the tool is selected, dropped when no space is. */
export const withGenieToolConfig = (
  configs: ToolConfigs,
  space: GenieSpace | null,
  toolSelected: boolean,
): ToolConfigs => {
  if (space && toolSelected) {
    return { ...configs, GenieTool: { spaceId: space.id, spaceName: space.name } };
  }
  // Remove GenieTool config if no space selected
  return space ? configs : withoutToolConfig(configs, 'GenieTool');
};

/** An object-shaped config: kept while its tool is selected and it holds something, dropped when the tool is not. */
export const withObjectToolConfig = (
  configs: ToolConfigs,
  key: string,
  config: object | undefined,
  toolSelected: boolean,
): ToolConfigs => {
  if (config && Object.keys(config).length > 0 && toolSelected) {
    return { ...configs, [key]: config };
  }
  return toolSelected ? configs : withoutToolConfig(configs, key);
};

/** MCP_SERVERS in the dict format the schema expects, or dropped when none are selected. */
export const withMcpServersConfig = (configs: ToolConfigs, servers: string[]): ToolConfigs =>
  servers && servers.length > 0
    ? { ...configs, MCP_SERVERS: { servers } }
    : withoutToolConfig(configs, 'MCP_SERVERS');

/** What MCPServerSelector reports, as a list. */
export const mcpServerList = (servers: string | string[] | null): string[] =>
  Array.isArray(servers) ? servers : (servers ? [servers] : []);
