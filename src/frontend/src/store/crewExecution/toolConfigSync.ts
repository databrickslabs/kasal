// Canvas/database tool_configs reconciliation for a run. The rules and their
// reasons are documented on each export.

type ToolConfigs = Record<string, unknown>;

const isPlainObject = (v: unknown): v is ToolConfigs =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

/** The MCP server names in a ``tool_configs`` value, or none. */
const mcpServersOf = (configs: unknown): string[] => {
  if (!isPlainObject(configs)) return [];
  const mcp = configs.MCP_SERVERS as { servers?: unknown } | undefined;
  return Array.isArray(mcp?.servers) ? mcp.servers.map(String) : [];
};

/**
 * Merge the canvas node's ``tool_configs`` with the DB row's before a run.
 *
 * The pre-execution refresh below re-reads every agent/task from the database and
 * spreads it over the node's data. A plain spread makes the DB authoritative,
 * which silently DISCARDS anything configured on the canvas that never made it to
 * the database — most visibly MCP servers (``tool_configs.MCP_SERVERS``), whose
 * chips stay on the node while the run receives none, so the crew executes
 * tool-less with no error anywhere.
 *
 * Union instead: neither side loses an entry, and on conflict the canvas wins
 * because that is what the user is looking at.
 *
 * With one exception to the union: MCP servers. They are the entry the canvas
 * edits in place (the node's "MCP: n" badge and its quick dialog), so a node
 * that has a ``tool_configs`` object at all is the whole truth for them —
 * including "none". The union used to resurrect a selection the user had
 * removed: the save sent ``undefined`` for an emptied config, JSON dropped the
 * key, the DB row kept its servers, and the next run called browser tools
 * while the badge read "MCP: 0". A node with NO ``tool_configs`` (never had
 * one) still takes the DB's selection, and the refresh then says so — see
 * ``hiddenMcpServers``.
 */
export const mergeToolConfigs = (canvas: unknown, db: unknown): ToolConfigs | undefined => {
  const canvasConfigs = isPlainObject(canvas) ? canvas : {};
  const dbConfigs = isPlainObject(db) ? db : {};
  const merged: ToolConfigs = { ...dbConfigs, ...canvasConfigs };
  if (isPlainObject(canvas) && !('MCP_SERVERS' in canvasConfigs)) {
    delete merged.MCP_SERVERS;
  }
  // Keep the field absent rather than writing an empty object, so a node that
  // never had tool_configs stays that way.
  if (Object.keys(merged).length === 0) {
    return isPlainObject(canvas) || isPlainObject(db) ? merged : undefined;
  }
  return merged;
};

/**
 * MCP servers a run will use that the node does not display.
 *
 * Only possible when the node has no ``tool_configs`` object at all, so the
 * merge kept the DB row's selection; a node that has the object is
 * authoritative for MCP and can hide nothing. The pre-run refresh surfaces
 * these in the UI: the console warning they used to get was invisible at the
 * moment it mattered — the badge read "MCP: 0" while the trace showed
 * ``browser_web_search`` being called.
 */
export const hiddenMcpServers = (canvas: unknown, merged: ToolConfigs | undefined): string[] => {
  const shown = mcpServersOf(canvas);
  return mcpServersOf(merged).filter((server) => !shown.includes(server));
};

/**
 * Log the canvas/DB differences that the merge above papered over, so an
 * unsaved edit is visible instead of silently changing what the run does.
 * Covers tool_configs as well as tools — an MCP-only mismatch used to be
 * invisible because only `tools` was compared.
 */
export const warnOnConfigMismatch = (
  kind: 'agent' | 'task',
  name: string,
  canvasData: Record<string, unknown>,
  dbData: Record<string, unknown>,
): void => {
  const normalizeTools = (v: unknown) =>
    JSON.stringify((Array.isArray(v) ? v : []).map(String).sort());
  if (normalizeTools(canvasData?.tools) !== normalizeTools(dbData?.tools)) {
    console.warn(
      `[CrewExecution] Tool mismatch for ${kind} "${name}" — canvas: [${canvasData?.tools}], ` +
      `DB: [${dbData?.tools}]. Using DB version. If unexpected, ensure you saved after editing tools.`
    );
  }
  const canvasConfigs = JSON.stringify(canvasData?.tool_configs ?? {});
  const dbConfigs = JSON.stringify(dbData?.tool_configs ?? {});
  if (canvasConfigs !== dbConfigs) {
    console.warn(
      `[CrewExecution] tool_configs mismatch for ${kind} "${name}" — canvas: ${canvasConfigs}, ` +
      `DB: ${dbConfigs}. Merging (canvas wins). A canvas-only entry means the save did not reach ` +
      `the database — MCP server selections live here.`
    );
  }
};
