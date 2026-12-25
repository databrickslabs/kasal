import { copyDefinedFields, type CrewExecutionConfig, type YamlEntries } from './crewConfigShared';

/**
 * Builds a CrewExecutionConfig directly from generated agent/task arrays (as
 * returned by the generation_complete SSE event), without needing ReactFlow
 * nodes/edges.
 */

/** What the chat applies to a generated crew beyond its agents and tasks. */
export interface GeneratedCrewOptions {
  model?: string;
  /** Per-tool overrides keyed by canonical tool NAME (e.g. GenieTool → { spaceId }). */
  toolConfigs?: Record<string, Record<string, unknown>>;
  inputs?: Record<string, string>;
  /** Tool id → canonical tool name; generated agents/tasks list tools by id. */
  toolNameMap?: Record<string, string>;
  /** The chat session: the memory partition for session-scoped recall. */
  sessionId?: string | null;
  /** Memory READ scope: true (default) = workspace-wide, false = this session only. */
  workspaceMemory?: boolean;
  /** false = "No memory" mode: every agent is built without memory. Default true. */
  memoryEnabled?: boolean;
  /** MCP servers picked in the chat's "+" menu. */
  mcpServers?: string[];
  /** The chat prompt that asked for this crew — grounds every task. */
  userRequest?: string;
  /** Agent Bricks serving endpoints picked in the chat's "+" menu. */
  agentBricksEndpoints?: string[];
  reasoning?: boolean;
  chatModeType?: string;
}

/** The run-wide tool selection every agent and task entry is built against. */
interface ToolSelection {
  toolConfigs?: Record<string, Record<string, unknown>>;
  toolNameMap: Record<string, string>;
  mcpServers: string[];
  agentBricksEndpoints: string[];
  agentBricksToolId: string;
}

// Agent fields copied through when set. A field missing from this list is
// dropped from the run.
const GENERATED_AGENT_OPTIONAL_FIELDS = [
  'llm', 'function_calling_llm', 'max_iter', 'max_rpm',
  'max_execution_time', 'memory', 'verbose', 'allow_delegation',
  'cache', 'system_template', 'prompt_template', 'response_template',
  'allow_code_execution', 'code_execution_mode', 'max_retry_limit',
  'use_system_prompt', 'respect_context_window',
] as const;

/** AgentBricksTool's catalog seed id, used when the name map does not list it. */
const AGENT_BRICKS_SEED_ID = '71';

const stringArray = (value: unknown): string[] => (Array.isArray(value) ? (value as string[]) : []);

/**
 * Agent Bricks endpoints picked in the chat "+" menu equip the regular
 * AgentBricksTool (catalog tool, seed id 71) configured for those endpoints.
 * Unlike MCP_SERVERS (a special backend key), AgentBricksTool must appear in
 * the agent/task `tools` list by ID, so resolve its id from the name map
 * (falling back to the stable seed id).
 */
function resolveAgentBricksToolId(toolNameMap: Record<string, string>): string {
  return Object.keys(toolNameMap).find((id) => toolNameMap[id] === 'AgentBricksTool') || AGENT_BRICKS_SEED_ID;
}

function isAgentBricksTool(tool: string, selection: ToolSelection): boolean {
  const id = String(tool);
  return id === selection.agentBricksToolId || id === 'AgentBricksTool' || selection.toolNameMap[id] === 'AgentBricksTool';
}

/**
 * When the user picks an endpoint in the "+" menu, ensure the AgentBricksTool is
 * equipped (and configured below). When the user did NOT pick one, STRIP any
 * AgentBricksTool the generator/LLM added on its own: an unconfigured
 * AgentBricksTool fails the whole run with "AgentBricks endpoint name is not
 * configured", so it must never reach the crew without a selected endpoint.
 */
function withAgentBricksTool(toolIds: string[], selection: ToolSelection): string[] {
  if (selection.agentBricksEndpoints.length > 0) {
    const id = selection.agentBricksToolId;
    return toolIds.includes(id) ? toolIds : [...toolIds, id];
  }
  return toolIds.filter((t) => !isAgentBricksTool(t, selection));
}

/**
 * toolConfigs are keyed by canonical tool NAME (e.g. "GenieTool"), but a
 * generated agent/task references tools by ID. Resolve each tool entry through
 * toolNameMap so the override attaches under the name the backend looks up
 * (task_tool_configs.get(tool_name)). Without this, a Genie space picked in
 * the chat never reaches the tool ("Genie space ID is not configured").
 */
function applicableToolConfigs(tools: string[], selection: ToolSelection): Record<string, Record<string, unknown>> {
  const applicable: Record<string, Record<string, unknown>> = {};
  const { toolConfigs, toolNameMap } = selection;
  if (!toolConfigs) return applicable;
  tools.forEach((t) => {
    const name = toolNameMap[String(t)] || String(t);
    if (toolConfigs[name]) applicable[name] = toolConfigs[name];
  });
  return applicable;
}

/**
 * The tool_configs an agent or task carries: the overrides for the tools it
 * lists, plus the chat's MCP and Agent Bricks selections.
 *
 * MCP servers go on EVERY agent AND task via tool_configs.MCP_SERVERS — the
 * backend MCP integration resolves the names against the registered servers.
 * Tasks need it too: CrewAI replaces the agent's tools with the task's own
 * whenever a task lists any, which would mask the agent-level MCP tools.
 * Agent Bricks endpoints configure the AgentBricksTool (it uses the first when
 * given a list).
 */
function selectionToolConfigs(tools: string[], selection: ToolSelection): Record<string, Record<string, unknown>> {
  const configs = applicableToolConfigs(tools, selection);
  if (selection.mcpServers.length > 0) {
    configs.MCP_SERVERS = { servers: selection.mcpServers };
  }
  if (selection.agentBricksEndpoints.length > 0) {
    configs.AgentBricksTool = { endpointName: selection.agentBricksEndpoints };
  }
  return configs;
}

function attachToolConfigs(entry: Record<string, unknown>, tools: string[], selection: ToolSelection): void {
  const configs = selectionToolConfigs(tools, selection);
  if (Object.keys(configs).length > 0) {
    entry.tool_configs = configs;
  }
}

function buildGeneratedAgent(
  agent: Record<string, unknown>,
  selection: ToolSelection,
  memoryEnabled: boolean,
): Record<string, unknown> {
  const tools = withAgentBricksTool(stringArray(agent.tools), selection);
  const agentConfig: Record<string, unknown> = {
    role: agent.role || '',
    goal: agent.goal || '',
    backstory: agent.backstory || '',
    tools,
  };
  attachToolConfigs(agentConfig, tools, selection);
  copyDefinedFields(agentConfig, agent, GENERATED_AGENT_OPTIONAL_FIELDS);
  // "No memory" mode: force every agent to be created without memory. The
  // backend's determine_crew_memory() disables crew memory entirely when ALL
  // agents have memory:false, so nothing is recalled or persisted.
  if (!memoryEnabled) {
    agentConfig.memory = false;
  }
  return agentConfig;
}

/** A task dependency, listed by id or as `{ id }`, as the task key it names ('' when neither). */
function contextTaskKey(dep: unknown): string {
  if (typeof dep === 'string') return `task_${dep}`;
  if (typeof dep === 'object' && dep !== null && 'id' in dep) return `task_${(dep as Record<string, unknown>).id}`;
  return '';
}

function resolveTaskContext(context: unknown): string[] {
  if (!Array.isArray(context)) return [];
  return context.map(contextTaskKey).filter(Boolean);
}

/**
 * Generated task descriptions are often generic mission statements ("process
 * diverse user inquiries…"). Ground the run with the chat prompt that asked
 * for it and the attached data sources — without these, agents have no
 * concrete question and never query tools (e.g. Genie). The same blocks go on
 * every task.
 */
function taskGrounding(userRequest: string | undefined, selection: ToolSelection): string[] {
  const parts: string[] = [];
  if (userRequest) {
    parts.push(`USER REQUEST — this run exists to answer it:\n${userRequest}`);
  }
  if (selection.mcpServers.length > 0) {
    parts.push(`MCP data sources attached — query them for data questions: ${selection.mcpServers.join(', ')}`);
  }
  if (selection.agentBricksEndpoints.length > 0) {
    // The user picked a Databricks Agent Bricks agent for this run: instruct the
    // task's agent to delegate the work to it via the AgentBricksTool and return
    // its answer, rather than solving alone.
    parts.push(
      `An Agent Bricks agent is assigned to this task — use the AgentBricksTool to ` +
      `delegate the request to it and base your answer on its response: ${selection.agentBricksEndpoints.join(', ')}`,
    );
  }
  return parts;
}

function buildGeneratedTask(
  task: Record<string, unknown>,
  agentKeys: Map<string, string>,
  grounding: string[],
  selection: ToolSelection,
): Record<string, unknown> {
  const id = String(task.id || '');
  const tools = withAgentBricksTool(stringArray(task.tools), selection);
  const baseDescription = String(task.description || '');
  const taskEntry: Record<string, unknown> = {
    id,
    description: grounding.length > 0 ? `${baseDescription}\n\n${grounding.join('\n\n')}` : baseDescription,
    expected_output: task.expected_output || '',
    tools,
    context: resolveTaskContext(task.context),
    agent: agentKeys.get(String(task.agent_id || task.agent || '')) || null,
    async_execution: Boolean(task.async_execution),
    output_file: (task.output_file as string) || `output/${id}.md`,
  };
  // The generator writes an llm_guardrail for EVERY task (the prompt template
  // requires one, aligned with expected_output) and this builder used to drop
  // it, so every research/deep run executed ungated against a criterion that
  // had already been written for it. The backend reads it straight off the
  // task entry; carrying it is the whole fix.
  if (task.llm_guardrail) {
    taskEntry.llm_guardrail = task.llm_guardrail;
  }
  attachToolConfigs(taskEntry, tools, selection);
  return taskEntry;
}

export function buildCrewConfigFromGenerated(
  agents: Record<string, unknown>[],
  tasks: Record<string, unknown>[],
  options: GeneratedCrewOptions = {},
): CrewExecutionConfig {
  const { toolNameMap = {}, workspaceMemory = true, memoryEnabled = true } = options;
  const selection: ToolSelection = {
    toolConfigs: options.toolConfigs,
    toolNameMap,
    mcpServers: options.mcpServers ?? [],
    agentBricksEndpoints: options.agentBricksEndpoints ?? [],
    agentBricksToolId: resolveAgentBricksToolId(toolNameMap),
  };

  const agents_yaml: YamlEntries = {};
  // A Map, not an object: an agent id such as "constructor" must not resolve
  // to an inherited Object property.
  const agentKeys = new Map<string, string>();
  agents.forEach((agent) => {
    const id = String(agent.id || '');
    agentKeys.set(id, `agent_${id}`);
    agents_yaml[`agent_${id}`] = buildGeneratedAgent(agent, selection, memoryEnabled);
  });

  const grounding = taskGrounding(options.userRequest, selection);
  const tasks_yaml: YamlEntries = {};
  tasks.forEach((task) => {
    tasks_yaml[`task_${String(task.id || '')}`] = buildGeneratedTask(task, agentKeys, grounding, selection);
  });

  return {
    agents_yaml,
    tasks_yaml,
    inputs: options.inputs || {},
    reasoning: options.reasoning ?? false,
    model: options.model || undefined,
    execution_type: 'crew',
    schema_detection_enabled: true,
    chat_mode_type: options.chatModeType,
    // Memory scoping for chat. The backend generates its own deterministic
    // crew_id for tracing; we pass the chat session id purely as the memory
    // partition. The READ scope is controlled by `memory_workspace_scope`:
    //   - true (default): backend recalls workspace-wide (group_id) — all context;
    //   - false: backend recalls only this chat session (session_id).
    session_id: options.sessionId || undefined,
    memory_workspace_scope: workspaceMemory,
  };
}
