import type { Edge, Node } from 'reactflow';
import type { Task } from '../../../../../api/workflow/TaskService';
import type { LLMGuardrailConfig } from '../../../../../types/workflow/task';
import type { TaskNodeConfig, TaskNodeViewData } from './taskNodeTypes';

// Within this many pixels horizontally a task counts as "below" another.
const ALIGNMENT_TOLERANCE = 100;
// The knowledge search tool, by name or by its tool id.
const KNOWLEDGE_SEARCH_TOOLS = ['DatabricksKnowledgeSearchTool', '36'];

/** The agent node wired into this task on the canvas, if any. */
export const findAssignedAgentId = (taskNodeId: string, nodes: Node[], edges: Edge[]): unknown => {
  const agentNode = edges
    .filter(edge => edge.target === taskNodeId)
    .map(edge => nodes.find(node => node.id === edge.source))
    .find(node => node?.type === 'agentNode');
  return agentNode?.data?.agentId;
};

const isBelowAndAligned = (candidate: Node, current: Node): boolean =>
  candidate.position.y > current.position.y
  && Math.abs(candidate.position.x - current.position.x) < ALIGNMENT_TOLERANCE;

/** The nearest task node directly below `current`, roughly in the same column. */
export const findTaskNodeBelow = (current: Node, nodes: Node[]): Node | undefined => {
  const taskNodes = nodes.filter(node => node.type === 'taskNode');
  return taskNodes.find(taskNode => {
    if (!isBelowAndAligned(taskNode, current)) return false;
    // Check if this is the closest node that meets our criteria
    return !taskNodes.some(otherNode => otherNode.id !== taskNode.id
      && isBelowAndAligned(otherNode, current)
      && otherNode.position.y < taskNode.position.y);
  });
};

/** A task → task edge; animated so it looks different from agent-task connections. */
export const taskToTaskEdge = (sourceId: string, targetId: string): Edge => ({
  id: `${sourceId}-${targetId}`,
  source: sourceId,
  target: targetId,
  sourceHandle: 'right',
  targetHandle: 'left',
  type: 'default',
  animated: true,
});

/** The MCP servers stored in a task's tool configs. */
export const mcpServersOf = (toolConfigs: Record<string, unknown> | undefined): string[] => {
  const mcpConfig = toolConfigs?.MCP_SERVERS as { servers?: string[] } | undefined;
  if (mcpConfig && Array.isArray(mcpConfig.servers)) {
    return mcpConfig.servers;
  }
  return [];
};

/** Tool configs with the MCP server selection written in, or removed when empty. */
export const toolConfigsWithMcpServers = (
  toolConfigs: Record<string, unknown> | undefined,
  selectedMcpServers: string[],
): Record<string, unknown> => {
  const updatedToolConfigs = { ...((toolConfigs || {}) as Record<string, unknown>) };
  if (selectedMcpServers.length > 0) {
    updatedToolConfigs.MCP_SERVERS = { servers: selectedMcpServers };
  } else {
    delete updatedToolConfigs.MCP_SERVERS;
  }
  return updatedToolConfigs;
};

/** True when the task has the knowledge search tool. */
export const hasKnowledgeSearchTool = (tools: string[] | undefined): boolean | undefined =>
  tools?.includes(KNOWLEDGE_SEARCH_TOOLS[0]) || tools?.includes(KNOWLEDGE_SEARCH_TOOLS[1]);

const executionConfigFromNode = (config: TaskNodeConfig) => ({
  cache_response: config.cache_response || false,
  cache_ttl: config.cache_ttl || 3600,
  retry_on_fail: config.retry_on_fail || true,
  max_retries: config.max_retries || 3,
  timeout: config.timeout || null,
  priority: config.priority || 1,
  error_handling: (config.error_handling as Task['config']['error_handling']) || 'default',
});

const outputConfigFromNode = (config: TaskNodeConfig) => ({
  output_file: config.output_file || null,
  // output_json should be a string or null, not a boolean
  output_json: config.output_json || null,
  // Ensure output_pydantic is properly retrieved from the config
  output_pydantic: config.output_pydantic || null,
  callback: config.callback || null,
  human_input: config.human_input || false,
  condition: config.condition,
  // Use undefined instead of null for guardrail if it's not present
  guardrail: config.guardrail || undefined,
  // Only include llm_guardrail in config if user explicitly enabled it (saved in config)
  // Top-level llm_guardrail is for the suggestion - config.llm_guardrail is user's choice
  llm_guardrail: config.llm_guardrail ?? null,
  markdown: config.markdown || false
});

/** Converts the node data to the task TaskForm edits. */
export const taskFormDataFromNode = (data: TaskNodeViewData): Task => {
  const config = data.config ?? {};
  // Get llm_guardrail from top-level data first, then fallback to config
  // The dispatcher stores it at top-level, but user edits may store it in config
  const llmGuardrail = (data as unknown as { llm_guardrail?: LLMGuardrailConfig }).llm_guardrail
    || config.llm_guardrail
    || null;
  return {
    id: data.taskId,
    name: data.label,
    description: data.description || '',
    expected_output: data.expected_output || '',
    tools: data.tools || [],
    tool_configs: data.tool_configs || {},  // Include tool_configs
    agent_id: null,  // Assignment is the canvas edge; null leaves the row's agent_id as it is
    async_execution: data.async_execution || false,
    context: data.context || [],
    markdown: config.markdown || false,
    // Include llm_guardrail at top level for TaskForm's suggestedGuardrail state
    llm_guardrail: llmGuardrail,
    config: { ...executionConfigFromNode(config), ...outputConfigFromNode(config) },
  };
};

type SavedTask = Pick<Task, 'id' | 'name' | 'tools'> & Partial<Omit<Task, 'id' | 'name' | 'tools' | 'config'>> & {
  config?: Partial<Task['config']>;
};

// Prioritize the saved task's top-level markdown over its config.
const savedMarkdown = (savedTask: SavedTask): boolean =>
  savedTask.markdown !== undefined ? savedTask.markdown : (savedTask.config?.markdown || false);

/** The node data after a save: the saved task's fields over what the node held. */
export const nodeDataFromSavedTask = (nodeData: Record<string, unknown>, savedTask: SavedTask) => ({
  ...nodeData,
  taskId: savedTask.id,  // Sync taskId so future saves update instead of creating duplicates
  label: savedTask.name,
  description: savedTask.description,
  expected_output: savedTask.expected_output,
  tools: savedTask.tools,
  tool_configs: savedTask.tool_configs || {},  // Include tool_configs from saved task
  async_execution: savedTask.async_execution,
  context: savedTask.context,
  markdown: savedMarkdown(savedTask),
  // Ensure all config values are preserved
  config: {
    ...(nodeData.config as Record<string, unknown>), // Preserve existing config structure
    ...savedTask.config, // Override with saved task config
    // Explicitly preserve these important fields
    output_pydantic: savedTask.config?.output_pydantic || null,
    output_json: savedTask.config?.output_json || null,
    output_file: savedTask.config?.output_file || null,
    callback: savedTask.config?.callback || null,
    guardrail: savedTask.config?.guardrail || undefined,
    // Include llm_guardrail for LLM-based validation
    llm_guardrail: savedTask.config?.llm_guardrail || null,
    // Force markdown to be included in config - use the same value as top-level
    markdown: savedMarkdown(savedTask),
  },
});

/** Shown when persisting a quick tool/MCP selection failed. */
export const toolSelectionSaveFailedMessage = (label: string, err: unknown): string =>
  `Could not save the tool/MCP selection for "${label}": ` +
  `${err instanceof Error ? err.message : String(err)}. ` +
  `The selection is only on the canvas — reopen the task and save it before running.`;

/** Shown when a quick tool/MCP selection is made on a task never saved. */
export const unsavedTaskSelectionMessage = (label: string): string =>
  `"${label}" has not been saved yet, so its tool/MCP selection exists only on the canvas. ` +
  `Open the task and save it to keep the selection.`;
