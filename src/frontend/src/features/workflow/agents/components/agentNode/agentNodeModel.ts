import type { Edge, Node } from 'reactflow';
import type { Agent } from '../../../../../api/workflow/AgentService';
import type { EmbedderConfig, KnowledgeSource } from '../../../../../types/workflow/agent';

export interface AgentNodeData {
  agentId: string;
  label: string;
  role?: string;
  goal?: string;
  backstory?: string;
  icon?: string;
  isActive?: boolean;
  isCompleted?: boolean;
  llm?: string;
  tools?: string[];
  tool_configs?: Record<string, unknown>;  // User-specific tool configuration overrides
  function_calling_llm?: string;
  max_iter?: number;
  max_rpm?: number;
  max_execution_time?: number;
  memory?: boolean;
  verbose?: boolean;
  allow_delegation?: boolean;
  cache?: boolean;
  system_template?: string;
  prompt_template?: string;
  response_template?: string;
  allow_code_execution?: boolean;
  code_execution_mode?: string;
  max_retry_limit?: number;
  use_system_prompt?: boolean;
  respect_context_window?: boolean;
  embedder_config?: Record<string, unknown>;
  knowledge_sources?: KnowledgeSource[];
  loading?: boolean;
  error?: boolean;
  errorMessage?: string;
  [key: string]: unknown; // For flexibility with other properties
}

const numberOrUndefined = (value: unknown): number | undefined =>
  typeof value === 'number' ? value : undefined;

const identityFromNodeData = (data: AgentNodeData) => ({
  id: undefined,
  name: String(data.label || data.name || ''),
  role: String(data.role || ''),
  goal: String(data.goal || ''),
  backstory: String(data.backstory || ''),
  llm: String(data.llm || ''),
  tools: data.tools || [],
});

const behaviourFromNodeData = (data: AgentNodeData) => ({
  max_iter: data.max_iter || 25,
  verbose: data.verbose || false,
  allow_delegation: data.allow_delegation || false,
  cache: data.cache || true,
  allow_code_execution: data.allow_code_execution || false,
  code_execution_mode: (data.code_execution_mode === 'unsafe' ? 'unsafe' : 'safe') as 'safe' | 'unsafe',
  memory: data.memory,
  tool_configs: data.tool_configs,
});

const modelSettingsFromNodeData = (data: AgentNodeData) => ({
  temperature: numberOrUndefined(data.temperature),
  // max_tokens is NOT read from node data: older code stamped it there.
  thinking_budget_tokens: numberOrUndefined(data.thinking_budget_tokens),
  execution_effort: data.execution_effort as Agent['execution_effort'],
  thinking_effort: typeof data.thinking_effort === 'string' ? data.thinking_effort : undefined,
  function_calling_llm: data.function_calling_llm,
  max_rpm: data.max_rpm,
  max_execution_time: data.max_execution_time,
  embedder_config: data.embedder_config as EmbedderConfig | undefined,
  knowledge_sources: data.knowledge_sources,
});

/**
 * An editable agent built from the node itself, for a node with no agent id
 * (a new, unsaved agent). The label becomes the agent's name.
 */
export const agentFromNodeData = (data: AgentNodeData): Agent => ({
  ...identityFromNodeData(data),
  ...behaviourFromNodeData(data),
  ...modelSettingsFromNodeData(data),
});

/** The node data fields a saved agent writes back onto its node. */
export const nodeDataFromAgent = (updatedAgent: Agent) => ({
  label: updatedAgent.name,
  role: updatedAgent.role,
  goal: updatedAgent.goal,
  backstory: updatedAgent.backstory,
  tools: updatedAgent.tools,
  tool_configs: updatedAgent.tool_configs || {},  // Include tool_configs
  llm: updatedAgent.llm,
  function_calling_llm: updatedAgent.function_calling_llm,
  max_iter: updatedAgent.max_iter,
  max_rpm: updatedAgent.max_rpm,
  max_execution_time: updatedAgent.max_execution_time,
  memory: updatedAgent.memory,
  verbose: updatedAgent.verbose,
  allow_delegation: updatedAgent.allow_delegation,
  cache: updatedAgent.cache,
  system_template: updatedAgent.system_template,
  prompt_template: updatedAgent.prompt_template,
  response_template: updatedAgent.response_template,
  allow_code_execution: updatedAgent.allow_code_execution,
  code_execution_mode: updatedAgent.code_execution_mode,
  max_retry_limit: updatedAgent.max_retry_limit,
  use_system_prompt: updatedAgent.use_system_prompt,
  respect_context_window: updatedAgent.respect_context_window,
  embedder_config: updatedAgent.embedder_config,
  knowledge_sources: updatedAgent.knowledge_sources,
  // Per-agent LLM overrides: keep the node in step with the saved
  // agent, or the next run's payload carries the pre-edit values.
  temperature: updatedAgent.temperature,
  max_tokens: updatedAgent.max_tokens,
  thinking_budget_tokens: updatedAgent.thinking_budget_tokens,
  thinking_effort: updatedAgent.reasoning_effort ?? updatedAgent.thinking_effort,
  execution_effort: updatedAgent.execution_effort,
});

/** The topmost task node nothing feeds into yet, if any. */
export const firstUnconnectedTaskNode = (nodes: Node[], edges: Edge[]): Node | undefined => {
  const availableTaskNodes = nodes
    .filter(node => node.type === 'taskNode')
    .filter(taskNode => !edges.some(edge => edge.target === taskNode.id));
  return [...availableTaskNodes].sort((a, b) => a.position.y - b.position.y)[0];
};

/** An agent → task edge on the handles the current layout shows. */
export const agentToTaskEdge = (agentNodeId: string, taskNodeId: string, layoutOrientation?: string): Edge => ({
  id: `${agentNodeId}-${taskNodeId}`,
  source: agentNodeId,
  target: taskNodeId,
  sourceHandle: layoutOrientation === 'vertical' ? 'bottom' : 'right',
  targetHandle: layoutOrientation === 'vertical' ? 'top' : 'left',
  type: 'default',
});

/** The memory badge tooltip: which embeddings back the agent's memory. */
export const memoryTooltip = (embedderConfig: Record<string, unknown> | undefined): string =>
  `Memory: ${embedderConfig?.provider ? `${embedderConfig.provider} embeddings` : 'OpenAI embeddings (default)'}`;
