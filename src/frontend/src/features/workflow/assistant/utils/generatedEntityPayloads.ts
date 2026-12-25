/**
 * What the assistant generated, as the rows POST /agents and POST /tasks
 * create, plus the pieces of a failed save the chat reports back.
 */
import type { Edge, Node } from 'reactflow';
import type { Agent } from '../../../../types/workflow/agent';
import type { GeneratedAgent, GeneratedTask } from '../types/index';

type AdvancedConfig = Record<string, unknown>;

/** Iteration, rate and retry limits; a missing or zero value takes the default. */
function agentLimits(cfg: AdvancedConfig) {
  return {
    max_iter: (cfg.max_iter as number) || 25,
    max_rpm: (cfg.max_rpm as number) || 10,
    max_execution_time: (cfg.max_execution_time as number) || undefined,
    max_retry_limit: (cfg.max_retry_limit as number) || 2,
  };
}

/** On/off switches. The `??` ones default ON, so only an explicit false turns them off. */
function agentSwitches(cfg: AdvancedConfig) {
  return {
    verbose: (cfg.verbose as boolean) || false,
    allow_delegation: (cfg.allow_delegation as boolean) || false,
    cache: (cfg.cache as boolean) ?? true,
    allow_code_execution: (cfg.allow_code_execution as boolean) || false,
    code_execution_mode: (cfg.code_execution_mode as 'safe' | 'unsafe') || 'safe',
    use_system_prompt: (cfg.use_system_prompt as boolean) ?? true,
    respect_context_window: (cfg.respect_context_window as boolean) ?? true,
    memory: (cfg.memory as boolean) ?? true,
  };
}

/** Prompt templates and the function-calling model; blank means "not set". */
function agentTemplates(cfg: AdvancedConfig) {
  return {
    system_template: (cfg.system_template as string) || undefined,
    prompt_template: (cfg.prompt_template as string) || undefined,
    response_template: (cfg.response_template as string) || undefined,
    function_calling_llm: (cfg.function_calling_llm as string) || undefined,
  };
}

/** The embedder, defaulting the provider and model the backend expects. */
function agentEmbedderConfig(cfg: AdvancedConfig) {
  const embedder = cfg.embedder_config as
    | { provider?: string; config?: { model?: string } & Record<string, unknown> }
    | undefined;
  if (!embedder) return undefined;
  return {
    provider: embedder.provider || 'databricks',
    config: {
      model: embedder.config?.model || 'databricks-gte-large-en',
      ...(embedder.config || {}),
    },
  };
}

/** The agent row to create from a generated agent. */
export function buildAgentPayload(agentData: GeneratedAgent, selectedModel: string) {
  const cfg: AdvancedConfig = agentData.advanced_config || {};
  return {
    name: agentData.name,
    role: agentData.role,
    goal: agentData.goal,
    backstory: agentData.backstory,
    llm: agentData.advanced_config?.llm || selectedModel,
    tools: agentData.tools || [],
    ...agentLimits(cfg),
    ...agentSwitches(cfg),
    ...agentTemplates(cfg),
    embedder_config: agentEmbedderConfig(cfg),
    knowledge_sources: (cfg.knowledge_sources as Agent['knowledge_sources']) || [],
  };
}

/** Tool names, whether the generator sent names or `{ name }` objects. */
export function normalizeTaskTools(tools: GeneratedTask['tools']): string[] {
  return (tools || [])
    .map((tool: string | { name: string }) => {
      if (typeof tool === 'string') return tool;
      if (tool && typeof tool === 'object' && 'name' in tool) return tool.name;
      return '';
    })
    .filter(Boolean);
}

/** `output_json` as the string the backend stores. */
function outputJsonString(value: unknown): string | null {
  if (!value) return null;
  return typeof value === 'string' ? value : JSON.stringify(value);
}

/**
 * The task config. `llm_guardrail` is deliberately absent: it stays on the
 * node as a suggestion until the user turns its toggle on.
 */
function buildTaskConfig(cfg: AdvancedConfig) {
  return {
    cache_response: false,
    cache_ttl: 3600,
    retry_on_fail: true,
    max_retries: 3,
    timeout: null,
    priority: 1,
    error_handling: 'default' as const,
    output_file: (cfg.output_file as string) || null,
    output_json: outputJsonString(cfg.output_json),
    output_pydantic: (cfg.output_pydantic as string) || null,
    callback: (cfg.callback as string) || null,
    human_input: Boolean(cfg.human_input) || false,
    markdown: Boolean(cfg.markdown) || false,
  };
}

/** The task row to create from a generated task, assigned to `agentId`. */
export function buildTaskPayload(taskData: GeneratedTask, agentId: string) {
  const cfg: AdvancedConfig = taskData.advanced_config || {};
  return {
    name: taskData.name,
    description: taskData.description,
    expected_output: taskData.expected_output,
    tools: normalizeTaskTools(taskData.tools),
    agent_id: agentId,
    async_execution: Boolean(cfg.async_execution) || false,
    markdown: Boolean(cfg.markdown) || false,
    context: [],
    config: buildTaskConfig(cfg),
  };
}

/**
 * The agent a newly generated task goes to: the first agent with no task yet,
 * else the first agent. Empty when the canvas has no agent.
 */
export function pickAssignedAgentId(nodes: Node[], edges: Edge[]): string {
  const agentNodes = nodes.filter(n => n.type === 'agentNode');
  if (agentNodes.length === 0) return '';
  const hasTask = (agentNode: Node) =>
    edges.some(edge => edge.source === agentNode.id && nodes.find(n => n.id === edge.target)?.type === 'taskNode');
  const chosen = agentNodes.find(agentNode => !hasTask(agentNode)) || agentNodes[0];
  return chosen.data.agentId || '';
}

/** `: <reason>` for the chat's save-failure message, or empty when there is none. */
export function saveErrorDetail(error: unknown): string {
  if (error instanceof Error) return `: ${error.message}`;
  if (typeof error !== 'object' || error === null) return '';
  const data = (error as { response?: { data?: { detail?: string; message?: string } } }).response?.data;
  if (data?.detail) return `: ${data.detail}`;
  if (data?.message) return `: ${data.message}`;
  return '';
}
