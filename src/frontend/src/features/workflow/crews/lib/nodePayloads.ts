/** The agent or task row that a canvas node describes, for creating it. */
import type { Node } from 'reactflow';
import { getDefaultModel } from '../../../../config/defaultModel';

type NodeData = Node['data'];

// The agent row, by AgentForm section. `||` treats an empty or zero value as
// unset; `??` keeps an explicit false.

/** Who the agent is and what it can use. */
function agentIdentity(d: NodeData) {
  return {
    name: d.name || d.label || '',
    role: d.role || '',
    goal: d.goal || '',
    backstory: d.backstory || '',
    llm: d.llm || getDefaultModel(),
    function_calling_llm: d.function_calling_llm,
    tools: d.tools || [],
    knowledge_sources: d.knowledge_sources || [],
    embedder_config: d.embedder_config,
  };
}

/** How long, how often and how many times the agent may try. */
function agentLimits(d: NodeData) {
  return {
    max_iter: d.max_iter || 25,
    max_rpm: d.max_rpm,
    max_execution_time: d.max_execution_time || 300,
    max_retry_limit: d.max_retry_limit || 3,
  };
}

/** The agent's behaviour switches. */
function agentSwitches(d: NodeData) {
  return {
    memory: d.memory ?? true,
    verbose: d.verbose || false,
    allow_delegation: d.allow_delegation || false,
    cache: d.cache ?? true,
    allow_code_execution: d.allow_code_execution || false,
    code_execution_mode: d.code_execution_mode || 'safe',
    use_system_prompt: d.use_system_prompt ?? true,
    respect_context_window: d.respect_context_window ?? true,
  };
}

export function agentPayload(d: NodeData) {
  return {
    ...agentIdentity(d),
    ...agentLimits(d),
    ...agentSwitches(d),
    system_template: d.system_template,
    prompt_template: d.prompt_template,
    response_template: d.response_template,
  };
}

/** A task's caching, retry and scheduling settings. */
function taskRunSettings(c: NodeData['config']) {
  return {
    cache_response: Boolean(c?.cache_response),
    cache_ttl: Number(c?.cache_ttl || 3600),
    retry_on_fail: Boolean(c?.retry_on_fail),
    max_retries: Number(c?.max_retries || 3),
    timeout: c?.timeout ? Number(c.timeout) : null,
    priority: Number(c?.priority || 1),
    error_handling: (c?.error_handling || 'default') as 'default' | 'retry' | 'ignore' | 'fail',
    human_input: Boolean(c?.human_input),
  };
}

/** Where a task's result goes. */
function taskOutputs(c: NodeData['config']) {
  return {
    output_file: c?.output_file || null,
    output_json: c?.output_json || null,
    output_pydantic: c?.output_pydantic || null,
    callback: c?.callback || null,
  };
}

/** What gates and shapes a task's result. */
function taskChecks(d: NodeData) {
  const c = d.config;
  return {
    condition: c?.condition === 'is_data_missing' ? 'is_data_missing' : undefined,
    guardrail: c?.guardrail || null,
    // Config is source of truth for user's choice (null = disabled)
    // Only fall back to top-level if config is undefined (never set)
    llm_guardrail: c?.llm_guardrail !== undefined
      ? c.llm_guardrail
      : (d.task?.config?.llm_guardrail ?? null),
    markdown: c?.markdown === true || c?.markdown === 'true' || d.markdown === true || d.markdown === 'true',
  };
}

export function taskPayload(d: NodeData, agentId: string | null) {
  return {
    name: String(d.label || ''),
    description: String(d.description || ''),
    expected_output: String(d.expected_output || ''),
    tools: (d.tools || []).map((tool: unknown) => String(tool)),
    agent_id: agentId,
    async_execution: Boolean(d.async_execution),
    context: (d.context || []).map((item: unknown) => String(item)),
    config: { ...taskRunSettings(d.config), ...taskOutputs(d.config), ...taskChecks(d) },
  };
}
