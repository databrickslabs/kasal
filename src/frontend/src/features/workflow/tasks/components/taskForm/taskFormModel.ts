/**
 * TaskForm's data: the form state built from a task, the rules it is checked
 * against, and the task built back from it on save.
 */
import type { Task } from '../../../../../api/workflow/TaskService';
import type { Agent } from '../../../../../types/workflow/agent';
import type { AdvancedConfig, LLMGuardrailConfig } from '../../../../../types/workflow/task';
import {
  withGenieToolConfig,
  withMcpServersConfig,
  withObjectToolConfig,
  withoutToolConfig,
  type GenieSpace,
  type ToolConfigs,
} from '../../../shared/entityForm/toolConfigModel';

export interface TaskFormTool {
  id: number;
  title: string;
  description: string;
  icon: string;
  enabled?: boolean;
}

export interface TaskFormProps {
  initialData?: Task;
  onCancel?: () => void;
  onTaskSaved?: (task: Task) => void;
  onSubmit?: (task: Task) => Promise<void>;
  isEdit?: boolean;
  tools: TaskFormTool[];
  hideTitle?: boolean;
  isCreateMode?: boolean;
  agent?: Agent;  // Agent associated with this task (for showing knowledge sources)
}

/** A selected AgentBricks serving endpoint. */
export type AgentBricksEndpoint = GenieSpace;

export type IsToolSelected = (title: string) => boolean;

// Tools whose configuration is a plain object stored under the tool's title
// in `tool_configs`. GenieTool, AgentBricksTool and MCP_SERVERS are absent on
// purpose — their config is a selection or a list, not an object, so they are
// handled individually below.
export const TOOL_CONFIG_KEYS = [
  'PerplexityTool',
  'SerperDevTool',
  'Measure Conversion Pipeline',
  'Power BI Hierarchies Tool',
  'Power BI Field Parameters & Calculation Groups Tool',
  'Power BI Report References Tool',
  'Power BI DAX Executor',
  'UC Metric View Generator',
  'Pipeline Config Generator',
  'UCMV Drift Monitor',
] as const;

// Tools whose config the form also holds in a state of its own, loaded from
// the saved task once and kept in step with `tool_configs` on every change.
export const MIRRORED_CONFIG_KEYS = [
  'Genie Space Generator',
  'Metric View Deployer',
  'UCMV Genie Space Config Generator',
  'PBI Visual-UCMV Mapper',
  'Databricks Dashboard Creator',
] as const;

export type MirroredConfigKey = typeof MIRRORED_CONFIG_KEYS[number];

type TaskConfig = Task['config'];

const DEFAULT_TASK_CONFIG: TaskConfig = {
  cache_response: false,
  cache_ttl: 3600,
  retry_on_fail: true,
  max_retries: 3,
  timeout: null,
  priority: 1,
  error_handling: 'default',
  output_file: null,
  output_json: null,
  output_pydantic: null,
  callback: null,
  callback_config: null,
  human_input: false,
  guardrail: null,
  llm_guardrail: null,
  markdown: false
};

const runConfigFrom = (config: TaskConfig) => ({
  cache_response: config.cache_response ?? false,
  cache_ttl: config.cache_ttl ?? 3600,
  retry_on_fail: config.retry_on_fail ?? true,
  max_retries: config.max_retries ?? 3,
  timeout: config.timeout ?? null,
  priority: config.priority ?? 1,
  error_handling: config.error_handling ?? 'default',
  human_input: config.human_input ?? false,
  condition: config.condition,
});

const outputConfigFrom = (config: TaskConfig) => ({
  output_file: config.output_file ?? null,
  output_json: config.output_json ?? null,
  output_pydantic: config.output_pydantic ?? null,
  callback: config.callback ?? null,
  callback_config: config.callback_config ?? null,
  guardrail: config.guardrail ?? null,
  llm_guardrail: config?.llm_guardrail ?? null,
  markdown: config.markdown ?? false
});

/** The form state for a task, or for a new one. */
export const initialTaskFormData = (initialData?: Task): Task => ({
  id: initialData?.id ?? '',
  name: initialData?.name ?? '',
  description: initialData?.description ?? '',
  expected_output: initialData?.expected_output ?? '',
  tools: initialData?.tools ?? [],
  agent_id: initialData?.agent_id ?? null,
  async_execution: initialData?.async_execution !== undefined ? Boolean(initialData.async_execution) : false,
  context: initialData?.context ?? [],
  markdown: initialData?.markdown === true || String(initialData?.markdown) === 'true',
  config: initialData?.config
    ? { ...runConfigFrom(initialData.config), ...outputConfigFrom(initialData.config) }
    : { ...DEFAULT_TASK_CONFIG },
});

/** The LLM-suggested guardrail (from dispatcher), wherever the task carries it. */
export const suggestedGuardrailOf = (initialData?: Task): LLMGuardrailConfig | null =>
  (initialData as unknown as { llm_guardrail?: LLMGuardrailConfig })?.llm_guardrail
  || initialData?.config?.llm_guardrail
  || null;

/** The guardrail a task starts with when its toggle is switched on. */
export const startingGuardrail = (suggested: LLMGuardrailConfig | null): LLMGuardrailConfig =>
  suggested || {
    description: 'Validate the task output for accuracy and completeness',
  };

/** The guardrail with one field changed. */
export const withGuardrailField = (
  current: LLMGuardrailConfig,
  field: keyof LLMGuardrailConfig,
  value: string,
): LLMGuardrailConfig => ({
  ...current,
  // An empty model selection means "use the run's model" — store it as
  // undefined so the backend inherits the chat-input model.
  [field]: field === 'llm_model' && !value ? undefined : value,
});

/** The task with some of its config replaced. */
export const withTaskConfig = (task: Task, patch: Partial<TaskConfig>): Task => ({
  ...task,
  config: {
    ...task.config,
    ...patch
  }
});

export type AdvancedConfigValue = string | number | boolean | null | Record<string, unknown>;

/** The task after an Advanced Configuration field changed. */
export const applyAdvancedConfigChange = (prev: Task, field: string, value: AdvancedConfigValue): Task => {
  // Handle special fields that exist at the top level of formData
  if (field === 'async_execution') {
    return {
      ...prev,
      async_execution: value === undefined ? false : Boolean(value)
    };
  }

  // Debug logging for callback_config updates
  if (field === 'callback_config') {
    console.log('TaskForm - Updating callback_config:', value);
  }

  // Create updated config for all other fields
  return withTaskConfig(prev, {
    [field]: field === 'condition' ? (value ? 'is_data_missing' : undefined) : value,
  });
};

/** Why the task cannot be saved yet, or null when it can. */
export const taskSaveValidationError = (
  formData: Task,
  isToolSelected: IsToolSelected,
  genieSpace: GenieSpace | null,
  agentBricksEndpoint: AgentBricksEndpoint | null,
): string | null => {
  if (!formData.name.trim()) return 'Task name is required';
  // If GenieTool is selected, ensure a Genie Space is specified
  if (isToolSelected('GenieTool') && !genieSpace) {
    return 'Please select a Genie Space when GenieTool is selected';
  }
  // If AgentBricksTool is selected, ensure an endpoint is specified
  if (isToolSelected('AgentBricksTool') && !agentBricksEndpoint) {
    return 'Please select an AgentBricks Endpoint when AgentBricksTool is selected';
  }
  return null;
};

/** The AgentBricks endpoint a saved config names, under either key spelling. */
export const agentBricksEndpointFromToolConfigs = (toolConfigs: ToolConfigs): AgentBricksEndpoint | null => {
  const agentBricksConfig = toolConfigs.AgentBricksTool as Record<string, unknown>;
  if (!agentBricksConfig) return null;
  const endpointName = agentBricksConfig.endpointName || agentBricksConfig.endpoint_name;
  return endpointName && typeof endpointName === 'string' ? { id: endpointName, name: endpointName } : null;
};

const withAgentBricksToolConfig = (
  configs: ToolConfigs,
  endpoint: AgentBricksEndpoint | null,
  toolSelected: boolean,
): ToolConfigs => {
  if (endpoint && toolSelected) {
    return { ...configs, AgentBricksTool: { endpointName: endpoint.name } };
  }
  // Remove AgentBricksTool config if no endpoint selected
  return endpoint ? configs : withoutToolConfig(configs, 'AgentBricksTool');
};

/** The selections TaskForm keeps beside `tool_configs`. */
export interface TaskToolSelections {
  toolConfigs: ToolConfigs;
  genieSpace: GenieSpace | null;
  agentBricksEndpoint: AgentBricksEndpoint | null;
  mcpServers: string[];
}

/** Build tool_configs for tools that need configuration. */
export const buildTaskToolConfigs = (selections: TaskToolSelections, isToolSelected: IsToolSelected): ToolConfigs => {
  let configs: ToolConfigs = { ...selections.toolConfigs };
  // Tool configs, one rule for all of them: keep a config when its tool is
  // still selected and it holds something, drop it when the tool is not.
  for (const key of TOOL_CONFIG_KEYS) {
    const config = selections.toolConfigs[key] as Record<string, unknown> | undefined;
    configs = withObjectToolConfig(configs, key, config, isToolSelected(key));
  }
  configs = withGenieToolConfig(configs, selections.genieSpace, isToolSelected('GenieTool'));
  configs = withAgentBricksToolConfig(configs, selections.agentBricksEndpoint, isToolSelected('AgentBricksTool'));
  return withMcpServersConfig(configs, selections.mcpServers);
};

/** The task to send to the API. */
export const cleanTaskForSave = (formData: Task, toolConfigs: ToolConfigs): Task => {
  // Keep top-level markdown and config.markdown in step
  const markdown = formData.config.markdown ?? formData.markdown;
  const llmGuardrail = formData.config.llm_guardrail ?? null;
  return {
    ...formData,
    context: Array.from(formData.context),
    tool_configs: toolConfigs, // {} on purpose: undefined is dropped from JSON, leaving stale MCP servers in the DB
    markdown,
    // Sync llm_guardrail to top-level for database persistence
    llm_guardrail: llmGuardrail,
    config: {
      ...formData.config,
      condition: formData.config.condition === 'is_data_missing' ? 'is_data_missing' : undefined,
      callback: formData.config.callback,
      callback_config: formData.config.callback_config,
      output_pydantic: formData.config.output_pydantic,
      markdown,
      llm_guardrail: llmGuardrail
    }
  };
};

const advancedRunConfig = (formData: Task) => ({
  async_execution: formData.async_execution,
  cache_response: formData.config?.cache_response || false,
  cache_ttl: formData.config?.cache_ttl || 3600,
  context: formData.context || [],
  dependencies: [],
  error_handling: formData.config?.error_handling || 'default',
  human_input: formData.config?.human_input || false,
  max_retries: formData.config?.max_retries || 3,
  priority: formData.config?.priority || 1,
  retry_on_fail: formData.config?.retry_on_fail || true,
  timeout: formData.config?.timeout || null,
  condition: formData.config?.condition,
});

const advancedOutputConfig = (formData: Task) => ({
  callback: formData.config?.callback || null,
  callback_config: formData.config?.callback_config || null,
  output_file: null,
  output_json: formData.config?.output_json || null,
  output_parser: null,
  output_pydantic: formData.config?.output_pydantic || null,
  guardrail: formData.config?.guardrail || null,
  llm_guardrail: formData.config?.llm_guardrail || null,
  markdown: formData.config?.markdown || false
});

/** What the Advanced Configuration section shows for the task. */
export const advancedConfigFor = (formData: Task): AdvancedConfig => ({
  ...advancedRunConfig(formData),
  ...advancedOutputConfig(formData),
});
