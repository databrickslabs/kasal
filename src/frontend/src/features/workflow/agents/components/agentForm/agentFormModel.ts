/**
 * AgentForm's data: the form state built from an agent, and the agent built
 * back from the form on save.
 */
import { getDefaultModel } from '../../../../../config/defaultModel';
import { DefaultMemoryBackendService } from '../../../../../api/memory/DefaultMemoryBackendService';
import type { Agent, AgentFormProps, KnowledgeSource, Tool } from '../../../../../types/workflow/agent';
import type { PerplexityConfig, SerperConfig } from '../../../../../types/workflow/config';
import {
  hasSelectedTool,
  withGenieToolConfig,
  withMcpServersConfig,
  withObjectToolConfig,
  type GenieSpace,
  type ToolConfigs,
} from '../../../shared/entityForm/toolConfigModel';

// Default fallback model when API is down
export const DEFAULT_FALLBACK_MODEL = {
  [getDefaultModel()]: {
    name: getDefaultModel(),
    temperature: 0.7,
    context_window: 128000,
    max_output_tokens: 4096,
    enabled: true
  }
};

export type AgentFormData = Omit<Agent, 'id' | 'created_at'> & {
  id?: string;
  /**
   * Per-agent thinking overrides. Blank inherits the model's workspace default,
   * the same contract as `temperature` above. Which one is settable depends on
   * the selected model (`thinking_mode`): a token budget for Claude 4.1–4.6, an
   * effort level for 4.7+/5/Fable and for the GPT-5 and Gemini families.
   */
  thinking_budget_tokens?: number;
  thinking_effort?: string;
};

export type AgentFormValue =
  string | number | boolean | string[] | undefined | Record<string, unknown> | KnowledgeSource[];

type InitialAgent = AgentFormProps['initialData'];

const identityFields = (initialData: InitialAgent) => ({
  name: initialData?.name || '',
  role: initialData?.role || '',
  goal: initialData?.goal || '',
  backstory: initialData?.backstory || '',
});

const modelFields = (initialData: InitialAgent) => ({
  llm: initialData?.llm || getDefaultModel(),
  temperature: initialData?.temperature || undefined,
  max_tokens: initialData?.max_tokens ?? undefined,
  execution_effort: initialData?.execution_effort ?? null,
  thinking_budget_tokens: initialData?.thinking_budget_tokens,
  thinking_effort: initialData?.reasoning_effort ?? initialData?.thinking_effort,
  function_calling_llm: initialData?.function_calling_llm || undefined,
});

const capabilityFields = (initialData: InitialAgent) => ({
  tools: initialData?.tools ? initialData.tools.map(id => String(id)) : [],
  skills: initialData?.skills ?? [],
  allow_code_execution: initialData?.allow_code_execution || false,
  code_execution_mode: initialData?.code_execution_mode || 'safe',
});

const executionFields = (initialData: InitialAgent) => ({
  max_iter: initialData?.max_iter || 25,
  max_rpm: initialData?.max_rpm ?? 10,
  max_execution_time: initialData?.max_execution_time || 300,
  max_retry_limit: initialData?.max_retry_limit || 3,
});

const behaviourFields = (initialData: InitialAgent) => ({
  memory: initialData?.memory ?? true,
  verbose: initialData?.verbose ?? false,
  allow_delegation: initialData?.allow_delegation || false,
  cache: initialData?.cache ?? true,
  use_system_prompt: initialData?.use_system_prompt || true,
  respect_context_window: initialData?.respect_context_window || true,
  inject_date: initialData?.inject_date ?? true,  // Default to true for date awareness
  date_format: initialData?.date_format || undefined,
});

const templateFields = (initialData: InitialAgent) => ({
  system_template: initialData?.system_template || undefined,
  prompt_template: initialData?.prompt_template || undefined,
  response_template: initialData?.response_template || undefined,
});

const memoryFields = (initialData: InitialAgent) => {
  // Get default memory backend config if not editing an existing agent
  const defaultMemoryBackend = !initialData?.id
    ? DefaultMemoryBackendService.getInstance().getDefaultConfig()
    : undefined;
  return {
    embedder_config: initialData?.embedder_config || {
      provider: 'databricks',
      config: {
        model: 'databricks-gte-large-en'
      }
    },
    knowledge_sources: initialData?.knowledge_sources || [],
    memory_backend_config: initialData?.memory_backend_config || defaultMemoryBackend || undefined,
  };
};

/** The form state for an agent, or for a new one. */
export const initialAgentFormData = (initialData: InitialAgent): AgentFormData => {
  const data = {
    ...identityFields(initialData),
    ...modelFields(initialData),
    ...capabilityFields(initialData),
    ...executionFields(initialData),
    ...behaviourFields(initialData),
    ...templateFields(initialData),
    ...memoryFields(initialData),
  };
  return initialData?.id ? { ...data, id: initialData.id } : data;
};

/** The tool selections AgentForm keeps beside the form data. */
export interface AgentToolSelections {
  toolConfigs: ToolConfigs;
  genieSpace: GenieSpace | null;
  perplexityConfig: PerplexityConfig;
  serperConfig: SerperConfig;
  mcpServers: string[];
}

/** Build tool_configs for tools that need configuration. */
const agentToolConfigs = (toolIds: string[], selections: AgentToolSelections, tools: Tool[]): ToolConfigs => {
  const selected = (title: string) => hasSelectedTool(toolIds, tools, title);
  let configs = withGenieToolConfig({ ...selections.toolConfigs }, selections.genieSpace, selected('GenieTool'));
  configs = withObjectToolConfig(configs, 'PerplexityTool', selections.perplexityConfig, selected('PerplexityTool'));
  configs = withObjectToolConfig(configs, 'SerperDevTool', selections.serperConfig, selected('SerperDevTool'));
  return withMcpServersConfig(configs, selections.mcpServers);
};

/** A file source with its fileInfo, a placeholder when it has none. */
const withFileInfo = (source: KnowledgeSource): KnowledgeSource => {
  // Skip non-file sources
  if (source.type === 'text' || source.type === 'url' || !source.source) {
    return source;
  }
  return {
    ...source,
    // If fileInfo doesn't exist but we have a source, add a placeholder
    fileInfo: source.fileInfo || {
      filename: source.source.split('/').pop() || '',
      path: source.source,
      exists: false,
      is_uploaded: true
    }
  } as KnowledgeSource;
};

/** The agent to send to the API for this form state. */
export const buildAgentToSave = (formData: AgentFormData, selections: AgentToolSelections, tools: Tool[]) => {
  // Make a deep copy of the formData to avoid modifying the original
  const agentToSave = JSON.parse(JSON.stringify(formData));
  // Blank means "inherit the model's max_output_tokens", and that has to reach
  // the database: JSON drops undefined, so clearing the field would otherwise
  // leave the old override in place. null is what the API clears on.
  agentToSave.max_tokens = formData.max_tokens ?? null;
  agentToSave.execution_effort = formData.execution_effort ?? null;
  agentToSave.reasoning_effort = formData.thinking_effort ?? null;
  agentToSave.thinking_budget_tokens = formData.thinking_budget_tokens ?? null;

  const toolConfigs = agentToolConfigs(agentToSave.tools, selections, tools);
  // Add tool_configs to the agent if we have any
  if (Object.keys(toolConfigs).length > 0) {
    agentToSave.tool_configs = toolConfigs;
  }

  // If memory is disabled, remove embedder_config and memory_backend_config
  if (!agentToSave.memory) {
    delete agentToSave.embedder_config;
    delete agentToSave.memory_backend_config;
  }

  // Preserve file information in knowledge sources
  if (agentToSave.knowledge_sources && agentToSave.knowledge_sources.length > 0) {
    agentToSave.knowledge_sources = agentToSave.knowledge_sources.map(withFileInfo);
  }
  return agentToSave;
};

/** The selected tool ids, as strings and without duplicates. */
export const uniqueToolIds = (value: string | string[]): string[] => {
  const selectedValues = Array.isArray(value) ? value : [value];
  // Create a new set of tools, ensuring all IDs are strings
  const newTools = selectedValues.map(id => String(id));

  // Check if any tools appear to be duplicated (different format but same ID)
  // This helps detect potential issues
  const duplicates = Array.from(new Set(newTools)).filter(id => newTools.indexOf(id) !== newTools.lastIndexOf(id));
  if (duplicates.length > 0) {
    console.warn('Duplicate tool IDs detected:', duplicates);
  }

  // Ensure uniqueness
  return Array.from(new Set(newTools));
};

/** How the Tools select labels a selected tool. */
export const selectedToolLabel = (tool: Tool | undefined, toolId: string): string => {
  if (tool) return tool.title;
  // If it's DatabricksKnowledgeSearchTool (not in DB), show friendly name
  return String(toolId) === 'DatabricksKnowledgeSearchTool' ? 'Databricks Knowledge Search Tool' : String(toolId);
};

export type AgentInputChange = (field: keyof AgentFormData, value: AgentFormValue) => void;

/** The fields a section edits, and how it reports a change. */
export interface AgentSectionProps {
  formData: AgentFormData;
  onChange: AgentInputChange;
}

/** The long text fields that open in a full-size editor. */
export type AgentTextField = 'goal' | 'backstory' | 'system_template' | 'prompt_template' | 'response_template';

export const AGENT_TEXT_DIALOGS: ReadonlyArray<{ field: AgentTextField; title: string }> = [
  { field: 'goal', title: 'Agent Goal' },
  { field: 'backstory', title: 'Agent Backstory' },
  { field: 'system_template', title: 'System Template' },
  { field: 'prompt_template', title: 'Prompt Template' },
  { field: 'response_template', title: 'Response Template' },
];
