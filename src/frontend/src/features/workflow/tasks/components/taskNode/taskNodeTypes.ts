import type { Task } from '../../../../../api/workflow/TaskService';
import type { LLMGuardrailConfig } from '../../../../../types/workflow/task';

export interface TaskNodeData {
  label?: string;
  name?: string;
  taskId?: string;
  tools?: string[];
  tool_configs?: Record<string, unknown>;  // User-specific tool configuration overrides
  context?: string[];
  async_execution?: boolean;
  config?: {
    cache_response?: boolean;
    cache_ttl?: number;
    retry_on_fail?: boolean;
    max_retries?: number;
    timeout?: number | null;
    priority?: number;
    error_handling?: string;
    output_file?: string | null;
    output_json?: string | null;
    output_pydantic?: string | null;
    callback?: string | null;
    human_input?: boolean;
    condition?: string;
    guardrail?: string;
    llm_guardrail?: LLMGuardrailConfig | null;
    markdown?: boolean;
  };
  description?: string;
  expected_output?: string;
  loading?: boolean;
  error?: boolean;
  errorMessage?: string;
}

/** The node config TaskNode reads; every field is optional on the canvas. */
export interface TaskNodeConfig {
  cache_response?: boolean;
  cache_ttl?: number;
  retry_on_fail?: boolean;
  max_retries?: number;
  timeout?: number | null;
  priority?: number;
  error_handling?: string;
  output_file?: string | null;
  output_json?: string | null;
  output_pydantic?: string | null;
  callback?: string | null;
  human_input?: boolean;
  condition?: string;
  guardrail?: string | null;
  llm_guardrail?: LLMGuardrailConfig | null;
  markdown?: boolean;
}

/** The data React Flow hands a task node. */
export interface TaskNodeViewData {
  label: string;
  description?: string;
  expected_output?: string;
  tools?: string[];
  tool_configs?: Record<string, unknown>;  // User-specific tool configuration overrides
  icon?: string;
  taskId: string;
  onEdit?: (task: Task) => void;
  async_execution?: boolean;
  context?: string[];
  callback?: string | null;
  loading?: boolean;
  error?: boolean;
  errorMessage?: string;
  config?: TaskNodeConfig;
}
