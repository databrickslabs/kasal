/**
 * Pure rules of Configuration → Models: field parsing and validation for the
 * edit dialog, and the filtering behind the models table.
 */

import { formatModelLabel } from '../../../../../utils/modelDisplay';
import type { ModelConfig, Models } from '../../../../../types/config/models';
import { endpointError } from '../modelEndpoint';

export type EditableModel = ModelConfig & { key: string };
export type ModelField = keyof EditableModel;
export type FieldErrors = Record<string, string>;

/** The draft a brand-new model starts from. */
export const NEW_MODEL_DRAFT: EditableModel = {
  key: '',
  name: '',
  provider: '',
  temperature: 0.7,
  context_window: 4096,
  max_output_tokens: 1024,
  extended_thinking: false,
  enabled: true
};

export const PROVIDER_OPTIONS: { value: string; label: string }[] = [
  { value: 'openai', label: 'OpenAI' },
  { value: 'anthropic', label: 'Anthropic' },
  { value: 'gemini', label: 'Gemini' },
  { value: 'mistral', label: 'Mistral' },
  { value: 'ollama', label: 'Ollama' },
  { value: 'vllm', label: 'vLLM' },
  { value: 'custom', label: 'Custom OpenAI-compatible (e.g. KAT Coder)' },
  { value: 'deepseek', label: 'DeepSeek' },
  { value: 'kimi', label: 'Kimi' },
  { value: 'openrouter', label: 'OpenRouter' },
  { value: 'cohere', label: 'Cohere' },
  { value: 'databricks', label: 'Databricks' },
  { value: 'local', label: 'Local' },
];

/**
 * A field's typed value, plus what its edit does to the field's error:
 * a message sets it, `null` clears it, `undefined` leaves it alone.
 */
export interface ParsedField {
  value: string | number | boolean;
  error: string | null | undefined;
}

/** Converts numeric fields and checks the required and numeric ones. */
export function parseFieldInput(field: ModelField, raw: string): ParsedField {
  if (field === 'temperature' && raw !== '') {
    const value = parseFloat(raw);
    const invalid = isNaN(value) || value < 0 || value > 2;
    return { value, error: invalid ? 'Must be between 0 and 2' : null };
  }
  if ((field === 'context_window' || field === 'max_output_tokens') && raw !== '') {
    const value = parseInt(raw, 10);
    const invalid = isNaN(value) || value <= 0;
    return { value, error: invalid ? 'Must be a positive number' : null };
  }
  if (field === 'key' || field === 'name') {
    return { value: raw, error: raw ? null : 'This field is required' };
  }
  return { value: raw, error: undefined };
}

/** The errors with the field's message set, or the field removed when `error` is null. */
export function withFieldError(errors: FieldErrors, field: string, error: string | null): FieldErrors {
  if (error) return { ...errors, [field]: error };
  const newErrors = { ...errors };
  delete newErrors[field];
  return newErrors;
}

/** The problems that block saving: a missing key or name, or a malformed endpoint. */
export function saveErrors(model: EditableModel): FieldErrors {
  const newErrors: FieldErrors = {};
  if (!model.key) newErrors.key = 'Key is required';
  if (!model.name) newErrors.name = 'Name is required';
  const endpoint = typeof model.params?.api_base === 'string' ? model.params.api_base : '';
  if (endpointError(endpoint)) newErrors.api_base = endpointError(endpoint) as string;
  return newErrors;
}

/**
 * Whether this model accepts a sampling parameter, so a control for one it
 * refuses is never rendered. `refused_params` is derived server-side from
 * measured per-model capability (backend core/llm/model_capabilities.py) —
 * refusals do NOT follow model families, so they cannot be inferred here:
 * claude-sonnet-4-5 accepts `temperature` while claude-opus-5 rejects it, and
 * every gpt-5* rejects all four sampling knobs plus `stop`.
 *
 * Defaults to accepted, which keeps every model that declares nothing behaving
 * exactly as it did before this existed.
 */
export function acceptsParam(model: EditableModel | null, param: string): boolean {
  return !(model?.refused_params ?? []).includes(param);
}

/** A numeric field as a text-input value: empty when unset. */
export function numberInputValue(value: number | undefined): number | '' {
  return value === undefined ? '' : value;
}

/** Workspace view: only show models that are enabled globally. */
export function onlyGloballyEnabled(workspaceModels: Models, globalModels: Models): Models {
  const allowedKeys = new Set(
    Object.entries(globalModels)
      .filter(([_, m]) => m.enabled)
      .map(([k]) => k)
  );

  const filtered: Models = {};
  for (const [k, m] of Object.entries(workspaceModels)) {
    if (allowedKeys.has(k)) filtered[k] = m;
  }
  return filtered;
}

/** The distinct providers of the models, sorted. */
export function uniqueProviders(models: Models): string[] {
  const set = new Set<string>();
  Object.values(models).forEach(m => { if (m.provider) set.add(String(m.provider)); });
  return Array.from(set).sort();
}

function matchesSearch(key: string, model: ModelConfig, searchTerm: string): boolean {
  return (
    key.toLowerCase().includes(searchTerm.toLowerCase()) ||
    formatModelLabel(model.name).toLowerCase().includes(searchTerm.toLowerCase()) || model.name.toLowerCase().includes(searchTerm.toLowerCase())
  );
}

/** The table rows: search match, then (system view) provider filter, sorted by name. */
export function filterModels(
  models: Models,
  searchTerm: string,
  isSystemView: boolean,
  providerFilter: string,
): [string, ModelConfig][] {
  return Object.entries(models)
    .filter(([key, model]) => matchesSearch(key, model, searchTerm))
    .filter(([_, model]) =>
      !isSystemView || providerFilter === 'all' || (model.provider || '') === providerFilter
    )
    .sort((a, b) => a[1].name.localeCompare(b[1].name)); // Sort alphabetically by model name
}
