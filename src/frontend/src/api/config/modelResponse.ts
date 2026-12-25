/**
 * Reading the models endpoints' responses into the `Models` map the UI uses,
 * and building the bodies ModelService writes back. Pure, apart from recording
 * the server's default model.
 */
import type { AxiosResponse } from 'axios';
import type { ModelConfig, Models } from '../../types/config/models';
import { getDefaultModel, setServerDefaultModel } from '../../config/defaultModel';

export interface ApiModelResponse {
  id: number;
  key: string;
  name: string;
  provider?: string;
  temperature?: number;
  context_window?: number;
  max_output_tokens?: number;
  extended_thinking?: boolean;
  enabled?: boolean;
  // Derived server-side from the same allow-list the engine uses; must be
  // carried through convertApiResponseToModels or the Reasoning Effort control
  // reads it as undefined and disables itself for every model.
  supports_reasoning_effort?: boolean;
  // Per-model capability, derived server-side from measured behaviour (backend
  // core/llm/model_capabilities.py). Every one of these MUST be listed here and
  // copied in convertApiResponseToModels: that function rebuilds each model
  // field-by-field instead of spreading, so an unlisted field is dropped in
  // transit and the capability-gated control it drives simply never renders.
  thinking_mode?: 'manual' | 'adaptive' | null;
  thinking_budget_tokens?: number | null;
  reasoning_effort?: string | null;
  allowed_efforts?: string[];
  refused_params?: string[];
  returns_thinking_text?: boolean;
  // Per-model settings (endpoint `api_base`, vLLM tool options).
  params?: Record<string, unknown> | null;
  created_at: string;
  updated_at: string;
}

// Response data structure from the backend API
export interface ApiModelListResponse {
  models: ApiModelResponse[];
  count: number;
}

type RawModel = Record<string, unknown>;

const isoNow = (): string => new Date().toISOString();

// Field readers for a model given as a loose object. Each keeps the original
// rule: a missing key gets the fallback, a present one is coerced.
const optional = <T>(raw: RawModel, key: string, coerce: (value: unknown) => T): T | undefined =>
  key in raw ? coerce(raw[key]) : undefined;

const withDefault = <T>(raw: RawModel, key: string, coerce: (value: unknown) => T, fallback: () => T): T =>
  key in raw ? coerce(raw[key]) : fallback();

const nullable = <T>(raw: RawModel, key: string, coerce: (value: unknown) => T): T | null =>
  key in raw && raw[key] != null ? coerce(raw[key]) : null;

const stringList = (raw: RawModel, key: string): string[] =>
  Array.isArray(raw[key]) ? (raw[key] as unknown[]).map(String) : [];

const paramsOf = (raw: RawModel): Record<string, unknown> | null =>
  raw.params && typeof raw.params === 'object' ? (raw.params as Record<string, unknown>) : null;

/** One entry of a `{ key: model }` response, as an ApiModelResponse. */
export function apiModelFromEntry(entryKey: string, raw: RawModel): ApiModelResponse {
  return {
    id: withDefault(raw, 'id', Number, () => 0),
    // Either it already has a key property or we use the key from the object
    key: withDefault(raw, 'key', String, () => entryKey),
    name: String(raw.name),
    provider: optional(raw, 'provider', String),
    temperature: optional(raw, 'temperature', Number),
    context_window: optional(raw, 'context_window', Number),
    max_output_tokens: optional(raw, 'max_output_tokens', Number),
    extended_thinking: optional(raw, 'extended_thinking', Boolean),
    // Capability fields, carried for the same reason as in convertApiResponseToModels.
    thinking_mode: withDefault(raw, 'thinking_mode', value => value as ApiModelResponse['thinking_mode'], () => null),
    thinking_budget_tokens: nullable(raw, 'thinking_budget_tokens', Number),
    reasoning_effort: nullable(raw, 'reasoning_effort', String),
    allowed_efforts: stringList(raw, 'allowed_efforts'),
    refused_params: stringList(raw, 'refused_params'),
    returns_thinking_text: withDefault(raw, 'returns_thinking_text', Boolean, () => false),
    params: paramsOf(raw),
    enabled: withDefault(raw, 'enabled', Boolean, () => true),
    created_at: withDefault(raw, 'created_at', String, isoNow),
    updated_at: withDefault(raw, 'updated_at', String, isoNow),
  };
}

// Keys of a paged response that are metadata, not models.
const METADATA_KEYS = new Set(['count', 'total', 'page', 'limit']);

const isModelLike = (value: unknown): value is RawModel =>
  typeof value === 'object' && value !== null && 'name' in value;

/** Models given as `{ key: model }`, skipping paging metadata. */
function modelsFromKeyedObject(data: RawModel): ApiModelResponse[] {
  return Object.entries(data)
    .filter(([key, value]) => !METADATA_KEYS.has(key) && isModelLike(value))
    .map(([key, value]) => apiModelFromEntry(key, value as RawModel));
}

const isPlainObject = (data: unknown): data is RawModel =>
  typeof data === 'object' && data !== null && !Array.isArray(data);

/**
 * The shapes a models response comes in, tried in order. Each returns the
 * list it recognises, or null when the data is not in its shape.
 */
const RESPONSE_SHAPES: Array<(data: unknown) => ApiModelResponse[] | null> = [
  // Backend ApiModelListResponse format
  data => (isPlainObject(data) && Array.isArray(data.models) ? (data.models as ApiModelResponse[]) : null),
  // Direct array of models
  data => (Array.isArray(data) ? (data as ApiModelResponse[]) : null),
  // Models wrapped in results field
  data => (isPlainObject(data) && Array.isArray(data.results) ? (data.results as ApiModelResponse[]) : null),
  // Key-value pairs where the values are models
  data => {
    if (!isPlainObject(data)) return null;
    const models = modelsFromKeyedObject(data);
    return models.length > 0 ? models : null;
  },
];

/**
 * Shape-only placeholder so the picker is not empty when the API response is
 * unparseable. It names the default model rather than a literal (it used to
 * say gpt-4o-mini, which outlived that model). The provider/limits are the
 * default's, and are only ever displayed; the actual request uses the key.
 */
function placeholderModel(): ApiModelResponse {
  const key = getDefaultModel();
  return {
    id: 0,
    key,
    name: key,
    provider: key.startsWith('databricks-') ? 'databricks' : 'openai',
    temperature: 0.7,
    context_window: 200000,
    max_output_tokens: 64000,
    extended_thinking: false,
    enabled: true,
    created_at: isoNow(),
    updated_at: isoNow(),
  };
}

function matchResponseShape(data: unknown): ApiModelResponse[] | null {
  try {
    for (const shape of RESPONSE_SHAPES) {
      const models = shape(data);
      if (models) return models;
    }
    console.warn('Response data format not recognized, could not extract models');
  } catch (error) {
    console.error('Error extracting models from response:', error);
  }
  return null;
}

/** Extract model data from an API response, whichever format it uses. */
export function extractModelsFromResponse(response: AxiosResponse): ApiModelResponse[] {
  if (!response || !response.data) {
    console.warn('API returned empty response or no data');
    return [];
  }
  // Every models endpoint carries the server's default alongside the list.
  // Recorded here — the single choke point every model fetch passes through —
  // so the UI's idea of "the default" always comes from the backend rather
  // than a literal that can silently drift from it.
  if (isPlainObject(response.data)) {
    setServerDefaultModel((response.data as { default_model?: string }).default_model);
  }
  const models = matchResponseShape(response.data);
  if (models) return models;
  console.warn('Could not extract any models from the API response, using fallback model');
  return [placeholderModel()];
}

/** One API model as the UI's ModelConfig. */
function toModelConfig(model: ApiModelResponse): ModelConfig {
  return {
    name: model.name,
    provider: model.provider,
    temperature: model.temperature,
    context_window: model.context_window,
    max_output_tokens: model.max_output_tokens,
    extended_thinking: model.extended_thinking,
    supports_reasoning_effort: model.supports_reasoning_effort === true,
    // Per-model capability, derived server-side. Every field here must be
    // carried explicitly: this object is rebuilt field-by-field rather than
    // spread, so anything not listed is silently dropped in transit — the API
    // sends it, the UI never sees it, and a capability-gated control simply
    // never renders. That is exactly what happened when these were added.
    thinking_mode: model.thinking_mode ?? null,
    thinking_budget_tokens: model.thinking_budget_tokens ?? null,
    reasoning_effort: model.reasoning_effort ?? null,
    allowed_efforts: model.allowed_efforts ?? [],
    refused_params: model.refused_params ?? [],
    returns_thinking_text: model.returns_thinking_text === true,
    params: model.params ?? null,
    enabled: model.enabled !== false // Default to enabled if not specified
  };
}

/**
 * The API models as the UI's `Models` map. `fallback` comes back (the same
 * object) when there is nothing valid to show.
 */
export function convertApiResponseToModels(apiModels: ApiModelResponse[], fallback: Models): Models {
  if (apiModels.length === 0) {
    console.warn('No models received from API');
    return fallback;
  }
  const models: Models = {};
  apiModels.forEach((model, index) => {
    // Make sure the model has valid key and name
    if (!model.key || !model.name) {
      console.warn(`Skipping model at index ${index} due to missing key or name:`, model);
      return;
    }
    models[model.key] = toModelConfig(model);
  });
  if (Object.keys(models).length === 0) {
    console.warn('No valid models processed, using fallback');
    return fallback;
  }
  return models;
}

/** The enabled subset of a models map. */
export function enabledOnly(models: Models): Models {
  return Object.fromEntries(Object.entries(models).filter(([, model]) => model.enabled));
}

/** The body `POST /models` and `PUT /models/{key}` take. */
export function modelWriteBody(key: string, model: ModelConfig, enabled: boolean | undefined) {
  return {
    key,
    name: model.name,
    provider: model.provider,
    temperature: model.temperature,
    context_window: model.context_window,
    max_output_tokens: model.max_output_tokens,
    extended_thinking: model.extended_thinking,
    params: model.params ?? undefined,
    enabled,
  };
}
