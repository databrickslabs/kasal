/**
 * Turn a backend execution-history row into the frontend `Run`.
 *
 * The row arrives in several shapes: `inputs` as an object or as the JSON
 * string SQLite hands back, the crew YAML inside `inputs`, beside it, or buried
 * in some other JSON-string column. Each step below handles one of those.
 */
import type { Run } from '../../types/execution/run';

type OutputDataType = Record<string, string | number | boolean | null | object>;

export type RunInputs = NonNullable<Run['inputs']>;

interface YamlSources {
  agents: unknown;
  tasks: unknown;
}

const NO_YAML: YamlSources = { agents: null, tasks: null };

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

/** The truthy `agents_yaml`/`tasks_yaml` an object carries, or nulls. */
function yamlFields(source: unknown): YamlSources {
  if (!source || typeof source !== 'object') return NO_YAML;
  const record = source as Record<string, unknown>;
  return { agents: record.agents_yaml || null, tasks: record.tasks_yaml || null };
}

/** The YAML inside `inputs`, whether that is an object or a JSON string. */
function yamlFromInputs(inputs: unknown): YamlSources {
  if (typeof inputs === 'string') return inputs ? yamlFields(parseJson(inputs)) : NO_YAML;
  return yamlFields(inputs);
}

/** Fill whichever of the pair is still missing from another source. */
const fillYaml = (found: YamlSources, from: YamlSources): YamlSources => ({
  agents: found.agents || from.agents || null,
  tasks: found.tasks || from.tasks || null,
});

const isComplete = (found: YamlSources): boolean => Boolean(found.agents && found.tasks);

/** Last resort: a JSON-string column that mentions both YAML keys. */
function yamlFromStringColumns(item: Record<string, unknown>, found: YamlSources): YamlSources {
  let result = found;
  for (const value of Object.values(item)) {
    if (isComplete(result)) break;
    if (typeof value === 'string' && value.includes('agents_yaml') && value.includes('tasks_yaml')) {
      result = fillYaml(result, yamlFields(parseJson(value)));
    }
  }
  return result;
}

export function extractYamlSources(item: Record<string, unknown>): YamlSources {
  const fromInputs = yamlFromInputs(item.inputs);
  const withDirect = fillYaml(fromInputs, yamlFields(item));
  return isComplete(withDirect) ? withDirect : yamlFromStringColumns(item, withDirect);
}

/** The YAML as the string the Run carries: objects as JSON, blank as ''. */
export function stringifyYamlData(data: unknown): string {
  if (data === null || data === undefined) return '';
  if (typeof data === 'object') return JSON.stringify(data);
  if (typeof data === 'string') return data.trim() ? data : '';
  return String(data);
}

/** The YAML as an object for `inputs`: kept if it is one, parsed if it is JSON, else {}. */
export function toYamlObject(data: unknown): Record<string, unknown> {
  if (typeof data === 'object' && data !== null) return data as Record<string, unknown>;
  if (typeof data !== 'string' || !data.trim()) return {};
  const parsed = parseJson(data);
  return typeof parsed === 'object' && parsed !== null ? (parsed as Record<string, unknown>) : {};
}

/** `inputs` as an object: a JSON string is parsed, anything but a plain object is {}. */
function inputsRecord(inputs: unknown): Record<string, unknown> {
  if (typeof inputs !== 'string') return inputs as Record<string, unknown>;
  const parsed = parseJson(inputs);
  return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
    ? (parsed as Record<string, unknown>)
    : {};
}

/**
 * The Run's `inputs`: the row's own inputs with the YAML objects laid over
 * them, or just the YAML when the row has no inputs but does have YAML.
 */
export function buildRunInputs(
  rawInputs: unknown,
  agents_yaml: Record<string, unknown>,
  tasks_yaml: Record<string, unknown>,
): RunInputs | undefined {
  const hasInputs = Boolean(rawInputs) && (typeof rawInputs === 'object' || typeof rawInputs === 'string');
  if (hasInputs) return { ...inputsRecord(rawInputs), agents_yaml, tasks_yaml };
  if (Object.keys(agents_yaml).length > 0 || Object.keys(tasks_yaml).length > 0) {
    return { agents_yaml, tasks_yaml };
  }
  return undefined;
}

/** A direct field, or the same field from `inputs` when the direct one is empty. */
function directOrFromInputs(direct: unknown, inputs: RunInputs | undefined, key: string): string | undefined {
  const fromInputs = inputs?.[key];
  return (!direct && fromInputs ? fromInputs : direct) as string | undefined;
}

/** Convert a backend execution history row to the frontend Run format. */
export function convertExecutionItemToRun(executionItem: Record<string, unknown>): Run {
  // The API might return execution_id instead of job_id
  const jobId = (executionItem.job_id as string) || (executionItem.execution_id as string);
  const name = (executionItem.name as string) || (executionItem.run_name as string);
  const yaml = extractYamlSources(executionItem);
  const inputs = buildRunInputs(executionItem.inputs, toYamlObject(yaml.agents), toYamlObject(yaml.tasks));

  return {
    id: (executionItem.id as number | undefined)?.toString() || jobId,
    job_id: jobId,
    status: (executionItem.status as string)?.toUpperCase() || 'UNKNOWN',
    created_at: executionItem.created_at as string,
    updated_at: executionItem.updated_at as string,
    completed_at: executionItem.completed_at as string,
    run_name: name || `Run ${jobId}`,
    agents_yaml: stringifyYamlData(yaml.agents),
    tasks_yaml: stringifyYamlData(yaml.tasks),
    group_id: executionItem.group_id as string | undefined,  // CRITICAL: Extract group_id for security filtering
    group_email: executionItem.group_email as string | undefined,
    // Execution type and flow_id for flow scheduling, from the row or its inputs
    execution_type: directOrFromInputs(executionItem.execution_type, inputs, 'execution_type'),
    flow_id: directOrFromInputs(executionItem.flow_id, inputs, 'flow_id'),
    crew_id: typeof executionItem.crew_id === 'string' ? executionItem.crew_id : undefined,
    inputs,
    // A list row serializes the absent payload as `result: null`; keep it
    // undefined so withPayload and overlays treat it as "not loaded".
    result: (executionItem.result ?? undefined) as Record<string, OutputDataType> | undefined,
    result_preview: executionItem.result_preview as string | undefined,
    model: (executionItem.model as string | undefined) ?? (inputs?.model as string | undefined),
    harness: executionItem.harness as string | undefined,
    error: executionItem.error as string | undefined,
    // MLflow integration fields
    mlflow_trace_id: executionItem.mlflow_trace_id as string | undefined,
    mlflow_experiment_name: executionItem.mlflow_experiment_name as string | undefined,
    mlflow_evaluation_run_id: executionItem.mlflow_evaluation_run_id as string | undefined,
  };
}

/** The HTTP status on a rejected request, when it has one. */
export function httpStatusOf(error: unknown): number | undefined {
  if (!error || typeof error !== 'object' || !('response' in error)) return undefined;
  const response = (error as { response?: unknown }).response;
  if (!response || typeof response !== 'object' || !('status' in response)) return undefined;
  return (response as { status?: number }).status;
}
