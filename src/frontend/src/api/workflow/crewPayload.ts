/**
 * Pure builders for the body CrewService sends on save and update, and for the
 * `Crew` it hands back. `saveCrew` and `updateCrew` used to carry two copies of
 * all of this, line for line; they now share one.
 */
import type { Edge, Node } from 'reactflow';
import type { Crew, CrewExecutionConfig, CrewResponse, CrewSaveData } from '../../types/workflow/crew';
import type { CrewTask } from '../../types/workflow/crewPlan';

/** A node or task row from `GET /crews/{id}`, read loosely. */
export interface CrewTaskSource {
  id: string;
  type: string;
  data?: {
    taskId?: string | number;
    id?: string | number;
    label?: string;
    name?: string;
    description?: string;
    expected_output?: string;
    tools?: string[];
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

export interface CleanedCrewNode {
  id: string;
  type: string | undefined;
  position: { x: number; y: number };
  data: Record<string, unknown>;
}

export interface CleanedCrewEdge {
  id: string;
  source: string;
  target: string;
}

export interface CrewPayload extends CrewExecutionConfig {
  name: string;
  agent_ids: string[];
  task_ids: string[];
  nodes: CleanedCrewNode[];
  edges: CleanedCrewEdge[];
}

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null;

/** `knowledge_sources` keeps non-object entries exactly as they are. */
function convertKnowledgeSources(sources: unknown[]): unknown[] {
  console.log(`Processing knowledge_sources for node, found ${sources.length} sources:`, sources);
  const converted = sources.map(source => (isObject(source) ? convertBooleansToStrings(source) : source));
  console.log('Processed knowledge_sources:', converted);
  return converted;
}

const ID_KEYS = new Set(['taskId', 'agentId']);

function convertEntry(key: string, value: unknown): unknown {
  if (key === 'knowledge_sources' && Array.isArray(value)) return convertKnowledgeSources(value);
  // tool_configs carries tool-specific overrides and goes through untouched.
  if (key === 'tool_configs' && isObject(value)) return value;
  // `!= null`: an unset id stays unset. String(undefined) stored "undefined",
  // which the next save then read back as a real agent/task id.
  if (ID_KEYS.has(key) && value != null) return String(value);
  return convertBooleansToStrings(value);
}

/**
 * Turn every boolean in a node's data into its string form, recursively, the
 * way the crew endpoints store them. `taskId`/`agentId` become strings too.
 */
export function convertBooleansToStrings(obj: unknown): unknown {
  if (!isObject(obj)) {
    return typeof obj === 'boolean' ? String(obj) : obj;
  }
  if (Array.isArray(obj)) {
    return obj.map(item => convertBooleansToStrings(item));
  }
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(obj)) {
    result[key] = convertEntry(key, value);
  }
  return result;
}

/**
 * The entity ids behind the canvas nodes of one kind: `data[idField]` when set,
 * otherwise the node id with its `agent-`/`task-` prefix stripped.
 */
function entityIdOf(node: Node, idField: 'agentId' | 'taskId', prefix: string): string | null {
  if (node.data?.[idField]) return String(node.data[idField]);
  if (!node.id) {
    console.warn(`Cannot extract valid ID from ${prefix.replace('-', '')} node ${node.id}`, node);
    return null;
  }
  if (node.id.startsWith(prefix)) {
    const parts = node.id.split(prefix);
    if (parts.length > 1) return parts[1];
  }
  return node.id;
}

export function extractEntityIds(
  nodes: Node[],
  nodeType: 'agentNode' | 'taskNode',
): string[] {
  const [idField, prefix] = nodeType === 'agentNode'
    ? (['agentId', 'agent-'] as const)
    : (['taskId', 'task-'] as const);
  return nodes
    .filter(node => node.type === nodeType)
    .map(node => entityIdOf(node, idField, prefix))
    .filter(Boolean) as string[];
}

/** A copy of the node's data with the fields the backend requires filled in. */
function normaliseNodeData(node: Node): Record<string, unknown> {
  const data: Record<string, unknown> = node.data ? { ...node.data } : { label: node.id };
  if (!data.label || typeof data.label !== 'string') data.label = node.id;
  if (!Array.isArray(data.tools)) data.tools = [];
  if (!Array.isArray(data.context)) data.context = [];
  data.async_execution = data.async_execution === undefined ? 'false' : String(data.async_execution);
  return data;
}

/** Normalise one node for the request without touching the live canvas node. */
export function cleanCrewNode(node: Node): CleanedCrewNode {
  const data = normaliseNodeData(node);
  const keepsKnowledge = node.type === 'agentNode' && Boolean(data.knowledge_sources);
  if (keepsKnowledge) {
    console.log(`Preserving knowledge_sources for agent node ${node.id}:`, data.knowledge_sources);
  }
  const cleaned: CleanedCrewNode = {
    id: node.id,
    type: node.type,
    position: { x: node.position.x, y: node.position.y },
    data: convertBooleansToStrings(data) as Record<string, unknown>,
  };
  if (keepsKnowledge) {
    console.log(`After conversion, knowledge_sources for ${node.id}:`,
      cleaned.data.knowledge_sources || 'missing');
  }
  return cleaned;
}

export function cleanCrewEdges(edges: Edge[]): CleanedCrewEdge[] {
  return edges.map(edge => ({ id: edge.id, source: edge.source, target: edge.target }));
}

/** The execution settings a save carries, each only when it is set. */
export function crewExecutionFields(crew: CrewExecutionConfig): CrewExecutionConfig {
  return {
    ...(crew.process && { process: crew.process }),
    ...(crew.reasoning !== undefined && { reasoning: crew.reasoning }),
    ...(crew.reasoning_llm && { reasoning_llm: crew.reasoning_llm }),
    ...(crew.reasoning_config && { reasoning_config: crew.reasoning_config }),
    ...(crew.manager_llm && { manager_llm: crew.manager_llm }),
    ...(crew.tool_configs && { tool_configs: crew.tool_configs }),
    ...(crew.memory !== undefined && { memory: crew.memory }),
    ...(crew.verbose !== undefined && { verbose: crew.verbose }),
    ...(crew.max_rpm && { max_rpm: crew.max_rpm }),
  };
}

/** The `POST /crews` / `PUT /crews/{id}` body for a canvas crew. */
export function buildCrewPayload(crew: CrewSaveData): CrewPayload {
  return {
    name: crew.name,
    agent_ids: extractEntityIds(crew.nodes, 'agentNode'),
    task_ids: extractEntityIds(crew.nodes, 'taskNode'),
    nodes: crew.nodes.map(cleanCrewNode),
    edges: cleanCrewEdges(crew.edges),
    ...crewExecutionFields(crew),
  };
}

/** The saved crew, falling back to what was sent when the server omits the graph. */
export function toSavedCrew(saved: CrewResponse, sent: CrewPayload): Crew {
  return {
    id: saved.id.toString(),
    name: saved.name,
    agent_ids: saved.agent_ids,
    task_ids: saved.task_ids,
    nodes: saved.nodes || sent.nodes,
    edges: saved.edges || sent.edges,
    created_at: saved.created_at,
    updated_at: saved.updated_at,
    process: saved.process,
    reasoning: saved.reasoning,
    reasoning_llm: saved.reasoning_llm,
    reasoning_config: saved.reasoning_config,
    manager_llm: saved.manager_llm,
    tool_configs: saved.tool_configs,
    memory: saved.memory,
    verbose: saved.verbose,
    max_rpm: saved.max_rpm,
  };
}

const isMarkdown = (config: unknown): boolean => {
  const markdown = isObject(config) ? config.markdown : undefined;
  return markdown === true || markdown === 'true';
};

const listOr = (value: unknown): string[] => (Array.isArray(value) ? value : []);

function crewTask(id: string, name: unknown, data: NonNullable<CrewTaskSource['data']>, crewId: string): CrewTask {
  return {
    id,
    name: String(name || 'Unnamed Task'),
    description: String(data.description || ''),
    expected_output: String(data.expected_output || ''),
    agent_id: String(crewId),
    tools: listOr(data.tools),
    context: listOr(data.context),
    markdown: isMarkdown(data.config),
  };
}

const isTaskNode = (node: CrewTaskSource): boolean =>
  node.type === 'taskNode' || (isObject(node.data) && 'taskId' in node.data);

/** Tasks from the crew's canvas nodes and its `tasks` array, minus agent ids. */
export function collectCrewTasks(
  crew: { nodes?: unknown; tasks?: unknown },
  crewId: string,
): CrewTask[] {
  const fromNodes = (Array.isArray(crew.nodes) ? (crew.nodes as CrewTaskSource[]) : [])
    .filter(isTaskNode)
    .filter(node => isObject(node.data))
    .map(node => {
      const data = node.data as NonNullable<CrewTaskSource['data']>;
      return crewTask(String(data.taskId || data.id || node.id), data.label || data.name, data, crewId);
    });
  const fromTasks = (Array.isArray(crew.tasks) ? (crew.tasks as CrewTaskSource[]) : [])
    .filter(task => task.data)
    .map(task => {
      const data = task.data as NonNullable<CrewTaskSource['data']>;
      return crewTask(String(task.id), data.name || data.label, data, crewId);
    });
  return [...fromNodes, ...fromTasks].filter(task => !String(task.id).startsWith('agent-'));
}
